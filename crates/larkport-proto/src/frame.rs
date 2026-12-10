use std::collections::HashSet;
use std::io::{Read as _, Write as _};
use std::sync::atomic::{AtomicU64, Ordering};

use chrono::Utc;
use flate2::Compression;
use flate2::read::{DeflateDecoder, GzDecoder, ZlibDecoder};
use flate2::write::GzEncoder;
use larkport_types::{LarkPortError, Result};
use prost::Message as _;

use crate::{frontier, im};

static NEXT_FRAME_SEQID: AtomicU64 = AtomicU64::new(1);

/// IM 通信使用的默认 Frontier 服务 ID（`Lark = 1`）。
pub const DEFAULT_FRONTIER_SERVICE: i32 = 1;
/// 二进制 Protobuf 数据包帧使用的默认 Frontier 方法 ID（`Default = 1`）。
pub const DEFAULT_FRONTIER_METHOD: i32 = 1;

/// [`unwrap_ws_frame`] 的解包结果。
#[derive(Debug, Clone, PartialEq)]
pub enum UnwrappedWsFrame {
    /// 标准 Frontier Protobuf `Packet`。
    Packet {
        frame: frontier::Frame,
        packet: frontier::Packet,
    },
    /// JSON 控制帧（握手确认、通知或控制事件）。
    JsonControl {
        frame: frontier::Frame,
        payload: serde_json::Value,
    },
    /// 空载荷帧（例如纯保活或状态帧）。
    Empty { frame: frontier::Frame },
}

/// `cmd=6000` 数据包中可能嵌套的 `PushSid` 载荷线格式。
#[derive(Clone, PartialEq, prost::Message)]
struct PushSidPayload {
    #[prost(string, tag = "1")]
    sid: String,
    #[prost(string, repeated, tag = "2")]
    compacted_sids_str: Vec<String>,
    #[prost(int64, repeated, packed = false, tag = "13")]
    compacted_sids_i64: Vec<i64>,
}

/// 获取数据包的有效命令号（线上部分包使用字段 3 `cmd`，扩展命令使用字段 11 `command`）。
#[must_use]
pub const fn packet_effective_cmd(packet: &frontier::Packet) -> i32 {
    if packet.cmd != 0 {
        packet.cmd
    } else {
        packet.command
    }
}

fn next_monotonic_seqid() -> u64 {
    let now_ms = u64::try_from(Utc::now().timestamp_millis().max(1)).unwrap_or(1);
    loop {
        let prev = NEXT_FRAME_SEQID.load(Ordering::Relaxed);
        let next = prev.saturating_add(1).max(now_ms);
        if NEXT_FRAME_SEQID
            .compare_exchange_weak(prev, next, Ordering::Relaxed, Ordering::Relaxed)
            .is_ok()
        {
            return next;
        }
    }
}

/// 将内部 [`frontier::Packet`] 封装进 Frontier [`frontier::Frame`]。
#[must_use]
pub fn wrap_packet_frame(packet: &frontier::Packet) -> frontier::Frame {
    let seqid = next_monotonic_seqid();
    wrap_packet_frame_with_options(
        packet,
        seqid,
        seqid,
        DEFAULT_FRONTIER_SERVICE,
        DEFAULT_FRONTIER_METHOD,
        false,
    )
    .expect("未压缩帧编码不会失败")
}

/// 按显式元数据与可选 Gzip 压缩将内部 [`frontier::Packet`] 封装进 [`frontier::Frame`]。
pub fn wrap_packet_frame_with_options(
    packet: &frontier::Packet,
    seqid: u64,
    logid: u64,
    service: i32,
    method: i32,
    compress_gzip: bool,
) -> Result<frontier::Frame> {
    let raw_payload = packet.encode_to_vec();
    let (payload_encoding, payload) = if compress_gzip {
        let mut encoder = GzEncoder::new(Vec::new(), Compression::default());
        encoder.write_all(&raw_payload).map_err(|err| {
            LarkPortError::Internal(format!("Frontier 帧 Gzip 压缩失败：{err}"))
        })?;
        let compressed = encoder.finish().map_err(|err| {
            LarkPortError::Internal(format!("完成 Frontier 帧 Gzip 压缩流失败：{err}"))
        })?;
        ("gzip".to_owned(), compressed)
    } else {
        (String::new(), raw_payload)
    };

    let req_time_us = Utc::now().timestamp_micros().max(0).to_string();

    Ok(frontier::Frame {
        seqid,
        logid,
        service,
        method,
        headers: vec![frontier::ExtendedEntry {
            key: "x-request-time".to_owned(),
            value: req_time_us,
        }],
        payload_encoding,
        payload_type: "pb".to_owned(),
        payload,
    })
}

/// 为下行 `sid` 构造 `cmd=1` Frontier ACK 帧。
#[must_use]
pub fn build_ack_frame(sid: &str) -> frontier::Frame {
    let pkt = frontier::Packet {
        sid: sid.to_owned(),
        payload_type: frontier::PayloadType::Pb2 as i32,
        cmd: frontier::PacketCommand::Ack as i32,
        status: 0,
        payload: Vec::new(),
        ..Default::default()
    };
    wrap_packet_frame(&pkt)
}

/// 构造 `cmd=4` Frontier 保活心跳帧。
#[must_use]
pub fn build_heartbeat_frame() -> frontier::Frame {
    let pkt = frontier::Packet {
        sid: String::new(),
        payload_type: frontier::PayloadType::Pb2 as i32,
        cmd: frontier::PacketCommand::Heartbeat as i32,
        status: 0,
        payload: Vec::new(),
        ..Default::default()
    };
    wrap_packet_frame(&pkt)
}

/// 解包原始 Frontier WebSocket 二进制或文本帧，支持 `gzip`、`deflate`/`zlib`、
/// `identity`/`pb` 以及 `json` 控制帧。
pub fn unwrap_ws_frame(raw: &[u8]) -> Result<UnwrappedWsFrame> {
    if raw.is_empty() {
        return Ok(UnwrappedWsFrame::Empty {
            frame: frontier::Frame::default(),
        });
    }

    // 部分 Frontier 服务端会直接下发原始 JSON 控制文本帧，而不包裹外层 Protobuf Frame。
    if let Some(first) = raw.iter().copied().find(|b| !b.is_ascii_whitespace())
        && (first == b'{' || first == b'[')
        && let Ok(val) = serde_json::from_slice::<serde_json::Value>(raw)
    {
        return Ok(UnwrappedWsFrame::JsonControl {
            frame: frontier::Frame {
                payload_type: "json".to_owned(),
                payload: raw.to_vec(),
                ..Default::default()
            },
            payload: val,
        });
    }

    let frame = frontier::Frame::decode(raw).map_err(|err| {
        LarkPortError::InvalidArgument(format!("解码 Frontier Frame 失败：{err}"))
    })?;

    if frame.payload.is_empty() {
        return Ok(UnwrappedWsFrame::Empty { frame });
    }

    let encoding = resolve_frame_encoding(&frame);
    let decompressed = decompress_payload(&frame.payload, encoding.as_deref())?;

    if decompressed.is_empty() {
        return Ok(UnwrappedWsFrame::Empty { frame });
    }

    let payload_type = resolve_frame_payload_type(&frame);
    let is_json_declared = payload_type
        .as_deref()
        .is_some_and(|t| t.to_ascii_lowercase().contains("json"));

    if is_json_declared {
        let val = serde_json::from_slice::<serde_json::Value>(&decompressed).map_err(|err| {
            LarkPortError::InvalidArgument(format!(
                "解析 Frontier JSON 控制帧失败：{err}"
            ))
        })?;
        return Ok(UnwrappedWsFrame::JsonControl {
            frame,
            payload: val,
        });
    }

    match frontier::Packet::decode(decompressed.as_slice()) {
        Ok(packet) => Ok(UnwrappedWsFrame::Packet { frame, packet }),
        Err(pb_err) => {
            // 兜底处理：若未显式声明 payload_type 且载荷为有效 JSON，则按 JSON 控制帧处理。
            if let Ok(val) = serde_json::from_slice::<serde_json::Value>(&decompressed) {
                return Ok(UnwrappedWsFrame::JsonControl {
                    frame,
                    payload: val,
                });
            }
            Err(LarkPortError::InvalidArgument(format!(
                "从帧载荷解码 Frontier Packet 失败：{pb_err}"
            )))
        }
    }
}

/// 将 `cmd=6`（`PushMessages`）数据包载荷解码为 [`im::PushMessagesRequest`]。
pub fn decode_push_messages(payload: &[u8]) -> Result<im::PushMessagesRequest> {
    im::PushMessagesRequest::decode(payload).map_err(|err| {
        LarkPortError::InvalidArgument(format!("解码 PushMessagesRequest 失败：{err}"))
    })
}

/// 解码 `cmd=134`（`messages.PushBatchCopyMessages`）数据包载荷。
pub fn decode_batch_copy_messages(payload: &[u8]) -> Result<im::PushBatchCopyMessages> {
    im::PushBatchCopyMessages::decode(payload).map_err(|err| {
        LarkPortError::InvalidArgument(format!(
            "解码 PushBatchCopyMessages（cmd=134）失败：{err}"
        ))
    })
}

/// 从已解码的 [`frontier::Packet`] 中提取 `sid` 与 `compacted_sids`，
/// 包含嵌套在 `packet.payload` 内的 `PushSid` 载荷。
#[must_use]
pub fn extract_packet_sids(packet: &frontier::Packet) -> Vec<String> {
    let mut out = Vec::new();
    let mut seen = HashSet::new();

    push_unique_sid(&mut out, &mut seen, &packet.sid);
    for sid in &packet.compacted_sids {
        if *sid > 0 {
            push_unique_sid(&mut out, &mut seen, &sid.to_string());
        }
    }

    if !packet.payload.is_empty() {
        if let Ok(inner_push) = PushSidPayload::decode(packet.payload.as_slice()) {
            push_unique_sid(&mut out, &mut seen, &inner_push.sid);
            for sid in &inner_push.compacted_sids_str {
                push_unique_sid(&mut out, &mut seen, sid);
            }
            for sid in &inner_push.compacted_sids_i64 {
                if *sid > 0 {
                    push_unique_sid(&mut out, &mut seen, &sid.to_string());
                }
            }
        }
        if let Ok(inner_pkt) = frontier::Packet::decode(packet.payload.as_slice()) {
            push_unique_sid(&mut out, &mut seen, &inner_pkt.sid);
            for sid in &inner_pkt.compacted_sids {
                if *sid > 0 {
                    push_unique_sid(&mut out, &mut seen, &sid.to_string());
                }
            }
        }
    }

    out
}

/// 从原始 Frontier `Frame` 字节、原始 `Packet` 字节或原始 `PushSid` 载荷中提取 `sid` 与 `compacted_sids`。
pub fn decode_push_sids(raw_frame_or_packet: &[u8]) -> Result<Vec<String>> {
    if raw_frame_or_packet.is_empty() {
        return Ok(Vec::new());
    }

    if let Ok(UnwrappedWsFrame::Packet { packet, .. }) = unwrap_ws_frame(raw_frame_or_packet) {
        let sids = extract_packet_sids(&packet);
        if !sids.is_empty() {
            return Ok(sids);
        }
    }

    if let Ok(packet) = frontier::Packet::decode(raw_frame_or_packet) {
        let sids = extract_packet_sids(&packet);
        if !sids.is_empty() {
            return Ok(sids);
        }
    }

    if let Ok(push_sid) = PushSidPayload::decode(raw_frame_or_packet) {
        let mut out = Vec::new();
        let mut seen = HashSet::new();
        push_unique_sid(&mut out, &mut seen, &push_sid.sid);
        for sid in &push_sid.compacted_sids_str {
            push_unique_sid(&mut out, &mut seen, sid);
        }
        for sid in &push_sid.compacted_sids_i64 {
            if *sid > 0 {
                push_unique_sid(&mut out, &mut seen, &sid.to_string());
            }
        }
        if !out.is_empty() {
            return Ok(out);
        }
    }

    // 同时兼容 JSON 控制格式：{"sid": "...", "compacted_sids": [...]}
    if let Ok(val) = serde_json::from_slice::<serde_json::Value>(raw_frame_or_packet) {
        let mut out = Vec::new();
        let mut seen = HashSet::new();
        if let Some(s) = val.get("sid").and_then(serde_json::Value::as_str) {
            push_unique_sid(&mut out, &mut seen, s);
        }
        if let Some(arr) = val
            .get("compacted_sids")
            .or_else(|| val.get("compactedSids"))
            .and_then(serde_json::Value::as_array)
        {
            for item in arr {
                if let Some(s) = item.as_str() {
                    push_unique_sid(&mut out, &mut seen, s);
                } else if let Some(n) = item.as_i64()
                    && n > 0
                {
                    push_unique_sid(&mut out, &mut seen, &n.to_string());
                }
            }
        }
        if !out.is_empty() {
            return Ok(out);
        }
    }

    Ok(Vec::new())
}

fn push_unique_sid(out: &mut Vec<String>, seen: &mut HashSet<String>, sid: &str) {
    let trimmed = sid.trim();
    if !trimmed.is_empty() && seen.insert(trimmed.to_owned()) {
        out.push(trimmed.to_owned());
    }
}

fn resolve_frame_encoding(frame: &frontier::Frame) -> Option<String> {
    if !frame.payload_encoding.trim().is_empty() {
        return Some(frame.payload_encoding.trim().to_ascii_lowercase());
    }
    for header in &frame.headers {
        let key = header.key.trim().to_ascii_lowercase();
        if matches!(
            key.as_str(),
            "payload_encoding" | "content-encoding" | "encoding" | "compress"
        ) && !header.value.trim().is_empty()
        {
            return Some(header.value.trim().to_ascii_lowercase());
        }
    }
    None
}

fn resolve_frame_payload_type(frame: &frontier::Frame) -> Option<String> {
    if !frame.payload_type.trim().is_empty() {
        return Some(frame.payload_type.trim().to_ascii_lowercase());
    }
    for header in &frame.headers {
        let key = header.key.trim().to_ascii_lowercase();
        if matches!(key.as_str(), "payload_type" | "type" | "content-type")
            && !header.value.trim().is_empty()
        {
            return Some(header.value.trim().to_ascii_lowercase());
        }
    }
    None
}

fn decompress_payload(payload: &[u8], encoding: Option<&str>) -> Result<Vec<u8>> {
    match encoding {
        Some("gzip" | "x-gzip") => {
            let mut decoder = GzDecoder::new(payload);
            let mut out = Vec::new();
            decoder.read_to_end(&mut out).map_err(|err| {
                LarkPortError::InvalidArgument(format!("Frontier 帧 Gzip 解压失败：{err}"))
            })?;
            Ok(out)
        }
        Some("zlib") => {
            let mut decoder = ZlibDecoder::new(payload);
            let mut out = Vec::new();
            decoder.read_to_end(&mut out).map_err(|err| {
                LarkPortError::InvalidArgument(format!(
                    "Frontier 帧 Zlib 解压失败：{err}"
                ))
            })?;
            Ok(out)
        }
        Some("deflate") => {
            // 优先按 RFC 1950 Zlib 封装解压，失败后回退至 RFC 1951 原始 Deflate 流。
            let mut zlib_out = Vec::new();
            if ZlibDecoder::new(payload).read_to_end(&mut zlib_out).is_ok() {
                return Ok(zlib_out);
            }
            let mut raw_out = Vec::new();
            DeflateDecoder::new(payload)
                .read_to_end(&mut raw_out)
                .map_err(|err| {
                    LarkPortError::InvalidArgument(format!(
                        "Frontier 帧 Deflate 解压失败：{err}"
                    ))
                })?;
            Ok(raw_out)
        }
        Some("" | "identity" | "none" | "pb" | "pb2" | "plain" | "json") => Ok(payload.to_vec()),
        None => {
            // 当帧头未声明 payload_encoding 时，按魔数尝试自动识别 Gzip 载荷。
            if payload.len() >= 2 && payload[0] == 0x1f && payload[1] == 0x8b {
                let mut decoder = GzDecoder::new(payload);
                let mut out = Vec::new();
                if decoder.read_to_end(&mut out).is_ok() {
                    return Ok(out);
                }
            }
            Ok(payload.to_vec())
        }
        Some(other) => Err(LarkPortError::InvalidArgument(format!(
            "不支持的 Frontier 载荷编码 '{other}'"
        ))),
    }
}
