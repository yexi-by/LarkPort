use std::collections::HashSet;
use std::io::{Read as _, Write as _};
use std::sync::atomic::{AtomicU64, Ordering};

use flate2::Compression;
use flate2::read::{DeflateDecoder, GzDecoder, ZlibDecoder};
use flate2::write::GzEncoder;
use larkport_types::{LarkPortError, Result};
use prost::Message as _;

use crate::{frontier, im};

static NEXT_FRAME_SEQID: AtomicU64 = AtomicU64::new(1);

/// Default Frontier service ID for IM traffic.
pub const DEFAULT_FRONTIER_SERVICE: i32 = 1;
/// Default Frontier method ID for binary protobuf packet frames.
pub const DEFAULT_FRONTIER_METHOD: i32 = 1;

/// Decoded result of [`unwrap_ws_frame`].
#[derive(Debug, Clone, PartialEq)]
pub enum UnwrappedWsFrame {
    /// Standard Frontier protobuf `Packet`.
    Packet {
        frame: frontier::Frame,
        packet: frontier::Packet,
    },
    /// JSON control frame (handshake acknowledgement, notice, or control event).
    JsonControl {
        frame: frontier::Frame,
        payload: serde_json::Value,
    },
    /// Frame with an empty payload (e.g. bare keepalive or status frame).
    Empty { frame: frontier::Frame },
}

/// Wire layout of `PushSidRequest` payloads sent inside `cmd=6000` packets.
#[derive(Clone, PartialEq, prost::Message)]
struct PushSidPayload {
    #[prost(string, tag = "1")]
    sid: String,
    #[prost(string, repeated, tag = "2")]
    compacted_sids: Vec<String>,
}

/// Wraps an inner [`frontier::Packet`] inside a Frontier [`frontier::Frame`].
#[must_use]
pub fn wrap_packet_frame(packet: &frontier::Packet) -> frontier::Frame {
    let seqid = NEXT_FRAME_SEQID.fetch_add(1, Ordering::Relaxed);
    wrap_packet_frame_with_options(
        packet,
        seqid,
        0,
        DEFAULT_FRONTIER_SERVICE,
        DEFAULT_FRONTIER_METHOD,
        false,
    )
    .expect("uncompressed frame encoding cannot fail")
}

/// Wraps an inner [`frontier::Packet`] inside a [`frontier::Frame`] with explicit metadata and optional gzip compression.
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
            LarkPortError::Internal(format!("failed to gzip-compress Frontier frame: {err}"))
        })?;
        let compressed = encoder.finish().map_err(|err| {
            LarkPortError::Internal(format!("failed to finish gzip Frontier frame: {err}"))
        })?;
        ("gzip".to_owned(), compressed)
    } else {
        (String::new(), raw_payload)
    };

    Ok(frontier::Frame {
        seqid,
        logid,
        service,
        method,
        headers: vec![frontier::ExtendedEntry {
            key: "type".to_owned(),
            value: "pb".to_owned(),
        }],
        payload_encoding,
        payload_type: "pb".to_owned(),
        payload,
    })
}

/// Builds a `cmd=1` Frontier ACK frame for a downstream `sid`.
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

/// Builds a `cmd=4` Frontier keepalive heartbeat frame.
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

/// Unwraps a raw Frontier WebSocket binary/text frame, handling `gzip`, `deflate`/`zlib`,
/// `identity`/`pb`, and `json` control frames.
pub fn unwrap_ws_frame(raw: &[u8]) -> Result<UnwrappedWsFrame> {
    if raw.is_empty() {
        return Ok(UnwrappedWsFrame::Empty {
            frame: frontier::Frame::default(),
        });
    }

    // Some Frontier servers send raw JSON control text frames directly without protobuf Frame wrapper.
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
        LarkPortError::InvalidArgument(format!("failed to decode Frontier Frame: {err}"))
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
                "failed to parse Frontier JSON control frame: {err}"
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
            // Fallback: if payload_type wasn't declared explicitly and payload is valid JSON, treat as JSON control.
            if let Ok(val) = serde_json::from_slice::<serde_json::Value>(&decompressed) {
                return Ok(UnwrappedWsFrame::JsonControl {
                    frame,
                    payload: val,
                });
            }
            Err(LarkPortError::InvalidArgument(format!(
                "failed to decode Frontier Packet from frame payload: {pb_err}"
            )))
        }
    }
}

/// Decodes a `cmd=6` (`PushMessages`) packet payload into [`im::PushMessagesRequest`].
pub fn decode_push_messages(payload: &[u8]) -> Result<im::PushMessagesRequest> {
    im::PushMessagesRequest::decode(payload).map_err(|err| {
        LarkPortError::InvalidArgument(format!("failed to decode PushMessagesRequest: {err}"))
    })
}

/// Decodes a `cmd=134` (`PushMessageForward` / `PushBatchCopyMessages`) packet payload.
pub fn decode_batch_copy_messages(payload: &[u8]) -> Result<im::PushMessageForwardRequest> {
    im::PushMessageForwardRequest::decode(payload).map_err(|err| {
        LarkPortError::InvalidArgument(format!(
            "failed to decode PushMessageForwardRequest (cmd=134): {err}"
        ))
    })
}

/// Extracts `sid` and `compacted_sids` from an already-decoded [`frontier::Packet`],
/// including any nested `PushSidRequest` carried in `packet.payload`.
#[must_use]
pub fn extract_packet_sids(packet: &frontier::Packet) -> Vec<String> {
    let mut out = Vec::new();
    let mut seen = HashSet::new();

    push_unique_sid(&mut out, &mut seen, &packet.sid);
    for sid in &packet.compacted_sids {
        push_unique_sid(&mut out, &mut seen, sid);
    }

    if !packet.payload.is_empty() {
        if let Ok(inner_push) = PushSidPayload::decode(packet.payload.as_slice()) {
            push_unique_sid(&mut out, &mut seen, &inner_push.sid);
            for sid in &inner_push.compacted_sids {
                push_unique_sid(&mut out, &mut seen, sid);
            }
        }
        if let Ok(inner_pkt) = frontier::Packet::decode(packet.payload.as_slice()) {
            push_unique_sid(&mut out, &mut seen, &inner_pkt.sid);
            for sid in &inner_pkt.compacted_sids {
                push_unique_sid(&mut out, &mut seen, sid);
            }
        }
    }

    out
}

/// Extracts `sid` and `compacted_sids` from raw Frontier `Frame` bytes, raw `Packet` bytes,
/// or a raw `PushSid` payload.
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
        for sid in &push_sid.compacted_sids {
            push_unique_sid(&mut out, &mut seen, sid);
        }
        if !out.is_empty() {
            return Ok(out);
        }
    }

    // Also support JSON control form: {"sid": "...", "compacted_sids": [...]}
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
                LarkPortError::InvalidArgument(format!("failed to gunzip Frontier frame: {err}"))
            })?;
            Ok(out)
        }
        Some("zlib") => {
            let mut decoder = ZlibDecoder::new(payload);
            let mut out = Vec::new();
            decoder.read_to_end(&mut out).map_err(|err| {
                LarkPortError::InvalidArgument(format!(
                    "failed to zlib-inflate Frontier frame: {err}"
                ))
            })?;
            Ok(out)
        }
        Some("deflate") => {
            // Try RFC 1950 zlib wrapper first, then fall back to RFC 1951 raw deflate.
            let mut zlib_out = Vec::new();
            if ZlibDecoder::new(payload).read_to_end(&mut zlib_out).is_ok() {
                return Ok(zlib_out);
            }
            let mut raw_out = Vec::new();
            DeflateDecoder::new(payload)
                .read_to_end(&mut raw_out)
                .map_err(|err| {
                    LarkPortError::InvalidArgument(format!(
                        "failed to deflate-inflate Frontier frame: {err}"
                    ))
                })?;
            Ok(raw_out)
        }
        Some("" | "identity" | "none" | "pb" | "pb2" | "plain" | "json") => Ok(payload.to_vec()),
        None => {
            // Opportunistically detect gzip magic bytes when header omits payload_encoding.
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
            "unsupported Frontier payload encoding '{other}'"
        ))),
    }
}
