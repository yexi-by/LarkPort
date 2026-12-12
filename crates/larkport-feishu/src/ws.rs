use std::collections::{HashMap, HashSet};
use std::time::{Duration, Instant};

use bytes::Bytes;
use chrono::{DateTime, Utc};
use futures::{SinkExt as _, StreamExt as _};
use larkport_proto::{
    UnwrappedWsFrame, build_ack_frame, build_heartbeat_frame, decode_batch_copy_messages,
    decode_push_messages, extract_packet_sids, frontier, im, is_raw_message_recalled,
    normalize_message_with_entities, packet_effective_cmd, raw_message_chat_id,
    raw_message_updated_ts, unwrap_ws_frame,
};
use larkport_types::{
    AccountCredentials, AccountStatus, DeliveryMode, InboundFeishuEvent, LarkPortError,
    NormalizedMessage, Result,
};
use md5::{Digest as _, Md5};
use prost::Message as _;
use tokio::sync::{mpsc, watch};
use tokio_tungstenite::tungstenite::Message as WsMessage;
use tokio_tungstenite::tungstenite::client::IntoClientRequest as _;
use tokio_tungstenite::tungstenite::http::HeaderValue;
use tokio_tungstenite::tungstenite::protocol::CloseFrame;
use tracing::{debug, info, warn};
use url::Url;

use crate::auth::{
    default_app_key_for_region, default_tea_app_id_for_region,
    fetch_messenger_metadata_with_client, is_legacy_placeholder_app_key,
};
use crate::endpoints::{DEFAULT_USER_AGENT, DEFAULT_WEB_VERSION, EndpointOverrides};
use crate::gateway::{
    CMD_ACK, CMD_HEARTBEAT, CMD_PULL_MESSAGES_BY_IDS, CMD_PULL_PACKETS_BY_SIDS,
    CMD_PUSH_BATCH_COPY_MESSAGES, CMD_PUSH_MESSAGES, CMD_PUSH_SID, call_gateway_packet,
};
use crate::ticket::fetch_frontier_ticket;
use crate::ws_proxy::{WsProxyConfig, connect_ws_with_proxy};

/// 飞书 Web 协议中定义的 Frontier 握手 `access_key` 盐值。
pub const FRONTIER_ACCESS_KEY_SALT: &str = "f8a69f1719916z";
/// Frontier WebSocket 默认保活心跳间隔（25 秒，与飞书服务端 `Handshake-Options: ping-interval=25` 对齐）。
pub const DEFAULT_HEARTBEAT_INTERVAL: Duration = Duration::from_secs(25);

/// 计算 Frontier WebSocket `access_key`，结果为小写十六进制
/// `MD5("2" + app_key + device_id + "f8a69f1719916z")`。
#[must_use]
pub fn compute_frontier_access_key(app_key: &str, device_id: &str) -> String {
    let mut hasher = Md5::new();
    hasher.update(b"2");
    hasher.update(app_key.as_bytes());
    hasher.update(device_id.as_bytes());
    hasher.update(FRONTIER_ACCESS_KEY_SALT.as_bytes());
    hex::encode(hasher.finalize())
}

/// 构造与飞书线上 `BaseSocket` 严格对齐的 Frontier WebSocket 连接 URL。
pub fn build_frontier_ws_url(
    base_ws_url: &str,
    ticket: &str,
    app_key: &str,
    device_id: &str,
    _tea_app_id: &str,
) -> Result<Url> {
    let mut url = Url::parse(base_ws_url).map_err(|err| {
        LarkPortError::InvalidArgument(format!(
            "Frontier WebSocket URL '{base_ws_url}' 无效：{err}"
        ))
    })?;
    let access_key = compute_frontier_access_key(app_key, device_id);
    let request_id = &uuid::Uuid::new_v4().simple().to_string()[..10];
    url.query_pairs_mut()
        .append_pair("access_key", &access_key)
        .append_pair("aid", "1")
        .append_pair("ticket", ticket)
        .append_pair("device_id", device_id)
        .append_pair("fpid", "2")
        .append_pair("accept_encoding", "gzip")
        .append_pair("request_id", request_id)
        .append_pair("sdk_version", DEFAULT_WEB_VERSION);
    Ok(url)
}

/// 从 Frontier WebSocket 101 响应头 `Handshake-Options` 解析服务端推荐的心跳间隔（例如 `ping-interval=25;`）。
pub(crate) fn parse_handshake_ping_interval(header_val: &str) -> Option<Duration> {
    for part in header_val.split(';') {
        let trimmed = part.trim();
        if let Some((k, v)) = trimmed.split_once('=')
            && k.trim().eq_ignore_ascii_case("ping-interval")
            && let Ok(secs) = v.trim().parse::<u64>()
            && (5..=300).contains(&secs)
        {
            return Some(Duration::from_secs(secs));
        }
    }
    None
}

/// Frontier WebSocket 会话共享的配置与传输上下文。
pub(crate) struct FrontierSessionContext<'a> {
    pub http_no_redirect: &'a reqwest::Client,
    pub http_gateway: &'a reqwest::Client,
    pub endpoints: &'a EndpointOverrides,
    pub credentials: &'a AccountCredentials,
    pub account_id: &'a str,
    pub heartbeat_interval: Duration,
    pub ws_proxy: Option<&'a WsProxyConfig>,
}

/// 运行单次 Frontier WebSocket 会话生命周期：
/// 1. 探测 `frontier_ticket`（若命中 `AccountAuthExpired` 则立即上报并返回）。
/// 2. 自愈旧版占位 `app_key`，并优先采用 `ticket_info.device_id` 计算 `access_key` 建立 Frontier WebSocket 连接。
/// 3. 按服务端 `Handshake-Options` 或默认间隔发送 `cmd=4` 心跳，对含 `sid` 的下行帧立即回复 `cmd=1` ACK，
///    并分发 `cmd=6`、`cmd=6000`（按 SID 补拉数据包）与 `cmd=134`（按消息 ID 补拉缺失消息）。
/// 4. 检测无活动超时及 4301/4302 踢下线关闭帧，当 `shutdown` 变为 `true` 时平滑退出。
pub(crate) async fn run_frontier_session(
    ctx: &FrontierSessionContext<'_>,
    inbound_tx: mpsc::Sender<InboundFeishuEvent>,
    mut shutdown: watch::Receiver<bool>,
) -> Result<()> {
    if *shutdown.borrow() {
        return Ok(());
    }

    // 步骤 1：探测 `frontier_ticket`，准确区分真实会话失效与瞬时网络异常。
    let ticket_info = match fetch_frontier_ticket(
        ctx.http_no_redirect,
        &ctx.endpoints.frontier_ticket_url,
        &ctx.endpoints.web_origin,
        &ctx.credentials.cookie_header(),
        Some(ctx.credentials.device_id.as_str()),
        ctx.account_id,
    )
    .await
    {
        Ok(t) => t,
        Err(err @ LarkPortError::AccountAuthExpired { .. }) => {
            let _ = inbound_tx
                .send(InboundFeishuEvent::StatusChanged {
                    status: AccountStatus::AuthRequired,
                    reason: Some(err.to_string()),
                })
                .await;
            return Err(err);
        }
        Err(err) => return Err(err),
    };

    // 步骤 2：解析真实 `app_key`；若持久化凭证仍为旧版占位符（如 `feishu_web`），自动刷新或回退到真实线上值，无需重新扫码。
    let stored_app_key = ctx
        .credentials
        .app_key
        .as_deref()
        .map(str::trim)
        .filter(|s| !is_legacy_placeholder_app_key(s));

    let (resolved_app_key, resolved_tea_id) = if let Some(valid_key) = stored_app_key {
        let tea = ctx
            .credentials
            .tea_app_id
            .as_deref()
            .filter(|s| !s.trim().is_empty())
            .unwrap_or_else(|| default_tea_app_id_for_region(ctx.credentials.region))
            .to_owned();
        (valid_key.to_owned(), tea)
    } else {
        let mut cookies = ctx.credentials.cookies.clone();
        if !ctx.credentials.session.is_empty() {
            cookies
                .entry("session".to_owned())
                .or_insert_with(|| ctx.credentials.session.clone());
        }
        let (fetched_key, fetched_tea) = fetch_messenger_metadata_with_client(
            ctx.http_no_redirect,
            ctx.endpoints,
            ctx.credentials.region,
            &mut cookies,
        )
        .await;
        let final_key = if is_legacy_placeholder_app_key(&fetched_key) {
            default_app_key_for_region(ctx.credentials.region).to_owned()
        } else {
            fetched_key
        };
        info!(
            account_id = %ctx.account_id,
            app_key = %final_key,
            "检测到历史占位 app_key，已自动刷新为有效 Frontier appKey"
        );
        (final_key, fetched_tea)
    };

    // 关键：飞书 BaseSocket 会先用 `frontier_ticket` 返回的 `device_id` 覆写本地设备 ID，再计算 `access_key`。
    let device_id = ticket_info
        .device_id
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .or_else(|| {
            let stored = ctx.credentials.device_id.trim();
            (!stored.is_empty()).then_some(stored)
        })
        .unwrap_or("larkport-web");

    let ws_url = build_frontier_ws_url(
        &ctx.endpoints.frontier_ws_url,
        &ticket_info.ticket,
        &resolved_app_key,
        device_id,
        &resolved_tea_id,
    )?;

    let mut ws_req = ws_url.as_str().into_client_request().map_err(|err| {
        LarkPortError::Internal(format!("构造 Frontier WebSocket 请求失败：{err}"))
    })?;
    if let Ok(val) = HeaderValue::from_str(&ctx.credentials.cookie_header()) {
        ws_req.headers_mut().insert("cookie", val);
    }
    if let Ok(val) = HeaderValue::from_str(&ctx.endpoints.web_origin) {
        ws_req.headers_mut().insert("origin", val);
    }
    ws_req
        .headers_mut()
        .insert("user-agent", HeaderValue::from_static(DEFAULT_USER_AGENT));

    let (ws_stream, response) = connect_ws_with_proxy(ws_req, &ws_url, ctx.ws_proxy).await?;

    // 读取服务端推荐的 `Handshake-Options: ping-interval=N;`，仅在使用默认心跳间隔时覆盖（保留测试自定义短间隔）。
    let effective_heartbeat = if ctx.heartbeat_interval == DEFAULT_HEARTBEAT_INTERVAL {
        response
            .headers()
            .get("handshake-options")
            .and_then(|v| v.to_str().ok())
            .and_then(parse_handshake_ping_interval)
            .unwrap_or(ctx.heartbeat_interval)
    } else {
        ctx.heartbeat_interval
    };

    debug!(
        account_id = %ctx.account_id,
        heartbeat_sec = effective_heartbeat.as_secs(),
        "Frontier WebSocket 握手成功"
    );

    let _ = inbound_tx
        .send(InboundFeishuEvent::StatusChanged {
            status: AccountStatus::Running,
            reason: None,
        })
        .await;

    let (mut ws_sink, mut ws_rx) = ws_stream.split();
    let mut hb_ticker = tokio::time::interval(effective_heartbeat);
    hb_ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    // 先消费立即触发的首个 tick，使首次心跳在经过 `effective_heartbeat` 后再发送。
    hb_ticker.tick().await;

    let inactivity_limit = if effective_heartbeat >= Duration::from_secs(5) {
        Some(
            effective_heartbeat
                .saturating_mul(4)
                .max(Duration::from_secs(90)),
        )
    } else {
        None
    };
    let mut last_inbound_at = Instant::now();

    loop {
        tokio::select! {
            changed = shutdown.changed() => {
                if changed.is_err() || *shutdown.borrow() {
                    let _ = ws_sink.send(WsMessage::Close(None)).await;
                    let _ = inbound_tx.send(InboundFeishuEvent::StatusChanged {
                        status: AccountStatus::Stopped,
                        reason: Some("已收到停止指令".to_owned()),
                    }).await;
                    return Ok(());
                }
            }
            _ = hb_ticker.tick() => {
                if let Some(limit) = inactivity_limit
                    && last_inbound_at.elapsed() > limit
                {
                    return Err(LarkPortError::Upstream {
                        message: format!(
                            "Frontier WebSocket 连续 {} 秒未收到服务端响应，触发主动重连",
                            last_inbound_at.elapsed().as_secs()
                        ),
                        retryable: true,
                    });
                }
                let hb = build_heartbeat_frame().encode_to_vec();
                ws_sink
                    .send(WsMessage::Binary(Bytes::from(hb)))
                    .await
                    .map_err(|err| LarkPortError::Upstream {
                        message: format!("发送 Frontier WebSocket 心跳帧失败：{err}"),
                        retryable: true,
                    })?;
            }
            incoming = ws_rx.next() => {
                let Some(frame_res) = incoming else {
                    if *shutdown.borrow() {
                        return Ok(());
                    }
                    return Err(LarkPortError::Upstream {
                        message: "Frontier WebSocket 连接被对端关闭".to_owned(),
                        retryable: true,
                    });
                };

                let ws_msg = frame_res.map_err(|err| LarkPortError::Upstream {
                    message: format!("读取 Frontier WebSocket 数据失败：{err}"),
                    retryable: true,
                })?;

                last_inbound_at = Instant::now();

                match ws_msg {
                    WsMessage::Ping(data) => {
                        ws_sink.send(WsMessage::Pong(data)).await.map_err(|err| {
                            LarkPortError::Upstream {
                                message: format!("发送 Frontier WebSocket Pong 失败：{err}"),
                                retryable: true,
                            }
                        })?;
                    }
                    WsMessage::Pong(_) | WsMessage::Frame(_) => {}
                    WsMessage::Close(close_frame) => {
                        if *shutdown.borrow() {
                            return Ok(());
                        }
                        return handle_ws_close_frame(ctx, close_frame, &inbound_tx).await;
                    }
                    WsMessage::Binary(bytes) => {
                        handle_ws_payload(
                            bytes.as_ref(),
                            &mut ws_sink,
                            ctx.http_gateway,
                            ctx.endpoints,
                            ctx.credentials,
                            ctx.account_id,
                            &inbound_tx,
                        ).await?;
                    }
                    WsMessage::Text(text) => {
                        handle_ws_payload(
                            text.as_bytes(),
                            &mut ws_sink,
                            ctx.http_gateway,
                            ctx.endpoints,
                            ctx.credentials,
                            ctx.account_id,
                            &inbound_tx,
                        ).await?;
                    }
                }
            }
        }
    }
}

async fn handle_ws_close_frame(
    ctx: &FrontierSessionContext<'_>,
    close_frame: Option<CloseFrame>,
    inbound_tx: &mpsc::Sender<InboundFeishuEvent>,
) -> Result<()> {
    let (code_num, reason_str) = match &close_frame {
        Some(cf) => (u16::from(cf.code), cf.reason.to_string()),
        None => (0, String::new()),
    };

    // 遇到 4301/4302 等疑似踢下线或凭证失效关闭码时，主动复核 `frontier_ticket` 区分真实过期与瞬断。
    let maybe_auth_kick = matches!(code_num, 4301 | 4302 | 4401 | 4403)
        || reason_str.to_ascii_lowercase().contains("auth")
        || reason_str.to_ascii_lowercase().contains("expired")
        || reason_str.to_ascii_lowercase().contains("kick");

    if maybe_auth_kick
        && let Err(err @ LarkPortError::AccountAuthExpired { .. }) = fetch_frontier_ticket(
            ctx.http_no_redirect,
            &ctx.endpoints.frontier_ticket_url,
            &ctx.endpoints.web_origin,
            &ctx.credentials.cookie_header(),
            Some(ctx.credentials.device_id.as_str()),
            ctx.account_id,
        )
        .await
    {
        let _ = inbound_tx
            .send(InboundFeishuEvent::StatusChanged {
                status: AccountStatus::AuthRequired,
                reason: Some(err.to_string()),
            })
            .await;
        return Err(err);
    }

    let detail = if code_num > 0 || !reason_str.is_empty() {
        format!("Frontier WebSocket 收到关闭帧（code={code_num}, reason={reason_str}）")
    } else {
        "Frontier WebSocket 收到关闭帧".to_owned()
    };
    Err(LarkPortError::Upstream {
        message: detail,
        retryable: true,
    })
}

async fn handle_ws_payload<S>(
    raw: &[u8],
    ws_sink: &mut S,
    http_gateway: &reqwest::Client,
    endpoints: &EndpointOverrides,
    credentials: &AccountCredentials,
    account_id: &str,
    inbound_tx: &mpsc::Sender<InboundFeishuEvent>,
) -> Result<()>
where
    S: futures::Sink<WsMessage, Error = tokio_tungstenite::tungstenite::Error> + Unpin,
{
    let unwrapped = match unwrap_ws_frame(raw) {
        Ok(u) => u,
        Err(err) => {
            warn!(account_id, error = %err, "忽略无法解码的 Frontier WebSocket 帧");
            return Ok(());
        }
    };

    match unwrapped {
        UnwrappedWsFrame::Empty { .. } => Ok(()),
        UnwrappedWsFrame::JsonControl { payload, .. } => {
            debug!(account_id, control = %payload, "收到 Frontier JSON 控制帧");
            Ok(())
        }
        UnwrappedWsFrame::Packet { packet, .. } => {
            let eff_cmd = packet_effective_cmd(&packet);
            // 对每条携带非空 `sid` 的下行数据帧立即回复 `cmd=1` ACK。
            if !packet.sid.trim().is_empty() && eff_cmd != CMD_ACK && eff_cmd != CMD_HEARTBEAT {
                let ack = build_ack_frame(&packet.sid).encode_to_vec();
                ws_sink
                    .send(WsMessage::Binary(Bytes::from(ack)))
                    .await
                    .map_err(|err| LarkPortError::Upstream {
                        message: format!("发送 Frontier WebSocket ACK 帧失败：{err}"),
                        retryable: true,
                    })?;
            }

            dispatch_packet(
                &packet,
                http_gateway,
                endpoints,
                credentials,
                account_id,
                inbound_tx,
                0,
            )
            .await
        }
    }
}

fn dispatch_packet<'a>(
    packet: &'a frontier::Packet,
    http_gateway: &'a reqwest::Client,
    endpoints: &'a EndpointOverrides,
    credentials: &'a AccountCredentials,
    account_id: &'a str,
    inbound_tx: &'a mpsc::Sender<InboundFeishuEvent>,
    depth: usize,
) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<()>> + Send + 'a>> {
    Box::pin(async move {
        if depth > 2 {
            return Ok(());
        }

        match packet_effective_cmd(packet) {
            CMD_ACK | CMD_HEARTBEAT => Ok(()),
            CMD_PUSH_MESSAGES => {
                let push = match decode_push_messages(&packet.payload) {
                    Ok(p) => p,
                    Err(err) => {
                        warn!(account_id, error = %err, "解码 cmd=6 PushMessagesRequest 失败");
                        return Ok(());
                    }
                };
                emit_push_messages(&push, &credentials.user_id, inbound_tx).await;
                Ok(())
            }
            CMD_PUSH_SID => {
                let sids = extract_packet_sids(packet);
                if sids.is_empty() {
                    return Ok(());
                }
                let pull_req = im::PullPacketsBySidsRequest { sids };
                let resp_pkt = call_gateway_packet(
                    http_gateway,
                    endpoints,
                    credentials,
                    account_id,
                    CMD_PULL_PACKETS_BY_SIDS,
                    pull_req.encode_to_vec(),
                    None,
                )
                .await?;
                let pulled = im::PullPacketsBySidsResponse::decode(resp_pkt.payload.as_slice())
                    .map_err(|err| LarkPortError::Upstream {
                        message: format!("解码 PullPacketsBySidsResponse 失败：{err}"),
                        retryable: false,
                    })?;
                let mut entries: Vec<(&String, &frontier::Packet)> =
                    pulled.packets.iter().collect();
                entries.sort_by_key(|(a, _)| *a);
                for (_, inner) in entries {
                    dispatch_packet(
                        inner,
                        http_gateway,
                        endpoints,
                        credentials,
                        account_id,
                        inbound_tx,
                        depth + 1,
                    )
                    .await?;
                }
                Ok(())
            }
            CMD_PUSH_BATCH_COPY_MESSAGES => {
                let fwd = match decode_batch_copy_messages(&packet.payload) {
                    Ok(f) => f,
                    Err(err) => {
                        warn!(
                            account_id,
                            error = %err,
                            "解码 cmd=134 PushBatchCopyMessages 失败"
                        );
                        return Ok(());
                    }
                };

                let mut collected: HashMap<String, NormalizedMessage> = HashMap::new();
                let mut recalled_events: Vec<InboundFeishuEvent> = Vec::new();
                let mut present_ids = HashSet::new();

                if let Some(last) = &fwd.last_message {
                    present_ids.insert(last.id.clone());
                    if is_raw_message_recalled(last) {
                        recalled_events.push(raw_message_to_recalled_event(last));
                    } else {
                        let norm = normalize_message_with_entities(
                            last,
                            false,
                            false,
                            None,
                            None,
                            &credentials.user_id,
                        );
                        collected.insert(norm.msg_id.clone(), norm);
                    }
                }

                let missing_ids: Vec<String> = fwd
                    .message_ids
                    .iter()
                    .filter(|&&id| id > 0)
                    .map(|id| id.to_string())
                    .filter(|id| !present_ids.contains(id.as_str()))
                    .collect();

                if !missing_ids.is_empty() {
                    let pull_req = im::PullMessagesByIdsRequest {
                        message_ids: missing_ids,
                    };
                    let resp_pkt = call_gateway_packet(
                        http_gateway,
                        endpoints,
                        credentials,
                        account_id,
                        CMD_PULL_MESSAGES_BY_IDS,
                        pull_req.encode_to_vec(),
                        None,
                    )
                    .await?;
                    let resp = im::PullMessagesByIdsResponse::decode(resp_pkt.payload.as_slice())
                        .map_err(|err| LarkPortError::Upstream {
                        message: format!("解码 PullMessagesByIdsResponse 失败：{err}"),
                        retryable: false,
                    })?;
                    for raw_msg in resp.messages.values() {
                        if is_raw_message_recalled(raw_msg) {
                            recalled_events.push(raw_message_to_recalled_event(raw_msg));
                            continue;
                        }
                        let norm = normalize_message_with_entities(
                            raw_msg,
                            false,
                            false,
                            None,
                            None,
                            &credentials.user_id,
                        );
                        collected.insert(norm.msg_id.clone(), norm);
                    }
                }

                let mut messages: Vec<NormalizedMessage> = collected.into_values().collect();
                messages.sort_by_key(|m| (m.position.unwrap_or(i64::MAX), m.created_at));
                if !messages.is_empty() {
                    let _ = inbound_tx
                        .send(InboundFeishuEvent::Messages {
                            messages,
                            mode: DeliveryMode::Realtime,
                        })
                        .await;
                }
                for evt in recalled_events {
                    let _ = inbound_tx.send(evt).await;
                }
                Ok(())
            }
            other => {
                debug!(
                    account_id,
                    cmd = other,
                    "忽略未处理的 Frontier WebSocket 命令"
                );
                Ok(())
            }
        }
    })
}

fn raw_message_to_recalled_event(raw: &im::Message) -> InboundFeishuEvent {
    let ts = raw_message_updated_ts(raw);
    let recalled_at = if ts > 0 {
        if ts >= 100_000_000_000 {
            DateTime::from_timestamp_millis(ts).unwrap_or_else(Utc::now)
        } else {
            DateTime::from_timestamp(ts, 0).unwrap_or_else(Utc::now)
        }
    } else {
        Utc::now()
    };
    InboundFeishuEvent::MessageRecalled {
        chat_id: raw_message_chat_id(raw).to_owned(),
        msg_id: raw.id.clone(),
        operator_id: (raw.remover_id > 0).then(|| raw.remover_id.to_string()),
        recalled_at,
    }
}

async fn emit_push_messages(
    push: &im::PushMessagesRequest,
    self_user_id: &str,
    inbound_tx: &mpsc::Sender<InboundFeishuEvent>,
) {
    let mut regular = Vec::new();
    let mut recalled = Vec::new();

    for raw in push.messages.values() {
        if is_raw_message_recalled(raw) {
            recalled.push(raw_message_to_recalled_event(raw));
            continue;
        }

        let at_me = push.messages_at_me.get(&raw.id).copied().unwrap_or(false);
        regular.push(normalize_message_with_entities(
            raw,
            at_me,
            false,
            None,
            None,
            self_user_id,
        ));
    }

    if !regular.is_empty() {
        regular.sort_by_key(|m| (m.position.unwrap_or(i64::MAX), m.created_at));
        let _ = inbound_tx
            .send(InboundFeishuEvent::Messages {
                messages: regular,
                mode: DeliveryMode::Realtime,
            })
            .await;
    }

    for evt in recalled {
        let _ = inbound_tx.send(evt).await;
    }
}
