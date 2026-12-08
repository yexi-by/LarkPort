use std::collections::{HashMap, HashSet};
use std::time::Duration;

use bytes::Bytes;
use chrono::{DateTime, Utc};
use futures::{SinkExt as _, StreamExt as _};
use larkport_proto::{
    UnwrappedWsFrame, build_ack_frame, build_heartbeat_frame, decode_batch_copy_messages,
    decode_push_messages, extract_packet_sids, frontier, im, normalize_message_with_entities,
    unwrap_ws_frame,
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
use tracing::{debug, warn};
use url::Url;

use crate::auth::{default_app_key_for_region, default_tea_app_id_for_region};
use crate::endpoints::{DEFAULT_USER_AGENT, EndpointOverrides};
use crate::gateway::{
    CMD_ACK, CMD_HEARTBEAT, CMD_PULL_MESSAGES_BY_IDS, CMD_PULL_PACKETS_BY_SIDS,
    CMD_PUSH_BATCH_COPY_MESSAGES, CMD_PUSH_MESSAGES, CMD_PUSH_SID, call_gateway_packet,
};
use crate::ticket::fetch_frontier_ticket;

/// Frontier handshake access-key salt documented in Feishu Web protocol.
pub const FRONTIER_ACCESS_KEY_SALT: &str = "f8a69f1719916z";
/// Default Frontier WebSocket keepalive heartbeat interval (30 seconds).
pub const DEFAULT_HEARTBEAT_INTERVAL: Duration = Duration::from_secs(30);

/// Computes the Frontier WebSocket `access_key` as lowercase hex
/// `MD5("2" + app_key + device_id + "f8a69f1719916z")`.
#[must_use]
pub fn compute_frontier_access_key(app_key: &str, device_id: &str) -> String {
    let mut hasher = Md5::new();
    hasher.update(b"2");
    hasher.update(app_key.as_bytes());
    hasher.update(device_id.as_bytes());
    hasher.update(FRONTIER_ACCESS_KEY_SALT.as_bytes());
    hex::encode(hasher.finalize())
}

/// Builds the full Frontier WebSocket connection URL including `access_key`, `ticket`,
/// `device_id`, `aid`, and `accept_encoding=gzip`.
pub fn build_frontier_ws_url(
    base_ws_url: &str,
    ticket: &str,
    app_key: &str,
    device_id: &str,
    tea_app_id: &str,
) -> Result<Url> {
    let mut url = Url::parse(base_ws_url).map_err(|err| {
        LarkPortError::InvalidArgument(format!("invalid Frontier WS URL '{base_ws_url}': {err}"))
    })?;
    let access_key = compute_frontier_access_key(app_key, device_id);
    url.query_pairs_mut()
        .append_pair("fpid", "2")
        .append_pair("aid", tea_app_id)
        .append_pair("device_id", device_id)
        .append_pair("access_key", &access_key)
        .append_pair("ticket", ticket)
        .append_pair("accept_encoding", "gzip")
        .append_pair("pl", "0")
        .append_pair("ne", "1")
        .append_pair("f", "1")
        .append_pair("os", "web");
    Ok(url)
}

/// Shared configuration & transport context for a Frontier WebSocket session.
pub(crate) struct FrontierSessionContext<'a> {
    pub http_no_redirect: &'a reqwest::Client,
    pub http_gateway: &'a reqwest::Client,
    pub endpoints: &'a EndpointOverrides,
    pub credentials: &'a AccountCredentials,
    pub account_id: &'a str,
    pub heartbeat_interval: Duration,
}

/// Runs a single Frontier WebSocket session lifecycle:
/// 1. Probes `frontier_ticket` (propagating `AccountAuthExpired` immediately).
/// 2. Connects to Frontier WS with `access_key` + isolated account cookies.
/// 3. Sends periodic `cmd=4` heartbeats, immediately replies `cmd=1` ACKs for frames with `sid`,
///    and dispatches `cmd=6`, `cmd=6000` (pull packets by SIDs), and `cmd=134` (pull missing batch
///    copy message IDs).
/// 4. Exits cleanly when `shutdown` transitions to `true`.
pub(crate) async fn run_frontier_session(
    ctx: &FrontierSessionContext<'_>,
    inbound_tx: mpsc::Sender<InboundFeishuEvent>,
    mut shutdown: watch::Receiver<bool>,
) -> Result<()> {
    if *shutdown.borrow() {
        return Ok(());
    }

    // Step 1: Probe `frontier_ticket` to distinguish real session expiration from transient errors.
    let ticket_info = match fetch_frontier_ticket(
        ctx.http_no_redirect,
        &ctx.endpoints.frontier_ticket_url,
        &ctx.endpoints.web_origin,
        &ctx.credentials.cookie_header(),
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

    let app_key = ctx
        .credentials
        .app_key
        .as_deref()
        .filter(|s| !s.trim().is_empty())
        .unwrap_or_else(|| default_app_key_for_region(ctx.credentials.region));
    let tea_app_id = ctx
        .credentials
        .tea_app_id
        .as_deref()
        .filter(|s| !s.trim().is_empty())
        .unwrap_or_else(|| default_tea_app_id_for_region(ctx.credentials.region));
    let device_id = if !ctx.credentials.device_id.trim().is_empty() {
        ctx.credentials.device_id.as_str()
    } else {
        ticket_info.device_id.as_deref().unwrap_or("larkport-web")
    };

    let ws_url = build_frontier_ws_url(
        &ctx.endpoints.frontier_ws_url,
        &ticket_info.ticket,
        app_key,
        device_id,
        tea_app_id,
    )?;

    let mut ws_req = ws_url.as_str().into_client_request().map_err(|err| {
        LarkPortError::Internal(format!("failed to construct Frontier WS request: {err}"))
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

    let (ws_stream, _response) =
        tokio_tungstenite::connect_async(ws_req)
            .await
            .map_err(|err| LarkPortError::Upstream {
                message: format!("Frontier WS connect failed: {err}"),
                retryable: true,
            })?;

    let _ = inbound_tx
        .send(InboundFeishuEvent::StatusChanged {
            status: AccountStatus::Running,
            reason: None,
        })
        .await;

    let (mut ws_sink, mut ws_rx) = ws_stream.split();
    let mut hb_ticker = tokio::time::interval(ctx.heartbeat_interval);
    hb_ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    // Consume the immediate first tick so first heartbeat fires after `heartbeat_interval`.
    hb_ticker.tick().await;

    loop {
        tokio::select! {
            changed = shutdown.changed() => {
                if changed.is_err() || *shutdown.borrow() {
                    let _ = ws_sink.send(WsMessage::Close(None)).await;
                    let _ = inbound_tx.send(InboundFeishuEvent::StatusChanged {
                        status: AccountStatus::Stopped,
                        reason: Some("shutdown requested".to_owned()),
                    }).await;
                    return Ok(());
                }
            }
            _ = hb_ticker.tick() => {
                let hb = build_heartbeat_frame().encode_to_vec();
                ws_sink
                    .send(WsMessage::Binary(Bytes::from(hb)))
                    .await
                    .map_err(|err| LarkPortError::Upstream {
                        message: format!("Frontier WS heartbeat send failed: {err}"),
                        retryable: true,
                    })?;
            }
            incoming = ws_rx.next() => {
                let Some(frame_res) = incoming else {
                    if *shutdown.borrow() {
                        return Ok(());
                    }
                    return Err(LarkPortError::Upstream {
                        message: "Frontier WS stream closed by peer".to_owned(),
                        retryable: true,
                    });
                };

                let ws_msg = frame_res.map_err(|err| LarkPortError::Upstream {
                    message: format!("Frontier WS read error: {err}"),
                    retryable: true,
                })?;

                match ws_msg {
                    WsMessage::Ping(data) => {
                        ws_sink.send(WsMessage::Pong(data)).await.map_err(|err| {
                            LarkPortError::Upstream {
                                message: format!("Frontier WS pong failed: {err}"),
                                retryable: true,
                            }
                        })?;
                    }
                    WsMessage::Pong(_) | WsMessage::Frame(_) => {}
                    WsMessage::Close(_) => {
                        if *shutdown.borrow() {
                            return Ok(());
                        }
                        return Err(LarkPortError::Upstream {
                            message: "Frontier WS received close frame".to_owned(),
                            retryable: true,
                        });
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
            warn!(account_id, error = %err, "ignoring undecodable Frontier WS frame");
            return Ok(());
        }
    };

    match unwrapped {
        UnwrappedWsFrame::Empty { .. } => Ok(()),
        UnwrappedWsFrame::JsonControl { payload, .. } => {
            debug!(account_id, control = %payload, "received Frontier JSON control frame");
            Ok(())
        }
        UnwrappedWsFrame::Packet { packet, .. } => {
            // Instant cmd=1 ACK for every downstream frame carrying a non-empty `sid`.
            if !packet.sid.trim().is_empty()
                && packet.cmd != CMD_ACK
                && packet.cmd != CMD_HEARTBEAT
            {
                let ack = build_ack_frame(&packet.sid).encode_to_vec();
                ws_sink
                    .send(WsMessage::Binary(Bytes::from(ack)))
                    .await
                    .map_err(|err| LarkPortError::Upstream {
                        message: format!("Frontier WS ACK send failed: {err}"),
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

        match packet.cmd {
            CMD_ACK | CMD_HEARTBEAT => Ok(()),
            CMD_PUSH_MESSAGES => {
                let push = match decode_push_messages(&packet.payload) {
                    Ok(p) => p,
                    Err(err) => {
                        warn!(account_id, error = %err, "failed to decode cmd=6 PushMessagesRequest");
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
                        message: format!("failed to decode PullPacketsBySidsResponse: {err}"),
                        retryable: false,
                    })?;
                for inner in &pulled.packets {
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
                            "failed to decode cmd=134 PushMessageForwardRequest"
                        );
                        return Ok(());
                    }
                };

                let mut collected: HashMap<String, NormalizedMessage> = HashMap::new();
                let mut present_ids = HashSet::new();

                if let Some(last) = &fwd.last_message {
                    present_ids.insert(last.id.clone());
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

                let missing_ids: Vec<String> = fwd
                    .message_ids
                    .iter()
                    .filter(|id| !id.trim().is_empty() && !present_ids.contains(id.as_str()))
                    .cloned()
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
                            message: format!("failed to decode PullMessagesByIdsResponse: {err}"),
                            retryable: false,
                        })?;
                    for raw_msg in resp.messages.values() {
                        let chat = resp.chats.get(&raw_msg.chat_id);
                        let sender = resp.chatters.get(&raw_msg.from_id);
                        let norm = normalize_message_with_entities(
                            raw_msg,
                            false,
                            false,
                            chat,
                            sender,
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
                Ok(())
            }
            other => {
                debug!(account_id, cmd = other, "ignoring unhandled Frontier WS command");
                Ok(())
            }
        }
    })
}

async fn emit_push_messages(
    push: &im::PushMessagesRequest,
    self_user_id: &str,
    inbound_tx: &mpsc::Sender<InboundFeishuEvent>,
) {
    let at_me_set: HashSet<&str> = push.message_ids_at_me.iter().map(String::as_str).collect();
    let mut regular = Vec::new();
    let mut recalled = Vec::new();

    for raw in push.messages.values() {
        if raw.is_recalled {
            let recalled_at = if raw.update_time > 0 {
                if raw.update_time >= 100_000_000_000 {
                    DateTime::from_timestamp_millis(raw.update_time).unwrap_or_else(Utc::now)
                } else {
                    DateTime::from_timestamp(raw.update_time, 0).unwrap_or_else(Utc::now)
                }
            } else {
                Utc::now()
            };
            recalled.push(InboundFeishuEvent::MessageRecalled {
                chat_id: raw.chat_id.clone(),
                msg_id: raw.id.clone(),
                operator_id: (!raw.recaller_id.trim().is_empty()).then(|| raw.recaller_id.clone()),
                recalled_at,
            });
            continue;
        }

        let chat = push.chats.get(&raw.chat_id);
        let sender = push.chatters.get(&raw.from_id);
        let at_me = at_me_set.contains(raw.id.as_str());
        regular.push(normalize_message_with_entities(
            raw,
            at_me,
            false,
            chat,
            sender,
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
