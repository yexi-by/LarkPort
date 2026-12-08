use larkport_proto::frontier;
use larkport_types::{AccountCredentials, LarkPortError, Result};
use prost::Message as _;
use reqwest::StatusCode;
use reqwest::header::{CONTENT_TYPE, COOKIE, ORIGIN, REFERER};
use uuid::Uuid;

use crate::endpoints::EndpointOverrides;
use crate::ticket::is_auth_expired_code;

// Canonical IM Gateway / Frontier command IDs aligned with `proto/generated/cmd_map.json`.
pub const CMD_ACK: i32 = 1;
pub const CMD_HEARTBEAT: i32 = 4;
pub const CMD_PUT_MESSAGE: i32 = 5;
pub const CMD_PUSH_MESSAGES: i32 = 6;
pub const CMD_PULL_MESSAGES_BY_IDS: i32 = 11;
pub const CMD_PULL_MESSAGES_BY_POSITIONS: i32 = 12;
pub const CMD_PULL_CHATS_BY_IDS: i32 = 13;
pub const CMD_PULL_CHATTERS_BY_IDS: i32 = 14;
pub const CMD_CREATE_CHAT: i32 = 15;
pub const CMD_DELETE_MESSAGE: i32 = 21;
pub const CMD_PUT_READ_MESSAGES: i32 = 22;
pub const CMD_PUT_REACTION: i32 = 25;
pub const CMD_DELETE_REACTION: i32 = 26;
pub const CMD_PUT_TRANSMIT_MESSAGE: i32 = 31;
pub const CMD_PUT_MERGE_FORWARD_MESSAGE: i32 = 32;
pub const CMD_PULL_FEED_CARDS: i32 = 41;
pub const CMD_SEARCH: i32 = 51;
pub const CMD_PUSH_BATCH_COPY_MESSAGES: i32 = 134;
pub const CMD_PULL_PACKETS_BY_SIDS: i32 = 1001;
pub const CMD_PUSH_SID: i32 = 6000;

/// Executes a binary Protobuf RPC against `POST {internal_api_origin}/im/gateway/`.
pub(crate) async fn call_gateway_packet(
    client: &reqwest::Client,
    endpoints: &EndpointOverrides,
    credentials: &AccountCredentials,
    account_id: &str,
    cmd: i32,
    payload: Vec<u8>,
    cid: Option<&str>,
) -> Result<frontier::Packet> {
    let request_id = Uuid::new_v4().to_string();
    let req_packet = frontier::Packet {
        sid: String::new(),
        payload_type: frontier::PayloadType::Pb2 as i32,
        cmd,
        status: 0,
        payload,
        cid: cid.unwrap_or_default().to_owned(),
        ..Default::default()
    };

    let mut req = client
        .post(endpoints.im_gateway_url())
        .header(CONTENT_TYPE, "application/x-protobuf")
        .header(COOKIE, credentials.cookie_header())
        .header(ORIGIN, &endpoints.web_origin)
        .header(
            REFERER,
            format!("{}/", endpoints.web_origin.trim_end_matches('/')),
        )
        .header("x-command", cmd.to_string())
        .header("x-lgw-os-type", "3")
        .header("x-lgw-terminal-type", "2")
        .header("x-request-id", &request_id)
        .header("x-locale", credentials.region.default_locale())
        .body(req_packet.encode_to_vec());

    if let Some(csrf) = &credentials.csrf_token
        && !csrf.is_empty()
    {
        req = req.header("x-csrf-token", csrf);
    }

    let resp = req.send().await.map_err(|err| LarkPortError::Upstream {
        message: format!("im/gateway cmd={cmd} transport error: {err}"),
        retryable: true,
    })?;

    let status = resp.status();
    if status == StatusCode::UNAUTHORIZED || status == StatusCode::FORBIDDEN {
        return Err(LarkPortError::AccountAuthExpired {
            account_id: account_id.to_owned(),
            reason: format!("im/gateway cmd={cmd} rejected session with HTTP {status}"),
        });
    }
    if status == StatusCode::TOO_MANY_REQUESTS {
        return Err(LarkPortError::RateLimited {
            message: format!("im/gateway cmd={cmd} rate limited (HTTP 429)"),
            retry_after_ms: Some(3_000),
        });
    }
    if status.is_server_error() || status == StatusCode::REQUEST_TIMEOUT {
        return Err(LarkPortError::Upstream {
            message: format!("im/gateway cmd={cmd} transient HTTP {status}"),
            retryable: true,
        });
    }
    if !status.is_success() {
        let err_text = resp.text().await.unwrap_or_default();
        return Err(LarkPortError::Upstream {
            message: format!("im/gateway cmd={cmd} returned HTTP {status}: {err_text}"),
            retryable: false,
        });
    }

    let body = resp.bytes().await.map_err(|err| LarkPortError::Upstream {
        message: format!("failed to read im/gateway cmd={cmd} body: {err}"),
        retryable: true,
    })?;

    let resp_packet =
        frontier::Packet::decode(body.as_ref()).map_err(|err| LarkPortError::Upstream {
            message: format!("failed to decode im/gateway cmd={cmd} Packet response: {err}"),
            retryable: false,
        })?;

    if resp_packet.status != 0 && resp_packet.status != 200 {
        let code = i64::from(resp_packet.status);
        if is_auth_expired_code(code) {
            return Err(LarkPortError::AccountAuthExpired {
                account_id: account_id.to_owned(),
                reason: format!("im/gateway cmd={cmd} returned auth-expired status={code}"),
            });
        }
        if matches!(code, 429 | 10014 | 10015) {
            return Err(LarkPortError::RateLimited {
                message: format!("im/gateway cmd={cmd} returned rate-limit status={code}"),
                retry_after_ms: Some(3_000),
            });
        }
        return Err(LarkPortError::Upstream {
            message: format!("im/gateway cmd={cmd} returned packet error status={code}"),
            retryable: (500..600).contains(&code),
        });
    }

    Ok(resp_packet)
}
