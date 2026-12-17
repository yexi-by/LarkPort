use larkport_proto::frontier;
use larkport_types::{AccountCredentials, LarkPortError, Result};
use prost::Message as _;
use reqwest::StatusCode;
use reqwest::header::{CONTENT_TYPE, COOKIE, ORIGIN, REFERER};
use uuid::Uuid;

use crate::endpoints::{DEFAULT_WEB_VERSION, EndpointOverrides};
use crate::ticket::is_auth_expired_code;

// 与线上飞书 Web 及 `proto/generated/cmd_map.json` 对齐的真实 IM 网关 / Frontier 命令 ID。
pub const CMD_ACK: i32 = 1;
pub const CMD_HEARTBEAT: i32 = 4;
pub const CMD_PUT_MESSAGE: i32 = 5;
pub const CMD_PUSH_MESSAGES: i32 = 6;
pub const CMD_PULL_CHAT_MESSAGES: i32 = 7;
pub const CMD_PULL_MESSAGES_BY_IDS: i32 = 8;
pub const CMD_DELETE_MESSAGE: i32 = 9;
pub const CMD_CREATE_CHAT: i32 = 13;
pub const CMD_PUT_REACTION: i32 = 25;
pub const CMD_DELETE_REACTION: i32 = 26;
pub const CMD_PULL_RECENT_CHATS: i32 = 33;
pub const CMD_PUT_READ_MESSAGES: i32 = 40;
pub const CMD_PULL_MESSAGES_BY_POSITIONS: i32 = 43;
pub const CMD_PULL_CHAT_CHATTERS: i32 = 44;
pub const CMD_PULL_CHATTERS_BY_IDS: i32 = 46;
pub const CMD_PUT_P2P_CHATS: i32 = 50;
pub const CMD_PUT_TRANSMIT_MESSAGE: i32 = 51;
pub const CMD_PULL_CHATS_BY_IDS: i32 = 64;
pub const CMD_PATCH_GROUP_CHAT: i32 = 72;
pub const CMD_PUSH_BATCH_COPY_MESSAGES: i32 = 134;
pub const CMD_PULL_FEED_CARDS: i32 = 1000;
pub const CMD_PUT_MERGE_FORWARD_MESSAGE: i32 = 1201;
pub const CMD_PULL_CONTACTS: i32 = 5008;
pub const CMD_PULL_USER_PROFILE: i32 = 5017;
pub const CMD_BATCH_PULL_USER_PROFILE: i32 = 5026;
pub const CMD_PATCH_USER_MEMO: i32 = 5036;
pub const CMD_PUT_USER_ALIAS: i32 = 5400;
pub const CMD_PUSH_SID: i32 = 6000;
pub const CMD_UNIVERSAL_SEARCH: i32 = 11021;
pub const CMD_PULL_PACKETS_BY_SIDS: i32 = 12001;

/// 向 `POST {internal_api_origin}/im/gateway/` 发起二进制 Protobuf RPC 请求。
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

    let app_id = credentials
        .tea_app_id
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .unwrap_or("161471");

    let mut req = client
        .post(endpoints.im_gateway_url())
        .header(CONTENT_TYPE, "application/x-protobuf")
        .header("accept", "*/*")
        .header(COOKIE, credentials.cookie_header())
        .header(ORIGIN, &endpoints.web_origin)
        .header(
            REFERER,
            format!("{}/", endpoints.web_origin.trim_end_matches('/')),
        )
        .header("x-appid", app_id)
        .header("x-command", cmd.to_string())
        .header("x-command-version", DEFAULT_WEB_VERSION)
        .header("x-lgw-os-type", "1")
        .header("x-lgw-terminal-type", "2")
        .header("x-source", "web")
        .header("x-web-version", DEFAULT_WEB_VERSION)
        .header("x-request-id", &request_id)
        .header("locale", credentials.region.default_locale())
        .header("x-locale", credentials.region.default_locale())
        .body(req_packet.encode_to_vec());

    if let Some(csrf) = &credentials.csrf_token
        && !csrf.is_empty()
    {
        req = req.header("x-csrf-token", csrf);
    }

    let resp = req.send().await.map_err(|err| LarkPortError::Upstream {
        message: format!("im/gateway cmd={cmd} 网络传输错误：{err}"),
        retryable: true,
    })?;

    let status = resp.status();
    if status == StatusCode::UNAUTHORIZED || status == StatusCode::FORBIDDEN {
        let body = resp.bytes().await.unwrap_or_default();
        let detail = format_gateway_error_body(&body);
        return Err(LarkPortError::AccountAuthExpired {
            account_id: account_id.to_owned(),
            reason: if detail.is_empty() {
                format!("im/gateway cmd={cmd} 拒绝当前会话（HTTP {status}）")
            } else {
                format!("im/gateway cmd={cmd} 拒绝当前会话（HTTP {status}：{detail}）")
            },
        });
    }
    if status == StatusCode::TOO_MANY_REQUESTS {
        return Err(LarkPortError::RateLimited {
            message: format!("im/gateway cmd={cmd} 触发限流（HTTP 429）"),
            retry_after_ms: Some(3_000),
        });
    }
    if status.is_server_error() || status == StatusCode::REQUEST_TIMEOUT {
        let body = resp.bytes().await.unwrap_or_default();
        let detail = format_gateway_error_body(&body);
        return Err(LarkPortError::Upstream {
            message: if detail.is_empty() {
                format!("im/gateway cmd={cmd} 遇到临时上游异常（HTTP {status}）")
            } else {
                format!("im/gateway cmd={cmd} 遇到临时上游异常（HTTP {status}：{detail}）")
            },
            retryable: true,
        });
    }
    if !status.is_success() {
        let body = resp.bytes().await.unwrap_or_default();
        let detail = format_gateway_error_body(&body);
        return Err(LarkPortError::Upstream {
            message: format!("im/gateway cmd={cmd} 返回异常状态 HTTP {status}：{detail}"),
            retryable: false,
        });
    }

    let body = resp.bytes().await.map_err(|err| LarkPortError::Upstream {
        message: format!("读取 im/gateway cmd={cmd} 响应体失败：{err}"),
        retryable: true,
    })?;

    let resp_packet =
        frontier::Packet::decode(body.as_ref()).map_err(|err| LarkPortError::Upstream {
            message: format!("解码 im/gateway cmd={cmd} Packet 响应失败：{err}"),
            retryable: false,
        })?;

    if resp_packet.status != 0 && resp_packet.status != 200 {
        let code = i64::from(resp_packet.status);
        let err_detail = format_gateway_error_body(&resp_packet.payload);
        if is_auth_expired_code(code) {
            return Err(LarkPortError::AccountAuthExpired {
                account_id: account_id.to_owned(),
                reason: format!("im/gateway cmd={cmd} 返回登录态失效状态码 status={code}"),
            });
        }
        if matches!(code, 429 | 10014 | 10015) {
            return Err(LarkPortError::RateLimited {
                message: format!("im/gateway cmd={cmd} 返回限流状态码 status={code}"),
                retry_after_ms: Some(3_000),
            });
        }
        let detail_suffix = if err_detail.is_empty() {
            String::new()
        } else {
            format!("（{err_detail}）")
        };
        return Err(LarkPortError::Upstream {
            message: format!(
                "im/gateway cmd={cmd} 返回数据包错误状态码 status={code}{detail_suffix}"
            ),
            retryable: (500..600).contains(&code),
        });
    }

    Ok(resp_packet)
}

/// 将 `/im/gateway/` 异常响应体尝试解析为 `errors.LarkError`（先解码外层 Packet，再解码 LarkError，最后回退 UTF-8）。
pub(crate) fn format_gateway_error_body(body: &[u8]) -> String {
    if body.is_empty() {
        return String::new();
    }
    if let Ok(pkt) = frontier::Packet::decode(body)
        && !pkt.payload.is_empty()
        && let Some(msg) = decode_lark_error(&pkt.payload)
    {
        return msg;
    }
    if let Some(msg) = decode_lark_error(body) {
        return msg;
    }
    let text = String::from_utf8_lossy(body);
    let cleaned: String = text
        .chars()
        .filter(|c| !c.is_control() || *c == ' ' || *c == '\n')
        .take(300)
        .collect();
    cleaned.trim().to_owned()
}

fn decode_lark_error(bytes: &[u8]) -> Option<String> {
    let err = frontier::LarkError::decode(bytes).ok()?;
    let mut parts = Vec::new();
    if err.code != 0 {
        parts.push(format!("code={}", err.code));
    }
    if !err.message.trim().is_empty() {
        parts.push(err.message.trim().to_owned());
    }
    if !err.user_err_message.trim().is_empty() && err.user_err_message.trim() != err.message.trim()
    {
        parts.push(err.user_err_message.trim().to_owned());
    }
    if !err.request_id.trim().is_empty() {
        parts.push(format!("req_id={}", err.request_id.trim()));
    }
    if parts.is_empty() {
        None
    } else {
        Some(parts.join(", "))
    }
}
