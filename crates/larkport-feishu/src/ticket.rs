use larkport_types::{LarkPortError, Result};
use reqwest::StatusCode;
use reqwest::header::{COOKIE, LOCATION, ORIGIN, REFERER};

/// 飞书 / Lark `frontier_ticket` 探活端点返回的连接票据。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FrontierTicket {
    pub ticket: String,
    pub device_id: Option<String>,
}

/// 探测 `frontier_ticket` 端点以校验会话有效性，并获取短时有效的 Frontier WebSocket 连接票据。
///
/// 严格区分以下三类异常：
/// - **瞬时网络 / 5xx / 超时错误** -> [`LarkPortError::Upstream`]（`retryable = true`）
/// - **触发限流（HTTP 429）** -> [`LarkPortError::RateLimited`]
/// - **真实登出或 Cookie 失效（401、403、跳转登录页、鉴权错误码）** ->
///   [`LarkPortError::AccountAuthExpired`]（`retryable = false`）
pub async fn fetch_frontier_ticket(
    client: &reqwest::Client,
    ticket_url: &str,
    web_origin: &str,
    cookie_header: &str,
    device_id: Option<&str>,
    account_id: &str,
) -> Result<FrontierTicket> {
    let mut req = client
        .get(ticket_url)
        .header(COOKIE, cookie_header)
        .header(ORIGIN, web_origin)
        .header(REFERER, format!("{}/", web_origin.trim_end_matches('/')));
    if let Some(did) = device_id.map(str::trim).filter(|s| !s.is_empty()) {
        req = req.query(&[("local_device_id", did)]);
    }
    let resp = req
        .send()
        .await
        .map_err(|err| LarkPortError::Upstream {
            message: format!("frontier_ticket 网络请求失败：{err}"),
            retryable: true,
        })?;

    let status = resp.status();

    // 重定向至登录页明确表示当前会话已过期。
    if status.is_redirection() {
        let location = resp
            .headers()
            .get(LOCATION)
            .and_then(|v| v.to_str().ok())
            .unwrap_or("");
        if looks_like_login_redirect(location) {
            return Err(LarkPortError::AccountAuthExpired {
                account_id: account_id.to_owned(),
                reason: format!("frontier_ticket 重定向至登录页（{location}）"),
            });
        }
        return Err(LarkPortError::Upstream {
            message: format!("frontier_ticket 返回非预期重定向 {status} -> {location}"),
            retryable: true,
        });
    }

    if status == StatusCode::UNAUTHORIZED || status == StatusCode::FORBIDDEN {
        return Err(LarkPortError::AccountAuthExpired {
            account_id: account_id.to_owned(),
            reason: format!("frontier_ticket 拒绝当前会话（HTTP {status}）"),
        });
    }

    if status == StatusCode::TOO_MANY_REQUESTS {
        return Err(LarkPortError::RateLimited {
            message: "frontier_ticket 触发限流（HTTP 429）".to_owned(),
            retry_after_ms: Some(5_000),
        });
    }

    if status.is_server_error() || status == StatusCode::REQUEST_TIMEOUT {
        return Err(LarkPortError::Upstream {
            message: format!("frontier_ticket 遇到临时上游异常（HTTP {status}）"),
            retryable: true,
        });
    }

    let body_text = resp.text().await.map_err(|err| LarkPortError::Upstream {
        message: format!("读取 frontier_ticket 响应体失败：{err}"),
        retryable: true,
    })?;

    if !status.is_success() {
        return Err(LarkPortError::Upstream {
            message: format!("frontier_ticket 返回非预期状态 HTTP {status}：{body_text}"),
            retryable: true,
        });
    }

    // HTTP 200 下返回 HTML 登录过渡页同样表示会话已过期。
    if body_text.trim_start().starts_with('<') {
        let lower = body_text.to_ascii_lowercase();
        if lower.contains("qrlogin") || lower.contains("login") || lower.contains("passport") {
            return Err(LarkPortError::AccountAuthExpired {
                account_id: account_id.to_owned(),
                reason: "frontier_ticket 返回了登录 HTML 页面".to_owned(),
            });
        }
        return Err(LarkPortError::Upstream {
            message: "frontier_ticket 返回了非预期 HTML 响应".to_owned(),
            retryable: true,
        });
    }

    let json: serde_json::Value =
        serde_json::from_str(&body_text).map_err(|err| LarkPortError::Upstream {
            message: format!("frontier_ticket 返回的 JSON 格式无效：{err}"),
            retryable: true,
        })?;

    // 提取 ticket 前先检查显式 JSON 错误码与错误消息。
    let code = json
        .get("code")
        .or_else(|| json.get("status"))
        .and_then(serde_json::Value::as_i64)
        .unwrap_or(0);

    let msg = json
        .get("message")
        .or_else(|| json.get("msg"))
        .or_else(|| json.get("error"))
        .and_then(serde_json::Value::as_str)
        .unwrap_or("");

    if is_auth_expired_code(code) || (code != 0 && looks_like_auth_expired_message(msg)) {
        return Err(LarkPortError::AccountAuthExpired {
            account_id: account_id.to_owned(),
            reason: if msg.is_empty() {
                format!("frontier_ticket 返回鉴权错误码 {code}")
            } else {
                format!("frontier_ticket 鉴权错误（code={code}）：{msg}")
            },
        });
    }

    let ticket = json
        .get("ticket")
        .or_else(|| json.pointer("/data/ticket"))
        .and_then(serde_json::Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_owned);

    let device_id = json
        .get("device_id")
        .or_else(|| json.pointer("/data/device_id"))
        .and_then(serde_json::Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_owned);

    match ticket {
        Some(ticket) => Ok(FrontierTicket { ticket, device_id }),
        None => {
            if looks_like_auth_expired_message(msg) || looks_like_auth_expired_message(&body_text) {
                return Err(LarkPortError::AccountAuthExpired {
                    account_id: account_id.to_owned(),
                    reason: format!("frontier_ticket 因鉴权失败未返回 ticket：{msg}"),
                });
            }
            Err(LarkPortError::Upstream {
                message: format!("frontier_ticket 响应缺少 ticket 字段（code={code}）"),
                retryable: true,
            })
        }
    }
}

pub(crate) fn is_auth_expired_code(code: i64) -> bool {
    matches!(
        code,
        401 | 403 | 4001 | 4003 | 10001 | 10003 | 20001 | 20002 | 20003 | 20005 | 99991663
    )
}

pub(crate) fn looks_like_auth_expired_message(text: &str) -> bool {
    let lower = text.to_ascii_lowercase();
    lower.contains("not logged in")
        || lower.contains("unauthenticated")
        || lower.contains("unauthorized")
        || lower.contains("session expired")
        || lower.contains("invalid session")
        || lower.contains("login required")
        || lower.contains("token expired")
        || lower.contains("cookie expired")
        || text.contains("未登录")
        || text.contains("登录失效")
        || text.contains("会话过期")
}

fn looks_like_login_redirect(location: &str) -> bool {
    let lower = location.to_ascii_lowercase();
    lower.contains("/login")
        || lower.contains("qrlogin")
        || lower.contains("/accounts/page")
        || lower.contains("passport")
}
