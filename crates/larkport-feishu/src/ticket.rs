use larkport_types::{LarkPortError, Result};
use reqwest::StatusCode;
use reqwest::header::{COOKIE, LOCATION, ORIGIN, REFERER};

/// Ticket returned by the Feishu / Lark `frontier_ticket` probe endpoint.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FrontierTicket {
    pub ticket: String,
    pub device_id: Option<String>,
}

/// Probes the `frontier_ticket` endpoint to verify session health and acquire a short-lived
/// Frontier WebSocket connection ticket.
///
/// Strictly separates:
/// - **Transient network / 5xx / timeout errors** -> [`LarkPortError::Upstream`] (`retryable = true`)
/// - **Rate limiting (429)** -> [`LarkPortError::RateLimited`]
/// - **Real session logout / invalid cookie (401, 403, login redirect, auth error code)** ->
///   [`LarkPortError::AccountAuthExpired`] (`retryable = false`)
pub async fn fetch_frontier_ticket(
    client: &reqwest::Client,
    ticket_url: &str,
    web_origin: &str,
    cookie_header: &str,
    account_id: &str,
) -> Result<FrontierTicket> {
    let resp = client
        .get(ticket_url)
        .header(COOKIE, cookie_header)
        .header(ORIGIN, web_origin)
        .header(REFERER, format!("{}/", web_origin.trim_end_matches('/')))
        .send()
        .await
        .map_err(|err| LarkPortError::Upstream {
            message: format!("frontier_ticket network request failed: {err}"),
            retryable: true,
        })?;

    let status = resp.status();

    // Redirect to login page clearly signals session expiration.
    if status.is_redirection() {
        let location = resp
            .headers()
            .get(LOCATION)
            .and_then(|v| v.to_str().ok())
            .unwrap_or("");
        if looks_like_login_redirect(location) {
            return Err(LarkPortError::AccountAuthExpired {
                account_id: account_id.to_owned(),
                reason: format!("frontier_ticket redirected to login ({location})"),
            });
        }
        return Err(LarkPortError::Upstream {
            message: format!("frontier_ticket unexpected redirect {status} -> {location}"),
            retryable: true,
        });
    }

    if status == StatusCode::UNAUTHORIZED || status == StatusCode::FORBIDDEN {
        return Err(LarkPortError::AccountAuthExpired {
            account_id: account_id.to_owned(),
            reason: format!("frontier_ticket rejected session with HTTP {status}"),
        });
    }

    if status == StatusCode::TOO_MANY_REQUESTS {
        return Err(LarkPortError::RateLimited {
            message: "frontier_ticket rate limited (HTTP 429)".to_owned(),
            retry_after_ms: Some(5_000),
        });
    }

    if status.is_server_error() || status == StatusCode::REQUEST_TIMEOUT {
        return Err(LarkPortError::Upstream {
            message: format!("frontier_ticket transient upstream HTTP {status}"),
            retryable: true,
        });
    }

    let body_text = resp.text().await.map_err(|err| LarkPortError::Upstream {
        message: format!("failed to read frontier_ticket response body: {err}"),
        retryable: true,
    })?;

    if !status.is_success() {
        return Err(LarkPortError::Upstream {
            message: format!("frontier_ticket returned unexpected HTTP {status}: {body_text}"),
            retryable: true,
        });
    }

    // HTML login interstitial returned with HTTP 200 -> session expired.
    if body_text.trim_start().starts_with('<') {
        let lower = body_text.to_ascii_lowercase();
        if lower.contains("qrlogin") || lower.contains("login") || lower.contains("passport") {
            return Err(LarkPortError::AccountAuthExpired {
                account_id: account_id.to_owned(),
                reason: "frontier_ticket returned login HTML page".to_owned(),
            });
        }
        return Err(LarkPortError::Upstream {
            message: "frontier_ticket returned unexpected HTML response".to_owned(),
            retryable: true,
        });
    }

    let json: serde_json::Value =
        serde_json::from_str(&body_text).map_err(|err| LarkPortError::Upstream {
            message: format!("frontier_ticket returned invalid JSON: {err}"),
            retryable: true,
        })?;

    // Inspect explicit JSON error code / message before extracting ticket.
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
                format!("frontier_ticket auth error code {code}")
            } else {
                format!("frontier_ticket auth error (code={code}): {msg}")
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
                    reason: format!("frontier_ticket omitted ticket due to auth failure: {msg}"),
                });
            }
            Err(LarkPortError::Upstream {
                message: format!("frontier_ticket response missing ticket field (code={code})"),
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
