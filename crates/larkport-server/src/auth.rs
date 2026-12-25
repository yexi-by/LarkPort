use axum::extract::{Request, State};
use axum::http::header::{AUTHORIZATION, COOKIE};
use axum::http::{HeaderMap, HeaderValue, Method};
use axum::middleware::Next;
use axum::response::{IntoResponse, Response};
use chrono::{DateTime, Duration, Utc};
use hmac::{Hmac, KeyInit, Mac};
use larkport_types::LarkPortError;
use rand::Rng;
use sha2::Sha256;

use crate::AppState;
use crate::error::AppError;

type HmacSha256 = Hmac<Sha256>;

/// 严禁在 URL 查询参数中出现的令牌键名，防止 Bearer 密钥通过 URL 或代理日志泄漏。
const FORBIDDEN_TOKEN_QUERY_KEYS: &[&str] = &["token", "auth_token", "access_token", "api_key"];

/// Web 控制台 HttpOnly 会话 Cookie 名称。
pub(crate) const WEB_SESSION_COOKIE_NAME: &str = "larkport_session";

/// Web 控制台会话默认有效期（30 天）。
pub(crate) const WEB_SESSION_TTL_SECS: i64 = 30 * 24 * 3600;

const WEB_SESSION_DOMAIN_PREFIX: &str = "larkport-web-session:v1:";

/// 以恒定时间比较两个字节切片的内容。
///
/// 校验单一 Bearer API 密钥与会话签名时防止因提前返回而产生时序侧信道泄漏。
#[must_use]
pub(crate) fn constant_time_eq(a: &[u8], b: &[u8]) -> bool {
    let mut diff = a.len() ^ b.len();
    let max_len = a.len().max(b.len());
    for i in 0..max_len {
        let lhs = a.get(i).copied().unwrap_or(0);
        let rhs = b.get(i).copied().unwrap_or(0);
        diff |= usize::from(lhs ^ rhs);
    }
    std::hint::black_box(diff) == 0
}

/// 若 URI 查询字符串中包含禁止传递的密钥或令牌参数，则返回 `true`。
#[must_use]
pub(crate) fn has_forbidden_query_token(query: Option<&str>) -> bool {
    let Some(query) = query else {
        return false;
    };

    query.split('&').any(|pair| {
        let key = pair.split('=').next().unwrap_or("").trim();
        FORBIDDEN_TOKEN_QUERY_KEYS
            .iter()
            .any(|forbidden| key.eq_ignore_ascii_case(forbidden))
    })
}

fn sign_web_session(auth_token: &str, exp_unix: i64, nonce_hex: &str) -> Option<String> {
    if auth_token.is_empty() {
        return None;
    }
    let mut mac = HmacSha256::new_from_slice(auth_token.as_bytes()).ok()?;
    mac.update(WEB_SESSION_DOMAIN_PREFIX.as_bytes());
    mac.update(exp_unix.to_string().as_bytes());
    mac.update(b":");
    mac.update(nonce_hex.as_bytes());
    Some(hex::encode(mac.finalize().into_bytes()))
}

/// 签发无状态 HMAC-SHA256 会话 Cookie 值（Cookie 中不含明文 `auth_token`）。
///
/// 变更 `LARKPORT_TOKEN` 后所有已签发的会话令牌将自动失效。
#[must_use]
pub(crate) fn issue_session_cookie_value(
    auth_token: &str,
    now: DateTime<Utc>,
) -> Option<(String, DateTime<Utc>)> {
    if auth_token.is_empty() {
        return None;
    }
    let expires_at = now + Duration::seconds(WEB_SESSION_TTL_SECS);
    let exp_unix = expires_at.timestamp();

    let mut nonce = [0u8; 16];
    rand::rng().fill_bytes(&mut nonce);
    let nonce_hex = hex::encode(nonce);

    let sig_hex = sign_web_session(auth_token, exp_unix, &nonce_hex)?;
    Some((format!("v1.{exp_unix}.{nonce_hex}.{sig_hex}"), expires_at))
}

/// 校验无状态会话 Cookie 值的签名与有效期，合法时返回过期时间。
#[must_use]
pub(crate) fn verify_session_cookie_value(
    auth_token: &str,
    cookie_val: &str,
    now: DateTime<Utc>,
) -> Option<DateTime<Utc>> {
    if auth_token.is_empty() {
        return None;
    }
    let mut parts = cookie_val.trim().split('.');
    let version = parts.next()?;
    let exp_str = parts.next()?;
    let nonce_hex = parts.next()?;
    let sig_hex = parts.next()?;
    if parts.next().is_some() || version != "v1" {
        return None;
    }
    if nonce_hex.len() != 32
        || sig_hex.len() != 64
        || !nonce_hex.bytes().all(|b| b.is_ascii_hexdigit())
        || !sig_hex.bytes().all(|b| b.is_ascii_hexdigit())
    {
        return None;
    }

    let exp_unix = exp_str.parse::<i64>().ok()?;
    let expires_at = DateTime::from_timestamp(exp_unix, 0)?;
    if expires_at <= now {
        return None;
    }

    let expected_sig = sign_web_session(auth_token, exp_unix, nonce_hex)?;
    if !constant_time_eq(sig_hex.as_bytes(), expected_sig.as_bytes()) {
        return None;
    }

    Some(expires_at)
}

/// 从 HTTP 请求头的 `Cookie` 字段中提取 `larkport_session` 原始值。
#[must_use]
pub(crate) fn extract_session_cookie(headers: &HeaderMap) -> Option<&str> {
    for raw in headers.get_all(COOKIE) {
        let Ok(text) = raw.to_str() else {
            continue;
        };
        for pair in text.split(';') {
            let Some((name, value)) = pair.trim().split_once('=') else {
                continue;
            };
            if name.trim() == WEB_SESSION_COOKIE_NAME {
                let val = value.trim();
                if !val.is_empty() {
                    return Some(val);
                }
            }
        }
    }
    None
}

/// 根据反代头与请求协议判断是否处于 HTTPS 上下文，决定是否向 Cookie 附加 `Secure` 属性。
#[must_use]
pub(crate) fn is_https_request(headers: &HeaderMap, uri_scheme: Option<&str>) -> bool {
    if uri_scheme.is_some_and(|s| s.eq_ignore_ascii_case("https")) {
        return true;
    }
    if let Some(proto) = headers
        .get("x-forwarded-proto")
        .and_then(|v| v.to_str().ok())
        && proto
            .split(',')
            .next()
            .is_some_and(|first| first.trim().eq_ignore_ascii_case("https"))
    {
        return true;
    }
    if let Some(forwarded) = headers.get("forwarded").and_then(|v| v.to_str().ok())
        && forwarded.to_ascii_lowercase().contains("proto=https")
    {
        return true;
    }
    false
}

/// 构造 `Set-Cookie` 响应头值。
pub(crate) fn build_set_cookie_header(
    value: &str,
    max_age_secs: i64,
    secure: bool,
) -> Option<HeaderValue> {
    let secure_attr = if secure { "; Secure" } else { "" };
    let header = format!(
        "{WEB_SESSION_COOKIE_NAME}={value}; Path=/; HttpOnly; SameSite=Strict; Max-Age={max_age_secs}{secure_attr}"
    );
    HeaderValue::from_str(&header).ok()
}

/// 检查请求是否已携带合法的 Bearer 令牌或 Web 会话 Cookie，返回认证态与可选会话过期时间。
pub(crate) fn inspect_request_auth(
    headers: &HeaderMap,
    expected_token: &str,
    now: DateTime<Utc>,
) -> Option<Option<DateTime<Utc>>> {
    if expected_token.is_empty() {
        return None;
    }
    if let Some(raw_header) = headers.get(AUTHORIZATION) {
        let header_str = raw_header.to_str().ok()?;
        let (scheme, provided) = header_str.split_once(' ')?;
        if scheme.eq_ignore_ascii_case("bearer")
            && !provided.is_empty()
            && constant_time_eq(provided.as_bytes(), expected_token.as_bytes())
        {
            return Some(None);
        }
        return None;
    }
    let cookie = extract_session_cookie(headers)?;
    let expires_at = verify_session_cookie_value(expected_token, cookie, now)?;
    Some(Some(expires_at))
}

fn is_public_api_endpoint(method: &Method, path: &str) -> bool {
    let normalized = path.strip_prefix("/api/v1").unwrap_or(path);
    matches!(
        (method, normalized),
        (&Method::GET, "/health")
            | (&Method::GET, "/web/session")
            | (&Method::POST, "/web/session")
            | (&Method::DELETE, "/web/session")
    )
}

/// 单密钥鉴权中间件（同时兼容 `Authorization: Bearer <token>` 与 Web 控制台 `HttpOnly` 会话 Cookie），
/// 保护除 `/health` 与 `/web/session` 外的全部 API v1 路由。
pub(crate) async fn require_bearer_auth(
    State(state): State<AppState>,
    request: Request,
    next: Next,
) -> Response {
    if is_public_api_endpoint(request.method(), request.uri().path()) {
        return next.run(request).await;
    }

    if has_forbidden_query_token(request.uri().query()) {
        return AppError::new(LarkPortError::Unauthorized(
            "禁止通过 URL 查询参数传递令牌，请使用 Authorization: Bearer <token> 请求头".to_owned(),
        ))
        .into_response();
    }

    let expected = state.auth_token.as_bytes();
    if expected.is_empty() {
        return AppError::new(LarkPortError::Unauthorized(
            "服务端未配置鉴权令牌".to_owned(),
        ))
        .into_response();
    }

    if let Some(raw_header) = request.headers().get(AUTHORIZATION) {
        let Ok(header_str) = raw_header.to_str() else {
            return AppError::new(LarkPortError::Unauthorized(
                "Authorization 请求头编码无效".to_owned(),
            ))
            .into_response();
        };

        let Some((scheme, provided_token)) = header_str.split_once(' ') else {
            return AppError::new(LarkPortError::Unauthorized(
                "Authorization 请求头格式无效，必须使用 'Bearer <token>'".to_owned(),
            ))
            .into_response();
        };

        if !scheme.eq_ignore_ascii_case("bearer") || provided_token.is_empty() {
            return AppError::new(LarkPortError::Unauthorized(
                "Authorization 请求头格式无效，必须使用 'Bearer <token>'".to_owned(),
            ))
            .into_response();
        }

        if !constant_time_eq(provided_token.as_bytes(), expected) {
            return AppError::new(LarkPortError::Unauthorized("Bearer 令牌无效".to_owned()))
                .into_response();
        }

        return next.run(request).await;
    }

    if let Some(cookie_val) = extract_session_cookie(request.headers()) {
        if verify_session_cookie_value(&state.auth_token, cookie_val, Utc::now()).is_some() {
            return next.run(request).await;
        }
        return AppError::new(LarkPortError::Unauthorized(
            "Web 会话已失效，请重新登录".to_owned(),
        ))
        .into_response();
    }

    AppError::new(LarkPortError::Unauthorized(
        "缺少 Authorization 请求头或有效的 Web 会话".to_owned(),
    ))
    .into_response()
}

#[cfg(test)]
mod tests {
    use chrono::{Duration, Utc};

    use super::{
        constant_time_eq, has_forbidden_query_token, issue_session_cookie_value,
        verify_session_cookie_value,
    };

    #[test]
    fn constant_time_equality_cases() {
        assert!(constant_time_eq(b"lp_secret_123", b"lp_secret_123"));
        assert!(constant_time_eq(b"", b""));
        assert!(!constant_time_eq(b"lp_secret_123", b"lp_secret_124"));
        assert!(!constant_time_eq(b"lp_secret_123", b"lp_secret_12"));
        assert!(!constant_time_eq(b"lp_secret_12", b"lp_secret_123"));
        assert!(!constant_time_eq(b"", b"a"));
    }

    #[test]
    fn query_token_detection() {
        assert!(has_forbidden_query_token(Some("token=abc")));
        assert!(has_forbidden_query_token(Some("account=work&TOKEN=abc")));
        assert!(has_forbidden_query_token(Some("access_token=abc")));
        assert!(has_forbidden_query_token(Some("auth_token=abc")));
        assert!(has_forbidden_query_token(Some("api_key=abc")));
        assert!(!has_forbidden_query_token(Some(
            "account=work&since_seq=10&include_backfill=false"
        )));
        assert!(!has_forbidden_query_token(None));
    }

    #[test]
    fn web_session_cookie_sign_verify_and_expiration() {
        let now = Utc::now();
        let (cookie, exp) = issue_session_cookie_value("lp_master_token", now).unwrap();
        assert!(!cookie.contains("lp_master_token"));
        assert!(verify_session_cookie_value("lp_master_token", &cookie, now).is_some());
        // 更换服务端令牌后旧 Cookie 立即失效。
        assert!(verify_session_cookie_value("lp_rotated_token", &cookie, now).is_none());
        // 过期后失效。
        assert!(
            verify_session_cookie_value("lp_master_token", &cookie, exp + Duration::seconds(1))
                .is_none()
        );
        // 篡改签名失效。
        let tampered = format!("{cookie}0");
        assert!(verify_session_cookie_value("lp_master_token", &tampered, now).is_none());
    }
}
