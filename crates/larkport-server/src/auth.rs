use axum::extract::{Request, State};
use axum::http::Method;
use axum::http::header::AUTHORIZATION;
use axum::middleware::Next;
use axum::response::{IntoResponse, Response};
use larkport_types::LarkPortError;

use crate::AppState;
use crate::error::AppError;

/// Query parameter keys that are strictly forbidden so Bearer secrets never leak via URLs/proxy logs.
const FORBIDDEN_TOKEN_QUERY_KEYS: &[&str] = &["token", "auth_token", "access_token", "api_key"];

/// Compares two byte slices in constant time with respect to their contents.
///
/// Prevents early-exit timing leaks when verifying the single Bearer API secret.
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

/// Returns `true` if the URI query string contains a forbidden secret/token parameter.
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

/// Single-key Bearer authentication middleware protecting every route except `GET /api/v1/health`.
pub(crate) async fn require_bearer_auth(
    State(state): State<AppState>,
    request: Request,
    next: Next,
) -> Response {
    if request.method() == Method::GET && request.uri().path() == "/api/v1/health" {
        return next.run(request).await;
    }

    if has_forbidden_query_token(request.uri().query()) {
        return AppError::new(LarkPortError::Unauthorized(
            "query parameter tokens are forbidden; pass Authorization: Bearer <token>".to_owned(),
        ))
        .into_response();
    }

    let expected = state.auth_token.as_bytes();
    if expected.is_empty() {
        return AppError::new(LarkPortError::Unauthorized(
            "server auth token is not configured".to_owned(),
        ))
        .into_response();
    }

    let Some(raw_header) = request.headers().get(AUTHORIZATION) else {
        return AppError::new(LarkPortError::Unauthorized(
            "missing Authorization header".to_owned(),
        ))
        .into_response();
    };

    let Ok(header_str) = raw_header.to_str() else {
        return AppError::new(LarkPortError::Unauthorized(
            "invalid Authorization header encoding".to_owned(),
        ))
        .into_response();
    };

    let Some((scheme, provided_token)) = header_str.split_once(' ') else {
        return AppError::new(LarkPortError::Unauthorized(
            "Authorization header must use 'Bearer <token>' scheme".to_owned(),
        ))
        .into_response();
    };

    if !scheme.eq_ignore_ascii_case("bearer") || provided_token.is_empty() {
        return AppError::new(LarkPortError::Unauthorized(
            "Authorization header must use 'Bearer <token>' scheme".to_owned(),
        ))
        .into_response();
    }

    if !constant_time_eq(provided_token.as_bytes(), expected) {
        return AppError::new(LarkPortError::Unauthorized(
            "invalid Bearer token".to_owned(),
        ))
        .into_response();
    }

    next.run(request).await
}

#[cfg(test)]
mod tests {
    use super::{constant_time_eq, has_forbidden_query_token};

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
}
