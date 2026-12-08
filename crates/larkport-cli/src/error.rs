use std::fmt;

use larkport_types::{ApiErrorBody, ApiErrorResponse, ErrorCode, LarkPortError};
use serde::Serialize;

/// Standard CLI exit codes defined in `docs/architecture.md` section 8.2.
pub mod exit_code {
    /// Command completed successfully.
    pub const SUCCESS: i32 = 0;
    /// General business or upstream error.
    pub const BUSINESS_OR_UPSTREAM: i32 = 1;
    /// Invalid command-line arguments or local configuration error.
    pub const INVALID_ARGS_OR_CONFIG: i32 = 2;
    /// Server Bearer token authentication/authorization failure (HTTP 401/403).
    pub const AUTH_FAILURE: i32 = 3;
    /// Feishu / Lark account session expired (`ACCOUNT_AUTH_EXPIRED`); user must re-run `larkport login`.
    pub const ACCOUNT_AUTH_EXPIRED: i32 = 4;
    /// Network failure or remote server unreachable.
    pub const NETWORK_UNREACHABLE: i32 = 5;
}

/// Structured CLI error with deterministic exit code and JSON wire representation.
#[derive(Debug)]
pub struct CliError {
    pub exit_code: i32,
    pub code: String,
    pub message: String,
    pub retryable: bool,
    pub details: Option<serde_json::Value>,
    /// Optional raw clap output for human-readable parse errors.
    pub raw_display: Option<String>,
}

#[derive(Debug, Serialize)]
struct CliErrorEnvelope<'a> {
    error: CliErrorBody<'a>,
}

#[derive(Debug, Serialize)]
struct CliErrorBody<'a> {
    code: &'a str,
    message: &'a str,
    retryable: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    details: &'a Option<serde_json::Value>,
}

impl CliError {
    #[must_use]
    pub fn invalid_arg(message: impl Into<String>) -> Self {
        Self {
            exit_code: exit_code::INVALID_ARGS_OR_CONFIG,
            code: "INVALID_ARGUMENT".to_owned(),
            message: message.into(),
            retryable: false,
            details: None,
            raw_display: None,
        }
    }

    #[must_use]
    pub fn from_clap(err: clap::Error) -> Self {
        let rendered = err.to_string();
        Self {
            exit_code: exit_code::INVALID_ARGS_OR_CONFIG,
            code: "INVALID_ARGUMENT".to_owned(),
            message: rendered.trim().to_owned(),
            retryable: false,
            details: None,
            raw_display: Some(rendered),
        }
    }

    #[must_use]
    pub fn auth_failure(message: impl Into<String>) -> Self {
        Self {
            exit_code: exit_code::AUTH_FAILURE,
            code: "UNAUTHORIZED".to_owned(),
            message: message.into(),
            retryable: false,
            details: None,
            raw_display: None,
        }
    }

    #[must_use]
    pub fn account_auth_expired(message: impl Into<String>, details: Option<serde_json::Value>) -> Self {
        Self {
            exit_code: exit_code::ACCOUNT_AUTH_EXPIRED,
            code: "ACCOUNT_AUTH_EXPIRED".to_owned(),
            message: message.into(),
            retryable: false,
            details,
            raw_display: None,
        }
    }

    #[must_use]
    pub fn network(message: impl Into<String>) -> Self {
        Self {
            exit_code: exit_code::NETWORK_UNREACHABLE,
            code: "NETWORK_UNREACHABLE".to_owned(),
            message: message.into(),
            retryable: true,
            details: None,
            raw_display: None,
        }
    }

    #[must_use]
    pub fn business(code: impl Into<String>, message: impl Into<String>, retryable: bool) -> Self {
        Self {
            exit_code: exit_code::BUSINESS_OR_UPSTREAM,
            code: code.into(),
            message: message.into(),
            retryable,
            details: None,
            raw_display: None,
        }
    }

    /// Maps an HTTP status code and optional response body into a [`CliError`].
    #[must_use]
    pub fn from_http_response(status: reqwest::StatusCode, body: &str) -> Self {
        if let Ok(api_err) = serde_json::from_str::<ApiErrorResponse>(body) {
            return Self::from_api_error(status.as_u16(), api_err.error);
        }

        let trimmed = body.trim();
        let detail_msg = if trimmed.is_empty() {
            format!("HTTP {status}")
        } else {
            let preview: String = trimmed.chars().take(300).collect();
            format!("HTTP {status}: {preview}")
        };

        match status.as_u16() {
            401 => Self {
                exit_code: exit_code::AUTH_FAILURE,
                code: "UNAUTHORIZED".to_owned(),
                message: detail_msg,
                retryable: false,
                details: None,
                raw_display: None,
            },
            403 => Self {
                exit_code: exit_code::AUTH_FAILURE,
                code: "FORBIDDEN".to_owned(),
                message: detail_msg,
                retryable: false,
                details: None,
                raw_display: None,
            },
            400 => Self::invalid_arg(detail_msg),
            404 => Self::business("NOT_FOUND", detail_msg, false),
            429 => Self::business("RATE_LIMITED", detail_msg, true),
            code if code >= 500 => Self::business("UPSTREAM_ERROR", detail_msg, true),
            _ => Self::business("UPSTREAM_ERROR", detail_msg, false),
        }
    }

    /// Maps a structured API v1 error body and HTTP status code into a [`CliError`].
    #[must_use]
    pub fn from_api_error(status: u16, body: ApiErrorBody) -> Self {
        let code_str = error_code_str(body.code).to_owned();
        let exit_code = if status == 401 || status == 403 {
            exit_code::AUTH_FAILURE
        } else {
            body.code.cli_exit_code()
        };

        Self {
            exit_code,
            code: code_str,
            message: body.message,
            retryable: body.retryable,
            details: body.details,
            raw_display: None,
        }
    }

    /// Classifies a `reqwest::Error` into network unreachable (exit 5) or business error (exit 1).
    #[must_use]
    pub fn from_reqwest(err: &reqwest::Error) -> Self {
        if err.is_connect() || err.is_timeout() || err.is_request() || err.is_body() {
            Self::network(format!("request failed: {err}"))
        } else {
            Self::business("UPSTREAM_ERROR", format!("HTTP client error: {err}"), true)
        }
    }

    /// Renders this error as a compact JSON line (`{"error":{...}}`).
    #[must_use]
    pub fn to_json_line(&self) -> String {
        let envelope = CliErrorEnvelope {
            error: CliErrorBody {
                code: &self.code,
                message: &self.message,
                retryable: self.retryable,
                details: &self.details,
            },
        };
        serde_json::to_string(&envelope).unwrap_or_else(|_| {
            r#"{"error":{"code":"INTERNAL_ERROR","message":"failed to serialize error","retryable":false}}"#.to_owned()
        })
    }

    /// Returns whether this error is fatal during `watch` reconnection loops.
    #[must_use]
    pub const fn is_fatal_for_watch(&self) -> bool {
        matches!(
            self.exit_code,
            exit_code::INVALID_ARGS_OR_CONFIG
                | exit_code::AUTH_FAILURE
                | exit_code::ACCOUNT_AUTH_EXPIRED
        )
    }
}

impl fmt::Display for CliError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        if let Some(raw) = &self.raw_display {
            write!(f, "{raw}")
        } else {
            write!(f, "[{}] {}", self.code, self.message)
        }
    }
}

impl std::error::Error for CliError {}

impl From<LarkPortError> for CliError {
    fn from(err: LarkPortError) -> Self {
        let api = err.to_api_response();
        Self::from_api_error(err.http_status_code(), api.error)
    }
}

const fn error_code_str(code: ErrorCode) -> &'static str {
    match code {
        ErrorCode::Unauthorized => "UNAUTHORIZED",
        ErrorCode::Forbidden => "FORBIDDEN",
        ErrorCode::InvalidArgument => "INVALID_ARGUMENT",
        ErrorCode::NotFound => "NOT_FOUND",
        ErrorCode::AccountNotFound => "ACCOUNT_NOT_FOUND",
        ErrorCode::AccountAuthExpired => "ACCOUNT_AUTH_EXPIRED",
        ErrorCode::Conflict => "CONFLICT",
        ErrorCode::RateLimited => "RATE_LIMITED",
        ErrorCode::UpstreamError => "UPSTREAM_ERROR",
        ErrorCode::InternalError => "INTERNAL_ERROR",
    }
}

pub type CliResult<T> = std::result::Result<T, CliError>;
