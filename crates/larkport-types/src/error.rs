use serde::{Deserialize, Serialize};
use thiserror::Error;

/// Standardized API v1 error codes.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum ErrorCode {
    Unauthorized,
    Forbidden,
    InvalidArgument,
    NotFound,
    AccountNotFound,
    AccountAuthExpired,
    Conflict,
    RateLimited,
    UpstreamError,
    InternalError,
}

impl ErrorCode {
    /// Default HTTP status code corresponding to this error code.
    #[must_use]
    pub const fn http_status_code(self) -> u16 {
        match self {
            Self::Unauthorized => 401,
            Self::Forbidden => 403,
            Self::InvalidArgument => 400,
            Self::NotFound | Self::AccountNotFound => 404,
            Self::AccountAuthExpired | Self::Conflict => 409,
            Self::RateLimited => 429,
            Self::UpstreamError => 502,
            Self::InternalError => 500,
        }
    }

    /// Standard CLI exit code documented in `docs/architecture.md` section 8.2.
    ///
    /// - `2`: invalid argument or local config error
    /// - `3`: server Bearer token auth failure
    /// - `4`: Feishu/Lark account session expired (`larkport login` required)
    /// - `1`: other business or upstream errors
    #[must_use]
    pub const fn cli_exit_code(self) -> i32 {
        match self {
            Self::InvalidArgument => 2,
            Self::Unauthorized | Self::Forbidden => 3,
            Self::AccountAuthExpired => 4,
            Self::NotFound
            | Self::AccountNotFound
            | Self::Conflict
            | Self::RateLimited
            | Self::UpstreamError
            | Self::InternalError => 1,
        }
    }
}

/// Inner error object of [`ApiErrorResponse`].
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ApiErrorBody {
    pub code: ErrorCode,
    pub message: String,
    pub retryable: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub details: Option<serde_json::Value>,
}

/// Standard HTTP API v1 error envelope.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ApiErrorResponse {
    pub error: ApiErrorBody,
}

impl ApiErrorResponse {
    #[must_use]
    pub fn new(
        code: ErrorCode,
        message: impl Into<String>,
        retryable: bool,
        details: Option<serde_json::Value>,
    ) -> Self {
        Self {
            error: ApiErrorBody {
                code,
                message: message.into(),
                retryable,
                details,
            },
        }
    }
}

/// Shared domain error type returned by LarkPort services and traits.
#[derive(Debug, Error)]
pub enum LarkPortError {
    #[error("unauthorized: {0}")]
    Unauthorized(String),

    #[error("forbidden: {0}")]
    Forbidden(String),

    #[error("invalid argument: {0}")]
    InvalidArgument(String),

    #[error("not found: {0}")]
    NotFound(String),

    #[error("account not found: {0}")]
    AccountNotFound(String),

    #[error("account '{account_id}' authentication expired: {reason}")]
    AccountAuthExpired { account_id: String, reason: String },

    #[error("conflict: {0}")]
    Conflict(String),

    #[error("rate limited: {message}")]
    RateLimited {
        message: String,
        retry_after_ms: Option<u64>,
    },

    #[error("upstream error: {message}")]
    Upstream { message: String, retryable: bool },

    #[error("internal error: {0}")]
    Internal(String),
}

impl LarkPortError {
    #[must_use]
    pub const fn code(&self) -> ErrorCode {
        match self {
            Self::Unauthorized(_) => ErrorCode::Unauthorized,
            Self::Forbidden(_) => ErrorCode::Forbidden,
            Self::InvalidArgument(_) => ErrorCode::InvalidArgument,
            Self::NotFound(_) => ErrorCode::NotFound,
            Self::AccountNotFound(_) => ErrorCode::AccountNotFound,
            Self::AccountAuthExpired { .. } => ErrorCode::AccountAuthExpired,
            Self::Conflict(_) => ErrorCode::Conflict,
            Self::RateLimited { .. } => ErrorCode::RateLimited,
            Self::Upstream { .. } => ErrorCode::UpstreamError,
            Self::Internal(_) => ErrorCode::InternalError,
        }
    }

    #[must_use]
    pub const fn http_status_code(&self) -> u16 {
        self.code().http_status_code()
    }

    #[must_use]
    pub const fn cli_exit_code(&self) -> i32 {
        self.code().cli_exit_code()
    }

    #[must_use]
    pub const fn is_retryable(&self) -> bool {
        match self {
            Self::RateLimited { .. } => true,
            Self::Upstream { retryable, .. } => *retryable,
            Self::Unauthorized(_)
            | Self::Forbidden(_)
            | Self::InvalidArgument(_)
            | Self::NotFound(_)
            | Self::AccountNotFound(_)
            | Self::AccountAuthExpired { .. }
            | Self::Conflict(_)
            | Self::Internal(_) => false,
        }
    }

    /// Converts this domain error into a wire [`ApiErrorResponse`].
    #[must_use]
    pub fn to_api_response(&self) -> ApiErrorResponse {
        let details = match self {
            Self::AccountNotFound(account_id) => Some(serde_json::json!({
                "account_id": account_id,
            })),
            Self::AccountAuthExpired { account_id, .. } => Some(serde_json::json!({
                "account_id": account_id,
            })),
            Self::RateLimited {
                retry_after_ms: Some(ms),
                ..
            } => Some(serde_json::json!({
                "retry_after_ms": ms,
            })),
            _ => None,
        };

        ApiErrorResponse::new(self.code(), self.to_string(), self.is_retryable(), details)
    }
}

/// Shared convenience result alias.
pub type Result<T> = std::result::Result<T, LarkPortError>;
