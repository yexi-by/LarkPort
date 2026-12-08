use serde::{Deserialize, Serialize};
use thiserror::Error;

/// 标准化 API v1 错误码。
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
    /// 该错误码对应的默认 HTTP 状态码。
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

    /// 对应 `docs/architecture.md` 第 8.2 节定义的标准 CLI 退出码：
    ///
    /// - `2`：参数无效或本地配置错误
    /// - `3`：服务端 Bearer 令牌鉴权失败
    /// - `4`：飞书 / Lark 账号会话已失效（需重新执行 `larkport login`）
    /// - `1`：其他业务错误或上游错误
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

/// [`ApiErrorResponse`] 内部的错误详情对象。
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ApiErrorBody {
    pub code: ErrorCode,
    pub message: String,
    pub retryable: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub details: Option<serde_json::Value>,
}

/// 标准 HTTP API v1 错误响应信封。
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

/// LarkPort 各服务与 trait 共享的领域错误类型。
#[derive(Debug, Error)]
pub enum LarkPortError {
    #[error("未授权：{0}")]
    Unauthorized(String),

    #[error("拒绝访问：{0}")]
    Forbidden(String),

    #[error("参数无效：{0}")]
    InvalidArgument(String),

    #[error("未找到资源：{0}")]
    NotFound(String),

    #[error("账号不存在：{0}")]
    AccountNotFound(String),

    #[error("账号 '{account_id}' 登录态已失效：{reason}")]
    AccountAuthExpired { account_id: String, reason: String },

    #[error("资源冲突：{0}")]
    Conflict(String),

    #[error("触发限流：{message}")]
    RateLimited {
        message: String,
        retry_after_ms: Option<u64>,
    },

    #[error("上游错误：{message}")]
    Upstream { message: String, retryable: bool },

    #[error("内部错误：{0}")]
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

    /// 将领域错误转换为对外传输的 [`ApiErrorResponse`]。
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

/// 共享的便捷 Result 类型别名。
pub type Result<T> = std::result::Result<T, LarkPortError>;
