use std::fmt;

use larkport_types::{ApiErrorBody, ApiErrorResponse, ErrorCode, LarkPortError};
use serde::Serialize;

/// 标准 CLI 退出码定义（对应 `docs/architecture.md` 第 8.2 节）。
pub mod exit_code {
    /// 命令执行成功。
    pub const SUCCESS: i32 = 0;
    /// 通用业务错误或上游接口错误。
    pub const BUSINESS_OR_UPSTREAM: i32 = 1;
    /// 命令行参数无效或本地配置错误。
    pub const INVALID_ARGS_OR_CONFIG: i32 = 2;
    /// 服务端 Bearer 令牌鉴权或授权失败（HTTP 401/403）。
    pub const AUTH_FAILURE: i32 = 3;
    /// 飞书 / Lark 账号会话已失效（`ACCOUNT_AUTH_EXPIRED`），需重新执行 `larkport login`。
    pub const ACCOUNT_AUTH_EXPIRED: i32 = 4;
    /// 网络故障或远端服务不可达。
    pub const NETWORK_UNREACHABLE: i32 = 5;
}

/// 具备确定性退出码与 JSON 序列化格式的结构化 CLI 错误。
#[derive(Debug)]
pub struct CliError {
    pub exit_code: i32,
    pub code: String,
    pub message: String,
    pub retryable: bool,
    pub details: Option<serde_json::Value>,
    /// 供人类可读参数解析报错使用的原始 clap 输出。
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
    pub fn account_auth_expired(
        message: impl Into<String>,
        details: Option<serde_json::Value>,
    ) -> Self {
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

    /// 将 HTTP 状态码与可选响应体映射为 [`CliError`]。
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

    /// 将结构化 API v1 错误响应体与 HTTP 状态码映射为 [`CliError`]。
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

    /// 将 `reqwest::Error` 归类为网络不可达（退出码 5）或业务/上游错误（退出码 1）。
    #[must_use]
    pub fn from_reqwest(err: &reqwest::Error) -> Self {
        if err.is_connect() || err.is_timeout() || err.is_request() || err.is_body() {
            Self::network(format!("请求失败：{err}"))
        } else {
            Self::business("UPSTREAM_ERROR", format!("HTTP 客户端错误：{err}"), true)
        }
    }

    /// 将错误序列化为单行紧凑 JSON（`{"error":{...}}`）。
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
            r#"{"error":{"code":"INTERNAL_ERROR","message":"错误对象序列化失败","retryable":false}}"#.to_owned()
        })
    }

    /// 判断该错误在 `watch` 自动重连循环中是否属于不可恢复的致命错误。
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
