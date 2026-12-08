use std::collections::BTreeMap;
use std::fmt;
use std::str::FromStr;

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};

use crate::error::LarkPortError;
use crate::region::Region;

/// 受管飞书 / Lark 账号的运行时生命周期状态。
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum AccountStatus {
    Idle,
    Connecting,
    Running,
    Reconnecting,
    AuthRequired,
    Stopped,
}

impl AccountStatus {
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Idle => "idle",
            Self::Connecting => "connecting",
            Self::Running => "running",
            Self::Reconnecting => "reconnecting",
            Self::AuthRequired => "auth_required",
            Self::Stopped => "stopped",
        }
    }

    #[must_use]
    pub const fn is_online(self) -> bool {
        matches!(self, Self::Running)
    }

    #[must_use]
    pub const fn requires_action(self) -> bool {
        matches!(self, Self::AuthRequired)
    }
}

impl fmt::Display for AccountStatus {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl FromStr for AccountStatus {
    type Err = LarkPortError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s.trim().to_ascii_lowercase().as_str() {
            "idle" => Ok(Self::Idle),
            "connecting" => Ok(Self::Connecting),
            "running" => Ok(Self::Running),
            "reconnecting" => Ok(Self::Reconnecting),
            "auth_required" => Ok(Self::AuthRequired),
            "stopped" => Ok(Self::Stopped),
            other => Err(LarkPortError::InvalidArgument(format!(
                "未知的账号状态 '{other}'"
            ))),
        }
    }
}

/// 通过 API v1 与状态视图对外暴露的账号摘要信息。
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AccountSummary {
    pub account_id: String,
    pub region: Region,
    #[serde(default)]
    pub user_id: Option<String>,
    #[serde(default)]
    pub user_name: Option<String>,
    pub status: AccountStatus,
    #[serde(default)]
    pub last_error: Option<String>,
    pub updated_at: DateTime<Utc>,
}

/// 进行中的远程扫码登录会话状态。
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum QrLoginStatus {
    Waiting,
    Scanned,
    Confirmed,
    Expired,
    Canceled,
}

impl QrLoginStatus {
    #[must_use]
    pub const fn is_terminal(self) -> bool {
        matches!(self, Self::Confirmed | Self::Expired | Self::Canceled)
    }
}

/// `POST /api/v1/accounts/{account_id}/qr-login/start` 请求体。
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct QrLoginStartRequest {
    pub region: Region,
}

/// `POST /api/v1/accounts/{account_id}/qr-login/start` 响应体。
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct QrLoginStartResponse {
    pub session_id: String,
    pub qr_content: String,
    pub expires_in: u64,
}

/// `GET /api/v1/accounts/{account_id}/qr-login/{session_id}` 查询参数。
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct QrLoginPollQuery {
    #[serde(default)]
    pub wait_sec: Option<u64>,
}

/// `GET /api/v1/accounts/{account_id}/qr-login/{session_id}` 响应体。
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct QrLoginPollResponse {
    pub session_id: String,
    pub status: QrLoginStatus,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub account: Option<AccountSummary>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub message: Option<String>,
}

/// `POST /api/v1/accounts/{account_id}/cookie-import` 请求体。
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CookieImportRequest {
    pub region: Region,
    pub cookie: String,
}

impl fmt::Debug for CookieImportRequest {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("CookieImportRequest")
            .field("region", &self.region)
            .field("cookie", &"<redacted>")
            .finish()
    }
}

/// 加密持久化存储的账号 Web 会话认证凭证。
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AccountCredentials {
    pub region: Region,
    pub user_id: String,
    #[serde(default)]
    pub user_name: Option<String>,
    pub session: String,
    pub device_id: String,
    #[serde(default)]
    pub csrf_token: Option<String>,
    #[serde(default)]
    pub app_key: Option<String>,
    #[serde(default)]
    pub tea_app_id: Option<String>,
    #[serde(default)]
    pub cookies: BTreeMap<String, String>,
    pub updated_at: DateTime<Utc>,
}

impl AccountCredentials {
    /// 基于已保存的 Cookie 构造标准 HTTP `Cookie` 请求头字符串，
    /// 并确保核心的 session、设备 ID 与 CSRF Cookie 均已包含在内。
    #[must_use]
    pub fn cookie_header(&self) -> String {
        let mut merged = self.cookies.clone();
        if !self.session.is_empty() {
            merged
                .entry("session".to_owned())
                .or_insert_with(|| self.session.clone());
        }
        if !self.device_id.is_empty() {
            merged
                .entry("passport_web_did".to_owned())
                .or_insert_with(|| self.device_id.clone());
        }
        if let Some(csrf) = &self.csrf_token
            && !csrf.is_empty()
        {
            merged
                .entry("swp_csrf_token".to_owned())
                .or_insert_with(|| csrf.clone());
        }

        merged
            .into_iter()
            .map(|(k, v)| format!("{k}={v}"))
            .collect::<Vec<_>>()
            .join("; ")
    }
}

impl fmt::Debug for AccountCredentials {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("AccountCredentials")
            .field("region", &self.region)
            .field("user_id", &self.user_id)
            .field("user_name", &self.user_name)
            .field("session", &"<redacted>")
            .field("device_id", &self.device_id)
            .field(
                "csrf_token",
                &self.csrf_token.as_ref().map(|_| "<redacted>"),
            )
            .field("app_key", &self.app_key)
            .field("tea_app_id", &self.tea_app_id)
            .field("cookie_count", &self.cookies.len())
            .field("updated_at", &self.updated_at)
            .finish()
    }
}
