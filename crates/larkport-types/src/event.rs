use std::fmt;
use std::str::FromStr;

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::account::AccountStatus;
use crate::error::LarkPortError;
use crate::message::NormalizedMessage;
use crate::region::Region;

/// 当前事件信封（Event Envelope）Schema 版本号。
pub const EVENT_SCHEMA_VERSION_V1: u32 = 1;

/// 统一事件流中事件的投递来源模式。
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DeliveryMode {
    Realtime,
    Backfill,
    System,
}

/// [`EventData`] 的事件类型判别值。
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum EventType {
    #[serde(rename = "message.received")]
    MessageReceived,
    #[serde(rename = "message.recalled")]
    MessageRecalled,
    #[serde(rename = "account.status_changed")]
    AccountStatusChanged,
    #[serde(rename = "heartbeat")]
    Heartbeat,
}

impl EventType {
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::MessageReceived => "message.received",
            Self::MessageRecalled => "message.recalled",
            Self::AccountStatusChanged => "account.status_changed",
            Self::Heartbeat => "heartbeat",
        }
    }
}

impl fmt::Display for EventType {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl FromStr for EventType {
    type Err = LarkPortError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s.trim() {
            "message.received" => Ok(Self::MessageReceived),
            "message.recalled" => Ok(Self::MessageRecalled),
            "account.status_changed" => Ok(Self::AccountStatusChanged),
            "heartbeat" => Ok(Self::Heartbeat),
            other => Err(LarkPortError::InvalidArgument(format!(
                "未知的事件类型 '{other}'"
            ))),
        }
    }
}

/// `message.received` 事件的数据载荷。
pub type MessageReceivedData = NormalizedMessage;

/// `message.recalled` 事件的数据载荷。
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MessageRecalledData {
    pub chat_id: String,
    pub msg_id: String,
    #[serde(default)]
    pub operator_id: Option<String>,
    pub recalled_at: DateTime<Utc>,
}

/// `account.status_changed` 事件的数据载荷。
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AccountStatusChangedData {
    pub previous_status: AccountStatus,
    pub status: AccountStatus,
    #[serde(default)]
    pub reason: Option<String>,
    pub action_required: bool,
}

/// SSE `heartbeat` 保活事件的数据载荷。
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct HeartbeatData {
    pub server_time: DateTime<Utc>,
    pub latest_seq_id: u64,
}

/// 在传输层与 `event_type` 标签配对的强类型事件载荷。
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "event_type", content = "data")]
pub enum EventData {
    #[serde(rename = "message.received")]
    MessageReceived(Box<MessageReceivedData>),
    #[serde(rename = "message.recalled")]
    MessageRecalled(MessageRecalledData),
    #[serde(rename = "account.status_changed")]
    AccountStatusChanged(AccountStatusChangedData),
    #[serde(rename = "heartbeat")]
    Heartbeat(HeartbeatData),
}

impl EventData {
    #[must_use]
    pub const fn event_type(&self) -> EventType {
        match self {
            Self::MessageReceived(_) => EventType::MessageReceived,
            Self::MessageRecalled(_) => EventType::MessageRecalled,
            Self::AccountStatusChanged(_) => EventType::AccountStatusChanged,
            Self::Heartbeat(_) => EventType::Heartbeat,
        }
    }
}

/// 在 SSE、CLI `watch` 与 `replay` 间共享的 Event Envelope v1 版本化事件信封。
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct EventEnvelope {
    pub schema_version: u32,
    pub seq_id: u64,
    pub event_id: Uuid,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub account_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub region: Option<Region>,
    pub delivery_mode: DeliveryMode,
    pub emitted_at: DateTime<Utc>,
    #[serde(flatten)]
    pub data: EventData,
}

impl EventEnvelope {
    /// 创建 schema v1 版本、带全新 UUIDv7 的 `message.received` 事件信封。
    #[must_use]
    pub fn message_received(
        seq_id: u64,
        account_id: impl Into<String>,
        region: Region,
        delivery_mode: DeliveryMode,
        message: MessageReceivedData,
    ) -> Self {
        Self {
            schema_version: EVENT_SCHEMA_VERSION_V1,
            seq_id,
            event_id: Uuid::now_v7(),
            account_id: Some(account_id.into()),
            region: Some(region),
            delivery_mode,
            emitted_at: Utc::now(),
            data: EventData::MessageReceived(Box::new(message)),
        }
    }

    /// 创建 `message.recalled` 事件信封。
    #[must_use]
    pub fn message_recalled(
        seq_id: u64,
        account_id: impl Into<String>,
        region: Region,
        recalled: MessageRecalledData,
    ) -> Self {
        Self {
            schema_version: EVENT_SCHEMA_VERSION_V1,
            seq_id,
            event_id: Uuid::now_v7(),
            account_id: Some(account_id.into()),
            region: Some(region),
            delivery_mode: DeliveryMode::Realtime,
            emitted_at: Utc::now(),
            data: EventData::MessageRecalled(recalled),
        }
    }

    /// 创建 `account.status_changed` 事件信封。
    #[must_use]
    pub fn account_status_changed(
        seq_id: u64,
        account_id: impl Into<String>,
        region: Region,
        changed: AccountStatusChangedData,
    ) -> Self {
        Self {
            schema_version: EVENT_SCHEMA_VERSION_V1,
            seq_id,
            event_id: Uuid::now_v7(),
            account_id: Some(account_id.into()),
            region: Some(region),
            delivery_mode: DeliveryMode::System,
            emitted_at: Utc::now(),
            data: EventData::AccountStatusChanged(changed),
        }
    }

    /// 创建服务端保活 `heartbeat` 事件信封（不持久化至 SQLite，`seq_id = 0`）。
    #[must_use]
    pub fn heartbeat(latest_seq_id: u64) -> Self {
        let now = Utc::now();
        Self {
            schema_version: EVENT_SCHEMA_VERSION_V1,
            seq_id: 0,
            event_id: Uuid::now_v7(),
            account_id: None,
            region: None,
            delivery_mode: DeliveryMode::System,
            emitted_at: now,
            data: EventData::Heartbeat(HeartbeatData {
                server_time: now,
                latest_seq_id,
            }),
        }
    }

    #[must_use]
    pub const fn event_type(&self) -> EventType {
        self.data.event_type()
    }

    #[must_use]
    pub fn chat_id(&self) -> Option<&str> {
        match &self.data {
            EventData::MessageReceived(msg) => Some(&msg.chat.chat_id),
            EventData::MessageRecalled(recalled) => Some(&recalled.chat_id),
            EventData::AccountStatusChanged(_) | EventData::Heartbeat(_) => None,
        }
    }

    #[must_use]
    pub fn msg_id(&self) -> Option<&str> {
        match &self.data {
            EventData::MessageReceived(msg) => Some(&msg.msg_id),
            EventData::MessageRecalled(recalled) => Some(&recalled.msg_id),
            EventData::AccountStatusChanged(_) | EventData::Heartbeat(_) => None,
        }
    }
}
