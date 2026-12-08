use std::fmt;
use std::str::FromStr;

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::account::AccountStatus;
use crate::error::LarkPortError;
use crate::message::NormalizedMessage;
use crate::region::Region;

/// Current Event Envelope schema version.
pub const EVENT_SCHEMA_VERSION_V1: u32 = 1;

/// Delivery source of an event in the unified event stream.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DeliveryMode {
    Realtime,
    Backfill,
    System,
}

/// Discriminator values for [`EventData`].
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
                "unknown event type '{other}'"
            ))),
        }
    }
}

/// Payload for `message.received` events.
pub type MessageReceivedData = NormalizedMessage;

/// Payload for `message.recalled` events.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MessageRecalledData {
    pub chat_id: String,
    pub msg_id: String,
    #[serde(default)]
    pub operator_id: Option<String>,
    pub recalled_at: DateTime<Utc>,
}

/// Payload for `account.status_changed` events.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AccountStatusChangedData {
    pub previous_status: AccountStatus,
    pub status: AccountStatus,
    #[serde(default)]
    pub reason: Option<String>,
    pub action_required: bool,
}

/// Payload for SSE `heartbeat` keepalive events.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct HeartbeatData {
    pub server_time: DateTime<Utc>,
    pub latest_seq_id: u64,
}

/// Typed event payload paired with its `event_type` tag on the wire.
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

/// Versioned Event Envelope v1 shared across SSE, CLI `watch`, and `replay`.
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
    /// Creates a `message.received` envelope with schema v1 and a fresh UUIDv7.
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

    /// Creates a `message.recalled` envelope.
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

    /// Creates an `account.status_changed` envelope.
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

    /// Creates a server keepalive `heartbeat` envelope (not persisted to SQLite, `seq_id = 0`).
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
