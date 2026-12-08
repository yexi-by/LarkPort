use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};

/// Normalized chat category.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ChatType {
    P2p,
    Group,
    TopicGroup,
    #[default]
    Unknown,
}

/// Normalized chatter (sender) category.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ChatterType {
    User,
    Bot,
    Ai,
    #[default]
    Unknown,
}

/// Normalized message type.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum MessageType {
    Text,
    Post,
    Image,
    File,
    Media,
    Audio,
    Sticker,
    Card,
    MergeForward,
    System,
    ShareChat,
    ShareUser,
    Location,
    #[default]
    Unknown,
}

/// Conversation thread scope for a message.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ThreadScope {
    #[default]
    Chat,
    Topic,
}

/// Attachment media category extracted into top-level `attachments[]`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum AttachmentKind {
    Image,
    File,
    Media,
    Audio,
    Sticker,
}

/// Compact chat summary embedded in normalized messages and event envelopes.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ChatSummary {
    pub chat_id: String,
    pub chat_type: ChatType,
    #[serde(default)]
    pub is_thread_chat: bool,
    #[serde(default)]
    pub is_self_chat: bool,
    #[serde(default)]
    pub name: Option<String>,
}

/// Extended chat metadata returned by `/api/v1/chats` and stored in SQLite.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ChatDetail {
    #[serde(flatten)]
    pub summary: ChatSummary,
    #[serde(default)]
    pub last_position: i64,
    pub updated_at: DateTime<Utc>,
}

/// Cached chatter metadata resolved via `PullChattersByIdsRequest`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ChatterInfo {
    pub chatter_id: String,
    #[serde(default)]
    pub name: Option<String>,
    pub chatter_type: ChatterType,
}

/// Sender summary embedded in a normalized message.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SenderSummary {
    pub user_id: String,
    #[serde(default)]
    pub name: Option<String>,
    pub chatter_type: ChatterType,
    #[serde(default)]
    pub is_self: bool,
}

/// Processing flags for loop-prevention and attention routing.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct MessageFlags {
    #[serde(default)]
    pub at_me: bool,
    #[serde(default)]
    pub sent_by_larkport: bool,
}

/// Reply/thread anchor metadata normalized across normal groups and topic groups.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ThreadInfo {
    #[serde(default)]
    pub scope: ThreadScope,
    #[serde(default)]
    pub reply_anchor: Option<String>,
    #[serde(default)]
    pub root_id: Option<String>,
    #[serde(default)]
    pub parent_id: Option<String>,
}

/// Mentioned user within a message body.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Mention {
    pub user_id: String,
    pub name: String,
    #[serde(default)]
    pub is_me: bool,
}

/// Unified attachment metadata extracted from standalone or rich-text embedded media.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Attachment {
    pub index: u32,
    pub kind: AttachmentKind,
    pub media_key: String,
    #[serde(default)]
    pub mime: Option<String>,
    #[serde(default)]
    pub width: Option<u32>,
    #[serde(default)]
    pub height: Option<u32>,
    #[serde(default)]
    pub size: Option<u64>,
    #[serde(default)]
    pub filename: Option<String>,
    #[serde(default)]
    pub encrypted: bool,
}

/// Interactive card summary.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct CardSummary {
    #[serde(default)]
    pub title: Option<String>,
    #[serde(default)]
    pub summary: Option<String>,
    #[serde(default)]
    pub raw_json: Option<serde_json::Value>,
}

/// Single nested message inside a merged-forward bundle.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct MergeForwardItem {
    pub msg_id: String,
    pub sender: SenderSummary,
    pub created_at: DateTime<Utc>,
    pub msg_type: MessageType,
    pub text: String,
    #[serde(default)]
    pub attachments: Vec<Attachment>,
}

/// Summary of a merged-forward message.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct MergeForwardSummary {
    #[serde(default)]
    pub title: Option<String>,
    #[serde(default)]
    pub messages: Vec<MergeForwardItem>,
}

/// Normalized message content payload.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct MessageContent {
    #[serde(default)]
    pub title: Option<String>,
    #[serde(default)]
    pub text: String,
    #[serde(default)]
    pub mentions: Vec<Mention>,
    #[serde(default)]
    pub attachments: Vec<Attachment>,
    #[serde(default)]
    pub card: Option<CardSummary>,
    #[serde(default)]
    pub merge_forward: Option<MergeForwardSummary>,
}

/// Canonical normalized message structure shared by `message.received` events,
/// SQLite archival, history queries, and search results.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct NormalizedMessage {
    pub msg_id: String,
    #[serde(default)]
    pub position: Option<i64>,
    pub created_at: DateTime<Utc>,
    pub msg_type: MessageType,
    pub chat: ChatSummary,
    pub sender: SenderSummary,
    #[serde(default)]
    pub flags: MessageFlags,
    #[serde(default)]
    pub thread: ThreadInfo,
    pub content: MessageContent,
}
