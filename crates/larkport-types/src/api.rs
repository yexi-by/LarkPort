use bytes::Bytes;
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};

use crate::account::AccountSummary;
use crate::event::EventEnvelope;
use crate::message::{ChatDetail, ChatterType, NormalizedMessage};

const fn default_true() -> bool {
    true
}

/// Response body for `GET /api/v1/health`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct HealthResponse {
    pub ok: bool,
    pub version: String,
}

/// Response body for `GET /api/v1/status`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct StatusResponse {
    pub version: String,
    pub uptime_sec: u64,
    pub latest_seq_id: u64,
    pub accounts: Vec<AccountSummary>,
}

/// Response body for `GET /api/v1/accounts`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AccountsResponse {
    pub accounts: Vec<AccountSummary>,
}

/// Query parameters for `DELETE /api/v1/accounts/{account_id}`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct DeleteAccountQuery {
    #[serde(default)]
    pub purge_data: bool,
}

/// Generic acknowledgement response for action endpoints.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct OkResponse {
    pub ok: bool,
}

impl OkResponse {
    #[must_use]
    pub const fn ok() -> Self {
        Self { ok: true }
    }
}

/// Query parameters for `GET /api/v1/events/stream`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct EventStreamQuery {
    #[serde(default)]
    pub account: Option<String>,
    #[serde(default)]
    pub since_seq: Option<u64>,
    #[serde(default)]
    pub from_now: bool,
    #[serde(default = "default_true")]
    pub include_backfill: bool,
}

impl Default for EventStreamQuery {
    fn default() -> Self {
        Self {
            account: None,
            since_seq: None,
            from_now: false,
            include_backfill: true,
        }
    }
}

/// Output format for `GET /api/v1/events/replay`.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ReplayFormat {
    #[default]
    Json,
    Ndjson,
}

/// Query parameters for `GET /api/v1/events/replay`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct EventReplayQuery {
    #[serde(default)]
    pub account: Option<String>,
    #[serde(default)]
    pub chat_id: Option<String>,
    #[serde(default)]
    pub limit: Option<usize>,
    #[serde(default)]
    pub since_seq: Option<u64>,
    #[serde(default)]
    pub since_ts: Option<DateTime<Utc>>,
    #[serde(default)]
    pub until_ts: Option<DateTime<Utc>>,
    #[serde(default)]
    pub format: Option<ReplayFormat>,
}

/// JSON response body for `GET /api/v1/events/replay?format=json`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct EventReplayResponse {
    pub events: Vec<EventEnvelope>,
    pub latest_seq_id: u64,
}

/// Query parameters for `GET /api/v1/chats`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ChatListQuery {
    #[serde(default)]
    pub account: Option<String>,
    #[serde(default)]
    pub query: Option<String>,
    #[serde(default)]
    pub limit: Option<usize>,
    #[serde(default)]
    pub refresh: bool,
}

/// Response body for `GET /api/v1/chats`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ChatListResponse {
    pub chats: Vec<ChatDetail>,
}

/// Query parameters for `GET /api/v1/chats/{chat_id}` and `GET /api/v1/messages/{msg_id}`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct AccountScopeQuery {
    #[serde(default)]
    pub account: Option<String>,
}

/// Source selection policy for chat history retrieval.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum HistorySource {
    /// Prefer local SQLite cache, automatically backfilling from upstream when insufficient.
    #[default]
    Auto,
    /// Query local SQLite archive only.
    Local,
    /// Always pull fresh messages from upstream Feishu / Lark gateway.
    Remote,
}

/// Query parameters for `GET /api/v1/chats/{chat_id}/messages`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct HistoryQuery {
    #[serde(default)]
    pub account: Option<String>,
    #[serde(default)]
    pub limit: Option<usize>,
    #[serde(default)]
    pub before_position: Option<i64>,
    #[serde(default)]
    pub source: HistorySource,
}

/// Response body for `GET /api/v1/chats/{chat_id}/messages`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct HistoryResponse {
    pub chat_id: String,
    pub messages: Vec<NormalizedMessage>,
    pub has_more: bool,
}

/// Search scope for `GET /api/v1/search`.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SearchScope {
    #[default]
    All,
    Users,
    Chats,
    Messages,
}

/// Query parameters for `GET /api/v1/search`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SearchQuery {
    #[serde(default)]
    pub account: Option<String>,
    pub q: String,
    #[serde(default)]
    pub scope: SearchScope,
    #[serde(default)]
    pub limit: Option<usize>,
}

/// Single user/bot hit returned by `GET /api/v1/search`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SearchUserHit {
    pub user_id: String,
    pub name: String,
    pub chatter_type: ChatterType,
}

/// Response body for `GET /api/v1/search`.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct SearchResponse {
    #[serde(default)]
    pub users: Vec<SearchUserHit>,
    #[serde(default)]
    pub chats: Vec<ChatDetail>,
    #[serde(default)]
    pub messages: Vec<NormalizedMessage>,
}

/// Request body for `POST /api/v1/chats/p2p`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CreateP2pRequest {
    pub account_id: String,
    pub user_id: String,
}

/// Response body for `POST /api/v1/chats/p2p`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CreateP2pResponse {
    pub chat_id: String,
    pub chat: ChatDetail,
}

/// Explicit `@` mention entry in an outbound message.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SendMention {
    pub user_id: String,
    pub name: String,
}

/// Outbound message content tagged by `kind`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum SendContent {
    Text {
        text: String,
        #[serde(default)]
        mentions: Vec<SendMention>,
    },
    Markdown {
        text: String,
        #[serde(default)]
        title: Option<String>,
        #[serde(default)]
        mentions: Vec<SendMention>,
    },
    Image {
        media_key: String,
    },
    File {
        media_key: String,
        filename: String,
        #[serde(default)]
        size: Option<u64>,
        #[serde(default)]
        mime: Option<String>,
    },
}

/// Reply anchor strategy when replying to an existing message.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ReplyMode {
    /// Reply inside a topic/thread (server adapts normal vs topic groups).
    Thread,
    /// Quote-reply in the main chat timeline.
    Quote,
}

/// Reply target specification in [`SendMessageRequest`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReplyTarget {
    pub mode: ReplyMode,
    pub target_msg_id: String,
}

/// Request body for `POST /api/v1/messages/send`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SendMessageRequest {
    pub account_id: String,
    pub chat_id: String,
    pub content: SendContent,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reply: Option<ReplyTarget>,
}

/// Response body for `POST /api/v1/messages/send`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SendMessageResponse {
    pub msg_id: String,
    pub cid: String,
    pub sent_at: DateTime<Utc>,
}

/// Request body for `POST /api/v1/messages/{msg_id}/recall`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RecallRequest {
    pub account_id: String,
}

/// Request body for `POST /api/v1/messages/{msg_id}/reactions`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReactionRequest {
    pub account_id: String,
    pub reaction: String,
}

/// Query parameters for `DELETE /api/v1/messages/{msg_id}/reactions/{reaction}`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DeleteReactionQuery {
    pub account_id: String,
}

/// Request body for `POST /api/v1/messages/forward`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ForwardRequest {
    pub account_id: String,
    pub msg_ids: Vec<String>,
    pub to_chat_id: String,
    #[serde(default)]
    pub merge: bool,
}

/// Response body for `POST /api/v1/messages/forward`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ForwardResponse {
    pub msg_ids: Vec<String>,
    pub sent_at: DateTime<Utc>,
}

/// Request body for `POST /api/v1/chats/{chat_id}/read`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MarkReadRequest {
    pub account_id: String,
    #[serde(default)]
    pub max_position: Option<i64>,
    #[serde(default)]
    pub msg_ids: Vec<String>,
}

/// Media upload category for `POST /api/v1/media/upload`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum MediaUploadKind {
    Image,
    File,
}

/// Response body for `POST /api/v1/media/upload`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MediaUploadResponse {
    pub media_key: String,
    pub filename: String,
    pub size: u64,
    pub mime: String,
}

/// Query parameters for `GET /api/v1/media/download`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MediaDownloadQuery {
    pub account_id: String,
    pub chat_id: String,
    pub msg_id: String,
    pub media_key: String,
}

/// Downloaded media bytes and metadata returned by storage/upstream clients.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MediaDownloadData {
    pub bytes: Bytes,
    pub filename: Option<String>,
    pub mime: String,
    pub size: u64,
}

/// Request body for `POST /api/v1/raw/rpc`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct RawRpcRequest {
    pub account_id: String,
    pub command: String,
    #[serde(default)]
    pub payload: serde_json::Value,
}

/// Response body for `POST /api/v1/raw/rpc`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct RawRpcResponse {
    pub command: String,
    pub status: u32,
    pub payload: serde_json::Value,
}
