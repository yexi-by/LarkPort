use std::fmt;

use bytes::Bytes;
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};

use crate::account::AccountSummary;
use crate::event::EventEnvelope;
use crate::message::{
    ChatDetail, ChatterType, ContactDetail, NormalizedMessage, UserProfileDetail,
};

const fn default_true() -> bool {
    true
}

/// `GET /api/v1/health` 响应体。
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct HealthResponse {
    pub ok: bool,
    pub version: String,
}

/// `POST /api/v1/web/session` 登录请求体。
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WebSessionLoginRequest {
    pub token: String,
}

impl fmt::Debug for WebSessionLoginRequest {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("WebSessionLoginRequest")
            .field("token", &"<redacted>")
            .finish()
    }
}

/// `GET/POST /api/v1/web/session` 响应体。
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WebSessionResponse {
    pub authenticated: bool,
    pub version: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expires_at: Option<DateTime<Utc>>,
}

/// `GET /api/v1/status` 响应体。
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct StatusResponse {
    pub version: String,
    pub uptime_sec: u64,
    pub latest_seq_id: u64,
    pub accounts: Vec<AccountSummary>,
}

/// `GET /api/v1/accounts` 响应体。
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AccountsResponse {
    pub accounts: Vec<AccountSummary>,
}

/// `DELETE /api/v1/accounts/{account_id}` 查询参数。
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct DeleteAccountQuery {
    #[serde(default)]
    pub purge_data: bool,
}

/// 操作类接口的通用确认响应。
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

/// `GET /api/v1/events/stream` 查询参数。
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

/// `GET /api/v1/events/replay` 输出格式。
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ReplayFormat {
    #[default]
    Json,
    Ndjson,
}

/// `GET /api/v1/events/replay` 查询参数。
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

/// `GET /api/v1/events/replay?format=json` JSON 响应体。
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct EventReplayResponse {
    pub events: Vec<EventEnvelope>,
    pub latest_seq_id: u64,
}

/// `GET /api/v1/chats` 查询参数。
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

/// `GET /api/v1/chats` 响应体。
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ChatListResponse {
    pub chats: Vec<ChatDetail>,
}

/// `GET /api/v1/chats/{chat_id}` 与 `GET /api/v1/messages/{msg_id}` 的账号范围查询参数。
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct AccountScopeQuery {
    #[serde(default)]
    pub account: Option<String>,
}

/// 历史消息拉取的数据源选择策略。
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum HistorySource {
    /// 优先查询本地 SQLite 缓存，不足时自动从上游回补。
    #[default]
    Auto,
    /// 仅查询本地 SQLite 归档记录。
    Local,
    /// 始终直接从飞书 / Lark 上游网关拉取最新消息。
    Remote,
}

/// `GET /api/v1/chats/{chat_id}/messages` 查询参数。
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

/// `GET /api/v1/chats/{chat_id}/messages` 响应体。
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct HistoryResponse {
    pub chat_id: String,
    pub messages: Vec<NormalizedMessage>,
    pub has_more: bool,
}

/// `GET /api/v1/search` 搜索范围。
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SearchScope {
    #[default]
    All,
    Users,
    Chats,
    Messages,
}

/// `GET /api/v1/search` 查询参数。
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

/// `GET /api/v1/search` 返回的单条用户/机器人命中结果。
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SearchUserHit {
    pub user_id: String,
    pub name: String,
    pub chatter_type: ChatterType,
}

/// `GET /api/v1/search` 响应体。
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct SearchResponse {
    #[serde(default)]
    pub users: Vec<SearchUserHit>,
    #[serde(default)]
    pub chats: Vec<ChatDetail>,
    #[serde(default)]
    pub messages: Vec<NormalizedMessage>,
}

/// `POST /api/v1/chats/p2p` 请求体。
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CreateP2pRequest {
    pub account_id: String,
    pub user_id: String,
}

/// `POST /api/v1/chats/p2p` 响应体。
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CreateP2pResponse {
    pub chat_id: String,
    pub chat: ChatDetail,
}

/// 出站消息中显式指定的 `@` 提及项。
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SendMention {
    pub user_id: String,
    pub name: String,
}

/// 以 `kind` 作为类型标签的出站消息内容。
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
    ShareUser {
        user_id: String,
    },
}

/// 回复已有消息时的锚定策略。
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ReplyMode {
    /// 在话题/线程内回复（服务端自动适配普通群与话题群）。
    Thread,
    /// 在主会话时间线中引用回复。
    Quote,
}

/// [`SendMessageRequest`] 中的回复目标配置。
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReplyTarget {
    pub mode: ReplyMode,
    pub target_msg_id: String,
}

/// `POST /api/v1/messages/send` 请求体。
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SendMessageRequest {
    pub account_id: String,
    pub chat_id: String,
    pub content: SendContent,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reply: Option<ReplyTarget>,
}

/// `POST /api/v1/messages/send` 响应体。
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SendMessageResponse {
    pub msg_id: String,
    pub cid: String,
    pub sent_at: DateTime<Utc>,
}

/// `POST /api/v1/messages/{msg_id}/recall` 请求体。
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RecallRequest {
    pub account_id: String,
}

/// `POST /api/v1/messages/{msg_id}/reactions` 请求体。
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReactionRequest {
    pub account_id: String,
    pub reaction: String,
}

/// `DELETE /api/v1/messages/{msg_id}/reactions/{reaction}` 查询参数。
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DeleteReactionQuery {
    pub account_id: String,
}

/// `POST /api/v1/messages/forward` 请求体。
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ForwardRequest {
    pub account_id: String,
    pub msg_ids: Vec<String>,
    pub to_chat_id: String,
    #[serde(default)]
    pub merge: bool,
}

/// `POST /api/v1/messages/forward` 响应体。
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ForwardResponse {
    pub msg_ids: Vec<String>,
    pub sent_at: DateTime<Utc>,
}

/// `POST /api/v1/chats/{chat_id}/read` 请求体。
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MarkReadRequest {
    pub account_id: String,
    #[serde(default)]
    pub max_position: Option<i64>,
    #[serde(default)]
    pub msg_ids: Vec<String>,
}

/// `POST /api/v1/media/upload` 的媒体上传类别。
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum MediaUploadKind {
    Image,
    File,
}

/// `POST /api/v1/media/upload` 响应体。
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MediaUploadResponse {
    pub media_key: String,
    pub filename: String,
    pub size: u64,
    pub mime: String,
}

/// `GET /api/v1/media/download` 查询参数。
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MediaDownloadQuery {
    pub account_id: String,
    pub chat_id: String,
    pub msg_id: String,
    pub media_key: String,
}

/// 存储层或上游客户端返回的已下载媒体字节与元数据。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MediaDownloadData {
    pub bytes: Bytes,
    pub filename: Option<String>,
    pub mime: String,
    pub size: u64,
}

/// `POST /api/v1/raw/rpc` 请求体。
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct RawRpcRequest {
    pub account_id: String,
    pub command: String,
    #[serde(default)]
    pub payload: serde_json::Value,
}

/// `POST /api/v1/raw/rpc` 响应体。
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct RawRpcResponse {
    pub command: String,
    pub status: u32,
    pub payload: serde_json::Value,
}

/// `GET /api/v1/contacts` 查询参数。
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ContactsQuery {
    #[serde(default)]
    pub account: Option<String>,
    #[serde(default)]
    pub limit: Option<usize>,
}

/// `GET /api/v1/contacts` 响应体。
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ContactsResponse {
    pub contacts: Vec<ContactDetail>,
    #[serde(default)]
    pub has_more: bool,
}

/// `GET /api/v1/users/{user_id}/profile` 响应体。
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct UserProfileResponse {
    pub profile: UserProfileDetail,
}

/// `PUT /api/v1/users/{user_id}/alias` 请求体。
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct UpdateUserAliasRequest {
    pub account_id: String,
    pub alias: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub memo_text: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub contact_token: Option<String>,
}

/// `PUT /api/v1/users/{user_id}/alias` 响应体。
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct UpdateUserAliasResponse {
    pub ok: bool,
    pub user_id: String,
    pub alias: String,
}
