use std::sync::Arc;

use async_trait::async_trait;
use bytes::Bytes;
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use tokio::sync::{broadcast, mpsc, watch};

use crate::account::{
    AccountCredentials, AccountStatus, AccountSummary, CookieImportRequest, QrLoginPollResponse,
    QrLoginStartRequest, QrLoginStartResponse, QrLoginStatus,
};
use crate::api::{
    ChatListQuery, ChatListResponse, CreateP2pRequest, CreateP2pResponse, EventReplayQuery,
    EventReplayResponse, ForwardRequest, ForwardResponse, HistoryQuery, HistoryResponse,
    MarkReadRequest, MediaDownloadData, MediaDownloadQuery, MediaUploadKind, MediaUploadResponse,
    RawRpcRequest, RawRpcResponse, ReactionRequest, RecallRequest, SearchQuery, SearchResponse,
    SendMessageRequest, SendMessageResponse, StatusResponse,
};
use crate::error::Result;
use crate::event::{DeliveryMode, EventEnvelope};
use crate::message::{ChatDetail, ChatterInfo, NormalizedMessage};
use crate::region::Region;

/// Active upstream QR login handle maintained by the core session manager.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct QrLoginSessionHandle {
    pub session_id: String,
    pub region: Region,
    pub flow_key: String,
    pub token: String,
    pub qr_content: String,
    pub expires_in: u64,
    pub created_at: DateTime<Utc>,
}

/// Result of a single upstream QR login poll tick.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum QrLoginPollOutcome {
    Pending(QrLoginStatus),
    Confirmed(Box<AccountCredentials>),
}

/// Inbound event emitted by a live [`FeishuAccountClient`] to `larkport-core`.
#[derive(Debug, Clone, PartialEq)]
pub enum InboundFeishuEvent {
    Messages {
        messages: Vec<NormalizedMessage>,
        mode: DeliveryMode,
    },
    MessageRecalled {
        chat_id: String,
        msg_id: String,
        operator_id: Option<String>,
        recalled_at: DateTime<Utc>,
    },
    StatusChanged {
        status: AccountStatus,
        reason: Option<String>,
    },
}

/// Pure-HTTP QR login and cookie import driver implemented by `larkport-feishu`.
///
/// Object-safe via `#[async_trait]` so `Arc<dyn QrLoginDriver>` can be injected into
/// `larkport-core` and mocked in tests.
#[async_trait]
pub trait QrLoginDriver: Send + Sync {
    /// Initiates a QR login session against the regional accounts endpoint.
    async fn start_qr_login(&self, region: Region) -> Result<QrLoginSessionHandle>;

    /// Polls upstream once for the state of an active QR login session.
    async fn poll_qr_login(&self, session: &QrLoginSessionHandle) -> Result<QrLoginPollOutcome>;

    /// Validates an imported browser Cookie string and fetches account metadata.
    async fn import_cookie(&self, region: Region, cookie: &str) -> Result<AccountCredentials>;
}

/// Live or mocked upstream Feishu / Lark Web client for a single authenticated account.
///
/// Object-safe via `#[async_trait]` for `Arc<dyn FeishuAccountClient>`.
#[async_trait]
pub trait FeishuAccountClient: Send + Sync {
    fn account_id(&self) -> &str;
    fn region(&self) -> Region;
    fn user_id(&self) -> &str;

    /// Runs the Frontier WebSocket event loop (with heartbeat, ACK, and reconnect probing)
    /// until `shutdown` transitions to `true` or an unrecoverable `AuthRequired` state occurs.
    async fn connect_and_run(
        &self,
        inbound_tx: mpsc::Sender<InboundFeishuEvent>,
        shutdown: watch::Receiver<bool>,
    ) -> Result<()>;

    /// Fetches recently updated inbox chats in read-only mode (does not mark messages read).
    async fn pull_recent_chats(&self, limit: usize) -> Result<Vec<ChatDetail>>;

    /// Fetches metadata and latest `last_message_position` for the specified chat IDs.
    async fn pull_chats_by_ids(&self, chat_ids: &[String]) -> Result<Vec<ChatDetail>>;

    /// Resolves real chatter roles (`user` / `bot` / `ai`) and names.
    async fn pull_chatters_by_ids(&self, chatter_ids: &[String]) -> Result<Vec<ChatterInfo>>;

    /// Pulls messages within `[start_pos, end_pos]` inclusive for gap backfill or history.
    async fn pull_messages_by_positions(
        &self,
        chat_id: &str,
        start_pos: i64,
        end_pos: i64,
    ) -> Result<Vec<NormalizedMessage>>;

    /// Pulls specific messages by ID (e.g., to fill gaps in cmd=134 forward pushes).
    async fn pull_messages_by_ids(&self, msg_ids: &[String]) -> Result<Vec<NormalizedMessage>>;

    /// Executes upstream search across users, chats, and messages.
    async fn search(
        &self,
        query: &str,
        scope: crate::api::SearchScope,
        limit: usize,
    ) -> Result<SearchResponse>;

    /// Opens or creates a P2P chat with `user_id`.
    async fn create_p2p_chat(&self, user_id: &str) -> Result<ChatDetail>;

    /// Sends a message using a caller-generated `cid` and resolved thread anchors.
    async fn send_message(
        &self,
        req: &SendMessageRequest,
        cid: &str,
        resolved_root_id: Option<&str>,
        resolved_parent_id: Option<&str>,
    ) -> Result<SendMessageResponse>;

    async fn recall_message(&self, msg_id: &str) -> Result<()>;

    async fn add_reaction(&self, msg_id: &str, reaction: &str) -> Result<()>;

    async fn remove_reaction(&self, msg_id: &str, reaction: &str) -> Result<()>;

    async fn forward_messages(
        &self,
        msg_ids: &[String],
        to_chat_id: &str,
        merge: bool,
    ) -> Result<ForwardResponse>;

    async fn mark_read(
        &self,
        chat_id: &str,
        max_position: Option<i64>,
        msg_ids: &[String],
    ) -> Result<()>;

    async fn upload_media(
        &self,
        kind: MediaUploadKind,
        filename: &str,
        mime: &str,
        data: Bytes,
    ) -> Result<MediaUploadResponse>;

    async fn download_media(
        &self,
        chat_id: &str,
        msg_id: &str,
        media_key: &str,
    ) -> Result<MediaDownloadData>;

    /// Dynamic RPC escape hatch backed by `prost-reflect`.
    async fn raw_rpc(&self, command: &str, payload: serde_json::Value) -> Result<RawRpcResponse>;
}

/// Factory that constructs a [`FeishuAccountClient`] for a given account alias and credentials.
pub trait FeishuClientFactory: Send + Sync {
    fn create_client(
        &self,
        account_id: String,
        credentials: AccountCredentials,
    ) -> Result<Arc<dyn FeishuAccountClient>>;
}

/// Core multi-account engine contract consumed by `larkport-server` (`State<Arc<dyn LarkPortEngine>>`).
#[async_trait]
pub trait LarkPortEngine: Send + Sync {
    async fn status(&self) -> Result<StatusResponse>;

    async fn list_accounts(&self) -> Result<Vec<AccountSummary>>;

    async fn start_qr_login(
        &self,
        account_id: &str,
        req: QrLoginStartRequest,
    ) -> Result<QrLoginStartResponse>;

    async fn poll_qr_login(
        &self,
        account_id: &str,
        session_id: &str,
        wait_sec: Option<u64>,
    ) -> Result<QrLoginPollResponse>;

    async fn import_cookie(
        &self,
        account_id: &str,
        req: CookieImportRequest,
    ) -> Result<AccountSummary>;

    async fn reconnect_account(&self, account_id: &str) -> Result<AccountSummary>;

    async fn delete_account(&self, account_id: &str, purge_data: bool) -> Result<()>;

    /// Subscribes to the live in-memory event broadcast bus (step 1 of gap-free SSE switching).
    async fn subscribe_events(&self) -> Result<broadcast::Receiver<Arc<EventEnvelope>>>;

    /// Fetches persisted events strictly after `since_seq` ordered by `seq_id ASC`.
    async fn query_events_after(
        &self,
        account_id: Option<&str>,
        since_seq: u64,
        limit: usize,
        include_backfill: bool,
    ) -> Result<Vec<EventEnvelope>>;

    /// Queries historical events for CLI `replay` dry-run testing.
    async fn replay_events(&self, query: EventReplayQuery) -> Result<EventReplayResponse>;

    /// Returns the highest persisted global `seq_id` (0 if no events exist yet).
    async fn latest_seq_id(&self) -> Result<u64>;

    async fn list_chats(&self, query: ChatListQuery) -> Result<ChatListResponse>;

    async fn get_chat(&self, account_id: Option<&str>, chat_id: &str) -> Result<ChatDetail>;

    async fn get_chat_messages(
        &self,
        chat_id: &str,
        query: HistoryQuery,
    ) -> Result<HistoryResponse>;

    /// Looks up a single message by ID (used by `larkport reply <msg_id>` to resolve chat/thread).
    async fn get_message(
        &self,
        account_id: Option<&str>,
        msg_id: &str,
    ) -> Result<NormalizedMessage>;

    async fn search(&self, query: SearchQuery) -> Result<SearchResponse>;

    async fn create_p2p(&self, req: CreateP2pRequest) -> Result<CreateP2pResponse>;

    async fn send_message(
        &self,
        req: SendMessageRequest,
        idempotency_key: Option<&str>,
    ) -> Result<SendMessageResponse>;

    async fn recall_message(&self, msg_id: &str, req: RecallRequest) -> Result<()>;

    async fn add_reaction(&self, msg_id: &str, req: ReactionRequest) -> Result<()>;

    async fn remove_reaction(&self, msg_id: &str, account_id: &str, reaction: &str) -> Result<()>;

    async fn forward_messages(&self, req: ForwardRequest) -> Result<ForwardResponse>;

    async fn mark_read(&self, chat_id: &str, req: MarkReadRequest) -> Result<()>;

    async fn upload_media(
        &self,
        account_id: &str,
        kind: MediaUploadKind,
        filename: &str,
        mime: &str,
        data: Bytes,
    ) -> Result<MediaUploadResponse>;

    async fn download_media(&self, query: MediaDownloadQuery) -> Result<MediaDownloadData>;

    async fn raw_rpc(&self, req: RawRpcRequest) -> Result<RawRpcResponse>;
}
