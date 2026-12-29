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
    ChatListQuery, ChatListResponse, ContactsQuery, ContactsResponse, CreateP2pRequest,
    CreateP2pResponse, EventReplayQuery, EventReplayResponse, ForwardRequest, ForwardResponse,
    HistoryQuery, HistoryResponse, MarkReadRequest, MediaDownloadData, MediaDownloadQuery,
    MediaUploadKind, MediaUploadResponse, RawRpcRequest, RawRpcResponse, ReactionRequest,
    RecallRequest, SearchQuery, SearchResponse, SendMessageRequest, SendMessageResponse,
    StatusResponse, UpdateUserAliasRequest, UpdateUserAliasResponse, UserProfileResponse,
};
use crate::error::Result;
use crate::event::{DeliveryMode, EventEnvelope};
use crate::message::{ChatDetail, ChatterInfo, NormalizedMessage, UserProfileDetail};
use crate::region::Region;

/// 由核心会话管理器维护的活跃上游扫码登录句柄。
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

/// 单次上游扫码登录轮询的结果。
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum QrLoginPollOutcome {
    Pending(QrLoginStatus),
    Confirmed(Box<AccountCredentials>),
}

/// 运行中的 [`FeishuAccountClient`] 向 `larkport-core` 上报的入站事件。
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

/// 由 `larkport-feishu` 实现的纯 HTTP 扫码登录与 Cookie 导入驱动。
///
/// 通过 `#[async_trait]` 保持对象安全，便于将 `Arc<dyn QrLoginDriver>` 注入
/// `larkport-core` 并在测试中模拟。
#[async_trait]
pub trait QrLoginDriver: Send + Sync {
    /// 向对应区域的账号端点发起扫码登录会话。
    async fn start_qr_login(&self, region: Region) -> Result<QrLoginSessionHandle>;

    /// 向远端轮询一次活跃扫码登录会话的状态。
    async fn poll_qr_login(&self, session: &QrLoginSessionHandle) -> Result<QrLoginPollOutcome>;

    /// 校验导入的浏览器 Cookie 字符串并拉取账号元数据。
    async fn import_cookie(&self, region: Region, cookie: &str) -> Result<AccountCredentials>;
}

/// 面向单个已认证账号的真实或模拟上游飞书 / Lark Web 客户端。
///
/// 通过 `#[async_trait]` 保持对象安全，支持 `Arc<dyn FeishuAccountClient>`。
#[async_trait]
pub trait FeishuAccountClient: Send + Sync {
    fn account_id(&self) -> &str;
    fn region(&self) -> Region;
    fn user_id(&self) -> &str;

    /// 运行 Frontier WebSocket 事件循环（包含心跳、ACK 与重连探测），
    /// 直到 `shutdown` 变为 `true` 或出现不可恢复的 `AuthRequired` 状态。
    async fn connect_and_run(
        &self,
        inbound_tx: mpsc::Sender<InboundFeishuEvent>,
        shutdown: watch::Receiver<bool>,
    ) -> Result<()>;

    /// 以只读模式拉取近期更新的会话列表（不会触发已读标记）。
    async fn pull_recent_chats(&self, limit: usize) -> Result<Vec<ChatDetail>>;

    /// 按会话 ID 批量拉取元数据及最新的 `last_message_position`。
    async fn pull_chats_by_ids(&self, chat_ids: &[String]) -> Result<Vec<ChatDetail>>;

    /// 解析参与者的真实角色（`user` / `bot` / `ai`）与显示名称。
    async fn pull_chatters_by_ids(&self, chatter_ids: &[String]) -> Result<Vec<ChatterInfo>>;

    /// 按闭区间 `[start_pos, end_pos]` 拉取消息，用于缺口回补或历史消息查询。
    async fn pull_messages_by_positions(
        &self,
        chat_id: &str,
        start_pos: i64,
        end_pos: i64,
    ) -> Result<Vec<NormalizedMessage>>;

    /// 按消息 ID 批量拉取指定消息（例如用于补全 cmd=134 转发推送的缺失内容）。
    async fn pull_messages_by_ids(&self, msg_ids: &[String]) -> Result<Vec<NormalizedMessage>>;

    /// 执行覆盖用户、会话与消息的上游搜索。
    async fn search(
        &self,
        query: &str,
        scope: crate::api::SearchScope,
        limit: usize,
    ) -> Result<SearchResponse>;

    /// 打开或创建与 `user_id` 的单聊会话。
    async fn create_p2p_chat(&self, user_id: &str) -> Result<ChatDetail>;

    /// 使用调用方生成的 `cid`、解析后的回复锚点与会话话题模式发送消息。
    async fn send_message(
        &self,
        req: &SendMessageRequest,
        cid: &str,
        resolved_root_id: Option<&str>,
        resolved_parent_id: Option<&str>,
        is_thread_chat: bool,
    ) -> Result<SendMessageResponse>;

    async fn recall_message(&self, msg_id: &str) -> Result<()>;

    async fn add_reaction(&self, msg_id: &str, reaction: &str) -> Result<()>;

    async fn remove_reaction(&self, msg_id: &str, reaction: &str) -> Result<()>;

    async fn forward_messages(
        &self,
        msg_ids: &[String],
        to_chat_id: &str,
        merge: bool,
        cid: &str,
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

    /// 分页拉取当前账号的外部联系人列表（`chats.PullContactsRequest`）。
    async fn pull_contacts(&self, limit: usize) -> Result<ContactsResponse>;

    /// 拉取指定用户的完整飞书资料页（`users.PullUserProfileRequest`）。
    async fn pull_user_profile(&self, user_id: &str) -> Result<UserProfileDetail>;

    /// 设置或清空指定联系人的飞书备注名与备忘信息（`users.PutUserAliasRequest` / `users.PatchUserMemoRequest`）。
    async fn set_user_alias(
        &self,
        user_id: &str,
        alias: &str,
        memo_text: Option<&str>,
        contact_token: Option<&str>,
    ) -> Result<()>;

    /// 基于 `prost-reflect` 的动态 RPC 透传通道。
    async fn raw_rpc(&self, command: &str, payload: serde_json::Value) -> Result<RawRpcResponse>;
}

/// 根据账号别名与凭证构造 [`FeishuAccountClient`] 的工厂 trait。
pub trait FeishuClientFactory: Send + Sync {
    fn create_client(
        &self,
        account_id: String,
        credentials: AccountCredentials,
    ) -> Result<Arc<dyn FeishuAccountClient>>;
}

/// 供 `larkport-server`（`State<Arc<dyn LarkPortEngine>>`）调用的核心多账号引擎契约。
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

    /// 订阅内存中的实时事件广播总线（SSE 无缝切换的第一步）。
    async fn subscribe_events(&self) -> Result<broadcast::Receiver<Arc<EventEnvelope>>>;

    /// 按 `seq_id ASC` 顺序查询严格大于 `since_seq` 的已持久化事件。
    async fn query_events_after(
        &self,
        account_id: Option<&str>,
        since_seq: u64,
        limit: usize,
        include_backfill: bool,
    ) -> Result<Vec<EventEnvelope>>;

    /// 查询历史事件，供 CLI `replay` 回放演练使用。
    async fn replay_events(&self, query: EventReplayQuery) -> Result<EventReplayResponse>;

    /// 返回当前已持久化的最大全局 `seq_id`（尚无事件时返回 0）。
    async fn latest_seq_id(&self) -> Result<u64>;

    async fn list_chats(&self, query: ChatListQuery) -> Result<ChatListResponse>;

    async fn get_chat(&self, account_id: Option<&str>, chat_id: &str) -> Result<ChatDetail>;

    async fn get_chat_messages(
        &self,
        chat_id: &str,
        query: HistoryQuery,
    ) -> Result<HistoryResponse>;

    /// 按消息 ID 查询单条消息（供 `larkport reply <msg_id>` 解析所属会话与话题）。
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

    async fn list_contacts(&self, query: ContactsQuery) -> Result<ContactsResponse>;

    async fn get_user_profile(
        &self,
        account_id: Option<&str>,
        user_id: &str,
    ) -> Result<UserProfileResponse>;

    async fn set_user_alias(
        &self,
        user_id: &str,
        req: UpdateUserAliasRequest,
    ) -> Result<UpdateUserAliasResponse>;

    async fn raw_rpc(&self, req: RawRpcRequest) -> Result<RawRpcResponse>;
}
