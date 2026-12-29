use std::sync::{Arc, Mutex};
use std::time::Duration;

use axum::body::Body;
use axum::http::header::{
    AUTHORIZATION, CACHE_CONTROL, CONTENT_DISPOSITION, CONTENT_TYPE, COOKIE, RETRY_AFTER,
    SET_COOKIE, WWW_AUTHENTICATE,
};
use axum::http::{Method, Request, StatusCode};
use bytes::Bytes;
use chrono::{DateTime, Utc};
use http_body_util::BodyExt;
use larkport_server::{
    LarkPortEngine, ServerOptions, build_router, build_router_with_options,
    run_server_with_shutdown,
};
use larkport_types::{
    AccountStatus, AccountStatusChangedData, AccountSummary, AccountsResponse, ApiErrorResponse,
    ChatDetail, ChatListQuery, ChatListResponse, ChatSummary, ChatType, ChatterType,
    CookieImportRequest, CreateP2pRequest, CreateP2pResponse, DeliveryMode, ErrorCode, EventData,
    EventEnvelope, EventReplayQuery, EventReplayResponse, ForwardRequest, ForwardResponse,
    HealthResponse, HistoryQuery, HistoryResponse, HistorySource, LarkPortError, MarkReadRequest,
    MediaDownloadData, MediaDownloadQuery, MediaUploadKind, MediaUploadResponse, MessageContent,
    MessageFlags, MessageRecalledData, MessageType, NormalizedMessage, OkResponse,
    QrLoginPollResponse, QrLoginStartRequest, QrLoginStartResponse, QrLoginStatus, RawRpcRequest,
    RawRpcResponse, ReactionRequest, RecallRequest, Region, ReplyMode, ReplyTarget, Result,
    SearchQuery, SearchResponse, SearchScope, SearchUserHit, SendContent, SendMention,
    SendMessageRequest, SendMessageResponse, SenderSummary, ServerConfig, StatusResponse,
    ThreadInfo, ThreadScope, VERSION, async_trait,
};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{broadcast, oneshot};
use tower::ServiceExt;

const TEST_TOKEN: &str = "lp_test_secret_token_9876543210";

// ---------------------------------------------------------------------------
// 模拟引擎与测试辅助工具
// ---------------------------------------------------------------------------

#[derive(Debug, Default)]
struct RecordedCalls {
    reconnected_accounts: Vec<String>,
    deleted_accounts: Vec<(String, bool)>,
    qr_polls: Vec<(String, String, Option<u64>)>,
    send_requests: Vec<(SendMessageRequest, Option<String>)>,
    recalled: Vec<(String, String)>,
    added_reactions: Vec<(String, String, String)>,
    removed_reactions: Vec<(String, String, String)>,
    marked_read: Vec<(String, MarkReadRequest)>,
    uploads: Vec<(String, MediaUploadKind, String, String, usize)>,
    replay_queries: Vec<EventReplayQuery>,
    chat_queries: Vec<ChatListQuery>,
    history_queries: Vec<(String, HistoryQuery)>,
    search_queries: Vec<SearchQuery>,
}

type QueryHook = Box<dyn Fn(&MockEngine) + Send + Sync>;

struct MockEngine {
    events: Mutex<Vec<EventEnvelope>>,
    tx: broadcast::Sender<Arc<EventEnvelope>>,
    recorded: Mutex<RecordedCalls>,
    next_error: Mutex<Option<LarkPortError>>,
    on_query_events_after: Mutex<Option<QueryHook>>,
    download_override: Mutex<Option<MediaDownloadData>>,
}

impl MockEngine {
    fn new(broadcast_capacity: usize) -> Arc<Self> {
        let (tx, _) = broadcast::channel(broadcast_capacity);
        Arc::new(Self {
            events: Mutex::new(Vec::new()),
            tx,
            recorded: Mutex::new(RecordedCalls::default()),
            next_error: Mutex::new(None),
            on_query_events_after: Mutex::new(None),
            download_override: Mutex::new(None),
        })
    }

    fn set_next_error(&self, err: LarkPortError) {
        *self.next_error.lock().unwrap() = Some(err);
    }

    fn take_error(&self) -> Result<()> {
        if let Some(err) = self.next_error.lock().unwrap().take() {
            return Err(err);
        }
        Ok(())
    }

    fn set_download_data(&self, data: MediaDownloadData) {
        *self.download_override.lock().unwrap() = Some(data);
    }

    /// 仅将事件持久化到模拟存储中，不进行实时广播（历史事件）。
    fn store_event(&self, event: EventEnvelope) {
        self.events.lock().unwrap().push(event);
    }

    /// 将事件持久化到模拟存储并同步进行实时广播。
    fn publish_event(&self, event: EventEnvelope) {
        let arc = Arc::new(event.clone());
        self.events.lock().unwrap().push(event);
        let _ = self.tx.send(arc);
    }

    fn sample_message(msg_id: &str, chat_id: &str, text: &str) -> NormalizedMessage {
        NormalizedMessage {
            cid: None,
            updated_at: None,
            msg_id: msg_id.to_owned(),
            position: Some(42),
            created_at: DateTime::parse_from_rfc3339("2026-12-09T03:00:00Z")
                .unwrap()
                .with_timezone(&Utc),
            msg_type: MessageType::Text,
            chat: ChatSummary {
                chat_id: chat_id.to_owned(),
                chat_type: ChatType::Group,
                is_thread_chat: false,
                is_self_chat: false,
                name: Some("Engineering".to_owned()),
            },
            sender: SenderSummary {
                user_id: "u_alice".to_owned(),
                name: Some("Alice".to_owned()),
                chatter_type: ChatterType::User,
                is_self: false,
            },
            flags: MessageFlags {
                at_me: true,
                sent_by_larkport: false,
                recalled: false,
            },
            thread: ThreadInfo {
                scope: ThreadScope::Chat,
                reply_anchor: None,
                root_id: None,
                parent_id: None,
            },
            content: MessageContent {
                title: None,
                text: text.to_owned(),
                mentions: vec![],
                attachments: vec![],
                card: None,
                merge_forward: None,
            },
        }
    }

    fn make_message_event(
        seq_id: u64,
        account_id: &str,
        chat_id: &str,
        mode: DeliveryMode,
        text: &str,
    ) -> EventEnvelope {
        EventEnvelope::message_received(
            seq_id,
            account_id,
            Region::Feishu,
            mode,
            Self::sample_message(&format!("m_{seq_id}"), chat_id, text),
        )
    }
}

#[async_trait]
impl LarkPortEngine for MockEngine {
    async fn status(&self) -> Result<StatusResponse> {
        self.take_error()?;
        let latest = self
            .events
            .lock()
            .unwrap()
            .iter()
            .map(|e| e.seq_id)
            .max()
            .unwrap_or(0);
        Ok(StatusResponse {
            version: VERSION.to_owned(),
            uptime_sec: 123,
            latest_seq_id: latest,
            accounts: vec![AccountSummary {
                account_id: "work".to_owned(),
                region: Region::Feishu,
                user_id: Some("u_1".to_owned()),
                user_name: Some("Work Bot".to_owned()),
                status: AccountStatus::Running,
                last_error: None,
                updated_at: Utc::now(),
            }],
        })
    }

    async fn list_accounts(&self) -> Result<Vec<AccountSummary>> {
        self.take_error()?;
        Ok(vec![
            AccountSummary {
                account_id: "work".to_owned(),
                region: Region::Feishu,
                user_id: Some("u_1".to_owned()),
                user_name: Some("Alice".to_owned()),
                status: AccountStatus::Running,
                last_error: None,
                updated_at: Utc::now(),
            },
            AccountSummary {
                account_id: "intl".to_owned(),
                region: Region::Lark,
                user_id: Some("u_2".to_owned()),
                user_name: Some("Bob".to_owned()),
                status: AccountStatus::AuthRequired,
                last_error: Some("session expired".to_owned()),
                updated_at: Utc::now(),
            },
        ])
    }

    async fn start_qr_login(
        &self,
        account_id: &str,
        req: QrLoginStartRequest,
    ) -> Result<QrLoginStartResponse> {
        self.take_error()?;
        Ok(QrLoginStartResponse {
            session_id: format!("sess-{account_id}-{}", req.region),
            qr_content: r#"{"qrlogin":{"token":"tok-abc"}}"#.to_owned(),
            expires_in: 180,
        })
    }

    async fn poll_qr_login(
        &self,
        account_id: &str,
        session_id: &str,
        wait_sec: Option<u64>,
    ) -> Result<QrLoginPollResponse> {
        self.take_error()?;
        self.recorded.lock().unwrap().qr_polls.push((
            account_id.to_owned(),
            session_id.to_owned(),
            wait_sec,
        ));
        Ok(QrLoginPollResponse {
            session_id: session_id.to_owned(),
            status: QrLoginStatus::Confirmed,
            account: Some(AccountSummary {
                account_id: account_id.to_owned(),
                region: Region::Feishu,
                user_id: Some("u_1".to_owned()),
                user_name: Some("Alice".to_owned()),
                status: AccountStatus::Running,
                last_error: None,
                updated_at: Utc::now(),
            }),
            message: Some("login confirmed".to_owned()),
        })
    }

    async fn import_cookie(
        &self,
        account_id: &str,
        req: CookieImportRequest,
    ) -> Result<AccountSummary> {
        self.take_error()?;
        if req.cookie.trim().is_empty() {
            return Err(LarkPortError::InvalidArgument("empty cookie".to_owned()));
        }
        Ok(AccountSummary {
            account_id: account_id.to_owned(),
            region: req.region,
            user_id: Some("u_cookie".to_owned()),
            user_name: Some("Imported".to_owned()),
            status: AccountStatus::Running,
            last_error: None,
            updated_at: Utc::now(),
        })
    }

    async fn reconnect_account(&self, account_id: &str) -> Result<AccountSummary> {
        self.take_error()?;
        self.recorded
            .lock()
            .unwrap()
            .reconnected_accounts
            .push(account_id.to_owned());
        Ok(AccountSummary {
            account_id: account_id.to_owned(),
            region: Region::Feishu,
            user_id: Some("u_1".to_owned()),
            user_name: Some("Alice".to_owned()),
            status: AccountStatus::Connecting,
            last_error: None,
            updated_at: Utc::now(),
        })
    }

    async fn delete_account(&self, account_id: &str, purge_data: bool) -> Result<()> {
        self.take_error()?;
        self.recorded
            .lock()
            .unwrap()
            .deleted_accounts
            .push((account_id.to_owned(), purge_data));
        Ok(())
    }

    async fn subscribe_events(&self) -> Result<broadcast::Receiver<Arc<EventEnvelope>>> {
        self.take_error()?;
        Ok(self.tx.subscribe())
    }

    async fn query_events_after(
        &self,
        account_id: Option<&str>,
        since_seq: u64,
        limit: usize,
        include_backfill: bool,
    ) -> Result<Vec<EventEnvelope>> {
        self.take_error()?;
        // 可选钩子，用于模拟历史补齐窗口期间并发发布的事件。
        let hook = self.on_query_events_after.lock().unwrap().take();
        if let Some(f) = hook {
            f(self);
        }

        let events = self.events.lock().unwrap();
        let filtered = events
            .iter()
            .filter(|e| e.seq_id > since_seq)
            .filter(|e| include_backfill || e.delivery_mode != DeliveryMode::Backfill)
            .filter(|e| match account_id {
                Some(acc) => e.account_id.as_deref() == Some(acc),
                None => true,
            })
            .take(limit)
            .cloned()
            .collect();
        Ok(filtered)
    }

    async fn replay_events(&self, query: EventReplayQuery) -> Result<EventReplayResponse> {
        self.take_error()?;
        self.recorded
            .lock()
            .unwrap()
            .replay_queries
            .push(query.clone());
        let events = self.events.lock().unwrap();
        let latest_seq_id = events.iter().map(|e| e.seq_id).max().unwrap_or(0);
        let limit = query.limit.unwrap_or(50);
        let matched: Vec<EventEnvelope> = events
            .iter()
            .filter(|e| match query.since_seq {
                Some(s) => e.seq_id > s,
                None => true,
            })
            .filter(|e| match query.account.as_deref() {
                Some(acc) => e.account_id.as_deref() == Some(acc),
                None => true,
            })
            .filter(|e| match query.chat_id.as_deref() {
                Some(cid) => e.chat_id() == Some(cid),
                None => true,
            })
            .take(limit)
            .cloned()
            .collect();
        Ok(EventReplayResponse {
            events: matched,
            latest_seq_id,
        })
    }

    async fn latest_seq_id(&self) -> Result<u64> {
        self.take_error()?;
        Ok(self
            .events
            .lock()
            .unwrap()
            .iter()
            .map(|e| e.seq_id)
            .max()
            .unwrap_or(0))
    }

    async fn list_chats(&self, query: ChatListQuery) -> Result<ChatListResponse> {
        self.take_error()?;
        self.recorded.lock().unwrap().chat_queries.push(query);
        Ok(ChatListResponse {
            chats: vec![ChatDetail {
                summary: ChatSummary {
                    chat_id: "c_100".to_owned(),
                    chat_type: ChatType::Group,
                    is_thread_chat: false,
                    is_self_chat: false,
                    name: Some("Engineering".to_owned()),
                },
                last_position: 99,
                updated_at: Utc::now(),
            }],
        })
    }

    async fn get_chat(&self, _account_id: Option<&str>, chat_id: &str) -> Result<ChatDetail> {
        self.take_error()?;
        Ok(ChatDetail {
            summary: ChatSummary {
                chat_id: chat_id.to_owned(),
                chat_type: ChatType::TopicGroup,
                is_thread_chat: true,
                is_self_chat: false,
                name: Some("Topic Group".to_owned()),
            },
            last_position: 500,
            updated_at: Utc::now(),
        })
    }

    async fn get_chat_messages(
        &self,
        chat_id: &str,
        query: HistoryQuery,
    ) -> Result<HistoryResponse> {
        self.take_error()?;
        self.recorded
            .lock()
            .unwrap()
            .history_queries
            .push((chat_id.to_owned(), query));
        Ok(HistoryResponse {
            chat_id: chat_id.to_owned(),
            messages: vec![Self::sample_message("m_hist_1", chat_id, "history msg")],
            has_more: true,
        })
    }

    async fn get_message(
        &self,
        _account_id: Option<&str>,
        msg_id: &str,
    ) -> Result<NormalizedMessage> {
        self.take_error()?;
        let mut msg = Self::sample_message(msg_id, "c_topic_1", "target reply msg");
        msg.thread = ThreadInfo {
            scope: ThreadScope::Topic,
            reply_anchor: Some("m_root_9".to_owned()),
            root_id: Some("m_root_9".to_owned()),
            parent_id: None,
        };
        Ok(msg)
    }

    async fn search(&self, query: SearchQuery) -> Result<SearchResponse> {
        self.take_error()?;
        self.recorded
            .lock()
            .unwrap()
            .search_queries
            .push(query.clone());
        Ok(SearchResponse {
            users: vec![SearchUserHit {
                user_id: "u_99".to_owned(),
                name: format!("Hit for {}", query.q),
                chatter_type: ChatterType::User,
            }],
            chats: vec![],
            messages: vec![],
        })
    }

    async fn create_p2p(&self, req: CreateP2pRequest) -> Result<CreateP2pResponse> {
        self.take_error()?;
        let chat_id = format!("p2p_{}_{}", req.account_id, req.user_id);
        Ok(CreateP2pResponse {
            chat_id: chat_id.clone(),
            chat: ChatDetail {
                summary: ChatSummary {
                    chat_id,
                    chat_type: ChatType::P2p,
                    is_thread_chat: false,
                    is_self_chat: false,
                    name: None,
                },
                last_position: 0,
                updated_at: Utc::now(),
            },
        })
    }

    async fn send_message(
        &self,
        req: SendMessageRequest,
        idempotency_key: Option<&str>,
    ) -> Result<SendMessageResponse> {
        self.take_error()?;
        self.recorded
            .lock()
            .unwrap()
            .send_requests
            .push((req, idempotency_key.map(str::to_owned)));
        Ok(SendMessageResponse {
            msg_id: "m_sent_777".to_owned(),
            cid: idempotency_key.unwrap_or("cid_auto").to_owned(),
            sent_at: Utc::now(),
        })
    }

    async fn recall_message(&self, msg_id: &str, req: RecallRequest) -> Result<()> {
        self.take_error()?;
        self.recorded
            .lock()
            .unwrap()
            .recalled
            .push((msg_id.to_owned(), req.account_id));
        Ok(())
    }

    async fn add_reaction(&self, msg_id: &str, req: ReactionRequest) -> Result<()> {
        self.take_error()?;
        self.recorded.lock().unwrap().added_reactions.push((
            msg_id.to_owned(),
            req.account_id,
            req.reaction,
        ));
        Ok(())
    }

    async fn remove_reaction(&self, msg_id: &str, account_id: &str, reaction: &str) -> Result<()> {
        self.take_error()?;
        self.recorded.lock().unwrap().removed_reactions.push((
            msg_id.to_owned(),
            account_id.to_owned(),
            reaction.to_owned(),
        ));
        Ok(())
    }

    async fn forward_messages(&self, req: ForwardRequest) -> Result<ForwardResponse> {
        self.take_error()?;
        let forwarded: Vec<String> = if req.merge {
            vec![format!("m_merged_to_{}", req.to_chat_id)]
        } else {
            req.msg_ids
                .iter()
                .map(|id| format!("fwd_{id}_to_{}", req.to_chat_id))
                .collect()
        };
        Ok(ForwardResponse {
            msg_ids: forwarded,
            sent_at: Utc::now(),
        })
    }

    async fn mark_read(&self, chat_id: &str, req: MarkReadRequest) -> Result<()> {
        self.take_error()?;
        self.recorded
            .lock()
            .unwrap()
            .marked_read
            .push((chat_id.to_owned(), req));
        Ok(())
    }

    async fn upload_media(
        &self,
        account_id: &str,
        kind: MediaUploadKind,
        filename: &str,
        mime: &str,
        data: Bytes,
    ) -> Result<MediaUploadResponse> {
        self.take_error()?;
        self.recorded.lock().unwrap().uploads.push((
            account_id.to_owned(),
            kind,
            filename.to_owned(),
            mime.to_owned(),
            data.len(),
        ));
        Ok(MediaUploadResponse {
            media_key: format!("key_{account_id}_{filename}"),
            filename: filename.to_owned(),
            size: data.len() as u64,
            mime: mime.to_owned(),
        })
    }

    async fn download_media(&self, _query: MediaDownloadQuery) -> Result<MediaDownloadData> {
        self.take_error()?;
        if let Some(custom) = self.download_override.lock().unwrap().clone() {
            return Ok(custom);
        }
        Ok(MediaDownloadData {
            bytes: Bytes::from_static(b"binary-media-payload"),
            filename: Some("report.pdf".to_owned()),
            mime: "application/pdf".to_owned(),
            size: 20,
        })
    }

    async fn list_contacts(
        &self,
        _query: larkport_types::ContactsQuery,
    ) -> Result<larkport_types::ContactsResponse> {
        self.take_error()?;
        Ok(larkport_types::ContactsResponse {
            contacts: vec![larkport_types::ContactDetail {
                user_id: "u_ext_1".to_owned(),
                chatter_type: ChatterType::User,
                name: Some("星辰-wangwei".to_owned()),
                en_name: Some("王伟".to_owned()),
                alias: None,
                another_name: None,
                description: None,
                email: None,
                tenant_id: Some("t_ext".to_owned()),
            }],
            has_more: false,
        })
    }

    async fn get_user_profile(
        &self,
        _account_id: Option<&str>,
        user_id: &str,
    ) -> Result<larkport_types::UserProfileResponse> {
        self.take_error()?;
        Ok(larkport_types::UserProfileResponse {
            profile: larkport_types::UserProfileDetail {
                user_id: user_id.to_owned(),
                name: Some("星辰-wangwei".to_owned()),
                en_name: Some("王伟".to_owned()),
                alias: Some("王伟".to_owned()),
                department_name: Some("研发部".to_owned()),
                tenant_id: Some("t_ext".to_owned()),
                tenant_name: Some("外部公司".to_owned()),
                description: None,
                email: Some("wangwei@example.com".to_owned()),
                city: None,
                employee_id: None,
                is_friend: true,
                is_resigned: false,
                contact_token: Some("tok_1".to_owned()),
                international_name: std::collections::BTreeMap::new(),
                custom_fields: std::collections::BTreeMap::new(),
            },
        })
    }

    async fn set_user_alias(
        &self,
        user_id: &str,
        req: larkport_types::UpdateUserAliasRequest,
    ) -> Result<larkport_types::UpdateUserAliasResponse> {
        self.take_error()?;
        Ok(larkport_types::UpdateUserAliasResponse {
            ok: true,
            user_id: user_id.to_owned(),
            alias: req.alias,
        })
    }

    async fn raw_rpc(&self, req: RawRpcRequest) -> Result<RawRpcResponse> {
        self.take_error()?;
        Ok(RawRpcResponse {
            command: req.command,
            status: 0,
            payload: serde_json::json!({
                "echo": req.payload,
                "account_id": req.account_id,
            }),
        })
    }
}

fn auth_header() -> String {
    format!("Bearer {TEST_TOKEN}")
}

async fn read_json<T: serde::de::DeserializeOwned>(resp: axum::response::Response) -> T {
    let bytes = resp.into_body().collect().await.unwrap().to_bytes();
    serde_json::from_slice(&bytes).unwrap_or_else(|e| {
        panic!(
            "反序列化 JSON 失败（{e}）；响应体为: {}",
            String::from_utf8_lossy(&bytes)
        )
    })
}

fn build_multipart_body(
    boundary: &str,
    fields: &[(&str, &str)],
    file: Option<(&str, &str, &str, &[u8])>,
) -> Vec<u8> {
    let mut body = Vec::new();
    for (name, value) in fields {
        body.extend_from_slice(format!("--{boundary}\r\n").as_bytes());
        body.extend_from_slice(
            format!("Content-Disposition: form-data; name=\"{name}\"\r\n\r\n").as_bytes(),
        );
        body.extend_from_slice(value.as_bytes());
        body.extend_from_slice(b"\r\n");
    }
    if let Some((field_name, filename, content_type, data)) = file {
        body.extend_from_slice(format!("--{boundary}\r\n").as_bytes());
        body.extend_from_slice(
            format!(
                "Content-Disposition: form-data; name=\"{field_name}\"; filename=\"{filename}\"\r\n"
            )
            .as_bytes(),
        );
        body.extend_from_slice(format!("Content-Type: {content_type}\r\n\r\n").as_bytes());
        body.extend_from_slice(data);
        body.extend_from_slice(b"\r\n");
    }
    body.extend_from_slice(format!("--{boundary}--\r\n").as_bytes());
    body
}

#[derive(Debug, Clone)]
struct ParsedSseFrame {
    id: Option<String>,
    event: Option<String>,
    data: String,
}

async fn read_sse_frames(body: Body, expected_count: usize) -> Vec<ParsedSseFrame> {
    let mut stream = body.into_data_stream();
    let mut buffer = String::new();
    let mut frames = Vec::new();

    let fut = async {
        while frames.len() < expected_count {
            let Some(chunk) = futures::StreamExt::next(&mut stream).await else {
                break;
            };
            let bytes = chunk.unwrap();
            buffer.push_str(&String::from_utf8_lossy(&bytes));
            buffer = buffer.replace("\r\n", "\n");

            while let Some(pos) = buffer.find("\n\n") {
                let raw_frame = buffer[..pos].to_owned();
                buffer.drain(..pos + 2);
                if let Some(frame) = parse_single_sse_frame(&raw_frame) {
                    frames.push(frame);
                    if frames.len() >= expected_count {
                        break;
                    }
                }
            }
        }
    };

    tokio::time::timeout(Duration::from_secs(5), fut)
        .await
        .expect("等待 SSE 帧超时");

    frames
}

fn parse_single_sse_frame(raw: &str) -> Option<ParsedSseFrame> {
    let mut id = None;
    let mut event = None;
    let mut data_lines = Vec::new();

    for line in raw.lines() {
        if line.starts_with(':') || line.is_empty() {
            continue;
        }
        if let Some(val) = line.strip_prefix("id:") {
            id = Some(val.trim().to_owned());
        } else if let Some(val) = line.strip_prefix("event:") {
            event = Some(val.trim().to_owned());
        } else if let Some(val) = line.strip_prefix("data:") {
            data_lines.push(val.trim_start().to_owned());
        }
    }

    if data_lines.is_empty() && event.is_none() && id.is_none() {
        return None;
    }

    Some(ParsedSseFrame {
        id,
        event,
        data: data_lines.join("\n"),
    })
}

// ---------------------------------------------------------------------------
// 1. 单密钥 Bearer 鉴权测试
// ---------------------------------------------------------------------------

#[tokio::test]
async fn single_key_bearer_auth_matrix() {
    let engine = MockEngine::new(16);
    let app = build_router(engine, TEST_TOKEN.to_owned());

    // 公开健康检查接口无需 Authorization 请求头即可访问。
    let resp = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/api/v1/health")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let health: HealthResponse = read_json(resp).await;
    assert!(health.ok);
    assert_eq!(health.version, VERSION);

    // 受保护路由未携带 Authorization 请求头 -> 返回 401 UNAUTHORIZED 及 WWW-Authenticate。
    let resp = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/api/v1/status")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::UNAUTHORIZED);
    assert!(resp.headers().get(WWW_AUTHENTICATE).is_some());
    let err: ApiErrorResponse = read_json(resp).await;
    assert_eq!(err.error.code, ErrorCode::Unauthorized);

    // 错误的 Bearer 令牌 -> 401。
    let resp = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/api/v1/status")
                .header(AUTHORIZATION, "Bearer wrong_token")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::UNAUTHORIZED);

    // 非 Bearer 鉴权方案 -> 401。
    let resp = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/api/v1/status")
                .header(AUTHORIZATION, format!("Basic {TEST_TOKEN}"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::UNAUTHORIZED);

    // 仅通过查询参数传令牌而未携带 Authorization -> 401 拒绝。
    let resp = app
        .clone()
        .oneshot(
            Request::builder()
                .uri(format!("/api/v1/status?token={TEST_TOKEN}"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::UNAUTHORIZED);

    // 即便同时携带有效 Bearer 请求头，查询参数中的令牌仍须返回 401 拒绝。
    for param in ["token", "auth_token", "access_token", "api_key"] {
        let resp = app
            .clone()
            .oneshot(
                Request::builder()
                    .uri(format!("/api/v1/status?{param}={TEST_TOKEN}"))
                    .header(AUTHORIZATION, auth_header())
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(
            resp.status(),
            StatusCode::UNAUTHORIZED,
            "查询参数 '{param}' 必须被拒绝"
        );
    }

    // 有效 Bearer 请求头 -> 200 OK。
    let resp = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/api/v1/status")
                .header(AUTHORIZATION, auth_header())
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let status: StatusResponse = read_json(resp).await;
    assert_eq!(status.version, VERSION);
    assert_eq!(status.uptime_sec, 123);

    // 未鉴权访问未知 /api/v1/* 路径仍返回 401（鉴权中间件覆盖除 health 外的全部路由）。
    let resp = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/api/v1/does-not-exist")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::UNAUTHORIZED);

    // 未鉴权 POST 携带非法 JSON 仍返回 401（鉴权先于 JSON 解析执行）。
    let resp = app
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/api/v1/messages/send")
                .header(CONTENT_TYPE, "application/json")
                .body(Body::from("{broken-json"))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::UNAUTHORIZED);

    // 服务端未配置令牌时默认拒绝所有受保护请求。
    let closed_app = build_router(MockEngine::new(8), String::new());
    let resp = closed_app
        .oneshot(
            Request::builder()
                .uri("/api/v1/status")
                .header(AUTHORIZATION, "Bearer ")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::UNAUTHORIZED);
}

// ---------------------------------------------------------------------------
// 2. 账号管理与扫码登录接口
// ---------------------------------------------------------------------------

#[tokio::test]
async fn account_and_qr_login_endpoints() {
    let engine = MockEngine::new(16);
    let app = build_router(
        Arc::clone(&engine) as Arc<dyn LarkPortEngine>,
        TEST_TOKEN.to_owned(),
    );

    // GET /api/v1/accounts
    let resp = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/api/v1/accounts")
                .header(AUTHORIZATION, auth_header())
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let accounts: AccountsResponse = read_json(resp).await;
    assert_eq!(accounts.accounts.len(), 2);
    assert_eq!(accounts.accounts[0].account_id, "work");

    // POST /api/v1/accounts/work/qr-login/start
    let resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/api/v1/accounts/work/qr-login/start")
                .header(AUTHORIZATION, auth_header())
                .header(CONTENT_TYPE, "application/json")
                .body(Body::from(
                    serde_json::to_vec(&QrLoginStartRequest {
                        region: Region::Lark,
                    })
                    .unwrap(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let started: QrLoginStartResponse = read_json(resp).await;
    assert_eq!(started.session_id, "sess-work-lark");
    assert_eq!(started.expires_in, 180);

    // GET /api/v1/accounts/work/qr-login/sess-1?wait_sec=20
    let resp = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/api/v1/accounts/work/qr-login/sess-1?wait_sec=20")
                .header(AUTHORIZATION, auth_header())
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let polled: QrLoginPollResponse = read_json(resp).await;
    assert_eq!(polled.status, QrLoginStatus::Confirmed);
    assert_eq!(polled.account.unwrap().account_id, "work");
    assert_eq!(
        engine.recorded.lock().unwrap().qr_polls,
        vec![("work".to_owned(), "sess-1".to_owned(), Some(20))]
    );

    // POST /api/v1/accounts/work/cookie-import
    let resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/api/v1/accounts/work/cookie-import")
                .header(AUTHORIZATION, auth_header())
                .header(CONTENT_TYPE, "application/json")
                .body(Body::from(
                    serde_json::to_vec(&CookieImportRequest {
                        region: Region::Feishu,
                        cookie: "session=abc; passport_web_did=did1".to_owned(),
                    })
                    .unwrap(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let imported: AccountSummary = read_json(resp).await;
    assert_eq!(imported.account_id, "work");
    assert_eq!(imported.user_id.as_deref(), Some("u_cookie"));

    // POST /api/v1/accounts/work/reconnect -> OkResponse
    let resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/api/v1/accounts/work/reconnect")
                .header(AUTHORIZATION, auth_header())
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let ok: OkResponse = read_json(resp).await;
    assert!(ok.ok);
    assert_eq!(
        engine.recorded.lock().unwrap().reconnected_accounts,
        vec!["work".to_owned()]
    );

    // DELETE /api/v1/accounts/work?purge_data=true -> OkResponse
    let resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::DELETE)
                .uri("/api/v1/accounts/work?purge_data=true")
                .header(AUTHORIZATION, auth_header())
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let ok: OkResponse = read_json(resp).await;
    assert!(ok.ok);

    // DELETE /api/v1/accounts/intl（默认 purge_data=false）
    let resp = app
        .oneshot(
            Request::builder()
                .method(Method::DELETE)
                .uri("/api/v1/accounts/intl")
                .header(AUTHORIZATION, auth_header())
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    assert_eq!(
        engine.recorded.lock().unwrap().deleted_accounts,
        vec![("work".to_owned(), true), ("intl".to_owned(), false)]
    );
}

// ---------------------------------------------------------------------------
// 3. SSE 事件流测试：无间隙补齐转实时、去重、落后恢复、过滤与心跳
// ---------------------------------------------------------------------------

#[tokio::test]
async fn sse_gap_free_catchup_overlap_dedup_and_live_handoff() {
    let engine = MockEngine::new(32);
    engine.store_event(MockEngine::make_message_event(
        1,
        "work",
        "c1",
        DeliveryMode::Realtime,
        "e1",
    ));
    engine.store_event(MockEngine::make_message_event(
        2,
        "work",
        "c1",
        DeliveryMode::Realtime,
        "e2",
    ));
    engine.store_event(MockEngine::make_message_event(
        3,
        "work",
        "c1",
        DeliveryMode::Realtime,
        "e3",
    ));

    // 模拟 seq 4 在 subscribe_events() 之后、query_events_after() 读取存储之前到达，
    // 使 seq 4 同时出现在历史补齐批次与实时广播队列中。
    *engine.on_query_events_after.lock().unwrap() = Some(Box::new(|eng| {
        eng.publish_event(MockEngine::make_message_event(
            4,
            "work",
            "c1",
            DeliveryMode::Realtime,
            "e4-overlap",
        ));
    }));

    let app = build_router(
        Arc::clone(&engine) as Arc<dyn LarkPortEngine>,
        TEST_TOKEN.to_owned(),
    );

    let resp = app
        .oneshot(
            Request::builder()
                .uri("/api/v1/events/stream?since_seq=1")
                .header(AUTHORIZATION, auth_header())
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();

    assert_eq!(resp.status(), StatusCode::OK);
    assert!(
        resp.headers()
            .get(CONTENT_TYPE)
            .unwrap()
            .to_str()
            .unwrap()
            .starts_with("text/event-stream")
    );
    assert_eq!(
        resp.headers()
            .get("x-accel-buffering")
            .unwrap()
            .to_str()
            .unwrap(),
        "no"
    );
    assert_eq!(
        resp.headers().get(CACHE_CONTROL).unwrap().to_str().unwrap(),
        "no-cache"
    );

    // 在流建立之后实时发布 seq 5。
    let engine_live = Arc::clone(&engine);
    tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(20)).await;
        engine_live.publish_event(MockEngine::make_message_event(
            5,
            "work",
            "c1",
            DeliveryMode::Realtime,
            "e5-live",
        ));
    });

    let frames = read_sse_frames(resp.into_body(), 4).await;
    let seqs: Vec<u64> = frames
        .iter()
        .map(|f| {
            assert_eq!(f.event.as_deref(), Some("message.received"));
            let env: EventEnvelope = serde_json::from_str(&f.data).unwrap();
            assert_eq!(f.id.as_deref(), Some(env.seq_id.to_string().as_str()));
            env.seq_id
        })
        .collect();

    // 必须无重复、无缺口地收到 [2, 3, 4, 5]（seq 4 已去重）。
    assert_eq!(seqs, vec![2, 3, 4, 5]);
}

#[tokio::test]
async fn sse_last_event_id_from_now_and_filtering() {
    let engine = MockEngine::new(32);
    engine.store_event(MockEngine::make_message_event(
        1,
        "work",
        "c1",
        DeliveryMode::Realtime,
        "w1",
    ));
    engine.store_event(MockEngine::make_message_event(
        2,
        "other",
        "c2",
        DeliveryMode::Realtime,
        "o2",
    ));
    engine.store_event(MockEngine::make_message_event(
        3,
        "work",
        "c1",
        DeliveryMode::Backfill,
        "w3-backfill",
    ));
    engine.store_event(MockEngine::make_message_event(
        4,
        "work",
        "c1",
        DeliveryMode::Realtime,
        "w4",
    ));

    let app = build_router(
        Arc::clone(&engine) as Arc<dyn LarkPortEngine>,
        TEST_TOKEN.to_owned(),
    );

    // 1. Last-Event-ID 优先于 since_seq/from_now，同时叠加 account 与 include_backfill 过滤。
    let resp = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/api/v1/events/stream?account=work&include_backfill=false&from_now=true")
                .header(AUTHORIZATION, auth_header())
                .header("Last-Event-ID", "1")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);

    let eng_clone = Arc::clone(&engine);
    tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(20)).await;
        // 其他账号与补拉模式的实时事件应被过滤，仅 seq 7 放行。
        eng_clone.publish_event(MockEngine::make_message_event(
            5,
            "other",
            "c2",
            DeliveryMode::Realtime,
            "o5",
        ));
        eng_clone.publish_event(MockEngine::make_message_event(
            6,
            "work",
            "c1",
            DeliveryMode::Backfill,
            "w6-backfill",
        ));
        eng_clone.publish_event(MockEngine::make_message_event(
            7,
            "work",
            "c1",
            DeliveryMode::Realtime,
            "w7-live",
        ));
    });

    let frames = read_sse_frames(resp.into_body(), 2).await;
    let seqs: Vec<u64> = frames
        .iter()
        .map(|f| {
            serde_json::from_str::<EventEnvelope>(&f.data)
                .unwrap()
                .seq_id
        })
        .collect();
    assert_eq!(seqs, vec![4, 7]);

    // 2. 纯 from_now=true 跳过已有的 seq 1..7，仅推送 seq 8。
    let resp = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/api/v1/events/stream?from_now=true")
                .header(AUTHORIZATION, auth_header())
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);

    assert_eq!(resp.headers()["x-larkport-cursor"], "7");

    let eng_clone = Arc::clone(&engine);
    tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(20)).await;
        eng_clone.publish_event(MockEngine::make_message_event(
            8,
            "work",
            "c1",
            DeliveryMode::Realtime,
            "w8-only",
        ));
    });

    let frames = read_sse_frames(resp.into_body(), 1).await;
    let env: EventEnvelope = serde_json::from_str(&frames[0].data).unwrap();
    assert_eq!(env.seq_id, 8);

    // 3. 非法 Last-Event-ID 返回结构化 400 INVALID_ARGUMENT。
    let resp = app
        .oneshot(
            Request::builder()
                .uri("/api/v1/events/stream")
                .header(AUTHORIZATION, auth_header())
                .header("Last-Event-ID", "not-a-number")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::BAD_REQUEST);
    let err: ApiErrorResponse = read_json(resp).await;
    assert_eq!(err.error.code, ErrorCode::InvalidArgument);
}

#[tokio::test]
async fn sse_recovers_from_broadcast_lagged_without_gaps() {
    // 使用极小的广播缓冲区容量（2），在突发写入时强制触发 RecvError::Lagged。
    let engine = MockEngine::new(2);
    let app = build_router(
        Arc::clone(&engine) as Arc<dyn LarkPortEngine>,
        TEST_TOKEN.to_owned(),
    );

    let resp = app
        .oneshot(
            Request::builder()
                .uri("/api/v1/events/stream?from_now=true")
                .header(AUTHORIZATION, auth_header())
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);

    // 同步突发写入 8 条事件，使容量为 2 的广播通道溢出。
    for seq in 1..=8 {
        engine.publish_event(MockEngine::make_message_event(
            seq,
            "work",
            "c1",
            DeliveryMode::Realtime,
            &format!("burst-{seq}"),
        ));
    }

    let frames = read_sse_frames(resp.into_body(), 8).await;
    let seqs: Vec<u64> = frames
        .iter()
        .map(|f| {
            serde_json::from_str::<EventEnvelope>(&f.data)
                .unwrap()
                .seq_id
        })
        .collect();
    assert_eq!(seqs, vec![1, 2, 3, 4, 5, 6, 7, 8]);
}

#[tokio::test]
async fn sse_emits_heartbeat_frames_without_overwriting_last_event_id() {
    let engine = MockEngine::new(16);
    engine.store_event(MockEngine::make_message_event(
        10,
        "work",
        "c1",
        DeliveryMode::Realtime,
        "existing",
    ));

    let app = build_router_with_options(
        Arc::clone(&engine) as Arc<dyn LarkPortEngine>,
        TEST_TOKEN.to_owned(),
        ServerOptions {
            heartbeat_interval: Duration::from_millis(40),
            max_upload_bytes: 10 * 1024 * 1024,
        },
    );

    let resp = app
        .oneshot(
            Request::builder()
                .uri("/api/v1/events/stream?from_now=true")
                .header(AUTHORIZATION, auth_header())
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);

    let frames = read_sse_frames(resp.into_body(), 1).await;
    assert_eq!(frames[0].event.as_deref(), Some("heartbeat"));
    assert_eq!(
        frames[0].id, None,
        "心跳帧不得输出 id 字段以免覆盖客户端的 Last-Event-ID"
    );
    let env: EventEnvelope = serde_json::from_str(&frames[0].data).unwrap();
    assert_eq!(env.seq_id, 0);
    match env.data {
        EventData::Heartbeat(hb) => assert_eq!(hb.latest_seq_id, 10),
        other => panic!("期望收到 Heartbeat 事件，实际收到 {other:?}"),
    }
}

#[tokio::test]
async fn sse_multi_batch_catchup_and_non_message_event_types() {
    let engine = MockEngine::new(32);
    // 写入 280 条事件（大于 CATCHUP_BATCH_SIZE=256），包含撤回与状态变更事件。
    for seq in 1..=278 {
        engine.store_event(MockEngine::make_message_event(
            seq,
            "work",
            "c1",
            DeliveryMode::Realtime,
            &format!("msg-{seq}"),
        ));
    }
    engine.store_event(EventEnvelope::message_recalled(
        279,
        "work",
        Region::Feishu,
        MessageRecalledData {
            chat_id: "c1".to_owned(),
            msg_id: "m_1".to_owned(),
            operator_id: Some("u_alice".to_owned()),
            recalled_at: Utc::now(),
        },
    ));
    engine.store_event(EventEnvelope::account_status_changed(
        280,
        "work",
        Region::Feishu,
        AccountStatusChangedData {
            previous_status: AccountStatus::Running,
            status: AccountStatus::AuthRequired,
            reason: Some("cookie expired".to_owned()),
            action_required: true,
        },
    ));

    let app = build_router(
        Arc::clone(&engine) as Arc<dyn LarkPortEngine>,
        TEST_TOKEN.to_owned(),
    );
    let resp = app
        .oneshot(
            Request::builder()
                .uri("/api/v1/events/stream?since_seq=0")
                .header(AUTHORIZATION, auth_header())
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);

    let frames = read_sse_frames(resp.into_body(), 280).await;
    assert_eq!(frames.len(), 280);
    assert_eq!(frames[0].id.as_deref(), Some("1"));
    assert_eq!(frames[278].id.as_deref(), Some("279"));
    assert_eq!(frames[278].event.as_deref(), Some("message.recalled"));
    assert_eq!(frames[279].id.as_deref(), Some("280"));
    assert_eq!(frames[279].event.as_deref(), Some("account.status_changed"));
}

// ---------------------------------------------------------------------------
// 4. 历史事件回放（JSON 与 NDJSON）
// ---------------------------------------------------------------------------

#[tokio::test]
async fn replay_json_and_ndjson_formats() {
    let engine = MockEngine::new(16);
    engine.store_event(MockEngine::make_message_event(
        1,
        "work",
        "c_a",
        DeliveryMode::Realtime,
        "first",
    ));
    engine.store_event(MockEngine::make_message_event(
        2,
        "work",
        "c_b",
        DeliveryMode::Realtime,
        "second",
    ));
    engine.store_event(MockEngine::make_message_event(
        3,
        "work",
        "c_a",
        DeliveryMode::Realtime,
        "third",
    ));

    let app = build_router(
        Arc::clone(&engine) as Arc<dyn LarkPortEngine>,
        TEST_TOKEN.to_owned(),
    );

    // JSON 格式（默认）
    let resp = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/api/v1/events/replay?account=work&chat_id=c_a&limit=10")
                .header(AUTHORIZATION, auth_header())
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let json_resp: EventReplayResponse = read_json(resp).await;
    assert_eq!(json_resp.latest_seq_id, 3);
    assert_eq!(json_resp.events.len(), 2);
    assert_eq!(json_resp.events[0].seq_id, 1);
    assert_eq!(json_resp.events[1].seq_id, 3);

    // NDJSON 格式
    let resp = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/api/v1/events/replay?format=ndjson&since_seq=1")
                .header(AUTHORIZATION, auth_header())
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    assert_eq!(
        resp.headers().get(CONTENT_TYPE).unwrap().to_str().unwrap(),
        "application/x-ndjson"
    );
    let raw_bytes = resp.into_body().collect().await.unwrap().to_bytes();
    let text = String::from_utf8(raw_bytes.to_vec()).unwrap();
    let lines: Vec<&str> = text.lines().collect();
    assert_eq!(lines.len(), 2);
    let e0: EventEnvelope = serde_json::from_str(lines[0]).unwrap();
    let e1: EventEnvelope = serde_json::from_str(lines[1]).unwrap();
    assert_eq!((e0.seq_id, e1.seq_id), (2, 3));

    // 空结果 NDJSON 回放
    let resp = app
        .oneshot(
            Request::builder()
                .uri("/api/v1/events/replay?format=ndjson&since_seq=999")
                .header(AUTHORIZATION, auth_header())
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    assert_eq!(
        resp.headers().get(CONTENT_TYPE).unwrap().to_str().unwrap(),
        "application/x-ndjson"
    );
    let raw_bytes = resp.into_body().collect().await.unwrap().to_bytes();
    assert!(raw_bytes.is_empty());
    assert_eq!(engine.recorded.lock().unwrap().replay_queries.len(), 3);
}

// ---------------------------------------------------------------------------
// 5. 会话、历史消息、单条消息查询、搜索、单聊、出站操作与原始 RPC
// ---------------------------------------------------------------------------

#[tokio::test]
async fn chat_history_search_and_outbound_message_endpoints() {
    let engine = MockEngine::new(16);
    let app = build_router(
        Arc::clone(&engine) as Arc<dyn LarkPortEngine>,
        TEST_TOKEN.to_owned(),
    );

    // GET /api/v1/chats
    let resp = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/api/v1/chats?account=work&query=Eng&limit=10&refresh=true")
                .header(AUTHORIZATION, auth_header())
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let chats: ChatListResponse = read_json(resp).await;
    assert_eq!(chats.chats.len(), 1);
    assert!(engine.recorded.lock().unwrap().chat_queries[0].refresh);

    // GET /api/v1/chats/{chat_id}
    let resp = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/api/v1/chats/c_topic?account=work")
                .header(AUTHORIZATION, auth_header())
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let detail: ChatDetail = read_json(resp).await;
    assert_eq!(detail.summary.chat_id, "c_topic");
    assert!(detail.summary.is_thread_chat);

    // GET /api/v1/chats/{chat_id}/messages
    let resp = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/api/v1/chats/c_100/messages?account=work&limit=15&before_position=80&source=remote")
                .header(AUTHORIZATION, auth_header())
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let hist: HistoryResponse = read_json(resp).await;
    assert_eq!(hist.chat_id, "c_100");
    assert!(hist.has_more);
    assert_eq!(
        engine.recorded.lock().unwrap().history_queries[0].1.source,
        HistorySource::Remote
    );

    // GET /api/v1/messages/{msg_id}（回复锚点查询）
    let resp = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/api/v1/messages/m_lookup_1?account=work")
                .header(AUTHORIZATION, auth_header())
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let looked_up: NormalizedMessage = read_json(resp).await;
    assert_eq!(looked_up.msg_id, "m_lookup_1");
    assert_eq!(looked_up.thread.reply_anchor.as_deref(), Some("m_root_9"));

    // GET /api/v1/search
    let resp = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/api/v1/search?account=work&q=alice&scope=users&limit=5")
                .header(AUTHORIZATION, auth_header())
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let search_res: SearchResponse = read_json(resp).await;
    assert_eq!(search_res.users.len(), 1);
    assert_eq!(
        engine.recorded.lock().unwrap().search_queries[0].scope,
        SearchScope::Users
    );

    // 纯空白搜索关键字返回 400 拒绝
    let resp = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/api/v1/search?q=%20%20")
                .header(AUTHORIZATION, auth_header())
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::BAD_REQUEST);

    // POST /api/v1/chats/p2p
    let resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/api/v1/chats/p2p")
                .header(AUTHORIZATION, auth_header())
                .header(CONTENT_TYPE, "application/json")
                .body(Body::from(
                    serde_json::to_vec(&CreateP2pRequest {
                        account_id: "work".to_owned(),
                        user_id: "u_bob".to_owned(),
                    })
                    .unwrap(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let p2p: CreateP2pResponse = read_json(resp).await;
    assert_eq!(p2p.chat_id, "p2p_work_u_bob");

    // POST /api/v1/messages/send（携带 Idempotency-Key）
    let send_req = SendMessageRequest {
        account_id: "work".to_owned(),
        chat_id: "c_100".to_owned(),
        content: SendContent::Markdown {
            text: "@Alice done".to_owned(),
            title: Some("Status".to_owned()),
            mentions: vec![SendMention {
                user_id: "u_alice".to_owned(),
                name: "Alice".to_owned(),
            }],
        },
        reply: Some(ReplyTarget {
            mode: ReplyMode::Quote,
            target_msg_id: "m_prev".to_owned(),
        }),
    };
    let resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/api/v1/messages/send")
                .header(AUTHORIZATION, auth_header())
                .header(CONTENT_TYPE, "application/json")
                .header("Idempotency-Key", "idem-key-12345")
                .body(Body::from(serde_json::to_vec(&send_req).unwrap()))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let sent: SendMessageResponse = read_json(resp).await;
    assert_eq!(sent.msg_id, "m_sent_777");
    assert_eq!(sent.cid, "idem-key-12345");
    assert_eq!(
        engine.recorded.lock().unwrap().send_requests[0]
            .1
            .as_deref(),
        Some("idem-key-12345")
    );

    // POST /api/v1/messages/{msg_id}/recall
    let resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/api/v1/messages/m_sent_777/recall")
                .header(AUTHORIZATION, auth_header())
                .header(CONTENT_TYPE, "application/json")
                .body(Body::from(
                    serde_json::to_vec(&RecallRequest {
                        account_id: "work".to_owned(),
                    })
                    .unwrap(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    assert!(read_json::<OkResponse>(resp).await.ok);
    assert_eq!(
        engine.recorded.lock().unwrap().recalled,
        vec![("m_sent_777".to_owned(), "work".to_owned())]
    );

    // POST /api/v1/messages/{msg_id}/reactions
    let resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/api/v1/messages/m_sent_777/reactions")
                .header(AUTHORIZATION, auth_header())
                .header(CONTENT_TYPE, "application/json")
                .body(Body::from(
                    serde_json::to_vec(&ReactionRequest {
                        account_id: "work".to_owned(),
                        reaction: "OK".to_owned(),
                    })
                    .unwrap(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    assert!(read_json::<OkResponse>(resp).await.ok);
    assert_eq!(
        engine.recorded.lock().unwrap().added_reactions,
        vec![("m_sent_777".to_owned(), "work".to_owned(), "OK".to_owned())]
    );

    // DELETE /api/v1/messages/{msg_id}/reactions/{reaction}?account_id=work
    let resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::DELETE)
                .uri("/api/v1/messages/m_sent_777/reactions/OK?account_id=work")
                .header(AUTHORIZATION, auth_header())
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    assert!(read_json::<OkResponse>(resp).await.ok);
    assert_eq!(
        engine.recorded.lock().unwrap().removed_reactions,
        vec![("m_sent_777".to_owned(), "work".to_owned(), "OK".to_owned())]
    );

    // POST /api/v1/messages/forward
    let resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/api/v1/messages/forward")
                .header(AUTHORIZATION, auth_header())
                .header(CONTENT_TYPE, "application/json")
                .body(Body::from(
                    serde_json::to_vec(&ForwardRequest {
                        account_id: "work".to_owned(),
                        msg_ids: vec!["m1".to_owned(), "m2".to_owned()],
                        to_chat_id: "c_target".to_owned(),
                        merge: true,
                    })
                    .unwrap(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let fwd: ForwardResponse = read_json(resp).await;
    assert_eq!(fwd.msg_ids, vec!["m_merged_to_c_target".to_owned()]);

    // POST /api/v1/chats/{chat_id}/read
    let resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/api/v1/chats/c_100/read")
                .header(AUTHORIZATION, auth_header())
                .header(CONTENT_TYPE, "application/json")
                .body(Body::from(
                    serde_json::to_vec(&MarkReadRequest {
                        account_id: "work".to_owned(),
                        max_position: Some(819),
                        msg_ids: vec!["m_1".to_owned()],
                    })
                    .unwrap(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    assert!(read_json::<OkResponse>(resp).await.ok);
    assert_eq!(
        engine.recorded.lock().unwrap().marked_read[0]
            .1
            .max_position,
        Some(819)
    );

    // POST /api/v1/raw/rpc
    let resp = app
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/api/v1/raw/rpc")
                .header(AUTHORIZATION, auth_header())
                .header(CONTENT_TYPE, "application/json")
                .body(Body::from(
                    serde_json::to_vec(&RawRpcRequest {
                        account_id: "work".to_owned(),
                        command: "chats.PullChatMembersRequest".to_owned(),
                        payload: serde_json::json!({ "chat_id": "c_100" }),
                    })
                    .unwrap(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let rpc: RawRpcResponse = read_json(resp).await;
    assert_eq!(rpc.command, "chats.PullChatMembersRequest");
    assert_eq!(rpc.payload["echo"]["chat_id"], "c_100");
}

// ---------------------------------------------------------------------------
// 6. 媒体上传（覆盖默认 2 MiB 上限）与下载
// ---------------------------------------------------------------------------

#[tokio::test]
async fn media_upload_and_download_endpoints() {
    let engine = MockEngine::new(16);
    let app = build_router(
        Arc::clone(&engine) as Arc<dyn LarkPortEngine>,
        TEST_TOKEN.to_owned(),
    );

    // 上传 3 MiB 文件，验证已将 Axum 默认的 2 MiB 请求体限制放宽至 200 MiB。
    let boundary = "----LarkPortTestBoundary";
    let large_payload = vec![0xABu8; 3 * 1024 * 1024];
    let body = build_multipart_body(
        boundary,
        &[("account_id", "work"), ("kind", "image")],
        Some(("file", "screenshot.png", "image/png", &large_payload)),
    );

    let resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/api/v1/media/upload")
                .header(AUTHORIZATION, auth_header())
                .header(
                    CONTENT_TYPE,
                    format!("multipart/form-data; boundary={boundary}"),
                )
                .body(Body::from(body))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let uploaded: MediaUploadResponse = read_json(resp).await;
    assert_eq!(uploaded.filename, "screenshot.png");
    assert_eq!(uploaded.mime, "image/png");
    assert_eq!(uploaded.size, (3 * 1024 * 1024) as u64);
    assert_eq!(uploaded.media_key, "key_work_screenshot.png");
    assert_eq!(
        engine.recorded.lock().unwrap().uploads,
        vec![(
            "work".to_owned(),
            MediaUploadKind::Image,
            "screenshot.png".to_owned(),
            "image/png".to_owned(),
            3 * 1024 * 1024
        )]
    );

    // 超出紧凑上限的上传请求返回结构化 413 PAYLOAD_TOO_LARGE JSON。
    let small_limit_app = build_router_with_options(
        Arc::clone(&engine) as Arc<dyn LarkPortEngine>,
        TEST_TOKEN.to_owned(),
        ServerOptions {
            heartbeat_interval: Duration::from_secs(15),
            max_upload_bytes: 512,
        },
    );
    let oversized_body = build_multipart_body(
        boundary,
        &[("account_id", "work"), ("kind", "file")],
        Some(("file", "big.bin", "application/octet-stream", &[1u8; 2048])),
    );
    let resp = small_limit_app
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/api/v1/media/upload")
                .header(AUTHORIZATION, auth_header())
                .header(
                    CONTENT_TYPE,
                    format!("multipart/form-data; boundary={boundary}"),
                )
                .body(Body::from(oversized_body))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::PAYLOAD_TOO_LARGE);
    let err: ApiErrorResponse = read_json(resp).await;
    assert_eq!(err.error.code, ErrorCode::InvalidArgument);

    // 缺少必填字段（'kind'）-> 返回 400 INVALID_ARGUMENT JSON。
    let bad_body = build_multipart_body(
        boundary,
        &[("account_id", "work")],
        Some(("file", "a.txt", "text/plain", b"hello")),
    );
    let resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/api/v1/media/upload")
                .header(AUTHORIZATION, auth_header())
                .header(
                    CONTENT_TYPE,
                    format!("multipart/form-data; boundary={boundary}"),
                )
                .body(Body::from(bad_body))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::BAD_REQUEST);
    let err: ApiErrorResponse = read_json(resp).await;
    assert_eq!(err.error.code, ErrorCode::InvalidArgument);

    // ASCII 文件名下载 -> 返回 Content-Type 与 Content-Disposition。
    let resp = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/api/v1/media/download?account_id=work&chat_id=c1&msg_id=m1&media_key=k1")
                .header(AUTHORIZATION, auth_header())
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    assert_eq!(
        resp.headers().get(CONTENT_TYPE).unwrap().to_str().unwrap(),
        "application/pdf"
    );
    assert_eq!(
        resp.headers()
            .get(CONTENT_DISPOSITION)
            .unwrap()
            .to_str()
            .unwrap(),
        "attachment; filename=\"report.pdf\""
    );
    let downloaded = resp.into_body().collect().await.unwrap().to_bytes();
    assert_eq!(&downloaded[..], b"binary-media-payload");

    // UTF-8 文件名下载 -> 返回 RFC 5987 格式的 filename*=UTF-8''。
    engine.set_download_data(MediaDownloadData {
        bytes: Bytes::from_static(b"png-bytes"),
        filename: Some("日志截图.png".to_owned()),
        mime: "image/png".to_owned(),
        size: 9,
    });
    let resp = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/api/v1/media/download?account_id=work&chat_id=c1&msg_id=m1&media_key=k2")
                .header(AUTHORIZATION, auth_header())
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let cd = resp
        .headers()
        .get(CONTENT_DISPOSITION)
        .unwrap()
        .to_str()
        .unwrap();
    assert!(cd.contains("filename*=UTF-8''"));

    // filename=None 时省略 Content-Disposition 响应头。
    engine.set_download_data(MediaDownloadData {
        bytes: Bytes::from_static(b"raw-bytes"),
        filename: None,
        mime: "application/octet-stream".to_owned(),
        size: 9,
    });
    let resp = app
        .oneshot(
            Request::builder()
                .uri("/api/v1/media/download?account_id=work&chat_id=c1&msg_id=m1&media_key=k3")
                .header(AUTHORIZATION, auth_header())
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    assert!(resp.headers().get(CONTENT_DISPOSITION).is_none());
}

// ---------------------------------------------------------------------------
// 7. 统一结构化错误映射
// ---------------------------------------------------------------------------

#[tokio::test]
async fn unified_error_mapping_covers_all_domain_errors_and_rejections() {
    let engine = MockEngine::new(16);
    let app = build_router(
        Arc::clone(&engine) as Arc<dyn LarkPortEngine>,
        TEST_TOKEN.to_owned(),
    );

    let cases: Vec<(LarkPortError, StatusCode, ErrorCode, bool)> = vec![
        (
            LarkPortError::Unauthorized("denied".to_owned()),
            StatusCode::UNAUTHORIZED,
            ErrorCode::Unauthorized,
            false,
        ),
        (
            LarkPortError::Forbidden("forbidden".to_owned()),
            StatusCode::FORBIDDEN,
            ErrorCode::Forbidden,
            false,
        ),
        (
            LarkPortError::InvalidArgument("bad arg".to_owned()),
            StatusCode::BAD_REQUEST,
            ErrorCode::InvalidArgument,
            false,
        ),
        (
            LarkPortError::NotFound("msg missing".to_owned()),
            StatusCode::NOT_FOUND,
            ErrorCode::NotFound,
            false,
        ),
        (
            LarkPortError::AccountNotFound("ghost".to_owned()),
            StatusCode::NOT_FOUND,
            ErrorCode::AccountNotFound,
            false,
        ),
        (
            LarkPortError::AccountAuthExpired {
                account_id: "work".to_owned(),
                reason: "revoked".to_owned(),
            },
            StatusCode::CONFLICT,
            ErrorCode::AccountAuthExpired,
            false,
        ),
        (
            LarkPortError::Conflict("duplicate".to_owned()),
            StatusCode::CONFLICT,
            ErrorCode::Conflict,
            false,
        ),
        (
            LarkPortError::RateLimited {
                message: "too fast".to_owned(),
                retry_after_ms: Some(2500),
            },
            StatusCode::TOO_MANY_REQUESTS,
            ErrorCode::RateLimited,
            true,
        ),
        (
            LarkPortError::Upstream {
                message: "gateway 502".to_owned(),
                retryable: true,
            },
            StatusCode::BAD_GATEWAY,
            ErrorCode::UpstreamError,
            true,
        ),
        (
            LarkPortError::Internal("db failed".to_owned()),
            StatusCode::INTERNAL_SERVER_ERROR,
            ErrorCode::InternalError,
            false,
        ),
    ];

    for (domain_err, expected_status, expected_code, expected_retryable) in cases {
        let expect_retry_after = matches!(
            domain_err,
            LarkPortError::RateLimited {
                retry_after_ms: Some(_),
                ..
            }
        );
        engine.set_next_error(domain_err);

        let resp = app
            .clone()
            .oneshot(
                Request::builder()
                    .uri("/api/v1/status")
                    .header(AUTHORIZATION, auth_header())
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp.status(), expected_status);
        if expect_retry_after {
            assert_eq!(
                resp.headers().get(RETRY_AFTER).unwrap().to_str().unwrap(),
                "3"
            );
        }
        let body: ApiErrorResponse = read_json(resp).await;
        assert_eq!(body.error.code, expected_code);
        assert_eq!(body.error.retryable, expected_retryable);
    }

    // 非法 JSON -> 返回结构化 400 INVALID_ARGUMENT（而非纯文本）。
    let resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/api/v1/chats/p2p")
                .header(AUTHORIZATION, auth_header())
                .header(CONTENT_TYPE, "application/json")
                .body(Body::from("{not-json"))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::BAD_REQUEST);
    let err: ApiErrorResponse = read_json(resp).await;
    assert_eq!(err.error.code, ErrorCode::InvalidArgument);

    // 未知路由 -> 返回结构化 404 NOT_FOUND。
    let resp = app
        .oneshot(
            Request::builder()
                .uri("/api/v1/does-not-exist")
                .header(AUTHORIZATION, auth_header())
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::NOT_FOUND);
    let err: ApiErrorResponse = read_json(resp).await;
    assert_eq!(err.error.code, ErrorCode::NotFound);
}

// ---------------------------------------------------------------------------
// 8. 真实 TcpListener 与 run_server_with_shutdown 端到端测试
// ---------------------------------------------------------------------------

#[tokio::test]
async fn real_tcp_server_sse_and_graceful_shutdown() {
    let engine = MockEngine::new(16);
    engine.store_event(MockEngine::make_message_event(
        1,
        "work",
        "c1",
        DeliveryMode::Realtime,
        "catchup-over-tcp",
    ));

    // 先预留一个本地临时端口再释放，供 run_server_with_shutdown 绑定使用。
    let probe = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = probe.local_addr().unwrap();
    drop(probe);

    let mut cfg = ServerConfig::default();
    cfg.server.bind = addr.to_string();
    cfg.server.auth_token = Some(TEST_TOKEN.to_owned());
    cfg.server.auth_token_env = "LARKPORT_TEST_UNUSED_TOKEN_ENV".to_owned();

    let (shutdown_tx, shutdown_rx) = oneshot::channel::<()>();
    let server_engine = Arc::clone(&engine) as Arc<dyn LarkPortEngine>;
    let server_task = tokio::spawn(async move {
        run_server_with_shutdown(cfg, server_engine, async move {
            let _ = shutdown_rx.await;
        })
        .await
    });

    // 短暂轮询直至 TCP 监听端口开始接受连接。
    let mut stream = loop {
        match TcpStream::connect(addr).await {
            Ok(s) => break s,
            Err(_) => tokio::time::sleep(Duration::from_millis(15)).await,
        }
    };

    // 1. 通过真实 TCP 验证无需鉴权的 GET /api/v1/health。
    stream
        .write_all(
            format!("GET /api/v1/health HTTP/1.1\r\nHost: {addr}\r\nConnection: close\r\n\r\n")
                .as_bytes(),
        )
        .await
        .unwrap();
    let mut reader = BufReader::new(stream);
    let mut status_line = String::new();
    reader.read_line(&mut status_line).await.unwrap();
    assert!(status_line.contains("200 OK"), "实际状态行: {status_line}");
    drop(reader);

    // 2. 通过真实 TCP 打开实时 SSE 流，读取补齐事件 seq 1 与实时事件 seq 2。
    let mut sse_stream = TcpStream::connect(addr).await.unwrap();
    let req_bytes = format!(
        "GET /api/v1/events/stream?since_seq=0 HTTP/1.1\r\nHost: {addr}\r\nAuthorization: Bearer {TEST_TOKEN}\r\nAccept: text/event-stream\r\n\r\n"
    );
    sse_stream.write_all(req_bytes.as_bytes()).await.unwrap();

    let mut sse_reader = BufReader::new(sse_stream);
    let mut headers_text = String::new();
    loop {
        let mut line = String::new();
        let n = sse_reader.read_line(&mut line).await.unwrap();
        assert!(n > 0);
        if line == "\r\n" {
            break;
        }
        headers_text.push_str(&line);
    }
    let headers_lower = headers_text.to_ascii_lowercase();
    assert!(
        headers_lower.contains("200 ok"),
        "实际响应头: {headers_text}"
    );
    assert!(headers_lower.contains("text/event-stream"));
    assert!(headers_lower.contains("x-accel-buffering: no"));
    assert!(headers_lower.contains("cache-control: no-cache"));

    // 在运行中的服务端上发布实时事件 seq 2。
    let live_engine = Arc::clone(&engine);
    tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(30)).await;
        live_engine.publish_event(MockEngine::make_message_event(
            2,
            "work",
            "c1",
            DeliveryMode::Realtime,
            "live-over-tcp",
        ));
    });

    // 持续读取分块 SSE 行，直至观测到 seq_id 1 和 seq_id 2。
    let mut observed_seqs = Vec::new();
    let read_result = tokio::time::timeout(Duration::from_secs(5), async {
        while observed_seqs.len() < 2 {
            let mut line = String::new();
            let n = sse_reader.read_line(&mut line).await.unwrap();
            assert!(n > 0, "读取 SSE 事件流时意外遇到 EOF");
            let trimmed = line.trim();
            if let Some(json_str) = trimmed.strip_prefix("data:") {
                let env: EventEnvelope = serde_json::from_str(json_str.trim()).unwrap();
                observed_seqs.push(env.seq_id);
            }
        }
    })
    .await;
    assert!(read_result.is_ok(), "等待真实 TCP SSE 实时事件超时");
    assert_eq!(observed_seqs, vec![1, 2]);

    // 断开 SSE 连接并触发优雅停机。
    drop(sse_reader);
    let _ = shutdown_tx.send(());
    let server_res = tokio::time::timeout(Duration::from_secs(5), server_task)
        .await
        .expect("服务端未在规定时间内完成停机")
        .unwrap();
    assert!(server_res.is_ok(), "服务端返回错误: {server_res:?}");
}

#[tokio::test]
async fn run_server_rejects_missing_auth_token() {
    let mut cfg = ServerConfig::default();
    cfg.server.bind = "127.0.0.1:0".to_owned();
    cfg.server.auth_token = None;
    cfg.server.auth_token_env = "LARKPORT_DEFINITELY_UNSET_ENV_VAR_XYZ".to_owned();

    let err = run_server_with_shutdown(cfg, MockEngine::new(4), async {})
        .await
        .unwrap_err();
    assert_eq!(err.code(), ErrorCode::InvalidArgument);
}

#[tokio::test]
async fn contacts_profile_and_alias_endpoints_roundtrip() {
    let engine = MockEngine::new(4);
    let app = build_router(engine, TEST_TOKEN.to_owned());

    let resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::GET)
                .uri("/api/v1/contacts?limit=50")
                .header(AUTHORIZATION, auth_header())
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let body: serde_json::Value = read_json(resp).await;
    assert_eq!(body["contacts"][0]["user_id"], "u_ext_1");
    assert_eq!(body["contacts"][0]["en_name"], "王伟");

    let resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::GET)
                .uri("/api/v1/users/u_ext_1/profile?account=work")
                .header(AUTHORIZATION, auth_header())
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let body: serde_json::Value = read_json(resp).await;
    assert_eq!(body["profile"]["user_id"], "u_ext_1");
    assert_eq!(body["profile"]["contact_token"], "tok_1");

    let resp = app
        .oneshot(
            Request::builder()
                .method(Method::PUT)
                .uri("/api/v1/users/u_ext_1/alias")
                .header(AUTHORIZATION, auth_header())
                .header(CONTENT_TYPE, "application/json")
                .body(Body::from(
                    serde_json::json!({
                        "account_id": "work",
                        "alias": "星辰（王伟）"
                    })
                    .to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let body: serde_json::Value = read_json(resp).await;
    assert_eq!(body["ok"], true);
    assert_eq!(body["user_id"], "u_ext_1");
    assert_eq!(body["alias"], "星辰（王伟）");
}

#[tokio::test]
async fn web_session_cookie_auth_and_ui_routes() {
    let engine = MockEngine::new(8);
    let app = build_router(engine, TEST_TOKEN.to_owned());

    // 未登录查询 Web 会话返回 authenticated = false（不触发 401）。
    let resp = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/api/v1/web/session")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let body: serde_json::Value = read_json(resp).await;
    assert_eq!(body["authenticated"], false);

    // 错误令牌登录返回 401。
    let resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/api/v1/web/session")
                .header(CONTENT_TYPE, "application/json")
                .body(Body::from(r#"{"token":"wrong"}"#))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::UNAUTHORIZED);

    // 正确令牌登录签发 HttpOnly + SameSite=Strict Cookie 且不包含明文令牌。
    let resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/api/v1/web/session")
                .header(CONTENT_TYPE, "application/json")
                .header("x-forwarded-proto", "https")
                .body(Body::from(
                    serde_json::json!({ "token": TEST_TOKEN }).to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let set_cookie = resp
        .headers()
        .get(SET_COOKIE)
        .unwrap()
        .to_str()
        .unwrap()
        .to_owned();
    assert!(set_cookie.contains("HttpOnly"));
    assert!(set_cookie.contains("SameSite=Strict"));
    assert!(set_cookie.contains("Secure"));
    assert!(!set_cookie.contains(TEST_TOKEN));
    let cookie_pair = set_cookie.split(';').next().unwrap().to_owned();
    let body: serde_json::Value = read_json(resp).await;
    assert_eq!(body["authenticated"], true);
    assert!(body["expires_at"].is_string());

    // 携带该 Cookie 可以访问受保护接口与内联媒体预览。
    let resp = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/api/v1/status")
                .header(COOKIE, &cookie_pair)
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);

    let resp = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/api/v1/media/download?account_id=work&chat_id=c1&msg_id=m1&media_key=k1&inline=true")
                .header(COOKIE, &cookie_pair)
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let disp = resp
        .headers()
        .get(CONTENT_DISPOSITION)
        .unwrap()
        .to_str()
        .unwrap();
    assert!(disp.starts_with("inline;"));

    // 即便携带有效 Cookie，若同时携带错误的 Authorization 头也必须拒绝。
    let resp = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/api/v1/status")
                .header(COOKIE, &cookie_pair)
                .header(AUTHORIZATION, "Bearer wrong")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::UNAUTHORIZED);

    // 登出接口返回 Max-Age=0 清除 Cookie。
    let resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::DELETE)
                .uri("/api/v1/web/session")
                .header(COOKIE, &cookie_pair)
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let clear_cookie = resp.headers().get(SET_COOKIE).unwrap().to_str().unwrap();
    assert!(clear_cookie.contains("Max-Age=0"));

    // 非 v1 的 /api/* 路径必须返回结构化 404 JSON，而不是回退到前端 HTML。
    let resp = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/api/v2/unknown")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::NOT_FOUND);
    let err: ApiErrorResponse = read_json(resp).await;
    assert_eq!(err.error.code, ErrorCode::NotFound);

    // 访问根路径返回 HTML（已内嵌时 200，未构建前端时 503 提示页），不要求鉴权。
    let resp = app
        .oneshot(Request::builder().uri("/").body(Body::empty()).unwrap())
        .await
        .unwrap();
    assert!(resp.status() == StatusCode::OK || resp.status() == StatusCode::SERVICE_UNAVAILABLE);
    assert!(
        resp.headers()
            .get(CONTENT_TYPE)
            .unwrap()
            .to_str()
            .unwrap()
            .starts_with("text/html")
    );
}
