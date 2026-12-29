use std::collections::{BTreeMap, HashMap, VecDeque};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use bytes::Bytes;
use chrono::{Duration as ChronoDuration, Utc};
use larkport_types::*;
use tokio::sync::{mpsc, watch};

use crate::{CoreTiming, CredentialStore, LarkPortCore, MediaCache, Store};

fn test_timing() -> CoreTiming {
    CoreTiming {
        initial_backoff: Duration::from_millis(25),
        max_backoff: Duration::from_millis(100),
        backfill_interval: Duration::from_secs(3600),
        qr_poll_interval: Duration::from_millis(15),
        retention_interval: Duration::from_secs(3600),
    }
}

fn test_config(dir: &std::path::Path) -> ServerConfig {
    let mut cfg = ServerConfig::default();
    cfg.server.data_dir = dir.to_path_buf();
    cfg.server.auth_token = Some("lp_test_token".to_owned());
    cfg.server.master_key = Some("11".repeat(32));
    cfg.storage.event_retention_days = 7;
    cfg.storage.media_cache_max_mb = 16;
    cfg.storage.media_cache_ttl_hours = 24;
    cfg.feishu.backfill_interval_sec = 3600;
    cfg
}

fn make_creds(region: Region, user_id: &str, user_name: &str) -> AccountCredentials {
    AccountCredentials {
        region,
        user_id: user_id.to_owned(),
        user_name: Some(user_name.to_owned()),
        session: format!("secret-session-{user_id}"),
        device_id: format!("did-{user_id}"),
        csrf_token: Some(format!("secret-csrf-{user_id}")),
        app_key: Some("app-key".to_owned()),
        tea_app_id: Some("1161".to_owned()),
        cookies: BTreeMap::from([("extra".to_owned(), "val".to_owned())]),
        updated_at: Utc::now(),
    }
}

fn make_msg(
    msg_id: &str,
    chat_id: &str,
    position: Option<i64>,
    sender_id: &str,
    text: &str,
) -> NormalizedMessage {
    NormalizedMessage {
        cid: None,
        updated_at: None,
        msg_id: msg_id.to_owned(),
        position,
        created_at: Utc::now(),
        msg_type: MessageType::Text,
        chat: ChatSummary {
            chat_id: chat_id.to_owned(),
            chat_type: ChatType::Unknown,
            is_thread_chat: false,
            is_self_chat: false,
            name: None,
        },
        sender: SenderSummary {
            user_id: sender_id.to_owned(),
            name: None,
            chatter_type: ChatterType::User,
            is_self: false,
        },
        flags: MessageFlags::default(),
        thread: ThreadInfo::default(),
        content: MessageContent {
            text: text.to_owned(),
            ..Default::default()
        },
    }
}

// ============================================================================
// 模拟 QrLoginDriver
// ============================================================================

struct MockQrDriver {
    poll_script: Mutex<VecDeque<Result<QrLoginPollOutcome>>>,
    cookie_results: Mutex<HashMap<String, AccountCredentials>>,
    session_counter: AtomicUsize,
}

impl MockQrDriver {
    fn new() -> Self {
        Self {
            poll_script: Mutex::new(VecDeque::new()),
            cookie_results: Mutex::new(HashMap::new()),
            session_counter: AtomicUsize::new(0),
        }
    }

    fn push_poll(&self, outcome: Result<QrLoginPollOutcome>) {
        self.poll_script.lock().unwrap().push_back(outcome);
    }

    fn register_cookie(&self, cookie: &str, creds: AccountCredentials) {
        self.cookie_results
            .lock()
            .unwrap()
            .insert(cookie.to_owned(), creds);
    }
}

#[async_trait]
impl QrLoginDriver for MockQrDriver {
    async fn start_qr_login(&self, region: Region) -> Result<QrLoginSessionHandle> {
        let id = self.session_counter.fetch_add(1, Ordering::SeqCst) + 1;
        Ok(QrLoginSessionHandle {
            session_id: format!("qr-sess-{id}"),
            region,
            flow_key: format!("flow-{id}"),
            token: format!("tok-{id}"),
            qr_content: format!(r#"{{"qrlogin":{{"token":"tok-{id}"}}}}"#),
            expires_in: 60,
            created_at: Utc::now(),
        })
    }

    async fn poll_qr_login(&self, _session: &QrLoginSessionHandle) -> Result<QrLoginPollOutcome> {
        let mut script = self.poll_script.lock().unwrap();
        if let Some(next) = script.pop_front() {
            next
        } else {
            Ok(QrLoginPollOutcome::Pending(QrLoginStatus::Waiting))
        }
    }

    async fn import_cookie(&self, region: Region, cookie: &str) -> Result<AccountCredentials> {
        if let Some(mut creds) = self.cookie_results.lock().unwrap().get(cookie).cloned() {
            creds.region = region;
            return Ok(creds);
        }
        Err(LarkPortError::InvalidArgument(format!(
            "无法识别的测试 Cookie '{cookie}'"
        )))
    }
}

// ============================================================================
// 模拟 FeishuAccountClient 与 FeishuClientFactory
// ============================================================================

#[derive(Clone)]
enum ConnectBehavior {
    StayConnected,
    FailAuthExpired(String),
    FailTransientOnceThenStay,
}

#[derive(Debug, Clone)]
struct RecordedSend {
    root_id: Option<String>,
    parent_id: Option<String>,
    is_thread_chat: bool,
}

#[derive(Debug, Clone)]
struct RecordedReadMark {
    _chat_id: String,
    _max_position: Option<i64>,
    _msg_ids: Vec<String>,
}

struct MockClientState {
    connect_behavior: Mutex<ConnectBehavior>,
    connect_attempts: AtomicUsize,
    inbound_tx: Mutex<Option<mpsc::Sender<InboundFeishuEvent>>>,
    recent_chats: Mutex<Vec<ChatDetail>>,
    chats_by_id: Mutex<HashMap<String, ChatDetail>>,
    chatters_by_id: Mutex<HashMap<String, ChatterInfo>>,
    pull_chatters_calls: AtomicUsize,
    pull_chats_calls: AtomicUsize,
    messages_by_chat: Mutex<HashMap<String, Vec<NormalizedMessage>>>,
    messages_by_id: Mutex<HashMap<String, NormalizedMessage>>,
    recorded_sends: Mutex<Vec<RecordedSend>>,
    send_counter: AtomicUsize,
    echo_during_send: Mutex<bool>,
    send_delay: Mutex<Option<Duration>>,
    download_calls: AtomicUsize,
    media_blobs: Mutex<HashMap<String, MediaDownloadData>>,
    recalled: Mutex<Vec<String>>,
    reactions_added: Mutex<Vec<(String, String)>>,
    reactions_removed: Mutex<Vec<(String, String)>>,
    read_marks: Mutex<Vec<RecordedReadMark>>,
}

impl Default for MockClientState {
    fn default() -> Self {
        Self {
            connect_behavior: Mutex::new(ConnectBehavior::StayConnected),
            connect_attempts: AtomicUsize::new(0),
            inbound_tx: Mutex::new(None),
            recent_chats: Mutex::new(Vec::new()),
            chats_by_id: Mutex::new(HashMap::new()),
            chatters_by_id: Mutex::new(HashMap::new()),
            pull_chatters_calls: AtomicUsize::new(0),
            pull_chats_calls: AtomicUsize::new(0),
            messages_by_chat: Mutex::new(HashMap::new()),
            messages_by_id: Mutex::new(HashMap::new()),
            recorded_sends: Mutex::new(Vec::new()),
            send_counter: AtomicUsize::new(0),
            echo_during_send: Mutex::new(false),
            send_delay: Mutex::new(None),
            download_calls: AtomicUsize::new(0),
            media_blobs: Mutex::new(HashMap::new()),
            recalled: Mutex::new(Vec::new()),
            reactions_added: Mutex::new(Vec::new()),
            reactions_removed: Mutex::new(Vec::new()),
            read_marks: Mutex::new(Vec::new()),
        }
    }
}

struct MockFeishuClient {
    account_id: String,
    region: Region,
    user_id: String,
    state: Arc<MockClientState>,
}

impl MockFeishuClient {
    async fn push_inbound(&self, event: InboundFeishuEvent) {
        let tx = self.state.inbound_tx.lock().unwrap().clone();
        if let Some(tx) = tx {
            let _ = tx.send(event).await;
        }
    }
}

#[async_trait]
impl FeishuAccountClient for MockFeishuClient {
    fn account_id(&self) -> &str {
        &self.account_id
    }

    fn region(&self) -> Region {
        self.region
    }

    fn user_id(&self) -> &str {
        &self.user_id
    }

    async fn connect_and_run(
        &self,
        inbound_tx: mpsc::Sender<InboundFeishuEvent>,
        mut shutdown: watch::Receiver<bool>,
    ) -> Result<()> {
        let attempt = self.state.connect_attempts.fetch_add(1, Ordering::SeqCst) + 1;
        *self.state.inbound_tx.lock().unwrap() = Some(inbound_tx.clone());

        let behavior = self.state.connect_behavior.lock().unwrap().clone();
        match behavior {
            ConnectBehavior::FailAuthExpired(reason) => {
                *self.state.inbound_tx.lock().unwrap() = None;
                return Err(LarkPortError::AccountAuthExpired {
                    account_id: self.account_id.clone(),
                    reason,
                });
            }
            ConnectBehavior::FailTransientOnceThenStay if attempt == 1 => {
                *self.state.inbound_tx.lock().unwrap() = None;
                return Err(LarkPortError::Upstream {
                    message: "临时网络重置".to_owned(),
                    retryable: true,
                });
            }
            _ => {}
        }

        let _ = inbound_tx
            .send(InboundFeishuEvent::StatusChanged {
                status: AccountStatus::Running,
                reason: None,
            })
            .await;

        while !*shutdown.borrow() {
            if shutdown.changed().await.is_err() {
                break;
            }
        }
        *self.state.inbound_tx.lock().unwrap() = None;
        Ok(())
    }

    async fn pull_recent_chats(&self, limit: usize) -> Result<Vec<ChatDetail>> {
        let chats = self.state.recent_chats.lock().unwrap();
        Ok(chats.iter().take(limit).cloned().collect())
    }

    async fn pull_chats_by_ids(&self, chat_ids: &[String]) -> Result<Vec<ChatDetail>> {
        self.state.pull_chats_calls.fetch_add(1, Ordering::SeqCst);
        let map = self.state.chats_by_id.lock().unwrap();
        Ok(chat_ids
            .iter()
            .filter_map(|id| map.get(id).cloned())
            .collect())
    }

    async fn pull_chatters_by_ids(&self, chatter_ids: &[String]) -> Result<Vec<ChatterInfo>> {
        self.state
            .pull_chatters_calls
            .fetch_add(1, Ordering::SeqCst);
        let map = self.state.chatters_by_id.lock().unwrap();
        Ok(chatter_ids
            .iter()
            .filter_map(|id| map.get(id).cloned())
            .collect())
    }

    async fn pull_messages_by_positions(
        &self,
        chat_id: &str,
        start_pos: i64,
        end_pos: i64,
    ) -> Result<Vec<NormalizedMessage>> {
        let map = self.state.messages_by_chat.lock().unwrap();
        let Some(list) = map.get(chat_id) else {
            return Ok(Vec::new());
        };
        Ok(list
            .iter()
            .filter(|m| m.position.is_some_and(|p| p >= start_pos && p <= end_pos))
            .cloned()
            .collect())
    }

    async fn pull_messages_by_ids(&self, msg_ids: &[String]) -> Result<Vec<NormalizedMessage>> {
        let map = self.state.messages_by_id.lock().unwrap();
        Ok(msg_ids
            .iter()
            .filter_map(|id| map.get(id).cloned())
            .collect())
    }

    async fn search(
        &self,
        query: &str,
        _scope: SearchScope,
        _limit: usize,
    ) -> Result<SearchResponse> {
        Ok(SearchResponse {
            users: vec![SearchUserHit {
                user_id: "u-search".to_owned(),
                name: format!("Match:{query}"),
                chatter_type: ChatterType::User,
            }],
            chats: vec![],
            messages: vec![],
        })
    }

    async fn create_p2p_chat(&self, user_id: &str) -> Result<ChatDetail> {
        Ok(ChatDetail {
            summary: ChatSummary {
                chat_id: format!("p2p-{user_id}"),
                chat_type: ChatType::P2p,
                is_thread_chat: false,
                is_self_chat: false,
                name: Some(format!("DM {user_id}")),
            },
            last_position: 0,
            updated_at: Utc::now(),
        })
    }

    async fn send_message(
        &self,
        req: &SendMessageRequest,
        cid: &str,
        resolved_root_id: Option<&str>,
        resolved_parent_id: Option<&str>,
        is_thread_chat: bool,
    ) -> Result<SendMessageResponse> {
        let seq = self.state.send_counter.fetch_add(1, Ordering::SeqCst) + 1;
        let msg_id = format!("sent-msg-{seq}");

        self.state
            .recorded_sends
            .lock()
            .unwrap()
            .push(RecordedSend {
                root_id: resolved_root_id.map(str::to_owned),
                parent_id: resolved_parent_id.map(str::to_owned),
                is_thread_chat,
            });

        let should_echo = *self.state.echo_during_send.lock().unwrap();
        let delay = *self.state.send_delay.lock().unwrap();

        if should_echo {
            // 模拟飞书 WebSocket 自回显早于 HTTP 发信响应到达。
            let mut echo = make_msg(
                &msg_id,
                &req.chat_id,
                Some(seq as i64),
                &self.user_id,
                "echo",
            );
            echo.sender.is_self = true;
            self.push_inbound(InboundFeishuEvent::Messages {
                messages: vec![echo],
                mode: DeliveryMode::Realtime,
            })
            .await;
        }

        if let Some(d) = delay {
            tokio::time::sleep(d).await;
        }

        Ok(SendMessageResponse {
            msg_id,
            cid: cid.to_owned(),
            sent_at: Utc::now(),
        })
    }

    async fn recall_message(&self, msg_id: &str) -> Result<()> {
        self.state.recalled.lock().unwrap().push(msg_id.to_owned());
        Ok(())
    }

    async fn add_reaction(&self, msg_id: &str, reaction: &str) -> Result<()> {
        self.state
            .reactions_added
            .lock()
            .unwrap()
            .push((msg_id.to_owned(), reaction.to_owned()));
        Ok(())
    }

    async fn remove_reaction(&self, msg_id: &str, reaction: &str) -> Result<()> {
        self.state
            .reactions_removed
            .lock()
            .unwrap()
            .push((msg_id.to_owned(), reaction.to_owned()));
        Ok(())
    }

    async fn forward_messages(
        &self,
        msg_ids: &[String],
        _to_chat_id: &str,
        merge: bool,
        _cid: &str,
    ) -> Result<ForwardResponse> {
        let out_ids = if merge {
            vec!["fwd-merged-1".to_owned()]
        } else {
            msg_ids.iter().map(|id| format!("fwd-{id}")).collect()
        };
        Ok(ForwardResponse {
            msg_ids: out_ids,
            sent_at: Utc::now(),
        })
    }

    async fn mark_read(
        &self,
        chat_id: &str,
        max_position: Option<i64>,
        msg_ids: &[String],
    ) -> Result<()> {
        self.state
            .read_marks
            .lock()
            .unwrap()
            .push(RecordedReadMark {
                _chat_id: chat_id.to_owned(),
                _max_position: max_position,
                _msg_ids: msg_ids.to_vec(),
            });
        Ok(())
    }

    async fn upload_media(
        &self,
        _kind: MediaUploadKind,
        filename: &str,
        mime: &str,
        data: Bytes,
    ) -> Result<MediaUploadResponse> {
        Ok(MediaUploadResponse {
            media_key: format!("key-{filename}"),
            filename: filename.to_owned(),
            size: data.len() as u64,
            mime: mime.to_owned(),
        })
    }

    async fn download_media(
        &self,
        _chat_id: &str,
        _msg_id: &str,
        media_key: &str,
    ) -> Result<MediaDownloadData> {
        self.state.download_calls.fetch_add(1, Ordering::SeqCst);
        let blobs = self.state.media_blobs.lock().unwrap();
        blobs
            .get(media_key)
            .cloned()
            .ok_or_else(|| LarkPortError::NotFound(format!("未找到媒体 '{media_key}'")))
    }

    async fn pull_contacts(&self, _limit: usize) -> Result<larkport_types::ContactsResponse> {
        Ok(larkport_types::ContactsResponse::default())
    }

    async fn pull_user_profile(&self, user_id: &str) -> Result<larkport_types::UserProfileDetail> {
        Ok(larkport_types::UserProfileDetail {
            user_id: user_id.to_owned(),
            name: Some(format!("用户 {user_id}")),
            en_name: None,
            alias: None,
            department_name: None,
            tenant_id: None,
            tenant_name: None,
            description: None,
            email: None,
            city: None,
            employee_id: None,
            is_friend: true,
            is_resigned: false,
            contact_token: None,
            international_name: std::collections::BTreeMap::new(),
            custom_fields: std::collections::BTreeMap::new(),
        })
    }

    async fn set_user_alias(
        &self,
        _user_id: &str,
        _alias: &str,
        _memo_text: Option<&str>,
        _contact_token: Option<&str>,
    ) -> Result<()> {
        Ok(())
    }

    async fn raw_rpc(&self, command: &str, payload: serde_json::Value) -> Result<RawRpcResponse> {
        Ok(RawRpcResponse {
            command: command.to_owned(),
            status: 0,
            payload: serde_json::json!({ "echo": payload }),
        })
    }
}

struct MockClientFactory {
    states: Mutex<HashMap<String, Arc<MockClientState>>>,
    clients: Mutex<HashMap<String, Arc<MockFeishuClient>>>,
}

impl MockClientFactory {
    fn new() -> Self {
        Self {
            states: Mutex::new(HashMap::new()),
            clients: Mutex::new(HashMap::new()),
        }
    }

    fn state_for(&self, account_id: &str) -> Arc<MockClientState> {
        self.states
            .lock()
            .unwrap()
            .entry(account_id.to_owned())
            .or_insert_with(|| Arc::new(MockClientState::default()))
            .clone()
    }

    fn client_for(&self, account_id: &str) -> Option<Arc<MockFeishuClient>> {
        self.clients.lock().unwrap().get(account_id).cloned()
    }
}

impl FeishuClientFactory for MockClientFactory {
    fn create_client(
        &self,
        account_id: String,
        credentials: AccountCredentials,
    ) -> Result<Arc<dyn FeishuAccountClient>> {
        let state = self.state_for(&account_id);
        let client = Arc::new(MockFeishuClient {
            account_id: account_id.clone(),
            region: credentials.region,
            user_id: credentials.user_id,
            state,
        });
        self.clients
            .lock()
            .unwrap()
            .insert(account_id, Arc::clone(&client));
        Ok(client)
    }
}

async fn wait_for_account_status(
    core: &LarkPortCore,
    account_id: &str,
    expected: AccountStatus,
) -> AccountSummary {
    for _ in 0..100 {
        if let Some(acc) = core.store().get_account(account_id).await.unwrap()
            && acc.status == expected
        {
            return acc;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    let actual = core.store().get_account(account_id).await.unwrap();
    panic!("等待账号 '{account_id}' 进入 {expected:?} 状态超时；当前状态={actual:?}");
}

// ============================================================================
// 单元测试
// ============================================================================

#[test]
fn aead_credential_store_roundtrip_and_tamper_detection() {
    let dir = tempfile::tempdir().unwrap();

    // 1. 自动生成的 master.key 在重新加载存储后保持一致。
    let store1 = CredentialStore::from_data_dir(dir.path(), None).unwrap();
    assert!(store1.master_key_path().exists());

    let creds = make_creds(Region::Feishu, "u-1001", "Alice");
    store1.save("work", &creds).unwrap();

    let enc_path = store1.credentials_path("work").unwrap();
    let raw_bytes = std::fs::read(&enc_path).unwrap();
    assert!(!raw_bytes.windows(14).any(|w| w == b"secret-session"));
    assert_eq!(&raw_bytes[..4], b"LPCR");

    let store2 = CredentialStore::from_data_dir(dir.path(), None).unwrap();
    let loaded = store2.load("work").unwrap().unwrap();
    assert_eq!(loaded, creds);

    let all = store2.load_all().unwrap();
    assert_eq!(all.len(), 1);
    assert_eq!(all[0].0, "work");

    // 2. 使用错误主密钥时应干净地解密失败。
    let wrong_key_store = CredentialStore::from_data_dir(dir.path(), Some([0xAB; 32])).unwrap();
    assert!(wrong_key_store.load("work").is_err());

    // 3. 跨账号复制密文文件时应无法通过 AAD 校验。
    let other_path = store1.credentials_path("other").unwrap();
    std::fs::create_dir_all(other_path.parent().unwrap()).unwrap();
    std::fs::copy(&enc_path, &other_path).unwrap();
    assert!(store1.load("other").is_err());
    store1.delete("other").unwrap();

    // 4. 篡改密文时应无法通过 Poly1305 标签校验。
    let mut tampered = raw_bytes.clone();
    let last = tampered.len() - 1;
    tampered[last] ^= 0xFF;
    std::fs::write(&enc_path, &tampered).unwrap();
    assert!(store1.load("work").is_err());

    // 5. 包含路径穿越字符的 account_id 应被拒绝。
    assert_eq!(
        store1.save("../escape", &creds).unwrap_err().code(),
        ErrorCode::InvalidArgument
    );

    // 6. 覆盖写入与删除操作正常生效。
    store1.save("work", &creds).unwrap();
    assert!(store1.delete("work").unwrap());
    assert!(!store1.delete("work").unwrap());
    assert!(store1.load("work").unwrap().is_none());
}

#[tokio::test]
async fn sqlite_wal_monotonic_seq_replay_and_retention() {
    let dir = tempfile::tempdir().unwrap();
    let (bus, mut rx) = tokio::sync::broadcast::channel(64);
    let store = Store::open(dir.path().join("larkport.db"), bus)
        .await
        .unwrap();

    assert_eq!(store.journal_mode().await.unwrap().to_lowercase(), "wal");
    let tables = store.table_names().await.unwrap();
    assert_eq!(
        tables,
        vec![
            "account_owners",
            "accounts",
            "chats",
            "chatters",
            "events",
            "messages",
            "outbound_fingerprints",
        ]
    );

    // 写入实时与补拉消息，验证 seq_id 单调递增且广播顺序一致。
    let base_time = Utc::now();
    let mut m1 = make_msg("m1", "c1", Some(1), "u1", "hello 1");
    m1.created_at = base_time - ChronoDuration::days(10); // 较早消息（应被 7 天保留策略清理）
    let mut m2 = make_msg("m2", "c1", Some(2), "u2", "backfill 2");
    m2.created_at = base_time - ChronoDuration::hours(2);
    let mut m3 = make_msg("m3", "c2", Some(1), "u3", "hello 3");
    m3.created_at = base_time - ChronoDuration::minutes(5);

    let e1 = store
        .ingest_message_and_emit("work", Region::Feishu, DeliveryMode::Realtime, m1.clone())
        .await
        .unwrap()
        .unwrap();
    // 重复的 (account_id, msg_id) 不得再次发送事件。
    assert!(
        store
            .ingest_message_and_emit("work", Region::Feishu, DeliveryMode::Realtime, m1)
            .await
            .unwrap()
            .is_none()
    );
    let e2 = store
        .ingest_message_and_emit("work", Region::Feishu, DeliveryMode::Backfill, m2)
        .await
        .unwrap()
        .unwrap();
    let e3 = store
        .ingest_message_and_emit("intl", Region::Lark, DeliveryMode::Realtime, m3)
        .await
        .unwrap()
        .unwrap();

    assert_eq!((e1.seq_id, e2.seq_id, e3.seq_id), (1, 2, 3));
    assert_eq!(store.latest_seq_id().await.unwrap(), 3);

    // 广播接收端观察到严格单调递增的 seq_id 顺序。
    assert_eq!(rx.recv().await.unwrap().seq_id, 1);
    assert_eq!(rx.recv().await.unwrap().seq_id, 2);
    assert_eq!(rx.recv().await.unwrap().seq_id, 3);

    // include_backfill = false 时，query_events_after 跳过 seq 2。
    let no_bf = store
        .query_events_after(Some("work"), 0, 10, false)
        .await
        .unwrap();
    assert_eq!(no_bf.len(), 1);
    assert_eq!(no_bf[0].seq_id, 1);

    let with_bf = store
        .query_events_after(Some("work"), 0, 10, true)
        .await
        .unwrap();
    assert_eq!(with_bf.len(), 2);
    assert_eq!(with_bf[1].delivery_mode, DeliveryMode::Backfill);

    // replay_events `--last 2` 按升序返回 seq 2、3。
    let replay_last = store
        .replay_events(EventReplayQuery {
            limit: Some(2),
            ..Default::default()
        })
        .await
        .unwrap();
    assert_eq!(replay_last.latest_seq_id, 3);
    assert_eq!(
        replay_last
            .events
            .iter()
            .map(|e| e.seq_id)
            .collect::<Vec<_>>(),
        vec![2, 3]
    );

    // 按 chat_id 与 since_seq 过滤 replay_events。
    let replay_c1 = store
        .replay_events(EventReplayQuery {
            chat_id: Some("c1".to_owned()),
            since_seq: Some(1),
            ..Default::default()
        })
        .await
        .unwrap();
    assert_eq!(replay_c1.events.len(), 1);
    assert_eq!(replay_c1.events[0].seq_id, 2);

    // 过期清理删除早于 7 天的事件以及超过 24 小时的发信指纹。
    store
        .register_outbound_cid("work", "cid-old")
        .await
        .unwrap();
    let future_now_ms = (base_time + ChronoDuration::hours(25)).timestamp_millis();
    let (pruned_events, pruned_fps) = store.prune_retention(7, future_now_ms).await.unwrap();
    assert_eq!(pruned_events, 1);
    assert_eq!(pruned_fps, 1);
    assert_eq!(store.latest_seq_id().await.unwrap(), 3);
}

#[tokio::test]
async fn qr_login_lifecycle_auto_starts_supervisor_and_restarts_from_disk() {
    let dir = tempfile::tempdir().unwrap();
    let cfg = test_config(dir.path());
    let qr_driver = Arc::new(MockQrDriver::new());
    let factory = Arc::new(MockClientFactory::new());

    qr_driver.push_poll(Ok(QrLoginPollOutcome::Pending(QrLoginStatus::Scanned)));
    qr_driver.push_poll(Ok(QrLoginPollOutcome::Confirmed(Box::new(make_creds(
        Region::Feishu,
        "u-qr-1",
        "Bob",
    )))));

    let media_cache = MediaCache::open(dir.path().join("media_cache"), 16, 24).unwrap();
    let core = LarkPortCore::open_with_options(
        cfg.clone(),
        qr_driver.clone(),
        factory.clone(),
        test_timing(),
        media_cache,
    )
    .await
    .unwrap();

    let start = core
        .start_qr_login(
            "work",
            QrLoginStartRequest {
                region: Region::Feishu,
            },
        )
        .await
        .unwrap();
    assert!(start.qr_content.contains("qrlogin"));

    // 第一次长轮询观察到 Scanned 状态变更。
    let p1 = core
        .poll_qr_login("work", &start.session_id, Some(2))
        .await
        .unwrap();
    assert!(matches!(
        p1.status,
        QrLoginStatus::Scanned | QrLoginStatus::Confirmed
    ));

    // 继续长轮询直至 Confirmed。
    let final_poll = if p1.status == QrLoginStatus::Confirmed {
        p1
    } else {
        core.poll_qr_login("work", &start.session_id, Some(2))
            .await
            .unwrap()
    };
    assert_eq!(final_poll.status, QrLoginStatus::Confirmed);
    let summary = final_poll.account.expect("确认登录后应返回账号摘要");
    assert_eq!(summary.account_id, "work");
    assert_eq!(summary.user_id.as_deref(), Some("u-qr-1"));

    // 加密凭证已落盘，且账号监管任务已自动启动至 Running 状态。
    assert!(core.credential_store().load("work").unwrap().is_some());
    wait_for_account_status(&core, "work", AccountStatus::Running).await;
    core.shutdown().await;

    // 在同一 data_dir 重新打开 LarkPortCore 时应自动加载凭证并启动账号。
    let factory2 = Arc::new(MockClientFactory::new());
    let core2 = LarkPortCore::open_with_options(
        cfg,
        Arc::new(MockQrDriver::new()),
        factory2.clone(),
        test_timing(),
        MediaCache::open(dir.path().join("media_cache"), 16, 24).unwrap(),
    )
    .await
    .unwrap();
    wait_for_account_status(&core2, "work", AccountStatus::Running).await;
    assert_eq!(
        factory2
            .state_for("work")
            .connect_attempts
            .load(Ordering::SeqCst),
        1
    );
    core2.shutdown().await;
}

#[tokio::test]
async fn unique_region_user_lock_rejects_duplicate_alias_but_allows_other_region() {
    let dir = tempfile::tempdir().unwrap();
    let cfg = test_config(dir.path());
    let qr_driver = Arc::new(MockQrDriver::new());
    let factory = Arc::new(MockClientFactory::new());

    qr_driver.register_cookie("cookie-u1", make_creds(Region::Feishu, "u-1", "Alice"));
    qr_driver.register_cookie(
        "cookie-u1-lark",
        make_creds(Region::Lark, "u-1", "Alice Intl"),
    );

    let core = LarkPortCore::open_with_options(
        cfg,
        qr_driver.clone(),
        factory.clone(),
        test_timing(),
        MediaCache::open(dir.path().join("media_cache"), 16, 24).unwrap(),
    )
    .await
    .unwrap();

    core.import_cookie(
        "work",
        CookieImportRequest {
            region: Region::Feishu,
            cookie: "cookie-u1".to_owned(),
        },
    )
    .await
    .unwrap();
    wait_for_account_status(&core, "work", AccountStatus::Running).await;

    // 为同一 (Feishu, u-1) 通过导入 Cookie 绑定重复别名 -> 返回 Conflict。
    let conflict_err = core
        .import_cookie(
            "work-dup",
            CookieImportRequest {
                region: Region::Feishu,
                cookie: "cookie-u1".to_owned(),
            },
        )
        .await
        .unwrap_err();
    assert_eq!(conflict_err.code(), ErrorCode::Conflict);
    assert!(core.credential_store().load("work-dup").unwrap().is_none());

    // 为同一 (Feishu, u-1) 通过扫码登录绑定重复别名 -> 返回 Conflict。
    qr_driver.push_poll(Ok(QrLoginPollOutcome::Confirmed(Box::new(make_creds(
        Region::Feishu,
        "u-1",
        "Alice",
    )))));
    let qr_start = core
        .start_qr_login(
            "work-qr-dup",
            QrLoginStartRequest {
                region: Region::Feishu,
            },
        )
        .await
        .unwrap();
    let qr_conflict = core
        .poll_qr_login("work-qr-dup", &qr_start.session_id, Some(2))
        .await
        .unwrap_err();
    assert_eq!(qr_conflict.code(), ErrorCode::Conflict);
    assert!(
        core.credential_store()
            .load("work-qr-dup")
            .unwrap()
            .is_none()
    );

    // 不同区域（Lark）的同一 user_id 可正常绑定。
    core.import_cookie(
        "intl",
        CookieImportRequest {
            region: Region::Lark,
            cookie: "cookie-u1-lark".to_owned(),
        },
    )
    .await
    .unwrap();
    wait_for_account_status(&core, "intl", AccountStatus::Running).await;

    // 对同一别名 "work" 重新导入 Cookie 允许成功（替换原有监管任务）。
    core.import_cookie(
        "work",
        CookieImportRequest {
            region: Region::Feishu,
            cookie: "cookie-u1".to_owned(),
        },
    )
    .await
    .unwrap();
    wait_for_account_status(&core, "work", AccountStatus::Running).await;

    qr_driver.register_cookie("other", make_creds(Region::Feishu, "u-2", "另一人"));
    let other = CookieImportRequest {
        region: Region::Feishu,
        cookie: "other".into(),
    };
    assert_eq!(
        core.import_cookie("work", other.clone())
            .await
            .unwrap_err()
            .code(),
        ErrorCode::Conflict
    );
    assert_eq!(
        core.credential_store()
            .load("work")
            .unwrap()
            .unwrap()
            .user_id,
        "u-1"
    );
    core.delete_account("work", false).await.unwrap();
    assert_eq!(
        core.import_cookie("work", other.clone())
            .await
            .unwrap_err()
            .code(),
        ErrorCode::Conflict
    );
    core.delete_account("work", true).await.unwrap();
    core.import_cookie("work", other).await.unwrap();
    core.shutdown().await;
}

#[tokio::test]
async fn auth_expired_transitions_to_auth_required_and_stops_retrying() {
    let dir = tempfile::tempdir().unwrap();
    let cfg = test_config(dir.path());
    let qr_driver = Arc::new(MockQrDriver::new());
    let factory = Arc::new(MockClientFactory::new());

    qr_driver.register_cookie("cookie-exp", make_creds(Region::Feishu, "u-exp", "Expired"));
    qr_driver.register_cookie(
        "cookie-flaky",
        make_creds(Region::Feishu, "u-flaky", "Flaky"),
    );

    *factory.state_for("exp").connect_behavior.lock().unwrap() =
        ConnectBehavior::FailAuthExpired("会话已被服务端吊销".to_owned());
    *factory.state_for("flaky").connect_behavior.lock().unwrap() =
        ConnectBehavior::FailTransientOnceThenStay;

    let core = LarkPortCore::open_with_options(
        cfg,
        qr_driver,
        factory.clone(),
        test_timing(),
        MediaCache::open(dir.path().join("media_cache"), 16, 24).unwrap(),
    )
    .await
    .unwrap();

    let mut bus_rx = core.subscribe_events().await.unwrap();

    core.import_cookie(
        "exp",
        CookieImportRequest {
            region: Region::Feishu,
            cookie: "cookie-exp".to_owned(),
        },
    )
    .await
    .unwrap();

    let acc = wait_for_account_status(&core, "exp", AccountStatus::AuthRequired).await;
    assert!(acc.last_error.as_deref().unwrap_or("").contains("吊销"));

    // 验证 account.status_changed 事件携带 action_required = true。
    let mut saw_action_required = false;
    for _ in 0..10 {
        if let Ok(Ok(ev)) = tokio::time::timeout(Duration::from_millis(200), bus_rx.recv()).await
            && let EventData::AccountStatusChanged(data) = &ev.data
            && ev.account_id.as_deref() == Some("exp")
            && data.status == AccountStatus::AuthRequired
        {
            assert!(data.action_required);
            saw_action_required = true;
            break;
        }
    }
    assert!(
        saw_action_required,
        "应收到包含 action_required 的状态变更事件"
    );

    // 等待超过多个退避周期，确认监管任务已停止重试。
    tokio::time::sleep(Duration::from_millis(120)).await;
    assert_eq!(
        factory
            .state_for("exp")
            .connect_attempts
            .load(Ordering::SeqCst),
        1
    );

    // 对处于 AuthRequired 状态的账号发起出站调用应立即返回 AccountAuthExpired。
    let send_err = core
        .send_message(
            SendMessageRequest {
                account_id: "exp".to_owned(),
                chat_id: "c1".to_owned(),
                content: SendContent::Text {
                    text: "hi".to_owned(),
                    mentions: vec![],
                },
                reply: None,
            },
            None,
        )
        .await
        .unwrap_err();
    assert_eq!(send_err.code(), ErrorCode::AccountAuthExpired);

    // 对照组：临时错误会触发重连，并在第 2 次尝试时进入 Running 状态。
    core.import_cookie(
        "flaky",
        CookieImportRequest {
            region: Region::Feishu,
            cookie: "cookie-flaky".to_owned(),
        },
    )
    .await
    .unwrap();
    wait_for_account_status(&core, "flaky", AccountStatus::Running).await;
    assert_eq!(
        factory
            .state_for("flaky")
            .connect_attempts
            .load(Ordering::SeqCst),
        2
    );

    core.shutdown().await;
}

#[tokio::test]
async fn backfill_engine_fills_position_gaps_and_deduplicates_realtime() {
    let dir = tempfile::tempdir().unwrap();
    let cfg = test_config(dir.path());
    let qr_driver = Arc::new(MockQrDriver::new());
    let factory = Arc::new(MockClientFactory::new());

    qr_driver.register_cookie(
        "cookie-bf",
        make_creds(Region::Feishu, "u-bf", "Backfiller"),
    );

    // 配置远端会话消息位置 1..=13。
    let chat = ChatDetail {
        summary: ChatSummary {
            chat_id: "c-gap".to_owned(),
            chat_type: ChatType::Group,
            is_thread_chat: false,
            is_self_chat: false,
            name: Some("Gap Test Group".to_owned()),
        },
        last_position: 13,
        updated_at: Utc::now(),
    };
    let state = factory.state_for("bf");
    state.recent_chats.lock().unwrap().push(chat.clone());
    state
        .chats_by_id
        .lock()
        .unwrap()
        .insert("c-gap".to_owned(), chat.clone());
    state.messages_by_chat.lock().unwrap().insert(
        "c-gap".to_owned(),
        vec![
            make_msg("m11", "c-gap", Some(11), "u-other", "missed 11"),
            {
                let mut rec = make_msg("m11b", "c-gap", Some(11), "u-other", "[消息已撤回]");
                rec.flags.recalled = true;
                rec
            },
            make_msg("m12", "c-gap", Some(12), "u-other", "missed 12"),
            make_msg("m13", "c-gap", Some(13), "u-other", "already 13"),
        ],
    );

    let core = LarkPortCore::open_with_options(
        cfg,
        qr_driver,
        factory.clone(),
        test_timing(),
        MediaCache::open(dir.path().join("media_cache"), 16, 24).unwrap(),
    )
    .await
    .unwrap();

    // 预置本地会话 last_position = 10，并预先写入 m13（模拟实时消息早于补拉到达）。
    core.store()
        .upsert_chat_metadata("bf", &chat)
        .await
        .unwrap();
    core.store()
        .advance_chat_last_position("bf", "c-gap", 10)
        .await
        .unwrap();
    core.store()
        .ingest_message_and_emit(
            "bf",
            Region::Feishu,
            DeliveryMode::Realtime,
            make_msg("m13", "c-gap", Some(13), "u-other", "already 13"),
        )
        .await
        .unwrap();

    // 确认 last_position 保持在 10，不会越过 11..12 的缺口。
    assert_eq!(
        core.get_chat(Some("bf"), "c-gap")
            .await
            .unwrap()
            .last_position,
        10
    );

    // 历史先归档了缺口内的消息，补拉仍需首次投递。
    core.store()
        .sync_messages(
            "bf",
            vec![make_msg("m11", "c-gap", Some(11), "u-other", "missed 11")],
        )
        .await
        .unwrap();

    // 列表已缓存大群元数据，首次补拉仍然从最近十个位置开始。
    let mut fresh = chat.clone();
    fresh.summary.chat_id = "large".into();
    fresh.last_position = 1000;
    core.store()
        .upsert_chat_metadata("bf", &fresh)
        .await
        .unwrap();
    state.recent_chats.lock().unwrap().insert(0, fresh);
    state.messages_by_chat.lock().unwrap().insert(
        "large".into(),
        vec![
            make_msg("old", "large", Some(990), "u-other", "过期"),
            make_msg("new", "large", Some(991), "u-other", "近期"),
        ],
    );
    // 账号连接进入 Running 后立即触发补拉。
    core.import_cookie(
        "bf",
        CookieImportRequest {
            region: Region::Feishu,
            cookie: "cookie-bf".to_owned(),
        },
    )
    .await
    .unwrap();
    wait_for_account_status(&core, "bf", AccountStatus::Running).await;

    // 等待补拉将 chats.last_position 推进到 13。
    for _ in 0..100 {
        if core
            .get_chat(Some("bf"), "c-gap")
            .await
            .unwrap()
            .last_position
            == 13
        {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert_eq!(
        core.get_chat(Some("bf"), "c-gap")
            .await
            .unwrap()
            .last_position,
        13
    );

    assert!(
        core.store()
            .get_message(Some("bf"), "old")
            .await
            .unwrap()
            .is_none()
    );
    assert!(
        core.store()
            .get_message(Some("bf"), "new")
            .await
            .unwrap()
            .is_some()
    );

    // c-gap 的事件顺序应为 m13（实时）+ m11（补拉）+ m12（补拉），且不重复生成 m13。
    let replay = core
        .replay_events(EventReplayQuery {
            account: Some("bf".to_owned()),
            chat_id: Some("c-gap".to_owned()),
            ..Default::default()
        })
        .await
        .unwrap();
    let msg_modes: Vec<(String, DeliveryMode)> = replay
        .events
        .iter()
        .filter_map(|e| match &e.data {
            EventData::MessageReceived(m) => Some((m.msg_id.clone(), e.delivery_mode)),
            _ => None,
        })
        .collect();
    assert_eq!(
        msg_modes,
        vec![
            ("m13".to_owned(), DeliveryMode::Realtime),
            ("m11".to_owned(), DeliveryMode::Backfill),
            ("m12".to_owned(), DeliveryMode::Backfill),
        ]
    );

    core.shutdown().await;
}

#[tokio::test]
async fn inbound_enrichment_antiloop_idempotency_and_smart_reply_anchors() {
    let dir = tempfile::tempdir().unwrap();
    let cfg = test_config(dir.path());
    let qr_driver = Arc::new(MockQrDriver::new());
    let factory = Arc::new(MockClientFactory::new());

    qr_driver.register_cookie("cookie-w", make_creds(Region::Feishu, "u-self", "Me"));

    let state = factory.state_for("work");
    *state.echo_during_send.lock().unwrap() = true;
    *state.send_delay.lock().unwrap() = Some(Duration::from_millis(2100));

    state.chatters_by_id.lock().unwrap().insert(
        "u-bot".to_owned(),
        ChatterInfo {
            chatter_id: "u-bot".to_owned(),
            name: Some("AlertBot".to_owned()),
            chatter_type: ChatterType::Bot,
        },
    );
    state.chats_by_id.lock().unwrap().insert(
        "c-topic".to_owned(),
        ChatDetail {
            summary: ChatSummary {
                chat_id: "c-topic".to_owned(),
                chat_type: ChatType::TopicGroup,
                is_thread_chat: true,
                is_self_chat: false,
                name: Some("Topic Squad".to_owned()),
            },
            last_position: 10,
            updated_at: Utc::now(),
        },
    );
    state.chats_by_id.lock().unwrap().insert(
        "c-norm".to_owned(),
        ChatDetail {
            summary: ChatSummary {
                chat_id: "c-norm".to_owned(),
                chat_type: ChatType::Group,
                is_thread_chat: false,
                is_self_chat: false,
                name: Some("Normal Group".to_owned()),
            },
            last_position: 10,
            updated_at: Utc::now(),
        },
    );

    let core = LarkPortCore::open_with_options(
        cfg,
        qr_driver,
        factory.clone(),
        test_timing(),
        MediaCache::open(dir.path().join("media_cache"), 16, 24).unwrap(),
    )
    .await
    .unwrap();

    core.import_cookie(
        "work",
        CookieImportRequest {
            region: Region::Feishu,
            cookie: "cookie-w".to_owned(),
        },
    )
    .await
    .unwrap();
    wait_for_account_status(&core, "work", AccountStatus::Running).await;

    let client = factory.client_for("work").unwrap();
    let mut bus_rx = core.subscribe_events().await.unwrap();

    // 1. 话题群中机器人发来的入站消息：补全机器人身份、会话元数据与话题锚点。
    let mut topic_root = make_msg("m-root", "c-topic", Some(1), "u-bot", "topic starter");
    topic_root.content.mentions.push(Mention {
        user_id: "u-self".to_owned(),
        name: "Me".to_owned(),
        is_me: false,
    });
    let mut topic_reply = make_msg("m-child", "c-topic", Some(2), "u-bot", "topic followup");
    topic_reply.thread.root_id = Some("m-root".to_owned());
    topic_reply.thread.parent_id = Some("m-root".to_owned());

    client
        .push_inbound(InboundFeishuEvent::Messages {
            messages: vec![topic_root, topic_reply],
            mode: DeliveryMode::Realtime,
        })
        .await;

    let ev1 = tokio::time::timeout(Duration::from_secs(2), bus_rx.recv())
        .await
        .unwrap()
        .unwrap();
    let EventData::MessageReceived(msg1) = &ev1.data else {
        panic!("期望收到 MessageReceived 事件");
    };
    assert_eq!(msg1.sender.chatter_type, ChatterType::Bot);
    assert_eq!(msg1.sender.name.as_deref(), Some("AlertBot"));
    assert_eq!(msg1.chat.name.as_deref(), Some("Topic Squad"));
    assert!(msg1.chat.is_thread_chat);
    assert!(msg1.flags.at_me);
    assert!(msg1.content.mentions[0].is_me);
    assert_eq!(msg1.thread.scope, ThreadScope::Topic);
    assert_eq!(msg1.thread.reply_anchor.as_deref(), Some("m-root"));
    assert!(!msg1.flags.sent_by_larkport);

    let ev2 = tokio::time::timeout(Duration::from_secs(2), bus_rx.recv())
        .await
        .unwrap()
        .unwrap();
    let EventData::MessageReceived(msg2) = &ev2.data else {
        panic!("期望收到 MessageReceived 事件");
    };
    assert_eq!(msg2.thread.reply_anchor.as_deref(), Some("m-root"));

    // 联系人与会话信息在首次查询后已缓存（各自仅触发 1 次上游拉取）。
    assert_eq!(state.pull_chatters_calls.load(Ordering::SeqCst), 1);
    assert_eq!(state.pull_chats_calls.load(Ordering::SeqCst), 1);

    // 2. 携带 Idempotency-Key 发信，且模拟回显早于 HTTP 响应到达（并发竞态测试）。
    let req = SendMessageRequest {
        account_id: "work".to_owned(),
        chat_id: "c-topic".to_owned(),
        content: SendContent::Text {
            text: "reply inside topic".to_owned(),
            mentions: vec![],
        },
        // 即便指定 ReplyMode::Quote，话题群仍强制设置 root_id = m-root。
        reply: Some(ReplyTarget {
            mode: ReplyMode::Quote,
            target_msg_id: "m-child".to_owned(),
        }),
    };
    let resp1 = core
        .send_message(req.clone(), Some("idem-key-1"))
        .await
        .unwrap();
    // 使用相同的 Idempotency-Key 重复调用应直接返回缓存响应，不重复发信。
    let resp2 = core
        .send_message(req.clone(), Some("idem-key-1"))
        .await
        .unwrap();
    assert_eq!(resp1, resp2);
    assert_eq!(state.send_counter.load(Ordering::SeqCst), 1);

    // 检查话题群回复解析出的锚点。
    {
        let sends = state.recorded_sends.lock().unwrap();
        assert_eq!(sends[0].root_id.as_deref(), Some("m-root"));
        assert_eq!(sends[0].parent_id.as_deref(), Some("m-child"));
    }

    // 验证发信途中提前到达的 WebSocket 自回显仍被准确标记为 sent_by_larkport = true。
    let echo_ev = tokio::time::timeout(Duration::from_secs(2), bus_rx.recv())
        .await
        .unwrap()
        .unwrap();
    let EventData::MessageReceived(echo_msg) = &echo_ev.data else {
        panic!("期望收到自回显的 MessageReceived 事件");
    };
    assert_eq!(echo_msg.msg_id, resp1.msg_id);
    assert!(echo_msg.sender.is_self);
    assert!(echo_msg.flags.sent_by_larkport);

    // 3. 对照组：非 LarkPort 发送的本人手工消息保持 sent_by_larkport = false。
    let manual_self = make_msg(
        "m-manual-self",
        "c-norm",
        Some(1),
        "u-self",
        "typed on phone",
    );
    client
        .push_inbound(InboundFeishuEvent::Messages {
            messages: vec![manual_self],
            mode: DeliveryMode::Realtime,
        })
        .await;
    let manual_ev = tokio::time::timeout(Duration::from_secs(2), bus_rx.recv())
        .await
        .unwrap()
        .unwrap();
    let EventData::MessageReceived(manual_msg) = &manual_ev.data else {
        panic!("期望收到手工消息的 MessageReceived 事件");
    };
    assert!(manual_msg.sender.is_self);
    assert!(!manual_msg.flags.sent_by_larkport);

    // 4. 普通群智能回复：Quote 与 Thread 均需携带 root_id + parent_id（飞书网关缺 root_id 会静默丢弃引用），
    //    并准确传递 is_thread_chat=false；另外在话题群无 reply 发起新话题时传递 is_thread_chat=true。
    *state.echo_during_send.lock().unwrap() = false;
    *state.send_delay.lock().unwrap() = None;
    core.send_message(
        SendMessageRequest {
            account_id: "work".to_owned(),
            chat_id: "c-norm".to_owned(),
            content: SendContent::Text {
                text: "quote in normal group".to_owned(),
                mentions: vec![],
            },
            reply: Some(ReplyTarget {
                mode: ReplyMode::Quote,
                target_msg_id: "m-manual-self".to_owned(),
            }),
        },
        None,
    )
    .await
    .unwrap();
    core.send_message(
        SendMessageRequest {
            account_id: "work".to_owned(),
            chat_id: "c-norm".to_owned(),
            content: SendContent::Text {
                text: "thread in normal group".to_owned(),
                mentions: vec![],
            },
            reply: Some(ReplyTarget {
                mode: ReplyMode::Thread,
                target_msg_id: "m-manual-self".to_owned(),
            }),
        },
        None,
    )
    .await
    .unwrap();
    core.send_message(
        SendMessageRequest {
            account_id: "work".to_owned(),
            chat_id: "c-topic".to_owned(),
            content: SendContent::Text {
                text: "top level topic".to_owned(),
                mentions: vec![],
            },
            reply: None,
        },
        None,
    )
    .await
    .unwrap();
    {
        let sends = state.recorded_sends.lock().unwrap();
        assert!(sends[0].is_thread_chat);
        assert_eq!(sends[1].root_id.as_deref(), Some("m-manual-self"));
        assert_eq!(sends[1].parent_id.as_deref(), Some("m-manual-self"));
        assert!(!sends[1].is_thread_chat);
        assert_eq!(sends[2].root_id.as_deref(), Some("m-manual-self"));
        assert_eq!(sends[2].parent_id.as_deref(), Some("m-manual-self"));
        assert!(!sends[2].is_thread_chat);
        assert_eq!(sends[3].root_id, None);
        assert_eq!(sends[3].parent_id, None);
        assert!(sends[3].is_thread_chat);
    }

    // 5. 验证撤回、表情回复、转发、已读回执、搜索、创建单聊、上传媒体、原始 RPC 与历史自动回源。
    core.recall_message(
        "m-child",
        RecallRequest {
            account_id: "work".to_owned(),
        },
    )
    .await
    .unwrap();
    core.add_reaction(
        "m-child",
        ReactionRequest {
            account_id: "work".to_owned(),
            reaction: "OK".to_owned(),
        },
    )
    .await
    .unwrap();
    core.remove_reaction("m-child", "work", "OK").await.unwrap();
    let fwd = core
        .forward_messages(ForwardRequest {
            account_id: "work".to_owned(),
            msg_ids: vec!["m-child".to_owned(), "m-manual-self".to_owned()],
            to_chat_id: "c-norm".to_owned(),
            merge: false,
        })
        .await
        .unwrap();
    assert_eq!(fwd.msg_ids, ["fwd-m-child", "fwd-m-manual-self"]);
    for id in fwd.msg_ids {
        assert!(
            core.store()
                .has_outbound_fingerprint("work", &id)
                .await
                .unwrap()
        );
    }
    core.mark_read(
        "c-norm",
        MarkReadRequest {
            account_id: "work".to_owned(),
            max_position: Some(5),
            msg_ids: vec!["m-manual-self".to_owned()],
        },
    )
    .await
    .unwrap();
    let search_res = core
        .search(SearchQuery {
            account: Some("work".to_owned()),
            q: "Alice".to_owned(),
            scope: SearchScope::All,
            limit: Some(10),
        })
        .await
        .unwrap();
    assert_eq!(search_res.users.len(), 1);

    let p2p = core
        .create_p2p(CreateP2pRequest {
            account_id: "work".to_owned(),
            user_id: "u-99".to_owned(),
        })
        .await
        .unwrap();
    assert_eq!(p2p.chat_id, "p2p-u-99");

    let uploaded = core
        .upload_media(
            "work",
            MediaUploadKind::File,
            "notes.txt",
            "text/plain",
            Bytes::from_static(b"hello"),
        )
        .await
        .unwrap();
    assert_eq!(uploaded.media_key, "key-notes.txt");

    let rpc = core
        .raw_rpc(RawRpcRequest {
            account_id: "work".to_owned(),
            command: "chats.PullChatMembersRequest".to_owned(),
            payload: serde_json::json!({ "chat_id": "c-norm" }),
        })
        .await
        .unwrap();
    assert_eq!(rpc.status, 0);

    // 在线历史在缓存满页时也会同步编辑后的消息。
    state.messages_by_chat.lock().unwrap().insert(
        "c-norm".to_owned(),
        vec![
            make_msg("hist-8", "c-norm", Some(8), "u-bot", "h8"),
            make_msg("hist-9", "c-norm", Some(9), "u-bot", "h9"),
            make_msg("hist-10", "c-norm", Some(10), "u-bot", "h10"),
        ],
    );
    let hist = core
        .get_chat_messages(
            "c-norm",
            HistoryQuery {
                account: Some("work".to_owned()),
                limit: Some(5),
                before_position: None,
                source: HistorySource::Auto,
            },
        )
        .await
        .unwrap();
    assert!(hist.messages.iter().any(|m| m.msg_id == "hist-10"));
    assert_eq!(
        core.get_message(Some("work"), "hist-9")
            .await
            .unwrap()
            .content
            .text,
        "h9"
    );

    state
        .messages_by_chat
        .lock()
        .unwrap()
        .get_mut("c-norm")
        .unwrap()[2]
        .content
        .text = "更新后".into();
    let fresh = core
        .get_chat_messages(
            "c-norm",
            HistoryQuery {
                account: Some("work".into()),
                limit: Some(1),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(fresh.messages[0].content.text, "更新后");
    assert_eq!(
        core.store()
            .get_message(Some("work"), "hist-10")
            .await
            .unwrap()
            .unwrap()
            .1
            .content
            .text,
        "更新后"
    );

    state.chats_by_id.lock().unwrap().remove("c-norm");
    let query = HistoryQuery {
        account: Some("work".into()),
        source: HistorySource::Remote,
        ..Default::default()
    };
    assert_eq!(
        core.get_chat_messages("c-norm", query.clone())
            .await
            .unwrap_err()
            .code(),
        ErrorCode::NotFound
    );
    let fallback = core
        .get_chat_messages(
            "c-norm",
            HistoryQuery {
                source: HistorySource::Auto,
                ..query
            },
        )
        .await
        .unwrap();
    assert!(fallback.messages.iter().any(|m| m.content.text == "更新后"));

    core.shutdown().await;
}

#[tokio::test]
async fn media_cache_lru_and_ttl_eviction_plus_engine_integration() {
    let dir = tempfile::tempdir().unwrap();
    let cache_dir = dir.path().join("media_cache");

    // 1. 使用 10 字节容量上限与 1000ms TTL 进行确定性 LRU + TTL 淘汰测试。
    let cache = MediaCache::open_with_limits(&cache_dir, 10, Duration::from_millis(1000)).unwrap();

    let q_a = MediaDownloadQuery {
        account_id: "work".to_owned(),
        chat_id: "c1".to_owned(),
        msg_id: "m1".to_owned(),
        media_key: "k-a".to_owned(),
    };
    let q_b = MediaDownloadQuery {
        media_key: "k-b".to_owned(),
        ..q_a.clone()
    };
    let q_c = MediaDownloadQuery {
        media_key: "k-c".to_owned(),
        ..q_a.clone()
    };

    let blob = |s: &'static [u8]| MediaDownloadData {
        bytes: Bytes::from_static(s),
        filename: Some("f.bin".to_owned()),
        mime: "application/octet-stream".to_owned(),
        size: s.len() as u64,
    };

    cache.put_at(&q_a, blob(b"12345"), 100).await.unwrap();
    cache.put_at(&q_b, blob(b"67890"), 110).await.unwrap();
    assert_eq!(cache.stats().await.unwrap(), (2, 10));

    // 访问 A，使 B 成为最近最少使用的条目。
    assert!(cache.get_at(&q_a, 120).await.unwrap().is_some());

    // 写入 C（5 字节）：必须淘汰 LRU 条目 B，保留 A 和 C。
    cache.put_at(&q_c, blob(b"abcde"), 130).await.unwrap();
    assert!(cache.get_at(&q_b, 140).await.unwrap().is_none());
    assert!(cache.get_at(&q_a, 140).await.unwrap().is_some());
    assert!(cache.get_at(&q_c, 140).await.unwrap().is_some());

    // 推进时间超过 TTL（100 + 1000 = 1100）：A 过期，创建于 130 的 C 仍有效。
    assert!(cache.get_at(&q_a, 1105).await.unwrap().is_none());
    assert!(cache.get_at(&q_c, 1105).await.unwrap().is_some());
    assert!(cache.get_at(&q_c, 1200).await.unwrap().is_none());

    // 2. 通过 LarkPortCore 进行端到端 download_media 缓存集成测试。
    let cfg = test_config(dir.path());
    let qr_driver = Arc::new(MockQrDriver::new());
    let factory = Arc::new(MockClientFactory::new());
    qr_driver.register_cookie("c-m", make_creds(Region::Feishu, "u-m", "MediaUser"));
    factory
        .state_for("work")
        .media_blobs
        .lock()
        .unwrap()
        .insert(
            "img-key-1".to_owned(),
            MediaDownloadData {
                bytes: Bytes::from_static(b"png-bytes"),
                filename: Some("shot.png".to_owned()),
                mime: "image/png".to_owned(),
                size: 9,
            },
        );

    let core = LarkPortCore::open_with_options(
        cfg,
        qr_driver,
        factory.clone(),
        test_timing(),
        MediaCache::open(dir.path().join("engine_media_cache"), 16, 24).unwrap(),
    )
    .await
    .unwrap();
    core.import_cookie(
        "work",
        CookieImportRequest {
            region: Region::Feishu,
            cookie: "c-m".to_owned(),
        },
    )
    .await
    .unwrap();
    wait_for_account_status(&core, "work", AccountStatus::Running).await;

    let dl_q = MediaDownloadQuery {
        account_id: "work".to_owned(),
        chat_id: "c1".to_owned(),
        msg_id: "m1".to_owned(),
        media_key: "img-key-1".to_owned(),
    };
    let d1 = core.download_media(dl_q.clone()).await.unwrap();
    let d2 = core.download_media(dl_q).await.unwrap();
    assert_eq!(d1.bytes, Bytes::from_static(b"png-bytes"));
    assert_eq!(d2.bytes, Bytes::from_static(b"png-bytes"));
    // 上游客户端仅被调用一次，第二次请求直接命中磁盘缓存。
    assert_eq!(
        factory
            .state_for("work")
            .download_calls
            .load(Ordering::SeqCst),
        1
    );

    core.shutdown().await;
}

#[tokio::test]
async fn delete_account_with_purge_data_cleans_only_target_account() {
    let dir = tempfile::tempdir().unwrap();
    let cfg = test_config(dir.path());
    let qr_driver = Arc::new(MockQrDriver::new());
    let factory = Arc::new(MockClientFactory::new());

    qr_driver.register_cookie("c-a", make_creds(Region::Feishu, "u-a", "AccA"));
    qr_driver.register_cookie("c-b", make_creds(Region::Feishu, "u-b", "AccB"));

    let core = LarkPortCore::open_with_options(
        cfg,
        qr_driver,
        factory.clone(),
        test_timing(),
        MediaCache::open(dir.path().join("media_cache"), 16, 24).unwrap(),
    )
    .await
    .unwrap();

    core.import_cookie(
        "acc-a",
        CookieImportRequest {
            region: Region::Feishu,
            cookie: "c-a".to_owned(),
        },
    )
    .await
    .unwrap();
    core.import_cookie(
        "acc-b",
        CookieImportRequest {
            region: Region::Feishu,
            cookie: "c-b".to_owned(),
        },
    )
    .await
    .unwrap();
    wait_for_account_status(&core, "acc-a", AccountStatus::Running).await;
    wait_for_account_status(&core, "acc-b", AccountStatus::Running).await;

    core.store()
        .ingest_message_and_emit(
            "acc-a",
            Region::Feishu,
            DeliveryMode::Realtime,
            make_msg("ma-1", "ca-1", Some(1), "u-x", "msg A"),
        )
        .await
        .unwrap();
    core.store()
        .ingest_message_and_emit(
            "acc-b",
            Region::Feishu,
            DeliveryMode::Realtime,
            make_msg("mb-1", "cb-1", Some(1), "u-y", "msg B"),
        )
        .await
        .unwrap();
    core.store()
        .register_outbound_msg_id("acc-a", "cid-a", "ma-1")
        .await
        .unwrap();

    // 以 purge_data = true 删除 acc-a。
    core.delete_account("acc-a", true).await.unwrap();

    assert!(core.credential_store().load("acc-a").unwrap().is_none());
    assert!(core.store().get_account("acc-a").await.unwrap().is_none());
    assert!(
        core.store()
            .get_message(Some("acc-a"), "ma-1")
            .await
            .unwrap()
            .is_none()
    );
    assert!(
        core.store()
            .query_events_after(Some("acc-a"), 0, 100, true)
            .await
            .unwrap()
            .is_empty()
    );
    assert!(
        !core
            .store()
            .has_outbound_fingerprint("acc-a", "ma-1")
            .await
            .unwrap()
    );
    assert!(
        core.list_chats(ChatListQuery {
            account: Some("acc-a".to_owned()),
            ..Default::default()
        })
        .await
        .unwrap()
        .chats
        .is_empty()
    );

    // acc-b 的全部数据保持完好。
    assert!(core.credential_store().load("acc-b").unwrap().is_some());
    assert!(core.get_message(Some("acc-b"), "mb-1").await.is_ok());
    assert_eq!(core.list_accounts().await.unwrap().len(), 1);

    // 再次删除 acc-a 应返回 AccountNotFound。
    assert_eq!(
        core.delete_account("acc-a", true).await.unwrap_err().code(),
        ErrorCode::AccountNotFound
    );

    // acc-a 释放 (Feishu, u-a) 唯一性锁后，新别名可重新以 u-a 身份连接。
    core.import_cookie(
        "acc-a-reborn",
        CookieImportRequest {
            region: Region::Feishu,
            cookie: "c-a".to_owned(),
        },
    )
    .await
    .unwrap();
    wait_for_account_status(&core, "acc-a-reborn", AccountStatus::Running).await;

    core.shutdown().await;
}

#[tokio::test]
async fn public_open_reconnect_recall_and_delete_without_purge() {
    let dir = tempfile::tempdir().unwrap();
    let cfg = test_config(dir.path());
    let qr_driver = Arc::new(MockQrDriver::new());
    let factory = Arc::new(MockClientFactory::new());

    qr_driver.register_cookie("c-pub", make_creds(Region::Feishu, "u-pub", "PublicUser"));
    let state = factory.state_for("main");
    state.recent_chats.lock().unwrap().push(ChatDetail {
        summary: ChatSummary {
            chat_id: "c-rd".to_owned(),
            chat_type: ChatType::Group,
            is_thread_chat: false,
            is_self_chat: false,
            name: Some("订单研发群".to_owned()),
        },
        last_position: 0,
        updated_at: Utc::now(),
    });

    // 验证对外公开的 LarkPortCore::open(...) 签名。
    let core = LarkPortCore::open(cfg, qr_driver, factory.clone())
        .await
        .unwrap();

    core.import_cookie(
        "main",
        CookieImportRequest {
            region: Region::Feishu,
            cookie: "c-pub".to_owned(),
        },
    )
    .await
    .unwrap();
    wait_for_account_status(&core, "main", AccountStatus::Running).await;

    // 验证带 refresh=true 与关键字过滤的 list_chats。
    let chats = core
        .list_chats(ChatListQuery {
            account: Some("main".to_owned()),
            query: Some("研发".to_owned()),
            limit: Some(10),
            refresh: true,
        })
        .await
        .unwrap();
    assert_eq!(chats.chats.len(), 1);
    assert_eq!(chats.chats[0].summary.chat_id, "c-rd");

    // 通过 WebSocket 入站流水线发送 message.recalled 事件。
    let mut bus_rx = core.subscribe_events().await.unwrap();
    let client = factory.client_for("main").unwrap();
    client
        .push_inbound(InboundFeishuEvent::MessageRecalled {
            chat_id: "c-rd".to_owned(),
            msg_id: "m-gone".to_owned(),
            operator_id: Some("u-op".to_owned()),
            recalled_at: Utc::now(),
        })
        .await;
    let recalled_ev = tokio::time::timeout(Duration::from_secs(2), bus_rx.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(recalled_ev.event_type(), EventType::MessageRecalled);
    assert_eq!(recalled_ev.msg_id(), Some("m-gone"));

    // reconnect_account 重启监管任务并递增 connect_attempts。
    let before_attempts = state.connect_attempts.load(Ordering::SeqCst);
    core.reconnect_account("main").await.unwrap();
    wait_for_account_status(&core, "main", AccountStatus::Running).await;
    assert!(state.connect_attempts.load(Ordering::SeqCst) > before_attempts);

    // status 接口返回版本、latest_seq_id 与活跃账号列表。
    let status = core.status().await.unwrap();
    assert_eq!(status.version, VERSION);
    assert!(status.latest_seq_id >= recalled_ev.seq_id);
    assert_eq!(status.accounts.len(), 1);

    // delete_account(purge_data=false) 仅删除凭证与账号记录，保留历史事件。
    core.delete_account("main", false).await.unwrap();
    assert!(core.credential_store().load("main").unwrap().is_none());
    assert!(core.list_accounts().await.unwrap().is_empty());
    let kept_events = core
        .query_events_after(Some("main"), 0, 100, true)
        .await
        .unwrap();
    assert!(!kept_events.is_empty());

    core.shutdown().await;
}

#[tokio::test]
async fn concurrent_idempotency_key_coalesces_inflight_send() {
    let dir = tempfile::tempdir().unwrap();
    let cfg = test_config(dir.path());
    let qr_driver = Arc::new(MockQrDriver::new());
    let factory = Arc::new(MockClientFactory::new());

    qr_driver.register_cookie("c-idem", make_creds(Region::Feishu, "u-idem", "IdemUser"));
    *factory.state_for("work").send_delay.lock().unwrap() = Some(Duration::from_millis(60));

    let core = LarkPortCore::open_with_options(
        cfg,
        qr_driver,
        factory.clone(),
        test_timing(),
        MediaCache::open(dir.path().join("media_cache"), 16, 24).unwrap(),
    )
    .await
    .unwrap();
    core.import_cookie(
        "work",
        CookieImportRequest {
            region: Region::Feishu,
            cookie: "c-idem".to_owned(),
        },
    )
    .await
    .unwrap();
    wait_for_account_status(&core, "work", AccountStatus::Running).await;

    let req = SendMessageRequest {
        account_id: "work".to_owned(),
        chat_id: "c-1".to_owned(),
        content: SendContent::Text {
            text: "only once".to_owned(),
            mentions: vec![],
        },
        reply: None,
    };

    let c1 = Arc::clone(&core);
    let c2 = Arc::clone(&core);
    let r1 = req.clone();
    let r2 = req;

    let (res1, res2) = tokio::join!(
        c1.send_message(r1, Some("concurrent-key")),
        c2.send_message(r2, Some("concurrent-key")),
    );
    let resp1 = res1.unwrap();
    let resp2 = res2.unwrap();
    assert_eq!(resp1, resp2);
    assert_eq!(
        factory
            .state_for("work")
            .send_counter
            .load(Ordering::SeqCst),
        1
    );

    core.shutdown().await;
}

#[tokio::test]
async fn realtime_ingest_still_emits_after_sync_messages_race() {
    let dir = tempfile::tempdir().unwrap();
    let (bus_tx, mut bus_rx) = tokio::sync::broadcast::channel(16);
    let store = Store::open(dir.path().join("race.db"), bus_tx)
        .await
        .unwrap();

    // 先建立会话水位 last_position = 10
    let chat = ChatDetail {
        summary: ChatSummary {
            chat_id: "c-race".to_owned(),
            chat_type: ChatType::Group,
            is_thread_chat: false,
            is_self_chat: false,
            name: Some("RaceChat".to_owned()),
        },
        last_position: 10,
        updated_at: Utc::now(),
    };
    store.upsert_chat_metadata("work", &chat).await.unwrap();
    store
        .advance_chat_last_position("work", "c-race", 10)
        .await
        .unwrap();

    // 模拟 get_message / history 在 WS 实时帧之前抢先将 pos=11 归档至 messages 表
    let msg = make_msg("m-race-11", "c-race", Some(11), "u-other", "hello race");
    assert_eq!(
        store
            .sync_messages("work", vec![msg.clone()])
            .await
            .unwrap(),
        vec![msg.clone()]
    );

    // 紧接着实时 WS 帧抵达：必须正常发出 message.received 并推进 last_position 到 11
    let emitted = store
        .ingest_message_and_emit("work", Region::Feishu, DeliveryMode::Realtime, msg.clone())
        .await
        .unwrap();
    let env = emitted.expect("实时 WS 推送不应被 sync_messages 竞态吞掉");
    assert_eq!(env.event_type(), EventType::MessageReceived);
    assert_eq!(env.msg_id(), Some("m-race-11"));
    let live = bus_rx.recv().await.unwrap();
    assert_eq!(live.seq_id, env.seq_id);

    let (_, updated_chat) = store
        .get_chat(Some("work"), "c-race")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(updated_chat.last_position, 11);

    // 再次重复推送同一条实时消息：必须严格去重，不得重复发事件
    let dup = store
        .ingest_message_and_emit("work", Region::Feishu, DeliveryMode::Realtime, msg)
        .await
        .unwrap();
    assert!(dup.is_none(), "已发过事件的实时消息再次抵达必须去重");
}

#[tokio::test]
async fn message_snapshot_preserves_edits_recall_and_outbound_origin() {
    let dir = tempfile::tempdir().unwrap();
    let (bus, _) = tokio::sync::broadcast::channel(8);
    let store = Store::open(dir.path().join("state.db"), bus).await.unwrap();
    let mut original = make_msg("m", "c", Some(1), "u", "旧内容");
    original.flags.at_me = true;
    original.updated_at = Some(original.created_at);
    store
        .ingest_message_and_emit(
            "work",
            Region::Feishu,
            DeliveryMode::Realtime,
            original.clone(),
        )
        .await
        .unwrap();
    store
        .register_outbound_msg_id("work", "cid", "m")
        .await
        .unwrap();
    let events = store
        .query_events_after(Some("work"), 0, 10, true)
        .await
        .unwrap();
    assert!(matches!(&events[0].data,EventData::MessageReceived(m) if m.flags.sent_by_larkport));
    store
        .prune_retention(
            7,
            (Utc::now() + ChronoDuration::hours(25)).timestamp_millis(),
        )
        .await
        .unwrap();
    assert!(!store.has_outbound_fingerprint("work", "m").await.unwrap());

    let mut edited = original.clone();
    edited.updated_at = Some(original.created_at + ChronoDuration::seconds(1));
    edited.flags.at_me = false;
    edited.content.text = "新内容".into();
    assert!(
        store
            .ingest_message_and_emit(
                "work",
                Region::Feishu,
                DeliveryMode::Realtime,
                edited.clone()
            )
            .await
            .unwrap()
            .is_none()
    );
    let current = store
        .sync_messages("work", vec![original.clone()])
        .await
        .unwrap()
        .remove(0);
    assert_eq!(current.content.text, "新内容");
    assert!(!current.flags.at_me);
    assert!(current.flags.sent_by_larkport);
    assert_eq!(store.latest_seq_id().await.unwrap(), 1);

    store
        .emit_message_recalled(
            "work",
            Region::Feishu,
            MessageRecalledData {
                chat_id: "c".into(),
                msg_id: "m".into(),
                operator_id: None,
                recalled_at: Utc::now(),
            },
        )
        .await
        .unwrap();
    let local = store
        .get_message(Some("work"), "m")
        .await
        .unwrap()
        .unwrap()
        .1;
    assert!(local.flags.recalled);
    assert_eq!(local.content, MessageContent::recalled());
    assert_eq!(
        store.sync_messages("work", vec![edited]).await.unwrap()[0],
        local
    );
    assert_eq!(store.latest_seq_id().await.unwrap(), 2);
    let other = store
        .sync_messages("other", vec![original.clone()])
        .await
        .unwrap();
    assert_eq!(other, vec![original]);
}

#[tokio::test]
async fn cid_matches_before_ack_and_publication_survives_retention() {
    let dir = tempfile::tempdir().unwrap();
    let (bus, _) = tokio::sync::broadcast::channel(8);
    let store = Store::open(dir.path().join("cid.db"), bus).await.unwrap();
    store.register_outbound_cid("work", "pre").await.unwrap();
    let mut echo = make_msg("out", "c", Some(1), "me", "回声");
    echo.cid = Some("pre".into());
    echo.sender.is_self = true;
    let ev = store
        .ingest_message_and_emit("work", Region::Feishu, DeliveryMode::Realtime, echo.clone())
        .await
        .unwrap()
        .unwrap();
    assert!(matches!(&ev.data,EventData::MessageReceived(m) if m.flags.sent_by_larkport));
    let (events, _) = store
        .prune_retention(1, (Utc::now() + ChronoDuration::days(2)).timestamp_millis())
        .await
        .unwrap();
    assert_eq!(events, 1);
    assert!(
        store
            .ingest_message_and_emit("work", Region::Feishu, DeliveryMode::Backfill, echo)
            .await
            .unwrap()
            .is_none()
    );
}

#[tokio::test]
async fn legacy_archive_upgrade_preserves_owner_and_delivery() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("upgrade.db");
    let (bus, _) = tokio::sync::broadcast::channel(8);
    let sent = make_msg("sent", "c", Some(2), "u", "已投递");
    let pending = make_msg("pending", "c", Some(3), "u", "仅归档");
    {
        let store = Store::open(path.clone(), bus.clone()).await.unwrap();
        store
            .ingest_message_and_emit("work", Region::Feishu, DeliveryMode::Realtime, sent.clone())
            .await
            .unwrap();
        store
            .sync_messages("work", vec![pending.clone()])
            .await
            .unwrap();
        let conn = rusqlite::Connection::open(&path).unwrap();
        conn.execute_batch("DROP TABLE account_owners;
            ALTER TABLE messages DROP COLUMN published;
            INSERT INTO accounts(account_id,region,user_id,status,updated_at) VALUES ('work','feishu','u','running',0);
            PRAGMA user_version=0;").unwrap();
    }
    let store = Store::open(path, bus).await.unwrap();
    store
        .bind_identity("work", Region::Feishu, "u")
        .await
        .unwrap();
    assert_eq!(
        store
            .bind_identity("work", Region::Lark, "u")
            .await
            .unwrap_err()
            .code(),
        ErrorCode::Conflict
    );
    for (msg, expected) in [(sent, false), (pending, true)] {
        let event = store
            .ingest_message_and_emit("work", Region::Feishu, DeliveryMode::Backfill, msg)
            .await
            .unwrap();
        assert_eq!(event.is_some(), expected);
    }
}
