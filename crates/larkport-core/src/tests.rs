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
// Mock QrLoginDriver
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
            "unrecognized mock cookie '{cookie}'"
        )))
    }
}

// ============================================================================
// Mock FeishuAccountClient & FeishuClientFactory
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
                    message: "transient network reset".to_owned(),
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
            .filter(|m| {
                m.position
                    .is_some_and(|p| p >= start_pos && p <= end_pos)
            })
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
    ) -> Result<SendMessageResponse> {
        let seq = self.state.send_counter.fetch_add(1, Ordering::SeqCst) + 1;
        let msg_id = format!("sent-msg-{seq}");

        self.state.recorded_sends.lock().unwrap().push(RecordedSend {
            root_id: resolved_root_id.map(str::to_owned),
            parent_id: resolved_parent_id.map(str::to_owned),
        });

        let should_echo = *self.state.echo_during_send.lock().unwrap();
        let delay = *self.state.send_delay.lock().unwrap();

        if should_echo {
            // Simulate Feishu WS echo arriving BEFORE HTTP send response returns!
            let mut echo = make_msg(&msg_id, &req.chat_id, Some(seq as i64), &self.user_id, "echo");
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
        self.state
            .recalled
            .lock()
            .unwrap()
            .push(msg_id.to_owned());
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
            .ok_or_else(|| LarkPortError::NotFound(format!("media '{media_key}' not found")))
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
    panic!("timed out waiting for account '{account_id}' to reach {expected:?}; actual={actual:?}");
}

// ============================================================================
// Tests
// ============================================================================

#[test]
fn aead_credential_store_roundtrip_and_tamper_detection() {
    let dir = tempfile::tempdir().unwrap();

    // 1. Auto-generated master.key persistence across store reloads.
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

    // 2. Wrong master key fails decryption cleanly.
    let wrong_key_store = CredentialStore::from_data_dir(dir.path(), Some([0xAB; 32])).unwrap();
    assert!(wrong_key_store.load("work").is_err());

    // 3. Cross-account file copy fails AAD verification.
    let other_path = store1.credentials_path("other").unwrap();
    std::fs::create_dir_all(other_path.parent().unwrap()).unwrap();
    std::fs::copy(&enc_path, &other_path).unwrap();
    assert!(store1.load("other").is_err());
    store1.delete("other").unwrap();

    // 4. Tampered ciphertext fails Poly1305 tag check.
    let mut tampered = raw_bytes.clone();
    let last = tampered.len() - 1;
    tampered[last] ^= 0xFF;
    std::fs::write(&enc_path, &tampered).unwrap();
    assert!(store1.load("work").is_err());

    // 5. Path traversal account_id is rejected.
    assert_eq!(
        store1.save("../escape", &creds).unwrap_err().code(),
        ErrorCode::InvalidArgument
    );

    // 6. Overwrite and delete work cleanly.
    store1.save("work", &creds).unwrap();
    assert!(store1.delete("work").unwrap());
    assert!(!store1.delete("work").unwrap());
    assert!(store1.load("work").unwrap().is_none());
}

#[tokio::test]
async fn sqlite_wal_six_tables_monotonic_seq_replay_and_retention() {
    let dir = tempfile::tempdir().unwrap();
    let (bus, mut rx) = tokio::sync::broadcast::channel(64);
    let store = Store::open(dir.path().join("larkport.db"), bus).await.unwrap();

    // Verify WAL mode and exact 6-table schema.
    assert_eq!(store.journal_mode().await.unwrap().to_lowercase(), "wal");
    let tables = store.table_names().await.unwrap();
    assert_eq!(
        tables,
        vec![
            "accounts",
            "chats",
            "chatters",
            "events",
            "messages",
            "outbound_fingerprints",
        ]
    );

    // Emit realtime & backfill messages and verify monotonic seq_id + broadcast order.
    let base_time = Utc::now();
    let mut m1 = make_msg("m1", "c1", Some(1), "u1", "hello 1");
    m1.created_at = base_time - ChronoDuration::days(10); // old (should be pruned by 7-day retention)
    let mut m2 = make_msg("m2", "c1", Some(2), "u2", "backfill 2");
    m2.created_at = base_time - ChronoDuration::hours(2);
    let mut m3 = make_msg("m3", "c2", Some(1), "u3", "hello 3");
    m3.created_at = base_time - ChronoDuration::minutes(5);

    let e1 = store
        .ingest_message_and_emit("work", Region::Feishu, DeliveryMode::Realtime, m1.clone())
        .await
        .unwrap()
        .unwrap();
    // Duplicate (account_id, msg_id) must NOT emit a second event.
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

    // Broadcast receiver observes exact monotonic seq_id order.
    assert_eq!(rx.recv().await.unwrap().seq_id, 1);
    assert_eq!(rx.recv().await.unwrap().seq_id, 2);
    assert_eq!(rx.recv().await.unwrap().seq_id, 3);

    // query_events_after with include_backfill = false skips seq 2.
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

    // replay_events `--last 2` returns seq 2, 3 in ascending order.
    let replay_last = store
        .replay_events(EventReplayQuery {
            limit: Some(2),
            ..Default::default()
        })
        .await
        .unwrap();
    assert_eq!(replay_last.latest_seq_id, 3);
    assert_eq!(
        replay_last.events.iter().map(|e| e.seq_id).collect::<Vec<_>>(),
        vec![2, 3]
    );

    // replay_events filtered by chat_id & since_seq.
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

    // Retention pruning deletes event older than 7 days and fingerprints older than 24h.
    store.register_outbound_cid("work", "cid-old").await.unwrap();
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
        .start_qr_login("work", QrLoginStartRequest { region: Region::Feishu })
        .await
        .unwrap();
    assert!(start.qr_content.contains("qrlogin"));

    // Long-poll 1 observes Scanned transition.
    let p1 = core
        .poll_qr_login("work", &start.session_id, Some(2))
        .await
        .unwrap();
    assert!(matches!(
        p1.status,
        QrLoginStatus::Scanned | QrLoginStatus::Confirmed
    ));

    // Long-poll until Confirmed.
    let final_poll = if p1.status == QrLoginStatus::Confirmed {
        p1
    } else {
        core.poll_qr_login("work", &start.session_id, Some(2))
            .await
            .unwrap()
    };
    assert_eq!(final_poll.status, QrLoginStatus::Confirmed);
    let summary = final_poll.account.expect("account summary on confirmed");
    assert_eq!(summary.account_id, "work");
    assert_eq!(summary.user_id.as_deref(), Some("u-qr-1"));

    // Encrypted credentials persisted and supervisor auto-started to Running!
    assert!(core.credential_store().load("work").unwrap().is_some());
    wait_for_account_status(&core, "work", AccountStatus::Running).await;
    core.shutdown().await;

    // Re-opening LarkPortCore on same data_dir auto-loads credentials & starts account!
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
    qr_driver.register_cookie("cookie-u1-lark", make_creds(Region::Lark, "u-1", "Alice Intl"));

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

    // Duplicate alias for the same (Feishu, u-1) via cookie import -> Conflict!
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

    // Duplicate alias for the same (Feishu, u-1) via QR login -> Conflict!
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

    // Same user_id in Lark region (different region) succeeds cleanly!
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

    // Re-importing cookie for the SAME alias "work" succeeds (replaces its own supervisor).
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

    core.shutdown().await;
}

#[tokio::test]
async fn auth_expired_transitions_to_auth_required_and_stops_retrying() {
    let dir = tempfile::tempdir().unwrap();
    let cfg = test_config(dir.path());
    let qr_driver = Arc::new(MockQrDriver::new());
    let factory = Arc::new(MockClientFactory::new());

    qr_driver.register_cookie("cookie-exp", make_creds(Region::Feishu, "u-exp", "Expired"));
    qr_driver.register_cookie("cookie-flaky", make_creds(Region::Feishu, "u-flaky", "Flaky"));

    *factory.state_for("exp").connect_behavior.lock().unwrap() =
        ConnectBehavior::FailAuthExpired("session revoked by server".to_owned());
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
    assert!(acc.last_error.as_deref().unwrap_or("").contains("revoked"));

    // Verify account.status_changed event has action_required = true.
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
    assert!(saw_action_required, "expected action_required status event");

    // Wait longer than multiple backoff cycles and confirm supervisor STOPPED retrying.
    tokio::time::sleep(Duration::from_millis(120)).await;
    assert_eq!(
        factory
            .state_for("exp")
            .connect_attempts
            .load(Ordering::SeqCst),
        1
    );

    // Outbound calls on AuthRequired account immediately return AccountAuthExpired.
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

    // Contrast: transient error DOES reconnect and reach Running on attempt 2.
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

    qr_driver.register_cookie("cookie-bf", make_creds(Region::Feishu, "u-bf", "Backfiller"));

    // Configure remote chat with positions 1..=13.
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

    // Pre-seed local chat at last_position = 10 AND pre-ingest m13 (simulating realtime arrival before backfill).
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

    // Confirm last_position stayed at 10 (not jumped over gap 11..12).
    assert_eq!(
        core.get_chat(Some("bf"), "c-gap")
            .await
            .unwrap()
            .last_position,
        10
    );

    // Connecting account triggers immediate backfill right after WS Running!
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

    // Wait for backfill to advance chats.last_position to 13.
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

    // Events for c-gap: m13 (realtime) + m11 (backfill) + m12 (backfill); NO duplicate m13!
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
    *state.send_delay.lock().unwrap() = Some(Duration::from_millis(40));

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

    // 1. Inbound message from a bot in a topic group: enriches bot role, chat metadata, and topic anchor!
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
        panic!("expected MessageReceived");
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
        panic!("expected MessageReceived");
    };
    assert_eq!(msg2.thread.reply_anchor.as_deref(), Some("m-root"));

    // Both chatter & chat were cached after first lookup (only 1 upstream fetch each!).
    assert_eq!(state.pull_chatters_calls.load(Ordering::SeqCst), 1);
    assert_eq!(state.pull_chats_calls.load(Ordering::SeqCst), 1);

    // 2. Send with Idempotency-Key + echo arriving BEFORE HTTP send finishes (race test!).
    let req = SendMessageRequest {
        account_id: "work".to_owned(),
        chat_id: "c-topic".to_owned(),
        content: SendContent::Text {
            text: "reply inside topic".to_owned(),
            mentions: vec![],
        },
        // Even with ReplyMode::Quote, topic group forces root_id = m-root!
        reply: Some(ReplyTarget {
            mode: ReplyMode::Quote,
            target_msg_id: "m-child".to_owned(),
        }),
    };
    let resp1 = core
        .send_message(req.clone(), Some("idem-key-1"))
        .await
        .unwrap();
    // Repeated call with same Idempotency-Key returns cached response without sending again!
    let resp2 = core
        .send_message(req.clone(), Some("idem-key-1"))
        .await
        .unwrap();
    assert_eq!(resp1, resp2);
    assert_eq!(state.send_counter.load(Ordering::SeqCst), 1);

    // Check resolved anchors for topic group reply.
    {
        let sends = state.recorded_sends.lock().unwrap();
        assert_eq!(sends[0].root_id.as_deref(), Some("m-root"));
        assert_eq!(sends[0].parent_id.as_deref(), Some("m-child"));
    }

    // Verify WS echo that arrived mid-send was STILL accurately tagged `sent_by_larkport = true`!
    let echo_ev = tokio::time::timeout(Duration::from_secs(2), bus_rx.recv())
        .await
        .unwrap()
        .unwrap();
    let EventData::MessageReceived(echo_msg) = &echo_ev.data else {
        panic!("expected echoed MessageReceived");
    };
    assert_eq!(echo_msg.msg_id, resp1.msg_id);
    assert!(echo_msg.sender.is_self);
    assert!(echo_msg.flags.sent_by_larkport);

    // 3. Contrast: manual self-message NOT sent through LarkPort stays `sent_by_larkport = false`.
    let manual_self = make_msg("m-manual-self", "c-norm", Some(1), "u-self", "typed on phone");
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
        panic!("expected manual MessageReceived");
    };
    assert!(manual_msg.sender.is_self);
    assert!(!manual_msg.flags.sent_by_larkport);

    // 4. Smart reply in normal group: Quote sets root_id=None, parent_id=Some(target);
    //    Thread sets root_id=Some(target), parent_id=Some(target).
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
    {
        let sends = state.recorded_sends.lock().unwrap();
        assert_eq!(sends[1].root_id, None);
        assert_eq!(sends[1].parent_id.as_deref(), Some("m-manual-self"));
        assert_eq!(sends[2].root_id.as_deref(), Some("m-manual-self"));
        assert_eq!(sends[2].parent_id.as_deref(), Some("m-manual-self"));
    }

    // 5. Recall, reactions, forward, mark_read, search, create_p2p, upload_media, raw_rpc, history auto-pull.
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
    core.remove_reaction("m-child", "work", "OK")
        .await
        .unwrap();
    let fwd = core
        .forward_messages(ForwardRequest {
            account_id: "work".to_owned(),
            msg_ids: vec!["m-child".to_owned()],
            to_chat_id: "c-norm".to_owned(),
            merge: false,
        })
        .await
        .unwrap();
    assert!(
        core.store()
            .has_outbound_fingerprint("work", &fwd.msg_ids[0])
            .await
            .unwrap()
    );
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

    // History Auto fallback pulls missing messages from upstream and caches them locally.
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

    core.shutdown().await;
}

#[tokio::test]
async fn media_cache_lru_and_ttl_eviction_plus_engine_integration() {
    let dir = tempfile::tempdir().unwrap();
    let cache_dir = dir.path().join("media_cache");

    // 1. Direct LRU + TTL deterministic test with 10-byte limit and 1000ms TTL.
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

    // Touch A so B becomes least recently used.
    assert!(cache.get_at(&q_a, 120).await.unwrap().is_some());

    // Insert C (5 bytes): must evict B (LRU), keeping A and C!
    cache.put_at(&q_c, blob(b"abcde"), 130).await.unwrap();
    assert!(cache.get_at(&q_b, 140).await.unwrap().is_none());
    assert!(cache.get_at(&q_a, 140).await.unwrap().is_some());
    assert!(cache.get_at(&q_c, 140).await.unwrap().is_some());

    // Advance clock past TTL (100 + 1000 = 1100): A expires, C (created at 130) is still valid!
    assert!(cache.get_at(&q_a, 1105).await.unwrap().is_none());
    assert!(cache.get_at(&q_c, 1105).await.unwrap().is_some());
    assert!(cache.get_at(&q_c, 1200).await.unwrap().is_none());

    // 2. End-to-end download_media caching through LarkPortCore.
    let cfg = test_config(dir.path());
    let qr_driver = Arc::new(MockQrDriver::new());
    let factory = Arc::new(MockClientFactory::new());
    qr_driver.register_cookie("c-m", make_creds(Region::Feishu, "u-m", "MediaUser"));
    factory.state_for("work").media_blobs.lock().unwrap().insert(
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
    // Upstream client was only called once; 2nd call hit disk cache!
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

    // Delete acc-a with purge_data = true.
    core.delete_account("acc-a", true).await.unwrap();

    assert!(core.credential_store().load("acc-a").unwrap().is_none());
    assert!(core.store().get_account("acc-a").await.unwrap().is_none());
    assert!(core.store().get_message(Some("acc-a"), "ma-1").await.unwrap().is_none());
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
    assert!(core.list_chats(ChatListQuery {
        account: Some("acc-a".to_owned()),
        ..Default::default()
    }).await.unwrap().chats.is_empty());

    // acc-b remains completely intact!
    assert!(core.credential_store().load("acc-b").unwrap().is_some());
    assert!(core.get_message(Some("acc-b"), "mb-1").await.is_ok());
    assert_eq!(core.list_accounts().await.unwrap().len(), 1);

    // Deleting acc-a again returns AccountNotFound.
    assert_eq!(
        core.delete_account("acc-a", true).await.unwrap_err().code(),
        ErrorCode::AccountNotFound
    );

    // Because acc-a released its (Feishu, u-a) uniqueness lock, a new alias can now connect as u-a!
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

    // Exercise exact public LarkPortCore::open(...) signature.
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

    // list_chats with refresh=true & query filter.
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

    // Emit message.recalled through WS inbound pipeline.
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

    // reconnect_account restarts supervisor and increments connect_attempts.
    let before_attempts = state.connect_attempts.load(Ordering::SeqCst);
    core.reconnect_account("main").await.unwrap();
    wait_for_account_status(&core, "main", AccountStatus::Running).await;
    assert!(state.connect_attempts.load(Ordering::SeqCst) > before_attempts);

    // Status endpoint reports version, latest_seq_id, and active accounts.
    let status = core.status().await.unwrap();
    assert_eq!(status.version, VERSION);
    assert!(status.latest_seq_id >= recalled_ev.seq_id);
    assert_eq!(status.accounts.len(), 1);

    // delete_account(purge_data=false) deletes credentials/account row while keeping events!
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
