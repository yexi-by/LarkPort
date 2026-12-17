use std::collections::HashMap;
use std::sync::{Arc, RwLock};
use std::time::Instant;

use async_trait::async_trait;
use bytes::Bytes;
use chrono::Utc;
use larkport_types::{
    AccountCredentials, AccountStatus, AccountSummary, ChatDetail, ChatListQuery, ChatListResponse,
    ChatType, ContactsQuery, ContactsResponse, CookieImportRequest, CreateP2pRequest,
    CreateP2pResponse, ErrorCode, EventEnvelope, EventReplayQuery, EventReplayResponse,
    FeishuClientFactory, ForwardRequest, ForwardResponse, HistoryQuery, HistoryResponse,
    HistorySource, LarkPortEngine, LarkPortError, MarkReadRequest, MediaDownloadData,
    MediaDownloadQuery, MediaUploadKind, MediaUploadResponse, NormalizedMessage, QrLoginDriver,
    QrLoginPollResponse, QrLoginStartRequest, QrLoginStartResponse, RawRpcRequest, RawRpcResponse,
    ReactionRequest, RecallRequest, Region, Result, SearchQuery, SearchResponse, SendContent,
    SendMessageRequest, SendMessageResponse, ServerConfig, StatusResponse, UpdateUserAliasRequest,
    UpdateUserAliasResponse, UserProfileResponse, VERSION,
};
use tokio::sync::{broadcast, watch};
use tokio::task::JoinHandle;
use tracing::{error, info, warn};
use uuid::Uuid;

use crate::credentials::{CredentialStore, validate_account_id};
use crate::idempotency::{IdempotencyCache, IdempotencySlot};
use crate::media_cache::MediaCache;
use crate::qr::{AccountActivator, QrSessionManager};
use crate::store::Store;
use crate::supervisor::{
    AccountSupervisorHandle, CoreTiming, InFlightSends, SupervisorSpawnParams,
    enrich_message_metadata, spawn_account_supervisor,
};

const EVENT_BUS_CAPACITY: usize = 4096;

#[derive(Default)]
struct AccountRegistry {
    supervisors: HashMap<String, Arc<AccountSupervisorHandle>>,
    /// 进程内唯一性锁：`(region, user_id) -> account_id`。
    active_users: HashMap<(Region, String), String>,
}

struct AccountCoordinator {
    store: Store,
    credentials: CredentialStore,
    client_factory: Arc<dyn FeishuClientFactory>,
    in_flight_sends: InFlightSends,
    timing: CoreTiming,
    mutation_lock: tokio::sync::Mutex<()>,
    registry: RwLock<AccountRegistry>,
}

impl AccountCoordinator {
    async fn activate_credentials(
        &self,
        account_id: &str,
        creds: AccountCredentials,
        persist_credentials: bool,
    ) -> Result<AccountSummary> {
        validate_account_id(account_id)?;
        if creds.user_id.trim().is_empty() {
            return Err(LarkPortError::InvalidArgument(
                "凭证缺少非空的 user_id".to_owned(),
            ));
        }

        let _guard = self.mutation_lock.lock().await;

        // 强制校验 `(region, user_id)` 的进程内唯一性。
        {
            let reg = self.registry.read().expect("账号注册表锁已损坏");
            if let Some(existing) = reg.active_users.get(&(creds.region, creds.user_id.clone()))
                && existing != account_id
            {
                return Err(LarkPortError::Conflict(format!(
                    "区域 '{}' 中的用户 '{}' 已绑定到账号 '{}'",
                    creds.region, creds.user_id, existing
                )));
            }
        }

        // 先构造上游客户端，再落盘凭证或停止旧的监管任务。
        let client = self
            .client_factory
            .create_client(account_id.to_owned(), creds.clone())?;

        if persist_credentials {
            self.credentials.save(account_id, &creds)?;
        }

        // 摘除该 account_id 原有的监管任务，以便平滑替换。
        let previous = {
            let mut reg = self.registry.write().expect("账号注册表锁已损坏");
            let prev = reg.supervisors.remove(account_id);
            if let Some(ref old) = prev {
                reg.active_users.remove(&(old.region, old.user_id.clone()));
            }
            prev
        };
        if let Some(prev) = previous {
            prev.stop(false).await;
        }

        let initial_summary = AccountSummary {
            account_id: account_id.to_owned(),
            region: creds.region,
            user_id: Some(creds.user_id.clone()),
            user_name: creds.user_name.clone(),
            status: AccountStatus::Connecting,
            last_error: None,
            updated_at: Utc::now(),
        };
        self.store.upsert_account(&initial_summary).await?;

        let handle = spawn_account_supervisor(SupervisorSpawnParams {
            account_id: account_id.to_owned(),
            region: creds.region,
            user_id: creds.user_id.clone(),
            user_name: creds.user_name.clone(),
            client,
            store: self.store.clone(),
            in_flight_sends: self.in_flight_sends.clone(),
            timing: self.timing,
        });

        {
            let mut reg = self.registry.write().expect("账号注册表锁已损坏");
            reg.active_users
                .insert((creds.region, creds.user_id.clone()), account_id.to_owned());
            reg.supervisors.insert(account_id.to_owned(), handle);
        }

        Ok(initial_summary)
    }

    async fn reconnect_account(&self, account_id: &str) -> Result<AccountSummary> {
        validate_account_id(account_id)?;
        let creds = self
            .credentials
            .load(account_id)?
            .ok_or_else(|| LarkPortError::AccountNotFound(account_id.to_owned()))?;
        let summary = self.activate_credentials(account_id, creds, false).await?;
        if let Some(handle) = self.get_handle(account_id) {
            handle.trigger_backfill();
        }
        Ok(summary)
    }

    async fn stop_and_remove_account(&self, account_id: &str) -> bool {
        let _guard = self.mutation_lock.lock().await;
        let removed = {
            let mut reg = self.registry.write().expect("账号注册表锁已损坏");
            let prev = reg.supervisors.remove(account_id);
            if let Some(ref old) = prev {
                reg.active_users.remove(&(old.region, old.user_id.clone()));
            }
            prev
        };
        if let Some(handle) = removed {
            handle.stop(true).await;
            true
        } else {
            false
        }
    }

    async fn stop_all(&self) {
        let _guard = self.mutation_lock.lock().await;
        let handles: Vec<Arc<AccountSupervisorHandle>> = {
            let mut reg = self.registry.write().expect("账号注册表锁已损坏");
            reg.active_users.clear();
            reg.supervisors.drain().map(|(_, h)| h).collect()
        };
        for handle in handles {
            handle.stop(false).await;
        }
    }

    fn get_handle(&self, account_id: &str) -> Option<Arc<AccountSupervisorHandle>> {
        self.registry
            .read()
            .expect("账号注册表锁已损坏")
            .supervisors
            .get(account_id)
            .cloned()
    }

    fn get_active_client(&self, account_id: &str) -> Result<Arc<AccountSupervisorHandle>> {
        let handle = self
            .get_handle(account_id)
            .ok_or_else(|| LarkPortError::AccountNotFound(account_id.to_owned()))?;
        if handle.current_status() == AccountStatus::AuthRequired {
            return Err(LarkPortError::AccountAuthExpired {
                account_id: account_id.to_owned(),
                reason: handle
                    .current_last_error()
                    .unwrap_or_else(|| "账号凭证已失效".to_owned()),
            });
        }
        Ok(handle)
    }

    fn active_account_ids(&self) -> Vec<String> {
        let reg = self.registry.read().expect("账号注册表锁已损坏");
        let mut ids: Vec<String> = reg.supervisors.keys().cloned().collect();
        ids.sort();
        ids
    }
}

#[async_trait]
impl AccountActivator for AccountCoordinator {
    async fn activate_credentials(
        &self,
        account_id: &str,
        credentials: AccountCredentials,
    ) -> Result<AccountSummary> {
        AccountCoordinator::activate_credentials(self, account_id, credentials, true).await
    }
}

/// 实现 [`LarkPortEngine`] 的核心多账号编排引擎。
pub struct LarkPortCore {
    config: ServerConfig,
    started_at: Instant,
    store: Store,
    event_bus: broadcast::Sender<Arc<EventEnvelope>>,
    coordinator: Arc<AccountCoordinator>,
    qr_manager: QrSessionManager,
    idempotency: IdempotencyCache,
    media_cache: MediaCache,
    shutdown_tx: watch::Sender<bool>,
    retention_task: tokio::sync::Mutex<Option<JoinHandle<()>>>,
}

impl std::fmt::Debug for LarkPortCore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("LarkPortCore")
            .field("data_dir", &self.config.server.data_dir)
            .finish_non_exhaustive()
    }
}

impl LarkPortCore {
    /// 打开 SQLite WAL 存储，加载已保存的加密凭证，启动全部账号监管任务及定时清理任务。
    pub async fn open(
        config: ServerConfig,
        qr_driver: Arc<dyn QrLoginDriver>,
        client_factory: Arc<dyn FeishuClientFactory>,
    ) -> Result<Arc<Self>> {
        let timing = CoreTiming::from_backfill_interval_sec(config.feishu.backfill_interval_sec);
        let media_cache = MediaCache::open(
            config.server.data_dir.join("media_cache"),
            config.storage.media_cache_max_mb,
            config.storage.media_cache_ttl_hours,
        )?;
        Self::open_internal(config, qr_driver, client_factory, timing, media_cache).await
    }

    /// 使用自定义定时参数与媒体缓存上限打开 [`LarkPortCore`]（用于确定性测试）。
    pub async fn open_with_options(
        config: ServerConfig,
        qr_driver: Arc<dyn QrLoginDriver>,
        client_factory: Arc<dyn FeishuClientFactory>,
        timing: CoreTiming,
        media_cache: MediaCache,
    ) -> Result<Arc<Self>> {
        Self::open_internal(config, qr_driver, client_factory, timing, media_cache).await
    }

    async fn open_internal(
        config: ServerConfig,
        qr_driver: Arc<dyn QrLoginDriver>,
        client_factory: Arc<dyn FeishuClientFactory>,
        timing: CoreTiming,
        media_cache: MediaCache,
    ) -> Result<Arc<Self>> {
        config.validate()?;

        let credentials = CredentialStore::open(&config)?;
        let (event_bus, _) = broadcast::channel::<Arc<EventEnvelope>>(EVENT_BUS_CAPACITY);
        let db_path = config.server.data_dir.join("larkport.db");
        let store = Store::open(db_path, event_bus.clone()).await?;

        let coordinator = Arc::new(AccountCoordinator {
            store: store.clone(),
            credentials,
            client_factory,
            in_flight_sends: InFlightSends::default(),
            timing,
            mutation_lock: tokio::sync::Mutex::new(()),
            registry: RwLock::new(AccountRegistry::default()),
        });

        let qr_manager = QrSessionManager::new(qr_driver, timing.qr_poll_interval);
        let (shutdown_tx, mut shutdown_rx) = watch::channel(false);

        // 启动定时过期清理任务（事件表 + 24 小时发信指纹 + 媒体缓存 TTL）。
        let ret_store = store.clone();
        let ret_media = media_cache.clone();
        let retention_days = config.storage.event_retention_days;
        let retention_interval = timing.retention_interval;
        let retention_task = tokio::spawn(async move {
            let mut ticker = tokio::time::interval(retention_interval);
            ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
            ticker.tick().await;

            loop {
                tokio::select! {
                    _ = shutdown_rx.changed() => {
                        if *shutdown_rx.borrow() {
                            break;
                        }
                    }
                    _ = ticker.tick() => {
                        let now_ms = Utc::now().timestamp_millis();
                        match ret_store.prune_retention(retention_days, now_ms).await {
                            Ok((ev, fp)) if ev > 0 || fp > 0 => {
                                info!(deleted_events = ev, deleted_fingerprints = fp, "过期数据清理完成");
                            }
                            Ok(_) => {}
                            Err(err) => {
                                warn!(error = %err, "SQLite 过期数据清理失败");
                            }
                        }
                        if let Err(err) = ret_media.prune_expired().await {
                            warn!(error = %err, "媒体缓存过期清理失败");
                        }
                    }
                }
            }
        });

        // 加载全部已持久化凭证并启动对应的后台监管任务。
        let saved = coordinator.credentials.load_all()?;
        for (account_id, creds) in saved {
            let region = creds.region;
            let user_id = creds.user_id.clone();
            let user_name = creds.user_name.clone();
            if let Err(err) = coordinator
                .activate_credentials(&account_id, creds, false)
                .await
            {
                error!(
                    account_id = %account_id,
                    error = %err,
                    "启动时恢复已保存账号失败"
                );
                let _ = store
                    .upsert_account(&AccountSummary {
                        account_id,
                        region,
                        user_id: Some(user_id),
                        user_name,
                        status: AccountStatus::Stopped,
                        last_error: Some(err.to_string()),
                        updated_at: Utc::now(),
                    })
                    .await;
            }
        }

        Ok(Arc::new(Self {
            config,
            started_at: Instant::now(),
            store,
            event_bus,
            coordinator,
            qr_manager,
            idempotency: IdempotencyCache::default(),
            media_cache,
            shutdown_tx,
            retention_task: tokio::sync::Mutex::new(Some(retention_task)),
        }))
    }

    /// 优雅取消所有账号的 WebSocket 循环、补拉任务、扫码轮询及过期清理任务。
    pub async fn shutdown(&self) {
        let _ = self.shutdown_tx.send(true);
        self.qr_manager.shutdown_all().await;
        self.coordinator.stop_all().await;
        if let Some(handle) = self.retention_task.lock().await.take() {
            let _ = handle.await;
        }
    }

    /// 暴露底层 [`Store`] 供诊断或白盒集成测试使用。
    #[must_use]
    pub fn store(&self) -> &Store {
        &self.store
    }

    /// 暴露 [`CredentialStore`] 句柄。
    #[must_use]
    pub fn credential_store(&self) -> &CredentialStore {
        &self.coordinator.credentials
    }

    /// 暴露 [`MediaCache`] 句柄。
    #[must_use]
    pub fn media_cache(&self) -> &MediaCache {
        &self.media_cache
    }

    async fn resolve_required_account(&self, account_id: Option<&str>) -> Result<String> {
        if let Some(id) = account_id.map(str::trim).filter(|s| !s.is_empty()) {
            return Ok(id.to_owned());
        }

        let active = self.coordinator.active_account_ids();
        match active.len() {
            1 => Ok(active.into_iter().next().expect("活跃账号数量应为 1")),
            0 => {
                let persisted = self.store.list_accounts().await?;
                match persisted.len() {
                    1 => Ok(persisted[0].account_id.clone()),
                    0 => Err(LarkPortError::AccountNotFound("default".to_owned())),
                    _ => Err(LarkPortError::InvalidArgument(
                        "已配置多个账号，请显式指定 'account_id'".to_owned(),
                    )),
                }
            }
            _ => Err(LarkPortError::InvalidArgument(
                "已配置多个账号，请显式指定 'account_id'".to_owned(),
            )),
        }
    }

    async fn handle_client_error<T>(
        &self,
        handle: &AccountSupervisorHandle,
        res: Result<T>,
    ) -> Result<T> {
        if let Err(ref err) = res
            && err.code() == ErrorCode::AccountAuthExpired
        {
            *handle.status.write().expect("账号状态锁已损坏") = AccountStatus::AuthRequired;
            *handle.last_error.write().expect("最近错误锁已损坏") = Some(err.to_string());
            let _ = self
                .store
                .set_account_status_and_emit(
                    handle.account_id.clone(),
                    handle.region,
                    Some(handle.user_id.clone()),
                    handle.user_name.clone(),
                    AccountStatus::AuthRequired,
                    Some(err.to_string()),
                )
                .await;
        }
        res
    }

    async fn resolve_send_routing(
        &self,
        handle: &AccountSupervisorHandle,
        req: &SendMessageRequest,
    ) -> (Option<String>, Option<String>, bool) {
        let cached_chat = self
            .store
            .get_chat(Some(&req.account_id), &req.chat_id)
            .await
            .ok()
            .flatten()
            .map(|(_, detail)| detail);

        let chat_detail = match cached_chat {
            Some(detail) => Some(detail),
            None if req.reply.is_some() => match handle
                .client
                .pull_chats_by_ids(std::slice::from_ref(&req.chat_id))
                .await
            {
                Ok(chats) => {
                    let found = chats.into_iter().find(|c| c.summary.chat_id == req.chat_id);
                    if let Some(ref detail) = found {
                        let _ = self
                            .store
                            .upsert_chat_metadata(&req.account_id, detail)
                            .await;
                    }
                    found
                }
                Err(_) => None,
            },
            None => None,
        };

        let is_thread_chat = chat_detail.as_ref().is_some_and(|c| {
            c.summary.is_thread_chat || c.summary.chat_type == ChatType::TopicGroup
        });

        let Some(reply) = &req.reply else {
            return (None, None, is_thread_chat);
        };

        let target_msg = match self
            .store
            .get_message(Some(&req.account_id), &reply.target_msg_id)
            .await
            .ok()
            .flatten()
        {
            Some((_, msg)) => Some(msg),
            None => handle
                .client
                .pull_messages_by_ids(std::slice::from_ref(&reply.target_msg_id))
                .await
                .ok()
                .and_then(|msgs| msgs.into_iter().find(|m| m.msg_id == reply.target_msg_id)),
        };

        // 飞书线上 /im/gateway/ PutMessage 对引用回复（Quote）和话题回复（Thread）均要求同时填充
        // root_id 与 parent_id（若 root_id 为空，服务端会静默丢弃引用关系），两者仅通过
        // `is_reply_in_thread`（false vs true）区分。
        let root_id = target_msg
            .and_then(|m| m.thread.reply_anchor.or(m.thread.root_id))
            .filter(|s| !s.is_empty())
            .unwrap_or_else(|| reply.target_msg_id.clone());

        (
            Some(root_id),
            Some(reply.target_msg_id.clone()),
            is_thread_chat,
        )
    }

    async fn pull_remote_history_range(
        &self,
        handle: &AccountSupervisorHandle,
        chat_id: &str,
        before_position: Option<i64>,
        limit: usize,
    ) -> Result<(Vec<NormalizedMessage>, bool)> {
        let end_pos = if let Some(bp) = before_position {
            bp - 1
        } else {
            let remote_pos = match handle.client.pull_chats_by_ids(&[chat_id.to_owned()]).await {
                Ok(chats) => {
                    let found = chats.into_iter().find(|c| c.summary.chat_id == chat_id);
                    if let Some(ref detail) = found {
                        let _ = self
                            .store
                            .upsert_chat_metadata(&handle.account_id, detail)
                            .await;
                    }
                    found.map(|d| d.last_position).unwrap_or(0)
                }
                Err(err) if err.code() == ErrorCode::AccountAuthExpired => {
                    return self.handle_client_error(handle, Err(err)).await;
                }
                Err(_) => 0,
            };

            if remote_pos > 0 {
                remote_pos
            } else {
                self.store
                    .get_chat(Some(&handle.account_id), chat_id)
                    .await?
                    .map(|(_, d)| d.last_position)
                    .unwrap_or(0)
            }
        };

        if end_pos < 1 {
            return Ok((Vec::new(), false));
        }

        let start_pos = (end_pos - limit as i64 + 1).max(1);
        let raw_msgs = self
            .handle_client_error(
                handle,
                handle
                    .client
                    .pull_messages_by_positions(chat_id, start_pos, end_pos)
                    .await,
            )
            .await?;

        let mut enriched = Vec::with_capacity(raw_msgs.len());
        for msg in raw_msgs {
            let mut m = enrich_message_metadata(
                &self.store,
                handle.client.as_ref(),
                &handle.account_id,
                &handle.user_id,
                msg,
            )
            .await;
            if !m.flags.sent_by_larkport
                && self
                    .store
                    .has_outbound_fingerprint(&handle.account_id, &m.msg_id)
                    .await?
            {
                m.flags.sent_by_larkport = true;
            }
            enriched.push(m);
        }

        enriched.sort_by_key(|m| (m.position.unwrap_or(0), m.created_at.timestamp_millis()));
        self.store
            .archive_messages_only(&handle.account_id, &enriched)
            .await?;

        let has_more = start_pos > 1 || enriched.len() > limit;
        if enriched.len() > limit {
            let drop_count = enriched.len() - limit;
            enriched.drain(0..drop_count);
        }

        Ok((enriched, has_more))
    }
}

#[async_trait]
impl LarkPortEngine for LarkPortCore {
    async fn status(&self) -> Result<StatusResponse> {
        let latest_seq_id = self.store.latest_seq_id().await?;
        let accounts = self.store.list_accounts().await?;
        Ok(StatusResponse {
            version: VERSION.to_owned(),
            uptime_sec: self.started_at.elapsed().as_secs(),
            latest_seq_id,
            accounts,
        })
    }

    async fn list_accounts(&self) -> Result<Vec<AccountSummary>> {
        self.store.list_accounts().await
    }

    async fn start_qr_login(
        &self,
        account_id: &str,
        req: QrLoginStartRequest,
    ) -> Result<QrLoginStartResponse> {
        let activator: Arc<dyn AccountActivator> = self.coordinator.clone();
        self.qr_manager.start(account_id, req, activator).await
    }

    async fn poll_qr_login(
        &self,
        account_id: &str,
        session_id: &str,
        wait_sec: Option<u64>,
    ) -> Result<QrLoginPollResponse> {
        self.qr_manager.poll(account_id, session_id, wait_sec).await
    }

    async fn import_cookie(
        &self,
        account_id: &str,
        req: CookieImportRequest,
    ) -> Result<AccountSummary> {
        validate_account_id(account_id)?;
        if req.cookie.trim().is_empty() {
            return Err(LarkPortError::InvalidArgument("cookie 不能为空".to_owned()));
        }

        let creds = self
            .qr_driver_import_cookie(req.region, &req.cookie)
            .await?;
        self.coordinator
            .activate_credentials(account_id, creds, true)
            .await
    }

    async fn reconnect_account(&self, account_id: &str) -> Result<AccountSummary> {
        self.coordinator.reconnect_account(account_id).await
    }

    async fn delete_account(&self, account_id: &str, purge_data: bool) -> Result<()> {
        validate_account_id(account_id)?;
        self.qr_manager.cancel_account_sessions(account_id);
        let stopped_supervisor = self.coordinator.stop_and_remove_account(account_id).await;
        let deleted_creds = self.coordinator.credentials.delete(account_id)?;
        let deleted_row = self.store.delete_account(account_id, purge_data).await?;
        self.idempotency.purge_account(account_id);
        if purge_data {
            let _ = self.media_cache.purge_account(account_id).await;
        }

        if !stopped_supervisor && !deleted_creds && !deleted_row {
            return Err(LarkPortError::AccountNotFound(account_id.to_owned()));
        }
        Ok(())
    }

    async fn subscribe_events(&self) -> Result<broadcast::Receiver<Arc<EventEnvelope>>> {
        Ok(self.event_bus.subscribe())
    }

    async fn query_events_after(
        &self,
        account_id: Option<&str>,
        since_seq: u64,
        limit: usize,
        include_backfill: bool,
    ) -> Result<Vec<EventEnvelope>> {
        self.store
            .query_events_after(account_id, since_seq, limit, include_backfill)
            .await
    }

    async fn replay_events(&self, query: EventReplayQuery) -> Result<EventReplayResponse> {
        self.store.replay_events(query).await
    }

    async fn latest_seq_id(&self) -> Result<u64> {
        self.store.latest_seq_id().await
    }

    async fn list_chats(&self, query: ChatListQuery) -> Result<ChatListResponse> {
        let limit = query.limit.unwrap_or(50).clamp(1, 500);
        let account_filter = query
            .account
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty());

        if query.refresh {
            let account_id = self.resolve_required_account(account_filter).await?;
            let handle = self.coordinator.get_active_client(&account_id)?;
            let remote_chats = self
                .handle_client_error(&handle, handle.client.pull_recent_chats(limit).await)
                .await?;
            for chat in &remote_chats {
                self.store.upsert_chat_metadata(&account_id, chat).await?;
            }
            let chats = self
                .store
                .list_chats(Some(&account_id), query.query.as_deref(), limit)
                .await?;
            return Ok(ChatListResponse { chats });
        }

        let chats = self
            .store
            .list_chats(account_filter, query.query.as_deref(), limit)
            .await?;
        Ok(ChatListResponse { chats })
    }

    async fn get_chat(&self, account_id: Option<&str>, chat_id: &str) -> Result<ChatDetail> {
        if chat_id.trim().is_empty() {
            return Err(LarkPortError::InvalidArgument(
                "chat_id 不能为空".to_owned(),
            ));
        }

        let account_filter = account_id.map(str::trim).filter(|s| !s.is_empty());
        if let Some((_, detail)) = self.store.get_chat(account_filter, chat_id).await? {
            return Ok(detail);
        }

        let resolved_account = match self.resolve_required_account(account_filter).await {
            Ok(id) => id,
            Err(_) => {
                return Err(LarkPortError::NotFound(format!("未找到会话 '{chat_id}'")));
            }
        };
        let handle = self.coordinator.get_active_client(&resolved_account)?;
        let remote = self
            .handle_client_error(
                &handle,
                handle.client.pull_chats_by_ids(&[chat_id.to_owned()]).await,
            )
            .await?;
        let detail = remote
            .into_iter()
            .find(|c| c.summary.chat_id == chat_id)
            .ok_or_else(|| LarkPortError::NotFound(format!("未找到会话 '{chat_id}'")))?;
        self.store
            .upsert_chat_metadata(&resolved_account, &detail)
            .await?;
        Ok(detail)
    }

    async fn get_chat_messages(
        &self,
        chat_id: &str,
        query: HistoryQuery,
    ) -> Result<HistoryResponse> {
        if chat_id.trim().is_empty() {
            return Err(LarkPortError::InvalidArgument(
                "chat_id 不能为空".to_owned(),
            ));
        }

        let limit = query.limit.unwrap_or(20).clamp(1, 200);
        let account_filter = query
            .account
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty());

        let inferred_account = match account_filter {
            Some(aid) => Some(aid.to_owned()),
            None => self
                .store
                .get_chat(None, chat_id)
                .await?
                .map(|(aid, _)| aid)
                .or_else(|| {
                    let active = self.coordinator.active_account_ids();
                    (active.len() == 1).then(|| active[0].clone())
                }),
        };

        match query.source {
            HistorySource::Local => {
                let (messages, has_more) = self
                    .store
                    .get_chat_messages(
                        inferred_account.as_deref(),
                        chat_id,
                        query.before_position,
                        limit,
                    )
                    .await?;
                Ok(HistoryResponse {
                    chat_id: chat_id.to_owned(),
                    messages,
                    has_more,
                })
            }
            HistorySource::Remote => {
                let aid = match inferred_account {
                    Some(id) => id,
                    None => self.resolve_required_account(account_filter).await?,
                };
                let handle = self.coordinator.get_active_client(&aid)?;
                let (messages, has_more) = self
                    .pull_remote_history_range(&handle, chat_id, query.before_position, limit)
                    .await?;
                Ok(HistoryResponse {
                    chat_id: chat_id.to_owned(),
                    messages,
                    has_more,
                })
            }
            HistorySource::Auto => {
                let (local_msgs, local_has_more) = self
                    .store
                    .get_chat_messages(
                        inferred_account.as_deref(),
                        chat_id,
                        query.before_position,
                        limit,
                    )
                    .await?;

                if local_msgs.len() >= limit {
                    return Ok(HistoryResponse {
                        chat_id: chat_id.to_owned(),
                        messages: local_msgs,
                        has_more: local_has_more,
                    });
                }

                // 本地历史不足：若存在活跃客户端，自动回源拉取远端历史消息。
                if let Some(aid) = inferred_account.as_deref()
                    && let Ok(handle) = self.coordinator.get_active_client(aid)
                {
                    match self
                        .pull_remote_history_range(&handle, chat_id, query.before_position, limit)
                        .await
                    {
                        Ok((_, remote_has_more)) => {
                            let (merged, db_has_more) = self
                                .store
                                .get_chat_messages(Some(aid), chat_id, query.before_position, limit)
                                .await?;
                            return Ok(HistoryResponse {
                                chat_id: chat_id.to_owned(),
                                messages: merged,
                                has_more: db_has_more || remote_has_more,
                            });
                        }
                        Err(err) if err.code() == ErrorCode::AccountAuthExpired => {
                            if local_msgs.is_empty() {
                                return Err(err);
                            }
                        }
                        Err(err) => {
                            warn!(
                                account_id = %aid,
                                chat_id = %chat_id,
                                error = %err,
                                "自动拉取远端历史消息失败，回退返回本地消息"
                            );
                        }
                    }
                }

                Ok(HistoryResponse {
                    chat_id: chat_id.to_owned(),
                    messages: local_msgs,
                    has_more: local_has_more,
                })
            }
        }
    }

    async fn get_message(
        &self,
        account_id: Option<&str>,
        msg_id: &str,
    ) -> Result<NormalizedMessage> {
        if msg_id.trim().is_empty() {
            return Err(LarkPortError::InvalidArgument("msg_id 不能为空".to_owned()));
        }

        let account_filter = account_id.map(str::trim).filter(|s| !s.is_empty());
        if let Some((_, msg)) = self.store.get_message(account_filter, msg_id).await? {
            return Ok(msg);
        }

        let resolved_account = match self.resolve_required_account(account_filter).await {
            Ok(id) => id,
            Err(_) => {
                return Err(LarkPortError::NotFound(format!("未找到消息 '{msg_id}'")));
            }
        };
        let handle = self.coordinator.get_active_client(&resolved_account)?;
        let pulled = self
            .handle_client_error(
                &handle,
                handle
                    .client
                    .pull_messages_by_ids(&[msg_id.to_owned()])
                    .await,
            )
            .await?;

        let raw = pulled
            .into_iter()
            .find(|m| m.msg_id == msg_id)
            .ok_or_else(|| LarkPortError::NotFound(format!("未找到消息 '{msg_id}'")))?;

        let mut enriched = enrich_message_metadata(
            &self.store,
            handle.client.as_ref(),
            &resolved_account,
            &handle.user_id,
            raw,
        )
        .await;
        if !enriched.flags.sent_by_larkport
            && self
                .store
                .has_outbound_fingerprint(&resolved_account, &enriched.msg_id)
                .await?
        {
            enriched.flags.sent_by_larkport = true;
        }
        self.store
            .archive_messages_only(&resolved_account, std::slice::from_ref(&enriched))
            .await?;
        Ok(enriched)
    }

    async fn search(&self, query: SearchQuery) -> Result<SearchResponse> {
        if query.q.trim().is_empty() {
            return Err(LarkPortError::InvalidArgument(
                "搜索关键字 'q' 不能为空".to_owned(),
            ));
        }
        let account_id = self
            .resolve_required_account(query.account.as_deref())
            .await?;
        let handle = self.coordinator.get_active_client(&account_id)?;
        let limit = query.limit.unwrap_or(20).clamp(1, 100);
        self.handle_client_error(
            &handle,
            handle.client.search(&query.q, query.scope, limit).await,
        )
        .await
    }

    async fn create_p2p(&self, req: CreateP2pRequest) -> Result<CreateP2pResponse> {
        if req.user_id.trim().is_empty() {
            return Err(LarkPortError::InvalidArgument(
                "user_id 不能为空".to_owned(),
            ));
        }
        let handle = self.coordinator.get_active_client(&req.account_id)?;
        let chat = self
            .handle_client_error(&handle, handle.client.create_p2p_chat(&req.user_id).await)
            .await?;
        self.store
            .upsert_chat_metadata(&req.account_id, &chat)
            .await?;
        Ok(CreateP2pResponse {
            chat_id: chat.summary.chat_id.clone(),
            chat,
        })
    }

    async fn send_message(
        &self,
        req: SendMessageRequest,
        idempotency_key: Option<&str>,
    ) -> Result<SendMessageResponse> {
        if req.chat_id.trim().is_empty() {
            return Err(LarkPortError::InvalidArgument(
                "chat_id 不能为空".to_owned(),
            ));
        }
        validate_send_content(&req.content)?;

        let idempotency_guard =
            if let Some(key) = idempotency_key.map(str::trim).filter(|s| !s.is_empty()) {
                match self.idempotency.acquire(&req.account_id, key).await {
                    IdempotencySlot::Hit(cached) => return Ok(cached),
                    IdempotencySlot::Leader(guard) => Some(guard),
                }
            } else {
                None
            };

        let handle = self.coordinator.get_active_client(&req.account_id)?;
        let (resolved_root_id, resolved_parent_id, is_thread_chat) =
            self.resolve_send_routing(&handle, &req).await;

        let cid = Uuid::now_v7().to_string();
        self.store
            .register_outbound_cid(&req.account_id, &cid)
            .await?;

        let in_flight_guard = self
            .coordinator
            .in_flight_sends
            .begin(&req.account_id, &req.chat_id);

        let resp = self
            .handle_client_error(
                &handle,
                handle
                    .client
                    .send_message(
                        &req,
                        &cid,
                        resolved_root_id.as_deref(),
                        resolved_parent_id.as_deref(),
                        is_thread_chat,
                    )
                    .await,
            )
            .await?;

        self.store
            .register_outbound_msg_id(&req.account_id, &cid, &resp.msg_id)
            .await?;
        if !resp.cid.is_empty() && resp.cid != cid {
            self.store
                .register_outbound_msg_id(&req.account_id, &resp.cid, &resp.msg_id)
                .await?;
        }

        drop(in_flight_guard);

        if let Some(guard) = idempotency_guard {
            guard.complete(resp.clone());
        }

        Ok(resp)
    }

    async fn recall_message(&self, msg_id: &str, req: RecallRequest) -> Result<()> {
        if msg_id.trim().is_empty() {
            return Err(LarkPortError::InvalidArgument("msg_id 不能为空".to_owned()));
        }
        let handle = self.coordinator.get_active_client(&req.account_id)?;
        self.handle_client_error(&handle, handle.client.recall_message(msg_id).await)
            .await
    }

    async fn add_reaction(&self, msg_id: &str, req: ReactionRequest) -> Result<()> {
        if msg_id.trim().is_empty() || req.reaction.trim().is_empty() {
            return Err(LarkPortError::InvalidArgument(
                "msg_id 和 reaction 不能为空".to_owned(),
            ));
        }
        let handle = self.coordinator.get_active_client(&req.account_id)?;
        self.handle_client_error(
            &handle,
            handle.client.add_reaction(msg_id, &req.reaction).await,
        )
        .await
    }

    async fn remove_reaction(&self, msg_id: &str, account_id: &str, reaction: &str) -> Result<()> {
        if msg_id.trim().is_empty() || reaction.trim().is_empty() {
            return Err(LarkPortError::InvalidArgument(
                "msg_id 和 reaction 不能为空".to_owned(),
            ));
        }
        let handle = self.coordinator.get_active_client(account_id)?;
        self.handle_client_error(
            &handle,
            handle.client.remove_reaction(msg_id, reaction).await,
        )
        .await
    }

    async fn forward_messages(&self, req: ForwardRequest) -> Result<ForwardResponse> {
        if req.msg_ids.is_empty() || req.to_chat_id.trim().is_empty() {
            return Err(LarkPortError::InvalidArgument(
                "msg_ids 和 to_chat_id 不能为空".to_owned(),
            ));
        }
        let handle = self.coordinator.get_active_client(&req.account_id)?;
        let in_flight_guard = self
            .coordinator
            .in_flight_sends
            .begin(&req.account_id, &req.to_chat_id);

        let resp = self
            .handle_client_error(
                &handle,
                handle
                    .client
                    .forward_messages(&req.msg_ids, &req.to_chat_id, req.merge)
                    .await,
            )
            .await?;

        for msg_id in &resp.msg_ids {
            let synth_cid = format!("fwd-{}", Uuid::now_v7());
            self.store
                .register_outbound_msg_id(&req.account_id, &synth_cid, msg_id)
                .await?;
        }

        drop(in_flight_guard);
        Ok(resp)
    }

    async fn mark_read(&self, chat_id: &str, req: MarkReadRequest) -> Result<()> {
        if chat_id.trim().is_empty() {
            return Err(LarkPortError::InvalidArgument(
                "chat_id 不能为空".to_owned(),
            ));
        }
        let handle = self.coordinator.get_active_client(&req.account_id)?;
        self.handle_client_error(
            &handle,
            handle
                .client
                .mark_read(chat_id, req.max_position, &req.msg_ids)
                .await,
        )
        .await
    }

    async fn upload_media(
        &self,
        account_id: &str,
        kind: MediaUploadKind,
        filename: &str,
        mime: &str,
        data: Bytes,
    ) -> Result<MediaUploadResponse> {
        if filename.trim().is_empty() {
            return Err(LarkPortError::InvalidArgument(
                "filename 不能为空".to_owned(),
            ));
        }
        let handle = self.coordinator.get_active_client(account_id)?;
        self.handle_client_error(
            &handle,
            handle.client.upload_media(kind, filename, mime, data).await,
        )
        .await
    }

    async fn download_media(&self, query: MediaDownloadQuery) -> Result<MediaDownloadData> {
        if query.chat_id.trim().is_empty()
            || query.msg_id.trim().is_empty()
            || query.media_key.trim().is_empty()
        {
            return Err(LarkPortError::InvalidArgument(
                "chat_id、msg_id 和 media_key 不能为空".to_owned(),
            ));
        }

        if let Some(cached) = self.media_cache.get(&query).await? {
            return Ok(cached);
        }

        let handle = self.coordinator.get_active_client(&query.account_id)?;
        let data = self
            .handle_client_error(
                &handle,
                handle
                    .client
                    .download_media(&query.chat_id, &query.msg_id, &query.media_key)
                    .await,
            )
            .await?;

        if let Err(err) = self.media_cache.put(&query, &data).await {
            warn!(
                account_id = %query.account_id,
                media_key = %query.media_key,
                error = %err,
                "写入媒体磁盘缓存失败"
            );
        }

        Ok(data)
    }

    async fn list_contacts(&self, query: ContactsQuery) -> Result<ContactsResponse> {
        let limit = query.limit.unwrap_or(200).clamp(1, 2000);
        let account_filter = query
            .account
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty());
        let account_id = self.resolve_required_account(account_filter).await?;
        let handle = self.coordinator.get_active_client(&account_id)?;
        self.handle_client_error(&handle, handle.client.pull_contacts(limit).await)
            .await
    }

    async fn get_user_profile(
        &self,
        account_id: Option<&str>,
        user_id: &str,
    ) -> Result<UserProfileResponse> {
        let uid = user_id.trim();
        if uid.is_empty() {
            return Err(LarkPortError::InvalidArgument(
                "user_id 不能为空".to_owned(),
            ));
        }
        let account_filter = account_id.map(str::trim).filter(|s| !s.is_empty());
        let resolved_account = self.resolve_required_account(account_filter).await?;
        let handle = self.coordinator.get_active_client(&resolved_account)?;
        let profile = self
            .handle_client_error(&handle, handle.client.pull_user_profile(uid).await)
            .await?;
        Ok(UserProfileResponse { profile })
    }

    async fn set_user_alias(
        &self,
        user_id: &str,
        req: UpdateUserAliasRequest,
    ) -> Result<UpdateUserAliasResponse> {
        let uid = user_id.trim();
        if uid.is_empty() {
            return Err(LarkPortError::InvalidArgument(
                "user_id 不能为空".to_owned(),
            ));
        }
        if req.account_id.trim().is_empty() {
            return Err(LarkPortError::InvalidArgument(
                "account_id 不能为空".to_owned(),
            ));
        }
        let handle = self.coordinator.get_active_client(&req.account_id)?;
        self.handle_client_error(
            &handle,
            handle
                .client
                .set_user_alias(
                    uid,
                    &req.alias,
                    req.memo_text.as_deref(),
                    req.contact_token.as_deref(),
                )
                .await,
        )
        .await?;
        Ok(UpdateUserAliasResponse {
            ok: true,
            user_id: uid.to_owned(),
            alias: req.alias,
        })
    }

    async fn raw_rpc(&self, req: RawRpcRequest) -> Result<RawRpcResponse> {
        if req.command.trim().is_empty() {
            return Err(LarkPortError::InvalidArgument(
                "command 不能为空".to_owned(),
            ));
        }
        let handle = self.coordinator.get_active_client(&req.account_id)?;
        self.handle_client_error(
            &handle,
            handle.client.raw_rpc(&req.command, req.payload).await,
        )
        .await
    }
}

impl LarkPortCore {
    async fn qr_driver_import_cookie(
        &self,
        region: Region,
        cookie: &str,
    ) -> Result<AccountCredentials> {
        self.qr_manager.import_cookie(region, cookie).await
    }
}

fn validate_send_content(content: &SendContent) -> Result<()> {
    match content {
        SendContent::Text { text, .. } | SendContent::Markdown { text, .. } => {
            if text.is_empty() {
                return Err(LarkPortError::InvalidArgument(
                    "消息正文不能为空".to_owned(),
                ));
            }
        }
        SendContent::Image { media_key } => {
            if media_key.trim().is_empty() {
                return Err(LarkPortError::InvalidArgument(
                    "图片 media_key 不能为空".to_owned(),
                ));
            }
        }
        SendContent::File {
            media_key,
            filename,
            ..
        } => {
            if media_key.trim().is_empty() || filename.trim().is_empty() {
                return Err(LarkPortError::InvalidArgument(
                    "文件 media_key 和 filename 不能为空".to_owned(),
                ));
            }
        }
        SendContent::ShareUser { user_id } => {
            if user_id.trim().is_empty() {
                return Err(LarkPortError::InvalidArgument(
                    "分享名片的 user_id 不能为空".to_owned(),
                ));
            }
        }
    }
    Ok(())
}
