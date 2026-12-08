use std::collections::HashMap;
use std::sync::{Arc, Mutex, RwLock};
use std::time::Duration;

use chrono::Utc;
use larkport_types::{
    AccountStatus, ChatType, ChatterType, DeliveryMode, ErrorCode, FeishuAccountClient,
    InboundFeishuEvent, MessageRecalledData, NormalizedMessage, Region, Result, ThreadScope,
};
use tokio::sync::{Notify, mpsc, watch};
use tokio::task::JoinHandle;
use tracing::{debug, info, warn};

use crate::store::Store;

const CHATTER_CACHE_TTL_MS: i64 = 24 * 3600 * 1000;
const BACKFILL_RECENT_CHATS_LIMIT: usize = 50;
const INITIAL_BACKFILL_WINDOW: i64 = 50;
const BACKFILL_CHUNK_SIZE: i64 = 100;
const IN_FLIGHT_ECHO_WAIT: Duration = Duration::from_secs(2);

/// Timing knobs for supervisors, backfill, QR polling, and retention tasks.
#[derive(Debug, Clone, Copy)]
pub struct CoreTiming {
    pub initial_backoff: Duration,
    pub max_backoff: Duration,
    pub backfill_interval: Duration,
    pub qr_poll_interval: Duration,
    pub retention_interval: Duration,
}

impl CoreTiming {
    #[must_use]
    pub fn from_backfill_interval_sec(backfill_interval_sec: u64) -> Self {
        Self {
            initial_backoff: Duration::from_secs(2),
            max_backoff: Duration::from_secs(60),
            backfill_interval: Duration::from_secs(backfill_interval_sec.max(1)),
            qr_poll_interval: Duration::from_secs(2),
            retention_interval: Duration::from_secs(3600),
        }
    }
}

type InFlightKey = (String, String);
type InFlightMap = HashMap<InFlightKey, (usize, Arc<Notify>)>;

/// Tracks active in-flight outbound sends per `(account_id, chat_id)` so an inbound
/// WebSocket self-echo arriving milliseconds before the HTTP send response still
/// sees the registered `msg_id` fingerprint.
#[derive(Clone, Default, Debug)]
pub(crate) struct InFlightSends {
    active: Arc<Mutex<InFlightMap>>,
}

impl InFlightSends {
    pub(crate) fn begin(&self, account_id: &str, chat_id: &str) -> InFlightSendGuard {
        let key = (account_id.to_owned(), chat_id.to_owned());
        let mut guard = self.active.lock().expect("in-flight sends mutex poisoned");
        let entry = guard
            .entry(key.clone())
            .or_insert_with(|| (0, Arc::new(Notify::new())));
        entry.0 += 1;
        InFlightSendGuard {
            tracker: self.clone(),
            key,
        }
    }

    pub(crate) async fn wait_if_active(&self, account_id: &str, chat_id: &str) {
        let notify = {
            let guard = self.active.lock().expect("in-flight sends mutex poisoned");
            guard
                .get(&(account_id.to_owned(), chat_id.to_owned()))
                .filter(|(count, _)| *count > 0)
                .map(|(_, notify)| Arc::clone(notify))
        };
        if let Some(notify) = notify {
            let _ = tokio::time::timeout(IN_FLIGHT_ECHO_WAIT, notify.notified()).await;
        }
    }
}

pub(crate) struct InFlightSendGuard {
    tracker: InFlightSends,
    key: (String, String),
}

impl Drop for InFlightSendGuard {
    fn drop(&mut self) {
        let mut guard = self
            .tracker
            .active
            .lock()
            .expect("in-flight sends mutex poisoned");
        if let Some((count, notify)) = guard.get_mut(&self.key) {
            *count = count.saturating_sub(1);
            let notify = Arc::clone(notify);
            if *count == 0 {
                guard.remove(&self.key);
            }
            drop(guard);
            notify.notify_waiters();
        }
    }
}

/// Handle for a running (or stopped/auth-required) per-account supervisor.
pub(crate) struct AccountSupervisorHandle {
    pub(crate) account_id: String,
    pub(crate) region: Region,
    pub(crate) user_id: String,
    pub(crate) user_name: Option<String>,
    pub(crate) client: Arc<dyn FeishuAccountClient>,
    pub(crate) status: Arc<RwLock<AccountStatus>>,
    pub(crate) last_error: Arc<RwLock<Option<String>>>,
    shutdown_tx: watch::Sender<bool>,
    mark_deleted: Arc<std::sync::atomic::AtomicBool>,
    backfill_tx: mpsc::Sender<()>,
    join_handle: tokio::sync::Mutex<Option<JoinHandle<()>>>,
}

impl AccountSupervisorHandle {
    pub(crate) fn current_status(&self) -> AccountStatus {
        *self.status.read().expect("status lock poisoned")
    }

    pub(crate) fn current_last_error(&self) -> Option<String> {
        self.last_error.read().expect("last_error lock poisoned").clone()
    }

    pub(crate) fn trigger_backfill(&self) {
        let _ = self.backfill_tx.try_send(());
    }

    /// Signals the supervisor and its backfill task to stop and awaits completion.
    pub(crate) async fn stop(&self, deleting: bool) {
        if deleting {
            self.mark_deleted
                .store(true, std::sync::atomic::Ordering::SeqCst);
        }
        let _ = self.shutdown_tx.send(true);
        let handle = self.join_handle.lock().await.take();
        if let Some(handle) = handle {
            let _ = handle.await;
        }
    }
}

/// Parameters required to spawn a per-account supervisor loop.
pub(crate) struct SupervisorSpawnParams {
    pub(crate) account_id: String,
    pub(crate) region: Region,
    pub(crate) user_id: String,
    pub(crate) user_name: Option<String>,
    pub(crate) client: Arc<dyn FeishuAccountClient>,
    pub(crate) store: Store,
    pub(crate) in_flight_sends: InFlightSends,
    pub(crate) timing: CoreTiming,
}

/// Spawns the per-account supervisor loop (WS lifecycle + reconnect backoff + backfill engine).
pub(crate) fn spawn_account_supervisor(
    params: SupervisorSpawnParams,
) -> Arc<AccountSupervisorHandle> {
    let SupervisorSpawnParams {
        account_id,
        region,
        user_id,
        user_name,
        client,
        store,
        in_flight_sends,
        timing,
    } = params;
    let status = Arc::new(RwLock::new(AccountStatus::Connecting));
    let last_error = Arc::new(RwLock::new(None));
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let (backfill_tx, backfill_rx) = mpsc::channel(16);
    let mark_deleted = Arc::new(std::sync::atomic::AtomicBool::new(false));

    let ctx = SupervisorCtx {
        account_id: account_id.clone(),
        region,
        user_id: user_id.clone(),
        user_name: user_name.clone(),
        client: Arc::clone(&client),
        store,
        in_flight_sends,
        timing,
        status: Arc::clone(&status),
        last_error: Arc::clone(&last_error),
        mark_deleted: Arc::clone(&mark_deleted),
        backfill_tx: backfill_tx.clone(),
    };

    let join_handle = tokio::spawn(run_supervisor_loop(ctx, shutdown_rx, backfill_rx));

    Arc::new(AccountSupervisorHandle {
        account_id,
        region,
        user_id,
        user_name,
        client,
        status,
        last_error,
        shutdown_tx,
        mark_deleted,
        backfill_tx,
        join_handle: tokio::sync::Mutex::new(Some(join_handle)),
    })
}

#[derive(Clone)]
struct SupervisorCtx {
    account_id: String,
    region: Region,
    user_id: String,
    user_name: Option<String>,
    client: Arc<dyn FeishuAccountClient>,
    store: Store,
    in_flight_sends: InFlightSends,
    timing: CoreTiming,
    status: Arc<RwLock<AccountStatus>>,
    last_error: Arc<RwLock<Option<String>>>,
    mark_deleted: Arc<std::sync::atomic::AtomicBool>,
    backfill_tx: mpsc::Sender<()>,
}

impl SupervisorCtx {
    async fn set_status(&self, new_status: AccountStatus, reason: Option<String>) {
        if self.mark_deleted.load(std::sync::atomic::Ordering::SeqCst) {
            return;
        }
        *self.status.write().expect("status lock poisoned") = new_status;
        *self.last_error.write().expect("last_error lock poisoned") = reason.clone();
        if let Err(err) = self
            .store
            .set_account_status_and_emit(
                self.account_id.clone(),
                self.region,
                Some(self.user_id.clone()),
                self.user_name.clone(),
                new_status,
                reason,
            )
            .await
        {
            warn!(
                account_id = %self.account_id,
                error = %err,
                "failed to persist account status transition"
            );
        }
    }
}

async fn run_supervisor_loop(
    ctx: SupervisorCtx,
    mut shutdown_rx: watch::Receiver<bool>,
    mut backfill_rx: mpsc::Receiver<()>,
) {
    let (auth_expired_tx, mut auth_expired_rx) = watch::channel(false);
    let (backfill_stop_tx, mut backfill_stop_rx) = watch::channel(false);

    // Spawn dedicated backfill task for this account.
    let bf_ctx = ctx.clone();
    let bf_auth_tx = auth_expired_tx.clone();
    let backfill_task = tokio::spawn(async move {
        let mut interval = tokio::time::interval(bf_ctx.timing.backfill_interval);
        interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        // Consume the immediate tick; initial backfill is triggered on WS Running.
        interval.tick().await;

        loop {
            let triggered_manually = tokio::select! {
                _ = backfill_stop_rx.changed() => {
                    if *backfill_stop_rx.borrow() {
                        break;
                    }
                    continue;
                }
                msg = backfill_rx.recv() => {
                    if msg.is_none() {
                        break;
                    }
                    // Coalesce burst triggers.
                    while backfill_rx.try_recv().is_ok() {}
                    true
                }
                _ = interval.tick() => false,
            };

            let current = *bf_ctx.status.read().expect("status lock poisoned");
            if matches!(current, AccountStatus::AuthRequired | AccountStatus::Stopped) {
                continue;
            }
            if !triggered_manually && current != AccountStatus::Running {
                continue;
            }

            match run_backfill_once(&bf_ctx).await {
                Ok(ingested) => {
                    if ingested > 0 {
                        debug!(
                            account_id = %bf_ctx.account_id,
                            ingested,
                            "backfill cycle ingested gap messages"
                        );
                    }
                }
                Err(err) if err.code() == ErrorCode::AccountAuthExpired => {
                    warn!(
                        account_id = %bf_ctx.account_id,
                        error = %err,
                        "backfill detected expired account auth; halting supervisor"
                    );
                    bf_ctx
                        .set_status(AccountStatus::AuthRequired, Some(err.to_string()))
                        .await;
                    let _ = bf_auth_tx.send(true);
                    break;
                }
                Err(err) => {
                    warn!(
                        account_id = %bf_ctx.account_id,
                        error = %err,
                        "backfill cycle failed (will retry on next interval)"
                    );
                }
            }
        }
    });

    let mut attempt: u32 = 0;
    let mut backoff = ctx.timing.initial_backoff;

    loop {
        if *shutdown_rx.borrow() || *auth_expired_rx.borrow() {
            break;
        }

        let initial_state = if attempt == 0 {
            AccountStatus::Connecting
        } else {
            AccountStatus::Reconnecting
        };
        let keep_err = if attempt == 0 {
            None
        } else {
            ctx.last_error.read().expect("last_error lock poisoned").clone()
        };
        ctx.set_status(initial_state, keep_err).await;

        let (inbound_tx, mut inbound_rx) = mpsc::channel::<InboundFeishuEvent>(256);
        let (attempt_shutdown_tx, attempt_shutdown_rx) = watch::channel(false);
        let (attempt_done_tx, mut attempt_done_rx) = tokio::sync::oneshot::channel::<()>();

        // Forward either supervisor shutdown or auth-expired signal to this WS attempt.
        let mut fwd_shutdown = shutdown_rx.clone();
        let mut fwd_auth = auth_expired_rx.clone();
        let fwd_tx = attempt_shutdown_tx.clone();
        let shutdown_forwarder = tokio::spawn(async move {
            loop {
                if *fwd_shutdown.borrow() || *fwd_auth.borrow() {
                    let _ = fwd_tx.send(true);
                    break;
                }
                tokio::select! {
                    res = fwd_shutdown.changed() => {
                        if res.is_err() || *fwd_shutdown.borrow() {
                            let _ = fwd_tx.send(true);
                            break;
                        }
                    }
                    res = fwd_auth.changed() => {
                        if res.is_err() || *fwd_auth.borrow() {
                            let _ = fwd_tx.send(true);
                            break;
                        }
                    }
                }
            }
        });

        let became_running = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let saw_auth_required = Arc::new(std::sync::atomic::AtomicBool::new(false));

        let consumer_ctx = ctx.clone();
        let consumer_running = Arc::clone(&became_running);
        let consumer_auth_flag = Arc::clone(&saw_auth_required);
        let consumer_auth_tx = auth_expired_tx.clone();

        let consumer_task = tokio::spawn(async move {
            loop {
                tokio::select! {
                    biased;
                    maybe_event = inbound_rx.recv() => {
                        match maybe_event {
                            Some(event) => {
                                handle_inbound_event(
                                    &consumer_ctx,
                                    &consumer_running,
                                    &consumer_auth_flag,
                                    &consumer_auth_tx,
                                    event,
                                )
                                .await;
                            }
                            None => break,
                        }
                    }
                    _ = &mut attempt_done_rx => {
                        while let Ok(event) = inbound_rx.try_recv() {
                            handle_inbound_event(
                                &consumer_ctx,
                                &consumer_running,
                                &consumer_auth_flag,
                                &consumer_auth_tx,
                                event,
                            )
                            .await;
                        }
                        break;
                    }
                }
            }
        });

        let run_res = ctx
            .client
            .connect_and_run(inbound_tx, attempt_shutdown_rx)
            .await;

        let _ = attempt_done_tx.send(());
        shutdown_forwarder.abort();
        let _ = consumer_task.await;

        if *shutdown_rx.borrow() {
            if !ctx.mark_deleted.load(std::sync::atomic::Ordering::SeqCst) {
                ctx.set_status(AccountStatus::Stopped, None).await;
            }
            break;
        }

        if saw_auth_required.load(std::sync::atomic::Ordering::SeqCst)
            || *auth_expired_rx.borrow()
        {
            info!(
                account_id = %ctx.account_id,
                "account transitioned to auth_required; stopping retries"
            );
            break;
        }

        if let Err(err) = run_res {
            if err.code() == ErrorCode::AccountAuthExpired {
                warn!(
                    account_id = %ctx.account_id,
                    error = %err,
                    "account auth expired; emitting auth_required and stopping retries"
                );
                ctx.set_status(AccountStatus::AuthRequired, Some(err.to_string()))
                    .await;
                let _ = auth_expired_tx.send(true);
                break;
            }

            if became_running.load(std::sync::atomic::Ordering::SeqCst) {
                backoff = ctx.timing.initial_backoff;
            }
            warn!(
                account_id = %ctx.account_id,
                error = %err,
                backoff_ms = backoff.as_millis() as u64,
                "account connection error; scheduling reconnect"
            );
            ctx.set_status(AccountStatus::Reconnecting, Some(err.to_string()))
                .await;
        } else {
            if became_running.load(std::sync::atomic::Ordering::SeqCst) {
                backoff = ctx.timing.initial_backoff;
            }
            let msg = "websocket stream closed unexpectedly".to_owned();
            warn!(
                account_id = %ctx.account_id,
                backoff_ms = backoff.as_millis() as u64,
                "{msg}; scheduling reconnect"
            );
            ctx.set_status(AccountStatus::Reconnecting, Some(msg))
                .await;
        }

        tokio::select! {
            _ = tokio::time::sleep(backoff) => {}
            _ = shutdown_rx.changed() => {
                if *shutdown_rx.borrow() {
                    if !ctx.mark_deleted.load(std::sync::atomic::Ordering::SeqCst) {
                        ctx.set_status(AccountStatus::Stopped, None).await;
                    }
                    break;
                }
            }
            _ = auth_expired_rx.changed() => {
                if *auth_expired_rx.borrow() {
                    break;
                }
            }
        }

        backoff = (backoff.saturating_mul(2)).min(ctx.timing.max_backoff);
        attempt = attempt.saturating_add(1);
    }

    let _ = backfill_stop_tx.send(true);
    let _ = backfill_task.await;
}

async fn handle_inbound_event(
    consumer_ctx: &SupervisorCtx,
    consumer_running: &std::sync::atomic::AtomicBool,
    consumer_auth_flag: &std::sync::atomic::AtomicBool,
    consumer_auth_tx: &watch::Sender<bool>,
    event: InboundFeishuEvent,
) {
    match event {
        InboundFeishuEvent::StatusChanged { status, reason } => {
            consumer_ctx.set_status(status, reason).await;
            if status == AccountStatus::Running {
                consumer_running.store(true, std::sync::atomic::Ordering::SeqCst);
                let _ = consumer_ctx.backfill_tx.try_send(());
            } else if status == AccountStatus::AuthRequired {
                consumer_auth_flag.store(true, std::sync::atomic::Ordering::SeqCst);
                let _ = consumer_auth_tx.send(true);
            }
        }
        InboundFeishuEvent::Messages { messages, mode } => {
            let cur = *consumer_ctx.status.read().expect("status lock poisoned");
            if matches!(cur, AccountStatus::Connecting | AccountStatus::Reconnecting) {
                consumer_ctx.set_status(AccountStatus::Running, None).await;
                consumer_running.store(true, std::sync::atomic::Ordering::SeqCst);
                let _ = consumer_ctx.backfill_tx.try_send(());
            }
            for msg in messages {
                if let Err(err) = enrich_and_ingest_message(
                    &consumer_ctx.store,
                    consumer_ctx.client.as_ref(),
                    &consumer_ctx.in_flight_sends,
                    &consumer_ctx.account_id,
                    consumer_ctx.region,
                    &consumer_ctx.user_id,
                    mode,
                    msg,
                )
                .await
                {
                    warn!(
                        account_id = %consumer_ctx.account_id,
                        error = %err,
                        "failed to ingest inbound message"
                    );
                }
            }
        }
        InboundFeishuEvent::MessageRecalled {
            chat_id,
            msg_id,
            operator_id,
            recalled_at,
        } => {
            if let Err(err) = consumer_ctx
                .store
                .emit_message_recalled(
                    &consumer_ctx.account_id,
                    consumer_ctx.region,
                    MessageRecalledData {
                        chat_id,
                        msg_id,
                        operator_id,
                        recalled_at,
                    },
                )
                .await
            {
                warn!(
                    account_id = %consumer_ctx.account_id,
                    error = %err,
                    "failed to persist message.recalled event"
                );
            }
        }
    }
}

/// Runs one read-only backfill gap-fill sweep for an account.
async fn run_backfill_once(ctx: &SupervisorCtx) -> Result<usize> {
    let mut recent_chats = ctx
        .client
        .pull_recent_chats(BACKFILL_RECENT_CHATS_LIMIT)
        .await?;
    if recent_chats.is_empty() {
        return Ok(0);
    }

    // If any recent chat omitted `last_position`, try enriching via `pull_chats_by_ids`.
    let zero_pos_ids: Vec<String> = recent_chats
        .iter()
        .filter(|c| c.last_position <= 0)
        .map(|c| c.summary.chat_id.clone())
        .collect();
    if !zero_pos_ids.is_empty()
        && let Ok(details) = ctx.client.pull_chats_by_ids(&zero_pos_ids).await
    {
        let detail_map: HashMap<String, _> = details
            .into_iter()
            .map(|d| (d.summary.chat_id.clone(), d))
            .collect();
        for chat in &mut recent_chats {
            if let Some(d) = detail_map.get(&chat.summary.chat_id) {
                if d.last_position > chat.last_position {
                    chat.last_position = d.last_position;
                }
                if chat.summary.name.is_none() {
                    chat.summary.name = d.summary.name.clone();
                }
                if chat.summary.chat_type == ChatType::Unknown {
                    chat.summary.chat_type = d.summary.chat_type;
                }
                chat.summary.is_thread_chat |= d.summary.is_thread_chat;
                chat.summary.is_self_chat |= d.summary.is_self_chat;
            }
        }
    }

    let mut total_ingested = 0usize;

    for chat in recent_chats {
        let chat_id = chat.summary.chat_id.clone();
        let existing = ctx.store.get_chat(Some(&ctx.account_id), &chat_id).await?;
        ctx.store
            .upsert_chat_metadata(&ctx.account_id, &chat)
            .await?;

        let remote_pos = chat.last_position;
        if remote_pos <= 0 {
            continue;
        }

        let start_pos = match existing {
            Some((_, local_chat)) => {
                if remote_pos <= local_chat.last_position {
                    continue;
                }
                local_chat.last_position + 1
            }
            None => (remote_pos - INITIAL_BACKFILL_WINDOW + 1).max(1),
        };

        let mut cursor = start_pos;
        while cursor <= remote_pos {
            let chunk_end = (cursor + BACKFILL_CHUNK_SIZE - 1).min(remote_pos);
            let mut msgs = ctx
                .client
                .pull_messages_by_positions(&chat_id, cursor, chunk_end)
                .await?;
            msgs.sort_by_key(|m| (m.position.unwrap_or(0), m.created_at.timestamp_millis()));

            for msg in msgs {
                if enrich_and_ingest_message(
                    &ctx.store,
                    ctx.client.as_ref(),
                    &ctx.in_flight_sends,
                    &ctx.account_id,
                    ctx.region,
                    &ctx.user_id,
                    DeliveryMode::Backfill,
                    msg,
                )
                .await?
                .is_some()
                {
                    total_ingested += 1;
                }
            }

            ctx.store
                .advance_chat_last_position(&ctx.account_id, &chat_id, chunk_end)
                .await?;
            cursor = chunk_end + 1;
        }
    }

    Ok(total_ingested)
}

/// Enriches a message (sender chatter info, chat metadata, mentions, thread scope/anchor)
/// without performing anti-loop check or emitting an event (used for history/on-demand archive).
pub(crate) async fn enrich_message_metadata(
    store: &Store,
    client: &dyn FeishuAccountClient,
    account_id: &str,
    self_user_id: &str,
    mut msg: NormalizedMessage,
) -> NormalizedMessage {
    // 1. Self & mention flags
    if !self_user_id.is_empty() && msg.sender.user_id == self_user_id {
        msg.sender.is_self = true;
    }
    for mention in &mut msg.content.mentions {
        if !self_user_id.is_empty() && mention.user_id == self_user_id {
            mention.is_me = true;
            msg.flags.at_me = true;
        }
    }

    // 2. Sender enrichment (`chatters` cache -> upstream `pull_chatters_by_ids` fallback)
    if !msg.sender.user_id.is_empty() {
        let now_ms = Utc::now().timestamp_millis();
        let cached = store
            .get_chatter(account_id, &msg.sender.user_id)
            .await
            .ok()
            .flatten();

        let needs_fetch = match &cached {
            None => true,
            Some((info, cached_at)) => {
                now_ms.saturating_sub(*cached_at) >= CHATTER_CACHE_TTL_MS
                    || info.chatter_type == ChatterType::Unknown
            }
        };

        let resolved_chatter = if needs_fetch {
            match client
                .pull_chatters_by_ids(std::slice::from_ref(&msg.sender.user_id))
                .await
            {
                Ok(chatters) if !chatters.is_empty() => {
                    let _ = store.upsert_chatters(account_id, &chatters).await;
                    chatters
                        .into_iter()
                        .find(|c| c.chatter_id == msg.sender.user_id)
                        .or_else(|| cached.map(|(info, _)| info))
                }
                _ => cached.map(|(info, _)| info),
            }
        } else {
            cached.map(|(info, _)| info)
        };

        if let Some(chatter) = resolved_chatter {
            if chatter.name.is_some() {
                msg.sender.name = chatter.name;
            }
            if chatter.chatter_type != ChatterType::Unknown {
                msg.sender.chatter_type = chatter.chatter_type;
            }
        }
    }

    // 3. Chat metadata enrichment (`chats` cache -> upstream `pull_chats_by_ids` fallback)
    if !msg.chat.chat_id.is_empty() {
        let cached = store
            .get_chat(Some(account_id), &msg.chat.chat_id)
            .await
            .ok()
            .flatten()
            .map(|(_, detail)| detail);

        let needs_fetch = match &cached {
            None => true,
            Some(detail) => {
                detail.summary.chat_type == ChatType::Unknown
                    || (detail.summary.chat_type != ChatType::P2p && detail.summary.name.is_none())
            }
        };

        let resolved_chat = if needs_fetch {
            match client
                .pull_chats_by_ids(std::slice::from_ref(&msg.chat.chat_id))
                .await
            {
                Ok(chats) if !chats.is_empty() => {
                    let found = chats
                        .into_iter()
                        .find(|c| c.summary.chat_id == msg.chat.chat_id);
                    if let Some(ref detail) = found {
                        let _ = store.upsert_chat_metadata(account_id, detail).await;
                    }
                    found.or(cached)
                }
                _ => cached,
            }
        } else {
            cached
        };

        if let Some(detail) = resolved_chat {
            if detail.summary.chat_type != ChatType::Unknown {
                msg.chat.chat_type = detail.summary.chat_type;
            }
            msg.chat.is_thread_chat |= detail.summary.is_thread_chat
                || detail.summary.chat_type == ChatType::TopicGroup;
            msg.chat.is_self_chat |= detail.summary.is_self_chat;
            if detail.summary.name.is_some() {
                msg.chat.name = detail.summary.name;
            }
        }
    }

    // 4. Thread scope & reply_anchor normalization
    normalize_thread_info(&mut msg);

    msg
}

/// Full inbound pipeline: enrich sender & chat + thread anchor + anti-loop check + atomic persist & broadcast.
#[allow(clippy::too_many_arguments)]
pub(crate) async fn enrich_and_ingest_message(
    store: &Store,
    client: &dyn FeishuAccountClient,
    in_flight_sends: &InFlightSends,
    account_id: &str,
    region: Region,
    self_user_id: &str,
    mode: DeliveryMode,
    msg: NormalizedMessage,
) -> Result<Option<Arc<larkport_types::EventEnvelope>>> {
    let mut msg = enrich_message_metadata(store, client, account_id, self_user_id, msg).await;

    // Anti-loop check against `outbound_fingerprints` (with in-flight send coordination).
    if !msg.flags.sent_by_larkport {
        let mut matched = store
            .has_outbound_fingerprint(account_id, &msg.msg_id)
            .await?;
        if !matched && msg.sender.is_self {
            in_flight_sends
                .wait_if_active(account_id, &msg.chat.chat_id)
                .await;
            matched = store
                .has_outbound_fingerprint(account_id, &msg.msg_id)
                .await?;
        }
        if matched {
            msg.flags.sent_by_larkport = true;
        }
    }

    store
        .ingest_message_and_emit(account_id, region, mode, msg)
        .await
}

/// Normalizes `ThreadScope` and `reply_anchor` consistently across normal groups and topic groups.
pub(crate) fn normalize_thread_info(msg: &mut NormalizedMessage) {
    let root_id = msg
        .thread
        .root_id
        .as_deref()
        .filter(|s| !s.is_empty())
        .map(str::to_owned);
    let parent_id = msg
        .thread
        .parent_id
        .as_deref()
        .filter(|s| !s.is_empty())
        .map(str::to_owned);
    let existing_anchor = msg
        .thread
        .reply_anchor
        .as_deref()
        .filter(|s| !s.is_empty())
        .map(str::to_owned);

    msg.thread.root_id = root_id.clone();
    msg.thread.parent_id = parent_id;

    if msg.chat.is_thread_chat || msg.chat.chat_type == ChatType::TopicGroup {
        msg.chat.is_thread_chat = true;
        msg.thread.scope = ThreadScope::Topic;
        msg.thread.reply_anchor = root_id
            .or(existing_anchor)
            .or_else(|| Some(msg.msg_id.clone()));
    } else if let Some(root) = root_id {
        msg.thread.scope = ThreadScope::Topic;
        msg.thread.reply_anchor = Some(root);
    } else {
        msg.thread.scope = ThreadScope::Chat;
        msg.thread.reply_anchor = None;
    }
}
