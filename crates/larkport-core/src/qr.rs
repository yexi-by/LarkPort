use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use async_trait::async_trait;
use larkport_types::{
    AccountCredentials, AccountSummary, ErrorCode, LarkPortError, QrLoginDriver, QrLoginPollOutcome,
    QrLoginPollResponse, QrLoginSessionHandle, QrLoginStartRequest, QrLoginStartResponse,
    QrLoginStatus, Result,
};
use tokio::sync::{Notify, watch};
use tokio::task::JoinHandle;
use tracing::warn;

use crate::credentials::validate_account_id;

const MAX_LONG_POLL_SEC: u64 = 60;
const FINISHED_SESSION_RETENTION: Duration = Duration::from_secs(600);

/// Callback bridge invoked by [`QrSessionManager`] once upstream confirms a QR login.
#[async_trait]
pub(crate) trait AccountActivator: Send + Sync {
    async fn activate_credentials(
        &self,
        account_id: &str,
        credentials: AccountCredentials,
    ) -> Result<AccountSummary>;
}

#[derive(Debug, Clone)]
struct QrSessionSnapshot {
    status: QrLoginStatus,
    account: Option<AccountSummary>,
    message: Option<String>,
    terminal_error: Option<(ErrorCode, String)>,
    finished_at: Option<Instant>,
}

struct QrSessionEntry {
    account_id: String,
    state_rx: watch::Receiver<QrSessionSnapshot>,
    poll_now: Arc<Notify>,
    cancel_tx: watch::Sender<bool>,
    task: tokio::sync::Mutex<Option<JoinHandle<()>>>,
}

/// Manages active remote QR login sessions, background polling, and long-poll waiters.
pub(crate) struct QrSessionManager {
    driver: Arc<dyn QrLoginDriver>,
    poll_interval: Duration,
    sessions: Mutex<HashMap<String, Arc<QrSessionEntry>>>,
}

impl QrSessionManager {
    pub(crate) fn new(driver: Arc<dyn QrLoginDriver>, poll_interval: Duration) -> Self {
        Self {
            driver,
            poll_interval,
            sessions: Mutex::new(HashMap::new()),
        }
    }

    pub(crate) async fn start(
        &self,
        account_id: &str,
        req: QrLoginStartRequest,
        activator: Arc<dyn AccountActivator>,
    ) -> Result<QrLoginStartResponse> {
        validate_account_id(account_id)?;

        let handle = self.driver.start_qr_login(req.region).await?;
        let response = QrLoginStartResponse {
            session_id: handle.session_id.clone(),
            qr_content: handle.qr_content.clone(),
            expires_in: handle.expires_in,
        };

        // Cancel any previous non-terminal session for the same account alias.
        self.cancel_account_sessions(account_id);

        let initial_snapshot = QrSessionSnapshot {
            status: QrLoginStatus::Waiting,
            account: None,
            message: None,
            terminal_error: None,
            finished_at: None,
        };
        let (state_tx, state_rx) = watch::channel(initial_snapshot);
        let (cancel_tx, cancel_rx) = watch::channel(false);
        let poll_now = Arc::new(Notify::new());

        let task = tokio::spawn(run_qr_poller(
            account_id.to_owned(),
            handle.clone(),
            Arc::clone(&self.driver),
            activator,
            self.poll_interval,
            state_tx,
            Arc::clone(&poll_now),
            cancel_rx,
        ));

        let entry = Arc::new(QrSessionEntry {
            account_id: account_id.to_owned(),
            state_rx,
            poll_now,
            cancel_tx,
            task: tokio::sync::Mutex::new(Some(task)),
        });

        let mut guard = self.sessions.lock().expect("qr sessions mutex poisoned");
        prune_old_sessions(&mut guard);
        guard.insert(handle.session_id, entry);

        Ok(response)
    }

    pub(crate) async fn poll(
        &self,
        account_id: &str,
        session_id: &str,
        wait_sec: Option<u64>,
    ) -> Result<QrLoginPollResponse> {
        let entry = {
            let guard = self.sessions.lock().expect("qr sessions mutex poisoned");
            guard
                .get(session_id)
                .filter(|e| e.account_id == account_id)
                .cloned()
        }
        .ok_or_else(|| {
            LarkPortError::NotFound(format!(
                "QR login session '{session_id}' not found for account '{account_id}'"
            ))
        })?;

        // Wake the background poller immediately on first poll.
        entry.poll_now.notify_one();

        let mut rx = entry.state_rx.clone();
        let initial = rx.borrow().clone();
        if initial.terminal_error.is_some() || initial.status.is_terminal() {
            return snapshot_to_result(session_id, initial);
        }

        let wait_secs = wait_sec.unwrap_or(0).min(MAX_LONG_POLL_SEC);
        if wait_secs > 0 {
            let initial_status = initial.status;
            let wait_fut = async {
                loop {
                    if rx.changed().await.is_err() {
                        break;
                    }
                    let current = rx.borrow().clone();
                    if current.terminal_error.is_some()
                        || current.status.is_terminal()
                        || current.status != initial_status
                    {
                        break;
                    }
                }
            };
            let _ = tokio::time::timeout(Duration::from_secs(wait_secs), wait_fut).await;
        }

        let latest = rx.borrow().clone();
        snapshot_to_result(session_id, latest)
    }

    pub(crate) async fn import_cookie(
        &self,
        region: larkport_types::Region,
        cookie: &str,
    ) -> Result<AccountCredentials> {
        self.driver.import_cookie(region, cookie).await
    }

    pub(crate) fn cancel_account_sessions(&self, account_id: &str) {
        let guard = self.sessions.lock().expect("qr sessions mutex poisoned");
        for entry in guard.values() {
            if entry.account_id == account_id {
                let _ = entry.cancel_tx.send(true);
            }
        }
    }

    pub(crate) async fn shutdown_all(&self) {
        let entries: Vec<Arc<QrSessionEntry>> = {
            let mut guard = self.sessions.lock().expect("qr sessions mutex poisoned");
            guard.drain().map(|(_, v)| v).collect()
        };
        for entry in entries {
            let _ = entry.cancel_tx.send(true);
            let handle = entry.task.lock().await.take();
            if let Some(handle) = handle {
                let _ = handle.await;
            }
        }
    }
}

#[allow(clippy::too_many_arguments)]
async fn run_qr_poller(
    account_id: String,
    handle: QrLoginSessionHandle,
    driver: Arc<dyn QrLoginDriver>,
    activator: Arc<dyn AccountActivator>,
    poll_interval: Duration,
    state_tx: watch::Sender<QrSessionSnapshot>,
    poll_now: Arc<Notify>,
    mut cancel_rx: watch::Receiver<bool>,
) {
    let deadline = Instant::now() + Duration::from_secs(handle.expires_in.max(1));

    // Wait briefly until first poll_qr_login call or one poll_interval elapses.
    let first_wait = poll_interval.min(deadline.saturating_duration_since(Instant::now()));
    tokio::select! {
        _ = poll_now.notified() => {}
        _ = tokio::time::sleep(first_wait) => {}
        _ = cancel_rx.changed() => {
            if *cancel_rx.borrow() {
                set_terminal(&state_tx, QrLoginStatus::Canceled, None, Some("canceled".to_owned()), None);
                return;
            }
        }
    }

    loop {
        if *cancel_rx.borrow() {
            set_terminal(
                &state_tx,
                QrLoginStatus::Canceled,
                None,
                Some("canceled".to_owned()),
                None,
            );
            return;
        }
        if Instant::now() >= deadline {
            set_terminal(
                &state_tx,
                QrLoginStatus::Expired,
                None,
                Some("QR login session expired".to_owned()),
                None,
            );
            return;
        }

        match driver.poll_qr_login(&handle).await {
            Ok(QrLoginPollOutcome::Pending(status)) => {
                if status.is_terminal() {
                    set_terminal(&state_tx, status, None, None, None);
                    return;
                }
                state_tx.send_if_modified(|snap| {
                    if snap.status != status {
                        snap.status = status;
                        true
                    } else {
                        false
                    }
                });
            }
            Ok(QrLoginPollOutcome::Confirmed(creds)) => {
                match activator.activate_credentials(&account_id, *creds).await {
                    Ok(summary) => {
                        set_terminal(&state_tx, QrLoginStatus::Confirmed, Some(summary), None, None);
                    }
                    Err(err) => {
                        let code = err.code();
                        let msg = err.to_string();
                        set_terminal(
                            &state_tx,
                            QrLoginStatus::Canceled,
                            None,
                            Some(msg.clone()),
                            Some((code, msg)),
                        );
                    }
                }
                return;
            }
            Err(err) => {
                if err.is_retryable() {
                    warn!(
                        account_id = %account_id,
                        session_id = %handle.session_id,
                        error = %err,
                        "transient QR poll error; retrying"
                    );
                } else {
                    let code = err.code();
                    let msg = err.to_string();
                    set_terminal(
                        &state_tx,
                        QrLoginStatus::Canceled,
                        None,
                        Some(msg.clone()),
                        Some((code, msg)),
                    );
                    return;
                }
            }
        }

        let remaining = deadline.saturating_duration_since(Instant::now());
        if remaining.is_zero() {
            set_terminal(
                &state_tx,
                QrLoginStatus::Expired,
                None,
                Some("QR login session expired".to_owned()),
                None,
            );
            return;
        }

        let sleep_dur = poll_interval.min(remaining);
        tokio::select! {
            _ = tokio::time::sleep(sleep_dur) => {}
            _ = cancel_rx.changed() => {
                if *cancel_rx.borrow() {
                    set_terminal(&state_tx, QrLoginStatus::Canceled, None, Some("canceled".to_owned()), None);
                    return;
                }
            }
        }
    }
}

fn set_terminal(
    tx: &watch::Sender<QrSessionSnapshot>,
    status: QrLoginStatus,
    account: Option<AccountSummary>,
    message: Option<String>,
    terminal_error: Option<(ErrorCode, String)>,
) {
    let _ = tx.send(QrSessionSnapshot {
        status,
        account,
        message,
        terminal_error,
        finished_at: Some(Instant::now()),
    });
}

fn snapshot_to_result(session_id: &str, snap: QrSessionSnapshot) -> Result<QrLoginPollResponse> {
    if let Some((code, msg)) = snap.terminal_error {
        return Err(error_from_code(code, msg));
    }
    Ok(QrLoginPollResponse {
        session_id: session_id.to_owned(),
        status: snap.status,
        account: snap.account,
        message: snap.message,
    })
}

fn error_from_code(code: ErrorCode, msg: String) -> LarkPortError {
    match code {
        ErrorCode::Unauthorized => LarkPortError::Unauthorized(msg),
        ErrorCode::Forbidden => LarkPortError::Forbidden(msg),
        ErrorCode::InvalidArgument => LarkPortError::InvalidArgument(msg),
        ErrorCode::NotFound => LarkPortError::NotFound(msg),
        ErrorCode::AccountNotFound => LarkPortError::AccountNotFound(msg),
        ErrorCode::AccountAuthExpired => LarkPortError::AccountAuthExpired {
            account_id: String::new(),
            reason: msg,
        },
        ErrorCode::Conflict => LarkPortError::Conflict(msg),
        ErrorCode::RateLimited => LarkPortError::RateLimited {
            message: msg,
            retry_after_ms: None,
        },
        ErrorCode::UpstreamError => LarkPortError::Upstream {
            message: msg,
            retryable: false,
        },
        ErrorCode::InternalError => LarkPortError::Internal(msg),
    }
}

fn prune_old_sessions(sessions: &mut HashMap<String, Arc<QrSessionEntry>>) {
    let now = Instant::now();
    sessions.retain(|_, entry| match entry.state_rx.borrow().finished_at {
        Some(t) => now.saturating_duration_since(t) < FINISHED_SESSION_RETENTION,
        None => true,
    });
}
