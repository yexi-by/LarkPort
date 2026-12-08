use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use larkport_types::SendMessageResponse;
use tokio::sync::watch;

/// Default TTL (10 minutes) for `Idempotency-Key` deduplication.
pub const DEFAULT_IDEMPOTENCY_TTL: Duration = Duration::from_secs(600);

#[derive(Clone, Debug)]
enum Entry {
    InFlight(watch::Receiver<Option<SendMessageResponse>>),
    Completed {
        response: SendMessageResponse,
        expires_at: Instant,
    },
}

/// Result of attempting to acquire an idempotency slot.
pub(crate) enum IdempotencySlot {
    /// A cached (or just-completed concurrent) response is immediately available.
    Hit(SendMessageResponse),
    /// This caller owns the request and must call [`IdempotencyGuard::complete`] on success.
    Leader(IdempotencyGuard),
}

/// In-memory 10-minute TTL idempotency cache with concurrent in-flight coalescing.
#[derive(Clone, Debug)]
pub(crate) struct IdempotencyCache {
    ttl: Duration,
    entries: Arc<Mutex<HashMap<(String, String), Entry>>>,
}

impl Default for IdempotencyCache {
    fn default() -> Self {
        Self::with_ttl(DEFAULT_IDEMPOTENCY_TTL)
    }
}

impl IdempotencyCache {
    pub(crate) fn with_ttl(ttl: Duration) -> Self {
        Self {
            ttl,
            entries: Arc::new(Mutex::new(HashMap::new())),
        }
    }

    pub(crate) async fn acquire(&self, account_id: &str, key: &str) -> IdempotencySlot {
        let map_key = (account_id.to_owned(), key.to_owned());

        loop {
            let wait_rx = {
                let mut guard = self.entries.lock().expect("idempotency mutex poisoned");
                let now = Instant::now();
                guard.retain(|_, v| match v {
                    Entry::Completed { expires_at, .. } => *expires_at > now,
                    Entry::InFlight(_) => true,
                });

                match guard.get(&map_key) {
                    Some(Entry::Completed { response, .. }) => {
                        return IdempotencySlot::Hit(response.clone());
                    }
                    Some(Entry::InFlight(rx)) => Some(rx.clone()),
                    None => {
                        let (tx, rx) = watch::channel(None);
                        guard.insert(map_key.clone(), Entry::InFlight(rx));
                        return IdempotencySlot::Leader(IdempotencyGuard {
                            cache: self.clone(),
                            key: map_key,
                            tx: Some(tx),
                            completed: false,
                        });
                    }
                }
            };

            if let Some(mut rx) = wait_rx {
                if let Some(resp) = rx.borrow().clone() {
                    return IdempotencySlot::Hit(resp);
                }
                if rx.changed().await.is_ok()
                    && let Some(resp) = rx.borrow().clone()
                {
                    return IdempotencySlot::Hit(resp);
                }
                // Leader failed or dropped without completing; loop to re-check/acquire.
            }
        }
    }

    pub(crate) fn purge_account(&self, account_id: &str) {
        let mut guard = self.entries.lock().expect("idempotency mutex poisoned");
        guard.retain(|(aid, _), _| aid != account_id);
    }
}

pub(crate) struct IdempotencyGuard {
    cache: IdempotencyCache,
    key: (String, String),
    tx: Option<watch::Sender<Option<SendMessageResponse>>>,
    completed: bool,
}

impl IdempotencyGuard {
    pub(crate) fn complete(mut self, response: SendMessageResponse) {
        let expires_at = Instant::now() + self.cache.ttl;
        {
            let mut guard = self
                .cache
                .entries
                .lock()
                .expect("idempotency mutex poisoned");
            guard.insert(
                self.key.clone(),
                Entry::Completed {
                    response: response.clone(),
                    expires_at,
                },
            );
        }
        if let Some(tx) = self.tx.take() {
            let _ = tx.send(Some(response));
        }
        self.completed = true;
    }
}

impl Drop for IdempotencyGuard {
    fn drop(&mut self) {
        if !self.completed {
            let mut guard = self
                .cache
                .entries
                .lock()
                .expect("idempotency mutex poisoned");
            if matches!(guard.get(&self.key), Some(Entry::InFlight(_))) {
                guard.remove(&self.key);
            }
            drop(self.tx.take());
        }
    }
}
