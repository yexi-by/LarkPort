use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use larkport_types::SendMessageResponse;
use tokio::sync::watch;

/// `Idempotency-Key` 去重缓存的默认 TTL（10 分钟）。
pub const DEFAULT_IDEMPOTENCY_TTL: Duration = Duration::from_secs(600);

#[derive(Clone, Debug)]
enum Entry {
    InFlight(watch::Receiver<Option<SendMessageResponse>>),
    Completed {
        response: SendMessageResponse,
        expires_at: Instant,
    },
}

/// 尝试获取幂等槽位的结果。
pub(crate) enum IdempotencySlot {
    /// 已有缓存响应（或刚完成的并发请求响应）可直接复用。
    Hit(SendMessageResponse),
    /// 当前调用方获得执行权，成功后必须调用 [`IdempotencyGuard::complete`]。
    Leader(IdempotencyGuard),
}

/// 基于内存的 10 分钟 TTL 幂等缓存，支持并发在途请求合并。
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
                let mut guard = self.entries.lock().expect("幂等缓存互斥锁已损坏");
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
                // 领航请求失败或未完成即被释放，重新循环检查或抢占执行权。
            }
        }
    }

    pub(crate) fn purge_account(&self, account_id: &str) {
        let mut guard = self.entries.lock().expect("幂等缓存互斥锁已损坏");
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
                .expect("幂等缓存互斥锁已损坏");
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
                .expect("幂等缓存互斥锁已损坏");
            if matches!(guard.get(&self.key), Some(Entry::InFlight(_))) {
                guard.remove(&self.key);
            }
            drop(self.tx.take());
        }
    }
}
