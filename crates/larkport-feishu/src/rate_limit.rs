use std::time::Duration;

use rand::RngExt as _;
use tokio::sync::Mutex;
use tokio::time::Instant;

/// Token-bucket outbound rate limiter with randomized send jitter.
#[derive(Debug)]
pub struct SendRateLimiter {
    rate_per_min: u32,
    jitter_min_ms: u64,
    jitter_max_ms: u64,
    state: Mutex<BucketState>,
}

#[derive(Debug)]
struct BucketState {
    tokens: f64,
    capacity: f64,
    refill_per_sec: f64,
    last_refill: Instant,
}

impl SendRateLimiter {
    /// Creates a new rate limiter from `send_rate_limit_per_min` (`0` disables rate limiting)
    /// and `send_jitter_ms` `[min, max]`.
    #[must_use]
    pub fn new(rate_per_min: u32, jitter_ms: [u64; 2]) -> Self {
        let min_ms = jitter_ms[0].min(jitter_ms[1]);
        let max_ms = jitter_ms[0].max(jitter_ms[1]);
        let capacity = if rate_per_min == 0 {
            0.0
        } else {
            f64::from(rate_per_min).clamp(1.0, 5.0)
        };
        let refill_per_sec = f64::from(rate_per_min) / 60.0;

        Self {
            rate_per_min,
            jitter_min_ms: min_ms,
            jitter_max_ms: max_ms,
            state: Mutex::new(BucketState {
                tokens: capacity,
                capacity,
                refill_per_sec,
                last_refill: Instant::now(),
            }),
        }
    }

    /// Creates a rate limiter with explicit initial burst capacity (useful for testing).
    #[must_use]
    pub fn with_burst(rate_per_min: u32, burst: u32, jitter_ms: [u64; 2]) -> Self {
        let min_ms = jitter_ms[0].min(jitter_ms[1]);
        let max_ms = jitter_ms[0].max(jitter_ms[1]);
        let capacity = f64::from(burst.max(1));
        let refill_per_sec = f64::from(rate_per_min) / 60.0;

        Self {
            rate_per_min,
            jitter_min_ms: min_ms,
            jitter_max_ms: max_ms,
            state: Mutex::new(BucketState {
                tokens: capacity,
                capacity,
                refill_per_sec,
                last_refill: Instant::now(),
            }),
        }
    }

    /// Waits until a send token is available and then applies randomized jitter.
    pub async fn acquire(&self) {
        if self.rate_per_min > 0 {
            loop {
                let wait_dur = {
                    let mut guard = self.state.lock().await;
                    let now = Instant::now();
                    let elapsed = now.saturating_duration_since(guard.last_refill).as_secs_f64();
                    guard.tokens =
                        (guard.tokens + elapsed * guard.refill_per_sec).min(guard.capacity);
                    guard.last_refill = now;

                    if guard.tokens >= 1.0 {
                        guard.tokens -= 1.0;
                        None
                    } else {
                        let missing = 1.0 - guard.tokens;
                        let secs = missing / guard.refill_per_sec;
                        Some(Duration::from_secs_f64(secs.max(0.001)))
                    }
                };

                match wait_dur {
                    None => break,
                    Some(dur) => tokio::time::sleep(dur).await,
                }
            }
        }

        if self.jitter_max_ms > 0 {
            let jitter = if self.jitter_min_ms == self.jitter_max_ms {
                self.jitter_min_ms
            } else {
                let mut rng = rand::rng();
                rng.random_range(self.jitter_min_ms..=self.jitter_max_ms)
            };
            if jitter > 0 {
                tokio::time::sleep(Duration::from_millis(jitter)).await;
            }
        }
    }
}
