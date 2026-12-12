//! Redis Streams queue, event log, SSE fan-out hub, reclaimer and orphan reaper.
//!
//! Wire formats match the Go engine (`internal/queue`): stream entries carry
//! `submission_id` (plus an optional `expires_at`, unix ms, that Go ignores),
//! test data lives in the `ac:tests:<id>` hash and events in `ac:events:<id>:log`.

mod consumer;
mod enqueue;
mod events;
mod reaper;
mod reclaim;
mod stream;

pub use consumer::Delivery;
pub use enqueue::{JobSpec, TestData, TestSet};
pub use events::{SUBSCRIBER_BUFFER, Subscription};
pub use reclaim::{DLQ_STREAM, MAX_DELIVERIES, RECLAIM_MIN_IDLE};

use ae_core::Config;
use ae_core::model::Verdict;
use redis::aio::ConnectionManager;
use std::sync::Arc;
use std::sync::atomic::AtomicU64;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error("queue: redis: {0}")]
    Redis(#[from] redis::RedisError),
    #[error("queue: db: {0}")]
    Db(#[from] ae_db::Error),
    #[error("queue: {0}")]
    Corrupt(String),
    #[error("queue: crypto: {0}")]
    Crypto(String),
}

pub type Result<T> = std::result::Result<T, Error>;

/// Where an expired job's terminal state is recorded before its message is acked. It is a
/// constructor argument so a queue cannot drop an expired job without persisting the failure
/// (otherwise the orphan reaper would find the row still `queued` and re-enqueue it).
/// Production passes [`ae_db::Db`].
pub trait ExpiryStore: Send + Sync + 'static {
    /// Marks the job failed with `verdict`; `Ok(false)` when it already has a verdict.
    fn fail_expired<'a>(
        &'a self,
        job_id: &'a str,
        verdict: Verdict,
        message: &'a str,
    ) -> BoxFuture<'a, Result<bool>>;

    /// Whether the queue announces a recorded expiry as a VERDICT event. A store that
    /// records expiries somewhere other than the authoritative row (shadow mode) returns
    /// false so the production event log is never written.
    fn publishes_events(&self) -> bool {
        true
    }
}

pub type BoxFuture<'a, T> = std::pin::Pin<Box<dyn std::future::Future<Output = T> + Send + 'a>>;

impl ExpiryStore for ae_db::Db {
    fn fail_expired<'a>(
        &'a self,
        job_id: &'a str,
        verdict: Verdict,
        message: &'a str,
    ) -> BoxFuture<'a, Result<bool>> {
        Box::pin(async move { Ok(self.fail_submission(job_id, verdict, message).await?) })
    }
}

/// Handle to the queue. Cheap to clone; clones share connections, the hub and counters.
#[derive(Clone)]
pub struct Queue {
    client: redis::Client,
    conn: ConnectionManager,
    group: String,
    /// Stream position new consumer groups start from: `0` (all history) or `$` (new entries).
    group_start: &'static str,
    consumer: String,
    submit: String,
    run: String,
    bulk: String,
    legacy: String,
    submit_weight: usize,
    bulk_weight: usize,
    block: Duration,
    master_key: Option<Arc<[u8]>>,
    store: Arc<dyn ExpiryStore>,
    poisoned: Arc<AtomicU64>,
    /// Where poison messages go ([`DLQ_STREAM`] unless overridden).
    dlq: String,
    /// Weighted-round-robin position, shared by clones (see `tier_counts`).
    cursor: Arc<std::sync::atomic::AtomicUsize>,
    hub: Arc<tokio::sync::Mutex<Option<events::HubHandle>>>,
}

impl Queue {
    /// Reads a cached terminal submission JSON payload from Redis (`< 1ms` fast path).
    pub async fn get_cached_submission(&self, id: &str) -> Option<String> {
        let mut conn = self.conn.clone();
        let key = format!("ac:sub:v1:{id}");
        let mut cmd = redis::cmd("GET");
        cmd.arg(&key);
        let op = cmd.query_async::<Option<String>>(&mut conn);
        tokio::time::timeout(Duration::from_millis(150), op)
            .await
            .ok()
            .and_then(std::result::Result::ok)
            .flatten()
    }

    /// Caches a terminal submission JSON payload in Redis for 300 seconds.
    pub async fn set_cached_submission(&self, id: &str, json: &str) {
        let mut conn = self.conn.clone();
        let key = format!("ac:sub:v1:{id}");
        let mut cmd = redis::cmd("SET");
        cmd.arg(&key).arg(json).arg("EX").arg(300);
        let op = cmd.query_async::<()>(&mut conn);
        let _ = tokio::time::timeout(Duration::from_millis(150), op).await;
    }

    /// Connects to `AC_REDIS_ADDR` (with `AC_REDIS_PASSWORD` when set) and idempotently
    /// creates the consumer group on the submit, run and bulk streams.
    ///
    /// # Errors
    /// Fails when Redis is unreachable or a group cannot be created.
    pub async fn connect(cfg: &Config, store: Arc<dyn ExpiryStore>) -> Result<Queue> {
        Self::connect_from(cfg, store, "0").await
    }

    /// Like [`Queue::connect`], but a group that does not exist yet starts at the stream's tail
    /// (`$`) instead of replaying the retained history. For a shadow consumer joining a busy stream.
    ///
    /// # Errors
    /// Fails when Redis is unreachable or a group cannot be created.
    pub async fn connect_at_tail(cfg: &Config, store: Arc<dyn ExpiryStore>) -> Result<Queue> {
        Self::connect_from(cfg, store, "$").await
    }

    async fn connect_from(
        cfg: &Config,
        store: Arc<dyn ExpiryStore>,
        group_start: &'static str,
    ) -> Result<Queue> {
        let url = cfg.redis_url();
        let client = redis::Client::open(url)?;
        let conn = client.get_connection_manager().await?;
        let host = std::env::var("HOSTNAME").unwrap_or_else(|_| "engine".to_owned());
        let q = Queue {
            client,
            conn,
            group: cfg.consumer_group.clone(),
            group_start,
            consumer: format!("{host}-{}", std::process::id()),
            submit: cfg.submit_stream_name.clone(),
            run: cfg.run_stream_name.clone(),
            bulk: cfg.bulk_stream_name.clone(),
            legacy: cfg.stream_name.clone(),
            // Go's NewTieredConsumer: non-positive weights fall back to 3 and 1.
            submit_weight: if cfg.submit_weight == 0 {
                3
            } else {
                cfg.submit_weight as usize
            },
            bulk_weight: if cfg.bulk_weight == 0 {
                1
            } else {
                cfg.bulk_weight as usize
            },
            block: if cfg.block_read_timeout.is_zero() {
                Duration::from_millis(500)
            } else {
                cfg.block_read_timeout
            },
            master_key: cfg.webhook_master_key.as_deref().map(Arc::from),
            store,
            poisoned: Arc::new(AtomicU64::new(0)),
            dlq: DLQ_STREAM.to_owned(),
            cursor: Arc::default(),
            hub: Arc::new(tokio::sync::Mutex::new(None)),
        };
        for s in q.streams() {
            q.create_group(s).await?;
        }
        Ok(q)
    }

    /// Dead-letters poison messages to `stream` instead of [`DLQ_STREAM`].
    #[must_use]
    pub fn with_dead_letter_stream(mut self, stream: &str) -> Self {
        stream.clone_into(&mut self.dlq);
        self
    }

    /// Consumer name used for `XREADGROUP` (`$HOSTNAME-<pid>`).
    #[must_use]
    pub fn consumer_name(&self) -> &str {
        &self.consumer
    }

    /// Configured (non-empty) submit, run and bulk stream names, in weighted-read order.
    #[must_use]
    pub fn streams(&self) -> Vec<&str> {
        [&self.submit, &self.run, &self.bulk]
            .into_iter()
            .map(String::as_str)
            .filter(|s| !s.is_empty())
            .collect()
    }

    #[must_use]
    pub fn run_stream(&self) -> &str {
        &self.run
    }

    /// Contest-priority stream (`AC_SUBMIT_STREAM`).
    #[must_use]
    pub fn submit_stream(&self) -> &str {
        &self.submit
    }

    /// Batch-priority stream (`AC_BULK_STREAM`); empty when not configured.
    #[must_use]
    pub fn bulk_stream(&self) -> &str {
        &self.bulk
    }

    /// `PING`.
    ///
    /// # Errors
    /// Fails when Redis does not answer.
    pub async fn ping(&self) -> Result<()> {
        redis::cmd("PING")
            .query_async::<()>(&mut self.conn.clone())
            .await?;
        Ok(())
    }

    /// Clone of the shared Redis connection (compile-cache L2, rate limits, etc.).
    #[must_use]
    pub fn redis_conn(&self) -> ConnectionManager {
        self.conn.clone()
    }

    /// Messages dead-lettered by the reclaimer since start.
    #[must_use]
    pub fn poisoned(&self) -> u64 {
        self.poisoned.load(std::sync::atomic::Ordering::Relaxed)
    }

    /// Dead-letter stream name ([`DLQ_STREAM`] unless overridden).
    #[must_use]
    pub fn dlq_stream(&self) -> &str {
        &self.dlq
    }

    /// `XLEN` of the dead-letter stream (0 when the key is absent).
    ///
    /// # Errors
    /// Fails on a Redis error.
    pub async fn dlq_depth(&self) -> Result<u64> {
        Ok(redis::cmd("XLEN")
            .arg(&self.dlq)
            .query_async(&mut self.conn.clone())
            .await?)
    }
}

pub(crate) fn now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| i64::try_from(d.as_millis()).unwrap_or(i64::MAX))
}

#[cfg(test)]
mod tests {}
