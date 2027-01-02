use crate::{Queue, Result};
use ae_db::Db;
use std::time::Duration;
use tokio::task::JoinHandle;

/// Go's `reapOrphans` ticker.
pub const REAP_INTERVAL: Duration = Duration::from_secs(60);
const DISPATCH_INTERVAL: Duration = Duration::from_secs(5);
/// How soon a failed pass is retried. Short, because a failing reaper is a reaper not recovering
/// anything, and the failures it sees are the ones that matter.
const RETRY_AFTER_FAILURE: Duration = Duration::from_secs(5);

impl Queue {
    /// Re-enqueues submissions stuck in `queued` (untouched for 2 minutes, see
    /// `Db::orphaned_submissions`) onto the run stream with Go's message shape, after claiming each
    /// row by bumping `updated_at` (see `Db::claim_orphan`) so the next pass skips it. Returns how many were
    /// re-enqueued.
    ///
    /// Gap: the re-enqueued message carries no `expires_at`, because the `submissions` table
    /// stores no deadline (only the stream message did, and the message is what was lost).
    /// Expired jobs cannot come back this way: expiry at dequeue marks the row `failed`
    /// through the queue's [`ExpiryStore`](crate::ExpiryStore) before acking, and only
    /// `queued` rows are reaped. A job whose message vanished before ever being dequeued is
    /// re-enqueued without a deadline and runs, as in the Go engine.
    ///
    /// # Errors
    /// Fails when the orphan query fails; per-row failures are logged and skipped.
    pub async fn reap_orphans_once(&self, db: &Db) -> Result<usize> {
        let mut n = 0;
        for id in db.orphaned_submissions().await? {
            // Claim before enqueueing: a worker that took the row since the query, or another
            // pass, makes the claim fail and the row is left alone.
            match db.claim_orphan(&id).await {
                Ok(true) => {}
                Ok(false) => continue,
                Err(e) => {
                    tracing::error!(submission_id = %id, err = %e, "orphan reaper: claim failed");
                    continue;
                }
            }
            if let Err(e) = self.enqueue(&self.run, &id).await {
                // The claim bumped `updated_at`, so the row is retried after the next 2 minutes.
                tracing::error!(submission_id = %id, err = %e, "orphan reaper: re-enqueue failed");
                continue;
            }
            tracing::warn!(submission_id = %id, "orphan reaper: re-enqueued stuck submission");
            n += 1;
        }
        Ok(n)
    }

    /// Reprojects notifications for durable jobs awaiting a worker.
    ///
    /// # Errors
    /// Fails on a database lookup error. Failed notifications remain eligible for retry.
    pub async fn dispatch_due(&self, db: &Db) -> Result<()> {
        for (id, stream, expires_at) in db.due_dispatches().await? {
            let deadline = (expires_at > 0).then_some(expires_at);
            if let Err(error) = self.notify(&stream, &id, deadline).await {
                tracing::warn!(submission_id = %id, %error, "durable dispatch failed");
            }
        }
        Ok(())
    }

    /// Runs [`reap_orphans_once`] every 60s for the life of the task, and retries after
    /// [`RETRY_AFTER_FAILURE`] when the query fails.
    ///
    /// A failed pass used to wait a full minute for the next one, which is exactly wrong: the
    /// reaper exists to recover work that the queue lost, and the queue is most likely to have
    /// lost work when the database is unhealthy. In the load run, a Postgres restart left the
    /// pool timing out for minutes, every reaper pass in that window failed, and the submissions
    /// waiting to be re-enqueued were still waiting when the run gave up. A short retry keeps a
    /// recovery mechanism recovering.
    ///
    /// [`reap_orphans_once`]: Queue::reap_orphans_once
    #[must_use]
    pub fn spawn_reaper(&self, db: Db) -> JoinHandle<()> {
        let q = self.clone();
        tokio::spawn(async move {
            // Both run once immediately: a restarted engine has stale work to recover and
            // notifications to reproject, and waiting a tick for that is a minute of a
            // submission sitting unclaimed for no reason.
            let mut reap_at = tokio::time::Instant::now();
            let mut dispatch_at = tokio::time::Instant::now();
            loop {
                tokio::select! {
                    _ = tokio::time::sleep_until(reap_at) => {
                        reap_at = match q.reap_orphans_once(&db).await {
                            Ok(_) => tokio::time::Instant::now() + REAP_INTERVAL,
                            Err(e) => {
                                tracing::error!(
                                    err = %e,
                                    retry_in = ?RETRY_AFTER_FAILURE,
                                    "orphan reaper: query failed"
                                );
                                tokio::time::Instant::now() + RETRY_AFTER_FAILURE
                            }
                        };
                    }
                    _ = tokio::time::sleep_until(dispatch_at) => {
                        dispatch_at = match q.dispatch_due(&db).await {
                            Ok(()) => tokio::time::Instant::now() + DISPATCH_INTERVAL,
                            Err(e) => {
                                tracing::error!(
                                    err = %e,
                                    retry_in = ?RETRY_AFTER_FAILURE,
                                    "durable dispatch: query failed"
                                );
                                tokio::time::Instant::now() + RETRY_AFTER_FAILURE
                            }
                        };
                    }
                }
            }
        })
    }
}
