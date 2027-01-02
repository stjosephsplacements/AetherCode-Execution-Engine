//! Worker agent: capacity scheduler, compile cache, test runner, custom checker,
//! interactor and webhook delivery (Go: `internal/worker`).
//!
//! The worker talks to Postgres through [`Store`] and to Redis through [`Bus`];
//! [`ae_db::Db`] and [`ae_queue::Queue`] implement them.

mod cache;
pub mod checker;
pub mod interactor;
pub mod runner;
mod scheduler;
pub mod sql_policy;
pub mod sql_runner;
mod sql_scope;
pub mod webhook;
mod worker;

pub use cache::{CacheKey, CachedFile, CompileCache};
pub use scheduler::{Cost, Permit, Scheduler};
pub use sql_runner::probe_sql_execution;
pub use webhook::{WebhookClient, dispatch_terminal_deliveries};
pub use worker::{Worker, WorkerOptions};

use ae_core::eventlog::Event;
use ae_core::model::{Status, Submission, TestResult, Verdict};
use ae_queue::{Delivery, JobSpec};
use async_trait::async_trait;
use tokio::sync::mpsc;

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error(transparent)]
    Db(#[from] ae_db::Error),
    #[error(transparent)]
    Queue(#[from] ae_queue::Error),
    #[error(transparent)]
    Sandbox(#[from] ae_sandbox::Error),
    /// The program did not compile; carries the compiler's diagnostics.
    #[error("{0}")]
    Compile(String),
    /// The sandbox could not answer. The attempt is released for another worker instead of
    /// the submission being failed, bounded by the attempt budget.
    #[error("transient: {0}")]
    Transient(String),
    #[error("{0}")]
    Other(String),
}

impl Error {
    /// True when the failure is the sandbox's availability, not the submission's outcome.
    #[must_use]
    pub fn is_transient(&self) -> bool {
        match self {
            Self::Transient(_) => true,
            Self::Sandbox(e) => e.is_transient(),
            _ => false,
        }
    }
}

pub type Result<T> = std::result::Result<T, Error>;

/// The submission rows the worker reads and writes.
#[async_trait]
pub trait Store: Send + Sync + 'static {
    async fn get_submission(&self, id: &str) -> Result<Option<Submission>>;
    async fn claim_scheduled(&self, _owner: &str) -> Result<Option<Submission>> {
        Ok(None)
    }
    /// False when the submission is missing or already terminal.
    async fn set_status(&self, id: &str, status: Status) -> Result<bool>;
    async fn touch(&self, id: &str) -> Result<()>;
    /// Writes the verdict and every result at once; false when already terminal.
    async fn finish_with_results(
        &self,
        id: &str,
        verdict: Verdict,
        results: &[TestResult],
    ) -> Result<bool>;
    /// False when already terminal.
    async fn fail_submission(&self, id: &str, verdict: Verdict, stderr: &str) -> Result<bool>;
    /// True only for the first call per submission.
    async fn mark_webhook_delivered(&self, id: &str) -> Result<bool>;
    /// Returns a claimed attempt to the queue so another worker can retry it. False when the
    /// attempt can no longer be released: it is terminal, no longer ours, or out of attempts.
    async fn release_attempt(&self, _id: &str, _owner: &str) -> Result<bool> {
        Ok(false)
    }
    /// Claims a job for an attempt. Reference stores can use local status transitions.
    async fn claim(&self, id: &str, _owner: &str) -> Result<Option<Submission>> {
        let sub = self
            .get_submission(id)
            .await?
            .ok_or_else(|| Error::Other(format!("worker: submission {id} not found")))?;
        if matches!(sub.status, Status::Completed | Status::Failed)
            || !self.set_status(id, Status::Running).await?
        {
            return Ok(None);
        }
        Ok(Some(sub))
    }
    async fn set_attempt_status(&self, id: &str, _owner: &str, status: Status) -> Result<bool> {
        self.set_status(id, status).await
    }
    async fn renew_attempt(&self, id: &str, _owner: &str) -> Result<bool> {
        self.touch(id).await?;
        Ok(true)
    }
    async fn finish_attempt(
        &self,
        id: &str,
        _owner: &str,
        verdict: Verdict,
        results: &[TestResult],
        _event: &Event,
    ) -> Result<bool> {
        self.finish_with_results(id, verdict, results).await
    }
    async fn fail_attempt(
        &self,
        id: &str,
        _owner: &str,
        verdict: Verdict,
        stderr: &str,
    ) -> Result<bool> {
        self.fail_submission(id, verdict, stderr).await
    }
    /// False for stores whose results are not authoritative (shadow mode): the worker
    /// then never marks or dispatches webhooks.
    fn webhooks_enabled(&self) -> bool {
        true
    }
}

/// Job input, progress events and the delivery stream.
#[async_trait]
pub trait Bus: Send + Sync + 'static {
    async fn get_tests(&self, job_id: &str) -> Result<JobSpec>;
    async fn publish(&self, ev: &Event) -> Result<()>;
    async fn ack(&self, d: &Delivery) -> Result<()>;
    /// Feeds `tx` until its receiver is dropped.
    async fn consume(&self, tx: mpsc::Sender<Delivery>);
}

#[async_trait]
impl Store for ae_db::Db {
    async fn claim_scheduled(&self, owner: &str) -> Result<Option<Submission>> {
        Ok(ae_db::Db::claim_scheduled(self, owner).await?)
    }

    async fn claim(&self, id: &str, owner: &str) -> Result<Option<Submission>> {
        if self.claim_execution(id, owner).await? {
            return Ok(ae_db::Db::get_submission(self, id).await?);
        }
        match ae_db::Db::get_submission(self, id).await? {
            Some(sub) if matches!(sub.status, Status::Completed | Status::Failed) => Ok(None),
            // Another worker owns a live lease on it. That is not a failure of this
            // delivery: acking it keeps a healthy, already-running job out of the reclaimer's
            // redelivery loop and out of the dead-letter stream. If that worker dies, the
            // lease expires and the durable dispatcher hands the job out again.
            //
            // That last part is what makes the ack safe, and it only holds when the job has a
            // durable payload to re-issue. A submission that predates durable intake has no
            // payload row and its only copy is this stream message, so acking it would lose
            // the job if the holder died. Those keep the old behaviour and stay unacked.
            Some(_) => {
                if self.execution_payload(id).await?.is_some() {
                    tracing::info!(
                        submission_id = id,
                        "skipping a delivery another worker holds"
                    );
                    Ok(None)
                } else {
                    Err(Error::Other(format!(
                        "submission {id} has a live worker lease and no durable payload"
                    )))
                }
            }
            None => Err(Error::Other(format!("worker: submission {id} not found"))),
        }
    }

    async fn set_attempt_status(&self, id: &str, owner: &str, status: Status) -> Result<bool> {
        Ok(self.update_execution(id, owner, Some(status)).await?)
    }

    async fn renew_attempt(&self, id: &str, owner: &str) -> Result<bool> {
        Ok(self.update_execution(id, owner, None).await?)
    }

    async fn finish_attempt(
        &self,
        id: &str,
        owner: &str,
        verdict: Verdict,
        results: &[TestResult],
        event: &Event,
    ) -> Result<bool> {
        Ok(self
            .finish_execution_with_event(id, Some(owner), verdict, results, Some(event))
            .await?)
    }

    async fn fail_attempt(
        &self,
        id: &str,
        owner: &str,
        verdict: Verdict,
        stderr: &str,
    ) -> Result<bool> {
        Ok(self
            .fail_execution(id, Some(owner), false, verdict, stderr)
            .await?)
    }

    async fn release_attempt(&self, id: &str, owner: &str) -> Result<bool> {
        Ok(self.release_execution(id, owner).await?)
    }

    async fn get_submission(&self, id: &str) -> Result<Option<Submission>> {
        Ok(ae_db::Db::get_submission(self, id).await?)
    }
    async fn set_status(&self, id: &str, status: Status) -> Result<bool> {
        Ok(ae_db::Db::set_status(self, id, status).await?)
    }
    async fn touch(&self, id: &str) -> Result<()> {
        Ok(self.touch_submission(id).await?)
    }
    async fn finish_with_results(
        &self,
        id: &str,
        verdict: Verdict,
        results: &[TestResult],
    ) -> Result<bool> {
        Ok(ae_db::Db::finish_with_results(self, id, verdict, results).await?)
    }
    async fn fail_submission(&self, id: &str, verdict: Verdict, stderr: &str) -> Result<bool> {
        Ok(ae_db::Db::fail_submission(self, id, verdict, stderr).await?)
    }
    async fn mark_webhook_delivered(&self, id: &str) -> Result<bool> {
        Ok(ae_db::Db::mark_webhook_delivered(self, id).await?)
    }
}

#[async_trait]
impl Bus for ae_queue::Queue {
    async fn get_tests(&self, job_id: &str) -> Result<JobSpec> {
        Ok(ae_queue::Queue::get_tests(self, job_id).await?)
    }
    async fn publish(&self, ev: &Event) -> Result<()> {
        Ok(ae_queue::Queue::publish(self, ev).await?)
    }
    async fn ack(&self, d: &Delivery) -> Result<()> {
        Ok(self.ack_many(std::slice::from_ref(d)).await?)
    }
    /// Runs the stream consumer and the reclaimer until `tx`'s receiver is dropped.
    async fn consume(&self, tx: mpsc::Sender<Delivery>) {
        // Aborted on drop too, so cancelling `consume` stops the reclaimer.
        let _reclaimer = AbortOnDrop(self.spawn_reclaimer(tx.clone()));
        ae_queue::Queue::consume(self, tx).await;
    }
}

/// Authoritative job input comes from PostgreSQL. Redis hashes are read for jobs
/// submitted before durable intake was enabled.
pub struct DurableBus {
    pub db: ae_db::Db,
    pub queue: ae_queue::Queue,
}

#[async_trait]
impl Bus for DurableBus {
    async fn get_tests(&self, job_id: &str) -> Result<JobSpec> {
        match self.db.execution_payload(job_id).await? {
            Some(payload) => Ok(self.queue.decode_execution_input(&payload)?),
            None => Bus::get_tests(&self.queue, job_id).await,
        }
    }

    async fn publish(&self, event: &Event) -> Result<()> {
        Bus::publish(&self.queue, event).await?;
        if event.is_terminal() {
            self.db.mark_terminal_published(&event.job_id).await?;
        }
        Ok(())
    }

    async fn ack(&self, delivery: &Delivery) -> Result<()> {
        Bus::ack(&self.queue, delivery).await
    }

    async fn consume(&self, tx: mpsc::Sender<Delivery>) {
        Bus::consume(&self.queue, tx).await;
    }
}

pub(crate) struct AbortOnDrop<T>(pub(crate) tokio::task::JoinHandle<T>);

impl<T> Drop for AbortOnDrop<T> {
    fn drop(&mut self) {
        self.0.abort();
    }
}
