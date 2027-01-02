//! The job loop and one job's lifecycle (Go: `worker.go`).

use crate::cache::{CacheKey, CachedFile, CompileCache};
use crate::checker::{Program, compile, file_name, prepare_program};
use crate::runner::{RunSpec, job_budget, job_cost, run_tests, verdict_results_for};
use crate::scheduler::{Cost, Scheduler};
use crate::webhook::{WebhookClient, WebhookPayload};
use crate::{AbortOnDrop, Bus, Error, Result, Store};
use ae_core::Config;
use ae_core::eventlog::{Event, EventType};
use ae_core::model::{Status, Verdict};
use ae_core::observe::Observer;
use ae_db::truncate;
use ae_queue::Delivery;
use ae_sandbox::{Language, Registry, RunLimits, Sandbox};
use futures_util::FutureExt;
use serde_json::json;
use std::collections::HashMap;
use std::panic::AssertUnwindSafe;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::{Semaphore, mpsc};
use tokio::task::JoinSet;
use tokio::time::Instant;
use tokio_util::sync::CancellationToken;
use tracing::Instrument;
use tracing_opentelemetry::OpenTelemetrySpanExt;

const HEARTBEAT: Duration = Duration::from_secs(15);
const PANIC_BACKOFF: Duration = Duration::from_secs(1);
const MAX_STDERR_BYTES: usize = 4096;
/// Streams the queue reads from (submit, run, bulk); the channel holds at least one per stream.
const MIN_CHANNEL: usize = 3;

#[derive(Debug, Clone)]
pub struct WorkerOptions {
    /// Upper bound for one execution attempt (`AC_JOB_TIMEOUT`).
    pub job_timeout: Duration,
    pub fair_queue: bool,
    /// Jobs processed at once; also the delivery channel capacity (at least one per stream).
    pub max_inflight: usize,
    /// How long shutdown waits for in-flight jobs.
    pub shutdown_grace: Duration,
    /// Node budget the scheduler admits jobs against.
    pub budget: Cost,
    pub cache_ttl: Duration,
    pub cache_max_bytes: u64,
    /// Redis connection for the distributed compile cache (L2). `None` disables L2.
    pub compile_cache_redis: Option<redis::aio::ConnectionManager>,
    pub webhook: WebhookClient,
    /// Job progress hook (metrics and the gateway's drain rate). The engine passes
    /// `ae_gateway::AppState::worker_observer()`; the default records nothing.
    pub observer: Observer,
}

impl WorkerOptions {
    pub fn from_config(cfg: &Config) -> Self {
        Self {
            job_timeout: cfg.job_timeout,
            fair_queue: cfg.fair_queue_max_units > 0,
            max_inflight: (cfg.effective_workers() * 2).max(MIN_CHANNEL),
            shutdown_grace: Duration::from_secs(120),
            budget: Scheduler::budget_for(cfg),
            cache_ttl: cfg.compile_cache_ttl,
            cache_max_bytes: cfg.compile_cache_max_mb.saturating_mul(1 << 20),
            compile_cache_redis: None,
            webhook: WebhookClient::new(),
            observer: Observer::default(),
        }
    }
}

struct Inner {
    store: Arc<dyn Store>,
    bus: Arc<dyn Bus>,
    sandbox: Arc<dyn Sandbox>,
    registry: Arc<Registry>,
    cache: CompileCache,
    scheduler: Scheduler,
    opts: WorkerOptions,
}

/// How many times a terminal write is retried, and how long to wait between attempts.
///
/// The verdict and the results exist only in this process until the row is written. A write that
/// fails because the database is briefly unavailable therefore must not be logged and dropped:
/// the row stays `running`, the lease expires, and the recovery path marks it failed with
/// "execution lease expired before recovery", throwing away a result that was already computed.
/// That is a lost submission with a correct answer behind it, which is the worst kind.
const TERMINAL_WRITE_ATTEMPTS: u32 = 8;
const TERMINAL_WRITE_BACKOFF: Duration = Duration::from_millis(500);

async fn retry_terminal_write<F, Fut, T>(mut write: F) -> Result<T>
where
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = Result<T>>,
{
    let mut attempt = 1;
    loop {
        match write().await {
            Ok(value) => return Ok(value),
            Err(e) if attempt >= TERMINAL_WRITE_ATTEMPTS => return Err(e),
            Err(e) => {
                let wait = TERMINAL_WRITE_BACKOFF * attempt;
                tracing::warn!(
                    attempt,
                    retry_in = ?wait,
                    error = %e,
                    "terminal write failed; retrying"
                );
                tokio::time::sleep(wait).await;
                attempt += 1;
            }
        }
    }
}

/// Cheap to clone; clones share the cache and the scheduler.
#[derive(Clone)]
pub struct Worker {
    inner: Arc<Inner>,
}

impl Worker {
    pub fn new(
        store: Arc<dyn Store>,
        bus: Arc<dyn Bus>,
        sandbox: Arc<dyn Sandbox>,
        registry: Arc<Registry>,
        opts: WorkerOptions,
    ) -> Self {
        let cache = CompileCache::new(
            sandbox.clone(),
            opts.cache_ttl,
            opts.cache_max_bytes,
            opts.compile_cache_redis.clone(),
        );
        let scheduler = Scheduler::new(opts.budget);
        Self {
            inner: Arc::new(Inner {
                store,
                bus,
                sandbox,
                registry,
                cache,
                scheduler,
                opts,
            }),
        }
    }

    pub fn cache(&self) -> &CompileCache {
        &self.inner.cache
    }

    pub fn scheduler(&self) -> &Scheduler {
        &self.inner.scheduler
    }

    /// Consumes deliveries until `shutdown`, then stops taking new ones and waits
    /// up to the shutdown grace for in-flight jobs. A job that panics stays
    /// unacked (the reclaimer redelivers it) and its slot is freed after a 1 s backoff.
    pub async fn run(self, shutdown: CancellationToken) {
        let cap = self.inner.opts.max_inflight.max(1);
        let (tx, mut rx) = mpsc::channel(cap.max(MIN_CHANNEL));
        let bus = self.inner.bus.clone();
        let consumer = AbortOnDrop(tokio::spawn(async move { bus.consume(tx).await }));
        let sweeper = (!self.inner.cache.ttl().is_zero()).then(|| {
            let cache = self.inner.cache.clone();
            AbortOnDrop(tokio::spawn(async move {
                let mut tick = tokio::time::interval(cache.ttl());
                tick.tick().await;
                loop {
                    tick.tick().await;
                    cache.sweep();
                }
            }))
        });
        let slots = Arc::new(Semaphore::new(cap));
        let mut jobs = JoinSet::new();
        tracing::info!(slots = cap, budget = ?self.inner.scheduler.budget(), "workers started");
        loop {
            let slot = tokio::select! {
                () = shutdown.cancelled() => break,
                s = slots.clone().acquire_owned() => match s {
                    Ok(s) => s,
                    Err(_) => break,
                },
            };
            // A database claim is not cancellation-safe. Complete the transaction
            // before racing the legacy stream read against the next poll.
            let (delivery, scheduled) = loop {
                if let Ok(d) = rx.try_recv() {
                    break (Some(d), None);
                }
                if shutdown.is_cancelled() {
                    break (None, None);
                }
                if self.inner.opts.fair_queue {
                    let owner = ae_core::requestid::new_request_id();
                    match self.inner.store.claim_scheduled(&owner).await {
                        Ok(Some(sub)) => break (None, Some((sub, owner))),
                        Ok(None) => (),
                        Err(error) => tracing::warn!(%error, "durable scheduler claim failed"),
                    }
                }
                tokio::select! {
                    () = shutdown.cancelled() => break (None, None),
                    d = rx.recv() => break (d, None),
                    () = tokio::time::sleep(Duration::from_millis(200)), if self.inner.opts.fair_queue => (),
                }
            };
            let job_id = match (&delivery, &scheduled) {
                (Some(d), _) => d.job_id.clone(),
                (_, Some((sub, _))) => sub.id.clone(),
                _ => break,
            };
            let w = self.clone();
            jobs.spawn(async move {
                let run = async {
                    if let Some((sub, owner)) = scheduled {
                        let started = Instant::now();
                        let spec = w.inner.bus.get_tests(&sub.id).await;
                        w.process_attempt(&owner, started, spec, sub).await
                    } else if let Some(d) = delivery {
                        w.process(d).await
                    } else {
                        Ok(())
                    }
                };
                match AssertUnwindSafe(run).catch_unwind().await {
                    Ok(Ok(())) => {}
                    Ok(Err(e)) => tracing::error!(job_id, error = %e, "queue: handler error"),
                    Err(_) => {
                        tracing::error!(job_id, "worker panic recovered; restarting after backoff");
                        tokio::time::sleep(PANIC_BACKOFF).await;
                    }
                }
                drop(slot);
            });
            while jobs.try_join_next().is_some() {}
        }
        // Stop reading; anything still buffered stays pending for the reclaimer.
        drop(consumer);
        drop(sweeper);
        drop(rx);
        let in_flight = jobs.len();
        if in_flight > 0 {
            tracing::info!(in_flight, "waiting for in-flight jobs");
        }
        let drained = tokio::time::timeout(self.inner.opts.shutdown_grace, async {
            while jobs.join_next().await.is_some() {}
        })
        .await;
        if drained.is_err() {
            tracing::warn!(
                abandoned = jobs.len(),
                "shutdown grace expired; abandoning jobs"
            );
            jobs.shutdown().await;
        }
    }

    /// Processes one delivery and acks it once the outcome is recorded. On error
    /// the message is left pending for redelivery.
    ///
    /// Order: one database write (`finish_with_results` / `fail_submission`),
    /// then the VERDICT event, then the webhook marker and dispatch, then XACK.
    /// Redelivery is idempotent: a terminal row makes the write return false and
    /// the job is only acked. Known trade-off: a crash after the database write
    /// but before the VERDICT publish or `mark_webhook_delivered` loses that
    /// event and webhook, since redelivery sees the terminal row and only acks.
    /// The verdict itself is never lost (clients can read it from the API).
    ///
    /// # Errors
    /// A database, queue or other failure before the outcome was recorded, or the ack itself.
    pub async fn process(&self, d: Delivery) -> Result<()> {
        let id = d.job_id.as_str();
        let started = Instant::now();
        let owner = ae_core::requestid::new_request_id();
        let (spec, claim) = tokio::join!(
            self.inner.bus.get_tests(id),
            self.inner.store.claim(id, &owner),
        );
        let Some(sub) = claim? else {
            return self.inner.bus.ack(&d).await;
        };
        self.process_attempt(&owner, started, spec, sub).await?;
        self.inner.bus.ack(&d).await
    }

    async fn process_attempt(
        &self,
        owner: &str,
        started: Instant,
        spec: Result<ae_queue::JobSpec>,
        sub: ae_core::model::Submission,
    ) -> Result<()> {
        let id = sub.id.clone();
        let traceparent = spec.as_ref().map_or("", |s| s.set.traceparent.as_str());
        let span = job_span(&id, traceparent);
        let lost = CancellationToken::new();
        let _heartbeat = self.heartbeat(&id, owner, lost.clone());
        tokio::select! {
            biased;
            result = self.handle(&id, owner, started, spec, sub).instrument(span) => result,
            () = lost.cancelled() => Err(Error::Other("execution lease lost".into())),
        }
    }

    async fn handle(
        &self,
        id: &str,
        owner: &str,
        started: Instant,
        spec: Result<ae_queue::JobSpec>,
        sub: ae_core::model::Submission,
    ) -> Result<()> {
        let inner = &*self.inner;
        let obs = &inner.opts.observer;
        obs.stage("claim", started.elapsed());
        let _active = Active::new(obs);
        let lang_id = sub.language.as_str();

        let spec = match spec {
            Ok(s) => s,
            Err(e @ Error::Db(_)) => return Err(e),
            Err(e) => {
                return self
                    .fail(
                        id,
                        owner,
                        lang_id,
                        started,
                        Verdict::InternalError,
                        &format!("load tests: {e}"),
                    )
                    .await;
            }
        };
        if spec.set.tests.is_empty() {
            return self
                .fail(
                    id,
                    owner,
                    lang_id,
                    started,
                    Verdict::InternalError,
                    "no tests found",
                )
                .await;
        }
        let Some(lang) = inner.registry.get(&sub.language).cloned() else {
            return if inner.registry.languages().get(&sub.language).is_some() {
                let msg = format!("language unavailable: {}", sub.language);
                self.fail(id, owner, lang_id, started, Verdict::CompilationError, &msg)
                    .await
            } else {
                let msg = format!("unknown language: {}", sub.language);
                self.fail(id, owner, lang_id, started, Verdict::InternalError, &msg)
                    .await
            };
        };
        let set = &spec.set;
        let limits = RunLimits {
            cpu: spec.limits.cpu_ns,
            memory: spec.limits.mem_bytes,
            stack: spec.limits.stack_bytes,
            procs: spec.limits.procs,
            args: spec.limits.args.clone(),
        };

        let programs = !set.checker_code.is_empty() || !set.interactor_code.is_empty();
        let budget =
            job_budget(&lang, &limits, set.tests.len(), programs).min(inner.opts.job_timeout);
        let deadline = started + budget;
        let Ok(_permit) = tokio::time::timeout_at(
            deadline,
            inner
                .scheduler
                .acquire(job_cost(&lang, &limits, set.tests.len())),
        )
        .await
        else {
            return self
                .fail(
                    id,
                    owner,
                    lang_id,
                    started,
                    Verdict::InternalError,
                    "job deadline exceeded waiting for worker capacity",
                )
                .await;
        };

        let mut binary: Option<CachedFile> = None;
        let mut compile_key: Option<CacheKey> = None;
        if lang.is_compiled() {
            if !inner
                .store
                .set_attempt_status(id, owner, Status::Compiling)
                .await?
            {
                tracing::info!(job_id = id, "submission became terminal before compile");
                return Ok(());
            }
            self.publish(id, EventType::Compiling, None).await;
            let version = inner
                .registry
                .toolchain_version(&lang.id)
                .unwrap_or_default();
            let key = CacheKey::for_compile(
                &sub.source_code,
                &lang.id,
                &set.files,
                &set.compiler_flags,
                // A build made by another command is another binary.
                &format!("{version} {:?}", lang.compile),
            );
            compile_key = Some(key.clone());
            let build = compile(
                inner.sandbox.clone(),
                &lang,
                &sub.source_code,
                &set.files,
                &set.compiler_flags,
            );
            let compile_start = Instant::now();
            let compiled =
                tokio::time::timeout_at(deadline, inner.cache.get_or_compile(key, build))
                    .await
                    .unwrap_or_else(|_| Err(Error::Other("compile: job deadline exceeded".into())));
            match compiled {
                Ok((f, source)) => {
                    obs.compiled(lang_id, compile_start.elapsed(), source);
                    tracing::info!(
                        job_id = id,
                        file_id = %f.id().0,
                        cache_source = ?source,
                        "compiled"
                    );
                    binary = Some(f);
                }
                Err(Error::Compile(stderr)) => {
                    return self
                        .fail(
                            id,
                            owner,
                            lang_id,
                            started,
                            Verdict::CompilationError,
                            &stderr,
                        )
                        .await;
                }
                Err(e) => {
                    // A sandbox 5xx or transport error during compile is the same outage as
                    // one during a run; it retries under the same budget instead of failing
                    // a valid submission terminally. retry_or_fail records a terminal error
                    // for anything that is not transient.
                    return self.retry_or_fail(id, owner, lang_id, started, &e).await;
                }
            }
            if !inner
                .store
                .set_attempt_status(id, owner, Status::Running)
                .await?
            {
                tracing::info!(job_id = id, "submission became terminal before test run");
                return Ok(());
            }
        }
        self.publish(id, EventType::Running, None).await;

        let is_sql_dialect = matches!(lang.id.as_str(), "postgres" | "mysql");
        if is_sql_dialect {
            let mode = crate::sql_policy::SqlMode::from_compiler_flags(&set.compiler_flags);
            if let Err(reason) = crate::sql_policy::validate_sql(&lang.id, &sub.source_code, mode) {
                return self
                    .fail(
                        id,
                        owner,
                        lang_id,
                        started,
                        Verdict::CompilationError,
                        &reason,
                    )
                    .await;
            }
        }

        // Interpreted source shared by many tests is uploaded once.
        if binary.is_none()
            && set.tests.len() > 1
            && !lang.placement.stdin_is_source
            && let Some(src) = lang.placement.source.as_deref()
        {
            let upload = inner
                .sandbox
                .cache_file(file_name(src), sub.source_code.as_bytes());
            match tokio::time::timeout_at(deadline, upload).await {
                Ok(Ok(fid)) => binary = Some(CachedFile::owned(fid, inner.sandbox.clone())),
                Ok(Err(e)) => {
                    tracing::warn!(job_id = id, error = %e, "source upload failed; inlining");
                }
                Err(_) => tracing::warn!(job_id = id, "source upload timed out; inlining"),
            }
        }

        let run_start = Instant::now();
        let sql_statement_limit = matches!(lang_id, "postgres" | "mysql")
            .then(|| crate::sql_runner::sql_statement_limit(limits.cpu));
        let outcome = if let Some(statement_limit) = sql_statement_limit {
            let mode = crate::sql_policy::SqlMode::from_compiler_flags(&set.compiler_flags);
            match crate::sql_runner::run_sql_tests(
                inner.bus.clone(),
                id.to_owned(),
                lang.id.clone(),
                sub.source_code.clone(),
                mode,
                set.tests.clone(),
                spec.checker,
                statement_limit,
                deadline,
            )
            .await
            {
                Ok(o) => o,
                Err(e) => {
                    return self
                        .fail(
                            id,
                            owner,
                            lang_id,
                            started,
                            Verdict::InternalError,
                            &format!("sql run: {e}"),
                        )
                        .await;
                }
            }
        } else {
            match self
                .prepare_and_run(
                    id,
                    &lang,
                    &sub.source_code,
                    binary.as_ref(),
                    &limits,
                    &spec,
                    deadline,
                )
                .await
            {
                Ok(o) => o,
                Err(e)
                    if compile_key.is_some()
                        && (e.to_string().contains("404")
                            || e.to_string().contains("file not found")) =>
                {
                    let key = compile_key.as_ref().unwrap().clone();
                    tracing::warn!(job_id = id, error = %e, "stale sandbox file_id; invalidating compile cache and recompiling");
                    inner.cache.invalidate(&key).await;
                    let build = compile(
                        inner.sandbox.clone(),
                        &lang,
                        &sub.source_code,
                        &set.files,
                        &set.compiler_flags,
                    );
                    let recompiled =
                        tokio::time::timeout_at(deadline, inner.cache.get_or_compile(key, build))
                            .await
                            .unwrap_or_else(|_| {
                                Err(Error::Other("compile: job deadline exceeded".into()))
                            });
                    match recompiled {
                        Ok((f, _)) => {
                            binary = Some(f);
                            match self
                                .prepare_and_run(
                                    id,
                                    &lang,
                                    &sub.source_code,
                                    binary.as_ref(),
                                    &limits,
                                    &spec,
                                    deadline,
                                )
                                .await
                            {
                                Ok(o) => o,
                                Err(e2) => {
                                    return self
                                        .retry_or_fail(id, owner, lang_id, started, &e2)
                                        .await;
                                }
                            }
                        }
                        Err(Error::Compile(stderr)) => {
                            return self
                                .fail(
                                    id,
                                    owner,
                                    lang_id,
                                    started,
                                    Verdict::CompilationError,
                                    &stderr,
                                )
                                .await;
                        }
                        Err(e2) => {
                            return self.retry_or_fail(id, owner, lang_id, started, &e2).await;
                        }
                    }
                }
                Err(e) => {
                    return self.retry_or_fail(id, owner, lang_id, started, &e).await;
                }
            }
        };
        obs.stage("run", run_start.elapsed());
        drop(binary);

        let results = &outcome.results;
        // A test whose output was cut is flagged in the event with `output_truncated` and
        // keeps the verdict the comparison produced: truncation is a property of what we
        // could carry, not of what was compared, so it never becomes a verdict.
        let event_results = verdict_results_for(results, &set.output_mode);
        let passed = results
            .iter()
            .filter(|r| r.verdict == Verdict::Accepted)
            .count();
        let cpu: i64 = results.iter().map(|r| r.cpu_time_ns).sum();
        let peak = results.iter().map(|r| r.memory_bytes).max().unwrap_or(0);
        let verdict = outcome.verdict;
        let mut data = json!({
            "verdict": verdict,
            "tests_passed": passed,
            "test_count": results.len(),
            "cpu_time_ns": cpu,
            "memory_bytes": peak,
            "results": event_results,
        });
        if let Some(statement_limit) = sql_statement_limit {
            data["applied_sql_statement_limit_ms"] = json!(statement_limit.as_millis());
        } else {
            let (applied_cpu, applied_mem) = lang.effective(&limits);
            data["applied_cpu_limit_ns"] = json!(applied_cpu);
            data["applied_memory_limit_bytes"] = json!(applied_mem);
        }
        let event = Event::new(id, EventType::Verdict, Some(data));
        let persist_start = Instant::now();
        let persisted = retry_terminal_write(|| {
            inner
                .store
                .finish_attempt(id, owner, verdict, results, &event)
        })
        .await?;
        obs.stage("persist", persist_start.elapsed());
        if !persisted {
            tracing::warn!(job_id = id, "verdict write rejected by execution fence");
            return Ok(());
        }
        let publish_start = Instant::now();
        if let Err(error) = inner.bus.publish(&event).await {
            tracing::warn!(job_id = id, %error, "failed to publish verdict");
        }
        obs.stage("publish", publish_start.elapsed());
        obs.job_finished(lang_id, verdict, started.elapsed());

        if !set.callback_url.is_empty() && inner.store.webhooks_enabled() {
            match inner.store.mark_webhook_delivered(id).await {
                Ok(true) => {
                    let payload = WebhookPayload {
                        submission_id: id.to_owned(),
                        verdict: verdict_name(verdict),
                        tests_passed: i64::try_from(passed).unwrap_or(i64::MAX),
                        test_count: i64::try_from(results.len()).unwrap_or(i64::MAX),
                        cpu_time_ns: cpu,
                        memory_bytes: peak,
                        run_time_ns: 0,
                        timestamp: chrono::Utc::now()
                            .to_rfc3339_opts(chrono::SecondsFormat::AutoSi, true),
                        results: event_results,
                    };
                    let (client, url, secret) = (
                        inner.opts.webhook.clone(),
                        set.callback_url.clone(),
                        set.callback_secret.clone(),
                    );
                    tokio::spawn(async move { client.dispatch(&url, &secret, &payload).await });
                }
                Ok(false) => tracing::info!(job_id = id, "webhook already dispatched"),
                Err(e) => {
                    tracing::warn!(job_id = id, error = %e, "webhook marker failed; not dispatching")
                }
            }
        }
        tracing::info!(job_id = id, verdict = ?outcome.verdict, passed, total = results.len(), "completed");
        Ok(())
    }

    #[allow(clippy::too_many_arguments)]
    async fn prepare_and_run(
        &self,
        id: &str,
        lang: &Language,
        source: &str,
        binary: Option<&CachedFile>,
        limits: &RunLimits,
        spec: &ae_queue::JobSpec,
        deadline: Instant,
    ) -> Result<crate::runner::Outcome> {
        let inner = &*self.inner;
        let set = &spec.set;
        if !set.interactor_code.is_empty() && lang.placement.stdin_is_source {
            return Err(Error::Other(format!(
                "{} reads its source from stdin and cannot run interactively",
                lang.id
            )));
        }
        let custom = if set.checker_code.is_empty() {
            None
        } else {
            Some(
                self.program_by(
                    deadline,
                    "checker",
                    &set.checker_language,
                    &set.checker_code,
                )
                .await
                .map_err(|e| Error::Other(format!("custom checker setup: {e}")))?,
            )
        };
        let interactor = if set.interactor_code.is_empty() {
            None
        } else {
            Some(
                self.program_by(
                    deadline,
                    "interactor",
                    &set.interactor_language,
                    &set.interactor_code,
                )
                .await
                .map_err(|e| Error::Other(format!("interactor setup: {e}")))?,
            )
        };
        let run = RunSpec {
            sandbox: inner.sandbox.as_ref(),
            bus: inner.bus.as_ref(),
            job_id: id,
            lang,
            source,
            file_id: binary.map(CachedFile::id),
            limits,
            files: &set.files,
            caps: inner.registry.output_caps(),
            checker: spec.checker,
            custom: custom.as_ref(),
            interactor: interactor.as_ref(),
            deadline,
        };
        run_tests(&run, &set.tests).await
    }

    /// [`prepare_program`] bounded by the job deadline, so a hung upload or compile cannot
    /// hold the scheduler permit past the job budget.
    async fn program_by(
        &self,
        deadline: Instant,
        kind: &str,
        lang: &str,
        code: &str,
    ) -> Result<Program> {
        let inner = &*self.inner;
        let prepare = prepare_program(
            &inner.cache,
            &inner.sandbox,
            &inner.registry,
            kind,
            lang,
            code,
        );
        tokio::time::timeout_at(deadline, prepare)
            .await
            .map_err(|_| Error::Other(format!("{kind} setup exceeded the job deadline")))?
    }

    /// Renews the execution lease until the job ends or the store rejects the attempt.
    fn heartbeat(&self, id: &str, owner: &str, lost: CancellationToken) -> AbortOnDrop<()> {
        let (store, id, owner) = (self.inner.store.clone(), id.to_owned(), owner.to_owned());
        AbortOnDrop(tokio::spawn(async move {
            let mut tick = tokio::time::interval(HEARTBEAT);
            tick.tick().await;
            loop {
                tick.tick().await;
                if !matches!(
                    tokio::time::timeout(HEARTBEAT, store.renew_attempt(&id, &owner)).await,
                    Ok(Ok(true))
                ) {
                    tracing::warn!(job_id = id, "execution lease could not be renewed");
                    lost.cancel();
                    return;
                }
            }
        }))
    }

    async fn publish(&self, id: &str, kind: EventType, data: Option<serde_json::Value>) {
        if let Err(e) = self.inner.bus.publish(&Event::new(id, kind, data)).await {
            tracing::warn!(job_id = id, event = kind.as_str(), error = %e, "failed to publish event");
        }
    }

    /// A transient sandbox failure releases the attempt so it is retried (bounded by the
    /// attempt budget in `release_execution`); anything else records a terminal error.
    async fn retry_or_fail(
        &self,
        id: &str,
        owner: &str,
        language: &str,
        started: Instant,
        error: &Error,
    ) -> Result<()> {
        if error.is_transient() {
            match self.inner.store.release_attempt(id, owner).await {
                Ok(true) => {
                    tracing::warn!(
                        job_id = id,
                        error = %error,
                        "transient sandbox failure; released the attempt for retry"
                    );
                    // Unacked on purpose: the reclaimer or the durable dispatcher hands the
                    // job to a worker again.
                    return Err(Error::Transient(error.to_string()));
                }
                Ok(false) => tracing::warn!(
                    job_id = id,
                    error = %error,
                    "transient sandbox failure but the attempt can no longer be retried"
                ),
                Err(release) => tracing::warn!(
                    job_id = id,
                    error = %error,
                    %release,
                    "transient sandbox failure and the release failed"
                ),
            }
        }
        self.fail(
            id,
            owner,
            language,
            started,
            Verdict::InternalError,
            &error.to_string(),
        )
        .await
    }

    /// Records a failed job and, when this call recorded it, publishes its VERDICT.
    async fn fail(
        &self,
        id: &str,
        owner: &str,
        language: &str,
        started: Instant,
        verdict: Verdict,
        stderr: &str,
    ) -> Result<()> {
        let stderr = truncate(stderr, MAX_STDERR_BYTES);
        if !retry_terminal_write(|| self.inner.store.fail_attempt(id, owner, verdict, stderr))
            .await?
        {
            tracing::warn!(
                job_id = id,
                "duplicate execution detected, verdict already persisted"
            );
            return Ok(());
        }
        self.publish(
            id,
            EventType::Verdict,
            Some(json!({ "verdict": verdict, "compile_stderr": stderr })),
        )
        .await;
        self.inner
            .opts
            .observer
            .job_finished(language, verdict, started.elapsed());
        tracing::info!(job_id = id, ?verdict, "submission failed");
        Ok(())
    }
}

/// Marks a claimed job active for its lifetime; the drop reports `job_ended` even
/// when the job errors or panics (Go: `defer ActiveWorkers.Dec(); defer JobsDrain.Complete()`).
struct Active<'a>(&'a Observer);

impl<'a> Active<'a> {
    fn new(obs: &'a Observer) -> Self {
        obs.job_started();
        Self(obs)
    }
}

impl Drop for Active<'_> {
    fn drop(&mut self) {
        self.0.job_ended();
    }
}

/// The `job` span. A well-formed `traceparent` from the request that queued the job
/// becomes its OpenTelemetry parent, so worker spans join the gateway's trace; without
/// an OpenTelemetry layer the field is only logged.
fn job_span(id: &str, traceparent: &str) -> tracing::Span {
    let span = tracing::info_span!("job", job_id = id, traceparent);
    if !traceparent.is_empty() {
        let carrier = HashMap::from([("traceparent".to_owned(), traceparent.to_owned())]);
        let cx = opentelemetry::global::get_text_map_propagator(|p| p.extract(&carrier));
        if let Err(e) = span.set_parent(cx) {
            tracing::debug!(job_id = id, error = %e, "job span: trace parent not set");
        }
    }
    span
}

fn verdict_name(v: Verdict) -> String {
    serde_json::to_value(v)
        .ok()
        .and_then(|v| v.as_str().map(str::to_owned))
        .unwrap_or_default()
}
