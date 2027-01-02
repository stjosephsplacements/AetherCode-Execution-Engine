//! Startup sequence, background tasks and graceful shutdown (Go: `cmd/stj-exec/main.go`).

use crate::Settings;
use crate::shadow::{self, ShadowBus, ShadowExpiry, ShadowStore, Sink};
use crate::supervisor::Supervisor;
use ae_core::Config;
use ae_gateway::AppState;
use ae_gateway::admission::Drain;
use ae_gateway::auth::AuthLayer;
use ae_gateway::metrics::{WorkerMetrics, set_scheduler_budget_used, spawn_queue_sampler};
use ae_queue::{Delivery, Queue};
use ae_sandbox::{Cmd, CmdFile, GoJudge, REFRESH_INTERVAL, Registry, STATUS_ACCEPTED, Sandbox};
use ae_worker::{Bus, Store, Worker, WorkerOptions};
use futures_util::future::join_all;
use std::future::Future;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::sync::mpsc;
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;

/// How long shutdown waits for in-flight jobs (Go: `workerDrainTimeout`).
pub const DRAIN_GRACE: Duration = Duration::from_secs(120);
/// How long open HTTP connections (SSE) get to finish once the workers are done.
const HTTP_CLOSE: Duration = Duration::from_secs(5);
/// Go's `scrapeQueueDepth` ticker.
const QUEUE_SAMPLE: Duration = Duration::from_secs(15);
const BUDGET_SAMPLE: Duration = Duration::from_secs(5);
/// Slack on top of the job timeout for one go-judge request.
const JUDGE_SLACK: Duration = Duration::from_secs(30);
/// Floor of the job timeout used for the go-judge client, so a short or zero `AC_JOB_TIMEOUT`
/// never cuts a legitimate compile (up to 41 s) that the worker's own deadlines still allow.
const JUDGE_MIN_JOB: Duration = Duration::from_secs(90);
/// Shortest `AC_JUDGE_TOKEN` accepted. go-judge is started with the same value; an empty or
/// trivial token on both sides leaves a privileged sandbox that runs arbitrary code open to
/// anything that can reach its port.
const MIN_JUDGE_TOKEN: usize = 16;

/// The pre-warm command: present in every go-judge image, needs no toolchain.
pub const PREWARM_ARGS: [&str; 3] = ["/usr/bin/test", "-x", "/usr/bin/test"];

/// Overall timeout of one go-judge request: a hung-connection backstop, the job timeout (at
/// least [`JUDGE_MIN_JOB`]) plus slack. The per-call deadlines in the worker are the real bound.
#[must_use]
pub fn judge_request_timeout(cfg: &Config) -> Duration {
    cfg.job_timeout.max(JUDGE_MIN_JOB) + JUDGE_SLACK
}

/// First SIGTERM/SIGINT cancels `token`; a second one exits at once with status 1.
fn spawn_signals(token: CancellationToken) -> Result<JoinHandle<()>, String> {
    use tokio::signal::unix::{SignalKind, signal};
    let mut term = signal(SignalKind::terminate()).map_err(|e| format!("signals: {e}"))?;
    let mut int = signal(SignalKind::interrupt()).map_err(|e| format!("signals: {e}"))?;
    Ok(tokio::spawn(async move {
        tokio::select! {
            _ = term.recv() => {}
            _ = int.recv() => {}
        }
        token.cancel();
        tokio::select! {
            _ = term.recv() => {}
            _ = int.recv() => {}
        }
        tracing::error!("second signal: forcing exit");
        std::process::exit(1);
    }))
}

fn prewarm_cmd() -> Cmd {
    Cmd {
        args: PREWARM_ARGS.iter().map(|s| (*s).to_owned()).collect(),
        env: vec!["PATH=/usr/bin:/bin".into()],
        files: vec![
            CmdFile::stdin(""),
            CmdFile::collector("stdout", 0),
            CmdFile::collector("stderr", 0),
        ],
        cpu_limit: 1_000_000_000,
        clock_limit: 2_000_000_000,
        memory_limit: 16 << 20,
        proc_limit: 1,
        ..Cmd::default()
    }
}

/// Runs `n` trivial sandbox commands at once so go-judge has `n` environments and the
/// client `n` pooled connections before the first job. Failures only log.
pub async fn prewarm(sb: &dyn Sandbox, n: usize) {
    if n == 0 {
        return;
    }
    let start = Instant::now();
    let results = join_all((0..n).map(|_| sb.run(vec![prewarm_cmd()]))).await;
    let ok = results
        .iter()
        .filter(|r| {
            r.as_ref()
                .is_ok_and(|v| v.first().is_some_and(|r| r.status == STATUS_ACCEPTED))
        })
        .count();
    if ok < n {
        tracing::warn!(slots = n, ok, "sandbox pre-warm partly failed");
    }
    tracing::info!(slots = n, ok, elapsed = ?start.elapsed(), "sandbox pre-warmed");
}

/// Binds the metrics and probe listener (`AC_DEBUG_ADDR:AC_DEBUG_PORT`, loopback by
/// default). Fatal on failure.
async fn bind_debug(cfg: &Config) -> Result<tokio::net::TcpListener, String> {
    let addr = SocketAddr::new(cfg.debug_addr, cfg.debug_port);
    if !addr.ip().is_loopback() {
        tracing::warn!(
            addr = %addr,
            "debug listener (/metrics, /livez, /readyz) is exposed beyond loopback; restrict it with a NetworkPolicy or firewall"
        );
    }
    let l = tokio::net::TcpListener::bind(addr)
        .await
        .map_err(|e| format!("debug/metrics listen {addr}: {e}"))?;
    tracing::info!(addr = %addr, "debug/metrics listening");
    Ok(l)
}

/// Sets `ac_scheduler_budget_used` from the worker's scheduler every 5 s.
async fn budget_gauge(worker: Worker) -> Result<(), String> {
    let mut tick = tokio::time::interval(BUDGET_SAMPLE);
    loop {
        tick.tick().await;
        let (total, free) = (worker.scheduler().budget(), worker.scheduler().available());
        set_scheduler_budget_used(
            "cpu",
            total.cpu_millis.saturating_sub(free.cpu_millis),
            total.cpu_millis,
        );
        set_scheduler_budget_used(
            "memory",
            total.mem_bytes.saturating_sub(free.mem_bytes),
            total.mem_bytes,
        );
    }
}

/// Processes whatever is left in the legacy single stream (`AC_STREAM_NAME`). Stops
/// reading on shutdown; jobs already read are finished until [`DRAIN_GRACE`] after it.
fn spawn_legacy_drain(queue: Queue, worker: Worker, token: CancellationToken) -> JoinHandle<()> {
    let (tx, mut rx) = mpsc::channel::<Delivery>(10);
    tokio::spawn(async move {
        let stop = token.clone();
        let feed = async move {
            tokio::select! {
                r = queue.drain_legacy(&tx) => match r {
                    Ok(0) => {}
                    Ok(n) => tracing::info!(jobs = n, "legacy stream drained"),
                    Err(e) => tracing::warn!(error = %e, "legacy stream drain failed"),
                },
                () = token.cancelled() => {}
            }
        };
        let work = async move {
            let grace = async {
                stop.cancelled().await;
                tokio::time::sleep(DRAIN_GRACE).await;
            };
            tokio::pin!(grace);
            loop {
                let d = tokio::select! {
                    () = &mut grace => break,
                    d = rx.recv() => match d {
                        Some(d) => d,
                        None => break,
                    },
                };
                let job_id = d.job_id.clone();
                if let Err(e) = worker.process(d).await {
                    tracing::error!(job_id, error = %e, "queue: handler error");
                }
            }
        };
        tokio::join!(feed, work);
    })
}

/// `fut`, or `None` once `token` is cancelled (a signal during startup).
async fn or_stop<T>(token: &CancellationToken, fut: impl Future<Output = T>) -> Option<T> {
    tokio::select! {
        v = fut => Some(v),
        () = token.cancelled() => None,
    }
}

/// A gateway that runs no workers cannot derive a queue depth from its own core count.
///
/// `AC_ADMISSION_MAX_QUEUE_DEPTH` unset means `effective_workers() * 2`, and a gateway-only
/// process has no workers, so the derivation is about the wrong machine: on a four-core gateway
/// in front of a thirty-two worker fleet it admits two queued jobs and answers "server is busy"
/// to everyone else, which during an exam sheds the assessment and looks like a slow judge.
/// Guessing there is worse than not starting, so the gateway role requires the number.
fn check_admission_depth(role: crate::Role, cfg: &Config) -> Result<(), String> {
    if role == crate::Role::Gateway && cfg.admission_max_queue_depth == 0 {
        return Err(
            "AC_ADMISSION_MAX_QUEUE_DEPTH must be set when the gateway runs without workers: \
             unset means twice the local worker count, and a gateway has none, so the queue \
             depth would be derived from its own core count rather than the fleet. Set it to at \
             least the concurrent submissions expected at peak (the shipped manifest uses 10000). \
             It is a queue depth, not a concurrency limit."
                .to_owned(),
        );
    }
    Ok(())
}

/// Runs the engine until shutdown. `Err` is fatal (non-zero exit).
///
/// A signal during startup stops it at the current step and exits 0: nothing has been
/// consumed yet, so there is nothing to drain.
///
/// # Errors
/// Any startup step fails (database, migrations, Redis, sandbox unreachable, auth
/// configuration, binding a listener), or a supervised background task exits.
#[allow(clippy::too_many_lines)]
pub async fn run(s: Settings) -> Result<(), String> {
    let Settings { cfg, role, shadow } = s;
    tracing::info!(
        config = ?cfg,
        role = ?role,
        shadow,
        workers = cfg.effective_workers(),
        job_timeout = ?cfg.job_timeout,
        log_format = %cfg.log_format,
        "aethercode-exec starting"
    );
    check_admission_depth(role, &cfg)?;
    if cfg.judge_token.trim().len() < MIN_JUDGE_TOKEN {
        return Err(format!(
            "AC_JUDGE_TOKEN must be at least {MIN_JUDGE_TOKEN} characters: go-judge is \
             started with the same value, and an unset token on both sides leaves the \
             sandbox unauthenticated"
        ));
    }
    // Settings the Go engine has and this one does not use. Saying so once at boot beats an
    // operator tuning one of them and seeing nothing happen.
    for key in [
        "AC_TEST_PARALLELISM",
        "AC_REDIS_POOL_SIZE",
        "AC_REDIS_MIN_IDLE_CONNS",
    ] {
        if std::env::var(key).is_ok_and(|v| !v.is_empty()) {
            tracing::warn!(
                setting = key,
                "setting has no effect in the Rust engine; it is accepted for compatibility \
                 with the Go engine's environment"
            );
        }
    }
    // `token`: the signal; stops startup, readiness and consumption. `http_stop`: closes
    // the listeners, only after the workers have drained.
    let token = CancellationToken::new();
    let http_stop = CancellationToken::new();
    let signals = spawn_signals(token.clone())?;
    let interrupted = || {
        tracing::info!("shutdown requested during startup");
        Ok(())
    };

    // Postgres. A shadow engine leaves the schema to the authoritative one.
    let Some(db) = or_stop(&token, ae_db::connect(&cfg)).await else {
        return interrupted();
    };
    let db = db.map_err(|e| format!("database connection failed: {e}"))?;
    tracing::info!("database connected");
    // Weighted rows are served only by the worker's fair-queue poll. A worker that starts with
    // the fair queue off while the database still holds weighted rows would leave every one of
    // them to expire and fail, which looks like the engine dropping submissions. Refuse instead.
    if role.worker() && cfg.fair_queue_max_units == 0 {
        match db.has_queued_weighted_work().await {
            Ok(true) => {
                return Err(
                    "AC_FAIR_QUEUE_MAX_UNITS is 0 but the database holds queued work with \
                     work_units > 0, written while the fair queue was enabled. Those rows are \
                     dispatched only by the fair-queue poll, so with it off they expire and fail. \
                     Set AC_FAIR_QUEUE_MAX_UNITS to the same value the gateway used, or drain \
                     them first."
                        .to_owned(),
                );
            }
            Ok(false) => {}
            Err(e) => tracing::warn!(error = %e, "could not check for queued weighted work"),
        }
    }
    if shadow {
        tracing::info!("shadow mode: migrations left to the authoritative engine");
    } else if cfg.db_separate_roles {
        if role.gateway() && role.worker() {
            return Err("AC_DB_SEPARATE_ROLES requires a dedicated gateway or worker".to_owned());
        }
        db.require_current_schema()
            .await
            .map_err(|e| e.to_string())?;
        db.require_runtime_roles(role.gateway())
            .await
            .map_err(|e| e.to_string())?;
    } else {
        let Some(m) = or_stop(&token, db.migrate()).await else {
            return interrupted();
        };
        m.map_err(|e| format!("migration failed: {e}"))?;
        tracing::info!("migrations applied");
    }

    // Redis.
    let client = redis::Client::open(cfg.redis_url()).map_err(|e| format!("redis client: {e}"))?;
    let Some(redis) = or_stop(&token, client.get_connection_manager()).await else {
        return interrupted();
    };
    let redis = redis.map_err(|e| format!("redis connection failed ({}): {e}", cfg.redis_addr))?;
    let (queue, sink) = if shadow {
        let sink = Sink::new(redis.clone());
        let mut qcfg = cfg.clone();
        qcfg.consumer_group = shadow::group(&cfg.consumer_group);
        // Tail, not history: a new shadow group must not recompute the retained stream.
        let q = Queue::connect_at_tail(&qcfg, Arc::new(ShadowExpiry(sink.clone())))
            .await
            .map_err(|e| format!("redis stream group creation failed: {e}"))?
            .with_dead_letter_stream(shadow::DLQ_STREAM);
        (q, Some(sink))
    } else {
        let q = Queue::connect(&cfg, Arc::new(db.clone()))
            .await
            .map_err(|e| format!("redis stream group creation failed: {e}"))?;
        (q, None)
    };
    tracing::info!(
        addr = %cfg.redis_addr,
        streams = ?queue.streams(),
        group = if shadow { shadow::group(&cfg.consumer_group) } else { cfg.consumer_group.clone() },
        "redis connected"
    );
    // Sandbox health and language self-tests.
    let judge = GoJudge::with_request_timeout(&cfg, judge_request_timeout(&cfg))
        .map_err(|e| e.to_string())?;
    let sandbox: Arc<dyn Sandbox> = Arc::new(judge);
    let Some(registry) = or_stop(&token, Registry::load(&cfg, sandbox.as_ref())).await else {
        return interrupted();
    };
    let registry = Arc::new(registry.map_err(|e| match e {
        ae_sandbox::Error::SandboxUnreachable => {
            format!("go-judge unreachable at {}", cfg.judge_url)
        }
        e => format!("language registry: {e}"),
    })?);
    ae_worker::probe_sql_execution(&registry).await;
    let (up, down): (Vec<_>, Vec<_>) = registry.catalogue().into_iter().partition(|l| l.available);
    tracing::info!(
        available = ?up.iter().map(|l| l.id.as_str()).collect::<Vec<_>>(),
        unavailable = ?down.iter().map(|l| l.id.as_str()).collect::<Vec<_>>(),
        "language self-tests done"
    );

    let mut sup = Supervisor::default();
    let sql_registry = registry.clone();
    sup.spawn("SQL execution availability", async move {
        loop {
            tokio::time::sleep(REFRESH_INTERVAL).await;
            ae_worker::probe_sql_execution(&sql_registry).await;
        }
    });
    sup.adopt(
        "language refresher",
        registry
            .clone()
            .spawn_refresher(sandbox.clone(), REFRESH_INTERVAL),
    );
    sup.adopt(
        "queue sampler",
        spawn_queue_sampler(
            queue.clone(),
            // The sampler also exports ac_webhook_callbacks_dropped, which the alert on it
            // depends on, so it gets the database in every configuration and not only when
            // the fair queue is on. `scheduled_metrics` stays harmless with the fair queue
            // off: it only counts payload rows with work_units > 0, and those are written
            // for scheduled intakes, which this path does not use.
            (!shadow).then(|| db.clone()),
            QUEUE_SAMPLE,
        ),
    );
    if !shadow && role.worker() && cfg.db_retention_days > 0 {
        sup.adopt(
            "retention pruner",
            crate::retention::spawn_retention_pruner(
                db.clone(),
                cfg.db_retention_days,
                token.clone(),
            ),
        );
    }
    // Shared by the debug listener's /readyz and, when there is one, the gateway's.
    let ready = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let debug = bind_debug(&cfg).await?;
    let stop = http_stop.clone().cancelled_owned();
    let debug_ready = ready.clone();
    let debug_db = db.clone();
    let debug = tokio::spawn(async move {
        axum::serve(
            debug,
            ae_gateway::metrics_router_with_deps(debug_ready, debug_db),
        )
        .with_graceful_shutdown(stop)
        .await
        .map_err(|e| format!("debug server: {e}"))
    });

    // Public HTTP: up for probes now, ready only after pre-warm.
    let mut http = None;
    let state = if role.gateway() {
        let auth = AuthLayer::from_config(&cfg, Arc::new(db.clone()))
            .await
            .map_err(|e| format!("auth middleware init failed: {e}"))?;
        let mut state = AppState::new(
            &cfg,
            db.clone(),
            queue.clone(),
            sandbox.clone(),
            registry.clone(),
            auth,
            redis.clone(),
        );
        state.ready = ready.clone();
        if !role.worker() {
            let drain = state.drain().clone();
            let db = db.clone();
            sup.spawn("gateway completion rate", async move {
                let mut tick = tokio::time::interval(Duration::from_secs(5));
                loop {
                    tick.tick().await;
                    if let Ok(Ok(rate)) =
                        tokio::time::timeout(Duration::from_secs(2), db.terminal_drain_rate()).await
                    {
                        drain.record_shared_rate(rate);
                    }
                }
            });
        }
        let listener = tokio::net::TcpListener::bind(&cfg.gateway_addr)
            .await
            .map_err(|e| format!("gateway listen {}: {e}", cfg.gateway_addr))?;
        tracing::info!(addr = %cfg.gateway_addr, "gateway listening");
        let app = ae_gateway::router(state.clone());
        let stop = http_stop.clone().cancelled_owned();
        http = Some(tokio::spawn(async move {
            ae_gateway::serve(listener, app, stop)
                .await
                .map_err(|e| format!("gateway: {e}"))
        }));
        Some(state)
    } else {
        None
    };

    if or_stop(&token, prewarm(sandbox.as_ref(), cfg.prewarm))
        .await
        .is_none()
    {
        http_stop.cancel();
        sup.shutdown().await;
        return interrupted();
    }

    // Workers.
    let mut draining: Vec<JoinHandle<()>> = Vec::new();
    let worker_exit = CancellationToken::new();
    if role.worker() {
        let (store, bus): (Arc<dyn Store>, Arc<dyn Bus>) = match sink {
            Some(sink) => (
                Arc::new(ShadowStore {
                    db: db.clone(),
                    sink,
                }),
                Arc::new(ShadowBus(queue.clone())),
            ),
            None => (
                Arc::new(db.clone()),
                Arc::new(ae_worker::DurableBus {
                    db: db.clone(),
                    queue: queue.clone(),
                }),
            ),
        };
        let mut opts = WorkerOptions::from_config(&cfg);
        opts.shutdown_grace = DRAIN_GRACE;
        opts.observer = match &state {
            Some(st) => st.worker_observer(),
            None => {
                ae_core::observe::Observer(Arc::new(WorkerMetrics::new(Arc::new(Drain::new()))))
            }
        };
        let worker = Worker::new(store, bus, sandbox.clone(), registry.clone(), opts);
        sup.spawn("scheduler budget gauge", budget_gauge(worker.clone()));
        if !shadow {
            if ["EXEC_MYSQL_URL", "EXEC_POSTGRES_URL"]
                .into_iter()
                .any(|key| std::env::var(key).is_ok_and(|url| !url.is_empty()))
            {
                sup.adopt(
                    "SQL scope reaper",
                    tokio::spawn(ae_worker::sql_runner::reap_sql_scopes()),
                );
            }
            sup.adopt("orphan reaper", queue.spawn_reaper(db.clone()));
            sup.adopt(
                "terminal delivery",
                tokio::spawn(ae_worker::dispatch_terminal_deliveries(
                    db.clone(),
                    queue.clone(),
                )),
            );
            draining.push(spawn_legacy_drain(
                queue.clone(),
                worker.clone(),
                token.clone(),
            ));
        }
        let exit = worker_exit.clone().drop_guard();
        let run = worker.run(token.clone());
        draining.push(tokio::spawn(async move {
            // Fires on return or panic, so a worker loop dying alone is not silent.
            let _exit = exit;
            run.await;
        }));
    }

    ready.store(true, std::sync::atomic::Ordering::SeqCst);
    tracing::info!(role = ?role, shadow, "engine ready");

    // Runs until a signal, or until a listener or supervised task dies. A listener that
    // finished is taken out so it is not awaited twice.
    let mut http = http;
    let mut debug = Some(debug);
    let failure = tokio::select! {
        () = token.cancelled() => None,
        (name, why) = sup.failure() => Some(format!("{name}: {why}")),
        // Ignored once shutdown was requested: workers then exit on purpose.
        () = worker_exit.cancelled() => {
            (!token.is_cancelled()).then(|| "worker: loop exited".to_owned())
        }
        r = finished(&mut debug) => Some(format!("metrics server: {r}")),
        r = finished(&mut http) => Some(format!("public server: {r}")),
    };
    if let Some(f) = &failure {
        tracing::error!(component = %f, "background task exited unexpectedly; shutting down");
    }
    token.cancel();
    tracing::info!("shutting down");
    ready.store(false, std::sync::atomic::Ordering::SeqCst);
    // Workers stop reading at once and get the grace period for in-flight jobs; HTTP keeps
    // serving (not ready) meanwhile so clients can still read results.
    tracing::info!("waiting for in-flight jobs to complete");
    match tokio::time::timeout(DRAIN_GRACE + HTTP_CLOSE, join_all(draining)).await {
        Ok(_) => tracing::info!("all workers stopped"),
        Err(_) => tracing::warn!("worker drain timeout, proceeding with shutdown"),
    }
    // Now close the listeners; open connections (SSE) get a short window.
    http_stop.cancel();
    for h in [http, debug].into_iter().flatten() {
        let mut h = h;
        if tokio::time::timeout(HTTP_CLOSE, &mut h).await.is_err() {
            h.abort();
        }
    }
    sup.shutdown().await;
    signals.abort();
    tracing::info!("shutdown complete");
    failure.map_or(Ok(()), |f| Err(format!("background task failed: {f}")))
}

/// Waits for a server task to finish and takes it out of `slot`; pending when empty.
async fn finished(slot: &mut Option<JoinHandle<Result<(), String>>>) -> String {
    let Some(h) = slot.as_mut() else {
        return std::future::pending().await;
    };
    let r = h.await;
    *slot = None;
    match r {
        Ok(Ok(())) => "exited".to_owned(),
        Ok(Err(e)) => e,
        Err(e) => e.to_string(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashMap;

    #[test]
    fn a_gateway_without_workers_must_be_given_a_queue_depth() {
        let m: HashMap<String, String> = HashMap::new();
        let cfg = Config::from_map(&m).unwrap();
        let err = check_admission_depth(crate::Role::Gateway, &cfg).unwrap_err();
        assert!(
            err.contains("AC_ADMISSION_MAX_QUEUE_DEPTH"),
            "the error has to name the setting: {err}"
        );
        // The single-process role does run workers, so deriving the depth from them is a
        // statement about this process and stays allowed.
        assert!(check_admission_depth(crate::Role::All, &cfg).is_ok());
        let m: HashMap<String, String> = [(
            "AC_ADMISSION_MAX_QUEUE_DEPTH".to_owned(),
            "10000".to_owned(),
        )]
        .into();
        let cfg = Config::from_map(&m).unwrap();
        assert!(check_admission_depth(crate::Role::Gateway, &cfg).is_ok());
    }

    #[test]
    fn judge_timeout_follows_job_timeout_above_the_floor() {
        for (job, want) in [("10s", 120), ("0s", 120), ("300s", 330)] {
            let m: HashMap<String, String> = [("AC_JOB_TIMEOUT".to_owned(), job.to_owned())].into();
            let cfg = Config::from_map(&m).unwrap();
            assert_eq!(
                judge_request_timeout(&cfg),
                Duration::from_secs(want),
                "{job}"
            );
        }
    }
}
