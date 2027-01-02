//! JSON handlers: execute, get and cancel a submission, health, languages, readiness
//! (port of `internal/gateway/handler.go`; status codes, messages and bodies match Go).

use crate::admission::{Admission, Drain, Shed};
use crate::auth::{AuthLayer, Identity};
use crate::middleware::CorsLayer;
use crate::ratelimit::RateLimitLayer;
use crate::{json_error, metrics};
use ae_core::Config;
use ae_core::eventlog::{Event, EventType};
use ae_core::model::{Checker, DEFAULT_TENANT_ID, Job, Limits, Status, Submission};
use ae_core::observe::Observer;
use ae_db::Db;
use ae_queue::{JobSpec, Queue, TestData, TestSet, new_stream_token};
use ae_sandbox::{
    MAX_RUN_CPU, MAX_RUN_MEM, MAX_RUN_PROCS, MAX_RUN_STACK, MIN_RUN_CPU, MIN_RUN_MEM,
    MIN_RUN_PROCS, MIN_RUN_STACK, Registry, Sandbox,
};
use axum::Extension;
use axum::body::Body;
use axum::extract::{Path, Query, State};
use axum::http::{HeaderMap, HeaderValue, StatusCode, header};
use axum::response::{IntoResponse, Response};
use futures_util::StreamExt;
use redis::aio::ConnectionManager;
use serde::{Deserialize, Deserializer, Serialize};
use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};
use tokio::sync::{OwnedSemaphorePermit, Semaphore};

pub const MAX_SOURCE_SIZE: usize = 64 * 1024;
pub const MAX_TESTS: usize = 100;
pub const MAX_TEST_DATA_SIZE: usize = 8 << 20;
pub const MAX_BODY_SIZE: usize = 64 << 20;
pub const MAX_IDEMPOTENCY_KEY_LEN: usize = 255;
pub const MAX_CALLBACK_SECRET_LEN: usize = 256;
/// Concurrent execute handlers (Go's `ingestSem`), so a burst cannot exhaust the PG pool.
pub const INGEST_CONCURRENCY: usize = 512;
const INGEST_BYTE_UNIT: usize = 64 << 10;
const INGEST_BYTE_BUDGET: usize = 256 << 20;
const BODY_READ_TIMEOUT: Duration = Duration::from_secs(10);
const MAX_FILES: usize = 10;
const MAX_FILES_BYTES: usize = 128 << 10;
const HEALTH_TIMEOUT: Duration = Duration::from_secs(5);
/// Bound on the readiness probe's database round trip.
const READY_PROBE: Duration = Duration::from_millis(1500);
const TOKEN_TIMEOUT: Duration = Duration::from_secs(2);
const PUBLISH_TIMEOUT: Duration = Duration::from_secs(3);

/// Everything the handlers share. Cheap to clone.
#[derive(Clone)]
pub struct AppState {
    pub db: Db,
    pub queue: Queue,
    pub sandbox: Arc<dyn Sandbox>,
    pub registry: Arc<Registry>,
    pub admission: Arc<Admission>,
    pub auth: AuthLayer,
    pub rate_limit: RateLimitLayer,
    /// Per-caller limit on the read and stream routes, so polling cannot be driven as a
    /// load generator the way `/execute` already cannot.
    pub read_limit: crate::ratelimit::ReadLimitLayer,
    pub cors: CorsLayer,
    /// Capacity [`INGEST_CONCURRENCY`]; an execute that cannot take a permit gets 429.
    pub ingest: Arc<Semaphore>,
    ingest_bytes: Arc<Semaphore>,
    pub ready: Arc<AtomicBool>,
    pub started: Instant,
    /// `workers.configured` in the health response.
    pub worker_count: usize,
    /// Jobs expire `queue_wait_timeout` after enqueue (`expires_at` on the stream entry):
    /// the time they may spend waiting for a worker, not the per-attempt execution budget.
    pub queue_wait_timeout: Duration,
    fair_queue_max_units: u32,
    submit_weight: u32,
    bulk_weight: u32,
}

impl AppState {
    /// Wires the layers from `cfg`: CORS origins, rate limits (on `redis`), admission
    /// at `cfg.max_queue_depth()` with a fresh [`Drain`].
    #[must_use]
    pub fn new(
        cfg: &Config,
        db: Db,
        queue: Queue,
        sandbox: Arc<dyn Sandbox>,
        registry: Arc<Registry>,
        auth: AuthLayer,
        redis: ConnectionManager,
    ) -> Self {
        let admission = Arc::new(Admission::new(
            queue.clone(),
            cfg.max_queue_depth(),
            Arc::new(Drain::new()),
        ));
        // The cap that sheds "server is busy" is derived from the gateway's own worker count,
        // which is a guess whenever workers run in other containers. Say the number out loud at
        // startup, so an operator can see it rather than infer it from 429s under load.
        tracing::info!(
            admission_queue_depth = cfg.max_queue_depth(),
            admission_queue_depth_configured = cfg.admission_max_queue_depth,
            workers = cfg.effective_workers(),
            "admission configured"
        );
        Self {
            db,
            queue,
            sandbox,
            registry,
            admission,
            auth,
            rate_limit: RateLimitLayer::from_config(cfg, redis.clone()),
            read_limit: crate::ratelimit::ReadLimitLayer::new(
                redis,
                crate::middleware::parse_trusted_proxies(&cfg.trusted_proxies),
            ),
            cors: CorsLayer::new(&cfg.cors_allowed_origins),
            ingest: Arc::new(Semaphore::new(INGEST_CONCURRENCY)),
            ingest_bytes: Arc::new(Semaphore::new(INGEST_BYTE_BUDGET / INGEST_BYTE_UNIT)),
            ready: Arc::new(AtomicBool::new(false)),
            started: Instant::now(),
            worker_count: cfg.effective_workers(),
            queue_wait_timeout: cfg.queue_wait_timeout,
            fair_queue_max_units: cfg.fair_queue_max_units,
            submit_weight: cfg.submit_weight,
            bulk_weight: cfg.bulk_weight,
        }
    }

    /// Job completions per second, read by admission control.
    #[must_use]
    pub fn drain(&self) -> &Arc<Drain> {
        self.admission.drain()
    }

    /// The hook the engine must put in `ae_worker::WorkerOptions::observer`: it records
    /// the job metrics and calls [`Drain::complete`] for every job a worker finishes, so
    /// the admission 429 `Retry-After` follows the real drain rate.
    #[must_use]
    pub fn worker_observer(&self) -> Observer {
        Observer(Arc::new(metrics::WorkerMetrics::new(self.drain().clone())))
    }

    /// `/readyz` answers 200 only after this is set (startup finished) and 503 again
    /// once it is cleared (draining for shutdown).
    pub fn set_ready(&self, ready: bool) {
        self.ready.store(ready, Ordering::SeqCst);
    }

    /// True when PostgreSQL answers within [`READY_PROBE`].
    ///
    /// Readiness follows PostgreSQL only. Redis is deliberately not part of it: with Redis
    /// down a submission is still accepted and stored, the durable dispatcher queues it, and
    /// results are read from PostgreSQL, so taking every pod out of the Service would turn a
    /// Redis restart into a total outage. `/api/v1/health` reports Redis as degraded instead.
    pub async fn dependencies_healthy(&self) -> bool {
        matches!(
            tokio::time::timeout(READY_PROBE, sqlx::query("SELECT 1").execute(self.db.pool()))
                .await,
            Ok(Ok(_))
        )
    }
}

/// JSON body with Go's `json.Encoder` trailing newline.
pub(crate) fn json_response<T: Serialize>(status: StatusCode, v: &T) -> Response {
    match serde_json::to_vec(v) {
        Ok(mut body) => {
            body.push(b'\n');
            (
                status,
                [(
                    header::CONTENT_TYPE,
                    HeaderValue::from_static("application/json"),
                )],
                body,
            )
                .into_response()
        }
        Err(_) => json_error(StatusCode::INTERNAL_SERVER_ERROR, "internal error"),
    }
}

fn bad(msg: &str) -> Response {
    json_error(StatusCode::BAD_REQUEST, msg)
}

fn ingest_busy() -> Response {
    let mut response = json_error(
        StatusCode::TOO_MANY_REQUESTS,
        "server is busy, try again later",
    );
    response
        .headers_mut()
        .insert(header::RETRY_AFTER, HeaderValue::from_static("1"));
    response
}

/// Go decodes JSON `null` as the zero value; serde would reject it for non-`Option`s.
fn nullable<'de, D: Deserializer<'de>, T: Default + Deserialize<'de>>(d: D) -> Result<T, D::Error> {
    Ok(Option::<T>::deserialize(d)?.unwrap_or_default())
}

#[derive(Deserialize, Default)]
#[serde(default)]
struct ExecuteRequest {
    #[serde(deserialize_with = "nullable")]
    language: String,
    #[serde(deserialize_with = "nullable")]
    source_code: String,
    idempotency_key: Option<String>,
    #[serde(deserialize_with = "nullable")]
    tests: Vec<TestInput>,
    time_limit_ms: Option<u64>,
    memory_limit_kb: Option<u64>,
    stack_limit_kb: Option<u64>,
    max_processes: Option<u64>,
    #[serde(deserialize_with = "nullable")]
    args: Vec<String>,
    #[serde(deserialize_with = "nullable")]
    checker: String,
    #[serde(deserialize_with = "nullable")]
    checker_code: String,
    #[serde(deserialize_with = "nullable")]
    checker_language: String,
    #[serde(deserialize_with = "nullable")]
    interactor_code: String,
    #[serde(deserialize_with = "nullable")]
    interactor_language: String,
    #[serde(deserialize_with = "nullable")]
    files: BTreeMap<String, String>,
    #[serde(deserialize_with = "nullable")]
    compiler_flags: Vec<String>,
    #[serde(deserialize_with = "nullable")]
    env: Vec<String>,
    #[serde(deserialize_with = "nullable")]
    callback_url: String,
    #[serde(deserialize_with = "nullable")]
    callback_secret: String,
    #[serde(deserialize_with = "nullable")]
    priority: String,
    /// `full`, `preview` (also the default for an empty value) or `none`.
    #[serde(deserialize_with = "nullable")]
    output: String,
    /// Only to reject legacy submit-mode requests.
    #[serde(deserialize_with = "nullable")]
    mode: String,
    problem_version_id: Option<String>,
}

#[derive(Deserialize, Default)]
#[serde(default)]
struct TestInput {
    #[serde(deserialize_with = "nullable")]
    input: String,
    #[serde(deserialize_with = "nullable")]
    expected_output: String,
    #[serde(deserialize_with = "nullable")]
    env: Vec<String>,
}

#[derive(Serialize)]
struct ExecuteResponse {
    job_id: String,
    #[serde(skip_serializing_if = "String::is_empty")]
    stream_token: String,
}

/// Like Go's `json.Decoder.Decode`: the first JSON value in the body, trailing bytes ignored.
fn decode_first(body: &[u8]) -> Option<ExecuteRequest> {
    serde_json::Deserializer::from_slice(body)
        .into_iter::<ExecuteRequest>()
        .next()?
        .ok()
}

#[cfg(test)]
mod traceparent_tests {
    use super::traceparent;
    use axum::http::{HeaderMap, HeaderValue};

    fn tp(v: &str) -> String {
        let mut h = HeaderMap::new();
        h.insert("traceparent", HeaderValue::from_str(v).unwrap());
        traceparent(&h)
    }

    #[test]
    fn accepts_only_well_formed_w3c_values() {
        let ok = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01";
        assert_eq!(tp(ok), ok);
        assert_eq!(traceparent(&HeaderMap::new()), "");
        for bad in [
            "01-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01",
            "00-00000000000000000000000000000000-00f067aa0ba902b7-01",
            "00-4bf92f3577b34da6a3ce929d0e0e4736-0000000000000000-01",
            "00-4BF92F3577B34DA6A3CE929D0E0E4736-00f067aa0ba902b7-01",
            "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7",
            "garbage",
        ] {
            assert_eq!(tp(bad), "", "{bad}");
        }
    }

    #[test]
    fn with_otel_the_job_gets_the_gateway_span_in_the_callers_trace() {
        use opentelemetry::trace::TracerProvider as _;
        use tracing_subscriber::layer::SubscriberExt;
        opentelemetry::global::set_text_map_propagator(
            opentelemetry_sdk::propagation::TraceContextPropagator::new(),
        );
        let provider = opentelemetry_sdk::trace::SdkTracerProvider::builder().build();
        let sub = tracing_subscriber::registry()
            .with(tracing_opentelemetry::layer().with_tracer(provider.tracer("t")));
        tracing::subscriber::with_default(sub, || {
            let incoming = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01";
            let mut h = HeaderMap::new();
            h.insert("traceparent", HeaderValue::from_static(incoming));
            let (_span, job) = super::execute_span(&h);
            let p: Vec<&str> = job.split('-').collect();
            assert_eq!(p[1], "4bf92f3577b34da6a3ce929d0e0e4736", "{job}");
            assert_ne!(
                p[2], "00f067aa0ba902b7",
                "parent is the gateway span: {job}"
            );

            let (_span, job) = super::execute_span(&HeaderMap::new());
            assert_eq!(tp(&job), job, "root span context is valid: {job}");
        });
    }

    #[test]
    fn new_traceparents_are_valid_and_distinct() {
        let a = super::new_traceparent();
        let b = super::new_traceparent();
        assert_ne!(a, b);
        assert_eq!(tp(&a), a, "well formed");
    }
}

#[cfg(test)]
mod nul_tests {
    use super::{ExecuteRequest, TestInput, nul_field};
    use std::collections::BTreeMap;

    fn source(code: &str) -> ExecuteRequest {
        ExecuteRequest {
            source_code: code.to_owned(),
            ..ExecuteRequest::default()
        }
    }

    #[test]
    fn names_the_field_that_carries_a_nul_byte() {
        assert_eq!(nul_field(&source("print(1)")), None);
        assert_eq!(
            nul_field(&source("print(\u{0})")).as_deref(),
            Some("source_code")
        );

        let mut r = source("print(1)");
        r.tests = vec![
            TestInput {
                input: "1\n".to_owned(),
                ..TestInput::default()
            },
            TestInput {
                expected_output: "2\u{0}".to_owned(),
                ..TestInput::default()
            },
        ];
        assert_eq!(nul_field(&r).as_deref(), Some("tests[1].expected_output"));

        let mut r = source("print(1)");
        r.tests = vec![TestInput {
            input: "1\u{0}".to_owned(),
            ..TestInput::default()
        }];
        assert_eq!(nul_field(&r).as_deref(), Some("tests[0].input"));

        let mut r = source("print(1)");
        r.checker_code = "\u{0}".to_owned();
        assert_eq!(nul_field(&r).as_deref(), Some("checker_code"));

        let mut r = source("print(1)");
        r.interactor_code = "\u{0}".to_owned();
        assert_eq!(nul_field(&r).as_deref(), Some("interactor_code"));

        let mut r = source("print(1)");
        r.files = BTreeMap::from([("in.txt".to_owned(), "a\u{0}b".to_owned())]);
        assert_eq!(nul_field(&r).as_deref(), Some("files[in.txt]"));
    }
}

fn valid_checker(s: &str) -> bool {
    matches!(s, "" | "exact" | "token" | "float" | "none" | "custom")
}

fn valid_output(s: &str) -> bool {
    matches!(s, "" | "full" | "preview" | "none")
}

fn valid_priority(s: &str) -> bool {
    matches!(s, "" | "run" | "submit" | "bulk")
}

/// The request field holding a U+0000 byte, if any. PostgreSQL `text` rejects that byte
/// (SQLSTATE 22021), so a request carrying one could never be stored or judged.
fn nul_field(req: &ExecuteRequest) -> Option<String> {
    let nul = |s: &str| s.contains('\0');
    if nul(&req.source_code) {
        return Some("source_code".to_owned());
    }
    for (i, t) in req.tests.iter().enumerate() {
        if nul(&t.input) {
            return Some(format!("tests[{i}].input"));
        }
        if nul(&t.expected_output) {
            return Some(format!("tests[{i}].expected_output"));
        }
    }
    if let Some(key) = &req.idempotency_key
        && nul(key)
    {
        return Some("idempotency_key".to_owned());
    }
    if nul(&req.checker_code) {
        return Some("checker_code".to_owned());
    }
    if nul(&req.interactor_code) {
        return Some("interactor_code".to_owned());
    }
    req.files
        .iter()
        .find(|(_, contents)| nul(contents))
        .map(|(name, _)| format!("files[{name}]"))
}

/// Go's `url.ParseRequestURI` followed by the http(s) scheme check: the scheme is
/// matched case-insensitively and ASCII control characters are rejected. The SSRF guard
/// runs at dispatch in the worker, as in Go.
fn valid_callback_url(s: &str) -> bool {
    let Some((scheme, _)) = s.split_once(':') else {
        return false;
    };
    let scheme = scheme.to_ascii_lowercase();
    (scheme == "http" || scheme == "https") && !s.chars().any(|c| c.is_ascii_control())
}

fn unix_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| i64::try_from(d.as_millis()).unwrap_or(i64::MAX))
}

/// Checks a limit given in `unit`s against the byte or nanosecond range.
fn scaled(v: Option<u64>, unit: u64, min: u64, max: u64) -> Result<u64, ()> {
    match v {
        None => Ok(0),
        Some(v) => match v.checked_mul(unit) {
            Some(x) if (min..=max).contains(&x) => Ok(x),
            _ => Err(()),
        },
    }
}

/// The request's W3C `traceparent` header when well formed (version `00`, non-zero
/// trace and span ids), else empty. It travels with the job so worker spans join the trace.
#[must_use]
pub fn traceparent(headers: &HeaderMap) -> String {
    let Some(v) = headers.get("traceparent").and_then(|v| v.to_str().ok()) else {
        return String::new();
    };
    let parts: Vec<&str> = v.split('-').collect();
    let hex = |s: &str, n: usize| {
        s.len() == n
            && s.bytes()
                .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
            && s.bytes().any(|b| b != b'0')
    };
    match parts.as_slice() {
        ["00", trace, span, flags]
            if hex(trace, 32)
                && hex(span, 16)
                && flags.len() == 2
                && flags.bytes().all(|b| b.is_ascii_hexdigit()) =>
        {
            v.to_owned()
        }
        _ => String::new(),
    }
}

/// The `execute` request span and the traceparent its job carries. A well-formed
/// incoming `traceparent` is the span's parent. With an OpenTelemetry layer the job gets
/// this span's context, so worker spans are its children; without one the incoming
/// value is forwarded, or a fresh trace is started when there is none.
fn execute_span(headers: &HeaderMap) -> (tracing::Span, String) {
    use opentelemetry::trace::TraceContextExt;
    use tracing_opentelemetry::OpenTelemetrySpanExt;
    let incoming = traceparent(headers);
    let span = tracing::info_span!("execute", traceparent = tracing::field::Empty);
    if !incoming.is_empty() {
        let carrier = HashMap::from([("traceparent".to_owned(), incoming.clone())]);
        let cx = opentelemetry::global::get_text_map_propagator(|p| p.extract(&carrier));
        if let Err(e) = span.set_parent(cx) {
            tracing::debug!(error = %e, "execute span: trace parent not set");
        }
    }
    let cx = span.context();
    let sc = cx.span().span_context().clone();
    let tp = if sc.is_valid() {
        format!(
            "00-{}-{}-{:02x}",
            sc.trace_id(),
            sc.span_id(),
            sc.trace_flags().to_u8()
        )
    } else if !incoming.is_empty() {
        incoming
    } else {
        new_traceparent()
    };
    span.record("traceparent", tp.as_str());
    (span, tp)
}

/// A random sampled W3C traceparent (non-zero ids).
fn new_traceparent() -> String {
    let trace: u128 = rand::random::<u128>().max(1);
    let span: u64 = rand::random::<u64>().max(1);
    format!("00-{trace:032x}-{span:016x}-01")
}

/// `POST /api/v1/execute`, inside its own root span (see [`execute_span`]).
pub async fn execute(
    st: State<AppState>,
    identity: Option<Extension<Identity>>,
    peer: Option<Extension<axum::extract::ConnectInfo<std::net::SocketAddr>>>,
    headers: HeaderMap,
    body: Body,
) -> Response {
    use tracing::Instrument;
    let (span, tp) = execute_span(&headers);
    execute_traced(st, identity, peer, headers, body, tp)
        .instrument(span)
        .await
}

#[allow(clippy::too_many_lines)]
async fn execute_traced(
    State(st): State<AppState>,
    identity: Option<Extension<Identity>>,
    peer: Option<Extension<axum::extract::ConnectInfo<std::net::SocketAddr>>>,
    headers: HeaderMap,
    body: Body,
    job_traceparent: String,
) -> Response {
    // Starting up or draining for shutdown: take no new work; every other route keeps serving.
    if !st.ready.load(Ordering::SeqCst) {
        let mut r = json_error(StatusCode::SERVICE_UNAVAILABLE, "engine is not ready");
        r.headers_mut()
            .insert(header::RETRY_AFTER, HeaderValue::from_static("5"));
        return r;
    }
    let ct = headers
        .get(header::CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .unwrap_or_default();
    if !ct.starts_with("application/json") {
        return json_error(
            StatusCode::UNSUPPORTED_MEDIA_TYPE,
            "Content-Type must be application/json",
        );
    }
    let Ok(_permit) = st.ingest.clone().try_acquire_owned() else {
        return ingest_busy();
    };
    let identity = identity.map(|Extension(i)| i);
    if let Err(response) = st
        .rate_limit
        .check(
            identity.as_ref(),
            peer.map(|Extension(c)| c.0.ip()),
            &headers,
        )
        .await
    {
        return *response;
    }
    // Byte capacity is reserved from the bytes that actually arrive, not from a declared
    // Content-Length: a chunked request declares none, so reserving the maximum up front
    // would let four stalled uploads hold the whole budget for bodies that never come.
    let mut buf: Vec<u8> = Vec::new();
    let mut _permits: Vec<OwnedSemaphorePermit> = Vec::new();
    let mut reserved = 0u32;
    let read = async {
        let mut chunks = body.into_data_stream();
        while let Some(chunk) = chunks.next().await {
            let Ok(chunk) = chunk else {
                return Err(bad("invalid JSON"));
            };
            let new_len = buf.len().saturating_add(chunk.len());
            if new_len > MAX_BODY_SIZE {
                return Err(bad("invalid JSON"));
            }
            // Take the budget for the bytes about to be copied, not for the bytes already
            // copied. Charging after the extend let one oversized chunk allocate outside the
            // ingest budget and only be accounted for once it was already resident.
            let units = u32::try_from(new_len.div_ceil(INGEST_BYTE_UNIT)).unwrap_or(u32::MAX);
            if units > reserved {
                let Ok(permit) = st
                    .ingest_bytes
                    .clone()
                    .try_acquire_many_owned(units - reserved)
                else {
                    return Err(ingest_busy());
                };
                _permits.push(permit);
                reserved = units;
            }
            buf.extend_from_slice(&chunk);
        }
        Ok(())
    };
    match tokio::time::timeout(BODY_READ_TIMEOUT, read).await {
        Ok(Ok(())) => {}
        Ok(Err(response)) => return response,
        Err(_) => return bad("request body timed out"),
    }
    let Some(mut req) = decode_first(&buf) else {
        return bad("invalid JSON");
    };
    drop(buf);

    if (!req.mode.is_empty() && req.mode != "run")
        || req
            .problem_version_id
            .as_deref()
            .is_some_and(|p| !p.is_empty())
    {
        return bad(
            "mode=submit and problem_version_id are no longer supported; send tests in the request body",
        );
    }
    let langs = st.registry.languages();
    let Some(lang) = langs.get(&req.language) else {
        return bad("unsupported language");
    };
    if st.registry.get(&req.language).is_none() {
        return bad(&format!(
            "language {} is not installed on this engine",
            req.language
        ));
    }
    if matches!(req.language.as_str(), "postgres" | "mysql")
        && (req.checker == "custom"
            || !req.checker_code.is_empty()
            || !req.interactor_code.is_empty()
            || !req.files.is_empty()
            || !req.env.is_empty()
            || req.tests.iter().any(|test| !test.env.is_empty())
            || req.stack_limit_kb.is_some()
            || req.max_processes.is_some())
    {
        return bad(
            "SQL execution supports built-in checkers and statement limits without sandbox program options",
        );
    }
    if req.source_code.is_empty() {
        return bad("source_code is required");
    }
    if req.source_code.len() > MAX_SOURCE_SIZE {
        return bad("source_code exceeds 64KB");
    }
    if req.tests.is_empty() {
        return bad("at least one test is required");
    }
    if req.tests.len() > MAX_TESTS {
        return bad("too many tests (max 100)");
    }
    if req
        .tests
        .iter()
        .any(|t| t.input.len() > MAX_TEST_DATA_SIZE || t.expected_output.len() > MAX_TEST_DATA_SIZE)
    {
        return bad("test input/output exceeds 8MB");
    }
    if let Some(field) = nul_field(&req) {
        return bad(&format!("{field} must not contain a NUL byte (U+0000)"));
    }
    if let Err(e) = ae_sandbox::validate_env(&req.env, langs) {
        return bad(&format!("env: {e}"));
    }
    // The submission-level env is merged into each test here, once, and re-validated:
    // the caps apply to what actually reaches the sandbox.
    let mut test_envs = Vec::with_capacity(req.tests.len());
    for (i, t) in req.tests.iter().enumerate() {
        if let Err(e) = ae_sandbox::validate_env(&t.env, langs) {
            return bad(&format!("tests[{i}].env: {e}"));
        }
        let merged = ae_sandbox::merge_env(&req.env, &t.env);
        if let Err(e) = ae_sandbox::validate_env(&merged, langs) {
            return bad(&format!("tests[{i}].env: {e}"));
        }
        test_envs.push(merged);
    }
    if !valid_checker(&req.checker) {
        return bad("checker must be one of: exact, token, float, custom");
    }
    if req.checker == "custom" || !req.checker_code.is_empty() {
        if req.checker_code.is_empty() {
            return bad("checker_code is required when checker is custom");
        }
        if req.checker_code.len() > MAX_SOURCE_SIZE {
            return bad("checker_code exceeds 64KB");
        }
        if req.checker_language.is_empty() {
            "python".clone_into(&mut req.checker_language);
        }
        if langs.get(&req.checker_language).is_none() {
            return bad("unsupported checker_language");
        }
        if st.registry.get(&req.checker_language).is_none() {
            return bad(&format!(
                "checker_language {} is not installed on this engine",
                req.checker_language
            ));
        }
        "custom".clone_into(&mut req.checker);
    }
    if !req.interactor_code.is_empty() {
        if req.interactor_code.len() > MAX_SOURCE_SIZE {
            return bad("interactor_code exceeds 64KB");
        }
        if req.interactor_language.is_empty() {
            "python".clone_into(&mut req.interactor_language);
        }
        if langs.get(&req.interactor_language).is_none() {
            return bad("unsupported interactor_language");
        }
        if st.registry.get(&req.interactor_language).is_none() {
            return bad(&format!(
                "interactor_language {} is not installed on this engine",
                req.interactor_language
            ));
        }
    }
    if !req.files.is_empty()
        && let Err(e) = ae_sandbox::validate_files(&req.files, MAX_FILES, MAX_FILES_BYTES)
    {
        return bad(&e);
    }
    if !req.compiler_flags.is_empty()
        && let Err(e) = ae_sandbox::validate_compiler_flags(lang, &req.compiler_flags)
    {
        return bad(&e);
    }
    if !req.callback_url.is_empty() {
        if !valid_callback_url(&req.callback_url) {
            return bad("invalid callback_url");
        }
        if req.callback_secret.is_empty() {
            tracing::warn!(
                job_hint = %req.language,
                "callback_url set without callback_secret; webhook deliveries will be unsigned"
            );
        }
    }
    if req.callback_secret.len() > MAX_CALLBACK_SECRET_LEN {
        return bad("callback_secret exceeds 256 bytes");
    }
    if !valid_output(&req.output) {
        return bad("output must be one of: full, preview, none");
    }
    if !valid_priority(&req.priority) {
        return bad("priority must be one of: run, submit, bulk");
    }
    let Ok(cpu_ns) = scaled(req.time_limit_ms, 1_000_000, MIN_RUN_CPU, MAX_RUN_CPU) else {
        return bad("time_limit_ms must be between 100 and 20000");
    };
    let Ok(mem_bytes) = scaled(req.memory_limit_kb, 1024, MIN_RUN_MEM, MAX_RUN_MEM) else {
        return bad("memory_limit_kb must be between 16384 and 2097152");
    };
    let Ok(stack_bytes) = scaled(req.stack_limit_kb, 1024, MIN_RUN_STACK, MAX_RUN_STACK) else {
        return bad("stack_limit_kb must be between 1024 and 1048576");
    };
    let Ok(procs) = scaled(req.max_processes, 1, MIN_RUN_PROCS, MAX_RUN_PROCS) else {
        return bad("max_processes must be between 1 and 512");
    };
    if let Err(e) = ae_sandbox::validate_args(&req.args) {
        return bad(&format!("args: {e}"));
    }
    if !req.args.is_empty() && lang.placement.stdin_is_source {
        return bad(&format!("args are not supported for {}", req.language));
    }

    let stream = match req.priority.as_str() {
        "submit" if !st.queue.submit_stream().is_empty() => st.queue.submit_stream(),
        "bulk" if !st.queue.bulk_stream().is_empty() => st.queue.bulk_stream(),
        _ => st.queue.run_stream(),
    }
    .to_owned();
    let scheduled = (st.fair_queue_max_units > 0).then(|| {
        let weight = match req.priority.as_str() {
            "submit" if !st.queue.submit_stream().is_empty() => st.submit_weight,
            "bulk" if !st.queue.bulk_stream().is_empty() => st.bulk_weight,
            _ => 1,
        };
        let cpu = if cpu_ns == 0 {
            lang.limits().cpu
        } else {
            cpu_ns
        };
        let actions = 1
            + u64::from(!req.checker_code.is_empty())
            + u64::from(!req.interactor_code.is_empty());
        let cases = u64::try_from(req.tests.len()).unwrap_or(u64::MAX);
        let work = 1 + cases
            .saturating_mul(cpu.div_ceil(100_000_000))
            .saturating_mul(actions);
        ae_db::ScheduledIntake {
            work_units: i32::try_from(work).unwrap_or(i32::MAX),
            tier_weight: i32::try_from(weight.clamp(1, 4096)).unwrap_or(1),
            max_units: i64::from(st.fair_queue_max_units),
        }
    });
    if scheduled.is_none()
        && let Err(shed) = st.admission.check(&stream, 1.0).await
    {
        return shed.into_response();
    }

    let id = uuid::Uuid::now_v7().to_string();
    let mut sub = Submission {
        id: id.clone(),
        tenant_id: DEFAULT_TENANT_ID.to_owned(),
        user_id: None,
        idempotency_key: None,
        language: req.language.clone(),
        source_code: std::mem::take(&mut req.source_code),
        status: Status::Queued,
        verdict: None,
        compile_stderr: String::new(),
        cpu_time_ns: 0,
        memory_bytes: 0,
        test_count: 0,
        tests_passed: 0,
        created_at: 0,
        updated_at: 0,
    };
    if let Some(i) = &identity {
        sub.tenant_id = i.tenant_id.to_string();
        sub.user_id = Some(i.user_id.to_string());
    }
    if let Some(k) = req.idempotency_key.take().filter(|k| !k.is_empty()) {
        if k.len() > MAX_IDEMPOTENCY_KEY_LEN {
            return bad("idempotency_key exceeds 255 bytes");
        }
        sub.idempotency_key = Some(k);
    }

    let set = TestSet {
        tests: req
            .tests
            .into_iter()
            .zip(test_envs)
            .map(|(t, env)| TestData {
                input: t.input,
                expected_output: t.expected_output,
                env,
            })
            .collect(),
        checker_code: req.checker_code,
        checker_language: req.checker_language,
        interactor_code: req.interactor_code,
        interactor_language: req.interactor_language,
        files: req.files,
        compiler_flags: req.compiler_flags,
        callback_url: req.callback_url,
        callback_secret: req.callback_secret,
        output_mode: req.output,
        traceparent: job_traceparent,
    };
    let timeout_ms = i64::try_from(st.queue_wait_timeout.as_millis()).unwrap_or(i64::MAX);
    let expires_at_ms = unix_ms().saturating_add(timeout_ms);
    let mut spec = JobSpec {
        limits: Limits {
            cpu_ns,
            mem_bytes,
            stack_bytes,
            procs,
            args: req.args,
        },
        checker: Checker::from_name(&req.checker),
        set,
    };
    let payload = match st.queue.encode_execution_input(&mut spec) {
        Ok(payload) => payload,
        Err(error) => {
            tracing::error!(%error, "encode execution input failed");
            return json_error(StatusCode::INTERNAL_SERVER_ERROR, "internal error");
        }
    };
    let stream_token = new_stream_token();
    let callback = match st.queue.encode_callback(&spec.set) {
        Ok(callback) => callback,
        Err(error) => {
            tracing::error!(%error, "encode callback failed");
            return json_error(StatusCode::INTERNAL_SERVER_ERROR, "internal error");
        }
    };
    // Idempotency scope: the user when there is one, else the API key that made the request,
    // so a retry from a key-authenticated caller returns the job it already created. No
    // identity and no matching key means no principal, and therefore no deduplication, which
    // is what an anonymous caller had before: one shared scope would let two unrelated
    // callers collide on a key.
    let principal = match &identity {
        Some(i) => Some(i.user_id.to_string()),
        None => st.auth.api_key_principal(&headers),
    };
    let job_id = match st
        .db
        .accept_with_dispatch_as(
            &sub,
            &payload,
            callback.as_deref(),
            &stream_token,
            ae_db::Dispatch {
                stream: &stream,
                expires_at_ms,
                scheduled,
            },
            principal.as_deref(),
        )
        .await
    {
        Ok((job_id, true)) => job_id,
        Ok((job_id, false)) => {
            return json_response(
                StatusCode::OK,
                &ExecuteResponse {
                    job_id,
                    stream_token: String::new(),
                },
            );
        }
        Err(ae_db::Error::IdempotencyConflict) => {
            // The key is held by a row this caller cannot see: a submission written before the
            // principal existed, or by the Go engine. Telling them "internal error" would send
            // them looking for a bug during an exam.
            return json_error(
                StatusCode::CONFLICT,
                "idempotency key already used by a submission this credential cannot read",
            );
        }
        Err(ae_db::Error::QueueCapacity) => {
            return Shed {
                retry_after: Duration::from_secs(10),
            }
            .into_response();
        }
        Err(error) => {
            tracing::error!(%error, "accept execution failed");
            return json_error(StatusCode::INTERNAL_SERVER_ERROR, "internal error");
        }
    };
    drop(payload);
    if scheduled.is_some() {
        let event = Event::new(&job_id, EventType::Queued, None);
        if !matches!(
            tokio::time::timeout(PUBLISH_TIMEOUT, st.queue.publish(&event)).await,
            Ok(Ok(()))
        ) {
            tracing::warn!(submission_id = %job_id, "queued event projection failed");
        }
        return json_response(
            StatusCode::CREATED,
            &ExecuteResponse {
                job_id,
                stream_token,
            },
        );
    }
    let job = Job {
        job_id: job_id.clone(),
        submission_id: job_id.clone(),
        language: sub.language,
        source: sub.source_code,
        limits: spec.limits,
        checker: spec.checker,
        tests_key: format!("ac:tests:{job_id}"),
        expires_at: Some(expires_at_ms),
    };
    if !matches!(
        tokio::time::timeout(
            PUBLISH_TIMEOUT,
            st.queue
                .enqueue_with_stream_token(&job, &spec.set, &stream, &stream_token),
        )
        .await,
        Ok(Ok(()))
    ) {
        tracing::warn!(submission_id = %job_id, "Redis notification failed; durable dispatch will retry");
    }
    json_response(
        StatusCode::CREATED,
        &ExecuteResponse {
            job_id,
            stream_token,
        },
    )
}

/// Constant-time token check with a bound on the Redis round trip (fails closed).
pub(crate) async fn verify_token(st: &AppState, job_id: &str, token: &str) -> bool {
    if token.is_empty() {
        return false;
    }
    if matches!(
        tokio::time::timeout(TOKEN_TIMEOUT, st.queue.verify_stream_token(job_id, token)).await,
        Ok(true)
    ) {
        return true;
    }
    matches!(
        tokio::time::timeout(TOKEN_TIMEOUT, st.db.verify_execution_token(job_id, token)).await,
        Ok(Ok(Some(true)))
    )
}

/// Same tenant and user for authenticated callers (404 otherwise, so ids do not leak); the
/// job's stream token, or the API key that created the job, for everyone else (401).
///
/// The key path is principal equality, not tenant equality: every key-authenticated
/// submission carries the default tenant, so a tenant check would let one key read every other
/// key caller's jobs and any user whose tenant is the default.
async fn check_ownership(
    st: &AppState,
    sub: &Submission,
    identity: Option<&Identity>,
    token: &str,
    principal: Option<&str>,
) -> Result<(), Box<Response>> {
    if let Some(i) = identity {
        let owner = sub.tenant_id == i.tenant_id.to_string()
            && sub.user_id.as_deref() == Some(i.user_id.to_string().as_str());
        return if owner {
            Ok(())
        } else {
            Err(Box::new(json_error(StatusCode::NOT_FOUND, "not found")))
        };
    }
    if verify_token(st, &sub.id, token).await {
        return Ok(());
    }
    if let Some(principal) = principal
        && st
            .db
            .submission_principal(&sub.id)
            .await
            .ok()
            .flatten()
            .as_deref()
            == Some(principal)
    {
        return Ok(());
    }
    Err(Box::new(json_error(
        StatusCode::UNAUTHORIZED,
        "invalid or missing stream_token",
    )))
}

/// Parses the path id, loads the submission and checks the caller may see it.
async fn owned_submission(
    st: &AppState,
    raw_id: &str,
    identity: Option<&Identity>,
    query: &HashMap<String, String>,
    headers: &HeaderMap,
) -> Result<Submission, Box<Response>> {
    let Ok(id) = uuid::Uuid::parse_str(raw_id) else {
        return Err(Box::new(bad("invalid submission id")));
    };
    let id = id.to_string();
    let lookup = match identity {
        Some(i) => {
            st.db
                .get_owned_submission(&id, i.tenant_id, i.user_id)
                .await
        }
        None => st.db.get_submission(&id).await,
    };
    let sub = match lookup {
        Ok(Some(sub)) => sub,
        Ok(None) => return Err(Box::new(json_error(StatusCode::NOT_FOUND, "not found"))),
        Err(error) => {
            tracing::warn!(submission_id = %id, %error, "submission lookup failed");
            return Err(Box::new(json_error(
                StatusCode::INTERNAL_SERVER_ERROR,
                "internal error",
            )));
        }
    };
    let token = query.get("stream_token").map_or("", String::as_str);
    let principal = st.auth.api_key_principal(headers);
    check_ownership(st, &sub, identity, token, principal.as_deref()).await?;
    Ok(sub)
}

/// `DELETE /api/v1/submissions/{id}`: cancels a queued submission.
pub async fn cancel(
    State(st): State<AppState>,
    identity: Option<Extension<Identity>>,
    Path(raw_id): Path<String>,
    Query(query): Query<HashMap<String, String>>,
    headers: HeaderMap,
) -> Response {
    let identity = identity.map(|Extension(i)| i);
    let sub = match owned_submission(&st, &raw_id, identity.as_ref(), &query, &headers).await {
        Ok(s) => s,
        Err(r) => return *r,
    };
    let cancelled = match identity {
        Some(i) => {
            st.db
                .cancel_owned_submission(&sub.id, i.tenant_id, i.user_id)
                .await
        }
        None => st.db.cancel_submission(&sub.id).await,
    };
    if let Err(error) = cancelled {
        tracing::warn!(submission_id = %sub.id, %error, "submission cancellation failed");
        return json_error(StatusCode::INTERNAL_SERVER_ERROR, "internal error");
    }
    if !matches!(cancelled, Ok(true)) {
        return json_error(
            StatusCode::CONFLICT,
            "submission is not cancellable (already terminal or not found)",
        );
    }
    let ev = Event::new(
        &sub.id,
        EventType::Verdict,
        Some(serde_json::json!({ "verdict": "cancelled" })),
    );
    match tokio::time::timeout(PUBLISH_TIMEOUT, st.queue.publish(&ev)).await {
        Ok(Ok(())) => {}
        Ok(Err(e)) => tracing::warn!(submission_id = %sub.id, error = %e,
            "failed to publish VERDICT event for cancelled submission"),
        Err(_) => tracing::warn!(submission_id = %sub.id,
            "failed to publish VERDICT event for cancelled submission: timeout"),
    }
    metrics::metrics()
        .jobs_processed
        .with_label_values(&["cancelled"])
        .inc();
    json_response(StatusCode::OK, &serde_json::json!({ "cancelled": true }))
}

#[derive(Serialize)]
struct SubmissionResponse {
    job_id: String,
    status: Status,
    #[serde(skip_serializing_if = "String::is_empty")]
    verdict: String,
    #[serde(skip_serializing_if = "String::is_empty")]
    compile_stderr: String,
    language: String,
    cpu_time_ns: i64,
    memory_bytes: i64,
    test_count: i32,
    tests_passed: i32,
    created_at: String,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    results: Vec<TestResultOut>,
}

#[derive(Serialize)]
struct TestResultOut {
    test_index: i32,
    verdict: String,
    cpu_time_ns: i64,
    memory_bytes: i64,
    stdout_preview: String,
    stderr_preview: String,
}

/// Go's `time.Time` JSON form (RFC 3339 with trailing fractional zeros trimmed), in UTC.
fn rfc3339_ms(ms: i64) -> String {
    let Some(t) = chrono::DateTime::from_timestamp_millis(ms) else {
        return "0001-01-01T00:00:00Z".to_owned();
    };
    let s = t.format("%Y-%m-%dT%H:%M:%S%.3f").to_string();
    format!("{}Z", s.trim_end_matches('0').trim_end_matches('.'))
}

/// `GET /api/v1/submissions/{id}`.
pub async fn get_submission(
    State(st): State<AppState>,
    identity: Option<Extension<Identity>>,
    Path(raw_id): Path<String>,
    Query(query): Query<HashMap<String, String>>,
    headers: HeaderMap,
) -> Response {
    let identity = identity.map(|Extension(i)| i);
    let sub = match owned_submission(&st, &raw_id, identity.as_ref(), &query, &headers).await {
        Ok(s) => s,
        Err(r) => return *r,
    };
    let is_terminal = matches!(sub.status, Status::Completed | Status::Failed);
    // Results are committed with the terminal status. A nonterminal observation
    // must not pick up test rows from a commit that happened after the status read.
    let results = if is_terminal && sub.test_count > 0 {
        let rows = match &identity {
            Some(i) => {
                st.db
                    .get_owned_test_results(&sub.id, i.tenant_id, i.user_id)
                    .await
            }
            None => st.db.get_test_results(&sub.id).await,
        };
        match rows {
            Ok(results) if results.is_empty() => {
                // A concurrent retention run can remove the submission and all its results.
                match owned_submission(&st, &sub.id, identity.as_ref(), &query, &headers).await {
                    Ok(_) => results,
                    Err(response) => return *response,
                }
            }
            Ok(results) => results,
            Err(error) => {
                tracing::warn!(submission_id = %sub.id, %error, "test result lookup failed");
                return json_error(StatusCode::INTERNAL_SERVER_ERROR, "internal error");
            }
        }
    } else {
        Vec::new()
    }
    .into_iter()
    .map(|r| TestResultOut {
        test_index: r.test_index,
        verdict: metrics::verdict_label(r.verdict),
        cpu_time_ns: r.cpu_time_ns,
        memory_bytes: r.memory_bytes,
        stdout_preview: r.stdout_preview,
        stderr_preview: r.stderr_preview,
    })
    .collect();
    let resp = SubmissionResponse {
        job_id: sub.id.clone(),
        status: sub.status,
        verdict: sub.verdict.map(metrics::verdict_label).unwrap_or_default(),
        compile_stderr: sub.compile_stderr,
        language: sub.language,
        cpu_time_ns: sub.cpu_time_ns,
        memory_bytes: sub.memory_bytes,
        test_count: sub.test_count,
        tests_passed: sub.tests_passed,
        created_at: rfc3339_ms(sub.created_at),
        results,
    };
    json_response(StatusCode::OK, &resp)
}

#[derive(Serialize)]
struct HealthResponse {
    status: &'static str,
    version: &'static str,
    /// Kept for contract compatibility with the Go engine: the runtime version.
    go_version: &'static str,
    uptime_seconds: u64,
    checks: BTreeMap<&'static str, &'static str>,
    #[serde(skip_serializing_if = "String::is_empty")]
    sandbox_version: String,
    workers: Workers,
    queues: BTreeMap<String, u64>,
}

#[derive(Serialize)]
struct Workers {
    active: i64,
    configured: usize,
}

fn check<T, E: std::fmt::Display>(
    name: &str,
    r: Result<Result<T, E>, tokio::time::error::Elapsed>,
) -> Option<T> {
    match r {
        Ok(Ok(v)) => Some(v),
        Ok(Err(e)) => {
            tracing::error!(error = %e, "health: {name} check failed");
            None
        }
        Err(_) => {
            tracing::error!("health: {name} check timed out");
            None
        }
    }
}

/// `GET /api/v1/health`: database, sandbox and Redis within 5 s. Database down is
/// `unhealthy` (503); sandbox or Redis down is `degraded` (200).
pub async fn health(State(st): State<AppState>) -> Response {
    let deadline = tokio::time::Instant::now() + HEALTH_TIMEOUT;
    let db = async {
        tokio::time::timeout_at(deadline, sqlx::query("SELECT 1").execute(st.db.pool())).await
    };
    let sandbox = async { tokio::time::timeout_at(deadline, st.sandbox.version()).await };
    let redis = async { tokio::time::timeout_at(deadline, st.queue.ping()).await };
    let (db, sandbox, redis) = tokio::join!(db, sandbox, redis);
    let db_ok = check("database", db).is_some();
    let sandbox_version = check("sandbox", sandbox);
    let redis_ok = check("redis", redis).is_some();
    let ok = |b: bool| if b { "ok" } else { "error" };
    let checks = BTreeMap::from([
        ("database", ok(db_ok)),
        ("sandbox", ok(sandbox_version.is_some())),
        ("redis", ok(redis_ok)),
    ]);
    let mut queues = BTreeMap::new();
    for s in st.queue.streams() {
        if let Ok(Ok(n)) = tokio::time::timeout_at(deadline, st.queue.depth(s)).await {
            queues.insert(s.to_owned(), n);
        }
    }
    let (status, code) = if !db_ok {
        ("unhealthy", StatusCode::SERVICE_UNAVAILABLE)
    } else if sandbox_version.is_none() || !redis_ok {
        ("degraded", StatusCode::OK)
    } else {
        ("healthy", StatusCode::OK)
    };
    #[allow(clippy::cast_possible_truncation)]
    let active = metrics::metrics().active_workers.get() as i64;
    json_response(
        code,
        &HealthResponse {
            status,
            version: env!("CARGO_PKG_VERSION"),
            go_version: env!("AE_RUSTC_VERSION"),
            uptime_seconds: st.started.elapsed().as_secs(),
            checks,
            sandbox_version: sandbox_version.unwrap_or_default(),
            workers: Workers {
                active,
                configured: st.worker_count,
            },
            queues,
        },
    )
}

#[derive(Serialize)]
struct LanguageInfo {
    id: String,
    compiled: bool,
    default_cpu_limit_ms: u64,
    default_memory_limit_kb: u64,
    run_proc_limit: u64,
    /// False when the sandbox lacks the language; true until the first check answers.
    available: bool,
}

/// `GET /api/v1/languages`, sorted by id.
pub async fn languages(State(st): State<AppState>) -> Response {
    let list: Vec<LanguageInfo> = st
        .registry
        .languages()
        .iter()
        .map(|(id, l)| LanguageInfo {
            id: id.to_owned(),
            compiled: l.is_compiled(),
            default_cpu_limit_ms: l.limits().cpu / 1_000_000,
            default_memory_limit_kb: l.limits().memory / 1024,
            run_proc_limit: l.limits().procs,
            available: st.registry.get(id).is_some(),
        })
        .collect();
    json_response(StatusCode::OK, &list)
}

/// `GET /readyz`: 200 once [`AppState::set_ready`] is true and PostgreSQL answers, 503 before
/// startup, while draining, and while the database is unreachable.
pub async fn readyz(State(st): State<AppState>) -> Response {
    if !st.ready.load(Ordering::SeqCst) {
        return (StatusCode::SERVICE_UNAVAILABLE, "not ready\n").into_response();
    }
    if st.dependencies_healthy().await {
        (StatusCode::OK, "ok\n").into_response()
    } else {
        (StatusCode::SERVICE_UNAVAILABLE, "database unavailable\n").into_response()
    }
}
