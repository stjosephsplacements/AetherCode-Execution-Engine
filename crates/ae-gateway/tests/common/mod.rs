#![allow(dead_code)]

use ae_gateway::auth::{IdentityStore, StoreError};
use ae_queue::BoxFuture;
use axum::Router;
use axum::body::Body;
use axum::http::{HeaderMap, Request, StatusCode};
use axum::response::IntoResponse;
use axum::routing::get;
use base64::Engine;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use jsonwebtoken::{Algorithm, EncodingKey, Header};
use rsa::pkcs1::EncodeRsaPrivateKey;
use rsa::traits::PublicKeyParts;
use serde_json::{Value, json};
use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{SystemTime, UNIX_EPOCH};
use testcontainers::runners::AsyncRunner;
use testcontainers::{ContainerAsync, ImageExt};
use testcontainers_modules::redis::Redis;
use uuid::Uuid;

pub const ISSUER: &str = "https://sso.test";
pub const AUDIENCE: &str = "myapp";

pub struct Key {
    pub kid: String,
    pub enc: EncodingKey,
    pub jwk: Value,
    /// PKCS#1 PEM of the public key, used as the HMAC secret in alg-confusion tests.
    pub public_pem: String,
}

pub fn rsa_key(kid: &str) -> Key {
    let k = rsa::PrivateKey::new(&mut rand::rng(), 2048).unwrap();
    let der = k.to_pkcs1_der().unwrap();
    let enc = EncodingKey::from_rsa_der(der.as_bytes());
    let public = k.to_public_key();
    let jwk = json!({
        "kty": "RSA",
        "use": "sig",
        "alg": "RS256",
        "kid": kid,
        "n": URL_SAFE_NO_PAD.encode(public.n().to_be_bytes_trimmed_vartime()),
        "e": URL_SAFE_NO_PAD.encode(public.e().to_be_bytes_trimmed_vartime()),
    });
    let public_pem =
        rsa::pkcs1::EncodeRsaPublicKey::to_pkcs1_pem(&public, Default::default()).unwrap();
    Key {
        kid: kid.to_owned(),
        enc,
        jwk,
        public_pem,
    }
}

pub fn now() -> i64 {
    i64::try_from(
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_secs(),
    )
    .unwrap()
}

pub fn valid_claims(issuer: &str, audience: &str, sub: &str) -> serde_json::Map<String, Value> {
    let v = json!({
        "iss": issuer,
        "aud": [audience],
        "sub": sub,
        "email": "test@example.com",
        "name": "Test User",
        "exp": now() + 3600,
        "iat": now(),
    });
    v.as_object().unwrap().clone()
}

pub fn sign(key: &Key, claims: &serde_json::Map<String, Value>) -> String {
    let mut h = Header::new(Algorithm::RS256);
    h.kid = Some(key.kid.clone());
    jsonwebtoken::encode(&h, claims, &key.enc).unwrap()
}

pub fn sign_kid(key: &Key, kid: &str, claims: &serde_json::Map<String, Value>) -> String {
    let mut h = Header::new(Algorithm::RS256);
    h.kid = Some(kid.to_owned());
    jsonwebtoken::encode(&h, claims, &key.enc).unwrap()
}

pub fn b64(v: &Value) -> String {
    URL_SAFE_NO_PAD.encode(serde_json::to_vec(v).unwrap())
}

/// Local JWKS endpoint: serves `keys`, counts hits, can be switched to fail with 500.
#[derive(Clone)]
pub struct JwksServer {
    pub url: String,
    pub hits: Arc<AtomicUsize>,
    pub keys: Arc<Mutex<Vec<Value>>>,
    pub fail: Arc<AtomicBool>,
    pub last_host: Arc<Mutex<String>>,
}

impl JwksServer {
    pub async fn start(keys: Vec<Value>) -> Self {
        let s = JwksServer {
            url: String::new(),
            hits: Arc::default(),
            keys: Arc::new(Mutex::new(keys)),
            fail: Arc::default(),
            last_host: Arc::default(),
        };
        let st = s.clone();
        let app = Router::new().route(
            "/oauth/v2/keys",
            get(move |headers: HeaderMap| {
                let st = st.clone();
                async move {
                    st.hits.fetch_add(1, Ordering::SeqCst);
                    *st.last_host.lock().unwrap() = headers
                        .get("host")
                        .and_then(|h| h.to_str().ok())
                        .unwrap_or_default()
                        .to_owned();
                    if st.fail.load(Ordering::SeqCst) {
                        return StatusCode::INTERNAL_SERVER_ERROR.into_response();
                    }
                    let keys = st.keys.lock().unwrap().clone();
                    axum::Json(json!({ "keys": keys })).into_response()
                }
            }),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        JwksServer {
            url: format!("http://{addr}/oauth/v2/keys"),
            ..s
        }
    }

    pub fn hits(&self) -> usize {
        self.hits.load(Ordering::SeqCst)
    }
}

/// In-memory identity store: org slug to tenant, and provisioned users.
#[derive(Default)]
pub struct FakeStore {
    pub tenants: Mutex<HashMap<String, Uuid>>,
    pub users: Mutex<HashMap<(Uuid, String), Uuid>>,
    pub provisioned: AtomicUsize,
    pub tenant_lookups: AtomicUsize,
}

impl IdentityStore for FakeStore {
    fn tenant_by_org<'a>(&'a self, org_id: &'a str) -> BoxFuture<'a, Result<Uuid, StoreError>> {
        self.tenant_lookups.fetch_add(1, Ordering::SeqCst);
        let r = self
            .tenants
            .lock()
            .unwrap()
            .get(org_id)
            .copied()
            .ok_or_else(|| StoreError::from("no rows"));
        Box::pin(async move { r })
    }

    fn find_user<'a>(
        &'a self,
        tenant_id: Uuid,
        sub: &'a str,
    ) -> BoxFuture<'a, Result<Option<Uuid>, StoreError>> {
        let r = self
            .users
            .lock()
            .unwrap()
            .get(&(tenant_id, sub.to_owned()))
            .copied();
        Box::pin(async move { Ok(r) })
    }

    fn provision_user<'a>(
        &'a self,
        tenant_id: Uuid,
        sub: &'a str,
        _email: &'a str,
        _name: &'a str,
    ) -> BoxFuture<'a, Result<Uuid, StoreError>> {
        self.provisioned.fetch_add(1, Ordering::SeqCst);
        let id = *self
            .users
            .lock()
            .unwrap()
            .entry((tenant_id, sub.to_owned()))
            .or_insert_with(Uuid::new_v4);
        Box::pin(async move { Ok(id) })
    }
}

/// A Redis to test against: `AC_TEST_REDIS_ADDR` when set (no Docker needed), else a
/// container of its own.
///
/// Either way the fixture carries a database index, because a container is not always what
/// answers. With `AC_TEST_REDIS_ADDR` set, every test in the binary talks to one server, and
/// database 0 would then hold every test's rate-limit buckets, admission sets and streams:
/// one test's leftover key decides another test's result, and a re-run inherits the previous
/// run's streams. The index rotates through 1..=15 (0 is Redis's default and stays out of
/// it) and a shared server's database is flushed before use. This mirrors `postgres()`,
/// which gives every test its own scratch database.
pub struct RedisFixture {
    pub container: Option<ContainerAsync<Redis>>,
    pub addr: String,
    pub db: u32,
}

impl RedisFixture {
    /// A connection on this fixture's own database.
    pub async fn conn(&self) -> redis::aio::ConnectionManager {
        redis_conn(&self.addr, self.db).await
    }
}

/// Which database the next fixture gets. A process-wide counter, like the engine harness's:
/// tests run in parallel in one binary, so a per-test name would have to be random to be
/// unique, and Redis databases are numbered, not named.
///
/// The counter starts at the process id, so two test binaries sharing one server do not
/// both begin at database 1. Fifteen slots still means two binaries can land on the same
/// database, which is why a shared server has to be a disposable one: see
/// [`REDIS_DISPOSABLE_ENV`].
static REDIS_DB_NEXT: AtomicUsize = AtomicUsize::new(0);

/// Set this when `AC_TEST_REDIS_ADDR` points at a server the test run may wipe. Without it
/// the fixture never flushes: a database it did not create may hold someone else's keys,
/// and "the tests deleted my data" is not a bug report worth ever receiving.
pub const REDIS_DISPOSABLE_ENV: &str = "AC_TEST_REDIS_DISPOSABLE";

fn redis_db_slot() -> u32 {
    // 1..=15: 0 is the default database, which a shared server may already be using.
    let base = std::process::id() as usize;
    let n = base.wrapping_add(REDIS_DB_NEXT.fetch_add(1, Ordering::SeqCst));
    (n % 15 + 1) as u32
}

pub async fn redis() -> RedisFixture {
    let db = redis_db_slot();
    if let Ok(addr) = std::env::var("AC_TEST_REDIS_ADDR") {
        let fixture = RedisFixture {
            container: None,
            addr,
            db,
        };
        if std::env::var(REDIS_DISPOSABLE_ENV).is_ok() {
            let mut conn = fixture.conn().await;
            redis::cmd("FLUSHDB")
                .query_async::<String>(&mut conn)
                .await
                .expect("flush the scratch redis database");
        }
        return fixture;
    }
    let mut attempt = 0;
    loop {
        attempt += 1;
        let c = Redis::default()
            .with_tag("7")
            .start()
            .await
            .expect("start redis:7 (is docker running?)");
        match c.get_host_port_ipv4(6379).await {
            Ok(p) => {
                return RedisFixture {
                    container: Some(c),
                    addr: format!("127.0.0.1:{p}"),
                    db,
                };
            }
            Err(e) if attempt < 5 => eprintln!("retrying redis container: {e}"),
            Err(e) => panic!("redis port: {e}"),
        }
    }
}

pub async fn redis_conn(addr: &str, db: u32) -> redis::aio::ConnectionManager {
    redis::Client::open(format!("redis://{addr}/{db}"))
        .unwrap()
        .get_connection_manager()
        .await
        .unwrap()
}

pub async fn body_string(resp: axum::response::Response) -> String {
    let b = http_body_util::BodyExt::collect(resp.into_body())
        .await
        .unwrap()
        .to_bytes();
    String::from_utf8(b.to_vec()).unwrap()
}

pub fn req(method: &str, uri: &str) -> axum::http::request::Builder {
    Request::builder().method(method).uri(uri)
}

pub fn empty() -> Body {
    Body::empty()
}

// ---- Full gateway stack: Postgres + Redis containers, fake sandbox, real server ----

use ae_gateway::AppState;
use ae_gateway::auth::{AuthLayer, Authenticator, JwksOptions};
use ae_sandbox::{Cmd, FileId, Registry, RunResult, STATUS_ACCEPTED, STATUS_NONZERO_EXIT, Sandbox};
use std::collections::HashSet;
use std::time::Duration;
use testcontainers_modules::postgres::Postgres;

/// Scriptable go-judge stand-in. Test runs print `stdout`; the registry self-test
/// needs "hello", so `stdout` starts as "hello" and tests switch it after loading.
pub struct FakeSandbox {
    pub missing: HashSet<String>,
    pub stdout: Mutex<String>,
    pub version_fails: AtomicBool,
    /// Test runs wait for a read lock: hold the write lock to stall the judge.
    pub gate: Arc<tokio::sync::RwLock<()>>,
    next: AtomicUsize,
}

impl FakeSandbox {
    pub fn new(missing: &[&str]) -> Self {
        Self {
            missing: missing.iter().map(|s| (*s).to_owned()).collect(),
            stdout: Mutex::new("hello".into()),
            version_fails: AtomicBool::new(false),
            gate: Arc::default(),
            next: AtomicUsize::new(0),
        }
    }
}

fn accepted() -> RunResult {
    RunResult {
        status: STATUS_ACCEPTED.into(),
        ..RunResult::default()
    }
}

#[async_trait::async_trait]
impl Sandbox for FakeSandbox {
    async fn run(&self, cmds: Vec<Cmd>) -> Result<Vec<RunResult>, ae_sandbox::Error> {
        if cmds[0].args[0] == "/usr/bin/test" {
            return Ok(cmds
                .iter()
                .map(|c| {
                    if self.missing.contains(&c.args[2]) {
                        RunResult {
                            status: STATUS_NONZERO_EXIT.into(),
                            exit_status: 1,
                            ..RunResult::default()
                        }
                    } else {
                        accepted()
                    }
                })
                .collect());
        }
        let _g = self.gate.read().await;
        Ok(cmds
            .iter()
            .map(|c| {
                let mut r = accepted();
                if let Some(bin) = c.copy_out_cached.first() {
                    let n = self.next.fetch_add(1, Ordering::SeqCst);
                    r.file_ids.insert(bin.clone(), format!("bin-{n}"));
                } else {
                    r.files
                        .insert("stdout".into(), self.stdout.lock().unwrap().clone());
                    r.time = 100_000;
                    r.memory = 4096;
                }
                r
            })
            .collect())
    }
    async fn cache_file(&self, _: &str, _: &[u8]) -> Result<FileId, ae_sandbox::Error> {
        let n = self.next.fetch_add(1, Ordering::SeqCst);
        Ok(FileId(format!("src-{n}")))
    }
    async fn delete_file(&self, _: FileId) -> Result<(), ae_sandbox::Error> {
        Ok(())
    }
    async fn version(&self) -> Result<String, ae_sandbox::Error> {
        if self.version_fails.load(Ordering::SeqCst) {
            return Err(ae_sandbox::Error::Config("down".into()));
        }
        Ok("1.13.0".into())
    }
}

/// A PostgreSQL to test against: `AC_TEST_DATABASE_URL` when set, else a container.
/// When `AC_TEST_DATABASE_URL` points at an already running PostgreSQL, give every test its
/// own scratch database so tests cannot see each other's rows. Without that, a suite that
/// expects a pristine schema fails on whichever test happens to run second, which reads like a
/// product bug and is not one.
///
/// Roles are cluster-global, not per database, so the scratch setup also drops the previous
/// scratch databases and the fixture roles a test creates. That keeps the suite re-runnable
/// against a long-lived server and stops scratch databases accumulating.
/// The sweep below deletes every `ac_test_*` database on the server. Running it per test made
/// each test drop the databases its siblings were still using, so a parallel run failed with
/// "terminating connection due to administrator command". Sweep exactly once per test binary,
/// before any test has created its scratch database.
static SCRATCH_SWEPT: tokio::sync::OnceCell<()> = tokio::sync::OnceCell::const_new();

async fn sweep_stale_scratch_state(base: &str) {
    use sqlx::{Connection, Row};
    SCRATCH_SWEPT
        .get_or_init(|| async {
            let mut conn = sqlx::PgConnection::connect(base)
                .await
                .expect("connect to AC_TEST_DATABASE_URL");
            let stale: Vec<String> =
                // Only databases this connection owns: a stale scratch database left by a
                // different user cannot be dropped here, and aborting the whole suite over one
                // is worse than skipping it.
                sqlx::query(
                    "SELECT datname FROM pg_database \
                     WHERE datname LIKE 'ac_test_%' \
                       AND datdba = (SELECT oid FROM pg_roles WHERE rolname = current_user)",
                )
                    .fetch_all(&mut conn)
                    .await
                    .expect("list scratch databases")
                    .iter()
                    .map(|r| r.get::<String, _>(0))
                    .collect();
            for db in stale {
                let drop = format!("DROP DATABASE IF EXISTS \"{db}\" WITH (FORCE)");
                sqlx::raw_sql(sqlx::AssertSqlSafe(drop.as_str()))
                    .execute(&mut conn)
                    .await
                    .expect("drop stale scratch database");
            }
            // Roles are cluster-global. A role left behind by a different user cannot be
            // dropped here, and that is the only failure worth tolerating: skip it and let the
            // test's own CREATE ROLE report a genuine collision.
            sqlx::raw_sql(
                "DO $$ DECLARE r text; BEGIN \
                   FOREACH r IN ARRAY ARRAY['gate','work','caller'] LOOP \
                     BEGIN EXECUTE format('DROP ROLE IF EXISTS %I', r); \
                     EXCEPTION WHEN insufficient_privilege THEN \
                       RAISE NOTICE 'skipping role % (not administrable by this user)', r; \
                     END; \
                   END LOOP; END $$;",
            )
            .execute(&mut conn)
            .await
            .expect("drop stale fixture roles");
        })
        .await;
}

async fn scratch_database(base: &str) -> String {
    use sqlx::Connection;
    let mut conn = sqlx::PgConnection::connect(base)
        .await
        .expect("connect to AC_TEST_DATABASE_URL");

    // Dropping `ac_test_*` databases and the cluster-global fixture roles is only safe
    // against a scratch server, so refuse to run against anything that does not look like
    // one. Without this, pointing AC_TEST_DATABASE_URL at a real server would delete
    // databases this suite never created.
    // Strip the query first: a query value can itself contain a slash, so splitting on '/'
    // before removing it would pick the wrong segment.
    let db_name = base
        .split('?')
        .next()
        .unwrap_or("")
        .rsplit('/')
        .next()
        .unwrap_or("");
    assert!(
        db_name == "postgres" || db_name.ends_with("_test"),
        "AC_TEST_DATABASE_URL must point at a scratch database (name `postgres` or ending in `_test`), got `{db_name}`"
    );

    sweep_stale_scratch_state(base).await;

    let name = format!("ac_test_{}", Uuid::new_v4().simple());
    let create = format!("CREATE DATABASE {name}");
    // `name` is a v4 UUID we just generated, so there is nothing to inject.
    sqlx::raw_sql(sqlx::AssertSqlSafe(create.as_str()))
        .execute(&mut conn)
        .await
        .expect("create scratch database");
    let split = base.rfind('?').unwrap_or(base.len());
    let (head, tail) = base.split_at(split);
    let idx = head.rfind('/').expect("database url needs a path");
    format!("{}/{}{}", &head[..idx], name, tail)
}

pub async fn postgres() -> (Option<ContainerAsync<Postgres>>, String) {
    if let Ok(url) = std::env::var("AC_TEST_DATABASE_URL") {
        return (None, scratch_database(&url).await);
    }
    let c = Postgres::default()
        .with_user("aethercode")
        .with_password("aethercode")
        .with_db_name("aethercode_test")
        .with_tag("18")
        .start()
        .await
        .expect("start postgres:18 (is docker running?)");
    let port = c.get_host_port_ipv4(5432).await.unwrap();
    (
        Some(c),
        format!("postgres://aethercode:aethercode@127.0.0.1:{port}/aethercode_test"),
    )
}

#[derive(Default)]
pub struct StackOpts {
    /// Executables the sandbox lacks (their languages are unavailable).
    pub missing: Vec<&'static str>,
    /// Validate bearer tokens against a local JWKS; otherwise auth is disabled.
    pub auth: bool,
    /// `AC_ADMISSION_MAX_QUEUE_DEPTH`; 0 keeps the default.
    pub max_depth: usize,
    /// Start a worker consuming the streams.
    pub worker: bool,
    /// Leave the readiness flag cleared (stacks are ready by default, as after startup).
    pub not_ready: bool,
    /// Extra `AC_*` settings.
    pub env: Vec<(&'static str, &'static str)>,
}

pub struct Stack {
    pub pg: Option<ContainerAsync<Postgres>>,
    pub _redis: Option<ContainerAsync<Redis>>,
    pub redis_addr: String,
    pub cfg: ae_core::Config,
    pub db: ae_db::Db,
    pub queue: ae_queue::Queue,
    pub sb: Arc<FakeSandbox>,
    pub state: AppState,
    pub url: String,
    pub key: Option<Key>,
    pub jwks: Option<JwksServer>,
    pub shutdown: tokio_util::sync::CancellationToken,
}

impl Drop for Stack {
    fn drop(&mut self) {
        self.shutdown.cancel();
    }
}

pub async fn stack(opts: StackOpts) -> Stack {
    let ((pg, db_url), redis) = tokio::join!(postgres(), redis());
    let RedisFixture {
        container: redis_container,
        addr: redis_addr,
        db: redis_db,
    } = redis;
    let mut env = HashMap::from([
        ("AC_DATABASE_URL".to_owned(), db_url),
        ("AC_REDIS_ADDR".to_owned(), redis_addr.clone()),
        ("AC_REDIS_DB".to_owned(), redis_db.to_string()),
        ("AC_BLOCK_READ_TIMEOUT".to_owned(), "100ms".to_owned()),
        ("AC_WORKER_COUNT".to_owned(), "1".to_owned()),
        // Pinned: unset, the worker count is a quarter of this machine's cores.
        ("AC_WORKERS".to_owned(), "1".to_owned()),
        // Unset, the limit is 2 x workers: far below what these tests enqueue.
        ("AC_ADMISSION_MAX_QUEUE_DEPTH".to_owned(), "5000".to_owned()),
    ]);
    for (k, v) in &opts.env {
        env.insert((*k).to_owned(), (*v).to_owned());
    }
    if opts.max_depth > 0 {
        env.insert(
            "AC_ADMISSION_MAX_QUEUE_DEPTH".to_owned(),
            opts.max_depth.to_string(),
        );
    }
    let cfg = ae_core::Config::from_map(&env).unwrap();
    let db = ae_db::connect(&cfg).await.unwrap();
    db.migrate().await.unwrap();
    let queue = ae_queue::Queue::connect(&cfg, Arc::new(db.clone()))
        .await
        .unwrap();
    let sb = Arc::new(FakeSandbox::new(&opts.missing));
    let registry = Arc::new(
        Registry::load_with_budget(&cfg, sb.as_ref(), Duration::from_secs(5))
            .await
            .unwrap(),
    );
    *sb.stdout.lock().unwrap() = "3".into();

    let (auth, key, jwks) = if opts.auth {
        let key = rsa_key("k1");
        let jwks = JwksServer::start(vec![key.jwk.clone()]).await;
        let a = Authenticator::new(
            ae_gateway::auth::AuthSettings {
                issuer: ISSUER.into(),
                audience: AUDIENCE.into(),
                jwks_url: jwks.url.clone(),
            },
            JwksOptions::default(),
            Arc::new(db.clone()),
        )
        .await;
        (
            // The API-key path is part of the surface: a stack built here must be able to
            // require a key the way a deployment does, and `StackOpts::env` supplies it.
            AuthLayer::new(a)
                .with_anonymous_execution(true)
                .with_api_key(&cfg.api_key),
            Some(key),
            Some(jwks),
        )
    } else {
        let mut c = cfg.clone();
        c.auth_enabled = false;
        c.allow_unauth = true;
        (
            AuthLayer::from_config(&c, Arc::new(db.clone()))
                .await
                .unwrap(),
            None,
            None,
        )
    };
    let state = AppState::new(
        &cfg,
        db.clone(),
        queue.clone(),
        sb.clone() as Arc<dyn Sandbox>,
        registry.clone(),
        auth,
        redis_conn(&redis_addr, redis_db).await,
    );
    state.set_ready(!opts.not_ready);
    let shutdown = tokio_util::sync::CancellationToken::new();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let app = ae_gateway::router(state.clone());
    let s = shutdown.clone();
    tokio::spawn(async move {
        ae_gateway::serve(listener, app, async move { s.cancelled().await })
            .await
            .unwrap();
    });
    if opts.worker {
        let mut wo = ae_worker::WorkerOptions::from_config(&cfg);
        wo.observer = state.worker_observer();
        let w = ae_worker::Worker::new(
            Arc::new(db.clone()),
            Arc::new(queue.clone()),
            sb.clone() as Arc<dyn Sandbox>,
            registry,
            wo,
        );
        tokio::spawn(w.run(shutdown.clone()));
    }
    Stack {
        pg,
        _redis: redis_container,
        redis_addr,
        cfg,
        db,
        queue,
        sb,
        state,
        url,
        key,
        jwks,
        shutdown,
    }
}

impl Stack {
    /// Bearer token for `sub` in the default tenant.
    pub fn token(&self, sub: &str) -> String {
        sign(
            self.key.as_ref().expect("stack started with auth"),
            &valid_claims(ISSUER, AUDIENCE, sub),
        )
    }
}

pub fn http() -> reqwest::Client {
    reqwest::Client::builder().build().unwrap()
}

/// POSTs `body` to /api/v1/execute with an optional bearer token.
pub async fn post_execute(st: &Stack, body: &str, token: Option<&str>) -> reqwest::Response {
    let mut r = http()
        .post(format!("{}/api/v1/execute", st.url))
        .header("content-type", "application/json")
        .body(body.to_owned());
    if let Some(t) = token {
        r = r.bearer_auth(t);
    }
    r.send().await.unwrap()
}

pub async fn error_of(resp: reqwest::Response) -> (u16, String) {
    let code = resp.status().as_u16();
    let v: Value = resp.json().await.unwrap();
    (code, v["error"].as_str().unwrap_or_default().to_owned())
}

pub fn run_body(expected: &str, checker: &str) -> String {
    let c = if checker.is_empty() {
        String::new()
    } else {
        format!(r#""checker":"{checker}","#)
    };
    format!(
        r#"{{"language":"python","source_code":"print(1+2)",{c}"tests":[{{"input":"","expected_output":{}}}]}}"#,
        serde_json::to_string(expected).unwrap()
    )
}

/// Reads SSE frames from `resp` into events until the body ends or `limit` passes.
pub async fn read_sse(mut resp: reqwest::Response, limit: Duration) -> (Vec<Value>, String) {
    let mut raw = String::new();
    let _ = tokio::time::timeout(limit, async {
        while let Ok(Some(chunk)) = resp.chunk().await {
            raw.push_str(&String::from_utf8_lossy(&chunk));
        }
    })
    .await;
    (parse_sse(&raw), raw)
}

pub fn parse_sse(raw: &str) -> Vec<Value> {
    raw.split("\n\n")
        .filter_map(|frame| {
            frame
                .lines()
                .find_map(|l| l.strip_prefix("data: "))
                .and_then(|d| serde_json::from_str(d).ok())
        })
        .collect()
}
