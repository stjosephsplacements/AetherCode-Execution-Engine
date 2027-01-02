use ae_core::Config;
use ae_core::model::{DEFAULT_TENANT_ID, Status, Submission, TestResult, Verdict};
use ae_db::{Db, connect, truncate};
use sqlx::Row;
use std::collections::HashMap;
use testcontainers::runners::AsyncRunner;
use testcontainers::{ContainerAsync, ImageExt};
use testcontainers_modules::postgres::Postgres;
use uuid::Uuid;

struct Env {
    _c: Option<ContainerAsync<Postgres>>,
    url: String,
    db: Db,
}

fn cfg(url: &str, app_url: &str) -> Config {
    let m = HashMap::from([
        ("AC_DATABASE_URL".to_owned(), url.to_owned()),
        ("AC_DATABASE_APP_URL".to_owned(), app_url.to_owned()),
    ]);
    Config::from_map(&m).unwrap()
}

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

async fn start() -> (Option<ContainerAsync<Postgres>>, String) {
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

/// Container with the schema fully migrated.
async fn env() -> Env {
    let (c, url) = start().await;
    let db = connect(&cfg(&url, "")).await.unwrap();
    db.migrate().await.unwrap();
    Env { _c: c, url, db }
}

fn sub() -> Submission {
    Submission {
        id: Uuid::new_v4().to_string(),
        tenant_id: DEFAULT_TENANT_ID.to_owned(),
        user_id: None,
        idempotency_key: None,
        language: "python".into(),
        source_code: "print(1)".into(),
        status: Status::Queued,
        verdict: None,
        compile_stderr: String::new(),
        cpu_time_ns: 0,
        memory_bytes: 0,
        test_count: 0,
        tests_passed: 0,
        created_at: 0,
        updated_at: 0,
    }
}

fn result(i: i32, v: Verdict) -> TestResult {
    TestResult {
        test_index: i,
        verdict: v,
        cpu_time_ns: 100,
        memory_bytes: 1024 * i64::from(i + 1),
        run_time_ns: 0,
        exit_status: 0,
        sandbox_status: String::new(),
        message: String::new(),
        stdout_preview: "out".into(),
        stderr_preview: String::new(),
    }
}

async fn scalar_i64(db: &Db, sql: &'static str) -> i64 {
    sqlx::query_scalar(sql).fetch_one(db.pool()).await.unwrap()
}

/// Migrations the embedded set applies, so adding one does not break every count.
fn migrations() -> i64 {
    i64::try_from(ae_db::MIGRATIONS.len()).unwrap()
}

#[tokio::test]
async fn migrate_is_idempotent() {
    let e = env().await;
    e.db.migrate().await.unwrap();
    e.db.migrate().await.unwrap();
    assert_eq!(
        scalar_i64(&e.db, "SELECT count(*) FROM schema_version").await,
        migrations()
    );
    assert_eq!(
        scalar_i64(&e.db, "SELECT max(version)::bigint FROM schema_version").await,
        migrations()
    );
}

#[tokio::test]
async fn embedded_list_covers_every_migration_file() {
    let dir = concat!(env!("CARGO_MANIFEST_DIR"), "/../../migrations");
    let on_disk = std::fs::read_dir(dir)
        .unwrap()
        .filter_map(|e| e.unwrap().file_name().into_string().ok())
        .filter(|n| {
            std::path::Path::new(n)
                .extension()
                .is_some_and(|x| x == "sql")
        })
        .count();
    let (c, url) = start().await;
    let db = connect(&cfg(&url, "")).await.unwrap();
    db.migrate().await.unwrap();
    let applied = scalar_i64(&db, "SELECT count(*) FROM schema_version").await;
    drop(c);
    assert_eq!(usize::try_from(applied).unwrap(), on_disk);
}

#[tokio::test]
async fn concurrent_migrate_serialises_on_advisory_lock() {
    let (_c, url) = start().await;
    let db = connect(&cfg(&url, "")).await.unwrap();
    let tasks: Vec<_> = (0..6)
        .map(|_| {
            let db = db.clone();
            tokio::spawn(async move { db.migrate().await })
        })
        .collect();
    for t in tasks {
        t.await.unwrap().unwrap();
    }
    // A racing runner would hit the unique index on schema_version or re-run a migration.
    assert_eq!(
        scalar_i64(&db, "SELECT count(*) FROM schema_version").await,
        migrations()
    );
    assert_eq!(
        scalar_i64(&db, "SELECT count(DISTINCT version) FROM schema_version").await,
        migrations()
    );
}

#[tokio::test]
async fn migrates_a_database_already_migrated_by_go() {
    let (_c, url) = start().await;
    let db = connect(&cfg(&url, "")).await.unwrap();
    // What the Go runner leaves behind: migrations 1..=7 applied, versions recorded.
    let dir = concat!(env!("CARGO_MANIFEST_DIR"), "/../../migrations");
    sqlx::raw_sql(
        "CREATE TABLE schema_version (version INTEGER NOT NULL, \
         applied_at TIMESTAMPTZ NOT NULL DEFAULT now())",
    )
    .execute(db.pool())
    .await
    .unwrap();
    for (v, f) in [
        (1, "001_initial.sql"),
        (2, "002_step3.sql"),
        (3, "003_unique_schema_version.sql"),
        (4, "004_orphan_reaper_index.sql"),
        (5, "005_idempotency_mode.sql"),
        (6, "006_idempotency_without_mode.sql"),
        (7, "007_drop_legacy_problem_bank.sql"),
    ] {
        let sql = std::fs::read_to_string(format!("{dir}/{f}")).unwrap();
        // Migration files are trusted repo content, not user input.
        sqlx::raw_sql(sqlx::AssertSqlSafe(sql))
            .execute(db.pool())
            .await
            .unwrap();
        sqlx::query("INSERT INTO schema_version (version) VALUES ($1)")
            .bind(v)
            .execute(db.pool())
            .await
            .unwrap();
    }
    db.migrate().await.unwrap();
    let versions: Vec<i32> = sqlx::query_scalar("SELECT version FROM schema_version ORDER BY 1")
        .fetch_all(db.pool())
        .await
        .unwrap();
    let last = i32::try_from(migrations()).unwrap();
    assert_eq!(versions, (1..=last).collect::<Vec<_>>());
    assert_eq!(
        scalar_i64(
            &db,
            "SELECT count(*) FROM information_schema.columns \
             WHERE table_name = 'submissions' AND column_name = 'webhook_delivered_at'"
        )
        .await,
        1
    );
}

#[tokio::test]
async fn migration_006_dedupes_cross_mode_keys() {
    let (_c, url) = start().await;
    let db = connect(&cfg(&url, "")).await.unwrap();
    db.migrate_to(5).await.unwrap();
    let user = Uuid::new_v4();
    sqlx::query("INSERT INTO users (id, tenant_id, external_subject_id) VALUES ($1, $2, 'mig006')")
        .bind(user)
        .bind(Uuid::parse_str(DEFAULT_TENANT_ID).unwrap())
        .execute(db.pool())
        .await
        .unwrap();
    let (older, newer) = (Uuid::new_v4(), Uuid::new_v4());
    for (id, mode, age) in [(older, "submit", "1 minute"), (newer, "run", "0 seconds")] {
        sqlx::query(
            "INSERT INTO submissions (id, tenant_id, user_id, idempotency_key, mode, language, \
             source_code, status, created_at, updated_at) \
             VALUES ($1, $2, $3, 'k', $4, 'python', 'x', 'queued', now() - $5::interval, now())",
        )
        .bind(id)
        .bind(Uuid::parse_str(DEFAULT_TENANT_ID).unwrap())
        .bind(user)
        .bind(mode)
        .bind(age)
        .execute(db.pool())
        .await
        .unwrap();
    }
    db.migrate_to(6).await.unwrap();
    let key = |id: Uuid| {
        let pool = db.pool().clone();
        async move {
            sqlx::query_scalar::<_, Option<String>>(
                "SELECT idempotency_key FROM submissions WHERE id = $1",
            )
            .bind(id)
            .fetch_one(&pool)
            .await
            .unwrap()
        }
    };
    assert_eq!(key(older).await.as_deref(), Some("k"));
    assert_eq!(key(newer).await, None);
    assert_eq!(
        scalar_i64(
            &db,
            "SELECT count(*) FROM pg_indexes WHERE indexname = 'idx_submissions_idempotency_v2'"
        )
        .await,
        1
    );
}

#[tokio::test]
async fn migration_007_drops_legacy_problem_bank() {
    let (_c, url) = start().await;
    let db = connect(&cfg(&url, "")).await.unwrap();
    let legacy = "SELECT count(*) FROM information_schema.tables \
                  WHERE table_name IN ('problems', 'problem_versions', 'test_cases')";
    db.migrate_to(6).await.unwrap();
    assert_eq!(scalar_i64(&db, legacy).await, 3);
    db.migrate_to(7).await.unwrap();
    assert_eq!(scalar_i64(&db, legacy).await, 0);
    assert_eq!(
        scalar_i64(
            &db,
            "SELECT count(*) FROM information_schema.columns WHERE table_name = 'submissions' \
             AND column_name IN ('problem_version_id', 'mode')"
        )
        .await,
        0
    );
    assert_eq!(
        scalar_i64(
            &db,
            "SELECT count(*) FROM pg_indexes WHERE indexname = 'idx_submissions_idempotency'"
        )
        .await,
        0
    );
}

#[tokio::test]
async fn insert_and_get_submission() {
    let e = env().await;
    let s = sub();
    e.db.insert_submission(&s).await.unwrap();
    let got = e.db.get_submission(&s.id).await.unwrap().unwrap();
    assert_eq!(got.id, s.id);
    assert_eq!(got.language, "python");
    assert_eq!(got.status, Status::Queued);
    assert_eq!(got.verdict, None);
    assert!(got.created_at > 1_700_000_000_000);
    assert!(
        e.db.get_submission(&Uuid::new_v4().to_string())
            .await
            .unwrap()
            .is_none()
    );
    assert!(e.db.get_submission("not-a-uuid").await.is_err());
}

#[tokio::test]
async fn set_status_refuses_terminal_rows() {
    let e = env().await;
    let s = sub();
    e.db.insert_submission(&s).await.unwrap();
    assert!(e.db.set_running(&s.id).await.unwrap());
    sqlx::query("UPDATE submissions SET status = 'completed' WHERE id = $1")
        .bind(Uuid::parse_str(&s.id).unwrap())
        .execute(e.db.pool())
        .await
        .unwrap();
    assert!(!e.db.set_running(&s.id).await.unwrap());
}

#[tokio::test]
async fn insert_submission_idempotent_returns_existing() {
    let e = env().await;
    let user = Uuid::new_v4();
    sqlx::query("INSERT INTO users (id, tenant_id, external_subject_id) VALUES ($1, $2, 'idem')")
        .bind(user)
        .bind(Uuid::parse_str(DEFAULT_TENANT_ID).unwrap())
        .execute(e.db.pool())
        .await
        .unwrap();
    let mut a = sub();
    a.user_id = Some(user.to_string());
    a.idempotency_key = Some("idem-key".into());
    let mut b = sub();
    b.user_id = a.user_id.clone();
    b.idempotency_key = a.idempotency_key.clone();
    let (id1, new1) = e.db.insert_submission_idempotent(&a).await.unwrap();
    let (id2, new2) = e.db.insert_submission_idempotent(&b).await.unwrap();
    assert!(new1 && !new2);
    assert_eq!(id1, a.id);
    assert_eq!(id1, id2);
}

/// A row written before migration 016 has no principal, but it still occupies the old
/// `(tenant, user_id, idempotency_key)` index the Go engine uses. A retry through the new path
/// must dedupe against it rather than fail: the unique violation is the collision, not an error
/// the caller can do anything about.
#[tokio::test]
async fn a_retry_dedupes_against_a_row_written_before_the_principal_existed() {
    let e = env().await;
    let user = Uuid::new_v4();
    sqlx::query("INSERT INTO users (id, tenant_id, external_subject_id) VALUES ($1, $2, 'pre016')")
        .bind(user)
        .bind(Uuid::parse_str(DEFAULT_TENANT_ID).unwrap())
        .execute(e.db.pool())
        .await
        .unwrap();
    let mut old = sub();
    old.user_id = Some(user.to_string());
    old.idempotency_key = Some("pre-016-key".into());
    e.db.insert_submission(&old).await.unwrap();
    // Exactly what a pre-016 write leaves behind.
    sqlx::query("UPDATE submissions SET principal_id = NULL WHERE id = $1")
        .bind(Uuid::parse_str(&old.id).unwrap())
        .execute(e.db.pool())
        .await
        .unwrap();

    let mut retry = sub();
    retry.user_id = old.user_id.clone();
    retry.idempotency_key = old.idempotency_key.clone();
    let (id, inserted) = e.db.insert_submission_idempotent(&retry).await.unwrap();
    assert!(!inserted, "the retry must not create a second submission");
    assert_eq!(
        id, old.id,
        "the retry gets the row that already holds the key"
    );

    // The path the gateway actually takes runs the insert inside a transaction. A unique
    // violation there would abort the transaction and the lookup that follows would fail, so a
    // retry that works on its own is not enough: it has to work with the surrounding
    // transaction still open.
    let mut again = sub();
    again.user_id = old.user_id.clone();
    again.idempotency_key = old.idempotency_key.clone();
    let principal = again.user_id.clone();
    let (id, inserted) = e
        .db
        .accept_with_dispatch_as(
            &again,
            b"fixture",
            None,
            "fixture-token",
            ae_db::Dispatch {
                stream: "submit",
                expires_at_ms: i64::MAX,
                scheduled: None,
            },
            principal.as_deref(),
        )
        .await
        .unwrap();
    assert!(!inserted, "the transactional retry must dedupe too");
    assert_eq!(id, old.id);
}

#[tokio::test]
async fn finish_with_results_writes_verdict_and_results() {
    let e = env().await;
    let s = sub();
    e.db.insert_submission(&s).await.unwrap();
    let rs = [
        result(0, Verdict::Accepted),
        result(1, Verdict::WrongAnswer),
    ];
    e.db.finish_with_results(&s.id, Verdict::WrongAnswer, &rs)
        .await
        .unwrap();
    let got = e.db.get_submission(&s.id).await.unwrap().unwrap();
    assert_eq!(got.status, Status::Completed);
    assert_eq!(got.verdict, Some(Verdict::WrongAnswer));
    assert_eq!((got.test_count, got.tests_passed), (2, 1));
    assert_eq!((got.cpu_time_ns, got.memory_bytes), (200, 2048));
    let stored = e.db.get_test_results(&s.id).await.unwrap();
    assert_eq!(stored.len(), 2);
    assert_eq!(stored[1].verdict, Verdict::WrongAnswer);
    assert_eq!(stored[0].stdout_preview, "out");
}

#[tokio::test]
async fn program_output_with_a_nul_byte_still_persists_a_verdict() {
    let e = env().await;
    let s = sub();
    e.db.insert_submission(&s).await.unwrap();
    let mut r = result(0, Verdict::Accepted);
    r.stdout_preview = "a\u{0}b".to_owned();
    r.stderr_preview = "\u{0}".to_owned();
    assert!(
        e.db.finish_with_results(&s.id, Verdict::Accepted, &[r])
            .await
            .unwrap(),
        "the verdict transaction commits"
    );
    let stored = e.db.get_test_results(&s.id).await.unwrap();
    assert_eq!(stored[0].stdout_preview, "a\u{FFFD}b");
    assert_eq!(stored[0].stderr_preview, "\u{FFFD}");
    assert_eq!(
        e.db.get_submission(&s.id).await.unwrap().unwrap().verdict,
        Some(Verdict::Accepted)
    );
}

#[tokio::test]
async fn finish_with_results_twice_creates_no_duplicates() {
    let e = env().await;
    let s = sub();
    e.db.insert_submission(&s).await.unwrap();
    let rs = [result(0, Verdict::Accepted), result(1, Verdict::Accepted)];
    let first =
        e.db.finish_with_results(&s.id, Verdict::Accepted, &rs)
            .await
            .unwrap();
    assert!(first);
    // Redelivery, even with a different verdict, must change nothing.
    let second =
        e.db.finish_with_results(
            &s.id,
            Verdict::RuntimeError,
            &[result(0, Verdict::RuntimeError)],
        )
        .await
        .unwrap();
    assert!(!second);
    let stored = e.db.get_test_results(&s.id).await.unwrap();
    assert_eq!(stored.len(), 2);
    assert_eq!(stored[0].verdict, Verdict::Accepted);
    let got = e.db.get_submission(&s.id).await.unwrap().unwrap();
    assert_eq!(got.verdict, Some(Verdict::Accepted));
    assert_eq!(got.test_count, 2);
}

#[tokio::test]
async fn finish_with_results_ignores_unknown_submission() {
    let e = env().await;
    let ghost = Uuid::new_v4().to_string();
    let r =
        e.db.finish_with_results(&ghost, Verdict::Accepted, &[result(0, Verdict::Accepted)])
            .await;
    assert!(!r.unwrap());
    assert_eq!(
        scalar_i64(&e.db, "SELECT count(*) FROM submission_test_results").await,
        0
    );
}

#[tokio::test]
async fn fail_cancel_touch_and_delete() {
    let e = env().await;
    let a = sub();
    let b = sub();
    let c = sub();
    for s in [&a, &b, &c] {
        e.db.insert_submission(s).await.unwrap();
    }
    assert!(
        e.db.fail_submission(&a.id, Verdict::CompilationError, "boom")
            .await
            .unwrap()
    );
    assert!(
        !e.db
            .fail_submission(&a.id, Verdict::InternalError, "again")
            .await
            .unwrap()
    );
    let got = e.db.get_submission(&a.id).await.unwrap().unwrap();
    assert_eq!(
        (got.status, got.verdict, got.compile_stderr.as_str()),
        (Status::Failed, Some(Verdict::CompilationError), "boom")
    );
    assert!(e.db.cancel_submission(&b.id).await.unwrap());
    assert!(!e.db.cancel_submission(&b.id).await.unwrap());
    let got = e.db.get_submission(&b.id).await.unwrap().unwrap();
    assert_eq!(got.verdict, Some(Verdict::Cancelled));
    e.db.touch_submission(&c.id).await.unwrap();
    e.db.finish_with_results(&c.id, Verdict::Accepted, &[result(0, Verdict::Accepted)])
        .await
        .unwrap();
    assert!(e.db.delete_submission(&c.id).await.unwrap());
    assert!(!e.db.delete_submission(&c.id).await.unwrap());
    assert!(e.db.get_test_results(&c.id).await.unwrap().is_empty());
}

#[tokio::test]
async fn orphaned_submissions_lists_only_stale_queued() {
    let e = env().await;
    let fresh = sub();
    let old = sub();
    e.db.insert_submission(&fresh).await.unwrap();
    e.db.insert_submission(&old).await.unwrap();
    sqlx::query("UPDATE submissions SET updated_at = now() - interval '3 minutes' WHERE id = $1")
        .bind(Uuid::parse_str(&old.id).unwrap())
        .execute(e.db.pool())
        .await
        .unwrap();
    let orphans = e.db.orphaned_submissions().await.unwrap();
    assert!(orphans.contains(&old.id));
    assert!(!orphans.contains(&fresh.id));
    assert!(
        !e.db.claim_orphan(&fresh.id).await.unwrap(),
        "fresh rows are not claimable"
    );
    assert!(e.db.claim_orphan(&old.id).await.unwrap());
    assert!(
        !e.db.claim_orphan(&old.id).await.unwrap(),
        "only one claimant wins"
    );
    assert!(!e.db.orphaned_submissions().await.unwrap().contains(&old.id));
}

#[tokio::test]
async fn due_dispatches_fails_legacy_expired_running_submission() {
    let e = env().await;
    let mut submission = sub();
    submission.status = Status::Running;
    e.db.insert_submission(&submission).await.unwrap();
    sqlx::query(
        "UPDATE submissions SET updated_at = now() - interval '1 minute' \
         WHERE id = $1",
    )
    .bind(Uuid::parse_str(&submission.id).unwrap())
    .execute(e.db.pool())
    .await
    .unwrap();

    let _ = e.db.due_dispatches().await.unwrap();
    let recovered = e.db.get_submission(&submission.id).await.unwrap().unwrap();
    assert_eq!(recovered.status, Status::Failed);
    assert_eq!(recovered.verdict, Some(Verdict::InternalError));
    let delivery = e.db.claim_terminal_delivery().await.unwrap();
    assert!(delivery.is_some());
}

#[tokio::test]
async fn mark_webhook_delivered_is_true_only_once() {
    let e = env().await;
    let s = sub();
    e.db.insert_submission(&s).await.unwrap();
    assert!(e.db.mark_webhook_delivered(&s.id).await.unwrap());
    assert!(!e.db.mark_webhook_delivered(&s.id).await.unwrap());
    assert!(
        !e.db
            .mark_webhook_delivered(&Uuid::new_v4().to_string())
            .await
            .unwrap()
    );
    let handles: Vec<_> = (0..2)
        .map(|_| {
            let (db, id) = (e.db.clone(), sub());
            tokio::spawn(async move {
                db.insert_submission(&id).await.unwrap();
                let (a, b) = tokio::join!(
                    db.mark_webhook_delivered(&id.id),
                    db.mark_webhook_delivered(&id.id)
                );
                u8::from(a.unwrap()) + u8::from(b.unwrap())
            })
        })
        .collect();
    for h in handles {
        assert_eq!(h.await.unwrap(), 1);
    }
}

#[tokio::test]
async fn rls_blocks_cross_tenant_reads_via_app_pool() {
    let e = env().await;
    let other = Uuid::new_v4();
    sqlx::query("INSERT INTO tenants (id, name, slug) VALUES ($1, 'Other', 'other')")
        .bind(other)
        .execute(e.db.pool())
        .await
        .unwrap();
    let mine = sub();
    let mut theirs = sub();
    theirs.tenant_id = other.to_string();
    e.db.insert_submission(&mine).await.unwrap();
    e.db.insert_submission(&theirs).await.unwrap();
    sqlx::query("ALTER ROLE aethercode_app PASSWORD 'app'")
        .execute(e.db.pool())
        .await
        .unwrap();
    let app_url = e
        .url
        .replace("aethercode:aethercode@", "aethercode_app:app@");
    let db = connect(&cfg(&e.url, &app_url)).await.unwrap();

    let ids = |mut tx: sqlx::Transaction<'static, sqlx::Postgres>| async move {
        let rows = sqlx::query("SELECT id::text FROM submissions")
            .fetch_all(&mut *tx)
            .await
            .unwrap();
        rows.iter()
            .map(|r| r.get::<String, _>(0))
            .collect::<Vec<_>>()
    };
    let seen = ids(db.app_tx(DEFAULT_TENANT_ID).await.unwrap()).await;
    assert_eq!(seen, vec![mine.id.clone()]);
    let seen = ids(db.app_tx(&other.to_string()).await.unwrap()).await;
    assert_eq!(seen, vec![theirs.id.clone()]);
    // No tenant set at all: nothing is visible.
    let rows = sqlx::query("SELECT id FROM submissions")
        .fetch_all(db.app_pool())
        .await
        .unwrap();
    assert!(rows.is_empty());
}

#[tokio::test]
async fn separated_runtime_roles_enforce_the_scope_and_run_durable_jobs() {
    let e = env().await;
    sqlx::raw_sql("CREATE ROLE gate LOGIN PASSWORD 'fixture'; GRANT aether_exec_gateway TO gate;
                   CREATE ROLE work LOGIN PASSWORD 'fixture'; GRANT aether_exec_worker TO work;
                   CREATE ROLE caller LOGIN PASSWORD 'fixture'; GRANT aether_exec_scoped TO caller;")
        .execute(e.db.pool()).await.unwrap();
    let login = |role| {
        e.url
            .replace("aethercode:aethercode@", &format!("{role}:fixture@"))
    };
    let gateway = connect(&cfg(&login("gate"), &login("caller")))
        .await
        .unwrap();
    let worker = connect(&cfg(&login("work"), "")).await.unwrap();
    gateway.require_current_schema().await.unwrap();
    gateway.require_runtime_roles(true).await.unwrap();
    worker.require_runtime_roles(false).await.unwrap();
    assert!(e.db.require_runtime_roles(false).await.is_err());
    assert!(
        sqlx::query("SELECT payload FROM execution_job_payloads")
            .fetch_all(gateway.pool())
            .await
            .is_err()
    );
    assert!(
        sqlx::query(
            "SELECT submission_id, stream, work_units, expires_at_ms \
             FROM execution_job_payloads"
        )
        .fetch_all(gateway.pool())
        .await
        .is_ok()
    );
    assert!(
        sqlx::query("SELECT id FROM users")
            .fetch_all(worker.pool())
            .await
            .is_err()
    );
    let tenant = Uuid::parse_str(DEFAULT_TENANT_ID).unwrap();
    let mut users = Vec::new();
    for subject in ["first", "second"] {
        let id = sqlx::query_scalar::<_, Uuid>(
            "INSERT INTO users (tenant_id, external_subject_id, email, display_name)
             VALUES ($1, $2, $2, $2) RETURNING id",
        )
        .bind(tenant)
        .bind(subject)
        .fetch_one(gateway.pool())
        .await
        .unwrap();
        users.push(id);
    }
    let mut mine = sub();
    mine.user_id = Some(users[0].to_string());
    gateway
        .accept_execution(&mine, b"fixture", None, "run", i64::MAX, "fixture-token")
        .await
        .unwrap();
    assert!(
        gateway
            .get_owned_submission(&mine.id, tenant, users[0])
            .await
            .unwrap()
            .is_some()
    );
    assert!(
        gateway
            .get_owned_submission(&mine.id, tenant, users[1])
            .await
            .unwrap()
            .is_none()
    );
    assert!(
        !gateway
            .cancel_owned_submission(&mine.id, tenant, users[1])
            .await
            .unwrap()
    );
    let owner = Uuid::new_v4().to_string();
    assert!(worker.claim_execution(&mine.id, &owner).await.unwrap());
    assert_eq!(
        worker.execution_payload(&mine.id).await.unwrap().unwrap(),
        b"fixture"
    );
    assert!(
        worker
            .finish_execution(
                &mine.id,
                Some(&owner),
                Verdict::Accepted,
                &[result(0, Verdict::Accepted)]
            )
            .await
            .unwrap()
    );
    assert_eq!(
        gateway
            .get_owned_test_results(&mine.id, tenant, users[0])
            .await
            .unwrap()
            .len(),
        1
    );
    assert!(
        gateway
            .get_owned_test_results(&mine.id, tenant, users[1])
            .await
            .unwrap()
            .is_empty()
    );
    let mut queued = sub();
    queued.user_id = mine.user_id;
    gateway
        .accept_execution(&queued, b"fixture", None, "run", i64::MAX, "fixture-token")
        .await
        .unwrap();
    assert!(
        gateway
            .cancel_owned_submission(&queued.id, tenant, users[0])
            .await
            .unwrap()
    );
}

#[tokio::test]
async fn fleet_scheduler_orders_work_and_reserves_capacity_across_connections() {
    let e = env().await;
    let replica = connect(&cfg(&e.url, "")).await.unwrap();
    let admit = |db: Db, job: Submission, stream: &'static str, work, weight| async move {
        db.accept_with_dispatch(
            &job,
            b"fixture",
            None,
            "fixture-token",
            ae_db::Dispatch {
                stream,
                expires_at_ms: i64::MAX,
                scheduled: Some(ae_db::ScheduledIntake {
                    work_units: work,
                    tier_weight: weight,
                    max_units: 12,
                }),
            },
        )
        .await
    };
    let expensive = sub();
    let short_a = sub();
    let short_b = sub();
    admit(e.db.clone(), expensive.clone(), "submit", 9, 3)
        .await
        .unwrap();
    admit(e.db.clone(), short_a.clone(), "run", 2, 1)
        .await
        .unwrap();
    admit(replica.clone(), short_b.clone(), "run", 2, 1)
        .await
        .unwrap();
    assert!(matches!(
        admit(replica.clone(), sub(), "submit", 4, 3).await,
        Err(ae_db::Error::QueueCapacity)
    ));
    assert_eq!(e.db.scheduled_metrics("submit").await.unwrap().0, 1);
    let owner = Uuid::new_v4().to_string();
    assert!(
        !replica
            .claim_execution(&expensive.id, &owner)
            .await
            .unwrap()
    );
    let first = e.db.claim_scheduled(&owner).await.unwrap().unwrap().id;
    let second = replica.claim_scheduled(&owner).await.unwrap().unwrap().id;
    let third = e.db.claim_scheduled(&owner).await.unwrap().unwrap().id;
    assert_eq!(second, expensive.id);
    assert_eq!(
        std::collections::HashSet::from([first, third]),
        std::collections::HashSet::from([short_a.id, short_b.id])
    );
    assert!(replica.claim_scheduled(&owner).await.unwrap().is_none());
}

#[tokio::test]
async fn app_pool_falls_back_to_main_pool_without_url() {
    let e = env().await;
    assert_eq!(
        scalar_i64(&Db::clone(&e.db), "SELECT count(*) FROM schema_version").await,
        migrations()
    );
    let n: i64 = sqlx::query_scalar("SELECT count(*) FROM schema_version")
        .fetch_one(e.db.app_pool())
        .await
        .unwrap();
    assert_eq!(n, migrations());
}

#[test]
fn truncate_respects_char_boundaries() {
    assert_eq!(truncate("hello", 10), "hello");
    assert_eq!(truncate("hello", 3), "hel");
    assert_eq!(truncate("héllo", 2), "h");
    assert_eq!(truncate("héllo", 3), "hé");
    assert_eq!(truncate("", 0), "");
}

#[tokio::test]
async fn db_futures_are_send_for_worker_tasks() {
    let e = env().await;
    let s = sub();
    e.db.insert_submission(&s).await.unwrap();
    let db = e.db.clone();
    let id = s.id.clone();
    tokio::spawn(async move {
        db.finish_with_results(&id, Verdict::Accepted, &[result(0, Verdict::Accepted)])
            .await
            .unwrap();
        db.delete_submission(&id).await.unwrap();
        db.app_tx(DEFAULT_TENANT_ID).await.unwrap();
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn finish_after_cancel_writes_no_results() {
    let e = env().await;
    let s = sub();
    e.db.insert_submission(&s).await.unwrap();
    assert!(e.db.cancel_submission(&s.id).await.unwrap());
    let finished =
        e.db.finish_with_results(&s.id, Verdict::Accepted, &[result(0, Verdict::Accepted)])
            .await
            .unwrap();
    assert!(!finished);
    assert!(e.db.get_test_results(&s.id).await.unwrap().is_empty());
    let got = e.db.get_submission(&s.id).await.unwrap().unwrap();
    assert_eq!(
        (got.status, got.verdict),
        (Status::Failed, Some(Verdict::Cancelled))
    );
}

#[tokio::test]
async fn durable_dispatch_and_fenced_execution_survive_redis_delivery_loss() {
    let e = env().await;
    let s = sub();
    let payload = b"job envelope";
    assert_eq!(
        e.db.accept_execution(
            &s,
            payload,
            Some(b"callback"),
            "ac:submissions:run",
            i64::MAX,
            "token"
        )
        .await
        .unwrap(),
        (s.id.clone(), true),
    );
    assert_eq!(
        e.db.execution_payload(&s.id).await.unwrap().as_deref(),
        Some(payload.as_slice())
    );
    assert_eq!(
        e.db.verify_execution_token(&s.id, "token").await.unwrap(),
        Some(true)
    );
    assert_eq!(
        e.db.verify_execution_token(&s.id, "other").await.unwrap(),
        Some(false)
    );
    sqlx::query("UPDATE execution_job_payloads SET next_dispatch_at = now()")
        .execute(e.db.pool())
        .await
        .unwrap();
    let due = e.db.due_dispatches().await.unwrap();
    assert_eq!(
        due,
        vec![(s.id.clone(), "ac:submissions:run".into(), i64::MAX)]
    );
    assert!(e.db.due_dispatches().await.unwrap().is_empty());

    let first = Uuid::new_v4().to_string();
    let second = Uuid::new_v4().to_string();
    assert!(e.db.claim_execution(&s.id, &first).await.unwrap());
    assert!(!e.db.claim_execution(&s.id, &second).await.unwrap());
    assert!(
        !e.db
            .fail_execution(&s.id, None, true, Verdict::InternalError, "queue expiry")
            .await
            .unwrap()
    );
    sqlx::query("UPDATE submissions SET execution_lease_until = now()")
        .execute(e.db.pool())
        .await
        .unwrap();
    assert!(e.db.claim_execution(&s.id, &second).await.unwrap());
    assert!(
        !e.db
            .finish_execution(&s.id, Some(&first), Verdict::WrongAnswer, &[])
            .await
            .unwrap()
    );
    assert!(
        e.db.finish_execution(&s.id, Some(&second), Verdict::Accepted, &[])
            .await
            .unwrap()
    );
    assert!(e.db.execution_payload(&s.id).await.unwrap().is_none());
    assert_eq!(
        e.db.verify_execution_token(&s.id, "token").await.unwrap(),
        Some(true)
    );
    sqlx::query("UPDATE execution_terminal_deliveries SET next_attempt_at = now()")
        .execute(e.db.pool())
        .await
        .unwrap();
    let delivery = e.db.claim_terminal_delivery().await.unwrap().unwrap();
    assert!(delivery.publish);
    assert_eq!(delivery.event.id, format!("{}:verdict", s.id));
    assert_eq!(delivery.event.data.unwrap()["verdict"], "accepted");
    assert_eq!(delivery.callback.as_deref(), Some(b"callback".as_slice()));
    assert!(e.db.claim_terminal_delivery().await.unwrap().is_none());
    e.db.mark_terminal_published(&s.id).await.unwrap();
    e.db.record_callback_attempt(&s.id, true).await.unwrap();
    assert_eq!(scalar_i64(&e.db,
        "SELECT count(*) FROM execution_terminal_deliveries WHERE published_at IS NOT NULL AND callback IS NULL"
    ).await, 1);
}

// Round 3: the guard clauses that had no test (AUDIT-M06). Each test below
// fails when its guard is deleted from the SQL.
// ---------------------------------------------------------------------------

/// `claim_execution` refuses a row that already reached a terminal status.
#[tokio::test]
async fn claim_refuses_terminal_rows() {
    let e = env().await;
    let s = sub();
    e.db.insert_submission(&s).await.unwrap();
    let owner = Uuid::new_v4().to_string();
    assert!(e.db.claim_execution(&s.id, &owner).await.unwrap());
    assert!(
        e.db.finish_execution(&s.id, Some(&owner), Verdict::Accepted, &[])
            .await
            .unwrap()
    );
    // Expire the lease too, so the refusal below can only come from the terminal
    // clause and not from the live-lease clause next to it.
    sqlx::query("UPDATE submissions SET execution_lease_until = now() WHERE id = $1")
        .bind(Uuid::parse_str(&s.id).unwrap())
        .execute(e.db.pool())
        .await
        .unwrap();
    assert!(
        !e.db
            .claim_execution(&s.id, &Uuid::new_v4().to_string())
            .await
            .unwrap(),
        "a terminal row must not be claimable"
    );
}

/// `claim_execution` stops handing out a job once `execution_attempts` reaches 5.
#[tokio::test]
async fn claim_stops_after_the_retry_limit() {
    let e = env().await;
    let s = sub();
    assert_eq!(
        e.db.accept_execution(&s, b"in", None, "run", i64::MAX, "tok")
            .await
            .unwrap(),
        (s.id.clone(), true)
    );
    for attempt in 1..=5 {
        assert!(
            e.db.claim_execution(&s.id, &Uuid::new_v4().to_string())
                .await
                .unwrap(),
            "claim {attempt} must succeed"
        );
        sqlx::query("UPDATE submissions SET execution_lease_until = now() WHERE id = $1")
            .bind(Uuid::parse_str(&s.id).unwrap())
            .execute(e.db.pool())
            .await
            .unwrap();
    }
    assert!(
        !e.db
            .claim_execution(&s.id, &Uuid::new_v4().to_string())
            .await
            .unwrap(),
        "claim 6 must be refused: execution_attempts reached 5"
    );
}

/// `PICK` in the fleet scheduler stops re-dispatching a lapsed attempt at the same ceiling.
#[tokio::test]
async fn scheduler_stops_redispatching_after_the_retry_limit() {
    let e = env().await;
    let s = sub();
    e.db.accept_with_dispatch(
        &s,
        b"fixture",
        None,
        "tok",
        ae_db::Dispatch {
            stream: "run",
            expires_at_ms: i64::MAX,
            scheduled: Some(ae_db::ScheduledIntake {
                work_units: 1,
                tier_weight: 1,
                max_units: 12,
            }),
        },
    )
    .await
    .unwrap();
    // Park the row as a lapsed attempt that has already used all five attempts.
    sqlx::query(
        "UPDATE submissions SET status = 'running', execution_attempts = 5, \
         execution_lease_until = now() - interval '1 second' WHERE id = $1",
    )
    .bind(Uuid::parse_str(&s.id).unwrap())
    .execute(e.db.pool())
    .await
    .unwrap();
    assert!(
        e.db.claim_scheduled(&Uuid::new_v4().to_string())
            .await
            .unwrap()
            .is_none(),
        "a job at execution_attempts = 5 must not be dispatched again"
    );
    // One attempt below the ceiling is still dispatchable, so the test pins the
    // count and not the status.
    sqlx::query("UPDATE submissions SET execution_attempts = 4 WHERE id = $1")
        .bind(Uuid::parse_str(&s.id).unwrap())
        .execute(e.db.pool())
        .await
        .unwrap();
    let claimed =
        e.db.claim_scheduled(&Uuid::new_v4().to_string())
            .await
            .unwrap();
    if claimed.is_none() {
        // The panic is the failure; this second call exists only to tell the two causes
        // apart the next time it happens, because the message alone cannot: a claim that
        // succeeds immediately afterwards was refused momentarily (the fleet lock), one
        // that is refused again means the row itself is being filtered out.
        tokio::time::sleep(std::time::Duration::from_millis(250)).await;
        let again =
            e.db.claim_scheduled(&Uuid::new_v4().to_string())
                .await
                .unwrap();
        panic!(
            "claim_scheduled returned None for a row at execution_attempts = 4 with a lapsed lease; \
             an immediate retry returned {}",
            if again.is_some() {
                "Some, so the first refusal was transient"
            } else {
                "None again, so the row is being filtered out"
            }
        );
    }
    assert_eq!(claimed.unwrap().id, s.id);
}

/// `update_execution` moves a row only for its owner, only on a live lease, and only
/// while the row is non-terminal.
#[tokio::test]
async fn update_execution_requires_the_owner_and_a_live_lease() {
    let e = env().await;
    let s = sub();
    e.db.insert_submission(&s).await.unwrap();
    let owner = Uuid::new_v4().to_string();
    let other = Uuid::new_v4().to_string();
    assert!(e.db.claim_execution(&s.id, &owner).await.unwrap());
    assert!(
        !e.db
            .update_execution(&s.id, &other, Some(Status::Compiling))
            .await
            .unwrap(),
        "a different owner must not move the row"
    );
    assert!(
        e.db.update_execution(&s.id, &owner, Some(Status::Compiling))
            .await
            .unwrap(),
        "the owner with a live lease must move the row"
    );
    sqlx::query(
        "UPDATE submissions SET execution_lease_until = now() - interval '1 second' WHERE id = $1",
    )
    .bind(Uuid::parse_str(&s.id).unwrap())
    .execute(e.db.pool())
    .await
    .unwrap();
    assert!(
        !e.db.update_execution(&s.id, &owner, None).await.unwrap(),
        "an expired lease must be refused even for the owner"
    );
    // A terminal row stays put even for the owner holding a live lease.
    sqlx::query(
        "UPDATE submissions SET status = 'completed', execution_lease_until = now() + interval '45 seconds' WHERE id = $1",
    )
    .bind(Uuid::parse_str(&s.id).unwrap())
    .execute(e.db.pool())
    .await
    .unwrap();
    assert!(
        !e.db
            .update_execution(&s.id, &owner, Some(Status::Running))
            .await
            .unwrap(),
        "a terminal row must not move"
    );
}

/// Both terminal writers refuse a stale owner and an expired lease, and write nothing then.
#[tokio::test]
async fn finish_and_fail_require_the_owner_and_a_live_lease() {
    let e = env().await;
    let s = sub();
    e.db.insert_submission(&s).await.unwrap();
    let owner = Uuid::new_v4().to_string();
    let other = Uuid::new_v4().to_string();
    assert!(e.db.claim_execution(&s.id, &owner).await.unwrap());
    assert!(
        !e.db
            .fail_execution(&s.id, Some(&other), false, Verdict::InternalError, "stale")
            .await
            .unwrap(),
        "fail_execution must refuse another owner"
    );
    sqlx::query(
        "UPDATE submissions SET execution_lease_until = now() - interval '1 second' WHERE id = $1",
    )
    .bind(Uuid::parse_str(&s.id).unwrap())
    .execute(e.db.pool())
    .await
    .unwrap();
    assert!(
        !e.db
            .finish_execution(&s.id, Some(&owner), Verdict::Accepted, &[])
            .await
            .unwrap(),
        "finish_execution must refuse an expired lease held by the right owner"
    );
    assert!(
        !e.db
            .fail_execution(
                &s.id,
                Some(&owner),
                false,
                Verdict::InternalError,
                "expired"
            )
            .await
            .unwrap(),
        "fail_execution must refuse an expired lease held by the right owner"
    );
    let got = e.db.get_submission(&s.id).await.unwrap().unwrap();
    assert_eq!(
        (got.status, got.verdict),
        (Status::Running, None),
        "a refused terminal write must leave the row untouched"
    );
}

/// One request larger than the whole admission budget is clamped to it, and the
/// next request is refused because the budget is then full.
#[tokio::test]
async fn one_request_larger_than_the_budget_is_clamped_to_it() {
    let e = env().await;
    let huge = sub();
    // max_units 12 against a request priced at 1000: the clamp admits it at the
    // whole budget. Without the clamp the reservation is refused.
    e.db.accept_with_dispatch(
        &huge,
        b"fixture",
        None,
        "tok",
        ae_db::Dispatch {
            stream: "run",
            expires_at_ms: i64::MAX,
            scheduled: Some(ae_db::ScheduledIntake {
                work_units: 1_000,
                tier_weight: 1,
                max_units: 12,
            }),
        },
    )
    .await
    .unwrap();
    assert!(matches!(
        e.db.accept_with_dispatch(
            &sub(),
            b"fixture",
            None,
            "tok",
            ae_db::Dispatch {
                stream: "run",
                expires_at_ms: i64::MAX,
                scheduled: Some(ae_db::ScheduledIntake {
                    work_units: 1,
                    tier_weight: 1,
                    max_units: 12,
                }),
            },
        )
        .await,
        Err(ae_db::Error::QueueCapacity)
    ));
}
