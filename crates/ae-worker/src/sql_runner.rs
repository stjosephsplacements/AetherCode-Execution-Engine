//! Isolated PostgreSQL and MySQL test runner for SQL questions.

use crate::runner::Outcome;
use crate::sql_policy::SqlMode;
use crate::sql_scope::{CLEANUP_LIMIT, MySqlScope, PgScope, reap_mysql, reap_postgres};
use crate::{Bus, Error, Result};
use ae_core::eventlog::{Event, EventType};
use ae_core::judge::judge_output;
use ae_core::model::{Checker, TestResult, Verdict};
use ae_db::truncate;
use ae_queue::TestData;
use futures_util::{Stream, TryStreamExt};
use serde_json::json;
use sqlparser::ast::{SetExpr, Statement};
use sqlparser::dialect::{MySqlDialect, PostgreSqlDialect};
use sqlparser::parser::Parser;
use sqlx::mysql::{MySqlConnectOptions, MySqlDatabaseError, MySqlPoolOptions, MySqlRow};
use sqlx::postgres::{PgConnectOptions, PgPoolOptions, PgRow, PgValueFormat};
use sqlx::{Column, ConnectOptions, Connection, MySqlPool, PgPool, Row, TypeInfo, ValueRef};
use std::sync::OnceLock;
use std::time::Duration;
use tokio::time::Instant;

const MAX_SQL_ROWS: usize = 10_000;
const MAX_SQL_OUTPUT_BYTES: usize = 1_048_576;
// A scope holds a provisioning connection and a query connection. At the
// overlay's 20-worker ceiling this reserves at most 160 sessions per SQL server.
const SQL_SCOPES_PER_WORKER: u32 = 4;

static PG_POOL: OnceLock<std::result::Result<PgPool, String>> = OnceLock::new();
static MYSQL_POOL: OnceLock<std::result::Result<MySqlPool, String>> = OnceLock::new();
static PG_PROBE_POOL: OnceLock<std::result::Result<PgPool, String>> = OnceLock::new();
static MYSQL_PROBE_POOL: OnceLock<std::result::Result<MySqlPool, String>> = OnceLock::new();

fn pg_pool() -> std::result::Result<&'static PgPool, Error> {
    let res = PG_POOL.get_or_init(|| {
        let url = std::env::var("EXEC_POSTGRES_URL")
            .map_err(|_| "EXEC_POSTGRES_URL is not configured".to_owned())?;
        let options: PgConnectOptions = url
            .parse()
            .map_err(|_| "invalid PostgreSQL execution database configuration".to_owned())?;
        Ok(PgPoolOptions::new()
            .max_connections(SQL_SCOPES_PER_WORKER)
            .acquire_timeout(Duration::from_secs(5))
            .connect_lazy_with(options.disable_statement_logging()))
    });
    res.as_ref().map_err(|e| Error::Other(e.clone()))
}

fn mysql_pool() -> std::result::Result<&'static MySqlPool, Error> {
    let res = MYSQL_POOL.get_or_init(|| {
        let url = std::env::var("EXEC_MYSQL_URL")
            .map_err(|_| "EXEC_MYSQL_URL is not configured".to_owned())?;
        let options: MySqlConnectOptions = url
            .parse()
            .map_err(|_| "invalid MySQL execution database configuration".to_owned())?;
        Ok(MySqlPoolOptions::new()
            .max_connections(SQL_SCOPES_PER_WORKER)
            .acquire_timeout(Duration::from_secs(5))
            .connect_lazy_with(options.disable_statement_logging()))
    });
    res.as_ref().map_err(|e| Error::Other(e.clone()))
}

fn pg_probe_pool() -> std::result::Result<&'static PgPool, Error> {
    let res = PG_PROBE_POOL.get_or_init(|| {
        let url = std::env::var("EXEC_POSTGRES_URL")
            .map_err(|_| "EXEC_POSTGRES_URL is not configured".to_owned())?;
        let options: PgConnectOptions = url
            .parse()
            .map_err(|_| "invalid PostgreSQL execution database configuration".to_owned())?;
        Ok(PgPoolOptions::new()
            .max_connections(1)
            .acquire_timeout(Duration::from_secs(3))
            .connect_lazy_with(options.disable_statement_logging()))
    });
    res.as_ref().map_err(|e| Error::Other(e.clone()))
}

fn mysql_probe_pool() -> std::result::Result<&'static MySqlPool, Error> {
    let res = MYSQL_PROBE_POOL.get_or_init(|| {
        let url = std::env::var("EXEC_MYSQL_URL")
            .map_err(|_| "EXEC_MYSQL_URL is not configured".to_owned())?;
        let options: MySqlConnectOptions = url
            .parse()
            .map_err(|_| "invalid MySQL execution database configuration".to_owned())?;
        Ok(MySqlPoolOptions::new()
            .max_connections(1)
            .acquire_timeout(Duration::from_secs(3))
            .connect_lazy_with(options.disable_statement_logging()))
    });
    res.as_ref().map_err(|e| Error::Other(e.clone()))
}

pub async fn probe_sql_execution(registry: &ae_sandbox::Registry) {
    let postgres = async {
        match pg_probe_pool() {
            Ok(pool) => sqlx::query("SELECT 1").execute(pool).await.is_ok(),
            Err(_) => false,
        }
    };
    let mysql = async {
        match mysql_probe_pool() {
            Ok(pool) => sqlx::query("SELECT 1").execute(pool).await.is_ok(),
            Err(_) => false,
        }
    };
    let timeout = Duration::from_secs(3);
    let (pg, my) = tokio::join!(
        tokio::time::timeout(timeout, postgres),
        tokio::time::timeout(timeout, mysql),
    );
    registry.set_external_availability("postgres", matches!(pg, Ok(true)));
    registry.set_external_availability("mysql", matches!(my, Ok(true)));
}

#[derive(Debug)]
enum SqlExecOutcome {
    Output(String),
    RuntimeError(String),
    OutputLimitExceeded,
    TimeLimitExceeded,
}

fn format_pg_value(row: &PgRow, idx: usize) -> String {
    let Ok(raw) = row.try_get_raw(idx) else {
        return "NULL".to_owned();
    };
    if raw.is_null() {
        return "NULL".to_owned();
    }
    let type_info = raw.type_info();
    let type_name = type_info.name();
    match type_name {
        "BOOL" => row
            .try_get::<bool, _>(idx)
            .map(|v| v.to_string())
            .unwrap_or_else(|_| "NULL".to_owned()),
        "INT2" => row
            .try_get::<i16, _>(idx)
            .map(|v| v.to_string())
            .unwrap_or_else(|_| "NULL".to_owned()),
        "INT4" => row
            .try_get::<i32, _>(idx)
            .map(|v| v.to_string())
            .unwrap_or_else(|_| "NULL".to_owned()),
        "INT8" => row
            .try_get::<i64, _>(idx)
            .map(|v| v.to_string())
            .unwrap_or_else(|_| "NULL".to_owned()),
        "FLOAT4" => row
            .try_get::<f32, _>(idx)
            .map(|v| v.to_string())
            .unwrap_or_else(|_| "NULL".to_owned()),
        "FLOAT8" => row
            .try_get::<f64, _>(idx)
            .map(|v| v.to_string())
            .unwrap_or_else(|_| "NULL".to_owned()),
        // Query results arrive as PostgreSQL's own text (see pg_query). RETURNING rows are binary: a type with no text form
        // shows its bytes, never an empty cell, since two different values must not look the same to the checker.
        _ => {
            if let (PgValueFormat::Text, Ok(text)) = (raw.format(), raw.as_str()) {
                text.to_owned()
            } else if let Ok(s) = row.try_get::<String, _>(idx) {
                s
            } else {
                raw.as_bytes()
                    .unwrap_or_default()
                    .iter()
                    .fold("\\x".to_owned(), |hex, byte| format!("{hex}{byte:02x}"))
            }
        }
    }
}

fn format_mysql_value(row: &MySqlRow, idx: usize) -> String {
    let Ok(raw) = row.try_get_raw(idx) else {
        return "NULL".to_owned();
    };
    if raw.is_null() {
        return "NULL".to_owned();
    }
    let type_name = raw.type_info().name().to_owned();
    match type_name.as_str() {
        "BOOLEAN" => row
            .try_get::<bool, _>(idx)
            .map(|v| v.to_string())
            .unwrap_or_else(|_| "NULL".to_owned()),
        "FLOAT" | "DOUBLE" => row
            .try_get::<f64, _>(idx)
            .map(|v| v.to_string())
            .unwrap_or_else(|_| "NULL".to_owned()),
        // Rows arrive over the text protocol (see mysql_fetch), so the bytes are the server's own text: 10.50 stays 10.50 and
        // a date is a date. What is not text shows its bytes, never an empty cell.
        _ => {
            let bytes = row.try_get_unchecked::<Vec<u8>, _>(idx).unwrap_or_default();
            String::from_utf8(bytes).unwrap_or_else(|e| {
                e.as_bytes()
                    .iter()
                    .fold("0x".to_owned(), |hex, byte| format!("{hex}{byte:02x}"))
            })
        }
    }
}

// Keep at most one decoded row and the bounded result buffer in memory.
async fn format_rows<R: Row>(
    mut rows: impl Stream<Item = std::result::Result<R, sqlx::Error>> + Unpin,
    format_value: impl Fn(&R, usize) -> String,
) -> std::result::Result<SqlExecOutcome, sqlx::Error> {
    let mut out = String::new();
    let mut count = 0;
    while let Some(row) = rows.try_next().await? {
        count += 1;
        if count > MAX_SQL_ROWS {
            return Ok(SqlExecOutcome::OutputLimitExceeded);
        }
        if count == 1 {
            for (i, col) in row.columns().iter().enumerate() {
                if i > 0 {
                    out.push('\t');
                }
                if col.name().len() >= MAX_SQL_OUTPUT_BYTES.saturating_sub(out.len()) {
                    return Ok(SqlExecOutcome::OutputLimitExceeded);
                }
                out.push_str(col.name());
            }
            out.push('\n');
        }
        for i in 0..row.columns().len() {
            if i > 0 {
                out.push('\t');
            }
            let value = format_value(&row, i);
            if value.len() >= MAX_SQL_OUTPUT_BYTES.saturating_sub(out.len()) {
                return Ok(SqlExecOutcome::OutputLimitExceeded);
            }
            out.push_str(&value);
        }
        out.push('\n');
    }
    Ok(SqlExecOutcome::Output(out))
}

async fn pg_exec(
    conn: &mut sqlx::PgConnection,
    sql: String,
) -> std::result::Result<(), sqlx::Error> {
    sqlx::query(sqlx::AssertSqlSafe(sql))
        .execute(conn)
        .await
        .map(|_| ())
}

async fn pg_raw_exec(
    conn: &mut sqlx::PgConnection,
    sql: String,
) -> std::result::Result<(), sqlx::Error> {
    sqlx::raw_sql(sqlx::AssertSqlSafe(sql))
        .execute(conn)
        .await
        .map(|_| ())
}

async fn pg_fetch(
    conn: &mut sqlx::PgConnection,
    sql: String,
) -> std::result::Result<SqlExecOutcome, sqlx::Error> {
    format_rows(
        sqlx::query(sqlx::AssertSqlSafe(sql)).fetch(conn),
        format_pg_value,
    )
    .await
}

/// Runs one query and returns its rows as PostgreSQL's own text, so every type (NUMERIC, DATE, arrays) prints as it does in
/// psql. The candidate's SQL still goes through the extended protocol, which refuses a second statement; only the FETCH,
/// which is ours, uses the simple one, because that is what answers in text.
async fn pg_query(
    conn: &mut sqlx::PgConnection,
    sql: &str,
) -> std::result::Result<SqlExecOutcome, sqlx::Error> {
    pg_exec(
        conn,
        format!("DECLARE ac_result NO SCROLL CURSOR FOR {sql}"),
    )
    .await?;
    let fetch = format!("FETCH FORWARD {} FROM ac_result", MAX_SQL_ROWS + 1);
    let rows = format_rows(
        sqlx::raw_sql(sqlx::AssertSqlSafe(fetch)).fetch(&mut *conn),
        format_pg_value,
    )
    .await?;
    pg_exec(conn, "CLOSE ac_result".to_owned()).await?;
    Ok(rows)
}

/// Sent as text: MySQL does not prepare every statement, USE among them.
async fn mysql_exec(
    conn: &mut sqlx::MySqlConnection,
    sql: String,
) -> std::result::Result<(), sqlx::Error> {
    sqlx::raw_sql(sqlx::AssertSqlSafe(sql))
        .execute(conn)
        .await
        .map(|_| ())
}

async fn mysql_fetch(
    conn: &mut sqlx::MySqlConnection,
    sql: String,
) -> std::result::Result<SqlExecOutcome, sqlx::Error> {
    format_rows(
        sqlx::raw_sql(sqlx::AssertSqlSafe(sql)).fetch(conn),
        format_mysql_value,
    )
    .await
}

/// A WITH that inserts, updates or deletes cannot be a cursor's query. DML mode only; read-only questions refuse it earlier.
fn writes_rows(sql: &str) -> bool {
    let found = Parser::parse_sql(&PostgreSqlDialect {}, sql).unwrap_or_default();
    found.iter().any(|statement| {
        let Statement::Query(query) = statement else {
            return false;
        };
        let writes = |body: &SetExpr| matches!(body, SetExpr::Insert(_) | SetExpr::Update(_));
        writes(&query.body)
            || query
                .with
                .as_ref()
                .is_some_and(|with| with.cte_tables.iter().any(|cte| writes(&cte.query.body)))
    })
}

async fn run_one_postgres(
    pool: &'static PgPool,
    setup_sql: String,
    student_sql: String,
    mode: SqlMode,
    statement_limit: Duration,
) -> Result<SqlExecOutcome> {
    let stmts: Vec<(bool, String)> = Parser::parse_sql(&PostgreSqlDialect {}, &student_sql)
        .map_err(|e| Error::Other(format!("sql parse: {e}")))?
        .into_iter()
        .map(|s| (matches!(s, Statement::Query(_)), s.to_string()))
        .collect();
    let (scope, mut query) = tokio::time::timeout(MYSQL_OUR_LIMIT, PgScope::start(pool))
        .await
        .map_err(|_| Error::Other("PostgreSQL scope setup timed out".to_owned()))?
        .map_err(|error| {
            let sqlstate = error
                .as_database_error()
                .and_then(sqlx::error::DatabaseError::code);
            Error::Other(format!(
                "could not provision PostgreSQL execution scope (SQLSTATE {})",
                sqlstate.as_deref().unwrap_or("unavailable")
            ))
        })?;
    let outcome = {
        let mut tx = query
            .begin()
            .await
            .map_err(|e| Error::Other(format!("postgres begin: {e}")))?;
        let outcome = run_pg_body(
            &mut tx,
            scope.schema(),
            setup_sql,
            stmts,
            mode,
            statement_limit,
        )
        .await;
        let _ = tx.rollback().await;
        outcome
    };
    drop(query);
    if !matches!(
        tokio::time::timeout(CLEANUP_LIMIT, scope.finish()).await,
        Ok(Ok(()))
    ) {
        tracing::warn!("PostgreSQL scope deferred to cleanup worker");
    }
    outcome
}

async fn run_pg_body(
    conn: &mut sqlx::PgConnection,
    schema: &str,
    setup_sql: String,
    stmts: Vec<(bool, String)>,
    mode: SqlMode,
    statement_limit: Duration,
) -> Result<SqlExecOutcome> {
    // The tables are ours and may be slow to build on a busy server; the candidate's own limit starts after them.
    pg_exec(conn, "SET LOCAL statement_timeout = '10s'".to_owned())
        .await
        .map_err(|e| Error::Other(format!("postgres setup timeout: {e}")))?;
    pg_exec(conn, format!("SET LOCAL search_path TO \"{schema}\""))
        .await
        .map_err(|e| Error::Other(format!("postgres search_path: {e}")))?;

    if !setup_sql.trim().is_empty()
        && let Err(e) = pg_raw_exec(conn, setup_sql).await
    {
        return Ok(SqlExecOutcome::RuntimeError(format!(
            "test setup error: {e}"
        )));
    }

    pg_exec(
        conn,
        format!(
            "SET LOCAL statement_timeout = '{}ms'",
            statement_limit.as_millis().max(1)
        ),
    )
    .await
    .map_err(|e| Error::Other(format!("postgres timeout setup: {e}")))?;
    pg_exec(conn, "SET LOCAL lock_timeout = '1000ms'".to_owned())
        .await
        .map_err(|e| Error::Other(format!("postgres lock_timeout setup: {e}")))?;

    if mode == SqlMode::ReadOnly {
        pg_exec(conn, "SET LOCAL TRANSACTION READ ONLY".to_owned())
            .await
            .map_err(|e| Error::Other(format!("postgres read only: {e}")))?;
    }

    // A cursor is otherwise planned for its first rows, and a query without ORDER BY could come back in another order.
    pg_exec(conn, "SET LOCAL cursor_tuple_fraction = 1.0".to_owned())
        .await
        .map_err(|e| Error::Other(format!("postgres cursor setup: {e}")))?;

    let mut last_output = String::new();
    let total = stmts.len();
    for (idx, (is_query, sql_str)) in stmts.into_iter().enumerate() {
        let is_last = idx + 1 == total;
        if is_last || is_query {
            let fetched = if is_query && !writes_rows(&sql_str) {
                pg_query(conn, &sql_str).await
            } else {
                pg_fetch(conn, sql_str).await
            };
            match fetched {
                Ok(SqlExecOutcome::Output(output)) => {
                    if is_last || !output.is_empty() {
                        last_output = output;
                    }
                }
                Ok(limit) => return Ok(limit),
                Err(e) => {
                    let msg = e.to_string();
                    if msg.contains("statement timeout")
                        || msg.contains("canceling statement due to statement timeout")
                    {
                        return Ok(SqlExecOutcome::TimeLimitExceeded);
                    }
                    return Ok(SqlExecOutcome::RuntimeError(msg));
                }
            }
        } else if let Err(e) = pg_exec(conn, sql_str).await {
            let msg = e.to_string();
            if msg.contains("statement timeout") {
                return Ok(SqlExecOutcome::TimeLimitExceeded);
            }
            return Ok(SqlExecOutcome::RuntimeError(msg));
        }
    }

    Ok(SqlExecOutcome::Output(last_output))
}

/// "Query execution was interrupted", in MySQL and MariaDB alike.
const MYSQL_INTERRUPTED: u16 = 1317;
/// Our tables may be slow to build on a busy server; the candidate's own limit starts after them.
const MYSQL_OUR_LIMIT: Duration = Duration::from_secs(10);
const SQL_ANSWER_LIMIT: Duration = Duration::from_secs(2);

pub(crate) fn sql_statement_limit(requested_ns: u64) -> Duration {
    if requested_ns == 0 {
        SQL_ANSWER_LIMIT
    } else {
        SQL_ANSWER_LIMIT.min(Duration::from_nanos(requested_ns))
    }
}

/// Reclaims SQL scopes whose provisioning session disconnected.
pub async fn reap_sql_scopes() {
    let mut tick = tokio::time::interval(Duration::from_secs(30));
    tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    loop {
        tick.tick().await;
        let postgres = async {
            if let Ok(pool) = pg_pool() {
                reconcile_scopes("PostgreSQL", reap_postgres(pool)).await;
            }
        };
        let mysql = async {
            if let Ok(pool) = mysql_pool() {
                reconcile_scopes("MySQL", reap_mysql(pool)).await;
            }
        };
        tokio::join!(postgres, mysql);
    }
}

async fn reconcile_scopes(backend: &str, work: impl Future<Output = sqlx::Result<()>>) {
    match tokio::time::timeout(CLEANUP_LIMIT, work).await {
        Ok(Ok(())) => (),
        Ok(Err(error)) => tracing::warn!(backend, %error, "SQL scope reconciliation failed"),
        Err(_) => tracing::warn!(backend, "SQL scope reconciliation timed out"),
    }
}

/// Returns None when the statement exceeded its deadline.
async fn mysql_within<T>(
    limit: Duration,
    work: impl Future<Output = sqlx::Result<T>>,
) -> sqlx::Result<Option<T>> {
    match tokio::time::timeout(limit, work).await {
        Err(_) => Ok(None),
        Ok(Err(e)) if mysql_interrupted(&e) => Ok(None),
        Ok(done) => done.map(Some),
    }
}

fn mysql_interrupted(e: &sqlx::Error) -> bool {
    e.as_database_error()
        .and_then(|e| e.try_downcast_ref::<MySqlDatabaseError>())
        .is_some_and(|e| e.number() == MYSQL_INTERRUPTED)
}

async fn run_one_mysql(
    pool: &'static MySqlPool,
    setup_sql: String,
    student_sql: String,
    mode: SqlMode,
    statement_limit: Duration,
) -> Result<SqlExecOutcome> {
    let stmts: Vec<(bool, String)> = Parser::parse_sql(&MySqlDialect {}, &student_sql)
        .map_err(|e| Error::Other(format!("sql parse: {e}")))?
        .into_iter()
        .map(|s| (matches!(s, Statement::Query(_)), s.to_string()))
        .collect();
    let (scope, mut query) = tokio::time::timeout(MYSQL_OUR_LIMIT, MySqlScope::start(pool))
        .await
        .map_err(|_| Error::Other("MySQL scope setup timed out".to_owned()))?
        .map_err(|_| Error::Other("could not provision MySQL execution scope".to_owned()))?;
    let outcome = run_mysql_body(&mut query, setup_sql, stmts, mode, statement_limit).await;
    drop(query);
    if !matches!(
        tokio::time::timeout(CLEANUP_LIMIT, scope.finish()).await,
        Ok(Ok(()))
    ) {
        tracing::warn!("MySQL scope deferred to cleanup worker");
    }
    outcome
}

async fn run_mysql_body(
    conn: &mut sqlx::MySqlConnection,
    setup_sql: String,
    stmts: Vec<(bool, String)>,
    mode: SqlMode,
    statement_limit: Duration,
) -> Result<SqlExecOutcome> {
    mysql_exec(
        conn,
        "SET SESSION innodb_lock_wait_timeout = 1, lock_wait_timeout = 1".to_owned(),
    )
    .await
    .map_err(|e| Error::Other(format!("mysql lock timeout: {e}")))?;
    if !setup_sql.trim().is_empty() {
        let setup_stmts = Parser::parse_sql(&MySqlDialect {}, &setup_sql)
            .map_err(|e| Error::Other(format!("mysql setup parse: {e}")))?;
        for stmt in setup_stmts {
            let problem =
                match mysql_within(MYSQL_OUR_LIMIT, mysql_exec(conn, stmt.to_string())).await {
                    Ok(Some(_)) => continue,
                    Ok(None) => "it took too long".to_owned(),
                    Err(e) => e.to_string(),
                };
            return Ok(SqlExecOutcome::RuntimeError(format!(
                "test setup error: {problem}"
            )));
        }
    }

    if mode == SqlMode::ReadOnly {
        mysql_exec(conn, "SET SESSION TRANSACTION READ ONLY".to_owned())
            .await
            .map_err(|e| Error::Other(format!("mysql read only: {e}")))?;
    }

    let mut last_output = String::new();
    let total = stmts.len();
    for (idx, (is_query, sql_str)) in stmts.into_iter().enumerate() {
        let is_last = idx + 1 == total;
        let run = async {
            if is_last || is_query {
                mysql_fetch(conn, sql_str).await
            } else {
                mysql_exec(conn, sql_str)
                    .await
                    .map(|()| SqlExecOutcome::Output(String::new()))
            }
        };
        match mysql_within(statement_limit, run).await {
            Ok(Some(SqlExecOutcome::Output(output))) => {
                if is_last || !output.is_empty() {
                    last_output = output;
                }
            }
            Ok(Some(limit)) => return Ok(limit),
            Ok(None) => {
                return Ok(SqlExecOutcome::TimeLimitExceeded);
            }
            Err(e) => return Ok(SqlExecOutcome::RuntimeError(e.to_string())),
        }
    }

    Ok(SqlExecOutcome::Output(last_output))
}

#[allow(clippy::too_many_arguments)]
pub(crate) async fn run_sql_tests(
    bus: std::sync::Arc<dyn Bus>,
    job_id: String,
    lang_id: String,
    source: String,
    mode: SqlMode,
    tests: Vec<TestData>,
    checker: Checker,
    statement_limit: Duration,
    deadline: Instant,
) -> Result<Outcome> {
    let mut results = Vec::with_capacity(tests.len());
    let mut overall = Verdict::Accepted;

    for (idx, test) in tests.into_iter().enumerate() {
        if Instant::now() >= deadline {
            return Err(Error::Other("sql job deadline exceeded".into()));
        }
        let started = Instant::now();
        let query = async {
            match lang_id.as_str() {
                "postgres" => {
                    let pool = pg_pool()?;
                    run_one_postgres(pool, test.input, source.clone(), mode, statement_limit).await
                }
                "mysql" => {
                    let pool = mysql_pool()?;
                    run_one_mysql(pool, test.input, source.clone(), mode, statement_limit).await
                }
                other => Err(Error::Other(format!("unsupported sql dialect: {other}"))),
            }
        };
        let exec = tokio::time::timeout_at(deadline, query)
            .await
            .map_err(|_| Error::Other("sql job deadline exceeded".into()))??;
        let elapsed_ns = i64::try_from(started.elapsed().as_nanos()).unwrap_or(i64::MAX);

        let (verdict, actual_output, error_msg, sandbox_status) = match exec {
            SqlExecOutcome::Output(out) => {
                let passed = judge_output(checker, out.as_bytes(), test.expected_output.as_bytes());
                let v = if passed {
                    Verdict::Accepted
                } else {
                    Verdict::WrongAnswer
                };
                (v, out, String::new(), "Accepted".to_owned())
            }
            SqlExecOutcome::RuntimeError(msg) => (
                Verdict::RuntimeError,
                String::new(),
                msg,
                "Nonzero Exit Status".to_owned(),
            ),
            SqlExecOutcome::OutputLimitExceeded => (
                Verdict::OutputLimit,
                String::new(),
                "SQL result exceeded 10,000 rows or 1 MiB".to_owned(),
                "Output Limit Exceeded".to_owned(),
            ),
            SqlExecOutcome::TimeLimitExceeded => (
                Verdict::TimeLimit,
                String::new(),
                format!("SQL statement exceeded {} ms", statement_limit.as_millis()),
                "Time Limit Exceeded".to_owned(),
            ),
        };

        if overall == Verdict::Accepted && verdict != Verdict::Accepted {
            overall = verdict;
        }
        let test_index = i32::try_from(idx).unwrap_or(i32::MAX);
        let tr = TestResult {
            test_index,
            verdict,
            cpu_time_ns: elapsed_ns,
            memory_bytes: 0,
            run_time_ns: elapsed_ns,
            exit_status: if verdict == Verdict::RuntimeError {
                1
            } else {
                0
            },
            sandbox_status,
            message: truncate(&error_msg, 512).to_string(),
            stdout_preview: truncate(&actual_output, 8192).to_string(),
            stderr_preview: truncate(&error_msg, 2048).to_string(),
        };
        let ev = Event::new(
            &job_id,
            EventType::TestResult,
            Some(json!({
                "test_index": tr.test_index,
                "verdict": tr.verdict,
                "cpu_time_ns": tr.cpu_time_ns,
                "memory_bytes": tr.memory_bytes,
            })),
        );
        let _ = bus.publish(&ev).await;
        results.push(tr);
    }

    Ok(Outcome {
        results,
        verdict: overall,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use testcontainers::core::{IntoContainerPort, WaitFor};
    use testcontainers::runners::AsyncRunner;
    use testcontainers::{GenericImage, ImageExt};
    use testcontainers_modules::postgres::Postgres;

    const SETUP: &str = "CREATE TABLE pay (name text, amount numeric(10,2), on_day date);
        INSERT INTO pay VALUES ('Asha', 10.50, '2026-01-02'), ('Ravi', 20.25, '2026-01-03'), ('Mina', NULL, NULL);";

    async fn run(pool: &'static PgPool, sql: &str, mode: SqlMode) -> String {
        match run_one_postgres(
            pool,
            SETUP.to_owned(),
            sql.to_owned(),
            mode,
            SQL_ANSWER_LIMIT,
        )
        .await
        .unwrap()
        {
            SqlExecOutcome::Output(out) => out,
            other => format!("{other:?}"),
        }
    }

    #[tokio::test]
    async fn every_type_prints_as_postgres_prints_it() {
        let node = Postgres::default()
            .with_tag("19-alpine")
            .start()
            .await
            .unwrap();
        let port = node.get_host_port_ipv4(5432).await.unwrap();
        let url = format!("postgres://postgres:postgres@127.0.0.1:{port}/postgres");
        let pool: &'static PgPool = Box::leak(Box::new(PgPool::connect(&url).await.unwrap()));
        sqlx::raw_sql("CREATE ROLE sandbox_sql_connect NOLOGIN; GRANT CONNECT ON DATABASE postgres TO sandbox_sql_connect")
            .execute(pool).await.unwrap();

        for (sql, cell) in [
            ("SELECT avg(amount) AS v FROM pay", "15.3750000000000000"),
            ("SELECT round(12.345, 2) AS v", "12.35"),
            ("SELECT sum(5000000000::bigint) AS v", "5000000000"),
            ("SELECT DATE '2026-01-02' AS v", "2026-01-02"),
            (
                "SELECT TIMESTAMP '2026-01-02 03:04:05' AS v",
                "2026-01-02 03:04:05",
            ),
            ("SELECT INTERVAL '2 days' AS v", "2 days"),
            ("SELECT ARRAY[1, 2] AS v", "{1,2}"),
            ("SELECT '{\"a\": 1}'::jsonb AS v", "{\"a\": 1}"),
            // Unchanged from before.
            ("SELECT 1 = 1 AS v", "true"),
            ("SELECT 12.5::float8 AS v", "12.5"),
            ("SELECT 7::int2 AS v", "7"),
            ("SELECT 'two words' AS v", "two words"),
            ("SELECT NULL::numeric AS v", "NULL"),
        ] {
            assert_eq!(
                run(pool, sql, SqlMode::ReadOnly).await,
                format!("v\n{cell}\n"),
                "{sql}"
            );
        }

        assert_eq!(
            run(
                pool,
                "SELECT name, amount FROM pay ORDER BY name",
                SqlMode::ReadOnly
            )
            .await,
            "name\tamount\nAsha\t10.50\nMina\tNULL\nRavi\t20.25\n"
        );
        assert_eq!(
            run(pool, "SELECT 1 AS v WHERE false", SqlMode::ReadOnly).await,
            ""
        );
        assert!(
            run(pool, "SELECT nothing FROM pay", SqlMode::ReadOnly)
                .await
                .contains("does not exist")
        );
        assert!(
            run(
                pool,
                "SELECT * FROM generate_series(1, 10001)",
                SqlMode::ReadOnly
            )
            .await
            .contains("OutputLimitExceeded")
        );
        assert!(
            run(
                pool,
                "SELECT count(*) FROM generate_series(1, 2000000000)",
                SqlMode::ReadOnly
            )
            .await
            .contains("TimeLimitExceeded")
        );
        assert_eq!(
            run(pool, "UPDATE pay SET amount = 1.5 WHERE name = 'Mina'; SELECT amount FROM pay WHERE name = 'Mina'", SqlMode::Dml).await,
            "amount\n1.50\n"
        );
        let returned = |amount: &str| {
            format!("UPDATE pay SET amount = {amount} WHERE name = 'Asha' RETURNING amount")
        };
        assert_ne!(
            run(pool, &returned("1.5"), SqlMode::Dml).await,
            run(pool, &returned("2.5"), SqlMode::Dml).await,
            "different values never look the same"
        );
        assert_eq!(
            run(pool, "WITH paid AS (UPDATE pay SET amount = 1 RETURNING name) SELECT count(*) AS v FROM paid", SqlMode::Dml).await,
            "v\n3\n"
        );
        assert_eq!(
            run(pool, "SELECT count(*) AS v FROM pay", SqlMode::ReadOnly).await,
            "v\n3\n",
            "every run starts afresh"
        );
    }

    #[tokio::test]
    async fn a_failed_run_never_spoils_the_next_and_many_run_at_once() {
        let node = Postgres::default()
            .with_tag("19-alpine")
            .start()
            .await
            .unwrap();
        let port = node.get_host_port_ipv4(5432).await.unwrap();
        let url = format!("postgres://postgres:postgres@127.0.0.1:{port}/postgres");
        let pool = |size| -> &'static PgPool {
            Box::leak(Box::new(
                PgPoolOptions::new()
                    .max_connections(size)
                    .connect_lazy(&url)
                    .unwrap(),
            ))
        };

        // One connection, and a step of ours that fails: the run after it must get a clean connection.
        let admin = pool(16);
        let setup = |sql: &'static str| sqlx::raw_sql(sql).execute(admin);
        setup("CREATE ROLE guest LOGIN PASSWORD 'guest'; CREATE ROLE sandbox_sql_connect NOLOGIN; GRANT CONNECT ON DATABASE postgres TO sandbox_sql_connect")
            .await
            .unwrap();
        let guest: &'static PgPool = Box::leak(Box::new(
            PgPoolOptions::new()
                .max_connections(1)
                .connect_lazy(&url.replace("postgres:postgres@", "guest:guest@"))
                .unwrap(),
        ));
        let count = "SELECT count(*) AS v FROM pay";
        let refused = run_one_postgres(
            guest,
            SETUP.to_owned(),
            count.to_owned(),
            SqlMode::ReadOnly,
            SQL_ANSWER_LIMIT,
        );
        assert!(refused.await.is_err());
        setup("ALTER ROLE guest CREATEROLE; GRANT CREATE ON DATABASE postgres TO guest; GRANT sandbox_sql_connect TO guest WITH ADMIN TRUE")
            .await
            .unwrap();
        assert_eq!(run(guest, count, SqlMode::ReadOnly).await, "v\n3\n");

        let (scope_a, mut a) = PgScope::start(guest).await.unwrap();
        let (scope_b, b) = PgScope::start(admin).await.unwrap();
        let own: bool = sqlx::query_scalar("SELECT has_schema_privilege($1, 'CREATE')")
            .bind(scope_a.schema())
            .fetch_one(&mut a)
            .await
            .unwrap();
        let sibling: bool = sqlx::query_scalar("SELECT has_schema_privilege($1, 'USAGE')")
            .bind(scope_b.schema())
            .fetch_one(&mut a)
            .await
            .unwrap();
        assert!(own);
        assert!(!sibling);
        let abandoned = scope_a.schema().to_owned();
        drop(a);
        drop(scope_a);
        tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                reap_postgres(guest).await.unwrap();
                let exists: bool = sqlx::query_scalar(
                    "SELECT EXISTS (SELECT 1 FROM pg_namespace WHERE nspname = $1)",
                )
                .bind(&abandoned)
                .fetch_one(guest)
                .await
                .unwrap();
                if !exists {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        })
        .await
        .expect("abandoned PostgreSQL scope is reclaimed");
        drop(b);
        scope_b.finish().await.unwrap();

        let runs: Vec<_> = (0..60)
            .map(|_| tokio::spawn(run(admin, count, SqlMode::ReadOnly)))
            .collect();
        for done in runs {
            assert_eq!(done.await.unwrap(), "v\n3\n");
        }
    }

    #[tokio::test]
    async fn a_statement_over_its_limit_is_a_timeout() {
        let forever = std::future::pending::<sqlx::Result<()>>();
        let done = mysql_within(Duration::from_millis(10), forever).await;
        assert!(matches!(done, Ok(None)));
    }

    #[tokio::test]
    async fn mysql_prints_every_type_and_never_spoils_the_next_run() {
        let node = GenericImage::new("mysql", "26.10")
            .with_exposed_port(3306.tcp())
            .with_wait_for(WaitFor::message_on_stderr("port: 3306"))
            .with_env_var("MYSQL_ROOT_PASSWORD", "root")
            .start()
            .await
            .unwrap();
        let port = node.get_host_port_ipv4(3306).await.unwrap();
        // The runner's rights as deploy/k8s/exec-mysql.yaml gives them, and no more.
        let root = MySqlPool::connect(&format!("mysql://root:root@127.0.0.1:{port}/mysql"))
            .await
            .unwrap();
        for sql in [
            "CREATE USER runner IDENTIFIED BY 'runner'",
            "GRANT CREATE USER, PROCESS, CONNECTION_ADMIN ON *.* TO runner",
            "GRANT SELECT, INSERT, UPDATE, DELETE, CREATE, ALTER, DROP, INDEX, REFERENCES, CREATE VIEW, SHOW VIEW, CREATE TEMPORARY TABLES ON `sb\\_%`.* TO runner WITH GRANT OPTION",
        ] {
            sqlx::raw_sql(sql).execute(&root).await.unwrap();
        }
        let pool: &'static MySqlPool = Box::leak(Box::new(
            MySqlPoolOptions::new()
                .max_connections(8)
                .connect_lazy(&format!("mysql://runner:runner@127.0.0.1:{port}"))
                .unwrap(),
        ));
        let (scope_a, mut a) = MySqlScope::start(pool).await.unwrap();
        let (scope_b, mut b) = MySqlScope::start(pool).await.unwrap();
        let sibling: String = sqlx::query_scalar("SELECT DATABASE()")
            .fetch_one(&mut b)
            .await
            .unwrap();
        let visible: Vec<String> = sqlx::query_scalar("SHOW DATABASES")
            .fetch_all(&mut a)
            .await
            .unwrap();
        assert!(!visible.contains(&sibling));
        let a_user: String = sqlx::query_scalar("SELECT SUBSTRING_INDEX(CURRENT_USER(), '@', 1)")
            .fetch_one(&mut a)
            .await
            .unwrap();
        drop(a);
        drop(scope_a);
        tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                reap_mysql(pool).await.unwrap();
                let found: i64 =
                    sqlx::query_scalar("SELECT COUNT(*) FROM mysql.user WHERE User = ?")
                        .bind(&a_user)
                        .fetch_one(&root)
                        .await
                        .unwrap();
                if found == 0 {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        })
        .await
        .expect("abandoned MySQL login is removed");
        drop(b);
        scope_b.finish().await.unwrap();
        let active = format!(
            "{}{}",
            crate::sql_scope::LEGACY_MYSQL_PREFIX,
            ae_core::requestid::new_request_id()
        );
        let orphan = format!(
            "{}{}",
            crate::sql_scope::LEGACY_MYSQL_PREFIX,
            ae_core::requestid::new_request_id()
        );
        let mut owner = sqlx::MySqlConnection::connect_with(&pool.connect_options())
            .await
            .unwrap();
        assert!(
            crate::sql_scope::mysql_claim(&mut owner, &active)
                .await
                .unwrap()
        );
        mysql_exec(&mut owner, format!("CREATE DATABASE `{active}`"))
            .await
            .unwrap();
        mysql_exec(&mut owner, format!("CREATE DATABASE `{orphan}`"))
            .await
            .unwrap();
        let exists = |name: String| async move {
            sqlx::query_scalar::<_, i64>(
                "SELECT COUNT(*) FROM information_schema.SCHEMATA WHERE SCHEMA_NAME = ?",
            )
            .bind(name)
            .fetch_one(pool)
            .await
            .unwrap()
                == 1
        };
        reap_mysql(pool).await.unwrap();
        assert!(exists(active.clone()).await);
        assert!(!exists(orphan).await);
        // Drop the socket without COM_QUIT, as happens when the worker is killed.
        drop(owner);
        tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                reap_mysql(pool).await.unwrap();
                if !exists(active.clone()).await {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        })
        .await
        .expect("abandoned MySQL scope is reclaimed after disconnect");
        let run = |sql: &str, mode| {
            let sql = sql.to_owned();
            async move {
                match run_one_mysql(pool, SETUP.to_owned(), sql, mode, SQL_ANSWER_LIMIT)
                    .await
                    .unwrap()
                {
                    SqlExecOutcome::Output(out) => out,
                    other => format!("{other:?}"),
                }
            }
        };
        for (sql, out) in [
            (
                "SELECT name, amount, on_day FROM pay ORDER BY name",
                "name\tamount\ton_day\nAsha\t10.50\t2026-01-02\nMina\tNULL\tNULL\nRavi\t20.25\t2026-01-03\n",
            ),
            ("SELECT count(*) AS v FROM pay", "v\n3\n"),
            (
                "SELECT TIMESTAMP '2026-01-02 03:04:05' AS v",
                "v\n2026-01-02 03:04:05\n",
            ),
            ("SELECT 12.5e0 AS v", "v\n12.5\n"),
            ("SELECT 'தமிழ்' AS v", "v\nதமிழ்\n"),
            ("SELECT 1 AS v FROM pay WHERE false", ""),
        ] {
            assert_eq!(run(sql, SqlMode::ReadOnly).await, out, "{sql}");
        }
        let slow = "SELECT count(*) FROM information_schema.columns a, information_schema.columns b, information_schema.columns c";
        assert!(
            run(slow, SqlMode::ReadOnly)
                .await
                .contains("TimeLimitExceeded")
        );
        let slow_write = format!("UPDATE pay SET amount = ({slow})");
        assert!(
            run(&slow_write, SqlMode::Dml)
                .await
                .contains("TimeLimitExceeded")
        );
        assert!(
            run("DELETE FROM pay", SqlMode::ReadOnly)
                .await
                .contains("READ ONLY")
        );
        assert_eq!(
            run(
                "UPDATE pay SET amount = 1.5 WHERE name = 'Mina'; SELECT amount FROM pay WHERE name = 'Mina'",
                SqlMode::Dml
            )
            .await,
            "amount\n1.50\n"
        );
        assert!(
            run("SELECT `1317 (70100)` FROM pay", SqlMode::ReadOnly)
                .await
                .contains("Unknown column"),
            "a timeout is known by its number, not by words in the message"
        );
        assert!(
            run("SELECT count(*) FROM mysql.user", SqlMode::ReadOnly)
                .await
                .contains("denied"),
            "the server's own tables are closed"
        );
        let runs: Vec<_> = (0..40)
            .map(|_| tokio::spawn(run("SELECT count(*) AS v FROM pay", SqlMode::ReadOnly)))
            .collect();
        for done in runs {
            assert_eq!(done.await.unwrap(), "v\n3\n");
        }
        let left: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM information_schema.schemata WHERE schema_name LIKE 'sb\\_%'",
        )
        .fetch_one(&root)
        .await
        .unwrap();
        assert_eq!(left, 0, "every run drops its database");
        let busy: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM performance_schema.threads WHERE processlist_user = 'runner' AND processlist_command = 'Query'",
        )
        .fetch_one(&root)
        .await
        .unwrap();
        assert_eq!(busy, 0, "no stopped statement keeps running");
    }
}
