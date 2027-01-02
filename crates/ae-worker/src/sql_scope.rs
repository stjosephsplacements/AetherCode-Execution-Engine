//! Database-owned SQL test scopes. Provisioning uses a separate session from submitted SQL.

use sqlx::pool::PoolConnection;
use sqlx::{AssertSqlSafe, Connection, MySqlConnection, MySqlPool, PgConnection, PgPool};
use std::time::Duration;

const ISO_PREFIX: &str = "sb_iso_";
pub(crate) const LEGACY_MYSQL_PREFIX: &str = "sb_run_";
const PG_LOCK_SEED: i64 = 1_571_332_027;

struct ScopeName(String);

impl ScopeName {
    fn new() -> Self {
        Self(format!(
            "{ISO_PREFIX}{}",
            ae_core::requestid::new_request_id()
        ))
    }

    fn parse(raw: String, prefix: &str) -> Option<Self> {
        let suffix = raw.strip_prefix(prefix)?;
        let valid = suffix.len() == 36
            && suffix.bytes().enumerate().all(|(index, byte)| match index {
                8 | 13 | 18 | 23 => byte == b'-',
                14 => byte == b'7',
                _ => byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte),
            });
        valid.then_some(Self(raw))
    }

    fn mysql_user(&self) -> Option<String> {
        self.0
            .strip_prefix(ISO_PREFIX)
            .map(|id| id.replace('-', ""))
    }
}

pub(crate) struct PgScope {
    owner: PoolConnection<sqlx::Postgres>,
    name: ScopeName,
}

impl PgScope {
    pub(crate) async fn start(pool: &PgPool) -> sqlx::Result<(Self, PgConnection)> {
        let mut owner = pool.acquire().await?;
        // Never return a session lock to the pool if the caller is cancelled.
        owner.close_on_drop();
        let name = ScopeName::new();
        pg_claim(&mut owner, &name).await?;
        let password = ae_queue::new_stream_token();
        let role = &name.0;
        let mut tx = owner.begin().await?;
        // Identifiers are generated locally, and the password is URL-safe base64.
        sqlx::raw_sql(AssertSqlSafe(format!(
            "CREATE ROLE \"{role}\" LOGIN PASSWORD '{password}' CONNECTION LIMIT 1 IN ROLE sandbox_sql_connect;
             GRANT \"{role}\" TO CURRENT_USER WITH INHERIT TRUE, SET TRUE;
             CREATE SCHEMA \"{role}\";
             GRANT USAGE, CREATE ON SCHEMA \"{role}\" TO \"{role}\";"
        ))).execute(&mut *tx).await?;
        tx.commit().await?;
        let options = pool
            .connect_options()
            .as_ref()
            .clone()
            .username(role)
            .password(&password);
        let query = PgConnection::connect_with(&options).await?;
        Ok((Self { owner, name }, query))
    }

    pub(crate) fn schema(&self) -> &str {
        &self.name.0
    }

    pub(crate) async fn finish(mut self) -> sqlx::Result<()> {
        pg_drop(&mut self.owner, &self.name).await
    }
}

async fn pg_claim(conn: &mut PgConnection, name: &ScopeName) -> sqlx::Result<()> {
    sqlx::query("SELECT pg_advisory_lock(hashtextextended($1, $2))")
        .bind(&name.0)
        .bind(PG_LOCK_SEED)
        .execute(conn)
        .await?;
    Ok(())
}

async fn pg_drop(conn: &mut PgConnection, name: &ScopeName) -> sqlx::Result<()> {
    let name = &name.0;
    let mut tx = conn.begin().await?;
    // ScopeName accepts only the generated or validated scope identifiers.
    sqlx::raw_sql(AssertSqlSafe(format!(
        "SET LOCAL lock_timeout = '1000ms';
         DROP SCHEMA IF EXISTS \"{name}\" CASCADE;
         DROP OWNED BY \"{name}\";
         DROP ROLE \"{name}\";"
    )))
    .execute(&mut *tx)
    .await?;
    tx.commit().await
}

pub(crate) async fn reap_postgres(pool: &PgPool) -> sqlx::Result<()> {
    let mut conn = PgConnection::connect_with(&pool.connect_options()).await?;
    let names: Vec<String> = sqlx::query_scalar(
        "SELECT nspname FROM pg_namespace WHERE starts_with(nspname, $1) ORDER BY nspname LIMIT 256",
    ).bind(ISO_PREFIX).fetch_all(&mut conn).await?;
    for name in names
        .into_iter()
        .filter_map(|name| ScopeName::parse(name, ISO_PREFIX))
    {
        let locked: bool =
            sqlx::query_scalar("SELECT pg_try_advisory_lock(hashtextextended($1, $2))")
                .bind(&name.0)
                .bind(PG_LOCK_SEED)
                .fetch_one(&mut conn)
                .await?;
        if locked {
            // A normal completion may have removed the schema since the listing.
            let exists: bool =
                sqlx::query_scalar("SELECT EXISTS (SELECT 1 FROM pg_namespace WHERE nspname = $1)")
                    .bind(&name.0)
                    .fetch_one(&mut conn)
                    .await?;
            if exists && let Err(error) = pg_drop(&mut conn, &name).await {
                tracing::warn!(scope = %name.0, %error, "could not reclaim PostgreSQL scope");
            }
            sqlx::query("SELECT pg_advisory_unlock(hashtextextended($1, $2))")
                .bind(&name.0)
                .bind(PG_LOCK_SEED)
                .execute(&mut conn)
                .await?;
        }
    }
    conn.close().await
}

pub(crate) struct MySqlScope {
    owner: PoolConnection<sqlx::MySql>,
    name: ScopeName,
}

impl MySqlScope {
    pub(crate) async fn start(pool: &MySqlPool) -> sqlx::Result<(Self, MySqlConnection)> {
        let mut owner = pool.acquire().await?;
        owner.close_on_drop();
        let name = ScopeName::new();
        if !mysql_claim(&mut owner, &name.0).await? {
            return Err(sqlx::Error::Protocol(
                "could not reserve a new SQL scope".to_owned(),
            ));
        }
        let db = &name.0;
        let user = name
            .mysql_user()
            .expect("new scopes use the isolated namespace");
        let password = ae_queue::new_stream_token();
        let grant_db = db.replace('_', "\\_");
        for sql in [
            format!("CREATE DATABASE `{db}`"),
            format!(
                "CREATE USER '{user}'@'%' IDENTIFIED BY '{password}' WITH MAX_USER_CONNECTIONS 1"
            ),
            format!(
                "GRANT SELECT, INSERT, UPDATE, DELETE, CREATE, ALTER, DROP, INDEX, REFERENCES, CREATE VIEW, SHOW VIEW, CREATE TEMPORARY TABLES ON `{grant_db}`.* TO '{user}'@'%'"
            ),
        ] {
            // Names and credentials are locally generated, with SQL Grant wildcards escaped.
            sqlx::raw_sql(AssertSqlSafe(sql))
                .execute(&mut *owner)
                .await?;
        }
        let options = pool
            .connect_options()
            .as_ref()
            .clone()
            .username(&user)
            .password(&password)
            .database(db);
        let query = MySqlConnection::connect_with(&options).await?;
        Ok((Self { owner, name }, query))
    }

    pub(crate) async fn finish(mut self) -> sqlx::Result<()> {
        mysql_drop(&mut self.owner, &self.name).await
    }
}

pub(crate) async fn mysql_claim(conn: &mut MySqlConnection, name: &str) -> sqlx::Result<bool> {
    let granted: Option<i32> = sqlx::query_scalar("SELECT GET_LOCK(?, 0)")
        .bind(name)
        .fetch_one(conn)
        .await?;
    Ok(granted == Some(1))
}

async fn mysql_drop(conn: &mut MySqlConnection, name: &ScopeName) -> sqlx::Result<()> {
    if let Some(user) = name.mysql_user() {
        let sessions: Vec<u64> =
            sqlx::query_scalar("SELECT ID FROM information_schema.PROCESSLIST WHERE USER = ?")
                .bind(&user)
                .fetch_all(&mut *conn)
                .await?;
        for id in sessions {
            // The connection may have exited since the lookup.
            let _ = sqlx::raw_sql(AssertSqlSafe(format!("KILL CONNECTION {id}")))
                .execute(&mut *conn)
                .await;
        }
        sqlx::raw_sql(AssertSqlSafe(format!("DROP USER IF EXISTS '{user}'@'%'")))
            .execute(&mut *conn)
            .await?;
    }
    sqlx::raw_sql(AssertSqlSafe(format!(
        "DROP DATABASE IF EXISTS `{}`",
        name.0
    )))
    .execute(&mut *conn)
    .await?;
    sqlx::query("SELECT RELEASE_LOCK(?)")
        .bind(&name.0)
        .execute(conn)
        .await?;
    Ok(())
}

pub(crate) async fn reap_mysql(pool: &MySqlPool) -> sqlx::Result<()> {
    let mut conn = MySqlConnection::connect_with(&pool.connect_options()).await?;
    let names: Vec<String> = sqlx::query_scalar(
        "SELECT SCHEMA_NAME FROM information_schema.SCHEMATA
         WHERE (SCHEMA_NAME LIKE 'sb!_iso!_%' ESCAPE '!' OR SCHEMA_NAME LIKE 'sb!_run!_%' ESCAPE '!')
           AND IS_FREE_LOCK(SCHEMA_NAME) = 1 ORDER BY SCHEMA_NAME LIMIT 256",
    ).fetch_all(&mut conn).await?;
    for raw in names {
        let prefix = if raw.starts_with(ISO_PREFIX) {
            ISO_PREFIX
        } else {
            LEGACY_MYSQL_PREFIX
        };
        if let Some(name) = ScopeName::parse(raw, prefix)
            && mysql_claim(&mut conn, &name.0).await?
        {
            mysql_drop(&mut conn, &name).await?;
        }
    }
    conn.close().await
}

pub(crate) const CLEANUP_LIMIT: Duration = Duration::from_secs(8);
