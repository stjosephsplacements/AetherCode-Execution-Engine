//! AST-level SQL safety guard for student queries (`postgres`, `mysql`, `sqlite`).

use sqlparser::ast::{Expr, Function, SetExpr, Statement, Visit, Visitor};
use sqlparser::dialect::{Dialect, MySqlDialect, PostgreSqlDialect, SQLiteDialect};
use sqlparser::parser::Parser;
use std::ops::ControlFlow;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SqlMode {
    /// Only SELECT / WITH / VALUES / UNION queries are allowed.
    ReadOnly,
    /// SELECT plus DML (INSERT, UPDATE, DELETE, MERGE) are allowed; DDL/DCL/admin blocked.
    Dml,
}

impl SqlMode {
    pub fn from_compiler_flags(flags: &[String]) -> Self {
        for flag in flags {
            if flag.eq_ignore_ascii_case("--sql-mode=dml") {
                return Self::Dml;
            }
        }
        Self::ReadOnly
    }
}

const BLOCKED_FUNCTIONS: &[&str] = &[
    "pg_read_file",
    "pg_read_binary_file",
    "pg_ls_dir",
    "pg_stat_file",
    "pg_execute_server_program",
    "pg_terminate_backend",
    "pg_cancel_backend",
    "pg_sleep",
    "dblink",
    "dblink_exec",
    "dblink_connect",
    "lo_import",
    "lo_export",
    "lo_get",
    "lo_put",
    "load_file",
    "load_extension",
    "sleep",
    "benchmark",
    "get_lock",
    "release_lock",
    "release_all_locks",
    "sys_exec",
    "sys_eval",
];

struct GuardVisitor {
    mode: SqlMode,
    violation: Option<String>,
}

impl Visitor for GuardVisitor {
    type Break = ();

    fn pre_visit_expr(&mut self, expr: &Expr) -> ControlFlow<Self::Break> {
        if let Expr::Function(Function { name, .. }) = expr {
            let fn_name = name
                .0
                .last()
                .map(|part| {
                    // "pg_sleep" and `sleep` call the same function as the bare name.
                    let name = part.to_string().to_ascii_lowercase();
                    name.trim_matches(['"', '`']).to_owned()
                })
                .unwrap_or_default();
            if BLOCKED_FUNCTIONS.contains(&fn_name.as_str()) {
                self.violation = Some(format!("disallowed SQL function: {fn_name}"));
                return ControlFlow::Break(());
            }
        }
        ControlFlow::Continue(())
    }

    fn pre_visit_query(&mut self, query: &sqlparser::ast::Query) -> ControlFlow<Self::Break> {
        self.violation = match query.body.as_ref() {
            SetExpr::Select(select) => select
                .into
                .as_ref()
                .map(|into| format!("SELECT {into} is not allowed")),
            // WITH gone AS (DELETE ... RETURNING *) SELECT ... is a query that writes.
            SetExpr::Insert(_) | SetExpr::Update(_) | SetExpr::Delete(_) | SetExpr::Merge(_)
                if self.mode == SqlMode::ReadOnly =>
            {
                Some("a read-only query may not change data".to_owned())
            }
            _ => None,
        };
        if self.violation.is_some() {
            return ControlFlow::Break(());
        }
        ControlFlow::Continue(())
    }
}

fn dialect_for(lang_id: &str) -> Box<dyn Dialect> {
    match lang_id {
        "postgres" => Box::new(PostgreSqlDialect {}),
        "mysql" => Box::new(MySqlDialect {}),
        _ => Box::new(SQLiteDialect {}),
    }
}

/// Parses `source` for `lang_id` and verifies every statement and expression
/// complies with `mode`.
pub fn validate_sql(lang_id: &str, source: &str, mode: SqlMode) -> Result<(), String> {
    let trimmed = source.trim();
    if trimmed.is_empty() {
        return Err("SQL query is empty".into());
    }
    let dialect = dialect_for(lang_id);
    let statements = Parser::parse_sql(dialect.as_ref(), trimmed)
        .map_err(|e| format!("SQL syntax error: {e}"))?;
    if statements.is_empty() {
        return Err("SQL query contains no statements".into());
    }

    for stmt in &statements {
        let allowed = match mode {
            SqlMode::ReadOnly => matches!(stmt, Statement::Query(_)),
            SqlMode::Dml => matches!(
                stmt,
                Statement::Query(_)
                    | Statement::Insert(_)
                    | Statement::Update { .. }
                    | Statement::Delete(_)
                    | Statement::Merge { .. }
            ),
        };
        if !allowed {
            return Err(format!(
                "statement type is not permitted in {} mode",
                match mode {
                    SqlMode::ReadOnly => "read-only",
                    SqlMode::Dml => "DML",
                }
            ));
        }

        let mut visitor = GuardVisitor {
            mode,
            violation: None,
        };
        let _ = stmt.visit(&mut visitor);
        if let Some(reason) = visitor.violation {
            return Err(reason);
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn allows_select_and_cte() {
        assert!(
            validate_sql(
                "postgres",
                "SELECT id, name FROM users ORDER BY id;",
                SqlMode::ReadOnly
            )
            .is_ok()
        );
        assert!(
            validate_sql(
                "mysql",
                "WITH top_u AS (SELECT id FROM users LIMIT 5) SELECT * FROM top_u;",
                SqlMode::ReadOnly
            )
            .is_ok()
        );
    }

    #[test]
    fn blocks_ddl_and_dml_in_readonly() {
        assert!(validate_sql("postgres", "DROP TABLE users;", SqlMode::ReadOnly).is_err());
        assert!(validate_sql("mysql", "DELETE FROM users;", SqlMode::ReadOnly).is_err());
        assert!(validate_sql("sqlite", "PRAGMA table_info(users);", SqlMode::ReadOnly).is_err());
    }

    #[test]
    fn allows_dml_in_dml_mode_but_blocks_ddl() {
        assert!(
            validate_sql(
                "postgres",
                "INSERT INTO users (id) VALUES (1);",
                SqlMode::Dml
            )
            .is_ok()
        );
        assert!(validate_sql("postgres", "DROP TABLE users;", SqlMode::Dml).is_err());
    }

    #[test]
    fn blocks_dangerous_functions() {
        assert!(
            validate_sql(
                "postgres",
                "SELECT pg_read_file('/etc/passwd');",
                SqlMode::ReadOnly
            )
            .is_err()
        );
        assert!(
            validate_sql(
                "mysql",
                "SELECT LOAD_FILE('/etc/passwd');",
                SqlMode::ReadOnly
            )
            .is_err()
        );
        assert!(validate_sql("mysql", "SELECT SLEEP(10);", SqlMode::ReadOnly).is_err());
    }

    #[test]
    fn blocks_writes_hidden_in_queries() {
        for (lang, sql) in [
            ("postgres", "SELECT * INTO copy FROM users;"),
            ("mysql", "SELECT * FROM users INTO OUTFILE '/tmp/x';"),
            ("mysql", "SELECT * INTO OUTFILE '/tmp/x' FROM users;"),
            ("postgres", "SELECT \"pg_sleep\"(10);"),
            ("mysql", "SELECT `sleep`(10);"),
            (
                "postgres",
                "WITH gone AS (DELETE FROM users RETURNING *) SELECT * FROM gone;",
            ),
            (
                "postgres",
                "WITH made AS (INSERT INTO users (id) VALUES (1) RETURNING *) SELECT * FROM made;",
            ),
        ] {
            assert!(validate_sql(lang, sql, SqlMode::ReadOnly).is_err(), "{sql}");
        }
    }
}
