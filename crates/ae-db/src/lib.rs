//! `PostgreSQL` access for the engine: pools, the Go-compatible migration runner and queries.

mod migrate;
mod pool;
mod queries;
mod retention;
mod scheduling;

pub use migrate::MIGRATIONS;
pub use pool::{Db, connect};
pub use queries::{TerminalDelivery, truncate};
pub use scheduling::{Dispatch, ScheduledIntake};

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error("db: {0}")]
    Sqlx(#[from] sqlx::Error),
    #[error("db: invalid id {0:?}")]
    InvalidId(String),
    #[error("db: migration {name}: {source}")]
    Migration { name: String, source: sqlx::Error },
    #[error("db: unexpected value {0:?}")]
    Value(String),
    #[error("execution queue capacity reached")]
    QueueCapacity,
}

pub type Result<T> = std::result::Result<T, Error>;
