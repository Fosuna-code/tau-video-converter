use thiserror::Error;

#[derive(Debug, Error)]
pub enum ConfigError {
    #[error("{name} is missing")]
    Missing { name: String },
    #[error("{name} is empty")]
    Empty { name: String },
    #[error("{name} contains non-unicode data")]
    NotUnicode { name: String },
    #[error("{name} must be a positive integer, got {value:?}")]
    InvalidPositiveInteger { name: String, value: String },
}

#[derive(Debug, Error)]
pub enum RepositoryError {
    #[error("database error: {0}")]
    Database(#[from] sqlx::Error),
    #[error("database migration error: {0}")]
    Migration(#[from] sqlx::migrate::MigrateError),
    #[error("JOB_LOCK_SECONDS is too large for PostgreSQL interval seconds: {seconds}")]
    InvalidLockSeconds { seconds: u64 },
    #[error("HLS object count must be non-negative, got {count}")]
    InvalidObjectCount { count: i32 },
}

#[derive(Debug, Error)]
pub enum RedisQueueError {
    #[error("redis error: {0}")]
    Redis(#[from] redis::RedisError),
}
