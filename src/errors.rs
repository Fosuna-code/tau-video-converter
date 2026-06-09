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

#[derive(Debug, Error)]
pub enum S3Error {
    #[error("invalid S3 URI: {uri}")]
    InvalidUri { uri: String },
    #[error("S3 route not allowed: bucket={bucket}, key={key}")]
    RouteNotAllowed { bucket: String, key: String },
    #[error("S3 route mismatch: redis={redis_bucket}/{redis_key}, db={db_bucket}/{db_key}")]
    RouteMismatch {
        redis_bucket: String,
        redis_key: String,
        db_bucket: String,
        db_key: String,
    },
    #[error("S3 download failed for s3://{bucket}/{key}: {message}")]
    DownloadFailed {
        bucket: String,
        key: String,
        message: String,
    },
}

#[derive(Debug, Error)]
pub enum FfprobeError {
    #[error("ffprobe execution failed: {message}")]
    ExecutionFailed { message: String },
    #[error("ffprobe validation failed: {message}")]
    ValidationFailed { message: String },
}
