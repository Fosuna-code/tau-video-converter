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
    #[error("redis {operation} timed out")]
    Timeout { operation: &'static str },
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
    #[error("S3 upload failed for s3://{bucket}/{key}: {message}")]
    UploadFailed {
        bucket: String,
        key: String,
        message: String,
    },
    #[error("S3 verification failed for s3://{bucket}/{key}: {message}")]
    VerificationFailed {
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

#[derive(Debug, Error)]
pub enum EncoderError {
    #[error("ffmpeg execution failed for {codec}: {message}")]
    ExecutionFailed { codec: String, message: String },
    #[error("ffmpeg exited with non-zero status for {codec}: {status}; stderr={stderr}")]
    NonZeroExit {
        codec: String,
        status: String,
        stderr: String,
    },
    #[error("I/O error during encoding for {codec}: {message}")]
    IoError { codec: String, message: String },
}

#[derive(Debug, Error)]
pub enum HlsError {
    #[error("failed to create package directory at {path}: {message}")]
    PackageDirFailed { path: String, message: String },
    #[error("playlist validation failed for {variant}: {message}")]
    PlaylistValidation { variant: String, message: String },
    #[error("master playlist generation failed: {message}")]
    MasterPlaylist { message: String },
    #[error("playlist contains absolute or S3 URL: {url}")]
    AbsoluteUrl { url: String },
    #[error("playlist references missing file: {path}")]
    MissingReference { path: String },
    #[error("playlist has zero segments for variant {variant}")]
    ZeroSegments { variant: String },
}
