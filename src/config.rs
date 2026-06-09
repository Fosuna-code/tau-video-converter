use crate::errors::ConfigError;
use std::env;
use std::path::PathBuf;

pub const DEFAULT_JOB_LOCK_SECONDS: u64 = 7200;
pub const DEFAULT_REDIS_STREAM: &str = "video:jobs";
pub const DEFAULT_REDIS_GROUP: &str = "video-pipeline";
pub const DEFAULT_REDIS_CONSUMER: &str = "video-ec2-1";
pub const DEFAULT_FFPROBE_PATH: &str = "ffprobe";
pub const DEFAULT_FFMPEG_PATH: &str = "ffmpeg";
pub const DEFAULT_MAX_FFMPEG_ERROR_BYTES: u64 = 16_384;
pub const DEFAULT_H264_CRF: u32 = 23;
pub const DEFAULT_H264_PRESET: &str = "veryfast";
pub const DEFAULT_AV1_ENCODER: &str = "libsvtav1";
pub const DEFAULT_AV1_CRF: u32 = 35;
pub const DEFAULT_AV1_PRESET: u32 = 8;
pub const DEFAULT_HLS_SEGMENT_SECONDS: u32 = 6;
pub const DEFAULT_HLS_SEGMENT_TYPE: &str = "fmp4";
pub const DEFAULT_AUDIO_BITRATE: &str = "128k";
pub const DEFAULT_RETRY_BASE_SECONDS: u64 = 60;
pub const DEFAULT_RETRY_MAX_SECONDS: u64 = 3600;

#[derive(Debug, Clone)]
pub struct WorkerConfig {
    pub database_url: String,
    pub redis_url: String,
    pub redis_stream: String,
    pub redis_group: String,
    pub redis_consumer: String,
    pub worker_id: String,
    pub allowed_raw_prefix: String,
    pub output_prefix_base: String,
    pub work_dir: PathBuf,
    pub region: String,
    pub allowed_raw_bucket: String,
    pub output_bucket: String,
    pub job_lock_seconds: u64,
    pub ffprobe_path: String,
    pub max_ffmpeg_error_bytes: u64,
    pub ffmpeg_path: String,
    pub h264_crf: u32,
    pub h264_preset: String,
    pub av1_encoder: String,
    pub av1_crf: u32,
    pub av1_preset: u32,
    pub hls_segment_seconds: u32,
    pub hls_segment_type: String,
    pub audio_bitrate: String,
    pub retry_base_seconds: u64,
    pub retry_max_seconds: u64,
}

impl WorkerConfig {
    pub fn from_env() -> Result<Self, ConfigError> {
        let worker_id = required_env("WORKER_ID")?;
        let redis_consumer = optional_env("REDIS_CONSUMER", &worker_id)?;

        Ok(Self {
            database_url: database_url_from_env()?,
            redis_url: required_env("REDIS_URL")?,
            redis_stream: optional_env("REDIS_STREAM", DEFAULT_REDIS_STREAM)?,
            redis_group: optional_env("REDIS_GROUP", DEFAULT_REDIS_GROUP)?,
            redis_consumer,
            worker_id,
            allowed_raw_prefix: required_env("ALLOWED_RAW_PREFIX")?,
            output_prefix_base: required_env("OUTPUT_PREFIX_BASE")?,
            work_dir: env_path("WORK_DIR")?,
            region: resolve_region()?,
            allowed_raw_bucket: resolve_bucket("ALLOWED_RAW_BUCKET")?,
            output_bucket: resolve_bucket("OUTPUT_BUCKET")?,
            job_lock_seconds: optional_positive_u64("JOB_LOCK_SECONDS", DEFAULT_JOB_LOCK_SECONDS)?,
            ffprobe_path: optional_env("FFPROBE_PATH", DEFAULT_FFPROBE_PATH)?,
            max_ffmpeg_error_bytes: optional_positive_u64(
                "MAX_FFMPEG_ERROR_BYTES",
                DEFAULT_MAX_FFMPEG_ERROR_BYTES,
            )?,
            ffmpeg_path: optional_env("FFMPEG_PATH", DEFAULT_FFMPEG_PATH)?,
            h264_crf: optional_positive_u32("H264_CRF", DEFAULT_H264_CRF)?,
            h264_preset: optional_env("H264_PRESET", DEFAULT_H264_PRESET)?,
            av1_encoder: optional_env("AV1_ENCODER", DEFAULT_AV1_ENCODER)?,
            av1_crf: optional_positive_u32("AV1_CRF", DEFAULT_AV1_CRF)?,
            av1_preset: optional_positive_u32("AV1_PRESET", DEFAULT_AV1_PRESET)?,
            hls_segment_seconds: optional_positive_u32(
                "HLS_SEGMENT_SECONDS",
                DEFAULT_HLS_SEGMENT_SECONDS,
            )?,
            hls_segment_type: optional_env("HLS_SEGMENT_TYPE", DEFAULT_HLS_SEGMENT_TYPE)?,
            audio_bitrate: optional_env("AUDIO_BITRATE", DEFAULT_AUDIO_BITRATE)?,
            retry_base_seconds: optional_positive_u64(
                "RETRY_BASE_SECONDS",
                DEFAULT_RETRY_BASE_SECONDS,
            )?,
            retry_max_seconds: optional_positive_u64(
                "RETRY_MAX_SECONDS",
                DEFAULT_RETRY_MAX_SECONDS,
            )?,
        })
    }
}

pub fn optional_env(name: &str, default: &str) -> Result<String, ConfigError> {
    match env::var(name) {
        Ok(value) => {
            let trimmed = value.trim().to_string();
            if trimmed.is_empty() {
                Err(ConfigError::Empty {
                    name: name.to_string(),
                })
            } else {
                Ok(trimmed)
            }
        }
        Err(env::VarError::NotPresent) => Ok(default.to_string()),
        Err(env::VarError::NotUnicode(_)) => Err(ConfigError::NotUnicode {
            name: name.to_string(),
        }),
    }
}

pub fn database_url_from_env() -> Result<String, ConfigError> {
    required_env("DATABASE_URL")
}

pub fn env_path(name: &str) -> Result<PathBuf, ConfigError> {
    required_env(name).map(PathBuf::from)
}

pub fn resolve_region() -> Result<String, ConfigError> {
    required_env("AWS_REGION").or_else(|_| required_env("AWS_S3_REGION_NAME"))
}

pub fn resolve_bucket(primary_name: &str) -> Result<String, ConfigError> {
    required_env(primary_name).or_else(|_| required_env("AWS_STORAGE_BUCKET_NAME"))
}

pub fn optional_positive_u64(name: &str, default: u64) -> Result<u64, ConfigError> {
    match env::var(name) {
        Ok(value) => parse_positive_u64(name, value),
        Err(env::VarError::NotPresent) => Ok(default),
        Err(env::VarError::NotUnicode(_)) => Err(ConfigError::NotUnicode {
            name: name.to_string(),
        }),
    }
}

pub fn optional_positive_u32(name: &str, default: u32) -> Result<u32, ConfigError> {
    match env::var(name) {
        Ok(value) => parse_positive_u32(name, value),
        Err(env::VarError::NotPresent) => Ok(default),
        Err(env::VarError::NotUnicode(_)) => Err(ConfigError::NotUnicode {
            name: name.to_string(),
        }),
    }
}

pub fn required_env(name: &str) -> Result<String, ConfigError> {
    match env::var(name) {
        Ok(value) => {
            let trimmed = value.trim().to_string();
            if trimmed.is_empty() {
                Err(ConfigError::Empty {
                    name: name.to_string(),
                })
            } else {
                Ok(trimmed)
            }
        }
        Err(env::VarError::NotPresent) => Err(ConfigError::Missing {
            name: name.to_string(),
        }),
        Err(env::VarError::NotUnicode(_)) => Err(ConfigError::NotUnicode {
            name: name.to_string(),
        }),
    }
}

fn parse_positive_u64(name: &str, value: String) -> Result<u64, ConfigError> {
    let parsed = value
        .parse::<u64>()
        .ok()
        .filter(|parsed| *parsed > 0)
        .ok_or_else(|| ConfigError::InvalidPositiveInteger {
            name: name.to_string(),
            value,
        })?;

    Ok(parsed)
}

fn parse_positive_u32(name: &str, value: String) -> Result<u32, ConfigError> {
    let parsed = value
        .parse::<u32>()
        .ok()
        .filter(|parsed| *parsed > 0)
        .ok_or_else(|| ConfigError::InvalidPositiveInteger {
            name: name.to_string(),
            value,
        })?;

    Ok(parsed)
}
