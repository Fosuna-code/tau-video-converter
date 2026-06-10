use std::env;
use std::fs::{self, OpenOptions};
use std::io::{self, Write};
use std::net::{TcpStream, ToSocketAddrs};
use std::process::{Command, Output};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};
use tau_video_converter::config;
use tau_video_converter::encoder::{self, EncoderConfig};
use tau_video_converter::errors::RedisQueueError;
use tau_video_converter::ffprobe;
use tau_video_converter::hls;
use tau_video_converter::redis_queue::{
    is_reconnectable_timeout, parse_job_payload, RedisPayloadError, RedisQueue, RedisStreamMessage,
};
use tau_video_converter::repo::{
    ClaimJobResult, ClaimNotReady, ClaimNotReadyReason, HlsCompletionMetadata, JobErrorMetadata,
    VideoJobRepository,
};
use tau_video_converter::retry::{self, RetryDecision};
use tau_video_converter::s3_store::{self, S3Route};
use tau_video_converter::telemetry;
use tracing::{error, info, warn};

const VERSION: &str = env!("CARGO_PKG_VERSION");
const RECOVERY_INTERVAL: Duration = Duration::from_secs(60);

#[tokio::main]
async fn main() {
    let args: Vec<String> = env::args().collect();

    match args.get(1).map(String::as_str) {
        Some("--check") => {
            if let Err(error) = run_check().await {
                eprintln!("[FAIL] {error}");
                std::process::exit(1);
            }
        }
        Some("--version") | Some("-V") => {
            println!("video-worker {VERSION}");
        }
        Some("--help") | Some("-h") => {
            print_help();
        }
        Some(other) => {
            eprintln!("unknown argument: {other}");
            print_help();
            std::process::exit(2);
        }
        None => run_worker().await,
    }
}

fn print_help() {
    println!("video-worker {VERSION}");
    println!();
    println!("Usage:");
    println!("  video-worker --check     Validate Milestone 0 EC2 readiness");
    println!("  video-worker --version   Print version");
    println!("  video-worker             Consume Redis Stream jobs and claim work in PostgreSQL");
}

async fn run_worker() -> ! {
    telemetry::init_json_tracing();
    if let Err(error) = run_worker_loop().await {
        error!(error = %error, stage = "worker", status = "fatal", "worker loop exited");
        std::process::exit(1);
    }

    std::process::exit(0);
}

async fn run_worker_loop() -> Result<(), String> {
    let worker_config = config::WorkerConfig::from_env().map_err(|error| error.to_string())?;
    let repository = VideoJobRepository::connect_and_migrate(&worker_config.database_url)
        .await
        .map_err(|error| error.to_string())?;
    let mut redis_queue = RedisQueue::connect(
        &worker_config.redis_url,
        worker_config.redis_stream.clone(),
        worker_config.redis_group.clone(),
        worker_config.redis_consumer.clone(),
    )
    .await
    .map_err(|error| error.to_string())?;

    let aws_sdk_config = aws_config::defaults(aws_config::BehaviorVersion::latest())
        .region(aws_config::Region::new(worker_config.region.clone()))
        .load()
        .await;
    let s3_client = aws_sdk_s3::Client::new(&aws_sdk_config);

    redis_queue
        .ensure_group()
        .await
        .map_err(|error| error.to_string())?;

    run_recovery_scan(&repository, &mut redis_queue, &worker_config).await?;

    recover_and_process_pending_messages(&repository, &mut redis_queue, &worker_config, &s3_client)
        .await
        .map_err(|error| error.to_string())?;

    let mut last_recovery = std::time::Instant::now();

    info!(stage = "worker", status = "started", "worker loop running");

    loop {
        let messages = match redis_queue.read_new().await {
            Ok(messages) => messages,
            Err(error) if is_reconnectable_timeout(&error) => {
                warn!(
                    error = %error,
                    stage = "redis_read",
                    status = "timeout",
                    "Redis read timed out; reconnecting"
                );
                reconnect_redis_queue(&mut redis_queue).await?;
                continue;
            }
            Err(error) => return Err(error.to_string()),
        };

        for message in messages {
            process_redis_message(
                &repository,
                &mut redis_queue,
                &worker_config,
                &s3_client,
                message,
            )
            .await?;
        }

        if last_recovery.elapsed() >= RECOVERY_INTERVAL {
            if let Err(error) =
                run_recovery_scan(&repository, &mut redis_queue, &worker_config).await
            {
                warn!(error = %error, stage = "recovery", "periodic recovery scan failed");
            }
            match recover_and_process_pending_messages(
                &repository,
                &mut redis_queue,
                &worker_config,
                &s3_client,
            )
            .await
            {
                Ok(()) => {}
                Err(PendingRecoveryError::Redis(error)) if is_reconnectable_timeout(&error) => {
                    warn!(
                        error = %error,
                        stage = "recovery",
                        status = "timeout",
                        "periodic pending Redis recovery timed out; reconnecting"
                    );
                    reconnect_redis_queue(&mut redis_queue).await?;
                }
                Err(error) => {
                    warn!(error = %error, stage = "recovery", "periodic pending Redis recovery failed");
                }
            }
            last_recovery = std::time::Instant::now();
        }
    }
}

async fn reconnect_redis_queue(redis_queue: &mut RedisQueue) -> Result<(), String> {
    redis_queue
        .reconnect()
        .await
        .map_err(|error| format!("Redis reconnect failed after timeout: {error}"))?;
    redis_queue
        .ensure_group()
        .await
        .map_err(|error| format!("Redis group check failed after reconnect: {error}"))?;
    info!(
        stage = "redis_reconnect",
        status = "connected",
        "Redis connection refreshed"
    );
    Ok(())
}

enum PendingRecoveryError {
    Redis(RedisQueueError),
    Processing(String),
}

impl std::fmt::Display for PendingRecoveryError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Redis(error) => write!(formatter, "{error}"),
            Self::Processing(error) => write!(formatter, "{error}"),
        }
    }
}

async fn process_redis_message(
    repository: &VideoJobRepository,
    redis_queue: &mut RedisQueue,
    worker_config: &config::WorkerConfig,
    s3_client: &aws_sdk_s3::Client,
    message: RedisStreamMessage,
) -> Result<(), String> {
    let message_id_for_age = message.message_id.clone();

    let payload = match parse_job_payload(&message) {
        Ok(payload) => payload,
        Err(error) => {
            warn!(
                message_id = %message.message_id,
                stage = "payload_parse",
                status = "invalid",
                last_error = %describe_payload_error(&error),
                "acking invalid Redis message"
            );
            redis_queue
                .ack(&message.message_id)
                .await
                .map_err(|error| error.to_string())?;
            return Ok(());
        }
    };

    let s3_route = match S3Route::parse(&payload.raw_s3_uri) {
        Ok(route) => route,
        Err(error) => {
            warn!(
                message_id = %payload.message_id,
                job_id = %payload.job_id,
                stage = "s3_validate",
                status = "unparseable_uri",
                last_error = %error,
                "acking Redis message with unparseable S3 URI"
            );
            redis_queue
                .ack(&payload.message_id)
                .await
                .map_err(|error| error.to_string())?;
            return Ok(());
        }
    };

    if !s3_route.is_allowed(
        &worker_config.allowed_raw_bucket,
        &worker_config.allowed_raw_prefix,
    ) {
        warn!(
            job_id = %payload.job_id,
            message_id = %payload.message_id,
            stage = "s3_validate",
            status = "route_not_allowed",
            bucket = %s3_route.bucket,
            key = %s3_route.key,
            "S3 route not allowed; acking without DB mutation"
        );
        redis_queue
            .ack(&payload.message_id)
            .await
            .map_err(|error| error.to_string())?;
        return Ok(());
    }

    let claim_result = repository
        .claim_job(
            payload.job_id,
            &worker_config.worker_id,
            worker_config.job_lock_seconds,
        )
        .await
        .map_err(|error| {
            format!(
                "database claim failed for Redis message {} job {} before XACK: {error}",
                payload.message_id, payload.job_id
            )
        })?;

    match claim_result {
        ClaimJobResult::Claimed(job) => {
            let queue_age = telemetry::queue_age_ms(&message_id_for_age);
            info!(
                job_id = %job.id,
                message_id = %payload.message_id,
                attempt = job.attempt_count,
                stage = "consumed",
                status = "claimed",
                counter = "consumed",
                queue_age_ms = queue_age,
                output_bucket = %job.output_bucket,
                output_prefix = %job.output_prefix,
                "job consumed from Redis"
            );

            if !s3_route.matches_db(&job.raw_bucket, &job.raw_key) {
                let last_error = format!(
                    "S3 route mismatch: redis={}/{}, db={}/{}",
                    s3_route.bucket, s3_route.key, job.raw_bucket, job.raw_key
                );
                error!(
                    job_id = %job.id,
                    attempt = job.attempt_count,
                    stage = "s3_validate",
                    status = "route_mismatch",
                    last_error = %last_error,
                    "S3 route mismatch; failing closed"
                );
                repository
                    .mark_failed_terminal(
                        job.id,
                        JobErrorMetadata {
                            message: last_error.clone(),
                            code: Some("ROUTE_MISMATCH".to_string()),
                            stage: Some("s3_validate".to_string()),
                        },
                    )
                    .await
                    .map_err(|error| {
                        format!(
                            "database failed to record route mismatch for Redis message {} job {} before XACK: {error}",
                            payload.message_id, job.id
                        )
                    })?;
                info!(
                    job_id = %job.id,
                    attempt = job.attempt_count,
                    stage = "s3_validate",
                    status = "failed",
                    counter = "failed",
                    last_error = %last_error,
                    "job failed terminally"
                );
                redis_queue
                    .ack(&payload.message_id)
                    .await
                    .map_err(|error| error.to_string())?;
                return Ok(());
            }

            let download_start = Instant::now();
            let temp_path = match s3_store::download_raw_to_temp(
                s3_client,
                &s3_route,
                &worker_config.work_dir,
                job.id,
            )
            .await
            {
                Ok(path) => {
                    info!(
                        job_id = %job.id,
                        attempt = job.attempt_count,
                        stage = "s3_download",
                        status = "downloaded",
                        duration_ms = telemetry::duration_ms_field(&download_start.elapsed()),
                        "S3 download complete"
                    );
                    path
                }
                Err(error) => {
                    let last_error = error.to_string();
                    error!(
                        job_id = %job.id,
                        attempt = job.attempt_count,
                        stage = "s3_download",
                        status = "failed",
                        last_error = %last_error,
                        "S3 download failed"
                    );
                    let error_meta = JobErrorMetadata {
                        message: last_error,
                        code: Some("S3_DOWNLOAD_FAILED".to_string()),
                        stage: Some("s3_download".to_string()),
                    };
                    let decision = retry::decide_retry(&job, error_meta.code.as_deref());
                    match decision {
                        RetryDecision::Permanent => {
                            let last_error = error_meta.message.clone();
                            let error_stage = error_meta
                                .stage
                                .clone()
                                .unwrap_or_else(|| "unknown".to_string());
                            repository
                                .mark_failed_terminal(job.id, error_meta)
                                .await
                                .map_err(|error| {
                                    format!(
                                        "database failed to mark job {} failed for Redis message {} before XACK: {error}",
                                        job.id, payload.message_id
                                    )
                                })?;
                            info!(
                                job_id = %job.id,
                                attempt = job.attempt_count,
                                stage = %error_stage,
                                status = "failed",
                                counter = "failed",
                                last_error = %last_error,
                                "job failed terminally"
                            );
                        }
                        RetryDecision::Recoverable => {
                            let backoff = retry::compute_backoff_seconds(
                                job.attempt_count,
                                worker_config.retry_base_seconds,
                                worker_config.retry_max_seconds,
                            );
                            let last_error = error_meta.message.clone();
                            let error_stage = error_meta
                                .stage
                                .clone()
                                .unwrap_or_else(|| "unknown".to_string());
                            repository
                                .release_to_retry_wait(
                                    job.id,
                                    chrono::Utc::now() + chrono::Duration::seconds(backoff as i64),
                                    error_meta,
                                )
                                .await
                                .map_err(|error| {
                                    format!(
                                        "database failed to release job {} to retry_wait for Redis message {} before XACK: {error}",
                                        job.id, payload.message_id
                                    )
                                })?;
                            info!(
                                job_id = %job.id,
                                attempt = job.attempt_count,
                                stage = %error_stage,
                                status = "retried",
                                counter = "retried",
                                backoff_seconds = backoff,
                                last_error = %last_error,
                                "job released to retry_wait"
                            );
                        }
                    }
                    redis_queue
                        .ack(&payload.message_id)
                        .await
                        .map_err(|error| error.to_string())?;
                    return Ok(());
                }
            };

            let media_info = match ffprobe::validate_media(
                &worker_config.ffprobe_path,
                &temp_path,
                worker_config.max_ffmpeg_error_bytes as usize,
            )
            .await
            {
                Ok(media_info) => {
                    info!(
                        job_id = %job.id,
                        attempt = job.attempt_count,
                        stage = "ffprobe",
                        status = "validated",
                        duration_seconds = media_info.duration_seconds,
                        video_codec = ?media_info.video_codec,
                        audio_codec = ?media_info.audio_codec,
                        "ffprobe validation passed"
                    );
                    media_info
                }
                Err(error) => {
                    let last_error = error.to_string();
                    error!(
                        job_id = %job.id,
                        attempt = job.attempt_count,
                        stage = "ffprobe",
                        status = "failed",
                        last_error = %last_error,
                        "ffprobe validation failed"
                    );
                    repository
                        .mark_failed_terminal(
                            job.id,
                            JobErrorMetadata {
                                message: last_error.clone(),
                                code: Some("FFPROBE_VALIDATION_FAILED".to_string()),
                                stage: Some("ffprobe".to_string()),
                            },
                        )
                        .await
                        .map_err(|error| {
                            format!(
                                "database failed to record ffprobe failure for Redis message {} job {} before XACK: {error}",
                                payload.message_id, job.id
                            )
                        })?;
                    info!(
                        job_id = %job.id,
                        attempt = job.attempt_count,
                        stage = "ffprobe",
                        status = "failed",
                        counter = "failed",
                        last_error = %last_error,
                        "job failed terminally"
                    );
                    redis_queue
                        .ack(&payload.message_id)
                        .await
                        .map_err(|error| error.to_string())?;
                    return Ok(());
                }
            };

            let encoder_config = EncoderConfig::from_worker_config(worker_config);
            let package_dir =
                match hls::create_package_dir_async(&worker_config.work_dir, job.id).await {
                    Ok(dir) => dir,
                    Err(error) => {
                        let last_error = error.to_string();
                        error!(
                            job_id = %job.id,
                            attempt = job.attempt_count,
                            stage = "hls_package",
                            status = "failed",
                            last_error = %last_error,
                            "failed to create package dir"
                        );
                        return release_job_to_retry_wait_and_ack(
                            repository,
                            redis_queue,
                            job.id,
                            &payload.message_id,
                            JobErrorMetadata {
                                message: last_error,
                                code: Some("PACKAGE_DIR_FAILED".to_string()),
                                stage: Some("hls_package".to_string()),
                            },
                            worker_config,
                            job.attempt_count,
                            job.max_attempts,
                        )
                        .await;
                    }
                };

            let h264_start = Instant::now();
            if let Err(error) =
                encoder::encode_h264_hls(&encoder_config, &temp_path, &package_dir).await
            {
                let last_error = error.to_string();
                error!(
                    job_id = %job.id,
                    attempt = job.attempt_count,
                    stage = "hls_encode",
                    status = "failed",
                    codec = "h264",
                    last_error = %last_error,
                    "H264 HLS encode failed"
                );
                return release_job_to_retry_wait_and_ack(
                    repository,
                    redis_queue,
                    job.id,
                    &payload.message_id,
                    JobErrorMetadata {
                        message: last_error,
                        code: Some("H264_ENCODE_FAILED".to_string()),
                        stage: Some("hls_encode".to_string()),
                    },
                    worker_config,
                    job.attempt_count,
                    job.max_attempts,
                )
                .await;
            }
            info!(
                job_id = %job.id,
                attempt = job.attempt_count,
                stage = "encoded",
                status = "encoded",
                counter = "encoded",
                codec = "h264",
                duration_ms = telemetry::duration_ms_field(&h264_start.elapsed()),
                "H264 HLS encode complete"
            );

            let av1_start = Instant::now();
            if let Err(error) =
                encoder::encode_av1_hls(&encoder_config, &temp_path, &package_dir).await
            {
                let last_error = error.to_string();
                error!(
                    job_id = %job.id,
                    attempt = job.attempt_count,
                    stage = "hls_encode",
                    status = "failed",
                    codec = "av1",
                    last_error = %last_error,
                    "AV1 HLS encode failed"
                );
                return release_job_to_retry_wait_and_ack(
                    repository,
                    redis_queue,
                    job.id,
                    &payload.message_id,
                    JobErrorMetadata {
                        message: last_error,
                        code: Some("AV1_ENCODE_FAILED".to_string()),
                        stage: Some("hls_encode".to_string()),
                    },
                    worker_config,
                    job.attempt_count,
                    job.max_attempts,
                )
                .await;
            }
            info!(
                job_id = %job.id,
                attempt = job.attempt_count,
                stage = "encoded",
                status = "encoded",
                counter = "encoded",
                codec = "av1",
                duration_ms = telemetry::duration_ms_field(&av1_start.elapsed()),
                "AV1 HLS encode complete"
            );

            let h264_playlist = package_dir.join("h264/index.m3u8");
            if let Err(error) = hls::validate_playlist(&h264_playlist, "h264") {
                let last_error = error.to_string();
                error!(
                    job_id = %job.id,
                    attempt = job.attempt_count,
                    stage = "hls_validate",
                    status = "failed",
                    variant = "h264",
                    last_error = %last_error,
                    "H264 playlist validation failed"
                );
                return release_job_to_retry_wait_and_ack(
                    repository,
                    redis_queue,
                    job.id,
                    &payload.message_id,
                    JobErrorMetadata {
                        message: last_error,
                        code: Some("H264_PLAYLIST_INVALID".to_string()),
                        stage: Some("hls_validate".to_string()),
                    },
                    worker_config,
                    job.attempt_count,
                    job.max_attempts,
                )
                .await;
            }

            let av1_playlist = package_dir.join("av1/index.m3u8");
            if let Err(error) = hls::validate_playlist(&av1_playlist, "av1") {
                let last_error = error.to_string();
                error!(
                    job_id = %job.id,
                    attempt = job.attempt_count,
                    stage = "hls_validate",
                    status = "failed",
                    variant = "av1",
                    last_error = %last_error,
                    "AV1 playlist validation failed"
                );
                return release_job_to_retry_wait_and_ack(
                    repository,
                    redis_queue,
                    job.id,
                    &payload.message_id,
                    JobErrorMetadata {
                        message: last_error,
                        code: Some("AV1_PLAYLIST_INVALID".to_string()),
                        stage: Some("hls_validate".to_string()),
                    },
                    worker_config,
                    job.attempt_count,
                    job.max_attempts,
                )
                .await;
            }

            let master_content = hls::generate_master_playlist(
                "avc1.64001f,mp4a.40.2",
                "av01.0.04M.10.0.110.09.16.09.0,mp4a.40.2",
                2_000_000,
                1_500_000,
                None,
                None,
            );

            if let Err(error) = hls::write_master_playlist(&package_dir, &master_content).await {
                let last_error = error.to_string();
                error!(
                    job_id = %job.id,
                    attempt = job.attempt_count,
                    stage = "hls_package",
                    status = "failed",
                    last_error = %last_error,
                    "master playlist write failed"
                );
                return release_job_to_retry_wait_and_ack(
                    repository,
                    redis_queue,
                    job.id,
                    &payload.message_id,
                    JobErrorMetadata {
                        message: last_error,
                        code: Some("MASTER_PLAYLIST_FAILED".to_string()),
                        stage: Some("hls_package".to_string()),
                    },
                    worker_config,
                    job.attempt_count,
                    job.max_attempts,
                )
                .await;
            }

            info!(
                job_id = %job.id,
                attempt = job.attempt_count,
                stage = "hls_package",
                status = "complete",
                "HLS package complete"
            );

            let upload_start = Instant::now();
            let uploaded_keys = match s3_store::upload_hls_package(
                s3_client,
                &job.output_bucket,
                &job.output_prefix,
                &package_dir,
            )
            .await
            {
                Ok(keys) => {
                    info!(
                        job_id = %job.id,
                        attempt = job.attempt_count,
                        stage = "uploaded",
                        status = "uploaded",
                        counter = "uploaded",
                        object_count = keys.len(),
                        output_bucket = %job.output_bucket,
                        output_prefix = %job.output_prefix,
                        duration_ms = telemetry::duration_ms_field(&upload_start.elapsed()),
                        "HLS upload complete"
                    );
                    keys
                }
                Err(error) => {
                    let last_error = error.to_string();
                    error!(
                        job_id = %job.id,
                        attempt = job.attempt_count,
                        stage = "s3_upload",
                        status = "failed",
                        output_bucket = %job.output_bucket,
                        output_prefix = %job.output_prefix,
                        last_error = %last_error,
                        "S3 upload failed"
                    );
                    return release_job_to_retry_wait_and_ack(
                        repository,
                        redis_queue,
                        job.id,
                        &payload.message_id,
                        JobErrorMetadata {
                            message: last_error,
                            code: Some("S3_UPLOAD_FAILED".to_string()),
                            stage: Some("s3_upload".to_string()),
                        },
                        worker_config,
                        job.attempt_count,
                        job.max_attempts,
                    )
                    .await;
                }
            };

            if let Err(error) =
                s3_store::verify_uploaded_objects(s3_client, &job.output_bucket, &job.output_prefix)
                    .await
            {
                let last_error = error.to_string();
                error!(
                    job_id = %job.id,
                    attempt = job.attempt_count,
                    stage = "s3_verify",
                    status = "failed",
                    output_bucket = %job.output_bucket,
                    output_prefix = %job.output_prefix,
                    last_error = %last_error,
                    "S3 verification failed"
                );
                return release_job_to_retry_wait_and_ack(
                    repository,
                    redis_queue,
                    job.id,
                    &payload.message_id,
                    JobErrorMetadata {
                        message: last_error,
                        code: Some("S3_VERIFICATION_FAILED".to_string()),
                        stage: Some("s3_verify".to_string()),
                    },
                    worker_config,
                    job.attempt_count,
                    job.max_attempts,
                )
                .await;
            }

            info!(
                job_id = %job.id,
                attempt = job.attempt_count,
                stage = "s3_verify",
                status = "passed",
                "S3 verification passed"
            );

            let hls_master_key =
                s3_store::build_s3_key_from_relative(&job.output_prefix, "master.m3u8");
            let av1_playlist_key =
                s3_store::build_s3_key_from_relative(&job.output_prefix, "av1/index.m3u8");
            let h264_playlist_key =
                s3_store::build_s3_key_from_relative(&job.output_prefix, "h264/index.m3u8");
            let av1_segment_count =
                uploaded_segment_count(&uploaded_keys, &job.output_prefix, "av1");
            let h264_segment_count =
                uploaded_segment_count(&uploaded_keys, &job.output_prefix, "h264");
            let hls_object_count = i32::try_from(uploaded_keys.len()).map_err(|_| {
                format!(
                    "uploaded HLS object count {} exceeds database integer range for job {}",
                    uploaded_keys.len(),
                    job.id
                )
            })?;

            let hls_manifest_json = serde_json::json!({
                "hls_prefix": job.output_prefix.clone(),
                "output_bucket": job.output_bucket.clone(),
                "master_key": hls_master_key.clone(),
                "av1_playlist_key": av1_playlist_key.clone(),
                "h264_playlist_key": h264_playlist_key.clone(),
                "object_count": hls_object_count,
                "duration_seconds": media_info.duration_seconds,
                "source_video_codec_summary": media_info.video_codec.clone(),
                "source_audio_codec_summary": media_info.audio_codec.clone(),
                "processor_version": VERSION,
                "encoding_profile": {
                    "h264": {
                        "encoder": "libx264",
                        "crf": worker_config.h264_crf,
                        "preset": worker_config.h264_preset.clone(),
                    },
                    "av1": {
                        "encoder": worker_config.av1_encoder.clone(),
                        "crf": worker_config.av1_crf,
                        "preset": worker_config.av1_preset,
                    },
                    "audio_bitrate": worker_config.audio_bitrate.clone(),
                    "hls_segment_seconds": worker_config.hls_segment_seconds,
                    "hls_segment_type": worker_config.hls_segment_type.clone(),
                },
                "renditions": [
                    {
                        "name": "av1",
                        "playlist_key": av1_playlist_key.clone(),
                        "codec_summary": worker_config.av1_encoder.clone(),
                        "segment_count": av1_segment_count,
                    },
                    {
                        "name": "h264",
                        "playlist_key": h264_playlist_key.clone(),
                        "codec_summary": "libx264",
                        "segment_count": h264_segment_count,
                    },
                ],
                "uploaded_keys": uploaded_keys.clone(),
            });

            let completion_metadata = HlsCompletionMetadata {
                hls_master_key,
                av1_playlist_key: Some(av1_playlist_key),
                h264_playlist_key: Some(h264_playlist_key),
                hls_object_count,
                hls_manifest_json: Some(hls_manifest_json),
                raw_retained_until: None,
            };

            match repository.mark_completed(job.id, completion_metadata).await {
                Ok(Some(completed_job)) => {
                    info!(
                        job_id = %completed_job.id,
                        attempt = completed_job.attempt_count,
                        stage = "finalized",
                        status = "completed",
                        counter = "finalized",
                        object_count = completed_job.hls_object_count,
                        output_bucket = %completed_job.output_bucket,
                        output_prefix = %completed_job.output_prefix,
                        "job finalized successfully"
                    );
                    redis_queue
                        .ack(&payload.message_id)
                        .await
                        .map_err(|error| error.to_string())?;
                }
                Ok(None) => {
                    error!(
                        job_id = %job.id,
                        attempt = job.attempt_count,
                        stage = "finalize",
                        status = "error",
                        last_error = "mark_completed returned no rows after successful upload",
                        "database completion did not advance job"
                    );
                    return Err(format!(
                        "database completion did not advance job {} after S3 upload",
                        job.id
                    ));
                }
                Err(error) => {
                    error!(
                        job_id = %job.id,
                        attempt = job.attempt_count,
                        stage = "finalize",
                        status = "error",
                        last_error = %error,
                        "database failed to mark job completed"
                    );
                    return Err(format!(
                        "database completion failed for job {} after S3 upload: {error}",
                        job.id
                    ));
                }
            }
        }
        ClaimJobResult::AlreadyTerminal(job) => {
            info!(
                job_id = %job.id,
                message_id = %payload.message_id,
                stage = "claim",
                status = "already_terminal",
                job_status = %job.status,
                "acking Redis message for terminal job"
            );
            redis_queue
                .ack(&payload.message_id)
                .await
                .map_err(|error| error.to_string())?;
        }
        ClaimJobResult::NotReady(not_ready) if should_ack_not_ready(&not_ready) => {
            info!(
                message_id = %payload.message_id,
                stage = "claim",
                status = "not_ready_ack",
                reason = ?not_ready.reason,
                "acking Redis message for non-retryable claim result"
            );
            redis_queue
                .ack(&payload.message_id)
                .await
                .map_err(|error| error.to_string())?;
        }
        ClaimJobResult::NotReady(not_ready) => {
            info!(
                message_id = %payload.message_id,
                stage = "claim",
                status = "pending",
                reason = ?not_ready.reason,
                "leaving Redis message pending for retryable claim result"
            );
        }
    }

    Ok(())
}

async fn run_recovery_scan(
    repository: &VideoJobRepository,
    redis_queue: &mut RedisQueue,
    worker_config: &config::WorkerConfig,
) -> Result<(), String> {
    let stale_recovered = repository
        .recover_stale_processing_locks(
            worker_config.retry_base_seconds,
            worker_config.retry_max_seconds,
        )
        .await
        .map_err(|error| format!("stale lock recovery failed: {error}"))?;

    if !stale_recovered.is_empty() {
        info!(
            count = stale_recovered.len(),
            stage = "recovery",
            status = "stale_locks_recovered",
            "recovered stale processing lock(s)"
        );
    }

    let due_retry_jobs = repository
        .fetch_due_retry_wait_jobs()
        .await
        .map_err(|error| format!("due retry fetch failed: {error}"))?;

    let mut requeued_count = 0usize;
    for job in &due_retry_jobs {
        let raw_s3_uri = format!("s3://{}/{}", job.raw_bucket, job.raw_key);
        let message_id = redis_queue
            .enqueue_job(job.id, &raw_s3_uri)
            .await
            .map_err(|error| {
                format!(
                    "failed to enqueue retry Redis message for job {} after DB requeue: {error}",
                    job.id
                )
            })?;
        info!(
            job_id = %job.id,
            message_id = %message_id,
            stage = "retried",
            status = "requeued",
            "enqueued retry Redis message for due job"
        );

        if repository
            .mark_retry_wait_job_requeued(job.id)
            .await
            .map_err(|error| {
                format!(
                    "failed to mark due retry job {} queued after Redis enqueue: {error}",
                    job.id
                )
            })?
            .is_some()
        {
            requeued_count += 1;
        }
    }

    if requeued_count > 0 {
        info!(
            count = requeued_count,
            stage = "recovery",
            status = "retry_wait_requeued",
            "requeued due retry_wait job(s)"
        );
    }

    Ok(())
}

async fn recover_and_process_pending_messages(
    repository: &VideoJobRepository,
    redis_queue: &mut RedisQueue,
    worker_config: &config::WorkerConfig,
    s3_client: &aws_sdk_s3::Client,
) -> Result<(), PendingRecoveryError> {
    let pending_messages = redis_queue
        .recover_pending()
        .await
        .map_err(PendingRecoveryError::Redis)?;
    if !pending_messages.is_empty() {
        info!(
            count = pending_messages.len(),
            stage = "recovery",
            status = "pending_recovered",
            "recovered pending Redis message(s)"
        );
    }

    for message in pending_messages {
        process_redis_message(repository, redis_queue, worker_config, s3_client, message)
            .await
            .map_err(PendingRecoveryError::Processing)?;
    }

    Ok(())
}

async fn release_job_to_retry_wait_and_ack(
    repository: &VideoJobRepository,
    redis_queue: &mut RedisQueue,
    job_id: uuid::Uuid,
    message_id: &str,
    error: JobErrorMetadata,
    worker_config: &config::WorkerConfig,
    attempt_count: i32,
    max_attempts: i32,
) -> Result<(), String> {
    let decision =
        retry::decide_retry_for_attempt(attempt_count, max_attempts, error.code.as_deref());

    match decision {
        RetryDecision::Permanent => {
            let last_error = error.message.clone();
            let error_stage = error.stage.clone().unwrap_or_else(|| "unknown".to_string());
            repository
                .mark_failed_terminal(job_id, error)
                .await
                .map_err(|error| {
                    format!(
                        "database failed to mark job {job_id} failed for Redis message {message_id} before XACK: {error}"
                    )
                })?;
            info!(
                job_id = %job_id,
                attempt = attempt_count,
                stage = %error_stage,
                status = "failed",
                counter = "failed",
                last_error = %last_error,
                "job failed terminally"
            );
        }
        RetryDecision::Recoverable => {
            let backoff = retry::compute_backoff_seconds(
                attempt_count,
                worker_config.retry_base_seconds,
                worker_config.retry_max_seconds,
            );
            let last_error = error.message.clone();
            let error_stage = error.stage.clone().unwrap_or_else(|| "unknown".to_string());
            repository
                .release_to_retry_wait(
                    job_id,
                    chrono::Utc::now() + chrono::Duration::seconds(backoff as i64),
                    error,
                )
                .await
                .map_err(|error| {
                    format!(
                        "database failed to release job {job_id} to retry_wait for Redis message {message_id} before XACK: {error}"
                    )
                })?;
            info!(
                job_id = %job_id,
                attempt = attempt_count,
                stage = %error_stage,
                status = "retried",
                counter = "retried",
                backoff_seconds = backoff,
                last_error = %last_error,
                "job released to retry_wait"
            );
        }
    }

    redis_queue
        .ack(message_id)
        .await
        .map_err(|error| error.to_string())
}

fn should_ack_not_ready(not_ready: &ClaimNotReady) -> bool {
    matches!(
        not_ready.reason,
        ClaimNotReadyReason::Missing | ClaimNotReadyReason::AttemptBudgetExhausted
    )
}

fn describe_payload_error(error: &RedisPayloadError) -> String {
    error.to_string()
}

fn uploaded_segment_count(uploaded_keys: &[String], output_prefix: &str, variant: &str) -> usize {
    let variant_prefix =
        s3_store::build_s3_key_from_relative(output_prefix, &format!("{variant}/"));

    uploaded_keys
        .iter()
        .filter(|key| key.starts_with(&variant_prefix) && key.ends_with(".m4s"))
        .count()
}

async fn run_check() -> Result<(), String> {
    let mut failures = Vec::new();

    step(
        "required environment",
        || check_required_env(),
        &mut failures,
    );
    step("work directory", || check_work_dir(), &mut failures);
    step("minimum free disk", || check_disk_space(), &mut failures);
    step("ffmpeg", || check_ffmpeg(), &mut failures);
    step("ffprobe", || check_ffprobe(), &mut failures);
    step(
        "postgres tcp",
        || check_tcp_url("DATABASE_URL", 5432),
        &mut failures,
    );
    match check_postgres_migrations().await {
        Ok(()) => println!("[OK] postgres migrations"),
        Err(error) => {
            println!("[FAIL] postgres migrations: {error}");
            failures.push(format!("postgres migrations: {error}"));
        }
    }
    step(
        "redis tcp",
        || check_tcp_url("REDIS_URL", 6379),
        &mut failures,
    );
    step("aws identity", || check_aws_identity(), &mut failures);
    step("s3 access", || check_s3_access(), &mut failures);

    if failures.is_empty() {
        println!("[OK] video-worker Milestone 0 readiness passed");
        Ok(())
    } else {
        Err(format!(
            "{} check(s) failed:\n{}",
            failures.len(),
            failures
                .iter()
                .map(|failure| format!("  - {failure}"))
                .collect::<Vec<_>>()
                .join("\n")
        ))
    }
}

fn step<F>(label: &str, check: F, failures: &mut Vec<String>)
where
    F: FnOnce() -> Result<(), String>,
{
    match check() {
        Ok(()) => println!("[OK] {label}"),
        Err(error) => {
            println!("[FAIL] {label}: {error}");
            failures.push(format!("{label}: {error}"));
        }
    }
}

fn check_required_env() -> Result<(), String> {
    let required = [
        "DATABASE_URL",
        "REDIS_URL",
        "WORKER_ID",
        "ALLOWED_RAW_PREFIX",
        "OUTPUT_PREFIX_BASE",
        "WORK_DIR",
    ];

    let missing: Vec<&str> = required
        .iter()
        .copied()
        .filter(|name| {
            env::var(name)
                .map(|value| value.trim().is_empty())
                .unwrap_or(true)
        })
        .collect();

    if !missing.is_empty() {
        return Err(format!("missing or empty: {}", missing.join(", ")));
    }

    config::optional_env("REDIS_STREAM", config::DEFAULT_REDIS_STREAM)
        .map_err(|error| error.to_string())?;
    config::optional_env("REDIS_GROUP", config::DEFAULT_REDIS_GROUP)
        .map_err(|error| error.to_string())?;
    config::optional_env("REDIS_CONSUMER", config::DEFAULT_REDIS_CONSUMER)
        .map_err(|error| error.to_string())?;
    config::optional_env("FFPROBE_PATH", config::DEFAULT_FFPROBE_PATH)
        .map_err(|error| error.to_string())?;
    config::optional_env("FFMPEG_PATH", config::DEFAULT_FFMPEG_PATH)
        .map_err(|error| error.to_string())?;
    config::optional_env("H264_PRESET", config::DEFAULT_H264_PRESET)
        .map_err(|error| error.to_string())?;
    config::optional_env("AV1_ENCODER", config::DEFAULT_AV1_ENCODER)
        .map_err(|error| error.to_string())?;
    config::optional_env("HLS_SEGMENT_TYPE", config::DEFAULT_HLS_SEGMENT_TYPE)
        .map_err(|error| error.to_string())?;
    config::optional_env("AUDIO_BITRATE", config::DEFAULT_AUDIO_BITRATE)
        .map_err(|error| error.to_string())?;
    config::optional_positive_u32("H264_CRF", config::DEFAULT_H264_CRF)
        .map_err(|error| error.to_string())?;
    config::optional_positive_u32("AV1_CRF", config::DEFAULT_AV1_CRF)
        .map_err(|error| error.to_string())?;
    config::optional_positive_u32("AV1_PRESET", config::DEFAULT_AV1_PRESET)
        .map_err(|error| error.to_string())?;
    config::optional_positive_u32("HLS_SEGMENT_SECONDS", config::DEFAULT_HLS_SEGMENT_SECONDS)
        .map_err(|error| error.to_string())?;

    let mut missing_groups = Vec::new();
    if config::resolve_region().is_err() {
        missing_groups.push("AWS_REGION or AWS_S3_REGION_NAME");
    }
    if config::resolve_bucket("ALLOWED_RAW_BUCKET").is_err() {
        missing_groups.push("ALLOWED_RAW_BUCKET or AWS_STORAGE_BUCKET_NAME");
    }
    if config::resolve_bucket("OUTPUT_BUCKET").is_err() {
        missing_groups.push("OUTPUT_BUCKET or AWS_STORAGE_BUCKET_NAME");
    }

    if missing_groups.is_empty() {
        config::optional_positive_u64("JOB_LOCK_SECONDS", config::DEFAULT_JOB_LOCK_SECONDS)
            .and_then(|_| {
                config::optional_positive_u64(
                    "MAX_FFMPEG_ERROR_BYTES",
                    config::DEFAULT_MAX_FFMPEG_ERROR_BYTES,
                )
            })
            .and_then(|_| {
                config::optional_positive_u64(
                    "RETRY_BASE_SECONDS",
                    config::DEFAULT_RETRY_BASE_SECONDS,
                )
            })
            .and_then(|_| {
                config::optional_positive_u64(
                    "RETRY_MAX_SECONDS",
                    config::DEFAULT_RETRY_MAX_SECONDS,
                )
            })
            .map(|_| ())
            .map_err(|error| error.to_string())
    } else {
        Err(format!("missing or empty: {}", missing_groups.join(", ")))
    }
}

fn check_work_dir() -> Result<(), String> {
    let work_dir = config::env_path("WORK_DIR").map_err(|error| error.to_string())?;
    let metadata = fs::metadata(&work_dir)
        .map_err(|error| format!("cannot stat {}: {error}", work_dir.display()))?;

    if !metadata.is_dir() {
        return Err(format!("{} is not a directory", work_dir.display()));
    }

    let probe_path = work_dir.join(format!(
        ".video-worker-check-{}-{}",
        std::process::id(),
        now_millis()
    ));

    let write_result = OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(&probe_path)
        .and_then(|mut file| file.write_all(b"ok"));

    match write_result {
        Ok(()) => {
            let _ = fs::remove_file(&probe_path);
            Ok(())
        }
        Err(error) => Err(format!("not writable: {error}")),
    }
}

fn check_disk_space() -> Result<(), String> {
    let work_dir = config::env_path("WORK_DIR").map_err(|error| error.to_string())?;
    let min_free_mb = env::var("MIN_FREE_DISK_MB")
        .ok()
        .and_then(|value| value.parse::<u64>().ok())
        .unwrap_or(2048);

    let output = Command::new("df")
        .arg("-Pm")
        .arg(&work_dir)
        .output()
        .map_err(|error| format!("failed to run df: {error}"))?;

    if !output.status.success() {
        return Err(format!("df failed: {}", output_text(&output)));
    }

    let stdout = String::from_utf8_lossy(&output.stdout);
    let available_mb = stdout
        .lines()
        .nth(1)
        .and_then(|line| line.split_whitespace().nth(3))
        .and_then(|value| value.parse::<u64>().ok())
        .ok_or_else(|| format!("could not parse df output: {stdout}"))?;

    if available_mb < min_free_mb {
        Err(format!(
            "{available_mb} MB free, requires at least {min_free_mb} MB"
        ))
    } else {
        Ok(())
    }
}

fn check_ffmpeg() -> Result<(), String> {
    let ffmpeg = env::var("FFMPEG_PATH").unwrap_or_else(|_| "ffmpeg".to_string());
    let av1_encoder = env::var("AV1_ENCODER").unwrap_or_else(|_| "libsvtav1".to_string());

    command_success(&ffmpeg, &["-version"])?;

    let encoders = command_stdout(&ffmpeg, &["-hide_banner", "-encoders"])?;
    require_token(&encoders, "libx264", "libx264 encoder missing")?;
    require_token(
        &encoders,
        &av1_encoder,
        &format!("configured AV1 encoder missing: {av1_encoder}"),
    )?;

    let muxers = command_stdout(&ffmpeg, &["-hide_banner", "-muxers"])?;
    require_token(&muxers, "hls", "HLS muxer missing")?;

    let hls_help = command_stdout(&ffmpeg, &["-hide_banner", "-h", "muxer=hls"])?;
    if !hls_help.contains("hls_segment_type") || !hls_help.contains("fmp4") {
        return Err("HLS fMP4 segment support missing".to_string());
    }

    Ok(())
}

fn check_ffprobe() -> Result<(), String> {
    let ffprobe = env::var("FFPROBE_PATH").unwrap_or_else(|_| "ffprobe".to_string());
    command_success(&ffprobe, &["-version"])
}

fn check_tcp_url(env_name: &str, default_port: u16) -> Result<(), String> {
    let url = env::var(env_name).map_err(|_| format!("{env_name} is missing"))?;
    let endpoint = parse_endpoint(&url, default_port)?;
    let addresses = endpoint
        .to_socket_addrs()
        .map_err(|error| format!("cannot resolve {endpoint}: {error}"))?;

    let timeout = Duration::from_secs(3);
    let mut last_error: Option<io::Error> = None;

    for address in addresses {
        match TcpStream::connect_timeout(&address, timeout) {
            Ok(_) => return Ok(()),
            Err(error) => last_error = Some(error),
        }
    }

    Err(format!(
        "cannot connect to {endpoint}: {}",
        last_error
            .map(|error| error.to_string())
            .unwrap_or_else(|| "no socket addresses resolved".to_string())
    ))
}

fn check_aws_identity() -> Result<(), String> {
    let region = config::resolve_region().map_err(|error| error.to_string())?;
    command_success(
        "aws",
        &[
            "--region",
            &region,
            "sts",
            "get-caller-identity",
            "--output",
            "json",
        ],
    )
}

fn check_s3_access() -> Result<(), String> {
    let region = config::resolve_region().map_err(|error| error.to_string())?;
    let raw_bucket =
        config::resolve_bucket("ALLOWED_RAW_BUCKET").map_err(|error| error.to_string())?;
    let raw_prefix =
        config::required_env("ALLOWED_RAW_PREFIX").map_err(|error| error.to_string())?;
    let output_bucket =
        config::resolve_bucket("OUTPUT_BUCKET").map_err(|error| error.to_string())?;
    let output_prefix =
        config::required_env("OUTPUT_PREFIX_BASE").map_err(|error| error.to_string())?;

    check_bucket_location(&region, &raw_bucket)?;
    check_bucket_location(&region, &output_bucket)?;
    check_prefix_list(&region, &raw_bucket, &raw_prefix)?;
    check_prefix_list(&region, &output_bucket, &output_prefix)?;

    Ok(())
}

fn check_bucket_location(region: &str, bucket: &str) -> Result<(), String> {
    command_success(
        "aws",
        &[
            "--region",
            region,
            "s3api",
            "get-bucket-location",
            "--bucket",
            bucket,
            "--output",
            "json",
        ],
    )
    .map_err(|error| format!("bucket location failed for {bucket}: {error}"))
}

fn check_prefix_list(region: &str, bucket: &str, prefix: &str) -> Result<(), String> {
    command_success(
        "aws",
        &[
            "--region",
            region,
            "s3api",
            "list-objects-v2",
            "--bucket",
            bucket,
            "--prefix",
            prefix,
            "--max-keys",
            "1",
            "--output",
            "json",
        ],
    )
    .map_err(|error| format!("prefix list failed for s3://{bucket}/{prefix}: {error}"))
}

fn command_success(program: &str, args: &[&str]) -> Result<(), String> {
    let output = Command::new(program)
        .args(args)
        .output()
        .map_err(|error| format!("failed to run {program}: {error}"))?;

    if output.status.success() {
        Ok(())
    } else {
        Err(format!(
            "{program} exited with {}: {}",
            output.status,
            output_text(&output)
        ))
    }
}

fn command_stdout(program: &str, args: &[&str]) -> Result<String, String> {
    let output = Command::new(program)
        .args(args)
        .output()
        .map_err(|error| format!("failed to run {program}: {error}"))?;

    if output.status.success() {
        Ok(String::from_utf8_lossy(&output.stdout).into_owned())
    } else {
        Err(format!(
            "{program} exited with {}: {}",
            output.status,
            output_text(&output)
        ))
    }
}

fn require_token(haystack: &str, needle: &str, error: &str) -> Result<(), String> {
    if haystack
        .split(|character: char| character.is_whitespace() || character == '=' || character == ',')
        .any(|token| token == needle)
    {
        Ok(())
    } else {
        Err(error.to_string())
    }
}

fn parse_endpoint(url: &str, default_port: u16) -> Result<String, String> {
    let without_scheme = url.split_once("://").map(|(_, rest)| rest).unwrap_or(url);
    let without_credentials = without_scheme
        .rsplit_once('@')
        .map(|(_, rest)| rest)
        .unwrap_or(without_scheme);
    let authority = without_credentials
        .split(['/', '?', '#'])
        .next()
        .unwrap_or("")
        .trim();

    if authority.is_empty() {
        return Err(format!("URL has no host: {url}"));
    }

    if authority.starts_with('[') {
        let end = authority
            .find(']')
            .ok_or_else(|| format!("invalid IPv6 host in URL: {url}"))?;
        let host = &authority[..=end];
        let port = authority[end + 1..]
            .strip_prefix(':')
            .filter(|value| !value.is_empty())
            .unwrap_or("");
        return Ok(if port.is_empty() {
            format!("{host}:{default_port}")
        } else {
            format!("{host}:{port}")
        });
    }

    let (host, port) = match authority.rsplit_once(':') {
        Some((host, port)) if !port.is_empty() && port.chars().all(|c| c.is_ascii_digit()) => {
            (host, port)
        }
        _ => (authority, ""),
    };

    if host.is_empty() {
        return Err(format!("URL has no host: {url}"));
    }

    if port.is_empty() {
        Ok(format!("{host}:{default_port}"))
    } else {
        Ok(format!("{host}:{port}"))
    }
}

async fn check_postgres_migrations() -> Result<(), String> {
    let database_url = config::database_url_from_env().map_err(|error| error.to_string())?;
    VideoJobRepository::connect_and_migrate(&database_url)
        .await
        .map_err(|error| error.to_string())?;
    Ok(())
}

fn output_text(output: &Output) -> String {
    let stdout = String::from_utf8_lossy(&output.stdout);
    let stderr = String::from_utf8_lossy(&output.stderr);
    let combined = format!("{stdout}{stderr}");
    let trimmed = combined.trim();

    if trimmed.is_empty() {
        "<no output>".to_string()
    } else {
        trimmed.lines().take(12).collect::<Vec<_>>().join("\n")
    }
}

fn now_millis() -> u128 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis()
}

#[cfg(test)]
mod tests {
    use super::{parse_endpoint, should_ack_not_ready, uploaded_segment_count};
    use tau_video_converter::repo::{ClaimNotReady, ClaimNotReadyReason};

    #[test]
    fn parses_postgres_url_with_credentials() {
        assert_eq!(
            parse_endpoint("postgres://user:pass@db.example.com:5433/app", 5432).unwrap(),
            "db.example.com:5433"
        );
    }

    #[test]
    fn parses_redis_url_with_default_port() {
        assert_eq!(
            parse_endpoint("redis://cache.example.com/0", 6379).unwrap(),
            "cache.example.com:6379"
        );
    }

    #[test]
    fn parses_ipv6_url() {
        assert_eq!(
            parse_endpoint("redis://[2001:db8::1]:6380/0", 6379).unwrap(),
            "[2001:db8::1]:6380"
        );
    }

    #[test]
    fn acks_only_non_retryable_not_ready_claim_results() {
        let missing = ClaimNotReady {
            job: None,
            reason: ClaimNotReadyReason::Missing,
        };
        let attempt_budget = ClaimNotReady {
            job: None,
            reason: ClaimNotReadyReason::AttemptBudgetExhausted,
        };
        let processing = ClaimNotReady {
            job: None,
            reason: ClaimNotReadyReason::CurrentlyProcessing,
        };
        let retry_after = ClaimNotReady {
            job: None,
            reason: ClaimNotReadyReason::RetryAfterNotDue,
        };

        assert!(should_ack_not_ready(&missing));
        assert!(should_ack_not_ready(&attempt_budget));
        assert!(!should_ack_not_ready(&processing));
        assert!(!should_ack_not_ready(&retry_after));
    }

    #[test]
    fn counts_uploaded_segments_with_trailing_output_prefix() {
        let uploaded_keys = vec![
            "hls/job-123/master.m3u8".to_string(),
            "hls/job-123/av1/index.m3u8".to_string(),
            "hls/job-123/av1/init.mp4".to_string(),
            "hls/job-123/av1/seg_00000.m4s".to_string(),
            "hls/job-123/h264/index.m3u8".to_string(),
            "hls/job-123/h264/init.mp4".to_string(),
            "hls/job-123/h264/seg_00000.m4s".to_string(),
            "hls/job-123/h264/seg_00001.m4s".to_string(),
        ];

        assert_eq!(
            uploaded_segment_count(&uploaded_keys, "hls/job-123/", "av1"),
            1
        );
        assert_eq!(
            uploaded_segment_count(&uploaded_keys, "hls/job-123/", "h264"),
            2
        );
    }
}
