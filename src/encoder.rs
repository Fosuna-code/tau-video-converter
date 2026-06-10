use crate::config::WorkerConfig;
use crate::errors::EncoderError;
use std::path::{Path, PathBuf};
use tokio::process::Command;

#[derive(Debug, Clone)]
pub struct EncoderConfig {
    pub ffmpeg_path: String,
    pub h264_crf: u32,
    pub h264_preset: String,
    pub av1_encoder: String,
    pub av1_crf: u32,
    pub av1_preset: u32,
    pub hls_segment_seconds: u32,
    pub hls_segment_type: String,
    pub audio_bitrate: String,
    pub max_stderr_bytes: usize,
}

impl EncoderConfig {
    pub fn from_worker_config(config: &WorkerConfig) -> Self {
        Self {
            ffmpeg_path: config.ffmpeg_path.clone(),
            h264_crf: config.h264_crf,
            h264_preset: config.h264_preset.clone(),
            av1_encoder: config.av1_encoder.clone(),
            av1_crf: config.av1_crf,
            av1_preset: config.av1_preset,
            hls_segment_seconds: config.hls_segment_seconds,
            hls_segment_type: config.hls_segment_type.clone(),
            audio_bitrate: config.audio_bitrate.clone(),
            max_stderr_bytes: config.max_ffmpeg_error_bytes as usize,
        }
    }
}

pub async fn encode_h264_hls(
    encoder_config: &EncoderConfig,
    input_path: &Path,
    package_dir: &Path,
) -> Result<PathBuf, EncoderError> {
    let variant_dir = package_dir.join("h264");
    tokio::fs::create_dir_all(&variant_dir)
        .await
        .map_err(|error| EncoderError::IoError {
            codec: "h264".to_string(),
            message: format!("failed to create h264 variant dir: {error}"),
        })?;

    let segment_filename = variant_dir.join(format!(
        "seg_%05d.{}",
        segment_extension(&encoder_config.hls_segment_type)
    ));
    let playlist_path = variant_dir.join("index.m3u8");

    let args = hls_args(
        input_path,
        &segment_filename,
        &playlist_path,
        encoder_config,
        &[
            "-c:v".to_string(),
            "libx264".to_string(),
            "-preset".to_string(),
            encoder_config.h264_preset.clone(),
            "-crf".to_string(),
            encoder_config.h264_crf.to_string(),
            "-pix_fmt".to_string(),
            "yuv420p".to_string(),
        ],
    );

    run_ffmpeg(
        &encoder_config.ffmpeg_path,
        &args,
        "h264",
        encoder_config.max_stderr_bytes,
    )
    .await?;

    Ok(playlist_path)
}

pub async fn encode_av1_hls(
    encoder_config: &EncoderConfig,
    input_path: &Path,
    package_dir: &Path,
) -> Result<PathBuf, EncoderError> {
    let variant_dir = package_dir.join("av1");
    tokio::fs::create_dir_all(&variant_dir)
        .await
        .map_err(|error| EncoderError::IoError {
            codec: "av1".to_string(),
            message: format!("failed to create av1 variant dir: {error}"),
        })?;

    let segment_filename = variant_dir.join(format!(
        "seg_%05d.{}",
        segment_extension(&encoder_config.hls_segment_type)
    ));
    let playlist_path = variant_dir.join("index.m3u8");

    let args = hls_args(
        input_path,
        &segment_filename,
        &playlist_path,
        encoder_config,
        &[
            "-c:v".to_string(),
            encoder_config.av1_encoder.clone(),
            "-preset".to_string(),
            encoder_config.av1_preset.to_string(),
            "-crf".to_string(),
            encoder_config.av1_crf.to_string(),
            "-pix_fmt".to_string(),
            "yuv420p10le".to_string(),
        ],
    );

    run_ffmpeg(
        &encoder_config.ffmpeg_path,
        &args,
        "av1",
        encoder_config.max_stderr_bytes,
    )
    .await?;

    Ok(playlist_path)
}

fn hls_args(
    input_path: &Path,
    segment_filename: &Path,
    playlist_path: &Path,
    encoder_config: &EncoderConfig,
    video_args: &[String],
) -> Vec<String> {
    let mut args = vec![
        "-y".to_string(),
        "-fflags".to_string(),
        "+genpts".to_string(),
        "-i".to_string(),
        input_path.to_string_lossy().into_owned(),
    ];

    args.extend(video_args.iter().cloned());
    args.extend([
        "-force_key_frames".to_string(),
        format!(
            "expr:gte(t,n_forced*{})",
            encoder_config.hls_segment_seconds
        ),
        "-sc_threshold".to_string(),
        "0".to_string(),
        "-c:a".to_string(),
        "aac".to_string(),
        "-b:a".to_string(),
        encoder_config.audio_bitrate.clone(),
        "-af".to_string(),
        "aresample=async=1:first_pts=0".to_string(),
        "-avoid_negative_ts".to_string(),
        "make_zero".to_string(),
        "-f".to_string(),
        "hls".to_string(),
        "-hls_time".to_string(),
        encoder_config.hls_segment_seconds.to_string(),
        "-hls_playlist_type".to_string(),
        "vod".to_string(),
        "-hls_flags".to_string(),
        "independent_segments".to_string(),
        "-hls_segment_type".to_string(),
        encoder_config.hls_segment_type.clone(),
    ]);

    if encoder_config.hls_segment_type == "fmp4" {
        args.extend([
            "-hls_fmp4_init_filename".to_string(),
            "init.mp4".to_string(),
        ]);
    }

    args.extend([
        "-hls_segment_filename".to_string(),
        segment_filename.to_string_lossy().into_owned(),
        playlist_path.to_string_lossy().into_owned(),
    ]);

    args
}

fn segment_extension(hls_segment_type: &str) -> &'static str {
    match hls_segment_type {
        "mpegts" => "ts",
        _ => "m4s",
    }
}

async fn run_ffmpeg(
    ffmpeg_path: &str,
    args: &[String],
    codec: &str,
    max_stderr_bytes: usize,
) -> Result<(), EncoderError> {
    let output = Command::new(ffmpeg_path)
        .args(args)
        .output()
        .await
        .map_err(|error| EncoderError::ExecutionFailed {
            codec: codec.to_string(),
            message: format!("failed to execute ffmpeg: {error}"),
        })?;

    if !output.status.success() {
        let stderr = capped_stderr(&output.stderr, max_stderr_bytes);
        return Err(EncoderError::NonZeroExit {
            codec: codec.to_string(),
            status: output.status.to_string(),
            stderr,
        });
    }

    Ok(())
}

fn capped_stderr(bytes: &[u8], max_bytes: usize) -> String {
    let max_bytes = max_bytes.max(1);
    let byte_count = bytes.len().min(max_bytes);
    let mut diagnostic = String::from_utf8_lossy(&bytes[..byte_count]).into_owned();

    if bytes.len() > max_bytes {
        diagnostic.push_str("...[truncated]");
    }

    diagnostic
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn caps_stderr_output_to_max_bytes() {
        assert_eq!(capped_stderr(b"abcdef", 3), "abc...[truncated]");
        assert_eq!(capped_stderr(b"abc", 3), "abc");
        assert_eq!(capped_stderr(b"", 10), "");
    }

    #[test]
    fn encoder_config_from_worker_config() {
        let worker_config = WorkerConfig {
            database_url: "postgres://localhost/test".to_string(),
            redis_url: "redis://localhost".to_string(),
            redis_stream: "video:jobs".to_string(),
            redis_group: "video-pipeline".to_string(),
            redis_consumer: "video-ec2-1".to_string(),
            worker_id: "test-worker".to_string(),
            allowed_raw_prefix: "raw/".to_string(),
            output_prefix_base: "hls/".to_string(),
            work_dir: PathBuf::from("/tmp/work"),
            region: "us-east-1".to_string(),
            allowed_raw_bucket: "raw-bucket".to_string(),
            output_bucket: "output-bucket".to_string(),
            job_lock_seconds: 7200,
            ffprobe_path: "ffprobe".to_string(),
            max_ffmpeg_error_bytes: 16384,
            ffmpeg_path: "ffmpeg".to_string(),
            h264_crf: 23,
            h264_preset: "veryfast".to_string(),
            av1_encoder: "libsvtav1".to_string(),
            av1_crf: 35,
            av1_preset: 8,
            hls_segment_seconds: 6,
            hls_segment_type: "fmp4".to_string(),
            audio_bitrate: "128k".to_string(),
            retry_base_seconds: 60,
            retry_max_seconds: 3600,
        };

        let encoder_config = EncoderConfig::from_worker_config(&worker_config);
        assert_eq!(encoder_config.ffmpeg_path, "ffmpeg");
        assert_eq!(encoder_config.h264_crf, 23);
        assert_eq!(encoder_config.h264_preset, "veryfast");
        assert_eq!(encoder_config.av1_encoder, "libsvtav1");
        assert_eq!(encoder_config.av1_crf, 35);
        assert_eq!(encoder_config.av1_preset, 8);
        assert_eq!(encoder_config.hls_segment_seconds, 6);
        assert_eq!(encoder_config.hls_segment_type, "fmp4");
        assert_eq!(encoder_config.audio_bitrate, "128k");
    }

    #[tokio::test]
    async fn encode_h264_hls_with_real_ffmpeg() {
        let ffmpeg_path = std::env::var("FFMPEG_PATH").unwrap_or_else(|_| "ffmpeg".to_string());

        let check = Command::new(&ffmpeg_path).arg("-version").output().await;
        if check.is_err() || !check.unwrap().status.success() {
            eprintln!("skipping ffmpeg-gated test because ffmpeg is not available");
            return;
        }

        let temp_dir = tempfile::tempdir().expect("create temp dir");
        let input_path = temp_dir.path().join("test.mp4");

        let create_output = Command::new(&ffmpeg_path)
            .args([
                "-y",
                "-f",
                "lavfi",
                "-i",
                "testsrc=duration=2:size=320x240:rate=30",
                "-f",
                "lavfi",
                "-i",
                "sine=frequency=1000:duration=2",
                "-c:v",
                "libx264",
                "-preset",
                "ultrafast",
                "-c:a",
                "aac",
                "-shortest",
                &input_path.to_string_lossy(),
            ])
            .output()
            .await;

        if create_output.is_err() || !create_output.as_ref().unwrap().status.success() {
            eprintln!("skipping ffmpeg-gated test because test fixture creation failed");
            return;
        }

        let package_dir = temp_dir.path().join("package");
        tokio::fs::create_dir_all(&package_dir)
            .await
            .expect("create package dir");

        let encoder_config = EncoderConfig {
            ffmpeg_path: ffmpeg_path.clone(),
            h264_crf: 28,
            h264_preset: "ultrafast".to_string(),
            av1_encoder: "libsvtav1".to_string(),
            av1_crf: 50,
            av1_preset: 12,
            hls_segment_seconds: 2,
            hls_segment_type: "fmp4".to_string(),
            audio_bitrate: "64k".to_string(),
            max_stderr_bytes: 4096,
        };

        let playlist_path = encode_h264_hls(&encoder_config, &input_path, &package_dir)
            .await
            .expect("encode h264 hls");

        assert!(playlist_path.exists());
        assert!(package_dir.join("h264/init.mp4").exists());

        let mut segment_count = 0;
        let mut unexpected_mp4_count = 0;
        let mut entries = tokio::fs::read_dir(package_dir.join("h264"))
            .await
            .expect("read h264 dir");
        while let Some(entry) = entries.next_entry().await.expect("read entry") {
            let name = entry.file_name();
            let name = name.to_string_lossy();
            if name.starts_with("seg_") && name.ends_with(".m4s") {
                segment_count += 1;
            }
            if name.ends_with(".mp4") && name != "init.mp4" {
                unexpected_mp4_count += 1;
            }
        }
        assert!(segment_count > 0, "expected at least one segment");
        assert_eq!(unexpected_mp4_count, 0, "unexpected monolithic MP4 output");
    }

    #[tokio::test]
    async fn encode_av1_hls_with_real_ffmpeg_when_encoder_available() {
        let ffmpeg_path = std::env::var("FFMPEG_PATH").unwrap_or_else(|_| "ffmpeg".to_string());
        let av1_encoder = std::env::var("AV1_ENCODER").unwrap_or_else(|_| "libsvtav1".to_string());

        let encoders = Command::new(&ffmpeg_path)
            .args(["-hide_banner", "-encoders"])
            .output()
            .await;
        let Ok(encoders) = encoders else {
            eprintln!("skipping AV1 ffmpeg-gated test because ffmpeg is not available");
            return;
        };
        if !encoders.status.success()
            || !String::from_utf8_lossy(&encoders.stdout).contains(&av1_encoder)
        {
            eprintln!("skipping AV1 ffmpeg-gated test because {av1_encoder} is not available");
            return;
        }

        let temp_dir = tempfile::tempdir().expect("create temp dir");
        let input_path = temp_dir.path().join("test.mp4");

        let create_output = Command::new(&ffmpeg_path)
            .args([
                "-y",
                "-f",
                "lavfi",
                "-i",
                "testsrc=duration=1:size=160x120:rate=15",
                "-f",
                "lavfi",
                "-i",
                "sine=frequency=1000:duration=1",
                "-c:v",
                "libx264",
                "-preset",
                "ultrafast",
                "-c:a",
                "aac",
                "-shortest",
                &input_path.to_string_lossy(),
            ])
            .output()
            .await;

        if create_output.is_err() || !create_output.as_ref().unwrap().status.success() {
            eprintln!("skipping AV1 ffmpeg-gated test because test fixture creation failed");
            return;
        }

        let package_dir = temp_dir.path().join("package");
        tokio::fs::create_dir_all(&package_dir)
            .await
            .expect("create package dir");

        let encoder_config = EncoderConfig {
            ffmpeg_path,
            h264_crf: 28,
            h264_preset: "ultrafast".to_string(),
            av1_encoder,
            av1_crf: 50,
            av1_preset: 12,
            hls_segment_seconds: 1,
            hls_segment_type: "fmp4".to_string(),
            audio_bitrate: "64k".to_string(),
            max_stderr_bytes: 4096,
        };

        let playlist_path = encode_av1_hls(&encoder_config, &input_path, &package_dir)
            .await
            .expect("encode av1 hls");

        assert!(playlist_path.exists());
        assert!(package_dir.join("av1/init.mp4").exists());

        let mut segment_count = 0;
        let mut unexpected_mp4_count = 0;
        let mut entries = tokio::fs::read_dir(package_dir.join("av1"))
            .await
            .expect("read av1 dir");
        while let Some(entry) = entries.next_entry().await.expect("read entry") {
            let name = entry.file_name();
            let name = name.to_string_lossy();
            if name.starts_with("seg_") && name.ends_with(".m4s") {
                segment_count += 1;
            }
            if name.ends_with(".mp4") && name != "init.mp4" {
                unexpected_mp4_count += 1;
            }
        }

        assert!(segment_count > 0, "expected at least one segment");
        assert_eq!(unexpected_mp4_count, 0, "unexpected monolithic MP4 output");
    }
}
