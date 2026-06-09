use crate::errors::FfprobeError;
use serde::Deserialize;
use std::path::Path;
use tokio::process::Command;

#[derive(Debug, Clone)]
pub struct MediaInfo {
    pub duration_seconds: Option<f64>,
    pub video_codec: Option<String>,
    pub audio_codec: Option<String>,
}

#[derive(Debug, Deserialize)]
struct FfprobeOutput {
    streams: Vec<FfprobeStream>,
    format: Option<FfprobeFormat>,
}

#[derive(Debug, Deserialize)]
struct FfprobeStream {
    codec_type: Option<String>,
    codec_name: Option<String>,
    duration: Option<String>,
}

#[derive(Debug, Deserialize)]
struct FfprobeFormat {
    duration: Option<String>,
}

pub async fn validate_media(
    ffprobe_path: &str,
    file_path: &Path,
    max_diagnostic_bytes: usize,
) -> Result<MediaInfo, FfprobeError> {
    let output = Command::new(ffprobe_path)
        .args([
            "-v",
            "quiet",
            "-print_format",
            "json",
            "-show_format",
            "-show_streams",
        ])
        .arg(file_path)
        .output()
        .await
        .map_err(|error| FfprobeError::ExecutionFailed {
            message: format!("failed to execute ffprobe: {error}"),
        })?;

    if !output.status.success() {
        return Err(FfprobeError::ExecutionFailed {
            message: format!(
                "ffprobe exited with {}: {}",
                output.status,
                capped_diagnostic(&output.stderr, max_diagnostic_bytes)
            ),
        });
    }

    let ffprobe_output: FfprobeOutput =
        serde_json::from_slice(&output.stdout).map_err(|error| FfprobeError::ExecutionFailed {
            message: format!(
                "failed to parse ffprobe JSON: {error}; output={}",
                capped_diagnostic(&output.stdout, max_diagnostic_bytes)
            ),
        })?;

    media_info_from_ffprobe_output(ffprobe_output)
}

fn media_info_from_ffprobe_output(
    ffprobe_output: FfprobeOutput,
) -> Result<MediaInfo, FfprobeError> {
    if ffprobe_output.streams.is_empty() {
        return Err(FfprobeError::ValidationFailed {
            message: "no streams found in media file".to_string(),
        });
    }

    let video_codec = ffprobe_output
        .streams
        .iter()
        .find(|stream| stream.codec_type.as_deref() == Some("video"))
        .and_then(|stream| stream.codec_name.clone());

    if video_codec.is_none() {
        return Err(FfprobeError::ValidationFailed {
            message: "no video stream found in media file".to_string(),
        });
    }

    let audio_codec = ffprobe_output
        .streams
        .iter()
        .find(|stream| stream.codec_type.as_deref() == Some("audio"))
        .and_then(|stream| stream.codec_name.clone());

    let duration_seconds = ffprobe_output
        .format
        .as_ref()
        .and_then(|format| format.duration.as_ref())
        .and_then(|duration| duration.parse::<f64>().ok())
        .or_else(|| {
            ffprobe_output
                .streams
                .first()
                .and_then(|stream| stream.duration.as_ref())
                .and_then(|duration| duration.parse::<f64>().ok())
        });

    Ok(MediaInfo {
        duration_seconds,
        video_codec,
        audio_codec,
    })
}

fn capped_diagnostic(bytes: &[u8], max_bytes: usize) -> String {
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
    fn parses_ffprobe_json_with_video_and_audio() {
        let json = r#"{
            "streams": [
                {"codec_type": "video", "codec_name": "h264", "duration": "120.5"},
                {"codec_type": "audio", "codec_name": "aac", "duration": "120.5"}
            ],
            "format": {"duration": "120.5"}
        }"#;

        let info = media_info_from_ffprobe_output(serde_json::from_str(json).unwrap()).unwrap();
        assert_eq!(info.video_codec.as_deref(), Some("h264"));
        assert_eq!(info.audio_codec.as_deref(), Some("aac"));
        assert_eq!(info.duration_seconds, Some(120.5));
    }

    #[test]
    fn parses_ffprobe_json_with_video_only() {
        let json = r#"{
            "streams": [
                {"codec_type": "video", "codec_name": "h264", "duration": "60.0"}
            ],
            "format": {"duration": "60.0"}
        }"#;

        let info = media_info_from_ffprobe_output(serde_json::from_str(json).unwrap()).unwrap();
        assert_eq!(info.video_codec.as_deref(), Some("h264"));
        assert_eq!(info.audio_codec, None);
    }

    #[test]
    fn parses_ffprobe_json_without_format_duration() {
        let json = r#"{
            "streams": [
                {"codec_type": "video", "codec_name": "h264", "duration": "90.0"}
            ],
            "format": {}
        }"#;

        let info = media_info_from_ffprobe_output(serde_json::from_str(json).unwrap()).unwrap();
        assert_eq!(info.duration_seconds, Some(90.0));
    }

    #[test]
    fn rejects_ffprobe_json_without_streams() {
        let json = r#"{"streams": [], "format": {"duration": "90.0"}}"#;
        let error = media_info_from_ffprobe_output(serde_json::from_str(json).unwrap())
            .expect_err("no streams");

        assert!(matches!(error, FfprobeError::ValidationFailed { .. }));
    }

    #[test]
    fn rejects_ffprobe_json_without_video_stream() {
        let json = r#"{
            "streams": [
                {"codec_type": "audio", "codec_name": "aac", "duration": "90.0"}
            ],
            "format": {"duration": "90.0"}
        }"#;
        let error = media_info_from_ffprobe_output(serde_json::from_str(json).unwrap())
            .expect_err("no video stream");

        assert!(matches!(error, FfprobeError::ValidationFailed { .. }));
    }

    #[test]
    fn caps_diagnostics_by_byte_count() {
        assert_eq!(capped_diagnostic(b"abcdef", 3), "abc...[truncated]");
        assert_eq!(capped_diagnostic(b"abc", 3), "abc");
    }
}
