use crate::errors::HlsError;
use std::io::ErrorKind;
use std::path::{Component, Path, PathBuf};
use uuid::Uuid;

pub async fn create_package_dir_async(work_dir: &Path, job_id: Uuid) -> Result<PathBuf, HlsError> {
    let package_dir = work_dir.join(format!("package-{job_id}"));
    match tokio::fs::remove_dir_all(&package_dir).await {
        Ok(()) => {}
        Err(error) if error.kind() == ErrorKind::NotFound => {}
        Err(error) => {
            return Err(HlsError::PackageDirFailed {
                path: package_dir.to_string_lossy().into_owned(),
                message: format!("failed to remove existing package directory: {error}"),
            });
        }
    }

    tokio::fs::create_dir_all(&package_dir)
        .await
        .map_err(|error| HlsError::PackageDirFailed {
            path: package_dir.to_string_lossy().into_owned(),
            message: error.to_string(),
        })?;
    Ok(package_dir)
}

pub fn validate_playlist(playlist_path: &Path, variant: &str) -> Result<(), HlsError> {
    let content =
        std::fs::read_to_string(playlist_path).map_err(|error| HlsError::PlaylistValidation {
            variant: variant.to_string(),
            message: format!("failed to read playlist: {error}"),
        })?;

    validate_playlist_content(
        &content,
        playlist_path.parent().unwrap_or(Path::new("")),
        variant,
    )
}

pub fn validate_playlist_content(
    content: &str,
    base_dir: &Path,
    variant: &str,
) -> Result<(), HlsError> {
    let mut segment_count = 0;
    let mut has_init = false;
    let mut requires_init = false;

    for line in content.lines() {
        let line = line.trim();

        if line.is_empty() {
            continue;
        }

        if let Some(uri) = ext_x_map_uri(line) {
            validate_relative_uri(uri, variant)?;
            requires_init = true;

            let file_path = base_dir.join(uri);
            if !file_path.exists() {
                return Err(HlsError::MissingReference {
                    path: file_path.to_string_lossy().into_owned(),
                });
            }

            if uri == "init.mp4" || uri.ends_with("/init.mp4") {
                has_init = true;
            }
            continue;
        }

        if line.starts_with('#') {
            continue;
        }

        validate_relative_uri(line, variant)?;

        let file_path = base_dir.join(line);
        if !file_path.exists() {
            return Err(HlsError::MissingReference {
                path: file_path.to_string_lossy().into_owned(),
            });
        }

        if line == "init.mp4" || line.ends_with("/init.mp4") {
            has_init = true;
        } else if line.ends_with(".m4s") {
            requires_init = true;
            segment_count += 1;
        } else if line.ends_with(".ts") {
            segment_count += 1;
        }
    }

    if requires_init && !has_init {
        return Err(HlsError::PlaylistValidation {
            variant: variant.to_string(),
            message: "playlist missing init.mp4 reference".to_string(),
        });
    }

    if segment_count == 0 {
        return Err(HlsError::ZeroSegments {
            variant: variant.to_string(),
        });
    }

    Ok(())
}

fn ext_x_map_uri(line: &str) -> Option<&str> {
    let attributes = line.strip_prefix("#EXT-X-MAP:")?;

    for attribute in attributes.split(',') {
        let attribute = attribute.trim();
        if let Some(uri) = attribute
            .strip_prefix("URI=\"")
            .and_then(|value| value.strip_suffix('"'))
        {
            return Some(uri);
        }
    }

    None
}

fn validate_relative_uri(uri: &str, variant: &str) -> Result<(), HlsError> {
    if uri.starts_with("s3://")
        || uri.starts_with("http://")
        || uri.starts_with("https://")
        || Path::new(uri).is_absolute()
    {
        return Err(HlsError::AbsoluteUrl {
            url: uri.to_string(),
        });
    }

    if Path::new(uri)
        .components()
        .any(|component| matches!(component, Component::ParentDir))
    {
        return Err(HlsError::PlaylistValidation {
            variant: variant.to_string(),
            message: format!("playlist URI escapes package directory: {uri}"),
        });
    }

    Ok(())
}

pub fn generate_master_playlist(
    h264_codecs: &str,
    av1_codecs: &str,
    h264_bandwidth: u32,
    av1_bandwidth: u32,
    h264_resolution: Option<&str>,
    av1_resolution: Option<&str>,
) -> String {
    let mut playlist = String::from("#EXTM3U\n");
    playlist.push_str("#EXT-X-VERSION:7\n");

    playlist.push_str(&format!("#EXT-X-STREAM-INF:BANDWIDTH={}", av1_bandwidth));
    if let Some(resolution) = av1_resolution {
        playlist.push_str(&format!(",RESOLUTION={}", resolution));
    }
    playlist.push_str(&format!(",CODECS=\"{}\"\n", av1_codecs));
    playlist.push_str("av1/index.m3u8\n");

    playlist.push_str(&format!("#EXT-X-STREAM-INF:BANDWIDTH={}", h264_bandwidth));
    if let Some(resolution) = h264_resolution {
        playlist.push_str(&format!(",RESOLUTION={}", resolution));
    }
    playlist.push_str(&format!(",CODECS=\"{}\"\n", h264_codecs));
    playlist.push_str("h264/index.m3u8\n");

    playlist
}

pub async fn write_master_playlist(package_dir: &Path, content: &str) -> Result<PathBuf, HlsError> {
    let master_path = package_dir.join("master.m3u8");
    tokio::fs::write(&master_path, content)
        .await
        .map_err(|error| HlsError::MasterPlaylist {
            message: format!("failed to write master playlist: {error}"),
        })?;
    Ok(master_path)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::fs;
    use tempfile::TempDir;

    #[test]
    fn validates_playlist_with_init_and_segments() {
        let temp_dir = TempDir::new().expect("create temp dir");
        let base_dir = temp_dir.path();

        fs::write(base_dir.join("init.mp4"), b"fake init").expect("write init");
        fs::write(base_dir.join("seg_00000.m4s"), b"fake segment").expect("write segment");
        fs::write(base_dir.join("seg_00001.m4s"), b"fake segment").expect("write segment");

        let playlist_content = "#EXTM3U\n\
            #EXT-X-VERSION:7\n\
            #EXT-X-TARGETDURATION:6\n\
            #EXT-X-MAP:URI=\"init.mp4\"\n\
            #EXTINF:6.0,\n\
            seg_00000.m4s\n\
            #EXTINF:6.0,\n\
            seg_00001.m4s\n\
            #EXT-X-ENDLIST\n";

        let result = validate_playlist_content(playlist_content, base_dir, "h264");
        assert!(result.is_ok());
    }

    #[test]
    fn validates_map_uri_with_additional_attributes() {
        let temp_dir = TempDir::new().expect("create temp dir");
        let base_dir = temp_dir.path();

        fs::write(base_dir.join("init.mp4"), b"fake init").expect("write init");
        fs::write(base_dir.join("seg_00000.m4s"), b"fake segment").expect("write segment");

        let playlist_content = "#EXTM3U\n\
            #EXT-X-MAP:URI=\"init.mp4\",BYTERANGE=\"720@0\"\n\
            #EXTINF:6.0,\n\
            seg_00000.m4s\n";

        let result = validate_playlist_content(playlist_content, base_dir, "h264");
        assert!(result.is_ok());
    }

    #[test]
    fn rejects_playlist_with_absolute_url() {
        let temp_dir = TempDir::new().expect("create temp dir");
        let base_dir = temp_dir.path();

        fs::write(base_dir.join("init.mp4"), b"fake init").expect("write init");

        let playlist_content = "#EXTM3U\n\
            #EXT-X-MAP:URI=\"init.mp4\"\n\
            #EXTINF:6.0,\n\
            https://example.com/seg_00000.m4s\n";

        let result = validate_playlist_content(playlist_content, base_dir, "h264");
        assert!(matches!(result, Err(HlsError::AbsoluteUrl { .. })));
    }

    #[test]
    fn rejects_playlist_with_s3_url() {
        let temp_dir = TempDir::new().expect("create temp dir");
        let base_dir = temp_dir.path();

        fs::write(base_dir.join("init.mp4"), b"fake init").expect("write init");

        let playlist_content = "#EXTM3U\n\
            #EXT-X-MAP:URI=\"init.mp4\"\n\
            #EXTINF:6.0,\n\
            s3://bucket/seg_00000.m4s\n";

        let result = validate_playlist_content(playlist_content, base_dir, "h264");
        assert!(matches!(result, Err(HlsError::AbsoluteUrl { .. })));
    }

    #[test]
    fn rejects_playlist_with_parent_directory_reference() {
        let temp_dir = TempDir::new().expect("create temp dir");
        let base_dir = temp_dir.path();

        fs::write(base_dir.join("init.mp4"), b"fake init").expect("write init");

        let playlist_content = "#EXTM3U\n\
            #EXT-X-MAP:URI=\"init.mp4\"\n\
            #EXTINF:6.0,\n\
            ../seg_00000.m4s\n";

        let result = validate_playlist_content(playlist_content, base_dir, "h264");
        assert!(matches!(result, Err(HlsError::PlaylistValidation { .. })));
    }

    #[test]
    fn rejects_playlist_with_missing_segment() {
        let temp_dir = TempDir::new().expect("create temp dir");
        let base_dir = temp_dir.path();

        fs::write(base_dir.join("init.mp4"), b"fake init").expect("write init");

        let playlist_content = "#EXTM3U\n\
            #EXT-X-MAP:URI=\"init.mp4\"\n\
            #EXTINF:6.0,\n\
            seg_00000.m4s\n";

        let result = validate_playlist_content(playlist_content, base_dir, "h264");
        assert!(matches!(result, Err(HlsError::MissingReference { .. })));
    }

    #[test]
    fn rejects_playlist_with_zero_segments() {
        let temp_dir = TempDir::new().expect("create temp dir");
        let base_dir = temp_dir.path();

        fs::write(base_dir.join("init.mp4"), b"fake init").expect("write init");

        let playlist_content = "#EXTM3U\n\
            #EXT-X-MAP:URI=\"init.mp4\"\n\
            #EXT-X-ENDLIST\n";

        let result = validate_playlist_content(playlist_content, base_dir, "h264");
        assert!(matches!(result, Err(HlsError::ZeroSegments { .. })));
    }

    #[test]
    fn rejects_playlist_without_init() {
        let temp_dir = TempDir::new().expect("create temp dir");
        let base_dir = temp_dir.path();

        fs::write(base_dir.join("seg_00000.m4s"), b"fake segment").expect("write segment");

        let playlist_content = "#EXTM3U\n\
            #EXTINF:6.0,\n\
            seg_00000.m4s\n";

        let result = validate_playlist_content(playlist_content, base_dir, "h264");
        assert!(matches!(result, Err(HlsError::PlaylistValidation { .. })));
    }

    #[test]
    fn generates_master_playlist_with_codecs() {
        let master = generate_master_playlist(
            "avc1.64001f,mp4a.40.2",
            "av01.0.04M.10.0.110.09.16.09.0,mp4a.40.2",
            2_000_000,
            1_500_000,
            Some("1920x1080"),
            Some("1920x1080"),
        );

        assert!(master.contains("#EXTM3U"));
        assert!(master.contains("#EXT-X-VERSION:7"));
        assert!(master.contains("av1/index.m3u8"));
        assert!(master.contains("h264/index.m3u8"));
        assert!(master.contains("CODECS=\"avc1.64001f,mp4a.40.2\""));
        assert!(master.contains("CODECS=\"av01.0.04M.10.0.110.09.16.09.0,mp4a.40.2\""));
        assert!(master.contains("BANDWIDTH=2000000"));
        assert!(master.contains("BANDWIDTH=1500000"));
        assert!(master.contains("RESOLUTION=1920x1080"));
    }

    #[test]
    fn generates_master_playlist_without_resolution() {
        let master = generate_master_playlist(
            "avc1.64001f,mp4a.40.2",
            "av01.0.04M.10",
            2_000_000,
            1_500_000,
            None,
            None,
        );

        assert!(master.contains("#EXTM3U"));
        assert!(master.contains("av1/index.m3u8"));
        assert!(master.contains("h264/index.m3u8"));
        assert!(!master.contains("RESOLUTION="));
    }

    #[tokio::test]
    async fn creates_deterministic_package_dir() {
        let temp_dir = TempDir::new().expect("create temp dir");
        let job_id = Uuid::parse_str("550e8400-e29b-41d4-a716-446655440000").unwrap();

        let package_dir = create_package_dir_async(temp_dir.path(), job_id)
            .await
            .expect("create package dir");

        assert!(package_dir.exists());
        assert!(package_dir.is_dir());
        assert_eq!(
            package_dir.file_name().unwrap(),
            "package-550e8400-e29b-41d4-a716-446655440000"
        );
    }

    #[tokio::test]
    async fn recreates_existing_package_dir() {
        let temp_dir = TempDir::new().expect("create temp dir");
        let job_id = Uuid::parse_str("550e8400-e29b-41d4-a716-446655440000").unwrap();

        let package_dir = create_package_dir_async(temp_dir.path(), job_id)
            .await
            .expect("create package dir");
        fs::write(package_dir.join("stale.m4s"), b"old segment").expect("write stale segment");

        let recreated = create_package_dir_async(temp_dir.path(), job_id)
            .await
            .expect("recreate package dir");

        assert_eq!(package_dir, recreated);
        assert!(recreated.exists());
        assert!(!recreated.join("stale.m4s").exists());
    }

    #[tokio::test]
    async fn writes_master_playlist_to_package_dir() {
        let temp_dir = TempDir::new().expect("create temp dir");
        let content = "#EXTM3U\n#EXT-X-VERSION:7\n";

        let master_path = write_master_playlist(temp_dir.path(), content)
            .await
            .expect("write master playlist");

        assert!(master_path.exists());
        assert_eq!(master_path.file_name().unwrap(), "master.m3u8");

        let written = tokio::fs::read_to_string(&master_path)
            .await
            .expect("read master");
        assert_eq!(written, content);
    }
}
