use crate::errors::S3Error;
use aws_sdk_s3::primitives::ByteStream;
use aws_sdk_s3::Client as S3Client;
use std::path::{Path, PathBuf};
use tokio::io::AsyncWriteExt;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct S3Route {
    pub bucket: String,
    pub key: String,
}

impl S3Route {
    pub fn parse(uri: &str) -> Result<Self, S3Error> {
        let rest = uri
            .strip_prefix("s3://")
            .ok_or_else(|| S3Error::InvalidUri {
                uri: uri.to_string(),
            })?;

        let (bucket, key) = rest.split_once('/').ok_or_else(|| S3Error::InvalidUri {
            uri: uri.to_string(),
        })?;

        if bucket.is_empty() || key.is_empty() {
            return Err(S3Error::InvalidUri {
                uri: uri.to_string(),
            });
        }

        Ok(Self {
            bucket: bucket.to_string(),
            key: key.to_string(),
        })
    }

    pub fn is_allowed(&self, allowed_bucket: &str, allowed_prefix: &str) -> bool {
        self.bucket == allowed_bucket && self.key.starts_with(allowed_prefix)
    }

    pub fn matches_db(&self, db_bucket: &str, db_key: &str) -> bool {
        self.bucket == db_bucket && self.key == db_key
    }
}

pub async fn download_raw_to_temp(
    client: &S3Client,
    route: &S3Route,
    work_dir: &Path,
    job_id: uuid::Uuid,
) -> Result<PathBuf, S3Error> {
    let temp_file = tempfile::Builder::new()
        .prefix(&format!("raw-{}-", job_id))
        .suffix(".mp4")
        .rand_bytes(8)
        .tempfile_in(work_dir)
        .map_err(|error| S3Error::DownloadFailed {
            bucket: route.bucket.clone(),
            key: route.key.clone(),
            message: format!("failed to create temp file: {error}"),
        })?;

    let (_, temp_path) = temp_file.keep().map_err(|error| S3Error::DownloadFailed {
        bucket: route.bucket.clone(),
        key: route.key.clone(),
        message: format!("failed to persist temp file: {error}"),
    })?;

    let result = download_to_path(client, route, &temp_path).await;
    if result.is_err() {
        let _ = tokio::fs::remove_file(&temp_path).await;
    }

    result.map(|()| temp_path)
}

async fn download_to_path(
    client: &S3Client,
    route: &S3Route,
    temp_path: &Path,
) -> Result<(), S3Error> {
    let response = client
        .get_object()
        .bucket(&route.bucket)
        .key(&route.key)
        .send()
        .await
        .map_err(|error| S3Error::DownloadFailed {
            bucket: route.bucket.clone(),
            key: route.key.clone(),
            message: error.to_string(),
        })?;

    let mut file =
        tokio::fs::File::create(&temp_path)
            .await
            .map_err(|error| S3Error::DownloadFailed {
                bucket: route.bucket.clone(),
                key: route.key.clone(),
                message: format!("failed to open temp file for writing: {error}"),
            })?;

    let mut body = response.body;

    while let Some(chunk) = body
        .try_next()
        .await
        .map_err(|error| S3Error::DownloadFailed {
            bucket: route.bucket.clone(),
            key: route.key.clone(),
            message: format!("failed to read S3 body: {error}"),
        })?
    {
        file.write_all(&chunk)
            .await
            .map_err(|error| S3Error::DownloadFailed {
                bucket: route.bucket.clone(),
                key: route.key.clone(),
                message: format!("failed to write to temp file: {error}"),
            })?;
    }

    file.flush()
        .await
        .map_err(|error| S3Error::DownloadFailed {
            bucket: route.bucket.clone(),
            key: route.key.clone(),
            message: format!("failed to flush temp file: {error}"),
        })?;

    Ok(())
}

pub fn content_type_for_path(path: &Path) -> &'static str {
    let extension = path.extension().and_then(|ext| ext.to_str()).unwrap_or("");

    match extension {
        "m3u8" => "application/vnd.apple.mpegurl",
        "m4s" | "mp4" => "video/mp4",
        "ts" => "video/mp2t",
        _ => "application/octet-stream",
    }
}

pub fn build_s3_key(output_prefix: &str, relative_path: &Path) -> Result<String, S3Error> {
    let relative_str = relative_path
        .to_str()
        .ok_or_else(|| S3Error::UploadFailed {
            bucket: String::new(),
            key: String::new(),
            message: format!(
                "path contains non-UTF-8 characters: {}",
                relative_path.display()
            ),
        })?;

    let normalized = relative_str.replace('\\', "/");
    Ok(build_s3_key_from_relative(output_prefix, &normalized))
}

pub fn build_s3_key_from_relative(output_prefix: &str, relative_path: &str) -> String {
    let prefix = output_prefix.trim_end_matches('/');
    let relative_path = relative_path.trim_start_matches('/');

    if prefix.is_empty() {
        relative_path.to_string()
    } else {
        format!("{prefix}/{relative_path}")
    }
}

pub fn discover_hls_files(package_dir: &Path) -> Result<Vec<PathBuf>, S3Error> {
    let mut files = Vec::new();

    let entries = std::fs::read_dir(package_dir).map_err(|error| S3Error::UploadFailed {
        bucket: String::new(),
        key: String::new(),
        message: format!("failed to read package directory: {error}"),
    })?;

    for entry in entries {
        let entry = entry.map_err(|error| S3Error::UploadFailed {
            bucket: String::new(),
            key: String::new(),
            message: format!("failed to read directory entry: {error}"),
        })?;

        let path = entry.path();

        if path.is_dir() {
            let sub_files = discover_hls_files(&path)?;
            files.extend(sub_files);
        } else if path.is_file() {
            files.push(path);
        }
    }

    Ok(files)
}

pub fn relative_path(package_dir: &Path, file_path: &Path) -> Result<PathBuf, S3Error> {
    file_path
        .strip_prefix(package_dir)
        .map(|path| path.to_path_buf())
        .map_err(|error| S3Error::UploadFailed {
            bucket: String::new(),
            key: String::new(),
            message: format!("file path is not under package directory: {error}"),
        })
}

pub async fn upload_hls_package(
    client: &S3Client,
    output_bucket: &str,
    output_prefix: &str,
    package_dir: &Path,
) -> Result<Vec<String>, S3Error> {
    let files = discover_hls_files(package_dir)?;
    let mut uploaded_keys = Vec::new();

    for file_path in files {
        let relative = relative_path(package_dir, &file_path)?;
        let s3_key = build_s3_key(output_prefix, &relative)?;
        let content_type = content_type_for_path(&file_path);

        let body =
            ByteStream::from_path(&file_path)
                .await
                .map_err(|error| S3Error::UploadFailed {
                    bucket: output_bucket.to_string(),
                    key: s3_key.clone(),
                    message: format!("failed to read file for upload: {error}"),
                })?;

        client
            .put_object()
            .bucket(output_bucket)
            .key(&s3_key)
            .body(body)
            .content_type(content_type)
            .send()
            .await
            .map_err(|error| S3Error::UploadFailed {
                bucket: output_bucket.to_string(),
                key: s3_key.clone(),
                message: error.to_string(),
            })?;

        uploaded_keys.push(s3_key);
    }

    Ok(uploaded_keys)
}

pub async fn verify_uploaded_objects(
    client: &S3Client,
    output_bucket: &str,
    output_prefix: &str,
) -> Result<(), S3Error> {
    let required_keys = [
        build_s3_key_from_relative(output_prefix, "master.m3u8"),
        build_s3_key_from_relative(output_prefix, "av1/index.m3u8"),
        build_s3_key_from_relative(output_prefix, "h264/index.m3u8"),
        build_s3_key_from_relative(output_prefix, "av1/init.mp4"),
        build_s3_key_from_relative(output_prefix, "h264/init.mp4"),
    ];

    for key in &required_keys {
        client
            .head_object()
            .bucket(output_bucket)
            .key(key)
            .send()
            .await
            .map_err(|error| S3Error::VerificationFailed {
                bucket: output_bucket.to_string(),
                key: key.clone(),
                message: error.to_string(),
            })?;
    }

    verify_variant_has_segment(
        client,
        output_bucket,
        &build_s3_key_from_relative(output_prefix, "av1/"),
    )
    .await?;
    verify_variant_has_segment(
        client,
        output_bucket,
        &build_s3_key_from_relative(output_prefix, "h264/"),
    )
    .await?;

    Ok(())
}

async fn verify_variant_has_segment(
    client: &S3Client,
    bucket: &str,
    prefix: &str,
) -> Result<(), S3Error> {
    let response = client
        .list_objects_v2()
        .bucket(bucket)
        .prefix(prefix)
        .send()
        .await
        .map_err(|error| S3Error::VerificationFailed {
            bucket: bucket.to_string(),
            key: prefix.to_string(),
            message: format!("failed to list objects: {error}"),
        })?;

    let has_segment = response
        .contents()
        .iter()
        .filter_map(|obj| obj.key())
        .any(|key| key.ends_with(".m4s") || key.ends_with(".ts"));

    if !has_segment {
        return Err(S3Error::VerificationFailed {
            bucket: bucket.to_string(),
            key: prefix.to_string(),
            message: "variant has no segments uploaded".to_string(),
        });
    }

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::TempDir;

    #[test]
    fn parses_valid_s3_uri() {
        let route = S3Route::parse("s3://my-bucket/path/to/file.mp4").unwrap();
        assert_eq!(route.bucket, "my-bucket");
        assert_eq!(route.key, "path/to/file.mp4");
    }

    #[test]
    fn rejects_uri_without_scheme() {
        assert!(S3Route::parse("https://my-bucket/path/file.mp4").is_err());
    }

    #[test]
    fn rejects_uri_without_key() {
        assert!(S3Route::parse("s3://my-bucket").is_err());
    }

    #[test]
    fn rejects_uri_with_empty_bucket() {
        assert!(S3Route::parse("s3:///key").is_err());
    }

    #[test]
    fn rejects_uri_with_empty_key() {
        assert!(S3Route::parse("s3://bucket/").is_err());
    }

    #[test]
    fn allows_matching_bucket_and_prefix() {
        let route = S3Route::parse("s3://raw-bucket/raw/path/input.mp4").unwrap();
        assert!(route.is_allowed("raw-bucket", "raw/"));
    }

    #[test]
    fn rejects_wrong_bucket() {
        let route = S3Route::parse("s3://other-bucket/raw/path/input.mp4").unwrap();
        assert!(!route.is_allowed("raw-bucket", "raw/"));
    }

    #[test]
    fn rejects_wrong_prefix() {
        let route = S3Route::parse("s3://raw-bucket/other/path/input.mp4").unwrap();
        assert!(!route.is_allowed("raw-bucket", "raw/"));
    }

    #[test]
    fn allows_exact_db_route_match() {
        let route = S3Route::parse("s3://raw-bucket/raw/path/input.mp4").unwrap();
        assert!(route.matches_db("raw-bucket", "raw/path/input.mp4"));
    }

    #[test]
    fn rejects_db_bucket_mismatch() {
        let route = S3Route::parse("s3://other-bucket/raw/path/input.mp4").unwrap();
        assert!(!route.matches_db("raw-bucket", "raw/path/input.mp4"));
    }

    #[test]
    fn rejects_db_key_mismatch() {
        let route = S3Route::parse("s3://raw-bucket/raw/path/other.mp4").unwrap();
        assert!(!route.matches_db("raw-bucket", "raw/path/input.mp4"));
    }

    #[test]
    fn allows_empty_prefix_matches_all_keys() {
        let route = S3Route::parse("s3://raw-bucket/anything/file.mp4").unwrap();
        assert!(route.is_allowed("raw-bucket", ""));
    }

    #[test]
    fn content_type_for_m3u8() {
        let path = Path::new("master.m3u8");
        assert_eq!(content_type_for_path(path), "application/vnd.apple.mpegurl");
    }

    #[test]
    fn content_type_for_m4s() {
        let path = Path::new("seg_00000.m4s");
        assert_eq!(content_type_for_path(path), "video/mp4");
    }

    #[test]
    fn content_type_for_ts() {
        let path = Path::new("seg_00000.ts");
        assert_eq!(content_type_for_path(path), "video/mp2t");
    }

    #[test]
    fn content_type_for_mp4() {
        let path = Path::new("init.mp4");
        assert_eq!(content_type_for_path(path), "video/mp4");
    }

    #[test]
    fn content_type_for_unknown() {
        let path = Path::new("file.txt");
        assert_eq!(content_type_for_path(path), "application/octet-stream");
    }

    #[test]
    fn build_s3_key_with_trailing_slash() {
        let relative = Path::new("av1/index.m3u8");
        let key = build_s3_key("hls/job-123/", relative).unwrap();
        assert_eq!(key, "hls/job-123/av1/index.m3u8");
    }

    #[test]
    fn build_s3_key_without_trailing_slash() {
        let relative = Path::new("h264/seg_00000.m4s");
        let key = build_s3_key("hls/job-123", relative).unwrap();
        assert_eq!(key, "hls/job-123/h264/seg_00000.m4s");
    }

    #[test]
    fn build_s3_key_master_playlist() {
        let relative = Path::new("master.m3u8");
        let key = build_s3_key("hls/job-123/", relative).unwrap();
        assert_eq!(key, "hls/job-123/master.m3u8");
    }

    #[test]
    fn build_s3_key_from_relative_handles_empty_prefix() {
        let key = build_s3_key_from_relative("", "master.m3u8");
        assert_eq!(key, "master.m3u8");
    }

    #[test]
    fn build_s3_key_from_relative_normalizes_slashes() {
        let key = build_s3_key_from_relative("hls/job-123/", "/av1/index.m3u8");
        assert_eq!(key, "hls/job-123/av1/index.m3u8");
    }

    #[test]
    fn discover_hls_files_finds_all_files() {
        let temp_dir = TempDir::new().expect("create temp dir");
        let package_dir = temp_dir.path();

        std::fs::write(package_dir.join("master.m3u8"), b"master").expect("write master");
        std::fs::create_dir_all(package_dir.join("av1")).expect("create av1 dir");
        std::fs::write(package_dir.join("av1/index.m3u8"), b"av1 playlist").expect("write av1");
        std::fs::write(package_dir.join("av1/init.mp4"), b"av1 init").expect("write av1 init");
        std::fs::write(package_dir.join("av1/seg_00000.m4s"), b"av1 seg").expect("write av1 seg");
        std::fs::create_dir_all(package_dir.join("h264")).expect("create h264 dir");
        std::fs::write(package_dir.join("h264/index.m3u8"), b"h264 playlist").expect("write h264");
        std::fs::write(package_dir.join("h264/init.mp4"), b"h264 init").expect("write h264 init");
        std::fs::write(package_dir.join("h264/seg_00000.m4s"), b"h264 seg")
            .expect("write h264 seg");

        let files = discover_hls_files(package_dir).expect("discover files");

        assert_eq!(files.len(), 7);
        assert!(files.iter().any(|p| p.ends_with("master.m3u8")));
        assert!(files.iter().any(|p| p.ends_with("av1/index.m3u8")));
        assert!(files.iter().any(|p| p.ends_with("av1/init.mp4")));
        assert!(files.iter().any(|p| p.ends_with("av1/seg_00000.m4s")));
        assert!(files.iter().any(|p| p.ends_with("h264/index.m3u8")));
        assert!(files.iter().any(|p| p.ends_with("h264/init.mp4")));
        assert!(files.iter().any(|p| p.ends_with("h264/seg_00000.m4s")));
    }

    #[test]
    fn relative_path_extracts_correct_relative() {
        let package_dir = Path::new("/tmp/package-job-123");
        let file_path = Path::new("/tmp/package-job-123/av1/index.m3u8");

        let relative = relative_path(package_dir, file_path).expect("relative path");
        assert_eq!(relative, Path::new("av1/index.m3u8"));
    }

    #[test]
    fn relative_path_fails_for_outside_path() {
        let package_dir = Path::new("/tmp/package-job-123");
        let file_path = Path::new("/tmp/other/file.txt");

        let result = relative_path(package_dir, file_path);
        assert!(result.is_err());
    }
}
