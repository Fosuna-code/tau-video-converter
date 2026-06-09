use crate::errors::S3Error;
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

#[cfg(test)]
mod tests {
    use super::*;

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
}
