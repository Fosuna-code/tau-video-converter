use crate::errors::RepositoryError;
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sqlx::postgres::PgPoolOptions;
use sqlx::{FromRow, PgPool};
use uuid::Uuid;

pub const STATUS_QUEUED: &str = "queued";
pub const STATUS_PROCESSING: &str = "processing";
pub const STATUS_RETRY_WAIT: &str = "retry_wait";
pub const STATUS_COMPLETED: &str = "completed";
pub const STATUS_FAILED: &str = "failed";
pub const STATUS_CANCELLED: &str = "cancelled";

static MIGRATOR: sqlx::migrate::Migrator = sqlx::migrate!("./migrations");

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, FromRow)]
pub struct VideoJob {
    pub id: Uuid,
    pub status: String,
    pub raw_bucket: String,
    pub raw_key: String,
    pub output_bucket: String,
    pub output_prefix: String,
    pub hls_master_key: Option<String>,
    pub av1_playlist_key: Option<String>,
    pub h264_playlist_key: Option<String>,
    pub hls_object_count: i32,
    pub hls_manifest_json: Option<Value>,
    pub raw_retained_until: Option<DateTime<Utc>>,
    pub attempt_count: i32,
    pub max_attempts: i32,
    pub locked_by: Option<String>,
    pub locked_until: Option<DateTime<Utc>>,
    pub retry_after: Option<DateTime<Utc>>,
    pub last_error: Option<String>,
    pub last_error_code: Option<String>,
    pub last_error_stage: Option<String>,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
    pub completed_at: Option<DateTime<Utc>>,
}

#[derive(Debug, Clone, PartialEq)]
pub enum ClaimJobResult {
    Claimed(VideoJob),
    AlreadyTerminal(VideoJob),
    NotReady(ClaimNotReady),
}

#[derive(Debug, Clone, PartialEq)]
pub struct ClaimNotReady {
    pub job: Option<VideoJob>,
    pub reason: ClaimNotReadyReason,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ClaimNotReadyReason {
    Missing,
    CurrentlyProcessing,
    AttemptBudgetExhausted,
    RetryAfterNotDue,
    NotClaimableStatus(String),
}

#[derive(Debug, Clone)]
pub struct JobErrorMetadata {
    pub message: String,
    pub code: Option<String>,
    pub stage: Option<String>,
}

#[derive(Debug, Clone)]
pub struct HlsCompletionMetadata {
    pub hls_master_key: String,
    pub av1_playlist_key: Option<String>,
    pub h264_playlist_key: Option<String>,
    pub hls_object_count: i32,
    pub hls_manifest_json: Option<Value>,
    pub raw_retained_until: Option<DateTime<Utc>>,
}

#[derive(Clone)]
pub struct VideoJobRepository {
    pool: PgPool,
}

impl VideoJobRepository {
    pub async fn connect(database_url: &str) -> Result<Self, RepositoryError> {
        let pool = PgPoolOptions::new()
            .max_connections(5)
            .connect(database_url)
            .await?;

        Ok(Self { pool })
    }

    pub async fn connect_and_migrate(database_url: &str) -> Result<Self, RepositoryError> {
        let repository = Self::connect(database_url).await?;
        repository.run_migrations().await?;
        Ok(repository)
    }

    pub async fn run_migrations(&self) -> Result<(), RepositoryError> {
        MIGRATOR.run(&self.pool).await?;
        Ok(())
    }

    pub async fn fetch_job(&self, job_id: Uuid) -> Result<Option<VideoJob>, RepositoryError> {
        let job = sqlx::query_as::<_, VideoJob>("select * from video_jobs where id = $1")
            .bind(job_id)
            .fetch_optional(&self.pool)
            .await?;

        Ok(job)
    }

    pub async fn claim_job(
        &self,
        job_id: Uuid,
        worker_id: &str,
        lock_seconds: u64,
    ) -> Result<ClaimJobResult, RepositoryError> {
        let lock_seconds =
            i64::try_from(lock_seconds).map_err(|_| RepositoryError::InvalidLockSeconds {
                seconds: lock_seconds,
            })?;

        let claimed = sqlx::query_as::<_, VideoJob>(
            r#"
            update video_jobs
            set status = 'processing',
                locked_by = $2,
                locked_until = now() + ($3 * interval '1 second'),
                attempt_count = attempt_count + 1,
                updated_at = now()
            where id = $1
              and status in ('queued', 'retry_wait')
              and attempt_count < max_attempts
              and (retry_after is null or retry_after <= now())
            returning *
            "#,
        )
        .bind(job_id)
        .bind(worker_id)
        .bind(lock_seconds)
        .fetch_optional(&self.pool)
        .await?;

        if let Some(job) = claimed {
            return Ok(ClaimJobResult::Claimed(job));
        }

        let job = self.fetch_job(job_id).await?;
        if let Some(job) = job {
            if is_terminal_status(&job.status) {
                Ok(ClaimJobResult::AlreadyTerminal(job))
            } else {
                let reason = claim_not_ready_reason(&job);
                Ok(ClaimJobResult::NotReady(ClaimNotReady {
                    job: Some(job),
                    reason,
                }))
            }
        } else {
            Ok(ClaimJobResult::NotReady(ClaimNotReady {
                job: None,
                reason: ClaimNotReadyReason::Missing,
            }))
        }
    }

    pub async fn mark_failed_terminal(
        &self,
        job_id: Uuid,
        error: JobErrorMetadata,
    ) -> Result<Option<VideoJob>, RepositoryError> {
        let job = sqlx::query_as::<_, VideoJob>(
            r#"
            update video_jobs
            set status = 'failed',
                locked_by = null,
                locked_until = null,
                retry_after = null,
                last_error = $2,
                last_error_code = $3,
                last_error_stage = $4,
                updated_at = now()
            where id = $1
              and status = 'processing'
            returning *
            "#,
        )
        .bind(job_id)
        .bind(error.message)
        .bind(error.code)
        .bind(error.stage)
        .fetch_optional(&self.pool)
        .await?;

        Ok(job)
    }

    pub async fn release_to_retry_wait(
        &self,
        job_id: Uuid,
        retry_after: DateTime<Utc>,
        error: JobErrorMetadata,
    ) -> Result<Option<VideoJob>, RepositoryError> {
        let job = sqlx::query_as::<_, VideoJob>(
            r#"
            update video_jobs
            set status = 'retry_wait',
                locked_by = null,
                locked_until = null,
                retry_after = $2,
                last_error = $3,
                last_error_code = $4,
                last_error_stage = $5,
                updated_at = now()
            where id = $1
              and status = 'processing'
            returning *
            "#,
        )
        .bind(job_id)
        .bind(retry_after)
        .bind(error.message)
        .bind(error.code)
        .bind(error.stage)
        .fetch_optional(&self.pool)
        .await?;

        Ok(job)
    }

    pub async fn mark_cancelled_terminal(
        &self,
        job_id: Uuid,
        reason: Option<&str>,
    ) -> Result<Option<VideoJob>, RepositoryError> {
        let job = sqlx::query_as::<_, VideoJob>(
            r#"
            update video_jobs
            set status = 'cancelled',
                locked_by = null,
                locked_until = null,
                retry_after = null,
                last_error = $2,
                updated_at = now()
            where id = $1
              and status in ('queued', 'retry_wait', 'processing')
            returning *
            "#,
        )
        .bind(job_id)
        .bind(reason)
        .fetch_optional(&self.pool)
        .await?;

        Ok(job)
    }

    pub async fn mark_completed(
        &self,
        job_id: Uuid,
        metadata: HlsCompletionMetadata,
    ) -> Result<Option<VideoJob>, RepositoryError> {
        if metadata.hls_object_count < 0 {
            return Err(RepositoryError::InvalidObjectCount {
                count: metadata.hls_object_count,
            });
        }

        let job = sqlx::query_as::<_, VideoJob>(
            r#"
            update video_jobs
            set status = 'completed',
                hls_master_key = $2,
                av1_playlist_key = $3,
                h264_playlist_key = $4,
                hls_object_count = $5,
                hls_manifest_json = $6,
                raw_retained_until = $7,
                locked_by = null,
                locked_until = null,
                retry_after = null,
                last_error = null,
                last_error_code = null,
                last_error_stage = null,
                updated_at = now(),
                completed_at = now()
            where id = $1
              and status = 'processing'
            returning *
            "#,
        )
        .bind(job_id)
        .bind(metadata.hls_master_key)
        .bind(metadata.av1_playlist_key)
        .bind(metadata.h264_playlist_key)
        .bind(metadata.hls_object_count)
        .bind(metadata.hls_manifest_json)
        .bind(metadata.raw_retained_until)
        .fetch_optional(&self.pool)
        .await?;

        Ok(job)
    }
}

fn is_terminal_status(status: &str) -> bool {
    matches!(status, STATUS_COMPLETED | STATUS_FAILED | STATUS_CANCELLED)
}

fn claim_not_ready_reason(job: &VideoJob) -> ClaimNotReadyReason {
    if job.status == STATUS_PROCESSING {
        return ClaimNotReadyReason::CurrentlyProcessing;
    }

    if job.attempt_count >= job.max_attempts {
        return ClaimNotReadyReason::AttemptBudgetExhausted;
    }

    if job.status == STATUS_RETRY_WAIT
        && job
            .retry_after
            .map(|retry_after| retry_after > Utc::now())
            .unwrap_or(false)
    {
        return ClaimNotReadyReason::RetryAfterNotDue;
    }

    ClaimNotReadyReason::NotClaimableStatus(job.status.clone())
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::Duration;

    async fn repository_or_skip() -> Option<VideoJobRepository> {
        let database_url = std::env::var("DATABASE_URL")
            .ok()
            .filter(|value| !value.trim().is_empty());

        let Some(database_url) = database_url else {
            eprintln!("skipping postgres-backed test because DATABASE_URL is not set");
            return None;
        };

        Some(
            VideoJobRepository::connect_and_migrate(&database_url)
                .await
                .expect("connect to postgres test database and run migrations"),
        )
    }

    async fn insert_job(
        repository: &VideoJobRepository,
        id: Uuid,
        status: &str,
        attempt_count: i32,
        max_attempts: i32,
        retry_after: Option<DateTime<Utc>>,
    ) -> VideoJob {
        sqlx::query_as::<_, VideoJob>(
            r#"
            insert into video_jobs (
                id,
                status,
                raw_bucket,
                raw_key,
                output_bucket,
                output_prefix,
                attempt_count,
                max_attempts,
                retry_after
            )
            values ($1, $2, 'raw-bucket', 'raw/key.mp4', 'output-bucket', $3, $4, $5, $6)
            returning *
            "#,
        )
        .bind(id)
        .bind(status)
        .bind(format!("hls/{id}/"))
        .bind(attempt_count)
        .bind(max_attempts)
        .bind(retry_after)
        .fetch_one(&repository.pool)
        .await
        .expect("insert video job fixture")
    }

    #[tokio::test]
    async fn concurrent_claims_allow_exactly_one_success() {
        let Some(repository) = repository_or_skip().await else {
            return;
        };
        let job_id = Uuid::new_v4();
        insert_job(&repository, job_id, STATUS_QUEUED, 0, 3, None).await;

        let first_repository = repository.clone();
        let second_repository = repository.clone();
        let (first, second) = tokio::join!(
            first_repository.claim_job(job_id, "worker-a", 60),
            second_repository.claim_job(job_id, "worker-b", 60)
        );
        let first = first.expect("first claim result");
        let second = second.expect("second claim result");

        let success_count = [&first, &second]
            .iter()
            .filter(|result| matches!(result, ClaimJobResult::Claimed(_)))
            .count();

        assert_eq!(success_count, 1);
    }

    #[tokio::test]
    async fn terminal_jobs_cannot_be_claimed() {
        let Some(repository) = repository_or_skip().await else {
            return;
        };

        for status in [STATUS_COMPLETED, STATUS_FAILED, STATUS_CANCELLED] {
            let job_id = Uuid::new_v4();
            insert_job(&repository, job_id, status, 0, 3, None).await;

            let result = repository
                .claim_job(job_id, "worker-a", 60)
                .await
                .expect("claim terminal job");

            assert!(matches!(
                result,
                ClaimJobResult::AlreadyTerminal(job) if job.status == status
            ));
        }
    }

    #[tokio::test]
    async fn attempt_budget_prevents_claim() {
        let Some(repository) = repository_or_skip().await else {
            return;
        };
        let job_id = Uuid::new_v4();
        insert_job(&repository, job_id, STATUS_QUEUED, 3, 3, None).await;

        let result = repository
            .claim_job(job_id, "worker-a", 60)
            .await
            .expect("claim attempt-budget job");

        assert!(matches!(
            result,
            ClaimJobResult::NotReady(ClaimNotReady {
                reason: ClaimNotReadyReason::AttemptBudgetExhausted,
                ..
            })
        ));
    }

    #[tokio::test]
    async fn future_retry_after_prevents_claim() {
        let Some(repository) = repository_or_skip().await else {
            return;
        };
        let job_id = Uuid::new_v4();
        insert_job(
            &repository,
            job_id,
            STATUS_RETRY_WAIT,
            0,
            3,
            Some(Utc::now() + Duration::hours(1)),
        )
        .await;

        let result = repository
            .claim_job(job_id, "worker-a", 60)
            .await
            .expect("claim future retry job");

        assert!(matches!(
            result,
            ClaimJobResult::NotReady(ClaimNotReady {
                reason: ClaimNotReadyReason::RetryAfterNotDue,
                ..
            })
        ));
    }

    #[tokio::test]
    async fn due_retry_wait_job_can_be_claimed() {
        let Some(repository) = repository_or_skip().await else {
            return;
        };
        let job_id = Uuid::new_v4();
        insert_job(
            &repository,
            job_id,
            STATUS_RETRY_WAIT,
            0,
            3,
            Some(Utc::now() - Duration::minutes(1)),
        )
        .await;

        let result = repository
            .claim_job(job_id, "worker-a", 60)
            .await
            .expect("claim due retry job");

        assert!(matches!(result, ClaimJobResult::Claimed(_)));
    }

    #[tokio::test]
    async fn successful_claim_increments_attempt_and_stores_lock_fields() {
        let Some(repository) = repository_or_skip().await else {
            return;
        };
        let job_id = Uuid::new_v4();
        insert_job(&repository, job_id, STATUS_QUEUED, 0, 3, None).await;

        let result = repository
            .claim_job(job_id, "worker-a", 60)
            .await
            .expect("claim queued job");

        let ClaimJobResult::Claimed(job) = result else {
            panic!("expected claimed job");
        };

        assert_eq!(job.status, STATUS_PROCESSING);
        assert_eq!(job.attempt_count, 1);
        assert_eq!(job.locked_by.as_deref(), Some("worker-a"));
        assert!(job
            .locked_until
            .is_some_and(|locked_until| locked_until > Utc::now()));
    }
}
