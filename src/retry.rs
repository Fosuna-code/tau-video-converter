use crate::repo::VideoJob;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RetryDecision {
    Recoverable,
    Permanent,
}

pub fn classify_error(error_code: Option<&str>) -> RetryDecision {
    match error_code {
        Some(code) => match code {
            "ROUTE_MISMATCH"
            | "FFPROBE_VALIDATION_FAILED"
            | "INVALID_PAYLOAD"
            | "ROUTE_NOT_ALLOWED" => RetryDecision::Permanent,
            _ => RetryDecision::Recoverable,
        },
        None => RetryDecision::Recoverable,
    }
}

pub fn compute_backoff_seconds(attempt_count: i32, base_seconds: u64, max_seconds: u64) -> u64 {
    let attempts = (attempt_count.max(1)) as u32;
    let shift = attempts.saturating_sub(1).min(30);
    let multiplier = 1u64.checked_shl(shift).unwrap_or(u64::MAX);
    let delay = base_seconds.saturating_mul(multiplier);
    delay.min(max_seconds)
}

pub fn decide_retry(job: &VideoJob, error_code: Option<&str>) -> RetryDecision {
    decide_retry_for_attempt(job.attempt_count, job.max_attempts, error_code)
}

pub fn decide_retry_for_attempt(
    attempt_count: i32,
    max_attempts: i32,
    error_code: Option<&str>,
) -> RetryDecision {
    if attempt_count >= max_attempts {
        return RetryDecision::Permanent;
    }

    classify_error(error_code)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn classifies_route_mismatch_as_permanent() {
        assert_eq!(
            classify_error(Some("ROUTE_MISMATCH")),
            RetryDecision::Permanent
        );
    }

    #[test]
    fn classifies_ffprobe_validation_as_permanent() {
        assert_eq!(
            classify_error(Some("FFPROBE_VALIDATION_FAILED")),
            RetryDecision::Permanent
        );
    }

    #[test]
    fn classifies_invalid_payload_as_permanent() {
        assert_eq!(
            classify_error(Some("INVALID_PAYLOAD")),
            RetryDecision::Permanent
        );
    }

    #[test]
    fn classifies_route_not_allowed_as_permanent() {
        assert_eq!(
            classify_error(Some("ROUTE_NOT_ALLOWED")),
            RetryDecision::Permanent
        );
    }

    #[test]
    fn classifies_s3_download_as_recoverable() {
        assert_eq!(
            classify_error(Some("S3_DOWNLOAD_FAILED")),
            RetryDecision::Recoverable
        );
    }

    #[test]
    fn classifies_encode_failure_as_recoverable() {
        assert_eq!(
            classify_error(Some("H264_ENCODE_FAILED")),
            RetryDecision::Recoverable
        );
        assert_eq!(
            classify_error(Some("AV1_ENCODE_FAILED")),
            RetryDecision::Recoverable
        );
    }

    #[test]
    fn classifies_upload_failure_as_recoverable() {
        assert_eq!(
            classify_error(Some("S3_UPLOAD_FAILED")),
            RetryDecision::Recoverable
        );
    }

    #[test]
    fn classifies_none_as_recoverable() {
        assert_eq!(classify_error(None), RetryDecision::Recoverable);
    }

    #[test]
    fn classifies_unknown_code_as_recoverable() {
        assert_eq!(
            classify_error(Some("SOMETHING_UNKNOWN")),
            RetryDecision::Recoverable
        );
    }

    #[test]
    fn exhausted_attempt_budget_is_permanent() {
        assert_eq!(
            decide_retry_for_attempt(3, 3, Some("S3_UPLOAD_FAILED")),
            RetryDecision::Permanent
        );
    }

    #[test]
    fn recoverable_error_stays_recoverable_when_budget_remains() {
        assert_eq!(
            decide_retry_for_attempt(2, 3, Some("S3_UPLOAD_FAILED")),
            RetryDecision::Recoverable
        );
    }

    #[test]
    fn backoff_first_attempt_is_base() {
        assert_eq!(compute_backoff_seconds(1, 60, 3600), 60);
    }

    #[test]
    fn backoff_doubles_each_attempt() {
        assert_eq!(compute_backoff_seconds(2, 60, 3600), 120);
        assert_eq!(compute_backoff_seconds(3, 60, 3600), 240);
        assert_eq!(compute_backoff_seconds(4, 60, 3600), 480);
    }

    #[test]
    fn backoff_caps_at_max_seconds() {
        assert_eq!(compute_backoff_seconds(10, 60, 3600), 3600);
        assert_eq!(compute_backoff_seconds(20, 60, 3600), 3600);
    }

    #[test]
    fn backoff_zero_attempt_treated_as_first() {
        assert_eq!(compute_backoff_seconds(0, 60, 3600), 60);
    }

    #[test]
    fn backoff_with_small_max() {
        assert_eq!(compute_backoff_seconds(1, 60, 90), 60);
        assert_eq!(compute_backoff_seconds(2, 60, 90), 90);
    }

    #[test]
    fn backoff_with_base_one() {
        assert_eq!(compute_backoff_seconds(1, 1, 3600), 1);
        assert_eq!(compute_backoff_seconds(5, 1, 3600), 16);
    }
}
