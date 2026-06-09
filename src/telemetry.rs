use std::time::{SystemTime, UNIX_EPOCH};
use tracing_subscriber::fmt;
use tracing_subscriber::prelude::*;
use tracing_subscriber::EnvFilter;

pub fn init_json_tracing() {
    let filter = EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info"));

    tracing_subscriber::registry()
        .with(filter)
        .with(fmt::layer().json().flatten_event(true))
        .init();
}

pub fn parse_stream_id_timestamp_ms(message_id: &str) -> Option<u64> {
    let timestamp_part = message_id.split('-').next()?;
    timestamp_part.parse::<u64>().ok()
}

pub fn queue_age_ms(message_id: &str) -> Option<u64> {
    let timestamp_ms = parse_stream_id_timestamp_ms(message_id)?;
    let now_ms = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .ok()?
        .as_millis() as u64;
    Some(now_ms.saturating_sub(timestamp_ms))
}

pub fn duration_ms_field(duration: &std::time::Duration) -> u64 {
    duration.as_millis() as u64
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_stream_id_timestamp_ms() {
        assert_eq!(
            parse_stream_id_timestamp_ms("1700000000000-0"),
            Some(1_700_000_000_000)
        );
        assert_eq!(
            parse_stream_id_timestamp_ms("1700000000000-5"),
            Some(1_700_000_000_000)
        );
        assert_eq!(parse_stream_id_timestamp_ms("0-0"), Some(0));
    }

    #[test]
    fn returns_none_for_invalid_stream_id() {
        assert_eq!(parse_stream_id_timestamp_ms(""), None);
        assert_eq!(parse_stream_id_timestamp_ms("abc-0"), None);
        assert_eq!(parse_stream_id_timestamp_ms("not-a-stream-id"), None);
    }

    #[test]
    fn queue_age_returns_some_for_recent_id() {
        let now_ms = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_millis() as u64;
        let recent_id = format!("{}-0", now_ms.saturating_sub(500));
        let age = queue_age_ms(&recent_id).expect("should compute age");
        assert!(age >= 400 && age <= 2000, "age was {age}");
    }

    #[test]
    fn queue_age_returns_none_for_invalid_id() {
        assert_eq!(queue_age_ms("invalid"), None);
    }

    #[test]
    fn duration_ms_field_converts_correctly() {
        assert_eq!(
            duration_ms_field(&std::time::Duration::from_millis(1234)),
            1234
        );
        assert_eq!(duration_ms_field(&std::time::Duration::from_secs(2)), 2000);
        assert_eq!(duration_ms_field(&std::time::Duration::ZERO), 0);
    }
}
