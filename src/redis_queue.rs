use crate::errors::RedisQueueError;
use redis::aio::MultiplexedConnection;
use redis::streams::{StreamAutoClaimReply, StreamId, StreamReadReply};
use redis::{RedisError, RedisResult, Value};
use std::collections::HashMap;
use thiserror::Error;
use uuid::Uuid;

const READ_BLOCK_MS: usize = 5_000;
const READ_COUNT: usize = 1;
const PENDING_BATCH_SIZE: usize = 100;
const PENDING_START: &str = "0-0";
const PENDING_DONE: &str = "0-0";

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RedisStreamMessage {
    pub message_id: String,
    pub fields: HashMap<String, String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RedisJobPayload {
    pub message_id: String,
    pub job_id: Uuid,
    pub raw_s3_uri: String,
    pub event_version: u32,
}

#[derive(Debug, Clone, Error, PartialEq, Eq)]
pub enum RedisPayloadError {
    #[error("missing Redis field: {field}")]
    MissingField { field: &'static str },
    #[error("invalid Redis job_id {value:?}: {message}")]
    InvalidJobId { value: String, message: String },
    #[error("invalid Redis raw_s3_uri {value:?}")]
    InvalidRawS3Uri { value: String },
    #[error("invalid Redis event_version {value:?}: expected 1")]
    InvalidEventVersion { value: String },
}

pub struct RedisQueue {
    redis_url: String,
    connection: MultiplexedConnection,
    stream: String,
    group: String,
    consumer: String,
}

impl RedisQueue {
    pub async fn connect(
        redis_url: &str,
        stream: impl Into<String>,
        group: impl Into<String>,
        consumer: impl Into<String>,
    ) -> Result<Self, RedisQueueError> {
        let client = redis::Client::open(redis_url)?;
        let connection = client.get_multiplexed_async_connection().await?;

        Ok(Self {
            redis_url: redis_url.to_string(),
            connection,
            stream: stream.into(),
            group: group.into(),
            consumer: consumer.into(),
        })
    }

    pub async fn reconnect(&mut self) -> Result<(), RedisQueueError> {
        let client = redis::Client::open(self.redis_url.as_str())?;
        self.connection = client.get_multiplexed_async_connection().await?;
        Ok(())
    }

    pub async fn ensure_group(&mut self) -> Result<(), RedisQueueError> {
        let result: RedisResult<()> = redis::cmd("XGROUP")
            .arg("CREATE")
            .arg(&self.stream)
            .arg(&self.group)
            .arg("$")
            .arg("MKSTREAM")
            .query_async(&mut self.connection)
            .await;

        match result {
            Ok(()) => Ok(()),
            Err(error) if is_busygroup(&error) => Ok(()),
            Err(error) => Err(error.into()),
        }
    }

    pub async fn read_new(&mut self) -> Result<Vec<RedisStreamMessage>, RedisQueueError> {
        let result: RedisResult<Option<StreamReadReply>> = redis::cmd("XREADGROUP")
            .arg("GROUP")
            .arg(&self.group)
            .arg(&self.consumer)
            .arg("BLOCK")
            .arg(READ_BLOCK_MS)
            .arg("COUNT")
            .arg(READ_COUNT)
            .arg("STREAMS")
            .arg(&self.stream)
            .arg(">")
            .query_async(&mut self.connection)
            .await;

        let reply = match result {
            Ok(reply) => reply,
            Err(error) if error.is_timeout() => {
                return Err(RedisQueueError::Timeout {
                    operation: "XREADGROUP",
                })
            }
            Err(error) => return Err(error.into()),
        };

        Ok(reply
            .map(|reply| stream_read_reply_to_messages(reply, &self.stream))
            .unwrap_or_default())
    }

    pub async fn recover_pending(&mut self) -> Result<Vec<RedisStreamMessage>, RedisQueueError> {
        self.recover_pending_with_min_idle(0, PENDING_BATCH_SIZE)
            .await
    }

    pub async fn recover_pending_with_min_idle(
        &mut self,
        min_idle_ms: usize,
        count: usize,
    ) -> Result<Vec<RedisStreamMessage>, RedisQueueError> {
        let mut start = PENDING_START.to_string();
        let mut messages = Vec::new();

        loop {
            let result: RedisResult<StreamAutoClaimReply> = redis::cmd("XAUTOCLAIM")
                .arg(&self.stream)
                .arg(&self.group)
                .arg(&self.consumer)
                .arg(min_idle_ms)
                .arg(&start)
                .arg("COUNT")
                .arg(count)
                .query_async(&mut self.connection)
                .await;

            let reply = match result {
                Ok(reply) => reply,
                Err(error) if error.is_timeout() => {
                    return Err(RedisQueueError::Timeout {
                        operation: "XAUTOCLAIM",
                    })
                }
                Err(error) => return Err(error.into()),
            };

            messages.extend(
                reply
                    .claimed
                    .into_iter()
                    .map(stream_id_to_message)
                    .collect::<Vec<_>>(),
            );

            if reply.next_stream_id == PENDING_DONE {
                break;
            }

            start = reply.next_stream_id;
        }

        Ok(messages)
    }

    pub async fn ack(&mut self, message_id: &str) -> Result<(), RedisQueueError> {
        let _: usize = redis::cmd("XACK")
            .arg(&self.stream)
            .arg(&self.group)
            .arg(message_id)
            .query_async(&mut self.connection)
            .await?;

        Ok(())
    }

    pub async fn enqueue_job(
        &mut self,
        job_id: Uuid,
        raw_s3_uri: &str,
    ) -> Result<String, RedisQueueError> {
        let message_id: String = redis::cmd("XADD")
            .arg(&self.stream)
            .arg("*")
            .arg("job_id")
            .arg(job_id.to_string())
            .arg("raw_s3_uri")
            .arg(raw_s3_uri)
            .arg("event_version")
            .arg("1")
            .query_async(&mut self.connection)
            .await?;

        Ok(message_id)
    }
}

pub fn parse_job_payload(
    message: &RedisStreamMessage,
) -> Result<RedisJobPayload, RedisPayloadError> {
    let job_id_value = required_field(&message.fields, "job_id")?;
    let job_id =
        Uuid::parse_str(job_id_value).map_err(|error| RedisPayloadError::InvalidJobId {
            value: job_id_value.to_string(),
            message: error.to_string(),
        })?;

    let raw_s3_uri = required_field(&message.fields, "raw_s3_uri")?.to_string();
    if !is_valid_s3_uri(&raw_s3_uri) {
        return Err(RedisPayloadError::InvalidRawS3Uri { value: raw_s3_uri });
    }

    let event_version_value = required_field(&message.fields, "event_version")?;
    let event_version = event_version_value
        .parse::<u32>()
        .ok()
        .filter(|version| *version == 1)
        .ok_or_else(|| RedisPayloadError::InvalidEventVersion {
            value: event_version_value.to_string(),
        })?;

    Ok(RedisJobPayload {
        message_id: message.message_id.clone(),
        job_id,
        raw_s3_uri,
        event_version,
    })
}

fn stream_read_reply_to_messages(
    reply: StreamReadReply,
    expected_stream: &str,
) -> Vec<RedisStreamMessage> {
    reply
        .keys
        .into_iter()
        .filter(|key| key.key == expected_stream)
        .flat_map(|key| key.ids.into_iter().map(stream_id_to_message))
        .collect()
}

fn stream_id_to_message(stream_id: StreamId) -> RedisStreamMessage {
    let fields = stream_id
        .map
        .into_iter()
        .filter_map(|(field, value)| redis_value_to_string(&value).map(|value| (field, value)))
        .collect();

    RedisStreamMessage {
        message_id: stream_id.id,
        fields,
    }
}

fn required_field<'a>(
    fields: &'a HashMap<String, String>,
    field: &'static str,
) -> Result<&'a str, RedisPayloadError> {
    fields
        .get(field)
        .map(String::as_str)
        .filter(|value| !value.trim().is_empty())
        .ok_or(RedisPayloadError::MissingField { field })
}

fn redis_value_to_string(value: &Value) -> Option<String> {
    redis::from_redis_value::<String>(value.clone()).ok()
}

fn is_valid_s3_uri(uri: &str) -> bool {
    let Some(rest) = uri.strip_prefix("s3://") else {
        return false;
    };

    let Some((bucket, key)) = rest.split_once('/') else {
        return false;
    };

    !bucket.is_empty() && !key.is_empty()
}

fn is_busygroup(error: &RedisError) -> bool {
    error.to_string().contains("BUSYGROUP")
}

pub fn is_reconnectable_timeout(error: &RedisQueueError) -> bool {
    matches!(error, RedisQueueError::Timeout { .. })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn message(fields: &[(&str, &str)]) -> RedisStreamMessage {
        RedisStreamMessage {
            message_id: "1-0".to_string(),
            fields: fields
                .iter()
                .map(|(field, value)| (field.to_string(), value.to_string()))
                .collect(),
        }
    }

    #[test]
    fn timeout_errors_are_reconnectable() {
        let error = RedisQueueError::Timeout {
            operation: "XREADGROUP",
        };

        assert!(is_reconnectable_timeout(&error));
    }

    #[test]
    fn generic_redis_errors_are_not_reconnectable_timeouts() {
        let error = RedisQueueError::Redis(redis::RedisError::from((
            redis::ErrorKind::AuthenticationFailed,
            "authentication failed",
        )));

        assert!(!is_reconnectable_timeout(&error));
    }

    #[test]
    fn parses_valid_job_payload() {
        let job_id = Uuid::new_v4();
        let payload = parse_job_payload(&message(&[
            ("job_id", &job_id.to_string()),
            ("raw_s3_uri", "s3://raw-bucket/path/input.mp4"),
            ("event_version", "1"),
        ]))
        .expect("valid payload");

        assert_eq!(payload.message_id, "1-0");
        assert_eq!(payload.job_id, job_id);
        assert_eq!(payload.raw_s3_uri, "s3://raw-bucket/path/input.mp4");
        assert_eq!(payload.event_version, 1);
    }

    #[test]
    fn rejects_missing_job_id() {
        let error = parse_job_payload(&message(&[
            ("raw_s3_uri", "s3://raw-bucket/path/input.mp4"),
            ("event_version", "1"),
        ]))
        .expect_err("missing job id");

        assert_eq!(error, RedisPayloadError::MissingField { field: "job_id" });
    }

    #[test]
    fn rejects_invalid_job_id() {
        let error = parse_job_payload(&message(&[
            ("job_id", "not-a-uuid"),
            ("raw_s3_uri", "s3://raw-bucket/path/input.mp4"),
            ("event_version", "1"),
        ]))
        .expect_err("invalid job id");

        assert!(matches!(error, RedisPayloadError::InvalidJobId { .. }));
    }

    #[test]
    fn rejects_invalid_raw_s3_uri() {
        let error = parse_job_payload(&message(&[
            ("job_id", &Uuid::new_v4().to_string()),
            ("raw_s3_uri", "https://example.com/input.mp4"),
            ("event_version", "1"),
        ]))
        .expect_err("invalid raw uri");

        assert!(matches!(error, RedisPayloadError::InvalidRawS3Uri { .. }));
    }

    #[test]
    fn rejects_unsupported_event_version() {
        let error = parse_job_payload(&message(&[
            ("job_id", &Uuid::new_v4().to_string()),
            ("raw_s3_uri", "s3://raw-bucket/path/input.mp4"),
            ("event_version", "2"),
        ]))
        .expect_err("unsupported version");

        assert_eq!(
            error,
            RedisPayloadError::InvalidEventVersion {
                value: "2".to_string()
            }
        );
    }

    async fn redis_queue_or_skip(consumer: &str) -> Option<RedisQueue> {
        let redis_url = std::env::var("REDIS_URL")
            .ok()
            .filter(|value| !value.trim().is_empty());

        let Some(redis_url) = redis_url else {
            eprintln!("skipping redis-backed test because REDIS_URL is not set");
            return None;
        };

        let stream = format!("test:video:jobs:{}", Uuid::new_v4());
        let group = format!("test-video-pipeline-{}", Uuid::new_v4());
        Some(
            RedisQueue::connect(&redis_url, stream, group, consumer)
                .await
                .expect("connect to redis test database"),
        )
    }

    async fn xadd(queue: &mut RedisQueue, job_id: Uuid) -> String {
        redis::cmd("XADD")
            .arg(&queue.stream)
            .arg("*")
            .arg("job_id")
            .arg(job_id.to_string())
            .arg("raw_s3_uri")
            .arg("s3://raw-bucket/path/input.mp4")
            .arg("event_version")
            .arg("1")
            .query_async(&mut queue.connection)
            .await
            .expect("xadd test message")
    }

    #[tokio::test]
    async fn ensure_group_is_idempotent_when_redis_is_available() {
        let Some(mut queue) = redis_queue_or_skip("consumer-a").await else {
            return;
        };

        queue.ensure_group().await.expect("create group");
        queue.ensure_group().await.expect("reuse existing group");
    }

    #[tokio::test]
    async fn reads_and_acks_synthetic_message_when_redis_is_available() {
        let Some(mut queue) = redis_queue_or_skip("consumer-a").await else {
            return;
        };
        queue.ensure_group().await.expect("create group");

        let job_id = Uuid::new_v4();
        let message_id = xadd(&mut queue, job_id).await;

        let messages = queue.read_new().await.expect("read message");
        assert_eq!(messages.len(), 1);
        assert_eq!(messages[0].message_id, message_id);
        assert_eq!(
            parse_job_payload(&messages[0])
                .expect("parse message")
                .job_id,
            job_id
        );

        queue.ack(&message_id).await.expect("ack message");
    }

    #[tokio::test]
    async fn reads_after_idle_poll_and_reconnect_when_redis_is_available() {
        let Some(mut queue) = redis_queue_or_skip("consumer-a").await else {
            return;
        };
        queue.ensure_group().await.expect("create group");

        let empty_messages = queue.read_new().await.expect("idle read");
        assert!(empty_messages.is_empty());

        queue.reconnect().await.expect("reconnect");
        queue
            .ensure_group()
            .await
            .expect("reuse group after reconnect");

        let job_id = Uuid::new_v4();
        let message_id = xadd(&mut queue, job_id).await;

        let messages = queue.read_new().await.expect("read after reconnect");
        assert_eq!(messages.len(), 1);
        assert_eq!(messages[0].message_id, message_id);

        queue.ack(&message_id).await.expect("ack message");
    }

    #[tokio::test]
    async fn pending_recovery_still_recovers_after_reconnect_when_redis_is_available() {
        let Some(mut original_queue) = redis_queue_or_skip("consumer-a").await else {
            return;
        };
        original_queue.ensure_group().await.expect("create group");

        let redis_url = std::env::var("REDIS_URL").expect("redis url from fixture");
        let stream = original_queue.stream.clone();
        let group = original_queue.group.clone();

        let job_id = Uuid::new_v4();
        let message_id = xadd(&mut original_queue, job_id).await;

        let messages = original_queue.read_new().await.expect("read message");
        assert_eq!(messages.len(), 1);

        let mut recovery_queue = RedisQueue::connect(&redis_url, stream, group, "consumer-b")
            .await
            .expect("connect recovery consumer");
        recovery_queue
            .reconnect()
            .await
            .expect("reconnect recovery");
        let recovered = recovery_queue
            .recover_pending_with_min_idle(0, 10)
            .await
            .expect("recover pending message after reconnect");

        assert_eq!(recovered.len(), 1);
        assert_eq!(recovered[0].message_id, message_id);

        recovery_queue
            .ack(&message_id)
            .await
            .expect("ack recovered");
    }

    #[tokio::test]
    async fn recovers_pending_message_when_redis_is_available() {
        let Some(mut original_queue) = redis_queue_or_skip("consumer-a").await else {
            return;
        };
        original_queue.ensure_group().await.expect("create group");

        let redis_url = std::env::var("REDIS_URL").expect("redis url from fixture");
        let stream = original_queue.stream.clone();
        let group = original_queue.group.clone();

        let job_id = Uuid::new_v4();
        let message_id = xadd(&mut original_queue, job_id).await;

        let messages = original_queue.read_new().await.expect("read message");
        assert_eq!(messages.len(), 1);

        let mut recovery_queue = RedisQueue::connect(&redis_url, stream, group, "consumer-b")
            .await
            .expect("connect recovery consumer");
        let recovered = recovery_queue
            .recover_pending_with_min_idle(0, 10)
            .await
            .expect("recover pending message");

        assert_eq!(recovered.len(), 1);
        assert_eq!(recovered[0].message_id, message_id);
        assert_eq!(
            parse_job_payload(&recovered[0])
                .expect("parse recovered message")
                .job_id,
            job_id
        );

        recovery_queue
            .ack(&message_id)
            .await
            .expect("ack recovered");
    }
}
