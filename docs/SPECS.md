# SPECS.md: Rust Video Pipeline Worker for VOD HLS

## 1. Goal
Build a Rust service for the video EC2 instance. It consumes jobs from the existing Redis Stream, claims valid work, downloads the raw MP4 from private S3, produces two HLS VOD packages, uploads all playlists and segments to private S3, and reports trusted processing results back to the backend lifecycle.

Required outputs per job:
- HLS master playlist: `<output_prefix>/master.m3u8`
- AV1 HLS variant: `<output_prefix>/av1/index.m3u8` plus init/segments
- H264 fallback HLS variant: `<output_prefix>/h264/index.m3u8` plus init/segments

No monolithic encoded MP4 output is allowed. HLS outputs must be small fetchable objects so abandoned playback does not force downloading a full movie.

## 2. Fixed constraints
- No new infra: no SQS, EventBridge, Lambda, MediaConvert, RDS migration, or new Redis.
- No horizontal/vertical scaling work in this implementation.
- Existing Redis is dispatch only; PostgreSQL is source of truth for job state.
- Tokio channels are allowed only inside this worker process.
- The worker must assume Redis delivery is at-least-once and jobs may be duplicated.
- The raw MP4 must never be deleted by the processor as part of successful processing. Backend/Celery cleanup owns raw retention and deletion.

## 3. Architecture
```text
Backend/App Runner -> MovieAsset/processing job -> Redis Stream video:jobs
Redis Stream -> Video EC2 Rust worker -> S3 raw MP4 -> ffmpeg HLS AV1/H264
HLS objects -> S3 immutable output prefix -> trusted backend readiness callback
```

Redis wakes the worker. PostgreSQL decides whether work is valid, claimed, retryable, completed, failed, or cancelled.

Backend reference alignment:
- The backend domain model owns `MovieAsset.raw_mp4_key`, `MovieAsset.hls_prefix`, `MovieAsset.hls_manifest_key`, `asset_status`, `processing_job_id`, and technical metadata.
- HLS readiness is set only through the trusted processor/backend integration, not by frontend completion.
- A deployment may use one private S3 bucket for both raw input and HLS output. `ALLOWED_RAW_BUCKET` and `OUTPUT_BUCKET` are logical roles and may both equal `AWS_STORAGE_BUCKET_NAME`.
- Concrete S3 prefixes are backend-generated. Example prefixes in this repo are placeholders only.

## 4. Worker responsibilities
- Connect to Redis, PostgreSQL, and S3.
- Ensure the Redis Stream consumer group exists.
- Read jobs with blocking Redis Stream reads.
- Recover stale pending Redis messages at boot.
- Claim a job in PostgreSQL before touching S3.
- Validate the Redis-provided raw MP4 route against DB state and allow-lists.
- Download raw MP4 from S3 to local temp storage.
- Create AV1 HLS VOD package and H264 fallback HLS VOD package using `ffmpeg`.
- Generate one master playlist referencing both variant playlists with correct relative paths.
- Upload every `.m3u8`, init file, and segment object to deterministic S3 keys.
- Report HLS keys, object count, renditions, duration, and codec summaries to the trusted backend finalization path.
- Leave raw MP4 cleanup to backend/Celery retention tasks.
- Retry recoverable failures with bounded attempts.
- Leave all unfinalized work recoverable after process or EC2 restart.

## 5. Non-responsibilities
- No upload endpoint, user auth, frontend work, CDN invalidation, DASH, multi-resolution bitrate ladder, or worker HTTP API unless requested later.
- This service creates exactly one AV1 rendition and one H264 rendition. It does not create 240p/480p/720p/1080p ladders unless explicitly added later.

## 6. Redis Stream contract
Configurable defaults:
```text
REDIS_STREAM=video:jobs
REDIS_GROUP=video-pipeline
REDIS_CONSUMER=video-ec2-1
```

Required Redis fields:
```text
job_id=<uuid>
raw_s3_uri=s3://<bucket>/<key>
event_version=1
```

Rules:
- Redis payloads must stay small: no video bytes, logs, thumbnails, playlist text, or large JSON.
- Validate `job_id` and `raw_s3_uri` before claiming.
- Redis provides the raw route; PostgreSQL must confirm the job exists and the route is expected or allowed.
- If Redis route conflicts with PostgreSQL source fields, fail closed; do not download or delete anything.
- Create group with `XGROUP CREATE <stream> <group> $ MKSTREAM`; tolerate `BUSYGROUP`.
- Read with `XREADGROUP GROUP <group> <consumer> BLOCK 5000 COUNT 1 STREAMS <stream> >`.
- Use `XACK` only after PostgreSQL state has safely advanced.
- On boot, reclaim stale pending messages using `XAUTOCLAIM` or `XPENDING` + `XCLAIM`.

## 7. Backend/PostgreSQL contract
If the existing schema differs, adapt the worker integration while preserving these semantics. The backend reference model is centered on `MovieAsset`; a separate `video_jobs` table is optional implementation detail only if it maps cleanly to the backend lifecycle.

Required backend asset semantics:
```text
MovieAsset.id
MovieAsset.movie_id
MovieAsset.raw_mp4_key
MovieAsset.hls_prefix
MovieAsset.hls_manifest_key
MovieAsset.asset_status
MovieAsset.processing_job_id
MovieAsset.processor_version
MovieAsset.encoding_profile
MovieAsset.duration_seconds
MovieAsset.renditions_json
MovieAsset.video_codec_summary
MovieAsset.audio_codec_summary
MovieAsset.processed_at
MovieAsset.activated_at
MovieAsset.raw_retained_until
MovieAsset.s3_delete_status
```

Expected asset states for the processor integration:
```text
RAW_UPLOADED -> PROCESSING_QUEUED -> PROCESSING
PROCESSING -> HLS_READY
PROCESSING -> RETRY_SCHEDULED
PROCESSING -> PROCESSING_FAILED
PROCESSING|PROCESSING_QUEUED -> CANCEL_REQUESTED -> CANCELLED
```

Rules:
- Claim must be guarded by processing job/asset status and attempt budget so duplicate Redis events cannot process the same attempt twice.
- HLS readiness must be set through a trusted processor callback or equivalently trusted backend write path that validates movie/asset/job relation, expected transition, idempotency, and non-stale attempt.
- Successful processing records `hls_prefix`, `hls_manifest_key`, technical metadata, processing version/profile, and object/rendition metadata.
- Raw MP4 retention is represented by backend policy such as `raw_retained_until`; successful raw deletion is not part of worker finalization.

Legacy worker-job semantics, if kept internally:

Required `video_jobs` semantics:
```sql
id uuid primary key,
status text not null,
raw_bucket text not null,
raw_key text not null,
output_bucket text not null,
output_prefix text not null,
hls_master_key text null,
av1_playlist_key text null,
h264_playlist_key text null,
hls_object_count integer not null default 0,
hls_manifest_json jsonb null,
raw_retained_until timestamptz null,
attempt_count integer not null default 0,
max_attempts integer not null default 3,
locked_by text null,
locked_until timestamptz null,
retry_after timestamptz null,
last_error text null,
created_at timestamptz not null default now(),
updated_at timestamptz not null default now(),
completed_at timestamptz null
```

Statuses: `queued`, `processing`, `retry_wait`, `completed`, `failed`, `cancelled`.

Claim must be guarded, equivalent to:
```sql
update video_jobs
set status='processing', locked_by=$worker_id,
    locked_until=now()+$lock_seconds::interval,
    attempt_count=attempt_count+1, updated_at=now()
where id=$job_id and status in ('queued','retry_wait') and attempt_count < max_attempts
returning *;
```

If claim returns zero rows, inspect status. `completed`, `failed`, or `cancelled` should be `XACK`ed and skipped.

## 8. State machine
```text
queued -> processing
processing -> retry_wait -> queued
processing -> failed
queued|retry_wait|processing -> cancelled
```

Rules:
- `completed`, `failed`, and `cancelled` are terminal for encoding.
- Successful processing must not delete raw MP4. Backend/Celery retention cleanup removes raw objects after the configured successful raw retention period.

## 9. S3 contract
Input:
- Use Redis `raw_s3_uri` as the route to fetch the raw MP4.
- PostgreSQL `raw_bucket/raw_key` must either match that route or explicitly allow it.
- Raw object must be under `ALLOWED_RAW_BUCKET` and `ALLOWED_RAW_PREFIX`.
- Reject routes outside the allow-list without download.

Outputs:
```text
s3://<output_bucket>/<output_prefix>/master.m3u8
s3://<output_bucket>/<output_prefix>/av1/index.m3u8
s3://<output_bucket>/<output_prefix>/av1/init.mp4
s3://<output_bucket>/<output_prefix>/av1/seg_00000.m4s
s3://<output_bucket>/<output_prefix>/h264/index.m3u8
s3://<output_bucket>/<output_prefix>/h264/init.mp4
s3://<output_bucket>/<output_prefix>/h264/seg_00000.m4s
```

Rules:
- Output keys must be deterministic by job ID or DB-provided `output_prefix`.
- Retried uploads may overwrite the same deterministic keys.
- Never use random final output names.
- Master playlist must use relative URIs only, not signed/private S3 URLs.
- Set content type: `.m3u8` = `application/vnd.apple.mpegurl`; `.m4s`/`init.mp4` = `video/mp4`.
- Segments and init files may use long immutable cache headers. Master and variant playlists may also be immutable if output prefixes are versioned per job.
- Output prefixes must be immutable/non-colliding per asset version or processing attempt.
- Report success only after all HLS objects are uploaded, basic presence verification passes, and the trusted backend finalization path durably records the master/variant keys.
- Do not delete raw MP4 on success; backend/Celery cleanup owns raw retention.

## 10. HLS encoding contract
Use external `ffmpeg`; invoke through Rust async process management.

Default H264 HLS VOD shape:
```text
ffmpeg -y -i input.mp4 -c:v libx264 -preset veryfast -crf 23 -pix_fmt yuv420p \
  -c:a aac -b:a 128k -f hls -hls_time 6 -hls_playlist_type vod \
  -hls_segment_type fmp4 -hls_fmp4_init_filename init.mp4 \
  -hls_segment_filename h264/seg_%05d.m4s h264/index.m3u8
```

Default AV1 HLS VOD shape:
```text
ffmpeg -y -i input.mp4 -c:v libsvtav1 -preset 8 -crf 35 -pix_fmt yuv420p10le \
  -c:a aac -b:a 128k -f hls -hls_time 6 -hls_playlist_type vod \
  -hls_segment_type fmp4 -hls_fmp4_init_filename init.mp4 \
  -hls_segment_filename av1/seg_%05d.m4s av1/index.m3u8
```

Master playlist:
- Generate `master.m3u8` after both variant playlists exist.
- Reference `av1/index.m3u8` and `h264/index.m3u8` with `#EXT-X-STREAM-INF` entries.
- Include `BANDWIDTH`, `RESOLUTION` when known, and `CODECS` attributes.
- `CODECS` may be derived by `ffprobe` or supplied by config; do not omit it.

Rules:
- `ffmpeg` path, encoder, CRF, preset, audio bitrate, segment length, and output names must be configurable.
- If `libsvtav1` or configured AV1 encoder is unavailable, readiness fails; do not silently skip AV1.
- Encoding may be sequential; default job concurrency is `1`.
- Validate local playlists before upload: every referenced init file and segment must exist.
- Capture stderr for diagnostics, but cap retained error bytes.
- Kill child processes on shutdown or timeout.

## 11. Rust project scope
Single binary: `video-worker`.

Suggested modules: `main.rs`, `config.rs`, `redis_queue.rs`, `repo.rs`, `s3_store.rs`, `encoder.rs`, `hls.rs`, `worker.rs`, `errors.rs`, `telemetry.rs`.

Required behavior:
- Tokio multi-thread runtime.
- Bounded internal Tokio channel between Redis receiver and processor.
- Processor concurrency defaults to `1`.
- Graceful SIGTERM/SIGINT: stop reads, kill active ffmpeg child, leave DB lock to expire.
- Health/check mode: `video-worker --check` validates config, DB, Redis, S3 access, `ffmpeg`, `ffprobe`, `libx264`, HLS muxing, and configured AV1 encoder.

## 12. Rust dependencies
Use current compatible crate versions and commit `Cargo.lock`.

```toml
[dependencies]
tokio = { version = "1", features = ["rt-multi-thread", "macros", "process", "signal", "sync", "time", "fs", "io-util"] }
redis = { version = "1", features = ["tokio-comp", "connection-manager", "streams", "uuid"] }
sqlx = { version = "0.8", features = ["runtime-tokio", "tls-rustls", "postgres", "uuid", "chrono", "macros"] }
aws-config = { version = "1", features = ["behavior-version-latest"] }
aws-sdk-s3 = "1"
serde = { version = "1", features = ["derive"] }
serde_json = "1"
uuid = { version = "1", features = ["serde", "v4"] }
chrono = { version = "0.4", features = ["serde"] }
tracing = "0.1"
tracing-subscriber = { version = "0.3", features = ["env-filter", "json"] }
thiserror = "2"
anyhow = "1"
tempfile = "3"
walkdir = "2"
url = "2"
bytes = "1"
```

Avoid web frameworks unless a local health endpoint is explicitly requested.

## 13. Configuration
Required env:
```text
DATABASE_URL, REDIS_URL, WORKER_ID, ALLOWED_RAW_PREFIX, OUTPUT_PREFIX_BASE, WORK_DIR,
AWS_REGION or AWS_S3_REGION_NAME,
ALLOWED_RAW_BUCKET/OUTPUT_BUCKET or AWS_STORAGE_BUCKET_NAME
```

Optional env:
```text
REDIS_STREAM=video:jobs, REDIS_GROUP=video-pipeline, REDIS_CONSUMER=video-ec2-1,
MAX_CONCURRENT_JOBS=1, JOB_LOCK_SECONDS=7200, HEARTBEAT_SECONDS=30,
RETRY_BASE_SECONDS=60, RETRY_MAX_SECONDS=3600,
FFMPEG_PATH=ffmpeg, FFPROBE_PATH=ffprobe,
H264_CRF=23, H264_PRESET=veryfast,
AV1_ENCODER=libsvtav1, AV1_CRF=35, AV1_PRESET=8,
HLS_SEGMENT_SECONDS=6, HLS_SEGMENT_TYPE=fmp4,
MAX_FFMPEG_ERROR_BYTES=16384, MIN_FREE_DISK_MB=2048
```

Fail fast on missing required config.

## 14. Milestones
### M0: EC2 bootstrap
Install ffmpeg with `libx264`, HLS muxer, fMP4 segment support, and configured AV1 encoder support; create restricted work directory; attach least-privilege S3 IAM role; add systemd unit. Acceptance: `video-worker --check` passes.
### M1: DB contract
Add/adapt guarded claim state against the backend processing job/MovieAsset lifecycle, or an internal `video_jobs` table that maps to it. Acceptance: tests prove duplicate claim is impossible.
### M2: Redis consumer
Create group, implement blocking reads, pending recovery, and safe `XACK`. Acceptance: synthetic job is consumed but not acknowledged before DB advancement.
### M3: S3 download
Parse Redis S3 URI, enforce allow-list, confirm DB route, stream raw object to temp file, validate with ffprobe. Acceptance: missing/disallowed input never downloads, mutates, or deletes raw objects.

> **M3 implementation note (placeholder):** S3 raw input parsing, allow-list enforcement before DB mutation, DB route confirmation after claim, async S3 download to WORK_DIR temp file, and ffprobe validation are implemented. After successful validation, Redis is XACK'd and the job remains in `processing` as a temporary placeholder until M4 (HLS encode) and M5 (upload/finalize) are complete. HLS encoding, upload/finalize, retry scheduling, and raw deletion are not implemented in this milestone.
### M4: HLS encode/package
Implement sequential H264 and AV1 HLS VOD packaging using ffmpeg, validate playlists, and generate master playlist. Acceptance: fixture MP4 creates both variants, master references both, and no full-length output MP4 is produced.
### M5: Upload/finalize/retain
Upload all HLS objects, verify required objects, then report HLS prefix, manifest key, object/rendition metadata, duration, and codec summaries through the trusted backend finalization path. Acceptance: backend marks the asset HLS-ready only after verified HLS output is recorded, and raw MP4 remains for backend retention cleanup.
### M6: Retry/recovery
Implement retry classifier, exponential backoff, due-job requeue scanner, terminal-state reconciliation, and stale lock recovery. Acceptance: killing worker mid-encode eventually retries safely.
### M7: Observability/ops
JSON logs include `job_id`, `attempt`, `stage`, `status`; log counters/timings for consumed, encoded, uploaded, finalized, failed, and retried. Acceptance: operator can identify current job, queue age, output prefix, and last error.

## 15. Red routes: must implement and test
1. Redis unavailable at boot: reconnect with backoff; no panic loop.
2. Redis message missing `job_id`: log, `XACK`, skip.
3. Redis message missing/invalid `raw_s3_uri`: mark failed if job exists; `XACK`.
4. DB unavailable after Redis read: do not `XACK`; leave pending.
5. Claim returns completed/failed/cancelled: `XACK`, skip.
6. Claim returns an already ready/terminal asset: do not encode; `XACK` and skip.
7. Raw S3 object missing: retry or fail by attempt budget; never delete.
8. Raw route outside allow-list or DB mismatch: fail closed; never download.
9. Disk below threshold: move to `retry_wait`; no download.
10. ffmpeg, HLS muxer, or codec missing: readiness fails; do not consume.
11. H264 HLS succeeds locally but AV1 HLS fails: no final DB state; raw retained.
12. AV1 HLS succeeds locally but H264 HLS fails: no final DB state; raw retained.
13. Local playlist references missing segment/init file: fail before upload; raw retained.
14. HLS object upload fails mid-package: keep raw, `retry_wait`, overwrite deterministic keys on retry.
15. DB update fails after HLS upload: keep raw; retry may verify/overwrite HLS objects.
16. Backend finalization callback/write fails after HLS upload: keep raw; retry may verify/overwrite deterministic HLS objects.
17. Backend/Celery raw cleanup is out of processor scope and must not affect processing completion.
18. SIGTERM during encode: kill child, stop reads, recover by lock expiry.
19. Crash after Redis read before `XACK`: pending recovery reclaims safely.
20. Duplicate Redis event: DB claim prevents duplicate processing.
21. Job cancelled before claim: `XACK`, skip.
22. Job cancelled during processing: finish current atomic stage, then follow cancellation policy; never delete raw from the processor.
23. Temp cleanup fails: log warning; do not revert completed job to failed.
24. Master playlist points to absolute S3/private URLs: reject before upload.
25. Segment count is zero for either variant: fail before upload; raw retained.
