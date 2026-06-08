create table if not exists video_jobs (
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
    last_error_code text null,
    last_error_stage text null,
    created_at timestamptz not null default now(),
    updated_at timestamptz not null default now(),
    completed_at timestamptz null,
    constraint video_jobs_status_check check (
        status in ('queued', 'processing', 'retry_wait', 'completed', 'failed', 'cancelled')
    ),
    constraint video_jobs_attempt_count_check check (attempt_count >= 0),
    constraint video_jobs_max_attempts_check check (max_attempts > 0),
    constraint video_jobs_hls_object_count_check check (hls_object_count >= 0)
);

create index if not exists video_jobs_claimable_idx
on video_jobs (retry_after, created_at)
where status in ('queued', 'retry_wait');

create index if not exists video_jobs_retry_wait_idx
on video_jobs (retry_after)
where status = 'retry_wait';

create index if not exists video_jobs_locked_until_idx
on video_jobs (locked_until)
where status = 'processing';
