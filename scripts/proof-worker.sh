#!/usr/bin/env bash
# proof-worker.sh - enqueue one real MP4 through the Tau video worker contract.
#
# Typical EC2 usage:
#   sudo scripts/proof-worker.sh /tmp/peli.mp4 --restart-worker
#
# The script reads /etc/video-worker/env, uploads the MP4 under ALLOWED_RAW_PREFIX,
# inserts one video_jobs row, pushes the Redis Stream event, and polls Postgres.
set -euo pipefail

ENV_FILE="/etc/video-worker/env"
INPUT_MP4=""
JOB_ID=""
LABEL="proof"
WAIT_SECONDS=7200
POLL_SECONDS=10
RESTART_WORKER=0
RUN_CHECK=1
UPLOAD=1
SCRIPT_DIR="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)"
REPO_DIR="$(cd -- "$SCRIPT_DIR/.." && pwd)"
MIGRATION_FILE="$REPO_DIR/migrations/20260602000100_create_video_jobs.sql"

usage() {
    cat <<'USAGE'
Usage:
  proof-worker.sh /path/to/input.mp4 [options]

Options:
  --env FILE             Environment file to source (default: /etc/video-worker/env)
  --job-id UUID          Reuse a specific job id instead of generating one
  --label NAME           S3 proof label under raw/output prefixes (default: proof)
  --timeout SECONDS      Poll timeout for worker completion (default: 7200)
  --poll SECONDS         Poll interval (default: 10)
  --skip-check           Do not run /usr/local/bin/video-worker --check first
  --skip-upload          Do not upload MP4; assume the derived raw S3 object exists
  --restart-worker       Restart systemd video-worker after enqueueing
  -h, --help             Show this help

The environment file must define DATABASE_URL, REDIS_URL, ALLOWED_RAW_PREFIX,
OUTPUT_PREFIX_BASE, WORK_DIR, and bucket/region variables used by the worker.
USAGE
}

while [[ $# -gt 0 ]]; do
    case "$1" in
        --env)
            ENV_FILE="${2:?--env requires a file}"
            shift 2
            ;;
        --job-id)
            JOB_ID="${2:?--job-id requires a UUID}"
            shift 2
            ;;
        --label)
            LABEL="${2:?--label requires a name}"
            shift 2
            ;;
        --timeout)
            WAIT_SECONDS="${2:?--timeout requires seconds}"
            shift 2
            ;;
        --poll)
            POLL_SECONDS="${2:?--poll requires seconds}"
            shift 2
            ;;
        --skip-check)
            RUN_CHECK=0
            shift
            ;;
        --skip-upload)
            UPLOAD=0
            shift
            ;;
        --restart-worker)
            RESTART_WORKER=1
            shift
            ;;
        -h|--help)
            usage
            exit 0
            ;;
        -*)
            echo "unknown option: $1" >&2
            usage >&2
            exit 2
            ;;
        *)
            if [[ -n "$INPUT_MP4" ]]; then
                echo "only one input MP4 path is supported" >&2
                usage >&2
                exit 2
            fi
            INPUT_MP4="$1"
            shift
            ;;
    esac
done

if [[ -z "$INPUT_MP4" ]]; then
    usage >&2
    exit 2
fi

if [[ ! -r "$ENV_FILE" && "${EUID:-$(id -u)}" -ne 0 ]]; then
    echo "Environment file is not readable as $(id -un); re-running with sudo." >&2
    sudo_args=("$0" "$INPUT_MP4" --env "$ENV_FILE" --label "$LABEL" --timeout "$WAIT_SECONDS" --poll "$POLL_SECONDS")
    if [[ -n "$JOB_ID" ]]; then
        sudo_args+=(--job-id "$JOB_ID")
    fi
    if [[ "$RUN_CHECK" -eq 0 ]]; then
        sudo_args+=(--skip-check)
    fi
    if [[ "$UPLOAD" -eq 0 ]]; then
        sudo_args+=(--skip-upload)
    fi
    if [[ "$RESTART_WORKER" -eq 1 ]]; then
        sudo_args+=(--restart-worker)
    fi
    exec sudo "${sudo_args[@]}"
fi

require_command() {
    if ! command -v "$1" >/dev/null 2>&1; then
        echo "missing command: $1" >&2
        exit 1
    fi
}

require_env() {
    local name="$1"
    if [[ -z "${!name:-}" ]]; then
        echo "missing required env var in $ENV_FILE: $name" >&2
        exit 1
    fi
}

load_env_file() {
    local line key value

    while IFS= read -r line || [[ -n "$line" ]]; do
        line="${line#"${line%%[![:space:]]*}"}"
        line="${line%"${line##*[![:space:]]}"}"

        if [[ -z "$line" || "${line:0:1}" == "#" ]]; then
            continue
        fi

        if [[ "$line" == export[[:space:]]* ]]; then
            line="${line#export}"
            line="${line#"${line%%[![:space:]]*}"}"
        fi

        if [[ "$line" != *=* ]]; then
            echo "invalid env line in $ENV_FILE: $line" >&2
            exit 1
        fi

        key="${line%%=*}"
        value="${line#*=}"
        key="${key%"${key##*[![:space:]]}"}"
        value="${value#"${value%%[![:space:]]*}"}"

        if [[ ! "$key" =~ ^[A-Za-z_][A-Za-z0-9_]*$ ]]; then
            echo "invalid env key in $ENV_FILE: $key" >&2
            exit 1
        fi

        if [[ "${#value}" -ge 2 ]]; then
            if [[ "${value:0:1}" == "\"" && "${value: -1}" == "\"" ]]; then
                value="${value:1:${#value}-2}"
            elif [[ "${value:0:1}" == "'" && "${value: -1}" == "'" ]]; then
                value="${value:1:${#value}-2}"
            fi
        fi

        export "$key=$value"
    done <"$ENV_FILE"
}

sql_quote() {
    printf "%s" "$1" | sed "s/'/''/g"
}

redis_group_create() {
    local output status
    set +e
    output="$(redis-cli -u "$REDIS_URL" XGROUP CREATE "$REDIS_STREAM" "$REDIS_GROUP" '$' MKSTREAM 2>&1)"
    status=$?
    set -e

    if [[ "$status" -eq 0 || "$output" == *BUSYGROUP* ]]; then
        return 0
    fi

    echo "$output" >&2
    return "$status"
}

load_env_file

require_env DATABASE_URL
require_env REDIS_URL
require_env ALLOWED_RAW_PREFIX
require_env OUTPUT_PREFIX_BASE
require_env WORK_DIR

RAW_BUCKET="${ALLOWED_RAW_BUCKET:-${AWS_STORAGE_BUCKET_NAME:-}}"
OUTPUT_BUCKET="${OUTPUT_BUCKET:-${AWS_STORAGE_BUCKET_NAME:-}}"
REDIS_STREAM="${REDIS_STREAM:-video:jobs}"
REDIS_GROUP="${REDIS_GROUP:-video-pipeline}"

if [[ -z "$RAW_BUCKET" ]]; then
    echo "missing ALLOWED_RAW_BUCKET or AWS_STORAGE_BUCKET_NAME in $ENV_FILE" >&2
    exit 1
fi

if [[ -z "$OUTPUT_BUCKET" ]]; then
    echo "missing OUTPUT_BUCKET or AWS_STORAGE_BUCKET_NAME in $ENV_FILE" >&2
    exit 1
fi

require_command aws
require_command psql
require_command redis-cli
require_command sed
require_command date

if [[ "$UPLOAD" -eq 1 && ! -f "$INPUT_MP4" ]]; then
    echo "input file does not exist: $INPUT_MP4" >&2
    exit 1
fi

if [[ -z "$JOB_ID" ]]; then
    if [[ -r /proc/sys/kernel/random/uuid ]]; then
        JOB_ID="$(cat /proc/sys/kernel/random/uuid)"
    elif command -v uuidgen >/dev/null 2>&1; then
        JOB_ID="$(uuidgen | tr '[:upper:]' '[:lower:]')"
    else
        echo "cannot generate UUID: missing /proc UUID and uuidgen" >&2
        exit 1
    fi
fi

case "$JOB_ID" in
    ????????-????-????-????-????????????) ;;
    *)
        echo "invalid UUID: $JOB_ID" >&2
        exit 1
        ;;
esac

SAFE_LABEL="$(printf "%s" "$LABEL" | sed 's/[^A-Za-z0-9._-]/-/g')"
BASENAME="$(basename "$INPUT_MP4")"
RAW_KEY="${ALLOWED_RAW_PREFIX%/}/${SAFE_LABEL}/${JOB_ID}/${BASENAME}"
OUTPUT_PREFIX="${OUTPUT_PREFIX_BASE%/}/${SAFE_LABEL}/${JOB_ID}"
RAW_URI="s3://${RAW_BUCKET}/${RAW_KEY}"
MASTER_KEY="${OUTPUT_PREFIX}/master.m3u8"

echo "== Tau video worker proof =="
echo "job_id:        $JOB_ID"
echo "raw_bucket:    $RAW_BUCKET"
echo "raw_key:       $RAW_KEY"
echo "raw_s3_uri:    $RAW_URI"
echo "output_bucket: $OUTPUT_BUCKET"
echo "output_prefix: $OUTPUT_PREFIX"
echo

if [[ "$RUN_CHECK" -eq 1 ]]; then
    if [[ -x /usr/local/bin/video-worker ]]; then
        echo "== Running worker readiness check =="
        CHECK_OUTPUT="$(/usr/local/bin/video-worker --check 2>&1)"
        printf "%s\n" "$CHECK_OUTPUT"
        if [[ "$CHECK_OUTPUT" != *"postgres migrations"* ]]; then
            echo >&2
            echo "installed /usr/local/bin/video-worker looks too old for this proof workflow" >&2
            echo "expected the readiness check to include: postgres migrations" >&2
            echo "deploy the current milestone binary, then rerun this script" >&2
            exit 1
        fi
        echo
    else
        echo "== Skipping readiness check: /usr/local/bin/video-worker is not executable =="
        echo
    fi
fi

if [[ "$UPLOAD" -eq 1 ]]; then
    echo "== Uploading raw MP4 to S3 =="
    aws s3 cp "$INPUT_MP4" "$RAW_URI"
else
    echo "== Verifying existing raw MP4 in S3 =="
fi
aws s3 ls "$RAW_URI" >/dev/null
echo "raw object exists: $RAW_URI"
echo

if [[ -f "$MIGRATION_FILE" ]]; then
    echo "== Ensuring video_jobs schema =="
    psql "$DATABASE_URL" -v ON_ERROR_STOP=1 -f "$MIGRATION_FILE"
    echo
else
    echo "migration file not found: $MIGRATION_FILE" >&2
    exit 1
fi

echo "== Inserting video_jobs row =="
psql "$DATABASE_URL" \
    -v ON_ERROR_STOP=1 \
    -v job_id="$JOB_ID" \
    -v raw_bucket="$RAW_BUCKET" \
    -v raw_key="$RAW_KEY" \
    -v output_bucket="$OUTPUT_BUCKET" \
    -v output_prefix="$OUTPUT_PREFIX" <<'SQL'
insert into video_jobs (
    id,
    status,
    raw_bucket,
    raw_key,
    output_bucket,
    output_prefix
) values (
    :'job_id'::uuid,
    'queued',
    :'raw_bucket',
    :'raw_key',
    :'output_bucket',
    :'output_prefix'
);
SQL
echo

echo "== Enqueueing Redis Stream message =="
redis_group_create
MESSAGE_ID="$(redis-cli -u "$REDIS_URL" XADD "$REDIS_STREAM" '*' \
    job_id "$JOB_ID" \
    raw_s3_uri "$RAW_URI" \
    event_version 1)"
echo "redis_message_id: $MESSAGE_ID"
echo

if [[ "$RESTART_WORKER" -eq 1 ]]; then
    echo "== Restarting video-worker service =="
    systemctl restart video-worker
    systemctl --no-pager --full status video-worker || true
    echo
fi

echo "== Waiting for terminal job status =="
deadline=$(( $(date +%s) + WAIT_SECONDS ))
status=""
queued_polls=0
while true; do
    row="$(psql "$DATABASE_URL" -X -A -t \
        -v ON_ERROR_STOP=1 \
        -v job_id="$JOB_ID" \
        -F $'\t' <<'SQL'
select
    status,
    coalesce(hls_master_key, ''),
    hls_object_count,
    coalesce(last_error_code, ''),
    coalesce(last_error_stage, ''),
    coalesce(last_error, '')
from video_jobs
where id = :'job_id'::uuid;
SQL
)"

    if [[ -z "$row" ]]; then
        echo "job row disappeared: $JOB_ID" >&2
        exit 1
    fi

    IFS=$'\t' read -r status hls_master_key hls_object_count last_error_code last_error_stage last_error <<<"$row"
    echo "$(date -Is) status=$status objects=$hls_object_count master=${hls_master_key:-none}"

    if [[ "$status" == "queued" ]]; then
        queued_polls=$((queued_polls + 1))
        if [[ "$queued_polls" -eq 3 || $((queued_polls % 12)) -eq 0 ]]; then
            echo "job is still queued; useful checks:"
            echo "  sudo journalctl -u video-worker --since \"10 minutes ago\" --no-pager | grep \"$JOB_ID\\|job consumed\\|ERROR\\|WARN\""
            echo "  redis-cli -u \"\$REDIS_URL\" XRANGE \"$REDIS_STREAM\" - + COUNT 10"
            echo "  redis-cli -u \"\$REDIS_URL\" XPENDING \"$REDIS_STREAM\" \"$REDIS_GROUP\""
        fi
    else
        queued_polls=0
    fi

    case "$status" in
        completed|failed|cancelled)
            break
            ;;
    esac

    if [[ "$(date +%s)" -ge "$deadline" ]]; then
        echo "timed out waiting for terminal status after ${WAIT_SECONDS}s" >&2
        echo "Useful logs: sudo journalctl -u video-worker -f" >&2
        exit 124
    fi

    sleep "$POLL_SECONDS"
done

echo
echo "== Final proof state =="
psql "$DATABASE_URL" \
    -v ON_ERROR_STOP=1 \
    -v job_id="$JOB_ID" <<'SQL'
\x on
select
    id,
    status,
    attempt_count,
    hls_master_key,
    av1_playlist_key,
    h264_playlist_key,
    hls_object_count,
    last_error_code,
    last_error_stage,
    last_error,
    completed_at
from video_jobs
where id = :'job_id'::uuid;
SQL

echo
echo "== Redis pending summary =="
redis-cli -u "$REDIS_URL" XPENDING "$REDIS_STREAM" "$REDIS_GROUP" || true

if [[ "$status" == "completed" ]]; then
    echo
    echo "== HLS output objects =="
    aws s3 ls "s3://${OUTPUT_BUCKET}/${OUTPUT_PREFIX}/" --recursive
    echo
    echo "SUCCESS: worker completed proof job"
    echo "master playlist: s3://${OUTPUT_BUCKET}/${MASTER_KEY}"
else
    echo
    echo "FAILED: worker reached status=$status"
    echo "last_error_code:  ${last_error_code:-none}"
    echo "last_error_stage: ${last_error_stage:-none}"
    echo "last_error:       ${last_error:-none}"
    echo "Useful logs: sudo journalctl -u video-worker -n 100 --no-pager"
    exit 1
fi
