# Production Backlog

Items deferred during initial EC2 bring-up. Must be resolved before promoting the worker to production.

---

## 1. Replace shared IAM user with EC2-scoped IAM role

**Current state (testing):** the worker authenticates with the `desarrollo-uan` IAM user's static access keys, written into `/etc/video-worker/env` as `AWS_ACCESS_KEY_ID` / `AWS_SECRET_ACCESS_KEY`. Permissions were extended on that user to satisfy the worker's S3 needs.

**Problem:**
- Long-lived static credentials on disk; cannot be rotated automatically.
- The `desarrollo-uan` user is shared across other backend services, so its blast radius is larger than the worker's job needs.
- Bootstrap script (`bootstrap.sh`) enforces IMDSv2 specifically so the instance can assume a role — that mechanism is currently unused.

**Target state:**
- Create a dedicated IAM role (e.g. `tau-video-worker-prod`) for this EC2 instance only.
- Attach a policy derived from `iam-policy.json`, with `${ALLOWED_RAW_BUCKET}` / `${OUTPUT_BUCKET}` set to `s3-tau-uan` and prefixes `videos/raw/` and `hls/`.
- Create an instance profile wrapping that role and attach it to the EC2 instance.
- Remove `AWS_ACCESS_KEY_ID` and `AWS_SECRET_ACCESS_KEY` from `/etc/video-worker/env`. The SDK will pick up credentials via IMDSv2.
- Revoke the temporary permissions added to the `desarrollo-uan` user.

**Acceptance:**
- `aws sts get-caller-identity` from the EC2 returns the role ARN, not the `desarrollo-uan` user ARN.
- `video-worker --check` still passes with no static keys in the env file.
- The static keys are deleted from the env file and rotated/revoked at the IAM user.

---

## 2. Grow EC2 root volume for production disk headroom

**Current state (testing):** root EBS volume is ~5 GB. `--check` currently fails on `MIN_FREE_DISK_MB=2048`, so the threshold was lowered to `512` in `/etc/video-worker/env` just to unblock startup.

**Problem:**
- Real-world raw inputs and intermediate HLS renditions can easily exceed several GB per job. 512 MB headroom risks `ENOSPC` mid-encode, which corrupts the output and burns ffmpeg time.
- The worker writes scratch files to `/var/lib/video-worker/work`, also on root.
- Systemd journal logs from any restart loop can quickly consume the remaining margin (already observed: 4116 restarts shrank free space by ~200 MB during initial bring-up).

**Target state:**
- Grow the root EBS volume to **at least 20 GB** (matches bootstrap's recommendation; consider 50 GB if multiple jobs may queue concurrently).
- Run `growpart` + `resize2fs` on the instance so the new space is visible to the filesystem.
- Restore `MIN_FREE_DISK_MB=2048` in `/etc/video-worker/env` (the default from `env.example`).
- Optionally mount `/var/lib/video-worker/work` on a dedicated EBS volume so encode scratch traffic doesn't compete with system writes.

**Acceptance:**
- `df -h /` reports ≥20 GB total and ≥10 GB free at idle.
- `MIN_FREE_DISK_MB=2048` is back in the env file and `--check` still passes.
- A full encode of a representative production-sized input completes without `ENOSPC`.
