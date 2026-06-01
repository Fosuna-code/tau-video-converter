# Milestone 0 EC2 Bootstrap

This runbook prepares a fresh Ubuntu 26.04 LTS EC2 instance to run the Tau
`video-worker` service and pass the Milestone 0 acceptance check:

```bash
sudo -u video-worker /usr/local/bin/video-worker --check
```

## 1. Attach the IAM role

Run this from your local machine with AWS CLI credentials that can create IAM
roles, policies, and instance profiles.

The backend currently uses one private S3 bucket. Set both logical worker
buckets to that same bucket, or just provide `AWS_STORAGE_BUCKET_NAME` and let
the scripts use it for both raw input and HLS output.

```bash
AWS_S3_REGION_NAME=us-east-1 \
AWS_STORAGE_BUCKET_NAME=tau-private-media \
ALLOWED_RAW_PREFIX=CHANGE_ME_RAW_MP4_PREFIX/ \
OUTPUT_PREFIX_BASE=CHANGE_ME_HLS_OUTPUT_PREFIX/ \
bash setup-iam.sh i-YOUR_INSTANCE_ID
```

The generated role allows:

- read only `s3://$AWS_STORAGE_BUCKET_NAME/$ALLOWED_RAW_PREFIX*`
- write only `s3://$AWS_STORAGE_BUCKET_NAME/$OUTPUT_PREFIX_BASE*`
- prefix-scoped list checks for `video-worker --check`

The concrete prefixes are not defined by this worker repo. They must match the
backend-generated `MovieAsset.raw_mp4_key` and `MovieAsset.hls_prefix` layout.

## 2. Bootstrap the EC2 instance

Copy this repository to the instance, then run:

```bash
sudo bash bootstrap.sh
```

The bootstrap installs `ffmpeg`, `ffprobe`, `awscli`, Rust build prerequisites,
creates the restricted `video-worker` user, creates `/var/lib/video-worker/work`,
creates `/etc/video-worker`, installs the systemd unit, and verifies the ffmpeg
features required by the spec.

## 3. Configure the worker

Edit the environment file created by bootstrap:

```bash
sudo nano /etc/video-worker/env
sudo chown root:video-worker /etc/video-worker/env
sudo chmod 640 /etc/video-worker/env
```

Required values:

- `DATABASE_URL`
- `REDIS_URL`
- `AWS_S3_REGION_NAME` or `AWS_REGION`
- `WORKER_ID`
- `ALLOWED_RAW_PREFIX`
- `OUTPUT_PREFIX_BASE`
- `WORK_DIR=/var/lib/video-worker/work`

For S3 credentials during testing, the worker can use the existing backend
variables:

- `AWS_ACCESS_KEY_ID`
- `AWS_SECRET_ACCESS_KEY`
- `AWS_STORAGE_BUCKET_NAME`

`ALLOWED_RAW_BUCKET` and `OUTPUT_BUCKET` are optional when
`AWS_STORAGE_BUCKET_NAME` is present. If you set them explicitly in the env
file, use the same bucket name unless the architecture later splits raw and HLS
objects across separate buckets.

## 4. Build and deploy the binary

From your local machine:

```bash
bash deploy-binary.sh ubuntu@YOUR_INSTANCE_DNS_OR_IP
```

By default the script expects the repo at `~/tau-video-converter` on the
instance. Override it when needed:

```bash
REMOTE_REPO_DIR=/opt/tau-video-converter bash deploy-binary.sh ubuntu@YOUR_INSTANCE_DNS_OR_IP
```

## 5. Run the acceptance check

On the instance:

```bash
sudo -u video-worker /usr/local/bin/video-worker --check
```

The check validates required config, work directory writability, free disk,
`ffmpeg`, `ffprobe`, `libx264`, configured AV1 encoder, HLS fMP4 support,
Postgres TCP reachability, Redis TCP reachability, AWS identity, and S3 prefix
access.

## 6. Start the service

```bash
sudo systemctl enable --now video-worker
sudo systemctl status video-worker
sudo journalctl -u video-worker -n 100 --no-pager
```

For Milestone 0 the runtime process idles after startup. Redis consumption,
PostgreSQL claims, S3 download, HLS packaging, upload, deletion, retries, and
observability are later milestones.
