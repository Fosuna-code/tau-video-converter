#!/usr/bin/env bash
# bootstrap.sh - run once on a fresh Ubuntu 26.04 EC2 instance as root.
# Usage: sudo bash bootstrap.sh
set -euo pipefail

RED='\033[0;31m'
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
NC='\033[0m'

ok() { echo -e "${GREEN}[OK]${NC}    $1"; }
warn() { echo -e "${YELLOW}[WARN]${NC}  $1"; }
fail() { echo -e "${RED}[FAIL]${NC}  $1"; exit 1; }
step() { echo -e "\n${YELLOW}---- $1 ----${NC}"; }

[[ $EUID -ne 0 ]] && fail "Run as root: sudo bash bootstrap.sh"

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
SERVICE_SRC="$SCRIPT_DIR/video-worker.service"
ENV_SRC="$SCRIPT_DIR/env.example"

step "Checking operating system"
if [[ ! -r /etc/os-release ]]; then
    fail "/etc/os-release not found"
fi

. /etc/os-release
if [[ "${ID:-}" != "ubuntu" ]]; then
    fail "Unsupported OS '${ID:-unknown}'. Milestone 0 targets Ubuntu 26.04 LTS."
fi

if [[ "${VERSION_ID:-}" == "26.04" ]]; then
    ok "Ubuntu 26.04 detected"
else
    warn "Ubuntu ${VERSION_ID:-unknown} detected; this bootstrap is validated for Ubuntu 26.04"
fi

step "Installing system packages"
export DEBIAN_FRONTEND=noninteractive
apt-get update -q
apt-get upgrade -y -q --no-install-recommends
apt-get install -y -q --no-install-recommends \
    awscli \
    build-essential \
    ca-certificates \
    curl \
    ffmpeg \
    gnupg \
    libssl-dev \
    lsb-release \
    pkg-config
ok "System packages installed"

step "Verifying ffmpeg capabilities"
command -v ffmpeg >/dev/null 2>&1 || fail "ffmpeg missing"
command -v ffprobe >/dev/null 2>&1 || fail "ffprobe missing"

ENCODERS="$(ffmpeg -hide_banner -encoders 2>/dev/null)"
MUXERS="$(ffmpeg -hide_banner -muxers 2>/dev/null)"
HLS_HELP="$(ffmpeg -hide_banner -h muxer=hls 2>/dev/null)"

echo "$ENCODERS" | grep -Eq '(^|[[:space:]])libx264([[:space:]]|$)' \
    && ok "libx264 encoder present" \
    || fail "libx264 encoder missing"

echo "$ENCODERS" | grep -Eq '(^|[[:space:]])libsvtav1([[:space:]]|$)' \
    && ok "libsvtav1 encoder present" \
    || fail "libsvtav1 encoder missing"

echo "$MUXERS" | grep -Eq '(^|[[:space:]])hls([[:space:]]|$)' \
    && ok "HLS muxer present" \
    || fail "HLS muxer missing"

if echo "$HLS_HELP" | grep -q "hls_segment_type" && echo "$HLS_HELP" | grep -q "fmp4"; then
    ok "HLS fMP4 segment support present"
else
    fail "HLS fMP4 segment support missing"
fi

step "Creating system user"
if id video-worker >/dev/null 2>&1; then
    warn "User video-worker already exists"
else
    useradd \
        --system \
        --no-create-home \
        --shell /usr/sbin/nologin \
        --comment "Tau video encoding worker" \
        video-worker
    ok "System user video-worker created"
fi

step "Creating work and config directories"
mkdir -p /var/lib/video-worker/work
chown -R video-worker:video-worker /var/lib/video-worker
chmod 750 /var/lib/video-worker
chmod 750 /var/lib/video-worker/work
ok "Work directory ready: /var/lib/video-worker/work"

mkdir -p /etc/video-worker
chown root:video-worker /etc/video-worker
chmod 750 /etc/video-worker
ok "Config directory ready: /etc/video-worker"

if [[ ! -f /etc/video-worker/env && -f "$ENV_SRC" ]]; then
    install -o root -g video-worker -m 640 "$ENV_SRC" /etc/video-worker/env
    warn "Created /etc/video-worker/env from env.example; replace placeholder values before starting"
elif [[ -f /etc/video-worker/env ]]; then
    ok "Environment file already exists: /etc/video-worker/env"
else
    warn "env.example not found; create /etc/video-worker/env manually"
fi

step "Checking available disk space"
AVAIL_MB="$(df -Pm /var/lib/video-worker/work | awk 'NR==2 {print $4}')"
REQUIRED_MB=20480
if [[ "$AVAIL_MB" -lt "$REQUIRED_MB" ]]; then
    warn "Only ${AVAIL_MB} MB available; recommend at least ${REQUIRED_MB} MB for encoding work"
else
    ok "${AVAIL_MB} MB available on work volume"
fi

step "Installing systemd unit"
if [[ -f "$SERVICE_SRC" ]]; then
    install -o root -g root -m 644 "$SERVICE_SRC" /etc/systemd/system/video-worker.service
    systemctl daemon-reload
    ok "Systemd unit installed"
else
    fail "video-worker.service not found next to bootstrap.sh"
fi

step "Checking binary path"
if [[ -x /usr/local/bin/video-worker ]]; then
    ok "Binary installed at /usr/local/bin/video-worker"
else
    warn "Binary not installed yet; run deploy-binary.sh or install target/release/video-worker manually"
fi

step "Enforcing IMDSv2"
if ! command -v aws >/dev/null 2>&1; then
    warn "AWS CLI unavailable; skipping IMDSv2 enforcement"
else
    TOKEN="$(curl -sf -X PUT "http://169.254.169.254/latest/api/token" \
        -H "X-aws-ec2-metadata-token-ttl-seconds: 60" 2>/dev/null || true)"

    if [[ -n "$TOKEN" ]]; then
        INSTANCE_ID="$(curl -sf "http://169.254.169.254/latest/meta-data/instance-id" \
            -H "X-aws-ec2-metadata-token: $TOKEN" 2>/dev/null || true)"
        REGION="$(curl -sf "http://169.254.169.254/latest/meta-data/placement/region" \
            -H "X-aws-ec2-metadata-token: $TOKEN" 2>/dev/null || true)"

        if [[ -n "$INSTANCE_ID" && -n "$REGION" ]]; then
            aws ec2 modify-instance-metadata-options \
                --instance-id "$INSTANCE_ID" \
                --region "$REGION" \
                --http-tokens required \
                --http-endpoint enabled >/dev/null 2>&1 \
                && ok "IMDSv2 enforced on $INSTANCE_ID" \
                || warn "Could not enforce IMDSv2 via CLI; set 'Require IMDSv2' in EC2"
        else
            warn "Could not read EC2 instance metadata; skipping IMDSv2 enforcement"
        fi
    else
        warn "Not running on EC2 or IMDS unavailable; skipping IMDSv2 enforcement"
    fi
fi

echo ""
echo -e "${GREEN}Bootstrap complete.${NC}"
echo ""
echo "Next steps:"
echo "  1. Attach IAM role:      AWS_REGION=... bash setup-iam.sh i-YOUR_INSTANCE_ID"
echo "  2. Edit env file:        sudo nano /etc/video-worker/env"
echo "  3. Deploy binary:        bash deploy-binary.sh ubuntu@YOUR_INSTANCE"
echo "  4. Run health check:     sudo -u video-worker /usr/local/bin/video-worker --check"
echo "  5. Start service:        sudo systemctl enable --now video-worker"
