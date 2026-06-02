#!/usr/bin/env bash
# redeploy.sh - pull latest, build, install, restart on a remote EC2 worker.
# Usage: bash redeploy.sh tau-worker
#        bash redeploy.sh ubuntu@1.2.3.4
set -euo pipefail

TARGET_HOST="${1:-}"
REMOTE_REPO_DIR="${REMOTE_REPO_DIR:-tau-video-converter}"
BRANCH="${BRANCH:-milstone_0}"

if [[ -z "$TARGET_HOST" ]]; then
    echo "Usage: $0 ssh_alias_or_ubuntu@host" >&2
    echo "Optional: BRANCH=milstone_1 REMOTE_REPO_DIR=path bash $0 host" >&2
    exit 1
fi

SCRIPT_DIR="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)"

echo "==> 1/3 git pull on $TARGET_HOST (branch: $BRANCH)"
ssh "$TARGET_HOST" "cd '$REMOTE_REPO_DIR' && git fetch --all --prune && git checkout '$BRANCH' && git pull --ff-only"

echo "==> 2/3 build + install"
REMOTE_REPO_DIR="$REMOTE_REPO_DIR" bash "$SCRIPT_DIR/deploy-binary.sh" "$TARGET_HOST"

echo "==> 3/3 restart service + show recent logs"
ssh "$TARGET_HOST" 'sudo systemctl restart video-worker && sleep 2 && sudo journalctl -u video-worker -n 25 --no-pager'

echo ""
echo "Redeploy complete."
