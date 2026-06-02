#!/usr/bin/env bash
# ci-deploy.sh - runs on the EC2 as the SSH forced-command for the CI key.
# Installed at: /home/ubuntu/ci-deploy.sh (chmod 750, owned by ubuntu:ubuntu)
#
# Wired in ~ubuntu/.ssh/authorized_keys as:
#   command="/home/ubuntu/ci-deploy.sh",no-port-forwarding,no-agent-forwarding,no-pty,no-X11-forwarding ssh-ed25519 AAAA... ci@github
#
# The CI key cannot get a shell or run anything else with this entry.
# The original SSH command is read from $SSH_ORIGINAL_COMMAND.

set -euo pipefail

REPO_DIR="${REPO_DIR:-/home/ubuntu/tau-video-converter}"
BRANCH="${BRANCH:-prod}"
BINARY_NAME="video-worker"
BINARY_SRC="$REPO_DIR/target/release/$BINARY_NAME"
BINARY_DST="/usr/local/bin/$BINARY_NAME"
SERVICE="video-worker"

log() { printf '[ci-deploy] %s\n' "$*"; }
fail() { printf '[ci-deploy] ERROR: %s\n' "$*" >&2; exit 1; }

CMD="${SSH_ORIGINAL_COMMAND:-}"
[[ -n "$CMD" ]] || fail "no command supplied"

ACTION="${CMD%% *}"
ARG="${CMD#* }"

case "$ACTION" in
    deploy)
        SHA="$ARG"
        [[ "$SHA" =~ ^[0-9a-f]{7,40}$ ]] || fail "deploy requires a git sha, got: $SHA"

        log "fetching repo at $REPO_DIR"
        cd "$REPO_DIR"
        git fetch --all --prune
        git checkout "$BRANCH"
        git reset --hard "$SHA"

        log "building release binary (this can take a few minutes)"
        if [[ -f "$HOME/.cargo/env" ]]; then . "$HOME/.cargo/env"; fi
        cargo build --release
        [[ -x "$BINARY_SRC" ]] || fail "build succeeded but $BINARY_SRC missing"

        log "installing binary"
        sudo /usr/bin/install -o root -g root -m 755 "$BINARY_SRC" "$BINARY_DST"

        log "restarting $SERVICE"
        sudo /bin/systemctl restart "$SERVICE"

        log "deploy complete (sha=$SHA)"
        ;;

    smoke)
        log "checking service is active"
        sudo /bin/systemctl is-active "$SERVICE" >/dev/null \
            || fail "service is not active after deploy"
        log "running --check as video-worker user"
        sudo -u video-worker "$BINARY_DST" --check
        log "smoke test passed"
        ;;

    *)
        fail "unknown action: $ACTION (expected: deploy <sha> | smoke)"
        ;;
esac
