#!/usr/bin/env bash
# deploy-binary.sh - build on the EC2 host and install /usr/local/bin/video-worker.
# Usage: bash deploy-binary.sh ubuntu@YOUR_INSTANCE
set -euo pipefail

TARGET_HOST="${1:-}"
REMOTE_REPO_DIR="${REMOTE_REPO_DIR:-tau-video-converter}"
BINARY_NAME="video-worker"
REMOTE_PATH="/usr/local/bin/$BINARY_NAME"

if [[ -z "$TARGET_HOST" ]]; then
    echo "Usage: $0 ubuntu@INSTANCE_DNS_OR_IP" >&2
    echo "Optional: REMOTE_REPO_DIR=/path/or/name bash $0 ubuntu@INSTANCE" >&2
    exit 1
fi

echo "Deploying $BINARY_NAME to $TARGET_HOST"
echo "  Remote repo: $REMOTE_REPO_DIR"
echo "  Install path: $REMOTE_PATH"
echo ""

ssh "$TARGET_HOST" 'bash -s' -- "$REMOTE_REPO_DIR" "$BINARY_NAME" "$REMOTE_PATH" <<'REMOTE_SCRIPT'
set -euo pipefail

REMOTE_REPO_DIR="$1"
BINARY_NAME="$2"
REMOTE_PATH="$3"

case "$REMOTE_REPO_DIR" in
    /*) REPO_DIR="$REMOTE_REPO_DIR" ;;
    *) REPO_DIR="$HOME/$REMOTE_REPO_DIR" ;;
esac

echo "-- Checking Rust toolchain"
if ! command -v cargo >/dev/null 2>&1; then
    curl --proto '=https' --tlsv1.2 -sSf https://sh.rustup.rs | sh -s -- -y
fi

if [[ -f "$HOME/.cargo/env" ]]; then
    # shellcheck disable=SC1091
    . "$HOME/.cargo/env"
fi

if ! command -v cargo >/dev/null 2>&1; then
    echo "cargo is still unavailable after rustup install" >&2
    exit 1
fi

echo "-- Checking repository at $REPO_DIR"
if [[ ! -f "$REPO_DIR/Cargo.toml" ]]; then
    echo "Cargo.toml not found at $REPO_DIR" >&2
    echo "Clone this repo there or set REMOTE_REPO_DIR before running deploy-binary.sh" >&2
    exit 1
fi

echo "-- Building release binary"
cd "$REPO_DIR"
cargo build --release

if [[ ! -x "target/release/$BINARY_NAME" ]]; then
    echo "Build finished, but target/release/$BINARY_NAME is missing" >&2
    exit 1
fi

echo "-- Installing $REMOTE_PATH"
sudo install -o root -g root -m 755 "target/release/$BINARY_NAME" "$REMOTE_PATH"

echo "-- Verifying installed binary"
"$REMOTE_PATH" --version
REMOTE_SCRIPT

echo ""
echo "Binary deployed. Run the EC2 health check:"
echo "  ssh $TARGET_HOST 'sudo -u video-worker $REMOTE_PATH --check'"
