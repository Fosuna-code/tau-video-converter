#!/usr/bin/env bash
# setup-iam.sh - create and attach the EC2 instance role for video-worker.
# Usage: AWS_S3_REGION_NAME=us-east-1 AWS_STORAGE_BUCKET_NAME=tau-private-media bash setup-iam.sh i-0123456789abcdef0
set -euo pipefail

ROLE_NAME="${ROLE_NAME:-tau-video-worker-role}"
POLICY_NAME="${POLICY_NAME:-tau-video-worker-s3-policy}"
PROFILE_NAME="${PROFILE_NAME:-tau-video-worker-profile}"
REGION="${AWS_REGION:-${AWS_S3_REGION_NAME:-us-east-1}}"
INSTANCE_ID="${1:-}"

ALLOWED_RAW_BUCKET="${ALLOWED_RAW_BUCKET:-${AWS_STORAGE_BUCKET_NAME:-}}"
ALLOWED_RAW_PREFIX="${ALLOWED_RAW_PREFIX:-}"
OUTPUT_BUCKET="${OUTPUT_BUCKET:-${AWS_STORAGE_BUCKET_NAME:-}}"
OUTPUT_PREFIX_BASE="${OUTPUT_PREFIX_BASE:-}"

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
TRUST_POLICY="$SCRIPT_DIR/iam-trust-policy.json"
POLICY_TEMPLATE="$SCRIPT_DIR/iam-policy.json"
POLICY_DOC_FILE="$(mktemp)"

cleanup() {
    rm -f "$POLICY_DOC_FILE"
}
trap cleanup EXIT

fail() {
    echo "ERROR: $1" >&2
    exit 1
}

require_command() {
    command -v "$1" >/dev/null 2>&1 || fail "$1 is required"
}

require_file() {
    [[ -f "$1" ]] || fail "missing required file: $1"
}

render_policy() {
    sed \
        -e "s|\${ALLOWED_RAW_BUCKET}|$ALLOWED_RAW_BUCKET|g" \
        -e "s|\${ALLOWED_RAW_PREFIX}|$ALLOWED_RAW_PREFIX|g" \
        -e "s|\${OUTPUT_BUCKET}|$OUTPUT_BUCKET|g" \
        -e "s|\${OUTPUT_PREFIX_BASE}|$OUTPUT_PREFIX_BASE|g" \
        "$POLICY_TEMPLATE"
}

require_command aws
require_file "$TRUST_POLICY"
require_file "$POLICY_TEMPLATE"

[[ -n "$ALLOWED_RAW_BUCKET" ]] || fail "set ALLOWED_RAW_BUCKET or AWS_STORAGE_BUCKET_NAME"
[[ -n "$OUTPUT_BUCKET" ]] || fail "set OUTPUT_BUCKET or AWS_STORAGE_BUCKET_NAME"
[[ -n "$ALLOWED_RAW_PREFIX" ]] || fail "set ALLOWED_RAW_PREFIX to the backend raw MP4 prefix"
[[ -n "$OUTPUT_PREFIX_BASE" ]] || fail "set OUTPUT_PREFIX_BASE to the backend HLS output prefix"

render_policy >"$POLICY_DOC_FILE"

ACCOUNT_ID="$(aws sts get-caller-identity --query Account --output text)"
POLICY_ARN="arn:aws:iam::${ACCOUNT_ID}:policy/${POLICY_NAME}"

echo "Setting up IAM for video-worker"
echo "  Region:             $REGION"
echo "  Role:               $ROLE_NAME"
echo "  Instance profile:   $PROFILE_NAME"
echo "  Policy:             $POLICY_ARN"
echo "  Raw prefix:         s3://$ALLOWED_RAW_BUCKET/$ALLOWED_RAW_PREFIX"
echo "  Output prefix:      s3://$OUTPUT_BUCKET/$OUTPUT_PREFIX_BASE"
echo "  Instance:           ${INSTANCE_ID:-'(not provided)'}"
echo ""

echo "1. Ensuring role exists"
if aws iam get-role --role-name "$ROLE_NAME" >/dev/null 2>&1; then
    echo "  Role already exists"
else
    aws iam create-role \
        --role-name "$ROLE_NAME" \
        --assume-role-policy-document "file://$TRUST_POLICY" \
        --description "Least-privilege role for the Tau video encoding worker" \
        --region "$REGION" >/dev/null
    echo "  Created role"
fi

echo "2. Ensuring S3 policy exists and is current"
if aws iam get-policy --policy-arn "$POLICY_ARN" >/dev/null 2>&1; then
    OLD_VERSION="$(aws iam list-policy-versions \
        --policy-arn "$POLICY_ARN" \
        --query 'Versions[?IsDefaultVersion==`false`]|[0].VersionId' \
        --output text)"

    if [[ -n "$OLD_VERSION" && "$OLD_VERSION" != "None" ]]; then
        aws iam delete-policy-version \
            --policy-arn "$POLICY_ARN" \
            --version-id "$OLD_VERSION"
    fi

    aws iam create-policy-version \
        --policy-arn "$POLICY_ARN" \
        --policy-document "file://$POLICY_DOC_FILE" \
        --set-as-default >/dev/null
    echo "  Updated existing policy"
else
    aws iam create-policy \
        --policy-name "$POLICY_NAME" \
        --policy-document "file://$POLICY_DOC_FILE" \
        --description "S3 access for tau video worker: read raw and write HLS" \
        --output text \
        --query 'Policy.Arn' >/dev/null
    echo "  Created policy"
fi

echo "3. Attaching policy to role"
aws iam attach-role-policy \
    --role-name "$ROLE_NAME" \
    --policy-arn "$POLICY_ARN"
echo "  Policy attached"

echo "4. Ensuring instance profile exists"
if aws iam get-instance-profile --instance-profile-name "$PROFILE_NAME" >/dev/null 2>&1; then
    echo "  Instance profile already exists"
else
    aws iam create-instance-profile \
        --instance-profile-name "$PROFILE_NAME" >/dev/null
    echo "  Created instance profile"
fi

if aws iam get-instance-profile \
    --instance-profile-name "$PROFILE_NAME" \
    --query "InstanceProfile.Roles[?RoleName=='$ROLE_NAME'].RoleName" \
    --output text | grep -q "$ROLE_NAME"; then
    echo "  Role already present in instance profile"
else
    aws iam add-role-to-instance-profile \
        --instance-profile-name "$PROFILE_NAME" \
        --role-name "$ROLE_NAME"
    echo "  Added role to instance profile"
fi

if [[ -n "$INSTANCE_ID" ]]; then
    echo "5. Attaching instance profile to $INSTANCE_ID"
    if aws ec2 associate-iam-instance-profile \
        --instance-id "$INSTANCE_ID" \
        --iam-instance-profile "Name=$PROFILE_NAME" \
        --region "$REGION"; then
        echo "  Attached instance profile"
    else
        echo "  Could not attach profile. The instance may already have one; replace it manually if needed."
    fi
else
    echo "5. Skipping EC2 attachment because no instance id was provided"
    echo "  Attach manually with:"
    echo "  aws ec2 associate-iam-instance-profile --instance-id i-YOUR_INSTANCE_ID --iam-instance-profile Name=$PROFILE_NAME --region $REGION"
fi

echo ""
echo "IAM setup complete. Credentials may take up to a minute to appear on the instance."
