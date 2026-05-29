#!/usr/bin/env bash
# sign-verification.sh — Test-verification-architect signing tool.
#
# Usage: bash scripts/sign-verification.sh <PR_NUMBER> "<PRIVATE_KEY_PEM>"
#
# Signs the PR's current head SHA using Ed25519 and writes an approval file
# to .git/verification-approvals/pr-<PR_NUMBER> in the format expected by
# the gh merge gate wrapper at /home/jason/.local/bin/gh.
#
# Approval file format:
#   Line 1: PR number
#   Line 2: HEAD SHA of the PR at time of signing
#   Line 3: base64-encoded Ed25519 signature over the raw SHA bytes

set -euo pipefail

if [ $# -lt 2 ]; then
    echo "Usage: bash scripts/sign-verification.sh <PR_NUMBER> '<PRIVATE_KEY_PEM>'" >&2
    exit 1
fi

PR_NUMBER="$1"
PRIVATE_KEY_PEM="$2"

# Resolve the current PR head SHA from GitHub
CURRENT_SHA=$(gh pr view "$PR_NUMBER" --json headRefOid -q .headRefOid 2>/dev/null)
if [ -z "$CURRENT_SHA" ]; then
    echo "Error: could not fetch PR #${PR_NUMBER} head SHA from GitHub" >&2
    exit 1
fi

echo "PR #${PR_NUMBER} head SHA: ${CURRENT_SHA}"

# Resolve git common dir (works from worktrees too)
GIT_COMMON_DIR=$(git rev-parse --path-format=absolute --git-common-dir 2>/dev/null)
if [ -z "$GIT_COMMON_DIR" ]; then
    echo "Error: not in a git repository" >&2
    exit 1
fi

APPROVALS_DIR="${GIT_COMMON_DIR}/verification-approvals"
mkdir -p "$APPROVALS_DIR"

APPROVAL_FILE="${APPROVALS_DIR}/pr-${PR_NUMBER}"

# Write key and data to temp files for openssl
KEY_FILE=$(mktemp)
SHA_FILE=$(mktemp)
SIG_FILE=$(mktemp)
trap 'rm -f "$KEY_FILE" "$SHA_FILE" "$SIG_FILE"' EXIT

printf '%s' "$PRIVATE_KEY_PEM" > "$KEY_FILE"
printf '%s' "$CURRENT_SHA" > "$SHA_FILE"

# Sign the SHA with Ed25519
openssl pkeyutl -sign -inkey "$KEY_FILE" -in "$SHA_FILE" -out "$SIG_FILE"

# Base64-encode the signature (single line, no wrapping)
SIGNATURE=$(base64 -w 0 < "$SIG_FILE")

# Write the approval file
{
    printf '%s\n' "$PR_NUMBER"
    printf '%s\n' "$CURRENT_SHA"
    printf '%s\n' "$SIGNATURE"
} > "$APPROVAL_FILE"

echo "Approval written to: ${APPROVAL_FILE}"
echo "Signed SHA: ${CURRENT_SHA}"

# Self-verify using the public key embedded in the gh wrapper
VERIFY_PUBLIC_KEY="-----BEGIN PUBLIC KEY-----
MCowBQYDK2VwAyEAQi6v9qiU7z8S88hmj+VR/TII6z8Ct7O3mTKJMDQsIok=
-----END PUBLIC KEY-----"

PUB_FILE=$(mktemp)
VER_SIG_FILE=$(mktemp)
VER_SHA_FILE=$(mktemp)
trap 'rm -f "$KEY_FILE" "$SHA_FILE" "$SIG_FILE" "$PUB_FILE" "$VER_SIG_FILE" "$VER_SHA_FILE"' EXIT

printf '%s\n' "$VERIFY_PUBLIC_KEY" > "$PUB_FILE"
printf '%s' "$CURRENT_SHA" > "$VER_SHA_FILE"
printf '%s' "$SIGNATURE" | base64 -d > "$VER_SIG_FILE"

if openssl pkeyutl -verify -pubin -inkey "$PUB_FILE" -in "$VER_SHA_FILE" -sigfile "$VER_SIG_FILE" >/dev/null 2>&1; then
    echo "Signature self-verification: PASSED"
    echo "PR #${PR_NUMBER} is approved for merge."
else
    echo "Error: signature self-verification FAILED — approval file NOT written" >&2
    rm -f "$APPROVAL_FILE"
    exit 1
fi
