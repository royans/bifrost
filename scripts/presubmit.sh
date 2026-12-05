#!/usr/bin/env bash
set -euo pipefail

echo "[1/4] Checking formatting..."
cargo fmt --all -- --check

echo "[2/4] Running clippy (-D warnings)..."
cargo clippy --all-targets -- -D warnings

echo "[3/4] Running unit & integration tests..."
cargo test --all-targets

echo "[4/4] Scanning tracked files for accidental secrets..."
if git rev-parse --is-inside-work-tree >/dev/null 2>&1; then
    SECRET_REGEX='BEGIN (RSA |EC |DSA |OPENSSH |ENCRYPTED )?PRIVATE KEY|(pub|sub)_[A-Za-z0-9_-]{32,}|ghp_[A-Za-z0-9]{36}|github_pat_[A-Za-z0-9_]{22,}|AKIA[0-9A-Z]{16}|AIza[0-9A-Za-z_-]{35}'
    if git grep -nE "$SECRET_REGEX" -- ':!*.md' ':!.githooks/*' ':!scripts/presubmit.sh' 2>/dev/null; then
        echo "ERROR: Secret or private key material found in tracked files!"
        exit 1
    fi
fi

echo "Presubmit passed!"
