#!/usr/bin/env bash
set -euo pipefail

# Example publisher script using a saved profile in ~/.bifrost/publisher.toml
PROFILE="${BIFROST_PROFILE:-default}"

echo "Sending async notification..."
CORR_ID=$(bifrost pub -p "$PROFILE" notify "hello=world" -a)
echo "Accepted correlation_id=$CORR_ID"

echo "Sending synchronous command and waiting for exit code..."
bifrost pub -p "$PROFILE" deploy "env=staging" -w --timeout-secs 30
