#!/usr/bin/env bash
set -euo pipefail

# Example publisher script using a saved profile in ~/.bifrost/publisher.toml
PROFILE="${BIFROST_PROFILE:-default}"

echo "Sending async notification..."
CORR_ID=$(bifrost pub --profile "$PROFILE" --event notify --meta "hello=world" --async)
echo "Accepted correlation_id=$CORR_ID"

echo "Sending synchronous command and waiting for exit code..."
bifrost pub --profile "$PROFILE" --event deploy --meta "env=staging" --wait --timeout-secs 30
