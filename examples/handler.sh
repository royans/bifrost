#!/usr/bin/env bash
set -euo pipefail

# Example safe subscriber handler.
# Metadata is delivered via stdin (<= 1024 bytes).
METADATA=$(cat)

echo "Handling event=${BIFROST_EVENT_ID:-unknown} queue=${BIFROST_QUEUE_ID:-unknown}"
echo "Metadata: $METADATA"
exit 0
