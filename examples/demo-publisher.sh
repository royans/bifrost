#!/usr/bin/env bash
set -euo pipefail

echo "=== bifrost pub command \"uptime\" -w ==="
bifrost pub command "uptime" -w

echo "=== bifrost pub command \"date\" -w ==="
bifrost pub command "date" -w

echo "=== bifrost pub command \"freemem\" -w ==="
bifrost pub command "freemem" -w

echo "=== bifrost pub command \"disk\" -w ==="
bifrost pub command "disk" -w

echo "=== bifrost pub command \"rm -rf /\" -w (blocked by allowlist) ==="
set +e
bifrost pub command "rm -rf /" -w
echo "-> Exit code: $?"
