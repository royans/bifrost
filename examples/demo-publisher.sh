#!/usr/bin/env bash
set -euo pipefail

echo "1) Fire-and-forget notification (returns immediately):"
bifrost pub notify "Deployment v1.2 started from $(hostname)" -a

echo -e "\n2) Synchronous health check (waits for output + exit code):"
if bifrost pub health "90" -w; then
  echo "-> Remote machine is healthy (exit 0)"
else
  echo "-> Remote machine raised alert (exit $?)"
fi

echo -e "\n3) Trigger threshold alert (non-zero exit code propagation):"
set +e
bifrost pub health "1" -w
echo "-> Propagated exit code: $?"

echo -e "\n4) Security check (un-allowlisted event is blocked):"
bifrost pub delete_everything "nope" -w
echo "-> Blocked with exit code: $?"
