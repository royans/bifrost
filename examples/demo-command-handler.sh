#!/usr/bin/env bash
set -euo pipefail

# Safe allowlisted remote command handler.
# Never uses eval or sh -c on untrusted input.
CMD=$(tr -d '\r\n' | sed 's/^[[:space:]]*//;s/[[:space:]]*$//')

case "$CMD" in
  ping)
    echo "pong"
    ;;
  uptime)
    uptime
    ;;
  uname)
    uname -a
    ;;
  date)
    date
    ;;
  freemem)
    if command -v free >/dev/null 2>&1; then
      free -h
    else
      vm_stat 2>/dev/null || echo "freemem unavailable"
    fi
    ;;
  disk)
    df -h /
    ;;
  hostname)
    hostname
    ;;
  whoami)
    whoami
    ;;
  *)
    echo "Blocked: '$CMD' is not in the allowlist (allowed: uptime, date, freemem, disk, hostname, whoami)" >&2
    exit 126
    ;;
esac
