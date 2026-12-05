#!/usr/bin/env bash
set -euo pipefail

META=$(cat)

case "${BIFROST_EVENT_ID:-}" in
  health)
    THRESH="${META:-85}"
    [[ "$THRESH" =~ ^[0-9]+$ ]] || THRESH=85

    HOST=$(hostname)
    UP=$(uptime -p 2>/dev/null || uptime)
    DISK=$(df -P / | awk 'NR==2 {gsub("%","",$5); print $5}')
    MEM=$(free -h 2>/dev/null | awk '/Mem:/ {print $3 "/" $2}' || echo "n/a")

    echo "Host: $HOST | Uptime: $UP | RAM: $MEM | Disk(/): ${DISK}%"
    if [ "$DISK" -ge "$THRESH" ]; then
      echo "ALERT: Disk usage (${DISK}%) >= threshold (${THRESH}%)" >&2
      exit 2
    fi
    exit 0
    ;;

  notify)
    mkdir -p "$HOME/.bifrost"
    echo "[$(date '+%H:%M:%S')] $META" >> "$HOME/.bifrost/notifications.log"
    command -v notify-send >/dev/null 2>&1 && notify-send "Bifrost" "$META" || true
    echo "Logged notification"
    exit 0
    ;;

  *)
    echo "Unknown event: ${BIFROST_EVENT_ID:-none}" >&2
    exit 127
    ;;
esac
