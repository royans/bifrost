#!/usr/bin/env bash
# Broker lifecycle & cron watchdog script (for bifrost broker only).
# Usage: ./scripts/setup-broker.sh [setup|start|stop|restart|status|ensure|install-cron|uninstall-cron] [--port PORT] [--self-signed|--plain-http]
set -euo pipefail

if [ "$(id -u)" -eq 0 ]; then
    echo "Error: Do not run setup-broker.sh as root (prevents root-owned ~/.bifrost files)." >&2
    exit 1
fi

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_DIR="$(cd "$SCRIPT_DIR/.." && pwd)"
BIFROST_DIR="${BIFROST_HOME:-$HOME/.bifrost}"
PID_FILE="$BIFROST_DIR/broker.pid"
LOG_FILE="$BIFROST_DIR/broker.log"
CRON_TAG="# bifrost-broker-managed"

CMD="${1:-setup}"
if [[ "$CMD" != --* ]]; then
    shift || true
else
    CMD="setup"
fi

PORT_ARG=()
TLS_ARG=("--self-signed")
while [ "$#" -gt 0 ]; do
    case "$1" in
        --port)
            PORT_ARG=("--port" "$2")
            shift 2
            ;;
        --plain-http)
            TLS_ARG=("--plain-http")
            shift
            ;;
        --self-signed)
            TLS_ARG=("--self-signed")
            shift
            ;;
        *)
            echo "Unknown option: $1" >&2
            exit 1
            ;;
    esac
done

find_bin() {
    if [ -x "$REPO_DIR/target/release/bifrost" ]; then
        echo "$REPO_DIR/target/release/bifrost"
    elif command -v bifrost >/dev/null 2>&1; then
        command -v bifrost
    else
        echo ""
    fi
}

ensure_built() {
    local bin
    bin="$(find_bin)"
    if [ -z "$bin" ]; then
        echo "[bifrost-broker] Building release binary..."
        (cd "$REPO_DIR" && cargo build --release)
    fi
}

is_running() {
    if [ -f "$PID_FILE" ]; then
        local pid
        pid="$(cat "$PID_FILE" 2>/dev/null || true)"
        if [ -n "$pid" ] && kill -0 "$pid" 2>/dev/null; then
            return 0
        fi
    fi
    return 1
}

start_broker() {
    mkdir -p "$BIFROST_DIR"
    chmod 0700 "$BIFROST_DIR"
    if is_running; then
        echo "[bifrost-broker] Already running (pid $(cat "$PID_FILE"))."
        return 0
    fi
    ensure_built
    local bin
    bin="$(find_bin)"
    nohup "$bin" broker "${TLS_ARG[@]}" "${PORT_ARG[@]}" >> "$LOG_FILE" 2>&1 &
    echo $! > "$PID_FILE"
    chmod 0600 "$PID_FILE"
    echo "[bifrost-broker] Started (pid $!, log $LOG_FILE)."
}

stop_broker() {
    if is_running; then
        local pid
        pid="$(cat "$PID_FILE")"
        kill "$pid" 2>/dev/null || true
        rm -f "$PID_FILE"
        echo "[bifrost-broker] Stopped (pid $pid)."
    else
        rm -f "$PID_FILE"
        echo "[bifrost-broker] Not running."
    fi
}

install_cron() {
    local self_path
    self_path="$SCRIPT_DIR/setup-broker.sh"
    local existing
    existing="$(crontab -l 2>/dev/null || true)"
    local filtered
    filtered="$(printf '%s\n' "$existing" | grep -v "$CRON_TAG" || true)"
    local new_cron
    new_cron="${filtered}
@reboot $self_path ensure ${PORT_ARG[*]:-} $CRON_TAG
*/5 * * * * $self_path ensure ${PORT_ARG[*]:-} $CRON_TAG"
    printf '%s\n' "$new_cron" | sed '/^$/d' | crontab -
    echo "[bifrost-broker] Cron watchdog installed (@reboot + every 5m)."
}

uninstall_cron() {
    local existing
    existing="$(crontab -l 2>/dev/null || true)"
    printf '%s\n' "$existing" | grep -v "$CRON_TAG" | crontab - || true
    echo "[bifrost-broker] Cron watchdog removed."
}

case "$CMD" in
    setup)
        start_broker
        install_cron
        ;;
    start)
        start_broker
        ;;
    stop)
        stop_broker
        ;;
    restart)
        stop_broker
        start_broker
        ;;
    status)
        if is_running; then
            echo "[bifrost-broker] Running (pid $(cat "$PID_FILE"))."
        else
            echo "[bifrost-broker] Stopped."
        fi
        ;;
    ensure)
        if ! is_running; then
            start_broker
        fi
        ;;
    install-cron)
        install_cron
        ;;
    uninstall-cron)
        uninstall_cron
        ;;
    *)
        echo "Usage: $0 [setup|start|stop|restart|status|ensure|install-cron|uninstall-cron] [--port PORT] [--self-signed|--plain-http]" >&2
        exit 1
        ;;
esac
