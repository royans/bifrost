#!/usr/bin/env bash
# Live colored vertical split-screen demo of bifrost:
#   1) Registers a fresh queue on the broker
#   2) Starts the subscriber (right pane)
#   3) Runs publisher commands one by one (left pane)
#   4) Shows millisecond timestamps, colored flow arrows, and live responses
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_DIR="$(cd "$SCRIPT_DIR/.." && pwd)"
BROKER_URL="${BIFROST_BROKER:-https://bifrost.flagthis.com:9443}"
USE_TMUX=1

while [ "$#" -gt 0 ]; do
    case "$1" in
        --broker|-b) BROKER_URL="$2"; shift 2 ;;
        --no-tmux) USE_TMUX=0; shift ;;
        *) echo "Usage: $0 [--broker URL] [--no-tmux]" >&2; exit 1 ;;
    esac
done

find_bin() {
    if [ -x "$REPO_DIR/target/release/bifrost" ]; then
        echo "$REPO_DIR/target/release/bifrost"
    elif [ -x "$REPO_DIR/target/debug/bifrost" ]; then
        echo "$REPO_DIR/target/debug/bifrost"
    elif command -v bifrost >/dev/null 2>&1; then
        command -v bifrost
    else
        echo ""
    fi
}

BIN="$(find_bin)"
if [ -z "$BIN" ]; then
    echo "Building bifrost..."
    (cd "$REPO_DIR" && cargo build)
    BIN="$(find_bin)"
fi

WORK_DIR="$(mktemp -d)"
export BIFROST_HOME="$WORK_DIR/home"
mkdir -p "$BIFROST_HOME"
PUB_LOG="$WORK_DIR/pub.log"
SUB_LOG="$WORK_DIR/sub.log"
: > "$PUB_LOG"
: > "$SUB_LOG"

SUB_PID=""
cleanup() {
    if [ -n "$SUB_PID" ]; then
        kill "$SUB_PID" 2>/dev/null || true
    fi
    if [ -n "${QID:-}" ] && [ -n "${PUB_TOK:-}" ]; then
        BIFROST_PUB_TOKEN="$PUB_TOK" "$BIN" delete -b "$BROKER_URL" -q "$QID" >/dev/null 2>&1 || true
    fi
    rm -rf "$WORK_DIR"
}
trap cleanup EXIT

# 1) Register queue
REG_JSON=$("$BIN" register -b "$BROKER_URL" --json)
QID=$(echo "$REG_JSON" | python3 -c "import sys,json; print(json.load(sys.stdin)['queue_id'])")
PUB_TOK=$(echo "$REG_JSON" | python3 -c "import sys,json; print(json.load(sys.stdin)['pub_token'])")
SUB_TOK=$(echo "$REG_JSON" | python3 -c "import sys,json; print(json.load(sys.stdin)['sub_token'])")

# 2) Create timestamped, colored subscriber wrapper
SUB_WRAPPER="$WORK_DIR/sub-wrapper.sh"
cat > "$SUB_WRAPPER" <<EOF
#!/usr/bin/env bash
set -uo pipefail
META=\$(cat)
TS=\$(date '+%H:%M:%S.%3N')
printf '\033[36m[%s]\033[0m \033[1;34m◀ RECEIVED\033[0m event=\033[1m%s\033[0m cmd="\033[33m%s\033[0m"\n' "\$TS" "\${BIFROST_EVENT_ID:-}" "\$META" >> "$SUB_LOG"
OUT=\$(printf '%s' "\$META" | "$REPO_DIR/examples/demo-command-handler.sh" 2>&1)
RC=\$?
TS2=\$(date '+%H:%M:%S.%3N')
if [ "\$RC" -eq 0 ]; then
  printf '\033[36m[%s]\033[0m \033[1;32m▶ RESPONDED\033[0m exit=\033[32m0\033[0m\n' "\$TS2" >> "$SUB_LOG"
else
  printf '\033[36m[%s]\033[0m \033[1;31m▶ RESPONDED\033[0m exit=\033[31m%d\033[0m\n' "\$TS2" "\$RC" >> "$SUB_LOG"
fi
while IFS= read -r line; do
  printf '  \033[2m│ %s\033[0m\n' "\$line" >> "$SUB_LOG"
done <<< "\$OUT"
printf '%s\n' "\$OUT"
exit "\$RC"
EOF
chmod +x "$SUB_WRAPPER"

# Start subscriber
printf '\033[36m[%s]\033[0m \033[1;35m● SUBSCRIBER\033[0m connecting to %s (queue %s)\n' "$(date '+%H:%M:%S.%3N')" "$BROKER_URL" "$QID" >> "$SUB_LOG"
BIFROST_SUB_TOKEN="$SUB_TOK" "$BIN" sub -b "$BROKER_URL" -q "$QID" -H command="$SUB_WRAPPER" >/dev/null 2>&1 &
SUB_PID=$!
sleep 1.5
printf '\033[36m[%s]\033[0m \033[1;32m● ONLINE\033[0m listening for events...\n' "$(date '+%H:%M:%S.%3N')" >> "$SUB_LOG"

# 3) Publisher runner
run_publisher() {
    local cmds=("uptime" "date" "freemem" "disk" "hostname" "rm -rf /")
    printf '\033[36m[%s]\033[0m \033[1;35m● PUBLISHER\033[0m queue=%s\n' "$(date '+%H:%M:%S.%3N')" "$QID" >> "$PUB_LOG"
    for cmd in "${cmds[@]}"; do
        local t0 t1
        t0=$(date '+%H:%M:%S.%3N')
        printf '\033[36m[%s]\033[0m \033[1;33m▶ PUBLISH\033[0m bifrost pub command "%s" -w\n' "$t0" "$cmd" >> "$PUB_LOG"

        set +e
        OUT=$(BIFROST_PUB_TOKEN="$PUB_TOK" "$BIN" pub -b "$BROKER_URL" -q "$QID" command "$cmd" -w 2>&1)
        RC=$?
        set -e

        t1=$(date '+%H:%M:%S.%3N')
        if [ "$RC" -eq 0 ]; then
            printf '\033[36m[%s]\033[0m \033[1;32m◀ RESPONSE\033[0m exit=\033[32m0\033[0m\n' "$t1" >> "$PUB_LOG"
        else
            printf '\033[36m[%s]\033[0m \033[1;31m◀ BLOCKED\033[0m exit=\033[31m%d\033[0m\n' "$t1" "$RC" >> "$PUB_LOG"
        fi
        while IFS= read -r line; do
            printf '  \033[37m%s\033[0m\n' "$line" >> "$PUB_LOG"
        done <<< "$OUT"
        sleep 0.7
    done
    printf '\033[36m[%s]\033[0m \033[1;32m✓ DEMO COMPLETE\033[0m\n' "$(date '+%H:%M:%S.%3N')" >> "$PUB_LOG"
}

if [ "$USE_TMUX" -eq 1 ] && command -v tmux >/dev/null 2>&1 && [ -t 1 ]; then
    SESSION="bifrost-demo-$$"
    tmux new-session -d -s "$SESSION" "tail -f '$PUB_LOG'"
    tmux split-window -h -t "$SESSION" "tail -f '$SUB_LOG'"
    run_publisher &
    tmux attach-session -t "$SESSION"
else
    run_publisher &
    PUB_JOB=$!
    python3 - "$PUB_LOG" "$SUB_LOG" "$PUB_JOB" "$BROKER_URL" "$QID" <<'PY'
import os, re, shutil, sys, time

pub_log, sub_log, pub_pid, broker, qid = sys.argv[1], sys.argv[2], int(sys.argv[3]), sys.argv[4], sys.argv[5]
ansi_re = re.compile(r'\x1b\[[0-9;]*m')

def vis_len(s):
    return len(ansi_re.sub('', s))

def pad_ansi(s, width):
    v = vis_len(s)
    if v > width:
        plain = ansi_re.sub('', s)
        return plain[:max(0, width - 1)] + '…'
    return s + ' ' * (width - v)

def render(clear=False):
    cols = shutil.get_terminal_size((120, 30)).columns
    half = max(30, (cols - 3) // 2)
    with open(pub_log, 'r', errors='replace') as f:
        plines = f.read().splitlines()
    with open(sub_log, 'r', errors='replace') as f:
        slines = f.read().splitlines()
    n = max(len(plines), len(slines))
    if clear:
        sys.stdout.write('\x1b[2J\x1b[H')
    header = f"\x1b[1;33m{'PUBLISHER (Machine A)'.center(half)}\x1b[0m │ \x1b[1;34m{'SUBSCRIBER (Machine B)'.center(half)}\x1b[0m"
    sub_hdr = f"\x1b[2m{('via ' + broker).center(half)}\x1b[0m │ \x1b[2m{('queue ' + qid).center(half)}\x1b[0m"
    sep = '─' * half + '┼' + '─' * (half + 2)
    print(header)
    print(sub_hdr)
    print(sep)
    for i in range(n):
        l = pad_ansi(plines[i] if i < len(plines) else '', half)
        r = pad_ansi(slines[i] if i < len(slines) else '', half)
        print(f"{l} │ {r}")
    sys.stdout.flush()

is_tty = sys.stdout.isatty()
while True:
    try:
        os.kill(pub_pid, 0)
        alive = True
    except OSError:
        alive = False
    if is_tty:
        render(clear=True)
    if not alive:
        break
    time.sleep(0.25)

if not is_tty:
    render(clear=False)
else:
    render(clear=True)
PY
    wait "$PUB_JOB" || true
fi
