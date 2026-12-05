#!/usr/bin/env bash
# Interactive limited remote shell split-screen demo:
#   - Left pane: interactive `bifrost>` prompt (publisher)
#   - Right pane: live subscriber execution log with millisecond timestamps
#   - Uses Python curses (no tmux required) + non-TTY fallback for piped testing
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_DIR="$(cd "$SCRIPT_DIR/.." && pwd)"
BROKER_URL="${BIFROST_BROKER:-https://bifrost.flagthis.com:9443}"

while [ "$#" -gt 0 ]; do
    case "$1" in
        --broker|-b) BROKER_URL="$2"; shift 2 ;;
        *) echo "Usage: $0 [--broker URL]" >&2; exit 1 ;;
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
if [ -z "$BIN" ] || ! "$BIN" sub --help 2>&1 | grep -q -- "--event-log" || [ "$REPO_DIR/src/main.rs" -nt "$BIN" ]; then
    echo "Building up-to-date bifrost binary..."
    (cd "$REPO_DIR" && cargo build)
    BIN="$REPO_DIR/target/debug/bifrost"
fi

WORK_DIR="$(mktemp -d)"
BIFROST_DIR="${BIFROST_HOME:-$HOME/.bifrost}"
QUEUE_DIR="$BIFROST_DIR/queue"
SUB_LOG="$WORK_DIR/sub.log"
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

REG_JSON=$("$BIN" register -b "$BROKER_URL" --no-save --json)
QID=$(echo "$REG_JSON" | python3 -c "import sys,json; print(json.load(sys.stdin)['queue_id'])")
PUB_TOK=$(echo "$REG_JSON" | python3 -c "import sys,json; print(json.load(sys.stdin)['pub_token'])")
SUB_TOK=$(echo "$REG_JSON" | python3 -c "import sys,json; print(json.load(sys.stdin)['sub_token'])")

# Install templates into ~/.bifrost/queue/ and activate command.queue if not present
mkdir -p "$QUEUE_DIR"
chmod 0700 "$BIFROST_DIR" "$QUEUE_DIR"
cp "$REPO_DIR"/templates/*.queue.template "$QUEUE_DIR/"
if [ ! -f "$QUEUE_DIR/command.queue" ]; then
    cp "$REPO_DIR/templates/command.queue.template" "$QUEUE_DIR/command.queue"
fi

printf 'MAGENTA|[%s] ● SUBSCRIBER connecting (%s)\n' "$(date '+%H:%M:%S.%3N')" "$QID" >> "$SUB_LOG"
printf 'CYAN|[%s] ● CONFIG ~/.bifrost/queue/command.queue\n' "$(date '+%H:%M:%S.%3N')" >> "$SUB_LOG"
BIFROST_SUB_TOKEN="$SUB_TOK" "$BIN" sub -b "$BROKER_URL" -q "$QID" --event-log "$SUB_LOG" >"$WORK_DIR/sub.err" 2>&1 &
SUB_PID=$!

CONNECTED=0
for _ in $(seq 1 25); do
    if ! kill -0 "$SUB_PID" 2>/dev/null; then
        echo "Error: subscriber exited unexpectedly:" >&2
        cat "$WORK_DIR/sub.err" >&2
        exit 1
    fi
    if grep -q "Subscriber connected" "$WORK_DIR/sub.err" 2>/dev/null; then
        CONNECTED=1
        break
    fi
    sleep 0.2
done
if [ "$CONNECTED" -ne 1 ]; then
    echo "Error: subscriber did not connect in time:" >&2
    cat "$WORK_DIR/sub.err" >&2
    exit 1
fi
printf 'GREEN|[%s] ● ONLINE listening...\n' "$(date '+%H:%M:%S.%3N')" >> "$SUB_LOG"

python3 /dev/fd/3 "$BIN" "$BROKER_URL" "$QID" "$PUB_TOK" "$SUB_LOG" "$QUEUE_DIR/command.queue" 3<<'PY'
import curses, datetime, os, subprocess, sys, time, tomllib

bin_path, broker, qid, pub_tok, sub_log, queue_cfg_path = sys.argv[1:7]

def allowed_cmds():
    try:
        with open(queue_cfg_path, "rb") as f:
            data = tomllib.load(f)
        return ", ".join(sorted(data.get("commands", {}).keys()))
    except Exception:
        return "uptime, date, uname, freemem, disk, hostname, whoami"

def ts():
    return datetime.datetime.now().strftime("%H:%M:%S.%f")[:-3]

def run_cmd(cmd):
    env = os.environ.copy()
    env["BIFROST_PUB_TOKEN"] = pub_tok
    env["BIFROST_NO_UPDATE_CHECK"] = "1"
    p = subprocess.run(
        [bin_path, "pub", "-b", broker, "-q", qid, "command", cmd, "-w"],
        env=env, capture_output=True, text=True
    )
    return p.returncode, (p.stdout + p.stderr).splitlines()

def read_sub_lines():
    try:
        with open(sub_log, "r", errors="replace") as f:
            out = []
            for raw in f.read().splitlines():
                if "|" in raw:
                    tag, msg = raw.split("|", 1)
                    out.append((tag, msg))
                else:
                    out.append(("WHITE", raw))
            return out
    except FileNotFoundError:
        return []

if not (sys.stdin.isatty() and sys.stdout.isatty()):
    pub_lines = [("MAGENTA", f"[{ts()}] ● INTERACTIVE SHELL (queue {qid})")]
    for raw in sys.stdin:
        cmd = raw.strip()
        if not cmd:
            continue
        if cmd in ("exit", "quit"):
            pub_lines.append(("CYAN", f"[{ts()}] Bye."))
            break
        if cmd == "help":
            pub_lines.append(("CYAN", f"Allowed: {allowed_cmds()} | help, clear, exit"))
            continue
        pub_lines.append(("YELLOW", f"[{ts()}] bifrost> {cmd}"))
        rc, lines = run_cmd(cmd)
        tag = "GREEN" if rc == 0 else "RED"
        pub_lines.append((tag, f"[{ts()}] ◀ exit={rc}"))
        for l in lines:
            pub_lines.append(("WHITE", f"  {l}"))
    time.sleep(0.2)
    sub_lines = read_sub_lines()
    w = 56
    print(f"{'PUBLISHER SHELL (Left)'.center(w)} │ {'SUBSCRIBER NODE (Right)'.center(w)}")
    print("─" * w + "┼" + "─" * (w + 2))
    for i in range(max(len(pub_lines), len(sub_lines))):
        l = pub_lines[i][1] if i < len(pub_lines) else ""
        r = sub_lines[i][1] if i < len(sub_lines) else ""
        print(f"{l[:w]:<{w}} │ {r[:w]}")
    sys.exit(0)

def main(stdscr):
    curses.start_color()
    curses.use_default_colors()
    curses.init_pair(1, curses.COLOR_YELLOW, -1)
    curses.init_pair(2, curses.COLOR_CYAN, -1)
    curses.init_pair(3, curses.COLOR_GREEN, -1)
    curses.init_pair(4, curses.COLOR_RED, -1)
    curses.init_pair(5, curses.COLOR_MAGENTA, -1)
    curses.init_pair(6, curses.COLOR_BLUE, -1)
    cmap = {
        "YELLOW": curses.color_pair(1) | curses.A_BOLD,
        "CYAN": curses.color_pair(2),
        "GREEN": curses.color_pair(3) | curses.A_BOLD,
        "RED": curses.color_pair(4) | curses.A_BOLD,
        "MAGENTA": curses.color_pair(5) | curses.A_BOLD,
        "BLUE": curses.color_pair(6) | curses.A_BOLD,
        "DIM": curses.A_DIM,
        "WHITE": curses.A_NORMAL,
    }

    stdscr.timeout(200)
    pub_lines = [
        ("MAGENTA", f"[{ts()}] ● LIMITED REMOTE SHELL"),
        ("CYAN", f"Allowed: {allowed_cmds()}"),
        ("DIM", "Local: help, clear, exit (Up/Down for history)"),
    ]
    buf, history, hist_idx = "", [], -1

    while True:
        h, w = stdscr.getmaxyx()
        half = max(20, (w - 3) // 2)
        stdscr.erase()
        stdscr.addstr(0, 0, f"{'PUBLISHER SHELL (Left)':^{half}}"[:half], cmap["YELLOW"])
        stdscr.addstr(0, half + 1, "│", cmap["DIM"])
        stdscr.addstr(0, half + 3, f"{'SUBSCRIBER NODE (Right)':^{half}}"[:half], cmap["BLUE"])
        stdscr.addstr(1, 0, ("─" * half + "┼" + "─" * max(1, w - half - 2))[:w - 1], cmap["DIM"])

        body_h = max(1, h - 4)
        for idx, (tag, msg) in enumerate(pub_lines[-body_h:]):
            stdscr.addstr(2 + idx, 0, msg[:half], cmap.get(tag, curses.A_NORMAL))

        sub_lines = read_sub_lines()
        for idx, (tag, msg) in enumerate(sub_lines[-body_h:]):
            stdscr.addstr(2 + idx, half + 1, "│ ", cmap["DIM"])
            stdscr.addstr(2 + idx, half + 3, msg[:half], cmap.get(tag, curses.A_NORMAL))

        for r in range(2, h - 2):
            if r - 2 >= len(sub_lines[-body_h:]):
                stdscr.addstr(r, half + 1, "│", cmap["DIM"])

        stdscr.addstr(h - 2, 0, ("─" * (w - 1)), cmap["DIM"])
        prompt = f"bifrost> {buf}"
        stdscr.addstr(h - 1, 0, prompt[:w - 1], cmap["YELLOW"])
        stdscr.move(h - 1, min(len(prompt), w - 2))
        stdscr.refresh()

        ch = stdscr.getch()
        if ch == -1:
            continue
        elif ch in (10, 13):
            cmd = buf.strip()
            buf, hist_idx = "", -1
            if not cmd:
                continue
            history.append(cmd)
            if cmd in ("exit", "quit"):
                break
            elif cmd == "clear":
                pub_lines.clear()
            elif cmd == "help":
                pub_lines.append(("CYAN", f"Allowed: {allowed_cmds()}"))
            else:
                pub_lines.append(("YELLOW", f"[{ts()}] bifrost> {cmd}"))
                rc, lines = run_cmd(cmd)
                tag = "GREEN" if rc == 0 else "RED"
                pub_lines.append((tag, f"[{ts()}] ◀ exit={rc}"))
                for l in lines:
                    pub_lines.append(("WHITE", f"  {l}"))
        elif ch in (curses.KEY_BACKSPACE, 127, 8):
            buf = buf[:-1]
        elif ch == curses.KEY_UP and history:
            hist_idx = min(len(history) - 1, hist_idx + 1)
            buf = history[-(hist_idx + 1)]
        elif ch == curses.KEY_DOWN:
            if hist_idx > 0:
                hist_idx -= 1
                buf = history[-(hist_idx + 1)]
            else:
                hist_idx, buf = -1, ""
        elif 32 <= ch <= 126:
            buf += chr(ch)

curses.wrapper(main)
PY
