# Bifrost

A lightweight, secure, multi-tenant **pub/sub command-bridge** in Rust that lets two systems (a publisher and a subscriber behind NAT/firewalls) communicate and execute allowlisted local scripts via a public cloud broker.

## Simple Setup Guide

A **public broker is already running at `https://bifrost.flagthis.com:9443`** and is used by default — you do **not** need to host your own server to get started. All config, keys, and certs are stored locally in `~/.bifrost/`, and you can override the broker or port anytime with `--broker` / `--port`.

### 1. Install
```bash
git clone https://github.com/royans/bifrost.git && cd bifrost
cargo install --path .
```

### 2. Register a Queue
```bash
bifrost register
```
*(Auto-saves `pub_token` to `~/.bifrost/publisher.toml` and prints your `queue_id`, `sub_token`, and ready-to-run subscriber command.)*

### 3. Start the Subscriber
```bash
BIFROST_SUB_TOKEN="sub_..." bifrost sub -q q_... -H ping=./examples/handler.sh --save
# Next time, simply run:
bifrost sub
```

### 4. Publish Events
```bash
# Fire-and-forget:
bifrost pub ping "hello"

# Wait for subscriber output & exit code:
bifrost pub ping "hello" -w
```

## Queue Handler Templates (`~/.bifrost/queue/`)

`bifrost` includes inactive handler templates in [templates/](templates/) (`.queue.template` files, similar to Apache vhost configs).

To activate a handler on your subscriber machine, copy it into `~/.bifrost/queue/` without the `.template` suffix:
```bash
mkdir -p ~/.bifrost/queue
cp templates/command.queue.template ~/.bifrost/queue/command.queue
```
`bifrost sub` automatically discovers all `*.queue` files in `~/.bifrost/queue/` (no `-H` flag needed) and hot-reloads edits immediately:
```toml
[commands]
uptime = ["uptime"]
date   = ["date"]
uname  = ["uname", "-a"]
```
*(Add any new command like `uname = ["uname", "-a"]` to `~/.bifrost/queue/command.queue` — it's executed directly without `sh -c`. `ping` is also built in and always returns `pong`.)*

## Demo: Remote Command Bridge

Test `bifrost` end-to-end across two machines using [examples/demo-command-handler.sh](examples/demo-command-handler.sh) and [examples/demo-publisher.sh](examples/demo-publisher.sh):

1. **Subscriber machine** (allowlists `command` with a safe `case` allowlist):
   ```bash
   BIFROST_SUB_TOKEN="sub_..." bifrost sub -q q_... \
     -H command=./examples/demo-command-handler.sh --save
   ```
2. **Publisher machine** (runs `uptime`, `date`, `freemem`, `disk` and prints output immediately):
   ```bash
   bifrost pub command "uptime" -w
   bifrost pub command "date" -w
   bifrost pub command "freemem" -w
   # Or run the full demo script:
   ./examples/demo-publisher.sh
   ```

Or run the **all-in-one colored vertical split-screen demo** (auto-registers, starts publisher + subscriber side-by-side with timestamps, and cleans up):
```bash
./examples/live-split-demo.sh
```

Or try the **interactive limited remote shell** (type commands on the left pane and watch the subscriber execute them live on the right):
```bash
./examples/interactive-shell-demo.sh
```

---

```text
+-----------------------+       HTTPS POST        +------------------------+
| Publisher Shell/CLI   | ----------------------> |  bifrost broker        |
| (bifrost pub ...)     |   Bearer <pub_token>    |  (TLS 1.3 + RateLimit) |
+-----------------------+                         +-----------+------------+
                                                              ^
                                                  WSS Stream  | Bearer <sub_token>
                                                              v
+-----------------------+   Direct exec (stdin)   +------------------------+
| Allowlisted Script    | <---------------------- |  bifrost sub           |
| (/opt/handlers/...)   |   stdout/stderr + code  |  (Persistent Daemon)   |
+-----------------------+                         +------------------------+
```

## Features

- **Simple Pub/Sub + Request-Reply**:
  - Register a queue and receive a `queue_id`, `pub_token`, and `sub_token`.
  - Publish an `event_id` + up to **1 KB** of metadata from shell scripts (`--async` fire-and-forget or `--wait` to receive subscriber `stdout`, `stderr`, and exit code).
- **Security-First**:
  - Split capability tokens (`pub_token` vs `sub_token`), hashed at rest with **BLAKE3**, verified in constant time (`subtle`).
  - **Zero shell interpolation** on the subscriber: `event_id` is validated (`[a-zA-Z0-9._-]{1,64}`) and mapped to allowlisted local executables; metadata is passed strictly via `stdin`.
  - TLS 1.3 (`rustls`) or trusted-proxy HTTP mode (`X-Forwarded-For` / `CF-Connecting-IP` only from `trusted_proxies` CIDRs).
- **Public-Service Ready**:
  - Per-IP queue quotas (with IPv6 `/64` normalization), per-channel token-bucket rate limits, global queue caps, bounded offline buffers, and idle queue TTL eviction.
- **Clean Local State**:
  - All config, keys, TLS certs, and persisted queue metadata live in `~/.bifrost/` with `0700`/`0600` permissions.
  - `bifrost pub` and `bifrost sub` check once every 24 hours if a newer version is available on the broker (disable with `BIFROST_NO_UPDATE_CHECK=1`).
- **Automatic 1:Many Broadcast**:
  - Multiple subscribers on the same `queue_id` automatically receive `--async` events via fan-out (`--wait` is disallowed in multi-subscriber mode).

## Running Your Own Broker (Optional)

If you prefer to self-host instead of using the public broker at `https://bifrost.flagthis.com:9443`:

```bash
# Start with defaults (0.0.0.0:9443, auto-generated TLS cert in ~/.bifrost/tls/):
bifrost broker

# Or with a custom port / Let's Encrypt certs:
bifrost broker --port 9443 --tls-cert /etc/letsencrypt/live/example.com/fullchain.pem --tls-key /etc/letsencrypt/live/example.com/privkey.pem
```

## Documentation
- [AI-Safe Usage Guide](docs/AI_USAGE.md)
- [Design Document](docs/DESIGN.md)
- [Architecture](docs/ARCHITECTURE.md)
- [Security & Threat Model](docs/SECURITY.md)
- [Deployment Guide](docs/DEPLOYMENT.md)
