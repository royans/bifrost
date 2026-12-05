# Bifrost — Design Document

**Bifrost** is a lightweight, secure, multi-tenant pub/sub command-bridge in **Rust** that lets two systems (publisher and subscriber) communicate and execute local handlers across NATs and firewalls via a public cloud broker.

---

## 1. Design Goals & Core Requirements

- **Simple Pub/Sub & Request-Reply**:
  - Publishers register a queue and receive a `queue_id`, `pub_token`, and `sub_token`.
  - Publishers send an `event_id` + up to **1 KB** of metadata from shell scripts or CLI, choosing either **fire-and-forget** (`--async`) or **wait for response** (`--wait`, returning subscriber stdout/stderr and exit code).
  - Subscribers maintain a persistent connection, execute an allowlisted local script/command on each event, and stream output + exit code back to the broker.
- **Public Cloud Multi-Tenancy & Abuse Resistance**:
  - Anyone can create queues and connect, protected by strict per-IP quotas, per-channel token-bucket rate limits, global memory caps, and idle TTL eviction.
- **Security-First**:
  - Split capability tokens, BLAKE3 token hashing at rest, TLS 1.3 (`rustls`), trusted-proxy IP extraction, and **zero shell interpolation** on the subscriber side.
- **Zero-Friction UX & State in `~/.bifrost/`**:
  - Single static `bifrost` binary (`broker`, `register`, `pub`, `sub`, `status`), storing all config, keys, certs, and persisted queue metadata in `~/.bifrost/`.

---

## 2. System Architecture

```mermaid
flowchart LR
    P["Publisher CLI / Shell Script\n(bifrost pub ...)"] -- "HTTPS POST /v1/queues/:id/publish\nAuthorization: Bearer <pub_token>" --> B
    S["Subscriber Daemon\n(bifrost sub ...)"] <-- "WSS /v1/queues/:id/subscribe\nAuthorization: Bearer <sub_token>" --> B
    subgraph Cloud["Public Cloud VPS / Reverse Proxy"]
        B["bifrost broker\n(tokio + hyper + rustls)\n- Rate Limiter\n- Queue Registry (~/.bifrost/queues.json)\n- In-Memory Event Router"]
    end
    S -- "Direct exec (no sh -c)\nenv + stdin" --> H["Allowlisted Local Script\n(/path/to/handler.sh)"]
```

### Key Architectural Choices
1. **Single Unified Binary (`bifrost`)**: Subcommands `broker`, `register`, `pub`, `sub`, `status` share common config, TLS, and protocol types.
2. **Transport**: HTTPS (TLS 1.3 via `rustls`) REST for registration and publishing; WebSocket (`tokio-tungstenite` / `hyper` upgrade) for persistent subscriber streams with ping/pong heartbeats and exponential backoff reconnects.
3. **Delivery Semantics**:
   - **Single-delivery queue**: If multiple subscribers connect to the same `queue_id`, events are dispatched round-robin to one active subscriber so `--wait` responses remain deterministic.
   - **Bounded offline buffer**: Fire-and-forget (`--async`) events published while no subscriber is online are held in a small per-queue ring buffer (default: max 64 events, 5-minute TTL) and flushed on reconnect. Sync (`--wait`) requests fail fast (`503 Service Unavailable`) if no subscriber is connected.
4. **Persistence**: Queue registrations (`queue_id`, `pub_token_hash`, `sub_token_hash`, `created_at`, `last_active_at`, `creator_ip`) are atomically persisted to `~/.bifrost/queues.json` (mode `0600`) so broker restarts do not break existing publisher/subscriber pairs. Transient event buffers and in-flight RPCs live in memory.

---

## 3. Wire Protocol & API

### Endpoints
| Method & Path | Auth | Purpose |
| :--- | :--- | :--- |
| `GET /healthz` | None | Liveness probe (`200 OK`) |
| `POST /v1/queues` | Optional `X-Registration-Key` | Register a new queue; returns `queue_id`, `pub_token`, `sub_token` (shown once) |
| `POST /v1/queues/{queue_id}/publish` | `Bearer <pub_token>` | Publish `{ event_id, metadata, wait, timeout_ms }` |
| `GET /v1/queues/{queue_id}/subscribe` | `Bearer <sub_token>` | WebSocket upgrade for persistent event stream & response delivery |
| `GET /v1/queues/{queue_id}/status` | `Bearer <pub_token>` or `<sub_token>` | Queue stats (online subscribers, buffered count, rate limit remaining) |
| `DELETE /v1/queues/{queue_id}` | `Bearer <pub_token>` | Delete queue and disconnect subscribers |

### WebSocket Frames (JSON)
- **Broker → Subscriber (`event`)**:
  ```json
  {
    "type": "event",
    "correlation_id": "evt_01J...",
    "event_id": "deploy",
    "metadata": "branch=main",
    "reply_expected": true,
    "published_at": 1796400000
  }
  ```
- **Subscriber → Broker (`response`)**:
  ```json
  {
    "type": "response",
    "correlation_id": "evt_01J...",
    "exit_code": 0,
    "stdout": "Deployed successfully\n",
    "stderr": "",
    "timed_out": false
  }
  ```
- **Subscriber → Broker (`ack`)** (for `--async` events, optional internal confirmation) and WebSocket `Ping`/`Pong` keepalives every 20s.

---

## 4. Security & Threat Model

| Threat | Mitigation |
| :--- | :--- |
| **Queue hijacking / event injection** | 128-bit CSPRNG `queue_id` + separate 256-bit `pub_token` and `sub_token`. Server stores only `BLAKE3(token)` and compares with constant-time `subtle::ConstantTimeEq`. |
| **Remote Code Execution (RCE) on subscriber** | Subscriber **never** invokes `sh -c` or interpolates `event_id`/`metadata` into a command string. `event_id` must match `[a-zA-Z0-9._-]{1,64}` and resolve to an explicit allowlisted executable in `~/.bifrost/subscriber.toml` (or optional single `--exec` fallback). Metadata is passed strictly via `stdin` (or `BIFROST_METADATA` env var) with a strict `<= 1024` byte limit. |
| **Runaway / hanging subscriber scripts** | Per-handler execution timeout (default 30s, SIGKILL on expiry) and capped stdout/stderr capture (default 64 KB total). |
| **Memory exhaustion / payload abuse** | Hard HTTP body cap (4 KB on publish, 128 KB on WS response frames), strict 1,024-byte `metadata` cap, bounded offline ring buffer (64 events/queue), bounded in-flight `--wait` requests (10/queue), global `max_total_queues` (default 10,000), idle queue TTL eviction (default 7 days). |
| **Public DoS / spam** | Token-bucket rate limits: per-channel `events_per_minute` (default 60, burst 10), per-IP `max_queues_per_ip` (default 5), per-IP `registrations_per_hour` (default 10), per-IP `max_ws_connections` (default 20), per-IP `http_requests_per_min` (default 120). Slowloris protection via header/read timeouts. |
| **IP rate-limit spoofing behind proxy** | `X-Forwarded-For` / `CF-Connecting-IP` is **ignored** unless the TCP peer IP matches an explicit `trusted_proxies` CIDR list in `~/.bifrost/broker.toml`. |
| **Local secret leakage** | All files in `~/.bifrost/` containing tokens or private keys are created with `0600` permissions (dir `0700`). Pre-commit hook & `.gitignore` block secrets/TOML/PEM files. |

---

## 5. Configuration & Data Layout (`~/.bifrost/`)

```text
~/.bifrost/
├── broker.toml          # Broker listen addr, TLS/proxy mode, rate limits, quotas
├── queues.json          # Persisted queue registry (hashed tokens only, mode 0600)
├── publisher.toml       # Default broker URL + saved queue profiles (queue_id, pub_token)
├── subscriber.toml      # Broker URL, queue_id, sub_token, allowlisted event handlers
└── tls/
    ├── cert.pem         # TLS certificate (Let's Encrypt or auto-generated self-signed)
    └── key.pem          # TLS private key (mode 0600)
```

---

## 6. CLI & Shell Usage Examples

### 1. Run the Cloud Broker
```bash
bifrost broker --listen 0.0.0.0:8443 --self-signed
# Or behind Caddy/Nginx:
bifrost broker --listen 127.0.0.1:8443 --plain-http --trusted-proxies 127.0.0.1/32
```

### 2. Register a Queue (Publisher or Setup)
```bash
bifrost register --broker https://bifrost.example.com:8443 --name my-deploy
# Prints queue_id, pub_token, sub_token and optionally saves pub profile to ~/.bifrost/publisher.toml
```

### 3. Start the Subscriber Daemon
```bash
# Using ~/.bifrost/subscriber.toml (with allowlisted handlers):
bifrost sub

# Or quick one-liner with a single handler script:
bifrost sub --broker https://bifrost.example.com:8443 \
  --queue q_7f9a... --token sub_... \
  --handler deploy=/opt/scripts/deploy.sh \
  --handler ping=/opt/scripts/ping.sh
```

### 4. Publish from a Shell Script
```bash
# Fire-and-forget (exits immediately with 0 if accepted):
bifrost pub --queue q_7f9a... --event notify --meta "build=123" --async

# Synchronous wait (blocks until subscriber finishes; prints stdout/stderr & exits with subscriber's exit code):
bifrost pub --queue q_7f9a... --event deploy --meta "env=prod" --wait --timeout 30s
```

---

## 7. Repository Layout, Docs & Presubmit

```text
bifrost/
├── Cargo.toml
├── Cargo.lock
├── LICENSE                   # MIT
├── README.md                 # Quickstart, architecture, security model, CLI reference
├── .gitignore                # target/, *.pem, *.key, *.toml secrets, .env, etc.
├── .githooks/
│   └── pre-commit            # Secret/key scanner + cargo fmt --check
├── .github/
│   └── workflows/
│       └── ci.yml            # fmt, clippy (-D warnings), test, audit
├── scripts/
│   ├── install-git-hooks.sh  # Configures core.hooksPath=.githooks
│   └── presubmit.sh          # Full local presubmit: fmt, clippy, unit+integration tests
├── docs/
│   ├── ARCHITECTURE.md       # Deep dive on protocol, state machine, delivery guarantees
│   ├── SECURITY.md           # Threat model, hardening checklist, reverse proxy setup
│   └── DEPLOYMENT.md         # Systemd, Docker/Caddy, Let's Encrypt, public broker tuning
├── examples/
│   ├── publisher.sh          # Example shell script using --async and --wait
│   └── handler.sh            # Example safe subscriber handler reading BIFROST_* & stdin
├── src/
│   ├── main.rs               # CLI entrypoint (clap)
│   ├── lib.rs
│   ├── config.rs             # ~/.bifrost/ loading, validation, 0600 permissions
│   ├── protocol.rs           # Wire types, validation (event_id regex, <=1KB metadata)
│   ├── auth.rs               # CSPRNG token gen, BLAKE3 hashing, subtle constant-time verify
│   ├── ratelimit.rs          # Token bucket (per-channel) + per-IP quota & trusted proxy IP
│   ├── tls.rs                # rustls server/client config + rcgen self-signed fallback
│   ├── backoff.rs            # Exponential backoff with jitter for subscriber reconnects
│   ├── broker/
│   │   ├── mod.rs            # Hyper/Axum HTTP + WS server, graceful shutdown
│   │   ├── registry.rs       # Thread-safe queue store + atomic ~/.bifrost/queues.json
│   │   └── router.rs         # Event dispatch, offline ring buffer, --wait oneshot map
│   ├── publisher.rs          # register, pub (--async / --wait), status client logic
│   └── subscriber.rs         # Persistent WS listener, allowlisted Command exec, timeouts
└── tests/
    ├── integration_pubsub.rs # End-to-end broker + sub + pub (--async, --wait, exit codes)
    ├── security_tests.rs     # Auth spoofing, >1KB metadata, RCE/path-traversal, rate limits
    └── ratelimit_tests.rs    # Per-IP quotas, trusted-proxy XFF spoofing, TTL eviction
```

### Presubmit & CI
- `scripts/presubmit.sh` runs:
  1. `cargo fmt --all -- --check`
  2. `cargo clippy --all-targets -- -D warnings`
  3. `cargo test --all-targets`
  4. Secret/credential pattern check on tracked files.
- `.githooks/pre-commit` (installed via `scripts/install-git-hooks.sh`) blocks accidental commits of `.pem`, `.key`, `.env`, `broker.toml`, `publisher.toml`, `subscriber.toml`, `queues.json`, or token literals, and checks formatting.
