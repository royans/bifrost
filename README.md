# Bifrost

A lightweight, secure, multi-tenant **pub/sub command-bridge** in Rust that lets two systems (a publisher and a subscriber behind NAT/firewalls) communicate and execute allowlisted local scripts via a public cloud broker.

## Simple Setup Guide

### 1. Build
```bash
git clone https://github.com/royans/bifrost.git && cd bifrost
cargo build --release
# Optional: install into ~/.cargo/bin
cargo install --path .
```

### 2. Start the Broker (on your server)
```bash
# Quick start with self-signed TLS (default port 9443) + cron watchdog:
./scripts/setup-broker.sh setup --self-signed

# Or run directly in foreground (override port with --port):
bifrost broker --listen 0.0.0.0:9443 --self-signed
```

### 3. Register a Queue (creates `queue_id`, `pub_token`, `sub_token`)
```bash
bifrost register --broker https://127.0.0.1:9443 --ca-cert ~/.bifrost/tls/cert.pem --name demo --save
```
*(Copy the printed `queue_id` and `sub_token` for your subscriber; `pub_token` is saved to `~/.bifrost/publisher.toml` under profile `demo`.)*

### 4. Start the Subscriber & Publish a Test Event
On the subscriber machine:
```bash
export BIFROST_SUB_TOKEN="sub_..."
bifrost sub --broker https://127.0.0.1:9443 --ca-cert ~/.bifrost/tls/cert.pem \
  --queue q_... --handler ping=./examples/handler.sh
```

On the publisher machine:
```bash
# Fire-and-forget:
bifrost pub --profile demo --event ping --meta "hello" --async

# Or wait for subscriber output & exit code:
bifrost pub --profile demo --event ping --meta "hello" --wait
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

## Quick Start

### 1. Build
```bash
cargo build --release
# Binary is at target/release/bifrost
```

### 2. Start the Cloud Broker
```bash
# Development / self-signed TLS:
bifrost broker --listen 0.0.0.0:8443 --self-signed

# Production with Let's Encrypt PEM files:
bifrost broker --listen 0.0.0.0:8443 --tls-cert /etc/letsencrypt/live/example.com/fullchain.pem --tls-key /etc/letsencrypt/live/example.com/privkey.pem
```

### 3. Register a Queue
```bash
bifrost register --broker https://bifrost.example.com:8443 --name prod --save
```
This prints `queue_id`, `pub_token`, and `sub_token`, and saves the publisher profile to `~/.bifrost/publisher.toml`.

### 4. Start the Subscriber
```bash
export BIFROST_SUB_TOKEN="sub_..."
bifrost sub \
  --broker https://bifrost.example.com:8443 \
  --queue q_... \
  --handler deploy=/opt/scripts/deploy.sh
```

### 5. Publish Events from a Shell Script
```bash
# Fire-and-forget:
bifrost pub --profile prod --event deploy --meta "branch=main" --async

# Synchronous wait (prints subscriber output and exits with its exit code):
bifrost pub --profile prod --event deploy --meta "branch=main" --wait --timeout-secs 30
```

## Documentation
- [AI-Safe Usage Guide](docs/AI_USAGE.md)
- [Design Document](docs/DESIGN.md)
- [Architecture](docs/ARCHITECTURE.md)
- [Security & Threat Model](docs/SECURITY.md)
- [Deployment Guide](docs/DEPLOYMENT.md)
