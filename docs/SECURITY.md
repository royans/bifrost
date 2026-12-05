# Bifrost Security & Threat Model

## 1. Authentication & Capability Separation
- **Split Tokens**: Every queue has a 128-bit `queue_id` and two independent 256-bit CSPRNG tokens (`pub_token` and `sub_token`).
- **At-Rest Hashing**: The broker stores only `BLAKE3(token)` in `~/.bifrost/queues.json` (`0600`) and verifies tokens in constant time using `subtle::ConstantTimeEq`.
- **Token Hygiene**: Prefer `BIFROST_PUB_TOKEN` / `BIFROST_SUB_TOKEN`, `--token-file`, or `~/.bifrost/*.toml` (`0600`) over `--token` CLI flags to avoid exposing tokens in `ps` or shell history.

## 2. Subscriber RCE Prevention
- **No Shell Interpolation**: `bifrost sub` never invokes `sh -c`. It spawns `tokio::process::Command::new(exe)` directly.
- **Allowlisted Handlers**: `event_id` must match `^[a-zA-Z0-9._-]{1,64}$` (no leading `.` or `-`) and resolve to an explicit path in `handlers`, an auto-discovered `~/.bifrost/queue/<event_id>.queue` config (direct `argv` execution, `.template` files are inactive), or `default_handler`.
- **Safe Metadata Passing**: Metadata (`<= 1024` bytes) is written strictly to the child process's `stdin` (never interpolated into args or env).
- **Resource Caps**: Bounded concurrency (`max_concurrency`), `kill_on_drop(true)` with `timeout_secs`, and bounded `64 KB` stdout/stderr pipe reads (`AsyncReadExt::take`) with UTF-8-safe truncation.

## 3. Public Broker DoS & Abuse Controls
- **Per-IP Quotas**: `max_queues_per_ip` (`40`, oldest queue evicted when exceeded), `registrations_per_ip_per_hour` (`20`), `registrations_per_ip_per_min` (`5`), `http_requests_per_ip_per_min` (`120`), `max_ws_connections_per_ip` (`20`). IPv6 addresses are normalized to `/64` prefixes.
- **Trusted-Proxy IP Extraction**: `X-Forwarded-For` / `CF-Connecting-IP` are ignored unless the TCP peer IP matches `trusted_proxies` CIDRs.
- **Per-Channel & Global Caps**: Token bucket per queue (`events_per_channel_per_min` + `events_burst`), fan-out amplification cap (`max_fanout_deliveries_per_min`, `max_subscribers_per_queue`), `max_tcp_connections` (`12,000`) with `10s` TLS handshake timeout, `60s` WebSocket idle timeout, `max_total_ws_connections`, `100,000`-entry IP rate-limit map cap, `max_total_queues`, `unused_queue_ttl_secs` (`24h`), `idle_queue_ttl_secs` (`7d`), and `4 KB` HTTP body / `128 KB` WS frame limits.
