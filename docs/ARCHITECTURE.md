# Bifrost Architecture

## Overview
Bifrost consists of a single static binary (`bifrost`) with three runtime roles:
1. **`bifrost broker`**: Multi-tenant HTTPS/WebSocket server managing queue registrations, rate limits, in-memory event routing, and `~/.bifrost/queues.json` persistence.
2. **`bifrost pub` / `register` / `status` / `delete`**: CLI client for shell scripts and operators.
3. **`bifrost sub`**: Persistent WebSocket daemon that executes allowlisted local handlers and returns `exit_code`, `stdout`, and `stderr`.

## Delivery Semantics
- **Automatic 1:1 or 1:Many Broadcast**:
  - When **1 subscriber** is connected, both `--async` and `--wait` (sync RPC) are supported.
  - When **multiple subscribers** are connected to the same `queue_id`, `--async` events automatically fan out to **all** connected subscribers (zero-copy `Arc<String>`), and `--wait` is disallowed (`409 Conflict`).
- **Offline Buffering (`--async`)**: Events published while no subscriber is connected are buffered in a bounded per-queue ring buffer (default: 64 events, 5-minute TTL) and flushed when a subscriber connects.
- **Synchronous RPC (`--wait`)**: Fails fast (`503 Service Unavailable`) if no subscriber is online, or `409 Conflict` if multiple subscribers are online. Otherwise, registers a per-queue `oneshot` channel keyed by `correlation_id` and awaits the subscriber's `WsClientMessage::Response` up to `timeout_ms`.
