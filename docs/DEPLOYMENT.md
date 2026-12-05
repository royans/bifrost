# Bifrost Deployment Guide

## 1. Quick Broker Setup with Cron Watchdog (Recommended)
Run as your non-root service user:
```bash
./scripts/setup-broker.sh setup
```
This builds `target/release/bifrost`, starts `bifrost broker` on `0.0.0.0:9443` with auto-generated TLS certs in `~/.bifrost/tls/`, and installs `@reboot` + `*/5 * * * *` cron watchdog entries.

## 2. Optional Let's Encrypt (Certbot) TLS
```bash
sudo ./scripts/setup-tls.sh bifrost.flagthis.com
./scripts/setup-broker.sh restart
```
`setup-tls.sh` copies `fullchain.pem`/`privkey.pem` into `~/.bifrost/tls/` and ensures all files remain owned by your non-root service user (`0600`).

## 3. Behind Caddy / Nginx
Run `bifrost broker` on loopback in `--plain-http` mode with `--trusted-proxy 127.0.0.1/32`:
```bash
bifrost broker \
  --listen 127.0.0.1:9443 \
  --plain-http \
  --trusted-proxy 127.0.0.1/32
```
Caddyfile example:
```text
bifrost.flagthis.com {
    reverse_proxy 127.0.0.1:9443
}
```

## 4. Configuration (`~/.bifrost/broker.toml`)
All settings can be persisted in `~/.bifrost/broker.toml`:
```toml
listen_addr = "0.0.0.0:9443"
max_total_queues = 10000
max_queues_per_ip = 40
registrations_per_ip_per_hour = 20
registrations_per_ip_per_min = 5
events_per_channel_per_min = 60
events_burst = 10
unused_queue_ttl_secs = 86400
idle_queue_ttl_secs = 604800
```
