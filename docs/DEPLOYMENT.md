# Bifrost Deployment Guide

## 1. Native TLS (Direct Exposure)
```bash
bifrost broker \
  --listen 0.0.0.0:8443 \
  --tls-cert /etc/letsencrypt/live/bifrost.example.com/fullchain.pem \
  --tls-key /etc/letsencrypt/live/bifrost.example.com/privkey.pem
```

## 2. Behind Caddy / Nginx (Recommended for Public Cloud)
Run `bifrost broker` on loopback in `--plain-http` mode with `--trusted-proxy 127.0.0.1/32`:
```bash
bifrost broker \
  --listen 127.0.0.1:8443 \
  --plain-http \
  --trusted-proxy 127.0.0.1/32
```
Caddyfile example:
```text
bifrost.example.com {
    reverse_proxy 127.0.0.1:8443
}
```

## 3. Configuration (`~/.bifrost/broker.toml`)
All settings can be persisted in `~/.bifrost/broker.toml`:
```toml
listen_addr = "127.0.0.1:8443"
plain_http = true
trusted_proxies = ["127.0.0.1/32"]
max_total_queues = 10000
max_queues_per_ip = 5
events_per_channel_per_min = 60
events_burst = 10
idle_queue_ttl_secs = 604800
```
