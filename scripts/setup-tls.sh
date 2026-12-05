#!/usr/bin/env bash
# Optional Let's Encrypt (Certbot) TLS setup for bifrost broker.
# Must be run as root (sudo ./scripts/setup-tls.sh <domain.example.com>).
# Ensures all files in ~/.bifrost/ are owned by the non-root service user, never root.
set -euo pipefail

if [ "$(id -u)" -ne 0 ]; then
    echo "Error: Please run as root: sudo $0 <your-domain.com>" >&2
    exit 1
fi

DOMAIN="${1:-}"
if [ -z "$DOMAIN" ]; then
    echo "Usage: sudo $0 <your-domain.com>" >&2
    exit 1
fi

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_DIR="$(cd "$SCRIPT_DIR/.." && pwd)"

TARGET_USER="${SUDO_USER:-}"
if [ -z "$TARGET_USER" ] || [ "$TARGET_USER" = "root" ]; then
    TARGET_USER="$(stat -c '%U' "$REPO_DIR" 2>/dev/null || echo "root")"
fi
if [ "$TARGET_USER" = "root" ]; then
    echo "Error: Could not determine non-root target user. Run via sudo from your service user." >&2
    exit 1
fi

TARGET_HOME="$(getent passwd "$TARGET_USER" | cut -d: -f6)"
if [ -z "$TARGET_HOME" ] || [ ! -d "$TARGET_HOME" ]; then
    echo "Error: Could not resolve home directory for $TARGET_USER" >&2
    exit 1
fi

if ! command -v certbot >/dev/null 2>&1; then
    echo "[bifrost-tls] Installing certbot..."
    if command -v apt-get >/dev/null 2>&1; then
        apt-get update -qq && apt-get install -y -qq certbot
    elif command -v dnf >/dev/null 2>&1; then
        dnf install -y -q certbot
    elif command -v yum >/dev/null 2>&1; then
        yum install -y -q certbot
    else
        echo "Error: Please install certbot manually." >&2
        exit 1
    fi
fi

echo "[bifrost-tls] Requesting/renewing certificate for $DOMAIN..."
certbot certonly --standalone --non-interactive --agree-tos --register-unsafely-without-email -d "$DOMAIN"

LIVE_DIR="/etc/letsencrypt/live/$DOMAIN"
if [ ! -f "$LIVE_DIR/fullchain.pem" ] || [ ! -f "$LIVE_DIR/privkey.pem" ]; then
    echo "Error: Certificates not found in $LIVE_DIR" >&2
    exit 1
fi

BIFROST_DIR="$TARGET_HOME/.bifrost"
TLS_DIR="$BIFROST_DIR/tls"
if [ -L "$BIFROST_DIR" ] || [ -L "$TLS_DIR" ]; then
    echo "Error: Refusing to operate on symlinked $BIFROST_DIR or $TLS_DIR" >&2
    exit 1
fi
mkdir -p "$TLS_DIR"

rm -f "$TLS_DIR/cert.pem" "$TLS_DIR/key.pem"
install -o "$TARGET_USER" -g "$TARGET_USER" -m 0600 "$LIVE_DIR/fullchain.pem" "$TLS_DIR/cert.pem"
install -o "$TARGET_USER" -g "$TARGET_USER" -m 0600 "$LIVE_DIR/privkey.pem" "$TLS_DIR/key.pem"

# Ensure non-root service user owns ~/.bifrost and can read the certs
chown "$TARGET_USER:$TARGET_USER" "$BIFROST_DIR" "$TLS_DIR"
chmod 0700 "$BIFROST_DIR" "$TLS_DIR"

BROKER_TOML="$BIFROST_DIR/broker.toml"
if [ ! -f "$BROKER_TOML" ]; then
    cat > "$BROKER_TOML" <<EOF
listen_addr = "0.0.0.0:9443"
self_signed = false
tls_cert = "$TLS_DIR/cert.pem"
tls_key = "$TLS_DIR/key.pem"
EOF
    chown "$TARGET_USER:$TARGET_USER" "$BROKER_TOML"
    chmod 0600 "$BROKER_TOML"
fi

echo "[bifrost-tls] Certificates installed to $TLS_DIR (owned by $TARGET_USER, mode 0600)."
