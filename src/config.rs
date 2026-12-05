use anyhow::{Context, Result};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::fs;
use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};

static TMP_SEQ: AtomicU64 = AtomicU64::new(1);

pub const DEFAULT_PORT: u16 = 9443;
pub const DEFAULT_HOST: &str = "bifrost.flagthis.com";
pub const DEFAULT_BROKER_URL: &str = "https://bifrost.flagthis.com:9443";

/// Override the port in an `http(s)://host[:port][/path]` URL.
pub fn apply_port_override(url: &str, port: Option<u16>) -> Result<String> {
    let Some(p) = port else {
        return Ok(url.to_string());
    };
    let (scheme, rest) = url
        .split_once("://")
        .with_context(|| format!("Invalid URL (missing scheme): {url}"))?;
    let (authority, path) = match rest.find('/') {
        Some(idx) => (&rest[..idx], &rest[idx..]),
        None => (rest, ""),
    };
    let host = if authority.starts_with('[') {
        match authority.find(']') {
            Some(end) => &authority[..=end],
            None => anyhow::bail!("Invalid IPv6 authority in URL: {url}"),
        }
    } else {
        authority.split(':').next().unwrap_or(authority)
    };
    Ok(format!("{scheme}://{host}:{p}{path}"))
}

/// Override the port in a `host:port` listen address.
pub fn apply_listen_port(listen_addr: &str, port: Option<u16>) -> String {
    let Some(p) = port else {
        return listen_addr.to_string();
    };
    if listen_addr.starts_with('[') {
        if let Some(end) = listen_addr.find(']') {
            return format!("{}:{p}", &listen_addr[..=end]);
        }
    }
    if let Some((host, _)) = listen_addr.rsplit_once(':') {
        return format!("{host}:{p}");
    }
    format!("{listen_addr}:{p}")
}

/// Returns `~/.bifrost` (or `$BIFROST_HOME` if set, useful for isolated tests).
pub fn bifrost_dir() -> Result<PathBuf> {
    if let Ok(custom) = std::env::var("BIFROST_HOME") {
        if !custom.trim().is_empty() {
            return Ok(PathBuf::from(custom));
        }
    }
    let home = dirs::home_dir().context("Could not determine home directory")?;
    Ok(home.join(".bifrost"))
}

/// Ensure a directory exists with `0700` permissions on Unix.
pub fn ensure_secure_dir(path: &Path) -> Result<()> {
    if !path.exists() {
        fs::create_dir_all(path)
            .with_context(|| format!("Failed to create directory {}", path.display()))?;
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        fs::set_permissions(path, fs::Permissions::from_mode(0o700))
            .with_context(|| format!("Failed to set 0700 permissions on {}", path.display()))?;
    }
    Ok(())
}

/// Atomically write a sensitive file (temp file + fsync + rename) with `0600` permissions on Unix.
pub fn write_secret_file(path: &Path, contents: &[u8]) -> Result<()> {
    if let Some(parent) = path.parent() {
        ensure_secure_dir(parent)?;
    }
    let seq = TMP_SEQ.fetch_add(1, Ordering::Relaxed);
    let tmp_path = path.with_extension(format!("tmp.{}.{seq}", std::process::id()));
    {
        let mut opts = fs::OpenOptions::new();
        opts.write(true).create_new(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            opts.mode(0o600);
        }
        let mut file = opts
            .open(&tmp_path)
            .with_context(|| format!("Failed to create temp file {}", tmp_path.display()))?;
        file.write_all(contents)?;
        file.sync_all()?;
    }
    fs::rename(&tmp_path, path).with_context(|| {
        format!(
            "Failed to rename {} to {}",
            tmp_path.display(),
            path.display()
        )
    })?;
    Ok(())
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct BrokerConfig {
    pub listen_addr: String,
    pub port: Option<u16>,
    pub repo_url: String,
    pub plain_http: bool,
    pub self_signed: bool,
    pub tls_cert: Option<PathBuf>,
    pub tls_key: Option<PathBuf>,
    pub trusted_proxies: Vec<String>,
    pub registration_key: Option<String>,
    pub max_total_queues: usize,
    pub max_queues_per_ip: usize,
    pub registrations_per_ip_per_hour: u32,
    pub registrations_per_ip_per_min: u32,
    pub events_per_channel_per_min: u32,
    pub events_burst: u32,
    pub http_requests_per_ip_per_min: u32,
    pub max_ws_connections_per_ip: usize,
    pub max_total_ws_connections: usize,
    pub max_tcp_connections: usize,
    pub max_subscribers_per_queue: usize,
    pub max_fanout_deliveries_per_min: u32,
    pub max_offline_events_per_queue: usize,
    pub offline_event_ttl_secs: u64,
    pub max_inflight_waits_per_queue: usize,
    pub idle_queue_ttl_secs: u64,
    pub unused_queue_ttl_secs: u64,
}

impl Default for BrokerConfig {
    fn default() -> Self {
        Self {
            listen_addr: format!("0.0.0.0:{DEFAULT_PORT}"),
            port: None,
            repo_url: "https://github.com/royans/bifrost".into(),
            plain_http: false,
            self_signed: true,
            tls_cert: None,
            tls_key: None,
            trusted_proxies: Vec::new(),
            registration_key: None,
            max_total_queues: 10_000,
            max_queues_per_ip: 40,
            registrations_per_ip_per_hour: 20,
            registrations_per_ip_per_min: 5,
            events_per_channel_per_min: 60,
            events_burst: 10,
            http_requests_per_ip_per_min: 120,
            max_ws_connections_per_ip: 20,
            max_total_ws_connections: 10_000,
            max_tcp_connections: 12_000,
            max_subscribers_per_queue: 1000,
            max_fanout_deliveries_per_min: 10_000,
            max_offline_events_per_queue: 64,
            offline_event_ttl_secs: 300,
            max_inflight_waits_per_queue: 10,
            idle_queue_ttl_secs: 7 * 24 * 3600,
            unused_queue_ttl_secs: 24 * 3600,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
#[serde(default)]
pub struct PublisherProfile {
    pub broker_url: String,
    pub port: Option<u16>,
    pub queue_id: String,
    pub pub_token: String,
    pub ca_cert: Option<PathBuf>,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
#[serde(default)]
pub struct PublisherConfig {
    pub default_profile: Option<String>,
    pub profiles: BTreeMap<String, PublisherProfile>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct SubscriberConfig {
    pub broker_url: String,
    pub port: Option<u16>,
    pub queue_id: String,
    pub sub_token: String,
    pub ca_cert: Option<PathBuf>,
    pub insecure: bool,
    pub timeout_secs: u64,
    pub max_concurrency: usize,
    pub max_output_bytes: usize,
    pub env_clear: bool,
    pub default_handler: Option<PathBuf>,
    pub handlers: BTreeMap<String, PathBuf>,
    pub event_log: Option<PathBuf>,
}

impl Default for SubscriberConfig {
    fn default() -> Self {
        Self {
            broker_url: DEFAULT_BROKER_URL.into(),
            port: None,
            queue_id: String::new(),
            sub_token: String::new(),
            ca_cert: None,
            insecure: true,
            timeout_secs: 30,
            max_concurrency: 4,
            max_output_bytes: 65_536,
            env_clear: false,
            default_handler: None,
            handlers: BTreeMap::new(),
            event_log: None,
        }
    }
}

/// Per-event queue handler config loaded from `~/.bifrost/queue/<event_id>.queue`.
#[derive(Debug, Clone, Serialize, Deserialize, Default)]
#[serde(default)]
pub struct QueueHandlerConfig {
    pub description: Option<String>,
    pub timeout_secs: Option<u64>,
    pub script: Option<PathBuf>,
    pub commands: BTreeMap<String, Vec<String>>,
}

pub fn queue_handlers_dir() -> Result<PathBuf> {
    Ok(bifrost_dir()?.join("queue"))
}

/// Load `~/.bifrost/queue/<event_id>.queue` if it exists.
/// `.template` files are intentionally ignored.
pub fn load_queue_handler(event_id: &str) -> Option<QueueHandlerConfig> {
    if crate::protocol::validate_event_id(event_id).is_err() {
        return None;
    }
    let dir = queue_handlers_dir().ok()?;
    let path = dir.join(format!("{event_id}.queue"));
    if !path.is_file() {
        return None;
    }
    let raw = fs::read_to_string(&path).ok()?;
    toml::from_str(&raw).ok()
}

/// List active `*.queue` handler names in `~/.bifrost/queue/`.
pub fn list_active_queue_handlers() -> Vec<String> {
    let Ok(dir) = queue_handlers_dir() else {
        return Vec::new();
    };
    let Ok(entries) = fs::read_dir(dir) else {
        return Vec::new();
    };
    let mut names: Vec<String> = entries
        .flatten()
        .filter_map(|e| {
            let p = e.path();
            if p.is_file() && p.extension().and_then(|s| s.to_str()) == Some("queue") {
                p.file_stem()
                    .and_then(|s| s.to_str())
                    .map(|s| s.to_string())
            } else {
                None
            }
        })
        .collect();
    names.sort();
    names
}

pub fn load_toml_or_default<T: serde::de::DeserializeOwned + Default>(path: &Path) -> Result<T> {
    if !path.exists() {
        return Ok(T::default());
    }
    let raw = fs::read_to_string(path)
        .with_context(|| format!("Failed to read config {}", path.display()))?;
    toml::from_str(&raw).with_context(|| format!("Failed to parse TOML in {}", path.display()))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn port_override_helpers() {
        assert_eq!(
            apply_port_override("https://example.com:9443", Some(7443)).unwrap(),
            "https://example.com:7443"
        );
        assert_eq!(
            apply_port_override("https://[::1]:9443/v1", Some(8000)).unwrap(),
            "https://[::1]:8000/v1"
        );
        assert_eq!(
            apply_listen_port("0.0.0.0:9443", Some(7443)),
            "0.0.0.0:7443"
        );
        assert_eq!(apply_listen_port("[::]:9443", Some(7443)), "[::]:7443");
    }
}
