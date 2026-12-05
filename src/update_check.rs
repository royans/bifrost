use crate::config::{bifrost_dir, write_secret_file};
use crate::protocol::VersionInfo;
use reqwest::Client;
use serde::{Deserialize, Serialize};
use std::fs;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

const CHECK_INTERVAL_SECS: u64 = 86_400; // 24 hours

#[derive(Debug, Serialize, Deserialize)]
struct UpdateCache {
    last_checked_at: u64,
    latest_version: String,
    latest_sha: String,
}

fn now_secs() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs()
}

pub fn is_stale(local_ver: &str, local_sha: &str, remote_ver: &str, remote_sha: &str) -> bool {
    if local_ver != remote_ver {
        return true;
    }
    local_sha != "unknown" && remote_sha != "unknown" && local_sha != remote_sha
}

/// Checks at most once every 24h against `<broker_url>/v1/version` and prints a
/// recommendation to stderr if the local binary is stale. Never fails or blocks pub/sub.
pub async fn maybe_notify_update(client: &Client, broker_url: &str) {
    if std::env::var("BIFROST_NO_UPDATE_CHECK").as_deref() == Ok("1") {
        return;
    }

    let Ok(dir) = bifrost_dir() else { return };
    let cache_path = dir.join("update_check.json");
    let now = now_secs();

    let cached: Option<UpdateCache> = fs::read_to_string(&cache_path)
        .ok()
        .and_then(|s| serde_json::from_str(&s).ok());

    let (remote_ver, remote_sha) = match cached {
        Some(c) if now.saturating_sub(c.last_checked_at) < CHECK_INTERVAL_SECS => {
            (c.latest_version, c.latest_sha)
        }
        _ => {
            let url = format!("{}/v1/version", broker_url.trim_end_matches('/'));
            let Ok(resp) = client
                .get(&url)
                .timeout(Duration::from_secs(2))
                .send()
                .await
            else {
                return;
            };
            if !resp.status().is_success() {
                return;
            }
            let Ok(info) = resp.json::<VersionInfo>().await else {
                return;
            };
            let new_cache = UpdateCache {
                last_checked_at: now,
                latest_version: info.version.clone(),
                latest_sha: info.git_sha.clone(),
            };
            if let Ok(bytes) = serde_json::to_vec_pretty(&new_cache) {
                let _ = write_secret_file(&cache_path, &bytes);
            }
            (info.version, info.git_sha)
        }
    };

    let local_ver = env!("CARGO_PKG_VERSION");
    let local_sha = env!("BIFROST_GIT_SHA");
    if is_stale(local_ver, local_sha, &remote_ver, &remote_sha) {
        eprintln!(
            "[bifrost] Update available (running v{local_ver} ({local_sha}), server has v{remote_ver} ({remote_sha})). Update with: git pull && cargo install --path ."
        );
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn stale_detection() {
        assert!(!is_stale("0.1.0", "abc1234", "0.1.0", "abc1234"));
        assert!(is_stale("0.1.0", "abc1234", "0.2.0", "abc1234"));
        assert!(is_stale("0.1.0", "abc1234", "0.1.0", "def5678"));
        assert!(!is_stale("0.1.0", "unknown", "0.1.0", "def5678"));
    }
}
