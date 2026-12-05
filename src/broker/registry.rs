use crate::auth::{
    generate_pub_token, generate_queue_id, generate_salt, generate_sub_token, hash_ip_bucket,
    hash_token, verify_token,
};
use crate::config::write_secret_file;
use anyhow::{Context, Result};
use base64::engine::general_purpose::STANDARD as B64;
use base64::Engine;
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::fs;
use std::net::IpAddr;
use std::path::{Path, PathBuf};
use std::sync::Mutex;
use std::time::{SystemTime, UNIX_EPOCH};

pub fn now_unix_secs() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs()
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct QueueRecord {
    pub queue_id: String,
    pub pub_token_hash: String,
    pub sub_token_hash: String,
    pub creator_ip_hash: String,
    pub created_at: u64,
    pub last_active_at: u64,
}

#[derive(Debug, Serialize, Deserialize)]
struct PersistedRegistry {
    salt_b64: String,
    queues: HashMap<String, QueueRecord>,
}

#[derive(Debug)]
pub enum RegisterError {
    GlobalQuotaExceeded,
}

#[derive(Debug, Clone)]
pub enum VerifyResult {
    Valid(QueueRecord),
    QueueNotFound,
    InvalidToken,
}

struct RegistryInner {
    salt: [u8; 32],
    queues: HashMap<String, QueueRecord>,
    dirty: bool,
}

pub struct QueueRegistry {
    path: PathBuf,
    max_total_queues: usize,
    max_queues_per_ip: usize,
    idle_ttl_secs: u64,
    unused_ttl_secs: u64,
    inner: Mutex<RegistryInner>,
}

impl QueueRegistry {
    pub fn load_or_init(
        path: &Path,
        max_total_queues: usize,
        max_queues_per_ip: usize,
        idle_ttl_secs: u64,
        unused_ttl_secs: u64,
    ) -> Result<Self> {
        let (salt, queues) = if path.exists() {
            let raw = fs::read_to_string(path)
                .with_context(|| format!("Failed to read {}", path.display()))?;
            let persisted: PersistedRegistry = serde_json::from_str(&raw)
                .with_context(|| format!("Failed to parse {}", path.display()))?;
            let salt_vec = B64
                .decode(persisted.salt_b64.as_bytes())
                .context("Invalid salt_b64 in queues.json")?;
            let mut salt = [0u8; 32];
            if salt_vec.len() == 32 {
                salt.copy_from_slice(&salt_vec);
            } else {
                salt = generate_salt();
            }
            (salt, persisted.queues)
        } else {
            (generate_salt(), HashMap::new())
        };

        Ok(Self {
            path: path.to_path_buf(),
            max_total_queues,
            max_queues_per_ip,
            idle_ttl_secs,
            unused_ttl_secs,
            inner: Mutex::new(RegistryInner {
                salt,
                queues,
                dirty: false,
            }),
        })
    }

    pub fn create_queue(
        &self,
        client_ip: IpAddr,
    ) -> Result<(String, String, String, Vec<String>), RegisterError> {
        let mut inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        let ip_hash = hash_ip_bucket(client_ip, &inner.salt);

        let mut ip_queues: Vec<(String, u64, u64)> = inner
            .queues
            .values()
            .filter(|q| q.creator_ip_hash == ip_hash)
            .map(|q| (q.queue_id.clone(), q.last_active_at, q.created_at))
            .collect();

        let mut evicted = Vec::new();
        if self.max_queues_per_ip > 0 && ip_queues.len() >= self.max_queues_per_ip {
            ip_queues.sort_by_key(|(_, last, created)| (*last, *created));
            let to_evict = ip_queues.len() - self.max_queues_per_ip + 1;
            for (old_id, _, _) in ip_queues.into_iter().take(to_evict) {
                inner.queues.remove(&old_id);
                evicted.push(old_id);
            }
        }

        if inner.queues.len() >= self.max_total_queues {
            return Err(RegisterError::GlobalQuotaExceeded);
        }

        let queue_id = generate_queue_id();
        let pub_token = generate_pub_token();
        let sub_token = generate_sub_token();
        let now = now_unix_secs();

        let record = QueueRecord {
            queue_id: queue_id.clone(),
            pub_token_hash: hash_token(&pub_token),
            sub_token_hash: hash_token(&sub_token),
            creator_ip_hash: ip_hash,
            created_at: now,
            last_active_at: now,
        };

        inner.queues.insert(queue_id.clone(), record);
        inner.dirty = true;
        let _ = Self::save_locked(&self.path, &mut inner);

        Ok((queue_id, pub_token, sub_token, evicted))
    }

    pub fn verify_pub(&self, queue_id: &str, token: &str) -> VerifyResult {
        let mut inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        let Some(rec) = inner.queues.get_mut(queue_id) else {
            return VerifyResult::QueueNotFound;
        };
        if verify_token(token, &rec.pub_token_hash) {
            rec.last_active_at = now_unix_secs();
            let cloned = rec.clone();
            inner.dirty = true;
            VerifyResult::Valid(cloned)
        } else {
            VerifyResult::InvalidToken
        }
    }

    pub fn verify_sub(&self, queue_id: &str, token: &str) -> VerifyResult {
        let mut inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        let Some(rec) = inner.queues.get_mut(queue_id) else {
            return VerifyResult::QueueNotFound;
        };
        if verify_token(token, &rec.sub_token_hash) {
            rec.last_active_at = now_unix_secs();
            let cloned = rec.clone();
            inner.dirty = true;
            VerifyResult::Valid(cloned)
        } else {
            VerifyResult::InvalidToken
        }
    }

    pub fn verify_either(&self, queue_id: &str, token: &str) -> VerifyResult {
        let inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        let Some(rec) = inner.queues.get(queue_id) else {
            return VerifyResult::QueueNotFound;
        };
        if verify_token(token, &rec.pub_token_hash) || verify_token(token, &rec.sub_token_hash) {
            VerifyResult::Valid(rec.clone())
        } else {
            VerifyResult::InvalidToken
        }
    }

    pub fn delete_queue(&self, queue_id: &str, pub_token: &str) -> VerifyResult {
        let mut inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        let Some(rec) = inner.queues.get(queue_id) else {
            return VerifyResult::QueueNotFound;
        };
        if !verify_token(pub_token, &rec.pub_token_hash) {
            return VerifyResult::InvalidToken;
        }
        let cloned = rec.clone();
        inner.queues.remove(queue_id);
        inner.dirty = true;
        let _ = Self::save_locked(&self.path, &mut inner);
        VerifyResult::Valid(cloned)
    }

    pub fn evict_idle(&self) -> Vec<String> {
        let mut inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        let now = now_unix_secs();
        let ttl = self.idle_ttl_secs;
        let unused_ttl = self.unused_ttl_secs;
        let mut evicted = Vec::new();
        inner.queues.retain(|id, rec| {
            let age = now.saturating_sub(rec.last_active_at);
            let limit = if rec.last_active_at == rec.created_at {
                unused_ttl
            } else {
                ttl
            };
            let keep = age < limit;
            if !keep {
                evicted.push(id.clone());
            }
            keep
        });
        if !evicted.is_empty() {
            inner.dirty = true;
        }
        evicted
    }

    pub fn flush_if_dirty(&self) -> Result<()> {
        let mut inner = self.inner.lock().unwrap();
        if inner.dirty {
            Self::save_locked(&self.path, &mut inner)?;
        }
        Ok(())
    }

    fn save_locked(path: &Path, inner: &mut RegistryInner) -> Result<()> {
        let persisted = PersistedRegistry {
            salt_b64: B64.encode(inner.salt),
            queues: inner.queues.clone(),
        };
        let json = serde_json::to_vec_pretty(&persisted)?;
        write_secret_file(path, &json)?;
        inner.dirty = false;
        Ok(())
    }
}
