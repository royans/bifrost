use crate::auth::normalize_ip_bucket;
use http::HeaderMap;
use ipnet::IpNet;
use std::collections::HashMap;
use std::net::IpAddr;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Mutex;
use std::time::{Duration, Instant};

/// Extract the client IP address.
/// Only trusts `CF-Connecting-IP` or `X-Forwarded-For` when `peer_ip` is in `trusted_proxies`.
pub fn extract_client_ip(
    peer_ip: IpAddr,
    headers: &HeaderMap,
    trusted_proxies: &[IpNet],
) -> IpAddr {
    let is_trusted = trusted_proxies.iter().any(|net| net.contains(&peer_ip));
    if !is_trusted {
        return peer_ip;
    }

    if let Some(cf_ip) = headers
        .get("cf-connecting-ip")
        .and_then(|v| v.to_str().ok())
    {
        if let Ok(parsed) = cf_ip.trim().parse::<IpAddr>() {
            return parsed;
        }
    }

    if let Some(xff) = headers.get("x-forwarded-for").and_then(|v| v.to_str().ok()) {
        // Walk from rightmost to leftmost, picking the first IP not in trusted_proxies
        for part in xff.rsplit(',') {
            if let Ok(parsed) = part.trim().parse::<IpAddr>() {
                if !trusted_proxies.iter().any(|net| net.contains(&parsed)) {
                    return parsed;
                }
            }
        }
        // Fallback to leftmost if all were trusted
        if let Some(first) = xff.split(',').next() {
            if let Ok(parsed) = first.trim().parse::<IpAddr>() {
                return parsed;
            }
        }
    }

    peer_ip
}

#[derive(Debug, Clone)]
pub struct TokenBucket {
    tokens: f64,
    capacity: f64,
    refill_per_sec: f64,
    last_refill: Instant,
}

impl TokenBucket {
    pub fn new(capacity: f64, refill_per_sec: f64) -> Self {
        Self {
            tokens: capacity,
            capacity,
            refill_per_sec,
            last_refill: Instant::now(),
        }
    }

    pub fn try_consume(&mut self, amount: f64) -> bool {
        let now = Instant::now();
        let elapsed = now.duration_since(self.last_refill).as_secs_f64();
        self.tokens = (self.tokens + elapsed * self.refill_per_sec).min(self.capacity);
        self.last_refill = now;
        if self.tokens >= amount {
            self.tokens -= amount;
            true
        } else {
            false
        }
    }
}

pub struct RateLimiter {
    http_per_ip: Mutex<HashMap<IpAddr, TokenBucket>>,
    reg_per_ip: Mutex<HashMap<IpAddr, TokenBucket>>,
    reg_per_ip_min: Mutex<HashMap<IpAddr, TokenBucket>>,
    events_per_queue: Mutex<HashMap<String, TokenBucket>>,
    fanout_per_queue: Mutex<HashMap<String, TokenBucket>>,
    ws_per_ip: Mutex<HashMap<IpAddr, usize>>,
    total_ws: AtomicUsize,

    http_cap: f64,
    http_refill: f64,
    reg_cap: f64,
    reg_refill: f64,
    reg_min_cap: f64,
    reg_min_refill: f64,
    event_cap: f64,
    event_refill: f64,
    fanout_cap: f64,
    fanout_refill: f64,
    max_ws_per_ip: usize,
    max_total_ws: usize,
}

impl RateLimiter {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        http_per_min: u32,
        reg_per_hour: u32,
        reg_per_min: u32,
        events_per_min: u32,
        events_burst: u32,
        max_ws_per_ip: usize,
        max_total_ws: usize,
        fanout_per_min: u32,
    ) -> Self {
        Self {
            http_per_ip: Mutex::new(HashMap::new()),
            reg_per_ip: Mutex::new(HashMap::new()),
            reg_per_ip_min: Mutex::new(HashMap::new()),
            events_per_queue: Mutex::new(HashMap::new()),
            fanout_per_queue: Mutex::new(HashMap::new()),
            ws_per_ip: Mutex::new(HashMap::new()),
            total_ws: AtomicUsize::new(0),
            http_cap: http_per_min.max(1) as f64,
            http_refill: (http_per_min.max(1) as f64) / 60.0,
            reg_cap: reg_per_hour.max(1) as f64,
            reg_refill: (reg_per_hour.max(1) as f64) / 3600.0,
            reg_min_cap: reg_per_min.max(1) as f64,
            reg_min_refill: (reg_per_min.max(1) as f64) / 60.0,
            event_cap: events_burst.max(1) as f64,
            event_refill: (events_per_min.max(1) as f64) / 60.0,
            fanout_cap: fanout_per_min.max(1) as f64,
            fanout_refill: (fanout_per_min.max(1) as f64) / 60.0,
            max_ws_per_ip,
            max_total_ws,
        }
    }

    const MAX_IP_BUCKETS: usize = 100_000;

    pub fn allow_http(&self, ip: IpAddr) -> bool {
        let bucket_ip = normalize_ip_bucket(ip);
        let mut map = self.http_per_ip.lock().unwrap_or_else(|e| e.into_inner());
        if !map.contains_key(&bucket_ip) && map.len() >= Self::MAX_IP_BUCKETS {
            let now = Instant::now();
            map.retain(|_, b| now.duration_since(b.last_refill) < Duration::from_secs(300));
            if map.len() >= Self::MAX_IP_BUCKETS {
                return false;
            }
        }
        let bucket = map
            .entry(bucket_ip)
            .or_insert_with(|| TokenBucket::new(self.http_cap, self.http_refill));
        bucket.try_consume(1.0)
    }

    pub fn allow_register(&self, ip: IpAddr) -> bool {
        let bucket_ip = normalize_ip_bucket(ip);
        {
            let mut min_map = self
                .reg_per_ip_min
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            if !min_map.contains_key(&bucket_ip) && min_map.len() >= Self::MAX_IP_BUCKETS {
                let now = Instant::now();
                min_map.retain(|_, b| now.duration_since(b.last_refill) < Duration::from_secs(300));
                if min_map.len() >= Self::MAX_IP_BUCKETS {
                    return false;
                }
            }
            let min_bucket = min_map
                .entry(bucket_ip)
                .or_insert_with(|| TokenBucket::new(self.reg_min_cap, self.reg_min_refill));
            if !min_bucket.try_consume(1.0) {
                return false;
            }
        }
        let mut map = self.reg_per_ip.lock().unwrap_or_else(|e| e.into_inner());
        if !map.contains_key(&bucket_ip) && map.len() >= Self::MAX_IP_BUCKETS {
            let now = Instant::now();
            map.retain(|_, b| now.duration_since(b.last_refill) < Duration::from_secs(300));
            if map.len() >= Self::MAX_IP_BUCKETS {
                return false;
            }
        }
        let bucket = map
            .entry(bucket_ip)
            .or_insert_with(|| TokenBucket::new(self.reg_cap, self.reg_refill));
        bucket.try_consume(1.0)
    }

    pub fn allow_event(&self, queue_id: &str) -> bool {
        let mut map = self.events_per_queue.lock().unwrap();
        let bucket = map
            .entry(queue_id.to_string())
            .or_insert_with(|| TokenBucket::new(self.event_cap, self.event_refill));
        bucket.try_consume(1.0)
    }

    pub fn allow_fanout(&self, queue_id: &str, deliveries: usize) -> bool {
        let mut map = self.fanout_per_queue.lock().unwrap();
        let bucket = map
            .entry(queue_id.to_string())
            .or_insert_with(|| TokenBucket::new(self.fanout_cap, self.fanout_refill));
        bucket.try_consume((deliveries.max(1) as f64).min(self.fanout_cap))
    }

    pub fn acquire_ws(&self, ip: IpAddr) -> bool {
        let prev = self.total_ws.fetch_add(1, Ordering::Relaxed);
        if prev >= self.max_total_ws {
            self.total_ws.fetch_sub(1, Ordering::Relaxed);
            return false;
        }
        let bucket_ip = normalize_ip_bucket(ip);
        let mut map = self.ws_per_ip.lock().unwrap();
        let count = map.entry(bucket_ip).or_insert(0);
        if *count >= self.max_ws_per_ip {
            self.total_ws.fetch_sub(1, Ordering::Relaxed);
            return false;
        }
        *count += 1;
        true
    }

    pub fn release_ws(&self, ip: IpAddr) {
        self.total_ws.fetch_sub(1, Ordering::Relaxed);
        let bucket_ip = normalize_ip_bucket(ip);
        let mut map = self.ws_per_ip.lock().unwrap();
        if let Some(count) = map.get_mut(&bucket_ip) {
            *count = count.saturating_sub(1);
            if *count == 0 {
                map.remove(&bucket_ip);
            }
        }
    }

    /// Purge stale buckets older than `max_idle` to bound memory.
    pub fn cleanup_stale(&self, max_idle: Duration) {
        let now = Instant::now();
        self.http_per_ip
            .lock()
            .unwrap()
            .retain(|_, b| now.duration_since(b.last_refill) < max_idle);
        self.reg_per_ip
            .lock()
            .unwrap()
            .retain(|_, b| now.duration_since(b.last_refill) < max_idle);
        self.reg_per_ip_min
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .retain(|_, b| now.duration_since(b.last_refill) < max_idle);
        self.events_per_queue
            .lock()
            .unwrap()
            .retain(|_, b| now.duration_since(b.last_refill) < max_idle);
        self.fanout_per_queue
            .lock()
            .unwrap()
            .retain(|_, b| now.duration_since(b.last_refill) < max_idle);
    }
}
