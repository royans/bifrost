use crate::auth::generate_correlation_id;
use crate::broker::registry::now_unix_secs;
use crate::protocol::{PublishResponse, WsServerMessage};
use std::collections::{HashMap, VecDeque};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use tokio::sync::{mpsc, oneshot};

const SUBSCRIBER_CHANNEL_CAP: usize = 32;

#[derive(Debug, Clone)]
pub struct SubscriberResponse {
    pub exit_code: i32,
    pub stdout: String,
    pub stderr: String,
    pub timed_out: bool,
}

struct SubscriberConn {
    id: u64,
    tx: mpsc::Sender<Arc<String>>,
}

struct BufferedEvent {
    payload: Arc<String>,
    expires_at: Instant,
}

#[derive(Default)]
struct QueueRuntime {
    subscribers: Vec<SubscriberConn>,
    offline_buffer: VecDeque<BufferedEvent>,
    pending_waits: HashMap<String, oneshot::Sender<SubscriberResponse>>,
}

#[derive(Debug)]
pub enum DispatchError {
    NoSubscriberOnline,
    WaitNotAllowedInBroadcast,
    TooManyInflightWaits,
    SubscriberTimeout,
    SubscriberDisconnected,
}

pub struct EventRouter {
    queues: Mutex<HashMap<String, QueueRuntime>>,
    next_sub_id: AtomicU64,
    max_offline_events: usize,
    offline_ttl: Duration,
    max_inflight_waits: usize,
    max_subscribers_per_queue: usize,
}

impl EventRouter {
    pub fn new(
        max_offline_events: usize,
        offline_ttl_secs: u64,
        max_inflight_waits: usize,
        max_subscribers_per_queue: usize,
    ) -> Self {
        Self {
            queues: Mutex::new(HashMap::new()),
            next_sub_id: AtomicU64::new(1),
            max_offline_events,
            offline_ttl: Duration::from_secs(offline_ttl_secs),
            max_inflight_waits,
            max_subscribers_per_queue,
        }
    }

    pub fn register_subscriber(
        &self,
        queue_id: &str,
    ) -> Option<(u64, mpsc::Receiver<Arc<String>>)> {
        let mut map = self.queues.lock().unwrap();
        let rt = map.entry(queue_id.to_string()).or_default();
        if rt.subscribers.len() >= self.max_subscribers_per_queue {
            return None;
        }

        let sub_id = self.next_sub_id.fetch_add(1, Ordering::Relaxed);
        let (tx, rx) = mpsc::channel(SUBSCRIBER_CHANNEL_CAP);

        // Flush non-expired offline events to this newly connected subscriber
        let now = Instant::now();
        while let Some(ev) = rt.offline_buffer.pop_front() {
            if ev.expires_at > now {
                let _ = tx.try_send(ev.payload);
            }
        }

        rt.subscribers.push(SubscriberConn { id: sub_id, tx });
        Some((sub_id, rx))
    }

    pub fn unregister_subscriber(&self, queue_id: &str, sub_id: u64) {
        let mut map = self.queues.lock().unwrap();
        if let Some(rt) = map.get_mut(queue_id) {
            rt.subscribers.retain(|s| s.id != sub_id);
        }
    }

    pub fn online_subscriber_count(&self, queue_id: &str) -> usize {
        let map = self.queues.lock().unwrap();
        map.get(queue_id).map_or(0, |rt| rt.subscribers.len())
    }

    pub fn queue_stats(&self, queue_id: &str) -> (usize, usize, usize) {
        let map = self.queues.lock().unwrap();
        if let Some(rt) = map.get(queue_id) {
            let now = Instant::now();
            let buffered = rt
                .offline_buffer
                .iter()
                .filter(|e| e.expires_at > now)
                .count();
            (rt.subscribers.len(), buffered, rt.pending_waits.len())
        } else {
            (0, 0, 0)
        }
    }

    pub fn complete_wait(
        &self,
        queue_id: &str,
        correlation_id: &str,
        resp: SubscriberResponse,
    ) -> bool {
        let mut map = self.queues.lock().unwrap();
        if let Some(rt) = map.get_mut(queue_id) {
            if let Some(tx) = rt.pending_waits.remove(correlation_id) {
                let _ = tx.send(resp);
                return true;
            }
        }
        false
    }

    pub fn remove_queue(&self, queue_id: &str) {
        let mut map = self.queues.lock().unwrap();
        map.remove(queue_id);
    }

    pub async fn dispatch_event(
        &self,
        queue_id: &str,
        event_id: String,
        metadata: String,
        wait: bool,
        timeout: Duration,
    ) -> Result<PublishResponse, DispatchError> {
        let correlation_id = generate_correlation_id();
        let msg = WsServerMessage::Event {
            correlation_id: correlation_id.clone(),
            event_id,
            metadata,
            reply_expected: wait,
            published_at: now_unix_secs(),
        };
        let payload = Arc::new(serde_json::to_string(&msg).unwrap_or_default());

        if !wait {
            let mut map = self.queues.lock().unwrap();
            let rt = map.entry(queue_id.to_string()).or_default();
            if !rt.subscribers.is_empty() {
                let mut delivered = 0usize;
                for sub in &rt.subscribers {
                    if sub.tx.try_send(Arc::clone(&payload)).is_ok() {
                        delivered += 1;
                    }
                }
                return Ok(PublishResponse {
                    accepted: true,
                    correlation_id,
                    delivered_to: Some(delivered),
                    exit_code: None,
                    stdout: None,
                    stderr: None,
                    timed_out: None,
                });
            }
            // Buffer offline if configured
            if self.max_offline_events > 0 {
                let now = Instant::now();
                while rt
                    .offline_buffer
                    .front()
                    .is_some_and(|e| e.expires_at <= now)
                {
                    rt.offline_buffer.pop_front();
                }
                if rt.offline_buffer.len() >= self.max_offline_events {
                    rt.offline_buffer.pop_front();
                }
                rt.offline_buffer.push_back(BufferedEvent {
                    payload,
                    expires_at: now + self.offline_ttl,
                });
            }
            return Ok(PublishResponse {
                accepted: true,
                correlation_id,
                delivered_to: Some(0),
                exit_code: None,
                stdout: None,
                stderr: None,
                timed_out: None,
            });
        }

        // Synchronous --wait path (only allowed when exactly 1 subscriber is connected)
        let rx = {
            let mut map = self.queues.lock().unwrap();
            let rt = map.entry(queue_id.to_string()).or_default();
            if rt.subscribers.is_empty() {
                return Err(DispatchError::NoSubscriberOnline);
            }
            if rt.subscribers.len() > 1 {
                return Err(DispatchError::WaitNotAllowedInBroadcast);
            }
            if rt.pending_waits.len() >= self.max_inflight_waits {
                return Err(DispatchError::TooManyInflightWaits);
            }
            let (tx, rx) = oneshot::channel();
            rt.pending_waits.insert(correlation_id.clone(), tx);
            if rt.subscribers[0].tx.try_send(payload).is_err() {
                rt.pending_waits.remove(&correlation_id);
                return Err(DispatchError::NoSubscriberOnline);
            }
            rx
        };

        match tokio::time::timeout(timeout, rx).await {
            Ok(Ok(resp)) => Ok(PublishResponse {
                accepted: true,
                correlation_id,
                delivered_to: Some(1),
                exit_code: Some(resp.exit_code),
                stdout: Some(resp.stdout),
                stderr: Some(resp.stderr),
                timed_out: Some(resp.timed_out),
            }),
            Ok(Err(_)) => {
                let mut map = self.queues.lock().unwrap();
                if let Some(rt) = map.get_mut(queue_id) {
                    rt.pending_waits.remove(&correlation_id);
                }
                Err(DispatchError::SubscriberDisconnected)
            }
            Err(_) => {
                let mut map = self.queues.lock().unwrap();
                if let Some(rt) = map.get_mut(queue_id) {
                    rt.pending_waits.remove(&correlation_id);
                }
                Err(DispatchError::SubscriberTimeout)
            }
        }
    }
}
