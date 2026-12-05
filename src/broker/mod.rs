pub mod registry;
pub mod router;

use crate::config::{bifrost_dir, BrokerConfig};
use crate::protocol::{
    validate_event_id, validate_metadata, validate_queue_id, PublishRequest, QueueStatusResponse,
    RegisterResponse, VersionInfo, WsClientMessage, DEFAULT_WAIT_TIMEOUT_MS, MAX_HTTP_BODY_BYTES,
    MAX_RESPONSE_BYTES, MAX_WAIT_TIMEOUT_MS, MAX_WS_MESSAGE_BYTES,
};
use crate::ratelimit::{extract_client_ip, RateLimiter};
use crate::tls::load_or_generate_server_tls;
use anyhow::{Context, Result};
use axum::extract::ws::{Message, WebSocket, WebSocketUpgrade};
use axum::extract::{ConnectInfo, DefaultBodyLimit, Path as AxumPath, State};
use axum::http::{HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::{delete, get, post};
use axum::{Json, Router};
use futures_util::{SinkExt, StreamExt};
use hyper_util::rt::{TokioExecutor, TokioIo, TokioTimer};
use hyper_util::server::conn::auto::Builder as HyperBuilder;
use hyper_util::service::TowerToHyperService;
use ipnet::IpNet;
use registry::{QueueRegistry, RegisterError, VerifyResult};
use router::{DispatchError, EventRouter, SubscriberResponse};
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;
use subtle::ConstantTimeEq;
use tokio::net::TcpListener;
use tokio::sync::{watch, Semaphore};
use tokio_rustls::TlsAcceptor;
use tower::ServiceExt;

pub struct BrokerState {
    pub config: BrokerConfig,
    pub trusted_proxies: Vec<IpNet>,
    pub registry: QueueRegistry,
    pub router: EventRouter,
    pub limiter: RateLimiter,
}

impl BrokerState {
    pub fn from_config(config: BrokerConfig, queues_path: &std::path::Path) -> Result<Arc<Self>> {
        let trusted_proxies: Vec<IpNet> = config
            .trusted_proxies
            .iter()
            .map(|s| {
                s.parse::<IpNet>()
                    .with_context(|| format!("Invalid trusted_proxies CIDR: {s}"))
            })
            .collect::<Result<Vec<_>>>()?;

        let registry = QueueRegistry::load_or_init(
            queues_path,
            config.max_total_queues,
            config.max_queues_per_ip,
            config.idle_queue_ttl_secs,
            config.unused_queue_ttl_secs,
        )?;

        let router = EventRouter::new(
            config.max_offline_events_per_queue,
            config.offline_event_ttl_secs,
            config.max_inflight_waits_per_queue,
            config.max_subscribers_per_queue,
        );

        let limiter = RateLimiter::new(
            config.http_requests_per_ip_per_min,
            config.registrations_per_ip_per_hour,
            config.registrations_per_ip_per_min,
            config.events_per_channel_per_min,
            config.events_burst,
            config.max_ws_connections_per_ip,
            config.max_total_ws_connections,
            config.max_fanout_deliveries_per_min,
        );

        Ok(Arc::new(Self {
            config,
            trusted_proxies,
            registry,
            router,
            limiter,
        }))
    }
}

pub fn build_router(state: Arc<BrokerState>) -> Router {
    Router::new()
        .route("/", get(landing_page))
        .route("/healthz", get(healthz))
        .route("/v1/version", get(version_info))
        .route("/v1/queues", post(register_queue))
        .route("/v1/queues/{queue_id}/publish", post(publish_event))
        .route("/v1/queues/{queue_id}/subscribe", get(subscribe_ws))
        .route("/v1/queues/{queue_id}/status", get(queue_status))
        .route("/v1/queues/{queue_id}", delete(delete_queue))
        .layer(DefaultBodyLimit::max(MAX_HTTP_BODY_BYTES))
        .with_state(state)
}

fn extract_bearer(headers: &HeaderMap) -> Option<&str> {
    let val = headers.get(http::header::AUTHORIZATION)?.to_str().ok()?;
    val.strip_prefix("Bearer ").map(str::trim)
}

fn html_escape(s: &str) -> String {
    s.replace('&', "&amp;")
        .replace('<', "&lt;")
        .replace('>', "&gt;")
        .replace('"', "&quot;")
        .replace('\'', "&#x27;")
}

async fn landing_page(
    State(state): State<Arc<BrokerState>>,
    ConnectInfo(peer): ConnectInfo<SocketAddr>,
    headers: HeaderMap,
) -> Response {
    let client_ip = extract_client_ip(peer.ip(), &headers, &state.trusted_proxies);
    if !state.limiter.allow_http(client_ip) {
        return (StatusCode::TOO_MANY_REQUESTS, "Rate limit exceeded\n").into_response();
    }

    let repo = html_escape(&state.config.repo_url);
    let version = env!("CARGO_PKG_VERSION");
    let body = format!(
        r#"<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1">
<title>Bifrost Pub/Sub Command Bridge</title>
<style>
  body {{ font-family: system-ui, -apple-system, sans-serif; max-width: 760px; margin: 3rem auto; padding: 0 1.25rem; line-height: 1.6; color: #1f2328; }}
  code, pre {{ background: #f6f8fa; border-radius: 6px; font-family: ui-monospace, monospace; }}
  code {{ padding: 0.15em 0.35em; }}
  pre {{ padding: 1rem; overflow-x: auto; }}
  a {{ color: #0969da; }}
</style>
</head>
<body>
  <h1>Bifrost <small>v{version}</small></h1>
  <p>Lightweight, secure, multi-tenant <strong>pub/sub command-bridge</strong> over HTTPS and WebSockets.</p>
  <p>Documentation, source code, and usage instructions: <a href="{repo}">{repo}</a></p>
  <h2>Quick Usage</h2>
  <pre><code># 1. Register a queue (auto-saves to ~/.bifrost/publisher.toml)
bifrost register

# 2. Start subscriber (allowlisted handlers only)
BIFROST_SUB_TOKEN=&lt;sub_token&gt; bifrost sub -q &lt;queue_id&gt; -H ping=./handler.sh --save

# 3. Publish event (-a async or -w wait)
bifrost pub ping "hello" -w</code></pre>
  <p><a href="/healthz">Health Check (/healthz)</a></p>
</body>
</html>
"#
    );

    (
        StatusCode::OK,
        [
            (http::header::CONTENT_TYPE, "text/html; charset=utf-8"),
            (http::header::X_CONTENT_TYPE_OPTIONS, "nosniff"),
            (http::header::X_FRAME_OPTIONS, "DENY"),
            (
                http::header::CONTENT_SECURITY_POLICY,
                "default-src 'none'; style-src 'unsafe-inline'",
            ),
        ],
        body,
    )
        .into_response()
}

async fn healthz() -> &'static str {
    "ok\n"
}

async fn version_info(
    State(state): State<Arc<BrokerState>>,
    ConnectInfo(peer): ConnectInfo<SocketAddr>,
    headers: HeaderMap,
) -> Response {
    let client_ip = extract_client_ip(peer.ip(), &headers, &state.trusted_proxies);
    if !state.limiter.allow_http(client_ip) {
        return (StatusCode::TOO_MANY_REQUESTS, "Rate limit exceeded\n").into_response();
    }
    Json(VersionInfo {
        version: env!("CARGO_PKG_VERSION").to_string(),
        git_sha: env!("BIFROST_GIT_SHA").to_string(),
    })
    .into_response()
}

async fn register_queue(
    State(state): State<Arc<BrokerState>>,
    ConnectInfo(peer): ConnectInfo<SocketAddr>,
    headers: HeaderMap,
) -> Response {
    let client_ip = extract_client_ip(peer.ip(), &headers, &state.trusted_proxies);
    if !state.limiter.allow_http(client_ip) || !state.limiter.allow_register(client_ip) {
        return (StatusCode::TOO_MANY_REQUESTS, "Rate limit exceeded\n").into_response();
    }

    if let Some(ref expected_key) = state.config.registration_key {
        let provided = headers
            .get("x-registration-key")
            .and_then(|v| v.to_str().ok())
            .unwrap_or("");
        let eq = provided.len() == expected_key.len()
            && bool::from(provided.as_bytes().ct_eq(expected_key.as_bytes()));
        if !eq {
            return (StatusCode::UNAUTHORIZED, "Invalid registration key\n").into_response();
        }
    }

    match state.registry.create_queue(client_ip) {
        Ok((queue_id, pub_token, sub_token, evicted)) => {
            for old_id in evicted {
                state.router.remove_queue(&old_id);
            }
            (
                StatusCode::CREATED,
                Json(RegisterResponse {
                    queue_id,
                    pub_token,
                    sub_token,
                }),
            )
                .into_response()
        }
        Err(RegisterError::GlobalQuotaExceeded) => (
            StatusCode::SERVICE_UNAVAILABLE,
            "Global queue capacity reached\n",
        )
            .into_response(),
    }
}

fn queue_not_found_response(queue_id: &str) -> Response {
    (
        StatusCode::NOT_FOUND,
        format!(
            "Queue '{queue_id}' not found (it may have expired, been deleted, or been evicted by per-IP queue limits). Run 'bifrost register' to create a new queue.\n"
        ),
    )
        .into_response()
}

async fn publish_event(
    State(state): State<Arc<BrokerState>>,
    ConnectInfo(peer): ConnectInfo<SocketAddr>,
    AxumPath(queue_id): AxumPath<String>,
    headers: HeaderMap,
    Json(req): Json<PublishRequest>,
) -> Response {
    let client_ip = extract_client_ip(peer.ip(), &headers, &state.trusted_proxies);
    if !state.limiter.allow_http(client_ip) {
        return (StatusCode::TOO_MANY_REQUESTS, "IP rate limit exceeded\n").into_response();
    }
    if validate_queue_id(&queue_id).is_err() {
        return (StatusCode::BAD_REQUEST, "Invalid queue_id\n").into_response();
    }
    if let Err(e) = validate_event_id(&req.event_id) {
        return (StatusCode::BAD_REQUEST, format!("{e}\n")).into_response();
    }
    if let Err(e) = validate_metadata(&req.metadata) {
        return (StatusCode::PAYLOAD_TOO_LARGE, format!("{e}\n")).into_response();
    }

    let Some(token) = extract_bearer(&headers) else {
        return (StatusCode::UNAUTHORIZED, "Missing Bearer token\n").into_response();
    };
    match state.registry.verify_pub(&queue_id, token) {
        VerifyResult::Valid(_) => {}
        VerifyResult::QueueNotFound => return queue_not_found_response(&queue_id),
        VerifyResult::InvalidToken => {
            return (StatusCode::UNAUTHORIZED, "Invalid pub_token\n").into_response()
        }
    }

    if !state.limiter.allow_event(&queue_id) {
        return (
            StatusCode::TOO_MANY_REQUESTS,
            "Channel rate limit exceeded\n",
        )
            .into_response();
    }
    let sub_count = state.router.online_subscriber_count(&queue_id).max(1);
    if !state.limiter.allow_fanout(&queue_id, sub_count) {
        return (
            StatusCode::TOO_MANY_REQUESTS,
            "Channel fan-out delivery rate limit exceeded\n",
        )
            .into_response();
    }

    let timeout_ms = req
        .timeout_ms
        .unwrap_or(DEFAULT_WAIT_TIMEOUT_MS)
        .clamp(100, MAX_WAIT_TIMEOUT_MS);

    match state
        .router
        .dispatch_event(
            &queue_id,
            req.event_id,
            req.metadata,
            req.wait,
            Duration::from_millis(timeout_ms),
        )
        .await
    {
        Ok(resp) => (StatusCode::OK, Json(resp)).into_response(),
        Err(DispatchError::NoSubscriberOnline) => (
            StatusCode::SERVICE_UNAVAILABLE,
            "No subscriber currently connected\n",
        )
            .into_response(),
        Err(DispatchError::WaitNotAllowedInBroadcast) => (
            StatusCode::CONFLICT,
            "Cannot use --wait when multiple subscribers are connected (broadcast mode)\n",
        )
            .into_response(),
        Err(DispatchError::TooManyInflightWaits) => (
            StatusCode::TOO_MANY_REQUESTS,
            "Too many concurrent --wait requests on this queue\n",
        )
            .into_response(),
        Err(DispatchError::SubscriberTimeout) => (
            StatusCode::GATEWAY_TIMEOUT,
            "Subscriber timed out before responding\n",
        )
            .into_response(),
        Err(DispatchError::SubscriberDisconnected) => (
            StatusCode::BAD_GATEWAY,
            "Subscriber disconnected before responding\n",
        )
            .into_response(),
    }
}

async fn queue_status(
    State(state): State<Arc<BrokerState>>,
    ConnectInfo(peer): ConnectInfo<SocketAddr>,
    AxumPath(queue_id): AxumPath<String>,
    headers: HeaderMap,
) -> Response {
    let client_ip = extract_client_ip(peer.ip(), &headers, &state.trusted_proxies);
    if !state.limiter.allow_http(client_ip) {
        return (StatusCode::TOO_MANY_REQUESTS, "IP rate limit exceeded\n").into_response();
    }
    if validate_queue_id(&queue_id).is_err() {
        return (StatusCode::BAD_REQUEST, "Invalid queue_id\n").into_response();
    }
    let Some(token) = extract_bearer(&headers) else {
        return (StatusCode::UNAUTHORIZED, "Missing Bearer token\n").into_response();
    };
    let rec = match state.registry.verify_either(&queue_id, token) {
        VerifyResult::Valid(r) => r,
        VerifyResult::QueueNotFound => return queue_not_found_response(&queue_id),
        VerifyResult::InvalidToken => {
            return (StatusCode::UNAUTHORIZED, "Invalid credentials\n").into_response()
        }
    };

    let (online_subscribers, buffered_events, inflight_waits) = state.router.queue_stats(&queue_id);
    Json(QueueStatusResponse {
        queue_id,
        online_subscribers,
        buffered_events,
        inflight_waits,
        created_at: rec.created_at,
        last_active_at: rec.last_active_at,
    })
    .into_response()
}

async fn delete_queue(
    State(state): State<Arc<BrokerState>>,
    ConnectInfo(peer): ConnectInfo<SocketAddr>,
    AxumPath(queue_id): AxumPath<String>,
    headers: HeaderMap,
) -> Response {
    let client_ip = extract_client_ip(peer.ip(), &headers, &state.trusted_proxies);
    if !state.limiter.allow_http(client_ip) {
        return (StatusCode::TOO_MANY_REQUESTS, "IP rate limit exceeded\n").into_response();
    }
    if validate_queue_id(&queue_id).is_err() {
        return (StatusCode::BAD_REQUEST, "Invalid queue_id\n").into_response();
    }
    let Some(token) = extract_bearer(&headers) else {
        return (StatusCode::UNAUTHORIZED, "Missing Bearer token\n").into_response();
    };

    match state.registry.delete_queue(&queue_id, token) {
        VerifyResult::Valid(_) => {
            state.router.remove_queue(&queue_id);
            StatusCode::NO_CONTENT.into_response()
        }
        VerifyResult::QueueNotFound => queue_not_found_response(&queue_id),
        VerifyResult::InvalidToken => {
            (StatusCode::UNAUTHORIZED, "Invalid pub_token\n").into_response()
        }
    }
}

async fn subscribe_ws(
    State(state): State<Arc<BrokerState>>,
    ConnectInfo(peer): ConnectInfo<SocketAddr>,
    AxumPath(queue_id): AxumPath<String>,
    headers: HeaderMap,
    ws: WebSocketUpgrade,
) -> Response {
    let client_ip = extract_client_ip(peer.ip(), &headers, &state.trusted_proxies);
    if !state.limiter.allow_http(client_ip) {
        return (StatusCode::TOO_MANY_REQUESTS, "IP rate limit exceeded\n").into_response();
    }
    if validate_queue_id(&queue_id).is_err() {
        return (StatusCode::BAD_REQUEST, "Invalid queue_id\n").into_response();
    }
    let Some(token) = extract_bearer(&headers) else {
        return (StatusCode::UNAUTHORIZED, "Missing Bearer token\n").into_response();
    };
    match state.registry.verify_sub(&queue_id, token) {
        VerifyResult::Valid(_) => {}
        VerifyResult::QueueNotFound => return queue_not_found_response(&queue_id),
        VerifyResult::InvalidToken => {
            return (StatusCode::UNAUTHORIZED, "Invalid sub_token\n").into_response()
        }
    }
    if state.router.online_subscriber_count(&queue_id) >= state.config.max_subscribers_per_queue {
        return (
            StatusCode::TOO_MANY_REQUESTS,
            "Queue subscriber limit reached\n",
        )
            .into_response();
    }
    if !state.limiter.acquire_ws(client_ip) {
        return (
            StatusCode::TOO_MANY_REQUESTS,
            "Too many WebSocket connections\n",
        )
            .into_response();
    }

    ws.max_frame_size(MAX_WS_MESSAGE_BYTES)
        .max_message_size(MAX_WS_MESSAGE_BYTES)
        .on_upgrade(move |socket| handle_ws_connection(socket, state, queue_id, client_ip))
}

pub fn truncate_str_utf8(s: &mut String, max_bytes: usize) {
    if s.len() <= max_bytes {
        return;
    }
    let mut idx = max_bytes;
    while idx > 0 && !s.is_char_boundary(idx) {
        idx -= 1;
    }
    s.truncate(idx);
}

async fn handle_ws_connection(
    socket: WebSocket,
    state: Arc<BrokerState>,
    queue_id: String,
    client_ip: std::net::IpAddr,
) {
    let Some((sub_id, mut rx)) = state.router.register_subscriber(&queue_id) else {
        state.limiter.release_ws(client_ip);
        return;
    };
    let (mut ws_tx, mut ws_rx) = socket.split();

    let send_task = tokio::spawn(async move {
        let mut ping_interval = tokio::time::interval(Duration::from_secs(20));
        loop {
            tokio::select! {
                Some(payload) = rx.recv() => {
                    if ws_tx.send(Message::Text((*payload).clone().into())).await.is_err() {
                        break;
                    }
                }
                _ = ping_interval.tick() => {
                    if ws_tx.send(Message::Ping(Default::default())).await.is_err() {
                        break;
                    }
                }
            }
        }
    });

    loop {
        let msg = match tokio::time::timeout(Duration::from_secs(60), ws_rx.next()).await {
            Ok(Some(Ok(m))) => m,
            _ => break,
        };
        match msg {
            Message::Text(text) => {
                if text.len() > MAX_WS_MESSAGE_BYTES {
                    continue;
                }
                if let Ok(WsClientMessage::Response {
                    correlation_id,
                    exit_code,
                    mut stdout,
                    mut stderr,
                    timed_out,
                }) = serde_json::from_str::<WsClientMessage>(&text)
                {
                    truncate_str_utf8(&mut stdout, MAX_RESPONSE_BYTES);
                    truncate_str_utf8(&mut stderr, MAX_RESPONSE_BYTES);
                    state.router.complete_wait(
                        &queue_id,
                        &correlation_id,
                        SubscriberResponse {
                            exit_code,
                            stdout,
                            stderr,
                            timed_out,
                        },
                    );
                }
            }
            Message::Close(_) => break,
            _ => {}
        }
    }

    send_task.abort();
    state.router.unregister_subscriber(&queue_id, sub_id);
    state.limiter.release_ws(client_ip);
}

/// Start the broker server until `shutdown_rx` signals.
pub async fn run_broker_with_shutdown(
    config: BrokerConfig,
    mut shutdown_rx: watch::Receiver<bool>,
) -> Result<SocketAddr> {
    let base_dir = bifrost_dir()?;
    let queues_path = base_dir.join("queues.json");
    let state = BrokerState::from_config(config.clone(), &queues_path)?;
    let app = build_router(state.clone());

    let listener = TcpListener::bind(&config.listen_addr)
        .await
        .with_context(|| format!("Failed to bind {}", config.listen_addr))?;
    let local_addr = listener.local_addr()?;

    let tls_acceptor = if !config.plain_http {
        let tls_cfg = load_or_generate_server_tls(
            config.tls_cert.as_deref(),
            config.tls_key.as_deref(),
            &base_dir.join("tls"),
            config.self_signed,
        )?;
        Some(TlsAcceptor::from(tls_cfg))
    } else {
        None
    };

    // Background cleanup task
    let cleanup_state = state.clone();
    let mut cleanup_shutdown = shutdown_rx.clone();
    tokio::spawn(async move {
        let mut interval = tokio::time::interval(Duration::from_secs(60));
        loop {
            tokio::select! {
                _ = interval.tick() => {
                    for evicted_id in cleanup_state.registry.evict_idle() {
                        cleanup_state.router.remove_queue(&evicted_id);
                    }
                    cleanup_state.limiter.cleanup_stale(Duration::from_secs(600));
                    let _ = cleanup_state.registry.flush_if_dirty();
                }
                _ = cleanup_shutdown.changed() => {
                    if *cleanup_shutdown.borrow() {
                        break;
                    }
                }
            }
        }
    });

    tracing::info!(
        "bifrost broker listening on {} (tls={})",
        local_addr,
        tls_acceptor.is_some()
    );

    let tcp_sem = Arc::new(Semaphore::new(config.max_tcp_connections.max(1)));

    loop {
        tokio::select! {
            accept_res = listener.accept() => {
                let (tcp_stream, peer_addr) = match accept_res {
                    Ok(v) => v,
                    Err(e) => {
                        tracing::warn!("Accept error: {e}");
                        continue;
                    }
                };
                let Ok(permit) = tcp_sem.clone().try_acquire_owned() else {
                    drop(tcp_stream);
                    continue;
                };
                let app_clone = app.clone();
                let acceptor_clone = tls_acceptor.clone();
                tokio::spawn(async move {
                    let _permit = permit;
                    let svc = app_clone.into_make_service_with_connect_info::<SocketAddr>();
                    let svc = svc.oneshot(peer_addr).await.unwrap();
                    let hyper_svc = TowerToHyperService::new(svc);
                    let mut builder = HyperBuilder::new(TokioExecutor::new());
                    builder
                        .http1()
                        .timer(TokioTimer::new())
                        .header_read_timeout(Duration::from_secs(10));

                    if let Some(acceptor) = acceptor_clone {
                        if let Ok(Ok(tls_stream)) = tokio::time::timeout(
                            Duration::from_secs(10),
                            acceptor.accept(tcp_stream),
                        )
                        .await
                        {
                            let _ = builder
                                .serve_connection_with_upgrades(TokioIo::new(tls_stream), hyper_svc)
                                .await;
                        }
                    } else {
                        let _ = builder
                            .serve_connection_with_upgrades(TokioIo::new(tcp_stream), hyper_svc)
                            .await;
                    }
                });
            }
            _ = shutdown_rx.changed() => {
                if *shutdown_rx.borrow() {
                    break;
                }
            }
        }
    }

    let _ = state.registry.flush_if_dirty();
    Ok(local_addr)
}
