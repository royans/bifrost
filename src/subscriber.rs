use crate::backoff::Backoff;
use crate::config::{list_active_queue_handlers, load_queue_handler, SubscriberConfig};
use crate::protocol::{
    validate_event_id, validate_metadata, validate_queue_id, WsClientMessage, WsServerMessage,
};
use crate::tls::build_client_tls_config;
use anyhow::{Context, Result};
use futures_util::{SinkExt, StreamExt};
use std::io::Write;
use std::path::PathBuf;
use std::process::Stdio;
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWriteExt};
use tokio::process::Command;
use tokio::sync::{mpsc, watch, Semaphore};
use tokio_tungstenite::tungstenite::client::IntoClientRequest;
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::{connect_async_tls_with_config, Connector};

fn to_ws_url(broker_url: &str, queue_id: &str) -> Result<String> {
    let trimmed = broker_url.trim_end_matches('/');
    let ws_base = if let Some(rest) = trimmed.strip_prefix("https://") {
        format!("wss://{rest}")
    } else if let Some(rest) = trimmed.strip_prefix("http://") {
        format!("ws://{rest}")
    } else if trimmed.starts_with("wss://") || trimmed.starts_with("ws://") {
        trimmed.to_string()
    } else {
        anyhow::bail!("Invalid broker_url scheme: {broker_url}");
    };
    Ok(format!("{ws_base}/v1/queues/{queue_id}/subscribe"))
}

fn resolve_handler(cfg: &SubscriberConfig, event_id: &str) -> Option<PathBuf> {
    if let Some(p) = cfg.handlers.get(event_id) {
        return Some(p.clone());
    }
    cfg.default_handler.clone()
}

fn fmt_hms_ms() -> String {
    let dur = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default();
    let secs = dur.as_secs() % 86_400;
    let ms = dur.subsec_millis();
    format!(
        "{:02}:{:02}:{:02}.{:03}",
        secs / 3600,
        (secs % 3600) / 60,
        secs % 60,
        ms
    )
}

fn append_event_log(
    path: Option<&PathBuf>,
    event_id: &str,
    metadata: &str,
    exit_code: i32,
    stdout: &str,
    stderr: &str,
) {
    let Some(p) = path else { return };
    let Ok(mut f) = std::fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(p)
    else {
        return;
    };
    let ts = fmt_hms_ms();
    let _ = writeln!(
        f,
        "CYAN|[{ts}] ◀ RECEIVED event={event_id} cmd=\"{}\"",
        metadata.trim()
    );
    if exit_code == 0 {
        let _ = writeln!(f, "GREEN|[{ts}] ▶ RESPONDED exit=0");
    } else {
        let _ = writeln!(f, "RED|[{ts}] ▶ BLOCKED exit={exit_code}");
    }
    for line in stdout.lines().chain(stderr.lines()) {
        let _ = writeln!(f, "DIM|  │ {line}");
    }
}

fn truncate_utf8(bytes: &[u8], max_bytes: usize) -> String {
    if bytes.len() <= max_bytes {
        return String::from_utf8_lossy(bytes).into_owned();
    }
    let mut s = String::from_utf8_lossy(&bytes[..max_bytes]).into_owned();
    s.push_str("\n...[truncated]");
    s
}

async fn read_capped<R: AsyncRead + Unpin>(reader: Option<R>, max_bytes: usize) -> Vec<u8> {
    let Some(r) = reader else {
        return Vec::new();
    };
    let mut buf = Vec::with_capacity(max_bytes.min(8192));
    let mut limited = r.take((max_bytes + 1) as u64);
    let _ = limited.read_to_end(&mut buf).await;
    buf
}

/// Execute an allowlisted local handler directly (NO shell interpolation).
/// Metadata is passed strictly via stdin.
pub async fn execute_handler(
    cfg: &SubscriberConfig,
    queue_id: &str,
    correlation_id: &str,
    event_id: &str,
    metadata: &str,
    published_at: u64,
    reply_expected: bool,
) -> (i32, String, String, bool) {
    if validate_event_id(event_id).is_err() || validate_metadata(metadata).is_err() {
        return (
            126,
            String::new(),
            "Invalid event_id or metadata".into(),
            false,
        );
    }

    let (exe, extra_args, timeout_override): (PathBuf, Vec<String>, Option<u64>) = if let Some(p) =
        resolve_handler(cfg, event_id)
    {
        (p, Vec::new(), None)
    } else if let Some(qcfg) = load_queue_handler(event_id) {
        if !qcfg.commands.is_empty() {
            let key = metadata.trim();
            let Some(argv) = qcfg.commands.get(key) else {
                if key == "ping" {
                    return (0, "pong\n".into(), String::new(), false);
                }
                let allowed: Vec<&str> = qcfg.commands.keys().map(String::as_str).collect();
                return (
                    126,
                    String::new(),
                    format!(
                        "Blocked: '{key}' is not allowed in {event_id}.queue (allowed: {})",
                        allowed.join(", ")
                    ),
                    false,
                );
            };
            if argv.is_empty() {
                return (
                    126,
                    String::new(),
                    format!("Invalid empty command argv for '{key}' in {event_id}.queue"),
                    false,
                );
            }
            (
                PathBuf::from(&argv[0]),
                argv[1..].to_vec(),
                qcfg.timeout_secs,
            )
        } else if let Some(script) = qcfg.script {
            (script, Vec::new(), qcfg.timeout_secs)
        } else {
            return (
                127,
                String::new(),
                format!("No script or commands configured in {event_id}.queue"),
                false,
            );
        }
    } else {
        return (
                127,
                String::new(),
                format!(
                    "No allowlisted handler for event '{event_id}' (add ~/.bifrost/queue/{event_id}.queue or pass -H)"
                ),
                false,
            );
    };

    let mut cmd = Command::new(&exe);
    if !extra_args.is_empty() {
        cmd.args(&extra_args);
    }
    cmd.kill_on_drop(true);
    if cfg.env_clear {
        cmd.env_clear();
        if let Ok(path) = std::env::var("PATH") {
            cmd.env("PATH", path);
        }
    }
    cmd.env("BIFROST_EVENT_ID", event_id)
        .env("BIFROST_QUEUE_ID", queue_id)
        .env("BIFROST_CORRELATION_ID", correlation_id)
        .env("BIFROST_PUBLISHED_AT", published_at.to_string())
        .env(
            "BIFROST_REPLY_EXPECTED",
            if reply_expected { "1" } else { "0" },
        )
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());

    let mut child = match cmd.spawn() {
        Ok(c) => c,
        Err(e) => {
            return (
                126,
                String::new(),
                format!("Failed to spawn handler {}: {e}", exe.display()),
                false,
            );
        }
    };

    if let Some(mut stdin) = child.stdin.take() {
        let _ = stdin.write_all(metadata.as_bytes()).await;
        let _ = stdin.shutdown().await;
    }

    let stdout_pipe = child.stdout.take();
    let stderr_pipe = child.stderr.take();
    let max_out = cfg.max_output_bytes;

    let timeout = Duration::from_secs(timeout_override.unwrap_or(cfg.timeout_secs).max(1));
    let fut = async {
        let (out_bytes, err_bytes, status_res) = tokio::join!(
            read_capped(stdout_pipe, max_out),
            read_capped(stderr_pipe, max_out),
            child.wait()
        );
        status_res.map(|s| (s, out_bytes, err_bytes))
    };

    match tokio::time::timeout(timeout, fut).await {
        Ok(Ok((status, out_bytes, err_bytes))) => {
            let code = status.code().unwrap_or(1);
            let stdout = truncate_utf8(&out_bytes, max_out);
            let stderr = truncate_utf8(&err_bytes, max_out);
            (code, stdout, stderr, false)
        }
        Ok(Err(e)) => (1, String::new(), format!("Handler wait error: {e}"), false),
        Err(_) => (
            124,
            String::new(),
            format!("Handler timed out after {}s", cfg.timeout_secs),
            true,
        ),
    }
}

pub async fn run_subscriber_with_shutdown(
    cfg: SubscriberConfig,
    mut shutdown_rx: watch::Receiver<bool>,
) -> Result<()> {
    validate_queue_id(&cfg.queue_id)?;
    if cfg.sub_token.is_empty() {
        anyhow::bail!("sub_token is required");
    }

    let active_queues = list_active_queue_handlers();
    if !active_queues.is_empty() {
        tracing::info!(
            "Auto-discovered ~/.bifrost/queue handlers: {}",
            active_queues.join(", ")
        );
    }

    let ws_url = to_ws_url(&cfg.broker_url, &cfg.queue_id)?;
    let tls_cfg = build_client_tls_config(cfg.ca_cert.as_deref(), cfg.insecure)?;
    let connector = Connector::Rustls(tls_cfg);
    let semaphore = Arc::new(Semaphore::new(cfg.max_concurrency.max(1)));
    let cfg = Arc::new(cfg);

    let mut backoff = Backoff::new(Duration::from_secs(1), Duration::from_secs(30));

    loop {
        if *shutdown_rx.borrow() {
            break;
        }

        let mut req = ws_url
            .clone()
            .into_client_request()
            .context("Failed to build WebSocket request")?;
        req.headers_mut().insert(
            http::header::AUTHORIZATION,
            format!("Bearer {}", cfg.sub_token)
                .parse()
                .context("Invalid sub_token header")?,
        );

        match connect_async_tls_with_config(req, None, false, Some(connector.clone())).await {
            Ok((ws_stream, _)) => {
                tracing::info!("Subscriber connected to {}", ws_url);
                backoff.reset();

                let (mut ws_tx, mut ws_rx) = ws_stream.split();
                enum Outgoing {
                    Json(WsClientMessage),
                    Pong(bytes::Bytes),
                }
                let (out_tx, mut out_rx) = mpsc::channel::<Outgoing>(64);

                let writer = tokio::spawn(async move {
                    while let Some(item) = out_rx.recv().await {
                        match item {
                            Outgoing::Json(msg) => {
                                if let Ok(json) = serde_json::to_string(&msg) {
                                    if ws_tx.send(Message::Text(json.into())).await.is_err() {
                                        break;
                                    }
                                }
                            }
                            Outgoing::Pong(payload) => {
                                if ws_tx.send(Message::Pong(payload)).await.is_err() {
                                    break;
                                }
                            }
                        }
                    }
                });

                loop {
                    tokio::select! {
                        read_res = tokio::time::timeout(Duration::from_secs(65), ws_rx.next()) => {
                            let msg_opt = match read_res {
                                Ok(v) => v,
                                Err(_) => {
                                    tracing::warn!("WebSocket idle timeout (65s); reconnecting");
                                    break;
                                }
                            };
                            match msg_opt {
                                Some(Ok(Message::Text(text))) => {
                                    if let Ok(WsServerMessage::Event {
                                        correlation_id,
                                        event_id,
                                        metadata,
                                        reply_expected,
                                        published_at,
                                    }) = serde_json::from_str::<WsServerMessage>(&text)
                                    {
                                        let cfg_c = cfg.clone();
                                        let sem_c = semaphore.clone();
                                        let out_c = out_tx.clone();
                                        tokio::spawn(async move {
                                            let Ok(_permit) = sem_c.acquire().await else { return; };
                                            let (exit_code, stdout, stderr, timed_out) = execute_handler(
                                                &cfg_c,
                                                &cfg_c.queue_id,
                                                &correlation_id,
                                                &event_id,
                                                &metadata,
                                                published_at,
                                                reply_expected,
                                            ).await;

                                            append_event_log(
                                                cfg_c.event_log.as_ref(),
                                                &event_id,
                                                &metadata,
                                                exit_code,
                                                &stdout,
                                                &stderr,
                                            );

                                            if reply_expected {
                                                let _ = out_c.send(Outgoing::Json(WsClientMessage::Response {
                                                    correlation_id,
                                                    exit_code,
                                                    stdout,
                                                    stderr,
                                                    timed_out,
                                                })).await;
                                            }
                                        });
                                    }
                                }
                                Some(Ok(Message::Ping(payload))) => {
                                    let _ = out_tx.try_send(Outgoing::Pong(payload));
                                }
                                Some(Ok(Message::Close(_))) | None => break,
                                Some(Err(e)) => {
                                    tracing::warn!("WebSocket read error: {e}");
                                    break;
                                }
                                _ => {}
                            }
                        }
                        _ = shutdown_rx.changed() => {
                            if *shutdown_rx.borrow() {
                                writer.abort();
                                return Ok(());
                            }
                        }
                    }
                }
                writer.abort();
            }
            Err(e) => {
                tracing::warn!("Subscriber connection failed: {e}");
            }
        }

        let delay = backoff.next_delay();
        tokio::select! {
            _ = tokio::time::sleep(delay) => {}
            _ = shutdown_rx.changed() => {
                if *shutdown_rx.borrow() {
                    break;
                }
            }
        }
    }

    Ok(())
}
