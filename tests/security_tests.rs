use axum::body::Body;
use axum::extract::ConnectInfo;
use axum::http::{Request, StatusCode};
use bifrost::broker::{build_router, BrokerState};
use bifrost::config::{write_secret_file, BrokerConfig, SubscriberConfig};
use bifrost::protocol::{validate_event_id, validate_metadata};
use bifrost::subscriber::execute_handler;
use std::collections::BTreeMap;
use std::fs;
use std::net::SocketAddr;
use std::os::unix::fs::PermissionsExt;
use tempfile::TempDir;
use tower::ServiceExt;

#[tokio::test]
async fn auth_and_payload_security_checks() {
    let tmp = TempDir::new().unwrap();
    let queues_path = tmp.path().join("queues.json");
    let state = BrokerState::from_config(BrokerConfig::default(), &queues_path).unwrap();
    let app = build_router(state.clone());

    let peer: SocketAddr = "127.0.0.1:50000".parse().unwrap();

    // Register a queue
    let mut req = Request::builder()
        .method("POST")
        .uri("/v1/queues")
        .body(Body::empty())
        .unwrap();
    req.extensions_mut().insert(ConnectInfo(peer));
    let resp = app.clone().oneshot(req).await.unwrap();
    assert_eq!(resp.status(), StatusCode::CREATED);

    let body_bytes = axum::body::to_bytes(resp.into_body(), 4096).await.unwrap();
    let reg: bifrost::protocol::RegisterResponse = serde_json::from_slice(&body_bytes).unwrap();

    // 1. Using sub_token to publish must be rejected (401)
    let mut req = Request::builder()
        .method("POST")
        .uri(format!("/v1/queues/{}/publish", reg.queue_id))
        .header("authorization", format!("Bearer {}", reg.sub_token))
        .header("content-type", "application/json")
        .body(Body::from(r#"{"event_id":"ping","metadata":"ok"}"#))
        .unwrap();
    req.extensions_mut().insert(ConnectInfo(peer));
    let resp = app.clone().oneshot(req).await.unwrap();
    assert_eq!(resp.status(), StatusCode::UNAUTHORIZED);

    // 2. Metadata > 1024 bytes must be rejected (413)
    let big_meta = "x".repeat(1025);
    let payload = format!(r#"{{"event_id":"ping","metadata":"{big_meta}"}}"#);
    let mut req = Request::builder()
        .method("POST")
        .uri(format!("/v1/queues/{}/publish", reg.queue_id))
        .header("authorization", format!("Bearer {}", reg.pub_token))
        .header("content-type", "application/json")
        .body(Body::from(payload))
        .unwrap();
    req.extensions_mut().insert(ConnectInfo(peer));
    let resp = app.clone().oneshot(req).await.unwrap();
    assert_eq!(resp.status(), StatusCode::PAYLOAD_TOO_LARGE);

    // 3. Verify queues.json has 0600 permissions
    let meta = fs::metadata(&queues_path).unwrap();
    assert_eq!(meta.permissions().mode() & 0o777, 0o600);

    // 4. Verify write_secret_file enforces 0600
    let secret_path = tmp.path().join("secret.toml");
    write_secret_file(&secret_path, b"token = 'abc'").unwrap();
    assert_eq!(
        fs::metadata(&secret_path).unwrap().permissions().mode() & 0o777,
        0o600
    );
}

#[tokio::test]
async fn subscriber_blocks_unallowlisted_and_injection_events() {
    let tmp = TempDir::new().unwrap();
    let cfg = SubscriberConfig {
        handlers: BTreeMap::new(),
        default_handler: None,
        timeout_secs: 1,
        ..Default::default()
    };

    // Shell injection event_id rejected
    assert!(validate_event_id("deploy; rm -rf /").is_err());
    assert!(validate_metadata(&"a".repeat(1025)).is_err());

    let (code, _, stderr, _) =
        execute_handler(&cfg, "q_1", "evt_1", "deploy;id", "meta", 0, true).await;
    assert_eq!(code, 126);
    assert!(stderr.contains("Invalid"));

    // Unallowlisted event rejected with 127
    let (code, _, stderr, _) =
        execute_handler(&cfg, "q_1", "evt_1", "unknown_event", "meta", 0, true).await;
    assert_eq!(code, 127);
    assert!(stderr.contains("No allowlisted handler"));

    // Timeout kills runaway handler
    let slow_script = tmp.path().join("slow.sh");
    fs::write(&slow_script, "#!/usr/bin/env bash\nsleep 5\n").unwrap();
    fs::set_permissions(&slow_script, fs::Permissions::from_mode(0o755)).unwrap();

    let mut handlers = BTreeMap::new();
    handlers.insert("slow".to_string(), slow_script);
    let cfg_slow = SubscriberConfig {
        handlers,
        timeout_secs: 1,
        ..Default::default()
    };
    let (code, _, _, timed_out) =
        execute_handler(&cfg_slow, "q_1", "evt_1", "slow", "", 0, true).await;
    assert_eq!(code, 124);
    assert!(timed_out);
}

#[tokio::test]
async fn landing_page_serves_repo_info_and_security_headers() {
    let tmp = TempDir::new().unwrap();
    let state =
        BrokerState::from_config(BrokerConfig::default(), &tmp.path().join("queues.json")).unwrap();
    let app = build_router(state);
    let peer: SocketAddr = "127.0.0.1:50001".parse().unwrap();

    let mut req = Request::builder()
        .method("GET")
        .uri("/")
        .body(Body::empty())
        .unwrap();
    req.extensions_mut().insert(ConnectInfo(peer));
    let resp = app.oneshot(req).await.unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    assert_eq!(resp.headers().get("x-frame-options").unwrap(), "DENY");
    assert_eq!(
        resp.headers().get("x-content-type-options").unwrap(),
        "nosniff"
    );
    let body = axum::body::to_bytes(resp.into_body(), 16384).await.unwrap();
    let html = String::from_utf8_lossy(&body);
    assert!(html.contains("https://github.com/royans/bifrost"));
}

#[test]
fn utf8_truncation_never_panics_on_multibyte_boundary() {
    let mut s = "🦀".repeat(20_000); // 80,000 bytes (4 bytes per char)
    bifrost::broker::truncate_str_utf8(&mut s, 65_535);
    assert!(s.len() <= 65_535);
    assert!(s.is_char_boundary(s.len()));
}

#[tokio::test]
async fn subscriber_caps_large_stdout_without_oom() {
    let tmp = TempDir::new().unwrap();
    let spam_script = tmp.path().join("spam.sh");
    fs::write(
        &spam_script,
        "#!/usr/bin/env bash\nhead -c 262144 /dev/zero | tr '\\0' 'A'\n",
    )
    .unwrap();
    fs::set_permissions(&spam_script, fs::Permissions::from_mode(0o755)).unwrap();

    let mut handlers = BTreeMap::new();
    handlers.insert("spam".to_string(), spam_script);
    let cfg = SubscriberConfig {
        handlers,
        max_output_bytes: 1024,
        timeout_secs: 5,
        ..Default::default()
    };
    let (code, stdout, _, timed_out) =
        execute_handler(&cfg, "q_1", "evt_1", "spam", "", 0, true).await;
    assert!(code == 0 || code == 141);
    assert!(!timed_out);
    assert!(stdout.len() <= 1040);
    assert!(stdout.ends_with("...[truncated]"));
}

#[tokio::test]
async fn queue_config_auto_discovery_and_template_isolation() {
    let tmp = TempDir::new().unwrap();
    std::env::set_var("BIFROST_HOME", tmp.path());
    let qdir = tmp.path().join("queue");
    fs::create_dir_all(&qdir).unwrap();

    // .template file must NOT be active
    fs::write(
        qdir.join("ping.queue.template"),
        "[commands]\nhello = [\"echo\", \"pong\"]\n",
    )
    .unwrap();
    let cfg = SubscriberConfig::default();
    let (code, _, _, _) = execute_handler(&cfg, "q_1", "evt_1", "ping", "hello", 0, true).await;
    assert_eq!(code, 127);

    // .queue file IS active and executes allowlisted commands directly
    fs::write(
        qdir.join("command.queue"),
        "[commands]\nuname = [\"uname\", \"-s\"]\n",
    )
    .unwrap();
    let (code, stdout, _, _) =
        execute_handler(&cfg, "q_1", "evt_1", "command", "uname", 0, true).await;
    assert_eq!(code, 0);
    assert!(!stdout.trim().is_empty());

    // Built-in ping -> pong works even if not listed in [commands]
    let (code, stdout, _, _) =
        execute_handler(&cfg, "q_1", "evt_1", "command", "ping", 0, true).await;
    assert_eq!(code, 0);
    assert_eq!(stdout.trim(), "pong");

    // Unlisted command in .queue is blocked with 126
    let (code, _, stderr, _) =
        execute_handler(&cfg, "q_1", "evt_1", "command", "rm -rf /", 0, true).await;
    assert_eq!(code, 126);
    assert!(stderr.contains("Blocked"));
}
