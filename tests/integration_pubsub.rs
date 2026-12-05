use bifrost::broker::run_broker_with_shutdown;
use bifrost::config::{BrokerConfig, SubscriberConfig};
use bifrost::publisher::{
    build_http_client, delete_queue, get_status, publish_event, register_queue,
};
use bifrost::subscriber::run_subscriber_with_shutdown;
use std::collections::BTreeMap;
use std::fs;
use std::net::TcpListener;
use std::os::unix::fs::PermissionsExt;
use std::time::Duration;
use tempfile::TempDir;
use tokio::sync::watch;

fn free_port() -> u16 {
    TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port()
}

#[tokio::test]
async fn end_to_end_pubsub_async_and_wait() {
    let tmp = TempDir::new().unwrap();
    std::env::set_var("BIFROST_HOME", tmp.path());

    // Create a safe handler script
    let script_path = tmp.path().join("echo_handler.sh");
    fs::write(
        &script_path,
        "#!/usr/bin/env bash\nMETA=$(cat)\necho \"EVENT=$BIFROST_EVENT_ID META=$META\"\nexit 42\n",
    )
    .unwrap();
    fs::set_permissions(&script_path, fs::Permissions::from_mode(0o755)).unwrap();

    let port = free_port();
    let broker_cfg = BrokerConfig {
        listen_addr: format!("127.0.0.1:{port}"),
        plain_http: true,
        ..Default::default()
    };

    let (b_tx, b_rx) = watch::channel(false);
    let broker_handle = tokio::spawn(async move {
        let _ = run_broker_with_shutdown(broker_cfg, b_rx).await;
    });
    tokio::time::sleep(Duration::from_millis(150)).await;

    let broker_url = format!("http://127.0.0.1:{port}");
    let client = build_http_client(None, false).unwrap();

    // 1. Register queue
    let reg = register_queue(&client, &broker_url, None).await.unwrap();
    assert!(reg.queue_id.starts_with("q_"));

    // 2. Publish async while subscriber is offline -> buffered
    let async_resp = publish_event(
        &client,
        &broker_url,
        &reg.queue_id,
        &reg.pub_token,
        "echo",
        "offline-msg",
        false,
        None,
    )
    .await
    .unwrap();
    assert!(async_resp.accepted);

    let st = get_status(&client, &broker_url, &reg.queue_id, &reg.pub_token)
        .await
        .unwrap();
    assert_eq!(st.buffered_events, 1);

    // 3. Start subscriber
    let mut handlers = BTreeMap::new();
    handlers.insert("echo".to_string(), script_path);
    let sub_cfg = SubscriberConfig {
        broker_url: broker_url.clone(),
        queue_id: reg.queue_id.clone(),
        sub_token: reg.sub_token.clone(),
        handlers,
        ..Default::default()
    };
    let (s_tx, s_rx) = watch::channel(false);
    let sub_handle = tokio::spawn(async move {
        let _ = run_subscriber_with_shutdown(sub_cfg, s_rx).await;
    });
    tokio::time::sleep(Duration::from_millis(250)).await;

    // 4. Publish --wait and verify stdout + exit code 42
    let wait_resp = publish_event(
        &client,
        &broker_url,
        &reg.queue_id,
        &reg.pub_token,
        "echo",
        "hello-sync",
        true,
        Some(5000),
    )
    .await
    .unwrap();
    assert_eq!(wait_resp.exit_code, Some(42));
    assert_eq!(
        wait_resp.stdout.as_deref(),
        Some("EVENT=echo META=hello-sync\n")
    );

    // 5. Delete queue
    delete_queue(&client, &broker_url, &reg.queue_id, &reg.pub_token)
        .await
        .unwrap();

    let _ = s_tx.send(true);
    let _ = b_tx.send(true);
    let _ = sub_handle.await;
    let _ = broker_handle.await;
}

#[tokio::test]
async fn broadcast_to_multiple_subscribers_and_reject_wait() {
    let tmp = TempDir::new().unwrap();
    std::env::set_var("BIFROST_HOME", tmp.path());

    let log_file = tmp.path().join("calls.log");
    let script_path = tmp.path().join("record.sh");
    fs::write(
        &script_path,
        format!(
            "#!/usr/bin/env bash\nMETA=$(cat)\necho \"$META\" >> \"{}\"\n",
            log_file.display()
        ),
    )
    .unwrap();
    fs::set_permissions(&script_path, fs::Permissions::from_mode(0o755)).unwrap();

    let port = free_port();
    let broker_cfg = BrokerConfig {
        listen_addr: format!("127.0.0.1:{port}"),
        plain_http: true,
        ..Default::default()
    };

    let (b_tx, b_rx) = watch::channel(false);
    let broker_handle = tokio::spawn(async move {
        let _ = run_broker_with_shutdown(broker_cfg, b_rx).await;
    });
    tokio::time::sleep(Duration::from_millis(150)).await;

    let broker_url = format!("http://127.0.0.1:{port}");
    let client = build_http_client(None, false).unwrap();
    let reg = register_queue(&client, &broker_url, None).await.unwrap();

    let mut handlers = BTreeMap::new();
    handlers.insert("ping".to_string(), script_path);

    let (s1_tx, s1_rx) = watch::channel(false);
    let sub1 = tokio::spawn({
        let cfg = SubscriberConfig {
            broker_url: broker_url.clone(),
            queue_id: reg.queue_id.clone(),
            sub_token: reg.sub_token.clone(),
            handlers: handlers.clone(),
            ..Default::default()
        };
        async move {
            let _ = run_subscriber_with_shutdown(cfg, s1_rx).await;
        }
    });

    let (s2_tx, s2_rx) = watch::channel(false);
    let sub2 = tokio::spawn({
        let cfg = SubscriberConfig {
            broker_url: broker_url.clone(),
            queue_id: reg.queue_id.clone(),
            sub_token: reg.sub_token.clone(),
            handlers,
            ..Default::default()
        };
        async move {
            let _ = run_subscriber_with_shutdown(cfg, s2_rx).await;
        }
    });
    tokio::time::sleep(Duration::from_millis(250)).await;

    // --async broadcasts to both subscribers
    let resp = publish_event(
        &client,
        &broker_url,
        &reg.queue_id,
        &reg.pub_token,
        "ping",
        "fanout-msg",
        false,
        None,
    )
    .await
    .unwrap();
    assert_eq!(resp.delivered_to, Some(2));
    tokio::time::sleep(Duration::from_millis(200)).await;

    let logged = fs::read_to_string(&log_file).unwrap();
    assert_eq!(logged.lines().count(), 2);

    // --wait is rejected when >1 subscribers are connected
    let wait_err = publish_event(
        &client,
        &broker_url,
        &reg.queue_id,
        &reg.pub_token,
        "ping",
        "nope",
        true,
        Some(2000),
    )
    .await
    .unwrap_err();
    assert!(wait_err.to_string().contains("409"));

    let _ = s1_tx.send(true);
    let _ = s2_tx.send(true);
    let _ = b_tx.send(true);
    let _ = sub1.await;
    let _ = sub2.await;
    let _ = broker_handle.await;
}
