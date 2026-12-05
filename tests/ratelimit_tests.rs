use axum::body::Body;
use axum::extract::ConnectInfo;
use axum::http::{HeaderMap, HeaderValue, Request, StatusCode};
use bifrost::broker::{build_router, BrokerState};
use bifrost::config::BrokerConfig;
use bifrost::ratelimit::extract_client_ip;
use ipnet::IpNet;
use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use tempfile::TempDir;
use tower::ServiceExt;

#[test]
fn trusted_proxy_xff_spoofing_protection() {
    let trusted: Vec<IpNet> = vec!["127.0.0.1/32".parse().unwrap()];
    let mut headers = HeaderMap::new();
    headers.insert("x-forwarded-for", HeaderValue::from_static("1.2.3.4"));

    // Untrusted peer cannot spoof XFF
    let untrusted_peer = IpAddr::V4(Ipv4Addr::new(198, 51, 100, 9));
    assert_eq!(
        extract_client_ip(untrusted_peer, &headers, &trusted),
        untrusted_peer
    );

    // Trusted peer honors XFF
    let trusted_peer = IpAddr::V4(Ipv4Addr::new(127, 0, 0, 1));
    assert_eq!(
        extract_client_ip(trusted_peer, &headers, &trusted),
        IpAddr::V4(Ipv4Addr::new(1, 2, 3, 4))
    );
}

#[tokio::test]
async fn per_ip_queue_quota_and_channel_rate_limit() {
    let tmp = TempDir::new().unwrap();
    let cfg = BrokerConfig {
        max_queues_per_ip: 2,
        events_per_channel_per_min: 1,
        events_burst: 2,
        ..Default::default()
    };
    let state = BrokerState::from_config(cfg, &tmp.path().join("queues.json")).unwrap();
    let app = build_router(state);
    let peer: SocketAddr = "10.0.0.5:12345".parse().unwrap();

    let mut reg_ok = None;
    for i in 0..3 {
        let mut req = Request::builder()
            .method("POST")
            .uri("/v1/queues")
            .body(Body::empty())
            .unwrap();
        req.extensions_mut().insert(ConnectInfo(peer));
        let resp = app.clone().oneshot(req).await.unwrap();
        if i < 2 {
            assert_eq!(resp.status(), StatusCode::CREATED);
            if reg_ok.is_none() {
                let b = axum::body::to_bytes(resp.into_body(), 4096).await.unwrap();
                reg_ok = Some(
                    serde_json::from_slice::<bifrost::protocol::RegisterResponse>(&b).unwrap(),
                );
            }
        } else {
            assert_eq!(resp.status(), StatusCode::TOO_MANY_REQUESTS);
        }
    }

    let reg = reg_ok.unwrap();
    // Burst of 2 events allowed, 3rd returns 429
    for i in 0..3 {
        let mut req = Request::builder()
            .method("POST")
            .uri(format!("/v1/queues/{}/publish", reg.queue_id))
            .header("authorization", format!("Bearer {}", reg.pub_token))
            .header("content-type", "application/json")
            .body(Body::from(r#"{"event_id":"ping","metadata":"ok"}"#))
            .unwrap();
        req.extensions_mut().insert(ConnectInfo(peer));
        let resp = app.clone().oneshot(req).await.unwrap();
        if i < 2 {
            assert_eq!(resp.status(), StatusCode::OK);
        } else {
            assert_eq!(resp.status(), StatusCode::TOO_MANY_REQUESTS);
        }
    }
}

#[test]
fn max_subscribers_per_queue_enforced() {
    let router = bifrost::broker::router::EventRouter::new(10, 60, 5, 2);
    assert!(router.register_subscriber("q_1").is_some());
    assert!(router.register_subscriber("q_1").is_some());
    assert!(router.register_subscriber("q_1").is_none());
}
