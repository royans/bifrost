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
        registrations_per_ip_per_hour: 3,
        events_per_channel_per_min: 1,
        events_burst: 2,
        ..Default::default()
    };
    let state = BrokerState::from_config(cfg, &tmp.path().join("queues.json")).unwrap();
    let app = build_router(state);
    let peer: SocketAddr = "10.0.0.5:12345".parse().unwrap();

    let mut regs = Vec::new();
    for i in 0..4 {
        let mut req = Request::builder()
            .method("POST")
            .uri("/v1/queues")
            .body(Body::empty())
            .unwrap();
        req.extensions_mut().insert(ConnectInfo(peer));
        let resp = app.clone().oneshot(req).await.unwrap();
        if i < 3 {
            assert_eq!(resp.status(), StatusCode::CREATED);
            let b = axum::body::to_bytes(resp.into_body(), 4096).await.unwrap();
            regs.push(serde_json::from_slice::<bifrost::protocol::RegisterResponse>(&b).unwrap());
        } else {
            // 4th registration hits hourly limit
            assert_eq!(resp.status(), StatusCode::TOO_MANY_REQUESTS);
        }
    }

    // One of the first two queues was evicted when the 3rd was created -> returns 404
    let mut not_found_count = 0;
    for r in regs.iter().take(2) {
        let mut req = Request::builder()
            .method("POST")
            .uri(format!("/v1/queues/{}/publish", r.queue_id))
            .header("authorization", format!("Bearer {}", r.pub_token))
            .header("content-type", "application/json")
            .body(Body::from(r#"{"event_id":"ping","metadata":"ok"}"#))
            .unwrap();
        req.extensions_mut().insert(ConnectInfo(peer));
        let resp = app.clone().oneshot(req).await.unwrap();
        if resp.status() == StatusCode::NOT_FOUND {
            not_found_count += 1;
        }
    }
    assert_eq!(not_found_count, 1);

    let reg = &regs[2];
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
