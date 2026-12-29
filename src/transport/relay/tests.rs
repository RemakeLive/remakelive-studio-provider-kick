use super::*;
use hyper::{server::conn::Http, service::service_fn, Body, Request};
use std::convert::Infallible;
use tokio::net::TcpListener;

#[test]
fn only_exact_trusted_https_origins_can_supply_automations() {
    let settings = |origin: &str| {
        Config::parse(&serde_json::to_vec(&json!({"origin":origin,"localFallback":true})).unwrap())
    };
    assert_eq!(
        settings("https://relay.example:8443/")
            .unwrap()
            .endpoint
            .as_str(),
        "https://relay.example:8443/v1/live/kick"
    );
    for origin in [
        "http://relay.example",
        "https://relay.example/path",
        "https://name@relay.example",
        "https://relay.example#anchor",
        "https://relay.example?query",
    ] {
        assert!(settings(origin).is_none());
    }
    assert!(
        Config::parse(br#"{"origin":"https://relay.example","localFallback":true,"extra":1}"#)
            .is_none()
    );
}

// Loopback HTTP is injected directly in unit tests. File configuration only
// accepts HTTPS and never allows credentials, alternate paths or query strings.
async fn fixture(status: u16, body: Body) -> Config {
    let socket = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = socket.local_addr().unwrap();
    tokio::spawn(async move {
        let mut reply = Some(body);
        let service = service_fn(move |request: Request<Body>| {
            let body = reply.take().unwrap();
            async move {
                let (parts, input) = request.into_parts();
                assert_eq!(parts.method, hyper::Method::POST);
                assert_eq!(parts.uri, "/v1/live/kick");
                assert!(!parts.headers.contains_key("authorization"));
                assert!(!parts.headers.contains_key("cookie"));
                assert_eq!(
                    hyper::body::to_bytes(input).await.unwrap(),
                    r#"{"uniqueId":"demo"}"#
                );
                let response = hyper::Response::builder()
                    .status(status)
                    .header("Content-Type", "application/x-ndjson; charset=utf-8")
                    .header("Location", "https://invalid.example")
                    .body(body)
                    .unwrap();
                Ok::<_, Infallible>(response)
            }
        });
        let (client, _) = socket.accept().await.unwrap();
        let _ = Http::new()
            .http1_only(true)
            .http1_keep_alive(false)
            .serve_connection(client, service)
            .await;
    });
    Config {
        endpoint: Url::parse(&format!("http://{address}/v1/live/kick")).unwrap(),
        local_fallback: true,
    }
}

async fn no_fallback() -> Result<Connection, ProviderError> {
    panic!("unexpected fallback");
}

#[tokio::test]
async fn only_unavailability_activates_configured_local_reader() {
    for status in [502, 503, 504] {
        let config = fixture(status, Body::empty()).await;
        let result = select(Some(config), "demo", async {
            Err(ProviderError::CreatorOffline)
        })
        .await;
        assert!(matches!(result, Err(ProviderError::CreatorOffline)));
    }
    let mut config = fixture(503, Body::empty()).await;
    config.local_fallback = false;
    assert!(matches!(
        select(Some(config), "demo", no_fallback()).await,
        Err(ProviderError::RetryableTransport(_))
    ));
    for status in [301, 401, 403, 404, 429, 500] {
        let config = fixture(status, Body::empty()).await;
        assert!(matches!(
            select(Some(config), "demo", no_fallback()).await,
            Err(ProviderError::Transport(_) | ProviderError::RateLimited { .. })
        ));
    }
}

#[tokio::test]
async fn oversized_frames_foreign_rooms_and_incomplete_handshakes_fail_closed() {
    for frame in [
        "x".repeat(LIMIT + 1),
        "{invalid}\n".into(),
        "{\"type\":\"connected\",\"roomId\":\"tiktok:42\"}\n".into(),
        "{\"type\":\"closed\"}\n".into(),
    ] {
        let config = fixture(200, Body::from(frame)).await;
        assert!(matches!(
            select(Some(config), "demo", no_fallback()).await,
            Err(ProviderError::Transport(_))
        ));
    }
}

const CONNECTED: &str = "{\"type\":\"connected\",\"roomId\":\"kick:42\"}\n";
#[tokio::test]
async fn relay_and_local_share_stable_ids_and_explicit_close_is_terminal() {
    let (mut tx, body) = Body::channel();
    let config = fixture(200, body).await;
    let send = tokio::spawn(async move {
        let event = json!({"type":"event","event":{"type":"chat","isHistory":false,
            "user":{"uniqueId":"kick:123","nickname":"Demo"},"msgId":"m1","comment":"hola 🎵"}})
        .to_string();
        let history = event.replace("false", "true");
        let invalid = event.replace("kick:123", "kick:0");
        let frames = format!("{CONNECTED}{{\"type\":\"ping\"}}\n{history}\n{invalid}\n{event}\n{{\"type\":\"closed\"}}\n");
        let split = frames.find('🎵').unwrap() + 1;
        tx.send_data(Bytes::copy_from_slice(&frames.as_bytes()[..split]))
            .await
            .unwrap();
        tx.send_data(Bytes::copy_from_slice(&frames.as_bytes()[split..]))
            .await
            .unwrap();
    });
    let mut connection = select(Some(config), "demo", no_fallback()).await.unwrap();
    send.await.unwrap();
    assert_eq!(connection.room, 42);
    assert!(connection.alerts);
    let event = connection.messages.recv().await.unwrap();
    assert_eq!(event.source_event_id.as_deref(), Some("m1"));
    assert_eq!(event.user.unwrap().id, "123");
    assert!(connection.closed.await.unwrap().is_some());
    assert!(connection.messages.try_recv().is_err());
}

#[tokio::test]
async fn stopping_an_idle_stream_cancels_without_waiting_for_a_ping() {
    let (mut tx, body) = Body::channel();
    let config = fixture(200, body).await;
    let sender = tokio::spawn(async move {
        tx.send_data(Bytes::from_static(CONNECTED.as_bytes()))
            .await
            .unwrap();
        tx
    });
    let mut connection = select(Some(config), "demo", no_fallback()).await.unwrap();
    let _keep_open = sender.await.unwrap();
    connection.stop_reader();
    assert!(timeout(Duration::from_secs(1), connection.closed)
        .await
        .unwrap()
        .unwrap()
        .is_none());
}

#[tokio::test]
async fn relay_emits_live_follow_and_single_gift_with_exact_kick_amount() {
    let user = json!({"uniqueId":"kick:123","nickname":"Demo"});
    let follow = json!({"type":"social","action":1,"user":user,"msgId":"f1","isHistory":false});
    let gift = json!({"type":"gift","giftName":"Sample","giftAmount":"500","repeatCount":1,"comment":"Hello!",
        "streakable":false,"repeatEnd":true,"user":user,"msgId":"g1","isHistory":false});
    let body = format!(
        "{CONNECTED}{}\n{}\n",
        json!({"type":"event","event":follow}),
        json!({"type":"event","event":gift})
    );
    let config = fixture(200, Body::from(body)).await;
    let mut connection = select(Some(config), "demo", no_fallback()).await.unwrap();
    assert!(connection.alerts);
    let follow = connection.messages.recv().await.unwrap();
    assert_eq!(follow.source_event_id.as_deref(), Some("f1"));
    assert_eq!(follow.payload, LivePayload::Follow);
    let sent = connection.messages.recv().await.unwrap();
    assert_eq!(sent.extensions["giftMessage"], "Hello!");
    assert_eq!(sent.source_event_id.as_deref(), Some("g1"));
    assert_eq!(
        sent.payload,
        LivePayload::Gift {
            id: "Sample".into(),
            name: "Sample".into(),
            count: 1,
            unit: "KICKs".into(),
            amount: "500".into(),
        }
    );
    for (name, value) in [
        ("giftAmount", json!("0")),
        ("giftAmount", json!("1.5")),
        ("giftAmount", Value::Null),
        ("isHistory", json!(true)),
        ("repeatCount", json!(2)),
        ("repeatEnd", json!(false)),
    ] {
        let mut bad = gift.clone();
        bad[name] = value;
        assert!(observation(42, &bad).is_none());
    }
}

#[test]
fn only_accepted_rewards_reach_rules_and_subscriptions_preserve_units() {
    let mut event = json!({"user":{"uniqueId":"kick:123","nickname":"Demo"},"msgId":"r1",
        "isHistory":false,"type":"redemption","cost":250,"rewardTitle":"Wave","comment":"Hello!"});
    for status in ["pending", "rejected", "invalid"] {
        event["status"] = json!(status);
        assert!(observation(42, &event).is_none());
    }
    event["status"] = json!("accepted");
    let reward = observation(42, &event).unwrap();
    assert!(matches!(reward.payload, LivePayload::RoomNotice{data} if data.content=="Wave"));
    assert_eq!(reward.extensions["channelPointCost"], 250);
    assert_eq!(reward.extensions["rewardInput"], "Hello!");
    event["type"] = json!("subscription");
    event["subscriptionKind"] = json!("renewal");
    event["months"] = json!(3);
    assert!(matches!(
        observation(42, &event).unwrap().payload,
        LivePayload::Subscription {
            months: Some(3),
            gifted: false,
            ..
        }
    ));
    event["subscriptionKind"] = json!("gifts");
    event["memberCount"] = json!(4);
    let sub = observation(42, &event).unwrap();
    assert!(matches!(
        sub.payload,
        LivePayload::Subscription {
            months: None,
            gifted: true,
            ..
        }
    ));
    assert_eq!(sub.extensions["giftedSubscriptions"], 4);
}
