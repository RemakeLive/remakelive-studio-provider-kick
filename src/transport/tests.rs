use super::*;
use ring::{
    rand::SystemRandom,
    signature::{RsaKeyPair, RSA_PKCS1_SHA256},
};
use std::{
    io::Write,
    process::{Command, Stdio},
};

// Ephemeral signing material stays in memory. Only the loopback test can inject
// a public key. The packaged provider always loads Kick's current key via TLS.
fn keys() -> (RsaKeyPair, Vec<u8>) {
    let private = Command::new("openssl")
        .args([
            "genpkey",
            "-algorithm",
            "RSA",
            "-pkeyopt",
            "rsa_keygen_bits:2048",
            "-outform",
            "DER",
        ])
        .output()
        .unwrap();
    assert!(private.status.success());
    let mut child = Command::new("openssl")
        .args(["pkey", "-inform", "DER", "-pubout"])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .spawn()
        .unwrap();
    child
        .stdin
        .take()
        .unwrap()
        .write_all(&private.stdout)
        .unwrap();
    let result = child.wait_with_output().unwrap();
    assert!(result.status.success());
    let pem = String::from_utf8(result.stdout).unwrap();
    let response = json!({"data":{"public_key":pem}}).to_string();
    let pair = RsaKeyPair::from_der(&private.stdout)
        .or_else(|_| RsaKeyPair::from_pkcs8(&private.stdout))
        .unwrap();
    (pair, parse_key(response.as_bytes()).unwrap())
}

fn request(url: &str, body: &str, pair: &RsaKeyPair, timestamp: u64) -> reqwest::RequestBuilder {
    let mut sig = vec![0; pair.public().modulus_len()];
    let time = chrono::DateTime::from_timestamp(timestamp as i64, 0)
        .unwrap()
        .to_rfc3339();
    pair.sign(
        &RSA_PKCS1_SHA256,
        &SystemRandom::new(),
        format!("delivery.{time}.{body}").as_bytes(),
        &mut sig,
    )
    .unwrap();
    reqwest::Client::builder()
        .no_proxy()
        .timeout(Duration::from_secs(3))
        .build()
        .unwrap()
        .post(url)
        .header("Kick-Event-Message-Id", "delivery")
        .header("Kick-Event-Message-Timestamp", time)
        .header("Kick-Event-Type", "chat.message.sent")
        .header("Kick-Event-Version", "1")
        .header("Kick-Event-Subscription-Id", "chat-1")
        .header("Kick-Event-Signature", STANDARD.encode(sig))
        .body(body.to_owned())
}

async fn status(request: reqwest::RequestBuilder) -> u16 {
    request.send().await.unwrap().status().as_u16()
}

#[tokio::test]
async fn only_authorized_signed_chat_reaches_the_queue_and_revocation_stops_idle_reader() {
    let (pair, key) = keys();
    let path = std::env::temp_dir().join(format!("kick-{}-{}.json", std::process::id(), now()));
    let mut file = std::fs::File::create_new(&path).unwrap();
    write!(
        file,
        "{}",
        json!({"channel":"demo","broadcaster":42,"subscription":"chat-1","expires":now()+75})
    )
    .unwrap();
    drop(file);
    assert!(active(&path, "other").is_none());
    let lease = active(&path, "demo").unwrap();
    let socket = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = socket.local_addr().unwrap();
    let url = format!("http://{address}/kick");
    let mut conn = listen(socket, lease, path.clone(), key, || async { None }).unwrap();
    let body = json!({
        "broadcaster":{"user_id":42,"channel_slug":"demo"},
        "sender":{"user_id":123,"username":"Example","channel_slug":"example","is_anonymous":false},
        "message_id":"m1","content":"hola 🎵","created_at":"2026-01-01T00:00:00Z"
    })
    .to_string();
    let send = || request(&url, &body, &pair, now());
    assert_eq!(status(send().body("changed")).await, 503);
    assert_eq!(status(send().body(vec![0; LIMIT + 1])).await, 413);
    assert_eq!(status(request(&url, &body, &pair, now() - 301)).await, 403);
    assert_eq!(status(send().header("Kick-Event-Type", "other")).await, 400);
    let other = body.replace("demo", "other");
    assert_eq!(status(request(&url, &other, &pair, now())).await, 422);
    assert!(conn.messages.try_recv().is_err());

    assert_eq!(status(send()).await, 204);
    assert_eq!(status(send()).await, 204);
    let event = crate::chat::decode(&conn.messages.try_recv().unwrap(), 42).unwrap();
    assert_eq!(event.source_event_id.as_deref(), Some("m1"));
    assert_eq!(event.occurred_at, Some(1767225600000));
    assert!(conn.messages.try_recv().is_err());

    std::fs::remove_file(path).unwrap();
    assert!(timeout(Duration::from_secs(3), &mut conn.closed)
        .await
        .unwrap()
        .is_err());
    assert!(TcpListener::bind(address).await.is_ok());
}

#[tokio::test]
async fn rotated_key_verifies_the_same_delivery_and_bounds_refreshes() {
    let (pair, key) = keys();
    let mut state = SigningKey {
        bytes: vec![],
        next_refresh: tokio::time::Instant::now(),
    };
    let mut signature = vec![0; pair.public().modulus_len()];
    pair.sign(
        &RSA_PKCS1_SHA256,
        &SystemRandom::new(),
        b"delivery",
        &mut signature,
    )
    .unwrap();
    state
        .verify(b"delivery", &signature, async { Some(key) })
        .await
        .unwrap();
    assert_eq!(
        state
            .verify(b"changed", &signature, async {
                panic!("repeated key request")
            })
            .await,
        Err(StatusCode::UNAUTHORIZED)
    );
}

#[tokio::test]
async fn retries_local_key_outage_only_while_the_subscription_is_active() {
    let path =
        std::env::temp_dir().join(format!("kick-outage-{}-{}.json", std::process::id(), now()));
    let mut file = std::fs::File::create_new(&path).unwrap();
    write!(
        file,
        "{}",
        json!({"channel":"demo","broadcaster":42,"subscription":"chat-1","expires":now()+75})
    )
    .unwrap();
    drop(file);
    assert!(matches!(
        local("demo", path.clone(), async { None }).await,
        Err(ProviderError::RetryableTransport(_))
    ));
    std::fs::remove_file(&path).unwrap();
    assert!(matches!(
        local("demo", path, async {
            panic!("revoked lease must stop before fetching keys")
        })
        .await,
        Err(ProviderError::Transport(_))
    ));
}
