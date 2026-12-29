//! OAuth stays with the relay or local pilot controller. Each subscription has
//! exactly one active event source.
mod relay;
use base64::{engine::general_purpose::STANDARD, Engine};
use hyper::{
    body::HttpBody, server::conn::Http, service::service_fn, Body, Request, Response, StatusCode,
};
use ring::signature::{UnparsedPublicKey, RSA_PKCS1_2048_8192_SHA256};
use serde::Deserialize;
use serde_json::{json, Value};
use spki::{der::DecodePem, SubjectPublicKeyInfoOwned};
use std::{
    collections::VecDeque,
    convert::Infallible,
    path::{Path, PathBuf},
    sync::{
        atomic::{AtomicU64, Ordering},
        Arc, Mutex,
    },
    time::{Duration, SystemTime, UNIX_EPOCH},
};
use tiktools_provider_sdk::api::{live::LiveEventInput, ProviderError};
use tokio::{
    net::TcpListener,
    sync::{mpsc, oneshot},
    task::JoinSet,
    time::{interval, timeout},
};

const LIMIT: usize = 64 * 1024;
const INACTIVE: &str = "No active Kick chat subscription. Start the pilot for this channel.";
const KEY: &str = "Kick webhook public key unavailable";
const ADDRESS: &str = "127.0.0.1:17847";

#[derive(Deserialize, Clone)]
#[serde(deny_unknown_fields)]
struct Lease {
    channel: String,
    broadcaster: u64,
    subscription: String,
    expires: u64,
}

fn now() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs()
}

fn identifier(id: &str) -> bool {
    (1..=128).contains(&id.len())
        && id
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_')
}

fn active(path: &Path, channel: &str) -> Option<Lease> {
    use std::io::Read;
    let file = std::fs::File::open(path).ok()?;
    let metadata = file.metadata().ok()?;
    if !metadata.is_file() || metadata.len() > 1024 {
        return None;
    }
    let lease: Lease = serde_json::from_reader(file.take(1025)).ok()?;
    (lease.channel == channel
        && lease.broadcaster > 0
        && identifier(&lease.subscription)
        && (1..=90).contains(&lease.expires.saturating_sub(now())))
    .then_some(lease)
}

fn parse_key(body: &[u8]) -> Option<Vec<u8>> {
    let response: Value = serde_json::from_slice(body).ok()?;
    let pem = response["data"]["public_key"].as_str()?;
    let key = SubjectPublicKeyInfoOwned::from_pem(pem).ok()?;
    if key.algorithm.oid.to_string() != "1.2.840.113549.1.1.1" {
        return None;
    }
    Some(key.subject_public_key.as_bytes()?.to_vec())
}

async fn public_key() -> Option<Vec<u8>> {
    let mut response = reqwest::Client::builder()
        .redirect(reqwest::redirect::Policy::none())
        .build()
        .ok()?
        .get("https://api.kick.com/public/v1/public-key")
        .send()
        .await
        .ok()?
        .error_for_status()
        .ok()?;
    if !response.status().is_success() {
        return None;
    }
    let mut data = Vec::new();
    while let Some(chunk) = response.chunk().await.ok()? {
        if data.len() + chunk.len() > 8192 {
            return None;
        }
        data.extend_from_slice(&chunk);
    }
    parse_key(&data)
}

pub struct Connection {
    pub room: u64,
    pub alerts: bool,
    pub messages: mpsc::Receiver<LiveEventInput>,
    pub lost: Arc<AtomicU64>,
    pub closed: oneshot::Receiver<Option<&'static str>>,
    stop: Option<oneshot::Sender<()>>,
}

impl Connection {
    pub fn stop_reader(&mut self) {
        self.stop.take();
    }
}

pub async fn connect(channel: String) -> Result<Connection, ProviderError> {
    let root = std::env::var_os("TIKTOOLS_PROVIDER_DATA")
        .map(PathBuf::from)
        .ok_or_else(|| ProviderError::Transport(INACTIVE.into()))?;
    let config = relay::Config::read(&root)?;
    relay::select(
        config,
        &channel,
        local(&channel, root.join("pilot.json"), public_key()),
    )
    .await
}

async fn local(
    channel: &str,
    path: PathBuf,
    load_key: impl std::future::Future<Output = Option<Vec<u8>>>,
) -> Result<Connection, ProviderError> {
    let lease = active(&path, channel).ok_or_else(|| ProviderError::Transport(INACTIVE.into()))?;
    let key = timeout(Duration::from_secs(7), load_key)
        .await
        .ok()
        .flatten()
        .ok_or_else(|| ProviderError::RetryableTransport(KEY.into()))?;
    let listener = TcpListener::bind(ADDRESS)
        .await
        .map_err(|_| ProviderError::RetryableTransport("Kick webhook port unavailable".into()))?;
    listen(listener, lease, path, key, public_key).map_err(ProviderError::Transport)
}

struct SigningKey {
    bytes: Vec<u8>,
    next_refresh: tokio::time::Instant,
}

impl SigningKey {
    async fn verify(
        &mut self,
        signed: &[u8],
        signature: &[u8],
        refresh: impl std::future::Future<Output = Option<Vec<u8>>>,
    ) -> Result<(), StatusCode> {
        let valid = |bytes: &[u8]| {
            UnparsedPublicKey::new(&RSA_PKCS1_2048_8192_SHA256, bytes)
                .verify(signed, signature)
                .is_ok()
        };
        if valid(&self.bytes) {
            return Ok(());
        }
        // One shared refresh per minute bounds outbound work on bad signatures.
        let instant = tokio::time::Instant::now();
        if instant >= self.next_refresh {
            self.next_refresh = instant + Duration::from_secs(60);
            self.bytes = timeout(Duration::from_secs(3), refresh)
                .await
                .ok()
                .flatten()
                .ok_or(StatusCode::SERVICE_UNAVAILABLE)?;
            if valid(&self.bytes) {
                return Ok(());
            }
        }
        Err(StatusCode::UNAUTHORIZED)
    }
}

struct Receiver {
    lease: Lease,
    path: PathBuf,
    key: tokio::sync::Mutex<SigningKey>,
    messages: mpsc::Sender<LiveEventInput>,
    lost: Arc<AtomicU64>,
    recent: Mutex<VecDeque<String>>,
}

impl Receiver {
    fn authorized(&self) -> bool {
        active(&self.path, &self.lease.channel).is_some_and(|current| {
            current.subscription == self.lease.subscription
                && current.broadcaster == self.lease.broadcaster
        })
    }
    async fn receive(
        &self,
        request: Request<Body>,
        refresh: impl std::future::Future<Output = Option<Vec<u8>>>,
    ) -> Result<(), StatusCode> {
        if request.method() != hyper::Method::POST || request.uri().path() != "/kick" {
            return Err(StatusCode::NOT_FOUND);
        }
        let (parts, mut body) = request.into_parts();
        let header = |name: &str| {
            let mut values = parts.headers.get_all(name).iter();
            let value = values
                .next()
                .and_then(|h| h.to_str().ok())
                .ok_or(StatusCode::BAD_REQUEST)?;
            if values.next().is_some() {
                return Err(StatusCode::BAD_REQUEST);
            }
            Ok(value)
        };
        let id = header("kick-event-message-id")?;
        let timestamp = header("kick-event-message-timestamp")?;
        let sent =
            chrono::DateTime::parse_from_rfc3339(timestamp).map_err(|_| StatusCode::BAD_REQUEST)?;
        if !identifier(id)
            || sent.timestamp().abs_diff(now() as i64) > 300
            || header("kick-event-type")? != "chat.message.sent"
            || header("kick-event-version")? != "1"
            || header("kick-event-subscription-id")? != self.lease.subscription
        {
            return Err(StatusCode::FORBIDDEN);
        }
        let signature = STANDARD
            .decode(header("kick-event-signature")?)
            .map_err(|_| StatusCode::BAD_REQUEST)?;
        let mut signed = format!("{id}.{timestamp}.").into_bytes();
        let start = signed.len();
        while let Some(data) = body.data().await {
            let chunk = data.map_err(|_| StatusCode::BAD_REQUEST)?;
            if signed.len() - start + chunk.len() > LIMIT {
                return Err(StatusCode::PAYLOAD_TOO_LARGE);
            }
            signed.extend_from_slice(&chunk);
        }
        self.key
            .lock()
            .await
            .verify(&signed, &signature, refresh)
            .await?;
        if !self.authorized() {
            return Err(StatusCode::FORBIDDEN);
        }
        let data = self
            .map(&signed[start..])
            .ok_or(StatusCode::UNPROCESSABLE_ENTITY)?;
        let mut recent = self
            .recent
            .lock()
            .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
        if recent.iter().any(|seen| seen == id) {
            return Ok(());
        }
        match self.messages.try_send(data) {
            Ok(()) => {}
            Err(mpsc::error::TrySendError::Full(_)) => {
                self.lost.fetch_add(1, Ordering::Relaxed);
            }
            Err(mpsc::error::TrySendError::Closed(_)) => {
                return Err(StatusCode::SERVICE_UNAVAILABLE)
            }
        }
        if recent.len() == 512 {
            recent.pop_front();
        }
        recent.push_back(id.to_owned());
        Ok(())
    }

    fn map(&self, raw: &[u8]) -> Option<LiveEventInput> {
        let event: Value = serde_json::from_slice(raw).ok()?;
        let sender = &event["sender"];
        let owner = &event["broadcaster"];
        if owner["user_id"] != self.lease.broadcaster
            || owner["channel_slug"] != self.lease.channel
            || sender["is_anonymous"] != false
        {
            return None;
        }
        let data = json!({
            "id":event["message_id"], "chatroom_id":self.lease.broadcaster,
            "content":event["content"], "created_at":event["created_at"],
            "sender":{"id":sender["user_id"], "username":sender["username"], "slug":sender["channel_slug"]}
        }).to_string();
        crate::chat::decode(&data, self.lease.broadcaster)
    }
}

fn listen<F: std::future::Future<Output = Option<Vec<u8>>> + Send + 'static>(
    listener: TcpListener,
    lease: Lease,
    path: PathBuf,
    key: Vec<u8>,
    refresh: fn() -> F,
) -> Result<Connection, String> {
    let (tx, messages) = mpsc::channel(128);
    let (stop, mut shutdown) = oneshot::channel();
    let (done, closed) = oneshot::channel();
    let lost = Arc::new(AtomicU64::new(0));
    let room = lease.broadcaster;
    let receiver = Arc::new(Receiver {
        lease,
        path,
        key: tokio::sync::Mutex::new(SigningKey {
            bytes: key,
            next_refresh: tokio::time::Instant::now(),
        }),
        messages: tx,
        lost: lost.clone(),
        recent: Mutex::default(),
    });
    if !receiver.authorized() {
        return Err(INACTIVE.into());
    }
    tokio::spawn(async move {
        let mut tasks = JoinSet::new();
        let mut check = interval(Duration::from_secs(1));
        loop {
            tokio::select! {
                biased;
                _ = &mut shutdown => break,
                _ = check.tick() => if !receiver.authorized() { return; },
                Some(_) = tasks.join_next(), if !tasks.is_empty() => {},
                incoming = listener.accept(), if tasks.len() < 16 => {
                    let Ok((socket, _)) = incoming else { break; };
                    let receiver = receiver.clone();
                    tasks.spawn(async move {
                        let service = service_fn(move |request| {
                            let receiver = receiver.clone();
                            async move {
                                let status = match receiver.receive(request, refresh()).await {
                                    Ok(()) => StatusCode::NO_CONTENT,
                                    Err(status) => status,
                                };
                                let mut response = Response::new(Body::empty());
                                *response.status_mut() = status;
                                Ok::<_,Infallible>(response)
                            }
                        });
                        let http = Http::new().http1_only(true).http1_keep_alive(false)
                            .max_buf_size(16384).serve_connection(socket,service);
                        let _ = timeout(Duration::from_secs(5), http).await;
                    });
                }
            }
        }
        tasks.shutdown().await;
        let _ = done.send(None);
    });
    Ok(Connection {
        alerts: false,
        room,
        messages,
        lost,
        closed,
        stop: Some(stop),
    })
}

#[cfg(test)]
mod tests;
