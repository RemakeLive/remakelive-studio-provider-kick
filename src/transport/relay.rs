//! Opt-in, read-only guest transport. The selected origin is trusted to
//! authenticate Kick deliveries before events reach desktop automations.
use super::{Connection, ProviderError, LIMIT};
use hyper::body::Bytes;
use reqwest::{Response, StatusCode, Url};
use serde::Deserialize;
use serde_json::{json, Value};
use std::{
    future::Future,
    io::{ErrorKind, Read},
    path::Path,
    sync::{
        atomic::{AtomicU64, Ordering},
        Arc,
    },
    time::Duration,
};
use tiktools_provider_sdk::api::live::{
    payload::RoomNoticeData, LiveEventInput, LivePayload, ViewerInput,
};
use tokio::{
    sync::{mpsc, oneshot},
    time::timeout,
};

const INVALID: &str = "Invalid Kick relay.json. Set a trusted HTTPS origin and localFallback.";
const PROTOCOL: &str = "Invalid Kick relay response";
const IDLE: Duration = Duration::from_secs(45);

pub(super) struct Config {
    endpoint: Url,
    local_fallback: bool,
}

impl Config {
    fn parse(data: &[u8]) -> Option<Self> {
        #[derive(Deserialize)]
        #[serde(deny_unknown_fields, rename_all = "camelCase")]
        struct Settings {
            origin: String,
            local_fallback: bool,
        }
        let settings: Settings = serde_json::from_slice(data).ok()?;
        let mut endpoint = Url::parse(&settings.origin).ok()?;
        if endpoint.scheme() != "https"
            || settings
                .origin
                .strip_suffix('/')
                .unwrap_or(&settings.origin)
                != endpoint.origin().ascii_serialization()
        {
            return None;
        }
        endpoint.set_path("/v1/live/kick");
        Some(Self {
            endpoint,
            local_fallback: settings.local_fallback,
        })
    }

    pub(super) fn read(root: &Path) -> Result<Option<Self>, ProviderError> {
        let invalid = || ProviderError::Task(INVALID.into());
        let file = match std::fs::File::open(root.join("relay.json")) {
            Ok(file) => file,
            Err(e) if e.kind() == ErrorKind::NotFound => return Ok(None),
            Err(_) => return Err(invalid()),
        };
        if !file.metadata().map_err(|_| invalid())?.is_file() {
            return Err(invalid());
        }
        let mut data = Vec::new();
        file.take(1025)
            .read_to_end(&mut data)
            .map_err(|_| invalid())?;
        if data.len() > 1024 {
            return Err(invalid());
        }
        Self::parse(&data).map(Some).ok_or_else(invalid)
    }
}

fn unavailable() -> ProviderError {
    ProviderError::RetryableTransport("Kick relay unavailable".into())
}

fn invalid() -> ProviderError {
    ProviderError::Transport(PROTOCOL.into())
}

pub(super) async fn select(
    config: Option<Config>,
    channel: &str,
    local: impl Future<Output = Result<Connection, ProviderError>>,
) -> Result<Connection, ProviderError> {
    let Some(config) = config else {
        return local.await;
    };
    let result = timeout(Duration::from_secs(8), open(config.endpoint, channel))
        .await
        .unwrap_or_else(|_| Err(unavailable()));
    match result {
        Err(ProviderError::RetryableTransport(_)) if config.local_fallback => local.await,
        other => other,
    }
}

async fn open(endpoint: Url, channel: &str) -> Result<Connection, ProviderError> {
    let response = reqwest::Client::builder()
        .redirect(reqwest::redirect::Policy::none())
        .no_proxy()
        .build()
        .map_err(|_| invalid())?
        .post(endpoint)
        .json(&json!({"uniqueId":channel}))
        .send()
        .await
        .map_err(|_| unavailable())?;
    match response.status() {
        StatusCode::OK => (),
        StatusCode::BAD_GATEWAY | StatusCode::SERVICE_UNAVAILABLE | StatusCode::GATEWAY_TIMEOUT => {
            return Err(unavailable())
        }
        StatusCode::TOO_MANY_REQUESTS => {
            return Err(ProviderError::RateLimited { retry_after: None })
        }
        status => {
            return Err(ProviderError::Transport(format!(
                "Kick relay refused channel (HTTP {})",
                status.as_u16()
            )))
        }
    }
    let mime = response
        .headers()
        .get(reqwest::header::CONTENT_TYPE)
        .and_then(|h| h.to_str().ok())
        .and_then(|v| v.split(';').next());
    if mime != Some("application/x-ndjson") {
        return Err(invalid());
    }
    let mut stream = Frames {
        response,
        rest: Bytes::new(),
    };
    let first = stream.next().await?;
    if first["type"] != "connected" {
        return Err(invalid());
    }
    let room = kick_id(&first["roomId"]).ok_or_else(invalid)?;
    let (tx, messages) = mpsc::channel(128);
    let (stop, mut shutdown) = oneshot::channel();
    let (done, closed) = oneshot::channel();
    let lost = Arc::new(AtomicU64::new(0));
    let drops = lost.clone();
    tokio::spawn(async move {
        let reason = tokio::select! {
            biased;
            _ = &mut shutdown => None,
            reason = stream.listen(room, tx, drops) => reason,
        };
        let _ = done.send(reason);
    });
    Ok(Connection {
        alerts: true,
        room,
        messages,
        lost,
        closed,
        stop: Some(stop),
    })
}

struct Frames {
    response: Response,
    rest: Bytes,
}

impl Frames {
    async fn next(&mut self) -> Result<Value, ProviderError> {
        let mut line = Vec::new();
        loop {
            if self.rest.is_empty() {
                self.rest = self
                    .response
                    .chunk()
                    .await
                    .map_err(|_| unavailable())?
                    .ok_or_else(unavailable)?;
            }
            let end = self.rest.iter().position(|&b| b == b'\n');
            let count = end.unwrap_or(self.rest.len());
            if count > LIMIT - line.len() {
                return Err(invalid());
            }
            line.extend_from_slice(&self.rest.split_to(count));
            if end.is_some() {
                let _ = self.rest.split_to(1);
                return serde_json::from_slice(&line).map_err(|_| invalid());
            }
        }
    }

    async fn listen(
        &mut self,
        room: u64,
        tx: mpsc::Sender<LiveEventInput>,
        lost: Arc<AtomicU64>,
    ) -> Option<&'static str> {
        loop {
            let frame = match timeout(IDLE, self.next()).await {
                Err(_) | Ok(Err(ProviderError::RetryableTransport(_))) => return None,
                Ok(Err(_)) => return Some(PROTOCOL),
                Ok(Ok(frame)) => frame,
            };
            match frame["type"].as_str() {
                Some("ping") => continue,
                Some("closed") => return Some("Kick relay ended this session"),
                Some("event") => {
                    if let Some(data) = observation(room, &frame["event"]) {
                        match tx.try_send(data) {
                            Ok(()) => (),
                            Err(mpsc::error::TrySendError::Full(_)) => {
                                lost.fetch_add(1, Ordering::Relaxed);
                            }
                            Err(mpsc::error::TrySendError::Closed(_)) => return None,
                        }
                    }
                }
                _ => return Some(PROTOCOL),
            }
        }
    }
}

fn kick_id(value: &Value) -> Option<u64> {
    let digits = value.as_str()?.strip_prefix("kick:")?;
    let id = digits.parse::<u64>().ok()?;
    (id > 0 && id.to_string() == digits).then_some(id)
}

fn observation(room: u64, event: &Value) -> Option<LiveEventInput> {
    if event["isHistory"] != false {
        return None;
    }
    let sender = &event["user"];
    let uid = kick_id(&sender["uniqueId"])?;
    let nickname = sender["nickname"]
        .as_str()
        .filter(|v| crate::chat::valid(v, 128))?;
    let id = event["msgId"]
        .as_str()
        .filter(|v| super::identifier(v) && *v != "0")?;
    let mut extensions = serde_json::Map::new();
    let payload = match event["type"].as_str()? {
        "chat" => {
            let data = json!({
                "id":id, "chatroom_id":room, "content":event["comment"],
                "sender":{"id":uid, "username":nickname}
            });
            return crate::chat::decode(&data.to_string(), room);
        }
        "social" if event["action"] == 1 => LivePayload::Follow,
        "redemption" if event["status"] == "accepted" => {
            let title = event["rewardTitle"]
                .as_str()
                .filter(|s| crate::chat::valid(s, 256))?;
            let cost = event["cost"].as_u64().filter(|n| *n <= u32::MAX as u64)?;
            extensions.insert("channelPointCost".into(), json!(cost));
            if let Some(input) = event["comment"]
                .as_str()
                .filter(|s| crate::chat::valid(s, 2048))
            {
                extensions.insert("rewardInput".into(), json!(input));
            }
            LivePayload::RoomNotice {
                data: Box::new(RoomNoticeData {
                    content: title.into(),
                    source: 0,
                    scene: "channel_reward".into(),
                    sub_scene: "accepted".into(),
                    is_welcome: false,
                    support_landscape: false,
                    show_duration_ms: 0,
                    schema: String::new(),
                    signature: String::new(),
                    signature_version: String::new(),
                    icon_url: None,
                }),
            }
        }
        "subscription" => {
            let kind = event["subscriptionKind"].as_str()?;
            let months = match kind {
                "new" | "renewal" => Some(
                    event["months"]
                        .as_u64()
                        .filter(|n| (1..=u32::MAX as u64).contains(n))?,
                ),
                "gifts" => {
                    let count = event["memberCount"].as_u64().filter(|n| *n > 0)?;
                    extensions.insert("giftedSubscriptions".into(), json!(count));
                    None
                }
                _ => return None,
            };
            extensions.insert("subscriptionKind".into(), json!(kind));
            LivePayload::Subscription {
                tier: None,
                months,
                gifted: kind == "gifts",
            }
        }
        "gift"
            if event["repeatCount"] == 1
                && event["streakable"] == false
                && event["repeatEnd"] == true =>
        {
            let name = event["giftName"]
                .as_str()
                .filter(|v| crate::chat::valid(v, 128))?;
            let amount = event["giftAmount"].as_str()?;
            let value = amount.parse::<u64>().ok()?;
            if value == 0 || value.to_string() != amount {
                return None;
            }
            if let Some(note) = event["comment"]
                .as_str()
                .filter(|s| crate::chat::valid(s, 2048))
            {
                extensions.insert("giftMessage".into(), json!(note));
            }
            // Kick v1 has no catalog ID. Preserve the exact gift name as its key.
            LivePayload::Gift {
                id: name.into(),
                name: name.into(),
                count: 1,
                unit: "KICKs".into(),
                amount: amount.into(),
            }
        }
        _ => return None,
    };
    Some(LiveEventInput {
        source_event_id: Some(id.into()),
        occurred_at: None,
        is_history: false,
        user: Some(ViewerInput {
            id: uid.to_string(),
            handle: String::new(),
            display_name: nickname.into(),
            avatar_url: None,
        }),
        payload,
        extensions,
    })
}

#[cfg(test)]
mod tests;
