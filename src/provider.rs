use crate::{chat, transport};
use std::{collections::VecDeque, sync::atomic::Ordering, time::Duration};
use tiktools_provider_sdk::{
    api::{
        live::{
            Capabilities, ChannelInput, LiveEventInput, LivePayload, PlatformError,
            PlatformIngestMessage as Message, SessionState,
        },
        ProviderError,
    },
    serve, Session,
};
use tokio::time::sleep;

const ID: &str = "org.remakelive.kick";

// Signed webhook and relay readers validate typed observations before queuing.
// The standalone guest experiment and protocol fixtures provide raw chat frames.
trait Observation {
    fn into_event(self, room: u64) -> Option<LiveEventInput>;
}

impl Observation for String {
    fn into_event(self, room: u64) -> Option<LiveEventInput> {
        chat::decode(&self, room)
    }
}

impl Observation for LiveEventInput {
    fn into_event(self, _: u64) -> Option<LiveEventInput> {
        Some(self)
    }
}

pub fn run() -> std::io::Result<()> {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()?;
    let result = runtime.block_on(serve(ID, async |session, request| {
        let extended = matches!(request, tiktools_provider_sdk::Request::SubscribeV2 { .. });
        session
            .subscribe_cooperative(request, async |session, stream, channel| {
                subscribe(session, stream, channel, extended).await
            })
            .await
    }));
    // Tokio stdin and libcurl can outlive the one request served by this process.
    runtime.shutdown_background();
    result
}

fn login(input: &str) -> Option<String> {
    let channel = input.strip_prefix('@').unwrap_or(input);
    ((1..=64).contains(&channel.len())
        && channel
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-')))
    .then(|| channel.to_ascii_lowercase())
}

async fn push(session: &mut Session, msg: Message) -> Result<(), ProviderError> {
    session
        .ingest(vec![msg])
        .await
        .map_err(|_| ProviderError::Task("Host disconnected".into()))
}

async fn finish(session: &mut Session, stream: String) -> Result<(), ProviderError> {
    push(
        session,
        Message::SessionEnd {
            stream,
            error: None,
        },
    )
    .await
}

async fn subscribe(
    session: &mut Session,
    stream: String,
    requested: String,
    extended: bool,
) -> Result<(), ProviderError> {
    let channel =
        login(&requested).ok_or_else(|| ProviderError::Task("Invalid Kick channel".into()))?;
    let mut room = None;
    let mut alerts = false;
    let mut last_error: Option<String> = None;
    let mut seen = VecDeque::new();
    // Keep the same pending stdin read for the whole subscription. Never
    // cancel a partial frame write when the host closes its request pipe.
    let eof = Session::closed();
    tokio::pin!(eof);
    'attempts: for attempt in 0..=3 {
        if attempt > 0 {
            let delay = 1000u64 << (attempt - 1);
            push(
                session,
                Message::SessionState {
                    stream: stream.clone(),
                    state: SessionState::Reconnecting,
                    reconnect_attempt: attempt,
                    retry_after_ms: Some(delay),
                    error: None,
                },
            )
            .await?;
            tokio::select! {
                biased;
                () = &mut eof => return finish(session, stream).await,
                () = sleep(Duration::from_millis(delay)) => {},
            }
        }
        let result = tokio::select! {
            biased;
            () = &mut eof => {
                if room.is_none() {
                    return Ok(());
                }
                return finish(session, stream).await;
            }
            result = transport::connect(channel.clone()) => result,
        };
        let mut connection = match result {
            Ok(connection) => connection,
            Err(error) => {
                if room.is_none() {
                    return Err(error);
                }
                last_error = Some(error.to_string());
                if matches!(error, ProviderError::RetryableTransport(_)) {
                    continue;
                }
                break;
            }
        };
        if room.is_some_and(|old| old != connection.room) {
            last_error = Some("resolved chatroom changed during reconnect".into());
            connection.stop_reader();
            break;
        }
        last_error = None;
        let start = if room.is_none() {
            room = Some(connection.room);
            alerts = connection.alerts;
            Message::SessionStart {
                stream: stream.clone(),
                channel: ChannelInput {
                    id: requested.clone(),
                    handle: channel.clone(),
                    room_id: connection.room.to_string(),
                },
                capabilities: Capabilities {
                    chat: true,
                    follows: alerts,
                    gifts: alerts,
                    subscriptions: alerts,
                    room_notices: alerts && extended,
                    ..Default::default()
                },
            }
        } else {
            Message::SessionState {
                stream: stream.clone(),
                state: SessionState::Connected,
                reconnect_attempt: attempt,
                retry_after_ms: None,
                error: None,
            }
        };
        push(session, start).await?;
        let mut stopping = false;
        loop {
            let data = tokio::select! {
                // The reader can finish while its bounded queue still has messages.
                // Drain it before reconnecting, even when both futures are ready.
                biased;
                () = &mut eof, if !stopping => {
                    stopping = true;
                    connection.stop_reader();
                    continue;
                }
                Some(data) = connection.messages.recv() => Ok(Some(data)),
                result = &mut connection.closed => match result {
                    Ok(None) => Ok(None),
                    Ok(Some(reason)) => Err(reason),
                    Err(_) => Err("reader exited unexpectedly"),
                },
            };
            let lost = connection.lost.swap(0, Ordering::Relaxed);
            if lost > 0 {
                push(
                    session,
                    Message::Gap {
                        stream: stream.clone(),
                        lost,
                    },
                )
                .await?;
            }
            // The reader can drop its last publication while the queue is
            // full, after the consumer's previous counter swap.
            let data = match data {
                Ok(Some(data)) => data,
                Ok(None) => break,
                // After SessionStart even an unexpected reader failure must
                // close the stream, after the last loss report has been sent.
                Err(reason) => {
                    last_error = Some(reason.into());
                    break 'attempts;
                }
            };
            let Some(event) = data.into_event(connection.room) else {
                continue;
            };
            // Reconnection cannot upgrade the capabilities negotiated on SessionStart.
            if !alerts && !matches!(event.payload, LivePayload::Chat { .. }) {
                continue;
            }
            if !extended && matches!(event.payload, LivePayload::RoomNotice { .. }) {
                continue;
            }
            if let Some(id) = &event.source_event_id {
                let key = (event.payload.event_type(), id.clone());
                if seen.contains(&key) {
                    continue;
                }
                if seen.len() == 512 {
                    seen.pop_front();
                }
                seen.push_back(key);
            }
            push(
                session,
                Message::Event {
                    stream: stream.clone(),
                    event: Box::new(event),
                },
            )
            .await?;
        }
        if stopping {
            return finish(session, stream).await;
        }
    }
    let message = match last_error {
        Some(error) => format!("Kick chat disconnected: {error}"),
        None => "Kick chat disconnected".into(),
    };
    push(
        session,
        Message::SessionEnd {
            stream,
            error: Some(PlatformError {
                code: "transport".into(),
                message,
            }),
        },
    )
    .await
}
