// Same SDK and subscription handler, with a deterministic transport in a child process.
#[path = "../src/chat.rs"]
mod chat;
#[path = "../src/provider.rs"]
mod provider;
use serde_json::{json, Value};
use std::{
    io::{Read, Write},
    process::{Command, Stdio},
};

mod transport {
    use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
    use tokio::sync::mpsc;
    use tokio::sync::oneshot;
    pub struct Connection {
        pub room: u64,
        pub messages: mpsc::Receiver<String>,
        pub lost: AtomicU64,
        pub closed: oneshot::Receiver<()>,
        tail: Option<(mpsc::Sender<String>, String)>,
        idle: Option<oneshot::Sender<()>>,
    }
    impl Connection {
        pub fn stop_reader(&mut self) {
            if let Some(done) = self.idle.take() {
                if let Some((sender, last)) = self.tail.take() {
                    self.lost.fetch_add(1, Ordering::Relaxed);
                    sender.try_send(last).unwrap();
                }
                let _ = done.send(());
            }
        }
    }
    pub async fn connect(name: String) -> Result<Connection, String> {
        assert_eq!(name, "demo");
        static CONNECTED: AtomicBool = AtomicBool::new(false);
        let reconnect = CONNECTED.swap(true, Ordering::Relaxed);
        let (done, closed) = oneshot::channel();
        let (tx, messages) = mpsc::channel(8);
        let first = serde_json::json!({
            "id":"m1","chatroom_id":42,"content":"hola 🎵",
            "created_at":"2026-01-01T00:00:00Z",
            "sender":{"id":123,"username":"Demo","slug":"demo"}
        });
        let mut second = first.clone();
        second["id"] = "m2".into();
        let changed = std::env::var_os("KICK_FIXTURE_CHANGED").is_some();
        if changed && !reconnect {
            // An overflow may be the last thing observed before disconnect.
        } else if reconnect {
            tx.try_send(second.to_string()).unwrap();
            second["id"] = "m3".into();
            second["content"] = "🎵[emote:37236:ThisIsFine]".into();
            tx.try_send(second.to_string()).unwrap();
        } else {
            for msg in [
                "broken".into(),
                first.to_string(),
                first.to_string(),
                second.to_string(),
            ] {
                tx.try_send(msg).unwrap();
            }
        }
        // First close races with queued events. The second stays idle until host EOF.
        let idle = if reconnect {
            Some(done)
        } else {
            done.send(()).unwrap();
            None
        };
        Ok(Connection {
            room: if changed && reconnect { 43 } else { 42 },
            messages,
            lost: AtomicU64::new(if reconnect { 0 } else { 2 }),
            closed,
            idle,
            tail: std::env::var_os("KICK_FIXTURE_TAIL").map(|_| {
                second["id"] = "m4".into();
                (tx, second.to_string())
            }),
        })
    }
}

fn frame(reader: &mut impl Read) -> Value {
    let mut header = [0; 4];
    reader.read_exact(&mut header).unwrap();
    let size = u32::from_be_bytes(header) as usize;
    assert!(size <= 4 * 1024 * 1024);
    let mut data = vec![0; size];
    reader.read_exact(&mut data).unwrap();
    serde_json::from_slice(&data).unwrap()
}

#[derive(Clone, Copy, PartialEq)]
enum Case {
    Invalid,
    RoomChanged,
    Idle,
    Backoff,
}

fn check(case: Case) {
    let mock = case != Case::Invalid;
    let changed = case == Case::RoomChanged;
    let mut command = if mock {
        let mut c = Command::new(std::env::current_exe().unwrap());
        c.arg("--fixture");
        c.env_remove("KICK_FIXTURE_CHANGED");
        if case == Case::Idle {
            c.env("KICK_FIXTURE_TAIL", "1");
        }
        if changed {
            c.env("KICK_FIXTURE_CHANGED", "1");
        }
        c
    } else {
        Command::new(env!("CARGO_BIN_EXE_tiktools-provider-kick"))
    };
    let mut child = command
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .spawn()
        .unwrap();
    let mut output = child.stdout.take().unwrap();
    let mut input = child.stdin.take().unwrap();
    assert_eq!(
        frame(&mut output),
        json!({"kind":"hello","id":"org.remakelive.kick","protocol":1})
    );
    let channel = if mock { "@Demo" } else { "invalid channel" };
    let req = json!({"command":"subscribe","stream":"s1","channel":channel}).to_string();
    input.write_all(&(req.len() as u32).to_be_bytes()).unwrap();
    input.write_all(req.as_bytes()).unwrap();
    if mock {
        let mut next = || {
            let msg = frame(&mut output)["batch"]["messages"][0].clone();
            assert_eq!(msg["stream"], "s1");
            msg
        };
        let start = next();
        assert_eq!(start["kind"], "session_start");
        assert_eq!(start["channel"]["id"], "@Demo");
        assert_eq!(start["channel"]["roomId"], "42");
        assert_eq!(next()["lost"], 2);
        if changed {
            assert_eq!(next()["state"], "reconnecting");
            let end = next();
            assert_eq!(end["kind"], "session_end");
            assert!(end["error"]["message"]
                .as_str()
                .unwrap()
                .contains("chatroom changed"));
        } else {
            let chat = next();
            assert_eq!(chat["event"]["user"]["id"], "123");
            assert_eq!(chat["event"]["occurredAt"], 1767225600000u64);
            assert_eq!(chat["event"]["payload"]["comment"], "hola 🎵");
            assert_eq!(chat["event"]["sourceEventId"], "m1");
            assert_eq!(next()["event"]["sourceEventId"], "m2");
            let retry = next();
            assert_eq!(retry["state"], "reconnecting");
            assert_eq!(retry["retryAfterMs"], 1000);
            if case == Case::Idle {
                assert_eq!(next()["state"], "connected");
                let resumed = next();
                assert_eq!(resumed["event"]["sourceEventId"], "m3");
                assert_eq!(resumed["event"]["extensions"]["chatEmotes"][0]["index"], 2);
            }
        }
    } else {
        assert_eq!(frame(&mut output)["kind"], "failure");
    }
    drop(input);
    if case == Case::Idle {
        let gap = frame(&mut output)["batch"]["messages"][0].clone();
        assert_eq!(gap["kind"], "gap");
        assert_eq!(gap["lost"], 1);
        let last = frame(&mut output)["batch"]["messages"][0].clone();
        assert_eq!(last["event"]["sourceEventId"], "m4");
    }
    if matches!(case, Case::Idle | Case::Backoff) {
        let end = frame(&mut output);
        let messages = end["batch"]["messages"].as_array().unwrap();
        assert_eq!(messages.len(), 1);
        assert_eq!(messages[0]["kind"], "session_end");
        assert_eq!(messages[0]["stream"], "s1");
        assert!(messages[0]["error"].is_null());
    }
    assert_eq!(output.read(&mut [0; 1]).unwrap(), 0);
    assert!(child.wait().unwrap().success());
}

fn main() {
    if std::env::args().nth(1).as_deref() == Some("--fixture")
        || std::env::current_exe().unwrap().file_stem()
            == Some(std::ffi::OsStr::new("tiktools-provider-kick"))
    {
        provider::run().unwrap();
        return;
    }
    std::thread::spawn(|| {
        std::thread::sleep(std::time::Duration::from_secs(10));
        eprintln!("Provider did not complete the handshake or exit after EOF");
        std::process::exit(1);
    });
    check(Case::Invalid);
    check(Case::Idle);
    check(Case::Backoff);
    check(Case::RoomChanged);
}
