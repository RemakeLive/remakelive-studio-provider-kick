//! Manual guest pilot only. Never package this executable.
#[path = "../src/chat.rs"]
mod chat;
#[path = "../src/provider.rs"]
mod provider;

mod transport {
    mod real {
        include!("../src/transport.rs");
    }
    use std::sync::atomic::{AtomicBool, Ordering};

    pub async fn connect(channel: String) -> Result<real::Connection, String> {
        static FIRST: AtomicBool = AtomicBool::new(true);
        let mut reader = real::connect(channel).await?;
        // connect returns only after receiving a positive subscribe reply.
        if FIRST.swap(false, Ordering::Relaxed) {
            reader.stop_reader();
        }
        Ok(reader)
    }
}

fn main() -> std::io::Result<()> {
    provider::run()
}
