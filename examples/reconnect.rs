//! Manual guest pilot only. Never package this executable.
#[path = "../src/chat.rs"]
mod chat;
#[path = "../src/provider.rs"]
mod provider;

mod transport {
    mod real {
        include!("reconnect/guest.rs");
    }
    use std::sync::atomic::{AtomicBool, Ordering};

    use tiktools_provider_sdk::api::ProviderError;

    pub async fn connect(channel: String) -> Result<real::Connection, ProviderError> {
        static FIRST: AtomicBool = AtomicBool::new(true);
        let mut reader = real::connect(channel)
            .await
            .map_err(ProviderError::RetryableTransport)?;
        // connect returns only after receiving a positive subscribe reply.
        if FIRST.swap(false, Ordering::Relaxed) {
            reader.stop_reader();
        }
        Ok(reader)
    }
}

fn main() -> std::io::Result<()> {
    if std::env::args().nth(1).as_deref() != Some("--kick-approved") {
        return Err(std::io::Error::other("Written Kick approval required"));
    }
    provider::run()
}
