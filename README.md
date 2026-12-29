# Kick alerts for RemakeLive Studio

This opt-in developer pilot delivers read-only live events to the [Studio LIVE SDK](https://github.com/RemakeLive/remakelive-studio-provider-sdk). The executable reads a trusted guest relay or accepts signed Kick webhooks locally for one authorized channel. Studio starts one process per subscription. There is no default bundle entry or public signed release.

## Try it without a Kick account

Run the offline checks with Rust, OpenSSL 3 and Python 3.11 or later.

```sh
cargo test --locked --all-targets
python3 -B scripts/test_pilot.py
python3 -B scripts/test_reconnect.py
```

These checks include signed HTTP deliveries on loopback, key rotation, rejected messages, replay, controller cleanup, idle shutdown and queue saturation. To drive the actual RC3 desktop with fictional messages, see [offline host acceptance](#offline-host-acceptance).

## Verify a random live stream

[Create a Kick app](https://github.com/KickEngineering/KickDevDocs/blob/main/getting-started/kick-apps-setup.md) and enable 2FA. The following read-only check samples one entry from the first page of up to 25 [active livestreams](https://github.com/KickEngineering/KickDevDocs/blob/main/apis/livestreams.md) and compares its broadcaster ID with the channel lookup. It prints counts only, never opens chat and needs no webhook.

```sh
python3 -B scripts/pilot.py --check-feed --client-credentials
```

Enter the client ID and secret at the hidden terminal prompts. Omit `--client-credentials` if you already have a suitable access token. Keep credentials out of command arguments, Studio, logs and source control. Only run this controller on the app owner's trusted machine.

## Try a local build

Use a recent stable Rust toolchain. Linux builds need pkg-config and OpenSSL development headers. With the RemakeLive Studio CLI built in a sibling checkout, run these commands from this repository.

```sh
cargo build --locked
mkdir -p target/local
cp provider.json target/debug/tiktools-provider-kick target/local/
export TIKTOOLS_HOME="$(mktemp -d)"
cli=../remakelive-studio/target/debug/tiktools
"$cli" --standalone provider link "$PWD/target/local"
"$cli" --standalone provider info org.remakelive.kick
```

### Connect to a trusted guest relay

The default remains local only. To enable guest events, configure an operator-approved channel on a [RemakeBackend](https://github.com/RemakeLive/RemakeBackend) deployment with the Kick relay enabled. Under the selected Studio profile create `data/providers/runtime/org.remakelive.kick/relay.json` (the provider sees this directory as `TIKTOOLS_PROVIDER_DATA`). Replace the example origin with your trusted backend.

```json
{"origin":"https://relay.example","localFallback":true}
```

Only use a relay you trust to verify signed webhooks. Its messages can drive points and automations in your profile. The origin must be a canonical HTTPS origin without a path, credentials, query or fragment. Studio sends the normalized channel slug to `POST /v1/live/kick` without account tokens or cookies. Chat keeps the original message ID and numeric identities across both transports.

Relay sessions accept chat, follows, KICKs gifts, subscriptions and approved channel rewards when the operator has approved the corresponding subscriptions. Accepted rewards arrive as room notices with the reward title. The channel point cost and optional input are available in `extensions.channelPointCost` and `extensions.rewardInput`. Pending and rejected updates cannot trigger desktop actions. A gift note is available in `extensions.giftMessage`. The provider reports one gift per delivery, using its name as the catalog key and its exact KICKs value as the amount. A missing or malformed amount drops the event. A local receiver delivers only chat. Studio negotiates session capabilities at startup, so reconnect manually after starting locally to receive follows and gifts through the restored relay.

- Set `localFallback` to `false` to require the relay. Remove the file to use the local pilot alone. Restart the subscription after editing.
- For backup, prepare the local controller described below with a separate Kick application, public HTTPS forwarding and an active subscription for the same channel. Keep the controller running. Changing the shared relay's webhook to point at one desktop disrupts every other client.
- A network failure, an eight-second startup timeout or HTTP 502, 503 or 504 can activate the local reader. An explicit close, redirect, malformed handshake, refusal or rate limit stops the connection. The reader reconnects after 45 seconds without a complete frame or on unexpected EOF and tries the relay first. A different broadcaster ID ends the session.
- Exactly one reader delivers events. The provider suppresses duplicate message IDs within the last 512 messages of a subscription, including reconnects. Messages sent during a switch may be lost. Live data requires Internet access in both modes. For a disconnected demonstration, use the fictional host fixture.

### Receive chat on an authorized channel

1. Use a dedicated Kick test app and get permission from the broadcaster. Configure the app's HTTPS webhook to forward only POST requests for `/kick` to `http://127.0.0.1:17847/kick` on this machine. Keep the body and Kick headers intact. Disable request body logging. Only one pilot can listen on this port.
2. With the same isolated profile, start the controller below. It looks up the exact channel and requires a confirmed [chat.message.sent v1 webhook](https://github.com/KickEngineering/KickDevDocs/blob/main/events/subscribe-to-events.md). Replace `your-channel` with the bare channel slug.

```sh
python3 -B scripts/pilot.py --client-credentials --home "$TIKTOOLS_HOME" --consenting-channel your-channel
```

3. If the test app has no subscription, explicitly add `--subscribe` to create one for the test. Leave the controller running. Start Studio with the same `TIKTOOLS_HOME`, choose **Connections → Kick**, enter the channel and connect. Check the live feed using a non-sensitive test message. Studio can persist messages, identities, points and automation history in this profile.
4. Disconnect and press Ctrl+C in the controller. The controller removes only subscriptions it created. If interrupted, check the Kick dashboard for leftover subscriptions before starting again. Close Studio, unlink with `"$cli" --standalone provider unlink org.remakelive.kick` and discard the test profile when done. Local links trust subsequent changes in that directory.

The controller checks authorization every 30 seconds and writes a non-secret acknowledgement valid for 75 seconds to the provider's runtime directory. The SDK's guest setting means that **Studio supplies no credentials**. The controller still requires OAuth. The broadcaster ID is the stable room identifier for this transport. The receiver [verifies Kick signatures](https://github.com/KickEngineering/KickDevDocs/blob/main/events/webhook-security.md) over the original bytes, checks delivery time within five minutes and validates subscription, channel and broadcaster. Synchronize the host clock. The receiver bounds requests to 64 KiB and 16 concurrent connections. A 128-entry queue reports overflow through Gap. Delivery and chat deduplication each remember 512 IDs.

The old guest socket experiment is isolated under `examples/reconnect`. Never package it. Live use requires prior written approval from Kick for undocumented interfaces and the channel owner's consent. The production executable has no guest socket fallback or web directory scanner.

Native Kick markers such as `[emote:37236:ThisIsFine]` remain in the original comment for text-only clients. The optional `chatEmotes` extension describes up to 64 occurrences with UTF-16 offsets, the exact marker and a Kick image URL. Malformed markers stay plain text. The subprocess test also checks queued messages at disconnect, duplicate suppression across reconnect and host EOF on the idle replacement connection.

## Stage and check a platform package

On the native target, use Python 3.11+, a native Rust toolchain and OpenSSL 3.
Start with a new output directory. The stage command builds the locked release
and binds the executable digest and OS/architecture to the manifest.

```sh
python3 scripts/package.py target/candidate --stage
python3 scripts/package.py target/candidate --smoke
```

The smoke test signs a temporary copy with a disposable key, checks the
signature and rejects a modified executable. It leaves the candidate unsigned.
For distribution, have the publisher sign the exact staged `provider.json`
bytes with Ed25519, place the raw signature beside it as `provider.sig`, then
run `python3 scripts/package.py target/candidate --verify publisher-public.pem`
using an independently trusted publisher public key. The host still requires
its own configured trust and explicit first rollback selection. Never publish
the test copy or add it to the default bundle.

### Offline host acceptance

Run `python3 -B scripts/host-smoke.py /absolute/path/to/tiktools` with a native
provider-enabled CLI, Cargo and OpenSSL 3. The script installs the **protocol test
executable** with an ephemeral publisher in a temporary profile. It checks
corruption rejection, upgrade and rollback, disabled startup, IPC reconnect,
three distinct live.chat feed entries and credits despite a replay, UTF-16
emote placement, idle disconnect, retained points and installation after
a host restart, and removal. It also checks that the rule editor can replay a
captured Kick message through `live.chat`, that retired `tiktok.chat` is rejected and `live.gift` uses sample
data, and that restarting clears the preview and its timestamp. The
fixture uses the real SDK and adapter handler with synthetic transport. Never
distribute that executable or reuse the test identity for a release.

On host EOF the adapter cancels a pending connection. For a started session
it stops the chat reader, drains queued events and reports any remaining
losses before sending one `SessionEnd`. If the reader exits unexpectedly,
the final loss report still precedes a `SessionEnd` with a transport error.
The offline subprocess checks both paths with the SDK's cooperative handler.

Add `--link` to run the same chat and restart checks using a local development
link. This mode uses the repository manifest next to the synthetic executable,
skips signing and rollback, then unlinks it and verifies the next host start.
Both modes observe the session and gap streams. They require one connection ID
through reconnect, a gap reporting the two simulated losses, and a clean end.
The final JSON line reports the host and source, the time from the connect
command to the host’s first session timestamp, the loss count, idle disconnect
time and host shutdown time in milliseconds. These are local test timings.

On Linux or Windows, test the same lifecycle through a packaged desktop with Twitch
present and TikTok absent. Use an extracted, trusted x86-64 portable package
and a matching CLI. The check copies only the required files to its temporary
profile and waits for the actual WebView on both launches. It verifies the
running host's provider inventory before and after removal. No live account
or active desktop session is needed.

```sh
dbus-run-session -- xvfb-run -a python3 -B scripts/host-smoke.py /path/to/tiktools --desktop /path/to/RemakeLive-Studio
```

On a disposable Windows x64 runner with WebView2 installed, use PowerShell.

```powershell
python -B scripts/host-smoke.py C:\tools\tiktools.exe --desktop C:\portable\RemakeLive-Studio
```

The Windows desktop check verifies the portable archive against a pinned
SHA-256 and runs both installation modes. The signing key created in the
temporary profile is only for the fixture. The check uses the real desktop
and named pipe with simulated chat. It does not validate live OAuth access or
authorize distribution.

For the interactive Linux check, install PyGObject with the AT-SPI 2.0
typelib, the AT-SPI registry daemon, dbus-run-session, xvfb-run, xauth and
xdotool. Run the script with the Python interpreter that has PyGObject.

```sh
python3 -B scripts/desktop_ui.py /path/to/tiktools /path/to/RemakeLive-Studio
```

The script starts private Xvfb and D-Bus sessions. It runs once with no
bundled providers and again with only Twitch bundled. Each run links the
offline Kick fixture, enters the demo channel through Connections, checks the
three rendered messages after reconnect, disconnects and exercises the enable
switch. The host checks points, automation replay, restart and unlink over IPC.
Each JSON result measures time from Connect to the first session, disconnect
and shutdown in milliseconds. The fixture deliberately reports two lost
events. These numbers describe a local simulation with no live channel.
