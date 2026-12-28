# Kick chat for RemakeLive Studio

Experimental read-only provider for the [RemakeLive Studio LIVE SDK](https://github.com/RemakeLive/remakelive-studio-provider-sdk). Each subscription starts a separate process. The provider resolves the channel over HTTP, negotiates a Centrifugo realtime connection with Kick's web API, and subscribes to the channel's chatroom. Guest discovery and chat have been exercised on Linux with a public channel. No signed release is available.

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

Launch RemakeLive Studio with the same TIKTOOLS_HOME. In Connections, choose Kick and enter the name of a channel you have permission to test. Check the feed, reconnect and disconnect while chat is idle. Unlink the local build after closing the host with `"$cli" --standalone provider unlink org.remakelive.kick`. Local links trust subsequent changes in that directory.

## Transport and testing

The adapter resolves the channel, negotiates the realtime connection, fetches a guest token and waits for subscription acknowledgement within an eight-second startup budget; failures name the stage that failed (resolve, negotiate, token, connect or subscribe). It refreshes the token before it expires, replies to server pings, keeps the original channel ID, reports the resolved room separately, and rejects events from other rooms. It remembers the most recent 512 message IDs across up to three reconnects. The incoming queue holds 128 entries and overflow is reported as a gap. Closing the host pipe ends the process.

Run `cargo test --locked` for offline checks of payload bounds, the executable handshake, invalid input and a subprocess chat replay with a simulated transport. The manual workflow adds Windows checks. No credentials or live Kick traffic are needed for tests. To pilot against live Kick traffic, link the local build as above, connect a channel in RemakeLive Studio, and confirm chat events arrive in the feed.

Follow the [pilot checklist](https://github.com/RemakeLive/remakelive-studio/issues/307) before distribution. Sending messages, moderation and authenticated access are outside this pilot.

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
captured Kick message through `live.chat`, that `tiktok.chat` falls back to sample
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
dbus-run-session -- xvfb-run -a python3 -B scripts/host-smoke.py /path/to/tiktools --desktop /path/to/TikTools
```

On a disposable Windows x64 runner with WebView2 installed, use PowerShell.

```powershell
python -B scripts/host-smoke.py C:\tools\tiktools.exe --desktop C:\portable\TikTools
```

The Windows desktop check verifies the portable archive against a pinned
SHA-256 and runs both installation modes. The signing key created in the
temporary profile is only for the fixture. The check uses the real desktop
and named pipe with simulated chat. It does not validate guest access or
authorize distribution.

For the interactive Linux check, install PyGObject with the AT-SPI 2.0
typelib, the AT-SPI registry daemon, dbus-run-session, xvfb-run, xauth and
xdotool. Run the script with the Python interpreter that has PyGObject.

```sh
python3 -B scripts/desktop_ui.py /path/to/tiktools /path/to/TikTools
```

The script starts private Xvfb and D-Bus sessions. It runs once with no
bundled providers and again with only Twitch bundled. Each run links the
offline Kick fixture, enters the demo channel through Connections, checks the
three rendered messages after reconnect, disconnects and exercises the enable
switch. The host checks points, automation replay, restart and unlink over IPC.
Each JSON result measures time from Connect to the first session, disconnect
and shutdown in milliseconds. The fixture deliberately reports two lost
events. These numbers describe a local simulation with no live channel.

### Guest directory

A protocol v1 Browse request with an empty session cookie reads the public
directory at [Kick Browse](https://kick.com/browse). The optional keyword filters that page by channel
or title. This is a snapshot of public listings, not an exhaustive search.
The page can change format or become unavailable. No browser cookie or API
key is needed. Manual chat entry remains available independently.

With a compatible running RemakeLive Studio host and this provider linked, use
`tiktools --json provider channels org.remakelive.kick`. Choose a
`uniqueId` and connect explicitly. Directory identifiers are hints only.
The live transport supplies the authoritative chat room.

### Consenting channel pilot

Run `python3 scripts/reconnect.py --consenting-channel LOGIN` with permission
from a channel owner. This manual example drops the first acknowledged reader,
requires a second subscription to the same room, and closes stdin. It records
no chat text. Never package the example. Offline tests use a loopback peer.

A protected version tag at the current main commit runs both platform suites and the pinned SDK release
workflow. The repository must have an Ed25519 signing identity configured as
`PROVIDER_ED25519_PKCS8` (base64 DER). Verify both target signatures with the
independently provisioned public key before installation. Kick remains opt-in.
