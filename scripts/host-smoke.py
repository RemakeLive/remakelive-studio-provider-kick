"""Exercise a disposable, linked or test-signed offline adapter through a real RemakeLive Studio host."""
import argparse
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile
import time
import uuid

from package import BINARY, ROOT, manifest

KICK = "org.remakelive.kick"
TWITCH = "org.remakelive.twitch"
KICK_PLATFORM = f"provider:{KICK}"


def fixture():
    info = subprocess.check_output(["rustc", "-vV"], cwd=ROOT, text=True)
    host = next(line.removeprefix("host: ") for line in info.splitlines() if line.startswith("host: "))
    result = subprocess.check_output(["cargo", "test", "--locked", "--no-run", "--test",
                                      "protocol", "--target", host, "--message-format=json"], cwd=ROOT)
    paths = [row["executable"] for row in map(json.loads, result.splitlines())
             if row.get("executable") and row["target"]["name"] == "protocol"]
    path, = paths
    return path


def stage_desktop(portable, home, env, twitch=True):
    """Create a disposable release layout without modifying the original package."""
    windows = sys.platform == "win32"
    if not windows and (sys.platform != "linux" or not os.environ.get("DISPLAY")):
        raise RuntimeError("Desktop smoke requires Windows or Linux with an isolated X11 display")
    app = home / "app"
    app.mkdir()
    suffix = ".exe" if windows else ""
    for name in ("tiktools-desktop" + suffix, "tiktools-toolchain" + suffix):
        shutil.copy2(portable / name, app / name)
    shutil.copytree(portable / "web", app / "web")
    (app / "providers").mkdir()
    if twitch:
        shutil.copytree(portable / "providers" / TWITCH, app / "providers" / TWITCH)
    (app / "plugins").mkdir()
    env["TIKTOOLS_BUNDLED_PROVIDERS_DIR"] = str(app / "providers")
    if windows:
        temp = home / "temp"
        temp.mkdir(exist_ok=True)
        env.update(TMP=str(temp), TEMP=str(temp), WEBVIEW2_USER_DATA_FOLDER=str(home / "webview"))
        return [app / "tiktools-desktop.exe"]

    (home / "runtime").mkdir(mode=0o700)
    for key in ("DISPLAY", "XAUTHORITY", "DBUS_SESSION_BUS_ADDRESS", "LANG"):
        if key in os.environ:
            env[key] = os.environ[key]
    env.update(GIO_USE_VFS="local", GDK_BACKEND="x11", XDG_RUNTIME_DIR=str(home / "runtime"),
               LIBGL_ALWAYS_SOFTWARE="1", WEBKIT_DISABLE_DMABUF_RENDERER="1")
    return [app / "tiktools-desktop"]


def remove_webview_profile(home):
    # WebView2 can hold and delete cache files after the desktop exits.
    # Python 3.12 also raises if a child vanishes during rmtree.
    profile = home / "webview"
    deadline = time.monotonic() + 10
    while profile.exists():
        try:
            shutil.rmtree(profile)
            return
        except OSError as error:
            if getattr(error, "winerror", None) not in (2, 3, 5, 32, 145) or time.monotonic() >= deadline:
                raise
            time.sleep(0.1)


def check_session(output, started, stream):
    frames = [json.loads(line) for line in output.splitlines()]
    topic = "live.platform.session"
    if [frame["topic"] for frame in frames] != [topic, "live.platform.gap", topic, topic, topic]:
        raise RuntimeError("Expected one gap between the initial connection and reconnect")
    sessions = [frame["data"]["session"] for frame in frames if frame["topic"] == topic]
    first, retry, resumed, ended = sessions
    connection = first["connectionId"]
    if not stream or not connection or any(s["connectionId"] != connection or s["sessionId"] != first["sessionId"]
                             or s["stream"] != stream or s["platform"] != KICK_PLATFORM for s in sessions):
        raise RuntimeError("Provider changed identity during reconnect")
    if (first["state"], first["channel"]["roomId"], first["reconnectAttempt"]) != ("connected", "42", 0):
        raise RuntimeError("Expected the first Kick session")
    if (retry["state"], retry["reconnectAttempt"], retry["retryAfterMs"]) != ("reconnecting", 1, 1000):
        raise RuntimeError("Expected one reconnect with a one-second delay")
    if (resumed["state"], resumed["reconnectAttempt"]) != ("connected", 1):
        raise RuntimeError("Expected a successful reconnect")
    if not ended["ended"] or ended["state"] != "disconnected" or ended["error"] is not None:
        raise RuntimeError("Expected a clean idle disconnect")
    gap = frames[1]["data"]
    if gap["connectionId"] != connection or gap["lost"] != 2:
        raise RuntimeError("Expected two synthetic losses on the same connection")
    elapsed = first["startedAt"] - started
    if not 0 <= elapsed <= 10_000:
        raise RuntimeError("First session outside the host startup budget")
    return {"firstSessionMs": elapsed, "lost": gap["lost"]}


def run(cli, home, desktop, linked, ui=None, twitch=True, adapter=None):
    env = {k: os.environ[k] for k in ("PATH", "SystemRoot", "WINDIR") if k in os.environ}
    env.update(HOME=str(home), USERPROFILE=str(home), TIKTOOLS_HOME=str(home),
               TIKTOOLS_DATA_DIR=str(home / "data"), TIKTOOLS_CLOUD_ORIGIN="",
               TIKTOOLS_IPC_NAME=f"kick-{uuid.uuid4().hex}",
               TIKTOOLS_BUNDLED_PROVIDERS_DIR=str(home / "bundled"),
               TIKTOOLS_BUILTIN_PLUGINS_DIR=str(home / "builtin"),
               TIKTOOLS_DEV_PLUGINS_DIR=str(home / "development"),
               APPDATA=str(home / "config"), LOCALAPPDATA=str(home / "local"))
    if ui:
        env["GTK_MODULES"] = "atk-bridge"
    command = stage_desktop(desktop, home, env, twitch) if desktop else [cli, "host", "--ipc"]
    package = home / "fixture"
    package.mkdir()
    binary = package / BINARY
    adapter = adapter or fixture()
    shutil.copy2(adapter, binary)

    def call(*args, reject=False):
        result = subprocess.run([cli, "--json", *args], env=env, capture_output=True, timeout=10)
        if reject:
            if not result.returncode:
                raise RuntimeError("Unexpected acceptance")
            return
        if result.returncode:
            raise RuntimeError(result.stderr or result.stdout)
        return json.loads(result.stdout)

    def manage(*args, **kwargs):
        return call("--standalone", "provider", *args, **kwargs)

    if linked:
        shutil.copy2(ROOT / "provider.json", package)
        manage("link", package.resolve())
    else:
        key = home / "test.pem"
        subprocess.run(["openssl", "genpkey", "-algorithm", "ED25519", "-out", key], check=True)
        der = subprocess.check_output(["openssl", "pkey", "-in", key, "-pubout", "-outform", "DER"])
        trust = home / "data/providers/trusted-keys"
        trust.mkdir(parents=True)
        (trust / "pilot.pub").write_bytes(der[-32:])

        def sign(version):
            data = package / "provider.json"
            data.write_bytes(json.dumps(dict(json.loads(manifest(binary)), version=version)).encode())
            subprocess.run(["openssl", "pkeyutl", "-sign", "-inkey", key, "-rawin",
                            "-in", data, "-out", package / "provider.sig"], check=True)

        sign("0.1.0")
        install = ("install", package, "pilot", "--first-rollback", "none")
        with binary.open("ab") as stream:
            stream.write(b"corruption")
        manage(*install, reject=True)
        shutil.copy2(adapter, binary)
        manage(*install)
        sign("0.1.1")
        manage("update", package, "pilot")
        if manage("rollback", KICK)["manifest"]["version"] != "0.1.0":
            raise RuntimeError("Rollback failed")

    def start():
        # A stale first-launch marker must not count as a successful restart.
        if desktop:
            (home / "logs/tiktools.log").unlink(missing_ok=True)
        return subprocess.Popen(command, env=env, cwd=home, stdout=subprocess.DEVNULL)

    def check_inventory(installed):
        entries = call("api", "call", "live.provider.list", "{}")
        expected = {TWITCH: "bundled"} if desktop and twitch else {}
        if installed:
            expected[KICK] = "local" if linked else "installed"
        if {entry["id"]: entry["source"] for entry in entries} != expected:
            raise RuntimeError("Unexpected provider inventory in the running host")
        if any(not entry["enabled"] for entry in entries):
            raise RuntimeError("Expected active providers")

    def check_points():
        viewer, = call("points", "leaderboard")["viewers"]
        if (viewer["uniqueId"], viewer["totalChats"], viewer["points"]) != (
                "provider:org.remakelive.kick:3:123", 3, 3):
            raise RuntimeError("Expected three distinct chats and one suppressed replay")

    def check_chat_preview():
        # Exercise the same context lookup and dry run used by the rule editor.
        context = call("automation", "context", "--event-type", "live.chat")
        event = context.get("event")
        if not event:
            return False
        if (event["type"], event["platform"], event["creator"]["roomId"]) != ("live.chat", KICK_PLATFORM, "42"):
            raise RuntimeError("Unexpected LIVE context identity")
        if not context.get("capturedAt") or event["sourceEventId"] not in {"m1", "m2", "m3"}:
            raise RuntimeError("Missing capture time or unexpected chat identity")
        # RC3 rejects retired native triggers even when a live chat is available.
        legacy = call("automation", "context", "--event-type", "tiktok.chat")
        if legacy.get("event") is not None or legacy.get("capturedAt") is not None:
            raise RuntimeError("Kick chat appeared in a native-only context")
        action = json.dumps({"id": "probe", "name": "Chat", "typeId": "core.log",
                             "config": {"message": "{{event.platform}} {{event.data.comment}}"}})

        def preview(topic):
            result = call("automation", "test", "--kind", "action", "--record", action, "--trigger", topic)
            if result["status"] != "ok":
                raise RuntimeError(f"Preview failed for {topic}")
            return result

        chat = preview("live.chat")
        if chat["eventSource"] != "live":
            raise RuntimeError("Expected a live Kick preview")
        if chat["summary"] != f"{KICK_PLATFORM} {event['data']['comment']}":
            # Enrichment can deliver another fixture chat between the two RPCs.
            latest = call("automation", "context", "--event-type", "live.chat").get("event")
            if latest and latest["sourceEventId"] != event["sourceEventId"]:
                return False
            raise RuntimeError("Action preview did not replay the captured chat")
        retired = call("automation", "test", "--kind", "action", "--record", action,
                       "--trigger", "tiktok.chat")
        if (retired.get("status") != "error" or retired.get("error") != "invalid_params"
                or retired.get("eventSource") is not None):
            raise RuntimeError("Retired chat trigger must be rejected")
        if preview("live.gift")["eventSource"] != "sample":
            raise RuntimeError("Gift preview borrowed a chat event")
        return True

    host = start()
    try:
        def wait(predicate):
            deadline = time.monotonic() + 15
            while time.monotonic() < deadline and host.poll() is None:
                if predicate():
                    return
                time.sleep(0.2)
            raise RuntimeError("Host did not reach the expected state")

        def ready():
            try:
                return call("provider", "sessions") == []
            except RuntimeError:
                return False

        def wait_ready(installed=True):
            wait(ready)
            if desktop:
                log = home / "logs/tiktools.log"
                wait(lambda: log.exists() and "WebView frontend-ready" in log.read_text(encoding="utf-8", errors="replace"))
            check_inventory(installed)

        wait_ready()
        connect = ("provider", "connect", KICK, "s1", "demo")
        if ui:
            connect_button = ui.prepare_channel(twitch)
        else:
            call("provider", "disable", KICK)
            call(*connect, reject=True)
            call("provider", "enable", KICK)
        # Watch the host boundary so queue loss and the original session are
        # observable even when reconnect starts before the first status poll.
        errors = home / "watch.log"
        with errors.open("wb") as log:
            observer = subprocess.Popen([cli, "api", "events", "--topics", "live.platform.session,live.platform.gap",
                                         "--timeout", "20", "--max-events", "5"], env=env,
                                        stdout=subprocess.PIPE, stderr=log)
        try:
            wait(lambda: observer.poll() is not None or b"listening for events" in errors.read_bytes())
            if observer.poll() is not None:
                raise RuntimeError("Session observer exited before connect")
            # The local host stamps startedAt from the same wall clock.
            started = time.time_ns() // 1_000_000
            if ui:
                ui.click(connect_button)
            else:
                call(*connect)
            wait(lambda: any(s["state"] == "connected" and s["channel"]["roomId"] == "42"
                             and s["reconnectAttempt"] == 1 for s in call("provider", "sessions")))
            wait(lambda: any(v["totalChats"] >= 3 for v in call("points", "leaderboard")["viewers"]))
            stream = "s1"
            if ui:
                session, = call("provider", "sessions")
                stream = session["stream"]
                disconnect_button = ui.check_feed()
            disconnecting = time.monotonic()
            if ui:
                ui.click(disconnect_button)
            else:
                call("provider", "disconnect", KICK, stream)
            wait(lambda: all(s["ended"] for s in call("provider", "sessions")))
            disconnect_ms = round((time.monotonic() - disconnecting) * 1000)
            output, _ = observer.communicate(timeout=5)
        finally:
            if observer.poll() is None:
                observer.kill()
                observer.wait()
        if observer.returncode:
            raise RuntimeError("Session observer failed")
        metrics = check_session(output, started, stream)
        metrics["disconnectMs"] = disconnect_ms
        check_points()
        wait(check_chat_preview)
        feed = call("api", "call", "ui.feed.backfill", '{"version":1,"after":0}')
        chats = [item["event"] for item in feed["events"] if item["event"]["kind"] == "chat"]
        if feed["gap"] or feed["truncated"] or [chat["msgId"] for chat in chats] != ["m1", "m2", "m3"]:
            raise RuntimeError("Expected three distinct chat entries after reconnect")
        if any(chat["platform"] != KICK_PLATFORM or chat["sourceType"] != "live.chat" for chat in chats):
            raise RuntimeError("Unexpected feed origin or topic")
        emote, = chats[-1]["emotes"]
        if emote["source"] != "provider" or emote["index"] != 2:
            raise RuntimeError("Expected a provider emote after a UTF-16 surrogate pair")

        if ui:
            ui.toggle(False, call, KICK)
            call(*connect, reject=True)
            ui.toggle(True, call, KICK)
        stopping = time.monotonic()
        call("system", "shutdown")
        if host.wait(timeout=10) != 0:
            raise RuntimeError("Host failed to shut down")
        metrics["shutdownMs"] = round((time.monotonic() - stopping) * 1000)
        host = start()
        wait_ready()
        check_points()
        context = call("automation", "context", "--event-type", "live.chat")
        if context.get("event") is not None or context.get("capturedAt") is not None:
            raise RuntimeError("Restart replayed a stale chat context")
        if linked:
            call("system", "shutdown")
            if host.wait(timeout=10) != 0:
                raise RuntimeError("Host failed to shut down before unlink")
            manage("unlink", KICK)
            host = start()
            wait_ready(installed=False)
        else:
            call("provider", "remove", KICK)
            check_inventory(False)
        return metrics
    finally:
        host.terminate()
        try:
            host.wait(timeout=5)
        except subprocess.TimeoutExpired:
            host.kill()
            host.wait()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("cli", type=Path)
    parser.add_argument("--link", action="store_true", help="Exercise a local link without a publisher key")
    parser.add_argument("--desktop", type=Path, help="Trusted extracted Linux or Windows RemakeLive Studio portable directory")
    args = parser.parse_args()
    with tempfile.TemporaryDirectory() as folder:
        home = Path(folder)
        try:
            result = run(args.cli.resolve(strict=True), home, args.desktop, args.link)
        finally:
            if sys.platform == "win32" and args.desktop:
                remove_webview_profile(home)
    print(json.dumps(dict(result, source="local" if args.link else "installed",
                          host="desktop" if args.desktop else "headless")))
