"""Exercise the linked offline provider through the Linux desktop accessibility tree."""
import argparse
import json
import os
from pathlib import Path
import runpy
import shutil
import subprocess
import sys
import tempfile
import time

import gi

gi.require_version("Atspi", "2.0")
from gi.repository import Atspi, GLib

smoke = runpy.run_path(str(Path(__file__).with_name("host-smoke.py")))


def walk(node):
    yield node
    for i in range(node.get_child_count()):
        child = node.get_child_at_index(i)
        if child:
            yield from walk(child)


def until(description, lookup):
    deadline = time.monotonic() + 10
    while time.monotonic() < deadline:
        try:
            ctx = GLib.MainContext.default()
            while ctx.pending():
                ctx.iteration(False)
            result = lookup()
            if result:
                return result
        except GLib.Error:
            # WebKit discards accessible nodes while navigating between pages.
            pass
        time.sleep(0.1)
    raise RuntimeError(f"Timed out waiting for {description}")


def find(role, name, *alternatives):
    targets = {(role, name), *alternatives}
    return until(f"{role} {name}", lambda: next((
        n for n in walk(Atspi.get_desktop(0))
        if (n.get_role_name(), n.get_name()) in targets
    ), None))


def click(node):
    if not Atspi.Action.do_action(node, 0):
        raise RuntimeError(f"Could not activate {node.get_name()}")


def prepare_channel(twitch):
    click(find("link", "Connections"))
    if twitch:
        find("toggle button", "Twitch")
        click(find("toggle button", "Kick"))
    else:
        # The compact header replaces the separate offline button in newer builds.
        find("heading", "Kick", ("button", "Kick · Offline"))
    entry = find("entry", "Channel")
    if not Atspi.Component.grab_focus(entry):
        raise RuntimeError("Could not set Kick channel")
    until("channel focus", lambda: entry.get_state_set().contains(Atspi.StateType.FOCUSED))
    subprocess.run(["xdotool", "key", "ctrl+a", "type", "demo"], check=True, timeout=5)
    button = find("button", "Connect")
    until("Connect enabled", lambda: button.get_state_set().contains(Atspi.StateType.ENABLED))
    return button


def toggle(enabled, call, provider):
    if not enabled:
        click(find("combo box", "Add platform"))
    click(find("toggle button", "Enable Kick"))
    until(f"Kick enabled={enabled}", lambda: any(
        entry["id"] == provider and entry["enabled"] is enabled
        for entry in call("api", "call", "live.provider.list", "{}")
    ))


def check_feed():
    click(find("link", "Live feed"))

    def messages():
        log = find("log", "Live activity")
        return [n.get_name() for n in walk(log) if n.get_role_name() == "button" and n.get_name() != "Demo"]

    until("three chat rows in order", lambda: messages() == ["hola 🎵", "hola 🎵", "🎵[emote:37236:ThisIsFine]"])
    click(find("link", "Connections"))
    return find("button", "Disconnect")


def exercise():
    # Each invocation gets its own X server, accessibility registry and app profile.
    cli, desktop, adapter, inventory = sys.argv[1:]
    twitch = inventory == "twitch"
    daemon = shutil.which("at-spi2-registryd") or next(
        (path for path in ("/usr/libexec/at-spi2-registryd", "/usr/lib/at-spi2-registryd")
         if Path(path).is_file()), None)
    if not daemon:
        raise RuntimeError("Install the AT-SPI registry daemon")
    registry = subprocess.Popen([daemon], stdout=subprocess.DEVNULL)
    try:
        Atspi.init()
        with tempfile.TemporaryDirectory() as folder:
            result = smoke["run"](Path(cli), Path(folder), Path(desktop), linked=True,
                                  ui=sys.modules[__name__], twitch=twitch, adapter=adapter)
            print(json.dumps(dict(result, bundled=inventory)), flush=True)
    finally:
        registry.terminate()
        registry.wait(timeout=5)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("cli", type=Path)
    parser.add_argument("desktop", type=Path)
    args = parser.parse_args()
    adapter = smoke["fixture"]()
    # Never direct synthetic input or accessibility requests to the user's desktop.
    with tempfile.TemporaryDirectory() as home:
        env = dict(PATH=os.environ["PATH"], HOME=home, LANG="C.UTF-8", GIO_USE_VFS="local")
        for inventory in ("none", "twitch"):
            subprocess.run(["dbus-run-session", "--", "xvfb-run", "-a", sys.executable,
                            "-B", "-c", "import desktop_ui; desktop_ui.exercise()",
                            args.cli.resolve(strict=True), args.desktop.resolve(strict=True), adapter, inventory],
                           cwd=Path(__file__).parent, env=env, check=True)
