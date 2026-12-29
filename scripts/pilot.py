"""Maintain a short-lived Kick chat lease or check public feed metadata."""
import argparse
from getpass import getpass, GetPassWarning
from http.client import HTTPSConnection, HTTPException
import json
from pathlib import Path
import re
import secrets
import signal
import sys
from tempfile import NamedTemporaryFile
from threading import Event
import time
from urllib.parse import urlencode
import warnings

CHANNELS = "/public/v1/channels"
SUBSCRIPTIONS = "/public/v1/events/subscriptions"
TOKEN = "/oauth/token"
INTROSPECT = "/oauth/token/introspect"
EVENT = "chat.message.sent"
RUNTIME = Path("data/providers/runtime/org.remakelive.kick")
MAX_RESPONSE = 1024 * 1024
REFRESH_SECONDS = 30
LEASE_SECONDS = 75


class PilotError(Exception):
    """Only local messages are safe to show to the operator."""


def request(token, method, path, body=None):
    # http.client never follows redirects. OAuth uses a separate TLS origin.
    host = "id.kick.com" if path in (INTROSPECT, TOKEN) else "api.kick.com"
    conn = HTTPSConnection(host, timeout=8)
    headers = {"Accept": "application/json"}
    if path == TOKEN:
        headers["Content-Type"] = "application/x-www-form-urlencoded"
        body = urlencode(body).encode()
    else:
        headers["Authorization"] = "Bearer " + token
    if path != TOKEN and body is not None:
        headers["Content-Type"] = "application/json"
        body = json.dumps(body).encode()
    try:
        conn.request(method, path, body, headers)
        response = conn.getresponse()
        if method == "DELETE" and response.status == 204:
            return
        if response.status != 200 or method == "DELETE":
            raise PilotError("Kick did not accept the request.")
        payload = response.read(MAX_RESPONSE + 1)
        if len(payload) > MAX_RESPONSE:
            raise PilotError("Kick response exceeded the size limit.")
        obj = json.loads(payload.decode("utf-8"))
        if path == TOKEN and isinstance(obj, dict):
            return obj.get("access_token")
        if path == TOKEN or not isinstance(obj, dict) or "data" not in obj:
            raise PilotError("Missing Kick response data.")
        return obj["data"]
    except (ValueError, OSError, HTTPException, RecursionError):
        raise PilotError("Kick request failed or returned invalid JSON.") from None
    finally:
        conn.close()


def records(data):
    if not isinstance(data, list) or not all(isinstance(row, dict) for row in data):
        raise PilotError("Expected a list of Kick records.")
    return data


def slug(value):
    if not isinstance(value, str) or not re.fullmatch(r"[a-zA-Z0-9_-]{1,25}", value):
        raise PilotError("Expected a bare channel slug.")
    return value.lower()


def resolve(api, channel):
    rows = records(api("GET", CHANNELS + "?" + urlencode({"slug": channel})))
    if len(rows) != 1 or rows[0].get("slug") != channel:
        raise PilotError("Kick did not confirm the requested channel.")
    user = rows[0].get("broadcaster_user_id")
    if type(user) is not int or not 0 < user < 2**63:
        raise PilotError("Invalid broadcaster ID.")
    return user


def check_feed(api):
    streams = records(api("GET", "/public/v2/livestreams?limit=25"))
    if not 1 <= len(streams) <= 25:
        raise PilotError("No valid active livestream page.")
    sample = secrets.choice(streams)
    channel = sample.get("channel")
    user = sample.get("broadcaster_user")
    if not isinstance(channel, dict) or not isinstance(user, dict) or type(user.get("id")) is not int:
        raise PilotError("Invalid livestream identity.")
    if resolve(api, slug(channel.get("slug"))) != user["id"]:
        raise PilotError("Random broadcaster identity mismatch.")
    print(f"Active streams sampled: 1/{len(streams)}. Channel matches: 1.")


def chat_v1(row, key):
    return row.get(key) == EVENT and type(row.get("version")) is int and row["version"] == 1


def checked_id(value):
    if not isinstance(value, str) or not re.fullmatch(r"[0-9A-Za-z_-]{1,128}", value):
        raise PilotError("Invalid subscription ID.")
    return value


def subscriptions(api, user):
    data = api("GET", SUBSCRIPTIONS + "?" + urlencode({"broadcaster_user_id": user}))
    matches = set()
    for row in records(data):
        if not chat_v1(row, "event") or row.get("method") != "webhook":
            continue
        if type(row.get("broadcaster_user_id")) is not int or row["broadcaster_user_id"] != user:
            raise PilotError("Subscription belongs to another broadcaster.")
        matches.add(checked_id(row.get("id")))
    return matches


def create(api, user):
    # Kick ignores broadcaster_user_id for user access tokens.
    auth = api("POST", INTROSPECT)
    if not isinstance(auth, dict) or auth.get("active") is not True or auth.get("token_type") != "app":
        raise PilotError("Creating a subscription requires an active Kick app access token.")
    rows = records(api("POST", SUBSCRIPTIONS, {
        "broadcaster_user_id": user,
        "method": "webhook",
        "events": [{"name": EVENT, "version": 1}],
    }))
    if len(rows) != 1 or not chat_v1(rows[0], "name") or rows[0].get("error") not in (None, ""):
        raise PilotError("Kick did not confirm creation. Check the app's subscriptions.")
    return checked_id(rows[0].get("subscription_id"))


def current(path):
    if path.is_symlink():
        raise PilotError("Refusing a linked lease.")
    if path.exists():
        with path.open("rb") as f:
            return f.read(1024)
    return None


def publish(path, lease, previous):
    if current(path) != previous:
        raise PilotError("Another lease exists or the lease has changed.")
    payload = json.dumps(lease).encode()
    f = NamedTemporaryFile(dir=path.parent, delete=False)
    try:
        with f:
            f.write(payload)
        Path(f.name).replace(path)
    finally:
        Path(f.name).unlink(missing_ok=True)
    return payload


def run(api, home, channel, subscribe, stop):
    channel = slug(channel)
    if not home.is_absolute() or home.resolve() in (Path.home(), Path(home.anchor)):
        raise PilotError("Provide an absolute, isolated Studio profile directory.")
    runtime = home.resolve() / RUNTIME
    if runtime.resolve() != runtime:
        raise PilotError("The provider runtime cannot be redirected.")
    runtime.mkdir(parents=True, exist_ok=True)
    path = runtime / "pilot.json"
    lock = runtime / ".pilot-lock"
    lock.mkdir()
    created = previous = None
    try:
        if path.is_symlink() or path.exists():
            raise PilotError("This profile already has a pilot lease.")
        user = resolve(api, channel)
        active = subscriptions(api, user)
        if active:
            subscription = min(active)
        elif subscribe and not stop.is_set():
            created = subscription = create(api, user)
            active = subscriptions(api, user)
        else:
            raise PilotError("No confirmed chat webhook. Creation requires --subscribe.")
        while not stop.is_set():
            if subscription not in active:
                raise PilotError("Kick did not confirm the exact chat subscription.")
            previous = publish(path, {
                "channel": channel, "broadcaster": user, "subscription": subscription,
                "expires": int(time.time()) + LEASE_SECONDS,
            }, previous)
            print("Chat lease confirmed. Press Ctrl+C to stop.", flush=True)
            if stop.wait(REFRESH_SECONDS):
                break
            active = subscriptions(api, user)
    finally:
        try:
            if previous and current(path) == previous:
                path.unlink()
        finally:
            try:
                if created:
                    api("DELETE", SUBSCRIPTIONS + "?" + urlencode({"id": created}))
            except PilotError:
                raise PilotError("Cleanup failed. Check the app's subscriptions.") from None
            finally:
                lock.rmdir()


def main():
    parser = argparse.ArgumentParser(description=__doc__, allow_abbrev=False)
    mode = parser.add_mutually_exclusive_group(required=True)
    mode.add_argument("--consenting-channel")
    mode.add_argument("--check-feed", action="store_true", help="Verify one random public stream")
    parser.add_argument("--client-credentials", action="store_true",
                        help="Prompt for app ID and secret instead of an access token")
    parser.add_argument("--home", type=Path, help="Isolated absolute TIKTOOLS_HOME")
    parser.add_argument("--subscribe", action="store_true", help="Create a temporary webhook if absent")
    args = parser.parse_args()
    if args.check_feed and (args.home or args.subscribe):
        parser.error("--check-feed cannot use --home or --subscribe")
    if not args.check_feed and not args.home:
        parser.error("--consenting-channel requires --home")
    with warnings.catch_warnings():
        warnings.simplefilter("error", GetPassWarning)
        if args.client_credentials:
            token = request(None, "POST", TOKEN, {
                "grant_type": "client_credentials",
                "client_id": getpass("Kick app ID: "),
                "client_secret": getpass("Kick app secret: "),
            })
        else:
            token = getpass("Kick access token: ")
    if not isinstance(token, str) or not token or not token.isascii() or not token.isprintable() or " " in token:
        raise PilotError("Invalid token format.")

    def api(*params):
        return request(token, *params)

    if args.check_feed:
        return check_feed(api)

    # Let a pending POST return its ID before stopping, so cleanup is possible.
    stop = Event()
    for sig in (signal.SIGINT, signal.SIGTERM):
        signal.signal(sig, lambda *_: stop.set())
    run(api, args.home, args.consenting_channel, args.subscribe, stop)


if __name__ == "__main__":
    try:
        main()
    except PilotError as error:
        sys.exit(str(error))
    except (OSError, GetPassWarning, EOFError, KeyboardInterrupt):
        sys.exit("Pilot stopped. Check the terminal and isolated profile.")
