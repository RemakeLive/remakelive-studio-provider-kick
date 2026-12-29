"""Offline checks for the official Kick pilot controller."""
from contextlib import redirect_stderr, redirect_stdout
import io
import json
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import call, Mock, patch
from urllib.parse import parse_qs

import pilot

CHANNEL = {"slug": "demo", "broadcaster_user_id": 123}
CHAT = {"event": "chat.message.sent", "version": 1, "method": "webhook",
        "id": "id_1-A", "broadcaster_user_id": 123}
APP = {"token_type": "app", "active": True}
CREATED = {"name": "chat.message.sent", "version": 1, "subscription_id": CHAT["id"]}
STREAM = {"channel": {"slug": "demo"}, "broadcaster_user": {"id": 123}}
LIST = call("GET", "/public/v1/events/subscriptions?broadcaster_user_id=123")
DELETE = call("DELETE", "/public/v1/events/subscriptions?id=id_1-A")


class Controller(unittest.TestCase):
    def setUp(self):
        root = TemporaryDirectory()
        self.addCleanup(root.cleanup)
        self.home = Path(root.name)
        self.path = self.home / "data/providers/runtime/org.remakelive.kick/pilot.json"
        self.api = Mock()
        self.stop = Mock()
        self.stop.is_set.return_value = False
        self.stop.wait.return_value = True
        self.output = io.StringIO()
        capture = redirect_stdout(self.output)
        capture.__enter__()
        self.addCleanup(capture.__exit__, None, None, None)

    def start(self, *responses, subscribe=False):
        self.api.side_effect = responses
        pilot.run(self.api, self.home, "DeMo", subscribe, self.stop)

    def test_renews_exact_existing_id_without_ever_mutating_it(self):
        leases = []

        def wait(seconds):
            self.assertEqual(seconds, 30)
            leases.append(json.loads(self.path.read_text()))
            return len(leases) == 2

        self.stop.wait.side_effect = wait
        with patch("pilot.time.time", side_effect=[100, 130]):
            self.start([CHANNEL], [CHAT], [CHAT], subscribe=True)
        self.assertEqual(leases, [dict(channel="demo", broadcaster=123, subscription="id_1-A",
                                       expires=expiry) for expiry in (175, 205)])
        self.assertEqual(self.api.call_args_list, [
            call("GET", "/public/v1/channels?slug=demo"), LIST, LIST])
        self.assertFalse(self.path.exists())

    def test_existing_webhook_requires_all_fields(self):
        for field, invalid in [("id", ""), ("id", "x&y"), ("id", "x" * 129),
                               ("version", True), ("version", 2), ("method", "other"),
                               ("event", "chat.other"), ("broadcaster_user_id", 124)]:
            with self.subTest(field=field), self.assertRaises(pilot.PilotError):
                self.start([CHANNEL], [{**CHAT, field: invalid}])
        self.stop.wait.assert_not_called()

    def test_invalid_identity_rejected_before_subscription(self):
        for response in [[], [CHANNEL, CHANNEL], [dict(CHANNEL, slug="other")],
                         [dict(CHANNEL, broadcaster_user_id=True)], [dict(CHANNEL, broadcaster_user_id=0)]]:
            with self.assertRaises(pilot.PilotError):
                self.start(response)

    def test_controller_lock_covers_subscription_cleanup(self):
        responses = iter([[CHANNEL], [], APP, [CREATED], [CHAT]])

        def callback(method, *args):
            if method == "DELETE":
                self.assertFalse(self.path.exists())
                self.assertTrue((self.path.parent / ".pilot-lock").is_dir())
                return
            return next(responses)

        pilot.run(callback, self.home, "demo", True, self.stop)
        self.assertFalse((self.path.parent / ".pilot-lock").exists())

    def test_create_only_after_opt_in_and_cleanup_only_new_id(self):
        self.start([CHANNEL], [], APP, [CREATED], [CHAT, dict(CHAT, id="another")], None,
                   subscribe=True)
        self.assertEqual(self.api.call_args_list[2:], [
            call("POST", "/oauth/token/introspect"),
            call("POST", "/public/v1/events/subscriptions", {
                "broadcaster_user_id": 123, "events": [{"name": "chat.message.sent", "version": 1}],
                "method": "webhook"}),
            LIST, DELETE])
        self.stop.wait.assert_called_once()
        self.assertFalse(self.path.exists())

    def test_never_lease_until_get_confirms_created_id(self):
        with self.assertRaises(pilot.PilotError):
            self.start([CHANNEL], [], APP, [CREATED], [dict(CHAT, id="another")], None,
                       subscribe=True)
        self.assertEqual(self.api.call_args, DELETE)
        self.stop.wait.assert_not_called()

    def test_no_subscription_mutation_for_inactive_or_user_tokens(self):
        for auth in [dict(APP, token_type="user"), dict(APP, active=False)]:
            with self.assertRaises(pilot.PilotError):
                self.start([CHANNEL], [], auth, subscribe=True)
            self.assertEqual(self.api.call_args, call("POST", pilot.INTROSPECT))

    def test_no_delete_on_uncertain_creation(self):
        with self.assertRaises(pilot.PilotError):
            self.start([CHANNEL], [], APP, [dict(CREATED, error="duplicate")], subscribe=True)
        self.assertEqual(self.api.call_count, 4)

    def test_refusal_or_changed_subscription_withdraws_lease(self):
        self.stop.wait.return_value = False
        for response in [[], [dict(CHAT, id="changed")], pilot.PilotError("denied")]:
            with self.assertRaises(pilot.PilotError):
                self.start([CHANNEL], [CHAT], response)
            self.assertFalse(self.path.exists())

    def test_do_not_overwrite_or_remove_other_lease(self):
        self.stop.wait.side_effect = lambda _: self.path.write_text("replacement")
        self.start([CHANNEL], [CHAT])
        with self.assertRaises(pilot.PilotError):
            self.start()
        self.assertEqual(self.path.read_text(), "replacement")

    def test_random_feed_check_is_read_only_and_private(self):
        self.api.side_effect = [[STREAM, STREAM], [CHANNEL]]
        with patch("pilot.secrets.choice", return_value=STREAM) as choose:
            pilot.check_feed(self.api)
        choose.assert_called_once()
        self.assertEqual(self.api.call_args_list, [
            call("GET", "/public/v2/livestreams?limit=25"),
            call("GET", "/public/v1/channels?slug=demo")])
        self.assertIn("1/2", self.output.getvalue())
        self.assertNotIn("demo", self.output.getvalue())

    def test_feed_rejects_empty_or_mismatched_identity(self):
        for streams in [[], [{}], [STREAM]]:
            self.api.side_effect = [streams, [dict(CHANNEL, broadcaster_user_id=124)]]
            with self.assertRaises(pilot.PilotError):
                pilot.check_feed(self.api)

    def test_feed_rejects_pilot_options_before_reading_credentials(self):
        for extra in [["--home", str(self.home)], ["--consenting-channel", "demo"], ["--subscribe"]]:
            with patch("sys.argv", ["pilot", "--check-feed", *extra]), redirect_stderr(io.StringIO()):
                with patch("pilot.getpass") as prompt, self.assertRaises(SystemExit):
                    pilot.main()
                prompt.assert_not_called()


class Transport(unittest.TestCase):
    @patch("pilot.HTTPSConnection")
    def test_redirect_or_large_or_malformed_response_is_rejected(self, connect):
        response = connect.return_value.getresponse.return_value
        for status, payload in [(302, b""), (200, b"x" * (pilot.MAX_RESPONSE + 1)),
                                (200, b"private"), (200, b"{}")]:
            response.status = status
            response.read.return_value = payload
            with self.assertRaises(pilot.PilotError) as error:
                pilot.request("private", "GET", pilot.CHANNELS)
            self.assertNotIn("private", str(error.exception))
        response.read.assert_called_with(pilot.MAX_RESPONSE + 1)
        self.assertEqual(connect.call_count, 4)
        connect.assert_called_with("api.kick.com", timeout=8)

    @patch("pilot.HTTPSConnection")
    def test_credentials_only_go_to_oauth_origin_in_form_body(self, connect):
        response = connect.return_value.getresponse.return_value
        response.status = 200
        response.read.side_effect = [b'{"access_token":"test-access"}', b'{"data":{"active":true}}']
        token = pilot.request(None, "POST", pilot.TOKEN, {
            "client_id": "fixture", "client_secret": "x&y", "grant_type": "client_credentials"})
        self.assertEqual(token, "test-access")
        method, path, body, headers = connect.return_value.request.call_args.args
        self.assertEqual((method, path), ("POST", "/oauth/token"))
        self.assertNotIn("Authorization", headers)
        self.assertEqual(parse_qs(body.decode())["client_secret"], ["x&y"])
        self.assertEqual(pilot.request(token, "POST", pilot.INTROSPECT), {"active": True})
        self.assertEqual(connect.call_args_list, [call("id.kick.com", timeout=8)] * 2)

    @patch("pilot.HTTPSConnection")
    def test_delete_requires_no_content_confirmation(self, connect):
        response = connect.return_value.getresponse.return_value
        response.status = 200
        with self.assertRaises(pilot.PilotError):
            pilot.request("test", "DELETE", pilot.SUBSCRIPTIONS)
        response.status = 204
        pilot.request("test", "DELETE", pilot.SUBSCRIPTIONS)
        response.read.assert_not_called()


if __name__ == "__main__":
    unittest.main()
