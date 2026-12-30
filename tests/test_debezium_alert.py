import socket
import tempfile
import unittest
from pathlib import Path
from unittest.mock import Mock, call, patch

from scripts.debezium_alert import monitor


def entry(name, state="RUNNING", task="RUNNING"):
    return {"status": {
        "name": name,
        "connector": {"state": state, "trace": "sensitive details"},
        "tasks": [{"id": 3, "state": task, "trace": "sensitive details"}],
    }}


class AlertTests(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.path = Path(directory.name) / "alerted.json"
        self.config = {f"{env}_DEBEZIUM_URL": f"https://{env.lower()}.example"
                       for env in monitor.ENVIRONMENTS}
        self.config["GOOGLE_CHAT_WEBHOOK_V2_URL"] = "https://chat.example/notify"
        self.data = {env: {} for env in monitor.ENVIRONMENTS}
        self.get = self.enterContext(patch.object(monitor.requests, "get", side_effect=self.read))
        self.post = self.enterContext(patch.object(monitor.requests, "post"))
        self.post.return_value.status_code = 200
        self.sleep = self.enterContext(patch.object(monitor.time, "sleep"))

    def read(self, url, **kwargs):
        self.assertFalse(kwargs["allow_redirects"])
        env = next(env for env in self.data
                   if url == f"https://{env.lower()}.example/connectors?expand=status")
        if self.data[env] is None:
            raise monitor.requests.Timeout()
        return Mock(status_code=200, **{"json.return_value": self.data[env]})

    def check(self):
        return monitor.run(self.config, notify=True, path=self.path)

    def test_fresh_state_outside_read_only_scripts_sends_once(self):
        scripts = self.path.parent / "scripts"
        scripts.mkdir(mode=0o555)
        legacy = scripts / "alerted.json"
        state = self.path.parent / "logs" / ".state" / "debezium_alert" / "alerted.json"
        self.data["BLUE"]["orders"] = entry("orders", task="FAILED")
        for _ in range(2):
            self.assertTrue(monitor.run(self.config, notify=True, path=state, initial_path=legacy))
        self.post.assert_called_once()
        self.assertIn("orders", state.read_text())
        self.assertEqual(list(scripts.iterdir()), [])

    def test_imports_existing_deliveries_only_until_new_state_exists(self):
        legacy = self.path.parent / "legacy.json"
        original = '[["BLUE", "orders", "task 3"]]'
        legacy.write_text(original)
        for task, expected_posts in (("FAILED", 0), ("RUNNING", 0), ("FAILED", 1)):
            self.data["BLUE"]["orders"] = entry("orders", task=task)
            self.assertTrue(monitor.run(self.config, notify=True, path=self.path, initial_path=legacy))
            self.assertEqual(self.post.call_count, expected_posts)
            self.assertTrue(self.path.exists())
        self.assertEqual(legacy.read_text(), original)

    def test_cannot_send_if_existing_history_is_unwritable(self):
        self.path.write_text("[]")
        self.data["BLUE"]["orders"] = entry("orders", task="FAILED")
        with patch.object(monitor, "save", side_effect=PermissionError), self.assertRaises(PermissionError):
            self.check()
        self.post.assert_not_called()

    def test_discovers_unlisted_connectors_and_distinguishes_task_failures(self):
        self.data["YELLOW"]["orders"] = entry("orders", state="FAILED")
        self.data["GREEN"]["orders"] = entry("orders", task="FAILED")
        self.data["BLUE"]["other"] = entry("other", state="PAUSED", task="PAUSED")
        self.assertTrue(self.check())
        self.assertEqual(self.get.call_count, 3)
        self.post.assert_called_once()
        self.assertEqual(self.post.call_args.args[0], "https://chat.example/notify")
        text = self.post.call_args.kwargs["json"]["text"]
        self.assertIn("*Yellow* — `orders` — connector FAILED", text)
        self.assertIn("*Green* — `orders` — task 3 FAILED", text)
        self.assertNotIn("other", text)
        self.assertNotIn("sensitive details", text)

    def test_alerts_again_after_recovery(self):
        for state in ("FAILED", "FAILED", "RUNNING", "FAILED"):
            self.data["BLUE"]["orders"] = entry("orders", state)
            self.assertTrue(self.check())
        self.assertEqual(self.post.call_count, 2)

    def test_unreachable_environment_preserves_history_and_others_send(self):
        failed = {"orders": entry("orders", "FAILED")}
        self.data["GREEN"] = failed
        self.assertTrue(self.check())
        self.data["GREEN"] = None
        self.data["YELLOW"] = failed
        self.assertFalse(self.check())
        self.data["GREEN"] = failed
        self.assertTrue(self.check())
        self.assertEqual(self.post.call_count, 2)
        self.assertNotIn("Green", self.post.call_args.kwargs["json"]["text"])

    def test_invalid_status_does_not_hide_valid_failure(self):
        self.data["BLUE"] = {"bad": {}, "orders": entry("orders", "FAILED")}
        self.assertFalse(self.check())
        self.post.assert_called_once()

    def test_unsent_alert_retried_without_repeating_delivered_batch(self):
        self.data["GREEN"] = {name: entry(name, "FAILED") for name in ("a", "b")}
        self.post.side_effect = [Mock(status_code=200), Mock(status_code=429), Mock(status_code=200)]
        with patch.object(monitor, "MAX_BYTES", 90):
            self.assertTrue(self.check())
            self.assertTrue(self.check())
        self.assertEqual(self.post.call_count, 3)
        self.assertEqual(self.post.call_args_list[1], self.post.call_args_list[2])

    def test_three_retries_then_fresh_scan_on_next_run(self):
        self.data["BLUE"]["orders"] = entry("orders", "FAILED")
        self.post.side_effect = monitor.requests.ConnectionError("private URL")
        self.assertFalse(self.check())
        self.assertEqual(self.post.call_count, 4)
        self.assertEqual(self.sleep.call_args_list, [call(5), call(10), call(20)])
        self.assertEqual(self.get.call_count, 6)  # All three, then just Blue three times.
        self.assertEqual(self.path.read_text(), "[]")
        self.post.side_effect = None
        self.assertTrue(self.check())
        self.assertEqual(self.post.call_count, 5)

    def test_recovered_task_drops_alert_before_retry(self):
        self.data["GREEN"]["orders"] = entry("orders", task="FAILED")
        self.post.side_effect = monitor.requests.ReadTimeout()
        self.sleep.side_effect = lambda _: self.data["GREEN"].update(orders=entry("orders"))
        self.assertTrue(self.check())
        self.post.assert_called_once()
        self.assertEqual(self.path.read_text(), "[]")

    def test_retry_includes_only_remaining_failures(self):
        self.data["GREEN"]["orders"] = entry("orders", "FAILED")
        self.data["BLUE"]["orders"] = entry("orders", task="FAILED")
        self.post.side_effect = [monitor.requests.ConnectTimeout(), Mock(status_code=200)]
        self.sleep.side_effect = lambda _: self.data["GREEN"].clear()
        self.assertTrue(self.check())
        self.assertTrue(self.check())
        self.assertEqual(self.post.call_count, 2)
        text = self.post.call_args.kwargs["json"]["text"]
        self.assertIn("Blue", text)
        self.assertNotIn("Green", text)

    def test_unverified_failure_waits_for_confirmation(self):
        self.data["GREEN"]["orders"] = entry("orders", "FAILED")
        self.post.side_effect = [monitor.requests.ConnectTimeout(), Mock(status_code=200)]
        def change_status(delay):
            self.data["GREEN"] = None if delay == 5 else {"orders": entry("orders", "FAILED")}

        self.sleep.side_effect = change_status
        self.assertTrue(self.check())
        self.assertEqual(self.sleep.call_args_list, [call(5), call(10)])
        self.assertEqual(self.post.call_count, 2)

    def test_dns_diagnosis_hides_webhook(self):
        self.data["GREEN"]["orders"] = entry("orders", "FAILED")
        error = monitor.requests.ConnectionError("https://chat.example/notify?token=secret")
        error.__cause__ = socket.gaierror("private host")
        self.post.side_effect = [error, Mock(status_code=200)]
        with self.assertLogs(level="WARNING") as logs:
            self.assertTrue(self.check())
        output = " ".join(logs.output)
        self.assertIn("DNS lookup failed", output)
        self.assertNotIn("secret", output)
        self.assertNotIn("private host", output)

    def test_dry_run_never_posts_or_changes_state(self):
        self.data["GREEN"]["orders"] = entry("orders", "FAILED")
        self.assertTrue(monitor.run(self.config, path=self.path))
        self.post.assert_not_called()
        self.assertFalse(self.path.exists())
