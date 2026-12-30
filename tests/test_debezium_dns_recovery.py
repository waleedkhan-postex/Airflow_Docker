import unittest
from pathlib import Path
from tempfile import TemporaryDirectory
from threading import Event
from unittest.mock import Mock, call, patch

from scripts.debezium_dns_recovery import monitor


def status(state="RUNNING", trace="", connector="RUNNING"):
    return {
        "connector": {"state": connector},
        "tasks": [{"id": 0, "state": state, "trace": trace}],
    }


DNS_FAILURE = status("FAILED", "Caused by: java.net.UnknownHostException: mysql")


class RecoveryTests(unittest.TestCase):
    def setUp(self):
        directory = TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.path = Path(directory.name) / "blocked.json"
        self.states = {target: status() for target in monitor.TARGETS}
        self.client = Mock(spec=monitor.Connect)
        self.client.status.side_effect = lambda *target: self.states[target]
        sleep = patch.object(monitor.time, "sleep")
        sleep.start()
        self.addCleanup(sleep.stop)

    def scan(self):
        return monitor.run_once(self.client, self.path)

    def test_new_state_directory_does_not_require_writable_scripts(self):
        scripts = self.path.parent / "scripts"
        scripts.mkdir(mode=0o555)
        legacy = scripts / "blocked.json"
        state = self.path.parent / "logs" / ".state" / "debezium_dns_recovery" / "blocked.json"
        monitor.prepare_state_file(state, legacy)
        self.assertTrue(monitor.run_once(self.client, state))
        self.assertEqual(state.read_text(), "[]")
        self.assertEqual(list(scripts.iterdir()), [])

    def test_imports_old_lockouts_once_and_preserves_cleared_state(self):
        target = monitor.TARGETS[0]
        self.states[target] = DNS_FAILURE
        blocked = {(*target, 0)}
        monitor.save_blocked(self.path, blocked)
        state = self.path.parent / "state" / "blocked.json"
        monitor.prepare_state_file(state, self.path)
        self.assertFalse(monitor.run_once(self.client, state))
        self.client.restart.assert_not_called()
        self.states[target] = status()
        self.assertTrue(monitor.run_once(self.client, state))
        monitor.prepare_state_file(state, self.path)
        self.assertEqual(monitor.load_blocked(state), set())
        self.assertEqual(monitor.load_blocked(self.path), blocked)

    def test_only_the_six_requested_targets_are_checked(self):
        self.assertTrue(self.scan())
        expected = [
            call(env, name)
            for env in ("GREEN", "BLUE", "YELLOW")
            for name in ("CC_group_1_v2", "FC_group_2_v2")
        ]
        self.assertCountEqual(self.client.status.call_args_list, expected)
        self.client.restart.assert_not_called()

    def test_restarts_only_dns_failures_even_if_another_environment_is_down(self):
        first, second, third, fourth, fifth, sixth = monitor.TARGETS
        self.states[first] = self.states[sixth] = DNS_FAILURE
        self.states[second] = status("FAILED", "Access denied")
        self.states[third] = status("FAILED", "UnknownHostException", "PAUSED")
        self.states[fourth] = status("FAILED", "UnknownHostException", "FAILED")

        def read(*target):
            if target == fifth:
                raise TimeoutError
            return self.states[target]

        def restart(env, name, task_id):
            self.states[env, name] = status()

        self.client.status.side_effect = read
        self.client.restart.side_effect = restart
        self.assertFalse(self.scan())
        self.assertCountEqual(self.client.restart.call_args_list,
                              [call(*first, 0), call(*sixth, 0)])

    def test_rechecks_dns_failure_before_restart(self):
        target = monitor.TARGETS[0]
        observations = iter([DNS_FAILURE, status()])
        self.client.status.side_effect = lambda *key: next(observations) if key == target else status()
        self.assertTrue(self.scan())
        self.client.restart.assert_not_called()

    def test_unassigned_connectors_and_tasks_only_warn(self):
        self.states["BLUE", "CC_group_1_v2"] = status("FAILED", "UnknownHostException", "UNASSIGNED")
        self.states["BLUE", "FC_group_2_v2"] = {"connector": {"state": "UNASSIGNED"}, "tasks": []}
        self.states["GREEN", "FC_group_2_v2"] = status("UNASSIGNED")
        with self.assertLogs(level="WARNING") as logs:
            self.assertTrue(self.scan())
        self.assertEqual(len(logs.records), 3)
        self.assertTrue(all(r.levelname == "WARNING" and "UNASSIGNED" in r.getMessage()
                            for r in logs.records))
        self.client.restart.assert_not_called()

    def test_unassigned_during_recheck_or_verification_does_not_block(self):
        target = monitor.TARGETS[0]
        for before, unassigned in [([DNS_FAILURE], status(connector="UNASSIGNED")),
                                   ([DNS_FAILURE, DNS_FAILURE], status("UNASSIGNED"))]:
            with self.subTest(before=len(before)):
                observations = iter([*before, unassigned])
                self.client.status.side_effect = lambda *key: next(observations) if key == target else status()
                self.client.restart.reset_mock()
                with self.assertLogs(level="WARNING") as logs:
                    self.assertTrue(self.scan())
                self.assertIn("UNASSIGNED", logs.output[-1])
                self.assertEqual(self.client.restart.call_count, len(before) - 1)
                self.assertEqual(self.path.read_text(), "[]")

    def test_unassigned_does_not_mask_a_status_error(self):
        self.states[monitor.TARGETS[0]] = status("UNASSIGNED")
        def read(*target):
            if target == monitor.TARGETS[1]:
                raise TimeoutError
            return self.states[target]

        self.client.status.side_effect = read
        self.assertFalse(self.scan())
        self.client.restart.assert_not_called()

    def test_exhausted_retries_stay_blocked_until_running(self):
        target = monitor.TARGETS[0]
        self.states[target] = DNS_FAILURE
        self.assertFalse(self.scan())
        self.assertFalse(self.scan())
        self.assertEqual(self.client.restart.call_args_list, [call(*target, 0)] * 3)
        self.states[target] = status()
        self.assertTrue(self.scan())
        self.states[target] = DNS_FAILURE
        self.client.restart.side_effect = lambda *_: self.states.update({target: status()})
        self.assertTrue(self.scan())
        self.assertEqual(self.client.restart.call_count, 4)

    def test_restart_timeout_is_verified_before_retrying(self):
        target = monitor.TARGETS[0]
        observations = iter([DNS_FAILURE, DNS_FAILURE, status("RESTARTING"), status()])
        self.client.status.side_effect = lambda *key: next(observations) if key == target else status()
        self.client.restart.side_effect = TimeoutError
        self.assertTrue(self.scan())
        self.client.restart.assert_called_once_with(*target, 0)

    def test_check_only_never_restarts(self):
        self.states[monitor.TARGETS[0]] = DNS_FAILURE
        self.assertFalse(monitor.scan(self.client, False, set()))
        self.client.restart.assert_not_called()

    def test_watcher_keeps_polling_while_another_target_recovers(self):
        slow, fast = monitor.TARGETS[:2]
        stop, recovering, polled = Event(), Event(), Event()
        count = 0

        def read(*target):
            nonlocal count
            if target == slow:
                return DNS_FAILURE
            if target == fast and recovering.is_set():
                count += 1
                if count == 1:
                    raise TimeoutError
                if count == 3:
                    polled.set()
            return status()

        def recover(client, task):
            recovering.set()
            try:
                self.assertTrue(polled.wait(2))
                return True
            finally:
                stop.set()

        self.client.status.side_effect = read
        with patch.object(monitor, "recover", side_effect=recover) as recovery, \
                patch.object(monitor, "WATCH_SECONDS", 0.01):
            monitor.watch(self.client, True, self.path, stop)
        recovery.assert_called_once_with(self.client, (*slow, 0))
        self.assertGreaterEqual(count, 3)

    def test_watcher_persists_lockout_and_keeps_checking_until_running(self):
        stop = Event()
        target = monitor.TARGETS[0]
        observations = iter([DNS_FAILURE, DNS_FAILURE, status()])

        def read(*key):
            if key != target:
                return status()
            value = next(observations)
            if value == status():
                self.assertIn(target[1], self.path.read_text())
                stop.set()
            return value

        self.client.status.side_effect = read
        with patch.object(monitor, "recover", return_value=False) as recovery, \
                patch.object(monitor, "WATCH_SECONDS", 0.01):
            monitor.watch(self.client, True, self.path, stop)
        recovery.assert_called_once_with(self.client, (*target, 0))
        self.assertEqual(self.path.read_text(), "[]")

    def test_watcher_surfaces_worker_crash_for_airflow_relaunch(self):
        self.client.status.side_effect = RuntimeError("unexpected worker failure")
        stop = Event()
        with self.assertRaises(RuntimeError):
            monitor.watch(self.client, True, self.path, stop)
        self.assertTrue(stop.is_set())
