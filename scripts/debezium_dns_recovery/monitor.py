#!/usr/bin/env python3
"""Check the six MySQL source connectors and optionally restart DNS-failed tasks."""

from __future__ import annotations

import argparse
import base64
import json
import logging
import os
import re
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from http.client import HTTPException
from pathlib import Path
from threading import Event, Lock
from urllib.error import HTTPError
from urllib.parse import urlsplit
from urllib.request import HTTPRedirectHandler, Request, build_opener

ENVIRONMENTS = ("YELLOW", "BLUE", "GREEN")
CONNECTORS = ("CC_group_1_v2", "FC_group_2_v2")
TARGETS = tuple((env, name) for env in ENVIRONMENTS for name in CONNECTORS)
DNS_ERROR = re.compile(r"\bUnknownHostException\b")
DNS_FAILED = "FAILED (UnknownHostException)"
REQUEST_ERRORS = (OSError, HTTPException, ValueError)
BACKOFF = (0, 30, 60)  # seconds before each of three possible restart requests
POLL_SECONDS = 10
VERIFY_POLLS = 12
WATCH_SECONDS = 10
ENV_FILE = Path(__file__).resolve().parent.parent / ".env"

Target = tuple[str, str]
Task = tuple[str, str, int]


class NoRedirect(HTTPRedirectHandler):
    def redirect_request(self, *args):
        return None  # Never forward credentials or restart requests to another URL.


def settings() -> dict[str, str]:
    """Read the project's simple KEY=value entries. Exported variables win."""
    keys = {f"{env}_DEBEZIUM_URL" for env in ENVIRONMENTS}
    keys.update(("KAFKA_CONNECT_TOKEN", "KAFKA_CONNECT_USER", "KAFKA_CONNECT_PASSWORD"))
    values = {}
    if ENV_FILE.is_file():
        for line in ENV_FILE.read_text(encoding="utf-8-sig").splitlines():
            key, _, raw = line.partition("=")
            key = key.strip().removeprefix("export ")
            if key in keys:
                value = raw.strip()
                if value.startswith(("'", '"')):
                    value = value[1:].partition(value[0])[0]
                else:
                    value = value.partition(" #")[0].strip()
                values[key] = value
    values.update({key: os.environ[key] for key in keys if key in os.environ})
    return values


class Connect:
    def __init__(self, config: dict[str, str]):
        self.config = config
        self.headers = {"Accept": "application/json"}
        token = config.get("KAFKA_CONNECT_TOKEN")
        user = config.get("KAFKA_CONNECT_USER")
        password = config.get("KAFKA_CONNECT_PASSWORD")
        if token:
            self.headers["Authorization"] = f"Bearer {token}"
        elif user and password:
            encoded = base64.b64encode(f"{user}:{password}".encode()).decode()
            self.headers["Authorization"] = f"Basic {encoded}"

    def url(self, env: str, name: str) -> str:
        if (env, name) not in TARGETS:
            raise ValueError("Out-of-scope connector")
        base = self.config.get(f"{env}_DEBEZIUM_URL", "").strip().rstrip("/")
        parsed = urlsplit(base)
        if (
            parsed.scheme != "https"
            or not parsed.hostname
            or parsed.username is not None
            or parsed.query
            or parsed.fragment
        ):
            raise ValueError(f"Missing or invalid {env}_DEBEZIUM_URL")
        return f"{base}/connectors/{name}"

    def status(self, env: str, name: str) -> dict:
        request = Request(self.url(env, name) + "/status", headers=self.headers)
        with build_opener(NoRedirect).open(request, timeout=15) as response:
            data = json.load(response)
        if not isinstance(data, dict) or data.get("name") != name:
            raise ValueError("Unexpected connector name")
        tasks = data.get("tasks")
        if not isinstance(data.get("connector"), dict) or not isinstance(tasks, list):
            raise ValueError("Invalid status")
        seen = set()
        for task in tasks:
            if not isinstance(task, dict) or type(task.get("id")) is not int:
                raise ValueError("Invalid task")
            if task["id"] < 0 or task["id"] in seen:
                raise ValueError("Invalid task ID")
            seen.add(task["id"])
        return data

    def restart(self, env: str, name: str, task_id: int) -> None:
        if type(task_id) is not int or task_id < 0:
            raise ValueError("Invalid task ID")
        url = self.url(env, name) + f"/tasks/{task_id}/restart"
        request = Request(url, headers=self.headers, method="POST")
        with build_opener(NoRedirect).open(request, timeout=30) as response:
            if response.status not in (200, 202, 204):
                raise ValueError("Unexpected restart response")


def classify(data: dict) -> dict[int, str]:
    """Only running connectors with a failed task and its own DNS trace qualify."""
    if data["connector"].get("state") != "RUNNING" or not data["tasks"]:
        return {}
    states = {}
    for task in data["tasks"]:
        trace = task.get("trace")
        state = task.get("state")
        if state == "FAILED":
            if isinstance(trace, str) and DNS_ERROR.search(trace):
                state = DNS_FAILED
        elif state not in ("RUNNING", "RESTARTING", "UNASSIGNED", "PAUSED", "STOPPED"):
            state = "UNKNOWN"
        states[task["id"]] = state
    return states


def error_label(exc: Exception) -> str:
    # Avoid logging URLs, response bodies, credentials, or full exception traces.
    return f"HTTP {exc.code}" if isinstance(exc, HTTPError) else type(exc).__name__


def read_status(client: Connect, target: Target) -> dict[int, str] | None:
    """None means temporarily unassigned. An empty mapping is an unhealthy scan."""
    try:
        data = client.status(*target)
    except REQUEST_ERRORS as exc:
        logging.error("%s %s status unavailable (%s)", *target, error_label(exc))
        return {}
    if data["connector"].get("state") == "UNASSIGNED":
        logging.warning("%s %s connector=UNASSIGNED, skipping until next scan", *target)
        return None
    states = classify(data)
    if not states:
        logging.warning("%s %s connector=%s tasks=%d, skipping", *target,
                        data["connector"].get("state"), len(data["tasks"]))
    for task_id, state in states.items():
        if state == "UNASSIGNED":
            logging.warning("%s %s task=%d UNASSIGNED, skipping until next scan", *target, task_id)
    return states


def recover(client: Connect, task: Task) -> bool:
    """Revalidate before every POST and wait for the asynchronous task startup."""
    env, name, task_id = task
    target = (env, name)
    label = f"{env} {name} task={task_id}"

    def current_state() -> str | None:
        states = read_status(client, target)
        return "UNASSIGNED" if states is None else states.get(task_id)

    for attempt, delay in enumerate(BACKOFF, 1):
        if delay:
            logging.info("%s backing off for %ds", label, delay)
            time.sleep(delay)
        state = current_state()
        if state == "UNASSIGNED":
            return True
        if state != DNS_FAILED:
            logging.info("%s restart skipped, current state=%s", label, state)
            return state == "RUNNING"

        logging.warning("%s restarting, attempt %d/%d", label, attempt, len(BACKOFF))
        try:
            client.restart(*task)
        except REQUEST_ERRORS as exc:
            logging.error("%s restart request failed (%s)", label, error_label(exc))
            if isinstance(exc, HTTPError) and exc.code < 500 and exc.code not in (408, 409, 429):
                return False

        # A timeout can mean Connect accepted the POST. Observe before retrying.
        for _ in range(VERIFY_POLLS):
            time.sleep(POLL_SECONDS)
            state = current_state()
            if state == "UNASSIGNED":
                return True
            if state in (None, "RESTARTING"):
                continue
            if state == DNS_FAILED:
                break
            logging.info("%s observed %s after restart", label, state)
            return state == "RUNNING"
        else:
            logging.error("%s restart could not be verified, stopping", label)
            return False
    logging.error("%s DNS failure persists, retry limit reached", label)
    return False


def assess(target: Target, states: dict[int, str] | None, apply: bool,
           blocked: set[Task], *, report: bool = True) -> tuple[bool, list[Task]]:
    """Identify DNS failures and clear retry lockouts only on observed RUNNING."""
    if states is None:
        return True, []  # UNASSIGNED was already logged by read_status.
    healthy = bool(states)
    pending = []
    for task_id, state in states.items():
        if state == "UNASSIGNED":
            continue
        task = (*target, task_id)
        if report:
            logging.info("%s %s task=%d %s", *task, state)
        if state == "RUNNING":
            blocked.discard(task)
        elif state == DNS_FAILED and apply and task not in blocked:
            pending.append(task)
        else:
            healthy = False
            if state == DNS_FAILED and report:
                reason = "awaiting RUNNING" if task in blocked else "check only"
                logging.warning("%s %s task=%d skipped (%s)", *task, reason)
    return healthy, pending


def scan(client: Connect, apply: bool, blocked: set[Task]) -> bool:
    """Finish the full read-only inventory before starting any single-pass recovery."""
    healthy = True
    pending = []
    with ThreadPoolExecutor(max_workers=len(TARGETS)) as pool:
        inventory = list(pool.map(lambda target: read_status(client, target), TARGETS))
    for target, states in zip(TARGETS, inventory):
        ok, tasks = assess(target, states, apply, blocked)
        healthy &= ok
        pending.extend(tasks)

    # Each recovery runs independently, including its backoff and status polling.
    with ThreadPoolExecutor(max_workers=len(TARGETS)) as pool:
        jobs = {task: pool.submit(recover, client, task) for task in pending}
        for task, job in jobs.items():
            if not job.result():
                blocked.add(task)
                healthy = False
    return healthy


def load_blocked(state_file: Path | None) -> set[Task]:
    if state_file is None or not state_file.exists():
        return set()
    saved = json.loads(state_file.read_text(encoding="utf-8"))
    return {(env, name, task_id) for env, name, task_id in saved}


def save_blocked(state_file: Path, blocked: set[Task]) -> None:
    temporary = state_file.with_name(state_file.name + ".tmp")
    temporary.write_text(json.dumps(sorted(blocked)), encoding="utf-8")
    temporary.replace(state_file)


def prepare_state_file(state_file: Path, initial: Path | None) -> None:
    """Keep existing lockouts when moving state off the scripts mount."""
    state_file.parent.mkdir(parents=True, exist_ok=True)
    if initial and not state_file.exists() and initial.exists():
        save_blocked(state_file, load_blocked(initial))


def run_once(client: Connect, state_file: Path) -> bool:
    blocked = load_blocked(state_file)
    save_blocked(state_file, blocked)  # Check write access before issuing restarts.
    healthy = scan(client, True, blocked)
    save_blocked(state_file, blocked)
    return healthy


def watch(client: Connect, apply: bool, state_file: Path | None, stop: Event) -> None:
    """One worker per connector so a timeout or recovery cannot delay other targets."""
    blocked = load_blocked(state_file)
    if state_file:
        save_blocked(state_file, blocked)
    lock = Lock()

    def monitor(target: Target) -> None:
        last_states = None
        next_report = 0.0
        while not stop.is_set():
            started = time.monotonic()
            states = read_status(client, target)
            report = states != last_states or started >= next_report
            if report:
                last_states = states
                next_report = started + 60
            with lock:
                before = blocked.copy()
                _, pending = assess(target, states, apply, blocked, report=report)
                if state_file and blocked != before:
                    save_blocked(state_file, blocked)
            # No lock is held during network calls, backoff, or verification.
            for task in pending:
                if not stop.is_set() and not recover(client, task):
                    with lock:
                        blocked.add(task)
                        if state_file:
                            save_blocked(state_file, blocked)
            stop.wait(max(0, WATCH_SECONDS - (time.monotonic() - started)))

    logging.info("Continuous DNS watch started for %d targets, polling every %ds",
                 len(TARGETS), WATCH_SECONDS)
    with ThreadPoolExecutor(max_workers=len(TARGETS)) as pool:
        workers = [pool.submit(monitor, target) for target in TARGETS]
        try:
            # Surface a crashed worker so Airflow can relaunch the entire watcher.
            for worker in as_completed(workers):
                worker.result()
        finally:
            stop.set()


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--apply", action="store_true",
                        help="Restart only FAILED tasks with UnknownHostException")
    parser.add_argument("--watch", action="store_true",
                        help=f"Poll each connector independently every {WATCH_SECONDS} seconds")
    parser.add_argument("--state-file", type=Path,
                        help="Persist retry lockouts across process restarts")
    parser.add_argument("--initial-state-file", type=Path,
                        help="Import previous lockouts only if the state file is missing")
    args = parser.parse_args()
    if args.state_file and not args.apply:
        parser.error("--state-file requires --apply")
    if args.initial_state_file and not args.state_file:
        parser.error("--initial-state-file requires --state-file")
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    if args.state_file:
        prepare_state_file(args.state_file, args.initial_state_file)
    client = Connect(settings())
    if args.watch:
        watch(client, args.apply, args.state_file, Event())
        return 0
    if args.state_file:
        return 0 if run_once(client, args.state_file) else 1
    return 0 if scan(client, args.apply, set()) else 1


if __name__ == "__main__":
    raise SystemExit(main())
