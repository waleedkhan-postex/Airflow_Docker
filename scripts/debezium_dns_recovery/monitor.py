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
from concurrent.futures import ThreadPoolExecutor
from http.client import HTTPException
from pathlib import Path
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
WATCH_SECONDS = 60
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


def scan(client: Connect, apply: bool, blocked: set[Task]) -> bool:
    """Finish the full read-only inventory before starting any recovery."""
    healthy = True
    pending = []
    with ThreadPoolExecutor(max_workers=len(TARGETS)) as pool:
        inventory = list(pool.map(lambda target: read_status(client, target), TARGETS))
    for target, states in zip(TARGETS, inventory):
        if states is None:
            continue
        if not states:
            healthy = False
        for task_id, state in states.items():
            if state == "UNASSIGNED":
                continue
            task = (*target, task_id)
            logging.info("%s %s task=%d %s", *task, state)
            if state == "RUNNING":
                blocked.discard(task)
            elif state == DNS_FAILED and apply and task not in blocked:
                pending.append(task)
            else:
                healthy = False
                if state == DNS_FAILED:
                    reason = "awaiting RUNNING" if task in blocked else "check only"
                    logging.warning("%s %s task=%d skipped (%s)", *task, reason)

    # Each recovery runs independently, including its backoff and status polling.
    with ThreadPoolExecutor(max_workers=len(TARGETS)) as pool:
        jobs = {task: pool.submit(recover, client, task) for task in pending}
        for task, job in jobs.items():
            if not job.result():
                blocked.add(task)
                healthy = False
    return healthy


def run_once(client: Connect, state_file: Path) -> bool:
    """Carry the watch loop's retry lockout across separate Airflow runs."""
    blocked: set[Task] = set()
    if state_file.exists():
        saved = json.loads(state_file.read_text(encoding="utf-8"))
        blocked = {(env, name, task_id) for env, name, task_id in saved}

    # Check write access before issuing restarts. Publish only complete JSON.
    temporary = state_file.with_name(state_file.name + ".tmp")
    with temporary.open("w", encoding="utf-8") as handle:
        healthy = scan(client, True, blocked)
        json.dump(sorted(blocked), handle)
    temporary.replace(state_file)
    return healthy


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--apply", action="store_true",
                        help="Restart only FAILED tasks with UnknownHostException")
    parser.add_argument("--watch", action="store_true",
                        help="Repeat scans 60 seconds after each completed pass")
    parser.add_argument("--state-file", type=Path,
                        help="Persist retry lockouts between single --apply runs")
    args = parser.parse_args()
    if args.state_file and (not args.apply or args.watch):
        parser.error("--state-file requires --apply without --watch")
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    client = Connect(settings())
    if args.state_file:
        return 0 if run_once(client, args.state_file) else 1
    blocked: set[Task] = set()
    while True:
        healthy = scan(client, args.apply, blocked)
        if not args.watch:
            return 0 if healthy else 1
        time.sleep(WATCH_SECONDS)


if __name__ == "__main__":
    raise SystemExit(main())
