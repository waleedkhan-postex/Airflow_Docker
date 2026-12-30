"""Report newly failed Kafka Connect connectors and tasks to Google Chat."""

import argparse
import json
import logging
import os
import socket
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from urllib.parse import urlsplit

import requests
from dotenv import dotenv_values

BASE_DIR = Path(__file__).resolve().parent
STATE_FILE = BASE_DIR / "alerted.json"
ENVIRONMENTS = ("GREEN", "BLUE", "YELLOW")
HEADER = "🚨 *Debezium failure alert*"
MAX_BYTES = 30000
RETRY_DELAYS = (5, 10, 20)
Failure = tuple[str, str, str]  # environment, connector, component


def settings():
    return {**dotenv_values(BASE_DIR.parent / ".env"), **os.environ}


def error_label(exc):
    # Never log webhook URLs, response bodies or connector traces.
    if isinstance(exc, requests.HTTPError) and exc.response is not None:
        return f"HTTP {exc.response.status_code}"
    # Requests wraps the original socket exception in urllib3 exceptions.
    cause = exc
    for _ in range(8):
        if isinstance(cause, socket.gaierror):
            return "DNS lookup failed"
        if isinstance(cause, requests.exceptions.SSLError):
            return "TLS handshake or certificate error"
        if isinstance(cause, requests.ConnectTimeout):
            return "connection timed out"
        if isinstance(cause, requests.ReadTimeout):
            return "response timed out"
        if isinstance(cause, ConnectionRefusedError):
            return "connection refused"
        if isinstance(cause, ConnectionResetError):
            return "connection reset"
        cause = cause.__cause__ or cause.__context__ or getattr(cause, "reason", None)
        if not isinstance(cause, BaseException):
            break
    return type(exc).__name__


def inventory(env, config):
    base = (config.get(f"{env}_DEBEZIUM_URL") or "").strip().rstrip("/")
    parsed = urlsplit(base)
    if (parsed.scheme != "https" or not parsed.hostname or parsed.username is not None
            or parsed.query or parsed.fragment):
        raise ValueError(f"Invalid {env}_DEBEZIUM_URL")
    headers = {"Accept": "application/json"}
    auth = None
    if token := config.get("KAFKA_CONNECT_TOKEN"):
        headers["Authorization"] = f"Bearer {token}"
    elif config.get("KAFKA_CONNECT_USER") and config.get("KAFKA_CONNECT_PASSWORD"):
        auth = (config["KAFKA_CONNECT_USER"], config["KAFKA_CONNECT_PASSWORD"])
    response = requests.get(
        f"{base}/connectors?expand=status", headers=headers, auth=auth,
        timeout=(5, 40), allow_redirects=False,
    )
    if response.status_code != 200:
        raise requests.HTTPError(response=response)
    data = response.json()
    if not isinstance(data, dict):
        raise ValueError("Expected expanded connector statuses")
    return data


def failed_components(name: str, entry: dict) -> set[str]:
    status = entry["status"]
    if status["name"] != name or not isinstance(status["tasks"], list):
        raise ValueError("Invalid connector status")
    components = {"connector": status["connector"]["state"]}
    for task in status["tasks"]:
        task_id = task["id"]
        if type(task_id) is not int or task_id < 0:
            raise ValueError("Invalid task ID")
        components[f"task {task_id}"] = task["state"]
    if not all(isinstance(state, str) and state for state in components.values()):
        raise ValueError("Invalid state")
    return {key for key, state in components.items() if state == "FAILED"}


def scan(config, tracked: set[Failure], environments=ENVIRONMENTS):
    """Separate confirmed failures from tracked failures we couldn't recheck."""
    current = set()
    unverified = set()
    complete = True
    with ThreadPoolExecutor(max_workers=len(ENVIRONMENTS)) as pool:
        jobs = {env: pool.submit(inventory, env, config) for env in environments}
        for env, job in jobs.items():
            try:
                entries = job.result()
            except (requests.RequestException, ValueError) as exc:
                logging.error("%s inventory unavailable (%s)", env, error_label(exc))
                unverified.update(key for key in tracked if key[0] == env)
                complete = False
                continue
            logging.info("%s checked %d connectors", env, len(entries))
            for name, entry in entries.items():
                try:
                    failures = failed_components(name, entry)
                except (KeyError, TypeError, ValueError):
                    logging.error("%s %s has an invalid status", env, name)
                    unverified.update(key for key in tracked if key[:2] == (env, name))
                    complete = False
                    continue
                if failures:
                    logging.warning("%s %s FAILED: %s", env, name, ", ".join(sorted(failures)))
                    current.update((env, name, component) for component in failures)
    return current, unverified, complete


def messages(failures: set[Failure]):
    """Group new failures into size-limited messages, tracking each delivery."""
    text = HEADER
    batch = set()
    for key in sorted(failures):
        env, name, component = key
        # Keep connector names on one line and prevent Chat mentions or links.
        name = " ".join(name.splitlines()).translate(str.maketrans({"`": "'", "<": "‹", ">": "›"}))
        line = f"\n• *{env.title()}* — `{name}` — {component} FAILED"
        if batch and len((text + line).encode()) > MAX_BYTES:
            yield text, batch
            text, batch = HEADER, set()
        text += line
        batch.add(key)
    if batch:
        yield text, batch


def send(webhook, text):
    response = requests.post(webhook, json={"text": text}, timeout=(5, 15), allow_redirects=False)
    if not 200 <= response.status_code < 300:
        raise requests.HTTPError(response=response)


def save(path, alerted):
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_name(path.name + ".tmp")
    temporary.write_text(json.dumps(sorted(alerted)), encoding="utf-8")
    temporary.replace(path)


def deliver(config, webhook, pending, alerted, path):
    """Retry only undelivered failures that are still confirmed by Kafka Connect."""
    for attempt, delay in enumerate((0, *RETRY_DELAYS), start=1):
        if delay:
            logging.info("Rechecking pending alerts in %ds", delay)
            time.sleep(delay)
            environments = {env for env, _, _ in pending}
            current, unverified, _ = scan(config, pending, environments)
            for key in sorted(pending - current - unverified):
                logging.info("%s %s %s no longer FAILED, dropping alert", *key)
            pending.intersection_update(current | unverified)
            ready = pending & current
        else:
            ready = pending.copy()

        for index, (text, batch) in enumerate(messages(ready)):
            if index:
                time.sleep(1)  # Space out large alerts sent to the same Chat space.
            try:
                send(webhook, text)
            except (requests.RequestException, ValueError) as exc:
                logging.warning("Google Chat attempt %d/%d failed (%s)",
                                attempt, len(RETRY_DELAYS) + 1, error_label(exc))
                break
            alerted.update(batch)
            save(path, alerted)
            pending.difference_update(batch)
            logging.info("Sent Google Chat alert for %d new failures", len(batch))
        if not pending:
            return True
    logging.error("%d alerts still undelivered after retries", len(pending))
    return False


def run(config, notify=False, path=STATE_FILE, initial_path=None):
    webhook = (config.get("DEBEZIUM_GOOGLE_CHAT_WEBHOOK_URL")
               or config.get("GOOGLE_CHAT_WEBHOOK_V2_URL")
               or config.get("GOOGLE_CHAT_WEBHOOK_URL"))
    if notify and (not webhook or not webhook.startswith("https://")):
        logging.error("Configure an HTTPS Google Chat webhook")
        return False
    previous = set()
    if notify:
        # Only import legacy deliveries before the first save, even if newer history is empty.
        source = path if path.exists() else initial_path
        if source is not None and source.exists():
            previous = {tuple(row) for row in json.loads(source.read_text(encoding="utf-8"))}
    current, unverified, complete = scan(config, previous)
    if not notify:
        return complete

    # Forget recovered failures even if a new alert cannot be delivered.
    alerted = (previous & current) | unverified
    pending = current - previous
    # Check that history can be saved before sending any new notifications.
    if pending or alerted != previous or not path.exists():
        save(path, alerted)
    return deliver(config, webhook, pending, alerted, path) and complete


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--notify", action="store_true", help="Send alerts and persist delivery state")
    parser.add_argument("--state-file", type=Path, default=STATE_FILE,
                        help="Persist delivered alerts across runs")
    parser.add_argument("--initial-state-file", type=Path,
                        help="Import previous deliveries only if the state file is missing")
    args = parser.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(levelname)s %(message)s")
    ok = run(settings(), notify=args.notify, path=args.state_file, initial_path=args.initial_state_file)
    raise SystemExit(0 if ok else 1)
