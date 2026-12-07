#!/usr/bin/env python3
"""Send T3 Code status notifications using only the Python standard library."""

import argparse
from contextlib import closing, contextmanager
from datetime import datetime
import fcntl
import getpass
import http.client
import json
import logging
from logging.handlers import RotatingFileHandler
import math
import os
from pathlib import Path
import plistlib
import re
import socket
import sqlite3
import subprocess
import sys
from tempfile import NamedTemporaryFile
import time
from urllib.error import HTTPError, URLError
from urllib.parse import quote, unquote, urlencode, urlsplit
from urllib.request import build_opener, HTTPRedirectHandler, Request
import warnings

HOME = Path.home()
DIRECTORY = HOME / "Library/Application Support/T3 Notifier"
SOURCE = HOME / ".t3/userdata/statev2.sqlite"
CONFIG = DIRECTORY / "config.json"
STATE = DIRECTORY / "state.sqlite"
LABEL = "com.t3code.wechat-notifier"
PLIST = HOME / f"Library/LaunchAgents/{LABEL}.plist"
DEFAULTS = {"provider": "pushplus", "token": "", "poll_interval_seconds": 3, "enabled": True}
PROVIDERS = ("pushplus", "serverchan", "bark")
PROJECTION = "orchestration_v2_projection_"
REQUEST_ITEMS = "type IN ('secret_request', 'link_request')"
ACTIVE_WORK = "('pending', 'running', 'waiting')"
ACTIVE_RUN = "('queued', 'preparing', 'starting', 'running', 'waiting')"
RECONCILE_SECONDS = 30
SETTLE_SECONDS = 3
MAX_AGE = 2 * 60 * 60
SQLITE_TIMEOUT = 5
LOG = logging.getLogger("t3-notifier")

COMPLETED = "对话已完成"
FAILED = "运行失败"
APPROVAL = "等你审批"
INPUT = "等你回答或填密钥"


def atomic_write(path, data):
    with NamedTemporaryFile(dir=path.parent, delete=False) as temporary:
        pending = Path(temporary.name)
        try:
            os.fchmod(temporary.fileno(), 0o600)
            temporary.write(data)
            temporary.close()
            os.replace(pending, path)
        finally:
            pending.unlink(missing_ok=True)


def save_config(config):
    atomic_write(CONFIG, (json.dumps(config, ensure_ascii=False, indent=2) + "\n").encode())


def load_config():
    if not CONFIG.exists():
        save_config(DEFAULTS)
    if CONFIG.stat().st_mode & 0o777 != 0o600:
        os.chmod(CONFIG, 0o600)
    data = json.loads(CONFIG.read_text())
    if not isinstance(data, dict):
        raise ValueError("Expected a configuration object")
    config = {**DEFAULTS, **data}
    interval = config["poll_interval_seconds"]
    if (config["provider"] not in PROVIDERS
            or not isinstance(config["token"], str)
            or not isinstance(config["enabled"], bool)
            or not isinstance(interval, (int, float))
            or isinstance(interval, bool) or not math.isfinite(interval) or interval <= 0):
        raise ValueError("Invalid configuration")
    return config


@contextmanager
def notifier_lock():
    # Serialize config changes with polling and individual HTTP sends.
    with (DIRECTORY / "notifier.lock").open("ab") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        yield


def readonly(path):
    return sqlite3.connect(path.as_uri() + "?mode=ro", uri=True, timeout=SQLITE_TIMEOUT)


def open_state(dry_run):
    state = sqlite3.connect(":memory:" if dry_run else STATE, timeout=SQLITE_TIMEOUT)
    try:
        if dry_run and STATE.is_file():
            with closing(readonly(STATE)) as saved:
                saved.backup(state)
        elif not dry_run:
            os.chmod(STATE, 0o600)
        state.executescript("""
            CREATE TABLE IF NOT EXISTS scan (
                id INTEGER PRIMARY KEY CHECK (id = 1),
                sequence INTEGER NOT NULL,
                reconciled_at REAL NOT NULL
            );
            CREATE TABLE IF NOT EXISTS seen (key TEXT PRIMARY KEY);
            CREATE TABLE IF NOT EXISTS paused (id INTEGER PRIMARY KEY CHECK (id = 1));
            CREATE TABLE IF NOT EXISTS settling (
                thread_id TEXT PRIMARY KEY, run_id TEXT NOT NULL, ready_at REAL NOT NULL
            );
            CREATE TABLE IF NOT EXISTS queue (
                key TEXT PRIMARY KEY, title TEXT NOT NULL, body TEXT NOT NULL,
                attempts INTEGER NOT NULL DEFAULT 0, due_at REAL NOT NULL, expires_at REAL NOT NULL
            );
        """)
    except BaseException:
        state.close()
        raise
    return state


def message(status, title, occurred_at):
    # Titles must stay on one line even when a title was manually edited.
    title = " ".join("".join(char if char.isprintable() else " " for char in title).split())
    title = title or "未命名对话"
    if occurred_at.endswith("Z"):
        occurred_at = occurred_at[:-1] + "+00:00"
    local = datetime.fromisoformat(occurred_at).astimezone().strftime("%Y-%m-%d %H:%M:%S")
    return f"T3 Code：{status} - {title}", f"状态：{status}\n对话：{title}\n时间：{local}"


def enqueue(state, key, status, title, occurred_at, now):
    if not state.execute("INSERT OR IGNORE INTO seen VALUES (?)", (key,)).rowcount:
        return 0
    subject, body = message(status, title, occurred_at)
    state.execute(
        "INSERT INTO queue (key, title, body, due_at, expires_at) VALUES (?, ?, ?, ?, ?)",
        (key, subject, body, now, now + MAX_AGE),
    )
    return 1


def completion_blocked(db, thread_id):
    return db.execute(f"""
        SELECT EXISTS (
            SELECT 1 FROM {PROJECTION}runs WHERE thread_id = :thread AND (
                status IN {ACTIVE_RUN}
                OR json_type(payload_json, '$.delegatedCompletion.delivery') = 'object'
            )
        ) OR EXISTS (
            SELECT 1 FROM {PROJECTION}subagents WHERE thread_id = :thread AND (
                status IN {ACTIVE_WORK} OR completion_delivery_state IN ('pending', 'claimed')
            )
        ) OR EXISTS (
            SELECT 1 FROM {PROJECTION}provider_threads AS p,
                json_each(p.payload_json, '$.pendingBackgroundTasks') AS task
            WHERE p.thread_id = :thread AND task.type = 'object' AND (
                json_extract(task.value, '$.kind') IN ('subagent', 'background_task')
                OR json_type(task.value, '$.awaited') = 'true'
            )
        ) OR EXISTS (
            SELECT 1 FROM {PROJECTION}turn_items WHERE thread_id = :thread
                AND type = 'subagent' AND status IN {ACTIVE_WORK}
        ) OR EXISTS (
            SELECT 1 FROM orchestration_v2_effect_outbox WHERE thread_id = :thread
                AND effect_type = 'provider-turn.start' AND status IN ('pending', 'running')
        )
    """, {"thread": thread_id}).fetchone()[0]


def reconcile_thread(state, db, thread_id, now):
    # T3 lists root threads and ordinary forks. Side chats live inside their parents.
    thread = db.execute(f"""
        SELECT title FROM {PROJECTION}threads AS t
        WHERE t.thread_id = ? AND deleted_at IS NULL AND json_valid(t.payload_json)
          AND (json_extract(t.payload_json, '$.lineage.relationshipToParent') IS NULL
               OR json_extract(t.payload_json, '$.lineage.relationshipToParent') = 'fork')
          AND coalesce(json_extract(t.payload_json, '$.lineage.sideChat'), 0) <> 1
          AND coalesce(trim(json_extract(t.payload_json, '$.delegatedFrom')), '') IN ('', '{{}}', '[]', '0')
          AND NOT EXISTS (SELECT 1 FROM {PROJECTION}subagents WHERE child_thread_id = t.thread_id)
    """, (thread_id,)).fetchone()
    if thread is None:
        state.execute("DELETE FROM settling WHERE thread_id = ?", (thread_id,))
        return 0

    title = thread[0]
    count = 0
    for run_id, when in db.execute(f"""
        SELECT run_id, coalesce(completed_at, requested_at) FROM {PROJECTION}runs
        WHERE thread_id = ? AND status = 'failed'
    """, (thread_id,)):
        count += enqueue(state, "failed:" + run_id, FAILED, title, when, now)
    for request_id, kind, when in db.execute(f"""
        SELECT runtime_request_id, kind, created_at FROM {PROJECTION}runtime_requests
        WHERE thread_id = ? AND status = 'pending'
          AND kind IN ('command', 'file-read', 'file-change', 'permission', 'mcp-elicitation', 'user_input')
    """, (thread_id,)):
        status = INPUT if kind == "user_input" else APPROVAL
        count += enqueue(state, "request:" + request_id, status, title, when, now)
    for item_id, when in db.execute(f"""
        SELECT turn_item_id, updated_at FROM {PROJECTION}turn_items
        WHERE thread_id = ? AND {REQUEST_ITEMS} AND status IN ('pending', 'waiting')
    """, (thread_id,)):
        count += enqueue(state, "item:" + item_id, INPUT, title, when, now)

    result = db.execute(f"""
        SELECT run_id, status, coalesce(completed_at, requested_at) FROM {PROJECTION}runs
        WHERE thread_id = ? AND status NOT IN ('queued', 'rolled_back')
          AND NOT (status = 'cancelled' AND json_extract(payload_json, '$.startedAt') IS NULL)
        ORDER BY (completed_at IS NULL) DESC, completed_at DESC, ordinal DESC LIMIT 1
    """, (thread_id,)).fetchone()
    if (result is None or result[1] != "completed"
            or state.execute("SELECT 1 FROM seen WHERE key = ?", ("completed:" + result[0],)).fetchone()
            or completion_blocked(db, thread_id)):
        state.execute("DELETE FROM settling WHERE thread_id = ?", (thread_id,))
        return count

    # Wait a full quiet interval for a provider wake to materialize as a run.
    run_id, _, when = result
    candidate = state.execute(
        "SELECT run_id, ready_at FROM settling WHERE thread_id = ?", (thread_id,)
    ).fetchone()
    if candidate is None or candidate[0] != run_id:
        state.execute("INSERT OR REPLACE INTO settling VALUES (?, ?, ?)",
                      (thread_id, run_id, now + SETTLE_SECONDS))
    elif candidate[1] <= now:
        count += enqueue(state, "completed:" + run_id, COMPLETED, title, when, now)
        state.execute("DELETE FROM settling WHERE thread_id = ?", (thread_id,))
    return count


def pause_notifications(state):
    state.execute("INSERT OR IGNORE INTO paused VALUES (1)")
    state.execute("DELETE FROM queue")
    state.execute("DELETE FROM settling")


def poll(state, source, now, *, enabled=True):
    if not enabled:
        # Commit the pause even if the T3 database is temporarily unavailable.
        with state:
            pause_notifications(state)

    # Read cursor and projections from one WAL snapshot, then release it before HTTP.
    with state, closing(readonly(source)) as db:
        state.execute("BEGIN IMMEDIATE")
        db.execute("PRAGMA query_only = ON")
        db.execute("BEGIN")
        high = db.execute("SELECT coalesce(max(sequence), 0) FROM orchestration_events").fetchone()[0]
        previous = state.execute("SELECT sequence, reconciled_at FROM scan").fetchone()
        if previous is None or state.execute("SELECT 1 FROM paused").fetchone():
            if not enabled and previous is not None and high == previous[0] and now - previous[1] < RECONCILE_SECONDS:
                return False, 0
            state.executemany("INSERT OR IGNORE INTO seen VALUES (?)", db.execute(f"""
                SELECT status || ':' || run_id FROM {PROJECTION}runs WHERE status IN ('completed', 'failed')
                UNION ALL SELECT 'request:' || runtime_request_id FROM {PROJECTION}runtime_requests
                UNION ALL SELECT 'item:' || turn_item_id FROM {PROJECTION}turn_items WHERE {REQUEST_ITEMS}
            """))
            state.execute("INSERT OR REPLACE INTO scan VALUES (1, ?, ?)", (high, now))
            if enabled:
                state.execute("DELETE FROM paused")
            return previous is None, 0

        sequence, last_reconcile = previous
        full_reconcile = high < sequence or now - last_reconcile >= RECONCILE_SECONDS
        if full_reconcile:
            changed = {row[0] for row in db.execute(f"SELECT thread_id FROM {PROJECTION}threads")}
            last_reconcile = now
        else:
            changed = {row[0] for row in db.execute("""
                SELECT DISTINCT stream_id FROM orchestration_events
                WHERE sequence > ? AND sequence <= ? AND aggregate_kind = 'thread'
                  AND event_type IN ('thread.created', 'thread.metadata-updated', 'run.created',
                    'run.updated', 'subagent.updated', 'provider-thread.updated',
                    'runtime-request.updated', 'turn-item.updated')
            """, (sequence, high))}
        changed.update(row[0] for row in state.execute("SELECT thread_id FROM settling"))
        count = sum(reconcile_thread(state, db, thread_id, now) for thread_id in sorted(changed))
        if high != sequence or full_reconcile:
            state.execute("UPDATE scan SET sequence = ?, reconciled_at = ?", (high, last_reconcile))
        return False, count


class NoRedirect(HTTPRedirectHandler):
    def redirect_request(self, *args, **kwargs):
        return None


def bark_target(token):
    token = token.strip()
    if "://" not in token:
        if not token or "/" in token or any(char.isspace() for char in token):
            raise ValueError("Invalid Bark device key")
        return "https://api.day.app/push", token

    url = urlsplit(token)
    if (url.scheme not in ("http", "https") or not url.hostname or url.username is not None
            or any(char.isspace() for char in url.netloc)):
        raise ValueError("Invalid Bark server URL")
    key = unquote(url.path[1:].split("/", 1)[0])
    if not key:
        raise ValueError("Missing Bark device key")
    return f"{url.scheme}://{url.netloc}/push", key


def validate_token(provider, token):
    if not token or len(token) > 4096:
        raise ValueError("Missing or oversized token")
    if provider == "bark":
        bark_target(token)
    elif any(char.isspace() for char in token):
        raise ValueError("Expected one token")


def send(provider, token, title, body, *, diagnostics=False):
    # Also keep an accidentally pasted provider token out of the visible message.
    title, body = title.replace(token, "[已隐藏]"), body.replace(token, "[已隐藏]")
    if provider == "bark":
        try:
            url, key = bark_target(token)
        except ValueError:
            LOG.warning("Invalid Bark token")
            return False
        if key != token:
            title, body = title.replace(key, "[已隐藏]"), body.replace(key, "[已隐藏]")
        data = json.dumps({"device_key": key, "title": title, "body": body,
                           "group": "T3 Code"}, ensure_ascii=False).encode()
        content_type, success_code = "application/json", 200
    elif provider == "pushplus":
        url = "https://www.pushplus.plus/send"
        data = json.dumps({"token": token, "title": title, "content": body,
                           "template": "txt"}, ensure_ascii=False).encode()
        content_type, success_code = "application/json", "200"
    else:
        key = quote(token, safe="")
        sc3 = re.match(r"sctp([0-9]+)t.+", token)
        url = (f"https://{sc3[1]}.push.ft07.com/send/{key}.send" if sc3
               else f"https://sctapi.ftqq.com/{key}.send")
        data = urlencode({"title": title, "desp": body}).encode()
        content_type, success_code = "application/x-www-form-urlencoded", "0"
    try:
        request = Request(url, data, {"Content-Type": content_type}, method="POST")
        with build_opener(NoRedirect()).open(request, timeout=8) as response:
            if provider == "bark" and response.status != 200:
                LOG.warning("Provider HTTP status %d", response.status)
                return False
            result = json.loads(response.read(65537))
            if isinstance(result, dict):
                code = result.get("code")
                if (code if provider == "bark" else str(code)) == success_code:
                    return True
                if diagnostics and provider == "pushplus" and str(code) == "905":
                    print("PushPlus returned code 905. Complete real-name verification "
                          "in your PushPlus account and try again.", file=sys.stderr)
            LOG.warning("Provider rejected the notification")
    except HTTPError as error:
        error.close()
        LOG.warning("Provider HTTP status %d", error.code)
    except (URLError, OSError, ValueError, http.client.HTTPException) as error:
        LOG.warning("Provider connection or response failed")
        reason = error.reason if isinstance(error, URLError) else error
        if diagnostics and provider == "bark" and isinstance(reason, (TimeoutError, socket.timeout)):
            print("Bark connection timed out. If you use Clash Verge in TUN mode, "
                  "try the rule DOMAIN,api.day.app,DIRECT. For a self-hosted server, "
                  "use its hostname.", file=sys.stderr)
    return False


def deliver(state, now):
    sent = 0
    # Commit a short lease before HTTP to prevent concurrent invocations from double-sending.
    for _ in range(10):
        with notifier_lock():
            config = load_config()
            if not config["enabled"] or not config["token"]:
                break
            with state:
                state.execute("BEGIN IMMEDIATE")
                expired = state.execute("DELETE FROM queue WHERE expires_at <= ?", (now,)).rowcount
                if expired:
                    LOG.info("Expired %d queued notification(s)", expired)
                row = state.execute("""
                    SELECT key, title, body, attempts FROM queue WHERE due_at <= ?
                    ORDER BY due_at, rowid LIMIT 1
                """, (now,)).fetchone()
                if row is None:
                    break
                key, title, body, attempts = row
                state.execute("UPDATE queue SET due_at = ? WHERE key = ?", (now + 120, key))
            accepted = send(config["provider"], config["token"], title, body)
            with state:
                if accepted:
                    state.execute("DELETE FROM queue WHERE key = ?", (key,))
                    sent += 1
                else:
                    delay = min(300, 5 * 2 ** min(attempts, 6))
                    state.execute("UPDATE queue SET attempts = ?, due_at = ? WHERE key = ?",
                                  (attempts + 1, now + delay, key))
        if not accepted:
            break
    return sent


def launchctl(*arguments):
    return subprocess.run(["/bin/launchctl", *arguments], capture_output=True, text=True)


def launch_agent(action):
    domain = f"gui/{os.getuid()}"
    target = f"{domain}/{LABEL}"
    service = launchctl("print", target)
    loaded = service.returncode == 0
    if action == "status":
        pid = re.search(r"^\tpid = (\d+)$", service.stdout, re.MULTILINE) if loaded else None
        status = "loaded" if loaded else "unloaded"
        if pid:
            status += f" (PID {pid[1]})"
        print(f"LaunchAgent {status}")
        return 0
    if action == "uninstall":
        if loaded and launchctl("bootout", target).returncode:
            print("Could not unload the LaunchAgent.", file=sys.stderr)
            return 1
        PLIST.unlink(missing_ok=True)
        print("LaunchAgent removed.")
        return 0

    # Record the interpreter running this command so launchd does not depend on shell PATH.
    PLIST.parent.mkdir(parents=True, exist_ok=True)
    data = plistlib.dumps({
        "Label": LABEL,
        "ProgramArguments": [os.path.abspath(sys.executable), str(DIRECTORY / "notifier.py"), "--run"],
        "RunAtLoad": True,
        "KeepAlive": True,
        "ThrottleInterval": 10,
    })
    if not loaded or not PLIST.exists() or PLIST.read_bytes() != data:
        if loaded and launchctl("bootout", target).returncode:
            print("Could not reload the LaunchAgent.", file=sys.stderr)
            return 1
        atomic_write(PLIST, data)
        if launchctl("bootstrap", domain, str(PLIST)).returncode:
            print("Could not load the LaunchAgent in the current GUI session.", file=sys.stderr)
            return 1
    print("LaunchAgent loaded.")
    return 0


def show_status(config):
    print(f"Enabled: {str(config['enabled']).lower()}")
    print(f"Provider {config['provider']}, token {'set' if config['token'] else 'unset'}")
    return launch_agent("status")


def set_enabled(config, action):
    enabled = not config["enabled"] if action == "toggle" else action == "enable"
    if not enabled or not config["enabled"]:
        updated = {**config, "enabled": enabled}
        with closing(open_state(False)) as state:
            with state:
                pause_notifications(state)
                if not enabled:
                    save_config(updated)
            if enabled:
                # Publish the switch first so the snapshot covers the entire pause.
                # The marker keeps delivery paused until that baseline commits.
                save_config(updated)
                try:
                    if SOURCE.is_file():
                        poll(state, SOURCE, time.time())
                except (OSError, sqlite3.Error, ValueError):
                    save_config(config)
                    raise
    print(f"Enabled: {str(enabled).lower()}")
    return 0


def test_notification(config, dry_run=False):
    title, body = message("测试通知", "T3 Code 通知测试", datetime.now().astimezone().isoformat())
    if dry_run:
        print(title, body, sep="\n")
        return 0
    if not config["enabled"]:
        print("Notifications are disabled. Run --enable before sending a test.", file=sys.stderr)
        return 1
    accepted = send(config["provider"], config["token"], title, body, diagnostics=True)
    print("Provider accepted the test notification." if accepted else "Test notification failed.")
    return 0 if accepted else 1


def setup():
    with notifier_lock():
        config = load_config() if CONFIG.exists() else DEFAULTS.copy()
    default = config["provider"] if config["token"] else "bark"
    print("T3 Code Notifier setup")
    try:
        while True:
            provider = input(f"Provider (bark / pushplus / serverchan) [{default}]: ").strip().lower() or default
            if provider in PROVIDERS:
                break
            print("Choose bark, pushplus, or serverchan.")

        previous_token = config["token"] if provider == config["provider"] else ""
        credential = "Bark push URL or device key" if provider == "bark" else f"{provider} token"
        keep = " (Enter to keep the saved credential)" if previous_token else ""
        while True:
            with warnings.catch_warnings():
                warnings.simplefilter("error", getpass.GetPassWarning)
                token = getpass.getpass(f"{credential}{keep}: ").strip() or previous_token
            try:
                validate_token(provider, token)
            except ValueError:
                print(f"Enter a valid {credential}.")
            else:
                break
    except (EOFError, getpass.GetPassWarning):
        print("Run --setup from an interactive terminal for hidden credential entry.", file=sys.stderr)
        return 1

    with notifier_lock():
        config = load_config() if CONFIG.exists() else DEFAULTS.copy()
        updated = {**config, "provider": provider, "token": token}
        if updated["enabled"]:
            print(f"Sending a test notification through {provider}.")
        if test_notification(updated):
            if updated["enabled"]:
                print("Check the credential and network connection, then run --setup again.", file=sys.stderr)
            return 1
        if updated != config:
            save_config(updated)

    print("Installing the macOS LaunchAgent.")
    installed = launch_agent("install")
    status = show_status(updated)
    return installed or status


def run(args):
    if args.uninstall:
        return launch_agent("uninstall")
    if args.setup:
        return setup()
    if args.set_token_file is not None:
        if args.set_token_file == "-":
            token = sys.stdin.read(4097).strip()
        else:
            with Path(args.set_token_file).expanduser().open() as file:
                token = file.read(4097).strip()
    with notifier_lock():
        config = load_config()
        if args.switch:
            return set_enabled(config, args.switch)
        if args.set_provider:
            if config["provider"] != args.set_provider:
                config.update(provider=args.set_provider, token="")
                save_config(config)
            print(f"Provider set to {config['provider']}.")
            return 0
        if args.set_token_file is not None:
            try:
                validate_token(config["provider"], token)
            except ValueError:
                expected = "a Bark device key or URL" if config["provider"] == "bark" else "a single token"
                print(f"Expected {expected}.", file=sys.stderr)
                return 1
            config["token"] = token
            save_config(config)
            print("Token saved.")
            return 0
        if args.status:
            return show_status(config)
        if not args.dry_run and not config["token"] and (config["enabled"] or args.install):
            print("Run --setup to configure a provider token.", file=sys.stderr)
            return 1
        if args.install:
            return launch_agent("install")
        if args.test:
            return test_notification(config, args.dry_run)
        state = open_state(args.dry_run)

    with closing(state):
        return monitor(state, args, config["poll_interval_seconds"])


def monitor(state, args, interval):
    while True:
        try:
            with notifier_lock():
                config = load_config()
                interval = config["poll_interval_seconds"]
                now = time.time()
                baseline, queued = poll(state, SOURCE, now, enabled=config["enabled"])
            if args.dry_run:
                print(f"Dry run. {'Initial baseline. ' if baseline else ''}{queued} new notification(s).")
                return 0
            sent = deliver(state, now) if config["enabled"] and config["token"] else 0
            if baseline or queued or sent or args.once:
                summary = f"{'Initial baseline. ' if baseline else ''}{queued} queued, {sent} accepted."
                LOG.info(summary)
                if args.once:
                    print(summary)
            if args.once:
                return 0
        except (OSError, sqlite3.Error, ValueError, OverflowError) as error:
            LOG.warning("Poll failed (%s)", type(error).__name__)
            if args.once or args.dry_run:
                print("Could not read configuration or reconcile the T3 database.", file=sys.stderr)
                return 1
        time.sleep(interval)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    actions = parser.add_mutually_exclusive_group()
    for action, help_text in (
        ("setup", "configure a provider, send a test notification, and install the LaunchAgent"),
        ("run", "poll continuously in the foreground"),
        ("once", "poll once"),
        ("test", "send a test notification"),
        ("install", "install and start the macOS LaunchAgent"),
        ("uninstall", "remove the macOS LaunchAgent"),
        ("status", "show whether notifications are enabled, the provider, and LaunchAgent status"),
    ):
        actions.add_argument("--" + action, action="store_true", help=help_text)
    actions.add_argument("--enable", "--on", dest="switch", action="store_const", const="enable",
                         help="enable notifications for new events")
    actions.add_argument("--disable", "--off", dest="switch", action="store_const", const="disable",
                         help="skip notifications until enabled again")
    actions.add_argument("--toggle", dest="switch", action="store_const", const="toggle",
                         help="switch notifications on or off")
    actions.add_argument("--set-provider", choices=PROVIDERS, help="select a provider without interactive setup")
    actions.add_argument("--set-token-file", metavar="FILE", help="read a token from FILE or - for stdin")
    parser.add_argument("--dry-run", action="store_true", help="preview one poll or a test without sending")
    args = parser.parse_args()
    if args.dry_run and (args.run or args.install or args.uninstall or args.setup
                         or args.status or args.switch or args.set_provider or args.set_token_file is not None):
        parser.error("--dry-run can be used with --once or --test")
    if not any(vars(args).values()):
        parser.error("choose an action")

    os.umask(0o077)
    try:
        DIRECTORY.mkdir(parents=True, exist_ok=True, mode=0o700)
        handler = RotatingFileHandler(DIRECTORY / "notifier.log", maxBytes=128 * 1024,
                                      backupCount=2, encoding="utf-8")
        handler.setFormatter(logging.Formatter("%(asctime)s %(levelname)s %(message)s"))
        LOG.addHandler(handler)
        LOG.setLevel(logging.INFO)
        return run(args)
    except (OSError, sqlite3.Error, ValueError, OverflowError) as error:
        LOG.error("Command failed (%s)", type(error).__name__)
        print("Notifier command failed. Check config.json, file access, and notifier.log.", file=sys.stderr)
        return 1
    except KeyboardInterrupt:
        return 130


if __name__ == "__main__":
    sys.exit(main())
