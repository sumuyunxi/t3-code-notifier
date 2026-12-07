import json
import os
from contextlib import closing, redirect_stderr, redirect_stdout
from datetime import datetime, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from io import StringIO
from pathlib import Path
import plistlib
import socket
import sqlite3
import subprocess
from tempfile import TemporaryDirectory
from threading import Thread
import unittest
from unittest.mock import Mock, patch
from urllib.error import URLError
from urllib.parse import parse_qs, urlsplit
from urllib.request import ProxyHandler, Request, build_opener
import warnings

import notifier as n


WHEN = "2026-12-03T01:02:03.000Z"
P = n.PROJECTION


class ProjectionTest(unittest.TestCase):
    def setUp(self):
        self.directory = TemporaryDirectory()
        self.addCleanup(self.directory.cleanup)
        directory = Path(self.directory.name)
        self.source = directory / "t3 state.sqlite"
        paths = patch.multiple(n, DIRECTORY=directory, CONFIG=directory / "config.json",
                               SOURCE=self.source, STATE=directory / "notifier-state.sqlite")
        paths.start()
        self.addCleanup(paths.stop)
        self.db = sqlite3.connect(self.source)
        self.addCleanup(self.db.close)
        self.db.executescript(f"""
          PRAGMA journal_mode = WAL;
          CREATE TABLE orchestration_events (
            sequence INTEGER PRIMARY KEY AUTOINCREMENT, aggregate_kind, stream_id, event_type
          );
          CREATE TABLE {P}threads (thread_id PRIMARY KEY, title, deleted_at, payload_json);
          CREATE TABLE {P}runs (
            run_id PRIMARY KEY, thread_id, status, requested_at, completed_at, ordinal, payload_json
          );
          CREATE TABLE {P}subagents (
            thread_id, child_thread_id, status, completion_delivery_state
          );
          CREATE TABLE {P}provider_threads (thread_id, payload_json);
          CREATE TABLE {P}runtime_requests (
            runtime_request_id PRIMARY KEY, thread_id, kind, status, created_at, payload_json
          );
          CREATE TABLE {P}turn_items (
            turn_item_id PRIMARY KEY, thread_id, type, status, updated_at, payload_json
          );
          CREATE TABLE orchestration_v2_effect_outbox (thread_id, effect_type, status);
        """)
        self.state = n.open_state(False)
        self.addCleanup(self.state.close)

    def thread(self, thread_id, **metadata):
        self.db.execute(f"INSERT INTO {P}threads VALUES (?, ?, NULL, ?)",
                        (thread_id, thread_id, json.dumps(metadata)))
        self.event(thread_id, "thread.created")

    def run_row(self, thread_id, status, run_id=None, ordinal=1, payload=None):
        self.db.execute(f"INSERT OR REPLACE INTO {P}runs VALUES (?, ?, ?, ?, ?, ?, ?)",
                        (run_id or thread_id, thread_id, status, WHEN,
                         WHEN if status in ("completed", "failed") else None, ordinal,
                         json.dumps(payload or {})))
        self.event(thread_id, "run.updated")

    def request(self, thread_id, request_id, kind, status="pending"):
        self.db.execute(f"INSERT OR REPLACE INTO {P}runtime_requests VALUES (?, ?, ?, ?, ?, ?)",
                        (request_id, thread_id, kind, status, WHEN, '{"value":"NEVER_READ_THIS"}'))
        self.event(thread_id, "runtime-request.updated")

    def item(self, thread_id, item_id, kind, status):
        self.db.execute(f"INSERT INTO {P}turn_items VALUES (?, ?, ?, ?, ?, ?)",
                        (item_id, thread_id, kind, status, WHEN, '{"value":"NEVER_READ_THIS"}'))
        self.event(thread_id, "turn-item.updated")

    def event(self, thread_id, kind):
        self.db.execute("INSERT INTO orchestration_events VALUES (NULL, 'thread', ?, ?)",
                        (thread_id, kind))

    def poll(self, now):
        self.db.commit()
        return n.poll(self.state, self.source, now)

    def queued(self):
        return self.state.execute("SELECT key, title, body FROM queue ORDER BY key").fetchall()

    def cli(self, *args):
        with patch.object(n.sys, "argv", ["notifier.py", *args]), patch.object(n.os, "umask"), \
                patch.object(n, "RotatingFileHandler"), patch.object(n, "LOG"), redirect_stdout(StringIO()):
            return n.main()

    def notification_events(self, label):
        self.thread(label)
        self.run_row(label, "failed", f"{label}-failure")
        self.run_row(label, "completed", label, ordinal=2)
        self.request(label, f"{label}-approval", "permission")
        self.request(label, f"{label}-input", "user_input")
        self.item(label, f"{label}-secret", "secret_request", "waiting")
        self.db.commit()
        return {f"failed:{label}-failure", f"completed:{label}", f"request:{label}-approval",
                f"request:{label}-input", f"item:{label}-secret"}

    def test_resume_skips_all_event_kinds_when_daemon_missed_pause(self):
        n.save_config({**n.DEFAULTS, "token": "fake-key"})
        self.poll(100)
        with patch.object(n, "send", return_value=True) as send:
            self.assertEqual(self.cli("--off"), 0)
            skipped = self.notification_events("paused")
            self.assertEqual(self.cli("--on"), 0)
            self.assertEqual(self.cli("--once"), 0)
            send.assert_not_called()
            self.assertEqual(self.queued(), [])
            self.assertEqual({row[0] for row in self.state.execute("SELECT key FROM seen")}, skipped)

            fresh = self.notification_events("fresh")
            now = self.state.execute("SELECT reconciled_at FROM scan").fetchone()[0] + 1
            self.assertEqual(self.poll(now), (False, 4))
            self.assertEqual(self.poll(now + n.SETTLE_SECONDS), (False, 1))
            self.assertEqual({row[0] for row in self.queued()}, fresh)
            self.assertEqual(n.deliver(self.state, now + n.SETTLE_SECONDS), 5)
            self.assertEqual(send.call_count, 5)
            self.assertEqual(self.queued(), [])

    def test_running_daemon_reloads_config_and_baselines_both_transitions(self):
        config = {**n.DEFAULTS, "token": "fake-key"}
        n.save_config(config)
        clock = 100

        def after_poll(interval):
            nonlocal clock
            self.assertEqual(self.queued(), [])
            if clock < 109:
                send.assert_not_called()
            if clock == 100:
                n.save_config({**config, "enabled": False})
                self.notification_events("paused")
            elif clock == 103:
                self.assertEqual(self.state.execute("SELECT sequence FROM scan").fetchone(), (6,))
                self.assertEqual(self.state.execute("SELECT count(*) FROM seen").fetchone(), (5,))
                self.notification_events("between-polls")
                n.save_config(config)
            elif clock == 106:
                self.assertEqual(self.state.execute("SELECT count(*) FROM seen").fetchone(), (10,))
                self.notification_events("fresh")
            elif clock == 109:
                self.assertEqual(send.call_count, 4)
            else:
                self.assertEqual(send.call_count, 5)
                self.assertTrue(all(args[2].endswith(" - fresh") for args, _ in send.call_args_list))
                raise KeyboardInterrupt
            clock += interval

        with patch.object(n, "send", return_value=True) as send, \
                patch.object(n.time, "time", side_effect=lambda: clock), \
                patch.object(n.time, "sleep", side_effect=after_poll):
            self.assertEqual(self.cli("--run"), 130)

    def test_disable_cancels_retry_and_debounced_completion(self):
        n.save_config({**n.DEFAULTS, "token": "fake-key"})
        self.poll(100)
        self.thread("main")
        self.run_row("main", "failed", "retry")
        self.run_row("main", "completed", "settling", ordinal=2)
        self.assertEqual(self.poll(101), (False, 1))
        with patch.object(n, "send", return_value=False) as send:
            self.assertEqual(n.deliver(self.state, 101), 0)
            self.assertEqual(self.state.execute("SELECT attempts FROM queue").fetchone(), (1,))
            self.assertEqual(self.state.execute("SELECT run_id FROM settling").fetchone(), ("settling",))
            send.reset_mock()

            self.assertEqual(self.cli("--disable"), 0)
            self.assertEqual(self.queued(), [])
            self.assertIsNone(self.state.execute("SELECT 1 FROM settling").fetchone())
            self.assertEqual(n.deliver(self.state, 106), 0)
            self.assertEqual(self.cli("--once"), 0)
            self.assertEqual(self.cli("--enable"), 0)
            self.event("main", "run.updated")
            self.db.commit()
            self.assertEqual(self.cli("--once"), 0)
            self.assertEqual(self.queued(), [])
            self.assertIsNone(self.state.execute("SELECT 1 FROM settling").fetchone())
            send.assert_not_called()

    def test_failed_resume_keeps_switch_off_until_baseline_succeeds(self):
        bad_source = self.source.with_name("invalid.sqlite")
        bad_source.write_bytes(b"invalid SQLite data")
        n.save_config({**n.DEFAULTS, "token": "fake-key"})
        self.poll(100)
        self.assertEqual(self.cli("--disable"), 0)
        skipped = self.notification_events("paused")
        with patch.object(n, "SOURCE", bad_source), redirect_stderr(StringIO()):
            self.assertEqual(self.cli("--enable"), 1)
        self.assertFalse(n.load_config()["enabled"])
        self.assertEqual(self.state.execute("SELECT id FROM paused").fetchone(), (1,))

        self.assertEqual(self.cli("--enable"), 0)
        self.assertTrue(n.load_config()["enabled"])
        self.assertEqual({row[0] for row in self.state.execute("SELECT key FROM seen")}, skipped)
        self.assertEqual(self.queued(), [])

    def test_live_wal_source_is_read_only(self):
        with closing(n.readonly(self.source)) as db:
            with self.assertRaises(sqlite3.OperationalError):
                db.execute(f"DELETE FROM {P}threads")

    def test_first_run_baselines_history_and_keeps_inflight_run(self):
        self.thread("main")
        self.run_row("main", "completed", "old-finished")
        self.run_row("main", "failed", "old-failed")
        self.run_row("main", "running", "active", ordinal=2)
        self.request("main", "old-approval", "permission")
        self.request("main", "old-input", "user_input")
        self.item("main", "old-secret", "secret_request", "waiting")
        self.item("main", "old-link", "link_request", "pending")
        self.assertEqual(self.poll(100), (True, 0))
        self.assertEqual(self.state.execute("SELECT sequence FROM scan").fetchone()[0], 8)
        self.assertEqual(self.state.execute("SELECT count(*) FROM seen").fetchone()[0], 6)
        self.assertEqual(self.poll(131), (False, 0))
        self.run_row("main", "completed", "active", ordinal=2)
        self.assertEqual(self.poll(132), (False, 0))
        self.assertEqual(self.poll(135), (False, 1))
        self.assertEqual([row[0] for row in self.queued()], ["completed:active"])

    def test_main_fork_and_excluded_threads(self):
        self.poll(100)
        self.thread("main")
        self.thread("fork", lineage={"relationshipToParent": "fork"})
        self.thread("empty-delegation", delegatedFrom={})
        self.thread("side-chat", lineage={"relationshipToParent": "fork", "sideChat": True})
        self.thread("lineage-child", lineage={"relationshipToParent": "subagent"})
        self.thread("indexed-child")
        self.thread("delegated", delegatedFrom={"environmentId": "elsewhere"})
        self.thread("unrecognized", lineage={"relationshipToParent": "future-internal-kind"})
        self.db.execute(f"INSERT INTO {P}subagents VALUES ('main', 'indexed-child', 'completed', NULL)")
        for thread in ("main", "fork", "empty-delegation", "side-chat", "lineage-child",
                       "indexed-child", "delegated", "unrecognized"):
            self.run_row(thread, "failed")
            self.request(thread, thread, "command")
        self.assertEqual(self.poll(101), (False, 6))
        self.assertEqual({row[0].split(":")[1] for row in self.queued()}, {"main", "fork", "empty-delegation"})

    def test_completion_waits_for_subagent_delivery_and_final_result(self):
        self.poll(100)
        self.thread("main")
        self.run_row("main", "completed", "initial")
        self.db.execute(f"INSERT INTO {P}subagents VALUES ('main', NULL, 'running', NULL)")
        self.assertEqual(self.poll(101), (False, 0))

        for delivery in ("pending", "claimed"):
            self.db.execute(f"UPDATE {P}subagents SET status='completed', completion_delivery_state=?",
                            (delivery,))
            self.event("main", "subagent.updated")
            self.assertEqual(self.poll(102), (False, 0))
            self.assertEqual(self.state.execute("SELECT count(*) FROM settling").fetchone()[0], 0)

        self.db.execute(f"UPDATE {P}subagents SET completion_delivery_state='delivered'")
        self.event("main", "subagent.updated")
        self.assertEqual(self.poll(104), (False, 0))
        self.run_row("main", "running", "continuation", ordinal=2)
        self.assertEqual(self.poll(107), (False, 0))
        self.run_row("main", "completed", "continuation", ordinal=2)
        self.assertEqual(self.poll(108), (False, 0))
        self.assertEqual(self.poll(111), (False, 1))
        self.event("main", "run.updated")
        self.assertEqual(self.poll(118), (False, 0))
        self.assertEqual([row[0] for row in self.queued()], ["completed:continuation"])

    def test_all_persisted_completion_blockers(self):
        self.poll(100)
        self.thread("main")
        self.run_row("main", "completed", "result")
        self.run_row("main", "queued", "queued", ordinal=2)
        self.db.commit()
        self.assertTrue(n.completion_blocked(self.db, "main"))
        self.db.execute(f"DELETE FROM {P}runs WHERE run_id = 'queued'")
        self.db.execute(f"INSERT INTO {P}provider_threads VALUES ('main', '{{}}')")
        for task in ({"kind": "subagent"}, {"kind": "background_task"}, {"kind": "command", "awaited": True}):
            with self.subTest(task=task):
                self.db.execute(f"UPDATE {P}provider_threads SET payload_json = ?",
                                (json.dumps({"pendingBackgroundTasks": [task]}),))
                self.assertTrue(n.completion_blocked(self.db, "main"))
        self.db.execute(f"""UPDATE {P}provider_threads
                          SET payload_json = '{{"pendingBackgroundTasks":[{{"kind":"command"}}]}}'""")
        self.assertFalse(n.completion_blocked(self.db, "main"))
        self.db.execute("INSERT INTO orchestration_v2_effect_outbox VALUES ('main', 'provider-turn.start', 'pending')")
        self.assertTrue(n.completion_blocked(self.db, "main"))
        self.db.execute("UPDATE orchestration_v2_effect_outbox SET status = 'succeeded'")
        self.run_row("main", "completed", "result", payload={"delegatedCompletion": {"delivery": {}}})
        self.assertTrue(n.completion_blocked(self.db, "main"))
        self.run_row("main", "completed", "result")
        self.assertFalse(n.completion_blocked(self.db, "main"))

    def test_failure_approvals_and_input_dedup_without_reading_request_payloads(self):
        self.poll(100)
        self.thread("main")
        self.run_row("main", "failed")
        self.db.execute(f"INSERT INTO {P}subagents VALUES ('main', NULL, 'waiting', NULL)")
        for kind in ("command", "file-read", "file-change", "permission", "mcp-elicitation",
                     "user_input", "other"):
            self.request("main", kind, kind)
        self.request("main", "finished", "command", "resolved")
        self.item("main", "secret", "secret_request", "waiting")
        self.item("main", "link", "link_request", "pending")
        self.item("main", "saved", "secret_request", "completed")
        self.item("main", "other", "dynamic_tool", "waiting")

        def guarded_readonly(path):
            db = real_readonly(path)
            protected = (P + "runtime_requests", P + "turn_items")
            db.set_authorizer(lambda op, table, column, *_:
                              sqlite3.SQLITE_DENY if op == sqlite3.SQLITE_READ
                              and table in protected and column == "payload_json" else sqlite3.SQLITE_OK)
            return db

        real_readonly = n.readonly
        with patch.object(n, "readonly", guarded_readonly):
            self.assertEqual(self.poll(101), (False, 9))
            self.event("main", "turn-item.updated")
            self.assertEqual(self.poll(102), (False, 0))
            self.assertEqual(self.poll(131), (False, 0))

        messages = {key: title for key, title, _ in self.queued()}
        self.assertEqual(messages["failed:main"], "T3 Code：运行失败 - main")
        for key in ("request:command", "request:file-read", "request:file-change",
                    "request:permission", "request:mcp-elicitation"):
            self.assertEqual(messages[key], "T3 Code：等你审批 - main")
        for key in ("request:user_input", "item:secret", "item:link"):
            self.assertEqual(messages[key], "T3 Code：等你回答或填密钥 - main")

    def test_run_statuses_are_deduplicated_independently(self):
        self.poll(100)
        self.thread("main")
        self.run_row("main", "failed")
        self.assertEqual(self.poll(101), (False, 1))
        self.run_row("main", "completed")
        self.assertEqual(self.poll(102), (False, 0))
        self.assertEqual(self.poll(105), (False, 1))
        self.assertEqual([row[0] for row in self.queued()], ["completed:main", "failed:main"])

    def test_periodic_reconciliation_recovers_projection_only_updates(self):
        self.thread("main")
        self.poll(100)
        self.db.execute(f"INSERT INTO {P}runtime_requests VALUES ('missed', 'main', 'permission', 'pending', ?, NULL)",
                        (WHEN,))
        self.assertEqual(self.poll(101), (False, 0))
        self.assertEqual(self.poll(130), (False, 1))
        self.assertEqual(self.poll(160), (False, 0))

    def test_message_exactly_contains_status_title_time(self):
        clock = datetime(2026, 12, 3, 1, 2, 3, tzinfo=timezone.utc).astimezone().strftime("%Y-%m-%d %H:%M:%S")
        for status in (n.COMPLETED, n.FAILED, n.APPROVAL, n.INPUT):
            with self.subTest(status=status):
                self.assertEqual(n.message(status, "实际\n对话", WHEN), (
                    f"T3 Code：{status} - 实际 对话",
                    f"状态：{status}\n对话：实际 对话\n时间：{clock}",
                ))


class DeliveryTest(unittest.TestCase):
    def setUp(self):
        directory = TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        path = Path(directory.name)
        paths = patch.multiple(n, DIRECTORY=path, CONFIG=path / "config.json", STATE=path / "state.sqlite")
        paths.start()
        self.addCleanup(paths.stop)
        self.requests = []
        self.responses = []
        self.urls = []
        requests, responses = self.requests, self.responses

        class MockProvider(BaseHTTPRequestHandler):
            def do_POST(handler):
                requests.append((handler.path, handler.headers["Content-Type"],
                                 handler.rfile.read(int(handler.headers["Content-Length"]))))
                status, document = responses.pop(0)
                handler.send_response(status)
                if status == 307:
                    handler.send_header("Location", "/unexpected-redirect")
                handler.send_header("Content-Type", "application/json")
                handler.end_headers()
                handler.wfile.write(json.dumps(document).encode())

            def log_message(self, *args):
                return

        self.server = ThreadingHTTPServer(("127.0.0.1", 0), MockProvider)
        worker = Thread(target=self.server.serve_forever, kwargs={"poll_interval": 0.01}, daemon=True)
        worker.start()
        self.addCleanup(worker.join)
        self.addCleanup(self.server.server_close)
        self.addCleanup(self.server.shutdown)
        test = self

        class ToLocalServer:
            def __init__(self, redirect):
                self.opener = build_opener(ProxyHandler({}), redirect)

            def open(self, request, timeout):
                test.urls.append(request.full_url)
                url = f"http://127.0.0.1:{test.server.server_port}" + urlsplit(request.full_url).path
                local = Request(url, request.data, dict(request.header_items()), method=request.get_method())
                return self.opener.open(local, timeout=timeout)

        patcher = patch.object(n, "build_opener", ToLocalServer)
        patcher.start()
        self.addCleanup(patcher.stop)

    def test_pushplus_turbo_and_serverchan3_post(self):
        title, body = n.message(n.COMPLETED, "方案", WHEN)
        cases = [
            ("pushplus", "fake-pushplus", 200, "https://www.pushplus.plus/send"),
            ("serverchan", "SCTFakeTurbo", 0, "https://sctapi.ftqq.com/SCTFakeTurbo.send"),
            ("serverchan", "sctp42tFakeSC3", "0", "https://42.push.ft07.com/send/sctp42tFakeSC3.send"),
        ]
        for provider, token, code, url in cases:
            with self.subTest(provider=provider, url=url):
                self.responses.append((200, {"code": code}))
                self.assertTrue(n.send(provider, token, title, body))
                self.assertEqual(self.urls[-1], url)
                path, content_type, data = self.requests[-1]
                self.assertEqual(path, urlsplit(url).path)
                if provider == "pushplus":
                    self.assertEqual(content_type, "application/json")
                    self.assertEqual(json.loads(data), {"token": token, "title": title,
                                                       "content": body, "template": "txt"})
                else:
                    self.assertEqual(content_type, "application/x-www-form-urlencoded")
                    self.assertEqual(parse_qs(data.decode()), {"title": [title], "desp": [body]})

    def test_bark_posts_device_key_and_existing_message_format(self):
        title, body = n.message(n.COMPLETED, "方案", WHEN)
        cases = (
            ("bare key", "fake-bark-key", "https://api.day.app/push", "fake-bark-key"),
            ("official URL", "https://api.day.app/fake-bark-key/", "https://api.day.app/push", "fake-bark-key"),
            ("app example", "https://api.day.app/fake-bark-key/这里改成你自己的推送内容",
             "https://api.day.app/push", "fake-bark-key"),
            ("self-hosted", "https://custom.example.com:8443/fake%2Fbark%2Bkey/标题/内容?group=example",
             "https://custom.example.com:8443/push", "fake/bark+key"),
        )
        for name, token, endpoint, key in cases:
            with self.subTest(name=name):
                self.responses.append((200, {"code": 200}))
                self.assertTrue(n.send("bark", token, title, body))
                self.assertEqual(self.urls[-1], endpoint)
                path, content_type, data = self.requests[-1]
                self.assertEqual(path, "/push")
                self.assertEqual(content_type, "application/json")
                self.assertEqual(json.loads(data), {"device_key": key, "title": title,
                                                   "body": body, "group": "T3 Code"})

    def test_bark_retries_until_http_and_response_code_are_200(self):
        key = "fake-bark-private-key"
        token = f"https://custom.example.com/{key}/示例"
        n.save_config({"provider": "bark", "token": token})
        self.responses.extend([
            (503, {"message": token}),
            (201, {"code": 200}),
            (200, {"code": 400, "message": key}),
            (200, {"code": "200"}),
            (200, {"code": 200}),
        ])
        with closing(n.open_state(True)) as state, self.assertLogs(n.LOG, level="WARNING") as logs:
            with state:
                n.enqueue(state, "run:bark-retry", n.FAILED, "重试", WHEN, 100)
            schedule = ((100, 105), (105, 115), (115, 135), (135, 175))
            for attempts, (now, due_at) in enumerate(schedule, 1):
                self.assertEqual(n.deliver(state, now), 0)
                self.assertEqual(state.execute("SELECT attempts, due_at FROM queue").fetchall(),
                                 [(attempts, due_at)])
                self.assertEqual(n.deliver(state, due_at - 1), 0)
                self.assertEqual(len(self.requests), attempts)
            self.assertEqual(n.deliver(state, 175), 1)
            self.assertEqual(state.execute("SELECT * FROM queue").fetchall(), [])
            self.assertEqual(len(self.requests), 5)

        warnings = "\n".join(logs.output)
        self.assertIn("Provider HTTP status 503", warnings)
        self.assertIn("Provider HTTP status 201", warnings)
        self.assertNotIn(key, warnings)
        self.assertNotIn(token, warnings)

    def test_bark_invalid_url_is_rejected_without_logging_token(self):
        token = "https://[fake-bark-private-key/示例"
        with self.assertLogs(n.LOG, level="WARNING") as logs:
            self.assertFalse(n.send("bark", token, "title", "body"))
        self.assertEqual(self.urls, [])
        self.assertNotIn("fake-bark-private-key", "\n".join(logs.output))
        self.assertNotIn(token, "\n".join(logs.output))

    def test_retry_backoff_acceptance_expiry_and_log_redaction(self):
        config = {"provider": "serverchan", "token": "SCTFakePrivateKey"}
        n.save_config(config)
        with closing(n.open_state(True)) as state, self.assertLogs(n.LOG, level="INFO") as logs:
            with state:
                n.enqueue(state, "run:retry", n.FAILED, "重试", WHEN, 100)
                n.enqueue(state, "run:stale", n.FAILED, "过期", WHEN, 1 - n.MAX_AGE)
            self.responses.extend([(503, {}), (200, {"code": 1, "message": config["token"]}), (200, {"code": 0})])
            self.assertEqual(n.deliver(state, 100), 0)
            self.assertEqual(state.execute("SELECT attempts, due_at FROM queue").fetchall(), [(1, 105)])
            self.assertEqual(n.deliver(state, 104), 0)
            self.assertEqual(n.deliver(state, 105), 0)
            self.assertEqual(state.execute("SELECT attempts, due_at FROM queue").fetchall(), [(2, 115)])
            self.assertEqual(n.deliver(state, 115), 1)
            self.assertEqual(state.execute("SELECT * FROM queue").fetchall(), [])
            self.assertEqual(len(self.requests), 3)
            self.assertNotIn(config["token"], "\n".join(logs.output))
            self.assertIn("Expired 1 queued notification(s)", "\n".join(logs.output))
            with state:
                self.assertEqual(n.enqueue(state, "run:retry", n.FAILED, "重试", WHEN, 115), 0)

    def test_redirect_does_not_forward_credentials(self):
        for provider in ("pushplus", "bark"):
            with self.subTest(provider=provider):
                self.responses.append((307, {}))
                with self.assertLogs(n.LOG, level="WARNING"):
                    self.assertFalse(n.send(provider, "fake-secret", "title", "body"))
        self.assertEqual(len(self.requests), 2)


class FilesTest(unittest.TestCase):
    def test_switch_commands_preserve_legacy_config_and_status_reports_pid(self):
        with TemporaryDirectory() as directory:
            path = Path(directory)
            legacy = {"provider": "bark", "token": "fake-key", "poll_interval_seconds": 5,
                      "custom": "keep"}
            service = subprocess.CompletedProcess([], 0, "\tstate = running\n\tpid = 1234\n")
            with patch.multiple(n, DIRECTORY=path, CONFIG=path / "config.json", STATE=path / "state.sqlite",
                                SOURCE=path / "absent.sqlite", LOG=Mock(), RotatingFileHandler=Mock()), \
                    patch.object(n.os, "umask"), patch.object(n, "launchctl", return_value=service), \
                    patch.object(n, "send") as send:
                n.save_config(legacy)
                self.assertTrue(n.load_config()["enabled"])

                def invoke(flag):
                    output = StringIO()
                    with patch.object(n.sys, "argv", ["notifier.py", flag]), redirect_stdout(output):
                        self.assertEqual(n.main(), 0)
                    self.assertNotIn(legacy["token"], output.getvalue())
                    return output.getvalue()

                self.assertIn("Enabled: true", invoke("--status"))
                self.assertEqual(json.loads(n.CONFIG.read_text()), legacy)
                for flag, expected in (("--disable", False), ("--enable", True), ("--off", False),
                                       ("--on", True), ("--toggle", False), ("--toggle", True)):
                    with self.subTest(flag=flag, enabled=expected):
                        status = f"Enabled: {str(expected).lower()}"
                        self.assertIn(status, invoke(flag))
                        self.assertEqual(json.loads(n.CONFIG.read_text()), {**legacy, "enabled": expected})
                        self.assertEqual(n.CONFIG.stat().st_mode & 0o777, 0o600)
                        result = invoke("--status")
                        self.assertIn(status, result)
                        self.assertIn("LaunchAgent loaded (PID 1234)", result)
                send.assert_not_called()

    def test_disabled_config_blocks_test_push(self):
        with TemporaryDirectory() as directory:
            path = Path(directory)
            with patch.multiple(n, DIRECTORY=path, CONFIG=path / "config.json", LOG=Mock(),
                                RotatingFileHandler=Mock()), patch.object(n.os, "umask"), \
                    patch.object(n.sys, "argv", ["notifier.py", "--test"]), \
                    patch.object(n, "send") as send, redirect_stderr(StringIO()) as stderr:
                n.save_config({**n.DEFAULTS, "enabled": False, "token": "fake-key"})
                self.assertEqual(n.main(), 1)
                self.assertIn("Notifications are disabled", stderr.getvalue())
                send.assert_not_called()

    def test_cli_selects_bark_and_saves_copied_token(self):
        token = "https://api.day.app/fake-bark-key/这里改成你自己的 推送内容"
        with TemporaryDirectory() as directory:
            path = Path(directory)
            config = path / "config.json"
            with patch.multiple(n, CONFIG=config, DIRECTORY=path, LOG=Mock(), RotatingFileHandler=Mock()):
                with patch.object(n.os, "umask"), redirect_stdout(StringIO()) as output:
                    n.save_config({**n.DEFAULTS, "token": "fake-previous-provider-key"})
                    with patch.object(n.sys, "argv", ["notifier.py", "--set-provider", "bark"]):
                        self.assertEqual(n.main(), 0)
                    self.assertEqual(n.load_config(), {**n.DEFAULTS, "provider": "bark", "token": ""})

                    with patch.object(n.sys, "argv", ["notifier.py", "--set-token-file", "-"]):
                        with patch.object(n.sys, "stdin", StringIO(f"  {token}\n")):
                            self.assertEqual(n.main(), 0)
                    self.assertEqual(n.load_config(), {**n.DEFAULTS, "provider": "bark", "token": token})
                    self.assertNotIn(token, output.getvalue())

    def test_config_and_launch_agent_in_temporary_directory(self):
        with TemporaryDirectory() as directory:
            path = Path(directory)
            config = path / "config.json"
            plist = path / "LaunchAgents" / f"{n.LABEL}.plist"
            with patch.multiple(n, CONFIG=config, DIRECTORY=path, PLIST=plist):
                self.assertEqual(n.load_config(), n.DEFAULTS)
                self.assertEqual(config.stat().st_mode & 0o777, 0o600)
                results = [subprocess.CompletedProcess([], code, "") for code in (1, 0, 0, 0)]
                with patch.object(n, "launchctl", side_effect=results) as launch, redirect_stdout(StringIO()):
                    self.assertEqual(n.launch_agent("install"), 0)
                    agent = plistlib.loads(plist.read_bytes())
                    self.assertTrue(agent["RunAtLoad"])
                    self.assertTrue(agent["KeepAlive"])
                    self.assertEqual(agent["ProgramArguments"][1:], [str(path / "notifier.py"), "--run"])
                    self.assertEqual(launch.call_args.args, ("bootstrap", f"gui/{os.getuid()}", str(plist)))
                    self.assertEqual(n.launch_agent("uninstall"), 0)
                    self.assertFalse(plist.exists())


class SetupTest(unittest.TestCase):
    def setUp(self):
        directory = TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        path = Path(directory.name)
        self.config = path / "config.json"
        self.plist = path / "LaunchAgents" / f"{n.LABEL}.plist"
        paths = patch.multiple(n, DIRECTORY=path, CONFIG=self.config, PLIST=self.plist,
                               LOG=Mock(), RotatingFileHandler=Mock())
        paths.start()
        self.addCleanup(paths.stop)

    def run_setup(self, stdin, credentials, *, response=None, error=None, launch_results=()):
        self.stdout, self.stderr = StringIO(), StringIO()
        results = [subprocess.CompletedProcess([], code, "") for code in launch_results]
        with patch.object(n.sys, "argv", ["notifier.py", "--setup"]), \
                patch.object(n.sys, "stdin", StringIO(stdin)), \
                patch.object(n.os, "umask"), \
                patch.object(n.getpass, "getpass", side_effect=credentials) as hidden, \
                patch.object(n, "build_opener") as opener, \
                patch.object(n, "launchctl", side_effect=results) as launch, \
                redirect_stdout(self.stdout), redirect_stderr(self.stderr):
            self.hidden, self.launch = hidden, launch
            self.request = opener.return_value.open
            self.request.side_effect = error
            if response is not None:
                connection = self.request.return_value.__enter__.return_value
                connection.status = 200
                connection.read.return_value = json.dumps(response).encode()
            return n.main()

    def test_bark_setup_tests_saves_and_starts_launch_agent(self):
        credential = "https://api.day.app/fake-setup-key/"
        self.assertEqual(self.run_setup("unknown\n\n", ["bad/key", credential],
                                       response={"code": 200}, launch_results=[1, 0, 0]), 0)
        self.assertEqual(self.hidden.call_count, 2)
        self.assertIn("Bark push URL or device key", self.hidden.call_args.args[0])
        self.assertEqual(n.load_config(), {**n.DEFAULTS, "provider": "bark", "token": credential})
        self.assertEqual(self.config.stat().st_mode & 0o777, 0o600)
        request = self.request.call_args.args[0]
        self.assertEqual(request.full_url, "https://api.day.app/push")
        self.assertEqual(json.loads(request.data)["device_key"], "fake-setup-key")
        self.assertTrue(self.plist.is_file())
        self.assertEqual([call.args[0] for call in self.launch.call_args_list],
                         ["print", "bootstrap", "print"])
        self.assertIn("LaunchAgent loaded", self.stdout.getvalue())
        self.assertNotIn(credential, self.stdout.getvalue() + self.stderr.getvalue())

    def test_setup_reuses_saved_token_and_preserves_configuration(self):
        old = {**n.DEFAULTS, "provider": "serverchan", "token": "SCTFakeSetup", "poll_interval_seconds": 7}
        n.save_config(old)
        with patch.object(n, "save_config", wraps=n.save_config) as save:
            self.assertEqual(self.run_setup("\n", [""], response={"code": 0},
                                           launch_results=[1, 0, 0]), 0)
        self.assertIn("keep the saved credential", self.hidden.call_args.args[0])
        self.assertEqual(self.request.call_args.args[0].full_url, "https://sctapi.ftqq.com/SCTFakeSetup.send")
        self.assertEqual(n.load_config(), old)
        save.assert_not_called()

    def test_pushplus_verification_failure_keeps_previous_config(self):
        old = {**n.DEFAULTS, "provider": "bark", "token": "fake-old-key"}
        n.save_config(old)
        self.assertEqual(self.run_setup("pushplus\n", ["fake-pushplus"], response={
            "code": 905, "msg": "fake-pushplus",
        }), 1)
        self.assertIn("real-name verification", self.stderr.getvalue())
        self.assertNotIn("fake-pushplus", self.stdout.getvalue() + self.stderr.getvalue())
        self.assertEqual(n.load_config(), old)
        self.launch.assert_not_called()

    def test_bark_timeout_explains_tun_rule_and_skips_install(self):
        self.assertEqual(self.run_setup("\n", ["fake-bark-key"],
                                       error=URLError(socket.timeout("fake-bark-key"))), 1)
        self.assertIn("DOMAIN,api.day.app,DIRECT", self.stderr.getvalue())
        self.assertNotIn("fake-bark-key", self.stderr.getvalue())
        self.assertFalse(self.config.exists())
        self.launch.assert_not_called()

    def test_setup_refuses_visible_credential_entry(self):
        def no_hidden_input(prompt):
            warnings.warn("Cannot hide input", n.getpass.GetPassWarning)
            self.fail("getpass fallback would have prompted in plain text")

        self.assertEqual(self.run_setup("\n", no_hidden_input), 1)
        self.assertIn("interactive terminal", self.stderr.getvalue())
        self.assertFalse(self.config.exists())
        self.request.assert_not_called()
        self.launch.assert_not_called()


class InstallerTest(unittest.TestCase):
    def test_bash_syntax(self):
        installer = Path(__file__).resolve().parents[1] / "install.sh"
        subprocess.run(["bash", "-n", str(installer)], check=True)


if __name__ == "__main__":
    unittest.main()
