"""Test the packaged OI worker with the local HTTP Chat Service."""

import json
import os
import queue
import secrets
import subprocess
import sys
import tempfile
import threading
import time
import unittest
from pathlib import Path
from unittest.mock import patch

import psycopg

from chat import ACTIONS
from oiapp import worker
from pg_fixture import new_database

HERE = Path(__file__).resolve().parents[1]
A = {"issuer": "trial", "subject": "Alice"}
B = {"issuer": "trial", "subject": "Hansion"}
C = {"issuer": "trial", "subject": "Jev"}


def binding(token, port):
    return {
        "operator": "consumer:chat:T",
        "actor": A,
        "port": port,
        "view_id": "personal",
        "deployment": "test",
        "token_file": str(token),
        "reconcile_ms": 300,
    }


class Ownership(unittest.TestCase):
    def test_gap_preserves_large_position_and_last_success(self):
        database = new_database(self)
        with patch.dict(os.environ, LOOM_DATABASE_URL=database):
            adapter = worker.Adapter(binding(HERE / "token", 7841))
        with adapter.owner(), psycopg.connect(database, autocommit=True) as db:
            adapter.mark("dm", None)
            position = 2**32 + 3
            checked = db.execute(
                "UPDATE coverage SET position=%s WHERE view=%s AND scope='dm' RETURNING checked_at_ms",
                (position, adapter.view),
            ).fetchone()[0]
            self.assertGreater(checked, 2**31)
            adapter.mark("dm", "not visible")
            current = db.execute(
                "SELECT position,checked_at_ms,gap FROM coverage WHERE view=%s AND scope='dm'",
                (adapter.view,),
            ).fetchone()
            self.assertEqual(current, (position, checked, "not visible"))

    def test_view_lock_and_operator_survive_worker_replacement(self):
        database = new_database(self)
        config = binding(HERE / "token", 7841)
        with patch.dict(os.environ, LOOM_DATABASE_URL=database):
            original = worker.Adapter(config)
            self.assertEqual(original.database, database)
            with original.owner():
                with self.assertRaises(ValueError), worker.Adapter(config).owner():
                    self.fail("second worker took the same view")
                other = worker.Adapter(dict(config, view_id="another"))
                with other.owner():
                    other.check_owner()
                    original.check_owner()
            changed = worker.Adapter(dict(config, operator="consumer:chat:other"))
            with self.assertRaises(ValueError), changed.owner():
                self.fail("new operator took over a bound view")
            replacement = worker.Adapter(config)
            with replacement.owner():
                replacement.check_owner()

    def test_invalid_file_cannot_fall_back_to_environment(self):
        config = binding(HERE / "token", 7841)
        with patch.dict(os.environ, LOOM_DATABASE_URL="postgresql://test/valid"):
            for change in ({"database_url_file": "relative"}, {"db": "state"}):
                with self.assertRaises(ValueError):
                    worker.Adapter(dict(config, **change))


class Adapter(unittest.TestCase):
    def setUp(self):
        self.db = new_database(self)
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        root = Path(tmp.name)
        key = secrets.token_hex(32)
        token = root / "token"
        token.write_text(key, encoding="ascii")
        database = root / "database_url"
        database.write_text(self.db + "\n", encoding="utf-8")
        server = subprocess.Popen(
            [sys.executable, "-B", "server.py", "--port", "0", "--stop-on-stdin-eof"],
            cwd=HERE,
            env=dict(
                os.environ,
                ONE_ISSUER=A["issuer"],
                ONE_CHAT_TOKEN=key,
                LOOM_CHAT_ISSUERS_JSON="",
                LOOM_DATABASE_URL=self.db,
            ),
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            encoding="utf8",
        )
        self.addCleanup(self.close, server)
        port = int(server.stdout.readline().strip().rsplit(":", 1)[-1])
        self.config = dict(binding(token, port), database_url_file=str(database))
        self.replies = queue.Queue()
        self.events = []
        self.counter = 0
        self.start()

    def start(self):
        self.worker = subprocess.Popen(
            [sys.executable, "-X", "utf8", "-B", "worker.py"],
            cwd=HERE / "oiapp",
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            text=True,
            encoding="utf8",
        )
        self.addCleanup(self.close, self.worker)

        def read(worker):
            for line in worker.stdout:
                self.replies.put(json.loads(line))

        threading.Thread(target=read, args=(self.worker,), daemon=True).start()
        self.send({"type": "start", "protocol": 1, "config": self.config})
        ready = self.replies.get(timeout=4)
        self.assertEqual(set(ready["handlers"]), set(ACTIONS))

    def close(self, proc):
        if proc.stdin.closed:
            return
        proc.stdin.close()
        try:
            self.assertEqual(proc.wait(timeout=10), 0)
        except subprocess.TimeoutExpired:
            proc.kill()
            proc.wait(timeout=5)
            raise
        finally:
            proc.stdout.close()

    def send(self, packet):
        self.worker.stdin.write(json.dumps(packet) + "\n")
        self.worker.stdin.flush()

    def acknowledge(self, packet):
        self.assertEqual(packet["type"], "publish")
        self.assertEqual(packet["event"], "message_received")
        self.assertEqual(set(packet["payload"]), {"scope_id", "message_id", "position"})
        self.events.append(packet)
        self.send(
            {
                "type": "result",
                "call_id": packet["call_id"],
                "result": {"accepted": True, "event_id": packet["event_id"]},
            }
        )

    def call(self, method, expect_error=False, identity=None, hold=False, **args):
        self.counter += 1
        call = str(self.counter)
        self.send(
            {
                "type": "invoke",
                "call_id": call,
                "input": args,
                "handler": method,
                "context": {"access_identity": identity or self.config["operator"]},
            }
        )
        while True:
            resp = self.replies.get(timeout=5)
            if resp.get("call_id") == call:
                self.assertEqual(
                    resp["type"], "error" if expect_error else "result", resp
                )
                return resp.get("result")
            if hold:
                self.events.append(resp)
            else:
                self.acknowledge(resp)

    def test_all_actions_and_private_view(self):
        self.call("list_scopes", identity="other", expect_error=True)
        dm = self.call("open_dm", peer=B)["scope_id"]
        first = self.call(
            "send_message",
            scope_id=dm,
            content={"text": "第一条"},
            idempotency_key="one",
        )
        self.assertEqual(
            self.call("get_message", message_id=first["message_id"])["author"], A
        )
        self.assertEqual(
            self.call("read_history", scope_id=dm)["messages"][0]["content"],
            {"text": "第一条"},
        )
        group = self.call("create_group", title="test", members=[B])["scope_id"]
        self.assertEqual(len(self.call("list_scopes")["scopes"]), 2)
        self.assertEqual(self.call("get_scope", scope_id=group)["kind"], "group")
        revision = self.call("invite_member", scope_id=group, actor=C)["revision"]
        self.call(
            "set_member_permissions",
            scope_id=group,
            actor=C,
            permissions=["read"],
            expected_revision=revision,
        )
        self.call("remove_member", scope_id=group, actor=C)
        self.call("leave_group", scope_id=group)
        self.call("get_scope", scope_id=group, expect_error=True)
        if not self.events:
            self.acknowledge(self.replies.get(timeout=3))
        self.assertEqual(self.events[0]["payload"], first)

    def test_lost_publication_replays_same_event_before_progress(self):
        self.check_replay(disconnect=False)

    def test_lease_loss_stops_worker_with_stdin_and_receipt_pending(self):
        self.check_replay(disconnect=True)

    def check_replay(self, disconnect):
        def subscription(predicate):
            deadline = time.monotonic() + 4
            while time.monotonic() < deadline:
                with psycopg.connect(self.db) as db:
                    current = db.execute(
                        "SELECT cursor,inflight,last_ack FROM subscriptions"
                    ).fetchone()
                if current and predicate(current):
                    return current
                time.sleep(0.02)
            self.fail("missing subscription state")

        subscription(lambda row: row == (0, None, None))
        one = self.call(
            "send_message",
            hold=True,
            to=B,
            content="not forwarded",
            idempotency_key="original",
        )
        event = self.events[0] if self.events else self.replies.get(timeout=3)
        self.assertEqual(event["payload"], one)
        _, inflight, _ = subscription(
            lambda row: row[0] == 0 and row[1] and row[2] is None
        )
        if disconnect:
            with psycopg.connect(self.db) as db:
                sessions = db.execute(
                    """SELECT pid FROM pg_stat_activity WHERE datname=current_database()
                       AND application_name='loom-chat-oiapp'"""
                ).fetchall()
                self.assertEqual(len(sessions), 1)
                self.assertTrue(
                    db.execute(
                        "SELECT pg_terminate_backend(%s)", sessions[0]
                    ).fetchone()[0]
                )
            self.assertNotEqual(self.worker.wait(timeout=4), 0)
            self.worker.stdin.close()
            self.worker.stdout.close()
        else:
            self.close(self.worker)
        self.start()
        replay = self.replies.get(timeout=3)
        self.assertEqual(event["event_id"], replay["event_id"])
        self.acknowledge(replay)
        subscription(lambda row: row == (1, None, inflight))
        deadline = time.monotonic() + 2
        while time.monotonic() < deadline:
            with psycopg.connect(self.db) as db:
                position = db.execute(
                    "SELECT position FROM coverage WHERE scope=%s", (one["scope_id"],)
                ).fetchone()
            if position == (1,):
                return
            time.sleep(0.02)
        self.fail("no durable confirmation")


if __name__ == "__main__":
    unittest.main()
