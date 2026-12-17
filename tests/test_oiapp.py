"""Test the packaged OI worker with the local HTTP Chat Service."""

import json
import queue
import secrets
import sqlite3
import subprocess
import sys
import tempfile
import threading
import time
import unittest
from contextlib import closing
from pathlib import Path

from chat import ACTIONS, initialize
from server import Handler, ThreadingHTTPServer

HERE = Path(__file__).resolve().parents[1]
A = {"issuer": "trial", "subject": "Alice"}
B = {"issuer": "trial", "subject": "Hansion"}
C = {"issuer": "trial", "subject": "Jev"}


class Adapter(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        root = Path(tmp.name)
        server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        server.issuer = A["issuer"]
        key = secrets.token_hex(32)
        token = root / "token"
        token.write_text(key, encoding="ascii")
        server.bearer = ("Bearer " + key).encode()
        server.database = root / "chat.sqlite"
        self.chat_db = server.database
        initialize(server.database)
        self.addCleanup(server.server_close)
        self.addCleanup(server.shutdown)
        threading.Thread(target=server.serve_forever, daemon=True).start()
        self.db = root / "coverage.sqlite"
        self.config = {
            "operator": "consumer:chat:T",
            "actor": A,
            "port": server.server_port,
            "db": str(self.db),
            "view_id": "personal",
            "deployment": "test",
            "token_file": str(token),
            "reconcile_ms": 300,
        }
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

    def close(self, worker):
        if worker.poll() is None:
            worker.stdin.close()
            worker.wait(timeout=5)
            worker.stdout.close()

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

    def call(self, method, expect_error=False, identity=None, **args):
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
        def subscription(predicate):
            deadline = time.monotonic() + 4
            while time.monotonic() < deadline:
                with closing(sqlite3.connect(self.chat_db)) as db:
                    current = db.execute(
                        "SELECT cursor,inflight,last_ack FROM subscriptions"
                    ).fetchone()
                if current and predicate(current):
                    return current
                time.sleep(0.02)
            self.fail("missing subscription state")

        subscription(lambda row: row == (0, None, None))
        one = self.call(
            "send_message", to=B, content="not forwarded", idempotency_key="original"
        )
        event = self.replies.get(timeout=3)
        self.assertEqual(event["payload"], one)
        _, inflight, _ = subscription(
            lambda row: row[0] == 0 and row[1] and row[2] is None
        )
        self.close(self.worker)
        self.start()
        replay = self.replies.get(timeout=3)
        self.assertEqual(event["event_id"], replay["event_id"])
        self.acknowledge(replay)
        subscription(lambda row: row == (1, None, inflight))
        deadline = time.monotonic() + 2
        while time.monotonic() < deadline:
            with closing(sqlite3.connect(self.db)) as db:
                position = db.execute(
                    "SELECT position FROM coverage WHERE scope=?", (one["scope_id"],)
                ).fetchone()
            if position == (1,):
                return
            time.sleep(0.02)
        self.fail("no durable confirmation")


if __name__ == "__main__":
    unittest.main()
