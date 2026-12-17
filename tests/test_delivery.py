"""Independent issuers and host processes, one isolated authoritative log."""

import base64
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack
from http.client import HTTPConnection
import json
import os
from pathlib import Path
import secrets
import sqlite3
import subprocess
import sys
from tempfile import TemporaryDirectory
import time
import unittest
from unittest.mock import patch

from server import authorities

ROOT = Path(__file__).resolve().parents[1]
ALICE = dict(issuer="one.local", subject="same")
BOB = dict(issuer="other.local", subject="same")
CORE = os.getenv("CHAT_TEST_CORE")


def header(obj):
    return base64.urlsafe_b64encode(json.dumps(obj).encode()).decode().rstrip("=")


class Gateways(unittest.TestCase):
    library = None

    def setUp(self):
        folder = TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        self.path = Path(folder.name) / "chat.sqlite"
        self.creds = {a["issuer"]: secrets.token_hex(32) for a in (ALICE, BOB)}

    def start(self):
        options = ["--core-library", self.library] if self.library else []
        env = {
            k: v
            for k, v in os.environ.items()
            if k.upper()
            in {"PATH", "SYSTEMROOT", "HOME", "TEMP", "TMP", "WINDIR", "LANG"}
        }
        env.update(
            ONE_ISSUER=ALICE["issuer"],
            ONE_CHAT_TOKEN=self.creds[ALICE["issuer"]],
            LOOM_CHAT_ISSUERS_JSON=json.dumps({BOB["issuer"]: "OTHER_ADAPTER"}),
            OTHER_ADAPTER=self.creds[BOB["issuer"]],
        )
        proc = subprocess.Popen(
            [
                sys.executable,
                "-B",
                "-X",
                "utf8",
                "server.py",
                "--db",
                str(self.path),
                "--port",
                "0",
                "--stop-on-stdin-eof",
                *options,
            ],
            cwd=ROOT,
            env=env,
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            text=True,
        )
        self.addCleanup(proc.stdout.close)
        self.addCleanup(self.halt, proc)
        port = int(proc.stdout.readline().strip().rsplit(":", 1)[-1])
        for _ in range(50):
            conn = HTTPConnection("127.0.0.1", port, timeout=2)
            try:
                conn.request("GET", "/health")
                with conn.getresponse() as reply:
                    if reply.status == 200:
                        return proc, port
            finally:
                conn.close()
            time.sleep(0.04)
        self.fail("gateway did not become ready")

    def halt(self, proc):
        # Waiting for a killed process does not guarantee its SQLite file
        # handles have finished closing on Windows. Let the gateway drain.
        if proc.stdin.closed:
            return
        proc.stdin.close()
        try:
            self.assertEqual(proc.wait(timeout=15), 0)
        except subprocess.TimeoutExpired:
            proc.kill()
            proc.wait(timeout=5)
            raise

    def request(
        self,
        port,
        caller,
        path,
        body=None,
        *,
        proof=None,
        source=None,
        status=200,
        timeout=5,
    ):
        conn = HTTPConnection("127.0.0.1", port, timeout=timeout)
        headers = {
            "X-Loom-Actor": header(caller),
            "Authorization": "Bearer " + self.creds[(source or caller)["issuer"]],
        }
        if proof:
            headers["X-Loom-Delegation"] = header(proof)
        raw = json.dumps(body).encode() if body is not None else None
        with ExitStack() as resources:
            resources.callback(conn.close)
            conn.request("POST" if raw else "GET", "/api/" + path, raw, headers)
            reply = resources.enter_context(conn.getresponse())
            if reply.status != status:
                self.fail(f"{path}: {reply.status} {reply.read()}")
            if raw is not None or status != 200:
                return json.loads(reply.read())
            self.addCleanup(resources.pop_all().close)
            return reply

    @staticmethod
    def receive(stream):
        eid = None
        for raw in stream:
            if raw.startswith(b"id: "):
                eid = raw[4:].strip().decode()
            if raw.startswith(b"data: "):
                frame = json.loads(raw[6:])
                assert frame["method"] == "chat.message.available"
                assert set(frame["params"]) == {"message_id", "position", "scope_id"}
                return eid, frame["params"]
        raise AssertionError("stream ended before delivery")

    def test_concurrent_dm_and_issuer_bound_delegation(self):
        _, a = self.start()
        _, b = self.start()
        self.request(a, BOB, "action/list_scopes", {}, source=ALICE, status=403)
        self.request(b, ALICE, "action/list_scopes", {}, source=BOB, status=403)

        def write(i):
            caller, peer = (BOB, ALICE) if i % 2 else (ALICE, BOB)
            return self.request(
                [a, b][i // 2 % 2],
                caller,
                "action/send_message",
                dict(to=peer, content="same", idempotency_key=str(i % 8)),
            )

        with ThreadPoolExecutor(max_workers=6) as workers:
            refs = list(workers.map(write, range(32)))
        self.assertEqual({r["position"] for r in refs}, set(range(1, 9)))
        self.assertEqual(len({r["scope_id"] for r in refs}), 1)
        self.assertEqual(len({r["message_id"] for r in refs}), 8)
        scope = refs[0]["scope_id"]
        caller = dict(issuer=BOB["issuer"], subject="delegate")
        args = dict(caller=caller, scope_id=scope, active=True, expected_revision=0)
        grant = self.request(a, ALICE, "delegations/authorize", args)
        proof = dict(ref=grant["ref"], revision=grant["revision"])
        post = dict(scope_id=scope, content="delegated", idempotency_key="proof")
        result = self.request(b, caller, "action/send_message", post, proof=proof)
        msg = self.request(
            b, BOB, "action/get_message", dict(message_id=result["message_id"])
        )
        self.assertEqual(msg["author"], ALICE)
        self.assertNotIn("caller", msg)
        self.request(
            a,
            ALICE,
            "delegations/authorize",
            dict(args, active=False, expected_revision=1),
        )
        self.request(b, caller, "action/send_message", post, proof=proof, status=403)
        self.request(b, caller, "stream", proof=proof, status=403)

    def test_shutdown_drains_open_subscriber(self):
        proc, port = self.start()
        stream = self.request(port, BOB, "stream?subscription=drain")
        self.halt(proc)
        self.assertNotIn(b"data: ", stream.read())
        self.assertTrue(stream.isclosed())
        self.path.rename(self.path.with_name("closed.sqlite"))

    def test_claim_replay_revocation_and_live_fanout(self):
        proc, a = self.start()
        _, b = self.start()
        scope = self.request(
            a, ALICE, "action/create_group", dict(title="lab", members=[BOB])
        )["scope_id"]
        path = "stream?subscription=main&scope_id=" + scope
        old = self.request(a, BOB, path)
        other = self.request(b, BOB, "stream")
        ref = self.request(
            a, ALICE, "action/send_message", dict(scope_id=scope, content="one")
        )
        eid, msg = self.receive(old)
        self.assertEqual(msg, ref)
        self.assertEqual(self.receive(other), (None, ref))
        claim = dict(
            subscription="main",
            scope_id=scope,
            generation=old.getheader("X-Loom-Generation"),
            event_id=eid,
        )
        replacement = self.request(b, BOB, path)
        self.assertEqual(self.receive(replacement), (eid, ref))
        self.request(a, BOB, "stream/ack", claim, status=409)
        self.halt(proc)
        claim["generation"] = replacement.getheader("X-Loom-Generation")
        self.request(b, ALICE, "stream/ack", claim, status=409)
        self.request(b, BOB, "stream/ack", dict(claim, event_id="unseen"), status=409)
        for _ in range(2):
            self.assertTrue(self.request(b, BOB, "stream/ack", claim)["acknowledged"])
        replacement.close()
        after = self.request(
            b, ALICE, "action/send_message", dict(scope_id=scope, content="two")
        )
        _, c = self.start()
        newest = self.request(c, BOB, path)
        current, msg = self.receive(newest)
        self.assertEqual(msg, after)
        self.request(b, ALICE, "action/remove_member", dict(scope_id=scope, actor=BOB))
        self.request(c, BOB, path, status=404)
        self.request(
            c,
            BOB,
            "stream/ack",
            dict(
                claim,
                event_id=current,
                generation=newest.getheader("X-Loom-Generation"),
            ),
            status=404,
        )
        self.request(
            c,
            BOB,
            "action/get_message",
            dict(message_id=after["message_id"]),
            status=404,
        )

    def test_distinct_credentials(self):
        with patch.dict(os.environ, dict(A="a" * 30, B="a" * 30)):
            for invalid in (
                '{"one":"A","other":"B"}',
                '{"one":"A","one":"A"}',
                '{"one":"MISSING_CHAT_TEST_KEY"}',
            ):
                with self.assertRaises(SystemExit):
                    authorities(None, None, invalid)


@unittest.skipUnless(
    CORE, "set CHAT_TEST_CORE to the local loom-chat-core library path"
)
class Embedded(Gateways):
    library = CORE

    def test_last_hint_repeats_without_a_new_message(self):
        _, port = self.start()
        stream = self.request(port, BOB, "stream?subscription=live", timeout=22)
        ref = self.request(
            port, ALICE, "action/send_message", dict(to=BOB, content="one")
        )
        eid, received = self.receive(stream)
        self.assertEqual(received, ref)
        self.assertEqual(self.receive(stream), (eid, ref))
        ack = dict(
            subscription="live",
            generation=stream.getheader("X-Loom-Generation"),
            event_id=eid,
        )
        self.assertTrue(self.request(port, BOB, "stream/ack", ack)["acknowledged"])

    def test_recovery_uses_pending_batch_not_the_archive(self):
        from chat import Chat, initialize
        from core_db import Store

        store = Store(self.library)
        for size in (1, 256):
            path = self.path.with_name(f"log-{size}.sqlite")
            initialize(path, store)
            db = store.open(path)
            try:
                chat = Chat(db, ALICE)
                for index in range(size):
                    chat.call("send_message", dict(to=BOB, content=index))
                while store.call("dispatch"):
                    pass
                chat.call("send_message", dict(to=BOB, content="pending"))
            finally:
                db.close()
            initialize(path, store)
            db = store.open(path)
            try:
                self.assertEqual(store.call("dispatch"), 1)
                self.assertEqual(store.call("dispatch"), 0)
                self.assertEqual(
                    db.execute("SELECT ready FROM chat_runtime").fetchone()[0], size + 1
                )
            finally:
                db.close()

    def test_message_and_core_rollback_together(self):
        from chat import Chat, initialize
        from core_db import Store

        store = Store(self.library)
        initialize(self.path, store)
        db = store.open(self.path)
        try:
            chat = Chat(db, ALICE)
            original = db.append_event

            def interrupted(event):
                original(event)
                raise RuntimeError("interrupt after Journal append")

            with (
                patch.object(db, "append_event", interrupted),
                self.assertRaises(RuntimeError),
            ):
                chat.call(
                    "send_message",
                    dict(to=BOB, content="never", idempotency_key="same"),
                )
            for table in ("messages", "core_events", "sends", "events", "scopes"):
                self.assertEqual(
                    db.execute("SELECT COUNT(*) FROM " + table).fetchone()[0], 0
                )
            self.assertEqual(store.call("dispatch"), 0)
        finally:
            db.close()

    def test_crash_after_commit_before_dispatch(self):
        proc, port = self.start()
        self.request(port, BOB, "stream?subscription=resume").close()
        self.halt(proc)
        # A separate writer exits without giving the dispatcher a chance.
        subprocess.run(
            [
                sys.executable,
                "-B",
                "-c",
                """
import json, os, sys
from chat import Chat
from core_db import Store
db=Store(sys.argv[1]).open(sys.argv[2])
c=Chat(db,json.loads(sys.argv[3]))
c.call("send_message", dict(to=json.loads(sys.argv[4]),content="recover",idempotency_key="same"))
os._exit(0)
""",
                self.library,
                str(self.path),
                json.dumps(ALICE),
                json.dumps(BOB),
            ],
            cwd=ROOT,
            check=True,
            timeout=10,
        )
        db = sqlite3.connect(self.path)
        try:
            event = db.execute(
                "SELECT id FROM core_events WHERE published=0"
            ).fetchone()[0]
            plan = db.execute(
                "EXPLAIN QUERY PLAN SELECT id FROM core_events WHERE ns='chat' AND published=0 ORDER BY seq LIMIT 64"
            ).fetchall()
            self.assertIn("core_unpublished", str(plan))
        finally:
            db.close()
        proc, port = self.start()
        stream = self.request(port, BOB, "stream?subscription=resume")
        eid, ref = self.receive(stream)
        self.assertEqual(eid, event)
        retry = self.request(
            port,
            ALICE,
            "action/send_message",
            dict(to=BOB, content="recover", idempotency_key="same"),
        )
        self.assertEqual(ref, retry)
        self.halt(proc)
        db = sqlite3.connect(self.path)
        try:
            for table in ("core_events", "messages", "events", "sends"):
                self.assertEqual(
                    db.execute("SELECT count(*) FROM " + table).fetchone()[0], 1
                )
            self.assertEqual(
                db.execute("SELECT published FROM core_events").fetchone()[0], 1
            )
        finally:
            db.close()
