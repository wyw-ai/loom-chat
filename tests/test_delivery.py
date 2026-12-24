"""Independent issuers and host processes, one isolated authoritative log."""

import base64
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack
from http.client import HTTPConnection
import json
import os
from pathlib import Path
import secrets
import subprocess
import sys
import threading
from types import SimpleNamespace
import time
import unittest
from unittest.mock import patch

import psycopg
import redis

from pg_fixture import new_database
from chat import Chat, initialize, open_db
from event_bus import event_bus, publish_pending
from server import authorities

ROOT = Path(__file__).resolve().parents[1]
ALICE = dict(issuer="one.local", subject="same")
BOB = dict(issuer="other.local", subject="same")


def header(obj):
    return base64.urlsafe_b64encode(json.dumps(obj).encode()).decode().rstrip("=")


class Gateways(unittest.TestCase):
    def setUp(self):
        self.path = new_database(self)
        self.stream = os.environ["LOOM_REDIS_STREAM"]
        self.bus = redis.Redis.from_url(os.environ["LOOM_REDIS_URL"], decode_responses=True)
        self.addCleanup(self.bus.close)
        self.creds = {a["issuer"]: secrets.token_hex(32) for a in (ALICE, BOB)}

    def start(self):
        env = {
            k: v
            for k, v in os.environ.items()
            if k.upper()
            in {
                "PATH",
                "SYSTEMROOT",
                "HOME",
                "TEMP",
                "TMP",
                "WINDIR",
                "LANG",
                "PYTHONPATH",
                "LOOM_REDIS_URL",
                "LOOM_REDIS_STREAM",
            }
        }
        env.update(
            LOOM_DATABASE_URL=self.path,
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
                "--port",
                "0",
                "--stop-on-stdin-eof",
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
        msg = self.request(b, BOB, "action/get_message", dict(message_id=result["message_id"]))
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
        with psycopg.connect(self.path) as db:
            self.assertEqual(
                db.execute(
                    "SELECT count(*) FROM pg_stat_activity WHERE datname=current_database() AND application_name='loom-chat'"
                ).fetchone()[0],
                0,
            )

    def test_claim_replay_revocation_and_live_fanout(self):
        proc, a = self.start()
        _, b = self.start()
        scope = self.request(a, ALICE, "action/create_group", dict(title="lab", members=[BOB]))["scope_id"]
        path = "stream?subscription=main&scope_id=" + scope
        old = self.request(a, BOB, path)
        other = self.request(b, BOB, "stream")
        ref = self.request(a, ALICE, "action/send_message", dict(scope_id=scope, content="one"))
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
        after = self.request(b, ALICE, "action/send_message", dict(scope_id=scope, content="two"))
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

    def test_last_hint_repeats_without_a_new_message(self):
        _, port = self.start()
        stream = self.request(port, BOB, "stream?subscription=live", timeout=22)
        ref = self.request(port, ALICE, "action/send_message", dict(to=BOB, content="one"))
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
        initialize(self.path)
        with open_db(self.path) as db:
            chat = Chat(db, ALICE)
            for index in range(128):
                chat.call("send_message", dict(to=BOB, content=index))
            self.assertEqual(publish_pending(db, self.bus, self.stream), 64)
            self.assertEqual(publish_pending(db, self.bus, self.stream), 64)
            chat.call("send_message", dict(to=BOB, content="pending"))
        initialize(self.path)
        with open_db(self.path) as db:
            self.assertEqual(publish_pending(db, self.bus, self.stream), 1)
            self.assertEqual(publish_pending(db, self.bus, self.stream), 0)
            self.assertEqual(db.execute("SELECT ready FROM chat_runtime").fetchone()["ready"], 129)
        self.assertEqual(self.bus.xlen(self.stream), 129)

    def test_message_and_core_rollback_together(self):
        initialize(self.path)
        with open_db(self.path) as db:
            chat = Chat(db, ALICE)
            db.execute("ALTER TABLE core_events ADD CHECK(ns<>'chat')")
            with self.assertRaises(psycopg.errors.CheckViolation):
                chat.call("send_message", dict(to=BOB, content="never", idempotency_key="same"))
            for table in ("messages", "core_events", "sends", "events", "scopes"):
                self.assertEqual(db.execute("SELECT COUNT(*) AS n FROM " + table).fetchone()["n"], 0)
            self.assertEqual(db.execute("SELECT ready FROM chat_runtime").fetchone()["ready"], 0)
            self.assertEqual(publish_pending(db, self.bus, self.stream), 0)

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
from chat import Chat, open_db
db=open_db(os.environ["LOOM_DATABASE_URL"])
c=Chat(db,json.loads(sys.argv[1]))
c.call("send_message", dict(to=json.loads(sys.argv[2]),content="recover",idempotency_key="same"))
os._exit(0)
""",
                json.dumps(ALICE),
                json.dumps(BOB),
            ],
            cwd=ROOT,
            env=dict(os.environ, LOOM_DATABASE_URL=self.path),
            check=True,
            timeout=10,
        )
        db = psycopg.connect(self.path)
        try:
            event = db.execute("SELECT id FROM core_events WHERE published=0").fetchone()[0]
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
        for _ in range(60):
            if self.bus.xlen(self.stream):
                break
            time.sleep(0.05)
        self.assertEqual([fields for _, fields in self.bus.xrange(self.stream)], [{"event_id": eid}])
        self.halt(proc)
        db = psycopg.connect(self.path)
        try:
            for table in ("core_events", "messages", "events", "sends"):
                self.assertEqual(db.execute("SELECT count(*) FROM " + table).fetchone()[0], 1)
            self.assertEqual(db.execute("SELECT published FROM core_events").fetchone()[0], 1)
        finally:
            db.close()

    def wait_until(self, check):
        deadline = time.monotonic() + 10
        while not check():
            if time.monotonic() >= deadline:
                self.fail("expected event progress")
            time.sleep(0.1)

    def test_unwritable_stream_then_recovery_without_new_send(self):
        _, port = self.start()
        # A real wrong-type Redis response makes both XREAD and XADD fail.
        self.bus.set(self.stream, "unavailable")
        msg = self.request(port, ALICE, "action/send_message", dict(to=BOB, content="stored"))
        self.assertEqual(
            self.request(port, BOB, "action/get_message", {"message_id": msg["message_id"]})["content"],
            "stored",
        )

        def health():
            conn = HTTPConnection("127.0.0.1", port, timeout=2)
            try:
                conn.request("GET", "/health")
                with conn.getresponse() as reply:
                    return reply.status
            finally:
                conn.close()

        self.wait_until(lambda: health() == 503)
        with psycopg.connect(self.path, autocommit=True) as db:
            eid, pending = db.execute("SELECT id,published FROM core_events").fetchone()
            self.assertEqual(pending, 0)
            self.bus.delete(self.stream)
            self.wait_until(lambda: health() == 200 and self.bus.xlen(self.stream) == 1)
            self.assertEqual(self.bus.xrange(self.stream)[0][1], {"event_id": eid})
            self.assertEqual(db.execute("SELECT published FROM core_events").fetchone(), (1,))

    def test_publisher_takeover_and_external_references(self):
        leader, port = self.start()
        _, other = self.start()
        stream = self.request(other, BOB, "stream?subscription=receiver")
        self.bus.xadd(self.stream, {"event_id": "foreign"})
        self.bus.xadd(self.stream, {"event_id": b"\xff"})
        sent = self.request(port, ALICE, "action/send_message", dict(to=BOB, content="first"))
        eid, ref = self.receive(stream)
        self.assertEqual(sent, ref)
        self.request(
            other,
            BOB,
            "stream/ack",
            dict(subscription="receiver", event_id=eid, generation=stream.getheader("X-Loom-Generation")),
        )
        self.wait_until(lambda: self.bus.xlen(self.stream) >= 3)
        self.halt(leader)
        self.bus.xadd(self.stream, {"event_id": eid})
        sent = self.request(other, ALICE, "action/send_message", dict(to=BOB, content="second"))
        second_id, ref = self.receive(stream)
        self.assertEqual(sent, ref)
        self.assertNotEqual(second_id, eid)
        self.wait_until(lambda: self.bus.xlen(self.stream) >= 5)
        self.assertEqual(self.bus.xrevrange(self.stream, count=1)[0][1], {"event_id": second_id})

    def test_redis_wakes_peer_without_http_or_history_polling(self):
        _, origin = self.start()
        # No HTTP listener or SSE polling loop exists on this replica. Its only
        # source of wakeups is the Redis listener after a local journal lookup.
        peer = SimpleNamespace(database=self.path, available=threading.Condition())
        with event_bus(peer, os.environ["LOOM_REDIS_URL"], self.stream) as relay:
            self.wait_until(relay.healthy)
            with peer.available:
                self.bus.xadd(self.stream, {"event_id": "not-from-this-deployment"})
                self.assertFalse(peer.available.wait(timeout=0.5))
                sent = self.request(origin, ALICE, "action/send_message", dict(to=BOB, content="new"))
                self.assertTrue(peer.available.wait(timeout=5))
            with open_db(self.path) as db:
                self.assertEqual(
                    Chat(db, BOB).call("get_message", {"message_id": sent["message_id"]})["content"], "new"
                )
