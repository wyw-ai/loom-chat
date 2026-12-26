"""Exercise the service ZIP, matching the triggering Git tree in CI."""
import base64
import json
import os
from pathlib import Path
import queue
import secrets
import socket
import subprocess
import sys
import threading
import time
from http.client import HTTPConnection
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch
from zipfile import ZipFile

from ci import build


class StorageContract(unittest.TestCase):
    def test_anchor_changes_only_with_persisted_contract_paths(self):
        with TemporaryDirectory() as tmp, patch.object(build, "ROOT", Path(tmp)):
            build.git("init", "-q")
            def commit(name):
                path = build.ROOT / name
                path.parent.mkdir(parents=True, exist_ok=True)
                path.write_text("test")
                build.git("add", name)
                build.git("-c", "user.name=CI", "-c", "user.email=ci@example.invalid",
                          "-c", "commit.gpgsign=false", "commit", "-qm", "fixture")
                return build.git("rev-parse", "HEAD").decode().strip()

            without_contract = commit("README")
            with self.assertRaises(SystemExit):
                build.data_contract(without_contract)
            for name in ("schema.sql", "oiapp/worker.py", "chat.py", "event_bus.py"):
                revision = commit(name)
                self.assertEqual(build.data_contract(revision), revision)
            unrelated = commit("docs/notes")
            self.assertEqual(build.data_contract(unrelated), revision)

    def test_shallow_history_refused(self):
        with patch.object(build, "git", return_value=b"true\n"):
            with self.assertRaisesRegex(SystemExit, "complete Git history"):
                build.data_contract("HEAD")


class ServicePackage(unittest.TestCase):
    def setUp(self):
        tmp = TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name).resolve()
        if "LOOM_TEST_SERVER_PACKAGE" in os.environ:
            self.payload = build.files(build.git("rev-parse", "HEAD").decode().strip())
        else:
            # Exercise edits before commit. CI also checks byte equality to the
            # published ZIP from the immutable Git tree below.
            self.payload = build.service_files({
                Path(name).name: (build.ROOT / name).read_bytes() for name in build.INPUTS
            })
        self.archive = self.root / build.ARTIFACT
        build.write_archive(self.archive, self.payload)
        if "LOOM_TEST_SERVER_PACKAGE" in os.environ:
            supplied = Path(os.environ["LOOM_TEST_SERVER_PACKAGE"])
            self.assertEqual(supplied.read_bytes(), self.archive.read_bytes())
            self.archive = supplied
            source = json.loads(supplied.with_name("source.json").read_bytes())
            self.assertEqual(source["commit"], build.git("rev-parse", "HEAD").decode().strip())
            expected = build.data_contract(source["commit"])
            self.assertEqual(source["dependencies"]["data-contract"], expected)

    def test_exact_reproducible_payload(self):
        again = self.root / "again.zip"
        build.write_archive(again, dict(reversed(self.payload.items())))
        self.assertEqual(again.read_bytes(), self.archive.read_bytes())
        with ZipFile(self.archive) as z:
            self.assertCountEqual(z.namelist(), [
                "app.yaml", "chat_runner.py", "chat.py", "server.py", "schema.sql",
                "event_bus.py", "worker.py", "requirements.txt"
            ])
            self.assertIsNone(z.testzip())
            self.assertIn(b'["python3","-B","-X","utf8","chat_runner.py"]', z.read("app.yaml"))
            self.assertTrue(all(i.external_attr >> 16 == 0o100644 for i in z.infolist()))

    def configuration(self):
        from pg_fixture import new_database

        with ZipFile(self.archive) as z:
            for name, data in self.payload.items():
                self.assertEqual(z.read(name), data)
                (self.root / name).write_bytes(data)
        config = dict(operator="consumer:chat:TEST", actor=dict(issuer="chat.ci", subject="a"),
                      deployment="test", view_id="personal")
        urls = dict(database_url_file=new_database(self), redis_url_file=os.environ["LOOM_REDIS_URL"],
                    token_file=secrets.token_hex(32))
        for key, value in urls.items():
            target = self.root / key
            target.write_text(value, encoding="utf8")
            config[key] = str(target)
        config["redis_stream"] = os.environ["LOOM_REDIS_STREAM"]
        return config, urls

    def start_reads(self, scope, config, urls, port):
        """Read through the selected port without retries until explicitly stopped."""
        actor = base64.urlsafe_b64encode(json.dumps(config["actor"]).encode()).decode().rstrip("=")
        headers = {"Authorization": "Bearer " + urls["token_file"], "X-Loom-Actor": actor}
        route = threading.Lock()
        active = port
        done = threading.Event()
        first = threading.Event()
        requests = []
        errors = []

        def probe():
            try:
                while not done.is_set():
                    with route:
                        conn = HTTPConnection("127.0.0.1", active, timeout=4)
                        try:
                            conn.request("POST", "/api/action/get_scope",
                                         json.dumps({"scope_id": scope}), headers)
                            response = conn.getresponse()
                            self.assertEqual(response.status, 200)
                            self.assertEqual(json.loads(response.read())["title"], "pool")
                            requests.append(active)
                            first.set()
                        finally:
                            conn.close()
                    done.wait(0.025)
            except Exception as e:
                errors.append(e)

        thread = threading.Thread(target=probe, daemon=True)
        thread.start()
        self.addCleanup(thread.join, 5)
        self.addCleanup(done.set)
        self.assertTrue(first.wait(5), errors)

        def switch(port):
            nonlocal active
            with route:
                active = port

        def finish():
            done.set()
            thread.join(timeout=5)
            self.assertFalse(thread.is_alive())
            self.assertEqual(errors, [])
            self.assertGreaterEqual(len(requests), 10)
            return requests

        return switch, finish, headers

    @unittest.skipUnless(os.getenv("LOOM_TEST_DATABASE_URL") and os.getenv("LOOM_REDIS_URL"),
                         "requires disposable PostgreSQL and Redis")
    def test_service_restart_keeps_scope(self):
        config, urls = self.configuration()

        def call(action, args):
            with socket.socket() as sock:
                sock.bind(("127.0.0.1", 0))
                config["port"] = sock.getsockname()[1]
            packets = [dict(type="start", protocol=1, config=config),
                       dict(type="invoke", handler=action, input=args, call_id="req",
                            context=dict(access_identity=config["operator"])), dict(type="shutdown")]
            proc = subprocess.run(
                [sys.executable, "-B", "-X", "utf8", "chat_runner.py"], cwd=self.root,
                env={k:v for k,v in os.environ.items() if not k.startswith("LOOM_")},
                input="".join(json.dumps(m) + "\n" for m in packets), timeout=20,
                capture_output=True, encoding="utf8")
            for value in urls.values():
                self.assertNotIn(value, proc.stdout + proc.stderr)
            self.assertEqual(proc.returncode, 0, proc.stderr)
            ready, *replies = map(json.loads, proc.stdout.splitlines())
            self.assertEqual(ready["type"], "ready")
            self.assertEqual(len(ready["handlers"]), 11)
            return next(r["result"] for r in replies if r.get("call_id") == "req")

        created = call("create_group", {"title":"test"})
        self.assertEqual(call("get_scope", {"scope_id":created["scope_id"]})["title"], "test")

    @unittest.skipUnless(os.getenv("LOOM_TEST_DATABASE_URL") and os.getenv("LOOM_REDIS_URL"),
                         "requires disposable PostgreSQL and Redis")
    def test_three_replicas_replay_pending_delivery_and_roll_without_stopping_actions(self):
        import psycopg

        config, urls = self.configuration()
        # The stable port belongs to OIC, not a worker. All replicas get the
        # same identity, port and view, including overlapping replacements.
        stable = socket.socket()
        self.addCleanup(stable.close)
        stable.bind(("127.0.0.1", 0))
        stable.listen()
        config.update(port=stable.getsockname()[1], reconcile_ms=300)
        events = queue.Queue()

        def start(**overrides):
            env = {k:v for k,v in os.environ.items() if not k.startswith("LOOM_")}
            env["LOOM_OIC_REPLICA_ID"] = secrets.token_hex(12)
            proc = subprocess.Popen(
                [sys.executable, "-B", "-X", "utf8", "chat_runner.py"], cwd=self.root,
                env=env, stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                encoding="utf8")
            replies = queue.Queue()

            def emit(frame):
                proc.stdin.write(json.dumps(frame) + "\n")
                proc.stdin.flush()

            def pump():
                for line in proc.stdout:
                    item = json.loads(line)
                    if item["type"] == "publish":
                        events.put((proc, item))
                    else:
                        replies.put(item)
                replies.put(None)

            thread = threading.Thread(target=pump, daemon=True)
            thread.start()

            def close():
                if proc.poll() is None:
                    proc.kill()
                proc.wait(timeout=5)
                thread.join(timeout=2)
                proc.stdin.close()
                proc.stdout.close()
                proc.stderr.close()

            self.addCleanup(close)
            emit(dict(type="start", protocol=1, config=dict(config, **overrides)))
            packet = replies.get(timeout=10)
            if overrides:
                self.assertIsNone(packet)
                self.assertNotEqual(proc.wait(timeout=5), 0)
                return
            self.assertEqual(packet["type"], "ready")
            port = packet["http_port"]
            self.assertNotEqual(port, config["port"])
            conn = HTTPConnection("127.0.0.1", port, timeout=3)
            try:
                conn.request("GET", "/health")
                self.assertEqual(conn.getresponse().status, 200)
            finally:
                conn.close()
            proc.emit, proc.replies, proc.port = emit, replies, port
            return proc

        def call(peer, action, **args):
            key = secrets.token_hex(8)
            peer.emit(dict(type="invoke", handler=action, input=args, call_id=key,
                           context=dict(access_identity=config["operator"])))
            packet = peer.replies.get(timeout=6)
            self.assertEqual((packet["call_id"], packet["type"]), (key, "result"))
            return packet["result"]

        def receipt(message, expected_id=None):
            sender, event = events.get(timeout=6)
            self.assertEqual(event["payload"], message)
            if expected_id:
                self.assertEqual(event["event_id"], expected_id)
            sender.emit(dict(type="result", call_id=event["call_id"],
                             result=dict(accepted=True, event_id=event["event_id"])))
            return sender

        peers = [start() for _ in range(3)]
        self.assertEqual(len({p.port for p in peers}), 3)
        start(operator="consumer:chat:other")
        scope = call(peers[1], "create_group", title="pool")["scope_id"]

        def send(peer, position):
            result = call(peer, "send_message", scope_id=scope, content=str(position),
                          idempotency_key="pool-" + str(position))
            self.assertEqual(result["position"], position)
            return result

        one = send(peers[0], 1)
        leader, pending = events.get(timeout=6)
        self.assertEqual(pending["payload"], one)
        survivor = next(p for p in peers if p is not leader)
        switch, finish, _ = self.start_reads(scope, config, urls, survivor.port)
        # Lose the worker before OIS replies. A new owner must resend this
        # exact ID before advancing to the next message.
        leader.kill()
        leader.wait(timeout=5)
        peers.remove(leader)
        self.assertEqual(send(peers[1], 1), one)
        two = send(peers[0], 2)
        successor = receipt(one, pending["event_id"])
        self.assertIn(successor, peers)
        self.assertIs(receipt(two), successor)
        peers.append(start())
        with psycopg.connect(urls["database_url_file"], autocommit=True) as db:
            def covered(position):
                until = time.monotonic() + 6
                while time.monotonic() < until:
                    rows = db.execute("SELECT position FROM coverage WHERE scope=%s", (scope,)).fetchall()
                    if rows == [(position,)]:
                        return
                    time.sleep(0.025)
                self.fail("missing contiguous coverage")

            covered(2)
            # Replace every remaining worker with an overlapping fresh process.
            # Continue serving reads/writes through a surviving peer on each turn.
            for position, old in enumerate(list(peers), 3):
                fresh = start()
                peers.remove(old)
                switch(fresh.port)
                old.emit(dict(type="shutdown"))
                message = send(peers[0], position)
                self.assertEqual(call(fresh, "get_message", message_id=message["message_id"])["content"],
                                 str(position))
                self.assertEqual(old.wait(timeout=5), 0)
                peers.append(fresh)
                receipt(message)
                covered(position)
            self.assertEqual(db.execute("SELECT count(*) FROM operators").fetchone(), (1,))
            self.assertEqual(db.execute("SELECT count(*) FROM subscriptions").fetchone(), (1,))
            self.assertEqual(db.execute("SELECT count(*) FROM messages").fetchone(), (5,))
            self.assertTrue(events.empty())
        self.assertGreaterEqual(len(set(finish())), 3)
        for peer in peers:
            peer.emit(dict(type="shutdown"))
        for peer in peers:
            self.assertEqual(peer.wait(timeout=5), 0)

    @unittest.skipUnless(os.getenv("LOOM_TEST_OIC_BINARY") and os.getenv("LOOM_TEST_DATABASE_URL")
                         and os.getenv("LOOM_REDIS_URL"), "requires a disposable OIC, PostgreSQL and Redis")
    def test_real_oic_rollout_and_rollback_resume_stream(self):
        from oic_rollout import exercise_pool

        exercise_pool(self, *self.configuration())
