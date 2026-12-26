"""Test exactly the ZIP that goes to DevOps. Use a disposable database and stream."""
import json
import os
from pathlib import Path
import secrets
import socket
import subprocess
import sys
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
        self.payload = build.files(build.git("rev-parse", "HEAD").decode().strip())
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

    @unittest.skipUnless(os.getenv("LOOM_TEST_DATABASE_URL") and os.getenv("LOOM_REDIS_URL"),
                         "requires disposable PostgreSQL and Redis")
    def test_service_restart_keeps_scope(self):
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
