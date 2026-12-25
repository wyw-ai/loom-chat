"""Offline upgrade from the SQLite and embedded Core releases."""

from contextlib import closing
from hashlib import sha256
import json
import os
from pathlib import Path
import sqlite3
import subprocess
import sys
from tempfile import TemporaryDirectory
import unittest

import psycopg

import chat
from migrate import migrate, MigrationError
from pg_fixture import new_database


ROOT = Path(__file__).resolve().parents[1]
ALICE = {"issuer": "one", "subject": "小陈"}
BOB = {"issuer": "two", "subject": "小陈"}
BASE = 2 ** 31


def fingerprint(data):
    return sha256(chat.dump(data).encode()).hexdigest()


def legacy_chat(db):
    # Keep the old column names independent of both the importer and schema.sql.
    db.executescript("""
        CREATE TABLE scopes(id,title,pair,last_position);
        CREATE TABLE members(scope,actor,rights,active,revision);
        CREATE TABLE messages(id,scope,position,author,caller,delegation,doc);
        CREATE TABLE sends(caller,destination,key,fingerprint,message_id);
        CREATE TABLE events(seq INTEGER PRIMARY KEY,event_id UNIQUE,scope,message_id,event);
        CREATE TABLE chat_runtime(singleton,mode,ready);
        CREATE TABLE subscriptions(actor,scope,name,generation,cursor,inflight,last_ack);
        CREATE TABLE membership_receipts(caller,action,key,fingerprint,result);
        CREATE TABLE delegations(id,scope,author,caller,revision,active);
    """)
    a, b = chat.actor(ALICE), chat.actor(BOB)
    pair = chat.dump(sorted([a, b]))
    db.execute("INSERT INTO scopes VALUES('dm','',?,3)", (pair,))
    db.execute("INSERT INTO scopes VALUES('group','开发',NULL,0)")
    for who in (a, b):
        db.execute("""INSERT INTO members VALUES('dm',?,'["read","send"]',1,4)""", (who,))
    db.execute("""INSERT INTO members VALUES('group',?,'["manage","read"]',1,1)""", (a,))
    db.execute("INSERT INTO delegations VALUES('grant','dm',?,?,7,1)", (a, b))
    db.execute("INSERT INTO membership_receipts VALUES(?,'create_group','new',?,?)",
               (a, fingerprint({"title": "开发"}), chat.dump({"scope_id": "group"})))
    for pos in range(1, 4):
        mid, eid = f"m{pos}", f"e{pos}"
        locator = dict(scope_id="dm", message_id=mid, position=pos)
        doc = chat.dump(dict(**locator, author=ALICE, content="你好"))
        event = chat.dump(dict(event_id=eid, type="message.created", payload=locator))
        db.execute("INSERT INTO messages VALUES(?,'dm',?,?,?,'null',?)", (mid, pos, a, a, doc))
        db.execute("INSERT INTO events VALUES(?,?,'dm',?,?)", (BASE + pos, eid, mid, event))
    db.execute("INSERT INTO sends VALUES(?,?,'send',?,'m1')",
               (a, "dm:" + b, fingerprint([a, None, "dm", "你好", None, None])))
    db.execute("INSERT INTO subscriptions VALUES(?,'','view','generation',?,'e2','e1')",
               (b, BASE + 1))
    db.execute("INSERT INTO chat_runtime VALUES(1,'sqlite',?)", (BASE + 3,))


class TestMigration(unittest.TestCase):
    def setUp(self):
        folder = TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        self.path = Path(folder.name) / "chat.sqlite"
        self.coverage = self.path.with_name("coverage.sqlite")
        with closing(sqlite3.connect(self.path)) as db, db:
            legacy_chat(db)
        with closing(sqlite3.connect(self.coverage)) as db:
            db.executescript("""
                CREATE TABLE coverage(view,scope,position,checked_at_ms,gap);
                CREATE TABLE operators(view,identity);
                INSERT INTO coverage VALUES('view','',0,0,NULL);
                INSERT INTO coverage VALUES('view','dm',1,1789357520021,'not visible');
                INSERT INTO operators VALUES('view','consumer:chat:CHAT_READ');
            """)
        self.url = new_database(self)

    def cli(self, url):
        return subprocess.run(
            [sys.executable, "-B", "migrate.py", "--chat", str(self.path),
             "--coverage", str(self.coverage)],
            cwd=ROOT, text=True, capture_output=True, timeout=20,
            env=dict(os.environ, LOOM_DATABASE_URL=url),
        )

    def test_cli_preserves_history_and_worker_state_including_uncheckpointed_wal(self):
        def files():
            return {p.name: p.read_bytes() for p in self.path.parent.iterdir()}

        with closing(sqlite3.connect(self.path)) as db:
            db.execute("PRAGMA journal_mode=WAL")
            db.execute("UPDATE delegations SET revision=8")
            db.commit()
            before = files()
            self.assertIn("chat.sqlite-wal", before)
            result = self.cli(self.url)
            self.assertEqual(result.returncode, 0, result.stderr)
            self.assertEqual(files(), before)
        counts = json.loads(result.stdout)
        self.assertEqual((counts["messages"], counts["coverage"], counts["pending"]), (3, 2, 0))
        with chat.open_db(self.url) as db:
            self.assertEqual(db.execute("SELECT * FROM coverage WHERE scope='dm'").fetchone(),
                             dict(view="view", scope="dm", position=1, checked_at_ms=1789357520021,
                                  gap="not visible"))
            self.assertEqual(db.execute("SELECT identity FROM operators").fetchone()["identity"],
                             "consumer:chat:CHAT_READ")
            a, b = chat.Chat(db, ALICE), chat.Chat(db, BOB)
            self.assertEqual(b.call("open_dm", {"peer": ALICE}), {"scope_id": "dm"})
            self.assertEqual(b.call("get_scope", {"scope_id": "dm"})["last_message"],
                             dict(position=3, message_id="m3", author=ALICE, created_at=None, preview="你好"))
            self.assertEqual(a.call("get_authorization", {"ref": "grant"})["revision"], 8)
            self.assertEqual(a.call("create_group", {"title": "开发"}, key="new"), {"scope_id": "group"})
            retry = a.call("send_message", {"to": BOB, "content": "你好"}, key="send")
            self.assertEqual(retry, dict(scope_id="dm", position=1, message_id="m1"))
            history = b.call("read_history", {"scope_id": "dm"})["messages"]
            self.assertEqual([m["message_id"] for m in history], ["m1", "m2", "m3"])
            sub = chat.Subscription(b, "view")
            state = sub.state("generation")
            self.assertEqual((state["cursor"], state["last_ack"], state["inflight"]),
                             (BASE + 1, "e1", "e2"))
            self.assertEqual(sub.next_event(sub.claim(), None)["event_id"], "e2")
            self.assertEqual(b.call("send_message", {"to": ALICE, "content": "new"})["position"], 4)
            self.assertEqual(chat.ready(b), BASE + 4)
        with self.assertRaisesRegex(MigrationError, "empty"):
            migrate(self.url, self.path, self.coverage)

    def test_core_only_requeues_verified_unpublished_events(self):
        with closing(sqlite3.connect(self.path)) as db, db:
            db.executescript("""
                UPDATE chat_runtime SET mode='core',ready=ready-1;
                CREATE TABLE core_events(seq INTEGER PRIMARY KEY,ns,id,body,published,UNIQUE(ns,id));
                INSERT INTO core_events(ns,id,body,published)
                    SELECT 'chat',event_id,event,1 FROM events WHERE event_id='e2';
            """)
        with self.assertRaisesRegex(MigrationError, "Incomplete"):
            migrate(self.url, self.path)
        with closing(sqlite3.connect(self.path)) as db, db:
            db.execute("INSERT INTO core_events(ns,id,body,published) VALUES('chat','e3','{}',0)")
        with self.assertRaisesRegex(MigrationError, "Conflicting"):
            migrate(self.url, self.path)
        with closing(sqlite3.connect(self.path)) as db, db:
            db.execute("UPDATE core_events SET body=(SELECT event FROM events WHERE event_id='e3') WHERE id='e3'")
        counts = migrate(self.url, self.path)
        self.assertEqual((counts["ready"], counts["pending"]), (BASE + 3, 1))
        with psycopg.connect(self.url) as pg:
            rows = pg.execute("""
                SELECT id,published,body=event FROM core_events j JOIN events e ON id=event_id
                WHERE ns='chat' ORDER BY j.seq
            """).fetchall()
            self.assertEqual(rows, [("e1", 1, True), ("e2", 1, True), ("e3", 0, True)])

    def test_pre_subscription_archive_refuses_existing_worker_even_if_coverage_omitted(self):
        with closing(sqlite3.connect(self.path)) as db:
            db.executescript("DROP TABLE subscriptions; DROP TABLE chat_runtime;")
        chat.initialize(self.url)
        with psycopg.connect(self.url) as pg:
            pg.execute("INSERT INTO operators VALUES('other','operator')")
        with self.assertRaisesRegex(MigrationError, "empty"):
            migrate(self.url, self.path)
        with psycopg.connect(self.url) as pg:
            self.assertEqual(pg.execute("DELETE FROM operators RETURNING view").fetchone(), ("other",))
        counts = migrate(self.url, self.path)
        self.assertEqual((counts["pending"], counts["subscriptions"], counts["ready"]), (0, 0, BASE + 3))

    def test_bad_coverage_rolls_back_both_imports(self):
        with closing(sqlite3.connect(self.coverage)) as db, db:
            db.execute("UPDATE coverage SET position=17 WHERE scope='dm'")
        with self.assertRaisesRegex(MigrationError, "Coverage"):
            migrate(self.url, self.path, self.coverage)
        with psycopg.connect(self.url) as pg:
            for table in ("scopes", "messages", "events", "subscriptions", "coverage", "operators"):
                self.assertIsNone(pg.execute(f"SELECT 1 FROM {table}").fetchone())
            self.assertEqual(pg.execute("SELECT ready FROM chat_runtime").fetchone(), (0,))

    def test_cli_does_not_echo_driver_errors_or_create_missing_sources(self):
        result = self.cli("postgresql://localhost/db?private-option=private-value")
        self.assertNotEqual(result.returncode, 0)
        self.assertNotIn("private", result.stderr + result.stdout)
        self.coverage = self.path.with_name("missing.sqlite")
        self.assertNotEqual(self.cli(self.url).returncode, 0)
        self.assertFalse(self.coverage.exists())
