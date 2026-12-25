#!/usr/bin/env python3
"""Offline import into an empty Chat PostgreSQL database. Stop Chat and its workers first."""

import argparse
from contextlib import closing, contextmanager, ExitStack
import json
import os
from pathlib import Path
from shutil import copyfile
import sqlite3
from tempfile import TemporaryDirectory

import psycopg

import chat


# The column lists belong to the old SQLite format. Never interpolate names
# from a file into the destination SQL.
CHAT = {
    "scopes": "id,title,pair,last_position",
    "members": "scope,actor,rights,active,revision",
    "messages": "id,scope,position,author,caller,delegation,doc",
    "sends": "caller,destination,key,fingerprint,message_id",
    "events": "seq,event_id,scope,message_id,event",
    "subscriptions": "actor,scope,name,generation,cursor,inflight,last_ack",
    "membership_receipts": "caller,action,key,fingerprint,result",
    "delegations": "id,scope,author,caller,revision,active",
}
COVERAGE = {
    "operators": "view,identity",
    "coverage": "view,scope,position,checked_at_ms,gap",
}


class MigrationError(Exception):
    """Safe to print without exposing a DSN, credentials or message content."""


@contextmanager
def snapshot(path):
    # Even a read-only SQLite connection can update -shm. Recover committed
    # WAL frames on a private offline copy, leaving every source file alone.
    with TemporaryDirectory() as folder:
        target = Path(folder) / "source.sqlite"
        for suffix in ("", "-wal", "-journal"):
            original = Path(str(path) + suffix)
            if not suffix or original.exists():
                copyfile(original, str(target) + suffix)
        with closing(sqlite3.connect(target)) as db:
            db.execute("PRAGMA query_only=ON")
            if db.execute("PRAGMA quick_check").fetchone() != ("ok",):
                raise MigrationError("SQLite consistency check failed")
            yield db


def published_through(db, tables):
    last = db.execute("SELECT COALESCE(MAX(seq),0) FROM events").fetchone()[0]
    mode, ready = "sqlite", last  # Before durable subscriptions all events were live.
    if "chat_runtime" in tables:
        state = db.execute("SELECT mode,ready FROM chat_runtime WHERE singleton=1").fetchone()
        if not state or state[0] not in ("sqlite", "core") or not 0 <= state[1] <= last:
            raise MigrationError("Invalid legacy Chat runtime state")
        mode, ready = state

    # The old Core dispatcher advanced ready and published each event in
    # one transaction. Earlier history can legitimately predate Core.
    pending = 0
    if "core_events" in tables:
        for body, published, seq, event in db.execute("""
            SELECT j.body,j.published,e.seq,e.event FROM core_events j
            LEFT JOIN events e ON e.event_id=j.id WHERE j.ns='chat'
        """):
            if (mode != "core" or seq is None or published != int(seq <= ready)
                    or json.loads(body) != json.loads(event)):
                raise MigrationError("Conflicting legacy Chat journal")
            pending += int(not published)
    expected = db.execute("SELECT count(*) FROM events WHERE seq>?", (ready,)).fetchone()[0]
    if pending != expected or (mode == "core" and "core_events" not in tables):
        raise MigrationError("Incomplete legacy Chat journal")
    return ready


def copy_table(source, target, name, columns):
    rows = source.execute(f"SELECT {columns} FROM {name}")
    with target.cursor() as cursor:
        with cursor.copy(f"COPY {name} ({columns}) FROM STDIN") as writer:
            for row in rows:
                writer.write_row(row)
        return cursor.rowcount


def migrate(database, chat_path, coverage_path=None):
    with ExitStack() as stack:
        old = stack.enter_context(snapshot(chat_path))
        coverage = stack.enter_context(snapshot(coverage_path)) if coverage_path else None
        tables = {r[0] for r in old.execute("SELECT name FROM sqlite_master WHERE type='table'")}
        published = published_through(old, tables)
        chat.initialize(database)
        pg = stack.enter_context(psycopg.connect(database))
        # Fence concurrent starts and re-check *all* state under the same
        # transaction, even when importing a source without worker coverage.
        names = [*CHAT, *COVERAGE, "core_events"]
        pg.execute(f"LOCK TABLE chat_runtime,core_version,{','.join(names)} IN ACCESS EXCLUSIVE MODE NOWAIT")
        if (pg.execute("SELECT singleton,ready FROM chat_runtime").fetchall() != [(1, 0)]
                or pg.execute("SELECT ns,v FROM core_version").fetchall() != [("chat", 1)]
                or any(pg.execute(f"SELECT 1 FROM {name} LIMIT 1").fetchone() for name in names)):
            raise MigrationError("Expected an empty Chat PostgreSQL database")

        counts = {}
        for name, columns in CHAT.items():
            if name == "subscriptions" and not tables.intersection(("subscriptions", "chat_runtime")):
                counts[name] = 0
                continue
            counts[name] = copy_table(old, pg, name, columns)
        chat.backfill_previews(pg)
        if coverage is not None:
            for name, columns in COVERAGE.items():
                counts[name] = copy_table(coverage, pg, name, columns)
            if pg.execute("""
                SELECT 1 FROM coverage c LEFT JOIN operators o ON o.view=c.view
                LEFT JOIN scopes s ON s.id=c.scope
                WHERE o.view IS NULL OR (c.scope<>'' AND
                    (s.id IS NULL OR c.position>s.last_position)) LIMIT 1
            """).fetchone():
                raise MigrationError("Coverage does not match Chat or its operator bindings")

        counts["core_events"] = pg.execute("""
            INSERT INTO core_events(ns,id,body,published)
            SELECT 'chat',event_id,event,CASE WHEN seq<=%s THEN 1 ELSE 0 END
            FROM events ORDER BY seq
        """, (published,)).rowcount
        counts["pending"] = pg.execute("SELECT count(*) FROM core_events WHERE published=0").fetchone()[0]
        counts["ready"] = pg.execute("""
            UPDATE chat_runtime SET ready=(SELECT COALESCE(MAX(seq),0) FROM events)
            WHERE singleton=1 RETURNING ready
        """).fetchone()[0]
    return counts


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--chat", type=Path, required=True, help="legacy chat.sqlite")
    parser.add_argument("--coverage", type=Path, help="legacy coverage.sqlite including operators")
    args = parser.parse_args()
    database = os.environ.get("LOOM_DATABASE_URL")
    if not database:
        parser.error("set LOOM_DATABASE_URL to the empty Chat PostgreSQL database")
    try:
        counts = migrate(database, args.chat, args.coverage)
    except MigrationError as exc:
        parser.exit(1, f"Import failed. {exc}\n")
    except Exception as exc:
        # Driver diagnostics can contain the URL or values from failed COPY rows.
        parser.exit(1, f"Import failed ({type(exc).__name__}). Check source files and PostgreSQL.\n")
    print(json.dumps(counts, sort_keys=True))


if __name__ == "__main__":
    main()
