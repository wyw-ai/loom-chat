"""Core Journal v1 -> RedisBus event references. PG owns all durable cursors."""

from contextlib import contextmanager
import logging
import threading

import psycopg
import redis
from redis.backoff import NoBackoff
from redis.retry import Retry

from chat import open_db


def client(url):
    if not url or not url.startswith(("redis://", "rediss://")):
        raise ValueError("Configure LOOM_REDIS_URL for the shared Redis")
    return redis.Redis.from_url(
        url,
        socket_connect_timeout=2,
        socket_timeout=3,
        retry=Retry(NoBackoff(), 0),
        decode_responses=False,
    )


def publish_pending(db, bus, stream):
    """One publisher per database. Never hold a write transaction across Redis I/O."""
    rows = db.execute(
        "SELECT id FROM core_events WHERE ns='chat' AND published=0 ORDER BY seq LIMIT 64"
    ).fetchall()
    if not rows:
        return 0
    ids = [row["id"] for row in rows]
    with bus.pipeline(transaction=False) as batch:
        for eid in ids:
            batch.xadd(stream, {"event_id": eid})
        batch.execute()
    # Uncertain replies and crashes can replay a stable id. Never mark ahead of XADD.
    db.execute("UPDATE core_events SET published=1 WHERE ns='chat' AND id=ANY(%s)", (ids,))
    return len(ids)


class Relay:
    def __init__(self, server, url, stream):
        if not stream or not stream.strip():
            raise ValueError("Configure LOOM_REDIS_STREAM for the shared event bus")
        self.server = server
        self.stream = stream
        self.bus = client(url)
        self.stop = threading.Event()
        self.pending = threading.Event()
        self.ready = {role: threading.Event() for role in ("publisher", "listener")}
        self.threads = [
            threading.Thread(target=self.run, name="chat-" + role, args=(role,)) for role in self.ready
        ]

    def healthy(self):
        return all(t.is_alive() for t in self.threads) and all(v.is_set() for v in self.ready.values())

    def run(self, role):
        delay = 0.25
        ready = self.ready[role]
        while not self.stop.is_set():
            try:
                with open_db(self.server.database) as db:
                    getattr(self, role)(db, ready)
            except (psycopg.Error, redis.RedisError, OSError) as exc:
                if ready.is_set():
                    delay = 0.25
                ready.clear()
                # Exceptions can contain server addresses or credentials.
                logging.warning("Chat %s retrying after %s", role, type(exc).__name__)
                self.stop.wait(delay)
                delay = min(delay * 2, 5)

    def publisher(self, db, ready):
        leader = False
        while not self.stop.is_set():
            self.pending.clear()
            if not leader:
                leader = db.execute(
                    "SELECT pg_try_advisory_lock(hashtextextended('loom.chat.publisher',0)) AS held"
                ).fetchone()["held"]
            count = publish_pending(db, self.bus, self.stream) if leader else 0
            ready.set()
            if not count:
                self.pending.wait(0.25 if leader else 0.5)

    def listener(self, db, ready):
        # XREAD broadcasts hints to all gateways, unlike a shared consumer group
        # which would wake only one. Durable replay is keyed by the PG subscription.
        latest = self.bus.xrevrange(self.stream, count=1)
        cursor = latest[0][0] if latest else b"0-0"
        ready.set()
        while not self.stop.is_set():
            entries = self.bus.xread({self.stream: cursor}, block=500, count=128)
            ready.set()
            if not entries:
                continue
            rows = entries[0][1]
            cursor = rows[-1][0]
            ids = [
                v.decode("ascii")
                for _, fields in rows
                if (v := fields.get(b"event_id")) and v.isascii() and b"\0" not in v and len(v) <= 512
            ]
            # Ignore RA/OI or forged references. No grants or payload from Redis.
            if (
                ids
                and db.execute(
                    "SELECT 1 FROM core_events WHERE ns='chat' AND id=ANY(%s) LIMIT 1", (ids,)
                ).fetchone()
            ):
                with self.server.available:
                    self.server.available.notify_all()


@contextmanager
def event_bus(server, redis_url, redis_stream):
    relay = Relay(server, redis_url, redis_stream)
    server.relay = relay
    server.pending = relay.pending
    for thread in relay.threads:
        thread.start()
    try:
        yield relay
    finally:
        relay.stop.set()
        relay.pending.set()
        for thread in relay.threads:
            thread.join()
        relay.bus.close()
