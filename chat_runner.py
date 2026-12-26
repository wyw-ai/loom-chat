"""Run Chat HTTP and the OIC receiver together from one verified service package."""

import json
import os
from contextlib import contextmanager
from pathlib import Path
import sys
import threading
import time

import psycopg

import server
import worker


class LocalChat(server.ThreadingHTTPServer):
    # On Windows SO_REUSEADDR can bind a second listener to an occupied port.
    allow_reuse_address = os.name != "nt"
    daemon_threads = False

    def run(self):
        try:
            self.serve_forever(poll_interval=0.05)
        finally:
            # The adapter may be blocked on stdin. Never leave it retrying
            # authenticated HTTP calls after an unexpected listener failure.
            if not self.stopping.is_set():
                os._exit(1)


class Replica(worker.Adapter):
    """Every worker serves actions. Only the elected receiver may publish."""

    receiving = False

    @contextmanager
    def owner(self):
        # initialize() created both tables. All candidates, including standbys,
        # must agree with the original operator before handling any action.
        with psycopg.connect(self.database, autocommit=True, connect_timeout=4,
                              application_name="loom-chat-oiapp") as db:
            self._lease = db
            with db.transaction():
                db.execute("INSERT INTO operators VALUES(%s,%s) ON CONFLICT DO NOTHING",
                           (self.view, self.operator))
                self.check_owner()
            yield

    def check_owner(self):
        if self.receiving:
            # Never demote or reconnect a former receiver. A lost session
            # invalidates both its right to publish and its coverage writes.
            return super().check_owner()
        row = self._lease.execute("SELECT identity FROM operators WHERE view=%s",
                                  (self.view,)).fetchone()
        worker.require(row and row[0] == self.operator)

    def send(self, frame):
        if frame["type"] == "publish":
            worker.require(self.receiving)
        super().send(frame)

    def receive(self):
        while not self.end.is_set():
            if self._lease.execute("SELECT pg_try_advisory_lock(%s)",
                                   (self.lock_key,)).fetchone()[0]:
                self.receiving = True
                self.check_owner()
                self._lease.execute(
                    "INSERT INTO coverage VALUES(%s,'',0,0,'not checked') ON CONFLICT DO NOTHING",
                    (self.view,),
                )
                for task in (self.listen, self.reconcile):
                    threading.Thread(target=self.background, args=(task,), daemon=True).start()
                self.watch_owner()
                return
            self.end.wait(0.25)

    def run(self):
        try:
            self.send(dict(type="ready", protocol=1, handlers=worker.ACTIONS, http_port=self.port))
            threading.Thread(target=self.background, args=(self.receive,), daemon=True).start()
            self.handle_input()
        finally:
            self.end.set()
            self.wake.set()
            self.progress.set()


def main():
    first = json.loads(sys.stdin.readline())
    worker.require(first["type"] == "start" and first["protocol"] == 1)
    config = first["config"]
    # Official instances must never inherit a database or stream from the host.
    worker.require("db" not in config and Path(config["database_url_file"]).is_absolute()
                   and Path(config["redis_url_file"]).is_absolute())
    redis_url = worker.service_url(config, "redis_url_file", "LOOM_REDIS_URL", ("redis://", "rediss://"))
    stream = config["redis_stream"]
    worker.require(isinstance(stream, str) and stream.strip())
    server.actor(config["actor"])
    pooled = bool(os.environ.get("LOOM_OIC_REPLICA_ID"))
    adapter = Replica(config) if pooled else worker.Adapter(config)
    database = adapter.database
    token = adapter.token.read_text(encoding="ascii").strip()
    authorities = server.authorities(config["actor"]["issuer"], token, None)

    # In a pool OIC owns the stable port. Each worker binds its own internal
    # loopback socket atomically and only calls that socket with credentials.
    with LocalChat(("127.0.0.1", 0 if pooled else adapter.port), server.Handler) as http:
        adapter.port = http.server_port
        server.initialize(database)
        with adapter.owner():
            http.database = database
            http.authorities = authorities
            http.available = threading.Condition()
            http.stopping = threading.Event()
            with server.event_bus(http, redis_url, stream) as relay:
                if pooled:
                    deadline = time.monotonic() + 5
                    while not relay.healthy():
                        worker.require(time.monotonic() < deadline)
                        time.sleep(0.025)
                listener = threading.Thread(target=http.run)
                listener.start()
                try:
                    adapter.run()
                finally:
                    adapter.end.set()
                    http.stopping.set()
                    with http.available:
                        http.available.notify_all()
                    http.shutdown()
                    listener.join()


if __name__ == "__main__":
    if os.name != "nt":
        os.umask(0o077)
    sys.stdin.reconfigure(encoding="utf-8")
    sys.stdout.reconfigure(encoding="utf-8")
    try:
        main()
    except (Exception, SystemExit):
        raise SystemExit("Loom Chat worker failed") from None
