"""Run Chat HTTP and the OIC receiver together from one verified service package."""

import json
import os
from pathlib import Path
import sys
import threading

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
    adapter = worker.Adapter(config)
    database = adapter.database
    token = adapter.token.read_text(encoding="ascii").strip()
    authorities = server.authorities(config["actor"]["issuer"], token, None)

    # Retain the worker's exclusive view lock for the whole HTTP lifetime.
    with adapter.owner():
        # Bind our own socket before Adapter.run can announce ready or send
        # credentials. Only the adapter writes frames to OIC's stdout.
        with LocalChat(("127.0.0.1", adapter.port), server.Handler) as http:
            server.initialize(database)
            http.database = database
            http.authorities = authorities
            http.available = threading.Condition()
            http.stopping = threading.Event()
            with server.event_bus(http, redis_url, stream):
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
