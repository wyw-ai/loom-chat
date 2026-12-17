#!/usr/bin/env python3
"""Local Loom Chat Service. The bearer belongs only to a trusted identity adapter."""
import argparse
import base64
import hmac
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import os
import re
import select
import socket
import sqlite3
import sys
import threading
import time
from urllib.parse import urlsplit, parse_qs

from chat import ACTIONS, Chat, Error, Subscription, actor, check, dump, events, initialize, open_db, ready


def authorities(issuer, token, additional):
    """Each adapter proves callers from precisely one issuer."""
    bound = {}

    def bind(name, value):
        actor({"issuer": name, "subject": "check"})
        check(value and len(value) >= 16 and value.isascii() and value.isprintable()
              and not any(c.isspace() for c in value))
        auth = ("Bearer " + value).encode()
        check(name not in bound and auth not in bound.values())
        bound[name] = auth

    try:
        if issuer or token:
            bind(issuer, token)
        if additional:
            entries = json.loads(additional, object_pairs_hook=lambda pairs: pairs)
            check(additional.strip().startswith("{") and len(entries) <= 64)
            for name, env in entries:
                check(isinstance(env, str) and re.fullmatch("[A-Z][A-Z0-9_]{0,127}", env))
                bind(name, os.environ.get(env))
        check(bound)
        return bound
    except (Error, ValueError, TypeError, RecursionError):
        raise SystemExit("Configure distinct trusted Chat issuers and dedicated ASCII credentials") from None


def header_value(raw):
    check(raw and len(raw) < 4096)
    data = base64.b64decode(raw + "=" * (-len(raw) % 4), altchars=b"-_", validate=True)
    value = json.loads(data.decode())
    check(isinstance(value,dict))
    return value


class Handler(BaseHTTPRequestHandler):
    def handle(self):
        # A subscription can close before the request line arrives.
        self.connection.settimeout(10)
        try:
            super().handle()
        except (ConnectionError, socket.timeout):
            pass

    def log_message(self, *args):
        pass

    def send_json(self, code, result):
        raw = dump(result).encode()
        self.send_response(code)
        self.send_header("Content-Type","application/json; charset=utf-8")
        self.send_header("Content-Length",str(len(raw)))
        self.send_header("Cache-Control","no-store")
        self.end_headers()
        self.wfile.write(raw)

    def principal(self):
        auth = self.headers.get("Authorization", "").encode()
        check(len(self.headers.get_all("Authorization", [])) == 1,401,"authentication required")
        credentials = getattr(self.server, "authorities", None)
        if credentials is None:
            credentials = {self.server.issuer: self.server.bearer}
        matched = [issuer for issuer, bearer in credentials.items() if hmac.compare_digest(auth, bearer)]
        check(len(matched) == 1,401,"authentication required")
        check(len(self.headers.get_all("X-Loom-Actor", [])) == 1,401,"actor required")
        caller = header_value(self.headers["X-Loom-Actor"])
        actor(caller)
        check(caller["issuer"] == matched[0],403,"untrusted issuer")
        return caller

    def handle_request(self):
        self.connection.settimeout(10)
        if self.command == "GET" and self.path == "/health":
            if hasattr(self.server, "worker") and (
                not self.server.worker.is_alive() or not self.server.healthy
            ):
                return self.send_json(503, {"status":"dispatch unavailable"})
            return self.send_json(200, {"status":"ok"})
        db = None
        try:
            caller = self.principal()
            db = getattr(self.server, "open_db", open_db)(self.server.database)
            chat = Chat(db, caller)
            proof = None
            if "X-Loom-Delegation" in self.headers:
                check(len(self.headers.get_all("X-Loom-Delegation")) == 1)
                proof = header_value(self.headers["X-Loom-Delegation"])
            if self.command == "GET":
                check(proof is None,403,"delegation cannot subscribe")
                return self.subscribe(chat)
            size = int(self.headers.get("Content-Length", -1))
            check(0 < size <= 1048576 and not self.headers.get("Transfer-Encoding"),413,"invalid payload length")
            body = json.loads(self.rfile.read(size).decode())
            check(isinstance(body, dict))
            dump(body).encode()
            if self.path == "/api/stream/ack":
                check(proof is None,403,"delegation cannot acknowledge")
                result = Subscription.acknowledge(chat, body)
                self.wake()
                return self.send_json(200, result)
            extra = {"/api/delegations/authorize":"authorize","/api/delegations/get":"get_authorization",
                     "/api/receipts":"get_receipt"}
            if self.path in extra:
                action = extra[self.path]
            else:
                check(self.path.startswith("/api/action/"),404,"not found")
                action = self.path.removeprefix("/api/action/")
                check(action in ACTIONS,404,"not found")
            result = chat.call(action, body, proof, self.headers.get("Idempotency-Key"))
            if action == "send_message":
                self.wake()
            self.send_json(200,result)
        except Error as exc:
            self.send_json(exc.status, {"error":str(exc)})
        except (ValueError, TypeError, KeyError, OverflowError, RecursionError):
            self.send_json(400, {"error":"invalid input"})
        except sqlite3.Error:
            self.send_json(503, {"error":"storage unavailable"})
        except (ConnectionError, socket.timeout):
            pass
        finally:
            if db is not None:
                db.close()

    do_GET = do_POST = handle_request

    def wake(self):
        if hasattr(self.server, "pending"):
            self.server.pending.set()
        if hasattr(self.server, "available"):
            with self.server.available:
                self.server.available.notify_all()

    def subscribe(self, chat):
        # A connection is a hint stream, history remains authoritative after disconnect.
        url = urlsplit(self.path)
        check(url.path == "/api/stream",404,"not found")
        query = parse_qs(url.query,strict_parsing=True,keep_blank_values=True)
        check(set(query) <= {"scope_id", "subscription"} and all(len(v) == 1 for v in query.values()))
        scope = query["scope_id"][0] if "scope_id" in query else None
        if scope is not None:
            chat.verify(scope,"read")
        sub = None
        if "subscription" in query:
            sub = Subscription(chat, query["subscription"][0], scope)
            generation = sub.claim()
            self.wake()
        cursor = ready(chat)
        self.send_response(200)
        self.send_header("Content-Type","text/event-stream")
        self.send_header("Cache-Control","no-store")
        self.send_header("X-Accel-Buffering","no")
        if sub:
            self.send_header("X-Loom-Generation", generation)
        self.end_headers()
        ping = 0
        sent = None
        retry_at = 0
        stopping = getattr(self.server, "stopping", None)
        try:
            while stopping is None or not stopping.is_set():
                if sub:
                    # A live connection can lose its final data frame while
                    # keepalives still arrive. Replay the same unacknowledged
                    # ID with a fresh permission check, even with no new send.
                    item = sub.next_event(generation, sent if time.monotonic() < retry_at else None)
                    rows = [item] if item else []
                else:
                    rows = events(chat, scope, cursor, ready(chat))
                for r in rows:
                    cursor = r["seq"]
                    try:
                        chat.verify(r["scope"],"read")
                    except Error:
                        if scope is not None or sub:
                            return
                        continue
                    frame = {"jsonrpc":"2.0", "method":"chat.message.available",
                             "params":json.loads(r["event"])["payload"]}
                    prefix = ""
                    if sub:
                        sent = r["event_id"]
                        retry_at = time.monotonic() + 15
                        if sub.state(generation)["inflight"] != sent:
                            return
                        prefix = "id: " + sent + "\n"
                    self.wfile.write((prefix + "data: " + dump(frame) + "\n\n").encode())
                if time.monotonic() >= ping:
                    self.wfile.write(b": live\n\n")
                    ping = time.monotonic() + 10
                if len(rows) < 100:
                    if select.select([self.connection], [], [], 0)[0]:
                        return
                    # Local commits wake these streams. Check other processes
                    # and disconnected clients even without a local writer.
                    if hasattr(self.server, "available"):
                        with self.server.available:
                            if stopping is None or not stopping.is_set():
                                self.server.available.wait(.25)
                    else:
                        time.sleep(.1)
        except (Error, sqlite3.Error, ConnectionError, socket.timeout):
            # Headers already went out. Close instead of appending an HTTP error.
            return


def dispatch(server, store, stop):
    db = store.open(server.database)
    try:
        while not stop.is_set():
            server.pending.clear()
            try:
                count = store.call("dispatch")
            except sqlite3.Error:
                server.healthy = False
                stop.wait(1)
                continue
            server.healthy = True
            if count:
                with server.available:
                    server.available.notify_all()
            else:
                server.pending.wait(.5)
    finally:
        db.close()


def shutdown_on_eof(server):
    # Opt-in parent lifetime signal. No shutdown command on the network.
    while os.read(sys.stdin.fileno(), 4096):
        pass
    server.shutdown()


def serve(db, port, token, issuer, additional=None, core_library=None, *, stop_on_eof=False):
    credentials = authorities(issuer, token, additional)
    store = None
    if core_library:
        from core_db import Store
        store = Store(core_library)
    initialize(db, store)
    with ThreadingHTTPServer(("127.0.0.1",port), Handler) as server:
        # server_close joins non-daemon handlers. Each handler closes its own
        # SQLite connection in finally, including a long-lived subscription.
        server.daemon_threads = False
        server.stopping = threading.Event()
        server.database = db
        server.authorities = credentials
        server.available = threading.Condition()
        if store:
            server.open_db = store.open
            server.pending = threading.Event()
            server.healthy = False
            server.worker = threading.Thread(target=dispatch, args=(server, store, server.stopping))
            server.worker.start()
        try:
            if stop_on_eof:
                threading.Thread(target=shutdown_on_eof, args=(server,), daemon=True).start()
            print(f"Loom Chat listening on http://127.0.0.1:{server.server_port}", flush=True)
            server.serve_forever(poll_interval=.05 if stop_on_eof else .5)
        finally:
            server.stopping.set()
            with server.available:
                server.available.notify_all()
            if store:
                server.pending.set()
                server.worker.join()


if __name__ == "__main__":
    if os.name != "nt":
        os.umask(0o077)
    args = argparse.ArgumentParser(description=__doc__)
    args.add_argument("--db",required=True)
    args.add_argument("--port",type=int,default=7841)
    args.add_argument("--stop-on-stdin-eof", action="store_true",
                      help="Drain requests and close storage when the parent closes stdin")
    args.add_argument("--core-library", default=os.getenv("LOOM_CHAT_CORE_LIBRARY"),
                      help="Path to the local loom-chat-core dynamic library")
    opts = args.parse_args()
    serve(opts.db,opts.port,os.getenv("ONE_CHAT_TOKEN"),os.getenv("ONE_ISSUER"),
          os.getenv("LOOM_CHAT_ISSUERS_JSON"), opts.core_library, stop_on_eof=opts.stop_on_stdin_eof)
