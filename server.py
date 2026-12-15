#!/usr/bin/env python3
"""Local Loom Chat Service. The bearer belongs only to a trusted identity adapter."""
import argparse
import base64
import hmac
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import os
import select
import socket
import sqlite3
import time
from urllib.parse import urlsplit, parse_qs

from chat import ACTIONS, Chat, Error, actor, check, dump, initialize, open_db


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
        check(hmac.compare_digest(auth, self.server.bearer),401,"authentication required")
        check(len(self.headers.get_all("X-Loom-Actor", [])) == 1,401,"actor required")
        caller = header_value(self.headers["X-Loom-Actor"])
        actor(caller)
        check(caller["issuer"] == self.server.issuer,403,"untrusted issuer")
        return caller

    def handle_request(self):
        self.connection.settimeout(10)
        if self.command == "GET" and self.path == "/health":
            return self.send_json(200, {"status":"ok"})
        db = None
        try:
            caller = self.principal()
            db = open_db(self.server.database)
            chat = Chat(db, caller)
            proof = None
            if "X-Loom-Delegation" in self.headers:
                proof = header_value(self.headers["X-Loom-Delegation"])
            if self.command == "GET":
                check(proof is None,403,"delegation cannot subscribe")
                return self.subscribe(chat)
            size = int(self.headers.get("Content-Length", -1))
            check(0 < size <= 1048576 and not self.headers.get("Transfer-Encoding"),413,"invalid payload length")
            body = json.loads(self.rfile.read(size).decode())
            check(isinstance(body, dict))
            dump(body).encode()
            extra = {"/api/delegations/authorize":"authorize","/api/delegations/get":"get_authorization",
                     "/api/receipts":"get_receipt"}
            if self.path in extra:
                action = extra[self.path]
            else:
                check(self.path.startswith("/api/action/"),404,"not found")
                action = self.path.removeprefix("/api/action/")
                check(action in ACTIONS,404,"not found")
            result = chat.call(action, body, proof, self.headers.get("Idempotency-Key"))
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

    def subscribe(self, chat):
        # A connection is a hint stream, history remains authoritative after disconnect.
        url = urlsplit(self.path)
        check(url.path == "/api/stream",404,"not found")
        query = parse_qs(url.query,strict_parsing=True,keep_blank_values=True)
        check(not query or set(query) == {"scope_id"} and len(query["scope_id"]) == 1)
        scope = query["scope_id"][0] if query else None
        if scope is not None:
            chat.verify(scope,"read")
        cursor = chat.one("SELECT COALESCE(MAX(seq),0) FROM events")[0]
        self.send_response(200)
        self.send_header("Content-Type","text/event-stream")
        self.send_header("Cache-Control","no-store")
        self.send_header("X-Accel-Buffering","no")
        self.end_headers()
        ping = 0
        while True:
            if scope is None:
                rows = chat.db.execute("SELECT * FROM events WHERE seq>? ORDER BY seq LIMIT 100",(cursor,)).fetchall()
            else:
                rows = chat.db.execute("SELECT * FROM events WHERE scope=? AND seq>? ORDER BY seq LIMIT 100",
                                       (scope,cursor)).fetchall()
            for r in rows:
                cursor = r["seq"]
                try:
                    chat.verify(r["scope"],"read")
                except Error:
                    if scope is not None:
                        return
                    continue
                frame = {"jsonrpc":"2.0", "method":"chat.message.available",
                         "params":json.loads(r["event"])["payload"]}
                self.wfile.write(("data: " + dump(frame) + "\n\n").encode())
            if time.monotonic() >= ping:
                self.wfile.write(b": live\n\n")
                ping = time.monotonic() + 10
            if len(rows) < 100:
                # This HTTP/1.0 stream takes no further requests. Release its
                # read connection as soon as the client closes, even while idle.
                if select.select([self.connection], [], [], .1)[0]:
                    return


def serve(db, port, token, issuer):
    if not issuer or not token or len(token) < 16 or not token.isascii() or any(c.isspace() for c in token):
        raise SystemExit("set ONE_ISSUER and ONE_CHAT_TOKEN (at least 16 random ASCII characters)")
    initialize(db)
    with ThreadingHTTPServer(("127.0.0.1",port), Handler) as server:
        server.database = db
        server.bearer = ("Bearer " + token).encode()
        server.issuer = issuer
        print(f"Loom Chat listening on http://127.0.0.1:{server.server_port}", flush=True)
        server.serve_forever()


if __name__ == "__main__":
    if os.name != "nt":
        os.umask(0o077)
    args = argparse.ArgumentParser(description=__doc__)
    args.add_argument("--db",required=True)
    args.add_argument("--port",type=int,default=7841)
    opts = args.parse_args()
    serve(opts.db,opts.port,os.getenv("ONE_CHAT_TOKEN"),os.getenv("ONE_ISSUER"))
