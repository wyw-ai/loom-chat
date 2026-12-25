"""Trusted multi-actor OI gateway. Only a host, never a model, chooses the subject."""

import base64
from hashlib import sha256
from http.client import HTTPConnection, HTTPException
import json
import os
from pathlib import Path
import queue
import sys
import threading
import time
import uuid

import psycopg

HANDLERS = ("bind_actor", "unbind_actor", "chat_as")
ACTIONS = frozenset((
    "list_scopes", "get_scope", "open_dm", "send_message", "get_message", "read_history",
    "create_group", "invite_member", "remove_member", "set_member_permissions", "leave_group", "get_receipt",
))
REJECTED = (ValueError, TypeError, LookupError, OSError, HTTPException, RecursionError, OverflowError)


def check(ok):
    if not ok:
        raise ValueError("invalid Chat gateway request")


def dump(value):
    return json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=False, allow_nan=False)


def digest(*values):
    return sha256(dump(values).encode()).hexdigest()


def identity(s):
    check(isinstance(s, str) and 0 < len(s) <= 512 and not any(c.isspace() or ord(c) < 32 for c in s))
    return s


class Gateway:
    def __init__(self, cfg, db):
        self.db = db
        self.issuer = identity(cfg["issuer"])
        self.operator = cfg["operator"]
        check(isinstance(self.operator, str) and self.operator and not self.operator.startswith("anonymous:"))
        self.gateway = digest("chat-gateway", identity(cfg["deployment"]), identity(cfg["view_id"]), self.issuer)
        self.token = Path(cfg["token_file"])
        self.port = cfg["port"]
        self.interval = cfg.get("reconcile_ms", 500) / 1000
        check(self.token.is_absolute() and type(self.port) is int and 0 < self.port <= 65535)
        check(0.1 <= self.interval <= 600)
        self.pending = {}
        self.next_poll = 0
        self.after = ("", "")
        # One PostgreSQL session owns all bindings and checkpoints. Losing it
        # ends this worker. A replacement resumes with the previous operator.
        with db.transaction():
            check(db.execute("SELECT pg_try_advisory_lock(hashtextextended(%s, 1))",
                             (self.gateway,)).fetchone()[0])
            db.execute("SELECT pg_advisory_xact_lock(hashtextextended('loom.chat.schema', 0))")
            db.execute("""CREATE TABLE IF NOT EXISTS gateway_bindings (
                gateway TEXT, subject TEXT, actor TEXT NOT NULL, view TEXT NOT NULL UNIQUE,
                active BOOLEAN NOT NULL, PRIMARY KEY(gateway,subject))""")
            db.execute("INSERT INTO operators VALUES (%s,%s) ON CONFLICT DO NOTHING",
                       (self.gateway, self.operator))
            check(db.execute("SELECT identity FROM operators WHERE view=%s",
                             (self.gateway,)).fetchone() == (self.operator,))

    def actor(self, subject):
        return {"issuer": self.issuer, "subject": identity(subject)}

    def rpc(self, subject, action, args, key=None):
        check(action in ACTIONS and isinstance(args, dict))
        allow_missing = False
        if action == "get_receipt":
            args = args.copy()
            allow_missing = args.pop("allow_missing", False)
            check(type(allow_missing) is bool)
        token = self.token.read_text(encoding="ascii").strip()
        check(len(token) >= 16 and token.isprintable() and not any(c.isspace() for c in token))
        actor = base64.urlsafe_b64encode(dump(self.actor(subject)).encode()).decode().rstrip("=")
        headers = {"Authorization": "Bearer " + token, "X-Loom-Actor": actor,
                   "Content-Type": "application/json"}
        if key and action in ("send_message", "create_group", "invite_member") and "idempotency_key" not in args:
            headers["Idempotency-Key"] = key
        conn = HTTPConnection("127.0.0.1", self.port, timeout=5)
        try:
            path = "/api/receipts" if action == "get_receipt" else "/api/action/" + action
            conn.request("POST", path, dump(args).encode(), headers)
            response = conn.getresponse()
            if allow_missing and response.status == 404:
                check(json.loads(response.read(1024)) == {"error": "not found"})
                return {"found": False}
            check(response.status == 200)
            raw = response.read(950000)
            if len(raw) < 950000:
                return json.loads(raw)
        finally:
            conn.close()
        # A legal history page can exceed the OI frame size. Request a
        # smaller page from Chat so its cursor and has_more remain correct.
        limit = args.get("limit", 40)
        check(action in ("read_history", "list_scopes") and type(limit) is int and limit > 1)
        return self.rpc(subject, action, dict(args, limit=limit // 2))

    def invoke(self, frame):
        ctx, handler, args = frame["context"], frame["handler"], frame["input"]
        check(ctx["access_identity"] == self.operator and handler in HANDLERS)
        subject = identity(args["subject"])
        if handler == "chat_as":
            check(set(args) == {"subject", "action", "arguments"})
            check(self.db.execute("""SELECT 1 FROM gateway_bindings
                WHERE gateway=%s AND subject=%s AND active""", (self.gateway, subject)).fetchone())
            result = self.rpc(subject, args["action"], args["arguments"], ctx.get("idempotency_key"))
            if args["action"] in ("send_message", "create_group", "invite_member", "set_member_permissions"):
                self.next_poll = 0
            return result
        check(set(args) == {"subject"})
        active = handler == "bind_actor"
        actor = self.actor(subject)
        if active:
            self.db.execute("""INSERT INTO gateway_bindings VALUES (%s,%s,%s,%s,TRUE)
                ON CONFLICT(gateway,subject) DO UPDATE SET active=TRUE WHERE NOT gateway_bindings.active""",
                (self.gateway, subject, dump(actor), digest(self.gateway, subject)))
            self.next_poll = 0
        else:
            self.db.execute("UPDATE gateway_bindings SET active=FALSE WHERE gateway=%s AND subject=%s",
                            (self.gateway, subject))
        return {"actor": actor, "active": active}

    def send(self, frame):
        raw = dump(frame)
        check(len(raw.encode()) < 1000000)
        print(raw, flush=True)

    def receive(self, frame):
        call = frame.get("call_id")
        if frame["type"] in ("result", "error"):
            previous = self.pending.pop(call, None)
            if not previous:
                return
            view, scope, pos, eid, _ = previous
            result = frame.get("result") or {}
            if frame["type"] == "result" and result.get("accepted") and result.get("event_id") == eid:
                self.db.execute("""INSERT INTO coverage VALUES (%s,%s,%s,%s,NULL)
                    ON CONFLICT(view,scope) DO UPDATE SET position=greatest(coverage.position,excluded.position),
                    checked_at_ms=excluded.checked_at_ms,gap=NULL""",
                    (view, scope, pos, int(time.time()*1000)))
                self.next_poll = 0
            else:
                self.gap(view, scope)
        elif frame["type"] == "invoke":
            try:
                self.send({"type": "result", "call_id": call, "result": self.invoke(frame)})
            except REJECTED:
                self.send({"type": "error", "call_id": call, "error": {
                    "code": "CHAT_UNAVAILABLE", "message": "Chat operation denied or unconfirmed"}})

    def gap(self, view, scope):
        self.db.execute("""INSERT INTO coverage VALUES (%s,%s,0,0,'unconfirmed')
                    ON CONFLICT(view,scope) DO UPDATE SET gap=excluded.gap""", (view, scope))

    def pump(self):
        now = time.monotonic()
        if now < self.next_poll:
            return
        self.next_poll = now + self.interval
        for call, (view, scope, _, _, deadline) in list(self.pending.items()):
            if now >= deadline:
                self.gap(view, scope)
                del self.pending[call]
        # One indexed candidate scan for the gateway, not a stream, thread or
        # connection per actor. The HTTP service still authorizes every read.
        rows = self.db.execute("""SELECT b.subject,b.view,m.scope,GREATEST(m.notify_after,COALESCE(c.position,0))
            FROM gateway_bindings b JOIN members m ON m.actor=b.actor
            JOIN scopes s ON s.id=m.scope
            LEFT JOIN coverage c ON c.view=b.view AND c.scope=m.scope
            WHERE b.gateway=%s AND b.active AND m.active=1 AND m.rights::jsonb ? 'read'
              AND s.last_position>GREATEST(m.notify_after,COALESCE(c.position,0)) AND (b.subject,m.scope)>(%s,%s)
            ORDER BY b.subject,m.scope LIMIT 64""", (self.gateway, *self.after)).fetchall()
        waiting = {(v, s) for v, s, *_ in self.pending.values()}
        for subject, view, scope, pos in rows:
            if len(self.pending) >= 32:
                return
            self.after = subject, scope
            if (view, scope) in waiting:
                continue
            try:
                page = self.rpc(subject, "read_history", {"scope_id": scope, "after": pos, "limit": 1})
                msg = page["messages"][0]
                check(msg["scope_id"] == scope and msg["position"] > pos)
                locator = {k: msg[k] for k in ("scope_id", "message_id", "position")}
                eid = "msg_" + digest(view, scope, msg["message_id"])
                call = "handoff_" + uuid.uuid4().hex
                self.pending[call] = view, scope, msg["position"], eid, time.monotonic()+6
                self.send({"type": "publish", "call_id": call, "event": "message_received",
                           "event_id": eid, "payload": dict(locator, subject=subject)})
            except REJECTED:
                self.gap(view, scope)
        if len(rows) < 64:
            self.after = ("", "")
        else:
            self.next_poll = 0

    def run(self):
        # Single actor for commands, publications and acks. No nested blocking
        # wait for an OIS receipt that would prevent normal Chat requests.
        inbox = queue.Queue(maxsize=128)

        def reader():
            try:
                for line in sys.stdin:
                    frame = json.loads(line)
                    if frame["type"] in ("shutdown", "stop"):
                        break
                    inbox.put(frame)
            finally:
                inbox.put(None)

        threading.Thread(target=reader, daemon=True).start()
        self.send({"type": "ready", "protocol": 1, "handlers": HANDLERS})
        while True:
            try:
                frame = inbox.get(timeout=max(0, self.next_poll-time.monotonic()))
                if frame is None:
                    return
                self.receive(frame)
            except queue.Empty:
                pass
            self.pump()


if __name__ == "__main__":
    try:
        hello = json.loads(sys.stdin.readline())
        check(hello["type"] == "start" and hello["protocol"] == 1)
        cfg = hello["config"]
        file = Path(cfg["database_url_file"])
        check(file.is_absolute())
        url = file.read_text(encoding="utf8").strip()
        check(url.startswith(("postgresql://", "postgres://")))
        with psycopg.connect(url, autocommit=True, connect_timeout=4,
                             application_name="loom-chat-gateway") as db:
            Gateway(cfg, db).run()
    except (Exception, SystemExit):
        raise SystemExit("Chat gateway unavailable") from None
