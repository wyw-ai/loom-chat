"""One OIC worker per receiver. Only operator bindings and coverage use SQL directly."""

import base64
from contextlib import closing, contextmanager
import json
import os
import sys
import threading
import time
import uuid
from hashlib import sha256
from http.client import HTTPConnection, HTTPException
from pathlib import Path
from queue import Empty, Queue

import psycopg

ACTIONS = (
    "list_scopes",
    "get_scope",
    "open_dm",
    "send_message",
    "get_message",
    "read_history",
    "create_group",
    "invite_member",
    "remove_member",
    "set_member_permissions",
    "leave_group",
)
ERRORS = (
    ValueError,
    TypeError,
    LookupError,
    OSError,
    HTTPException,
    RecursionError,
    OverflowError,
)


def require(condition):
    if not condition:
        raise ValueError("invalid Chat binding or receipt")


def dump(v):
    return json.dumps(
        v, sort_keys=True, separators=(",", ":"), ensure_ascii=False, allow_nan=False
    )


def digest(*v):
    return sha256(dump(v).encode()).hexdigest()


def service_url(cfg, name, env_var, schemes):
    if name in cfg:
        path = Path(cfg[name])
        require(path.is_absolute())
        value = path.read_text(encoding="utf-8").strip()
    else:
        value = os.getenv(env_var, "").strip()
    require(value.startswith(schemes) and not any(c.isspace() for c in value))
    return value


class Adapter:
    def __init__(self, cfg):
        self.operator = cfg["operator"]
        actor = cfg["actor"]
        require(
            set(actor) == {"issuer", "subject"}
            and self.operator
            and not self.operator.startswith("anonymous:")
        )
        self.actor = base64.urlsafe_b64encode(dump(actor).encode()).decode().rstrip("=")
        require(cfg["deployment"] and cfg["view_id"])
        self.view = digest(cfg["deployment"], cfg["view_id"], actor)
        require("db" not in cfg)
        self.database = service_url(
            cfg,
            "database_url_file",
            "LOOM_DATABASE_URL",
            ("postgresql://", "postgres://"),
        )
        self.token = Path(cfg["token_file"])
        require(self.token.is_absolute())
        self.port = cfg["port"]
        self.interval = cfg.get("reconcile_ms", 5000) / 1000
        require(
            type(self.port) is int
            and 0 < self.port < 65536
            and 0.2 <= self.interval <= 600
        )
        self.lock = threading.Lock()
        self.wake = threading.Event()
        self.progress = threading.Event()
        self.end = threading.Event()
        self.pending = {}
        self.lock_key = int.from_bytes(
            bytes.fromhex(self.view[:16]), "big", signed=True
        )

    @contextmanager
    def owner(self):
        # Keep all coverage I/O on the lock session. A disconnected worker
        # cannot reconnect and advance a replacement's position.
        with psycopg.connect(
            self.database,
            autocommit=True,
            connect_timeout=4,
            application_name="loom-chat-oiapp",
        ) as db:
            require(
                db.execute(
                    "SELECT pg_try_advisory_lock(%s)", (self.lock_key,)
                ).fetchone()[0]
            )
            with db.transaction():
                db.execute(
                    "SELECT pg_advisory_xact_lock(hashtextextended('loom.chat.schema', 0))"
                )
                db.execute("""CREATE TABLE IF NOT EXISTS coverage(
                    view TEXT, scope TEXT, position BIGINT NOT NULL,
                    checked_at_ms BIGINT NOT NULL, gap TEXT, PRIMARY KEY(view,scope))""")
                db.execute("""CREATE TABLE IF NOT EXISTS operators(
                    view TEXT PRIMARY KEY, identity TEXT NOT NULL)""")
                db.execute(
                    "INSERT INTO operators VALUES(%s,%s) ON CONFLICT DO NOTHING",
                    (self.view, self.operator),
                )
                require(
                    db.execute(
                        "SELECT identity FROM operators WHERE view=%s", (self.view,)
                    ).fetchone()[0]
                    == self.operator
                )
                db.execute(
                    "INSERT INTO coverage VALUES(%s,'',0,0,'not checked') ON CONFLICT DO NOTHING",
                    (self.view,),
                )
            self._lease = db
            yield

    def check_owner(self):
        # pg_locks splits a single bigint advisory key across two OIDs.
        if (
            self.end.is_set()
            or not self._lease.execute(
                """SELECT 1 FROM pg_locks WHERE pid=pg_backend_pid()
               AND locktype='advisory' AND mode='ExclusiveLock' AND granted AND objsubid=1
               AND ((classid::bigint << 32) | objid::bigint)=%s""",
                (self.lock_key,),
            ).fetchone()
        ):
            raise psycopg.OperationalError("Chat view lock lost")

    def watch_owner(self):
        while not self.end.wait(1):
            self.check_owner()

    def background(self, task):
        try:
            task()
        except psycopg.Error:
            # The OIC input loop may block indefinitely on stdin. A failed
            # lease must stop the entire worker, including a bundled server.
            if not self.end.is_set():
                os._exit(1)

    def headers(self):
        self.check_owner()
        secret = self.token.read_text(encoding="ascii").strip()
        require(len(secret) >= 16 and not any(c.isspace() for c in secret))
        return {
            "Authorization": "Bearer " + secret,
            "X-Loom-Actor": self.actor,
            "Content-Type": "application/json",
        }

    def rpc(self, method, args, key=None):
        require(method in ACTIONS)
        headers = self.headers()
        if (
            key
            and method in ("create_group", "invite_member", "send_message")
            and "idempotency_key" not in args
        ):
            headers["Idempotency-Key"] = key
        conn = HTTPConnection("127.0.0.1", self.port, timeout=5)
        try:
            conn.request("POST", "/api/action/" + method, dump(args).encode(), headers)
            reply = conn.getresponse()
            require(reply.status == 200)
            data = reply.read(950000)
            require(len(data) < 950000)
            return json.loads(data)
        finally:
            conn.close()

    def send(self, frame):
        raw = dump(frame)
        require(len(raw.encode()) < 1000000)
        with self.lock:
            self.check_owner()
            print(raw, flush=True)

    def listen(self):
        while not self.end.is_set():
            conn = HTTPConnection("127.0.0.1", self.port, timeout=20)
            try:
                conn.request(
                    "GET",
                    "/api/stream?subscription=" + self.view,
                    headers=self.headers(),
                )
                reply = conn.getresponse()
                require(reply.status == 200)
                generation = reply.getheader("X-Loom-Generation")
                require(generation)
                self.wake.set()
                eid = None
                while not self.end.is_set():
                    line = reply.readline(8192)
                    if not line:
                        break
                    if line.startswith(b"id: "):
                        eid = line[4:].strip().decode()
                    if line.startswith(b"data:"):
                        require(eid)
                        self.wake.set()
                        self.acknowledge(
                            generation, eid, json.loads(line[5:])["params"]
                        )
                        eid = None
            except ERRORS:
                pass
            finally:
                conn.close()
            self.end.wait(1)

    def acknowledge(self, generation, eid, pointer):
        # A stream hint is not proof of OIS admission. Only advance the
        # subscription once contiguous coverage includes this exact position.
        scope, position = pointer["scope_id"], pointer["position"]
        until = time.monotonic() + 12
        while not self.end.is_set():
            self.progress.clear()
            covered = self._lease.execute(
                "SELECT position FROM coverage WHERE view=%s AND scope=%s",
                (self.view, scope),
            ).fetchone()
            if covered and covered[0] >= position:
                break
            require(time.monotonic() < until)
            self.progress.wait(0.5)
        else:
            return
        msg = self.rpc("get_message", {"message_id": pointer["message_id"]})
        require(msg["scope_id"] == scope and msg["position"] == position)
        request = {"subscription": self.view, "generation": generation, "event_id": eid}
        with closing(HTTPConnection("127.0.0.1", self.port, timeout=5)) as conn:
            conn.request(
                "POST", "/api/stream/ack", dump(request).encode(), self.headers()
            )
            response = conn.getresponse()
            require(response.status == 200)
            require(
                json.loads(response.read(4096))
                == {"acknowledged": True, "event_id": eid}
            )

    def publish(self, scope, locator):
        mid = locator["message_id"]
        # Re-check current read permission before every publish or retry.
        msg = self.rpc("get_message", {"message_id": mid})
        require(
            scope == msg["scope_id"] and all(msg[k] == v for k, v in locator.items())
        )
        eid = "msg_" + digest(self.view, scope, mid)
        call = "handoff_" + uuid.uuid4().hex
        q = self.pending[call] = Queue(1)
        try:
            self.send(
                {
                    "type": "publish",
                    "call_id": call,
                    "event_id": eid,
                    "event": "message_received",
                    "payload": locator,
                }
            )
            try:
                receipt = q.get(timeout=6)
            except Empty:
                raise ValueError("unknown publication outcome") from None
            require(receipt.get("accepted") and receipt.get("event_id") == eid)
        finally:
            self.pending.pop(call, None)

    def mark(self, scope, gap):
        self._lease.execute(
            """INSERT INTO coverage VALUES(%s,%s,0,%s,%s) ON CONFLICT(view,scope)
               DO UPDATE SET gap=excluded.gap, checked_at_ms=CASE WHEN excluded.gap IS NULL
                   THEN excluded.checked_at_ms ELSE coverage.checked_at_ms END""",
            (self.view, scope, 0 if gap else int(time.time() * 1000), gap),
        )

    def repair(self, scope):
        previous = self._lease.execute(
            "SELECT position FROM coverage WHERE view=%s AND scope=%s",
            (self.view, scope),
        ).fetchone()
        after = previous[0] if previous else 0
        page = self.rpc(
            "read_history", {"scope_id": scope, "after": after, "limit": 10}
        )
        for item in page["messages"]:
            require(item["scope_id"] == scope and item["position"] > after)
            self.publish(
                scope, {k: item[k] for k in ("scope_id", "message_id", "position")}
            )
            self.check_owner()
            after = item["position"]
            self._lease.execute(
                """INSERT INTO coverage VALUES(%s,%s,%s,0,NULL) ON CONFLICT(view,scope)
                   DO UPDATE SET position=greatest(coverage.position,excluded.position)""",
                (self.view, scope, after),
            )
            self.progress.set()
        if page["has_more"]:
            require(page["messages"])
            self.wake.set()
        else:
            self.mark(scope, None)

    def reconcile(self):
        while not self.end.is_set():
            self.wake.clear()
            try:
                cursor = None
                seen = set()
                while not self.end.is_set():
                    args = {"limit": 20}
                    if cursor:
                        args["cursor"] = cursor
                    page = self.rpc("list_scopes", args)
                    for info in page["scopes"]:
                        sid = info["scope_id"]
                        seen.add(sid)
                        try:
                            self.repair(sid)
                        except ERRORS:
                            self.mark(sid, "unconfirmed delivery or visibility")
                    new = page["next_cursor"]
                    if not new:
                        break
                    require(new != cursor)
                    cursor = new
                gone = self._lease.execute(
                    "SELECT scope FROM coverage WHERE view=%s AND scope<>''",
                    (self.view,),
                ).fetchall()
                for (scope,) in gone:
                    if scope not in seen:
                        self.mark(scope, "not visible")
                self.mark("", None)
            except ERRORS:
                self.mark("", "discovery unavailable")
            self.wake.wait(self.interval)

    def run(self):
        try:
            self.send({"type": "ready", "protocol": 1, "handlers": ACTIONS})
            for task in (self.watch_owner, self.listen, self.reconcile):
                threading.Thread(
                    target=self.background, args=(task,), daemon=True
                ).start()
            self.handle_input()
        finally:
            self.end.set()
            self.wake.set()
            self.progress.set()

    def handle_input(self):
        for line in sys.stdin:
            f = json.loads(line)
            call = f.get("call_id")
            if f["type"] in ("shutdown", "stop"):
                break
            if f["type"] in ("error", "result"):
                q = self.pending.get(call)
                if q and q.empty():
                    q.put_nowait(f.get("result") or {})
            if f["type"] != "invoke":
                continue
            try:
                require(f["context"]["access_identity"] == self.operator)
                result = self.rpc(
                    f["handler"],
                    f.get("input", {}),
                    f["context"].get("idempotency_key"),
                )
                self.send({"type": "result", "call_id": call, "result": result})
            except ERRORS:
                self.send(
                    {
                        "type": "error",
                        "call_id": call,
                        "error": {
                            "code": "CHAT_UNAVAILABLE",
                            "message": "Chat operation denied or unconfirmed",
                        },
                    }
                )


if __name__ == "__main__":
    try:
        first = json.loads(sys.stdin.readline())
        require(first["type"] == "start" and first["protocol"] == 1)
        adapter = Adapter(first["config"])
        with adapter.owner():
            adapter.run()
    except (Exception, SystemExit):
        raise SystemExit("Loom Chat worker failed") from None
