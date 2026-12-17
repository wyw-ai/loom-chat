"""Loom Chat. SQLite is authoritative for membership, author, sequence and receipts."""
from datetime import datetime, timezone
from hashlib import sha256
import json
from pathlib import Path
import sqlite3
import uuid


ACTIONS = ("list_scopes", "get_scope", "open_dm", "send_message", "get_message", "read_history",
           "create_group", "invite_member", "remove_member", "set_member_permissions", "leave_group")
BASIC = {"read", "send"}
ALL = BASIC | {"invite", "remove", "manage"}


class Error(Exception):
    def __init__(self, status, message):
        self.status = status
        super().__init__(message)


def check(cond, status=400, error="invalid request"):
    if not cond:
        raise Error(status, error)


def fields(obj, required, optional=""):
    check(isinstance(obj, dict) and set(required.split()) <= obj.keys()
          and obj.keys() <= set((required + " " + optional).split()))
    return obj


def text(val, size=512):
    check(isinstance(val, str) and val.strip() and len(val) <= size and "\0" not in val)
    return val


def number(v, lower=0, upper=9007199254740991):
    check(type(v) is int and lower <= v <= upper)
    return v


def dump(value):
    return json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=False, allow_nan=False)


def actor(data):
    fields(data, "issuer subject")
    for s in data.values():
        check(not any(c.isspace() or ord(c) < 32 for c in text(s)))
    return dump(data)


def actors(arr):
    check(isinstance(arr, list) and len(arr) <= 256)
    ids = [actor(a) for a in arr]
    check(len(ids) == len(set(ids)))
    return ids


def ident(prefix):
    return prefix + "_" + uuid.uuid4().hex


def open_db(path):
    db = sqlite3.connect(path, isolation_level=None, timeout=10)
    db.row_factory = sqlite3.Row
    db.execute("PRAGMA foreign_keys=ON")
    return db


def initialize(path, store=None):
    Path(path).parent.mkdir(parents=True, exist_ok=True)
    db = store.open(path) if store else open_db(path)
    try:
        db.executescript(Path(__file__).with_name("schema.sql").read_text(encoding="utf-8"))
        if store:
            store.call("init")
        mode = "core" if store else "sqlite"
        # Already committed events in a pre-subscription database were live
        # before this cutover. Never replay the entire archive into a gateway.
        db.execute("""INSERT OR IGNORE INTO chat_runtime
                   VALUES(1,?,(SELECT COALESCE(MAX(seq),0) FROM events))""", (mode,))
        if db.execute("SELECT mode FROM chat_runtime WHERE singleton=1").fetchone()[0] != mode:
            raise RuntimeError("Chat store mode mismatch")
    finally:
        db.close()


def locator(msg):
    return {k: msg[k] for k in ("message_id", "scope_id", "position")}


def ready(chat):
    return chat.one("SELECT ready FROM chat_runtime WHERE singleton=1")[0]


def events(chat, scope, after, end):
    if scope:
        return chat.db.execute(
            "SELECT * FROM events WHERE scope=? AND seq>? AND seq<=? ORDER BY seq LIMIT 100",
            (scope, after, end),
        ).fetchall()
    return chat.db.execute(
        "SELECT * FROM events WHERE seq>? AND seq<=? ORDER BY seq LIMIT 100", (after, end)
    ).fetchall()


class Subscription:
    """One durable, actor-bound delivery at a time. Connections can be replaced."""

    def __init__(self, chat, name, scope=None):
        self.chat = chat
        self.scope = None if scope is None else text(scope)
        self.key = (chat.caller, self.scope or "", text(name, 128))

    def state(self, generation):
        record = self.chat.one(
            "SELECT * FROM subscriptions WHERE actor=? AND scope=? AND name=?", *self.key
        )
        check(record and record["generation"] == generation, 409, "subscription replaced")
        return record

    def claim(self):
        db = self.chat.db
        generation = ident("stream")
        db.execute("BEGIN IMMEDIATE")
        try:
            if self.scope:
                self.chat.verify(self.scope, "read")
            # First connection: start live, use history for prior messages.
            # On takeover retain both the cursor and the exact in-flight ID.
            db.execute(
                """INSERT INTO subscriptions(actor,scope,name,generation,cursor)
                   VALUES(?,?,?,?,(SELECT COALESCE(MAX(seq),0) FROM events))
                   ON CONFLICT(actor,scope,name) DO UPDATE SET generation=excluded.generation""",
                (*self.key, generation),
            )
            db.commit()
            return generation
        except BaseException:
            db.rollback()
            raise

    def next_event(self, generation, sent):
        chat, db = self.chat, self.chat.db
        state = self.state(generation)
        if self.scope:
            chat.verify(self.scope, "read")
        if (sent and state["inflight"] == sent) or ready(chat) <= state["cursor"]:
            return None
        db.execute("BEGIN IMMEDIATE")
        try:
            state = self.state(generation)
            end = ready(chat)
            rows = events(chat, self.scope, state["cursor"], end)
            item, cursor = None, state["cursor"]
            for row in rows:
                try:
                    chat.verify(row["scope"], "read")
                except Error:
                    if self.scope:
                        raise
                    # All-scope subscriptions skip unreadable events, even
                    # when they were visible at the time of a previous push.
                    cursor = row["seq"]
                    continue
                item = row
                break
            if not item and len(rows) < 100:
                cursor = end
            db.execute(
                "UPDATE subscriptions SET cursor=?,inflight=? WHERE actor=? AND scope=? AND name=?",
                (cursor, item["event_id"] if item else None, *self.key),
            )
            db.commit()
            return item
        except BaseException:
            db.rollback()
            raise

    @classmethod
    def acknowledge(cls, chat, args):
        fields(args, "subscription generation event_id", "scope_id")
        sub = cls(chat, args["subscription"], args.get("scope_id"))
        eid = text(args["event_id"])
        chat.db.execute("BEGIN IMMEDIATE")
        try:
            state = sub.state(text(args["generation"]))
            check(eid in (state["inflight"], state["last_ack"]), 409, "unexpected event")
            event = chat.one("SELECT scope,seq FROM events WHERE event_id=?", eid)
            chat.verify(event["scope"], "read")
            if state["inflight"] == eid:
                chat.db.execute(
                    """UPDATE subscriptions SET cursor=?,inflight=NULL,last_ack=?
                       WHERE actor=? AND scope=? AND name=?""",
                    (event["seq"], eid, *sub.key),
                )
            chat.db.commit()
            return {"event_id": eid, "acknowledged": True}
        except BaseException:
            chat.db.rollback()
            raise


class Chat:
    def __init__(self, db, caller):
        self.db = db
        self.caller = actor(caller)

    def one(self, sql, *args):
        return self.db.execute(sql, args).fetchone()

    def call(self, action, args, delegated=None, key=None):
        check(action in (*ACTIONS, "authorize", "get_authorization", "get_receipt"), 404, "unknown action")
        check(delegated is None or action in ("send_message", "get_receipt"), 403, "delegation only permits sending")
        if delegated is not None:
            fields(delegated, "ref revision")
        if key is not None:
            text(key)
            if action == "send_message":
                check(args.setdefault("idempotency_key", key) == key)
                key = None
            else:
                check(action in ("create_group", "invite_member"), 400, "unsupported idempotency header")
        self.delegated = delegated
        read = action in ("get_scope", "list_scopes", "get_message", "read_history", "get_receipt", "get_authorization")
        # A concurrent remove/permission change and send have an unambiguous order.
        self.db.execute("BEGIN" if read else "BEGIN IMMEDIATE")
        try:
            if key:
                fingerprint = sha256(dump(args).encode()).hexdigest()
                saved = self.one("SELECT * FROM membership_receipts WHERE caller=? AND action=? AND key=?",
                                 self.caller, action, key)
                if saved:
                    prior = json.loads(saved["result"])
                    self.verify(prior["scope_id"], "manage" if action == "create_group" else "invite")
                    check(fingerprint == saved["fingerprint"],409,"idempotency conflict")
                    self.db.commit()
                    return prior
            result = getattr(self, action)(args)
            if key:
                self.db.execute("INSERT INTO membership_receipts VALUES(?,?,?,?,?)",
                                (self.caller,action,key,fingerprint,dump(result)))
            self.db.commit()
            return result
        except BaseException:
            self.db.rollback()
            raise

    def member(self, scope, who):
        return self.one("SELECT * FROM members WHERE scope=? AND actor=? AND active=1", scope, who)

    def verify(self, scope, right, who=None):
        m = self.member(text(scope), who or self.caller)
        check(m and right in json.loads(m["rights"]), 404, "not found")
        return m

    def group(self, scope, right):
        me = self.verify(scope, right)
        check(self.one("SELECT pair FROM scopes WHERE id=?", scope)["pair"] is None)
        return set(json.loads(me["rights"]))

    @staticmethod
    def describe(m):
        return {"actor": json.loads(m["actor"]), "permissions": json.loads(m["rights"]),
                "active": bool(m["active"]), "revision": m["revision"]}

    def put_member(self, scope, who, rights, active=True):
        self.db.execute("""INSERT INTO members VALUES(?,?,?,?,1)
            ON CONFLICT(scope,actor) DO UPDATE SET rights=excluded.rights,
              active=excluded.active,revision=members.revision+1""",
                        (scope, who, dump(sorted(rights)), int(active)))
        row = self.one("SELECT * FROM members WHERE scope=? AND actor=?", scope, who)
        return {"scope_id": scope, **self.describe(row)}

    def info(self, scope):
        me = self.verify(scope, "read")
        s = self.one("SELECT * FROM scopes WHERE id=?", scope)
        members = []
        for row in self.db.execute("SELECT * FROM members WHERE scope=? AND active=1 ORDER BY actor", (scope,)):
            if row["actor"] == self.caller or "manage" in json.loads(me["rights"]):
                members.append(self.describe(row))
            else:
                members.append({"actor": json.loads(row["actor"])})
        return dict(scope_id=scope, title=s["title"], kind="dm" if s["pair"] else "group",
                    members=members, permissions=json.loads(me["rights"]))

    def list_scopes(self, args):
        fields(args, "", "query limit cursor")
        limit = number(args.get("limit", 40), 1, 100)
        q = text(args["query"]).casefold() if "query" in args else ""
        cursor = text(args["cursor"]) if "cursor" in args else ""
        values = []
        for m in self.db.execute("""SELECT scope,rights FROM members
                WHERE actor=? AND active=1 AND scope>? ORDER BY scope""", (self.caller, cursor)):
            if "read" not in json.loads(m["rights"]):
                continue
            item = self.info(m["scope"])
            if q and not any(q in value.casefold() for value in
                    [item["title"]] + [v for x in item["members"] for v in x["actor"].values()]):
                continue
            values.append(item)
            if len(values) > limit:
                break
        return {"scopes": values[:limit], "next_cursor": values[limit-1]["scope_id"] if len(values) > limit else None}

    def get_scope(self, args):
        return self.info(fields(args, "scope_id")["scope_id"])

    def dm(self, first, second, create):
        check(first != second)
        pair = dump(sorted([first, second]))
        row = self.one("SELECT id FROM scopes WHERE pair=?", pair)
        if row:
            return row["id"]
        check(create, 404, "not found")
        scope = ident("scope")
        self.db.execute("INSERT INTO scopes(id,pair,title) VALUES(?,?,'')", (scope, pair))
        for who in (first, second):
            self.put_member(scope, who, BASIC)
        return scope

    def open_dm(self, args):
        peer = actor(fields(args, "peer")["peer"])
        return {"scope_id": self.dm(self.caller, peer, True)}

    def create_group(self, args):
        fields(args, "title", "members")
        initial = actors(args.get("members", []))
        scope = ident("scope")
        self.db.execute("INSERT INTO scopes(id,title) VALUES(?,?)", (scope, text(args["title"], 200)))
        self.put_member(scope, self.caller, ALL)
        for who in initial:
            if who != self.caller:
                self.put_member(scope, who, BASIC)
        return self.info(scope)

    def invite_member(self, args):
        fields(args, "scope_id actor")
        scope, who = text(args["scope_id"]), actor(args["actor"])
        rights = self.group(scope, "invite")
        check(BASIC <= rights, 403, "invitation exceeds rights")
        check(not self.member(scope, who), 409, "already a member")
        return self.put_member(scope, who, BASIC)

    def remove_member(self, args):
        fields(args, "scope_id actor")
        scope, who = text(args["scope_id"]), actor(args["actor"])
        rights = self.group(scope, "remove")
        target = self.member(scope, who)
        check(target and who != self.caller and set(json.loads(target["rights"])) <= rights,
              403, "cannot remove member")
        return self.put_member(scope, who, [], False)

    def set_member_permissions(self, args):
        fields(args, "scope_id actor permissions expected_revision")
        scope, who = text(args["scope_id"]), actor(args["actor"])
        rights = self.group(scope, "manage")
        requested = args["permissions"]
        check(isinstance(requested, list) and all(isinstance(r, str) for r in requested))
        assigned = set(requested)
        check("read" in assigned or not assigned, 400, "active rights require read")
        current = self.member(scope, who)
        check(current and assigned <= rights and set(json.loads(current["rights"])) <= rights, 403, "insufficient rights")
        check(number(args["expected_revision"]) == current["revision"], 409, "stale membership")
        return self.put_member(scope, who, assigned)

    def leave_group(self, args):
        scope = text(fields(args, "scope_id")["scope_id"])
        check(self.member(scope, self.caller) and self.one("SELECT pair FROM scopes WHERE id=?", scope)["pair"] is None,
              404, "not found")
        return self.put_member(scope, self.caller, [], False)

    def get_message(self, args):
        message_id = text(fields(args, "message_id")["message_id"])
        row = self.one("SELECT * FROM messages WHERE id=?", message_id)
        check(row, 404, "not found")
        self.verify(row["scope"], "read")
        return json.loads(row["doc"])

    def read_history(self, args):
        fields(args, "scope_id", "after limit")
        scope = text(args["scope_id"])
        self.verify(scope, "read")
        after, limit = number(args.get("after", 0)), number(args.get("limit", 40), 1, 100)
        rows = self.db.execute("""SELECT doc FROM messages WHERE scope=? AND position>?
                                  ORDER BY position LIMIT ?""", (scope, after, limit+1)).fetchall()
        return {"messages": [json.loads(r[0]) for r in rows[:limit]], "has_more": len(rows) > limit}

    def authorize(self, args):
        fields(args, "caller scope_id active expected_revision")
        scope, caller = text(args["scope_id"]), actor(args["caller"])
        check(caller != self.caller and type(args["active"]) is bool)
        if args["active"]:
            self.verify(scope, "send")
        old = self.one("SELECT * FROM delegations WHERE author=? AND scope=? AND caller=?", self.caller, scope, caller)
        rev = number(args["expected_revision"])
        check((old["revision"] if old else 0) == rev, 409, "stale authorization")
        ref = old["id"] if old else ident("grant")
        self.db.execute("""INSERT INTO delegations VALUES(?,?,?,?,?,?) ON CONFLICT(id)
            DO UPDATE SET revision=excluded.revision,active=excluded.active""",
                        (ref, scope, self.caller, caller, rev+1, int(args["active"])))
        return self.get_authorization({"ref": ref})

    def get_authorization(self, args):
        ref = text(fields(args, "ref")["ref"])
        item = self.one("SELECT * FROM delegations WHERE id=? AND author=?", ref, self.caller)
        check(item, 404, "not found")
        return {"ref": ref, "revision": item["revision"], "active": bool(item["active"]),
                "scope_id": item["scope"], "caller": json.loads(item["caller"])}

    def address(self, args, create):
        author, scope = self.caller, None
        if self.delegated:
            fields(self.delegated, "ref revision")
            grant = self.one("SELECT * FROM delegations WHERE id=? AND caller=? AND active=1",
                             text(self.delegated["ref"]), self.caller)
            check(grant and number(self.delegated["revision"],1) == grant["revision"], 403, "delegation unavailable")
            author, scope = grant["author"], grant["scope"]
        check(args.keys() & {"scope_id", "reply_to", "to"})
        if "scope_id" in args:
            sid = text(args["scope_id"])
            check(not scope or scope == sid, 403, "invalid scope")
            scope = sid
        if "reply_to" in args:
            reply = self.get_message({"message_id": args["reply_to"]})
            check(not scope or scope == reply["scope_id"], 400, "inconsistent address")
            scope = reply["scope_id"]
        if "to" in args:
            dm = self.dm(author, actor(args["to"]), create and not scope)
            check(not scope or scope == dm, 400, "inconsistent address")
            scope = dm
        self.verify(scope, "send", author)
        pair = self.one("SELECT pair FROM scopes WHERE id=?", scope)["pair"]
        destination = "dm:" + next(a for a in json.loads(pair) if a != author) if pair else "group:" + scope
        return author, scope, destination

    def receipt(self, destination, key, fingerprint=None):
        row = self.one("""SELECT s.fingerprint,m.doc,m.delegation FROM sends s JOIN messages m ON m.id=s.message_id
            WHERE s.caller=? AND s.destination=? AND s.key=?""", self.caller, destination, text(key))
        if row:
            check(row["delegation"] == dump(self.delegated), 409 if fingerprint else 404,
                  "idempotency conflict" if fingerprint else "not found")
            check(fingerprint is None or row["fingerprint"] == fingerprint,409,"idempotency conflict")
            return locator(json.loads(row["doc"]))
        return None

    def get_receipt(self, args):
        fields(args, "idempotency_key", "to scope_id reply_to")
        _, scope, destination = self.address(args, False)
        found = self.receipt(destination, args["idempotency_key"])
        check(found and found["scope_id"] == scope,404,"not found")
        return found

    def send_message(self, args):
        fields(args, "content", "to scope_id reply_to mentions idempotency_key")
        author, scope, destination = self.address(args, True)
        fingerprint = sha256(dump([author, self.delegated, scope, args["content"],
                                    args.get("reply_to"), args.get("mentions")]).encode()).hexdigest()
        if "idempotency_key" in args:
            existing = self.receipt(destination, args["idempotency_key"], fingerprint)
            if existing:
                return existing
        if "mentions" in args:
            names = actors(args["mentions"])
            check(destination.startswith("group:") and names and all(self.member(scope, name) for name in names))
        pos = self.one("SELECT last_position FROM scopes WHERE id=?", scope)[0] + 1
        number(pos, 1)
        self.db.execute("UPDATE scopes SET last_position=? WHERE id=?", (pos,scope))
        now = datetime.now(timezone.utc).isoformat(timespec="microseconds").replace("+00:00", "Z")
        message = dict(scope_id=scope, message_id=ident("msg"), position=pos, created_at=now,
                       author=json.loads(author), content=args["content"])
        if "mentions" in args:
            message["mentions"] = args["mentions"]
        if "reply_to" in args:
            message["reply_to_message_id"] = args["reply_to"]
        mid = message["message_id"]
        self.db.execute("INSERT INTO messages VALUES(?,?,?,?,?,?,?)",
                        (mid, scope, pos, author, self.caller, dump(self.delegated), dump(message)))
        if "idempotency_key" in args:
            self.db.execute("INSERT INTO sends VALUES(?,?,?,?,?)",
                            (self.caller,destination,args["idempotency_key"],fingerprint,mid))
        event = dict(type="message.created", event_id=ident("evt"), schema_version=1,
                     occurred_at=now, payload=locator(message))
        self.db.execute("INSERT INTO events(event_id,scope,message_id,event) VALUES(?,?,?,?)",
                        (event["event_id"],scope,mid,dump(event)))
        mode = self.one("SELECT mode FROM chat_runtime WHERE singleton=1")[0]
        if mode == "core":
            check(hasattr(self.db, "append_event"), 503, "embedded storage required")
            self.db.append_event(event)
        else:
            self.db.execute("UPDATE chat_runtime SET ready=last_insert_rowid() WHERE singleton=1")
        return locator(message)
