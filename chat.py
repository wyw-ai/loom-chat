"""Loom Chat. PostgreSQL is authoritative for membership, author, sequence and receipts."""
from datetime import datetime, timezone
from hashlib import sha256
import json
from pathlib import Path
import uuid

import psycopg
from psycopg.rows import dict_row, tuple_row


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


def open_db(database):
    if not database or not database.startswith(("postgresql://", "postgres://")):
        raise ValueError("Configure LOOM_DATABASE_URL for a dedicated Chat PostgreSQL database")
    return psycopg.connect(database, autocommit=True, row_factory=dict_row,
                           connect_timeout=4, application_name="loom-chat")


def initialize(database):
    with open_db(database) as db, db.transaction():
        db.execute("SELECT pg_advisory_xact_lock(hashtextextended('loom.chat.schema', 0))")
        db.execute(Path(__file__).with_name("schema.sql").read_text(encoding="utf-8"))
        if db.execute("SELECT v FROM core_version WHERE ns='chat'").fetchone()["v"] != 1:
            raise RuntimeError("unsupported Chat journal version")
        backfill_previews(db)


def message_preview(message):
    content = message["content"]
    if isinstance(content, dict):
        content = content.get("text")
    preview = " ".join(content.split()) if isinstance(content, str) else ""
    if len(preview) > 120:
        preview = preview[:119] + "…"
    return dict(position=message["position"], message_id=message["message_id"],
                author=message["author"], created_at=message.get("created_at"),
                preview=preview or "[消息]")


def backfill_previews(db):
    """Read only the indexed last message for each populated scope missing a preview."""
    with db.cursor("last_messages", row_factory=tuple_row) as rows, db.cursor() as updates:
        rows.execute("""SELECT s.id,s.last_position,m.doc FROM scopes s JOIN messages m
                        ON m.scope=s.id AND m.position=s.last_position
                        WHERE s.last_position>0 AND s.last_message IS NULL""")
        while batch := rows.fetchmany(16):
            updates.executemany("""UPDATE scopes SET last_message=%s
                WHERE id=%s AND last_position=%s AND last_message IS NULL""",
                [(dump(message_preview(json.loads(doc))), sid, pos) for sid, pos, doc in batch])


def locator(msg):
    return {k: msg[k] for k in ("message_id", "scope_id", "position")}


def audience_revision(scope, members):
    # Use the complete membership snapshot before redaction for each reader.
    # Rejoining retains the same ActorRef but advances the membership revision.
    return sha256(dump([scope, sorted(members)]).encode()).hexdigest()


def ready(chat):
    return chat.one("SELECT ready FROM chat_runtime WHERE singleton=1")["ready"]


def events(chat, scope, after, end):
    if scope:
        return chat.db.execute(
            "SELECT * FROM events WHERE scope=%s AND seq>%s AND seq<=%s ORDER BY seq LIMIT 100",
            (scope, after, end),
        ).fetchall()
    return chat.db.execute(
        "SELECT * FROM events WHERE seq>%s AND seq<=%s ORDER BY seq LIMIT 100", (after, end)
    ).fetchall()


class Subscription:
    """One durable, actor-bound delivery at a time. Connections can be replaced."""

    def __init__(self, chat, name, scope=None):
        self.chat = chat
        self.scope = None if scope is None else text(scope)
        self.key = (chat.caller, self.scope or "", text(name, 128))

    def state(self, generation, *, lock=False):
        record = self.chat.one(
            "SELECT * FROM subscriptions WHERE actor=%s AND scope=%s AND name=%s"
            + (" FOR UPDATE" if lock else ""), *self.key
        )
        check(record and record["generation"] == generation, 409, "subscription replaced")
        return record

    def claim(self):
        db = self.chat.db
        generation = ident("stream")
        db.execute("BEGIN")
        try:
            if self.scope:
                self.chat.verify(self.scope, "read")
            # First connection: start live, use history for prior messages.
            # On takeover retain both the cursor and the exact in-flight ID.
            db.execute(
                """INSERT INTO subscriptions(actor,scope,name,generation,cursor)
                   VALUES(%s,%s,%s,%s,(SELECT COALESCE(MAX(seq),0) FROM events))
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
        db.execute("BEGIN")
        try:
            state = self.state(generation, lock=True)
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
                "UPDATE subscriptions SET cursor=%s,inflight=%s WHERE actor=%s AND scope=%s AND name=%s",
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
        chat.db.execute("BEGIN")
        try:
            state = sub.state(text(args["generation"]), lock=True)
            check(eid in (state["inflight"], state["last_ack"]), 409, "unexpected event")
            event = chat.one("SELECT scope,seq FROM events WHERE event_id=%s", eid)
            chat.verify(event["scope"], "read")
            if state["inflight"] == eid:
                chat.db.execute(
                    """UPDATE subscriptions SET cursor=%s,inflight=NULL,last_ack=%s
                       WHERE actor=%s AND scope=%s AND name=%s""",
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
        self.db.execute("BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY" if read else "BEGIN")
        try:
            if key:
                # Claim the caller's idempotency key before looking up a saved result.
                self.db.execute("SELECT pg_advisory_xact_lock(hashtextextended(%s, 1))",
                                (dump([self.caller, action, key]),))
            if not read and action not in ("create_group", "open_dm", "send_message"):
                self.lock_scope(text(args.get("scope_id")))
            if key:
                fingerprint = sha256(dump(args).encode()).hexdigest()
                saved = self.one("SELECT * FROM membership_receipts WHERE caller=%s AND action=%s AND key=%s",
                                 self.caller, action, key)
                if saved:
                    prior = json.loads(saved["result"])
                    self.verify(prior["scope_id"], "manage" if action == "create_group" else "invite")
                    check(fingerprint == saved["fingerprint"],409,"idempotency conflict")
                    self.db.commit()
                    return prior
            result = getattr(self, action)(args)
            if key:
                self.db.execute("INSERT INTO membership_receipts VALUES(%s,%s,%s,%s,%s)",
                                (self.caller,action,key,fingerprint,dump(result)))
            self.db.commit()
            return result
        except BaseException:
            self.db.rollback()
            raise

    def lock_scope(self, scope):
        # Serialize changes to a single membership, delegation and position domain.
        check(self.one("SELECT id FROM scopes WHERE id=%s FOR UPDATE", scope), 404, "not found")

    def member(self, scope, who):
        return self.one("SELECT * FROM members WHERE scope=%s AND actor=%s AND active=1", scope, who)

    def verify(self, scope, right, who=None):
        m = self.member(text(scope), who or self.caller)
        check(m and right in json.loads(m["rights"]), 404, "not found")
        return m

    def group(self, scope, right):
        me = self.verify(scope, right)
        check(self.one("SELECT pair FROM scopes WHERE id=%s", scope)["pair"] is None)
        return set(json.loads(me["rights"]))

    @staticmethod
    def describe(m):
        return {"actor": json.loads(m["actor"]), "permissions": json.loads(m["rights"]),
                "active": bool(m["active"]), "revision": m["revision"]}

    def put_member(self, scope, who, rights, active=True):
        self.db.execute("""INSERT INTO members(scope,actor,rights,active,revision,notify_after)
            VALUES(%s,%s,%s,%s,1,(SELECT last_position FROM scopes WHERE id=%s))
            ON CONFLICT(scope,actor) DO UPDATE SET rights=excluded.rights,
              active=excluded.active,revision=members.revision+1,
              notify_after=CASE WHEN members.active=1 AND members.rights::jsonb ? 'read'
                THEN members.notify_after ELSE excluded.notify_after END""",
                        (scope, who, dump(sorted(rights)), int(active), scope))
        row = self.one("SELECT * FROM members WHERE scope=%s AND actor=%s", scope, who)
        return {"scope_id": scope, **self.describe(row)}

    def scope_page(self, *, scope=None, after="", limit=1):
        # Read visible summaries and all their members in two queries in the
        # same snapshot. Never page over messages or fetch a body per room.
        rows = self.db.execute("""SELECT m.scope,m.rights,m.notify_after,s.title,
                s.pair IS NOT NULL AS dm,s.last_position,s.last_message
            FROM members m JOIN scopes s ON s.id=m.scope
            WHERE m.actor=%s AND m.active=1 AND m.rights::jsonb ? 'read'
              AND m.scope>%s AND (%s::text IS NULL OR m.scope=%s)
            ORDER BY m.scope LIMIT %s""", (self.caller, after, scope, scope, limit))
        rooms = {r["scope"]: dict(scope_id=r["scope"], title=r["title"], kind="dm" if r["dm"] else "group",
                                 members=[], permissions=json.loads(r["rights"]), notify_after=r["notify_after"],
                                 last_position=r["last_position"],
                                 last_message=json.loads(r["last_message"]) if r["last_message"] else None)
                 for r in rows}
        if rooms:
            audiences = {sid: [] for sid in rooms}
            for row in self.db.execute("""SELECT * FROM members WHERE active=1 AND scope=ANY(%s)
                    ORDER BY scope,actor""", (list(rooms),)):
                item = rooms[row["scope"]]
                audiences[row["scope"]].append((row["actor"], row["revision"]))
                if row["actor"] == self.caller or "manage" in item["permissions"]:
                    item["members"].append(self.describe(row))
                else:
                    item["members"].append({"actor": json.loads(row["actor"])})
            for sid, members in audiences.items():
                rooms[sid]["audience_revision"] = audience_revision(sid, members)
        return list(rooms.values())

    def info(self, scope):
        rooms = self.scope_page(scope=text(scope))
        check(rooms, 404, "not found")
        return rooms[0]

    def list_scopes(self, args):
        fields(args, "", "query limit cursor")
        limit = number(args.get("limit", 40), 1, 100)
        q = text(args["query"]).casefold() if "query" in args else ""
        cursor = text(args["cursor"]) if "cursor" in args else ""
        values = []
        size = 100 if q else limit + 1
        while len(values) <= limit:
            page = self.scope_page(after=cursor, limit=size)
            for item in page:
                if q and not any(q in value.casefold() for value in
                        [item["title"]] + [v for x in item["members"] for v in x["actor"].values()]):
                    continue
                values.append(item)
            if len(page) < size:
                break
            cursor = page[-1]["scope_id"]
        return {"scopes": values[:limit], "next_cursor": values[limit-1]["scope_id"] if len(values) > limit else None}

    def get_scope(self, args):
        return self.info(fields(args, "scope_id")["scope_id"])

    def dm(self, first, second, create):
        check(first != second)
        pair = dump(sorted([first, second]))
        row = self.one("SELECT id FROM scopes WHERE pair=%s", pair)
        if row:
            return row["id"]
        check(create, 404, "not found")
        scope = ident("scope")
        inserted = self.one("INSERT INTO scopes(id,pair,title) VALUES(%s,%s,'') "
                            "ON CONFLICT(pair) DO NOTHING RETURNING id", scope, pair)
        if not inserted:
            return self.one("SELECT id FROM scopes WHERE pair=%s", pair)["id"]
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
        self.db.execute("INSERT INTO scopes(id,title) VALUES(%s,%s)", (scope, text(args["title"], 200)))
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
        check(self.member(scope, self.caller) and self.one("SELECT pair FROM scopes WHERE id=%s", scope)["pair"] is None,
              404, "not found")
        return self.put_member(scope, self.caller, [], False)

    def get_message(self, args):
        message_id = text(fields(args, "message_id")["message_id"])
        row = self.one("SELECT * FROM messages WHERE id=%s", message_id)
        check(row, 404, "not found")
        self.verify(row["scope"], "read")
        return json.loads(row["doc"])

    def read_history(self, args):
        fields(args, "scope_id", "after limit")
        scope = text(args["scope_id"])
        self.verify(scope, "read")
        after, limit = number(args.get("after", 0)), number(args.get("limit", 40), 1, 100)
        rows = self.db.execute("""SELECT doc FROM messages WHERE scope=%s AND position>%s
                                  ORDER BY position LIMIT %s""", (scope, after, limit+1)).fetchall()
        return {"messages": [json.loads(r["doc"]) for r in rows[:limit]], "has_more": len(rows) > limit}

    def authorize(self, args):
        fields(args, "caller scope_id active expected_revision")
        scope, caller = text(args["scope_id"]), actor(args["caller"])
        check(caller != self.caller and type(args["active"]) is bool)
        if args["active"]:
            self.verify(scope, "send")
        old = self.one("SELECT * FROM delegations WHERE author=%s AND scope=%s AND caller=%s", self.caller, scope, caller)
        rev = number(args["expected_revision"])
        check((old["revision"] if old else 0) == rev, 409, "stale authorization")
        ref = old["id"] if old else ident("grant")
        self.db.execute("""INSERT INTO delegations VALUES(%s,%s,%s,%s,%s,%s) ON CONFLICT(id)
            DO UPDATE SET revision=excluded.revision,active=excluded.active""",
                        (ref, scope, self.caller, caller, rev+1, int(args["active"])))
        return self.get_authorization({"ref": ref})

    def get_authorization(self, args):
        ref = text(fields(args, "ref")["ref"])
        item = self.one("SELECT * FROM delegations WHERE id=%s AND author=%s", ref, self.caller)
        check(item, 404, "not found")
        return {"ref": ref, "revision": item["revision"], "active": bool(item["active"]),
                "scope_id": item["scope"], "caller": json.loads(item["caller"])}

    def address(self, args, create):
        author, scope = self.caller, None
        if self.delegated:
            fields(self.delegated, "ref revision")
            grant = self.one("SELECT * FROM delegations WHERE id=%s AND caller=%s AND active=1",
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
        pair = self.one("SELECT pair FROM scopes WHERE id=%s", scope)["pair"]
        destination = "dm:" + next(a for a in json.loads(pair) if a != author) if pair else "group:" + scope
        return author, scope, destination

    def receipt(self, destination, key, fingerprint=None):
        row = self.one("""SELECT s.fingerprint,m.doc,m.delegation FROM sends s JOIN messages m ON m.id=s.message_id
            WHERE s.caller=%s AND s.destination=%s AND s.key=%s""", self.caller, destination, text(key))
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
        fields(args, "content", "to scope_id reply_to continuation_of mentions idempotency_key expected_audience_revision")
        author, scope, destination = self.address(args, True)
        if "idempotency_key" in args:
            self.db.execute("SELECT pg_advisory_xact_lock(hashtextextended(%s, 2))",
                            (dump([self.caller, destination, text(args["idempotency_key"])]),))
        self.lock_scope(scope)
        # Revalidate the grant and membership after any concurrent change committed.
        self.address(args, False)
        intent = [author, self.delegated, scope, args["content"], args.get("reply_to"), args.get("mentions")]
        if "continuation_of" in args:
            # This association never supplies the destination or grants read access.
            # A delegate with a send-only grant must independently be able to read.
            anchor = text(args["continuation_of"])
            self.verify(scope, "read")
            check(self.one("SELECT 1 FROM messages WHERE scope=%s AND id=%s", scope, anchor),
                  404, "not found")
            intent.append(anchor)
        if "expected_audience_revision" in args:
            self.verify(scope, "read")
            intent.append({"expected_audience_revision": text(args["expected_audience_revision"])})
        fingerprint = sha256(dump(intent).encode()).hexdigest()
        if "idempotency_key" in args:
            existing = self.receipt(destination, args["idempotency_key"], fingerprint)
            if existing:
                return existing
        if "expected_audience_revision" in args:
            # Only a new write must still have the original audience. Membership
            # mutations take the same scope lock, held until this send commits.
            rows = self.db.execute("SELECT actor,revision FROM members WHERE scope=%s AND active=1", (scope,))
            current = audience_revision(scope, ((row["actor"], row["revision"]) for row in rows))
            check(current == args["expected_audience_revision"], 409, "stale audience")
        if "mentions" in args:
            names = actors(args["mentions"])
            check(destination.startswith("group:") and names and all(self.member(scope, name) for name in names))
        pos = self.one("SELECT last_position FROM scopes WHERE id=%s", scope)["last_position"] + 1
        number(pos, 1)
        now = datetime.now(timezone.utc).isoformat(timespec="microseconds").replace("+00:00", "Z")
        message = dict(scope_id=scope, message_id=ident("msg"), position=pos, created_at=now,
                       author=json.loads(author), content=args["content"])
        self.db.execute("UPDATE scopes SET last_position=%s,last_message=%s WHERE id=%s",
                        (pos, dump(message_preview(message)), scope))
        if "mentions" in args:
            message["mentions"] = args["mentions"]
        if "reply_to" in args:
            message["reply_to_message_id"] = args["reply_to"]
        if "continuation_of" in args:
            message["continuation_of"] = args["continuation_of"]
        mid = message["message_id"]
        self.db.execute("INSERT INTO messages VALUES(%s,%s,%s,%s,%s,%s,%s)",
                        (mid, scope, pos, author, self.caller, dump(self.delegated), dump(message)))
        if "idempotency_key" in args:
            self.db.execute("INSERT INTO sends VALUES(%s,%s,%s,%s,%s)",
                            (self.caller,destination,args["idempotency_key"],fingerprint,mid))
        event = dict(type="message.created", event_id=ident("evt"), schema_version=1,
                     occurred_at=now, payload=locator(message))
        seq = self.one("UPDATE chat_runtime SET ready=ready+1 WHERE singleton=1 RETURNING ready")["ready"]
        body = dump(event)
        self.db.execute("INSERT INTO events(seq,event_id,scope,message_id,event) VALUES(%s,%s,%s,%s,%s)",
                        (seq,event["event_id"],scope,mid,body))
        self.db.execute("INSERT INTO core_events(ns,id,body) VALUES('chat',%s,%s)", (event["event_id"], body))
        return locator(message)
