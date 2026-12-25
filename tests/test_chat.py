import base64
import json
from concurrent.futures import ThreadPoolExecutor
from pg_fixture import new_database
from threading import Thread
from unittest.mock import patch
import unittest
import urllib.request
import urllib.error

from chat import Chat, Error, initialize, open_db
from server import Handler, ThreadingHTTPServer

A, B, C, D = [{"issuer": "one", "subject": s} for s in ("她", "Hansion", "worker", "worker2")]


def header(obj):
    return base64.urlsafe_b64encode(json.dumps(obj, ensure_ascii=False).encode()).decode().rstrip("=")


class TestChat(unittest.TestCase):
    def setUp(self):
        self.path = new_database(self)
        initialize(self.path)

    def call(self, actor, name, args, **opts):
        db = open_db(self.path)
        try:
            return Chat(db,actor).call(name,args,**opts)
        finally:
            db.close()

    def test_dm_concurrent(self):
        with ThreadPoolExecutor(max_workers=5) as pool:
            ids = list(pool.map(lambda i: self.call(A if i%2 else B, "open_dm",
                                     {"peer": B if i%2 else A})["scope_id"],range(10)))
            self.assertEqual(len(set(ids)),1)
            msgs = list(pool.map(lambda i: self.call(A,"send_message",
                        {**({"to": B} if i%2 else {"scope_id": ids[0]}),
                        "content":"接口设计?", "idempotency_key":"q"}), range(9)))
        self.assertTrue(all(r == msgs[0] for r in msgs))
        initialize(self.path)
        self.assertEqual(self.call(B,"list_scopes",{})["scopes"][0]["scope_id"],ids[0])
        unknown = {"message_id":msgs[0]["message_id"]}
        with self.assertRaises(Error):
            self.call(C,"get_message",unknown)
        self.assertEqual(self.call(B,"get_message",unknown)["author"],A)
        self.assertEqual(self.call(A, "get_receipt", {"to":B,"idempotency_key":"q"}),msgs[0])
        with self.assertRaises(Error):
            self.call(A, "send_message", {"to":B,"content":"已改","idempotency_key":"q"})
        with self.assertRaises(Error):
            self.call(A, "send_message", {"scope_id":ids[0],"content":"@B","mentions":[B]})
        self.assertEqual(self.call(A,"read_history",{"scope_id":ids[0]})["messages"][0]["position"],1)

    def test_scope_preview_is_bounded_and_follows_read_access(self):
        group = self.call(A, "create_group", {"title": "QA", "members": [B]})
        addr = {"scope_id": group["scope_id"]}
        self.assertEqual((group["last_position"], group["last_message"]), (0, None))
        sent = self.call(A, "send_message", {**addr, "content": "  状态\n更新  " + "甲" * 300000})
        room = self.call(B, "get_scope", addr)
        body = self.call(B, "get_message", {"message_id": sent["message_id"]})
        self.assertEqual(room["last_position"], 1)
        self.assertEqual(room["last_message"], {
            "position": 1, "message_id": sent["message_id"], "author": A, "created_at": body["created_at"],
            "preview": "状态 更新 " + "甲" * 113 + "…",
        })
        self.assertEqual(room, self.call(B, "list_scopes", {})["scopes"][0])
        self.assertNotIn("甲" * 120, str(room))
        self.assertNotIn("permissions", next(m for m in room["members"] if m["actor"] == A))
        revision = next(m for m in room["members"] if m["actor"] == B)["revision"]
        self.call(A, "set_member_permissions", {**addr, "actor": B, "permissions": [], "expected_revision": revision})
        for who in [B, C]:
            self.assertFalse(self.call(who, "list_scopes", {})["scopes"])
            with self.assertRaises(Error):
                self.call(who, "get_scope", addr)

    def test_group_manager_cannot_see_members_direct_preview(self):
        self.call(A, "create_group", {"title": "Team", "members": [B, C]})
        first = {"to": C, "content": "private", "idempotency_key": "first"}
        sent = self.call(B, "send_message", first)
        self.call(C, "send_message", {"to": B, "content": "answer"})
        self.assertEqual(self.call(B, "send_message", first), sent)
        dm = {"scope_id": sent["scope_id"]}
        for peer in (B, C):
            latest = self.call(peer, "get_scope", dm)["last_message"]
            self.assertEqual((latest["author"], latest["preview"], latest["position"]), (C, "answer", 2))
        rooms = self.call(A, "list_scopes", {})["scopes"]
        self.assertEqual([(r["kind"], r["last_message"]) for r in rooms], [("group", None)])
        with self.assertRaises(Error):
            self.call(A, "get_scope", dm)

    def test_preview_batch_paging_and_backfill(self):
        with open_db(self.path) as db:
            account = Chat(db, A)
            ids = []
            for i in range(5):
                room = account.call("create_group", {"title": f"Team {i}", "members": [B]})
                ids.append(room["scope_id"])
                account.call("send_message", {"scope_id": ids[-1], "content": {"text": "🌿  新消息", "data": "hidden"}})
            account.call("send_message", {"scope_id": ids[-1], "content": {"data": "hidden"}})
            db.execute("UPDATE scopes SET last_message=NULL")
        initialize(self.path)
        with open_db(self.path) as db:
            account = Chat(db, B)
            with patch.object(db, "execute", wraps=db.execute) as commands:
                page = account.call("list_scopes", {"limit": 3})
                self.assertEqual(len(commands.call_args_list), 3)  # BEGIN, summaries, members
                self.assertNotIn("FROM messages", str(commands.call_args_list))
            end = account.call("list_scopes", {"cursor": page["next_cursor"], "query": "team"})
            all_rooms = page["scopes"] + end["scopes"]
            self.assertEqual([r["scope_id"] for r in all_rooms], sorted(ids))
            self.assertIsNone(end["next_cursor"])
            for r in all_rooms:
                expected = "[消息]" if r["scope_id"] == ids[-1] else "🌿 新消息"
                self.assertEqual(r["last_message"]["preview"], expected)
                self.assertNotIn("hidden", str(r))

    def test_group(self):
        group = self.call(A,"create_group",{"title":"开发"},key="new")
        self.assertEqual(group, self.call(A,"create_group",{"title":"开发"},key="new"))
        sid = group["scope_id"]
        invited = {"scope_id":sid,"actor":B}
        first = self.call(A,"invite_member",invited,key="invite")
        self.assertEqual(first, self.call(A,"invite_member",invited,key="invite"))
        ask = {"scope_id":sid,"content":"接口的游标用哪个字段？","mentions":[B],"idempotency_key":"q"}
        question = self.call(A,"send_message",ask)
        self.assertEqual(question,self.call(A,"send_message",ask))
        with self.assertRaises(Error):
            self.call(A,"send_message",{**ask,"mentions":[A]})
        self.call(B,"send_message",{"scope_id":sid,"content":"晚上一起玩？"})
        reply = {"reply_to":question["message_id"],"content":"用 next_cursor，末页为空。"}
        self.call(B,"send_message",reply)
        with self.assertRaises(Error):
            self.call(B,"send_message",{**reply,"to":C})
        self.assertFalse(self.call(C,"list_scopes",{})["scopes"])
        page = self.call(A,"read_history",{"scope_id":sid,"after":question["position"],"limit":1})
        self.assertTrue(page["has_more"])
        last = self.call(A,"read_history",{"scope_id":sid,"after":page["messages"][0]["position"]})["messages"][0]
        self.assertEqual(last["reply_to_message_id"],question["message_id"])
        rights = {**invited,"permissions":["read"],"expected_revision":first["revision"]}
        self.call(A,"set_member_permissions",rights)
        with self.assertRaises(Error):
            self.call(B,"send_message",reply)
        self.call(A,"remove_member",invited)
        with self.assertRaises(Error):
            self.call(B,"get_scope",{"scope_id":sid})
        away = self.call(A,"send_message",{"scope_id":sid,"content":"during absence"})
        self.call(A,"invite_member",invited)
        info = self.call(B,"get_scope",{"scope_id":sid})
        self.assertEqual(info["notify_after"], away["position"])
        self.assertEqual(self.call(B,"get_message",{"message_id":away["message_id"]})["author"], A)
        with self.assertRaises(Error):
            self.call(A,"set_member_permissions",rights)
        self.call(B,"leave_group",{"scope_id":sid})
        self.assertEqual(self.call(A,"get_message",{"message_id":question["message_id"]})["mentions"],[B])

    def test_audience_revision_is_scope_bound_but_not_viewer_or_position_bound(self):
        group = self.call(A, "create_group", {"title":"产品", "members":[B,C]})
        addr = {"scope_id": group["scope_id"]}
        other = self.call(A, "create_group", {"title":"技术", "members":[C,B]})
        rev = group["audience_revision"]
        self.assertNotEqual(rev, other["audience_revision"])
        args = {**addr, "content":"确认", "expected_audience_revision":rev}
        self.call(B, "send_message", args)
        for who in (A,B,C):
            self.assertEqual(self.call(who, "get_scope", addr)["audience_revision"], rev)
        members = self.call(B, "get_scope", addr)["members"]
        self.assertEqual(next(m for m in members if m["actor"] == C), {"actor":C})
        self.call(A, "set_member_permissions", {**addr, "actor":C, "permissions":["read"],
                                               "expected_revision":1})
        current = self.call(B, "get_scope", addr)["audience_revision"]
        self.assertNotEqual(current, rev)
        self.assertEqual(self.call(C, "get_scope", addr)["audience_revision"], current)
        with self.assertRaisesRegex(Error, "stale audience"):
            self.call(B, "send_message", args)
        dm = self.call(A, "open_dm", {"peer":B})
        direct = self.call(B, "get_scope", dm)["audience_revision"]
        self.call(A, "send_message", {"to":B, "content":"收到", "expected_audience_revision":direct})

    def test_audience_rechecked_after_lock_rejoin_and_idempotent_retry(self):
        group = self.call(A, "create_group", {"title":"发布", "members":[B,C]})
        addr = {"scope_id": group["scope_id"]}
        original = {**addr, "content":"排期", "idempotency_key":"schedule",
                    "expected_audience_revision":group["audience_revision"]}
        sent = self.call(B, "send_message", original)
        pending = {**original, "continuation_of":sent["message_id"], "idempotency_key":"update"}
        with open_db(self.path) as db:
            client = Chat(db, B)
            lock = client.lock_scope

            def rejoin_before_lock(scope):
                self.call(C, "leave_group", addr)
                self.call(A, "invite_member", {**addr, "actor":C})
                lock(scope)

            with patch.object(client, "lock_scope", rejoin_before_lock), self.assertRaises(Error) as err:
                client.call("send_message", pending)
            self.assertEqual((err.exception.status, str(err.exception)), (409, "stale audience"))
        latest = self.call(B, "get_scope", addr)["audience_revision"]
        self.assertNotEqual(latest, group["audience_revision"])
        self.assertEqual(self.call(B, "send_message", original), sent)
        for change in [{**original, "expected_audience_revision":latest},
                       {k:v for k,v in original.items() if k != "expected_audience_revision"}]:
            with self.assertRaisesRegex(Error, "idempotency conflict"):
                self.call(B, "send_message", change)
        history = self.call(C, "read_history", addr)["messages"]
        self.assertEqual(len(history), 1)
        self.assertNotIn("expected_audience_revision", history[0])
        with open_db(self.path) as db:
            self.assertEqual(db.execute("SELECT COUNT(*) AS n FROM events").fetchone()["n"], 1)
        self.assertEqual(self.call(B, "send_message", {**pending, "expected_audience_revision":latest})["position"], 2)
        self.call(B, "leave_group", addr)
        with self.assertRaises(Error) as err:
            self.call(B, "send_message", original)
        self.assertEqual(err.exception.status, 404)

    def test_continuation_is_visible_independent_of_quote_and_bound_to_send_key(self):
        addr = {"scope_id": self.call(A, "create_group", {"title": "测试", "members": [B,C]})["scope_id"]}
        one, two = [self.call(A, "send_message", {**addr, "content": msg})["message_id"]
                    for msg in ("复测登录", "复测支付")]
        args = {**addr, "content": "已通过", "continuation_of": two, "idempotency_key": "same"}
        receipt = self.call(B, "send_message", args)
        self.assertEqual(self.call(B, "send_message", args), receipt)
        for changed in [{**args, "continuation_of": one},
                        {k:v for k,v in args.items() if k != "continuation_of"}]:
            with self.assertRaises(Error) as err:
                self.call(B, "send_message", changed)
            self.assertEqual(err.exception.status, 409)
        both = self.call(B, "send_message", dict(reply_to=receipt["message_id"],
                                                 content="补充", continuation_of=two))
        history = self.call(C, "read_history", {**addr, "after":2})["messages"]
        self.assertEqual([m["position"] for m in history], [3,4])
        self.assertEqual([m["continuation_of"] for m in history], [two,two])
        self.assertNotIn("reply_to_message_id", history[0])
        self.assertEqual(history[1]["reply_to_message_id"], receipt["message_id"])
        self.assertEqual(self.call(C, "get_message", {"message_id":both["message_id"]}), history[1])
        self.call(A, "remove_member", {**addr, "actor": C})
        with self.assertRaises(Error):
            self.call(C, "get_message", {"message_id":both["message_id"]})

    def test_continuation_cannot_address_cross_scopes_or_grant_read(self):
        addr = {"scope_id": self.call(A, "create_group", {"title":"甲", "members":[B]})["scope_id"]}
        other = self.call(A, "create_group", {"title":"乙", "members":[B]})["scope_id"]
        root = self.call(A, "send_message", {**addr, "content":"check"})["message_id"]
        wrong = self.call(A, "send_message", {"scope_id":other, "content":"check"})["message_id"]
        args = {"content":"ok", "continuation_of":root}
        for bad in [args, {**args, "scope_id":other}, {**args, "reply_to":wrong}, {**args, "to":A},
                    *[{**args, **addr, "continuation_of":v} for v in ("missing", "", None, {})]]:
            with self.subTest(bad=bad), self.assertRaises(Error):
                self.call(B, "send_message", bad)
        self.assertEqual(len(self.call(B, "list_scopes", {})["scopes"]), 2)
        auth = self.call(A, "authorize", {**addr, "caller":C, "expected_revision":0, "active":True})
        with self.assertRaises(Error) as err:
            self.call(C, "send_message", {**addr, **args}, delegated={k:auth[k] for k in ("ref","revision")})
        self.assertEqual(err.exception.status, 404)
        raw = self.call(B, "send_message", {**addr, "content":args})
        self.assertEqual(raw["position"], 2)
        self.assertNotIn("continuation_of", self.call(A, "get_message", {"message_id":raw["message_id"]}))

    def test_delegation(self):
        sid = self.call(A, "open_dm", {"peer":B})["scope_id"]
        req = {"scope_id":sid, "content":"交付", "idempotency_key":"same-key"}
        receipts = []
        for agent in (C,D):
            args = {"caller":agent,"scope_id":sid,"expected_revision":0,"active":True}
            auth = self.call(A,"authorize",args)
            proof = {k:auth[k] for k in ("ref","revision")}
            msg = self.call(agent,"send_message",req,delegated=proof)
            receipts.append(msg)
            self.assertEqual(msg,self.call(agent,"send_message",req,delegated=proof))
            view = self.call(B,"get_message",{"message_id":msg["message_id"]})
            self.assertEqual(view["author"],A)
            self.assertNotIn("caller",view)
            with self.assertRaises(Error):
                self.call(agent,"read_history",{"scope_id":sid},delegated=proof)
            self.call(A,"authorize",{**args,"expected_revision":1,"active":False})
            self.call(A,"authorize",{**args,"expected_revision":2})
            with self.assertRaises(Error):
                self.call(agent,"send_message",req,delegated=proof)
        self.assertNotEqual(*receipts)

    def test_http_and_stream(self):
        http = ThreadingHTTPServer(("127.0.0.1",0),Handler)
        self.addCleanup(http.server_close)
        self.addCleanup(http.shutdown)
        http.database, http.issuer, http.bearer = self.path, "one", b"Bearer test-token"
        Thread(target=http.serve_forever,daemon=True).start()
        client = urllib.request.build_opener(urllib.request.ProxyHandler({}))

        def request(path,actor,args=None):
            url = f"http://127.0.0.1:{http.server_port}/api/{path}"
            req = urllib.request.Request(url, json.dumps(args).encode() if args is not None else None,
                    {"X-Loom-Actor":header(actor),"Authorization":"Bearer test-token"})
            return client.open(req,timeout=5)

        with self.assertRaises(urllib.error.HTTPError) as err:
            request("action/list_scopes",{**A,"issuer":"forged"},{})
        self.assertEqual(err.exception.code,403)
        err.exception.close()
        with request("stream",B) as sub:
            with request("action/send_message",A,{"to":B,"content":"hello"}) as response:
                sent = json.load(response)
            ref = next(json.loads(line[5:]) for line in sub if line.startswith(b"data:"))
            self.assertEqual(ref,{"jsonrpc":"2.0","method":"chat.message.available","params":sent})
            with request("action/get_message", B, {"message_id":sent["message_id"]}) as response:
                self.assertEqual(json.load(response)["content"], "hello")
