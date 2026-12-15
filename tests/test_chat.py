import base64
import json
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from tempfile import TemporaryDirectory
from threading import Thread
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
        temp = TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.path = Path(temp.name)/"chat.sqlite"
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
        self.call(A,"invite_member",invited)
        with self.assertRaises(Error):
            self.call(A,"set_member_permissions",rights)
        self.call(B,"leave_group",{"scope_id":sid})
        self.assertEqual(self.call(A,"get_message",{"message_id":question["message_id"]})["mentions"],[B])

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
