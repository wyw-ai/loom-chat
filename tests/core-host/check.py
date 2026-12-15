"""Start a Chat service and verify zero-plugin RPC delivery on real sockets."""
from contextlib import contextmanager, closing
import json
import os
from pathlib import Path
import secrets
import socket
import sqlite3
import subprocess
import sys
import tempfile


@contextmanager
def start(directory):
    db = directory / "chat.db"
    tokens = {actor: secrets.token_hex() for actor in "ABC"}
    env = dict(os.environ, CHAT_TEST_ACTORS=json.dumps({v:k for k,v in tokens.items()}),
               CHAT_TEST_PAUSE=str(directory / "pause"))
    proc = subprocess.Popen([sys.argv[1], db], stdout=subprocess.PIPE, env=env, text=True)
    clients = []
    try:
        host, port = proc.stdout.readline().strip().split(":")
        def connect(actor):
            client = RPC(host, int(port))
            clients.append(client)
            assert client("connect", token=tokens[actor]) == {"actor_id": actor}
            return client
        yield connect
    finally:
        for c in clients:
            c.close()
        proc.terminate()
        proc.wait(timeout=5)


class RPC:
    def __init__(self, host, port):
        self.sock = socket.create_connection((host,port),timeout=5)
        self.reader = self.sock.makefile("rb")
        self.pending = []
        self.n = 0

    def recv(self):
        m = json.loads(self.reader.readline())
        assert m["jsonrpc"] == "2.0"
        if "method" in m:
            assert m["method"] == "chat.message.available" and "id" not in m
            self.pending.append(m["params"])
        return m

    def __call__(self, method, rejected=False, **kwargs):
        self.n += 1
        data = dict(jsonrpc="2.0", id=self.n, method=method, params=kwargs)
        self.sock.sendall(json.dumps(data).encode() + b"\n")
        while True:
            m = self.recv()
            if "id" in m:
                assert m["id"] == self.n and ("error" in m) == rejected, m
                return m.get("result")

    def expect(self, msg):
        while not self.pending:
            self.recv()
        assert self.pending.pop(0) == {k:msg[k] for k in ("scope_id","message_id","position")}

    def close(self):
        self.reader.close()
        self.sock.close()


def test(d):
    db = d / "chat.db"
    barrier = d / "pause"
    barrier.touch()
    with start(d) as connect:
        a = connect("A")
        first = a("send",actor_id="B",content="hello",idempotency_key="send")
        assert first == a("send",actor_id="B",content="hello",idempotency_key="send")
        a("send",rejected=True,actor_id="B",content="changed",idempotency_key="send")
        dm = first["scope_id"]
    with closing(sqlite3.connect(db)) as c, c:
        assert c.execute("select count(*) from core_plugins").fetchone()[0] == 0
        assert c.execute("select count(*) from core_events where published=0").fetchone()[0] == 1
        c.execute("insert into groups_ values ('room','A')")
        c.executemany("insert into members values ('room',?)",[(x,) for x in "ABC"])
    with start(d) as connect:
        a,b,z = map(connect,"ABC")
        assert dm in b("scopes")
        assert b("history",scope_id=dm)["messages"] == [first]
        b("subscribe",scope_id=dm)
        z("subscribe",scope_id=dm,rejected=True)
        barrier.unlink()
        b.expect(first)
        a("subscribe",scope_id=dm)
        reply = b("send",actor_id="A",content="ok",reply_to_message_id=first["message_id"])
        assert reply["scope_id"] == dm
        a.expect(reply)
        b.expect(reply)
        assert a("get",scope_id=dm,message_id=reply["message_id"]) == reply
        for client in (a,b,z):
            client("subscribe",scope_id="room")
        pair = []
        for author in (a,b):
            msg = author("send",scope_id="room",content="hi")
            for client in (a,b,z):
                client.expect(msg)
            pair.append(msg)
        assert a("history",scope_id="room",limit=1) == {"messages":pair[:1],"has_more":True}
        assert b("history",scope_id="room",after_position=1)["messages"] == pair[1:]
        barrier.touch()
        last = a("send",scope_id="room",content="new")
        assert b("history",scope_id="room")["messages"] == pair + [last]
        a("remove",scope_id="room",actor_id="C")
        barrier.unlink()
        b.expect(last)
        z("history",scope_id="room",rejected=True)
        z("get",scope_id="room",message_id=last["message_id"],rejected=True)
        z("send",scope_id="room",content="invalid",rejected=True)
        assert not z.pending
    with closing(sqlite3.connect(db)) as c, c:
        assert c.execute("select count(*) from messages").fetchone()[0] == 5
        assert c.execute("select count(*) from core_events").fetchone()[0] == 5
        assert c.execute("select count(*) from core_plugins").fetchone()[0] == 0
        plan = c.execute("explain query plan select id from core_events where ns='chat' and published=0 order by seq limit 32").fetchall()
        assert "core_unpublished" in str(plan)
    print("PASS zero-plugin RPC, offline DM, restart, reply, group order, dedup, read revocation")


if __name__ == "__main__":
    with tempfile.TemporaryDirectory() as tmp:
        test(Path(tmp))
