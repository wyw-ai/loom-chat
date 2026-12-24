"""Two issuers, Chat restart before ACK, One restart before RA handoff.

Use sibling One and RA debug builds. Only the language model is a fixture.
"""

import base64
import os
from contextlib import ExitStack, closing
from hashlib import sha256
import json
from pathlib import Path
import secrets
import shutil
import sqlite3
import subprocess
import sys
from tempfile import TemporaryDirectory
import threading
from urllib.error import HTTPError
from unittest.mock import patch

import psycopg
import redis
from pg_fixture import isolated_database

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT.parent / "loom-one/tests"))
from one_ra_e2e import EXE, Client, Model, Service, endpoint, wait_for  # noqa: E402
from life_e2e import port  # noqa: E402
from host_tools import configure  # noqa: E402


def identity(issuer, name):
    return {"issuer": issuer, "subject": name}


def exercise(root, stack):
    ra_database = isolated_database(stack)
    database = isolated_database(stack)
    bus = {key: os.environ[key] for key in ("LOOM_REDIS_URL", "LOOM_REDIS_STREAM", "LOOM_EVENT_BUS")}
    provider = endpoint(stack, Model)
    provider.calls, provider.wakeup = [], False
    provider.started, provider.release = threading.Event(), threading.Event()
    stack.callback(provider.release.set)
    bearer, token, attention, other = [secrets.token_hex(32) for _ in range(4)]
    ra_bin = os.getenv("LOOM_TEST_RA") or ROOT.parent / "loom-remote-agent/target/debug" / (
        "loom-harness" + EXE
    )
    one_bin = os.getenv("LOOM_TEST_ONE") or ROOT.parent / "loom-one/target/debug" / ("loom-one" + EXE)
    ra = Service(
        root,
        shutil.copy2(ra_bin, root),
        "ra",
        {
            "LOOM_HOME": str(root / "ra"),
            "LOOM_DATABASE_URL": ra_database,
            "LOOM_NAMESPACE": "test-ra",
            **bus,
            "LOOM_DEFAULT_MODEL": "fixture",
            "LOOM_AUTH_JSON": json.dumps({bearer: {"owner": "one"}}),
            "LOOM_MODEL_ROUTES": json.dumps(
                {
                    "fixture": {
                        "base_url": f"http://127.0.0.1:{provider.server_port}",
                        "model": "fixture",
                    }
                }
            ),
        },
    )
    one = Service(
        root,
        shutil.copy2(one_bin, root),
        "one",
        {
            "ONE_DB": str(root / "one.sqlite"),
            "ONE_RA_TOKEN": bearer,
            "ONE_RA_URL": ra.url,
            "ONE_RA_OWNER": "one",
            "ONE_TOKEN": token,
            "ONE_ATTENTION_TOKEN": attention,
            "ONE_ISSUER": "local.test",
            "ONE_CREATOR": "creator",
            "ONE_MODEL": "fixture",
            "ONE_AUTONOMY": "0",
            "ONE_DAILY_REVIEWS": "8",
        },
    )
    with patch.dict(os.environ, ONE_CHAT_DATABASE_URL=database):
        (cmd, env), _ = configure(root, one.env, ra.env, port(), port(), progressive=True)
    assert env["LOOM_DATABASE_URL"] == database
    assert all(env[key] == value for key, value in bus.items())
    env["PYTHONPATH"] = os.getenv("PYTHONPATH", "")
    env.update(LOOM_CHAT_ISSUERS_JSON=json.dumps({"peer.test": "TEST_PEER"}), TEST_PEER=other)
    stack.callback(ra.stop)
    stack.callback(one.stop)
    ra.start()

    def chat(actor):
        client = Client(
            one.env["ONE_CHAT_URL"],
            other if actor["issuer"] == "peer.test" else one.env["ONE_CHAT_TOKEN"],
        )
        client.headers["X-Loom-Actor"] = (
            base64.urlsafe_b64encode(json.dumps(actor).encode()).decode().rstrip("=")
        )
        return client

    local, peer = identity("local.test", "inbox"), identity("peer.test", "hansion")
    namesake = identity("local.test", "hansion")
    reader = chat(local)

    def boot():
        proc = subprocess.Popen(
            cmd,
            cwd=root,
            env={
                **{
                    k: v
                    for k, v in ra.env.items()
                    if k.upper() in ("SYSTEMROOT", "PATH", "TEMP", "TMP", "TMPDIR", "WINDIR")
                },
                **env,
            },
        )
        stack.callback(proc.wait, timeout=8)
        stack.callback(proc.terminate)

        def healthy():
            assert proc.poll() is None
            try:
                with reader.request("/health") as r:
                    return r.status == 200
            except OSError:
                return False

        wait_for("Chat ready", healthy)
        return proc

    chat_proc = boot()
    group = reader.api("action/create_group", dict(title="test", members=[peer, namesake]))["scope_id"]
    question = reader.api("action/send_message", dict(scope_id=group, content="tempo?"))
    reply = dict(reply_to=question["message_id"])
    wrong = chat(namesake).api("action/send_message", dict(reply, content="wrong-issuer"))
    route = dict(scope=group, receiver="inbox", author=peer, question=question["message_id"])
    one.env["ONE_ATTENTION_JSON"] = json.dumps({"tempo": route})
    one.start()
    proxy = Client(one.url, attention)
    web = Client(one.url)
    web.api("login", dict(token=token))
    wait_for("One ready", lambda: web.api("state")["ready"])

    def submit(locator):
        key = sha256(("tempo/" + locator["message_id"]).encode()).hexdigest()
        content = json.dumps(dict(purpose_ref="tempo", message=locator))
        with proxy.request("/internal/attention", dict(occasion_key=key, content=content)) as res:
            return key, json.load(res)["delivery_id"]

    try:
        submit(wrong)
        raise AssertionError("wrong issuer accepted")
    except HTTPError as exc:
        with exc:
            assert exc.code == 403

    path = "/api/stream?subscription=one-test&scope_id=" + group

    def consume(stream):
        eid = None
        for line in stream:
            if line.startswith(b"id: "):
                eid = line[4:].strip().decode()
            if line.startswith(b"data: "):
                ref = json.loads(line[6:])["params"]
                assert eid and set(ref) == {"scope_id", "message_id", "position"}
                return eid, ref, submit(ref)
        raise AssertionError("missing Chat delivery")

    with reader.request(path) as stream:
        sent = chat(peer).api(
            "action/send_message",
            dict(reply, content="peer-confirmed-tempo", idempotency_key="one-test"),
        )
        eid, ref, receipt = consume(stream)
        assert ref == sent
        # The durable receiver has admitted it but its Chat ACK was lost.
        chat_proc.kill()
        chat_proc.wait(timeout=8)
    boot()
    with reader.request(path) as stream:
        assert consume(stream) == (eid, ref, receipt)
        ack = reader.api(
            "stream/ack",
            dict(
                subscription="one-test",
                scope_id=group,
                event_id=eid,
                generation=stream.getheader("X-Loom-Generation"),
            ),
        )
        assert ack["acknowledged"]
    assert not provider.calls
    one.stop()
    one.env["ONE_AUTONOMY"] = "1"
    one.start()

    def finished():
        with proxy.request("/internal/attention/status", dict(occasion_key=receipt[0])) as res:
            status = json.load(res)
            return status if status["state"] == "completed" else None

    status = wait_for("RA completed", finished, 25)
    assert status["delivery_id"] == receipt[1]
    assert Client(ra.url, bearer).api("runs/" + status["ra"]["run_id"])["status"] == "completed"
    assert "peer-confirmed-tempo" in str(provider.calls) and "wrong-issuer" not in str(provider.calls)
    with closing(sqlite3.connect(root / "one.sqlite")) as db:
        assert db.execute("SELECT COUNT(*) FROM attention").fetchone() == (1,)
        assert db.execute("SELECT COUNT(*) FROM turns WHERE turn_id LIKE 'attention-%'").fetchone() == (1,)
    assert web.api("messages?after=0")["messages"] == []
    with redis.Redis.from_url(bus["LOOM_REDIS_URL"], decode_responses=True) as client:
        with psycopg.connect(database) as pg:
            ids = {r[0] for r in pg.execute("SELECT id FROM core_events WHERE ns='chat'")}

        def both_hosts():
            rows = client.xrange(bus["LOOM_REDIS_STREAM"])
            assert all(set(fields) == {"event_id"} for _, fields in rows)
            refs = {fields["event_id"] for _, fields in rows}
            return ids and ids < refs

        wait_for("Chat and RA on one Core Stream", both_hosts)
    print(
        "PASS two Chat issuers, rejected namesake, lost ACK, Chat and One restart, one private completed RA run"
    )


if __name__ == "__main__":
    with TemporaryDirectory() as tmp, ExitStack() as stack:
        exercise(Path(tmp), stack)
