"""Verify the Python gateway against the real Rust Core Journal and RedisBus."""

import os
from pathlib import Path
import subprocess
import sys
import time

import psycopg

ROOT = Path(__file__).resolve().parents[2]
sys.path[:0] = [str(ROOT / "tests"), str(ROOT)]
from test_delivery import Gateways, ALICE, BOB  # noqa: E402


def check():
    gate = Gateways()
    try:
        gate.setUp()
        _, port = gate.start()
        stream = gate.request(port, BOB, "stream?subscription=core")
        ref = gate.request(port, ALICE, "action/send_message", dict(to=BOB, content="private"))
        eid, message = gate.receive(stream)
        assert message == ref
        with psycopg.connect(gate.path, autocommit=True) as db:
            for _ in range(100):
                if db.execute("SELECT published FROM core_events WHERE id=%s", (eid,)).fetchone() == (1,):
                    break
                time.sleep(0.05)
            else:
                raise AssertionError("no publication")
        assert gate.bus.xrange(gate.stream)[0][1] == {"event_id": eid}
        gate.request(
            port,
            BOB,
            "stream/ack",
            {
                "subscription": "core",
                "generation": stream.getheader("X-Loom-Generation"),
                "event_id": eid,
            },
        )
        subprocess.run(
            ["cargo", "run", "--locked", "--manifest-path", str(Path(__file__).with_name("Cargo.toml"))],
            env=dict(os.environ, LOOM_DATABASE_URL=gate.path, EXPECTED_CHAT_MESSAGE=ref["message_id"]),
            check=True,
        )
        assert gate.bus.xpending(gate.stream, "chat-verifier")["pending"] == 0
        assert gate.bus.xrange(gate.stream)[1][1] == {"event_id": "foreign-ref"}
        next_ref = gate.request(port, ALICE, "action/send_message", dict(to=BOB, content="after"))
        assert gate.receive(stream)[1] == next_ref
        print("PASS Python Chat -> shared Redis -> Rust Core Journal + ACK, foreign references ignored")
    finally:
        gate.doCleanups()


if __name__ == "__main__":
    check()
