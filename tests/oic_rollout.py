"""Opt-in exercise against a new, local OIC with no OIS or device connections."""

from contextlib import closing
from http.client import HTTPConnection, IncompleteRead
import json
import os
from pathlib import Path
import socket
import subprocess
from zipfile import ZipFile


def exercise_pool(case, config, urls):
    oic = Path(os.environ["LOOM_TEST_OIC_BINARY"]).resolve(strict=True)
    env = {k: v for k, v in os.environ.items() if not k.startswith(("LOOM_", "OIC_", "OIS_"))}
    host = case.root / "host"
    host.mkdir()
    name = "chat-test"

    def run(*args, data=None, reject=False):
        command = [oic, "--config", host / "oic.yaml", *args]
        if data is not None:
            command.extend(["--input", "-"])
        proc = subprocess.run(command, cwd=host, env=env, timeout=120,
                              input=json.dumps(data) if data is not None else None,
                              capture_output=True, encoding="utf8")
        if reject:
            case.assertNotEqual(proc.returncode, 0)
            return
        case.assertEqual(proc.returncode, 0, proc.stderr)
        return json.loads(proc.stdout)

    def package(folder, change=b""):
        # Only the package can enter the OIC install tree. Configuration and
        # local credential files live outside it. Never edit the original ZIP.
        path = case.root / folder
        with ZipFile(case.archive) as archive:
            archive.extractall(path)
        if change:
            with (path / "chat_runner.py").open("ab") as script:
                script.write(change)
        return path / "app.yaml"

    original = package("original")
    candidate = package("candidate", b"\n# Different package, same contract.\n")
    broken = package("broken", b"\ninvalid syntax\n")
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        port = sock.getsockname()[1]
    config.update(port=port, operator="local")
    policy = dict(replicas=3, max_unavailable=0, max_surge=1, min_ready_seconds=1,
                  drain_timeout=30, http_port=port)

    def rollout(source, reject=False):
        args = ["app", "rollout", name, source]
        plan = run(*args, "--dry-run", data=policy)
        result = run(*args, "--sha256", plan["sha256"], data=policy, reject=reject)
        if not reject:
            case.assertEqual(result["ready_replicas"], 3)
            case.assertEqual(result["sha256"], plan["sha256"])

    def action(method, **args):
        return run("test", name + "." + method, data=args)["result"]

    run("start")
    case.addCleanup(run, "stop")
    run("install", original, "--run", "--name", name, data=config)
    # The single process still owns the public loopback port. The no-downtime
    # assertion concerns all subsequent upgrades, after the one-time handoff.
    run("app", "stop", name)
    rollout(original)
    scope = action("create_group", title="pool")["scope_id"]
    _, finish, headers = case.start_reads(scope, config, urls, port)

    def subscribe(conn):
        conn.request("GET", "/api/stream?subscription=external-lab", headers=headers)
        response = conn.getresponse()
        case.assertEqual(response.status, 200)
        generation = response.getheader("X-Loom-Generation")
        case.assertTrue(generation)
        return response, generation

    def receive(response):
        event_id = None
        for line in response:
            if line.startswith(b"id: "):
                event_id = line[4:].strip().decode()
            if line.startswith(b"data: "):
                case.assertTrue(event_id)
                return event_id, json.loads(line[6:])["params"]
        case.fail("stream ended before delivery")

    def ack(generation, event_id, expected):
        data = dict(subscription="external-lab", generation=generation, event_id=event_id)
        with closing(HTTPConnection("127.0.0.1", port, timeout=5)) as conn:
            conn.request("POST", "/api/stream/ack", json.dumps(data), headers)
            case.assertEqual(conn.getresponse().status, expected)

    rollout(broken, reject=True)
    for position, source in enumerate((candidate, original), 1):
        with closing(HTTPConnection("127.0.0.1", port, timeout=8)) as conn:
            response, previous = subscribe(conn)
            message = action("send_message", scope_id=scope, content="hello",
                             idempotency_key=f"write-{position}")
            event_id, payload = receive(response)
            case.assertEqual(payload["message_id"], message["message_id"])
            rollout(source)
            try:
                while response.readline():
                    pass
            except (IncompleteRead, ConnectionError):
                # A proxy may drain by ending the chunked response abruptly.
                pass
        with closing(HTTPConnection("127.0.0.1", port, timeout=8)) as conn:
            response, generation = subscribe(conn)
            case.assertNotEqual(generation, previous)
            case.assertEqual(receive(response), (event_id, payload))
            ack(previous, event_id, 409)
            ack(generation, event_id, 200)
        case.assertEqual(action("get_scope", scope_id=scope)["last_position"], position)
    reads = finish()
    case.assertEqual(set(reads), {port})
    print(f"OIC Chat: {len(reads)} successful reads without retries during rejection, rollout and rollback.")
