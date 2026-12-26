"""Package the Chat service for an OIC-managed Linux host from immutable Git blobs."""
from hashlib import sha256
from pathlib import Path
from tempfile import TemporaryDirectory
from zipfile import ZipFile, ZipInfo
import argparse
import json
import os
import re
import subprocess


ROOT = Path(__file__).resolve().parents[1]
REPOSITORY = "https://github.com/wyw-ai/loom-chat"
ARTIFACT = "chat-server.zip"
INPUTS = ("chat_runner.py", "chat.py", "server.py", "schema.sql", "event_bus.py",
          "oiapp/app.yaml", "oiapp/worker.py", "requirements.txt")
# Include the persisted message representation, delivery cursor and event references.
DATA_PATHS = ("schema.sql", "oiapp/worker.py", "chat.py", "event_bus.py")


def git(*args):
    return subprocess.check_output(["git", *args], cwd=ROOT)


def data_contract(commit):
    if git("rev-parse", "--is-shallow-repository").strip() != b"false":
        raise SystemExit("Chat storage contract requires complete Git history")
    revision = git("log", "-1", "--format=%H", commit, "--", *DATA_PATHS).decode().strip()
    if not re.fullmatch("[0-9a-f]{40}", revision):
        raise SystemExit("Missing Chat storage contract revision")
    return revision


def files(commit):
    blobs = {}
    for line in git("ls-tree", "-z", commit, "--", *INPUTS).split(b"\0"):
        if not line:
            continue
        meta, path = line.decode("utf8").split("\t")
        mode, kind, oid = meta.split()
        if mode != "100644" or kind != "blob":
            raise ValueError(f"Unexpected entry {path}")
        blobs[path] = oid
    if set(blobs) != set(INPUTS):
        raise ValueError("Incomplete Chat server tree")
    return service_files({Path(name).name: git("cat-file", "blob", oid) for name, oid in blobs.items()})


def service_files(result):
    original = b"[python, -B, -X, utf8, worker.py]"
    if result["app.yaml"].count(original) != 1:
        raise ValueError("Unexpected OIApp command")
    result["app.yaml"] = result["app.yaml"].replace(
        original, b'["python3","-B","-X","utf8","chat_runner.py"]')
    return result


def write_archive(path, payload):
    # Fixed metadata + stored entries keep bytes identical across platforms and zlib versions.
    with ZipFile(path, "x") as archive:
        for name, data in sorted(payload.items()):
            if name.endswith(".py"):
                compile(data, name, "exec")
            info = ZipInfo(name)
            info.create_system = 3
            info.external_attr = 0o100644 << 16
            archive.writestr(info, data)


def main(out):
    commit = git("rev-parse", "HEAD").decode().strip()
    if os.environ.get("GITHUB_SHA", commit) != commit:
        raise SystemExit("Source commit differs from the triggering revision")
    if git("status", "--porcelain"):
        raise SystemExit("Expected a clean checkout")
    out.parent.mkdir(parents=True, exist_ok=True)
    with TemporaryDirectory(dir=out.parent) as temp:
        path = Path(temp) / ARTIFACT
        write_archive(path, files(commit))
        data = path.read_bytes()
        digest = sha256(data).hexdigest()
        source = dict(schema=1, repository=REPOSITORY, commit=commit, artifact=ARTIFACT,
                      sha256=digest, size=len(data), platform="linux/amd64",
                      dependencies={"data-contract": data_contract(commit)})
        out.mkdir()
        path.replace(out / ARTIFACT)
        (out / "SHA256SUMS").write_bytes(f"{digest}  {ARTIFACT}\n".encode("ascii"))
        (out / "source.json").write_bytes((json.dumps(source, sort_keys=True) + "\n").encode())
        print(json.dumps(source))


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--out", required=True, type=Path)
    main(parser.parse_args().out.resolve())
