"""Trusted CI upload job. Only GitHub-issued short-lived identity goes on the wire."""
import argparse
import hashlib
import http.client
import json
import os
from pathlib import Path
import ssl
import time
import urllib.parse
import urllib.request

HOST = os.environ["LOOM_SERVER_HOST"]
if urllib.parse.urlsplit("https://" + HOST).hostname != HOST or not HOST:
    raise ValueError("expected DNS hostname")
PATH = "/registry/v1/upload"
AUDIENCE = "https://" + HOST + PATH
CHUNK = 768 * 1024


class NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, *args):
        return None


class Uploader:
    def __init__(self):
        self.expires = 0
        self.conn = None

    def identity(self):
        if self.expires > time.monotonic():
            return self.token
        url = os.environ["ACTIONS_ID_TOKEN_REQUEST_URL"]
        url += ("&" if "?" in url else "?") + urllib.parse.urlencode({"audience": AUDIENCE})
        request = urllib.request.Request(url, headers={
            "Authorization": "Bearer " + os.environ["ACTIONS_ID_TOKEN_REQUEST_TOKEN"]})
        with urllib.request.build_opener(NoRedirect()).open(request, timeout=25) as r:
            self.token = json.load(r)["value"]
            self.expires = time.monotonic() + 150
            return self.token

    def send(self, entry, op, offset=0, data=b""):
        body = json.dumps(dict(entry=entry, operation=op, offset=offset), separators=(",", ":")).encode() + b"\n" + data
        for attempt in range(5):
            try:
                if not self.conn:
                    self.conn = http.client.HTTPSConnection(HOST, timeout=145, context=ssl.create_default_context())
                self.conn.request("POST", PATH, body, headers={
                    "Content-Type": "application/octet-stream",
                    "Authorization": "Bearer " + self.identity()})
                response = self.conn.getresponse()
                result = response.read(8192)
                if response.status == 200:
                    return json.loads(result)["offset"]
                if response.status < 500 and response.status not in (408, 429):
                    raise RuntimeError(f"{op}: upload refused ({response.status})")
                print(op, "temporary response", response.status, flush=True)
            except (OSError, http.client.HTTPException) as error:
                print(op, type(error).__name__, flush=True)
            self.conn.close()
            self.conn = None
            time.sleep(2 ** attempt)
        raise RuntimeError(f"{op}: upload retries exhausted")

    def run(self, folder):
        root = folder.resolve()
        record = json.loads((root / "source.json").read_text())
        if (record["repository"] != "https://github.com/" + os.environ["GITHUB_REPOSITORY"]
                or record["commit"] != os.environ["GITHUB_SHA"] or record["schema"] != 1):
            raise ValueError("unexpected source")
        entry = dict(record, kind="server", path=record["artifact"], size_bytes=record["size"])
        path = (root / entry["path"]).resolve()
        if not path.is_relative_to(root) or not path.is_file() or path.stat().st_size != entry["size_bytes"]:
            raise ValueError("invalid artifact")
        with path.open("rb") as f:
            if hashlib.file_digest(f, "sha256").hexdigest() != entry["sha256"]:
                raise ValueError("invalid artifact digest")
            size = entry["size_bytes"]
            offset = self.send(entry, "begin")
            if not 0 <= offset <= size:
                raise RuntimeError("invalid upload offset")
            f.seek(offset)
            while offset < size:
                data = f.read(CHUNK)
                if not data or self.send(entry, "append", offset, data) != offset + len(data):
                    raise RuntimeError("incomplete upload")
                offset += len(data)
            if self.send(entry, "publish", offset) != size:
                raise RuntimeError("missing publication receipt")
        print("published", entry["path"], entry["sha256"][:12], flush=True)


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("folder", type=Path)
    Uploader().run(parser.parse_args().folder)
