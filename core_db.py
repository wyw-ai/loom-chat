"""Private, synchronous store adapter for the optional embedded Loom Core build."""

import ctypes
import json
from pathlib import Path
import sqlite3


class Row(dict):
    def __getitem__(self, key):
        return (
            tuple(self.values())[key]
            if isinstance(key, int)
            else super().__getitem__(key)
        )


class Rows:
    def __init__(self, result):
        columns, data = result
        self.iterator = (Row(zip(columns, cells, strict=True)) for cells in data)

    def __iter__(self):
        return self.iterator

    def fetchone(self):
        return next(self.iterator, None)

    def fetchall(self):
        return list(self.iterator)


class Store:
    def __init__(self, library):
        lib = ctypes.CDLL(str(Path(library).resolve(strict=True)))
        lib.chat_store.argtypes = [ctypes.c_char_p]
        lib.chat_store.restype = ctypes.c_void_p
        lib.chat_release.argtypes = [ctypes.c_void_p]
        lib.chat_release.restype = None
        self.lib = lib

    def call(self, op, **args):
        payload = json.dumps(dict(op=op, **args), ensure_ascii=False, allow_nan=False)
        result = self.lib.chat_store(payload.encode())
        if not result:
            raise sqlite3.OperationalError("embedded Chat storage unavailable")
        try:
            return json.loads(ctypes.string_at(result))
        finally:
            self.lib.chat_release(result)

    def open(self, path):
        self.call("open", path=str(path))
        return Connection(self)


class Connection:
    # The native connection lives on this thread until close. Each HTTP
    # request owns one. All SQL and Journal calls use the same transaction.
    def __init__(self, store):
        self.store = store

    def execute(self, sql, args=()):
        return Rows(self.store.call("query", sql=sql, args=args))

    def executescript(self, sql):
        self.store.call("script", sql=sql)

    def append_event(self, event):
        self.store.call("append", event=event)

    def commit(self):
        self.execute("COMMIT")

    def rollback(self):
        self.execute("ROLLBACK")

    def close(self):
        self.store.call("close")
