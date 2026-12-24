"""Each test owns a dedicated database and stream, even with parallel test suites."""

import os
from contextlib import ExitStack
import uuid
from urllib.parse import urlsplit
from unittest.mock import patch

import redis
import psycopg
from psycopg import sql


def new_database(case):
    stack = ExitStack()
    case.addCleanup(stack.close)
    return isolated_database(stack)


def isolated_database(stack):
    admin = os.environ["LOOM_TEST_DATABASE_URL"]
    name = "chat_test_" + uuid.uuid4().hex
    url = urlsplit(admin)._replace(path="/" + name).geturl()
    if psycopg.conninfo.conninfo_to_dict(url)["dbname"] != name:
        raise ValueError("Test URL must identify its database by path, not query parameters")
    with psycopg.connect(admin, autocommit=True) as db:
        db.execute(sql.SQL("CREATE DATABASE {}").format(sql.Identifier(name)))

    def cleanup():
        with psycopg.connect(admin, autocommit=True) as db:
            db.execute(sql.SQL("DROP DATABASE {} WITH (FORCE)").format(sql.Identifier(name)))

    stack.callback(cleanup)
    stream = f"loom:{name}:events"
    settings = patch.dict(os.environ, LOOM_REDIS_STREAM=stream, LOOM_EVENT_BUS="redis")
    stack.enter_context(settings)
    if os.getenv("LOOM_REDIS_URL"):
        bus = redis.Redis.from_url(os.environ["LOOM_REDIS_URL"])
        stack.callback(bus.close)
        stack.callback(bus.delete, stream)
    return url
