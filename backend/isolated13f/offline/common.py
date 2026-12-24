import hashlib
import json
import os
from pathlib import Path
from sqlalchemy import create_engine, text, URL

OUT = Path("/out")
BOUNDARY = "2026-10-07"


def require(condition, message):
    if not condition:
        raise ValueError(message)


def local(shadow=False):
    name = "shadow13f" if shadow else "isolated13f"
    require(set(os.listdir("/sys/class/net")) == {"lo"}, "Expected disconnected loopback only")
    engine = create_engine(URL.create("postgresql+psycopg", username="postgres", host="127.0.0.1",
        password=os.environ.pop("POSTGRES_PASSWORD"), database=name, port=5432),
        connect_args={"connect_timeout": 5, "options": "-c statement_timeout=60000 -c lock_timeout=3000"})
    with engine.connect() as c:
        row = c.execute(text("select current_database(), host(inet_server_addr()),current_schema(),"
                             "current_setting('server_version_num')::int/10000")).one()
        require(tuple(row) == (name, "127.0.0.1", "public", 17), "Wrong local database")
    return engine


def encode(value):
    return json.dumps(value, sort_keys=True, separators=(",", ":"), allow_nan=False).encode()


def save(name, value):
    path = OUT/name
    temp = path.with_suffix(".part")
    temp.write_bytes(encode(value))
    temp.replace(path)


def digest(path):
    with path.open("rb") as f:
        return hashlib.file_digest(f, "sha256").hexdigest()
