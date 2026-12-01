"""A tiny, self-contained catalogue DB used by the daemon (and by tests).

Each control process keeps its own copy in *its* SQLite database; the daemon
reads the same file.  SQLite is used as an IPC-safe key/value store with WAL
so that a control process may be killed without leaving a lock behind.
"""

from __future__ import annotations

import os
import sqlite3
import time


SCHEMA = """
CREATE TABLE IF NOT EXISTS sessions (
    session_id   TEXT PRIMARY KEY,
    token        TEXT NOT NULL,
    socket_path  TEXT NOT NULL,
    session_secret TEXT NOT NULL,
    created_at   REAL NOT NULL
);
CREATE TABLE IF NOT EXISTS meta (
    key   TEXT PRIMARY KEY,
    value TEXT NOT NULL
);
"""


def connect(path: str, readonly: bool = False) -> sqlite3.Connection:
    # All connections share the WAL database established once by init().  We do
    # NOT re-issue "PRAGMA journal_mode=WAL" per connection: that takes an
    # exclusive lock and was the contention point when many short-lived
    # connections open concurrently.  The mode persists in the database file.
    conn = sqlite3.connect(path, timeout=10.0, check_same_thread=False)
    conn.execute("PRAGMA busy_timeout=10000")
    if readonly:
        # query_only blocks writes without the mode=ro shared-memory stall.
        conn.execute("PRAGMA query_only=ON")
    return conn


def ensure_wal(path: str) -> None:
    """Persist WAL journal mode once, at catalogue initialisation."""
    conn = sqlite3.connect(path, timeout=10.0, check_same_thread=False)
    try:
        conn.execute("PRAGMA journal_mode=WAL")
        conn.execute("PRAGMA synchronous=NORMAL")
        conn.commit()
    finally:
        conn.close()


def init(path: str) -> None:
    ensure_wal(path)
    conn = connect(path)
    try:
        conn.executescript(SCHEMA)
        conn.commit()
    finally:
        conn.close()


def wait_for(path: str, timeout: float = 10.0) -> None:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if os.path.exists(path):
            try:
                conn = connect(path, readonly=True)
            except sqlite3.Error:
                time.sleep(0.05)
                continue
            else:
                conn.close()
                return
        time.sleep(0.05)
    raise TimeoutError(f"database {path} not ready")


def add_session(path: str, session_id: str, token: str, socket_path: str, secret: str) -> None:
    conn = connect(path)
    try:
        conn.execute(
            "INSERT OR REPLACE INTO sessions(session_id, token, socket_path, session_secret, created_at) VALUES(?,?,?,?,?)",
            (session_id, token, socket_path, secret, time.time()),
        )
        conn.commit()
    finally:
        conn.close()


def remove_session(path: str, session_id: str) -> None:
    conn = connect(path)
    try:
        conn.execute("DELETE FROM sessions WHERE session_id=?", (session_id,))
        conn.commit()
    finally:
        conn.close()


def get_session(path: str, session_id: str) -> dict | None:
    try:
        conn = connect(path, readonly=True)
    except sqlite3.Error:
        return None
    try:
        row = conn.execute(
            "SELECT session_id, token, socket_path, session_secret FROM sessions WHERE session_id=?",
            (session_id,),
        ).fetchone()
    except sqlite3.Error:
        return None
    finally:
        conn.close()
    if not row:
        return None
    return {"session_id": row[0], "token": row[1], "socket_path": row[2], "session_secret": row[3]}


def set_meta(path: str, key: str, value: str) -> None:
    conn = connect(path)
    try:
        conn.execute("INSERT OR REPLACE INTO meta(key, value) VALUES(?,?)", (key, value))
        conn.commit()
    finally:
        conn.close()


def get_meta(path: str, key: str) -> str | None:
    try:
        conn = connect(path, readonly=True)
    except sqlite3.Error:
        return None
    try:
        row = conn.execute("SELECT value FROM meta WHERE key=?", (key,)).fetchone()
    except sqlite3.Error:
        return None
    finally:
        conn.close()
    return row[0] if row else None
