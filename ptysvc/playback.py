"""Durable playback state: read-only replay links and permanent redactions.

Like :mod:`ptysvc.reservation`, every authoritative decision lives in the
shared SQLite catalogue (WAL, ``BEGIN IMMEDIATE`` transactions) so that:

* revoking a link or appending a redaction is immediately visible to every
  control process on the service directory, including ones started later;
* a link holder paging with an old cursor always evaluates the *current*
  redactions and revocation state — nothing effective is cached in a process;
* redactions are expressed in the original recording coordinates, may
  overlap, and outrank any recording gap when a page is classified.

Tables
------
``replay_links``     one row per issued link (token = secret in the URL)
``replay_redactions`` permanent, append-only redaction ranges per recording
"""

from __future__ import annotations

import sqlite3
import time

from . import catalog

SCHEMA = """
CREATE TABLE IF NOT EXISTS replay_links (
    token       TEXT PRIMARY KEY,
    session_id  TEXT NOT NULL,
    start_off   INTEGER NOT NULL,
    end_off     INTEGER NOT NULL,
    created_at  REAL NOT NULL,
    created_by  TEXT,
    revoked     INTEGER NOT NULL DEFAULT 0,
    revoked_at  REAL,
    note        TEXT
);
CREATE INDEX IF NOT EXISTS idx_replay_links_session ON replay_links(session_id);
CREATE TABLE IF NOT EXISTS replay_redactions (
    id          INTEGER PRIMARY KEY AUTOINCREMENT,
    session_id  TEXT NOT NULL,
    start_off   INTEGER NOT NULL,
    end_off     INTEGER NOT NULL,
    created_at  REAL NOT NULL,
    created_by  TEXT,
    note        TEXT
);
CREATE INDEX IF NOT EXISTS idx_replay_redactions_session
    ON replay_redactions(session_id, start_off);
"""

ACTIVE = "active"
REVOKED = "revoked"


class PlaybackError(Exception):
    def __init__(self, status: int, code: str, message: str):
        super().__init__(message)
        self.status = status
        self.code = code
        self.message = message


def init(db_path: str) -> None:
    conn = catalog.connect(db_path)
    try:
        conn.executescript(SCHEMA)
        conn.commit()
    finally:
        conn.close()


# ---------------------------------------------------------------------------
# links
# ---------------------------------------------------------------------------
def create_link(db_path: str, token: str, session_id: str,
                start: int, end: int, created_by: str | None,
                note: str | None) -> dict:
    conn = catalog.connect(db_path)
    try:
        conn.execute(
            "INSERT INTO replay_links(token, session_id, start_off, end_off, "
            "created_at, created_by, note) VALUES(?,?,?,?,?,?,?)",
            (token, session_id, start, end, time.time(), created_by, note),
        )
        conn.commit()
    except sqlite3.IntegrityError as exc:
        raise PlaybackError(409, "link_exists", "link token already exists") from exc
    finally:
        conn.close()
    row = get_link(db_path, token)
    assert row is not None
    return row


def get_link(db_path: str, token: str) -> dict | None:
    conn = catalog.connect(db_path, readonly=True)
    try:
        row = conn.execute(
            "SELECT token, session_id, start_off, end_off, created_at, created_by, "
            "revoked, revoked_at, note FROM replay_links WHERE token=?", (token,),
        ).fetchone()
    finally:
        conn.close()
    return _link_row(row) if row else None


def list_links(db_path: str, session_id: str) -> list[dict]:
    conn = catalog.connect(db_path, readonly=True)
    try:
        rows = conn.execute(
            "SELECT token, session_id, start_off, end_off, created_at, created_by, "
            "revoked, revoked_at, note FROM replay_links WHERE session_id=? "
            "ORDER BY created_at", (session_id,),
        ).fetchall()
    finally:
        conn.close()
    return [_link_row(r) for r in rows]


def revoke_link(db_path: str, token: str) -> dict | None:
    """Revoke one link.  Idempotent: revoking an already-revoked link returns
    the unchanged row; an unknown token yields ``None``."""
    conn = catalog.connect(db_path)
    try:
        conn.execute("BEGIN IMMEDIATE")
        row = conn.execute(
            "SELECT token, session_id, start_off, end_off, created_at, created_by, "
            "revoked, revoked_at, note FROM replay_links WHERE token=?", (token,),
        ).fetchone()
        if row is None:
            conn.commit()
            return None
        if not row[6]:
            conn.execute(
                "UPDATE replay_links SET revoked=1, revoked_at=? WHERE token=?",
                (time.time(), token),
            )
        conn.commit()
    finally:
        conn.close()
    return get_link(db_path, token)


def _link_row(row: tuple) -> dict:
    return {
        "token": row[0],
        "session_id": row[1],
        "start": int(row[2]),
        "end": int(row[3]),
        "created_at": row[4],
        "created_by": row[5],
        "state": REVOKED if row[6] else ACTIVE,
        "revoked_at": row[7],
        "note": row[8],
    }


# ---------------------------------------------------------------------------
# redactions
# ---------------------------------------------------------------------------
def add_redaction(db_path: str, session_id: str, start: int, end: int,
                  created_by: str | None, note: str | None) -> dict:
    """Append a permanent redaction range.  Ranges may overlap freely; reads
    always evaluate the current set, so existing and future links are covered."""
    conn = catalog.connect(db_path)
    try:
        cur = conn.execute(
            "INSERT INTO replay_redactions(session_id, start_off, end_off, "
            "created_at, created_by, note) VALUES(?,?,?,?,?,?)",
            (session_id, start, end, time.time(), created_by, note),
        )
        conn.commit()
        rid = cur.lastrowid
    finally:
        conn.close()
    out = get_redactions(db_path, session_id)
    return next(r for r in out if r["id"] == rid)


def get_redactions(db_path: str, session_id: str) -> list[dict]:
    conn = catalog.connect(db_path, readonly=True)
    try:
        rows = conn.execute(
            "SELECT id, session_id, start_off, end_off, created_at, created_by, note "
            "FROM replay_redactions WHERE session_id=? ORDER BY start_off, id",
            (session_id,),
        ).fetchall()
    finally:
        conn.close()
    return [{"id": r[0], "session_id": r[1], "start": int(r[2]), "end": int(r[3]),
             "created_at": r[4], "created_by": r[5], "note": r[6]} for r in rows]


def active_redaction_ranges(db_path: str, session_id: str) -> list[tuple[int, int]]:
    return [(r["start"], r["end"]) for r in get_redactions(db_path, session_id)]
