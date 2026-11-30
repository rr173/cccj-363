"""Small internal helpers shared by the session daemon and control service."""

from __future__ import annotations

import os
import socket
import uuid


def new_id() -> str:
    return uuid.uuid4().hex


def release_pidfd(pidfd: int) -> None:
    try:
        os.close(pidfd)
    except OSError:
        pass


def recv_exact(sock: socket.socket, n: int) -> bytes:
    """Read exactly *n* bytes or raise EOFError."""
    chunks = []
    remaining = n
    while remaining:
        chunk = sock.recv(remaining)
        if not chunk:
            raise EOFError("connection closed")
        chunks.append(chunk)
        remaining -= len(chunk)
    return b"".join(chunks)


# ---------------------------------------------------------------------------
# Backend credentials
# ---------------------------------------------------------------------------
# The daemon listens on a unix socket.  A client must present the session's
# secret + token in its ``hello`` frame.  They live only in the catalogue DB
# (readable by the daemon) and in the control service's memory; they are never
# sent to browsers.  File permissions are the first gate, this is the second.


def credential_check(hello: dict, session_id: str, secret: str, token: str) -> bool:
    import hmac

    return (
        hello.get("session") == session_id
        and hmac.compare_digest(str(hello.get("secret", "")), secret)
        and hmac.compare_digest(str(hello.get("token", "")), token)
    )
