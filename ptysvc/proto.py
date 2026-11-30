"""Length-prefixed JSON framing used between the control service and a daemon.

Every frame is ``4-byte big-endian length | UTF-8 JSON object``.  This is
deliberately simple: the link is a local unix socket inside the trust domain.
"""

from __future__ import annotations

import base64
import json
import socket
import struct

HEADER_LEN = 4
MAX_FRAME = 64 * 1024 * 1024


class ProtocolError(Exception):
    pass


def encode(msg: dict) -> bytes:
    body = json.dumps(msg, separators=(",", ":")).encode()
    if len(body) > MAX_FRAME:
        raise ProtocolError("frame too large")
    return struct.pack(">I", len(body)) + body


def _recv_exact(sock: socket.socket, n: int) -> bytes:
    chunks = []
    while n:
        chunk = sock.recv(n)
        if not chunk:
            raise EOFError("connection closed")
        chunks.append(chunk)
        n -= len(chunk)
    return b"".join(chunks)


def recv(sock: socket.socket) -> dict:
    (length,) = struct.unpack(">I", _recv_exact(sock, HEADER_LEN))
    if length > MAX_FRAME:
        raise ProtocolError("frame too large")
    msg = json.loads(_recv_exact(sock, length).decode())
    if not isinstance(msg, dict):
        raise ProtocolError("frame must be a JSON object")
    return msg


def send(sock: socket.socket, msg: dict) -> None:
    sock.sendall(encode(msg))


def psend(writer, msg: dict) -> None:
    """Send on an asyncio StreamWriter without awaiting drain."""
    writer.write(encode(msg))


# --- asyncio flavours -------------------------------------------------------

async def arecv(reader) -> dict:
    header = await reader.readexactly(HEADER_LEN)
    (length,) = struct.unpack(">I", header)
    if length > MAX_FRAME:
        raise ProtocolError("frame too large")
    body = await reader.readexactly(length)
    msg = json.loads(body.decode())
    if not isinstance(msg, dict):
        raise ProtocolError("frame must be a JSON object")
    return msg


def asend(writer, msg: dict) -> None:
    writer.write(encode(msg))


# --- byte payload helpers ---------------------------------------------------
# Output and input bytes travel base64-encoded so that a chunk may legally end
# in the middle of a UTF-8 sequence without any re-encoding ambiguity.

def b64e(data: bytes) -> str:
    return base64.b64encode(data).decode("ascii")


def b64d(text: str) -> bytes:
    return base64.b64decode(text.encode("ascii"), validate=True)


def debug_marker() -> str:
    return "proto-v2"
