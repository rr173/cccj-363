"""Preloaded interactive exercise program (never user-uploaded code).

It is deterministic and self-verifying so that tests and operators can check
the session service from the outside:

* prints ``pid=<pid> session=<secret>`` first,
* echoes every input line as ``ECHO <line>`` (the pty itself is in raw mode),
* answers ``size`` with the current terminal size,
* switches to a large deterministic output burst on ``flood``,
* emits a string split *inside* a multi-byte UTF-8 character on ``utf8``,
* prints ``DONE 0`` and exits on ``quit``.
"""

from __future__ import annotations

import os
import select
import signal
import sys
import termios
import time
import tty

START = time.monotonic()
_out = sys.stdout.buffer


class Exercise:
    def __init__(self, session: str, flood_lines: int, flood_bytes: int):
        self.session = session
        self.flood_lines = flood_lines
        self.flood_bytes = flood_bytes
        self.offset = 0

    # -- output ------------------------------------------------------------
    def emit(self, text: str) -> None:
        line = f"[{time.monotonic() - START:.6f}] {text}\n".encode()
        _out.write(line)
        _out.flush()
        self.offset += len(line)

    def raw(self, data: bytes) -> None:
        _out.write(data)
        _out.flush()
        self.offset += len(data)

    def flood(self) -> None:
        prefix = f"[{time.monotonic() - START:.6f}] BULK "
        payload = prefix.encode() + b"x" * max(0, self.flood_bytes - len(prefix) - 1) + b"\n"
        for _ in range(self.flood_lines):
            _out.write(payload)
        _out.flush()
        self.offset += len(payload) * self.flood_lines
        self.emit(f"FLOOD {self.flood_lines} lines {len(payload) * self.flood_lines} bytes")

    def emit_split_utf8(self) -> None:
        """Write a multi-byte character in two syscalls, split inside it."""
        text = "前中后：中文跨读块测试 😀"
        data = text.encode()
        # Find the first non-ASCII character and cut one byte into it.
        i = next(i for i, b in enumerate(data) if b >= 0x80)
        cut = i + 1
        self.raw(b"\r\n" + data[:cut])
        time.sleep(0.15)
        self.raw(data[cut:] + b"\r\n")
        self.emit("UTF8 split inside character")

    # -- commands ----------------------------------------------------------
    def handle(self, line: str) -> bool:
        self.emit(f"ECHO {line}")
        if line == "quit":
            self.emit("bye")
            self.raw(b"DONE 0\n")
            return False
        if line == "flood":
            self.flood()
            return True
        if line == "utf8":
            self.emit_split_utf8()
            return True
        if line == "size":
            try:
                cols, rows = os.get_terminal_size(sys.stdin.fileno())
            except OSError:
                cols = rows = -1
            self.emit(f"SIZE {cols}x{rows}")
            return True
        self.emit(f"UNKNOWN {line}")
        return True


def main() -> int:
    session = os.environ.get("PTY_SESSION", "unknown")
    try:
        flood_lines = int(os.environ.get("PTY_FLOOD_LINES", "4000"))
        flood_bytes = int(os.environ.get("PTY_FLOOD_BYTES", "8000"))
    except ValueError:
        flood_lines, flood_bytes = 4000, 8000
    app = Exercise(session, flood_lines, flood_bytes)
    try:
        os.setsid()  # never executed in the usual path; the daemon sets it up
    except OSError:
        pass
    try:
        tty.setraw(sys.stdin.fileno())
    except (OSError, termios.error):
        pass

    rfd = sys.stdin.fileno()
    pending = b""
    app.emit(f"pid={os.getpid()} session={app.session}")
    app.emit("READY type 'flood', 'utf8', 'size', or 'quit'")

    while True:
        try:
            ready, _, _ = select.select([rfd], [], [], 0.2)
        except InterruptedError:
            continue
        if not ready:
            continue
        try:
            chunk = os.read(rfd, 65536)
        except OSError:
            chunk = b""
        if not chunk:
            break
        pending += chunk
        while b"\n" in pending:
            raw, _, pending = pending.partition(b"\n")
            line = raw.rstrip(b"\r").decode("utf-8", "replace")
            if not line:
                continue
            if not app.handle(line):
                return 0
    app.emit("EOF on stdin")
    return 0


if __name__ == "__main__":
    signal.signal(signal.SIGPIPE, signal.SIG_DFL)
    raise SystemExit(main())
