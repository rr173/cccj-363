"""Preloaded interactive exercise program (never user-uploaded code).

It is deterministic and self-verifying so that tests and operators can check
the session service from the outside:

* prints ``pid=<pid> session=<secret>`` first,
* echoes every input line as ``ECHO <line>`` (the pty itself is in raw mode),
* answers ``size`` with the current terminal size,
* switches to a large deterministic output burst on ``flood``,
* emits a string split *inside* a multi-byte UTF-8 character on ``utf8``,
* prints ``DONE 0`` and exits on ``quit``.

Exam commands
-------------
The same program carries the terminal side of a timed exam; these commands
only exist while an exam is open for this session:

* ``items``               list the item numbers (never the expected answers),
* ``answer <item> <text>``  set an item in the local draft,
* ``clear <item>``        empty one item of the draft (or all with no item),
* ``draft``               show the current draft,
* ``save <submission_no>``  hand the whole draft to the server once.

The draft lives only in this process.  A save is transmitted to the server
over an inherited (non-PTY) socket, so the bytes a student types and the echo
on the terminal are never mistaken for a submission.  The server alone decides
whether a save was accepted; this program prints whatever it answered.
"""

from __future__ import annotations

import json
import os
import select
import shlex
import signal
import socket
import sys
import termios
import time
import tty

START = time.monotonic()
_out = sys.stdout.buffer

MAX_DRAFT_BYTES = 512 * 1024


class ExamChannel:
    """One-connection channel to the session daemon for a single save.

    The path is handed over the environment at spawn time, so an exam may be
    started long after the exercise program is already running.  The daemon
    verifies (via ``SO_PEERCRED``) that the peer is this very exercise process,
    then adjudicates the request against the shared exam state.  Nothing about
    the save travels over the PTY, so no amount of echoed/typed bytes can be
    mistaken for a successful submission.
    """

    def __init__(self) -> None:
        self.path = os.environ.get("PTY_EXAM_SOCK") or ""

    @property
    def available(self) -> bool:
        return bool(self.path)

    def submit(self, submission_no: str, answers: dict) -> dict:
        return self.request({"op": "save", "submission_no": submission_no,
                             "answers": answers})

    def request(self, payload: dict) -> dict:
        if not self.path:
            return {"ok": False, "error": "no_exam",
                    "message": "this session has no exam"}
        sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        try:
            sock.settimeout(20.0)
            sock.connect(self.path)
            body = json.dumps(payload).encode()
            sock.sendall(body + b"\n")
            sock.shutdown(socket.SHUT_WR)
            chunks = []
            while True:
                chunk = sock.recv(65536)
                if not chunk:
                    break
                chunks.append(chunk)
                if b"\n" in chunk:
                    break
            raw = b"".join(chunks).split(b"\n", 1)[0]
            return json.loads(raw.decode() or "{}")
        except (OSError, ValueError) as exc:
            return {"ok": False, "error": "channel_failed", "message": str(exc)}
        finally:
            try:
                sock.close()
            except OSError:
                pass


class Exercise:
    def __init__(self, session: str, flood_lines: int, flood_bytes: int):
        self.session = session
        self.flood_lines = flood_lines
        self.flood_bytes = flood_bytes
        self.offset = 0
        self.exam = ExamChannel()
        self.draft: dict[str, str] = {}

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
        if line == "help":
            self.help()
            return True
        if self.exam_handle(line):
            return True
        self.emit(f"UNKNOWN {line}")
        return True

    # -- exam commands -----------------------------------------------------
    def help(self) -> None:
        self.emit("COMMANDS flood utf8 size quit help")
        if self.exam.available:
            self.emit("EXAM items | answer <item> <text> | clear [item] | "
                      "draft | save <submission_no>")

    def exam_handle(self, line: str) -> bool:
        """Handle the answer-sheet commands; return False when not one of them."""
        try:
            argv = shlex.split(line)
        except ValueError:
            return False
        if not argv:
            return False
        cmd = argv[0]
        if cmd not in ("items", "answer", "clear", "draft", "save"):
            return False
        if not self.exam.available:
            self.emit("EXAM unavailable: this session has no exam")
            return True
        if cmd == "items":
            self.exam_items()
        elif cmd == "answer":
            self.exam_answer(argv[1:])
        elif cmd == "clear":
            self.exam_clear(argv[1:])
        elif cmd == "draft":
            self.exam_draft()
        else:
            self.exam_save(argv[1:])
        return True

    def _draft_size(self) -> int:
        return len(json.dumps(self.draft).encode())

    def exam_items(self) -> None:
        # Item numbers come from the server's start request; the expected
        # answers are never sent to a terminal.
        reply = self.exam.request({"op": "items"})
        if not reply.get("ok"):
            self.emit(f"EXAM unavailable: {reply.get('error')} "
                      f"{reply.get('message', '')}".rstrip())
            return
        listing = [str(i) for i in (reply.get("items") or [])]
        if listing:
            self.emit(f"ITEMS {len(listing)} {' '.join(listing)}")
        else:
            self.emit("ITEMS 0")

    def exam_answer(self, args: list[str]) -> None:
        if len(args) < 2:
            self.emit("ERROR usage: answer <item> <text>")
            return
        item, value = args[0], " ".join(args[1:])
        previous = self.draft.get(item)
        self.draft[item] = value
        if self._draft_size() > MAX_DRAFT_BYTES:
            if previous is None:
                del self.draft[item]
            else:
                self.draft[item] = previous
            self.emit("ERROR draft is too large")
            return
        self.emit(f"ANSWER {item} set ({len(value)} chars)")

    def exam_clear(self, args: list[str]) -> None:
        if not args:
            self.draft.clear()
            self.emit("CLEAR all")
            return
        item = args[0]
        if item not in self.draft:
            self.emit(f"CLEAR {item} (was empty)")
            return
        del self.draft[item]
        self.emit(f"CLEAR {item}")

    def exam_draft(self) -> None:
        if not self.draft:
            self.emit("DRAFT empty")
            return
        for item in sorted(self.draft):
            self.emit(f"DRAFT {item} {self.draft[item]}")

    def exam_save(self, args: list[str]) -> None:
        if len(args) != 1:
            self.emit("ERROR usage: save <submission_no>")
            return
        submission_no = args[0]
        # The draft is *not* modified by a save (or by its failure); only the
        # server's verdict decides whether a submission exists.
        reply = self.exam.submit(submission_no, dict(self.draft))
        if reply.get("ok"):
            note = "duplicate" if reply.get("duplicate") else "accepted"
            self.emit(f"SAVED {submission_no} seq={reply.get('seq')} "
                      f"{note} items={reply.get('item_count')}")
        else:
            self.emit(f"SAVE_FAILED {submission_no} {reply.get('error')} "
                      f"{reply.get('message', '')}".rstrip())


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
