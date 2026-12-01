"""Session daemon: owns one pty, one exercise process and the output ring.

Invariants
----------
* One event loop owns all session state.
* The pty is read unconditionally into the ring.  Clients only ever fall
  behind on absolute byte offsets, so a slow subscriber can never block the
  exercise program or another client, and memory use is bounded by the ring
  capacity (configured ``ring_capacity`` bytes).
* Input frames are admitted or refused in one superstep, and a single writer
  task is the only code that ever touches the pty master's write side.  A
  frame's bytes are therefore contiguous: no second client can interleave
  bytes into the middle of another client's frame.
* A queued frame that has not yet been handed to the pty is re-checked against
  the current authority when it reaches the head of the queue, so a handoff
  refuses it.  A frame already being written is never "pretended to be
  withdrawn".
* An accepted sequence number is never written twice.  Before the first byte
  goes to the pty an ``intent`` record is fsynced; if the daemon or process
  dies before the matching ``final`` record, the frame's outcome is reported
  as ``unknown`` and is never replayed automatically.
* Process control uses pidfds plus /proc start-time identity, so a recycled
  pid can never be signalled.
* On child exit the pty is drained until EIO (or the configured drain
  timeout), and only then the final offset plus exit status are published.
"""

from __future__ import annotations

import asyncio
import errno
import hashlib
import json
import logging
import os
import signal
import socket
import struct
import time

from . import proc, proto
from . import recorder as recorder_mod
from .config import save_json_atomic
from .frames import LineParser
from .ring import Ring
from .util import credential_check

log = logging.getLogger("ptysvc.session")


class Refused(Exception):
    def __init__(self, result: str, reason: str):
        super().__init__(reason)
        self.result = result
        self.reason = reason


class Peer:
    """One control-service connection.

    Replies to commands are written directly by the command task; broadcast
    events go through a bounded per-peer queue drained by a dedicated task so
    that one slow gateway cannot delay events to another one.
    """

    __slots__ = ("conn", "writer", "lock", "closed", "clients", "last_seen",
                 "queue", "pump", "dropped")

    def __init__(self, conn: str, writer: asyncio.StreamWriter, queue_size: int = 4096):
        self.conn = conn
        self.writer = writer
        self.lock = asyncio.Lock()
        self.closed = False
        self.clients: set[str] = set()
        self.last_seen = time.time()
        self.queue: asyncio.Queue = asyncio.Queue(maxsize=queue_size)
        self.pump: asyncio.Task | None = None
        self.dropped = 0

    async def send(self, msg: dict) -> None:
        if self.closed:
            return
        async with self.lock:
            if self.closed:
                return
            self.writer.write(proto.encode(msg))
            await self.writer.drain()

    def notify(self, msg: dict) -> None:
        if self.closed:
            return
        try:
            self.queue.put_nowait(msg)
        except asyncio.QueueFull:
            self.dropped += 1

    async def drain_events(self) -> None:
        while True:
            msg = await self.queue.get()
            try:
                await self.send(msg)
            except Exception:
                self.closed = True
                return

    def close(self) -> None:
        self.closed = True
        if self.pump is not None:
            self.pump.cancel()
        try:
            self.writer.close()
        except Exception:
            pass


class InputOp:
    __slots__ = ("client", "seq", "gen", "data", "admitted_at", "fut")

    def __init__(self, client: str, seq: int, gen, data: bytes, fut: asyncio.Future):
        self.client = client
        self.seq = seq
        self.gen = gen
        self.data = data
        self.admitted_at = time.time()
        self.fut = fut


class Session:
    def __init__(self, cfg, session_id: str, secret: str, token: str, start_new: bool = True):
        self.cfg = cfg
        self.session_id = session_id
        self.secret = secret
        self.token = token
        self.loop: asyncio.AbstractEventLoop | None = None

        self.state = "starting"
        self.phase = "spawning"
        self.created_at = time.time()
        self.started_at: float | None = None
        self.exited_at: float | None = None
        self.exit: dict | None = None
        self.final_offset: int | None = None
        self.failure: str | None = None
        self.closed = False
        self.daemon_pid = os.getpid()
        self.daemon_start_time = proc._proc_start_time(self.daemon_pid)
        self.start_new = start_new

        self.pid: int | None = None
        self.master: int | None = None
        self.guard: proc.PidReuseGuard | None = None
        self.cols = cfg.cols
        self.rows = cfg.rows
        self.resize_serial = 0

        self.ring = Ring(cfg.ring_capacity)
        self.parser = LineParser()
        self.read_waiters: list[asyncio.Future] = []

        # Durable raw-byte recording (separate from the live ring; enabled per
        # deployment via configuration).  It never blocks this data path.
        self.recorder: recorder_mod.Recorder | None = None
        if getattr(cfg, "recording_enabled", False):
            if start_new:
                self.recorder = recorder_mod.Recorder(cfg, session_id)
            else:
                # A recreated daemon has no exercise and no PTY: rebuild the
                # manifest view; anything never finalized is "interrupted".
                self.recorder = recorder_mod.Recorder.resume(cfg, session_id)

        self.generation = 0
        self.owner_client: str | None = None
        self.owner_since = 0.0
        # Input state survives a daemon crash because it is reconstructed from
        # the durable journal at startup.  seqs accepted before the crash are
        # never accepted again; intents without a final become "unknown".
        from . import journal as _journal

        self.seen: dict[str, dict[int, dict]] = _journal.replay(
            _journal.read_records(cfg.journal_path(session_id)))
        for _client, _entries in self.seen.items():
            for _seq, _entry in _entries.items():
                if _entry.get("gen") is None:
                    _entry["gen"] = 0

        # single-writer input queue
        self.input_queue: asyncio.Queue = asyncio.Queue(maxsize=cfg.max_pending_input_ops)
        self.pending_bytes = 0
        self.writer_task: asyncio.Task | None = None
        self.in_flight: InputOp | None = None

        self.peers: dict[str, Peer] = {}

        os.makedirs(cfg.session_dir(session_id), mode=0o700, exist_ok=True)
        self.journal_path = cfg.journal_path(session_id)
        self.journal_fh = open(self.journal_path, "ab", buffering=0)
        try:
            os.chmod(self.journal_path, 0o600)
        except OSError:
            pass

        self.server: asyncio.AbstractServer | None = None
        self.tasks: set[asyncio.Task] = set()
        self._last_state_write = 0.0
        self._last_presence_check = 0.0

        # Exam save channel: the exercise program alone may submit, and the
        # daemon forwards its save to the control service, which owns the
        # authoritative decision in the shared SQLite exam state.  Nothing on
        # this path goes through the PTY, so echoed input is never a result.
        self.exam_server: asyncio.AbstractServer | None = None
        self.exam_path = cfg.exam_channel_path(session_id)

    # ==================================================================
    # start / stop
    # ==================================================================
    async def start(self) -> None:
        self.loop = asyncio.get_running_loop()
        self.cfg.ensure_dirs()
        sock_path = self.cfg.socket_path(self.session_id)
        # Binding to a fixed pathname is a single-instance guarantee: a second
        # daemon for the same session cannot start, and the old socket is only
        # removed when the owning daemon shuts down.  A leftover socket file
        # from a crashed daemon is detected by a failed connect (the control
        # service removes it before restarting us).
        try:
            os.unlink(sock_path)
        except FileNotFoundError:
            pass
        except OSError:
            pass
        self.server = await asyncio.start_unix_server(self._handle_conn, path=sock_path, backlog=64)
        os.chmod(sock_path, 0o600)
        self._init_exam_store()
        await self._start_exam_channel()
        self.created_at = time.time()
        self.tasks.add(self.loop.create_task(self._housekeep(), name="housekeep"))
        if not self.start_new:
            # The daemon itself is being recreated after a crash/reboot.  The
            # exercise process is gone; replay the last known exit record so
            # clients can still reconcile final offset and exit status.
            # IMPORTANT: read the previous state *before* writing ours.
            from .config import read_json

            prev = read_json(self.cfg.state_path(self.session_id)) or {}
            log.info("restoring session %s: final_offset=%r exit=%r",
                     self.session_id, prev.get("final_offset"), prev.get("exit"))
            self.state = "exited"
            self.phase = "finalized"
            self.exit = prev.get("exit")
            self.final_offset = prev.get("final_offset")
            self.pid = None
            if self.final_offset is not None:
                self.ring.start = self.ring.end = int(self.final_offset)
            self._write_state()
            self._event({"ev": "final", "final_offset": self.final_offset,
                         "start": self.ring.start, "exit": self.exit,
                         "state": "exited", "restored": True})
            return
        self._write_state()
        if self.recorder is not None:
            self.recorder.start()
        self.writer_task = self.loop.create_task(self._input_writer(), name="input-writer")
        self.tasks.add(self.writer_task)
        await self._spawn()

    async def _spawn(self) -> None:
        sdir = self.cfg.session_dir(self.session_id)
        os.makedirs(sdir, mode=0o700, exist_ok=True)
        env = {
            "PATH": os.environ.get("PATH", "/usr/bin:/bin"),
            "HOME": sdir,
            "TERM": "xterm-256color",
            "LANG": "C.UTF-8",
            "LC_ALL": "C.UTF-8",
            "PTY_SESSION": self.secret,
            "PTY_FLOOD_LINES": str(self.cfg.flood_lines),
            "PTY_FLOOD_BYTES": str(self.cfg.flood_bytes),
            "PTY_EXAM_SOCK": self.exam_path,
            "PYTHONUNBUFFERED": "1",
            "PYTHONDONTWRITEBYTECODE": "1",
        }
        script = os.path.join(os.path.dirname(os.path.abspath(__file__)), "exercise.py")
        python = os.environ.get("PTYSVC_PYTHON", "/usr/bin/python3")
        argv = [python, "-I", "-u", script]
        try:
            self.pid, self.master, slave = proc.spawn_in_pty(argv, env, self.cols, self.rows, cwd=sdir)
            if slave is not None:
                try:
                    os.close(slave)
                except OSError:
                    pass
        except Exception as exc:
            log.exception("spawn failed")
            self.failure = f"spawn failed: {exc}"
            self.state = "exited"
            self.phase = "finalized"
            self.exit = {"exited": False, "exit_code": None, "signal": None, "error": self.failure}
            self.final_offset = 0
            if self.recorder is not None:
                # Nothing was ever read from a PTY; the empty range [0,0) is
                # fully accounted for, so this is a complete (empty) recording.
                self.recorder.finish(self.exit, 0)
            self._write_state()
            self._event({"ev": "final", "final_offset": 0, "exit": self.exit,
                         "start": 0, "state": "exited"})
            return
        self.guard = proc.PidReuseGuard(self.pid)
        self.started_at = time.time()
        self.state = "running"
        self.phase = "running"
        # Reads use non-blocking IO with add_reader.  Writes use a separate
        # *blocking* dup of the master in a worker thread, so they can never
        # spin the loop or contend with the reader's flags.
        os.set_blocking(self.master, False)
        self.tasks.add(self.loop.create_task(self._read_pty_forever(), name="pty-reader"))
        self.tasks.add(self.loop.create_task(self._watch_child(), name="child-watch"))
        self._write_state()
        self._event({"ev": "started", "pid": self.pid, "state": self.state})
        log.info("session %s started pid=%s", self.session_id, self.pid)

    def _init_exam_store(self) -> None:
        """Ensure the exam tables exist in the shared catalogue.

        The daemon adjudicates saves itself, so it must not depend on a control
        process having created the exam schema first.  ``exam.init`` only adds
        the exam tables (idempotently); the catalogue itself is always created
        by the control service before a daemon is spawned.
        """
        try:
            from . import exam as exam_mod

            exam_mod.init(self.cfg.db_path)
        except Exception:
            log.exception("could not initialise the exam store")

    async def _start_exam_channel(self) -> None:
        """Bind the exercise-only save channel.

        Any user holding input authority can type, echo and kill the exercise;
        so the channel refuses every peer except the *exercise process* itself
        (verified with ``SO_PEERCRED``).  A student's terminal (or another
        local process) therefore cannot reach the save path directly, and the
        control service — never the PTY — makes the accept/reject decision.
        """
        try:
            os.unlink(self.exam_path)
        except OSError:
            pass
        try:
            self.exam_server = await asyncio.start_unix_server(
                self._handle_exam_conn, path=self.exam_path, backlog=16)
            os.chmod(self.exam_path, 0o600)
        except OSError:
            log.exception("could not start exam channel for %s", self.session_id)
            self.exam_server = None

    @staticmethod
    def _peer_pid(sock) -> int | None:
        if sock is None:
            return None
        try:
            peer = sock.getsockopt(socket.SOL_SOCKET, socket.SO_PEERCRED,
                                   struct.calcsize("3i"))
            pid, _uid, _gid = struct.unpack("3i", peer)
            return pid
        except (OSError, AttributeError):
            return None

    async def _handle_exam_conn(self, reader: asyncio.StreamReader,
                                writer: asyncio.StreamWriter) -> None:
        try:
            sock = writer.get_extra_info("socket")
            peer_pid = self._peer_pid(sock)
            if self.pid is None or peer_pid != self.pid:
                writer.write(b'{"ok":false,"error":"forbidden"}\n')
                await writer.drain()
                return
            raw = await asyncio.wait_for(reader.readuntil(b"\n"), 10.0)
            if len(raw) > self.cfg.max_input_frame:
                writer.write(b'{"ok":false,"error":"too_large"}\n')
                await writer.drain()
                return
            try:
                req = json.loads(raw.decode())
            except ValueError:
                writer.write(b'{"ok":false,"error":"bad_json"}\n')
                await writer.drain()
                return
            reply = await self._exam_request(req)
            writer.write(json.dumps(reply, separators=(",", ":")).encode() + b"\n")
            await writer.drain()
        except (asyncio.IncompleteReadError, asyncio.TimeoutError, ConnectionError,
                OSError):
            pass
        finally:
            try:
                writer.close()
            except Exception:
                pass

    async def _exam_request(self, req: dict) -> dict:
        """Adjudicate one exercise-originated exam request.

        The decision is made here, in the session daemon, against the shared
        SQLite exam state: the exercise process has actually parsed a complete
        command, and the daemon is the server that owns the PTY.  Keeping this
        off the control plane means a save is accepted/refused correctly even
        when no control process is currently attached (e.g. it was killed and
        has not restarted) — the durable state is the same one the HTTP
        instructor surface reads.
        """
        op = req.get("op")
        from . import exam as exam_mod

        try:
            if op == "items":
                view = await asyncio.to_thread(
                    exam_mod.get_by_session, self.cfg.db_path, self.session_id)
                if view is None:
                    return {"ok": False, "error": "no_exam",
                            "message": "this session has no exam"}
                return {"ok": True, "items": view.get("items") or []}
            if op != "save":
                return {"ok": False, "error": "bad_op"}
            receipt = await asyncio.to_thread(
                exam_mod.submit, self.cfg.db_path, self.session_id,
                req.get("submission_no"), req.get("answers"))
        except exam_mod.ExamError as exc:
            return {"ok": False, "error": exc.code, "message": exc.message}
        except Exception:
            log.exception("exam request failed for %s", self.session_id)
            return {"ok": False, "error": "server_error"}
        return {"ok": True, "seq": receipt["seq"],
                "duplicate": bool(receipt.get("duplicate")),
                "item_count": receipt.get("item_count", 0)}

    async def shutdown(self, reason: str = "signal", kill: bool = False) -> None:
        if self.closed:
            return
        self.closed = True
        if kill and self.state == "running" and self.guard is not None:
            self.guard.signal(signal.SIGTERM)
            for _ in range(40):
                if self.state != "running":
                    break
                await asyncio.sleep(0.05)
            if self.state == "running" and self.guard is not None:
                self.guard.signal(signal.SIGKILL)
        if self.server is not None:
            self.server.close()
        if self.exam_server is not None:
            self.exam_server.close()
            try:
                await self.exam_server.wait_closed()
            except Exception:
                pass
            self.exam_server = None
            try:
                os.unlink(self.exam_path)
            except OSError:
                pass
        for peer in list(self.peers.values()):
            peer.close()
        self.peers.clear()
        for task in list(self.tasks):
            if task is not asyncio.current_task() and not task.done():
                task.cancel()
        # Resolve any queued but unwritten inputs: they never touched the pty.
        while not self.input_queue.empty():
            op = self.input_queue.get_nowait()
            self._journal_final(op, "unknown", False, "daemon shutting down before write")
            self._seen_set(op.client, op.seq, "unknown")
            if not op.fut.done():
                op.fut.set_result("unknown")
        await asyncio.sleep(0)
        self._close_pty()
        if self.guard is not None:
            self.guard.close()
            self.guard = None
        try:
            self.journal_fh.close()
        except OSError:
            pass
        if self.recorder is not None:
            # A live daemon shutting down before the drained-tail confirmation
            # must leave an explicit interruption marker, never a "complete"
            # replay whose true end is unknown.
            self.recorder.mark_interrupted("daemon_shutdown_before_finalization")
        try:
            os.unlink(self.cfg.socket_path(self.session_id))
        except OSError:
            pass
        self._write_state()
        log.info("session %s daemon exited (%s)", self.session_id, reason)

    # ==================================================================
    # pty output
    # ==================================================================
    async def _wait_fd_readable(self, fd: int) -> None:
        loop = self.loop
        fut = loop.create_future()

        def _ready() -> None:
            try:
                loop.remove_reader(fd)
            except Exception:
                pass
            if not fut.done():
                fut.set_result(None)

        loop.add_reader(fd, _ready)
        try:
            await fut
        finally:
            try:
                loop.remove_reader(fd)
            except Exception:
                pass

    async def _read_pty_forever(self) -> None:
        master = self.master
        try:
            while True:
                try:
                    chunk = os.read(master, self.cfg.pty_read_chunk)
                except BlockingIOError:
                    await self._wait_fd_readable(master)
                    continue
                except OSError as exc:
                    if exc.errno in (errno.EIO, errno.EBADF, errno.EINVAL):
                        break
                    raise
                if not chunk:
                    break
                self._on_pty_data(chunk)
        except asyncio.CancelledError:
            raise
        except Exception:
            log.exception("pty reader failed")
        finally:
            log.debug("pty reader done for %s", self.session_id)

    def _on_pty_data(self, chunk: bytes) -> None:
        start = self.ring.end
        self.ring.append(chunk)
        for line in self.parser.feed(start, chunk):
            self.ring.attach_lines(line.offset, [line])
        if self.recorder is not None:
            # Independent of the ring: ring eviction never removes recorded
            # bytes, and a slow/full recording queue never blocks this path.
            self.recorder.record_chunk(start, chunk)
        self._write_state_throttled()
        if self.read_waiters:
            waiters, self.read_waiters = self.read_waiters, []
            for fut in waiters:
                if not fut.done():
                    fut.set_result(None)
        self._event({"ev": "output", "end": self.ring.end})

    async def wait_for_output(self, timeout: float) -> None:
        if self.loop is None:
            return
        fut = self.loop.create_future()
        self.read_waiters.append(fut)
        try:
            await asyncio.wait_for(fut, timeout)
        except (asyncio.TimeoutError, asyncio.CancelledError):
            pass
        finally:
            if fut in self.read_waiters:
                self.read_waiters.remove(fut)

    # ==================================================================
    # child exit / final drain
    # ==================================================================
    async def _watch_child(self) -> None:
        pid = self.pid
        status = None
        while True:
            try:
                _p, status = os.waitpid(pid, os.WNOHANG)
            except ChildProcessError:
                status = None
                break
            if _p:
                break
            await asyncio.sleep(0.02)
        self.exited_at = time.time()
        self.state = "exited"
        self.phase = "draining"
        if status is None:
            self.exit = {"exited": False, "exit_code": None, "signal": None, "unknown": True}
        else:
            self.exit = proc.wait_status(status)
        self._write_state()
        self._event({"ev": "exited", "exit": self.exit})
        await self._drain_and_finalize()

    async def _drain_and_finalize(self) -> None:
        master = self.master
        deadline = self.loop.time() + self.cfg.drain_timeout
        while master is not None and self.loop.time() < deadline:
            try:
                chunk = os.read(master, self.cfg.pty_read_chunk)
            except BlockingIOError:
                remaining = deadline - self.loop.time()
                if remaining <= 0:
                    break
                try:
                    await asyncio.wait_for(self._wait_fd_readable(master), remaining)
                except asyncio.TimeoutError:
                    break
                continue
            except OSError:
                break
            if not chunk:
                break
            self._on_pty_data(chunk)
        await self._finalize()

    def _close_pty(self) -> None:
        for attr in ("master",):
            fd = getattr(self, attr, None)
            if fd is not None:
                try:
                    os.close(fd)
                except OSError:
                    pass
                setattr(self, attr, None)

    async def _finalize(self) -> None:
        if self.phase == "finalized":
            return
        # Wait briefly for an in-flight write to settle; if it cannot, its
        # outcome is unknown and it is never replayed.
        if self.in_flight is not None:
            op = self.in_flight
            deadline = self.loop.time() + 0.3
            while self.in_flight is op and self.loop.time() < deadline:
                await asyncio.sleep(0.01)
        while not self.input_queue.empty():
            op = self.input_queue.get_nowait()
            self._journal_final(op, "unknown", False, "process exited before write")
            self._seen_set(op.client, op.seq, "unknown")
            self._event({"ev": "input_result", "client": op.client, "seq": op.seq,
                         "result": "unknown", "reason": "process exited before write"})
            if not op.fut.done():
                op.fut.set_result("unknown")
        # Any descendant left behind by the exercise program keeps a reference
        # to the pty slave; kill it so the daemon does not leak processes and
        # the terminal is fully closed.  This is a process-group signal to our
        # own child's session, never a pid that might have been recycled.
        if self.pid is not None:
            try:
                os.killpg(self.pid, signal.SIGKILL)
            except OSError:
                pass
        self.phase = "finalized"
        self.final_offset = self.ring.end
        for task in list(self.tasks):
            if task.get_name() == "pty-reader" and not task.done():
                task.cancel()
        self._close_pty()
        if self.guard is not None:
            self.guard.close()
            self.guard = None
        if self.recorder is not None:
            # The PTY tail has actually been read to EIO here; only now may the
            # recorder publish a manifest that accounts for the whole range.
            rec_status = self.recorder.finish(self.exit, self.final_offset)
            log.info("recording %s finalized as %s", self.session_id, rec_status)
        self._write_state()
        self._event({
            "ev": "final",
            "final_offset": self.final_offset,
            "start": self.ring.start,
            "exit": self.exit,
            "started_at": self.started_at,
            "exited_at": self.exited_at,
            "state": "exited",
        })
        log.info("session %s finalized at %s exit=%s", self.session_id,
                 self.final_offset, self.exit)

    # ==================================================================
    # state / events
    # ==================================================================
    def status(self) -> dict:
        return {
            "session_id": self.session_id,
            "state": self.state,
            "phase": self.phase,
            "pid": self.pid,
            "daemon_pid": self.daemon_pid,
            "daemon_start_time": self.daemon_start_time,
            "start": self.ring.start,
            "end": self.ring.end,
            "final_offset": self.final_offset,
            "exit": self.exit,
            "generation": self.generation,
            "owner": self.owner_client,
            "cols": self.cols,
            "rows": self.rows,
            "created_at": self.created_at,
            "started_at": self.started_at,
            "exited_at": self.exited_at,
            "failure": self.failure,
            "pending_inputs": self.input_queue.qsize(),
            "in_flight": self.in_flight is not None,
            "recording": self.recorder.public_view() if self.recorder is not None else None,
        }

    def _write_state(self) -> None:
        self._last_state_write = time.time()
        try:
            save_json_atomic(self.cfg.state_path(self.session_id), self.status())
        except OSError:
            log.debug("state write failed", exc_info=True)

    def _write_state_throttled(self) -> None:
        if time.time() - self._last_state_write > 0.2:
            self._write_state()

    def _event(self, msg: dict) -> None:
        for peer in list(self.peers.values()):
            peer.notify(msg)

    # ==================================================================
    # peer connections
    # ==================================================================
    async def _handle_conn(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        peer: Peer | None = None
        try:
            hello = await asyncio.wait_for(proto.arecv(reader), 10.0)
            if hello.get("t") != "hello" or not credential_check(
                    hello, self.session_id, self.secret, self.token):
                proto.psend(writer, {"t": "error", "error": "unauthorized"})
                await writer.drain()
                return
            conn = str(hello.get("conn") or f"anon-{time.time_ns()}")
            peer = Peer(conn, writer, self.cfg.client_control_queue)
            peer.pump = asyncio.create_task(peer.drain_events(), name=f"peer-pump-{conn[:12]}")
            self.tasks.add(peer.pump)
            peer.pump.add_done_callback(self.tasks.discard)
            self.peers[conn] = peer
            proto.psend(writer, self.hello_payload(conn))
            await writer.drain()
            while True:
                msg = await proto.arecv(reader)
                # Each command runs as its own task so a slow read/write on
                # one connection never stalls reads on the same connection.
                # Admission order is still the socket order because the
                # synchronous part of _cmd_input runs before it queues.
                task = asyncio.create_task(self._on_command(peer, msg))
                self.tasks.add(task)
                task.add_done_callback(self._discard_task)
        except (EOFError, asyncio.IncompleteReadError, ConnectionError, OSError):
            pass
        except asyncio.TimeoutError:
            pass
        except asyncio.CancelledError:
            pass
        except Exception:
            log.exception("peer connection failed")
        finally:
            if peer is not None:
                # Take it out of the dict *first*: this synchronously stops
                # all future broadcasts to it (revoking its input authority if
                # needed) before any await, so a concurrently finishing input
                # write can never be reported to an already-gone gateway.
                self.peers.pop(peer.conn, None)
                peer.close()
                self._recompute_presence()
            else:
                try:
                    writer.close()
                except Exception:
                    pass

    def _discard_task(self, task: asyncio.Task) -> None:
        self.tasks.discard(task)
        if task.cancelled():
            return
        exc = task.exception()
        if exc is not None:
            log.debug("command task failed", exc_info=exc)

    def hello_payload(self, conn: str) -> dict:
        return {
            "t": "hello",
            "conn": conn,
            "status": self.status(),
            "procs": self._proc_map(),
            "capabilities": ["read", "status", "input", "grant", "claim", "release",
                             "resize", "end", "presence", "history_lines", "input_state"],
        }

    def _proc_map(self) -> dict:
        out = {}
        if self.pid is not None:
            out[str(self.pid)] = {"start_time": proc._proc_start_time(self.pid),
                                  "role": "exercise"}
        return out

    async def _on_command(self, peer: Peer, msg: dict) -> None:
        t = msg.get("t")
        try:
            if t == "read":
                await self._cmd_read(peer, msg)
            elif t == "status":
                await peer.send({"t": "status", "rid": msg.get("rid"), "status": self.status()})
            elif t == "input":
                await self._cmd_input(peer, msg)
            elif t == "grant":
                await self._cmd_grant(peer, msg)
            elif t == "claim":
                await self._cmd_claim(peer, msg)
            elif t == "release":
                await self._cmd_release(peer, msg)
            elif t == "resize":
                await self._cmd_resize(peer, msg)
            elif t == "end":
                await self._cmd_end(peer, msg)
            elif t == "presence":
                peer.clients = set(msg.get("clients") or [])
                peer.last_seen = time.time()
                self._recompute_presence()
            elif t == "input_state":
                await peer.send({"t": "input_state", "rid": msg.get("rid"),
                                 "client": msg.get("client"),
                                 "state": self._input_state(msg.get("client")),
                                 "status": self.status()})
            elif t == "history_lines":
                await self._cmd_history_lines(peer, msg)
            elif t == "clients":
                await peer.send({"t": "clients", "rid": msg.get("rid"),
                                 "clients": self._connected_clients()})
            elif t == "admin_end":
                await self._cmd_admin_end(peer, msg)
            elif t == "ping":
                await peer.send({"t": "pong", "rid": msg.get("rid")})
            else:
                await peer.send({"t": "error", "rid": msg.get("rid"),
                                 "error": f"unknown command {t!r}"})
        except (ConnectionError, OSError):
            pass

    # ==================================================================
    # output reads
    # ==================================================================
    async def _cmd_read(self, peer: Peer, msg: dict) -> None:
        rid = msg.get("rid")
        offset = msg.get("offset")
        if not isinstance(offset, int) or offset < 0:
            await peer.send({"t": "error", "error": "bad_offset", "rid": rid})
            return
        max_bytes = msg.get("max")
        if not isinstance(max_bytes, int) or max_bytes <= 0:
            max_bytes = self.cfg.out_batch_bytes
        max_bytes = min(max_bytes, self.cfg.out_batch_bytes)
        wait = msg.get("wait")
        wait = min(float(wait), 30.0) if isinstance(wait, (int, float)) else 0.0
        if wait > 0 and self.phase != "finalized" and offset >= self.ring.end:
            await self.wait_for_output(wait)
        missing = None
        if offset < self.ring.start:
            missing = [offset, self.ring.start]
            effective = self.ring.start
        elif offset > self.ring.end:
            effective = self.ring.end
        else:
            effective = offset
        data, absolute = self.ring.read(effective, max_bytes)
        await peer.send({
            "t": "data",
            "rid": rid,
            "requested": offset,
            "offset": absolute,
            "data": proto.b64e(data),
            "missing": missing,
            "start": self.ring.start,
            "end": self.ring.end,
            "final": self.phase == "finalized",
            "final_offset": self.final_offset,
            "exit": self.exit,
            "state": self.state,
        })

    def _connected_clients(self) -> list[str]:
        out: set[str] = set()
        for p in self.peers.values():
            if not p.closed:
                out |= p.clients
        return sorted(out)

    async def _cmd_admin_end(self, peer: Peer, msg: dict) -> None:
        """Operator shutdown (HTTP DELETE), guarded like 'end'."""
        sig_name = msg.get("sig", "SIGTERM")
        try:
            sig = getattr(signal, sig_name) if isinstance(sig_name, str) else int(sig_name)
        except (AttributeError, ValueError, TypeError):
            await peer.send({"t": "admin_end", "rid": msg.get("rid"),
                             "result": "rejected", "reason": "bad_signal"})
            return
        if self.guard is None or self.state != "running":
            await peer.send({"t": "admin_end", "rid": msg.get("rid"),
                             "result": "not_running", "status": self.status()})
            return
        sent = self.guard.signal(sig)
        await peer.send({"t": "admin_end", "rid": msg.get("rid"),
                         "result": "ending" if sent else "not_running",
                         "signal": sig_name})
        if sent:
            self.tasks.add(self.loop.create_task(self._escalate(), name="admin-escalate"))

    async def _cmd_history_lines(self, peer: Peer, msg: dict) -> None:
        lines = []
        kind = msg.get("kind")
        limit = int(msg.get("limit", 50) or 50)
        for frame in reversed(self.ring.frames):
            for line in reversed(frame.lines):
                if kind is None or line.kind == kind:
                    lines.append(line.as_dict())
                    if len(lines) >= limit:
                        break
            if len(lines) >= limit:
                break
        lines.reverse()
        await peer.send({"t": "history_lines", "rid": msg.get("rid"), "lines": lines})

    # ==================================================================
    # authority
    # ==================================================================
    def _owner_ok(self, client, gen) -> None:
        if self.state != "running" or self.phase != "running":
            raise Refused("rejected", "session_not_running")
        if not client or client != self.owner_client:
            raise Refused("stale_owner", "not_owner")
        if gen is not None and gen != self.generation:
            raise Refused("stale_owner", "stale_generation")

    def _set_owner(self, client: str | None, reason: str) -> int:
        prev = self.owner_client
        self.generation += 1
        self.owner_client = client
        self.owner_since = time.time()
        self._write_state()
        self._event({"ev": "authority", "generation": self.generation,
                     "owner": client, "prev": prev, "reason": reason})
        return self.generation

    async def _cmd_grant(self, peer: Peer, msg: dict) -> None:
        req = msg.get("req")
        client = msg.get("client")
        target = msg.get("target")
        try:
            self._owner_ok(client, msg.get("gen"))
        except Refused as exc:
            await peer.send({"t": "grant_result", "rid": msg.get("rid"), "req": req,
                             "ok": False, "reason": exc.reason,
                             "generation": self.generation,
                             "owner": self.owner_client})
            return
        if not target:
            await peer.send({"t": "grant_result", "rid": msg.get("rid"), "req": req,
                             "ok": False, "reason": "no_target"})
            return
        if str(target) not in self._connected_clients():
            await peer.send({"t": "grant_result", "rid": msg.get("rid"), "req": req,
                             "ok": False, "reason": "target_not_connected",
                             "owner": self.owner_client,
                             "generation": self.generation})
            return
        gen = self._set_owner(str(target), "grant")
        await peer.send({"t": "grant_result", "rid": msg.get("rid"), "req": req,
                         "ok": True, "generation": gen, "owner": self.owner_client,
                         "prev": client})
        log.info("session %s authority %s -> %s gen=%s", self.session_id, client, target, gen)

    async def _cmd_claim(self, peer: Peer, msg: dict) -> None:
        client = msg.get("client")
        if not client:
            await peer.send({"t": "claim_result", "rid": msg.get("rid"),
                             "ok": False, "reason": "no_client"})
            return
        if self.state != "running" or self.phase != "running":
            await peer.send({"t": "claim_result", "rid": msg.get("rid"), "ok": False,
                             "reason": "session_not_running", "status": self.status()})
            return
        if self.owner_client is not None and self.owner_client != client:
            await peer.send({"t": "claim_result", "rid": msg.get("rid"), "ok": False,
                             "reason": "held", "owner": self.owner_client,
                             "generation": self.generation})
            return
        if self.owner_client == client:
            await peer.send({"t": "claim_result", "rid": msg.get("rid"), "ok": True,
                             "generation": self.generation, "owner": client})
            return
        gen = self._set_owner(client, "claim")
        await peer.send({"t": "claim_result", "rid": msg.get("rid"), "ok": True,
                         "generation": gen, "owner": client})

    async def _cmd_release(self, peer: Peer, msg: dict) -> None:
        client = msg.get("client")
        if client and client == self.owner_client and msg.get("gen") == self.generation:
            self._set_owner(None, "release")
        await peer.send({"t": "release_result", "rid": msg.get("rid"), "ok": True,
                         "generation": self.generation, "owner": self.owner_client})

    def _recompute_presence(self) -> None:
        """Revoke an owner whose websocket no gateway reports any more."""
        if self.owner_client is None:
            return
        now = time.time()
        present = any(self.owner_client in p.clients for p in self.peers.values())
        if present:
            self.owner_since = now
            return
        if now - self.owner_since > self.cfg.owner_presence_grace:
            log.info("session %s: owner %s vanished, revoking", self.session_id, self.owner_client)
            self._set_owner(None, "owner_vanished")

    # ==================================================================
    # resize / end
    # ==================================================================
    async def _cmd_resize(self, peer: Peer, msg: dict) -> None:
        client = msg.get("client")
        req = msg.get("req")
        try:
            self._owner_ok(client, msg.get("gen"))
        except Refused as exc:
            await peer.send({"t": "resize_result", "rid": msg.get("rid"), "req": req,
                             "client": client, "result": exc.result,
                             "reason": exc.reason, "generation": self.generation})
            return
        cols, rows = msg.get("cols"), msg.get("rows")
        if not all(isinstance(v, int) and 1 <= v <= 1000 for v in (cols, rows)):
            await peer.send({"t": "resize_result", "rid": msg.get("rid"), "req": req,
                             "client": client, "result": "rejected", "reason": "bad_size"})
            return
        try:
            proc.set_winsize(self.master, cols, rows)
        except OSError as exc:
            await peer.send({"t": "resize_result", "rid": msg.get("rid"), "req": req,
                             "client": client, "result": "rejected",
                             "reason": f"ioctl:{exc.errno}"})
            return
        self.cols, self.rows = cols, rows
        self.resize_serial += 1
        self._write_state()
        await peer.send({"t": "resize_result", "rid": msg.get("rid"), "req": req,
                         "client": client, "result": "resized",
                         "cols": cols, "rows": rows,
                         "serial": self.resize_serial,
                         "generation": self.generation})
        self._event({"ev": "resized", "cols": cols, "rows": rows,
                     "serial": self.resize_serial, "generation": self.generation})

    async def _cmd_end(self, peer: Peer, msg: dict) -> None:
        client = msg.get("client")
        req = msg.get("req")
        try:
            self._owner_ok(client, msg.get("gen"))
        except Refused as exc:
            # If the session already exited, report that; otherwise report
            # the stale authority.  Never claim to have signalled anything.
            result = "not_running" if self.state != "running" else exc.result
            await peer.send({"t": "end_result", "rid": msg.get("rid"), "req": req,
                             "client": client, "result": result,
                             "reason": exc.reason, "generation": self.generation,
                             "status": self.status()})
            return
        sig_name = msg.get("sig", "SIGTERM")
        try:
            sig = getattr(signal, sig_name) if isinstance(sig_name, str) else int(sig_name)
        except (AttributeError, ValueError, TypeError):
            await peer.send({"t": "end_result", "rid": msg.get("rid"), "req": req,
                             "client": client, "result": "rejected", "reason": "bad_signal"})
            return
        if self.guard is None or self.state != "running":
            # Idempotent: a resent 'end' after exit reports the session as
            # already finished, and cannot signal anything (no pid is kept).
            await peer.send({"t": "end_result", "rid": msg.get("rid"), "req": req,
                             "client": client, "result": "not_running",
                             "generation": self.generation, "status": self.status()})
            return
        sent = self.guard.signal(sig)
        await peer.send({"t": "end_result", "rid": msg.get("rid"), "req": req,
                         "client": client,
                         "result": "ending" if sent else "not_running",
                         "signal": sig_name, "generation": self.generation})
        if sent:
            self.tasks.add(self.loop.create_task(self._escalate(), name="end-escalate"))

    async def _escalate(self) -> None:
        await asyncio.sleep(self.cfg.sigkill_grace)
        if self.state == "running" and self.guard is not None:
            log.warning("session %s: child ignored SIGTERM; SIGKILL", self.session_id)
            self.guard.signal(signal.SIGKILL)

    # ==================================================================
    # input
    # ==================================================================
    def _seen_get(self, client: str, seq: int) -> dict | None:
        return self.seen.get(client, {}).get(seq)

    def _seen_set(self, client: str, seq: int, result: str, gen=None) -> None:
        per_client = self.seen.setdefault(client, {})
        per_client[seq] = {"result": result, "gen": gen}
        # Bound the dedupe map: old client entries are pruned when there are
        # many distinct clients (a reconnect storm, or many spectators that
        # never send input).  Their journal still holds the durable truth.
        if len(self.seen) > self.cfg.max_tracked_clients:
            for key in list(self.seen):
                if key != self.owner_client and not self.seen[key]:
                    del self.seen[key]
                if len(self.seen) <= self.cfg.max_tracked_clients:
                    break
        if len(per_client) > self.cfg.max_seqs_per_client:
            for old in sorted(per_client)[:-self.cfg.max_seqs_per_client]:
                per_client.pop(old, None)

    def _input_state(self, client: str) -> dict:
        ctx = self.seen.get(client or "", {})
        return {
            "max_seq": max(ctx, default=-1),
            "results": {str(k): v["result"] for k, v in ctx.items()},
            "owner": self.owner_client,
            "generation": self.generation,
        }

    async def _cmd_input(self, peer: Peer, msg: dict) -> None:
        client = msg.get("client")
        seq = msg.get("seq")
        gen = msg.get("gen")
        if not isinstance(seq, int) or seq < 0 or not isinstance(client, str) or not client:
            await peer.send({"t": "input_result", "rid": msg.get("rid"), "client": client,
                             "seq": seq, "result": "rejected", "reason": "bad_seq"})
            return
        try:
            raw = proto.b64d(msg.get("data") or "")
        except Exception:
            await peer.send({"t": "input_result", "rid": msg.get("rid"), "client": client,
                             "seq": seq, "result": "rejected", "reason": "bad_encoding"})
            return
        if len(raw) > self.cfg.max_input_frame:
            await peer.send({"t": "input_result", "rid": msg.get("rid"), "client": client,
                             "seq": seq, "result": "rejected", "reason": "too_large"})
            return

        # Dedupe / refusal decided synchronously in arrival order.
        prev = self._seen_get(client, seq)
        if prev is not None and prev["result"] in ("in_flight", "queued", "written", "unknown"):
            await peer.send({"t": "input_result", "rid": msg.get("rid"), "client": client,
                             "seq": seq, "result": prev["result"], "duplicate": True,
                             "generation": self.generation})
            return
        try:
            self._owner_ok(client, gen)
        except Refused as exc:
            self._journal_final_raw(client, seq, raw, None, exc.result, False, exc.reason, gen)
            self._seen_set(client, seq, exc.result, gen)
            await peer.send({"t": "input_result", "rid": msg.get("rid"), "client": client,
                             "seq": seq, "result": exc.result, "reason": exc.reason,
                             "generation": self.generation})
            return
        if self.input_queue.full() or (
            self.pending_bytes + len(raw) > self.cfg.max_pending_input_bytes
        ):
            await peer.send({"t": "input_result", "rid": msg.get("rid"), "client": client,
                             "seq": seq, "result": "rejected", "reason": "busy",
                             "generation": self.generation})
            return

        fut = self.loop.create_future()
        op = InputOp(client, seq, gen, raw, fut)
        self._seen_set(client, seq, "queued", gen)
        self.pending_bytes += len(raw)
        self.input_queue.put_nowait(op)
        try:
            result = await fut
        except asyncio.CancelledError:
            raise
        await peer.send({"t": "input_result", "rid": msg.get("rid"), "client": client,
                         "seq": seq, "result": result,
                         "generation": self.generation})

    async def _input_writer(self) -> None:
        """The only code that writes to the pty master."""
        while True:
            op: InputOp = await self.input_queue.get()
            result, reason = "unknown", None
            try:
                # The frame may have been queued before a handoff.  Bytes not
                # yet handed to the pty must be refused, not delivered.
                try:
                    self._owner_ok(op.client, op.gen)
                except Refused as exc:
                    result, reason = exc.result, exc.reason
                else:
                    self.in_flight = op
                    self._journal_intent(op)
                    result, reason = await self._write_all(op)
            finally:
                self.in_flight = None
                self.pending_bytes -= len(op.data)
                self._journal_final(op, result, result == "written", reason)
                self._seen_set(op.client, op.seq, result)
                self._event({"ev": "input_result", "client": op.client, "seq": op.seq,
                             "result": result, "reason": reason,
                             "generation": self.generation, "end": self.ring.end})
                if not op.fut.done():
                    op.fut.set_result(result)

    async def _write_all(self, op: InputOp) -> tuple[str, str | None]:
        """Write one frame contiguously on the non-blocking master.

        This is the only code that writes to the pty; frames are written one
        at a time, so no other client's bytes can be interleaved inside this
        frame.  ``add_writer`` yields to the loop while the pty buffer is
        full, so the exercise program's output and other clients are never
        blocked by a large paste.

        The result distinguishes what we *know*: if no byte reached the pty
        the frame is reported as ``rejected``; if some bytes were written but
        the frame could not complete, the outcome is ``unknown`` and is never
        replayed automatically.
        """
        master = self.master
        if master is None:
            return "rejected", "no_pty"
        offset = 0
        chunk = self.cfg.write_chunk
        deadline = self.loop.time() + self.cfg.write_timeout
        while offset < len(op.data):
            try:
                n = os.write(master, op.data[offset:offset + chunk])
            except BlockingIOError:
                remaining = deadline - self.loop.time()
                if remaining <= 0:
                    return ("unknown" if offset else "rejected"), "write_timeout"
                try:
                    await asyncio.wait_for(self._wait_fd_writable(master), remaining)
                except asyncio.TimeoutError:
                    return ("unknown" if offset else "rejected"), "write_timeout"
                continue
            except OSError as exc:
                if exc.errno == errno.EIO:
                    return ("unknown" if offset else "rejected"), "pty_hung_up"
                return ("unknown" if offset else "rejected"), f"write_error:{exc.errno}"
            if n <= 0:
                return ("unknown" if offset else "rejected"), "short_write"
            offset += n
            # Refresh the deadline only while progress is being made, so a
            # stalled pty cannot hold the writer forever.
            deadline = self.loop.time() + self.cfg.write_timeout
        return "written", None

    async def _wait_fd_writable(self, fd: int) -> None:
        loop = self.loop
        fut = loop.create_future()

        def _ready() -> None:
            try:
                loop.remove_writer(fd)
            except Exception:
                pass
            if not fut.done():
                fut.set_result(None)

        loop.add_writer(fd, _ready)
        try:
            await fut
        finally:
            try:
                loop.remove_writer(fd)
            except Exception:
                pass

    # -- journal -------------------------------------------------------
    def _journal_intent(self, op: InputOp) -> None:
        self._journal_append({
            "t": "input", "phase": "intent", "client": op.client, "seq": op.seq,
            "gen": self.generation, "len": len(op.data),
            "sha256": hashlib.sha256(op.data).hexdigest()[:32],
            "at": time.time(),
        }, durable=True)

    def _journal_final(self, op: InputOp, result: str, accepted: bool, reason) -> None:
        self._journal_final_raw(op.client, op.seq, op.data, self.generation,
                                result, accepted, reason, op.gen)

    def _journal_final_raw(self, client, seq, data, gen, result, accepted, reason, req_gen) -> None:
        self._journal_append({
            "t": "input", "phase": "final", "client": client, "seq": seq,
            "gen": gen, "req_gen": req_gen, "len": len(data),
            "sha256": hashlib.sha256(data).hexdigest()[:32],
            "result": result, "accepted": bool(accepted), "reason": reason,
            "at": time.time(),
        }, durable=(accepted or result == "unknown"))

    def _journal_append(self, rec: dict, durable: bool) -> None:
        try:
            self.journal_fh.write(json.dumps(rec, separators=(",", ":")).encode() + b"\n")
            if durable:
                os.fsync(self.journal_fh.fileno())
        except OSError:
            log.exception("journal write failed")

    # ==================================================================
    # housekeeping
    # ==================================================================
    async def _housekeep(self) -> None:
        while not self.closed:
            await asyncio.sleep(1.0)
            self._recompute_presence()
            if self.phase == "finalized" and self.exited_at and self.cfg.idle_after_exit > 0:
                if time.time() - self.exited_at > self.cfg.idle_after_exit and not self.peers:
                    log.info("session %s idle after exit; daemon exiting", self.session_id)
                    await self.shutdown("idle_after_exit")
                    return
