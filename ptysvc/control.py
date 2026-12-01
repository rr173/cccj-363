"""Control service: HTTP API + WebSocket gateway.

This process is disposable.  All session state (pty, exercise process, output
ring, input authority) lives in the standalone session daemon.  Restarting
this process, or running several of them on one host, changes nothing about
the running exercise: each one connects to the daemon over its unix socket.

WebSocket protocol (text frames are JSON, binary frames are output bytes)
------------------------------------------------------------------------
Client -> server, first message:
  {"type":"hello", "offset": <int|null>, "client_id": <str|null>}
    ``offset`` is the client's last confirmed byte offset; output resumes
    exactly there.  Reusing ``client_id`` is what makes input de-duplication
    survive reconnects.

Client -> server, afterwards:
  {"type":"ack",  "offset": <int>}          advance the confirmed position
  {"type":"input","seq":<int>, "gen":<int>, "data":<base64 bytes>}
  {"type":"grant","client_id":<str>, "gen":<int>}
  {"type":"claim"}  /  {"type":"release"}
  {"type":"resize","cols":<int>,"rows":<int>,"gen":<int>}
  {"type":"end","gen":<int>,"sig":"SIGTERM"}
  {"type":"resync","offset":<int>}
  {"type":"status"}  /  {"type":"input_state"}  /  {"type":"history"}

Server -> client:
  {"type":"welcome","offset":..., "start":..., "end":..., "status":{...}}
  binary frame: 8-byte big-endian absolute offset | raw pty bytes
  {"type":"gap","missing":[a,b],"available_from":b}
  {"type":"authority","owner":<client or null>,"generation":<int>}
  {"type":"input_result","seq":..,"result":"written|unknown|stale_owner|rejected",
                        "reason":..,"duplicate":bool}
  {"type":"final","offset":<final>,"exit":{...}}
"""

from __future__ import annotations

import asyncio
import json
import logging
import os
import secrets
import sqlite3
import struct
import time
from concurrent.futures import ThreadPoolExecutor
from contextlib import asynccontextmanager

from fastapi import Depends, FastAPI, HTTPException, WebSocket, WebSocketDisconnect
from fastapi.responses import JSONResponse
from fastapi.security import HTTPBasic, HTTPBasicCredentials

from . import catalog, journal, playback, page as page_mod, proto, replay_reader, reservation, supervisor
from . import config
from . import exam as exam_mod
from . import recorder as recorder_mod
from .config import Config, read_json
from .supervisor import BackendError
from .util import new_id

log = logging.getLogger("ptysvc.control")

OUT_FRAME = struct.Struct(">Q")


class ReplayPageError(Exception):
    """Carries an HTTP status out of the blocking page builder."""

    def __init__(self, status: int, code: str, message: str, extra: dict | None = None):
        super().__init__(message)
        self.status = status
        self.code = code
        self.message = message
        self.extra = extra or {}


def serve_replay_page(cfg: Config, db_path: str, token: str,
                      requested_in: int | None, max_bytes: int | None) -> dict:
    """Entirely synchronous page service: link lookup, validation and segment
    reads.  Run via ``asyncio.to_thread`` so no blocking call touches the event
    loop.  HTTP errors are raised as :class:`ReplayPageError`."""
    link = playback.get_link(db_path, token)
    if link is None:
        raise ReplayPageError(404, "not_found", "no such replay link")
    if link["state"] == playback.REVOKED:
        raise ReplayPageError(410, "link_revoked", "this replay link was revoked")
    # Validate the recording manifest exists and is well-formed before reading.
    replay_reader.load_manifest(cfg.recording_state_path(link["session_id"]))
    link_start, link_end = link["start"], link["end"]
    requested = link_start if requested_in is None else requested_in
    if not isinstance(requested, int) or requested < link_start or \
            requested > link_end:
        raise ReplayPageError(400, "bad_offset",
                              "offset must be inside the link range",
                              {"link_start": link_start, "link_end": link_end})
    page_cap = cfg.playback_page_max
    if max_bytes is not None:
        if not isinstance(max_bytes, int) or max_bytes <= 0:
            raise ReplayPageError(400, "bad_max_bytes",
                                  "max_bytes must be positive")
        page_cap = min(page_cap, max_bytes)
    redactions = playback.active_redaction_ranges(db_path, link["session_id"])
    return build_replay_page(cfg, link, requested, page_cap, redactions)


def build_replay_page(cfg: Config, link: dict, requested: int,
                      page_cap: int, redaction_ranges: list[tuple[int, int]]) -> dict:
    """Build one replay page.  Blocking: performs segment-file reads, so the
    async endpoint runs this in a worker thread to keep the event loop free."""
    link_start, link_end = link["start"], link["end"]
    token = link["token"]
    session_id = link["session_id"]
    reader = replay_reader.RecordingReader(cfg, session_id)
    manifest = reader.manifest
    final_offset = int(manifest["final_offset"])
    window_end = min(link_end, requested + page_cap)
    # Classify against the exact durable chunks: a coarse segment window may
    # contain a bounded-queue hole that must render as a gap, not data.
    gap_reasons = {(int(g["a"]), int(g["b"])): str(g.get("why", "not_recorded"))
                   for g in reader.gaps}
    spans = page_mod.classify_window(
        requested, window_end, reader.chunk_ranges(),
        [(int(g["a"]), int(g["b"])) for g in reader.gaps],
        redaction_ranges, gap_reasons=gap_reasons)
    page_spans, next_offset = page_mod.cap_spans(spans, page_cap,
                                                  at_offset=requested)

    segments_out = []
    data_bytes = 0
    for span in page_spans:
        if span["type"] == "data":
            raw, abs_off = reader.read(span["start"], span["end"] - span["start"])
            if abs_off != span["start"] or len(raw) != span["end"] - span["start"]:
                # Manifest claimed saved bytes the segment files no longer hold:
                # surface honestly as a gap rather than fabricating data.
                segments_out.append({"type": "gap", "start": span["start"],
                                     "end": span["end"],
                                     "reason": "saved_bytes_unreadable"})
                continue
            segments_out.append({"type": "data", "start": span["start"],
                                 "end": span["end"], "data": proto.b64e(raw)})
            data_bytes += len(raw)
        elif span["type"] == "redaction":
            segments_out.append({"type": "redaction", "start": span["start"],
                                 "end": span["end"], "reason": "redacted"})
        else:
            segments_out.append({"type": "gap", "start": span["start"],
                                 "end": span["end"],
                                 "reason": span.get("reason") or "not_recorded"})

    return {
        "token": token,
        "session_id": session_id,
        "link_range": [link_start, link_end],
        "final_offset": final_offset,
        "offset": requested,
        "page_start": requested,
        "page_end": page_spans[-1]["end"] if page_spans else requested,
        "next_offset": next_offset,
        "done": next_offset >= link_end,
        "page_max": page_cap,
        "data_bytes": data_bytes,
        "segments": segments_out,
    }


# ---------------------------------------------------------------------------
# Backend (async link to one daemon)
# ---------------------------------------------------------------------------
class Backend:
    def __init__(self, cfg: Config, session_id: str, secret: str, token: str):
        self.cfg = cfg
        self.session_id = session_id
        self.secret = secret
        self.token = token
        self.conn = f"ctl-{os.getpid()}-{new_id()[:12]}"
        self.reader: asyncio.StreamReader | None = None
        self.writer: asyncio.StreamWriter | None = None
        self.pending: dict[int, asyncio.Future] = {}
        self.next_rid = 1
        self.write_lock = asyncio.Lock()
        self.events: asyncio.Queue = asyncio.Queue(maxsize=4096)
        self.hello: dict | None = None
        self.closed = False
        self.task: asyncio.Task | None = None
        self.status: dict = {}

    async def connect(self, timeout: float = 10.0) -> dict:
        path = self.cfg.socket_path(self.session_id)
        self.reader, self.writer = await asyncio.wait_for(
            asyncio.open_unix_connection(path), timeout)
        # The handshake is read inline: the pump that resolves request futures
        # must not be required before the very first reply.
        self.writer.write(proto.encode({
            "t": "hello",
            "session": self.session_id,
            "secret": self.secret,
            "token": self.token,
            "conn": self.conn,
        }))
        await self.writer.drain()
        hello = await asyncio.wait_for(proto.arecv(self.reader), timeout)
        if hello.get("t") != "hello":
            raise BackendError(f"daemon refused: {hello}")
        self.hello = hello
        self.status = hello.get("status") or {}
        self.task = asyncio.create_task(self._pump(), name=f"backend-pump-{self.conn}")
        return hello

    async def request(self, msg: dict, timeout: float = 15.0) -> dict:
        if self.closed or self.writer is None:
            raise ConnectionError("backend closed")
        fut = self.submit(msg)
        try:
            return await asyncio.wait_for(fut, timeout)
        finally:
            self.pending.pop(fut.rid, None)

    def submit(self, msg: dict) -> asyncio.Future:
        """Write *now* (in caller order) and return a future for the reply.

        Writing synchronously in the order frames arrive is what preserves
        browser order at the daemon (e.g. input before a handoff); awaiting
        the reply separately means a slow input write cannot delay a later
        grant on the same websocket.
        """
        if self.closed or self.writer is None:
            raise ConnectionError("backend closed")
        rid = self.next_rid
        self.next_rid += 1
        msg = dict(msg)
        msg["rid"] = rid
        fut = asyncio.get_running_loop().create_future()
        fut.rid = rid
        self.pending[rid] = fut
        self.writer.write(proto.encode(msg))
        return fut

    async def notify(self, msg: dict) -> None:
        if self.closed or self.writer is None:
            return
        async with self.write_lock:
            self.writer.write(proto.encode(msg))
            await self.writer.drain()

    async def _pump(self) -> None:
        try:
            while True:
                msg = await proto.arecv(self.reader)
                rid = msg.get("rid")
                if rid is not None and rid in self.pending:
                    fut = self.pending[rid]
                    if not fut.done():
                        fut.set_result(msg)
                    continue
                if msg.get("ev"):
                    self._apply_event(msg)
                    try:
                        self.events.put_nowait(msg)
                    except asyncio.QueueFull:
                        log.warning("event queue full for %s", self.session_id)
        except (EOFError, asyncio.IncompleteReadError, ConnectionError, OSError):
            pass
        except asyncio.CancelledError:
            raise
        except Exception:
            log.exception("backend pump failed")
        finally:
            self.closed = True
            for fut in self.pending.values():
                if not fut.done():
                    fut.set_exception(ConnectionError("backend closed"))
            self.pending.clear()

    def _apply_event(self, ev: dict) -> None:
        kind = ev.get("ev")
        if kind == "authority":
            self.status["owner"] = ev.get("owner")
            self.status["generation"] = ev.get("generation")
        elif kind == "output":
            self.status["end"] = ev.get("end")
        elif kind == "exited":
            self.status["state"] = "exited"
            self.status["exit"] = ev.get("exit")
        elif kind == "final":
            self.status.update({"state": "exited", "phase": "finalized",
                                "final_offset": ev.get("final_offset"),
                                "exit": ev.get("exit")})
        elif kind == "resized":
            self.status["cols"] = ev.get("cols")
            self.status["rows"] = ev.get("rows")

    async def close(self) -> None:
        self.closed = True
        if self.task is not None:
            self.task.cancel()
        if self.writer is not None:
            try:
                self.writer.close()
            except Exception:
                pass


# ---------------------------------------------------------------------------
# Practice-seat reservation manager
# ---------------------------------------------------------------------------
class SeatManager:
    """Drives the reservation state machine from inside a control process.

    Every control process runs one of these.  The durable decisions (who
    holds a seat, which ticket expired, queue order) are made by
    :mod:`ptysvc.reservation` inside serialised SQLite transactions; this
    class only performs the process-level work those decisions require:

    * periodic sweeps, so seats keep moving even when nobody is polling,
    * recovery of ``starting`` tickets whose owning control process died
      between the claim and exercise readiness,
    * releasing seats when an exercise demonstrably ended.
    """

    def __init__(self, cfg: Config, hub: "Hub"):
        self.cfg = cfg
        self.hub = hub
        self.task: asyncio.Task | None = None
        self.stopping = asyncio.Event()
        # Tickets currently being reconciled in this process, so the sweep
        # and an HTTP claim thread never start the same session twice.
        self.in_recovery: set[str] = set()
        # Running tickets currently being re-verified; idempotent but bounded.
        self.in_check: set[str] = set()

    def start(self) -> None:
        self.stopping.clear()
        self.task = asyncio.create_task(self._loop(), name="seat-sweep")

    async def stop(self) -> None:
        self.stopping.set()
        if self.task is not None:
            self.task.cancel()
            try:
                await self.task
            except (asyncio.CancelledError, Exception):
                pass

    async def _loop(self) -> None:
        # An immediate sweep on boot reconciles tickets left ``starting`` by a
        # control process that was SIGKILLed.
        while not self.stopping.is_set():
            try:
                await self._tick()
            except Exception:
                log.exception("seat sweep failed")
            try:
                await asyncio.wait_for(self.stopping.wait(), self.cfg.seat_sweep_interval)
            except asyncio.TimeoutError:
                continue
            except asyncio.CancelledError:
                return

    async def _tick(self) -> None:
        recoveries, checks = await asyncio.to_thread(reservation.sweep,
                                                     self.cfg.db_path)
        for rec in recoveries:
            if rec.ticket["ticket_id"] in self.in_recovery:
                continue
            self.in_recovery.add(rec.ticket["ticket_id"])
            asyncio.create_task(
                self._recover(rec),
                name=f"seat-recover-{rec.ticket['ticket_id'][:8]}")
        for chk in checks:
            tid = chk.ticket["ticket_id"]
            if tid in self.in_check or tid in self.in_recovery:
                continue
            self.in_check.add(tid)
            task = asyncio.create_task(
                self._check_running(chk),
                name=f"seat-check-{tid[:8]}")
            task.add_done_callback(lambda _t, t=tid: self.in_check.discard(t))

    async def _recover(self, rec: reservation.Recovery) -> None:
        ticket = rec.ticket
        tid = ticket["ticket_id"]
        try:
            outcome = await self._reconcile_starting(ticket)
            if outcome == "running":
                reservation.mark_running(self.cfg.db_path, tid)
                log.info("recovered starting ticket %s on session %s",
                         tid, ticket.get("session_id"))
            else:
                reason = outcome if isinstance(outcome, str) else "start failed"
                reservation.mark_failed(self.cfg.db_path, tid, reason)
                log.warning("ticket %s failed recovery: %s", tid, reason)
        except Exception:
            log.exception("recovery attempt failed for ticket %s; will retry", tid)
            # Push the recovery deadline forward so the next sweep retries
            # instead of hot-looping on a persistently failing spawn.
            self._postpone_recovery(tid)
        finally:
            self.in_recovery.discard(tid)

    def _postpone_recovery(self, ticket_id: str) -> None:
        conn = catalog.connect(self.cfg.db_path)
        try:
            conn.execute("BEGIN IMMEDIATE")
            conn.execute(
                "UPDATE tickets SET recover_after=? WHERE ticket_id=? AND state=?",
                (time.time() + self.cfg.seat_retry_interval, ticket_id,
                 reservation.STARTING),
            )
            conn.commit()
        except sqlite3.Error:
            pass
        finally:
            conn.close()

    async def _check_running(self, chk: reservation.RunningCheck) -> None:
        """Release a running ticket's seat only on a durable end signal.

        A transiently unreachable daemon, an in-flight 'end' request or a
        lost HTTP response never release the seat: only state.json showing
        the finalized/exited session (tail already drained by the daemon)
        does.  When the daemon is merely unreachable we let
        ``connect_backend`` restart it in resume mode and re-check.
        """
        sid = chk.session_id
        ticket_id = chk.ticket["ticket_id"]
        state = self.hub.state(sid)
        if state and (state.get("phase") == "finalized"
                      or state.get("state") == "exited"):
            await self.on_session_final(sid)
            return
        row = self.hub.row(sid)
        if row is None:
            # Catalogue row gone (e.g. DELETE already processed the release);
            # nothing live can remain, finish the ticket so the seat frees.
            await self.on_session_final(sid)
            return
        # Best effort: connect (restarting a dead daemon without re-spawning
        # the exercise if needed).  Failure here means "try again later", it
        # must never release the seat.
        try:
            be = await self.hub.connect_backend(sid)
            if be is not None and be.status.get("state") == "exited":
                await self.on_session_final(sid)
        except Exception:
            log.debug("running ticket %s check deferred", ticket_id)

    async def _reconcile_starting(self, ticket: dict) -> str:
        """Decide the fate of a ``starting`` ticket after a crash/restart.

        Returns ``"running"`` when the exercise is (or can be made) live,
        otherwise a failure reason string.  Never spawns a second exercise:
        if a daemon/session already exists we reconnect to it, and a missing
        state file means the first spawn never happened at all.
        """
        sid = ticket.get("session_id")
        if sid is None:
            # The previous process died before attaching a session: nothing
            # could have been started yet, so *this* process owns the start.
            return await self._start_fresh(ticket)
        row = self.hub.row(sid)
        state = self.hub.state(sid)
        if row is None or not state:
            # Catalogue/state vanished (manual cleanup): no live session can
            # exist any more, and no new one may be invented.
            return "session records removed before readiness"
        phase = state.get("phase")
        if phase == "finalized" or state.get("state") == "exited":
            return f"exercise exited before readiness: {state.get('exit')}"
        # The daemon should be live (or restartable without re-spawning the
        # exercise).  A successful backend connection proves readiness.
        be = await self.hub.connect_backend(sid)
        if be is None:
            raise ConnectionError("session daemon unreachable; retry later")
        return "running"

    async def _start_fresh(self, ticket: dict) -> str:
        """Complete a start whose session was never attached."""
        info = await self.hub.create_session_for_ticket(ticket)
        if isinstance(info, dict):
            return "running"
        return str(info)

    async def on_session_final(self, session_id: str) -> None:
        """Called when an exercise demonstrably ended (tail drained)."""
        try:
            await asyncio.to_thread(reservation.mark_finished,
                                   self.cfg.db_path, session_id)
        except Exception:
            log.exception("could not release seat for session %s", session_id)


# ---------------------------------------------------------------------------
# WebSocket client
# ---------------------------------------------------------------------------
class WsClient:
    def __init__(self, client_id: str, ws: WebSocket):
        self.client_id = client_id
        self.ws = ws
        self.cursor = 0
        self.acked = 0
        self.closed = False
        self.sender: asyncio.Task | None = None
        self.sent_final_at: float | None = None


class Hub:
    def __init__(self, cfg: Config):
        self.cfg = cfg
        self.backends: dict[str, Backend] = {}
        self.lock = asyncio.Lock()
        self.clients: dict[str, dict[str, WsClient]] = {}
        self.event_tasks: dict[str, asyncio.Task] = {}
        self.presence_task: asyncio.Task | None = None
        self.stopping = asyncio.Event()
        # Serialises the process-level part of session creation so two claims
        # (or a claim plus crash recovery) cannot spawn the same ticket twice.
        self.start_locks: dict[str, asyncio.Lock] = {}
        self.seats = SeatManager(cfg, self) if cfg.seat_mode else None
        # Background loops that keep exam state complete without anyone
        # polling: deadline collection and executor-role heartbeats.
        self.exam_task: asyncio.Task | None = None
        self.heartbeat_task: asyncio.Task | None = None

    # -- catalogue -----------------------------------------------------
    def row(self, session_id: str) -> dict | None:
        return catalog.get_session(self.cfg.db_path, session_id)

    def state(self, session_id: str) -> dict:
        return read_json(self.cfg.state_path(session_id)) or {}

    # -- backends ------------------------------------------------------
    async def connect_backend(self, session_id: str) -> Backend | None:
        row = self.row(session_id)
        if row is None:
            return None
        async with self.lock:
            be = self.backends.get(session_id)
            if be is not None and not be.closed:
                return be
            if be is not None:
                self.backends.pop(session_id, None)
            be = Backend(self.cfg, session_id, row["session_secret"], row["token"])
            try:
                await be.connect()
            except (OSError, ConnectionError, asyncio.TimeoutError, BackendError):
                state = self.state(session_id)
                if not state.get("daemon_pid"):
                    return None
                # The daemon vanished (killed, host reboot, control restart on
                # a stale socket).  Recreate it *without* spawning a second
                # exercise process: it restores the recorded final offset and
                # exit status, and input de-duplication from the journal.
                log.warning("session %s daemon unavailable; restarting without spawn",
                            session_id)
                try:
                    supervisor.spawn(self.cfg, session_id, row["session_secret"],
                                     row["token"], start_new=False)
                except Exception:
                    log.exception("daemon restart failed")
                    return None
                be = Backend(self.cfg, session_id, row["session_secret"], row["token"])
                try:
                    await be.connect()
                except Exception:
                    return None
            self.backends[session_id] = be
            self._start_event_pump(session_id, be)
        return be

    def _start_event_pump(self, session_id: str, be: Backend) -> None:
        old = self.event_tasks.get(session_id)
        if old is not None and not old.done():
            old.cancel()
        self.event_tasks[session_id] = asyncio.create_task(
            self._pump_events(session_id, be), name=f"events-{session_id}")

    async def _pump_events(self, session_id: str, be: Backend) -> None:
        while not self.stopping.is_set() and not be.closed:
            try:
                ev = await asyncio.wait_for(be.events.get(), 1.0)
            except asyncio.TimeoutError:
                continue
            except asyncio.CancelledError:
                return
            kind = ev.get("ev")
            clients = list(self.clients.get(session_id, {}).values())
            if kind == "authority":
                for c in clients:
                    await _ws_send_json(c, {
                        "type": "authority",
                        "owner": ev.get("owner"),
                        "generation": ev.get("generation"),
                        "previous": ev.get("prev"),
                        "reason": ev.get("reason"),
                    })
            elif kind == "exited":
                for c in clients:
                    await _ws_send_json(c, {"type": "exited", "exit": ev.get("exit")})
            elif kind == "final":
                for c in clients:
                    await _ws_send_json(c, {"type": "final",
                                            "offset": ev.get("final_offset"),
                                            "exit": ev.get("exit")})
                # The exercise ended and the PTY tail was drained: this is the
                # durable, unambiguous signal that the seat may be released.
                # A mere 'end' request or a dropped HTTP response never is.
                if self.cfg.seat_mode:
                    asyncio.create_task(self.seats.on_session_final(session_id))
            elif kind == "input_result":
                # Every input frame gets exactly one authoritative reply: the
                # synchronous answer to the request.  The daemon also emits an
                # event for observability, but re-sending it to the browser
                # would duplicate results (and could race ahead of the reply).
                pass
            elif kind == "resized":
                for c in clients:
                    await _ws_send_json(c, {"type": "resized",
                                            "cols": ev.get("cols"),
                                            "rows": ev.get("rows"),
                                            "serial": ev.get("serial")})
            elif kind == "output":
                pass  # readers poll their own offsets

    def clients_of(self, session_id: str) -> set[str]:
        return set(self.clients.get(session_id, {}).keys())

    async def presence_loop(self) -> None:
        while not self.stopping.is_set():
            await asyncio.sleep(0.4)
            for session_id, be in list(self.backends.items()):
                if be.closed:
                    continue
                try:
                    await be.notify({"t": "presence",
                                     "clients": sorted(self.clients_of(session_id))})
                except Exception:
                    pass

    # -- exams ---------------------------------------------------------
    async def exam_loop(self) -> None:
        """Collect every exam whose deadline has passed.

        Every online control process runs this, so an expiring exam is frozen
        even when no student, instructor or WebSocket client is around.  The
        durable transaction (``exam_mod.finalize_due``) makes concurrent sweeps
        harmless, so every control process may run it without coordination.
        """
        while not self.stopping.is_set():
            try:
                await asyncio.to_thread(exam_mod.finalize_due, self.cfg.db_path)
            except Exception:
                log.exception("exam deadline sweep failed")
            try:
                await asyncio.wait_for(self.stopping.wait(),
                                       self.cfg.exam_sweep_interval)
            except asyncio.TimeoutError:
                continue
            except asyncio.CancelledError:
                return

    async def shutdown(self) -> None:
        self.stopping.set()
        if self.exam_task is not None:
            self.exam_task.cancel()
        if self.heartbeat_task is not None:
            self.heartbeat_task.cancel()
        if self.seats is not None:
            await self.seats.stop()
        if self.presence_task is not None:
            self.presence_task.cancel()
        for task in self.event_tasks.values():
            task.cancel()
        for be in list(self.backends.values()):
            await be.close()
        self.backends.clear()

    # -- reservations --------------------------------------------------
    def start_lock(self, ticket_id: str) -> asyncio.Lock:
        lock = self.start_locks.get(ticket_id)
        if lock is None:
            lock = asyncio.Lock()
            self.start_locks[ticket_id] = lock
        return lock

    async def create_session_for_ticket(self, ticket: dict) -> dict | str:
        """Start (or re-attach to) the one exercise session of a ticket.

        Returns the create-session response dict on success, or a failure
        reason string.  The reservation row is moved to ``running`` only after
        the daemon answers, so a process killed at any instant leaves a
        recoverable ``starting`` ticket rather than a leaked double start.
        """
        ticket_id = ticket["ticket_id"]
        async with self.start_lock(ticket_id):
            # Re-read under the lock: another task (recovery / resend) may
            # already have done the work.
            fresh = reservation.get_by_id(self.cfg.db_path, ticket_id)
            if fresh is None:
                return "ticket vanished"
            if fresh["state"] == reservation.RUNNING and fresh["session_id"]:
                return await self._session_payload(fresh["session_id"])
            if fresh["state"] == reservation.FAILED:
                return fresh.get("failure") or "start previously failed"
            if fresh["state"] != reservation.STARTING:
                return f"ticket no longer starting (state={fresh['state']})"
            if fresh["session_id"]:
                # Session already attached by a process that died before
                # readiness: reconnect, never spawn a second exercise.
                be = await self.connect_backend(fresh["session_id"])
                if be is None:
                    raise ConnectionError("session daemon unreachable; retry later")
                reservation.mark_running(self.cfg.db_path, ticket_id)
                return await self._session_payload(fresh["session_id"])
            try:
                payload = await self._spawn_new_session()
            except Exception as exc:  # definitive spawn failure
                log.exception("ticket %s session spawn failed", ticket_id)
                reservation.mark_failed(self.cfg.db_path, ticket_id, str(exc))
                return str(exc)
            reservation.attach_session(self.cfg.db_path, ticket_id,
                                       payload["session_id"])
            reservation.mark_running(self.cfg.db_path, ticket_id)
            return payload

    async def _spawn_new_session(self) -> dict:
        """The existing direct-create path, factored out for reuse."""
        session_id = new_id()
        secret = new_id()[:16]
        token = new_id()
        catalog.add_session(self.cfg.db_path, session_id, token,
                            self.cfg.socket_path(session_id), secret)
        try:
            pid = supervisor.spawn(self.cfg, session_id, secret, token,
                                   start_new=True)
        except Exception:
            catalog.remove_session(self.cfg.db_path, session_id)
            raise
        be = await self.connect_backend(session_id)
        status = be.status if be is not None else self.state(session_id)
        return {
            "session_id": session_id,
            "ws_url": f"/ws/{session_id}",
            "daemon_pid": pid,
            "status": status,
        }

    async def _session_payload(self, session_id: str) -> dict:
        be = await self.connect_backend(session_id)
        status = be.status if be is not None else self.state(session_id)
        return {"session_id": session_id, "ws_url": f"/ws/{session_id}",
                "daemon_pid": (status or {}).get("daemon_pid"), "status": status}


async def _ws_send_json(client: WsClient, msg: dict) -> None:
    if client.closed:
        return
    try:
        await client.ws.send_text(json.dumps(msg, separators=(",", ":")))
    except Exception:
        client.closed = True


# ---------------------------------------------------------------------------
# WebSocket session handling
# ---------------------------------------------------------------------------
async def _serve_ws(ws: WebSocket, session_id: str) -> None:
    hub: Hub = ws.app.state.hub
    await ws.accept()
    try:
        first = json.loads(await asyncio.wait_for(ws.receive_text(), 10.0))
    except Exception:
        await ws.close(code=4000, reason="hello required")
        return
    if first.get("type") != "hello":
        await ws.send_text(json.dumps({"type": "error", "error": "hello_required"}))
        await ws.close(code=4000)
        return

    row = hub.row(session_id)
    if row is None:
        await ws.send_text(json.dumps({"type": "error", "error": "no_such_session"}))
        await ws.close(code=4004)
        return
    be = await hub.connect_backend(session_id)
    if be is None:
        await ws.send_text(json.dumps({"type": "error", "error": "session_unavailable"}))
        await ws.close(code=4005)
        return

    client_id = first.get("client_id") or new_id()
    client = WsClient(client_id, ws)
    hub.clients.setdefault(session_id, {})[client_id] = client
    status = await _live_status(hub, be)
    requested = first.get("offset")
    start, end = int(status.get("start") or 0), int(status.get("end") or 0)
    try:
        requested = int(requested)
    except (TypeError, ValueError):
        # A spectator without a resume offset watches from the oldest byte
        # still retained; a reconnecting client always supplies its offset.
        requested = start
    client.cursor = max(start, min(requested, end))
    client.acked = client.cursor

    await _ws_send_json(client, {
        "type": "welcome",
        "client_id": client_id,
        "offset": client.cursor,
        "start": start,
        "end": end,
        "status": status,
        "chunk": hub.cfg.out_batch_bytes,
    })
    if status.get("state") == "running" and first.get("resume"):
        pass  # active sessions push authority via events

    client.sender = asyncio.create_task(_sender_loop(hub, client, session_id),
                                        name=f"sender-{session_id}-{client_id[:6]}")
    pending: set[asyncio.Task] = set()
    try:
        while True:
            raw = await ws.receive_text()
            try:
                msg = json.loads(raw)
            except ValueError:
                await _ws_send_json(client, {"type": "error", "error": "bad_json"})
                continue
            task = asyncio.create_task(_handle_ws_message(hub, client, session_id, msg))
            pending.add(task)
            task.add_done_callback(pending.discard)
    except WebSocketDisconnect:
        pass
    except Exception:
        log.exception("websocket failed")
    finally:
        client.closed = True
        hub.clients.get(session_id, {}).pop(client_id, None)
        if client.sender is not None:
            client.sender.cancel()
        for task in pending:
            task.cancel()
        try:
            await ws.close()
        except Exception:
            pass


async def _live_status(hub: Hub, be: Backend) -> dict:
    try:
        reply = await be.request({"t": "status"}, timeout=5.0)
        be.status = reply.get("status") or be.status
    except Exception:
        pass
    return dict(be.status)


async def _handle_ws_message(hub: Hub, client: WsClient, session_id: str, msg: dict) -> None:
    t = msg.get("type")
    if t == "ack":
        try:
            client.acked = max(client.acked, int(msg.get("offset")))
        except (TypeError, ValueError):
            pass
        return
    be = hub.backends.get(session_id)
    if be is None or be.closed:
        be = await hub.connect_backend(session_id)
        if be is None:
            await _ws_send_json(client, {"type": "error", "error": "session_unavailable"})
            return
    if t == "resync":
        status = await _live_status(hub, be)
        try:
            off = int(msg.get("offset", client.acked))
        except (TypeError, ValueError):
            off = int(status.get("end") or 0)
        client.acked = client.cursor = max(int(status.get("start") or 0),
                                           min(off, int(status.get("end") or 0)))
        await _ws_send_json(client, {"type": "welcome", "client_id": client.client_id,
                                     "offset": client.cursor, "status": status,
                                     "start": status.get("start"),
                                     "end": status.get("end"),
                                     "chunk": hub.cfg.out_batch_bytes})
        return
    if t == "status":
        status = await _live_status(hub, be)
        await _ws_send_json(client, {"type": "status", "status": status})
        return
    if t == "input_state":
        try:
            reply = await be.request({"t": "input_state", "client": client.client_id}, timeout=5.0)
        except Exception:
            reply = {}
        await _ws_send_json(client, {"type": "input_state",
                                     "client": client.client_id,
                                     "state": reply.get("state"),
                                     "status": reply.get("status")})
        return
    if t == "history":
        try:
            reply = await be.request({"t": "history_lines",
                                      "kind": msg.get("kind"),
                                      "limit": int(msg.get("limit") or 50)}, timeout=5.0)
        except Exception:
            reply = {"lines": []}
        await _ws_send_json(client, {"type": "history", "lines": reply.get("lines", [])})
        return
    if t == "clients":
        try:
            reply = await be.request({"t": "clients"}, timeout=5.0)
        except Exception:
            reply = {}
        await _ws_send_json(client, {"type": "clients", "clients": reply.get("clients", [])})
        return
    if t in ("input", "grant", "claim", "release", "resize", "end"):
        payload = dict(msg)
        payload["t"] = t
        payload.pop("type", None)
        # The daemon identifies the *acting* client by ``client``; a grant
        # additionally names the new holder as ``target``.
        payload["client"] = client.client_id
        if t == "grant":
            payload["target"] = msg.get("client_id") or msg.get("target")
        try:
            # The frame is written to the daemon here, synchronously, in the
            # order this client sent it.  Waiting for the answer happens in
            # the handler task, so a slow write never blocks a later grant.
            fut = be.submit(payload)
        except (ConnectionError, OSError):
            await _ws_send_json(client, {"type": "error", "error": "session_unavailable"})
            return
        try:
            reply = await asyncio.wait_for(fut, timeout=30.0)
        except asyncio.TimeoutError:
            await _ws_send_json(client, {"type": "error", "error": "timeout"})
            return
        except (ConnectionError, OSError):
            await _ws_send_json(client, {"type": "error", "error": "session_unavailable"})
            return
        if t == "input":
            await _ws_send_json(client, {
                "type": "input_result",
                "seq": msg.get("seq"),
                "result": reply.get("result"),
                "reason": reply.get("reason"),
                "duplicate": bool(reply.get("duplicate")),
                "generation": reply.get("generation"),
            })
        elif t in ("grant", "claim", "release"):
            await _ws_send_json(client, {
                "type": f"{t}_result",
                "ok": reply.get("ok"),
                "reason": reply.get("reason"),
                "owner": reply.get("owner"),
                "generation": reply.get("generation"),
            })
        elif t == "resize":
            await _ws_send_json(client, {
                "type": "resize_result",
                "result": reply.get("result"),
                "reason": reply.get("reason"),
                "cols": reply.get("cols"),
                "rows": reply.get("rows"),
                "serial": reply.get("serial"),
                "generation": reply.get("generation"),
            })
        elif t == "end":
            await _ws_send_json(client, {
                "type": "end_result",
                "result": reply.get("result"),
                "reason": reply.get("reason"),
                "generation": reply.get("generation"),
            })
        return
    await _ws_send_json(client, {"type": "error", "error": f"unknown_type:{t}"})


async def _sender_loop(hub: Hub, client: WsClient, session_id: str) -> None:
    """Pull output at this client's own cursor and push it as binary frames.

    Each client has its own loop, so a slow websocket only stalls itself.  The
    bytes come from the daemon's ring by absolute offset; when the client has
    fallen behind further than the ring retains, the daemon reports a missing
    range and we forward it, then continue from the oldest available byte.
    """
    try:
        while not client.closed:
            be = hub.backends.get(session_id)
            if be is None or be.closed:
                be = await hub.connect_backend(session_id)
                if be is None:
                    await asyncio.sleep(0.2)
                    continue
            try:
                reply = await be.request({"t": "read", "offset": client.cursor,
                                          "max": hub.cfg.out_batch_bytes, "wait": 1.0},
                                         timeout=8.0)
            except asyncio.TimeoutError:
                continue
            except (ConnectionError, OSError):
                await asyncio.sleep(0.1)
                continue
            missing = reply.get("missing")
            data = proto.b64d(reply.get("data") or "")
            absolute = reply.get("offset")
            if missing:
                client.cursor = int(absolute)
                await _ws_send_json(client, {
                    "type": "gap",
                    "missing": missing,
                    "available_from": absolute,
                    "end": reply.get("end"),
                })
            if data:
                assert isinstance(absolute, int)
                client.cursor = absolute + len(data)
                await client.ws.send_bytes(OUT_FRAME.pack(absolute) + data)
                continue
            if reply.get("final"):
                if client.sent_final_at is None:
                    client.sent_final_at = time.time()
                    await _ws_send_json(client, {
                        "type": "final",
                        "offset": reply.get("final_offset"),
                        "exit": reply.get("exit"),
                    })
                else:
                    await asyncio.sleep(0.5)
                continue
            if client.cursor > int(reply.get("end") or 0):
                # Never happens with a monotone reader; resync defensively.
                client.cursor = int(reply.get("end") or 0)
    except asyncio.CancelledError:
        raise
    except Exception:
        log.exception("sender loop failed")
        client.closed = True


# ---------------------------------------------------------------------------
# Application
# ---------------------------------------------------------------------------
def create_app(cfg: Config | None = None) -> FastAPI:
    cfg = cfg or Config()
    cfg.ensure_dirs()
    catalog.init(cfg.db_path)
    exam_mod.init(cfg.db_path)
    if cfg.playback_enabled:
        playback.init(cfg.db_path)
        if not cfg.instructor_password:
            raise RuntimeError(
                "playback_enabled requires instructor_password "
                "(PTYSVC_INSTRUCTOR_PASSWORD / config key)")
    seat_cfg = None
    if cfg.seat_mode:
        seat_cfg = reservation.init(
            cfg.db_path,
            reservation.SeatConfig(cfg.seat_mode, cfg.seat_count,
                                   cfg.seat_claim_timeout),
        )
    hub = Hub(cfg)
    # Dedicated pool for blocking playback reads (SQLite + segment files) so a
    # gap-heavy, many-page replay cannot starve the shared default executor
    # that the rest of the control service relies on.
    playback_executor = ThreadPoolExecutor(
        max_workers=8, thread_name_prefix="replay-io")

    @asynccontextmanager
    async def lifespan(app: FastAPI):
        hub.stopping.clear()
        hub.presence_task = asyncio.create_task(hub.presence_loop(), name="presence")
        hub.exam_task = asyncio.create_task(hub.exam_loop(), name="exam-sweep")
        if hub.seats is not None:
            hub.seats.start()
        yield
        await hub.shutdown()
        playback_executor.shutdown(wait=False, cancel_futures=True)

    app = FastAPI(title="ptysvc", lifespan=lifespan)
    app.state.cfg = cfg
    app.state.hub = hub

    def backend_for(session_id: str) -> Backend | None:
        return hub.backends.get(session_id)

    @app.get("/healthz")
    async def healthz():
        out = {"ok": True, "pid": os.getpid(), "home": cfg.home,
               "sessions_open": len(hub.backends), "seat_mode": cfg.seat_mode,
               "playback_enabled": cfg.playback_enabled}
        if cfg.seat_mode:
            try:
                out["seats"] = reservation.occupancy(cfg.db_path)
            except Exception:
                pass
        return out

    # ==================================================================
    # Timed terminal exams (instructor HTTP surface; expected answers never
    # appear in any response reachable without the deployment credential)
    # ==================================================================
    instructor_scheme = HTTPBasic(auto_error=False)

    def _exam_error(exc: exam_mod.ExamError) -> HTTPException:
        return HTTPException(exc.status, detail={"error": exc.code,
                                                 "message": exc.message})

    def require_instructor_exam(credentials: HTTPBasicCredentials | None = Depends(
            instructor_scheme)) -> str:
        """Instructor credential check for the exam surface.

        The deployment credential is required.  If the exam surface is not
        configured (no password) it is closed entirely, so a default install
        never exposes expected answers or collection to an anonymous caller.
        The student-facing terminal channel is unaffected: it is exercised by
        the preloaded program, not by HTTP.
        """
        import hmac

        if not cfg.instructor_password:
            raise HTTPException(
                403, detail={"error": "exam_not_configured",
                             "message": "the exam surface requires a deployment "
                                        "instructor password"})
        ok = (
            credentials is not None
            and hmac.compare_digest(credentials.username, cfg.instructor_user)
            and hmac.compare_digest(credentials.password or "",
                                    cfg.instructor_password or "")
        )
        if not ok:
            raise HTTPException(
                401,
                headers={"WWW-Authenticate": 'Basic realm="ptysvc-exam"'},
                detail={"error": "unauthorized",
                        "message": "instructor credentials required"})
        return credentials.username

    async def _exam_status(session_id: str) -> dict:
        view = await asyncio.to_thread(exam_mod.get_by_session,
                                       cfg.db_path, session_id)
        if view is None:
            raise HTTPException(404, detail={"error": "exam_not_found",
                                             "message": "this session has no exam"})
        return view

    @app.post("/sessions/{session_id}/exam")
    async def start_exam(session_id: str, body: dict | None = None,
                         user: str = Depends(require_instructor_exam)):
        """Open the one exam round of a running practice session.

        A resend with the same ``request_no`` returns the original exam; the
        same request with different items/deadline, or a second round on the
        same session, is refused with 409.
        """
        body = body or {}
        if hub.row(session_id) is None:
            raise HTTPException(404, detail={"error": "not_found",
                                             "message": "no such session"})
        state = hub.state(session_id)
        be = await hub.connect_backend(session_id)
        live = await _live_status(hub, be) if be is not None else state
        if (live or {}).get("state") != "running":
            raise HTTPException(409, detail={"error": "session_not_running",
                                             "message": "the exam can only be "
                                                        "started on a running "
                                                        "practice session"})
        try:
            view, created = await asyncio.to_thread(
                exam_mod.start_exam, cfg.db_path, session_id,
                body.get("request_no"), body.get("items"),
                body.get("deadline"), user)
        except exam_mod.ExamError as exc:
            raise _exam_error(exc)
        return JSONResponse(view, status_code=201 if created else 200)

    @app.get("/sessions/{session_id}/exam")
    async def exam_status(session_id: str,
                          _user: str = Depends(require_instructor_exam)):
        if hub.row(session_id) is None:
            raise HTTPException(404, detail={"error": "not_found",
                                             "message": "no such session"})
        return await _exam_status(session_id)

    @app.post("/sessions/{session_id}/exam/collect")
    async def collect_exam(session_id: str,
                           user: str = Depends(require_instructor_exam)):
        """Collect early (active only before the deadline); idempotent resend."""
        if hub.row(session_id) is None:
            raise HTTPException(404, detail={"error": "not_found",
                                             "message": "no such session"})
        view = await _exam_status(session_id)
        try:
            result = await asyncio.to_thread(exam_mod.collect, cfg.db_path,
                                             view["exam_id"], user)
        except exam_mod.ExamError as exc:
            raise _exam_error(exc)
        return result

    @app.get("/sessions/{session_id}/exam/result")
    async def exam_result(session_id: str,
                          _user: str = Depends(require_instructor_exam)):
        """Final result: collection reason, adopted submission, per-item score.

        Available after collection only; it is derived from the durable exam
        state, so it survives session/daemon/control restarts.  Expected
        answers appear here and nowhere reachable by a student client.
        """
        view = await _exam_status(session_id)
        try:
            return await asyncio.to_thread(exam_mod.result, cfg.db_path,
                                           view["exam_id"])
        except exam_mod.ExamError as exc:
            raise _exam_error(exc)

    @app.get("/sessions/{session_id}/exam/submissions")
    async def exam_submissions(session_id: str,
                               _user: str = Depends(require_instructor_exam)):
        if hub.row(session_id) is None:
            raise HTTPException(404, detail={"error": "not_found",
                                             "message": "no such session"})
        try:
            return {"submissions": await asyncio.to_thread(
                exam_mod.list_receipts, cfg.db_path, session_id)}
        except exam_mod.ExamError as exc:
            raise _exam_error(exc)

    @app.get("/sessions/{session_id}/exam/submissions/{submission_no}")
    async def exam_receipt(session_id: str, submission_no: str,
                           _user: str = Depends(require_instructor_exam)):
        """The retrievable receipt of one successful save (idempotent)."""
        if hub.row(session_id) is None:
            raise HTTPException(404, detail={"error": "not_found",
                                             "message": "no such session"})
        try:
            return await asyncio.to_thread(exam_mod.receipt, cfg.db_path,
                                           session_id, submission_no)
        except exam_mod.ExamError as exc:
            raise _exam_error(exc)

    @app.get("/sessions/{session_id}/exam/items")
    async def exam_items(session_id: str,
                         _user: str = Depends(require_instructor_exam)):
        """Item numbers only (the terminal ``items`` command shows the same)."""
        view = await _exam_status(session_id)
        return {"exam_id": view["exam_id"], "items": view["items"],
                "item_count": view["item_count"]}

    # ==================================================================
    # Playback / replay HTTP surface (only mounted when playback is on)
    # ==================================================================

    def require_instructor(credentials: HTTPBasicCredentials | None = Depends(
            instructor_scheme)) -> str:
        import hmac

        if not cfg.playback_enabled:
            raise HTTPException(404, detail={"error": "playback_disabled",
                                             "message": "playback is not enabled"})
        ok = (
            credentials is not None
            and hmac.compare_digest(credentials.username, cfg.instructor_user)
            and hmac.compare_digest(credentials.password or "",
                                    cfg.instructor_password or "")
        )
        if not ok:
            raise HTTPException(
                401,
                headers={"WWW-Authenticate": 'Basic realm="ptysvc-instructor"'},
                detail={"error": "unauthorized",
                        "message": "instructor credentials required"})
        return credentials.username

    def _manifest_path(session_id: str) -> str:
        return os.path.join(cfg.recording_dir(session_id), "recording.json")

    def _recording_manifest(session_id: str) -> dict:
        if hub.row(session_id) is None:
            raise HTTPException(404, detail={"error": "not_found",
                                             "message": "no such session"})
        try:
            return replay_reader.load_manifest(_manifest_path(session_id))
        except replay_reader.RecordingError as exc:
            raise HTTPException(404, detail={"error": "recording_unavailable",
                                             "message": str(exc)})

    def _recording_public(manifest: dict) -> dict:
        return {
            "status": manifest.get("status"),
            "publishable": manifest.get("status") == recorder_mod.COMPLETE,
            "final_offset": manifest.get("final_offset"),
            "total_end": manifest.get("total_end"),
            "saved_until": manifest.get("saved_until"),
            "bytes_saved": manifest.get("bytes_saved"),
            "bytes_dropped": manifest.get("bytes_dropped"),
            "budget_bytes": manifest.get("budget_bytes"),
            "evicted_until": manifest.get("evicted_until"),
            "interrupted_reason": manifest.get("interrupted_reason"),
            "exit": manifest.get("exit"),
            "gaps": manifest.get("gaps", []),
            "segments": [{"start": s.get("start"), "end": s.get("end"),
                          "file": s.get("file")}
                         for s in manifest.get("segments", [])],
            "updated_at": manifest.get("updated_at"),
        }

    def _publishable_manifest(session_id: str) -> dict:
        manifest = _recording_manifest(session_id)
        if not replay_reader.is_publishable(manifest):
            raise HTTPException(
                409, detail={"error": "not_publishable",
                             "message": "recording is not a complete, finished "
                                        "replay",
                             "recording_status": manifest.get("status"),
                             "interrupted_reason": manifest.get("interrupted_reason")})
        return manifest

    @app.get("/recordings")
    async def list_recordings(_user: str = Depends(require_instructor)):
        """Recording status for every known session (instructor only)."""
        conn = catalog.connect(cfg.db_path, readonly=True)
        try:
            rows = conn.execute(
                "SELECT session_id, created_at FROM sessions ORDER BY created_at DESC"
            ).fetchall()
        finally:
            conn.close()
        out = []
        for sid, created_at in rows:
            entry = {"session_id": sid, "created_at": created_at}
            try:
                manifest = replay_reader.load_manifest(
                    cfg.recording_state_path(sid))
                entry["recording"] = _recording_public(manifest)
            except replay_reader.RecordingError as exc:
                entry["recording"] = {"status": "unavailable", "error": str(exc)}
            out.append(entry)
        return {"recordings": out, "page_max": cfg.playback_page_max}

    @app.get("/recordings/{session_id}")
    async def recording_status(session_id: str,
                               _user: str = Depends(require_instructor)):
        manifest = _recording_manifest(session_id)
        return {"session_id": session_id,
                "recording": _recording_public(manifest),
                "links": playback.list_links(cfg.db_path, session_id),
                "redactions": playback.get_redactions(cfg.db_path, session_id),
                "page_max": cfg.playback_page_max}

    @app.post("/recordings/{session_id}/links")
    async def create_replay_link(session_id: str, body: dict | None = None,
                                 user: str = Depends(require_instructor)):
        """Issue an independent, read-only link over a non-empty byte range."""
        body = body or {}
        manifest = _publishable_manifest(session_id)
        final_offset = int(manifest["final_offset"])
        try:
            start = int(body["start"])
            end = int(body["end"])
        except (KeyError, TypeError, ValueError):
            raise HTTPException(400, detail={"error": "bad_range",
                                             "message": "start/end integers required"})
        if start < 0 or end <= start or end > final_offset:
            raise HTTPException(
                400, detail={"error": "bad_range",
                             "message": "need 0 <= start < end <= final_offset",
                             "final_offset": final_offset})
        note = body.get("note")
        note = str(note)[:500] if note is not None else None
        token = secrets.token_urlsafe(32)
        link = playback.create_link(cfg.db_path, token, session_id, start, end,
                                    user, note)
        link["read_url"] = f"/replay/{token}/pages"
        link["page_max"] = cfg.playback_page_max
        return JSONResponse(link, status_code=201)

    @app.get("/recordings/{session_id}/links")
    async def list_replay_links(session_id: str,
                                _user: str = Depends(require_instructor)):
        if hub.row(session_id) is None:
            raise HTTPException(404, detail={"error": "not_found",
                                             "message": "no such session"})
        return {"session_id": session_id,
                "links": playback.list_links(cfg.db_path, session_id)}

    @app.delete("/replay/{token}")
    async def revoke_replay_link(token: str,
                                 _user: str = Depends(require_instructor)):
        link = playback.revoke_link(cfg.db_path, token)
        if link is None:
            raise HTTPException(404, detail={"error": "not_found",
                                             "message": "no such replay link"})
        return {"revoked": token, "link": link}

    @app.post("/recordings/{session_id}/redactions")
    async def add_redaction(session_id: str, body: dict | None = None,
                            user: str = Depends(require_instructor)):
        """Append a permanent redaction range in original recording coordinates.

        Overlapping ranges are allowed; the change is durable and applies to
        every existing and future link of this recording on the next request,
        regardless of which control process serves it.
        """
        body = body or {}
        manifest = _publishable_manifest(session_id)
        final_offset = int(manifest["final_offset"])
        try:
            start = int(body["start"])
            end = int(body["end"])
        except (KeyError, TypeError, ValueError):
            raise HTTPException(400, detail={"error": "bad_range",
                                             "message": "start/end integers required"})
        if start < 0 or end <= start or end > final_offset:
            raise HTTPException(
                400, detail={"error": "bad_range",
                             "message": "need 0 <= start < end <= final_offset",
                             "final_offset": final_offset})
        note = body.get("note")
        note = str(note)[:500] if note is not None else None
        redaction = playback.add_redaction(cfg.db_path, session_id, start, end,
                                           user, note)
        return JSONResponse(redaction, status_code=201)

    @app.get("/recordings/{session_id}/redactions")
    async def list_redactions(session_id: str,
                              _user: str = Depends(require_instructor)):
        if hub.row(session_id) is None:
            raise HTTPException(404, detail={"error": "not_found",
                                             "message": "no such session"})
        return {"session_id": session_id,
                "redactions": playback.get_redactions(cfg.db_path, session_id)}

    @app.get("/replay/{token}/pages")
    async def read_replay_page(token: str, offset: int | None = None,
                               max_bytes: int | None = None):
        """Read one page through a link using the link's own secret token.

        No instructor credentials: possession of the unguessable token is the
        only authority, and it is scoped to exactly one non-empty byte range.
        Reads stay inside the link range and advance page by page.  Every
        blocking SQLite/segment operation runs in a worker thread.
        """
        try:
            loop = asyncio.get_running_loop()
            return await loop.run_in_executor(
                playback_executor, serve_replay_page, cfg, cfg.db_path,
                token, offset, max_bytes)
        except ReplayPageError as exc:
            detail = {"error": exc.code, "message": exc.message}
            detail.update(exc.extra)
            raise HTTPException(exc.status, detail=detail)

    @app.get("/replay/{token}")
    async def replay_link_info(token: str):
        """Minimal self-description for a link holder (no instructor auth)."""
        link = playback.get_link(cfg.db_path, token)
        if link is None:
            raise HTTPException(404, detail={"error": "not_found",
                                             "message": "no such replay link"})
        return {"token": token, "session_id": link["session_id"],
                "state": link["state"], "link_range": [link["start"], link["end"]],
                "read_url": f"/replay/{token}/pages",
                "page_max": cfg.playback_page_max}

    # -- practice-seat reservation API (only when seat mode is on) -----
    def _seat_error(exc: reservation.SeatError) -> HTTPException:
        return HTTPException(exc.status, detail={"error": exc.code,
                                                 "message": exc.message})

    if cfg.seat_mode:
        @app.post("/tickets")
        async def enroll_ticket(body: dict | None = None):
            """Enrol a student by request number.

            Repeated enrolment with the same request number returns the
            original ticket unchanged (same ticket id, queue position, state).
            """
            body = body or {}
            request_no = body.get("request_no")
            if not isinstance(request_no, str) or not request_no.strip():
                raise HTTPException(400, detail={"error": "bad_request",
                                                 "message": "request_no is required"})
            request_no = request_no.strip()
            if len(request_no) > 200:
                raise HTTPException(400, detail={"error": "bad_request",
                                                 "message": "request_no too long"})
            try:
                ticket = await asyncio.to_thread(reservation.enroll, cfg.db_path,
                                                 request_no, new_id())
                # A seat may already be free; let the state machine decide at once.
                await asyncio.to_thread(reservation.sweep, cfg.db_path)
            except reservation.SeatError as exc:
                raise _seat_error(exc)
            return JSONResponse(reservation.public_view(ticket), status_code=201)

        @app.get("/tickets/{request_no}")
        async def get_ticket(request_no: str):
            ticket = await asyncio.to_thread(reservation.get_by_request,
                                             cfg.db_path, request_no)
            if ticket is None:
                raise HTTPException(404, detail={"error": "not_found",
                                                 "message": "no ticket for this request number"})
            return reservation.public_view(ticket)

        @app.get("/tickets")
        async def list_all_tickets(limit: int = 200):
            limit = max(1, min(limit, 1000))
            tickets = await asyncio.to_thread(reservation.list_tickets, cfg.db_path, limit)
            now = time.time()
            return {"tickets": [reservation.public_view(t, now) for t in tickets],
                    "occupancy": reservation.occupancy(cfg.db_path)}

        @app.post("/tickets/{request_no}/claim")
        async def claim_ticket(request_no: str):
            """Claim an assigned seat and start the preloaded PTY exercise.

            Idempotent: while the start is underway a resend reports
            ``starting`` with the same session id once attached; afterwards it
            returns the same session id (``running``) or the definitive
            failure (``failed``).
            """
            try:
                ticket = await asyncio.to_thread(
                    reservation.claim, cfg.db_path, request_no,
                    cfg.seat_starting_grace)
            except reservation.SeatError as exc:
                raise _seat_error(exc)
            if ticket["state"] in (reservation.STARTING,):
                # We are the process that just won the claim (or a resend
                # landing while another start is in progress): drive the start.
                result = await hub.create_session_for_ticket(ticket)
                if isinstance(result, str):
                    # Definitive failure: mark_failed was already applied
                    # inside the helper for spawn errors.  A resend later
                    # returns the terminal ticket (200); the first response
                    # carries the error.
                    latest = reservation.get_by_id(cfg.db_path, ticket["ticket_id"])
                    failure = (latest or {}).get("failure") or result
                    raise HTTPException(500, detail={"error": "start_failed",
                                                     "message": failure})
                latest = reservation.get_by_id(cfg.db_path, ticket["ticket_id"])
                view = reservation.public_view(latest or ticket)
                view.update({"ws_url": result["ws_url"],
                             "daemon_pid": result.get("daemon_pid"),
                             "status": result.get("status")})
                return view
            # Idempotent resend after the start already progressed.
            view = reservation.public_view(ticket)
            if ticket["session_id"]:
                view["ws_url"] = f"/ws/{ticket['session_id']}"
            return view

        @app.post("/tickets/{request_no}/cancel")
        async def cancel_ticket(request_no: str):
            try:
                ticket = await asyncio.to_thread(reservation.cancel, cfg.db_path,
                                                 request_no)
            except reservation.SeatError as exc:
                raise _seat_error(exc)
            return reservation.public_view(ticket)

    @app.post("/sessions")
    async def create_session(body: dict | None = None):
        body = body or {}
        if cfg.seat_mode:
            # The direct interface is subject to the same limit: it only
            # completes a start for a ticket that already holds a seat.
            request_no = body.get("request_no")
            if not isinstance(request_no, str) or not request_no.strip():
                raise HTTPException(
                    403, detail={"error": "seat_required",
                                 "message": "seat mode is enabled; enrol via "
                                            "POST /tickets and claim a seat first"})
            try:
                ticket = await asyncio.to_thread(
                    reservation.claim, cfg.db_path, request_no.strip(),
                    cfg.seat_starting_grace)
            except reservation.SeatError as exc:
                raise _seat_error(exc)
            result = await hub.create_session_for_ticket(ticket)
            if isinstance(result, str):
                latest = reservation.get_by_id(cfg.db_path, ticket["ticket_id"])
                raise HTTPException(
                    500, detail={"error": "start_failed",
                                 "message": latest.get("failure") if latest else result})
            return JSONResponse(result, status_code=201)
        return JSONResponse(await hub._spawn_new_session(), status_code=201)

    @app.get("/sessions")
    async def list_sessions():
        conn = catalog.connect(cfg.db_path, readonly=True)
        try:
            rows = conn.execute(
                "SELECT session_id, created_at FROM sessions ORDER BY created_at DESC"
            ).fetchall()
        finally:
            conn.close()
        out = []
        for sid, created in rows:
            state = hub.state(sid)
            out.append({
                "session_id": sid,
                "created_at": created,
                "state": state.get("state"),
                "pid": state.get("pid"),
                "end": state.get("end"),
                "start": state.get("start"),
                "final_offset": state.get("final_offset"),
                "exit": state.get("exit"),
            })
        return {"sessions": out}

    @app.get("/sessions/{session_id}")
    async def session_status(session_id: str, live: bool = True):
        if hub.row(session_id) is None:
            raise HTTPException(404, "no such session")
        if live:
            be = await hub.connect_backend(session_id)
            if be is not None:
                return {"session": session_id,
                        "status": await _live_status(hub, be),
                        "source": "daemon"}
        state = hub.state(session_id)
        if not state:
            raise HTTPException(404, "no state")
        return {"session": session_id, "status": state, "source": "state_file"}

    @app.get("/sessions/{session_id}/inputs")
    async def inputs(session_id: str, client: str | None = None):
        if hub.row(session_id) is None:
            raise HTTPException(404, "no such session")
        records = journal.read_records(cfg.journal_path(session_id))
        if client:
            return journal.compact_client(records, client)
        return journal.summary(records)

    @app.delete("/sessions/{session_id}")
    async def delete_session(session_id: str):
        if hub.row(session_id) is None:
            raise HTTPException(404, "no such session")
        # Graceful stop through the daemon.  The daemon's 'end' path signals
        # through a pidfd + start-time identity, so resending it after the
        # process exited (or its pid was reused) cannot kill anybody.
        be = await hub.connect_backend(session_id)
        result = None
        if be is not None:
            try:
                reply = await be.request({"t": "admin_end", "sig": "SIGTERM"}, timeout=5.0)
                result = reply.get("result")
            except Exception:
                result = "unreachable"
        # The active end entrypoint must advance the queue just like a natural
        # exit.  The row may already be finished via the daemon's 'final'
        # event; mark_finished is idempotent.  Do this while the catalogue
        # row still exists so later sweeps can reconcile on state.json too.
        if cfg.seat_mode:
            await asyncio.to_thread(reservation.mark_finished, cfg.db_path, session_id)
        catalog.remove_session(cfg.db_path, session_id)
        if be is not None:
            await be.close()
            hub.backends.pop(session_id, None)
        return {"deleted": session_id, "exercise": result}

    @app.websocket("/ws/{session_id}")
    async def ws_endpoint(ws: WebSocket, session_id: str):
        await _serve_ws(ws, session_id)

    return app


def main(argv: list[str] | None = None) -> int:
    import argparse

    import uvicorn

    parser = argparse.ArgumentParser(prog="ptysvc-control")
    parser.add_argument("--config")
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=8700)
    parser.add_argument("--home")
    parser.add_argument("--seat-mode", action="store_true",
                        help="enable practice-seat reservations for this home")
    parser.add_argument("--seat-count", type=int, default=None,
                        help="total number of practice seats (seat mode)")
    parser.add_argument("--seat-claim-timeout", type=float, default=None,
                        help="seconds a ready ticket waits to be claimed")
    parser.add_argument("--seat-sweep-interval", type=float, default=None)
    parser.add_argument("--seat-starting-grace", type=float, default=None)
    parser.add_argument("--recording-enabled", action="store_true",
                        help="durable raw-byte recording for new exercises")
    parser.add_argument("--recording-budget", type=int, default=None,
                        help="retained recording byte budget per session")
    parser.add_argument("--playback-enabled", action="store_true",
                        help="enable the instructor replay HTTP surface")
    parser.add_argument("--instructor-user", default=None)
    parser.add_argument("--instructor-password", default=None)
    parser.add_argument("--playback-page-max", type=int, default=None)
    parser.add_argument("--exam-sweep-interval", type=float, default=None,
                        help="seconds between exam deadline collections")
    args = parser.parse_args(argv)
    overrides = {"home": args.home} if args.home else {}
    if args.seat_mode:
        overrides["seat_mode"] = True
    if args.recording_enabled:
        overrides["recording_enabled"] = True
    if args.playback_enabled:
        overrides["playback_enabled"] = True
    for key, value in (
        ("seat_count", args.seat_count),
        ("seat_claim_timeout", args.seat_claim_timeout),
        ("seat_sweep_interval", args.seat_sweep_interval),
        ("seat_starting_grace", args.seat_starting_grace),
        ("recording_budget_bytes", args.recording_budget),
        ("instructor_user", args.instructor_user),
        ("instructor_password", args.instructor_password),
        ("playback_page_max", args.playback_page_max),
        ("exam_sweep_interval", args.exam_sweep_interval),
    ):
        if value is not None:
            overrides[key] = value
    cfg = config.load(args.config, overrides)
    logging.basicConfig(
        level=getattr(logging, cfg.log_level.upper(), logging.INFO),
        format="%(asctime)s %(levelname)s %(name)s %(message)s",
    )
    try:
        app = create_app(cfg)
    except reservation.SeatError as exc:
        # All control processes on one service directory must share the same
        # pinned seat configuration; refuse rather than corrupt the pool.
        log.error("refusing to start (%s): %s", exc.code, exc.message)
        return 2
    uvicorn.run(app, host=args.host, port=args.port, log_level=cfg.log_level.lower())
    return 0


if __name__ == "__main__":
    import sys

    sys.exit(main())
