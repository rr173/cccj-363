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
import struct
import time
from contextlib import asynccontextmanager

from fastapi import FastAPI, HTTPException, WebSocket, WebSocketDisconnect
from fastapi.responses import JSONResponse

from . import catalog, journal, proto, supervisor
from . import config
from .config import Config, read_json
from .supervisor import BackendError
from .util import new_id

log = logging.getLogger("ptysvc.control")

OUT_FRAME = struct.Struct(">Q")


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

    async def shutdown(self) -> None:
        self.stopping.set()
        if self.presence_task is not None:
            self.presence_task.cancel()
        for task in self.event_tasks.values():
            task.cancel()
        for be in list(self.backends.values()):
            await be.close()
        self.backends.clear()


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
    hub = Hub(cfg)

    @asynccontextmanager
    async def lifespan(app: FastAPI):
        hub.stopping.clear()
        hub.presence_task = asyncio.create_task(hub.presence_loop(), name="presence")
        yield
        await hub.shutdown()

    app = FastAPI(title="ptysvc", lifespan=lifespan)
    app.state.cfg = cfg
    app.state.hub = hub

    def backend_for(session_id: str) -> Backend | None:
        return hub.backends.get(session_id)

    @app.get("/healthz")
    async def healthz():
        return {"ok": True, "pid": os.getpid(), "home": cfg.home,
                "sessions_open": len(hub.backends)}

    @app.post("/sessions")
    async def create_session(body: dict | None = None):
        body = body or {}
        session_id = new_id()
        secret = new_id()[:16]
        token = new_id()
        catalog.add_session(cfg.db_path, session_id, token,
                            cfg.socket_path(session_id), secret)
        try:
            pid = supervisor.spawn(cfg, session_id, secret, token, start_new=True)
        except Exception as exc:
            catalog.remove_session(cfg.db_path, session_id)
            raise HTTPException(500, f"daemon start failed: {exc}")
        be = await hub.connect_backend(session_id)
        status = be.status if be is not None else hub.state(session_id)
        return JSONResponse({
            "session_id": session_id,
            "ws_url": f"/ws/{session_id}",
            "daemon_pid": pid,
            "status": status,
        }, status_code=201)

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
    args = parser.parse_args(argv)
    overrides = {"home": args.home} if args.home else {}
    cfg = config.load(args.config, overrides)
    logging.basicConfig(
        level=getattr(logging, cfg.log_level.upper(), logging.INFO),
        format="%(asctime)s %(levelname)s %(name)s %(message)s",
    )
    app = create_app(cfg)
    uvicorn.run(app, host=args.host, port=args.port, log_level=cfg.log_level.lower())
    return 0


if __name__ == "__main__":
    import sys

    sys.exit(main())
