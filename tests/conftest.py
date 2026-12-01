"""Test harness: run a control service in-process on a free port.

The tests drive the *public* HTTP/WebSocket interface only, exactly like the
internal training tool's clients would.
"""

from __future__ import annotations

import asyncio
import json
import os
import socket
import struct
import subprocess
import sys
import time
from dataclasses import dataclass

import httpx
import pytest
import uvicorn
import websockets

from ptysvc import config as config_mod
from ptysvc import control as control_mod

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))


def free_port() -> int:
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


@dataclass
class ControlHandle:
    home: str
    port: int
    server: uvicorn.Server
    thread: object

    @property
    def base(self) -> str:
        return f"http://127.0.0.1:{self.port}"

    @property
    def ws_base(self) -> str:
        return f"ws://127.0.0.1:{self.port}"


class ControlProcess:
    """A control service in a *separate* OS process, killable with SIGKILL."""

    def __init__(self, home: str, env: dict | None = None):
        self.home = home
        self.port = free_port()
        self.env = dict(os.environ)
        self.env.update(env or {})
        self.env["PYTHONPATH"] = ROOT
        self.proc: subprocess.Popen | None = None

    def start(self, timeout: float = 25.0) -> None:
        self.proc = subprocess.Popen(
            [sys.executable, "-m", "ptysvc.control", "--home", self.home,
             "--port", str(self.port), "--host", "127.0.0.1"],
            env=self.env,
            cwd=ROOT,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
        )
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            try:
                r = httpx.get(f"http://127.0.0.1:{self.port}/healthz", timeout=0.5)
                if r.status_code == 200:
                    return
            except httpx.HTTPError:
                pass
            time.sleep(0.1)
        raise RuntimeError("control process did not start")

    def kill(self) -> None:
        if self.proc is not None:
            self.proc.kill()
            self.proc.wait(timeout=10)
            self.proc = None

    def terminate(self) -> None:
        if self.proc is not None:
            self.proc.terminate()
            self.proc.wait(timeout=10)
            self.proc = None

    # uniform interface with ControlHandle ------------------------------
    @property
    def base(self) -> str:
        return f"http://127.0.0.1:{self.port}"

    @property
    def ws_base(self) -> str:
        return f"ws://127.0.0.1:{self.port}"


def cleanup_daemons(home: str) -> None:
    from ptysvc import catalog, supervisor
    from ptysvc.config import Config

    cfg = Config(home=home)
    try:
        conn = catalog.connect(cfg.db_path, readonly=True)
        rows = conn.execute("SELECT session_id FROM sessions").fetchall()
        conn.close()
    except Exception:
        return
    for (sid,) in rows:
        try:
            supervisor.daemon_signal(cfg, sid, 9)
        except Exception:
            pass


@pytest.fixture
def control(tmp_path):
    home = str(tmp_path / "home")
    os.makedirs(home)
    cfg = config_mod.Config(home=home)
    app = control_mod.create_app(cfg)
    port = free_port()
    server = uvicorn.Server(uvicorn.Config(app, host="127.0.0.1", port=port,
                                           log_level="warning"))
    import threading

    thread = threading.Thread(target=server.run, daemon=True)
    thread.start()
    deadline = time.monotonic() + 20
    while time.monotonic() < deadline:
        try:
            if httpx.get(f"http://127.0.0.1:{port}/healthz", timeout=0.5).status_code == 200:
                break
        except httpx.HTTPError:
            time.sleep(0.05)
    yield ControlHandle(home=home, port=port, server=server, thread=thread)
    server.should_exit = True
    thread.join(timeout=10)
    cleanup_daemons(home)


INSTRUCTOR_USER = "trainer"
INSTRUCTOR_PASSWORD = "coach-secret-123"


def replay_config(home: str, **overrides) -> config_mod.Config:
    params = dict(
        home=home,
        recording_enabled=True,
        playback_enabled=True,
        instructor_user=INSTRUCTOR_USER,
        instructor_password=INSTRUCTOR_PASSWORD,
        playback_page_max=4096,
        recording_fsync_interval=0.0,
        # Generous hand-off queue: normal tests must not drop bytes; the
        # dedicated backlog test overrides this to force bounded-queue gaps.
        recording_queue_bytes=64 * 1024 * 1024,
        # Small live ring so tests genuinely exercise ring eviction while the
        # independent recorder (default 64 MiB budget) keeps the whole stream.
        ring_capacity=16 * 1024,
        # Keep floods modest (~256 KB) so replay tests stay fast while still
        # dwarfing the 16 KB live ring by ~16x.
        flood_lines=32,
        flood_bytes=8192,
    )
    params.update(overrides)
    return config_mod.Config(**params)


@pytest.fixture
def replay_control(tmp_path):
    """In-process control service with recording + playback enabled."""
    home = str(tmp_path / "home")
    os.makedirs(home)
    cfg = replay_config(home)
    app = control_mod.create_app(cfg)
    port = free_port()
    server = uvicorn.Server(uvicorn.Config(app, host="127.0.0.1", port=port,
                                           log_level="warning"))
    import threading

    thread = threading.Thread(target=server.run, daemon=True)
    thread.start()
    deadline = time.monotonic() + 20
    while time.monotonic() < deadline:
        try:
            if httpx.get(f"http://127.0.0.1:{port}/healthz", timeout=0.5).status_code == 200:
                break
        except httpx.HTTPError:
            time.sleep(0.05)
    handle = ControlHandle(home=home, port=port, server=server, thread=thread)
    handle.instructor_auth = (INSTRUCTOR_USER, INSTRUCTOR_PASSWORD)
    yield handle
    server.should_exit = True
    thread.join(timeout=10)
    cleanup_daemons(home)


class ReplayControlProcess(ControlProcess):
    """A separate killable control process with recording + playback on."""

    def __init__(self, home: str, env: dict | None = None):
        extra = {
            "PTYSVC_RECORDING_ENABLED": "1",
            "PTYSVC_PLAYBACK_ENABLED": "1",
            "PTYSVC_INSTRUCTOR_USER": INSTRUCTOR_USER,
            "PTYSVC_INSTRUCTOR_PASSWORD": INSTRUCTOR_PASSWORD,
            "PTYSVC_PLAYBACK_PAGE_MAX": "4096",
            "PTYSVC_RECORDING_FSYNC_INTERVAL": "0",
            "PTYSVC_RING_BYTES": str(16 * 1024),
            "PTYSVC_FLOOD_LINES": "32",
            "PTYSVC_FLOOD_BYTES": "8192",
        }
        if env:
            extra.update(env)
        super().__init__(home, env=extra)
        self.instructor_auth = (INSTRUCTOR_USER, INSTRUCTOR_PASSWORD)


def _seat_env(seat_count: int, claim_timeout: float,
              sweep_interval: float, starting_grace: float) -> dict:
    return {
        "PTYSVC_SEAT_MODE": "1",
        "PTYSVC_SEAT_COUNT": str(seat_count),
        "PTYSVC_SEAT_CLAIM_TIMEOUT": str(claim_timeout),
        "PTYSVC_SEAT_SWEEP_INTERVAL": str(sweep_interval),
        "PTYSVC_SEAT_STARTING_GRACE": str(starting_grace),
    }


@pytest.fixture
def seat_control(tmp_path):
    """One in-process control service with seat mode enabled (1 seat)."""
    home = str(tmp_path / "home")
    os.makedirs(home)
    cfg = config_mod.Config(
        home=home, seat_mode=True, seat_count=1, seat_claim_timeout=30.0,
        seat_sweep_interval=0.1, seat_starting_grace=3.0)
    app = control_mod.create_app(cfg)
    port = free_port()
    server = uvicorn.Server(uvicorn.Config(app, host="127.0.0.1", port=port,
                                           log_level="warning"))
    import threading

    thread = threading.Thread(target=server.run, daemon=True)
    thread.start()
    deadline = time.monotonic() + 20
    while time.monotonic() < deadline:
        try:
            if httpx.get(f"http://127.0.0.1:{port}/healthz", timeout=0.5).status_code == 200:
                break
        except httpx.HTTPError:
            time.sleep(0.05)
    handle = ControlHandle(home=home, port=port, server=server, thread=thread)
    yield handle
    server.should_exit = True
    thread.join(timeout=10)
    cleanup_daemons(home)


class SeatControlProcess(ControlProcess):
    """A separate killable control process with seat reservations enabled."""

    def __init__(self, home: str, seat_count: int = 1, claim_timeout: float = 2.0,
                 sweep_interval: float = 0.1, starting_grace: float = 3.0):
        super().__init__(home, env=_seat_env(seat_count, claim_timeout,
                                             sweep_interval, starting_grace))


# ---------------------------------------------------------------------------
# Timed exams
# ---------------------------------------------------------------------------
EXAM_USER = "trainer"
EXAM_PASSWORD = "coach-secret-123"
EXAM_AUTH = (EXAM_USER, EXAM_PASSWORD)

EXAM_ENV = {
    "PTYSVC_INSTRUCTOR_USER": EXAM_USER,
    "PTYSVC_INSTRUCTOR_PASSWORD": EXAM_PASSWORD,
}


def exam_config(home: str, **overrides) -> config_mod.Config:
    params = dict(
        home=home,
        instructor_user=EXAM_USER,
        instructor_password=EXAM_PASSWORD,
        exam_sweep_interval=0.05,
    )
    params.update(overrides)
    return config_mod.Config(**params)


def _wait_health(port: int, timeout: float = 20.0) -> None:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        try:
            if httpx.get(f"http://127.0.0.1:{port}/healthz", timeout=0.5).status_code == 200:
                return
        except httpx.HTTPError:
            time.sleep(0.05)
    raise RuntimeError("control service did not start")


@pytest.fixture
def exam_control(tmp_path):
    """One in-process control service with the exam surface enabled."""
    home = str(tmp_path / "home")
    os.makedirs(home)
    app = control_mod.create_app(exam_config(home))
    port = free_port()
    server = uvicorn.Server(uvicorn.Config(app, host="127.0.0.1", port=port,
                                           log_level="warning"))
    import threading

    thread = threading.Thread(target=server.run, daemon=True)
    thread.start()
    _wait_health(port)
    handle = ControlHandle(home=home, port=port, server=server, thread=thread)
    handle.instructor_auth = EXAM_AUTH
    try:
        yield handle
    finally:
        server.should_exit = True
        thread.join(timeout=10)
        cleanup_daemons(home)


class ExamControlProcess(ControlProcess):
    """A separate killable control process with the exam surface enabled."""

    def __init__(self, home: str, env: dict | None = None):
        extra = dict(EXAM_ENV)
        extra["PTYSVC_EXAM_SWEEP_INTERVAL"] = "0.05"
        if env:
            extra.update(env)
        super().__init__(home, env=extra)
        self.instructor_auth = EXAM_AUTH


def exam_control_process(home: str, env: dict | None = None) -> ExamControlProcess:
    return ExamControlProcess(home, env=env)


def exam_http(ctl, method: str, path: str, **kwargs):
    """Call the instructor surface with the deployment credential."""
    kwargs.setdefault("auth", getattr(ctl, "instructor_auth", EXAM_AUTH))
    kwargs.setdefault("timeout", 30)
    return httpx.request(method, f"{ctl.base}{path}", **kwargs)


# ---------------------------------------------------------------------------
# Websocket helper: one receiver task per client, so tests may send and wait
# concurrently (which is exactly what a handoff race does).
# ---------------------------------------------------------------------------
class Client:
    def __init__(self, ws, client_id: str):
        self.ws = ws
        self.client_id = client_id
        self.chunks: list[tuple[int, bytes]] = []   # (absolute offset, bytes)
        self.messages: list[dict] = []
        self.gaps: list[dict] = []
        self.offset = 0
        self.final: dict | None = None
        self.welcome: dict = {}
        self._waiters: list[tuple] = []
        self._recv_task: asyncio.Task | None = None
        self._recv_error: BaseException | None = None

    @classmethod
    async def connect(cls, ctl, session_id: str, offset: int | None = None,
                      client_id: str | None = None) -> "Client":
        ws = await websockets.connect(f"{ctl.ws_base}/ws/{session_id}",
                                      max_size=32 * 1024 * 1024)
        await ws.send(json.dumps({"type": "hello", "offset": offset,
                                  "client_id": client_id}))
        first = json.loads(await ws.recv())
        assert first["type"] == "welcome", first
        c = cls(ws, first["client_id"])
        c.welcome = first
        c.offset = first["offset"]
        c._recv_task = asyncio.create_task(c._receiver(), name=f"recv-{c.client_id[:6]}")
        return c

    async def _receiver(self) -> None:
        try:
            while True:
                raw = await self.ws.recv()
                self._absorb(raw)
        except asyncio.CancelledError:
            raise
        except Exception as exc:      # connection closed
            self._recv_error = exc

    def _absorb(self, raw) -> None:
        if isinstance(raw, bytes):
            (off,) = struct.unpack(">Q", raw[:8])
            data = raw[8:]
            self.chunks.append((off, data))
            self.offset = off + len(data)
        else:
            msg = json.loads(raw)
            self.messages.append(msg)
            if msg["type"] == "gap":
                self.gaps.append(msg)
            elif msg["type"] == "final":
                self.final = msg
        if self._waiters:
            keep = []
            for pred, fut, start in self._waiters:
                if pred(self):
                    if not fut.done():
                        fut.set_result(True)
                else:
                    keep.append((pred, fut, start))
            self._waiters = keep

    async def pump(self, timeout: float = 1.0) -> None:
        """Wait *timeout* seconds while the receiver keeps absorbing."""
        await asyncio.sleep(timeout)

    async def wait_until(self, pred, timeout: float = 5.0) -> None:
        if pred(self):
            return
        fut = asyncio.get_running_loop().create_future()
        entry = (pred, fut, 0)
        self._waiters.append(entry)
        try:
            await asyncio.wait_for(fut, timeout)
        finally:
            if entry in self._waiters:
                self._waiters.remove(entry)

    async def wait_message(self, type_: str, timeout: float = 5.0) -> dict:
        def found(c):
            return any(m["type"] == type_ for m in c.messages)

        await self.wait_until(found, timeout)
        for m in self.messages:
            if m["type"] == type_:
                return m
        raise AssertionError(f"no {type_}")

    async def send(self, msg: dict) -> None:
        await self.ws.send(json.dumps(msg))

    async def call(self, msg: dict, expect: str, timeout: float = 10.0, match=None) -> dict:
        """Send and wait for a matching reply."""
        before = len(self.messages)

        def found(c):
            return any(m["type"] == expect and (match is None or match(m))
                       for m in c.messages[before:])

        await self.send(msg)
        await self.wait_until(found, timeout)
        for m in self.messages[before:]:
            if m["type"] == expect and (match is None or match(m)):
                return m
        raise AssertionError(f"no {expect}")

    def text(self) -> bytes:
        return b"".join(data for _off, data in self.chunks)

    def contiguous(self) -> bool:
        """Chunks never overlap and are monotone.  A jump is allowed only when
        the server explicitly announced a missing range starting there."""
        allowed = {g["available_from"] for g in self.gaps}
        expected = None
        for off, data in self.chunks:
            if expected is not None and off != expected and off not in allowed:
                return False
            if expected is not None and off < expected:
                return False
            expected = off + len(data)
        return True

    async def ack(self) -> None:
        await self.send({"type": "ack", "offset": self.offset})

    async def close(self) -> None:
        if self._recv_task is not None:
            self._recv_task.cancel()
            try:
                await self._recv_task
            except (asyncio.CancelledError, Exception):
                pass
        try:
            await self.ws.close()
        except Exception:
            pass


async def wait_until(predicate, timeout: float = 10.0, interval: float = 0.05):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        value = predicate()
        if asyncio.iscoroutine(value):
            value = await value
        if value:
            return value
        await asyncio.sleep(interval)
    raise AssertionError("condition not met in time")


def http_new_session(ctl) -> dict:
    r = httpx.post(f"{ctl.base}/sessions", timeout=30)
    assert r.status_code == 201, r.text
    return r.json()
