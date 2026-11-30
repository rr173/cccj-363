"""Spawn and talk to standalone session daemons.

Each session daemon is double-forked into its own session, so it is *not* a
child of the control service.  Terminating the HTTP/WebSocket control process
(or crashing it) leaves every exercise process, pty and output ring alive; a
new control process simply connects to the existing unix socket.

Liveness of a daemon is tracked with its pid *and* its /proc start time, and
signals are sent through a pidfd when available, so a recycled pid can never
receive a signal intended for a dead daemon.
"""

from __future__ import annotations

import logging
import os
import select
import socket
import sys
import time

from . import proc, proto
from .config import Config, read_json, save_json_atomic

log = logging.getLogger("ptysvc.supervisor")


_DAEMON_CMD = None


def _daemon_cmd() -> list[str]:
    """Command line for a fresh daemon interpreter.

    We always *exec* a new interpreter.  Forking an asyncio control process
    would inherit its half-initialised loop, locks and threads, and a
    double-forked child would then share process-wide state with the control
    service it is supposed to outlive.
    """
    python = os.environ.get("PTYSVC_PYTHON", sys.executable)
    return [python, "-m", "ptysvc.daemon"]


def _spawn_detached(spec_path: str, log_path: str, timeout: float) -> int:
    """fork -> setsid -> fork -> exec fresh interpreter.

    The intermediate processes exit immediately, so the final daemon is
    reparented to init and is not a child of the control service.
    """
    r, w = os.pipe()
    pid = os.fork()
    if pid == 0:  # pragma: no cover - intermediate child
        try:
            os.close(r)
            os.setsid()
            if os.fork() != 0:
                os._exit(0)
            # Final child: become the daemon via exec (no inherited loop state).
            devnull = os.open(os.devnull, os.O_RDONLY)
            logfd = os.open(log_path, os.O_WRONLY | os.O_CREAT | os.O_APPEND, 0o600)
            os.dup2(devnull, 0)
            os.dup2(logfd, 1)
            os.dup2(logfd, 2)
            if devnull > 2:
                os.close(devnull)
            if logfd > 2:
                os.close(logfd)
            cmd = _daemon_cmd() + ["--spec", spec_path, "--ready-fd", str(w)]
            os.set_inheritable(w, True)
            env = dict(os.environ)
            root = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
            env["PYTHONPATH"] = root + (os.pathsep + env["PYTHONPATH"] if env.get("PYTHONPATH") else "")
            os.execvpe(cmd[0], cmd, env)
        except BaseException:
            os._exit(127)
    os.close(w)
    try:
        os.waitpid(pid, 0)
    except ChildProcessError:
        pass
    # Wait (bounded) for the daemon's "ready" byte.
    deadline = time.monotonic() + timeout
    ok = False
    try:
        while time.monotonic() < deadline:
            ready, _, _ = select.select([r], [], [], min(0.2, max(0.0, deadline - time.monotonic())))
            if ready:
                ok = os.read(r, 1) == b"1"
                break
    finally:
        os.close(r)
    return ok


def spawn(cfg: Config, session_id: str, secret: str, token: str,
          start_new: bool = True, timeout: float = 25.0) -> int:
    """Start a detached daemon, wait until its socket is ready.

    Returns the daemon pid from the state file (informational; the daemon is
    not our child).
    """
    cfg.ensure_dirs()
    sdir = cfg.session_dir(session_id)
    os.makedirs(sdir, mode=0o700, exist_ok=True)
    spec_path = os.path.join(sdir, "daemon-spec.json")
    save_json_atomic(spec_path, {
        "session_id": session_id,
        "secret": secret,
        "token": token,
        "start_new": start_new,
        "config": cfg.to_dict(),
    })
    ok = _spawn_detached(spec_path, cfg.log_path(session_id), timeout)
    if not ok:
        tail = ""
        try:
            with open(cfg.log_path(session_id), "r", errors="replace") as fh:
                tail = "".join(fh.readlines()[-8:])
        except OSError:
            pass
        raise RuntimeError(f"session daemon for {session_id} failed to start\n{tail}")
    for _ in range(100):
        state = read_json(cfg.state_path(session_id)) or {}
        pid = int(state.get("daemon_pid") or 0)
        if pid and pid != os.getpid():
            return pid
        time.sleep(0.05)
    return 0


def daemon_identity(cfg: Config, session_id: str) -> dict | None:
    state = read_json(cfg.state_path(session_id)) or {}
    pid = state.get("daemon_pid")
    if not pid:
        return None
    return {"pid": int(pid), "start_time": state.get("daemon_start_time")}


def _daemon_alive(cfg: Config, session_id: str) -> bool:
    try:
        sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        sock.settimeout(2.0)
        sock.connect(cfg.socket_path(session_id))
        sock.close()
        return True
    except OSError:
        return False


def daemon_signal(cfg: Config, session_id: str, sig: int) -> bool:
    """Signal the daemon (not the exercise process), guarded against pid reuse."""
    pid = int((read_json(cfg.state_path(session_id)) or {}).get("daemon_pid") or 0)
    if not pid:
        return False
    guard = proc.PidReuseGuard(pid)
    try:
        return guard.signal(sig)
    finally:
        guard.close()


class BackendError(Exception):
    pass


def request(cfg: Config, session_id: str, secret: str, token: str,
            msg: dict, expect: str, timeout: float = 10.0) -> dict:
    """One-shot synchronous command (used by HTTP endpoints)."""
    sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
    sock.settimeout(timeout)
    try:
        sock.connect(cfg.socket_path(session_id))
        proto.send(sock, {"t": "hello", "session": session_id, "secret": secret,
                          "token": token, "conn": f"oneshot-{os.getpid()}-{time.time_ns()}"})
        reply = proto.recv(sock)
        if reply.get("t") != "hello":
            raise BackendError(f"hello rejected: {reply}")
        proto.send(sock, msg)
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            reply = proto.recv(sock)
            if reply.get("rid") == msg.get("rid"):
                return reply
        raise BackendError("timed out")
    finally:
        try:
            sock.close()
        except OSError:
            pass


class OneShot:
    """Context-managed one-shot backend used by HTTP handlers."""

    def __init__(self, cfg: Config, session_id: str, secret: str, token: str,
                 timeout: float = 10.0):
        self.cfg = cfg
        self.session_id = session_id
        self.secret = secret
        self.token = token
        self.timeout = timeout
        self.sock: socket.socket | None = None
        self.rid = 0

    def __enter__(self) -> "OneShot":
        sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        sock.settimeout(self.timeout)
        sock.connect(self.cfg.socket_path(self.session_id))
        proto.send(sock, {"t": "hello", "session": self.session_id,
                          "secret": self.secret, "token": self.token,
                          "conn": f"oneshot-{os.getpid()}-{time.time_ns()}"})
        reply = proto.recv(sock)
        if reply.get("t") != "hello":
            sock.close()
            raise BackendError(f"hello rejected: {reply}")
        self.sock = sock
        return self

    def call(self, msg: dict) -> dict:
        assert self.sock is not None
        self.rid += 1
        msg = dict(msg)
        msg["rid"] = self.rid
        proto.send(self.sock, msg)
        while True:
            reply = proto.recv(self.sock)
            if reply.get("rid") == self.rid:
                return reply
            if reply.get("t") == "error":
                return reply

    def __exit__(self, *exc) -> None:
        if self.sock is not None:
            try:
                self.sock.close()
            except OSError:
                pass
            self.sock = None
