"""POSIX helpers: pty setup, pidfd signalling, subreaper."""

from __future__ import annotations

import ctypes
import errno
import fcntl
import os
import pty
import signal
import struct
import termios

PR_SET_CHILD_SUBREAPER = 36
CLOSE_RANGE_CLOEXEC = 4


def become_subreaper() -> None:
    """Make orphaned descendants reparent to us so we can reap them.

    Without this, a double-forked grandchild of the exercise program would be
    reaped by the daemon (init) and we would never learn its exit status.
    """
    try:
        libc = ctypes.CDLL(None, use_errno=True)
        libc.prctl(PR_SET_CHILD_SUBREAPER, 1, 0, 0, 0)
    except (OSError, AttributeError):
        pass


def close_range_cloexec(first: int, last: int) -> None:
    """Mark [first,last] close-on-exec.  Returns False-ish if unsupported."""
    try:
        libc = ctypes.CDLL(None, use_errno=True)
        if libc.close_range(first, last, CLOSE_RANGE_CLOEXEC) == 0:
            return
    except (OSError, AttributeError):
        pass
    try:
        maxfd = os.sysconf("SC_OPEN_MAX")
    except (ValueError, OSError):
        maxfd = 4096
    for fd in range(first, min(last, maxfd) + 1):
        try:
            os.set_inheritable(fd, False)
        except OSError:
            pass


def open_pty(cols: int, rows: int) -> tuple[int, int]:
    master, slave = pty.openpty()
    winsize = struct.pack("HHHH", rows, cols, 0, 0)
    fcntl.ioctl(slave, termios.TIOCSWINSZ, winsize)
    os.set_inheritable(master, False)
    os.set_inheritable(slave, False)
    return master, slave


def set_winsize(master: int, cols: int, rows: int) -> None:
    winsize = struct.pack("HHHH", rows, cols, 0, 0)
    fcntl.ioctl(master, termios.TIOCSWINSZ, winsize)


def get_winsize(master: int) -> tuple[int, int]:
    try:
        packed = fcntl.ioctl(master, termios.TIOCGWINSZ, b"\x00" * 8)
        rows, cols, _, _ = struct.unpack("HHHH", packed)
        return cols, rows
    except OSError:
        return -1, -1


def _make_pipe_cloexec() -> tuple[int, int]:
    """A pipe whose write end is close-on-exec (so the child cannot leak it)."""
    r, w = os.pipe()
    os.set_inheritable(r, False)
    os.set_inheritable(w, False)
    return r, w


def spawn_in_pty(
    argv: list[str],
    env: dict,
    cols: int,
    rows: int,
    cwd: str | None = None,
) -> tuple[int, int, int]:
    """Fork, exec *argv* on a new pty.

    Returns (pid, master, slave).  The slave is returned so the daemon can
    hand it to clients when they want to share terminal state; the daemon
    itself keeps it open (it owns the foreground pgrp).
    """
    master, slave = open_pty(cols, rows)
    err_r, err_w = _make_pipe_cloexec()
    # The daemon uses a plain event loop, but a fork from a multi-threaded
    # process is only safe if the child touches nothing but async-signal-safe
    # operations before exec.  We therefore build argv/env/bytes ahead of time.
    argv_b = [a.encode() for a in argv]
    env_b = {str(k).encode(): str(v).encode() for k, v in env.items()}
    cwd_b = cwd.encode() if cwd else None
    pid = os.fork()
    if pid == 0:  # pragma: no cover - child
        try:
            os.close(err_r)
            os.close(master)
            # No setpgid() in the child: the parent races to do it, and a
            # setpgid() on the child's pid turns setsid() into EPERM.
            os.setsid()
            for fd in (0, 1, 2):
                os.dup2(slave, fd)
            if slave > 2:
                os.close(slave)
            try:
                fcntl.ioctl(0, termios.TIOCSCTTY, 0)
            except OSError:
                pass
            if cwd_b:
                os.chdir(cwd_b)
            # Keep stdio; close every other fd on exec.  (Closing them here
            # instead would make the child hold no reference to its pty.)
            for fd in range(3, 1 << 16):
                try:
                    os.set_inheritable(fd, False)
                except OSError:
                    pass
            # execve replaces the image; the pipe's write end closes with it.
            os.execve(argv_b[0], argv_b, env_b)
        except BaseException as exc:
            try:
                os.write(err_w, repr(exc).encode()[:400])
            except OSError:
                pass
            os._exit(127)
    os.close(err_w)
    try:
        fcntl.ioctl(slave, termios.TIOCSPGRP, struct.pack("i", pid))
    except OSError:
        pass
    # Synchronise on exec: the pipe is close-on-exec in the child, so a short
    # read means "exec succeeded", EOF-with-bytes means "it failed".
    detail = b""
    while True:
        chunk = os.read(err_r, 400)
        if not chunk:
            break
        detail += chunk
    os.close(err_r)
    if detail:
        os.close(master)
        os.close(slave)
        try:
            os.waitpid(pid, 0)
        except ChildProcessError:
            pass
        raise RuntimeError(f"exec failed: {detail.decode(errors='replace')}")
    return pid, master, slave


def pidfd_open(pid: int) -> int:
    return os.pidfd_open(pid, 0)


def pidfd_send(pidfd: int, sig: int) -> None:
    signal.pidfd_send_signal(pidfd, sig)


def wait_status(code: int) -> dict:
    """Decode a wait status into something JSON-friendly."""
    if os.WIFEXITED(code):
        return {"exited": True, "exit_code": os.WEXITSTATUS(code), "signal": None, "status": code}
    if os.WIFSIGNALED(code):
        return {
            "exited": False,
            "exit_code": None,
            "signal": os.WTERMSIG(code),
            "signal_name": signal.Signals(os.WTERMSIG(code)).name,
            "status": code,
        }
    return {"exited": False, "exit_code": None, "signal": None, "status": code}


class PidReuseGuard:
    """Kill only the process we started, never a later pid-reusing process."""

    def __init__(self, pid: int) -> None:
        self.pid = pid
        self.start_time = _proc_start_time(pid)
        self.pidfd = None
        try:
            self.pidfd = pidfd_open(pid)
        except OSError:
            self.pidfd = None

    def alive(self) -> bool:
        if self.pidfd is not None:
            try:
                return os.waitid(os.P_PIDFD, self.pidfd, os.WEXITED | os.WNOHANG | os.WNOWAIT) is None

            except ChildProcessError:
                return False
            except OSError as exc:
                if exc.errno == errno.ECHILD:
                    return False
        try:
            os.kill(self.pid, 0)
            return True
        except OSError:
            return False

    def signal(self, sig: int) -> bool:
        """Signal the process only if it is still the same process object."""
        if not self._same_process():
            return False
        if self.pidfd is not None:
            try:
                pidfd_send(self.pidfd, sig)
                return True
            except OSError as exc:
                if exc.errno in (errno.ESRCH, errno.EBADF):
                    return False
                if exc.errno != errno.ENOSYS:
                    raise
        try:
            os.kill(self.pid, sig)
            return True
        except ProcessLookupError:
            return False

    def _same_process(self) -> bool:
        now = _proc_start_time(self.pid)
        if self.start_time is not None and now is not None:
            return now == self.start_time
        return True

    def close(self) -> None:
        if self.pidfd is not None:
            try:
                os.close(self.pidfd)
            except OSError:
                pass
            self.pidfd = None


def _proc_start_time(pid: int) -> int | None:
    try:
        with open(f"/proc/{pid}/stat", "rb") as fh:
            data = fh.read()
    except OSError:
        return None
    try:
        # field 22 (starttime), 1-based; comm may contain spaces/parens
        rest = data[data.rindex(b")") + 2:].split()
        return int(rest[19])
    except (ValueError, IndexError):
        return None
