"""Service configuration.

Values may be supplied by a JSON file (``--config``), environment variables
(``PTYSVC_*``), or the built-in defaults, in increasing order of priority.
"""

from __future__ import annotations

import json
import os
import tempfile
from dataclasses import dataclass, asdict, field


def default_home() -> str:
    home = os.environ.get("PTYSVC_HOME")
    if home:
        return os.path.abspath(home)
    try:
        uid = os.getuid()
    except AttributeError:  # pragma: no cover - non POSIX
        uid = 0
    return os.path.join(tempfile.gettempdir(), f"ptysvc-{uid}")


@dataclass
class Config:
    # storage
    home: str = field(default_factory=default_home)
    db_path: str | None = None
    sessions_dir: str | None = None
    # output ring
    ring_capacity: int = 1024 * 1024
    pty_read_chunk: int = 1024 * 1024
    out_batch_bytes: int = 64 * 1024
    ws_send_high: int = 1024 * 1024
    # websocket / daemon limits
    max_ws_message: int = 8 * 1024 * 1024
    max_input_frame: int = 1024 * 1024
    max_pending_input_ops: int = 256
    max_pending_input_bytes: int = 4 * 1024 * 1024
    client_control_queue: int = 4096
    owner_presence_grace: float = 1.5
    max_tracked_clients: int = 1024
    max_seqs_per_client: int = 100000
    # pty
    cols: int = 80
    rows: int = 24
    write_timeout: float = 2.0
    write_chunk: int = 4096
    sigkill_grace: float = 3.0
    drain_timeout: float = 5.0
    # exercise program
    flood_lines: int = 4000
    flood_bytes: int = 8000
    # housekeeping
    idle_after_exit: float = 3600.0
    log_level: str = "INFO"
    # durable raw-byte recording for post-practice playback
    recording_enabled: bool = False
    recording_budget_bytes: int = 64 * 1024 * 1024
    recording_queue_bytes: int = 8 * 1024 * 1024
    recording_fsync_interval: float = 1.0
    # Drill/test knob: declare later bytes as explicit gaps after N durable
    # bytes, simulating storage that cannot keep up. 0 disables it.
    recording_fail_after_bytes: int = 0
    # playback HTTP surface (links, redaction); credentials are deployment config
    playback_enabled: bool = False
    instructor_user: str = "instructor"
    instructor_password: str | None = None
    playback_page_max: int = 64 * 1024
    # practice-seat reservations (only active when seat_mode is enabled)
    seat_mode: bool = False
    seat_count: int = 1
    seat_claim_timeout: float = 30.0
    seat_sweep_interval: float = 0.25
    seat_starting_grace: float = 15.0
    seat_retry_interval: float = 0.5
    # timed terminal exams (instructor HTTP surface; available whenever an
    # instructor password is configured, closed with 403 otherwise)
    exam_sweep_interval: float = 0.2

    def __post_init__(self) -> None:
        self.home = os.path.abspath(self.home)
        self.db_path = os.path.abspath(self.db_path or os.path.join(self.home, "catalog.db"))
        self.sessions_dir = os.path.abspath(self.sessions_dir or os.path.join(self.home, "sessions"))
        if not isinstance(self.seat_count, int) or self.seat_count < 1:
            raise ValueError("seat_count must be a positive integer")
        if self.seat_claim_timeout <= 0:
            raise ValueError("seat_claim_timeout must be positive")
        if self.seat_sweep_interval <= 0 or self.seat_starting_grace <= 0:
            raise ValueError("seat sweep/grace intervals must be positive")
        if self.recording_budget_bytes < 1:
            raise ValueError("recording_budget_bytes must be positive")
        if self.recording_queue_bytes < 1:
            raise ValueError("recording_queue_bytes must be positive")
        if self.recording_fsync_interval < 0:
            raise ValueError("recording_fsync_interval must be non-negative")
        if self.playback_page_max < 1:
            raise ValueError("playback_page_max must be positive")
        self._socket_dir = self._resolve_socket_dir()

    def _resolve_socket_dir(self) -> str:
        """AF_UNIX paths are limited to 107 bytes, and a long ``--home`` would
        otherwise make every session socket uncreatable.  Keep the sockets in
        the home directory when it is short, otherwise in a short private
        directory under /tmp (one per home, discovered from a marker file)."""
        preferred = os.path.join(self.home, "sockets")
        # The main session socket plus a one-byte exam-channel suffix must both
        # fit in the AF_UNIX limit, so reserve two extra bytes here.
        if len(os.path.join(preferred, "s" * 32 + ".sock").encode()) <= 98:
            return preferred
        import hashlib

        digest = hashlib.sha256(self.home.encode()).hexdigest()[:12]
        return os.path.join(tempfile.gettempdir(), f"ptysvc-sock-{os.getuid()}-{digest}")

    @property
    def socket_dir(self) -> str:
        return self._socket_dir

    def ensure_dirs(self) -> None:
        for path in (self.home, self.sessions_dir, self.socket_dir):
            os.makedirs(path, mode=0o700, exist_ok=True)
        # Privacy of a shared /tmp socket directory: only this uid may use it.
        try:
            st = os.stat(self.socket_dir)
            if st.st_uid == os.getuid() and (st.st_mode & 0o077):
                os.chmod(self.socket_dir, 0o700)
        except OSError:
            pass

    def session_dir(self, session_id: str) -> str:
        return os.path.join(self.sessions_dir, session_id)

    def socket_path(self, session_id: str) -> str:
        # unix socket paths are limited to ~108 bytes; keep them short and flat
        return os.path.join(self.socket_dir, f"{session_id}.sock")

    def journal_path(self, session_id: str) -> str:
        return os.path.join(self.session_dir(session_id), "inputs.jsonl")

    def recording_dir(self, session_id: str) -> str:
        return os.path.join(self.session_dir(session_id), "recording")

    def recording_state_path(self, session_id: str) -> str:
        return os.path.join(self.recording_dir(session_id), "recording.json")

    def state_path(self, session_id: str) -> str:
        return os.path.join(self.session_dir(session_id), "state.json")

    def pidfile_path(self, session_id: str) -> str:
        return os.path.join(self.session_dir(session_id), "daemon.pid")

    def daemon_config_path(self, session_id: str) -> str:
        return os.path.join(self.session_dir(session_id), "daemon.json")

    def exam_channel_path(self, session_id: str) -> str:
        # AF_UNIX paths are bounded; the exam channel lives beside the session
        # socket in the short socket directory (<home>/sockets or /tmp).  The
        # suffix stays short so the base-socket length check still covers it.
        return os.path.join(self.socket_dir, f"{session_id}.x")

    def log_path(self, session_id: str) -> str:
        return os.path.join(self.session_dir(session_id), "daemon.log")

    def to_dict(self) -> dict:
        return asdict(self)


_ENV_MAP = {
    "PTYSVC_HOME": ("home", str),
    "PTYSVC_DB": ("db_path", str),
    "PTYSVC_SESSIONS_DIR": ("sessions_dir", str),
    "PTYSVC_RING_BYTES": ("ring_capacity", int),
    "PTYSVC_PTY_READ_CHUNK": ("pty_read_chunk", int),
    "PTYSVC_OUT_BATCH": ("out_batch_bytes", int),
    "PTYSVC_WS_HIGH": ("ws_send_high", int),
    "PTYSVC_MAX_INPUT_BYTES": ("max_input_frame", int),
    "PTYSVC_MAX_PENDING_OPS": ("max_pending_input_ops", int),
    "PTYSVC_MAX_PENDING_BYTES": ("max_pending_input_bytes", int),
    "PTYSVC_WRITE_TIMEOUT": ("write_timeout", float),
    "PTYSVC_SIGKILL_GRACE": ("sigkill_grace", float),
    "PTYSVC_DRAIN_TIMEOUT": ("drain_timeout", float),
    "PTYSVC_FLOOD_LINES": ("flood_lines", int),
    "PTYSVC_FLOOD_BYTES": ("flood_bytes", int),
    "PTYSVC_IDLE_AFTER_EXIT": ("idle_after_exit", float),
    "PTYSVC_LOG_LEVEL": ("log_level", str),
    "PTYSVC_SEAT_MODE": ("seat_mode", lambda v: str(v).lower() in ("1", "true", "yes", "on")),
    "PTYSVC_SEAT_COUNT": ("seat_count", int),
    "PTYSVC_SEAT_CLAIM_TIMEOUT": ("seat_claim_timeout", float),
    "PTYSVC_SEAT_SWEEP_INTERVAL": ("seat_sweep_interval", float),
    "PTYSVC_SEAT_STARTING_GRACE": ("seat_starting_grace", float),
    "PTYSVC_RECORDING_ENABLED": ("recording_enabled", lambda v: str(v).lower() in ("1", "true", "yes", "on")),
    "PTYSVC_RECORDING_BUDGET": ("recording_budget_bytes", int),
    "PTYSVC_RECORDING_QUEUE_BYTES": ("recording_queue_bytes", int),
    "PTYSVC_RECORDING_FSYNC_INTERVAL": ("recording_fsync_interval", float),
    "PTYSVC_RECORDING_FAIL_AFTER": ("recording_fail_after_bytes", int),
    "PTYSVC_PLAYBACK_ENABLED": ("playback_enabled", lambda v: str(v).lower() in ("1", "true", "yes", "on")),
    "PTYSVC_INSTRUCTOR_USER": ("instructor_user", str),
    "PTYSVC_INSTRUCTOR_PASSWORD": ("instructor_password", str),
    "PTYSVC_PLAYBACK_PAGE_MAX": ("playback_page_max", int),
    "PTYSVC_EXAM_SWEEP_INTERVAL": ("exam_sweep_interval", float),
}


def load(path: str | None = None, overrides: dict | None = None) -> Config:
    data: dict = {}
    if path:
        with open(path, "r", encoding="utf-8") as fh:
            data.update(json.load(fh))
    for env, (key, caster) in _ENV_MAP.items():
        if env in os.environ:
            data[key] = caster(os.environ[env])
    if overrides:
        data.update({k: v for k, v in overrides.items() if v is not None})
    allowed = set(Config.__dataclass_fields__)
    unknown = set(data) - allowed
    if unknown:
        raise ValueError(f"unknown configuration keys: {sorted(unknown)}")
    return Config(**data)


def save_json_atomic(path: str, obj: dict) -> None:
    tmp = f"{path}.tmp.{os.getpid()}"
    with open(tmp, "w", encoding="utf-8") as fh:
        json.dump(obj, fh, indent=2, sort_keys=True)
        fh.flush()
        os.fsync(fh.fileno())
    os.replace(tmp, path)


def read_json(path: str) -> dict | None:
    try:
        with open(path, "r", encoding="utf-8") as fh:
            return json.load(fh)
    except (OSError, ValueError):
        return None
