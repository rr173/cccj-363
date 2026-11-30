"""Manual demo: watch a live session and drive the interesting cases.

    .venv/bin/python scripts/demo.py

It starts a control service in-process, creates one session, attaches two
spectators and the input owner, then:

  1. prints the first output bytes and the byte offsets,
  2. emits a string that is split *inside* a multi-byte UTF-8 character,
  3. performs a fast handoff while an input frame is queued,
  4. attaches a deliberately slow spectator during a large output burst,
  5. runs `quit` and shows the final offset + exit status.

Everything is printed with absolute byte offsets so the behaviour can be
checked by eye.
"""

from __future__ import annotations

import asyncio
import base64
import json
import os
import struct
import sys
import tempfile
import threading
import time

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

import httpx
import uvicorn
import websockets

from ptysvc import config as config_mod
from ptysvc import control as control_mod


def free_port() -> int:
    import socket

    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


class Viewer:
    def __init__(self, name: str):
        self.name = name
        self.ws = None
        self.client_id = None
        self.offset = 0
        self.bytes = b""
        self.notes: list[str] = []
        self.task = None

    async def connect(self, ws_base: str, sid: str, offset=0):
        self.ws = await websockets.connect(f"{ws_base}/ws/{sid}", max_size=64 * 1024 * 1024)
        await self.ws.send(json.dumps({"type": "hello", "offset": offset}))
        welcome = json.loads(await self.ws.recv())
        self.client_id = welcome["client_id"]
        self.offset = welcome["offset"]
        self.task = asyncio.create_task(self._recv())
        return welcome

    async def _recv(self):
        try:
            while True:
                raw = await self.ws.recv()
                if isinstance(raw, bytes):
                    (off,) = struct.unpack(">Q", raw[:8])
                    self.bytes += raw[8:]
                    self.offset = off + len(raw) - 8
                else:
                    msg = json.loads(raw)
                    if msg["type"] in ("gap", "authority", "final", "input_result",
                                       "grant_result", "claim_result"):
                        self.notes.append(json.dumps(msg, ensure_ascii=False)[:200])
        except Exception:
            pass

    async def send(self, msg):
        await self.ws.send(json.dumps(msg))

    async def call(self, msg, kind, timeout=10, seq=None):
        before = len(self.notes)
        await self.send(msg)
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            for n in self.notes[before:]:
                parsed = json.loads(n)
                if parsed["type"] != kind:
                    continue
                if seq is not None and parsed.get("seq") != seq:
                    continue
                return parsed
            await asyncio.sleep(0.02)
        return {}

    def close(self):
        if self.task:
            self.task.cancel()


async def main() -> None:
    home = tempfile.mkdtemp(prefix="ptysvc-demo-")
    cfg = config_mod.Config(home=home)
    app = control_mod.create_app(cfg)
    port = free_port()
    server = uvicorn.Server(uvicorn.Config(app, host="127.0.0.1", port=port, log_level="warning"))
    threading.Thread(target=server.run, daemon=True).start()
    while True:
        try:
            if httpx.get(f"http://127.0.0.1:{port}/healthz", timeout=1).status_code == 200:
                break
        except httpx.HTTPError:
            await asyncio.sleep(0.05)
    base, ws_base = f"http://127.0.0.1:{port}", f"ws://127.0.0.1:{port}"
    print(f"control service on {base} (home {home})")

    info = httpx.post(f"{base}/sessions", timeout=30).json()
    sid = info["session_id"]
    print(f"session {sid} daemon={info['daemon_pid']} status={info['status']['state']}")

    owner = Viewer("owner")
    watcher = Viewer("watcher")
    await owner.connect(ws_base, sid, offset=0)
    await watcher.connect(ws_base, sid, offset=0)
    await asyncio.sleep(0.4)
    print(f"\n[1] owner sees {len(owner.bytes)} bytes, watcher sees {len(watcher.bytes)}")
    print("    first bytes:", owner.bytes.split(b'\r\n')[0][:60])

    claim = await owner.call({"type": "claim"}, "claim_result")
    gen = claim["generation"]
    print(f"\n[2] owner claimed input authority, generation={gen}")

    await owner.send({"type": "input", "seq": 0, "gen": gen,
                      "data": base64.b64encode(b"utf8\n").decode()})
    await asyncio.sleep(0.6)
    split = owner.bytes.rfind("中文跨读块测试".encode())
    print(f"\n[3] utf8 test: multi-byte string found at byte offset {split}")
    print("    (emitted in two writes split inside a character)")

    # fast handoff: queue a frame behind a large in-flight one
    await owner.send({"type": "input", "seq": 1, "gen": gen,
                      "data": base64.b64encode(b"flood\n").decode()})
    await asyncio.sleep(0.05)
    big = ("X" * 60000 + "\n").encode()
    inflight = asyncio.create_task(owner.call(
        {"type": "input", "seq": 2, "gen": gen, "data": base64.b64encode(big).decode()},
        "input_result", seq=2))
    await asyncio.sleep(0.05)
    queued = asyncio.create_task(owner.call(
        {"type": "input", "seq": 3, "gen": gen,
         "data": base64.b64encode(b"QUEUED-FRAME\n").decode()},
        "input_result", seq=3))
    await asyncio.sleep(0.02)
    handoff = await owner.call({"type": "grant", "client_id": watcher.client_id, "gen": gen},
                               "grant_result")
    r_inflight = await inflight
    r_queued = await queued
    print(f"\n[4] fast handoff: grant ok={handoff['ok']} new gen={handoff['generation']}")
    print(f"    in-flight frame -> {r_inflight.get('result')}")
    print(f"    queued frame    -> {r_queued.get('result')} {r_queued.get('reason')}")
    await asyncio.sleep(0.5)
    print(f"    'QUEUED-FRAME' actually reached the pty: "
          f"{b'QUEUED-FRAME' in owner.bytes}")

    # slow spectator during a burst
    slow = Viewer("slow")
    await slow.connect(ws_base, sid, offset=0)
    await asyncio.sleep(0.2)
    await watcher.send({"type": "input", "seq": 0, "gen": handoff["generation"],
                        "data": base64.b64encode(b"flood\n").decode()})
    print("\n[5] second flood; slow spectator is not reading ...")
    await asyncio.sleep(4.0)
    await watcher.send({"type": "input", "seq": 1, "gen": handoff["generation"],
                        "data": base64.b64encode(b"size\n").decode()})
    await asyncio.sleep(1.0)
    print(f"    owner   offset={owner.offset}")
    print(f"    watcher offset={watcher.offset}")
    print(f"    slow    offset={slow.offset}, gaps={len([n for n in slow.notes if 'gap' in n])}")

    await watcher.send({"type": "input", "seq": 2, "gen": handoff["generation"],
                        "data": base64.b64encode(b"quit\n").decode()})
    await asyncio.sleep(1.5)
    print("\n[6] session ended; final notes:")
    for v in (owner, watcher, slow):
        finals = [n for n in v.notes if '"final"' in n]
        print(f"    {v.name:8s} {finals[-1] if finals else '(no final yet)'}")
    final = httpx.get(f"{base}/sessions/{sid}", timeout=10).json()["status"]
    print(f"    status final_offset={final['final_offset']} exit={final['exit']}")

    for v in (owner, watcher, slow):
        v.close()
    server.should_exit = True
    # The exercise is finished and each demo home is throw-away; stop its
    # daemon so repeated runs do not accumulate background processes.
    from ptysvc import catalog, supervisor
    from ptysvc.config import Config

    cfg2 = Config(home=home)
    try:
        conn = catalog.connect(cfg2.db_path, readonly=True)
        rows = conn.execute("SELECT session_id FROM sessions").fetchall()
        conn.close()
        for (row_sid,) in rows:
            supervisor.daemon_signal(cfg2, row_sid, 9)
    except Exception:
        pass
    print(f"\ndemo home left at {home}")


if __name__ == "__main__":
    asyncio.run(main())
