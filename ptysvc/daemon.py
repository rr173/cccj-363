"""Standalone session daemon (exec'd entry point).

One daemon process per session.  It owns the pty master, the exercise process,
the output ring and the input authority.  It is started with ``fork + exec``
into a fresh interpreter (never forked from a live asyncio control process),
so it is completely independent of the HTTP/WebSocket control service:

* killing or restarting the control service leaves the exercise running,
* several control services may connect at the same time,
* the daemon only exits when told to, or after a long idle period once the
  exercise has exited.
"""

from __future__ import annotations

import argparse
import asyncio
import json
import logging
import os
import sys

from . import proc
from .config import Config
from .session import Session

log = logging.getLogger("ptysvc.daemon")


async def serve(spec: dict, ready_fd: int | None) -> None:
    import signal

    cfg = Config(**{k: v for k, v in spec["config"].items()
                    if k in Config.__dataclass_fields__})
    proc.become_subreaper()
    session = Session(cfg, spec["session_id"], spec["secret"], spec["token"],
                      spec.get("start_new", True))
    await session.start()
    if ready_fd is not None:
        try:
            os.write(ready_fd, b"1")
            os.close(ready_fd)
        except OSError:
            pass
    stop = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGTERM, signal.SIGINT):
        try:
            loop.add_signal_handler(sig, stop.set)
        except NotImplementedError:  # pragma: no cover
            pass
    while not session.closed:
        try:
            await asyncio.wait_for(stop.wait(), 0.5)
            break
        except asyncio.TimeoutError:
            continue
    await session.shutdown("signal")


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="ptysvc-daemon")
    parser.add_argument("--spec", required=True, help="JSON file with session spec")
    parser.add_argument("--ready-fd", type=int, default=None)
    args = parser.parse_args(argv)

    with open(args.spec, "r", encoding="utf-8") as fh:
        spec = json.load(fh)
    cfg = Config(**{k: v for k, v in spec["config"].items()
                    if k in Config.__dataclass_fields__})
    cfg.ensure_dirs()
    logging.basicConfig(
        level=getattr(logging, cfg.log_level.upper(), logging.INFO),
        format="%(asctime)s %(levelname)s %(name)s %(message)s",
        stream=sys.stderr,
    )
    log.info("daemon for %s starting (pid %s)", spec["session_id"], os.getpid())
    asyncio.run(serve(spec, args.ready_fd))
    log.info("daemon for %s exiting", spec["session_id"])
    return 0


if __name__ == "__main__":
    sys.exit(main())
