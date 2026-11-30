"""PTY-backed interactive session service.

The package is split into two processes:

* :mod:`ptysvc.daemon` — one per session; owns the pty, the exercise process,
  the output ring and the input authority.
* :mod:`ptysvc.control` — the HTTP/WebSocket control service; disposable,
  may run several times on one host.

See ``README.md`` and ``docs/`` for the protocol and design rationale.
"""

__version__ = "1.0.0"
