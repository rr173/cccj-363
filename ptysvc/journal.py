"""Durable input journal shared by the daemon and the control service.

The daemon appends two records per input operation:

* ``phase=intent``  — written and fsynced *before* the first byte goes to the
  pty, so a crash mid-write can be recognised later as "outcome unknown";
* ``phase=final``   — written after the write finished or was refused.

Replay is sequential per ``(client, seq)``: an intent without a following
final means the operation was in flight when the process died, and its result
must be reported as ``unknown`` and never replayed.  A ``final`` with result
``written`` is final forever: a re-send of that sequence is never written.

The file is append-only and is also read by the control service (which may be
a different process, and is often restarted while the daemon lives on).
"""

from __future__ import annotations

import json

FINAL_RESULTS = {"written", "unknown", "stale_owner", "rejected"}
ACCEPTED_RESULTS = {"written", "unknown"}


def read_records(path: str) -> list[dict]:
    try:
        with open(path, "rb") as fh:
            data = fh.read()
    except FileNotFoundError:
        return []
    except OSError:
        return []
    out = []
    for line in data.split(b"\n"):
        if not line.strip():
            continue
        try:
            rec = json.loads(line)
        except ValueError:
            continue  # torn final line after a crash
        if isinstance(rec, dict) and rec.get("t") == "input":
            out.append(rec)
    return out


def replay(records: list[dict]) -> dict[str, dict[int, dict]]:
    """Return {client: {seq: {"result", "gen", "reason"}}} after replay."""
    state: dict[str, dict[int, dict]] = {}
    for rec in records:
        client = rec.get("client")
        seq = rec.get("seq")
        if not isinstance(client, str) or not isinstance(seq, int):
            continue
        per_client = state.setdefault(client, {})
        if rec.get("phase") == "intent":
            per_client[seq] = {
                "result": "in_flight",
                "gen": rec.get("gen"),
                "reason": None,
            }
        elif rec.get("phase") == "final":
            per_client[seq] = {
                "result": rec.get("result", "unknown"),
                "gen": rec.get("gen"),
                "reason": rec.get("reason"),
            }
    for per_client in state.values():
        for seq, entry in per_client.items():
            if entry["result"] == "in_flight":
                entry["result"] = "unknown"
                entry["reason"] = entry.get("reason") or "process died while writing"
    return state


def compact_client(records: list[dict], client_id: str) -> dict:
    per_client = replay(records).get(client_id, {})
    accepted = {seq: e["result"] for seq, e in sorted(per_client.items())
                if e["result"] in ("written", "unknown")}
    unknown = {seq: e["reason"] for seq, e in sorted(per_client.items())
               if e["result"] == "unknown"}
    return {
        "client": client_id,
        "max_seq": max(per_client, default=-1),
        "results": {str(seq): e["result"] for seq, e in sorted(per_client.items())},
        "accepted": {str(k): v for k, v in accepted.items()},
        "unknown": {str(k): v for k, v in unknown.items()},
    }


def summary(records: list[dict]) -> dict:
    state = replay(records)
    return {
        "clients": {
            client: {
                "max_seq": max(entries, default=-1),
                "results": {str(s): e["result"] for s, e in sorted(entries.items())},
            }
            for client, entries in state.items()
        },
        "records": len(records),
    }
