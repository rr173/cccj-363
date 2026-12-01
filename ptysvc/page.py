"""Classify a playback page window into typed byte spans.

Given the recording manifest (saved chunk windows + declared gap ranges),
the current permanent redactions and a link's read window, every byte of the
requested page is assigned exactly one of:

* ``data``       raw PTY bytes that were durably saved and are not redacted;
* ``gap``        the byte range was never recorded (storage backlog, I/O
                 failure, budget eviction).  It is reported, never skipped and
                 never counted as data;
* ``redaction``  the byte range is permanently masked.  Re-evaluated on every
                 request from the durable store, so it also covers links that
                 were issued earlier.  Redactions outrank gaps.

All coordinates remain the original absolute PTY offsets of the exercise.
"""

from __future__ import annotations

from .recorder import merge_ranges


def union_ranges(ranges: list[tuple[int, int]]) -> list[tuple[int, int]]:
    merged = merge_ranges([{"a": a, "b": b} for a, b in ranges if b > a])
    return [(r["a"], r["b"]) for r in merged]


def classify_window(start: int, end: int,
                    saved_ranges: list[tuple[int, int]],
                    gap_ranges: list[tuple[int, int]],
                    redaction_ranges: list[tuple[int, int]],
                    gap_reasons: dict[tuple[int, int], str] | None = None,
                    ) -> list[dict]:
    """Partition ``[start,end)`` into ordered, non-overlapping typed spans.

    A single linear sweep walks the sorted saved/gap/redaction intervals, so
    the cost is O(number of intervals) rather than quadratic.  Precedence is
    structural: redaction outranks gap, which outranks ordinary data.
    """
    if end <= start:
        return []
    gap_reasons = gap_reasons or {}
    redactions = union_ranges(redaction_ranges)
    saved = union_ranges(saved_ranges)
    gaps = union_ranges(gap_ranges)

    def gap_reason_at(pos: int) -> str:
        for (ga, gb), why in gap_reasons.items():
            if ga <= pos < gb:
                return why
        return "not_recorded"

    spans: list[dict] = []
    cursor = start
    red_idx = gap_idx = save_idx = 0

    def flush(kind: str, a: int, b: int, reason: str | None) -> None:
        if b <= a:
            return
        if spans and spans[-1]["type"] == kind and \
                spans[-1]["reason"] == reason and spans[-1]["end"] == a:
            spans[-1]["end"] = b
        else:
            spans.append({"type": kind, "start": a, "end": b, "reason": reason})

    while cursor < end:
        while red_idx < len(redactions) and redactions[red_idx][1] <= cursor:
            red_idx += 1
        while gap_idx < len(gaps) and gaps[gap_idx][1] <= cursor:
            gap_idx += 1
        while save_idx < len(saved) and saved[save_idx][1] <= cursor:
            save_idx += 1

        nxt = end
        for ranges, idx in ((redactions, red_idx), (gaps, gap_idx),
                            (saved, save_idx)):
            if idx < len(ranges):
                a, b = ranges[idx]
                nxt = min(nxt, b if a <= cursor else a)

        in_red = red_idx < len(redactions) and \
            redactions[red_idx][0] <= cursor < redactions[red_idx][1]
        in_gap = gap_idx < len(gaps) and \
            gaps[gap_idx][0] <= cursor < gaps[gap_idx][1]
        in_saved = save_idx < len(saved) and \
            saved[save_idx][0] <= cursor < saved[save_idx][1]

        if in_red:
            flush("redaction", cursor, nxt, "redacted")
        elif in_gap or not in_saved:
            flush("gap", cursor, nxt,
                  gap_reason_at(cursor) if in_gap else "not_recorded")
        else:
            flush("data", cursor, nxt, None)
        cursor = nxt

    return spans


def cap_spans(spans: list[dict], page_cap: int, at_offset: int | None = None
              ) -> tuple[list[dict], int]:
    """Truncate classified spans so the page covers at most ``page_cap`` bytes.

    Returns (spans, next_offset).  A span may be cut in half; the caller reads
    the remaining part on the next page.  Gap and redaction spans advance the
    cursor exactly like data, so missing bytes can never be skipped.  An empty
    span list keeps the caller's ``at_offset`` instead of rewinding to zero.
    """
    out: list[dict] = []
    budget = page_cap
    next_offset = None
    for span in spans:
        if budget <= 0:
            next_offset = span["start"]
            break
        length = span["end"] - span["start"]
        if length <= budget:
            out.append(dict(span))
            budget -= length
        else:
            cut = span["start"] + budget
            part = dict(span)
            part["end"] = cut
            out.append(part)
            next_offset = cut
            budget = 0
            break
    if next_offset is None:
        if spans:
            next_offset = spans[-1]["end"]
        else:
            next_offset = 0 if at_offset is None else at_offset
    return out, next_offset
