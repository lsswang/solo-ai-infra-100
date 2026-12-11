"""Shared call assembly for streaming and one-shot reductions.

The assembler is the single source of truth for how multi-segment tool
receipts become closed-call records.  Both streaming engines and the
one-shot reference reduction feed the *same* assembler, which is what
guarantees that all chunkings produce an identical digest.

Receipt phases (one JSON object per segment):

* ``start``      -- opens a synthesis call, carries batch/sequence/reagents
* ``increment``  -- an incremental base-quality check (bubble points etc.)
* ``end``        -- explicit closing frame, carries ``final_purity``
* ``abort``      -- explicit abort (e.g. bubble abort); call is isolated

A call is *closed* iff it receives an ``end`` frame.  Calls that only ever
see ``start``/``increment`` frames before the stream ends are orphans.  Both
aborted calls and orphans live in the isolated pending-closure ledger and are
never exposed to the downstream release console.
"""

from __future__ import annotations

import hashlib
import json
from collections import OrderedDict
from typing import Any, Dict, Iterable, Iterator, List, Optional, Set

# ---------------------------------------------------------------------------
# Canonical serialisation / digest
# ---------------------------------------------------------------------------

_JSON_KW = dict(sort_keys=True, ensure_ascii=False, separators=(",", ":"))


def canonical_line(record: Dict[str, Any]) -> str:
    """Canonical, framing-independent text for one closed-call record."""
    return json.dumps(record, **_JSON_KW)


class DigestAccumulator:
    """Rolling SHA-256 over canonical closed-call lines, in commit order.

    Commit order is determined by the byte stream (the order in which
    ``end`` frames complete), not by how the stream is chunked, so the digest
    is invariant under arbitrary re-chunking.
    """

    __slots__ = ("_h", "count")

    def __init__(self) -> None:
        self._h = hashlib.sha256()
        self.count = 0

    def add(self, record: Dict[str, Any]) -> None:
        self._h.update(canonical_line(record).encode("utf-8"))
        self._h.update(b"\n")
        self.count += 1

    def hexdigest(self) -> str:
        return self._h.hexdigest()


# ---------------------------------------------------------------------------
# Assembler
# ---------------------------------------------------------------------------


class _Pending:
    """Mutable per-call scratch while a call awaits its closing frame."""

    __slots__ = (
        "call_id",
        "batch_id",
        "sequence",
        "reagents",
        "inc",
        "inc_order",
        "last_purity",
        "started",
        "segments",
    )

    def __init__(self, call_id: str) -> None:
        self.call_id = call_id
        self.batch_id: Optional[str] = None
        self.sequence: Optional[str] = None
        self.reagents: List[str] = []
        self.inc: "OrderedDict[Any, List[Any]]" = OrderedDict()
        self.inc_order: List[Any] = []
        self.last_purity: Any = None
        self.started = False
        self.segments = 0


class CallAssembler:
    """Turn a stream of parsed receipt objects into closed-call records.

    Parameters
    ----------
    committed_ids:
        Idempotency watermark.  Calls in this set have already been committed
        in a previous connection epoch and are skipped entirely on replay.
    pending_capacity:
        ``None`` for the plan-A style unbounded dictionary; an integer for the
        plan-B fixed-capacity FIFO pending-closure table.  When the table over
        flows, the oldest pending call is evicted into the *isolated* ledger
        (never into the closed stream), giving a deterministic memory ceiling.
    on_closed:
        Callback invoked with each freshly closed record.
    retain_isolated:
        When true, keep compact (purity-free) descriptions of isolated calls
        for inspection.
    """

    def __init__(
        self,
        committed_ids: Optional[Iterable[str]] = None,
        pending_capacity: Optional[int] = None,
        on_closed=None,
        retain_isolated: bool = False,
    ) -> None:
        self.watermark: Set[str] = set(committed_ids or ())
        self.finalized: Set[str] = set(self.watermark)
        self.pending: "OrderedDict[str, _Pending]" = OrderedDict()
        self.pending_capacity = pending_capacity
        self.on_closed = on_closed
        self.retain_isolated = retain_isolated

        self.isolated: List[Dict[str, Any]] = []
        self.closed_ids: Set[str] = set()

        self.counts = {
            "objects": 0,
            "start": 0,
            "increment": 0,
            "end": 0,
            "abort": 0,
            "unknown_phase": 0,
            "invalid": 0,
            "duplicate_skipped": 0,
            "closed": 0,
            "aborted": 0,
            "orphan": 0,
            "evicted": 0,
        }

    # -- lifecycle --------------------------------------------------------

    def finish(self) -> None:
        """Finalise the epoch: every still-pending call is an orphan."""
        for cid, p in self.pending.items():
            self.finalized.add(cid)
            self.counts["orphan"] += 1
            self._isolate(cid, "orphan", p)
        self.pending.clear()

    # -- ingest -----------------------------------------------------------

    def on_object(self, obj: Any) -> None:
        self.counts["objects"] += 1
        if not isinstance(obj, dict):
            self.counts["invalid"] += 1
            return
        cid = obj.get("call_id")
        if cid is None:
            self.counts["invalid"] += 1
            return
        cid = str(cid)
        # Already committed (replayed frame) or already finalised in this
        # epoch (duplicate trailing frame): idempotent drop.
        if cid in self.finalized:
            self.counts["duplicate_skipped"] += 1
            return

        phase = obj.get("phase")
        if phase == "start":
            self.counts["start"] += 1
            p = self._get_or_create(cid)
            p.started = True
            p.segments += 1
            if obj.get("batch_id") is not None:
                p.batch_id = obj.get("batch_id")
            if obj.get("sequence") is not None:
                p.sequence = obj.get("sequence")
            if obj.get("reagents") is not None:
                raw = obj.get("reagents")
                p.reagents = [str(r) for r in raw] if isinstance(raw, list) else [str(raw)]

        elif phase == "increment":
            self.counts["increment"] += 1
            p = self._get_or_create(cid)
            p.segments += 1
            step = obj.get("step")
            purity = obj.get("purity")
            key = step if step is not None else ("idx", len(p.inc_order))
            if key in p.inc:
                p.inc[key][1] = purity  # dedupe / last-wins by step
            else:
                p.inc[key] = [step, purity]
                p.inc_order.append(key)
            p.last_purity = purity

        elif phase == "end":
            self.counts["end"] += 1
            p = self.pending.pop(cid, None)
            if p is None:
                p = _Pending(cid)
            p.segments += 1
            self._commit(cid, p, obj)

        elif phase == "abort":
            self.counts["abort"] += 1
            p = self.pending.pop(cid, None)
            self.finalized.add(cid)
            self.counts["aborted"] += 1
            self._isolate(cid, "abort", p)

        else:
            self.counts["unknown_phase"] += 1

    # -- internals --------------------------------------------------------

    def _get_or_create(self, cid: str) -> _Pending:
        p = self.pending.get(cid)
        if p is not None:
            return p
        p = _Pending(cid)
        self.pending[cid] = p
        cap = self.pending_capacity
        if cap is not None and len(self.pending) > cap:
            old_cid, old_p = self.pending.popitem(last=False)
            self.finalized.add(old_cid)
            self.counts["evicted"] += 1
            self._isolate(old_cid, "overflow_evict", old_p)
        return p

    def _commit(self, cid: str, p: _Pending, end_obj: Dict[str, Any]) -> None:
        final_purity = end_obj.get("final_purity")
        if final_purity is None:
            final_purity = p.last_purity
        record: Dict[str, Any] = {
            "call_id": cid,
            "batch_id": end_obj.get("batch_id", p.batch_id),
            "sequence": end_obj.get("sequence", p.sequence),
            "reagents": end_obj.get("reagents", p.reagents),
            "increments": [
                {"step": p.inc[k][0], "purity": p.inc[k][1]} for k in p.inc_order
            ],
            "final_purity": final_purity,
            "close": "end",
        }
        if record["reagents"] is None:
            record["reagents"] = []
        self.finalized.add(cid)
        self.watermark.add(cid)
        self.closed_ids.add(cid)
        self.counts["closed"] += 1
        if self.on_closed is not None:
            self.on_closed(record)

    def _isolate(self, cid: str, reason: str, p: Optional[_Pending]) -> None:
        if not self.retain_isolated:
            return
        self.isolated.append(
            {
                "call_id": cid,
                "reason": reason,
                # Deliberately purity-free: half-baked quality metrics must
                # never leak downstream.
                "started": bool(p.started) if p is not None else False,
                "increments": len(p.inc_order) if p is not None else 0,
                "segments": p.segments if p is not None else 0,
            }
        )


# ---------------------------------------------------------------------------
# One-shot reference reduction
# ---------------------------------------------------------------------------


def iter_json_values(text: str) -> Iterator[Any]:
    """Yield concatenated top-level JSON values from one decoded text blob."""
    dec = json.JSONDecoder()
    i = 0
    n = len(text)
    while i < n:
        while i < n and text[i] in " \t\r\n":
            i += 1
        if i >= n:
            break
        obj, end = dec.raw_decode(text, i)
        yield obj
        i = end


def reduce_stream(
    stream: Any,
    retain_closed: bool = True,
    retain_isolated: bool = True,
) -> Dict[str, Any]:
    """One-shot baseline reduction of a fully loaded receipt stream.

    Returns a dict with ``digest``, ``records``, ``isolated``, ``counts`` and
    ``closed_ids``.  Used as the ground truth the streaming engines must match.
    """
    if isinstance(stream, bytes):
        text = stream.decode("utf-8")
    else:
        text = stream
    records: List[Dict[str, Any]] = []
    acc = DigestAccumulator()

    def _on_closed(rec: Dict[str, Any]) -> None:
        acc.add(rec)
        if retain_closed:
            records.append(rec)

    asm = CallAssembler(
        committed_ids=None,
        pending_capacity=None,
        on_closed=_on_closed,
        retain_isolated=retain_isolated,
    )
    for obj in iter_json_values(text):
        asm.on_object(obj)
    asm.finish()
    return {
        "digest": acc.hexdigest(),
        "records": records,
        "isolated": asm.isolated,
        "counts": dict(asm.counts),
        "closed_ids": set(asm.closed_ids),
    }
