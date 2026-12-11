"""Deterministic synthetic receipt-stream generator.

Produces one continuous connection carrying interleaved synthesis calls, each
segmented into ``start`` / several ``increment`` / ``end``-or-``abort`` frames.
Reagent names embed Chinese text and formula descriptions with escaped quotes
and braces *inside* JSON strings, which is exactly what naive right-brace
splitting corrupts.

The generator returns ``(text, meta)``.  ``meta`` records which calls are
closed vs orphaned/aborted and the expected final purity, so tests can check
isolation and downstream purity gating without trusting the engine.
"""

from __future__ import annotations

import json
from typing import Any, Dict, List, Tuple

_CHINESE_REAGENTS = [
    "无水乙腈", "三乙胺", "碘甲烷", "四氢呋喃", "二甲基甲酰胺",
    "醋酸酐", "吡啶", "三氟乙酸", "乙二胺", "亚磷酸三乙酯",
]

_FORMULA_FRAGMENTS = [
    '分子式 {C:H:O} 比例 "1:2:1"',
    '试剂批号 "LOT-{A\\"b\\"}"',
    '配比 {"v/v": "1:3"} 溶剂',
    '结构 {N(C2H5)3} 描述 "含\\"引号\\""',
]


def _formula(rng, i: int) -> str:
    frag = _FORMULA_FRAGMENTS[i % len(_FORMULA_FRAGMENTS)]
    reg = _CHINESE_REAGENTS[(i + 3) % len(_CHINESE_REAGENTS)]
    return f"{reg}: {frag}"


def make_call(
    rng,
    idx: int,
    n_inc: int = 3,
    close: str = "end",
    purity: float = 0.97,
) -> Tuple[List[Dict[str, Any]], Dict[str, Any]]:
    """Build the ordered frame list for one synthesis call plus its metadata."""
    call_id = f"CALL-{idx:05d}"
    batch_id = f"BATCH-{idx // 2:04d}"
    seq = f"ACGT-{idx:04d}"
    reagents = [_formula(rng, idx + k) for k in range(2)]
    frames: List[Dict[str, Any]] = []
    frames.append(
        {
            "call_id": call_id,
            "phase": "start",
            "batch_id": batch_id,
            "sequence": seq,
            "reagents": reagents,
        }
    )
    inc_purities = []
    for s in range(n_inc):
        p = round(purity - 0.02 * (n_inc - 1 - s) + rng.uniform(-0.002, 0.002), 4)
        p = min(max(p, 0.0), 1.0)
        inc_purities.append(p)
        # Alternate brace-bearing formula notes with plain Chinese-only notes.
        # The brace-free ones are exactly what the legacy right-brace splitter
        # can still parse and thus eagerly leak; the brace-bearing ones tear.
        note = _formula(rng, idx + s) if s % 2 == 0 else f"质检试剂 {_CHINESE_REAGENTS[(idx + s) % len(_CHINESE_REAGENTS)]}"
        frames.append(
            {
                "call_id": call_id,
                "phase": "increment",
                "step": s,
                "purity": p,
                "note": note,
            }
        )
    meta: Dict[str, Any] = {
        "call_id": call_id,
        "batch_id": batch_id,
        "kind": close,
        "final_purity": purity if close == "end" else None,
    }
    if close == "end":
        frames.append(
            {
                "call_id": call_id,
                "phase": "end",
                "batch_id": batch_id,
                "sequence": seq,
                "final_purity": purity,
            }
        )
    elif close == "abort":
        frames.append(
            {
                "call_id": call_id,
                "phase": "abort",
                "reason": "气泡中止",
            }
        )
    elif close == "orphan":
        # No closing frame at all.
        pass
    else:
        raise ValueError(close)
    return frames, meta


def interleave(
    rng, per_call_frames: List[List[Dict[str, Any]]], window: int = 64
) -> List[Dict[str, Any]]:
    """Emit frames through a bounded sliding window of concurrent calls.

    A real continuous connection only has a bounded number of synthesis calls
    advancing at once (``window``).  Calls enter the window, their frames are
    delivered a segment at a time while interleaving with the other open
    calls, then the call leaves once its last frame is emitted.

    Closed and aborted calls finish emission and leave.  Orphan calls also
    finish emission (they simply have no closing frame) and leave the window,
    but remain *pending* inside the consumer forever -- so they accumulate and
    are the oldest pending entries.  This is what lets the plan-B FIFO pending
    table evict orphans (never still-progressing legitimate calls).
    """
    out: List[Dict[str, Any]] = []
    n = len(per_call_frames)
    positions = [0] * n
    active = set()
    next_new = 0

    def activate() -> None:
        nonlocal next_new
        while len(active) < window and next_new < n:
            active.add(next_new)
            next_new += 1

    activate()
    while active:
        ci = rng.choice(tuple(active))
        out.append(per_call_frames[ci][positions[ci]])
        positions[ci] += 1
        if positions[ci] >= len(per_call_frames[ci]):
            active.discard(ci)
            activate()
    return out


def serialize(frames: List[Dict[str, Any]]) -> str:
    """Concatenate objects as compact JSON (one after another, no separators)."""
    return "".join(
        json.dumps(f, ensure_ascii=False, separators=(",", ":")) for f in frames
    )


def build_stream(
    n_closed: int = 9000,
    n_orphan: int = 1500,
    n_abort: int = 0,
    seed: int = 1234,
    drop_purity_batches: int = 0,
) -> Tuple[str, Dict[str, Any]]:
    """Build a full scenario stream.

    Returns ``(text, meta)`` where ``meta`` has ``closed``/``orphan``/``abort``
    lists keyed by call id, plus ``record_kinds``.
    """
    import random

    rng = random.Random(seed)
    per_call: List[List[Dict[str, Any]]] = []
    closed_meta: List[Dict[str, Any]] = []
    orphan_meta: List[Dict[str, Any]] = []
    abort_meta: List[Dict[str, Any]] = []

    total = n_closed + n_orphan + n_abort
    # Assign which indices are orphan/abort up front, then shuffle order.
    kinds = ["closed"] * n_closed + ["orphan"] * n_orphan + ["abort"] * n_abort
    rng.shuffle(kinds)

    low_batches = set(range(drop_purity_batches))

    for i, kind in enumerate(kinds):
        n_inc = rng.randint(2, 5)
        # Occasionally give a call below-threshold purity.
        if kind == "closed":
            if (i // 2) in low_batches:
                purity = 0.71
            else:
                purity = 0.97
            frames, m = make_call(rng, i, n_inc, close="end", purity=purity)
            closed_meta.append(m)
        elif kind == "orphan":
            frames, m = make_call(rng, i, n_inc, close="orphan", purity=0.0)
            orphan_meta.append(m)
        else:
            frames, m = make_call(rng, i, n_inc, close="abort", purity=0.0)
            abort_meta.append(m)
        per_call.append(frames)

    frames_all = interleave(rng, per_call)
    text = serialize(frames_all)
    meta = {
        "closed": {m["call_id"]: m for m in closed_meta},
        "orphan": {m["call_id"]: m for m in orphan_meta},
        "abort": {m["call_id"]: m for m in abort_meta},
        "n_closed": n_closed,
        "n_orphan": n_orphan,
        "n_abort": n_abort,
        "objects": len(frames_all),
        "bytes": len(text.encode("utf-8")),
    }
    return text, meta


def chunk_bytes(data: bytes, sizes: List[int]) -> List[bytes]:
    """Split ``data`` into chunks of the given sizes (cycled); empty allowed."""
    out: List[bytes] = []
    i = 0
    k = 0
    n = len(data)
    while i < n:
        sz = sizes[k % len(sizes)]
        k += 1
        if sz == 0:
            out.append(b"")
            continue
        out.append(data[i:i + sz])
        i += sz
    if not out:
        out.append(b"")
    return out
