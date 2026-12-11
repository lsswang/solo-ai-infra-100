"""Command-line demo / harness for the streaming engine and release console.

Usage examples::

    python -m synth.cli consume --plan B --n-closed 9000 --n-orphan 1500
    python -m synth.cli bench  --plan A
    python -m synth.cli legacy-demo
    python -m synth.cli release-demo --db /tmp/release.db

The ``consume`` command generates a scenario, streams it through both engines,
verifies they agree with the one-shot baseline, and reports isolation counts.
"""

from __future__ import annotations

import argparse
import json
import sys
import time

from .engine import ReceiptEngine
from .legacy import legacy_collect, legacy_release_candidates
from .model import reduce_stream
from .release import ReleaseConsole
from .workload import build_stream, chunk_bytes


def _chunks(text: str) -> list:
    data = text.encode("utf-8")
    return chunk_bytes(data, [0, 1, 7, 37, 4096, 1, 233])


def cmd_consume(args) -> int:
    text, meta = build_stream(
        n_closed=args.n_closed, n_orphan=args.n_orphan, n_abort=args.n_abort,
        seed=args.seed,
    )
    chars = _chunks(text)
    base = reduce_stream(text, retain_closed=False, retain_isolated=False)
    out = {"objects": meta["objects"], "bytes": meta["bytes"], "baseline": base["digest"]}
    ok = True
    for plan in ("A", "B"):
        t0 = time.perf_counter()
        eng = ReceiptEngine(plan=plan, pending_capacity=args.pending_capacity)
        for c in chars:
            eng.feed(c)
        s = eng.finish()
        dt = time.perf_counter() - t0
        match = s["digest"] == base["digest"]
        ok = ok and match and s["count"] == meta["n_closed"]
        out[plan] = {
            "closed": s["count"],
            "orphans": s["counts"]["orphan"],
            "aborted": s["counts"]["aborted"],
            "digest_match": match,
            "seconds": round(dt, 4),
            "lex_seconds": round(s["timing"]["lex_seconds"], 4),
            "assembly_seconds": round(s["timing"]["assembly_seconds"], 4),
        }
    print(json.dumps(out, indent=2, ensure_ascii=False))
    return 0 if ok else 1


def cmd_bench(args) -> int:
    text, meta = build_stream(n_closed=args.n_closed, n_orphan=args.n_orphan, seed=77)
    data = text.encode("utf-8")
    chars = chunk_bytes(data, [0, 1, 7, 64, 4096, 333])
    eng = ReceiptEngine(plan=args.plan)
    t0 = time.perf_counter()
    for c in chars:
        eng.feed(c)
    s = eng.finish()
    dt = time.perf_counter() - t0
    print(json.dumps({
        "plan": args.plan,
        "closed": s["count"],
        "orphans": s["counts"]["orphan"],
        "seconds": round(dt, 4),
        "lex_seconds": round(s["timing"]["lex_seconds"], 4),
        "assembly_seconds": round(s["timing"]["assembly_seconds"], 4),
        "digest": s["digest"],
    }, indent=2))
    return 0


def cmd_legacy_demo(args) -> int:
    text, meta = build_stream(n_closed=12, n_orphan=8, n_abort=3, seed=args.seed)
    lc = legacy_collect(text)
    leaked = set(lc["leaked"])
    orphan_abort = set(meta["orphan"]) | set(meta["abort"])
    print(json.dumps({
        "legacy_torn_fragments": lc["torn"],
        "legacy_leaked_calls": len(leaked),
        "legacy_leaked_orphans_or_aborts": len(leaked & orphan_abort),
        "expected_closed": meta["n_closed"],
    }, indent=2, ensure_ascii=False))
    return 0


def cmd_release_demo(args) -> int:
    con = ReleaseConsole(args.db)
    b = "BATCH-DEMO"
    con.put_snapshot(b, 0.96, source_call_id="CALL-good")
    d1 = con.decide(b, group_id="FD-A")
    con.put_snapshot(b, 0.71, source_call_id="CALL-low")
    d2 = con.decide(b, group_id="FD-A")
    row1 = con.get_receipt(d1["receipt_no"])
    row2 = con.get_receipt(d2["receipt_no"])
    print(json.dumps({
        "first": {"receipt": d1["receipt_no"], "decision": d1["decision"]},
        "after_low_snapshot": {"receipt": d2["receipt_no"], "decision": d2["decision"]},
        "first_receipt_readback": {"decision": row1["content"]["decision"],
                                   "digest_ok": row1["digest_ok"]},
    }, indent=2, ensure_ascii=False))
    con.close()
    return 0


def main(argv=None) -> int:
    p = argparse.ArgumentParser(prog="synth")
    sub = p.add_subparsers(dest="cmd", required=True)

    c = sub.add_parser("consume")
    c.add_argument("--plan", default="B", choices=["A", "B"])
    c.add_argument("--n-closed", type=int, default=9000)
    c.add_argument("--n-orphan", type=int, default=1500)
    c.add_argument("--n-abort", type=int, default=0)
    c.add_argument("--pending-capacity", type=int, default=None)
    c.add_argument("--seed", type=int, default=77)
    c.set_defaults(func=cmd_consume)

    b = sub.add_parser("bench")
    b.add_argument("--plan", default="A", choices=["A", "B"])
    b.add_argument("--n-closed", type=int, default=9000)
    b.add_argument("--n-orphan", type=int, default=1500)
    b.set_defaults(func=cmd_bench)

    l = sub.add_parser("legacy-demo")
    l.add_argument("--seed", type=int, default=909)
    l.set_defaults(func=cmd_legacy_demo)

    r = sub.add_parser("release-demo")
    r.add_argument("--db", default=":memory:")
    r.set_defaults(func=cmd_release_demo)

    args = p.parse_args(argv)
    return args.func(args)


if __name__ == "__main__":
    sys.exit(main())
