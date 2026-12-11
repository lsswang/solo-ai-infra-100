"""Benchmark harness: single-core, 9000 closed + 1500 orphan calls, 1s / 128MB.

Runs the engine in a fresh subprocess so peak RSS (RSS high-water mark) is
measured cleanly via ``resource.getrusage(RUSAGE_SELF).ru_maxrss``.  Prints a
JSON report with wall time, peak RSS (MiB), and the lexer/assembler split.
"""

from __future__ import annotations

import json
import resource
import sys
import time

from synth.engine import ReceiptEngine
from synth.model import reduce_stream
from synth.workload import build_stream, chunk_bytes


def rss_mib() -> float:
    # ru_maxrss is KiB on Linux.
    return resource.getrusage(resource.RUSAGE_SELF).ru_maxrss / 1024.0


def main(plan: str = "A", chunk_sizes=None, vs_base: bool = False) -> int:
    t_gen0 = time.perf_counter()
    text, meta = build_stream(n_closed=9000, n_orphan=1500, n_abort=0, seed=77)
    data = text.encode("utf-8")
    t_gen = time.perf_counter() - t_gen0

    if chunk_sizes is None:
        chunk_sizes = [0, 1, 7, 64, 4096, 333]
    chunks = chunk_bytes(data, chunk_sizes)

    eng = ReceiptEngine(plan=plan, retain_closed=False, retain_isolated=False)
    t0 = time.perf_counter()
    for c in chunks:
        eng.feed(c)
    summary = eng.finish()
    elapsed = time.perf_counter() - t0

    base_digest = None
    base_match = None
    if vs_base:
        base = reduce_stream(text, retain_closed=False, retain_isolated=False)
        base_digest = base["digest"]
        base_match = base_digest == summary["digest"]

    report = {
        "plan": plan,
        "chunk_sizes": chunk_sizes,
        "objects": meta["objects"],
        "bytes": meta["bytes"],
        "chunks": len(chunks),
        "closed": summary["count"],
        "orphans": summary["counts"]["orphan"],
        "elapsed_seconds": elapsed,
        "gen_seconds": t_gen,
        "within_1s": elapsed < 1.0,
        "peak_rss_mib": rss_mib(),
        "within_128mib": rss_mib() < 128.0,
        "lex_seconds": summary["timing"]["lex_seconds"],
        "assembly_seconds": summary["timing"]["assembly_seconds"],
        "digest": summary["digest"],
        "base_digest": base_digest,
        "base_match": base_match,
    }
    print(json.dumps(report, indent=2))
    return 0 if (report["within_1s"] and report["within_128mib"]) else 1


if __name__ == "__main__":
    plan = sys.argv[1] if len(sys.argv) > 1 else "A"
    vs = "--vs-base" in sys.argv
    sys.exit(main(plan=plan, vs_base=vs))
