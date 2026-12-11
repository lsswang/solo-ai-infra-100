"""Exam 3: single-core performance red line + memory ceiling + timing split.

* 9000 closed + 1500 orphan calls consumed in < 1s on one core.
* Peak RSS < 128 MiB.
* Lexer vs call-assembly timing broken out.
* Both plans produce identical digests on the full scenario.
* Plan B's fixed FIFO pending table holds a deterministic memory ceiling
  under an orphan flood, while still matching closed-call digests.

The heavy run executes in a fresh subprocess so peak RSS is measured cleanly
by the OS high-water mark (ru_maxrss) and not perturbed by pytest state.
"""

import json
import os
import subprocess
import sys
import textwrap

import pytest

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))

PERF_SCRIPT = textwrap.dedent(
    """
    import json, resource, sys, time
    sys.path.insert(0, {root!r})
    from synth.engine import ReceiptEngine
    from synth.workload import build_stream, chunk_bytes
    from synth.model import reduce_stream

    plan = sys.argv[1]
    text, meta = build_stream(n_closed=9000, n_orphan=1500, n_abort=0, seed=77)
    data = text.encode("utf-8")
    chunks = chunk_bytes(data, [0, 1, 7, 64, 4096, 333])
    eng = ReceiptEngine(plan=plan)
    t0 = time.perf_counter()
    for c in chunks:
        eng.feed(c)
    s = eng.finish()
    elapsed = time.perf_counter() - t0
    # Baseline digest (computed after timing so it isn't counted).
    base = reduce_stream(text, retain_closed=False, retain_isolated=False)["digest"]
    rep = {{
        "plan": plan,
        "closed": s["count"],
        "orphans": s["counts"]["orphan"],
        "elapsed_seconds": elapsed,
        "peak_rss_mib": resource.getrusage(resource.RUSAGE_SELF).ru_maxrss / 1024.0,
        "lex_seconds": s["timing"]["lex_seconds"],
        "assembly_seconds": s["timing"]["assembly_seconds"],
        "digest": s["digest"],
        "base_digest": base,
        "base_match": s["digest"] == base,
        "objects": meta["objects"],
        "bytes": meta["bytes"],
    }}
    print(json.dumps(rep))
    """
)


def run_perf(plan):
    script = PERF_SCRIPT.format(root=ROOT)
    out = subprocess.run(
        [sys.executable, "-c", script, plan],
        capture_output=True,
        text=True,
        cwd=ROOT,
        env={**os.environ, "PYTHONPATH": ROOT},
    )
    assert out.returncode == 0, out.stderr
    return json.loads(out.stdout.strip().splitlines()[-1])


@pytest.fixture(scope="module")
def perf_a():
    return run_perf("A")


@pytest.fixture(scope="module")
def perf_b():
    return run_perf("B")


@pytest.mark.parametrize("which", ["A", "B"])
def test_within_one_second_and_128mib(request, which):
    rep = request.getfixturevalue(f"perf_{which.lower()}")
    assert rep["objects"] >= 9000  # well over 9000 segments total
    assert rep["closed"] == 9000
    assert rep["orphans"] == 1500
    assert rep["elapsed_seconds"] < 1.0, rep
    assert rep["peak_rss_mib"] < 128.0, rep
    assert rep["base_match"], rep
    # Timing split is populated and sums to no more than wall time (plus tiny
    # measurement overlap).
    assert rep["lex_seconds"] > 0 and rep["assembly_seconds"] > 0
    assert rep["lex_seconds"] + rep["assembly_seconds"] <= rep["elapsed_seconds"] + 0.05


def test_plans_identical_digest(perf_a, perf_b):
    assert perf_a["digest"] == perf_b["digest"]
    assert perf_a["base_digest"] == perf_b["base_digest"]
    assert perf_a["closed"] == perf_b["closed"] == 9000
    assert perf_a["orphans"] == perf_b["orphans"] == 1500


def test_plan_b_memory_ceiling_under_orphan_flood():
    """Plan B's FIFO pending table caps memory even if orphans never close."""
    script = textwrap.dedent(
        f"""
        import json, resource, sys, time
        sys.path.insert(0, {ROOT!r})
        from synth.engine import ReceiptEngine

        # A flood of starts that never close, no real closed calls.
        n = 200000
        eng = ReceiptEngine(plan="B", pending_capacity=1024)
        frame = b'{{"call_id":"O-{{}}","phase":"start","batch_id":"B","reagents":["x"]}}'
        t0 = time.perf_counter()
        for i in range(n):
            eng.feed(frame.replace(b"{{}}", str(i).encode()))
        s = eng.finish()
        print(json.dumps({{
            "evicted": s["counts"]["evicted"],
            "orphans": s["counts"]["orphan"],
            "closed": s["counts"]["closed"],
            "pending_left": s["pending_left"],
            "peak_rss_mib": resource.getrusage(resource.RUSAGE_SELF).ru_maxrss/1024.0,
            "elapsed": time.perf_counter()-t0,
        }}))
        """
    )
    out = subprocess.run(
        [sys.executable, "-c", script],
        capture_output=True,
        text=True,
        cwd=ROOT,
        env={**os.environ, "PYTHONPATH": ROOT},
    )
    assert out.returncode == 0, out.stderr
    rep = json.loads(out.stdout.strip().splitlines()[-1])
    # Every flood call is isolated; none leak to the closed stream.
    assert rep["closed"] == 0
    # Evicted + final orphan count account for all flood calls.
    assert rep["evicted"] + rep["orphans"] == 200000
    assert rep["pending_left"] <= 1024
    # Deterministic low memory ceiling despite 200k open calls.
    assert rep["peak_rss_mib"] < 64.0, rep


def test_plan_b_orphan_flood_above_capacity_matches_closed_digest():
    """Orphan count far exceeding the FIFO table still yields identical
    closed-call digests, because eviction only touches never-closing orphans."""
    from synth.engine import feed_chunks
    from synth.model import reduce_stream
    from synth.workload import build_stream, chunk_bytes

    text, meta = build_stream(n_closed=9000, n_orphan=25000, n_abort=500, seed=88)
    data = text.encode("utf-8")
    base = reduce_stream(text, retain_closed=True, retain_isolated=False)
    good = feed_chunks(
        chunk_bytes(data, [0, 1, 7, 333, 4096]), plan="B", pending_capacity=1024
    )
    assert good["count"] == meta["n_closed"] == 9000
    assert good["counts"]["evicted"] > 0          # orphans were evicted
    assert good["digest"] == base["digest"]       # closed output unchanged
    assert good["closed_ids"] == set(base["closed_ids"])


def test_plan_b_evicted_call_cannot_be_resurrected():
    """A FIFO-evicted call is finalised: a later end frame must not close it."""
    from synth.engine import ReceiptEngine

    data = (
        b'{"call_id":"O1","phase":"start"}'
        b'{"call_id":"O2","phase":"start"}'
        # O1 is evicted when O2 overflows the cap=1 table.
        b'{"call_id":"O1","phase":"increment","step":0,"purity":0.5}'
        b'{"call_id":"O1","phase":"end","final_purity":0.8}'
    )
    eng = ReceiptEngine(plan="B", pending_capacity=1)
    for part in data.split(b"}"):
        if part:
            eng.feed(part + b"}")
    s = eng.finish()
    # O1 was evicted -> late frames are dropped; nothing leaks to closed.
    assert s["counts"]["closed"] == 0
    assert s["counts"]["evicted"] == 1
    assert s["closed_ids"] == set()
