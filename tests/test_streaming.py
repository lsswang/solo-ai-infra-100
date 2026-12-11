"""Exam 1: streaming multi-fragment consumption correctness.

Covers empty fragments, byte-at-a-time pushes, >300 single-cut splittings,
zero leakage of unclosed/aborted orphans, and disconnect-replay idempotency --
and reproduces the legacy failure (right-brace tearing + eager increment
leakage) to prove the modern engines do not regress to it.
"""

import random

import pytest

from synth.engine import ReceiptEngine, feed_chunks
from synth.legacy import legacy_collect, legacy_release_candidates
from synth.model import reduce_stream
from synth.workload import build_stream, chunk_bytes


@pytest.fixture(scope="module")
def scenario():
    text, meta = build_stream(n_closed=60, n_orphan=20, n_abort=10, seed=20260101)
    base = reduce_stream(text)
    return text, meta, base


def _run(chunks, plan, **kw):
    kw.setdefault("retain_closed", False)
    return feed_chunks(chunks, plan=plan, **kw)


@pytest.mark.parametrize("plan", ["A", "B"])
def test_empty_and_byte_at_a_time(scenario, plan):
    text, meta, base = scenario
    data = text.encode("utf-8")
    # empty stream
    r0 = _run([], plan)
    assert r0["count"] == 0
    assert r0["counts"]["closed"] == 0
    # byte-at-a-time, with interspersed empty fragments
    chunks = []
    for i in range(len(data)):
        if i % 3 == 0:
            chunks.append(b"")
        chunks.append(data[i:i + 1])
    r = _run(chunks, plan)
    assert r["digest"] == base["digest"]
    assert r["count"] == len(base["records"]) == meta["n_closed"]


@pytest.mark.parametrize("plan", ["A", "B"])
def test_more_than_300_single_cuts(scenario, plan):
    """Slice the stream at >300 distinct single cut points, all at once."""
    text, meta, base = scenario
    data = text.encode("utf-8")
    n = len(data)
    assert n > 600  # ensure we can cut in many distinct places
    rng = random.Random(99)
    # Pick 350 distinct cut positions, some landing inside multibyte chars,
    # escaped quotes, and Chinese reagent names.
    cuts = sorted(rng.sample(range(1, n), min(350, n - 1)))
    chunks = []
    prev = 0
    for c in cuts:
        chunks.append(data[prev:c])
        prev = c
    chunks.append(data[prev:])
    r = _run(chunks, plan)
    assert r["digest"] == base["digest"]
    assert r["count"] == meta["n_closed"]


@pytest.mark.parametrize("plan", ["A", "B"])
def test_cuts_inside_multibyte_and_escapes(scenario, plan):
    """Cut every multi-byte Chinese char and escaped quote in half."""
    text, meta, base = scenario
    data = text.encode("utf-8")
    chunks = []
    i = 0
    n = len(data)
    while i < n:
        # Deliberately hand one byte at a time so every multi-byte Chinese
        # char and every escaped quote is necessarily split at arbitrary
        # internal boundaries.
        chunks.append(data[i:i + 1])
        i += 1
    # Reassemble correctness: our chunking must preserve the byte stream.
    assert b"".join(chunks) == data
    r = _run(chunks, plan)
    assert r["digest"] == base["digest"]


@pytest.mark.parametrize("plan", ["A", "B"])
def test_no_orphan_or_abort_leaks(scenario, plan):
    text, meta, base = scenario
    r = _run([text.encode("utf-8")], plan)
    assert r["counts"]["orphan"] == meta["n_orphan"]
    assert r["counts"]["aborted"] == meta["n_abort"]
    # Closed ids are exactly the end-frame calls; no orphan/abort ids present.
    closed_ids = r["closed_ids"]
    assert closed_ids == set(meta["closed"].keys())
    assert not (closed_ids & set(meta["orphan"].keys()))
    assert not (closed_ids & set(meta["abort"].keys()))
    # No half-baked purity leaks into closed count.
    assert r["count"] == meta["n_closed"]


@pytest.mark.parametrize("plan", ["A", "B"])
def test_isolated_ledger_is_purity_free(scenario, plan):
    text, meta, base = scenario
    r = feed_chunks([text.encode("utf-8")], plan=plan, retain_isolated=True)
    iso_ids = {x["call_id"] for x in r["isolated"]}
    assert set(meta["orphan"].keys()) <= iso_ids
    assert set(meta["abort"].keys()) <= iso_ids
    for item in r["isolated"]:
        assert "purity" not in item and "final_purity" not in item


@pytest.mark.parametrize("plan", ["A", "B"])
def test_disconnect_replay_idempotent(scenario, plan):
    """Replaying an already-committed call must not double-count."""
    text, meta, base = scenario
    data = text.encode("utf-8")
    first = _run([data], plan)
    closed_ids = first["closed_ids"]
    # Second epoch: pass watermark of committed ids, replay the whole stream.
    replay = feed_chunks([data], plan=plan, committed_ids=closed_ids)
    # All closed calls were dropped idempotently; no new closed records.
    assert replay["count"] == 0
    assert replay["counts"]["duplicate_skipped"] > 0
    # Orphans/aborts from replay are still isolated, not closed.
    assert replay["closed_ids"] == set()


@pytest.mark.parametrize("plan", ["A", "B"])
def test_replay_only_half_then_watermark(scenario, plan):
    """Split stream: first half commits, reconnect replays second half."""
    text, meta, base = scenario
    data = text.encode("utf-8")
    mid = len(data) // 2
    eng = ReceiptEngine(plan=plan)
    eng.feed(data[:mid])
    eng.feed(data[mid:])
    r1 = eng.finish()
    # A fresh connection replays the *whole* stream after the commit watermark.
    r2 = feed_chunks([data], plan=plan, committed_ids=r1["closed_ids"])
    assert r2["count"] == 0
    assert r2["closed_ids"] == set()


@pytest.mark.parametrize("plan", ["A", "B"])
def test_plans_digest_identical(scenario, plan):
    text, meta, base = scenario
    data = text.encode("utf-8")
    a = _run(chunk_bytes(data, [3, 0, 17, 1, 4096]), "A", retain_closed=True)
    b = _run(chunk_bytes(data, [3, 0, 17, 1, 4096]), "B", retain_closed=True)
    assert a["digest"] == b["digest"] == base["digest"]
    assert a["records"] == b["records"]


def test_legacy_bug_reproduced(scenario):
    """The legacy right-brace splitter tears objects and leaks orphans."""
    text, meta, base = scenario
    lc = legacy_collect(text)
    # Objects with braces inside strings get torn.
    assert lc["torn"] > 0
    leaked = set(lc["leaked"])
    orphan_abort = set(meta["orphan"]) | set(meta["abort"])
    # Legacy leaks some unclosed/aborted calls downstream (the historical bug).
    assert leaked & orphan_abort, "legacy path should leak half-closed calls"
    # Modern engines leak none of these.
    r = _run([text.encode("utf-8")], "A")
    assert not (set(r["closed_ids"]) & orphan_abort)


def test_legacy_tears_brace_inside_string():
    """Direct minimal proof: a '}' inside a formula string shatters naive split."""
    import json

    obj = {
        "call_id": "X",
        "phase": "increment",
        "step": 0,
        "purity": 0.9,
        "note": '配比 {"v/v": "1:3"} 溶剂',
    }
    raw = json.dumps(obj, ensure_ascii=False)
    lc = legacy_collect(raw)
    # Torn because the embedded '}' truncates the object.
    assert lc["torn"] >= 1
    # Correct engine parses it whole.
    base = reduce_stream(raw)
    r = _run([raw.encode("utf-8")], "A", retain_closed=True)
    # No end frame -> orphan; but the object itself was parsed completely,
    # evidenced by the isolated ledger carrying the increment count.
    assert r["counts"]["orphan"] == 1
    iso = feed_chunks([raw.encode("utf-8")], "A", retain_isolated=True)["isolated"]
    assert iso[0]["increments"] == 1
