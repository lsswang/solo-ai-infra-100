"""End-to-end: streaming engine -> release console.

The upstream streaming engine emits only closed-call records; the release
console consumes them.  Orphan/abort calls never reach the console, so no
half-baked purity can influence a release decision.  A batch that first closes
at good purity approves; when a later closed snapshot drops below threshold
the conclusion flips to reject.
"""

import pytest

from synth.engine import ReceiptEngine
from synth.legacy import legacy_release_candidates
from synth.release import APPROVED, REJECTED, ReleaseConsole
from synth.workload import build_stream, chunk_bytes


@pytest.fixture()
def console(tmp_path):
    con = ReleaseConsole(str(tmp_path / "e2e.db"))
    yield con
    con.close()


def test_engine_feeds_console_closed_only(console):
    text, meta = build_stream(n_closed=40, n_orphan=15, n_abort=5, seed=4242)
    data = text.encode("utf-8")
    received = []

    eng = ReceiptEngine(plan="B", on_closed=received.append)
    for c in chunk_bytes(data, [0, 1, 3, 997, 1]):
        eng.feed(c)
    summary = eng.finish()

    assert len(received) == meta["n_closed"]
    # Every record handed to the console is a genuinely closed call.
    closed_ids = set(meta["closed"].keys())
    for rec in received:
        assert rec["close"] == "end"
        assert rec["call_id"] in closed_ids
        console.ingest_closed_record(rec)

    # Orphans and aborts present nowhere in console snapshots.
    all_batches = {
        r["batch_id"] for r in console.conn.execute("SELECT batch_id FROM snapshots")
    }
    leak_ids = set(meta["orphan"]) | set(meta["abort"])
    assert not (all_batches & set(meta["orphan"]))
    # (Orphan/abort metadata is call-keyed; their batches may coincide by
    # index but must never carry a snapshot sourced from a non-closed call.)
    srcs = {
        r["source_call_id"]
        for r in console.conn.execute("SELECT source_call_id FROM snapshots")
    }
    assert not (srcs & leak_ids)


def test_purity_flip_end_to_end(console):
    # Two closed calls for the same batch: first good, second low.
    good = {"call_id": "C-good", "batch_id": "B-X", "final_purity": 0.96, "close": "end"}
    low = {"call_id": "C-low", "batch_id": "B-X", "final_purity": 0.65, "close": "end"}
    console.ingest_closed_record(good)
    d1 = console.decide("B-X")
    assert d1["decision"] == APPROVED
    console.ingest_closed_record(low)
    d2 = console.decide("B-X")
    assert d2["decision"] == REJECTED
    # Old receipt still reads approval; new reads rejection.
    r1 = console.get_receipt(d1["receipt_no"])
    r2 = console.get_receipt(d2["receipt_no"])
    assert r1["content"]["decision"] == APPROVED
    assert r2["content"]["decision"] == REJECTED


def test_legacy_would_leak_but_engine_does_not(console):
    text, meta = build_stream(n_closed=12, n_orphan=8, n_abort=3, seed=909)
    leaked = legacy_release_candidates(text)
    orphan_abort = set(meta["orphan"]) | set(meta["abort"])
    assert leaked & orphan_abort  # legacy leaks

    eng = ReceiptEngine(plan="A")
    eng.feed(text.encode("utf-8"))
    s = eng.finish()
    assert not (leaked & orphan_abort & s["closed_ids"])
    assert s["closed_ids"] == set(meta["closed"].keys())
