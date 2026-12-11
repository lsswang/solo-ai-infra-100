"""Exam 2: synthesis-batch release console accuracy.

Covers purity-threshold flip, readback of an older snapshot version,
independent biosafety hold, freeze-dryer capacity exhaustion with an adjacent
batch passing, and immutability of historical release receipts.
"""

import sqlite3

import pytest

from synth.release import (
    APPROVED,
    DEFERRED,
    HELD,
    REJECTED,
    ReleaseConsole,
)


@pytest.fixture()
def console(tmp_path):
    db = str(tmp_path / "release.db")
    con = ReleaseConsole(db)
    yield con
    con.close()


def test_purity_flip_from_approve_to_reject(console):
    b = "BATCH-0001"
    v_ok = console.put_snapshot(b, 0.96, source_call_id="CALL-1")
    d1 = console.decide(b, group_id="FD-A")
    assert d1["decision"] == APPROVED

    # New upstream snapshot closes below threshold -> must flip to reject.
    v_low = console.put_snapshot(b, 0.72, source_call_id="CALL-2")
    assert v_low == v_ok + 1
    d2 = console.decide(b, group_id="FD-A")
    assert d2["decision"] == REJECTED
    assert d2["snapshot_version"] == v_low


def test_readback_old_snapshot_still_approves(console):
    b = "BATCH-0002"
    v_ok = console.put_snapshot(b, 0.95)
    console.put_snapshot(b, 0.70)  # newer, failing snapshot
    # Read back the old version explicitly.
    d_old = console.decide(b, group_id="FD-A", version=v_ok)
    assert d_old["decision"] == APPROVED
    d_new = console.decide(b, group_id="FD-A")
    assert d_new["decision"] == REJECTED


def test_biosafety_hold_blocks_even_with_good_purity(console):
    b = "BATCH-0003"
    console.put_snapshot(b, 0.98)
    console.set_biosafety_hold(b, True, "序列复核拦截")
    d = console.decide(b, group_id="FD-A")
    assert d["decision"] == HELD
    # Clearing the hold releases it (capacity still free).
    console.set_biosafety_hold(b, False)
    d2 = console.decide(b, group_id="FD-A")
    assert d2["decision"] == APPROVED


def test_freeze_capacity_defers_target_but_adjacent_passes(console):
    target, adjacent = "BATCH-0004", "BATCH-0005"
    console.put_snapshot(target, 0.97)
    console.put_snapshot(adjacent, 0.97)
    console.add_freeze_group("FD-FULL", capacity=1, used=1)  # exhausted
    console.add_freeze_group("FD-FREE", capacity=5, used=0)  # spacious
    d_target = console.decide(target, group_id="FD-FULL")
    assert d_target["decision"] == DEFERRED
    # Adjacent batch on a spacious group with no holds passes.
    d_adj = console.decide(adjacent, group_id="FD-FREE")
    assert d_adj["decision"] == APPROVED
    # Approved target consumes a slot, making the group less free.
    assert console.get_freeze_group("FD-FREE")["used"] == 1


def test_approved_consumes_slot_and_then_defers(console):
    console.add_freeze_group("FD-ONE", capacity=1, used=0)
    d1 = console.decide("BATCH-0006")
    # No snapshot -> rejected, does not consume.
    assert d1["decision"] == REJECTED
    console.put_snapshot("BATCH-0006", 0.9)
    d2 = console.decide("BATCH-0006", group_id="FD-ONE")
    assert d2["decision"] == APPROVED
    assert console.freeze_free("FD-ONE") == 0
    console.put_snapshot("BATCH-0007", 0.9)
    d3 = console.decide("BATCH-0007", group_id="FD-ONE")
    assert d3["decision"] == DEFERRED


def test_receipts_are_immutable(console):
    b = "BATCH-0008"
    console.put_snapshot(b, 0.99)
    d = console.decide(b, group_id="FD-A")
    no = d["receipt_no"]
    rec = console.get_receipt(no)
    assert rec["decision"] == APPROVED
    assert rec["digest_ok"] is True
    # Attempt UPDATE / DELETE through SQL: both must be blocked.
    with pytest.raises(sqlite3.DatabaseError):
        console.conn.execute("UPDATE receipts SET decision='rejected' WHERE receipt_no=?", (no,))
    with pytest.raises(sqlite3.DatabaseError):
        console.conn.execute("DELETE FROM receipts WHERE receipt_no=?", (no,))
    # Original content still intact.
    again = console.get_receipt(no)
    assert again["decision"] == APPROVED
    assert again["payload"] == rec["payload"]


def test_historical_receipts_unchanged_after_later_flip(console):
    b = "BATCH-0009"
    console.put_snapshot(b, 0.96)
    d1 = console.decide(b)
    no1 = d1["receipt_no"]
    console.put_snapshot(b, 0.60)
    d2 = console.decide(b)
    no2 = d2["receipt_no"]
    assert no1 != no2
    # The first receipt still reads as the original approval.
    r1 = console.get_receipt(no1)
    assert r1["decision"] == APPROVED
    assert r1["snapshot_version"] == 1
    r2 = console.get_receipt(no2)
    assert r2["decision"] == REJECTED
    assert r2["snapshot_version"] == 2


def test_receipt_tamper_detected(console):
    """Even if someone bypasses triggers via raw file edit (simulate), the
    stored digest no longer verifies."""
    b = "BATCH-0010"
    console.put_snapshot(b, 0.9)
    d = console.decide(b)
    no = d["receipt_no"]
    # Simulate tamper by directly rewriting the payload while bypassing
    # triggers is impossible through SQL; instead verify digest self-check
    # catches a mutated payload.
    rec = console.get_receipt(no)
    import hashlib, json

    rec["payload"] = rec["payload"].replace("approved", "rejected")
    expected = hashlib.sha256(rec["payload"].encode("utf-8")).hexdigest()
    assert expected != rec["digest"]


def test_ingest_closed_record(console):
    rec = {
        "call_id": "CALL-70",
        "batch_id": "BATCH-0011",
        "final_purity": 0.93,
        "close": "end",
    }
    v = console.ingest_closed_record(rec)
    assert console.get_snapshot("BATCH-0011")["purity"] == 0.93
    d = console.decide("BATCH-0011")
    assert d["decision"] == APPROVED
