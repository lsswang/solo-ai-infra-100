"""Synthesis-batch release console backed by a single local SQLite file.

Responsibilities
----------------
* Consume upstream *closed* purity snapshots (never orphan/abort fragments).
* Decide approve / reject / hold / defer for a target batch, combining:
  - purity threshold (upstream snapshot version),
  - biosafety sequence-review hold flag (independently toggled),
  - freeze-dryer group capacity (slot limit);
* Write numbered, immutable release receipts (append-only; UPDATE/DELETE are
  blocked by triggers).
* Support reading back an older snapshot version for a batch.
"""

from __future__ import annotations

import hashlib
import json
import sqlite3
import time
from typing import Any, Dict, List, Optional

PURITY_THRESHOLD = 0.80

_SCHEMA = """
PRAGMA journal_mode=WAL;

CREATE TABLE IF NOT EXISTS snapshots (
    batch_id        TEXT NOT NULL,
    version         INTEGER NOT NULL,
    purity          REAL NOT NULL,
    source_call_id  TEXT,
    created_at      REAL NOT NULL,
    PRIMARY KEY (batch_id, version)
);

CREATE TABLE IF NOT EXISTS biosafety (
    batch_id        TEXT PRIMARY KEY,
    hold            INTEGER NOT NULL DEFAULT 0,
    reason          TEXT
);

CREATE TABLE IF NOT EXISTS freeze_groups (
    group_id        TEXT PRIMARY KEY,
    capacity        INTEGER NOT NULL,
    used            INTEGER NOT NULL DEFAULT 0
);

CREATE TABLE IF NOT EXISTS receipts (
    receipt_no      INTEGER PRIMARY KEY AUTOINCREMENT,
    batch_id        TEXT NOT NULL,
    snapshot_version INTEGER,
    purity          REAL,
    decision        TEXT NOT NULL,
    reason          TEXT NOT NULL,
    group_id        TEXT,
    payload         TEXT NOT NULL,
    digest          TEXT NOT NULL,
    created_at      REAL NOT NULL
);

CREATE TRIGGER IF NOT EXISTS receipts_no_update
BEFORE UPDATE ON receipts
BEGIN
    SELECT RAISE(ABORT, 'release receipts are immutable');
END;

CREATE TRIGGER IF NOT EXISTS receipts_no_delete
BEFORE DELETE ON receipts
BEGIN
    SELECT RAISE(ABORT, 'release receipts are immutable');
END;
"""


# Decision outcomes
APPROVED = "approved"
REJECTED = "rejected"
HELD = "held"
DEFERRED = "deferred"


class ReleaseConsole:
    """Approval console; safe to reuse across multiple batches."""

    def __init__(self, path: str = ":memory:") -> None:
        self.path = path
        self.conn = sqlite3.connect(path)
        self.conn.row_factory = sqlite3.Row
        self.conn.executescript(_SCHEMA)
        self.conn.commit()

    def close(self) -> None:
        self.conn.close()

    def __enter__(self) -> "ReleaseConsole":
        return self

    def __exit__(self, *exc) -> None:
        self.close()

    # ------------------------------------------------------------------
    # upstream snapshot ingestion
    # ------------------------------------------------------------------

    def put_snapshot(
        self,
        batch_id: str,
        purity: float,
        source_call_id: Optional[str] = None,
        version: Optional[int] = None,
    ) -> int:
        """Append a new purity snapshot version for a batch; return its version."""
        cur = self.conn.execute(
            "SELECT COALESCE(MAX(version), 0) FROM snapshots WHERE batch_id=?",
            (batch_id,),
        )
        maxv = cur.fetchone()[0]
        v = (maxv + 1) if version is None else version
        self.conn.execute(
            "INSERT INTO snapshots(batch_id, version, purity, source_call_id, created_at)"
            " VALUES (?,?,?,?,?)",
            (batch_id, v, float(purity), source_call_id, time.time()),
        )
        self.conn.commit()
        return v

    def ingest_closed_record(self, record: Dict[str, Any]) -> int:
        """Ingest one closed-call record from the streaming engine."""
        batch_id = record.get("batch_id") or record.get("call_id")
        purity = record.get("final_purity")
        if purity is None:
            raise ValueError("closed record has no final_purity")
        return self.put_snapshot(batch_id, purity, source_call_id=record.get("call_id"))

    def get_snapshot(self, batch_id: str, version: Optional[int] = None) -> Optional[Dict[str, Any]]:
        """Read a snapshot; ``version=None`` returns the latest."""
        if version is None:
            row = self.conn.execute(
                "SELECT * FROM snapshots WHERE batch_id=? ORDER BY version DESC LIMIT 1",
                (batch_id,),
            ).fetchone()
        else:
            row = self.conn.execute(
                "SELECT * FROM snapshots WHERE batch_id=? AND version=?",
                (batch_id, version),
            ).fetchone()
        return dict(row) if row else None

    # ------------------------------------------------------------------
    # independent controls
    # ------------------------------------------------------------------

    def set_biosafety_hold(self, batch_id: str, hold: bool, reason: str = "") -> None:
        self.conn.execute(
            "INSERT INTO biosafety(batch_id, hold, reason) VALUES(?,?,?)"
            " ON CONFLICT(batch_id) DO UPDATE SET hold=excluded.hold, reason=excluded.reason",
            (batch_id, 1 if hold else 0, reason),
        )
        self.conn.commit()

    def get_biosafety_hold(self, batch_id: str) -> bool:
        row = self.conn.execute(
            "SELECT hold FROM biosafety WHERE batch_id=?", (batch_id,)
        ).fetchone()
        return bool(row["hold"]) if row else False

    def add_freeze_group(self, group_id: str, capacity: int, used: int = 0) -> None:
        self.conn.execute(
            "INSERT INTO freeze_groups(group_id, capacity, used) VALUES(?,?,?)"
            " ON CONFLICT(group_id) DO UPDATE SET capacity=excluded.capacity, used=excluded.used",
            (group_id, capacity, used),
        )
        self.conn.commit()

    def get_freeze_group(self, group_id: str) -> Optional[Dict[str, Any]]:
        row = self.conn.execute(
            "SELECT * FROM freeze_groups WHERE group_id=?", (group_id,)
        ).fetchone()
        return dict(row) if row else None

    def freeze_free(self, group_id: str) -> int:
        g = self.get_freeze_group(group_id)
        if g is None:
            return 0
        return max(0, g["capacity"] - g["used"])

    # ------------------------------------------------------------------
    # decision
    # ------------------------------------------------------------------

    def decide(
        self,
        batch_id: str,
        group_id: Optional[str] = None,
        version: Optional[int] = None,
        threshold: float = PURITY_THRESHOLD,
        issue_receipt: bool = True,
    ) -> Dict[str, Any]:
        """Evaluate and (by default) record a release decision for ``batch_id``.

        Precedence: purity below threshold -> rejected; explicit biosafety hold
        -> held; freeze group full -> deferred; else approved.  On approval the
        chosen freeze group consumes one slot.
        """
        snap = self.get_snapshot(batch_id, version)
        purity = snap["purity"] if snap else None
        used_version = snap["version"] if snap else None

        if snap is None:
            decision = REJECTED
            reason = "no closed purity snapshot"
        elif purity < threshold:
            decision = REJECTED
            reason = f"purity {purity:.4f} < threshold {threshold:.4f}"
        elif self.get_biosafety_hold(batch_id):
            decision = HELD
            reason = "biosafety sequence-review hold"
        elif group_id is not None and self.get_freeze_group(group_id) is not None \
                and self.freeze_free(group_id) <= 0:
            decision = DEFERRED
            reason = f"freeze group {group_id} at capacity"
        else:
            decision = APPROVED
            reason = "purity ok, no holds, capacity available"

        if decision == APPROVED and group_id is not None \
                and self.get_freeze_group(group_id) is not None:
            self.conn.execute(
                "UPDATE freeze_groups SET used = used + 1 WHERE group_id=?",
                (group_id,),
            )
            self.conn.commit()

        result = {
            "batch_id": batch_id,
            "purity": purity,
            "snapshot_version": used_version,
            "decision": decision,
            "reason": reason,
            "group_id": group_id,
        }
        if issue_receipt:
            result["receipt_no"] = self.issue_receipt(result)
        return result

    # ------------------------------------------------------------------
    # immutable receipts
    # ------------------------------------------------------------------

    def issue_receipt(self, result: Dict[str, Any]) -> int:
        payload = json.dumps(result, sort_keys=True, ensure_ascii=False, separators=(",", ":"))
        digest = hashlib.sha256(payload.encode("utf-8")).hexdigest()
        cur = self.conn.execute(
            "INSERT INTO receipts(batch_id, snapshot_version, purity, decision, reason,"
            " group_id, payload, digest, created_at) VALUES(?,?,?,?,?,?,?,?,?)",
            (
                result["batch_id"],
                result["snapshot_version"],
                result["purity"],
                result["decision"],
                result["reason"],
                result.get("group_id"),
                payload,
                digest,
                time.time(),
            ),
        )
        self.conn.commit()
        return cur.lastrowid

    def get_receipt(self, receipt_no: int) -> Optional[Dict[str, Any]]:
        row = self.conn.execute(
            "SELECT * FROM receipts WHERE receipt_no=?", (receipt_no,)
        ).fetchone()
        if not row:
            return None
        rec = dict(row)
        # Detect tampering: stored payload digest must still verify.
        expected = hashlib.sha256(rec["payload"].encode("utf-8")).hexdigest()
        rec["digest_ok"] = expected == rec["digest"]
        rec["content"] = json.loads(rec["payload"])
        return rec

    def list_receipts(self, batch_id: Optional[str] = None) -> List[Dict[str, Any]]:
        if batch_id is None:
            rows = self.conn.execute(
                "SELECT * FROM receipts ORDER BY receipt_no"
            ).fetchall()
        else:
            rows = self.conn.execute(
                "SELECT * FROM receipts WHERE batch_id=? ORDER BY receipt_no",
                (batch_id,),
            ).fetchall()
        return [dict(r) for r in rows]
