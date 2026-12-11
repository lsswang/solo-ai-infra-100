"""Streaming multi-fragment receipt consumption engine (plans A and B).

Both plans accept arbitrarily fragmented byte streams (empty fragments,
byte-at-a-time pushes, cuts in the middle of escaped quotes or multi-byte
Chinese reagent names) and produce identical canonical digests over closed
calls, because both funnel objects into the same
:class:`synth.model.CallAssembler`.

Plan A (``plan="A"``)
    Byte-level scanner holding incremental brace depth and string/escape
    state.  It jumps between structural bytes with a compiled regex (the
    depth/escape state machine still runs on every structural byte) to cut
    complete objects, decodes each, and keeps increments in an in-memory
    dictionary per call until closure.  Simple and deterministic; pending
    storage grows with concurrent open calls.

Plan B (``plan="B"``)
    Incremental UTF-8 text decoder + ``json.JSONDecoder.raw_decode`` to read
    objects directly out of decoded text (handling multi-byte boundaries
    across chunks), paired with a fixed-capacity FIFO pending-closure table
    in the assembler so orphan floods hit a deterministic memory ceiling.
"""

from __future__ import annotations

import codecs
import json
import re
import time
from typing import Any, Dict, Iterable, Optional

from .model import CallAssembler, DigestAccumulator

#: Structural bytes that matter to the plan-A state machine: ``{ } " \``.
_BYTE_SPECIAL = re.compile(rb'[{}\\"\\]')

_LBRACE = 0x7B
_RBRACE = 0x7D
_QUOTE = 0x22
_BACKSLASH = 0x5C

_COMPACT_THRESHOLD = 1 << 16


class ReceiptEngine:
    """Stateful streaming consumer for one continuous connection.

    Parameters
    ----------
    plan:
        ``"A"`` (brace-depth / memory dictionary) or ``"B"`` (incremental text
        decode + fixed-capacity FIFO pending table).
    committed_ids:
        Watermark of call ids already committed in a previous epoch; replayed
        segments for these ids are dropped idempotently.
    pending_capacity:
        Only meaningful for plan B; FIFO capacity of the pending-closure table.
        ``None`` uses the plan default (:data:`_DEFAULT_CAPACITY_B`, 8192).
        The capacity must exceed the peak *concurrent* number of open
        legitimate calls; orphans (which never close) then become the oldest
        pending entries and are the ones evicted, so closed-call output stays
        identical to plan A.  With the default 8192 and a realistic connection
        concurrency (tens to low hundreds), orphan floods of any size are
        absorbed at a deterministic memory ceiling.
    on_closed:
        Optional callback receiving each freshly closed canonical record.
    retain_closed / retain_isolated:
        Keep records / purity-free isolation notes for inspection.  Off by
        default so streaming memory stays flat.
    decode:
        For plan B, the incremental text decoder is created internally.
    """

    _DEFAULT_CAPACITY_B = 8192

    def __init__(
        self,
        plan: str = "A",
        committed_ids: Optional[Iterable[str]] = None,
        pending_capacity: Optional[int] = None,
        on_closed=None,
        retain_closed: bool = False,
        retain_isolated: bool = False,
    ) -> None:
        plan = plan.upper()
        if plan not in ("A", "B"):
            raise ValueError("plan must be 'A' or 'B'")
        self.plan = plan
        if plan == "B":
            cap = self._DEFAULT_CAPACITY_B if pending_capacity is None else pending_capacity
        else:
            cap = None
        self.retain_closed = retain_closed
        self.closed_records = [] if retain_closed else None
        self._user_on_closed = on_closed
        self.digest = DigestAccumulator()

        self.asm = CallAssembler(
            committed_ids=committed_ids,
            pending_capacity=cap,
            on_closed=self._on_closed,
            retain_isolated=retain_isolated,
        )

        # Plan A state
        self._buf = bytearray()
        self._cursor = 0
        self._obj_start = -1
        self._depth = 0
        self._in_str = False
        self._esc = False

        # Plan B state
        self._text = ""
        self._tcursor = 0
        self._decoder = codecs.getincrementaldecoder("utf-8")("strict")
        self._raw_decoder = json.JSONDecoder()

        self.t_lex = 0.0
        self.t_asm = 0.0
        self._tmark = 0.0

        self._finished = False

    # ------------------------------------------------------------------
    # callbacks / timing
    # ------------------------------------------------------------------

    def _on_closed(self, record: Dict[str, Any]) -> None:
        self.digest.add(record)
        if self.retain_closed:
            self.closed_records.append(record)
        if self._user_on_closed is not None:
            self._user_on_closed(record)

    def _assemble(self, obj: Any) -> None:
        # Attribute time to lexing (from last mark to now) then to assembly.
        now = time.perf_counter()
        self.t_lex += now - self._tmark
        a0 = time.perf_counter()
        self.asm.on_object(obj)
        self.t_asm += time.perf_counter() - a0
        self._tmark = time.perf_counter()

    # ------------------------------------------------------------------
    # public API
    # ------------------------------------------------------------------

    def feed(self, chunk) -> None:
        """Feed one fragment (``bytes`` or ``str``).  Empty fragments are fine."""
        if self._finished:
            raise RuntimeError("feed() after finish()")
        if isinstance(chunk, str):
            chunk = chunk.encode("utf-8")
        elif not isinstance(chunk, (bytes, bytearray, memoryview)):
            raise TypeError("chunk must be bytes or str")
        if self.plan == "A":
            self._feed_bytes(chunk)
        else:
            self._feed_text(chunk)

    def finish(self) -> Dict[str, Any]:
        """Flush state, finalise orphans, and return the epoch summary."""
        if self._finished:
            raise RuntimeError("finish() called twice")
        # Flush any trailing lexical work (none should remain for valid input).
        self._finished = True
        self.asm.finish()
        counts = dict(self.asm.counts)
        return {
            "plan": self.plan,
            "digest": self.digest.hexdigest(),
            "count": self.digest.count,
            "counts": counts,
            "watermark": set(self.asm.watermark),
            "closed_ids": set(self.asm.closed_ids),
            "isolated": self.asm.isolated,
            "records": self.closed_records,
            "timing": {
                "lex_seconds": self.t_lex,
                "assembly_seconds": self.t_asm,
                "total_seconds": self.t_lex + self.t_asm,
            },
            "pending_left": len(self.asm.pending),
        }

    # ------------------------------------------------------------------
    # Plan A: byte state machine
    # ------------------------------------------------------------------

    def _feed_bytes(self, chunk: bytes) -> None:
        buf = self._buf
        buf.extend(chunk)
        self._tmark = time.perf_counter()
        n = len(buf)
        i = self._cursor
        search = _BYTE_SPECIAL.search
        while True:
            m = search(buf, i)
            if m is None:
                i = n
                break
            pos = m.start()
            ch = buf[pos]
            i = pos + 1
            if self._in_str:
                if self._esc:
                    self._esc = False
                elif ch == _BACKSLASH:
                    self._esc = True
                elif ch == _QUOTE:
                    self._in_str = False
                continue
            if ch == _QUOTE:
                self._in_str = True
                continue
            if ch == _LBRACE:
                self._depth += 1
                if self._depth == 1:
                    self._obj_start = pos
                continue
            if ch == _RBRACE:
                if self._depth > 0:
                    self._depth -= 1
                    if self._depth == 0:
                        self._emit_bytes(pos)
        self._cursor = i
        self._maybe_compact_bytes()
        self.t_lex += time.perf_counter() - self._tmark

    def _emit_bytes(self, end_pos: int) -> None:
        start = self._obj_start
        self._obj_start = -1
        raw = bytes(self._buf[start:end_pos + 1])
        self._tmark = time.perf_counter()
        obj = json.loads(raw)
        self._assemble(obj)

    def _maybe_compact_bytes(self) -> None:
        buf = self._buf
        keep = self._obj_start if self._obj_start >= 0 else self._cursor
        if keep <= 0:
            return
        if keep >= _COMPACT_THRESHOLD and keep * 2 >= len(buf):
            del buf[:keep]
            if self._obj_start >= 0:
                self._obj_start -= keep
            self._cursor -= keep

    # ------------------------------------------------------------------
    # Plan B: incremental text decode + raw_decode
    # ------------------------------------------------------------------

    def _feed_text(self, chunk: bytes) -> None:
        self._tmark = time.perf_counter()
        decoded = self._decoder.decode(chunk, False)
        if decoded:
            self._text += decoded
            self._scan_text()
        self.t_lex += time.perf_counter() - self._tmark

    def _scan_text(self) -> None:
        text = self._text
        i = self._tcursor
        n = len(text)
        raw_decode = self._raw_decoder.raw_decode
        while i < n:
            # skip inter-object whitespace
            c = text[i]
            while i < n and c in " \t\r\n":
                i += 1
                if i < n:
                    c = text[i]
            if i >= n:
                break
            try:
                obj, end = raw_decode(text, i)
            except json.JSONDecodeError:
                # Incomplete object: wait for more decoded text.
                break
            i = end
            self._assemble(obj)
        self._tcursor = i
        self._maybe_compact_text()

    def _maybe_compact_text(self) -> None:
        keep = self._tcursor
        if keep >= _COMPACT_THRESHOLD and keep * 2 >= len(self._text):
            self._text = self._text[keep:]
            self._tcursor = 0


# ---------------------------------------------------------------------------
# Convenience driver
# ---------------------------------------------------------------------------


def feed_chunks(
    chunks: Iterable,
    plan: str = "A",
    committed_ids: Optional[Iterable[str]] = None,
    pending_capacity: Optional[int] = None,
    on_closed=None,
    retain_closed: bool = False,
    retain_isolated: bool = False,
) -> Dict[str, Any]:
    """Construct an engine, consume ``chunks``, finish, and return the summary."""
    eng = ReceiptEngine(
        plan=plan,
        committed_ids=committed_ids,
        pending_capacity=pending_capacity,
        on_closed=on_closed,
        retain_closed=retain_closed,
        retain_isolated=retain_isolated,
    )
    for chunk in chunks:
        eng.feed(chunk)
    return eng.finish()
