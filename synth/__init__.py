"""Streaming multi-fragment tool-receipt engine and synthesis release console.

Two equivalent streaming strategies are provided:

* ``plan="A"`` -- incremental byte scanner that maintains brace depth and
  string/escape state to cut complete objects, then a per-call in-memory
  dictionary holds increments until the call closes.
* ``plan="B"`` -- incremental UTF-8 text decoding followed by a str-level
  scanner, plus a fixed-capacity FIFO pending-closure table so orphan floods
  have a deterministic memory ceiling.

Both feed the same call assembler, so when no orphan eviction occurs their
output digests are byte-for-byte identical (and equal to the one-shot
reference reduction in :mod:`synth.model`).
"""

from .engine import ReceiptEngine, feed_chunks
from .model import DigestAccumulator, reduce_stream, canonical_line
from .release import ReleaseConsole

__all__ = [
    "ReceiptEngine",
    "feed_chunks",
    "DigestAccumulator",
    "reduce_stream",
    "canonical_line",
    "ReleaseConsole",
]
