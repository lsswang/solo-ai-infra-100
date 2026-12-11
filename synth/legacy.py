"""Legacy collector that reproduces the historical failure modes.

The old collection script:

1. cut the raw stream on the first ``}`` it saw (right-brace hard split),
   which tears any object containing ``}`` inside a JSON string such as a
   formula description like ``配比 {"v/v": "1:3"}``;
2. wrote every ``increment`` purity straight into the downstream release
   ledger keyed by call id, without waiting for an ``end`` frame.

Consequently:
* objects with braces inside strings shatter and are lost, and
* orphaned or aborted calls leak half-baked purity metrics into the release
  candidate table, so downstream sees batches that never actually closed.

``legacy_collect`` is kept only as a regression fixture: the modern engines
must never behave like this, and the tests assert exactly that.
"""

from __future__ import annotations

from typing import Any, Dict, List


def legacy_collect(raw: str) -> Dict[str, Any]:
    """Naively collect increments and leaked release candidates.

    Returns ``{"leaked": {call_id: [purity,...]}, "torn": n_failed_fragments}``.
    A "leaked" call is any call with at least one parsed increment, regardless
    of whether it ever closed.
    """
    import json

    leaked: Dict[str, List[Any]] = {}
    torn = 0
    n = len(raw)
    pos = 0
    while True:
        start = raw.find("{", pos)
        if start < 0:
            break
        # Hard split on the next '}': no string / escape awareness at all, so
        # any brace embedded in a formula string tears the object.
        end = raw.find("}", start)
        if end < 0:
            break
        frag = raw[start:end + 1]
        try:
            obj = json.loads(frag)
        except Exception:
            torn += 1
            pos = start + 1  # resynchronise one character forward
            continue
        pos = end + 1
        if not isinstance(obj, dict):
            torn += 1
            continue
        cid = obj.get("call_id")
        if not cid:
            continue
        # Old script wrote increments immediately, no closure check.
        if obj.get("phase") == "increment" and obj.get("purity") is not None:
            leaked.setdefault(str(cid), []).append(obj.get("purity"))
    return {"leaked": leaked, "torn": torn}


def legacy_release_candidates(raw: str) -> set:
    """Call ids the legacy path would expose downstream (exactly the leaks)."""
    return set(legacy_collect(raw)["leaked"].keys())
