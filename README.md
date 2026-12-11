# Streaming multi-fragment tool-receipt engine + synthesis-batch release console

A high-throughput oligonucleotide synthesizer streams multi-segment tool
receipts over one continuous connection to the control console. Each
synthesis call proceeds through **start → incremental base-quality checks →
end / abort**. Formula descriptions embed Chinese reagent names plus escaped
quotes and braces *inside* JSON strings. The old collector split on the next
`}` and wrote every incremental quality check straight to the downstream
ledger, so brace-bearing strings tore objects apart and unclosed/aborted
calls leaked half-baked purity into release records.

This repository delivers a streaming consumption engine (two interchangeable
plans) and an independent release console, plus the tests that prove the old
failure is gone.

## Layout

```
synth/
  model.py     # shared call assembler + canonical digest + one-shot baseline
  engine.py    # ReceiptEngine: plan A (byte state machine) / plan B (text+FIFO)
  workload.py  # deterministic interleaved receipt-stream generator
  legacy.py    # the historical buggy collector (regression fixture only)
  release.py   # SQLite release console: purity/hold/capacity + immutable receipts
  cli.py       # consume / bench / legacy-demo / release-demo
tests/
  test_streaming.py   # Exam 1: chunking, isolation, idempotent replay, legacy bug
  test_release.py     # Exam 2: purity flip, snapshot readback, holds, capacity, immutable receipts
  test_perf.py        # Exam 3: 1s / 128MB red line, timing split, plan-B memory ceiling
  test_integration.py # engine -> console end-to-end, no orphan leakage
bench/run_bench.py    # standalone peak-RSS benchmark (fresh subprocess)
```

## Engine semantics

A call is **closed** iff an `end` frame is seen. Calls that only ever emit
`start`/`increment` frames are **orphans**; frames with `phase: abort` are
**aborted**. Both landed in the isolated pending ledger and are **never**
exposed downstream. The canonical digest is a SHA-256 over closed-call records
in stream-commit order, so it is invariant under any re-chunking (empty
fragments, byte-at-a-time pushes, cuts inside escaped quotes or multi-byte
characters).

* **Plan A** — incremental byte scanner tracking brace depth and string/escape
  state, cutting complete objects, then per-call in-memory dictionary staging
  until closure. Simple and deterministic; pending storage grows with
  concurrent open calls.
* **Plan B** — incremental UTF-8 decoder + `json.JSONDecoder.raw_decode`, with
  a fixed-capacity FIFO pending-closure table. Orphan floods hit a deterministic
  memory ceiling (oldest pending entries evicted into the isolated ledger).

Both feed the *same* assembler, so with no orphan eviction their digests are
byte-for-byte identical and equal the one-shot baseline.

## Release console

Consumes **closed** snapshots only. Decision precedence:

1. purity below threshold → **rejected** (also if no snapshot),
2. explicit biosafety sequence-review hold → **held**,
3. freeze-dryer group at capacity → **deferred**,
4. otherwise → **approved** (consumes a slot in a registered group).

Receipts are numbered, append-only, and guarded by SQLite triggers that
`RAISE(ABORT)` on any `UPDATE`/`DELETE`; each row also carries a self-verifying
SHA-256 payload digest. Older snapshot versions remain readable by version.

## Quick start

```bash
python -m pytest                      # full suite
python -m synth.cli consume --n-closed 9000 --n-orphan 1500   # both plans vs baseline
python -m synth.cli bench --plan A     # timing + lex/assembly split
python -m synth.cli legacy-demo        # demonstrates tearing + orphan leakage
python -m synth.cli release-demo       # approve -> reject flip, immutable readback
PYTHONPATH=. python bench/run_bench.py B --vs-base
```

## Performance (single core, this container)

| plan | closed | orphans | wall  | peak RSS | lex / assembly |
|------|--------|---------|-------|----------|----------------|
| A    | 9000   | 1500    | ~0.33s | ~71 MB  | ~0.064s / ~0.059s |
| B    | 9000   | 1500    | ~0.18s | ~72 MB  | ~0.113s / ~0.059s |

Both stay under the 1s / 128MB red line on 9000 closed + 1500 orphan calls
(≈56k segments, ≈7.4 MB of interleaved receipts).
