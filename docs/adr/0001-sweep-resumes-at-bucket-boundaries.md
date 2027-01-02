# 0001 — Sweep slices resume at bucket boundaries

- Status: Accepted
- Date: 2026-12-08

## Context

The deadline sweep classifies every live connection once per `tick_ms`. It is
sliced so a reactor does not spend a full pass on the sweep between event
batches: `sweep_cursor` walks the connection table in slices of at least
`k_slice` connections, spaced across the period.

A slice could instead stop inside a hash bucket after exactly N connections.
That would make the per-slice count exact and allow the catch-up budget to be
checked mid-slice — the option considered in `docs/deadline-sweep.md`, "Slice
size does not fix it". The obstacle is what happens between slices: `do_tick`
performs the close, resume, and expiry effects the slice selected, and those
effects erase connections from the table. An `unordered_map` iterator or a
bucket offset into an erased node is invalid. Recording the last visited id and
re-finding it does not help when that connection was the one erased: the cursor
must restart the bucket, re-classifying connections it already visited. That
breaks "each connection is classified once per cycle" and double-counts
per-cycle statistics such as `idle_timeouts`.

The per-slice time is also dominated by the effects, not the walk: a slice that
closes 128 connections costs about 1.4 ms, while the walk itself is tens of
microseconds. An exact connection count would therefore not make the catch-up
budget exact in time.

## Decision

A slice resumes only at a bucket boundary. The cursor records a bucket index,
which is valid across any erase and is invalidated only by a rehash (which
restarts the cycle). A slice always finishes the bucket it enters, so its
overshoot over `k_slice` is one bucket chain — typically 0–1 connections at the
load factors this table runs at.

## Consequences

- The sweep keeps "each connection is classified exactly once per cycle".
- No iterator into the connection table outlives the slice that produced it.
- The catch-up budget remains approximate; `docs/deadline-sweep.md` records
  that it bounds per-iteration work, not deadline lateness.
- A connection-exact work unit would require a different iteration substrate,
  such as a node-stable intrusive list of live connections, where a cursor can
  survive an erase. That is a larger change, and the measurements do not
  justify it.

## Alternatives considered

- **Bucket-offset checkpoint.** Rejected: the effects erase the checkpoint
  target.
- **Last-id checkpoint with bucket rescan.** Rejected: re-classifies
  connections and double-counts statistics.
- **Intrusive live list.** The principled path to connection-exact slices, but
  it replaces the table's iteration and index; deferred until a workload shows
  the bucket overshoot matters.
