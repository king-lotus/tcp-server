# Deadline sweep: design and trade-offs

The deadline sweep classifies every live connection once per `tick_ms` and acts
on what it finds: close wanted, idle, close-linger expired, frame assembly
stalled, or read backpressure resumable. This note records why it is sliced,
what the catch-up budget actually bounds, and the measurements behind the
current constants. It is the companion to the `sweep_slices` /
`sweep_slice_max` rows in [api-reference.md](api-reference.md) and to section 7
of [architecture-zh.md](architecture-zh.md).

## Why it is sliced

The original sweep visited every connection in one pass on the reactor thread.
That pass is cache-miss bound: about 0.3 us per connection, measurable as
2.5 ms with 9,000 connections. Every request that arrived during it waited.
The median did not move, but the p99 of a server with many idle connections
became roughly 30x worse than the same server with none.

The sliced sweep keeps the rule — every connection is classified by
`classify_sweep`, once per cycle — and divides the work:

- a cycle walks the populated hash buckets from `sweep_next_bucket_`. A
  one-bit-per-bucket index is maintained on insert and erase and rebuilt when
  the map's bucket count changes, so the walk jumps over empty regions: a cycle
  costs O(live connections + bucket_count/64), not O(bucket_count), even when
  `max_connections` pre-sizes the map far above the live count;
- one slice visits at least `k_sweep_slice` (128) connections. If the bucket
  index is unusable (its allocation failed), the walk falls back to scanning at
  most `k_sweep_buckets` (16384) buckets;
- slices are spaced across `tick_ms`, and `next_slice_ms_` also drives the
  `epoll_wait` timeout;
- when a slice is due, `do_tick()` runs it, then the loop's catch-up repeats
  while slices are still due and the catch-up budget has not been spent.

`k_sweep_slice` is raised when the tick has too few 1 ms slots to space that
many slices, and the raise is capped at `k_sweep_slice_max` (1024) so an
extreme `tick_ms=1` cannot turn one `do_tick()` call into a full-table scan.

## What the catch-up budget bounds

`k_sweep_catchup_ms` (8 ms) bounds **the extra sweep work per event-loop
iteration**. It does not bound deadline lateness.

The budget is checked between whole slices, so one slice is always run even if
it costs more than the budget. The gap between event-loop iterations is set by
the application's handler batches, not by the sweep. If the reactor spends
100 ms in a handler batch, a slice due during that batch runs after it, and a
cycle can span several such batches. In that regime the catch-up budget decides
how many overdue slices each batch is allowed to drain, and therefore how many
batches a cycle takes.

The original tail-latency patch (d0cd836) had no catch-up at all: the loop ran
at most one slice per iteration. `k_sweep_catchup_ms` was added in 2e813b7
after review, when a busy reactor was observed to fall one full cycle behind.
A 1 ms budget reproduces the original one-slice-per-iteration behavior on a
loaded reactor, because one slice containing closes already costs more than
1 ms.

## Measured trade-off

These numbers come from `verify/bench/busy_sweep.cpp` on a quiet 40-core
machine: one reactor, `tick_ms=100`, 3000 idle connections whose deadlines
expire together, and 8 busy clients whose handler spins for 20 us (or 100 us)
per frame, keeping the reactor at about 98% occupancy. Lateness is measured
with the server clock: `shutdown(SHUT_WR)` time minus accept time minus
`idle_timeout_ms`. Two runs per cell; p50 and p99.5 are shown.

| catch-up | spin=20 p50 | spin=20 p99.5 | spin=100 p50 | spin=100 p99.5 | spin=100 closed |
|---|---|---|---|---|---|
| 1 ms | 3.22–3.71 s | 6.19–7.42 s | 6.59–6.69 s | 10.23–10.29 s | **768 / 3000** |
| 8 ms (current) | 0.51–0.62 s | 1.36–1.45 s | 3.00–5.43 s | 6.78–9.15 s | 3000 / 3000 |
| 16 ms | 0.17–0.58 s | 0.63–1.09 s | 1.01–2.92 s | 4.79–4.91 s | 3000 / 3000 |
| 32 ms | 0.22–0.25 s | 0.72–0.76 s | 0.99–1.03 s | 2.96–2.99 s | 3000 / 3000 |
| 64 ms | 0.22–0.22 s | 0.36–0.36 s | 0.25–1.10 s | 0.38–1.24 s | 3000 / 3000 |
| unsliced (old) | ~0.21 s | ~0.33 s | ~0.95–0.98 s | ~1.10 s | 3000 / 3000 |

At 1 ms the sweep does not merely run late: with 100 us handler spin only 768 of
3000 connections were classified before the measurement window ended. Those 768
are also the only ones in the lateness distribution, so the real situation is
worse than the printed percentiles suggest.

### Why 16 ms is the unstable value

Instrumenting each slice and catch-up (a diagnostic copy of the header, not
the shipped one) shows:

- a slice that only walks connections costs tens of microseconds to ~1 ms;
- a slice that closes up to 128 connections costs about **1.4 ms**;
- the catch-up budget packs, on average, 5–6 such slices at 8 ms, 10–12 at
  16 ms, and 20–22 at 32 ms;
- a cycle is 24 slices at 3000 connections (23 full slices of 128 connections
  and one of 56), so one cycle costs roughly 34 ms of close work;
- the event-loop gap between catch-ups measured ~0.35 s at 20 us handler spin
  and ~0.9–1.8 s at 100 us.

The completion time is therefore about `ceil(W / B)` event-loop iterations,
where `W` is the cycle's sweep work (~34 ms) and `B` the catch-up budget:

- `B=8 ms`: `W/B ≈ 4.2`, four iterations at 20 us handler spin and five at
  100 us, consistently slow;
- `B=16 ms`: `W/B ≈ 2.1`, two **or** three iterations depending on whether the
  last slice crosses the budget (two at 20 us, three at 100 us);
- `B=32 ms`: `W/B ≈ 1.06`, two iterations; the second usually carries only the
  last slices, so the median is near one gap but the tail pays two;
- `B=64 ms`: `W` is about half of `B`, so one iteration even when every
  connection expires at once.

The 16 ms value sits on the `2 ↔ 3` boundary. A small change in the close work
(a few connections' worth) or in the overshoot of one slice flips the count, and
each flip costs one full event-loop iteration — 0.35 s at 20 us handler spin,
up to 1.8 s at 100 us. That is the measured variance.

### Slice size does not fix it

Changing `k_sweep_slice` at a fixed 16 ms budget (same workload, two runs):

| connections/slice | spin=20 p50 | spin=20 p99.5 | spin=100 p50 | spin=100 p99.5 |
|---|---|---|---|---|
| 32 | 545 / 543 ms | 1100 / 1071 ms | 2906 / 2873 ms | 4893 / 4863 ms |
| 128 (current) | 293 / 306 ms | 740 / 749 ms | 2953 / 2950 ms | 4954 / 4941 ms |
| 256 | 238 / 265 ms | 705 / 728 ms | 985 / **2926** ms | 2932 / **4926** ms |

Smaller slices add `do_tick()` overhead (about 94 slices per cycle instead of
24) without changing `W/B`; larger slices make one slice's close work larger and
make the boundary coarser. `128` is the middle. Making the budget exact would
require checking it *inside* a slice, which needs a resumable bucket cursor;
even then a 1 ms budget needs `W/B ≈ 33` iterations, so it stays slow by design.

## Decision

- `k_sweep_slice = 128`, `k_sweep_slice_max = 1024`,
  `k_sweep_catchup_ms = 8`.
- The default is request-latency-first. In normal operation no slice is
  overdue, so the catch-up never runs; when the reactor is saturated, the 8 ms
  cap keeps one batch from turning into the old full-scan stall.
- If deadline tails matter more than request tails, raise
  `k_sweep_catchup_ms` to 32 (middle) or 64 (matches the old full-scan
  deadline tails in the table above). This is a compile-time constant; it is not
  a runtime config knob, because a per-server value would change the meaning of
  the already-documented `tick_ms` guarantee and needs this experiment re-run.
- `sweep_slice_max` is a work-division counter, not a latency bound. A slice
  also performs the closes it selected, so a value of 128 does not mean a
  128-connection stall.

## Guarantees and non-guarantees

- When the reactor keeps up with its event batches, every connection is visited
  once per `tick_ms` and a deadline fires within one tick of its due time.
- When a handler batch is long, or more deadlines expire at once than the
  catch-up can absorb, a cycle spans several ticks and a deadline can be late by
  more than one tick. The budget bounds the per-iteration cost, not the delay.
- `close_wanted` requests recorded by a full task queue are performed by the
  same sweep and inherit the same qualification.
- A `.3 us` per connection figure is the walk only; the closes a slice selects
  are additional.

## Reproducing

```bash
g++ -std=c++17 -O2 -pthread -Iinclude verify/bench/busy_sweep.cpp -o busy_sweep
./busy_sweep 3000 8 100 1000 20 6     # idle, busy, tick_ms, idle_ms, spin_us, secs
./busy_sweep 3000 8 100 1000 100 6
```

To test another constant, copy the header, change `k_sweep_catchup_ms` in the
copy, and build against the copy (`-I<dir>`). `verify/suites/sweep_slices.cpp`
is the fast pass/fail version of the same contract; it runs in the normal gate.

Caveats: the workload is a worst case (every idle connection expires at once)
and it is run on one machine. The p99.5 values are over 3000 samples (15 at the
tail) and p99.9 over 3; treat the tail as indicative. The diagnostic build
prints per slice and perturbs batching, so use it for mechanism, not for
absolute timing. The client runs in the same process as the server, as in all
the other benchmarks here.
