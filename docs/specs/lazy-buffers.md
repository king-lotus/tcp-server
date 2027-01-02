# SDD: Lazy rbuf/wbuf attach and idle detach

Status: implemented (memory-pool work). Scope:
`reactor::handle_task(new_conn_task)`, read/send paths, and
`reactor::do_tick_impl`.

## 1. Spec

### Goal

Idle connections must not hold data-buffer slots. `rbuf` attaches on the first
read, `wbuf` on the first send, and either returns to the reactor's slab pool
after `buffer_idle_detach_ms` without activity.

### Non-goals

- No change to queue capacities, close protocol, or wire behavior.
- No ring growth or resize.

### Buffer budget

`buffer_bytes` reserves capacity when a buffer is attached and releases it on
detach or connection destruction. `max_total_buffer_bytes` is enforced by a
CAS in `admission_ticket::try_reserve_bytes()` at attach time; accept checks
only `max_connections` and the per-IP cap. A refused rbuf attach aborts the
connection and counts `buffer_budget_rejections`; a refused wbuf attach drops
the frame with existing send-drop accounting and counts the same counter.

### Observable contracts

| ID | Given / When | Then |
|---|---|---|
| S01 | A connection is accepted and has no traffic | It holds no rbuf or wbuf slot; neither pool allocates a chunk for it |
| S02 | The first read arrives on a detached connection | rbuf is attached before the read; parsing and close-drain paths behave normally |
| S03 | The first send (fast path, queued send, or PONG) runs on a detached connection | wbuf is attached before the writable check; the frame is delivered normally |
| S04 | A buffer is empty, has no work in flight, is not paused/closing, and is idle for `buffer_idle_detach_ms` | It is detached in the sweep and returned to the pool |
| S05 | A read or send arrives after detach | The buffer is re-attached on demand and traffic continues |
| S06 | Pool allocation for a lazy attach fails | The read aborts the connection; the send is refused/dropped with existing accounting; no partial frame or half-attached ring |
| S07 | A connection closes without ever attaching buffers | Graceful FIN still works |

### Invariants

| ID | Assertion |
|---|---|
| I1 | `capacity() == 0` means detached; all existing `empty()`/`writable()`/`readable()` facts stay valid |
| I2 | No wbuf detach while `wbuf` non-empty, `pending_bytes != 0`, paused, closing, or a close request is pending |
| I3 | No rbuf detach while `rbuf` non-empty, a frame is being assembled, `read_pending`, paused, closing, or a close request is pending |
| I4 | Only the owner reactor attaches/detaches; `connection` destruction returns a detached buffer safely (`nullptr` release is a no-op) |
| I5 | `buffer_idle_detach_ms == 0` disables detach (old lifetime behaviour) |

## 2. Design

- Remove eager rbuf/wbuf attaches from `handle_task(new_conn_task)`.
- Add `reactor::ensure_rbuf()` and `reactor::ensure_wbuf()`, each attaching
  from its pool inside a `try/catch`; false means allocation failed and no
  state changed.
- Call `ensure_rbuf` at the top of `handle_read` (after the paused check);
  call `ensure_wbuf` before the writable check in `try_send_local`,
  `handle_task(send_task)`, and the PING/PONG reservation path.
- Add `config::buffer_idle_detach_ms` (default 60000, 0 disables), copied into
  `reactor_settings`.
- In `do_tick_impl`, collect eligible idle connections during the sweep slice
  and detach their empty buffers after the walk; the next read/send re-attaches
  on demand.

## 3. Tasks / gates

| Gate | Task | Acceptance |
|---|---|---|
| G0 | Spec and invariants (this file) | Review |
| G1 | Lazy rbuf/wbuf attach + idle detach + config | Compile; targeted suites |
| G2 | `verify/suites/lazy_buffers.cpp` | No idle buffer allocation; detach/re-attach; close without buffers |
| G3 | Full local CI + perf/RSS comparison | plain/ASan/TSan pass; RSS and p50/p99 within noise |

## 4. Acceptance matrix

| Case | Suite / command |
|---|---|
| V01 idle connections hold no buffers | `lazy_buffers` |
| V02 first read/send attaches; detach and re-attach | `lazy_buffers` |
| V03 close without buffers | `lazy_buffers` |
| V04 existing semantics | `close_semantics`, `send_results`, `watermark`, `task_budget`, full `verify/run.sh` |
| V05 memory/performance | `verify/bench/rss` pool_free_rbuf/wbuf; same-host ingest/send A/B |
| V06 explicit trim | `lazy_buffers` calls `server::trim_buffer_pools()` after idle detach; pool_free drops to 0 and the live connection still re-attaches on traffic |
