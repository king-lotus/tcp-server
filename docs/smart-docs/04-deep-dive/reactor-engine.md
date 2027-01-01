# Deep Dive: Reactor engine and connection lifetime

## Overview

`reactor` is where the library actually runs. One instance per reactor
thread, each owning an `epoll` set (via `io_backend`), an `eventfd` for
cross-thread wakeups, a map from `conn_id` to `shared_ptr<connection>`, a
scratch buffer, buffer pools for its ring buffers, and a task queue guarded by
one mutex. Events carry a tag in `epoll_event.data.u64` (0 is the wake fd), so a
stale event for a retired connection fails the map lookup instead of acting on
a recycled descriptor.

A reactor holds a `reactor_env env_` member instead of a `server*` pointer:

- `reactor_settings settings` — a resolved value snapshot taken when
  `server::make_reactor_env()` constructs the reactor. `reactor::start()` sizes
  its buffer pools and queue cap from this snapshot, and reads limits such as
  `allow_unknown_frame_types` and `max_pending_bytes` from `env_.settings`.
- `reactor_host& host` — cold-path callbacks into the owner:
  `connection_opened`, `connection_closed`, `reactor_failed`, `stop_requested`.
  `server` implements it privately; tests supply a fake host.
- `server_stats& stats`, the three handler references, `run_view run` (atomic
  references behind `is_running()`), `reactor_faults faults` and
  `const std::atomic<reactor_slot*>& slots` — references into owner storage
  that must outlive the `reactor` object itself, not merely its `loop()`.
- `const void* owner` — the non-null identity passed to `callback_scope`, so
  `in_callback_of(env_.owner)` and `stop()` from a callback work without
  knowing the owner's type.

Everything else in the header exists to feed it, configure it, or report on it.

## Responsibilities

- Turn `epoll` readiness into reads, writes and teardowns.
- Assemble frames and enforce both deadlines.
- Answer PING, drop PONG, hand everything else to the application.
- Drain write buffers within a byte budget so no single socket monopolises the
  loop.
- Run timers on a tick: idle, frame assembly, close linger.
- Execute queued tasks from other threads.
- Publish the four traffic counters once per iteration.
- Flush close callbacks only when no connection stack frame is alive.

## Architecture

```mermaid
flowchart TB
    subgraph Iter["One loop iteration"]
        CONT["continuation list<br/>up to 64 reads"]
        PUB["publish_stats"]
        WAIT["epoll_wait<br/>0 ms if continuations pending, else tick_ms"]
        DISP["dispatch events"]
        FLUSH["flush_close_callbacks + process_pending"]
        TICK["do_tick if a tick elapsed"]
    end
    CONT --> PUB --> WAIT --> DISP --> FLUSH --> TICK --> CONT
    DISP -->|"wake fd"| DRAIN["drain_wakeup"]
    DISP -->|"EPOLLIN or HUP+IN"| READ["handle_read"]
    DISP -->|"EPOLLOUT"| WRITE["handle_write"]
    DISP -->|"ERR, or HUP alone"| ABORT["close_conn, abortive"]
```

## Key files

- **`include/tcp-server.h`** — everything: `reactor_env` / `reactor_host`,
  `reactor::loop` (event loop), `handle_read` / `parse_frames` (ingest),
  `handle_write` / `drain_wbuf` (egress), `do_tick` (timers), `close_conn` /
  `park_close` / `teardown_closed` (lifetime), `process_pending` (task queue),
  `handler_pool` (offload pool), and `server::make_reactor_env` (how `server`
  wires a reactor).
- **`verify/suites/close_semantics.cpp`** — the suite that pins the close machinery.
- **`verify/suites/backpressure.cpp`** — queue fan-out and the refusal paths.
- **`verify/suites/reactor_isolated.cpp`** — drives a real `reactor` with a fake
  `reactor_host` and no `server` (I1–I13), covering echo, cross-thread send,
  close and RST, failure and stop requests via the host, run-flag shutdown,
  `reactor_settings` snapshot values, admission rollback, null-owner safety and
  handoff-time idle clock.
- **`verify/suites/handler_pool.cpp`** and **`verify/suites/settings_snapshot.cpp`**
  — pool behaviour standalone and through `server` (P1–P10, S1–S2), and proof
  that `server`'s resolved settings reach the reactor through `reactor_env`.

## Implementation details

### The iteration is bounded on purpose

Each turn of the loop does at most 64 continuation reads, then a single
`epoll_wait`. If continuations are pending the timeout is `0`, so the loop does
not sleep between batches; if none are, the timeout is `tick_ms`. A single
connection that keeps a full ring buffer therefore cannot hold the reactor for
more than one batch before other descriptors are examined.

`epoll_wait` returning `EINTR` simply continues. Any other error marks the
reactor failed rather than retrying: an `epoll` set that cannot be waited on is
not recoverable.

### Read path

`handle_read` receives into the ring buffer's contiguous writable span — no
intermediate stack buffer, so the bytes are copied once, from the kernel. At the
end of the ring the span shrinks to the contiguous remainder and the next `recv`
continues at the wrapped start, so a read is never split across the wrap point.

`parse_frames` then walks complete frames within the budgets (64 KiB and 256
frames per pass) and consumes them one at a time. A header that is only partly
present sets `frame_started_at_ms` once and returns; a frame whose declared
length exceeds the ring buffer is a protocol violation and ends the connection.

### Write path

Writes go through one drain function that builds up to two `iovec`s from the
ring buffer's spans and issues a single `sendmsg(MSG_NOSIGNAL)`. `MSG_NOSIGNAL`
is what keeps a write to a peer that reset from killing the process.

`frames_sent` and `bytes_sent` move when a frame's last byte leaves the ring
buffer for the kernel, not when the frame is queued — an abort that discards
queued output must not leave the counter claiming bytes that never existed.

Two paths reach the drain. On the owning reactor, `send_to` writes directly into
`wbuf` and arms `EPOLLOUT`; from anywhere else the frame is copied and queued,
and the owner drains it after `process_pending`. Both paths count at the same
point, which is why the two cannot disagree.

### Task and connection queues

Cross-thread work is split into two queues behind the same `pending_mutex_`:

- `pending_tasks_` holds `timed_task{queue_task, enqueued_at}`, where
  `queue_task` is a `std::variant` over five task types — send, close,
  finish-peer-closed, drain-input, park-close — dispatched through a table built
  from the variant's own alternative list. A task type without a handler fails
  to compile, and a reordered table is not representable.
- `pending_conns_` holds `new_conn_task` (`fd_guard`, peer, id, `admission_ticket`,
  `accepted_ms`). `server`'s accept path hands batches to
  `submit_new_connections`; a standalone host (or test) can hand one socket to
  `submit_new_connection`, which stamps `accepted_ms = now_ms()` at submission
  so handoff latency is never charged to the peer's idle deadline. Registration
  later initialises `last_recv_ms` from `accepted_ms`.

Both share one capacity per reactor, which scales with the connections that
reactor can be asked to serve (`max_connections / reactor_run_count` with a
floor, using the construction-time snapshot's `reactor_run_count`), because a
broadcast to every connection lands entirely on one queue at a time. Data
frames stop 64 slots short of the cap; that reserve is what lets
close/drain/park/new-connection tasks still be admitted while a reply flood has
filled the rest. New connections also check `env_.run.running()` and
`running_` before enqueueing.

### Read backpressure

`pending_bytes` is the output credit. When it reaches
`read_high_watermark_bytes`, `parse_frames` stops at a frame boundary and
`pause_read` re-applies the interest without `EPOLLIN`, so TCP — not the
reactor — slows the sender. The drain resumes reading at the low mark, either
inline (after a write) or from `do_tick` when the last decrement happened on a
caller thread. `schedule_read` refuses while paused, so a paused connection
cannot keep the loop on a zero-timeout `epoll_wait`.

Two exemptions keep the pause honest: `frame_assembly_timeout_ms` does not fire
while paused (the incomplete frame is waiting on us, not dribbling), and the
idle sweep uses `max(last_recv, last_drain_progress)` so a slow-but-reading peer
is not reclaimed. A close request lifts the pause; `close_input_bytes` bounds
the drain rounds, and after the park only the peer's FIN or `close_linger_ms`
bounds input.

### Close machinery

The three closing entry points differ in one thing: who owes what to whom.

- `close_connection` from the application marks `closing`, then drains whatever
  the peer already sent (so its last request is still answered) before the FIN.
- A peer FIN with output still owed parks the connection: ours goes out, then a
  bounded wait for theirs.
- An error path skips all of it and requests RST through `SO_LINGER{1,0}`, on
  the grounds that a half-processed stream is worse than a reset.

Every terminal transition funnels into `teardown_closed`, which unschedules the
descriptor, removes it from both maps, deletes it from the `epoll` set, closes
it, and appends a `closed_conn` record. The callback itself runs later, in
`flush_close_callbacks`, from a batch swapped out of `pending_closes_` — that
swap is why a callback can call `stop()` without the connection's destructor
running underneath it.

### Failure handling inside the loop

A throw from anywhere in the iteration is caught at loop scope, and a
non-`EINTR` backend `wait` failure calls `env_.host.reactor_failed(this)` and
breaks immediately (a throw reaches `reactor_failed` in the `catch` block).
Either way the loop then publishes final stats, sets `running_ = false` under
`pending_mutex_` so submissions are refused, and runs `cleanup(...)` which
aborts (RST) every connection it still owns. The close-reason string is
`"reactor failure"` if `dead_` is set — which `server::on_reactor_failed` sets —
and `"server shutdown"` otherwise; both paths reset the sockets. The reactor
itself never sets `dead_` and never increments `reactor_failures`: failure
policy (count it, quarantine, decide whether it was the last live one) belongs
to the host. What `reactor_failed` means is therefore the host's decision:

- Under `server`, `on_reactor_failed` publishes `dead_` (on the reactor and its
  `reactor_slot`, clearing `stalled`), increments `reactor_failures`,
  decrements `live_reactors_`, and calls `fail()` only if that decrement returns
  1. `live_reactors_` was set to the reactor-set size before any reactor thread
  started (a refused `start()` is subtracted back). Until the last reactor
  fails, `env_.run.running()` stays true and the surviving reactors keep
  serving. The host wakes the accept thread, which owns reaping: it skips the
  dead reactor in `pick_reactor()`, joins it via `stop()` (closing its poller
  and wake fd), and removes it from rotation. The server's lifecycle state is
  deliberately left alone, so a concurrent `start()` verdict is never rewritten
  by a reactor crash.
- Under a test or custom host, `reactor_failed` records the notification and
  applies whatever policy the host wants (I6 uses a counting fake host and
  observes `reactor_failures == 0` and `dead_ == false`, with the connection
  still reset). The reactor's loop also ends whenever `env_.run.running()`
  turns false or its `stop()` is called, without reporting a failure (I8).

Close-side callbacks are narrower: each invocation is caught separately,
counted in `callback_exceptions`, and does not suppress the other notification.
Stop requests go through the same seam: `reactor::stop()` from a callback of
`env_.owner` (`in_callback_of(env_.owner)`) only calls
`env_.host.stop_requested()` and returns; on an external thread it stops and
joins the reactor thread.

## Dependencies

- **Internal**: `connection`, `ring_buffer`, `server_stats` (by reference),
  `reactor_env` / `reactor_host` / `reactor_settings` / `run_view` /
  `reactor_faults`, `callback_scope`, `buffer_pool`, `sweep_cursor`.
  It does **not** depend on `server` (only `friend class server` for
  `server`'s internal setup and fast-path checks).
- **External**: `epoll`/`eventfd` through `io_backend` by default, `recv`,
  `sendmsg`, `shutdown`, `setsockopt`, `clock_gettime` via `steady_clock`.
  `accept4` belongs to `server`'s accept thread, not to `reactor`.

## Testing

`verify/suites/close_semantics.cpp` is the suite for close machinery: it drives
FIN and RST sequences, close under write backpressure, half-close, counter
accuracy and `stop_gracefully`. `verify/suites/backpressure.cpp` forces
queue-full and credit-limit refusals. `verify/suites/reactor_spread.cpp` asserts
that connections land on distinct reactors. `verify/suites/reactor_isolated.cpp`
drives a reactor without `server`, `verify/suites/handler_pool.cpp` pins the
pool, and `verify/suites/settings_snapshot.cpp` pins the settings snapshot. See
[`verification.md`](verification.md).

## Known gaps

These were found in review and are not fixed at the time of writing (except
those explicitly marked closed). They are recorded here because a reader of
this document is likely to be the person who fixes them.

1. **Allocation inside `noexcept` functions terminates the process.**
   `do_tick` builds three vectors of `shared_ptr` per tick and `stop_gracefully`
   snapshots connection ids; both are `noexcept` and neither guards the
   allocation, so a `bad_alloc` there ends the process.
   ~~`handler_worker` inserting into a set and a deque was a third instance~~ —
   closed by the extraction into `handler_pool`: `handler_pool::offload` wraps
   its map/deque allocation in `try`/`catch` and returns `false` on failure, and
   the worker loop itself performs no throwing allocation per task.
2. ~~**`offload` can return `false` after the task was queued.**~~ **Closed by
   the `handler_pool` extraction:** `offload` now increments `queued_` only
   after `hc.queue.push_back` succeeds, and its `catch` block erases a newly
   inserted `handler_conn` entry whose queue is still empty. The ready-list
   links and `in_ready`/`active` flags are plain pointer/bool updates that do
   not allocate or throw, so a task is never left queued without being
   reachable on the ready list.
3. **`stop_gracefully` can report success after an abort.** Its `drained` flag
   only checks that the connection table and the admission count are empty,
   which a linger-expired abort satisfies as well. `stats().aborted` is the only
   signal that distinguishes the two.
4. ~~**The `RLIMIT_NOFILE` budget under-counts descriptors.** It assumed
   `max_connections + 64`, but each reactor needs two descriptors of its own.~~
   **Closed by the hardening pass:** the budget is now
   `max_connections + 2 × (1 + reactors) + 16`.

## Potential improvements

- Replace the three tick vectors with reused members, which removes both the
  per-tick allocation and the terminate risk in one change.
- Make the close notification path allocation-free by reserving capacity when a
  connection is admitted, rather than when it closes.
- Give `stop_gracefully` a tri-state result, or a separate `aborted_during_drain`
  flag, so callers can tell "clean" from "forced" without reading counters.
