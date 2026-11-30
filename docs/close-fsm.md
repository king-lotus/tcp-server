# close_fsm — extract the graceful-close protocol

Status: **superseded** · 2026-11-09. The design below was implemented and later
replaced by `conn_machine`; see [`conn-fsm.md`](conn-fsm.md) for the current
state machine and its generated transition table. This document is kept as the
record of why the close protocol was extracted in the first place.

## Context

The close protocol is the single most fragile part of `include/tcp-server-mt.h`. Nine
rounds of review, a reproduced use-after-free, and a bad_alloc-on-close all trace to
this path. Its state is ten fields of `connection` (377–536) and its transitions are
nine methods of `sub_reactor` (close_conn 2282, park_close 2310, drain_input_then_close
2373, finish_peer_closed 1968, try_begin_write_shutdown 1926, teardown_closed 2470,
discard_pending_output 2249, finish_close 2536, flush_close_callbacks 2543). There is
no single interface: to reason about one close you must hold the whole struct and the
whole reactor in your head.

This spec defines `close_fsm`, a **pure state machine** that owns the close state and
*decides* the next action; the reactor performs the action and feeds the result back.

## Goals / non-goals

**Goals**

- Concentrate the close invariants (the `fin_sent`-vs-`closing` split, the one-round
  deferral, the `close_input_bytes` budget, the close timestamp the linger deadline
  measures from) behind one small seam.
- Make the close protocol unit-testable without a live socket.
- Make the reactor's nine close methods thin callers of one state machine.

**Non-goals**

- No change to wire behaviour: FIN-vs-RST, mid-close reads, and counter closure stay
  identical. `close_semantics` must pass unchanged.
- No change to the event loop, the frame protocol, the rx/tx halves, or the task queue
  mechanism.
- No change to the public API (`close_connection`, `stop_gracefully`, `send_to`, stats).

## Constraints (non-negotiable)

1. **`noexcept`.** Every transition is `noexcept`; no exceptions.
2. **No allocation.** The FSM's transitions must not heap-allocate. The close path "is
   the one that gets walked when memory is tight" — the one allocation it needs (the
   deferred-callback entry) stays in the reactor, already guarded by `try/catch`.
3. **Thread contract.** Non-atomic FSM state is reactor-thread-only. The cross-thread
   atomics `close_requests`, `is_closed` (and `pending_bytes`, which the FSM only
   reads) keep their current visibility.
4. **One owner.** One reactor thread owns a `close_fsm`, exactly as it owns the
   connection today.

## The module

`close_fsm` is a struct nested in (or owned by) `connection`. It replaces the ten
close fields and the decision logic in the nine methods.

### State it owns

| field | type | replaces |
|---|---|---|
| `closing` | `std::atomic<bool>` | `connection::closing` |
| `close_requests` | `std::atomic<uint32_t>` | `connection::close_requests` |
| `close_wanted` | `std::atomic<bool>` | queue-refused close, retried by `do_tick` |
| `fin_sent` | `bool` | `connection::fin_sent` |
| `deferred_round` | `enum { none, close, peer_closed }` | `connection::deferred_round` |
| `draining_input` | `bool` | new: the close's serving window (suppresses the read high-water pause) |
| `close_input_bytes` | `int64_t` | `connection::close_input_bytes` |
| `close_started_at_ms` | `int64_t` | `connection::close_started_at_ms` |
| `is_closed` | `std::atomic<bool>` | `connection::is_closed` |

The cross-thread atomics `close_requests` and `is_closed` move into the FSM but keep
their atomicity and memory orders; `pending_bytes` stays on `connection` (the FSM
reads it, never writes it).

### Read-only view

The FSM holds non-owning pointers to the three things it reads to decide:

- `wbuf` — emptiness gates the FIN (`try_begin_write_shutdown` refuses to FIN over
  bytes still in `wbuf`).
- `rbuf` — readable bytes decide whether input is still owed.
- `pending_bytes` — non-zero means replies are still queued behind the close.

Reading these is a pure observation, so this stays consistent with "decide, don't
act". The FSM never writes them; the reactor owns all mutation.

## Interface

```cpp
enum class close_action {
    none,
    drain_input,         // serve buffered input (run handle_read)
    drain_wbuf,          // move wbuf into the kernel
    drain_complete,      // wbuf drained empty: the close decision is next
    send_fin,            // shutdown(SHUT_WR)
    defer_drain_input,   // queue one more input-serving round
    defer_park,          // queue one park round (replies land first)
    defer_peer_closed,   // queue one peer-closed round
    close_graceful,      // teardown, orderly
    close_abort,         // teardown, RST
};

class close_fsm {
  public:
    close_action on_request();                              // public close / stop_gracefully
    close_action on_graceful();                             // internal graceful close
    close_action on_input_drained(int served, int64_t dealt);
    close_action on_input_defer_failed();                   // after the input-defer hand-off failed
    close_action on_drain_result(drain_outcome r);
    close_action on_peer_fin();
};
```

`drain_outcome` is reused unchanged: `drained / stalled / dead / error`. The
shutdown result, the linger deadline, and the abort path do not have their own
FSM events: `try_begin_write_shutdown` and `close_conn(..., graceful=false)` are
reactor effects, not decisions, so they are called inline by the reactor rather
than returned as an action.

## State machine

```mermaid
stateDiagram-v2
    [*] --> OPEN
    OPEN --> DRAINING_INPUT : on_request() / drain_input
    OPEN --> PARKED : on_graceful() / drain_wbuf
    DRAINING_INPUT --> DRAINING_INPUT : on_input_drained / defer_drain_input
    DRAINING_INPUT --> PARKED : on_input_drained / drain_wbuf (or defer_park)
    PARKED --> PARKED : on_drain_result(stalled) / none
    PARKED --> FIN_SENT : on_drain_result(drained) / drain_complete, then shutdown
    PARKED --> CLOSED : on_drain_result(dead|error) / close_abort
    FIN_SENT --> CLOSED : on_peer_fin / close_graceful
    PARKED --> CLOSED : on_peer_fin / close_graceful (or defer_peer_closed)
    DRAINING_INPUT --> CLOSED : close_conn(false) / close_abort
    PARKED --> CLOSED : close_conn(false) / close_abort
    FIN_SENT --> CLOSED : close_conn(false) / close_abort
    OPEN --> CLOSED : close_conn(false) / close_abort
    CLOSED --> [*]
```

### Transition table

| state | event | action | next state |
|---|---|---|---|
| OPEN | `on_request()` | `drain_input` (even if rbuf is empty: the read still runs once) | DRAINING_INPUT |
| OPEN | `on_graceful()` | `drain_wbuf` | PARKED |
| DRAINING_INPUT | `on_input_drained(served>0, more buffered, budget left)` | `defer_drain_input` | DRAINING_INPUT |
| DRAINING_INPUT | `on_input_drained(served==0, pending_bytes>0, first time)` | `defer_park` | PARKED |
| DRAINING_INPUT | `on_input_drained(served>0, nothing buffered, first time)` | `defer_park` (the queued park round drains) | PARKED |
| DRAINING_INPUT | `on_input_drained(otherwise)` | `drain_wbuf` | PARKED |
| PARKED | `on_drain_result(stalled)` | `none` (EPOLLOUT resumes) | PARKED |
| PARKED | `on_drain_result(drained)` | `drain_complete` (reactor then `shutdown`; on failure the linger deadline ends it) | FIN_SENT or PARKED |
| PARKED | `on_drain_result(dead \| error)` | `close_abort` | CLOSED |
| PARKED | `on_peer_fin()` with wbuf non-empty | `none` (drop read interest, handle_write resumes) | PARKED |
| PARKED | `on_peer_fin()` with wbuf empty, `pending_bytes>0`, no round owed | `defer_peer_closed` | PARKED |
| PARKED | `on_peer_fin()` with wbuf empty, `pending_bytes>0`, close round still owed | `defer_peer_closed` (the queued park task runs first; the round is taken over, not read as spent) | PARKED |
| PARKED | `on_peer_fin()` with closing and nothing owed | `send_fin` | FIN_SENT |
| PARKED | `on_peer_fin()` otherwise | `close_graceful` | CLOSED |
| FIN_SENT | `on_peer_fin()` | `close_graceful` | CLOSED |

The `on_peer_fin()` rows condense `finish_peer_closed`: the epoll
interest-registration dance that parks a half-closed connection is a reactor effect,
not an FSM decision — the FSM returns `none`, and the reactor keeps the exact epoll
handling (including the `ENOENT` recovery path). The linger deadline and the abort
path (`close_conn(..., graceful=false)`) are reactor effects too, not FSM events.

## Reactor contract

Each action maps to one reactor effect. The FSM decides **which**; the reactor does
**it** and feeds the result back.

| action | reactor does |
|---|---|
| `none` | nothing; the next event comes from epoll/tick |
| `drain_input` | run `handle_read` (with its read/frame budgets); feed `on_input_drained(served, dealt)` |
| `drain_wbuf` | `drain_wbuf_to_socket`; feed `on_drain_result(...)`; arm EPOLLOUT on `stalled` |
| `drain_complete` | wbuf is empty: `try_begin_write_shutdown` (park_close) or the peer_closed/closing decision (handle_write) |
| `send_fin` | `shutdown(fd, SHUT_WR)`; `disarm_write` on success |
| `defer_drain_input` | enqueue `drain_input_task{id}`; on queue-full, re-decide via `on_input_defer_failed` |
| `defer_park` | enqueue `park_close_task{id}`; on queue-full, park now |
| `defer_peer_closed` | enqueue `finish_peer_closed_task{id}`; on queue-full, teardown |
| `close_graceful` | `teardown_closed(..., graceful=true)` |
| `close_abort` | `teardown_closed(..., graceful=false)` (RST via `SO_LINGER{1,0}`) |

**Request delivery.** `close_connection` counts the request first, then tries
the reactor queue. If a full queue refuses it, `close_wanted` records the
request on the FSM and `do_tick` performs the same drain-then-close one tick
later; the close is delayed, not lost. If the reactor or server has stopped
accepting instead, the call returns `false` and shutdown cleanup owns the
teardown. A connection that is already `closing` needs no retry. Read-side backpressure is overridden by a close: `drain_input_then_close`
and `park_close` resume reading, the drain round sets `draining_input` so the
high-water pause cannot reapply before the first buffered frame is served. The
existing `close_input_bytes` budget bounds the drain rounds; after the park,
only the peer's FIN or `close_linger_ms` bounds further input. Replies the
drain produces still meet the normal
`send_to` ceiling: a frame over it is refused as `overloaded` (counted), not
silently lost to a teardown.

### What a close answers while reads are paused

`close_input_bytes` is measured from `rbuf` when the request is dequeued, and
from nothing else. Bytes the kernel still holds at that point are not in the
budget: the drain's own round pulls at most one read budget (64 KiB / 256 frames)
of them into service, and `draining_input` exempts that round from the output
watermark. The connection's ordinary read continuation may serve more before the
park lands. Once the park sets `closing`, the high watermark no longer applies:
fresh input is still parsed and handed to the handler (its replies are refused)
until the peer's FIN or `close_linger_ms` ends the connection. Neither the
drain round nor the continuation is a promise.

The widest case is the one `draining_input` exists for: a connection that was
read-paused. The pause exists precisely to leave bytes in the kernel, so at close
time most of the backlog is exactly the part that is not counted.

Measured (`verify/evidence/probe_close_while_paused.cpp`, one reactor, 4000
requests waiting in the kernel of a paused connection): 4000 frames parsed and
handed to the handler, **256 replies on the wire, then FIN** — no RST,
`aborted` 0, `bytes_dropped` 2808. The other 3744 were handled and never reached
the wire. `frames_recv` and the peer's byte count disagree by design; only the
second one is a promise, because on the wire "handled" and "answered" are
different events.

Counting the kernel buffer would mean `FIONREAD` on every close; draining it
would make the close wait on a pipe the peer controls, with `close_linger_ms` as
the only deadline left. Both turn "we are done with this peer" into a decision
the peer makes.

**Where the side effects stay** (all in the reactor, none in the FSM):

- `unregister_conn` (epoll DEL + fd close), `discard_pending_output` (byte accounting),
  stats bumps (`closed`, `aborted`, `bytes_dropped`, `frames_dropped_on_close`,
  `epoll_ctl_errors`), `on_connection_closed`, `admission.reset()`, and the deferred
  callback queue (`pending_closes_` → `flush_close_callbacks`).

## Migration plan

Extract in slices, keeping `close_semantics` green after every slice. The FSM starts
as a plain struct holding the fields; behaviour moves into it one method at a time.

1. **Introduce `close_fsm`** as a nested struct holding the ten fields (rename nothing
   yet; `connection` delegates to `fsm.closing`, etc.). Pure mechanical move.
2. **Move the pure decisions** — `try_begin_write_shutdown`'s emptiness check, the
   `deferred_round` bookkeeping, the `close_input_bytes` budget, and the
   `close_started_at_ms` stamp the linger deadline measures from — into `on_*`
   methods that return the action enum. The nine methods become thin callers that
   perform the returned action. `do_tick` still computes the deadline itself.
3. **Remove the scattered flags** once no reactor code reads them directly.
4. **Add the unit tests** (below) alongside, and run `verify/run.sh` (plain + ASan +
   TSan) after each slice.

No step changes wire behaviour; `close_semantics`, `idle_semantics`, `ping_pong`,
`backpressure`, and `fault_injection` must pass unchanged throughout.

## State axes and debug invariants

`connection` does not have a single state variable. It has four independent
axes: interest (`write_armed`, `read_paused`, `read_pending`), transport (`fd`,
`peer_closed`), close (`fsm.closing`, `fsm.fin_sent`, `fsm.deferred_round`) and
activity (`fsm.draining_input`). Folding them into one enum would produce a
state per product of the axes, most of them legal, and the result would be
harder to verify than the fields it replaced. What is worth writing down is the
smaller set of combinations that must never be observed:

- a paused connection left on the read continuation list (a level-triggered
  spin), or a paused connection after the peer's FIN;
- a `peer_closed` round owed when the connection has not seen a FIN;
- our FIN with `closing` false, or with bytes still in `wbuf` (a truncated
  stream presented as a clean close);
- write interest, a read continuation or `closing` left behind on a detached
  descriptor, where a recycled fd could inherit them.

`connection::state_violation()` is a pure, always-compiled checker for those
rules; `check_invariants()` aborts on them in debug builds and is compiled out
under `NDEBUG`. A `state_guard` at the top of each function that moves an axis
checks both entry and exit, so all return paths are covered. Legitimate
intermediate states are documented in the checker rather than asserted away:
a rejected connection closes its fd before marking itself closed, a paused
connection can be torn down while still paused, EPOLLOUT can stay armed just
after our own FIN, and a handler can tear a connection down while a close drain
round is still on the stack.

The closed-enum machine makes an illegal combination unrepresentable rather
than merely rejected: every state has an enumerator and nothing else does.
`verify/suites/tcp_server_fsm_test.cpp` checks the 77 states, every generated
cell, the payload plumbing, the oracle, and the previous implementation; the
action-only transition table for `close_fsm` stays in
`verify/suites/close_semantics.cpp`.

## Tests

**Surviving (integration, unchanged):** `close_semantics` (FIN-vs-RST, mid-close
reads, counter closure), `idle_semantics`, `ping_pong`, `backpressure`, `fault_injection`.

**New (unit, no socket):** `run_close_fsm_unit_cases()` in `verify/suites/close_semantics.cpp`
drives `close_fsm` directly with a fake `wbuf`/`rbuf`/`pending_bytes` view and
asserts the returned action:

- `on_request` → `drain_input`, and it measures `close_input_bytes` from rbuf.
- `on_input_drained(served>0, more buffered, budget left)` → `defer_drain_input`.
- `on_input_drained(served>0, nothing buffered)` → `defer_park` (the queued park round drains).
- `on_input_drained(served==0, pending_bytes>0)` → `defer_park` (one round only).
- `on_input_drained` twice → the one-round rule: no second defer for the same round.
- `on_input_defer_failed` after a `defer_drain_input` enqueue failure → `defer_park`; with a `peer_closed` round already owned → `none`.
- `on_drain_result(drained)` → `drain_complete`; `(stalled)` → `none`.
- `on_drain_result(dead)` / `(error)` → `close_abort`.
- `on_peer_fin` with wbuf non-empty → `none`.
- `on_peer_fin` with wbuf empty + pending_bytes>0 → `defer_peer_closed` (first time only).
- `on_peer_fin` while the close's `defer_park` round is still owed → `defer_peer_closed` (the owed round is taken over, not treated as spent).
- `on_peer_fin` with closing and nothing owed → `send_fin`.
- `on_peer_fin` otherwise → `close_graceful`.

**Integration:** `watermark` case B2 closes a read-paused connection with a
backlog still in rbuf and asserts that every buffered request is answered before
the FIN; case B alone only asserted the FIN.

## Out of scope / follow-ups

- Decomposing the rest of `connection` into rx/tx/close (candidate 2).
- The `pending_bytes` credit ledger (candidate 3).
- Replacing the intrusive read-continuation list (candidate 4).
