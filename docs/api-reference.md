# API reference

`include/tcp-server.h` is the whole library: one header, no translation unit
to link, no third-party dependency. This document covers the surface it exposes
— the config struct, the server class, its three callbacks, `send_result`, and
`server_stats` — and the behaviour a caller is entitled to rely on. It applies
from revision `33f0479` onward; the header is authoritative if the two disagree.

For why the internals are shaped this way, see
[`architecture-zh.md`](architecture-zh.md). For how the behaviour is asserted,
see [`testing.md`](testing.md).

## Requirements

Linux (the implementation uses `epoll` and `eventfd`), C++17, and `-pthread`.
Compile with `-I<repo>/include`.

## Threading model

- **One accept thread plus N reactors.** Each reactor runs on its own
  thread and owns the connections assigned to it.
- **A message handler runs on the reactor that owns the connection.** Frames
  from one connection are therefore handled serially and in order; different
  connections, on different reactors, are handled concurrently.
- **`send_to`, `close_connection` and `offload` may be called from any thread**,
  including from inside a handler. A send issued on the owning reactor writes
  straight into the write buffer; from anywhere else it is queued to the owner
  with a wakeup.
- **`start`, `stop`, `stop_gracefully` and `wait` belong to one controlling
  thread.** `start`, `wait` and destroying the server cannot be called from a
  server callback: callbacks run on threads the server owns and cannot join
  them. Calling `stop()` or `stop_gracefully()` from a callback only requests
  shutdown and returns; the controlling thread still has to call `stop()`.
- **The library installs no signal handler.** Shutdown is started by the
  application: its `SIGINT`/`SIGTERM` handling has to hand off to the control
  thread (a flag or a self-pipe), which then calls `stop_gracefully()` or
  `request_stop()`. A lifecycle call is not safe from a signal handler itself.

## Wire protocol

Every frame is an 8-byte big-endian header followed by up to 64 KiB of payload.

| Offset | Size | Field | Value |
|---:|---:|---|---|
| 0 | 2 | magic | `0xEB90` |
| 2 | 2 | type | `1` DATA, `2` PING, `3` PONG |
| 4 | 4 | length | payload bytes, ≤ 65536 |
| 8 | length | payload | opaque to the library |

- The largest legal frame is 65544 bytes; `send_to` refuses a larger payload
  before it touches the socket.
- A **PING** is answered by the library with an empty PONG and is not delivered
  to the handler.
- A **PONG** is consumed silently.
- **The type space is closed: `1`, `2`, `3`, and nothing else.** Any other value
  says the peer speaks a different protocol, not that its stream is corrupt, so
  the frame is not delivered: the connection is closed with
  `unknown frame type`, with a reset rather than a FIN, and
  `unknown_frame_types` is incremented. The decision needs only the header, so
  it is made as soon as those eight bytes arrive, not after the declared
  payload does; a connection paused by read backpressure parses nothing, this
  header included, until it resumes. The payload is left unread — once the
  type is unknown, the rest of the stream is unknowable, and there is nothing
  to resynchronise to.
- An application that needs its own opcodes should carry them in the DATA
  payload (one byte gives 256, two give 65536). That keeps the type space
  something the library can validate on the peer's behalf.
- `config::allow_unknown_frame_types` restores the older behaviour, where every
  other type was delivered to the message handler as if it were DATA. It is
  **off by default**, and turning it on is a trust decision the application
  takes: nothing authenticates the peer in front of this entry point, so an
  unknown type reaching the handler is untrusted input selecting an application
  code path.
- A bad magic, an over-length frame, an unknown type, a ring buffer too small to
  hold the frame, or a received frame that cannot be answered (see [close
  reasons](#close-reasons)) ends the connection with a reset rather than a
  partial delivery.
- The inline pure function `decode_header(const uint8_t*, size_t, bool
  allow_unknown_types)` makes those header decisions without a socket, a
  connection or a counter. It returns a `decoded_header` whose `status` is one
  of `need_more`, `ok`, `bad_magic`, `unknown_type`, `frame_too_large`; `type`
  and `len` carry a value only when the status is `ok`. The check order —
  magic, then type, then length — is part of the protocol. `parse_frames`
  maps the status onto a close reason and a statistic. Because the function is
  pure, its decisions are asserted directly, without a socket.

## Quick start

```cpp
#include "tcp-server.h"

#include <cstdio>

int main() {
    tcp_server::server::config cfg;
    cfg.port = 9000;                 // 0 lets the kernel pick one

    tcp_server::server server(cfg);

    // Echo. Runs on the reactor that owns the connection.
    server.set_message_handler(
        [&server](uint64_t id, const uint8_t* data, size_t len) {
            (void)server.send_to(id, data, len);
        });

    server.set_close_handler(
        [](uint64_t id, const std::string& peer, const char* reason) {
            std::printf("conn %llu (%s) closed: %s\n",
                        static_cast<unsigned long long>(id), peer.c_str(),
                        reason);
        });

    if (!server.start()) return 1;
    std::printf("listening on %u\n", server.port());

    // The application's own control loop runs here. On shutdown:
    const bool drained = server.stop_gracefully(5000);
    return drained ? 0 : 2;
}
```

## `config`

Set fields on the struct, then pass it to the constructor. The configuration is
validated by `start()`; nothing is checked at construction.

| Field | Default | Effect |
|---|---|---|
| `bind_addr` | `"0.0.0.0"` | Listen address. Defaults to every interface. |
| `port` | `0` | Listen port. `0` asks the kernel to choose; read `server.port()` afterwards. |
| `backlog` | `1024` | `listen()` backlog. Must be > 0. The kernel may cap it (`somaxconn`). |
| `reuse_port` | `false` | Sets `SO_REUSEPORT`. Off by default: with it on, a second process can bind the same port and the kernel load-balances connections between them. Limits, stats and connection ids are per process; use an explicit port (not `0`) across processes. |
| `num_reactors` | `0` | Reactor threads. `0` means `hardware_concurrency()`; capped at 64. |
| `max_connections` | `10000` | Admission ceiling. A connection over it is accepted and immediately closed, counted in `rejected`. The memory this implies is bounded separately by `max_total_buffer_bytes`. |
| `max_total_buffer_bytes` | `0` | Ceiling on buffer bytes **attached** connections may reserve. `0` means `max_connections × (rbuf_capacity + wbuf_capacity)`. Buffers attach lazily (rbuf on first read, wbuf on first send), so idle connections reserve 0 bytes; an attach past the ceiling is refused and counted in `buffer_budget_rejections`. `start()` refuses a value below one connection's full buffers. |
| `buffer_idle_detach_ms` | `60000` | Return an empty rbuf/wbuf to its pool after this long without inbound or drain activity. `0` keeps attached buffers for the connection's lifetime; a detached buffer re-attaches on demand. Must be ≥ 0. |
| `max_connections_per_ip` | `0` | Most live connections one peer address may hold; `0` is unlimited. IPv6 is keyed by `/64`, because the low 64 bits are chosen by the peer. Rejections are counted in `ip_rejections`. |
| `idle_timeout_ms` | `120000` | Close a connection after this long with **no activity**, where activity is bytes received *or* bytes drained to the peer: a connection paused by backpressure is not receiving by design, and a slow reader is not idle. Must be > 0. |
| `tick_ms` | `500` | Granularity of every deadline and the period of the deadline sweep. Must be > 0; a tick coarser than a deadline makes that deadline late, and `start()` warns. When the reactor keeps up with its event batches, a deadline fires within one tick. A long handler batch, or many deadlines expiring at once (the sweep's per-iteration catch-up is bounded), can make a sweep cycle span several ticks; a deadline can then be late by more than one tick. |
| `stall_timeout_ms` | `0` | Watchdog for a reactor alive but not completing a loop iteration for this long. 0 disables it; otherwise it must be at least `max(100, 2 × tick_ms)`. One iteration is `tick_ms` in `epoll_wait` plus the loop body (event batch, pending tasks, `do_tick`), so a timeout just over `tick_ms` reports healthy reactors; it must also exceed the longest expected body. With the watchdog on, the accept thread samples at least every `min(500 ms, timeout/2)`, so a stall shorter than the timeout plus one sample can fall between samples. A stall has two effects, both on the accept side: the episode is counted once (`reactor_stalls`) and logged, and the reactor stops receiving **new** connections (`reactor_stall_skips`) until it has made progress for a full timeout window again. Its existing connections are not touched, and the server is never stopped. |
| `frame_assembly_timeout_ms` | `0` | Deadline for one frame, measured from its first byte. `0` means 5 × `idle_timeout_ms`. Must be ≥ 0. |
| `allow_unknown_frame_types` | `false` | Deliver a type outside `1`/`2`/`3` to the message handler as DATA instead of closing the connection. See [wire protocol](#wire-protocol). |
| `latency_histograms` | `false` | Opt in to the three `server_stats` latency histograms below. Off by default: when enabled, the reactor takes clock readings around handler calls, queued-task dispatch and timer expiries, and increments atomic buckets. The flag is read once in `start()` and is fixed for the run. |
| `rbuf_capacity` | `65544` | Per-connection read buffer. Must be ≥ 65544: a smaller one cannot hold a legal maximum frame. |
| `wbuf_capacity` | `65544` | Per-connection write buffer. Must be ≥ 8. |
| `max_pending_bytes` | `65544` | Ceiling on bytes accepted for one connection but not yet written. Clamped down to `wbuf_capacity` by `start()`. |
| `socket_send_buffer_bytes` | `0` | Caps `SO_SNDBUF` on each accepted socket; `0` leaves the OS default. A smaller buffer makes backpressure engage sooner and bounds the kernel memory one connection can pin. |
| `read_high_watermark_bytes` | `0` | Above this pending-output level the reactor stops reading and drops `EPOLLIN`, which is what lets TCP push back on a peer that writes faster than it reads. `0` means 3/4 of the effective `max_pending_bytes`. |
| `read_low_watermark_bytes` | `0` | Reading resumes below this level. `0` means half the high mark. Explicit values must satisfy `0 < low < high ≤ max_pending_bytes`. |
| `write_budget_bytes` | `262144` | Most bytes written to one socket in a single drain before control returns to the reactor, so one fast sender cannot monopolise it. Must be > 0. |
| `close_linger_ms` | `5000` | Total budget for a graceful close, counted from the moment it is parked: drain the write buffer, send the FIN, then wait for the peer's FIN. Must be > 0. |
| `handler_threads` | `0` | Size of the optional offload pool. `0` disables `offload()` entirely; capped at 64. |
| `handler_queue_limit` | `8192` | Queued offload tasks across the whole server. Must be > 0 when `handler_threads > 0`. |

Helpers resolve the "0 means decide for me" fields for callers that need the
same numbers the server used: `resolved_reactor_count()`,
`resolved_frame_assembly_timeout_ms()`, `resolved_max_total_buffer()`,
`conn_buffer_bytes()`, and
`resolved_read_high_watermark()` / `resolved_read_low_watermark()`.
The last two are resolved after `start()` clamps `max_pending_bytes`, so they
are the values the reactors actually use.

## `server`

### Construction and destruction

```cpp
explicit server(config cfg) noexcept;
~server() noexcept;
```

Non-copyable. The destructor calls `stop()`, so destroying a running server is
safe **from the controlling thread**. It is not safe from a callback: the
threads it would have to join are the ones running the callback, and
`std::thread::~thread` terminates on a joinable thread. The destructor detects
that case and prints a diagnostic before the terminate happens.

Configure handlers before `start()` and do not replace them while running.

### Callbacks

```cpp
using message_handler    = std::function<void(uint64_t conn_id,
                                              const uint8_t* data, size_t len)>;
using conn_state_handler = std::function<void(uint64_t conn_id,
                                              const std::string& peer,
                                              bool open)>;
using close_handler      = std::function<void(uint64_t conn_id,
                                              const std::string& peer,
                                              const char* reason)>;
```

- `message_handler` — one complete DATA frame (or any unknown type). `data`
  points into a library-owned buffer (scratch space or the connection read
  buffer) and is borrowed for the call only. The pointer becomes invalid when
  the handler returns; a handler that needs the bytes later must copy them. A
  throw from this handler is caught and dropped; it does not close the
  connection.
- `conn_state_handler` — called with `open == true` when a connection is
  admitted and with `false` when it is gone. `peer` is `"host:port"`, borrowed
  for the call.
- `close_handler` — called once per closed connection, with a short reason
  string (see [close reasons](#close-reasons)). `reason` is borrowed and valid
  only for the call; it must not be stored.

Both close-side callbacks (the `false` transition and `close_handler`) are
**deferred**: they run on the owning reactor thread after the connection's
stack frame has unwound, which is what makes `stop()` from a callback safe. A throwing
close-side callback is contained: the exception is counted in
`callback_exceptions`, the other notification callback still runs, and the
server keeps serving.

The application is told about a close exactly once. If the notification cannot
be allocated, the connection still goes away and `close_callbacks_dropped`
records that the notification was lost.

### Handlers

```cpp
bool set_message_handler(message_handler h) noexcept;
bool set_conn_state_handler(conn_state_handler h) noexcept;
bool set_close_handler(close_handler h) noexcept;
```

Install before `start()`. Each returns `false` and leaves the handler unchanged
unless the lifecycle is fully `stopped`; the refusal is counted in
`handler_installs_refused`. The check is made under the same mutex `start()` and
`stop()` take, so a setter racing either one is refused rather than queued
behind it — which is also why a setter called from a callback cannot deadlock
`stop()`'s join. A caller that ignores the result keeps the old handler running,
and that is otherwise invisible: no callback fires, no error is reported, and
the code reads as though the install worked.

### Lifecycle

```cpp
bool start() noexcept;
bool stop_gracefully(int timeout_ms) noexcept;
void stop() noexcept;
void request_stop() noexcept;
void wait() noexcept;
```

**`start()`** binds, listens and starts the threads. It returns `false` — with
nothing running and no threads left behind — when the server is already
started, when called from a callback, or when the configuration is rejected:
`rbuf_capacity < 65544`, `wbuf_capacity < 8`, `max_pending_bytes < 8`,
`max_connections <= 0`, `tick_ms <= 0`, `idle_timeout_ms <= 0`,
`write_budget_bytes == 0`, `close_linger_ms <= 0`, `backlog <= 0`,
`frame_assembly_timeout_ms < 0`, `stall_timeout_ms < 0` or a positive
`stall_timeout_ms < max(100, 2 × tick_ms)`, `handler_threads < 0`,
`handler_threads > 64`, `handler_threads > 0` with
`handler_queue_limit == 0`, `max_connections_per_ip < 0`,
`max_total_buffer_bytes` below one connection's buffers, or read watermarks that
are not `0 < low < high ≤ max_pending_bytes`.

`start()` also inspects `RLIMIT_NOFILE`: it tries to raise the soft limit to the
hard limit, and warns when the limit is below
`max_connections + 2 × (1 + reactors) + 16` — the accept epoll/eventfd pair, one
epoll/eventfd pair per reactor, the spare descriptor and a small margin. When
the limit is tight, connections are still refused before `max_connections` is
reached; each refusal is counted in `accept_errors`.

**`stop()`** is immediate and abortive: stop accepting, close every connection,
join everything. Connections still holding queued output are torn down rather
than drained. Calling it twice is harmless. Called from a callback it only
requests shutdown and returns — the controlling thread must still call it.

**`stop_gracefully(timeout_ms)`** stops accepting, then asks every connection to
close gracefully, repeating for up to `timeout_ms` (polling every 10 ms) before
falling through to `stop()`. It returns `true` when no connections and no
admission reservations remain, `false` otherwise — including when it was called
from a callback, in which case it only requests shutdown. With `timeout_ms <= 0`
the drain window is empty and it falls straight through to `stop()`.

Note the exact condition behind that return value: the connection table and the
admission count are empty, which a connection aborted at the end of
`close_linger_ms` satisfies just as well as one that completed its FIN
exchange. A `true` result therefore means "nothing is left open", not "nothing
was reset"; `stats().aborted` is the counter that separates the two.

**`request_stop()`** asks a running server to shut down: it steps the lifecycle
state down and wakes the accept thread, without joining anything. It is safe
from a callback, as is `stop()` (which there only requests shutdown). Reactors
are not woken here, so one may take up to `tick_ms` to notice; the controlling
thread still has to call `stop()`, which wakes and joins them.

**`wait()`** blocks while the server is running, polling every 200 ms. It
returns once `is_running()` is false — including when the accept thread failed,
or when the last live reactor failed; either sets `failed`. `request_stop()`
also clears `is_running()` before the accept/reactor threads finish cleanup, so
`wait()` may return while those threads are still winding down; call `stop()`
to join them. A reactor that fails while another is still alive is quarantined
and does **not** make `wait()` return.

### Sending

```cpp
send_result send_to(uint64_t conn_id, const void* data, size_t len) noexcept;
```

Wraps `data` in a DATA frame and accepts it for sending. `len` must be ≤ 65536.

`ok` means **accepted**, not delivered: on the owning reactor the bytes are
already in the write buffer, elsewhere the frame is queued to the owner. A
shutdown, a reset, or a later write failure can still discard it — that is what
`bytes_dropped` counts.

| Result | Meaning |
|---|---|
| `ok` | Accepted: queued, or already in the write buffer. |
| `not_connected` | No such connection — never existed, or already torn down. |
| `closed` | The server is not running, or this connection is closing or closed. |
| `too_large` | `len > 65536`. |
| `overloaded` | The frame would exceed `max_pending_bytes`, the owner's queue is full, or the frame copy could not be allocated. |
| `invalid_argument` | `len > 0` with a null `data`. |

A `send_to` issued once a connection has parked its close (`closing`) returns
`closed` rather than `ok`, so a caller cannot queue a reply behind the FIN.
While a requested close is still draining buffered requests, a send racing
`close_connection()` may return `ok`; `ok` means accepted, not delivered, and
the close's drain decides whether the reply reaches the peer or is dropped.

```cpp
bool close_connection(uint64_t conn_id) noexcept;
```

Starts a graceful close: pending output is drained, then FIN, then the peer's
FIN is awaited — all within the single `close_linger_ms` budget, counted from
the moment the close is parked. Returns `true` when the close was accepted:
queued to the owning reactor, or — when that queue was at its cap — recorded in
`close_wanted` for the deadline sweep, which performs the same drain-then-close
when that connection's slice runs: within one tick when the reactor keeps up,
but a saturated reactor can take longer (the sweep cycle can span several
ticks). Returns `false` when there is nothing this call could close:
the server is not running, the connection is unknown, it has no owner, or the
owning reactor has stopped accepting (shutdown cleanup owns the connection from
then on). Repeated calls while a close is already requested are idempotent:
they return `true` and do not enqueue another close task, provided the owner is
still accepting; after the server or reactor enters its refusal lifecycle they
return `false`. A queue-full hand-off returns `true` but still increments
`close_requests_dropped`; a lifecycle refusal returns `false` and increments it
too, because that counter is the queue-pressure signal, not a lost-close count.

A close answers what it promised and no more. What it serves is the input already
in the read buffer when the request is dequeued — the `close_input_bytes` budget
— plus, at most, one read round (64 KiB / 256 frames) pulled out of the kernel
receive buffer while that round runs. That round is exempt from the high-water
pause; the connection's ordinary continuation before the park is not, so output
backpressure can still stop it early. Requests still in the kernel buffer past
that are parsed and handed to the message handler once the close parks:
`closing` lifts the high-water check, their replies are refused, and only the
peer's FIN or `close_linger_ms` ends the connection. Measured
(`verify/evidence/probe_close_while_paused.cpp`): 4000 requests sitting in the
kernel of a read-paused connection, 256 answered, then FIN — while
`frames_recv` accounted for all 4000. Both numbers are real; only the second is
a promise. A connection that was read-paused is where the gap is widest, because
the pause exists precisely to leave bytes in the kernel.

```cpp
bool offload(uint64_t conn_id, std::function<void()> fn) noexcept;
```

Runs `fn` on the `handler_pool` member (`handlers_`) instead of the reactor.
Tasks for one `conn_id` run one at a time in submission order; different
connections run in parallel. `fn` runs off the reactor thread, so a `send_to`
from it takes the queued path. Returns `false` when no pool is configured or
running, when `handler_queue_limit` queued tasks are already outstanding, or
when enqueueing cannot allocate. A `true` return means the task will run unless
the server is stopped first — closing a connection does not cancel its queued
tasks, and a `send_to` from one then returns `not_connected` or `closed`. `fn`
runs inside the server's `callback_scope`, so calling `server.stop()` from
inside it only requests shutdown, and `server.stop_gracefully(...)` requests
shutdown and returns `false`; the controlling thread must still join.

### Introspection

```cpp
uint16_t port() const noexcept;
size_t conn_count() const noexcept;
std::vector<uint64_t> conn_ids() const;
const server_stats& stats() const noexcept;
std::vector<reactor_stats_view> reactor_stats() const;
bool is_running() const noexcept;

struct reactor_stats_view {
    uint64_t frames_recv, frames_sent, bytes_recv, bytes_sent;
    size_t   connections;
    int64_t  last_progress_ms;
    bool     dead;
    bool     stalled;
    bool     retired;
};
```

`reactor_stats()` returns one entry per slot used since construction, in
reactor-index order; the vector is empty before the first `start()` allocates
the slots. An entry is current while its index is below the reactor count of
the latest successful start; surplus slots from an earlier, larger run stay in
the vector with `retired` set. A retired slot reports no per-run state but
keeps its cumulative traffic, so the four totals still add up to
`server_stats()`; after a start that failed after allocation every slot is
retired. The four traffic counters are cumulative since construction, the same
as `server_stats` (and stay cumulative across restarts). `connections` is the
count the reactor last published, reset to 0 by its teardown.
`last_progress_ms` is the steady-clock millisecond of its last completed loop
iteration, 0 until it runs and 0 for a retired slot. `dead` is set when the
reactor's loop failed and the reactor was quarantined: the slot takes no new
connections, its connections were reset with the `reactor failure` close
reason, and the server keeps serving on the remaining reactors. `stalled` is set
while the watchdog sees no progress for `stall_timeout_ms`: no new
connections are routed here, nothing is torn down, and the flag clears only
after a full window of progress; it is always false when the watchdog is off,
and quarantine clears it together with setting `dead`. Each field is read
atomically from a fixed slot array, so a snapshot can mix adjacent iterations;
it is not a transactional view. The result is a vector, so this
call can throw `bad_alloc`.

`port()` is the port actually bound: it equals `config::port` unless that was
`0`. It returns `0` before `start()` has bound and after `stop()` has closed.

`conn_count()` and `conn_ids()` take each shard's lock in turn and
are O(shards) plus the result size; `conn_ids()` and `reactor_stats()`
allocate. None of them is meant for a hot path.

`is_running()` is true only when the lifecycle reached running **and** no fatal
failure has been raised. A reactor failure is fatal only when no reactor is left
alive: the first failure quarantines that reactor, resets its connections and
lets the server keep serving, so `is_running()` remains true while at least one
reactor survives. The accept thread's failure, or the last live reactor's, is
fatal and clears the flag. Neither rewrites the lifecycle state, so a `start()`
verdict is never retroactively changed.

## `send_result`

```cpp
enum class send_result : int {
    ok = 0, not_connected, closed, too_large, overloaded, invalid_argument,
};
```

## `server_stats`

Read through `stats()`; every field is atomic and may be read at any time. The
four traffic counters are batched per reactor and published once per loop
iteration: exact when idle, up to one iteration behind under load. The opt-in
histograms below are written directly by the reactor thread; read their buckets
after `stop()` when a stable snapshot matters.

| Field | Counted when |
|---|---|
| `accepted` | A reactor takes ownership of an accepted connection. |
| `rejected` | A socket is turned away before a reactor owns it: the admission ceiling was reached, the per-IP cap refused it, registration failed (`epoll_ctl`, a map insert, an allocation failure), or every reactor was quarantined so none could take it. Buffer-budget refusal happens later, at attach time, and is counted in `buffer_budget_rejections` instead. Not a capacity gauge on its own — pair it with `buffer_budget_rejections`, `ip_rejections`, `epoll_ctl_errors` and `accept_errors`. |
| `buffer_budget_rejections` | A connection's rbuf or wbuf could not attach because `max_total_buffer_bytes` had no room. Buffer bytes are reserved at attach, not at accept. |
| `ip_rejections` | A connection was refused because its peer address already holds `max_connections_per_ip` connections. |
| `closed` | A connection is fully torn down, whatever the reason. |
| `frames_recv` | A frame was parsed and consumed. A frame rejected from its header (bad magic, over-length, unknown type) is counted in `parse_errors` or `unknown_frame_types` instead. |
| `frames_sent` | A frame's last byte reaches the kernel — not when it is queued. |
| `bytes_recv` / `bytes_sent` | Bytes read from / written to sockets. |
| `queue_drops` | A whole frame is refused or lost: exceeding `max_pending_bytes`, a full reactor queue, or a queued send task that finds its connection already torn down. `send_task` submissions stop 64 slots short of the per-reactor cap, leaving that headroom for close/drain/park/new-connection tasks; frames refused there land here too. Control tasks refused at the full cap are counted here as well. |
| `bytes_dropped` | Bytes accepted for a connection but never sent: a frame dropped whole (capacity reject, arriving after the close began, or a queued task that finds no connection), or output still buffered when the connection was torn down. |
| `aborted` | A connection ended with a reset rather than a graceful close. |
| `frames_dropped_on_close` | A PING frame arriving for a connection that is already closing, and therefore not answered. |
| `parse_errors` | A frame failed validation: bad magic or over-length. |
| `unknown_frame_types` | A header with a valid magic declared a type outside `1`/`2`/`3` while `allow_unknown_frame_types` was false, and the connection was closed from that header, before the declared payload arrived. Kept apart from `parse_errors` because the stream itself was intact. |
| `idle_timeouts` | No activity within `idle_timeout_ms`, where activity is bytes received or bytes drained to the peer. |
| `frame_assembly_timeouts` | A partial frame did not complete within `frame_assembly_timeout_ms`, even though bytes were arriving. |
| `sweep_slices` | Deadline-sweep slices run. One slice per `tick_ms` with few connections; with many, the sweep is divided across the tick so no single pass walks the whole table. A slice also performs the closes it selected, so this is a work-division count, not a latency guarantee. The measured trade-offs are in [deadline-sweep.md](deadline-sweep.md). |
| `sweep_slice_max` | The most connections any one sweep slice has visited. Under slicing it sits at the per-slice cap regardless of connection count: 128 normally, up to 1024 when `tick_ms` leaves too few slots to space that many slices. It is a work-division figure, not a stall bound (a slice also performs the closes it selected); a value of 1024 means the cap bound, not that slicing is off. |
| `epoll_ctl_errors` | An `epoll_ctl` registration failed. |
| `reactor_failures` | A reactor thread crashed or exited abnormally. That reactor is quarantined: it accepts no new connections, its connections are reset (close reason `reactor failure`), and the server keeps serving while another reactor is alive. The increment that empties the pool is fatal. |
| `accept_thread_failures` | The accept thread failed at runtime (`epoll_wait` returned an error, or the accept loop threw). A descriptor-setup failure at start is reported by `start()` and is not counted here. Unlike a reactor failure this is always fatal: nothing else accepts connections, so the server stops. Kept apart from `reactor_failures` so that counter can be reconciled with `reactor_stats()` without a dead reactor that never existed. |
| `reactor_stalls` | The accept thread's watchdog observed a live reactor whose last completed loop iteration was older than `stall_timeout_ms`. One increment per episode, not per sample: the episode ends when the reactor has made progress for a full window again. Sampled at least every `min(500 ms, timeout/2)`; shorter transients can fall between samples, and a server that is no longer running is not sampled. The server is not stopped. |
| `reactor_stall_skips` | A new connection that would have gone to a stalled reactor went to a live one instead. Counted once per connection, not once per reactor passed over. Zero while the watchdog is off, and zero when every reactor is stalled: the accept loop then takes the bad hand-off rather than refusing the connection. |
| `handler_installs_refused` | `set_message_handler`, `set_conn_state_handler` or `set_close_handler` was called while the server was not fully stopped, or the install itself failed, and the handler was left unchanged. Handlers are read by reactor threads and pool workers without synchronization, so installing one while they run is a data race rather than a reconfiguration. |
| `accept_errors` | `accept4` failed with `EMFILE`/`ENFILE`. `EMFILE` is answered with the reserved descriptor; `ENFILE` is not, and the accept round backs off and returns to `epoll_wait`. Other `accept4` errors end the round without incrementing this counter. |
| `fd_exhausted_drops` | A connection was reset because the process ran out of descriptors and the spare was spent on it. The peer learns immediately instead of waiting in the backlog. |
| `fd_exhausted_system` | `accept4` failed with `ENFILE`: the system-wide descriptor table is full, which closing one's own spare cannot fix. |
| `read_pauses` | The reactor stopped reading a connection because its pending output passed the high watermark. |
| `pending_tasks_total` / `pending_tasks_depth` | Tasks submitted through the cross-thread queue, and the current queue depth. The owner-thread fast path touches neither. |
| `loop_lag_us` / `handler_duration_us` / `queue_wait_us` | Opt-in histograms (`config::latency_histograms`), in microseconds. `loop_lag_us` records each `epoll_wait` timeout, with 0 meaning the timer fired on time and larger values meaning it returned late; `handler_duration_us` records each message-handler call, including one that threw; `queue_wait_us` records the time from enqueue to dispatch for each cross-thread task. Each has `samples()`, `bucket(i)` (0-based; bucket 0 is 0 µs, buckets 1–10 cover powers of two up to 1024 µs, bucket 11 is ≥1024 µs) and `reset()`. All three stay empty when the flag is off. |
| `eof_reads` | `recv` returned 0. A parked half-close makes this repeat under level-triggered epoll, so a fast-moving value means the reactor is spinning on one FIN. |
| `close_requests_dropped` | The owning reactor refused the close hand-off. A full queue is completed by the deadline sweep when that connection's slice runs (within one tick when the reactor keeps up; a saturated reactor can take longer); a refusal because the reactor or server has stopped accepting is completed by shutdown cleanup, and the call returned `false`. This counter is a queue-pressure signal, not a lost-close count. |
| `epipe_writes` | `sendmsg` returned `EPIPE`. Expected to stay 0 — every path that could reach it is guarded first. |
| `close_callbacks_dropped` | The close notification could not be allocated; the connection was torn down unannounced. |
| `callback_exceptions` | A `conn_state_handler` or `close_handler` call threw. The exception is contained and the close proceeds. |

## Close reasons

The `reason` passed to `close_handler`, and why each one appears.

| Reason | Cause |
|---|---|
| `peer closed` | The peer sent FIN. Graceful if all output was already delivered. |
| `hup/err` | `EPOLLHUP`/`EPOLLERR` while the peer's FIN had not been read: the peer reset the connection. A server-initiated close that finishes with the peer's FIN does not report this. |
| `idle timeout` | No activity for `idle_timeout_ms`: no bytes received and no bytes drained to the peer. |
| `frame assembly timeout` | A partial frame did not complete in time. |
| `close linger expired` | The graceful close did not finish within `close_linger_ms`: either the FIN went unanswered, or the output ahead of it never drained. |
| `requested` | `close_connection` asked for a graceful close. |
| `server shutdown` | `stop()` tore the connection down. |
| `reactor failure` | The reactor that owned the connection failed and was quarantined; its connections are reset rather than drained. The server keeps serving if another reactor is alive. |
| `bad magic` | Frame header did not start with `0xEB90`. |
| `frame too large` | Declared length exceeded 65536. |
| `unknown frame type` | Type was not `1`/`2`/`3`, and `allow_unknown_frame_types` was false. |
| `rbuf full with incomplete frame` | The peer sent more data than the read buffer can hold without completing a frame. |
| `wbuf full on pong` | The write buffer could not take the PONG. |
| `scratch too small` | Internal invariant violation while copying a payload. |
| `recv error` / `send error` | `recv`/`sendmsg` failed. |
| `write side dead` | The socket reported its write side closed. |
| `wbuf short write` | A frame could not be copied into the write buffer in full — the capacity check above it should have made this impossible, so a partial frame is dropped rather than left in the stream. |
| `shutdown failed` | `shutdown(SHUT_WR)` failed while starting the FIN exchange. |
| `epoll write registration failed` | `EPOLL_CTL_MOD` for write interest failed. |
| `epoll read registration failed` | `EPOLL_CTL_MOD` to arm reading failed. |
| `epoll pause registration failed` | `EPOLL_CTL_MOD` to stop reading for backpressure failed. |
| `epoll resume registration failed` | `EPOLL_CTL_MOD` to resume reading failed. |
| `epoll park registration failed` | Re-arming interest on a parked half-close failed. |

## Syscall policy seam

Six calls — `recv`, `sendmsg`, `shutdown`, `epoll_ctl`, `accept4` and the
reactor's eventfd `wake_write` — go through `tcp_server::syscall_policy` rather
than directly. In a normal build that alias names `default_syscall_policy`, six
`static inline` forwarders — one direct call per site, no virtual dispatch, no
state. `wake_write` exists so a test can count notifications, not to inject a
fault. There is nothing to configure and no runtime cost.

A test binary can replace the alias at compile time by defining
`TCP_SERVER_SYSCALL_POLICY` to a type with the same six static signatures
(`recv`, `sendmsg`, `shutdown`, `epoll_ctl`, `accept4`, `wake_write`) **before**
any include of the header. Omitting `wake_write` is a compile error, not a
runtime fallback. Since the alias is part of the class definition's inline
bodies, every translation unit in one binary must see the same policy; the
verify runner compiles the injecting suite as its own target.
`verify/support/syscall_seam_policy.h` is the reference implementation and
`verify/suites/syscall_seam.cpp` uses it to make EPIPE, short writes, a failed
`shutdown`, a failed `epoll_ctl(MOD)` and `accept4` EMFILE deterministic tests.

## I/O backend seam

Readiness polling and wakeups go through `tcp_server::io_backend`, a
compile-time policy whose default is `epoll_io_backend`. Each reactor and the
accept thread own one instance; the instance owns the poller and wake eventfd
and exposes `open`, `close`, `add`, `mod`, `del`, `wait`, `wake` and
`drain_wake`. Events use backend-neutral bits (`io_read`, `io_write`,
`io_error`, `io_hangup`) and a 64-bit tag, so call sites never name
`struct epoll_event` or `EPOLL*` constants.

A binary may replace the backend before including the header by defining
`TCP_SERVER_IO_BACKEND` to a complete type with the same methods; every
translation unit in one binary must see the same backend, the same ODR rule as
`TCP_SERVER_SYSCALL_POLICY`. The default backend still routes `epoll_ctl` and
`wake_write` through `syscall_policy`, so the syscall seam and its failure
injection remain effective underneath it. `verify/suites/io_backend.cpp` pins
the default backend contract; `verify/suites/io_backend_policy.cpp` runs a
server on a recording backend selected by the macro.

## Reactor and offload seams

Most callers should use `server`. The pieces `server` is assembled from are
also public types, so a test or a custom embedding can drive a `reactor` or a
`handler_pool` without a `server` instance.

### `reactor_env`, `reactor_host` and standalone `reactor`

A `reactor` is constructed as `reactor(int idx, const reactor_env& env)` and
owns a **value member `reactor_env env_`**. It never holds a `server*`.

`reactor_env` fields:

| Field | Kind | Meaning and rules |
|---|---|---|
| `owner` | `const void*` | Non-null owner identity used by `callback_scope` and `in_callback_of`. `in_callback_of(nullptr)` is always `false`, so with a null `owner` `stop()` from a callback is **not** treated as a self-stop. Must be non-null. |
| `host` | `reactor_host&` | Cold-path interface: `connection_opened(id, shared_ptr<connection>) noexcept -> bool` (`false` declines the connection and the reactor rolls it back), `connection_closed(id) noexcept`, `reactor_failed(reactor*) noexcept`, `stop_requested() noexcept`. |
| `settings` | `reactor_settings` (by value) | Resolved snapshot (`max_connections`, `reactor_run_count`, `tick_ms`, `idle_timeout_ms`, `close_linger_ms`, resolved `frame_assembly_timeout_ms` — never `0`, buffer and watermark capacities, `buffer_idle_detach_ms`, resolved `max_total_buffer_bytes`, `write_budget_bytes`, `socket_send_buffer_bytes`, `allow_unknown_frame_types`, `latency_histograms`). Fixed at construction; `reactor::start()` sizes buffer pools and queue cap from it. |
| `stats` | `server_stats&` | Counter sink; traffic counters are published once per loop iteration and on exit. |
| `message_handler` / `state_handler` / `close_handler` | `const std::function&` | Referenced, not copied. Aggregate initialization does **not** extend the lifetime of a temporary `std::function`; bind named objects that outlive the reactor. |
| `run` | `run_view` | Two atomic references (`server_life life`, `bool failed`); `running()` is true iff `life == server_life::running && !failed`. Loop ends when `run.running()` is false. |
| `faults` | `reactor_faults` | Atomic references to the four fault-injection switches; pass long-lived zero/false atomics for a non-test host. |
| `slots` | `const std::atomic<reactor_slot*>&` | Reference to the published slot pointer used for the reactor's fixed stats slot (may reference an atomic holding `nullptr` for a host without slots). |

Lifetime rule: **every object referenced by `reactor_env` must outlive the
`reactor` object itself**, not merely its `loop()` — `~reactor()` and `stop()`
still touch `env_.stats`, `env_.host` (via callbacks during `cleanup`) and
`env_.slots`. Construct named backing objects first, then the `reactor`.

Callbacks run inside `callback_scope(env_.owner)` (and `cleanup` too, so close
callbacks fired during shutdown teardown also run in scope). Consequently:

- Calling `r.stop()` from a callback of `env_.owner` calls
  `env_.host.stop_requested()` and returns without joining. An external thread
  must call `r.stop()` afterwards to set `running_ = false`, wake, join and run
  final `cleanup()`.
- Failure reporting is split from failure policy: on a fatal backend `wait`
  error or an uncaught loop exception the reactor calls
  `env_.host.reactor_failed(this)`, clears `running_`, and tears down its
  remaining connections with RST. The reactor does **not** increment
  `reactor_failures` or set `dead_` itself; `server::on_reactor_failed` does both,
  which is why the close reason under `server` is `"reactor failure"` (and under
  a minimal custom host that leaves `dead_` unset it is `"server shutdown"`,
  though connections are still reset).

Handoff and submission methods on a standalone reactor:

- `submit_new_connection(fd_guard, peer, id, admission) -> bool`: single-socket
  handoff for custom hosts. Stamps `accepted_ms = now_ms()` at submission, and
  registration initialises `last_recv_ms` from `accepted_ms`, so time spent in
  the handoff queue is not billed against the peer's idle timeout (nor can an
  unstamped `0` timestamp cause immediate idle close).
- `submit_new_connections(new_conn_task*, count) -> size_t`: batch variant used
  by `server`'s accept loop (caller fills `accepted_ms` before calling).
- `submit_send(id, frame)` / `submit_close(id)`: enqueue work through the
  reactor's task queue with wakeup; refused once `running_` is false.

See `verify/suites/reactor_isolated.cpp` (I1–I13) and
`verify/suites/settings_snapshot.cpp` (T1–T5) for complete wiring examples.

### `handler_pool`

Standalone class extracted from `server`:

```cpp
explicit handler_pool(const void* owner) noexcept;   // owner used in callback_scope
bool start(int threads, size_t queue_limit) noexcept;
void stop() noexcept;
bool offload(uint64_t conn_id, std::function<void()> fn) noexcept;
bool running() const noexcept;
size_t queued() const noexcept;                      // tasks queued, not yet started
```

- `start(threads, queue_limit)` with `threads <= 0` returns `true` immediately.
  Otherwise it refuses (`false`) while already running or before a previous run
  has finished `stop()`. A `stop()` from an external thread clears the pool
  completely, after which `start()` may start it again. Partial thread creation
  failure rolls back and returns `false`.
- `stop()` sets `running_ = false`, wakes workers, joins them and drops still
  queued tasks; tasks already running finish. Calling `stop()` **from one of the
  pool's own workers** only sets the flag and notifies: it does not join or clear
  `threads_`. A later `stop()` from an external thread performs the join. Never
  destroy a `handler_pool` on one of its own worker threads.
- `offload(conn_id, fn)` guarantees per-connection FIFO order and exclusion and
  cross-connection parallelism. Each `fn` runs inside `callback_scope(owner_)`,
  and exceptions thrown by `fn` are caught and dropped. Returns `false` (with
  nothing enqueued) when not running, at `queue_limit`, or on allocation failure.

## What the library does not do

- **No TLS and no authentication.** `bind_addr` defaults to every interface;
  putting this on an untrusted network means putting a TLS terminator or a
  firewall in front of it. The library's own admission controls are
  `max_connections`, `max_total_buffer_bytes` and `max_connections_per_ip`
  (the last one off by default) — resource limits, not a trust boundary.
- **No signal handling.** See [threading model](#threading-model).
- **No application-level framing beyond the header.** Payloads are opaque and
  are delivered exactly as framed.
- **Backpressure, not a flow-control protocol.** A peer that stops reading
  eventually fills `max_pending_bytes`; reads then pause at the high watermark
  until the drain falls to the low one, which lets TCP push back. The peer is
  never told a window: there is no credit scheme it could observe.
- **Keepalive is on**, with a 30 s idle interval, 10 s probe interval and 3
  probes, so a vanished peer is detected by the kernel even when
  `idle_timeout_ms` is long.
