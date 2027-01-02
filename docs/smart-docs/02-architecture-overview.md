# Architecture Overview

The whole system lives in one header, so "architecture" here means the shape of
the types and threads inside `include/tcp-server.h`, and the rules that keep
them from needing locks on the hot path.

Diagrams use plain Mermaid flowcharts rather than the C4 plugin syntax: the C4
levels are the structure, and flowchart renders everywhere the docs are likely
to be read.

## System context (C4 level 1)

The library sits between a TCP peer and the application that embeds it. It owns
sockets, framing and connection lifetime; it owns nothing about message meaning.

```mermaid
flowchart LR
    Peer["TCP peer<br/>any language, any platform"] -->|"framed byte stream"| Srv["tcp-server<br/>single-header library"]
    Srv -->|"framed byte stream"| Peer
    App["Embedding application<br/>message / state / close handlers"] -->|"start, send_to, offload, stop"| Srv
    Srv -->|"callbacks on reactor threads"| App
    Srv -->|"epoll, accept4, recv, sendmsg, shutdown, setsockopt"| Kern["Linux kernel<br/>TCP stack"]
    Kern -->|"readiness events, bytes, EOF, errors"| Srv
```

Two boundaries matter. The **wire boundary** is the only place an untrusted
actor can reach: every parse decision, every buffer limit and every timeout
exists there. The **callback boundary** is where application code runs on a
thread the library owns — the source of most of the documented rules about what
a handler may and may not do.

## Container architecture (C4 level 2)

```mermaid
flowchart TB
    subgraph AcceptT["Accept thread — 1"]
        LS["listen socket"]
        ADM["admission check<br/>max_connections vs admitted_"]
        PICK["pick_reactor<br/>round-robin"]
    end

    subgraph ReactorT["Reactor threads — N, at most 64"]
        R0["reactor 0<br/>epoll + eventfd<br/>owns its connections"]
        R1["reactor 1"]
        RN["reactor N-1"]
    end

    subgraph PoolT["handler_pool — optional, at most 64 threads"]
        HQ["per-conn_id FIFO queues<br/>+ intrusive ready list"]
        HW["workers<br/>one task at a time per conn_id"]
        HQ --> HW
    end

    subgraph Shared["Shared state (referenced via reactor_env)"]
        CS["16 connection shards<br/>shared_mutex + map"]
        ST["server_stats<br/>atomics"]
        RH["reactor_host<br/>implemented privately by server"]
    end

    LS --> ADM --> PICK
    PICK -->|"new_conn_task batch"| R0
    PICK -->|"new_conn_task batch"| R1
    PICK -->|"new_conn_task batch"| RN
    R0 <--> CS
    R1 <--> CS
    RN <--> CS
    R0 --> ST
    R1 --> ST
    RN --> ST
    R0 -->|"cold path: opened/closed/failed/stop"| RH
    RN -->|"cold path"| RH
    R0 -->|"offload"| HQ
    HW -->|"send_to via queue"| R0
```

Each reactor is a single-threaded world: its `epoll`, its connections, both ring
buffers per connection and its scratch buffer are touched only by that thread.
It does **not** hold a `server*` back-pointer. At construction it receives a
`reactor_env` by value: a resolved `reactor_settings` snapshot, references to
`server_stats`, the three callbacks, `run_view`, `reactor_faults` and the
published slot array, and a `reactor_host&` for four cold-path events
(`connection_opened`, `connection_closed`, `reactor_failed`, `stop_requested`).
`server` inherits `reactor_host` privately; a reactor never names `server` (the
one exception is `friend class server`, which lets `server` build reactors and
use internal submission helpers). The dependency rule is one-way: `server`
depends on `reactor`, never the reverse.

The only structures shared between threads are the sharded connection maps (for
lookup by `conn_id`), the per-reactor task queues, the `handler_pool` queues and
the atomic counters.

## Component architecture (C4 level 3)

```mermaid
classDiagram
    class server {
        +start() bool
        +stop() void
        +stop_gracefully(ms) bool
        +send_to(id, data, len) send_result
        +close_connection(id) bool
        +offload(id, fn) bool
        +stats() server_stats
    }

    class reactor_host {
        <<interface>>
        +connection_opened(id, c) bool
        +connection_closed(id) void
        +reactor_failed(r) void
        +stop_requested() void
    }

    class reactor_env {
        +const void* owner
        +reactor_host& host
        +reactor_settings settings
        +server_stats& stats
        +run_view run
    }

    class reactor {
        +reactor(idx, env)
        +start() bool
        +stop() void
        +submit_new_connection(...) bool
        +submit_send(id, frame) bool
        +submit_close(id) bool
    }

    class handler_pool {
        +start(threads, queue_limit) bool
        +stop() void
        +offload(conn_id, fn) bool
    }

    class connection {
        +uint64_t id
        +int fd
        +string peer
        +ring_buffer rbuf
        +ring_buffer wbuf
        +atomic closing
        +atomic pending_bytes
    }

    class ring_buffer {
        +write(data, n) size_t
        +peek(out, n) void
        +consume(n) void
        +spans() spans_view
    }

    class server_stats {
        +accepted
        +aborted
        +frames_recv
        +frames_sent
    }

    class admission_ticket {
        +count
    }

    reactor_host <|.. server : private inheritance
    server "1" *-- "0..64" reactor : unique_ptr, built with reactor_env
    server "1" *-- "1" handler_pool : member (handlers_)
    reactor "1" *-- "1" reactor_env : env_ (value)
    reactor_env o--> reactor_host
    reactor "1" o-- "0..*" connection : shared_ptr
    connection *-- "2" ring_buffer : rbuf and wbuf
    reactor ..> server_stats : env_.stats, published in batches
    server ..> admission_ticket : one per admitted socket
```

`admission_ticket` and `fd_guard` are the two RAII types that make accounting
survivable: every failure path releases them through a destructor, so a
descriptor or an admission slot cannot be leaked by an early return.

## Architectural patterns

| Pattern | Where it appears | Why it is there |
|---|---|---|
| **Reactor** | One `epoll` loop per reactor thread, level-triggered | Single-threaded per-connection state removes all per-connection locking |
| **Environment / host seam** | `reactor_env` value member + `reactor_host` interface | A reactor runs standalone (driven by tests or another host) without knowing `server` |
| **Owner-token callback scope** | `callback_scope` + `in_callback_of(owner)` thread-local identity | `stop()` from any callback (reactor, deferred close, pool task) requests stop without knowing the owner's type; a null `owner` never matches |
| **Settings snapshot** | `reactor_settings` resolved once at construction | "0 means decide" fields are computed once per `start()`, never per frame; behaviour is fixed for the run |
| **Leader / workers** | Accept thread hands off, never touches connections again | Accept latency is independent of per-connection work |
| **Sharded registry** | 16 `shared_mutex` shards keyed by `conn_id` | `send_to` from any thread needs lookup without a global lock |
| **Staged (two-phase) close** | `closing` flag → drain → FIN → linger → teardown | A frame already accepted is not silently truncated by a close |
| **Whole-frame writes** | `send_to` refuses a partial frame; `wbuf` holds complete frames | The peer never receives a truncated frame from an aborted buffer |
| **Credit-based backpressure** | `pending_bytes` CAS reservation before queueing | Memory is bounded before the frame is copied, not after |
| **Deferred callbacks** | `pending_closes_`, flushed between event batches | Callbacks run with no connection stack frame alive, so `stop()` from one is safe |
| **Batched counters** | Per-reactor tallies published once per loop iteration | One shared atomic per frame cost 18.5% of throughput |

## Key design decisions

**1. Level-triggered `epoll` with an explicit continuation list.**
Ready connections that still have buffered input are appended to an intrusive
list and revisited for at most 64 continuations per iteration, with
`epoll_wait` given a zero timeout while the list is non-empty.
*Rationale*: edge-triggered would make every read path responsible for draining
to `EAGAIN`, and one missed drain would hang a connection forever. The
continuation list keeps the bounded-work property without that failure mode.
*Trade-off*: a connection that always has data can occupy a reactor for up to
64 reads per iteration before other events are examined.

**2. Reactor ownership instead of a thread pool over shared connections.**
*Rationale*: a message handler must be able to read and write connection state
without atomics on every field. Keeping the reactor behind `reactor_env` and
`reactor_host` means this property belongs to the `reactor` type itself, not to
its coupling with `server`: the isolation suites drive a real reactor with a
fake host and no server anywhere.
*Trade-off*: a slow handler blocks every connection on its reactor — which is
why the optional `handler_pool` exists, and why `offload` preserves
per-connection ordering. The seam costs indirection on cold paths only
(open/close/quarantine/stop request); hot-path reads and settings reads stay
direct.

**3. A single header.**
*Rationale*: deployment is a file copy; there is no ABI to match, no build
system coupling, and the compiler can inline across the whole library.
*Trade-off*: thousands of lines in one translation unit, and every consumer
pays the parse cost. The file is organised in sections (protocol, RAII,
buffers, connection, `reactor_env`/`reactor_host`, reactor, `handler_pool`,
server) to keep navigation possible.

**4. Closing is staged, and `stop()` is the exception.**
*Rationale*: an accepted frame that produced a reply must not lose that reply
because the peer closed its write side. `stop()` deliberately breaks the rule —
it is the operator saying "now", not the peer.
*Trade-off*: a half-closed peer costs a descriptor for up to `close_linger_ms`.

**5. Idle is measured in bytes; frame assembly has its own deadline.**
*Rationale*: a peer dribbling one frame is not idle, and treating it as idle
would kill legitimate slow senders. Splitting the two deadlines means the
slowloris case is bounded by progress, not by silence.
*Trade-off*: two timestamps per connection and two counters to read.

## Module breakdown

| Module | Location in the header | Purpose | Depends on |
|---|---|---|---|
| Protocol | `frame_type`, `write_frame_header`, `encode_frame_into`, `pong_frame` | Wire format, one place that writes byte order | — |
| RAII primitives | `fd_guard`, `admission_ticket` | Exception-safe descriptor and slot accounting | — |
| Buffers | `ring_buffer`, `spans_view` | Fixed-capacity byte ring with wrap-free `sendmsg` spans | — |
| Connection | `connection` | Per-connection state, both buffers, close flags, timestamps | buffers, protocol |
| Reactor seam | `reactor_env`, `reactor_settings`, `reactor_host`, `run_view`, `reactor_faults`, `callback_scope` | Environment and cold-path host interface; owner identity for `stop()` from callbacks | buffers (`shared_ptr<connection>`), `server_stats` |
| Reactor | `reactor` | Event loop, framing, write drain, timers, task and connection queues; `reactor_env env_` | connection, `reactor_env` |
| Offload pool | `handler_pool` | Bounded per-connection FIFO queues with cross-connection parallelism | `callback_scope` only |
| Control plane | `server` (`: private reactor_host`) | Lifecycle, acceptance, submission, `reactor_env` factory, introspection | reactors, shards, `handler_pool` |
| Observability | `server_stats` | counters, each tied to a branch | — |

The public contract of the control plane is documented separately in
[`../api-reference.md`](../api-reference.md); this document is about why it is
shaped that way.
