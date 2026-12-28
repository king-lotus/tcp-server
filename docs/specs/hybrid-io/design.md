# Design — Three-Layer Seam, Operation Machine, and Linearization Points

- Status: **Frozen at G0** (design direction; no implementation)
- Depends on: `spec.md`
- Companion decisions: `docs/adr/0002` through `0005`

## 1. Three layers and their seams

| Layer | Responsibility | Boundary |
|---|---|---|
| Protocol machine | Keep `conn_machine` and the five-axis oracle in `tools/conn_fsm_spec.h`: `phase/read/write_armed/in_round/round`. Time and budgets are payloads, not axes. `phase` stays `open/draining/closing/fin_sent/closed`; `read` stays `active/paused/eof`. `write_armed` is protocol write intent, **not** kernel registration or in-flight TX. Keep the `E` `interest()` semantics. | No per-CQE connection phase. |
| Pure operation machine | Separately describe RX and TX submission and finalization, plus control-request accounting. Inputs: intent, reservation result, publication state, target/cancel result, deadline, retire. Outputs: `reserve`, `submit`, `rearm`, `commit`, `consume`, `cancel`, `finalize`. Pointers, clocks, syscalls, allocation stay in the executor. Only necessary predicates such as `tx_busy`, `rx_barrier`, `retiring` are projected into combined guards. A guard that refuses FIN must retain pending intent and name the re-evaluation event. | No `conn_id`, byte count, or timestamp as a state axis. |
| Executor | Keep readiness/wake policy. Add a narrow completion interface: prepare, batch submit, reap, request cancel, capability probe, drain. `E` feeds synchronous results directly into the shared settlement function and allocates no async records. `F` drives the same interface from a script. `H` owns one ring per reactor. | Protocol intent projects onto actual LT interest as `intent ∩ directions that readiness can advance`; read/write mask and pending-op count are asserted separately. |

**Generation policy.** `tools/io_op_spec.h` is proposed as an executable reference for the operation machine, while production transitions are expressed by an independent auditable table or small functions. If generated, extend `tools/gen_conn_fsm.cpp --check` to validate the header region, test vectors, and diagram together. `tools/conn_fsm_model.h` keeps exhaustive protocol enumeration; additional traversal covers reachable combined boundaries only. Any PR changing a protocol guard changes the oracle and expected counterexamples first. Never hand-edit `docs/conn-fsm.md`.

## 2. Operation record and minimum transition table

The operation table is preallocated and bounded per reactor; cold connections retain only a necessary slot index. `user_data` encodes an operation-table index plus generation, never a truncated 64-bit `conn_id` with flags appended. A table entry additionally stores ring epoch, full `conn_id`, direction, sequence, strong owner keep-alive relationship, connection reference, fd snapshot, borrowed range, `offered`, read/write budget, publication and cancellation state. When generation would wrap, stop using the slot and rebuild the epoch after draining; do not reuse probabilistically.

| Event and precondition | Successor / action | Prohibited |
|---|---|---|
| `Idle` + legal intent + capacity | `Prepared`: obtain stable record and lease, then prepare the request. | No `commit`/`consume`; no success-count change. |
| Capacity or SQ shortage | De-duplicate and queue unreserved work; reserved work keeps exclusive ownership or withdraws before publication. Reclaim/submit existing batch first. | No dropping work; no synchronous fallback on the same segment. |
| SQ tail published, consumption unproven | `Published`: record publication order; verify consumed prefix against SQ head and submit result, remainder still belongs to that batch. | Short submit or interrupted `enter` does not fail the whole batch; no duplicate resend, no fd release. |
| Accepted / CQE directly observed | `InFlight`, or settle directly on the target result, including immediate completion. Cancellation targets only requests already entered into the kernel. | A published-but-unconsumed entry is not a local task to delete. |
| `RX res>0` | Verify lease, `commit(n)`, update receive progress, parse already complete frames; short read returns to LT, full read continues within budget. | No dispatch while paused; no overwrite; a short read is not FIN. |
| `RX res=0` with nonzero request | Record one EOF, withdraw read; serve already complete frames first, then decide peer close. | No further read; no substituting HUP for ordered EOF. |
| `TX res>0` | Settle frame-by-frame along `send_frame_remain`, then `consume(n)`, decrement pending, record send progress, evaluate low watermark; resend only remainder on a short write. | No double prefix, no early whole-frame release. If aborted, settle positive bytes then discard remainder. |
| Nonempty `TX res=0`; `-EPIPE`; other fatal error | Zero write follows the original error path; `-EPIPE` increments `epipe_writes` and marks dead; route to error/abort by direction, preserving the original cause class. | No unbounded retry; no disguising an error as graceful FIN. |
| `-EAGAIN` / `-EWOULDBLOCK` | Finalize this attempt and release its exclusivity without touching bytes; restore LT and confirm registration. A close read round with no new data treats this as no progress. | No busy resubmit; no hang without a recovery source. |
| `-EINTR` | Re-apply within budget with a new token while still allowed; during cancel/retire treat as finalized. | Never read CQE negative values as thread `errno`. |
| abort or cancellation intent | Unpublished may be withdrawn; published must resolve consumption ownership; accepted enters `CancelPending` and issues cancel by the original token. | No relying on `close(fd)` to cancel; no fd-based bulk cancellation. |
| Cancel CQE `0 / -ENOENT / -EALREADY` | Settle only the control ledger: hit, not found, already completing. If the target is not finalized, keep waiting. Other failures are recorded and escalated. | No synthesizing a target result; no assumed CQE ordering. |
| Target `-ECANCELED`, or normal result during cancellation race | With cancel intent, do not retry a retired business request; a positive result still settles real bytes. Unexpected cancellation is reported as a fault, never swallowed. | Never discard a positive completion just because a cancel flag is set. |
| Retired token / unknown or duplicate token | If old ledger exists, settle it without invoking the new connection; unknown match is rejected, recorded as anomaly, and isolated for review. | No dereferencing invalid objects; no silent release of unknown lease. |

Single-shot data requests do not use options that skip successful CQEs. Control operations carry independent records; the target may release its lease first, but the old token stays reserved until its associated cancel settles.

## 3. Linearization points for close, timeout, and reclamation

### C1 Active close

Snapshot the committed `rbuf` at the moment the owner begins processing the first close intent. CQEs already in processing order are collected first; an in-flight RX not yet received is outside the snapshot. Freeze ordinary RX scheduling and fold that one existing request into a bounded close read round; if none exists, one non-blocking read follows the old path. The round must not hang waiting for future input. Persist `queued_before`, `read_this_round`, `served`, `remaining_budget` per round.

`dealt = queued_before + bytes newly committed into rbuf this round − queued_after`, subtracted only when `served > 0` and saturated at zero. New bytes may be served in the same round but create no new budget. A partial frame with no progress cannot extend the round. Full read or frame-budget exhaustion returns to fair scheduling; repeated close is merged.

Preserve ownership and enqueue-failure paths of `defer_drain_input`, `defer_park`, and `defer_peer_closed`. A close read round must not carry a backpressure exemption across a suspension. Recognized new risk: `close_linger_ms` starts at park, so it cannot bound an RX stuck before park. An independent operation-progress cap with a cancel plus reason-tagged abort is recommended; **the exact value is not frozen and must not ship until approved**. *G6 disposition (approved by project owner 2026-12-25, `spec.md` §5 item 5)*: G6 explicitly does **not** ship an independent code-level operation-progress cap. Instead, G6 4K canary configs freeze `frame_assembly_timeout_ms = 10000` (10 s, replacing the 600 s default derived from `idle_timeout_ms`) alongside `close_input_bytes` budgeting and default `idle_timeout_ms = 120000`, bounding pre-park close by budget bytes plus those existing deadlines; quarantine / process replacement remains the recovery path when safety is unprovable.

### C2 Local FIN

`shutdown(SHUT_WR)` is allowed only when `phase=closing ∧ required FIFO round settled ∧ no pending close read round ∧ wbuf empty ∧ TX slot empty ∧ fd valid`. Retry on `EINTR`; success enters `fin_sent`; other errors abort. Do not wait for all potentially concurrent `pending_bytes` to reach zero forever. A normal RX waiting for peer FIN must not block local half-close. After park, reads, parsing, and closing-rule reply rejection continue; no new TX. If peer FIN has already arrived, re-evaluate immediately without waiting for an event.

### C3 Peer FIN first

No new RX; only existing TX drains. When `wbuf` is empty but a reply is reserved, defer at most one round under the original machine condition. Only one owner may advance the peer round so a TX completion and a deferred task cannot each execute it. Original `on_peer_fin` may perform direct graceful teardown when this is not a local active close, without forcing an extra `shutdown`. `ERR` keeps fault priority; when `HUP` coexists with in-flight RX, wait for data/EOF resolution instead of treating temporary `IN` masking as a fault.

### C4 Abort, shutdown, and ring failure

Introduce an internal `Retiring` state: block new tasks and old event dispatch, withdraw interest, save a single close cause, and keep a separate retirement table out of ordinary sweep. Unpublished requests may be withdrawn; published requests must resolve consumption ownership; an fd is never released while a possibly unconsumed SQE references it. Issue cancellation and keep reaping; settle positive TX first; for RX positive bytes record the receive fact without calling business logic. Only after targets settle: discard remaining `wbuf`, apply original abort `SO_LINGER`, close fd once, publish final accounting, release the admission ticket, and schedule the callback off the stack. The original `cleanup()` cannot exit as-is when async requests exist or wait on a connection table that no longer shrinks.

`stop()` means immediate business termination and rejection of new submissions, not immediate release of memory the kernel still accesses. `stop_gracefully(ms)` turns business waiting into abort on expiry; record internal retirement extra time without widening the public timeout promise. Normal and abnormal exits must be reaped by a runnable owner.

Per ring, reserve CQ credits against actual CQ capacity for data, cancel, and probe results; worst-case unreaped single-shot requests must not exceed the allocation. Under CQ pressure stop data first, push the kernel, and drain; `NODROP` is not infinite capacity. A proven lost completion, unrecoverable submission state, or unprovable timeout safety isolates the ring and requests process replacement — never clear the ledger forcibly or restart on the same object.

## 4. Loop shape for H1 (behavioural sketch, not implementation)

1. Only epoll blocks. Use a plain `IORING_REGISTER_EVENTFD`, separate from the control eventfd. Typed events or reserved tags skipped by the ID allocator must not collide with `conn_id`. eventfd count is not a CQE count; coalescing and empty wakeups are legal. Read notifications re-check CQ on `EAGAIN`; budget exhaustion leaves a runnable flag instead of waiting for a second notification. `DEFER_TASKRUN` stays off in the first version.
2. Control two pressures. Local operation slots are bounded, de-duplicated, and drained round-robin on capacity release; keep a separate cancel quota. On SQ saturation submit/reap first, never take over the same direction with synchronous I/O. Zero timeout only for currently runnable work; pure waiting for completion must be able to sleep. Merge interest masks by direction; `ERR`/`HUP` can appear unsubscribed. Under persistent HUP with associated reads, temporarily drop IN and restore after completion to avoid both false "no readable data" and spin.
3. Preserve the verifiable part of write-through. Form TX in the same service window and submit it promptly for responses that can be sent and do not hit the peer-EOF exception; low traffic does not wait for batching. Compare per-window submission against a bounded small batch with mandatory submit before sleep. Filling an SQE is not "first byte sent".
4. Fairness. Bound reaping by count, bytes, and time; keep the original read/write budgets and continuation queues. A CQ burst must not starve `process_pending` and sweep. Idle uses `max(last_recv_ms, last_drain_progress_ms)` and updates only on positive completion observation, never on submission. Before a deadline fires, process visible related completions and record CQ latency and false timeouts; an in-flight read never justifies skipping sweep indefinitely.

## 5. First-version exclusions

SQPOLL, multishot recv, provided buffer ring, fixed `REGISTER_BUFFERS`, `SEND_ZC`/`SENDMSG_ZC`, `IOSQE_IO_LINK`/`HARDLINK`/`LINK_TIMEOUT`, full-ring accept/control/timeout, and live-fd backend switch. Each requires its own ADR and evidence before enabling.
