# Spec — Hybrid Data Plane and Asynchronous Connection State Machine

- Status: **Frozen at G0** (2026-12-24)
- Baseline: `3024667` (2026-12-17), branch `workbuddy/port-buffer-pool-2fb01473`
- Origin of record: `docs/hybrid-io-research.md` and `docs/hybrid-io-sdd.md` (Draft 0.1, Chinese, kept as the historical review record)
- Scope of this gate: contracts, invariants, counterexamples, and measurement definitions. **No production code change.**

## 1. Goal and non-goals

**Goal.** Separate "decide what to do" from "when the result arrives" without changing the wire protocol, business callbacks, or per-connection owner. Validate tail latency, per-frame syscall cost, and memory in the 100k–1M idle connections plus bounded hot traffic regime. Unknown environments must remain deployable on the original epoll-only backend.

**Non-goals.** C++17 remains the language. No coroutine framework. No promise that an accepted `send_to` means peer delivery, and no promise that all bytes queued in the kernel receive queue are answered. Do not rewrite accept, deadline sweep, the slab pool, or the public API in the same step. No full-ring backend, SQPOLL, multishot, fixed buffer registration, provided buffer ring, zero copy, or live-fd backend migration.

**Hard constraints.** Default single header, no new link dependency; an enhanced build may explicitly opt into liburing. Preserve `TCP_SERVER_IO_BACKEND`, `TCP_SERVER_SYSCALL_POLICY`, existing fault switches, and generated FSM checks. New configuration macros must be consistent across all translation units. A translation unit using only the old policy must not gain new required methods. All new configuration names, statistic names, and file names in this document are proposals except the two existing macros above.

**Backend vocabulary.**

| Tag | Meaning |
|---|---|
| `E` | Original epoll-only backend. Default and rollback path; kept permanently. |
| `F` | Scripted completion source driving the same narrow completion interface as `E` and `H`. Model-only; no real ring. |
| `T` | Synchronous RX plus asynchronous TX experiment. Validation staging only; **not** a fourth long-term configuration. |
| `H` | epoll cold readiness plus single-shot asynchronous RX/TX. First hybrid experiment (H1 in the research doc). |

## 2. Observable contracts (S01–S08 — frozen)

| ID | Precondition / stimulus | Required observable behaviour | Verification |
|---|---|---|---|
| S01 | Default build, forced `E`, or unknown policy | No probing by default; the original build does not link liburing. An approved `auto` uses `H` only after all pre-checks succeed before serving; failures are diagnosable and fall back. Strict mode refuses to serve on failure. | V01, V09 |
| S02 | Multiple connections, cross-thread `send_to`, handler re-entry | Only the owner mutates the connection machine, ring, and buffer cursors. Cross-thread work still uses the existing reservation and queue. Complete frames per connection are dispatched in original order, with no duplication and no cross-connection mix-up. Returning `ok` is not a delivery guarantee. | V02, V03 |
| S03 | Frame splitting, coalescing, cross-ring tail, read pause, PING | Parse only committed bytes. High watermark pauses at a frame boundary and issues no new ordinary reads; low watermark or sweep resumes by processing `rbuf` first. Preserve the close-serving-round exception and the PONG reservation failure rule. | V03, V04 |
| S04 | Response produced, partial write, send blocked | Within the same service window, make the first send attempt if sending is possible; never defer it without cause to the next writable event. Queue bounded continuations when capacity is exhausted. Decrement `pending_bytes` only on positive completion; a frame counts only when its last byte is accepted by the kernel — never on enqueue, submission, or ACK. | V03, V05, V10 |
| S05 | `close_connection` / `stop_gracefully`, peer FIN, repeated close | Active close takes one input-budget snapshot, serves already complete frames, and preserves the queued-reply opportunity and peer round. A normal FIN does not overtake output that must be drained. Peer EOF is consumed once; `HUP` plus readable is not treated as abort. | V04–V06 |
| S06 | idle, partial-frame timeout, linger, `stop()`, worker failure | Keep the priority: idle goes graceful, partial-frame timeout and linger expiry go abort. `stop()` stops business immediately without a graceful wait; internal reclamation must still be safe. A single worker may be isolated; the last worker failure follows the original fail-server logic. | V06–V08 |
| S07 | In-flight operations, cancellation, fd reuse, shutdown and restart | No premature overwrite, detachment, pool return, or double accounting. The close callback is never invoked on the handler stack; on a normal path it runs exactly once, retaining the existing countable exception for callback allocation failure. A late completion must not resurrect a connection. | V02, V05, V07, V08 |
| S08 | Sustained hot traffic, mixed hot/cold, batch disconnect | Idle connections with no task hold no data operation. Per-ring bounds are enforced; queues, close, and sweep do not starve. Expanding the rollout requires passing the approved §3.4 numeric thresholds in `acceptance.md`. | V08, V10, V11 |

### 2.1 Semantic boundary of the baseline oracle

`on_request` and `on_input_drained` take their budget from the first visible `rbuf`, not from the total bytes still sitting in the socket. The reply queue is bounded; overload or disconnect may reject or drop under the existing rules, and close races with external submissions. These rules must not be strengthened into "every `ok` is delivered" nor weakened into "send FIN as soon as `wbuf` is momentarily empty".

Equivalence for arbitrary interleavings is **the set of allowed results under the same causal constraints**, not identical syscalls, timestamps, or cross-connection callback ordering.

## 3. Invariants (I1–I8 — frozen)

Checked after every pure transition and reconciled at quiescence.

| ID | Assertion |
|---|---|
| I1 Uniqueness | At most one non-empty data slot per connection per direction, covering reserved, pending-submit, in-flight, and cancelling. RX and TX may be in flight concurrently. The same direction is never driven by synchronous and asynchronous requests at once. |
| I2 Identity | `user_data` refers to a unique operation token, never a raw fd or raw connection pointer. A completion advances state only when ring instance, slot generation, full `conn_id`, direction, and sequence match. Cancellation requests carry their own token. A token is not reused until all old references are excluded. |
| I3 Memory | The RX reserved region is disjoint from the readable region; the TX leased prefix remains inside the readable region. All ranges stay within capacity and are never overwritten; `0 < offered` and positive completion never exceeds `offered`. While the kernel may still access memory, the slot, descriptor arguments, connection, owner, pool, and budget remain alive. |
| I4 Accounting | At stable points on a live connection: `0 ≤ tx_leased ≤ wbuf.readable ≤ pending_bytes ≤ effective_max_pending ≤ wbuf_capacity`. In-flight TX is a subset of `wbuf`, not an additive term. Every byte ends in exactly one of sent, explicitly discarded, or still pending. |
| I5 Protocol | No RX is requested after EOF. After an ordinary pause no read is re-armed; an already-existing RX may submit at most one more visible segment without dispatching past the pause. `fin_sent ⇒ wbuf empty ∧ no TX lease ∧ no further sending`. `shutdown` succeeds once; a `closed` connection runs no further user data actions. |
| I6 Finalization | Accounting distinguishes local withdrawal, published, target-finalized, and cancel-finalized. One accepted request is settled exactly once; a cancellation CQE is not a target finalization. Storage may be reused only when no pending commands, no kernel access, and no callback borrows remain. |
| I7 Bounded progress | Every stall point has an explicit waker: LT readiness, CQ, queue, capacity release, or deadline. Runnable backlog must not sleep. Infinite load is bounded by per-class budgets; no single connection may retry without bound. |
| I8 Close budget | After the first measurement the budget is non-negative and monotonically non-increasing; repeated close, short reads, cancellation, and resume must not re-measure it. `in_round` encloses only a synchronous serving fragment and never spans a wait or a CQE. |

### 3.1 Internal ledger versus public counters

The baseline `cleanup()` clears unexecuted send tasks without charging all of them to `bytes_dropped`. Tests therefore maintain `shutdown_unrun` and reservation-rollback shadow items; public counters cannot be assembled into a false conservation identity. On normal paths the reconciliation domain is bytes admitted into `wbuf`:

    cumulative admitted into wbuf = cumulative sent + explicitly discarded from wbuf + current wbuf.readable

Bytes still sitting in a queue reservation are not part of `wbuf`.

## 4. Frozen counterexample trajectories (§2.4 of the origin SDD)

These are the first deterministic tests for the operation machine. They are frozen in wording and must be implemented before any ring code exists.

| # | Given / When | Then |
|---|---|---|
| C-1 | Two frames of wire length 12 B and 9 B; TX requests 21 B; completions arrive in order `+5`, `-EAGAIN`, `+7`, `+9`; `close` is requested after the first completion. | `pending = 16 / 16 / 9 / 0` with no new submission; cumulative complete frames `0 / 0 / 1 / 2`. The first FIN is allowed only after the last settlement and only when the close guard is satisfied. |
| C-2 | RX is in flight when `pause` occurs; the first `close` snapshot contains 16 B; the serving round then adds 8 B, of which 8 B are served and 8 B remain; `close` is called again. | Only the serving round may cross the pause; `dealt = 16`, remaining budget is 0, repeated close does not re-measure, and the 8 B are not treated as new budget. |
| C-3 | TX requests 20 B; `abort` occurs; cancellation returns `-EALREADY`; the target completes late with `+6`; replay with the reverse arrival order. | 6 B sent, 14 B discarded, pending drops net 20 for that segment, callback runs once, no new TX. A new connection then reuses the integer fd; injecting the old token must not touch the new connection. |

## 5. Frozen decisions and deployment baselines

**Frozen.** `E` stays the default and the rollback path; never switch a live fd between backends. No new ring in G0–G2. No modification to `tools/conn_fsm_spec.h` five-axis protocol machine in G0; changes to protocol guards must first change the oracle and its expected counterexamples. E and any future backend share one result-settlement path so `E/E` determinism is comparable.

**Approved G6 baseline decisions (project owner, 2026-12-25).** The five deployment open questions below are resolved as **approved G6 baselines**, not as permission to deploy before G6 acceptance passes. G6 (`tasks.md` G6) still requires V10–V11 numeric gates (`acceptance.md` §3.4), the rollback drill and security review to pass; if any gate fails, stay on `E` and do not enable advanced options. (Earlier drafts referenced `acceptance.md` §5.2; that section number was a dangling editorial reference. The single numeric gate table is **`acceptance.md` §3.4**.)

1. **Production kernel, seccomp policy, CPU/memory budget and approved images (Q1).**
   - Kernel baseline: Ubuntu 24.04 official `7.0` HWE kernel series, reference build **`7.0.0-56-generic`** (`CONFIG_IO_URING=y`, `kernel.io_uring_disabled=0`), x86_64. Custom-compiled kernels are not required for this baseline.
   - Target hardware and CPU/memory budget reference host: `g6-target` (dual-socket Intel Xeon Silver 4210R, 20 physical cores / 40 threads total, 2 NUMA nodes: node 0 CPUs `0-9,20-29`, node 1 CPUs `10-19,30-39`; 251 GiB RAM; NVMe; `enp0s31f6` 1 GbE interface at `target-lan-ip`). Server reactors must be pinned inside a **single NUMA node**; the exact reactor count is frozen from a pre-formal E baseline scan over 8/10/16 reactors inside NUMA node 0 (`tasks.md` G6). Load generation for paired measurements runs on disjoint cores or on a separate host (`g6-devhost`, `peer-lan-ip`, 0.35 ms direct-LAN RTT) so client CPU and memory do not contaminate server CPU/RSS measurements.
   - Seccomp baseline: the production container/host seccomp profile must allow the three syscalls `io_uring_setup`, `io_uring_enter` and `io_uring_register` (syscall-level filter; seccomp BPF is not relied upon to inspect indirect SQE opcode contents). SQPOLL remains disabled by design and `DEFER_TASKRUN` is not used. Images/containers whose seccomp profile blocks those three syscalls are **not approved** for H canary.
2. **1M protocol tier, active ratio and frame distribution (Q2).**
   - V11 1M capacity and stability tier: **4K tier**, `TCP_SERVER_MAX_FRAME_PAYLOAD=4088` (4,088 B payload + 8 B header = 4,096 B wire frame; `rbuf_capacity = wbuf_capacity = 4,096 B` so `R + W = 8,192 B` per connection and 1M logical `rbuf+wbuf` capacity is **7.63 GiB**). Every report at this tier must be labelled **4K tier**, never the default 64 KiB protocol (default `R+W` is 122.09 GiB logical).
   - V11 traffic shape (`acceptance.md` §3.4): 100k warm-up then 1M live, two rounds of ≥60 min each, rotating 0.1% sampled connections per minute for echo plus a pure silent control (the silent control server config explicitly overrides `idle_timeout_ms` above the soak duration so silent connections are not idle-reaped). V10's workload matrix still covers 56 B, 1 KiB and near-ceiling payloads per `acceptance.md` §3.3; selecting the 4K tier for 1M does not shrink V10.
3. **Pinned liburing and zero-dependency E artifact (Q3).**
   - Approved: an enhanced `TCP_SERVER_ENABLE_IO_URING=1` build links dynamically against pinned Ubuntu **`liburing2` / `liburing-dev` `2.5-1build1`**, protected against unattended version drift with dpkg/apt hold (`apt-mark hold liburing2 liburing-dev`). On `g6-target` (`acceptance.md` §4.10), `liburing2` `2.5-1build1` is installed while `liburing-dev` is not installed system-wide (matching 2.5 headers unpacked user-locally via `dpkg-deb` under `-isystem`); `liburing2` apt hold was applied by the owner via `sudo apt-mark hold liburing2` and verified read-only on 2026-12-25 (`apt-mark showhold` includes `liburing2`, `dpkg -l` state `hi`, `2.5-1build1`).
   - Header hygiene: compilation passes liburing 2.5's header directory with **`-isystem`** (not `-I` or `CPATH` `-I` semantics), because liburing 2.5's bundled `liburing/io_uring.h` otherwise emits 200 third-party `-Wpedantic` warnings under g++ 13.3 and fails V01's `pair A warnings` gate.
   - Every deployment carrying the enhanced artifact must also build, ship and keep ready the separate zero-dependency **`E` artifact** (`TCP_SERVER_ENABLE_IO_URING` unset, verified `ldd`/`nm` free of liburing and making 0 ring syscalls per V01). Live fds never migrate between processes or backends.
4. **SLOs, deltas, deciding workload and frozen numeric gates (Q4).**
   - `acceptance.md` §3.4 thresholds are approved and frozen as the G6 numeric gates, with the absolute RTT ceilings below added to the relative ratios: minimum worthwhile gain on the main workload (**64 concurrent bursts, 56 B echo**) of `H/E` syscall/frame ≤0.90 **or** server CPU/frame ≤0.90 (the other ≤1.05, steady throughput ≥0.97, no increase in errors/timeouts); client RTT ratio to E ≤1.05 (p50) / ≤1.05 (p99) / ≤1.10 (p99.9) **and** absolute client RTT ceilings **p99 ≤2 ms, p99.9 ≤10 ms** (stricter of relative and absolute applies per key low-latency cell); per-connection RSS `H−E ≤128 B` at the same tier and 1M total RSS ≤1.05× E within deployment budget; 1M last-10-min RSS median growth ≤2%; sweep-slice lateness p99.9 ≤ E + 1 configured tick; ≥10 normal shutdown and rollback drills with 0 fd/quota net leak.
   - Gain proven on only one load tier permits canary **only for that tier**. The 1 GbE link on `enp0s31f6` caps cross-machine 4K throughput at roughly 30k frames/s per direction (~940 Mbit/s): cross-machine cells that saturate the NIC must be marked link-bound (or run 4K throughput cells over loopback with disjoint CPU affinity), never read as backend throughput limits.
   - Canary startup policy: `io_uring_policy="require_uring"`, `io_uring_rx=true` (H enables both single-shot RX and async TX). Failure to bring up ring on a canary instance must refuse startup and trigger rollback to `E`, not silently serve `E` under an `H` rollout label. Canary monitoring checks `ring_status().effective == "H"`.
5. **Close budget/fold, process replacement and pre-park bounds (Q5 plus the `design.md` operation-progress cap).**
   - Approved production semantics for G6: the implemented G5 close-budget snapshot and two-segment in-flight RX close fold, and the retirement/quarantine rule where `stop()` runs its bounded **500 ms** owner retirement pump and moves any still-unprovable connection to quarantine (outstanding slab chunk, ring and fds never reused or closed under kernel writes; connection memory retained in pre-reserved `tx_quarantined_` storage).
   - Operational consequence: **quarantine is recovered only by process replacement** (stop new traffic, drain/restart the instance); in-process self-healing of a quarantined ring is neither promised nor expected. A non-empty quarantine or retirement still unprovable after the 500 ms pump is a high-severity alert (expected count 0 on healthy kernels with 0 lost CQEs). Process supervisor grace period must exceed shutdown drain plus the 500 ms retirement pump with margin.
   - Pre-park bound approved for G6: **configuration envelope, without adding a new core-code cap**. G6 4K canary servers explicitly set **`frame_assembly_timeout_ms = 10000`** (10 s, overriding the default `5 × idle_timeout_ms = 600,000 ms`), keep default `idle_timeout_ms = 120000` (except V11's explicit silent-control override), and retain the existing `close_input_bytes` budget bounding close-drain bytes. Pre-park close is therefore bounded by close-budget bytes plus those existing partial-frame and silence deadlines, not by `close_linger_ms` (which starts only at park). **`design.md`'s recommended independent code-level operation-progress cap with `ASYNC_CANCEL` and reason-tagged abort is NOT shipped in G6** and is deferred to a post-G6 design item; the project owner approved this deviation and gate reports must not describe the configuration envelope as an implemented operation-progress cap.
