# 0004 — Retirement barrier and buffer lifetime before reuse

- Status: Accepted (principle; numeric caps and timeouts pending approval)
- Date: 2026-12-24
- Supersedes: none
- Related: `docs/specs/hybrid-io/design.md` §2–§3, `docs/specs/hybrid-io/spec.md` §3

## Context

The buffer pool uses two slab pools, 64 B alignment, ~1 MiB chunks, untouched slot pages, and pool-external metadata. The last reference to a buffer can be released on a different thread. The baseline `cleanup()` immediately clears `wbuf`, unlinks the connection, closes the fd, releases admission, and queues callbacks.

In an async backend, none of submission success, cancellation CQE, `close(fd)`, or removal from the connection table alone proves the last moment at which the kernel may still touch memory. Adding a strong reference without separating retirement from reclamation would still allow premature `clear`, lost accounting, or early reuse of admission capacity. Fixed `REGISTER_BUFFERS` conflicts with dynamic slab chunk release; provided buffer rings introduce a separate five-stage ownership problem.

## Decision

Separate retirement from reclamation with an internal `Retiring` state and a dedicated retirement table outside ordinary sweep. An operation record holds a stable `msghdr + iovec[2]` and a keep-alive relationship with the connection, owner, and pool. The TX leased prefix stays read-only inside `wbuf.readable()` and `pending_bytes`; ordinary sends release the prefix only after the target CQE. The RX reserved region is disjoint from the readable region and is committed by exactly `n` only after verifying `n ≤ offered` and the tail position.

A slot, token, fd, admission ticket, and buffer range are reusable only after target settlement, associated cancel settlement, and callback borrow release. `user_data` carries table index + generation + ring epoch + full `conn_id` + direction + sequence, never a truncated `conn_id` with packed flags. On proven CQ loss, unrecoverable submission state, or unprovable timeout safety, isolate the ring and request process replacement instead of forcing the ledger to zero.

Do not register dynamic pool chunks. `REGISTER_BUFFERS`, provided buffer rings, and zero-copy are excluded from the first version.

## Consequences

- Retirement peaks hold memory and admission tickets longer than `E`; capacity and shutdown-drain behaviour must be measured under V08 and V11.
- `stop()` and `stop_gracefully(ms)` stop business immediately but cannot free kernel-accessed memory immediately; internal retirement time is recorded separately, not folded into the public timeout promise.
- `close_linger_ms` starts at park and cannot bound an RX stuck before park. An independent operation-progress cap is recommended but its value is **not frozen** and must not ship unapproved.
- Every 16 B resident field in the operation record costs ~15.26 MiB at 1M connections; record size is part of the V11 memory budget.

## Alternatives considered

- **Plain `shared_ptr` on the connection plus existing `cleanup()`.** Rejected: does not prevent early `wbuf.clear`, lost accounting, or premature admission reuse.
- **Closing fd as the cancellation mechanism.** Rejected: consumption ownership of published SQEs remains unproven and fd reuse can misdirect late completions.
- **Fixed registered buffers over the existing slab pool.** Rejected: chunk release and memlock lifetime conflict; would require a separate fixed arena and an unregistration barrier.

## Implementation update (G4 T TX, G5 H RX+TX on dev host)

G4 and G5 implement the retirement barrier and slab-chunk lifetime rule on dev host (for business CQEs, `user_data` encodes a kind tag in bits 48..63, a per-reactor slot-table index in bits 32..47 and a per-slot monotonically advancing generation in bits 0..31 that never wraps (`gen_exhausted` on wrap) — each reactor validates tokens only against its own slot table, the 64-bit token never encodes a raw fd, while the slot record holds `conn_id`, the owner `conn` pointer, fd snapshot, `offered`, buffer address and generation, matching `design.md` §2's lifetime binding rather than packing every field into one integer):

- Retirement from either direction (`tx_slot_index >= 0 || rx_slot_index >= 0` in H/T, or abort during H close) enters one shared connection-level `tx_retiring` barrier (`enter_tx_retire`): epoll interest drops to 0, close-fold and deferred RX/TX continuations are cancelled locally, the fd and `rbuf`/`wbuf` stay alive, and separate per-loop 64-entry cancel quotas apply to TX and RX `ASYNC_CANCEL` SQEs. Cancellation is issued only after target SQ submission is confirmed (`sq_submitted`).
- A slot becomes Idle (and its generation advances) only when its target CQE has arrived **and** any issued cancel CQE has settled. Final teardown (`teardown_closed_final`: `sm.on_closed()`, `wbuf` discard accounting, `unregister_conn` with linger policy per `graceful`, single fd close, single deferred off-stack close callback) runs only after both slots are released. Cancel CQEs settle only the control ledger; late positive targets settle real bytes (for retiring RX, commit and receive-progress fact only, never `parse_frames` or business callbacks).
- `stop()` runs the bounded (~500 ms) non-blocking owner retirement pump. If target/cancel retirement remains unprovable (proven lost target or cancel CQE in simulated tests, or `fork` `_exit` child scenarios), `quarantine_remaining_tx` isolates the ring (`ring_quarantined_`, ring fd, CQ eventfd and fds never closed), keeps connections alive permanently in the pre-reserved `tx_quarantined_` vector, and calls `rbuf_pool_.leak_chunk_containing` on the outstanding RX slot's `rs.buf` (not on `rbuf.spans().p1`, which can be null when `rbuf` is empty) as well as `wbuf_pool_.leak_chunk_containing` on `wbuf.spans().p1` before detaching both `ring_buffer` handles (`detach()` intentionally leaks the handle so pool reclamation cannot reclaim the slabs). The leaked slab chunks and connection memory are never freed or reused while the kernel could still write them. In E-only mode, or when closing a connection with no outstanding TX/RX slots, the original immediate path is unchanged. On `g6-devhost` kernel `7.0.0-44-generic`, an external harness using an instrumentation-only policy shim (blocking fd + `MSG_WAITALL` to hold one genuine single-shot kernel `RECV` pending, with all committed core retirement/cancel/counter code verbatim) observed a real `ASYNC_CANCEL` SQE for a business RX token and a real kernel cancel CQE `res=0` (`rx_csub=1 rx_ccqe=1`, `unexp=0`, clean ring teardown, plain and ASan+UBSan), closing the real-kernel cancel-completion gap left open in §4.8. Evidence is in `acceptance.md` §4.7–§4.9; numeric caps and production approval in `spec.md` §5 remain open.
