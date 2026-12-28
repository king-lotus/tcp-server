# 0002 — Single epoll wait point with a separate CQ notification

- Status: Accepted (design direction; implemented for G3–G5 on dev host, deployment approval still open)
- Date: 2026-12-24
- Supersedes: none
- Related: `docs/specs/hybrid-io/design.md` §4

## Context

The current reactor has one blocking point: `epoll_wait`. Adding `io_uring` raises the question of who waits for completions. Three options exist: keep epoll as the sole wait point with a registered CQ eventfd, let the ring own all readiness including data connections (`POLL_ADD` or permanent multishot reads), or replace the loop with a full-ring design.

A permanent read per data connection scales with idle connections: with N silent connections, up to N requests stay in the kernel, and SQ depth is not the number of consumed in-flight requests. Without a separate cold-connection discovery mechanism, connections can starve for read opportunities. Full ring also requires redoing accept/EMFILE, control wakeups, timers, and teardown before any data-plane benefit is measured.

## Decision

In the hybrid experiment (H1), epoll remains the single blocking wait point and handles accept, control wakeups, deadlines, and cold-connection readiness. The ring performs single-shot `RECV` and `SENDMSG` for active connections and is notified through a plain `IORING_REGISTER_EVENTFD`, kept separate from the control eventfd. Completion and readiness share one event loop; no second blocking loop is introduced.

`E` (epoll-only) stays the default and the rollback path. `H2` (permanent ring reads) and `U` (full ring) are deferred comparisons, not implementation targets.

## Consequences

- The fast immediate-write path of `E` is the behaviour to beat, not a given: the hybrid adds SQ submit, CQ reap, eventfd reads, and possible `epoll_ctl` interest changes.
- Notification counts are not CQE counts; coalescing and empty wakeups must be handled. `EAGAIN` after a notification re-checks CQ, and budget exhaustion sets a runnable flag instead of sleeping.
- `DEFER_TASKRUN` stays off in the first version because a thread waiting only on epoll would not push ring tasks.
- fd budget increases by two per owner (ring fd + CQ eventfd) and must be included in startup pre-check and EMFILE regression.

## Alternatives considered

- **H2 — permanent ring reads for data connections.** Rejected for the first experiment: O(N) in-flight requests for silent connections, larger cancellation and shutdown surface. Reconsider only if measured `epoll_ctl` MOD cost dominates on a hot-heavy workload.
- **U — full io_uring.** Rejected: rewrites accept, control, timeout, and cleanup before proving any data-plane gain.
- **Two blocking loops (epoll + `submit_and_wait`).** Rejected: splits wakeup ownership and fairness, and duplicates the readiness policy.

## Implementation update (G5 H mode, 2026-12-25, dev host)

G5 landed H (`config::io_uring_rx = true`, `effective = "H"`) on the exact loop shape decided here: `epoll_wait` is still the only blocking wait, the ring notifies through its dedicated `IORING_REGISTER_EVENTFD` added to that same epoll under `REACTOR_CQ_TAG` (never a connection id), and `DEFER_TASKRUN`/SQPOLL stay off. Business RX uses single-shot `RECV` issued from cold-LT `io_read` readiness (or bounded continuation/resume/deferred-retry wakeups), with `io_read` masked while a connection's RX slot is active, deferred, or on the continuation list so CQ eventfd and explicit timer wakeups own progress without LT spinning. Idle connections hold zero RX SQEs (S08).

Kernel finding that shaped the cold-LT loop: on the dev kernel `5.15.227` with liburing `2.1`, a single-shot `RECV` prepared with flags `0` on an `O_NONBLOCK` socket whose receive queue is empty **pends in the kernel** rather than returning `-EAGAIN` (`MSG_DONTWAIT` in flags returns `-EAGAIN` immediately). Blindly chaining another `RECV` after every positive completion would therefore strand an outstanding operation on an idle socket and violate S08. H instead returns to cold LT `io_read` after each settled RX; epoll's level-triggered re-check rediscovers any remaining unread bytes. A standalone UAPI probe on `g6-devhost` Linux `7.0.0-44-generic` independently confirmed the same kernel behavior (flags-`0` `RECV` pends on an empty `O_NONBLOCK` socket for 200 ms, `MSG_DONTWAIT` returns `-EAGAIN`, and `ASYNC_CANCEL` of that pending `RECV` yields `cancel_res=0` and target `-ECANCELED`), so the cold-LT loop shape is not a 5.15-specific workaround. Simulated CQE delivery for injected results/orders and `Seccomp: 0` remain the verified boundaries; production kernel/seccomp/liburing approval is still open (ADR 0005, `spec.md` §5). Full evidence is in `docs/specs/hybrid-io/acceptance.md` §4.8–§4.9.
