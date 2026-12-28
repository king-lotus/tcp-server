# 0003 — Keep the five-axis protocol machine, add an orthogonal operation machine

- Status: Accepted (design direction; protocol machine and shared settlement used through G4/G5 on dev host)
- Date: 2026-12-24
- Supersedes: none
- Related: `docs/specs/hybrid-io/spec.md`, `docs/specs/hybrid-io/design.md` §1–§2

## Context

`tools/conn_fsm_spec.h` defines the protocol machine over five discrete axes: `phase`, `read`, `write_armed`, `in_round`, `round`. Time and budgets are payloads. The generator keeps `include/tcp-server-mt.h`, `verify/suites/conn_fsm_cases.inc`, and `docs/conn-fsm.md` in sync, and `verify/suites/tcp_server_fsm_test.cpp` diffs the machine against the oracle and against the checked-in branch-point implementation.

Async SQ/CQE states add submission, publication, consumption, cancellation, and finalization. Multiplying every SQ state into the five-axis table would explode the state space and destroy the existing exhaustive oracle. At the same time, the operation machine cannot be independent of protocol guards: a guard that refuses FIN must retain pending intent and name its re-evaluation event.

## Decision

Keep the five-axis protocol machine and its oracle unchanged in G0. Build a separate pure operation machine for RX, TX, and control-request accounting, plus explicit combined guards for the small set of cross-machine predicates (`tx_busy`, `rx_barrier`, `retiring`). Time, byte counts, `conn_id`, and token sequences never become state axes.

`write_armed` remains protocol write intent, not kernel registration or in-flight TX. Actual LT interest is projected as `intent ∩ directions that readiness can advance`, with read/write mask and pending-op count asserted separately.

A single shared settlement function consumes results. `E` feeds synchronous results directly into it with no async allocation; `F` feeds scripted completions; `H` feeds CQEs. Any PR changing a protocol guard changes the oracle and its expected counterexamples first, and `tools/gen_conn_fsm.cpp --check` stays a blocking gate.

## Consequences

- The existing 77-state generated table and its differential tests remain valid without re-derivation.
- Combined reachability needs its own bounded traversal and positive/negative guard cases; it is not covered by the protocol oracle.
- `tools/io_op_spec.h` is proposed as an executable reference for the operation machine; if generated, `--check` must cover the operation vectors as well.

## Alternatives considered

- **Full Cartesian product of protocol and SQ states.** Rejected: state-space explosion and loss of the exhaustive five-axis oracle.
- **Implicit async flags inside `conn_machine`.** Rejected: hides publication/consumption ownership inside protocol transitions and makes cancellation races untestable.
- **Separate settlement implementations per backend.** Rejected: E/F/H equivalence becomes unprovable and E regressions would be invisible to H tests.

## Implementation update (G4/G5 dev-host verification)

G4 T mode and G5 H mode both project async slots onto the unchanged five-axis `conn_machine`: `apply_interest` computes LT interest as protocol `interest()` intersected with directions not currently owned by an in-flight/deferred/continuation slot or retirement (`design.md` §1's `intent ∩ directions that readiness can advance`), and `write_armed` remains protocol intent rather than kernel registration. Both TX and RX target CQEs settle through the G2 shared `settle_tx_result` / `settle_rx_result` functions that E uses; async-only state lives in the fixed per-reactor slot tables (`tx_slot`, `rx_slot`) indexed and generation-tagged in the `user_data` token, never as new axes on `conn_machine`.

For C1/I8 close with an in-flight RX (fold), the round runs two synchronous `on_round_begin`/`on_round_end` fragments separated by a plain `rx_fold_active` flag that never crosses `in_round` over the CQE wait: fragment 1 parses already-buffered `rbuf` and submits any owed TX, fragment 2 always settles the target result (commits positive bytes even if paused, delivers EOF via `on_eof` + `finish_peer_closed`, gates parsing on `!read_paused()`) and only then runs the shared close-budget/debt tail (`settle_close_round_debt`, `sm.on_input_drained`). `rx_fold_active` alone never forces a zero `epoll_wait` timeout. `tools/conn_fsm_spec.h` and `gen_conn_fsm --check` are unchanged. Dev-host evidence is in `acceptance.md` §4.7–§4.8; this does not close the open deployment approvals.
