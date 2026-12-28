# Hybrid I/O specification set

- Baseline: `3024667` on `workbuddy/port-buffer-pool-2fb01473`
- Frozen: 2026-12-24, G0 (contracts, invariants, counterexamples, E-side measurement protocol)
- Status: **G1–G5 implemented and verified on two dev hosts (custom WSL2 kernel `5.15.227` + liburing `2.1-2build1`, and `g6-devhost` Linux `7.0.0-44-generic` + user-local liburing `2.5-1build1`, both `Seccomp: 0`): G4 opt-in T-mode business TX (`io_uring_tx=true`, `effective="T"`) and G5 opt-in H-mode single-shot RX + TX (`io_uring_rx=true`, `effective="H"`) both pass real-kernel and simulated fault/lifecycle suites under plain, ASan+UBSan (LSan) and TSan (`18/18` enhanced runs on each kernel), while default `io_uring_rx=false`/`io_uring_tx=false` keeps `effective="E"` and zero business SQEs (zero-dependency E build, 0 ring syscalls in E-only/default/epoll V01 probes); `g6-devhost` additionally closed real-kernel H RX `ASYNC_CANCEL` completion, named `auto` healthy real-kernel H startup and real watermark-pressure V04 (`acceptance.md` §4.9); G6 production baseline approved 2026-12-25 (`g6-target` Precision 7920 bare metal `7.0.0-56-generic`, pinned liburing `2.5-1build1`, 4K 1M tier, frozen §3.4 numeric gates and absolute RTT ceilings, syscall-level seccomp for the 3 ring syscalls, `require_uring` + `effective=="H"` canary startup, configuration-envelope pre-park bound without a separate operation-progress cap); P1a non-privileged seccomp matrix (15/15 enhanced, 15/15 E-only, E-only 0 ring syscalls under strace) and P1b `verify/g6/` non-authoritative tool self-tests completed on `g6-target`, full enhanced sanitizer ring gate `18/18` green on `g6-target` `7.0.0-56-generic` (`acceptance.md` §4.10), and `liburing2` apt hold + `fs.nr_open=4,194,304` verified read-only; formal NUMA-node-0 E reactor pre-scan passed and froze **10 reactors** on `0-9,20-29`; **formal authoritative V10 main-load H vs E (`64` closed-loop connections, `56 B`) ran and returned `gate_verdict="fail"`** (minimum worthwhile gain, throughput, p50 RTT ratio and RSS/conn failed), so **H canary is not approved and production stays on the zero-dependency E artifact** (`acceptance.md` §4.11)**; remaining V10 tiers/T pairs, V11 1M 2×60-min stability, formal ≥10 shutdown/rollback drills, security review sign-off and canary **not run and not passed**
- Post-review remediation (code commit `0ac0bc5`, header SHA-256 `0e4e8b48…`): D01–D06, D08 and D09 fixed with in-suite red→green regression tests; D07 partially reduced only; P01 left unchanged pending real `liburing 2.5` timing evidence. Verified locally on WSL2 (`5.15.227`, system liburing 2.1, not G6 bare metal): `run_ring.sh` plain and ASan+UBSan and TSan all `overall=0` (18/18 distinct ring configurations), CMake `SYSTEM` `-isystem` check and CTest 31/31 pass, `run.sh` cpplint 0 and FSM generator check pass, on `0ac0bc5` E plain and ASan+UBSan were 25/25 and E TSan was 24/25 (pre-existing test-local non-atomic `got` race in `review_stress.cpp:108`, reproduced 8/8 on pre-fix base); follow-up test-only commit `6d4d940` (same header `0e4e8b48…`) fixed `got` to atomic and passed `run.sh` 25/25 across all three configs (`overall=0`, 0 sanitizer reports) and CTest 31/31 locally. **Formal G6 V10/V11 and P4/P5 were NOT rerun on this header; V10 `fail` verdict and pure-E production decision remain unchanged** (`acceptance.md` §4.12)

| Document | Purpose |
|---|---|
| `spec.md` | Frozen observable contracts S01–S08, invariants I1–I8, three counterexample trajectories, semantic boundaries, open questions |
| `design.md` | Three-layer seam, pure operation machine, transition table, linearization points C1–C4, H1 loop sketch, first-version exclusions |
| `tasks.md` | Gate breakdown G0–G6 with S/I/V links, scope, counterexamples, acceptance commands, rollback points, G0–G5 current state |
| `acceptance.md` | V01–V11 matrix, E-side wire format / capacity / measurement protocol, G0–G5 gate records (incl. real-kernel T and H), frozen G6 performance gates (§3.4), G6 target-host ring gate and P1a/P1b records (§4.10) |

Related decisions:

- `docs/adr/0002` — single epoll wait point with separate CQ notification
- `docs/adr/0003` — five-axis protocol machine plus orthogonal operation machine
- `docs/adr/0004` — retirement barrier and buffer lifetime before reuse
- `docs/adr/0005` — zero-dependency default E build, optional liburing enhanced build (Proposed)

Origin of record (Chinese, kept as the historical 2026-12-17 review):

- `docs/hybrid-io-research.md`
- `docs/hybrid-io-sdd.md`

Forward-facing documents are written in English; the two Chinese drafts are not translated because they record the review as it happened and are cross-referenced by date and wording.
