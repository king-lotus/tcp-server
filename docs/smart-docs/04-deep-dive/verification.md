# Deep Dive: Verification

## Overview

The header's behaviour is not checkable by a compiler. Race conditions, close
ordering, backpressure and kernel event semantics only fail at run time, on a
kernel that can express them. This component — `verify/` plus the runner — is
therefore the only evidence that the library works, and it is treated as part of
the product rather than as scaffolding.

`verify/run.sh` is the authority. `CMakeLists.txt` mirrors it for IDEs and
`ctest`; it is a convenience, not a second definition of "verified".

## Responsibilities

- Compile and run every standing suite under three configurations.
- Lint the header at 80 columns, and prove the linter works before trusting a
  clean result.
- Bound every run in time, so a hang presents as a failure.
- Provide a shared peer-side client, so each suite tests the server and not its
  own socket code.

## Architecture

```mermaid
flowchart LR
    subgraph Configs["Three configurations"]
        P["plain"]
        A["ASan + UBSan"]
        T["TSan under setarch -R"]
    end
    P --> R["run.sh<br/>one run matrix per config"]
    A --> R
    T --> R
    R --> H["harness.h<br/>peer-side client"]
    H --> S["suite binaries<br/>each with main"]
    R --> L["cpplint<br/>control run, then header"]
```

## Key files

| File | Role |
|---|---|
| `verify/run.sh` | The gate: builds each configuration, runs every case with a 180 s (plain) / 300 s (sanitizer) timeout, runs cpplint and the FSM generator check |
| `verify/support/harness.h` | Peer side shared by all suites: connect, send, split writes, expect a frame, FIN/RST, raw sockets |
| `verify/suites/*.cpp` | The standing suites (exact list lives in `run.sh` and `CMakeLists.txt`) |
| `verify/bench/*.cpp` | Benchmarks; `CMakeLists.txt` builds the `rss`, `rx`, `send`, `floor`, `latency`, `busy_sweep` and `cache_walk` targets under `-DTCP_BUILD_BENCH=ON` |
| `verify/evidence/` | One-off probes written to settle a single claim, plus long-run evidence scripts; not part of CI |
| `CMakeLists.txt` | INTERFACE target plus `ctest` entries mirroring `run.sh`'s run matrix |
| `.github/workflows/c-cpp.yml` | Runs the same three configurations on every push and PR |

## The standing suites

| Suite | What it pins |
|---|---|
| `close_semantics` | FIN and RST sequences, close under write backpressure, half-close, counter accuracy, `stop_gracefully` |
| `idle_semantics` | Idle measured in bytes, a dribbled partial frame not counting as idle, the assembly deadline |
| `ping_pong` | PING answered while healthy and while closing |
| `send_results` | Every `send_result` value, descriptor exhaustion, EMFILE rescue retry policy, HUP/ERR delivery, offload ordering and limits |
| `backpressure` | Reactor queue fan-out, reserved control slots, close queued under a reply flood |
| `fault_injection` | Worker/accept exceptions, deterministic reactor quarantine and the `reactor failure` close reason, restart after failure, rejected configuration, handler throws, queue-refused close, failed-start rollback, partial reactor set, per-reactor stats (including retired slots after a shrinking reactor count and a failed start), the stall watchdog, and the watchdog/quarantine publish interleaving |
| `reactor_spread` | Round-robin placement, and that it follows the configured reactor count |
| `config_budget` | Default buffer budget, buffer-pool slab slot reuse, new admission/watermark validation, ring buffer commit behaviour |
| `watermark` | Pausing at the high mark, resuming at the low mark, close overrides the pause, assembly-deadline and idle exemptions |
| `hardening` | Unique ids under churn, close-callback containment, global byte budget, per-IP cap, opt-in `SO_REUSEPORT` |
| `harness_selftest` | The harness itself: send, split, FIN, RST, timeout, raw sockets |
| `frame_codec` | Eight header bytes off the reactor: every status at its boundary, equivalence with the pre-extraction byte order, and 200000 inputs through the fuzz entry point (`verify/fuzz/decode_header.dict` drives that entry point under clang's fuzzer) |
| `tcp_server_fsm_test` | The closed-enum machine against the branch-point `close_fsm` oracle and the 77-state spec |
| `syscall_seam` | The compile-time syscall policy seam |
| `latency_histograms` | Latency sampling under the reactor path |
| `sweep_slices` | Sliced deadline sweep on 3000 idle connections closes each within one tick of its deadline and none missed, churn without leaks, connect bursts still swept |
| `sweep_cursor` | Slice planning directly: one visit per connection per cycle, bucket-boundary stop bounds, rehash restarts the cycle, empty table, cap-bound cycles spread slices |
| `write_through` | FIN right behind a request (reply then orderly close), EPOLLOUT reaching the kernel, frames split across segments under load, simultaneous bursts |
| `review_stress` | Zero-copy handler payload integrity across ring wrap; coalesced eventfd wakeups never lose a wakeup against an idle reactor |
| `io_backend` | Default `epoll_io_backend` contract |
| `io_backend_policy` | `TCP_SERVER_IO_BACKEND` replacement running a `server` on a recording backend |
| `reactor_isolated` | A real `reactor` driven by a fake `reactor_host` with no `server` (I1–I13): echo/stats, `submit_send`, PING, orderly close vs RST on failure, host `stop_requested` on `stop()` in callbacks (including shutdown teardown), `run_view` shutdown without failure, `reactor_settings` (`allow_unknown_frame_types`), host-declined open rollback, single-socket `submit_new_connection` idle clock at handoff, null `owner` never matching `callback_scope`, `idle_timeouts` unaffected in normal runs |
| `handler_pool` | `handler_pool` alone and through `server` (P1–P10, S1–S2): per-conn order/exclusion and cross-conn parallelism, queue cap, idempotent `stop()` dropping unstarted work, unstarted pool refusal, `callback_scope` owner identity, task exceptions contained and scope restored, restart after `stop()`, duplicate `start()` refused, worker self-`stop()` joined externally, concurrent `offload` racing `stop()`, `server::offload` forwarding and disabled-pool refusal |
| `settings_snapshot` | Resolved `reactor_settings` reaching the reactor from `server` (T1–T5): `frame_assembly_timeout_ms = 0` → 5× idle, explicit assembly deadline, `idle_timeout_ms`/`tick_ms` in the sweep, `allow_unknown_frame_types` and `max_pending_bytes` honoured |

Two suites run twice — `close_semantics` at one reactor and at the default, and
`reactor_spread` at four and at two. A single-reactor run averages away a fault
that belongs to one worker, which is why both counts exist.

## What each configuration can catch

| Configuration | Catches |
|---|---|
| plain | Logic, ordering, protocol and counter errors |
| ASan + UBSan | Use-after-free, out-of-bounds, unaligned or overflowing arithmetic |
| TSan | Data races across reactors, queues, shards and the handler pool |

ASan and TSan cannot be linked into one binary, so they are separate builds —
and slow enough that folding them into the default pass would stop people
running it.

## How a suite is written

A suite is a `main()` that returns non-zero on failure and prints one line per
case. The peer side comes from `harness.h`, which exists because six suites had
each grown their own slightly different client, and a bug in any of them reads
as a bug in the server.

The harness is itself tested. `harness_selftest` covers a frame split across
several writes, a FIN, an RST, a read timeout and a raw socket. It does not yet
cover two frames arriving in one `recv`, which is a known blind spot: the
expectation helper reads into a local buffer and can drop a trailing frame.

## Running it

```bash
bash verify/run.sh                               # plain
ENABLE_ASAN=1 bash verify/run.sh                 # ASan + UBSan
ENABLE_TSAN=1 bash verify/run.sh                 # TSan
ENABLE_ASAN=1 ENABLE_TSAN=1 bash verify/run.sh   # all three

cmake -S . -B build && cmake --build build -j
ctest --test-dir build --output-on-failure
```

## Current state on this machine

The last plain run in this environment passed every suite except
`harness_selftest`, whose case D expects the kernel to deliver an RST for a
bare-socket `SO_LINGER{1,0}` probe. This WSL kernel reports FIN instead: the
same limitation that makes `close_semantics` and `send_results` print `[SKIP]`
for their RST and HUP/ERR cases. It is a property of the host, not a
regression in the header — the CI runner, which has a real kernel, runs those
cases and files the verdict as a workflow annotation.

`cpplint` reports zero findings on the header.

## Benchmarks

Four programs, deliberately outside CI: `bench_rss` (resident memory per idle
connection), `bench_rx` (ingest rate at one, two and four reactors),
`bench_send` (echo round trip at p50 and p99) and `bench_floor` (the same
socket shape with no server in between, as a ceiling). They are driven by
`verify/bench/run.sh` and `verify/bench/matrix.sh`.

No thresholds are asserted. A shared runner hands its cores to other tenants, so
a number recorded there would fail on someone else's load rather than on a
regression; the numbers are only meaningful against numbers taken on the same
machine minutes earlier.

## Potential improvements

- Add the missing `harness_selftest` case: two frames in one `send_all`, then two
  `expect_frame` calls.
- Move the `noexcept` allocation sites listed in
  [`reactor-engine.md`](reactor-engine.md#known-gaps) under a fault-injection
  test, so the terminate paths become regressions rather than findings.
- Either wire `verify/evidence/` into the runner or mark it clearly as
  historical: several probes no longer compile against the current header.
