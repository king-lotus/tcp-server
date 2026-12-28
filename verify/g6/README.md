# G6 Measurement and Verification Tools

Standalone harnesses for the G6 gates in `docs/specs/hybrid-io/acceptance.md`
(§3.3, §3.4 and the approved 2026-12-25 baseline in §5 / `spec.md`). They never
modify library code or host sysctls.

## Build

```bash
OUT_DIR=/tmp/g6-bin \
LIBURING_INCLUDE_DIR=/path/to/liburing/usr/include \
LIBURING_LIB_DIR=/path/to/liburing/lib \
bash verify/g6/build_tools.sh
```

- `LIBURING_INCLUDE_DIR` is passed with `-isystem` (never `-I` or `CPATH`), so
  warnings inside `liburing.h` do not pollute `-Wpedantic` builds.
- For non-standard library paths, also export `LIBRARY_PATH` (link time) and
  `LD_LIBRARY_PATH` (run time). Linking `-luring` needs the shared library
  symlink (in package `liburing2` plus the `-dev` linker symlink or a manual
  `liburing.so -> liburing.so.2` symlink in `LIBURING_LIB_DIR`), not just
  `liburing-dev` headers and `liburing.a`.
- Zero-dependency E artifacts (`server_e`, `server_e_4k`, `client`,
  `seccomp_e`) are checked after build with `ldd` and `nm -D` to contain no
  liburing dependency or undefined `uring_*` symbols.

Artifacts:

| Binary | Build macros | Links liburing | Purpose |
|---|---|---|---|
| `server_e` | default ceiling | no | E-only baseline and rollback target |
| `server_e_4k` | `TCP_SERVER_MAX_FRAME_PAYLOAD=4088` | no | 4K-tier E-only baseline |
| `server_enh` | `TCP_SERVER_ENABLE_IO_URING=1` | yes | E/T/H/auto server |
| `server_enh_4k` | both macros above | yes | 4K-tier E/T/H/auto server |
| `client` | default ceiling | no | `closed` / `open` / `hold` load client |
| `seccomp_e` / `seccomp_enh` | E-only / enhanced | no / yes | seccomp matrix |

The client may send payloads up to 4,088 B against a 4K-tier server because
4,088 B is also below its default ceiling. Always check the server's
`max_frame_payload` in its `start` JSON line: 4K tier means `4088` with
`rbuf_capacity=wbuf_capacity=4096` (never report it as 64 KiB payload).

## Modes and exit semantics

### 1. Seccomp matrix (`seccomp_matrix.cpp`)

Runs 15 scenarios in forked children with real unprivileged seccomp BPF filters
(`no_new_privs` set). Covers `baseline-epoll`, `allow3` (BPF filter active
verified via `SYS_getppid` EPERM canary while the three ring syscalls are
allowed), `io_uring_setup`/`io_uring_enter`/`io_uring_register` blocked with
`EPERM` (and all three with `ENOSYS`, plus simulated non-privileged `EACCES`
class for `io_uring_disabled`), each under both `auto` and `require_uring`.
Checks `effective`, `reason`, `stage`, `raw_errno`, clean fallback echo for
`auto`, refusal without listener for `require_uring`, zero live ring/fd leaks,
and zero ring syscalls for E-only under external `strace`.

Note on `EPERM` on `io_uring_register`: liburing `2.5`
`io_uring_get_probe_ring()` returns `NULL` without setting `errno`, so the
library's opcode-probe stage reports `raw_errno=EIO` (with
`stage="opcode_probe"`, `reason="fallback_e"` or `"strict_refused"`). Fallback
and refusal semantics are exact; only the reported errno is `EIO` instead of
`EPERM`. The matrix asserts this exact stage/errno pair.

Exit code 0 only when all 15 scenarios pass.

### 2. Paired benchmark runner (`paired_runner.py`)

- `prescan`: E baseline over `--reactor-list 8,10,16` pinned via `taskset` to
  `--server-cpus` (choose CPUs inside NUMA node 0) with load on
  `--client-cpus` (disjoint CPUs, ideally NUMA node 1). Writes
  `prescan_result.json`; does not auto-pick formal parameters.
- `pair --candidate H|T|AUTO`: runs `--ee-pairs` E/E noise pairs, then
  `--pairs` counterbalanced E/candidate pairs, plus (with `--run-syscalls`)
  `--syscall-pairs` interleaved `strace` pairs.

`syscall_per_frame` is counted from a separate `strace -f -ttt` run filtered by
syscall entry timestamp in `[wall_meas_start_sec, wall_meas_end_sec]` and by fd
kind (`eventfd` for `read`/`write`, socket for `recv*`/`send*`) using a
mid-window `/proc/<pid>/fd` snapshot. `strace` runs are **never** used for RTT,
throughput or CPU gates. SQE/frame and CQE/frame come from server
`ring_status()` counters interpolated over the client's measurement window.

Per-connection RTT samples use reservoir sampling so the fixed memory budget
covers the whole measurement window rather than only its beginning.

Verdicts are `pass`, `fail` or `undecided` (95% percentile bootstrap CI crossing
a threshold, or E/E noise CI outside `--noise-budget-pct`, yields `undecided`).
Absolute ceilings are `p99 <= 2 ms` and `p99.9 <= 10 ms` on paired median
candidate RTT (stricter of relative and absolute applies). Minimum gain gate
(acceptance.md §3.4): `syscall/frame <= 0.90 AND cpu/frame <= 1.05` OR
`cpu/frame <= 0.90 AND syscall/frame <= 1.05`, throughput `>= 0.97`, RSS
delta/conn `<= 128 B`, no error increase, zero unexpected CQEs.

Exit codes for `pair`: `0` for `pass` or any non-authoritative smoke run, `1`
for authoritative `fail`, `2` for authoritative `undecided`.

### 3. V11 4K soak (`v11_soak.py`)

Uses `server_enh_4k` (4K tier checked at startup), separate server and client
processes on disjoint CPU sets, `--multi-src 1` (`127.x.y.z` client source
addresses) to exceed 28,231 loopback connections per source IP without sysctl
changes. Runs `--rounds` rounds of `--round-min` minutes after warm-up and ramp.
Server `idle_timeout_ms` defaults to above the total connection lifetime
(`warm_hold_s + ramp_s + round_min*60 + margin`) and is verified; the default
`120000` ms is never allowed to kill silent connections mid-soak.

Records server RSS independently (runner `/proc/<pid>/smaps_rollup` reads and
server JSONL) strictly separate from client RSS. Checks first-10-min vs
last-10-min server RSS median growth `<= 2%` (first/last quarter windows for
short smokes), zero unexpected disconnects/rejections/drops/errors, and zero
leases/rings/`buffer_bytes` and `opens == closes` on exit.

`v11_soak.py --compare E.json H.json` checks 1M total RSS `H/E <= 1.05` and
per-connection RSS delta `H - E <= 128 B` (1M total RSS is also what the soak
budget check uses).

### 4. Shutdown / rollback and EMFILE drills (`shutdown_drills.py`)

`--drills` sequential drills on one fixed port: H server under closed-loop echo
load, probe thread synchronized to SIGTERM measures stop-accept time (`first
connect_ex != 0`), and background load client receives SIGTERM at the same
moment so peers close sockets for a normal graceful drain. Records 20 ms
post-refusal reopen count, graceful stop time,
drain-after-accept-closed time, process exit time, pre-exit in-process release
(`conns == 0`, `buffer_bytes == 0`, `live_rings == 0`, `opens == closes`,
`drained == 1`), then immediately starts the zero-dependency E artifact on the
same port and verifies real echo.

EMFILE checks run on the real production binary with zero test hooks: for each
child only, `preexec_fn` sets `RLIMIT_NOFILE` (`soft = hard = lim`) and
`pass_fds` passes `filler` `/dev/null` descriptors opened by the parent and
closed in the parent immediately after `Popen` (parent limits untouched; only
the child keeps those `filler` descriptors open until exit; no sudo, no
sysctl). Hard is lowered in the child so `warn_fd_ceiling` cannot raise soft
away. With small `max_connections=32` and `4` reactors the
scan finds a `(lim, filler)` pair where ring precheck fails with real kernel
`EMFILE` (`errno=24`) while E resource recheck after ring teardown still fits:
`auto` must fall back with `reason="fallback_e"`, `raw_errno=24` and serve
real echo; `require_uring` at the identical `(lim, filler)` must refuse with
`reason="strict_refused"`, `errno=24` and `port=0` (exit code 3).

### Non-authoritative smokes

Runs shorter than §3.3 / §3.4 minimums (warmup `< 30 s`, measure `< 120 s`,
`< 5` pairs, `< 10^6` samples, missing `--run-syscalls`, `< 10` shutdown drills
or skipped EMFILE checks, V11 target `< 1M` or rounds `< 60 min`) always report
`authoritative=false` and `gate_verdict="non_authoritative_smoke"`. Their
`computed_verdict` is recorded only to show how the decision logic evaluated
the sample; **a smoke run never constitutes G6 acceptance**.
