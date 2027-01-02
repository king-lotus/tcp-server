#!/usr/bin/env bash
# Run the tcp-server verification suite. Linux only.
#
#     bash verify/run.sh
#
# There is no second, host-side check any more: the header needs epoll and
# eventfd, so the machine that can compile it is the machine that has to run
# it. Everything this project claims is settled by building and running it
# here, on a kernel that can express the states the suites ask about.
#
# Optional switches (each can be combined):
#   ENABLE_ASAN=1   rebuild under AddressSanitizer + UndefinedBehaviorSanitizer,
#                   which is what the lifetime and arithmetic defects need to be
#                   proven fixed rather than merely not observed.
#   ENABLE_TSAN=1   rebuild under ThreadSanitizer, which is what every published
#                   race in this file ultimately needed.
#   SKIP_PLAIN=1    skip the plain build and run, for parallel CI jobs where
#                   each matrix leg runs exactly one configuration on its own
#                   runner. Requires ENABLE_ASAN=1 and/or ENABLE_TSAN=1.
#                   Default 0.
#                   Pre-checks (cpplint, FSM generator, hook privacy) still run.
#   SKIP_PRECHECK=1 skip cpplint, the FSM generator check and the hook privacy
#                   probe; used by the build/test matrix legs because a
#                   separate precheck leg runs them once. Default 0.
#   PRECHECK_ONLY=1 run only those pre-checks and exit; no build or tests.
#                   Default 0. Cannot be combined with SKIP_PRECHECK=1.
#   ENABLE_SLOW=1   also run the EMFILE probe, a separate kernel-behaviour
#                   assertion with its own timeout. CI calls its script
#                   directly instead of rerunning the matrix here.
#
# Both are separate configurations rather than one combined build: ASan and TSan
# cannot be linked into the same binary, and a run under either is slow enough
# that folding it into the default pass would stop people running it.
#
# Idempotent: safe to rerun; the toolchain install is skipped once g++ exists.
# Parallel invocations on the SAME machine must each set their own
# VERIFY_OUT_DIR: binaries and gen_conn_fsm share fixed names inside $out, and
# concurrent suites that pick ports via harness::free_port() can race between
# its close and re-bind.
set -euo pipefail

# Directory of this script -> project root (one level up from verify/).
here="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
proj="$(dirname "$here")"
cd "$proj"

echo "== project: $proj =="

# Build artifacts live under the home cache by default rather than /tmp, which
# some sandboxes mount in a way that makes every compile ask for permission.
# VERIFY_OUT_DIR overrides it.
out="${VERIFY_OUT_DIR:-$HOME/.cache/tcp-server-verify}"
mkdir -p "$out"
echo "== build dir: $out =="

# ---- toolchain ------------------------------------------------------------
if ! command -v g++ >/dev/null 2>&1; then
    echo "== installing build-essential (needs network + your sudo password) =="
    sudo apt-get update -qq
    sudo apt-get install -y -qq build-essential
fi
g++ --version | head -1

# Every build below runs from the project root, so `include` resolves against
# it. Sources include the header and harness by bare name; the ../.. arithmetic
# that used to sit in twenty files was the thing that made any move expensive.
base_flags=(-std=c++17 -Wall -Wextra -Wpedantic -Wshadow -pthread -Iinclude
            -Iverify/support)
# The FSM suite links two versions of the header into one binary: the new
# conn_machine from the working tree and the close_fsm it replaced, kept as a
# checked-in oracle at the branch point (8d55d8f). #pragma once is path-based,
# so the two files can coexist inside separate namespaces.
fsm_flags=("${base_flags[@]}"
           -DNEWH='"tcp-server.h"' -DOLDH='"tcp-server-mt.prev.h"')

# The test uses the same switches to build, so both must agree on the macro or
# the harness silently compiles itself away. It cannot: fault_injection.cpp
# #errors without it. That is deliberate -- see the file header.
build() {
    local label="$1"; shift
    echo "== building [$label] =="
    g++ "${base_flags[@]}" "$@" verify/suites/close_semantics.cpp -o "$out/close_semantics"
    g++ "${base_flags[@]}" "$@" verify/suites/idle_semantics.cpp -o "$out/idle_semantics"
    g++ "${base_flags[@]}" "$@" verify/suites/ping_pong.cpp -o "$out/ping_pong"
    g++ "${base_flags[@]}" "$@" verify/suites/send_results.cpp -o "$out/send_results"
    g++ "${base_flags[@]}" "$@" verify/suites/backpressure.cpp -o "$out/backpressure"
    g++ "${base_flags[@]}" "$@" verify/suites/task_budget.cpp -o "$out/task_budget"
    g++ "${base_flags[@]}" "$@" verify/suites/lazy_buffers.cpp -o "$out/lazy_buffers"
    g++ "${base_flags[@]}" "$@" verify/suites/fault_injection.cpp \
        -o "$out/fault_injection"
    g++ "${base_flags[@]}" "$@" verify/suites/reactor_spread.cpp -o "$out/reactor_spread"
    g++ "${base_flags[@]}" "$@" verify/suites/config_budget.cpp -o "$out/config_budget"
    g++ "${base_flags[@]}" "$@" verify/suites/harness_selftest.cpp -o "$out/harness_selftest"
    g++ "${base_flags[@]}" "$@" verify/suites/watermark.cpp -o "$out/watermark"
    g++ "${base_flags[@]}" "$@" verify/suites/hardening.cpp -o "$out/hardening"
    g++ "${base_flags[@]}" "$@" verify/suites/frame_codec.cpp -o "$out/frame_codec"
    g++ "${fsm_flags[@]}" "$@" verify/suites/tcp_server_fsm_test.cpp \
        -o "$out/tcp_server_fsm_test"
    g++ "${base_flags[@]}" "$@" verify/suites/latency_histograms.cpp \
        -o "$out/latency_histograms"
    g++ "${base_flags[@]}" "$@" verify/suites/sweep_slices.cpp \
        -o "$out/sweep_slices"
    g++ "${base_flags[@]}" "$@" verify/suites/sweep_cursor.cpp \
        -o "$out/sweep_cursor"
    g++ "${base_flags[@]}" "$@" verify/suites/write_through.cpp \
        -o "$out/write_through"
    g++ "${base_flags[@]}" "$@" verify/suites/review_stress.cpp \
        -o "$out/review_stress"
    g++ "${base_flags[@]}" "$@" verify/suites/io_backend.cpp \
        -o "$out/io_backend"
    g++ "${base_flags[@]}" "$@" verify/suites/io_backend_policy.cpp \
        -o "$out/io_backend_policy"
    g++ "${base_flags[@]}" "$@" verify/suites/reactor_isolated.cpp \
        -o "$out/reactor_isolated"
    g++ "${base_flags[@]}" "$@" verify/suites/handler_pool.cpp \
        -o "$out/handler_pool"
    g++ "${base_flags[@]}" "$@" verify/suites/settings_snapshot.cpp \
        -o "$out/settings_snapshot"
    # The seam suite selects its policy in this TU only; a second
    # policy in the same binary would be an ODR violation.
    g++ "${base_flags[@]}" "$@" \
        -DTCP_SERVER_SYSCALL_POLICY=tcp_server::seam_policy \
        verify/suites/syscall_seam.cpp -o "$out/syscall_seam"
}

run_all() {
    local label="$1"
    local failed=0
    local launcher=()
    # TSan reserves a fixed shadow region and cannot cope with a randomised
    # address space on kernels that hand out high vm.mmap_rnd_bits (Ubuntu 24.04
    # and later): every binary dies with "FATAL: ThreadSanitizer: unexpected
    # memory mapping" before main(). Starting the process with ASLR off is the
    # fix that does not need root -- the sanitizer still runs, it just knows
    # where it is.
    if [ "$label" = "tsan" ]; then
        launcher=(setarch "$(uname -m)" -R)
    fi
    echo "---- running [$label] ----"

    # Plain runs are the fast path; sanitizer builds are several times slower,
    # and a 180s bound that a healthy suite only just fits is a flaky gate, not
    # a hang detector. The per-run bound only matters when something is stuck.
    local run_timeout=180
    [ "$label" = "plain" ] || run_timeout=300

    for attempt in "close_semantics, default reactors:$out/close_semantics" \
                   "close_semantics, CS_REACTORS=1:env CS_REACTORS=1 $out/close_semantics" \
                   "idle_semantics:$out/idle_semantics" \
                   "ping_pong:$out/ping_pong" \
                   "send_results:$out/send_results" \
                   "backpressure:$out/backpressure" \
                   "task_budget:$out/task_budget" \
                   "lazy_buffers:$out/lazy_buffers" \
                   "fault_injection:$out/fault_injection" \
                   "reactor_spread, default reactors:$out/reactor_spread" \
                   "reactor_spread, RS_REACTORS=2:env RS_REACTORS=2 $out/reactor_spread" \
                   "config_budget:$out/config_budget" \
                   "harness_selftest:$out/harness_selftest" \
                   "watermark:$out/watermark" \
                   "hardening:$out/hardening" \
                   "frame_codec:$out/frame_codec" \
                   "tcp_server_fsm_test:$out/tcp_server_fsm_test" \
                   "latency_histograms:$out/latency_histograms" \
                   "sweep_slices:$out/sweep_slices" \
                   "sweep_cursor:$out/sweep_cursor" \
                   "write_through:$out/write_through" \
                   "review_stress:$out/review_stress" \
                   "io_backend:$out/io_backend" \
                   "io_backend_policy:$out/io_backend_policy" \
                   "reactor_isolated:$out/reactor_isolated" \
                   "handler_pool:$out/handler_pool" \
                   "settings_snapshot:$out/settings_snapshot" \
                   "syscall_seam:$out/syscall_seam"; do
        local name="${attempt%%:*}"
        local cmd="${attempt#*:}"
        local rc=0
        # A bounded run: a hang has to present as a failure, not as a long coffee.
        timeout "$run_timeout" "${launcher[@]}" bash -c "$cmd" || rc=$?
        echo "   [$label] $name -> rc=$rc"
        [ "$rc" -eq 0 ] || failed=1
    done
    return "$failed"
}

overall=0

if [ "${PRECHECK_ONLY:-0}" = "1" ] && [ "${SKIP_PRECHECK:-0}" = "1" ]; then
    echo "PRECHECK_ONLY=1 and SKIP_PRECHECK=1 are mutually exclusive" >&2
    exit 1
fi

if [ "${SKIP_PRECHECK:-0}" != "1" ]; then

# ---- cpplint -------------------------------------------------------------
# Two things here are traps and both cost real time when missed.
#
# 1. cpplint exits 0 whether it found anything or not. Verified: a file holding
#    `int x = (size_t)y;` reports "Total errors found: 2" and still exits 0. So
#    the count has to be parsed out of its output; asking for $? is how this
#    becomes another check that cannot fail.
# 2. `Total errors found:` is printed only when the number is non-zero -- a clean
#    file prints nothing beyond "Done processing". Zero and "did not run" look
#    the same, so every run lints a file that certainly offends first, and the
#    clean result below is not believed unless that file did offend.
# Ubuntu 24.04 marks its system python externally managed (PEP 668), so the
# plain install is refused there. The fallback is for images that predate that.
if ! python3 -m cpplint --version >/dev/null 2>&1; then
    python3 -m pip install -q cpplint 2>/dev/null ||
        python3 -m pip install -q --break-system-packages cpplint
fi

run_cpplint() {
    echo "== cpplint =="
    local out control total
    printf 'int x = (size_t)y;\n' > .cpplint_control.h
    control=$(python3 -m cpplint --quiet .cpplint_control.h 2>&1 |
              sed -n 's/^Total errors found: //p')
    rm -f .cpplint_control.h
    case "$control" in
        ''|*[!0-9]*) echo "  [FAIL] the control run did not produce a finding count"
                     echo "         (got: '$control'); a clean result below would mean nothing"
                     return 1 ;;
    esac
    if [ "$control" -eq 0 ]; then
        echo "  [FAIL] cpplint reported 0 findings in a file that certainly has them"
        return 1
    fi
    echo "  control: $control findings, as expected"

    if [ ! -r include/tcp-server.h ]; then
        echo "  [FAIL] include/tcp-server.h is not readable"
        return 1
    fi
    # Not --quiet: cpplint 2.x suppresses its "Done processing" line under
    # --quiet, and that line is what distinguishes a clean file from one the
    # tool never opened.
    out=$(python3 -m cpplint include/tcp-server.h 2>&1)
    case "$out" in
        *Traceback*|*"No such file"*|*"command not found"*)
            echo "  [FAIL] cpplint did not run:"
            printf '%s\n' "$out" | tail -5
            return 1 ;;
    esac
    # "No findings" and "never looked at the file" both leave `total` empty.
    # cpplint prints this line whenever it actually processed the file, so its
    # absence is the only thing that tells the two apart.
    case "$out" in
        *"Done processing include/tcp-server.h"*) ;;
        *)
            echo "  [FAIL] cpplint did not process include/tcp-server.h:"
            printf '%s\n' "$out" | tail -5
            return 1 ;;
    esac
    total=$(printf '%s\n' "$out" | sed -n 's/^Total errors found: //p')
    [ -z "$total" ] && total=0     # printed only when the count is non-zero
    printf '  tcp-server.h: %s findings\n' "$total"
    [ "$total" -eq 0 ]
}

run_cpplint || overall=1
echo

# ---- generated state machine --------------------------------------------
# The FSM table in the header, the test cases and docs/conn-fsm.md are all
# generated from tools/conn_fsm_spec.h. A stale copy is a gate failure, not a
# documentation detail, so every run re-derives the three and compares them.
run_generator_check() {
    echo "== generated state machine =="
    g++ -std=c++17 -O1 -Iinclude -Iverify/support \
        tools/gen_conn_fsm.cpp -o "$out/gen_conn_fsm" || return 1
    "$out/gen_conn_fsm" --check \
        --header include/tcp-server.h \
        --cases verify/suites/conn_fsm_cases.inc \
        --doc docs/conn-fsm.md
}
run_generator_check || overall=1
echo

# ---- test-hook privacy -------------------------------------------------
# The fault switches are always-present private members reached only through
# the harness friend. This is a compile-only probe, cheap enough to keep in the
# gate rather than in evidence/, where nobody would run it.
if ! bash verify/evidence/probe_test_hooks_private.sh; then
    overall=1
fi
echo

fi  # SKIP_PRECHECK

if [ "${PRECHECK_ONLY:-0}" = "1" ]; then
    echo "precheck-only: pre-checks $([ "$overall" -eq 0 ] && echo passed || echo FAILED)"
    exit "$overall"
fi

if [ "${SKIP_PLAIN:-0}" = "1" ] && [ "${ENABLE_ASAN:-0}" != "1" ] &&
   [ "${ENABLE_TSAN:-0}" != "1" ]; then
    echo "SKIP_PLAIN=1 requires ENABLE_ASAN=1 and/or ENABLE_TSAN=1: refusing to run zero test configurations" >&2
    exit 1
fi

if [ "${SKIP_PLAIN:-0}" != "1" ]; then
    build "plain"
    run_all "plain" || overall=1
fi

if [ "${ENABLE_ASAN:-0}" = "1" ]; then
    # -fno-sanitize=vptr: the vptr check false-positives on make_shared's
    # in-place control blocks under ASan -- it reports at the release, the copy
    # and the construction site, while Valgrind finds no invalid access, ASan's
    # own use-after-free tracking is silent, and TSan is silent. Evidence and
    # reproduction: docs/emfile-test-checklist.md,
    # verify/evidence/repro_ubsan_vptr.sh.
    build "asan+ubsan" -g -fsanitize=address,undefined -fno-sanitize=vptr \
          -fno-omit-frame-pointer
    run_all "asan+ubsan" || overall=1
fi

if [ "${ENABLE_TSAN:-0}" = "1" ]; then
    build "tsan" -g -fsanitize=thread -fno-omit-frame-pointer
    run_all "tsan" || overall=1
fi

if [ "${ENABLE_SLOW:-0}" = "1" ]; then
    bash verify/evidence/run_emfile.sh || overall=1
    echo
fi

cat <<EOF

=================================================================
 Result: $([ "$overall" -eq 0 ] && echo "all configurations passed" || echo "FAILURES - see above")

 Reading the output:
  - close_semantics prints [phase] lines that dump every counter. Read them as
    deltas: accepted/rejected says whether the accept loop handed the connection
    over, queue_drops says whether a reactor refused the task, epoll_ctl_errors says
    whether it refused the descriptor, and reactor_failures says whether the
    worker is alive at all. From the client side all four look identical.
  - CS_REACTORS=1 matters because pick_reactor() hands connections out
    round-robin: with several workers a fault that belongs to one of them gets
    averaged away.
  - idle_semantics asks what "idle" is measured in, and answers it with three
    peers at the same byte rate: one inside a frame it has not finished, one
    silent, one sending complete frames. Only the middle one may be closed. A
    failure in the first case with the other two still passing is the clock
    measuring frames instead of bytes.
  - ping_pong covers the read path's most conditional branch, which no case had
    executed at all: PING on a healthy connection, and PING in flight with a
    close. It asserts the PONG is counted (bytes_sent == 8 per PONG, the header
    size) and that one past a close request is dropped rather than answered
    over the FIN.
  - send_results asks what send_to() can say back: one assertion per send_result
    value, because four of the five had none anywhere in the suite and a correct
    unguarded branch is free to change. overloaded is reached by a frame larger
    than a 32-byte ceiling rather than by racing the drain. It also counts
    accept_errors in a forked child whose descriptor ceiling is below the number
    of peers knocking -- the one accept failure that is predictable at startup
    and leaves no other symptom.
  - reactor_spread asks the one thing no other suite asked: which reactor owns a
    connection. Eight connections over four reactors have to be handled by four
    distinct threads -- that is pick_reactor()'s round-robin, and an
    implementation that always returned the first reactor leaves every other
    suite green. It runs twice, at four reactors and at two, so the assertion is
    shown to follow the configuration rather than a constant in the test.
  - frame_codec checks the eight header bytes without a socket: every status
    at its boundary, equivalence against the byte order the reactor used
    before the extraction, and 200000 deterministic inputs through the fuzz
    entry point. verify/fuzz/decode_header.dict is the libFuzzer word list for
    driving that same entry point under clang's fuzzer.
  - tcp_server_fsm_test checks conn_machine directly: it re-derives the 77
    states from the five rules, checks every generated cell against the
    transition() the header ships, diffs the whole machine against the oracle
    in tools/conn_fsm_spec.h, and runs 40x20000 random walks against the
    close_fsm it replaced. Test 7 is the one intentional difference -- a drained
    budget is clamped at zero so a second close request cannot re-measure it.
    The checked-in verify/support/tcp-server-mt.prev.h is the branch-point oracle; the
    generator, tools/gen_conn_fsm.cpp, rewrites docs/conn-fsm.md.
  - latency_histograms checks the opt-in latency histograms for loop-lag,
    handler-duration and queue-wait, including that they stay empty when the
    config flag is off.
  - A [SKIP] line is a case that asked the machine a question first and did not
    like the answer. It names what it checked. It is not a pass. send_results'
    hup/err case is one of these on hosts that report an aborted connection as
    an ordinary FIN: EPOLLHUP|EPOLLERR is then never delivered, so the branch
    cannot be reached from there. The EMFILE probe can do the same when the
    accept queue never reaches the descriptor ceiling; it runs only with
    ENABLE_SLOW=1 or as verify/evidence/run_emfile.sh in CI.

 If a case fails, paste the whole output back -- first without CS_REACTORS, then
 with it.
=================================================================
EOF
exit "$overall"
