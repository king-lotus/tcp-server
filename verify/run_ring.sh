#!/usr/bin/env bash
# G3/G4/G5 enhanced-build gate: io_uring ring, startup pre-check/barrier,
# G4 T-mode (sync RX + io_uring single-shot TX) and G5 H-mode (io_uring
# single-shot RX + TX) business SQE coverage.
#
#     bash verify/run_ring.sh
#
# Optional switches (combine like verify/run.sh):
#   ENABLE_ASAN=1   also run AddressSanitizer + UndefinedBehaviorSanitizer
#   ENABLE_TSAN=1   also run ThreadSanitizer
#
# This script links -luring and needs liburing-dev. It NEVER replaces
# verify/run.sh: the default E artifact stays zero-dependency and is gated
# separately by verify/run.sh. A host without a working io_uring kernel (or
# with io_uring blocked by seccomp) only proves E/fallback and simulated-ring
# coverage here, never a real-kernel ring pass.

set -euo pipefail

here="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
proj="$(dirname "$here")"
cd "$proj"

# Same fd soft-limit hygiene as the suites require: WSL defaults to 4096 hard
# or low soft limits that break multi-reactor 32-owner cases.
if [ "$(ulimit -Sn)" -lt 65536 ] && [ "$(ulimit -Hn)" -ge 65536 ]; then
    ulimit -n 65536 || true
fi

out="${VERIFY_OUT_DIR:-$HOME/.cache/tcp-server-verify}/ring"
rm -rf "$out"
mkdir -p "$out"

echo "== enhanced build dir: $out =="

if ! printf '#include <liburing.h>\nint main(){return 0;}\n' |
     g++ -x c++ - -luring -o "$out/liburing_probe" 2>"$out/liburing_probe.log"; then
    echo "[FAIL] liburing headers/library are required for verify/run_ring.sh"
    cat "$out/liburing_probe.log"
    exit 1
fi
rm -f "$out/liburing_probe"

if ! command -v strace >/dev/null 2>&1; then
    echo "[FAIL] strace is required for the external zero-ring-syscall proof"
    exit 1
fi

base_flags=(-std=c++17 -Wall -Wextra -Wpedantic -Wshadow -pthread -Iinclude
            -Iverify/support -Itools -DTCP_SERVER_ENABLE_IO_URING=1)
link_flags=(-luring)

build() {
    local label="$1"; shift
    echo "== building [$label] =="
    g++ "${base_flags[@]}" "$@" verify/suites/ring_startup_matrix.cpp \
        "${link_flags[@]}" -o "$out/ring_startup_matrix"
    g++ "${base_flags[@]}" "$@" verify/suites/ring_lifecycle.cpp \
        "${link_flags[@]}" -o "$out/ring_lifecycle"
    g++ "${base_flags[@]}" "$@" verify/suites/ring_tx_accept.cpp \
        "${link_flags[@]}" -o "$out/ring_tx_accept"
    g++ "${base_flags[@]}" "$@" verify/suites/ring_tx_lifecycle.cpp \
        "${link_flags[@]}" -o "$out/ring_tx_lifecycle"
    g++ "${base_flags[@]}" "$@" verify/suites/ring_rx_accept.cpp \
        "${link_flags[@]}" -o "$out/ring_rx_accept"
    g++ "${base_flags[@]}" "$@" verify/suites/ring_rx_lifecycle.cpp \
        "${link_flags[@]}" -o "$out/ring_rx_lifecycle"
}

run_all() {
    local label="$1"
    local failed=0
    local launcher=()
    if [ "$label" = "tsan" ]; then
        launcher=(setarch "$(uname -m)" -R)
    fi
    echo "---- running [ring:$label] ----"
    local run_timeout=180
    [ "$label" = "plain" ] || run_timeout=300

    for attempt in "ring_startup_matrix:$out/ring_startup_matrix" \
                   "ring_lifecycle:$out/ring_lifecycle" \
                   "ring_tx_accept:$out/ring_tx_accept" \
                   "ring_tx_lifecycle:$out/ring_tx_lifecycle" \
                   "ring_rx_accept:$out/ring_rx_accept" \
                   "ring_rx_lifecycle:$out/ring_rx_lifecycle"; do
        local name="${attempt%%:*}"
        local cmd="${attempt#*:}"
        local rc=0
        timeout "$run_timeout" "${launcher[@]}" bash -c "$cmd" || rc=$?
        echo "   [ring:$label] $name -> rc=$rc"
        [ "$rc" -eq 0 ] || failed=1
    done
    return "$failed"
}

run_cpplint() {
    echo "== enhanced cpplint =="
    # CPPLINT.cfg sets extensions=h (it exists for tcp-server-mt.h), and
    # cpplint applies CPPLINT.cfg after CLI flags, so linting .cpp files from
    # inside the worktree silently skips them ("Ignoring ... (h)") and still
    # prints "Done processing". Lint headers in place with CPPLINT.cfg, and
    # lint .cpp copies in a temp dir outside CPPLINT.cfg's reach.
    local headers=(verify/support/test_ring_policy.h)
    local suites=(ring_startup_matrix ring_lifecycle
                  ring_tx_accept ring_tx_lifecycle
                  ring_rx_accept ring_rx_lifecycle)
    local lint_tmp="$out/cpplint"
    rm -rf "$lint_tmp"
    mkdir -p "$lint_tmp"
    local s f out total rc=0
    printf 'int x = (size_t)y;\n' > "$lint_tmp/control_bad.cpp"
    out=$(cd "$lint_tmp" && python3 -m cpplint \
        --linelength=80 --filter=-legal/copyright control_bad.cpp 2>&1)
    total=$(printf '%s\n' "$out" | sed -n 's/^Total errors found: //p')
    if [ -z "$total" ] || [ "$total" -eq 0 ]; then
        echo "  [FAIL] cpplint .cpp control reported 0 findings (skipped?)"
        printf '%s\n' "$out" | tail -5
        rc=1
    else
        printf '  cpplint .cpp control: %s findings, as expected\n' "$total"
    fi
    for f in "${headers[@]}"; do
        [ -r "$f" ] || continue
        out=$(python3 -m cpplint "$f" 2>&1)
        case "$out" in
            *"Done processing $f"*) ;;
            *)
                echo "  [FAIL] cpplint did not process $f"
                printf '%s\n' "$out" | tail -5
                rc=1
                continue
                ;;
        esac
        total=$(printf '%s\n' "$out" | sed -n 's/^Total errors found: //p')
        [ -z "$total" ] && total=0
        printf '  %s: %s findings\n' "$f" "$total"
        [ "$total" -eq 0 ] || rc=1
    done
    for s in "${suites[@]}"; do
        [ -r "verify/suites/$s.cpp" ] || continue
        cp "verify/suites/$s.cpp" "$lint_tmp/$s.cpp"
        out=$(cd "$lint_tmp" && python3 -m cpplint \
            --linelength=80 --filter=-legal/copyright "$s.cpp" 2>&1)
        case "$out" in
            *"Done processing $s.cpp"*) ;;
            *)
                echo "  [FAIL] cpplint did not process $s.cpp"
                printf '%s\n' "$out" | tail -5
                rc=1
                continue
                ;;
        esac
        case "$out" in
            *Ignoring*)
                echo "  [FAIL] cpplint ignored $s.cpp"
                printf '%s\n' "$out" | tail -5
                rc=1
                continue
                ;;
        esac
        total=$(printf '%s\n' "$out" | sed -n 's/^Total errors found: //p')
        [ -z "$total" ] && total=0
        printf '  %s.cpp: %s findings\n' "$s" "$total"
        [ "$total" -eq 0 ] || rc=1
    done
    rm -rf "$lint_tmp"
    return "$rc"
}

overall=0
run_cpplint || overall=1

echo "== V01 external zero-dependency and zero-ring-syscall proof =="
bash verify/evidence/probe_ring_v01.sh || overall=1

build "plain"
run_all "plain" || overall=1

if [ "${ENABLE_ASAN:-0}" = "1" ]; then
    build "asan+ubsan" -g -fsanitize=address,undefined -fno-sanitize=vptr \
        -fno-omit-frame-pointer
    run_all "asan+ubsan" || overall=1
fi
if [ "${ENABLE_TSAN:-0}" = "1" ]; then
    build "tsan" -g -fsanitize=thread -fno-omit-frame-pointer
    run_all "tsan" || overall=1
fi

echo "== run_ring.sh result: overall=$overall =="
exit "$overall"
