#!/usr/bin/env bash
# Build G6 measurement tools under verify/g6/ without touching repo defaults.
#
# Usage:
#   OUT_DIR=/tmp/g6-bin bash verify/g6/build_tools.sh
#
# Optional liburing non-standard prefix (must use -isystem, never -I/CPATH):
#   LIBURING_INCLUDE_DIR=/path/to/usr/include
#   LIBURING_LIB_DIR=/path/to/lib
#
# Artifacts produced in OUT_DIR:
#   server_e           E-only server (default payload ceiling, 0 liburing)
#   server_e_4k        E-only server (-DTCP_SERVER_MAX_FRAME_PAYLOAD=4088)
#   server_enh         Enhanced server (default payload ceiling, -luring)
#   server_enh_4k      Enhanced server (4K tier payload ceiling 4088)
#   client             Load client (default ceiling, covers 56B..64KiB tiers)
#   seccomp_e          seccomp matrix E-only binary
#   seccomp_enh        seccomp matrix enhanced binary

set -euo pipefail

here="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
proj="$(cd "$here/../.." && pwd)"
cd "$proj"

out="${OUT_DIR:-/tmp/g6-bin}"
mkdir -p "$out"

inc_args=()
lib_args=()
if [ -n "${LIBURING_INCLUDE_DIR:-}" ]; then
    inc_args=(-isystem "$LIBURING_INCLUDE_DIR")
fi
if [ -n "${LIBURING_LIB_DIR:-}" ]; then
    lib_args=(-L"$LIBURING_LIB_DIR")
fi

common=(-std=c++17 -O2 -Wall -Wextra -Wpedantic -Wshadow -pthread -Iinclude)

echo "== building E-only servers (zero liburing) =="
g++ "${common[@]}" verify/g6/bench_server.cpp -o "$out/server_e"
g++ "${common[@]}" -DTCP_SERVER_MAX_FRAME_PAYLOAD=4088 \
    verify/g6/bench_server.cpp -o "$out/server_e_4k"
g++ "${common[@]}" verify/g6/bench_client.cpp -o "$out/client"
g++ "${common[@]}" verify/g6/seccomp_matrix.cpp -o "$out/seccomp_e"

echo "== building enhanced servers and seccomp matrix (liburing 2.5) =="
g++ "${common[@]}" "${inc_args[@]}" -DTCP_SERVER_ENABLE_IO_URING=1 \
    verify/g6/bench_server.cpp "${lib_args[@]}" -luring \
    -o "$out/server_enh"
g++ "${common[@]}" "${inc_args[@]}" -DTCP_SERVER_MAX_FRAME_PAYLOAD=4088 \
    -DTCP_SERVER_ENABLE_IO_URING=1 verify/g6/bench_server.cpp \
    "${lib_args[@]}" -luring -o "$out/server_enh_4k"
g++ "${common[@]}" "${inc_args[@]}" -DTCP_SERVER_ENABLE_IO_URING=1 \
    verify/g6/seccomp_matrix.cpp "${lib_args[@]}" -luring \
    -o "$out/seccomp_enh"

for bin in server_e server_e_4k client seccomp_e; do
    if ldd "$out/$bin" | grep -q 'liburing'; then
        echo "[FAIL] $bin unexpectedly links liburing" >&2
        exit 1
    fi
    if nm -D "$out/$bin" | grep -q 'U .*uring_'; then
        echo "[FAIL] $bin has undefined liburing symbols" >&2
        exit 1
    fi
    echo "  verified zero liburing dependency: $bin"
done

echo "built G6 tools into $out"
