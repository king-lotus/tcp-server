#!/usr/bin/env bash
# One-shot 1M-connection RSS/health bench for a bare-metal Linux host.
#
#   sudo bash verify/bench/run_1m.sh
#
# The client and server live in one process on loopback, so the process needs
# two descriptors per connection (client fd + accepted fd). Raise the fd and
# port ceilings first; on a 252 GB host the kernel-socket cost is the only
# thing this size of connection count can hit.
#
# Runs three steps: 100k warm-up, 1M measured, then a repeat of 1M to show
# the number is stable. Each step uses the 4 KB protocol via a compile-time
# override, the same profile used for the earlier 20k/100k baselines.
set -euo pipefail

here="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
proj="$(dirname "$(dirname "$here")")"
cd "$proj"

OUT="${VERIFY_OUT_DIR:-$HOME/.cache/tcp-server-verify-1m}"
mkdir -p "$OUT"
FLAGS="-std=c++17 -O2 -g -pthread -Iinclude -DTCP_SERVER_MAX_FRAME_PAYLOAD=4088"

if [ "$(id -u)" -ne 0 ]; then
    echo "run as root: sudo bash $0" >&2
    exit 1
fi

echo "== machine =="
nproc
free -h | head -2
cat /proc/sys/fs/file-max

echo "== raising limits =="
# 1M connections in one process = ~2M fds. Leave headroom.
sysctl -w fs.file-max=4000000 >/dev/null
# 127/8 gives ~16k source addresses; the bench rotates one per 60k clients.
sysctl -w net.ipv4.ip_local_port_range="1024 65535" >/dev/null
# Keep per-socket kernel buffers small: 1M x 128 KB default would be 128 GB.
sysctl -w net.ipv4.tcp_rmem="4096 16384 4194304" >/dev/null
sysctl -w net.ipv4.tcp_wmem="4096 16384 4194304" >/dev/null
ulimit -Hn 4000000
ulimit -Sn 4000000
echo "nofile: $(ulimit -Sn)"
echo "ports:  $(sysctl -n net.ipv4.ip_local_port_range)"

echo "== building =="
g++ $FLAGS verify/bench/rss.cpp -o "$OUT/bench_rss"
g++ --version | head -1

run_step() {
    local n="$1" tag="$2"
    echo "== $tag: $n connections =="
    free -m | head -2
    BENCH_REACTORS=32 BENCH_TICK_MS=8 "$OUT/bench_rss" "$n" | tee "$OUT/$tag.txt"
    free -m | head -2
}

run_step 100000 warm-100k
run_step 1000000 run1-1m
run_step 1000000 run2-1m

echo "== done =="
echo "logs in $OUT"
