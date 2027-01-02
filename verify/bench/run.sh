#!/usr/bin/env bash
# Performance baseline for tcp-server.h.
#
# Not part of CI, and the reason is not laziness: a shared runner gives its
# cores to other tenants, so a threshold there fails on someone else's load
# rather than on a regression. These numbers are worth having when they are
# compared against numbers taken on the same machine minutes earlier.
#
#   bash verify/bench/run.sh            # 5 repetitions, 3s each, medians
#   REPS=3 SECS=2 bash verify/bench/run.sh   # quicker, noisier
#
# What it measures, and why each one:
#   rss     -- resident memory per idle connection. Buffers are allocated when a
#              connection is accepted, so this is the cost of `maxConnections`.
#   ingest  -- bytes per second a reactor can take off the socket and dispatch.
#              Run at 1, 2 and 4 reactors: the ratio is the only scaling claim
#              this project can currently make.
#   send    -- round trip through a handler that echoes with sendTo(), p50/p99.
#              p99 is the point: a mean hides the wakeup tail that a queue and
#              an eventfd hand-off produce.
#
# Every measurement runs REPS times and the median is printed. The first run of
# each binary is discarded: it pays for page faults and for the toolchain's
# lazy dynamic linking, neither of which belongs to the code being timed.
set -euo pipefail

here="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
proj="$(dirname "$(dirname "$here")")"
cd "$proj"

REPS="${REPS:-5}"
SECS="${SECS:-3}"
flags=(-std=c++17 -O2 -g -pthread -Iinclude)
# Same output directory as the verification gate: under the home cache by
# default, not /tmp, so a sandbox that gates /tmp does not gate benchmarks.
out="${VERIFY_OUT_DIR:-$HOME/.cache/tcp-server-verify}"
mkdir -p "$out"
raw="$(mktemp "$out/bench-raw.XXXXXX")"
trap 'rm -f "$raw"' EXIT

echo "== building =="
g++ "${flags[@]}" verify/bench/rss.cpp  -o "$out/bench_rss"
g++ "${flags[@]}" verify/bench/rx.cpp   -o "$out/bench_rx"
g++ "${flags[@]}" verify/bench/send.cpp -o "$out/bench_send"
# Optional lifecycle benchmark (not part of the default matrix): run
#   $out/bench_lifecycle idle 50 56
#   $out/bench_lifecycle churn 1000 5 56
g++ "${flags[@]}" verify/bench/lifecycle.cpp -o "$out/bench_lifecycle"
# Instruments, not part of the measured loop below. latency_bench check is a
# cheap syscall-budget smoke test; the single/batch/tick modes and busy_sweep
# are run manually (see docs/deadline-sweep.md).
g++ "${flags[@]}" verify/bench/latency.cpp -o "$out/latency_bench"
g++ "${flags[@]}" verify/bench/busy_sweep.cpp -o "$out/busy_sweep"
# Built for the Cachegrind runs in docs/deadline-sweep.md; natively it only
# gives a noisy ns/visit figure.
g++ "${flags[@]}" verify/bench/cache_walk.cpp -o "$out/cache_walk"
g++ --version | head -1
echo "   cores: $(nproc)"

echo "== running (${REPS} reps per measurement, ${SECS}s per ingest) =="
# One discarded run each, then the ones that count.
"$out/bench_rss"  1000 >/dev/null
"$out/bench_rx"   1 1 1 >/dev/null
"$out/bench_send" 200 56 >/dev/null
"$out/latency_bench" check >/dev/null

for _ in $(seq "$REPS"); do
    "$out/bench_rss" 1000 >>"$raw"
    "$out/bench_rx" 1 1 "$SECS" >>"$raw"
    "$out/bench_rx" 2 2 "$SECS" >>"$raw"
    "$out/bench_rx" 4 4 "$SECS" >>"$raw"
    "$out/bench_send" 2000 56 >>"$raw"
done

python3 - "$raw" <<'PY'
import statistics
import sys
from collections import defaultdict

groups = defaultdict(lambda: defaultdict(list))
for line in open(sys.argv[1], encoding="utf-8"):
    fields = line.split()
    if not fields:
        continue
    kind = fields[0]
    kv = dict(f.split("=", 1) for f in fields[1:] if "=" in f)
    key_names = ("connections", "reactors", "clients", "payload",
                 "wbuf", "mode")
    key = (kind, tuple(sorted((k, v) for k, v in kv.items()
                              if k in key_names)))
    for name, value in kv.items():
        if name in key_names:
            continue
        try:
            number = float(value)
        except ValueError:
            # e.g. mode=same: a grouping key, not a measurable. Converting
            # before touching groups[key][name] keeps the failed name from
            # leaving an empty list that median() later rejects.
            continue
        groups[key][name].append(number)

print()
print("%-10s %-26s %s" % ("measure", "config", "median"))
print("-" * 62)
for (kind, cfg), metrics in groups.items():
    label = ", ".join("%s=%s" % kv for kv in cfg) if cfg else "-"
    for name, values in sorted(metrics.items()):
        print("%-10s %-26s %s = %8.2f  (min %.2f, max %.2f, n=%d)" % (
            kind, label, name, statistics.median(values),
            min(values), max(values), len(values)))
PY
