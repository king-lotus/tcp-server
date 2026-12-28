#!/usr/bin/env bash
# Cache-miss counts for the sweep walk on a bare-metal host, using the PMU.
#
# Runs verify/bench/cache_walk.cpp under `perf stat`, once with cycles=C and
# once with cycles=0 (build only), and subtracts. The unit is misses per
# visited connection. Pin one core (CPU=2 by default) so both runs see the
# same hierarchy.
#
#   sudo sysctl kernel.perf_event_paranoid=2   # once, or perf is refused
#   bash verify/bench/cache_walk_perf.sh
#
# REPS=3 by default; the median of each event is used. Two event groups, not
# one: the NMI watchdog leaves three free programmable counters, and six
# events in one group multiplex.
set -euo pipefail
here="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
proj="$(dirname "$(dirname "$here")")"
cd "$proj"

CPU="${CPU:-2}"
REPS="${REPS:-3}"
# Two groups: the NMI watchdog leaves three free programmable counters, and
# six events in one group multiplex (LLC-load-misses ran 47% of the time).
EVENTS_A="cycles,instructions,cache-references,cache-misses"
EVENTS_B="L1-dcache-load-misses,LLC-load-misses"
LOGDIR="${VERIFY_OUT_DIR:-$HOME/.cache/tcp-server-verify}/cache-walk-perf"
mkdir -p "$LOGDIR"

if ! perf stat -e cycles -- true >/dev/null 2>&1; then
    echo "perf is refused; run: sudo sysctl kernel.perf_event_paranoid=2" >&2
    exit 1
fi
if [ ! -x ./cache_walk ]; then
    g++ -std=c++17 -O2 -g -pthread -Iinclude verify/bench/cache_walk.cpp \
        -o cache_walk
fi

field() {  # field <log> <event>; perf writes the name as "event:u"
    awk -F, -v ev="$2" '{
        e = $3; sub(/:u$/, "", e);
        if (e == ev) print $1
    }' "$1" | tail -1
}

median() {  # median of stdin, numeric
    sort -n | awk '{ a[NR] = $1 } END {
        if (NR == 0) { print "nan"; exit }
        print (NR % 2) ? a[(NR + 1) / 2] : (a[NR / 2] + a[NR / 2 + 1]) / 2
    }'
}

run_one() {  # run_one <mode> <n> <cycles> <reserve> <tag>
    taskset -c "$CPU" perf stat -x, -e "$EVENTS_A" -- \
        ./cache_walk "$1" "$2" "$3" "$4" >/dev/null 2>"$LOGDIR/$5.log"
    taskset -c "$CPU" perf stat -x, -e "$EVENTS_B" -- \
        ./cache_walk "$1" "$2" "$3" "$4" >/dev/null 2>>"$LOGDIR/$5.log"
}

row() {  # row <mode> <n> <cycles> <reserve>
    local mode=$1 n=$2 cyc=$3 res=$4 tag="${1}_${2}_${4}"
    local r
    for r in $(seq "$REPS"); do
        run_one "$mode" "$n" 0 "$res" "${tag}_0_${r}"
        run_one "$mode" "$n" "$cyc" "$res" "${tag}_c_${r}"
    done
    local ev base full
    local d1="" ll="" cache="" refs="" insn=""
    for ev in cycles instructions cache-references cache-misses \
              L1-dcache-load-misses LLC-load-misses; do
        base=$(for r in $(seq "$REPS"); do
                   field "$LOGDIR/${tag}_0_${r}.log" "$ev"; done | median)
        full=$(for r in $(seq "$REPS"); do
                   field "$LOGDIR/${tag}_c_${r}.log" "$ev"; done | median)
        case "$ev" in
            L1-dcache-load-misses) d1="$full $base" ;;
            LLC-load-misses)       ll="$full $base" ;;
            cache-misses)          cache="$full $base" ;;
            cache-references)      refs="$full $base" ;;
            instructions)          insn="$full $base" ;;
        esac
    done
    awk -v m="$mode" -v n="$n" -v c="$cyc" \
        -v a="$d1" -v b="$ll" -v x="$cache" -v r="$refs" -v i="$insn" 'BEGIN {
            split(a, A); split(b, B); split(x, X); split(r, R); split(i, I);
            v = n * c;
            printf "%-9s %6d %7d %13.2f %13.2f %13.2f %13.2f %13.2f\n",
                   m, n, c, (A[1]-A[2])/v, (B[1]-B[2])/v,
                   (X[1]-X[2])/v, (R[1]-R[2])/v, (I[1]-I[2])/v }'
}

printf "%-9s %6s %7s %13s %13s %13s %13s %13s\n" \
    "mode" "N" "cycles" "L1d miss/vis" "LLC miss/vis" "cache-miss/vis" \
    "cache-ref/vis" "insn/vis"

row walk     3000   500 20000
row classify 3000   500 20000
row direct   3000   500 20000
row array    3000   500 0
row walk     30000  50  50000
row classify 30000  50  50000
row direct   30000  50  50000
row array    30000  50  0
row walk     100    5000 20000
row direct   100    5000 20000
row walk     100000 20  150000
row classify 100000 20  150000
