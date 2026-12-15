// verify/bench/cache_walk.cpp -- memory behaviour of the deadline-sweep walk.
//
// Drives the real conn_table and sweep_cursor over synthesized connections
// (heap-allocated `connection` objects), so the walk can be measured without
// sockets, threads, effects, or the clock. Modes:
//
//   walk      cursor only; reads each connection's id
//   classify  cursor + take_close_wanted() + classify_sweep()
//   direct    conn_table::begin()/end(), no cursor
//   array     contiguous vector<connection> baseline
//
// Usage: cache_walk <mode> <connections> <cycles> <reserve>
//
// Cachegrind counts (cache simulation is off by default):
//   valgrind --tool=cachegrind --cache-sim=yes --branch-sim=no
//     --D1=49152,12,64 --LL=20971520,10,64
//     --cachegrind-out-file=/dev/null ./cache_walk walk 3000 50 20000
// Run the same command with cycles=0 and subtract to remove build/startup
// misses. See docs/deadline-sweep.md, "Cache behaviour of the walk".
#include "tcp-server-mt.h"
#include <chrono>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <memory>
#include <string>
#include <vector>

using namespace industrial;

static uint64_t g_sink = 0;

int main(int argc, char** argv) {
    if (argc < 5) {
        std::fprintf(stderr, "usage: %s mode N cycles reserve\n", argv[0]);
        return 2;
    }
    const std::string mode = argv[1];
    const size_t n = std::strtoull(argv[2], nullptr, 10);
    const long cycles = std::strtol(argv[3], nullptr, 10);
    const size_t reserve = std::strtoull(argv[4], nullptr, 10);

    if (mode == "array") {
        std::vector<connection> arr(n);
        for (size_t i = 0; i < n; ++i) arr[i].id = i + 1;
        const auto t0 = std::chrono::steady_clock::now();
        uint64_t s = 0;
        for (long c = 0; c < cycles; ++c)
            for (size_t i = 0; i < n; ++i) s += arr[i].id;
        const auto t1 = std::chrono::steady_clock::now();
        g_sink += s;
        const double ns =
            std::chrono::duration<double, std::nano>(t1 - t0).count();
        std::printf(
            "mode=%s n=%zu cycles=%ld sizeof=%zu ns/visit=%.1f sink=%llu\n",
            mode.c_str(), n, cycles, sizeof(connection),
            cycles > 0 ? ns / (static_cast<double>(n) * cycles) : 0.0,
            (unsigned long long)g_sink);
        return 0;
    }

    conn_table t;
    t.reserve(reserve);
    for (size_t i = 0; i < n; ++i) {
        auto c = std::make_shared<connection>();
        c->id = i + 1;
        t.insert(c->id, c);
    }

    detail::sweep_ctx ctx{};
    ctx.now = 1000;
    ctx.cutoff = 0;
    ctx.linger = 5000;
    ctx.frame_timeout = 10000;
    ctx.low_watermark = 0;

    const auto t0 = std::chrono::steady_clock::now();
    uint64_t s = 0;
    if (mode == "direct") {
        for (long c = 0; c < cycles; ++c)
            for (auto it = t.begin(); it != t.end(); ++it) s += it->second->id;
    } else if (mode == "walk" || mode == "classify") {
        sweep_cursor cur(t, 100);
        cur.begin(0);
        int64_t now = 100;
        for (long c = 0; c < cycles; ++c) {
            size_t seen = 0;
            while (seen < n) {
                cur.advance(now, [&](const std::shared_ptr<connection>& cp) {
                    ++seen;
                    if (mode == "classify") {
                        const bool claimed = cp->sm.take_close_wanted();
                        s += static_cast<unsigned>(
                            detail::classify_sweep(*cp, ctx, claimed));
                    }
                    s += cp->id;
                });
                now = cur.next_due_ms();
            }
        }
    } else {
        std::fprintf(stderr, "unknown mode\n");
        return 2;
    }
    const auto t1 = std::chrono::steady_clock::now();
    g_sink += s;
    const double ns = std::chrono::duration<double, std::nano>(t1 - t0).count();
    std::printf("mode=%s n=%zu cycles=%ld sizeof=%zu ns/visit=%.1f sink=%llu\n",
                mode.c_str(), n, cycles, sizeof(connection),
                cycles > 0 ? ns / (static_cast<double>(n) * cycles) : 0.0,
                (unsigned long long)g_sink);
    return 0;
}
