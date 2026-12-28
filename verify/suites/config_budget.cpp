// verify/suites/config_budget.cpp -- what a default config costs, and what it must
// still be able to do.
//
// The write buffer is reserved per accepted connection (carved from per-reactor
// slab chunks), so `wbuf_capacity` is what decides whether the default
// `max_connections = 10000` fits in memory: 256KB bought 324.7KB/conn, one
// maximum frame buys 128.8KB (measured before the slab allocator; only slot
// pages traffic writes now count toward RSS). Nothing else in this directory
// notices either number, because every suite that cares sets the value
// explicitly -- backpressure raises both to 8MB. So this is the case that
// notices.
//
// The upper bound is a memory budget. The lower bound is not: send_to() refuses
// a frame that does not fit in wbuf, so a buffer smaller than MAX_FRAME_SIZE
// makes the largest legal reply impossible to write at all -- and 64 * 1024, a
// number that reads as "64KB", is 8 bytes too small. That is how this case came
// to exist. A caller may still choose a smaller buffer, but then the largest
// reply is refused; the default must not.
//
// Only the configuration half is fatal. RSS depends on the allocator and on the
// sanitizer the suite is built with, so a threshold there would fail on
// somebody else's glibc rather than on a regression: it is reported, not
// asserted.

#include <algorithm>
#include <chrono>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <thread>
#include <utility>
#include <vector>

#include "harness.h"

using industrial::multi_reactor_server;

namespace {

long rss_kb() {
    FILE* f = std::fopen("/proc/self/status", "r");
    if (!f) return -1;
    char line[256];
    long kb = -1;
    while (std::fgets(line, sizeof(line), f)) {
        if (std::sscanf(line, "VmRSS: %ld kB", &kb) == 1) break;
    }
    std::fclose(f);
    return kb;
}

}  // namespace

int main() {
    multi_reactor_server::config cfg;
    char detail[192];

    const size_t frame_ceiling = industrial::MAX_FRAME_SIZE;

    std::printf("== what a default config promises ==\n");

    std::snprintf(detail, sizeof detail, "%zu bytes, one maximum frame is %zu",
                  cfg.wbuf_capacity, frame_ceiling);
    harness::expect(cfg.wbuf_capacity >= frame_ceiling,
          "wbuf_capacity can hold the largest legal frame", detail);

    // 128KB per connection is 1.28GB at the default max_connections before any
    // per-connection struct, so a default above this is a memory regression.
    std::snprintf(detail, sizeof detail, "%zu bytes (budget %zu)",
                  cfg.wbuf_capacity, static_cast<size_t>(128 * 1024));
    harness::expect(cfg.wbuf_capacity <= 128 * 1024,
          "wbuf_capacity is inside the per-connection budget", detail);

    std::snprintf(detail, sizeof detail, "max_pending_bytes=%zu wbuf_capacity=%zu",
                  cfg.max_pending_bytes, cfg.wbuf_capacity);
    harness::expect(cfg.max_pending_bytes <= cfg.wbuf_capacity,
                    "max_pending_bytes does not require a clamp at start()", detail);

    std::snprintf(detail, sizeof detail, "%zu bytes, one maximum frame is %zu",
                  cfg.rbuf_capacity, frame_ceiling);
    harness::expect(cfg.rbuf_capacity >= frame_ceiling,
                    "rbuf_capacity can hold the largest legal frame", detail);

    std::snprintf(detail, sizeof detail, "max_connections=%d", cfg.max_connections);
    harness::expect(cfg.max_connections > 0, "max_connections admits something", detail);

    // Read-side watermarks: the derived pair must be ordered and inside the
    // output ceiling, or start() refuses.
    const size_t high = cfg.resolved_read_high_watermark_bytes();
    const size_t low  = cfg.resolved_read_low_watermark_bytes();
    std::snprintf(detail, sizeof detail, "low=%zu high=%zu max_pending=%zu",
                  low, high, cfg.max_pending_bytes);
    harness::expect(low > 0 && low < high && high <= cfg.max_pending_bytes,
                    "derived read watermarks are ordered and bounded", detail);

    // start() clamps max_pending_bytes to wbuf_capacity; the helper must
    // resolve against that same effective ceiling, not the raw field.
    {
        multi_reactor_server::config clamped = cfg;
        clamped.wbuf_capacity = 4096;
        clamped.max_pending_bytes = 262144;
        const size_t clamped_high =
            clamped.resolved_read_high_watermark_bytes();
        std::snprintf(detail, sizeof detail,
                      "high=%zu wbuf_capacity=%zu max_pending_bytes=%zu",
                      clamped_high, clamped.wbuf_capacity,
                      clamped.max_pending_bytes);
        harness::expect(clamped_high <= clamped.wbuf_capacity,
                        "derived watermark uses clamped max_pending_bytes",
                        detail);
    }

    // The default budget is the bill max_connections already implies; the
    // per-IP cap and SO_REUSEPORT are opt-in.
    const size_t per_conn = cfg.per_connection_buffer_bytes();
    std::snprintf(detail, sizeof detail, "budget=%zu per_conn=%zu",
                  cfg.resolved_max_total_buffer_bytes(), per_conn);
    harness::expect(cfg.resolved_max_total_buffer_bytes() ==
                        static_cast<size_t>(cfg.max_connections) * per_conn,
                    "the default buffer budget matches the count", detail);
    std::snprintf(detail, sizeof detail, "per_ip=%d reuse_port=%d",
                  cfg.max_connections_per_ip, (int)cfg.reuse_port);
    harness::expect(cfg.max_connections_per_ip == 0 && !cfg.reuse_port,
                    "per-IP limits and SO_REUSEPORT are opt-in", detail);

    // Values that can never be honoured are refused rather than clamped into a
    // server that admits nothing. The two [error] lines below are the expected
    // diagnostics from those refusals; the assertions are the !start() checks.
    std::printf("  (the next two [error] lines are expected refusals)\n");
    {
        multi_reactor_server::config bad = cfg;
        bad.port = 0;
        bad.max_total_buffer_bytes = 1;
        multi_reactor_server s(bad);
        harness::expect(!s.start(), "a budget below one connection is refused");
    }
    {
        multi_reactor_server::config bad = cfg;
        bad.port = 0;
        bad.max_connections_per_ip = -1;
        multi_reactor_server s(bad);
        harness::expect(!s.start(), "a negative per-IP cap is refused");
    }

    // The in-place write API has one caller today, but a commit that trusted
    // its argument instead of the span it offered would mark bytes it never
    // wrote as readable -- stale data handed to parse_frames.
    industrial::ring_buffer ring(8);
    const uint8_t six[6] = {0, 1, 2, 3, 4, 5};
    ring.write(six, sizeof six);
    ring.consume(4);   // head_ = 4, size_ = 2, so only [6, 8) is contiguous
    std::snprintf(detail, sizeof detail, "write_span=%zu writable=%zu",
                  ring.write_span(), ring.writable());
    harness::expect(ring.write_span() == 2,
                    "write_span offers only the contiguous tail", detail);
    ring.commit(6);    // more than the ring offered
    std::snprintf(detail, sizeof detail, "readable=%zu", ring.readable());
    harness::expect(ring.readable() == 4,
                    "commit clamps to the offered span", detail);

    // Buffer-pool slabs: slots are 64-byte aligned and disjoint while checked
    // out, a released burst settles at or below the keep limit, and reused
    // slots expose only bytes written after attach().
    {
        industrial::buffer_pool pool;
        const size_t cap = industrial::MAX_FRAME_SIZE;
        pool.init(cap);
        std::vector<uint8_t*> held;
        held.reserve(300);
        bool aligned = true;
        for (int i = 0; i < 300; ++i) {
            uint8_t* p = pool.acquire();
            held.push_back(p);
            if (reinterpret_cast<uintptr_t>(p) % 64 != 0) aligned = false;
        }
        std::vector<uintptr_t> addrs;
        addrs.reserve(held.size());
        for (uint8_t* p : held)
            addrs.push_back(reinterpret_cast<uintptr_t>(p));
        std::sort(addrs.begin(), addrs.end());
        bool disjoint = true;
        for (size_t i = 1; i < addrs.size(); ++i) {
            if (addrs[i] - addrs[i - 1] < cap) disjoint = false;
        }
        std::snprintf(detail, sizeof detail, "slots=%zu", held.size());
        harness::expect(aligned && disjoint,
                        "pool slots are 64-byte aligned and disjoint", detail);

        industrial::ring_buffer pool_ring;
        for (uint8_t* p : held) {
            pool_ring.attach(p, cap);
            const uint8_t old = 0xA5;
            pool_ring.write(&old, 1);
            pool.release(pool_ring.detach());
        }
        const size_t free_after = pool.free_count();
        std::snprintf(detail, sizeof detail,
                      "free=%zu keep=one chunk (<=256 slots)", free_after);
        harness::expect(free_after > 0 && free_after <= 256,
                        "a closed burst settles within one retained chunk",
                        detail);

        bool clean = true;
        std::vector<uint8_t*> reused;
        reused.reserve(free_after);
        for (size_t i = 0; i < free_after; ++i)
            reused.push_back(pool.acquire());
        for (uint8_t* p : reused) {
            pool_ring.attach(p, cap);
            if (pool_ring.readable() != 0) clean = false;
            const uint8_t fresh = 0x5A;
            pool_ring.write(&fresh, 1);
            uint8_t got = 0;
            if (pool_ring.peek(&got, 1) != 1 || got != fresh) clean = false;
            pool.release(pool_ring.detach());
        }
        harness::expect(clean,
                        "reused slots expose no bytes from the old ring");
        harness::expect(pool.free_count() == free_after,
                        "a release/acquire cycle keeps the free count");
    }

    std::printf("== measured cost (evidence, not a verdict) ==\n");

    harness::fixture server(cfg);
    if (!server.started()) {
        harness::expect(false, "a default config starts");
        return harness::finish();
    }

    const long before = rss_kb();
    std::vector<harness::peer> peers;
    const size_t want = 200;
    for (size_t i = 0; i < want; ++i) {
        harness::peer p;
        if (!p.connect(server.port())) break;
        peers.push_back(std::move(p));
    }
    for (int i = 0; i < 200 && server.server().connection_count() < peers.size(); ++i) {
        std::this_thread::sleep_for(std::chrono::milliseconds(20));
    }
    std::this_thread::sleep_for(std::chrono::milliseconds(200));
    const long after = rss_kb();

    if (!peers.empty() && before > 0 && after > 0) {
        std::printf("  [info] %.1f KB/connection over %zu connections\n",
                    static_cast<double>(after - before) /
                        static_cast<double>(peers.size()),
                    peers.size());
    } else {
        std::printf("  [info] RSS unreadable on this host; measurement skipped\n");
    }

    return harness::finish();
}
