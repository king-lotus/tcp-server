// Direct tests for the sweep cursor: the module that divides a deadline-sweep
// cycle into slices over a connection table.
//   C1  one cycle visits every connection exactly once, in the planned number
//       of slices, with due times spaced across the tick.
//   C2  a slice stops only at a bucket boundary: its visit count is bounded by
//       the per-slice figure plus the largest bucket's chain.
//   C3  inserting past the bucket count (a rehash) restarts the cycle instead
//       of resuming in renumbered buckets, and loses no connection.
//   C4  an empty table completes a cycle without visiting anything.
//   C5  a cap-bound cycle (more connections than tick_ms * k_slice_max) plans
//       its full slice count and spreads the slices across the tick instead of
//       bunching the tail at the tick boundary.
//   C6  tick_ms=1 has one slot: a cap-bound cycle still plans its actual
//       slice count and leaves all slices due in that slot; the reactor's
//       catch-up budget bounds each iteration.
#include "tcp-server-mt.h"
#include <algorithm>
#include <cstdint>
#include <cstdio>
#include <memory>
#include <unordered_set>
#include <vector>
using namespace industrial;

static int fails = 0;
#define CHECK(c) do { if (!(c)) { std::printf("  FAIL line %d: %s\n", __LINE__, #c); ++fails; } } while (0)

static std::shared_ptr<connection> make_conn(uint64_t id) {
    auto c = std::make_shared<connection>();
    c->id = id;
    return c;
}

// The largest bucket chain, which is the only overshoot a slice may add to its
// per-slice visit count.
static size_t max_chain(conn_table& t) {
    size_t m = 0;
    for (size_t b = 0; b < t.bucket_count(); ++b) {
        size_t n = 0;
        for (auto it = t.bucket_begin(b); it != t.bucket_end(b); ++it) ++n;
        m = std::max(m, n);
    }
    return m;
}

// 3000 connections, tick 100: slots=100, so the plan is 128 per slice and
// ceil(3000/128)=24 slices.
static void c1_c2_one_cycle_and_slice_cap() {
    std::puts("C1/C2. one cycle covers every connection once, sliced");
    conn_table t;
    t.reserve(20000);  // pre-sized like a reactor's table
    const uint64_t n = 3000;
    for (uint64_t id = 1; id <= n; ++id) t.insert(id, make_conn(id));
    const size_t chain = max_chain(t);
    std::printf("  largest bucket chain: %zu\n", chain);

    sweep_cursor cur(t, 100);
    CHECK(cur.next_due_ms() == 0);
    cur.begin(0);
    CHECK(cur.next_due_ms() == 100);

    std::unordered_set<uint64_t> seen;
    std::vector<size_t> visits;
    int64_t now = 100;  // the first slice is due one tick after begin(0)
    while (seen.size() < n) {
        size_t got = 0;
        cur.advance(now, [&](const std::shared_ptr<connection>& c) {
            ++got;
            CHECK(seen.insert(c->id).second);  // exactly once
        });
        visits.push_back(got);
        // The cycle plans 24 slices, so after slice k the next due time is
        // start + k*tick/24, and the cycle completes on the tick boundary.
        const size_t k = visits.size();
        if (k < 24)
            CHECK(cur.next_due_ms() == 100 + static_cast<int64_t>(k) * 100 / 24);
        else
            CHECK(cur.next_due_ms() == 200);
        now = cur.next_due_ms();
    }

    CHECK(seen.size() == n);
    CHECK(visits.size() == 24);
    size_t total = 0;
    for (size_t i = 0; i < visits.size(); ++i) {
        total += visits[i];
        // A slice stops before a bucket only after visiting >= 128, and when
        // it does enter one it walks the whole chain.
        CHECK(visits[i] <= 127 + chain);
        if (i + 1 < visits.size()) CHECK(visits[i] >= 128);
    }
    CHECK(total == n);
    std::printf("  %zu slices, visits %zu..%zu, total %zu\n", visits.size(),
                *std::min_element(visits.begin(), visits.end()),
                *std::max_element(visits.begin(), visits.end()), total);
}

static void c3_rehash_restarts() {
    std::puts("C3. a rehash under a cycle in progress restarts it");
    conn_table t;
    const uint64_t n = 3000;
    for (uint64_t id = 1; id <= n; ++id) t.insert(id, make_conn(id));

    sweep_cursor cur(t, 100);
    cur.begin(0);
    size_t first = 0;
    cur.advance(100, [&](const std::shared_ptr<connection>&) { ++first; });
    CHECK(first >= 128);

    // Insert until the map grows its bucket array; that renumbers every
    // bucket, so the cursor's bucket position no longer means anything.
    const size_t buckets = t.bucket_count();
    uint64_t id = n + 1;
    while (t.bucket_count() == buckets) {
        t.insert(id, make_conn(id));
        ++id;
    }
    const uint64_t total = id - 1;
    const size_t chain = max_chain(t);
    CHECK(t.bucket_count() != buckets);

    // The next slice must start a fresh cycle: one slice's worth of
    // connections, not the thousands left by the interrupted one. Without the
    // restart it would resume at a stale bucket number and the count would be
    // the remainder (~2900).
    std::unordered_set<uint64_t> seen;
    size_t restart = 0;
    int64_t now = cur.next_due_ms();
    cur.advance(now, [&](const std::shared_ptr<connection>& c) {
        ++restart;
        CHECK(seen.insert(c->id).second);
    });
    CHECK(restart >= 128);
    CHECK(restart <= 127 + chain);

    // Run the restarted cycle out; every connection, including those inserted
    // while the previous cycle was in progress, is visited exactly once.
    while (seen.size() < total) {
        now = cur.next_due_ms();
        cur.advance(now, [&](const std::shared_ptr<connection>& c) {
            CHECK(seen.insert(c->id).second);
        });
    }
    CHECK(seen.size() == total);
    std::printf("  buckets %zu -> %zu, connections %lu, restart slice %zu\n",
                buckets, t.bucket_count(), (unsigned long)total, restart);
}

static void c4_empty_table() {
    std::puts("C4. an empty table completes a cycle without visits");
    conn_table t;
    sweep_cursor cur(t, 100);
    cur.begin(0);
    CHECK(cur.next_due_ms() == 100);
    size_t visited = 0;
    cur.advance(100, [&](const std::shared_ptr<connection>&) { ++visited; });
    CHECK(visited == 0);
    CHECK(cur.next_due_ms() == 200);
}

// 31250 connections, tick 8: ceil(size/slots) = 3907 > k_slice_max, so
// per_slice = 1024 and the cycle needs ceil(31250/1024) = 31 slices, more
// than the tick's 8 millisecond slots. The old plan clamped slices_ to 8 and
// made slices 9..31 all due at the tick boundary.
static void c5_cap_bound_spacing() {
    std::puts("C5. a cap-bound cycle plans every slice across the tick");
    conn_table t;
    t.reserve(40000);
    constexpr uint64_t n = 31250;
    for (uint64_t id = 1; id <= n; ++id) t.insert(id, make_conn(id));
    const size_t chain = max_chain(t);
    constexpr int tick_ms = 8;
    constexpr size_t per_slice = 1024;
    constexpr size_t planned = (n + per_slice - 1) / per_slice;  // 31
    CHECK(planned == 31);

    sweep_cursor cur(t, tick_ms);
    cur.begin(0);
    const int64_t start = tick_ms;  // the first slice runs at the tick boundary
    CHECK(cur.next_due_ms() == start);

    std::unordered_set<uint64_t> seen;
    std::vector<size_t> visits;
    std::vector<int64_t> due_after;
    int64_t now = start;
    while (seen.size() < n) {
        size_t got = 0;
        cur.advance(now, [&](const std::shared_ptr<connection>& c) {
            ++got;
            CHECK(seen.insert(c->id).second);  // exactly once
        });
        visits.push_back(got);
        const size_t k = visits.size();
        const int64_t next = cur.next_due_ms();
        due_after.push_back(next);
        if (seen.size() < n) {
            // Planned cadence, quantized to the clock's 1 ms grain: slice
            // k+1 is due at start + floor(k * tick_ms / planned).
            CHECK(k < planned);
            CHECK(next == start + static_cast<int64_t>(k) * tick_ms /
                                     static_cast<int64_t>(planned));
        } else {
            // The cycle ends on the tick boundary, so the next starts there.
            CHECK(k == planned);
            CHECK(next == start + tick_ms);
        }
        now = next;
    }

    CHECK(seen.size() == n);
    CHECK(visits.size() == planned);
    size_t total = 0;
    for (size_t i = 0; i < visits.size(); ++i) {
        total += visits[i];
        CHECK(visits[i] <= per_slice - 1 + chain);
        if (i + 1 < visits.size()) CHECK(visits[i] >= per_slice);
    }
    CHECK(total == n);

    // Slice 1 starts at `start`; after slice k < planned the next due time is
    // the start of slice k+1. Every millisecond of the tick gets slices, and
    // none gets more than ceil(planned / tick_ms) = 4: the tail is spread
    // across the tick instead of being dumped at the boundary.
    std::vector<size_t> per_ms(static_cast<size_t>(tick_ms), 0);
    ++per_ms[0];
    for (size_t i = 0; i + 1 < planned; ++i) {
        const int64_t offset = due_after[i] - start;
        CHECK(offset >= 0 && offset < tick_ms);
        if (offset >= 0 && offset < tick_ms)
            ++per_ms[static_cast<size_t>(offset)];
    }
    const size_t max_per_ms = (planned + tick_ms - 1) / tick_ms;  // 4
    for (size_t m = 0; m < per_ms.size(); ++m) {
        CHECK(per_ms[m] > 0);
        CHECK(per_ms[m] <= max_per_ms);
    }
    std::printf("  %zu slices, visits %zu..%zu, %zu..%zu per ms, total %zu\n",
                visits.size(),
                *std::min_element(visits.begin(), visits.end()),
                *std::max_element(visits.begin(), visits.end()),
                *std::min_element(per_ms.begin(), per_ms.end()),
                *std::max_element(per_ms.begin(), per_ms.end()), total);
}

// tick_ms=1: 2500 connections need ceil(2500/1024) = 3 slices, but only one
// millisecond slot exists. All three slices are due at cycle start; the cursor
// completes on the next tick boundary. The reactor's catch-up budget is what
// stops one event loop iteration from running an unbounded burst.
static void c6_tick_one_cap_bound() {
    std::puts("C6. tick_ms=1 cap-bound slices share the single slot");
    conn_table t;
    t.reserve(4000);
    constexpr uint64_t n = 2500;
    for (uint64_t id = 1; id <= n; ++id) t.insert(id, make_conn(id));
    const size_t chain = max_chain(t);
    constexpr int tick_ms = 1;
    constexpr size_t per_slice = 1024;
    constexpr size_t planned = (n + per_slice - 1) / per_slice;  // 3
    CHECK(planned == 3);

    sweep_cursor cur(t, tick_ms);
    cur.begin(0);
    const int64_t start = tick_ms;
    CHECK(cur.next_due_ms() == start);

    std::unordered_set<uint64_t> seen;
    std::vector<size_t> visits;
    int64_t now = start;
    while (seen.size() < n) {
        size_t got = 0;
        cur.advance(now, [&](const std::shared_ptr<connection>& c) {
            ++got;
            CHECK(seen.insert(c->id).second);
        });
        visits.push_back(got);
        if (seen.size() < n) {
            CHECK(visits.size() < planned);
            CHECK(cur.next_due_ms() == start);  // same single slot
            now = cur.next_due_ms();
        } else {
            CHECK(visits.size() == planned);
            CHECK(cur.next_due_ms() == start + tick_ms);
        }
    }

    CHECK(visits.size() == planned);
    size_t total = 0;
    for (size_t i = 0; i < visits.size(); ++i) {
        total += visits[i];
        CHECK(visits[i] <= per_slice - 1 + chain);
        if (i + 1 < visits.size()) CHECK(visits[i] >= per_slice);
    }
    CHECK(total == n);
    std::printf("  %zu slices all due at start, total %zu, max chain %zu\n",
                visits.size(), total, chain);
}

int main() {
    c1_c2_one_cycle_and_slice_cap();
    c3_rehash_restarts();
    c4_empty_table();
    c5_cap_bound_spacing();
    c6_tick_one_cap_bound();
    if (fails == 0)
        std::puts("sweep_cursor: ok");
    else
        std::printf("sweep_cursor: %d failure(s)\n", fails);
    return fails == 0 ? 0 : 1;
}
