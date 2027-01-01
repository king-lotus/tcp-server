// The handler pool, on its own and through the server that owns one.
//   P1 per-connection order and exclusion; cross-connection parallelism
//   P2 bounded queue      P3 stop() drops queued work and is idempotent
//   P4 no pool is not an error     P5 workers run in the owner's callback scope
//   P6 a throwing task does not kill its worker     P7 restartable
//   P8 duplicate start refused   P9 worker self-stop joins externally
//   P10 concurrent offload during stop
//   S1 offload from a handler through a real server, replies in order
//   S2 offload() without a pool returns false
#include "tcp-server-mt.h"

#include <atomic>
#include <chrono>
#include <cstdio>
#include <thread>
#include <vector>

using namespace tcp_server;
using srv = server;

static int fails = 0;
#define CHECK(c) do { if (!(c)) { std::printf("  FAIL line %d: %s\n", __LINE__, #c); ++fails; } } while (0)
template <class P> static bool wait_for(P pred, int ms = 3000) {
    for (int i = 0; i < ms / 2; ++i) { if (pred()) return true; std::this_thread::sleep_for(std::chrono::milliseconds(2)); }
    return pred();
}

static void p1_order_serial_parallel() {
    std::puts("P1. per-connection order and exclusion; cross-connection parallelism");
    int owner = 0;
    handler_pool pool(&owner);
    CHECK(pool.start(4, 100000));
    const int kConns = 6, kTasks = 400;
    std::vector<std::vector<int>> seen(kConns);
    std::vector<std::atomic<int>> in_flight(kConns);
    for (auto& x : in_flight) x = 0;
    std::atomic<int> overlap_same_conn{0}, concurrent_now{0}, max_concurrent{0}, done{0};
    for (int i = 0; i < kTasks; ++i) {
        for (int c = 0; c < kConns; ++c) {
            CHECK(pool.offload(static_cast<uint64_t>(c + 1), [&, c, i] {
                if (in_flight[c].fetch_add(1) != 0) ++overlap_same_conn;
                const int now = ++concurrent_now;
                int m = max_concurrent.load(); while (now > m && !max_concurrent.compare_exchange_weak(m, now)) {}
                seen[c].push_back(i);                      // safe only because same-connection tasks never overlap
                if (i % 50 == 0) std::this_thread::sleep_for(std::chrono::microseconds(200));
                --concurrent_now; in_flight[c].fetch_sub(1); ++done;
            }));
        }
    }
    CHECK(wait_for([&] { return done == kConns * kTasks; }, 10000));
    bool ordered = true;
    for (int c = 0; c < kConns; ++c) { for (int i = 0; i < kTasks && ordered; ++i) ordered = (i < (int)seen[c].size() && seen[c][i] == i); }
    std::printf("  %d tasks; same-connection overlaps=%d; peak concurrency across connections=%d\n", done.load(), overlap_same_conn.load(), max_concurrent.load());
    CHECK(ordered);
    CHECK(overlap_same_conn == 0);
    CHECK(max_concurrent >= 2);
    pool.stop();
}

static void p2_bounded_queue() {
    std::puts("P2. the queue is bounded");
    int owner = 0;
    handler_pool pool(&owner);
    CHECK(pool.start(1, 5));
    std::atomic<bool> gate{false}, started{false};
    CHECK(pool.offload(1, [&] { started = true; while (!gate) std::this_thread::sleep_for(std::chrono::milliseconds(1)); }));
    CHECK(wait_for([&] { return started.load(); }));
    int accepted = 0;
    for (int i = 0; i < 20; ++i) if (pool.offload(1, [] {})) ++accepted;
    std::printf("  accepted %d of 20 with a limit of 5; queued()=%zu\n", accepted, pool.queued());
    CHECK(accepted == 5);
    CHECK(pool.queued() == 5);
    gate = true;
    CHECK(wait_for([&] { return pool.queued() == 0; }));
    CHECK(pool.offload(1, [] {}));
    pool.stop();
}

static void p3_stop() {
    std::puts("P3. stop() drops queued work, is idempotent, and offload refuses after it");
    int owner = 0;
    handler_pool pool(&owner);
    CHECK(pool.start(1, 1000));
    std::atomic<bool> gate{false}, started{false}; std::atomic<int> ran{0};
    CHECK(pool.offload(1, [&] { started = true; while (!gate) std::this_thread::sleep_for(std::chrono::milliseconds(1)); ++ran; }));
    CHECK(wait_for([&] { return started.load(); }));
    for (int i = 0; i < 50; ++i) CHECK(pool.offload(1, [&] { ++ran; }));
    std::thread releaser([&] { std::this_thread::sleep_for(std::chrono::milliseconds(50)); gate = true; });
    pool.stop();
    releaser.join();
    std::printf("  ran=%d; queued()=%zu\n", ran.load(), pool.queued());
    CHECK(ran == 1);
    CHECK(pool.queued() == 0);
    CHECK(!pool.running());
    CHECK(!pool.offload(1, [] {}));
    pool.stop(); pool.stop();
}

static void p4_no_pool() {
    std::puts("P4. threads <= 0 is no pool, not an error");
    int owner = 0;
    handler_pool pool(&owner);
    CHECK(pool.start(0, 100));
    CHECK(!pool.running());
    CHECK(!pool.offload(1, [] {}));
    handler_pool never_started(&owner);
    CHECK(!never_started.offload(1, [] {}));
}

static void p5_callback_scope() {
    std::puts("P5. workers run inside a callback scope for the owner");
    int owner = 0, other = 0;
    handler_pool pool(&owner);
    CHECK(pool.start(2, 100));
    std::atomic<int> inside_owner{0}, inside_other{0}, done{0};
    for (int i = 0; i < 20; ++i) CHECK(pool.offload(static_cast<uint64_t>(i), [&] { if (in_callback_of(&owner)) ++inside_owner; if (in_callback_of(&other)) ++inside_other; ++done; }));
    CHECK(wait_for([&] { return done == 20; }));
    CHECK(inside_owner == 20 && inside_other == 0);
    CHECK(!in_callback_of(&owner));
    pool.stop();
}

static void p6_throwing_task() {
    std::puts("P6. a task that throws does not kill its worker or corrupt its callback scope");
    int owner = 0, other = 0;
    handler_pool pool(&owner);
    CHECK(pool.start(1, 100));
    std::atomic<int> after{0}, scope_ok{0};
    CHECK(pool.offload(1, [&] { callback_scope inner(&other); throw 42; }));
    CHECK(pool.offload(1, [&] {
        if (in_callback_of(&owner)) ++scope_ok;
        if (!in_callback_of(&other)) ++scope_ok;
        ++after;
    }));
    CHECK(wait_for([&] { return after == 1; }));
    CHECK(scope_ok == 2);
    CHECK(!in_callback_of(&owner) && !in_callback_of(&other));
    pool.stop();
}

static void p7_restart() {
    std::puts("P7. a stopped pool can be started again");
    int owner = 0;
    handler_pool pool(&owner);
    for (int round = 0; round < 3; ++round) {
        CHECK(pool.start(2, 100));
        std::atomic<int> n{0};
        for (int i = 0; i < 10; ++i) CHECK(pool.offload(static_cast<uint64_t>(i), [&] { ++n; }));
        CHECK(wait_for([&] { return n == 10; }));
        pool.stop();
        CHECK(!pool.running());
    }
}

static int dial(uint16_t port) {
    int fd = ::socket(AF_INET, SOCK_STREAM, 0);
    sockaddr_in a{}; a.sin_family = AF_INET; a.sin_port = htons(port); inet_pton(AF_INET, "127.0.0.1", &a.sin_addr);
    if (::connect(fd, reinterpret_cast<sockaddr*>(&a), sizeof a) < 0) { ::close(fd); return -1; }
    timeval tv{5, 0}; setsockopt(fd, SOL_SOCKET, SO_RCVTIMEO, &tv, sizeof tv);
    return fd;
}
static bool recv_n(int fd, uint8_t* p, size_t n) { while (n) { ssize_t k = ::recv(fd, p, n, 0); if (k <= 0) return false; p += k; n -= k; } return true; }

static void s1_through_server() {
    std::puts("S1. offload from a handler, answer from the pool, through a real server");
    srv::config c; c.bind_addr = "127.0.0.1"; c.num_reactors = 2; c.tick_ms = 50; c.handler_threads = 2; c.max_connections_per_ip = 0;
    srv s(c);
    CHECK(s.set_message_handler([&](uint64_t id, const uint8_t* p, size_t n) {
        std::vector<uint8_t> copy(p, p + n);
        s.offload(id, [&s, id, copy] { s.send_to(id, copy.data(), copy.size()); });
    }));
    CHECK(s.start());
    const int kConns = 4, kFrames = 300;
    std::atomic<int> bad{0}, got{0};
    std::vector<std::thread> th;
    for (int t = 0; t < kConns; ++t) th.emplace_back([&] {
        int fd = dial(s.port()); if (fd < 0) { ++bad; return; }
        std::thread rd([&] {
            for (int i = 0; i < kFrames; ++i) {
                uint8_t h[8], b[4]; if (!recv_n(fd, h, 8) || !recv_n(fd, b, 4)) { ++bad; return; }
                uint32_t seq; std::memcpy(&seq, b, 4); if (seq != static_cast<uint32_t>(i)) ++bad;
                ++got;
            }
        });
        for (int i = 0; i < kFrames; ++i) {
            uint8_t f[12]; write_frame_header(f, frame_type::DATA, 4); const uint32_t seq = static_cast<uint32_t>(i); std::memcpy(f + 8, &seq, 4);
            ::send(fd, f, sizeof f, MSG_NOSIGNAL);
        }
        rd.join(); ::close(fd);
    });
    for (auto& x : th) x.join();
    std::printf("  %d replies, %d out of order or missing\n", got.load(), bad.load());
    CHECK(bad == 0);
    CHECK(got == kConns * kFrames);
    s.stop();
}

static void s2_no_pool() {
    std::puts("S2. offload() on a server without a pool returns false");
    srv::config c; c.bind_addr = "127.0.0.1"; c.num_reactors = 1; c.handler_threads = 0;
    srv s(c);
    CHECK(s.start());
    CHECK(!s.offload(1, [] {}));
    s.stop();
    CHECK(!s.offload(1, [] {}));
}

static void p8_duplicate_start_rejected() {
    std::puts("P8. a second start() while running is refused and leaves queue_limit unchanged");
    int owner = 0;
    handler_pool pool(&owner);
    CHECK(pool.start(1, 3));
    std::atomic<bool> gate{false}, started{false};
    CHECK(pool.offload(1, [&] { started = true; while (!gate) std::this_thread::sleep_for(std::chrono::milliseconds(1)); }));
    CHECK(wait_for([&] { return started.load(); }));
    for (int i = 0; i < 3; ++i) CHECK(pool.offload(2, [] {}));
    CHECK(pool.queued() == 3);
    CHECK(!pool.start(2, 100));
    CHECK(!pool.offload(2, [] {}));   // limit must still be 3, not 100
    gate = true;
    pool.stop();
    CHECK(pool.queued() == 0);
}

static void p9_stop_from_worker_does_not_self_join() {
    std::puts("P9. pool.stop() from a worker stops intake without self-joining");
    int owner = 0;
    handler_pool pool(&owner);
    CHECK(pool.start(2, 10));
    std::atomic<bool> called{false};
    CHECK(pool.offload(1, [&] { pool.stop(); called = true; }));
    CHECK(wait_for([&] { return called.load(); }));
    CHECK(!pool.running());
    pool.stop();   // external thread joins all workers cleanly
    CHECK(pool.queued() == 0);
    CHECK(!pool.offload(1, [] {}));
}

static void p10_concurrent_offload_during_stop() {
    std::puts("P10. concurrent offload during stop is clean and leaves no queued tasks");
    int owner = 0;
    for (int round = 0; round < 10; ++round) {
        handler_pool pool(&owner);
        CHECK(pool.start(4, 10000));
        std::atomic<bool> done{false};
        std::atomic<int> ran{0};
        std::vector<std::thread> senders;
        for (int t = 0; t < 4; ++t) {
            senders.emplace_back([&, t] {
                uint64_t cid = static_cast<uint64_t>(t + 1);
                while (!done.load(std::memory_order_relaxed)) {
                    pool.offload(cid, [&] { ++ran; });
                }
            });
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(5));
        pool.stop();
        done.store(true);
        for (auto& th : senders) th.join();
        CHECK(!pool.running());
        CHECK(pool.queued() == 0);
        pool.stop();
    }
}

int main() {
    p1_order_serial_parallel(); p2_bounded_queue(); p3_stop(); p4_no_pool(); p5_callback_scope(); p6_throwing_task(); p7_restart();
    p8_duplicate_start_rejected(); p10_concurrent_offload_during_stop(); p9_stop_from_worker_does_not_self_join();
    s1_through_server(); s2_no_pool();
    std::printf("\n%s (%d failures)\n", fails ? "FAILED" : "ALL PASSED", fails);
    return fails != 0;
}
