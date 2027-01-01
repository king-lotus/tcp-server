// The reactor reads a resolved snapshot of the configuration. Each check is a behaviour
// that depends on a field having reached the reactor, including the "0 means decide"
// fields that the server must resolve before handing them over.
#include "tcp-server-mt.h"
#include <chrono>
#include <cstdio>
#include <thread>
using namespace tcp_server; using srv = server;
static int fails = 0;
#define CHECK(c) do { if (!(c)) { std::printf("  FAIL line %d: %s\n", __LINE__, #c); ++fails; } } while (0)
static int dial(uint16_t port) {
    int fd = ::socket(AF_INET, SOCK_STREAM, 0);
    sockaddr_in a{}; a.sin_family = AF_INET; a.sin_port = htons(port); inet_pton(AF_INET, "127.0.0.1", &a.sin_addr);
    if (::connect(fd, reinterpret_cast<sockaddr*>(&a), sizeof a) < 0) { ::close(fd); return -1; }
    timeval tv{6, 0}; setsockopt(fd, SOL_SOCKET, SO_RCVTIMEO, &tv, sizeof tv);
    return fd;
}
static double ms_since(std::chrono::steady_clock::time_point t) { return std::chrono::duration<double, std::milli>(std::chrono::steady_clock::now() - t).count(); }
static srv::config base() { srv::config c; c.bind_addr = "127.0.0.1"; c.num_reactors = 1; c.tick_ms = 50; c.close_linger_ms = 5000; c.max_connections_per_ip = 0; return c; }
static double dribble_until_closed(srv& s) {      // a frame that never completes while bytes keep arriving
    int fd = dial(s.port());
    uint8_t h[8]; write_frame_header(h, frame_type::DATA, 1000);
    const auto t0 = std::chrono::steady_clock::now();
    ::send(fd, h, 8, MSG_NOSIGNAL);
    std::atomic<bool> stop_drip{false};
    std::thread drip([fd, &stop_drip] {
        uint8_t b = 'x';
        for (int i = 0; i < 100 && !stop_drip.load(std::memory_order_relaxed); ++i) {
            if (::send(fd, &b, 1, MSG_NOSIGNAL) != 1) return;
            std::this_thread::sleep_for(std::chrono::milliseconds(60));
        }
    });
    uint8_t x; const ssize_t k = ::recv(fd, &x, 1, 0); const double took = ms_since(t0);
    stop_drip.store(true, std::memory_order_relaxed);
    drip.join(); ::close(fd);
    return k <= 0 ? took : -1;
}
int main() {
    std::puts("T1. frame_assembly_timeout_ms = 0 means five idle periods (resolved before the reactor sees it)");
    { auto c = base(); c.idle_timeout_ms = 200; srv s(c); CHECK(s.start());
      const double ms = dribble_until_closed(s);
      std::printf("  closed after %.0f ms (expect ~1000)  frame_assembly_timeouts=%lu\n", ms, (unsigned long)s.stats().frame_assembly_timeouts.load());
      CHECK(ms > 900 && ms < 1800); CHECK(s.stats().frame_assembly_timeouts == 1); CHECK(s.stats().idle_timeouts == 0); s.stop(); }
    std::puts("T2. an explicit frame_assembly_timeout_ms is honoured");
    { auto c = base(); c.idle_timeout_ms = 5000; c.frame_assembly_timeout_ms = 300; srv s(c); CHECK(s.start());
      const double ms = dribble_until_closed(s);
      std::printf("  closed after %.0f ms (expect ~300)\n", ms);
      CHECK(ms > 250 && ms < 1200); CHECK(s.stats().frame_assembly_timeouts == 1); s.stop(); }
    std::puts("T3. idle_timeout_ms and tick_ms reach the sweep");
    { auto c = base(); c.idle_timeout_ms = 300; srv s(c); CHECK(s.start());
      int fd = dial(s.port()); const auto t0 = std::chrono::steady_clock::now();
      uint8_t x; const ssize_t k = ::recv(fd, &x, 1, 0); const double ms = ms_since(t0);
      std::printf("  idle connection FINed after %.0f ms (expect 300..400)\n", ms);
      CHECK(k == 0); CHECK(ms > 250 && ms < 1200); CHECK(s.stats().idle_timeouts == 1); ::close(fd); s.stop(); }
    std::puts("T4. allow_unknown_frame_types reaches the reactor via server snapshot");
    for (int allow = 0; allow < 2; ++allow) {
        auto c = base(); c.allow_unknown_frame_types = (allow != 0);
        srv s(c); std::atomic<int> got{0};
        CHECK(s.set_message_handler([&](uint64_t id, const uint8_t*, size_t) {
            ++got; s.send_to(id, "r", 1);
        }));
        CHECK(s.start());
        int fd = dial(s.port());
        uint8_t f[11]; write_frame_header(f, static_cast<frame_type>(0x7777), 3);
        f[8] = 'x'; f[9] = 'y'; f[10] = 'z';
        CHECK(::send(fd, f, sizeof f, MSG_NOSIGNAL) == static_cast<ssize_t>(sizeof f));
        uint8_t buf[FRAME_HEADER_SIZE + 1]{};
        size_t have = 0; int e = 0; ssize_t rc = 0;
        while (have < sizeof buf) {
            errno = 0; rc = ::recv(fd, buf + have, sizeof buf - have, 0); e = errno;
            if (rc <= 0) break;
            have += static_cast<size_t>(rc);
        }
        ::close(fd); s.stop();
        if (allow) {
            CHECK(have == sizeof buf);
            const decoded_header dh = decode_header(buf, FRAME_HEADER_SIZE, false);
            CHECK(dh.status == header_status::ok && dh.type == frame_type::DATA && dh.len == 1);
            CHECK(buf[FRAME_HEADER_SIZE] == 'r');
            CHECK(s.stats().unknown_frame_types == 0);
            CHECK(got.load() == 1);
        } else {
            CHECK(rc < 0 && e == ECONNRESET);
            CHECK(s.stats().unknown_frame_types == 1);
            CHECK(got.load() == 0);
        }
    }
    std::puts("T5. max_pending_bytes reaches the send paths via server snapshot");
    for (int cap_hi = 0; cap_hi < 2; ++cap_hi) {
        auto c = base(); c.max_pending_bytes = cap_hi ? 65536 : 64;
        srv s(c); std::atomic<int> res{-1};
        CHECK(s.set_message_handler([&](uint64_t id, const uint8_t*, size_t) {
            uint8_t payload[4096]{};
            res.store(static_cast<int>(s.send_to(id, payload, sizeof payload)), std::memory_order_relaxed);
        }));
        CHECK(s.start());
        int fd = dial(s.port());
        uint8_t f[9]; write_frame_header(f, frame_type::DATA, 1); f[8] = 'a';
        CHECK(::send(fd, f, sizeof f, MSG_NOSIGNAL) == static_cast<ssize_t>(sizeof f));
        for (int i = 0; i < 200 && res.load(std::memory_order_relaxed) < 0; ++i)
            std::this_thread::sleep_for(std::chrono::milliseconds(5));
        CHECK(res.load(std::memory_order_relaxed) ==
              static_cast<int>(cap_hi ? send_result::ok : send_result::overloaded));
        ::close(fd); s.stop();
    }
    std::printf("\n%s (%d failures)\n", fails ? "FAILED" : "ALL PASSED", fails);
    return fails != 0;
}
