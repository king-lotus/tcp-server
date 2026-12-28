// Targeted checks for two mechanisms added to tcp-server-mt.h:
//   Z  zero-copy handler payloads: byte-exact integrity across ring wrap
//   W  coalesced eventfd wakeups: no lost wakeup against an idle reactor
#include "tcp-server-mt.h"
#include <atomic>
#include <chrono>
#include <cstdio>
#include <mutex>
#include <random>
#include <thread>
#include <vector>
using namespace industrial;
using srv = multi_reactor_server;
static int fails = 0;
#define CHECK(c) do { if (!(c)) { std::printf("  FAIL line %d: %s\n", __LINE__, #c); ++fails; } } while (0)

static int dial(uint16_t port) {
    int fd = ::socket(AF_INET, SOCK_STREAM, 0);
    sockaddr_in a{}; a.sin_family = AF_INET; a.sin_port = htons(port); inet_pton(AF_INET, "127.0.0.1", &a.sin_addr);
    if (::connect(fd, (sockaddr*)&a, sizeof a) < 0) { ::close(fd); return -1; }
    timeval tv{10, 0}; setsockopt(fd, SOL_SOCKET, SO_RCVTIMEO, &tv, sizeof tv);
    return fd;
}
static bool send_all(int fd, const uint8_t* p, size_t n) { while (n) { ssize_t k = ::send(fd, p, n, MSG_NOSIGNAL); if (k <= 0) return false; p += k; n -= k; } return true; }
static bool recv_all(int fd, uint8_t* p, size_t n) { while (n) { ssize_t k = ::recv(fd, p, n, 0); if (k <= 0) return false; p += k; n -= k; } return true; }
static uint8_t pat(uint32_t seq, size_t i) { return uint8_t(seq * 31u + i * 7u + (i >> 8)); }
static int64_t now_ns() { return std::chrono::duration_cast<std::chrono::nanoseconds>(std::chrono::steady_clock::now().time_since_epoch()).count(); }

static void test_zero_copy() {
    std::puts("Z. zero-copy payload integrity (random sizes, frames wrap the ring)");
    srv::config c; c.bind_addr = "127.0.0.1"; c.num_reactors = 2; c.tick_ms = 50; c.max_connections_per_ip = 0;
    c.wbuf_capacity = 1 << 20; c.max_pending_bytes = 1 << 20;     // room to queue several maximum-size echoes
    srv s(c);
    std::atomic<long> handler_bad{0}, handled{0}, send_refused{0};
    CHECK(s.set_message_handler([&](uint64_t id, const uint8_t* p, size_t n) {
        ++handled;
        if (n >= 4) { uint32_t seq; std::memcpy(&seq, p, 4); for (size_t i = 4; i < n; ++i) if (p[i] != pat(seq, i)) { ++handler_bad; break; } }
        if (s.send_to(id, p, n) != send_result::ok) ++send_refused;   // echo straight out of the borrowed buffer
    }));
    CHECK(s.start());
    const int kConns = 3, kFrames = 1500;
    std::atomic<long> echo_bad{0}, echoed{0};
    std::vector<std::thread> th;
    for (int t = 0; t < kConns; ++t) th.emplace_back([&, t] {
        int fd = dial(s.port()); if (fd < 0) return;
        std::thread rd([&] {
            for (int i = 0; i < kFrames;) {
                uint8_t h[8]; if (!recv_all(fd, h, 8)) { ++echo_bad; return; }
                const uint16_t type = uint16_t((h[2] << 8) | h[3]);
                const uint32_t len = (uint32_t(h[4]) << 24) | (uint32_t(h[5]) << 16) | (uint32_t(h[6]) << 8) | h[7];
                std::vector<uint8_t> b(len); if (len && !recv_all(fd, b.data(), len)) { ++echo_bad; return; }
                if (type != uint16_t(frame_type::DATA)) continue;          // a PONG: not an echo
                ++i;
                if (len >= 4) { uint32_t seq; std::memcpy(&seq, b.data(), 4); for (size_t k = 4; k < len; ++k) if (b[k] != pat(seq, k)) { ++echo_bad; break; } }
                ++echoed;
            }
        });
        std::mt19937 rng(100 + t);
        for (int i = 0; i < kFrames; ++i) {
            const size_t len = (rng() % 5 == 0) ? (rng() % 8) : (rng() % 65001);       // many tiny, many near the 64K limit
            std::vector<uint8_t> f(FRAME_HEADER_SIZE + len); write_frame_header(f.data(), frame_type::DATA, len);
            const uint32_t seq = uint32_t(t) * 100000u + uint32_t(i);
            if (len >= 4) { std::memcpy(f.data() + 8, &seq, 4); for (size_t k = 4; k < len; ++k) f[8 + k] = pat(seq, k); }
            else for (size_t k = 0; k < len; ++k) f[8 + k] = 0;
            if (!send_all(fd, f.data(), f.size())) break;
            if (rng() % 7 == 0) { uint8_t p[8]; write_frame_header(p, frame_type::PING, 0); send_all(fd, p, 8); }
        }
        rd.join(); ::close(fd);
    });
    for (auto& x : th) x.join();
    std::printf("  handled=%ld echoed=%ld handler_bad=%ld echo_bad=%ld send_refused=%ld\n", handled.load(), echoed.load(), handler_bad.load(), echo_bad.load(), send_refused.load());
    CHECK(handler_bad == 0); CHECK(echo_bad == 0); CHECK(echoed == long(kConns) * kFrames);
    s.stop();
}

static void test_lost_wakeup() {
    std::puts("W. coalesced wakeups against an idle reactor (tick_ms = 5000)");
    srv::config c; c.bind_addr = "127.0.0.1"; c.num_reactors = 1; c.tick_ms = 5000; c.idle_timeout_ms = 60000; c.close_linger_ms = 10000;
    srv s(c);
    CHECK(s.start());
    int fd = dial(s.port());
    for (int i = 0; i < 400 && s.connection_count() == 0; ++i) std::this_thread::sleep_for(std::chrono::milliseconds(5));
    const auto ids = s.connection_ids(); CHECK(ids.size() == 1);
    const uint64_t id = ids.at(0);
    std::atomic<bool> go{true}; std::atomic<long> sent{0};
    std::vector<std::thread> prod;
    for (int t = 0; t < 4; ++t) prod.emplace_back([&, t] {
        std::mt19937 rng(7 + t);
        while (go) {
            const int burst = 1 + rng() % 6;                        // bursts exercise the "queue was non-empty" path
            for (int b = 0; b < burst; ++b) {
                uint8_t body[16]; const int64_t ts = now_ns(); std::memcpy(body, &ts, 8); std::memset(body + 8, t, 8);
                if (s.send_to(id, body, sizeof body) == send_result::ok) ++sent;
            }
            std::this_thread::sleep_for(std::chrono::microseconds(rng() % 3000));   // lets the reactor go idle between bursts
        }
    });
    int64_t worst = 0; std::atomic<long> got{0};
    std::thread reader([&] {
        for (;;) {
            uint8_t h[8]; if (!recv_all(fd, h, 8)) return;
            uint8_t b[16]; if (!recv_all(fd, b, 16)) return;
            int64_t ts; std::memcpy(&ts, b, 8); worst = std::max(worst, now_ns() - ts); ++got;
        }
    });
    std::this_thread::sleep_for(std::chrono::seconds(3));
    go = false; for (auto& x : prod) x.join();
    for (int i = 0; i < 400 && got.load() < sent.load(); ++i) std::this_thread::sleep_for(std::chrono::milliseconds(10));
    ::shutdown(fd, SHUT_RDWR); reader.join(); ::close(fd);
    std::printf("  sent=%ld delivered=%ld worst delivery latency=%.2f ms\n", sent.load(), got.load(), worst / 1e6);
    CHECK(got.load() == sent.load());
    CHECK(worst < 500 * 1000000LL);        // a lost wakeup would be ~5000 ms (the tick)
    s.stop();
}

int main() { test_zero_copy(); test_lost_wakeup(); std::printf("\n%s (%d failures)\n", fails ? "FAILED" : "ALL PASSED", fails); return fails != 0; }
