// Targeted checks for the write-through / deferred-interest / short-read change.
//   F  a request with its FIN right behind it: reply, then orderly close, every time
//   S  replies that cannot be written at once: EPOLLOUT must still reach the kernel
//   P  frames split across segments (short reads land mid-frame), many connections
//   B  burst of simultaneous requests: every one answered, nothing stranded
#include "tcp-server-mt.h"
#include <atomic>
#include <chrono>
#include <cstdio>
#include <random>
#include <thread>
#include <vector>
using namespace industrial;
using srv = multi_reactor_server;
static int fails = 0;
#define CHECK(c) do { if (!(c)) { std::printf("  FAIL line %d: %s\n", __LINE__, #c); ++fails; } } while (0)

static int dial(uint16_t port, int rcvbuf = 0) {
    int fd = ::socket(AF_INET, SOCK_STREAM, 0);
    if (rcvbuf) setsockopt(fd, SOL_SOCKET, SO_RCVBUF, &rcvbuf, sizeof rcvbuf);
    sockaddr_in a{}; a.sin_family = AF_INET; a.sin_port = htons(port); inet_pton(AF_INET, "127.0.0.1", &a.sin_addr);
    if (::connect(fd, (sockaddr*)&a, sizeof a) < 0) { ::close(fd); return -1; }
    int one = 1; setsockopt(fd, IPPROTO_TCP, TCP_NODELAY, &one, sizeof one);
    timeval tv{10, 0}; setsockopt(fd, SOL_SOCKET, SO_RCVTIMEO, &tv, sizeof tv);
    return fd;
}
static bool send_all(int fd, const uint8_t* p, size_t n) { while (n) { ssize_t k = ::send(fd, p, n, MSG_NOSIGNAL); if (k <= 0) return false; p += k; n -= k; } return true; }
static bool recv_all(int fd, uint8_t* p, size_t n) { while (n) { ssize_t k = ::recv(fd, p, n, 0); if (k <= 0) return false; p += k; n -= k; } return true; }
static std::vector<uint8_t> data_frame(size_t len, uint8_t fill) { std::vector<uint8_t> f(8 + len, fill); write_frame_header(f.data(), frame_type::DATA, len); return f; }
template <class F> static bool wait_for(F f, int ms = 5000) { for (int i = 0; i < ms / 2; ++i) { if (f()) return true; std::this_thread::sleep_for(std::chrono::milliseconds(2)); } return f(); }
static srv::config cfg() { srv::config c; c.bind_addr = "127.0.0.1"; c.num_reactors = 2; c.tick_ms = 50; c.max_connections_per_ip = 0; c.idle_timeout_ms = 60000; c.close_linger_ms = 3000; return c; }

static void test_fin_behind_data() {
    std::puts("F. request with its FIN right behind it");
    srv s(cfg());
    CHECK(s.set_message_handler([&](uint64_t id, const uint8_t* p, size_t n) { s.send_to(id, p, n); }));
    CHECK(s.start());
    const int N = 1500; int ok = 0, no_reply = 0, no_eof = 0;
    for (int i = 0; i < N; ++i) {
        int fd = dial(s.port()); if (fd < 0) { --i; continue; }
        const auto f = data_frame(24 + (i % 40), uint8_t(i));
        send_all(fd, f.data(), f.size());
        ::shutdown(fd, SHUT_WR);                                         // FIN immediately behind the request
        std::vector<uint8_t> b(f.size());
        if (!recv_all(fd, b.data(), b.size())) { ++no_reply; ::close(fd); continue; }
        uint8_t x; const ssize_t k = ::recv(fd, &x, 1, 0);
        if (k != 0) ++no_eof; else if (b == f) ++ok;
        ::close(fd);
    }
    std::printf("  %d requests: %d answered then closed cleanly, %d lost the reply, %d never saw EOF\n", N, ok, no_reply, no_eof);
    CHECK(ok == N);
    CHECK(wait_for([&] { return s.connection_count() == 0; }));
    CHECK(s.stats().aborted == 0);
    CHECK(s.stats().accepted == s.stats().closed);
    s.stop();
}

static void test_stalled_writes() {
    std::puts("S. replies that cannot be written at once");
    auto c = cfg(); c.socket_send_buffer_bytes = 4096; c.wbuf_capacity = 1 << 20; c.max_pending_bytes = 1 << 20;
    srv s(c);
    CHECK(s.set_message_handler([&](uint64_t id, const uint8_t* p, size_t n) { s.send_to(id, p, n); }));
    CHECK(s.start());
    int fd = dial(s.port(), 4096);                                        // tiny client window: the server's sendmsg will hit EAGAIN
    const int frames = 40; const size_t len = 30000;
    std::vector<uint8_t> all;
    for (int i = 0; i < frames; ++i) { auto f = data_frame(len, uint8_t(i)); all.insert(all.end(), f.begin(), f.end()); }
    std::thread tx([&] { send_all(fd, all.data(), all.size()); });
    std::this_thread::sleep_for(std::chrono::milliseconds(400));          // let the server fill what it can and stall
    size_t got = 0; std::vector<uint8_t> in(all.size());
    bool slow_ok = true;
    while (got < in.size()) {                                             // then read slowly, in small steps
        const ssize_t k = ::recv(fd, in.data() + got, std::min<size_t>(1500, in.size() - got), 0);
        if (k <= 0) { slow_ok = false; break; }
        got += k; if (got % 60000 < 1500) std::this_thread::sleep_for(std::chrono::microseconds(300));
    }
    tx.join();
    std::printf("  %zu of %zu bytes echoed back through a 4 KB window\n", got, all.size());
    CHECK(slow_ok); CHECK(in == all);
    CHECK(s.stats().aborted == 0);
    ::close(fd); s.stop();
}

static void test_split_frames() {
    std::puts("P. frames split across segments, many connections");
    srv s(cfg());
    std::atomic<long> handled{0};
    CHECK(s.set_message_handler([&](uint64_t id, const uint8_t* p, size_t n) { ++handled; s.send_to(id, p, n); }));
    CHECK(s.start());
    const int kConns = 24, kFrames = 400;
    std::atomic<long> bad{0}, echoed{0};
    std::vector<std::thread> th;
    for (int t = 0; t < kConns; ++t) th.emplace_back([&, t] {
        int fd = dial(s.port()); if (fd < 0) { ++bad; return; }
        std::mt19937 rng(900 + t);
        std::thread rd([&] {
            for (int i = 0; i < kFrames; ++i) {
                uint8_t h[8]; if (!recv_all(fd, h, 8)) { ++bad; return; }
                const uint32_t len = (uint32_t(h[4]) << 24) | (uint32_t(h[5]) << 16) | (uint32_t(h[6]) << 8) | h[7];
                std::vector<uint8_t> b(len); if (len && !recv_all(fd, b.data(), len)) { ++bad; return; }
                for (size_t k = 0; k < len; ++k) if (b[k] != uint8_t(t + i)) { ++bad; break; }
                ++echoed;
            }
        });
        for (int i = 0; i < kFrames; ++i) {
            const auto f = data_frame(rng() % 900, uint8_t(t + i));
            size_t off = 0;
            while (off < f.size()) {                                       // dribble: 1..300 byte pieces, with pauses
                const size_t piece = std::min<size_t>(1 + rng() % 300, f.size() - off);
                if (!send_all(fd, f.data() + off, piece)) { ++bad; break; }
                off += piece;
                if (rng() % 5 == 0) std::this_thread::sleep_for(std::chrono::microseconds(rng() % 400));
            }
        }
        rd.join(); ::close(fd);
    });
    for (auto& x : th) x.join();
    std::printf("  %ld frames echoed, %ld bad\n", echoed.load(), bad.load());
    CHECK(bad == 0); CHECK(echoed == long(kConns) * kFrames);
    CHECK(wait_for([&] { return s.connection_count() == 0; }));
    s.stop();
}

static void test_burst() {
    std::puts("B. simultaneous bursts: every request answered, nothing stranded");
    auto c = cfg(); c.num_reactors = 1; srv s(c);
    CHECK(s.set_message_handler([&](uint64_t id, const uint8_t* p, size_t n) { s.send_to(id, p, n); }));
    CHECK(s.start());
    const int M = 200; std::vector<int> fds;
    for (int i = 0; i < M; ++i) fds.push_back(dial(s.port()));
    CHECK(wait_for([&] { return s.connection_count() == size_t(M); }));
    long ok = 0;
    for (int round = 0; round < 60; ++round) {
        const auto f = data_frame(48, uint8_t(round));
        for (int i = 0; i < M; ++i) send_all(fds[i], f.data(), f.size());
        for (int i = 0; i < M; ++i) { std::vector<uint8_t> b(f.size()); if (recv_all(fds[i], b.data(), b.size()) && b == f) ++ok; }
    }
    std::printf("  %ld of %d replies\n", ok, 60 * M);
    CHECK(ok == 60L * M);
    for (int fd : fds) ::close(fd);
    CHECK(wait_for([&] { return s.connection_count() == 0; }));
    s.stop();
}

int main() { test_fin_behind_data(); test_stalled_writes(); test_split_frames(); test_burst(); std::printf("\n%s (%d failures)\n", fails ? "FAILED" : "ALL PASSED", fails); return fails != 0; }
