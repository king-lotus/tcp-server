// The reactor reads a resolved snapshot of the configuration. Each check is a behaviour
// that depends on a field having reached the reactor, including the "0 means decide"
// fields that the server must resolve before handing them over.
#include "tcp-server-mt.h"
#include <chrono>
#include <cstdio>
#include <thread>
using namespace tcp_server; using srv = multi_reactor_server;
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
    std::thread drip([fd] { uint8_t b = 'x'; for (int i = 0; i < 100; ++i) { if (::send(fd, &b, 1, MSG_NOSIGNAL) != 1) return; std::this_thread::sleep_for(std::chrono::milliseconds(60)); } });
    uint8_t x; const ssize_t k = ::recv(fd, &x, 1, 0); const double took = ms_since(t0);
    drip.join(); ::close(fd);
    return k <= 0 ? took : -1;
}
int main() {
    std::puts("T1. frame_assembly_timeout_ms = 0 means five idle periods (resolved before the reactor sees it)");
    { auto c = base(); c.idle_timeout_ms = 200; srv s(c); CHECK(s.start());
      const double ms = dribble_until_closed(s);
      std::printf("  closed after %.0f ms (expect ~1000)  frame_assembly_timeouts=%lu\n", ms, (unsigned long)s.stats().frame_assembly_timeouts.load());
      CHECK(ms > 900 && ms < 1500); CHECK(s.stats().frame_assembly_timeouts == 1); CHECK(s.stats().idle_timeouts == 0); s.stop(); }
    std::puts("T2. an explicit frame_assembly_timeout_ms is honoured");
    { auto c = base(); c.idle_timeout_ms = 5000; c.frame_assembly_timeout_ms = 300; srv s(c); CHECK(s.start());
      const double ms = dribble_until_closed(s);
      std::printf("  closed after %.0f ms (expect ~300)\n", ms);
      CHECK(ms > 250 && ms < 700); CHECK(s.stats().frame_assembly_timeouts == 1); s.stop(); }
    std::puts("T3. idle_timeout_ms and tick_ms reach the sweep");
    { auto c = base(); c.idle_timeout_ms = 300; srv s(c); CHECK(s.start());
      int fd = dial(s.port()); const auto t0 = std::chrono::steady_clock::now();
      uint8_t x; const ssize_t k = ::recv(fd, &x, 1, 0); const double ms = ms_since(t0);
      std::printf("  idle connection FINed after %.0f ms (expect 300..400)\n", ms);
      CHECK(k == 0); CHECK(ms > 250 && ms < 600); CHECK(s.stats().idle_timeouts == 1); ::close(fd); s.stop(); }
    std::printf("\n%s (%d failures)\n", fails ? "FAILED" : "ALL PASSED", fails);
    return fails != 0;
}
