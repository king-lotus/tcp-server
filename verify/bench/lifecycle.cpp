// verify/bench/lifecycle.cpp -- buffer lifecycle cost: idle re-attach and
// connect/close churn with explicit trim.
//
//   bench_lifecycle idle [cycles] [payload]
//       Measures warm echo RTT vs RTT after the idle sweep detached rbuf/wbuf.
//   bench_lifecycle churn [conns] [rounds] [payload]
//       Connects a batch, echoes one frame per connection (attaches both
//       buffers), closes the batch, trims the pools, and repeats.
//
// This is a benchmark, not a gate: run it on a quiet machine and compare
// against the same binary built from the baseline header.

#include <arpa/inet.h>
#include <netinet/in.h>
#include <sys/socket.h>
#include <unistd.h>

#include <algorithm>
#include <atomic>
#include <cerrno>
#include <chrono>
#include <cstdio>
#include <cstdlib>
#include <string>
#include <thread>
#include <vector>

#include "tcp-server.h"

using tcp_server::frame_type;
using tcp_server::FRAME_HEADER_SIZE;
using tcp_server::server;

namespace {

std::atomic<server*> g_server{nullptr};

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

int connect_to(uint16_t port) {
    const int fd = ::socket(AF_INET, SOCK_STREAM, 0);
    if (fd < 0) return -1;
    struct sockaddr_in sa{};
    sa.sin_family      = AF_INET;
    sa.sin_port        = htons(port);
    sa.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
    if (::connect(fd, (struct sockaddr*)&sa, sizeof(sa)) < 0) {
        ::close(fd);
        return -1;
    }
    return fd;
}

bool read_exactly(int fd, void* p, size_t n) {
    uint8_t* b = static_cast<uint8_t*>(p);
    size_t off = 0;
    while (off < n) {
        const ssize_t k = ::recv(fd, b + off, n - off, 0);
        if (k <= 0) {
            if (k < 0 && errno == EINTR) continue;
            return false;
        }
        off += static_cast<size_t>(k);
    }
    return true;
}

bool one_roundtrip(int fd, const std::vector<uint8_t>& frame,
                   std::vector<uint8_t>* reply) {
    if (::send(fd, frame.data(), frame.size(), MSG_NOSIGNAL) !=
        static_cast<ssize_t>(frame.size()))
        return false;
    return read_exactly(fd, reply->data(), reply->size());
}

uint64_t pct(std::vector<uint64_t>& v, double p) {
    if (v.empty()) return 0;
    std::sort(v.begin(), v.end());
    const size_t i = static_cast<size_t>(p * (v.size() - 1) + 0.5);
    return v[i];
}

double us_of(uint64_t ns) {
    return static_cast<double>(ns) / 1000.0;
}

size_t pool_free(server& s, bool wbuf) {
    size_t n = 0;
    for (const auto& rv : s.reactor_stats())
        n += wbuf ? rv.pool_free_wbuf : rv.pool_free_rbuf;
    return n;
}

bool wait_detached(server& s, size_t base_r, size_t base_w, int timeout_ms) {
    const auto deadline = std::chrono::steady_clock::now() +
                          std::chrono::milliseconds(timeout_ms);
    while (std::chrono::steady_clock::now() < deadline) {
        if (pool_free(s, false) > base_r && pool_free(s, true) > base_w)
            return true;
        std::this_thread::sleep_for(std::chrono::milliseconds(2));
    }
    return false;
}

server::config base_cfg(int max_conns) {
    server::config cfg;
    cfg.bind_addr = "127.0.0.1";
    cfg.num_reactors = 1;
    cfg.tick_ms = 5;
    cfg.idle_timeout_ms = 600000;
    cfg.buffer_idle_detach_ms = 20;
    if (max_conns > cfg.max_connections) cfg.max_connections = max_conns;
    return cfg;
}

int run_idle(int cycles, int payload_bytes) {
    server srv(base_cfg(100));
    g_server.store(&srv);
    srv.set_message_handler([](uint64_t id, const uint8_t* p, size_t n) {
        server* s = g_server.load();
        if (s) (void)s->send_to(id, p, n);
    });
    if (!srv.start()) return 2;
    const int fd = connect_to(srv.port());
    if (fd < 0) return 2;

    std::vector<uint8_t> payload(static_cast<size_t>(payload_bytes), 0x5a);
    std::vector<uint8_t> frame(FRAME_HEADER_SIZE + payload.size());
    tcp_server::encode_frame_into(frame.data(), frame_type::DATA,
                                  payload.data(), payload.size());
    std::vector<uint8_t> reply(frame.size());

    for (int i = 0; i < 100; ++i) {
        if (!one_roundtrip(fd, frame, &reply)) return 2;
    }
    std::vector<uint64_t> warm;
    warm.reserve(200);
    for (int i = 0; i < 200; ++i) {
        const auto t0 = std::chrono::steady_clock::now();
        if (!one_roundtrip(fd, frame, &reply)) return 2;
        const auto t1 = std::chrono::steady_clock::now();
        warm.push_back(static_cast<uint64_t>(
            std::chrono::duration_cast<std::chrono::nanoseconds>(t1 - t0)
                .count()));
    }

    const size_t base_r = pool_free(srv, false);
    const size_t base_w = pool_free(srv, true);
    std::vector<uint64_t> cold;
    cold.reserve(static_cast<size_t>(cycles));
    int detached = 0;
    for (int i = 0; i < cycles; ++i) {
        if (!wait_detached(srv, base_r, base_w, 2000)) break;
        ++detached;
        const auto t0 = std::chrono::steady_clock::now();
        if (!one_roundtrip(fd, frame, &reply)) break;
        const auto t1 = std::chrono::steady_clock::now();
        cold.push_back(static_cast<uint64_t>(
            std::chrono::duration_cast<std::chrono::nanoseconds>(t1 - t0)
                .count()));
    }

    double warm_sum = 0;
    for (auto x : warm) warm_sum += us_of(x);
    const double warm_mean = warm.empty() ? 0 : warm_sum / warm.size();
    std::printf("idle warm p50_us=%.2f p99_us=%.2f mean_us=%.2f\n",
                us_of(pct(warm, 0.50)), us_of(pct(warm, 0.99)), warm_mean);
    std::printf("idle cold p50_us=%.2f p99_us=%.2f cycles=%d detached=%d\n",
                us_of(pct(cold, 0.50)), us_of(pct(cold, 0.99)),
                cycles, detached);
    ::close(fd);
    srv.stop();
    g_server.store(nullptr);
    return 0;
}

int run_churn(int conns, int rounds, int payload_bytes) {
    server srv(base_cfg(conns + 64));
    g_server.store(&srv);
    srv.set_message_handler([](uint64_t id, const uint8_t* p, size_t n) {
        server* s = g_server.load();
        if (s) (void)s->send_to(id, p, n);
    });
    if (!srv.start()) return 2;

    std::vector<uint8_t> payload(static_cast<size_t>(payload_bytes), 0x5a);
    std::vector<uint8_t> frame(FRAME_HEADER_SIZE + payload.size());
    tcp_server::encode_frame_into(frame.data(), frame_type::DATA,
                                  payload.data(), payload.size());
    std::vector<uint8_t> reply(frame.size());

    const long rss_before = rss_kb();
    const auto start = std::chrono::steady_clock::now();
    int done = 0;
    for (int r = 0; r < rounds; ++r) {
        std::vector<int> fds;
        fds.reserve(static_cast<size_t>(conns));
        for (int i = 0; i < conns; ++i) {
            const int fd = connect_to(srv.port());
            if (fd >= 0) fds.push_back(fd);
        }
        const auto wait_deadline = std::chrono::steady_clock::now() +
                                   std::chrono::milliseconds(5000);
        while (srv.conn_count() < fds.size() &&
               std::chrono::steady_clock::now() < wait_deadline) {
            std::this_thread::sleep_for(std::chrono::milliseconds(1));
        }
        int echoed = 0;
        for (int fd : fds) {
            if (one_roundtrip(fd, frame, &reply)) ++echoed;
        }
        for (int fd : fds) ::close(fd);
        const auto drain_deadline = std::chrono::steady_clock::now() +
                                    std::chrono::milliseconds(5000);
        while (srv.conn_count() != 0 &&
               std::chrono::steady_clock::now() < drain_deadline) {
            std::this_thread::sleep_for(std::chrono::milliseconds(1));
        }
        // Let the reactor flush the deferred close callbacks so the last
        // connection's buffers have returned to the pool before trimming.
        std::this_thread::sleep_for(std::chrono::milliseconds(10));
        srv.trim_buffer_pools();
        done += echoed;
    }
    const auto end = std::chrono::steady_clock::now();
    const double secs =
        std::chrono::duration<double>(end - start).count();
    // Let the reactor publish the post-trim pool gauges before reading them.
    std::this_thread::sleep_for(std::chrono::milliseconds(10));
    const long rss_after = rss_kb();
    std::printf("churn conns=%d rounds=%d echoed=%d conns_per_s=%.1f "
                "rss_before_kb=%ld rss_after_kb=%ld pool_free_r=%zu "
                "pool_free_w=%zu\n",
                conns, rounds, done,
                secs > 0 ? static_cast<double>(done) / secs : 0.0,
                rss_before, rss_after,
                pool_free(srv, false), pool_free(srv, true));
    srv.stop();
    g_server.store(nullptr);
    return 0;
}

}  // namespace

int main(int argc, char** argv) {
    setvbuf(stdout, nullptr, _IONBF, 0);
    const char* mode = argc > 1 ? argv[1] : "idle";
    if (std::string(mode) == "idle") {
        const int cycles = argc > 2 ? std::atoi(argv[2]) : 50;
        const int payload = argc > 3 ? std::atoi(argv[3]) : 56;
        return run_idle(cycles > 0 ? cycles : 50, payload > 0 ? payload : 56);
    }
    if (std::string(mode) == "churn") {
        const int conns = argc > 2 ? std::atoi(argv[2]) : 1000;
        const int rounds = argc > 3 ? std::atoi(argv[3]) : 5;
        const int payload = argc > 4 ? std::atoi(argv[4]) : 56;
        return run_churn(conns > 0 ? conns : 1000,
                         rounds > 0 ? rounds : 5,
                         payload > 0 ? payload : 56);
    }
    std::printf("usage: bench_lifecycle idle [cycles] [payload]\n"
                "       bench_lifecycle churn [conns] [rounds] [payload]\n");
    return 2;
}
