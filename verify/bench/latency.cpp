// Tail-latency instrument for tcp-server-mt.h.
//
//   latency_bench batch  [M=64] [rounds=400]    controlled bursts of M simultaneous requests
//   latency_bench tick   [idle=9000] [secs=8]   one paced connection beside N idle ones
//   latency_bench single [secs=3]               one connection, closed-loop ping-pong
//
// The syscall seam is replaced by a measuring policy, so the reactor is
// unmodified. For every request it records SERVICE time: from the moment the
// reactor reads the request off the socket (recv returns) to the moment the
// first byte of its response is handed to the kernel (sendmsg returns). That is
// the part of latency the server owns, and it is immune to client scheduling,
// which on a one-core machine would otherwise swamp everything. It also counts
// syscalls per request. `tick` and `single` additionally report client-observed
// round-trip time, because a stall *before* the read (a tick, a queue drain) is
// invisible to service time and only shows up there.
//
// The `batch` client runs SCHED_FIFO while it sends, so a burst cannot be
// interleaved with the woken server: the reactor sees all M requests ready at
// once, the way a busy server does.
#include <arpa/inet.h>
#include <fcntl.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <sched.h>
#include <sys/epoll.h>
#include <sys/resource.h>
#include <sys/socket.h>
#include <time.h>
#include <unistd.h>

#include <algorithm>
#include <atomic>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <mutex>
#include <string>
#include <thread>
#include <vector>

static inline int64_t now_ns() {
    timespec ts; clock_gettime(CLOCK_MONOTONIC, &ts);
    return ts.tv_sec * 1000000000LL + ts.tv_nsec;
}

struct measuring_policy {
    static constexpr int kMaxFd = 1 << 17;
    inline static std::atomic<uint64_t> n_recv{0}, n_send{0}, n_ctl{0}, n_wake{0};
    inline static std::atomic<int64_t>  arrival[kMaxFd];
    inline static std::atomic<uint8_t>  waiting[kMaxFd];
    inline static std::atomic<bool>     recording{false};
    inline static std::atomic<int64_t>  burst_t0{0};     // batch mode: when the burst was sent
    inline static std::vector<std::vector<uint32_t>*> reg2;
    inline static std::mutex            reg_mu;
    inline static std::vector<std::vector<uint32_t>*> reg;

    static void record2(int64_t ns) {
        thread_local std::vector<uint32_t>* mine = [] {
            auto* v = new std::vector<uint32_t>(); v->reserve(1 << 16);
            std::lock_guard<std::mutex> g(reg_mu); reg2.push_back(v); return v; }();
        mine->push_back(ns > 4000000000LL ? 4000000000u : static_cast<uint32_t>(ns));
    }
    static void record(int64_t ns) {
        thread_local std::vector<uint32_t>* mine = [] {
            auto* v = new std::vector<uint32_t>(); v->reserve(1 << 16);
            std::lock_guard<std::mutex> g(reg_mu); reg.push_back(v); return v; }();
        mine->push_back(ns > 4000000000LL ? 4000000000u : static_cast<uint32_t>(ns));
    }
    static ssize_t recv(int fd, void* b, size_t l, int f) noexcept {
        const ssize_t n = ::recv(fd, b, l, f);
        n_recv.fetch_add(1, std::memory_order_relaxed);
        if (n > 0 && recording.load(std::memory_order_relaxed) && fd < kMaxFd &&
            waiting[fd].load(std::memory_order_relaxed) == 0) {
            arrival[fd].store(now_ns(), std::memory_order_relaxed);
            waiting[fd].store(1, std::memory_order_relaxed);
        }
        return n;
    }
    static ssize_t sendmsg(int fd, const struct msghdr* m, int f) noexcept {
        const ssize_t k = ::sendmsg(fd, m, f);
        n_send.fetch_add(1, std::memory_order_relaxed);
        if (k > 0 && fd < kMaxFd && waiting[fd].exchange(0, std::memory_order_relaxed) != 0) {
            const int64_t t = now_ns();
            record(t - arrival[fd].load(std::memory_order_relaxed));
            const int64_t b = burst_t0.load(std::memory_order_relaxed);
            if (b != 0) record2(t - b);
        }
        return k;
    }
    static int shutdown(int fd, int how) noexcept { return ::shutdown(fd, how); }
    static int epoll_ctl(int e, int op, int fd, struct epoll_event* ev) noexcept {
        n_ctl.fetch_add(1, std::memory_order_relaxed);
        return ::epoll_ctl(e, op, fd, ev);
    }
    static int accept4(int fd, struct sockaddr* a, socklen_t* l, int f) noexcept { return ::accept4(fd, a, l, f); }
    static ssize_t wake_write(int fd, const uint64_t* v) noexcept {
        n_wake.fetch_add(1, std::memory_order_relaxed);
        return ::write(fd, v, sizeof(*v));
    }
};
#define TCP_SERVER_SYSCALL_POLICY measuring_policy
#include "tcp-server-mt.h"
#include <arpa/inet.h>
#include <sys/epoll.h>

using namespace industrial;
using srv = multi_reactor_server;

static std::vector<uint32_t> collect_and_clear() {
    std::vector<uint32_t> all;
    std::lock_guard<std::mutex> g(measuring_policy::reg_mu);
    for (auto* v : measuring_policy::reg) { all.insert(all.end(), v->begin(), v->end()); v->clear(); }
    return all;
}
static void report(const char* what, std::vector<double> us) {
    if (us.empty()) { std::printf("  %-26s (no samples)\n", what); return; }
    std::sort(us.begin(), us.end());
    auto q = [&](double p) { return us[std::min(us.size() - 1, static_cast<size_t>(p * us.size()))]; };
    std::printf("  %-26s n=%-7zu p50 %8.1f  p90 %8.1f  p99 %8.1f  p99.9 %9.1f  max %9.1f   (us)\n",
                what, us.size(), q(0.50), q(0.90), q(0.99), q(0.999), us.back());
}
static void report_burst(const char* what) {
    std::vector<uint32_t> all;
    { std::lock_guard<std::mutex> g(measuring_policy::reg_mu);
      for (auto* v : measuring_policy::reg2) { all.insert(all.end(), v->begin(), v->end()); v->clear(); } }
    std::vector<double> us; us.reserve(all.size());
    for (uint32_t v : all) us.push_back(v / 1000.0);
    report(what, std::move(us));
}
static void report_service(const char* what) {
    auto s = collect_and_clear();
    std::vector<double> us; us.reserve(s.size());
    for (uint32_t v : s) us.push_back(v / 1000.0);
    report(what, std::move(us));
}

struct counters { uint64_t r, s, c, w; };
static counters snap() {
    return {measuring_policy::n_recv.load(), measuring_policy::n_send.load(), measuring_policy::n_ctl.load(), measuring_policy::n_wake.load()};
}
static void report_syscalls(const counters& a, const counters& b, uint64_t requests) {
    const double n = static_cast<double>(requests ? requests : 1);
    std::printf("  syscalls per request:      recv %.2f   sendmsg %.2f   epoll_ctl %.2f   eventfd-wake %.2f\n",
                (b.r - a.r) / n, (b.s - a.s) / n, (b.c - a.c) / n, (b.w - a.w) / n);
}

static int dial(uint16_t port, bool nonblock) {
    const int fd = ::socket(AF_INET, SOCK_STREAM, 0);
    sockaddr_in a{}; a.sin_family = AF_INET; a.sin_port = htons(port); inet_pton(AF_INET, "127.0.0.1", &a.sin_addr);
    if (::connect(fd, reinterpret_cast<sockaddr*>(&a), sizeof a) < 0) { ::close(fd); return -1; }
    int one = 1; setsockopt(fd, IPPROTO_TCP, TCP_NODELAY, &one, sizeof one);
    if (nonblock) fcntl(fd, F_SETFL, fcntl(fd, F_GETFL) | O_NONBLOCK);
    return fd;
}
static srv::config base_cfg(int tick_ms) {
    srv::config c; c.bind_addr = "127.0.0.1"; c.num_reactors = 1; c.tick_ms = tick_ms;
    c.max_connections = 40000; c.max_connections_per_ip = 0; c.idle_timeout_ms = 600000; c.backlog = 4096;
    c.frame_assembly_timeout_ms = 600000;
    return c;
}
static void raise_nofile() { rlimit rl{}; getrlimit(RLIMIT_NOFILE, &rl); rl.rlim_cur = rl.rlim_max; setrlimit(RLIMIT_NOFILE, &rl); }
static std::vector<uint8_t> request_frame() {
    std::vector<uint8_t> f(8 + 32, 0xAB); write_frame_header(f.data(), frame_type::DATA, 32); return f;
}
static void set_fifo(bool on) {
    sched_param sp{}; sp.sched_priority = on ? 20 : 0;
    sched_setscheduler(0, on ? SCHED_FIFO : SCHED_OTHER, &sp);
}

// ---------------------------------------------------------------- batch
static void run_batch(int M, int rounds) {
    std::printf("batch: %d simultaneous requests per round, %d rounds, 1 reactor\n", M, rounds);
    srv s(base_cfg(1000));
    s.set_message_handler([&](uint64_t id, const uint8_t* p, size_t n) { s.send_to(id, p, n); });
    if (!s.start()) { std::puts("start failed"); return; }
    std::vector<int> fds;
    for (int i = 0; i < M; ++i) fds.push_back(dial(s.port(), true));
    for (int i = 0; i < 2000 && s.connection_count() < static_cast<size_t>(M); ++i) std::this_thread::sleep_for(std::chrono::milliseconds(1));
    const auto req = request_frame();
    std::vector<uint8_t> buf(1 << 16);
    std::vector<int> got(M);
    auto one_round = [&]() {
        std::fill(got.begin(), got.end(), 0);
        set_fifo(true);
        measuring_policy::burst_t0.store(now_ns(), std::memory_order_relaxed);
        for (int i = 0; i < M; ++i) ::send(fds[i], req.data(), req.size(), MSG_NOSIGNAL);
        set_fifo(false);
        int done = 0;
        for (int spin = 0; spin < 2000 && done < M; ++spin) {
            std::this_thread::sleep_for(std::chrono::microseconds(500));
            for (int i = 0; i < M; ++i) {
                if (got[i] >= static_cast<int>(req.size())) continue;
                const ssize_t k = ::recv(fds[i], buf.data(), buf.size(), MSG_DONTWAIT);
                if (k > 0) { got[i] += static_cast<int>(k); if (got[i] >= static_cast<int>(req.size())) ++done; }
            }
        }
    };
    for (int r = 0; r < 30; ++r) { one_round(); std::this_thread::sleep_for(std::chrono::milliseconds(2)); }   // warm up
    (void)collect_and_clear(); { std::lock_guard<std::mutex> g(measuring_policy::reg_mu); for (auto* v : measuring_policy::reg2) v->clear(); }
    const counters c0 = snap();
    measuring_policy::recording = true;
    for (int r = 0; r < rounds; ++r) { one_round(); std::this_thread::sleep_for(std::chrono::milliseconds(2)); }
    measuring_policy::recording = false;
    const counters c1 = snap();
    report_service("service time (recv->sendmsg)");
    report_burst("since burst sent (completion)");
    report_syscalls(c0, c1, static_cast<uint64_t>(M) * rounds);
    for (int fd : fds) ::close(fd);
    s.stop();
}

// ---------------------------------------------------------------- tick / single
static void run_paced(int idle, double secs, bool paced) {
    std::printf("%s: %d idle connections, 1 active, %.0f s, tick_ms=%d\n", paced ? "tick" : "single", idle, secs, paced ? 50 : 500);
    raise_nofile();
    srv s(base_cfg(std::getenv("LB_TICK_MS") ? std::atoi(std::getenv("LB_TICK_MS")) : (paced ? 50 : 500)));
    s.set_message_handler([&](uint64_t id, const uint8_t* p, size_t n) { s.send_to(id, p, n); });
    if (!s.start()) { std::puts("start failed"); return; }
    std::vector<int> idle_fds;
    for (int i = 0; i < idle; ++i) { const int fd = dial(s.port(), true); if (fd < 0) break; idle_fds.push_back(fd); }
    const int act = dial(s.port(), false);
    for (int i = 0; i < 5000 && s.connection_count() < idle_fds.size() + 1; ++i) std::this_thread::sleep_for(std::chrono::milliseconds(1));
    const auto req = request_frame();
    std::vector<uint8_t> buf(256);
    auto rtt_once = [&]() -> double {
        const int64_t t0 = now_ns();
        ::send(act, req.data(), req.size(), MSG_NOSIGNAL);
        size_t got = 0; while (got < req.size()) { const ssize_t k = ::recv(act, buf.data(), buf.size(), 0); if (k <= 0) return -1; got += static_cast<size_t>(k); }
        return (now_ns() - t0) / 1000.0;
    };
    for (int i = 0; i < 500; ++i) rtt_once();
    (void)collect_and_clear();
    const counters c0 = snap();
    measuring_policy::recording = true;
    std::vector<double> rtts;
    const int64_t end = now_ns() + static_cast<int64_t>(secs * 1e9);
    while (now_ns() < end) {
        const double r = rtt_once(); if (r < 0) break; rtts.push_back(r);
        if (paced) { static unsigned x = 12345; x = x * 1664525u + 1013904223u; std::this_thread::sleep_for(std::chrono::microseconds(std::getenv("LB_NOJITTER") ? 1000 : 500 + (x >> 16) % 1000)); }   // jittered: a fixed period can phase-lock with the sweep
    }
    measuring_policy::recording = false;
    const counters c1 = snap();
    report("client-observed RTT", rtts);
    report_service("service time (recv->sendmsg)");
    report_syscalls(c0, c1, rtts.size());
    ::close(act); for (int fd : idle_fds) ::close(fd);
    s.stop();
}

// ---------------------------------------------------------------- check
// Deterministic guard for the optimization, not a timing test: per-request
// syscall counts do not depend on how busy the machine is. A reply that waits
// for EPOLLOUT (instead of being written through) costs epoll_ctl calls; a
// recv() probe for EAGAIN costs a second recv().
static int run_check() {
    int bad = 0;
    auto expect = [&](const char* what, double got, double max) {
        const bool ok = got <= max;
        std::printf("  %-44s %6.3f  (max %.2f)  %s\n", what, got, max, ok ? "ok" : "VIOLATED");
        if (!ok) ++bad;
    };
    srv s(base_cfg(500));
    s.set_message_handler([&](uint64_t id, const uint8_t* p, size_t n) { s.send_to(id, p, n); });
    if (!s.start()) { std::puts("start failed"); return 2; }
    const int act = dial(s.port(), false);
    for (int i = 0; i < 2000 && s.connection_count() < 1; ++i) std::this_thread::sleep_for(std::chrono::milliseconds(1));
    const auto req = request_frame(); std::vector<uint8_t> buf(256);
    auto once = [&] { ::send(act, req.data(), req.size(), MSG_NOSIGNAL); size_t g = 0; while (g < req.size()) { const ssize_t k = ::recv(act, buf.data(), buf.size(), 0); if (k <= 0) return; g += static_cast<size_t>(k); } };
    for (int i = 0; i < 200; ++i) once();
    counters a = snap(); const int N = 4000;
    for (int i = 0; i < N; ++i) once();
    counters b = snap();
    std::puts("single connection, closed loop:");
    expect("recv per request", double(b.r - a.r) / N, 1.05);
    expect("sendmsg per request", double(b.s - a.s) / N, 1.05);
    expect("epoll_ctl per request", double(b.c - a.c) / N, 0.05);
    expect("eventfd wakes per request", double(b.w - a.w) / N, 0.0);
    ::close(act); s.stop();

    srv s2(base_cfg(500));
    s2.set_message_handler([&](uint64_t id, const uint8_t* p, size_t n) { s2.send_to(id, p, n); });
    if (!s2.start()) { std::puts("start failed"); return 2; }
    const int M = 48; std::vector<int> fds;
    for (int i = 0; i < M; ++i) fds.push_back(dial(s2.port(), false));
    for (int i = 0; i < 2000 && s2.connection_count() < size_t(M); ++i) std::this_thread::sleep_for(std::chrono::milliseconds(1));
    auto round = [&] { for (int i = 0; i < M; ++i) ::send(fds[i], req.data(), req.size(), MSG_NOSIGNAL);
                       for (int i = 0; i < M; ++i) { size_t g = 0; while (g < req.size()) { const ssize_t k = ::recv(fds[i], buf.data(), buf.size(), 0); if (k <= 0) return; g += static_cast<size_t>(k); } } };
    for (int i = 0; i < 20; ++i) round();
    a = snap(); const int R = 200;
    for (int i = 0; i < R; ++i) round();
    b = snap();
    std::printf("%d connections, simultaneous rounds:\n", M);
    expect("recv per request", double(b.r - a.r) / (double(R) * M), 1.10);
    expect("sendmsg per request", double(b.s - a.s) / (double(R) * M), 1.10);
    expect("epoll_ctl per request", double(b.c - a.c) / (double(R) * M), 0.10);
    for (int fd : fds) ::close(fd);
    s2.stop();
    std::printf("%s\n", bad ? "SYSCALL BUDGET VIOLATED" : "syscall budget held");
    return bad != 0;
}

int main(int argc, char** argv) {
    const std::string mode = argc > 1 ? argv[1] : "batch";
    if (mode == "check") return run_check();
    if (mode == "batch") run_batch(argc > 2 ? std::atoi(argv[2]) : 64, argc > 3 ? std::atoi(argv[3]) : 400);
    else if (mode == "tick") run_paced(argc > 2 ? std::atoi(argv[2]) : 9000, argc > 3 ? std::atof(argv[3]) : 8, true);
    else if (mode == "single") run_paced(0, argc > 2 ? std::atof(argv[2]) : 3, false);
    else { std::puts("usage: latency_bench batch|tick|single ..."); return 2; }
    return 0;
}
