// The sliced deadline sweep must not delay a deadline.
//   T1  3000 idle connections, one idle_timeout: each is closed no earlier than the
//       timeout and no later than one tick after it (the guarantee the unsliced
//       sweep gave), and none is missed.
//   T2  connection churn while the sweep runs every 10 ms: nothing leaks.
//   T3  a connect burst larger than the pre-sized map is still swept completely.
#include <arpa/inet.h>
#include <fcntl.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <sys/epoll.h>
#include <sys/socket.h>
#include <time.h>
#include <unistd.h>
#include <atomic>
static inline double mono_s() { timespec ts; clock_gettime(CLOCK_MONOTONIC, &ts); return ts.tv_sec + ts.tv_nsec / 1e9; }
// Server-side clock for the deadline test: when each connection was accepted and
// when the server sent its FIN (the moment it decided the connection had idled out).
struct stamping_policy {
    static constexpr int kMaxFd = 1 << 16;
    inline static std::atomic<double> born[kMaxFd];
    inline static std::atomic<double> fin[kMaxFd];
    inline static std::atomic<bool> on{false};
    static ssize_t recv(int fd, void* b, size_t l, int f) noexcept { return ::recv(fd, b, l, f); }
    static ssize_t sendmsg(int fd, const struct msghdr* m, int f) noexcept { return ::sendmsg(fd, m, f); }
    static int shutdown(int fd, int how) noexcept { if (on && fd < kMaxFd && how == SHUT_WR) fin[fd].store(mono_s()); return ::shutdown(fd, how); }
    static int epoll_ctl(int e, int op, int fd, struct epoll_event* ev) noexcept { return ::epoll_ctl(e, op, fd, ev); }
    static int accept4(int fd, struct sockaddr* a, socklen_t* l, int f) noexcept { const int c = ::accept4(fd, a, l, f); if (c >= 0 && on && c < kMaxFd) born[c].store(mono_s()); return c; }
    static ssize_t wake_write(int fd, const uint64_t* v) noexcept { return ::write(fd, v, sizeof(*v)); }
};
#define TCP_SERVER_SYSCALL_POLICY stamping_policy
#include "tcp-server-mt.h"
#include <sys/epoll.h>
#include <sys/resource.h>
#include <algorithm>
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
    return fd;
}
template <class F> static bool wait_for(F f, int ms) { for (int i = 0; i < ms / 5; ++i) { if (f()) return true; std::this_thread::sleep_for(std::chrono::milliseconds(5)); } return f(); }

static void t1_deadlines_hold(int reactors, int N, int idle_ms, int tick_ms) {
    std::printf("T1. %d idle connections, %d reactor(s), idle_timeout=%d ms, tick=%d ms\n", N, reactors, idle_ms, tick_ms);
    srv::config c; c.bind_addr = "127.0.0.1"; c.num_reactors = reactors; c.tick_ms = tick_ms; c.idle_timeout_ms = idle_ms;
    c.max_connections = 20000; c.max_connections_per_ip = 0; c.close_linger_ms = 5000; c.backlog = 4096;
    for (int i = 0; i < stamping_policy::kMaxFd; ++i) { stamping_policy::born[i] = 0; stamping_policy::fin[i] = 0; }
    stamping_policy::on = true;
    srv s(c); CHECK(s.start());
    std::vector<int> fds;
    // Born in eight waves spread across two ticks, so the deadlines fall at every
    // phase of the sweep: the worst lateness is then the sweep's period, not a
    // matter of where one cluster of deadlines happened to land.
    const int waves = 8;
    for (int w = 0; w < waves; ++w) {
        for (int i = 0; i < N / waves; ++i) { int fd = dial(s.port()); if (fd < 0) break; fds.push_back(fd); }
        std::this_thread::sleep_for(std::chrono::microseconds(2 * tick_ms * 1000 / waves));
    }
    CHECK(static_cast<int>(fds.size()) == (N / waves) * waves);
    CHECK(wait_for([&] { return s.stats().idle_timeouts == fds.size(); }, idle_ms + 4000));
    std::this_thread::sleep_for(std::chrono::milliseconds(100));
    stamping_policy::on = false;
    std::vector<double> late;
    for (int fd = 0; fd < stamping_policy::kMaxFd; ++fd) {
        const double b = stamping_policy::born[fd].load(), f = stamping_policy::fin[fd].load();
        if (b > 0 && f > 0) late.push_back((f - b) * 1000.0 - idle_ms);
    }
    std::sort(late.begin(), late.end());
    CHECK(late.size() == fds.size());
    if (late.empty()) { s.stop(); return; }
    const double mn = late.front(), mx = late.back(), med = late[late.size() / 2];
    std::printf("  %zu/%zu closed; decision lateness past the timeout (server clock): min %.1f ms  median %.1f ms  max %.1f ms  (guarantee: within one tick = %d ms)\n", late.size(), fds.size(), mn, med, mx, tick_ms);
    CHECK(mn > -15.0);                    // never early (the idle clock starts a few ms after accept)
    // One tick, plus slack for the slice's own work, the accept burst that sets
    // each idle clock, and scheduling on a shared core. Tight in a plain build;
    // under a sanitizer everything is several times slower -- the unsliced
    // baseline overshoots a 100 ms tick by 30-50 ms there too (measured) -- so
    // the slack is wide, and the plain build is where the guarantee is pinned.
#if defined(__SANITIZE_ADDRESS__) || defined(__SANITIZE_THREAD__)
    constexpr double kSlackMs = 120.0;
#else
    constexpr double kSlackMs = 15.0;
#endif
    CHECK(mx <= tick_ms + kSlackMs);
    // The stall bound, observed: no slice visited anywhere near all the connections.
    const uint64_t slice_max = s.stats().sweep_slice_max.load();
    std::printf("  sweep slices run: %lu; most connections visited by one slice: %lu (of %zu)\n", (unsigned long)s.stats().sweep_slices.load(), (unsigned long)slice_max, fds.size());
    CHECK(slice_max <= 192);
    CHECK(s.stats().sweep_slices >= 4);
    for (int fd : fds) ::close(fd);
    s.stop();
}

static void t2_churn() {
    std::puts("T2. connect/close churn while the sweep runs every 10 ms");
    srv::config c; c.bind_addr = "127.0.0.1"; c.num_reactors = 2; c.tick_ms = 10; c.idle_timeout_ms = 300; c.max_connections_per_ip = 0; c.max_connections = 20000;
    srv s(c); CHECK(s.start());
    std::vector<int> keep; for (int i = 0; i < 2500; ++i) { int fd = dial(s.port()); if (fd >= 0) keep.push_back(fd); }
    std::atomic<bool> go{true}; std::vector<std::thread> th;
    for (int t = 0; t < 4; ++t) th.emplace_back([&, t] { std::mt19937 r(t); while (go) { int fd = dial(s.port()); if (fd >= 0) { if (r() % 2) std::this_thread::sleep_for(std::chrono::microseconds(r() % 2000)); ::close(fd); } } });
    std::this_thread::sleep_for(std::chrono::seconds(2));
    go = false; for (auto& x : th) x.join();
    for (int fd : keep) ::close(fd);
    CHECK(wait_for([&] { return s.connection_count() == 0; }, 8000));
    CHECK(wait_for([&] { return s.stats().accepted == s.stats().closed; }, 3000));
    std::printf("  accepted=%lu closed=%lu idle_timeouts=%lu buffer_bytes=%lu\n", (unsigned long)s.stats().accepted.load(), (unsigned long)s.stats().closed.load(), (unsigned long)s.stats().idle_timeouts.load(), (unsigned long)s.stats().buffer_bytes.load());
    CHECK(s.stats().buffer_bytes == 0);
    s.stop();
}

static void t3_burst_beyond_presize() {
    std::puts("T3. a connect burst well past the pre-sized map is swept completely");
    srv::config c; c.bind_addr = "127.0.0.1"; c.num_reactors = 1; c.tick_ms = 20; c.idle_timeout_ms = 400; c.max_connections = 6000; c.max_connections_per_ip = 0; c.close_linger_ms = 3000;
    srv s(c); CHECK(s.start());
    std::vector<int> fds; for (int i = 0; i < 5500; ++i) { int fd = dial(s.port()); if (fd < 0) break; fds.push_back(fd); }
    CHECK(wait_for([&] { return s.connection_count() == fds.size(); }, 5000));
    const bool all_swept = wait_for([&] { return s.stats().idle_timeouts == fds.size(); }, 6000);
    std::printf("  %zu connections, idle_timeouts=%lu\n", fds.size(), (unsigned long)s.stats().idle_timeouts.load());
    CHECK(all_swept);
    for (int fd : fds) ::close(fd);
    s.stop();
}

static void t4_presized_table_is_not_walked() {
    std::puts("T4. a table pre-sized for max_connections is not scanned bucket by bucket");
    srv::config c; c.bind_addr = "127.0.0.1"; c.num_reactors = 1; c.tick_ms = 1;
    c.idle_timeout_ms = 60000; c.max_connections = 20000;
    c.max_connections_per_ip = 0; c.backlog = 4096;
    srv s(c); CHECK(s.start());
    std::vector<int> fds;
    for (int i = 0; i < 100; ++i) { int fd = dial(s.port()); if (fd >= 0) fds.push_back(fd); }
    CHECK(wait_for([&] { return s.connection_count() == fds.size(); }, 5000));
    const uint64_t before = s.stats().sweep_slices.load();
    std::this_thread::sleep_for(std::chrono::milliseconds(500));
    const uint64_t ran = s.stats().sweep_slices.load() - before;
    std::printf("  100 live, max_connections=20000, tick=1 ms: %llu slices in 500 ms\n",
                (unsigned long long)ran);
    // One slice per tick is 500; the empty-bucket walk needs ~2 per tick
    // (measured ~900). Sanitizer builds are slower and only need to stay
    // bounded; the plain build pins the scheduling bound.
#if defined(__SANITIZE_ADDRESS__) || defined(__SANITIZE_THREAD__)
    CHECK(ran < 2000);
#else
    CHECK(ran < 700);
#endif
    for (int fd : fds) ::close(fd);
    s.stop();
}

int main() {
    rlimit rl{}; getrlimit(RLIMIT_NOFILE, &rl); rl.rlim_cur = rl.rlim_max; setrlimit(RLIMIT_NOFILE, &rl);
    t1_deadlines_hold(1, 3000, 800, 100);
    t1_deadlines_hold(2, 600, 500, 50);       // few connections: one slice per cycle, the old behavior
    t2_churn();
    t3_burst_beyond_presize();
    t4_presized_table_is_not_walked();
    std::printf("\n%s (%d failures)\n", fails ? "FAILED" : "ALL PASSED", fails);
    return fails != 0;
}
