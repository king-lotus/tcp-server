// busy_sweep -- deadline lateness when the reactor is busy with a long event
// batch, measured with the server-side clock.
//
//   busy_sweep <idle_conns> <busy_conns> <tick_ms> <idle_ms> <spin_us> <secs>
//
// idle connections are accepted first and then left silent. Busy clients send
// 64-byte DATA frames continuously; the message handler spins for spin_us per
// frame, so one 1024-event batch can occupy the reactor for tens of
// milliseconds. The stamping policy records accept4 and shutdown(SHUT_WR)
// times, giving the decision lateness of each idle connection's timeout.
//
// Build against the header under test with -I<include dir>.

#include <arpa/inet.h>
#include <netinet/in.h>
#include <sys/epoll.h>
#include <sys/resource.h>
#include <sys/socket.h>
#include <time.h>
#include <unistd.h>

#include <atomic>
#include <chrono>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <thread>
#include <vector>

static inline double mono_s() {
    timespec ts;
    clock_gettime(CLOCK_MONOTONIC, &ts);
    return static_cast<double>(ts.tv_sec) + ts.tv_nsec / 1e9;
}

struct stamping_policy {
    static constexpr int kMaxFd = 1 << 17;
    inline static std::atomic<double> born[kMaxFd];
    inline static std::atomic<double> fin[kMaxFd];
    inline static std::atomic<bool>   seen[kMaxFd];
    inline static std::atomic<bool>   on{false};

    static ssize_t recv(int fd, void* b, size_t l, int f) noexcept {
        const ssize_t n = ::recv(fd, b, l, f);
        if (n > 0 && fd >= 0 && fd < kMaxFd)
            seen[fd].store(true, std::memory_order_relaxed);
        return n;
    }
    static ssize_t sendmsg(int fd, const struct msghdr* m, int f) noexcept {
        return ::sendmsg(fd, m, f);
    }
    static int shutdown(int fd, int how) noexcept {
        if (on.load(std::memory_order_relaxed) && fd >= 0 && fd < kMaxFd &&
            how == SHUT_WR)
            fin[fd].store(mono_s(), std::memory_order_relaxed);
        return ::shutdown(fd, how);
    }
    static int epoll_ctl(int e, int op, int fd, struct epoll_event* ev) noexcept {
        return ::epoll_ctl(e, op, fd, ev);
    }
    static int accept4(int fd, struct sockaddr* a, socklen_t* l,
                       int f) noexcept {
        const int c = ::accept4(fd, a, l, f);
        if (c >= 0 && on.load(std::memory_order_relaxed) && c < kMaxFd)
            born[c].store(mono_s(), std::memory_order_relaxed);
        return c;
    }
    static ssize_t wake_write(int fd, const uint64_t* v) noexcept {
        return ::write(fd, v, sizeof(*v));
    }
};

#define TCP_SERVER_SYSCALL_POLICY stamping_policy
#include "tcp-server-mt.h"

using srv = industrial::multi_reactor_server;

static int dial(uint16_t port) {
    const int fd = ::socket(AF_INET, SOCK_STREAM, 0);
    if (fd < 0) return -1;
    sockaddr_in a{};
    a.sin_family = AF_INET;
    a.sin_port = htons(port);
    inet_pton(AF_INET, "127.0.0.1", &a.sin_addr);
    if (::connect(fd, (sockaddr*)&a, sizeof(a)) < 0) {
        ::close(fd);
        return -1;
    }
    return fd;
}

int main(int argc, char** argv) {
    const int idle_n  = argc > 1 ? std::atoi(argv[1]) : 3000;
    const int busy_n  = argc > 2 ? std::atoi(argv[2]) : 8;
    const int tick_ms = argc > 3 ? std::atoi(argv[3]) : 100;
    const int idle_ms = argc > 4 ? std::atoi(argv[4]) : 1000;
    const int spin_us = argc > 5 ? std::atoi(argv[5]) : 20;
    const int seconds = argc > 6 ? std::atoi(argv[6]) : 6;
    if (idle_n <= 0 || busy_n <= 0 || tick_ms <= 0 || idle_ms <= 0 ||
        spin_us < 0 || seconds <= 0) {
        return 2;
    }

    struct rlimit rl{};
    if (::getrlimit(RLIMIT_NOFILE, &rl) == 0 && rl.rlim_cur < rl.rlim_max) {
        rl.rlim_cur = rl.rlim_max;
        ::setrlimit(RLIMIT_NOFILE, &rl);
    }
    for (int i = 0; i < stamping_policy::kMaxFd; ++i) {
        stamping_policy::born[i].store(0);
        stamping_policy::fin[i].store(0);
        stamping_policy::seen[i].store(false);
    }

    srv::config cfg;
    cfg.bind_addr       = "127.0.0.1";
    cfg.num_reactors    = 1;
    cfg.tick_ms         = tick_ms;
    cfg.idle_timeout_ms = idle_ms;
    cfg.max_connections = idle_n + busy_n + 128;
    cfg.max_connections_per_ip = 0;
    cfg.backlog         = 4096;

    std::atomic<uint64_t> busy_frames{0};
    volatile uint64_t sink = 0;
    srv s(cfg);
    s.set_message_handler([&](uint64_t, const uint8_t*, size_t) {
        const double until = mono_s() + spin_us / 1e6;
        while (mono_s() < until) sink += 1;   // slow handler, deliberately
        busy_frames.fetch_add(1, std::memory_order_relaxed);
    });
    if (!s.start()) {
        std::fprintf(stderr, "server start failed\n");
        return 3;
    }
    stamping_policy::on.store(true, std::memory_order_relaxed);

    std::vector<int> idle_fds;
    idle_fds.reserve(idle_n);
    for (int i = 0; i < idle_n; ++i) {
        const int fd = dial(s.port());
        if (fd < 0) {
            std::fprintf(stderr, "idle connect failed at %d\n", i);
            break;
        }
        idle_fds.push_back(fd);
    }
    for (int i = 0; i < 2000 && s.connection_count() < idle_fds.size(); ++i)
        std::this_thread::sleep_for(std::chrono::milliseconds(5));

    std::atomic<bool> stop{false};
    std::vector<std::thread> clients;
    for (int b = 0; b < busy_n; ++b) {
        clients.emplace_back([&] {
            const int fd = dial(s.port());
            if (fd < 0) return;
            const std::vector<uint8_t> frame = [] {
                std::vector<uint8_t> f(64, 0x5a);
                industrial::write_frame_header(f.data(),
                                               industrial::frame_type::DATA,
                                               56);
                return f;
            }();
            while (!stop.load(std::memory_order_relaxed)) {
                const ssize_t n = ::send(fd, frame.data(), frame.size(),
                                         MSG_NOSIGNAL);
                if (n <= 0) break;
            }
            ::close(fd);
        });
    }

    const auto start = std::chrono::steady_clock::now();
    const auto deadline = start + std::chrono::seconds(seconds);
    while (std::chrono::steady_clock::now() < deadline) {
        if (s.stats().idle_timeouts.load(std::memory_order_relaxed) >=
            static_cast<uint64_t>(idle_fds.size()))
            break;
        std::this_thread::sleep_for(std::chrono::milliseconds(10));
    }
    std::this_thread::sleep_for(std::chrono::milliseconds(100));

    stop.store(true, std::memory_order_relaxed);
    for (auto& t : clients) t.join();
    for (int fd : idle_fds) ::close(fd);

    std::vector<double> late;
    for (int fd = 0; fd < stamping_policy::kMaxFd; ++fd) {
        const double b = stamping_policy::born[fd].load();
        const double f = stamping_policy::fin[fd].load();
        if (b > 0 && f > 0 && !stamping_policy::seen[fd].load())
            late.push_back((f - b) * 1000.0 - idle_ms);
    }
    std::sort(late.begin(), late.end());
    auto q = [&](double p) {
        return late.empty() ? 0.0
                            : late[std::min(late.size() - 1,
                                            static_cast<size_t>(p * late.size()))];
    };
    const double elapsed =
        std::chrono::duration<double>(std::chrono::steady_clock::now() - start)
            .count();
    std::printf(
        "idle=%d stamped=%zu busy=%d tick=%d idle_ms=%d spin_us=%d "
        "elapsed_s=%.2f idle_timeouts=%llu busy_frames=%llu "
        "late_ms min=%.1f p50=%.1f p95=%.1f p99.5=%.1f p99.9=%.1f "
        "max=%.1f\n",
        idle_n, late.size(), busy_n, tick_ms, idle_ms, spin_us, elapsed,
        static_cast<unsigned long long>(s.stats().idle_timeouts.load()),
        static_cast<unsigned long long>(busy_frames.load()),
        late.empty() ? 0.0 : late.front(), q(0.50), q(0.95), q(0.995),
        q(0.999), late.empty() ? 0.0 : late.back());
    std::printf(" sweep_slices=%llu sweep_slice_max=%llu\n",
        static_cast<unsigned long long>(
            s.stats().sweep_slices.load(std::memory_order_relaxed)),
        static_cast<unsigned long long>(
            s.stats().sweep_slice_max.load(std::memory_order_relaxed)));
    std::fflush(stdout);

    s.stop();
    return 0;
}
