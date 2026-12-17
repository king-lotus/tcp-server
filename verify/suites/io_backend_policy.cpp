// Compile-time replacement of the I/O backend.
//
// Defines TCP_SERVER_IO_BACKEND before including the header and runs a real
// server on a recording epoll backend. Every readiness, wake and lifecycle
// call the server makes must go through that type; the default epoll backend
// is not linked into this binary's server path.
#include <sys/epoll.h>
#include <sys/eventfd.h>
#include <sys/socket.h>
#include <unistd.h>

#include <algorithm>
#include <array>
#include <atomic>
#include <cerrno>
#include <cstdio>
#include <cstring>

#define TCP_SERVER_IO_BACKEND industrial::recording_io_backend

namespace industrial {
struct io_event;

struct recording_io_backend {
    static constexpr int k_max_events = 1024;
    inline static std::atomic<uint64_t> opens{0};
    inline static std::atomic<uint64_t> closes{0};
    inline static std::atomic<uint64_t> adds{0};
    inline static std::atomic<uint64_t> mods{0};
    inline static std::atomic<uint64_t> dels{0};
    inline static std::atomic<uint64_t> waits{0};
    inline static std::atomic<uint64_t> wakes{0};
    inline static std::atomic<uint64_t> drains{0};

    recording_io_backend() noexcept = default;
    ~recording_io_backend() noexcept { close(); }
    recording_io_backend(const recording_io_backend&) = delete;
    recording_io_backend& operator=(const recording_io_backend&) = delete;

    bool open(uint64_t wake_tag) noexcept;
    void close() noexcept;
    int add(int fd, uint32_t interest, uint64_t tag) noexcept;
    int mod(int fd, uint32_t interest, uint64_t tag) noexcept;
    int del(int fd) noexcept;
    int wait(io_event* events, int capacity, int timeout_ms) noexcept;
    void wake() noexcept;
    void drain_wake() noexcept;

    int poll_fd_ = -1;
    int wake_fd_ = -1;
};
}  // namespace industrial

#include "harness.h"

#include <chrono>
#include <thread>

using namespace industrial;

namespace industrial {
static uint32_t to_epoll(uint32_t interest) noexcept {
    uint32_t out = 0;
    if (interest & io_read)  out |= EPOLLIN;
    if (interest & io_write) out |= EPOLLOUT;
    return out;
}
static uint32_t from_epoll(uint32_t events) noexcept {
    uint32_t out = 0;
    if (events & EPOLLIN)  out |= io_read;
    if (events & EPOLLOUT) out |= io_write;
    if (events & EPOLLERR) out |= io_error;
    if (events & EPOLLHUP) out |= io_hangup;
    return out;
}

bool recording_io_backend::open(uint64_t wake_tag) noexcept {
    close();
    opens.fetch_add(1, std::memory_order_relaxed);
    poll_fd_ = ::epoll_create1(EPOLL_CLOEXEC);
    if (poll_fd_ < 0) return false;
    wake_fd_ = ::eventfd(0, EFD_NONBLOCK | EFD_CLOEXEC);
    if (wake_fd_ < 0) {
        close();
        return false;
    }
    if (add(wake_fd_, io_read, wake_tag) != 0) {
        close();
        return false;
    }
    return true;
}

void recording_io_backend::close() noexcept {
    if (wake_fd_ >= 0 || poll_fd_ >= 0)
        closes.fetch_add(1, std::memory_order_relaxed);
    if (wake_fd_ >= 0) {
        ::close(wake_fd_);
        wake_fd_ = -1;
    }
    if (poll_fd_ >= 0) {
        ::close(poll_fd_);
        poll_fd_ = -1;
    }
}

int recording_io_backend::add(int fd, uint32_t interest, uint64_t tag) noexcept {
    if (poll_fd_ < 0) {
        errno = EBADF;
        return -1;
    }
    adds.fetch_add(1, std::memory_order_relaxed);
    struct epoll_event ev{};
    ev.events = to_epoll(interest);
    ev.data.u64 = tag;
    return ::epoll_ctl(poll_fd_, EPOLL_CTL_ADD, fd, &ev);
}

int recording_io_backend::mod(int fd, uint32_t interest, uint64_t tag) noexcept {
    if (poll_fd_ < 0) {
        errno = EBADF;
        return -1;
    }
    mods.fetch_add(1, std::memory_order_relaxed);
    struct epoll_event ev{};
    ev.events = to_epoll(interest);
    ev.data.u64 = tag;
    return ::epoll_ctl(poll_fd_, EPOLL_CTL_MOD, fd, &ev);
}

int recording_io_backend::del(int fd) noexcept {
    if (poll_fd_ < 0) {
        errno = EBADF;
        return -1;
    }
    dels.fetch_add(1, std::memory_order_relaxed);
    return ::epoll_ctl(poll_fd_, EPOLL_CTL_DEL, fd, nullptr);
}

int recording_io_backend::wait(io_event* events, int capacity,
                               int timeout_ms) noexcept {
    if (poll_fd_ < 0) {
        errno = EBADF;
        return -1;
    }
    waits.fetch_add(1, std::memory_order_relaxed);
    std::array<struct epoll_event, k_max_events> raw;
    const int cap = std::min(capacity, k_max_events);
    const int n = ::epoll_wait(poll_fd_, raw.data(), cap, timeout_ms);
    if (n <= 0) return n;
    for (int i = 0; i < n; ++i) {
        events[i].events = from_epoll(raw[i].events);
        events[i].tag = raw[i].data.u64;
    }
    return n;
}

void recording_io_backend::wake() noexcept {
    if (wake_fd_ < 0) return;
    wakes.fetch_add(1, std::memory_order_relaxed);
    uint64_t v = 1;
    ssize_t r = ::write(wake_fd_, &v, sizeof(v));
    (void)r;
}

void recording_io_backend::drain_wake() noexcept {
    if (wake_fd_ < 0) return;
    drains.fetch_add(1, std::memory_order_relaxed);
    uint64_t v = 0;
    ssize_t r = ::read(wake_fd_, &v, sizeof(v));
    (void)r;
}
}  // namespace industrial

int main() {
    std::puts("io_backend policy replacement");
    std::atomic<multi_reactor_server*> running{nullptr};
    multi_reactor_server::config cfg;
    cfg.port = 0;
    cfg.num_reactors = 1;
    // A tiny socket send buffer forces a large echo to park with write
    // interest armed, so interest changes go through mod().
    cfg.socket_send_buffer_bytes = 1024;
    harness::fixture f(cfg, [&](uint64_t id, const uint8_t* p, size_t n) {
        multi_reactor_server* s = running.load(std::memory_order_acquire);
        if (s != nullptr) (void)s->send_to(id, p, n);
    });
    running.store(&f.server(), std::memory_order_release);
    harness::expect(f.started(), "server starts with the recording backend");
    if (!f.started()) return harness::finish();

    harness::peer p;
    harness::expect(!!p.connect(f.port()), "peer connects");
    harness::expect(!!p.send(frame_type::PING, nullptr, 0), "PING sent");
    harness::frame out;
    harness::expect(!!p.expect_frame(&out), "PONG received");
    harness::expect(out.type == frame_type::PONG, "PONG type");
    std::vector<uint8_t> big(32 * 1024, 0xAB);
    harness::expect(!!p.send(frame_type::DATA, big.data(), big.size()),
                    "large DATA sent");
    harness::frame echo;
    harness::expect(!!p.expect_frame(&echo), "large echo received");
    harness::expect(echo.type == frame_type::DATA && echo.payload == big,
                    "large echo payload intact");

    // A send_to() from outside the owning reactor takes the queue path and
    // arms write interest through the backend, so mod() is exercised even on
    // kernels where a loopback sendmsg accepts the whole echo at once.
    const std::vector<uint64_t> ids = f.server().connection_ids();
    harness::expect(ids.size() == 1, "one live connection");
    if (ids.size() == 1) {
        harness::expect(f.server().send_to(ids[0], "\x01", 1) ==
                            send_result::ok,
                        "cross-thread send accepted");
        harness::expect(!!p.expect_frame(&out), "cross-thread frame received");
    }
    p.close();
    for (int i = 0; i < 400 && f.server().connection_count() != 0; ++i)
        std::this_thread::sleep_for(std::chrono::milliseconds(5));
    f.server().stop();

    using B = recording_io_backend;
    harness::expect(B::opens.load() >= 2, "accept and reactor each opened a backend");
    harness::expect(B::closes.load() >= 2, "both backends closed");
    harness::expect(B::adds.load() >= 3, "wake, listener and connection were added");
    harness::expect(B::mods.load() > 0, "interest changes went through the backend");
    harness::expect(B::waits.load() > 0, "both loops waited through the backend");
    harness::expect(B::wakes.load() > 0, "wakeups went through the backend");
    harness::expect(B::drains.load() > 0, "wake drains went through the backend");
    harness::expect(B::dels.load() >= 1, "connection removal went through the backend");
    return harness::finish();
}
