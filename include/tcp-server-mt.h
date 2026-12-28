// tcp-server-mt.h
// Multi-threaded reactor, whole-frame buffering, RAII, explicit close protocol
// C++17 / Linux (epoll + eventfd)
#pragma once

#ifndef __linux__
#error "requires Linux (epoll + eventfd)"
#endif

#include <sys/epoll.h>
#include <sys/eventfd.h>
#include <sys/resource.h>
#include <sys/socket.h>
#include <sys/uio.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <arpa/inet.h>
#include <netdb.h>
#include <unistd.h>
#include <fcntl.h>
#include <poll.h>
#include <cerrno>
#include <cassert>
#include <climits>

#include <atomic>
#include <algorithm>
#include <chrono>
#include <condition_variable>
#include <deque>
#include <cinttypes>
#include <cstdint>
#include <cstdio>
#include <cstring>
#include <cstdlib>
#include <exception>
#include <functional>
#include <future>
#include <map>
#include <memory>
#include <mutex>
#include <new>
#include <optional>
#include <string>
#include <thread>
#include <utility>
#include <unordered_map>
#include <unordered_set>
#include <variant>
#include <vector>
#include <array>
#include <shared_mutex>

#if defined(TCP_SERVER_ENABLE_IO_URING) && TCP_SERVER_ENABLE_IO_URING
#include <liburing.h>
#endif

namespace industrial {

// ==================== Syscall seam ====================
// The five syscalls whose failure paths used to need a live socket, a fork or
// a lowered rlimit are called through this type rather than directly. The
// eventfd wake write joins them not because it needs a failure injection, but
// because counting it is how a test proves wakeup coalescing without adding a
// production counter to every reactor. The production policy is a set of
// static inline forwarders: one direct call, no virtual, no pointer, no branch,
// no per-server state. Test builds replace the whole type before including
// this header (see verify/syscall_seam_policy.h), which lets a suite decide the
// errno and return value of any single call.
//
// Replacement is compile-time, so every translation unit in one binary must
// see the same policy -- the alias is the ODR boundary, exactly as the
// class layout is. Do not define TCP_SERVER_SYSCALL_POLICY in only some TUs.
struct default_syscall_policy {
    static ssize_t recv(int fd, void* buf, size_t len, int flags) noexcept {
        return ::recv(fd, buf, len, flags);
    }
    static ssize_t sendmsg(int fd, const struct msghdr* msg,
                           int flags) noexcept {
        return ::sendmsg(fd, msg, flags);
    }
    static int shutdown(int fd, int how) noexcept {
        return ::shutdown(fd, how);
    }
    static int epoll_ctl(int epfd, int op, int fd,
                         struct epoll_event* ev) noexcept {
        return ::epoll_ctl(epfd, op, fd, ev);
    }
    static int accept4(int fd, struct sockaddr* addr, socklen_t* len,
                       int flags) noexcept {
        return ::accept4(fd, addr, len, flags);
    }
    static ssize_t wake_write(int fd, const uint64_t* value) noexcept {
        return ::write(fd, value, sizeof(*value));
    }
};

#ifdef TCP_SERVER_SYSCALL_POLICY
using syscall_policy = TCP_SERVER_SYSCALL_POLICY;
#else
using syscall_policy = default_syscall_policy;
#endif

// ==================== I/O backend ====================
// Readiness polling and wakeups go through this compile-time policy instead of
// epoll and eventfd directly. The default backend is a concrete, non-virtual
// type: each loop owns one instance (poller fd plus wake eventfd) and calls
// inline methods, so there is no dispatch cost and no shared state. A test or
// another platform backend can replace the whole type before including this
// header by defining TCP_SERVER_IO_BACKEND; every translation unit in one
// binary must see the same backend, the same ODR rule as the syscall policy.
//
// Events carry backend-neutral readiness bits and a 64-bit tag. Reactor events
// use the connection id as tag (0 is the wake tag); the accept loop uses
// ACCEPT_LISTEN_TAG for the listener and the wake tag for its eventfd.
enum io_ready : uint32_t {
    io_read   = 1u << 0,
    io_write  = 1u << 1,
    io_error  = 1u << 2,
    io_hangup = 1u << 3,
};

struct io_event {
    uint32_t events = 0;
    uint64_t tag    = 0;
};

class epoll_io_backend {
 public:
    static constexpr int k_max_events = 1024;
    epoll_io_backend() noexcept = default;
    ~epoll_io_backend() { close(); }
    epoll_io_backend(const epoll_io_backend&) = delete;
    epoll_io_backend& operator=(const epoll_io_backend&) = delete;

    // Creates the epoll set and its wake eventfd, and registers the wake fd
    // under wake_tag. On failure nothing stays open.
    bool open(uint64_t wake_tag) noexcept {
        close();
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

    void close() noexcept {
        if (wake_fd_ >= 0) {
            ::close(wake_fd_);
            wake_fd_ = -1;
        }
        if (poll_fd_ >= 0) {
            ::close(poll_fd_);
            poll_fd_ = -1;
        }
    }

    int add(int fd, uint32_t interest, uint64_t tag) noexcept {
        if (poll_fd_ < 0) {
            errno = EBADF;
            return -1;
        }
        struct epoll_event ev{};
        ev.events = to_epoll(interest);
        ev.data.u64 = tag;
        return syscall_policy::epoll_ctl(poll_fd_, EPOLL_CTL_ADD, fd, &ev);
    }

    int mod(int fd, uint32_t interest, uint64_t tag) noexcept {
        if (poll_fd_ < 0) {
            errno = EBADF;
            return -1;
        }
        struct epoll_event ev{};
        ev.events = to_epoll(interest);
        ev.data.u64 = tag;
        return syscall_policy::epoll_ctl(poll_fd_, EPOLL_CTL_MOD, fd, &ev);
    }

    int del(int fd) noexcept {
        if (poll_fd_ < 0) {
            errno = EBADF;
            return -1;
        }
        return syscall_policy::epoll_ctl(poll_fd_, EPOLL_CTL_DEL, fd, nullptr);
    }

    int wait(io_event* events, int capacity, int timeout_ms) noexcept {
        if (poll_fd_ < 0) {
            errno = EBADF;
            return -1;
        }
        const int cap = std::min(capacity, k_max_events);
        const int n = ::epoll_wait(poll_fd_, raw_events_.data(), cap,
                                   timeout_ms);
        if (n <= 0) return n;
        for (int i = 0; i < n; ++i) {
            events[i].events = from_epoll(raw_events_[i].events);
            events[i].tag = raw_events_[i].data.u64;
        }
        return n;
    }

    void wake() noexcept {
        if (wake_fd_ < 0) return;
        uint64_t v = 1;
        ssize_t r = 0;
        do {
            r = syscall_policy::wake_write(wake_fd_, &v);
        } while (r < 0 && errno == EINTR);
    }

    void drain_wake() noexcept {
        if (wake_fd_ < 0) return;
        uint64_t v = 0;
        ssize_t r = ::read(wake_fd_, &v, sizeof(v));
        (void)r;
    }

 private:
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

    int poll_fd_ = -1;
    int wake_fd_ = -1;
    std::array<struct epoll_event, k_max_events> raw_events_;
};

#ifdef TCP_SERVER_IO_BACKEND
using io_backend = TCP_SERVER_IO_BACKEND;
#else
using io_backend = epoll_io_backend;
#endif

// ==================== Optional io_uring seam (G3) ====================
// Present in every build so type and class layout never depend on the macro.
// In an E-only build (TCP_SERVER_ENABLE_IO_URING unset or 0), the default
// ring policy
// compiles without <liburing.h> and references no io_uring_* symbol; production
// code never calls it in that mode. Methods return 0 on success or a POSITIVE
// errno on failure (liburing's negative -errno is negated inside the policy).
struct ring_cqe {
    uint64_t user_data = 0;
    int      res = 0;
    unsigned flags = 0;
};

struct default_ring_policy {
    static int open_ring(unsigned entries, unsigned flags, void** handle,
                         int* ring_fd, unsigned* sq_entries,
                         unsigned* cq_entries,
                         unsigned* features) noexcept {
        if (handle) *handle = nullptr;
        if (ring_fd) *ring_fd = -1;
        if (sq_entries) *sq_entries = 0;
        if (cq_entries) *cq_entries = 0;
        if (features) *features = 0;
#if defined(TCP_SERVER_ENABLE_IO_URING) && TCP_SERVER_ENABLE_IO_URING
        if (!handle || !ring_fd || !sq_entries || !cq_entries)
            return EINVAL;
        auto* r = new (std::nothrow) io_uring();
        if (!r) return ENOMEM;
        struct io_uring_params p{};
        p.flags = flags;
        const int ret = io_uring_queue_init_params(entries, r, &p);
        if (ret < 0) {
            delete r;
            return -ret;
        }
        *handle = r;
        *ring_fd = r->ring_fd;
        *sq_entries = r->sq.kring_entries ? *r->sq.kring_entries
                                          : p.sq_entries;
        *cq_entries = r->cq.kring_entries ? *r->cq.kring_entries
                                          : p.cq_entries;
        if (features) *features = p.features;
        return 0;
#else
        (void)entries;
        (void)flags;
        return ENOSYS;
#endif
    }

    static void close_ring(void* handle) noexcept {
#if defined(TCP_SERVER_ENABLE_IO_URING) && TCP_SERVER_ENABLE_IO_URING
        if (!handle) return;
        auto* r = static_cast<io_uring*>(handle);
        io_uring_queue_exit(r);
        delete r;
#else
        (void)handle;
#endif
    }

    static int probe_opcodes(void* handle, bool* sendmsg_ok, bool* recv_ok,
                             bool* cancel_ok) noexcept {
        if (sendmsg_ok) *sendmsg_ok = false;
        if (recv_ok) *recv_ok = false;
        if (cancel_ok) *cancel_ok = false;
#if defined(TCP_SERVER_ENABLE_IO_URING) && TCP_SERVER_ENABLE_IO_URING
        if (!handle || !sendmsg_ok || !recv_ok || !cancel_ok) return EINVAL;
        auto* r = static_cast<io_uring*>(handle);
        struct io_uring_probe* p = io_uring_get_probe_ring(r);
        if (!p) return errno != 0 ? errno : EIO;
        *sendmsg_ok = io_uring_opcode_supported(p, IORING_OP_SENDMSG) != 0;
        *recv_ok = io_uring_opcode_supported(p, IORING_OP_RECV) != 0;
        *cancel_ok =
            io_uring_opcode_supported(p, IORING_OP_ASYNC_CANCEL) != 0;
        io_uring_free_probe(p);
        // Probe runs on a ring with zero user SQEs outstanding. Some liburing
        // builds leave probe CQEs on the CQ after unregister/free; bounded
        // drain of those leftovers keeps the CQ clean before pre-check.
        for (int pass = 0; pass < 8; ++pass) {
            struct io_uring_cqe* cqes[32];
            const unsigned n = io_uring_peek_batch_cqe(r, cqes, 32);
            if (n == 0) break;
            for (unsigned i = 0; i < n; ++i) io_uring_cqe_seen(r, cqes[i]);
        }
        return 0;
#else
        (void)handle;
        return ENOSYS;
#endif
    }

    static int create_eventfd() noexcept {
#if defined(TCP_SERVER_ENABLE_IO_URING) && TCP_SERVER_ENABLE_IO_URING
        return ::eventfd(0, EFD_NONBLOCK | EFD_CLOEXEC);
#else
        errno = ENOSYS;
        return -1;
#endif
    }

    static int register_cq_eventfd(void* handle, int efd) noexcept {
#if defined(TCP_SERVER_ENABLE_IO_URING) && TCP_SERVER_ENABLE_IO_URING
        if (!handle) return EINVAL;
        const int ret = io_uring_register_eventfd(
            static_cast<io_uring*>(handle), efd);
        return ret < 0 ? -ret : 0;
#else
        (void)handle;
        (void)efd;
        return ENOSYS;
#endif
    }

    static void unregister_cq_eventfd(void* handle) noexcept {
#if defined(TCP_SERVER_ENABLE_IO_URING) && TCP_SERVER_ENABLE_IO_URING
        if (!handle) return;
        (void)io_uring_unregister_eventfd(static_cast<io_uring*>(handle));
#else
        (void)handle;
#endif
    }

    static void* get_sqe(void* handle) noexcept {
#if defined(TCP_SERVER_ENABLE_IO_URING) && TCP_SERVER_ENABLE_IO_URING
        if (!handle) return nullptr;
        return static_cast<void*>(
            io_uring_get_sqe(static_cast<io_uring*>(handle)));
#else
        (void)handle;
        return nullptr;
#endif
    }

    static void prep_sendmsg(void* sqe, int fd, const struct msghdr* msg,
                             int flags, uint64_t user_data) noexcept {
#if defined(TCP_SERVER_ENABLE_IO_URING) && TCP_SERVER_ENABLE_IO_URING
        if (!sqe || !msg) return;
        auto* s = static_cast<io_uring_sqe*>(sqe);
        io_uring_prep_sendmsg(s, fd, msg, static_cast<unsigned>(flags));
        s->user_data = user_data;
#else
        (void)sqe;
        (void)fd;
        (void)msg;
        (void)flags;
        (void)user_data;
#endif
    }

    static void prep_recv(void* sqe, int fd, void* buf, size_t len,
                          uint64_t user_data) noexcept {
#if defined(TCP_SERVER_ENABLE_IO_URING) && TCP_SERVER_ENABLE_IO_URING
        if (!sqe) return;
        auto* s = static_cast<io_uring_sqe*>(sqe);
        io_uring_prep_recv(s, fd, buf, len, 0);
        s->user_data = user_data;
#else
        (void)sqe;
        (void)fd;
        (void)buf;
        (void)len;
        (void)user_data;
#endif
    }

    static void prep_cancel(void* sqe, uint64_t target_user_data,
                            uint64_t cancel_user_data) noexcept {
#if defined(TCP_SERVER_ENABLE_IO_URING) && TCP_SERVER_ENABLE_IO_URING
        if (!sqe) return;
        auto* s = static_cast<io_uring_sqe*>(sqe);
        // liburing 2.1 has io_uring_prep_cancel, not io_uring_prep_cancel64.
        io_uring_prep_cancel(s, reinterpret_cast<void*>(target_user_data), 0);
        s->user_data = cancel_user_data;
#else
        (void)sqe;
        (void)target_user_data;
        (void)cancel_user_data;
#endif
    }

    static int submit(void* handle, unsigned* submitted) noexcept {
        if (submitted) *submitted = 0;
#if defined(TCP_SERVER_ENABLE_IO_URING) && TCP_SERVER_ENABLE_IO_URING
        if (!handle || !submitted) return EINVAL;
        const int ret = io_uring_submit(static_cast<io_uring*>(handle));
        if (ret < 0) return -ret;
        *submitted = static_cast<unsigned>(ret);
        return 0;
#else
        (void)handle;
        return ENOSYS;
#endif
    }

    static unsigned reap(void* handle, ring_cqe* out,
                         unsigned max_count) noexcept {
#if defined(TCP_SERVER_ENABLE_IO_URING) && TCP_SERVER_ENABLE_IO_URING
        if (!handle || !out || max_count == 0) return 0;
        auto* r = static_cast<io_uring*>(handle);
        struct io_uring_cqe* cqes[64];
        const unsigned cap = max_count < 64 ? max_count : 64;
        const unsigned n = io_uring_peek_batch_cqe(r, cqes, cap);
        for (unsigned i = 0; i < n; ++i) {
            out[i].user_data = cqes[i]->user_data;
            out[i].res = cqes[i]->res;
            out[i].flags = cqes[i]->flags;
            io_uring_cqe_seen(r, cqes[i]);
        }
        return n;
#else
        (void)handle;
        (void)out;
        (void)max_count;
        return 0;
#endif
    }
};

#ifdef TCP_SERVER_RING_POLICY
using ring_policy = TCP_SERVER_RING_POLICY;
#else
using ring_policy = default_ring_policy;
#endif

struct ring_status {
    std::string  requested = "epoll";
    std::string  effective = "E";
    bool         ring_active = false;
    std::string  reason;
    std::string  stage = "none";
    int          raw_errno = 0;
    int          failed_owner = -1;
    unsigned     features = 0;
    unsigned     sq_entries = 0;
    unsigned     cq_entries = 0;
    std::string  liburing_version = "none";
    uint64_t     unexpected_cqes = 0;
    uint64_t     live_rings = 0;
    uint64_t     live_cq_eventfds = 0;
    uint64_t     total_ring_opens = 0;
    uint64_t     total_ring_closes = 0;
    // G4 business T counters. Per-run totals: reset to 0 on every start(),
    // then incremented by owner threads via note_business_tx_stats().
    uint64_t     business_tx_submitted = 0;
    uint64_t     business_tx_cqes = 0;
    uint64_t     business_cancel_submitted = 0;
    uint64_t     business_cancel_cqes = 0;
    // G5 business RX counters (same per-run reset rules as business_tx_*).
    uint64_t     business_rx_submitted = 0;
    uint64_t     business_rx_cqes = 0;
    uint64_t     business_rx_cancel_submitted = 0;
    uint64_t     business_rx_cancel_cqes = 0;
};

namespace detail {
// Per-owner pre-check report carried from owner threads to start() across
// the startup barrier. Declared unconditionally (ODR class layout rule).
struct ring_precheck_result {
    bool ok = false;
    bool reported = false;
    bool unprovable = false;
    std::string stage = "none";
    int raw_errno = 0;
    unsigned features = 0;
    unsigned sq_entries = 0;
    unsigned cq_entries = 0;
};
}  // namespace detail

// ==================== Frame protocol ====================
constexpr uint16_t FRAME_MAGIC       = 0xEB90;
constexpr size_t   FRAME_HEADER_SIZE = 8;
#ifdef TCP_SERVER_MAX_FRAME_PAYLOAD
constexpr uint32_t MAX_FRAME_PAYLOAD = TCP_SERVER_MAX_FRAME_PAYLOAD;
#else
constexpr uint32_t MAX_FRAME_PAYLOAD = 64 * 1024;
#endif
// The largest frame that can appear on the wire: one header plus the maximum
// payload. Buffers that must hold any legal frame are sized from this rather
// than from a rounded number that happens to be close.
constexpr size_t   MAX_FRAME_SIZE = FRAME_HEADER_SIZE + MAX_FRAME_PAYLOAD;

// Event tags. A reactor's wake eventfd uses REACTOR_WAKE_TAG; connection ids
// start at 1 (next_conn_id_), so 0 can never name a connection. Events carry
// the id rather than the fd, which is what makes a stale event unable to alias
// a connection that recycled the descriptor number. The accept loop has its
// own backend and uses ACCEPT_LISTEN_TAG for the listener.
constexpr uint64_t REACTOR_WAKE_TAG = 0;
constexpr uint64_t ACCEPT_LISTEN_TAG = 1;
// Separate tag for the ring CQ eventfd. Skipped by the connection id allocator
// alongside REACTOR_WAKE_TAG so it can never name a connection.
constexpr uint64_t REACTOR_CQ_TAG = ~uint64_t{0};

enum class frame_type : uint16_t {
    DATA = 0x0001,
    PING = 0x0002,
    PONG = 0x0003,
};

inline int64_t now_ms() noexcept {
    return std::chrono::duration_cast<std::chrono::milliseconds>(
               std::chrono::steady_clock::now().time_since_epoch())
        .count();
}

// The header is eight bytes written big-endian, and from here on only this one
// place writes it: keeping two copies of the same byte orderings around is how
// they drift apart.
inline void write_frame_header(uint8_t* out, frame_type type,
                               size_t len) noexcept {
    const uint16_t t = static_cast<uint16_t>(type);
    out[0] = (FRAME_MAGIC >> 8) & 0xFF;
    out[1] =  FRAME_MAGIC       & 0xFF;
    out[2] = (t >> 8) & 0xFF;
    out[3] =  t       & 0xFF;
    out[4] = (len >> 24) & 0xFF;
    out[5] = (len >> 16) & 0xFF;
    out[6] = (len >>  8) & 0xFF;
    out[7] =  len        & 0xFF;
}

// The eight header bytes are the only part of a frame whose meaning has to be
// decided before the payload arrives. Decoding them is a pure function: same
// bytes and same policy flag, same answer, no I/O, no counters, no allocation.
// sub_reactor::parse_frames maps the result onto stats and close reasons; a
// fuzz target can call this directly on arbitrary bytes without a socket, a
// reactor, or a live connection.
//
// The order of the checks is part of the protocol. A bad magic rejects first;
// an unknown type is decided before the length, because a foreign header's
// length field is not ours to interpret and waiting for its payload would let
// the peer hold a connection and a full frame of buffer until the assembly
// deadline. Only then is the length checked against MAX_FRAME_PAYLOAD.
enum class header_status : uint8_t {
    need_more,        // fewer than FRAME_HEADER_SIZE bytes were supplied
    ok,               // a complete, acceptable header
    bad_magic,        // the first two bytes are not FRAME_MAGIC
    unknown_type,     // type outside {DATA, PING, PONG} and not allowed
    frame_too_large,  // declared payload exceeds MAX_FRAME_PAYLOAD
};

struct decoded_header {
    header_status status = header_status::need_more;
    // Both fields carry a value only when status == ok. On every error path
    // they are zero/DATA so a caller cannot accidentally act on a length that
    // was never validated.
    frame_type type = frame_type::DATA;
    uint32_t   len  = 0;
};

// `n` is the number of readable bytes, and may be smaller than the header:
// that is need_more, not an error. `p` is not read in that case, so a fuzz
// target may pass nullptr with n == 0. When allow_unknown_types is set, an
// unrecognised type is reported as DATA -- the same delivery the reactor gave
// it before this function existed.
inline decoded_header decode_header(const uint8_t* p, size_t n,
                                    bool allow_unknown_types) noexcept {
    if (n < FRAME_HEADER_SIZE) return {};
    const uint16_t magic = (static_cast<uint16_t>(p[0]) << 8) | p[1];
    if (magic != FRAME_MAGIC) {
        return {header_status::bad_magic, frame_type::DATA, 0};
    }
    const uint16_t raw_type = (static_cast<uint16_t>(p[2]) << 8) | p[3];
    const bool known_type =
        raw_type == static_cast<uint16_t>(frame_type::DATA) ||
        raw_type == static_cast<uint16_t>(frame_type::PING) ||
        raw_type == static_cast<uint16_t>(frame_type::PONG);
    if (!known_type && !allow_unknown_types) {
        return {header_status::unknown_type, frame_type::DATA, 0};
    }
    // Normalise an allowed unknown type to DATA: that is how the reactor has
    // always delivered it, and it keeps status == ok's type field restricted
    // to the three values the dispatch code knows about.
    frame_type type = frame_type::DATA;
    if (raw_type == static_cast<uint16_t>(frame_type::PING)) {
        type = frame_type::PING;
    } else if (raw_type == static_cast<uint16_t>(frame_type::PONG)) {
        type = frame_type::PONG;
    }
    const uint32_t len = (static_cast<uint32_t>(p[4]) << 24)
                       | (static_cast<uint32_t>(p[5]) << 16)
                       | (static_cast<uint32_t>(p[6]) <<  8)
                       |  static_cast<uint32_t>(p[7]);
    if (len > MAX_FRAME_PAYLOAD) {
        return {header_status::frame_too_large, frame_type::DATA, 0};
    }
    return {header_status::ok, type, len};
}

inline const std::array<uint8_t, FRAME_HEADER_SIZE>& pong_frame() noexcept {
    static const std::array<uint8_t, FRAME_HEADER_SIZE> k_pong = [] {
        std::array<uint8_t, FRAME_HEADER_SIZE> v{};
        write_frame_header(v.data(), frame_type::PONG, 0);
        return v;
    }();
    return k_pong;
}

inline void encode_frame_into(uint8_t* out, frame_type type,
                            const void* payload, size_t len) noexcept {
    // A non-null payload is assumed when len > 0. len <= MAX_FRAME_PAYLOAD is
    // enforced by send_to, but this is an inline public entry point and nothing
    // here would complain about a caller who did not check: it would just write
    // a length the far side cannot honour.
    assert(len <= MAX_FRAME_PAYLOAD);
    write_frame_header(out, type, len);
    if (len > 0 && payload) std::memcpy(out + FRAME_HEADER_SIZE, payload, len);
}

// ==================== RAII fd ====================
struct fd_guard {
    int fd = -1;
    fd_guard() noexcept = default;
    explicit fd_guard(int f) noexcept : fd(f) {}
    fd_guard(fd_guard&& o) noexcept : fd(o.fd) { o.fd = -1; }
    fd_guard& operator=(fd_guard&& o) noexcept {
        if (this != &o) {
            reset(); fd = o.fd; o.fd = -1;
        }
        return *this;
    }
    fd_guard(const fd_guard&) = delete;
    fd_guard& operator=(const fd_guard&) = delete;
    ~fd_guard() { reset(); }
    void reset(int f = -1) noexcept {
        if (fd >= 0) {
            ::close(fd);
        }
        fd = f;
    }
    int  release() noexcept { int f = fd; fd = -1; return f; }
    explicit operator bool() const noexcept { return fd >= 0; }
};

// Per-reactor counters and watchdog state: many readers (reactor_stats() and
// the accept thread) and, for most fields, one writer -- the reactor. The two
// watchdog fields are the exception: the accept thread writes those, because
// the whole point is to observe a reactor that has stopped running. Every field
// is atomic. One cache line each: the counters are touched once per loop
// iteration by their reactor, and adjacent reactors must not share the line.
// The traffic counters are cumulative since construction, like server_stats;
// only the per-run fields are reset by start().
struct alignas(64) reactor_slot {
    std::atomic<uint64_t> frames_recv{0};
    std::atomic<uint64_t> frames_sent{0};
    std::atomic<uint64_t> bytes_recv{0};
    std::atomic<uint64_t> bytes_sent{0};
    std::atomic<size_t>   connections{0};
    // Free slots in this reactor's two slab buffer pools. Published once per
    // loop iteration; after the chunks drain this settles at or below the pool
    // keep limit (256 per size), while partially live chunks can hold more.
    std::atomic<size_t>   pool_free_rbuf{0};
    std::atomic<size_t>   pool_free_wbuf{0};
    std::atomic<int64_t>  last_progress_ms{0};
    std::atomic<bool>     dead{false};
    // A reactor that is alive but has stopped completing loop iterations: the
    // accept thread's watchdog raised this, and pick_reactor() stops handing it
    // new connections. Distinct from `dead`, which is a reactor that will not
    // come back at all; a stalled one still owns its connections and still
    // accepts queued work for them, so it is skipped, not torn down.
    //
    // Set by the watchdog, which samples at least every min(500 ms, timeout/2).
    // It clears on hysteresis -- one healthy sample is not enough, because a
    // reactor that oscillates around the timeout would otherwise be re-admitted
    // and dropped again on every sample -- or when on_reactor_failed() sets the
    // stronger `dead` state and withdraws this one. See
    // check_reactor_stalls().
    std::atomic<bool>     stalled{false};
    // When `stalled` was raised, for the recovery dwell. Only meaningful while
    // `stalled` is true.
    std::atomic<int64_t>  stalled_at_ms{0};
};

// ==================== Ring buffer ====================
class ring_buffer {
 public:
    ring_buffer() noexcept = default;
    explicit ring_buffer(size_t cap) { init(cap); }

    // May throw bad_alloc; the caller chooses the policy (once per connection,
    // at setup).
    // A connection is default-constructed and initialised a few lines later,
    // so for a short while cap_ really is 0. advance() below subtracts cap_
    // from a sum that is already within [0, 2*cap_); a zero cap_ would make
    // that sum meaningless, so init() rejects it and the few methods that can
    // run before it either guard cap_ == 0 or return early on an empty ring.
    void init(size_t cap) {
        // resizing over live data would drop it silently
        assert(empty());
        assert(cap > 0);
        // Allocate into a temporary first, so a bad_alloc leaves the object
        // exactly as it was. The storage is deliberately uninitialised
        // (no parentheses): a vector::resize zero-filled it, committing every
        // page at accept for a connection that may stay idle. Only bytes below
        // size_ are ever read, and commit()/write() are the only ways size_
        // grows.
        std::unique_ptr<uint8_t[]> fresh(new uint8_t[cap]);
        buf_.swap(fresh);
        cap_  = cap;
        head_ = 0;
        size_ = 0;
    }

    // Takes ownership of already-allocated storage from a buffer_pool. The
    // caller guarantees p holds at least cap bytes and the ring is empty.
    // detach() is the mirror: the pool takes the block back and this ring
    // becomes uninitialised again. Attached storage belongs to the pool's slab,
    // so the owner must detach() before destroying the ring (connection's
    // destructor does); standalone init() storage is still deleted normally.
    void attach(uint8_t* p, size_t cap) noexcept {
        buf_.reset(p);
        cap_  = cap;
        head_ = 0;
        size_ = 0;
    }
    uint8_t* detach() noexcept {
        uint8_t* p = buf_.release();
        cap_ = head_ = size_ = 0;
        return p;
    }

    size_t capacity()  const noexcept { return cap_; }
    size_t readable()  const noexcept { return size_; }
    size_t writable()  const noexcept { return cap_ - size_; }
    bool   empty()     const noexcept { return size_ == 0; }
    bool   full()      const noexcept { return size_ == cap_; }

    // Writes what fits and returns how much landed. A caller that wants a whole
    // frame written checks writable() >= n itself.
    size_t write(const uint8_t* p, size_t n) noexcept {
        if (cap_ == 0) return 0;   // uninitialised: see init()
        size_t w = std::min(n, writable());
        if (w == 0) return 0;
        size_t tail  = write_tail();
        size_t first = std::min(w, cap_ - tail);
        std::memcpy(buf_.get() + tail, p, first);
        if (w > first) std::memcpy(buf_.get(), p + first, w - first);
        size_ += w;
        return w;
    }

    size_t peek(uint8_t* p, size_t n) const noexcept {
        size_t r = std::min(n, size_);
        if (r == 0) return 0;
        size_t first = std::min(r, cap_ - head_);
        std::memcpy(p, buf_.get() + head_, first);
        if (r > first) std::memcpy(p + first, buf_.get(), r - first);
        return r;
    }

    // Same as peek, but starting `skip` bytes into the readable region. The
    // send path uses it to read a frame header that is not at the head.
    size_t peek_at(size_t skip, uint8_t* p, size_t n) const noexcept {
        if (skip >= size_) return 0;
        size_t r = std::min(n, size_ - skip);
        // A zero-length request is not a request to touch p: callers may pass
        // an empty vector's data(), which can be null, and memcpy(p, ..., 0)
        // with a null pointer is undefined even though it copies nothing.
        if (r == 0) return 0;
        size_t at = advance(skip);
        size_t first = std::min(r, cap_ - at);
        std::memcpy(p, buf_.get() + at, first);
        if (r > first) std::memcpy(p + first, buf_.get(), r - first);
        return r;
    }

    // Room at the write end, for a caller that fills the buffer in place
    // instead of copying through a stack buffer first. Only the contiguous part
    // is offered; a ring that has wrapped has a second piece at buf_[0].
    uint8_t* write_ptr() noexcept {
        if (cap_ == 0) return nullptr;
        return buf_.get() + write_tail();
    }
    size_t write_span() const noexcept {
        if (cap_ == 0) return 0;
        const size_t tail = write_tail();
        return std::min(cap_ - size_, cap_ - tail);
    }
    // Marks n bytes written through write_ptr(). Clamped to the span that was
    // offered, not to writable(): bytes past the end of the ring were never
    // written contiguously, and claiming them readable would expose stale data.
    void commit(size_t n) noexcept { size_ += std::min(n, write_span()); }

    void consume(size_t n) noexcept {
        size_t r = std::min(n, size_);
        if (r == 0) return;    // also covers the uninitialised cap_ == 0 case
        head_ = advance(r);
        size_ -= r;
    }

    struct spans_view {
        const uint8_t* p1 = nullptr; size_t n1 = 0;
        const uint8_t* p2 = nullptr; size_t n2 = 0;
        int count = 0;
    };
    spans_view spans() const noexcept {
        spans_view s;
        if (size_ == 0) return s;
        size_t first = std::min(size_, cap_ - head_);
        s.p1 = buf_.get() + head_;
        s.n1 = first;
        if (size_ > first) {
            s.p2 = buf_.get(); s.n2 = size_ - first; s.count = 2;
        }
        else s.count = 1;
        return s;
    }

    void clear() noexcept { head_ = 0; size_ = 0; }

 private:
    // Wrap head_ + n into [0, cap_) without a division. Precondition:
    // head_ < cap_, n <= cap_, so the sum is below 2*cap_ and one conditional
    // subtraction is enough. initialised ring only: callers with a possible
    // cap_ == 0 check it before arriving here.
    size_t advance(size_t n) const noexcept {
        const size_t pos = head_ + n;
        return pos >= cap_ ? pos - cap_ : pos;
    }

    // Offset of the write end. Defined as 0 for the uninitialised ring; every
    // public method checks cap_ == 0 before it gets here.
    size_t write_tail() const noexcept {
        return cap_ == 0 ? 0 : advance(size_);
    }

    std::unique_ptr<uint8_t[]> buf_;
    size_t cap_  = 0;
    size_t head_ = 0;
    size_t size_ = 0;
};

// ==================== Buffer pool ====================
// One pool per reactor per buffer size. All connections on a reactor use the
// same two capacities, so no size classes are needed. Storage is carved from
// ~1 MiB, 64-byte-aligned chunks into fixed-size slots; free stacks and chunk
// links live out of band, so no metadata is ever written into slot pages. The
// pool is mutex-protected because the last shared_ptr to a connection can be
// released on a caller thread, not only the owner reactor; the lock is taken
// only at accept and teardown, never on the read/write path.
//
// Retention: a released slot goes back to its chunk. When a chunk has no live
// slots and the pool holds more than keep slots, the whole chunk is returned
// to the allocator, so a burst's peak memory is not pinned forever. keep is a
// slot budget rounded down to whole chunks; 0 means one whole chunk. That
// bounds retention by chunk size instead of pinning 256 slots of a 64KB
// buffer. free_count() reports slots still held and can transiently exceed
// keep while chunks with live slots have holes.
class buffer_pool {
 public:
    buffer_pool() noexcept = default;
    ~buffer_pool() { clear(); }
    buffer_pool(const buffer_pool&) = delete;
    buffer_pool& operator=(const buffer_pool&) = delete;

    void init(size_t cap, size_t keep = 0) noexcept {
        std::lock_guard<std::mutex> lk(mu_);
        release_all_locked();
        // 64-byte stride keeps adjacent connections off each other's cache
        // lines; a buffer larger than the target gets one slot per chunk.
        const size_t max_slot = static_cast<size_t>(-1) - (kSlotAlign - 1);
        slot_stride_ = cap > max_slot
            ? cap
            : (cap + kSlotAlign - 1) & ~(kSlotAlign - 1);
        if (slot_stride_ == 0) slot_stride_ = kSlotAlign;
        size_t slots = kChunkTarget / slot_stride_;
        if (slots == 0) slots = 1;
        if (slots > UINT32_MAX) slots = UINT32_MAX;
        slots_per_chunk_ = slots;
        chunk_bytes_ = slots_per_chunk_ * slot_stride_;
        keep_ = keep == 0 ? slots_per_chunk_ : keep;
    }

    uint8_t* acquire() {
        std::lock_guard<std::mutex> lk(mu_);
        if (!partial_) add_chunk_locked();  // may throw; caller handles it
        slab_chunk* ch = partial_;
        uint32_t idx = 0;
        if (ch->free_n > 0) {
            idx = ch->free_idx[--ch->free_n];
        } else {
            idx = ch->next_new++;
        }
        if (ch->free_n == 0 && ch->next_new == ch->slots)
            unlink_partial(ch);
        free_count_.fetch_sub(1, std::memory_order_relaxed);
        return ch->base + static_cast<size_t>(idx) * slot_stride_;
    }

    void release(uint8_t* p) noexcept {
        if (!p) return;
        std::lock_guard<std::mutex> lk(mu_);
        auto it = chunks_.upper_bound(reinterpret_cast<uintptr_t>(p));
        if (it == chunks_.begin()) return;  // acquire() is the only source
        --it;
        slab_chunk* ch = it->second;
        const uintptr_t off =
            reinterpret_cast<uintptr_t>(p) -
            reinterpret_cast<uintptr_t>(ch->base);
        if (off >= chunk_bytes_) return;
        const uintptr_t idx = off / slot_stride_;
        if (idx * slot_stride_ != off) return;
        if (ch->free_n >= ch->slots) return;  // defensive double-release guard
        if (ch->free_n == 0 && ch->next_new == ch->slots)
            link_partial(ch);
        ch->free_idx[ch->free_n++] = static_cast<uint32_t>(idx);
        free_count_.fetch_add(1, std::memory_order_relaxed);
        // No live slot left in this chunk: reclaim it once the pool already
        // has its keep quota, so a closed burst does not pin its chunks.
        if (ch->free_n == ch->next_new &&
            free_count_.load(std::memory_order_relaxed) > keep_) {
            free_chunk(ch);
        }
    }

    void clear() noexcept {
        std::lock_guard<std::mutex> lk(mu_);
        release_all_locked();
    }

    size_t free_count() const noexcept {
        return free_count_.load(std::memory_order_relaxed);
    }

    // Quarantine-only escape: remove the slab chunk containing p from the
    // pool WITHOUT freeing its pages, so neither pool.clear() nor a future
    // release() can free or hand out storage the kernel may still reference.
    // Intentionally leaks that one chunk for process lifetime.
    void leak_chunk_containing(const void* p) noexcept {
        if (!p) return;
        std::lock_guard<std::mutex> lk(mu_);
        auto it = chunks_.upper_bound(reinterpret_cast<uintptr_t>(p));
        if (it == chunks_.begin()) return;
        --it;
        slab_chunk* ch = it->second;
        const uintptr_t off = reinterpret_cast<uintptr_t>(p) -
                              reinterpret_cast<uintptr_t>(ch->base);
        if (off >= chunk_bytes_) return;
        unlink_partial(ch);
        chunks_.erase(it);
        free_count_.fetch_sub(ch->free_n, std::memory_order_relaxed);
        (void)ch;  // Intentionally never freed.
    }

 private:
    static constexpr size_t kSlotAlign = 64;
    static constexpr size_t kChunkTarget = 1u << 20;

    struct slab_chunk {
        uint8_t*    base = nullptr;
        uint32_t*   free_idx = nullptr;  // returned slot indices, out of band
        uint32_t    slots = 0;
        uint32_t    next_new = 0;        // slots [0, next_new) were issued
        uint32_t    free_n = 0;          // entries currently in free_idx
        slab_chunk* prev = nullptr;
        slab_chunk* next = nullptr;
    };

    void link_partial(slab_chunk* ch) noexcept {
        ch->prev = nullptr;
        ch->next = partial_;
        if (partial_) partial_->prev = ch;
        partial_ = ch;
    }

    void unlink_partial(slab_chunk* ch) noexcept {
        if (ch->prev) ch->prev->next = ch->next;
        else partial_ = ch->next;
        if (ch->next) ch->next->prev = ch->prev;
        ch->prev = ch->next = nullptr;
    }

    // Slot storage stays uninitialised (no touch on accept): a connection
    // reads only bytes it wrote after attach(), like the old new[] blocks.
    void add_chunk_locked() {
        const uint32_t slots = static_cast<uint32_t>(slots_per_chunk_);
        uint8_t* base = static_cast<uint8_t*>(
            std::aligned_alloc(kSlotAlign, chunk_bytes_));
        if (!base) throw std::bad_alloc();
        std::unique_ptr<uint32_t[]> free_idx;
        std::unique_ptr<slab_chunk> ch;
        try {
            free_idx.reset(new uint32_t[slots]);
            ch.reset(new slab_chunk());
            ch->base = base;
            ch->free_idx = free_idx.get();
            ch->slots = slots;
            chunks_.emplace(reinterpret_cast<uintptr_t>(base), ch.get());
        } catch (...) {
            std::free(base);
            throw;
        }
        free_idx.release();
        slab_chunk* fresh = ch.release();
        link_partial(fresh);
        free_count_.fetch_add(slots, std::memory_order_relaxed);
    }

    void free_chunk(slab_chunk* ch) noexcept {
        unlink_partial(ch);
        chunks_.erase(reinterpret_cast<uintptr_t>(ch->base));
        free_count_.fetch_sub(ch->slots, std::memory_order_relaxed);
        std::free(ch->base);
        delete[] ch->free_idx;
        delete ch;
    }

    void release_all_locked() noexcept {
        for (auto& kv : chunks_) {
            std::free(kv.second->base);
            delete[] kv.second->free_idx;
            delete kv.second;
        }
        chunks_.clear();
        partial_ = nullptr;
        free_count_.store(0, std::memory_order_relaxed);
    }

    std::mutex                       mu_;
    std::map<uintptr_t, slab_chunk*> chunks_;
    slab_chunk*                      partial_ = nullptr;
    std::atomic<size_t>              free_count_{0};
    size_t                           keep_ = 1;
    size_t                           slot_stride_ = kSlotAlign;
    size_t                           slots_per_chunk_ =
        kChunkTarget / kSlotAlign;
    size_t                           chunk_bytes_ = kChunkTarget;
};

// ==================== Latency histograms (opt-in) ====================
// A fixed 12-bucket power-of-two histogram. Readers may sample while workers
// add; there is no allocation and no floating point on the hot path.
class latency_histogram {
 public:
    static constexpr size_t kBuckets = 12;

    // 0 -> bucket 0, 1 -> bucket 1, [2^(b-1), 2^b) -> bucket b for b=2..10,
    // and >= 1024 us -> bucket 11.
    void add(uint64_t us) noexcept {
        size_t b = 0;
        if (us > 0) {
            b = 1;
            while (b < kBuckets - 1 && us >= (uint64_t{1} << b)) {
                ++b;
            }
        }
        buckets_[b].fetch_add(1, std::memory_order_relaxed);
        samples_.fetch_add(1, std::memory_order_relaxed);
    }

    uint64_t samples() const noexcept {
        return samples_.load(std::memory_order_relaxed);
    }

    uint64_t bucket(size_t i) const noexcept {
        if (i >= kBuckets) return 0;
        return buckets_[i].load(std::memory_order_relaxed);
    }

    void reset() noexcept {
        for (size_t i = 0; i < kBuckets; ++i) {
            buckets_[i].store(0, std::memory_order_relaxed);
        }
        samples_.store(0, std::memory_order_relaxed);
    }

 private:
    std::array<std::atomic<uint64_t>, kBuckets> buckets_{};
    std::atomic<uint64_t> samples_{0};
};

// All three sample points need the same conversion and the same lower clamp;
// keeping it in one place stops the histograms disagreeing at zero.
inline uint64_t elapsed_us(std::chrono::steady_clock::time_point from,
                           std::chrono::steady_clock::time_point to) noexcept {
    const int64_t us = std::chrono::duration_cast<std::chrono::microseconds>(
                           to - from).count();
    return us > 0 ? static_cast<uint64_t>(us) : 0;
}

inline uint64_t overdue_us(std::chrono::steady_clock::time_point from,
                           std::chrono::steady_clock::time_point to,
                           uint64_t expected_us) noexcept {
    const uint64_t us = elapsed_us(from, to);
    return us > expected_us ? us - expected_us : 0;
}

namespace detail {
// One scoped sample: the destructor records on every exit path, including an
// exception, and a null histogram is inert without even a clock read.
class latency_sample {
 public:
    explicit latency_sample(latency_histogram* h) noexcept
        : h_(h), from_(h ? std::chrono::steady_clock::now()
                         : std::chrono::steady_clock::time_point{}) {}

    latency_sample(latency_histogram* h,
                   std::chrono::steady_clock::time_point from,
                   uint64_t expected_us = 0) noexcept
        : h_(h), from_(from), expected_us_(expected_us) {}

    ~latency_sample() noexcept {
        if (h_ == nullptr) return;
        const auto now = std::chrono::steady_clock::now();
        const uint64_t us = expected_us_ == 0
                                ? elapsed_us(from_, now)
                                : overdue_us(from_, now, expected_us_);
        h_->add(us);
    }

    latency_sample(const latency_sample&) = delete;
    latency_sample& operator=(const latency_sample&) = delete;

    void dismiss() noexcept { h_ = nullptr; }

 private:
    latency_histogram* h_ = nullptr;
    std::chrono::steady_clock::time_point from_{};
    uint64_t expected_us_ = 0;
};
}  // namespace detail

// ==================== Statistics ====================
struct server_stats {
    // Connections fully registered with a reactor: in both maps, counted by
    // connection_count(), sendable. Counted only after registration succeeds,
    // so accepted minus closed is the live set.
    std::atomic<uint64_t> accepted{0};
    // Sockets turned away. Wider than "the admission ceiling was reached": an
    // epoll_ctl or map-insert failure, an on_connection_opened() that declines
    // the connection, and an allocation failure in the new-connection task land
    // here too, each beside its own counter. Read it as "a client did not get
    // in", not as a capacity gauge.
    std::atomic<uint64_t> rejected{0};
    // Rejections with a narrower cause than `rejected`, counted beside it:
    // the global buffer budget had no room, or the peer's address already had
    // max_connections_per_ip live connections.
    std::atomic<uint64_t> buffer_budget_rejections{0};
    std::atomic<uint64_t> ip_rejections{0};
    // Buffer bytes reserved by admitted connections (queued and live). Gauge,
    // like pending_tasks_depth; admission is bounded by it when
    // max_total_buffer_bytes is set.
    std::atomic<size_t> buffer_bytes{0};
    // Every connection that left, drained and FINed or aborted alike.
    std::atomic<uint64_t> closed{0};
    // Counted when a frame is parsed and consumed. A frame rejected from its
    // header -- bad magic, over-length, unknown type -- is counted in its
    // rejection counter instead and never reaches this one. Reactors batch the
    // count in a local line-aligned tally and publish it once per loop
    // iteration (and once on loop exit), so it is exact at idle and can lag one
    // iteration while traffic flows.
    alignas(64) std::atomic<uint64_t> frames_recv{0};
    // Counted when a frame's last byte reaches the kernel
    // (drain_wbuf_to_socket), the same point as bytes_sent. Counted on entering
    // wbuf instead, frames an abort threw away would sit in the total forever
    // with nowhere to deduct them -- in one measured abort the counter claimed
    // 511 frames while 48 had actually reached the peer. Reactors batch it in a
    // local line-aligned tally and publish it once per loop iteration (and once
    // on loop exit), so it is exact at idle and can lag one iteration while
    // traffic flows.
    alignas(64) std::atomic<uint64_t> frames_sent{0};
    // Batched the same way: each reactor accumulates locally and publishes once
    // per loop iteration.
    alignas(64) std::atomic<uint64_t> bytes_recv{0};
    alignas(64) std::atomic<uint64_t> bytes_sent{0};
    // Refused submissions. Mostly frames refused for exceeding
    // max_pending_bytes or because a reactor queue is full, but enqueue()
    // cannot tell task types apart, so control tasks (new connection, close,
    // continuation) refused by the same queues land here too.
    alignas(64) std::atomic<uint64_t> queue_drops{0};
    // bytes accepted but never sent: a frame dropped whole (capacity reject,
    // or arriving after the close began), or output still buffered when the
    // connection was torn down.
    std::atomic<uint64_t> bytes_dropped{0};
    // forced disconnects (RST), not a graceful close
    std::atomic<uint64_t> aborted{0};
    // PING frames dropped because a close was already in progress: the peer
    // gets the orderly FIN, not a PONG.
    std::atomic<uint64_t> frames_dropped_on_close{0};
    // The stream could not be framed: a bad magic or an over-length frame. The
    // remedy is the same for both, which is why they share a counter -- look at
    // the link, not at the peer's protocol version.
    std::atomic<uint64_t> parse_errors{0};
    // A header with a valid magic carried a type outside {DATA, PING, PONG}
    // while allow_unknown_frame_types was false, and the connection was closed
    // from that header, before the declared payload arrived. Kept apart from
    // parse_errors on purpose: the stream was intact and the peer's protocol
    // version was not, so the operator looks in a different place.
    std::atomic<uint64_t> unknown_frame_types{0};
    std::atomic<uint64_t> idle_timeouts{0};
    // Deadline-sweep slices run, and the most connections any one slice
    // visited. The second is a work-division figure, not a stall bound: with
    // slicing active it sits at the per-slice cap however many connections
    // there are, but a slice also performs the closes it selected, so a
    // near-cap reading says nothing about how late a deadline fired. A value
    // near the connection count means the tick had no slots to divide the
    // cycle in (e.g. tick_ms=1), or the per-slice raise hit its cap.
    std::atomic<uint64_t> sweep_slices{0};
    std::atomic<uint64_t> sweep_slice_max{0};
    // A partial frame did not complete within frame_assembly_timeout_ms. Unlike
    // idle_timeouts, this fires while bytes are still arriving.
    std::atomic<uint64_t> frame_assembly_timeouts{0};
    std::atomic<uint64_t> epoll_ctl_errors{0};
    // A reactor thread crashed or exited abnormally. The reactor is
    // quarantined -- it takes no new connections and its connections are
    // reset -- and the server keeps serving while at least one other reactor
    // is alive. The count that makes the pool empty is fatal.
    std::atomic<uint64_t> reactor_failures{0};
    // The accept thread failed at runtime: epoll_wait returned an error or the
    // accept loop threw. Unlike a reactor failure this is always fatal:
    // nothing else accepts connections, so fail() stops the server. A
    // descriptor-setup failure at start is reported by start() and is not
    // counted here. Kept out of reactor_failures so an operator comparing that
    // counter with reactor_stats() does not go looking for a dead reactor that
    // never existed.
    std::atomic<uint64_t> accept_thread_failures{0};
    // The accept thread's watchdog observed a live reactor whose last
    // completed loop iteration is older than reactor_stall_timeout_ms. One
    // increment per episode, not per sample: the stall is counted when it is
    // entered, and the episode ends when the reactor has made progress for a
    // full window again. A stall never stops the server; what it does change
    // is routing (see reactor_stall_skips).
    std::atomic<uint64_t> reactor_stalls{0};
    // A new connection that would have been handed to a stalled reactor was
    // handed to a live one instead. Counted once per connection, not once per
    // reactor passed over. Zero whenever the watchdog is off (timeout 0), and
    // it stays zero when every reactor is stalled: the fallback in
    // pick_reactor() then accepts the bad hand-off rather than refusing the
    // connection.
    std::atomic<uint64_t> reactor_stall_skips{0};
    // accept4 failed for want of a file descriptor. The one accept failure
    // predictable at startup, and therefore the one that has to be countable:
    // without it the only symptom is that it stopped accepting connections and
    // never said a word about it.
    std::atomic<uint64_t> accept_errors{0};
    // accept4 failed with EMFILE and the reserved descriptor was spent on the
    // connection the kernel was holding, so the peer gets a reset now rather
    // than waiting in the backlog for a slot that may never come. Counted
    // separately from accept_errors: that one says "accept failed", this one
    // says "a client was turned away".
    std::atomic<uint64_t> fd_exhausted_drops{0};
    // accept4 failed with ENFILE: the system-wide descriptor table is full.
    // Closing one's own spare cannot help there, so it keeps the backoff and
    // its own counter -- the remedy is on the machine, not in this process.
    std::atomic<uint64_t> fd_exhausted_system{0};
    // Slow-path task counters. The owner-thread send_to() fast path does not
    // queue, so it does not touch either.
    alignas(64) std::atomic<uint64_t> pending_tasks_total{0};
    alignas(64) std::atomic<uint64_t> pending_tasks_depth{0};  // queue gauge
    // recv returned 0 (peer's FIN). Under level-triggered readiness (the
    // epoll backend) a peer that has half-closed makes wait hand back the
    // same io_read every time, so this doubles as a probe for whether the
    // reactor is spinning on one FIN:
    // across a parked drain it should barely move.
    std::atomic<uint64_t> eof_reads{0};
    // close_connection() sent, then refused either by a full queue or by a
    // reactor/server that has stopped accepting. A full queue is recoverable:
    // close_wanted hands the request to do_tick's sweep, which closes the
    // connection within one tick. A lifecycle refusal returns false and is
    // closed by shutdown cleanup instead. The counter remains because a
    // refused hand-off is still a queue-pressure signal, and it is observable
    // where a delayed close is not.
    std::atomic<uint64_t> close_requests_dropped{0};
    // Read-side backpressure engaged: pending output crossed the high
    // watermark and io_read was dropped. Counts transitions, not bytes.
    std::atomic<uint64_t> read_pauses{0};
    // sendmsg returned EPIPE: the peer sent RST, so this socket will never take
    // another byte. Reaching it takes a narrow window. A RST that is already
    // pending turns the next event into io_hangup/io_error, which loop()
    // handles before it looks at io_write; and once our own FIN is out, the
    // fin_sent guards in handle_write and park_close return before the drain
    // is tried.
    // So this is expected to stay at 0. The counter exists to keep that
    // expectation checkable: one increment means one of those guards has a hole
    // and the write path needs another look.
    std::atomic<uint64_t> epipe_writes{0};
    // Close callbacks dropped: the connection was torn down completely, but the
    // allocation that was to notify the application failed. Expected to stay 0
    // (nothing but bad_alloc reaches it), and it exists because losing a
    // notification has to be readable -- otherwise the only symptom is a peer
    // watching the connection vanish with its callback never invoked and no
    // counter moving at all.
    std::atomic<uint64_t> close_callbacks_dropped{0};
    // A close-side callback (conn_state_handler(false) or close_handler)
    // threw. It used to reach std::terminate because the flush is noexcept;
    // now the exception is contained and counted, so one application bug
    // cannot take every connection down with it.
    std::atomic<uint64_t> callback_exceptions{0};
    // A handler installer (set_message_handler, set_conn_state_handler,
    // set_close_handler) was called while the server was not fully stopped, or
    // the install itself failed, and the handler was left as it was. Handlers
    // are read by every worker, so replacing one while they run is a data race
    // on a std::function, not a reconfiguration. The
    // counter exists because the failure is otherwise silent in the one way
    // that matters: the application swaps a handler, gets nothing back from the
    // call if it ignores the result, and never learns why the old one is still
    // the one running.
    std::atomic<uint64_t> handler_installs_refused{0};
    // Opt-in latency histograms. Each stays empty (no samples) unless the
    // config::latency_histograms flag is on for this run.
    alignas(64) latency_histogram loop_lag_us;
    alignas(64) latency_histogram handler_duration_us;
    alignas(64) latency_histogram queue_wait_us;
};

// ==================== Send results ====================
enum class send_result : int {
    ok = 0,            // accepted: queued, or already in wbuf
    not_connected,     // no such connection
    closed,            // server stopped, or this connection closing/closed
    too_large,         // len > MAX_FRAME_PAYLOAD
    overloaded,        // max_pending_bytes, queue full, or copy failed
    invalid_argument,  // len > 0 with a null data
};

class multi_reactor_server;
class sub_reactor;

// Live connection count per numeric peer address. The accept thread is the
// only acquirer, but release runs wherever teardown does, so the count is
// mutex-protected. Entries are erased at zero: a table that only ever grew
// would itself be the denial of service it exists to prevent.
struct ip_admission {
    std::mutex mutex;
    std::unordered_map<std::string, size_t> counts;

    bool try_acquire(const std::string& key, int cap) noexcept {
        try {
            std::lock_guard<std::mutex> lk(mutex);
            size_t& n = counts[key];
            if (n >= static_cast<size_t>(cap)) return false;
            ++n;
            return true;
        } catch (...) {
            // Could not allocate the entry: refuse rather than terminate. The
            // rejection is counted by the accept loop.
            return false;
        }
    }
    void release(const std::string& key) noexcept {
        try {
            std::lock_guard<std::mutex> lk(mutex);
            auto it = counts.find(key);
            if (it == counts.end()) return;
            if (--it->second == 0) counts.erase(it);
        } catch (...) {
        }
    }
};

// One reservation follows a socket from the accept queue through connection
// lifetime. It is move-only and lives inline in the handoff task and then the
// connection, so admission costs no heap allocation; every failure/discard path
// releases through reset() or the destructor, exactly once.
// The RMWs are relaxed, same policy as every other gauge: RMW cannot lose an
// update, nothing non-atomic is published through the count, and the accept
// loop's cap check is advisory by nature (the load races the reservation by
// definition). The ++/-- operator forms would quietly mean seq_cst.
struct admission_ticket {
    std::atomic<size_t>* count = nullptr;
    std::atomic<size_t>* bytes = nullptr;
    size_t               reserved = 0;
    std::shared_ptr<ip_admission> ip_table;
    std::string          ip_key;
    bool                 ip_held = false;

    admission_ticket() noexcept = default;
    // May allocate (the key copy); the caller is the accept loop's try block.
    admission_ticket(std::atomic<size_t>& value,
                     std::atomic<size_t>& byte_gauge,
                     size_t byte_reservation,
                     std::shared_ptr<ip_admission> table = {},
                     std::string key = {})
        : count(&value), bytes(&byte_gauge), reserved(byte_reservation),
          ip_table(std::move(table)), ip_key(std::move(key)) {
        count->fetch_add(1, std::memory_order_relaxed);
        bytes->fetch_add(reserved, std::memory_order_relaxed);
    }
    // Takes the per-IP slot, if one is configured. Called after construction;
    // false means the cap is reached and no slot was taken.
    bool acquire_ip(int cap) noexcept {
        if (ip_held) return true;
        if (!ip_table || cap <= 0) return true;
        ip_held = ip_table->try_acquire(ip_key, cap);
        return ip_held;
    }
    admission_ticket(const admission_ticket&) = delete;
    admission_ticket& operator=(const admission_ticket&) = delete;
    admission_ticket(admission_ticket&& o) noexcept
        : count(o.count), bytes(o.bytes), reserved(o.reserved),
          ip_table(std::move(o.ip_table)), ip_key(std::move(o.ip_key)),
          ip_held(o.ip_held) {
        o.count = nullptr;
        o.bytes = nullptr;
        o.reserved = 0;
        o.ip_held = false;
    }
    admission_ticket& operator=(admission_ticket&& o) noexcept {
        if (this != &o) {
            reset();
            count = o.count;
            bytes = o.bytes;
            reserved = o.reserved;
            ip_table = std::move(o.ip_table);
            ip_key = std::move(o.ip_key);
            ip_held = o.ip_held;
            o.count = nullptr;
            o.bytes = nullptr;
            o.reserved = 0;
            o.ip_held = false;
        }
        return *this;
    }
    void reset() noexcept {
        if (count) {
            count->fetch_sub(1, std::memory_order_relaxed);
            count = nullptr;
        }
        if (bytes) {
            bytes->fetch_sub(reserved, std::memory_order_relaxed);
            bytes = nullptr;
        }
        if (ip_table && ip_held) ip_table->release(ip_key);
        reserved = 0;
        ip_held = false;
        ip_table.reset();
        ip_key.clear();
    }
    ~admission_ticket() { reset(); }
};

// How far a drain got. These used to be 0 / 1 / -1 with two different outcomes
// sharing the 0: the while-loop ending because wbuf was empty, and EPIPE. The
// first means every queued byte reached the kernel and the caller should go on
// to whatever comes next; the second means not one more byte will ever leave,
// and treating them alike is what put the connection's fate in the hands of
// `wbuf.empty()` at each call site -- a fact none of them said out loud.
enum class drain_outcome {
    drained,   // wbuf is empty: everything owed has reached the kernel
    stalled,   // fair-share budget spent, or EAGAIN: io_write will resume it
    dead,      // EPIPE: this socket's write direction is finished, permanently
    error,     // any other failure: fatal
};

// What the close FSM tells the reactor to do next. The FSM decides, the reactor
// performs the effect and feeds the result back as the next event.
enum class close_action {
    none,
    drain_input,        // serve buffered input (run handle_read)
    drain_wbuf,         // move wbuf into the kernel
    drain_complete,     // wbuf drained empty: the close decision is next
    send_fin,           // shutdown(SHUT_WR)
    defer_drain_input,  // queue one more input-serving round
    defer_park,         // queue one park round (replies land first)
    defer_peer_closed,  // queue one peer-closed round
    close_graceful,     // teardown, orderly
    close_abort,        // teardown, RST
};

// ==================== Connection state machine ====================
//
// One state machine owns everything that decides what a connection may do
// next. Its state is one value of conn_state_id: a closed enum of the 77 legal
// combinations of
//
//   phase  open -> draining -> closing -> fin_sent -> closed
//          open:     normal operation.
//          draining: a close was requested (close_connection, stop_gracefully)
//                    and buffered input is still being served; submissions are
//                    still accepted, because the replies are what the close
//                    exists to deliver.
//          closing:  parked. Submissions are refused, wbuf is being drained,
//                    the FIN waits for it.
//          fin_sent: our FIN is out; waiting for the peer's FIN or the linger.
//          closed:   torn down. Terminal; every flag is normalised.
//          open and draining may go straight to closing (idle timeout, and a
//          close that has nothing left to serve); any phase may go to closed.
//   read   active | paused | eof.
//          paused is read-side backpressure (io_read dropped); eof is the
//          peer's FIN. A close resumes a paused connection as part of entering
//          draining or closing, which is why the machine does it rather than
//          the caller.
//   write  io_write wanted or not.
//   round  whether a serving round is on the stack, and which side owns the
//          one queue round a close or a peer FIN may spend waiting for replies
//          to land (none | close | peer_closed).
//
// A combination the rules forbid has no enumerator, so it cannot be named, let
// alone reached: there is no invariant to check because there is nothing to
// violate. (The rules are listed beside the enum.) What a state carries beyond
// which state it is -- a stamp, a budget -- is a payload of conn_state, absent
// from the states that cannot have it.
//
// The transition function is generated: (state, event, guard) -> (next state,
// close_action, effects). tools/conn_fsm_spec.h holds the rules,
// tools/gen_conn_fsm.cpp derives the table from them and emits the function,
// the exhaustive test cases and docs/conn-fsm.md together, so none of the
// three can drift. conn_sm applies a cell and its payload effects; conn_machine
// owns one connection's state and its cross-thread channel.
//
// Threading: only the owning reactor mutates the state. The phase is mirrored
// into an atomic on every transition, which is the only part other threads
// read (send_to, close_connection); close_requests/close_wanted are the
// cross-thread request channel into the machine and are atomics of their own.
//
// The machine decides and the reactor performs: events return a close_action
// (and, where entering a phase implies resuming reads, a read_resume for the
// reactor to apply), and the reactor feeds the outcome back as the next event.
//
// Events and their preconditions (asserted; "none" means any state):
//   on_pause, on_resume, on_eof, on_set_write, on_graceful, on_request,
//   on_round_end, on_closed ........ none (each guards itself)
//   on_round_begin ................. reads not paused (on_request resumed them)
//   on_input_drained, _defer_failed  a close was requested (budget measured)
//   on_peer_fin .................... read == eof
//   on_fin_sent .................... phase == closing
enum class conn_phase : uint8_t {
    open = 0, draining, closing, fin_sent, closed
};
// Published phases are compared by order (refuses_sends): keep it meaningful.
static_assert(static_cast<int>(conn_phase::open) <
              static_cast<int>(conn_phase::draining) &&
              static_cast<int>(conn_phase::draining) <
              static_cast<int>(conn_phase::closing) &&
              static_cast<int>(conn_phase::closing) <
              static_cast<int>(conn_phase::fin_sent) &&
              static_cast<int>(conn_phase::fin_sent) <
              static_cast<int>(conn_phase::closed),
              "conn_phase order is relied on");

enum class read_mode : uint8_t { active = 0, paused, eof };

// One queue round may be spent waiting for replies to land; the kind says which
// side owns the round (see drain_input_then_close / finish_peer_closed).
enum class close_round : uint8_t { none = 0, close, peer_closed };

// What the machine needs to know about the connection's buffers to decide.
// Passed in rather than reached for, which is what keeps the transitions pure.
struct conn_facts {
    bool   wbuf_empty = true;
    bool   rbuf_empty = true;
    size_t rbuf_readable = 0;
    size_t pending = 0;     // pending_bytes: reserved, not yet in the kernel
};

// An implied resume of reads, for the reactor to apply (a backend MOD, the
// frame-assembly deadline shift, the continuation). resumed == false means the
// connection was not paused and there is nothing to apply.
struct read_resume {
    bool    resumed = false;
    int64_t paused_for_ms = 0;
};

struct close_step {
    close_action action = close_action::none;
    read_resume  resume;
};

#ifdef INDUSTRIAL_CONN_FSM_VOCABULARY_ONLY
// Defined only by tools/: the generator needs the vocabulary above (the enums
// and the small structs the table is stated in) to build, and it must be able
// to build before the generated region below exists -- it is what writes it.
}  // namespace industrial
#else
// ===== BEGIN GENERATED (tools/gen_conn_fsm.cpp; do not edit by hand) =====
// Source of truth: tools/conn_fsm_spec.h (the rules) -> tools/gen_conn_fsm.cpp
// (this text, verify/suites/conn_fsm_cases.inc, docs/conn-fsm.md).
// Regenerate; do not edit.
//
// A state is one value of conn_state_id: a closed enum of the 77 legal
// combinations of (phase, read, in_round, round, write_armed). A combination
// the five rules forbid has no enumerator, so it cannot be named, let alone
// reached. The rules, from the 180 combinations of the five axes:
//   - round == close needs phase != open;
//   - round == peer_closed needs read == eof;
//   - read == paused needs phase open/draining and no serving round;
//   - closed has no write interest, no serving round and no pause;
//   - a serving round needs phase != open.
// Per phase: open 8, draining 24, closing 20, fin_sent 20, closed 5.
//
// <phase>_<read:act|pau|eof>[_<flags>]; flags in this order:
//   R serving round on the stack, C round=close, P round=peer_closed,
//   W write interest armed.
// Ids are ordered by (phase, read, in_round, round, write).
enum class conn_state_id : uint8_t {
    // open (8)
    open_act = 0,
    open_act_W = 1,
    open_pau = 2,
    open_pau_W = 3,
    open_eof = 4,
    open_eof_W = 5,
    open_eof_P = 6,
    open_eof_PW = 7,
    // draining (24)
    draining_act = 8,
    draining_act_W = 9,
    draining_act_C = 10,
    draining_act_CW = 11,
    draining_act_R = 12,
    draining_act_RW = 13,
    draining_act_RC = 14,
    draining_act_RCW = 15,
    draining_pau = 16,
    draining_pau_W = 17,
    draining_pau_C = 18,
    draining_pau_CW = 19,
    draining_eof = 20,
    draining_eof_W = 21,
    draining_eof_C = 22,
    draining_eof_CW = 23,
    draining_eof_P = 24,
    draining_eof_PW = 25,
    draining_eof_R = 26,
    draining_eof_RW = 27,
    draining_eof_RC = 28,
    draining_eof_RCW = 29,
    draining_eof_RP = 30,
    draining_eof_RPW = 31,
    // closing (20)
    closing_act = 32,
    closing_act_W = 33,
    closing_act_C = 34,
    closing_act_CW = 35,
    closing_act_R = 36,
    closing_act_RW = 37,
    closing_act_RC = 38,
    closing_act_RCW = 39,
    closing_eof = 40,
    closing_eof_W = 41,
    closing_eof_C = 42,
    closing_eof_CW = 43,
    closing_eof_P = 44,
    closing_eof_PW = 45,
    closing_eof_R = 46,
    closing_eof_RW = 47,
    closing_eof_RC = 48,
    closing_eof_RCW = 49,
    closing_eof_RP = 50,
    closing_eof_RPW = 51,
    // fin_sent (20)
    fin_sent_act = 52,
    fin_sent_act_W = 53,
    fin_sent_act_C = 54,
    fin_sent_act_CW = 55,
    fin_sent_act_R = 56,
    fin_sent_act_RW = 57,
    fin_sent_act_RC = 58,
    fin_sent_act_RCW = 59,
    fin_sent_eof = 60,
    fin_sent_eof_W = 61,
    fin_sent_eof_C = 62,
    fin_sent_eof_CW = 63,
    fin_sent_eof_P = 64,
    fin_sent_eof_PW = 65,
    fin_sent_eof_R = 66,
    fin_sent_eof_RW = 67,
    fin_sent_eof_RC = 68,
    fin_sent_eof_RCW = 69,
    fin_sent_eof_RP = 70,
    fin_sent_eof_RPW = 71,
    // closed (5)
    closed_act = 72,
    closed_act_C = 73,
    closed_eof = 74,
    closed_eof_C = 75,
    closed_eof_P = 76,
};
inline constexpr int k_conn_state_count = 77;

constexpr conn_phase phase_of(conn_state_id s) noexcept {
    using S = conn_state_id;
    switch (s) {
    case S::draining_act: case S::draining_act_W: case S::draining_act_C:
    case S::draining_act_CW: case S::draining_act_R: case S::draining_act_RW:
    case S::draining_act_RC: case S::draining_act_RCW: case S::draining_pau:
    case S::draining_pau_W: case S::draining_pau_C: case S::draining_pau_CW:
    case S::draining_eof: case S::draining_eof_W: case S::draining_eof_C:
    case S::draining_eof_CW: case S::draining_eof_P: case S::draining_eof_PW:
    case S::draining_eof_R: case S::draining_eof_RW: case S::draining_eof_RC:
    case S::draining_eof_RCW: case S::draining_eof_RP:
    case S::draining_eof_RPW:
        return conn_phase::draining;
    case S::closing_act: case S::closing_act_W: case S::closing_act_C:
    case S::closing_act_CW: case S::closing_act_R: case S::closing_act_RW:
    case S::closing_act_RC: case S::closing_act_RCW: case S::closing_eof:
    case S::closing_eof_W: case S::closing_eof_C: case S::closing_eof_CW:
    case S::closing_eof_P: case S::closing_eof_PW: case S::closing_eof_R:
    case S::closing_eof_RW: case S::closing_eof_RC: case S::closing_eof_RCW:
    case S::closing_eof_RP: case S::closing_eof_RPW:
        return conn_phase::closing;
    case S::fin_sent_act: case S::fin_sent_act_W: case S::fin_sent_act_C:
    case S::fin_sent_act_CW: case S::fin_sent_act_R: case S::fin_sent_act_RW:
    case S::fin_sent_act_RC: case S::fin_sent_act_RCW: case S::fin_sent_eof:
    case S::fin_sent_eof_W: case S::fin_sent_eof_C: case S::fin_sent_eof_CW:
    case S::fin_sent_eof_P: case S::fin_sent_eof_PW: case S::fin_sent_eof_R:
    case S::fin_sent_eof_RW: case S::fin_sent_eof_RC: case S::fin_sent_eof_RCW:
    case S::fin_sent_eof_RP: case S::fin_sent_eof_RPW:
        return conn_phase::fin_sent;
    case S::closed_act: case S::closed_act_C: case S::closed_eof:
    case S::closed_eof_C: case S::closed_eof_P:
        return conn_phase::closed;
    default: break;
    }
    return conn_phase::open;
}

constexpr read_mode read_of(conn_state_id s) noexcept {
    using S = conn_state_id;
    switch (s) {
    case S::open_pau: case S::open_pau_W: case S::draining_pau:
    case S::draining_pau_W: case S::draining_pau_C: case S::draining_pau_CW:
        return read_mode::paused;
    case S::open_eof: case S::open_eof_W: case S::open_eof_P:
    case S::open_eof_PW: case S::draining_eof: case S::draining_eof_W:
    case S::draining_eof_C: case S::draining_eof_CW: case S::draining_eof_P:
    case S::draining_eof_PW: case S::draining_eof_R: case S::draining_eof_RW:
    case S::draining_eof_RC: case S::draining_eof_RCW: case S::draining_eof_RP:
    case S::draining_eof_RPW: case S::closing_eof: case S::closing_eof_W:
    case S::closing_eof_C: case S::closing_eof_CW: case S::closing_eof_P:
    case S::closing_eof_PW: case S::closing_eof_R: case S::closing_eof_RW:
    case S::closing_eof_RC: case S::closing_eof_RCW: case S::closing_eof_RP:
    case S::closing_eof_RPW: case S::fin_sent_eof: case S::fin_sent_eof_W:
    case S::fin_sent_eof_C: case S::fin_sent_eof_CW: case S::fin_sent_eof_P:
    case S::fin_sent_eof_PW: case S::fin_sent_eof_R: case S::fin_sent_eof_RW:
    case S::fin_sent_eof_RC: case S::fin_sent_eof_RCW: case S::fin_sent_eof_RP:
    case S::fin_sent_eof_RPW: case S::closed_eof: case S::closed_eof_C:
    case S::closed_eof_P:
        return read_mode::eof;
    default: break;
    }
    return read_mode::active;
}

constexpr close_round round_of(conn_state_id s) noexcept {
    using S = conn_state_id;
    switch (s) {
    case S::draining_act_C: case S::draining_act_CW: case S::draining_act_RC:
    case S::draining_act_RCW: case S::draining_pau_C: case S::draining_pau_CW:
    case S::draining_eof_C: case S::draining_eof_CW: case S::draining_eof_RC:
    case S::draining_eof_RCW: case S::closing_act_C: case S::closing_act_CW:
    case S::closing_act_RC: case S::closing_act_RCW: case S::closing_eof_C:
    case S::closing_eof_CW: case S::closing_eof_RC: case S::closing_eof_RCW:
    case S::fin_sent_act_C: case S::fin_sent_act_CW: case S::fin_sent_act_RC:
    case S::fin_sent_act_RCW: case S::fin_sent_eof_C: case S::fin_sent_eof_CW:
    case S::fin_sent_eof_RC: case S::fin_sent_eof_RCW: case S::closed_act_C:
    case S::closed_eof_C:
        return close_round::close;
    case S::open_eof_P: case S::open_eof_PW: case S::draining_eof_P:
    case S::draining_eof_PW: case S::draining_eof_RP: case S::draining_eof_RPW:
    case S::closing_eof_P: case S::closing_eof_PW: case S::closing_eof_RP:
    case S::closing_eof_RPW: case S::fin_sent_eof_P: case S::fin_sent_eof_PW:
    case S::fin_sent_eof_RP: case S::fin_sent_eof_RPW: case S::closed_eof_P:
        return close_round::peer_closed;
    default: break;
    }
    return close_round::none;
}

constexpr bool write_armed_of(conn_state_id s) noexcept {
    using S = conn_state_id;
    switch (s) {
    case S::open_act_W: case S::open_pau_W: case S::open_eof_W:
    case S::open_eof_PW: case S::draining_act_W: case S::draining_act_CW:
    case S::draining_act_RW: case S::draining_act_RCW: case S::draining_pau_W:
    case S::draining_pau_CW: case S::draining_eof_W: case S::draining_eof_CW:
    case S::draining_eof_PW: case S::draining_eof_RW: case S::draining_eof_RCW:
    case S::draining_eof_RPW: case S::closing_act_W: case S::closing_act_CW:
    case S::closing_act_RW: case S::closing_act_RCW: case S::closing_eof_W:
    case S::closing_eof_CW: case S::closing_eof_PW: case S::closing_eof_RW:
    case S::closing_eof_RCW: case S::closing_eof_RPW: case S::fin_sent_act_W:
    case S::fin_sent_act_CW: case S::fin_sent_act_RW: case S::fin_sent_act_RCW:
    case S::fin_sent_eof_W: case S::fin_sent_eof_CW: case S::fin_sent_eof_PW:
    case S::fin_sent_eof_RW: case S::fin_sent_eof_RCW:
    case S::fin_sent_eof_RPW:
        return true;
    default: break;
    }
    return false;
}

constexpr bool in_round_of(conn_state_id s) noexcept {
    using S = conn_state_id;
    switch (s) {
    case S::draining_act_R: case S::draining_act_RW: case S::draining_act_RC:
    case S::draining_act_RCW: case S::draining_eof_R: case S::draining_eof_RW:
    case S::draining_eof_RC: case S::draining_eof_RCW: case S::draining_eof_RP:
    case S::draining_eof_RPW: case S::closing_act_R: case S::closing_act_RW:
    case S::closing_act_RC: case S::closing_act_RCW: case S::closing_eof_R:
    case S::closing_eof_RW: case S::closing_eof_RC: case S::closing_eof_RCW:
    case S::closing_eof_RP: case S::closing_eof_RPW: case S::fin_sent_act_R:
    case S::fin_sent_act_RW: case S::fin_sent_act_RC: case S::fin_sent_act_RCW:
    case S::fin_sent_eof_R: case S::fin_sent_eof_RW: case S::fin_sent_eof_RC:
    case S::fin_sent_eof_RCW: case S::fin_sent_eof_RP:
    case S::fin_sent_eof_RPW:
        return true;
    default: break;
    }
    return false;
}

constexpr const char* name_of(conn_state_id s) noexcept {
    switch (s) {
    case conn_state_id::open_act: return "open_act";
    case conn_state_id::open_act_W: return "open_act_W";
    case conn_state_id::open_pau: return "open_pau";
    case conn_state_id::open_pau_W: return "open_pau_W";
    case conn_state_id::open_eof: return "open_eof";
    case conn_state_id::open_eof_W: return "open_eof_W";
    case conn_state_id::open_eof_P: return "open_eof_P";
    case conn_state_id::open_eof_PW: return "open_eof_PW";
    case conn_state_id::draining_act: return "draining_act";
    case conn_state_id::draining_act_W: return "draining_act_W";
    case conn_state_id::draining_act_C: return "draining_act_C";
    case conn_state_id::draining_act_CW: return "draining_act_CW";
    case conn_state_id::draining_act_R: return "draining_act_R";
    case conn_state_id::draining_act_RW: return "draining_act_RW";
    case conn_state_id::draining_act_RC: return "draining_act_RC";
    case conn_state_id::draining_act_RCW: return "draining_act_RCW";
    case conn_state_id::draining_pau: return "draining_pau";
    case conn_state_id::draining_pau_W: return "draining_pau_W";
    case conn_state_id::draining_pau_C: return "draining_pau_C";
    case conn_state_id::draining_pau_CW: return "draining_pau_CW";
    case conn_state_id::draining_eof: return "draining_eof";
    case conn_state_id::draining_eof_W: return "draining_eof_W";
    case conn_state_id::draining_eof_C: return "draining_eof_C";
    case conn_state_id::draining_eof_CW: return "draining_eof_CW";
    case conn_state_id::draining_eof_P: return "draining_eof_P";
    case conn_state_id::draining_eof_PW: return "draining_eof_PW";
    case conn_state_id::draining_eof_R: return "draining_eof_R";
    case conn_state_id::draining_eof_RW: return "draining_eof_RW";
    case conn_state_id::draining_eof_RC: return "draining_eof_RC";
    case conn_state_id::draining_eof_RCW: return "draining_eof_RCW";
    case conn_state_id::draining_eof_RP: return "draining_eof_RP";
    case conn_state_id::draining_eof_RPW: return "draining_eof_RPW";
    case conn_state_id::closing_act: return "closing_act";
    case conn_state_id::closing_act_W: return "closing_act_W";
    case conn_state_id::closing_act_C: return "closing_act_C";
    case conn_state_id::closing_act_CW: return "closing_act_CW";
    case conn_state_id::closing_act_R: return "closing_act_R";
    case conn_state_id::closing_act_RW: return "closing_act_RW";
    case conn_state_id::closing_act_RC: return "closing_act_RC";
    case conn_state_id::closing_act_RCW: return "closing_act_RCW";
    case conn_state_id::closing_eof: return "closing_eof";
    case conn_state_id::closing_eof_W: return "closing_eof_W";
    case conn_state_id::closing_eof_C: return "closing_eof_C";
    case conn_state_id::closing_eof_CW: return "closing_eof_CW";
    case conn_state_id::closing_eof_P: return "closing_eof_P";
    case conn_state_id::closing_eof_PW: return "closing_eof_PW";
    case conn_state_id::closing_eof_R: return "closing_eof_R";
    case conn_state_id::closing_eof_RW: return "closing_eof_RW";
    case conn_state_id::closing_eof_RC: return "closing_eof_RC";
    case conn_state_id::closing_eof_RCW: return "closing_eof_RCW";
    case conn_state_id::closing_eof_RP: return "closing_eof_RP";
    case conn_state_id::closing_eof_RPW: return "closing_eof_RPW";
    case conn_state_id::fin_sent_act: return "fin_sent_act";
    case conn_state_id::fin_sent_act_W: return "fin_sent_act_W";
    case conn_state_id::fin_sent_act_C: return "fin_sent_act_C";
    case conn_state_id::fin_sent_act_CW: return "fin_sent_act_CW";
    case conn_state_id::fin_sent_act_R: return "fin_sent_act_R";
    case conn_state_id::fin_sent_act_RW: return "fin_sent_act_RW";
    case conn_state_id::fin_sent_act_RC: return "fin_sent_act_RC";
    case conn_state_id::fin_sent_act_RCW: return "fin_sent_act_RCW";
    case conn_state_id::fin_sent_eof: return "fin_sent_eof";
    case conn_state_id::fin_sent_eof_W: return "fin_sent_eof_W";
    case conn_state_id::fin_sent_eof_C: return "fin_sent_eof_C";
    case conn_state_id::fin_sent_eof_CW: return "fin_sent_eof_CW";
    case conn_state_id::fin_sent_eof_P: return "fin_sent_eof_P";
    case conn_state_id::fin_sent_eof_PW: return "fin_sent_eof_PW";
    case conn_state_id::fin_sent_eof_R: return "fin_sent_eof_R";
    case conn_state_id::fin_sent_eof_RW: return "fin_sent_eof_RW";
    case conn_state_id::fin_sent_eof_RC: return "fin_sent_eof_RC";
    case conn_state_id::fin_sent_eof_RCW: return "fin_sent_eof_RCW";
    case conn_state_id::fin_sent_eof_RP: return "fin_sent_eof_RP";
    case conn_state_id::fin_sent_eof_RPW: return "fin_sent_eof_RPW";
    case conn_state_id::closed_act: return "closed_act";
    case conn_state_id::closed_act_C: return "closed_act_C";
    case conn_state_id::closed_eof: return "closed_eof";
    case conn_state_id::closed_eof_C: return "closed_eof_C";
    case conn_state_id::closed_eof_P: return "closed_eof_P";
    }
    return "?";
}

// Events. Each is a function of the state and, where the decision reads the
// connection's buffers, of one guard.
enum class conn_event : uint8_t {
    pause,
    resume,
    eof,
    write_on,
    write_off,
    graceful,
    request,
    round_begin,
    round_end,
    input_drained,
    input_defer_failed,
    peer_fin,
    fin_sent,
    closed,
};

// The facts an event branches on, reduced to the classes its decision
// distinguishes. The reduction is lossless (the generator checks the oracle
// against it over every combination of the facts).
//   input_drained (a serving round finished):
//     more       served > 0, rbuf still holds input, budget left
//     served     served > 0 otherwise
//     idle_owed  served == 0, replies are owed (pending > 0)
//     idle_clear served == 0, nothing owed
//   peer_fin (the peer's FIN, wbuf permitting):
//     wbuf_busy  wbuf holds bytes: not our turn yet
//     owed       wbuf empty, replies still reserved
//     clear      wbuf empty, nothing owed
enum class guard : uint8_t {
    none,
    more, served, idle_owed, idle_clear,
    wbuf_busy, owed, clear,
};

inline constexpr guard input_guard(bool served, bool rbuf_nonempty,
                                   bool budget_left, bool pending) noexcept {
    if (served) {
        const bool more = rbuf_nonempty && budget_left;
        return more ? guard::more : guard::served;
    }
    return pending ? guard::idle_owed : guard::idle_clear;
}
inline constexpr guard peer_guard(bool wbuf_empty, bool pending) noexcept {
    if (!wbuf_empty) return guard::wbuf_busy;
    return pending ? guard::owed : guard::clear;
}

// Payload effects of a transition, applied by the wrapper that owns the
// payloads (the table decides *whether*, the payload decides *what*).
namespace conn_fx {
constexpr uint8_t stamp = 1;    // the state's stamp := now
constexpr uint8_t measure = 2;  // unmeasured budget := rbuf bytes
constexpr uint8_t charge = 4;   // budget := max(0, budget - dealt)
constexpr uint8_t resume = 8;   // reads were resumed: report it to the reactor
}  // namespace conn_fx

struct conn_step {
    conn_state_id next;
    close_action  action;
    uint8_t       fx;
};

// (state, event, guard) -> (next, action, effects). Cells not listed leave the
// state alone and do nothing; an event issued outside its precondition (see
// conn_machine) is such a cell. An inline switch, not a data array: every
// translation unit includes this header.
constexpr conn_step transition(conn_state_id s, conn_event e,
                              guard g) noexcept {
    using S = conn_state_id;
    using A = close_action;
    (void)g;
    switch (e) {
    case conn_event::pause:
        switch (s) {
        case S::open_act: return {S::open_pau, A::none, conn_fx::stamp};
        case S::open_act_W: return {S::open_pau_W, A::none, conn_fx::stamp};
        case S::draining_act: return {S::draining_pau, A::none, conn_fx::stamp};
        case S::draining_act_W:
            return {S::draining_pau_W, A::none, conn_fx::stamp};
        case S::draining_act_C:
            return {S::draining_pau_C, A::none, conn_fx::stamp};
        case S::draining_act_CW:
            return {S::draining_pau_CW, A::none, conn_fx::stamp};
        default: break;
        }
        break;
    case conn_event::resume:
        switch (s) {
        case S::open_pau: return {S::open_act, A::none, conn_fx::resume};
        case S::open_pau_W: return {S::open_act_W, A::none, conn_fx::resume};
        case S::draining_pau:
            return {S::draining_act, A::none, conn_fx::resume};
        case S::draining_pau_W:
            return {S::draining_act_W, A::none, conn_fx::resume};
        case S::draining_pau_C:
            return {S::draining_act_C, A::none, conn_fx::resume};
        case S::draining_pau_CW:
            return {S::draining_act_CW, A::none, conn_fx::resume};
        default: break;
        }
        break;
    case conn_event::eof:
        switch (s) {
        case S::open_act: return {S::open_eof, A::none, 0};
        case S::open_act_W: return {S::open_eof_W, A::none, 0};
        case S::open_pau: return {S::open_eof, A::none, 0};
        case S::open_pau_W: return {S::open_eof_W, A::none, 0};
        case S::draining_act: return {S::draining_eof, A::none, 0};
        case S::draining_act_W: return {S::draining_eof_W, A::none, 0};
        case S::draining_act_C: return {S::draining_eof_C, A::none, 0};
        case S::draining_act_CW: return {S::draining_eof_CW, A::none, 0};
        case S::draining_act_R: return {S::draining_eof_R, A::none, 0};
        case S::draining_act_RW: return {S::draining_eof_RW, A::none, 0};
        case S::draining_act_RC: return {S::draining_eof_RC, A::none, 0};
        case S::draining_act_RCW: return {S::draining_eof_RCW, A::none, 0};
        case S::draining_pau: return {S::draining_eof, A::none, 0};
        case S::draining_pau_W: return {S::draining_eof_W, A::none, 0};
        case S::draining_pau_C: return {S::draining_eof_C, A::none, 0};
        case S::draining_pau_CW: return {S::draining_eof_CW, A::none, 0};
        case S::closing_act: return {S::closing_eof, A::none, 0};
        case S::closing_act_W: return {S::closing_eof_W, A::none, 0};
        case S::closing_act_C: return {S::closing_eof_C, A::none, 0};
        case S::closing_act_CW: return {S::closing_eof_CW, A::none, 0};
        case S::closing_act_R: return {S::closing_eof_R, A::none, 0};
        case S::closing_act_RW: return {S::closing_eof_RW, A::none, 0};
        case S::closing_act_RC: return {S::closing_eof_RC, A::none, 0};
        case S::closing_act_RCW: return {S::closing_eof_RCW, A::none, 0};
        case S::fin_sent_act: return {S::fin_sent_eof, A::none, 0};
        case S::fin_sent_act_W: return {S::fin_sent_eof_W, A::none, 0};
        case S::fin_sent_act_C: return {S::fin_sent_eof_C, A::none, 0};
        case S::fin_sent_act_CW: return {S::fin_sent_eof_CW, A::none, 0};
        case S::fin_sent_act_R: return {S::fin_sent_eof_R, A::none, 0};
        case S::fin_sent_act_RW: return {S::fin_sent_eof_RW, A::none, 0};
        case S::fin_sent_act_RC: return {S::fin_sent_eof_RC, A::none, 0};
        case S::fin_sent_act_RCW: return {S::fin_sent_eof_RCW, A::none, 0};
        case S::closed_act: return {S::closed_eof, A::none, 0};
        case S::closed_act_C: return {S::closed_eof_C, A::none, 0};
        default: break;
        }
        break;
    case conn_event::write_on:
        switch (s) {
        case S::open_act: return {S::open_act_W, A::none, 0};
        case S::open_pau: return {S::open_pau_W, A::none, 0};
        case S::open_eof: return {S::open_eof_W, A::none, 0};
        case S::open_eof_P: return {S::open_eof_PW, A::none, 0};
        case S::draining_act: return {S::draining_act_W, A::none, 0};
        case S::draining_act_C: return {S::draining_act_CW, A::none, 0};
        case S::draining_act_R: return {S::draining_act_RW, A::none, 0};
        case S::draining_act_RC: return {S::draining_act_RCW, A::none, 0};
        case S::draining_pau: return {S::draining_pau_W, A::none, 0};
        case S::draining_pau_C: return {S::draining_pau_CW, A::none, 0};
        case S::draining_eof: return {S::draining_eof_W, A::none, 0};
        case S::draining_eof_C: return {S::draining_eof_CW, A::none, 0};
        case S::draining_eof_P: return {S::draining_eof_PW, A::none, 0};
        case S::draining_eof_R: return {S::draining_eof_RW, A::none, 0};
        case S::draining_eof_RC: return {S::draining_eof_RCW, A::none, 0};
        case S::draining_eof_RP: return {S::draining_eof_RPW, A::none, 0};
        case S::closing_act: return {S::closing_act_W, A::none, 0};
        case S::closing_act_C: return {S::closing_act_CW, A::none, 0};
        case S::closing_act_R: return {S::closing_act_RW, A::none, 0};
        case S::closing_act_RC: return {S::closing_act_RCW, A::none, 0};
        case S::closing_eof: return {S::closing_eof_W, A::none, 0};
        case S::closing_eof_C: return {S::closing_eof_CW, A::none, 0};
        case S::closing_eof_P: return {S::closing_eof_PW, A::none, 0};
        case S::closing_eof_R: return {S::closing_eof_RW, A::none, 0};
        case S::closing_eof_RC: return {S::closing_eof_RCW, A::none, 0};
        case S::closing_eof_RP: return {S::closing_eof_RPW, A::none, 0};
        case S::fin_sent_act: return {S::fin_sent_act_W, A::none, 0};
        case S::fin_sent_act_C: return {S::fin_sent_act_CW, A::none, 0};
        case S::fin_sent_act_R: return {S::fin_sent_act_RW, A::none, 0};
        case S::fin_sent_act_RC: return {S::fin_sent_act_RCW, A::none, 0};
        case S::fin_sent_eof: return {S::fin_sent_eof_W, A::none, 0};
        case S::fin_sent_eof_C: return {S::fin_sent_eof_CW, A::none, 0};
        case S::fin_sent_eof_P: return {S::fin_sent_eof_PW, A::none, 0};
        case S::fin_sent_eof_R: return {S::fin_sent_eof_RW, A::none, 0};
        case S::fin_sent_eof_RC: return {S::fin_sent_eof_RCW, A::none, 0};
        case S::fin_sent_eof_RP: return {S::fin_sent_eof_RPW, A::none, 0};
        default: break;
        }
        break;
    case conn_event::write_off:
        switch (s) {
        case S::open_act_W: return {S::open_act, A::none, 0};
        case S::open_pau_W: return {S::open_pau, A::none, 0};
        case S::open_eof_W: return {S::open_eof, A::none, 0};
        case S::open_eof_PW: return {S::open_eof_P, A::none, 0};
        case S::draining_act_W: return {S::draining_act, A::none, 0};
        case S::draining_act_CW: return {S::draining_act_C, A::none, 0};
        case S::draining_act_RW: return {S::draining_act_R, A::none, 0};
        case S::draining_act_RCW: return {S::draining_act_RC, A::none, 0};
        case S::draining_pau_W: return {S::draining_pau, A::none, 0};
        case S::draining_pau_CW: return {S::draining_pau_C, A::none, 0};
        case S::draining_eof_W: return {S::draining_eof, A::none, 0};
        case S::draining_eof_CW: return {S::draining_eof_C, A::none, 0};
        case S::draining_eof_PW: return {S::draining_eof_P, A::none, 0};
        case S::draining_eof_RW: return {S::draining_eof_R, A::none, 0};
        case S::draining_eof_RCW: return {S::draining_eof_RC, A::none, 0};
        case S::draining_eof_RPW: return {S::draining_eof_RP, A::none, 0};
        case S::closing_act_W: return {S::closing_act, A::none, 0};
        case S::closing_act_CW: return {S::closing_act_C, A::none, 0};
        case S::closing_act_RW: return {S::closing_act_R, A::none, 0};
        case S::closing_act_RCW: return {S::closing_act_RC, A::none, 0};
        case S::closing_eof_W: return {S::closing_eof, A::none, 0};
        case S::closing_eof_CW: return {S::closing_eof_C, A::none, 0};
        case S::closing_eof_PW: return {S::closing_eof_P, A::none, 0};
        case S::closing_eof_RW: return {S::closing_eof_R, A::none, 0};
        case S::closing_eof_RCW: return {S::closing_eof_RC, A::none, 0};
        case S::closing_eof_RPW: return {S::closing_eof_RP, A::none, 0};
        case S::fin_sent_act_W: return {S::fin_sent_act, A::none, 0};
        case S::fin_sent_act_CW: return {S::fin_sent_act_C, A::none, 0};
        case S::fin_sent_act_RW: return {S::fin_sent_act_R, A::none, 0};
        case S::fin_sent_act_RCW: return {S::fin_sent_act_RC, A::none, 0};
        case S::fin_sent_eof_W: return {S::fin_sent_eof, A::none, 0};
        case S::fin_sent_eof_CW: return {S::fin_sent_eof_C, A::none, 0};
        case S::fin_sent_eof_PW: return {S::fin_sent_eof_P, A::none, 0};
        case S::fin_sent_eof_RW: return {S::fin_sent_eof_R, A::none, 0};
        case S::fin_sent_eof_RCW: return {S::fin_sent_eof_RC, A::none, 0};
        case S::fin_sent_eof_RPW: return {S::fin_sent_eof_RP, A::none, 0};
        default: break;
        }
        break;
    case conn_event::graceful:
        switch (s) {
        case S::open_act:
            return {S::closing_act, A::drain_wbuf, conn_fx::stamp};
        case S::open_act_W:
            return {S::closing_act_W, A::drain_wbuf, conn_fx::stamp};
        case S::open_pau:
            return {S::closing_act, A::drain_wbuf,
                    conn_fx::stamp | conn_fx::resume};
        case S::open_pau_W:
            return {S::closing_act_W, A::drain_wbuf,
                    conn_fx::stamp | conn_fx::resume};
        case S::open_eof:
            return {S::closing_eof, A::drain_wbuf, conn_fx::stamp};
        case S::open_eof_W:
            return {S::closing_eof_W, A::drain_wbuf, conn_fx::stamp};
        case S::open_eof_P:
            return {S::closing_eof_P, A::drain_wbuf, conn_fx::stamp};
        case S::open_eof_PW:
            return {S::closing_eof_PW, A::drain_wbuf, conn_fx::stamp};
        case S::draining_act:
            return {S::closing_act, A::drain_wbuf, conn_fx::stamp};
        case S::draining_act_W:
            return {S::closing_act_W, A::drain_wbuf, conn_fx::stamp};
        case S::draining_act_C:
            return {S::closing_act_C, A::drain_wbuf, conn_fx::stamp};
        case S::draining_act_CW:
            return {S::closing_act_CW, A::drain_wbuf, conn_fx::stamp};
        case S::draining_act_R:
            return {S::closing_act_R, A::drain_wbuf, conn_fx::stamp};
        case S::draining_act_RW:
            return {S::closing_act_RW, A::drain_wbuf, conn_fx::stamp};
        case S::draining_act_RC:
            return {S::closing_act_RC, A::drain_wbuf, conn_fx::stamp};
        case S::draining_act_RCW:
            return {S::closing_act_RCW, A::drain_wbuf, conn_fx::stamp};
        case S::draining_pau:
            return {S::closing_act, A::drain_wbuf,
                    conn_fx::stamp | conn_fx::resume};
        case S::draining_pau_W:
            return {S::closing_act_W, A::drain_wbuf,
                    conn_fx::stamp | conn_fx::resume};
        case S::draining_pau_C:
            return {S::closing_act_C, A::drain_wbuf,
                    conn_fx::stamp | conn_fx::resume};
        case S::draining_pau_CW:
            return {S::closing_act_CW, A::drain_wbuf,
                    conn_fx::stamp | conn_fx::resume};
        case S::draining_eof:
            return {S::closing_eof, A::drain_wbuf, conn_fx::stamp};
        case S::draining_eof_W:
            return {S::closing_eof_W, A::drain_wbuf, conn_fx::stamp};
        case S::draining_eof_C:
            return {S::closing_eof_C, A::drain_wbuf, conn_fx::stamp};
        case S::draining_eof_CW:
            return {S::closing_eof_CW, A::drain_wbuf, conn_fx::stamp};
        case S::draining_eof_P:
            return {S::closing_eof_P, A::drain_wbuf, conn_fx::stamp};
        case S::draining_eof_PW:
            return {S::closing_eof_PW, A::drain_wbuf, conn_fx::stamp};
        case S::draining_eof_R:
            return {S::closing_eof_R, A::drain_wbuf, conn_fx::stamp};
        case S::draining_eof_RW:
            return {S::closing_eof_RW, A::drain_wbuf, conn_fx::stamp};
        case S::draining_eof_RC:
            return {S::closing_eof_RC, A::drain_wbuf, conn_fx::stamp};
        case S::draining_eof_RCW:
            return {S::closing_eof_RCW, A::drain_wbuf, conn_fx::stamp};
        case S::draining_eof_RP:
            return {S::closing_eof_RP, A::drain_wbuf, conn_fx::stamp};
        case S::draining_eof_RPW:
            return {S::closing_eof_RPW, A::drain_wbuf, conn_fx::stamp};
        case S::closing_act: return {S::closing_act, A::drain_wbuf, 0};
        case S::closing_act_W: return {S::closing_act_W, A::drain_wbuf, 0};
        case S::closing_act_C: return {S::closing_act_C, A::drain_wbuf, 0};
        case S::closing_act_CW: return {S::closing_act_CW, A::drain_wbuf, 0};
        case S::closing_act_R: return {S::closing_act_R, A::drain_wbuf, 0};
        case S::closing_act_RW: return {S::closing_act_RW, A::drain_wbuf, 0};
        case S::closing_act_RC: return {S::closing_act_RC, A::drain_wbuf, 0};
        case S::closing_act_RCW: return {S::closing_act_RCW, A::drain_wbuf, 0};
        case S::closing_eof: return {S::closing_eof, A::drain_wbuf, 0};
        case S::closing_eof_W: return {S::closing_eof_W, A::drain_wbuf, 0};
        case S::closing_eof_C: return {S::closing_eof_C, A::drain_wbuf, 0};
        case S::closing_eof_CW: return {S::closing_eof_CW, A::drain_wbuf, 0};
        case S::closing_eof_P: return {S::closing_eof_P, A::drain_wbuf, 0};
        case S::closing_eof_PW: return {S::closing_eof_PW, A::drain_wbuf, 0};
        case S::closing_eof_R: return {S::closing_eof_R, A::drain_wbuf, 0};
        case S::closing_eof_RW: return {S::closing_eof_RW, A::drain_wbuf, 0};
        case S::closing_eof_RC: return {S::closing_eof_RC, A::drain_wbuf, 0};
        case S::closing_eof_RCW: return {S::closing_eof_RCW, A::drain_wbuf, 0};
        case S::closing_eof_RP: return {S::closing_eof_RP, A::drain_wbuf, 0};
        case S::closing_eof_RPW: return {S::closing_eof_RPW, A::drain_wbuf, 0};
        default: break;
        }
        break;
    case conn_event::request:
        switch (s) {
        case S::open_act:
            return {S::draining_act, A::drain_input, conn_fx::measure};
        case S::open_act_W:
            return {S::draining_act_W, A::drain_input, conn_fx::measure};
        case S::open_pau:
            return {S::draining_act, A::drain_input,
                    conn_fx::measure | conn_fx::resume};
        case S::open_pau_W:
            return {S::draining_act_W, A::drain_input,
                    conn_fx::measure | conn_fx::resume};
        case S::open_eof:
            return {S::draining_eof, A::drain_input, conn_fx::measure};
        case S::open_eof_W:
            return {S::draining_eof_W, A::drain_input, conn_fx::measure};
        case S::open_eof_P:
            return {S::draining_eof_P, A::drain_input, conn_fx::measure};
        case S::open_eof_PW:
            return {S::draining_eof_PW, A::drain_input, conn_fx::measure};
        case S::draining_act: return {S::draining_act, A::drain_input, 0};
        case S::draining_act_W: return {S::draining_act_W, A::drain_input, 0};
        case S::draining_act_C: return {S::draining_act_C, A::drain_input, 0};
        case S::draining_act_CW: return {S::draining_act_CW, A::drain_input, 0};
        case S::draining_act_R: return {S::draining_act_R, A::drain_input, 0};
        case S::draining_act_RW: return {S::draining_act_RW, A::drain_input, 0};
        case S::draining_act_RC: return {S::draining_act_RC, A::drain_input, 0};
        case S::draining_act_RCW:
            return {S::draining_act_RCW, A::drain_input, 0};
        case S::draining_pau:
            return {S::draining_act, A::drain_input, conn_fx::resume};
        case S::draining_pau_W:
            return {S::draining_act_W, A::drain_input, conn_fx::resume};
        case S::draining_pau_C:
            return {S::draining_act_C, A::drain_input, conn_fx::resume};
        case S::draining_pau_CW:
            return {S::draining_act_CW, A::drain_input, conn_fx::resume};
        case S::draining_eof: return {S::draining_eof, A::drain_input, 0};
        case S::draining_eof_W: return {S::draining_eof_W, A::drain_input, 0};
        case S::draining_eof_C: return {S::draining_eof_C, A::drain_input, 0};
        case S::draining_eof_CW: return {S::draining_eof_CW, A::drain_input, 0};
        case S::draining_eof_P: return {S::draining_eof_P, A::drain_input, 0};
        case S::draining_eof_PW: return {S::draining_eof_PW, A::drain_input, 0};
        case S::draining_eof_R: return {S::draining_eof_R, A::drain_input, 0};
        case S::draining_eof_RW: return {S::draining_eof_RW, A::drain_input, 0};
        case S::draining_eof_RC: return {S::draining_eof_RC, A::drain_input, 0};
        case S::draining_eof_RCW:
            return {S::draining_eof_RCW, A::drain_input, 0};
        case S::draining_eof_RP: return {S::draining_eof_RP, A::drain_input, 0};
        case S::draining_eof_RPW:
            return {S::draining_eof_RPW, A::drain_input, 0};
        case S::closing_act:
            return {S::closing_act, A::drain_input, conn_fx::measure};
        case S::closing_act_W:
            return {S::closing_act_W, A::drain_input, conn_fx::measure};
        case S::closing_act_C:
            return {S::closing_act_C, A::drain_input, conn_fx::measure};
        case S::closing_act_CW:
            return {S::closing_act_CW, A::drain_input, conn_fx::measure};
        case S::closing_act_R:
            return {S::closing_act_R, A::drain_input, conn_fx::measure};
        case S::closing_act_RW:
            return {S::closing_act_RW, A::drain_input, conn_fx::measure};
        case S::closing_act_RC:
            return {S::closing_act_RC, A::drain_input, conn_fx::measure};
        case S::closing_act_RCW:
            return {S::closing_act_RCW, A::drain_input, conn_fx::measure};
        case S::closing_eof:
            return {S::closing_eof, A::drain_input, conn_fx::measure};
        case S::closing_eof_W:
            return {S::closing_eof_W, A::drain_input, conn_fx::measure};
        case S::closing_eof_C:
            return {S::closing_eof_C, A::drain_input, conn_fx::measure};
        case S::closing_eof_CW:
            return {S::closing_eof_CW, A::drain_input, conn_fx::measure};
        case S::closing_eof_P:
            return {S::closing_eof_P, A::drain_input, conn_fx::measure};
        case S::closing_eof_PW:
            return {S::closing_eof_PW, A::drain_input, conn_fx::measure};
        case S::closing_eof_R:
            return {S::closing_eof_R, A::drain_input, conn_fx::measure};
        case S::closing_eof_RW:
            return {S::closing_eof_RW, A::drain_input, conn_fx::measure};
        case S::closing_eof_RC:
            return {S::closing_eof_RC, A::drain_input, conn_fx::measure};
        case S::closing_eof_RCW:
            return {S::closing_eof_RCW, A::drain_input, conn_fx::measure};
        case S::closing_eof_RP:
            return {S::closing_eof_RP, A::drain_input, conn_fx::measure};
        case S::closing_eof_RPW:
            return {S::closing_eof_RPW, A::drain_input, conn_fx::measure};
        default: break;
        }
        break;
    case conn_event::round_begin:
        switch (s) {
        case S::draining_act: return {S::draining_act_R, A::none, 0};
        case S::draining_act_W: return {S::draining_act_RW, A::none, 0};
        case S::draining_act_C: return {S::draining_act_RC, A::none, 0};
        case S::draining_act_CW: return {S::draining_act_RCW, A::none, 0};
        case S::draining_eof: return {S::draining_eof_R, A::none, 0};
        case S::draining_eof_W: return {S::draining_eof_RW, A::none, 0};
        case S::draining_eof_C: return {S::draining_eof_RC, A::none, 0};
        case S::draining_eof_CW: return {S::draining_eof_RCW, A::none, 0};
        case S::draining_eof_P: return {S::draining_eof_RP, A::none, 0};
        case S::draining_eof_PW: return {S::draining_eof_RPW, A::none, 0};
        case S::closing_act: return {S::closing_act_R, A::none, 0};
        case S::closing_act_W: return {S::closing_act_RW, A::none, 0};
        case S::closing_act_C: return {S::closing_act_RC, A::none, 0};
        case S::closing_act_CW: return {S::closing_act_RCW, A::none, 0};
        case S::closing_eof: return {S::closing_eof_R, A::none, 0};
        case S::closing_eof_W: return {S::closing_eof_RW, A::none, 0};
        case S::closing_eof_C: return {S::closing_eof_RC, A::none, 0};
        case S::closing_eof_CW: return {S::closing_eof_RCW, A::none, 0};
        case S::closing_eof_P: return {S::closing_eof_RP, A::none, 0};
        case S::closing_eof_PW: return {S::closing_eof_RPW, A::none, 0};
        default: break;
        }
        break;
    case conn_event::round_end:
        switch (s) {
        case S::draining_act_R: return {S::draining_act, A::none, 0};
        case S::draining_act_RW: return {S::draining_act_W, A::none, 0};
        case S::draining_act_RC: return {S::draining_act_C, A::none, 0};
        case S::draining_act_RCW: return {S::draining_act_CW, A::none, 0};
        case S::draining_eof_R: return {S::draining_eof, A::none, 0};
        case S::draining_eof_RW: return {S::draining_eof_W, A::none, 0};
        case S::draining_eof_RC: return {S::draining_eof_C, A::none, 0};
        case S::draining_eof_RCW: return {S::draining_eof_CW, A::none, 0};
        case S::draining_eof_RP: return {S::draining_eof_P, A::none, 0};
        case S::draining_eof_RPW: return {S::draining_eof_PW, A::none, 0};
        case S::closing_act_R: return {S::closing_act, A::none, 0};
        case S::closing_act_RW: return {S::closing_act_W, A::none, 0};
        case S::closing_act_RC: return {S::closing_act_C, A::none, 0};
        case S::closing_act_RCW: return {S::closing_act_CW, A::none, 0};
        case S::closing_eof_R: return {S::closing_eof, A::none, 0};
        case S::closing_eof_RW: return {S::closing_eof_W, A::none, 0};
        case S::closing_eof_RC: return {S::closing_eof_C, A::none, 0};
        case S::closing_eof_RCW: return {S::closing_eof_CW, A::none, 0};
        case S::closing_eof_RP: return {S::closing_eof_P, A::none, 0};
        case S::closing_eof_RPW: return {S::closing_eof_PW, A::none, 0};
        case S::fin_sent_act_R: return {S::fin_sent_act, A::none, 0};
        case S::fin_sent_act_RW: return {S::fin_sent_act_W, A::none, 0};
        case S::fin_sent_act_RC: return {S::fin_sent_act_C, A::none, 0};
        case S::fin_sent_act_RCW: return {S::fin_sent_act_CW, A::none, 0};
        case S::fin_sent_eof_R: return {S::fin_sent_eof, A::none, 0};
        case S::fin_sent_eof_RW: return {S::fin_sent_eof_W, A::none, 0};
        case S::fin_sent_eof_RC: return {S::fin_sent_eof_C, A::none, 0};
        case S::fin_sent_eof_RCW: return {S::fin_sent_eof_CW, A::none, 0};
        case S::fin_sent_eof_RP: return {S::fin_sent_eof_P, A::none, 0};
        case S::fin_sent_eof_RPW: return {S::fin_sent_eof_PW, A::none, 0};
        default: break;
        }
        break;
    case conn_event::input_drained:
        switch (g) {
        case guard::more:
            switch (s) {
            case S::draining_act:
                return {S::draining_act, A::defer_drain_input, conn_fx::charge};
            case S::draining_act_W:
                return {S::draining_act_W, A::defer_drain_input,
                        conn_fx::charge};
            case S::draining_act_C:
                return {S::draining_act_C, A::defer_drain_input,
                        conn_fx::charge};
            case S::draining_act_CW:
                return {S::draining_act_CW, A::defer_drain_input,
                        conn_fx::charge};
            case S::draining_act_R:
                return {S::draining_act_R, A::defer_drain_input,
                        conn_fx::charge};
            case S::draining_act_RW:
                return {S::draining_act_RW, A::defer_drain_input,
                        conn_fx::charge};
            case S::draining_act_RC:
                return {S::draining_act_RC, A::defer_drain_input,
                        conn_fx::charge};
            case S::draining_act_RCW:
                return {S::draining_act_RCW, A::defer_drain_input,
                        conn_fx::charge};
            case S::draining_pau:
                return {S::draining_pau, A::defer_drain_input, conn_fx::charge};
            case S::draining_pau_W:
                return {S::draining_pau_W, A::defer_drain_input,
                        conn_fx::charge};
            case S::draining_pau_C:
                return {S::draining_pau_C, A::defer_drain_input,
                        conn_fx::charge};
            case S::draining_pau_CW:
                return {S::draining_pau_CW, A::defer_drain_input,
                        conn_fx::charge};
            case S::draining_eof:
                return {S::draining_eof, A::defer_drain_input, conn_fx::charge};
            case S::draining_eof_W:
                return {S::draining_eof_W, A::defer_drain_input,
                        conn_fx::charge};
            case S::draining_eof_C:
                return {S::draining_eof_C, A::defer_drain_input,
                        conn_fx::charge};
            case S::draining_eof_CW:
                return {S::draining_eof_CW, A::defer_drain_input,
                        conn_fx::charge};
            case S::draining_eof_P:
                return {S::draining_eof_P, A::defer_drain_input,
                        conn_fx::charge};
            case S::draining_eof_PW:
                return {S::draining_eof_PW, A::defer_drain_input,
                        conn_fx::charge};
            case S::draining_eof_R:
                return {S::draining_eof_R, A::defer_drain_input,
                        conn_fx::charge};
            case S::draining_eof_RW:
                return {S::draining_eof_RW, A::defer_drain_input,
                        conn_fx::charge};
            case S::draining_eof_RC:
                return {S::draining_eof_RC, A::defer_drain_input,
                        conn_fx::charge};
            case S::draining_eof_RCW:
                return {S::draining_eof_RCW, A::defer_drain_input,
                        conn_fx::charge};
            case S::draining_eof_RP:
                return {S::draining_eof_RP, A::defer_drain_input,
                        conn_fx::charge};
            case S::draining_eof_RPW:
                return {S::draining_eof_RPW, A::defer_drain_input,
                        conn_fx::charge};
            case S::closing_act:
                return {S::closing_act, A::defer_drain_input, conn_fx::charge};
            case S::closing_act_W:
                return {S::closing_act_W, A::defer_drain_input,
                        conn_fx::charge};
            case S::closing_act_C:
                return {S::closing_act_C, A::defer_drain_input,
                        conn_fx::charge};
            case S::closing_act_CW:
                return {S::closing_act_CW, A::defer_drain_input,
                        conn_fx::charge};
            case S::closing_act_R:
                return {S::closing_act_R, A::defer_drain_input,
                        conn_fx::charge};
            case S::closing_act_RW:
                return {S::closing_act_RW, A::defer_drain_input,
                        conn_fx::charge};
            case S::closing_act_RC:
                return {S::closing_act_RC, A::defer_drain_input,
                        conn_fx::charge};
            case S::closing_act_RCW:
                return {S::closing_act_RCW, A::defer_drain_input,
                        conn_fx::charge};
            case S::closing_eof:
                return {S::closing_eof, A::defer_drain_input, conn_fx::charge};
            case S::closing_eof_W:
                return {S::closing_eof_W, A::defer_drain_input,
                        conn_fx::charge};
            case S::closing_eof_C:
                return {S::closing_eof_C, A::defer_drain_input,
                        conn_fx::charge};
            case S::closing_eof_CW:
                return {S::closing_eof_CW, A::defer_drain_input,
                        conn_fx::charge};
            case S::closing_eof_P:
                return {S::closing_eof_P, A::defer_drain_input,
                        conn_fx::charge};
            case S::closing_eof_PW:
                return {S::closing_eof_PW, A::defer_drain_input,
                        conn_fx::charge};
            case S::closing_eof_R:
                return {S::closing_eof_R, A::defer_drain_input,
                        conn_fx::charge};
            case S::closing_eof_RW:
                return {S::closing_eof_RW, A::defer_drain_input,
                        conn_fx::charge};
            case S::closing_eof_RC:
                return {S::closing_eof_RC, A::defer_drain_input,
                        conn_fx::charge};
            case S::closing_eof_RCW:
                return {S::closing_eof_RCW, A::defer_drain_input,
                        conn_fx::charge};
            case S::closing_eof_RP:
                return {S::closing_eof_RP, A::defer_drain_input,
                        conn_fx::charge};
            case S::closing_eof_RPW:
                return {S::closing_eof_RPW, A::defer_drain_input,
                        conn_fx::charge};
            default: break;
            }
            break;
        case guard::served:
            switch (s) {
            case S::draining_act:
                return {S::draining_act_C, A::defer_park, conn_fx::charge};
            case S::draining_act_W:
                return {S::draining_act_CW, A::defer_park, conn_fx::charge};
            case S::draining_act_C:
                return {S::draining_act_C, A::drain_wbuf, conn_fx::charge};
            case S::draining_act_CW:
                return {S::draining_act_CW, A::drain_wbuf, conn_fx::charge};
            case S::draining_act_R:
                return {S::draining_act_RC, A::defer_park, conn_fx::charge};
            case S::draining_act_RW:
                return {S::draining_act_RCW, A::defer_park, conn_fx::charge};
            case S::draining_act_RC:
                return {S::draining_act_RC, A::drain_wbuf, conn_fx::charge};
            case S::draining_act_RCW:
                return {S::draining_act_RCW, A::drain_wbuf, conn_fx::charge};
            case S::draining_pau:
                return {S::draining_pau_C, A::defer_park, conn_fx::charge};
            case S::draining_pau_W:
                return {S::draining_pau_CW, A::defer_park, conn_fx::charge};
            case S::draining_pau_C:
                return {S::draining_pau_C, A::drain_wbuf, conn_fx::charge};
            case S::draining_pau_CW:
                return {S::draining_pau_CW, A::drain_wbuf, conn_fx::charge};
            case S::draining_eof:
                return {S::draining_eof_C, A::defer_park, conn_fx::charge};
            case S::draining_eof_W:
                return {S::draining_eof_CW, A::defer_park, conn_fx::charge};
            case S::draining_eof_C:
                return {S::draining_eof_C, A::drain_wbuf, conn_fx::charge};
            case S::draining_eof_CW:
                return {S::draining_eof_CW, A::drain_wbuf, conn_fx::charge};
            case S::draining_eof_P:
                return {S::draining_eof_P, A::none, conn_fx::charge};
            case S::draining_eof_PW:
                return {S::draining_eof_PW, A::none, conn_fx::charge};
            case S::draining_eof_R:
                return {S::draining_eof_RC, A::defer_park, conn_fx::charge};
            case S::draining_eof_RW:
                return {S::draining_eof_RCW, A::defer_park, conn_fx::charge};
            case S::draining_eof_RC:
                return {S::draining_eof_RC, A::drain_wbuf, conn_fx::charge};
            case S::draining_eof_RCW:
                return {S::draining_eof_RCW, A::drain_wbuf, conn_fx::charge};
            case S::draining_eof_RP:
                return {S::draining_eof_RP, A::none, conn_fx::charge};
            case S::draining_eof_RPW:
                return {S::draining_eof_RPW, A::none, conn_fx::charge};
            case S::closing_act:
                return {S::closing_act_C, A::defer_park, conn_fx::charge};
            case S::closing_act_W:
                return {S::closing_act_CW, A::defer_park, conn_fx::charge};
            case S::closing_act_C:
                return {S::closing_act_C, A::drain_wbuf, conn_fx::charge};
            case S::closing_act_CW:
                return {S::closing_act_CW, A::drain_wbuf, conn_fx::charge};
            case S::closing_act_R:
                return {S::closing_act_RC, A::defer_park, conn_fx::charge};
            case S::closing_act_RW:
                return {S::closing_act_RCW, A::defer_park, conn_fx::charge};
            case S::closing_act_RC:
                return {S::closing_act_RC, A::drain_wbuf, conn_fx::charge};
            case S::closing_act_RCW:
                return {S::closing_act_RCW, A::drain_wbuf, conn_fx::charge};
            case S::closing_eof:
                return {S::closing_eof_C, A::defer_park, conn_fx::charge};
            case S::closing_eof_W:
                return {S::closing_eof_CW, A::defer_park, conn_fx::charge};
            case S::closing_eof_C:
                return {S::closing_eof_C, A::drain_wbuf, conn_fx::charge};
            case S::closing_eof_CW:
                return {S::closing_eof_CW, A::drain_wbuf, conn_fx::charge};
            case S::closing_eof_P:
                return {S::closing_eof_P, A::none, conn_fx::charge};
            case S::closing_eof_PW:
                return {S::closing_eof_PW, A::none, conn_fx::charge};
            case S::closing_eof_R:
                return {S::closing_eof_RC, A::defer_park, conn_fx::charge};
            case S::closing_eof_RW:
                return {S::closing_eof_RCW, A::defer_park, conn_fx::charge};
            case S::closing_eof_RC:
                return {S::closing_eof_RC, A::drain_wbuf, conn_fx::charge};
            case S::closing_eof_RCW:
                return {S::closing_eof_RCW, A::drain_wbuf, conn_fx::charge};
            case S::closing_eof_RP:
                return {S::closing_eof_RP, A::none, conn_fx::charge};
            case S::closing_eof_RPW:
                return {S::closing_eof_RPW, A::none, conn_fx::charge};
            default: break;
            }
            break;
        case guard::idle_owed:
            switch (s) {
            case S::draining_act: return {S::draining_act_C, A::defer_park, 0};
            case S::draining_act_W:
                return {S::draining_act_CW, A::defer_park, 0};
            case S::draining_act_C:
                return {S::draining_act_C, A::drain_wbuf, 0};
            case S::draining_act_CW:
                return {S::draining_act_CW, A::drain_wbuf, 0};
            case S::draining_act_R:
                return {S::draining_act_RC, A::defer_park, 0};
            case S::draining_act_RW:
                return {S::draining_act_RCW, A::defer_park, 0};
            case S::draining_act_RC:
                return {S::draining_act_RC, A::drain_wbuf, 0};
            case S::draining_act_RCW:
                return {S::draining_act_RCW, A::drain_wbuf, 0};
            case S::draining_pau: return {S::draining_pau_C, A::defer_park, 0};
            case S::draining_pau_W:
                return {S::draining_pau_CW, A::defer_park, 0};
            case S::draining_pau_C:
                return {S::draining_pau_C, A::drain_wbuf, 0};
            case S::draining_pau_CW:
                return {S::draining_pau_CW, A::drain_wbuf, 0};
            case S::draining_eof: return {S::draining_eof_C, A::defer_park, 0};
            case S::draining_eof_W:
                return {S::draining_eof_CW, A::defer_park, 0};
            case S::draining_eof_C:
                return {S::draining_eof_C, A::drain_wbuf, 0};
            case S::draining_eof_CW:
                return {S::draining_eof_CW, A::drain_wbuf, 0};
            case S::draining_eof_R:
                return {S::draining_eof_RC, A::defer_park, 0};
            case S::draining_eof_RW:
                return {S::draining_eof_RCW, A::defer_park, 0};
            case S::draining_eof_RC:
                return {S::draining_eof_RC, A::drain_wbuf, 0};
            case S::draining_eof_RCW:
                return {S::draining_eof_RCW, A::drain_wbuf, 0};
            case S::closing_act: return {S::closing_act_C, A::defer_park, 0};
            case S::closing_act_W: return {S::closing_act_CW, A::defer_park, 0};
            case S::closing_act_C: return {S::closing_act_C, A::drain_wbuf, 0};
            case S::closing_act_CW:
                return {S::closing_act_CW, A::drain_wbuf, 0};
            case S::closing_act_R: return {S::closing_act_RC, A::defer_park, 0};
            case S::closing_act_RW:
                return {S::closing_act_RCW, A::defer_park, 0};
            case S::closing_act_RC:
                return {S::closing_act_RC, A::drain_wbuf, 0};
            case S::closing_act_RCW:
                return {S::closing_act_RCW, A::drain_wbuf, 0};
            case S::closing_eof: return {S::closing_eof_C, A::defer_park, 0};
            case S::closing_eof_W: return {S::closing_eof_CW, A::defer_park, 0};
            case S::closing_eof_C: return {S::closing_eof_C, A::drain_wbuf, 0};
            case S::closing_eof_CW:
                return {S::closing_eof_CW, A::drain_wbuf, 0};
            case S::closing_eof_R: return {S::closing_eof_RC, A::defer_park, 0};
            case S::closing_eof_RW:
                return {S::closing_eof_RCW, A::defer_park, 0};
            case S::closing_eof_RC:
                return {S::closing_eof_RC, A::drain_wbuf, 0};
            case S::closing_eof_RCW:
                return {S::closing_eof_RCW, A::drain_wbuf, 0};
            default: break;
            }
            break;
        case guard::idle_clear:
            switch (s) {
            case S::draining_act: return {S::draining_act, A::drain_wbuf, 0};
            case S::draining_act_W:
                return {S::draining_act_W, A::drain_wbuf, 0};
            case S::draining_act_C:
                return {S::draining_act_C, A::drain_wbuf, 0};
            case S::draining_act_CW:
                return {S::draining_act_CW, A::drain_wbuf, 0};
            case S::draining_act_R:
                return {S::draining_act_R, A::drain_wbuf, 0};
            case S::draining_act_RW:
                return {S::draining_act_RW, A::drain_wbuf, 0};
            case S::draining_act_RC:
                return {S::draining_act_RC, A::drain_wbuf, 0};
            case S::draining_act_RCW:
                return {S::draining_act_RCW, A::drain_wbuf, 0};
            case S::draining_pau: return {S::draining_pau, A::drain_wbuf, 0};
            case S::draining_pau_W:
                return {S::draining_pau_W, A::drain_wbuf, 0};
            case S::draining_pau_C:
                return {S::draining_pau_C, A::drain_wbuf, 0};
            case S::draining_pau_CW:
                return {S::draining_pau_CW, A::drain_wbuf, 0};
            case S::draining_eof: return {S::draining_eof, A::drain_wbuf, 0};
            case S::draining_eof_W:
                return {S::draining_eof_W, A::drain_wbuf, 0};
            case S::draining_eof_C:
                return {S::draining_eof_C, A::drain_wbuf, 0};
            case S::draining_eof_CW:
                return {S::draining_eof_CW, A::drain_wbuf, 0};
            case S::draining_eof_R:
                return {S::draining_eof_R, A::drain_wbuf, 0};
            case S::draining_eof_RW:
                return {S::draining_eof_RW, A::drain_wbuf, 0};
            case S::draining_eof_RC:
                return {S::draining_eof_RC, A::drain_wbuf, 0};
            case S::draining_eof_RCW:
                return {S::draining_eof_RCW, A::drain_wbuf, 0};
            case S::closing_act: return {S::closing_act, A::drain_wbuf, 0};
            case S::closing_act_W: return {S::closing_act_W, A::drain_wbuf, 0};
            case S::closing_act_C: return {S::closing_act_C, A::drain_wbuf, 0};
            case S::closing_act_CW:
                return {S::closing_act_CW, A::drain_wbuf, 0};
            case S::closing_act_R: return {S::closing_act_R, A::drain_wbuf, 0};
            case S::closing_act_RW:
                return {S::closing_act_RW, A::drain_wbuf, 0};
            case S::closing_act_RC:
                return {S::closing_act_RC, A::drain_wbuf, 0};
            case S::closing_act_RCW:
                return {S::closing_act_RCW, A::drain_wbuf, 0};
            case S::closing_eof: return {S::closing_eof, A::drain_wbuf, 0};
            case S::closing_eof_W: return {S::closing_eof_W, A::drain_wbuf, 0};
            case S::closing_eof_C: return {S::closing_eof_C, A::drain_wbuf, 0};
            case S::closing_eof_CW:
                return {S::closing_eof_CW, A::drain_wbuf, 0};
            case S::closing_eof_R: return {S::closing_eof_R, A::drain_wbuf, 0};
            case S::closing_eof_RW:
                return {S::closing_eof_RW, A::drain_wbuf, 0};
            case S::closing_eof_RC:
                return {S::closing_eof_RC, A::drain_wbuf, 0};
            case S::closing_eof_RCW:
                return {S::closing_eof_RCW, A::drain_wbuf, 0};
            default: break;
            }
            break;
        default: break;
        }
        break;
    case conn_event::input_defer_failed:
        switch (s) {
        case S::draining_act: return {S::draining_act_C, A::defer_park, 0};
        case S::draining_act_W: return {S::draining_act_CW, A::defer_park, 0};
        case S::draining_act_C: return {S::draining_act_C, A::drain_wbuf, 0};
        case S::draining_act_CW: return {S::draining_act_CW, A::drain_wbuf, 0};
        case S::draining_act_R: return {S::draining_act_RC, A::defer_park, 0};
        case S::draining_act_RW: return {S::draining_act_RCW, A::defer_park, 0};
        case S::draining_act_RC: return {S::draining_act_RC, A::drain_wbuf, 0};
        case S::draining_act_RCW:
            return {S::draining_act_RCW, A::drain_wbuf, 0};
        case S::draining_pau: return {S::draining_pau_C, A::defer_park, 0};
        case S::draining_pau_W: return {S::draining_pau_CW, A::defer_park, 0};
        case S::draining_pau_C: return {S::draining_pau_C, A::drain_wbuf, 0};
        case S::draining_pau_CW: return {S::draining_pau_CW, A::drain_wbuf, 0};
        case S::draining_eof: return {S::draining_eof_C, A::defer_park, 0};
        case S::draining_eof_W: return {S::draining_eof_CW, A::defer_park, 0};
        case S::draining_eof_C: return {S::draining_eof_C, A::drain_wbuf, 0};
        case S::draining_eof_CW: return {S::draining_eof_CW, A::drain_wbuf, 0};
        case S::draining_eof_R: return {S::draining_eof_RC, A::defer_park, 0};
        case S::draining_eof_RW: return {S::draining_eof_RCW, A::defer_park, 0};
        case S::draining_eof_RC: return {S::draining_eof_RC, A::drain_wbuf, 0};
        case S::draining_eof_RCW:
            return {S::draining_eof_RCW, A::drain_wbuf, 0};
        case S::closing_act: return {S::closing_act_C, A::defer_park, 0};
        case S::closing_act_W: return {S::closing_act_CW, A::defer_park, 0};
        case S::closing_act_C: return {S::closing_act_C, A::drain_wbuf, 0};
        case S::closing_act_CW: return {S::closing_act_CW, A::drain_wbuf, 0};
        case S::closing_act_R: return {S::closing_act_RC, A::defer_park, 0};
        case S::closing_act_RW: return {S::closing_act_RCW, A::defer_park, 0};
        case S::closing_act_RC: return {S::closing_act_RC, A::drain_wbuf, 0};
        case S::closing_act_RCW: return {S::closing_act_RCW, A::drain_wbuf, 0};
        case S::closing_eof: return {S::closing_eof_C, A::defer_park, 0};
        case S::closing_eof_W: return {S::closing_eof_CW, A::defer_park, 0};
        case S::closing_eof_C: return {S::closing_eof_C, A::drain_wbuf, 0};
        case S::closing_eof_CW: return {S::closing_eof_CW, A::drain_wbuf, 0};
        case S::closing_eof_R: return {S::closing_eof_RC, A::defer_park, 0};
        case S::closing_eof_RW: return {S::closing_eof_RCW, A::defer_park, 0};
        case S::closing_eof_RC: return {S::closing_eof_RC, A::drain_wbuf, 0};
        case S::closing_eof_RCW: return {S::closing_eof_RCW, A::drain_wbuf, 0};
        case S::fin_sent_act: return {S::fin_sent_act_C, A::defer_park, 0};
        case S::fin_sent_act_W: return {S::fin_sent_act_CW, A::defer_park, 0};
        case S::fin_sent_act_C: return {S::fin_sent_act_C, A::drain_wbuf, 0};
        case S::fin_sent_act_CW: return {S::fin_sent_act_CW, A::drain_wbuf, 0};
        case S::fin_sent_act_R: return {S::fin_sent_act_RC, A::defer_park, 0};
        case S::fin_sent_act_RW: return {S::fin_sent_act_RCW, A::defer_park, 0};
        case S::fin_sent_act_RC: return {S::fin_sent_act_RC, A::drain_wbuf, 0};
        case S::fin_sent_act_RCW:
            return {S::fin_sent_act_RCW, A::drain_wbuf, 0};
        case S::fin_sent_eof: return {S::fin_sent_eof_C, A::defer_park, 0};
        case S::fin_sent_eof_W: return {S::fin_sent_eof_CW, A::defer_park, 0};
        case S::fin_sent_eof_C: return {S::fin_sent_eof_C, A::drain_wbuf, 0};
        case S::fin_sent_eof_CW: return {S::fin_sent_eof_CW, A::drain_wbuf, 0};
        case S::fin_sent_eof_R: return {S::fin_sent_eof_RC, A::defer_park, 0};
        case S::fin_sent_eof_RW: return {S::fin_sent_eof_RCW, A::defer_park, 0};
        case S::fin_sent_eof_RC: return {S::fin_sent_eof_RC, A::drain_wbuf, 0};
        case S::fin_sent_eof_RCW:
            return {S::fin_sent_eof_RCW, A::drain_wbuf, 0};
        case S::closed_act: return {S::closed_act_C, A::defer_park, 0};
        case S::closed_act_C: return {S::closed_act_C, A::drain_wbuf, 0};
        case S::closed_eof: return {S::closed_eof_C, A::defer_park, 0};
        case S::closed_eof_C: return {S::closed_eof_C, A::drain_wbuf, 0};
        default: break;
        }
        break;
    case conn_event::peer_fin:
        switch (g) {
        case guard::wbuf_busy:
            switch (s) {
            default: break;
            }
            break;
        case guard::owed:
            switch (s) {
            case S::open_eof: return {S::open_eof_P, A::defer_peer_closed, 0};
            case S::open_eof_W:
                return {S::open_eof_PW, A::defer_peer_closed, 0};
            case S::open_eof_P: return {S::open_eof_P, A::close_graceful, 0};
            case S::open_eof_PW: return {S::open_eof_PW, A::close_graceful, 0};
            case S::draining_eof:
                return {S::draining_eof_P, A::defer_peer_closed, 0};
            case S::draining_eof_W:
                return {S::draining_eof_PW, A::defer_peer_closed, 0};
            case S::draining_eof_C:
                return {S::draining_eof_P, A::defer_peer_closed, 0};
            case S::draining_eof_CW:
                return {S::draining_eof_PW, A::defer_peer_closed, 0};
            case S::draining_eof_P:
                return {S::draining_eof_P, A::close_graceful, 0};
            case S::draining_eof_PW:
                return {S::draining_eof_PW, A::close_graceful, 0};
            case S::draining_eof_R:
                return {S::draining_eof_RP, A::defer_peer_closed, 0};
            case S::draining_eof_RW:
                return {S::draining_eof_RPW, A::defer_peer_closed, 0};
            case S::draining_eof_RC:
                return {S::draining_eof_RP, A::defer_peer_closed, 0};
            case S::draining_eof_RCW:
                return {S::draining_eof_RPW, A::defer_peer_closed, 0};
            case S::draining_eof_RP:
                return {S::draining_eof_RP, A::close_graceful, 0};
            case S::draining_eof_RPW:
                return {S::draining_eof_RPW, A::close_graceful, 0};
            case S::closing_eof: return {S::closing_eof, A::send_fin, 0};
            case S::closing_eof_W: return {S::closing_eof_W, A::send_fin, 0};
            case S::closing_eof_C: return {S::closing_eof_C, A::send_fin, 0};
            case S::closing_eof_CW: return {S::closing_eof_CW, A::send_fin, 0};
            case S::closing_eof_P: return {S::closing_eof_P, A::send_fin, 0};
            case S::closing_eof_PW: return {S::closing_eof_PW, A::send_fin, 0};
            case S::closing_eof_R: return {S::closing_eof_R, A::send_fin, 0};
            case S::closing_eof_RW: return {S::closing_eof_RW, A::send_fin, 0};
            case S::closing_eof_RC: return {S::closing_eof_RC, A::send_fin, 0};
            case S::closing_eof_RCW:
                return {S::closing_eof_RCW, A::send_fin, 0};
            case S::closing_eof_RP: return {S::closing_eof_RP, A::send_fin, 0};
            case S::closing_eof_RPW:
                return {S::closing_eof_RPW, A::send_fin, 0};
            case S::fin_sent_eof:
                return {S::fin_sent_eof, A::close_graceful, 0};
            case S::fin_sent_eof_W:
                return {S::fin_sent_eof_W, A::close_graceful, 0};
            case S::fin_sent_eof_C:
                return {S::fin_sent_eof_C, A::close_graceful, 0};
            case S::fin_sent_eof_CW:
                return {S::fin_sent_eof_CW, A::close_graceful, 0};
            case S::fin_sent_eof_P:
                return {S::fin_sent_eof_P, A::close_graceful, 0};
            case S::fin_sent_eof_PW:
                return {S::fin_sent_eof_PW, A::close_graceful, 0};
            case S::fin_sent_eof_R:
                return {S::fin_sent_eof_R, A::close_graceful, 0};
            case S::fin_sent_eof_RW:
                return {S::fin_sent_eof_RW, A::close_graceful, 0};
            case S::fin_sent_eof_RC:
                return {S::fin_sent_eof_RC, A::close_graceful, 0};
            case S::fin_sent_eof_RCW:
                return {S::fin_sent_eof_RCW, A::close_graceful, 0};
            case S::fin_sent_eof_RP:
                return {S::fin_sent_eof_RP, A::close_graceful, 0};
            case S::fin_sent_eof_RPW:
                return {S::fin_sent_eof_RPW, A::close_graceful, 0};
            default: break;
            }
            break;
        case guard::clear:
            switch (s) {
            case S::open_eof: return {S::open_eof, A::close_graceful, 0};
            case S::open_eof_W: return {S::open_eof_W, A::close_graceful, 0};
            case S::open_eof_P: return {S::open_eof_P, A::close_graceful, 0};
            case S::open_eof_PW: return {S::open_eof_PW, A::close_graceful, 0};
            case S::draining_eof:
                return {S::draining_eof, A::close_graceful, 0};
            case S::draining_eof_W:
                return {S::draining_eof_W, A::close_graceful, 0};
            case S::draining_eof_C:
                return {S::draining_eof_C, A::close_graceful, 0};
            case S::draining_eof_CW:
                return {S::draining_eof_CW, A::close_graceful, 0};
            case S::draining_eof_P:
                return {S::draining_eof_P, A::close_graceful, 0};
            case S::draining_eof_PW:
                return {S::draining_eof_PW, A::close_graceful, 0};
            case S::draining_eof_R:
                return {S::draining_eof_R, A::close_graceful, 0};
            case S::draining_eof_RW:
                return {S::draining_eof_RW, A::close_graceful, 0};
            case S::draining_eof_RC:
                return {S::draining_eof_RC, A::close_graceful, 0};
            case S::draining_eof_RCW:
                return {S::draining_eof_RCW, A::close_graceful, 0};
            case S::draining_eof_RP:
                return {S::draining_eof_RP, A::close_graceful, 0};
            case S::draining_eof_RPW:
                return {S::draining_eof_RPW, A::close_graceful, 0};
            case S::closing_eof: return {S::closing_eof, A::send_fin, 0};
            case S::closing_eof_W: return {S::closing_eof_W, A::send_fin, 0};
            case S::closing_eof_C: return {S::closing_eof_C, A::send_fin, 0};
            case S::closing_eof_CW: return {S::closing_eof_CW, A::send_fin, 0};
            case S::closing_eof_P: return {S::closing_eof_P, A::send_fin, 0};
            case S::closing_eof_PW: return {S::closing_eof_PW, A::send_fin, 0};
            case S::closing_eof_R: return {S::closing_eof_R, A::send_fin, 0};
            case S::closing_eof_RW: return {S::closing_eof_RW, A::send_fin, 0};
            case S::closing_eof_RC: return {S::closing_eof_RC, A::send_fin, 0};
            case S::closing_eof_RCW:
                return {S::closing_eof_RCW, A::send_fin, 0};
            case S::closing_eof_RP: return {S::closing_eof_RP, A::send_fin, 0};
            case S::closing_eof_RPW:
                return {S::closing_eof_RPW, A::send_fin, 0};
            case S::fin_sent_eof:
                return {S::fin_sent_eof, A::close_graceful, 0};
            case S::fin_sent_eof_W:
                return {S::fin_sent_eof_W, A::close_graceful, 0};
            case S::fin_sent_eof_C:
                return {S::fin_sent_eof_C, A::close_graceful, 0};
            case S::fin_sent_eof_CW:
                return {S::fin_sent_eof_CW, A::close_graceful, 0};
            case S::fin_sent_eof_P:
                return {S::fin_sent_eof_P, A::close_graceful, 0};
            case S::fin_sent_eof_PW:
                return {S::fin_sent_eof_PW, A::close_graceful, 0};
            case S::fin_sent_eof_R:
                return {S::fin_sent_eof_R, A::close_graceful, 0};
            case S::fin_sent_eof_RW:
                return {S::fin_sent_eof_RW, A::close_graceful, 0};
            case S::fin_sent_eof_RC:
                return {S::fin_sent_eof_RC, A::close_graceful, 0};
            case S::fin_sent_eof_RCW:
                return {S::fin_sent_eof_RCW, A::close_graceful, 0};
            case S::fin_sent_eof_RP:
                return {S::fin_sent_eof_RP, A::close_graceful, 0};
            case S::fin_sent_eof_RPW:
                return {S::fin_sent_eof_RPW, A::close_graceful, 0};
            default: break;
            }
            break;
        default: break;
        }
        break;
    case conn_event::fin_sent:
        switch (s) {
        case S::closing_act: return {S::fin_sent_act, A::none, 0};
        case S::closing_act_W: return {S::fin_sent_act_W, A::none, 0};
        case S::closing_act_C: return {S::fin_sent_act_C, A::none, 0};
        case S::closing_act_CW: return {S::fin_sent_act_CW, A::none, 0};
        case S::closing_act_R: return {S::fin_sent_act_R, A::none, 0};
        case S::closing_act_RW: return {S::fin_sent_act_RW, A::none, 0};
        case S::closing_act_RC: return {S::fin_sent_act_RC, A::none, 0};
        case S::closing_act_RCW: return {S::fin_sent_act_RCW, A::none, 0};
        case S::closing_eof: return {S::fin_sent_eof, A::none, 0};
        case S::closing_eof_W: return {S::fin_sent_eof_W, A::none, 0};
        case S::closing_eof_C: return {S::fin_sent_eof_C, A::none, 0};
        case S::closing_eof_CW: return {S::fin_sent_eof_CW, A::none, 0};
        case S::closing_eof_P: return {S::fin_sent_eof_P, A::none, 0};
        case S::closing_eof_PW: return {S::fin_sent_eof_PW, A::none, 0};
        case S::closing_eof_R: return {S::fin_sent_eof_R, A::none, 0};
        case S::closing_eof_RW: return {S::fin_sent_eof_RW, A::none, 0};
        case S::closing_eof_RC: return {S::fin_sent_eof_RC, A::none, 0};
        case S::closing_eof_RCW: return {S::fin_sent_eof_RCW, A::none, 0};
        case S::closing_eof_RP: return {S::fin_sent_eof_RP, A::none, 0};
        case S::closing_eof_RPW: return {S::fin_sent_eof_RPW, A::none, 0};
        default: break;
        }
        break;
    case conn_event::closed:
        switch (s) {
        case S::open_act: return {S::closed_act, A::none, 0};
        case S::open_act_W: return {S::closed_act, A::none, 0};
        case S::open_pau: return {S::closed_act, A::none, 0};
        case S::open_pau_W: return {S::closed_act, A::none, 0};
        case S::open_eof: return {S::closed_eof, A::none, 0};
        case S::open_eof_W: return {S::closed_eof, A::none, 0};
        case S::open_eof_P: return {S::closed_eof_P, A::none, 0};
        case S::open_eof_PW: return {S::closed_eof_P, A::none, 0};
        case S::draining_act: return {S::closed_act, A::none, 0};
        case S::draining_act_W: return {S::closed_act, A::none, 0};
        case S::draining_act_C: return {S::closed_act_C, A::none, 0};
        case S::draining_act_CW: return {S::closed_act_C, A::none, 0};
        case S::draining_act_R: return {S::closed_act, A::none, 0};
        case S::draining_act_RW: return {S::closed_act, A::none, 0};
        case S::draining_act_RC: return {S::closed_act_C, A::none, 0};
        case S::draining_act_RCW: return {S::closed_act_C, A::none, 0};
        case S::draining_pau: return {S::closed_act, A::none, 0};
        case S::draining_pau_W: return {S::closed_act, A::none, 0};
        case S::draining_pau_C: return {S::closed_act_C, A::none, 0};
        case S::draining_pau_CW: return {S::closed_act_C, A::none, 0};
        case S::draining_eof: return {S::closed_eof, A::none, 0};
        case S::draining_eof_W: return {S::closed_eof, A::none, 0};
        case S::draining_eof_C: return {S::closed_eof_C, A::none, 0};
        case S::draining_eof_CW: return {S::closed_eof_C, A::none, 0};
        case S::draining_eof_P: return {S::closed_eof_P, A::none, 0};
        case S::draining_eof_PW: return {S::closed_eof_P, A::none, 0};
        case S::draining_eof_R: return {S::closed_eof, A::none, 0};
        case S::draining_eof_RW: return {S::closed_eof, A::none, 0};
        case S::draining_eof_RC: return {S::closed_eof_C, A::none, 0};
        case S::draining_eof_RCW: return {S::closed_eof_C, A::none, 0};
        case S::draining_eof_RP: return {S::closed_eof_P, A::none, 0};
        case S::draining_eof_RPW: return {S::closed_eof_P, A::none, 0};
        case S::closing_act: return {S::closed_act, A::none, 0};
        case S::closing_act_W: return {S::closed_act, A::none, 0};
        case S::closing_act_C: return {S::closed_act_C, A::none, 0};
        case S::closing_act_CW: return {S::closed_act_C, A::none, 0};
        case S::closing_act_R: return {S::closed_act, A::none, 0};
        case S::closing_act_RW: return {S::closed_act, A::none, 0};
        case S::closing_act_RC: return {S::closed_act_C, A::none, 0};
        case S::closing_act_RCW: return {S::closed_act_C, A::none, 0};
        case S::closing_eof: return {S::closed_eof, A::none, 0};
        case S::closing_eof_W: return {S::closed_eof, A::none, 0};
        case S::closing_eof_C: return {S::closed_eof_C, A::none, 0};
        case S::closing_eof_CW: return {S::closed_eof_C, A::none, 0};
        case S::closing_eof_P: return {S::closed_eof_P, A::none, 0};
        case S::closing_eof_PW: return {S::closed_eof_P, A::none, 0};
        case S::closing_eof_R: return {S::closed_eof, A::none, 0};
        case S::closing_eof_RW: return {S::closed_eof, A::none, 0};
        case S::closing_eof_RC: return {S::closed_eof_C, A::none, 0};
        case S::closing_eof_RCW: return {S::closed_eof_C, A::none, 0};
        case S::closing_eof_RP: return {S::closed_eof_P, A::none, 0};
        case S::closing_eof_RPW: return {S::closed_eof_P, A::none, 0};
        case S::fin_sent_act: return {S::closed_act, A::none, 0};
        case S::fin_sent_act_W: return {S::closed_act, A::none, 0};
        case S::fin_sent_act_C: return {S::closed_act_C, A::none, 0};
        case S::fin_sent_act_CW: return {S::closed_act_C, A::none, 0};
        case S::fin_sent_act_R: return {S::closed_act, A::none, 0};
        case S::fin_sent_act_RW: return {S::closed_act, A::none, 0};
        case S::fin_sent_act_RC: return {S::closed_act_C, A::none, 0};
        case S::fin_sent_act_RCW: return {S::closed_act_C, A::none, 0};
        case S::fin_sent_eof: return {S::closed_eof, A::none, 0};
        case S::fin_sent_eof_W: return {S::closed_eof, A::none, 0};
        case S::fin_sent_eof_C: return {S::closed_eof_C, A::none, 0};
        case S::fin_sent_eof_CW: return {S::closed_eof_C, A::none, 0};
        case S::fin_sent_eof_P: return {S::closed_eof_P, A::none, 0};
        case S::fin_sent_eof_PW: return {S::closed_eof_P, A::none, 0};
        case S::fin_sent_eof_R: return {S::closed_eof, A::none, 0};
        case S::fin_sent_eof_RW: return {S::closed_eof, A::none, 0};
        case S::fin_sent_eof_RC: return {S::closed_eof_C, A::none, 0};
        case S::fin_sent_eof_RCW: return {S::closed_eof_C, A::none, 0};
        case S::fin_sent_eof_RP: return {S::closed_eof_P, A::none, 0};
        case S::fin_sent_eof_RPW: return {S::closed_eof_P, A::none, 0};
        default: break;
        }
        break;
    }
    return {s, A::none, 0};
}
// ===== END GENERATED =====

// The payloads a state carries: data, not part of which state it is, and
// structurally absent where the state cannot have it.
//   stamp_ms  One slot, read two ways, because the two uses never coexist (a
//             paused connection is never closing). In a read=paused state: when
//             io_read was dropped. In closing/fin_sent: when the close was
//             parked. Everywhere else it is zero.
//   budget    The input a graceful close still owes the peer: the bytes
//             buffered and unserved when the close was first requested,
//             measured once.
//             open has none (there is no close to owe it to), draining always
//             has one, closing/fin_sent/closed may. Negative means "not
//             measured yet".
struct conn_state {
    conn_state_id id = conn_state_id::open_act;
    int64_t       stamp_ms = 0;
    int64_t       budget = -1;

    conn_phase  phase() const noexcept { return phase_of(id); }
    read_mode   read() const noexcept { return read_of(id); }
    bool        write_armed() const noexcept { return write_armed_of(id); }
    // A drain_input_then_close() serving round is on the stack. Read-side
    // backpressure does not apply inside one: pausing there is what made a
    // close requested while the connection was read-paused serve nothing, park,
    // and FIN over the requests already sitting in rbuf.
    bool        in_round() const noexcept { return in_round_of(id); }
    close_round round() const noexcept { return round_of(id); }

    // The paused payload: when io_read was dropped (zero unless paused).
    int64_t paused_at_ms() const noexcept {
        return read() == read_mode::paused ? stamp_ms : 0;
    }
    // The close-phase payload: when the close was parked (zero before that).
    int64_t close_started_at_ms() const noexcept {
        const conn_phase p = phase();
        const bool closing = p == conn_phase::closing ||
                             p == conn_phase::fin_sent;
        return closing ? stamp_ms : 0;
    }
    // The budget, readable from draining onward; open has no budget to read.
    std::optional<int64_t> close_input_bytes() const noexcept {
        if (phase() == conn_phase::open || budget < 0) return std::nullopt;
        return budget;
    }
};

// What a transition's effects may need from the world.
struct conn_inputs {
    int64_t now = 0;
    int64_t rbuf_readable = 0;   // bytes buffered in rbuf (measures the budget)
    int64_t dealt = 0;           // bytes a serving round took off the budget
};

namespace conn_sm {

inline bool is_closing(const conn_state& s) noexcept {
    const conn_phase p = s.phase();
    return p == conn_phase::closing || p == conn_phase::fin_sent;
}
// Nothing left to park: FIN is out, or the connection is gone.
inline bool is_done(const conn_state& s) noexcept {
    const conn_phase p = s.phase();
    return p == conn_phase::fin_sent || p == conn_phase::closed;
}
// Whether read-side backpressure may act: only while the read side is still
// active. A paused connection has nothing left to pause, and an eof connection
// has no pause transition in the generated table -- pretending it does makes
// pause_read() silently fail while the caller returns as if it succeeded.
// Not once a close is parked either, and not inside a serving round.
inline bool backpressure_applies(const conn_state& s) noexcept {
    const conn_phase p = s.phase();
    const bool may_pause = (p == conn_phase::open ||
                            p == conn_phase::draining) &&
                           s.read() == read_mode::active;
    return may_pause && !s.in_round();
}
// Whether a state carries the stamp payload.
inline bool carries_stamp(conn_state_id id) noexcept {
    const conn_phase p = phase_of(id);
    return read_of(id) == read_mode::paused || p == conn_phase::closing ||
           p == conn_phase::fin_sent;
}

// Apply one cell of the generated table and its payload effects. The table
// decides whether a payload moves; this decides what it moves to.
inline conn_step step(conn_state& s, conn_event e, guard g,
                      const conn_inputs& in,
                      read_resume* resumed = nullptr) noexcept {
    const conn_step t = transition(s.id, e, g);
    // The common answer, on the per-frame path: nothing moves and nothing is
    // owed. Every such cell is inert in the table, so skipping the payload
    // bookkeeping below changes nothing but the cost.
    if (t.next == s.id && t.fx == 0) return t;
    const int64_t old_stamp = s.stamp_ms;
    s.id = t.next;
    if (!carries_stamp(s.id)) s.stamp_ms = 0;
    if ((t.fx & conn_fx::resume) != 0 && resumed != nullptr) {
        resumed->resumed = true;
        resumed->paused_for_ms = old_stamp != 0 ? in.now - old_stamp : 0;
    }
    if ((t.fx & conn_fx::stamp) != 0) s.stamp_ms = in.now != 0 ? in.now : 1;
    if ((t.fx & conn_fx::measure) != 0 && s.budget < 0)
        s.budget = in.rbuf_readable;
    // Clamped at zero, never negative: negative is the "not measured yet"
    // sentinel, and an exhausted budget that read as unmeasured let a later
    // close request re-measure it and hand a peer that keeps sending a fresh
    // budget -- the very thing the budget exists to prevent.
    if ((t.fx & conn_fx::charge) != 0 && in.dealt > 0)
        s.budget = std::max<int64_t>(0, s.budget - in.dealt);
    return t;
}

// ----- read side -----

// Take io_read away. False when it may not (already paused, peer FIN seen,
// closed, parked, or inside a serving round): the caller does nothing.
inline bool on_pause(conn_state& s, int64_t now) noexcept {
    conn_inputs in; in.now = now;
    const conn_state_id before = s.id;
    step(s, conn_event::pause, guard::none, in);
    return s.id != before;
}

inline read_resume on_resume(conn_state& s, int64_t now) noexcept {
    conn_inputs in; in.now = now;
    read_resume r;
    step(s, conn_event::resume, guard::none, in, &r);
    return r;
}

// recv() returned 0.
inline void on_eof(conn_state& s) noexcept {
    step(s, conn_event::eof, guard::none, conn_inputs{});
}

// ----- write side -----

// Target-state, not a toggle. False when nothing changed (or the connection is
// gone, where write interest means nothing).
inline bool on_set_write(conn_state& s, bool armed) noexcept {
    // The flag already says what the caller wants -- the answer on all but the
    // first send of a burst -- so skip the table lookup. (Both cells are
    // inert.)
    if (s.write_armed() == armed) return false;
    const conn_state_id before = s.id;
    const conn_event e = armed ? conn_event::write_on : conn_event::write_off;
    step(s, e, guard::none, conn_inputs{});
    return s.id != before;
}

// The I/O readiness interest set this state asks for. The only place it is
// derived.
inline uint32_t interest(const conn_state& s) noexcept {
    uint32_t ev = 0;
    if (s.read() == read_mode::active) ev |= io_read;
    if (s.write_armed()) ev |= io_write;
    return ev;
}

// ----- close protocol -----

// A graceful close that parks now (close_conn graceful, idle timeout).
// Idempotent: once closed or FINed there is nothing left to park. Entering
// closing resumes a paused connection -- the combination is not a state.
inline close_step on_graceful(conn_state& s, int64_t now) noexcept {
    conn_inputs in; in.now = now;
    close_step st;
    st.action = step(s, conn_event::graceful, guard::none, in,
                     &st.resume).action;
    return st;
}

// A public close (close_connection / stop_gracefully): serve buffered input
// first, so answers to already-arrived requests still reach the peer. Resumes
// a paused connection, because serving the backlog is the whole point.
inline close_step on_request(conn_state& s, const conn_facts& f,
                             int64_t now) noexcept {
    conn_inputs in;
    in.now = now;
    in.rbuf_readable = static_cast<int64_t>(f.rbuf_readable);
    close_step st;
    st.action = step(s, conn_event::request, guard::none, in,
                     &st.resume).action;
    return st;
}

// Bracket a serving round. A no-op outside draining/closing, where a round
// cannot exist.
inline void on_round_begin(conn_state& s) noexcept {
    // requires: reads are not paused -- on_request resumed them.
    assert(s.read() != read_mode::paused);
    step(s, conn_event::round_begin, guard::none, conn_inputs{});
}
inline void on_round_end(conn_state& s) noexcept {
    step(s, conn_event::round_end, guard::none, conn_inputs{});
}

// A serving round finished. served is the frame count, dealt the bytes this
// round took off the budget.
inline close_action on_input_drained(conn_state& s, const conn_facts& f,
                                     int served,
                                     int64_t dealt) noexcept {
    // requires: a close was requested (on_request measured the budget).
    assert(is_done(s) || s.budget >= 0);
    // The guard needs the budget as this round leaves it; the table's `charge`
    // effect then applies the same subtraction to the payload.
    const bool charge = served > 0 && dealt > 0;
    const int64_t left =
        charge ? std::max<int64_t>(0, s.budget - dealt) : s.budget;
    const guard g =
        input_guard(served > 0, !f.rbuf_empty, left > 0, f.pending > 0);
    conn_inputs in; in.dealt = dealt;
    return step(s, conn_event::input_drained, g, in).action;
}

// Re-decide after the input-defer hand-off failed: drain_input is off the table
// and served was > 0, so what remains is the park decision.
inline close_action on_input_defer_failed(conn_state& s) noexcept {
    // requires: on_input_drained just answered defer_drain_input.
    assert(s.budget >= 0);
    return step(s, conn_event::input_defer_failed, guard::none,
                conn_inputs{}).action;
}

// What to do after a wbuf drain. dead/error end the connection; stalled leaves
// the rest to a later io_write; drained means wbuf is empty and the close
// decision (FIN or otherwise) is made by the caller.
inline close_action on_drain_result(drain_outcome r) noexcept {
    if (r == drain_outcome::error || r == drain_outcome::dead)
        return close_action::close_abort;
    if (r == drain_outcome::drained) return close_action::drain_complete;
    return close_action::none;  // stalled
}

// The peer FINed (read is already eof). A productive wbuf means it is not our
// turn yet: the caller parks, handle_write resumes this once the bytes are out.
// defer_peer_closed spends the one allowed queue round waiting for replies to
// land; otherwise FIN (if we are closing) or tear down.
inline close_action on_peer_fin(conn_state& s, const conn_facts& f) noexcept {
    assert(s.read() == read_mode::eof);
    const guard g = peer_guard(f.wbuf_empty, f.pending > 0);
    return step(s, conn_event::peer_fin, g, conn_inputs{}).action;
}

// shutdown(SHUT_WR) succeeded.
inline void on_fin_sent(conn_state& s) noexcept {
    assert(s.phase() == conn_phase::closing);
    step(s, conn_event::fin_sent, guard::none, conn_inputs{});
}

// Teardown. True the first time only. Normalises everything a dead connection
// must not claim: no write interest, no round, no pause.
inline bool on_closed(conn_state& s) noexcept {
    const bool first = s.phase() != conn_phase::closed;
    step(s, conn_event::closed, guard::none, conn_inputs{});
    return first;
}

}  // namespace conn_sm

// The machine a connection owns: the pure state above, its published phase,
// the cross-thread request channel, and a read-only view of the buffers the
// decisions are taken against (set once by attach()).
class conn_machine {
 public:
    conn_machine() noexcept = default;
    conn_machine(const conn_machine&) = delete;
    conn_machine& operator=(const conn_machine&) = delete;

    void attach(ring_buffer* wbuf, ring_buffer* rbuf,
                std::atomic<size_t>* pending_bytes) noexcept {
        wbuf_ = wbuf;
        rbuf_ = rbuf;
        pending_bytes_ = pending_bytes;
    }

    // ---- readable from any thread ----

    conn_phase published_phase() const noexcept {
        return static_cast<conn_phase>(pub_.load(std::memory_order_acquire));
    }
    // A graceful close has been parked: submissions are refused from here on,
    // but the peer keeps reading what we owe it.
    bool closing() const noexcept {
        const conn_phase p = published_phase();
        return p == conn_phase::closing || p == conn_phase::fin_sent;
    }
    bool closed() const noexcept {
        return published_phase() == conn_phase::closed;
    }
    // closing or closed: what send_to, the queued send and the owner-thread
    // fast path all ask, in one load, so they cannot disagree about it.
    bool refuses_sends() const noexcept {
        return published_phase() >= conn_phase::closing;
    }

    // ---- cross-thread request channel ----
    //
    // Close requests this connection has accepted. Non-zero for the rest of its
    // life once one is queued. The owner-thread send_to() fast path falls back
    // to the queued path while this is non-zero, so a send issued after
    // close_connection() keeps the existing queue order (and its existing drop)
    // instead of overtaking it. Counted before the queue attempt, not after it:
    // a handler already running on the owner thread could otherwise pass the
    // fast-path check in that window and write ahead of a close that was
    // already queued (R9-4). Returns true only for the first request: repeated
    // close_connection() must not queue a second close_task. The count is never
    // given back: a request the queue refused is still honoured -- by
    // post_close_wanted's tick sweep for a full queue, or by shutdown's cleanup
    // when the reactor or server has stopped accepting -- so the connection is
    // closing from then on either way.
    bool note_close_request() noexcept {
        return close_requests_.fetch_add(1, std::memory_order_release) == 0;
    }
    bool close_request_pending() const noexcept {
        return close_requests_.load(std::memory_order_acquire) != 0;
    }
    // A close the queue refused. The tick sweep honours it, so a close request
    // is never lost to a full queue.
    void post_close_wanted() noexcept {
        close_wanted_.store(true, std::memory_order_release);
    }
    // Consumes the flag; true if it was set.
    bool take_close_wanted() noexcept {
        return close_wanted_.load(std::memory_order_acquire) &&
               close_wanted_.exchange(false, std::memory_order_acq_rel);
    }
    bool close_wanted_pending() const noexcept {
        return close_wanted_.load(std::memory_order_acquire);
    }

    // ---- reactor thread only ----

    const conn_state& state() const noexcept { return st_; }
    bool fin_sent() const noexcept {
        return st_.phase() == conn_phase::fin_sent;
    }
    bool read_paused() const noexcept {
        return st_.read() == read_mode::paused;
    }
    // The peer's FIN has been seen (recv returned 0). Set once, in handle_read;
    // handle_write consults it to finish a parked close deterministically the
    // moment the drain completes, instead of waiting for a spurious io_read.
    bool peer_closed() const noexcept { return st_.read() == read_mode::eof; }
    bool write_armed() const noexcept { return st_.write_armed(); }
    bool backpressure_applies() const noexcept {
        return conn_sm::backpressure_applies(st_);
    }
    int64_t close_started_at_ms() const noexcept {
        return st_.close_started_at_ms();
    }
    bool wbuf_empty() const noexcept { return !wbuf_ || wbuf_->empty(); }
    uint32_t interest() const noexcept { return conn_sm::interest(st_); }

    // ---- events ----

    bool on_pause(int64_t now) noexcept {
        const bool r = conn_sm::on_pause(st_, now);
        commit();
        return r;
    }
    read_resume on_resume(int64_t now) noexcept {
        const read_resume r = conn_sm::on_resume(st_, now);
        commit();
        return r;
    }
    void on_eof() noexcept { conn_sm::on_eof(st_); commit(); }
    bool on_set_write(bool armed) noexcept {
        const bool r = conn_sm::on_set_write(st_, armed);
        commit();
        return r;
    }

    close_step on_graceful(int64_t now) noexcept {
        const close_step r = conn_sm::on_graceful(st_, now);
        commit();
        return r;
    }
    close_step on_request(int64_t now) noexcept {
        const close_step r = conn_sm::on_request(st_, facts(), now);
        commit();
        return r;
    }
    void on_round_begin() noexcept { conn_sm::on_round_begin(st_); commit(); }
    void on_round_end() noexcept { conn_sm::on_round_end(st_); commit(); }
    close_action on_input_drained(int served, int64_t dealt) noexcept {
        const close_action a =
            conn_sm::on_input_drained(st_, facts(), served, dealt);
        commit();
        return a;
    }
    close_action on_input_defer_failed() noexcept {
        const close_action a = conn_sm::on_input_defer_failed(st_);
        commit();
        return a;
    }
    close_action on_peer_fin() noexcept {
        const close_action a = conn_sm::on_peer_fin(st_, facts());
        commit();
        return a;
    }
    void on_fin_sent() noexcept { conn_sm::on_fin_sent(st_); commit(); }
    // True the first time; the arbiter that makes teardown idempotent.
    bool on_closed() noexcept {
        const bool r = conn_sm::on_closed(st_);
        commit();
        return r;
    }
    // A connection the reactor refused before it ever served: same terminal
    // transition, named for what the caller means.
    void on_rejected() noexcept { on_closed(); }

 private:
    conn_facts facts() const noexcept {
        conn_facts f;
        f.wbuf_empty = !wbuf_ || wbuf_->empty();
        f.rbuf_empty = !rbuf_ || rbuf_->empty();
        f.rbuf_readable = rbuf_ ? rbuf_->readable() : 0;
        f.pending = pending_bytes_
                        ? pending_bytes_->load(std::memory_order_relaxed) : 0;
        return f;
    }
    // Every transition ends here: the phase other threads read is the one the
    // reactor now has. There is nothing else to check -- a state the machine
    // cannot be in has no enumerator.
    void commit() noexcept {
        pub_.store(static_cast<uint8_t>(st_.phase()),
                   std::memory_order_release);
    }

    conn_state              st_;
    std::atomic<uint8_t>    pub_{static_cast<uint8_t>(conn_phase::open)};
    std::atomic<uint32_t>   close_requests_{0};
    std::atomic<bool>       close_wanted_{false};
    ring_buffer*            wbuf_ = nullptr;
    ring_buffer*            rbuf_ = nullptr;
    std::atomic<size_t>*    pending_bytes_ = nullptr;
};

// ==================== Connection ====================
struct connection;

namespace detail {
void release_connection_buffers(connection* c) noexcept;
}

struct connection {
    uint64_t    id    = 0;
    int         fd    = -1;
    std::string peer;
    sub_reactor* owner = nullptr;

    // Owned by the reactor thread; nothing below here is touched from
    // elsewhere.
    //
    // Last time a byte arrived from this peer, not last time a frame was
    // completed: an idle deadline is a promise about silence, and a peer
    // dribbling one large frame over a slow link is not silent. Initialised
    // from the accept timestamp (handle_task) and refreshed only where bytes
    // arrive (handle_read); parsing does not touch it, so a frame that
    // completes late cannot extend the deadline.
    // Consequence: a peer that sends bytes which never complete a frame is not
    // idle-reclaimed. It is bounded by frame_assembly_timeout_ms instead (see
    // do_tick), by rbuf (a frame larger than rbuf_capacity is closed as
    // incomplete), and by TCP keepalive.
    int64_t    last_recv_ms = 0;
    // Timestamp of the first byte of the frame being assembled; 0 means no
    // frame is in progress. Set for both halves: a header that has not fully
    // arrived, and a payload that has not finished arriving. Later bytes do not
    // refresh it, so the deadline derived from it (this field plus
    // frame_assembly_timeout_ms, see do_tick) measures how long the frame has
    // been incomplete, not how long the peer has been quiet. Paused intervals
    // are added back on resume (see conn_machine::on_resume), so it measures
    // the time the peer had to complete the frame, not the time the server
    // spent not reading it.
    int64_t    frame_started_at_ms = 0;
    // Inbound bytes that have arrived but not been parsed: a partial frame plus
    // whatever complete frames came in the same read. Reactor-thread-only.
    ring_buffer rbuf;
    // Outbound bytes, whole frames only. Nothing is appended until a frame is
    // complete, which is what lets send_frame_remain below name a single frame.
    ring_buffer wbuf;
    // Last time the drain moved bytes out of wbuf. The idle sweep uses it
    // together with last_recv_ms: while paused there may be no inbound bytes,
    // but a peer that is still reading is not idle.
    int64_t    last_drain_progress_ms = 0;
    // Bytes of the frame at the head of wbuf that have not reached the kernel.
    // wbuf only ever receives whole frames, so the head is either inside
    // exactly one frame or exactly at a frame boundary; this field says which,
    // so the drain can count a frame when its last byte leaves instead of when
    // it is queued. Reactor-thread-only, like wbuf itself.
    size_t      send_frame_remain = 0;
    // -------- accounting for the close protocol --------
    // Everything that decides what the connection may do next -- phase,
    // read pause, peer FIN, write interest, the close rounds -- lives in `sm`.
    // What is kept here is accounting, not state:
    // Bytes this connection's handle_read() has taken off the socket since
    // drain_input_then_close() zeroed it, which is always either nobody or the
    // graceful close: it is how a round can be charged for input that arrived
    // *during* the round. Reactor-thread-only, like close_input_bytes.
    size_t     drain_read_bytes = 0;
    // The connection's one state machine (see conn_machine).
    conn_machine sm;

    // Shared across threads from here down:
    // admission credit for output: bytes reserved and not yet handed to the
    // kernel, whether they are still sitting in a queued send task or already
    // sitting in wbuf. It is one number covering both because neither one alone
    // says whether the peer is being kept up with.
    //
    // Lifecycle, which has to be read as the three places it is touched rather
    // than the one place it happens to stay level:
    //   1. reserve -- enqueueing a frame adds its length (PONG included);
    //   2. migrate -- moving a frame from a queued task into wbuf changes
    //                 nothing, and that is the only reason some paths nearby
    //                 do not visibly adjust it;
    //   3. release -- subtracting what was actually written, what was dropped
    //                 whole (capacity reject, closing connection, refused
    //                 PONG), and what was still unsent when we tore down.
    //
    // Every release runs on the connection's owning reactor, so release/release
    // never races. Reserving races between application threads and that same
    // reactor's PONG path, and relaxed is enough for all of it: nothing
    // non-atomic is published through this counter, the frame itself crosses
    // under pending_mutex_, and RMW already guarantees no update is lost --
    // which is the property that matters, because a lost decrement is a
    // permanent leak and a visible one in any watermark built on top.
    // Ordering past that would only buy freshness, and freshness is not
    // something this number can promise anyway: it is a best-effort ceiling,
    // so reading a stale value costs one refused frame, never correctness.
    std::atomic<size_t> pending_bytes{0};
    // Worker-owned continuation after a parsing budget.
    bool read_pending = false;
    // The readiness mask the backend currently holds for this fd (io_read |
    // io_write subset), tracked so apply_interest() can skip a backend MOD that
    // would change nothing. Written only where this reactor updates the
    // backend for the fd: the ADD at accept and apply_interest().
    // Reactor-thread-only.
    uint32_t registered_events = 0;
    // True when apply_interest() removed this fd from epoll via EPOLL_CTL_DEL
    // instead of leaving a MOD events=0 registration that still reports HUP.
    bool epoll_detached = false;
    // H-mode only: EPOLLHUP observed while an RX slot was in flight, so fd
    // stays detached from epoll until release_rx_slot() re-arms interest.
    bool epoll_hup_quiesced = false;
    connection* read_next = nullptr;
    connection* read_prev = nullptr;
    admission_ticket admission;
    // G4 T-mode TX slot / retire bookkeeping (owner reactor thread only;
    // always present so class layout is independent of build macros).
    int32_t     tx_slot_index = -1;       // active TX slot, -1 = Idle
    // Connection-level close barrier covering both TX and RX slots (G4/G5).
    bool        tx_retiring = false;      // close deferred for slot settle
    bool        tx_close_graceful = false;  // saved graceful flag for teardown
    char        tx_close_reason[64] = {0};  // saved close cause for final close
    uint8_t     tx_eintr_retries = 0;     // bounded -EINTR re-applies in window
    connection* retire_next = nullptr;
    connection* retire_prev = nullptr;
    connection* tx_def_next = nullptr;
    connection* tx_def_prev = nullptr;
    bool        tx_deferred = false;      // on sub_reactor tx_deferred list
    // G5 H-mode RX slot / deferral / close-fold bookkeeping (owner thread).
    int32_t     rx_slot_index = -1;       // active RX slot, -1 = none
    bool        rx_deferred = false;      // on sub_reactor rx_deferred list
    connection* rx_def_next = nullptr;
    connection* rx_def_prev = nullptr;
    int         rx_win_bytes_left = 65536;
    int         rx_win_frames_left = 256;
    bool        rx_fold_active = false;   // close round folding 1 in-flight RX
    size_t      rx_fold_queued_before = 0;
    int         rx_fold_served_base = 0;
    int         rx_fold_frames_left = 256;
    int         rx_fold_bytes_left = 65536;
    uint8_t     rx_eagain_streak = 0;

    ~connection() noexcept {
        // Return pooled ring storage before the ring_buffer members run their
        // own destructors. detach() leaves them empty, so nothing is freed
        // twice. The pool accepts returns from any thread: the last shared_ptr
        // can be dropped by a caller thread.
        detail::release_connection_buffers(this);
        // Backstop: close at most once. The normal path already leaves fd at
        // -1.
        if (fd >= 0) {
            ::close(fd); fd = -1;
        }
    }

    // -------- debug state invariants --------
    // conn_state_id carries the connection phase, read/write interest and close
    // round in one closed enum. These checks cover its composition with state
    // outside that enum: descriptor ownership, the reactor-only continuation
    // links and wbuf. The illegal combinations are the ones that have caused
    // bugs here: a paused read left on the continuation list (spin), a peer FIN
    // mistaken for "no reply owed" (FIN over answers), a FIN sent over buffered
    // output (truncated stream), and interest/continuations left on a detached
    // fd (stale events on a recycled descriptor).
    //
    // Pure: reads the machine and those external fields, changes nothing, and
    // stays compiled so a suite need not depend on a debug build. A null return
    // means legal. Deliberately legal intermediates include a detached fd
    // before the closed phase (rejected-connection rollback), a paused
    // connection being torn down, io_write still armed just after our FIN, a
    // close drain whose second request has set closing, and a drain whose
    // handler tore the connection down. In the last case in_round remains set
    // until handle_read returns, even though the descriptor is already gone.
    const char* state_violation() const noexcept {
        const bool closing = sm.closing();
        if (fd < 0) {
            if (sm.write_armed())
                return "write interest survives the descriptor";
            if (read_pending)
                return "read continuation survives the descriptor";
            if (closing) return "closing survives the descriptor";
            return nullptr;
        }
        if (sm.read_paused()) {
            if (sm.peer_closed())
                return "read paused after the peer's FIN";
            if (read_pending)
                return "paused connection left on the read continuation list";
            if (sm.state().in_round())
                return "close drain serving a read-paused connection";
        }
        // "FIN sent without a closing connection" is not a reachable state in
        // this machine: fin_sent() *is* the fin_sent phase, and closing() is
        // true for that phase by construction. The invariant worth guarding is
        // the one below -- a FIN may not follow bytes still in wbuf.
        if (sm.fin_sent() && !sm.wbuf_empty())
            return "bytes buffered after our FIN";
        return nullptr;
    }

    // The aborting form; compiled out entirely under NDEBUG. Call sites use
    // state_guard so every exit of a transition is covered.
    void check_invariants() const noexcept {
#ifndef NDEBUG
        if (const char* why = state_violation()) {
            std::fprintf(stderr,
                         "connection state invariant violated (id=%" PRIu64
                         "): %s\n",
                         static_cast<uint64_t>(id), why);
            std::abort();
        }
#endif
    }
};

// One closed connection, held until its close callback has run. The conn is
// kept here on purpose: a deferred callback must not observe a connection that
// has already been destroyed, and peer/reason are copied out because the
// caller's `reason` is borrowed for that one call.
struct closed_conn {
    std::shared_ptr<connection> conn;
    uint64_t              id     = 0;
    std::string           peer;
    const char*           reason = "";
};

// ==================== Connection table ====================
// One reactor's live connections plus a one-bit-per-bucket index of where they
// are. The map is pre-sized for max_connections, so a reactor configured for
// far more connections than it holds must not walk every empty bucket: the
// sweep asks for the next populated bucket instead. Keeping the index here, on
// insert and erase, is the point -- the invariant lives in one class rather
// than at every map call site. A rehash moves every bucket and invalidates the
// index; the sweep's ensure() rebuilds it, and a failed rebuild leaves it
// unusable so the sweep falls back to scanning bucket by bucket.
class conn_table {
 public:
    using map_type = std::unordered_map<uint64_t, std::shared_ptr<connection>>;
    using iterator = map_type::iterator;
    using local_iterator = map_type::local_iterator;

    void reserve(size_t n) {
        map_.reserve(n);
        ensure();
    }

    // Copies the shared_ptr, like the map assignment this replaces, and may
    // throw on allocation; the accept path already owns the rollback.
    void insert(uint64_t id, const std::shared_ptr<connection>& c) {
        const size_t buckets = map_.bucket_count();
        map_[id] = c;
        if (map_.bucket_count() != buckets)
            invalidate();  // a rehash moved every bucket
        else
            mark(id);
    }

    iterator find(uint64_t id) noexcept { return map_.find(id); }
    iterator begin() noexcept { return map_.begin(); }
    iterator end() noexcept { return map_.end(); }
    size_t size() const noexcept { return map_.size(); }
    bool empty() const noexcept { return map_.empty(); }
    size_t bucket_count() const noexcept { return map_.bucket_count(); }

    void clear() noexcept {
        map_.clear();
        invalidate();
    }

    void erase(uint64_t id) noexcept {
        const iterator it = map_.find(id);
        if (it == map_.end()) return;
        const size_t b = map_.bucket(id);
        map_.erase(it);
        prune(b);
    }

    // Teardown keeps the value alive after the entry is gone: the close
    // callback runs on a stack that no longer holds the map.
    std::shared_ptr<connection> take(uint64_t id) noexcept {
        const iterator it = map_.find(id);
        if (it == map_.end()) return {};
        const size_t b = map_.bucket(id);
        std::shared_ptr<connection> keep = std::move(it->second);
        map_.erase(it);
        prune(b);
        return keep;
    }

    // ---- sweep side ----
    void ensure() noexcept {
        if (covered_ != map_.bucket_count()) rebuild();
    }
    bool usable() const noexcept {
        return !bits_.empty() && covered_ == map_.bucket_count();
    }
    // The first populated bucket at or after `bucket`, or bucket_count() when
    // there is none. Stale bits found on the way are cleared. The caller checks
    // usable() first; without it this returns `bucket` unchanged.
    size_t next_used(size_t bucket) noexcept {
        if (!usable() || bucket >= covered_) return bucket;
        size_t wi = bucket >> 6;
        uint64_t word = bits_[wi] & (~uint64_t{0} << (bucket & 63));
        for (;;) {
            while (word != 0) {
                const size_t found =
                    wi * 64 + static_cast<size_t>(__builtin_ctzll(word));
                if (found >= covered_) return covered_;
                if (map_.begin(found) != map_.end(found)) return found;
                bits_[wi] &= ~(uint64_t{1} << (found & 63));
                word &= word - 1;  // this bit was stale; keep scanning
            }
            if (++wi >= bits_.size()) return covered_;
            word = bits_[wi];
        }
    }
    local_iterator bucket_begin(size_t b) noexcept { return map_.begin(b); }
    local_iterator bucket_end(size_t b) noexcept { return map_.end(b); }

 private:
    void invalidate() noexcept {
        bits_.clear();
        covered_ = 0;
    }

    void rebuild() noexcept {
        try {
            const size_t buckets = map_.bucket_count();
            std::vector<uint64_t> fresh((buckets + 63) / 64, 0);
            for (const auto& kv : map_) {
                const size_t b = map_.bucket(kv.first);
                if (b < buckets) fresh[b >> 6] |= uint64_t{1} << (b & 63);
            }
            bits_.swap(fresh);
            covered_ = buckets;
        } catch (...) {
            invalidate();
        }
    }

    void mark(uint64_t id) noexcept {
        if (!usable()) return;
        const size_t b = map_.bucket(id);
        if (b < covered_)
            bits_[b >> 6] |= uint64_t{1} << (b & 63);
    }

    void prune(size_t b) noexcept {
        if (!usable() || b >= covered_) return;
        if (map_.begin(b) == map_.end(b))
            bits_[b >> 6] &= ~(uint64_t{1} << (b & 63));
    }

    map_type map_;
    std::vector<uint64_t> bits_;  // one bit per bucket
    size_t covered_ = 0;          // bucket_count bits_ was built for
};

// ==================== Sweep cursor ====================
// One reactor's position in a sliced deadline-sweep cycle. A cycle visits
// every live connection once per tick_ms; the cursor owns where the cycle is,
// how it divides the period, when the next slice is due, and both ways to
// walk the table (the bucket index, and the bounded bucket scan used when the
// index is unusable). The table owns the storage and the index.
//
// A slice stops only at a bucket boundary. That is the finest checkpoint that
// survives between slices: the connections a slice selects are closed before
// the next slice runs, so no iterator into the table may outlive its slice.
// The overshoot is therefore one bucket's chain, not one slice's worth.
class sweep_cursor {
 public:
    sweep_cursor(conn_table& table, int tick_ms) noexcept
        : table_(table), tick_ms_(tick_ms) {}

    // The first slice is due one tick from here, matching the period the
    // loop's epoll_wait timeout is computed against.
    void begin(int64_t now) noexcept { next_due_ms_ = now + tick_ms_; }

    int64_t next_due_ms() const noexcept { return next_due_ms_; }

    // Runs the next due slice, calling visit(const shared_ptr<connection>&)
    // for each connection it walks. The visitor must not insert or erase:
    // effects run after the slice, never under it. A template, so the walk
    // adds no indirection and a test can pass a lambda.
    template <class F>
    void advance(int64_t now, F&& visit) {
        if (buckets_ == 0 || table_.bucket_count() != buckets_) {
            table_.ensure();
            buckets_ = table_.bucket_count();
            cycle_start_ms_ = now;
            next_bucket_ = 0;
            slice_ = 0;
            // Slices are spaced across the period by integer milliseconds:
            // the clock and the epoll_wait timeout have 1 ms grain, so the
            // tick offers `slots` millisecond slots. A slice visits at least
            // k_slice connections, more when there are more connections than
            // slots. Smaller slices would not be spaced out but run back to
            // back, a burst of non-blocking iterations that defeats the
            // point. The raise is capped at k_slice_max so tick_ms=1 cannot
            // turn one slice into a full-table scan. When the cap binds the
            // cycle needs more slices than slots; plan all of them so
            // tick_ms>1 spreads them across its millisecond slots instead of
            // clamping the count and making the remainder due at the tick
            // boundary in one burst. With tick_ms=1 there is one slot, so all
            // slices share it and the catch-up budget bounds each loop
            // iteration.
            const size_t slots =
                static_cast<size_t>(tick_ms_ > 1 ? tick_ms_ : 1);
            const size_t size = table_.size();
            per_slice_ = std::min<size_t>(
                k_slice_max,
                std::max<size_t>(k_slice, (size + slots - 1) / slots));
            slices_ = std::max<size_t>(
                1, (size + per_slice_ - 1) / per_slice_);
        }

        const size_t first = next_bucket_;
        size_t bucket = first;
        size_t visited = 0;
        const bool indexed = table_.usable();
        while (bucket < buckets_ && visited < per_slice_ &&
               (indexed || bucket - first < k_scan_buckets)) {
            if (indexed) bucket = table_.next_used(bucket);
            if (bucket >= buckets_) break;
            for (auto it = table_.bucket_begin(bucket);
                 it != table_.bucket_end(bucket); ++it) {
                ++visited;
                visit(it->second);
            }
            ++bucket;
        }

        next_bucket_ = bucket;
        ++slice_;
        if (bucket >= buckets_) {  // the cycle is complete
            buckets_ = 0;
            next_due_ms_ = cycle_start_ms_ + tick_ms_;
        } else {
            // Spaced across the period. When the per-slice cap binds the
            // cycle plans more slices than tick_ms slots; quantizing the due
            // times to milliseconds puts a bounded group of slices in each
            // millisecond rather than making the remainder due at the tick
            // boundary. A cycle that walks more slices than planned (the
            // scan fallback can stop a slice early) clamps the extra slices
            // to the tick boundary, and if any work does not fit it overruns
            // into later loop iterations rather than stalling here.
            next_due_ms_ = std::min<int64_t>(
                cycle_start_ms_ +
                    static_cast<int64_t>(slice_) * tick_ms_ /
                        static_cast<int64_t>(slices_),
                cycle_start_ms_ + tick_ms_);
        }
    }

 private:
    // A slice ends once it has visited this many connections (~0.3 us each
    // of classification, so the walk itself is tens of microseconds). The
    // figure is a floor: advance() raises it when the tick has too few 1 ms
    // slots to space that many slices, up to k_slice_max. The closes a slice
    // then performs are additional: when many deadlines expire together a
    // slice costs far more than its walk. Slices are cut by what they visit,
    // not by a range of buckets: the index jumps to the next populated
    // bucket, so empty space in a pre-sized table does not multiply the
    // slice count.
    static constexpr size_t k_slice = 128;
    // The raise is capped so one slice cannot walk the whole table when the
    // tick leaves no slots to space slices in (tick_ms=1). A cap-bound cycle
    // plans ceil(size / k_slice_max) slices; when that exceeds tick_ms the
    // slices share the millisecond slots, and at tick_ms=1 the catch-up
    // budget bounds each loop iteration. A bounded slice beats a full scan.
    static constexpr size_t k_slice_max = 1024;
    // Fallback bound only, used when the bucket index is unusable (its
    // allocation failed or its bucket count no longer matches the map). With
    // the index, a slice jumps to the next populated bucket instead.
    static constexpr size_t k_scan_buckets = 16384;

    conn_table& table_;
    const int tick_ms_;
    size_t buckets_ = 0;         // bucket_count at cycle start; 0 = idle
    size_t next_bucket_ = 0;     // first bucket the next slice visits
    size_t slices_ = 1;          // slices this cycle is divided into
    size_t slice_ = 0;           // slices already run
    int64_t cycle_start_ms_ = 0;
    int64_t next_due_ms_ = 0;    // when the next slice is due
    size_t per_slice_ = 128;     // connections per slice, fixed per cycle
};

// ==================== Tick sweep classification ====================
// Which bucket of the sweep's walk a connection belongs in. The five buckets
// used to exist only as five push_back + continue pairs inside the walk, which
// made their priority the statement order -- readable once and testable only
// through a live reactor and a clock. Naming the outcome puts that order in
// one place that a test can call with a connection it built itself and no
// sockets at all; no suite does so today, so this stays a pure, directly
// callable seam rather than a claim that one exercises it.
namespace detail {

enum class sweep_action {
    none,       // nothing due this tick
    wanted,     // close_connection() could not queue its task
    expired,    // closing, past close_linger_ms -> forced
    resumable,  // read-paused, backlog below the low mark
    idle,       // no inbound bytes and no drain progress -> graceful
    stalled,    // bytes arriving, frame never completing -> forced
};

// One slice's worth of inputs, so the classifier never reads the clock or the
// live config: those are read once, at the top of do_tick, and shared by the
// whole slice -- two connections cannot disagree about which instant it is.
struct sweep_ctx {
    int64_t now           = 0;  // ms, one clock read per slice
    int64_t cutoff        = 0;  // now - idle_timeout_ms
    int64_t linger        = 0;  // close_linger_ms
    int64_t frame_timeout = 0;  // resolved_frame_assembly_timeout_ms
    size_t  low_watermark = 0;  // read low mark, bytes
};

// `close_claimed` is the close_connection() flag already consumed by the
// caller: claiming it is a mutation that its owner must perform, so everything
// below is a function of the connection's own state.
//
// Priority is the order of the returns. A requested close outranks the
// deadline sweeps, but a connection already closing owns its own timeline: a
// stale claim there is not a second close, so it falls through to the closing
// branch; a close outranks read resumption; resumption outranks the idle clock
// (a paused connection is not receiving by design, and it is resumed this tick
// anyway); and the idle clock outranks the frame deadline (a quiet peer is
// idle, a peer still sending is stalled).
inline sweep_action classify_sweep(const connection& c,
                                   const sweep_ctx& ctx,
                                   bool close_claimed) noexcept {
    if (close_claimed && !c.sm.closing()) return sweep_action::wanted;
    if (c.sm.closing()) {
        // One deadline for every stage a close can stall in, measured from the
        // park that set `closing` (conn_sm::on_graceful): the peer has
        // nothing left to send, so last_recv_ms is useless here.
        //
        // fd >= 0 is a debug-asserted invariant rather than a condition
        // (state_violation: "closing survives the descriptor"), so a detached
        // descriptor is not a stage this has to bound.
        if (ctx.linger > 0 && c.fd >= 0 && c.sm.close_started_at_ms() != 0 &&
            ctx.now - c.sm.close_started_at_ms() >= ctx.linger)
            return sweep_action::expired;
        return sweep_action::none;
    }
    // The drain path resumes a paused connection the moment the backlog falls;
    // this is the fallback for releases that happen on a caller thread
    // (send_to's rollback), which cannot touch this reactor's registration.
    if (c.sm.read_paused() &&
        c.pending_bytes.load(std::memory_order_relaxed) <= ctx.low_watermark)
        return sweep_action::resumable;
    // Drain progress counts as activity: while paused no inbound byte is
    // stamped, and a peer that is reading steadily is not idle because it is
    // slow. Graceful, not forced: an idle peer may still hold a half-finished
    // exchange, so its close parks until what we owe it is out.
    const int64_t last_activity =
        std::max(c.last_recv_ms, c.last_drain_progress_ms);
    if (last_activity < ctx.cutoff) return sweep_action::idle;
    // Bytes keep arriving but the frame never completes. This is the case
    // idle_timeout_ms deliberately does not catch; forced rather than parked,
    // so the slot is released now. A paused connection is exempt: it is not
    // reading, so an incomplete frame is our backpressure, not the peer
    // dribbling, and resume_read() restarts the deadline.
    if (!c.sm.read_paused() && c.frame_started_at_ms != 0 &&
        ctx.frame_timeout > 0 &&
        ctx.now - c.frame_started_at_ms >= ctx.frame_timeout)
        return sweep_action::stalled;
    return sweep_action::none;
}

}  // namespace detail

// ==================== sub_reactor ====================
class sub_reactor {
    friend class multi_reactor_server;
 public:
    sub_reactor(int idx, multi_reactor_server* server, int tick_ms) noexcept
        : idx_(idx), server_(server), sweep_(conns_, tick_ms) {}
    ~sub_reactor() noexcept { stop(); }

    sub_reactor(const sub_reactor&) = delete;
    sub_reactor& operator=(const sub_reactor&) = delete;

    bool start() noexcept;
    void stop()  noexcept;

    // Submit through the server's lifetime barrier. A refused send requires a
    // byte-reservation rollback by the caller.
    bool submit_send(uint64_t id, std::vector<uint8_t> frame) noexcept;
    bool submit_close(uint64_t id) noexcept;
    // False once this reactor's loop has left or start() failed; submissions
    // are refused from then on. close_connection() uses it to tell a full
    // queue (recoverable by the tick sweep) from a reactor that will never run
    // do_tick again.
    bool accepting() const noexcept {
        return running_.load(std::memory_order_acquire);
    }

    // The reactor thread this call is running on, if any. send_to() uses it for
    // the owner-thread fast path; application and accept threads see null.
    static sub_reactor* current() noexcept { return current_; }
    // Try to write a DATA frame straight into the connection's wbuf. Only valid
    // on the owning reactor thread. expected is the server send_to() was called
    // on: two servers in one process share reactor threads and connection ids,
    // so a mismatch must take the slow path, not this map.
    // Returns false when the id is not in this reactor's map, or when wbuf has
    // no room right now (the caller then takes the queued path, which owns the
    // backpressure accounting).
    bool try_send_local(multi_reactor_server* expected, uint64_t id,
                      const void* data, size_t len,
                      send_result* out) noexcept;

    int idx() const noexcept { return idx_; }

    // Buffer-pool returns. Called from connection's destructor, possibly on
    // a caller thread; buffer_pool takes its own lock.
    void release_rbuf(uint8_t* p) noexcept { rbuf_pool_.release(p); }
    void release_wbuf(uint8_t* p) noexcept { wbuf_pool_.release(p); }

 private:
    inline static thread_local sub_reactor* current_ = nullptr;
    void loop() noexcept;
    void wakeup() noexcept;
    void drain_wakeup() noexcept;
    void process_pending() noexcept;
    // G3 ring lifecycle. Runs on the owner thread except teardown_ring(),
    // which stop() also calls once after joining the owner thread.
    void teardown_ring() noexcept;
    void handle_ring_cq_event() noexcept;
    void drain_cq_eventfd() noexcept;
    bool run_ring_precheck_and_barrier() noexcept;
    void run_ring_precheck(detail::ring_precheck_result& out) noexcept;
    // Settlement of one RX/TX operation result, independent of how that result
    // was obtained (synchronous syscall now, async completion later).
    enum class rx_settle_action {
        retry,   // -EINTR: re-issue within the same budget
        more,    // positive bytes committed; served frames may be parsed
        stop,    // EOF, EAGAIN, or fatal error already settled
    };
    enum class tx_settle_action {
        retry,      // -EINTR: re-issue within the same budget
        stalled,    // -EAGAIN: io_write will resume it
        dead,       // -EPIPE: write direction finished permanently
        error,      // zero write or other fatal error
        progressed,  // positive bytes committed and accounted
    };
    // Serve frames already in rbuf and check every gate that precedes a read
    // (pause, backpressure, budgets, full rbuf). False means the caller's
    // settlement loop is done; true means a read may be issued.
    bool settle_rx_buffered(connection* c, int& frames_left,
                            int& bytes_left) noexcept;
    // Settle one RX result without a syscall: verify the offered lease bound,
    // commit exactly n bytes, update receive progress, and record EOF once.
    // err is the positive errno when n < 0, else 0. Complete frames are
    // parsed by settle_rx_buffered at the top of the settlement loop.
    rx_settle_action settle_rx_result(connection* c, ssize_t n, int err,
                                      size_t want, int& bytes_left,
                                      int frames_left, bool& short_read)
        noexcept;
    // Settle one TX result without a syscall: frame-boundary send_frame_remain
    // accounting, consume(n), pending decrement, low watermark, and error
    // classification. budget is the caller's fair-share byte budget; err is
    // the positive errno when k < 0, else 0.
    tx_settle_action settle_tx_result(connection* c, ssize_t k, int err,
                                      size_t& budget) noexcept;
    // Close read-round accounting: bytes served from the snapshot plus bytes
    // read this round, minus what remains buffered; charged only on progress.
    int64_t settle_close_round_debt(connection* c, size_t queued_before,
                                    int served) noexcept;
    // Returns the number of frames this call parsed and served (PING and PONG
    // included, since a PING produces a PONG). Zero means the read produced no
    // work at all, which drain_input_then_close() uses to tell "the peer asked
    // for nothing more" from "answers are queued behind us".
    int  handle_read(connection* c) noexcept;
    // Serve a readable connection and put its replies on the wire before the
    // reactor moves to the next one (see the definition).
    void serve_readable(connection* c) noexcept;
    void handle_write(connection* c) noexcept;
    // Per-frame hot loop: keep its entry 128-byte aligned so the loop layout
    // does not vary with the rest of the header; the ingest benchmark was
    // ~10% slower when it straddled a 32/64-byte boundary.
    __attribute__((aligned(128))) void parse_frames(connection* c,
                                                   int& frames_left) noexcept;
    // graceful=true: whatever we still owe the peer is delivered before the
    // FIN, and the socket is closed only after the peer's own FIN (or
    // close_linger_ms). Use it whenever the peer is a legitimate counterparty
    // that should not lose its last reply. graceful=false: abort now -- pending
    // output is dropped and an RST is requested. For protocol violations,
    // resource exhaustion and fault paths, where delivering a half-processed
    // stream would be worse than the reset.
    // Default graceful=true: see the definition for what the two modes mean.
    void close_conn(connection* c, const char* reason,
                    bool graceful = true) noexcept;
    void teardown_closed(connection* c, const char* reason,
                         bool graceful) noexcept;
    void teardown_closed_final(connection* c, const char* reason,
                               bool graceful) noexcept;
    void park_close(connection* c, const char* reason) noexcept;
    bool try_begin_write_shutdown(connection* c) noexcept;
    // A graceful close asked for while the peer's request is still unread:
    // reads and answers it before the FIN goes out. See the definition for why
    // the FIN has to wait a queue round, and why it waits at most one.
    void drain_input_then_close(connection* c) noexcept;
    void finish_close_round_tail(connection* c, int served,
                                 int64_t dealt) noexcept;
    // Precondition: parse_frames has already drained every complete frame, so
    // any reply it triggered is queued ahead of the FIN this may send.
    // handle_read establishes that before calling in; it is not checked here.
    void finish_peer_closed(connection* c) noexcept;
    void unregister_conn(connection* c, bool graceful = true) noexcept;
    // The rest of a rollback for a connection that never took its place here.
    void discard_rejected_conn(connection* c) noexcept;
    void discard_pending_output(connection* c) noexcept;
    void finish_close(std::shared_ptr<connection>& c) noexcept;
    void flush_close_callbacks() noexcept;
    void arm_write(connection* c) noexcept;
    void disarm_write(connection* c) noexcept;
    // Debug state check at both ends of a transition. One line at the top of
    // each function that moves an axis covers every return path, including
    // the early ones; under NDEBUG both calls vanish. The guard is deliberately
    // not applied to the machine's pure decisions -- those are checked by the
    // generated table and the FSM suite instead.
    struct state_guard {
        explicit state_guard(connection* c) noexcept {
#ifndef NDEBUG
            assert(c != nullptr);
            c_ = c;
            check();
#else
            (void)c;
#endif
        }
        ~state_guard() noexcept {
#ifndef NDEBUG
            check();
#endif
        }
        state_guard(const state_guard&) = delete;
        state_guard& operator=(const state_guard&) = delete;
#ifndef NDEBUG
        void check() const noexcept { c_->check_invariants(); }
        connection* c_ = nullptr;
#endif
    };
    // The one place that applies the connection's epoll interest, which the
    // state machine derives (conn_sm::interest) from its read mode and write
    // flag.
    void apply_interest(connection* c, const char* fail_reason) noexcept;
    uint32_t compute_interest_mask(connection* c) const noexcept;
    void detach_epoll(connection* c, const char* fail_reason) noexcept;
    void attach_or_mod_epoll(connection* c, uint32_t want,
                             const char* fail_reason) noexcept;
    void dispatch_h_event(connection* c, uint32_t ev) noexcept;
    void pause_read(connection* c) noexcept;
    void resume_read(connection* c) noexcept;
    void apply_resume(connection* c, const read_resume& r) noexcept;
    void maybe_resume_read(connection* c) noexcept;
    void do_tick() noexcept;
    void do_tick_impl();
    drain_outcome drain_wbuf_to_socket(connection* c) noexcept;
    // G4 T-mode business TX driver, CQ settlement, retire and quarantine.
    // All state and methods exist in every build; they only run when t_tx_mode_
    // is true (io_uring_tx=true and the ring pre-check passed).
    struct precheck_probe_buffers;
    bool ensure_precheck_probes(detail::ring_precheck_result& out) noexcept;
    struct tx_slot {
        bool active = false;            // non-Idle (lease owned)
        bool sq_submitted = false;      // target SQE entered into kernel
        bool target_done = false;       // target CQE received and settled
        bool cancel_issued = false;     // business cancel SQE prepared
        bool cancel_submitted = false;  // business cancel SQE entered kernel
        bool cancel_done = false;       // business cancel CQE received
        bool gen_exhausted = false;     // generation wrapped: never reuse slot
        uint32_t generation = 1;        // generation of current/next lease
        uint64_t token = 0;             // target user_data of current lease
        uint64_t cancel_token = 0;      // cancel control user_data
        uint64_t conn_id = 0;           // full owner connection id (I2)
        connection* conn = nullptr;     // owner-thread-only backpointer
        int fd = -1;                    // fd snapshot for this lease
        size_t offered = 0;             // leased byte count (max res)
        iovec iov[2]{};                 // embedded stable iovec
        msghdr msg{};                   // embedded stable msghdr
    };
    void flush_tx_submit() noexcept;
    void push_unsub_tx(uint32_t entry) noexcept;
    void release_tx_slot(size_t idx) noexcept;
    bool t_drive_tx(connection* c) noexcept;
    void t_handle_write(connection* c) noexcept;
    void t_drive_continuation(connection* c) noexcept;
    template <typename Slot>
    static Slot* checked_target_slot(Slot* slots, size_t cap, size_t idx,
                                     uint64_t user_data) noexcept;
    template <typename Slot>
    static Slot* checked_cancel_slot(Slot* slots, size_t cap, size_t idx,
                                     uint64_t user_data) noexcept;
    void handle_business_tx_cqe(const ring_cqe& cqe) noexcept;
    void handle_retire_tx_cqe(connection* c, size_t idx, int r,
                              size_t offered) noexcept;
    void handle_tx_progress_or_stall(connection* c, size_t idx,
                                     bool progressed) noexcept;
    void handle_tx_retry_or_close(connection* c, size_t idx,
                                  tx_settle_action action) noexcept;
    void handle_business_cancel_cqe(const ring_cqe& cqe) noexcept;
    void handle_t_cqe(const ring_cqe& cqe) noexcept;
    void try_cancel_tx_slot(size_t idx) noexcept;
    void defer_tx_conn(connection* c) noexcept;
    void undefer_tx_conn(connection* c) noexcept;
    void drive_deferred_tx(size_t max_count) noexcept;
    void enter_tx_retire(connection* c, const char* reason,
                         bool graceful) noexcept;
    void unlink_retire_conn(connection* c) noexcept;
    void maybe_finalize_tx_retire(connection* c) noexcept;
    void process_tx_retirements() noexcept;
    void pump_t_cleanup(const char* reason) noexcept;
    void quarantine_remaining_tx() noexcept;
    void flush_tx_stats() noexcept;
    static const char* intern_close_reason(const char* reason) noexcept;
    // G5 H-mode business RX driver, CQ settlement, deferral and cancel.
    // POD slot layout exists in every build; it only runs when h_rx_mode_.
    struct rx_slot {
        bool active = false;
        bool sq_submitted = false;
        bool target_done = false;
        bool cancel_issued = false;
        bool cancel_submitted = false;
        bool cancel_done = false;
        bool gen_exhausted = false;
        uint32_t generation = 1;
        uint64_t token = 0;
        uint64_t cancel_token = 0;
        uint64_t conn_id = 0;
        connection* conn = nullptr;
        int fd = -1;
        size_t offered = 0;
        uint8_t* buf = nullptr;      // absolute offered rbuf pointer
    };
    void release_rx_slot(size_t idx) noexcept;
    void defer_rx_conn(connection* c) noexcept;
    void undefer_rx_conn(connection* c) noexcept;
    void drive_deferred_rx(size_t max_count) noexcept;
    void offer_h_rx(connection* c, int bytes_left) noexcept;
    void h_serve_readable(connection* c) noexcept;
    void handle_business_rx_cqe(const ring_cqe& cqe) noexcept;
    void handle_rx_fold_frag2_cqe(connection* c, size_t idx, int r,
                                  size_t offered) noexcept;
    void commit_rx_fold_result(connection* c, int r, size_t offered,
                               int& bytes_left, int frames_left) noexcept;
    void handle_retire_rx_cqe(connection* c, size_t idx, int r,
                              size_t offered) noexcept;
    void handle_live_rx_positive(connection* c, int r,
                                 size_t offered) noexcept;
    bool handle_rx_flow_stop(connection* c) noexcept;
    void rearm_after_live_rx(connection* c) noexcept;
    void handle_live_rx_eof(connection* c, size_t offered) noexcept;
    void handle_live_rx_error(connection* c, int r, size_t offered) noexcept;
    void handle_business_rx_cancel_cqe(const ring_cqe& cqe) noexcept;
    void try_cancel_rx_slot(size_t idx) noexcept;
    void h_close_round_no_slot(connection* c, size_t queued_before) noexcept;
    void h_close_round_fold_slot(connection* c,
                                 size_t queued_before) noexcept;
    void e_close_round_drain(connection* c) noexcept;
    void h_finish_close_round(connection* c, size_t queued_before,
                              int served) noexcept;
    void flush_rx_stats() noexcept;
    // Typed queue tasks. Sends and closes are inline (no std::function
    // allocation). New connections travel in their own value queue so a burst
    // can move in under one lock without growing this variant and its send
    // slots; the trailing stamp is only for the queue-wait histogram.
    struct new_conn_task {
        fd_guard   fd;
        std::string peer;
        uint64_t   id = 0;
        admission_ticket admission;
        std::chrono::steady_clock::time_point enqueued_at{};
        // Clock reading taken when accept4() returned, not when the reactor
        // got around to registering the connection. A batched accept round
        // can hold an accepted socket for tens of milliseconds before its
        // task is enqueued; starting the idle clock at registration would
        // charge that handoff to the peer's deadline.
        int64_t accepted_ms = 0;

        new_conn_task() noexcept = default;
        new_conn_task(new_conn_task&&) noexcept = default;
        new_conn_task& operator=(new_conn_task&&) noexcept = default;
        new_conn_task(const new_conn_task&) = delete;
        new_conn_task& operator=(const new_conn_task&) = delete;
    };
    struct send_task {
        uint64_t id = 0;
        std::vector<uint8_t> frame;
    };
    struct close_task { uint64_t id = 0; };
    struct finish_peer_closed_task { uint64_t id = 0; };
    struct drain_input_task { uint64_t id = 0; };
    struct park_close_task { uint64_t id = 0; };
    using queue_task = std::variant<send_task, close_task,
                                    finish_peer_closed_task, drain_input_task,
                                    park_close_task>;
    // Queue work paired with its enqueue stamp. The stamp is left at its
    // default value when the opt-in histograms are disabled.
    struct timed_task {
        queue_task task;
        std::chrono::steady_clock::time_point enqueued_at{};
    };
    bool enqueue(queue_task task) noexcept;
    // Moves up to the free control-task slots out of tasks[0..count) and
    // returns how many were queued; the caller counts the rest rejected.
    size_t submit_new_connections(new_conn_task* tasks, size_t count) noexcept;
    void handle_task(new_conn_task& task) noexcept;
    void handle_task(send_task& task) noexcept;
    void handle_task(close_task& task) noexcept;
    void handle_task(finish_peer_closed_task& task) noexcept;
    void handle_task(drain_input_task& task) noexcept;
    void handle_task(park_close_task& task) noexcept;
    using task_dispatch = void (*)(sub_reactor*, queue_task&) noexcept;
    using dispatch_table =
        std::array<task_dispatch, std::variant_size_v<queue_task>>;
    template <size_t I>
    static void dispatch_task(sub_reactor* self, queue_task& task) noexcept {
        self->handle_task(std::get<I>(task));
    }
    // Built from queue_task's alternative list rather than written out by hand:
    // a task type without a handle_task overload fails to compile, and a
    // missing or reordered slot cannot happen.
    template <size_t... I>
    static constexpr std::array<task_dispatch, sizeof...(I)>
    make_task_dispatch(std::index_sequence<I...>) noexcept {
        return std::array<task_dispatch, sizeof...(I)>{
            {&dispatch_task<I>...}};
    }
    // Defined after the class: GCC will not instantiate this member-function
    // template from an in-class initializer.
    static const dispatch_table k_task_dispatch;
    // Tears down every connection this reactor still owns. reason names the
    // cause in the close callback; a quarantined reactor passes
    // "reactor failure", a normal shutdown keeps "server shutdown".
    void cleanup(const char* reason = "server shutdown") noexcept;
    // Publish the per-reactor traffic counters to the shared stats, then reset
    // them. Called once per loop iteration and once on loop exit, so each
    // counter is exact at idle and can lag one iteration while traffic flows.
    void publish_stats() noexcept;
    void schedule_read(connection* c) noexcept;
    void unschedule_read(connection* c) noexcept;
    connection* read_head_ = nullptr;
    // The connection whose service window is open: arm_write/disarm_write only
    // change the machine's write flag for it, and serve_readable() applies the
    // interest once when the window closes. Null outside a window.
    connection* defer_interest_ = nullptr;

    // A long event batch can leave several slices due at once. Catch up within
    // this budget rather than one slice per loop iteration, and cap it rather
    // than draining the whole backlog: an unbounded catch-up would turn the
    // lag into exactly the full-scan stall this design removes. The budget
    // bounds the extra work per iteration, not deadline lateness. When a
    // slice's close work exceeds it (many deadlines expiring together), or the
    // event batch between slices is long, a cycle spans several iterations
    // and a deadline can fire later than one tick. A quiet reactor never
    // reaches the budget because its next slice is in the future.
    static constexpr int64_t k_sweep_catchup_ms = 8;
    connection* read_tail_ = nullptr;

    // Per-reactor traffic counters, each on its own cache line and published by
    // publish_stats() once per loop iteration (and once on exit). Publishing
    // the shared atomic once per frame was 18.5% slower than removing the
    // counter entirely (2198 -> 2605 MB/s); batching recovers nearly all of
    // that gain. The alignment is not decoration: a counter sharing a line with
    // the reactor's other hot fields bounces at a different address, which is
    // what the first attempt did. idx_ is aligned too so the last counter is
    // alone on its line.
    alignas(64) uint64_t frames_recv_local_ = 0;
    alignas(64) uint64_t frames_sent_local_ = 0;
    alignas(64) uint64_t bytes_recv_local_ = 0;
    alignas(64) uint64_t bytes_sent_local_ = 0;

    alignas(64) int      idx_;
    multi_reactor_server*  server_;

    io_backend        io_;
    // Worker-owned: false means this reactor accepts no more submissions.
    std::atomic<bool> running_{false};
    // Set once when this reactor's loop died (a throw, or epoll_wait failing).
    // It is the quarantine flag: pick_reactor() skips it, the reactor's own
    // connections are reset by cleanup(), and the accept thread joins it
    // through stop(). Read with acquire so the slot/counters published before
    // the store are visible to whoever observes the quarantine.
    std::atomic<bool> dead_{false};
    // Set once by the accept thread's reaper immediately before it calls
    // stop() on a dead reactor, so the join happens exactly once. CAS'd rather
    // than stored: two reaping passes must not both enter stop().
    std::atomic<bool> reaped_{false};
    // The server's fixed counter slot for this reactor, set on start. The
    // array is sized to the maximum reactor count, so idx_ is always in range.
    reactor_slot*     slot_ = nullptr;
    std::thread       thread_;

    // Queue cap, and it is **per reactor** -- which is a different number from
    // "per server" in a way that matters. pick_reactor() spreads submissions
    // out, so a broadcast to 8k connections across 4 reactors asks each queue
    // for 2k slots, not 8k; scaling this by the server's total connection count
    // would be wrong in the other direction.
    //
    // What it does have to track is how many connections *this* reactor can be
    // asked to serve, because that is what a broadcast costs. A flat 8192
    // looked generous until the box grew: past roughly that many connections
    // one broadcast fills whichever queue it lands on, and everything queued
    // after it is counted as queue_drops -- which reads as "the peers are not
    // draining" rather than "a constant was picked before anyone knew the
    // fan-out". Four frames of headroom per expected connection is enough for a
    // reply plus a close per broadcast, and the floor keeps small servers where
    // they were.
    static constexpr size_t k_min_pending_tasks = 8192;
    // Slots held back for close/drain/park/new-connection tasks, so a flood of
    // application replies cannot refuse the tasks that make progress. Data
    // tasks stop this many short of pending_task_cap_; control tasks may use
    // the whole cap, which bounds the reserve by construction.
    static constexpr size_t k_control_task_reserve = 64;
    static_assert(k_min_pending_tasks > k_control_task_reserve,
                  "the reserve must leave a data-task slot");
    size_t pending_task_cap_ = k_min_pending_tasks;
    size_t data_task_cap_ = k_min_pending_tasks - k_control_task_reserve;
    std::mutex              pending_mutex_;
    std::vector<timed_task> pending_tasks_;
    std::vector<timed_task> active_tasks_;
    std::vector<new_conn_task> pending_conns_;
    std::vector<new_conn_task> active_conns_;

    // Deferred close notifications, one entry per closed connection. The four
    // fields used to be four parallel vectors "cleared together so their
    // indices always agree" -- which they did not, under the only condition
    // that can fail here: inserting four things can succeed three times. An
    // entry is now one object, so a partial notification is not representable.
    std::vector<closed_conn> pending_closes_;
    std::vector<closed_conn> close_batch_;

    conn_table conns_;
    sweep_cursor sweep_;

    // Initialised in start() from the server config; fixed for the run.
    buffer_pool rbuf_pool_;
    buffer_pool wbuf_pool_;

    std::vector<uint8_t> frame_scratch_;

    // G3 ring state: POD handles only so layout never depends on liburing
    // types or on TCP_SERVER_ENABLE_IO_URING.
    void* ring_handle_ = nullptr;
    int   ring_fd_ = -1;
    int   cq_efd_ = -1;
    bool  ring_registered_efd_ = false;
    bool  cq_added_to_epoll_ = false;
    bool  ring_quarantined_ = false;
    bool  cq_runnable_ = false;
    // Heap-owned pre-check probe buffers. Released (leaked intentionally)
    // whenever ring_quarantined_ is set so sub_reactor destruction can never
    // free memory the quarantined ring/kernel may still access (C4/D01).
    std::unique_ptr<precheck_probe_buffers> precheck_probes_;

    // G4 T-mode data plane state (unconditional for ODR layout consistency).
    bool t_tx_mode_ = false;
    std::unique_ptr<tx_slot[]> tx_slots_;
    size_t tx_slot_cap_ = 0;
    size_t tx_slot_cursor_ = 0;
    size_t tx_inflight_count_ = 0;     // active slots with target not done
    size_t tx_max_inflight_ = 0;       // CQ-pressure bound on in-flight targets
    std::unique_ptr<uint32_t[]> unsub_ring_;  // SQEs awaiting confirmed enter
    size_t unsub_head_ = 0;
    size_t unsub_count_ = 0;
    size_t unsub_cap_ = 0;             // 4 * slot cap (unified TX/RX FIFO)
    connection* tx_retiring_head_ = nullptr;
    connection* tx_deferred_head_ = nullptr;
    connection* tx_deferred_tail_ = nullptr;
    bool tx_retire_actionable_ = false;  // local retire work pending this loop
    int64_t tx_defer_next_retry_ms = 0;  // backoff timer for deferred TX list
    std::unique_ptr<std::vector<std::shared_ptr<connection>>> tx_quarantined_;
    // Batched business ring_status counters (flushed once per loop batch).
    uint64_t tx_stats_sub_ = 0;
    uint64_t tx_stats_cqe_ = 0;
    uint64_t tx_stats_csub_ = 0;
    uint64_t tx_stats_ccqe_ = 0;

    // G5 H-mode RX data plane state (unconditional for ODR layout).
    bool h_rx_mode_ = false;
    std::unique_ptr<rx_slot[]> rx_slots_;
    size_t rx_slot_cap_ = 0;
    size_t rx_slot_cursor_ = 0;
    size_t rx_inflight_count_ = 0;     // active RX slots with target not done
    size_t rx_max_inflight_ = 0;
    connection* rx_deferred_head_ = nullptr;
    connection* rx_deferred_tail_ = nullptr;
    int64_t rx_defer_next_retry_ms = 0;
    uint64_t rx_stats_sub_ = 0;
    uint64_t rx_stats_cqe_ = 0;
    uint64_t rx_stats_csub_ = 0;
    uint64_t rx_stats_ccqe_ = 0;
};

inline void detail::release_connection_buffers(connection* c) noexcept {
    if (!c || !c->owner) return;
    c->owner->release_rbuf(c->rbuf.detach());
    c->owner->release_wbuf(c->wbuf.detach());
}

// Defined after the class: GCC will not instantiate a member-function template
// from an in-class initializer. Inline so every translation unit that includes
// the header shares one definition.
inline constexpr sub_reactor::dispatch_table sub_reactor::k_task_dispatch = (
    sub_reactor::make_task_dispatch(std::make_index_sequence<
        std::variant_size_v<sub_reactor::queue_task>>{}));

// Accepted sockets inherit these options from the listening socket on Linux.
// Setting them once on the listener removes five setsockopts from the accept
// hot path; POSIX leaves option inheritance implementation-defined, so
// prepare_accept() probes the first admitted socket and falls back to
// per-connection calls when the socket did not inherit them.
inline void apply_accept_socket_options(int fd) noexcept {
    int one = 1;
    int ka_idle = 30, ka_intvl = 10, ka_cnt = 3;
    setsockopt(fd, IPPROTO_TCP, TCP_NODELAY,  &one, sizeof(one));
    setsockopt(fd, SOL_SOCKET,  SO_KEEPALIVE, &one, sizeof(one));
    setsockopt(fd, IPPROTO_TCP, TCP_KEEPIDLE,
               &ka_idle, sizeof(ka_idle));
    setsockopt(fd, IPPROTO_TCP, TCP_KEEPINTVL,
               &ka_intvl, sizeof(ka_intvl));
    setsockopt(fd, IPPROTO_TCP, TCP_KEEPCNT,
               &ka_cnt, sizeof(ka_cnt));
}

inline bool accept_socket_options_inherited(int fd) noexcept {
    auto is = [fd](int level, int opt, int want) noexcept {
        int value = 0;
        socklen_t len = sizeof(value);
        return ::getsockopt(fd, level, opt, &value, &len) == 0 &&
               value == want;
    };
    return is(IPPROTO_TCP, TCP_NODELAY, 1) &&
           is(SOL_SOCKET, SO_KEEPALIVE, 1) &&
           is(IPPROTO_TCP, TCP_KEEPIDLE, 30) &&
           is(IPPROTO_TCP, TCP_KEEPINTVL, 10) &&
           is(IPPROTO_TCP, TCP_KEEPCNT, 3);
}

// Builds the connection's display name ("host:service") and the key the per-IP
// cap uses. A dual-stack listener reports IPv4 peers as ::ffff:a.b.c.d, which
// is stripped so spelling cannot bypass the cap. IPv6 is keyed by /64: the low
// 64 bits are the peer's to choose, and a full-address key hands anyone with
// one /64 a fresh slot per connection. A link-local scope suffix ("%eth0")
// names an interface, not an address, so it is cut before parsing. getnameinfo
// and allocation failure both leave the "unknown" keys, which the cap then
// treats as one peer. A null ip_key skips the per-IP key entirely, which is the
// default when no cap is configured.
// Not noexcept on purpose: if resetting the keys after a failed assignment
// itself throws, the accept loop's catch must see it and reject the connection
// rather than have std::terminate take every connection with it.
inline void peer_strings_from_sockaddr(const struct sockaddr_storage& ss,
                                       socklen_t slen, std::string* peer,
                                       std::string* ip_key) {
    char hbuf[NI_MAXHOST], sbuf[NI_MAXSERV];
    *peer = "unknown";
    if (ip_key) *ip_key = "unknown";
    if (ss.ss_family == AF_INET &&
        slen >= static_cast<socklen_t>(sizeof(struct sockaddr_in))) {
        // The common case is a plain IPv4 peer; formatting it directly skips
        // getnameinfo's generic NSS path. Other families keep getnameinfo so
        // mapped IPv4, IPv6 scopes and /64 masking behave exactly as before.
        const auto* sin = reinterpret_cast<const struct sockaddr_in*>(&ss);
        if (!::inet_ntop(AF_INET, &sin->sin_addr, hbuf, sizeof(hbuf)))
            return;
        std::snprintf(sbuf, sizeof(sbuf), "%u",
                      static_cast<unsigned>(ntohs(sin->sin_port)));
    } else if (::getnameinfo(reinterpret_cast<const struct sockaddr*>(&ss),
                             slen, hbuf, sizeof(hbuf), sbuf, sizeof(sbuf),
                             NI_NUMERICHOST | NI_NUMERICSERV) != 0) {
        return;
    }
    try {
        if (ip_key) {
            ip_key->assign(hbuf);
            static constexpr char k_mapped[] = "::ffff:";
            if (ip_key->size() > sizeof(k_mapped) - 1 &&
                ip_key->compare(0, sizeof(k_mapped) - 1, k_mapped) == 0 &&
                ip_key->find('.', sizeof(k_mapped) - 1) != std::string::npos) {
                ip_key->erase(0, sizeof(k_mapped) - 1);
            }
            if (ip_key->find(':') != std::string::npos) {
                char v6[INET6_ADDRSTRLEN];
                const std::string::size_type pct = ip_key->find('%');
                const std::string::size_type v6len =
                    pct == std::string::npos ? ip_key->size() : pct;
                struct in6_addr a6{};
                if (v6len < sizeof v6) {
                    std::memcpy(v6, ip_key->data(), v6len);
                    v6[v6len] = '\0';
                    if (::inet_pton(AF_INET6, v6, &a6) == 1) {
                        std::memset(a6.s6_addr + 8, 0, 8);
                        char masked[INET6_ADDRSTRLEN];
                        if (::inet_ntop(AF_INET6, &a6, masked, sizeof masked) !=
                            nullptr)
                            ip_key->assign(masked);
                    }
                }
            }
        }
        peer->assign(hbuf);
        peer->push_back(':');
        peer->append(sbuf);
    } catch (...) {
        *peer = "unknown";
        if (ip_key) *ip_key = "unknown";
    }
}

// ==================== multi_reactor_server ====================
class multi_reactor_server {
 public:
    // Install handlers before start; never replace them while running. The
    // installers now enforce that: each returns false and leaves the handler
    // untouched unless the lifecycle is fully stopped, because the workers read
    // these std::functions without synchronization and a store underneath them
    // is a data race rather than a reconfiguration.
    //
    // Handlers run concurrently across workers and must not throw or destroy
    // this server. A throw from a message handler or from a conn-state handler,
    // including the close-side transitions, is caught and dropped, because
    // nothing is left to undo by then and the exception already belongs to the
    // application. Close-side throws are counted in callback_exceptions; before
    // that they reached std::terminate because the flush is noexcept.
    // Message payload/peer/reason references are borrowed for the call only.
    // send_to/close_connection are permitted. stop from a callback requests
    // shutdown only; the controlling thread must subsequently call stop to join
    // threads.
    // Close/state-false callbacks are deferred: they run on the worker thread
    // after the closing connection's stack frame has unwound. That deferral is
    // what makes stop() from a callback safe -- the callback is off the
    // connection's stack -- and it is NOT a licence to destroy the server: the
    // callback still runs on a thread this server owns, and destroying it there
    // leaves that thread joinable, which terminates the process. The last
    // external owner may only be released after the controlling thread's stop()
    // has returned; ~multi_reactor_server names the violation if it happens.
    using message_handler = std::function<void(uint64_t, const uint8_t*,
                                               size_t)>;
    using conn_state_handler =
        std::function<void(uint64_t, const std::string&, bool)>;
    using close_handler = std::function<void(uint64_t, const std::string&,
                                             const char*)>;

    struct config {
        // Where to listen. The default accepts on every interface. Nothing here
        // authenticates or encrypts: there is no TLS, and the only admission
        // controls are max_connections, max_total_buffer_bytes and
        // max_connections_per_ip (the last one off unless configured). Whatever
        // can route to this port is a client.
        std::string bind_addr        = "0.0.0.0";
        // 0 means "kernel, pick one" -- and then port() is the only way to
        // learn what was picked, so start() succeeding says nothing about
        // whether anyone can reach the server until port() is read.
        uint16_t    port            = 0;
        // Must be > 0 (start() refuses otherwise): Linux clamps listen()'s
        // backlog only from above, so 0 would pass straight through as a
        // zero-length accept queue -- connections refused under load, silently.
        int         backlog         = 1024;
        // Opt-in SO_REUSEPORT. Off by default: with it on, a second process can
        // bind the same port without error and the kernel silently splits
        // connections between them, so a stale instance is no longer visible as
        // a failed bind. Multi-process deployments (one server per process,
        // same port) turn it on deliberately.
        bool        reuse_port      = false;
        // 0 means one per hardware thread; resolved_reactor_count() clamps to
        // [1, k_max_reactors], and every consumer reads that rather than this.
        int         num_reactors     = 0;
        // Admission ceiling. A connection arriving when this many are already
        // admitted is accepted and closed at once, counted in rejected. Must be
        // > 0. The memory this implies is bounded separately by
        // max_total_buffer_bytes below, whose default is exactly
        // max_connections * (rbuf_capacity + wbuf_capacity): lowering that one
        // caps bytes instead of connections.
        int         max_connections  = 10000;
        // Ceiling on the buffer bytes admitted connections may reserve. 0 means
        // max_connections * (rbuf_capacity + wbuf_capacity) -- the bill the
        // connection count already implies. Set it lower to bound memory
        // independently of the count; start() refuses a value smaller than one
        // connection's buffers and warns when it admits fewer connections.
        size_t      max_total_buffer_bytes = 0;
        // Most live connections one numeric peer address may hold. 0 (default)
        // is unlimited. A peer over the cap is accepted and closed at once,
        // counted in rejected and ip_rejections.
        int         max_connections_per_ip = 0;
        // Close a connection after this long with no activity. Activity is
        // bytes received *or* bytes drained to the peer: a connection paused by
        // read backpressure is not receiving by design, and a client that reads
        // steadily is not idle just because it is slow. Measured in bytes, not
        // frames, so a peer dribbling a partial frame is not idle either;
        // frame_assembly_timeout_ms is what bounds that. Must be > 0.
        int         idle_timeout_ms   = 120000;
        // How often each reactor runs its deadline scan. Every timeout here
        // fires on one of these boundaries, so this is the granularity they all
        // share. Must be > 0; start() warns when it is coarser than a deadline
        // it governs.
        int         tick_ms          = 500;
        // Watchdog for a reactor that is alive but not making progress (for
        // example a handler that never returns). 0 disables it. Otherwise it
        // must be at least max(100, 2 * tick_ms): a healthy reactor stamps its
        // progress once per iteration, and an iteration is one tick plus the
        // loop body, so a small margin over tick_ms reports healthy reactors.
        // The timeout must still exceed the longest expected iteration -- a
        // large connection set or a slow inline handler stretches the body.
        // The accept thread samples at least every min(500 ms, timeout / 2),
        // so a stall shorter than timeout plus one sample can fall between
        // samples. Two effects, both on the accept side: the episode is counted
        // and logged once (reactor_stalls), and the reactor stops being handed
        // new connections (reactor_stall_skips) until it has made progress for
        // a full timeout window again. Its existing connections keep being
        // attempted by it, and nothing is torn down.
        int         reactor_stall_timeout_ms = 0;
        // A frame must complete within this deadline once its first byte
        // arrives; 0 means 5 x idle_timeout_ms. Unlike idle_timeout_ms this
        // measures progress, so a peer that keeps dribbling a partial frame
        // cannot hold the connection forever. Must be >= 0 (start() refuses
        // negative).
        int         frame_assembly_timeout_ms = 0;
        // Whether a frame whose type is neither DATA (1), PING (2) nor PONG (3)
        // is handed to the message handler. Default false: those three values
        // are the whole protocol, so any other one says the peer speaks a
        // different protocol, not that the stream is corrupt. The connection is
        // closed with "unknown frame type" and counted in unknown_frame_types
        // rather than parse_errors, because the two have different remedies.
        // The type is in the header, so the close happens as soon as those
        // eight bytes arrive rather than after the declared payload does.
        //
        // True restores the older behaviour, where the type space was shared
        // with the application and every other value was delivered as DATA.
        // That is a trust decision the application takes on explicitly: nothing
        // authenticates the peer in front of this entry point, so an unknown
        // type reaching the handler is untrusted input selecting an application
        // code path. Applications that need their own opcodes are better served
        // by putting them in the DATA payload, which keeps the type space a
        // closed set the library can validate.
        bool        allow_unknown_frame_types = false;
        // Per-connection read buffer, allocated on accept from a reactor slab
        // slot. Must be >= MAX_FRAME_SIZE (start() refuses otherwise): a frame
        // that does not fit is closed as incomplete, so a smaller buffer makes
        // a legal maximum frame undeliverable. The floor is 65544, not the
        // 65536 that "64 KiB" suggests -- 8 bytes of header sit outside
        // MAX_FRAME_PAYLOAD.
        size_t      rbuf_capacity    = MAX_FRAME_SIZE;
        // One maximum frame, not 256KB. The write buffer is reserved per
        // accepted connection, so it is most of the per-connection buffer
        // cost: 324.7KB/conn at 256KB and 128.8KB here (RSS measured before
        // slab chunking), with no throughput change in the ingest benchmark.
        // The default is MAX_FRAME_SIZE rather than a rounded number: send_to
        // refuses a frame that does not fit, so a smaller buffer makes a
        // maximum-size reply impossible to write, on an idle connection,
        // forever. start() still accepts a smaller one on purpose --
        // send_results relies on that to exercise the send limits.
        size_t      wbuf_capacity    = MAX_FRAME_SIZE;
        // Matches the buffer above rather than repeating 256KB: start() clamps
        // this down to wbuf_capacity anyway, so a larger default would only be
        // a number that reads as a promise it does not keep.
        size_t      max_pending_bytes = MAX_FRAME_SIZE;
        // Cap on the kernel send buffer of each accepted socket. 0 leaves the
        // OS default. A smaller buffer makes read backpressure engage sooner
        // and bounds the kernel memory one connection can pin; the kernel
        // enforces its own minimum, so a tiny value is clamped, not refused.
        size_t      socket_send_buffer_bytes = 0;
        // Read-side backpressure. Above the high mark the reactor stops
        // reading (and drops io_read) until pending output falls to the low
        // mark; this is what lets a slow-but-alive client be slowed down
        // instead of reset when its replies back up. 0 means "decide for me":
        // high = 3/4 of the effective max_pending_bytes, low = high / 2.
        // Explicit values must satisfy 0 < low < high <= max_pending_bytes;
        // start() validates them after the max_pending_bytes clamp.
        size_t      read_high_watermark_bytes = 0;
        size_t      read_low_watermark_bytes  = 0;
        // Most bytes one connection may hand to the kernel in a single drain
        // before drain_wbuf_to_socket() returns and the reactor moves on, so
        // one fast sender cannot monopolise the loop. Despite the name it is
        // not a per-iteration budget: every readable connection gets its own.
        // Must be > 0.
        size_t      write_budget_bytes = 256 * 1024;
        // Total budget for a graceful close, counted from the moment it is
        // parked: drain wbuf, send the FIN, then wait for the peer's FIN. It
        // bounds the descriptor cost of a peer that ACKs the FIN and never
        // answers it, and of one that never lets the drain finish. Must be > 0
        // (start() refuses otherwise): with no deadline a parked close leaks
        // the fd and its admission slot forever.
        int         close_linger_ms    = 5000;

        // Optional handler offload pool. 0 (default) keeps the message handler
        // inline on the reactor; N > 0 lets a handler copy its payload and call
        // offload() so slow work does not block the reactor. Tasks submitted
        // for one connection run serially on the pool.
        int         handler_threads = 0;
        // Bound on queued offload tasks; offload() returns false when full.
        size_t      handler_queue_limit = 8192;
        // Opt-in latency histograms: adds clock reads and atomic increments to
        // the reactor hot path. Off by default.
        bool        latency_histograms = false;
        // G3 ring policy: "epoll" (default, no probing, 0 ring calls), "auto"
        // (pre-check then fall back to E on clean failure) or "require_uring"
        // (strict). Requires TCP_SERVER_ENABLE_IO_URING=1 for any ring use.
        std::string io_uring_policy = "epoll";
        // G4 T mode: async TX via io_uring SENDMSG, sync RX on E.
        // Requires io_uring_policy != "epoll"; default false keeps E.
        bool        io_uring_tx = false;
        // Requests H data plane (async single-shot RX on cold LT plus async
        // TX). Default false keeps E (or T when io_uring_tx=true). Requires
        // io_uring_policy != "epoll" and a successful ring pre-check.
        bool        io_uring_rx = false;
        unsigned    io_uring_entries = 256;
        int         io_uring_precheck_timeout_ms = 2000;

        // Ceiling on reactors. Beyond a handful past the core count the only
        // thing extra workers buy is more cross-thread hand-off.
        static constexpr int k_max_reactors = 64;
        static constexpr int k_max_handler_threads = 64;

        // 0 means "five idle periods"; a positive value is an absolute
        // override. int64_t because 5 * idle_timeout_ms can exceed int.
        int64_t resolved_frame_assembly_timeout_ms() const noexcept {
            if (frame_assembly_timeout_ms > 0) {
                return static_cast<int64_t>(frame_assembly_timeout_ms);
            }
            return 5LL * static_cast<int64_t>(idle_timeout_ms);
        }

        // Read watermarks, with "0 means decide for me" resolved against the
        // *effective* max_pending_bytes (start() clamps it to wbuf_capacity).
        // Derived high leaves a quarter of the ceiling unused so a PONG can
        // still be admitted just below it.
        size_t resolved_read_high_watermark_bytes() const noexcept {
            if (read_high_watermark_bytes > 0) return read_high_watermark_bytes;
            // start() clamps max_pending_bytes to wbuf_capacity; resolve
            // against the same effective ceiling callers will actually get.
            const size_t maxp = std::min(max_pending_bytes, wbuf_capacity);
            size_t high = maxp - maxp / 4;
            if (high == 0) high = maxp;
            return high;
        }
        size_t resolved_read_low_watermark_bytes() const noexcept {
            if (read_low_watermark_bytes > 0) return read_low_watermark_bytes;
            const size_t high = resolved_read_high_watermark_bytes();
            const size_t low = high / 2;
            return low > 0 ? low : high;
        }

        // Buffer bytes one connection reserves, and the global ceiling they
        // are admitted against. The product saturates instead of wrapping: a
        // wrapped budget would be a small number that rejects everything.
        size_t per_connection_buffer_bytes() const noexcept {
            return rbuf_capacity + wbuf_capacity;
        }
        size_t resolved_max_total_buffer_bytes() const noexcept {
            if (max_total_buffer_bytes > 0) return max_total_buffer_bytes;
            const size_t per = per_connection_buffer_bytes();
            if (per == 0) return 0;
            const size_t cap = static_cast<size_t>(max_connections);
            if (cap > static_cast<size_t>(-1) / per)
                return static_cast<size_t>(-1);
            return cap * per;
        }

        // What this configuration actually resolves to, with "0 means decide
        // for me" resolved and the ceiling applied. Two places computing it
        // independently is how a number like this ends up disagreeing with
        // itself, which is what was happening: start() clamped to a literal 64
        // while everything that needed to know the count had to guess again.
        int resolved_reactor_count() const noexcept {
            int n = num_reactors > 0
                        ? num_reactors
                        : static_cast<int>(std::thread::hardware_concurrency());
            if (n <= 0) n = 1;
            if (n > k_max_reactors) n = k_max_reactors;
            return n;
        }
    };

    explicit multi_reactor_server(config cfg) noexcept : cfg_(std::move(cfg)) {}
    // Destroying from inside a callback cannot work, and it must not be quiet
    // about it. stop() below declines to join the calling thread, since a
    // thread cannot join itself, so accept_thread_ is still joinable when this
    // body returns and std::thread::~thread calls std::terminate(). The default
    // message, "terminate called without an active exception", names neither
    // this server nor the reason, so a reader cannot tell what died. Say it
    // here, then let the terminate happen: there is no correct recovery. The
    // fix is for the last owner to be released after the controlling thread's
    // stop() has joined, which is what the contract above asks for.
    static constexpr const char* k_fatal_error =
        "[fatal] multi_reactor_server destroyed from inside its own "
        "callback.\n"
        "  stop() cannot join the calling thread, so the accept/worker "
        "threads\n"
        "  are still joinable and std::thread::~thread is about to "
        "terminate.\n"
        "  Call stop() from the controlling thread, and release the last "
        "owner\n"
        "  only after it has returned.\n";
    ~multi_reactor_server() noexcept {
        if (callback_server_ == this) {
            std::fprintf(stderr, k_fatal_error);
            std::fflush(stderr);
            std::abort();
        }
        stop();
    }

    multi_reactor_server(const multi_reactor_server&) = delete;
    multi_reactor_server& operator=(const multi_reactor_server&) = delete;

    // One call per DATA frame, in arrival order per connection. A throw is
    // caught and dropped (see the contract above). False means the server was
    // not fully stopped, so the handler was left as it was and the refusal is
    // counted in handler_installs_refused -- the install is silent otherwise,
    // and "my new handler never runs" is a long way from the cause.
    bool set_message_handler(message_handler h) noexcept {
        return install_handler([this, &h]() noexcept {
            msg_handler_ = std::move(h);
        });
    }
    // open==true once the connection is admitted, false when it is gone. The
    // close side runs on the deferred path; a throw from either call is caught
    // and counted in callback_exceptions, so one bad callback cannot take the
    // process down with it. Same install rule and return value as above.
    bool set_conn_state_handler(conn_state_handler h) noexcept {
        return install_handler([this, &h]() noexcept {
            state_handler_ = std::move(h);
        });
    }
    // reason is borrowed and valid for the callback; includes shutdown
    // closures. Same install rule and return value as above.
    bool set_close_handler(close_handler h) noexcept {
        return install_handler([this, &h]() noexcept {
            close_handler_ = std::move(h);
        });
    }

    // Binds, listens and starts the accept thread and the reactors. False --
    // with no thread created and the lifecycle left stopped -- when called from
    // a callback, when the server is not fully stopped, or when the
    // configuration is refused; the bounds are on the fields above, and every
    // one of them is checked here rather than at first use.
    bool start() noexcept;
    // Abortive and idempotent. Stops accepting, closes the listening socket and
    // tears every connection down without draining it: queued output is
    // discarded and the peer sees RST rather than FIN. Joins the accept thread
    // and every reactor, so it belongs on the controlling thread; called from a
    // callback it only requests a stop and returns, leaving the join to a later
    // call. Queued offload tasks are dropped, not run.
    void stop()  noexcept;
    // Stop accepting, ask every open connection to close gracefully, and wait
    // up to timeout_ms for them to disappear before the normal (abortive) stop.
    // true means the connection table and the admission count are both empty --
    // which a connection aborted at the end of close_linger_ms satisfies just
    // as well, so true does not promise that nothing was reset; stats().aborted
    // is the counter that separates the two. false means the deadline was hit
    // with something still open, or that this was called from a callback, where
    // it only requests a stop and returns. Call from the controlling thread.
    bool stop_gracefully(int timeout_ms) noexcept;
    // Asks the running server to wind down and returns without joining
    // anything, which is what makes it the one lifecycle call a callback may
    // use. The reactors see the state at their next tick, and the controlling
    // thread still has to call stop() to join the threads and close the fds.
    // Not safe from a signal handler: it takes accept_fd_mutex_ and writes the
    // wake eventfd.
    void request_stop() noexcept { request_stop_internal(); }
    // Blocks while is_running() holds, polling every 200ms. It returns once
    // is_running() is false, including after request_stop() or a fatal
    // failure; workers may still be finishing cleanup, so call stop() to join
    // them. Never call it from a callback -- that thread would be waiting for
    // a condition only its own exit can satisfy, while stop() waits to join
    // it.
    void wait()  noexcept;

    // ok means accepted (written straight to wbuf on the owner thread, or
    // queued otherwise), not delivered. Shutdown or disconnection can discard
    // work.
    send_result send_to(uint64_t conn_id, const void* data,
                        size_t len) noexcept;
    // True means the close has been accepted: either queued to the owning
    // reactor, or -- when that queue was at its cap -- recorded in close_wanted
    // for do_tick's sweep, which performs the same drain-then-close within one
    // tick. False means there was nothing this call could close: no such
    // connection, no owner to hand it to, the server is not running, or the
    // owning reactor has stopped accepting (shutdown cleanup owns the
    // connection from then on). A queue-full hand-off counts in
    // close_requests_dropped even though it returns true; a lifecycle refusal
    // counts there too, because that counter reports pressure, not lost closes.
    bool       close_connection(uint64_t conn_id) noexcept;

    // Runs fn on a handler-pool worker; tasks submitted for one connection run
    // in order. Returns false when no pool is configured/running or its queue
    // is full. A message handler can copy its payload and call this, then
    // return; the reactor is not blocked. fn runs off the reactor thread, so
    // send_to from it uses the queued path. True means queued, not "will run":
    // stop() discards what is still waiting, and a connection closing does not
    // cancel an accepted task -- only its later send_to fails.
    bool offload(uint64_t conn_id, std::function<void()> fn) noexcept;

    size_t connection_count() const noexcept;
    // Snapshot of every live connection id. It allocates once per shard, so
    // bad_alloc reaches the caller (reactor_stats() also allocates its result
    // vector and can throw for the same reason). stop_gracefully() calls it
    // from a noexcept function on a 10ms loop, and catches the exception there
    // so a bad_alloc falls through to stop() and a returned false rather than
    // terminating the process.
    std::vector<uint64_t> connection_ids() const;

    // Where the listening socket actually is. Equals config::port unless that
    // was 0, in which case this is the ephemeral port the kernel chose -- the
    // only place that number exists after bind(). 0 before start() has bound
    // and after stop() has closed: no socket, no port, and a stopped server
    // must not keep reporting one. Read it after start(), not before.
    uint16_t port() const noexcept;

    // Live counters, not a snapshot: the reference stays valid until the server
    // is destroyed, and values keep moving while they are read. Each field is
    // atomic on its own; a group of them read together is not a consistent
    // picture, and the four traffic counters are published once per loop
    // iteration, so they can trail by an iteration under load.
    const server_stats& stats() const noexcept { return stats_; }

    // Per-reactor snapshot. The vector has one entry per slot used since
    // construction, in reactor-index order, and is empty before the first
    // start allocates the slots. An entry is current while its index is below
    // the reactor count of the latest successful start; surplus slots from an
    // earlier, larger run stay in the vector with `retired` set. A retired
    // slot reports no per-run state but keeps its cumulative traffic, so the
    // four totals still add up to server_stats(). After a start that failed
    // after allocation every slot is retired. The traffic counters are
    // cumulative since construction; `connections` is the count the reactor
    // last published (0 after its teardown); `last_progress_ms` is the
    // steady-clock millisecond of its last completed loop iteration (0 until
    // it runs); `dead` is set when its loop failed and the reactor was
    // quarantined -- that slot takes no new connections and its connections
    // are reset; and `stalled` is set while the watchdog sees no progress,
    // which stops new connections from being routed here but tears nothing
    // down. Reads are per-field atomics from a fixed slot array, so a
    // snapshot can mix two adjacent iterations; it is not a transactional
    // view. The result is a vector, so this call can throw bad_alloc.
    struct reactor_stats_view {
        uint64_t frames_recv = 0;
        uint64_t frames_sent = 0;
        uint64_t bytes_recv  = 0;
        uint64_t bytes_sent  = 0;
        size_t   connections = 0;
        size_t   pool_free_rbuf = 0;
        size_t   pool_free_wbuf = 0;
        int64_t  last_progress_ms = 0;
        bool     dead = false;
        // True while the watchdog considers this reactor stalled: no new
        // connections are routed to it. Always false when the watchdog is off;
        // quarantine clears it when `dead` is set, because a dead slot is not
        // sampled again.
        bool     stalled = false;
        // True when this slot is left over from a larger earlier run. Its
        // per-run fields are zero; only its cumulative traffic is meaningful.
        bool     retired = false;
    };
    std::vector<reactor_stats_view> reactor_stats() const;

    // running means: lifecycle reached running AND no fatal failure has been
    // raised. A reactor failure is not fatal while another reactor is alive:
    // the dead reactor is quarantined (no new connections, its connections
    // reset) and true keeps being returned. The last live reactor's failure,
    // or the accept thread's, raises failed_ and makes this false. Neither
    // rewrites the lifecycle state, so start()'s success/failure verdict stays
    // unambiguous.
    bool   is_running() const noexcept {
        return life_.load(std::memory_order_acquire) == life::running &&
               !failed_.load(std::memory_order_acquire);
    }
    int    tick_ms() const noexcept { return cfg_.tick_ms; }
    int    idle_timeout_ms() const noexcept { return cfg_.idle_timeout_ms; }
    int    close_linger_ms() const noexcept { return cfg_.close_linger_ms; }
    size_t rbuf_capacity() const noexcept { return cfg_.rbuf_capacity; }
    size_t wbuf_capacity() const noexcept { return cfg_.wbuf_capacity; }
    // Immutable for a run: frozen in start() before any worker exists.
    bool latency_histograms_enabled() const noexcept {
        return latency_histograms_;
    }

    // Consistent snapshot of ring selection, pre-check diagnostics and live
    // ring counters. Guarded by ring_status_mutex_ (never held across
    // syscalls, epoll waits or CV waits).
    industrial::ring_status ring_status() const noexcept {
        std::lock_guard<std::mutex> lk(ring_status_mutex_);
        industrial::ring_status out;
        try {
            out = ring_status_;
#if defined(TCP_SERVER_ENABLE_IO_URING) && TCP_SERVER_ENABLE_IO_URING
            out.liburing_version = "2.1";
#else
            out.liburing_version = "none";
#endif
        } catch (...) {
        }
        return out;
    }

 private:
    friend class sub_reactor;

    // sub_reactor internal interface
    bool   on_connection_opened(uint64_t id,
                                std::shared_ptr<connection> c) noexcept;
    void   on_connection_closed(uint64_t id) noexcept;
    server_stats&       stats_ref() noexcept { return stats_; }
    message_handler&    msg_handler_ref() noexcept { return msg_handler_; }
    conn_state_handler& state_handler_ref() noexcept {
        return state_handler_;
    }

    // Shared body of the three handler installers. The lifecycle mutex is
    // taken with try_to_lock on purpose: a setter that races start() or stop()
    // is refused rather than queued behind it. Waiting would deadlock the one
    // caller that is already forbidden but still possible -- a setter invoked
    // from a callback while the controlling thread holds this mutex inside
    // stop() and waits to join that very thread. Refusing is also the honest
    // answer: the caller wanted the handler in place before the workers
    // existed, and that moment has passed.
    //
    // Holding the same mutex start() takes is what makes the check more than
    // advisory. A plain read of life_ followed by an assignment can interleave
    // with start()'s first store; a setter that could do that would be the race
    // this exists to prevent.
    template <typename Install>
    bool install_handler(Install&& install) noexcept {
        std::unique_lock<std::mutex> lk(lifecycle_mutex_, std::try_to_lock);
        if (!lk.owns_lock() ||
            life_.load(std::memory_order_acquire) != life::stopped) {
            stats_.handler_installs_refused.fetch_add(
                1, std::memory_order_relaxed);
            return false;
        }
        try {
            install();
        } catch (...) {
            // Reachable only if a future install body throws: the std::function
            // move assignments this is used for are noexcept. Count it with the
            // same counter as a refusal, because the caller's question is the
            // same ("did my handler go in?"), and answer it the same way.
            stats_.handler_installs_refused.fetch_add(
                1, std::memory_order_relaxed);
            return false;
        }
        return true;
    }

    // ---- test seam ---------------------------------------------------------
    // The fault switches are present in every build and checked in every
    // build, because a class whose definition varies with a macro is an ODR
    // hazard: two translation units that disagree about this class have no
    // defined behaviour, and the failure shows up as a missing member at link
    // time or as a wrong offset at run time, far from the build flag that
    // caused it.
    //
    // That is the argument for always present, not for public. They are
    // private, and reachable only through `test_access`, which this class
    // befriends and which the test support header defines. Nothing that merely
    // holds a server reference can fire one -- which used to be the whole
    // hazard: a stray line anywhere in the process could kill a reactor, and
    // in production no less.
    friend struct test_access;
    // One-shot: the next loop iteration of exactly one reactor throws. The
    // switch is consumed with a load followed by an exchange, so two reactors
    // cannot both observe true (a load/store pair let every reactor scheduled
    // in the same window throw, which made "one deterministic death"
    // untestable). The loop reads it with a relaxed load and only pays for the
    // exchange when it is set.
    std::atomic<bool> fail_worker_for_test_{false};
    std::atomic<bool> fail_accept_for_test_{false};
    // One-shot, -1 = off. Otherwise the reactor whose index matches throws on
    // its next loop iteration; the switch resets itself to -1 when it fires.
    // The fault-injection suite uses it to quarantine a chosen reactor -- in
    // particular the one owning a connection, found through
    // reactor_stats()[i].connections.
    std::atomic<int> fail_worker_reactor_for_test_{-1};
    // One-shot: the next accept setup's listener registration fails, after the
    // spare descriptor has been opened. Used to prove a failed start releases
    // the spare as well as the descriptors start() knows about.
    std::atomic<bool> fail_epoll_add_for_test_{false};
    // One-shot: the next handler-pool start refuses, after the listening
    // socket, the reactors and the accept thread exist. Used to prove the
    // deepest start rollback joins and releases all of them. Checked before
    // the no-pool early return, so it fires on any configuration.
    std::atomic<bool> fail_handler_pool_for_test_{false};
    // -1 = off. Otherwise the Nth reactor start (zero-based) refuses, after
    // N reactors have already started, which exercises the partial-set
    // teardown. One-shot: reset to -1 when it fires.
    std::atomic<int> fail_reactor_start_after_for_test_{-1};
    // One-shot: the next submit_close() reports a full queue. Used to prove
    // that a refused close request still reaches the connection through the
    // tick sweep.
    std::atomic<bool> fail_close_enqueue_for_test_{false};
    // -1 = off. Otherwise the next start() uses this many reactors instead of
    // config::resolved_reactor_count(), clamped to [1, k_max_reactors]. Lets
    // the fault-injection suite shrink or grow the pool between runs without
    // depending on hardware_concurrency() changing. Persistent until reset,
    // because a test needs two consecutive starts to disagree.
    std::atomic<int> resolved_reactor_count_for_test_{-1};
    // Watchdog/quarantine interleaving seam. -1 = off. When
    // check_reactor_stalls() has decided slot `index` is stalled but has not
    // published the flag, it sets entered and spins until the index changes;
    // finished advances after every check call, so a test can wait for the
    // parked call to return. All three are private like the other switches;
    // see test_access.
    std::atomic<int>      stall_pause_index_for_test_{-1};
    std::atomic<bool>     stall_check_entered_for_test_{false};
    std::atomic<uint64_t> stall_check_finished_for_test_{0};
    // Run the real reactor-failure path for one reactor from the calling
    // thread. Guarded against a second notification for the same reactor,
    // which would decrement live_reactors_ twice.
    void fail_reactor_for_test_(int index) noexcept;

    // Lifecycle states. Only the thread holding lifecycle_mutex_ moves the
    // state out of/into stopped; threads that merely observe a fatal error use
    // fail().
    enum class life : int {
        stopped = 0, starting = 1, running = 2, stopping = 3
    };

    // Single upward-only failure flag, raised by the accept loop and by the
    // last live reactor. A reactor failing while another is alive does not
    // touch it: that reactor is quarantined, not a server failure.
    // Independent of the lifecycle state so it can be raised concurrently.
    void fail() noexcept { failed_.store(true, std::memory_order_release); }
    // Step down from running and wake everyone; no-op unless running.
    void  request_stop_internal() noexcept {
        life expected = life::running;
        if (life_.compare_exchange_strong(expected, life::stopping,
                                          std::memory_order_acq_rel)) {
            wake_accept_loop();
            // The reactors are not woken here, so one of them may sit in
            // epoll_wait for up to tick_ms before it sees the state and leaves.
            // Waking them means touching reactors_ from here, and this runs on
            // three different threads: a caller's, the accept loop's, and a
            // callback's (sub_reactor::stop() routes a stop from inside a
            // callback through here). reactors_ is only mutated by stop(),
            // under lifecycle_mutex_ -- which cannot be taken here, because
            // that same callback path already holds it. So the choice is a lock
            // that deadlocks or a read that races a clear().
            //
            // Left as it is on purpose: stop() wakes every reactor itself and
            // joins them, so only the request_stop() + wait() pairing sees
            // this, and wait() polls at 200ms -- coarser than the tick_ms it
            // would save.
        }
    }
    void wake_accept_loop() noexcept;
    // Stop the accept thread and leave the reactors running. Idempotent; used
    // by stop_gracefully() before it closes the live connections, and by
    // stop().
    void stop_accepting() noexcept;
    // Optional handler offload pool; no-op when config::handler_threads == 0.
    bool start_handler_pool() noexcept;
    void stop_handler_pool() noexcept;
    void handler_worker() noexcept;

    // start()'s phases. validate_start_config() resolves and checks the
    // configuration, leaving the lifecycle at stopped when it refuses. The
    // resource phases are undone by rollback_start(); start_rollback runs that
    // undo on any exit between the first acquired resource and success.
    bool validate_start_config() noexcept;
    // G3 ring status, lifecycle accounting and startup barrier helpers.
    void note_ring_opened(unsigned sq, unsigned cq,
                          unsigned features) noexcept;
    void note_ring_closed() noexcept;
    void note_cq_eventfd_opened() noexcept;
    void note_cq_eventfd_closed() noexcept;
    void note_unexpected_cqes(uint64_t n) noexcept;
    void note_business_tx_stats(uint64_t sub, uint64_t cqe, uint64_t csub,
                                uint64_t ccqe) noexcept;
    void note_business_rx_stats(uint64_t rsub, uint64_t rcqe, uint64_t rcsub,
                                uint64_t rccqe) noexcept;
    void publish_ring_base_status(const char* reason, const char* stage,
                                  int raw_errno) noexcept;
    void publish_ring_outcome(const char* reason, const char* stage,
                              int raw_errno, int failed_owner,
                              bool active,
                              const char* effective = "E") noexcept;
    void report_ring_precheck(int owner_idx,
                              detail::ring_precheck_result&& res) noexcept;
    void signal_ring_barrier_abort() noexcept;
    bool e_resource_recheck(size_t run_reactors, int* err_out) noexcept;
    int  run_ring_startup_phase(int n_reactors) noexcept;
    void warn_deadline_granularity() noexcept;
    void warn_fd_ceiling() noexcept;
    bool start_reactors(int n_reactors) noexcept;
    bool start_accept_and_handlers() noexcept;
    void rollback_start() noexcept;
    struct start_rollback {
        explicit start_rollback(multi_reactor_server* s) noexcept
            : server(s) {}
        start_rollback(const start_rollback&) = delete;
        start_rollback& operator=(const start_rollback&) = delete;
        start_rollback(start_rollback&&) = delete;
        start_rollback& operator=(start_rollback&&) = delete;
        ~start_rollback() { if (armed) server->rollback_start(); }
        void dismiss() noexcept { armed = false; }
        multi_reactor_server* server;
        bool armed = true;
    };

    bool        init_listen_socket() noexcept;
    // The one place the listening socket is closed, so that "no socket" and "no
    // port" cannot drift apart: a port() that outlives its socket reads like a
    // server that is still there.
    void        close_listen_socket() noexcept;
    void        accept_loop(std::promise<bool>& ready) noexcept;
    // accept_loop's parts. open/close own the four descriptors this thread
    // holds; accept_cleanup guarantees the close runs on every exit. The two
    // outcome enums name jumps that used to be indistinguishable `break`s:
    // one ends a wait, the other ends only the bounded accept round.
    enum class accept_wait_outcome { events, interrupted, fatal };
    enum class accept_batch_outcome { round_done, round_stopped };
    accept_wait_outcome wait_for_accept_events(
        io_event* events, int capacity, int& n) noexcept;
    bool        drain_accept_events(const io_event* events,
                                    int n) noexcept;
    accept_batch_outcome accept_ready_connections() noexcept;
    bool        open_accept_descriptors() noexcept;
    void        close_accept_descriptors() noexcept;
    enum class accept_salvage { progress, backoff, stop };
    accept_salvage salvage_descriptor_exhaustion(int accept_errno) noexcept;
    // A drained accept round is dispatched in reactor bursts of this many
    // consecutive connections; shorter rounds stay per-connection round-robin
    // so low-rate activity still spreads across reactors.
    static constexpr int    k_max_accept_per_round = 256;
    static constexpr size_t k_conn_burst = 16;
    struct accept_pending {
        fd_guard fd;
        struct sockaddr_storage ss;
        socklen_t slen = 0;
        // Captured right after accept4, before the socket waits in the batch:
        // the idle timeout must start at accept, not at reactor registration.
        int64_t   accepted_ms = 0;
    };
    bool prepare_accept(accept_pending& entry, sub_reactor*& target,
                        sub_reactor::new_conn_task& out) noexcept;
    void flush_accept_batch(accept_pending* batch, int count) noexcept;
    struct accept_cleanup {
        multi_reactor_server* server;
        ~accept_cleanup() { server->close_accept_descriptors(); }
    };
    sub_reactor* pick_reactor() noexcept;
    // Called by a reactor whose loop is leaving through a failure. Marks the
    // reactor quarantined, counts it, and stops the server only when it was the
    // last live one. The accept thread is woken so it reaps the dead reactor
    // promptly. Exactly one call per failed reactor: the loop has one catch and
    // one non-EINTR epoll_wait exit, and both break out.
    void on_reactor_failed(sub_reactor* r) noexcept;
    // Accept-thread-only reaper: joins each dead reactor once, closing its
    // epoll fd and eventfd. reactors_ is stable while the accept thread runs,
    // and stop()/stop_gracefully() join that thread before touching the vector,
    // so the join below never races another join.
    void reap_dead_reactors() noexcept;
    // Per-reactor slots: allocated once at the maximum reactor count so a
    // changed resolved count between restarts can never index past them.
    bool ensure_reactor_slots(size_t n) noexcept;
    void check_reactor_stalls() noexcept;
    // How long the accept thread may park in epoll_wait. With the watchdog
    // enabled it must sample faster than the timeout, or a stall that ends
    // between two samples is never observed; 500 ms is the ceiling because
    // this thread also reaps dead reactors and drains admissions.
    int  accept_wait_ms() const noexcept;
    std::unique_ptr<reactor_slot[]> reactor_slots_;
    // Slots [0, reactor_slot_count_) are exposed. It is the high-water mark
    // of every resolved reactor count, never shrunk, so cumulative traffic in
    // slots retired by a smaller run stays visible and reconciles with
    // server_stats().
    std::atomic<size_t>             reactor_slot_count_{0};
    // Slots [0, reactor_run_count_) belong to the current (or most recent
    // successful) run; slots above it are retired. Zero after a failed start.
    std::atomic<size_t>             reactor_run_count_{0};
    std::atomic<reactor_slot*>      published_slots_{nullptr};

    config cfg_;
    // Snapshot of cfg_.latency_histograms, written in start() before any
    // worker thread exists and immutable for the whole run, so workers read
    // it without synchronization.
    bool latency_histograms_ = false;
    int listen_fd_ = -1;
    io_backend accept_io_;
    // One descriptor held in reserve so that EMFILE can be answered instead of
    // waited out (see salvage_descriptor_exhaustion). Created by
    // open_accept_descriptors() under accept_fd_mutex_, accept-thread-owned
    // after that, and closed with the other two on the way out.
    int spare_fd_  = -1;
    // Rate limit for the out-of-descriptors warning: a storm would otherwise
    // print once per failed accept, which is hundreds of lines a second.
    int64_t last_fd_log_ms_ = 0;
    // Whether accepted sockets carry the options set on the listener, probed
    // once on the first admitted connection; accept-thread-only.
    bool accept_options_probed_ = false;
    bool accept_options_inherited_ = false;
    // Accept-thread scratch for one reactor burst, reserved at accept setup so
    // a burst handoff never allocates per connection.
    std::vector<sub_reactor::new_conn_task> accept_conn_batch_;
    // Resolved from the bound socket, never from cfg_. The obvious alternative
    // -- writing it back into cfg_.port after bind() -- makes the next start()
    // after a stop() bind last run's throwaway number instead of asking for a
    // fresh one, which is a worse surprise than the one being fixed.
    std::atomic<uint16_t> bound_port_{0};

    std::atomic<life>     life_{life::stopped};
    std::atomic<bool>     failed_{false};
    // True while the accept thread may hand new connections to reactors.
    // Cleared at the start of a graceful drain, so no new connection is
    // admitted while it runs; stop() clears it as well.
    std::atomic<bool>     accepting_{false};
    std::atomic<uint64_t> next_conn_id_{1};
    std::atomic<size_t>   next_reactor_{0};
    // How many reactors are still alive. start_reactors() sets it to the full
    // set before any reactor thread exists; on_reactor_failed() decrements it,
    // and the decrement that takes it to 0 is what fails the server. This
    // single atomic is the last-live decision: scanning per-reactor flags after
    // a store would be a Dekker race that weak memory models are free to lose.
    std::atomic<size_t>   live_reactors_{0};
    // Serializes start() and stop(); stop_gracefully() only takes it through
    // its final stop(), so it assumes the same controlling thread as those two
    // and must not run concurrently with them. Submissions hold their barrier
    // only until queued. stop releases it before joining so worker callbacks
    // can finish.
    std::mutex lifecycle_mutex_;
    // G3 ring status snapshot and startup barrier state. All fields exist in
    // every build so class layout is independent of the macro. Barrier mutex
    // and status mutex are never held together, nor across syscalls.
    mutable std::mutex ring_status_mutex_;
    industrial::ring_status ring_status_;
    std::mutex ring_barrier_mutex_;
    std::condition_variable ring_barrier_cv_;
    std::atomic<bool> ring_barrier_active_{false};
    // Sticky for object lifetime once pre-check retirement is unprovable:
    // start() refuses permanently (C4, design.md §3, ADR 0004).
    std::atomic<bool> ring_quarantine_latched_{false};
    int ring_barrier_decision_ = 0;  // 0 = wait, 1 = proceed, 2 = abort
    size_t ring_barrier_expected_ = 0;
    size_t ring_barrier_reported_ = 0;
    std::vector<detail::ring_precheck_result> ring_barrier_results_;
    // Covers publication, wake writes, and fd teardown.
    std::mutex accept_fd_mutex_;
    inline static thread_local multi_reactor_server* callback_server_ = nullptr;
    struct callback_scope {
        multi_reactor_server* previous;
        explicit callback_scope(multi_reactor_server* server) noexcept
            : previous(callback_server_) { callback_server_ = server; }
        ~callback_scope() { callback_server_ = previous; }
    };
    // The non-owner send/close path used to serialize on one submission lock
    // and one connection-map lock per call. Shard both by connection id: a
    // sender contends only with senders for the same shard, and stop() takes
    // every shard once to drain them all. The shards are line-aligned so two
    // locks never share a cache line.
    static constexpr size_t k_conn_shards = 16;
    struct alignas(64) submission_shard {
        std::shared_mutex mutex;
    };
    struct alignas(64) conn_shard {
        mutable std::shared_mutex mutex;
        std::unordered_map<uint64_t, std::shared_ptr<connection>> map;
    };
    static size_t conn_shard_for(uint64_t id) noexcept {
        return static_cast<size_t>(id) % k_conn_shards;
    }
    std::array<submission_shard, k_conn_shards> submission_shards_;
    std::array<conn_shard, k_conn_shards> conn_shards_;
    // Queued accepted sockets + live connections, owned by admission tickets.
    std::atomic<size_t> admitted_{0};
    // Admission hardening, resolved by start() from the configuration.
    size_t                       per_conn_buffer_bytes_ = 0;
    size_t                       max_buffer_bytes_ = 0;
    std::shared_ptr<ip_admission> ip_table_;

    std::vector<std::unique_ptr<sub_reactor>> reactors_;
    std::thread                              accept_thread_;

    std::vector<std::thread> handler_threads_;
    std::mutex               handler_mutex_;
    std::condition_variable  handler_cv_;
    struct handler_conn {
        uint64_t id = 0;
        std::deque<std::function<void()>> queue;
        bool active = false;
        bool in_ready = false;
        handler_conn* next_ready = nullptr;
    };
    std::unordered_map<uint64_t, handler_conn> handler_queues_;
    handler_conn* handler_ready_head_ = nullptr;
    handler_conn* handler_ready_tail_ = nullptr;
    std::atomic<bool>            handler_running_{false};
    std::atomic<size_t>          handler_queued_{0};

    server_stats      stats_;
    message_handler   msg_handler_;
    conn_state_handler state_handler_;
    close_handler     close_handler_;
};

// ====================================================================
//                         sub_reactor implementation
// ====================================================================

inline bool sub_reactor::start() noexcept {
    if (server_->fail_reactor_start_after_for_test_.load(
            std::memory_order_relaxed) >= 0) {
        if (server_->fail_reactor_start_after_for_test_.fetch_sub(
                1, std::memory_order_relaxed) == 0) {
            server_->fail_reactor_start_after_for_test_.store(
                -1, std::memory_order_relaxed);
            return false;
        }
    }
    if (running_.exchange(true)) return true;

    reactor_slot* slots =
        server_->published_slots_.load(std::memory_order_acquire);
    slot_ = slots ? &slots[idx_] : nullptr;

    if (!io_.open(REACTOR_WAKE_TAG)) {
        running_.store(false); return false;
    }

    // Computed here rather than in the constructor: the reactor count and the
    // connection ceiling are both decisions the server makes later, and this is
    // the first point at which both are final. Use the count the server
    // actually started (published in reactor_run_count_ before these threads
    // exist), not a fresh resolution of the config: start() may have applied
    // resolved_reactor_count_for_test_, and dividing by the un-overridden
    // number would shrink every queue below its intended share.
    const size_t run_reactors = std::max<size_t>(
        1, server_->reactor_run_count_.load(std::memory_order_acquire));
    const size_t share =
        static_cast<size_t>(server_->cfg_.max_connections) / run_reactors;
    pending_task_cap_ = std::max(k_min_pending_tasks, share * 4);
    data_task_cap_ = pending_task_cap_ - k_control_task_reserve;
    // Fixed for this run; all connections on this reactor share two sizes.
    rbuf_pool_.init(server_->rbuf_capacity());
    wbuf_pool_.init(server_->wbuf_capacity());
    // Both batch vectors reserve the cap up front, so the swap in
    // process_pending() never allocates. Connection handoffs get a small
    // initial reservation and grow amortized rather than reserving cap-sized
    // buffers for every reactor.
    try {
        pending_tasks_.reserve(pending_task_cap_);
        active_tasks_.reserve(pending_task_cap_);
        const size_t conn_hint =
            std::min<size_t>(pending_task_cap_, 256);
        pending_conns_.reserve(conn_hint);
        active_conns_.reserve(conn_hint);
        frame_scratch_.resize(MAX_FRAME_PAYLOAD);
        // A rehash is an O(connections) pause on this thread, and a connect
        // burst is exactly when one would land. Sized for half again this
        // reactor's fair share, so a moderately uneven spread does not reach
        // it.
        conns_.reserve(std::max<size_t>(1024, share + share / 2));
        // G4/G5 preallocated slot tables and quarantine holder. Allocated
        // before the owner thread exists; steady-state T/H never allocates.
        t_tx_mode_ = false;
        h_rx_mode_ = false;
        tx_slot_cap_ = 0;
        tx_slot_cursor_ = 0;
        tx_inflight_count_ = 0;
        rx_slot_cap_ = 0;
        rx_slot_cursor_ = 0;
        rx_inflight_count_ = 0;
        rx_max_inflight_ = 0;
        unsub_head_ = unsub_count_ = unsub_cap_ = 0;
        tx_retiring_head_ = tx_deferred_head_ = tx_deferred_tail_ = nullptr;
        rx_deferred_head_ = rx_deferred_tail_ = nullptr;
        tx_retire_actionable_ = false;
        tx_defer_next_retry_ms = 0;
        rx_defer_next_retry_ms = 0;
        tx_stats_sub_ = tx_stats_cqe_ = tx_stats_csub_ = tx_stats_ccqe_ = 0;
        rx_stats_sub_ = rx_stats_cqe_ = rx_stats_csub_ = rx_stats_ccqe_ = 0;
#if defined(TCP_SERVER_ENABLE_IO_URING) && TCP_SERVER_ENABLE_IO_URING
        if ((server_->cfg_.io_uring_tx || server_->cfg_.io_uring_rx) &&
            server_->cfg_.io_uring_policy != "epoll") {
            const size_t cap =
                std::min<size_t>(65536, std::max<size_t>(1024, share));
            tx_slots_.reset(new tx_slot[cap]);
            for (size_t i = 0; i < cap; ++i) {
                // Reactor salt in high byte keeps tokens distinct across
                // reactor rings; low 24 bits increment on each slot reuse.
                tx_slots_[i].generation =
                    (static_cast<uint32_t>(idx_ + 1) << 24) | 1u;
            }
            tx_slot_cap_ = cap;
            tx_max_inflight_ = std::min<size_t>(
                cap, std::max<size_t>(64, server_->cfg_.io_uring_entries));
            if (server_->cfg_.io_uring_rx) {
                rx_slots_.reset(new rx_slot[cap]);
                for (size_t i = 0; i < cap; ++i) {
                    rx_slots_[i].generation =
                        (static_cast<uint32_t>(idx_ + 1) << 24) | 1u;
                }
                rx_slot_cap_ = cap;
                rx_max_inflight_ = tx_max_inflight_;
            }
            // Unified SQ submission ledger shared by TX target/cancel and RX
            // target/cancel entries (4 kinds per slot cap).
            unsub_ring_.reset(new uint32_t[cap * 4]);
            unsub_cap_ = cap * 4;
            tx_quarantined_.reset(
                new std::vector<std::shared_ptr<connection>>());
            tx_quarantined_->reserve(server_->cfg_.io_uring_rx ? 2 * cap
                                                               : cap);
        }
#endif
    } catch (...) {
        io_.close();
        running_.store(false); return false;
    }

    try {
        thread_ = std::thread([this]() noexcept { loop(); });
    } catch (...) {
        io_.close();
        running_.store(false); return false;
    }
    return true;
}

inline void sub_reactor::stop() noexcept {
    if (server_->callback_server_ == server_) {
        server_->request_stop(); return;
    }
    {
        std::lock_guard<std::mutex> lk(pending_mutex_);
        running_.store(false);
        wakeup();
    }
    // Wake any owner thread parked on the ring startup barrier.
    {
        std::lock_guard<std::mutex> blk(server_->ring_barrier_mutex_);
        if (server_->ring_barrier_active_)
            server_->ring_barrier_decision_ = 2;
    }
    server_->ring_barrier_cv_.notify_all();
    if (thread_.joinable()) thread_.join();
    cleanup();
    teardown_ring();
    std::lock_guard<std::mutex> lk(pending_mutex_);
    io_.close();
}

inline void sub_reactor::cleanup(const char* reason) noexcept {
    multi_reactor_server::callback_scope callbacks(server_);
    // Discard waiting tasks. A new_conn_task's fd_guard closes an unclaimed
    // socket and its admission ticket releases the reservation; a send_task's
    // frame vector is freed with the task.
    {
        std::lock_guard<std::mutex> lk(pending_mutex_);
        server_->stats_ref().pending_tasks_depth.fetch_sub(
            pending_tasks_.size() + pending_conns_.size(),
            std::memory_order_relaxed);
        // The send_tasks dropped here already counted their frames into
        // pending_bytes when they were submitted, and that reservation is not
        // given back. It is not a leak: pending_bytes is per connection and
        // every connection is torn down below, so the count dies with its
        // owner. It does mean bytes_dropped and queue_drops do not see these
        // frames -- at shutdown there is no connection left for them to be
        // about, which is the same reason discard_pending_output() owns only
        // the wbuf half.
        pending_tasks_.clear();
        pending_conns_.clear();
    }

    if (!t_tx_mode_) {
        while (!conns_.empty()) {
            // Shutdown cannot wait out anyone's half-close -- the reactor is
            // leaving and there is no thread left to deliver a parked
            // connection's last bytes. Abort explicitly, and account the
            // undelivered bytes as drops rather than pretending they went out.
            std::shared_ptr<connection> c = conns_.begin()->second;
            close_conn(c.get(), reason, false);
        }
    } else {
        // T mode: connections with outstanding TX slots defer teardown into
        // tx_retiring until targets and cancels settle, so a naive
        // `while (!conns_.empty())` would spin on a deferred entry.
        for (auto it = conns_.begin(); it != conns_.end();) {
            auto cur = it++;
            std::shared_ptr<connection> c = cur->second;
            if (!c->tx_retiring) close_conn(c.get(), reason, false);
        }
        pump_t_cleanup(reason);
        quarantine_remaining_tx();
        while (!conns_.empty()) {
            std::shared_ptr<connection> c = conns_.begin()->second;
            teardown_closed_final(c.get(), reason, false);
        }
        flush_tx_stats();
        flush_rx_stats();
    }
    flush_close_callbacks();
    active_tasks_.clear();
    active_conns_.clear();
    conns_.clear();
    // The slot is read by operators after a stop/quarantine; leaving the last
    // published count behind reports connections that no longer exist.
    if (slot_) slot_->connections.store(0, std::memory_order_relaxed);
}

inline void sub_reactor::wakeup() noexcept {
    io_.wake();
}

inline void sub_reactor::drain_wakeup() noexcept {
    io_.drain_wake();
}

// ==================== G3 ring lifecycle ====================

inline void sub_reactor::drain_cq_eventfd() noexcept {
    if (cq_efd_ < 0) return;
    for (;;) {
        uint64_t v = 0;
        ssize_t r = ::read(cq_efd_, &v, sizeof(v));
        if (r == static_cast<ssize_t>(sizeof(v))) continue;
        if (r < 0 && errno == EINTR) continue;
        break;
    }
}

inline void sub_reactor::teardown_ring() noexcept {
    // Quarantined rings (unprovable retirement) are intentionally never
    // closed, never reused, and never restarted on this sub_reactor. Kernel
    // or mock may still access probe buffers, so keep memory and fds alive.
    if (ring_quarantined_) return;
    if (cq_efd_ >= 0) {
        if (cq_added_to_epoll_) {
            (void)io_.del(cq_efd_);
            cq_added_to_epoll_ = false;
        }
        if (ring_registered_efd_ && ring_handle_) {
            ring_policy::unregister_cq_eventfd(ring_handle_);
            ring_registered_efd_ = false;
        }
        ::close(cq_efd_);
        cq_efd_ = -1;
        server_->note_cq_eventfd_closed();
    }
    ring_registered_efd_ = false;
    if (ring_handle_) {
        ring_policy::close_ring(ring_handle_);
        ring_handle_ = nullptr;
        ring_fd_ = -1;
        cq_runnable_ = false;
        server_->note_ring_closed();
    }
}

inline void sub_reactor::handle_ring_cq_event() noexcept {
    drain_cq_eventfd();
    if (!ring_handle_) {
        cq_runnable_ = false;
        return;
    }
    // Bounded steady-state reap (256 CQEs / 2ms). In T mode business TX target
    // and cancel control tokens route to their slot ledgers; unknown, stale or
    // duplicate tokens (and everything in non-T G3 mode) count unexpected and
    // never touch conns_.
    uint64_t reaped = 0;
    uint64_t unexpected = 0;
    unsigned count_budget = 256;
    const auto start = std::chrono::steady_clock::now();
    bool budget_exhausted = false;
    ring_cqe batch[64];
    while (count_budget > 0) {
        if (std::chrono::steady_clock::now() - start >=
            std::chrono::milliseconds(2)) {
            budget_exhausted = true;
            break;
        }
        const unsigned want = count_budget < 64 ? count_budget : 64;
        const unsigned n = ring_policy::reap(ring_handle_, batch, want);
        reaped += n;
        count_budget -= n;
        for (unsigned i = 0; i < n; ++i) {
            if (t_tx_mode_) handle_t_cqe(batch[i]);
            else ++unexpected;
        }
        if (n < want) break;
    }
    if (count_budget == 0) budget_exhausted = true;
    if (!t_tx_mode_) unexpected = reaped;
    if (unexpected > 0) server_->note_unexpected_cqes(unexpected);
    cq_runnable_ = budget_exhausted;
    if (t_tx_mode_) {
        if (h_rx_mode_) drive_deferred_rx(32);
        drive_deferred_tx(32);
        process_tx_retirements();
        flush_tx_stats();
        flush_rx_stats();
    }
}

// ==================== G4 T-mode business TX ====================

inline void sub_reactor::flush_tx_stats() noexcept {
    if (tx_stats_sub_ == 0 && tx_stats_cqe_ == 0 && tx_stats_csub_ == 0 &&
        tx_stats_ccqe_ == 0)
        return;
    server_->note_business_tx_stats(tx_stats_sub_, tx_stats_cqe_,
                                    tx_stats_csub_, tx_stats_ccqe_);
    tx_stats_sub_ = tx_stats_cqe_ = tx_stats_csub_ = tx_stats_ccqe_ = 0;
}

inline void sub_reactor::push_unsub_tx(uint32_t entry) noexcept {
    if (unsub_count_ >= unsub_cap_ || unsub_cap_ == 0) return;
    unsub_ring_[(unsub_head_ + unsub_count_) % unsub_cap_] = entry;
    ++unsub_count_;
}

inline void sub_reactor::flush_tx_submit() noexcept {
    if (!ring_handle_ || unsub_count_ == 0 || unsub_cap_ == 0) return;
    // submit() pushes every business SQE obtained via get_sqe (TX target/cancel
    // and RX target/cancel in preparation order). Counts preps via the
    // stats counters, never submit retries. Short submit or a failed enter
    // keeps unsubmitted SQEs queued for a later pump pass instead of dropping
    // or duplicating them. Entry high bits: 0x0 TX target, 0x8 TX cancel,
    // 0x4 RX target, 0xC RX cancel; idx in low 16 bits.
    for (int pass = 0; pass < 4 && unsub_count_ > 0; ++pass) {
        unsigned n = 0;
        const int rc = ring_policy::submit(ring_handle_, &n);
        if (rc != 0) return;   // SQ ring tail kept by liburing; retry later
        size_t done = static_cast<size_t>(n);
        // rc == 0 with n == 0 means liburing/kernel already consumed all SQEs.
        if (done == 0 || done > unsub_count_) done = unsub_count_;
        for (size_t i = 0; i < done; ++i) {
            const uint32_t e = unsub_ring_[unsub_head_];
            unsub_head_ = (unsub_head_ + 1) % unsub_cap_;
            --unsub_count_;
            const size_t idx = static_cast<size_t>(e & 0xFFFFu);
            if ((e & 0x40000000u) != 0) {
                if (idx >= rx_slot_cap_ || !rx_slots_ ||
                    !rx_slots_[idx].active)
                    continue;
                rx_slot& rs = rx_slots_[idx];
                if ((e & 0x80000000u) != 0) rs.cancel_submitted = true;
                else rs.sq_submitted = true;
            } else {
                if (idx >= tx_slot_cap_ || !tx_slots_ ||
                    !tx_slots_[idx].active)
                    continue;
                tx_slot& s = tx_slots_[idx];
                if ((e & 0x80000000u) != 0) s.cancel_submitted = true;
                else s.sq_submitted = true;
            }
        }
    }
}

inline void sub_reactor::release_tx_slot(size_t idx) noexcept {
    tx_slot& s = tx_slots_[idx];
    // A slot returns to Idle only once its target CQE arrived (proving kernel
    // finished with SQE/iovec/wbuf lease) AND any issued cancel CQE settled.
    if (!s.active || !s.target_done ||
        (s.cancel_issued && !s.cancel_done))
        return;
    connection* c = s.conn;
    s.active = false;
    s.sq_submitted = false;
    s.target_done = false;
    s.cancel_issued = false;
    s.cancel_submitted = false;
    s.cancel_done = false;
    s.conn = nullptr;
    s.conn_id = 0;
    s.fd = -1;
    s.offered = 0;
    s.token = 0;
    s.cancel_token = 0;
    s.generation += 1;
    if (s.generation == 0) s.gen_exhausted = true;  // never wrap
    if (c && c->tx_slot_index == static_cast<int32_t>(idx))
        c->tx_slot_index = -1;
    if (tx_slot_cap_ > 0) tx_slot_cursor_ = (idx + 1) % tx_slot_cap_;
}

inline void sub_reactor::defer_tx_conn(connection* c) noexcept {
    if (!c || c->tx_deferred || c->tx_retiring) return;
    c->tx_deferred = true;
    c->tx_def_prev = tx_deferred_tail_;
    c->tx_def_next = nullptr;
    if (tx_deferred_tail_) tx_deferred_tail_->tx_def_next = c;
    else tx_deferred_head_ = c;
    tx_deferred_tail_ = c;
}

inline void sub_reactor::undefer_tx_conn(connection* c) noexcept {
    if (!c || !c->tx_deferred) return;
    if (c->tx_def_prev) c->tx_def_prev->tx_def_next = c->tx_def_next;
    else tx_deferred_head_ = c->tx_def_next;
    if (c->tx_def_next) c->tx_def_next->tx_def_prev = c->tx_def_prev;
    else tx_deferred_tail_ = c->tx_def_prev;
    c->tx_def_next = c->tx_def_prev = nullptr;
    c->tx_deferred = false;
}

inline void sub_reactor::drive_deferred_tx(size_t max_count) noexcept {
    size_t n = 0;
    while (n < max_count && tx_deferred_head_ != nullptr) {
        connection* c = tx_deferred_head_;
        ++n;
        undefer_tx_conn(c);
        if (c->tx_retiring || c->sm.closed() || c->wbuf.empty()) continue;
        if (t_drive_tx(c)) continue;   // submitted a lease; moved to in-flight
        // t_drive_tx either re-deferred at tail (round-robin on capacity) or
        // finished without work; both stay non-blocking and write-disarmed.
    }
}

// ==================== G5 H-mode business RX helpers ====================

inline void sub_reactor::flush_rx_stats() noexcept {
    if (rx_stats_sub_ == 0 && rx_stats_cqe_ == 0 && rx_stats_csub_ == 0 &&
        rx_stats_ccqe_ == 0)
        return;
    server_->note_business_rx_stats(rx_stats_sub_, rx_stats_cqe_,
                                    rx_stats_csub_, rx_stats_ccqe_);
    rx_stats_sub_ = rx_stats_cqe_ = rx_stats_csub_ = rx_stats_ccqe_ = 0;
}

inline void sub_reactor::release_rx_slot(size_t idx) noexcept {
    if (!rx_slots_ || idx >= rx_slot_cap_) return;
    rx_slot& s = rx_slots_[idx];
    // Idle only once target CQE arrived (kernel done with rbuf lease) and any
    // issued cancel CQE also settled. rx_inflight_count_ was decremented on
    // the target_done transition, never here (mirrors release_tx_slot).
    if (!s.active || !s.target_done ||
        (s.cancel_issued && !s.cancel_done))
        return;
    connection* c = s.conn;
    s.active = false;
    s.sq_submitted = false;
    s.target_done = false;
    s.cancel_issued = false;
    s.cancel_submitted = false;
    s.cancel_done = false;
    s.conn = nullptr;
    s.conn_id = 0;
    s.fd = -1;
    s.offered = 0;
    s.buf = nullptr;
    s.token = 0;
    s.cancel_token = 0;
    s.generation += 1;
    if (s.generation == 0) s.gen_exhausted = true;  // never wrap
    if (c && c->rx_slot_index == static_cast<int32_t>(idx)) {
        c->rx_slot_index = -1;
        if (c->epoll_hup_quiesced) {
            c->epoll_hup_quiesced = false;
            if (!c->tx_retiring && !c->sm.closed() && c->fd >= 0 &&
                running_.load(std::memory_order_acquire)) {
                apply_interest(c, "epoll interest registration failed");
            }
        }
    }
    if (rx_slot_cap_ > 0) rx_slot_cursor_ = (idx + 1) % rx_slot_cap_;
}

inline void sub_reactor::defer_rx_conn(connection* c) noexcept {
    if (!c || c->rx_deferred || c->tx_retiring || c->sm.closed()) return;
    c->rx_deferred = true;
    c->rx_def_prev = rx_deferred_tail_;
    c->rx_def_next = nullptr;
    if (rx_deferred_tail_) rx_deferred_tail_->rx_def_next = c;
    else rx_deferred_head_ = c;
    rx_deferred_tail_ = c;
    const int64_t retry_at = now_ms() + 20;
    if (rx_defer_next_retry_ms == 0 || retry_at < rx_defer_next_retry_ms)
        rx_defer_next_retry_ms = retry_at;
}

inline void sub_reactor::undefer_rx_conn(connection* c) noexcept {
    if (!c || !c->rx_deferred) return;
    if (c->rx_def_prev) c->rx_def_prev->rx_def_next = c->rx_def_next;
    else rx_deferred_head_ = c->rx_def_next;
    if (c->rx_def_next) c->rx_def_next->rx_def_prev = c->rx_def_prev;
    else rx_deferred_tail_ = c->rx_def_prev;
    c->rx_def_next = c->rx_def_prev = nullptr;
    c->rx_deferred = false;
    if (rx_deferred_head_ == nullptr) rx_defer_next_retry_ms = 0;
}

inline void sub_reactor::drive_deferred_rx(size_t max_count) noexcept {
    size_t n = 0;
    while (n < max_count && rx_deferred_head_ != nullptr) {
        connection* c = rx_deferred_head_;
        ++n;
        undefer_rx_conn(c);
        if (c->tx_retiring || c->sm.closed() || c->fd < 0 ||
            c->sm.read_paused() || c->rx_slot_index >= 0) {
            if (!c->sm.closed() && c->fd >= 0)
                apply_interest(c, "epoll interest registration failed");
            continue;
        }
        if (c->sm.peer_closed()) {
            finish_peer_closed(c);
            continue;
        }
        const int budget =
            c->rx_win_bytes_left > 0 ? c->rx_win_bytes_left : 65536;
        offer_h_rx(c, budget);
    }
    if (rx_deferred_head_ == nullptr) rx_defer_next_retry_ms = 0;
}

// Lease up to one write-budget segment of wbuf and prepare one business TX
// SENDMSG SQE. At most ONE non-empty TX slot per connection (I1); while a slot
// is non-Idle, io_write stays disarmed so LT readiness never spins or submits
// a second segment concurrently. Bytes stay in wbuf until the target CQE
// settles them via settle_tx_result (I3/I4).
inline bool sub_reactor::t_drive_tx(connection* c) noexcept {
    if (!t_tx_mode_ || !c || c->tx_retiring || c->sm.closed() ||
        c->fd < 0 || c->sm.fin_sent()) {
        if (c && !c->tx_retiring && !c->sm.closed() && c->fd >= 0)
            disarm_write(c);
        return false;
    }
    if (c->tx_slot_index >= 0) {
        disarm_write(c);
        return false;
    }
    undefer_tx_conn(c);
    if (c->wbuf.empty()) {
        disarm_write(c);
        return false;
    }
    if (tx_inflight_count_ >= tx_max_inflight_) {
        defer_tx_conn(c);
        disarm_write(c);   // CQ release + bounded retry wake, never LT spin
        return false;
    }
    const size_t cap = tx_slot_cap_;
    if (cap == 0 || !ring_handle_) {
        defer_tx_conn(c);
        disarm_write(c);
        return false;
    }
    size_t idx = cap;
    for (size_t scanned = 0; scanned < cap; ++scanned) {
        const size_t i = (tx_slot_cursor_ + scanned) % cap;
        if (!tx_slots_[i].active && !tx_slots_[i].gen_exhausted) {
            idx = i;
            break;
        }
    }
    if (idx == cap) {
        defer_tx_conn(c);
        disarm_write(c);   // waker: slot release or bounded retry timer
        return false;
    }
    const size_t budget = server_->cfg_.write_budget_bytes;
    const auto sp = c->wbuf.spans();
    tx_slot& s = tx_slots_[idx];
    s.iov[0].iov_base = const_cast<uint8_t*>(sp.p1);
    s.iov[0].iov_len = std::min(sp.n1, budget);
    s.iov[1].iov_base = const_cast<uint8_t*>(sp.p2);
    s.iov[1].iov_len = std::min(sp.n2, budget - s.iov[0].iov_len);
    const size_t offered = s.iov[0].iov_len + s.iov[1].iov_len;
    if (offered == 0) {
        disarm_write(c);
        return false;
    }
    void* sqe = ring_policy::get_sqe(ring_handle_);
    if (!sqe) {
        // SQ full (or fail_get_sqe): no synchronous fallback on same segment.
        // Keep io_write OFF while deferred: on a writable socket LT io_write
        // would otherwise spin epoll every iteration. CQ events (slot space
        // frees when SQEs enter kernel and complete) and a bounded 20ms timer
        // backoff drive deferred retries (I7).
        defer_tx_conn(c);
        disarm_write(c);
        return false;
    }
    s.msg = msghdr{};
    s.msg.msg_iov = s.iov;
    s.msg.msg_iovlen = s.iov[1].iov_len ? 2 : 1;
    s.offered = offered;
    s.fd = c->fd;
    s.conn = c;
    s.conn_id = c->id;
    const uint32_t gen = s.generation;
    s.token = (uint64_t{0x1000} << 48) |
              (static_cast<uint64_t>(idx) << 32) |
              static_cast<uint64_t>(gen);
    s.cancel_token = (uint64_t{0x1001} << 48) |
                     (static_cast<uint64_t>(idx) << 32) |
                     static_cast<uint64_t>(gen);
    s.active = true;
    s.sq_submitted = false;
    s.target_done = false;
    s.cancel_issued = false;
    s.cancel_submitted = false;
    s.cancel_done = false;
    c->tx_slot_index = static_cast<int32_t>(idx);
    ++tx_inflight_count_;
    ring_policy::prep_sendmsg(sqe, c->fd, &s.msg, MSG_NOSIGNAL, s.token);
    push_unsub_tx(static_cast<uint32_t>(idx));
    ++tx_stats_sub_;
    flush_tx_submit();
    disarm_write(c);
    return true;
}

inline void sub_reactor::t_handle_write(connection* c) noexcept {
    if (c->tx_retiring || c->sm.closed()) return;
    if (c->sm.fin_sent()) {
        disarm_write(c);
        if (c->sm.peer_closed()) finish_peer_closed(c);
        return;
    }
    if (c->tx_slot_index >= 0) {
        disarm_write(c);
        return;
    }
    if (c->wbuf.empty()) {
        disarm_write(c);
        if (c->sm.peer_closed()) finish_peer_closed(c);
        else if (c->sm.closing() && !try_begin_write_shutdown(c))
            teardown_closed(c, "shutdown failed", false);
        return;
    }
    (void)t_drive_tx(c);
}

// Continuation after a positive target CQE settled bytes on a live connection:
// keep writing through immediately while wbuf has data; otherwise disarm write
// and finish any pending peer-FIN / local close decision exactly once.
inline void sub_reactor::t_drive_continuation(connection* c) noexcept {
    if (!c || c->tx_retiring || c->sm.closed() || c->fd < 0) {
        if (c && c->tx_retiring && !c->sm.closed())
            maybe_finalize_tx_retire(c);
        return;
    }
    if (c->sm.fin_sent()) {
        disarm_write(c);
        if (c->sm.peer_closed()) finish_peer_closed(c);
        return;
    }
    if (!c->wbuf.empty()) {
        (void)t_drive_tx(c);
        return;
    }
    disarm_write(c);
    if (c->sm.peer_closed()) finish_peer_closed(c);
    else if (c->sm.closing() && !try_begin_write_shutdown(c))
        teardown_closed(c, "shutdown failed", false);
}

template <typename Slot>
inline Slot* sub_reactor::checked_target_slot(Slot* slots, size_t cap,
                                              size_t idx,
                                              uint64_t user_data) noexcept {
    if (slots == nullptr || idx >= cap) return nullptr;
    Slot& s = slots[idx];
    if (!s.active || s.token != user_data ||
        s.generation != static_cast<uint32_t>(user_data & 0xFFFFFFFFULL) ||
        s.target_done) {
        return nullptr;
    }
    return &s;
}

template <typename Slot>
inline Slot* sub_reactor::checked_cancel_slot(Slot* slots, size_t cap,
                                              size_t idx,
                                              uint64_t user_data) noexcept {
    if (slots == nullptr || idx >= cap) return nullptr;
    Slot& s = slots[idx];
    if (!s.active || !s.cancel_issued || s.cancel_done ||
        s.cancel_token != user_data ||
        s.generation != static_cast<uint32_t>(user_data & 0xFFFFFFFFULL)) {
        return nullptr;
    }
    return &s;
}

inline void sub_reactor::handle_retire_tx_cqe(connection* c, size_t idx, int r,
                                             size_t offered) noexcept {
    // Expected cancellation / retire race: positive completions still settle
    // real bytes (C4); negative results settle 0 and never re-close. Slot
    // remains non-Idle until its cancel CQE also arrives, if one was sent.
    if (r > 0) {
        size_t budget = offered;
        if (static_cast<size_t>(r) <= offered &&
            static_cast<size_t>(r) <= c->wbuf.readable()) {
            (void)settle_tx_result(c, r, 0, budget);
        } else {
            server_->note_unexpected_cqes(1);
            c->tx_close_graceful = false;
        }
    }
    release_tx_slot(idx);
    if (c->tx_retiring) maybe_finalize_tx_retire(c);
}

inline void sub_reactor::handle_tx_progress_or_stall(connection* c,
                                                    size_t idx,
                                                    bool progressed) noexcept {
    if (!progressed) c->tx_eintr_retries = 0;
    release_tx_slot(idx);
    if (c->tx_retiring) {
        maybe_finalize_tx_retire(c);
    } else if (progressed) {
        t_drive_continuation(c);
    } else {
        // -EAGAIN / -EWOULDBLOCK: restore LT io_write (never busy resubmit).
        arm_write(c);
    }
}

inline void sub_reactor::handle_tx_retry_or_close(
        connection* c, size_t idx, tx_settle_action action) noexcept {
    if (action == tx_settle_action::retry) {
        // -EINTR: re-apply with a fresh lease/token, bounded per window.
        release_tx_slot(idx);
        if (c->tx_retiring) {
            maybe_finalize_tx_retire(c);
        } else if (!c->sm.closed() && c->fd >= 0 &&
                   !c->sm.fin_sent() && !c->wbuf.empty()) {
            if (c->tx_eintr_retries < 8) {
                ++c->tx_eintr_retries;
                (void)t_drive_tx(c);
            } else {
                c->tx_eintr_retries = 0;
                arm_write(c);
            }
        }
        return;
    }
    release_tx_slot(idx);
    if (action == tx_settle_action::dead) {
        // -EPIPE: settle_tx_result counted epipe_writes once.
        if (!c->tx_retiring) close_conn(c, "write side dead", false);
        else maybe_finalize_tx_retire(c);
        return;
    }
    // res == 0 or fatal negative errno: preserve E's send error abort.
    if (!c->tx_retiring) close_conn(c, "send error", false);
    else maybe_finalize_tx_retire(c);
}

inline void sub_reactor::handle_business_tx_cqe(const ring_cqe& cqe) noexcept {
    const size_t idx = static_cast<size_t>((cqe.user_data >> 32) & 0xFFFFULL);
    tx_slot* sp = checked_target_slot(tx_slots_.get(), tx_slot_cap_, idx,
                                      cqe.user_data);
    if (sp == nullptr) {
        server_->note_unexpected_cqes(1);
        return;
    }
    tx_slot& s = *sp;
    connection* c = s.conn;
    if (c && c->id != s.conn_id) {
        server_->note_unexpected_cqes(1);
        return;
    }
    s.target_done = true;
    if (tx_inflight_count_ > 0) --tx_inflight_count_;
    ++tx_stats_cqe_;
    const int r = cqe.res;

    if (c && (c->tx_retiring || s.cancel_issued)) {
        handle_retire_tx_cqe(c, idx, r, s.offered);
        return;
    }
    if (!c || c->sm.closed()) {
        s.target_done = true;
        release_tx_slot(idx);
        return;
    }
    if (r > 0 && (static_cast<size_t>(r) > s.offered ||
                  static_cast<size_t>(r) > c->wbuf.readable())) {
        // I3 bound violation: never call settle_tx_result with k > offered.
        server_->note_unexpected_cqes(1);
        release_tx_slot(idx);
        close_conn(c, "send error", false);
        return;
    }
    size_t budget = s.offered;
    const tx_settle_action a =
        settle_tx_result(c, r, r < 0 ? -r : 0, budget);
    switch (a) {
        case tx_settle_action::progressed:
            handle_tx_progress_or_stall(c, idx, true);
            return;
        case tx_settle_action::stalled:
            handle_tx_progress_or_stall(c, idx, false);
            return;
        default:
            handle_tx_retry_or_close(c, idx, a);
            return;
    }
}

inline void sub_reactor::handle_business_cancel_cqe(
        const ring_cqe& cqe) noexcept {
    const size_t idx = static_cast<size_t>((cqe.user_data >> 32) & 0xFFFFULL);
    tx_slot* sp = checked_cancel_slot(tx_slots_.get(), tx_slot_cap_, idx,
                                      cqe.user_data);
    if (sp == nullptr) {
        server_->note_unexpected_cqes(1);
        return;
    }
    tx_slot& s = *sp;
    // Control ledger ONLY (0, -ENOENT, -EALREADY, ...): never finalize target,
    // never synthesize a result, never touch wbuf or pending_bytes. A cancel
    // `0` or hit does not mean target CQE was observed; keep waiting for it.
    s.cancel_done = true;
    ++tx_stats_ccqe_;
    connection* c = s.conn;
    release_tx_slot(idx);   // releases only if target_done is also true
    if (c && c->tx_retiring) maybe_finalize_tx_retire(c);
}

inline void sub_reactor::handle_t_cqe(const ring_cqe& cqe) noexcept {
    const uint64_t kind = cqe.user_data >> 48;
    if (kind == 0x1000ULL) handle_business_tx_cqe(cqe);
    else if (kind == 0x1001ULL) handle_business_cancel_cqe(cqe);
    else if (kind == 0x2000ULL) handle_business_rx_cqe(cqe);
    else if (kind == 0x2001ULL) handle_business_rx_cancel_cqe(cqe);
    else server_->note_unexpected_cqes(1);
}

inline void sub_reactor::try_cancel_tx_slot(size_t idx) noexcept {
    if (idx >= tx_slot_cap_ || !ring_handle_) return;
    tx_slot& s = tx_slots_[idx];
    if (!s.active || s.target_done || s.cancel_issued) return;
    // Cancel only requests already entered into the kernel: push any SQE still
    // in SQ ring via submit first (never cancel a PendingEnter local ghost).
    if (!s.sq_submitted) {
        flush_tx_submit();
        if (!s.sq_submitted) return;
    }
    void* csqe = ring_policy::get_sqe(ring_handle_);
    if (!csqe) return;   // SQ full: bounded quota retry next loop pass
    s.cancel_issued = true;
    s.cancel_submitted = false;
    s.cancel_done = false;
    ring_policy::prep_cancel(csqe, s.token, s.cancel_token);
    push_unsub_tx(static_cast<uint32_t>(idx) | 0x80000000u);
    ++tx_stats_csub_;
    flush_tx_submit();
}

inline void sub_reactor::try_cancel_rx_slot(size_t idx) noexcept {
    if (!rx_slots_ || idx >= rx_slot_cap_ || !ring_handle_) return;
    rx_slot& s = rx_slots_[idx];
    if (!s.active || s.target_done || s.cancel_issued) return;
    // Never cancel a target SQE not yet confirmed entered into the kernel.
    if (!s.sq_submitted) {
        flush_tx_submit();
        if (!s.sq_submitted) return;
    }
    void* csqe = ring_policy::get_sqe(ring_handle_);
    if (!csqe) return;   // SQ full: retry next pass under quota
    s.cancel_issued = true;
    s.cancel_submitted = false;
    s.cancel_done = false;
    ring_policy::prep_cancel(csqe, s.token, s.cancel_token);
    push_unsub_tx(static_cast<uint32_t>(idx) | 0xC0000000u);
    ++rx_stats_csub_;
    flush_tx_submit();
}

// Submit at most one single-shot RECV from cold-LT readiness or a permitted
// continuation/backlog drive. On slot/SQ/inflight/unsub cap, defer to the
// bounded round-robin list and mask io_read (never LT spin, never sync recv).
inline void sub_reactor::offer_h_rx(connection* c,
                                    int bytes_left) noexcept {
    if (!h_rx_mode_ || !c || c->tx_retiring || c->sm.closed() || c->fd < 0 ||
        c->sm.read_paused()) {
        if (c && !c->tx_retiring && !c->sm.closed() && c->fd >= 0)
            apply_interest(c, "epoll interest registration failed");
        return;
    }
    if (c->sm.peer_closed()) {
        if (c->rx_slot_index < 0) finish_peer_closed(c);
        if (!c->sm.closed() && c->fd >= 0)
            apply_interest(c, "epoll interest registration failed");
        return;
    }
    if (c->rx_slot_index >= 0 || c->rbuf.writable() == 0) {
        apply_interest(c, "epoll interest registration failed");
        return;
    }
    const size_t span = c->rbuf.write_span();
    size_t offered = span;
    if (bytes_left > 0 && static_cast<size_t>(bytes_left) < offered)
        offered = static_cast<size_t>(bytes_left);
    if (offered == 0) {
        schedule_read(c);
        apply_interest(c, "epoll interest registration failed");
        return;
    }
    const size_t cap = rx_slot_cap_;
    size_t idx = cap;
    if (cap > 0 && rx_slots_ != nullptr && ring_handle_ != nullptr &&
        rx_inflight_count_ < rx_max_inflight_ && unsub_cap_ > 0 &&
        unsub_count_ < unsub_cap_) {
        for (size_t scanned = 0; scanned < cap; ++scanned) {
            const size_t i = (rx_slot_cursor_ + scanned) % cap;
            if (!rx_slots_[i].active && !rx_slots_[i].gen_exhausted) {
                idx = i;
                break;
            }
        }
    }
    void* sqe = nullptr;
    if (idx != cap) sqe = ring_policy::get_sqe(ring_handle_);
    if (!sqe) {
        defer_rx_conn(c);
        apply_interest(c, "epoll interest registration failed");
        return;
    }
    rx_slot& s = rx_slots_[idx];
    s.buf = c->rbuf.write_ptr();
    s.offered = offered;
    s.fd = c->fd;
    s.conn = c;
    s.conn_id = c->id;
    const uint32_t gen = s.generation;
    s.token = (uint64_t{0x2000} << 48) | (static_cast<uint64_t>(idx) << 32) |
              static_cast<uint64_t>(gen);
    s.cancel_token = (uint64_t{0x2001} << 48) |
                     (static_cast<uint64_t>(idx) << 32) |
                     static_cast<uint64_t>(gen);
    s.active = true;
    s.sq_submitted = false;
    s.target_done = false;
    s.cancel_issued = false;
    s.cancel_submitted = false;
    s.cancel_done = false;
    c->rx_slot_index = static_cast<int32_t>(idx);
    ++rx_inflight_count_;
    ring_policy::prep_recv(sqe, s.fd, s.buf, s.offered, s.token);
    push_unsub_tx(static_cast<uint32_t>(idx) | 0x40000000u);
    ++rx_stats_sub_;
    flush_tx_submit();
    apply_interest(c, "epoll interest registration failed");
}

// Cold-LT / continuation entry for H RX. Always clears read_pending so the
// loop continuation list advances, parses already-buffered rbuf frames under
// a bounded window, and issues at most one async RECV on gates passing.
inline void sub_reactor::h_serve_readable(connection* c) noexcept {
    state_guard guard(c);
    unschedule_read(c);
    if (!h_rx_mode_ || c->sm.closed() || c->tx_retiring || c->fd < 0) {
        if (c->fd >= 0 && !c->sm.closed())
            apply_interest(c, "epoll interest registration failed");
        return;
    }
    if (c->sm.read_paused() || c->rx_slot_index >= 0) {
        apply_interest(c, "epoll interest registration failed");
        return;
    }
    if (c->sm.peer_closed()) {
        apply_interest(c, "epoll interest registration failed");
        finish_peer_closed(c);
        if (!c->sm.closed() && !c->tx_retiring && c->fd >= 0)
            apply_interest(c, "epoll interest registration failed");
        return;
    }
    undefer_rx_conn(c);
    int bytes_left = c->rx_win_bytes_left > 0 ? c->rx_win_bytes_left : 65536;
    int frames_left =
        c->rx_win_frames_left > 0 ? c->rx_win_frames_left : 256;
    const bool may_read =
        settle_rx_buffered(c, frames_left, bytes_left);
    if (c->sm.closed() || c->fd < 0) {
        flush_tx_submit();
        return;
    }
    if (c->tx_retiring) {
        maybe_finalize_tx_retire(c);
        flush_tx_submit();
        return;
    }
    if (!may_read) {
        if (c->sm.read_paused()) unschedule_read(c);
        c->rx_win_bytes_left = 65536;
        c->rx_win_frames_left = 256;
        apply_interest(c, "epoll interest registration failed");
        if (!c->sm.closed() && !c->tx_retiring && !c->wbuf.empty())
            (void)t_drive_tx(c);
        flush_tx_submit();
        return;
    }
    c->rx_win_bytes_left = bytes_left;
    c->rx_win_frames_left = frames_left;
    offer_h_rx(c, bytes_left);
    if (!c->sm.closed() && !c->tx_retiring && c->fd >= 0)
        apply_interest(c, "epoll interest registration failed");
    if (!c->sm.closed() && !c->tx_retiring && !c->wbuf.empty())
        (void)t_drive_tx(c);
    flush_tx_submit();
}

inline void sub_reactor::commit_rx_fold_result(
        connection* c, int r, size_t offered, int& bytes_left,
        int frames_left) noexcept {
    if (c->sm.closed() || c->tx_retiring) return;
    bool short_read = false;
    int fl_arg = frames_left > 0 ? frames_left : 1;
    int bl_arg = bytes_left > 0 ? bytes_left : 1;
    if (r > 0) {
        if (static_cast<size_t>(r) <= offered &&
            static_cast<size_t>(r) <= c->rbuf.writable()) {
            (void)settle_rx_result(c, r, 0, offered, bytes_left,
                                   fl_arg, short_read);
        } else {
            server_->note_unexpected_cqes(1);
            close_conn(c, "recv error", false);
        }
    } else if (r == 0) {
        (void)settle_rx_result(c, 0, 0, offered, bl_arg, fl_arg,
                               short_read);
    } else if (r < 0) {
        const int err = -r;
        if (err == ECANCELED) {
            close_conn(c, "recv error", false);
        } else {
            (void)settle_rx_result(c, r, err, offered, bl_arg,
                                   fl_arg, short_read);
        }
    }
}

inline void sub_reactor::handle_rx_fold_frag2_cqe(connection* c, size_t idx,
                                                 int r,
                                                 size_t offered) noexcept {
    // Clear fold ownership first so deferred close continuations and
    // every early return below observe a settled fold.
    c->rx_fold_active = false;
    release_rx_slot(idx);
    int bytes_left = c->rx_fold_bytes_left;
    int frames_left = c->rx_fold_frames_left;
    const int frames_before2 = frames_left;
    bool in_r2 = false;
    if (!c->sm.closed() && !c->sm.read_paused()) {
        c->sm.on_round_begin();
        in_r2 = true;
    }
    // Commit bytes / deliver EOF even when fragment 2 is paused: commit
    // does not parse or require in_round, and skipping it would lose
    // kernel-written bytes or the FIN. Never bracket a paused round.
    commit_rx_fold_result(c, r, offered, bytes_left, frames_left);
    if (in_r2) {
        if (!c->sm.closed() && !c->tx_retiring &&
            !c->sm.read_paused() && !c->sm.peer_closed() &&
            frames_left > 0 && bytes_left > 0) {
            (void)settle_rx_buffered(c, frames_left, bytes_left);
        }
        c->sm.on_round_end();
    }
    if (c->sm.closed() || c->sm.fin_sent() || c->tx_retiring ||
        c->sm.peer_closed()) {
        if (c->tx_retiring && !c->sm.closed())
            maybe_finalize_tx_retire(c);
        return;
    }
    if (!c->wbuf.empty()) (void)t_drive_tx(c);
    flush_tx_submit();
    if (c->sm.closed() || c->tx_retiring) {
        if (c->tx_retiring) maybe_finalize_tx_retire(c);
        return;
    }
    const int frag2_served = frames_before2 > frames_left
                                 ? frames_before2 - frames_left : 0;
    const int served_total = c->rx_fold_served_base + frag2_served;
    h_finish_close_round(c, c->rx_fold_queued_before, served_total);
}

inline void sub_reactor::handle_retire_rx_cqe(connection* c, size_t idx, int r,
                                             size_t offered) noexcept {
    // Retire or cancel-in-flight: commit positive bytes only (C4 receive fact,
    // no parse/business call); negative results settle 0 bytes and never
    // re-enter close. Slot stays until cancel CQE if cancel was issued.
    if (r > 0) {
        if (static_cast<size_t>(r) <= offered &&
            static_cast<size_t>(r) <= c->rbuf.writable()) {
            int bl = 65536;
            int fl = 1;
            bool sr = false;
            (void)settle_rx_result(c, r, 0, offered, bl, fl, sr);
        } else {
            server_->note_unexpected_cqes(1);
            c->tx_close_graceful = false;
        }
    }
    release_rx_slot(idx);
    if (c->tx_retiring) {
        maybe_finalize_tx_retire(c);
    } else if (!c->sm.closed() && c->fd >= 0) {
        apply_interest(c, "epoll interest registration failed");
    }
}

inline bool sub_reactor::handle_rx_flow_stop(connection* c) noexcept {
    if (c->sm.read_paused()) {
        // I5: pause arrived while RX in flight -> never re-arm io_read.
        apply_interest(c, "epoll interest registration failed");
        return true;
    }
    if (c->sm.peer_closed()) {
        apply_interest(c, "epoll interest registration failed");
        finish_peer_closed(c);
        if (!c->sm.closed() && !c->tx_retiring && c->fd >= 0)
            apply_interest(c, "epoll interest registration failed");
        return true;
    }
    return false;
}

inline void sub_reactor::rearm_after_live_rx(connection* c) noexcept {
    // Return to cold LT after one RECV round: never chain prep_recv
    // blindly on an unverified-empty socket (S08, S03).
    c->rx_win_bytes_left = 65536;
    c->rx_win_frames_left = 256;
    if (c->sm.read_paused()) {
        unschedule_read(c);
        apply_interest(c, "epoll interest registration failed");
    } else if (c->sm.peer_closed()) {
        finish_peer_closed(c);
        if (!c->sm.closed() && !c->tx_retiring && c->fd >= 0)
            apply_interest(c, "epoll interest registration failed");
    } else {
        apply_interest(c, "epoll interest registration failed");
    }
}

inline void sub_reactor::handle_live_rx_positive(connection* c, int r,
                                         size_t offered) noexcept {
    if (static_cast<size_t>(r) > offered ||
        static_cast<size_t>(r) > c->rbuf.writable()) {
        // I3 over-offer bound: never feed r > want to settle_rx_result.
        server_->note_unexpected_cqes(1);
        close_conn(c, "recv error", false);
        if (c->tx_retiring) maybe_finalize_tx_retire(c);
        return;
    }
    int bytes_left = 65536;
    int frames_left = 256;
    bool short_read = false;
    (void)settle_rx_result(c, r, 0, offered, bytes_left, frames_left,
                           short_read);
    c->rx_eagain_streak = 0;
    if (c->sm.closed() || c->fd < 0 || c->tx_retiring) {
        if (c->tx_retiring && !c->sm.closed())
            maybe_finalize_tx_retire(c);
        return;
    }
    if (handle_rx_flow_stop(c)) return;
    (void)settle_rx_buffered(c, frames_left, bytes_left);
    if (!c->sm.closed() && !c->tx_retiring && !c->wbuf.empty())
        (void)t_drive_tx(c);
    flush_tx_submit();
    if (c->tx_retiring) {
        if (!c->sm.closed()) maybe_finalize_tx_retire(c);
        return;
    }
    if (c->sm.closed() || c->fd < 0) return;
    rearm_after_live_rx(c);
}

inline void sub_reactor::handle_live_rx_eof(connection* c,
                                            size_t offered) noexcept {
    int bl = 65536;
    int fl = 1;
    bool sr = false;
    (void)settle_rx_result(c, 0, 0, offered, bl, fl, sr);
    if (c->tx_retiring && !c->sm.closed())
        maybe_finalize_tx_retire(c);
    else if (!c->sm.closed() && c->fd >= 0)
        apply_interest(c, "epoll interest registration failed");
    flush_tx_submit();
}

inline void sub_reactor::handle_live_rx_error(connection* c, int r,
                                      size_t offered) noexcept {
    // r < 0 error results (slot already released).
    const int err = -r;
    if (err == EINTR) {
        c->rx_eagain_streak = 0;
        apply_interest(c, "epoll interest registration failed");
        return;
    }
    if (err == EAGAIN || err == EWOULDBLOCK) {
        if (c->rx_eagain_streak < 255) ++c->rx_eagain_streak;
        if (c->rx_eagain_streak >= 2) defer_rx_conn(c);
        apply_interest(c, "epoll interest registration failed");
        return;
    }
    if (err == ECANCELED) {
        // Unexpected cancellation on a non-cancelled live RX is a fault.
        close_conn(c, "recv error", false);
        if (c->tx_retiring) maybe_finalize_tx_retire(c);
        return;
    }
    int bl = 65536;
    int fl = 1;
    bool sr = false;
    (void)settle_rx_result(c, r, err, offered, bl, fl, sr);
    if (c->tx_retiring && !c->sm.closed())
        maybe_finalize_tx_retire(c);
    else if (!c->sm.closed() && c->fd >= 0)
        apply_interest(c, "epoll interest registration failed");
}

inline void sub_reactor::handle_business_rx_cqe(
        const ring_cqe& cqe) noexcept {
    if (!h_rx_mode_) {
        server_->note_unexpected_cqes(1);
        return;
    }
    const size_t idx = static_cast<size_t>((cqe.user_data >> 32) & 0xFFFFULL);
    rx_slot* sp = checked_target_slot(rx_slots_.get(), rx_slot_cap_, idx,
                                      cqe.user_data);
    if (sp == nullptr) {
        server_->note_unexpected_cqes(1);
        return;
    }
    rx_slot& s = *sp;
    connection* c = s.conn;
    auto it = conns_.find(s.conn_id);
    if (!c || c->id != s.conn_id || it == conns_.end() ||
        it->second.get() != c) {
        s.target_done = true;
        if (rx_inflight_count_ > 0) --rx_inflight_count_;
        ++rx_stats_cqe_;
        release_rx_slot(idx);
        server_->note_unexpected_cqes(1);
        return;
    }
    // Hold a reference across settlement/finalize: CQEs arrive outside the
    // per-connection epoll keep_alive scope (C4/I8).
    std::shared_ptr<connection> keep = it->second;
    s.target_done = true;
    if (rx_inflight_count_ > 0) --rx_inflight_count_;
    ++rx_stats_cqe_;
    const int r = cqe.res;
    const size_t offered = s.offered;

    // Folded close round fragment 2: in_round brackets ONLY this synchronous
    // serving fragment and never spanned the CQE wait (I8, C1).
    if (c->rx_fold_active && !c->tx_retiring && !s.cancel_issued) {
        handle_rx_fold_frag2_cqe(c, idx, r, offered);
        return;
    }
    if (c->tx_retiring || s.cancel_issued) {
        handle_retire_rx_cqe(c, idx, r, offered);
        return;
    }

    // Live connection without cancel: slot has no remaining kernel writer,
    // release exclusivity now (also before any close_conn/EOF handling).
    release_rx_slot(idx);
    c->rx_win_bytes_left = 65536;
    c->rx_win_frames_left = 256;
    if (r > 0) handle_live_rx_positive(c, r, offered);
    else if (r == 0) handle_live_rx_eof(c, offered);
    else handle_live_rx_error(c, r, offered);
}

inline void sub_reactor::handle_business_rx_cancel_cqe(
        const ring_cqe& cqe) noexcept {
    if (!h_rx_mode_) {
        server_->note_unexpected_cqes(1);
        return;
    }
    const size_t idx = static_cast<size_t>((cqe.user_data >> 32) & 0xFFFFULL);
    rx_slot* sp = checked_cancel_slot(rx_slots_.get(), rx_slot_cap_, idx,
                                      cqe.user_data);
    if (sp == nullptr) {
        server_->note_unexpected_cqes(1);
        return;
    }
    rx_slot& s = *sp;
    // Control ledger ONLY: never synthesize or touch target result/rbuf.
    s.cancel_done = true;
    ++rx_stats_ccqe_;
    std::shared_ptr<connection> keep;
    connection* c = nullptr;
    if (s.conn && s.conn->id == s.conn_id) {
        auto it = conns_.find(s.conn_id);
        if (it != conns_.end() && it->second.get() == s.conn) {
            keep = it->second;
            c = s.conn;
        }
    }
    release_rx_slot(idx);   // releases only if target_done is also true
    if (c) {
        if (c->tx_retiring) {
            maybe_finalize_tx_retire(c);
        } else if (!c->sm.closed() && c->rx_slot_index < 0 && c->fd >= 0) {
            apply_interest(c, "epoll interest registration failed");
        }
    }
}

inline const char* sub_reactor::intern_close_reason(
    const char* reason) noexcept {
    // closed_conn.reason is a borrowed pointer read after entry.conn.reset(),
    // so it must outlive the connection object. Intern the small set of close
    // reason strings once into a process-lifetime table (cold close path only).
    static std::mutex mu;
    static std::unordered_set<std::string>* pool =
        new std::unordered_set<std::string>();
    std::lock_guard<std::mutex> lk(mu);
    const char* key = reason != nullptr ? reason : "closed";
    const auto it = pool->find(key);
    if (it != pool->end()) return it->c_str();
    try {
        return pool->emplace(key).first->c_str();
    } catch (...) {
        return "server shutdown";
    }
}

inline void sub_reactor::enter_tx_retire(connection* c, const char* reason,
                                         bool graceful) noexcept {
    if (c->tx_retiring || c->sm.closed()) return;
    c->tx_retiring = true;
    c->tx_close_graceful = graceful;
    std::snprintf(c->tx_close_reason, sizeof(c->tx_close_reason), "%s",
                  reason != nullptr ? reason : "closed");
    // Freeze business read/TX continuation and withdraw epoll interest (fd
    // stays open and detached from epoll via EPOLL_CTL_DEL so CQEs can settle
    // against stable memory without level-triggered EPOLLHUP spinning).
    unschedule_read(c);
    undefer_tx_conn(c);
    undefer_rx_conn(c);
    c->rx_fold_active = false;
    c->epoll_hup_quiesced = false;
    if (c->fd >= 0)
        apply_interest(c, "epoll retire interest registration failed");
    c->retire_prev = nullptr;
    c->retire_next = tx_retiring_head_;
    if (tx_retiring_head_) tx_retiring_head_->retire_prev = c;
    tx_retiring_head_ = c;
}

inline void sub_reactor::unlink_retire_conn(connection* c) noexcept {
    if (!c || (c->retire_prev == nullptr && tx_retiring_head_ != c)) return;
    if (c->retire_prev) c->retire_prev->retire_next = c->retire_next;
    else tx_retiring_head_ = c->retire_next;
    if (c->retire_next) c->retire_next->retire_prev = c->retire_prev;
    c->retire_prev = c->retire_next = nullptr;
}

inline void sub_reactor::maybe_finalize_tx_retire(connection* c) noexcept {
    if (!c->tx_retiring || c->sm.closed()) return;
    if (c->tx_slot_index >= 0) {
        const size_t idx = static_cast<size_t>(c->tx_slot_index);
        if (idx >= tx_slot_cap_) return;
        const tx_slot& s = tx_slots_[idx];
        if (s.active && (!s.target_done ||
                         (s.cancel_issued && !s.cancel_done)))
            return;
        release_tx_slot(idx);
        if (c->tx_slot_index >= 0) return;
    }
    if (c->rx_slot_index >= 0) {
        const size_t idx = static_cast<size_t>(c->rx_slot_index);
        if (!rx_slots_ || idx >= rx_slot_cap_) return;
        const rx_slot& rs = rx_slots_[idx];
        if (rs.active && (!rs.target_done ||
                          (rs.cancel_issued && !rs.cancel_done)))
            return;
        release_rx_slot(idx);
        if (c->rx_slot_index >= 0) return;
    }
    const char* saved_reason = intern_close_reason(c->tx_close_reason);
    const bool saved_graceful = c->tx_close_graceful;
    unlink_retire_conn(c);
    teardown_closed_final(c, saved_reason, saved_graceful);
    // Do not touch c after teardown_closed_final: its last external owner may
    // have moved into pending_closes_ and it is detached and closed.
}

inline void sub_reactor::process_tx_retirements() noexcept {
    if (!t_tx_mode_ || tx_retiring_head_ == nullptr) {
        tx_retire_actionable_ = false;
        return;
    }
    unsigned cancel_quota = 64;   // per-loop business TX cancel budget
    unsigned rx_cancel_quota = 64;  // separate RX cancel budget per loop
    bool actionable = false;
    for (connection* c = tx_retiring_head_; c != nullptr;) {
        connection* next = c->retire_next;
        if (c->tx_slot_index >= 0) {
            const size_t idx = static_cast<size_t>(c->tx_slot_index);
            if (idx < tx_slot_cap_) {
                const tx_slot& s = tx_slots_[idx];
                if (!s.target_done && !s.cancel_issued && cancel_quota > 0) {
                    --cancel_quota;
                    try_cancel_tx_slot(idx);
                }
                if (!s.target_done &&
                    (!s.cancel_issued || !s.cancel_submitted))
                    actionable = true;
            }
        }
        if (h_rx_mode_ && c->rx_slot_index >= 0) {
            const size_t idx = static_cast<size_t>(c->rx_slot_index);
            if (idx < rx_slot_cap_ && rx_slots_) {
                const rx_slot& rs = rx_slots_[idx];
                if (!rs.target_done && !rs.cancel_issued &&
                    rx_cancel_quota > 0) {
                    --rx_cancel_quota;
                    try_cancel_rx_slot(idx);
                }
                if (!rs.target_done &&
                    (!rs.cancel_issued || !rs.cancel_submitted))
                    actionable = true;
            }
        }
        maybe_finalize_tx_retire(c);
        c = next;
    }
    if (unsub_count_ > 0) flush_tx_submit();
    tx_retire_actionable_ = actionable || unsub_count_ > 0;
}

inline void sub_reactor::pump_t_cleanup(const char* reason) noexcept {
    (void)reason;
    if (!t_tx_mode_ || tx_retiring_head_ == nullptr) return;
    // Bounded active retirement pump on the owner thread (~500 ms max).
    // Never sleeps on epoll_wait: nonblocking submit/reap + short yield.
    const auto deadline = std::chrono::steady_clock::now() +
                          std::chrono::milliseconds(500);
    while (tx_retiring_head_ != nullptr &&
           std::chrono::steady_clock::now() < deadline) {
        flush_tx_submit();
        handle_ring_cq_event();
        process_tx_retirements();
        flush_close_callbacks();
        flush_tx_stats();
        flush_rx_stats();
        if (tx_retiring_head_ == nullptr) break;
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
}

inline void sub_reactor::quarantine_remaining_tx() noexcept {
    if (tx_retiring_head_ == nullptr) return;
    // Unprovable retirement (e.g. lost target completion after cancel): ring,
    // CQ eventfd, slots (with embedded msghdr/iovec) and connection buffers/fds
    // never closed, freed or reused. Keep them alive until process exit.
    ring_quarantined_ = true;
    (void)precheck_probes_.release();
    while (tx_retiring_head_ != nullptr) {
        connection* c = tx_retiring_head_;
        auto it = conns_.find(c->id);
        std::shared_ptr<connection> keep;
        if (it != conns_.end()) keep = it->second;
        unlink_retire_conn(c);
        if (tx_quarantined_) {
            // Pre-reserved capacity covers every retiring slot, and retire
            // list length never exceeds slot capacity: push_back of a
            // shared_ptr moves a pointer without allocating, so it cannot
            // throw on this noexcept path and never frees the connection.
            assert(tx_quarantined_->size() < tx_quarantined_->capacity());
            tx_quarantined_->push_back(std::move(keep));
        }
        conns_.erase(c->id);
        server_->on_connection_closed(c->id);
        c->admission.reset();
        c->sm.on_closed();
        c->rx_fold_active = false;
        // Leak the rbuf slab chunk containing an outstanding RX lease even
        // when rbuf.readable() == 0: kernel may still write rs.buf pages.
        if (c->rx_slot_index >= 0 && rx_slots_ &&
            static_cast<size_t>(c->rx_slot_index) < rx_slot_cap_) {
            const size_t rxi = static_cast<size_t>(c->rx_slot_index);
            if (rx_slots_[rxi].buf != nullptr)
                rbuf_pool_.leak_chunk_containing(rx_slots_[rxi].buf);
        }
        if (c->wbuf.readable() > 0 || c->fd >= 0) {
            // Remove wbuf slab pages from pool reclamation forever before
            // detaching the ring_buffer handle (leaked intentionally).
            wbuf_pool_.leak_chunk_containing(
                c->wbuf.spans().p1 != nullptr ? c->wbuf.spans().p1
                                              : nullptr);
        }
        (void)c->wbuf.detach();
        (void)c->rbuf.detach();
        c->send_frame_remain = 0;
        // fd intentionally left open and never closed; connection kept alive
        // forever by the leaked tx_quarantined_ vector below.
    }
    (void)tx_slots_.release();
    (void)rx_slots_.release();
    (void)unsub_ring_.release();
    (void)tx_quarantined_.release();
}

struct sub_reactor::precheck_probe_buffers {
    char seg1[4] = {'t', 'c', 'p', '-'};
    char seg2[5] = {'p', 'i', 'n', 'g', '!'};
    struct iovec iov[2]{};
    struct msghdr mh{};
    uint8_t recv_rbuf[16]{};
    uint8_t quiet_buf[8]{};
    uint8_t race_rbuf[8]{};
    uint8_t eof_buf[8]{};

    precheck_probe_buffers() noexcept {
        iov[0].iov_base = seg1;
        iov[0].iov_len = sizeof(seg1);
        iov[1].iov_base = seg2;
        iov[1].iov_len = sizeof(seg2);
        mh.msg_iov = iov;
        mh.msg_iovlen = 2;
    }
};

inline bool sub_reactor::run_ring_precheck_and_barrier() noexcept {
    detail::ring_precheck_result res;
    try {
        run_ring_precheck(res);
    } catch (...) {
        res.ok = false;
        res.unprovable = true;
        try {
            res.stage = "precheck_timeout";
        } catch (...) {
        }
        res.raw_errno = ETIMEDOUT;
        ring_quarantined_ = true;
        (void)precheck_probes_.release();
    }
    server_->report_ring_precheck(idx_, std::move(res));
    int decision = 0;
    {
        std::unique_lock<std::mutex> lk(server_->ring_barrier_mutex_);
        server_->ring_barrier_cv_.wait(lk, [this]() {
            return server_->ring_barrier_decision_ != 0 ||
                   !running_.load(std::memory_order_acquire);
        });
        decision = server_->ring_barrier_decision_;
    }
    return decision == 1 &&
           running_.load(std::memory_order_acquire) &&
           server_->life_.load(std::memory_order_acquire) ==
               multi_reactor_server::life::running;
}

inline bool sub_reactor::ensure_precheck_probes(
        detail::ring_precheck_result& out) noexcept {
    precheck_probes_.reset(new (std::nothrow) precheck_probe_buffers());
    if (precheck_probes_) return true;
    try {
        out.stage = "queue_init";
    } catch (...) {
    }
    out.raw_errno = ENOMEM;
    return false;
}

inline void sub_reactor::run_ring_precheck(
        detail::ring_precheck_result& out) noexcept {
    out.ok = false;
    out.unprovable = false;
    out.features = 0;
    out.sq_entries = 0;
    out.cq_entries = 0;
    try {
        out.stage = "none";
        out.raw_errno = 0;
    } catch (...) {
    }

    const int timeout_ms = server_->cfg_.io_uring_precheck_timeout_ms;
    const auto deadline = std::chrono::steady_clock::now() +
                          std::chrono::milliseconds(timeout_ms);

    static constexpr uint64_t k_ud_send = 0x50520001ULL;
    static constexpr uint64_t k_ud_recv = 0x50520002ULL;
    static constexpr uint64_t k_ud_eof  = 0x50520003ULL;
    static constexpr uint64_t k_ud_ta   = 0x50520004ULL;
    static constexpr uint64_t k_ud_ca   = 0x50530004ULL;
    static constexpr uint64_t k_ud_tb   = 0x50520005ULL;
    static constexpr uint64_t k_ud_cb   = 0x50530005ULL;
    static constexpr uint64_t k_ud_cln  = 0x5053FFFFULL;

    int lfd = -1;
    int cfd = -1;
    int afd = -1;
    bool cq_notify_seen = false;
    bool t_out = false;
    uint64_t t_ud = 0;
    bool c_out = false;
    uint64_t c_ud = 0;

    const char* fail_stage = "none";
    const char* current_stage = "queue_init";
    int fail_errno = 0;
    auto fail = [&](const char* st, int err) {
        fail_stage = st;
        current_stage = st;
        fail_errno = err != 0 ? err : EIO;
    };
    auto close_probe_fds = [&]() {
        if (afd >= 0) {
            ::close(afd);
            afd = -1;
        }
        if (cfd >= 0) {
            ::close(cfd);
            cfd = -1;
        }
        if (lfd >= 0) {
            ::close(lfd);
            lfd = -1;
        }
    };

    auto submit_one = [&](bool& did_submit,
                          std::chrono::steady_clock::time_point until)
        -> int {
        unsigned total = 0;
        while (total < 1) {
            unsigned n = 0;
            const int rc = ring_policy::submit(ring_handle_, &n);
            if (rc != 0) return rc < 0 ? -rc : rc;
            if (n > 0) {
                did_submit = true;
                total += n;
            }
            if (total >= 1) return 0;
            if (std::chrono::steady_clock::now() >= until) return ETIMEDOUT;
            std::this_thread::yield();
        }
        return 0;
    };

    // Bounded completion pump: reaps CQEs in batches, drives epoll in short
    // slices so REACTOR_CQ_TAG observation + eventfd drain happen, and never
    // blocks in unbounded io_uring_wait_cqe. handle_cqe returns 0 or +errno.
    // Do NOT pre-drain cq_efd_ after reap: the eventfd count is what makes
    // io_.wait report REACTOR_CQ_TAG; drain only when io_.wait delivers it.
    auto run_pump = [&](auto&& handle_cqe, auto&& done,
                        std::chrono::steady_clock::time_point until) -> int {
        std::array<io_event, 64> ev{};
        ring_cqe batch[64];
        for (;;) {
            if (done()) return 0;
            const unsigned nr = ring_policy::reap(ring_handle_, batch, 64);
            for (unsigned i = 0; i < nr; ++i) {
                const int hrc = handle_cqe(batch[i].user_data, batch[i].res);
                if (hrc != 0) return hrc;
            }
            if (done()) return 0;
            const auto now = std::chrono::steady_clock::now();
            if (now >= until) return ETIMEDOUT;
            const int64_t rem = std::chrono::duration_cast<
                std::chrono::milliseconds>(until - now).count();
            int slice = static_cast<int>(rem < 1 ? 1 : (rem > 20 ? 20 : rem));
            if (nr > 0) slice = nr >= 64 ? 0 : (slice > 1 ? 1 : slice);
            const int n = io_.wait(ev.data(), static_cast<int>(ev.size()),
                                   slice);
            if (n < 0) {
                if (errno == EINTR) continue;
                return errno != 0 ? errno : EIO;
            }
            for (int i = 0; i < n; ++i) {
                if (ev[i].tag == REACTOR_CQ_TAG) {
                    cq_notify_seen = true;
                    drain_cq_eventfd();
                } else if (ev[i].tag == REACTOR_WAKE_TAG) {
                    drain_wakeup();
                }
            }
        }
    };

    auto peer_write = [&](const uint8_t* data, size_t len) -> int {
        size_t off = 0;
        while (off < len) {
            const ssize_t k = ::send(cfd, data + off, len - off,
                                     MSG_NOSIGNAL | MSG_DONTWAIT);
            if (k > 0) {
                off += static_cast<size_t>(k);
                continue;
            }
            if (k < 0 && errno == EINTR) continue;
            if (k < 0 && (errno == EAGAIN || errno == EWOULDBLOCK)) {
                const auto now = std::chrono::steady_clock::now();
                if (now >= deadline) return ETIMEDOUT;
                const int64_t rem = std::chrono::duration_cast<
                    std::chrono::milliseconds>(deadline - now).count();
                struct pollfd pfd{};
                pfd.fd = cfd;
                pfd.events = POLLOUT;
                const int pr = ::poll(&pfd, 1, rem > 20 ? 20 : 1);
                if (pr < 0 && errno == EINTR) continue;
                if (pr < 0) return errno != 0 ? errno : EIO;
                continue;
            }
            return errno != 0 ? errno : EIO;
        }
        return 0;
    };

    // Heap-allocate probe buffers: on unprovable retirement this function
    // returns while CQEs may never arrive, so nothing on its stack may be
    // referenced by the quarantined ring (D01).
    if (!ensure_precheck_probes(out)) return;

    bool steps_ok = false;
    try {
        steps_ok = [&]() -> bool {
            // 1. queue_init
            current_stage = "queue_init";
            int rfd = -1;
            unsigned sq = 0, cq = 0, feat = 0;
            const int orc = ring_policy::open_ring(
                server_->cfg_.io_uring_entries, 0, &ring_handle_, &rfd,
                &sq, &cq, &feat);
            if (orc != 0 || !ring_handle_) {
                ring_handle_ = nullptr;
                fail("queue_init", orc != 0 ? (orc < 0 ? -orc : orc)
                                             : EIO);
                return false;
            }
            ring_fd_ = rfd;
            server_->note_ring_opened(sq, cq, feat);
            out.sq_entries = sq;
            out.cq_entries = cq;
            out.features = feat;
            const unsigned want_entries = server_->cfg_.io_uring_entries;
            if (sq < want_entries || cq < want_entries) {
                fail("queue_init", EINVAL);
                return false;
            }

            // 2. opcode_probe
            current_stage = "opcode_probe";
            bool has_send = false, has_recv = false, has_cancel = false;
            const int prc = ring_policy::probe_opcodes(
                ring_handle_, &has_send, &has_recv, &has_cancel);
            if (prc != 0 || !has_send || !has_recv || !has_cancel) {
                const int pe = prc != 0 ? (prc < 0 ? -prc : prc)
                                        : EOPNOTSUPP;
                fail("opcode_probe", pe);
                return false;
            }

            // 3. eventfd_create
            current_stage = "eventfd_create";
            errno = 0;
            cq_efd_ = ring_policy::create_eventfd();
            if (cq_efd_ < 0) {
                fail("eventfd_create", errno != 0 ? errno : EIO);
                return false;
            }
            server_->note_cq_eventfd_opened();

            // 4. register_eventfd
            current_stage = "register_eventfd";
            const int rrc = ring_policy::register_cq_eventfd(ring_handle_,
                                                             cq_efd_);
            if (rrc != 0) {
                fail("register_eventfd", rrc < 0 ? -rrc : rrc);
                return false;
            }
            ring_registered_efd_ = true;

            // 5. epoll_add_cq
            current_stage = "epoll_add_cq";
            errno = 0;
            if (io_.add(cq_efd_, io_read, REACTOR_CQ_TAG) != 0) {
                fail("epoll_add_cq", errno != 0 ? errno : EIO);
                return false;
            }
            cq_added_to_epoll_ = true;

            // 6. precheck_socket / precheck_connect: private loopback pair
            current_stage = "precheck_socket";
            lfd = ::socket(AF_INET,
                           SOCK_STREAM | SOCK_NONBLOCK | SOCK_CLOEXEC, 0);
            if (lfd < 0) {
                fail("precheck_socket", errno != 0 ? errno : EIO);
                return false;
            }
            struct sockaddr_in sin{};
            sin.sin_family = AF_INET;
            sin.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
            sin.sin_port = htons(0);
            if (::bind(lfd, reinterpret_cast<struct sockaddr*>(&sin),
                       sizeof(sin)) != 0 ||
                ::listen(lfd, 1) != 0) {
                fail("precheck_socket", errno != 0 ? errno : EIO);
                return false;
            }
            socklen_t slen = sizeof(sin);
            if (::getsockname(lfd, reinterpret_cast<struct sockaddr*>(&sin),
                              &slen) != 0) {
                fail("precheck_socket", errno != 0 ? errno : EIO);
                return false;
            }
            current_stage = "precheck_connect";
            cfd = ::socket(AF_INET,
                           SOCK_STREAM | SOCK_NONBLOCK | SOCK_CLOEXEC, 0);
            if (cfd < 0) {
                fail("precheck_socket", errno != 0 ? errno : EIO);
                return false;
            }
            int crc = ::connect(cfd, reinterpret_cast<struct sockaddr*>(&sin),
                                sizeof(sin));
            if (crc != 0 && errno != EINPROGRESS && errno != EINTR) {
                fail("precheck_connect", errno != 0 ? errno : EIO);
                return false;
            }
            while (true) {
                int soerr = 0;
                socklen_t olen = sizeof(soerr);
                if (::getsockopt(cfd, SOL_SOCKET, SO_ERROR, &soerr, &olen) ==
                        0 && soerr == 0) {
                    struct pollfd pfd{};
                    pfd.fd = cfd;
                    pfd.events = POLLOUT;
                    int pr = ::poll(&pfd, 1, 0);
                    if (pr > 0) break;
                }
                if (std::chrono::steady_clock::now() >= deadline) {
                    fail("precheck_timeout", ETIMEDOUT);
                    return false;
                }
                struct pollfd pfd{};
                pfd.fd = cfd;
                pfd.events = POLLOUT;
                const int pr = ::poll(&pfd, 1, 5);
                if (pr < 0 && errno != EINTR) {
                    fail("precheck_connect", errno != 0 ? errno : EIO);
                    return false;
                }
            }
            while (afd < 0) {
                afd = ::accept4(lfd, nullptr, nullptr,
                                SOCK_NONBLOCK | SOCK_CLOEXEC);
                if (afd >= 0) break;
                if (errno != EAGAIN && errno != EWOULDBLOCK && errno != EINTR) {
                    fail("precheck_connect", errno != 0 ? errno : EIO);
                    return false;
                }
                if (std::chrono::steady_clock::now() >= deadline) {
                    fail("precheck_timeout", ETIMEDOUT);
                    return false;
                }
                struct pollfd pfd{};
                pfd.fd = lfd;
                pfd.events = POLLIN;
                (void)::poll(&pfd, 1, 5);
            }

            // 7. precheck_sendmsg: two-segment 4B + 5B = 9B
            current_stage = "precheck_sendmsg";
            {
                struct msghdr& mh = precheck_probes_->mh;
                void* sqe = ring_policy::get_sqe(ring_handle_);
                if (!sqe) {
                    fail("precheck_sendmsg", EIO);
                    return false;
                }
                ring_policy::prep_sendmsg(sqe, afd, &mh, MSG_NOSIGNAL,
                                          k_ud_send);
                t_ud = k_ud_send;
                bool did_sub = false;
                const int src = submit_one(did_sub, deadline);
                if (did_sub) t_out = true;
                if (src != 0) {
                    fail(src == ETIMEDOUT ? "precheck_timeout"
                                          : "precheck_sendmsg", src);
                    return false;
                }
                bool got = false;
                int sres = 0;
                const int wrc = run_pump(
                    [&](uint64_t ud, int res) -> int {
                        if (ud != k_ud_send) return 0;
                        if (got) return EPROTO;
                        got = true;
                        sres = res;
                        t_out = false;
                        return 0;
                    }, [&]() { return got; }, deadline);
                if (wrc != 0) {
                    fail(wrc == ETIMEDOUT ? "precheck_timeout"
                                          : "precheck_sendmsg", wrc);
                    return false;
                }
                if (sres != 9) {
                    fail("precheck_sendmsg", sres < 0 ? -sres : EIO);
                    return false;
                }
            }

            // 8. precheck_recv: peer pre-seeds 9B, expect res == 9 + match
            current_stage = "precheck_recv";
            {
                uint8_t msg9[9] = {'h', 'y', 'b', 'r', 'i', 'd', '-', '0', '1'};
                uint8_t (&rbuf)[16] = precheck_probes_->recv_rbuf;
                const int perr = peer_write(msg9, sizeof(msg9));
                if (perr != 0) {
                    fail(perr == ETIMEDOUT ? "precheck_timeout"
                                           : "precheck_recv", perr);
                    return false;
                }
                void* sqe = ring_policy::get_sqe(ring_handle_);
                if (!sqe) {
                    fail("precheck_recv", EIO);
                    return false;
                }
                ring_policy::prep_recv(sqe, afd, rbuf, 9, k_ud_recv);
                t_ud = k_ud_recv;
                bool did_sub = false;
                const int src = submit_one(did_sub, deadline);
                if (did_sub) t_out = true;
                if (src != 0) {
                    fail(src == ETIMEDOUT ? "precheck_timeout"
                                          : "precheck_recv", src);
                    return false;
                }
                bool got = false;
                int rres = 0;
                const int wrc = run_pump(
                    [&](uint64_t ud, int res) -> int {
                        if (ud != k_ud_recv) return 0;
                        if (got) return EPROTO;
                        got = true;
                        rres = res;
                        t_out = false;
                        return 0;
                    }, [&]() { return got; }, deadline);
                if (wrc != 0) {
                    fail(wrc == ETIMEDOUT ? "precheck_timeout"
                                          : "precheck_recv", wrc);
                    return false;
                }
                if (rres != 9 ||
                    std::memcmp(rbuf, msg9, sizeof(msg9)) != 0) {
                    fail("precheck_recv", rres < 0 ? -rres : EIO);
                    return false;
                }
            }

            // precheck_cancel (run before precheck_eof so peer write side is
            // still open for quiet/race reads; all tokens below are exact
            // contract stage names). Stage 10a: quiet recv + cancel pair.
            current_stage = "precheck_cancel";
            {
                uint8_t (&qbuf)[8] = precheck_probes_->quiet_buf;
                void* sqe = ring_policy::get_sqe(ring_handle_);
                if (!sqe) {
                    fail("precheck_cancel", EIO);
                    return false;
                }
                ring_policy::prep_recv(sqe, afd, qbuf, sizeof(qbuf), k_ud_ta);
                t_ud = k_ud_ta;
                bool sub_t = false;
                const int src = submit_one(sub_t, deadline);
                if (sub_t) t_out = true;
                if (src != 0) {
                    fail(src == ETIMEDOUT ? "precheck_timeout"
                                          : "precheck_cancel", src);
                    return false;
                }
                void* csqe = ring_policy::get_sqe(ring_handle_);
                if (!csqe) {
                    fail("precheck_cancel", EIO);
                    return false;
                }
                ring_policy::prep_cancel(csqe, k_ud_ta, k_ud_ca);
                c_ud = k_ud_ca;
                bool sub_c = false;
                const int crc2 = submit_one(sub_c, deadline);
                if (sub_c) c_out = true;
                if (crc2 != 0) {
                    fail(crc2 == ETIMEDOUT ? "precheck_timeout"
                                           : "precheck_cancel", crc2);
                    return false;
                }
                bool got_t = false, got_c = false;
                int tres = 0, cres = 0;
                const int wrc = run_pump(
                    [&](uint64_t ud, int res) -> int {
                        if (ud == k_ud_ta) {
                            if (got_t) return EPROTO;
                            got_t = true;
                            tres = res;
                            t_out = false;
                            return 0;
                        }
                        if (ud == k_ud_ca) {
                            if (got_c) return EPROTO;
                            got_c = true;
                            cres = res;
                            c_out = false;
                            return 0;
                        }
                        return EPROTO;  // unknown token in cancel window
                    }, [&]() { return got_t && got_c; }, deadline);
                if (wrc != 0) {
                    fail(wrc == ETIMEDOUT ? "precheck_timeout"
                                          : "precheck_cancel", wrc);
                    return false;
                }
                // Bounded extra reap: catch a duplicate emitted separately.
                ring_cqe extra[64];
                for (int pass = 0; pass < 4; ++pass) {
                    const unsigned en =
                        ring_policy::reap(ring_handle_, extra, 64);
                    if (en == 0) break;
                    for (unsigned e = 0; e < en; ++e) {
                        (void)extra[e];
                        fail("precheck_cancel", EPROTO);
                        return false;
                    }
                }
                const bool c_ok = (cres == 0 || cres == -ENOENT ||
                                   cres == -EALREADY);
                if (tres != -ECANCELED || !c_ok) {
                    fail("precheck_cancel", EPROTO);
                    return false;
                }
            }

            // Stage 10b: race between 8-byte peer write and cancel.
            {
                uint8_t (&rbuf)[8] = precheck_probes_->race_rbuf;
                const uint8_t wbuf[8] = {'r', 'a', 'c', 'e',
                                         '0', '0', '0', '1'};
                void* sqe = ring_policy::get_sqe(ring_handle_);
                if (!sqe) {
                    fail("precheck_cancel", EIO);
                    return false;
                }
                ring_policy::prep_recv(sqe, afd, rbuf, sizeof(rbuf), k_ud_tb);
                t_ud = k_ud_tb;
                bool sub_t = false;
                const int src = submit_one(sub_t, deadline);
                if (sub_t) t_out = true;
                if (src != 0) {
                    fail(src == ETIMEDOUT ? "precheck_timeout"
                                          : "precheck_cancel", src);
                    return false;
                }
                const int perr = peer_write(wbuf, sizeof(wbuf));
                if (perr != 0) {
                    fail(perr == ETIMEDOUT ? "precheck_timeout"
                                           : "precheck_cancel", perr);
                    return false;
                }
                void* csqe = ring_policy::get_sqe(ring_handle_);
                if (!csqe) {
                    fail("precheck_cancel", EIO);
                    return false;
                }
                ring_policy::prep_cancel(csqe, k_ud_tb, k_ud_cb);
                c_ud = k_ud_cb;
                bool sub_c = false;
                const int crc2 = submit_one(sub_c, deadline);
                if (sub_c) c_out = true;
                if (crc2 != 0) {
                    fail(crc2 == ETIMEDOUT ? "precheck_timeout"
                                           : "precheck_cancel", crc2);
                    return false;
                }
                bool got_t = false, got_c = false;
                int tres = 0, cres = 0;
                const int wrc = run_pump(
                    [&](uint64_t ud, int res) -> int {
                        if (ud == k_ud_tb) {
                            if (got_t) return EPROTO;
                            got_t = true;
                            tres = res;
                            t_out = false;
                            return 0;
                        }
                        if (ud == k_ud_cb) {
                            if (got_c) return EPROTO;
                            got_c = true;
                            cres = res;
                            c_out = false;
                            return 0;
                        }
                        return EPROTO;
                    }, [&]() { return got_t && got_c; }, deadline);
                if (wrc != 0) {
                    fail(wrc == ETIMEDOUT ? "precheck_timeout"
                                          : "precheck_cancel", wrc);
                    return false;
                }
                ring_cqe extra[64];
                for (int pass = 0; pass < 4; ++pass) {
                    const unsigned en =
                        ring_policy::reap(ring_handle_, extra, 64);
                    if (en == 0) break;
                    for (unsigned e = 0; e < en; ++e) {
                        (void)extra[e];
                        fail("precheck_cancel", EPROTO);
                        return false;
                    }
                }
                const bool combo_a = (tres == -ECANCELED &&
                                      (cres == 0 || cres == -EALREADY));
                const bool combo_b = (tres == 8 &&
                                      (cres == -ENOENT || cres == -EALREADY ||
                                       cres == 0));
                if (!combo_a && !combo_b) {
                    fail("precheck_cancel", EPROTO);
                    return false;
                }
                // If cancel won while 8B were already queued on afd, drain
                // the unread bytes synchronously before the EOF probe so
                // EOF observes res == 0 rather than leftover bytes.
                for (;;) {
                    uint8_t tmp[32];
                    const ssize_t k = ::recv(afd, tmp, sizeof(tmp),
                                             MSG_DONTWAIT);
                    if (k > 0) continue;
                    if (k < 0 && errno == EINTR) continue;
                    break;
                }
            }

            // Stage 9 precheck_eof: peer shutdown(SHUT_WR) -> recv res == 0.
            current_stage = "precheck_eof";
            if (::shutdown(cfd, SHUT_WR) != 0) {
                fail("precheck_eof", errno != 0 ? errno : EIO);
                return false;
            }
            {
                uint8_t (&ebuf)[8] = precheck_probes_->eof_buf;
                void* sqe = ring_policy::get_sqe(ring_handle_);
                if (!sqe) {
                    fail("precheck_eof", EIO);
                    return false;
                }
                ring_policy::prep_recv(sqe, afd, ebuf, sizeof(ebuf),
                                       k_ud_eof);
                t_ud = k_ud_eof;
                bool did_sub = false;
                const int src = submit_one(did_sub, deadline);
                if (did_sub) t_out = true;
                if (src != 0) {
                    fail(src == ETIMEDOUT ? "precheck_timeout"
                                          : "precheck_eof", src);
                    return false;
                }
                bool got = false;
                int eres = -1;
                const int wrc = run_pump(
                    [&](uint64_t ud, int res) -> int {
                        if (ud != k_ud_eof) return 0;
                        if (got) return EPROTO;
                        got = true;
                        eres = res;
                        t_out = false;
                        return 0;
                    }, [&]() { return got; }, deadline);
                if (wrc != 0) {
                    fail(wrc == ETIMEDOUT ? "precheck_timeout"
                                          : "precheck_eof", wrc);
                    return false;
                }
                if (eres != 0) {
                    fail("precheck_eof", eres < 0 ? -eres : EIO);
                    return false;
                }
            }

            // 11. precheck_notify: at least one REACTOR_CQ_TAG event observed
            // and cq_efd_ drained by end of steps 7-10 (or within deadline).
            current_stage = "precheck_notify";
            if (!cq_notify_seen) {
                std::array<io_event, 64> ev{};
                while (!cq_notify_seen) {
                    const auto now = std::chrono::steady_clock::now();
                    if (now >= deadline) {
                        fail("precheck_notify", ETIMEDOUT);
                        return false;
                    }
                    const int64_t rem = std::chrono::duration_cast<
                        std::chrono::milliseconds>(deadline - now).count();
                    const int slice =
                        static_cast<int>(rem < 1 ? 1 : (rem > 20 ? 20 : rem));
                    const int n = io_.wait(ev.data(),
                                           static_cast<int>(ev.size()),
                                           slice);
                    if (n < 0 && errno != EINTR) {
                        fail("precheck_notify", errno != 0 ? errno : EIO);
                        return false;
                    }
                    for (int i = 0; i < n; ++i) {
                        if (ev[i].tag == REACTOR_CQ_TAG) {
                            cq_notify_seen = true;
                            drain_cq_eventfd();
                        } else if (ev[i].tag == REACTOR_WAKE_TAG) {
                            drain_wakeup();
                        }
                    }
                }
            }
            return true;
        }();
    } catch (...) {
        fail(current_stage, ENOMEM);
        steps_ok = false;
    }

    if (steps_ok) {
        // 12. Exit cleanliness: drain any residual CQE, drain eventfd to
        // EAGAIN, and close probe sockets AFTER all their CQEs were reaped.
        ring_cqe extra[16];
        for (int i = 0; i < 16; ++i) {
            if (ring_policy::reap(ring_handle_, extra, 16) == 0) break;
        }
        drain_cq_eventfd();
        close_probe_fds();
        precheck_probes_.reset();
        out.ok = true;
        try {
            out.stage = "none";
        } catch (...) {
        }
        out.raw_errno = 0;
        return;
    }

    // 5.3 failure cleanup on the owner thread.
    out.ok = false;
    try {
        out.stage = fail_stage;
    } catch (...) {
    }
    out.raw_errno = fail_errno != 0 ? fail_errno : EIO;

    if (!ring_handle_) {
        close_probe_fds();
        teardown_ring();
        return;
    }

    struct expect_slot {
        uint64_t ud;
        bool done;
    };
    expect_slot slots[3] = {{0, false}, {0, false}, {0, false}};
    int nslots = 0;
    bool cancel_target = false;
    if (t_out) {
        slots[nslots].ud = t_ud;
        slots[nslots].done = false;
        ++nslots;
        cancel_target = true;
    }
    if (c_out) {
        slots[nslots].ud = c_ud;
        slots[nslots].done = false;
        ++nslots;
    }
    if (cancel_target) {
        void* csqe = ring_policy::get_sqe(ring_handle_);
        if (csqe) {
            ring_policy::prep_cancel(csqe, t_ud, k_ud_cln);
            bool sub_ok = false;
            unsigned total = 0;
            const auto sub_until = std::chrono::steady_clock::now() +
                                   std::chrono::milliseconds(50);
            while (total == 0 &&
                   std::chrono::steady_clock::now() < sub_until) {
                unsigned n = 0;
                const int rc = ring_policy::submit(ring_handle_, &n);
                if (rc != 0) break;
                if (n > 0) {
                    total += n;
                    sub_ok = true;
                } else {
                    std::this_thread::yield();
                }
            }
            if (sub_ok && nslots < 3) {
                slots[nslots].ud = k_ud_cln;
                slots[nslots].done = false;
                ++nslots;
            }
        }
    }

    const int64_t grace_ms = std::min<int64_t>(300, timeout_ms);
    const auto grace_until = std::chrono::steady_clock::now() +
                             std::chrono::milliseconds(grace_ms);
    auto all_done = [&]() {
        for (int i = 0; i < nslots; ++i)
            if (!slots[i].done) return false;
        return true;
    };
    std::array<io_event, 64> ev{};
    ring_cqe batch[64];
    while (!all_done() && std::chrono::steady_clock::now() < grace_until) {
        const unsigned nr = ring_policy::reap(ring_handle_, batch, 64);
        for (unsigned i = 0; i < nr; ++i) {
            for (int s = 0; s < nslots; ++s) {
                if (slots[s].ud == batch[i].user_data) slots[s].done = true;
            }
        }
        drain_cq_eventfd();
        if (all_done()) break;
        const auto now = std::chrono::steady_clock::now();
        if (now >= grace_until) break;
        const int64_t rem = std::chrono::duration_cast<
            std::chrono::milliseconds>(grace_until - now).count();
        const int slice = static_cast<int>(rem < 1 ? 1 : (rem > 20 ? 20 : rem));
        const int n = io_.wait(ev.data(), static_cast<int>(ev.size()), slice);
        if (n < 0 && errno != EINTR) break;
        for (int i = 0; i < n; ++i) {
            if (ev[i].tag == REACTOR_CQ_TAG) drain_cq_eventfd();
            else if (ev[i].tag == REACTOR_WAKE_TAG) drain_wakeup();
        }
    }

    if (all_done()) {
        // CQ drained above and again here before queue_exit.
        for (int i = 0; i < 16; ++i) {
            if (ring_policy::reap(ring_handle_, batch, 64) == 0) break;
        }
        drain_cq_eventfd();
        close_probe_fds();
        precheck_probes_.reset();
        teardown_ring();
        return;
    }

    // UNPROVABLE RETIREMENT RULE (design.md C4): a submitted operation's
    // CQE never arrived within the grace budget, so the kernel or mock may
    // still write into probe memory or hold probe fds. Do NOT close probe
    // sockets, do NOT close the CQ eventfd, do NOT queue_exit the ring, and
    // never fall back to E. Ring, sockets and probe buffers stay allocated
    // until process exit (probe ownership intentionally released from the
    // unique_ptr below so rollback sub_reactor destruction cannot free them),
    // are marked quarantined so teardown_ring/stop() never touch them, and
    // are never reused or restarted on this sub_reactor.
    ring_quarantined_ = true;
    (void)precheck_probes_.release();
    out.unprovable = true;
    try {
        out.stage = "precheck_timeout";
    } catch (...) {
    }
    out.raw_errno = ETIMEDOUT;
}

// Runs the queued cross-thread tasks and delivers the close notifications they
// produce. The per-task flush is what lets a callback's stop() take effect
// before the rest of the batch, and keeps a close notification from waiting
// behind unrelated tasks. The final flush is unconditional: a callback run by
// the event-dispatch flush can synchronously tear down another connection
// (send_to's fast path failing epoll_ctl), and that notification must not wait
// for the next loop iteration. One batch is delivered per flush; a callback
// that closes yet another connection defers that new notification to the next
// pass, rather than looping inside this one.
inline void sub_reactor::process_pending() noexcept {
    {
        std::lock_guard<std::mutex> lk(pending_mutex_);
        if (!pending_tasks_.empty())
            active_tasks_.swap(pending_tasks_);
        if (!pending_conns_.empty())
            active_conns_.swap(pending_conns_);
        const size_t moved = active_tasks_.size() + active_conns_.size();
        if (moved != 0)
            server_->stats_ref().pending_tasks_depth.fetch_sub(
                moved, std::memory_order_relaxed);
    }
    for (auto& c : active_conns_) {
        if (!running_.load() || !server_->is_running()) break;
        {
            detail::latency_sample sample(
                server_->latency_histograms_enabled()
                    ? &server_->stats_ref().queue_wait_us : nullptr,
                c.enqueued_at);
            handle_task(c);
        }
        flush_close_callbacks();
    }
    // The tasks left after a break are dropped with their send_task frames;
    // their pending_bytes reservations are not returned (cleanup() explains
    // why that cannot leak and is not counted). The same break drops remaining
    // connection tasks, whose fd_guard and ticket clean up on destruction.
    for (auto& t : active_tasks_) {
        if (!running_.load() || !server_->is_running()) break;
        {
            detail::latency_sample sample(
                server_->latency_histograms_enabled()
                    ? &server_->stats_ref().queue_wait_us : nullptr,
                t.enqueued_at);
            // One indirect call through the table, indexed by the alternative.
            k_task_dispatch[t.task.index()](this, t.task);
        }
        flush_close_callbacks();
    }
    active_conns_.clear();
    active_tasks_.clear();
    flush_close_callbacks();
}

inline bool sub_reactor::enqueue(queue_task task) noexcept {
    // A reply flood stops at data_task_cap_; close/drain/park and
    // new-connection tasks may use the reserved slots up to the full cap.
    // Submission order within the task queue (answer, then close) is unchanged.
    // Both caps are written before this reactor's thread starts and never
    // change while it runs, so reading them here, outside the mutex, is safe.
    const size_t cap = std::holds_alternative<send_task>(task)
                           ? data_task_cap_ : pending_task_cap_;
    {
        std::lock_guard<std::mutex> lk(pending_mutex_);
        if (!running_.load() || !server_->is_running() ||
            pending_tasks_.size() + pending_conns_.size() >= cap) {
            server_->stats_ref().queue_drops.fetch_add(
                1, std::memory_order_relaxed);
            return false;
        }
        // One notification is enough for a whole batch: process_pending()
        // swaps the entire queue under this mutex, so a producer that sees a
        // non-empty queue is already covered by the wake that made the first
        // task of that batch visible. Writing once per task turned broadcast
        // load into one eventfd syscall per frame.
        const bool was_empty =
            pending_tasks_.empty() && pending_conns_.empty();
        const auto stamp = server_->latency_histograms_enabled()
                               ? std::chrono::steady_clock::now()
                               : std::chrono::steady_clock::time_point{};
        pending_tasks_.emplace_back(timed_task{std::move(task), stamp});
        server_->stats_ref().pending_tasks_total.fetch_add(
            1, std::memory_order_relaxed);
        server_->stats_ref().pending_tasks_depth.fetch_add(
            1, std::memory_order_relaxed);
        // Serialize notification with stop's descriptor cleanup. No producer
        // touches the backend wake fd after releasing this lock.
        if (was_empty) wakeup();
    }
    return true;
}

inline size_t sub_reactor::submit_new_connections(
        new_conn_task* tasks, size_t count) noexcept {
    if (count == 0) return 0;
    std::lock_guard<std::mutex> lk(pending_mutex_);
    if (!running_.load() || !server_->is_running()) {
        server_->stats_ref().queue_drops.fetch_add(
            count, std::memory_order_relaxed);
        return 0;
    }
    const size_t total = pending_tasks_.size() + pending_conns_.size();
    const size_t room =
        total < pending_task_cap_ ? pending_task_cap_ - total : 0;
    const size_t queued = std::min(count, room);
    if (queued == 0) {
        server_->stats_ref().queue_drops.fetch_add(
            count, std::memory_order_relaxed);
        return 0;
    }
    // The connection queue grows amortized; a failed growth refuses the batch
    // before anything is moved, keeping the partial-accounting contract.
    try {
        const size_t need = pending_conns_.size() + queued;
        if (need > pending_conns_.capacity())
            pending_conns_.reserve(need);
    } catch (...) {
        server_->stats_ref().queue_drops.fetch_add(
            count, std::memory_order_relaxed);
        return 0;
    }
    const bool was_empty =
        pending_tasks_.empty() && pending_conns_.empty();
    const auto stamp = server_->latency_histograms_enabled()
                           ? std::chrono::steady_clock::now()
                           : std::chrono::steady_clock::time_point{};
    for (size_t i = 0; i < queued; ++i) {
        tasks[i].enqueued_at = stamp;
        pending_conns_.emplace_back(std::move(tasks[i]));
    }
    if (count > queued)
        server_->stats_ref().queue_drops.fetch_add(
            count - queued, std::memory_order_relaxed);
    server_->stats_ref().pending_tasks_total.fetch_add(
        queued, std::memory_order_relaxed);
    server_->stats_ref().pending_tasks_depth.fetch_add(
        queued, std::memory_order_relaxed);
    // Serialize notification with stop's descriptor cleanup. No producer
    // touches the backend wake fd after releasing this lock.
    if (was_empty) wakeup();
    return queued;
}

inline void sub_reactor::handle_task(new_conn_task& t) noexcept {
    try {
        auto c = std::make_shared<connection>();
        c->id = t.id;
        c->peer = std::move(t.peer);
        c->owner = this;
        c->admission = std::move(t.admission);
        // The idle deadline starts when the socket was accepted. Registration
        // can be delayed by a batched accept round; measuring from here would
        // add that delay to every idle timeout (observed: up to ~90 ms of
        // extra lateness against a 100 ms tick).
        c->last_recv_ms = t.accepted_ms;
        c->rbuf.attach(rbuf_pool_.acquire(), server_->rbuf_capacity());
        c->wbuf.attach(wbuf_pool_.acquire(), server_->wbuf_capacity());
        c->sm.attach(&c->wbuf, &c->rbuf, &c->pending_bytes);

        if (io_.add(t.fd.fd, io_read, t.id) < 0) {
            server_->stats_ref().epoll_ctl_errors.fetch_add(
                1, std::memory_order_relaxed);
            server_->stats_ref().rejected.fetch_add(
                1, std::memory_order_relaxed);
            return;  // The task's fd_guard closes the descriptor.
        }
        c->fd = t.fd.release();
        c->registered_events = io_read;   // what the ADD above registered
        c->epoll_detached = false;
        if (server_->cfg_.socket_send_buffer_bytes > 0) {
            const size_t asked = server_->cfg_.socket_send_buffer_bytes;
            int sndbuf = asked > static_cast<size_t>(INT_MAX)
                             ? INT_MAX
                             : static_cast<int>(asked);
            // Best-effort: the kernel clamps to its own minimum, and a
            // failure here only means the OS default is kept.
            setsockopt(c->fd, SOL_SOCKET, SO_SNDBUF, &sndbuf, sizeof(sndbuf));
        }

        try {
            conns_.insert(t.id, c);
        } catch (...) {
            // Roll back through the same path every other failure uses, so the
            // epoll registration does not outlive the map entry and the fd
            // number is not silently re-attributed when it is recycled -- and
            // the map entry does not outlive the descriptor either:
            // unregister_conn() alone left a ghost behind.
            discard_rejected_conn(c.get());
            server_->stats_ref().rejected.fetch_add(
                1, std::memory_order_relaxed);
            return;
        }
        if (!server_->on_connection_opened(t.id, c)) {
            discard_rejected_conn(c.get());
            server_->stats_ref().rejected.fetch_add(
                1, std::memory_order_relaxed);
            return;
        }
        // Counted only once the socket is fully owned by both maps: an accepted
        // client must not inflate accepted when the reactor then rejects it,
        // otherwise accepted - closed stops matching reality.
        server_->stats_ref().accepted.fetch_add(
            1, std::memory_order_relaxed);

        // Nothing after this line may count rejected. Every earlier failure
        // returns while the socket is still unregistered or rolls back
        // through discard_rejected_conn(); from here the connection is in both
        // maps, owns its epoll registration, answers connection_count(), can
        // be sent to, and will be counted in closed when it goes. So if the
        // state callback throws now, incrementing rejected too would make
        // the two counters contradict each other about one live connection
        // -- and accepted is the one telling the truth, which leaves
        // rejected as the counter an operator reads to look for clients
        // being turned away. (Nothing counts the throw either: server_stats
        // has no slot for "the application's callback threw" that would not
        // read as a claim about this server, and the caller's own handler is
        // where the exception belongs -- swallowing it here is exactly what
        // lets whoever wrote it find out.)
        auto& sh = server_->state_handler_ref();
        if (sh) {
            try {
                sh(t.id, c->peer, true);
            } catch (...) {
                // See above: nothing to undo, nothing to count.
            }
        }
    } catch (...) {
        // Before registration, the task's fd_guard closes the socket.
        server_->stats_ref().rejected.fetch_add(
            1, std::memory_order_relaxed);
    }
}

inline bool sub_reactor::submit_send(uint64_t id,
                                   std::vector<uint8_t> frame) noexcept {
    return enqueue(queue_task{send_task{id, std::move(frame)}});
}

inline void sub_reactor::handle_task(send_task& task) noexcept {
    const uint64_t id = task.id;
    std::vector<uint8_t>& f = task.frame;
    auto it = conns_.find(id);
    if (it == conns_.end()) {
        // The frame was accepted (send_to returned ok) but its connection was
        // torn down before this task ran: a close or abort earlier in the
        // batch, or the peer's error between enqueue and dispatch. The
        // reservation died with the connection, and the peer never received
        // the bytes -- the same event the two refusal branches below account
        // for. Without this, a reply lost this way is invisible in both drop
        // counters.
        server_->stats_ref().bytes_dropped.fetch_add(
            f.size(), std::memory_order_relaxed);
        server_->stats_ref().queue_drops.fetch_add(
            1, std::memory_order_relaxed);
        return;
    }
    // Same hold as close_task: arm_write()/maybe_resume_read() can reach
    // teardown_closed(), whose deferred-close insertion may fail and drop the
    // last reference. Keep the connection alive while this frame still reads
    // it -- including the state_guard's destructor in debug builds.
    std::shared_ptr<connection> keep = it->second;
    connection* c = keep.get();
    state_guard guard(c);
    // A parked close still accepts the reply queued before it: the close task
    // only marks the connection when it runs, and it runs after this one in the
    // same batch. Anything arriving after that point is refused here
    // -- the FIN is already reserved for what we owe the peer.
    if (c->sm.refuses_sends() || c->tx_retiring) {
        c->pending_bytes.fetch_sub(f.size(), std::memory_order_relaxed);
        // One refusal, two questions, two counters: how many replies never went
        // out (queue_drops) and how much data the peer never received
        // (bytes_dropped). Recording whichever one this branch happened to
        // reach made the two incomparable across a close -- the same event
        // would show up as a frame drop or a byte drop depending on whether the
        // teardown had finished yet.
        server_->stats_ref().bytes_dropped.fetch_add(
            f.size(), std::memory_order_relaxed);
        server_->stats_ref().queue_drops.fetch_add(
            1, std::memory_order_relaxed);
        maybe_resume_read(c);
        return;
    }

    // Whole frames are written atomically: short capacity drops the frame
    // rather than splitting it and corrupting the stream.
    //
    // Reachable in principle, not in any configuration this file accepts:
    // start() clamps max_pending_bytes down to wbuf_capacity, a frame's
    // reservation stays in pending_bytes until it is written, and wbuf's
    // contents are a subset of what pending_bytes covers -- so wbuf.writable()
    // >= f.size() holds here by construction. Measured under 8 concurrent
    // producers, 38MB actually sent, to the point of 35369 refusals elsewhere:
    // this branch fired 0 times.
    //
    // Kept rather than asserted away, because the alternative to refusing is a
    // partial frame in wbuf, which corrupts the stream. It records both
    // counters now, as the close branch above does: a refusal is one event that
    // operations may want to read either way, and recording whichever one this
    // branch reached is what made them incomparable.
    if (c->wbuf.writable() < f.size()) {
        c->pending_bytes.fetch_sub(f.size(), std::memory_order_relaxed);
        server_->stats_ref().bytes_dropped.fetch_add(
            f.size(), std::memory_order_relaxed);
        server_->stats_ref().queue_drops.fetch_add(
            1, std::memory_order_relaxed);
        maybe_resume_read(c);
        return;
    }
    c->wbuf.write(f.data(), f.size());
    // No release here: this is step 2 above, the byte count moving from
    // "reserved by this task" to "reserved in wbuf". The drop branch just above
    // does subtract, and the drain in handle_write subtracts again later -- so
    // "unchanged" is a statement about this path, not about the counter's
    // behaviour anywhere else.
    // No "was empty" test: arm_write is an idempotent move toward a target
    // state, so arming twice has no effect -- while wbuf.empty() cannot see the
    // part of pending_bytes that is reserved but not yet written, and deciding
    // whether to arm from it loses a real write interest when it races
    // disarm_write, stranding frames already sitting in wbuf. frames_sent is
    // not counted here either: a frame is counted as it leaves wbuf for the
    // kernel (see drain_wbuf_to_socket), the same point as bytes_sent.
    // T mode: submit first business TX lease in this same window (S04).
    if (t_tx_mode_) (void)t_drive_tx(c);
    else arm_write(c);
}

// The owner-thread half of send_to(). A message handler already runs on the
// reactor that owns the connection, so the frame can go into wbuf without the
// global submission/connection locks, the task queue, its eventfd wakeup, or
// the frame vector the queued path allocates. The queue is still the only path
// for application threads and for connections owned by another reactor.
inline bool sub_reactor::try_send_local(multi_reactor_server* expected,
                                     uint64_t id, const void* data, size_t len,
                                     send_result* out) noexcept {
    if (server_ != expected) return false;   // another server owns this thread
    auto it = conns_.find(id);
    if (it == conns_.end()) return false;   // another reactor owns it

    connection* c = it->second.get();
    if (c->sm.refuses_sends() || c->tx_retiring) {
        *out = send_result::closed;
        return true;
    }
    // A close request is already ahead of this send: take the queued path so
    // the frame is ordered after it. While the close is still draining its
    // buffered requests, this preserves the answer-then-close contract; once
    // parked, the queued task refuses the frame.
    if (c->sm.close_request_pending())
        return false;

    const size_t frame_size = FRAME_HEADER_SIZE + len;
    // No room now: take the queued path, which reserves the frame and lets the
    // task decide later. That is what preserves the existing backpressure
    // accounting for a full wbuf.
    if (c->wbuf.writable() < frame_size) return false;

    size_t old = c->pending_bytes.load(std::memory_order_relaxed);
    for (;;) {
        if (old > server_->cfg_.max_pending_bytes ||
            frame_size > server_->cfg_.max_pending_bytes - old) {
            server_->stats_ref().queue_drops.fetch_add(
                1, std::memory_order_relaxed);
            *out = send_result::overloaded;
            return true;
        }
        if (c->pending_bytes.compare_exchange_weak(
                old, old + frame_size,
                std::memory_order_relaxed,
                std::memory_order_relaxed)) break;
    }

    uint8_t hdr[FRAME_HEADER_SIZE];
    write_frame_header(hdr, frame_type::DATA, len);
    const size_t hdr_wrote = c->wbuf.write(hdr, sizeof hdr);
    const size_t body_wrote =
        len ? c->wbuf.write(static_cast<const uint8_t*>(data), len) : 0;
    if (hdr_wrote != sizeof hdr || (len != 0 && body_wrote != len)) {
        // The capacity check above makes this unreachable; if it ever happens,
        // do not leave a partial frame in the stream. Release only the bytes
        // that never entered wbuf; teardown releases the written prefix.
        const size_t written = hdr_wrote + body_wrote;
        c->pending_bytes.fetch_sub(frame_size - written,
                                   std::memory_order_relaxed);
        close_conn(c, "wbuf short write", false);
        *out = send_result::overloaded;
        return true;
    }
    // frames_sent is counted as the frame leaves wbuf for the kernel, the same
    // point as the queued path and bytes_sent.
    // T mode: submit promptly from the handler's own service window (S04).
    if (t_tx_mode_) (void)t_drive_tx(c);
    else arm_write(c);
    *out = send_result::ok;
    return true;
}

inline bool sub_reactor::submit_close(uint64_t id) noexcept {
    if (server_->fail_close_enqueue_for_test_.load(std::memory_order_relaxed)) {
        server_->fail_close_enqueue_for_test_.store(
            false, std::memory_order_relaxed);
        return false;
    }
    return enqueue(queue_task{close_task{id}});
}

inline void sub_reactor::handle_task(close_task& task) noexcept {
    const uint64_t id = task.id;
    auto it = conns_.find(id);
    if (it != conns_.end()) {
        // Hold the map's reference across the whole call. teardown_closed()
        // hands its own reference to the deferred-close entry, so if queueing
        // that entry throws, the entry's destructor would drop the last
        // reference -- while drain_input_then_close() is still reading the
        // connection. Holding it here costs nothing: process_pending() flushes
        // the deferred callbacks after this task returns, once this scope --
        // and the shared_ptr above -- is gone.
        std::shared_ptr<connection> c = it->second;
        // A close already parked or completed owns the drain/FIN sequence;
        // another close_task must not restart it or send FIN early.
        if (c->sm.closing() || c->sm.closed() || c->tx_retiring) return;
        // Default (graceful): this is an application-level "we are done", so
        // the reply queued just before it must still reach the peer -- and so
        // must answers to requests the peer already sent but this reactor has
        // not read yet.
        drain_input_then_close(c.get());
    }
}

inline void sub_reactor::handle_task(finish_peer_closed_task& task) noexcept {
    auto it = conns_.find(task.id);
    if (it == conns_.end()) return;
    // Same hold as close_task: finish_peer_closed() can reach
    // teardown_closed(), whose notification allocation may fail and drop the
    // last reference. Its teardown calls are tail actions today -- nothing
    // reads the connection after them -- so this is not a live bug, but the
    // hold keeps that from being an invariant the next edit has to preserve
    // (R9-1).
    std::shared_ptr<connection> keep = it->second;
    finish_peer_closed(keep.get());
}

inline void sub_reactor::handle_task(drain_input_task& task) noexcept {
    auto it = conns_.find(task.id);
    if (it == conns_.end()) return;
    // Same reason as close_task above: the drain can reach teardown_closed(),
    // whose notification allocation may fail, and this frame must still own
    // the connection while drain_input_then_close() reads it (R9-1).
    std::shared_ptr<connection> keep = it->second;
    drain_input_then_close(keep.get());
}

inline void sub_reactor::handle_task(park_close_task& task) noexcept {
    auto it = conns_.find(task.id);
    if (it == conns_.end()) return;
    // Same hold as close_task: park_close() can reach teardown_closed(), whose
    // notification allocation may fail and drop the last reference. Its
    // teardown calls are tail actions today, so this is not a live bug, but the
    // hold keeps that from being an invariant the next edit has to preserve
    // (R9-1).
    std::shared_ptr<connection> keep = it->second;
    park_close(keep.get(), "requested");
}

// The one place that turns the connection's interest state into a backend
// registration. Every writer goes through it, or a pause can be silently
// undone: arm_write used to set io_read unconditionally, and resume_read on a
// peer-FIN'd parked socket would restore the busy-poll the park is there to
// avoid. fail_reason names the caller for the epoll_ctl_errors close.
inline uint32_t sub_reactor::compute_interest_mask(
        connection* c) const noexcept {
    // Retiring T/H connections withdraw all epoll interest by detaching fd.
    // EPOLL_CTL_MOD with events=0 is NOT enough on Linux: EPOLLHUP is still
    // reported regardless of mask and epoll_wait busy-spins (design.md §4).
    uint32_t want = (t_tx_mode_ && c->tx_retiring)
                        ? 0u : c->sm.interest();
    // H: mask LT io_read while an async RX is in flight, deferred, or a
    // read continuation is pending; slot release/CQ re-arms cold LT (S08/I7).
    if (h_rx_mode_ && !c->tx_retiring &&
        (c->rx_slot_index >= 0 || c->rx_deferred || c->read_pending)) {
        want &= ~io_read;
    }
    // HUP observed while an RX slot is in flight: keep fd detached until the
    // RX CQE settles; CQ eventfd and wake fd stay registered in epoll.
    if (h_rx_mode_ && c->epoll_hup_quiesced && c->rx_slot_index >= 0) {
        want = 0;
    }
    return want;
}

inline void sub_reactor::detach_epoll(connection* c,
                                      const char* fail_reason) noexcept {
    if (c->epoll_detached) {
        c->registered_events = 0;
        return;
    }
    if (io_.del(c->fd) == 0 || errno == ENOENT) {
        c->epoll_detached = true;
        c->registered_events = 0;
        return;
    }
    server_->stats_ref().epoll_ctl_errors.fetch_add(
        1, std::memory_order_relaxed);
    close_conn(c, fail_reason, false);
}

inline void sub_reactor::attach_or_mod_epoll(connection* c, uint32_t want,
                                             const char* fail_reason) noexcept {
    if (c->epoll_detached) {
        // Currently detached: restore registration with ADD, not MOD.
        if (io_.add(c->fd, want, c->id) == 0) {
            c->epoll_detached = false;
            c->registered_events = want;
            return;
        }
        if (errno != EEXIST) {
            server_->stats_ref().epoll_ctl_errors.fetch_add(
                1, std::memory_order_relaxed);
            close_conn(c, fail_reason, false);
            return;
        }
        // Kernel still held a registration: reconcile mask via MOD below.
        c->epoll_detached = false;
        c->registered_events = 0;
    }
    // The kernel already holds exactly this set: nothing to tell it.
    if (want == c->registered_events) return;
    if (io_.mod(c->fd, want, c->id) == 0) {
        c->registered_events = want;
        return;
    }
    if (errno == ENOENT) {
        // Registered set out of sync (fd was re-added elsewhere): restore it
        // with ADD.
        if (io_.add(c->fd, want, c->id) == 0) {
            c->registered_events = want;
            return;
        }
    }
    server_->stats_ref().epoll_ctl_errors.fetch_add(
        1, std::memory_order_relaxed);
    close_conn(c, fail_reason, false);
}

inline void sub_reactor::apply_interest(connection* c,
                                        const char* fail_reason) noexcept {
    if (c->fd < 0) return;
    const uint32_t want = compute_interest_mask(c);
    if (want == 0) detach_epoll(c, fail_reason);
    else attach_or_mod_epoll(c, want, fail_reason);
}

inline void sub_reactor::arm_write(connection* c) noexcept {
    state_guard guard(c);
    // Nothing asked for can ever leave a dead write side, and asking for it
    // each time bytes arrive would spin this reactor on level-triggered
    // io_write for the rest of the connection's life.
    if (c->fd < 0 || !c->sm.on_set_write(true)) return;
    // Inside this connection's service window the registration is settled once,
    // at the end of it (serve_readable): the reply is usually on the wire by
    // then and the write interest never needs to reach the kernel at all.
    if (defer_interest_ == c) return;
    apply_interest(c, "epoll write registration failed");
}

inline void sub_reactor::disarm_write(connection* c) noexcept {
    state_guard guard(c);
    // Target state, not a toggle: the machine's write flag says what the
    // io_write bit should be, so the transition is skipped when the bit is
    // already right and issued when it is not. The two are not the same
    // question -- a park_close that drains completely sends its FIN without
    // having disarmed, so the flag can still be true past our shutdown, and
    // skipping the MOD on the stale io_write that follows would leave a
    // half-closed connection spinning on a level-triggered event it can never
    // consume.
    if (c->fd < 0) return;
    // No "still has bytes to flush" guard belongs here: dropping the interest
    // while wbuf holds bytes is exactly what strands them, and both callers
    // (handle_write, after the drain emptied wbuf, and the fin_sent path) have
    // already established there is nothing left to write. Leaving it to the
    // caller is what keeps this function a plain state transition.
    if (!c->sm.on_set_write(false)) return;
    if (defer_interest_ == c) return;   // settled at the end of the window
    apply_interest(c, "epoll write registration failed");
}

// Stop reading from the kernel: the peer has more requests than we are willing
// to have in flight. Dropping io_read is what applies TCP backpressure; the
// read side resumes from the drain or from the tick fallback.
inline void sub_reactor::pause_read(connection* c) noexcept {
    state_guard guard(c);
    // The machine refuses when a pause may not happen: already paused, peer
    // FIN seen, parked or closed, or inside a close's serving round.
    if (c->fd < 0 || !c->sm.on_pause(now_ms())) return;
    // A continuation queued before the pause would keep the loop on a zero
    // epoll timeout; take it off the list now.
    unschedule_read(c);
    server_->stats_ref().read_pauses.fetch_add(1, std::memory_order_relaxed);
    apply_interest(c, "epoll pause registration failed");
}

inline void sub_reactor::resume_read(connection* c) noexcept {
    state_guard guard(c);
    apply_resume(c, c->sm.on_resume(now_ms()));
}

// The reactor's half of a resume, for both the explicit one above and the one a
// close implies (the machine resumes a paused connection as it enters closing
// or draining, because the combination is not a state).
inline void sub_reactor::apply_resume(connection* c,
                                      const read_resume& r) noexcept {
    if (!r.resumed) return;
    // The assembly deadline measures peer dribbling, so the paused interval is
    // not charged to the peer -- but it is added to the deadline, not turned
    // into a fresh one. Resetting the stamp would let a peer that alternates
    // between reading a little and stalling discard the time it already had.
    if (c->frame_started_at_ms != 0) c->frame_started_at_ms += r.paused_for_ms;
    if (h_rx_mode_) {
        c->rx_win_bytes_left = 65536;
        c->rx_win_frames_left = 256;
        if (!c->tx_retiring) schedule_read(c);
    }
    apply_interest(c, "epoll resume registration failed");
    if (c->sm.closed() || c->sm.peer_closed()) return;
    // Frames already in rbuf are not going to produce another io_read: the
    // kernel had its say when they arrived. Queue a continuation so they are
    // served now, not at the next unrelated event.
    if (c->rbuf.readable() > 0) schedule_read(c);
}

inline void sub_reactor::maybe_resume_read(connection* c) noexcept {
    if (!c->sm.read_paused()) return;
    if (c->pending_bytes.load(std::memory_order_relaxed) <=
        server_->cfg_.resolved_read_low_watermark_bytes())
        resume_read(c);
}

// Shared TX settlement: the caller supplies the operation result (and, for a
// negative result, the positive errno), never the syscall itself. E feeds its
// synchronous sendmsg result here; an async executor feeds its completion.
inline sub_reactor::tx_settle_action sub_reactor::settle_tx_result(
    connection* c, ssize_t k, int err, size_t& budget) noexcept {
    if (k < 0) {
        if (err == EINTR) return tx_settle_action::retry;
        if (err == EAGAIN || err == EWOULDBLOCK)
            return tx_settle_action::stalled;
        // EPIPE: this socket will never take another byte. Returning is not
        // the same thing as EAGAIN above, and the callers are the ones that
        // have to know the difference -- see handle_write and park_close.
        if (err == EPIPE) {
            server_->stats_ref().epipe_writes.fetch_add(
                1, std::memory_order_relaxed);
            return tx_settle_action::dead;
        }
        return tx_settle_action::error;
    }
    if (k == 0) return tx_settle_action::error;
    const size_t n = static_cast<size_t>(k);
    assert(n <= budget);
    assert(n <= c->wbuf.readable());
    // frame accounting runs before consume(): the readable region still
    // holds the bytes that just left, so a frame starting inside this chunk
    // still has its header there to read. A frame is counted when its last
    // byte reaches the kernel -- the same boundary bytes_sent counts at,
    // which is what keeps the two reconcilable. Counting on queueing
    // instead meant an abort could drop frames the counter had already
    // claimed, with nothing left to subtract them from.
    {
        size_t off  = 0;   // where the current frame starts, from the head
        size_t left = n;
        while (left > 0) {
            if (c->send_frame_remain == 0) {
                // Whole frames only ever enter wbuf, so a boundary inside
                // the readable region always has a full header behind it.
                uint8_t hdr[FRAME_HEADER_SIZE];
                c->wbuf.peek_at(off, hdr, FRAME_HEADER_SIZE);
                const uint32_t flen = (static_cast<uint32_t>(hdr[4]) << 24)
                                    | (static_cast<uint32_t>(hdr[5]) << 16)
                                    | (static_cast<uint32_t>(hdr[6]) <<  8)
                                    |  static_cast<uint32_t>(hdr[7]);
                c->send_frame_remain = FRAME_HEADER_SIZE + flen;
            }
            const size_t take = std::min(left, c->send_frame_remain);
            c->send_frame_remain -= take;
            left -= take;
            off += take;
            if (c->send_frame_remain == 0) ++frames_sent_local_;
        }
    }
    c->wbuf.consume(n);
    budget -= n;
    c->pending_bytes.fetch_sub(n, std::memory_order_relaxed);
    bytes_sent_local_ += static_cast<uint64_t>(n);
    c->last_drain_progress_ms = now_ms();
    // The peer is keeping up: reopen the read side once the backlog has
    // fallen to the low mark.
    maybe_resume_read(c);
    return tx_settle_action::progressed;
}

inline drain_outcome sub_reactor::drain_wbuf_to_socket(connection* c) noexcept {
    // T mode never uses synchronous sendmsg on a leased segment.
    if (t_tx_mode_) return drain_outcome::stalled;
    size_t budget = server_->cfg_.write_budget_bytes;
    while (!c->wbuf.empty()) {
        if (!budget) return drain_outcome::stalled;
        auto s = c->wbuf.spans();
        // Send both wrapped ring segments in one syscall, within the fair-share
        // byte budget. A larger configured budget trades latency for
        // throughput.
        iovec spans[2]{};
        spans[0].iov_base = const_cast<uint8_t*>(s.p1);
        spans[0].iov_len = std::min(s.n1, budget);
        spans[1].iov_base = const_cast<uint8_t*>(s.p2);
        spans[1].iov_len = std::min(s.n2, budget - spans[0].iov_len);
        msghdr msg{};
        msg.msg_iov = spans;
        msg.msg_iovlen = spans[1].iov_len ? 2 : 1;
        ssize_t k = syscall_policy::sendmsg(c->fd, &msg, MSG_NOSIGNAL);
        const int err = k < 0 ? errno : 0;
        switch (settle_tx_result(c, k, err, budget)) {
            case tx_settle_action::retry:      continue;
            case tx_settle_action::stalled:    return drain_outcome::stalled;
            case tx_settle_action::dead:       return drain_outcome::dead;
            case tx_settle_action::error:      return drain_outcome::error;
            case tx_settle_action::progressed: break;
        }
    }
    return drain_outcome::drained;
}

// Shared RX buffered-input settlement: parse complete frames and evaluate
// every gate that stands between parsing and the next read. False ends the
// caller's settlement loop; true means a read may be issued.
inline bool sub_reactor::settle_rx_buffered(connection* c,
                                            int& frames_left,
                                            int& bytes_left) noexcept {
    // Parse whatever is already a complete frame
    parse_frames(c, frames_left);
    if (c->sm.closed())
        return false;
    // parse_frames may have paused us at a frame boundary (or the PING
    // reservation did). Either way, do not go on to recv().
    if (c->sm.read_paused()) return false;
    // The peer's FIN has already been read and finish_peer_closed() owns
    // what happens next. recv() here can only report the same EOF again,
    // and that second observation is not harmless: if it lands while the
    // peer-owned round is still queued (behind the replies it
    // exists to wait for), on_peer_fin() reads the round as spent and
    // tears down over them. A close's drain round is exactly such a
    // caller, so stop after parsing.
    if (c->sm.peer_closed()) return false;
    // No frame was buffered, but output is already over the high mark:
    // stop before the syscall, which is what lets TCP push back. The
    // close's own drain round is exempt for the same reason as
    // parse_frames: the close budget bounds it (see conn_state::in_round).
    // Cheap test first: almost every frame is below the mark, and the state
    // predicate (two generated accessors) is only worth asking past it.
    if (c->pending_bytes.load(std::memory_order_relaxed) >=
            server_->cfg_.resolved_read_high_watermark_bytes() &&
        c->sm.backpressure_applies()) {
        pause_read(c);
        return false;
    }
    if (frames_left <= 0 || bytes_left <= 0) {
        schedule_read(c);
        return false;
    }

    if (c->rbuf.writable() == 0) {
        // Still full after parsing: the partial frame can never fit,
        // close it.
        close_conn(c, "rbuf full with incomplete frame", false);
        return false;
    }
    return true;
}

// Shared RX result settlement: E feeds its synchronous recv result here; an
// async executor feeds its completion. No syscall, no allocation.
inline sub_reactor::rx_settle_action sub_reactor::settle_rx_result(
    connection* c, ssize_t n, int err, size_t want, int& bytes_left,
    int frames_left, bool& short_read) noexcept {
    if (n > 0) {
        assert(static_cast<size_t>(n) <= want);
        assert(static_cast<size_t>(n) <= c->rbuf.writable());
        short_read = static_cast<size_t>(n) < want;
        c->rbuf.commit(static_cast<size_t>(n));
        bytes_left -= static_cast<int>(n);
        // Only ever read by drain_input_then_close(), which zeroes it
        // first: it has to know how much of what this call served was
        // input that arrived during the call, because a frame that rides
        // in on the same read as the backlog must be charged to the close
        // budget too.
        c->drain_read_bytes += static_cast<size_t>(n);
        // Stamped here, on arrival, not when a frame completes: a frame
        // that took longer than idle_timeout_ms to arrive would otherwise
        // be closed while it was still arriving -- the peer had never gone
        // quiet and bytes_recv was still climbing. "Idle" means no bytes,
        // and this is where bytes appear.
        c->last_recv_ms = now_ms();
        bytes_recv_local_ += static_cast<uint64_t>(n);
        return rx_settle_action::more;
    }
    if (n == 0) {
        // peer's FIN. If we still owe it a reply, closing here would turn
        // the last answer into an RST -- the client asked, we processed,
        // and it never sees the result. Park the close instead where we
        // can: after our own half-close, or (for an application close) with
        // the FIN to go out once wbuf drains.
        server_->stats_ref().eof_reads.fetch_add(
            1, std::memory_order_relaxed);
        c->sm.on_eof();
        // No re-parse here, and none is missing. Two things hold at this
        // point: parse_frames() at the top of the loop has just consumed
        // everything rbuf could yield (otherwise frames_left would have hit
        // 0 and the loop would have rescheduled and returned before the
        // read), and recv() returning 0 adds no bytes. So rbuf is
        // byte-for-byte what the parse above already saw, and parsing it
        // again can only find nothing -- which is why the old call here
        // looked like a second chance and was not one.
        //
        // No "budget spent, frames still buffered" case can exist here, for
        // the same reason. (Measured: eof_reads stays at 1 across bursts of
        // 1..2000 frames, which is what makes it usable as the busy-poll
        // probe of P1-1b.)
        assert(frames_left > 0);
        finish_peer_closed(c);
        return rx_settle_action::stop;
    }
    if (err == EINTR) return rx_settle_action::retry;
    if (err == EAGAIN || err == EWOULDBLOCK) {
        // Same reasoning as the n == 0 branch: recv() added nothing, so
        // there is nothing new to parse. The parse that used to sit
        // here could not have found a frame the one at the top of the
        // loop had not already taken.
        return rx_settle_action::stop;
    }
    close_conn(c, "recv error", false);
    return rx_settle_action::stop;
}

// Reads and parsing interleave under a per-call budget: no single client can
// own this reactor, and a full rbuf that still holds whole frames is never
// mistaken for a peer that has gone quiet.
inline int sub_reactor::handle_read(connection* c) noexcept {
    state_guard guard(c);
    // A retiring connection (e.g. close resume entered retire on an active
    // slot) never runs another read, parse or business callback (C4).
    if (c->tx_retiring) return 0;
    unschedule_read(c);
    // A paused connection may still be invoked: an event already in the batch,
    // or a continuation queued before the pause was applied. Do not read, and
    // do not reschedule (schedule_read refuses while paused too).
    if (c->sm.read_paused()) return 0;
    constexpr int k_read_budget  = 64 * 1024;
    constexpr int k_frame_budget = 256;
    int bytes_left = k_read_budget, frames_left = k_frame_budget;
    // Frames this call parsed and served. Every exit reports it, because
    // "the peer asked nothing more" and "the peer asked, and answers for it are
    // now queued behind whichever task called us" are not distinguishable from
    // outside -- and only the second one has something to wait for.
    auto dispatched = [&frames_left] { return k_frame_budget - frames_left; };

    // A recv() that returned less than it was offered found the socket's queue
    // empty at that instant. Probing again would only learn EAGAIN, a syscall
    // per request; level-triggered epoll reports anything that arrives after
    // (including the peer's FIN, which is then observed once, as before), so
    // nothing can be missed.
    bool short_read = false;
    for (;;) {
        if (!server_->is_running()) return dispatched();
        if (!settle_rx_buffered(c, frames_left, bytes_left))
            return dispatched();
        // writable() was checked above and tail < cap_ always, so write_span()
        // offers at least one byte. Near the end of the ring it offers only the
        // contiguous piece, down to one byte; the next recv() starts at the
        // wrapped tail. A read is never split across the wrap.
        if (short_read) return dispatched();
        size_t want = std::min(c->rbuf.write_span(),
                               static_cast<size_t>(bytes_left));
        assert(want > 0);
        ssize_t n = syscall_policy::recv(c->fd, c->rbuf.write_ptr(), want, 0);
        const int err = n < 0 ? errno : 0;
        if (settle_rx_result(c, n, err, want, bytes_left, frames_left,
                             short_read) == rx_settle_action::stop)
            return dispatched();
        // Both retry (-EINTR) and more (positive bytes) return to the top of
        // the settlement loop, where parse_frames and the read gates run.
    }
}

// A connection's service window: read what it sent, run its handlers, and put
// the replies on the wire before the reactor looks at the next ready
// connection.
//
// Without this the replies waited for io_write: arm_write() cost an epoll_ctl,
// the write happened one epoll_wait later -- after every other connection in
// the batch had been read -- and disarm_write() cost another epoll_ctl. A
// request's service time grew with the number of requests that arrived with it
// (11 us at 8, 84 us at 64, 368 us at 256, for a few us of work each), and
// every response paid three extra syscalls.
//
// Here the eager drain is handle_write() itself, run exactly when io_write
// would have fired for a write interest this window created: the same drain,
// the same budget, the same FIN and peer-FIN handling. Whatever does not fit in
// the socket buffer stays armed and io_write resumes it as before. The window
// defers the backend registration (defer_interest_), and apply_interest() skips
// a MOD that changes nothing, so a reply that left in one sendmsg costs no
// epoll_ctl at all.
inline void sub_reactor::serve_readable(connection* c) noexcept {
    if (c->tx_retiring) {
        unschedule_read(c);
        return;
    }
    if (h_rx_mode_) {
        h_serve_readable(c);
        return;
    }
    defer_interest_ = c;
    handle_read(c);
    if (c->tx_retiring) {
        // handle_read initiated abort/teardown that entered T retire: interest
        // was already masked to 0 and registration settled by enter_tx_retire.
        defer_interest_ = nullptr;
        return;
    }
    // A peer FIN can have parked the close and deferred the
    // finish_peer_closed round. Do not drain here: the event loop's io_write
    // (or the deferred task) must be the single post-drain call, or a second
    // handle_write before process_pending sees wbuf empty while queued replies
    // are still reserved (pending_bytes > 0), re-enters finish_peer_closed, and
    // closes gracefully over them.
    if (!c->sm.closed() && c->sm.write_armed() && !c->sm.peer_closed() &&
        server_->is_running())
        handle_write(c);
    defer_interest_ = nullptr;
    if (!c->sm.closed())
        apply_interest(c, "epoll interest registration failed");
    // The window is the only place a registration may lag the machine; nothing
    // leaves it behind.
    assert(c->sm.closed() || c->fd < 0 ||
           c->registered_events == c->sm.interest());
}

inline void sub_reactor::handle_write(connection* c) noexcept {
    state_guard guard(c);
    if (c->tx_retiring) return;
    if (t_tx_mode_) {
        t_handle_write(c);
        return;
    }
    // Past our FIN there is nothing left to write, and the io_write bit is kept
    // clear, so an event arriving here is stale: just make sure it is off.
    if (c->sm.fin_sent()) {
        disarm_write(c);
        if (c->sm.peer_closed()) finish_peer_closed(c);
        return;
    }
    const drain_outcome r = drain_wbuf_to_socket(c);
    const close_action a = conn_sm::on_drain_result(r);
    if (a == close_action::close_abort) {
        // Nothing more will ever leave this socket, so there is nothing for the
        // rest of this function to wait for: no FIN can be negotiated (it
        // requires an empty wbuf first) and no later io_write can deliver what
        // is queued. Ending it here rather than waiting is also what keeps this
        // from becoming the write-side echo of the busy-poll the read side was
        // cured of -- a socket with send-buffer space and a broken peer reports
        // io_write on every single epoll_wait, and leaving the interest armed
        // would have this reactor re-run a failing sendmsg until some outside
        // deadline noticed.
        const char* reason =
            r == drain_outcome::dead ? "write side dead" : "send error";
        close_conn(c, reason, false);
        return;
    }
    // fair-share budget or EAGAIN: io_write refires
    if (a == close_action::none) return;

    // A parked peer-close finishes here, deterministically, instead of waiting
    // for the next spurious io_read to notice the drain completed.
    if (c->sm.peer_closed()) {
        finish_peer_closed(c);
        return;
    }

    // wbuf is empty, so anything owed to the peer has reached the kernel:
    // this is the only place a FIN may be sent. A non-closing connection just
    // drops its write interest here; a parked close turns into a half-close.
    // Why this is not guarded by pending_bytes, even though it sends a FIN.
    //
    // "wbuf is empty" is not the same statement as "nothing is owed" -- a frame
    // admitted by submit_send is counted in pending_bytes from the moment it is
    // queued until it lands in wbuf, and this branch is exactly the one that
    // reads wbuf without consulting that difference. So asking here whether
    // anything is still reserved is the obvious question, and the answer for
    // why it is not asked is an ordering invariant, which has to be written
    // down or the next reader re-derives it and lands somewhere else:
    //
    // reply tasks only reach the queue from three places -- a handler (running
    // in the read continuation or the event phase, both ahead of
    // process_pending()), another task, and a send_to() from whatever thread
    // the application used. The reactor sets `closing` from exactly three
    // places too: a task (submit_close / drain_input_then_close's round),
    // do_tick()'s sweeps, and park_close() called from this very branch. So:
    //   - against a task: every reply enqueued before it is ahead of it in the
    //     same FIFO batch, and process_pending() drains the batch in order, so
    //     the replies have landed by the time closing goes true;
    //   - against do_tick(): its sweeps run after process_pending() in the same
    //     iteration, so nothing a handler produced can still be pending;
    //   - the rest of the money is made elsewhere: finish_peer_closed() above
    //     is reached through the same guard N1 added, and handle_write is
    //     reached only through conns_, which is where closing comes from
    //     anyway.
    //
    // What remains is a submission that arrives between the queue drain and a
    // sweep, from another task or another thread. That one really can be FIN'd
    // over -- and it is the documented meaning of ok ("queued, not delivered;
    // shutdown or disconnection can discard work"), not a second meaning
    // layered on top of it: submit_send's task refuses it and accounts it in
    // queue_drops and bytes_dropped, so a reply lost this way is countable
    // rather than silent.
    // Adding a guard here would move that accounting nowhere and would make
    // every io_write on a parked socket wait another iteration to ask again.
    disarm_write(c);
    if (c->sm.closing() &&
        !try_begin_write_shutdown(c)) {
        // shutdown() failed on a socket that was writable a moment ago: the
        // only way left to end this connection is a reset, which is at least
        // honest.
        teardown_closed(c, "shutdown failed", false);
    }
}

// Sends FIN and records it. Reads stay armed: the connection is now waiting for
// the peer's own FIN (or close_linger_ms, enforced by do_tick).
inline bool sub_reactor::try_begin_write_shutdown(connection* c) noexcept {
    state_guard guard(c);
    if (c->sm.fin_sent() || c->fd < 0) return c->sm.fin_sent();
    // Never FIN over bytes still in wbuf: they would be lost, and the peer
    // would see a clean end to a truncated stream.
    if (!c->sm.wbuf_empty()) return false;
    // C2: TX slot must be empty as well as wbuf (never FIN over in-flight TX).
    if (t_tx_mode_ && (c->tx_slot_index >= 0 || c->tx_retiring)) return false;
    int r = 0;
    do {
        r = syscall_policy::shutdown(c->fd, SHUT_WR);
    } while (r < 0 && errno == EINTR);
    if (r < 0) return false;
    c->sm.on_fin_sent();
    // If D04 detached the fd from epoll (want==0), re-attach so peer FIN wakes
    // the reactor; epoll_ctl failure aborts the close via close_conn.
    if (c->epoll_detached)
        apply_interest(c, "epoll interest registration failed");
    return true;
}

// The peer has finished sending (recv returned 0). handle_read reaches this
// only once no complete frame is left unprocessed -- but "every request has
// run its handler" is NOT the same as "every reply is in wbuf": submit_send
// queues a task, so the answers produced by this very batch are still behind
// us in the queue, reserved in pending_bytes but not yet written. Tearing down
// here sends an orderly FIN over replies nobody ever sees (case E: 0 of 229432
// bytes).
//
// What happens next depends on what is still owed, in the order that keeps the
// FIN behind every byte:
//   1. wbuf holds bytes -- park, and drop io_read while parked: a FIN makes
//      the socket readable for the rest of its life, so with level-triggered
//      read interest still armed every epoll_wait returns at once and the
//      reactor busy-polls for the whole drain (measured: +35k FIN wakes in
//      250ms). handle_write resumes this once wbuf empties. A park that
//      cannot be registered is not a park -- the branch below ends the
//      connection instead, because the only thing a half-registered park can
//      do is spin.
//   2. wbuf empty but pending_bytes > 0 -- replies are queued behind this
//      batch. Defer exactly one queue round (close_round::peer_closed) so
//      they land in wbuf first; FIFO runs every task queued before this one
//      first. At most once: a producer racing the close must not hold the
//      connection open forever.
//   3. nothing outstanding  -- FIN (if we are closing) and tear down now.
//
// This is also the last chance to end the connection. Until it ran, an EOF with
// nothing else outstanding left the socket registered and idle: the read event
// had already fired, so nothing was going to fire again, and the connection sat
// in conns_ until do_tick's linger deadline reached it -- which aborts,
// because a deadline is all it can be sure of. Every half-close initiated by
// the peer paid for that with an RST it never earned (P0-5).
inline void sub_reactor::finish_peer_closed(connection* c) noexcept {
    state_guard guard(c);
    if (c->sm.closed() || c->tx_retiring) return;
    if (!c->sm.wbuf_empty()) {
        if (t_tx_mode_) {
            // Peer FIN first in T mode (C3): drain owed wbuf via async TX, keep
            // io_write disarmed while a TX slot is non-Idle so a parked peer
            // FIN never causes an LT write spin. CQE continuation re-enters
            // finish_peer_closed once wbuf and slot are both empty.
            if (c->fd < 0) return;
            if (c->tx_slot_index < 0) (void)t_drive_tx(c);
            if (c->sm.closed() || c->tx_retiring) return;
            if (c->tx_slot_index >= 0 || c->wbuf.empty()) {
                disarm_write(c);
                apply_interest(c, "epoll park registration failed");
                if (!c->wbuf.empty()) return;
                // wbuf empty: fall through to on_peer_fin below.
            } else {
                arm_write(c);
                apply_interest(c, "epoll park registration failed");
                return;
            }
        } else {
            // Parked with the write side still productive. Read interest is
            // dropped for the rest of the drain (see the header comment): the
            // only thing a read could deliver is the FIN we have already seen.
            // apply_interest derives that from the machine's read mode (eof),
            // and still recovers an ENOENT registration with ADD -- without
            // that recovery the socket goes silent and the drain never
            // resumes (measured: 3MB of 16MB, then nothing). A registration
            // the kernel will not accept ends the connection: io_read left
            // armed on a FIN'd socket is a read event on every epoll_wait,
            // each one re-running recv() -> 0 -> this same failing call
            // (measured: ~170k/s, one core, until the linger abort).
            if (c->fd >= 0) {
                c->sm.on_set_write(true);
                apply_interest(c, "epoll park registration failed");
                return;                // parked: handle_write resumes it
            }
            // fd < 0 means the descriptor is already detached, and the only
            // place that detaches it is teardown_closed() -- which enters
            // phase closed first, so the guard at the top of this function
            // has already returned. Reaching here would mean a second detach
            // path exists; the guard above is kept so that adding one cannot
            // turn into a blind epoll_ctl on fd -1.
            return;                    // parked close finishes in handle_write
        }
    }
    switch (c->sm.on_peer_fin()) {
      case close_action::defer_peer_closed: {
        const uint64_t id = c->id;
        if (enqueue(queue_task{finish_peer_closed_task{id}})) return;
        // The hand-off failed (queue full, or the reactor is going down): a
        // late FIN beats an answer nobody can wait for any longer.
        break;
      }
      case close_action::send_fin:
        // Still closing on our side and the peer declared itself done too: the
        // only thing left is the FIN. Anything a handler queued was drained
        // above or is still passing through the socket buffer, ahead of it.
        if (!try_begin_write_shutdown(c)) {
            teardown_closed(c, "peer closed", false); return;
        }
        break;
      case close_action::close_graceful:
        break;
      default:
        return;   // none: closed was already checked at the top
    }
    teardown_closed(c, "peer closed", true);
}

inline void sub_reactor::parse_frames(connection* c,
                                      int& frames_left) noexcept {
    uint8_t hdr[FRAME_HEADER_SIZE];
    // Closed is checked in the loop, not only by the callers. A message
    // handler runs application code between frames, and that code may call
    // send_to(); if its arm_write() fails, the connection is torn down before
    // this loop gets back to the header. Continuing would keep parsing and
    // dispatching frames on a connection the reactor has already retired.
    while (server_->is_running() && frames_left > 0 &&
           !c->sm.closed() &&
           c->rbuf.readable() >= FRAME_HEADER_SIZE) {
        // Read backpressure stops here, at a frame boundary with the header
        // still untouched, so the frame can be retried intact after resume. A
        // graceful close overrides it: close_input_bytes and close_linger_ms
        // are what bound input during a close. The machine's in_round flag
        // marks the narrow window where the close is serving that backlog;
        // without it the pause reapplies before the first frame and the drain
        // parks over exactly what it was asked to answer.
        // Cheap test first: almost every frame is below the mark, and the state
        // predicate (two generated accessors) is only worth asking past it.
        if (c->pending_bytes.load(std::memory_order_relaxed) >=
                server_->cfg_.resolved_read_high_watermark_bytes() &&
            c->sm.backpressure_applies()) {
            pause_read(c);
            return;
        }
        c->rbuf.peek(hdr, FRAME_HEADER_SIZE);
        // Deciding what the header means is decode_header()'s job. What is
        // left here is what a pure function cannot do: count the failure and
        // close this connection with the reason the peer can act on. The
        // check order and the unknown-type policy live in that function, so
        // there is one copy of them to test. A connection paused by read
        // backpressure still never reaches this point: no header, partial or
        // whole, is looked at until it resumes.
        const decoded_header h = decode_header(
            hdr, FRAME_HEADER_SIZE,
            server_->cfg_.allow_unknown_frame_types);
        const frame_type type = h.type;
        const uint32_t len = h.len;
        switch (h.status) {
            case header_status::bad_magic:
                server_->stats_ref().parse_errors.fetch_add(
                    1, std::memory_order_relaxed);
                close_conn(c, "bad magic", false); return;
            case header_status::unknown_type:
                // Kept apart from parse_errors: the stream was intact and
                // the peer's protocol was not, so the remedies differ.
                server_->stats_ref().unknown_frame_types.fetch_add(
                    1, std::memory_order_relaxed);
                close_conn(c, "unknown frame type", false); return;
            case header_status::frame_too_large:
                server_->stats_ref().parse_errors.fetch_add(
                    1, std::memory_order_relaxed);
                close_conn(c, "frame too large", false); return;
            case header_status::need_more:
                // Unreachable: the loop condition established that a whole
                // header is readable. Returning rather than falling through
                // keeps a future edit from acting on an unvalidated length.
                return;
            case header_status::ok:
                break;
        }
        // Partial frame, wait for more. Start the assembly deadline on the
        // first byte of this frame; later bytes do not refresh it, or a peer
        // could hold the connection forever by dribbling.
        if (c->rbuf.readable() < FRAME_HEADER_SIZE + len) {
            if (c->frame_started_at_ms == 0) c->frame_started_at_ms = now_ms();
            return;
        }

        // A PING has to reserve its PONG before the frame is committed. A
        // failed reservation then leaves the frame in rbuf to retry after
        // resume -- and a retried frame must not have been counted as
        // received. A closing connection reserves nothing: its PING is dropped
        // below, and reserving just to subtract again would be a window in
        // which a PONG could stop a FIN.
        bool pong_reserved = false;
        if (type == frame_type::PING && !c->sm.closing()) {
            const auto& pong = pong_frame();
            size_t pending = c->pending_bytes.load(std::memory_order_relaxed);
            while (pending <= server_->cfg_.max_pending_bytes &&
                   pong.size() <= server_->cfg_.max_pending_bytes - pending) {
                if (c->pending_bytes.compare_exchange_weak(
                        pending, pending + pong.size(),
                        std::memory_order_relaxed,
                        std::memory_order_relaxed)) {
                    pong_reserved = true;
                    break;
                }
            }
            // The loop-top high-mark check should have made this unreachable;
            // an explicit high mark equal to max_pending_bytes can leave a
            // window. Pause and retry the same frame instead of resetting a
            // peer whose only fault is reading slowly.
            //
            // A close's drain round is the exception. `closing` is still false
            // while drain_input_then_close() serves the backlog -- park_close()
            // sets it one step later -- so this branch is reachable inside that
            // window, and pausing there would strand the very round that exists
            // to answer the input. Fall through to the drop path below instead:
            // the close owns this frame, and a PING whose PONG cannot be
            // admitted under its own limit is owed nothing.
            if (!pong_reserved) {
                if (c->sm.backpressure_applies()) {
                    pause_read(c);
                    return;
                }
            } else if (c->wbuf.writable() < pong.size()) {
                // Unreachable by the pending<=max_pending<=wbuf_capacity
                // invariant; kept because the alternative to this branch is a
                // partial frame in the stream.
                c->pending_bytes.fetch_sub(
                    pong.size(), std::memory_order_relaxed);
                close_conn(c, "wbuf full on pong", false); return;
            }
        }

        c->rbuf.consume(FRAME_HEADER_SIZE);
        // This frame is complete; the next partial one starts a new deadline.
        c->frame_started_at_ms = 0;
        // No per-frame clock read here. last_recv_ms is set at accept and
        // stamped per recv() (handle_read), which is when bytes actually
        // arrive; re-stamping it while parsing only refreshes the idle
        // deadline with the age of data that already arrived. It also cost
        // 18% of this reactor's CPU:
        // clock_gettime showed up as a fifth of parse_frames in perf, because
        // at 20M frames/s it is one call per 64 bytes.
        ++frames_recv_local_;
        --frames_left;

        if (type == frame_type::PING) {
            if (!pong_reserved) {
                // Mid-close: the FIN is already (or about to be) behind
                // everything we owe the peer. Queueing a PONG after it would
                // either be sent past the FIN -- which the kernel refuses --
                // or silently lost. The peer is entitled to nothing more than
                // the reply it asked for.
                server_->stats_ref().frames_dropped_on_close.fetch_add(
                    1, std::memory_order_relaxed);
                c->rbuf.consume(len);
                continue;
            }
            const auto& pong = pong_frame();
            c->wbuf.write(pong.data(), pong.size());
            // frames_sent is likewise counted on leaving wbuf (see
            // submit_send). Idempotent move toward a target state; no
            // "was_empty" test either.
            arm_write(c);
            // close_conn only marks and unlists now and runs no callback on
            // this stack -- though a failed arm just above may already have
            // closed it.
            if (c->sm.closed()) return;
            c->rbuf.consume(len);
        } else if (type == frame_type::PONG) {
            c->rbuf.consume(len);
        } else {
            // DATA, or an unknown type the application opted into delivering
            // as DATA. The header check above rejected every other one, so no
            // further type test is needed here.
            auto& mh = server_->msg_handler_ref();
            if (!mh) {
                c->rbuf.consume(len);
                continue;
            }
            const uint8_t* payload = frame_scratch_.data();
            if (len > 0) {
                const auto s = c->rbuf.spans();
                if (s.n1 >= len) {
                    // Borrowed from rbuf; connection destruction stays deferred
                    // until this handler returns (see teardown_closed).
                    payload = s.p1;
                } else {
                    // The frame wraps the ring buffer's end and spans two
                    // segments; copy it into scratch so the handler receives
                    // one contiguous payload. frame_scratch_ is resized to
                    // MAX_FRAME_PAYLOAD in start().
                    if (len > frame_scratch_.size()) {
                        close_conn(c, "scratch too small", false); return;
                    }
                    c->rbuf.peek(frame_scratch_.data(), len);
                }
            }
            {
                detail::latency_sample sample(
                    server_->latency_histograms_enabled()
                        ? &server_->stats_ref().handler_duration_us
                        : nullptr);
                try {
                    mh(c->id, payload, len);
                } catch (...) {
                    // The open state handler absorbs the same contract
                    // violation (R8-2). If the connection remains open, the
                    // frame is consumed below; there is nothing to undo or
                    // count. Letting the exception cross noexcept
                    // parse_frames() would terminate every connection, not
                    // just the one whose message failed. The scoped sample
                    // still records the failed call.
                }
            }
            if (c->sm.closed()) return;
            c->rbuf.consume(len);
        }
    }

    // A header that has not arrived in full is also a frame in progress.
    // Nothing is stamped once the connection is closed: there is no assembly
    // deadline left to run on it.
    if (c->sm.closed()) return;
    if (c->rbuf.readable() > 0 &&
        c->rbuf.readable() < FRAME_HEADER_SIZE &&
        c->frame_started_at_ms == 0) {
        c->frame_started_at_ms = now_ms();
    }
}

// Single teardown path for "this fd must no longer be visible to this reactor".
// Registration failures used to roll back by hand, and missed pieces: one path
// closed the descriptor but left the epoll registration behind, so a recycled
// fd number could arrive with stale interest attached. Every abort/close path
// goes through here so those three steps can never drift apart again.
//
// graceful decides one thing only: whether the close asks for an RST. An
// orderly close relies on the FIN that the caller already sent via
// shutdown(SHUT_WR).
inline void sub_reactor::unregister_conn(connection* c,
                                         bool graceful) noexcept {
    state_guard guard(c);
    if (c->fd < 0) return;
    // A detached descriptor must not stay on the read continuation list. The
    // debug state axes treat that combination as fatal, and the only reason it
    // has not fired is that today's callers happen to unschedule first. Do it
    // here, where the descriptor is actually lost, so the guarantee belongs to
    // this function rather than to its callers.
    unschedule_read(c);
    // An abort asks for the reset explicitly instead of relying on whatever the
    // close() picks: SO_LINGER{1,0} drops the send buffer and sends RST. It is
    // set on abort only -- never on close normally, or every orderly close
    // would become a reset.
    if (!graceful) {
        struct linger lg{};
        lg.l_onoff  = 1;
        lg.l_linger = 0;
        setsockopt(c->fd, SOL_SOCKET, SO_LINGER, &lg, sizeof(lg));
    }
    io_.del(c->fd);
    ::close(c->fd);
    c->fd = -1;
    c->registered_events = 0;
    c->epoll_detached = false;
    c->epoll_hup_quiesced = false;
}

// A connection that was accepted and then refused by its own registration --
// the map insert threw, or on_connection_opened said no. unregister_conn()
// already took the descriptor and the epoll registration, and used to be the
// whole of the rollback: the conns_ entry survived it as a
// conn with fd == -1, not closed and not closing. do_tick then read it as idle
// and parked a graceful close whose try_begin_write_shutdown() cannot even
// start (fd < 0), so it died only when the linger expired -- idle_timeout_ms +
// close_linger_ms after it was already dead -- holding a map entry and an
// admission slot meanwhile.
//
// Not teardown_closed(): that counts closed (and aborted), and this connection
// was never accepted, so counting it here would put accepted and closed out of
// step for good. It is the same single-exit reasoning, though -- one function,
// so the two rollback paths cannot drift apart the way they did.
inline void sub_reactor::discard_rejected_conn(connection* c) noexcept {
    state_guard guard(c);
    unregister_conn(c);
    conns_.erase(c->id);
    server_->on_connection_closed(c->id);
    c->sm.on_rejected();
    // The task holds the last reference and would release the ticket on return
    // either way; releasing it here instead frees the admission slot now rather
    // than whenever the ghost was going to be reaped.
    c->admission.reset();
}

// pending_bytes is reserved when a frame is admitted and released wherever that
// frame stops being owed: written to the kernel (drain_wbuf_to_socket), dropped
// whole (capacity reject, closing connection, refused PONG), or rolled back
// because the submission failed. The bytes still sitting in wbuf are the case
// handled here: the connection is going away, so they will never be sent, and
// the reservation must be subtracted or it leaks for the lifetime of the
// connection -- and any watermark built on it stays permanently inflated.
//
// Bytes still reserved by queued-but-unwritten send tasks are NOT handled here:
// the send task itself releases them when it runs against a closed connection,
// so this function must never try to guess at them (it would double-count).
inline void sub_reactor::discard_pending_output(connection* c) noexcept {
    const size_t remaining = c->wbuf.readable();
    if (remaining == 0) return;
    c->wbuf.clear();
    // The in-flight frame boundary dies with the buffer.
    c->send_frame_remain = 0;
    c->pending_bytes.fetch_sub(remaining, std::memory_order_relaxed);
    server_->stats_ref().bytes_dropped.fetch_add(
        remaining, std::memory_order_relaxed);
}

// Close is split in two on purpose. close_conn() only does the work that is
// safe to do inside a handler stack frame: unlist, detach the descriptor, drop
// both maps' references, bump counters. It never destroys the connection (the
// caller holds a shared_ptr) and never invokes user callbacks. A graceful close
// is not even that much: it parks the connection and may not unlist it for a
// while.
//
// USER CALLBACKS ARE DEFERRED. conn_state_handler(false) / close_handler may
// call stop() (allowed) or release the last external owner of
// multi_reactor_server; if they ran here, the stack frame would resume on a
// destructed object -- this reactor in particular, since cleanup()/stop()
// continue running from close_conn.
// flush_close_callbacks() drains them from a frame that owns no reference to
// the closed connection, after the caller's keep_alive is gone.
//
// Two ways out of a connection, and the difference is visible on the wire:
//   close_conn(..., graceful=true)  -- default. Called when the peer, the
//       application or the server asked to end an otherwise healthy connection.
//       Everything owed to the peer is delivered first: see park_close().
//   close_conn(..., graceful=false) -- abort. Pending output is dropped and
//       SO_LINGER{on,0} asks the kernel for an RST, so the peer cannot
//       mistake a half-processed stream for a complete one.
inline void sub_reactor::close_conn(connection* c, const char* reason,
                                  bool graceful) noexcept {
    // A graceful close of a live connection is parked; one that has already
    // sent its FIN (or is aborted) is torn down right here.
    if (graceful && !c->sm.fin_sent()) {
        park_close(c, reason); return;
    }
    teardown_closed(c, reason, graceful);
}

// Why the close cannot simply be "write what is queued, then close":
//   1. wbuf lives in user space. shutdown() takes effect immediately and closes
//      the kernel's send direction, so anything still in wbuf when it is called
//      is lost for good.
//   2. close() on a socket whose peer data is unread sends RST and discards the
//      queued output. The peer's last request is often still unread here.
// So: drain wbuf into the kernel first, then shutdown(SHUT_WR); the kernel
// keeps delivering what it already accepted, in order, before the FIN. The
// socket is closed only after the peer's FIN arrives (do_tick bounds the
// wait).
//
// A graceful close while the connection is still alive on the wire. Until the
// peer has seen both everything we owed it and our FIN the connection is marked
// `closing`, so no further submissions are accepted -- but the reply queued
// just before the close still is (see submit_send).
//
// Idempotent: a second close request (or an idle-timeout sweep firing while the
// first FIN is still in flight) must not restart the drain or skip it.
inline void sub_reactor::park_close(connection* c,
                                    const char* reason) noexcept {
    state_guard guard(c);
    const close_step step = c->sm.on_graceful(now_ms());
    if (step.action == close_action::none) return;
    // A close overrides read backpressure. The FIN exchange needs read
    // interest to see the peer's FIN even when this connection was paused;
    // close_linger_ms bounds how long that wait may last. The machine has
    // already left the paused state (closing and paused do not coexist); this
    // is the reactor applying it.
    apply_resume(c, step.resume);
    // The resume can end the connection (an epoll_ctl failure aborts it).
    if (c->sm.closed() || c->tx_retiring) return;
    if (t_tx_mode_) {
        // T mode (S05/C3): drain owed wbuf via async TX, never sync sendmsg.
        // While a TX slot is non-Idle keep io_write disarmed (CQ completion
        // resumes the FIN tail); once wbuf and slot are both empty send FIN.
        if (c->tx_slot_index < 0 && c->wbuf.empty()) {
            disarm_write(c);
            if (!try_begin_write_shutdown(c)) {
                teardown_closed(c, "shutdown failed", false);
                return;
            }
            if (c->sm.peer_closed()) finish_peer_closed(c);
            return;
        }
        (void)t_drive_tx(c);
        if (!c->sm.closed() && !c->tx_retiring)
            apply_interest(c, "epoll interest registration failed");
        return;
    }
    // Hand over what is already queued; whatever does not fit in the socket
    // buffer stays in wbuf and is finished by handle_write (io_write armed).
    const drain_outcome r = drain_wbuf_to_socket(c);
    switch (conn_sm::on_drain_result(r)) {
      case close_action::close_abort:
        // Once the socket refuses writes for good there is no graceful close
        // left to honour -- nothing owed can leave, so no FIN can honestly
        // follow it. Waiting would change nothing except which deadline does
        // this same abort later.
        teardown_closed(c, reason, false); return;
      case close_action::none:
        arm_write(c); return;   // stalled: wbuf non-empty, io_write resumes
      case close_action::drain_complete:
        break;   // wbuf empty, FIN goes out below
      default:
        break;   // unreachable: on_drain_result returns only the three above
    }
    // wbuf empty: either every byte is in the socket buffer, or sendmsg stopped
    // exactly on the budget boundary. In both cases nothing more can be queued
    // (`closing` refuses submissions), so this is where the FIN goes out.
    if (!try_begin_write_shutdown(c)) {
        teardown_closed(c, "shutdown failed", false);
        return;
    }
    // The peer's FIN may already have been consumed while wbuf was draining;
    // no further epoll event will wake this connection to finish the close.
    if (c->sm.peer_closed()) finish_peer_closed(c);
}

// Shared close read-round accounting (see drain_input_then_close): the net
// bytes served from the rbuf snapshot and the bytes this round read, charged
// only when the round made progress so a stalled half-frame cannot extend it.
inline int64_t sub_reactor::settle_close_round_debt(connection* c,
                                                    size_t queued_before,
                                                    int served) noexcept {
    if (served <= 0) return 0;
    const int64_t dealt = static_cast<int64_t>(queued_before)
                        + static_cast<int64_t>(c->drain_read_bytes)
                        - static_cast<int64_t>(c->rbuf.readable());
    c->drain_read_bytes = 0;
    return dealt;
}

// close_connection() asked to hang up while the peer's request may still be
// unread in the socket buffer. Those bytes arrived before this close did, so
// answers to them are part of what "graceful" promises the peer: read and serve
// them, then FIN.
//
// Skipping this still parses every frame and still runs the handler, so the
// application believes it answered -- then submit_send refuses the replies
// because `closing` is set, counts them into bytes_dropped, and the peer
// receives an orderly FIN over requests nobody ever answered. Nothing says so
// out loud: frames_recv goes up, the handler ran, and only the byte count hints
// that a request was taken in and served nothing.
//
// The FIN cannot go out from this frame even though the drain just finished.
// Those replies are queued as tasks, behind this one, so wbuf reads empty here
// and park_close would half-close ahead of them. Resuming one queue round later
// is what puts the answers in front of the FIN. It resumes at most once: a peer
// that keeps sending would otherwise hold the close open with more input.
//
// "served" is not "the backlog is done". handle_read stops at k_frame_budget
// frames or k_read_budget bytes per call and reschedules itself for the rest,
// so a peer that sent more than one budget's worth has input left in rbuf when
// this returns -- and parking now sets `closing`, which makes submit_send
// refuse every reply those frames produce. The peer's requests were taken in,
// handled, and answered into nothing: the exact failure this function exists to
// prevent, reached through the read budget instead of through queue ordering
// (measured: 600-frame burst -> 512 answered, 88 dropped; 1200 -> 512
// answered).
//
// So when input is still buffered this comes back for another round instead of
// parking. The rounds are bounded by close_input_bytes, measured once, from
// what was already buffered when the close was asked for: fresh arrivals do not
// extend it, so a peer that keeps sending cannot hold the close open.
//
// WHAT THE BUDGET DOES NOT COVER. Requests still in the kernel receive buffer
// when the close was requested are not counted -- close_input_bytes is rbuf
// occupancy, and at that moment the kernel's copy is invisible. The drain does
// resume reads, and `conn_state::in_round()` exempts this round from the output
// watermark, so it pulls up to one read budget (64 KiB / 256 frames) of them
// into service while `closing` is still false. The connection's ordinary read
// continuation may serve more before the park lands. Once the park sets
// `closing`, the watermark no longer applies: further input is still parsed and
// handed to the handler, with the peer's FIN or close_linger_ms as the only
// bound. Neither the drain round nor the continuation is a promise. Measured
// (verify/evidence/probe_close_while_paused.cpp): a
// read-paused connection with 4000 requests sitting in the kernel answered 256
// of them -- one round -- and then FIN. All 4000 were parsed and handed to the
// handler; the replies past the prefix were refused once `closing` was set, and
// the peer received an orderly FIN over them. frames_recv said 4000, the wire
// said 256, and only the wire is what the peer can rely on.
//
// Widest gap: a connection that was read-paused. The pause exists precisely to
// leave bytes in the kernel, so at close time most of the backlog is the part
// that is not counted -- and the close lifts the pause only to spend its own
// round on it.
//
// That is the deliberate bound. Counting the kernel buffer would mean
// FIONREAD on every close; draining it would make the close wait on a pipe the
// peer controls, with close_linger_ms as the only deadline left. Either turns a
// local decision ("we are done with this peer") into a remote one, which is the
// behaviour the budget exists to prevent.
inline void sub_reactor::drain_input_then_close(connection* c) noexcept {
    state_guard guard(c);
    if (c->tx_retiring) return;
    const close_step step = c->sm.on_request(now_ms());
    if (step.action == close_action::none) return;
    // A close overrides read backpressure: the budget below (measured from
    // what was already buffered) bounds how much this may serve, and the peer
    // is owed answers to the requests it sent before the close. The machine
    // has already left the paused state; this is the reactor applying it.
    apply_resume(c, step.resume);
    // The resume can end the connection OR enter tx_retiring (an epoll_ctl
    // failure on a connection with an active slot). Serving a backlog on a
    // retiring connection would hand its frames to the application after
    // retirement began (ADR 0004 C4). Finalization runs via retire list.
    if (c->sm.closed() || c->tx_retiring) return;

    if (h_rx_mode_) {
        if (c->rx_fold_active) {
            // Folded close round already awaiting its one in-flight RX CQE:
            // merge repeated close without re-measuring or new round (I8).
            return;
        }
        undefer_rx_conn(c);
        c->drain_read_bytes = 0;
        const size_t queued_before = c->rbuf.readable();
        if (c->rx_slot_index < 0) h_close_round_no_slot(c, queued_before);
        else h_close_round_fold_slot(c, queued_before);
        return;
    }

    e_close_round_drain(c);
}

inline void sub_reactor::h_close_round_no_slot(connection* c,
                                              size_t queued_before) noexcept {
    // Case A: no async RX in flight -> C1 non-blocking sync read on the old
    // path (rx_slot_index verified -1 so I1 holds).
    c->sm.on_round_begin();
    const int served = handle_read(c);
    c->sm.on_round_end();
    if (!c->sm.closed() && !c->tx_retiring && !c->wbuf.empty())
        (void)t_drive_tx(c);
    flush_tx_submit();
    if (c->sm.closed() || c->sm.fin_sent() || c->tx_retiring) {
        if (c->tx_retiring && !c->sm.closed()) maybe_finalize_tx_retire(c);
        return;
    }
    const int64_t dealt = settle_close_round_debt(c, queued_before, served);
    finish_close_round_tail(c, served, dealt);
    flush_tx_submit();
}

inline void sub_reactor::h_close_round_fold_slot(
        connection* c, size_t queued_before) noexcept {
    // Case B: fold ONLY the existing in-flight RX into this close round.
    // Fragment 1 is synchronous; in_round never spans the CQE wait.
    c->sm.on_round_begin();
    int bytes_left = 65536;
    int frames_left = 256;
    if (!c->sm.read_paused() && !c->tx_retiring)
        (void)settle_rx_buffered(c, frames_left, bytes_left);
    const int served_so_far = 256 - frames_left;
    c->rx_fold_frames_left = frames_left;
    c->rx_fold_bytes_left = bytes_left;
    c->sm.on_round_end();
    if (c->sm.closed() || c->sm.fin_sent() || c->tx_retiring) {
        if (c->tx_retiring && !c->sm.closed()) maybe_finalize_tx_retire(c);
        return;
    }
    if (!c->wbuf.empty()) (void)t_drive_tx(c);
    flush_tx_submit();
    if (c->tx_retiring) {
        maybe_finalize_tx_retire(c);
        return;
    }
    if (c->rx_slot_index < 0) {
        h_finish_close_round(c, queued_before, served_so_far);
        return;
    }
    c->rx_fold_active = true;
    c->rx_fold_queued_before = queued_before;
    c->rx_fold_served_base = served_so_far;
}

inline void sub_reactor::e_close_round_drain(connection* c) noexcept {
    c->drain_read_bytes = 0;
    const size_t queued_before = c->rbuf.readable();
    // The close's own budget bounds this round, not the output high mark: a
    // connection that was paused before the close must still serve what it
    // already buffered, or parking would FIN over those requests. Handlers
    // run with `closing` still false, so their replies are accepted (or
    // refused as overloaded by send_to, which is a counted answer rather
    // than a teardown).
    c->sm.on_round_begin();
    const int served = handle_read(c);
    c->sm.on_round_end();
    // handle_read has its own exits: the peer's FIN may have arrived in the
    // same read, the socket may have errored, or handle_read/its callbacks
    // entered T retirement. Either way this request has nothing left to do.
    if (c->sm.closed() || c->tx_retiring || c->sm.fin_sent()) return;

    // Charged in bytes, and for every byte the call handed out -- including the
    // ones that arrived during it. Charging `served * FRAME_HEADER_SIZE` made
    // this a frame counter that every frame paid the same flat eight bytes for
    // whatever it carried, so the credit was really "backlog / 8 frames", each
    // of which may be MAX_FRAME_PAYLOAD wide: a read buffer holding 1.7 KiB let
    // a peer that kept talking be served 13.7 MiB and 210 frames after the
    // application had asked to hang up. Nothing bounded it either -- the close
    // had not parked, so no linger deadline existed yet, and every arrival
    // refreshed the idle clock.
    //
    // Charging net of what is still buffered is not enough either: a peer that
    // keeps the pipe full has its bytes consumed by the same read that fetched
    // them, so "what is left in rbuf" barely moves however much it sends. Bytes
    // served = what was buffered, plus what this call read, minus what is still
    // there, and that is FIFO: the backlog is charged off the head first, and
    // everything the peer adds afterwards is charged against whatever is left
    // of it. What survives past that is at most one read budget of the newest
    // input, bounded by k_read_budget and independent of how much the peer
    // sends.
    const int64_t dealt = settle_close_round_debt(c, queued_before, served);
    finish_close_round_tail(c, served, dealt);
}

inline void sub_reactor::h_finish_close_round(connection* c,
                                              size_t queued_before,
                                              int served) noexcept {
    const int64_t dealt = settle_close_round_debt(c, queued_before, served);
    finish_close_round_tail(c, served, dealt);
}

inline void sub_reactor::finish_close_round_tail(connection* c, int served,
                                                 int64_t dealt) noexcept {
    // The decisions below live in conn_sm::on_input_drained. The
    // defer_drain_input and defer_park cases are the two "answers are queued
    // behind this batch" branches; none is the peer_closed round already
    // being owned. Progress is required (served > 0) so a peer that stops
    // mid-frame cannot hold the close open on a half a frame. Case F's "11 of
    // 22 bytes" is the defer_park case: parking early would set `closing`,
    // submit_send refuses the reply, and the peer gets an orderly FIN over a
    // request we took in, handled, and answered into nothing.
    close_action a = c->sm.on_input_drained(served, dealt);
    if (a == close_action::defer_drain_input) {
        const uint64_t id = c->id;
        if (enqueue(queue_task{drain_input_task{id}})) return;
        // The hand-off failed: park below rather than keeping it pending.
        a = c->sm.on_input_defer_failed();
    }
    if (a == close_action::defer_park) {
        const uint64_t id = c->id;
        if (enqueue(queue_task{park_close_task{id}})) return;
        // The hand-off failed: park here rather than keeping it forever.
    } else if (a != close_action::drain_wbuf) {
        return;   // none: peer_closed round owns it, or already done
    }
    // Nothing came of the hand-off -- queue full, or the reactor is going down.
    // A late close beats an answer nobody would wait for, so honour it here.
    park_close(c, "requested");
}

// Unlist -> detach descriptor -> account -> queue deferred callbacks. Shared by
// the graceful and abort exits so the two can never disagree on counters.
// parse_frames may lend c->rbuf to a handler. Event dispatch must retain its
// keep_alive until handle_read returns, and flush_close_callbacks() must stay
// off the handler stack: those are payload-lifetime requirements.
// `graceful=false` closes with SO_LINGER{on,0}: an explicit RST instead of the
// FIN default, so a peer is never handed a truncated stream that looks
// complete.
inline void sub_reactor::teardown_closed(connection* c, const char* reason,
                                       bool graceful) noexcept {
    if (t_tx_mode_ && !c->sm.closed()) {
        if (c->tx_retiring) return;
        if (c->tx_slot_index >= 0 || c->rx_slot_index >= 0) {
            // Retire barrier (C4): defer fd close, wbuf discard and close
            // transition until target and cancel CQEs have all settled.
            enter_tx_retire(c, reason, graceful);
            return;
        }
    }
    teardown_closed_final(c, reason, graceful);
}

inline void sub_reactor::teardown_closed_final(connection* c,
                                               const char* reason,
                                               bool graceful) noexcept {
    state_guard guard(c);
    if (!c->sm.on_closed()) return;
    // reason is not stored on the connection: it is forwarded straight into the
    // deferred callback below, which copies it. Keeping it here too buys
    // nothing and lasts exactly as long as the caller's string does -- a trap
    // for the next person to add a reader after the teardown has returned.
    unschedule_read(c);
    undefer_rx_conn(c);
    c->rx_fold_active = false;
    // Anything still in wbuf will never be sent. Reconcile the byte reservation
    // with the buffer that backs it, or pending_bytes never drains for this
    // connection and any watermark derived from it leaks. Accounted before the
    // close so a close callback reading stats sees it.
    discard_pending_output(c);

    std::shared_ptr<connection> keep_alive = conns_.take(c->id);
    // backend del + close + fd = -1
    unregister_conn(c, graceful);

    server_->stats_ref().closed.fetch_add(1, std::memory_order_relaxed);
    if (!graceful)
        server_->stats_ref().aborted.fetch_add(
            1, std::memory_order_relaxed);
    server_->on_connection_closed(c->id);
    c->admission.reset();

    // Queue the deferred notification: one entry, one insertion.
    //
    // This used to be four push_backs into four parallel vectors, and every
    // function on that path is noexcept -- teardown_closed, close_conn, and
    // everything that calls them. A bad_alloc on the second one left the
    // first behind, so the next batch fed a callback the id of one connection
    // with the peer string of another, and the exception itself terminated
    // the process. On the close path, which is the one that gets walked when
    // memory is tight.
    //
    // One object cannot be half-inserted. The catch is not about making the
    // notification succeed -- the connection is already torn down and gone by
    // here -- it is about not turning an allocation failure into a crash, and
    // about the loss being countable rather than silent.
    try {
        closed_conn entry;
        entry.conn   = std::move(keep_alive);
        entry.id     = c->id;
        entry.peer   = c->peer;
        entry.reason = reason;
        pending_closes_.push_back(std::move(entry));
    } catch (...) {
        server_->stats_ref().close_callbacks_dropped.fetch_add(1,
            std::memory_order_relaxed);
    }
}

// Release our reference before running the callbacks: after this the connection
// may be fully destroyed, which is exactly the state a deferred callback
// expects.
// Takes a mutable reference on purpose: reset() cannot be called through const,
// and the caller's slot must be emptied rather than merely read.
inline void sub_reactor::finish_close(std::shared_ptr<connection>& c) noexcept {
    c.reset();
}

// Runs the deferred conn_state_handler(false) / close_handler pairs. The batch
// is swapped out first, so a callback that closes more connections (or enqueues
// work) lands in a fresh batch instead of invalidating this loop.
inline void sub_reactor::flush_close_callbacks() noexcept {
    if (pending_closes_.empty()) return;
    close_batch_.clear();
    close_batch_.swap(pending_closes_);

    for (auto& e : close_batch_) {
        finish_close(e.conn);              // connection may die here
        auto& sh = server_->state_handler_ref();
        // Each callback is contained separately: a throw from the state
        // handler must not suppress the close notification, and either one is
        // an application bug rather than a reason to terminate a server that
        // has already torn the connection down.
        if (sh) {
            try {
                sh(e.id, e.peer, false);
            } catch (...) {
                server_->stats_ref().callback_exceptions.fetch_add(
                    1, std::memory_order_relaxed);
            }
        }
        if (server_->close_handler_) {
            try {
                server_->close_handler_(e.id, e.peer,
                                        e.reason ? e.reason : "");
            } catch (...) {
                server_->stats_ref().callback_exceptions.fetch_add(
                    1, std::memory_order_relaxed);
            }
        }
    }
    close_batch_.clear();
}

inline void sub_reactor::schedule_read(connection* c) noexcept {
    // A paused connection must not enter the continuation list: the loop runs
    // continuations with a zero epoll timeout, so a paused entry would turn
    // every iteration into a spin that handle_read immediately declines.
    if (c->sm.read_paused() || c->read_pending) return;
    c->read_pending = true;
    c->read_prev = read_tail_;
    if (read_tail_) read_tail_->read_next = c;
    else read_head_ = c;
    read_tail_ = c;
}

inline void sub_reactor::unschedule_read(connection* c) noexcept {
    if (!c->read_pending) return;
    if (c->read_prev) c->read_prev->read_next = c->read_next;
    else read_head_ = c->read_next;
    if (c->read_next) c->read_next->read_prev = c->read_prev;
    else read_tail_ = c->read_prev;
    c->read_prev = c->read_next = nullptr;
    c->read_pending = false;
}

// One slice of the deadline sweep.
//
// The sweep used to visit every connection in one pass, on the reactor thread,
// every tick_ms. It costs about 0.3 us per connection (each is its own heap
// object, so it is cache-miss bound): 2.5 ms with 9,000 connections, measured.
// Every request that arrived during it waited for it, which is what made the
// p99 of a server with many idle connections ~30x worse than the same server
// with none, while the median did not move.
//
// The rule is unchanged -- every connection is classified by classify_sweep
// exactly as before -- only the work is divided: sweep_cursor starts a cycle
// every tick_ms and walks the populated buckets in slices of at least
// k_slice connections (raised, up to k_slice_max, when the tick has too few
// 1 ms slots to space that many slices; a cap-bound cycle keeps the planned
// slice count and shares the millisecond slots, a bounded group per ms),
// spaced across the period. A bit per
// bucket is maintained on insert and erase, so a table pre-sized for
// max_connections far above the live count does not cost a cycle proportional
// to its bucket array; without the index the walk falls back to scanning
// k_scan_buckets at a time. When the reactor keeps
// up with its event batches, every connection is visited once per tick_ms and
// a deadline fires within one tick of its due time. When it does not -- a long
// handler batch, or more simultaneous expiries than the catch-up budget can
// absorb -- a cycle spans several ticks and deadlines can be correspondingly
// late: the sweep bounds the work done per loop iteration, not the lateness.
// The walk resumes by bucket index, so no iterator outlives a slice; the
// connections that act are collected and acted on at the end of the slice, as
// before, so nothing is erased under the walk. A server with few connections
// has one slice per cycle: the old behavior exactly.
//
// A rehash would renumber the buckets under a cycle in progress; the map is
// reserved at start so that does not happen in practice, and if it does the
// cycle simply begins again.
inline void sub_reactor::do_tick() noexcept {
    try {
        do_tick_impl();
    } catch (...) {
        // Allocation failure while collecting this slice: drop the slice and
        // leave the cursor where it is; the next tick retries it. A tick must
        // never terminate the process.
    }
}

inline void sub_reactor::do_tick_impl() {
    const int64_t now = now_ms();

    detail::sweep_ctx ctx{};
    ctx.now           = now;
    ctx.cutoff        = ctx.now - server_->idle_timeout_ms();
    ctx.linger        = server_->close_linger_ms();
    ctx.frame_timeout = server_->cfg_.resolved_frame_assembly_timeout_ms();
    ctx.low_watermark = server_->cfg_.resolved_read_low_watermark_bytes();
    using connection_ptr = std::shared_ptr<connection>;
    std::vector<connection_ptr> wanted;     // close_wanted refused queue
    std::vector<connection_ptr> resumable;  // paused, backlog below low
    std::vector<connection_ptr> idle;       // graceful: may still owe bytes
    std::vector<connection_ptr> expired;    // past its deadline: forced
    std::vector<connection_ptr> stalled;    // frame never completed
    size_t visited = 0;
    sweep_.advance(now, [&](const connection_ptr& cp)
        __attribute__((always_inline)) {
        ++visited;
        connection* c = cp.get();
        if (c->tx_retiring) return;   // already retiring: never re-close (I8)
        const bool claimed = c->sm.close_wanted_pending();
        const detail::sweep_action action =
            detail::classify_sweep(*c, ctx, claimed);
        switch (action) {
            case detail::sweep_action::wanted:
                wanted.push_back(cp);
                if (claimed) (void)c->sm.take_close_wanted();
                break;
            case detail::sweep_action::expired:
                expired.push_back(cp);
                break;
            case detail::sweep_action::resumable:
                resumable.push_back(cp);
                break;
            case detail::sweep_action::idle:
                idle.push_back(cp);
                server_->stats_ref().idle_timeouts.fetch_add(
                    1, std::memory_order_relaxed);
                break;
            case detail::sweep_action::stalled:
                stalled.push_back(cp);
                server_->stats_ref().frame_assembly_timeouts.fetch_add(
                    1, std::memory_order_relaxed);
                break;
            case detail::sweep_action::none: break;
        }
        if (action != detail::sweep_action::wanted && claimed)
            (void)c->sm.take_close_wanted();
    });
    {
        server_stats& st = server_->stats_ref();
        st.sweep_slices.fetch_add(1, std::memory_order_relaxed);
        uint64_t seen = st.sweep_slice_max.load(std::memory_order_relaxed);
        while (visited > seen &&
               !st.sweep_slice_max.compare_exchange_weak(
                   seen, visited, std::memory_order_relaxed)) {}
    }
    for (auto& c : wanted)    drain_input_then_close(c.get());
    for (auto& c : resumable) resume_read(c.get());
    for (auto& c : idle)    close_conn(c.get(), "idle timeout");
    for (auto& c : expired)
        close_conn(c.get(), "close linger expired", false);
    for (auto& c : stalled)
        close_conn(c.get(), "frame assembly timeout", false);
}

inline void sub_reactor::publish_stats() noexcept {
    server_stats& stats = server_->stats_ref();
    if (frames_recv_local_ != 0) {
        stats.frames_recv.fetch_add(
            frames_recv_local_, std::memory_order_relaxed);
        if (slot_)
            slot_->frames_recv.fetch_add(
                frames_recv_local_, std::memory_order_relaxed);
        frames_recv_local_ = 0;
    }
    if (frames_sent_local_ != 0) {
        stats.frames_sent.fetch_add(
            frames_sent_local_, std::memory_order_relaxed);
        if (slot_)
            slot_->frames_sent.fetch_add(
                frames_sent_local_, std::memory_order_relaxed);
        frames_sent_local_ = 0;
    }
    if (bytes_recv_local_ != 0) {
        stats.bytes_recv.fetch_add(
            bytes_recv_local_, std::memory_order_relaxed);
        if (slot_)
            slot_->bytes_recv.fetch_add(
                bytes_recv_local_, std::memory_order_relaxed);
        bytes_recv_local_ = 0;
    }
    if (bytes_sent_local_ != 0) {
        stats.bytes_sent.fetch_add(
            bytes_sent_local_, std::memory_order_relaxed);
        if (slot_)
            slot_->bytes_sent.fetch_add(
                bytes_sent_local_, std::memory_order_relaxed);
        bytes_sent_local_ = 0;
    }
    if (slot_) {
        slot_->connections.store(conns_.size(), std::memory_order_relaxed);
        slot_->pool_free_rbuf.store(
            rbuf_pool_.free_count(), std::memory_order_relaxed);
        slot_->pool_free_wbuf.store(
            wbuf_pool_.free_count(), std::memory_order_relaxed);
    }
}

inline void sub_reactor::dispatch_h_event(connection* c,
                                          uint32_t ev) noexcept {
    // HUP on unsubscribed/masked io_read is not a fault: while an RX is in
    // flight, CQ eventfd is the waker. With no RX in flight, prefer one RECV
    // to read buffered data/EOF. If HUP arrives while an RX slot is active,
    // detach fd from epoll so level-triggered EPOLLHUP (reported regardless of
    // events mask) cannot busy-spin epoll_wait before the CQE settles.
    if (c->rx_slot_index >= 0) {
        if (ev & io_write) handle_write(c);
        if (!c->sm.closed() && !c->tx_retiring && (ev & io_hangup) &&
            !c->epoll_hup_quiesced) {
            c->epoll_hup_quiesced = true;
            apply_interest(c, "epoll hup quiesce failed");
        }
        return;
    }
    if (ev & io_read || ev & io_hangup) {
        serve_readable(c);
        if (c->sm.closed()) return;
    }
    if (ev & io_write) handle_write(c);
}

inline void sub_reactor::loop() noexcept {
    current_ = this;
    multi_reactor_server::callback_scope callbacks(server_);
    try {
        std::array<io_event, 1024> events{};
        const int tick_ms = server_->tick_ms();
        sweep_.begin(now_ms());

        // G3 pre-check runs on this owner thread BEFORE listening and before
        // entering the business loop. If barrier decides abort (or stop was
        // requested), retire the ring cleanly and exit without failing the
        // server (start()/rollback_start() owns the verdict and cleanup).
        if (server_->ring_barrier_active_.load(std::memory_order_acquire)) {
            const bool go = run_ring_precheck_and_barrier();
            if (!go) {
                teardown_ring();
                {
                    std::lock_guard<std::mutex> lk(pending_mutex_);
                    running_.store(false, std::memory_order_release);
                }
                cleanup();
                current_ = nullptr;
                return;
            }
            h_rx_mode_ = server_->cfg_.io_uring_rx &&
                         ring_handle_ != nullptr && rx_slot_cap_ > 0;
            t_tx_mode_ = (server_->cfg_.io_uring_tx || h_rx_mode_) &&
                         ring_handle_ != nullptr && tx_slot_cap_ > 0;
            sweep_.begin(now_ms());
        }

        while (running_.load(std::memory_order_acquire) &&
               server_->is_running()) {
            // Progress is a completed loop iteration. Stamped at the top so
            // every path through the body, including an EINTR continue, counts;
            // a handler that blocks stops the stamp advancing.
            if (slot_)
                slot_->last_progress_ms.store(
                    now_ms(), std::memory_order_relaxed);
            // Load first and exchange only when it is set: one reactor wins
            // the exchange and throws, so injection produces exactly one
            // quarantine rather than every reactor scheduled in the same
            // window.
            if (server_->fail_worker_for_test_.load(
                    std::memory_order_relaxed) &&
                server_->fail_worker_for_test_.exchange(
                    false, std::memory_order_relaxed)) {
                throw 1;
            }
            // The indexed form targets one reactor deterministically; the
            // exchange resets it so the injection is one-shot.
            const int who = server_->fail_worker_reactor_for_test_.load(
                std::memory_order_relaxed);
            if (who == idx_ &&
                server_->fail_worker_reactor_for_test_.exchange(
                    -1, std::memory_order_relaxed) == idx_) {
                throw 1;
            }
            if (t_tx_mode_) {
                // Bounded T pump before parking: push pending SQ enters, drain
                // runnable CQ budget, advance slot-cap deferrals and retire.
                flush_tx_submit();
                if (cq_runnable_) handle_ring_cq_event();
                if (tx_deferred_head_ != nullptr) {
                    const int64_t tn = now_ms();
                    if (tn >= tx_defer_next_retry_ms) {
                        drive_deferred_tx(32);
                        tx_defer_next_retry_ms = now_ms() + 20;
                    }
                }
                if (h_rx_mode_ && rx_deferred_head_ != nullptr) {
                    const int64_t rn = now_ms();
                    if (rn >= rx_defer_next_retry_ms) {
                        drive_deferred_rx(32);
                        rx_defer_next_retry_ms = now_ms() + 20;
                    }
                } else if (h_rx_mode_) {
                    rx_defer_next_retry_ms = 0;
                }
                process_tx_retirements();
                flush_tx_stats();
                flush_rx_stats();
                if (!running_.load(std::memory_order_acquire) ||
                    !server_->is_running())
                    break;
            }
            // Only visit queued continuations. A fixed batch bounds work even
            // when a busy connection immediately schedules itself again.
            for (size_t budget = 0; read_head_ && budget < 64; ++budget) {
                auto it = conns_.find(read_head_->id);
                if (it == conns_.end()) {
                    unschedule_read(read_head_); continue;
                }
                auto c = it->second;
                serve_readable(c.get());
            }
            flush_close_callbacks();
            publish_stats();
            // Sleep until the next sweep slice is due, at most tick_ms; with a
            // slice overdue there is nothing to wait for.
            const int64_t until_slice = sweep_.next_due_ms() - now_ms();
            const bool t_pending = t_tx_mode_ &&
                                   (unsub_count_ > 0 || tx_retire_actionable_);
            int64_t wait_cap = tick_ms;
            if (t_tx_mode_ && tx_deferred_head_ != nullptr)
                wait_cap = std::min<int64_t>(wait_cap, 20);
            if (h_rx_mode_ && rx_deferred_head_ != nullptr)
                wait_cap = std::min<int64_t>(wait_cap, 20);
            const int wait_ms = (read_head_ || cq_runnable_ || t_pending) ? 0
                : static_cast<int>(std::min<int64_t>(
                      std::max<int64_t>(until_slice, 0), wait_cap));
            const bool measure_lag = server_->latency_histograms_enabled();
            std::chrono::steady_clock::time_point wait_start{};
            if (measure_lag) {
                wait_start = std::chrono::steady_clock::now();
            }
            int n;
            int epoll_errno = 0;
            {
                detail::latency_sample lag(
                    measure_lag ? &server_->stats_ref().loop_lag_us : nullptr,
                    wait_start, static_cast<uint64_t>(wait_ms) * 1000);
                n = io_.wait(events.data(),
                             static_cast<int>(events.size()), wait_ms);
                // Capture errno before leaving the block. The sample is
                // dismissed on an error, so its destructor does not read the
                // clock today, but the EINTR test should not depend on that.
                epoll_errno = errno;
                // Only a timer expiry is a loop-lag sample; event-driven and
                // continuation iterations have no tick to be late against.
                // The sample must end here, not at the end of the iteration:
                // event dispatch and do_tick() are not part of the wait.
                if (n != 0 || wait_ms <= 0) lag.dismiss();
            }
            if (n < 0) {
                if (epoll_errno == EINTR) continue;
                server_->on_reactor_failed(this);
                break;
            }
            for (int i = 0; i < n; ++i) {
                if (!running_.load(std::memory_order_acquire) ||
                    !server_->is_running())
                    break;
                // Events carry the connection id, not the descriptor. A
                // descriptor can be recycled by a close + accept in the same
                // batch, and a stale event would then act on the new
                // connection; an id is never reused, so a retired one simply
                // fails the lookup below.
                const uint64_t tag = events[i].tag;
                uint32_t ev = events[i].events;

                // Only drain the wake count here. Queue work still runs once
                // after the whole batch, so a task that creates a connection
                // cannot make a later event in this same batch refer to it.
                if (tag == REACTOR_WAKE_TAG) {
                    drain_wakeup(); continue;
                }
                // CQ eventfd is separate from wake fd and never names a
                // connection: handle BEFORE conns_.find(tag).
                if (tag == REACTOR_CQ_TAG) {
                    handle_ring_cq_event(); continue;
                }

                auto it = conns_.find(tag);
                if (it == conns_.end()) continue;   // retired connection

                // ---- hold a shared_ptr alive across the whole event dispatch
                // ----
                std::shared_ptr<connection> keep_alive = it->second;
                if (!keep_alive) continue;
                connection* c = keep_alive.get();
                // Retiring T connections never run business I/O or error
                // dispatch: their retirement is driven by TX/cancel CQEs.
                if (t_tx_mode_ && c->tx_retiring) continue;

                // io_error means the backend says the socket is broken (a
                // reset, typically); draining into it cannot work. Abort so the
                // peer is not left waiting on a stream that will never
                // complete.
                if (ev & io_error) {
                    close_conn(c, "hup/err", false); continue;
                }
                if (h_rx_mode_) {
                    dispatch_h_event(c, ev);
                    continue;
                }
                // io_hangup is not an error by itself. The epoll backend
                // raises it once both directions are shut -- exactly the state
                // a server-initiated graceful close reaches: our
                // shutdown(SHUT_WR), then the peer's FIN. The event normally
                // carries io_read as well, and that is the path that knows
                // whether the close is parked and should finish orderly
                // (handle_read -> recv() == 0 -> finish_peer_closed). Checking
                // hangup first classified the last step of every such close as
                // an abort: `aborted` incremented, the close reason read
                // "hup/err", and any input the peer had already sent was
                // dropped (measured: clean client close after the server's FIN
                // -> reason "hup/err", aborted=1).
                if (ev & io_read) {
                    serve_readable(c);
                    if (c->sm.closed())
                        continue;
                } else if (ev & io_hangup) {
                    // Nothing readable is left: both directions are shut and
                    // the read path has no EOF to report. End it.
                    close_conn(c, "hup/err", false); continue;
                }
                if (ev & io_write) {
                    handle_write(c);
                }
            }
            // Deferred close callbacks run with no per-connection stack frames
            // alive, so a callback may call stop() -- which from there only
            // requests shutdown. Destroying the server is still forbidden (see
            // the class contract): the calling thread is one stop() would have
            // to join.
            flush_close_callbacks();
            if (!running_.load(std::memory_order_acquire) ||
                !server_->is_running())
                break;
            process_pending();
            if (!running_.load(std::memory_order_acquire) ||
                !server_->is_running())
                break;
            if (t_tx_mode_) {
                // process_pending may have queued fresh business TX or close
                // requests; push SQEs and settle retirements before ticking.
                flush_tx_submit();
                process_tx_retirements();
                flush_tx_stats();
                flush_rx_stats();
                flush_close_callbacks();
            }

            if (now_ms() >= sweep_.next_due_ms()) {
                const int64_t sweep_until_ms =
                    now_ms() + k_sweep_catchup_ms;
                do {
                    do_tick();
                } while (now_ms() >= sweep_.next_due_ms() &&
                         now_ms() < sweep_until_ms);
                // Sweep-initiated teardowns defer their callbacks and buffer
                // release to pending_closes_; flush before parking in wait so
                // an idle tick does not hold them until the next event.
                flush_close_callbacks();
            }
        }
        publish_stats();
    } catch (...) {
        // Quarantine this reactor. If it was the last live one, this raises the
        // failure flag; otherwise the server keeps serving on the survivors.
        // The lifecycle state stays untouched so a concurrent start() verdict
        // is not overwritten by a worker crash.
        publish_stats();
        server_->on_reactor_failed(this);
    }
    // Reject submissions even when the loop failed rather than being stopped.
    {
        std::lock_guard<std::mutex> lk(pending_mutex_);
        running_.store(false, std::memory_order_release);
    }
    // A failed reactor's connections are reset under "reactor failure"; a
    // reactor leaving on request keeps the shutdown reason. The accept thread
    // reaps the failed one afterwards, and its stop() runs cleanup() again on
    // an empty set.
    cleanup(dead_.load(std::memory_order_acquire)
                ? "reactor failure" : "server shutdown");
    // Owner-thread teardown on every loop exit (request_stop without an
    // immediate join, quarantine failure, or normal stop). Idempotent: stop()
    // runs teardown_ring() again after join and finds nothing left to close.
    teardown_ring();
    current_ = nullptr;
}

// ====================================================================
//                     multi_reactor_server implementation
// ====================================================================

inline bool multi_reactor_server::init_listen_socket() noexcept {
    struct addrinfo hints{};
    hints.ai_family = AF_UNSPEC; hints.ai_socktype = SOCK_STREAM;
    hints.ai_flags = AI_PASSIVE;
    char port_str[16];
    std::snprintf(port_str, sizeof(port_str), "%u", (unsigned)cfg_.port);
    const char* host = (cfg_.bind_addr.empty() || cfg_.bind_addr == "0.0.0.0")
                       ? nullptr : cfg_.bind_addr.c_str();
    struct addrinfo* res = nullptr;
    if (getaddrinfo(host, port_str, &hints, &res) != 0) return false;
    for (auto* p = res; p; p = p->ai_next) {
        int fd = ::socket(p->ai_family,
                          p->ai_socktype | SOCK_NONBLOCK | SOCK_CLOEXEC,
                          p->ai_protocol);
        if (fd < 0) continue;
        int one = 1;
        setsockopt(fd, SOL_SOCKET, SO_REUSEADDR, &one, sizeof(one));
#ifdef SO_REUSEPORT
        // Opt-in: with it on, a second process can bind this port and the
        // kernel splits connections between them, so a failed bind no longer
        // tells anyone that a stale instance is still running.
        if (cfg_.reuse_port)
            setsockopt(fd, SOL_SOCKET, SO_REUSEPORT, &one, sizeof(one));
#endif
        if (p->ai_family == AF_INET6) {
            int zero = 0;
            setsockopt(fd, IPPROTO_IPV6, IPV6_V6ONLY, &zero, sizeof(zero));
        }
        apply_accept_socket_options(fd);
        if (::bind(fd, p->ai_addr, p->ai_addrlen) < 0) {
            ::close(fd); continue;
        }
        if (::listen(fd, cfg_.backlog) < 0) {
            ::close(fd); continue;
        }
        listen_fd_ = fd;
        accept_options_probed_ = false;
        accept_options_inherited_ = false;
        // config::port == 0 asks the kernel to choose, and the number it chose
        // lives nowhere except on the socket. Without reading it back, a
        // default-config server starts, returns true, and is unreachable by any
        // client that did not already know the port -- and stats() cannot say
        // so either, because accepted stays 0 for exactly the same reason.
        struct sockaddr_storage bound{};
        socklen_t bound_len = sizeof(bound);
        uint16_t resolved = 0;
        if (::getsockname(fd, reinterpret_cast<struct sockaddr*>(&bound),
                          &bound_len) == 0) {
            if (bound.ss_family == AF_INET) {
                resolved = ntohs(
                    reinterpret_cast<struct sockaddr_in*>(&bound)->sin_port);
            } else if (bound.ss_family == AF_INET6) {
                resolved = ntohs(
                    reinterpret_cast<struct sockaddr_in6*>(&bound)->sin6_port);
            }
        }
        // getsockname failing on a descriptor that just bound is not a state
        // worth a third meaning for; port() then reports what was asked for,
        // which is wrong only in the case that cannot happen.
        bound_port_.store(resolved != 0 ? resolved : cfg_.port,
                         std::memory_order_release);
        break;
    }
    freeaddrinfo(res);
    return listen_fd_ >= 0;
}

inline void multi_reactor_server::close_listen_socket() noexcept {
    if (listen_fd_ >= 0) {
        ::close(listen_fd_); listen_fd_ = -1;
    }
    bound_port_.store(0, std::memory_order_release);
}

// ---- G3 ring status and startup barrier helpers ----

inline void multi_reactor_server::note_ring_opened(
        unsigned sq, unsigned cq, unsigned features) noexcept {
    std::lock_guard<std::mutex> lk(ring_status_mutex_);
    const uint64_t before = ring_status_.live_rings;
    ++ring_status_.total_ring_opens;
    ++ring_status_.live_rings;
    if (before == 0) {
        ring_status_.sq_entries = sq;
        ring_status_.cq_entries = cq;
        ring_status_.features = features;
    } else {
        if (sq < ring_status_.sq_entries) ring_status_.sq_entries = sq;
        if (cq < ring_status_.cq_entries) ring_status_.cq_entries = cq;
        ring_status_.features &= features;
    }
}

inline void multi_reactor_server::note_ring_closed() noexcept {
    std::lock_guard<std::mutex> lk(ring_status_mutex_);
    if (ring_status_.live_rings > 0) --ring_status_.live_rings;
    ++ring_status_.total_ring_closes;
    if (ring_status_.live_rings == 0) ring_status_.ring_active = false;
}

inline void multi_reactor_server::note_cq_eventfd_opened() noexcept {
    std::lock_guard<std::mutex> lk(ring_status_mutex_);
    ++ring_status_.live_cq_eventfds;
}

inline void multi_reactor_server::note_cq_eventfd_closed() noexcept {
    std::lock_guard<std::mutex> lk(ring_status_mutex_);
    if (ring_status_.live_cq_eventfds > 0) --ring_status_.live_cq_eventfds;
}

inline void multi_reactor_server::note_unexpected_cqes(uint64_t n) noexcept {
    if (n == 0) return;
    std::lock_guard<std::mutex> lk(ring_status_mutex_);
    ring_status_.unexpected_cqes += n;
}

inline void multi_reactor_server::publish_ring_base_status(
        const char* reason, const char* stage, int raw_errno) noexcept {
    std::lock_guard<std::mutex> lk(ring_status_mutex_);
    industrial::ring_status fresh;
    fresh.total_ring_opens = ring_status_.total_ring_opens;
    fresh.total_ring_closes = ring_status_.total_ring_closes;
    fresh.unexpected_cqes = ring_status_.unexpected_cqes;
    fresh.live_rings = ring_status_.live_rings;
    fresh.live_cq_eventfds = ring_status_.live_cq_eventfds;
    try {
        fresh.requested = cfg_.io_uring_policy;
        fresh.reason = reason;
        fresh.stage = stage;
#if defined(TCP_SERVER_ENABLE_IO_URING) && TCP_SERVER_ENABLE_IO_URING
        fresh.liburing_version = "2.1";
#else
        fresh.liburing_version = "none";
#endif
    } catch (...) {
    }
    fresh.effective = "E";
    fresh.ring_active = false;
    fresh.raw_errno = raw_errno;
    fresh.failed_owner = -1;
    // Per-run business_* counters default to 0 in fresh and are published on
    // each start() here; total_* / unexpected_cqes stay cumulative above.
    ring_status_ = std::move(fresh);
}

inline void multi_reactor_server::note_business_tx_stats(
        uint64_t sub, uint64_t cqe, uint64_t csub, uint64_t ccqe) noexcept {
    std::lock_guard<std::mutex> lk(ring_status_mutex_);
    ring_status_.business_tx_submitted += sub;
    ring_status_.business_tx_cqes += cqe;
    ring_status_.business_cancel_submitted += csub;
    ring_status_.business_cancel_cqes += ccqe;
}

inline void multi_reactor_server::note_business_rx_stats(
        uint64_t rsub, uint64_t rcqe, uint64_t rcsub,
        uint64_t rccqe) noexcept {
    std::lock_guard<std::mutex> lk(ring_status_mutex_);
    ring_status_.business_rx_submitted += rsub;
    ring_status_.business_rx_cqes += rcqe;
    ring_status_.business_rx_cancel_submitted += rcsub;
    ring_status_.business_rx_cancel_cqes += rccqe;
}

inline void multi_reactor_server::publish_ring_outcome(
        const char* reason, const char* stage, int raw_errno,
        int failed_owner, bool active, const char* effective) noexcept {
    std::lock_guard<std::mutex> lk(ring_status_mutex_);
    try {
        ring_status_.reason = reason;
        ring_status_.stage = stage;
        ring_status_.effective = effective;
        ring_status_.requested = cfg_.io_uring_policy;
    } catch (...) {
    }
    ring_status_.raw_errno = raw_errno;
    ring_status_.failed_owner = failed_owner;
    ring_status_.ring_active = active;
}

inline void multi_reactor_server::report_ring_precheck(
        int owner_idx, detail::ring_precheck_result&& res) noexcept {
    res.reported = true;
    {
        std::lock_guard<std::mutex> lk(ring_barrier_mutex_);
        const size_t i = static_cast<size_t>(owner_idx);
        if (owner_idx >= 0 && i < ring_barrier_results_.size()) {
            // Pre-sized vector of complete objects: move assignment of
            // std::string is noexcept, so nothing here can throw or allocate.
            ring_barrier_results_[i] = std::move(res);
            if (ring_barrier_reported_ < ring_barrier_expected_)
                ++ring_barrier_reported_;
        }
    }
    ring_barrier_cv_.notify_all();
}

inline void multi_reactor_server::signal_ring_barrier_abort() noexcept {
    {
        std::lock_guard<std::mutex> lk(ring_barrier_mutex_);
        ring_barrier_decision_ = 2;
    }
    ring_barrier_cv_.notify_all();
}

inline bool multi_reactor_server::e_resource_recheck(size_t run_reactors,
                                                     int* err_out) noexcept {
    int err = 0;
    struct rlimit rl{};
    if (getrlimit(RLIMIT_NOFILE, &rl) != 0) {
        err = errno != 0 ? errno : EMFILE;
        if (err_out) *err_out = err;
        return false;
    }
    // rollback_start() resets reactor_run_count_ before fallback runs, so the
    // caller passes the reactor count this run is about to start.
    run_reactors = std::max<size_t>(1, run_reactors);
    const uintmax_t overhead =
        static_cast<uintmax_t>(2 * (1 + run_reactors)) + 16;
    const uintmax_t needed =
        static_cast<uintmax_t>(cfg_.max_connections) + overhead;
    uintmax_t cur = (rl.rlim_cur == RLIM_INFINITY)
                    ? UINTMAX_MAX : static_cast<uintmax_t>(rl.rlim_cur);
    if (cur < needed && rl.rlim_cur < rl.rlim_max) {
        struct rlimit want = rl;
        want.rlim_cur = rl.rlim_max;
        if (setrlimit(RLIMIT_NOFILE, &want) == 0) {
            cur = (rl.rlim_max == RLIM_INFINITY)
                  ? UINTMAX_MAX : static_cast<uintmax_t>(rl.rlim_max);
        }
    }
    if (cur < needed) {
        if (err_out) *err_out = EMFILE;
        return false;
    }
    // Probe real kernel descriptors too: RLIMIT headroom alone does not prove
    // epoll or eventfd creation succeeds under global fd exhaustion.
    const int epfd = ::epoll_create1(EPOLL_CLOEXEC);
    if (epfd < 0) {
        err = errno != 0 ? errno : EMFILE;
        if (err_out) *err_out = err;
        return false;
    }
    const int efd = ::eventfd(0, EFD_NONBLOCK | EFD_CLOEXEC);
    if (efd < 0) {
        err = errno != 0 ? errno : EMFILE;
        ::close(epfd);
        if (err_out) *err_out = err;
        return false;
    }
    ::close(efd);
    ::close(epfd);
    if (err_out) *err_out = 0;
    return true;
}

// Enhanced auto / require_uring startup phase before business listening.
// Returns: 0 = ring active + listener bound + life running (caller runs
// start_accept_and_handlers); 1 = fully started via E fallback (caller
// dismisses rollback and returns true); -1 = failed (caller returns false,
// rollback guard unwinds). Never falls back on unprovable retirement.
inline int multi_reactor_server::run_ring_startup_phase(
        int n_reactors) noexcept {
    ring_barrier_active_.store(true, std::memory_order_release);
    try {
        std::lock_guard<std::mutex> lk(ring_barrier_mutex_);
        ring_barrier_decision_ = 0;
        ring_barrier_expected_ = static_cast<size_t>(n_reactors);
        ring_barrier_reported_ = 0;
        ring_barrier_results_.assign(static_cast<size_t>(n_reactors),
                                     detail::ring_precheck_result{});
    } catch (...) {
        ring_barrier_active_.store(false, std::memory_order_release);
        return -1;
    }

    if (!start_reactors(n_reactors)) {
        signal_ring_barrier_abort();
        ring_barrier_active_.store(false, std::memory_order_release);
        return -1;
    }

    const int64_t barrier_timeout_ms =
        static_cast<int64_t>(cfg_.io_uring_precheck_timeout_ms) * 2 + 2000;
    bool all_reported = false;
    {
        std::unique_lock<std::mutex> lk(ring_barrier_mutex_);
        // system_clock wait_until uses pthread_cond_timedwait rather than
        // pthread_cond_clockwait, which TSan intercepts reliably.
        const auto wall_end = std::chrono::system_clock::now() +
                              std::chrono::milliseconds(barrier_timeout_ms);
        while (ring_barrier_reported_ < ring_barrier_expected_ &&
               ring_barrier_decision_ == 0 &&
               !failed_.load(std::memory_order_acquire)) {
            if (ring_barrier_cv_.wait_until(lk, wall_end) ==
                std::cv_status::timeout) {
                break;
            }
        }
        all_reported = ring_barrier_reported_ >= ring_barrier_expected_;
    }

    if (!all_reported) {
        int missing_owner = -1;
        {
            std::lock_guard<std::mutex> lk(ring_barrier_mutex_);
            for (int i = 0; i < n_reactors; ++i) {
                if (!ring_barrier_results_[static_cast<size_t>(i)].reported) {
                    missing_owner = i;
                    break;
                }
            }
        }
        ring_quarantine_latched_.store(true, std::memory_order_release);
        publish_ring_outcome("unprovable_retirement", "precheck_timeout",
                             ETIMEDOUT, missing_owner, false);
        signal_ring_barrier_abort();
        ring_barrier_active_.store(false, std::memory_order_release);
        return -1;
    }

    // Owners are parked on the barrier and never touch their slots again:
    // results can be inspected without holding ring_barrier_mutex_.
    int first_fail = -1;
    int first_unprovable = -1;
    unsigned min_sq = ring_barrier_results_[0].sq_entries;
    unsigned min_cq = ring_barrier_results_[0].cq_entries;
    unsigned common_feat = ring_barrier_results_[0].features;
    for (int i = 0; i < n_reactors; ++i) {
        const auto& r = ring_barrier_results_[static_cast<size_t>(i)];
        if (!r.ok && first_fail < 0) first_fail = i;
        if (r.unprovable && first_unprovable < 0) first_unprovable = i;
        if (i > 0) {
            if (r.sq_entries < min_sq) min_sq = r.sq_entries;
            if (r.cq_entries < min_cq) min_cq = r.cq_entries;
            common_feat &= r.features;
        }
    }

    if (first_unprovable >= 0) {
        const auto& r = ring_barrier_results_[
            static_cast<size_t>(first_unprovable)];
        ring_quarantine_latched_.store(true, std::memory_order_release);
        publish_ring_outcome("unprovable_retirement", "precheck_timeout",
                             r.raw_errno != 0 ? r.raw_errno : ETIMEDOUT,
                             first_unprovable, false);
        signal_ring_barrier_abort();
        ring_barrier_active_.store(false, std::memory_order_release);
        return -1;
    }

    if (first_fail < 0) {
        {
            std::lock_guard<std::mutex> slk(ring_status_mutex_);
            try {
                ring_status_.reason = "precheck_ok";
                ring_status_.stage = "none";
                ring_status_.effective =
                    cfg_.io_uring_rx ? "H" : (cfg_.io_uring_tx ? "T" : "E");
            } catch (...) {
            }
            ring_status_.ring_active = true;
            ring_status_.raw_errno = 0;
            ring_status_.failed_owner = -1;
            ring_status_.sq_entries = min_sq;
            ring_status_.cq_entries = min_cq;
            ring_status_.features = common_feat;
        }
        if (!init_listen_socket()) {
            const int lerr = errno != 0 ? errno : EADDRINUSE;
            publish_ring_outcome("listen_failed", "listen", lerr, -1, false);
            signal_ring_barrier_abort();
            ring_barrier_active_.store(false, std::memory_order_release);
            return -1;
        }
        life_.store(life::running, std::memory_order_release);
        {
            std::lock_guard<std::mutex> lk(ring_barrier_mutex_);
            ring_barrier_decision_ = 1;
        }
        ring_barrier_active_.store(false, std::memory_order_release);
        ring_barrier_cv_.notify_all();
        return 0;
    }

    // Clean pre-check failure on at least one owner: abort barrier and fully
    // retire all non-quarantined ring resources BEFORE deciding fallback.
    const std::string fail_stage =
        ring_barrier_results_[static_cast<size_t>(first_fail)].stage;
    const int fail_errno =
        ring_barrier_results_[static_cast<size_t>(first_fail)].raw_errno;
    signal_ring_barrier_abort();
    ring_barrier_active_.store(false, std::memory_order_release);
    rollback_start();

    if (cfg_.io_uring_policy == "require_uring") {
        publish_ring_outcome("strict_refused", fail_stage.c_str(), fail_errno,
                             first_fail, false);
        return -1;
    }

    int e_err = 0;
    if (!e_resource_recheck(static_cast<size_t>(n_reactors), &e_err)) {
        publish_ring_outcome("fallback_refused_e_unavailable", "e_recheck",
                             e_err, -1, false);
        return -1;
    }

    // E fallback preserves the original pre-check failure diagnostics so
    // operators can see why E is serving.
    publish_ring_outcome("fallback_e", fail_stage.c_str(), fail_errno,
                         first_fail, false);
    {
        std::lock_guard<std::mutex> lk(ring_barrier_mutex_);
        ring_barrier_decision_ = 0;
        ring_barrier_reported_ = 0;
        ring_barrier_expected_ = 0;
    }
    life_.store(life::starting, std::memory_order_release);
    if (!ensure_reactor_slots(static_cast<size_t>(n_reactors))) return -1;
    if (!init_listen_socket()) return -1;
    life_.store(life::running, std::memory_order_release);
    if (!start_reactors(n_reactors)) return -1;
    if (!start_accept_and_handlers()) return -1;
    return 1;
}

// Checks and resolves everything start() needs before it acquires a resource.
// Refusal is just false: start()'s rollback guard owns the lifecycle reset and
// every cleanup, so no branch here can forget one.
inline bool multi_reactor_server::validate_start_config() noexcept {
    // G3 ring policy validation before any socket or ring_policy call.
    const bool policy_ok = cfg_.io_uring_policy == "epoll" ||
                           cfg_.io_uring_policy == "auto" ||
                           cfg_.io_uring_policy == "require_uring";
    if (!policy_ok) {
        publish_ring_base_status("unknown_policy", "config", EINVAL);
        return false;
    }
    if ((cfg_.io_uring_tx || cfg_.io_uring_rx) &&
        cfg_.io_uring_policy == "epoll") {
        publish_ring_base_status("invalid_config", "config", EINVAL);
        return false;
    }
    if (cfg_.io_uring_entries == 0 ||
        cfg_.io_uring_precheck_timeout_ms <= 0) {
        publish_ring_base_status("invalid_config", "config", EINVAL);
        return false;
    }
#if defined(TCP_SERVER_ENABLE_IO_URING) && TCP_SERVER_ENABLE_IO_URING
    if (cfg_.io_uring_policy == "epoll") {
        publish_ring_base_status("default_epoll", "none", 0);
    } else {
        publish_ring_base_status("precheck_pending", "none", 0);
    }
#else
    if (cfg_.io_uring_policy == "epoll") {
        publish_ring_base_status("default_epoll", "none", 0);
    } else if (cfg_.io_uring_policy == "auto") {
        publish_ring_base_status("build_without_ring_auto", "none", 0);
    } else {
        publish_ring_base_status("build_without_ring_strict",
                                 "build_capability", ENOSYS);
        return false;
    }
#endif
    if (!reactors_.empty() || accept_thread_.joinable() ||
        cfg_.rbuf_capacity < MAX_FRAME_SIZE ||
        cfg_.wbuf_capacity < FRAME_HEADER_SIZE ||
        cfg_.max_pending_bytes < FRAME_HEADER_SIZE ||
        cfg_.max_connections <= 0 || cfg_.tick_ms <= 0 ||
        cfg_.idle_timeout_ms <= 0 || cfg_.write_budget_bytes == 0 ||
        cfg_.close_linger_ms <= 0 || cfg_.backlog <= 0 ||
        cfg_.frame_assembly_timeout_ms < 0 ||
        cfg_.reactor_stall_timeout_ms < 0 ||
        cfg_.handler_threads < 0 ||
        cfg_.handler_threads > config::k_max_handler_threads ||
        (cfg_.handler_threads > 0 && cfg_.handler_queue_limit == 0)) {
        return false;
    }

    // A healthy reactor's stamped interval is one tick plus the loop body:
    // epoll_wait(tick_ms), then the event batch, pending tasks, the close
    // callback flush and do_tick's scan of every connection. A timeout a hair
    // above tick_ms therefore reports healthy iterations as stalls. The
    // absolute floor keeps a tiny tick from making the watchdog hair-trigger;
    // the operator still has to choose a timeout above the longest expected
    // iteration, because a large connection set or a slow inline handler can
    // make the body arbitrarily long.
    if (cfg_.reactor_stall_timeout_ms > 0) {
        const int64_t floor_ms = std::max<int64_t>(
            100, static_cast<int64_t>(cfg_.tick_ms) * 2);
        if (cfg_.reactor_stall_timeout_ms < floor_ms) {
            std::fprintf(stderr,
                         "[error] reactor_stall_timeout_ms=%d must be 0 or "
                         "at least max(100, 2 * tick_ms=%d) = %" PRId64 "\n",
                         cfg_.reactor_stall_timeout_ms, cfg_.tick_ms,
                         floor_ms);
            return false;
        }
    }

    warn_deadline_granularity();

    // Configuration validation
    if (cfg_.max_pending_bytes > cfg_.wbuf_capacity) {
        cfg_.max_pending_bytes = cfg_.wbuf_capacity;
    }
    // Resolved after the clamp, so a derived high mark never exceeds the
    // ceiling the rest of the reactor will actually enforce.
    {
        const size_t high = cfg_.resolved_read_high_watermark_bytes();
        const size_t low  = cfg_.resolved_read_low_watermark_bytes();
        if (high == 0 || high > cfg_.max_pending_bytes ||
            low == 0 || low >= high) {
            std::fprintf(stderr,
                         "[error] read watermarks must satisfy "
                         "0 < low < high <= max_pending_bytes "
                         "(low=%zu high=%zu max_pending_bytes=%zu)\n",
                         low, high, cfg_.max_pending_bytes);
            return false;
        }
    }
    // Admission budget. The product is resolved after the buffer sizes are
    // known; a budget below one connection's buffers could never admit
    // anything, which is a configuration error rather than a policy.
    if (cfg_.rbuf_capacity >
        static_cast<size_t>(-1) - cfg_.wbuf_capacity) {
        std::fprintf(
            stderr,
            "[error] rbuf_capacity + wbuf_capacity overflows size_t\n");
        return false;
    }
    per_conn_buffer_bytes_ = cfg_.per_connection_buffer_bytes();
    max_buffer_bytes_ = cfg_.resolved_max_total_buffer_bytes();
    if (per_conn_buffer_bytes_ == 0 ||
        max_buffer_bytes_ < per_conn_buffer_bytes_ ||
        cfg_.max_connections_per_ip < 0) {
        std::fprintf(stderr,
                     "[error] admission config invalid: per-connection buffers="
                     "%zu, max_total_buffer_bytes=%zu, "
                     "max_connections_per_ip=%d\n",
                     per_conn_buffer_bytes_, max_buffer_bytes_,
                     cfg_.max_connections_per_ip);
        return false;
    }
    if (max_buffer_bytes_ / per_conn_buffer_bytes_ <
        static_cast<size_t>(cfg_.max_connections)) {
        const size_t admittable = max_buffer_bytes_ / per_conn_buffer_bytes_;
        std::fprintf(stderr,
                     "[warn] max_total_buffer_bytes=%zu admits about %zu of "
                     "max_connections=%d (each reserves %zu bytes)\n",
                     max_buffer_bytes_, admittable, cfg_.max_connections,
                     per_conn_buffer_bytes_);
    }
    if (cfg_.max_connections_per_ip > 0 && !ip_table_) {
        try {
            ip_table_ = std::make_shared<ip_admission>();
        } catch (...) {
            std::fprintf(stderr,
                         "[error] could not allocate the per-IP admission "
                         "table\n");
            return false;
        }
    }
    return true;
}

// Deadline granularity: these timeouts only fire on tick boundaries, so a tick
// coarser than the deadline silently stretches it by up to a full tick. Warn
// rather than refuse -- a coarse tick with long deadlines is a legitimate
// choice; a coarse tick with a 200ms promise is a surprise.
inline void multi_reactor_server::warn_deadline_granularity() noexcept {
    if (cfg_.tick_ms > cfg_.close_linger_ms ||
        cfg_.tick_ms > cfg_.idle_timeout_ms ||
        static_cast<int64_t>(cfg_.tick_ms) >
            cfg_.resolved_frame_assembly_timeout_ms()) {
        std::fprintf(stderr,
                     "[warn] tick_ms=%d is coarser than close_linger_ms=%d / "
                     "idle_timeout_ms=%d / frame_assembly_timeout_ms=%" PRId64
                     ": these deadlines only fire on tick boundaries, so each "
                     "can land up to a full tick late\n",
                     cfg_.tick_ms, cfg_.close_linger_ms, cfg_.idle_timeout_ms,
                     cfg_.resolved_frame_assembly_timeout_ms());
    }
}

// ---- fd ceiling: raise it if we can, and say how far it goes if we
// cannot ----
// Warning and starting anyway hands operations a server that accepts the first
// thousand connections and then refuses everything without a word, which is
// worse than refusing to boot: it looks healthy until it isn't. Raising the
// soft limit is the one action here that cannot make things worse -- the hard
// ceiling stays where the environment put it -- so try it before reporting.
inline void multi_reactor_server::warn_fd_ceiling() noexcept {
    struct rlimit rl{};
    if (getrlimit(RLIMIT_NOFILE, &rl) == 0) {
        // Descriptors the server needs besides one per connection: the accept
        // epoll + eventfd (2), one epoll + eventfd per reactor, and a small
        // margin. The old flat +64 under-counted from 32 reactors upwards.
        // Use the count this run actually starts; ensure_reactor_slots()
        // publishes it before this is called.
        const size_t run_reactors = std::max<size_t>(
            1, reactor_run_count_.load(std::memory_order_acquire));
        uintmax_t overhead =
            static_cast<uintmax_t>(2 * (1 + run_reactors)) + 16;
#if defined(TCP_SERVER_ENABLE_IO_URING) && TCP_SERVER_ENABLE_IO_URING
        if (cfg_.io_uring_policy != "epoll") {
            // Ring planned or active: one ring fd plus one CQ eventfd per
            // owner on top of each reactor's epoll + wake eventfd.
            overhead += static_cast<uintmax_t>(2 * run_reactors);
        }
#endif
        const uintmax_t needed =
            static_cast<uintmax_t>(cfg_.max_connections) + overhead;
        // Compare in uintmax_t, never int: RLIM_INFINITY is "no limit", and
        // narrowing it to int wraps negative, which read as "too low" and
        // printed a spurious warning on unlimited configurations.
        uintmax_t cur = (rl.rlim_cur == RLIM_INFINITY)
                        ? UINTMAX_MAX : static_cast<uintmax_t>(rl.rlim_cur);
        if (cur < needed && rl.rlim_cur < rl.rlim_max) {
            struct rlimit want = rl;
            want.rlim_cur = rl.rlim_max;
            if (setrlimit(RLIMIT_NOFILE, &want) == 0) {
                std::fprintf(stderr,
                    "[warn] raised RLIMIT_NOFILE %ju -> %ju for "
                    "max_connections=%d\n",
                    static_cast<uintmax_t>(rl.rlim_cur),
                    static_cast<uintmax_t>(rl.rlim_max),
                    cfg_.max_connections);
                cur = (rl.rlim_max == RLIM_INFINITY)
                      ? UINTMAX_MAX : static_cast<uintmax_t>(rl.rlim_max);
            }
        }
        if (cur < needed) {
            std::fprintf(stderr,
                "[warn] RLIMIT_NOFILE=%ju (hard %ju) too low for "
                "max_connections=%d (fd overhead %ju per non-connection "
                "descriptor set): connections beyond roughly %ju will be "
                "refused, counted as accept_errors\n",
                static_cast<uintmax_t>(rl.rlim_cur),
                static_cast<uintmax_t>(rl.rlim_max),
                cfg_.max_connections, static_cast<uintmax_t>(overhead),
                cur > overhead ? cur - overhead : 0);
        }
    }
}

// Starts every reactor. A partial set is left in place for the caller's
// rollback guard, which is the single owner of teardown; a reactor that never
// made it into the vector is cleaned by its own destructor.
//
// The whole set is built before any thread starts. The accept thread reaps and
// pick_reactor() scans reactors_, and neither takes a lock; growing the vector
// while they run would be a data race. After this function returns, the vector
// is immutable until stop() has joined the accept thread.
inline bool multi_reactor_server::start_reactors(int n_reactors) noexcept {
    try {
        reactors_.reserve(static_cast<size_t>(n_reactors));
        for (int i = 0; i < n_reactors; ++i)
            reactors_.push_back(
                std::make_unique<sub_reactor>(i, this, tick_ms()));
    } catch (...) {
        return false;   // rollback_start() stops and clears the partial set
    }
    // Count the whole set before any thread exists. A reactor that dies during
    // bring-up must not be mistaken for "the last live one" while its
    // successors are merely not started yet: with per-start increments, a
    // reactor failing before the next was counted would drive the count to 0
    // and fail a start that would have had survivors. A refused start() is
    // subtracted back so the count still means "alive, or about to be".
    live_reactors_.store(reactors_.size(), std::memory_order_release);
    for (auto& r : reactors_) {
        if (!r->start()) {
            live_reactors_.fetch_sub(1, std::memory_order_acq_rel);
            return false;
        }
    }
    return true;
}

// Startup handshake: returns once the accept thread reports in. Success means
// "the accept loop is armed, no component has failed, and the handler pool is
// up", not "the lifecycle counter is still false". A component that died
// during bring-up raises failed_ instead of rewriting the lifecycle state, so
// the verdict returned here cannot be flipped out from under the caller.
inline bool multi_reactor_server::start_accept_and_handlers() noexcept {
    accepting_.store(true, std::memory_order_release);
    try {
        auto ready = std::make_shared<std::promise<bool>>();
        auto fut = ready->get_future();
        accept_thread_ = std::thread([this, ready]() noexcept {
            accept_loop(*ready);
        });
        if (fut.get()) {
            return !failed_.load(std::memory_order_acquire) &&
                   start_handler_pool();
        }
    } catch (...) {
    }
    return false;
}

// Undo every resource phase start() may have reached. Safe at any point after
// start() publishes `starting`: fields that were never created are -1 or
// empty. The wake makes a parked accept thread leave epoll_wait(...,500)
// immediately; the join still happens before any descriptor is touched, and
// its own guard has normally closed them already.
inline void multi_reactor_server::rollback_start() noexcept {
    accepting_.store(false, std::memory_order_release);
    ring_barrier_active_.store(false, std::memory_order_release);
    signal_ring_barrier_abort();
    wake_accept_loop();
    life_.store(life::stopping, std::memory_order_release);
    stop_handler_pool();
    if (accept_thread_.joinable()) accept_thread_.join();
    for (auto& r : reactors_) r->stop();
    reactors_.clear();
    close_accept_descriptors();
    // Keep the allocated slots published: their traffic counters are
    // cumulative and must stay reconcilable with stats(). Mark them retired
    // instead, and clear the per-run fields so a failed start leaves no
    // half-run state behind. The next ensure() reactivates and resets the
    // slots it uses.
    if (reactor_slots_) {
        const size_t exposed =
            reactor_slot_count_.load(std::memory_order_relaxed);
        for (size_t i = 0; i < exposed; ++i) {
            reactor_slot& s = reactor_slots_[i];
            s.connections.store(0, std::memory_order_relaxed);
            s.pool_free_rbuf.store(0, std::memory_order_relaxed);
            s.pool_free_wbuf.store(0, std::memory_order_relaxed);
            s.last_progress_ms.store(0, std::memory_order_relaxed);
            s.dead.store(false, std::memory_order_relaxed);
            s.stalled.store(false, std::memory_order_relaxed);
            s.stalled_at_ms.store(0, std::memory_order_relaxed);
        }
    }
    reactor_run_count_.store(0, std::memory_order_release);
    failed_.store(false, std::memory_order_release);
    life_.store(life::stopped, std::memory_order_release);
}

inline bool multi_reactor_server::start() noexcept {
    if (callback_server_ == this) return false;
    std::lock_guard<std::mutex> lifecycle(lifecycle_mutex_);
    // Unprovable retirement quarantines memory until process exit: refuse
    // any restart on this object and preserve its ring_status diagnostic.
    if (ring_quarantine_latched_.load(std::memory_order_acquire)) return false;
    if (life_.load(std::memory_order_acquire) != life::stopped) return false;
    life_.store(life::starting, std::memory_order_release);
    failed_.store(false, std::memory_order_release);
    // Armed before validation: every refusal below, including a configuration
    // check that forgets its own cleanup, lands in the same rollback. Fields
    // that do not exist yet are -1 or empty there.
    start_rollback rollback{this};

    if (!validate_start_config()) return false;
    // Size the global shard maps before any worker exists: a connect burst
    // would otherwise rehash them under the exclusive shard lock while other
    // reactors are trying to open or close connections.
    try {
        const size_t per_shard =
            (static_cast<size_t>(cfg_.max_connections) + k_conn_shards - 1) /
                k_conn_shards;
        const size_t reserve_n = per_shard + per_shard / 4 + 1;
        for (auto& shard : conn_shards_) {
            std::unique_lock<std::shared_mutex> lk(shard.mutex);
            shard.map.reserve(reserve_n);
        }
    } catch (...) {
        return false;
    }
    // Freeze the opt-in before any worker thread is created; workers read it
    // unsynchronized for the whole run.
    latency_histograms_ = cfg_.latency_histograms;
    // Resolve the reactor count once for this run and use it for both the
    // slot reset and the reactors themselves. hardware_concurrency() can
    // change between restarts, and two independent resolutions could then
    // disagree. The test override is clamped to the same ceiling.
    int n_reactors = cfg_.resolved_reactor_count();
    const int count_override =
        resolved_reactor_count_for_test_.load(std::memory_order_relaxed);
    if (count_override > 0) {
        n_reactors = count_override > config::k_max_reactors
                         ? config::k_max_reactors : count_override;
    }
    if (!ensure_reactor_slots(static_cast<size_t>(n_reactors)))
        return false;

    warn_fd_ceiling();

#if defined(TCP_SERVER_ENABLE_IO_URING) && TCP_SERVER_ENABLE_IO_URING
    if (cfg_.io_uring_policy != "epoll") {
        // Pre-check on owner threads, startup barrier decision, listener
        // bind only after proceed_ring. On auto clean failure this returns
        // 1 after running E fallback startup to completion.
        const int rr = run_ring_startup_phase(n_reactors);
        if (rr < 0) return false;
        if (rr > 0) {
            rollback.dismiss();
            return true;
        }
        if (!start_accept_and_handlers()) return false;
        rollback.dismiss();
        return true;
    }
#endif

    if (!init_listen_socket()) return false;

    // ---- running must be visible before any worker thread is constructed ----
    // Every worker asks is_running() whether it should keep working, and every
    // worker asks it the instant its thread starts - long before this function
    // gets anywhere near returning. Publishing running later is therefore a
    // race that each worker loses by default: it reads starting, concludes the
    // server never came up, and returns without ever reaching epoll_wait.
    //
    // Two instances of exactly this have shipped. The accept loop read starting
    // and fell through to its teardown, closing the listening socket while
    // start() still answered true (P0-3). The reactors survived only when they
    // happened to start slowly enough to see this store; a fast one exited with
    // running_ = false and then quietly refused every connection round-robin
    // handed it, which looked like nothing at all from the client side - the
    // socket was accepted and closed again immediately, no logs, no counters
    // anyone thinks to read.
    //
    // Everything above here already fails through the rollback guard and
    // reports false; everything below here is threads that read this value the
    // moment they come into existence. There is nothing left to wait for.
    life_.store(life::running, std::memory_order_release);

    if (!start_reactors(n_reactors)) return false;
    if (!start_accept_and_handlers()) return false;

    rollback.dismiss();
    return true;
}

inline void multi_reactor_server::stop() noexcept {
    if (callback_server_ == this) {
        request_stop(); return;
    }
    std::lock_guard<std::mutex> lifecycle(lifecycle_mutex_);
    // A second stop() (or a stop() after a failed start) must not rerun
    // recovery: it would reopen the submission barrier and join threads that
    // are not there.
    if (life_.load(std::memory_order_acquire) == life::stopped) {
        for (auto& r : reactors_) r->teardown_ring();
        return;
    }
    life_.store(life::stopping, std::memory_order_release);
    ring_barrier_active_.store(false, std::memory_order_release);
    signal_ring_barrier_abort();
    {
        std::array<std::unique_lock<std::shared_mutex>, k_conn_shards> drains;
        for (size_t i = 0; i < k_conn_shards; ++i) {
            drains[i] = std::unique_lock<std::shared_mutex>(
                submission_shards_[i].mutex);
        }
        // Drain callers that passed the running check before shutdown began.
    }

    // Wake the accept thread so it exits (idempotent if stop_gracefully()
    // already did this)
    stop_accepting();

    // Close the accept thread's descriptors under the mutex that
    // wake_accept_loop() holds. Reactors are still running here: one that
    // fails during shutdown calls wake_accept_loop(), and closing these
    // descriptor numbers around that write would be a race on a recycled fd.
    close_accept_descriptors();

    // Stop every reactor; is_running() already refuses new send_to /
    // close_connection
    for (auto& r : reactors_) r->stop();

    // Clear the shard maps while the reactor objects that own their
    // connections are still alive: a shared_ptr dropped here must be able to
    // reach a valid owner for its buffer release.
    for (auto& shard : conn_shards_) {
        std::unique_lock<std::shared_mutex> lk(shard.mutex);
        shard.map.clear();
    }
    stop_handler_pool();
    reactors_.clear();
    failed_.store(false, std::memory_order_release);
    life_.store(life::stopped, std::memory_order_release);
}

inline bool multi_reactor_server::stop_gracefully(int timeout_ms) noexcept {
    if (callback_server_ == this) {
        // A reactor thread cannot join itself; request the normal stop and let
        // the controlling thread do the drain.
        request_stop();
        return false;
    }

    // No new connections after this point. The accept thread owns its fds, so
    // joining it is also what makes the listen socket closed.
    stop_accepting();

    const int64_t deadline = now_ms() + (timeout_ms > 0 ? timeout_ms : 0);
    // close_connection() queues a close_task every time it succeeds. Calling it
    // for every still-open id on every 10 ms pass made a connection that was
    // slow to drain collect one close request per pass -- on a large server
    // enough of them to fill the reactor queues, where they competed with the
    // drain/park continuations the close itself depends on. Ask once per id
    // after a request returns true; a queue-full hand-off is already covered by
    // close_wanted, so it is not asked again. A false return (unknown id, or a
    // reactor that has stopped accepting) is retried on the next pass until it
    // disappears or the deadline expires. The connection's own linger deadline
    // bounds the rest.
    std::unordered_set<uint64_t> requested;
    while (now_ms() < deadline) {
        std::vector<uint64_t> ids;
        try {
            ids = connection_ids();
        } catch (...) {
            break;  // Could not snapshot; fall through to stop() below.
        }
        if (ids.empty() && admitted_.load(std::memory_order_acquire) == 0) {
            break;
        }
        for (uint64_t id : ids) {
            if (requested.count(id) != 0) continue;
            if (!close_connection(id)) continue;
            // Remembering the id must not turn into std::terminate: this
            // function is noexcept, and an allocation failure here is not a
            // reason to kill a server that is already shutting down. Failing to
            // record it only means the next pass asks this one again.
            try {
                requested.insert(id);
            } catch (...) {
            }
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(10));
    }

    const bool drained = connection_count() == 0 &&
                         admitted_.load(std::memory_order_acquire) == 0;
    stop();
    return drained;
}

inline void multi_reactor_server::wait() noexcept {
    while (is_running())
        std::this_thread::sleep_for(std::chrono::milliseconds(200));
}

inline void multi_reactor_server::stop_accepting() noexcept {
    accepting_.store(false, std::memory_order_release);
    wake_accept_loop();
    if (accept_thread_.joinable()) accept_thread_.join();
}

inline void multi_reactor_server::wake_accept_loop() noexcept {
    // Only touches descriptors that the accept thread itself owns and closes
    // under accept_fd_mutex_, so a stop racing with accept-loop teardown can
    // never write into a recycled fd number.
    std::lock_guard<std::mutex> descriptors(accept_fd_mutex_);
    accept_io_.wake();
}

inline bool multi_reactor_server::start_handler_pool() noexcept {
    // Checked before the no-pool return, so arming the failpoint always refuses
    // and is always consumed, whatever handler_threads is.
    if (fail_handler_pool_for_test_.load(std::memory_order_relaxed)) {
        fail_handler_pool_for_test_.store(false, std::memory_order_relaxed);
        return false;
    }
    if (cfg_.handler_threads <= 0) return true;
    handler_running_.store(true, std::memory_order_release);
    try {
        handler_threads_.reserve(
            static_cast<size_t>(cfg_.handler_threads));
        for (int i = 0; i < cfg_.handler_threads; ++i) {
            handler_threads_.emplace_back([this] { handler_worker(); });
        }
        return true;
    } catch (...) {
        stop_handler_pool();
        return false;
    }
}

inline void multi_reactor_server::stop_handler_pool() noexcept {
    {
        std::lock_guard<std::mutex> lk(handler_mutex_);
        const bool was = handler_running_.exchange(
            false, std::memory_order_acq_rel);
        if (!was && handler_threads_.empty()) return;
    }
    handler_cv_.notify_all();
    for (auto& t : handler_threads_) {
        if (t.joinable()) t.join();
    }
    handler_threads_.clear();
    {
        std::lock_guard<std::mutex> lk(handler_mutex_);
        handler_queues_.clear();
        handler_ready_head_ = nullptr;
        handler_ready_tail_ = nullptr;
        handler_queued_.store(0, std::memory_order_relaxed);
    }
}

inline void multi_reactor_server::handler_worker() noexcept {
    for (;;) {
        std::function<void()> task;
        uint64_t conn_id = 0;
        {
            std::unique_lock<std::mutex> lk(handler_mutex_);
            handler_cv_.wait(lk, [this] {
                return !handler_running_.load(std::memory_order_acquire) ||
                       handler_ready_head_ != nullptr;
            });
            if (!handler_running_.load(std::memory_order_acquire)) return;
            handler_conn* hc = handler_ready_head_;
            if (hc == nullptr) continue;
            handler_ready_head_ = hc->next_ready;
            if (handler_ready_head_ == nullptr)
                handler_ready_tail_ = nullptr;
            hc->next_ready = nullptr;
            hc->in_ready = false;
            if (hc->queue.empty()) continue;
            task = std::move(hc->queue.front());
            hc->queue.pop_front();
            hc->active = true;
            conn_id = hc->id;
            handler_queued_.fetch_sub(1, std::memory_order_relaxed);
        }
        {
            callback_scope scope(this);
            try {
                task();
            } catch (...) {
                // An offloaded task must not kill a pool worker; the same "do
                // not throw" contract as an inline handler.
            }
        }
        {
            std::lock_guard<std::mutex> lk(handler_mutex_);
            auto it = handler_queues_.find(conn_id);
            if (it != handler_queues_.end()) {
                handler_conn& hc = it->second;
                hc.active = false;
                if (!hc.queue.empty()) {
                    if (!hc.in_ready) {
                        hc.in_ready = true;
                        hc.next_ready = nullptr;
                        if (handler_ready_tail_ != nullptr)
                            handler_ready_tail_->next_ready = &hc;
                        else
                            handler_ready_head_ = &hc;
                        handler_ready_tail_ = &hc;
                    }
                } else if (!hc.in_ready) {
                    handler_queues_.erase(it);
                }
            }
        }
        handler_cv_.notify_one();
    }
}

inline bool multi_reactor_server::offload(uint64_t conn_id,
                                        std::function<void()> fn) noexcept {
    if (!handler_running_.load(std::memory_order_acquire)) return false;
    bool inserted = false;
    try {
        std::lock_guard<std::mutex> lk(handler_mutex_);
        if (!handler_running_.load(std::memory_order_acquire)) return false;
        if (handler_queued_.load(std::memory_order_relaxed) >=
            cfg_.handler_queue_limit) {
            return false;
        }
        auto res = handler_queues_.try_emplace(conn_id);
        inserted = res.second;
        handler_conn& hc = res.first->second;
        hc.id = conn_id;
        hc.queue.push_back(std::move(fn));
        handler_queued_.fetch_add(1, std::memory_order_relaxed);
        if (!hc.active && !hc.in_ready) {
            hc.in_ready = true;
            hc.next_ready = nullptr;
            if (handler_ready_tail_ != nullptr)
                handler_ready_tail_->next_ready = &hc;
            else
                handler_ready_head_ = &hc;
            handler_ready_tail_ = &hc;
            handler_cv_.notify_one();
        }
        return true;
    } catch (...) {
        if (inserted) {
            std::lock_guard<std::mutex> lk(handler_mutex_);
            auto it = handler_queues_.find(conn_id);
            if (it != handler_queues_.end() && it->second.queue.empty())
                handler_queues_.erase(it);
        }
        return false;
    }
}

inline void multi_reactor_server::on_reactor_failed(
        sub_reactor* r) noexcept {
    // Order matters: publish the quarantine flag, then count the failure, then
    // decide whether this was the last live reactor. The decrement's return
    // value is the whole decision -- resetting a flag and scanning the others
    // would be a store-then-scan over separate atomics, which a weak memory
    // model is free to reorder into "nobody was last".
    r->dead_.store(true, std::memory_order_release);
    if (r->slot_) {
        // A dead slot is never sampled again, so a stall flag left set here
        // would outlive the watchdog's own definition of it and show up in
        // reactor_stats() as "stalled but not routed to" on a reactor that
        // cannot be routed to at all. dead is the stronger state; drop the
        // weaker one with it.
        //
        // Publish dead first, then withdraw stalled. The watchdog can be
        // between its own dead check and its stalled publish; the release
        // store here and the acquire re-check there are the two halves that
        // stop a later publish from resurrecting the flag.
        r->slot_->dead.store(true, std::memory_order_release);
        r->slot_->stalled.store(false, std::memory_order_release);
        r->slot_->stalled_at_ms.store(0, std::memory_order_relaxed);
    }
    stats_.reactor_failures.fetch_add(1, std::memory_order_relaxed);
    if (live_reactors_.fetch_sub(1, std::memory_order_acq_rel) == 1)
        fail();
    // The accept thread owns the reaper, and its own epoll does not see a
    // reactor's death; wake it so the dead reactor is joined promptly instead
    // of after its 500 ms wait.
    wake_accept_loop();
}

inline void multi_reactor_server::fail_reactor_for_test_(int index) noexcept {
    if (index < 0) return;
    const size_t i = static_cast<size_t>(index);
    if (i >= reactors_.size()) return;
    sub_reactor* r = reactors_[i].get();
    // The real loop can fail concurrently in a test only if the test made it
    // do so; the check keeps a second notification from double-decrementing
    // live_reactors_.
    if (r->dead_.load(std::memory_order_acquire)) return;
    on_reactor_failed(r);
}

inline void multi_reactor_server::reap_dead_reactors() noexcept {
    for (auto& r : reactors_) {
        if (!r->dead_.load(std::memory_order_acquire)) continue;
        // The CAS is the claim on the join. stop() runs the teardown and
        // closes this reactor's epoll fd and eventfd; the reactor's own loop
        // already ran cleanup() before exiting, so no close callback is
        // delivered from the accept thread.
        if (r->reaped_.exchange(true, std::memory_order_acq_rel)) continue;
        r->stop();
    }
}

inline sub_reactor* multi_reactor_server::pick_reactor() noexcept {
    const size_t n = reactors_.size();
    if (n == 0) return nullptr;
    // Step past quarantined reactors. A dead reactor keeps its slot in the
    // vector until stop() clears it, so scanning at most n entries is what
    // distinguishes "every reactor is dead" (null) from a live one behind the
    // cursor. This is not the last-live decision -- that is live_reactors_.
    //
    // A stalled reactor is skipped for the same reason a dead one is, one step
    // weaker: it still owns its connections and will serve queued work for them
    // when it resumes, but a *new* connection handed to it waits in a queue
    // nobody is draining, and the peer sees a live TCP connection that never
    // answers. It cannot be told apart from a slow server, so the connection is
    // routed to a reactor that is known to be running instead.
    //
    // If every live reactor is stalled the bad hand-off is taken anyway: one
    // queue that drains late still beats refusing every connection, and a
    // stalled reactor is exactly what a server under a long inline handler
    // looks like. `skips` therefore counts rerouted connections only, and
    // stays put in that fallback.
    sub_reactor* fallback = nullptr;
    bool skipped = false;
    for (size_t tries = 0; tries < n; ++tries) {
        const size_t i =
            next_reactor_.fetch_add(1, std::memory_order_relaxed) % n;
        sub_reactor* r = reactors_[i].get();
        if (r->dead_.load(std::memory_order_acquire)) continue;
        // Relaxed: this flag publishes nothing but itself, and a stale read
        // costs one connection routed to a stalled reactor -- the situation
        // before it existed. A `dead` read, by contrast, must be acquire
        // because the reactor's teardown is published through it.
        if (r->slot_ &&
            r->slot_->stalled.load(std::memory_order_relaxed)) {
            if (!fallback) fallback = r;
            skipped = true;
            continue;
        }
        if (skipped)
            stats_.reactor_stall_skips.fetch_add(
                1, std::memory_order_relaxed);
        return r;
    }
    return fallback;
}

inline bool multi_reactor_server::ensure_reactor_slots(size_t n) noexcept {
    // Allocate once at the maximum count: hardware_concurrency() can change
    // between restarts, and a later run must not index past the array.
    const size_t capacity = static_cast<size_t>(config::k_max_reactors);
    if (!reactor_slots_) {
        try {
            reactor_slots_.reset(new reactor_slot[capacity]());
        } catch (...) {
            std::fprintf(stderr,
                         "[error] could not allocate per-reactor stats\n");
            return false;
        }
        published_slots_.store(reactor_slots_.get(),
                               std::memory_order_release);
    }
    // Publish every slot that has ever been used. When a later run resolves
    // fewer reactors, the slots above the new count stay visible as retired:
    // their traffic counters are cumulative and never reset, so hiding them
    // would break the sum invariant against server_stats(). Traffic counters
    // are cumulative since construction; only per-run state is reset, and it
    // is reset for retired slots as well.
    size_t exposed = reactor_slot_count_.load(std::memory_order_relaxed);
    if (n > exposed) exposed = n;
    reactor_slot_count_.store(exposed, std::memory_order_release);
    reactor_run_count_.store(n, std::memory_order_release);
    for (size_t i = 0; i < exposed; ++i) {
        reactor_slot& s = reactor_slots_[i];
        s.connections.store(0, std::memory_order_relaxed);
        s.pool_free_rbuf.store(0, std::memory_order_relaxed);
        s.pool_free_wbuf.store(0, std::memory_order_relaxed);
        s.last_progress_ms.store(0, std::memory_order_relaxed);
        s.dead.store(false, std::memory_order_relaxed);
        s.stalled.store(false, std::memory_order_relaxed);
        s.stalled_at_ms.store(0, std::memory_order_relaxed);
    }
    return true;
}

inline std::vector<multi_reactor_server::reactor_stats_view>
multi_reactor_server::reactor_stats() const {
    std::vector<reactor_stats_view> out;
    const reactor_slot* slots =
        published_slots_.load(std::memory_order_acquire);
    if (!slots) return out;
    const size_t n = reactor_slot_count_.load(std::memory_order_acquire);
    const size_t active =
        reactor_run_count_.load(std::memory_order_acquire);
    out.reserve(n);
    for (size_t i = 0; i < n; ++i) {
        const reactor_slot& s = slots[i];
        reactor_stats_view v;
        v.frames_recv = s.frames_recv.load(std::memory_order_relaxed);
        v.frames_sent = s.frames_sent.load(std::memory_order_relaxed);
        v.bytes_recv = s.bytes_recv.load(std::memory_order_relaxed);
        v.bytes_sent = s.bytes_sent.load(std::memory_order_relaxed);
        v.connections = s.connections.load(std::memory_order_relaxed);
        v.pool_free_rbuf = s.pool_free_rbuf.load(std::memory_order_relaxed);
        v.pool_free_wbuf = s.pool_free_wbuf.load(std::memory_order_relaxed);
        v.last_progress_ms =
            s.last_progress_ms.load(std::memory_order_relaxed);
        v.dead = s.dead.load(std::memory_order_acquire);
        v.stalled = s.stalled.load(std::memory_order_relaxed);
        v.retired = i >= active;
        out.push_back(v);
    }
    return out;
}

inline void multi_reactor_server::check_reactor_stalls() noexcept {
    // Only a running server has live reactors. During failure teardown the
    // survivors leave through the normal is_running() check without a final
    // stamp; evaluating their stale timestamps would report healthy reactors
    // as stalled for the one pass the accept thread still makes.
    if (!is_running()) return;
    const int64_t timeout = cfg_.reactor_stall_timeout_ms;
    if (timeout <= 0) return;
    reactor_slot* slots = published_slots_.load(std::memory_order_acquire);
    if (!slots) return;
    const size_t active =
        reactor_run_count_.load(std::memory_order_acquire);
    const int64_t now = now_ms();
    // Read once: the test changes this while the check is parked.
    const int pause_index =
        stall_pause_index_for_test_.load(std::memory_order_relaxed);
    for (size_t i = 0; i < active; ++i) {
        reactor_slot& s = slots[i];
        if (s.dead.load(std::memory_order_relaxed)) continue;
        const int64_t last =
            s.last_progress_ms.load(std::memory_order_relaxed);
        if (last == 0) continue;
        const bool stalled = s.stalled.load(std::memory_order_relaxed);
        if (now - last > timeout) {
            if (pause_index >= 0 &&
                static_cast<size_t>(pause_index) == i) {
                // Test hook: park after the dead check and the timeout
                // decision, before publishing. A test can then quarantine
                // this slot and release the park.
                stall_check_entered_for_test_.store(
                    true, std::memory_order_release);
                while (stall_pause_index_for_test_.load(
                           std::memory_order_acquire) == pause_index) {
                    std::this_thread::sleep_for(
                        std::chrono::milliseconds(1));
                }
            }
            if (s.stalled.exchange(true, std::memory_order_acq_rel))
                continue;   // still the same episode: already counted, logged
            // The reactor can fail between the dead check above and this
            // publish. on_reactor_failed() publishes dead before withdrawing
            // stalled, and the exchange above carries that release, so this
            // re-check is the other half of the closure: a publish that loses
            // the race withdraws itself instead of leaving a dead slot
            // "stalled" until the next start.
            if (s.dead.load(std::memory_order_acquire)) {
                s.stalled.store(false, std::memory_order_relaxed);
                s.stalled_at_ms.store(0, std::memory_order_relaxed);
                continue;
            }
            s.stalled_at_ms.store(now, std::memory_order_relaxed);
            stats_.reactor_stalls.fetch_add(1, std::memory_order_relaxed);
            std::fprintf(stderr,
                "[warn] reactor %zu made no progress for %" PRId64 " ms "
                "(reactor_stall_timeout_ms=%d); new connections are routed "
                "elsewhere until it recovers\n",
                i, now - last, cfg_.reactor_stall_timeout_ms);
        } else if (stalled) {
            // Hysteresis, and the reason there is a state to leave at all. The
            // entry condition is a full timeout of silence; the exit is two
            // conditions: the reactor looks fresh by half a window, and a full
            // window has passed since the stall was declared. Without the
            // second one a reactor that blocks for just over the timeout every
            // so often would be re-admitted the moment it reopens its eyes,
            // then dropped again -- a routing flap, and one log line and one
            // counter increment per flap.
            //
            // The cost of the dwell is that a reactor which recovers
            // immediately after being flagged takes up to timeout longer to
            // receive new connections. That is the trade: capacity returns
            // late rather than repeatedly.
            const int64_t marked =
                s.stalled_at_ms.load(std::memory_order_relaxed);
            if (now - last <= timeout / 2 && marked != 0 &&
                now - marked >= timeout) {
                s.stalled.store(false, std::memory_order_relaxed);
            }
        }
    }
    stall_check_finished_for_test_.fetch_add(1, std::memory_order_relaxed);
}

inline int multi_reactor_server::accept_wait_ms() const noexcept {
    const int timeout = cfg_.reactor_stall_timeout_ms;
    if (timeout <= 0) return 500;
    // Validation guarantees timeout >= 100, so half is at least 50 ms. The
    // max() is belt and braces against a future change to that floor.
    return std::max(10, std::min(500, timeout / 2));
}

// Opens everything the accept thread owns. The caller's accept_cleanup closes
// whatever was opened before a failure, so this may return early without
// unwinding by hand.
inline bool multi_reactor_server::open_accept_descriptors() noexcept {
    std::lock_guard<std::mutex> descriptors(accept_fd_mutex_);
    try {
        accept_conn_batch_.reserve(k_conn_burst);
    } catch (...) {
        return false;
    }
    if (!accept_io_.open(REACTOR_WAKE_TAG)) return false;
    // Held back for EMFILE. Failure is not fatal: without it the accept loop
    // degrades to the old sleep-and-retry, which is worse but not wrong, and
    // salvage_descriptor_exhaustion checks for the -1.
    spare_fd_ = ::open("/dev/null", O_RDONLY | O_CLOEXEC);
    if (fail_epoll_add_for_test_.load(std::memory_order_relaxed)) {
        fail_epoll_add_for_test_.store(false, std::memory_order_relaxed);
        return false;
    }
    return accept_io_.add(listen_fd_, io_read, ACCEPT_LISTEN_TAG) == 0;
}

inline void multi_reactor_server::close_accept_descriptors() noexcept {
    // The same mutex protects stop's wake write, so a descriptor number cannot
    // be recycled between its check and that write.
    std::lock_guard<std::mutex> descriptors(accept_fd_mutex_);
    if (spare_fd_ >= 0) {
        ::close(spare_fd_); spare_fd_ = -1;
    }
    accept_io_.close();
    close_listen_socket();
}

// The rescue returns to the accept round when the victim accept was
// interrupted or the queued peer aborted: neither says the backlog was empty.
// Any other failure (notably EAGAIN) means nothing was waiting, so the round
// should stop rather than spend its remaining budget.
inline bool accept_salvage_retries(int victim_errno) noexcept {
    return victim_errno == EINTR || victim_errno == ECONNABORTED;
}

// EMFILE and ENFILE, answered without giving up the accept round. progress
// means a client was turned away or the round can retry immediately; backoff
// means the table is full and nothing local can change that; stop means the
// wake was stale and the caller should return to epoll_wait.
inline multi_reactor_server::accept_salvage
multi_reactor_server::salvage_descriptor_exhaustion(
        int accept_errno) noexcept {
    stats_.accept_errors.fetch_add(1, std::memory_order_relaxed);
    // ENFILE is the system-wide table. Closing our own fd cannot free a slot
    // there, so it keeps the backoff.
    if (accept_errno == ENFILE) {
        stats_.fd_exhausted_system.fetch_add(1, std::memory_order_relaxed);
        return accept_salvage::backoff;
    }
    // Another thread can take the slot freed by closing the spare, so the
    // reopen at the end of this block can fail. Try again here on a later
    // EMFILE rather than leaving the rescue disabled until the next start().
    if (spare_fd_ < 0)
        spare_fd_ = ::open("/dev/null", O_RDONLY | O_CLOEXEC);
    if (spare_fd_ < 0) return accept_salvage::backoff;

    // Process-level exhaustion can be answered: spend the reserved descriptor
    // on the connection the kernel is holding, reset it, and take a descriptor
    // back. The peer learns in microseconds instead of waiting in the backlog
    // for a slot that -- on a server that owns the machine -- never comes.
    ::close(spare_fd_);
    spare_fd_ = -1;
    const int victim = syscall_policy::accept4(listen_fd_, nullptr, nullptr,
                                                SOCK_NONBLOCK | SOCK_CLOEXEC);
    const int victim_errno = errno;
    if (victim >= 0) {
        // Never served, so never FIN: an orderly close would tell the peer the
        // server hung up on purpose, which is a different lie.
        struct linger lg{};
        lg.l_onoff  = 1;
        lg.l_linger = 0;
        ::setsockopt(victim, SOL_SOCKET, SO_LINGER, &lg, sizeof(lg));
        ::close(victim);
        stats_.rejected.fetch_add(1, std::memory_order_relaxed);
        stats_.fd_exhausted_drops.fetch_add(1, std::memory_order_relaxed);
    }
    spare_fd_ = ::open("/dev/null", O_RDONLY | O_CLOEXEC);
    const int64_t now = now_ms();
    if (now - last_fd_log_ms_ >= 1000) {
        last_fd_log_ms_ = now;
        std::fprintf(stderr,
            "[warn] out of descriptors: dropped %ju connection(s) so far; "
            "raise RLIMIT_NOFILE or lower max_connections\n",
            static_cast<uintmax_t>(stats_.fd_exhausted_drops.load()));
    }
    // accept4 allocates the descriptor before it looks at the queue, so with
    // the table full it reports EMFILE even when nothing is waiting. EAGAIN
    // here is that stale wake: the spare was spent and replaced and bought no
    // progress, so the caller returns to epoll_wait instead of spending the
    // rest of this round's 256. EINTR and ECONNABORTED describe the attempt,
    // not an empty queue, so the round keeps its budget and retries.
    if (victim < 0 && !accept_salvage_retries(victim_errno))
        return accept_salvage::stop;
    return accept_salvage::progress;
}

// Admission, options, peer keys and ticket for one accepted socket. The
// entry's fd_guard owns the socket until it is moved into out; every failure
// path leaves it to close and releases any ticket through its destructor.
inline bool multi_reactor_server::prepare_accept(
        accept_pending& entry, sub_reactor*& target,
        sub_reactor::new_conn_task& out) noexcept {
    fd_guard fd = std::move(entry.fd);
    bool reject = false;
    bool over_budget = false;
    if (admitted_.load() >= static_cast<size_t>(cfg_.max_connections))
        reject = true;
    // Advisory like the count above: this load races the reservations by
    // definition, and the ceiling is a bound on the steady state, not a hard
    // barrier.
    const size_t committed =
        stats_.buffer_bytes.load(std::memory_order_relaxed);
    over_budget = committed > max_buffer_bytes_ ||
                  per_conn_buffer_bytes_ > max_buffer_bytes_ - committed;
    if (over_budget) reject = true;
    if (reject) {
        stats_.rejected.fetch_add(1, std::memory_order_relaxed);
        if (over_budget)
            stats_.buffer_budget_rejections.fetch_add(
                1, std::memory_order_relaxed);
        return false;
    }
    try {
        if (!accept_options_probed_) {
            accept_options_probed_ = true;
            accept_options_inherited_ = accept_socket_options_inherited(fd.fd);
        }
        if (!accept_options_inherited_)
            apply_accept_socket_options(fd.fd);

        std::string peer;
        std::optional<std::string> ip_key;
        std::string* key_ptr = nullptr;
        if (cfg_.max_connections_per_ip > 0) {
            ip_key.emplace();
            key_ptr = &*ip_key;
        }
        peer_strings_from_sockaddr(entry.ss, entry.slen, &peer, key_ptr);
        if (!target) {
            target = pick_reactor();
            if (!target) {
                // Every reactor is quarantined. The fd guard closes the
                // socket; count the refusal so a dead pool is visible in
                // rejected instead of looking like an accept that silently
                // vanished.
                stats_.rejected.fetch_add(1, std::memory_order_relaxed);
                return false;
            }
        }

        uint64_t id = next_conn_id_.fetch_add(1, std::memory_order_relaxed);
        // REACTOR_WAKE_TAG is 0 and REACTOR_CQ_TAG is ~0. Skipping both wraps
        // keeps the sentinels unambiguous; the counter has to pass through
        // 2^64 ids to get here, so this costs nothing.
        while (id == REACTOR_WAKE_TAG || id == REACTOR_CQ_TAG)
            id = next_conn_id_.fetch_add(1, std::memory_order_relaxed);
        // Submission consumes ownership on both success and rejection.
        // accepted is NOT bumped here: queueing a task is not a connection.
        // The reactor bumps it once the socket is registered in both maps, so
        // a task that fails during registration counts as rejected only.
        if (key_ptr) {
            admission_ticket ticket(
                admitted_, stats_.buffer_bytes, per_conn_buffer_bytes_,
                ip_table_, std::move(*key_ptr));
            if (!ticket.acquire_ip(cfg_.max_connections_per_ip)) {
                // The ticket's destructor gives back the global count and
                // byte reservation; no per-IP slot was taken.
                stats_.rejected.fetch_add(1, std::memory_order_relaxed);
                stats_.ip_rejections.fetch_add(1, std::memory_order_relaxed);
                return false;
            }
            out.admission = std::move(ticket);
        } else {
            out.admission = admission_ticket(
                admitted_, stats_.buffer_bytes, per_conn_buffer_bytes_);
        }
        out.accepted_ms = entry.accepted_ms;
        out.id = id;
        out.fd = std::move(fd);
        out.peer = std::move(peer);
        return true;
    } catch (...) {
        // Before handoff, fd still owns the accepted socket.
        stats_.rejected.fetch_add(1, std::memory_order_relaxed);
        return false;
    }
}

// Dispatches one drained accept round. Bursts of consecutive sockets go to
// one reactor through the batch enqueue, so a burst costs one mutex and one
// wake per chunk; rounds shorter than a burst keep per-connection round-robin
// so light load still spreads across reactors.
inline void multi_reactor_server::flush_accept_batch(
        accept_pending* batch, int count) noexcept {
    if (count <= 0) return;
    const bool chunked = static_cast<size_t>(count) >= k_conn_burst;
    const size_t step = chunked ? k_conn_burst : 1;
    for (size_t base = 0; base < static_cast<size_t>(count);) {
        const size_t chunk = std::min(step, static_cast<size_t>(count) - base);
        sub_reactor* target = nullptr;
        accept_conn_batch_.clear();
        for (size_t i = 0; i < chunk; ++i) {
            accept_conn_batch_.emplace_back();
            if (!prepare_accept(batch[base + i], target,
                                accept_conn_batch_.back())) {
                accept_conn_batch_.pop_back();
            }
        }
        if (!accept_conn_batch_.empty()) {
            const size_t n = accept_conn_batch_.size();
            const size_t queued =
                target->submit_new_connections(accept_conn_batch_.data(), n);
            if (queued < n)
                stats_.rejected.fetch_add(
                    n - queued, std::memory_order_relaxed);
        }
        // Destroys moved-from and refused tasks: refused sockets close and
        // their tickets release, exactly once.
        accept_conn_batch_.clear();
        base += chunk;
    }
}

inline multi_reactor_server::accept_wait_outcome
multi_reactor_server::wait_for_accept_events(
        io_event* events, int capacity, int& n) noexcept {
    n = accept_io_.wait(events, capacity, accept_wait_ms());
    if (n >= 0) return accept_wait_outcome::events;
    if (errno == EINTR) {
        // A signal must not skip the only watchdog sample. Without this, a
        // steady signal stream starves it entirely.
        check_reactor_stalls();
        return accept_wait_outcome::interrupted;
    }
    stats_.accept_thread_failures.fetch_add(1, std::memory_order_relaxed);
    return accept_wait_outcome::fatal;
}

inline bool multi_reactor_server::drain_accept_events(
        const io_event* events, int n) noexcept {
    bool listen_ready = false;
    for (int i = 0; i < n; ++i) {
        if (events[i].tag == REACTOR_WAKE_TAG) {
            accept_io_.drain_wake();
        } else if (events[i].tag == ACCEPT_LISTEN_TAG) {
            listen_ready = true;
        }
    }
    return listen_ready;
}

inline multi_reactor_server::accept_batch_outcome
multi_reactor_server::accept_ready_connections() noexcept {
    // Bounded, so a flood of new connections cannot starve the other fds.
    // Sockets are buffered for the whole round, then dispatched in bursts;
    // errors still flush what was already accepted before they stop or salvage.
    std::array<accept_pending, k_max_accept_per_round> pending;
    int pending_count = 0;
    auto flush = [&]() noexcept {
        if (pending_count > 0) {
            flush_accept_batch(pending.data(), pending_count);
            pending_count = 0;
        }
    };
    for (int k = 0; k < k_max_accept_per_round; ++k) {
        accept_pending& slot = pending[pending_count];
        slot.slen = sizeof(slot.ss);
        const int cfd = syscall_policy::accept4(
            listen_fd_, reinterpret_cast<struct sockaddr*>(&slot.ss),
            &slot.slen, SOCK_NONBLOCK | SOCK_CLOEXEC);
        if (cfd >= 0) {
            slot.fd = fd_guard(cfd);
            slot.accepted_ms = now_ms();
            ++pending_count;
            continue;
        }
        if (errno == EINTR) continue;
        const int accept_errno = errno;
        // Out of descriptors is countable, and salvage either makes progress,
        // asks for a short backoff, or ends this round. It never ends the
        // thread: the next readable event gets another round.
        if (accept_errno == EMFILE || accept_errno == ENFILE) {
            flush();
            const accept_salvage action =
                salvage_descriptor_exhaustion(accept_errno);
            // Back off on both non-progress outcomes. The listener can stay
            // readable with no descriptor to accept into, so returning to
            // epoll_wait without yielding would spin this thread at full CPU.
            if (action == accept_salvage::backoff ||
                action == accept_salvage::stop) {
                std::this_thread::sleep_for(
                    std::chrono::milliseconds(1));
            }
            if (action == accept_salvage::progress) continue;
            return accept_batch_outcome::round_stopped;
        }
        flush();
        return accept_batch_outcome::round_stopped;
    }
    flush();
    return accept_batch_outcome::round_done;
}

inline void multi_reactor_server::accept_loop(
        std::promise<bool>& ready) noexcept {
    // One owner for every descriptor this thread opens. Constructed first, so
    // a failed setup, an exception from the accept path, and the normal loop
    // exit all run the same close block. Its absence was exactly the early
    // return that used to leak spare_fd_.
    accept_cleanup cleanup{this};
    try {
    const bool ok = open_accept_descriptors();
    try {
        ready.set_value(ok);
    } catch (...) {}
    // Descriptor setup failure is the accept loop's own failure: raise the
    // shared flag instead of forcing the whole lifecycle down, so start()
    // reports false through its normal recovery path rather than racing on the
    // state. Returning is safe now: the guard above closes the spare as well
    // as the descriptors start() knows about.
    if (!ok) {
        fail(); return;
    }

    std::array<io_event, 64> events{};
    while (accepting_.load(std::memory_order_acquire) && is_running()) {
        // Reap before parking in epoll_wait. A failed reactor wakes this thread
        // through wake_accept_loop(), so at most one iteration passes between
        // its death and its join.
        reap_dead_reactors();
        if (fail_accept_for_test_.load(std::memory_order_relaxed)) {
            fail_accept_for_test_.store(false, std::memory_order_relaxed);
            throw 1;
        }
        int n = 0;
        const accept_wait_outcome waited = wait_for_accept_events(
            events.data(), static_cast<int>(events.size()), n);
        if (waited == accept_wait_outcome::interrupted) continue;
        if (waited == accept_wait_outcome::fatal) {
            fail();
            break;
        }
        check_reactor_stalls();
        const bool listen_ready = drain_accept_events(events.data(), n);
        if (listen_ready &&
            accept_ready_connections() == accept_batch_outcome::round_stopped) {
            // Only this round ended. The loop stays alive so the next
            // readable listen event gets another bounded batch.
            continue;
        }
    }
    } catch (...) {
        stats_.accept_thread_failures.fetch_add(
            1, std::memory_order_relaxed);
        fail();
        try {
            ready.set_value(false);
        } catch (...) {}
    }
}

inline bool multi_reactor_server::on_connection_opened(
    uint64_t id, std::shared_ptr<connection> c) noexcept {
    try {
        conn_shard& shard = conn_shards_[conn_shard_for(id)];
        std::unique_lock<std::shared_mutex> lk(shard.mutex);
        shard.map[id] = std::move(c);
        return true;
    } catch (...) {
        // No counter here either. queue_drops counts submissions refused at
        // enqueue, and this failure happens after the task was accepted -- the
        // false return is what the reactor counts as rejected, which is the one
        // question this answer can support.
        return false;
    }
}

inline void multi_reactor_server::on_connection_closed(uint64_t id) noexcept {
    conn_shard& shard = conn_shards_[conn_shard_for(id)];
    std::unique_lock<std::shared_mutex> lk(shard.mutex);
    shard.map.erase(id);
}

inline send_result multi_reactor_server::send_to(uint64_t conn_id,
                                                 const void* data,
                                                 size_t len) noexcept {
    if (len > MAX_FRAME_PAYLOAD) return send_result::too_large;
    if (len && !data) return send_result::invalid_argument;
    if (!is_running()) return send_result::closed;

    // Owner-thread fast path: a handler runs on the reactor that owns its
    // connection, so it can write straight into wbuf. This bypasses the global
    // submission/connection locks, the task queue and its eventfd wakeup, and
    // the queued path's frame copy. It does not race stop(): this thread is the
    // reactor stop() has to join.
#ifndef INDUSTRIAL_TCP_NO_SEND_FASTPATH
    if (sub_reactor* local = sub_reactor::current()) {
        send_result fast = send_result::ok;
        if (local->try_send_local(this, conn_id, data, len, &fast)) return fast;
    }
#endif

    const size_t shard = conn_shard_for(conn_id);
    std::shared_lock<std::shared_mutex> submissions(
        submission_shards_[shard].mutex);
    if (!is_running()) return send_result::closed;

    std::shared_ptr<connection> c;
    {
        conn_shard& cs = conn_shards_[shard];
        std::shared_lock<std::shared_mutex> lk(cs.mutex);
        auto it = cs.map.find(conn_id);
        if (it == cs.map.end()) return send_result::not_connected;
        c = it->second;
    }
    // The same two conditions submit_send() will apply on the owner's thread,
    // applied here: `closing` is part of it because a connection whose graceful
    // close has been parked is refused there without exception, so ok here
    // would describe a frame that is going into bytes_dropped on arrival. This
    // is not a shutdown or a disconnection that ok is allowed to be vague about
    // -- it is the close this caller asked for moments ago.
    if (c->sm.refuses_sends())
        return send_result::closed;

    std::vector<uint8_t> frame;
    try {
        frame.resize(FRAME_HEADER_SIZE + len);
        encode_frame_into(frame.data(), frame_type::DATA, data, len);
    } catch (...) {
        return send_result::overloaded;
    }

    // Ceiling check on the credit above. See pending_bytes for why this being a
    // best-effort soft limit is what makes the relaxed orders there safe.
    size_t old = c->pending_bytes.load(std::memory_order_relaxed);
    for (;;) {
        if (old > cfg_.max_pending_bytes ||
            frame.size() > cfg_.max_pending_bytes - old) {
            stats_.queue_drops.fetch_add(1, std::memory_order_relaxed);
            return send_result::overloaded;
        }
        if (c->pending_bytes.compare_exchange_weak(
                old, old + frame.size(),
                std::memory_order_relaxed,
                std::memory_order_relaxed)) break;
    }

    sub_reactor* owner = c->owner;
    if (!owner || !owner->submit_send(conn_id, std::move(frame))) {
        c->pending_bytes.fetch_sub(
            FRAME_HEADER_SIZE + len, std::memory_order_relaxed);
        return send_result::overloaded;
    }
    return send_result::ok;
}

inline bool multi_reactor_server::close_connection(uint64_t conn_id) noexcept {
    if (!is_running()) return false;
    const size_t shard = conn_shard_for(conn_id);
    std::shared_lock<std::shared_mutex> submissions(
        submission_shards_[shard].mutex);
    if (!is_running()) return false;
    std::shared_ptr<connection> c;
    {
        conn_shard& cs = conn_shards_[shard];
        std::shared_lock<std::shared_mutex> lk(cs.mutex);
        auto it = cs.map.find(conn_id);
        if (it == cs.map.end()) return false;
        c = it->second;
    }
    // Every exit from here reports itself in the same counter. The loss used to
    // be silent: nothing anywhere recorded that this connection was asked to go
    // away, so it simply waited for idle timeout while the application believed
    // it had hung up. (The name says "dropped" because that is what happens to
    // the immediate hand-off; the close itself is no longer lost -- see below.)
    if (!c->owner) {
        stats_.close_requests_dropped.fetch_add(1, std::memory_order_relaxed);
        return false;
    }
    // Count first, then queue. A send_to() running on the owner reactor must
    // fall back to the queued path from the moment the close starts being
    // queued, not from the moment the caller returns: otherwise a handler
    // already in flight can pass the fast-path check while the close task is
    // being appended, and write ahead of it (R9-4). Only the first request
    // enqueues a close_task; a repeated close is already closing and returns
    // true without letting a second task overtake queued replies.
    if (!c->sm.note_close_request()) {
        if (!is_running() || !c->owner || !c->owner->accepting())
            return false;
        return true;
    }
    if (!c->owner->submit_close(conn_id)) {
        // A refused queue hand-off has two causes, and the difference decides
        // whether this call can promise a close.
        //
        // A full queue is recoverable: close_wanted gives the request to
        // do_tick's sweep, which performs the same drain-then-close the task
        // would have. Return true -- reporting failure here made callers retry
        // a request that was already guaranteed, bumping close_requests once
        // per 10 ms pass and competing with the drain they were waiting for.
        //
        // A reactor that has stopped accepting, or a server that has entered
        // stopping, will never run that sweep; shutdown's cleanup owns the
        // connection from here. Report that as "nothing to close" rather than
        // promising a close this call cannot arrange. The server check is the
        // one that matters during a concurrent stop(): stop() sets life to
        // stopping before it waits for the submission lock this call holds,
        // so enqueue can refuse while is_running() was true a moment ago.
        if (!is_running() || !c->owner->accepting()) {
            stats_.close_requests_dropped.fetch_add(
                1, std::memory_order_relaxed);
            return false;
        }
        c->sm.post_close_wanted();
        stats_.close_requests_dropped.fetch_add(1, std::memory_order_relaxed);
        return true;
    }
    return true;
}

inline uint16_t multi_reactor_server::port() const noexcept {
    return bound_port_.load(std::memory_order_acquire);
}

inline size_t multi_reactor_server::connection_count() const noexcept {
    size_t n = 0;
    for (const auto& shard : conn_shards_) {
        std::shared_lock<std::shared_mutex> lk(shard.mutex);
        n += shard.map.size();
    }
    return n;
}

inline std::vector<uint64_t> multi_reactor_server::connection_ids() const {
    std::vector<uint64_t> out;
    for (const auto& shard : conn_shards_) {
        std::shared_lock<std::shared_mutex> lk(shard.mutex);
        out.reserve(out.size() + shard.map.size());
        for (const auto& kv : shard.map) out.push_back(kv.first);
    }
    return out;
}

}  // namespace industrial
#endif  // INDUSTRIAL_CONN_FSM_VOCABULARY_ONLY
