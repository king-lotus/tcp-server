// tcp-server.h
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

namespace tcp_server {

// ==================== Syscall seam ====================
// The five syscalls whose failure paths used to need a live socket, a fork or
// a lowered rlimit are called through this type rather than directly. The even-
// tfd wake write joins them not because it needs a failure injection, but beca-
// use counting it is how a test proves wakeup coalescing without adding a prod-
// uction counter to every reactor. The production policy is a set of static in-
// line forwarders: one direct call, no virtual, no pointer, no branch, no per--
// server state. Test builds replace the whole type before including this heade-
// r (see verify/syscall_seam_policy.h), which lets a suite decide the errno an-
// d return value of any single call.
//
// Replacement is compile-time, so every translation unit in one binary must se-
// e the same policy -- the alias is the ODR boundary, exactly as the class lay-
// out is. Do not define TCP_SERVER_SYSCALL_POLICY in only some TUs.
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
// epoll and eventfd directly. The default backend is a concrete, non-virtual t-
// ype: each loop owns one instance (poller fd plus wake eventfd) and calls inl-
// ine methods, so there is no dispatch cost and no shared state. A test or ano-
// ther platform backend can replace the whole type before including this heade-
// r by defining TCP_SERVER_IO_BACKEND; every translation unit in one binary mu-
// st see the same backend, the same ODR rule as the syscall policy.
//
// Events carry backend-neutral readiness bits and a 64-bit tag. Reactor events
// use the connection id as tag (0 is the wake tag); the accept loop uses ACCEP-
// T_LISTEN_TAG for the listener and the wake tag for its eventfd.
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

// ==================== Frame protocol ====================
constexpr uint16_t FRAME_MAGIC       = 0xEB90;
constexpr size_t   FRAME_HEADER_SIZE = 8;
#ifdef TCP_SERVER_MAX_FRAME_PAYLOAD
constexpr uint32_t MAX_FRAME_PAYLOAD = TCP_SERVER_MAX_FRAME_PAYLOAD;
#else
constexpr uint32_t MAX_FRAME_PAYLOAD = 64 * 1024;
#endif
// The largest frame that can appear on the wire: one header plus the maximum p-
// ayload. Buffers that must hold any legal frame are sized from this rather th-
// an from a rounded number that happens to be close.
constexpr size_t   MAX_FRAME_SIZE = FRAME_HEADER_SIZE + MAX_FRAME_PAYLOAD;

// Event tags. A reactor's wake eventfd uses REACTOR_WAKE_TAG; connection ids s-
// tart at 1 (next_conn_id_), so 0 can never name a connection. Events carry th-
// e id rather than the fd, which is what makes a stale event unable to alias a
// connection that recycled the descriptor number. The accept loop has its own
// backend and uses ACCEPT_LISTEN_TAG for the listener.
constexpr uint64_t REACTOR_WAKE_TAG = 0;
constexpr uint64_t ACCEPT_LISTEN_TAG = 1;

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
// decided before the payload arrives. Decoding them is a pure function: same b-
// ytes and same policy flag, same answer, no I/O, no counters, no allocation.
// reactor::parse_frames maps the result onto stats and close reasons; a fuzz t-
// arget can call this directly on arbitrary bytes without a socket, a reactor,
// or a live connection.
//
// The order of the checks is part of the protocol. A bad magic rejects first;
// an unknown type is decided before the length, because a foreign header's len-
// gth field is not ours to interpret and waiting for its payload would let the
// peer hold a connection and a full frame of buffer until the assembly deadlin-
// e. Only then is the length checked against MAX_FRAME_PAYLOAD.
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

// `n` is the number of readable bytes, and may be smaller than the header: tha-
// t is need_more, not an error. `p` is not read in that case, so a fuzz target
// may pass nullptr with n == 0. When allow_unknown_types is set, an unrecognis-
// ed type is reported as DATA -- the same delivery the reactor gave it before
// this function existed.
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

// Per-reactor counters and watchdog state: many readers (reactor_stats() and t-
// he accept thread) and, for most fields, one writer -- the reactor. The two w-
// atchdog fields are the exception: the accept thread writes those, because th-
// e whole point is to observe a reactor that has stopped running. Every field
// is atomic. One cache line each: the counters are touched once per loop itera-
// tion by their reactor, and adjacent reactors must not share the line. The tr-
// affic counters are cumulative since construction, like server_stats; only th-
// e per-run fields are reset by start().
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
// One pool per reactor per buffer size. All connections on a reactor use the s-
// ame two capacities, so no size classes are needed. Storage is carved from ~1
// MiB, 64-byte-aligned chunks into fixed-size slots; free stacks and chunk lin-
// ks live out of band, so no metadata is ever written into slot pages. The poo-
// l is mutex-protected because the last shared_ptr to a connection can be rele-
// ased on a caller thread, not only the owner reactor; the lock is taken only
// at accept and teardown, never on the read/write path.
//
// Retention: a released slot goes back to its chunk. When a chunk has no live
// slots and the pool holds more than keep slots, the whole chunk is returned t-
// o the allocator, so a burst's peak memory is not pinned forever. keep is a s-
// lot budget rounded down to whole chunks; 0 means one whole chunk. That bound-
// s retention by chunk size instead of pinning 256 slots of a 64KB buffer. fre-
// e_count() reports slots still held and can transiently exceed keep while chu-
// nks with live slots have holes.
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
        const size_t max_slot = static_cast<size_t>(-1) - (k_slot_align - 1);
        slot_stride_ = cap > max_slot
            ? cap
            : (cap + k_slot_align - 1) & ~(k_slot_align - 1);
        if (slot_stride_ == 0) slot_stride_ = k_slot_align;
        size_t slots = k_chunk_target / slot_stride_;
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

    // Release every completely free chunk while keeping at least keep_slots
    // free slots (whole-chunk granularity). Safe to call while a reactor is
    // running: the mutex protects the chunk map, and only chunks with no live
    // slot are freed. Used by server::trim_buffer_pools() to return retained
    // chunks after a burst.
    void trim(size_t keep_slots = 0) noexcept {
        std::lock_guard<std::mutex> lk(mu_);
        for (auto it = chunks_.begin(); it != chunks_.end();) {
            slab_chunk* ch = it->second;
            const size_t fc = free_count_.load(std::memory_order_relaxed);
            if (ch->free_n == ch->next_new && fc >= ch->slots &&
                fc - ch->slots >= keep_slots) {
                ++it;
                free_chunk(ch);
            } else {
                ++it;
            }
        }
    }

    size_t free_count() const noexcept {
        return free_count_.load(std::memory_order_relaxed);
    }

 private:
    static constexpr size_t k_slot_align = 64;
    static constexpr size_t k_chunk_target = 1u << 20;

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
            std::aligned_alloc(k_slot_align, chunk_bytes_));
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
    size_t                           slot_stride_ = k_slot_align;
    size_t                           slots_per_chunk_ =
        k_chunk_target / k_slot_align;
    size_t                           chunk_bytes_ = k_chunk_target;
};

// ==================== Latency histograms (opt-in) ====================
// A fixed 12-bucket power-of-two histogram. Readers may sample while workers a-
// dd; there is no allocation and no floating point on the hot path.
class latency_histogram {
 public:
    static constexpr size_t k_buckets = 12;

    // 0 -> bucket 0, 1 -> bucket 1, [2^(b-1), 2^b) -> bucket b for b=2..10,
    // and >= 1024 us -> bucket 11.
    void add(uint64_t us) noexcept {
        size_t b = 0;
        if (us > 0) {
            b = 1;
            while (b < k_buckets - 1 && us >= (uint64_t{1} << b)) {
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
        if (i >= k_buckets) return 0;
        return buckets_[i].load(std::memory_order_relaxed);
    }

    void reset() noexcept {
        for (size_t i = 0; i < k_buckets; ++i) {
            buckets_[i].store(0, std::memory_order_relaxed);
        }
        samples_.store(0, std::memory_order_relaxed);
    }

 private:
    std::array<std::atomic<uint64_t>, k_buckets> buckets_{};
    std::atomic<uint64_t> samples_{0};
};

// All three sample points need the same conversion and the same lower clamp; k-
// eeping it in one place stops the histograms disagreeing at zero.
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
// One scoped sample: the destructor records on every exit path, including an e-
// xception, and a null histogram is inert without even a clock read.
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
    // conn_count(), sendable. Counted only after registration succeeds,
    // so accepted minus closed is the live set.
    std::atomic<uint64_t> accepted{0};
    // Sockets turned away. Wider than "the admission ceiling was reached": an
    // epoll_ctl or map-insert failure, an on_connection_opened() that declines
    // the connection, and an allocation failure in the new-connection task land
    // here too, each beside its own counter. Read it as "a client did not get
    // in", not as a capacity gauge.
    std::atomic<uint64_t> rejected{0};
    // Refusals caused by the global buffer budget when a connection tries to
    // attach rbuf or wbuf past max_total_buffer_bytes. Buffer bytes are
    // reserved lazily at attach, not at accept, so idle connections do not
    // consume this budget.
    std::atomic<uint64_t> buffer_budget_rejections{0};
    std::atomic<uint64_t> ip_rejections{0};
    // Buffer bytes reserved by attached (not detached) connection buffers.
    // Gauge, like pending_tasks_depth; an attach is refused when it would
    // exceed max_total_buffer_bytes.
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
    // (drain_wbuf), the same point as bytes_sent. Counted on entering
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
    // completed loop iteration is older than stall_timeout_ms. One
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

class server;
class reactor;

// Live connection count per numeric peer address. The accept thread is the onl-
// y acquirer, but release runs wherever teardown does, so the count is mutex-p-
// rotected. Entries are erased at zero: a table that only ever grew would itse-
// lf be the denial of service it exists to prevent.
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

// One reservation follows a socket from the accept queue through connection li-
// fetime. It is move-only and lives inline in the handoff task and then the co-
// nnection, so admission costs no heap allocation; every failure/discard path
// releases through reset() or the destructor, exactly once. The RMWs are relax-
// ed, same policy as every other gauge: RMW cannot lose an update, nothing non-
// atomic is published through the count, and the accept loop's cap check is ad-
// visory by nature (the load races the reservation by definition). The ++/-- o-
// perator forms would quietly mean seq_cst.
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
    // Reserve buffer bytes on demand (lazy buffer attach). The ceiling check
    // and the increment are one CAS so concurrent reactors cannot overshoot
    // the budget. limit == 0 means unlimited (direct reactor hosts that leave
    // reactor_settings::max_total_buffer_bytes at its default). Owner-reactor
    // only after handoff; false leaves reserved unchanged.
    bool try_reserve_bytes(size_t n, size_t limit) noexcept {
        if (n == 0 || bytes == nullptr) return true;
        size_t cur = bytes->load(std::memory_order_relaxed);
        for (;;) {
            if (limit != 0 && (cur > limit || n > limit - cur))
                return false;
            if (bytes->compare_exchange_weak(
                    cur, cur + n, std::memory_order_relaxed,
                    std::memory_order_relaxed)) break;
        }
        reserved += n;
        return true;
    }
    // Return bytes reserved by try_reserve_bytes() or the constructor. Only
    // the bytes actually still reserved are subtracted, so a repeated or
    // oversized release cannot underflow the global gauge.
    void release_bytes(size_t n) noexcept {
        if (n == 0 || reserved == 0) return;
        const size_t take = n < reserved ? n : reserved;
        if (bytes) bytes->fetch_sub(take, std::memory_order_relaxed);
        reserved -= take;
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
// and treating them alike is what put the connection's fate in the hands of `w-
// buf.empty()` at each call site -- a fact none of them said out loud.
enum class drain_outcome {
    drained,   // wbuf is empty: everything owed has reached the kernel
    stalled,   // fair-share budget spent, or EAGAIN: io_write will resume it
    dead,      // EPIPE: this socket's write direction is finished, permanently
    error,     // any other failure: fatal
};

// What the close FSM tells the reactor to do next. The FSM decides, the reacto-
// r performs the effect and feeds the result back as the next event.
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
// alone reached: there is no invariant to check because there is nothing to vi-
// olate. (The rules are listed beside the enum.) What a state carries beyond w-
// hich state it is -- a stamp, a budget -- is a payload of conn_state, absent
// from the states that cannot have it.
//
// The transition function is generated: (state, event, guard) -> (next state,
// close_action, effects). tools/conn_fsm_spec.h holds the rules, tools/gen_con-
// n_fsm.cpp derives the table from them and emits the function, the exhaustive
// test cases and docs/conn-fsm.md together, so none of the three can drift. co-
// nn_sm applies a cell and its payload effects; conn_machine owns one connecti-
// on's state and its cross-thread channel.
//
// Threading: only the owning reactor mutates the state. The phase is mirrored
// into an atomic on every transition, which is the only part other threads rea-
// d (send_to, close_connection); close_requests/close_wanted are the cross-thr-
// ead request channel into the machine and are atomics of their own.
//
// The machine decides and the reactor performs: events return a close_action (-
// and, where entering a phase implies resuming reads, a read_resume for the re-
// actor to apply), and the reactor feeds the outcome back as the next event.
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

// One queue round may be spent waiting for replies to land; the kind says whic-
// h side owns the round (see drain_input_then_close / finish_peer_closed).
enum class close_round : uint8_t { none = 0, close, peer_closed };

// What the machine needs to know about the connection's buffers to decide. Pas-
// sed in rather than reached for, which is what keeps the transitions pure.
struct conn_facts {
    bool   wbuf_empty = true;
    bool   rbuf_empty = true;
    size_t rbuf_readable = 0;
    size_t pending = 0;     // pending_bytes: reserved, not yet in the kernel
};

// An implied resume of reads, for the reactor to apply (a backend MOD, the fra-
// me-assembly deadline shift, the continuation). resumed == false means the co-
// nnection was not paused and there is nothing to apply.
struct read_resume {
    bool    resumed = false;
    int64_t paused_for_ms = 0;
};

struct close_step {
    close_action action = close_action::none;
    read_resume  resume;
};

#ifdef TCP_SERVER_CONN_FSM_VOCABULARY_ONLY
// Defined only by tools/: the generator needs the vocabulary above (the enums
// and the small structs the table is stated in) to build, and it must be able
// to build before the generated region below exists -- it is what writes it.
}  // namespace tcp_server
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

// The payloads a state carries: data, not part of which state it is, and struc-
// turally absent where the state cannot have it.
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
// Whether read-side backpressure may act: only while the read side is still ac-
// tive. A paused connection has nothing left to pause, and an eof connection h-
// as no pause transition in the generated table -- pretending it does makes pa-
// use_read() silently fail while the caller returns as if it succeeded. Not on-
// ce a close is parked either, and not inside a serving round.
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

// Apply one cell of the generated table and its payload effects. The table dec-
// ides whether a payload moves; this decides what it moves to.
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

// Take io_read away. False when it may not (already paused, peer FIN seen, clo-
// sed, parked, or inside a serving round): the caller does nothing.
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

// The I/O readiness interest set this state asks for. The only place it is der-
// ived.
inline uint32_t interest(const conn_state& s) noexcept {
    uint32_t ev = 0;
    if (s.read() == read_mode::active) ev |= io_read;
    if (s.write_armed()) ev |= io_write;
    return ev;
}

// ----- close protocol -----

// A graceful close that parks now (close_conn graceful, idle timeout). Idempot-
// ent: once closed or FINed there is nothing left to park. Entering closing re-
// sumes a paused connection -- the combination is not a state.
inline close_step on_graceful(conn_state& s, int64_t now) noexcept {
    conn_inputs in; in.now = now;
    close_step st;
    st.action = step(s, conn_event::graceful, guard::none, in,
                     &st.resume).action;
    return st;
}

// A public close (close_connection / stop_gracefully): serve buffered input fi-
// rst, so answers to already-arrived requests still reach the peer. Resumes a
// paused connection, because serving the backlog is the whole point.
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

// Bracket a serving round. A no-op outside draining/closing, where a round can-
// not exist.
inline void on_round_begin(conn_state& s) noexcept {
    // requires: reads are not paused -- on_request resumed them.
    assert(s.read() != read_mode::paused);
    step(s, conn_event::round_begin, guard::none, conn_inputs{});
}
inline void on_round_end(conn_state& s) noexcept {
    step(s, conn_event::round_end, guard::none, conn_inputs{});
}

// A serving round finished. served is the frame count, dealt the bytes this ro-
// und took off the budget.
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

// Re-decide after the input-defer hand-off failed: drain_input is off the tabl-
// e and served was > 0, so what remains is the park decision.
inline close_action on_input_defer_failed(conn_state& s) noexcept {
    // requires: on_input_drained just answered defer_drain_input.
    assert(s.budget >= 0);
    return step(s, conn_event::input_defer_failed, guard::none,
                conn_inputs{}).action;
}

// What to do after a wbuf drain. dead/error end the connection; stalled leaves
// the rest to a later io_write; drained means wbuf is empty and the close deci-
// sion (FIN or otherwise) is made by the caller.
inline close_action on_drain_result(drain_outcome r) noexcept {
    if (r == drain_outcome::error || r == drain_outcome::dead)
        return close_action::close_abort;
    if (r == drain_outcome::drained) return close_action::drain_complete;
    return close_action::none;  // stalled
}

// The peer FINed (read is already eof). A productive wbuf means it is not our
// turn yet: the caller parks, handle_write resumes this once the bytes are
// out. defer_peer_closed spends the one allowed queue round waiting for replie-
// s to land; otherwise FIN (if we are closing) or tear down.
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

// The machine a connection owns: the pure state above, its published phase, th-
// e cross-thread request channel, and a read-only view of the buffers the deci-
// sions are taken against (set once by attach()).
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
void release_buffers(connection* c) noexcept;
}

struct connection {
    uint64_t    id    = 0;
    int         fd    = -1;
    std::string peer;
    reactor* owner = nullptr;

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
    connection* read_next = nullptr;
    connection* read_prev = nullptr;
    admission_ticket admission;

    ~connection() noexcept {
        // Return pooled ring storage before the ring_buffer members run their
        // own destructors. detach() leaves them empty, so nothing is freed
        // twice. The pool accepts returns from any thread: the last shared_ptr
        // can be dropped by a caller thread.
        detail::release_buffers(this);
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

// One closed connection, held until its close callback has run. The conn is ke-
// pt here on purpose: a deferred callback must not observe a connection that h-
// as already been destroyed, and peer/reason are copied out because the caller'
// s `reason` is borrowed for that one call.
struct closed_conn {
    std::shared_ptr<connection> conn;
    uint64_t              id     = 0;
    std::string           peer;
    const char*           reason = "";
};

// ==================== Connection table ====================
// One reactor's live connections plus a one-bit-per-bucket index of where they
// are. The map is pre-sized for max_connections, so a reactor configured for f-
// ar more connections than it holds must not walk every empty bucket: the swee-
// p asks for the next populated bucket instead. Keeping the index here, on ins-
// ert and erase, is the point -- the invariant lives in one class rather than
// at every map call site. A rehash moves every bucket and invalidates the inde-
// x; the sweep's ensure() rebuilds it, and a failed rebuild leaves it unusable
// so the sweep falls back to scanning bucket by bucket.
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
// One reactor's position in a sliced deadline-sweep cycle. A cycle visits ever-
// y live connection once per tick_ms; the cursor owns where the cycle is, how
// it divides the period, when the next slice is due, and both ways to walk the
// table (the bucket index, and the bounded bucket scan used when the index is
// unusable). The table owns the storage and the index.
//
// A slice stops only at a bucket boundary. That is the finest checkpoint that
// survives between slices: the connections a slice selects are closed before t-
// he next slice runs, so no iterator into the table may outlive its slice. The
// overshoot is therefore one bucket's chain, not one slice's worth.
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
// Which bucket of the sweep's walk a connection belongs in. The five buckets u-
// sed to exist only as five push_back + continue pairs inside the walk, which
// made their priority the statement order -- readable once and testable only t-
// hrough a live reactor and a clock. Naming the outcome puts that order in one
// place that a test can call with a connection it built itself and no sockets
// at all; no suite does so today, so this stays a pure, directly callable seam
// rather than a claim that one exercises it.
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
// live config: those are read once, at the top of do_tick, and shared by the w-
// hole slice -- two connections cannot disagree about which instant it is.
struct sweep_ctx {
    int64_t now           = 0;  // ms, one clock read per slice
    int64_t cutoff        = 0;  // now - idle_timeout_ms
    int64_t linger        = 0;  // close_linger_ms
    int64_t frame_timeout = 0;  // resolved_frame_assembly_timeout_ms
    size_t  low_watermark = 0;  // read low mark, bytes
};

// `close_claimed` is the close_connection() flag already consumed by the calle-
// r: claiming it is a mutation that its owner must perform, so everything belo-
// w is a function of the connection's own state.
//
// Priority is the order of the returns. A requested close outranks the deadlin-
// e sweeps, but a connection already closing owns its own timeline: a stale cl-
// aim there is not a second close, so it falls through to the closing branch;
// a close outranks read resumption; resumption outranks the idle clock (a paus-
// ed connection is not receiving by design, and it is resumed this tick
// anyway); and the idle clock outranks the frame deadline (a quiet peer is idl-
// e, a peer still sending is stalled).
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

// ==================== What a reactor takes from its owner ====================
//
// A reactor used to hold a pointer to server and reach through it. Everything
// it takes is stated here instead, in three kinds by how often it is touched:
//
//   settings       a snapshot of the configuration, resolved once when the
//                  reactor is built. Read on the hot path.
//   collaborators  the stats sink, the application's callbacks, the run state
//                  and the fault switches: references into the owner, which
//                  outlives its reactors.
//   host           the few cold events that need the owner to act. A virtual
//                  interface is fine here; none of it is per frame.
//
// The dependency runs one way: the server builds reactors and implements the
// host; a reactor knows nothing of the server.

enum class server_life : int {
    stopped = 0, starting = 1, running = 2, stopping = 3
};

template <typename... Args>
using cb = std::function<void(Args...)>;
using message_handler_fn = cb<uint64_t, const uint8_t*, size_t>;
using conn_state_handler_fn = cb<uint64_t, const std::string&, bool>;
using close_handler_fn = cb<uint64_t, const std::string&, const char*>;

// Which owner's callback, if any, the calling thread is running inside. stop()
// from a callback can only request a stop (a thread cannot join itself), and
// that is decided by asking this. The owner is an identity, not a type, so a
// reactor can take part without knowing what owns it.
inline const void*& callback_owner_slot() noexcept {
    static thread_local const void* owner = nullptr;
    return owner;
}
inline bool in_callback_of(const void* owner) noexcept {
    return owner != nullptr && callback_owner_slot() == owner;
}
class callback_scope {
 public:
    explicit callback_scope(const void* owner) noexcept
        : previous_(callback_owner_slot()) { callback_owner_slot() = owner; }
    ~callback_scope() { callback_owner_slot() = previous_; }
    callback_scope(const callback_scope&) = delete;
    callback_scope& operator=(const callback_scope&) = delete;
 private:
    const void* previous_;
};

// The configuration a reactor reads, resolved. "0 means decide for me" fields
// are already decided, so nothing here is recomputed per frame.
struct reactor_settings {
    int     max_connections = 0;
    int     reactor_run_count = 1;
    int     tick_ms = 500;
    int     idle_timeout_ms = 120000;
    int     close_linger_ms = 5000;
    int64_t frame_assembly_timeout_ms = 0;      // resolved: never 0
    size_t  rbuf_capacity = 0;
    size_t  wbuf_capacity = 0;
    int     buffer_idle_detach_ms = 60000;
    // 0 means unlimited for direct reactor hosts; server resolves the real
    // ceiling from config::resolved_max_total_buffer().
    size_t  max_total_buffer_bytes = 0;
    size_t  max_pending_bytes = 0;
    size_t  write_budget_bytes = 0;
    size_t  read_high_watermark_bytes = 0;      // resolved
    size_t  read_low_watermark_bytes = 0;       // resolved
    size_t  socket_send_buffer_bytes = 0;
    bool    allow_unknown_frame_types = false;
    bool    latency_histograms = false;
};

// Read-only view of whether the server is running: its lifecycle reached
// running and no component has failed. Two acquire loads, as before.
struct run_view {
    const std::atomic<server_life>& life;
    const std::atomic<bool>&        failed;
    bool running() const noexcept {
        return life.load(std::memory_order_acquire) == server_life::running &&
               !failed.load(std::memory_order_acquire);
    }
};

// The fault-injection switches a reactor honours (see test_access). References
// into the owner's switches; the reactor never writes anything but to consume
// a one-shot.
struct reactor_faults {
    std::atomic<int>&  start_after;     // refuse to start once N reactors have
    std::atomic<bool>& close_enqueue;   // refuse the next close task
    std::atomic<bool>& worker;          // fail the next loop iteration
    std::atomic<int>&  worker_reactor;  // fail that reactor index's loop
};

class reactor;

// The cold-path services a reactor asks of whatever owns it.
class reactor_host {
 public:
    virtual ~reactor_host() = default;
    // A connection is registered with the reactor and may now be sent to.
    // False declines it (the reactor rolls it back).
    virtual bool connection_opened(uint64_t id,
                                   std::shared_ptr<connection> c) noexcept = 0;
    // The connection is gone from the reactor.
    virtual void connection_closed(uint64_t id) noexcept = 0;
    // The reactor's loop died; the owner decides what that means for the rest.
    virtual void reactor_failed(reactor* r) noexcept = 0;
    // A reactor (from inside a callback) asks the owner to wind down; the
    // controlling thread still has to call stop() to join.
    virtual void stop_requested() noexcept = 0;
};

// Everything a reactor is built from. Every reference member (host, stats,
// callbacks, run state, fault switches, slots) must bind to an object that
// outlives the reactor object itself -- not merely its loop(). Aggregate
// initialization of reference members does NOT extend the lifetime of a
// temporary std::function: bind named, long-lived callback objects.
struct reactor_env {
    const void*                         owner;   // non-null owner identity
    reactor_host&                       host;
    reactor_settings                    settings;
    server_stats&                       stats;
    const message_handler_fn&           message_handler;
    const conn_state_handler_fn&        state_handler;
    const close_handler_fn&             close_handler;
    run_view                            run;
    reactor_faults                      faults;
    const std::atomic<reactor_slot*>&   slots;
};

// ==================== reactor ====================
class reactor {
    friend class server;
 public:
    reactor(int idx, const reactor_env& env) noexcept
        : idx_(idx), env_(env), sweep_(conns_, env.settings.tick_ms) {}
    ~reactor() noexcept { stop(); }

    reactor(const reactor&) = delete;
    reactor& operator=(const reactor&) = delete;

    bool start() noexcept;
    void stop()  noexcept;
    // Return all completely free slab chunks to the allocator. Safe while the
    // reactor runs; live buffers are untouched.
    void trim_pools() noexcept {
        rbuf_pool_.trim(0);
        wbuf_pool_.trim(0);
    }

    // Submit through the server's lifetime barrier. A refused send requires a
    // byte-reservation rollback by the caller.
    bool submit_send(uint64_t id, std::vector<uint8_t> frame) noexcept;
    // Single-connection handoff for isolated reactor hosts (and tests).
    bool submit_new_connection(fd_guard fd, std::string peer, uint64_t id,
                               admission_ticket admission) noexcept;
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
    static reactor* current() noexcept { return current_; }
    // Try to write a DATA frame straight into the connection's wbuf. Only valid
    // on the owning reactor thread. expected is the server send_to() was called
    // on: two servers in one process share reactor threads and connection ids,
    // so a mismatch must take the slow path, not this map.
    // Returns false when the id is not in this reactor's map, or when wbuf has
    // no room right now (the caller then takes the queued path, which owns the
    // backpressure accounting).
    bool try_send_local(const void* expected, uint64_t id,
                      const void* data, size_t len,
                      send_result* out) noexcept;

    int idx() const noexcept { return idx_; }

    // Buffer-pool returns. Called from connection's destructor, possibly on
    // a caller thread; buffer_pool takes its own lock.
    void release_rbuf(uint8_t* p) noexcept { rbuf_pool_.release(p); }
    void release_wbuf(uint8_t* p) noexcept { wbuf_pool_.release(p); }

 private:
    inline static thread_local reactor* current_ = nullptr;
    void loop() noexcept;
    void wakeup() noexcept;
    void drain_wakeup() noexcept;
    // Runs up to k_task_budget queued tasks. Returns true while active work
    // remains for the next loop iteration, so the caller does not sleep.
    bool process_pending() noexcept;
    bool has_active_work() const noexcept {
        return active_conns_pos_ < active_conns_.size() ||
               active_tasks_pos_ < active_tasks_.size();
    }
    // Returns the number of frames this call parsed and served (PING and PONG
    // included, since a PING produces a PONG). Zero means the read produced no
    // work at all, which drain_input_then_close() uses to tell "the peer asked
    // for nothing more" from "answers are queued behind us".
    int  handle_read(connection* c) noexcept;
    // Serve a readable connection and put its replies on the wire before the
    // reactor moves to the next one (see the definition).
    void serve_readable(connection* c) noexcept;
    void handle_write(connection* c) noexcept;
    // Attach the write buffer on first use; false means pool allocation failed.
    bool ensure_wbuf(connection* c) noexcept;
    // Attach the read buffer on first read; false means pool allocation failed.
    bool ensure_rbuf(connection* c) noexcept;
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
    void park_close(connection* c, const char* reason) noexcept;
    bool try_begin_write_shutdown(connection* c) noexcept;
    // A graceful close asked for while the peer's request is still unread:
    // reads and answers it before the FIN goes out. See the definition for why
    // the FIN has to wait a queue round, and why it waits at most one.
    void drain_input_then_close(connection* c) noexcept;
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
    void pause_read(connection* c) noexcept;
    void resume_read(connection* c) noexcept;
    void apply_resume(connection* c, const read_resume& r) noexcept;
    void maybe_resume_read(connection* c) noexcept;
    void do_tick() noexcept;
    void do_tick_impl();
    drain_outcome drain_wbuf(connection* c) noexcept;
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
    using task_dispatch = void (*)(reactor*, queue_task&) noexcept;
    using dispatch_table =
        std::array<task_dispatch, std::variant_size_v<queue_task>>;
    template <size_t I>
    static void dispatch_task(reactor* self, queue_task& task) noexcept {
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
    reactor_env env_;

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
    // One loop iteration runs at most this many queued tasks, shared by the
    // connection and general-task batches. Bounds task-queue work the same way
    // the read-continuation budget bounds parsing, so a reply flood cannot
    // delay I/O events, close callbacks or sweep slices indefinitely.
    static constexpr size_t k_task_budget = 64;
    size_t pending_task_cap_ = k_min_pending_tasks;
    size_t data_task_cap_ = k_min_pending_tasks - k_control_task_reserve;
    std::mutex              pending_mutex_;
    std::vector<timed_task> pending_tasks_;
    std::vector<timed_task> active_tasks_;
    std::vector<new_conn_task> pending_conns_;
    std::vector<new_conn_task> active_conns_;
    // Active batches are consumed by cursor so a budget stop keeps the
    // remaining tasks in order for the next iteration.
    size_t active_conns_pos_ = 0;
    size_t active_tasks_pos_ = 0;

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
};

inline void detail::release_buffers(connection* c) noexcept {
    if (!c || !c->owner) return;
    const size_t rcap = c->rbuf.capacity();
    const size_t wcap = c->wbuf.capacity();
    c->owner->release_rbuf(c->rbuf.detach());
    c->owner->release_wbuf(c->wbuf.detach());
    c->admission.release_bytes(rcap);
    c->admission.release_bytes(wcap);
}

// Defined after the class: GCC will not instantiate a member-function template
// from an in-class initializer. Inline so every translation unit that includes
// the header shares one definition.
inline constexpr reactor::dispatch_table reactor::k_task_dispatch = (
    reactor::make_task_dispatch(std::make_index_sequence<
        std::variant_size_v<reactor::queue_task>>{}));

// Accepted sockets inherit these options from the listening socket on Linux. S-
// etting them once on the listener removes five setsockopts from the accept ho-
// t path; POSIX leaves option inheritance implementation-defined, so prepare_a-
// ccept() probes the first admitted socket and falls back to per-connection ca-
// lls when the socket did not inherit them.
inline void apply_accept_options(int fd) noexcept {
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

inline bool accept_options_inherited(int fd) noexcept {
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
// 64 bits are the peer's to choose, and a full-address key hands anyone with o-
// ne /64 a fresh slot per connection. A link-local scope suffix ("%eth0") name-
// s an interface, not an address, so it is cut before parsing. getnameinfo and
// allocation failure both leave the "unknown" keys, which the cap then treats
// as one peer. A null ip_key skips the per-IP key entirely, which is the defau-
// lt when no cap is configured. Not noexcept on purpose: if resetting the keys
// after a failed assignment itself throws, the accept loop's catch must see it
// and reject the connection rather than have std::terminate take every connect-
// ion with it.
inline void format_peer(const struct sockaddr_storage& ss,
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

// ==================== handler_pool ====================
//
// Runs application work off the reactor threads. The server used to carry this
// as eight data members and one method among fifty-odd others. Tasks submitted
// for one connection run in submission order and never concurrently; tasks for
// different connections run in parallel. The queue is bounded: offload()
// returns false when it is full or the pool is not running. stop() drops what
// is still queued. Workers run inside a callback_scope for the owner, so a
// task may call the owner's stop() (which then only requests a stop). Calling
// pool.stop() from its own task likewise only requests stop; a later external
// stop() must do the join, so destruction must also happen off the pool.
class handler_pool {
 public:
    explicit handler_pool(const void* owner) noexcept : owner_(owner) {}
    ~handler_pool() { stop(); }
    handler_pool(const handler_pool&) = delete;
    handler_pool& operator=(const handler_pool&) = delete;

    bool start(int threads, size_t queue_limit) noexcept;
    void stop() noexcept;
    bool offload(uint64_t conn_id, std::function<void()> fn) noexcept;

    bool running() const noexcept {
        return running_.load(std::memory_order_acquire);
    }
    size_t queued() const noexcept {
        return queued_.load(std::memory_order_relaxed);
    }

 private:
    void worker() noexcept;

    struct handler_conn {
        uint64_t id = 0;
        std::deque<std::function<void()>> queue;
        bool active = false;
        bool in_ready = false;
        handler_conn* next_ready = nullptr;
    };

    const void*              owner_;
    size_t                   queue_limit_ = 0;
    std::vector<std::thread> threads_;
    std::mutex               mutex_;
    std::condition_variable  cv_;
    std::unordered_map<uint64_t, handler_conn> queues_;
    handler_conn*            ready_head_ = nullptr;
    handler_conn*            ready_tail_ = nullptr;
    std::atomic<bool>        running_{false};
    std::atomic<size_t>      queued_{0};
};

inline bool handler_pool::start(int threads, size_t queue_limit) noexcept {
    if (threads <= 0) return true;
    std::unique_lock<std::mutex> lk(mutex_);
    if (running_.load(std::memory_order_acquire) || !threads_.empty())
        return false;
    queue_limit_ = queue_limit;
    running_.store(true, std::memory_order_release);
    try {
        threads_.reserve(static_cast<size_t>(threads));
        for (int i = 0; i < threads; ++i)
            threads_.emplace_back([this] { worker(); });
        return true;
    } catch (...) {
        running_.store(false, std::memory_order_release);
        cv_.notify_all();
        lk.unlock();
        stop();
        return false;
    }
}

inline void handler_pool::stop() noexcept {
    {
        std::lock_guard<std::mutex> lk(mutex_);
        running_.store(false, std::memory_order_release);
        for (const auto& t : threads_) {
            if (t.joinable() && t.get_id() == std::this_thread::get_id()) {
                // A pool worker cannot join itself (and threads_.clear()
                // would still destroy a joinable thread). Leave thread
                // objects in place for an external stop() to join; exit
                // after task() returns because running_ is now false.
                cv_.notify_all();
                return;
            }
        }
    }
    cv_.notify_all();
    for (auto& t : threads_) {
        if (t.joinable()) t.join();
    }
    threads_.clear();
    {
        std::lock_guard<std::mutex> lk(mutex_);
        queues_.clear();
        ready_head_ = ready_tail_ = nullptr;
        queued_.store(0, std::memory_order_relaxed);
    }
}

inline void handler_pool::worker() noexcept {
    for (;;) {
        std::function<void()> task;
        uint64_t conn_id = 0;
        {
            std::unique_lock<std::mutex> lk(mutex_);
            cv_.wait(lk, [this] {
                return !running_.load(std::memory_order_acquire) ||
                       ready_head_ != nullptr;
            });
            if (!running_.load(std::memory_order_acquire)) return;
            handler_conn* hc = ready_head_;
            if (hc == nullptr) continue;
            ready_head_ = hc->next_ready;
            if (ready_head_ == nullptr) ready_tail_ = nullptr;
            hc->next_ready = nullptr;
            hc->in_ready = false;
            if (hc->queue.empty()) continue;
            task = std::move(hc->queue.front());
            hc->queue.pop_front();
            hc->active = true;
            conn_id = hc->id;
            queued_.fetch_sub(1, std::memory_order_relaxed);
        }
        {
            callback_scope scope(owner_);
            try {
                task();
            } catch (...) {
                // An offloaded task must not kill a pool worker; the same "do
                // not throw" contract as an inline handler.
            }
        }
        {
            std::lock_guard<std::mutex> lk(mutex_);
            auto it = queues_.find(conn_id);
            if (it != queues_.end()) {
                handler_conn& hc = it->second;
                hc.active = false;
                if (!hc.queue.empty()) {
                    if (!hc.in_ready) {
                        hc.in_ready = true;
                        hc.next_ready = nullptr;
                        if (ready_tail_ != nullptr)
                            ready_tail_->next_ready = &hc;
                        else
                            ready_head_ = &hc;
                        ready_tail_ = &hc;
                    }
                } else if (!hc.in_ready) {
                    queues_.erase(it);
                }
            }
        }
        cv_.notify_one();
    }
}

inline bool handler_pool::offload(uint64_t conn_id,
                                  std::function<void()> fn) noexcept {
    if (!running_.load(std::memory_order_acquire)) return false;
    bool inserted = false;
    try {
        std::lock_guard<std::mutex> lk(mutex_);
        if (!running_.load(std::memory_order_acquire)) return false;
        if (queued_.load(std::memory_order_relaxed) >= queue_limit_) {
            return false;
        }
        auto res = queues_.try_emplace(conn_id);
        inserted = res.second;
        handler_conn& hc = res.first->second;
        hc.id = conn_id;
        hc.queue.push_back(std::move(fn));
        queued_.fetch_add(1, std::memory_order_relaxed);
        if (!hc.active && !hc.in_ready) {
            hc.in_ready = true;
            hc.next_ready = nullptr;
            if (ready_tail_ != nullptr)
                ready_tail_->next_ready = &hc;
            else
                ready_head_ = &hc;
            ready_tail_ = &hc;
            cv_.notify_one();
        }
        return true;
    } catch (...) {
        if (inserted) {
            std::lock_guard<std::mutex> lk(mutex_);
            auto it = queues_.find(conn_id);
            if (it != queues_.end() && it->second.queue.empty())
                queues_.erase(it);
        }
        return false;
    }
}

// ==================== server ====================
class server : private reactor_host {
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
    // has returned; ~server names the violation if it happens.
    using message_handler = message_handler_fn;
    using conn_state_handler = conn_state_handler_fn;
    using close_handler = close_handler_fn;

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
        // Ceiling on the buffer bytes attached connections may reserve. 0 means
        // max_connections * (rbuf_capacity + wbuf_capacity). Buffers attach
        // lazily (rbuf on first read, wbuf on first send), so an idle
        // connection reserves 0 bytes and this bounds the active working set,
        // not the connection count. start() refuses a value smaller than one
        // connection's full buffers and warns when fewer full-buffer
        // connections fit than max_connections.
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
        int         stall_timeout_ms = 0;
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
        // Both data buffers are attached on first use: rbuf on the first read,
        // wbuf on the first send. buffer_idle_detach_ms returns an empty
        // buffer to its pool after this long without inbound or drain
        // activity; 0 keeps attached buffers for the connection's lifetime.
        // A detached buffer is re-attached on demand.
        int         buffer_idle_detach_ms = 60000;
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
        // before drain_wbuf() returns and the reactor moves on, so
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
        size_t resolved_read_high_watermark() const noexcept {
            if (read_high_watermark_bytes > 0) return read_high_watermark_bytes;
            // start() clamps max_pending_bytes to wbuf_capacity; resolve
            // against the same effective ceiling callers will actually get.
            const size_t maxp = std::min(max_pending_bytes, wbuf_capacity);
            size_t high = maxp - maxp / 4;
            if (high == 0) high = maxp;
            return high;
        }
        size_t resolved_read_low_watermark() const noexcept {
            if (read_low_watermark_bytes > 0) return read_low_watermark_bytes;
            const size_t high = resolved_read_high_watermark();
            const size_t low = high / 2;
            return low > 0 ? low : high;
        }

        // Buffer bytes one connection reserves, and the global ceiling they
        // are admitted against. The product saturates instead of wrapping: a
        // wrapped budget would be a small number that rejects everything.
        size_t conn_buffer_bytes() const noexcept {
            return rbuf_capacity + wbuf_capacity;
        }
        size_t resolved_max_total_buffer() const noexcept {
            if (max_total_buffer_bytes > 0) return max_total_buffer_bytes;
            const size_t per = conn_buffer_bytes();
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

    explicit server(config cfg) noexcept : cfg_(std::move(cfg)) {}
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
        "[fatal] server destroyed from inside its own "
        "callback.\n"
        "  stop() cannot join the calling thread, so the accept/worker "
        "threads\n"
        "  are still joinable and std::thread::~thread is about to "
        "terminate.\n"
        "  Call stop() from the controlling thread, and release the last "
        "owner\n"
        "  only after it has returned.\n";
    ~server() noexcept {
        if (in_callback_of(this)) {
            std::fprintf(stderr, k_fatal_error);
            std::fflush(stderr);
            std::abort();
        }
        stop();
    }

    server(const server&) = delete;
    server& operator=(const server&) = delete;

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

    size_t conn_count() const noexcept;
    // Snapshot of every live connection id. It allocates once per shard, so
    // bad_alloc reaches the caller (reactor_stats() also allocates its result
    // vector and can throw for the same reason). stop_gracefully() calls it
    // from a noexcept function on a 10ms loop, and catches the exception there
    // so a bad_alloc falls through to stop() and a returned false rather than
    // terminating the process.
    std::vector<uint64_t> conn_ids() const;

    // Return completely free slab chunks in every reactor's rbuf/wbuf pool to
    // the allocator. Live buffers are untouched; a later attach reallocates on
    // demand. Takes the lifecycle mutex on a try-lock basis: returns without
    // trimming when start()/stop() is in progress.
    void trim_buffer_pools() noexcept;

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

 private:
    // reactor internal interface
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
    using life = server_life;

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
            // callback's (reactor::stop() routes a stop from inside a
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

    // start()'s phases. validate_start_config() resolves and checks the
    // configuration, leaving the lifecycle at stopped when it refuses. The
    // resource phases are undone by rollback_start(); start_rollback runs that
    // undo on any exit between the first acquired resource and success.
    bool validate_start_config() noexcept;
    void warn_deadline_granularity() noexcept;
    void warn_fd_ceiling() noexcept;
    bool start_reactors(int n_reactors) noexcept;
    bool start_threads() noexcept;
    void rollback_start() noexcept;
    struct start_rollback {
        explicit start_rollback(server* s) noexcept
            : owner(s) {}
        start_rollback(const start_rollback&) = delete;
        start_rollback& operator=(const start_rollback&) = delete;
        start_rollback(start_rollback&&) = delete;
        start_rollback& operator=(start_rollback&&) = delete;
        ~start_rollback() { if (armed) owner->rollback_start(); }
        void dismiss() noexcept { armed = false; }
        server* owner;
        bool armed = true;
    };

    // ---- reactor_host: cold-path services reactors ask of their owner ----
    bool connection_opened(uint64_t id,
                           std::shared_ptr<connection> c) noexcept override {
        return on_connection_opened(id, std::move(c));
    }
    void connection_closed(uint64_t id) noexcept override {
        on_connection_closed(id);
    }
    void reactor_failed(reactor* r) noexcept override {
        on_reactor_failed(r);
    }
    void stop_requested() noexcept override { request_stop(); }
    reactor_settings make_reactor_settings() const noexcept;
    reactor_env make_reactor_env() noexcept;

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
    accept_batch_outcome accept_round() noexcept;
    bool        open_accept_fds() noexcept;
    void        close_accept_fds() noexcept;
    enum class accept_salvage { progress, backoff, stop };
    accept_salvage salvage_fd_exhaustion(int accept_errno) noexcept;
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
    bool prepare_accept(accept_pending& entry, reactor*& target,
                        reactor::new_conn_task& out) noexcept;
    void flush_accept_batch(accept_pending* batch, int count) noexcept;
    struct accept_cleanup {
        server* owner;
        ~accept_cleanup() { owner->close_accept_fds(); }
    };
    reactor* pick_reactor() noexcept;
    // Called by a reactor whose loop is leaving through a failure. Marks the
    // reactor quarantined, counts it, and stops the server only when it was the
    // last live one. The accept thread is woken so it reaps the dead reactor
    // promptly. Exactly one call per failed reactor: the loop has one catch and
    // one non-EINTR epoll_wait exit, and both break out.
    void on_reactor_failed(reactor* r) noexcept;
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
    // waited out (see salvage_fd_exhaustion). Created by
    // open_accept_fds() under accept_fd_mutex_, accept-thread-owned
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
    std::vector<reactor::new_conn_task> accept_conn_batch_;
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
    // Covers publication, wake writes, and fd teardown.
    std::mutex accept_fd_mutex_;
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
    size_t                       conn_buffer_bytes_ = 0;
    size_t                       max_buffer_bytes_ = 0;
    std::shared_ptr<ip_admission> ip_table_;

    std::vector<std::unique_ptr<reactor>> reactors_;
    std::thread                              accept_thread_;

    // The offload pool (config::handler_threads); a no-op when 0.
    handler_pool handlers_{this};

    server_stats      stats_;
    message_handler   msg_handler_;
    conn_state_handler state_handler_;
    close_handler     close_handler_;
};

// ====================================================================
//                         reactor implementation
// ====================================================================

inline bool reactor::start() noexcept {
    if (env_.faults.start_after.load(
            std::memory_order_relaxed) >= 0) {
        if (env_.faults.start_after.fetch_sub(
                1, std::memory_order_relaxed) == 0) {
            env_.faults.start_after.store(
                -1, std::memory_order_relaxed);
            return false;
        }
    }
    if (running_.exchange(true)) return true;

    reactor_slot* slots =
        env_.slots.load(std::memory_order_acquire);
    slot_ = slots ? &slots[idx_] : nullptr;

    if (!io_.open(REACTOR_WAKE_TAG)) {
        running_.store(false); return false;
    }

    // Taken from the construction-time settings snapshot: the server resolves
    // and publishes reactor_run_count_ in ensure_reactor_slots() before
    // start_reactors() constructs these reactors, so the snapshot already
    // reflects the run count this server actually started (including any
    // resolved_reactor_count_for_test_ override), not a fresh config
    // resolution that would shrink every queue below its intended share.
    const size_t run_reactors = std::max<size_t>(
        1, env_.settings.reactor_run_count);
    const size_t share =
        static_cast<size_t>(env_.settings.max_connections) / run_reactors;
    pending_task_cap_ = std::max(k_min_pending_tasks, share * 4);
    data_task_cap_ = pending_task_cap_ - k_control_task_reserve;
    // Fixed for this run; all connections on this reactor share two sizes.
    rbuf_pool_.init(env_.settings.rbuf_capacity);
    wbuf_pool_.init(env_.settings.wbuf_capacity);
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

inline void reactor::stop() noexcept {
    if (in_callback_of(env_.owner)) {
        env_.host.stop_requested(); return;
    }
    {
        std::lock_guard<std::mutex> lk(pending_mutex_);
        running_.store(false);
        wakeup();
    }
    if (thread_.joinable()) thread_.join();
    cleanup();
    std::lock_guard<std::mutex> lk(pending_mutex_);
    io_.close();
}

inline void reactor::cleanup(const char* reason) noexcept {
    callback_scope callbacks(env_.owner);
    // Discard waiting tasks. A new_conn_task's fd_guard closes an unclaimed
    // socket and its admission ticket releases the reservation; a send_task's
    // frame vector is freed with the task.
    {
        std::lock_guard<std::mutex> lk(pending_mutex_);
        env_.stats.pending_tasks_depth.fetch_sub(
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

    while (!conns_.empty()) {
        // Shutdown cannot wait out anyone's half-close -- the reactor is
        // leaving and there is no thread left to deliver a parked connection's
        // last bytes. Abort explicitly, and account the undelivered bytes as
        // drops rather than pretending they went out.
        std::shared_ptr<connection> c = conns_.begin()->second;
        close_conn(c.get(), reason, false);
    }
    flush_close_callbacks();
    active_tasks_.clear();
    active_conns_.clear();
    active_tasks_pos_ = 0;
    active_conns_pos_ = 0;
    conns_.clear();
    // The slot is read by operators after a stop/quarantine; leaving the last
    // published count behind reports connections that no longer exist.
    if (slot_) slot_->connections.store(0, std::memory_order_relaxed);
}

inline void reactor::wakeup() noexcept {
    io_.wake();
}

inline void reactor::drain_wakeup() noexcept {
    io_.drain_wake();
}

// Runs the queued cross-thread tasks and delivers the close notifications they
// produce. The per-task flush is what lets a callback's stop() take effect bef-
// ore the rest of the batch, and keeps a close notification from waiting behin-
// d unrelated tasks. The final flush is unconditional: a callback run by the e-
// vent-dispatch flush can synchronously tear down another connection (send_to'-
// s fast path failing epoll_ctl), and that notification must not wait for the
// next loop iteration. One batch is delivered per flush; a callback that close-
// s yet another connection defers that new notification to the next pass, rath-
// er than looping inside this one.
inline bool reactor::process_pending() noexcept {
    // A budget stop leaves the remainder in the active vectors. Do not swap a
    // newer batch in front of it: older tasks must keep their FIFO order.
    if (!has_active_work()) {
        active_conns_.clear();
        active_tasks_.clear();
        active_conns_pos_ = 0;
        active_tasks_pos_ = 0;
        std::lock_guard<std::mutex> lk(pending_mutex_);
        if (!pending_tasks_.empty())
            active_tasks_.swap(pending_tasks_);
        if (!pending_conns_.empty())
            active_conns_.swap(pending_conns_);
        const size_t moved = active_tasks_.size() + active_conns_.size();
        if (moved != 0)
            env_.stats.pending_tasks_depth.fetch_sub(
                moved, std::memory_order_relaxed);
    }
    size_t budget = k_task_budget;
    // When general tasks are also waiting, cap connection tasks at half the
    // budget so a sustained accept stream cannot starve sends/closes.
    const size_t conn_budget =
        active_tasks_pos_ < active_tasks_.size() ? k_task_budget / 2
                                                 : k_task_budget;
    size_t conn_used = 0;
    while (active_conns_pos_ < active_conns_.size() && budget > 0 &&
           conn_used < conn_budget) {
        if (!running_.load() || !env_.run.running()) break;
        {
            new_conn_task& c = active_conns_[active_conns_pos_++];
            detail::latency_sample sample(
                env_.settings.latency_histograms
                    ? &env_.stats.queue_wait_us : nullptr,
                c.enqueued_at);
            handle_task(c);
        }
        --budget;
        ++conn_used;
        flush_close_callbacks();
    }
    if (active_conns_pos_ == active_conns_.size()) {
        active_conns_.clear();
        active_conns_pos_ = 0;
    }
    // The tasks left after a stop are dropped with their send_task frames;
    // their pending_bytes reservations are not returned (cleanup() explains
    // why that cannot leak and is not counted). The same stop drops remaining
    // connection tasks, whose fd_guard and ticket clean up on destruction.
    while (budget > 0 && active_tasks_pos_ < active_tasks_.size()) {
        if (!running_.load() || !env_.run.running()) break;
        {
            timed_task& t = active_tasks_[active_tasks_pos_++];
            detail::latency_sample sample(
                env_.settings.latency_histograms
                    ? &env_.stats.queue_wait_us : nullptr,
                t.enqueued_at);
            // One indirect call through the table, indexed by the alternative.
            k_task_dispatch[t.task.index()](this, t.task);
        }
        --budget;
        flush_close_callbacks();
    }
    if (active_tasks_pos_ == active_tasks_.size()) {
        active_tasks_.clear();
        active_tasks_pos_ = 0;
    }
    if (!running_.load() || !env_.run.running()) {
        active_conns_.clear();
        active_tasks_.clear();
        active_conns_pos_ = 0;
        active_tasks_pos_ = 0;
    }
    flush_close_callbacks();
    if (has_active_work()) return true;
    // A new batch may have arrived while the previous active batch was being
    // processed; its eventfd wakeup may already have been consumed in this
    // loop iteration, so the caller must not sleep before checking it.
    std::lock_guard<std::mutex> lk(pending_mutex_);
    return !pending_tasks_.empty() || !pending_conns_.empty();
}

inline bool reactor::enqueue(queue_task task) noexcept {
    // A reply flood stops at data_task_cap_; close/drain/park and
    // new-connection tasks may use the reserved slots up to the full cap.
    // Submission order within the task queue (answer, then close) is unchanged.
    // Both caps are written before this reactor's thread starts and never
    // change while it runs, so reading them here, outside the mutex, is safe.
    const size_t cap = std::holds_alternative<send_task>(task)
                           ? data_task_cap_ : pending_task_cap_;
    {
        std::lock_guard<std::mutex> lk(pending_mutex_);
        if (!running_.load() || !env_.run.running() ||
            pending_tasks_.size() + pending_conns_.size() >= cap) {
            env_.stats.queue_drops.fetch_add(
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
        const auto stamp = env_.settings.latency_histograms
                               ? std::chrono::steady_clock::now()
                               : std::chrono::steady_clock::time_point{};
        pending_tasks_.emplace_back(timed_task{std::move(task), stamp});
        env_.stats.pending_tasks_total.fetch_add(
            1, std::memory_order_relaxed);
        env_.stats.pending_tasks_depth.fetch_add(
            1, std::memory_order_relaxed);
        // Serialize notification with stop's descriptor cleanup. No producer
        // touches the backend wake fd after releasing this lock.
        if (was_empty) wakeup();
    }
    return true;
}

inline size_t reactor::submit_new_connections(
        new_conn_task* tasks, size_t count) noexcept {
    if (count == 0) return 0;
    std::lock_guard<std::mutex> lk(pending_mutex_);
    if (!running_.load() || !env_.run.running()) {
        env_.stats.queue_drops.fetch_add(
            count, std::memory_order_relaxed);
        return 0;
    }
    const size_t total = pending_tasks_.size() + pending_conns_.size();
    const size_t room =
        total < pending_task_cap_ ? pending_task_cap_ - total : 0;
    const size_t queued = std::min(count, room);
    if (queued == 0) {
        env_.stats.queue_drops.fetch_add(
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
        env_.stats.queue_drops.fetch_add(
            count, std::memory_order_relaxed);
        return 0;
    }
    const bool was_empty =
        pending_tasks_.empty() && pending_conns_.empty();
    const auto stamp = env_.settings.latency_histograms
                           ? std::chrono::steady_clock::now()
                           : std::chrono::steady_clock::time_point{};
    for (size_t i = 0; i < queued; ++i) {
        tasks[i].enqueued_at = stamp;
        pending_conns_.emplace_back(std::move(tasks[i]));
    }
    if (count > queued)
        env_.stats.queue_drops.fetch_add(
            count - queued, std::memory_order_relaxed);
    env_.stats.pending_tasks_total.fetch_add(
        queued, std::memory_order_relaxed);
    env_.stats.pending_tasks_depth.fetch_add(
        queued, std::memory_order_relaxed);
    // Serialize notification with stop's descriptor cleanup. No producer
    // touches the backend wake fd after releasing this lock.
    if (was_empty) wakeup();
    return queued;
}

inline bool reactor::submit_new_connection(
        fd_guard fd, std::string peer, uint64_t id,
        admission_ticket admission) noexcept {
    new_conn_task t;
    t.fd = std::move(fd);
    t.peer = std::move(peer);
    t.id = id;
    t.admission = std::move(admission);
    t.accepted_ms = now_ms();
    return submit_new_connections(&t, 1) == 1;
}

inline void reactor::handle_task(new_conn_task& t) noexcept {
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
        c->sm.attach(&c->wbuf, &c->rbuf, &c->pending_bytes);

        if (io_.add(t.fd.fd, io_read, t.id) < 0) {
            env_.stats.epoll_ctl_errors.fetch_add(
                1, std::memory_order_relaxed);
            env_.stats.rejected.fetch_add(
                1, std::memory_order_relaxed);
            return;  // The task's fd_guard closes the descriptor.
        }
        c->fd = t.fd.release();
        c->registered_events = io_read;   // what the ADD above registered
        if (env_.settings.socket_send_buffer_bytes > 0) {
            const size_t asked = env_.settings.socket_send_buffer_bytes;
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
            env_.stats.rejected.fetch_add(
                1, std::memory_order_relaxed);
            return;
        }
        if (!env_.host.connection_opened(t.id, c)) {
            discard_rejected_conn(c.get());
            env_.stats.rejected.fetch_add(
                1, std::memory_order_relaxed);
            return;
        }
        // Counted only once the socket is fully owned by both maps: an accepted
        // client must not inflate accepted when the reactor then rejects it,
        // otherwise accepted - closed stops matching reality.
        env_.stats.accepted.fetch_add(
            1, std::memory_order_relaxed);

        // Nothing after this line may count rejected. Every earlier failure
        // returns while the socket is still unregistered or rolls back
        // through discard_rejected_conn(); from here the connection is in both
        // maps, owns its epoll registration, answers conn_count(), can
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
        auto& sh = env_.state_handler;
        if (sh) {
            try {
                sh(t.id, c->peer, true);
            } catch (...) {
                // See above: nothing to undo, nothing to count.
            }
        }
    } catch (...) {
        // Before registration, the task's fd_guard closes the socket.
        env_.stats.rejected.fetch_add(
            1, std::memory_order_relaxed);
    }
}

inline bool reactor::submit_send(uint64_t id,
                                   std::vector<uint8_t> frame) noexcept {
    return enqueue(queue_task{send_task{id, std::move(frame)}});
}

inline void reactor::handle_task(send_task& task) noexcept {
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
        env_.stats.bytes_dropped.fetch_add(
            f.size(), std::memory_order_relaxed);
        env_.stats.queue_drops.fetch_add(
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
    if (c->sm.refuses_sends()) {
        c->pending_bytes.fetch_sub(f.size(), std::memory_order_relaxed);
        // One refusal, two questions, two counters: how many replies never went
        // out (queue_drops) and how much data the peer never received
        // (bytes_dropped). Recording whichever one this branch happened to
        // reach made the two incomparable across a close -- the same event
        // would show up as a frame drop or a byte drop depending on whether the
        // teardown had finished yet.
        env_.stats.bytes_dropped.fetch_add(
            f.size(), std::memory_order_relaxed);
        env_.stats.queue_drops.fetch_add(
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
    // A detached wbuf is attached on first use, so an idle connection that
    // never sends holds no write buffer. Pool allocation failure is reported
    // as a refusal, never as a partially attached buffer.
    if (!ensure_wbuf(c)) {
        c->pending_bytes.fetch_sub(f.size(), std::memory_order_relaxed);
        env_.stats.bytes_dropped.fetch_add(
            f.size(), std::memory_order_relaxed);
        env_.stats.queue_drops.fetch_add(
            1, std::memory_order_relaxed);
        maybe_resume_read(c);
        return;
    }
    if (c->wbuf.writable() < f.size()) {
        c->pending_bytes.fetch_sub(f.size(), std::memory_order_relaxed);
        env_.stats.bytes_dropped.fetch_add(
            f.size(), std::memory_order_relaxed);
        env_.stats.queue_drops.fetch_add(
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
    // kernel (see drain_wbuf), the same point as bytes_sent.
    arm_write(c);
}

inline bool reactor::ensure_wbuf(connection* c) noexcept {
    if (c->wbuf.capacity() != 0) return true;
    const size_t cap = env_.settings.wbuf_capacity;
    if (!c->admission.try_reserve_bytes(
            cap, env_.settings.max_total_buffer_bytes)) {
        env_.stats.buffer_budget_rejections.fetch_add(
            1, std::memory_order_relaxed);
        return false;
    }
    try {
        c->wbuf.attach(wbuf_pool_.acquire(), cap);
        return true;
    } catch (...) {
        c->admission.release_bytes(cap);
        return false;
    }
}

inline bool reactor::ensure_rbuf(connection* c) noexcept {
    if (c->rbuf.capacity() != 0) return true;
    const size_t cap = env_.settings.rbuf_capacity;
    if (!c->admission.try_reserve_bytes(
            cap, env_.settings.max_total_buffer_bytes)) {
        env_.stats.buffer_budget_rejections.fetch_add(
            1, std::memory_order_relaxed);
        return false;
    }
    try {
        c->rbuf.attach(rbuf_pool_.acquire(), cap);
        return true;
    } catch (...) {
        c->admission.release_bytes(cap);
        return false;
    }
}

// The owner-thread half of send_to(). A message handler already runs on the re-
// actor that owns the connection, so the frame can go into wbuf without the gl-
// obal submission/connection locks, the task queue, its eventfd wakeup, or the
// frame vector the queued path allocates. The queue is still the only path for
// application threads and for connections owned by another reactor.
inline bool reactor::try_send_local(const void* expected,
                                     uint64_t id, const void* data, size_t len,
                                     send_result* out) noexcept {
    if (env_.owner != expected) return false;   // another owner's thread
    auto it = conns_.find(id);
    if (it == conns_.end()) return false;   // another reactor owns it

    connection* c = it->second.get();
    if (c->sm.refuses_sends()) {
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
    if (!ensure_wbuf(c)) {
        env_.stats.bytes_dropped.fetch_add(
            frame_size, std::memory_order_relaxed);
        env_.stats.queue_drops.fetch_add(
            1, std::memory_order_relaxed);
        *out = send_result::overloaded;
        return true;
    }
    // No room now: take the queued path, which reserves the frame and lets the
    // task decide later. That is what preserves the existing backpressure
    // accounting for a full wbuf.
    if (c->wbuf.writable() < frame_size) return false;

    size_t old = c->pending_bytes.load(std::memory_order_relaxed);
    for (;;) {
        if (old > env_.settings.max_pending_bytes ||
            frame_size > env_.settings.max_pending_bytes - old) {
            env_.stats.queue_drops.fetch_add(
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
    arm_write(c);
    *out = send_result::ok;
    return true;
}

inline bool reactor::submit_close(uint64_t id) noexcept {
    if (env_.faults.close_enqueue.load(std::memory_order_relaxed)) {
        env_.faults.close_enqueue.store(
            false, std::memory_order_relaxed);
        return false;
    }
    return enqueue(queue_task{close_task{id}});
}

inline void reactor::handle_task(close_task& task) noexcept {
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
        if (c->sm.closing() || c->sm.closed()) return;
        // Default (graceful): this is an application-level "we are done", so
        // the reply queued just before it must still reach the peer -- and so
        // must answers to requests the peer already sent but this reactor has
        // not read yet.
        drain_input_then_close(c.get());
    }
}

inline void reactor::handle_task(finish_peer_closed_task& task) noexcept {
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

inline void reactor::handle_task(drain_input_task& task) noexcept {
    auto it = conns_.find(task.id);
    if (it == conns_.end()) return;
    // Same reason as close_task above: the drain can reach teardown_closed(),
    // whose notification allocation may fail, and this frame must still own
    // the connection while drain_input_then_close() reads it (R9-1).
    std::shared_ptr<connection> keep = it->second;
    drain_input_then_close(keep.get());
}

inline void reactor::handle_task(park_close_task& task) noexcept {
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

// The one place that turns the connection's interest state into a backend regi-
// stration. Every writer goes through it, or a pause can be silently undone: a-
// rm_write used to set io_read unconditionally, and resume_read on a peer-FIN'-
// d parked socket would restore the busy-poll the park is there to avoid. fail_
// reason names the caller for the epoll_ctl_errors close.
inline void reactor::apply_interest(connection* c,
                                        const char* fail_reason) noexcept {
    if (c->fd < 0) return;
    // The kernel already holds exactly this set: nothing to tell it. This is
    // what makes arm-then-disarm inside one service window free, and what stops
    // a resume or a redundant arm from costing a syscall.
    const uint32_t want = c->sm.interest();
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
    env_.stats.epoll_ctl_errors.fetch_add(
        1, std::memory_order_relaxed);
    close_conn(c, fail_reason, false);
}

inline void reactor::arm_write(connection* c) noexcept {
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

inline void reactor::disarm_write(connection* c) noexcept {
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
// to have in flight. Dropping io_read is what applies TCP backpressure; the re-
// ad side resumes from the drain or from the tick fallback.
inline void reactor::pause_read(connection* c) noexcept {
    state_guard guard(c);
    // The machine refuses when a pause may not happen: already paused, peer
    // FIN seen, parked or closed, or inside a close's serving round.
    if (c->fd < 0 || !c->sm.on_pause(now_ms())) return;
    // A continuation queued before the pause would keep the loop on a zero
    // epoll timeout; take it off the list now.
    unschedule_read(c);
    env_.stats.read_pauses.fetch_add(1, std::memory_order_relaxed);
    apply_interest(c, "epoll pause registration failed");
}

inline void reactor::resume_read(connection* c) noexcept {
    state_guard guard(c);
    apply_resume(c, c->sm.on_resume(now_ms()));
}

// The reactor's half of a resume, for both the explicit one above and the one
// a close implies (the machine resumes a paused connection as it enters closin-
// g or draining, because the combination is not a state).
inline void reactor::apply_resume(connection* c,
                                      const read_resume& r) noexcept {
    if (!r.resumed) return;
    // The assembly deadline measures peer dribbling, so the paused interval is
    // not charged to the peer -- but it is added to the deadline, not turned
    // into a fresh one. Resetting the stamp would let a peer that alternates
    // between reading a little and stalling discard the time it already had.
    if (c->frame_started_at_ms != 0) c->frame_started_at_ms += r.paused_for_ms;
    apply_interest(c, "epoll resume registration failed");
    if (c->sm.closed() || c->sm.peer_closed()) return;
    // Frames already in rbuf are not going to produce another io_read: the
    // kernel had its say when they arrived. Queue a continuation so they are
    // served now, not at the next unrelated event.
    if (c->rbuf.readable() > 0) schedule_read(c);
}

inline void reactor::maybe_resume_read(connection* c) noexcept {
    if (!c->sm.read_paused()) return;
    if (c->pending_bytes.load(std::memory_order_relaxed) <=
        env_.settings.read_low_watermark_bytes)
        resume_read(c);
}

inline drain_outcome reactor::drain_wbuf(connection* c) noexcept {
    size_t budget = env_.settings.write_budget_bytes;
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
        if (k < 0) {
            if (errno == EINTR) continue;
            if (errno == EAGAIN || errno == EWOULDBLOCK)
                return drain_outcome::stalled;
            // EPIPE: this socket will never take another byte. Returning is not
            // the same thing as EAGAIN above, and the callers are the ones that
            // have to know the difference -- see handle_write and park_close.
            if (errno == EPIPE) {
                env_.stats.epipe_writes.fetch_add(
                    1, std::memory_order_relaxed);
                return drain_outcome::dead;
            }
            return drain_outcome::error;
        }
        if (k == 0) return drain_outcome::error;
        // frame accounting runs before consume(): the readable region still
        // holds the bytes that just left, so a frame starting inside this chunk
        // still has its header there to read. A frame is counted when its last
        // byte reaches the kernel -- the same boundary bytes_sent counts at,
        // which is what keeps the two reconcilable. Counting on queueing
        // instead meant an abort could drop frames the counter had already
        // claimed, with nothing left to subtract them from.
        {
            size_t off  = 0;   // where the current frame starts, from the head
            size_t left = static_cast<size_t>(k);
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
        c->wbuf.consume(static_cast<size_t>(k));
        budget -= static_cast<size_t>(k);
        c->pending_bytes.fetch_sub(
            static_cast<size_t>(k), std::memory_order_relaxed);
        bytes_sent_local_ += static_cast<uint64_t>(k);
        c->last_drain_progress_ms = now_ms();
        // The peer is keeping up: reopen the read side once the backlog has
        // fallen to the low mark.
        maybe_resume_read(c);
    }
    return drain_outcome::drained;
}

// Reads and parsing interleave under a per-call budget: no single client can o-
// wn this reactor, and a full rbuf that still holds whole frames is never mist-
// aken for a peer that has gone quiet.
inline int reactor::handle_read(connection* c) noexcept {
    state_guard guard(c);
    unschedule_read(c);
    // A paused connection may still be invoked: an event already in the batch,
    // or a continuation queued before the pause was applied. Do not read, and
    // do not reschedule (schedule_read refuses while paused too).
    if (c->sm.read_paused()) return 0;
    if (!ensure_rbuf(c)) {
        // Budget or allocation failure: a peer FIN can still be honoured
        // without a read buffer (recv(MSG_PEEK) returns 0), so an idle
        // connection closing cleanly is not turned into an RST.
        uint8_t probe = 0;
        const ssize_t peek = syscall_policy::recv(
            c->fd, &probe, 1, MSG_PEEK | MSG_DONTWAIT);
        if (peek == 0) {
            env_.stats.eof_reads.fetch_add(1, std::memory_order_relaxed);
            c->sm.on_eof();
            finish_peer_closed(c);
            return 0;
        }
        close_conn(c, "rbuf attach failed", false);
        return 0;
    }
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
        if (!env_.run.running()) return dispatched();
        // Parse whatever is already a complete frame
        parse_frames(c, frames_left);
        if (c->sm.closed())
            return dispatched();
        // parse_frames may have paused us at a frame boundary (or the PING
        // reservation did). Either way, do not go on to recv().
        if (c->sm.read_paused()) return dispatched();
        // The peer's FIN has already been read and finish_peer_closed() owns
        // what happens next. recv() here can only report the same EOF again,
        // and that second observation is not harmless: if it lands while the
        // peer-owned round is still queued (behind the replies it
        // exists to wait for), on_peer_fin() reads the round as spent and
        // tears down over them. A close's drain round is exactly such a
        // caller, so stop after parsing.
        if (c->sm.peer_closed()) return dispatched();
        // No frame was buffered, but output is already over the high mark:
        // stop before the syscall, which is what lets TCP push back. The
        // close's own drain round is exempt for the same reason as
        // parse_frames: the close budget bounds it (see conn_state::in_round).
        // Cheap test first: almost every frame is below the mark, and the state
        // predicate (two generated accessors) is only worth asking past it.
        if (c->pending_bytes.load(std::memory_order_relaxed) >=
                env_.settings.read_high_watermark_bytes &&
            c->sm.backpressure_applies()) {
            pause_read(c);
            return dispatched();
        }
        if (frames_left <= 0 || bytes_left <= 0) {
            schedule_read(c);
            return dispatched();
        }

        if (c->rbuf.writable() == 0) {
            // Still full after parsing: the partial frame can never fit,
            // close it.
            close_conn(c, "rbuf full with incomplete frame", false);
            return dispatched();
        }

        // writable() was checked above and tail < cap_ always, so write_span()
        // offers at least one byte. Near the end of the ring it offers only the
        // contiguous piece, down to one byte; the next recv() starts at the
        // wrapped tail. A read is never split across the wrap.
        if (short_read) return dispatched();
        size_t want = std::min(c->rbuf.write_span(),
                               static_cast<size_t>(bytes_left));
        assert(want > 0);
        ssize_t n = syscall_policy::recv(c->fd, c->rbuf.write_ptr(), want, 0);
        if (n > 0) {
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
        } else if (n == 0) {
            // peer's FIN. If we still owe it a reply, closing here would turn
            // the last answer into an RST -- the client asked, we processed,
            // and it never sees the result. Park the close instead where we
            // can: after our own half-close, or (for an application close) with
            // the FIN to go out once wbuf drains.
            env_.stats.eof_reads.fetch_add(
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
            return dispatched();
        } else {
            if (errno == EINTR) continue;
            if (errno == EAGAIN || errno == EWOULDBLOCK) {
                // Same reasoning as the n == 0 branch: recv() added nothing, so
                // there is nothing new to parse. The parse that used to sit
                // here could not have found a frame the one at the top of the
                // loop had not already taken.
                return dispatched();
            }
            close_conn(c, "recv error", false); return dispatched();
        }
    }
}

// A connection's service window: read what it sent, run its handlers, and put
// the replies on the wire before the reactor looks at the next ready connectio-
// n.
//
// Without this the replies waited for io_write: arm_write() cost an epoll_ctl,
// the write happened one epoll_wait later -- after every other connection in t-
// he batch had been read -- and disarm_write() cost another epoll_ctl. A reque-
// st's service time grew with the number of requests that arrived with it (11
// us at 8, 84 us at 64, 368 us at 256, for a few us of work each), and every r-
// esponse paid three extra syscalls.
//
// Here the eager drain is handle_write() itself, run exactly when io_write wou-
// ld have fired for a write interest this window created: the same drain, the
// same budget, the same FIN and peer-FIN handling. Whatever does not fit in th-
// e socket buffer stays armed and io_write resumes it as before. The window de-
// fers the backend registration (defer_interest_), and apply_interest() skips
// a MOD that changes nothing, so a reply that left in one sendmsg costs no epo-
// ll_ctl at all.
inline void reactor::serve_readable(connection* c) noexcept {
    defer_interest_ = c;
    handle_read(c);
    // A peer FIN can have parked the close and deferred the
    // finish_peer_closed round. Do not drain here: the event loop's io_write
    // (or the deferred task) must be the single post-drain call, or a second
    // handle_write before process_pending sees wbuf empty while queued replies
    // are still reserved (pending_bytes > 0), re-enters finish_peer_closed, and
    // closes gracefully over them.
    if (!c->sm.closed() && c->sm.write_armed() && !c->sm.peer_closed() &&
        env_.run.running())
        handle_write(c);
    defer_interest_ = nullptr;
    if (!c->sm.closed())
        apply_interest(c, "epoll interest registration failed");
    // The window is the only place a registration may lag the machine; nothing
    // leaves it behind.
    assert(c->sm.closed() || c->fd < 0 ||
           c->registered_events == c->sm.interest());
}

inline void reactor::handle_write(connection* c) noexcept {
    state_guard guard(c);
    // Past our FIN there is nothing left to write, and the io_write bit is kept
    // clear, so an event arriving here is stale: just make sure it is off.
    if (c->sm.fin_sent()) {
        disarm_write(c);
        if (c->sm.peer_closed()) finish_peer_closed(c);
        return;
    }
    const drain_outcome r = drain_wbuf(c);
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

// Sends FIN and records it. Reads stay armed: the connection is now waiting fo-
// r the peer's own FIN (or close_linger_ms, enforced by do_tick).
inline bool reactor::try_begin_write_shutdown(connection* c) noexcept {
    state_guard guard(c);
    if (c->sm.fin_sent() || c->fd < 0) return c->sm.fin_sent();
    // Never FIN over bytes still in wbuf: they would be lost, and the peer
    // would see a clean end to a truncated stream.
    if (!c->sm.wbuf_empty()) return false;
    int r = 0;
    do {
        r = syscall_policy::shutdown(c->fd, SHUT_WR);
    } while (r < 0 && errno == EINTR);
    if (r < 0) return false;
    c->sm.on_fin_sent();
    return true;
}

// The peer has finished sending (recv returned 0). handle_read reaches this on-
// ly once no complete frame is left unprocessed -- but "every request has run
// its handler" is NOT the same as "every reply is in wbuf": submit_send queues
// a task, so the answers produced by this very batch are still behind us in th-
// e queue, reserved in pending_bytes but not yet written. Tearing down here se-
// nds an orderly FIN over replies nobody ever sees (case E: 0 of 229432 bytes).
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
// This is also the last chance to end the connection. Until it ran, an EOF wit-
// h nothing else outstanding left the socket registered and idle: the read eve-
// nt had already fired, so nothing was going to fire again, and the connection
// sat in conns_ until do_tick's linger deadline reached it -- which aborts, be-
// cause a deadline is all it can be sure of. Every half-close initiated by the
// peer paid for that with an RST it never earned (P0-5).
inline void reactor::finish_peer_closed(connection* c) noexcept {
    state_guard guard(c);
    if (c->sm.closed()) return;
    if (!c->sm.wbuf_empty()) {
        // Parked with the write side still productive. Read interest is dropped
        // for the rest of the drain (see the header comment): the only thing a
        // read could deliver is the FIN we have already seen. apply_interest
        // derives that from the machine's read mode (eof), and still recovers
        // an ENOENT
        // registration with ADD -- without that recovery the socket goes
        // silent and the drain never resumes (measured: 3MB of 16MB, then
        // nothing). A registration the kernel will not accept ends the
        // connection: io_read left armed on a FIN'd socket is a read event on
        // every epoll_wait, each one re-running recv() -> 0 -> this same
        // failing call (measured: ~170k/s, one core, until the linger abort).
        if (c->fd >= 0) {
            c->sm.on_set_write(true);
            apply_interest(c, "epoll park registration failed");
            return;                    // parked: handle_write resumes it
        }
        // fd < 0 means the descriptor is already detached, and the only place
        // that detaches it is teardown_closed() -- which enters phase closed
        // first,
        // so the guard at the top of this function has already returned.
        // Reaching here would mean a second detach path exists; the guard above
        // is kept so that adding one cannot turn into a blind epoll_ctl on fd
        // -1.
        return;                    // parked close finishes in handle_write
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

inline void reactor::parse_frames(connection* c,
                                      int& frames_left) noexcept {
    uint8_t hdr[FRAME_HEADER_SIZE];
    // Closed is checked in the loop, not only by the callers. A message
    // handler runs application code between frames, and that code may call
    // send_to(); if its arm_write() fails, the connection is torn down before
    // this loop gets back to the header. Continuing would keep parsing and
    // dispatching frames on a connection the reactor has already retired.
    while (env_.run.running() && frames_left > 0 &&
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
                env_.settings.read_high_watermark_bytes &&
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
            env_.settings.allow_unknown_frame_types);
        const frame_type type = h.type;
        const uint32_t len = h.len;
        switch (h.status) {
            case header_status::bad_magic:
                env_.stats.parse_errors.fetch_add(
                    1, std::memory_order_relaxed);
                close_conn(c, "bad magic", false); return;
            case header_status::unknown_type:
                // Kept apart from parse_errors: the stream was intact and
                // the peer's protocol was not, so the remedies differ.
                env_.stats.unknown_frame_types.fetch_add(
                    1, std::memory_order_relaxed);
                close_conn(c, "unknown frame type", false); return;
            case header_status::frame_too_large:
                env_.stats.parse_errors.fetch_add(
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
        bool pong_dropped = false;
        if (type == frame_type::PING && !c->sm.closing()) {
            const auto& pong = pong_frame();
            size_t pending = c->pending_bytes.load(std::memory_order_relaxed);
            while (pending <= env_.settings.max_pending_bytes &&
                   pong.size() <= env_.settings.max_pending_bytes - pending) {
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
            } else if (!ensure_wbuf(c)) {
                // A budget or pool failure drops the PONG like a refused DATA
                // frame; it must not reset the connection.
                c->pending_bytes.fetch_sub(
                    pong.size(), std::memory_order_relaxed);
                env_.stats.queue_drops.fetch_add(
                    1, std::memory_order_relaxed);
                env_.stats.bytes_dropped.fetch_add(
                    pong.size(), std::memory_order_relaxed);
                pong_dropped = true;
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
                if (!pong_dropped) {
                    // Mid-close: the FIN is already (or about to be) behind
                    // everything we owe the peer. Queueing a PONG after it
                    // would either be sent past the FIN -- which the kernel
                    // refuses -- or silently lost. The peer is entitled to
                    // nothing more than the reply it asked for.
                    env_.stats.frames_dropped_on_close.fetch_add(
                        1, std::memory_order_relaxed);
                }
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
            auto& mh = env_.message_handler;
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
                    env_.settings.latency_histograms
                        ? &env_.stats.handler_duration_us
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

// Single teardown path for "this fd must no longer be visible to this
// reactor". Registration failures used to roll back by hand, and missed
// pieces: one path closed the descriptor but left the epoll registration behin-
// d, so a recycled fd number could arrive with stale interest attached. Every
// abort/close path goes through here so those three steps can never drift apar-
// t again.
//
// graceful decides one thing only: whether the close asks for an RST. An order-
// ly close relies on the FIN that the caller already sent via
// shutdown(SHUT_WR).
inline void reactor::unregister_conn(connection* c,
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
}

// A connection that was accepted and then refused by its own registration -- t-
// he map insert threw, or on_connection_opened said no. unregister_conn() alre-
// ady took the descriptor and the epoll registration, and used to be the whole
// of the rollback: the conns_ entry survived it as a conn with fd == -1, not c-
// losed and not closing. do_tick then read it as idle and parked a graceful cl-
// ose whose try_begin_write_shutdown() cannot even start (fd < 0), so it died
// only when the linger expired -- idle_timeout_ms + close_linger_ms after it w-
// as already dead -- holding a map entry and an admission slot meanwhile.
//
// Not teardown_closed(): that counts closed (and aborted), and this connection
// was never accepted, so counting it here would put accepted and closed out of
// step for good. It is the same single-exit reasoning, though -- one function,
// so the two rollback paths cannot drift apart the way they did.
inline void reactor::discard_rejected_conn(connection* c) noexcept {
    state_guard guard(c);
    unregister_conn(c);
    conns_.erase(c->id);
    env_.host.connection_closed(c->id);
    c->sm.on_rejected();
    // The task holds the last reference and would release the ticket on return
    // either way; releasing it here instead frees the admission slot now rather
    // than whenever the ghost was going to be reaped.
    c->admission.reset();
}

// pending_bytes is reserved when a frame is admitted and released wherever tha-
// t frame stops being owed: written to the kernel (drain_wbuf), dropped whole (
// capacity reject, closing connection, refused PONG), or rolled back because t-
// he submission failed. The bytes still sitting in wbuf are the case handled h-
// ere: the connection is going away, so they will never be sent, and the reser-
// vation must be subtracted or it leaks for the lifetime of the connection --
// and any watermark built on it stays permanently inflated.
//
// Bytes still reserved by queued-but-unwritten send tasks are NOT handled
// here: the send task itself releases them when it runs against a closed conne-
// ction, so this function must never try to guess at them (it would double-cou-
// nt).
inline void reactor::discard_pending_output(connection* c) noexcept {
    const size_t remaining = c->wbuf.readable();
    if (remaining == 0) return;
    c->wbuf.clear();
    // The in-flight frame boundary dies with the buffer.
    c->send_frame_remain = 0;
    c->pending_bytes.fetch_sub(remaining, std::memory_order_relaxed);
    env_.stats.bytes_dropped.fetch_add(
        remaining, std::memory_order_relaxed);
}

// Close is split in two on purpose. close_conn() only does the work that is sa-
// fe to do inside a handler stack frame: unlist, detach the descriptor, drop b-
// oth maps' references, bump counters. It never destroys the connection (the c-
// aller holds a shared_ptr) and never invokes user callbacks. A graceful close
// is not even that much: it parks the connection and may not unlist it for a w-
// hile.
//
// USER CALLBACKS ARE DEFERRED. conn_state_handler(false) / close_handler may c-
// all stop() (allowed) or release the last external owner of server; if they r-
// an here, the stack frame would resume on a destructed object -- this reactor
// in particular, since cleanup()/stop() continue running from close_conn. flus-
// h_close_callbacks() drains them from a frame that owns no reference to the c-
// losed connection, after the caller's keep_alive is gone.
//
// Two ways out of a connection, and the difference is visible on the wire:
//   close_conn(..., graceful=true)  -- default. Called when the peer, the
//       application or the server asked to end an otherwise healthy connection.
//       Everything owed to the peer is delivered first: see park_close().
//   close_conn(..., graceful=false) -- abort. Pending output is dropped and
//       SO_LINGER{on,0} asks the kernel for an RST, so the peer cannot
//       mistake a half-processed stream for a complete one.
inline void reactor::close_conn(connection* c, const char* reason,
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
// So: drain wbuf into the kernel first, then shutdown(SHUT_WR); the kernel kee-
// ps delivering what it already accepted, in order, before the FIN. The socket
// is closed only after the peer's FIN arrives (do_tick bounds the wait).
//
// A graceful close while the connection is still alive on the wire. Until the
// peer has seen both everything we owed it and our FIN the connection is marke-
// d `closing`, so no further submissions are accepted -- but the reply queued
// just before the close still is (see submit_send).
//
// Idempotent: a second close request (or an idle-timeout sweep firing while th-
// e first FIN is still in flight) must not restart the drain or skip it.
inline void reactor::park_close(connection* c,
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
    if (c->sm.closed()) return;
    // Hand over what is already queued; whatever does not fit in the socket
    // buffer stays in wbuf and is finished by handle_write (io_write armed).
    const drain_outcome r = drain_wbuf(c);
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

// close_connection() asked to hang up while the peer's request may still be un-
// read in the socket buffer. Those bytes arrived before this close did, so ans-
// wers to them are part of what "graceful" promises the peer: read and serve t-
// hem, then FIN.
//
// Skipping this still parses every frame and still runs the handler, so the ap-
// plication believes it answered -- then submit_send refuses the replies becau-
// se `closing` is set, counts them into bytes_dropped, and the peer receives a-
// n orderly FIN over requests nobody ever answered. Nothing says so out loud:
// frames_recv goes up, the handler ran, and only the byte count hints that a r-
// equest was taken in and served nothing.
//
// The FIN cannot go out from this frame even though the drain just finished. T-
// hose replies are queued as tasks, behind this one, so wbuf reads empty here
// and park_close would half-close ahead of them. Resuming one queue round late-
// r is what puts the answers in front of the FIN. It resumes at most once: a p-
// eer that keeps sending would otherwise hold the close open with more input.
//
// "served" is not "the backlog is done". handle_read stops at k_frame_budget f-
// rames or k_read_budget bytes per call and reschedules itself for the rest, s-
// o a peer that sent more than one budget's worth has input left in rbuf when
// this returns -- and parking now sets `closing`, which makes submit_send refu-
// se every reply those frames produce. The peer's requests were taken in, hand-
// led, and answered into nothing: the exact failure this function exists to pr-
// event, reached through the read budget instead of through queue ordering (me-
// asured: 600-frame burst -> 512 answered, 88 dropped; 1200 -> 512 answered).
//
// So when input is still buffered this comes back for another round instead of
// parking. The rounds are bounded by close_input_bytes, measured once, from wh-
// at was already buffered when the close was asked for: fresh arrivals do not
// extend it, so a peer that keeps sending cannot hold the close open.
//
// WHAT THE BUDGET DOES NOT COVER. Requests still in the kernel receive buffer
// when the close was requested are not counted -- close_input_bytes is rbuf oc-
// cupancy, and at that moment the kernel's copy is invisible. The drain does r-
// esume reads, and `conn_state::in_round()` exempts this round from the output
// watermark, so it pulls up to one read budget (64 KiB / 256 frames) of them i-
// nto service while `closing` is still false. The connection's ordinary read c-
// ontinuation may serve more before the park lands. Once the park sets `closin-
// g`, the watermark no longer applies: further input is still parsed and hande-
// d to the handler, with the peer's FIN or close_linger_ms as the only bound.
// Neither the drain round nor the continuation is a promise. Measured (verify/-
// evidence/probe_close_while_paused.cpp): a read-paused connection with 4000 r-
// equests sitting in the kernel answered 256 of them -- one round -- and then
// FIN. All 4000 were parsed and handed to the handler; the replies past the pr-
// efix were refused once `closing` was set, and the peer received an orderly F-
// IN over them. frames_recv said 4000, the wire said 256, and only the wire is
// what the peer can rely on.
//
// Widest gap: a connection that was read-paused. The pause exists precisely to
// leave bytes in the kernel, so at close time most of the backlog is the part
// that is not counted -- and the close lifts the pause only to spend its own r-
// ound on it.
//
// That is the deliberate bound. Counting the kernel buffer would mean FIONREAD
// on every close; draining it would make the close wait on a pipe the peer con-
// trols, with close_linger_ms as the only deadline left. Either turns a local
// decision ("we are done with this peer") into a remote one, which is the beha-
// viour the budget exists to prevent.
inline void reactor::drain_input_then_close(connection* c) noexcept {
    state_guard guard(c);
    const close_step step = c->sm.on_request(now_ms());
    if (step.action == close_action::none) return;
    // A close overrides read backpressure: the budget below (measured from
    // what was already buffered) bounds how much this may serve, and the peer
    // is owed answers to the requests it sent before the close. The machine
    // has already left the paused state; this is the reactor applying it.
    apply_resume(c, step.resume);
    // The resume can end the connection (an epoll_ctl failure aborts it), and
    // serving a backlog on a dead connection would hand its frames to the
    // application for nothing.
    if (c->sm.closed()) return;

    c->drain_read_bytes = 0;
    const size_t queued_before = c->rbuf.readable();
    // The close's own budget bounds this round, not the output high mark: a
    // connection that was paused before the close must still serve what it
    // already buffered, or parking would FIN over those requests. Handlers
    // run with `closing` still false, so their replies are accepted (or
    // refused as overloaded by send_to, which is a counted answer rather
    // than a teardown).
    c->sm.on_round_begin();
    // A detached rbuf means no input is buffered for this connection. Do not
    // attach one just to close: a graceful close of an idle connection must
    // not consume buffer budget or turn into an abort when the budget is full.
    const int served = (c->rbuf.capacity() != 0) ? handle_read(c) : 0;
    c->sm.on_round_end();
    // handle_read has its own exits: the peer's FIN may have arrived in the
    // same read, or the socket may have errored. Either way the connection is
    // already accounted for and there is nothing left for this request to do.
    if (c->sm.closed() ||
        c->sm.fin_sent())
        return;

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
    int64_t dealt = 0;
    if (served > 0) {
        dealt = static_cast<int64_t>(queued_before)
              + static_cast<int64_t>(c->drain_read_bytes)
              - static_cast<int64_t>(c->rbuf.readable());
        c->drain_read_bytes = 0;
    }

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

// Unlist -> detach descriptor -> account -> queue deferred callbacks. Shared b-
// y the graceful and abort exits so the two can never disagree on counters. pa-
// rse_frames may lend c->rbuf to a handler. Event dispatch must retain its kee-
// p_alive until handle_read returns, and flush_close_callbacks() must stay off
// the handler stack: those are payload-lifetime requirements. `graceful=false`
// closes with SO_LINGER{on,0}: an explicit RST instead of the FIN default, so
// a peer is never handed a truncated stream that looks complete.
inline void reactor::teardown_closed(connection* c, const char* reason,
                                       bool graceful) noexcept {
    state_guard guard(c);
    if (!c->sm.on_closed()) return;
    // reason is not stored on the connection: it is forwarded straight into the
    // deferred callback below, which copies it. Keeping it here too buys
    // nothing and lasts exactly as long as the caller's string does -- a trap
    // for the next person to add a reader after the teardown has returned.
    unschedule_read(c);
    // Anything still in wbuf will never be sent. Reconcile the byte reservation
    // with the buffer that backs it, or pending_bytes never drains for this
    // connection and any watermark derived from it leaks. Accounted before the
    // close so a close callback reading stats sees it.
    discard_pending_output(c);

    std::shared_ptr<connection> keep_alive = conns_.take(c->id);
    // backend del + close + fd = -1
    unregister_conn(c, graceful);

    env_.stats.closed.fetch_add(1, std::memory_order_relaxed);
    if (!graceful)
        env_.stats.aborted.fetch_add(
            1, std::memory_order_relaxed);
    env_.host.connection_closed(c->id);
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
        env_.stats.close_callbacks_dropped.fetch_add(1,
            std::memory_order_relaxed);
    }
}

// Release our reference before running the callbacks: after this the connectio-
// n may be fully destroyed, which is exactly the state a deferred callback exp-
// ects. Takes a mutable reference on purpose: reset() cannot be called through
// const, and the caller's slot must be emptied rather than merely read.
inline void reactor::finish_close(std::shared_ptr<connection>& c) noexcept {
    c.reset();
}

// Runs the deferred conn_state_handler(false) / close_handler pairs. The batch
// is swapped out first, so a callback that closes more connections (or enqueue-
// s work) lands in a fresh batch instead of invalidating this loop.
inline void reactor::flush_close_callbacks() noexcept {
    if (pending_closes_.empty()) return;
    close_batch_.clear();
    close_batch_.swap(pending_closes_);

    for (auto& e : close_batch_) {
        finish_close(e.conn);              // connection may die here
        auto& sh = env_.state_handler;
        // Each callback is contained separately: a throw from the state
        // handler must not suppress the close notification, and either one is
        // an application bug rather than a reason to terminate a server that
        // has already torn the connection down.
        if (sh) {
            try {
                sh(e.id, e.peer, false);
            } catch (...) {
                env_.stats.callback_exceptions.fetch_add(
                    1, std::memory_order_relaxed);
            }
        }
        if (env_.close_handler) {
            try {
                env_.close_handler(e.id, e.peer,
                                        e.reason ? e.reason : "");
            } catch (...) {
                env_.stats.callback_exceptions.fetch_add(
                    1, std::memory_order_relaxed);
            }
        }
    }
    close_batch_.clear();
}

inline void reactor::schedule_read(connection* c) noexcept {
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

inline void reactor::unschedule_read(connection* c) noexcept {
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
// every tick_ms. It costs about 0.3 us per connection (each is its own heap ob-
// ject, so it is cache-miss bound): 2.5 ms with 9,000 connections, measured. E-
// very request that arrived during it waited for it, which is what made the p9-
// 9 of a server with many idle connections ~30x worse than the same server wit-
// h none, while the median did not move.
//
// The rule is unchanged -- every connection is classified by classify_sweep ex-
// actly as before -- only the work is divided: sweep_cursor starts a cycle eve-
// ry tick_ms and walks the populated buckets in slices of at least k_slice con-
// nections (raised, up to k_slice_max, when the tick has too few 1 ms slots to
// space that many slices; a cap-bound cycle keeps the planned slice count and
// shares the millisecond slots, a bounded group per ms), spaced across the per-
// iod. A bit per bucket is maintained on insert and erase, so a table pre-size-
// d for max_connections far above the live count does not cost a cycle proport-
// ional to its bucket array; without the index the walk falls back to scanning
// k_scan_buckets at a time. When the reactor keeps up with its event batches,
// every connection is visited once per tick_ms and a deadline fires within one
// tick of its due time. When it does not -- a long handler batch, or more simu-
// ltaneous expiries than the catch-up budget can absorb -- a cycle spans sever-
// al ticks and deadlines can be correspondingly late: the sweep bounds the wor-
// k done per loop iteration, not the lateness. The walk resumes by bucket inde-
// x, so no iterator outlives a slice; the connections that act are collected a-
// nd acted on at the end of the slice, as before, so nothing is erased under t-
// he walk. A server with few connections has one slice per cycle: the old beha-
// vior exactly.
//
// A rehash would renumber the buckets under a cycle in progress; the map is re-
// served at start so that does not happen in practice, and if it does the cycl-
// e simply begins again.
inline void reactor::do_tick() noexcept {
    try {
        do_tick_impl();
    } catch (...) {
        // Allocation failure while collecting this slice: drop the slice and
        // leave the cursor where it is; the next tick retries it. A tick must
        // never terminate the process.
    }
}

inline void reactor::do_tick_impl() {
    const int64_t now = now_ms();

    detail::sweep_ctx ctx{};
    ctx.now           = now;
    ctx.cutoff        = ctx.now - env_.settings.idle_timeout_ms;
    ctx.linger        = env_.settings.close_linger_ms;
    ctx.frame_timeout = env_.settings.frame_assembly_timeout_ms;
    ctx.low_watermark = env_.settings.read_low_watermark_bytes;
    using conn_ptr = std::shared_ptr<connection>;
    std::vector<conn_ptr> wanted;     // close_wanted refused queue
    std::vector<conn_ptr> resumable;  // paused, backlog below low
    std::vector<conn_ptr> idle;       // graceful: may still owe bytes
    std::vector<conn_ptr> expired;    // past its deadline: forced
    std::vector<conn_ptr> stalled;    // frame never completed
    std::vector<conn_ptr> detach_wbuf;  // idle, empty, nothing owed
    std::vector<conn_ptr> detach_rbuf;  // idle, empty, no frame in flight
    size_t visited = 0;
    sweep_.advance(now, [&](const conn_ptr& cp)
        __attribute__((always_inline)) {
        ++visited;
        connection* c = cp.get();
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
                env_.stats.idle_timeouts.fetch_add(
                    1, std::memory_order_relaxed);
                break;
            case detail::sweep_action::stalled:
                stalled.push_back(cp);
                env_.stats.frame_assembly_timeouts.fetch_add(
                    1, std::memory_order_relaxed);
                break;
            case detail::sweep_action::none: break;
        }
        if (action != detail::sweep_action::wanted && claimed)
            (void)c->sm.take_close_wanted();
        // Return an idle connection's data buffers to the pool. Only an empty
        // buffer with no reserved bytes and no close/read work in flight is
        // eligible; the next read or send re-attaches it on demand.
        const bool idle_detachable =
            action == detail::sweep_action::none &&
            env_.settings.buffer_idle_detach_ms > 0 &&
            !c->sm.closing() && !c->sm.closed() &&
            !c->sm.read_paused() && !c->sm.close_request_pending() &&
            std::max(c->last_recv_ms, c->last_drain_progress_ms) <=
                now - env_.settings.buffer_idle_detach_ms;
        if (idle_detachable &&
            c->wbuf.capacity() != 0 && c->wbuf.empty() &&
            c->pending_bytes.load(std::memory_order_relaxed) == 0) {
            detach_wbuf.push_back(cp);
        }
        if (idle_detachable &&
            c->rbuf.capacity() != 0 && c->rbuf.empty() &&
            c->frame_started_at_ms == 0 && !c->read_pending) {
            detach_rbuf.push_back(cp);
        }
    });
    {
        server_stats& st = env_.stats;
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
    for (auto& c : detach_wbuf) {
        if (c->wbuf.empty() &&
            c->pending_bytes.load(std::memory_order_relaxed) == 0) {
            uint8_t* p = c->wbuf.detach();
            if (p) {
                release_wbuf(p);
                c->admission.release_bytes(env_.settings.wbuf_capacity);
            }
        }
    }
    for (auto& c : detach_rbuf) {
        if (c->rbuf.empty() && c->frame_started_at_ms == 0 &&
            !c->read_pending) {
            uint8_t* p = c->rbuf.detach();
            if (p) {
                release_rbuf(p);
                c->admission.release_bytes(env_.settings.rbuf_capacity);
            }
        }
    }
}

inline void reactor::publish_stats() noexcept {
    server_stats& stats = env_.stats;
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

inline void reactor::loop() noexcept {
    current_ = this;
    callback_scope callbacks(env_.owner);
    try {
        std::array<io_event, 1024> events{};
        const int tick_ms = env_.settings.tick_ms;
        sweep_.begin(now_ms());
        bool more_tasks = false;

        while (running_.load(std::memory_order_acquire) &&
               env_.run.running()) {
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
            if (env_.faults.worker.load(
                    std::memory_order_relaxed) &&
                env_.faults.worker.exchange(
                    false, std::memory_order_relaxed)) {
                throw 1;
            }
            // The indexed form targets one reactor deterministically; the
            // exchange resets it so the injection is one-shot.
            const int who = env_.faults.worker_reactor.load(
                std::memory_order_relaxed);
            if (who == idx_ &&
                env_.faults.worker_reactor.exchange(
                    -1, std::memory_order_relaxed) == idx_) {
                throw 1;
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
            const int wait_ms = (read_head_ || more_tasks) ? 0
                : static_cast<int>(std::min<int64_t>(
                      std::max<int64_t>(until_slice, 0), tick_ms));
            const bool measure_lag = env_.settings.latency_histograms;
            std::chrono::steady_clock::time_point wait_start{};
            if (measure_lag) {
                wait_start = std::chrono::steady_clock::now();
            }
            int n;
            int epoll_errno = 0;
            {
                detail::latency_sample lag(
                    measure_lag ? &env_.stats.loop_lag_us : nullptr,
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
                env_.host.reactor_failed(this);
                break;
            }
            for (int i = 0; i < n; ++i) {
                if (!running_.load(std::memory_order_acquire) ||
                    !env_.run.running())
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

                auto it = conns_.find(tag);
                if (it == conns_.end()) continue;   // retired connection

                // ---- hold a shared_ptr alive across the whole event dispatch
                // ----
                std::shared_ptr<connection> keep_alive = it->second;
                if (!keep_alive) continue;
                connection* c = keep_alive.get();

                // io_error means the backend says the socket is broken (a
                // reset, typically); draining into it cannot work. Abort so the
                // peer is not left waiting on a stream that will never
                // complete.
                if (ev & io_error) {
                    close_conn(c, "hup/err", false); continue;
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
                !env_.run.running())
                break;
            more_tasks = process_pending();
            if (!running_.load(std::memory_order_acquire) ||
                !env_.run.running())
                break;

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
        env_.host.reactor_failed(this);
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
    current_ = nullptr;
}

// ====================================================================
//                     server implementation
// ====================================================================

inline reactor_settings server::make_reactor_settings() const noexcept {
    reactor_settings r;
    r.max_connections = cfg_.max_connections;
    r.reactor_run_count = static_cast<int>(
        reactor_run_count_.load(std::memory_order_acquire));
    r.tick_ms = cfg_.tick_ms;
    r.idle_timeout_ms = cfg_.idle_timeout_ms;
    r.close_linger_ms = cfg_.close_linger_ms;
    r.frame_assembly_timeout_ms = cfg_.resolved_frame_assembly_timeout_ms();
    r.rbuf_capacity = cfg_.rbuf_capacity;
    r.wbuf_capacity = cfg_.wbuf_capacity;
    r.buffer_idle_detach_ms = cfg_.buffer_idle_detach_ms;
    r.max_total_buffer_bytes = cfg_.resolved_max_total_buffer();
    r.max_pending_bytes = cfg_.max_pending_bytes;
    r.write_budget_bytes = cfg_.write_budget_bytes;
    r.read_high_watermark_bytes = cfg_.resolved_read_high_watermark();
    r.read_low_watermark_bytes = cfg_.resolved_read_low_watermark();
    r.socket_send_buffer_bytes = cfg_.socket_send_buffer_bytes;
    r.allow_unknown_frame_types = cfg_.allow_unknown_frame_types;
    r.latency_histograms = latency_histograms_enabled();
    return r;
}

inline reactor_env server::make_reactor_env() noexcept {
    return reactor_env{
        this,
        *this,
        make_reactor_settings(),
        stats_,
        msg_handler_,
        state_handler_,
        close_handler_,
        run_view{life_, failed_},
        reactor_faults{fail_reactor_start_after_for_test_,
                       fail_close_enqueue_for_test_, fail_worker_for_test_,
                       fail_worker_reactor_for_test_},
        published_slots_};
}

inline bool server::init_listen_socket() noexcept {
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
        apply_accept_options(fd);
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

inline void server::close_listen_socket() noexcept {
    if (listen_fd_ >= 0) {
        ::close(listen_fd_); listen_fd_ = -1;
    }
    bound_port_.store(0, std::memory_order_release);
}

// Checks and resolves everything start() needs before it acquires a resource.
// Refusal is just false: start()'s rollback guard owns the lifecycle reset and
// every cleanup, so no branch here can forget one.
inline bool server::validate_start_config() noexcept {
    if (!reactors_.empty() || accept_thread_.joinable() ||
        cfg_.rbuf_capacity < MAX_FRAME_SIZE ||
        cfg_.wbuf_capacity < FRAME_HEADER_SIZE ||
        cfg_.max_pending_bytes < FRAME_HEADER_SIZE ||
        cfg_.max_connections <= 0 || cfg_.tick_ms <= 0 ||
        cfg_.idle_timeout_ms <= 0 || cfg_.write_budget_bytes == 0 ||
        cfg_.close_linger_ms <= 0 || cfg_.backlog <= 0 ||
        cfg_.frame_assembly_timeout_ms < 0 ||
        cfg_.buffer_idle_detach_ms < 0 ||
        cfg_.stall_timeout_ms < 0 ||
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
    if (cfg_.stall_timeout_ms > 0) {
        const int64_t floor_ms = std::max<int64_t>(
            100, static_cast<int64_t>(cfg_.tick_ms) * 2);
        if (cfg_.stall_timeout_ms < floor_ms) {
            std::fprintf(stderr,
                         "[error] stall_timeout_ms=%d must be 0 or "
                         "at least max(100, 2 * tick_ms=%d) = %" PRId64 "\n",
                         cfg_.stall_timeout_ms, cfg_.tick_ms,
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
        const size_t high = cfg_.resolved_read_high_watermark();
        const size_t low  = cfg_.resolved_read_low_watermark();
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
    conn_buffer_bytes_ = cfg_.conn_buffer_bytes();
    max_buffer_bytes_ = cfg_.resolved_max_total_buffer();
    if (conn_buffer_bytes_ == 0 ||
        max_buffer_bytes_ < conn_buffer_bytes_ ||
        cfg_.max_connections_per_ip < 0) {
        std::fprintf(stderr,
                     "[error] admission config invalid: per-connection buffers="
                     "%zu, max_total_buffer_bytes=%zu, "
                     "max_connections_per_ip=%d\n",
                     conn_buffer_bytes_, max_buffer_bytes_,
                     cfg_.max_connections_per_ip);
        return false;
    }
    if (max_buffer_bytes_ / conn_buffer_bytes_ <
        static_cast<size_t>(cfg_.max_connections)) {
        const size_t admittable = max_buffer_bytes_ / conn_buffer_bytes_;
        std::fprintf(stderr,
                     "[warn] max_total_buffer_bytes=%zu fits about %zu of "
                     "max_connections=%d connections with both buffers "
                     "attached (%zu bytes each)\n",
                     max_buffer_bytes_, admittable, cfg_.max_connections,
                     conn_buffer_bytes_);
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
// coarser than the deadline silently stretches it by up to a full tick. Warn r-
// ather than refuse -- a coarse tick with long deadlines is a legitimate choic-
// e; a coarse tick with a 200ms promise is a surprise.
inline void server::warn_deadline_granularity() noexcept {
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
// cannot ---- Warning and starting anyway hands operations a server that accep-
// ts the first thousand connections and then refuses everything without a
// word, which is worse than refusing to boot: it looks healthy until it isn't.
// Raising the soft limit is the one action here that cannot make things worse
// -- the hard ceiling stays where the environment put it -- so try it before r-
// eporting.
inline void server::warn_fd_ceiling() noexcept {
    struct rlimit rl{};
    if (getrlimit(RLIMIT_NOFILE, &rl) == 0) {
        // Descriptors the server needs besides one per connection: the accept
        // epoll + eventfd (2), one epoll + eventfd per reactor, and a small
        // margin. The old flat +64 under-counted from 32 reactors upwards.
        // Use the count this run actually starts; ensure_reactor_slots()
        // publishes it before this is called.
        const size_t run_reactors = std::max<size_t>(
            1, reactor_run_count_.load(std::memory_order_acquire));
        const uintmax_t overhead =
            static_cast<uintmax_t>(2 * (1 + run_reactors)) + 16;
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
                "max_connections=%d: connections beyond roughly %ju will be "
                "refused, counted as accept_errors\n",
                static_cast<uintmax_t>(rl.rlim_cur),
                static_cast<uintmax_t>(rl.rlim_max),
                cfg_.max_connections,
                cur > overhead ? cur - overhead : 0);
        }
    }
}

// Starts every reactor. A partial set is left in place for the caller's rollba-
// ck guard, which is the single owner of teardown; a reactor that never made i-
// t into the vector is cleaned by its own destructor.
//
// The whole set is built before any thread starts. The accept thread reaps and
// pick_reactor() scans reactors_, and neither takes a lock; growing the vector
// while they run would be a data race. After this function returns, the vector
// is immutable until stop() has joined the accept thread.
inline bool server::start_reactors(int n_reactors) noexcept {
    try {
        reactors_.reserve(static_cast<size_t>(n_reactors));
        for (int i = 0; i < n_reactors; ++i)
            reactors_.push_back(
                std::make_unique<reactor>(i, make_reactor_env()));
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

// Startup handshake: returns once the accept thread reports in. Success means "
// the accept loop is armed, no component has failed, and the handler pool is u-
// p", not "the lifecycle counter is still false". A component that died during
// bring-up raises failed_ instead of rewriting the lifecycle state, so the ver-
// dict returned here cannot be flipped out from under the caller.
inline bool server::start_threads() noexcept {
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
// empty. The wake makes a parked accept thread leave epoll_wait(...,500) immed-
// iately; the join still happens before any descriptor is touched, and its own
// guard has normally closed them already.
inline void server::rollback_start() noexcept {
    accepting_.store(false, std::memory_order_release);
    wake_accept_loop();
    life_.store(life::stopping, std::memory_order_release);
    stop_handler_pool();
    if (accept_thread_.joinable()) accept_thread_.join();
    for (auto& r : reactors_) r->stop();
    reactors_.clear();
    close_accept_fds();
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

inline bool server::start() noexcept {
    if (in_callback_of(this)) return false;
    std::lock_guard<std::mutex> lifecycle(lifecycle_mutex_);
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
    if (!start_threads()) return false;

    rollback.dismiss();
    return true;
}

inline void server::stop() noexcept {
    if (in_callback_of(this)) {
        request_stop(); return;
    }
    std::lock_guard<std::mutex> lifecycle(lifecycle_mutex_);
    // A second stop() (or a stop() after a failed start) must not rerun
    // recovery: it would reopen the submission barrier and join threads that
    // are not there.
    if (life_.load(std::memory_order_acquire) == life::stopped) return;
    life_.store(life::stopping, std::memory_order_release);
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
    close_accept_fds();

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

inline bool server::stop_gracefully(int timeout_ms) noexcept {
    if (in_callback_of(this)) {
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
            ids = conn_ids();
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

    const bool drained = conn_count() == 0 &&
                         admitted_.load(std::memory_order_acquire) == 0;
    stop();
    return drained;
}

inline void server::wait() noexcept {
    while (is_running())
        std::this_thread::sleep_for(std::chrono::milliseconds(200));
}

inline void server::stop_accepting() noexcept {
    accepting_.store(false, std::memory_order_release);
    wake_accept_loop();
    if (accept_thread_.joinable()) accept_thread_.join();
}

inline void server::wake_accept_loop() noexcept {
    // Only touches descriptors that the accept thread itself owns and closes
    // under accept_fd_mutex_, so a stop racing with accept-loop teardown can
    // never write into a recycled fd number.
    std::lock_guard<std::mutex> descriptors(accept_fd_mutex_);
    accept_io_.wake();
}

inline bool server::start_handler_pool() noexcept {
    // Checked before the no-pool return, so arming the failpoint always refuses
    // and is always consumed, whatever handler_threads is.
    if (fail_handler_pool_for_test_.load(std::memory_order_relaxed)) {
        fail_handler_pool_for_test_.store(false, std::memory_order_relaxed);
        return false;
    }
    return handlers_.start(cfg_.handler_threads, cfg_.handler_queue_limit);
}

inline void server::stop_handler_pool() noexcept {
    handlers_.stop();
}

inline bool server::offload(uint64_t conn_id,
                            std::function<void()> fn) noexcept {
    return handlers_.offload(conn_id, std::move(fn));
}

inline void server::on_reactor_failed(
        reactor* r) noexcept {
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

inline void server::fail_reactor_for_test_(int index) noexcept {
    if (index < 0) return;
    const size_t i = static_cast<size_t>(index);
    if (i >= reactors_.size()) return;
    reactor* r = reactors_[i].get();
    // The real loop can fail concurrently in a test only if the test made it
    // do so; the check keeps a second notification from double-decrementing
    // live_reactors_.
    if (r->dead_.load(std::memory_order_acquire)) return;
    on_reactor_failed(r);
}

inline void server::reap_dead_reactors() noexcept {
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

inline reactor* server::pick_reactor() noexcept {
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
    reactor* fallback = nullptr;
    bool skipped = false;
    for (size_t tries = 0; tries < n; ++tries) {
        const size_t i =
            next_reactor_.fetch_add(1, std::memory_order_relaxed) % n;
        reactor* r = reactors_[i].get();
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

inline bool server::ensure_reactor_slots(size_t n) noexcept {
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

inline std::vector<server::reactor_stats_view>
server::reactor_stats() const {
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

inline void server::check_reactor_stalls() noexcept {
    // Only a running server has live reactors. During failure teardown the
    // survivors leave through the normal is_running() check without a final
    // stamp; evaluating their stale timestamps would report healthy reactors
    // as stalled for the one pass the accept thread still makes.
    if (!is_running()) return;
    const int64_t timeout = cfg_.stall_timeout_ms;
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
                "(stall_timeout_ms=%d); new connections are routed "
                "elsewhere until it recovers\n",
                i, now - last, cfg_.stall_timeout_ms);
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

inline int server::accept_wait_ms() const noexcept {
    const int timeout = cfg_.stall_timeout_ms;
    if (timeout <= 0) return 500;
    // Validation guarantees timeout >= 100, so half is at least 50 ms. The
    // max() is belt and braces against a future change to that floor.
    return std::max(10, std::min(500, timeout / 2));
}

// Opens everything the accept thread owns. The caller's accept_cleanup closes
// whatever was opened before a failure, so this may return early without unwin-
// ding by hand.
inline bool server::open_accept_fds() noexcept {
    std::lock_guard<std::mutex> descriptors(accept_fd_mutex_);
    try {
        accept_conn_batch_.reserve(k_conn_burst);
    } catch (...) {
        return false;
    }
    if (!accept_io_.open(REACTOR_WAKE_TAG)) return false;
    // Held back for EMFILE. Failure is not fatal: without it the accept loop
    // degrades to the old sleep-and-retry, which is worse but not wrong, and
    // salvage_fd_exhaustion checks for the -1.
    spare_fd_ = ::open("/dev/null", O_RDONLY | O_CLOEXEC);
    if (fail_epoll_add_for_test_.load(std::memory_order_relaxed)) {
        fail_epoll_add_for_test_.store(false, std::memory_order_relaxed);
        return false;
    }
    return accept_io_.add(listen_fd_, io_read, ACCEPT_LISTEN_TAG) == 0;
}

inline void server::close_accept_fds() noexcept {
    // The same mutex protects stop's wake write, so a descriptor number cannot
    // be recycled between its check and that write.
    std::lock_guard<std::mutex> descriptors(accept_fd_mutex_);
    if (spare_fd_ >= 0) {
        ::close(spare_fd_); spare_fd_ = -1;
    }
    accept_io_.close();
    close_listen_socket();
}

// The rescue returns to the accept round when the victim accept was interrupte-
// d or the queued peer aborted: neither says the backlog was empty. Any other
// failure (notably EAGAIN) means nothing was waiting, so the round should stop
// rather than spend its remaining budget.
inline bool accept_salvage_retries(int victim_errno) noexcept {
    return victim_errno == EINTR || victim_errno == ECONNABORTED;
}

// EMFILE and ENFILE, answered without giving up the accept round. progress mea-
// ns a client was turned away or the round can retry immediately; backoff mean-
// s the table is full and nothing local can change that; stop means the wake w-
// as stale and the caller should return to epoll_wait.
inline server::accept_salvage
server::salvage_fd_exhaustion(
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

// Admission, options, peer keys and ticket for one accepted socket. The entry'-
// s fd_guard owns the socket until it is moved into out; every failure path le-
// aves it to close and releases any ticket through its destructor.
inline bool server::prepare_accept(
        accept_pending& entry, reactor*& target,
        reactor::new_conn_task& out) noexcept {
    fd_guard fd = std::move(entry.fd);
    bool reject = false;
    if (admitted_.load() >= static_cast<size_t>(cfg_.max_connections))
        reject = true;
    if (reject) {
        stats_.rejected.fetch_add(1, std::memory_order_relaxed);
        return false;
    }
    try {
        if (!accept_options_probed_) {
            accept_options_probed_ = true;
            accept_options_inherited_ = accept_options_inherited(fd.fd);
        }
        if (!accept_options_inherited_)
            apply_accept_options(fd.fd);

        std::string peer;
        std::optional<std::string> ip_key;
        std::string* key_ptr = nullptr;
        if (cfg_.max_connections_per_ip > 0) {
            ip_key.emplace();
            key_ptr = &*ip_key;
        }
        format_peer(entry.ss, entry.slen, &peer, key_ptr);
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
        // REACTOR_WAKE_TAG is 0. Skipping the wrap keeps that sentinel
        // unambiguous; the counter has to pass through 2^64 ids to get here,
        // so this is a formality that costs nothing.
        if (id == REACTOR_WAKE_TAG)
            id = next_conn_id_.fetch_add(1, std::memory_order_relaxed);
        // Submission consumes ownership on both success and rejection.
        // accepted is NOT bumped here: queueing a task is not a connection.
        // The reactor bumps it once the socket is registered in both maps, so
        // a task that fails during registration counts as rejected only.
        if (key_ptr) {
            admission_ticket ticket(
                admitted_, stats_.buffer_bytes, 0,
                ip_table_, std::move(*key_ptr));
            if (!ticket.acquire_ip(cfg_.max_connections_per_ip)) {
                // The ticket's destructor gives back the global count; no
                // per-IP slot was taken.
                stats_.rejected.fetch_add(1, std::memory_order_relaxed);
                stats_.ip_rejections.fetch_add(1, std::memory_order_relaxed);
                return false;
            }
            out.admission = std::move(ticket);
        } else {
            out.admission = admission_ticket(
                admitted_, stats_.buffer_bytes, 0);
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

// Dispatches one drained accept round. Bursts of consecutive sockets go to one
// reactor through the batch enqueue, so a burst costs one mutex and one wake p-
// er chunk; rounds shorter than a burst keep per-connection round-robin so lig-
// ht load still spreads across reactors.
inline void server::flush_accept_batch(
        accept_pending* batch, int count) noexcept {
    if (count <= 0) return;
    const bool chunked = static_cast<size_t>(count) >= k_conn_burst;
    const size_t step = chunked ? k_conn_burst : 1;
    for (size_t base = 0; base < static_cast<size_t>(count);) {
        const size_t chunk = std::min(step, static_cast<size_t>(count) - base);
        reactor* target = nullptr;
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

inline server::accept_wait_outcome
server::wait_for_accept_events(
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

inline bool server::drain_accept_events(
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

inline server::accept_batch_outcome
server::accept_round() noexcept {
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
                salvage_fd_exhaustion(accept_errno);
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

inline void server::accept_loop(
        std::promise<bool>& ready) noexcept {
    // One owner for every descriptor this thread opens. Constructed first, so
    // a failed setup, an exception from the accept path, and the normal loop
    // exit all run the same close block. Its absence was exactly the early
    // return that used to leak spare_fd_.
    accept_cleanup cleanup{this};
    try {
    const bool ok = open_accept_fds();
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
            accept_round() == accept_batch_outcome::round_stopped) {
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

inline bool server::on_connection_opened(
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

inline void server::on_connection_closed(uint64_t id) noexcept {
    conn_shard& shard = conn_shards_[conn_shard_for(id)];
    std::unique_lock<std::shared_mutex> lk(shard.mutex);
    shard.map.erase(id);
}

inline send_result server::send_to(uint64_t conn_id,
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
#ifndef TCP_SERVER_NO_SEND_FASTPATH
    if (reactor* local = reactor::current()) {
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

    // Reserve credit before allocating or encoding the frame: an overloaded
    // connection must refuse without paying for a copy that would be discarded.
    // See pending_bytes for why this being a best-effort soft limit is what
    // makes the relaxed orders there safe.
    const size_t frame_size = FRAME_HEADER_SIZE + len;
    size_t old = c->pending_bytes.load(std::memory_order_relaxed);
    for (;;) {
        if (old > cfg_.max_pending_bytes ||
            frame_size > cfg_.max_pending_bytes - old) {
            stats_.queue_drops.fetch_add(1, std::memory_order_relaxed);
            return send_result::overloaded;
        }
        if (c->pending_bytes.compare_exchange_weak(
                old, old + frame_size,
                std::memory_order_relaxed,
                std::memory_order_relaxed)) break;
    }
    // Return the reservation on either failure below (copy or queue refusal).
    struct pending_rollback {
        std::atomic<size_t>* pending;
        size_t bytes;
        void release() noexcept { pending = nullptr; }
        ~pending_rollback() {
            if (pending)
                pending->fetch_sub(bytes, std::memory_order_relaxed);
        }
    } rollback{&c->pending_bytes, frame_size};

    std::vector<uint8_t> frame;
    try {
        frame.resize(frame_size);
        encode_frame_into(frame.data(), frame_type::DATA, data, len);
    } catch (...) {
        return send_result::overloaded;
    }

    reactor* owner = c->owner;
    if (!owner || !owner->submit_send(conn_id, std::move(frame)))
        return send_result::overloaded;
    rollback.release();
    return send_result::ok;
}

inline bool server::close_connection(uint64_t conn_id) noexcept {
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

inline uint16_t server::port() const noexcept {
    return bound_port_.load(std::memory_order_acquire);
}

inline size_t server::conn_count() const noexcept {
    size_t n = 0;
    for (const auto& shard : conn_shards_) {
        std::shared_lock<std::shared_mutex> lk(shard.mutex);
        n += shard.map.size();
    }
    return n;
}

inline std::vector<uint64_t> server::conn_ids() const {
    std::vector<uint64_t> out;
    for (const auto& shard : conn_shards_) {
        std::shared_lock<std::shared_mutex> lk(shard.mutex);
        out.reserve(out.size() + shard.map.size());
        for (const auto& kv : shard.map) out.push_back(kv.first);
    }
    return out;
}

inline void server::trim_buffer_pools() noexcept {
    // Serialize against start()/stop(): reactors_ is mutated by stop() and
    // cleared before the lifecycle mutex is released. try_to_lock keeps a
    // caller from blocking behind a long stop().
    std::unique_lock<std::mutex> lk(lifecycle_mutex_, std::try_to_lock);
    if (!lk.owns_lock() || !is_running()) return;
    for (auto& r : reactors_) {
        if (r) r->trim_pools();
    }
}

}  // namespace tcp_server
#endif  // TCP_SERVER_CONN_FSM_VOCABULARY_ONLY
