// A real reactor, driven with no server anywhere.
//
// Before the reactor_env seam this could not be written: a reactor held a
// pointer to the server and reached into it, so every reactor-level test needed
// an accept thread, a listening socket, shards, an admission table and a
// lifecycle. Here the reactor is built from a hand-made environment -- a
// settings struct, a stats sink, three callbacks, a run flag, the fault
// switches and a fake host -- and fed connections directly.
//
//   I1  echo through a handler, and the stats sink it reports to
//   I2  the cross-thread send path (submit_send) and its byte reservation
//   I3  PING answered with no handler installed
//   I4  an orderly close: FIN to the peer, connection_closed to the host
//   I5  the peer going away: connection_closed to the host, nothing aborted
//   I6  a reactor failure reaches the host, and its connections are reset
//   I7  stop() from inside a callback only asks the host (a thread cannot join itself)
//   I8  the run flag ends the loop without reporting a failure
//   I9  settings are honoured: an unknown frame type is refused, then delivered when allowed
//   I10 a host that declines a connection gets it rolled back
//   I11 stop() from a callback that fires during shutdown teardown only asks the host
//   I12 submit_new_connection starts the idle clock at handoff, not at time 0
//   I13 a null owner identity is never a callback scope
#include "tcp-server-mt.h"

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstdio>
#include <map>
#include <mutex>
#include <thread>
#include <vector>

using namespace tcp_server;

static int fails = 0;
#define CHECK(c) do { if (!(c)) { std::printf("  FAIL line %d: %s\n", __LINE__, #c); ++fails; } } while (0)

// ------------------------------------------------------------------ the fake host
struct fake_host : reactor_host {
    std::mutex mu;
    std::condition_variable cv;
    std::map<uint64_t, std::shared_ptr<connection>> open;
    std::vector<uint64_t> closed;
    int failures = 0, stops = 0;
    reactor* failed_reactor = nullptr;
    bool accept = true;

    bool connection_opened(uint64_t id, std::shared_ptr<connection> c) noexcept override {
        std::lock_guard<std::mutex> lk(mu);
        if (!accept) return false;
        open[id] = std::move(c);
        cv.notify_all();
        return true;
    }
    void connection_closed(uint64_t id) noexcept override {
        std::lock_guard<std::mutex> lk(mu);
        open.erase(id);
        closed.push_back(id);
        cv.notify_all();
    }
    void reactor_failed(reactor* r) noexcept override {
        std::lock_guard<std::mutex> lk(mu);
        ++failures;
        failed_reactor = r;
        cv.notify_all();
    }
    void stop_requested() noexcept override {
        std::lock_guard<std::mutex> lk(mu);
        ++stops;
        cv.notify_all();
    }
    // system_clock wait_until uses pthread_cond_timedwait rather than
    // pthread_cond_clockwait, which TSan intercepts reliably. wait_for uses
    // steady_clock and makes TSan report a false double-lock of mu.
    template <class P> bool wait(P pred, int ms = 3000) {
        std::unique_lock<std::mutex> lk(mu);
        const auto deadline = std::chrono::system_clock::now() +
                              std::chrono::milliseconds(ms);
        while (!pred()) {
            if (cv.wait_until(lk, deadline) == std::cv_status::timeout)
                return pred();
        }
        return true;
    }
    // Every read from outside the reactor's thread goes through the lock.
    size_t open_count() { std::lock_guard<std::mutex> lk(mu); return open.size(); }
    size_t closed_count() { std::lock_guard<std::mutex> lk(mu); return closed.size(); }
    int stop_count() { std::lock_guard<std::mutex> lk(mu); return stops; }
    uint64_t closed_at(size_t i) { std::lock_guard<std::mutex> lk(mu); return closed.at(i); }
    int failure_count() { std::lock_guard<std::mutex> lk(mu); return failures; }
    reactor* last_failed() { std::lock_guard<std::mutex> lk(mu); return failed_reactor; }
    std::shared_ptr<connection> conn(uint64_t id) {
        std::lock_guard<std::mutex> lk(mu);
        auto it = open.find(id);
        return it == open.end() ? nullptr : it->second;
    }
};

// ------------------------------------------------------------------ the environment
struct world {
    fake_host host;
    server_stats stats;
    message_handler_fn msg;
    conn_state_handler_fn state;
    close_handler_fn close;
    std::atomic<server_life> life{server_life::running};
    std::atomic<bool> failed{false};
    std::atomic<int> start_after{-1};
    std::atomic<bool> close_enqueue{false}, worker{false};
    std::atomic<int> worker_reactor{-1};
    std::atomic<reactor_slot*> slots{nullptr};
    reactor_settings settings;

    world() {
        settings.max_connections = 1000;
        settings.tick_ms = 50;
        settings.idle_timeout_ms = 60000;
        settings.close_linger_ms = 2000;
        settings.frame_assembly_timeout_ms = 300000;
        settings.rbuf_capacity = MAX_FRAME_SIZE;
        settings.wbuf_capacity = MAX_FRAME_SIZE;
        settings.max_pending_bytes = MAX_FRAME_SIZE;
        settings.write_budget_bytes = 256 * 1024;
        settings.read_high_watermark_bytes = MAX_FRAME_SIZE * 3 / 4;
        settings.read_low_watermark_bytes = MAX_FRAME_SIZE * 3 / 8;
    }
    reactor_env env() {
        return reactor_env{this, host, settings, stats, msg, state, close,
                           run_view{life, failed},
                           reactor_faults{start_after, close_enqueue, worker, worker_reactor},
                           slots};
    }
};

// a connected loopback pair: the reactor gets one end, the test keeps the other
struct tcp_pair {
    int server_end = -1, client_end = -1;
};
static tcp_pair make_pair() {
    tcp_pair p;
    const int ls = ::socket(AF_INET, SOCK_STREAM, 0);
    sockaddr_in a{}; a.sin_family = AF_INET; inet_pton(AF_INET, "127.0.0.1", &a.sin_addr);
    ::bind(ls, reinterpret_cast<sockaddr*>(&a), sizeof a);
    socklen_t l = sizeof a; ::getsockname(ls, reinterpret_cast<sockaddr*>(&a), &l);
    ::listen(ls, 1);
    p.client_end = ::socket(AF_INET, SOCK_STREAM, 0);
    ::connect(p.client_end, reinterpret_cast<sockaddr*>(&a), sizeof a);
    p.server_end = ::accept4(ls, nullptr, nullptr, SOCK_NONBLOCK | SOCK_CLOEXEC);
    ::close(ls);
    timeval tv{3, 0}; setsockopt(p.client_end, SOL_SOCKET, SO_RCVTIMEO, &tv, sizeof tv);
    return p;
}
static std::vector<uint8_t> frame(frame_type t, const std::string& body = "") {
    std::vector<uint8_t> f(FRAME_HEADER_SIZE + body.size());
    encode_frame_into(f.data(), t, body.data(), body.size());
    return f;
}
static bool recv_n(int fd, uint8_t* p, size_t n) {
    while (n) { const ssize_t k = ::recv(fd, p, n, 0); if (k <= 0) return false; p += k; n -= k; }
    return true;
}
static bool at_eof(int fd) { uint8_t b; return ::recv(fd, &b, 1, 0) == 0; }
template <class P> static bool wait_for(P pred, int ms = 3000) {
    for (int i = 0; i < ms / 2; ++i) { if (pred()) return true; std::this_thread::sleep_for(std::chrono::milliseconds(2)); }
    return pred();
}

// hand a connection to the reactor and wait until the host has seen it
static uint64_t admit(reactor& r, world& w, tcp_pair& p, uint64_t id) {
    CHECK(r.submit_new_connection(fd_guard(p.server_end), "test:peer", id, admission_ticket{}));
    CHECK(w.host.wait([&] { return w.host.open.count(id) != 0; }));
    return id;
}

// ------------------------------------------------------------------ tests
static void i1_echo_and_stats() {
    std::puts("I1. echo through a handler, and the stats sink");
    world w;
    w.msg = [&](uint64_t id, const uint8_t* p, size_t n) {
        send_result res = send_result::closed;
        reactor::current()->try_send_local(&w, id, p, n, &res);   // the owner-thread fast path
    };
    reactor r(0, w.env());
    CHECK(r.start());
    auto p = make_pair(); admit(r, w, p, 7);
    const auto f = frame(frame_type::DATA, "hello, reactor");
    CHECK(::send(p.client_end, f.data(), f.size(), 0) == static_cast<ssize_t>(f.size()));
    std::vector<uint8_t> back(f.size());
    CHECK(recv_n(p.client_end, back.data(), back.size()));
    CHECK(back == f);
    CHECK(wait_for([&] { return w.stats.frames_recv == 1 && w.stats.frames_sent == 1; }));
    std::printf("  frames_recv=%lu frames_sent=%lu bytes_recv=%lu bytes_sent=%lu accepted=%lu\n",
                (unsigned long)w.stats.frames_recv.load(), (unsigned long)w.stats.frames_sent.load(),
                (unsigned long)w.stats.bytes_recv.load(), (unsigned long)w.stats.bytes_sent.load(),
                (unsigned long)w.stats.accepted.load());
    CHECK(w.stats.bytes_recv == f.size() && w.stats.bytes_sent == f.size());
    CHECK(w.stats.accepted == 1);
    ::close(p.client_end);
    r.stop();
    CHECK(w.stats.idle_timeouts == 0);
}

static void i2_cross_thread_send() {
    std::puts("I2. cross-thread send (submit_send) and its byte reservation");
    world w;
    reactor r(0, w.env());
    CHECK(r.start());
    auto p = make_pair(); admit(r, w, p, 9);
    auto c = w.host.conn(9); CHECK(c != nullptr);
    const auto f = frame(frame_type::DATA, std::string(5000, 'x'));
    c->pending_bytes.fetch_add(f.size());                   // the caller reserves; the reactor releases
    CHECK(r.submit_send(9, f));
    std::vector<uint8_t> back(f.size());
    CHECK(recv_n(p.client_end, back.data(), back.size()));
    CHECK(back == f);
    CHECK(wait_for([&] { return c->pending_bytes.load() == 0; }));     // fully released after the drain
    CHECK(wait_for([&] { return w.stats.frames_sent == 1; }));
    ::close(p.client_end);
    r.stop();
    CHECK(w.stats.idle_timeouts == 0);
}

static void i3_ping() {
    std::puts("I3. PING answered with no handler installed");
    world w;
    reactor r(0, w.env());
    CHECK(r.start());
    auto p = make_pair(); admit(r, w, p, 3);
    const auto ping = frame(frame_type::PING);
    ::send(p.client_end, ping.data(), ping.size(), 0);
    uint8_t b[8]; CHECK(recv_n(p.client_end, b, 8));
    CHECK(b[2] == 0 && b[3] == static_cast<uint8_t>(frame_type::PONG) && b[7] == 0);
    ::close(p.client_end);
    r.stop();
    CHECK(w.stats.idle_timeouts == 0);
}

static void i4_orderly_close() {
    std::puts("I4. an orderly close: FIN to the peer, connection_closed to the host");
    world w;
    reactor r(0, w.env());
    CHECK(r.start());
    auto p = make_pair(); admit(r, w, p, 11);
    CHECK(r.submit_close(11));
    CHECK(at_eof(p.client_end));                            // the server's FIN, not a reset
    ::shutdown(p.client_end, SHUT_WR);                      // and ours, so the close completes
    CHECK(w.host.wait([&] { return w.host.closed.size() == 1; }));
    CHECK(w.host.closed_at(0) == 11);
    CHECK(wait_for([&] { return w.stats.closed == 1; }));
    CHECK(w.stats.aborted == 0);
    ::close(p.client_end);
    r.stop();
    CHECK(w.stats.idle_timeouts == 0);
}

static void i5_peer_goes_away() {
    std::puts("I5. the peer going away: connection_closed to the host, nothing aborted");
    world w;
    reactor r(0, w.env());
    CHECK(r.start());
    auto p = make_pair(); admit(r, w, p, 13);
    ::shutdown(p.client_end, SHUT_RDWR); ::close(p.client_end);
    CHECK(w.host.wait([&] { return w.host.closed.size() == 1; }));
    CHECK(wait_for([&] { return w.stats.closed == 1; }));
    CHECK(w.stats.eof_reads >= 1);
    r.stop();
    CHECK(w.stats.idle_timeouts == 0);
}

static void i6_failure_reaches_host() {
    std::puts("I6. a reactor failure reaches the host; its connections are reset");
    world w;
    reactor r(0, w.env());
    CHECK(r.start());
    auto p = make_pair(); admit(r, w, p, 15);
    w.worker.store(true);                                   // the one-shot fault switch, through the environment
    CHECK(w.host.wait([&] { return w.host.failures == 1; }));
    CHECK(w.host.last_failed() == &r);
    // Failure teardown aborts the connection: SO_LINGER{1,0} sends RST and
    // the peer's recv() must fail with ECONNRESET, never an orderly EOF.
    uint8_t b;
    errno = 0;
    const ssize_t nrx = ::recv(p.client_end, &b, 1, 0);
    CHECK(nrx < 0 && errno == ECONNRESET);
    CHECK(w.host.wait([&] { return w.host.closed.size() == 1; }));
    CHECK(w.stats.aborted == 1);
    // Failure *policy* (count it, quarantine, was it the last reactor) is the host's: the
    // reactor reports and does not count its own death.
    CHECK(w.stats.reactor_failures == 0);
    ::close(p.client_end);
    r.stop();
    CHECK(w.stats.idle_timeouts == 0);
}

static void i7_stop_from_callback() {
    std::puts("I7. stop() from inside a callback only asks the host");
    world w;
    reactor* rp = nullptr;
    w.msg = [&](uint64_t, const uint8_t*, size_t) { rp->stop(); };     // runs on the reactor's own thread
    reactor r(0, w.env()); rp = &r;
    CHECK(r.start());
    auto p = make_pair(); admit(r, w, p, 17);
    const auto f = frame(frame_type::DATA, "stop");
    ::send(p.client_end, f.data(), f.size(), 0);
    CHECK(w.host.wait([&] { return w.host.stops == 1; }));            // asked, did not join itself
    ::close(p.client_end);
    r.stop();                                                          // the controlling thread joins
    CHECK(w.stats.idle_timeouts == 0);
}

static void i8_run_flag_ends_loop() {
    std::puts("I8. the run flag ends the loop without reporting a failure");
    world w;
    reactor r(0, w.env());
    CHECK(r.start());
    auto p = make_pair(); admit(r, w, p, 19);
    w.life.store(server_life::stopping);
    CHECK(w.host.wait([&] { return w.host.closed.size() == 1; }));    // the loop saw the flag and tore down
    CHECK(w.host.failure_count() == 0);
    CHECK(w.stats.reactor_failures == 0);
    ::close(p.client_end);
    r.stop();
    CHECK(w.stats.idle_timeouts == 0);
}

static void i9_settings_are_honoured() {
    std::puts("I9. settings are honoured: unknown frame type refused, then delivered when allowed");
    for (int allow = 0; allow < 2; ++allow) {
        world w; w.settings.allow_unknown_frame_types = allow != 0;
        std::atomic<int> delivered{0};
        w.msg = [&](uint64_t, const uint8_t*, size_t) { ++delivered; };
        reactor r(0, w.env());
        CHECK(r.start());
        auto p = make_pair(); admit(r, w, p, 21);
        const auto f = frame(static_cast<frame_type>(0x00FF), "x");
        ::send(p.client_end, f.data(), f.size(), 0);
        if (!allow) {
            CHECK(w.host.wait([&] { return w.host.closed.size() == 1; }));
            CHECK(w.stats.unknown_frame_types == 1 && delivered == 0);
        } else {
            CHECK(wait_for([&] { return delivered == 1; }));
            CHECK(w.stats.unknown_frame_types == 0 && w.host.closed_count() == 0);
        }
        std::printf("  allow_unknown_frame_types=%d: delivered=%d unknown_frame_types=%lu\n", allow, delivered.load(), (unsigned long)w.stats.unknown_frame_types.load());
        ::close(p.client_end);
        r.stop();
        CHECK(w.stats.idle_timeouts == 0);
    }
}

static void i10_host_declines() {
    std::puts("I10. a host that declines a connection gets it rolled back");
    world w; w.host.accept = false;
    reactor r(0, w.env());
    CHECK(r.start());
    auto p = make_pair();
    CHECK(r.submit_new_connection(fd_guard(p.server_end), "test:peer", 23, admission_ticket{}));
    CHECK(wait_for([&] { return w.stats.rejected == 1; }));
    CHECK(w.stats.accepted == 0);
    CHECK(w.host.open_count() == 0);
    ::close(p.client_end);
    r.stop();
    CHECK(w.stats.idle_timeouts == 0);
}

static void i11_stop_from_teardown_callback() {
    std::puts("I11. stop() from a callback that fires during shutdown teardown only asks the host");
    world w;
    reactor* rp = nullptr;
    w.state = [&](uint64_t, const std::string&, bool open) { if (!open) rp->stop(); };   // runs while stop() is tearing down
    reactor r(0, w.env()); rp = &r;
    CHECK(r.start());
    auto p = make_pair(); admit(r, w, p, 25);
    r.stop();                                                // the controlling thread stops the reactor...
    CHECK(w.host.wait([&] { return w.host.stops == 1; }, 500));   // ...and the callback's stop() only asked
    ::close(p.client_end);
    CHECK(w.stats.idle_timeouts == 0);
}

static void i12_idle_clock_starts_at_handoff() {
    std::puts("I12. submit_new_connection starts the idle clock at handoff");
    world w;
    reactor r(0, w.env());
    CHECK(r.start());
    auto p = make_pair(); admit(r, w, p, 27);
    std::this_thread::sleep_for(std::chrono::milliseconds(250));   // 5 ticks at tick_ms=50; idle_timeout_ms is 60000
    CHECK(w.stats.idle_timeouts == 0);
    CHECK(w.host.open_count() == 1);
    CHECK(w.host.closed_count() == 0);
    uint8_t b;
    const ssize_t k = ::recv(p.client_end, &b, 1, MSG_PEEK | MSG_DONTWAIT);
    CHECK(k < 0 && (errno == EAGAIN || errno == EWOULDBLOCK));      // no FIN, RST or stray bytes
    ::close(p.client_end);
    r.stop();
    CHECK(w.stats.idle_timeouts == 0);
}

static void i13_null_owner_is_not_a_callback() {
    std::puts("I13. a null owner identity never matches a callback scope");
    CHECK(!in_callback_of(nullptr));
    world w;
    auto env = w.env();
    env.owner = nullptr;
    const int stops_before = w.host.stop_count();
    {
        reactor r(0, env);
        CHECK(r.start());
        std::this_thread::sleep_for(std::chrono::milliseconds(30));
        r.stop();   // called on an external thread: must stop and join, not request stop
        CHECK(w.host.stop_count() == stops_before);
        CHECK(w.stats.idle_timeouts == 0);
    }
}

int main() {
    i1_echo_and_stats(); i2_cross_thread_send(); i3_ping(); i4_orderly_close(); i5_peer_goes_away();
    i6_failure_reaches_host(); i7_stop_from_callback(); i8_run_flag_ends_loop(); i9_settings_are_honoured();
    i10_host_declines(); i11_stop_from_teardown_callback();
    i12_idle_clock_starts_at_handoff(); i13_null_owner_is_not_a_callback();
    std::printf("\n%s (%d failures)\n", fails ? "FAILED" : "ALL PASSED", fails);
    return fails != 0;
}
