// verify/suites/close_semantics.cpp -- what the peer actually observes at close time.
//
// This is the runtime counterpart to the compile-only check: it asserts on wire
// behaviour that a compiler cannot see, and that P1-4 changed.
//
//   A. send_to(reply) then close_connection() -- the ordinary "answer, then hang
//      up" pattern -- must deliver the reply and end with FIN. Before P1-4 the
//      close could overtake the queued reply, leaving the client with RST and no
//      payload.
//   A2. A handler can borrow two consecutive payloads and then request a close
//      without corrupting the second frame or the FIN exchange.
//   A3. A payload split 2+14 bytes across the read-ring boundary reaches the
//      handler intact and can be echoed from its borrowed pointer.
//   B. close_connection() while the client still has an unread request in flight
//      must not turn into RST just because input was pending (close() on a socket
//      with unread data resets the connection).
//   C. A protocol violation (bad magic) is still an explicit abort -> RST, so the
//      peer cannot mistake a truncated stream for a complete one.
//   D. Every connection ends up accounted for: accepted == closed when idle, and
//      the reservation for dropped output does not leak into connection_count.
//   E. A peer that half-closes (request, then shutdown(SHUT_WR)) is still owed
//      the answer: every reply the handler queued must reach it, ahead of the
//      FIN. And while that answer drains, the reactor must not busy-poll --
//      level-triggered EPOLLIN on a FIN'd socket returns from every epoll_wait,
//      so eof_reads (FIN wakes) must stay flat during the drain, not run away.
//   F. Twenty rounds of "close as soon as you know a request arrived". The
//      window this pokes at is microseconds wide: a request has been read and
//      handled, but the reply task its handler enqueued has not run yet. A
//      close landing in it finds nothing further to read, parks immediately,
//      and every reply task behind it then runs against a connection that is
//      already `closing` -- which submit_send refuses. Traced once under TSan:
//      SUBMIT_SEND(answer A) SUBMIT_CLOSE SUBMIT_SEND(answer B) TASK_SEND(A)
//      PARK_IMMEDIATE TASK_SEND(B) -> REFUSE, 11 of 22 bytes delivered.
//      One round mostly misses it; twenty mostly do not.
//   G. The two sent-counters must describe one exchange, not two. frames_sent
//      used to move when a frame entered wbuf while bytes_sent moved when bytes
//      left the socket, and nothing ever subtracted a frame a later abort
//      dropped: 255 frames "sent", 96 delivered, no way to reconcile. Both
//      now move at the kernel boundary, so with uniform frames frames_sent
//      must equal bytes_sent / wireSize -- exactly, whatever the socket buffer
//      happened to absorb.
//
// Build (Linux only):
//   g++ -std=c++17 -Wall -Wextra -pthread verify/suites/close_semantics.cpp -o close_semantics
//
// Exit code 0 = all cases passed.
#include <arpa/inet.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <sys/socket.h>
#include <unistd.h>

#include <atomic>
#include <cerrno>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <mutex>
#include <string>
#include <thread>
#include <vector>

#include "harness.h"
#include "tcp-server-mt.h"

using industrial::close_action;
using industrial::conn_machine;
using industrial::drain_outcome;
using industrial::frame_type;
using industrial::multi_reactor_server;
using industrial::ring_buffer;
using industrial::send_result;

namespace {

int g_failures = 0;
// Answered once, up front: everything else in this file reads the wire, and how
// much of the wire there is to read depends on this.
bool g_zero_linger = true;

void expect(bool ok, const char* what) {
    std::printf("  [%s] %s\n", ok ? "PASS" : "FAIL", what);
    if (!ok) ++g_failures;
}

// ---- client side -----------------------------------------------------------

// Is anything listening on this port at all? Used to tell "server failed to
// bind" apart from "server bound but the accept loop never ran".
bool port_is_listening(uint16_t port) {
    int fd = ::socket(AF_INET, SOCK_STREAM, 0);
    if (fd < 0) return false;
    struct sockaddr_in sa{};
    sa.sin_family = AF_INET;
    sa.sin_port   = htons(port);
    sa.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
    bool ok = ::connect(fd, (struct sockaddr*)&sa, sizeof(sa)) == 0;
    ::close(fd);
    return ok;
}

// Three ways a read can end, kept apart on purpose. "orderly FIN", "nothing ever
// arrived" and "RST" all leave recv() in a state that reads like success to a
// caller who only asks "was it a reset?", and only the third is what case C is
// actually about. Collapsing them is how a missing RST hides behind a clean FIN
// and looks like a server that merely forgot to abort.
enum class read_end { invalid, fin, timeout, reset };

const char* read_end_name(read_end e) {
    switch (e) {
        case read_end::fin:     return "FIN (orderly)";
        case read_end::timeout: return "nothing arrived within the timeout";
        case read_end::reset:   return "RST";
        default:               return "no descriptor";
    }
}

// Reads until FIN or RST. Returns bytes received and reports which of the three
// endings it saw. An invalid descriptor reports invalid rather than either of the
// other two, so "no connection" cannot masquerade as a wire outcome either.
std::vector<uint8_t> read_to_end(int fd, read_end& end, int timeout_ms) {
    std::vector<uint8_t> out;
    uint8_t buf[4096];
    end = read_end::invalid;
    if (fd < 0) return out;

    struct timeval tv{};
    tv.tv_sec  = timeout_ms / 1000;
    tv.tv_usec = (timeout_ms % 1000) * 1000;
    setsockopt(fd, SOL_SOCKET, SO_RCVTIMEO, &tv, sizeof(tv));

    for (;;) {
        ssize_t n = ::recv(fd, buf, sizeof(buf), 0);
        if (n > 0) { out.insert(out.end(), buf, buf + n); continue; }
        if (n == 0) { end = read_end::fin; break; }         // orderly FIN
        if (errno == EINTR) continue;
        if (errno == EAGAIN || errno == EWOULDBLOCK) { end = read_end::timeout; break; }
        end = read_end::reset;                              // ECONNRESET etc.
        break;
    }
    return out;
}

// Does this kernel turn SO_LINGER{on,0} into an RST the peer can observe?
//
// Case C depends on it, and it is a property of the machine rather than of the
// server: the same object code produces a reset on one kernel and an orderly FIN
// on another. Asking first keeps the suite comparable across machines instead of
// turning a platform limitation into a standing "known failure" that eventually
// stops being read.
bool kernel_honours_zero_linger() {
    int ln = ::socket(AF_INET, SOCK_STREAM, 0);
    if (ln < 0) return false;
    struct sockaddr_in sa{};
    sa.sin_family = AF_INET;
    sa.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
    if (::bind(ln, (struct sockaddr*)&sa, sizeof(sa)) < 0) { ::close(ln); return false; }
    ::listen(ln, 4);

    socklen_t len = sizeof(sa);
    ::getsockname(ln, (struct sockaddr*)&sa, &len);
    int c = ::socket(AF_INET, SOCK_STREAM, 0);
    if (c < 0 || ::connect(c, (struct sockaddr*)&sa, sizeof(sa)) < 0) {
        if (c >= 0) ::close(c);
        ::close(ln);
        return false;
    }
    int sv = ::accept(ln, nullptr, nullptr);

    struct linger lg{};
    lg.l_onoff  = 1;
    lg.l_linger = 0;
    ::setsockopt(sv, SOL_SOCKET, SO_LINGER, &lg, sizeof(lg));
    ::close(sv);

    struct timeval tv{};
    tv.tv_sec = 1;
    ::setsockopt(c, SOL_SOCKET, SO_RCVTIMEO, &tv, sizeof(tv));
    char b[8];
    ssize_t n = ::recv(c, b, sizeof(b), 0);
    const bool honouring = (n < 0 && errno == ECONNRESET);
    ::close(c);
    ::close(ln);
    return honouring;
}

uint16_t pick_port() {
    int fd = ::socket(AF_INET, SOCK_STREAM, 0);
    struct sockaddr_in sa{};
    sa.sin_family = AF_INET;
    sa.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
    sa.sin_port = 0;
    ::bind(fd, (struct sockaddr*)&sa, sizeof(sa));
    socklen_t len = sizeof(sa);
    ::getsockname(fd, (struct sockaddr*)&sa, &len);
    uint16_t port = ntohs(sa.sin_port);
    ::close(fd);
    return port;
}

bool wait_for(int ms, const std::function<bool()>& pred) {
    for (int i = 0; i < ms / 10; ++i) {
        if (pred()) return true;
        std::this_thread::sleep_for(std::chrono::milliseconds(10));
    }
    return pred();
}

// Every counter, dumped as one line per phase. The whole point is to be able to
// read a failure off the deltas: accepted/rejected says whether the accept loop
// handed the connection over, queue_drops says whether the reactor refused the
// task, epoll_ctl_errors/rejected inside registers say whether the reactor took it
// and then dropped it, and reactor_failures says whether the worker is still
// alive at all. any one of those three looks identical from the client side.
void dump_stats(multi_reactor_server& server, const char* phase) {
    auto& st = server.stats();
    std::printf("    [%s] conns=%zu run=%d acc=%llu rej=%llu cls=%llu abt=%llu "
                "perr=%llu qdrop=%llu ctl=%llu rfail=%llu tasks=%llu depth=%llu "
                "frecv=%llu fsent=%llu eof=%llu\n",
                phase,
                server.connection_count(), (int)server.is_running(),
                (unsigned long long)st.accepted.load(),
                (unsigned long long)st.rejected.load(),
                (unsigned long long)st.closed.load(),
                (unsigned long long)st.aborted.load(),
                (unsigned long long)st.parse_errors.load(),
                (unsigned long long)st.queue_drops.load(),
                (unsigned long long)st.epoll_ctl_errors.load(),
                (unsigned long long)st.reactor_failures.load(),
                (unsigned long long)st.pending_tasks_total.load(),
                (unsigned long long)st.pending_tasks_depth.load(),
                (unsigned long long)st.frames_recv.load(),
                (unsigned long long)st.frames_sent.load(),
                (unsigned long long)st.eof_reads.load());
}

// ---- conn_machine unit transitions (no socket) -----------------------------
// The machine is the decision layer, so its branches can be driven directly
// with fake buffers. The deferral rules are the point: they need a queue round
// to land between two calls, which a live socket cannot schedule on demand.
// tcp_server_fsm_test.cpp covers the whole state space; these are the concrete
// scenarios that found each deferral bug, carried over from close_fsm.

struct fsm_fixture {
    ring_buffer          wbuf{4096};
    ring_buffer          rbuf{4096};
    std::atomic<size_t>  pending{0};
    conn_machine         sm;

    fsm_fixture() { sm.attach(&wbuf, &rbuf, &pending); }

    void buffered(size_t n) {
        uint8_t junk[256] = {};
        while (n > 0) {
            const size_t chunk = n < sizeof junk ? n : sizeof junk;
            rbuf.write(junk, chunk);
            n -= chunk;
        }
    }
    // handle_read records recv() == 0 in the machine before asking it what to
    // do; on_peer_fin requires that read side to be eof.
    void peer_fin() { sm.on_eof(); }
};

void run_conn_machine_unit_cases() {
    constexpr int64_t kNow = 1000;
    std::printf("== conn_machine unit transitions ==\n");
    {
        fsm_fixture x;
        x.buffered(100);
        expect(x.sm.on_request(kNow).action == close_action::drain_input,
               "on_request -> drain_input");
        expect(x.sm.state().close_input_bytes().value_or(-1) == 100,
               "on_request measures the close input budget");
    }
    {
        fsm_fixture x;
        x.buffered(100);
        x.sm.on_request(kNow);
        expect(x.sm.on_input_drained(1, 10) ==
                   close_action::defer_drain_input,
               "on_input_drained(served, more buffered) -> defer_drain_input");
    }
    {
        fsm_fixture x;
        x.sm.on_request(kNow);
        expect(x.sm.on_input_drained(1, 0) == close_action::defer_park,
               "on_input_drained(served, nothing buffered) -> defer_park");
    }
    {
        fsm_fixture x;
        x.pending = 1;
        x.sm.on_request(kNow);
        expect(x.sm.on_input_drained(0, 0) == close_action::defer_park,
               "on_input_drained(nothing served, replies queued)"
               " -> defer_park");
        expect(x.sm.on_input_drained(0, 0) == close_action::drain_wbuf,
               "the close deferral is one round only");
    }
    {
        fsm_fixture x;
        x.buffered(100);
        x.sm.on_request(kNow);
        expect(x.sm.on_input_drained(1, 10) ==
                   close_action::defer_drain_input,
               "input defer hands off");
        expect(x.sm.on_input_defer_failed() == close_action::defer_park,
               "on_input_defer_failed -> defer_park");
    }
    {
        // An input defer hand-off whose retry loses to the peer's FIN: the
        // peer-owned round wins, so there is nothing left to park when the
        // retry reports failure. The budget has to be measured first -- a
        // defer can only exist under a requested close.
        fsm_fixture x;
        x.buffered(100);
        x.pending = 1;
        x.sm.on_request(kNow);
        expect(x.sm.on_input_drained(1, 10) ==
                   close_action::defer_drain_input,
               "input defer hands off before the FIN");
        x.peer_fin();
        expect(x.sm.on_peer_fin() == close_action::defer_peer_closed,
               "a FIN with replies queued -> defer_peer_closed");
        expect(x.sm.on_input_defer_failed() == close_action::none,
               "on_input_defer_failed under peer_closed -> none");
    }
    {
        expect(industrial::conn_sm::on_drain_result(
                   drain_outcome::drained) == close_action::drain_complete,
               "on_drain_result(drained) -> drain_complete");
        expect(industrial::conn_sm::on_drain_result(
                   drain_outcome::stalled) == close_action::none,
               "on_drain_result(stalled) -> none");
        expect(industrial::conn_sm::on_drain_result(
                   drain_outcome::dead) == close_action::close_abort,
               "on_drain_result(dead) -> close_abort");
        expect(industrial::conn_sm::on_drain_result(
                   drain_outcome::error) == close_action::close_abort,
               "on_drain_result(error) -> close_abort");
    }
    {
        fsm_fixture x;
        uint8_t one = 0;
        x.wbuf.write(&one, 1);
        x.peer_fin();
        expect(x.sm.on_peer_fin() == close_action::none,
               "on_peer_fin with wbuf non-empty -> none");
    }
    {
        fsm_fixture x;
        x.pending = 1;
        x.peer_fin();
        expect(x.sm.on_peer_fin() == close_action::defer_peer_closed,
               "on_peer_fin with replies queued -> defer_peer_closed");
        expect(x.sm.on_peer_fin() == close_action::close_graceful,
               "the peer_closed deferral is one round only");
    }
    {
        // The close's park round is queued but still owed when the peer's FIN
        // arrives: the reply tasks it is waiting for are ahead of it in the
        // same batch. Reading the owed round as "already spent" returned
        // close_graceful and tore down over them.
        fsm_fixture x;
        x.pending = 1;
        x.sm.on_request(kNow);
        expect(x.sm.on_input_drained(1, 0) == close_action::defer_park,
               "on_input_drained(served, nothing buffered) -> defer_park");
        x.peer_fin();
        expect(x.sm.on_peer_fin() == close_action::defer_peer_closed,
               "a FIN while the close park round is owed ->"
               " defer_peer_closed");
    }
    {
        fsm_fixture x;
        expect(x.sm.on_graceful(kNow).action == close_action::drain_wbuf,
               "on_graceful -> drain_wbuf");
        x.peer_fin();
        expect(x.sm.on_peer_fin() == close_action::send_fin,
               "on_peer_fin while closing, nothing owed -> send_fin");
    }
    {
        fsm_fixture x;
        x.peer_fin();
        expect(x.sm.on_peer_fin() == close_action::close_graceful,
               "on_peer_fin otherwise -> close_graceful");
    }
}

}  // namespace

int main() {
    // Unbuffered stdout: the server prints its warnings to stderr, which is
    // unbuffered. Without this the two streams interleave when piped, and an
    // interleaved failure log is worse than none.
    setvbuf(stdout, nullptr, _IONBF, 0);

    run_conn_machine_unit_cases();

    g_zero_linger = kernel_honours_zero_linger();
    std::printf("== kernel turns SO_LINGER{on,0} into an observable RST: %s ==\n",
                g_zero_linger ? "yes" : "NO - case C cannot assert it");

    // ---- server wiring -----------------------------------------------------
    std::atomic<int> handled{0};
    // Case A needs close-then-send-safe ordering, i.e. the close *after* the
    // echo. It is driven from the client side below: the handler only echoes.
    std::atomic<bool> close_after_reply{false};
    std::atomic<bool> reply_queued{false};
    // Case E: when >0, the handler answers with this many 32KB frames instead of
    // an echo -- an answer far larger than the client's receive buffer, so the
    // drain is still in progress while the client below is asleep.
    std::atomic<int> big_reply_frames{0};

    multi_reactor_server::config cfg;
    cfg.port = pick_port();
    cfg.bind_addr = "127.0.0.1";
    cfg.num_reactors = 2;
    // Switchable because pick_reactor() hands connections out round-robin: with
    // CS_REACTORS=1 every client lands on the same reactor, so a fault that
    // belongs to one worker and not another shows up as everything passing.
    if (const char* r = std::getenv("CS_REACTORS")) cfg.num_reactors = std::atoi(r);
    cfg.close_linger_ms = 300;          // keep the test short
    // Case E needs an answer that cannot drain into the kernel while the client
    // sleeps: loopback autotuning can grow the socket buffers into the
    // megabytes, so both the per-connection wbuf and the pending ceiling are
    // raised to hold an 8MB answer. (backpressure.cpp does the same, for the
    // same reason.)
    cfg.wbuf_capacity    = 32 * 1024 * 1024;
    cfg.max_pending_bytes = 32 * 1024 * 1024;
    std::printf("== target port: %u, bind_addr=%s, reactors=%d ==\n",
                (unsigned)cfg.port, cfg.bind_addr.c_str(), cfg.num_reactors);
    multi_reactor_server server(cfg);

    server.set_message_handler([&](uint64_t id, const uint8_t* p, size_t n) {
        handled.fetch_add(1);
        if (big_reply_frames.load() > 0) {
            const std::vector<uint8_t> chunk(32 * 1024, 0x5A);
            for (int i = 0, total = big_reply_frames.load(); i < total; ++i)
                server.send_to(id, chunk.data(), chunk.size());
            reply_queued.store(true);
            return;
        }
        server.send_to(id, p, n);                     // queue the reply
        reply_queued.store(true);
        if (close_after_reply.exchange(false)) {
            // Exactly the application pattern P1-4 is about: "answer, then hang
            // up". Both calls land on the same reactor queue, reply first.
            server.close_connection(id);
        }
    });

    if (!server.start()) {
        std::printf("server.start() FAILED (port %u) - nothing is listening; "
                    "every case below will fail for that reason alone\n",
                    (unsigned)cfg.port);
        return 1;
    }
    std::printf("== server.start() ok; is_running=%d ==\n", (int)server.is_running());
    if (!server.is_running()) {
        std::printf("WARNING: start() returned true but is_running() is false "
                    "- a component raised the failure flag during bring-up\n");
    }

    // Probe once here so a bind/accept-loop failure is reported before any case
    // runs, instead of being guessed at from a pile of per-case failures.
    if (!port_is_listening(cfg.port)) {
        std::printf("FATAL: nothing is listening on 127.0.0.1:%u after a "
                    "successful start() - the accept loop did not come up\n",
                    (unsigned)cfg.port);
    }

    dump_stats(server, "started");

    const uint16_t port = cfg.port;

    // ---- A: reply queued, then close (answer-then-hang-up) -----------------
    {
        std::printf("A. reply + close\n");
        dump_stats(server, "A.begin");
        harness::peer peer;
        expect(static_cast<bool>(peer.connect(port)), "client connected");
        const int fd = peer.fd();
        reply_queued.store(false);
        close_after_reply.store(true);
        // This case ends with the ordinary server-initiated graceful close: our
        // FIN goes out, and the peer answers with its own. On Linux that leaves
        // the socket with EPOLLHUP set. loop() used to look at HUP before
        // EPOLLIN, so it classified this final step as a broken connection --
        // counted it in `aborted` and dropped whatever the peer had sent.
        const uint64_t aborted_before = server.stats().aborted.load();
        const std::string payload = "ANSWER-42";
        peer.send(frame_type::DATA, payload.data(), payload.size());
        expect(wait_for(2000, [&] { return reply_queued.load(); }), "handler ran");

        read_end end = read_end::invalid;
        auto got = read_to_end(fd, end, 2000);
        peer.close();

        expect(end != read_end::reset, "peer got FIN, not RST");
        expect(got.size() == industrial::FRAME_HEADER_SIZE + payload.size(),
               "peer got exactly one framed reply");
        if (got.size() >= industrial::FRAME_HEADER_SIZE) {
            expect(std::memcmp(got.data() + industrial::FRAME_HEADER_SIZE,
                               payload.data(), payload.size()) == 0,
                   "reply payload intact");
        }
        expect(wait_for(2000, [&] { return server.connection_count() == size_t(0); }),
               "connection torn down after the FIN exchange");
        expect(server.stats().aborted.load() == aborted_before,
               "the peer's FIN after our own is an orderly close, not an abort");
        dump_stats(server, "A.end");
    }

    // ---- A2: close requested by a handler after two borrowed payloads ------
    {
        std::printf("A2. close_connection inside the message handler\n");
        multi_reactor_server::config close_cfg = harness::quiet_config(1);
        close_cfg.close_linger_ms = 300;
        std::atomic<multi_reactor_server*> closing_server{nullptr};
        std::atomic<int> seen{0};
        std::atomic<bool> payloads_ok{true};
        std::atomic<bool> close_accepted{false};
        harness::fixture closing(
            close_cfg,
            [&](uint64_t id, const uint8_t* p, size_t n) {
                const int call = seen.fetch_add(1) + 1;
                if (n != 3 ||
                    (call == 1 && std::memcmp(p, "one", 3) != 0) ||
                    (call == 2 && std::memcmp(p, "two", 3) != 0)) {
                    payloads_ok.store(false);
                }
                if (call == 2) {
                    close_accepted.store(
                        closing_server.load()->close_connection(id));
                }
            });
        closing_server.store(&closing.server());
        if (!closing.started()) {
            expect(false, "close-in-handler server started");
        } else {
            harness::peer peer;
            expect(static_cast<bool>(peer.connect(closing.port())),
                   "client connected");
            uint8_t stream[2 * (industrial::FRAME_HEADER_SIZE + 3)];
            industrial::encode_frame_into(stream, frame_type::DATA, "one", 3);
            industrial::encode_frame_into(
                stream + industrial::FRAME_HEADER_SIZE + 3,
                frame_type::DATA, "two", 3);
            expect(static_cast<bool>(peer.send_raw(stream, sizeof(stream))),
                   "two frames sent together");
            expect(wait_for(2000, [&] { return seen.load() == 2; }),
                   "both payloads reached the handler exactly once");
            expect(payloads_ok.load(), "both borrowed payloads stayed intact");
            expect(close_accepted.load(), "the handler queued the close");
            harness::close_kind end = harness::close_kind::any;
            const harness::status st = peer.read_to_end(nullptr, &end, 2000);
            peer.close();
            expect(static_cast<bool>(st) && end == harness::close_kind::fin,
                   "the handler-requested close ended with FIN");
            expect(wait_for(2000, [&] {
                       return closing.server().connection_count() == 0;
                   }), "the closed connection was reclaimed");
            expect(closing.stats().aborted.load() == 0,
                   "the handler-requested close did not abort");
        }
    }

    // ---- A4: repeated close_connection is idempotent; send after is closed -
    {
        std::printf("A4. repeated close_connection and send ordering\n");
        auto repeat_cfg = harness::quiet_config(1);
        repeat_cfg.close_linger_ms = 500;
        harness::fixture repeated(repeat_cfg);
        if (!repeated.started()) {
            expect(false, "repeated-close server started");
        } else {
            harness::peer peer;
            expect(static_cast<bool>(peer.connect(repeated.port())),
                   "client connected");
            expect(wait_for(2000, [&] {
                       return repeated.server().connection_count() == 1;
                   }), "connection registered before close");
            const auto ids = repeated.server().connection_ids();
            const uint64_t id = ids.empty() ? 0 : ids[0];
            const std::string payload = "ANSWER-REPEAT";
            expect(ids.size() == 1, "exactly one connection id");
            expect(repeated.server().send_to(id, payload.data(),
                                             payload.size()) ==
                       send_result::ok,
                   "reply queued before close");
            expect(repeated.server().close_connection(id),
                   "first close accepted");
            expect(repeated.server().close_connection(id),
                   "second close is accepted idempotently");
            harness::close_kind end = harness::close_kind::any;
            std::vector<uint8_t> got;
            const harness::status read_st =
                peer.read_to_end(&got, &end, 2000);
            peer.close();
            expect(static_cast<bool>(read_st) && end == harness::close_kind::fin,
                   "peer got FIN, not RST");
            expect(got.size() ==
                       industrial::FRAME_HEADER_SIZE + payload.size(),
                   "peer got exactly one framed reply");
            if (got.size() >= industrial::FRAME_HEADER_SIZE) {
                expect(std::memcmp(got.data() +
                                       industrial::FRAME_HEADER_SIZE,
                                   payload.data(), payload.size()) == 0,
                       "reply payload intact");
            }
            expect(wait_for(2000, [&] {
                       return repeated.server().connection_count() == 0;
                   }), "connection torn down after repeated close");
        }
    }

    // ---- A5: park_close after the peer FIN was already consumed ------------
    {
        std::printf("A5. park_close after peer FIN completes promptly\n");
        auto eof_cfg = harness::quiet_config(1);
        eof_cfg.tick_ms = 20;
        eof_cfg.close_linger_ms = 2000;
        std::atomic<bool> in_handler{false};
        std::atomic<bool> release_handler{false};
        std::atomic<bool> saw_peer_closed{false};
        std::atomic<multi_reactor_server*> eof_server{nullptr};
        harness::fixture eof_fix(
            eof_cfg,
            [&](uint64_t id, const uint8_t* p, size_t n) {
                multi_reactor_server* s =
                    eof_server.load(std::memory_order_acquire);
                if (s != nullptr) (void)s->send_to(id, p, n);
                in_handler.store(true, std::memory_order_release);
                while (!release_handler.load(std::memory_order_acquire))
                    std::this_thread::sleep_for(std::chrono::milliseconds(1));
            },
            [&](uint64_t, const std::string&, const char* reason) {
                if (reason != nullptr &&
                    std::strcmp(reason, "peer closed") == 0)
                    saw_peer_closed.store(true, std::memory_order_relaxed);
            });
        eof_server.store(&eof_fix.server(), std::memory_order_release);
        if (!eof_fix.started()) {
            expect(false, "peer-EOF park server started");
        } else {
            harness::peer peer;
            expect(static_cast<bool>(peer.connect(eof_fix.port())),
                   "client connected");
            expect(wait_for(2000, [&] {
                       return eof_fix.server().connection_count() == 1;
                   }), "connection registered");
            const auto ids = eof_fix.server().connection_ids();
            const uint64_t id = ids.empty() ? 0 : ids[0];
            const std::string payload = "PEER-EOF-REPLY";
            expect(!!peer.send(frame_type::DATA, payload.data(),
                               payload.size()), "request sent");
            expect(wait_for(2000, [&] { return in_handler.load(); }),
                   "handler running");
            ::shutdown(peer.fd(), SHUT_WR);
            expect(eof_fix.server().close_connection(id),
                   "close requested while peer FIN is pending");
            release_handler.store(true, std::memory_order_release);
            harness::close_kind end = harness::close_kind::any;
            std::vector<uint8_t> got;
            const harness::status read_st =
                peer.read_to_end(&got, &end, 2000);
            peer.close();
            expect(static_cast<bool>(read_st) && end == harness::close_kind::fin,
                   "peer got a prompt FIN");
            expect(got.size() ==
                       industrial::FRAME_HEADER_SIZE + payload.size(),
                   "queued reply survived the peer FIN");
            expect(wait_for(500, [&] {
                       return eof_fix.server().connection_count() == 0;
                   }), "connection released before close_linger");
            expect(eof_fix.stats().aborted.load() == 0,
                   "peer-EOF park did not abort");
            expect(wait_for(200, [&] {
                       return saw_peer_closed.load(std::memory_order_relaxed);
                   }), "close reason is peer closed");
        }
    }

    // ---- A3: a wrapped payload goes through parse_frames -------------------
    {
        std::printf("A3. wrapped payload reaches the handler intact\n");
        multi_reactor_server::config wrap_cfg = harness::quiet_config(1);
        wrap_cfg.rbuf_capacity = industrial::MAX_FRAME_SIZE;
        const std::vector<uint8_t> filler(wrap_cfg.rbuf_capacity - 18, 0xA5);
        const std::vector<uint8_t> wrapped{
            0x00, 0x01, 0x7F, 0x80, 0xFE, 0xFF, 0x10, 0x20,
            0x30, 0x40, 0x50, 0x60, 0x70, 0x55, 0xAA, 0x5A};
        std::atomic<multi_reactor_server*> wrap_server{nullptr};
        std::atomic<bool> first_seen{false};
        std::atomic<bool> first_ok{false};
        std::atomic<bool> wrapped_seen{false};
        std::atomic<bool> wrapped_ok{false};
        harness::fixture wrapping(
            wrap_cfg,
            [&](uint64_t id, const uint8_t* p, size_t n) {
                if (n == filler.size()) {
                    first_ok.store(p[0] == 0xA5 &&
                                   p[filler.size() - 1] == 0xA5);
                    first_seen.store(true);
                    return;
                }
                if (n == wrapped.size()) {
                    wrapped_ok.store(
                        std::memcmp(p, wrapped.data(), wrapped.size()) == 0);
                    wrapped_seen.store(true);
                    (void)wrap_server.load()->send_to(id, p, n);
                }
            });
        wrap_server.store(&wrapping.server());
        if (!wrapping.started()) {
            expect(false, "wrapped-payload server started");
        } else {
            harness::peer peer;
            expect(static_cast<bool>(peer.connect(wrapping.port())),
                   "client connected");
            // The first wire frame occupies capacity - 10 bytes. Once consumed,
            // the next frame's 8-byte header and two payload bytes occupy that
            // tail; its other 14 payload bytes wrap to the start of the ring.
            expect(static_cast<bool>(
                       peer.send(frame_type::DATA, filler.data(), filler.size())),
                   "the head-positioning frame was sent");
            expect(wait_for(5000, [&] { return first_seen.load(); }),
                   "the head-positioning frame was consumed");
            expect(first_ok.load(), "the positioning payload stayed intact");
            expect(static_cast<bool>(
                       peer.send(frame_type::DATA, wrapped.data(), wrapped.size())),
                   "the wrapped frame was sent");
            harness::frame echo;
            const harness::status st = peer.expect_frame(&echo, 5000);
            expect(static_cast<bool>(st), "the wrapped payload was echoed");
            expect(wrapped_seen.load() && wrapped_ok.load(),
                   "parse_frames reconstructed all 16 wrapped bytes");
            expect(echo.type == frame_type::DATA && echo.payload == wrapped,
                   "the handler could echo the wrapped borrowed pointer");
        }
    }

    // ---- B: close while the client still has data unread -------------------
    {
        std::printf("B. close with request in flight\n");
        dump_stats(server, "B.begin");
        // Take the ids that already exist: everything below must talk about the
        // connection this block creates. Taking "whichever one is first" used to
        // hand back a stale connection left behind by an earlier case, and each
        // assertion then passed against the wrong socket while the one under test
        // was quietly never closed.
        const auto preexisting = server.connection_ids();
        harness::peer peer;
        expect(static_cast<bool>(peer.connect(port)), "client connected");
        const int fd = peer.fd();
        uint64_t id = 0;
        expect(wait_for(2000, [&] {
                   for (uint64_t seen : server.connection_ids()) {
                       bool stale = false;
                       for (uint64_t old : preexisting) if (old == seen) stale = true;
                       if (!stale) { id = seen; return true; }
                   }
                   return false;
               }), "connection id observed");
        std::printf("      observed id=%llu (0 means the wait never saw one)\n",
                    (unsigned long long)id);

        // Two complete requests, then close. This case is about a request the
        // server has been handed but has not necessarily read yet, and whether
        // that stays true until the close lands cannot be left to timing: the
        // client would be asking the network stack to win a race against itself,
        // and sometimes it loses. bytes_recv says the bytes reached the server;
        // whether the reactor has read them is deliberately left open, which is
        // precisely what a graceful close has to cope with.
        const uint64_t sent_at = server.stats().bytes_recv.load();
        peer.send(frame_type::DATA, "one", 3);
        peer.send(frame_type::DATA, "two", 3);
        wait_for(2000, [&] {
            return server.stats().bytes_recv.load() >=
                   sent_at + 2 * (industrial::FRAME_HEADER_SIZE + 3);
        });
        server.close_connection(id);

        read_end end = read_end::invalid;
        auto got = read_to_end(fd, end, 2000);
        peer.close();
        expect(end != read_end::reset, "close did not degenerate into RST");
        std::printf("      wire ended with: %s\n", read_end_name(end));
        expect(!got.empty(), "at least the first reply was delivered");
        dump_stats(server, "B.end");
    }

    // ---- C: protocol violation must be an explicit abort -------------------
    {
        std::printf("C. bad magic -> abort\n");
        dump_stats(server, "C.begin");
        harness::peer peer;
        expect(static_cast<bool>(peer.connect(port)), "client connected");
        const int fd = peer.fd();
        uint8_t junk[16];
        std::memset(junk, 0x11, sizeof(junk));      // never a valid 0xEB90 header
        peer.send_raw(junk, sizeof(junk));

        read_end end = read_end::invalid;
        read_to_end(fd, end, 2000);
        peer.close();
        if (g_zero_linger) {
            expect(end == read_end::reset, "peer observes RST on a protocol violation");
        } else {
            // Not assertable here, and not because the server declined to abort:
            // the two counters below say it did. A bare socket pair asked for the
            // same thing ends in an orderly FIN on this kernel, so there is no
            // close -- however forceful -- that reaches a peer as a reset.
            std::printf("  [SKIP] no wire RST is observable on this kernel: it "
                        "ignores SO_LINGER{on,0} (checked against a bare socket "
                        "pair), so case C can only assert the server's own "
                        "evidence here\n");
        }
        expect(wait_for(2000, [&] { return server.stats().parse_errors.load() >= 1; }),
               "parse_errors counted");
        expect(wait_for(2000, [&] { return server.stats().aborted.load() >= 1; }),
               "aborted counted");
        dump_stats(server, "C.end");
    }

    // ---- E: peer half-closes while its answer is still queued ---------------
    {
        std::printf("E. peer FIN with replies still queued\n");
        dump_stats(server, "E.begin");
        harness::peer peer;
        expect(static_cast<bool>(peer.connect(port)), "client connected");
        const int fd = peer.fd();
        // Shrink the peer's receive buffer so the answer cannot drain into it
        // while the client sleeps: the server must park with bytes in wbuf,
        // which is exactly the state this case is about. (The kernel doubles
        // whatever is asked for here.) 64KB still leaves several megabytes of
        // the 8MB reply in wbuf, without 16KB's 200ms window-update trickle
        // making the drain take ~50s.
        int rcvbuf = 65536;
        setsockopt(fd, SOL_SOCKET, SO_RCVBUF, &rcvbuf, sizeof(rcvbuf));

        reply_queued.store(false);
        big_reply_frames.store(250);     // 250 x 32KB = 8MB: cannot drain in one go
        const std::string req = "half-close-then-answer";
        peer.send(frame_type::DATA, req.data(), req.size());
        // Done sending, still entitled to the answer. This is the HTTP/1.0-style
        // exchange: request, half-close, read until FIN.
        ::shutdown(fd, SHUT_WR);
        expect(wait_for(2000, [&] { return reply_queued.load(); }), "handler ran");
        big_reply_frames.store(0);

        const size_t want_bytes =
            250 * (industrial::FRAME_HEADER_SIZE + 32 * 1024);

        // The parked-drain window: nobody reads at this end for 250ms, so wbuf
        // stays non-empty the whole time. eof_reads counts how often the reactor
        // woke to the same FIN -- with read interest left armed that is once
        // per epoll_wait, i.e. thousands of times in this window.
        const uint64_t e0 = server.stats().eof_reads.load();
        std::this_thread::sleep_for(std::chrono::milliseconds(250));
        const uint64_t e1 = server.stats().eof_reads.load();
        std::printf("      eof_reads +%llu over the 250ms parked window\n",
                    (unsigned long long)(e1 - e0));
        expect(e1 - e0 <= 20, "no busy-poll on the peer's FIN while draining");

        read_end end = read_end::invalid;
        auto got = read_to_end(fd, end, 5000);
        peer.close();
        expect(end == read_end::fin, "wire ends with FIN, not RST or silence");
        std::printf("      wire ended with: %s, %zu of %zu bytes\n",
                    read_end_name(end), got.size(), want_bytes);
        expect(got.size() == want_bytes,
               "every queued reply survived the peer's half-close");
        dump_stats(server, "E.end");
    }

    // ---- F: a close racing the reply it is racing ---------------------------
    //
    // Case B closes once and hopes. This one asks the same question twenty
    // times, because the window it is about is microseconds wide and a single
    // attempt mostly misses it: the two requests have been parsed and their
    // handler has run, but the reply tasks those handlers enqueued have not
    // been executed yet. When the close arrives in that window, drainInput
    // ThenClose finds nothing left to read, parks immediately, and the reply
    // tasks then run against a connection that is already `closing` -- which
    // submit_send refuses. From the client this looks like a server that took
    // the request in, ran the handler, delivered nothing, and hung up politely.
    {
        std::printf("F. 20 rounds of close racing the reply\n");
        dump_stats(server, "F.begin");
        const auto preexisting = server.connection_ids();
        const int rounds = 20;
        // Two requests of three bytes, answered by an echo: exactly these bytes
        // every round, or an answer was produced and then refused.
        const size_t want_round = 2 * (industrial::FRAME_HEADER_SIZE + 3);
        int lost = 0;

        for (int round = 0; round < rounds; ++round) {
            harness::peer peer;
            if (!peer.connect(port)) {
                std::printf("      round %d: connect failed\n", round);
                ++lost;
                continue;
            }
            const int fd = peer.fd();
            peer.send(frame_type::DATA, "one", 3);
            peer.send(frame_type::DATA, "two", 3);
            // Close the instant the bytes are known to have arrived, which is
            // the earliest the application could know there is anything to wait
            // for -- polling every millimetre rather than every 10ms widens the
            // window from "almost never" to "most attempts".
            const uint64_t sent_at = server.stats().bytes_recv.load();
            for (int i = 0; i < 2000; ++i) {
                if (server.stats().bytes_recv.load() >=
                    sent_at + 2 * (industrial::FRAME_HEADER_SIZE + 3)) break;
                std::this_thread::sleep_for(std::chrono::milliseconds(1));
            }
            for (uint64_t id : server.connection_ids()) {
                bool stale = false;
                for (uint64_t old : preexisting) if (old == id) stale = true;
                if (!stale) server.close_connection(id);
            }

            read_end end = read_end::invalid;
            auto got = read_to_end(fd, end, 2000);
            peer.close();
            // Both requests were served before the close was asked for, so both
            // answers must arrive: anything less is an answer that existed and
            // was then refused. Judging a round on "did anything arrive at all"
            // lets a round that lost one of two replies pass.
            if (got.size() != want_round) {
                ++lost;
                std::printf("      round %d: %zu of %zu bytes (%s)\n", round,
                            got.size(), want_round, read_end_name(end));
            }
        }
        std::printf("      %d of %d rounds lost a reply they had produced\n",
                    lost, rounds);
        expect(lost == 0, "no round loses an answer it had already produced");
        dump_stats(server, "F.end");
    }

    // ---- F2: the peer FINs in the window F is about -------------------------
    //
    // Same window as F, plus the peer half-closing right after the close
    // request. The FIN used to be read as "the close's deferred park round is
    // spent": the connection was torn down in the same batch, ahead of the
    // reply tasks the park was waiting for, and the peer saw an orderly FIN
    // with no answers. Judging by the end alone would call that graceful;
    // only the byte count shows what the deferral lost.
    {
        std::printf("F2. 20 rounds of close racing the peer's FIN\n");
        dump_stats(server, "F2.begin");
        const auto preexisting = server.connection_ids();
        const int rounds = 20;
        const size_t want_round = 2 * (industrial::FRAME_HEADER_SIZE + 3);
        int lost = 0;

        for (int round = 0; round < rounds; ++round) {
            harness::peer peer;
            if (!peer.connect(port)) {
                std::printf("      round %d: connect failed\n", round);
                ++lost;
                continue;
            }
            const int fd = peer.fd();
            // Wait for the accept before sending: the close must be requested
            // while the reactor has not read the requests yet, so its drain
            // round serves them and defers the park with the replies queued.
            uint64_t id = 0;
            wait_for(2000, [&] {
                for (uint64_t seen : server.connection_ids()) {
                    bool stale = false;
                    for (uint64_t old : preexisting) if (old == seen) stale = true;
                    if (!stale) { id = seen; return true; }
                }
                return false;
            });
            peer.send(frame_type::DATA, "one", 3);
            peer.send(frame_type::DATA, "two", 3);
            server.close_connection(id);
            // Immediately after the close request: the FIN and the deferred
            // park round now race.
            ::shutdown(fd, SHUT_WR);

            read_end end = read_end::invalid;
            auto got = read_to_end(fd, end, 2000);
            peer.close();
            if (got.size() != want_round || end != read_end::fin) {
                ++lost;
                std::printf("      round %d: %zu of %zu bytes (%s)\n", round,
                            got.size(), want_round, read_end_name(end));
            }
        }
        std::printf("      %d of %d rounds lost an answer to the racing FIN\n",
                    lost, rounds);
        expect(lost == 0, "a racing FIN does not cut off queued answers");
        dump_stats(server, "F2.end");
    }

    // ---- G: the sent-counters describe one exchange, not two ---------------
    //
    // A peer that never reads forces the close to park on a full wbuf, and the
    // linger deadline then aborts it with output undelivered -- exactly the
    // situation someone would consult frames_sent to understand. Every reply
    // frame here is the same wire size, and at most one frame is ever mid-
    // flight, so if frames_sent really counts frames that left the socket,
    // bytes_sent / wireSize names the same number.
    {
        std::printf("G. counters across an aborted drain\n");
        multi_reactor_server::config gcfg;
        gcfg.bind_addr = "127.0.0.1";
        gcfg.port = pick_port();
        gcfg.num_reactors = 1;
        gcfg.idle_timeout_ms = 300;   // parks the close while output is stuck
        gcfg.close_linger_ms = 200;   // then expires it: abort with wbuf loaded
        gcfg.tick_ms = 20;
        gcfg.wbuf_capacity = 32 * 1024 * 1024;
        gcfg.max_pending_bytes = 32 * 1024 * 1024;

        multi_reactor_server gserver(gcfg);
        gserver.set_message_handler([&](uint64_t id, const uint8_t*, size_t) {
            // ~33MB of answer against a peer that will not read a byte: the
            // socket buffer takes what it takes, everything else waits in
            // wbuf for the linger deadline.
            const std::string blob(industrial::MAX_FRAME_PAYLOAD, 'g');
            for (int i = 0; i < 512; ++i)
                if (gserver.send_to(id, blob.data(), blob.size()) != send_result::ok) break;
        });
        expect(gserver.start(), "second server starts");
        harness::peer peer;
        expect(static_cast<bool>(peer.connect(gcfg.port)), "client connects");
        peer.send(frame_type::DATA, "go", 2);
        // Read nothing on purpose: idle (300ms) parks the close, linger
        // (200ms) aborts it, the rest is margin for the tick.
        std::this_thread::sleep_for(std::chrono::milliseconds(1500));

        const auto& gst = gserver.stats();
        const uint64_t wire = industrial::MAX_FRAME_SIZE;
        const uint64_t fsent = gst.frames_sent.load();
        const uint64_t bsent = gst.bytes_sent.load();
        std::printf("      frames_sent=%llu bytes_sent=%llu bytes_dropped=%llu aborted=%llu\n",
                    (unsigned long long)fsent, (unsigned long long)bsent,
                    (unsigned long long)gst.bytes_dropped.load(),
                    (unsigned long long)gst.aborted.load());
        expect(gst.aborted.load() >= 1, "the linger deadline aborted the parked close");
        expect(gst.bytes_dropped.load() > 0, "output was still undelivered at the abort");
        expect(bsent > 0, "some output did reach the socket");
        expect(fsent == bsent / wire,
               "frames_sent counts frames that left, not frames that were queued");

        peer.close();
        gserver.stop();
    }

    // ---- H: whole-server graceful stop -------------------------------------
    //
    // stop() is abortive: whatever is still open is aborted. stop_gracefully()
    // first stops accepting, then asks every connection to close, and waits
    // for the replies already queued to leave before the normal stop.
    {
        std::printf("H. graceful whole-server stop\n");
        multi_reactor_server::config hcfg;
        hcfg.bind_addr        = "127.0.0.1";
        hcfg.port            = 0;
        hcfg.num_reactors     = 2;
        hcfg.tick_ms          = 20;
        hcfg.idle_timeout_ms   = 60000;
        hcfg.close_linger_ms   = 2000;
        hcfg.wbuf_capacity    = 1 << 20;
        hcfg.max_pending_bytes = 1 << 20;

        std::atomic<multi_reactor_server*> hserver{nullptr};
        std::atomic<bool> replied{false};
        harness::fixture hfix(
            hcfg, [&](uint64_t id, const uint8_t*, size_t) {
                if (multi_reactor_server* hs = hserver.load())
                    (void)hs->send_to(id, "reply", 5);
                replied.store(true);
            });
        if (!hfix.started()) {
            expect(false, "graceful server starts");
        } else {
            hserver.store(&hfix.server());
            harness::peer peer;
            if (!peer.connect(hfix.port())) {
                expect(false, "graceful client connects");
            } else {
                peer.send(frame_type::DATA, "go", 2);
                expect(wait_for(2000, [&] { return replied.load(); }),
                       "graceful handler ran and queued its reply");

                bool drained = false;
                std::thread stopper([&] {
                    drained = hfix.server().stop_gracefully(3000);
                });

                harness::frame f;
                const harness::status fs = peer.expect_frame(&f, 2000);
                if (!fs) std::printf("      expect_frame: %s\n", fs.why.c_str());
                expect(static_cast<bool>(fs), "the queued reply arrived");
                expect(f.payload.size() == 5,
                       "the reply is the payload the handler queued");
                const harness::status cs =
                    peer.expect_close(harness::close_kind::fin, 2000);
                if (!cs) std::printf("      expect_close: %s\n", cs.why.c_str());
                expect(static_cast<bool>(cs), "the peer saw a FIN");

                peer.close();
                stopper.join();
                expect(drained, "stop_gracefully drained every connection");
                expect(hfix.server().connection_count() == 0,
                       "no connections left after the drain");
            }
        }
    }

    // ---- I: stop_gracefully asks each connection to close once ---------------
    //
    // The retry loop runs every 10ms for the whole timeout. close_connection()
    // queues a close task on every successful call, so asking every still-open
    // id on every pass made one parked connection accumulate a request per
    // tick -- on a server with many connections, enough to fill the reactor
    // queues and compete with the drain/park continuations the close itself
    // needs. A connection parked after its FIN (the peer has not answered it)
    // exposes the difference: there is nothing left to do but wait for
    // close_linger, and the old loop still queued ~30 requests in 300ms.
    {
        std::printf("I. stop_gracefully requests each close once\n");
        multi_reactor_server::config icfg;
        icfg.bind_addr     = "127.0.0.1";
        icfg.port          = 0;
        icfg.num_reactors  = 1;
        icfg.tick_ms       = 20;
        icfg.idle_timeout_ms = 60000;
        icfg.close_linger_ms = 5000;   // keep the close parked for the test

        harness::fixture ifix(icfg);
        if (!ifix.started()) {
            expect(false, "flood-test server starts");
        } else {
            harness::peer peer;
            if (!peer.connect(ifix.port())) {
                expect(false, "flood-test client connects");
            } else {
                // A partial frame is enough to register the connection and
                // gives the close nothing to serve, so the only task the close
                // itself queues is the request under test. The peer then never
                // answers the server's FIN, keeping the close parked.
                (void)peer.send(frame_type::DATA, "x", 1);
                expect(wait_for(2000, [&] {
                           return !ifix.server().connection_ids().empty();
                       }), "flood-test connection registered");
                std::this_thread::sleep_for(std::chrono::milliseconds(100));

                const uint64_t tasks_before =
                    ifix.server().stats().pending_tasks_total.load();
                const bool drained = ifix.server().stop_gracefully(300);
                const uint64_t tasks_after =
                    ifix.server().stats().pending_tasks_total.load();
                const uint64_t queued = tasks_after - tasks_before;
                std::printf("      close tasks queued during a 300ms stop: %llu\n",
                            (unsigned long long)queued);
                // One close request, plus at most a couple of continuation
                // hand-offs. One per 10ms pass would be ~30.
                expect(queued <= 10,
                       "stop_gracefully queues one close request, not one per pass");
                expect(ifix.server().stats().close_requests_dropped.load() == 0,
                       "no close request was refused");
                expect(!drained,
                       "the peer never answered the FIN, so the stop was not drained");
                peer.close();
            }
        }
    }

    // ---- J: unknown frame types --------------------------------------------
    //
    // The type is in the header, so the verdict must not wait for the declared
    // payload. These cases pin both halves: rejection happens from the eight
    // bytes of header (the assembly timeout is off, so a late check leaves the
    // connection open), an unknown type outranks an over-length length field,
    // and allow_unknown_frame_types delivers the frame instead of closing.
    {
        std::printf("J. unknown frame types\n");
        constexpr uint16_t kUnknown = 0x00FF;
        auto jcfg = harness::quiet_config();

        {   // J1: rejected from the header; the declared payload is never sent
            harness::fixture f(jcfg);
            harness::peer peer;
            if (!f.started() || !peer.connect(f.port())) {
                expect(false, "J1 server/client");
            } else {
                uint8_t hdr[industrial::FRAME_HEADER_SIZE];
                industrial::write_frame_header(
                    hdr, static_cast<frame_type>(kUnknown),
                    industrial::MAX_FRAME_PAYLOAD);
                expect(static_cast<bool>(peer.send_raw(hdr, sizeof(hdr))),
                       "J1 header sent without its payload");
                harness::close_kind end = harness::close_kind::any;
                const harness::status rs =
                    peer.read_to_end(nullptr, &end, 1000);
                if (!rs) std::printf("      read_to_end: %s\n", rs.why.c_str());
                expect(static_cast<bool>(rs),
                       "J1 the connection ended without the payload");
                expect(wait_for(2000, [&] {
                           return f.stats().unknown_frame_types.load() == 1;
                       }), "J1 unknown_frame_types counted");
                expect(f.stats().parse_errors.load() == 0,
                       "J1 parse_errors untouched");
            }
        }

        {   // J2: an unknown type outranks an over-length length field
            harness::fixture f(jcfg);
            harness::peer peer;
            if (!f.started() || !peer.connect(f.port())) {
                expect(false, "J2 server/client");
            } else {
                uint8_t hdr[industrial::FRAME_HEADER_SIZE];
                industrial::write_frame_header(
                    hdr, static_cast<frame_type>(kUnknown),
                    industrial::MAX_FRAME_PAYLOAD + 1);
                expect(static_cast<bool>(peer.send_raw(hdr, sizeof(hdr))),
                       "J2 foreign header with an arbitrary length sent");
                harness::close_kind end = harness::close_kind::any;
                const harness::status rs =
                    peer.read_to_end(nullptr, &end, 1000);
                if (!rs) std::printf("      read_to_end: %s\n", rs.why.c_str());
                expect(static_cast<bool>(rs), "J2 the connection ended");
                expect(wait_for(2000, [&] {
                           return f.stats().unknown_frame_types.load() == 1;
                       }), "J2 unknown_frame_types counted, not parse_errors");
                expect(f.stats().parse_errors.load() == 0,
                       "J2 over-length is not treated as a framing error");
            }
        }

        {   // J3: allow_unknown_frame_types delivers the frame as DATA
            auto opt = jcfg;
            opt.allow_unknown_frame_types = true;
            std::atomic<int>      got_len{0};
            std::atomic<unsigned> got_byte{0};
            harness::fixture f(opt,
                [&](uint64_t, const uint8_t* p, size_t n) {
                    got_len.store(static_cast<int>(n));
                    got_byte.store(n ? p[0] : 0);
                });
            harness::peer peer;
            if (!f.started() || !peer.connect(f.port())) {
                expect(false, "J3 server/client");
            } else {
                expect(static_cast<bool>(peer.send(
                           static_cast<frame_type>(kUnknown), "x", 1)),
                       "J3 unknown frame sent");
                expect(wait_for(2000, [&] { return got_len.load() == 1; }),
                       "J3 unknown type delivered when opted in");
                expect(got_byte.load() == 'x', "J3 payload intact");
                expect(static_cast<bool>(
                           peer.send(frame_type::PING, nullptr, 0)),
                       "J3 ping sent");
                harness::frame pong;
                const harness::status fs = peer.expect_frame(&pong, 2000);
                expect(static_cast<bool>(fs) &&
                       pong.type == frame_type::PONG,
                       "J3 connection still answers PING");
                expect(f.stats().unknown_frame_types.load() == 0,
                       "J3 opted-in delivery is not counted as a rejection");
            }
        }
    }

    // ---- D: accounting ------------------------------------------------------
    {
        std::printf("D. accounting\n");
        server.stop();
        dump_stats(server, "D.stopped");
        const auto& st = server.stats();
        expect(st.accepted.load() == st.closed.load(),
               "accepted == closed after all connections ended");
        expect(st.accepted.load() >= 3, "all three clients were accepted");
        std::printf("  accepted=%llu closed=%llu aborted=%llu dropped=%llu handled=%d\n",
                    (unsigned long long)st.accepted.load(),
                    (unsigned long long)st.closed.load(),
                    (unsigned long long)st.aborted.load(),
                    (unsigned long long)st.bytes_dropped.load(),
                    handled.load());
    }

    std::printf("%s (%d failure%s)\n", g_failures == 0 ? "ALL PASS" : "FAILURES",
                g_failures, g_failures == 1 ? "" : "s");
    return g_failures == 0 ? 0 : 1;
}
