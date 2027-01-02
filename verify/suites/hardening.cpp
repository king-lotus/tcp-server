// verify/suites/hardening.cpp -- the admission and identity guarantees added by the
// architecture-hardening pass.
//
//   A. connection ids are never reused, and the id-keyed event dispatch never
//      acts on a stale event (churn: connect/serve/close/reconnect);
//   B. a throwing close callback is contained and counted instead of taking
//      the process down, and the srv keeps serving;
//   C. the global buffer budget refuses an admission beyond its byte ceiling
//      and gives the reservation back when a connection closes;
//   D. the per-IP cap refuses a second connection from one address and admits
//      it again after the first is gone;
//   E. SO_REUSEPORT is opt-in: a duplicate bind fails by default and succeeds
//      only when the second srv asks for it.
//   G. the listener's socket options reach an accepted socket (inherited or
//      applied by the fallback), and IPv4 peer strings keep the exact format.
//
// Linux only. Exit code 0 = all cases passed.
#include <arpa/inet.h>
#include <netinet/in.h>
#include <sys/socket.h>
#include <unistd.h>

#include <atomic>
#include <chrono>
#include <cstdio>
#include <functional>
#include <memory>
#include <stdexcept>
#include <string>
#include <thread>
#include <vector>

#include "harness.h"
#include "tcp-server.h"

using tcp_server::frame_type;
using tcp_server::server;

namespace {

bool wait_for(int ms, const std::function<bool()>& pred) {
    for (int i = 0; i < ms / 10; ++i) {
        if (pred()) return true;
        std::this_thread::sleep_for(std::chrono::milliseconds(10));
    }
    return pred();
}

server::config base_config() {
    server::config cfg;
    cfg.bind_addr      = "127.0.0.1";
    cfg.port           = 0;
    cfg.num_reactors   = 1;
    cfg.tick_ms        = 20;
    cfg.idle_timeout_ms = 60000;
    cfg.close_linger_ms = 1000;
    return cfg;
}

}  // namespace

int main() {
    setvbuf(stdout, nullptr, _IONBF, 0);

    // ---- A: ids are unique and stale events cannot alias -------------------
    {
        std::printf("A. id churn: connect, serve, close, reconnect\n");
        std::vector<uint64_t> seen;
        std::atomic<server*> srv{nullptr};
        harness::fixture f(
            base_config(),
            [&](uint64_t cid, const uint8_t* p, size_t n) {
                if (auto* s = srv.load()) (void)s->send_to(cid, p, n);
            });
        srv.store(&f.server());
        if (!f.started()) {
            harness::expect(false, "start() ok");
        } else {
            constexpr int kRounds = 100;
            bool ids_increasing = true;
            for (int i = 0; i < kRounds; ++i) {
                harness::peer p;
                if (!p.connect(f.port())) {
                    harness::expect(false, "client connected");
                    break;
                }
                (void)p.send(frame_type::DATA, "x", 1);
                harness::frame echo;
                if (!p.expect_frame(&echo, 2000)) {
                    harness::expect(false, "echo arrived");
                    break;
                }
                const std::vector<uint64_t> ids = f.server().conn_ids();
                if (ids.size() == 1) {
                    if (!seen.empty() && ids[0] <= seen.back())
                        ids_increasing = false;
                    seen.push_back(ids[0]);
                }
                p.close();
                if (!wait_for(2000, [&] {
                        return f.server().conn_count() == 0;
                    })) {
                    harness::expect(false, "connection closed before the next round");
                    break;
                }
            }
            std::printf("      %zu ids recorded over %d rounds\n",
                        seen.size(), kRounds);
            harness::expect(seen.size() == kRounds,
                            "every round produced a connection id");
            harness::expect(ids_increasing,
                            "connection ids never repeat");
            harness::expect(wait_for(2000, [&] {
                                return f.stats().accepted.load() ==
                                       f.stats().closed.load();
                            }), "accepted == closed after the churn");
            harness::expect(f.stats().aborted.load() == 0,
                            "no orderly close was misread as an abort");
        }
    }

    // ---- B: a throwing close callback is contained -------------------------
    {
        std::printf("B. a throwing close callback does not kill the srv\n");
        std::atomic<int> closed{0};
        harness::fixture f(
            base_config(),
            [&](uint64_t cid, const uint8_t* p, size_t n) {
                (void)f.server().send_to(cid, p, n);
            },
            [&](uint64_t, const std::string&, const char*) {
                closed.fetch_add(1);
                throw std::runtime_error("application close handler");
            });
        if (!f.started()) {
            harness::expect(false, "start() ok");
        } else {
            harness::peer p;
            (void)p.connect(f.port());
            (void)p.send(frame_type::DATA, "x", 1);
            p.close();
            harness::expect(wait_for(2000, [&] { return closed.load() >= 1; }),
                            "the close callback ran");
            harness::expect(f.server().is_running(),
                            "the srv survived the throw");
            harness::expect(wait_for(2000, [&] {
                                return f.stats().callback_exceptions.load() >= 1;
                            }), "callback_exceptions counted it");

            harness::peer again;
            harness::expect(static_cast<bool>(again.connect(f.port())),
                            "a new connection is still accepted");
            (void)again.send(frame_type::DATA, "y", 1);
            harness::frame echo;
            harness::expect(static_cast<bool>(again.expect_frame(&echo, 2000)),
                            "and the srv still answers");
        }
    }

    // ---- C: the global buffer budget ---------------------------------------
    {
        std::printf("C. the buffer budget refuses past its byte ceiling\n");
        server::config cfg = base_config();
        cfg.max_connections = 10;
        const size_t per_conn = cfg.conn_buffer_bytes();
        cfg.max_total_buffer_bytes = 2 * per_conn;
        std::atomic<int> closed{0};
        harness::fixture f(
            cfg,
            [&](uint64_t cid, const uint8_t* p, size_t n) {
                (void)f.server().send_to(cid, p, n);
            },
            [&](uint64_t, const std::string&, const char*) {
                closed.fetch_add(1);
            });
        if (!f.started()) {
            harness::expect(false, "start() ok");
        } else {
            harness::peer a, b, c;
            (void)a.connect(f.port());
            (void)b.connect(f.port());
            (void)c.connect(f.port());
            // Buffers are lazy: idle connections reserve no bytes, so all
            // three are admitted before any traffic.
            harness::expect(wait_for(3000, [&] {
                                return f.server().conn_count() == 3;
                            }), "three idle connections admitted");
            harness::expect(f.stats().accepted.load() == 3,
                            "accepted counts the three idle connections");
            harness::expect(f.stats().buffer_bytes.load() == 0,
                            "idle connections reserve no buffer bytes");
            // Attach both buffers on a and b via echo traffic; they consume
            // the whole 2 * per_conn budget.
            harness::frame fa, fb;
            (void)a.send(frame_type::DATA, "a", 1);
            (void)b.send(frame_type::DATA, "b", 1);
            harness::expect(static_cast<bool>(a.expect_frame(&fa, 2000)) &&
                            fa.payload.size() == 1 && fa.payload[0] == 'a',
                            "a echoed");
            harness::expect(static_cast<bool>(b.expect_frame(&fb, 2000)) &&
                            fb.payload.size() == 1 && fb.payload[0] == 'b',
                            "b echoed");
            harness::expect(wait_for(2000, [&] {
                return f.stats().buffer_bytes.load() == 2 * per_conn;
                            }), "two attached connections fill the budget");
            // c's first read cannot reserve rbuf: the connection is closed
            // and the budget refusal is counted.
            const int closed_before_c = closed.load();
            (void)c.send(frame_type::DATA, "c", 1);
            harness::expect(wait_for(3000, [&] {
                                return f.stats().buffer_budget_rejections.load() >= 1;
                            }), "the third attach was refused by the byte ceiling");
            harness::expect(wait_for(3000, [&] {
                                return f.server().conn_count() == 2;
                            }), "the refused connection was closed");
            harness::expect(wait_for(2000, [&] {
                                return closed.load() > closed_before_c;
                            }), "the refused connection ran its close callback");
            c.close();

            const int before = closed.load();
            a.close();
            harness::expect(wait_for(2000, [&] {
                                return closed.load() > before;
                            }), "closing a connection released its reservation");
            harness::expect(wait_for(2000, [&] {
                                return f.stats().buffer_bytes.load() == per_conn;
                            }), "buffer bytes fell to one attached connection");
            harness::peer d;
            harness::expect(static_cast<bool>(d.connect(f.port())),
                            "the freed budget admits a new connection");
            harness::frame fd;
            (void)d.send(frame_type::DATA, "d", 1);
            harness::expect(static_cast<bool>(d.expect_frame(&fd, 2000)) &&
                            fd.payload.size() == 1 && fd.payload[0] == 'd',
                            "the new connection attaches buffers and answers");
            harness::expect(wait_for(2000, [&] {
                                return f.stats().buffer_bytes.load() == 2 * per_conn;
                            }), "the new connection refills the budget");
            f.stop();
            harness::expect(f.stats().buffer_bytes.load() == 0,
                            "stop releases all reserved buffer bytes");
        }
    }

    // ---- D: the per-IP cap -------------------------------------------------
    {
        std::printf("D. the per-IP cap refuses and later re-admits\n");
        server::config cfg = base_config();
        cfg.max_connections_per_ip = 1;
        std::atomic<int> closed{0};
        harness::fixture f(
            cfg,
            [&](uint64_t cid, const uint8_t* p, size_t n) {
                (void)f.server().send_to(cid, p, n);
            },
            [&](uint64_t, const std::string&, const char*) {
                closed.fetch_add(1);
            });
        if (!f.started()) {
            harness::expect(false, "start() ok");
        } else {
            harness::peer a, b;
            (void)a.connect(f.port());
            harness::expect(wait_for(2000, [&] {
                                return f.server().conn_count() == 1;
                            }), "the first connection is admitted");
            (void)b.connect(f.port());
            harness::expect(wait_for(3000, [&] {
                                return f.stats().ip_rejections.load() >= 1;
                            }), "the second connection from the same IP is refused");
            harness::expect(f.server().conn_count() == 1,
                            "only one connection from the address is live");
            b.close();

            const int before = closed.load();
            a.close();
            harness::expect(wait_for(2000, [&] {
                                return closed.load() > before;
                            }), "the first connection closed");
            harness::peer c;
            (void)c.connect(f.port());
            harness::expect(wait_for(2000, [&] {
                                return f.server().conn_count() == 1;
                            }), "the slot is available again");
        }
    }

    // ---- E: SO_REUSEPORT is opt-in -----------------------------------------
    {
        std::printf("E. SO_REUSEPORT is off unless asked for\n");
        server::config cfg = base_config();
        cfg.port = harness::free_port();
        cfg.reuse_port = false;
        server first(cfg);
        harness::expect(first.start(), "the first srv starts");
        if (first.is_running()) {
            server second(cfg);
            harness::expect(!second.start(),
                            "a duplicate bind is refused by default");
            if (second.is_running()) second.stop();
            first.stop();
        }

        cfg.port = harness::free_port();
        cfg.reuse_port = true;
        server shared_a(cfg);
        server shared_b(cfg);
        harness::expect(shared_a.start(), "the first reuse_port srv starts");
        harness::expect(shared_b.start(),
                        "a second srv may share the port when it opts in");
        if (shared_a.is_running()) shared_a.stop();
        if (shared_b.is_running()) shared_b.stop();
    }

    // ---- F: handlers cannot be installed while the srv runs -------------
    //
    // Installing one is a store into a std::function that every reactor reads
    // without synchronization. The setters used to accept the call anyway, so
    // the only thing between an application and that race was a comment. Now
    // the call is refused unless the lifecycle is stopped, and the refusal is
    // visible twice: the return value, and handler_installs_refused.
    {
        std::printf("F. handler installers are refused while running\n");
        server srv(base_config());
        std::atomic<int> which{0};
        harness::expect(srv.set_message_handler(
                            [&](uint64_t cid, const uint8_t*, size_t) {
                                which.store(1, std::memory_order_relaxed);
                                (void)srv.send_to(cid, "1", 1);
                            }), "the first install is accepted before start()");
        harness::expect(srv.start(), "start() ok");

        harness::expect(!srv.set_message_handler(
                            [&](uint64_t cid, const uint8_t*, size_t) {
                                which.store(2, std::memory_order_relaxed);
                                (void)srv.send_to(cid, "2", 1);
                            }), "an install while running is refused");
        harness::expect(!srv.set_close_handler(
                            [](uint64_t, const std::string&, const char*) {}),
                        "the close handler is refused the same way");
        harness::expect(!srv.set_conn_state_handler(
                            [](uint64_t, const std::string&, bool) {}),
                        "the state handler is refused the same way");
        harness::expect(srv.stats().handler_installs_refused.load() == 3,
                        "every refusal is counted");

        harness::peer peer;
        harness::expect(static_cast<bool>(peer.connect(srv.port())),
                        "client connected");
        (void)peer.send(frame_type::DATA, "q", 1);
        harness::frame reply;
        const harness::status st = peer.expect_frame(&reply, 2000);
        harness::expect(static_cast<bool>(st), "a reply came back", st.why);
        harness::expect(which.load() == 1,
                        "the refused install left the original handler in place");
        harness::expect(reply.payload.size() == 1 && reply.payload[0] == '1',
                        "and the reply is the one the original handler wrote");
        peer.close();

        srv.stop();
        harness::expect(srv.set_message_handler(
                            [&](uint64_t cid, const uint8_t*, size_t) {
                                (void)srv.send_to(cid, "3", 1);
                            }), "a stopped srv accepts a new handler");
        harness::expect(srv.start(), "the restart starts");
        {
            harness::peer again;
            harness::expect(static_cast<bool>(again.connect(srv.port())),
                            "the restarted srv accepts a client");
            (void)again.send(frame_type::DATA, "q", 1);
            harness::frame answer;
            const harness::status again_st = again.expect_frame(&answer, 2000);
            harness::expect(static_cast<bool>(again_st),
                            "the restarted srv answers", again_st.why);
            harness::expect(answer.payload.size() == 1 &&
                                answer.payload[0] == '3',
                            "the handler installed after stop() is the one running");
        }
        srv.stop();
    }

    // ---- G: listener options and the IPv4 peer-string fast path ------------
    {
        std::printf("G. listener options reach accepted sockets; IPv4 peer "
                    "format\n");
        const int l = ::socket(AF_INET, SOCK_STREAM | SOCK_CLOEXEC, 0);
        int one = 1;
        ::setsockopt(l, SOL_SOCKET, SO_REUSEADDR, &one, sizeof(one));
        tcp_server::apply_accept_options(l);
        struct sockaddr_in addr{};
        addr.sin_family = AF_INET;
        addr.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
        ::bind(l, reinterpret_cast<struct sockaddr*>(&addr), sizeof(addr));
        socklen_t addrlen = sizeof(addr);
        ::getsockname(l, reinterpret_cast<struct sockaddr*>(&addr), &addrlen);
        ::listen(l, 8);
        const int c = ::socket(AF_INET, SOCK_STREAM | SOCK_CLOEXEC, 0);
        ::connect(c, reinterpret_cast<struct sockaddr*>(&addr), sizeof(addr));
        const int s = ::accept(l, nullptr, nullptr);
        harness::expect(l >= 0 && c >= 0 && s >= 0,
                        "socket-option probe setup succeeded");
        if (s >= 0) {
            const bool inherited = tcp_server::accept_options_inherited(s);
            if (!inherited) tcp_server::apply_accept_options(s);
            harness::expect(
                tcp_server::accept_options_inherited(s),
                "accepted socket carries the listener options (inherited or "
                "fallback)");

            struct sockaddr_storage peer_addr{};
            socklen_t peer_len = sizeof(peer_addr);
            ::getpeername(s, reinterpret_cast<struct sockaddr*>(&peer_addr),
                          &peer_len);
            std::string peer, ip_key;
            tcp_server::format_peer(peer_addr, peer_len,
                                                   &peer, &ip_key);
            const auto* sin =
                reinterpret_cast<const struct sockaddr_in*>(&peer_addr);
            const std::string expected =
                "127.0.0.1:" +
                std::to_string(static_cast<unsigned>(ntohs(sin->sin_port)));
            harness::expect(peer == expected && ip_key == "127.0.0.1",
                            "IPv4 peer string and per-IP key match getnameinfo "
                            "format",
                            peer + " / " + ip_key);
            std::string peer_no_key;
            tcp_server::format_peer(peer_addr, peer_len,
                                                   &peer_no_key, nullptr);
            harness::expect(peer_no_key == expected,
                            "omitting the per-IP key keeps the peer string "
                            "format",
                            peer_no_key);
        }
        if (s >= 0) ::close(s);
        if (c >= 0) ::close(c);
        if (l >= 0) ::close(l);
    }

    // ---- H: admission ticket move/release accounting -----------------------
    {
        std::printf("H. admission ticket moves and releases once\n");
        std::atomic<size_t> count{0};
        std::atomic<size_t> bytes{0};
        std::shared_ptr<tcp_server::ip_admission> table =
            std::make_shared<tcp_server::ip_admission>();
        {
            tcp_server::admission_ticket first(
                count, bytes, 4096, table, "127.0.0.1");
            harness::expect(first.acquire_ip(1), "the IP slot was acquired");
            tcp_server::admission_ticket moved(std::move(first));
            tcp_server::admission_ticket assigned;
            assigned = std::move(moved);
            tcp_server::admission_ticket rival(
                count, bytes, 4096, table, "127.0.0.1");
            harness::expect(!rival.acquire_ip(1),
                            "the moved ticket still holds the IP slot");
            harness::expect(count.load() == 2 && bytes.load() == 8192,
                            "moving keeps one reservation per live ticket");
        }
        harness::expect(count.load() == 0 && bytes.load() == 0,
                        "every reservation was released exactly once");
        {
            tcp_server::admission_ticket again(
                count, bytes, 4096, table, "127.0.0.1");
            harness::expect(again.acquire_ip(1),
                            "moving the ticket did not leak the IP slot");
        }
        harness::expect(count.load() == 0 && bytes.load() == 0,
                        "the reacquired reservation was also released");
    }

    return harness::finish();
}
