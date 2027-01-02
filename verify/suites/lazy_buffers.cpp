// verify/suites/lazy_buffers.cpp -- lazy rbuf/wbuf attach and idle detach.
//
// Accepted connections hold no data buffers: rbuf attaches on the first read,
// wbuf on the first send, and either returns to the pool after
// buffer_idle_detach_ms of inactivity. These cases assert pool state and that
// re-attach, replies, and close still work.
//
// Build (Linux only):
//   g++ -std=c++17 -Wall -Wextra -pthread -Iinclude -Iverify/support
//       verify/suites/lazy_buffers.cpp -o lazy_buffers

#include <atomic>
#include <chrono>
#include <cstdio>
#include <functional>
#include <string>
#include <thread>
#include <vector>

#include "harness.h"

using tcp_server::frame_type;
using tcp_server::send_result;
using tcp_server::server;

namespace {

bool wait_for(int ms, const std::function<bool()>& pred) {
    for (int i = 0; i < ms / 10; ++i) {
        if (pred()) return true;
        std::this_thread::sleep_for(std::chrono::milliseconds(10));
    }
    return pred();
}

size_t pool_free_wbuf(server& s) {
    size_t n = 0;
    for (const auto& rv : s.reactor_stats()) n += rv.pool_free_wbuf;
    return n;
}

size_t pool_free_rbuf(server& s) {
    size_t n = 0;
    for (const auto& rv : s.reactor_stats()) n += rv.pool_free_rbuf;
    return n;
}

server::config make_cfg(int detach_ms) {
    server::config cfg;
    cfg.bind_addr = "127.0.0.1";
    cfg.num_reactors = 1;
    cfg.tick_ms = 10;
    cfg.idle_timeout_ms = 60000;
    cfg.buffer_idle_detach_ms = detach_ms;
    return cfg;
}

}  // namespace

int main() {
    setvbuf(stdout, nullptr, _IONBF, 0);

    // ---- A: accepted connections hold neither buffer until used -------------
    {
        std::printf("A. idle connections allocate neither rbuf nor wbuf\n");
        constexpr int kConns = 20;
        harness::fixture srv(make_cfg(0),
                             [](uint64_t, const uint8_t*, size_t) {}, {});
        harness::expect(srv.started(), "start() ok");
        std::vector<harness::peer> peers(kConns);
        int connected = 0;
        for (auto& p : peers) {
            if (p.connect(srv.port())) ++connected;
        }
        harness::expect(connected == kConns, "all clients connected");
        harness::expect(wait_for(3000, [&] {
            return srv.server().conn_count() == static_cast<size_t>(kConns);
        }), "all connections registered");
        harness::expect(pool_free_rbuf(srv.server()) == 0,
                        "no rbuf slot acquired while idle");
        harness::expect(pool_free_wbuf(srv.server()) == 0,
                        "no wbuf slot acquired while idle");

        // A client read attaches only rbuf; wait until all reads were parsed.
        for (auto& p : peers) {
            (void)p.send(frame_type::DATA, "i", 1);
        }
        harness::expect(wait_for(2000, [&] {
            return srv.stats().bytes_recv.load() >=
                   static_cast<uint64_t>(kConns) * 9;
        }), "all client frames parsed");
        harness::expect(pool_free_rbuf(srv.server()) > 0,
                        "rbuf allocated on first read");
        harness::expect(pool_free_wbuf(srv.server()) == 0,
                        "reading did not allocate wbuf");

        // A server send attaches only wbuf.
        uint64_t sent = 0;
        for (uint64_t id : srv.server().conn_ids()) {
            if (srv.server().send_to(id, "x", 1) == send_result::ok) ++sent;
        }
        harness::expect(sent == static_cast<size_t>(kConns),
                        "first sends accepted");
        harness::expect(wait_for(2000, [&] {
            return pool_free_wbuf(srv.server()) > 0;
        }), "wbuf allocated on first send");
        uint64_t received = 0;
        for (auto& p : peers) {
            harness::frame f;
            if (p.expect_frame(&f, 2000) && f.payload.size() == 1 &&
                f.payload[0] == 'x')
                ++received;
        }
        harness::expect(received == static_cast<size_t>(kConns),
                        "all replies arrived");
        srv.stop();
        for (auto& p : peers) p.close();
    }

    // ---- B: idle buffers detach and re-attach on demand ---------------------
    {
        std::printf("B. idle rbuf/wbuf detach and re-attach on demand\n");
        harness::fixture srv(make_cfg(200),
                             [](uint64_t, const uint8_t*, size_t) {}, {});
        harness::expect(srv.started(), "start() ok");
        harness::peer peer;
        harness::expect(static_cast<bool>(peer.connect(srv.port())),
                        "client connected");
        harness::expect(wait_for(2000, [&] {
            return srv.server().conn_count() == 1;
        }), "connection registered");
        const uint64_t id = srv.server().conn_ids().at(0);
        harness::expect(static_cast<bool>(peer.send(frame_type::DATA, "i", 1)),
                        "client read-side frame sent");
        harness::expect(wait_for(2000, [&] {
            return pool_free_rbuf(srv.server()) > 0;
        }), "rbuf attached on read");
        harness::expect(srv.server().send_to(id, "a", 1) == send_result::ok,
                        "first send accepted");
        harness::frame f;
        harness::expect(static_cast<bool>(peer.expect_frame(&f, 2000)),
                        "first reply arrived");
        const size_t r_attached = pool_free_rbuf(srv.server());
        harness::expect(wait_for(2000, [&] {
            return pool_free_wbuf(srv.server()) > 0;
        }), "wbuf chunk exists after send");
        const size_t w_attached = pool_free_wbuf(srv.server());
        harness::expect(wait_for(2000, [&] {
            return pool_free_rbuf(srv.server()) > r_attached &&
                   pool_free_wbuf(srv.server()) > w_attached;
        }), "idle rbuf and wbuf returned to the pool");
        harness::expect(srv.server().conn_count() == 1,
                        "connection stays alive after detach");
        harness::expect(pool_free_rbuf(srv.server()) > 0 &&
                        pool_free_wbuf(srv.server()) > 0,
                        "detached chunks remain cached before trim");
        srv.server().trim_buffer_pools();
        harness::expect(wait_for(2000, [&] {
            return pool_free_rbuf(srv.server()) == 0 &&
                   pool_free_wbuf(srv.server()) == 0;
        }), "trim returns fully free chunks to the allocator");
        harness::expect(srv.server().conn_count() == 1,
                        "trim leaves the live connection intact");

        // Re-attach both and verify traffic still flows.
        harness::expect(static_cast<bool>(peer.send(frame_type::DATA, "j", 1)),
                        "client frame after detach sent");
        harness::expect(wait_for(2000, [&] {
            return pool_free_rbuf(srv.server()) > 0;
        }), "rbuf re-attached on read");
        harness::expect(srv.server().send_to(id, "b", 1) == send_result::ok,
                        "send after detach accepted");
        harness::expect(static_cast<bool>(peer.expect_frame(&f, 2000)) &&
                        f.payload.size() == 1 && f.payload[0] == 'b',
                        "reply after re-attach arrived");
        harness::expect(wait_for(2000, [&] {
            return pool_free_wbuf(srv.server()) > 0;
        }), "wbuf re-attached on send");
        srv.stop();
        peer.close();
    }

    // ---- C: closing a connection that never attached buffers ----------------
    {
        std::printf("C. close works without any attached buffer\n");
        harness::fixture srv(make_cfg(0), {}, {});
        harness::expect(srv.started(), "start() ok");
        harness::peer peer;
        harness::expect(static_cast<bool>(peer.connect(srv.port())),
                        "client connected");
        harness::expect(wait_for(2000, [&] {
            return srv.server().conn_count() == 1;
        }), "connection registered");
        const uint64_t id = srv.server().conn_ids().at(0);
        harness::expect(srv.server().close_connection(id),
                        "close_connection accepted");
        const harness::status r = peer.expect_close(harness::close_kind::fin,
                                                    2000);
        harness::expect(static_cast<bool>(r), "peer saw FIN", r.why);
        srv.stop();
        peer.close();
    }

    return harness::finish();
}
