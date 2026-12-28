// verify/suites/ring_tx_accept.cpp -- G4 business acceptance (V03-V06, E/T eq).
//
// Covers T mode (synchronous RX on epoll + asynchronous io_uring TX SENDMSG):
//   1. Config matrix and per-run business counter reset on restart.
//   2. Real-kernel multi-frame pipelined echo incl. 64 KiB boundary, short/
//      coalesced reads, budget continuation, peer half-close FIN after drain.
//   3. E vs T observable equivalence on an identical echo + close profile.
//   4. Cross-thread send_to and handler re-entrancy order/uniqueness (S02).
//   5. V04 read backpressure pause and low-watermark resume under T.
//   6. Simulated deterministic C-1 partial write + close trajectory and short
//      write script continuation (hold + inject/release knobs).
//   7. -EPIPE, res=0, -ECONNRESET fatal mapping and -EAGAIN no-spin bound.
//   8. -EINTR script retry with a fresh lease/token and no duplicate bytes.
//   9. V05 local close with pending TX, peer FIN while TX drains, close
//      callback off handler stack and callback-initiated stop().
//  10. V06/S06 idle timeout graceful FIN and partial-frame timeout abort
//      while an active T connection continues echoing.
//
// Include pattern and main() style follow ring_startup_matrix.cpp.
// Build (single line):
//   g++ -std=c++17 -Wall -Wextra -Wpedantic -Wshadow -pthread
//       -Iinclude -Iverify/support -Itools -DTCP_SERVER_ENABLE_IO_URING=1
//       verify/suites/ring_tx_accept.cpp -luring
//       -o /tmp/g4-accept-build/ring_tx_accept

#include "test_ring_policy.h"  // NOLINT(build/include_subdir)
#include "harness.h"  // NOLINT(build/include_subdir)
#include <sys/socket.h>  // NOLINT(build/include_order)
#include <unistd.h>  // NOLINT(build/include_order)
#include <algorithm>  // NOLINT(build/include_order)
#include <array>  // NOLINT(build/include_order)
#include <atomic>  // NOLINT(build/include_order)
#include <cerrno>  // NOLINT(build/include_order)
#include <chrono>  // NOLINT(build/include_order)
#include <cstdint>  // NOLINT(build/include_order)
#include <cstdio>  // NOLINT(build/include_order)
#include <cstring>  // NOLINT(build/include_order)
#include <string>  // NOLINT(build/include_order)
#include <thread>  // NOLINT(build/include_order)
#include <utility>  // NOLINT(build/include_order)
#include <vector>  // NOLINT(build/include_order)

using industrial::frame_type;
using industrial::multi_reactor_server;
using industrial::ring_status;
using industrial::send_result;
using test_ring::policy;

namespace {

thread_local int t_handler_depth = 0;

struct handler_scope {
    handler_scope() { ++t_handler_depth; }
    ~handler_scope() { --t_handler_depth; }
};

template <typename Pred>
bool wait_until(Pred pred, int timeout_ms = 2000) {
    const auto deadline = std::chrono::steady_clock::now() +
                          std::chrono::milliseconds(timeout_ms);
    for (;;) {
        if (pred()) return true;
        if (std::chrono::steady_clock::now() >= deadline) return pred();
        std::this_thread::sleep_for(std::chrono::milliseconds(2));
    }
}

multi_reactor_server::config base_cfg(const char* pol, int reactors,
                                      bool io_tx) {
    auto cfg = harness::quiet_config(reactors);
    cfg.bind_addr = "127.0.0.1";
    cfg.port = 0;
    cfg.max_connections = 128;
    cfg.io_uring_policy = pol;
    cfg.io_uring_tx = io_tx;
    cfg.io_uring_entries = 256;
    cfg.io_uring_precheck_timeout_ms = 2000;
    return cfg;
}

std::string st_detail(const ring_status& st) {
    return "reason=" + st.reason + " stage=" + st.stage +
           " errno=" + std::to_string(st.raw_errno) +
           " eff=" + st.effective +
           " active=" + std::to_string(st.ring_active ? 1 : 0) +
           " live_rings=" + std::to_string(st.live_rings) +
           " live_cq=" + std::to_string(st.live_cq_eventfds) +
           " sub=" + std::to_string(st.business_tx_submitted) +
           " txcqe=" + std::to_string(st.business_tx_cqes) +
           " csub=" + std::to_string(st.business_cancel_submitted) +
           " ccqe=" + std::to_string(st.business_cancel_cqes) +
           " unexp=" + std::to_string(st.unexpected_cqes);
}

void expect_t_running(const ring_status& st, int reactors,
                      const std::string& label) {
    harness::expect(st.effective == "T" && st.ring_active &&
                        st.reason == "precheck_ok" && st.stage == "none" &&
                        st.raw_errno == 0,
                    (label + ": status is active T").c_str(), st_detail(st));
    harness::expect(static_cast<int>(st.live_rings) == reactors &&
                        static_cast<int>(st.live_cq_eventfds) == reactors,
                    (label + ": live rings/CQ eventfds per reactor").c_str(),
                    st_detail(st));
}

void expect_clean_stop(multi_reactor_server& srv, const std::string& label) {
    srv.stop();
    const ring_status after = srv.ring_status();
    harness::expect(after.live_rings == 0 && after.live_cq_eventfds == 0 &&
                        !after.ring_active &&
                        after.total_ring_opens == after.total_ring_closes,
                    (label + ": stop() closed all rings and eventfds").c_str(),
                    st_detail(after));
    harness::expect(after.unexpected_cqes == 0,
                    (label + ": unexpected_cqes == 0 after stop").c_str(),
                    st_detail(after));
}

std::vector<uint8_t> make_payload(size_t len, uint32_t seed) {
    std::vector<uint8_t> v(len);
    uint32_t x = seed * 2654435761u + 12345u;
    for (size_t i = 0; i < len; ++i) {
        x = x * 1664525u + 1013904223u;
        v[i] = static_cast<uint8_t>((x >> 24) & 0xFFu);
    }
    return v;
}

std::vector<uint8_t> make_wire_frame(const std::vector<uint8_t>& payload) {
    std::vector<uint8_t> out(industrial::FRAME_HEADER_SIZE + payload.size());
    industrial::encode_frame_into(out.data(), frame_type::DATA,
                                 payload.data(), payload.size());
    return out;
}

bool read_exact_fd(int fd, size_t n, std::vector<uint8_t>* out,
                   int timeout_ms = 2000) {
    const auto deadline = std::chrono::steady_clock::now() +
                          std::chrono::milliseconds(timeout_ms);
    size_t got = 0;
    while (got < n) {
        uint8_t tmp[4096];
        const size_t want = std::min(sizeof(tmp), n - got);
        const ssize_t r = ::recv(fd, tmp, want, MSG_DONTWAIT);
        if (r > 0) {
            out->insert(out->end(), tmp, tmp + r);
            got += static_cast<size_t>(r);
            continue;
        }
        if (r == 0) return false;
        if (errno == EINTR) continue;
        if (errno == EAGAIN || errno == EWOULDBLOCK) {
            if (std::chrono::steady_clock::now() >= deadline) return false;
            std::this_thread::sleep_for(std::chrono::milliseconds(2));
            continue;
        }
        return false;
    }
    return true;
}

bool socket_quiet(int fd) {
    uint8_t b = 0;
    const ssize_t r = ::recv(fd, &b, 1, MSG_DONTWAIT);
    return r < 0 && (errno == EAGAIN || errno == EWOULDBLOCK);
}

uint64_t single_conn_id(multi_reactor_server& srv) {
    uint64_t id = 0;
    wait_until([&]() {
        const auto ids = srv.connection_ids();
        if (ids.size() == 1) {
            id = ids[0];
            return true;
        }
        return false;
    }, 2000);
    return id;
}

bool wait_one_token(uint64_t* tok, uint64_t exclude_token, size_t* max_seen) {
    uint64_t found = 0;
    const bool ok = wait_until([&]() {
        uint64_t buf[16] = {};
        const size_t n = policy::business_tx_tokens(buf, 16);
        if (max_seen && n > *max_seen) *max_seen = n;
        if (n == 1 && buf[0] != exclude_token) {
            found = buf[0];
            return true;
        }
        return false;
    }, 2000);
    if (ok && tok) *tok = found;
    return ok;
}

// ---------------------------------------------------------------------------
// 1. Config matrix and per-run reset on restart.
// ---------------------------------------------------------------------------
void case_config_matrix() {
    std::printf("[case 1] config matrix and counter reset\n");

    // io_uring_tx=true + epoll refused before any ring call.
    {
        policy::reset();
        policy::mode = policy::pass_through;
        auto cfg = base_cfg("epoll", 2, true);
        multi_reactor_server srv(cfg);
        harness::expect(!srv.start(), "epoll+tx start() refused");
        const ring_status st = srv.ring_status();
        harness::expect(st.reason == "invalid_config" &&
                            st.stage == "config" && st.raw_errno == EINVAL &&
                            srv.port() == 0 && st.effective == "E" &&
                            !st.ring_active && st.live_rings == 0 &&
                            st.business_tx_submitted == 0,
                        "epoll+tx invalid_config EINVAL status", st_detail(st));
        harness::expect(policy::open_ring_calls.load() == 0 &&
                            policy::total_ring_policy_calls.load() == 0,
                        "epoll+tx made zero ring policy calls");
        srv.stop();
    }
    policy::reset();

    // Default io_uring_tx=false with require_uring stays E with 0 business TX.
    {
        policy::mode = policy::pass_through;
        auto cfg = base_cfg("require_uring", 2, false);
        multi_reactor_server srv(cfg);
        srv.set_message_handler([&](uint64_t id, const uint8_t* p, size_t n) {
            srv.send_to(id, p, n);
        });
        harness::expect(srv.start(), "require_uring default tx=false start");
        const ring_status st = srv.ring_status();
        harness::expect(st.effective == "E" && st.ring_active &&
                            st.reason == "precheck_ok" && srv.port() != 0,
                        "default io_uring_tx=false still reaches E ring_active",
                        st_detail(st));
        harness::peer peer;
        harness::expect(static_cast<bool>(peer.connect(srv.port())),
                        "default E client connected");
        const std::string msg = "g4-still-e";
        const auto st_ok = peer.send(frame_type::DATA, msg.data(), msg.size());
        harness::expect(static_cast<bool>(st_ok), "default E frame sent");
        harness::frame f;
        harness::expect(static_cast<bool>(peer.expect_frame(&f, 2000)) &&
                            std::string(f.payload.begin(), f.payload.end()) ==
                                msg,
                        "default E echo received");
        const ring_status mid = srv.ring_status();
        harness::expect(mid.business_tx_submitted == 0 &&
                            mid.business_tx_cqes == 0,
                        "E mode submits zero business TX SQEs", st_detail(mid));
        peer.close();
        expect_clean_stop(srv, "default E require_uring");
    }
    policy::reset();

    // io_uring_tx=true reaches T under require_uring and under auto.
    for (const char* pol : {"require_uring", "auto"}) {
        policy::mode = policy::pass_through;
        auto cfg = base_cfg(pol, 2, true);
        multi_reactor_server srv(cfg);
        srv.set_message_handler([&](uint64_t id, const uint8_t* p, size_t n) {
            srv.send_to(id, p, n);
        });
        harness::expect(srv.start(), "io_uring_tx=true start()", pol);
        expect_t_running(srv.ring_status(), 2, pol);

        for (int round = 0; round < 2; ++round) {
            if (round == 1) {
                srv.stop();
                harness::expect(srv.start(), "T server restart start() ok");
            }
            const ring_status fresh = srv.ring_status();
            expect_t_running(fresh, 2, "restarted T");
            harness::expect(fresh.business_tx_submitted == 0 &&
                                fresh.business_tx_cqes == 0,
                            "business_* counters reset to 0 on fresh start()",
                            st_detail(fresh));
            harness::peer peer;
            harness::expect(static_cast<bool>(peer.connect(srv.port())),
                            "T config client connected");
            const std::string msg = std::string("t-config-echo-") + pol;
            const bool sent = static_cast<bool>(
                peer.send(frame_type::DATA, msg.data(), msg.size()));
            harness::expect(sent, "T config frame sent");
            harness::frame f;
            harness::expect(static_cast<bool>(peer.expect_frame(&f, 3000)) &&
                                std::string(f.payload.begin(),
                                            f.payload.end()) == msg,
                            "T config echo payload exact");
            peer.close();
            harness::expect(wait_until([&]() {
                return srv.ring_status().business_tx_submitted > 0 &&
                       srv.ring_status().business_tx_cqes > 0;
            }), "T config business_tx_submitted and business_tx_cqes positive");
        }
        expect_clean_stop(srv, "T config require/auto");
        policy::reset();
    }
}

// ---------------------------------------------------------------------------
// 2. Large multi-frame pipelined echo + split/coalesced RX on real kernel T.
// ---------------------------------------------------------------------------
void case_large_multiframe_echo() {
    std::printf("[case 2] real-kernel large multi-frame pipelined echo\n");
    policy::reset();
    policy::mode = policy::pass_through;

    auto cfg = base_cfg("require_uring", 2, true);
    cfg.wbuf_capacity = 2 * 1024 * 1024;
    cfg.max_pending_bytes = cfg.wbuf_capacity;
    cfg.write_budget_bytes = 48 * 1024;  // force budget continuation
    multi_reactor_server srv(cfg);
    srv.set_message_handler([&](uint64_t id, const uint8_t* p, size_t n) {
        (void)srv.send_to(id, p, n);
    });
    harness::expect(srv.start(), "large echo T start");
    expect_t_running(srv.ring_status(), 2, "large echo");

    const size_t tiers[4] = {56, 1024, 16384, industrial::MAX_FRAME_PAYLOAD};
    std::vector<std::vector<uint8_t>> expected_payloads;
    std::vector<uint8_t> expected_wire;
    uint64_t total_wire = 0;
    for (int i = 0; i < 200; ++i) {
        auto pl = make_payload(tiers[i % 4], static_cast<uint32_t>(i + 7));
        auto wf = make_wire_frame(pl);
        total_wire += wf.size();
        expected_wire.insert(expected_wire.end(), wf.begin(), wf.end());
        expected_payloads.push_back(std::move(pl));
    }

    harness::peer peer;
    harness::expect(static_cast<bool>(peer.connect(srv.port())),
                    "large echo peer connected");

    std::atomic<bool> send_ok{true};
    std::thread sender([&]() {
        for (const auto& pl : expected_payloads) {
            if (!peer.send(frame_type::DATA, pl.data(), pl.size())) {
                send_ok.store(false);
            }
        }
        ::shutdown(peer.fd(), SHUT_WR);
    });

    size_t mismatches = 0;
    size_t bad_type = 0;
    for (size_t i = 0; i < expected_payloads.size(); ++i) {
        harness::frame f;
        if (!peer.expect_frame(&f, 8000)) {
            ++mismatches;
        } else {
            if (f.type != frame_type::DATA) ++bad_type;
            if (f.payload != expected_payloads[i]) ++mismatches;
        }
    }
    sender.join();
    harness::expect(send_ok.load(), "all 200 pipelined client sends succeeded");
    harness::expect(mismatches == 0 && bad_type == 0,
                    "all 200 reply frames exact order, boundary and payload",
                    "mismatches=" + std::to_string(mismatches));
    harness::expect(static_cast<bool>(
                        peer.expect_close(harness::close_kind::fin, 3000)),
                    "peer half-close gets server FIN after all replies drain");

    // Stats are batched per loop iteration; poll to quiescence before checking.
    harness::expect(wait_until([&]() {
        const auto& st = srv.stats();
        return st.frames_sent.load() == 200 && st.frames_recv.load() == 200 &&
               st.bytes_sent.load() == total_wire &&
               st.bytes_recv.load() == total_wire;
    }, 3000), "frames_sent/frames_recv and bytes_sent/bytes_recv exact",
        "fs=" + std::to_string(srv.stats().frames_sent.load()) +
        " bs=" + std::to_string(srv.stats().bytes_sent.load()) +
        " fr=" + std::to_string(srv.stats().frames_recv.load()) +
        " br=" + std::to_string(srv.stats().bytes_recv.load()) +
        " want_wire=" + std::to_string(total_wire));
    harness::expect(srv.stats().bytes_dropped.load() == 0 &&
                        srv.stats().aborted.load() == 0,
                    "no bytes dropped or aborted on clean pipelined echo");
    peer.close();
    expect_clean_stop(srv, "large echo");
    policy::reset();

    // V03/S03 short reads, split frame across ring tail and coalesced frames.
    policy::mode = policy::pass_through;
    auto cfg2 = base_cfg("require_uring", 1, true);
    multi_reactor_server srv2(cfg2);
    srv2.set_message_handler([&](uint64_t id, const uint8_t* p, size_t n) {
        (void)srv2.send_to(id, p, n);
    });
    harness::expect(srv2.start(), "split/coalesced T start");
    harness::peer p2;
    harness::expect(static_cast<bool>(p2.connect(srv2.port())),
                    "split peer connected");
    const std::vector<std::vector<uint8_t>> parts = {
        make_payload(1, 11), make_payload(300, 22), make_payload(4100, 33)};
    std::vector<uint8_t> raw;
    for (const auto& pl : parts) {
        const auto wf = make_wire_frame(pl);
        raw.insert(raw.end(), wf.begin(), wf.end());
    }
    // Drip first frame header+1B, then middle, then coalesced tail burst.
    harness::expect(static_cast<bool>(p2.send_raw(raw.data(), 9)),
                    "drip first 9 bytes");
    std::this_thread::sleep_for(std::chrono::milliseconds(10));
    harness::expect(static_cast<bool>(p2.send_raw(raw.data() + 9, 200)),
                    "drip middle 200 bytes");
    std::this_thread::sleep_for(std::chrono::milliseconds(10));
    harness::expect(static_cast<bool>(
                        p2.send_raw(raw.data() + 209, raw.size() - 209)),
                    "send coalesced remainder");
    for (const auto& pl : parts) {
        harness::frame f;
        harness::expect(static_cast<bool>(p2.expect_frame(&f, 2000)) &&
                            f.type == frame_type::DATA && f.payload == pl,
                        "split/coalesced echo frame exact");
    }
    p2.close();
    harness::expect(wait_until([&]() {
        return srv2.ring_status().business_tx_submitted > 0 &&
               srv2.ring_status().business_tx_cqes > 0;
    }), "split/coalesced used business TX SQEs");
    expect_clean_stop(srv2, "split/coalesced");
    policy::reset();
}

// ---------------------------------------------------------------------------
// 3. E vs T observable equivalence on an identical workload.
// ---------------------------------------------------------------------------
struct profile_result {
    bool ok = true;
    uint64_t frames_recv = 0;
    uint64_t frames_sent = 0;
    uint64_t bytes_recv = 0;
    uint64_t bytes_sent = 0;
    uint64_t bytes_dropped = 0;
    uint64_t aborted = 0;
    uint64_t tx_sub = 0;
    uint64_t tx_cqe = 0;
};

profile_result run_echo_profile(bool io_tx) {
    policy::reset();
    policy::mode = policy::pass_through;
    profile_result r;
    {
        auto cfg = base_cfg("require_uring", 2, io_tx);
        cfg.wbuf_capacity = 1024 * 1024;
        cfg.max_pending_bytes = cfg.wbuf_capacity;
        multi_reactor_server srv(cfg);
        srv.set_message_handler([&](uint64_t id, const uint8_t* p, size_t n) {
            (void)srv.send_to(id, p, n);
        });
        r.ok = srv.start();
        const ring_status st0 = srv.ring_status();
        if (io_tx) {
            r.ok = r.ok && st0.effective == "T" && st0.ring_active;
        } else {
            r.ok = r.ok && st0.effective == "E" && st0.ring_active;
        }
        std::vector<std::vector<uint8_t>> pls;
        uint64_t wire = 0;
        for (int i = 0; i < 60; ++i) {
            pls.push_back(make_payload(37 + (i * 977) % 20000,
                                       static_cast<uint32_t>(100 + i)));
            wire += industrial::FRAME_HEADER_SIZE + pls.back().size();
        }
        harness::peer peer;
        r.ok = r.ok && static_cast<bool>(peer.connect(srv.port()));
        std::atomic<bool> send_ok{true};
        std::atomic<bool> recv_ok{true};
        std::thread sender([&]() {
            for (const auto& pl : pls) {
                if (!peer.send(frame_type::DATA, pl.data(), pl.size())) {
                    send_ok.store(false);
                }
            }
            ::shutdown(peer.fd(), SHUT_WR);
        });
        for (const auto& pl : pls) {
            harness::frame f;
            if (!peer.expect_frame(&f, 5000) || f.payload != pl) {
                recv_ok.store(false);
            }
        }
        sender.join();
        r.ok = r.ok && send_ok.load() && recv_ok.load();
        r.ok = r.ok && static_cast<bool>(
            peer.expect_close(harness::close_kind::fin, 3000));
        const bool drained = wait_until([&]() {
            return srv.stats().frames_sent.load() == pls.size();
        }, 2000);
        r.ok = r.ok && drained;
        r.frames_recv = srv.stats().frames_recv.load();
        r.frames_sent = srv.stats().frames_sent.load();
        r.bytes_recv = srv.stats().bytes_recv.load();
        r.bytes_sent = srv.stats().bytes_sent.load();
        r.bytes_dropped = srv.stats().bytes_dropped.load();
        r.aborted = srv.stats().aborted.load();
        r.tx_sub = srv.ring_status().business_tx_submitted;
        r.tx_cqe = srv.ring_status().business_tx_cqes;
        r.ok = r.ok && r.frames_recv == pls.size() &&
               r.bytes_recv == wire && r.bytes_sent == wire &&
               r.bytes_dropped == 0 && r.aborted == 0;
        if (io_tx) {
            r.ok = r.ok && r.tx_sub > 0 && r.tx_cqe > 0;
        } else {
            r.ok = r.ok && r.tx_sub == 0 && r.tx_cqe == 0;
        }
        peer.close();
        expect_clean_stop(srv, io_tx ? "T profile" : "E profile");
    }
    policy::reset();
    return r;
}

void case_e_t_equivalence() {
    std::printf("[case 3] E/T observable equivalence\n");
    const profile_result e = run_echo_profile(false);
    const profile_result t = run_echo_profile(true);
    harness::expect(e.ok, "E profile exact echo, stats and clean stop");
    harness::expect(t.ok, "T profile exact echo, stats and clean stop");
    harness::expect(e.frames_recv == t.frames_recv &&
                        e.frames_sent == t.frames_sent &&
                        e.bytes_recv == t.bytes_recv &&
                        e.bytes_sent == t.bytes_sent &&
                        e.bytes_dropped == t.bytes_dropped &&
                        e.aborted == t.aborted,
                    "E and T produce identical stats and frame/byte totals");
}

// ---------------------------------------------------------------------------
// 4. Cross-thread send_to + handler re-entrancy (S02).
// ---------------------------------------------------------------------------
std::array<uint8_t, 16> make_tag(uint8_t kind, uint8_t src, uint8_t conn,
                                 uint32_t seq) {
    std::array<uint8_t, 16> b{};
    b[0] = 0x7Eu;
    b[1] = kind;
    b[2] = src;
    b[3] = conn;
    b[4] = static_cast<uint8_t>((seq >> 24) & 0xFFu);
    b[5] = static_cast<uint8_t>((seq >> 16) & 0xFFu);
    b[6] = static_cast<uint8_t>((seq >> 8) & 0xFFu);
    b[7] = static_cast<uint8_t>(seq & 0xFFu);
    uint8_t x = 0x3Cu;
    for (int i = 0; i < 8; ++i) x ^= b[i];
    for (int i = 8; i < 16; ++i) {
        b[i] = static_cast<uint8_t>(x + static_cast<uint8_t>(i * 13));
    }
    return b;
}

bool parse_tag(const std::vector<uint8_t>& v, uint8_t* kind, uint8_t* src,
               uint8_t* conn, uint32_t* seq) {
    if (v.size() != 16 || v[0] != 0x7Eu) return false;
    auto b = make_tag(v[1], v[2], v[3],
                      (static_cast<uint32_t>(v[4]) << 24) |
                          (static_cast<uint32_t>(v[5]) << 16) |
                          (static_cast<uint32_t>(v[6]) << 8) |
                          static_cast<uint32_t>(v[7]));
    if (v != std::vector<uint8_t>(b.begin(), b.end())) return false;
    *kind = v[1];
    *src = v[2];
    *conn = v[3];
    *seq = (static_cast<uint32_t>(v[4]) << 24) |
           (static_cast<uint32_t>(v[5]) << 16) |
           (static_cast<uint32_t>(v[6]) << 8) |
           static_cast<uint32_t>(v[7]);
    return true;
}

void case_cross_thread_and_reentrant_send() {
    std::printf("[case 4] cross-thread send_to + handler re-entrancy\n");
    policy::reset();
    policy::mode = policy::pass_through;

    constexpr int kConns = 6;
    constexpr int kThreads = 4;
    constexpr int kPerThread = 30;
    constexpr int kReqs = 20;
    constexpr int kExpectedPerConn =
        kThreads * kPerThread + kReqs * 2;  // 160

    auto cfg = base_cfg("require_uring", 4, true);
    multi_reactor_server srv(cfg);
    std::array<std::atomic<uint64_t>, kConns> conn_ids{};
    for (auto& a : conn_ids) a.store(0);

    srv.set_message_handler([&](uint64_t id, const uint8_t* p, size_t n) {
        handler_scope scope;
        if (n == 2 && p[0] == 0xEEu) {
            if (p[1] < kConns) conn_ids[p[1]].store(id);
            return;
        }
        if (n == 16 && p[0] == 0x7Eu && p[1] == 2u && p[2] == 0xFFu) {
            const uint32_t r = (static_cast<uint32_t>(p[4]) << 24) |
                               (static_cast<uint32_t>(p[5]) << 16) |
                               (static_cast<uint32_t>(p[6]) << 8) |
                               static_cast<uint32_t>(p[7]);
            const auto t0 = make_tag(2, 0, p[3], 2 * r);
            const auto t1 = make_tag(2, 0, p[3], 2 * r + 1);
            (void)srv.send_to(id, t0.data(), t0.size());
            (void)srv.send_to(id, t1.data(), t1.size());
        }
    });
    harness::expect(srv.start(), "cross-thread T server start");
    expect_t_running(srv.ring_status(), 4, "cross-thread");

    std::array<harness::peer, kConns> peers;
    bool all_conn = true;
    for (int c = 0; c < kConns; ++c) {
        if (!peers[c].connect(srv.port())) all_conn = false;
        const uint8_t reg[2] = {0xEEu, static_cast<uint8_t>(c)};
        if (!peers[c].send(frame_type::DATA, reg, 2)) all_conn = false;
    }
    harness::expect(all_conn, "all 6 peers connected and registered");
    harness::expect(wait_until([&]() {
        for (const auto& a : conn_ids) {
            if (a.load() == 0) return false;
        }
        return true;
    }), "all 6 conn_ids learned by handler");

    std::atomic<int> send_failures{0};
    std::vector<std::thread> workers;
    for (int t = 0; t < kThreads; ++t) {
        workers.emplace_back([&, t]() {
            for (uint32_t seq = 0; seq < kPerThread; ++seq) {
                for (int c = 0; c < kConns; ++c) {
                    const auto tag = make_tag(1, static_cast<uint8_t>(t),
                                              static_cast<uint8_t>(c), seq);
                    if (srv.send_to(conn_ids[c].load(), tag.data(),
                                    tag.size()) != send_result::ok) {
                        send_failures.fetch_add(1);
                    }
                }
            }
        });
    }
    // Simultaneous client requests trigger handler re-entrant send_to pairs.
    for (int c = 0; c < kConns; ++c) {
        for (uint32_t r = 0; r < kReqs; ++r) {
            const auto req = make_tag(2, 0xFFu, static_cast<uint8_t>(c), r);
            if (!peers[c].send(frame_type::DATA, req.data(), req.size())) {
                send_failures.fetch_add(1);
            }
        }
    }
    for (auto& w : workers) w.join();
    harness::expect(send_failures.load() == 0,
                    "all cross-thread and handler send_to calls accepted");

    bool tags_ok = true;
    std::string tag_err;
    for (int c = 0; c < kConns && tags_ok; ++c) {
        std::array<bool, kExpectedPerConn> seen{};
        int next_seq[kThreads + 1] = {};
        for (int k = 0; k < kExpectedPerConn; ++k) {
            harness::frame f;
            if (!peers[c].expect_frame(&f, 5000)) {
                tags_ok = false;
                tag_err = "timeout on conn " + std::to_string(c) +
                          " index " + std::to_string(k);
                break;
            }
            uint8_t kind = 0, src = 0, cc = 0;
            uint32_t seq = 0;
            if (!parse_tag(f.payload, &kind, &src, &cc, &seq)) {
                tags_ok = false;
                tag_err = "corrupt tag on conn " + std::to_string(c);
                break;
            }
            if (cc != c) {
                tags_ok = false;
                tag_err = "cross-connection mixup: expected " +
                          std::to_string(c) + " got " + std::to_string(cc);
                break;
            }
            if (kind == 1 && src < kThreads && seq < kPerThread) {
                const int lane = src;
                const int key = lane * kPerThread + static_cast<int>(seq);
                if (seq != static_cast<uint32_t>(next_seq[lane]) ||
                    seen[key]) {
                    tags_ok = false;
                    tag_err = "thread FIFO/duplicate violation key=" +
                              std::to_string(key);
                    break;
                }
                seen[key] = true;
                next_seq[lane]++;
            } else if (kind == 2 && src == 0 && seq < 2 * kReqs) {
                const int key = kThreads * kPerThread + static_cast<int>(seq);
                if (seq != static_cast<uint32_t>(next_seq[kThreads]) ||
                    seen[key]) {
                    tags_ok = false;
                    tag_err = "handler order/duplicate violation seq=" +
                              std::to_string(seq);
                    break;
                }
                seen[key] = true;
                next_seq[kThreads]++;
            } else {
                tags_ok = false;
                tag_err = "unexpected tag lane";
                break;
            }
        }
    }
    harness::expect(tags_ok,
                    "S02 per-conn FIFO, no mixup, no dup, no loss", tag_err);
    harness::expect(wait_until([&]() {
        return srv.stats().frames_sent.load() ==
                   static_cast<uint64_t>(kConns * kExpectedPerConn);
    }) && srv.stats().bytes_dropped.load() == 0,
                    "S02 frames_sent exact and zero drops");
    for (auto& p : peers) p.close();
    expect_clean_stop(srv, "cross-thread");
    policy::reset();
}

// ---------------------------------------------------------------------------
// 5. V04 read backpressure pause and low-watermark resume under T.
//    Uses simulated_ok TX hold so wbuf/pending_bytes deterministically crosses
//    the 64 KiB high watermark (loopback kernel send buffers absorb small
//    bursts too fast to force a pause without hold).
// ---------------------------------------------------------------------------
void case_v04_backpressure_t() {
    std::printf("[case 5] V04 read backpressure under T\n");
    policy::reset();
    policy::mode = policy::simulated_ok;
    {
        auto cfg = base_cfg("require_uring", 1, true);
        cfg.wbuf_capacity = 512 * 1024;
        cfg.max_pending_bytes = cfg.wbuf_capacity;
        cfg.read_high_watermark_bytes = 64 * 1024;
        cfg.read_low_watermark_bytes = 16 * 1024;
        cfg.write_budget_bytes = 64 * 1024;
        multi_reactor_server srv(cfg);
        srv.set_message_handler([&](uint64_t id, const uint8_t* p, size_t n) {
            (void)srv.send_to(id, p, n);
        });
        harness::expect(srv.start(), "V04 simulated T start");
        expect_t_running(srv.ring_status(), 1, "V04");

        constexpr int kN = 2000;  // 2000 * 64 B = 125 KB wire total
        harness::peer peer;
        harness::expect(static_cast<bool>(peer.connect(srv.port())),
                        "V04 peer connected");
        // Learn cid first so the connection is fully admitted before hold.
        const uint64_t cid = single_conn_id(srv);
        harness::expect(cid != 0, "V04 cid obtained");
        policy::set_business_tx_hold(true);

        // Total client->server burst is 125 KB, which fits in kernel socket
        // buffers even while server pauses RX, so client never deadlocks.
        bool sent_all = true;
        for (int i = 0; i < kN; ++i) {
            const auto pl = make_payload(56, static_cast<uint32_t>(i));
            if (!peer.send(frame_type::DATA, pl.data(), pl.size())) {
                sent_all = false;
                break;
            }
        }
        harness::expect(sent_all, "V04 client sent all 2000 burst frames");
        harness::expect(wait_until([&]() {
            return srv.stats().read_pauses.load() >= 1;
        }, 2000), "V04 read_pauses engaged once held wbuf crossed high mark",
            "read_pauses=" +
                std::to_string(srv.stats().read_pauses.load()));

        // While held, zero reply bytes may reach socket and backlog stays
        // within wbuf capacity so nothing is dropped on capacity.
        const uint64_t paused_bytes = srv.stats().bytes_sent.load();
        std::this_thread::sleep_for(std::chrono::milliseconds(50));
        harness::expect(srv.stats().bytes_sent.load() == paused_bytes &&
                            socket_quiet(peer.fd()) &&
                            srv.stats().bytes_dropped.load() == 0,
                        "V04 paused backlog held in wbuf with zero drops");

        // Release TX and read concurrently: wbuf drains below the 16 KiB low
        // watermark, low-watermark resume re-arms io_read, and every frame
        // that was buffered in kernel TCP buffers arrives exactly once.
        policy::set_business_tx_hold(false);
        bool exact = true;
        for (int i = 0; i < kN; ++i) {
            const auto want = make_payload(56, static_cast<uint32_t>(i));
            harness::frame f;
            if (!peer.expect_frame(&f, 8000) || f.type != frame_type::DATA ||
                f.payload != want) {
                exact = false;
                break;
            }
        }
        harness::expect(exact,
                        "V04 low-watermark resume delivered all 2000 exact");
        const uint64_t wire_total = kN * (industrial::FRAME_HEADER_SIZE + 56);
        harness::expect(wait_until([&]() {
            return srv.stats().bytes_recv.load() == wire_total &&
                   srv.stats().bytes_sent.load() == wire_total &&
                   srv.stats().frames_sent.load() == static_cast<uint64_t>(kN);
        }, 3000) && srv.stats().bytes_dropped.load() == 0 &&
                        srv.stats().aborted.load() == 0,
                        "V04 resume counters reconcile with zero drops");
        policy::set_business_tx_hold(false);
        peer.close();
        expect_clean_stop(srv, "V04");
    }
    policy::reset();
}

// ---------------------------------------------------------------------------
// 6. Simulated C-1 partial write + close trajectory and short write script.
// ---------------------------------------------------------------------------
void run_c1_subcase() {
    policy::reset();
    policy::mode = policy::simulated_ok;
    {
        auto cfg = base_cfg("require_uring", 1, true);
        cfg.write_budget_bytes = 64 * 1024;
        multi_reactor_server srv(cfg);
        std::atomic<int> close_calls{0};
        std::atomic<int> close_on_handler_stack{0};
        srv.set_close_handler(
            [&](uint64_t, const std::string&, const char*) {
                if (t_handler_depth != 0) close_on_handler_stack.fetch_add(1);
                close_calls.fetch_add(1);
            });
        harness::expect(srv.start(), "C-1 simulated T start");
        expect_t_running(srv.ring_status(), 1, "C-1");

        harness::peer peer;
        harness::expect(static_cast<bool>(peer.connect(srv.port())),
                        "C-1 peer connected");
        const uint64_t cid = single_conn_id(srv);
        harness::expect(cid != 0, "C-1 conn_id obtained");

        policy::set_business_tx_hold(true);
        // Two frames of wire length 12 B (payload 4) and 9 B (payload 1).
        const std::vector<uint8_t> f1 = {'a', 'b', 'c', 'd'};
        const std::vector<uint8_t> f2 = {'z'};
        const auto w1 = make_wire_frame(f1);
        const auto w2 = make_wire_frame(f2);
        std::vector<uint8_t> wire = w1;
        wire.insert(wire.end(), w2.begin(), w2.end());
        harness::expect(wire.size() == 21, "C-1 total wire length is 21 B");
        harness::expect(srv.send_to(cid, f1.data(), f1.size()) ==
                            send_result::ok &&
                            srv.send_to(cid, f2.data(), f2.size()) ==
                            send_result::ok,
                        "C-1 two frames queued via send_to");

        uint64_t t1 = 0;
        size_t max_out = 0;
        harness::expect(wait_one_token(&t1, 0, &max_out),
                        "C-1 first business TX token outstanding");
        // tx_stats_sub_ is folded into ring_status at end of pump tick after
        // submit() makes the token visible in the mock ring; wait for the fold.
        harness::expect(wait_until([&]() {
            return srv.ring_status().business_tx_submitted >= 1;
        }, 2000), "C-1 initial business TX submit stat published");
        const uint64_t sub_initial =
            srv.ring_status().business_tx_submitted;
        // While lease 1 is held, a second SQE must NOT be prepared for conn.
        std::this_thread::sleep_for(std::chrono::milliseconds(30));
        uint64_t tok_now = 0;
        harness::expect(
            srv.ring_status().business_tx_submitted == sub_initial &&
                policy::business_tx_tokens(&tok_now, 1) == 1 &&
                tok_now == t1,
            "C-1 I1 single outstanding TX slot while first lease held",
            "sub_initial=" + std::to_string(sub_initial) + " " +
                st_detail(srv.ring_status()));

        std::vector<uint8_t> client_bytes;
        harness::expect(policy::inject_business_tx_cqe(t1, 5),
                        "C-1 inject +5 on lease 1");
        harness::expect(read_exact_fd(peer.fd(), 5, &client_bytes) &&
                            client_bytes == std::vector<uint8_t>(
                                                wire.begin(), wire.begin() + 5),
                        "C-1 client observed exactly first 5 bytes");
        harness::expect(wait_until([&]() {
            return srv.stats().bytes_sent.load() == 5;
        }) && srv.stats().frames_sent.load() == 0,
                        "C-1 after +5: bytes_sent=5 frames_sent=0");

        // Close requested after the first completion (C-1 spec).
        harness::expect(srv.close_connection(cid), "C-1 close_connection ok");

        uint64_t t2 = 0;
        harness::expect(wait_one_token(&t2, t1, &max_out) && t2 != t1,
                        "C-1 next lease token t2 after +5");
        harness::expect(policy::inject_business_tx_cqe(t2, -EAGAIN),
                        "C-1 inject -EAGAIN on t2");
        std::vector<uint8_t> extra;
        harness::expect(read_exact_fd(peer.fd(), 0, &extra) &&
                            socket_quiet(peer.fd()),
                        "C-1 after -EAGAIN: no new socket bytes and no FIN");

        uint64_t t3 = 0;
        harness::expect(wait_one_token(&t3, t2, &max_out) && t3 != t2,
                        "C-1 re-lease token t3 after -EAGAIN (not spinning)");
        harness::expect(policy::inject_business_tx_cqe(t3, 7),
                        "C-1 inject +7 on t3");
        harness::expect(read_exact_fd(peer.fd(), 7, &client_bytes) &&
                            client_bytes.size() == 12 &&
                            std::equal(client_bytes.begin() + 5,
                                       client_bytes.end(), wire.begin() + 5),
                        "C-1 client bytes 5..12 exact after +7");
        harness::expect(wait_until([&]() {
            return srv.stats().frames_sent.load() == 1 &&
                   srv.stats().bytes_sent.load() == 12;
        }) && socket_quiet(peer.fd()),
                        "C-1 frames_sent=1 after 12 wire bytes, still no FIN");

        uint64_t t4 = 0;
        harness::expect(wait_one_token(&t4, t3, &max_out) && t4 != t3,
                        "C-1 final lease token t4 for remaining 9 B");
        harness::expect(policy::inject_business_tx_cqe(t4, 9),
                        "C-1 inject +9 on t4");
        harness::expect(read_exact_fd(peer.fd(), 9, &client_bytes) &&
                            client_bytes.size() == 21 &&
                            std::equal(client_bytes.end() - 9,
                                       client_bytes.end(), wire.begin() + 12),
                        "C-1 client bytes 12..21 exact after +9");
        harness::expect(static_cast<bool>(
                            peer.expect_close(harness::close_kind::fin, 2000)),
                        "C-1 FIN arrives only after all 21 B settled");
        harness::expect(max_out <= 1,
                        "C-1 never more than one outstanding TX target token",
                        "max_out=" + std::to_string(max_out));
        // Client has closed/seen FIN; close socket so server finishes linger.
        peer.close();
        harness::expect(wait_until([&]() {
            return close_calls.load() == 1 && srv.connection_count() == 0;
        }, 3000), "C-1 close callback exactly once and connection gone",
            "close_calls=" + std::to_string(close_calls.load()));
        harness::expect(close_on_handler_stack.load() == 0,
                        "C-1 close callback off handler stack (S07)");
        harness::expect(srv.stats().frames_sent.load() == 2 &&
                            srv.stats().bytes_sent.load() == 21 &&
                            srv.stats().bytes_dropped.load() == 0 &&
                            srv.ring_status().business_tx_cqes >= 4,
                        "C-1 final frames_sent=2 bytes_sent=21 cqes>=4");
        policy::set_business_tx_hold(false);
        expect_clean_stop(srv, "C-1");
    }
    policy::reset();
}

void run_short_write_subcase() {
    policy::reset();
    policy::mode = policy::simulated_ok;
    {
        auto cfg = base_cfg("require_uring", 1, true);
        multi_reactor_server srv(cfg);
        harness::expect(srv.start(), "short-write simulated T start");
        harness::peer peer;
        harness::expect(static_cast<bool>(peer.connect(srv.port())),
                        "short-write peer connected");
        const uint64_t cid = single_conn_id(srv);
        harness::expect(cid != 0, "short-write conn_id obtained");

        policy::set_business_tx_hold(true);
        const size_t sizes[3] = {300, 400, 500};
        std::vector<uint8_t> expected;
        uint64_t total_wire = 0;
        for (int i = 0; i < 3; ++i) {
            auto pl = make_payload(sizes[i], static_cast<uint32_t>(500 + i));
            auto wf = make_wire_frame(pl);
            total_wire += wf.size();
            expected.insert(expected.end(), wf.begin(), wf.end());
            harness::expect(srv.send_to(cid, pl.data(), pl.size()) ==
                                send_result::ok,
                            "short-write frame queued");
        }
        const int script[] = {13, 7, 29, 64, 3, 251, 17};
        for (int r : script) policy::queue_business_tx_result(r);

        std::vector<uint8_t> got;
        const bool done = wait_until([&]() {
            (void)policy::release_business_tx(8);
            uint8_t buf[2048];
            for (;;) {
                const ssize_t n = ::recv(peer.fd(), buf, sizeof(buf),
                                         MSG_DONTWAIT);
                if (n > 0) {
                    got.insert(got.end(), buf, buf + n);
                } else if (n == 0) {
                    return false;
                } else {
                    if (errno == EINTR) continue;
                    break;
                }
            }
            uint64_t rem[4] = {};
            const size_t n_out = policy::business_tx_tokens(rem, 4);
            return got.size() == expected.size() && n_out == 0 &&
                   srv.stats().frames_sent.load() == 3;
        }, 3000);
        harness::expect(done && got == expected,
                        "short write script delivered exact byte stream once",
                        "got_bytes=" + std::to_string(got.size()) +
                        " want=" + std::to_string(total_wire));
        harness::expect(srv.stats().bytes_sent.load() == total_wire &&
                            srv.stats().frames_sent.load() == 3 &&
                            srv.stats().bytes_dropped.load() == 0,
                        "short-write stats reconcile with wire bytes");
        policy::set_business_tx_hold(false);
        peer.close();
        expect_clean_stop(srv, "short-write");
    }
    policy::reset();
}

void case_partial_and_budget_continuation_sim() {
    std::printf("[case 6] simulated C-1 partial write and short-write loop\n");
    run_c1_subcase();
    run_short_write_subcase();
}

// ---------------------------------------------------------------------------
// 7. Fatal TX errors and -EAGAIN no-spin under simulated_ok.
// ---------------------------------------------------------------------------
void run_fatal_subcase(int res, uint64_t want_epipe, const char* want_reason) {
    policy::reset();
    policy::mode = policy::simulated_ok;
    const std::string label = std::string("fatal res=") + std::to_string(res);
    {
        auto cfg = base_cfg("require_uring", 1, true);
        multi_reactor_server srv(cfg);
        std::atomic<int> close_calls{0};
        std::atomic<int> reason_matches{0};
        srv.set_close_handler(
            [&](uint64_t, const std::string&, const char* reason) {
                close_calls.fetch_add(1);
                if (reason && std::strcmp(reason, want_reason) == 0) {
                    reason_matches.fetch_add(1);
                }
            });
        harness::expect(srv.start(), (label + " start").c_str());
        harness::peer peer;
        harness::expect(static_cast<bool>(peer.connect(srv.port())),
                        (label + " peer connected").c_str());
        const uint64_t cid = single_conn_id(srv);
        harness::expect(cid != 0, (label + " cid").c_str());
        policy::set_business_tx_hold(true);
        const std::string msg = "fault-payload";
        harness::expect(srv.send_to(cid, msg.data(), msg.size()) ==
                            send_result::ok,
                        (label + " send_to ok").c_str());
        uint64_t tok = 0;
        harness::expect(wait_one_token(&tok, 0, nullptr),
                        (label + " outstanding token").c_str());
        harness::expect(policy::inject_business_tx_cqe(tok, res),
                        (label + " inject CQE").c_str());
        harness::expect(wait_until([&]() {
            return close_calls.load() == 1 && srv.connection_count() == 0;
        }, 2000), (label + " close callback once and conn gone").c_str(),
            "close_calls=" + std::to_string(close_calls.load()));
        harness::expect(reason_matches.load() == 1,
                        (label + " close reason matches E semantics").c_str());
        harness::expect(srv.stats().epipe_writes.load() == want_epipe,
                        (label + " epipe_writes exact").c_str(),
                        "epipe=" +
                            std::to_string(srv.stats().epipe_writes.load()));
        harness::expect(srv.stats().aborted.load() >= 1,
                        (label + " non-graceful abort counted").c_str());
        harness::expect(static_cast<bool>(
                            peer.expect_close(harness::close_kind::any, 2000)),
                        (label + " peer observed connection end").c_str());
        const uint64_t sub_stopped =
            srv.ring_status().business_tx_submitted;
        std::this_thread::sleep_for(std::chrono::milliseconds(100));
        harness::expect(
            srv.ring_status().business_tx_submitted == sub_stopped &&
                close_calls.load() == 1 &&
                srv.stats().epipe_writes.load() == want_epipe,
            (label + " no busy retry over 100ms quiet window").c_str(),
            st_detail(srv.ring_status()));
        policy::set_business_tx_hold(false);
        peer.close();
        expect_clean_stop(srv, label);
    }
    policy::reset();
}

void run_eagain_quiet_subcase() {
    policy::reset();
    policy::mode = policy::simulated_ok;
    {
        auto cfg = base_cfg("require_uring", 1, true);
        multi_reactor_server srv(cfg);
        std::atomic<int> close_calls{0};
        srv.set_close_handler([&](uint64_t, const std::string&, const char*) {
            close_calls.fetch_add(1);
        });
        harness::expect(srv.start(), "EAGAIN quiet T start");
        harness::peer peer;
        harness::expect(static_cast<bool>(peer.connect(srv.port())),
                        "EAGAIN peer connected");
        const uint64_t cid = single_conn_id(srv);
        harness::expect(cid != 0, "EAGAIN cid");
        policy::set_business_tx_hold(true);
        const std::string msg = "eagain-payload";
        harness::expect(srv.send_to(cid, msg.data(), msg.size()) ==
                            send_result::ok,
                        "EAGAIN send_to ok");
        const uint64_t sub_base = srv.ring_status().business_tx_submitted;

        uint64_t t1 = 0;
        uint64_t t2 = 0;
        uint64_t t3 = 0;
        harness::expect(wait_one_token(&t1, 0, nullptr) &&
                            policy::inject_business_tx_cqe(t1, -EAGAIN),
                        "EAGAIN inject first -EAGAIN");
        harness::expect(wait_one_token(&t2, t1, nullptr) &&
                            policy::inject_business_tx_cqe(t2, -EAGAIN),
                        "EAGAIN inject second -EAGAIN on new token");
        size_t max_out = 0;
        harness::expect(wait_one_token(&t3, t2, &max_out),
                        "EAGAIN third lease outstanding and held");
        const uint64_t sub_after_two =
            srv.ring_status().business_tx_submitted;
        std::this_thread::sleep_for(std::chrono::milliseconds(100));
        harness::expect(
            srv.ring_status().business_tx_submitted == sub_after_two &&
                srv.ring_status().business_tx_submitted - sub_base <= 6 &&
                max_out == 1 && close_calls.load() == 0 &&
                srv.connection_count() == 1 && socket_quiet(peer.fd()),
            "EAGAIN twice then held lease: no resubmit spin, conn alive",
            st_detail(srv.ring_status()));

        policy::set_business_tx_hold(false);
        harness::expect(wait_until([&]() {
            uint64_t rem[4] = {};
            return policy::business_tx_tokens(rem, 4) == 0 &&
                   srv.stats().bytes_sent.load() > 0;
        }, 2000), "EAGAIN unhold drains held target");
        peer.close();
        expect_clean_stop(srv, "EAGAIN quiet");
    }
    policy::reset();
}

void case_tx_error_and_eagain_sim() {
    std::printf("[case 7] EPIPE, zero write, ECONNRESET, EAGAIN no-spin\n");
    run_fatal_subcase(-EPIPE, 1, "write side dead");
    run_fatal_subcase(0, 0, "send error");
    run_fatal_subcase(-ECONNRESET, 0, "send error");
    run_eagain_quiet_subcase();
}

// ---------------------------------------------------------------------------
// 8. -EINTR script retry with a fresh lease/token and exact-once delivery.
// ---------------------------------------------------------------------------
void case_eintr_retry_sim() {
    std::printf("[case 8] -EINTR script retry\n");
    policy::reset();
    policy::mode = policy::simulated_ok;
    {
        auto cfg = base_cfg("require_uring", 1, true);
        multi_reactor_server srv(cfg);
        harness::expect(srv.start(), "EINTR T start");
        harness::peer peer;
        harness::expect(static_cast<bool>(peer.connect(srv.port())),
                        "EINTR peer connected");
        const uint64_t cid = single_conn_id(srv);
        harness::expect(cid != 0, "EINTR cid");

        policy::set_business_tx_hold(true);
        const auto pl = make_payload(100, 777);
        const size_t wire_len = industrial::FRAME_HEADER_SIZE + pl.size();
        harness::expect(srv.send_to(cid, pl.data(), pl.size()) ==
                            send_result::ok,
                        "EINTR frame queued");
        uint64_t t1 = 0;
        harness::expect(wait_one_token(&t1, 0, nullptr),
                        "EINTR initial lease token");
        policy::queue_business_tx_result(-EINTR);
        harness::expect(policy::release_business_tx(1) == 1,
                        "EINTR released scripted -EINTR target");

        uint64_t t2 = 0;
        harness::expect(wait_one_token(&t2, t1, nullptr) && t2 != t1,
                        "EINTR retry used a new lease/token");
        harness::expect(socket_quiet(peer.fd()),
                        "EINTR completion put 0 socket bytes on wire");

        std::vector<uint8_t> got;
        const bool drained = wait_until([&]() {
            (void)policy::release_business_tx(4);
            uint8_t buf[1024];
            for (;;) {
                const ssize_t n = ::recv(peer.fd(), buf, sizeof(buf),
                                         MSG_DONTWAIT);
                if (n > 0) {
                    got.insert(got.end(), buf, buf + n);
                } else if (n == 0) {
                    return false;
                } else {
                    if (errno == EINTR) continue;
                    break;
                }
            }
            uint64_t rem[4] = {};
            const size_t n_out = policy::business_tx_tokens(rem, 4);
            return got.size() >= wire_len && n_out == 0 &&
                   srv.stats().frames_sent.load() == 1;
        }, 3000);
        harness::expect(drained && got.size() == wire_len &&
                            std::equal(
                                got.begin() + industrial::FRAME_HEADER_SIZE,
                                got.end(), pl.begin()) &&
                            srv.stats().bytes_sent.load() == wire_len,
                        "EINTR frame delivered exactly once with no dup bytes");
        policy::set_business_tx_hold(false);
        peer.close();
        harness::expect(srv.ring_status().business_tx_cqes >= 2,
                        "EINTR CQE and retry CQE both settled");
        expect_clean_stop(srv, "EINTR");
    }
    policy::reset();
}

// ---------------------------------------------------------------------------
// 9. V05 close/FIN semantics and S07 close callback stack / stop().
// ---------------------------------------------------------------------------
void case_close_and_fin_semantics_t() {
    std::printf("[case 9] V05 close/FIN semantics and S07 callbacks\n");
    policy::reset();
    policy::mode = policy::pass_through;

    // (a) Local close_connection twice while many TX frames are pending.
    {
        auto cfg = base_cfg("require_uring", 1, true);
        cfg.wbuf_capacity = 2 * 1024 * 1024;
        cfg.max_pending_bytes = cfg.wbuf_capacity;
        cfg.write_budget_bytes = 32 * 1024;
        multi_reactor_server srv(cfg);
        std::atomic<bool> queued{false};
        std::atomic<int> close_calls{0};
        std::atomic<int> on_stack{0};
        srv.set_message_handler(
            [&](uint64_t id, const uint8_t*, size_t) {
                handler_scope scope;
                for (int k = 0; k < 12; ++k) {
                    auto pl = make_payload(8192 + k * 512,
                                           static_cast<uint32_t>(900 + k));
                    if (srv.send_to(id, pl.data(), pl.size()) !=
                            send_result::ok) {
                        break;
                    }
                }
                queued.store(true);
            });
        srv.set_close_handler(
            [&](uint64_t, const std::string&, const char*) {
                if (t_handler_depth != 0) on_stack.fetch_add(1);
                close_calls.fetch_add(1);
            });
        harness::expect(srv.start(), "local close T start");
        harness::peer peer;
        harness::expect(static_cast<bool>(peer.connect(srv.port())),
                        "local close peer connected");
        harness::expect(static_cast<bool>(
                            peer.send(frame_type::DATA, "go", 2)),
                        "local close trigger sent");
        harness::expect(wait_until([&]() { return queued.load(); }),
                        "local close replies queued");
        const uint64_t cid = single_conn_id(srv);
        (void)srv.close_connection(cid);
        (void)srv.close_connection(cid);  // repeated close must be idempotent

        bool frames_ok = true;
        for (int k = 0; k < 12; ++k) {
            const auto want = make_payload(8192 + k * 512,
                                           static_cast<uint32_t>(900 + k));
            harness::frame f;
            if (!peer.expect_frame(&f, 4000) || f.payload != want) {
                frames_ok = false;
            }
        }
        harness::expect(frames_ok,
                        "local close delivered all 12 queued replies exact");
        harness::expect(static_cast<bool>(
                            peer.expect_close(harness::close_kind::fin, 3000)),
                        "local close sent FIN after owed bytes, no RST");
        peer.close();
        harness::expect(wait_until([&]() {
            return close_calls.load() == 1 && srv.connection_count() == 0;
        }, 3000), "local close callback exactly once",
            "calls=" + std::to_string(close_calls.load()));
        harness::expect(on_stack.load() == 0 && srv.stats().aborted.load() == 0,
                        "local close callback off handler stack, not aborted");
        expect_clean_stop(srv, "local close");
    }
    policy::reset();
    policy::mode = policy::pass_through;

    // (b) Peer FIN first while server TX is still draining a large reply burst.
    {
        auto cfg = base_cfg("require_uring", 2, true);
        cfg.wbuf_capacity = 4 * 1024 * 1024;
        cfg.max_pending_bytes = cfg.wbuf_capacity;
        cfg.write_budget_bytes = 32 * 1024;
        multi_reactor_server srv(cfg);
        srv.set_message_handler([&](uint64_t id, const uint8_t*, size_t) {
            for (int k = 0; k < 40; ++k) {
                auto pl = make_payload(16384,
                                       static_cast<uint32_t>(2000 + k));
                (void)srv.send_to(id, pl.data(), pl.size());
            }
        });
        harness::expect(srv.start(), "peer FIN T start");
        harness::peer peer;
        harness::expect(static_cast<bool>(peer.connect(srv.port())),
                        "peer FIN peer connected");
        harness::expect(static_cast<bool>(
                            peer.send(frame_type::DATA, "fin", 3)),
                        "peer FIN request sent");
        ::shutdown(peer.fd(), SHUT_WR);  // half-close immediately
        bool frames_ok = true;
        for (int k = 0; k < 40; ++k) {
            const auto want = make_payload(16384,
                                           static_cast<uint32_t>(2000 + k));
            harness::frame f;
            if (!peer.expect_frame(&f, 5000) || f.payload != want) {
                frames_ok = false;
            }
        }
        harness::expect(frames_ok,
                        "peer FIN first still received all 40 owed replies");
        harness::expect(static_cast<bool>(
                            peer.expect_close(harness::close_kind::fin, 3000)),
                        "peer FIN first ends with server FIN after drain");
        peer.close();
        harness::expect(wait_until([&]() {
            return srv.stats().closed.load() == 1;
        }, 2000) && srv.stats().bytes_dropped.load() == 0 &&
                        srv.stats().aborted.load() == 0,
                        "peer FIN drain zero dropped bytes and not aborted");
        expect_clean_stop(srv, "peer FIN");
    }
    policy::reset();
    policy::mode = policy::pass_through;

    // (c) close_handler runs off handler stack and calling stop() is safe.
    {
        auto cfg = base_cfg("require_uring", 1, true);
        multi_reactor_server srv(cfg);
        std::atomic<int> close_calls{0};
        std::atomic<int> on_stack{0};
        srv.set_message_handler([&](uint64_t id, const uint8_t* p, size_t n) {
            handler_scope scope;
            (void)srv.send_to(id, p, n);
        });
        srv.set_close_handler([&](uint64_t, const std::string&, const char*) {
            if (t_handler_depth != 0) on_stack.fetch_add(1);
            close_calls.fetch_add(1);
            srv.stop();
        });
        harness::expect(srv.start(), "callback stop T start");
        harness::peer peer;
        harness::expect(static_cast<bool>(peer.connect(srv.port())),
                        "callback stop peer connected");
        harness::expect(static_cast<bool>(
                            peer.send(frame_type::DATA, "bye", 3)),
                        "callback stop echo sent");
        harness::frame f;
        harness::expect(static_cast<bool>(peer.expect_frame(&f, 2000)),
                        "callback stop echo received");
        peer.close();  // peer close triggers teardown and close callback
        harness::expect(wait_until([&]() {
            return !srv.is_running() && close_calls.load() == 1;
        }, 3000), "close callback stop() terminated server without deadlock");
        expect_clean_stop(srv, "callback stop");
    }
    policy::reset();
}

// ---------------------------------------------------------------------------
// 10. V06/S06 idle timeout graceful FIN and partial-frame timeout abort.
// ---------------------------------------------------------------------------
void case_v06_idle_and_sweep_t() {
    std::printf("[case 10] V06 idle and partial-frame timeouts under T\n");
    policy::reset();
    policy::mode = policy::pass_through;

    auto cfg = base_cfg("require_uring", 2, true);
    cfg.idle_timeout_ms = 500;
    cfg.frame_assembly_timeout_ms = 350;
    cfg.tick_ms = 20;
    cfg.close_linger_ms = 2000;
    multi_reactor_server srv(cfg);
    std::atomic<int> idle_reason{0};
    std::atomic<int> stall_reason{0};
    srv.set_message_handler([&](uint64_t id, const uint8_t* p, size_t n) {
        (void)srv.send_to(id, p, n);
    });
    srv.set_close_handler(
        [&](uint64_t, const std::string&, const char* reason) {
            if (!reason) return;
            // E parity: park_close sends FIN for "idle timeout"; final close
            // callback reason is "peer closed" if peer FIN arrives or
            // "close linger expired" if linger elapses first.
            if (std::strcmp(reason, "peer closed") == 0 ||
                std::strcmp(reason, "close linger expired") == 0) {
                idle_reason.fetch_add(1);
            }
            if (std::strcmp(reason, "frame assembly timeout") == 0) {
                stall_reason.fetch_add(1);
            }
        });
    harness::expect(srv.start(), "V06 T start");
    expect_t_running(srv.ring_status(), 2, "V06");

    harness::peer idle_peer;
    harness::peer stall_peer;
    harness::peer active_peer;
    harness::expect(static_cast<bool>(idle_peer.connect(srv.port())) &&
                        static_cast<bool>(stall_peer.connect(srv.port())) &&
                        static_cast<bool>(active_peer.connect(srv.port())),
                    "V06 three peers connected");

    // Warm up idle peer with one T round-trip so it goes idle after TX.
    const std::string warm = "warm";
    harness::expect(static_cast<bool>(
                        idle_peer.send(frame_type::DATA, warm.data(),
                                       warm.size())),
                    "V06 idle peer warm frame sent");
    harness::frame wf;
    harness::expect(static_cast<bool>(idle_peer.expect_frame(&wf, 2000)),
                    "V06 idle peer warm echo received");

    // Partial frame: valid header for 200 B payload, only 20 payload bytes.
    const auto full_pl = make_payload(200, 909);
    const auto full_wf = make_wire_frame(full_pl);
    harness::expect(static_cast<bool>(stall_peer.send_raw(
                        full_wf.data(), industrial::FRAME_HEADER_SIZE + 20)),
                    "V06 partial frame header+20B sent");

    // Keep the third peer active before, during and after both deadlines.
    std::atomic<bool> stop_hb{false};
    std::atomic<bool> active_ok{true};
    std::thread active_hb([&]() {
        int n = 0;
        while (!stop_hb.load()) {
            const std::string msg = "hb-" + std::to_string(n++);
            harness::frame f;
            if (!active_peer.send(frame_type::DATA, msg.data(), msg.size()) ||
                !active_peer.expect_frame(&f, 2000) ||
                std::string(f.payload.begin(), f.payload.end()) != msg) {
                active_ok.store(false);
            }
            std::this_thread::sleep_for(std::chrono::milliseconds(25));
        }
    });

    const bool idle_fin = static_cast<bool>(
        idle_peer.expect_close(harness::close_kind::fin, 3000));
    const bool stall_rst = static_cast<bool>(
        stall_peer.expect_close(harness::close_kind::rst, 3000));
    stop_hb.store(true);
    active_hb.join();

    harness::expect(idle_fin, "V06 idle timeout ends with graceful FIN");
    harness::expect(stall_rst,
                    "V06 partial-frame assembly timeout ends with abort RST");
    harness::expect(active_ok.load() && active_peer.connected(),
                    "V06 active T connection unaffected by sweep timeouts");
    // Close idle_peer socket so server observes peer FIN promptly.
    idle_peer.close();
    harness::expect(wait_until([&]() {
        return idle_reason.load() >= 1 && stall_reason.load() >= 1;
    }), "V06 idle and partial-timeout close callbacks both recorded");
    harness::expect(srv.stats().idle_timeouts.load() >= 1 &&
                        srv.stats().frame_assembly_timeouts.load() >= 1,
                    "V06 idle_timeouts and frame_assembly_timeouts counters");
    stall_peer.close();
    active_peer.close();
    expect_clean_stop(srv, "V06");
    policy::reset();
}

}  // namespace

int main() {
    std::printf("== ring_tx_accept ==\n");
    case_config_matrix();
    case_large_multiframe_echo();
    case_e_t_equivalence();
    case_cross_thread_and_reentrant_send();
    case_v04_backpressure_t();
    case_partial_and_budget_continuation_sim();
    case_tx_error_and_eagain_sim();
    case_eintr_retry_sim();
    case_close_and_fin_semantics_t();
    case_v06_idle_and_sweep_t();
    return harness::finish();
}
