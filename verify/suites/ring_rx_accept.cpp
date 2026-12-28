// verify/suites/ring_rx_accept.cpp -- G5 H-mode acceptance and E/T/H equiv.
//
// Covers H (epoll cold-LT readiness + single-shot async RECV + G4 async TX):
//   1. Config matrix, invalid epoll+rx refusal, auto fallback to E, E/T/H
//      policy modes and per-run business counter reset on restart.
//   2. Real-kernel H mixed-size / split / coalesced / cross-ring-tail echo and
//      PING->PONG wire accounting (S03, V03).
//   3. Real-kernel idle H connections hold zero data RX operations (S08).
//   4. E / T / H-real / H-simulated_ok equivalence on one causal profile.
//   5. Real-kernel S04 prompt write, handler re-entrant and cross-thread
//      send_to ordering/uniqueness (S02, V03).
//   6. Simulated V04 backpressure pause/low-watermark resume, I5 pause gates
//      and PONG reservation accounting.
//   7. Simulated C-2 close budget snapshot, folded in-flight RX, repeated close
//      merge and I8 in_round non-spanning checks.
//   8. Real-kernel V06 idle / partial-frame timeouts, peer FIN during TX drain
//      and local close with peer flooding (S05, S06).
//   9. Real-kernel single worker failure isolation keeps H on survivors (S06).
//
// Include pattern and main() style follow ring_tx_accept.cpp.
// Build (single line):
//   g++ -std=c++17 -Wall -Wextra -Wpedantic -Wshadow -pthread
//       -Iinclude -Iverify/support -Itools -DTCP_SERVER_ENABLE_IO_URING=1
//       verify/suites/ring_rx_accept.cpp -luring
//       -o /tmp/g5-accept-build/ring_rx_accept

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
#include <map>  // NOLINT(build/include_order)
#include <mutex>  // NOLINT(build/include_order)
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

thread_local int t_msg_depth = 0;

struct msg_depth_guard {
    msg_depth_guard() { ++t_msg_depth; }
    ~msg_depth_guard() { --t_msg_depth; }
};

struct close_record {
    mutable std::mutex mu;
    int calls = 0;
    bool on_msg_stack = false;
    std::map<uint64_t, int> by_id;
    std::map<uint64_t, std::string> reason_by_id;

    void note(uint64_t id, const char* reason) {
        std::lock_guard<std::mutex> lk(mu);
        ++calls;
        ++by_id[id];
        if (t_msg_depth != 0) on_msg_stack = true;
        reason_by_id[id] = reason ? reason : "";
    }

    int count() const {
        std::lock_guard<std::mutex> lk(mu);
        return calls;
    }

    int count_for(uint64_t id) const {
        std::lock_guard<std::mutex> lk(mu);
        const auto it = by_id.find(id);
        return it == by_id.end() ? 0 : it->second;
    }

    bool saw_msg_stack() const {
        std::lock_guard<std::mutex> lk(mu);
        return on_msg_stack;
    }
};

template <typename Pred>
bool wait_until(Pred pred, int timeout_ms = 2000, int step_ms = 2) {
    const auto deadline = std::chrono::steady_clock::now() +
                          std::chrono::milliseconds(timeout_ms);
    for (;;) {
        if (pred()) return true;
        if (std::chrono::steady_clock::now() >= deadline) return pred();
        std::this_thread::sleep_for(std::chrono::milliseconds(step_ms));
    }
}

multi_reactor_server::config h_cfg(const char* pol, int reactors,
                                   bool io_rx, bool io_tx) {
    auto cfg = harness::quiet_config(reactors);
    cfg.bind_addr = "127.0.0.1";
    cfg.port = 0;
    cfg.tick_ms = 20;
    cfg.max_connections = 256;
    cfg.close_linger_ms = 3000;
    cfg.io_uring_policy = pol;
    cfg.io_uring_tx = io_tx;
    cfg.io_uring_rx = io_rx;
    cfg.io_uring_entries = 128;
    cfg.io_uring_precheck_timeout_ms = 2000;
    return cfg;
}

void release_all_holds() noexcept {
    policy::set_business_rx_hold(false);
    policy::set_business_tx_hold(false);
    policy::set_business_rx_cancel_hold(false);
    policy::set_business_cancel_hold(false);
}

std::string st_detail(const ring_status& st) {
    return "effective=" + st.effective + " reason=" + st.reason +
           " stage=" + st.stage +
           " errno=" + std::to_string(st.raw_errno) +
           " active=" + std::to_string(st.ring_active ? 1 : 0) +
           " live_rings=" + std::to_string(st.live_rings) +
           " live_cq=" + std::to_string(st.live_cq_eventfds) +
           " rsub=" + std::to_string(st.business_rx_submitted) +
           " rcqe=" + std::to_string(st.business_rx_cqes) +
           " rcsub=" + std::to_string(st.business_rx_cancel_submitted) +
           " rccqe=" + std::to_string(st.business_rx_cancel_cqes) +
           " tsub=" + std::to_string(st.business_tx_submitted) +
           " tcqe=" + std::to_string(st.business_tx_cqes) +
           " unexp=" + std::to_string(st.unexpected_cqes);
}

bool start_h(multi_reactor_server& srv, const std::string& label) {
    const bool ok = srv.start();
    const ring_status st = srv.ring_status();
    harness::expect(ok && st.effective == "H" && st.ring_active &&
                        st.reason == "precheck_ok" && st.live_rings > 0 &&
                        st.business_rx_submitted == 0 &&
                        st.business_rx_cqes == 0 &&
                        st.business_tx_submitted == 0,
                    (label + ": started in H with zero business counters")
                        .c_str(),
                    st_detail(st));
    return ok;
}

void expect_clean_stop(multi_reactor_server& srv, const std::string& label) {
    release_all_holds();
    srv.stop();
    const ring_status st = srv.ring_status();
    harness::expect(!srv.is_running() && st.live_rings == 0 &&
                        st.live_cq_eventfds == 0 && !st.ring_active &&
                        st.total_ring_opens == st.total_ring_closes &&
                        st.unexpected_cqes == 0,
                    (label + ": clean stop ring counters and 0 unexpected")
                        .c_str(),
                    st_detail(st));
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

std::vector<uint8_t> wire_of(frame_type type,
                             const std::vector<uint8_t>& payload) {
    std::vector<uint8_t> out(industrial::FRAME_HEADER_SIZE + payload.size());
    industrial::encode_frame_into(out.data(), type, payload.data(),
                                 payload.size());
    return out;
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

bool wait_one_rx_token(uint64_t* tok, uint64_t exclude_tok,
                       size_t* max_seen) {
    uint64_t found = 0;
    const bool ok = wait_until([&]() {
        uint64_t buf[16] = {};
        const size_t n = policy::business_rx_tokens(buf, 16);
        if (max_seen && n > *max_seen) *max_seen = n;
        if (n == 1 && buf[0] != exclude_tok) {
            found = buf[0];
            return true;
        }
        return false;
    }, 2000);
    if (ok && tok) *tok = found;
    return ok;
}

// ---------------------------------------------------------------------------
// 1. Config matrix, auto fallback and per-run counter reset on restart.
// ---------------------------------------------------------------------------
void case_config_matrix() {
    std::printf("[case 1] [real + simulated_ok] config matrix, fallback, "
                "restart counters\n");

    // epoll + io_uring_rx=true refused pre-listen as invalid_config/EINVAL.
    for (int which = 0; which < 2; ++which) {
        policy::reset();
        policy::mode.store(policy::pass_through, std::memory_order_relaxed);
        auto cfg = h_cfg("epoll", 2, which == 0, which == 1);
        multi_reactor_server srv(cfg);
        harness::expect(!srv.start(), "epoll+rx/tx start() refused");
        const ring_status st = srv.ring_status();
        harness::expect(st.effective == "E" && !st.ring_active &&
                            st.reason == "invalid_config" &&
                            st.stage == "config" &&
                            st.raw_errno == EINVAL && srv.port() == 0 &&
                            st.live_rings == 0 &&
                            st.business_rx_submitted == 0 &&
                            st.business_rx_cqes == 0,
                        "epoll refusal status exact", st_detail(st));
        harness::expect(policy::open_ring_calls.load() == 0 &&
                            policy::total_ring_policy_calls.load() == 0,
                        "epoll refusal made zero ring policy calls");
        srv.stop();
    }
    policy::reset();

    // Default E with require_uring keeps E counters all zero on real echo.
    {
        policy::mode.store(policy::pass_through, std::memory_order_relaxed);
        auto cfg = h_cfg("require_uring", 2, false, false);
        multi_reactor_server srv(cfg);
        srv.set_message_handler([&](uint64_t id, const uint8_t* p, size_t n) {
            msg_depth_guard g;
            (void)srv.send_to(id, p, n);
        });
        harness::expect(srv.start(), "default E require_uring start()");
        const ring_status st0 = srv.ring_status();
        harness::expect(st0.effective == "E" && st0.ring_active,
                        "default config reaches E with ring_active",
                        st_detail(st0));
        harness::peer peer;
        harness::expect(static_cast<bool>(peer.connect(srv.port())),
                        "default E peer connected");
        const std::string msg = "g5-default-e";
        harness::expect(static_cast<bool>(
                            peer.send(frame_type::DATA, msg.data(),
                                      msg.size())),
                        "default E request sent");
        harness::frame f;
        harness::expect(static_cast<bool>(peer.expect_frame(&f, 2000)) &&
                            f.type == frame_type::DATA &&
                            std::string(f.payload.begin(), f.payload.end()) ==
                                msg,
                        "default E echo exact");
        harness::expect(wait_until([&]() {
            const ring_status st = srv.ring_status();
            return st.business_rx_submitted == 0 &&
                   st.business_rx_cqes == 0 &&
                   st.business_rx_cancel_submitted == 0 &&
                   st.business_rx_cancel_cqes == 0 &&
                   st.business_tx_submitted == 0 &&
                   st.business_tx_cqes == 0;
        }), "E mode has all business rx/tx counters zero");
        peer.close();
        expect_clean_stop(srv, "default E");
    }
    policy::reset();

    // T mode: async TX works, business RX SQEs stay strictly zero.
    {
        policy::mode.store(policy::pass_through, std::memory_order_relaxed);
        auto cfg = h_cfg("require_uring", 2, false, true);
        multi_reactor_server srv(cfg);
        srv.set_message_handler([&](uint64_t id, const uint8_t* p, size_t n) {
            msg_depth_guard g;
            (void)srv.send_to(id, p, n);
        });
        harness::expect(srv.start(), "T config start()");
        harness::expect(srv.ring_status().effective == "T" &&
                            srv.ring_status().ring_active,
                        "T config reaches effective T",
                        st_detail(srv.ring_status()));
        harness::peer peer;
        harness::expect(static_cast<bool>(peer.connect(srv.port())),
                        "T peer connected");
        const std::string msg = "g5-t-echo";
        harness::expect(static_cast<bool>(
                            peer.send(frame_type::DATA, msg.data(),
                                      msg.size())),
                        "T request sent");
        harness::frame f;
        harness::expect(static_cast<bool>(peer.expect_frame(&f, 2000)) &&
                            std::string(f.payload.begin(), f.payload.end()) ==
                                msg,
                        "T echo exact");
        harness::expect(wait_until([&]() {
            const ring_status st = srv.ring_status();
            return st.business_tx_cqes > 0 &&
                   st.business_rx_submitted == 0 &&
                   st.business_rx_cqes == 0 &&
                   st.business_rx_cancel_submitted == 0 &&
                   st.business_rx_cancel_cqes == 0;
        }), "T has positive TX CQEs and zero business RX SQEs");
        peer.close();
        expect_clean_stop(srv, "T config");
    }
    policy::reset();

    // H with io_uring_tx=false explicitly: H implies async TX as well.
    {
        policy::mode.store(policy::pass_through, std::memory_order_relaxed);
        auto cfg = h_cfg("require_uring", 2, true, false);
        multi_reactor_server srv(cfg);
        srv.set_message_handler([&](uint64_t id, const uint8_t* p, size_t n) {
            msg_depth_guard g;
            (void)srv.send_to(id, p, n);
        });
        harness::expect(start_h(srv, "H io_uring_tx=false"), "H start ok");
        harness::peer peer;
        harness::expect(static_cast<bool>(peer.connect(srv.port())),
                        "H peer connected");
        const std::string msg = "g5-h-implies-tx";
        harness::expect(static_cast<bool>(
                            peer.send(frame_type::DATA, msg.data(),
                                      msg.size())),
                        "H request sent");
        harness::frame f;
        harness::expect(static_cast<bool>(peer.expect_frame(&f, 2000)) &&
                            std::string(f.payload.begin(), f.payload.end()) ==
                                msg,
                        "H echo exact with io_uring_tx=false");
        harness::expect(wait_until([&]() {
            const ring_status st = srv.ring_status();
            return st.business_rx_cqes > 0 && st.business_tx_cqes > 0;
        }), "H implies async TX: rx_cqes>0 and tx_cqes>0");
        peer.close();
        expect_clean_stop(srv, "H io_uring_tx=false");
    }
    policy::reset();

    // auto + simulated precheck open failure falls back to E cleanly.
    {
        policy::mode.store(policy::simulated_ok, std::memory_order_relaxed);
        policy::fail_open_ring_errno.store(EPERM, std::memory_order_relaxed);
        policy::fail_open_ring_once_errno.store(EPERM,
                                                std::memory_order_relaxed);
        auto cfg = h_cfg("auto", 1, true, false);
        multi_reactor_server srv(cfg);
        srv.set_message_handler([&](uint64_t id, const uint8_t* p, size_t n) {
            msg_depth_guard g;
            (void)srv.send_to(id, p, n);
        });
        harness::expect(srv.start(), "auto simulated fallback start() true");
        const ring_status st0 = srv.ring_status();
        harness::expect(st0.effective == "E" && !st0.ring_active,
                        "auto precheck failure lands on E (never H)",
                        st_detail(st0));
        harness::peer peer;
        harness::expect(static_cast<bool>(peer.connect(srv.port())),
                        "fallback E peer connected");
        const std::string msg = "fallback-e";
        harness::expect(static_cast<bool>(
                            peer.send(frame_type::DATA, msg.data(),
                                      msg.size())),
                        "fallback E request sent");
        harness::frame f;
        harness::expect(static_cast<bool>(peer.expect_frame(&f, 2000)) &&
                            std::string(f.payload.begin(), f.payload.end()) ==
                                msg,
                        "fallback E serves real echo");
        harness::expect(wait_until([&]() {
            const ring_status st = srv.ring_status();
            return st.business_rx_submitted == 0 &&
                   st.business_rx_cqes == 0 &&
                   st.business_tx_submitted == 0 &&
                   st.business_tx_cqes == 0 &&
                   st.effective == "E" && !st.ring_active;
        }), "fallback E has zero business ring SQEs and stays E");
        peer.close();
        expect_clean_stop(srv, "auto fallback E");
    }
    policy::reset();

    // Restart on same H server object resets all business counters to 0.
    {
        policy::mode.store(policy::pass_through, std::memory_order_relaxed);
        auto cfg = h_cfg("require_uring", 2, true, true);
        multi_reactor_server srv(cfg);
        srv.set_message_handler([&](uint64_t id, const uint8_t* p, size_t n) {
            msg_depth_guard g;
            (void)srv.send_to(id, p, n);
        });
        for (int round = 0; round < 2; ++round) {
            harness::expect(start_h(srv, "H restart round"), "restart start()");
            const ring_status fresh = srv.ring_status();
            harness::expect(fresh.business_rx_submitted == 0 &&
                                fresh.business_rx_cqes == 0 &&
                                fresh.business_rx_cancel_submitted == 0 &&
                                fresh.business_rx_cancel_cqes == 0 &&
                                fresh.business_tx_submitted == 0 &&
                                fresh.business_tx_cqes == 0,
                            "all business counters 0 immediately after start()",
                            st_detail(fresh));
            harness::peer peer;
            harness::expect(static_cast<bool>(peer.connect(srv.port())),
                            "restart peer connected");
            const std::string msg = "h-restart-" + std::to_string(round);
            harness::expect(static_cast<bool>(
                            peer.send(frame_type::DATA, msg.data(),
                                      msg.size())),
                            "restart request sent");
            harness::frame f;
            harness::expect(static_cast<bool>(peer.expect_frame(&f, 2000)) &&
                                std::string(f.payload.begin(),
                                            f.payload.end()) == msg,
                            "restart echo exact");
            harness::expect(wait_until([&]() {
                const ring_status st = srv.ring_status();
                return st.business_rx_cqes > 0 && st.business_tx_cqes > 0 &&
                       st.business_rx_submitted > 0;
            }), "restart round fresh positive business RX/TX CQEs");
            peer.close();
            srv.stop();
            const ring_status after = srv.ring_status();
            harness::expect(after.live_rings == 0 &&
                                after.live_cq_eventfds == 0 &&
                                after.total_ring_opens ==
                                    after.total_ring_closes,
                            "restart round stop clean", st_detail(after));
        }
        policy::reset();
    }
}

// ---------------------------------------------------------------------------
// 2. Real-kernel H mixed-size / split / coalesced / wrap echo and PING/PONG.
// ---------------------------------------------------------------------------
void case_real_mixed_wrap_echo() {
    std::printf("[case 2] [real-T-H] split/coalesce/wrap echo (S03,V03)\n");
    policy::reset();
    policy::mode.store(policy::pass_through, std::memory_order_relaxed);

    auto cfg = h_cfg("require_uring", 2, true, true);
    cfg.wbuf_capacity = 4 * 1024 * 1024;
    cfg.max_pending_bytes = cfg.wbuf_capacity;
    cfg.write_budget_bytes = 48 * 1024;
    multi_reactor_server srv(cfg);
    srv.set_message_handler([&](uint64_t id, const uint8_t* p, size_t n) {
        msg_depth_guard g;
        (void)srv.send_to(id, p, n);
    });
    harness::expect(start_h(srv, "wrap echo"), "wrap echo H start");

    // Sizes chosen so cumulative wire lengths cross the 65544 B rbuf ring
    // boundary at non-aligned offsets, splitting headers and payloads and
    // exercising two-segment spans plus write_span() tail offers.
    const size_t sizes[] = {56, 37, 4097, 65536, 1024, 8193, 65500,
                            13, 65535, 16384, 7, 4099};
    std::vector<std::vector<uint8_t>> payloads;
    std::vector<uint8_t> full_wire;
    uint64_t total_wire = 0;
    for (int i = 0; i < 96; ++i) {
        const size_t sz = sizes[i % (sizeof(sizes) / sizeof(sizes[0]))];
        payloads.push_back(make_payload(sz, static_cast<uint32_t>(700 + i)));
        auto wf = make_wire_frame(payloads.back());
        total_wire += wf.size();
        full_wire.insert(full_wire.end(), wf.begin(), wf.end());
    }
    // Guarantee > 1 MiB stream per connection (> 16x default rbuf wrap).
    harness::expect(full_wire.size() > 1024 * 1024,
                    "wrap stream exceeds 16x rbuf capacity",
                    "bytes=" + std::to_string(full_wire.size()));

    harness::peer peer;
    harness::expect(static_cast<bool>(peer.connect(srv.port())),
                    "wrap echo peer connected");

    std::atomic<bool> send_ok{true};
    std::thread sender([&]() {
        // 1-byte dribble of the first header+payload start.
        for (size_t b = 0; b < 40; ++b) {
            if (!peer.send_raw(full_wire.data() + b, 1)) {
                send_ok.store(false);
                return;
            }
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(5));
        // Coalesced burst of 10 whole wire frames in one write.
        size_t co_len = 0;
        for (int k = 0; k < 10; ++k) {
            co_len += industrial::FRAME_HEADER_SIZE + payloads[k].size();
        }
        if (!peer.send_raw(full_wire.data() + 40, co_len - 40)) {
            send_ok.store(false);
            return;
        }
        // Remaining ~1.2 MiB in mixed chunk sizes (big burst + odd pieces).
        size_t off = co_len;
        int round = 0;
        while (off < full_wire.size()) {
            const size_t chunk = std::min<size_t>(
                full_wire.size() - off, (round % 2 == 0) ? 262144 : 8191);
            if (!peer.send_raw(full_wire.data() + off, chunk)) {
                send_ok.store(false);
                return;
            }
            off += chunk;
            ++round;
        }
    });

    size_t bad = 0;
    for (size_t i = 0; i < payloads.size(); ++i) {
        harness::frame f;
        if (!peer.expect_frame(&f, 10000) || f.type != frame_type::DATA ||
            f.payload != payloads[i]) {
            ++bad;
        }
    }
    sender.join();
    harness::expect(send_ok.load() && bad == 0,
                    "all 96 wrap/split/coalesced frames echoed exact order",
                    "bad=" + std::to_string(bad));

    harness::expect(wait_until([&]() {
        const auto& st = srv.stats();
        const ring_status rs = srv.ring_status();
        return st.frames_sent.load() == payloads.size() &&
               st.frames_recv.load() == payloads.size() &&
               st.bytes_sent.load() == total_wire &&
               st.bytes_recv.load() == total_wire &&
               rs.business_rx_cqes > 0 && rs.business_tx_cqes > 0 &&
               rs.business_rx_submitted == rs.business_rx_cqes;
    }, 4000), "quiesced H counters, exact wire bytes and sub==cqe once idle",
        "fs=" + std::to_string(srv.stats().frames_sent.load()) +
        " bs=" + std::to_string(srv.stats().bytes_sent.load()) +
        " want_wire=" + std::to_string(total_wire) +
        " " + st_detail(srv.ring_status()));
    harness::expect(srv.stats().bytes_dropped.load() == 0 &&
                        srv.stats().aborted.load() == 0,
                    "wrap echo zero drops and zero aborts");
    peer.close();
    expect_clean_stop(srv, "wrap echo");
    policy::reset();

    // PING -> PONG on real H: PONG is 8 B header only and counted in TX stats.
    policy::mode.store(policy::pass_through, std::memory_order_relaxed);
    auto cfg2 = h_cfg("require_uring", 1, true, false);
    multi_reactor_server srv2(cfg2);
    harness::expect(start_h(srv2, "PING/PONG"), "PING/PONG H start");
    harness::peer p2;
    harness::expect(static_cast<bool>(p2.connect(srv2.port())),
                    "PING peer connected");
    const int kPings = 6;
    bool pings_ok = true;
    for (int i = 0; i < kPings; ++i) {
        if (!p2.send(frame_type::PING, nullptr, 0)) pings_ok = false;
        harness::frame f;
        if (!p2.expect_frame(&f, 2000) || f.type != frame_type::PONG ||
            !f.payload.empty()) {
            pings_ok = false;
        }
    }
    harness::expect(pings_ok, "every H PING got an empty well-formed PONG");
    harness::expect(wait_until([&]() {
        const auto& st = srv2.stats();
        const ring_status rs = srv2.ring_status();
        return st.frames_sent.load() == kPings &&
               st.bytes_sent.load() == kPings * industrial::FRAME_HEADER_SIZE &&
               st.bytes_recv.load() == kPings * industrial::FRAME_HEADER_SIZE &&
               rs.business_rx_cqes > 0 && rs.business_tx_cqes > 0 &&
               rs.unexpected_cqes == 0;
    }, 2000), "PONG frames_sent/bytes_sent reconcile on H");
    p2.close();
    expect_clean_stop(srv2, "PING/PONG");
    policy::reset();
}

// ---------------------------------------------------------------------------
// 3. Idle H connections hold no in-flight data RX (S08) on real kernel.
// ---------------------------------------------------------------------------
void case_idle_no_data_op() {
    std::printf("[case 3] [real-T-H] idle connections hold no RX operation "
                "(S08)\n");
    policy::reset();
    policy::mode.store(policy::pass_through, std::memory_order_relaxed);

    constexpr int kIdle = 64;
    auto cfg = h_cfg("require_uring", 1, true, true);
    cfg.max_connections = 128;
    multi_reactor_server srv(cfg);
    std::atomic<int> handler_calls{0};
    srv.set_message_handler([&](uint64_t id, const uint8_t* p, size_t n) {
        msg_depth_guard g;
        handler_calls.fetch_add(1, std::memory_order_relaxed);
        (void)srv.send_to(id, p, n);
    });
    harness::expect(start_h(srv, "idle H"), "idle H start");

    std::vector<harness::peer> peers(kIdle);
    bool all_ok = true;
    for (int i = 0; i < kIdle; ++i) {
        if (!peers[i].connect(srv.port())) all_ok = false;
    }
    harness::expect(all_ok, "all 64 loopback clients connected");
    harness::expect(wait_until([&]() {
        return srv.connection_count() == kIdle &&
               srv.connection_ids().size() == static_cast<size_t>(kIdle);
    }, 3000), "all 64 connections admitted on H server");

    const uint64_t sub0 = srv.ring_status().business_rx_submitted;
    std::this_thread::sleep_for(std::chrono::milliseconds(300));
    const ring_status idle_st = srv.ring_status();
    harness::expect(sub0 == 0 && idle_st.business_rx_submitted == 0 &&
                        idle_st.business_rx_cqes == 0 &&
                        idle_st.business_tx_submitted == 0 &&
                        handler_calls.load() == 0,
                    "S08: 64 idle H conns made zero business RX/TX SQEs over "
                    "300ms", st_detail(idle_st));

    // One chosen connection becomes active while the other 63 stay idle.
    const std::string one_msg = "only-conn-0-active";
    harness::expect(static_cast<bool>(
                        peers[0].send(frame_type::DATA, one_msg.data(),
                                      one_msg.size())),
                    "single request sent on peer 0");
    harness::frame f;
    harness::expect(static_cast<bool>(peers[0].expect_frame(&f, 3000)) &&
                        std::string(f.payload.begin(), f.payload.end()) ==
                            one_msg,
                    "active peer 0 got H echo reply");
    harness::expect(wait_until([&]() {
        const ring_status st = srv.ring_status();
        return st.business_rx_cqes >= 1 && st.business_tx_cqes >= 1 &&
               st.business_rx_submitted == st.business_rx_cqes;
    }, 3000), "active peer used async RX and TX and returned to idle",
        st_detail(srv.ring_status()));

    const uint64_t sub_after = srv.ring_status().business_rx_submitted;
    std::this_thread::sleep_for(std::chrono::milliseconds(200));
    const ring_status quiet_st = srv.ring_status();
    harness::expect(sub_after >= 1 && sub_after <= 4 &&
                        quiet_st.business_rx_submitted == sub_after &&
                        handler_calls.load() == 1 &&
                        srv.connection_count() == kIdle,
                    "only active peer submitted RX; 63 idle peers stay quiet",
                    st_detail(quiet_st));

    for (auto& p : peers) p.close();
    expect_clean_stop(srv, "idle S08");
    policy::reset();
}

// ---------------------------------------------------------------------------
// 4. E / T / H-real / H-simulated_ok equivalence on identical causal profile.
// ---------------------------------------------------------------------------
struct eq_profile_result {
    bool ok = true;
    bool start_ok = false;
    std::string effective;
    bool ring_active = false;
    std::array<std::vector<uint8_t>, 4> streams;
    uint64_t frames_recv = 0;
    uint64_t frames_sent = 0;
    uint64_t bytes_recv = 0;
    uint64_t bytes_sent = 0;
    uint64_t bytes_dropped = 0;
    uint64_t aborted = 0;
    uint64_t eof_reads = 0;
    uint64_t rx_sub = 0;
    uint64_t rx_cqe = 0;
    uint64_t tx_sub = 0;
    uint64_t tx_cqe = 0;
    uint64_t unexpected = 0;
    int total_closes = 0;
    int per_conn_close_min = 0;
    bool close_on_stack = false;
};

eq_profile_result run_eq_profile(int mode_idx) {
    // 0 = E(epoll), 1 = T(real), 2 = H(real), 3 = H(simulated_ok).
    policy::reset();
    policy::mode.store(mode_idx == 3 ? policy::simulated_ok
                                     : policy::pass_through,
                       std::memory_order_relaxed);
    eq_profile_result r;
    {
        const char* pol = (mode_idx == 0) ? "epoll" : "require_uring";
        const bool io_rx = (mode_idx == 2 || mode_idx == 3);
        const bool io_tx = (mode_idx == 1 || mode_idx == 2 || mode_idx == 3);
        auto cfg = h_cfg(pol, 2, io_rx, io_tx);
        cfg.wbuf_capacity = 1024 * 1024;
        cfg.max_pending_bytes = cfg.wbuf_capacity;
        multi_reactor_server srv(cfg);
        close_record cr;
        std::array<std::atomic<uint64_t>, 4> ids{};
        for (auto& a : ids) a.store(0);

        srv.set_message_handler([&](uint64_t id, const uint8_t* p, size_t n) {
            msg_depth_guard g;
            if (n == 2 && p[0] == 0xEEu && p[1] < 4) {
                ids[p[1]].store(id);
                return;
            }
            (void)srv.send_to(id, p, n);
        });
        srv.set_close_handler(
            [&](uint64_t id, const std::string&, const char* reason) {
                cr.note(id, reason);
            });

        r.start_ok = srv.start();
        const ring_status st0 = srv.ring_status();
        r.effective = st0.effective;
        r.ring_active = st0.ring_active;
        const char* want_eff = (mode_idx == 0) ? "E"
                               : (mode_idx == 1 ? "T" : "H");
        r.ok = r.start_ok && st0.effective == want_eff &&
               st0.ring_active == (mode_idx != 0);
        if (r.start_ok) {
            // Deterministic per-connection request payloads.
            std::array<std::array<std::vector<uint8_t>, 20>, 4> reqs;
            std::array<std::array<std::vector<uint8_t>, 5>, 4> pushes;
            for (int c = 0; c < 4; ++c) {
                for (int j = 0; j < 20; ++j) {
                    const size_t len =
                        37 + static_cast<size_t>((c * 131 + j * 977) % 9000);
                    reqs[c][j] = make_payload(
                        len, static_cast<uint32_t>(1000 + c * 50 + j));
                }
                for (int k = 0; k < 5; ++k) {
                    pushes[c][k] = make_payload(
                        211 + static_cast<size_t>(k * 409),
                        static_cast<uint32_t>(5000 + c * 10 + k));
                }
            }

            std::array<harness::peer, 4> peers;
            bool conn_ok = true;
            for (int c = 0; c < 4; ++c) {
                if (!peers[c].connect(srv.port())) conn_ok = false;
                const uint8_t reg[2] = {0xEEu, static_cast<uint8_t>(c)};
                if (!peers[c].send(frame_type::DATA, reg, 2)) conn_ok = false;
            }
            r.ok = r.ok && conn_ok;
            r.ok = r.ok && wait_until([&]() {
                for (const auto& a : ids) {
                    if (a.load() == 0) return false;
                }
                return srv.connection_count() == 4;
            }, 3000);

            // Phase 1: client request bursts (with split and coalesced writes)
            // followed by exact echo verification per connection in order.
            for (int c = 0; c < 4 && r.ok; ++c) {
                for (int j = 0; j < 20; ++j) {
                    const auto wf = make_wire_frame(reqs[c][j]);
                    if (j < 2) {
                        const bool ok1 = static_cast<bool>(
                            peers[c].send_raw(wf.data(), 5));
                        if (j == 0) {
                            std::this_thread::sleep_for(
                                std::chrono::milliseconds(2));
                        }
                        const bool ok2 = static_cast<bool>(
                            peers[c].send_raw(wf.data() + 5, wf.size() - 5));
                        if (!ok1 || !ok2) r.ok = false;
                    } else if (j == 10) {
                        std::vector<uint8_t> co;
                        for (int k = 10; k < 13; ++k) {
                            const auto w = make_wire_frame(reqs[c][k]);
                            co.insert(co.end(), w.begin(), w.end());
                        }
                        if (!peers[c].send_raw(co.data(), co.size())) {
                            r.ok = false;
                        }
                        j = 12;
                        continue;
                    } else {
                        if (!peers[c].send(frame_type::DATA, reqs[c][j].data(),
                                           reqs[c][j].size())) {
                            r.ok = false;
                        }
                    }
                }
                bool seq_ok = true;
                for (int j = 0; j < 20; ++j) {
                    harness::frame f;
                    if (!peers[c].expect_frame(&f, 5000) ||
                        f.type != frame_type::DATA || f.payload != reqs[c][j]) {
                        seq_ok = false;
                    }
                    const auto w = wire_of(f.type, f.payload);
                    r.streams[c].insert(r.streams[c].end(), w.begin(), w.end());
                }
                r.ok = r.ok && seq_ok;
            }

            // Phase 2: cross-thread send_to with FIFO per-conn sequence, sent
            // from an external thread after phase 1 completed (barrier).
            std::atomic<int> push_bad{0};
            std::thread ext([&]() {
                for (int c = 0; c < 4; ++c) {
                    for (int k = 0; k < 5; ++k) {
                        const uint64_t cid = ids[c].load();
                        if (srv.send_to(cid, pushes[c][k].data(),
                                        pushes[c][k].size()) !=
                                send_result::ok) {
                            push_bad.fetch_add(1);
                        }
                    }
                }
            });
            ext.join();
            for (int c = 0; c < 4 && r.ok; ++c) {
                for (int k = 0; k < 5; ++k) {
                    harness::frame f;
                    if (!peers[c].expect_frame(&f, 5000) ||
                        f.type != frame_type::DATA ||
                        f.payload != pushes[c][k]) {
                        r.ok = false;
                    }
                    const auto w = wire_of(f.type, f.payload);
                    r.streams[c].insert(r.streams[c].end(), w.begin(), w.end());
                }
            }
            r.ok = r.ok && push_bad.load() == 0;

            // Phase 3: peer half-close after all requests; server drains and
            // FINs without truncating output, close callback once per conn.
            for (int c = 0; c < 4; ++c) {
                ::shutdown(peers[c].fd(), SHUT_WR);
                if (!peers[c].expect_close(harness::close_kind::fin, 4000)) {
                    r.ok = false;
                }
            }

            uint64_t exp_br = 0, exp_bs = 0;
            for (int c = 0; c < 4; ++c) {
                exp_br += industrial::FRAME_HEADER_SIZE + 2;
                for (const auto& pl : reqs[c]) {
                    const uint64_t w =
                        industrial::FRAME_HEADER_SIZE + pl.size();
                    exp_br += w;
                    exp_bs += w;
                }
                for (const auto& pl : pushes[c]) {
                    exp_bs += industrial::FRAME_HEADER_SIZE + pl.size();
                }
            }
            uint64_t min_closes = 0;
            bool all_close_once = wait_until([&]() {
                min_closes = 4;
                for (size_t c = 0; c < 4; ++c) {
                    min_closes = std::min<uint64_t>(
                        min_closes, static_cast<uint64_t>(
                            cr.count_for(ids[c].load())));
                }
                const auto& st = srv.stats();
                return min_closes == 1 && cr.count() == 4 &&
                       srv.connection_count() == 0 &&
                       st.frames_recv.load() == 84 &&
                       st.frames_sent.load() == 100 &&
                       st.bytes_recv.load() == exp_br &&
                       st.bytes_sent.load() == exp_bs &&
                       st.eof_reads.load() == 4;
            }, 4000);
            (void)all_close_once;

            const auto& st = srv.stats();
            const ring_status rs = srv.ring_status();
            r.frames_recv = st.frames_recv.load();
            r.frames_sent = st.frames_sent.load();
            r.bytes_recv = st.bytes_recv.load();
            r.bytes_sent = st.bytes_sent.load();
            r.bytes_dropped = st.bytes_dropped.load();
            r.aborted = st.aborted.load();
            r.eof_reads = st.eof_reads.load();
            r.rx_sub = rs.business_rx_submitted;
            r.rx_cqe = rs.business_rx_cqes;
            r.tx_sub = rs.business_tx_submitted;
            r.tx_cqe = rs.business_tx_cqes;
            r.unexpected = rs.unexpected_cqes;
            r.total_closes = cr.count();
            uint64_t mc = 100;
            for (size_t c = 0; c < 4; ++c) {
                mc = std::min<uint64_t>(
                    mc, static_cast<uint64_t>(cr.count_for(ids[c].load())));
            }
            r.per_conn_close_min =
                (cr.count() == 4) ? static_cast<int>(mc) : -1;
            r.close_on_stack = cr.saw_msg_stack();

            r.ok = r.ok && all_close_once &&
                   r.frames_recv == 84 && r.frames_sent == 100 &&
                   r.bytes_recv == exp_br && r.bytes_sent == exp_bs &&
                   r.bytes_dropped == 0 && r.aborted == 0 && r.eof_reads == 4 &&
                   r.per_conn_close_min == 1 && !r.close_on_stack;
            if (mode_idx == 0) {
                r.ok = r.ok && r.rx_sub == 0 && r.rx_cqe == 0 &&
                       r.tx_sub == 0 && r.tx_cqe == 0;
            } else if (mode_idx == 1) {
                r.ok = r.ok && r.rx_sub == 0 && r.rx_cqe == 0 && r.tx_cqe > 0;
            } else {
                r.ok = r.ok && r.rx_cqe > 0 && r.tx_cqe > 0 &&
                       r.unexpected == 0;
            }
            for (auto& p : peers) p.close();
            expect_clean_stop(srv, "equivalence profile");
        } else {
            srv.stop();
        }
    }
    policy::reset();
    return r;
}

void case_eth_equivalence() {
    std::printf("[case 4] E / T / H-real / H-sim[simulated_ok] equivalence "
                "(S02, S03, S05)\n");
    const eq_profile_result e = run_eq_profile(0);
    const eq_profile_result t = run_eq_profile(1);
    const eq_profile_result h_real = run_eq_profile(2);
    const eq_profile_result h_sim = run_eq_profile(3);

    harness::expect(e.ok,
                    "E profile exact workload, stats and close callbacks");
    harness::expect(t.ok,
                    "T profile exact workload, stats and close callbacks");
    harness::expect(h_real.ok,
                    "H-real profile exact workload, stats and callbacks");
    harness::expect(h_sim.ok,
                    "H-simulated_ok profile exact workload and callbacks");
    harness::expect(e.effective == "E" && t.effective == "T" &&
                        h_real.effective == "H" && h_sim.effective == "H",
                    "modes reached expected E/T/H/H backends");
    harness::expect(e.streams == t.streams &&
                        e.streams == h_real.streams &&
                        e.streams == h_sim.streams,
                    "client-observed per-connection byte streams identical "
                    "across E, T, H-real and H-simulated_ok");
    harness::expect(e.frames_recv == h_real.frames_recv &&
                        e.frames_sent == h_real.frames_sent &&
                        e.bytes_recv == h_real.bytes_recv &&
                        e.bytes_sent == h_real.bytes_sent &&
                        e.bytes_dropped == h_real.bytes_dropped &&
                        e.aborted == h_real.aborted &&
                        e.eof_reads == h_real.eof_reads,
                    "E and H-real server counters identical");
}

// ---------------------------------------------------------------------------
// 5. Real-kernel S04 prompt write, re-entrant and cross-thread send_to (S02).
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

void case_cross_thread_and_reentrant_h() {
    std::printf("[case 5] [real-T-H] S04 prompt write + re-entrant + "
                "cross-thread send_to\n");
    policy::reset();
    policy::mode.store(policy::pass_through, std::memory_order_relaxed);

    constexpr int kConns = 6;
    constexpr int kThreads = 4;
    constexpr int kPerThread = 30;
    constexpr int kReqs = 20;
    constexpr int kExpectedPerConn = kThreads * kPerThread + kReqs * 2;

    auto cfg = h_cfg("require_uring", 4, true, true);
    multi_reactor_server srv(cfg);
    std::array<std::atomic<uint64_t>, kConns> conn_ids{};
    for (auto& a : conn_ids) a.store(0);

    srv.set_message_handler([&](uint64_t id, const uint8_t* p, size_t n) {
        msg_depth_guard scope;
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
    harness::expect(start_h(srv, "cross-thread H"), "cross-thread H start");
    harness::expect(srv.ring_status().live_rings == 4,
                    "H server runs 4 live rings", st_detail(srv.ring_status()));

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
    }), "all 6 conn_ids learned via H RX");

    // S04 prompt first write: a single request on an idle H conn is answered
    // without any further client traffic or extra epoll nudges.
    const auto t_start = std::chrono::steady_clock::now();
    const auto probe = make_tag(2, 0xFFu, 0, 999);
    harness::expect(static_cast<bool>(
                        peers[0].send(frame_type::DATA, probe.data(),
                                      probe.size())),
                    "S04 probe request sent");
    bool probe_ok = true;
    for (uint32_t k = 0; k < 2; ++k) {
        harness::frame f;
        uint8_t kind = 0, src = 0, cc = 0;
        uint32_t seq = 0;
        if (!peers[0].expect_frame(&f, 1000) ||
            !parse_tag(f.payload, &kind, &src, &cc, &seq) || cc != 0 ||
            seq != 2 * 999 + k) {
            probe_ok = false;
        }
    }
    const auto t_end = std::chrono::steady_clock::now();
    const int64_t probe_ms =
        std::chrono::duration_cast<std::chrono::milliseconds>(t_end - t_start)
            .count();
    harness::expect(probe_ok && probe_ms < 500,
                    "S04 prompt handler reply without extra client writes",
                    "rtt_ms=" + std::to_string(probe_ms));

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
                    "all cross-thread and handler send_to accepted");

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
                tag_err = "cross-conn mixup got " + std::to_string(cc);
                break;
            }
            if (kind == 1 && src < kThreads && seq < kPerThread) {
                const int lane = src;
                const int key = lane * kPerThread + static_cast<int>(seq);
                if (static_cast<int>(seq) != next_seq[lane] || seen[key]) {
                    tags_ok = false;
                    tag_err = "thread FIFO/dup violation";
                    break;
                }
                seen[key] = true;
                next_seq[lane]++;
            } else if (kind == 2 && src == 0 && seq < 2 * kReqs) {
                const int key = kThreads * kPerThread + static_cast<int>(seq);
                if (static_cast<int>(seq) != next_seq[kThreads] || seen[key]) {
                    tags_ok = false;
                    tag_err = "handler order/dup violation";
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
    harness::expect(tags_ok, "S02 per-conn FIFO, no mixup/dup/loss on H",
                    tag_err);
    harness::expect(wait_until([&]() {
        const auto& st = srv.stats();
        const ring_status rs = srv.ring_status();
        return st.frames_sent.load() ==
                   static_cast<uint64_t>(kConns * kExpectedPerConn + 2) &&
               rs.business_rx_cqes > 0 && rs.business_tx_cqes > 0 &&
               rs.unexpected_cqes == 0;
    }, 3000) && srv.stats().bytes_dropped.load() == 0,
                    "H business RX/TX counters positive and frames_sent exact");
    for (auto& p : peers) p.close();
    expect_clean_stop(srv, "cross-thread H");
    policy::reset();
}

// ---------------------------------------------------------------------------
// 6. Simulated V04 pause/resume, I5 pause gates and PONG reservation.
// ---------------------------------------------------------------------------
void case_backpressure_and_pong_sim() {
    std::printf("[case 6] [simulated_ok] V04 backpressure pause/resume, I5 and "
                "PONG\n");
    policy::reset();
    policy::mode.store(policy::simulated_ok, std::memory_order_relaxed);

    auto cfg = h_cfg("require_uring", 1, true, true);
    cfg.wbuf_capacity = 512 * 1024;
    cfg.max_pending_bytes = 256 * 1024;
    cfg.read_high_watermark_bytes = 16 * 1024;
    cfg.read_low_watermark_bytes = 4 * 1024;
    cfg.write_budget_bytes = 64 * 1024;
    multi_reactor_server srv(cfg);
    std::atomic<int> handler_calls{0};
    srv.set_message_handler([&](uint64_t id, const uint8_t* p, size_t n) {
        msg_depth_guard g;
        handler_calls.fetch_add(1, std::memory_order_relaxed);
        (void)srv.send_to(id, p, n);
    });
    harness::expect(start_h(srv, "V04 H simulated"), "V04 simulated H start");

    constexpr int kN = 160;  // 160 * 1032 B = 165 KiB wire (> high mark 16 KiB)
    const size_t kPayload = 1024;
    const uint64_t wire_one = industrial::FRAME_HEADER_SIZE + kPayload;
    const uint64_t wire_total = static_cast<uint64_t>(kN) * wire_one;

    harness::peer peer;
    harness::expect(static_cast<bool>(peer.connect(srv.port())),
                    "V04 peer connected");
    harness::expect(single_conn_id(srv) != 0, "V04 cid obtained");

    // Hold async TX so wbuf/pending_bytes rises above the 16 KiB high mark
    // while H RX reads and parses client frames. TX completes via mock release.
    policy::set_business_tx_hold(true);
    std::atomic<bool> send_ok{true};
    std::thread sender([&]() {
        for (int i = 0; i < kN; ++i) {
            const auto pl = make_payload(kPayload, static_cast<uint32_t>(i));
            if (!peer.send(frame_type::DATA, pl.data(), pl.size())) {
                send_ok.store(false);
                break;
            }
        }
    });

    harness::expect(wait_until([&]() {
        return srv.stats().read_pauses.load() >= 1;
    }, 3000), "V04 read_pauses engaged on held TX backlog crossing high mark",
        "read_pauses=" + std::to_string(srv.stats().read_pauses.load()));

    // Let batched stats publication catch up with the pause boundary before
    // measuring the quiet window.
    std::this_thread::sleep_for(std::chrono::milliseconds(30));
    const uint64_t fr_base = srv.stats().frames_recv.load();
    const uint64_t sub_base = srv.ring_status().business_rx_submitted;
    harness::expect(fr_base > 0 && fr_base < kN &&
                        handler_calls.load() == static_cast<int>(fr_base),
                    "pause happened mid-stream at a frame boundary (S03, I5)",
                    "frames_recv_at_pause=" + std::to_string(fr_base));

    // Peer finishes flooding all 160 frames into kernel socket while server is
    // paused: no new RX SQE may be submitted and no further frame dispatched.
    sender.join();
    std::this_thread::sleep_for(std::chrono::milliseconds(150));
    const uint64_t fr_after = srv.stats().frames_recv.load();
    const uint64_t sub_after = srv.ring_status().business_rx_submitted;
    harness::expect(fr_after == fr_base && sub_after == sub_base &&
                        policy::business_rx_tokens(nullptr, 0) == 0 &&
                        handler_calls.load() == static_cast<int>(fr_base),
                    "I5: paused H conn froze frames_recv and RX SQEs over "
                    "150ms while peer flooded",
                    "fr " + std::to_string(fr_base) + "->" +
                        std::to_string(fr_after) + " sub " +
                        std::to_string(sub_base) + "->" +
                        std::to_string(sub_after));

    // Release held TX: TX completions drain wbuf below low watermark,
    // maybe_resume_read re-arms and buffered + kernel frames resume in order.
    policy::set_business_tx_hold(false);
    bool exact = true;
    for (int i = 0; i < kN; ++i) {
        const auto want = make_payload(kPayload, static_cast<uint32_t>(i));
        harness::frame f;
        if (!peer.expect_frame(&f, 8000) || f.type != frame_type::DATA ||
            f.payload != want) {
            exact = false;
            break;
        }
    }
    harness::expect(send_ok.load() && exact,
                    "V04 low-watermark resume delivered all 160 frames exact");
    harness::expect(wait_until([&]() {
        const auto& st = srv.stats();
        const ring_status rs = srv.ring_status();
        return st.bytes_recv.load() == wire_total &&
               st.bytes_sent.load() == wire_total &&
               st.frames_sent.load() == static_cast<uint64_t>(kN) &&
               st.frames_recv.load() == static_cast<uint64_t>(kN) &&
               rs.business_rx_cqes > 0 && rs.business_tx_cqes > 0;
    }, 3000) && srv.stats().bytes_dropped.load() == 0 &&
                        srv.stats().aborted.load() == 0 &&
                        srv.ring_status().unexpected_cqes == 0,
                    "V04 resume counters reconcile with zero drops");
    peer.close();
    expect_clean_stop(srv, "V04 simulated H");
    policy::reset();

    // PONG reservation on simulated H: normal PING reserves PONG capacity and
    // produces an exact 8-byte PONG frame counted in TX bytes and frames.
    policy::mode.store(policy::simulated_ok, std::memory_order_relaxed);
    auto cfg2 = h_cfg("require_uring", 1, true, true);
    multi_reactor_server srv2(cfg2);
    harness::expect(start_h(srv2, "sim PONG"), "sim PONG H start");
    harness::peer p2;
    harness::expect(static_cast<bool>(p2.connect(srv2.port())),
                    "sim PONG peer connected");
    const int kPings = 5;
    bool pong_ok = true;
    for (int i = 0; i < kPings; ++i) {
        if (!p2.send(frame_type::PING, nullptr, 0)) pong_ok = false;
        harness::frame f;
        if (!p2.expect_frame(&f, 2000) || f.type != frame_type::PONG ||
            !f.payload.empty()) {
            pong_ok = false;
        }
    }
    harness::expect(pong_ok, "simulated H PINGs all answered with clean PONGs");
    harness::expect(wait_until([&]() {
        const auto& st = srv2.stats();
        return st.frames_sent.load() == kPings &&
               st.bytes_sent.load() ==
                   kPings * industrial::FRAME_HEADER_SIZE;
    }, 2000) && srv2.stats().bytes_dropped.load() == 0 &&
                        srv2.ring_status().unexpected_cqes == 0,
                    "PONG reservation stats exact and no capacity drop");
    p2.close();
    expect_clean_stop(srv2, "sim PONG");
    policy::reset();
}

// ---------------------------------------------------------------------------
// 7. C-2 close budget snapshot, folded in-flight RX, repeated close, I8.
// ---------------------------------------------------------------------------
void case_c2_fold_budget_sim() {
    std::printf("[case 7] [simulated_ok] C-2 folded close budget and I8 "
                "in_round\n");
    policy::reset();
    policy::mode.store(policy::simulated_ok, std::memory_order_relaxed);
    {
        auto cfg = h_cfg("require_uring", 1, true, true);
        cfg.wbuf_capacity = 256 * 1024;
        cfg.max_pending_bytes = 128 * 1024;
        cfg.close_linger_ms = 3000;
        multi_reactor_server srv(cfg);
        close_record cr;
        std::atomic<int> handler_calls{0};
        srv.set_message_handler([&](uint64_t id, const uint8_t* p, size_t n) {
            msg_depth_guard g;
            handler_calls.fetch_add(1, std::memory_order_relaxed);
            (void)srv.send_to(id, p, n);
        });
        srv.set_close_handler(
            [&](uint64_t id, const std::string&, const char* reason) {
                cr.note(id, reason);
            });
        harness::expect(start_h(srv, "C-2 fold"), "C-2 simulated H start");

        harness::peer peer;
        harness::expect(static_cast<bool>(peer.connect(srv.port())),
                        "C-2 peer connected");
        const uint64_t cid = single_conn_id(srv);
        harness::expect(cid != 0, "C-2 cid obtained");

        // Frame A wire = 8 + 16 = 24 B. Frame B wire = 8 + 32 = 40 B.
        const auto pa = make_payload(16, 4242);
        const auto pb = make_payload(32, 4243);
        const auto wa = make_wire_frame(pa);
        const auto wb = make_wire_frame(pb);
        harness::expect(wa.size() == 24 && wb.size() == 40,
                        "C-2 test frame wire lengths are 24 and 40");

        // Step 1: put 16 B of A (partial frame) into committed rbuf via one
        // released held RX. No complete frame exists in those 16 B.
        policy::set_business_rx_hold(true);
        harness::expect(static_cast<bool>(peer.send_raw(wa.data(), 16)),
                        "C-2 sent first 16 B of frame A");
        uint64_t t1 = 0;
        size_t max_out = 0;
        harness::expect(wait_one_rx_token(&t1, 0, &max_out),
                        "C-2 first RX slot held with 16 B on socket");
        policy::queue_business_rx_result(16);
        harness::expect(policy::release_business_rx(1) == 1,
                        "C-2 released first held RX to read 16 B");
        harness::expect(wait_until([&]() {
            return srv.stats().bytes_recv.load() == 16 &&
                   srv.ring_status().business_rx_cqes >= 1 &&
                   srv.stats().frames_recv.load() == 0 &&
                   policy::business_rx_tokens(nullptr, 0) == 0;
        }, 3000), "C-2 rbuf holds 16 B unparsed and no RX left after first CQE",
            st_detail(srv.ring_status()));

        // Step 2: put 24 B more on socket (last 8 B of A + first 16 B of B).
        // Cold LT readiness submits RX slot #2, which mock holds -> we now
        // have rbuf committed == 16 B AND one in-flight RX slot on the conn.
        std::vector<uint8_t> next24(wa.begin() + 16, wa.end());
        next24.insert(next24.end(), wb.begin(), wb.begin() + 16);
        harness::expect(next24.size() == 24 &&
                            static_cast<bool>(
                                peer.send_raw(next24.data(), next24.size())),
                        "C-2 sent next 24 B onto socket");
        uint64_t t2 = 0;
        harness::expect(wait_one_rx_token(&t2, t1, &max_out) && t2 != t1,
                        "C-2 second RX slot held while 16 B in rbuf");
        const uint64_t sub_at_fold =
            srv.ring_status().business_rx_submitted;

        // Step 3: first close snapshots queued_before = 16 B (C-2 budget).
        // Case B folds ONLY the one in-flight RX (#2); fragment 1 parses 0
        // frames from the partial 16 B and returns with in_round == false.
        harness::expect(srv.close_connection(cid), "C-2 first close queued");
        (void)srv.close_connection(cid);
        (void)srv.close_connection(cid);
        (void)srv.close_connection(cid);

        // Extra bytes arriving DURING the fold must not become new budget.
        // Client sends a third frame C onto socket after close began.
        const auto pc = make_payload(16, 4244);
        const auto wc = make_wire_frame(pc);
        harness::expect(static_cast<bool>(
                            peer.send_raw(wc.data(), wc.size())),
                        "C-2 post-close client bytes sent to socket");

        // Cross-thread work still runs while fold awaits its CQE: if in_round
        // leaked across the CQE wait, state_guard/violation checks and the
        // watermark exemption would be corrupted. Also proves close did not
        // park (closing) prematurely over pending input.
        const std::string cross_msg = "cross-ok";
        std::atomic<bool> cross_ok{false};
        std::thread cross([&]() {
            cross_ok.store(srv.send_to(cid, cross_msg.data(),
                                       cross_msg.size()) == send_result::ok);
        });
        cross.join();
        harness::expect(cross_ok.load(),
                        "C-2 cross-thread send_to accepted during fold wait");
        harness::frame cf;
        harness::expect(static_cast<bool>(peer.expect_frame(&cf, 2000)) &&
                            cf.type == frame_type::DATA &&
                            std::string(cf.payload.begin(), cf.payload.end()) ==
                                cross_msg,
                        "C-2 cross-thread reply delivered while fold waits "
                        "(loop not blocked on CQE)");

        // Fold quiet window: repeated close never re-measured or submitted RX.
        std::this_thread::sleep_for(std::chrono::milliseconds(30));
        const uint64_t sub_q = srv.ring_status().business_rx_submitted;
        std::this_thread::sleep_for(std::chrono::milliseconds(150));
        const ring_status q_st = srv.ring_status();
        harness::expect(sub_q == sub_at_fold &&
                            q_st.business_rx_submitted == sub_at_fold &&
                            policy::business_rx_tokens(nullptr, 0) == 1 &&
                            srv.stats().bytes_recv.load() == 16 &&
                            srv.stats().frames_recv.load() == 0 &&
                            handler_calls.load() == 0 &&
                            cr.count_for(cid) == 0 && max_out == 1,
                        "C-2 I8 fold: repeated close issued 0 extra RX and "
                        "in_round does not span CQE wait",
                        st_detail(q_st));

        // Deliver the ONE folded RX with result 24 B (scripted cap so mock
        // recv() reads min(24, offered) = exactly 24 B even though 48 B are
        // now sitting in the kernel socket).
        // rbuf becomes 16 (old) + 24 (new) = 40 B = 24 B frame A + 16 B of B.
        // Fragment 2 serves frame A (1 frame, 24 B wire echo reply) and leaves
        // 16 B unparsed. drain_read_bytes = 24, so:
        //   dealt = queued_before(16) + drain_read_bytes(24) - rbuf_left(16)
        //         = 24,
        //   close_input_bytes = max(0, 16 - 24) = 0 (clamped non-negative!).
        // The leftover 16 B and the 24 B of C still on socket are NOT new
        // budget: close must park, flush owed replies and FIN cleanly.
        harness::expect(policy::inject_business_rx_cqe(t2, 24),
                        "C-2 injected folded RX result reading exactly 24 B");
        harness::frame af;
        harness::expect(static_cast<bool>(peer.expect_frame(&af, 3000)) &&
                            af.type == frame_type::DATA && af.payload == pa,
                        "C-2 client received exact frame A echo reply");
        harness::expect(static_cast<bool>(
                            peer.expect_close(harness::close_kind::fin, 3000)),
                        "C-2 close ends with orderly FIN (no RST, budget "
                        "leftover not served)");
        // While mock RX hold is still on, no further recv() can commit bytes
        // even if cold LT arms a follow-up lease. The leftover 16 B in rbuf
        // plus 24 B of C on socket must NOT be re-served as new close budget.
        const auto& cst = srv.stats();
        std::this_thread::sleep_for(std::chrono::milliseconds(150));
        harness::expect(
            cst.frames_recv.load() == 1 && cst.bytes_recv.load() == 40 &&
                handler_calls.load() == 1 && cst.aborted.load() == 0 &&
                cst.bytes_dropped.load() == 0,
            "C-2 clamped budget did not re-serve leftover (40 B, 1 frame)",
            "frames_recv=" + std::to_string(cst.frames_recv.load()) +
            " bytes_recv=" + std::to_string(cst.bytes_recv.load()));

        // Unhold mock RX so any follow-up lease can complete and observe EOF,
        // then close our end at once (avoid waiting for close_linger_ms).
        policy::set_business_rx_hold(false);
        peer.close();

        harness::expect(wait_until([&]() {
            return cr.count_for(cid) == 1 && srv.connection_count() == 0 &&
                   !cr.saw_msg_stack() &&
                   srv.stats().aborted.load() == 0 &&
                   srv.ring_status().unexpected_cqes == 0;
        }, 3000),
            "C-2 teardown after peer FIN: 1 close off handler stack, no abort",
            "closes=" + std::to_string(cr.count_for(cid)));
        expect_clean_stop(srv, "C-2 fold");
    }
    policy::reset();
}

// ---------------------------------------------------------------------------
// 8. Real-kernel V06 timeouts, peer FIN during TX drain and local close.
// ---------------------------------------------------------------------------
void case_timeouts_and_close_h() {
    std::printf("[case 8] [real-T-H] V06 timeouts, peer FIN and local close "
                "(S05, S06)\n");
    policy::reset();
    policy::mode.store(policy::pass_through, std::memory_order_relaxed);

    // (a)+(b) Idle timeout graceful FIN and partial-frame timeout abort while
    // an active H connection keeps serving throughout.
    {
        auto cfg = h_cfg("require_uring", 2, true, true);
        cfg.idle_timeout_ms = 600;
        cfg.frame_assembly_timeout_ms = 350;
        cfg.tick_ms = 20;
        cfg.close_linger_ms = 2000;
        multi_reactor_server srv(cfg);
        close_record cr;
        std::atomic<int> stall_reason{0};
        srv.set_message_handler([&](uint64_t id, const uint8_t* p, size_t n) {
            msg_depth_guard g;
            (void)srv.send_to(id, p, n);
        });
        srv.set_close_handler(
            [&](uint64_t id, const std::string&, const char* reason) {
                if (reason &&
                    std::strcmp(reason, "frame assembly timeout") == 0) {
                    stall_reason.fetch_add(1, std::memory_order_relaxed);
                }
                cr.note(id, reason);
            });
        harness::expect(start_h(srv, "V06 H"), "V06 H start");

        harness::peer idle_peer, stall_peer, active_peer;
        harness::expect(static_cast<bool>(idle_peer.connect(srv.port())) &&
                            static_cast<bool>(stall_peer.connect(srv.port())) &&
                            static_cast<bool>(active_peer.connect(srv.port())),
                        "V06 three H peers connected");

        // Warm idle peer once so it returns to cold LT idle with no RX slot.
        const std::string warm = "warm-h";
        harness::expect(static_cast<bool>(
                            idle_peer.send(frame_type::DATA, warm.data(),
                                           warm.size())),
                        "V06 warm frame sent");
        harness::frame wf;
        harness::expect(static_cast<bool>(idle_peer.expect_frame(&wf, 2000)) &&
                            std::string(wf.payload.begin(), wf.payload.end()) ==
                                warm,
                        "V06 warm H echo received");

        const auto full_pl = make_payload(200, 909);
        const auto full_wf = make_wire_frame(full_pl);
        const size_t part_n = industrial::FRAME_HEADER_SIZE + 20;
        harness::expect(static_cast<bool>(
                            stall_peer.send_raw(full_wf.data(), part_n)),
                        "V06 partial frame header+20B sent");

        std::atomic<bool> stop_hb{false};
        std::atomic<bool> active_ok{true};
        std::thread hb([&]() {
            int n = 0;
            while (!stop_hb.load()) {
                const std::string m = "hb-" + std::to_string(n++);
                harness::frame f;
                if (!active_peer.send(frame_type::DATA, m.data(), m.size()) ||
                    !active_peer.expect_frame(&f, 3000) ||
                    std::string(f.payload.begin(), f.payload.end()) != m) {
                    active_ok.store(false);
                }
                std::this_thread::sleep_for(std::chrono::milliseconds(25));
            }
        });

        const bool idle_fin = static_cast<bool>(
            idle_peer.expect_close(harness::close_kind::fin, 4000));
        const bool stall_rst = static_cast<bool>(
            stall_peer.expect_close(harness::close_kind::rst, 4000));
        stop_hb.store(true);
        hb.join();

        harness::expect(idle_fin, "V06 idle H connection gets graceful FIN");
        harness::expect(stall_rst, "V06 partial-frame H conn gets abort RST");
        harness::expect(active_ok.load() && active_peer.connected(),
                        "active H connection unaffected by sweep timeouts");
        idle_peer.close();
        harness::expect(wait_until([&]() {
            return srv.stats().idle_timeouts.load() >= 1 &&
                   srv.stats().frame_assembly_timeouts.load() >= 1 &&
                   cr.count() >= 2 && stall_reason.load() >= 1;
        }, 3000), "V06 idle/stall timeout counters and callbacks recorded");
        harness::expect(!cr.saw_msg_stack(), "V06 close callbacks off stack");
        stall_peer.close();
        active_peer.close();
        expect_clean_stop(srv, "V06 H");
    }
    policy::reset();
    policy::mode.store(policy::pass_through, std::memory_order_relaxed);

    // (c) Peer FIN (SHUT_WR) while large TX wbuf still draining (C3 / S05).
    {
        auto cfg = h_cfg("require_uring", 2, true, true);
        cfg.wbuf_capacity = 4 * 1024 * 1024;
        cfg.max_pending_bytes = cfg.wbuf_capacity;
        cfg.write_budget_bytes = 32 * 1024;
        multi_reactor_server srv(cfg);
        close_record cr;
        srv.set_message_handler([&](uint64_t id, const uint8_t*, size_t) {
            msg_depth_guard g;
            for (int k = 0; k < 40; ++k) {
                const auto pl = make_payload(16384,
                                             static_cast<uint32_t>(2000 + k));
                (void)srv.send_to(id, pl.data(), pl.size());
            }
        });
        srv.set_close_handler(
            [&](uint64_t id, const std::string&, const char* reason) {
                cr.note(id, reason);
            });
        harness::expect(start_h(srv, "peer FIN H"), "peer FIN H start");
        harness::peer peer;
        harness::expect(static_cast<bool>(peer.connect(srv.port())),
                        "peer FIN peer connected");
        harness::expect(static_cast<bool>(
                            peer.send(frame_type::DATA, "fin", 3)),
                        "peer FIN trigger sent");
        ::shutdown(peer.fd(), SHUT_WR);
        bool frames_ok = true;
        for (int k = 0; k < 40; ++k) {
            const auto want = make_payload(16384,
                                           static_cast<uint32_t>(2000 + k));
            harness::frame f;
            if (!peer.expect_frame(&f, 5000) || f.type != frame_type::DATA ||
                f.payload != want) {
                frames_ok = false;
            }
        }
        harness::expect(frames_ok,
                        "peer FIN while H TX draining received all 40 exact");
        harness::expect(static_cast<bool>(
                            peer.expect_close(harness::close_kind::fin, 3000)),
                        "peer FIN gets server FIN after full drain");
        harness::expect(wait_until([&]() {
            return srv.stats().eof_reads.load() == 1 && cr.count() == 1;
        }, 2000) && srv.stats().bytes_dropped.load() == 0 &&
                        srv.stats().aborted.load() == 0 &&
                        !cr.saw_msg_stack(),
                        "peer FIN eof_reads==1, close once, no drops");
        peer.close();
        expect_clean_stop(srv, "peer FIN H");
    }
    policy::reset();
    policy::mode.store(policy::pass_through, std::memory_order_relaxed);

    // (d) Local close_connection while peer floods PINGs after close: budget
    // bounds what is served, owed replies precede FIN, single close callback.
    {
        auto cfg = h_cfg("require_uring", 1, true, true);
        cfg.wbuf_capacity = 2 * 1024 * 1024;
        cfg.max_pending_bytes = cfg.wbuf_capacity;
        cfg.write_budget_bytes = 32 * 1024;
        multi_reactor_server srv(cfg);
        close_record cr;
        std::atomic<bool> queued{false};
        std::vector<std::vector<uint8_t>> big_expected;
        srv.set_message_handler([&](uint64_t id, const uint8_t* p, size_t n) {
            msg_depth_guard g;
            if (n == 2 && p[0] == 'g' && p[1] == 'o') {
                for (int k = 0; k < 12; ++k) {
                    const auto pl =
                        make_payload(8192 + k * 512,
                                     static_cast<uint32_t>(900 + k));
                    (void)srv.send_to(id, pl.data(), pl.size());
                }
                queued.store(true);
            }
        });
        srv.set_close_handler(
            [&](uint64_t id, const std::string&, const char* reason) {
                cr.note(id, reason);
            });
        for (int k = 0; k < 12; ++k) {
            big_expected.push_back(
                make_payload(8192 + k * 512,
                             static_cast<uint32_t>(900 + k)));
        }
        harness::expect(start_h(srv, "local close H"), "local close H start");
        harness::peer peer;
        harness::expect(static_cast<bool>(peer.connect(srv.port())),
                        "local close peer connected");
        harness::expect(static_cast<bool>(
                            peer.send(frame_type::DATA, "go", 2)),
                        "local close trigger sent");
        harness::expect(wait_until([&]() { return queued.load(); }),
                        "local close 12 replies queued");
        const uint64_t cid = single_conn_id(srv);
        harness::expect(cid != 0, "local close cid");
        (void)srv.close_connection(cid);
        (void)srv.close_connection(cid);
        std::vector<uint8_t> ping_burst;
        for (int i = 0; i < 5; ++i) {
            uint8_t ph[industrial::FRAME_HEADER_SIZE] = {};
            industrial::encode_frame_into(ph, frame_type::PING, nullptr, 0);
            ping_burst.insert(ping_burst.end(), ph, ph + sizeof(ph));
        }
        (void)peer.send_raw(ping_burst.data(), ping_burst.size());

        std::vector<uint8_t> raw;
        harness::close_kind end_kind = harness::close_kind::any;
        const bool rd_ok = static_cast<bool>(
            peer.read_to_end(&raw, &end_kind, 5000));
        size_t off = 0, fidx = 0;
        bool wire_ok = rd_ok;
        while (off < raw.size() && wire_ok) {
            if (raw.size() - off < industrial::FRAME_HEADER_SIZE) {
                wire_ok = false;
                break;
            }
            const uint8_t* h = raw.data() + off;
            const uint32_t len = (static_cast<uint32_t>(h[4]) << 24) |
                                 (static_cast<uint32_t>(h[5]) << 16) |
                                 (static_cast<uint32_t>(h[6]) << 8) |
                                 static_cast<uint32_t>(h[7]);
            const size_t fsz = industrial::FRAME_HEADER_SIZE + len;
            if (off + fsz > raw.size()) {
                wire_ok = false;
                break;
            }
            const uint16_t ftype = static_cast<uint16_t>(
                (static_cast<uint16_t>(h[2]) << 8) | h[3]);
            const size_t payload_off = off + industrial::FRAME_HEADER_SIZE;
            if (fidx < big_expected.size()) {
                if (ftype != static_cast<uint16_t>(frame_type::DATA) ||
                    len != big_expected[fidx].size() ||
                    !std::equal(raw.begin() + payload_off,
                                raw.begin() + off + fsz,
                                big_expected[fidx].begin())) {
                    wire_ok = false;
                }
            } else {
                // Only PONG replies to post-close PINGs may appear here.
                if (ftype != static_cast<uint16_t>(frame_type::PONG) ||
                    len != 0) {
                    wire_ok = false;
                }
            }
            off += fsz;
            ++fidx;
        }
        harness::expect(wire_ok && fidx >= big_expected.size() &&
                            end_kind == harness::close_kind::fin,
                        "local close delivered 12 owed replies then clean FIN",
                        "frames=" + std::to_string(fidx));
        // Let the server observe peer EOF immediately instead of lingering.
        peer.close();
        harness::expect(wait_until([&]() {
            return cr.count_for(cid) == 1 && srv.connection_count() == 0;
        }, 3000) && srv.stats().aborted.load() == 0 && !cr.saw_msg_stack(),
                        "local close callback once off stack, no abort");
        peer.close();
        expect_clean_stop(srv, "local close H");
    }
    policy::reset();
}

// ---------------------------------------------------------------------------
// 9. Real-kernel single worker failure isolation keeps H serving (S06).
// ---------------------------------------------------------------------------
void case_worker_failure_h() {
    std::printf("[case 9] [real-T-H] worker failure isolation on H (S06)\n");
    policy::reset();
    policy::mode.store(policy::pass_through, std::memory_order_relaxed);

    auto cfg = h_cfg("require_uring", 2, true, true);
    multi_reactor_server srv(cfg);
    srv.set_message_handler([&](uint64_t id, const uint8_t* p, size_t n) {
        msg_depth_guard g;
        (void)srv.send_to(id, p, n);
    });
    harness::expect(start_h(srv, "worker failure H"), "worker failure H start");

    const uint64_t fail0 = srv.stats().reactor_failures.load();
    industrial::test_access::fail_worker_once(srv);
    harness::expect(wait_until([&]() {
        const auto v = srv.reactor_stats();
        size_t dead = 0;
        for (const auto& rs : v) {
            if (rs.dead) ++dead;
        }
        return dead == 1 &&
               srv.stats().reactor_failures.load() == fail0 + 1 &&
               srv.is_running();
    }, 4000), "exactly one H reactor failed and server kept running");

    const uint64_t rx_base = srv.ring_status().business_rx_cqes;
    harness::peer survivor;
    harness::expect(static_cast<bool>(survivor.connect(srv.port())),
                    "new client connected to surviving H reactor");
    bool echo_ok = true;
    for (int i = 0; i < 12; ++i) {
        const std::string m = "surv-h-" + std::to_string(i);
        harness::frame f;
        if (!survivor.send(frame_type::DATA, m.data(), m.size()) ||
            !survivor.expect_frame(&f, 3000) || f.type != frame_type::DATA ||
            std::string(f.payload.begin(), f.payload.end()) != m) {
            echo_ok = false;
            break;
        }
    }
    harness::expect(echo_ok, "surviving reactor echoes 12/12 H round trips");
    harness::expect(wait_until([&]() {
        const ring_status st = srv.ring_status();
        return st.business_rx_cqes > rx_base && st.business_tx_cqes > 0 &&
               st.effective == "H";
    }, 3000), "surviving H traffic uses async RX CQEs and effective stays H",
        st_detail(srv.ring_status()));
    harness::expect(srv.ring_status().unexpected_cqes == 0,
                    "worker failure H run has zero unexpected CQEs");
    survivor.close();
    srv.stop();
    harness::expect(!srv.is_running(),
                    "stop() after worker failure completes cleanly",
                    st_detail(srv.ring_status()));
    policy::reset();
}

}  // namespace

int main() {
    std::printf("== ring_rx_accept ==\n");
    case_config_matrix();
    case_real_mixed_wrap_echo();
    case_idle_no_data_op();
    case_eth_equivalence();
    case_cross_thread_and_reentrant_h();
    case_backpressure_and_pong_sim();
    case_c2_fold_budget_sim();
    case_timeouts_and_close_h();
    case_worker_failure_h();
    release_all_holds();
    policy::reset();
    return harness::finish();
}
