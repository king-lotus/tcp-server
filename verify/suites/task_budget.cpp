// verify/suites/task_budget.cpp -- reactor task budget across loop iterations.
//
// process_pending() runs at most k_task_budget queued tasks per loop iteration
// and keeps the remainder active for the next iteration. These cases block the
// reactor in the open callback while building a backlog larger than one budget,
// then release it and assert that the backlog drains completely and in order,
// that a close queued behind the backlog still sends every reply before FIN,
// and that another connection's PING is answered while the backlog drains.
//
// Build (Linux only):
//   g++ -std=c++17 -Wall -Wextra -pthread -Iinclude -Iverify/support
//       verify/suites/task_budget.cpp -o task_budget

#include <atomic>
#include <chrono>
#include <cstdint>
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

uint32_t read_u32(const uint8_t* p) {
    return (static_cast<uint32_t>(p[0]) << 24) |
           (static_cast<uint32_t>(p[1]) << 16) |
           (static_cast<uint32_t>(p[2]) << 8) |
           static_cast<uint32_t>(p[3]);
}

// Payloads are the 4-byte big-endian index, so order is visible on the wire.
void store_index(uint32_t i, uint8_t out[4]) {
    out[0] = static_cast<uint8_t>((i >> 24) & 0xFF);
    out[1] = static_cast<uint8_t>((i >> 16) & 0xFF);
    out[2] = static_cast<uint8_t>((i >> 8) & 0xFF);
    out[3] = static_cast<uint8_t>(i & 0xFF);
}

server::config make_cfg() {
    server::config cfg;
    cfg.bind_addr = "127.0.0.1";
    cfg.num_reactors = 1;
    cfg.tick_ms = 5000;  // a missed poll would stall the PING case for 5s
    cfg.idle_timeout_ms = 60000;
    cfg.max_pending_bytes = 8u << 20;
    cfg.wbuf_capacity = 8u << 20;
    return cfg;
}

// Blocks the reactor inside the open callback until release is set, so the
// main thread can queue more than k_task_budget tasks before they are drained.
void block_until(std::atomic<bool>& release) {
    for (int i = 0; i < 20000 && !release.load(std::memory_order_acquire);
         ++i) {
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
}

}  // namespace

int main() {
    setvbuf(stdout, nullptr, _IONBF, 0);

    // ---- A: a backlog larger than one budget drains in order ---------------
    {
        std::printf("A. queued backlog larger than k_task_budget drains in order\n");
        constexpr uint32_t k_frames = 1000;  // > 64
        std::atomic<uint64_t> conn_id{0};
        std::atomic<bool> opened{false};
        std::atomic<bool> release{false};
        harness::fixture srv(
            make_cfg(), {}, {},
            [&](uint64_t id, const std::string&, bool up) {
                if (!up) return;
                conn_id.store(id, std::memory_order_release);
                opened.store(true, std::memory_order_release);
                block_until(release);
            });
        harness::expect(srv.started(), "start() ok");
        harness::peer peer;
        harness::expect(static_cast<bool>(peer.connect(srv.port())),
                        "client connected");
        harness::expect(wait_for(2000, [&] {
            return opened.load(std::memory_order_acquire);
        }), "connection registered");
        const uint64_t id = conn_id.load(std::memory_order_acquire);
        const uint64_t drops0 = srv.stats().queue_drops.load();
        uint32_t accepted = 0;
        for (uint32_t i = 0; i < k_frames; ++i) {
            uint8_t payload[4];
            store_index(i, payload);
            if (srv.server().send_to(id, payload, sizeof payload) ==
                send_result::ok)
                ++accepted;
        }
        harness::expect(accepted == k_frames, "all queued sends were accepted");
        harness::expect(wait_for(2000, [&] {
            return srv.stats().pending_tasks_depth.load() > 64;
        }), "backlog larger than one budget is queued");
        release.store(true, std::memory_order_release);
        uint32_t got = 0;
        bool ordered = true;
        for (uint32_t i = 0; i < k_frames; ++i) {
            harness::frame f;
            if (!peer.expect_frame(&f, 3000)) {
                harness::expect(false, "expect_frame timed out");
                break;
            }
            if (f.payload.size() != 4 ||
                read_u32(f.payload.data()) != i)
                ordered = false;
            ++got;
        }
        harness::expect(got == k_frames, "every queued frame arrived");
        harness::expect(ordered, "frames arrived in submission order");
        harness::expect(srv.stats().queue_drops.load() == drops0,
                        "no queue drops");
        harness::expect(wait_for(2000, [&] {
            return srv.stats().pending_tasks_depth.load() == 0;
        }), "task depth returned to zero");
        srv.stop();
        peer.close();
    }

    // ---- B: replies queued before close still precede FIN -------------------
    {
        std::printf("B. close behind a large backlog keeps every reply before FIN\n");
        constexpr uint32_t k_frames = 500;  // > 64
        std::atomic<uint64_t> conn_id{0};
        std::atomic<bool> opened{false};
        std::atomic<bool> release{false};
        harness::fixture srv(
            make_cfg(), {}, {},
            [&](uint64_t id, const std::string&, bool up) {
                if (!up) return;
                conn_id.store(id, std::memory_order_release);
                opened.store(true, std::memory_order_release);
                block_until(release);
            });
        harness::expect(srv.started(), "start() ok");
        harness::peer peer;
        harness::expect(static_cast<bool>(peer.connect(srv.port())),
                        "client connected");
        harness::expect(wait_for(2000, [&] {
            return opened.load(std::memory_order_acquire);
        }), "connection registered");
        const uint64_t id = conn_id.load(std::memory_order_acquire);
        uint32_t accepted = 0;
        for (uint32_t i = 0; i < k_frames; ++i) {
            uint8_t payload[4];
            store_index(i, payload);
            if (srv.server().send_to(id, payload, sizeof payload) ==
                send_result::ok)
                ++accepted;
        }
        harness::expect(accepted == k_frames, "all queued sends were accepted");
        harness::expect(srv.server().close_connection(id),
                        "close_connection accepted");
        harness::expect(wait_for(2000, [&] {
            return srv.stats().pending_tasks_depth.load() > 64;
        }), "backlog plus close larger than one budget is queued");
        release.store(true, std::memory_order_release);
        std::vector<uint8_t> bytes;
        harness::close_kind end = harness::close_kind::any;
        const harness::status r = peer.read_to_end(&bytes, &end, 4000);
        harness::expect(static_cast<bool>(r), "peer read to end", r.why);
        harness::expect(end == harness::close_kind::fin,
                        "connection ended with FIN");
        size_t off = 0;
        uint32_t frames = 0;
        bool ordered = true;
        while (off + tcp_server::FRAME_HEADER_SIZE <= bytes.size()) {
            const uint32_t len = read_u32(&bytes[off + 4]);
            if (off + tcp_server::FRAME_HEADER_SIZE + len > bytes.size())
                break;
            if (len != 4 ||
                read_u32(&bytes[off + tcp_server::FRAME_HEADER_SIZE]) != frames)
                ordered = false;
            off += tcp_server::FRAME_HEADER_SIZE + len;
            ++frames;
        }
        harness::expect(frames == k_frames,
                        "all replies arrived before FIN",
                        "got " + std::to_string(frames));
        harness::expect(ordered, "reply order preserved before FIN");
        harness::expect(off == bytes.size(), "no trailing partial bytes");
        srv.stop();
        peer.close();
    }

    // ---- C: a large backlog does not block another connection's I/O ---------
    {
        std::printf("C. backlog does not delay I/O on another connection\n");
        constexpr uint32_t k_frames = 2000;  // > 64
        std::atomic<uint64_t> conn_id{0};
        std::atomic<bool> opened{false};
        std::atomic<bool> release{false};
        harness::fixture srv(
            make_cfg(), {}, {},
            [&](uint64_t id, const std::string&, bool up) {
                if (!up) return;
                conn_id.store(id, std::memory_order_release);
                opened.store(true, std::memory_order_release);
                block_until(release);
            });
        harness::expect(srv.started(), "start() ok");
        harness::peer peer_a;
        harness::expect(static_cast<bool>(peer_a.connect(srv.port())),
                        "client A connected");
        harness::expect(wait_for(2000, [&] {
            return opened.load(std::memory_order_acquire);
        }), "connection A registered");
        const uint64_t id = conn_id.load(std::memory_order_acquire);
        for (uint32_t i = 0; i < k_frames; ++i) {
            uint8_t payload[4];
            store_index(i, payload);
            (void)srv.server().send_to(id, payload, sizeof payload);
        }
        harness::peer peer_b;
        harness::expect(static_cast<bool>(peer_b.connect(srv.port())),
                        "client B connected");
        harness::expect(static_cast<bool>(peer_b.send(frame_type::PING, nullptr, 0)),
                        "client B sent PING");
        harness::expect(wait_for(2000, [&] {
            return srv.stats().pending_tasks_depth.load() > 64;
        }), "backlog larger than one budget is queued");
        release.store(true, std::memory_order_release);
        harness::frame pong;
        const harness::status r = peer_b.expect_frame(&pong, 1500);
        harness::expect(static_cast<bool>(r),
                        "PING answered while backlog drains", r.why);
        harness::expect(pong.type == frame_type::PONG,
                        "answer is PONG");
        uint32_t got = 0;
        bool ordered = true;
        for (uint32_t i = 0; i < k_frames; ++i) {
            harness::frame f;
            if (!peer_a.expect_frame(&f, 3000)) {
                harness::expect(false, "backlog frame timed out");
                break;
            }
            if (f.payload.size() != 4 ||
                read_u32(f.payload.data()) != i)
                ordered = false;
            ++got;
        }
        harness::expect(got == k_frames, "backlog still drained completely");
        harness::expect(ordered, "backlog order preserved");
        srv.stop();
        peer_a.close();
        peer_b.close();
    }

    return harness::finish();
}
