// verify/suites/ring_tx_lifecycle.cpp -- G4 T-mode lifecycle, cancel, fd reuse.
//
// Covers V07/V08 (C-3 both arrival orders, cancel result matrix, SQ full and
// submit fault recovery, unknown/duplicate/stale tokens on a reused fd, stop()
// with in-flight TX and callback-triggered stop, unprovable target retirement
// quarantine in fork children, and real-kernel 4-reactor churn + fd budget).
//
// Build (single line):
//   g++ -std=c++17 -Wall -Wextra -Wpedantic -Wshadow -pthread
//       -Iinclude -Iverify/support -Itools -DTCP_SERVER_ENABLE_IO_URING=1
//       verify/suites/ring_tx_lifecycle.cpp -luring -o ring_tx_lifecycle

#define TCP_SERVER_SYSCALL_POLICY industrial::seam_policy
#include "syscall_seam_policy.h"  // NOLINT(build/include_subdir)
#include "test_ring_policy.h"  // NOLINT(build/include_subdir)
#include "harness.h"  // NOLINT(build/include_subdir)
#include <dirent.h>  // NOLINT(build/include_order)
#include <fcntl.h>  // NOLINT(build/include_order)
#include <signal.h>  // NOLINT(build/include_order)
#include <sys/socket.h>  // NOLINT(build/include_order)
#include <sys/wait.h>  // NOLINT(build/include_order)
#include <unistd.h>  // NOLINT(build/include_order)
#include <algorithm>  // NOLINT(build/include_order)
#include <atomic>  // NOLINT(build/include_order)
#include <cinttypes>  // NOLINT(build/include_order)
#include <chrono>  // NOLINT(build/include_order)
#include <cstdint>  // NOLINT(build/include_order)
#include <cstdio>  // NOLINT(build/include_order)
#include <cstdlib>  // NOLINT(build/include_order)
#include <cstring>  // NOLINT(build/include_order)
#include <functional>  // NOLINT(build/include_order)
#include <map>  // NOLINT(build/include_order)
#include <memory>  // NOLINT(build/include_order)
#include <mutex>  // NOLINT(build/include_order)
#include <string>  // NOLINT(build/include_order)
#include <thread>  // NOLINT(build/include_order)
#include <vector>  // NOLINT(build/include_order)

using industrial::multi_reactor_server;
using industrial::ring_status;
using industrial::seam_policy;
using test_ring::policy;

namespace {

constexpr const char* kReply12 = "0123456789ab";
constexpr size_t kReply12Len = 12;
constexpr size_t kWireReply12 = industrial::FRAME_HEADER_SIZE + kReply12Len;

thread_local int t_msg_depth = 0;

struct msg_depth_guard {
    msg_depth_guard() { ++t_msg_depth; }
    ~msg_depth_guard() { --t_msg_depth; }
};

struct close_record {
    mutable std::mutex mu;
    int calls = 0;
    bool on_msg_stack = false;
    uint64_t last_id = 0;
    std::string last_reason;
    std::map<uint64_t, int> by_id;

    void note(uint64_t id, const std::string& reason) {
        std::lock_guard<std::mutex> lk(mu);
        ++calls;
        ++by_id[id];
        if (t_msg_depth != 0) on_msg_stack = true;
        last_id = id;
        last_reason = reason;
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

    std::string last_close_reason() const {
        std::lock_guard<std::mutex> lk(mu);
        return last_reason;
    }
};

multi_reactor_server::config t_cfg(int reactors,
                                   const char* pol = "require_uring") {
    auto cfg = harness::quiet_config(reactors);
    cfg.bind_addr = "127.0.0.1";
    cfg.port = 0;
    cfg.tick_ms = 20;
    cfg.max_connections = 512;
    cfg.close_linger_ms = 5000;
    cfg.io_uring_policy = pol;
    cfg.io_uring_tx = true;
    cfg.io_uring_entries = 128;
    cfg.io_uring_precheck_timeout_ms = 2000;
    return cfg;
}

void set_sim_mode() noexcept {
    policy::reset();
    policy::mode.store(policy::simulated_ok, std::memory_order_relaxed);
}

void set_real_mode() noexcept {
    policy::reset();
    policy::mode.store(policy::pass_through, std::memory_order_relaxed);
}

std::string st_detail(const ring_status& st) {
    return "effective=" + st.effective + " reason=" + st.reason +
           " stage=" + st.stage + " active=" +
           std::to_string(st.ring_active ? 1 : 0) +
           " live_rings=" + std::to_string(st.live_rings) +
           " live_cq=" + std::to_string(st.live_cq_eventfds) +
           " opens=" + std::to_string(st.total_ring_opens) +
           " closes=" + std::to_string(st.total_ring_closes) +
           " unexpected=" + std::to_string(st.unexpected_cqes);
}

bool expect_t_started(multi_reactor_server& s, const std::string& label) {
    const bool started = s.start();
    const ring_status st = s.ring_status();
    harness::expect(started && st.effective == "T" && st.ring_active &&
                        st.reason == "precheck_ok" && st.stage == "none" &&
                        st.raw_errno == 0 && st.live_rings > 0 &&
                        st.business_tx_submitted == 0 &&
                        st.business_tx_cqes == 0 &&
                        st.business_cancel_submitted == 0 &&
                        st.business_cancel_cqes == 0,
                    (label + ": started in T with zero business TX/cancel")
                        .c_str(),
                    st_detail(st));
    return started;
}

void expect_clean_ring_stop(multi_reactor_server& s,
                            const std::string& label,
                            uint64_t want_unexpected = 0) {
    s.stop();
    const ring_status st = s.ring_status();
    harness::expect(!s.is_running() && st.live_rings == 0 &&
                        st.live_cq_eventfds == 0 && !st.ring_active &&
                        st.total_ring_opens == st.total_ring_closes &&
                        st.unexpected_cqes == want_unexpected,
                    (label + ": clean stop ring counters").c_str(),
                    st_detail(st));
}

template <typename Pred>
bool wait_until(Pred pred, int timeout_ms, int step_ms = 2) {
    const auto deadline = std::chrono::steady_clock::now() +
                          std::chrono::milliseconds(timeout_ms);
    while (std::chrono::steady_clock::now() < deadline) {
        if (pred()) return true;
        std::this_thread::sleep_for(std::chrono::milliseconds(step_ms));
    }
    return pred();
}

size_t count_fds() {
    DIR* d = ::opendir("/proc/self/fd");
    if (d == nullptr) return static_cast<size_t>(-1);
    size_t n = 0;
    struct dirent* de = nullptr;
    while ((de = ::readdir(d)) != nullptr) {
        if (std::strcmp(de->d_name, ".") == 0 ||
            std::strcmp(de->d_name, "..") == 0) {
            continue;
        }
        ++n;
    }
    ::closedir(d);
    return n;
}

size_t settled_fd_count(size_t target, int timeout_ms) {
    size_t n = count_fds();
    const auto deadline = std::chrono::steady_clock::now() +
                          std::chrono::milliseconds(timeout_ms);
    while (n != target && std::chrono::steady_clock::now() < deadline) {
        std::this_thread::sleep_for(std::chrono::milliseconds(5));
        n = count_fds();
    }
    return n;
}

uint16_t local_port_of(int fd) {
    if (fd < 0) return 0;
    struct sockaddr_in sa {};
    socklen_t len = sizeof(sa);
    if (::getsockname(fd, reinterpret_cast<struct sockaddr*>(&sa), &len) != 0)
        return 0;
    if (sa.sin_family != AF_INET) return 0;
    return ntohs(sa.sin_port);
}

// Finds the server-side accepted socket fd whose peer is client_fd, using
// only public socket metadata (no test hooks). Returns -1 when not found.
int find_server_fd(uint16_t server_port, uint16_t client_port) {
    DIR* d = ::opendir("/proc/self/fd");
    if (d == nullptr) return -1;
    const int dir_fd = ::dirfd(d);
    int found = -1;
    struct dirent* de = nullptr;
    while ((de = ::readdir(d)) != nullptr && found < 0) {
        if (std::strcmp(de->d_name, ".") == 0 ||
            std::strcmp(de->d_name, "..") == 0) {
            continue;
        }
        const int fd = static_cast<int>(std::strtol(de->d_name, nullptr, 10));
        if (fd < 0 || fd == dir_fd) continue;
        struct sockaddr_in sa {};
        struct sockaddr_in peer {};
        socklen_t slen = sizeof(sa);
        socklen_t plen = sizeof(peer);
        if (::getsockname(fd, reinterpret_cast<struct sockaddr*>(&sa),
                          &slen) != 0)
            continue;
        if (sa.sin_family != AF_INET ||
            ntohs(sa.sin_port) != server_port) {
            continue;
        }
        if (::getpeername(fd, reinterpret_cast<struct sockaddr*>(&peer),
                          &plen) != 0) {
            continue;
        }
        if (peer.sin_family == AF_INET &&
            ntohs(peer.sin_port) == client_port) {
            found = fd;
        }
    }
    ::closedir(d);
    return found;
}

int server_fd_for_peer(uint16_t server_port, int client_fd, int timeout_ms) {
    const uint16_t cport = local_port_of(client_fd);
    int fd = -1;
    wait_until([&]() {
        fd = find_server_fd(server_port, cport);
        return fd >= 0;
    }, timeout_ms);
    return fd;
}

bool server_fd_gone(uint16_t server_port, uint16_t client_port,
                    int timeout_ms) {
    return wait_until([&]() {
        return find_server_fd(server_port, client_port) < 0;
    }, timeout_ms);
}

// True when target_fd is listed as a tfd entry in any epoll instance's
// /proc/self/fdinfo. Distinguishes EPOLL_CTL_DEL detach from MOD events=0.
bool fd_in_epoll(int target_fd) {
    DIR* d = ::opendir("/proc/self/fd");
    if (d == nullptr) return true;  // fail closed on inspection error
    const int dir_fd = ::dirfd(d);
    bool found = false;
    struct dirent* de = nullptr;
    char path[64];
    while ((de = ::readdir(d)) != nullptr && !found) {
        if (std::strcmp(de->d_name, ".") == 0 ||
            std::strcmp(de->d_name, "..") == 0) {
            continue;
        }
        const int fd = static_cast<int>(
            std::strtol(de->d_name, nullptr, 10));
        if (fd < 0 || fd == dir_fd) continue;
        std::snprintf(path, sizeof(path), "/proc/self/fdinfo/%d", fd);
        FILE* f = std::fopen(path, "r");
        if (f == nullptr) continue;
        char line[256];
        while (std::fgets(line, sizeof(line), f) != nullptr) {
            int tfd = -1;
            unsigned ev = 0;
            if (std::sscanf(line, "tfd: %d events: %x", &tfd, &ev) == 2 &&
                tfd == target_fd) {
                found = true;
                break;
            }
        }
        std::fclose(f);
    }
    ::closedir(d);
    return found;
}

std::vector<uint8_t> wire_frame(const void* payload, size_t len) {
    std::vector<uint8_t> out(industrial::FRAME_HEADER_SIZE + len);
    industrial::encode_frame_into(out.data(), industrial::frame_type::DATA,
                                 payload, len);
    return out;
}

bool is_precheck_token(uint64_t u) {
    return u >= 0x50520000ULL && u <= 0x5053FFFFULL;
}

size_t outstanding_tokens(std::vector<uint64_t>* out) {
    uint64_t buf[256];
    const size_t n = policy::business_tx_tokens(buf, 256);
    out->assign(buf, buf + std::min<size_t>(n, 256));
    return out->size();
}

bool has_token(const std::vector<uint64_t>& v, uint64_t t) {
    for (uint64_t x : v) {
        if (x == t) return true;
    }
    return false;
}

size_t recv_available_now(int fd, std::vector<uint8_t>* into) {
    size_t total = 0;
    uint8_t tmp[2048];
    for (;;) {
        const ssize_t r = ::recv(fd, tmp, sizeof(tmp), MSG_DONTWAIT);
        if (r > 0) {
            if (into != nullptr)
                into->insert(into->end(), tmp, tmp + r);
            total += static_cast<size_t>(r);
            continue;
        }
        if (r < 0 && errno == EINTR) continue;
        break;
    }
    return total;
}

bool read_exact_now(int fd, size_t want, int timeout_ms,
                    std::vector<uint8_t>* out) {
    out->clear();
    const auto deadline = std::chrono::steady_clock::now() +
                          std::chrono::milliseconds(timeout_ms);
    while (out->size() < want &&
           std::chrono::steady_clock::now() < deadline) {
        const size_t before = out->size();
        recv_available_now(fd, out);
        if (out->size() == before)
            std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
    return out->size() == want;
}

bool send_bad_magic(harness::peer& p) {
    const uint8_t zeros[8] = {0, 0, 0, 0, 0, 0, 0, 0};
    return static_cast<bool>(p.send_raw(zeros, sizeof(zeros)));
}

// Attaches the fixed 12-byte reply handler (wire frame is exactly 20 B).
void attach_fixed_reply(multi_reactor_server& s,
                        std::atomic<uint64_t>* last_cid = nullptr) {
    s.set_message_handler([&s, last_cid](uint64_t id, const uint8_t*,
                                         size_t) {
        msg_depth_guard g;
        if (last_cid != nullptr)
            last_cid->store(id, std::memory_order_release);
        (void)s.send_to(id, kReply12, kReply12Len);
    });
}

int run_fork_child(const char* label, const std::function<int()>& fn) {
    std::fflush(nullptr);
    const pid_t pid = ::fork();
    if (pid == 0) {
        const int rc = fn();
        std::fflush(nullptr);
        ::_exit(rc);
    }
    int st = 0;
    bool done = false;
    if (pid > 0) {
        const auto deadline = std::chrono::steady_clock::now() +
                              std::chrono::milliseconds(15000);
        while (std::chrono::steady_clock::now() < deadline) {
            const pid_t w = ::waitpid(pid, &st, WNOHANG);
            if (w == pid) {
                done = true;
                break;
            }
            if (w < 0 && errno != EINTR) break;
            std::this_thread::sleep_for(std::chrono::milliseconds(10));
        }
        if (!done) {
            (void)::kill(pid, SIGKILL);
            while (::waitpid(pid, &st, 0) < 0 && errno == EINTR) {
            }
        }
    }
    const bool clean = done && WIFEXITED(st) && WEXITSTATUS(st) == 0;
    if (!clean) {
        std::printf("      child %s status=0x%x done=%d\n", label, st,
                    done ? 1 : 0);
        std::fflush(stdout);
    }
    harness::expect(clean, (std::string(label) + ": child exited 0").c_str());
    return clean ? 0 : -1;
}

// ---- 1. C-3 forward arrival order: cancel -EALREADY then late target +6 ----

void case_c3_cancel_first() {
    std::printf("case 1: C-3 cancel -EALREADY before late target +6\n");
    {
        set_sim_mode();
        auto cfg = t_cfg(1);
        cfg.write_budget_bytes = 20;
        multi_reactor_server s(cfg);
        attach_fixed_reply(s);
        close_record cr;
        s.set_close_handler([&cr](uint64_t id, const std::string&,
                                  const char* reason) {
            cr.note(id, reason != nullptr ? reason : "");
        });
        harness::expect(kWireReply12 == 20,
                        "c3-forward: 12 B payload + 8 B header = 20 B segment");
        if (!expect_t_started(s, "c3-forward")) return;

        policy::set_business_tx_hold(true);
        policy::queue_cancel_result(-EALREADY);

        harness::peer p;
        harness::expect(static_cast<bool>(p.connect(s.port())),
                        "c3-forward: client connected");
        harness::expect(static_cast<bool>(
                            p.send(industrial::frame_type::DATA, "go", 2)),
                        "c3-forward: request sent");

        std::vector<uint64_t> toks;
        harness::expect(wait_until([&]() {
                            return outstanding_tokens(&toks) == 1 &&
                                   s.ring_status().business_tx_submitted ==
                                       1;
                        }, 2000),
                        "c3-forward: one business TX target outstanding");
        if (toks.empty()) {
            s.stop();
            return;
        }
        const uint64_t t1 = toks[0];
        harness::expect(t1 != 0 &&
                            t1 != industrial::REACTOR_CQ_TAG &&
                            !is_precheck_token(t1),
                        "c3-forward: target token obeys I2 prefix rules");
        const uint64_t sub_before = s.ring_status().business_tx_submitted;

        // Abort while target is held: server enters retiring and cancels.
        harness::expect(send_bad_magic(p), "c3-forward: bad magic sent");
        harness::expect(wait_until(
                            [&]() {
                                return s.ring_status()
                                           .business_cancel_cqes >= 1;
                            },
                            2000),
                        "c3-forward: cancel -EALREADY control CQE settled");

        // Cancel CQE must NEVER finalize the target or drop wbuf by itself.
        std::vector<uint64_t> after_cancel;
        outstanding_tokens(&after_cancel);
        harness::expect(has_token(after_cancel, t1) &&
                            s.ring_status().business_tx_cqes == 0 &&
                            s.ring_status().business_cancel_cqes == 1 &&
                            s.stats().bytes_sent.load() == 0 &&
                            s.stats().bytes_dropped.load() == 0 &&
                            s.stats().closed.load() == 0 &&
                            cr.count() == 0,
                        "c3-forward: cancel CQE did not settle target");

        harness::expect(policy::inject_business_tx_cqe(t1, 6),
                        "c3-forward: late target +6 injected");
        harness::expect(!policy::inject_business_tx_cqe(t1, 6),
                        "c3-forward: second inject on finished target false");

        const bool settled = wait_until(
            [&]() {
                return cr.count() == 1 && s.connection_count() == 0 &&
                       s.stats().bytes_sent.load() == 6 &&
                       s.stats().bytes_dropped.load() == 14;
            },
            2000);
        const ring_status st = s.ring_status();
        harness::expect(settled, "c3-forward: retirement completed",
                        "sent=" +
                            std::to_string(s.stats().bytes_sent.load()) +
                            " dropped=" +
                            std::to_string(s.stats().bytes_dropped.load()) +
                            " closed=" +
                            std::to_string(s.stats().closed.load()));
        harness::expect(s.stats().bytes_sent.load() +
                                s.stats().bytes_dropped.load() ==
                            20,
                        "c3-forward: 20 B segment conservation 6+14=20");
        harness::expect(s.stats().frames_sent.load() == 0 &&
                            s.stats().aborted.load() == 1,
                        "c3-forward: partial frame not counted, abort");
        harness::expect(st.business_tx_cqes == 1 &&
                            st.business_cancel_cqes == 1 &&
                            st.business_cancel_submitted == 1 &&
                            st.business_tx_submitted == sub_before &&
                            st.unexpected_cqes == 0,
                        "c3-forward: business counters exact and no new TX",
                        "tx_sub=" +
                            std::to_string(st.business_tx_submitted) +
                            " tx_cqe=" + std::to_string(st.business_tx_cqes) +
                            " c_sub=" +
                            std::to_string(st.business_cancel_submitted) +
                            " c_cqe=" +
                            std::to_string(st.business_cancel_cqes));
        std::this_thread::sleep_for(std::chrono::milliseconds(50));
        harness::expect(cr.count() == 1 && !cr.saw_msg_stack() &&
                            cr.last_close_reason() == "bad magic" &&
                            s.ring_status().business_tx_submitted ==
                                sub_before,
                        "c3-forward: callback once, off handler stack, "
                        "reason preserved, no new TX after retire");

        p.close();
        expect_clean_ring_stop(s, "c3-forward");
    }
}

// ---- 2. C-3 reverse order + token held until cancel CQE + integer fd reuse --
//        + stale/duplicate old tokens must not touch live reused-fd conn.

void case_c3_target_first_fd_reuse() {
    std::printf("case 2: C-3 target +6 before cancel -EALREADY, fd reuse, "
                "stale/duplicate tokens\n");
    {
        set_sim_mode();
        auto cfg = t_cfg(1);
        cfg.write_budget_bytes = 20;
        multi_reactor_server s(cfg);
        attach_fixed_reply(s);
        close_record cr;
        s.set_close_handler([&cr](uint64_t id, const std::string&,
                                  const char* reason) {
            cr.note(id, reason != nullptr ? reason : "");
        });
        if (!expect_t_started(s, "c3-reverse")) return;

        policy::set_business_tx_hold(true);
        policy::set_business_cancel_hold(true);

        harness::peer p1;
        harness::expect(static_cast<bool>(p1.connect(s.port())),
                        "c3-reverse: p1 connected");
        const uint16_t p1_cport = local_port_of(p1.fd());
        const int srv_fd1 = server_fd_for_peer(s.port(), p1.fd(), 2000);
        harness::expect(srv_fd1 >= 0, "c3-reverse: found server fd of p1");

        harness::expect(static_cast<bool>(
                            p1.send(industrial::frame_type::DATA, "go", 2)),
                        "c3-reverse: p1 request sent");
        std::vector<uint64_t> toks;
        harness::expect(wait_until([&]() {
                            return outstanding_tokens(&toks) == 1;
                        }, 2000),
                        "c3-reverse: target outstanding");
        if (toks.empty()) {
            policy::set_business_cancel_hold(false);
            s.stop();
            return;
        }
        const uint64_t t1 = toks[0];
        // Capture conn 1's id only after its TX lease is outstanding: accept()
        // fd visibility in /proc/self/fd precedes reactor conns_ insertion, so
        // reading connection_ids() right after srv_fd1 lookup can race insert.
        const std::vector<uint64_t> ids1 = s.connection_ids();
        const uint64_t id1 =
            (ids1.size() == 1 && s.connection_count() == 1) ? ids1[0] : 0;
        harness::expect(id1 != 0, "c3-reverse: captured p1 conn id");

        harness::expect(send_bad_magic(p1), "c3-reverse: bad magic sent");
        harness::expect(wait_until(
                            [&]() {
                                return s.ring_status()
                                           .business_cancel_submitted >= 1;
                            },
                            2000),
                        "c3-reverse: cancel SQE issued for retiring target");

        // Target +6 arrives and is settled while the cancel CQE is held.
        harness::expect(policy::inject_business_tx_cqe(t1, 6),
                        "c3-reverse: target +6 injected while cancel held");
        const bool target_settled = wait_until(
            [&]() { return s.stats().bytes_sent.load() == 6; }, 2000);
        harness::expect(target_settled,
                        "c3-reverse: target +6 settled before cancel CQE");

        // Issued cancel CQE has not arrived: retirement and token/slot reuse
        // must NOT complete early, and fd/wbuf must stay alive.
        harness::expect(s.ring_status().business_cancel_cqes == 0 &&
                            s.ring_status().business_tx_cqes == 1 &&
                            s.ring_status().business_tx_submitted == 1 &&
                            cr.count() == 0 &&
                            s.stats().closed.load() == 0 &&
                            s.connection_count() == 1,
                        "c3-reverse: slot/token not released before cancel "
                        "CQE (old refs still open)");

        // No close/RST yet: the positive +6 bytes MUST be readable on wire.
        std::vector<uint8_t> got6;
        const bool read6 = read_exact_now(p1.fd(), 6, 1000, &got6);
        const std::vector<uint8_t> expected_wire =
            wire_frame(kReply12, kReply12Len);
        harness::expect(read6 &&
                            std::equal(got6.begin(), got6.end(),
                                       expected_wire.begin()),
                        "c3-reverse: client received exact first 6 wire bytes "
                        "before retire close");

        // Now deliver the queued -EALREADY cancel CQE.
        policy::queue_cancel_result(-EALREADY);
        harness::expect(wait_until(
                            [&]() {
                                (void)policy::release_business_cancel();
                                return s.ring_status()
                                           .business_cancel_cqes >= 1;
                            },
                            2000),
                        "c3-reverse: released cancel CQE -EALREADY settled");
        const bool done = wait_until(
            [&]() {
                return cr.count() == 1 && s.connection_count() == 0 &&
                       s.stats().bytes_sent.load() == 6 &&
                       s.stats().bytes_dropped.load() == 14;
            },
            2000);
        harness::expect(done, "c3-reverse: 6 sent / 14 dropped retirement");
        harness::expect(s.ring_status().business_tx_submitted == 1 &&
                            s.ring_status().business_cancel_submitted == 1 &&
                            s.ring_status().unexpected_cqes == 0 &&
                            !cr.saw_msg_stack() &&
                            cr.last_close_reason() == "bad magic",
                        "c3-reverse: conservation, no new TX, callback once "
                        "off handler stack");

        // Integer fd reuse on the SAME server instance.
        p1.close();
        harness::expect(server_fd_gone(s.port(), p1_cport, 2000),
                        "c3-reverse: p1 server socket fd released");
        harness::expect(id1 != 0 && cr.count_for(id1) == 1,
                        "c3-reverse: p1 close callback counted once by id",
                        "id1=" + std::to_string(id1) +
                            " closes_for_id1=" +
                            std::to_string(cr.count_for(id1)));
        harness::peer p2;
        int srv_fd2 = -1;
        for (int attempt = 0; attempt < 10 && srv_fd2 != srv_fd1; ++attempt) {
            p2.close();
            if (!p2.connect(s.port())) continue;
            const uint16_t cport = local_port_of(p2.fd());
            const int cand = server_fd_for_peer(s.port(), p2.fd(), 2000);
            if (cand == srv_fd1) {
                srv_fd2 = cand;
            } else {
                // Rejected candidate: fully drain server-side close before
                // the next attempt so no teardown/close callback from a
                // rejected candidate can race conn 2 assertions later.
                const uint64_t closed_before =
                    s.stats().closed.load(std::memory_order_relaxed);
                p2.close();
                (void)server_fd_gone(s.port(), cport, 1000);
                (void)wait_until(
                    [&]() {
                        return s.stats().closed.load(
                                   std::memory_order_relaxed) >
                                   closed_before &&
                               s.connection_count() == 0;
                    },
                    2000);
            }
        }
        harness::expect(srv_fd2 == srv_fd1 && srv_fd2 >= 0,
                        "c3-reverse: new connection reused old integer fd",
                        "old_fd=" + std::to_string(srv_fd1) +
                            " new_fd=" + std::to_string(srv_fd2));
        harness::expect(wait_until(
                            [&]() { return s.connection_count() == 1; },
                            2000),
                        "c3-reverse: reused-fd connection admitted");
        // Count closes per connection id so late deferred close callbacks
        // from rejected candidates can never alias conn 2's own close count.
        const std::vector<uint64_t> ids2 = s.connection_ids();
        const uint64_t id2 = ids2.empty() ? 0 : ids2[0];
        harness::expect(id2 != id1 &&
                            cr.count_for(id2) == 0 &&
                            s.stats().bytes_dropped.load() == 14,
                        "c3-reverse: conn 2 has its own id and clean baseline");

        // Put one NEW target on conn 2 (held) so we can watch stale tokens
        // against an active in-flight lease on the reused fd.
        harness::expect(static_cast<bool>(
                            p2.send(industrial::frame_type::DATA, "hi", 2)),
                        "c3-reverse: p2 request sent");
        std::vector<uint64_t> toks2;
        harness::expect(wait_until([&]() {
                            return outstanding_tokens(&toks2) == 1 &&
                                   toks2[0] != t1;
                        }, 2000),
                        "c3-reverse: conn 2 got a fresh distinct token");
        if (toks2.empty()) {
            policy::set_business_cancel_hold(false);
            s.stop();
            return;
        }
        const uint64_t t2 = toks2[0];
        harness::expect(t2 != t1,
                        "c3-reverse: generation advanced, token not reused");

        const uint64_t u0 = s.ring_status().unexpected_cqes;
        harness::expect(policy::inject_raw_cqe(t1, 4096),
                        "c3-reverse: inject_raw_cqe stale old target token");
        harness::expect(!policy::inject_business_tx_cqe(t1, 4096),
                        "c3-reverse: inject_business_tx_cqe rejects old token");
        harness::expect(wait_until(
                            [&]() {
                                return s.ring_status().unexpected_cqes ==
                                       u0 + 1;
                            },
                            2000),
                        "c3-reverse: stale raw token counted unexpected");
        std::this_thread::sleep_for(std::chrono::milliseconds(40));
        harness::expect(s.ring_status().unexpected_cqes == u0 + 1 &&
                            s.stats().bytes_sent.load() == 6 &&
                            s.stats().bytes_dropped.load() == 14 &&
                            cr.count_for(id2) == 0 &&
                            s.connection_count() == 1,
                        "c3-reverse: stale +4096 CQE never touched conn 2",
                        "bytes_sent=" +
                            std::to_string(s.stats().bytes_sent.load()) +
                            " dropped=" +
                            std::to_string(s.stats().bytes_dropped.load()) +
                            " conn2_closes=" +
                            std::to_string(cr.count_for(id2)));
        std::vector<uint8_t> early_p2;
        harness::expect(recv_available_now(p2.fd(), &early_p2) == 0,
                        "c3-reverse: stale token wrote 0 bytes to p2 socket");

        // Conn 2's own positive completion still works and delivers frame.
        harness::expect(policy::inject_business_tx_cqe(t2, 20),
                        "c3-reverse: inject conn 2 target +20");
        harness::frame f;
        harness::expect(static_cast<bool>(p2.expect_frame(&f, 2000)) &&
                            f.payload.size() == kReply12Len &&
                            std::memcmp(f.payload.data(), kReply12,
                                        kReply12Len) == 0,
                        "c3-reverse: conn 2 received its own 12 B reply");
        harness::expect(wait_until(
                            [&]() {
                                return s.stats().bytes_sent.load() == 26;
                            },
                            2000) &&
                            s.stats().bytes_dropped.load() == 14 &&
                            cr.count_for(id2) == 0,
                        "c3-reverse: conn 2 bytes accounted separately",
                        "bytes_sent=" +
                            std::to_string(s.stats().bytes_sent.load()) +
                            " conn2_closes=" +
                            std::to_string(cr.count_for(id2)));

        // Late duplicate CQE of already-completed token t2: anomaly count.
        harness::expect(policy::inject_raw_cqe(t2, 20),
                        "c3-reverse: injected duplicate of completed token");
        harness::expect(wait_until(
                            [&]() {
                                return s.ring_status().unexpected_cqes ==
                                       u0 + 2;
                            },
                            2000),
                        "c3-reverse: duplicate token counted unexpected");
        std::this_thread::sleep_for(std::chrono::milliseconds(30));
        policy::set_business_tx_hold(false);
        harness::expect(static_cast<bool>(
                            p2.send(industrial::frame_type::DATA, "ok", 2)),
                        "c3-reverse: p2 post-duplicate request sent");
        harness::frame f2;
        harness::expect(static_cast<bool>(p2.expect_frame(&f2, 2000)) &&
                            f2.payload.size() == kReply12Len &&
                            std::memcmp(f2.payload.data(), kReply12,
                                        kReply12Len) == 0,
                        "c3-reverse: reused-fd connection healthy after "
                        "stale and duplicate tokens");
        harness::expect(cr.count_for(id2) == 0 &&
                            s.connection_count() == 1 &&
                            s.ring_status().unexpected_cqes == u0 + 2,
                        "c3-reverse: no extra close and exact unexpected "
                        "CQE total",
                        "conn2_closes=" +
                            std::to_string(cr.count_for(id2)) +
                            " conns=" + std::to_string(s.connection_count()));

        policy::set_business_cancel_hold(false);
        p2.close();
        expect_clean_ring_stop(s, "c3-reverse", u0 + 2);
    }
}

// ---- 3. Cancel result matrix: 0, -ENOENT, -EALREADY orders & positive race --

struct cancel_matrix_spec {
    const char* name;
    int cancel_res;        // control CQE result for queue_cancel_result
    int target_res;        // target CQE res to inject (signed)
    bool target_first;     // true: target settles before cancel CQE released
    uint64_t want_sent;
    uint64_t want_dropped;
    uint64_t want_frames;
    bool check_wire_frame;  // before cancel release, expect full frame on wire
};

void run_cancel_matrix_one(const cancel_matrix_spec& m) {
    std::printf("  matrix sub-case: %s\n", m.name);
    {
        set_sim_mode();
        auto cfg = t_cfg(1);
        cfg.write_budget_bytes = 20;
        multi_reactor_server s(cfg);
        attach_fixed_reply(s);
        close_record cr;
        s.set_close_handler([&cr](uint64_t id, const std::string&,
                                  const char* reason) {
            cr.note(id, reason != nullptr ? reason : "");
        });
        if (!expect_t_started(s, m.name)) return;

        policy::set_business_tx_hold(true);
        policy::set_business_cancel_hold(true);

        harness::peer p;
        if (!p.connect(s.port())) {
            harness::expect(false, "matrix: peer connect failed");
            policy::set_business_cancel_hold(false);
            s.stop();
            return;
        }
        (void)p.send(industrial::frame_type::DATA, "go", 2);
        std::vector<uint64_t> toks;
        wait_until([&]() { return outstanding_tokens(&toks) == 1; }, 2000);
        if (toks.size() != 1) {
            harness::expect(false, "matrix: target not outstanding");
            policy::set_business_cancel_hold(false);
            s.stop();
            return;
        }
        const uint64_t t1 = toks[0];
        (void)send_bad_magic(p);
        wait_until([&]() {
            return s.ring_status().business_cancel_submitted >= 1;
        }, 2000);

        bool order_ok = true;
        if (m.target_first) {
            // Target settles while cancel CQE is held (keeps fd open).
            harness::expect(
                policy::inject_business_tx_cqe(t1, m.target_res),
                (std::string(m.name) + ": injected target first").c_str());
            // Poll all counters together: ring_status business_* counters and
            // server bytes_sent/cr are published at different loop points.
            const bool tx_settled_ok = wait_until(
                [&]() {
                    return s.ring_status().business_tx_cqes == 1 &&
                           s.ring_status().business_cancel_cqes == 0 &&
                           s.stats().bytes_sent.load() == m.want_sent &&
                           cr.count() == 0;
                },
                2000);
            const ring_status st_tx = s.ring_status();
            harness::expect(tx_settled_ok,
                            (std::string(m.name) +
                             ": target settled while cancel still pending")
                                .c_str(),
                            "tx_cqe=" +
                                std::to_string(st_tx.business_tx_cqes) +
                                " c_cqe=" +
                                std::to_string(st_tx.business_cancel_cqes) +
                                " sent=" +
                                std::to_string(s.stats().bytes_sent.load()) +
                                " closes=" + std::to_string(cr.count()));
            if (m.check_wire_frame) {
                harness::frame f;
                order_ok = static_cast<bool>(p.expect_frame(&f, 2000)) &&
                           f.payload.size() == kReply12Len &&
                           std::memcmp(f.payload.data(), kReply12,
                                       kReply12Len) == 0;
                harness::expect(order_ok,
                                (std::string(m.name) +
                                 ": full frame on wire during cancel race")
                                    .c_str());
            }
        }

        policy::queue_cancel_result(m.cancel_res);
        harness::expect(wait_until(
                            [&]() {
                                (void)policy::release_business_cancel();
                                return s.ring_status()
                                           .business_cancel_cqes >= 1;
                            },
                            2000),
                        (std::string(m.name) + ": cancel CQE settled")
                            .c_str());
        harness::expect(s.ring_status().business_cancel_cqes == 1 &&
                            s.ring_status().business_cancel_submitted == 1,
                        (std::string(m.name) + ": one cancel control CQE")
                            .c_str());

        if (!m.target_first) {
            // Cancel CQE settled first must never finish target by itself.
            harness::expect(s.ring_status().business_tx_cqes == 0 &&
                                cr.count() == 0 &&
                                s.stats().bytes_dropped.load() == 0 &&
                                s.connection_count() == 1,
                            (std::string(m.name) +
                             ": cancel CQE did not synthesize target result")
                                .c_str());
            harness::expect(policy::inject_business_tx_cqe(t1, m.target_res),
                            (std::string(m.name) +
                             ": injected target after cancel")
                                .c_str());
        }

        const bool done = wait_until(
            [&]() {
                return cr.count() == 1 && s.connection_count() == 0 &&
                       s.stats().bytes_sent.load() == m.want_sent &&
                       s.stats().bytes_dropped.load() == m.want_dropped;
            },
            2000);
        harness::expect(done,
                        (std::string(m.name) +
                         ": exact sent/dropped conservation")
                            .c_str(),
                        "sent=" +
                            std::to_string(s.stats().bytes_sent.load()) +
                            " dropped=" +
                            std::to_string(s.stats().bytes_dropped.load()));
        harness::expect(s.stats().bytes_sent.load() +
                                s.stats().bytes_dropped.load() ==
                            20,
                        (std::string(m.name) +
                         ": segment 20 B fully accounted")
                            .c_str());
        harness::expect(s.stats().frames_sent.load() == m.want_frames &&
                            s.ring_status().business_tx_cqes == 1 &&
                            s.ring_status().business_tx_submitted == 1 &&
                            s.ring_status().unexpected_cqes == 0 &&
                            cr.count() == 1 && !cr.saw_msg_stack() &&
                            s.is_running() &&
                            s.stats().reactor_failures.load() == 0,
                        (std::string(m.name) +
                         ": counters/callback/server health clean")
                            .c_str());

        std::vector<uint8_t> rest;
        harness::close_kind end = harness::close_kind::any;
        (void)p.read_to_end(&rest, &end, 2000);
        p.close();
        expect_clean_ring_stop(s, m.name);
    }
}

void case_cancel_matrix() {
    std::printf("case 3: cancel result matrix (0, -ENOENT, -EALREADY) and "
                "positive target racing cancel\n");
    const cancel_matrix_spec specs[] = {
        // Target +20 first (full frame on wire), then cancel -ENOENT miss.
        {"target+20 then cancel -ENOENT", -ENOENT, 20, true, 20, 0, 1, true},
        // Cancel 0 hit first, then target -ECANCELED (expected cancel, 0 err).
        {"cancel 0 then target -ECANCELED", 0, -ECANCELED, false, 0, 20, 0,
         false},
        // Cancel -ENOENT first (miss), then late target +20 positive.
        {"cancel -ENOENT then target +20", -ENOENT, 20, false, 20, 0, 1,
         false},
        // Cancel 0 hit first, yet target completes +8 positive (race).
        {"cancel 0 then target +8 race", 0, 8, false, 8, 12, 0, false},
        // Cancel -EALREADY first, then target -ECANCELED after abort race.
        {"cancel -EALREADY then target -ECANCELED", -EALREADY, -ECANCELED,
         false, 0, 20, 0, false},
    };
    for (const auto& m : specs) run_cancel_matrix_one(m);
}

// ---- 4. SQ full (`fail_get_sqe`) and short submit (`fail_submit_errno`) -----

void case_sq_full_and_submit_recovery() {
    std::printf("case 4: fail_get_sqe SQ-full deferral (no sync fallback, no "
                "busy spin) and submit retry recovery\n");
    {
        set_sim_mode();
        auto cfg = t_cfg(1);
        cfg.tick_ms = 10;
        cfg.write_budget_bytes = 2048;
        multi_reactor_server s(cfg);
        std::atomic<uint64_t> cid{0};
        s.set_conn_state_handler([&](uint64_t id, const std::string&,
                                     bool open) {
            if (open) cid.store(id, std::memory_order_release);
        });
        s.set_message_handler([](uint64_t, const uint8_t*, size_t) {});
        close_record cr;
        s.set_close_handler([&cr](uint64_t id, const std::string&,
                                  const char* reason) {
            cr.note(id, reason != nullptr ? reason : "");
        });
        if (!expect_t_started(s, "sq-full")) return;

        harness::peer p;
        harness::expect(static_cast<bool>(p.connect(s.port())),
                        "sq-full: client connected");
        harness::expect(wait_until([&]() {
                            return cid.load() != 0 &&
                                   s.connection_count() == 1;
                        }, 2000),
                        "sq-full: connection registered");

        // Build a known multi-frame expected wire stream of 7532 bytes.
        const std::vector<std::string> payloads1 = {
            std::string(1000, 'a'), std::string(2000, 'b'),
            std::string(3000, 'c'), std::string(1500, 'd')};
        std::vector<uint8_t> expected1;
        for (const auto& s1 : payloads1) {
            const auto w = wire_frame(s1.data(), s1.size());
            expected1.insert(expected1.end(), w.begin(), w.end());
        }

        policy::fail_get_sqe.store(true, std::memory_order_relaxed);
        const uint64_t g0 = policy::get_sqe_calls.load();
        bool all_ok = true;
        for (const auto& s1 : payloads1) {
            if (s.send_to(cid.load(), s1.data(), s1.size()) !=
                industrial::send_result::ok) {
                all_ok = false;
            }
        }
        harness::expect(all_ok, "sq-full: all 4 send_to accepted");
        harness::expect(wait_until(
                            [&]() {
                                return policy::get_sqe_calls.load() > g0;
                            },
                            2000),
                        "sq-full: owner attempted get_sqe and got nullptr");

        // Quiet 200ms observation window while fail_get_sqe stays true.
        const uint64_t ga = policy::get_sqe_calls.load();
        std::vector<uint8_t> during_bytes;
        uint64_t max_sub_during = 0;
        uint64_t max_sent_during = 0;
        for (int i = 0; i < 40; ++i) {
            const ring_status st = s.ring_status();
            max_sub_during = std::max(max_sub_during,
                                      st.business_tx_submitted);
            max_sent_during = std::max(max_sent_during,
                                       s.stats().bytes_sent.load());
            recv_available_now(p.fd(), &during_bytes);
            std::this_thread::sleep_for(std::chrono::milliseconds(5));
        }
        const uint64_t gb = policy::get_sqe_calls.load();
        harness::expect(max_sub_during == 0 && max_sent_during == 0 &&
                            during_bytes.empty() &&
                            s.stats().bytes_dropped.load() == 0,
                        "sq-full: zero business SQE prepared and zero sync "
                        "sendmsg fallback during SQ full");
        harness::expect(gb - ga < 500,
                        "sq-full: get_sqe retries bounded (no LT busy spin)",
                        "get_sqe delta over 200ms=" +
                            std::to_string(gb - ga));
        harness::expect(s.is_running() && cr.count() == 0,
                        "sq-full: connection alive and server running");

        // Release SQ capacity -> queued wbuf drains exactly once.
        policy::fail_get_sqe.store(false, std::memory_order_relaxed);
        std::vector<uint8_t> got;
        const bool drained1 = wait_until(
            [&]() {
                recv_available_now(p.fd(), &got);
                return got.size() >= expected1.size();
            },
            2000);
        harness::expect(drained1 && got == expected1,
                        "sq-full: recovery delivered exact bytes once",
                        "got=" + std::to_string(got.size()) +
                            " want=" + std::to_string(expected1.size()));
        harness::expect(wait_until(
                            [&]() {
                                return s.stats().bytes_sent.load() ==
                                       expected1.size();
                            },
                            1000) &&
                            s.stats().bytes_dropped.load() == 0 &&
                            cr.count() == 0,
                        "sq-full: bytes_sent matches wire, nothing dropped");

        // Short submit / submit() error once after start(): retry must not
        // drop or duplicate SQEs already sitting in the fake SQ.
        harness::expect(!policy::submit_fail_used.load(),
                        "sq-full: submit_fail_used clean before arming");
        policy::fail_submit_on_stage.store(policy::submit_sendmsg,
                                           std::memory_order_relaxed);
        policy::fail_submit_errno.store(EAGAIN, std::memory_order_relaxed);
        const std::vector<std::string> payloads2 = {
            std::string(1500, 'x'), std::string(2500, 'y')};
        std::vector<uint8_t> expected2 = expected1;
        for (const auto& s2 : payloads2) {
            const auto w = wire_frame(s2.data(), s2.size());
            expected2.insert(expected2.end(), w.begin(), w.end());
        }
        bool ok2 = true;
        for (const auto& s2 : payloads2) {
            if (s.send_to(cid.load(), s2.data(), s2.size()) !=
                industrial::send_result::ok) {
                ok2 = false;
            }
        }
        harness::expect(ok2, "short-submit: second batch send_to accepted");
        const std::vector<uint8_t> suffix2(
            expected2.begin() + static_cast<std::ptrdiff_t>(expected1.size()),
            expected2.end());
        std::vector<uint8_t> got2;
        const bool drained2 = wait_until(
            [&]() {
                recv_available_now(p.fd(), &got2);
                return got2.size() >= suffix2.size();
            },
            2000);
        harness::expect(drained2 && got2 == suffix2 &&
                            policy::submit_fail_used.load(),
                        "short-submit: submit error fired once and retry "
                        "delivered exact stream with no drop/dup",
                        "got=" + std::to_string(got2.size()) +
                            " want=" + std::to_string(suffix2.size()) +
                            " fail_used=" +
                            std::to_string(
                                policy::submit_fail_used.load() ? 1 : 0));
        std::this_thread::sleep_for(std::chrono::milliseconds(50));
        std::vector<uint8_t> extra;
        harness::expect(recv_available_now(p.fd(), &extra) == 0 &&
                            s.stats().bytes_sent.load() == expected2.size() &&
                            s.ring_status().unexpected_cqes == 0 &&
                            s.is_running(),
                        "short-submit: no trailing duplicate bytes or CQEs");

        policy::fail_submit_errno.store(0, std::memory_order_relaxed);
        p.close();
        expect_clean_ring_stop(s, "sq-full");
    }
}

// ---- 5. Unknown, foreign, and duplicate tokens via inject_raw_cqe -----------

void case_unknown_and_duplicate_tokens() {
    std::printf("case 5: unknown / foreign / duplicate tokens and empty "
                "eventfd wakeups never touch conns_\n");
    {
        set_sim_mode();
        auto cfg = t_cfg(1);
        multi_reactor_server s(cfg);
        s.set_message_handler([&s](uint64_t id, const uint8_t* p, size_t n) {
            s.send_to(id, p, n);
        });
        close_record cr;
        s.set_close_handler([&cr](uint64_t id, const std::string&,
                                  const char* reason) {
            cr.note(id, reason != nullptr ? reason : "");
        });
        if (!expect_t_started(s, "unknown-tokens")) return;

        harness::peer p;
        harness::expect(static_cast<bool>(p.connect(s.port())),
                        "unknown-tokens: client connected");
        harness::expect(static_cast<bool>(
                            p.send(industrial::frame_type::DATA, "base", 4)),
                        "unknown-tokens: baseline request sent");
        harness::frame base_f;
        harness::expect(static_cast<bool>(p.expect_frame(&base_f, 2000)) &&
                            std::string(base_f.payload.begin(),
                                        base_f.payload.end()) == "base",
                        "unknown-tokens: baseline echo ok");

        const uint64_t u0 = s.ring_status().unexpected_cqes;
        const uint64_t junk_tokens[] = {
            0x1000DEADBEEFULL,       // business prefix but no such slot/gen
            0x1001DEADBEEFULL,       // cancel prefix but no such cancel rec
            0x50520004ULL,           // pre-check send token outside pre-check
            0x123456789ABCDEF0ULL,   // arbitrary 64-bit value
            0ULL                     // zero token is never legal business
        };
        const int junk_res[] = {4096, 0, 0, -EPIPE, 1};
        bool pushed_all = true;
        for (size_t i = 0; i < sizeof(junk_tokens) / sizeof(junk_tokens[0]);
             ++i) {
            if (!policy::inject_raw_cqe(junk_tokens[i], junk_res[i]))
                pushed_all = false;
        }
        harness::expect(pushed_all,
                        "unknown-tokens: all inject_raw_cqe calls pushed");
        harness::expect(wait_until(
                            [&]() {
                                return s.ring_status().unexpected_cqes ==
                                       u0 + 5;
                            },
                            2000),
                        "unknown-tokens: unexpected_cqes counted all 5");
        harness::expect(!policy::inject_business_tx_cqe(
                            0x1000DEADBEEFULL, 10),
                        "unknown-tokens: inject_business_tx_cqe on unknown "
                        "token returns false");

        // Eventfd wakeups without CQEs must not be counted as CQEs.
        (void)policy::write_spurious_cq_wakeups();
        std::this_thread::sleep_for(std::chrono::milliseconds(40));
        harness::expect(s.ring_status().unexpected_cqes == u0 + 5,
                        "unknown-tokens: spurious eventfd writes add no CQE");

        harness::expect(s.is_running() && s.connection_count() == 1 &&
                            s.stats().closed.load() == 0 &&
                            s.stats().epipe_writes.load() == 0 &&
                            s.stats().bytes_dropped.load() == 0 &&
                            cr.count() == 0 &&
                            s.stats().reactor_failures.load() == 0,
                        "unknown-tokens: live conn and -EPIPE counter "
                        "untouched by unknown tokens");

        harness::expect(static_cast<bool>(
                            p.send(industrial::frame_type::DATA, "after", 5)),
                        "unknown-tokens: after-junk request sent");
        harness::frame after_f;
        harness::expect(static_cast<bool>(p.expect_frame(&after_f, 2000)) &&
                            std::string(after_f.payload.begin(),
                                        after_f.payload.end()) == "after",
                        "unknown-tokens: echo still healthy afterwards");
        harness::expect(wait_until(
                            [&]() {
                                const ring_status st = s.ring_status();
                                return st.business_tx_submitted > 0 &&
                                       st.business_tx_cqes ==
                                           st.business_tx_submitted &&
                                       st.unexpected_cqes == u0 + 5;
                            },
                            1000),
                        "unknown-tokens: business tx submitted == cqes on "
                        "clean echoes");

        p.close();
        expect_clean_ring_stop(s, "unknown-tokens", u0 + 5);
    }
}

// ---- 6. stop() with in-flight TX (V08) and callback-triggered stop ----------

void case_stop_simulated_hold_with_in_flight() {
    std::printf("  stop sub-case: simulated held TX targets drain via cancel "
                "in cleanup pump\n");
    {
        set_sim_mode();
        auto cfg = t_cfg(1);
        multi_reactor_server s(cfg);
        s.set_message_handler([&s](uint64_t id, const uint8_t* p, size_t n) {
            s.send_to(id, p, n);
        });
        close_record cr;
        s.set_close_handler([&cr](uint64_t id, const std::string&,
                                  const char* reason) {
            cr.note(id, reason != nullptr ? reason : "");
        });
        if (!expect_t_started(s, "sim-stop-hold")) return;

        policy::set_business_tx_hold(true);
        std::vector<harness::peer> peers(3);
        for (auto& p : peers) {
            harness::expect(static_cast<bool>(p.connect(s.port())),
                            "sim-stop-hold: peer connected");
            (void)p.send(industrial::frame_type::DATA, "payload", 7);
        }
        harness::expect(wait_until(
                            [&]() {
                                std::vector<uint64_t> t;
                                return outstanding_tokens(&t) == 3;
                            },
                            2000),
                        "sim-stop-hold: 3 business TX targets held in-flight");

        const auto t0 = std::chrono::steady_clock::now();
        s.stop();
        const int64_t ms = std::chrono::duration_cast<
            std::chrono::milliseconds>(std::chrono::steady_clock::now() -
                                       t0).count();
        harness::expect(ms < 3000, "sim-stop-hold: stop() completed < 3s",
                        "elapsed_ms=" + std::to_string(ms));
        const ring_status st = s.ring_status();
        harness::expect(!s.is_running() && s.connection_count() == 0 &&
                            st.live_rings == 0 && st.live_cq_eventfds == 0 &&
                            st.total_ring_opens == st.total_ring_closes &&
                            st.unexpected_cqes == 0 &&
                            policy::open_handles.load() == 0 &&
                            cr.count() == 3 && !cr.saw_msg_stack(),
                        "sim-stop-hold: cancel pump retired held targets, "
                        "closed rings once, callbacks off handler stack",
                        st_detail(st) + " close_calls=" +
                            std::to_string(cr.count()));
        for (auto& p : peers) p.close();
        s.stop();
    }
}

void case_stop_real_kernel_flood() {
    std::printf("  stop sub-case: real-kernel pass_through bidirectional flood "
                "with large pending replies\n");
    {
        set_real_mode();
        auto cfg = t_cfg(4);
        cfg.max_connections = 512;
        cfg.io_uring_entries = 64;
        multi_reactor_server s(cfg);
        const std::string big_reply(16 * 1024, 'R');
        s.set_message_handler([&s, big_reply](uint64_t id, const uint8_t*,
                                              size_t) {
            (void)s.send_to(id, big_reply.data(), big_reply.size());
        });
        if (!expect_t_started(s, "real-stop-flood")) return;

        std::atomic<bool> done{false};
        std::vector<std::thread> workers;
        for (int t = 0; t < 12; ++t) {
            workers.emplace_back([&]() {
                harness::peer p;
                if (!p.connect(s.port())) return;
                // Flood requests without draining fast: builds kernel and
                // wbuf backlog plus in-flight TX SQEs on the ring.
                const std::string req(1024, 'q');
                uint64_t seq = 0;
                while (!done.load(std::memory_order_relaxed) &&
                       s.is_running()) {
                    if (seq < 24 || (seq % 8) == 0) {
                        if (!p.send(industrial::frame_type::DATA,
                                    req.data(), req.size())) {
                            break;
                        }
                    }
                    uint8_t drain_buf[512];
                    (void)::recv(p.fd(), drain_buf, sizeof(drain_buf),
                                 MSG_DONTWAIT);
                    ++seq;
                    std::this_thread::sleep_for(std::chrono::milliseconds(1));
                }
            });
        }
        // Handshake: traffic is genuinely flowing before we call stop().
        const bool flowed = wait_until(
            [&]() {
                return s.stats().accepted.load() >= 12 &&
                       s.stats().frames_recv.load() >= 60;
            },
            2000);
        harness::expect(flowed, "real-stop-flood: traffic flowing before stop",
                        "accepted=" +
                            std::to_string(s.stats().accepted.load()) +
                            " frames_recv=" +
                            std::to_string(s.stats().frames_recv.load()));
        const auto t0 = std::chrono::steady_clock::now();
        s.stop();
        const int64_t stop_ms = std::chrono::duration_cast<
            std::chrono::milliseconds>(std::chrono::steady_clock::now() -
                                       t0).count();
        done.store(true, std::memory_order_relaxed);
        for (auto& w : workers) w.join();
        const ring_status st = s.ring_status();
        harness::expect(stop_ms < 3000,
                        "real-stop-flood: stop() finished within 3s",
                        "stop_ms=" + std::to_string(stop_ms));
        harness::expect(!s.is_running() && st.live_rings == 0 &&
                            st.live_cq_eventfds == 0 &&
                            st.total_ring_opens == st.total_ring_closes &&
                            st.unexpected_cqes == 0 &&
                            s.stats().reactor_failures.load() == 0 &&
                            s.stats().accept_thread_failures.load() == 0,
                        "real-stop-flood: all rings/CQ eventfds closed, "
                        "no quarantine without lost completions",
                        st_detail(st));
    }
}

void case_stop_callback_triggered() {
    std::printf("  stop sub-case: callback request_stop()/stop() in-flight "
                "TX\n");
    // A. request_stop() from message handler right after queueing large TX.
    {
        set_real_mode();
        auto cfg = t_cfg(2);
        cfg.io_uring_entries = 64;
        multi_reactor_server s(cfg);
        const std::string big(32 * 1024, 'z');
        s.set_message_handler([&s, big](uint64_t id, const uint8_t*,
                                        size_t) {
            msg_depth_guard g;
            (void)s.send_to(id, big.data(), big.size());
            s.request_stop();
        });
        if (!expect_t_started(s, "handler-request-stop")) return;

        harness::peer p;
        (void)p.connect(s.port());
        (void)p.send(industrial::frame_type::DATA, "trigger", 7);
        harness::expect(wait_until([&]() { return !s.is_running(); }, 3000),
                        "handler-request-stop: server left running state");
        const auto t0 = std::chrono::steady_clock::now();
        s.stop();
        const int64_t ms = std::chrono::duration_cast<
            std::chrono::milliseconds>(std::chrono::steady_clock::now() -
                                       t0).count();
        p.close();
        harness::expect(ms < 3000, "handler-request-stop: join stop() < 3s");
        expect_clean_ring_stop(s, "handler-request-stop");
        harness::expect(s.stats().reactor_failures.load() == 0,
                        "handler-request-stop: no reactor failure");
    }
    // B. s.stop() directly from inside close_handler while other peers have
    //    in-flight TX (matches existing E test contract in ring_lifecycle).
    {
        set_real_mode();
        auto cfg = t_cfg(4);
        cfg.io_uring_entries = 64;
        multi_reactor_server s(cfg);
        const std::string big(16 * 1024, 'b');
        s.set_message_handler([&s, big](uint64_t id, const uint8_t*,
                                        size_t) {
            (void)s.send_to(id, big.data(), big.size());
        });
        std::atomic<bool> fired{false};
        s.set_close_handler([&s, &fired](uint64_t, const std::string&,
                                         const char*) {
            bool expected = false;
            if (fired.compare_exchange_strong(expected, true)) {
                s.stop();  // from callback: requests stop and returns
            }
        });
        if (!expect_t_started(s, "close-cb-stop")) return;

        std::vector<harness::peer> peers(6);
        for (size_t i = 0; i < peers.size(); ++i) {
            if (static_cast<bool>(peers[i].connect(s.port()))) {
                (void)peers[i].send(industrial::frame_type::DATA, "go", 2);
            }
        }
        harness::expect(wait_until([&]() {
                            return s.stats().accepted.load() >= 6 &&
                                   s.stats().frames_recv.load() >= 6;
                        }, 2000),
                        "close-cb-stop: 6 peers active with replies in flight");
        // First peer aborts -> close callback (off handler stack) calls stop.
        (void)send_bad_magic(peers[0]);
        harness::expect(wait_until([&]() { return !s.is_running(); }, 3000),
                        "close-cb-stop: close callback stop() requested "
                        "shutdown without deadlock");
        const auto t0 = std::chrono::steady_clock::now();
        s.stop();
        const int64_t ms = std::chrono::duration_cast<
            std::chrono::milliseconds>(std::chrono::steady_clock::now() -
                                       t0).count();
        harness::expect(ms < 3000, "close-cb-stop: controlling join < 3s");
        for (auto& pr : peers) pr.close();
        expect_clean_ring_stop(s, "close-cb-stop");
        harness::expect(s.stats().reactor_failures.load() == 0,
                        "close-cb-stop: reactor_failures == 0");
    }
}

void case_stop_with_in_flight() {
    std::printf("case 6: stop() with in-flight TX and callback-triggered stop "
                "(V08)\n");
    case_stop_simulated_hold_with_in_flight();
    case_stop_real_kernel_flood();
    case_stop_callback_triggered();
}

// ---- 7. Unprovable / lost target retirement quarantine (fork children) -----

int quarantine_abort_then_stop_child() {
    // Parent reset policy and set mode before fork; child does not call
    // policy::reset() and touches only its private COW mock state.
    policy::mode.store(policy::simulated_ok, std::memory_order_relaxed);
    auto cfg = t_cfg(1);
    multi_reactor_server s(cfg);
    attach_fixed_reply(s);
    if (!s.start() || s.ring_status().effective != "T") return 10;

    policy::set_business_tx_hold(true);
    policy::drop_all_target_cqes_after_cancel.store(true,
                                                   std::memory_order_relaxed);

    harness::peer p1, p2;
    if (!p1.connect(s.port()) || !p2.connect(s.port())) return 11;
    (void)p1.send(industrial::frame_type::DATA, "one", 3);
    (void)p2.send(industrial::frame_type::DATA, "two", 3);

    const auto two_held = [&]() {
        std::vector<uint64_t> t;
        return outstanding_tokens(&t) == 2;
    };
    if (!wait_until(two_held, 2000)) return 12;

    (void)send_bad_magic(p1);
    (void)send_bad_magic(p2);
    // Cancel hits both held targets; mock drops target CQEs forever but emits
    // cancel control CQEs -> target never finalizes (unprovable retirement).
    (void)wait_until([&]() {
        return s.ring_status().business_cancel_cqes >= 2;
    }, 1000);

    const auto t0 = std::chrono::steady_clock::now();
    s.stop();
    const int64_t stop_ms = std::chrono::duration_cast<
        std::chrono::milliseconds>(std::chrono::steady_clock::now() - t0)
        .count();
    const ring_status st = s.ring_status();
    if (stop_ms >= 3000) return 13;
    if (s.is_running()) return 14;
    // Quarantine keeps ring, CQ eventfd, and fake handle open (never closed).
    if (st.live_rings != 1 || st.live_cq_eventfds != 1 ||
        st.total_ring_opens != 1 || st.total_ring_closes != 0 ||
        policy::open_handles.load() != 1) {
        std::fprintf(stderr,
                     "child1 quarantine counters: live_rings=%" PRIu64
                     " live_cq=%" PRIu64 " opens=%" PRIu64
                     " closes=%" PRIu64 " handles=%" PRId64 "\n",
                     st.live_rings, st.live_cq_eventfds, st.total_ring_opens,
                     st.total_ring_closes,
                     static_cast<int64_t>(policy::open_handles.load()));
        std::fflush(stderr);
        return 15;
    }
    if (s.connection_count() != 0) return 16;  // moved out of conns_ map
    if (s.stats().reactor_failures.load() != 0) return 17;

    const auto t1 = std::chrono::steady_clock::now();
    s.stop();  // idempotent second stop must not free/close quarantine
    const int64_t stop2_ms = std::chrono::duration_cast<
        std::chrono::milliseconds>(std::chrono::steady_clock::now() - t1)
        .count();
    if (stop2_ms >= 1000 || policy::open_handles.load() != 1 ||
        s.ring_status().live_rings != 1) {
        return 18;
    }
    p1.close();
    p2.close();
    return 0;
}  // s destructs here, before child _exit(rc) in run_fork_child

int quarantine_direct_stop_child() {
    policy::mode.store(policy::simulated_ok, std::memory_order_relaxed);
    auto cfg = t_cfg(2);
    multi_reactor_server s(cfg);
    s.set_message_handler([&s](uint64_t id, const uint8_t* p, size_t n) {
        s.send_to(id, p, n);
    });
    if (!s.start() || s.ring_status().effective != "T") return 20;

    policy::set_business_tx_hold(true);
    policy::drop_all_target_cqes_after_cancel.store(true,
                                                   std::memory_order_relaxed);

    harness::peer p1, p2, p3, p4;
    if (!p1.connect(s.port()) || !p2.connect(s.port()) ||
        !p3.connect(s.port()) || !p4.connect(s.port())) {
        return 21;
    }
    (void)p1.send(industrial::frame_type::DATA, "a", 1);
    (void)p2.send(industrial::frame_type::DATA, "b", 1);
    (void)p3.send(industrial::frame_type::DATA, "c", 1);
    (void)p4.send(industrial::frame_type::DATA, "d", 1);
    if (!wait_until([&]() {
            std::vector<uint64_t> t;
            return outstanding_tokens(&t) >= 1;
        }, 2000)) {
        return 22;
    }

    // Call stop() directly while held targets are in-flight and target CQEs
    // will be dropped by cancel -> cleanup bounded pump must quarantine them.
    const auto t0 = std::chrono::steady_clock::now();
    s.stop();
    const int64_t stop_ms = std::chrono::duration_cast<
        std::chrono::milliseconds>(std::chrono::steady_clock::now() - t0)
        .count();
    const ring_status st = s.ring_status();
    if (stop_ms >= 3000 || s.is_running()) return 23;
    if (st.live_rings == 0 || st.live_cq_eventfds == 0 ||
        st.total_ring_closes >= st.total_ring_opens ||
        policy::open_handles.load() <= 0) {
        std::fprintf(stderr,
                     "child2 expected quarantine: live_rings=%" PRIu64
                     " opens=%" PRIu64 " closes=%" PRIu64
                     " handles=%" PRId64 "\n",
                     st.live_rings, st.total_ring_opens,
                     st.total_ring_closes,
                     static_cast<int64_t>(policy::open_handles.load()));
        std::fflush(stderr);
        return 24;
    }
    s.stop();
    p1.close();
    p2.close();
    p3.close();
    p4.close();
    return 0;
}

void case_quarantine_fork_children() {
    std::printf("case 7: unprovable/lost target retirement quarantine in "
                "fork() children (_exit)\n");
    // No server is running in parent here: reset once before forking so each
    // child inherits clean knobs and never calls policy::reset() itself.
    policy::reset();
    run_fork_child("quarantine abort-then-stop",
                   quarantine_abort_then_stop_child);
    policy::reset();
    run_fork_child("quarantine direct stop()",
                   quarantine_direct_stop_child);
    policy::reset();
    harness::expect(policy::open_handles.load() == 0,
                    "quarantine: parent process mock state unaffected");
}

// D04 regression: withdrawing all interest uses EPOLL_CTL_DEL (fd absent from
// every epoll's fdinfo while the socket stays open), and restoring interest
// re-attaches via EPOLL_CTL_ADD and serves traffic normally.
void case_zero_interest_epoll_detach_reattach() {
    std::printf("D04 zero-interest EPOLL_CTL_DEL detach and re-attach\n");
    set_sim_mode();
    auto cfg = t_cfg(1);
    cfg.read_high_watermark_bytes = 32;
    cfg.read_low_watermark_bytes = 8;
    multi_reactor_server s(cfg);
    std::atomic<int> msg_calls{0};
    const std::string reply(64, 'R');
    s.set_message_handler([&](uint64_t id, const uint8_t*, size_t) {
        msg_calls.fetch_add(1, std::memory_order_relaxed);
        (void)s.send_to(id, reply.data(), reply.size());
    });
    if (!expect_t_started(s, "d04-detach")) return;

    policy::set_business_tx_hold(true);
    harness::peer p;
    harness::expect(static_cast<bool>(p.connect(s.port())),
                    "d04-detach: client connected");
    harness::expect(static_cast<bool>(
                        p.send(industrial::frame_type::DATA, "m1", 2)),
                    "d04-detach: first request sent");

    std::vector<uint64_t> toks;
    const bool paused = wait_until(
        [&]() {
            return s.stats().read_pauses.load() >= 1 &&
                   outstanding_tokens(&toks) == 1 &&
                   msg_calls.load() == 1;
        },
        2000);
    harness::expect(paused,
                    "d04-detach: read paused with one held TX target");
    const int sfd = server_fd_for_peer(s.port(), p.fd(), 2000);
    harness::expect(sfd >= 0, "d04-detach: server socket fd found");
    if (sfd >= 0) {
        harness::expect(wait_until([&]() { return !fd_in_epoll(sfd); }, 500),
                        "d04-detach: want==0 detaches via EPOLL_CTL_DEL");
        harness::expect(::fcntl(sfd, F_GETFD) != -1 &&
                            s.connection_count() == 1,
                        "d04-detach: detached socket still open and live");
    }

    policy::set_business_tx_hold(false);
    harness::frame rf;
    const bool got_reply = static_cast<bool>(p.expect_frame(&rf, 2000));
    harness::expect(got_reply && rf.payload.size() == reply.size(),
                    "d04-detach: held reply delivered after release");
    if (sfd >= 0) {
        harness::expect(wait_until([&]() { return fd_in_epoll(sfd); }, 2000),
                        "d04-detach: interest re-added via EPOLL_CTL_ADD");
    }
    harness::expect(static_cast<bool>(
                        p.send(industrial::frame_type::DATA, "m2", 2)),
                    "d04-detach: second request sent");
    harness::expect(wait_until([&]() { return msg_calls.load() == 2; }, 2000),
                    "d04-detach: read resumed and handler ran again");
    harness::frame rf2;
    harness::expect(static_cast<bool>(p.expect_frame(&rf2, 2000)) &&
                        rf2.payload.size() == reply.size(),
                    "d04-detach: second reply received after re-attach");
    harness::expect(s.stats().epoll_ctl_errors.load() == 0 &&
                        s.stats().reactor_failures.load() == 0,
                    "d04-detach: no epoll_ctl or reactor failures");
    p.close();
    s.stop();
}

// D03 regression: when apply_resume() inside drain_input_then_close() fails
// epoll registration and enters tx_retire on a connection with an active TX
// slot (sm not closed), the close round must NOT parse buffered backlog or
// run business callbacks on the retiring connection (ADR 0004 C4).
int retire_close_backlog_guard_child() {
    auto cfg = t_cfg(1);
    cfg.read_high_watermark_bytes = 32;
    cfg.read_low_watermark_bytes = 8;
    multi_reactor_server s(cfg);
    std::atomic<int> msg_calls{0};
    const std::string reply(64, 'R');
    s.set_message_handler([&](uint64_t id, const uint8_t*, size_t) {
        msg_calls.fetch_add(1, std::memory_order_relaxed);
        (void)s.send_to(id, reply.data(), reply.size());
    });
    close_record cr;
    s.set_close_handler([&cr](uint64_t id, const std::string&,
                              const char* reason) {
        cr.note(id, reason != nullptr ? reason : "");
    });
    if (!s.start() || s.ring_status().effective != "T") return 10;

    policy::set_business_tx_hold(true);
    harness::peer p;
    if (!p.connect(s.port())) return 11;
    const std::vector<uint8_t> f1 = wire_frame("m1", 2);
    const std::string f2p(32, 'Z');
    const std::vector<uint8_t> f2 = wire_frame(f2p.data(), f2p.size());
    std::vector<uint8_t> both = f1;
    both.insert(both.end(), f2.begin(), f2.end());
    if (!p.send_raw(both.data(), both.size())) return 12;

    if (!wait_until([&]() {
            return msg_calls.load() == 1 &&
                   s.stats().read_pauses.load() >= 1 &&
                   policy::business_tx_tokens(nullptr, 0) == 1;
        }, 2000)) {
        s.stop();
        return 13;
    }
    std::this_thread::sleep_for(std::chrono::milliseconds(20));
    if (msg_calls.load() != 1) {
        s.stop();
        return 14;
    }

    const std::vector<uint64_t> ids = s.connection_ids();
    if (ids.size() != 1) {
        s.stop();
        return 15;
    }
    const uint64_t cid = ids[0];

    // Paused connection was detached via EPOLL_CTL_DEL (D04 want==0 detach),
    // so apply_resume re-attaches it with EPOLL_CTL_ADD rather than MOD.
    seam_policy::epoll_ctl_op.store(EPOLL_CTL_ADD, std::memory_order_release);
    seam_policy::epoll_ctl_errno.store(EPERM, std::memory_order_release);
    const uint64_t cerr0 = s.stats().epoll_ctl_errors.load();
    if (!s.close_connection(cid)) {
        s.stop();
        return 16;
    }

    if (!wait_until([&]() {
            return s.stats().epoll_ctl_errors.load() > cerr0;
        }, 2000)) {
        std::fprintf(stderr, "D03 epoll_ctl fault was not consumed\n");
        s.stop();
        return 17;
    }
    std::this_thread::sleep_for(std::chrono::milliseconds(40));
    const int calls_after = msg_calls.load();
    const uint64_t residual_errno = seam_policy::epoll_ctl_errno.load();
    if (calls_after != 1 || residual_errno != 0) {
        std::fprintf(stderr,
                     "D03 backlog dispatched on retiring connection: "
                     "msg_calls=%d expected=1 errno_left=%" PRIu64 "\n",
                     calls_after, residual_errno);
        s.stop();
        return 18;
    }

    policy::set_business_tx_hold(false);
    const bool finalized = wait_until([&]() {
        return s.connection_count() == 0 && cr.count_for(cid) == 1;
    }, 3000);
    if (!finalized) {
        std::fprintf(stderr,
                     "D03 retire did not finalize: conns=%zu closes=%d\n",
                     s.connection_count(), cr.count());
        s.stop();
        return 20;
    }
    const bool clean = s.stats().reactor_failures.load() == 0 &&
                       s.ring_status().unexpected_cqes == 0;
    s.stop();
    p.close();
    return clean ? 0 : 21;
}

void case_retire_close_backlog_guard() {
    std::printf("D03 close-resume retire never parses backlog\n");
    policy::reset();
    seam_policy::reset();
    policy::mode.store(policy::simulated_ok, std::memory_order_relaxed);
    run_fork_child("retire close backlog guard",
                   retire_close_backlog_guard_child);
    policy::reset();
    seam_policy::reset();
}

// ---- 8. Real-kernel restart counters and 4-reactor churn + fd baseline ------

void case_real_kernel_restart_t() {
    std::printf("case 8: real-kernel T restart and per-run TX counters\n");
    const size_t base_fd = count_fds();
    {
        set_real_mode();
        auto cfg = t_cfg(2);
        multi_reactor_server s(cfg);
        s.set_message_handler([&s](uint64_t id, const uint8_t* p, size_t n) {
            s.send_to(id, p, n);
        });
        for (int round = 0; round < 2; ++round) {
            harness::expect(s.start() && s.ring_status().effective == "T",
                            "restart T: start() reaches T");
            const ring_status pre = s.ring_status();
            harness::expect(pre.business_tx_submitted == 0 &&
                                pre.business_tx_cqes == 0 &&
                                pre.business_cancel_submitted == 0 &&
                                pre.business_cancel_cqes == 0,
                            "restart T: per-run business counters reset to 0");
            harness::peer p;
            harness::expect(static_cast<bool>(p.connect(s.port())),
                            "restart T: client connected");
            const std::string msg = "restart-echo-" + std::to_string(round);
            harness::expect(static_cast<bool>(
                                p.send(industrial::frame_type::DATA,
                                       msg.data(), msg.size())),
                            "restart T: frame sent");
            harness::frame f;
            harness::expect(static_cast<bool>(p.expect_frame(&f, 2000)) &&
                                std::string(f.payload.begin(),
                                            f.payload.end()) == msg,
                            "restart T: echo delivered");
            harness::expect(wait_until(
                                [&]() {
                                    const ring_status st = s.ring_status();
                                    return st.business_tx_submitted > 0 &&
                                           st.business_tx_cqes ==
                                               st.business_tx_submitted;
                                },
                                2000),
                            "restart T: business target CQEs reconciled");
            p.close();
            expect_clean_ring_stop(s, "restart T");
        }
    }
    harness::expect(settled_fd_count(base_fd, 1500) == base_fd,
                    "restart T: net fd delta 0 after 2 start/stop cycles",
                    "base=" + std::to_string(base_fd) +
                        " now=" + std::to_string(count_fds()));
}

void case_real_kernel_churn_and_fds() {
    std::printf("case 8b: real-kernel 4-reactor churn with mixed FIN, "
                "close_connection, and RST closes + fd baseline\n");
    const size_t base_fd = count_fds();
    {
        set_real_mode();
        auto cfg = t_cfg(4);
        cfg.max_connections = 1024;
        cfg.close_linger_ms = 2000;
        cfg.io_uring_entries = 256;
        multi_reactor_server s(cfg);
        s.set_message_handler([&s](uint64_t id, const uint8_t* p, size_t n) {
            (void)s.send_to(id, p, n);
            if (n == 1 && p != nullptr && p[0] == 'C') {
                (void)s.close_connection(id);
            }
        });
        harness::expect(s.start(), "churn: server start()");
        harness::expect(s.ring_status().effective == "T" &&
                            s.ring_status().live_rings == 4,
                        "churn: T active on 4 reactors",
                        st_detail(s.ring_status()));

        std::atomic<int> errors{0};
        std::atomic<uint64_t> cycles{0};
        std::vector<std::thread> workers;
        const auto run_end = std::chrono::steady_clock::now() +
                             std::chrono::milliseconds(1200);
        for (int t = 0; t < 8; ++t) {
            workers.emplace_back([&, t]() {
                uint64_t local_iters = 0;
                while (std::chrono::steady_clock::now() < run_end &&
                       local_iters < 400) {
                    const uint64_t iter =
                        local_iters + static_cast<uint64_t>(t) * 1000ULL;
                    ++local_iters;
                    harness::peer p;
                    if (!p.connect(s.port())) {
                        errors.fetch_add(1);
                        continue;
                    }
                    const int mode = static_cast<int>(iter % 3);
                    if (mode == 0) {
                        // Burst + peer FIN first: orderly echo and FIN.
                        const std::string m1 = "M-a-" + std::to_string(iter);
                        const std::string m2(300, 'm');
                        bool ok = static_cast<bool>(
                            p.send(industrial::frame_type::DATA, m1.data(),
                                   m1.size())) &&
                            static_cast<bool>(
                                p.send(industrial::frame_type::DATA,
                                       m2.data(), m2.size()));
                        harness::frame f;
                        ok = ok &&
                             static_cast<bool>(p.expect_frame(&f, 2000)) &&
                             std::string(f.payload.begin(), f.payload.end()) ==
                                 m1;
                        ok = ok &&
                             static_cast<bool>(p.expect_frame(&f, 2000)) &&
                             f.payload.size() == m2.size();
                        if (!ok) {
                            errors.fetch_add(1);
                        } else {
                            ::shutdown(p.fd(), SHUT_WR);
                            if (!p.expect_close(harness::close_kind::any,
                                                2000)) {
                                errors.fetch_add(1);
                            }
                        }
                    } else if (mode == 1) {
                        // Server close_connection from handler after echo:
                        // owed echo frame must precede FIN (C2).
                        if (!p.send(industrial::frame_type::DATA, "C", 1)) {
                            errors.fetch_add(1);
                        } else {
                            std::vector<uint8_t> got;
                            harness::close_kind end = harness::close_kind::any;
                            const bool ok = static_cast<bool>(
                                p.read_to_end(&got, &end, 2000));
                            const std::vector<uint8_t> want =
                                wire_frame("C", 1);
                            if (!ok || end != harness::close_kind::fin ||
                                got != want) {
                                errors.fetch_add(1);
                            }
                        }
                    } else {
                        // Abrupt RST with in-flight TX on server.
                        const std::string m = "RST-burst-" +
                                              std::to_string(iter);
                        (void)p.send(industrial::frame_type::DATA, m.data(),
                                     m.size());
                        struct linger lg {};
                        lg.l_onoff = 1;
                        lg.l_linger = 0;
                        (void)::setsockopt(p.fd(), SOL_SOCKET, SO_LINGER,
                                           &lg, sizeof(lg));
                    }
                    cycles.fetch_add(1, std::memory_order_relaxed);
                    std::this_thread::sleep_for(std::chrono::milliseconds(3));
                }
            });
        }
        for (auto& w : workers) w.join();
        harness::expect(errors.load() == 0,
                        "churn: all FIN, close_connection and RST cycles "
                        "clean (0 client-observed errors)",
                        "errors=" + std::to_string(errors.load()) +
                            " cycles=" + std::to_string(cycles.load()));
        harness::expect(cycles.load() >= 200,
                        "churn: at least 200 connections cycled",
                        "cycles=" + std::to_string(cycles.load()));

        // Close any straggler half-open connections and drain to quiescence.
        const auto ids = s.connection_ids();
        for (uint64_t id : ids) (void)s.close_connection(id);
        harness::expect(wait_until([&]() {
                            return s.connection_count() == 0;
                        }, 3000),
                        "churn: connection table converged to 0 before stop",
                        "conn_count=" +
                            std::to_string(s.connection_count()));

        const ring_status run_st = s.ring_status();
        harness::expect(s.is_running() && s.stats().reactor_failures.load() ==
                            0 &&
                            s.stats().accept_thread_failures.load() == 0 &&
                            run_st.business_tx_submitted > 0 &&
                            run_st.business_tx_cqes > 0 &&
                            run_st.business_tx_cqes <=
                                run_st.business_tx_submitted &&
                            run_st.unexpected_cqes == 0,
                        "churn: healthy T run counters and 0 unexpected CQEs",
                        st_detail(run_st) + " tx_sub=" +
                            std::to_string(run_st.business_tx_submitted) +
                            " tx_cqe=" +
                            std::to_string(run_st.business_tx_cqes) +
                            " c_sub=" +
                            std::to_string(run_st.business_cancel_submitted) +
                            " c_cqe=" +
                            std::to_string(run_st.business_cancel_cqes));
        expect_clean_ring_stop(s, "churn");
    }
    harness::expect(settled_fd_count(base_fd, 2000) == base_fd,
                    "churn: /proc/self/fd count back to baseline (delta 0)",
                    "base=" + std::to_string(base_fd) +
                        " now=" + std::to_string(count_fds()));
}

}  // namespace

int main() {
    std::printf("== ring_tx_lifecycle ==\n");
    case_c3_cancel_first();
    case_c3_target_first_fd_reuse();
    case_cancel_matrix();
    case_sq_full_and_submit_recovery();
    case_unknown_and_duplicate_tokens();
    case_stop_with_in_flight();
    case_quarantine_fork_children();
    case_zero_interest_epoll_detach_reattach();
    case_real_kernel_restart_t();
    case_real_kernel_churn_and_fds();
    case_retire_close_backlog_guard();
    return harness::finish();
}
