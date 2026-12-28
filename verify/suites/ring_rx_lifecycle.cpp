// verify/suites/ring_rx_lifecycle.cpp -- G5 H-mode lifecycle, cancel, fault.
//
// Covers V07/V08/V09 for backend H (single-shot async RX on epoll cold LT plus
// G4 T async TX): RX cancel/target arrival matrix and unexpected -ECANCELED
// fault (I6), C-3/C4 retire barrier ordering, integer fd reuse and stale/
// duplicate/foreign RX tokens (I2), SQ-full fail_get_sqe and EAGAIN submit
// recovery without LT spin plus mixed TX/RX unsub ordering on small rings (I7),
// concurrent RX+TX retire barrier and peer FIN eof_reads once (C4/S05), stop()
// with held RX/TX, callback-triggered stop and real flood stop (V08),
// unprovable RX retirement quarantine in fork() children (_exit, I6/ADR 0004),
// real-kernel restart counter reset and FIN/local-close/RST churn with fd net
// delta 0 (V08), and CQ-burst fairness + idle-timeout progress guard (I7/V06).
//
// Build (single line):
//   g++ -std=c++17 -Wall -Wextra -Wpedantic -Wshadow -pthread
//       -Iinclude -Iverify/support -Itools -DTCP_SERVER_ENABLE_IO_URING=1
//       verify/suites/ring_rx_lifecycle.cpp -luring -o ring_rx_lifecycle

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
#include <ctime>  // NOLINT(build/include_order)
#include <functional>  // NOLINT(build/include_order)
#include <map>  // NOLINT(build/include_order)
#include <memory>  // NOLINT(build/include_order)
#include <mutex>  // NOLINT(build/include_order)
#include <string>  // NOLINT(build/include_order)
#include <thread>  // NOLINT(build/include_order)
#include <vector>  // NOLINT(build/include_order)

using industrial::multi_reactor_server;
using industrial::ring_status;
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
    std::map<uint64_t, std::string> reason_by_id;

    void note(uint64_t id, const std::string& reason) {
        std::lock_guard<std::mutex> lk(mu);
        ++calls;
        ++by_id[id];
        if (t_msg_depth != 0) on_msg_stack = true;
        last_id = id;
        last_reason = reason;
        reason_by_id[id] = reason;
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

    std::string reason_for(uint64_t id) const {
        std::lock_guard<std::mutex> lk(mu);
        const auto it = reason_by_id.find(id);
        return it == reason_by_id.end() ? std::string() : it->second;
    }

    std::string last_close_reason() const {
        std::lock_guard<std::mutex> lk(mu);
        return last_reason;
    }

    bool saw_msg_stack() const {
        std::lock_guard<std::mutex> lk(mu);
        return on_msg_stack;
    }
};

multi_reactor_server::config h_cfg(int reactors,
                                   const char* pol = "require_uring") {
    auto cfg = harness::quiet_config(reactors);
    cfg.bind_addr = "127.0.0.1";
    cfg.port = 0;
    cfg.tick_ms = 10;
    cfg.max_connections = 1024;
    cfg.close_linger_ms = 5000;
    cfg.io_uring_policy = pol;
    cfg.io_uring_rx = true;
    cfg.io_uring_tx = false;  // H implies async TX even when flag left false.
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

void release_rx_tx_holds() noexcept {
    policy::set_business_rx_hold(false);
    policy::set_business_tx_hold(false);
    policy::set_business_rx_cancel_hold(false);
    policy::set_business_cancel_hold(false);
    policy::fail_get_sqe.store(false, std::memory_order_relaxed);
    policy::fail_submit_errno.store(0, std::memory_order_relaxed);
}

std::string st_detail(const ring_status& st) {
    return "effective=" + st.effective + " reason=" + st.reason +
           " stage=" + st.stage + " active=" +
           std::to_string(st.ring_active ? 1 : 0) +
           " live_rings=" + std::to_string(st.live_rings) +
           " live_cq=" + std::to_string(st.live_cq_eventfds) +
           " opens=" + std::to_string(st.total_ring_opens) +
           " closes=" + std::to_string(st.total_ring_closes) +
           " rx_sub=" + std::to_string(st.business_rx_submitted) +
           " rx_cqe=" + std::to_string(st.business_rx_cqes) +
           " rx_csub=" + std::to_string(st.business_rx_cancel_submitted) +
           " rx_ccqe=" + std::to_string(st.business_rx_cancel_cqes) +
           " unexpected=" + std::to_string(st.unexpected_cqes);
}

bool expect_h_started(multi_reactor_server& s, const std::string& label) {
    const bool started = s.start();
    const ring_status st = s.ring_status();
    harness::expect(started && st.effective == "H" && st.ring_active &&
                        st.reason == "precheck_ok" && st.stage == "none" &&
                        st.raw_errno == 0 && st.live_rings > 0 &&
                        st.business_rx_submitted == 0 &&
                        st.business_rx_cqes == 0 &&
                        st.business_rx_cancel_submitted == 0 &&
                        st.business_rx_cancel_cqes == 0,
                    (label + ": started in H with zero business RX counters")
                        .c_str(),
                    st_detail(st));
    return started;
}

void expect_ring_lifecycle_clean(multi_reactor_server& s,
                                 const std::string& label) {
    s.stop();
    const ring_status st = s.ring_status();
    harness::expect(!s.is_running() && st.live_rings == 0 &&
                        st.live_cq_eventfds == 0 && !st.ring_active &&
                        st.total_ring_opens == st.total_ring_closes,
                    (label + ": clean ring lifecycle counters").c_str(),
                    st_detail(st));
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

struct raw_fd_guard {
    int fd = -1;

    ~raw_fd_guard() { close(); }

    void close() {
        if (fd >= 0) {
            (void)::close(fd);
            fd = -1;
        }
    }
};

struct fd_blocker_guard {
    std::vector<int> fds;

    ~fd_blocker_guard() { clear_all(); }

    void clear_all() {
        for (int fd : fds) {
            if (fd >= 0) (void)::close(fd);
        }
        fds.clear();
    }

    void release_last() {
        if (!fds.empty()) {
            (void)::close(fds.back());
            fds.pop_back();
        }
    }
};

bool send_all_fd(int fd, const void* data, size_t len) {
    const uint8_t* b = static_cast<const uint8_t*>(data);
    size_t off = 0;
    while (off < len) {
        const ssize_t k = ::send(fd, b + off, len - off, MSG_NOSIGNAL);
        if (k > 0) {
            off += static_cast<size_t>(k);
            continue;
        }
        if (k < 0 && errno == EINTR) continue;
        return false;
    }
    return true;
}

// Deterministically makes the server's accepted socket for a fresh client
// land on exact integer fd `want_fd` (Linux lowest-fd-first allocation):
//   1. Open /dev/null blockers for every free fd < want_fd and for want_fd
//      itself, so neither the client socket() nor any other thread can take
//      want_fd or lower free slots.
//   2. Create the client socket now (it must get an fd > want_fd).
//   3. Close ONLY the want_fd blocker so want_fd is the lowest free fd, then
//      connect() the already-open client socket -> server accept4() gets
//      want_fd. Release all remaining blockers afterwards.
// Bounded retry handles any rare stray fd allocation cleanly.
bool connect_client_reusing_server_fd(uint16_t port, int want_fd,
                                      int* out_client_fd) {
    *out_client_fd = -1;
    for (int attempt = 0; attempt < 4; ++attempt) {
        fd_blocker_guard guard;
        bool held_want = false;
        for (int i = 0; i < 256; ++i) {
            const int d = ::open("/dev/null", O_RDONLY);
            if (d < 0) break;
            if (d == want_fd) {
                guard.fds.push_back(d);
                held_want = true;
                break;
            }
            if (d < want_fd) {
                guard.fds.push_back(d);
                continue;
            }
            (void)::close(d);
            guard.clear_all();
            std::this_thread::sleep_for(std::chrono::milliseconds(2));
            break;
        }
        if (!held_want) continue;

        const int cfd = ::socket(AF_INET, SOCK_STREAM, 0);
        if (cfd < 0) continue;
        if (cfd <= want_fd) {
            (void)::close(cfd);
            continue;
        }
        guard.release_last();  // blockers.back() held want_fd -> now free

        struct sockaddr_in sa {};
        sa.sin_family = AF_INET;
        sa.sin_port = htons(port);
        sa.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
        int crc = 0;
        do {
            crc = ::connect(cfd, reinterpret_cast<struct sockaddr*>(&sa),
                            sizeof(sa));
        } while (crc < 0 && errno == EINTR);
        // connect() returns on loopback before accept4() runs. Keep blockers
        // < want_fd held until accept4() has taken want_fd. Poll want_fd with
        // getsockname/getpeername directly: server_fd_for_peer() opens
        // /proc/self/fd via opendir(), which takes the lowest free fd --
        // exactly want_fd -- and displaces accept4() when open at accept time.
        bool got_want = false;
        const uint16_t cport = local_port_of(cfd);
        const auto deadline = std::chrono::steady_clock::now() +
                              std::chrono::milliseconds(2000);
        while (crc == 0 && !got_want &&
               std::chrono::steady_clock::now() < deadline) {
            struct sockaddr_in la {};
            struct sockaddr_in pa {};
            socklen_t ll = sizeof(la);
            socklen_t pl = sizeof(pa);
            if (::getsockname(want_fd, reinterpret_cast<struct sockaddr*>(&la),
                              &ll) == 0 &&
                ::getpeername(want_fd, reinterpret_cast<struct sockaddr*>(&pa),
                              &pl) == 0 &&
                la.sin_family == AF_INET && ntohs(la.sin_port) == port &&
                pa.sin_family == AF_INET &&
                ntohs(pa.sin_port) == cport) {
                got_want = true;
                break;
            }
            std::this_thread::sleep_for(std::chrono::milliseconds(2));
        }
        guard.clear_all();
        if (crc == 0 && got_want) {
            *out_client_fd = cfd;
            return true;
        }
        (void)::close(cfd);
        (void)server_fd_gone(port, cport, 1000);
        std::this_thread::sleep_for(std::chrono::milliseconds(10));
    }
    return false;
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

bool send_bad_magic(harness::peer& p) {
    const uint8_t zeros[8] = {0, 0, 0, 0, 0, 0, 0, 0};
    return static_cast<bool>(p.send_raw(zeros, sizeof(zeros)));
}

size_t outstanding_rx_tokens(std::vector<uint64_t>* out) {
    uint64_t buf[256];
    const size_t n = policy::business_rx_tokens(buf, 256);
    out->assign(buf, buf + std::min<size_t>(n, 256));
    return out->size();
}

size_t outstanding_tx_tokens(std::vector<uint64_t>* out) {
    uint64_t buf[256];
    const size_t n = policy::business_tx_tokens(buf, 256);
    if (out != nullptr)
        out->assign(buf, buf + std::min<size_t>(n, 256));
    return n;
}

size_t recv_available_now(int fd, std::vector<uint8_t>* into) {
    size_t total = 0;
    uint8_t tmp[4096];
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

void attach_echo_handler(multi_reactor_server& s,
                         std::atomic<uint64_t>* msg_calls = nullptr) {
    s.set_message_handler([&s, msg_calls](uint64_t id, const uint8_t* p,
                                          size_t n) {
        msg_depth_guard g;
        if (msg_calls != nullptr)
            msg_calls->fetch_add(1, std::memory_order_relaxed);
        (void)s.send_to(id, p, n);
    });
}

// Attaches partial-frame abort preparation and captures one held RX target:
//   1. Client sends the first 16 B of a 40 B wire DATA frame (valid header
//      declaring 32 B payload + 8 B payload). The server reads and commits
//      those 16 B, starts frame_started_at_ms and returns to cold LT.
//   2. Enable business_rx_hold, then send `second_chunk` more bytes so the
//      next cold-LT RECV stays outstanding (mock hold, socket still healthy
//      for later real recv injection).
// Caller configures frame_assembly_timeout_ms (e.g. 600 ms) before start so
// do_tick's stalled bucket later calls close_conn("frame assembly timeout",
// false) -> enter_tx_retire while this RX slot is still outstanding.
bool arm_held_rx_with_partial_frame(multi_reactor_server& s,
                                    harness::peer& p,
                                    size_t second_chunk,
                                    uint64_t* out_id,
                                    uint64_t* out_tok,
                                    const std::string& label) {
    const std::string payload32(32, 'q');
    const std::vector<uint8_t> w = wire_frame(payload32.data(),
                                              payload32.size());
    if (w.size() != 40) {
        harness::expect(false,
                        (label + ": partial frame wire size 40").c_str());
        return false;
    }
    if (!p.connect(s.port())) {
        harness::expect(false, (label + ": client connect failed").c_str());
        return false;
    }
    if (!p.send_raw(w.data(), 16)) {
        harness::expect(false, (label + ": partial send failed").c_str());
        return false;
    }
    const bool committed = wait_until(
        [&]() {
            return s.connection_count() == 1 &&
                   s.stats().bytes_recv.load() == 16 &&
                   policy::business_rx_tokens(nullptr, 0) == 0;
        },
        2000);
    harness::expect(committed,
                    (label + ": 16 B partial committed and RX slot idle")
                        .c_str());
    if (!committed) return false;

    uint64_t id = 0;
    for (int attempt = 0; attempt < 20 && id == 0; ++attempt) {
        const std::vector<uint64_t> ids = s.connection_ids();
        if (ids.size() == 1 && s.connection_count() == 1) id = ids[0];
        else std::this_thread::sleep_for(std::chrono::milliseconds(2));
    }
    if (id == 0) {
        harness::expect(false, (label + ": captured connection id").c_str());
        return false;
    }

    policy::set_business_rx_hold(true);
    std::vector<uint8_t> extra(second_chunk, 0x7A);
    if (!p.send_raw(extra.data(), extra.size())) {
        harness::expect(false, (label + ": chunk 2 send failed").c_str());
        return false;
    }
    std::vector<uint64_t> toks;
    const bool held = wait_until(
        [&]() {
            return outstanding_rx_tokens(&toks) == 1 &&
                   s.ring_status().business_rx_submitted >= 2;
        },
        2000);
    const uint64_t tok = toks.empty() ? 0 : toks[0];
    const bool tok_ok = held && tok != 0 && (tok >> 48) == 0x2000ULL &&
                        !is_precheck_token(tok) &&
                        tok != industrial::REACTOR_CQ_TAG;
    harness::expect(tok_ok && id != 0,
                    (label + ": one business RX target held outstanding")
                        .c_str());
    if (!tok_ok) return false;
    *out_id = id;
    *out_tok = tok;
    return true;
}

int run_fork_child(const char* label, const std::function<int()>& fn) {
    std::fflush(nullptr);
    const pid_t pid = ::fork();
    if (pid == 0) {
        const int rc = fn();
        std::fflush(nullptr);
        // _exit() deliberately bypasses atexit/LSan: quarantine intentionally
        // leaks kernel-accessible pages until process exit (C4/ADR 0004).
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

// ---- 1. RX cancel / target arrival-order matrix (I6, V07) ------------------

struct rx_matrix_spec {
    const char* name;
    int cancel_res;
    int target_res;
    bool target_first;     // true: target settles while cancel CQE is held
    uint64_t want_rx_bytes;  // delta on stats().bytes_recv after target CQE
};

void run_rx_matrix_one(const rx_matrix_spec& m) {
    std::printf("  matrix sub-case [simulated_ok]: %s\n", m.name);
    {
        set_sim_mode();
        auto cfg = h_cfg(1);
        cfg.frame_assembly_timeout_ms = 600;
        multi_reactor_server s(cfg);
        std::atomic<uint64_t> msg_calls{0};
        attach_echo_handler(s, &msg_calls);
        close_record cr;
        s.set_close_handler([&cr](uint64_t id, const std::string&,
                                  const char* reason) {
            cr.note(id, reason != nullptr ? reason : "");
        });
        if (!expect_h_started(s, m.name)) return;

        harness::peer p;
        uint64_t id = 0;
        uint64_t t1 = 0;
        const size_t chunk2 = 64;
        if (!arm_held_rx_with_partial_frame(s, p, chunk2, &id, &t1, m.name)) {
            release_rx_tx_holds();
            s.stop();
            return;
        }
        const uint64_t bytes_base = s.stats().bytes_recv.load();
        const uint64_t rx_cqe_base = s.ring_status().business_rx_cqes;
        const uint64_t rx_sub_held = s.ring_status().business_rx_submitted;

        // Pre-write is already in kernel (chunk2 = 64 unread bytes). Queue
        // cancel script before timeout so execution order is deterministic.
        if (m.target_first) {
            policy::set_business_rx_cancel_hold(true);
            policy::queue_business_rx_cancel_result(m.cancel_res);
        } else {
            policy::queue_business_rx_cancel_result(m.cancel_res);
        }

        harness::expect(wait_until(
                            [&]() {
                                return s.ring_status()
                                           .business_rx_cancel_submitted >= 1;
                            },
                            2000),
                        (std::string(m.name) + ": retire issued RX cancel")
                            .c_str());

        bool order_ok = true;
        if (m.target_first) {
            // (a) target -ECANCELED arrives while cancel CQE still held.
            harness::expect(policy::inject_business_rx_cqe(t1, m.target_res),
                            (std::string(m.name) + ": target injected first")
                                .c_str());
            const bool tgt_first_ok = wait_until(
                [&]() {
                    return s.ring_status().business_rx_cqes ==
                               rx_cqe_base + 1 &&
                           s.ring_status().business_rx_cancel_cqes == 0 &&
                           cr.count_for(id) == 0;
                },
                2000);
            harness::expect(tgt_first_ok &&
                                s.ring_status().business_rx_submitted ==
                                    rx_sub_held,
                            (std::string(m.name) +
                             ": target CQE settled but close waits for "
                             "held cancel CQE")
                                .c_str());
            policy::set_business_rx_cancel_hold(false);
            order_ok = tgt_first_ok;
        } else {
            // Cancel CQE arrives FIRST while target is still outstanding.
            harness::expect(wait_until(
                                [&]() {
                                    return s.ring_status()
                                               .business_rx_cancel_cqes == 1;
                                },
                                2000),
                            (std::string(m.name) + ": cancel CQE settled")
                                .c_str());
            const bool cancel_only_ok = wait_until(
                [&]() {
                    return s.ring_status().business_rx_cancel_cqes == 1 &&
                           s.ring_status().business_rx_cancel_submitted == 1 &&
                           s.ring_status().business_rx_cqes == rx_cqe_base &&
                           cr.count_for(id) == 0 &&
                           s.stats().bytes_recv.load() == bytes_base &&
                           s.connection_count() == 1;
                },
                2000);
            std::this_thread::sleep_for(std::chrono::milliseconds(40));
            harness::expect(cancel_only_ok &&
                                cr.count_for(id) == 0 &&
                                s.ring_status().business_rx_cqes ==
                                    rx_cqe_base &&
                                s.stats().bytes_recv.load() == bytes_base &&
                                policy::business_rx_tokens(nullptr, 0) == 1,
                            (std::string(m.name) +
                             ": cancel CQE only settles control ledger; "
                             "close and bytes wait for target")
                                .c_str());
            harness::expect(policy::inject_business_rx_cqe(t1, m.target_res),
                            (std::string(m.name) + ": late target injected")
                                .c_str());
        }

        const uint64_t want_bytes = bytes_base + m.want_rx_bytes;
        const bool done = wait_until(
            [&]() {
                return cr.count_for(id) == 1 && s.connection_count() == 0 &&
                       s.stats().bytes_recv.load() == want_bytes &&
                       s.ring_status().business_rx_cqes ==
                           rx_cqe_base + 1 &&
                       s.ring_status().business_rx_cancel_cqes == 1;
            },
            2000);
        const ring_status st = s.ring_status();
        harness::expect(done && order_ok,
                        (std::string(m.name) + ": retirement settled once")
                            .c_str(),
                        "bytes_recv=" +
                            std::to_string(s.stats().bytes_recv.load()) +
                            " " + st_detail(st));
        std::this_thread::sleep_for(std::chrono::milliseconds(80));
        harness::expect(cr.count_for(id) == 1 && cr.count() == 1 &&
                            !cr.saw_msg_stack() &&
                            cr.reason_for(id) == "frame assembly timeout" &&
                            s.stats().aborted.load() == 1 &&
                            s.stats().frame_assembly_timeouts.load() == 1 &&
                            msg_calls.load() == 0 &&
                            s.ring_status().business_rx_submitted ==
                                rx_sub_held &&
                            s.ring_status().business_rx_cancel_submitted ==
                                1 &&
                            s.ring_status().unexpected_cqes == 0 &&
                            s.is_running(),
                        (std::string(m.name) +
                         ": callback once off stack, reason kept, no new RX "
                         "spin, no handler dispatch on retire")
                            .c_str());
        p.close();
        release_rx_tx_holds();
        expect_clean_ring_stop(s, m.name);
    }
}

void case_rx_cancel_target_matrix() {
    std::printf("case 1: RX cancel / target arrival-order matrix and "
                "unexpected -ECANCELED fault [simulated_ok] (I6, V07)\n");
    const rx_matrix_spec specs[] = {
        // (a) Target -ECANCELED before cancel 0: cancel CQE then finishes.
        {"target -ECANCELED then cancel 0", 0, -ECANCELED, true, 0},
        // (b) Cancel -EALREADY first, then late target +16 real bytes.
        {"cancel -EALREADY then late target +16", -EALREADY, 16, false, 16},
        // (c) Cancel -ENOENT (target completing race) then target +16.
        {"cancel -ENOENT then target +16", -ENOENT, 16, false, 16},
        // (d) Cancel 0 first, then target -EAGAIN: 0 RX bytes, no spin.
        {"cancel 0 then target -EAGAIN", 0, -EAGAIN, false, 0},
    };
    for (const auto& m : specs) run_rx_matrix_one(m);

    // Also explicit cancel 0 -> target +16 (hit race completing positive).
    {
        const rx_matrix_spec m =
            {"cancel 0 then target +16 race", 0, 16, false, 16};
        run_rx_matrix_one(m);
    }

    // (e) Unexpected -ECANCELED on a live, non-cancelled connection (§3.4):
    // close_conn("recv error", false), abort and NO infinite RX resubmit.
    std::printf("  matrix sub-case [simulated_ok]: unexpected -ECANCELED on "
                "live connection\n");
    {
        set_sim_mode();
        auto cfg = h_cfg(1);
        multi_reactor_server s(cfg);
        std::atomic<uint64_t> msg_calls{0};
        attach_echo_handler(s, &msg_calls);
        close_record cr;
        s.set_close_handler([&cr](uint64_t id, const std::string&,
                                  const char* reason) {
            cr.note(id, reason != nullptr ? reason : "");
        });
        if (!expect_h_started(s, "unexpected-ECANCELED")) return;

        policy::set_business_rx_hold(true);
        policy::queue_business_rx_result(-ECANCELED);
        harness::peer p;
        harness::expect(static_cast<bool>(p.connect(s.port())),
                        "unexpected-ECANCELED: client connected");
        harness::expect(static_cast<bool>(
                            p.send(industrial::frame_type::DATA, "ec", 2)),
                        "unexpected-ECANCELED: request sent");
        std::vector<uint64_t> toks;
        harness::expect(wait_until([&]() {
                            return outstanding_rx_tokens(&toks) == 1;
                        }, 2000),
                        "unexpected-ECANCELED: one RX target outstanding");
        // Do NOT use scripted queue + hold release race: queue was armed
        // before target existed, so release_business_rx consumes it now.
        (void)policy::release_business_rx(1);
        const bool closed = wait_until(
            [&]() {
                return cr.count() == 1 && s.connection_count() == 0 &&
                       cr.last_close_reason() == "recv error";
            },
            2000);
        harness::expect(closed && s.stats().aborted.load() == 1 &&
                            msg_calls.load() == 0,
                        "unexpected-ECANCELED: fault close reason 'recv "
                        "error' and abort");
        const uint64_t sub_at_close =
            s.ring_status().business_rx_submitted;
        std::this_thread::sleep_for(std::chrono::milliseconds(200));
        harness::expect(cr.count() == 1 && !cr.saw_msg_stack() &&
                            s.ring_status().business_rx_submitted ==
                                sub_at_close &&
                            s.ring_status().business_rx_submitted == 1 &&
                            s.is_running(),
                        "unexpected-ECANCELED: no infinite RX resubmit loop "
                        "over 200ms");
        p.close();
        release_rx_tx_holds();
        expect_ring_lifecycle_clean(s, "unexpected-ECANCELED");
    }
}

// ---- 2. C-3/C4 RX reverse order + fd reuse + stale/dup/foreign tokens ------

void case_rx_retire_fd_reuse_and_tokens() {
    std::printf("case 2: C-3/C4 RX reverse order (+n target before -EALREADY "
                "cancel), fd reuse, stale/duplicate/foreign tokens "
                "[simulated_ok] (I2, I6)\n");
    {
        set_sim_mode();
        auto cfg = h_cfg(1);
        cfg.frame_assembly_timeout_ms = 700;
        multi_reactor_server s(cfg);
        attach_echo_handler(s);
        close_record cr;
        s.set_close_handler([&cr](uint64_t id, const std::string&,
                                  const char* reason) {
            cr.note(id, reason != nullptr ? reason : "");
        });
        if (!expect_h_started(s, "c3-rx-reverse")) return;

        harness::peer p1;
        uint64_t id1 = 0;
        uint64_t t1 = 0;
        if (!arm_held_rx_with_partial_frame(s, p1, 64, &id1, &t1,
                                            "c3-rx-reverse")) {
            release_rx_tx_holds();
            s.stop();
            return;
        }
        const uint16_t p1_cport = local_port_of(p1.fd());
        const int srv_fd1 = server_fd_for_peer(s.port(), p1.fd(), 2000);
        harness::expect(srv_fd1 >= 0, "c3-rx-reverse: found server fd of p1");

        // Target +16 must wait behind a held cancel CQE before close runs.
        policy::set_business_rx_cancel_hold(true);
        policy::queue_business_rx_cancel_result(-EALREADY);
        harness::expect(wait_until(
                            [&]() {
                                return s.ring_status()
                                           .business_rx_cancel_submitted ==
                                       1;
                            },
                            2000),
                        "c3-rx-reverse: cancel SQE issued for held RX");

        const uint64_t rx_sub_held =
            s.ring_status().business_rx_submitted;
        const uint64_t rx_cqe_1 = s.ring_status().business_rx_cqes;
        harness::expect(policy::inject_business_rx_cqe(t1, 16),
                        "c3-rx-reverse: target +16 injected first");
        const bool target_done_first = wait_until(
            [&]() {
                return s.ring_status().business_rx_cqes == rx_cqe_1 + 1 &&
                       s.stats().bytes_recv.load() == 32 &&
                       s.ring_status().business_rx_cancel_cqes == 0 &&
                       cr.count_for(id1) == 0;
            },
            2000);
        harness::expect(target_done_first &&
                            s.connection_count() == 1 &&
                            find_server_fd(s.port(), p1_cport) == srv_fd1 &&
                            !policy::inject_business_rx_cqe(t1, 16),
                        "c3-rx-reverse: +16 committed receive fact but slot, "
                        "fd and close held until cancel CQE");
        // Deliver the scripted -EALREADY cancel CQE now.
        policy::set_business_rx_cancel_hold(false);
        const bool all_done = wait_until(
            [&]() {
                return s.ring_status().business_rx_cancel_cqes == 1 &&
                       cr.count_for(id1) == 1 &&
                       s.connection_count() == 0;
            },
            2000);
        harness::expect(all_done &&
                            cr.count() == 1 &&
                            !cr.saw_msg_stack() &&
                            cr.reason_for(id1) == "frame assembly timeout" &&
                            s.stats().aborted.load() == 1 &&
                            s.stats().bytes_recv.load() == 32 &&
                            s.ring_status().business_rx_submitted ==
                                rx_sub_held &&
                            s.ring_status().business_rx_cancel_submitted ==
                                1 &&
                            s.ring_status().unexpected_cqes == 0,
                        "c3-rx-reverse: one close after both CQEs, no new RX, "
                        "16 B receive fact recorded");
        harness::expect(static_cast<bool>(
                            p1.expect_close(harness::close_kind::rst, 1000)),
                        "c3-rx-reverse: peer observed RST from abort close");

        // Integer fd reuse on the SAME server instance. Keep business_rx_hold
        // false so any retry teardown closes promptly; exact fd reuse is
        // established by dummy-fd blockers rather than a probabilistic race.
        policy::set_business_rx_hold(false);
        p1.close();
        harness::expect(server_fd_gone(s.port(), p1_cport, 2000),
                        "c3-rx-reverse: p1 server socket fd released");
        raw_fd_guard p2g;
        const bool reused =
            connect_client_reusing_server_fd(s.port(), srv_fd1, &p2g.fd);
        const int p2_fd = p2g.fd;
        harness::expect(reused,
                        "c3-rx-reverse: new connection reused old integer fd",
                        "old_fd=" + std::to_string(srv_fd1) +
                            " reused=" + std::to_string(reused ? 1 : 0));
        const int srv_fd2 = reused
                                ? server_fd_for_peer(s.port(), p2_fd, 2000)
                                : -1;
        harness::expect(srv_fd2 == srv_fd1 && srv_fd2 >= 0,
                        "c3-rx-reverse: server socket fd equals old fd",
                        "old_fd=" + std::to_string(srv_fd1) +
                            " new_fd=" + std::to_string(srv_fd2));

        harness::expect(wait_until(
                            [&]() {
                                return s.connection_count() == 1 &&
                                       s.connection_ids().size() == 1;
                            },
                            2000),
                        "c3-rx-reverse: conn 2 admitted on server");
        uint64_t id2 = 0;
        for (int k = 0; k < 20 && id2 == 0; ++k) {
            const std::vector<uint64_t> ids2 = s.connection_ids();
            if (ids2.size() == 1) id2 = ids2[0];
            else std::this_thread::sleep_for(std::chrono::milliseconds(2));
        }
        harness::expect(id2 != 0 && id2 != id1 && cr.count_for(id2) == 0 &&
                            s.stats().bytes_recv.load() == 32,
                        "c3-rx-reverse: conn 2 has own id and clean baseline");

        // Held RX target t2 on conn 2 (generation advanced, token != t1).
        policy::set_business_rx_hold(true);
        const auto wire12 = wire_frame(kReply12, kReply12Len);
        harness::expect(p2_fd >= 0 &&
                            send_all_fd(p2_fd, wire12.data(), wire12.size()),
                        "c3-rx-reverse: p2 baseline request sent");
        std::vector<uint64_t> toks2;
        harness::expect(wait_until(
                            [&]() {
                                return outstanding_rx_tokens(&toks2) == 1 &&
                                       toks2[0] != t1 &&
                                       (toks2[0] >> 48) == 0x2000ULL;
                            },
                            2000),
                        "c3-rx-reverse: conn 2 fresh RX token outstanding");
        if (toks2.empty()) {
            release_rx_tx_holds();
            s.stop();
            return;
        }
        const uint64_t t2 = toks2[0];
        harness::expect(t2 != t1, "c3-rx-reverse: token generation advanced");

        const uint64_t u0 = s.ring_status().unexpected_cqes;
        const uint64_t rx_cqe_base = s.ring_status().business_rx_cqes;
        harness::expect(policy::inject_raw_cqe(t1, 4096),
                        "c3-rx-reverse: raw stale t1 injected");
        harness::expect(!policy::inject_business_rx_cqe(t1, 16),
                        "c3-rx-reverse: business inject rejects retired t1");
        harness::expect(wait_until(
                            [&]() {
                                return s.ring_status().unexpected_cqes ==
                                       u0 + 1;
                            },
                            2000),
                        "c3-rx-reverse: stale t1 counted unexpected");
        std::this_thread::sleep_for(std::chrono::milliseconds(40));
        harness::expect(s.ring_status().unexpected_cqes == u0 + 1 &&
                            s.ring_status().business_rx_cqes == rx_cqe_base &&
                            s.stats().bytes_recv.load() == 32 &&
                            cr.count_for(id2) == 0 &&
                            s.connection_count() == 1,
                        "c3-rx-reverse: stale +4096 CQE never touched conn 2");

        // Conn 2's own held target still completes and echoes normally.
        harness::expect(policy::inject_business_rx_cqe(t2, 20),
                        "c3-rx-reverse: injected conn 2 RX target +20");
        std::vector<uint8_t> got_wire12;
        harness::expect(read_exact_now(p2_fd, kWireReply12, 2000,
                                       &got_wire12) &&
                            got_wire12 == wire12,
                        "c3-rx-reverse: conn 2 echoed 12 B reply from +20 RX");
        harness::expect(wait_until(
                            [&]() {
                                const ring_status st = s.ring_status();
                                return st.business_rx_cqes == rx_cqe_base + 1 &&
                                       st.business_rx_submitted ==
                                           st.business_rx_cqes &&
                                       s.stats().bytes_recv.load() == 52 &&
                                       st.unexpected_cqes == u0 + 1;
                            },
                            2000) &&
                            cr.count_for(id2) == 0,
                        "c3-rx-reverse: conn 2 RX accounting exact and "
                        "quiesced on cold LT");

        // Duplicate CQE of completed t2 is rejected, not double-counted.
        harness::expect(policy::inject_raw_cqe(t2, 20),
                        "c3-rx-reverse: duplicate t2 raw CQE injected");
        harness::expect(wait_until(
                            [&]() {
                                return s.ring_status().unexpected_cqes ==
                                       u0 + 2;
                            },
                            2000),
                        "c3-rx-reverse: duplicate counted unexpected");
        std::this_thread::sleep_for(std::chrono::milliseconds(30));
        harness::expect(s.ring_status().business_rx_cqes == rx_cqe_base + 1 &&
                            s.stats().bytes_recv.load() == 52 &&
                            cr.count_for(id2) == 0,
                        "c3-rx-reverse: duplicate did not double-account RX");

        const uint64_t junk_tokens[] = {
            (0x2000ULL << 48) | 0xDEADBEEFULL,  // RX target kind, bad gen/idx
            (0x2001ULL << 48) | 0xDEADBEEFULL,  // RX cancel kind, bad record
            0x9999000000000001ULL,  // unknown top kind
            0x50520004ULL,          // pre-check token outside pre-check
            0ULL                    // zero token is never legal business
        };
        const int junk_res[] = {16, 0, -EPIPE, 0, 1};
        bool pushed_all = true;
        for (size_t i = 0; i < 5; ++i) {
            if (!policy::inject_raw_cqe(junk_tokens[i], junk_res[i]))
                pushed_all = false;
        }
        harness::expect(pushed_all &&
                            !policy::inject_business_rx_cqe(
                                (0x2000ULL << 48) | 0xDEADBEEFULL, 10),
                        "c3-rx-reverse: junk raw pushed, business inject "
                        "rejects unknown RX token");
        harness::expect(wait_until(
                            [&]() {
                                return s.ring_status().unexpected_cqes ==
                                       u0 + 7;
                            },
                            2000),
                        "c3-rx-reverse: all 5 foreign tokens unexpected");

        (void)policy::write_spurious_cq_wakeups();
        (void)policy::write_spurious_cq_wakeups();
        const uint64_t sub_idle = s.ring_status().business_rx_submitted;
        std::this_thread::sleep_for(std::chrono::milliseconds(50));
        harness::expect(s.ring_status().unexpected_cqes == u0 + 7 &&
                            s.ring_status().business_rx_cqes ==
                                rx_cqe_base + 1 &&
                            s.ring_status().business_rx_submitted ==
                                sub_idle &&
                            s.stats().epipe_writes.load() == 0 &&
                            s.stats().reactor_failures.load() == 0 &&
                            cr.count_for(id2) == 0 &&
                            s.connection_count() == 1,
                        "c3-rx-reverse: spurious wakeups add 0 CQEs and idle "
                        "H does not spin");

        policy::set_business_rx_hold(false);
        const auto wire_after = wire_frame("after", 5);
        harness::expect(p2_fd >= 0 &&
                            send_all_fd(p2_fd, wire_after.data(),
                                        wire_after.size()),
                        "c3-rx-reverse: post-junk request sent");
        std::vector<uint8_t> got_after;
        harness::expect(read_exact_now(p2_fd, wire_after.size(), 2000,
                                       &got_after) &&
                            got_after == wire_after,
                        "c3-rx-reverse: reused-fd echo healthy after junk");

        p2g.close();
        release_rx_tx_holds();
        expect_clean_ring_stop(s, "c3-rx-reverse", u0 + 7);
    }
}

// ---- 3. RX SQ-full (fail_get_sqe), EAGAIN submit retry and mixed SQ -------
//         unsub ordering on small rings (V07, I7).

void run_mixed_unsub_storm(bool simulated);

std::string make_echo_payload(uint64_t seq) {
    return "E" + std::to_string(seq) + ":" +
           std::string(static_cast<size_t>(seq % 17), 'a');
}

std::string make_push_payload(uint64_t seq) {
    return "P" + std::to_string(seq) + ":" +
           std::string(static_cast<size_t>((seq * 3) % 23), 'p');
}

void case_rx_sq_full_and_submit_recovery() {
    std::printf("case 3: RX fail_get_sqe deferral, EAGAIN submit retry and "
                "mixed TX/RX unsub interleave (V07, I7)\n");
    // 3a. SQ full fail_get_sqe: defer without sync fallback and without LT
    //     busy spin while client's bytes stay unread in kernel; then recover.
    std::printf("  3a [simulated_ok]: fail_get_sqe deferral and recovery\n");
    {
        set_sim_mode();
        auto cfg = h_cfg(1);
        multi_reactor_server s(cfg);
        std::atomic<uint64_t> msg_calls{0};
        attach_echo_handler(s, &msg_calls);
        close_record cr;
        s.set_close_handler([&cr](uint64_t id, const std::string&,
                                  const char* reason) {
            cr.note(id, reason != nullptr ? reason : "");
        });
        if (!expect_h_started(s, "rx-sq-full")) return;

        harness::peer p;
        harness::expect(static_cast<bool>(p.connect(s.port())),
                        "rx-sq-full: client connected");
        harness::expect(wait_until([&]() {
                            return s.connection_count() == 1 &&
                                   policy::business_rx_tokens(nullptr, 0) ==
                                       0;
                        }, 2000),
                        "rx-sq-full: admitted and idle");

        policy::fail_get_sqe.store(true, std::memory_order_relaxed);
        const uint64_t g0 = policy::get_sqe_calls.load();
        const uint64_t pr0 = policy::prep_recv_calls.load();
        const uint64_t sub0 = s.ring_status().business_rx_submitted;
        harness::expect(static_cast<bool>(
                            p.send(industrial::frame_type::DATA, "hello", 5)),
                        "rx-sq-full: request sent");
        harness::expect(wait_until(
                            [&]() {
                                return policy::get_sqe_calls.load() > g0;
                            },
                            2000),
                        "rx-sq-full: owner attempted get_sqe");

        const uint64_t ga = policy::get_sqe_calls.load();
        uint64_t max_rx_sub_during = 0;
        size_t client_bytes_during = 0;
        for (int i = 0; i < 40; ++i) {
            max_rx_sub_during = std::max(
                max_rx_sub_during,
                s.ring_status().business_rx_submitted);
            client_bytes_during += recv_available_now(p.fd(), nullptr);
            std::this_thread::sleep_for(std::chrono::milliseconds(5));
        }
        const uint64_t gb = policy::get_sqe_calls.load();
        harness::expect(gb - ga < 500 && max_rx_sub_during == sub0 &&
                            policy::prep_recv_calls.load() == pr0 &&
                            client_bytes_during == 0 &&
                            s.stats().bytes_recv.load() == 0 &&
                            msg_calls.load() == 0 &&
                            s.is_running() && cr.count() == 0,
                        "rx-sq-full: bounded get_sqe retries, no prep, no "
                        "sync read fallback and no LT spin",
                        "get_sqe delta 200ms=" + std::to_string(gb - ga) +
                            " rx_sub=" +
                            std::to_string(max_rx_sub_during));

        policy::fail_get_sqe.store(false, std::memory_order_relaxed);
        harness::frame f;
        harness::expect(static_cast<bool>(p.expect_frame(&f, 2000)) &&
                            f.payload.size() == 5 &&
                            std::memcmp(f.payload.data(), "hello", 5) == 0,
                        "rx-sq-full: deferred RX recovered and echoed");
        harness::expect(wait_until(
                            [&]() {
                                const ring_status st = s.ring_status();
                                return st.business_rx_submitted == sub0 + 1 &&
                                       st.business_rx_cqes == sub0 + 1 &&
                                       st.business_tx_cqes > 0 &&
                                       s.stats().bytes_recv.load() == 13 &&
                                       st.unexpected_cqes == 0;
                            },
                            2000) &&
                            msg_calls.load() == 1 && cr.count() == 0,
                        "rx-sq-full: exact single RX after recovery");
        std::vector<uint8_t> extra;
        std::this_thread::sleep_for(std::chrono::milliseconds(40));
        harness::expect(recv_available_now(p.fd(), &extra) == 0,
                        "rx-sq-full: no duplicate reply bytes");

        p.close();
        release_rx_tx_holds();
        expect_clean_ring_stop(s, "rx-sq-full");
    }

    // 3b. fail_submit_errno = EAGAIN on submit_recv: SQE already prepped once
    //     must stay in unsub ring and retry submit without re-prep or dup.
    std::printf("  3b [simulated_ok]: RX submit EAGAIN retry without "
                "re-prep\n");
    {
        set_sim_mode();
        auto cfg = h_cfg(1);
        multi_reactor_server s(cfg);
        std::atomic<uint64_t> msg_calls{0};
        attach_echo_handler(s, &msg_calls);
        close_record cr;
        s.set_close_handler([&cr](uint64_t id, const std::string&,
                                  const char* reason) {
            cr.note(id, reason != nullptr ? reason : "");
        });
        if (!expect_h_started(s, "rx-submit-eagain")) return;

        harness::peer p;
        harness::expect(static_cast<bool>(p.connect(s.port())),
                        "rx-eagain: client connected");
        harness::expect(wait_until([&]() {
                            return s.connection_count() == 1 &&
                                   policy::business_rx_tokens(nullptr, 0) ==
                                       0;
                        }, 2000),
                        "rx-eagain: admitted and idle");
        harness::expect(!policy::submit_fail_used.load(),
                        "rx-eagain: submit_fail_used clean before arming");

        policy::fail_submit_on_stage.store(policy::submit_recv,
                                           std::memory_order_relaxed);
        const uint64_t pr0 = policy::prep_recv_calls.load();
        const uint64_t sub0 = s.ring_status().business_rx_submitted;
        const uint64_t cqe0 = s.ring_status().business_rx_cqes;
        policy::fail_submit_errno.store(EAGAIN, std::memory_order_relaxed);

        harness::expect(static_cast<bool>(
                            p.send(industrial::frame_type::DATA, "retry", 5)),
                        "rx-eagain: request sent");
        harness::frame f;
        harness::expect(static_cast<bool>(p.expect_frame(&f, 2000)) &&
                            f.payload.size() == 5 &&
                            std::memcmp(f.payload.data(), "retry", 5) == 0 &&
                            policy::submit_fail_used.load(),
                        "rx-eagain: submit EAGAIN fired once and retry "
                        "delivered exact reply");
        harness::expect(wait_until(
                            [&]() {
                                const ring_status st = s.ring_status();
                                return st.business_rx_submitted == sub0 + 1 &&
                                       st.business_rx_cqes == cqe0 + 1 &&
                                       policy::prep_recv_calls.load() ==
                                           pr0 + 1 &&
                                       s.stats().bytes_recv.load() == 13 &&
                                       st.unexpected_cqes == 0;
                            },
                            2000) &&
                            msg_calls.load() == 1 && cr.count() == 0,
                        "rx-eagain: prep_recv called exactly once and "
                        "business_rx counters moved by 1");
        const uint64_t pr_end = policy::prep_recv_calls.load();
        std::vector<uint8_t> extra;
        std::this_thread::sleep_for(std::chrono::milliseconds(50));
        harness::expect(policy::prep_recv_calls.load() == pr_end &&
                            recv_available_now(p.fd(), &extra) == 0,
                        "rx-eagain: no re-prep or trailing duplicate bytes");

        p.close();
        release_rx_tx_holds();
        expect_clean_ring_stop(s, "rx-eagain");
    }

    // 3c. Mixed TX/RX on one reactor with tiny 8-entry SQ ring: unified
    //     unsub_ring_ tags must never cross-set sq_submitted on TX vs RX.
    //     Simulated run also injects one EAGAIN submit failure on TX SQEs and
    //     one on RX SQEs during the mixed storm.
    std::printf("  3c [simulated_ok]: mixed TX/RX storm with EAGAIN submits\n");
    run_mixed_unsub_storm(true);
    std::printf("  3c [real-H]: mixed TX/RX storm on io_uring_entries=8\n");
    run_mixed_unsub_storm(false);
}

void run_mixed_unsub_storm(bool simulated) {
    if (simulated) set_sim_mode();
    else set_real_mode();
    auto cfg = h_cfg(1);
    cfg.io_uring_entries = 8;
    multi_reactor_server s(cfg);
    attach_echo_handler(s);
    close_record cr;
    s.set_close_handler([&cr](uint64_t id, const std::string&,
                              const char* reason) {
        cr.note(id, reason != nullptr ? reason : "");
    });
    const std::string tag = simulated ? "mixed-sim" : "mixed-real";
    if (!expect_h_started(s, tag)) return;

    constexpr int kConns = 8;
    constexpr uint64_t kEchoes = 30;
    constexpr uint64_t kPushes = 15;
    std::atomic<int> connected{0};
    std::atomic<int> client_errors{0};
    std::atomic<bool> go{false};

    std::vector<std::thread> clients;
    for (int t = 0; t < kConns; ++t) {
        clients.emplace_back([&]() {
            harness::peer p;
            if (!p.connect(s.port())) {
                client_errors.fetch_add(1);
                return;
            }
            connected.fetch_add(1);
            while (!go.load(std::memory_order_acquire))
                std::this_thread::sleep_for(std::chrono::milliseconds(1));

            // 5 coalesced 6-frame batches spaced ~1ms apart so multiple H
            // RECVs and TX segments overlap rather than 1 mega-read.
            for (uint64_t r = 0; r < 5; ++r) {
                std::vector<uint8_t> burst;
                for (uint64_t j = 0; j < 6; ++j) {
                    const uint64_t seq = r * 6 + j;
                    const std::string ep = make_echo_payload(seq);
                    const auto w = wire_frame(ep.data(), ep.size());
                    burst.insert(burst.end(), w.begin(), w.end());
                }
                if (!p.send_raw(burst.data(), burst.size())) {
                    client_errors.fetch_add(1);
                    return;
                }
                std::this_thread::sleep_for(std::chrono::milliseconds(1));
            }
            uint64_t echoes = 0;
            uint64_t pushes = 0;
            while (echoes < kEchoes || pushes < kPushes) {
                harness::frame f;
                if (!p.expect_frame(&f, 5000)) {
                    client_errors.fetch_add(1);
                    return;
                }
                const std::string got(f.payload.begin(), f.payload.end());
                if (echoes < kEchoes && got == make_echo_payload(echoes)) {
                    ++echoes;
                } else if (pushes < kPushes &&
                           got == make_push_payload(pushes)) {
                    ++pushes;
                } else {
                    client_errors.fetch_add(1);
                    return;
                }
            }
        });
    }
    harness::expect(wait_until([&]() { return connected.load() == kConns; },
                               3000) &&
                        wait_until(
                            [&]() { return s.connection_count() == kConns; },
                            3000),
                    (tag + ": 8 client connections established").c_str());
    const std::vector<uint64_t> ids = s.connection_ids();

    std::vector<std::thread> pushers;
    for (size_t i = 0; i < ids.size(); ++i) {
        pushers.emplace_back([&, i]() {
            while (!go.load(std::memory_order_acquire))
                std::this_thread::sleep_for(std::chrono::milliseconds(1));
            for (uint64_t j = 0; j < kPushes; ++j) {
                const std::string pp = make_push_payload(j);
                if (s.send_to(ids[i], pp.data(), pp.size()) !=
                    industrial::send_result::ok) {
                    client_errors.fetch_add(1);
                    return;
                }
                std::this_thread::sleep_for(std::chrono::milliseconds(1));
            }
        });
    }

    go.store(true, std::memory_order_release);
    bool fault_tx = true;
    bool fault_rx = true;
    if (simulated) {
        policy::fail_submit_on_stage.store(policy::submit_sendmsg,
                                           std::memory_order_relaxed);
        policy::fail_submit_errno.store(EAGAIN, std::memory_order_relaxed);
        fault_tx = wait_until(
            []() { return policy::submit_fail_used.load(); }, 2000);
        policy::fail_submit_errno.store(0, std::memory_order_relaxed);
        policy::submit_fail_used.store(false, std::memory_order_relaxed);
        policy::fail_submit_on_stage.store(policy::submit_recv,
                                           std::memory_order_relaxed);
        policy::fail_submit_errno.store(EAGAIN, std::memory_order_relaxed);
        fault_rx = wait_until(
            []() { return policy::submit_fail_used.load(); }, 2000);
        policy::fail_submit_errno.store(0, std::memory_order_relaxed);
    }

    for (auto& th : pushers) th.join();
    for (auto& th : clients) th.join();
    harness::expect(client_errors.load() == 0 && fault_tx && fault_rx,
                    (tag + ": all mixed echoes and pushes exact once in "
                     "per-source order").c_str(),
                    "errors=" + std::to_string(client_errors.load()) +
                        " fault_tx=" + std::to_string(fault_tx ? 1 : 0) +
                        " fault_rx=" + std::to_string(fault_rx ? 1 : 0));

    // Clients close their sockets at thread exit -> H peer FIN closes cleanly.
    harness::expect(wait_until(
                        [&]() {
                            const ring_status st = s.ring_status();
                            return s.connection_count() == 0 &&
                                   st.business_rx_cqes > 0 &&
                                   st.business_rx_submitted ==
                                       st.business_rx_cqes &&
                                   st.business_tx_submitted ==
                                       st.business_tx_cqes &&
                                   st.unexpected_cqes == 0 &&
                                   s.stats().bytes_dropped.load() == 0;
                        },
                        5000),
                    (tag + ": H counters reconcile at quiescence with 0 "
                     "unexpected CQEs and 0 dropped bytes").c_str(),
                    st_detail(s.ring_status()));
    harness::expect(cr.count() == kConns && !cr.saw_msg_stack() &&
                        s.stats().reactor_failures.load() == 0,
                    (tag + ": all 8 closes once off handler stack").c_str(),
                    "closes=" + std::to_string(cr.count()));

    release_rx_tx_holds();
    expect_clean_ring_stop(s, tag);
}

// ---- 4. Both RX and TX in flight + retire barrier + FIN eof once ----------

void case_rx_tx_retire_barrier_and_fin() {
    std::printf("case 4: concurrent RX+TX retire barrier ordering and peer FIN "
                "eof_reads once (C4, I1, I4, S05)\n");
    // 4a. Both a held TX target and a held RX target outstanding on one conn;
    //     both cancel CQEs (scripted 0) arrive before either target CQE.
    //     Retirement must wait for each target in turn.
    std::printf("  4a [simulated_ok]: dual-slot retire barrier and C4 "
                "accounting\n");
    {
        set_sim_mode();
        auto cfg = h_cfg(1);
        cfg.write_budget_bytes = 208;  // exact wire size of 200 B payload
        cfg.frame_assembly_timeout_ms = 800;
        multi_reactor_server s(cfg);
        std::atomic<uint64_t> msg_calls{0};
        attach_echo_handler(s, &msg_calls);
        close_record cr;
        s.set_close_handler([&cr](uint64_t id, const std::string&,
                                  const char* reason) {
            cr.note(id, reason != nullptr ? reason : "");
        });
        if (!expect_h_started(s, "dual-retire")) return;

        // Pre-queue cancel scripts 0 for both TX and RX so cancel CQEs settle
        // without finishing either target when retire starts.
        policy::queue_cancel_result(0);
        policy::queue_business_rx_cancel_result(0);
        policy::set_business_tx_hold(true);

        harness::peer p;
        harness::expect(static_cast<bool>(p.connect(s.port())),
                        "dual-retire: client connected");
        uint64_t id = 0;
        harness::expect(wait_until(
                            [&]() {
                                if (s.connection_count() != 1) return false;
                                const std::vector<uint64_t> v =
                                    s.connection_ids();
                                if (v.size() == 1) id = v[0];
                                return id != 0;
                            },
                            2000),
                        "dual-retire: connection id captured");

        const std::string push_payload(200, 'R');
        harness::expect(s.send_to(id, push_payload.data(),
                                  push_payload.size()) ==
                            industrial::send_result::ok,
                        "dual-retire: send_to 200 B accepted");
        std::vector<uint64_t> ttoks;
        harness::expect(wait_until(
                            [&]() {
                                return outstanding_tx_tokens(&ttoks) == 1 &&
                                       s.ring_status()
                                               .business_tx_submitted == 1;
                            },
                            2000),
                        "dual-retire: one TX target held in flight");

        // Commit 16 B partial DATA frame via live RX (hold still false), then
        // hold next RX with more bytes from the client. Socket stays healthy.
        const std::string payload32(32, 'q');
        const std::vector<uint8_t> w = wire_frame(payload32.data(),
                                                  payload32.size());
        harness::expect(static_cast<bool>(p.send_raw(w.data(), 16)),
                        "dual-retire: partial 16 B sent");
        harness::expect(wait_until(
                            [&]() {
                                return s.stats().bytes_recv.load() == 16 &&
                                       policy::business_rx_tokens(nullptr, 0)
                                           == 0;
                            },
                            2000),
                        "dual-retire: 16 B partial frame committed");
        policy::set_business_rx_hold(true);
        std::vector<uint8_t> chunk2(64, 0x7A);
        harness::expect(static_cast<bool>(p.send_raw(chunk2.data(),
                                                     chunk2.size())),
                        "dual-retire: chunk 2 sent");
        std::vector<uint64_t> rtoks;
        harness::expect(wait_until(
                            [&]() {
                                return outstanding_rx_tokens(&rtoks) == 1 &&
                                       outstanding_tx_tokens(nullptr) == 1;
                            },
                            2000),
                        "dual-retire: BOTH RX and TX targets outstanding "
                        "simultaneously");
        const uint64_t rtok = rtoks.empty() ? 0 : rtoks[0];
        const uint64_t ttok = ttoks.empty() ? 0 : ttoks[0];
        harness::expect(rtok != 0 && ttok != 0 && rtok != ttok &&
                            (rtok >> 48) == 0x2000ULL &&
                            (ttok >> 48) == 0x1000ULL,
                        "dual-retire: RX and TX tokens have distinct kinds");
        if (rtok == 0 || ttok == 0) {
            release_rx_tx_holds();
            s.stop();
            return;
        }

        const uint64_t rx_cqe_base = s.ring_status().business_rx_cqes;
        // Both scripted cancel CQEs settle while neither target is done.
        harness::expect(wait_until(
                            [&]() {
                                const ring_status st = s.ring_status();
                                return st.business_rx_cancel_cqes == 1 &&
                                       st.business_cancel_cqes == 1 &&
                                       st.business_rx_cancel_submitted == 1 &&
                                       st.business_cancel_submitted == 1 &&
                                       st.business_rx_cqes == rx_cqe_base &&
                                       st.business_tx_cqes == 0 &&
                                       cr.count_for(id) == 0 &&
                                       s.connection_count() == 1 &&
                                       s.stats().bytes_sent.load() == 0;
                            },
                            2000),
                        "dual-retire: BOTH cancel CQEs settled yet close "
                        "waits for BOTH targets");
        std::this_thread::sleep_for(std::chrono::milliseconds(40));
        harness::expect(cr.count_for(id) == 0 && s.connection_count() == 1,
                        "dual-retire: cancel CQEs never finalize targets");

        // Release TX target first (+100 of 208 B): bytes really sent on wire,
        // TX slot can release, but RX slot still bars close and discard.
        harness::expect(policy::inject_business_tx_cqe(ttok, 100),
                        "dual-retire: TX target +100 injected");
        const bool tx_half_ok = wait_until(
            [&]() {
                return s.ring_status().business_tx_cqes == 1 &&
                       s.ring_status().business_rx_cqes == rx_cqe_base &&
                       s.stats().bytes_sent.load() == 100 &&
                       s.stats().bytes_dropped.load() == 0 &&
                       cr.count_for(id) == 0 &&
                       s.connection_count() == 1;
            },
            2000);
        std::vector<uint8_t> got100;
        const std::vector<uint8_t> full_wire =
            wire_frame(push_payload.data(), push_payload.size());
        const bool read100 = read_exact_now(p.fd(), 100, 1000, &got100);
        harness::expect(tx_half_ok && read100 &&
                            std::equal(got100.begin(), got100.end(),
                                       full_wire.begin()),
                        "dual-retire: TX +100 sent on wire, close still "
                        "blocked by outstanding RX target");
        std::this_thread::sleep_for(std::chrono::milliseconds(30));
        harness::expect(cr.count_for(id) == 0 && s.connection_count() == 1 &&
                            s.stats().bytes_dropped.load() == 0,
                        "dual-retire: no premature finalize or discard while "
                        "RX target pending");

        // Release RX target (+32 real bytes from kernel): positive RX during
        // retire commits receive fact without business parse/dispatch, then
        // both slots done -> finalize once, discard remaining 108 B of wbuf.
        harness::expect(policy::inject_business_rx_cqe(rtok, 32),
                        "dual-retire: RX target +32 injected");
        const bool fin_done = wait_until(
            [&]() {
                return cr.count_for(id) == 1 &&
                       s.connection_count() == 0 &&
                       s.stats().bytes_recv.load() == 48 &&
                       s.stats().bytes_sent.load() == 100 &&
                       s.stats().bytes_dropped.load() == 108 &&
                       s.ring_status().business_rx_cqes == rx_cqe_base + 1;
            },
            2000);
        harness::expect(fin_done &&
                            s.stats().bytes_sent.load() +
                                    s.stats().bytes_dropped.load() == 208 &&
                            msg_calls.load() == 0 &&
                            s.stats().frames_recv.load() == 0 &&
                            s.stats().aborted.load() == 1 &&
                            cr.count() == 1 && !cr.saw_msg_stack() &&
                            cr.reason_for(id) == "frame assembly timeout" &&
                            s.ring_status().unexpected_cqes == 0,
                        "dual-retire: exact C4 conservation (100 sent + 108 "
                        "dropped = 208, 48 B recv fact, 0 handler frames, "
                        "1 close off stack)");
        harness::expect(static_cast<bool>(
                            p.expect_close(harness::close_kind::rst, 1000)),
                        "dual-retire: peer observed RST after barrier close");

        p.close();
        release_rx_tx_holds();
        expect_clean_ring_stop(s, "dual-retire");
    }

    // 4b. Peer FIN consumed exactly once: eof_reads stays 1 across spurious CQ
    //     eventfd wakeups, wbuf already drained before FIN, close once.
    std::printf("  4b [simulated_ok]: peer FIN eof_reads==1 and no HUP spin\n");
    {
        set_sim_mode();
        auto cfg = h_cfg(1);
        multi_reactor_server s(cfg);
        attach_echo_handler(s);
        close_record cr;
        s.set_close_handler([&cr](uint64_t id, const std::string&,
                                  const char* reason) {
            cr.note(id, reason != nullptr ? reason : "");
        });
        if (!expect_h_started(s, "eof-once")) return;

        harness::peer p;
        harness::expect(static_cast<bool>(p.connect(s.port())),
                        "eof-once: client connected");
        harness::expect(static_cast<bool>(
                            p.send(industrial::frame_type::DATA, kReply12,
                                   kReply12Len)),
                        "eof-once: request sent");
        harness::frame f;
        harness::expect(static_cast<bool>(p.expect_frame(&f, 2000)) &&
                            f.payload.size() == kReply12Len &&
                            std::memcmp(f.payload.data(), kReply12,
                                        kReply12Len) == 0,
                        "eof-once: full reply echoed before FIN");
        (void)::shutdown(p.fd(), SHUT_WR);

        harness::expect(wait_until(
                            [&]() {
                                return s.stats().eof_reads.load() == 1 &&
                                       cr.count() == 1 &&
                                       s.connection_count() == 0 &&
                                       s.stats().closed.load() == 1;
                            },
                            2000),
                        "eof-once: peer EOF consumed once and closed once");
        for (int i = 0; i < 10; ++i)
            (void)policy::write_spurious_cq_wakeups();
        std::this_thread::sleep_for(std::chrono::milliseconds(100));
        harness::expect(s.stats().eof_reads.load() == 1 &&
                            cr.count() == 1 && !cr.saw_msg_stack() &&
                            s.stats().aborted.load() == 0 &&
                            s.ring_status().unexpected_cqes == 0 &&
                            s.ring_status().business_rx_submitted ==
                                s.ring_status().business_rx_cqes,
                        "eof-once: eof_reads stays 1 after spurious CQ "
                        "wakeups, no FIN LT spin, graceful FIN");
        harness::expect(static_cast<bool>(
                            p.expect_close(harness::close_kind::fin, 1000)),
                        "eof-once: client observed orderly server FIN");

        p.close();
        release_rx_tx_holds();
        expect_clean_ring_stop(s, "eof-once");
    }
}

// ---- 5. V08 stop() with pending RX (and TX), callback stop, real flood -----

void case_rx_stop_simulated_variants() {
    std::printf("  5a [simulated_ok]: stop() with both RX and TX targets held "
                "drains via cancel pump\n");
    {
        set_sim_mode();
        auto cfg = h_cfg(1);
        multi_reactor_server s(cfg);
        std::atomic<uint64_t> msg_calls{0};
        attach_echo_handler(s, &msg_calls);
        close_record cr;
        s.set_close_handler([&cr](uint64_t id, const std::string&,
                                  const char* reason) {
            cr.note(id, reason != nullptr ? reason : "");
        });
        if (!expect_h_started(s, "sim-stop-rx-hold")) return;

        policy::set_business_tx_hold(true);
        std::vector<harness::peer> peers(3);
        for (auto& p : peers) {
            harness::expect(static_cast<bool>(p.connect(s.port())),
                            "sim-stop-rx-hold: peer connected");
        }
        harness::expect(wait_until(
                            [&]() {
                                return s.connection_count() == 3 &&
                                       s.connection_ids().size() == 3;
                            },
                            2000),
                        "sim-stop-rx-hold: 3 conns admitted");
        const std::vector<uint64_t> ids = s.connection_ids();
        for (uint64_t id : ids)
            (void)s.send_to(id, "push", 4);
        harness::expect(wait_until([&]() {
                            return policy::business_tx_tokens(nullptr, 0) ==
                                   3;
                        }, 2000),
                        "sim-stop-rx-hold: 3 TX targets held");

        policy::set_business_rx_hold(true);
        for (auto& p : peers)
            (void)p.send(industrial::frame_type::DATA, "req", 3);
        harness::expect(wait_until([&]() {
                            return policy::business_rx_tokens(nullptr, 0) ==
                                   3;
                        }, 2000),
                        "sim-stop-rx-hold: 3 RX targets held simultaneously");

        const auto t0 = std::chrono::steady_clock::now();
        s.stop();
        const int64_t stop_ms = std::chrono::duration_cast<
            std::chrono::milliseconds>(std::chrono::steady_clock::now() -
                                       t0).count();
        const ring_status st = s.ring_status();
        harness::expect(stop_ms < 3000 && !s.is_running() &&
                            s.connection_count() == 0 &&
                            st.live_rings == 0 &&
                            st.live_cq_eventfds == 0 &&
                            st.total_ring_opens == st.total_ring_closes &&
                            policy::open_handles.load() == 0 &&
                            st.unexpected_cqes == 0 &&
                            st.business_rx_submitted == 3 &&
                            st.business_rx_cqes == 3 &&
                            st.business_rx_cancel_submitted == 3 &&
                            st.business_rx_cancel_cqes == 3 &&
                            cr.count() == 3 && !cr.saw_msg_stack() &&
                            msg_calls.load() == 0,
                        "sim-stop-rx-hold: cancel pump unsticks business_rx_"
                        "hold, retires both directions, exact ledger, 0 "
                        "handler calls",
                        st_detail(st) + " stop_ms=" +
                            std::to_string(stop_ms) + " closes=" +
                            std::to_string(cr.count()));
        for (auto& p : peers) p.close();
        s.stop();
    }

    std::printf("  5b [simulated_ok]: held RX cancel knob blocks retire until "
                "release_business_rx_cancel\n");
    {
        set_sim_mode();
        auto cfg = h_cfg(1);
        cfg.frame_assembly_timeout_ms = 600;
        multi_reactor_server s(cfg);
        attach_echo_handler(s);
        close_record cr;
        s.set_close_handler([&cr](uint64_t id, const std::string&,
                                  const char* reason) {
            cr.note(id, reason != nullptr ? reason : "");
        });
        if (!expect_h_started(s, "rx-cancel-hold")) return;

        policy::set_business_rx_cancel_hold(true);
        harness::peer p;
        uint64_t id = 0;
        uint64_t t1 = 0;
        if (!arm_held_rx_with_partial_frame(s, p, 64, &id, &t1,
                                            "rx-cancel-hold")) {
            release_rx_tx_holds();
            s.stop();
            return;
        }
        harness::expect(wait_until(
                            [&]() {
                                return s.ring_status()
                                           .business_rx_cancel_submitted ==
                                       1;
                            },
                            2000),
                        "rx-cancel-hold: cancel SQE submitted");
        const uint64_t rx_cqe_base = s.ring_status().business_rx_cqes;
        std::this_thread::sleep_for(std::chrono::milliseconds(60));
        harness::expect(s.ring_status().business_rx_cancel_cqes == 0 &&
                            s.ring_status().business_rx_cqes == rx_cqe_base &&
                            cr.count_for(id) == 0 &&
                            s.connection_count() == 1 &&
                            policy::business_rx_tokens(nullptr, 0) == 1,
                        "rx-cancel-hold: held RX cancel blocks retirement "
                        "and leaves target outstanding");
        (void)t1;

        // No script queued: release runs exec_cancel -> target -ECANCELED +
        // cancel 0 even though business_rx_hold is still true.
        policy::set_business_rx_cancel_hold(false);
        harness::expect(wait_until(
                            [&]() {
                                return s.ring_status()
                                           .business_rx_cancel_cqes == 1 &&
                                       s.ring_status().business_rx_cqes ==
                                           rx_cqe_base + 1 &&
                                       cr.count_for(id) == 1 &&
                                       s.connection_count() == 0;
                            },
                            2000) &&
                            !cr.saw_msg_stack() &&
                            s.ring_status().unexpected_cqes == 0 &&
                            s.stats().aborted.load() == 1,
                        "rx-cancel-hold: exec_cancel finished held target "
                        "independently of business_rx_hold");

        p.close();
        release_rx_tx_holds();
        expect_clean_ring_stop(s, "rx-cancel-hold");
    }
}

void case_rx_stop_real_variants() {
    // 5c. stop() directly inside close_handler (off handler stack) during H
    //     traffic on real kernel: requests stop without deadlock.
    std::printf("  5c [real-H]: close callback calls s.stop() under load\n");
    {
        set_real_mode();
        auto cfg = h_cfg(4);
        cfg.io_uring_entries = 64;
        multi_reactor_server s(cfg);
        const std::string big(16 * 1024, 'b');
        s.set_message_handler([&s, big](uint64_t id, const uint8_t*,
                                        size_t) {
            (void)s.send_to(id, big.data(), big.size());
        });
        std::atomic<bool> fired{false};
        close_record cr;
        s.set_close_handler([&s, &fired, &cr](uint64_t id, const std::string&,
                                              const char* reason) {
            cr.note(id, reason != nullptr ? reason : "");
            bool expected = false;
            if (fired.compare_exchange_strong(expected, true)) {
                s.stop();  // from callback: requests stop and returns
            }
        });
        if (!expect_h_started(s, "close-cb-stop-H")) return;

        std::vector<harness::peer> peers(6);
        for (size_t i = 0; i < peers.size(); ++i) {
            if (static_cast<bool>(peers[i].connect(s.port())))
                (void)peers[i].send(industrial::frame_type::DATA, "go", 2);
        }
        harness::expect(wait_until(
                            [&]() {
                                return s.stats().accepted.load() >= 6 &&
                                       s.stats().frames_recv.load() >= 6 &&
                                       s.ring_status().business_rx_cqes > 0 &&
                                       s.ring_status().business_tx_cqes > 0;
                            },
                            2000),
                        "close-cb-stop-H: H traffic flowing before abort");
        (void)send_bad_magic(peers[0]);
        harness::expect(wait_until([&]() { return !s.is_running(); }, 3000),
                        "close-cb-stop-H: callback stop requested shutdown");
        const auto t0 = std::chrono::steady_clock::now();
        s.stop();
        const int64_t stop_ms = std::chrono::duration_cast<
            std::chrono::milliseconds>(std::chrono::steady_clock::now() -
                                       t0).count();
        for (auto& pr : peers) pr.close();
        harness::expect(stop_ms < 3000 && !cr.saw_msg_stack() &&
                            cr.count() >= 1 &&
                            s.stats().reactor_failures.load() == 0,
                        "close-cb-stop-H: controlling join < 3s, callbacks "
                        "off handler stack");
        expect_clean_ring_stop(s, "close-cb-stop-H");
    }

    // 5d. Real-kernel pass_through H 4-reactor bidirectional flood -> stop()
    //     from an external thread while RX and TX are in flight.
    std::printf("  5d [real-H]: external-thread stop() during real RX/TX "
                "flood\n");
    {
        set_real_mode();
        auto cfg = h_cfg(4);
        cfg.io_uring_entries = 64;
        multi_reactor_server s(cfg);
        const std::string big_reply(16 * 1024, 'R');
        s.set_message_handler([&s, big_reply](uint64_t id, const uint8_t*,
                                              size_t) {
            (void)s.send_to(id, big_reply.data(), big_reply.size());
        });
        if (!expect_h_started(s, "real-stop-flood-H")) return;

        std::atomic<bool> done{false};
        std::vector<std::thread> workers;
        for (int t = 0; t < 12; ++t) {
            workers.emplace_back([&]() {
                harness::peer p;
                if (!p.connect(s.port())) return;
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
        const bool flowed = wait_until(
            [&]() {
                const ring_status st = s.ring_status();
                return st.business_rx_cqes > 0 &&
                       st.business_tx_cqes > 0 &&
                       s.stats().frames_recv.load() >= 60;
            },
            2000);
        harness::expect(flowed && s.ring_status().effective == "H" &&
                            s.ring_status().ring_active,
                        "real-stop-flood-H: real H RX and TX CQEs flowing");
        const auto t0 = std::chrono::steady_clock::now();
        std::thread stopper([&s]() { s.stop(); });
        stopper.join();
        const int64_t stop_ms = std::chrono::duration_cast<
            std::chrono::milliseconds>(std::chrono::steady_clock::now() -
                                       t0).count();
        done.store(true, std::memory_order_relaxed);
        for (auto& w : workers) w.join();
        const ring_status st = s.ring_status();
        harness::expect(stop_ms < 3000 && !s.is_running() &&
                            st.live_rings == 0 &&
                            st.live_cq_eventfds == 0 &&
                            st.total_ring_opens == st.total_ring_closes &&
                            st.unexpected_cqes == 0 &&
                            s.stats().reactor_failures.load() == 0 &&
                            s.stats().accept_thread_failures.load() == 0,
                        "real-stop-flood-H: stop < 3s, all rings/eventfds "
                        "closed cleanly (kernel cancels completed)",
                        st_detail(st) + " stop_ms=" +
                            std::to_string(stop_ms));
    }
}

void case_rx_stop_with_in_flight() {
    std::printf("case 5: stop() with pending RX/TX and callback stop (V08)\n");
    case_rx_stop_simulated_variants();
    case_rx_stop_real_variants();
}

// ---- 6. Unprovable RX retirement quarantine in fork() children (I6) -------

int quarantine_rx_lost_target_child() {
    // Parent already reset policy; child never calls policy::reset().
    policy::mode.store(policy::simulated_ok, std::memory_order_relaxed);
    auto cfg = h_cfg(1);
    multi_reactor_server s(cfg);
    attach_echo_handler(s);
    if (!s.start() || s.ring_status().effective != "H" ||
        !s.ring_status().ring_active) {
        return 10;
    }

    policy::set_business_rx_hold(true);
    policy::drop_all_target_cqes_after_cancel.store(true,
                                                   std::memory_order_relaxed);
    harness::peer p1, p2;
    if (!p1.connect(s.port()) || !p2.connect(s.port())) return 11;
    (void)p1.send(industrial::frame_type::DATA, "one", 3);
    (void)p2.send(industrial::frame_type::DATA, "two", 3);
    if (!wait_until([&]() {
            return policy::business_rx_tokens(nullptr, 0) == 2 &&
                   s.ring_status().business_rx_submitted == 2;
        }, 2000)) {
        return 12;
    }

    // stop() cleanup enters retire; mock cancel drops target CQEs into
    // lost_targets yet emits cancel CQE 0 -> business_rx_cancel_cqes==2 while
    // business_rx_cqes==0 -> target CQE provably missing -> quarantine.
    const auto t0 = std::chrono::steady_clock::now();
    s.stop();
    const int64_t stop_ms = std::chrono::duration_cast<
        std::chrono::milliseconds>(std::chrono::steady_clock::now() - t0)
        .count();
    const ring_status st = s.ring_status();
    if (stop_ms >= 3000 || s.is_running()) return 13;
    if (st.business_rx_cancel_cqes != 2 ||
        st.business_rx_cancel_submitted != 2 ||
        st.business_rx_cqes != 0) {
        std::fprintf(stderr,
                     "childA RX/cancel CQEs: rx_cqe=%" PRIu64
                     " rx_ccqe=%" PRIu64 " rx_csub=%" PRIu64 "\n",
                     st.business_rx_cqes, st.business_rx_cancel_cqes,
                     st.business_rx_cancel_submitted);
        std::fflush(stderr);
        return 14;
    }
    if (st.live_rings != 1 || st.live_cq_eventfds != 1 ||
        st.total_ring_opens != 1 || st.total_ring_closes != 0 ||
        policy::open_handles.load() != 1) {
        std::fprintf(stderr, "childA quarantine counters: %s\n",
                     st_detail(st).c_str());
        std::fflush(stderr);
        return 15;
    }
    if (s.connection_count() != 0) return 16;
    if (s.stats().reactor_failures.load() != 0) return 17;

    const auto t1 = std::chrono::steady_clock::now();
    s.stop();  // idempotent second stop never frees quarantined ring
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
}  // s destructor runs here before run_fork_child's _exit(rc)

int quarantine_rx_lost_cancel_cqe_child() {
    policy::mode.store(policy::simulated_ok, std::memory_order_relaxed);
    auto cfg = h_cfg(1);
    multi_reactor_server s(cfg);
    attach_echo_handler(s);
    std::atomic<int> close_calls{0};
    s.set_close_handler([&close_calls](uint64_t, const std::string&,
                                       const char*) {
        close_calls.fetch_add(1, std::memory_order_relaxed);
    });
    if (!s.start() || s.ring_status().effective != "H") return 20;

    policy::set_business_rx_hold(true);
    // Target CQE (-ECANCELED) IS emitted by exec_cancel, but cancel control
    // CQE is dropped -> cancel_done never becomes true -> slot/token stays
    // reserved -> retirement unprovable even though target CQE arrived.
    policy::drop_cancel_cqes.store(true, std::memory_order_relaxed);

    harness::peer p1;
    if (!p1.connect(s.port())) return 21;
    (void)p1.send(industrial::frame_type::DATA, "solo", 4);
    if (!wait_until([&]() {
            return policy::business_rx_tokens(nullptr, 0) == 1;
        }, 2000)) {
        return 22;
    }

    const auto t0 = std::chrono::steady_clock::now();
    s.stop();
    const int64_t stop_ms = std::chrono::duration_cast<
        std::chrono::milliseconds>(std::chrono::steady_clock::now() - t0)
        .count();
    const ring_status st = s.ring_status();
    if (stop_ms >= 3000 || s.is_running()) return 23;
    if (st.business_rx_cqes != 1 || st.business_rx_cancel_cqes != 0 ||
        st.business_rx_cancel_submitted != 1) {
        std::fprintf(stderr, "childB counters: %s\n", st_detail(st).c_str());
        std::fflush(stderr);
        return 24;
    }
    if (st.live_rings != 1 || st.live_cq_eventfds != 1 ||
        st.total_ring_opens != 1 || st.total_ring_closes != 0 ||
        policy::open_handles.load() != 1 || s.connection_count() != 0) {
        std::fprintf(stderr, "childB quarantine: %s\n", st_detail(st).c_str());
        std::fflush(stderr);
        return 25;
    }
    // Quarantine never pushes business close callbacks (C4/§3.7).
    if (close_calls.load() != 0) return 26;
    s.stop();
    p1.close();
    return 0;
}

void case_rx_quarantine_fork_children() {
    std::printf("case 8: unprovable RX retirement quarantine in fork() "
                "children (_exit) [simulated_ok, run last] (I6, C4)\n");
    // Parent has NO running server at this point (called last from main).
    policy::reset();
    policy::mode.store(policy::simulated_ok, std::memory_order_relaxed);
    run_fork_child("quarantine RX lost target CQE",
                   quarantine_rx_lost_target_child);
    policy::reset();
    policy::mode.store(policy::simulated_ok, std::memory_order_relaxed);
    run_fork_child("quarantine RX lost cancel CQE",
                   quarantine_rx_lost_cancel_cqe_child);
    policy::reset();
    harness::expect(policy::open_handles.load() == 0,
                    "quarantine: parent process mock state unaffected");
}

// ---- 7. Real-kernel H restart counters, churn and fd net delta 0 (V08) ----

void case_rx_real_restart_and_churn() {
    std::printf("case 6: real-kernel H restart counters, FIN/local-close/RST "
                "churn and fd delta 0 [real-H] (V08)\n");
    const size_t base_fd_a = count_fds();
    {
        set_real_mode();
        auto cfg = h_cfg(2);
        multi_reactor_server s(cfg);
        attach_echo_handler(s);
        for (int round = 0; round < 2; ++round) {
            const std::string lbl =
                "restart-H r" + std::to_string(round);
            harness::expect(s.start(), (lbl + ": start()").c_str());
            const ring_status pre = s.ring_status();
            harness::expect(pre.effective == "H" && pre.ring_active &&
                                pre.live_rings > 0 &&
                                pre.business_rx_submitted == 0 &&
                                pre.business_rx_cqes == 0 &&
                                pre.business_rx_cancel_submitted == 0 &&
                                pre.business_rx_cancel_cqes == 0 &&
                                pre.business_tx_submitted == 0 &&
                                pre.business_tx_cqes == 0,
                            (lbl + ": H active and per-run counters reset")
                                .c_str(),
                            st_detail(pre));
            harness::peer p;
            harness::expect(static_cast<bool>(p.connect(s.port())),
                            (lbl + ": client connected").c_str());
            const std::string msg = "restart-h-" + std::to_string(round);
            harness::expect(static_cast<bool>(
                                p.send(industrial::frame_type::DATA,
                                       msg.data(), msg.size())),
                            (lbl + ": frame sent").c_str());
            harness::frame f;
            harness::expect(static_cast<bool>(p.expect_frame(&f, 2000)) &&
                                std::string(f.payload.begin(),
                                            f.payload.end()) == msg,
                            (lbl + ": echo delivered").c_str());
            harness::expect(wait_until(
                                [&]() {
                                    const ring_status st = s.ring_status();
                                    return st.business_rx_cqes > 0 &&
                                           st.business_rx_submitted ==
                                               st.business_rx_cqes &&
                                           st.business_tx_cqes > 0 &&
                                           st.business_tx_submitted ==
                                               st.business_tx_cqes &&
                                           st.unexpected_cqes == 0;
                                },
                                2000),
                            (lbl + ": real H RX and TX CQEs reconciled")
                                .c_str());
            p.close();
            expect_clean_ring_stop(s, lbl);
        }
    }
    harness::expect(settled_fd_count(base_fd_a, 1500) == base_fd_a,
                    "restart-H: net fd delta 0 after 2 start/stop cycles");

    const size_t base_fd_b = count_fds();
    {
        set_real_mode();
        auto cfg = h_cfg(4);
        cfg.max_connections = 1024;
        cfg.close_linger_ms = 2000;
        cfg.io_uring_entries = 128;
        multi_reactor_server s(cfg);
        s.set_message_handler([&s](uint64_t id, const uint8_t* p, size_t n) {
            msg_depth_guard g;
            (void)s.send_to(id, p, n);
            if (n == 1 && p != nullptr && p[0] == 'C')
                (void)s.close_connection(id);
        });
        harness::expect(s.start(), "churn-H: server start()");
        harness::expect(s.ring_status().effective == "H" &&
                            s.ring_status().ring_active &&
                            s.ring_status().live_rings == 4,
                        "churn-H: H active on 4 reactors",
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
                        // Peer FIN after burst: H drains wbuf then FINs.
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
                            if (!p.expect_close(harness::close_kind::fin,
                                                2000)) {
                                errors.fetch_add(1);
                            }
                        }
                    } else if (mode == 1) {
                        // Server close_connection after echo: FIN over owed
                        // echo reply (C2/S05), even while H RX runs.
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
                        // Abrupt RST while server H RX/TX may be in flight.
                        const std::string m = "RST-h-" +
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
                        "churn-H: FIN, close_connection and RST cycles clean",
                        "errors=" + std::to_string(errors.load()) +
                            " cycles=" + std::to_string(cycles.load()));
        harness::expect(cycles.load() >= 200,
                        "churn-H: at least 200 connections cycled",
                        "cycles=" + std::to_string(cycles.load()));

        const auto ids = s.connection_ids();
        for (uint64_t id : ids) (void)s.close_connection(id);
        harness::expect(wait_until([&]() {
                            return s.connection_count() == 0;
                        }, 3000),
                        "churn-H: connection table converged to 0 before stop",
                        "conn_count=" +
                            std::to_string(s.connection_count()));

        const ring_status run_st = s.ring_status();
        harness::expect(s.is_running() &&
                            s.stats().reactor_failures.load() == 0 &&
                            s.stats().accept_thread_failures.load() == 0 &&
                            run_st.effective == "H" && run_st.ring_active &&
                            run_st.business_rx_submitted > 0 &&
                            run_st.business_rx_cqes > 0 &&
                            run_st.business_rx_cqes <=
                                run_st.business_rx_submitted &&
                            run_st.business_tx_cqes > 0 &&
                            run_st.unexpected_cqes == 0,
                        "churn-H: healthy H counters and 0 unexpected CQEs",
                        st_detail(run_st));
        expect_clean_ring_stop(s, "churn-H");
    }
    harness::expect(settled_fd_count(base_fd_b, 2000) == base_fd_b,
                    "churn-H: /proc/self/fd count back to baseline (delta 0)",
                    "base=" + std::to_string(base_fd_b) +
                        " now=" + std::to_string(count_fds()));
}

// ---- 8. Fairness under CQ burst and idle false-timeout guard (I7) ----------

void case_rx_fairness_and_idle_guard() {
    std::printf("case 7: CQ-burst fairness for heartbeat/send_to/close and "
                "idle progress guard [real-H] (I7, V06)\n");
    {
        set_real_mode();
        auto cfg = h_cfg(2);
        cfg.io_uring_entries = 64;
        multi_reactor_server s(cfg);
        std::atomic<uint64_t> task_cid{0};
        s.set_message_handler([&s, &task_cid](uint64_t id, const uint8_t* p,
                                              size_t n) {
            msg_depth_guard g;
            if (n == 8 && p != nullptr &&
                std::memcmp(p, "TASKCONN", 8) == 0) {
                task_cid.store(id, std::memory_order_release);
            }
            (void)s.send_to(id, p, n);
        });
        close_record cr;
        s.set_close_handler([&cr](uint64_t id, const std::string&,
                                  const char* reason) {
            cr.note(id, reason != nullptr ? reason : "");
        });
        if (!expect_h_started(s, "fairness-H")) return;

        harness::peer task_peer, hb_peer;
        harness::expect(static_cast<bool>(task_peer.connect(s.port())) &&
                            static_cast<bool>(
                                task_peer.send(industrial::frame_type::DATA,
                                               "TASKCONN", 8)),
                        "fairness-H: task_peer connected and marker sent");
        harness::frame tf;
        harness::expect(static_cast<bool>(task_peer.expect_frame(&tf, 2000)) &&
                            std::string(tf.payload.begin(), tf.payload.end())
                                == "TASKCONN" &&
                            wait_until(
                                [&]() {
                                    return task_cid.load(
                                               std::memory_order_acquire) !=
                                           0;
                                },
                                1000),
                        "fairness-H: task_cid learned");
        const uint64_t task_id = task_cid.load(std::memory_order_acquire);
        harness::expect(static_cast<bool>(hb_peer.connect(s.port())),
                        "fairness-H: heartbeat peer connected");

        const std::string flood_payload(24, 'F');
        const auto one_flood_wire = wire_frame(flood_payload.data(),
                                               flood_payload.size());
        std::vector<uint8_t> flood_batch;
        for (int i = 0; i < 40; ++i)
            flood_batch.insert(flood_batch.end(), one_flood_wire.begin(),
                               one_flood_wire.end());

        std::atomic<bool> flood_stop{false};
        std::atomic<int> flood_errors{0};
        uint64_t flood_rx_bytes[2] = {0, 0};
        uint64_t flood_tx_bytes[2] = {0, 0};
        std::vector<std::thread> flooders;
        for (int t = 0; t < 2; ++t) {
            flooders.emplace_back([&, t]() {
                harness::peer fp;
                if (!fp.connect(s.port())) {
                    flood_errors.fetch_add(1);
                    return;
                }
                uint64_t sent = 0;
                uint64_t got = 0;
                while (!flood_stop.load(std::memory_order_relaxed)) {
                    if (!fp.send_raw(flood_batch.data(),
                                     flood_batch.size())) {
                        break;
                    }
                    sent += flood_batch.size();
                    got += recv_available_now(fp.fd(), nullptr);
                    std::this_thread::sleep_for(std::chrono::milliseconds(1));
                }
                const auto drain_deadline =
                    std::chrono::steady_clock::now() +
                    std::chrono::milliseconds(3000);
                while (got < sent &&
                       std::chrono::steady_clock::now() < drain_deadline) {
                    got += recv_available_now(fp.fd(), nullptr);
                    if (got < sent)
                        std::this_thread::sleep_for(
                            std::chrono::milliseconds(1));
                }
                flood_tx_bytes[t] = sent;
                flood_rx_bytes[t] = got;
            });
        }

        bool hb_ok = true;
        int64_t max_rtt_ms = 0;
        for (int i = 0; i < 15; ++i) {
            const std::string msg = "hb-" + std::to_string(i);
            const auto t0 = std::chrono::steady_clock::now();
            harness::frame f;
            const bool got = static_cast<bool>(
                hb_peer.send(industrial::frame_type::DATA, msg.data(),
                             msg.size())) &&
                static_cast<bool>(hb_peer.expect_frame(&f, 500));
            const int64_t rtt = std::chrono::duration_cast<
                std::chrono::milliseconds>(
                std::chrono::steady_clock::now() - t0).count();
            max_rtt_ms = std::max(max_rtt_ms, rtt);
            if (!got || std::string(f.payload.begin(), f.payload.end()) !=
                            msg) {
                hb_ok = false;
            }
            if (i == 3) {
                // Cross-thread send_to from main during CQ burst must finish
                // promptly (< 500ms).
                const std::string extra = "extra-push";
                const bool sent_ok = s.send_to(task_id, extra.data(),
                                               extra.size()) ==
                                     industrial::send_result::ok;
                harness::frame pf;
                harness::expect(sent_ok &&
                                    static_cast<bool>(
                                        task_peer.expect_frame(&pf, 500)) &&
                                    std::string(pf.payload.begin(),
                                                pf.payload.end()) == extra,
                                "fairness-H: cross-thread send_to served "
                                "during CQ burst");
            }
            if (i == 7) {
                // Close task via external close_connection during burst.
                // Parked close sends FIN promptly and completes close
                // callback once peer answers with its FIN (C2/C3).
                const auto tc0 = std::chrono::steady_clock::now();
                const bool closed_req = s.close_connection(task_id);
                const bool saw_fin = static_cast<bool>(
                    task_peer.expect_close(harness::close_kind::fin, 500));
                task_peer.close();  // sends client FIN to complete exchange
                const int64_t close_rtt = std::chrono::duration_cast<
                    std::chrono::milliseconds>(
                    std::chrono::steady_clock::now() - tc0).count();
                harness::expect(closed_req && saw_fin && close_rtt < 500 &&
                                    wait_until(
                                        [&]() {
                                            return cr.count_for(task_id) ==
                                                   1;
                                        },
                                        500),
                                "fairness-H: close_connection FIN served "
                                "and close settled within 500ms in burst",
                                "close_ms=" + std::to_string(close_rtt));
            }
            std::this_thread::sleep_for(std::chrono::milliseconds(20));
        }
        flood_stop.store(true, std::memory_order_relaxed);
        for (auto& th : flooders) th.join();
        bool flood_ok = flood_errors.load() == 0;
        for (int t = 0; t < 2; ++t)
            flood_ok = flood_ok && flood_tx_bytes[t] > 0 &&
                       flood_rx_bytes[t] == flood_tx_bytes[t];

        harness::expect(hb_ok && max_rtt_ms < 500 && flood_ok &&
                            cr.count_for(task_id) == 1 &&
                            s.ring_status().business_rx_cqes > 0 &&
                            s.ring_status().unexpected_cqes == 0 &&
                            !cr.saw_msg_stack() &&
                            s.stats().reactor_failures.load() == 0,
                        "fairness-H: heartbeat, burst echo and close all "
                        "completed without starvation",
                        "max_rtt_ms=" + std::to_string(max_rtt_ms) +
                            " hb_ok=" + std::to_string(hb_ok ? 1 : 0) +
                            " flood_ok=" + std::to_string(flood_ok ? 1 : 0) +
                            " " + st_detail(s.ring_status()));

        hb_peer.close();
        task_peer.close();
        expect_clean_ring_stop(s, "fairness-H");
    }

    // Idle false-timeout guard: positive RX CQEs update last_recv_ms on
    // completion so a continuously active H conn is never idle-closed.
    std::printf("  7b [real-H]: streaming partial cadence prevents idle "
                "timeout\n");
    const size_t base_fd = count_fds();
    {
        set_real_mode();
        auto cfg = h_cfg(1);
        cfg.idle_timeout_ms = 500;
        cfg.tick_ms = 20;
        cfg.close_linger_ms = 1000;
        multi_reactor_server s(cfg);
        attach_echo_handler(s);
        close_record cr;
        s.set_close_handler([&cr](uint64_t id, const std::string&,
                                  const char* reason) {
            cr.note(id, reason != nullptr ? reason : "");
        });
        if (!expect_h_started(s, "idle-guard-H")) return;

        harness::peer p;
        harness::expect(static_cast<bool>(p.connect(s.port())),
                        "idle-guard-H: client connected");
        bool all_ok = true;
        for (int i = 0; i < 30; ++i) {
            const std::string msg = "live-" + std::to_string(i) +
                                    std::string(16, 'x');
            harness::frame f;
            const bool ok = static_cast<bool>(
                p.send(industrial::frame_type::DATA, msg.data(),
                       msg.size())) &&
                static_cast<bool>(p.expect_frame(&f, 500));
            if (!ok || std::string(f.payload.begin(), f.payload.end()) !=
                           msg) {
                all_ok = false;
            }
            std::this_thread::sleep_for(std::chrono::milliseconds(50));
        }
        // ~1.6s > 3x idle_timeout_ms (500ms).
        harness::expect(all_ok && s.stats().idle_timeouts.load() == 0 &&
                            s.connection_count() == 1 && cr.count() == 0 &&
                            s.is_running(),
                        "idle-guard-H: active streaming conn never "
                        "idle-closed over >3x idle timeout");
        harness::expect(wait_until(
                            [&]() {
                                const ring_status st = s.ring_status();
                                return st.business_rx_cqes >= 20 &&
                                       st.business_rx_submitted ==
                                           st.business_rx_cqes &&
                                       st.effective == "H" &&
                                       st.ring_active &&
                                       st.unexpected_cqes == 0;
                            },
                            2000),
                        "idle-guard-H: positive H RX CQEs accounted and "
                        "quiesced",
                        st_detail(s.ring_status()));
        p.close();
        expect_clean_ring_stop(s, "idle-guard-H");
    }
    harness::expect(settled_fd_count(base_fd, 1500) == base_fd,
                    "idle-guard-H: fd delta 0 after stop");
}

// D04 regression: H-mode connection with an in-flight RX slot and want == 0
// is detached from epoll via EPOLL_CTL_DEL (not MOD events=0). Server
// shutdown(SHUT_WR) + peer close then produces EPOLLHUP without busy-spinning
// the reactor, and CQ eventfd still wakes the loop to settle the RX CQE and
// finish the close cleanly.
int h_rx_hup_epoll_detach_child() {
    auto cfg = h_cfg(1);
    multi_reactor_server s(cfg);
    s.set_message_handler([](uint64_t, const uint8_t*, size_t) {});
    close_record cr;
    s.set_close_handler([&cr](uint64_t id, const std::string&,
                              const char* reason) {
        cr.note(id, reason != nullptr ? reason : "");
    });
    if (!s.start() || s.ring_status().effective != "H") return 10;

    harness::peer p;
    uint64_t id = 0;
    uint64_t tok = 0;
    if (!arm_held_rx_with_partial_frame(s, p, 24, &id, &tok,
                                        "h-hup-detach")) {
        s.stop();
        return 11;
    }
    const int sfd = server_fd_for_peer(s.port(), p.fd(), 2000);
    if (sfd < 0) {
        s.stop();
        return 12;
    }
    if (!wait_until([&]() {
            return !fd_in_epoll(sfd);
        }, 500)) {
        std::fprintf(stderr,
                     "D04 H RX in flight with want==0 still in epoll\n");
        s.stop();
        return 13;
    }

    timespec ts0{}, ts1{};
    (void)::clock_gettime(CLOCK_PROCESS_CPUTIME_ID, &ts0);
    (void)s.close_connection(id);
    p.close();
    std::this_thread::sleep_for(std::chrono::milliseconds(250));
    (void)::clock_gettime(CLOCK_PROCESS_CPUTIME_ID, &ts1);
    const int64_t cpu_ms =
        (static_cast<int64_t>(ts1.tv_sec) - ts0.tv_sec) * 1000 +
        (static_cast<int64_t>(ts1.tv_nsec) - ts0.tv_nsec) / 1000000;
    if (cpu_ms >= 150 || s.stats().reactor_failures.load() != 0) {
        std::fprintf(stderr,
                     "D04 H EPOLLHUP spin suspected: cpu_ms=%" PRId64 "\n",
                     cpu_ms);
        policy::set_business_rx_hold(false);
        s.stop();
        return 14;
    }

    // Detaching the connection fd must not block CQ eventfd wakeups: release
    // the held RX (or let already-settled CQEs drain) and converge to close.
    policy::set_business_rx_hold(false);
    // Must close via epoll re-attach + peer FIN read (eof_reads >= 1), not by
    // the close_linger_ms (5000 ms) sweep inside this 2000 ms window.
    if (!wait_until([&]() {
            return s.connection_count() == 0 &&
                   s.stats().eof_reads.load() >= 1;
        }, 2000) ||
        cr.count_for(id) != 1 ||
        s.stats().reactor_failures.load() != 0) {
        std::fprintf(stderr,
                     "D04 H post-HUP close did not converge: conns=%zu "
                     "closes=%d cpu_ms=%" PRId64 " eof_reads=%" PRIu64
                     " in_epoll=%d\n%s\n",
                     s.connection_count(), cr.count(), cpu_ms,
                     s.stats().eof_reads.load(),
                     fd_in_epoll(sfd) ? 1 : 0,
                     st_detail(s.ring_status()).c_str());
        s.stop();
        return 15;
    }
    s.stop();
    if (s.ring_status().live_rings != 0 || s.is_running()) {
        s.stop();
        return 16;
    }
    return 0;
}

void case_h_rx_hup_epoll_detach() {
    std::printf("D04 H RX HUP epoll detach and CQ wake convergence\n");
    // No server running in parent here; inherit clean mock knobs.
    policy::reset();
    policy::mode.store(policy::simulated_ok, std::memory_order_relaxed);
    run_fork_child("H RX HUP epoll detach", h_rx_hup_epoll_detach_child);
    policy::reset();
    harness::expect(policy::open_handles.load() == 0,
                    "H RX HUP epoll detach: parent mock state unaffected");
}

}  // namespace

int main() {
    std::printf("== ring_rx_lifecycle ==\n");
    case_rx_cancel_target_matrix();
    case_rx_retire_fd_reuse_and_tokens();
    case_rx_sq_full_and_submit_recovery();
    case_rx_tx_retire_barrier_and_fin();
    case_rx_stop_with_in_flight();
    case_rx_real_restart_and_churn();
    case_rx_fairness_and_idle_guard();
    // Fork children run LAST with no parent server running (contract §5).
    case_h_rx_hup_epoll_detach();
    case_rx_quarantine_fork_children();
    policy::reset();
    return harness::finish();
}
