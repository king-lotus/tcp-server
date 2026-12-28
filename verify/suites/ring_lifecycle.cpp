// verify/suites/ring_lifecycle.cpp -- G3 ring lifecycle, fd budget, restarts.
//
// Uses the simulated userspace ring in test_ring_policy.h (real eventfds and
// real loopback sockets, no io_uring_setup syscall needed on ENOSYS hosts).
// Build (single line):
//   g++ -std=c++17 -Wall -Wextra -Wpedantic -Wshadow -pthread
//       -Iinclude -Iverify/support -Itools
//       verify/suites/ring_lifecycle.cpp -luring -o ring_lifecycle

#include "test_ring_policy.h"  // NOLINT(build/include_subdir)
#include "harness.h"  // NOLINT(build/include_subdir)
#include <dirent.h>  // NOLINT(build/include_order)
#include <sys/resource.h>  // NOLINT(build/include_order)
#include <sys/wait.h>  // NOLINT(build/include_order)
#include <unistd.h>  // NOLINT(build/include_order)
#include <atomic>  // NOLINT(build/include_order)
#include <chrono>  // NOLINT(build/include_order)
#include <cstdio>  // NOLINT(build/include_order)
#include <cstring>  // NOLINT(build/include_order)
#include <functional>  // NOLINT(build/include_order)
#include <string>  // NOLINT(build/include_order)
#include <thread>  // NOLINT(build/include_order)
#include <vector>  // NOLINT(build/include_order)

using industrial::multi_reactor_server;
using industrial::ring_status;
using industrial::test_access;
using test_ring::policy;

namespace {

multi_reactor_server::config ring_cfg(const char* policy_name, int reactors) {
    auto cfg = harness::quiet_config(reactors);
    cfg.bind_addr = "127.0.0.1";
    cfg.port = 0;
    cfg.max_connections = 128;
    cfg.io_uring_policy = policy_name;
    cfg.io_uring_entries = 128;
    cfg.io_uring_precheck_timeout_ms = 2000;
    return cfg;
}

void set_sim_mode() noexcept {
    policy::reset();
    policy::mode = policy::simulated_ok;
}

void attach_echo(multi_reactor_server& s) {
    s.set_message_handler([&s](uint64_t id, const uint8_t* p, size_t n) {
        s.send_to(id, p, n);
    });
}

bool expect_peer_echo(harness::peer& p, const std::string& msg) {
    if (!p.send(industrial::frame_type::DATA, msg.data(), msg.size()))
        return false;
    harness::frame f;
    if (!p.expect_frame(&f, 2000)) return false;
    return f.type == industrial::frame_type::DATA &&
           std::string(f.payload.begin(), f.payload.end()) == msg;
}

template <typename Pred>
bool wait_until(Pred pred, int timeout_ms) {
    const auto deadline = std::chrono::steady_clock::now() +
                          std::chrono::milliseconds(timeout_ms);
    while (std::chrono::steady_clock::now() < deadline) {
        if (pred()) return true;
        std::this_thread::sleep_for(std::chrono::milliseconds(5));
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

size_t settled_fd_count(size_t target, int timeout_ms = 500) {
    size_t n = count_fds();
    const auto deadline = std::chrono::steady_clock::now() +
                          std::chrono::milliseconds(timeout_ms);
    while (n != target && std::chrono::steady_clock::now() < deadline) {
        std::this_thread::sleep_for(std::chrono::milliseconds(5));
        n = count_fds();
    }
    return n;
}

std::string run_stderr_child(const std::function<int()>& fn,
                             int* exit_code) {
    int pipefd[2] = {-1, -1};
    if (::pipe(pipefd) != 0) {
        *exit_code = -1;
        return "";
    }
    const pid_t pid = ::fork();
    if (pid == 0) {
        ::close(pipefd[0]);
        ::dup2(pipefd[1], STDERR_FILENO);
        ::close(pipefd[1]);
        const int rc = fn();
        std::fflush(nullptr);
        ::_exit(rc);
    }
    ::close(pipefd[1]);
    std::string out;
    char buf[1024];
    for (;;) {
        const ssize_t n = ::read(pipefd[0], buf, sizeof(buf));
        if (n > 0) {
            out.append(buf, static_cast<size_t>(n));
        } else if (n < 0 && errno == EINTR) {
            continue;
        } else {
            break;
        }
    }
    ::close(pipefd[0]);
    int st = 0;
    if (pid < 0 || ::waitpid(pid, &st, 0) < 0) {
        *exit_code = -1;
        return out;
    }
    *exit_code = WIFEXITED(st) ? WEXITSTATUS(st) : -1;
    return out;
}

int fd_budget_child(const char* policy_name) {
    struct rlimit rl {};
    rl.rlim_cur = 150;
    rl.rlim_max = 150;
    if (::setrlimit(RLIMIT_NOFILE, &rl) != 0) return 2;

    set_sim_mode();
    auto cfg = ring_cfg(policy_name, 32);
    cfg.max_connections = 50;
    multi_reactor_server s(cfg);
    test_access::force_reactor_count(s, 32);
    const bool started = s.start();
    s.stop();
    return started ? 0 : 3;
}

void case_fd_budget_fork() {
    std::printf("fd budget formula fork tests (32 reactors, RLIMIT=150)\n");
    for (const char* pol : {"epoll", "auto", "require_uring"}) {
        int exit_code = -1;
        const std::string err = run_stderr_child(
            [pol]() { return fd_budget_child(pol); }, &exit_code);
        harness::expect(exit_code == 0,
                        (std::string(pol) + " child started and exited 0")
                            .c_str());
        if (std::string(pol) == "epoll") {
            harness::expect(err.find("too low") == std::string::npos &&
                                err.find("RLIMIT_NOFILE") ==
                                    std::string::npos,
                            "E (50+82=132 <= 150) prints no RLIMIT warning",
                            err);
        } else {
            harness::expect(err.find("RLIMIT") != std::string::npos &&
                                err.find("too low") != std::string::npos,
                            (std::string(pol) +
                             " H (50+146=196 > 150) prints RLIMIT warning")
                                .c_str());
        }
    }
}

void case_concurrent_traffic(int reactors, bool force_override) {
    std::printf("ring-active concurrent traffic, reactors=%d\n", reactors);
    set_sim_mode();
    auto cfg = ring_cfg("auto", reactors);
    if (force_override) cfg.num_reactors = 2;
    multi_reactor_server s(cfg);
    if (force_override) test_access::force_reactor_count(s, reactors);
    attach_echo(s);
    std::atomic<uint64_t> opened_cid{0};
    s.set_conn_state_handler([&opened_cid](uint64_t id, const std::string&,
                                           bool open) {
        if (open) opened_cid.store(id, std::memory_order_release);
    });

    harness::expect(s.start(), "ring_active server start() true");
    const ring_status st = s.ring_status();
    harness::expect(st.ring_active && st.effective == "E" &&
                        st.live_rings == static_cast<uint64_t>(reactors) &&
                        st.live_cq_eventfds ==
                            static_cast<uint64_t>(reactors),
                    "all owner rings and CQ eventfds live");

    std::atomic<int> errors{0};
    std::vector<std::thread> workers;
    for (int t = 0; t < 8; ++t) {
        workers.emplace_back([&, t]() {
            harness::peer p;
            if (!p.connect(s.port())) {
                errors.fetch_add(1);
                return;
            }
            for (int i = 0; i < 20; ++i) {
                const std::string msg =
                    "t" + std::to_string(t) + "-m" + std::to_string(i);
                if (!expect_peer_echo(p, msg)) {
                    errors.fetch_add(1);
                    break;
                }
            }
        });
    }
    for (auto& w : workers) w.join();
    harness::expect(errors.load() == 0,
                    "concurrent client echo traffic had 0 errors");

    const uint64_t u0 = s.ring_status().unexpected_cqes;
    std::this_thread::sleep_for(std::chrono::milliseconds(300));
    harness::expect(s.is_running() &&
                        s.ring_status().unexpected_cqes == u0 &&
                        s.ring_status().ring_active,
                    "idle ring for 300ms: no busy error, no unexpected CQE");

    // Cross-thread send_to from controlling thread (wakes owner eventfd).
    opened_cid.store(0, std::memory_order_release);
    harness::peer main_peer;
    harness::expect(static_cast<bool>(main_peer.connect(s.port())),
                    "main peer connected");
    const bool got_cid = wait_until(
        [&]() { return opened_cid.load(std::memory_order_acquire) != 0; },
        2000);
    harness::expect(got_cid, "observed main peer connection id");
    const std::string direct = "cross-thread-send-to-payload";
    const auto sr = s.send_to(opened_cid.load(), direct.data(), direct.size());
    harness::expect(sr == industrial::send_result::ok,
                    "cross-thread send_to returns ok");
    harness::frame f;
    harness::expect(static_cast<bool>(main_peer.expect_frame(&f, 2000)) &&
                        std::string(f.payload.begin(), f.payload.end()) ==
                            direct,
                    "cross-thread send_to delivered frame to peer");

    // Spurious/empty CQ wakeups and coalesced eventfd writes: write directly
    // to the real eventfd descriptor handed to register_cq_eventfd, with no
    // fake CQEs queued.
    bool writes_ok = true;
    const int cq_efd = policy::last_registered_efd.load();
    harness::expect(cq_efd >= 0, "last_registered_efd is a real open fd");
    for (int round = 0; round < 5; ++round) {
        for (int k = 0; k < 10; ++k) {
            const uint64_t one = 1;
            if (::write(cq_efd, &one, sizeof(one)) !=
                static_cast<ssize_t>(sizeof(one))) {
                writes_ok = false;
            }
        }
        (void)policy::write_spurious_cq_wakeups();
        std::this_thread::sleep_for(std::chrono::milliseconds(10));
    }
    std::this_thread::sleep_for(std::chrono::milliseconds(100));
    harness::expect(writes_ok, "direct eventfd writes succeeded");
    harness::expect(s.ring_status().unexpected_cqes == u0 &&
                        s.is_running(),
                    "empty/coalesced CQ eventfd wakeups produced 0 CQEs");
    harness::expect(expect_peer_echo(main_peer, "after-spurious-wakeups"),
                    "connection healthy after empty CQ wakeups");

    main_peer.close();
    s.stop();
    harness::expect(s.ring_status().live_rings == 0 &&
                        s.ring_status().live_cq_eventfds == 0 &&
                        !s.ring_status().ring_active &&
                        s.ring_status().total_ring_opens ==
                            s.ring_status().total_ring_closes &&
                        policy::open_handles.load() == 0,
                    "clean teardown after traffic");
}

void case_stop_with_open_peers() {
    std::printf("stop() with idle and active open peers\n");
    set_sim_mode();
    auto cfg = ring_cfg("require_uring", 4);
    multi_reactor_server s(cfg);
    attach_echo(s);
    harness::expect(s.start() && s.ring_status().ring_active,
                    "server ring_active before open-peer stop");

    std::vector<harness::peer> peers(8);
    for (auto& p : peers)
        harness::expect(static_cast<bool>(p.connect(s.port())), "open");
    for (int i = 0; i < 4; ++i) {
        (void)peers[i].send(industrial::frame_type::DATA, "pending", 7);
    }
    s.stop();
    const ring_status st = s.ring_status();
    harness::expect(st.live_rings == 0 && st.live_cq_eventfds == 0 &&
                        !st.ring_active &&
                        st.total_ring_opens == st.total_ring_closes &&
                        policy::open_handles.load() == 0,
                    "stop() with open peers closed every ring cleanly");
    s.stop();
    harness::expect(s.ring_status().live_rings == 0, "second stop() safe");

    set_sim_mode();
    auto gcfg = ring_cfg("require_uring", 2);
    gcfg.close_linger_ms = 200;
    multi_reactor_server gs(gcfg);
    attach_echo(gs);
    harness::expect(gs.start() && gs.ring_status().ring_active,
                    "graceful-test server started");
    harness::peer gp;
    (void)gp.connect(gs.port());
    (void)gs.stop_gracefully(2000);
    harness::expect(gs.ring_status().live_rings == 0 &&
                        gs.ring_status().live_cq_eventfds == 0 &&
                        !gs.ring_status().ring_active,
                    "stop_gracefully() also tears down rings");
}

void case_fd_baseline_no_leaks() {
    std::printf("/proc/self/fd baseline across cycles and failed starts\n");
    const size_t base = count_fds();
    {
        set_sim_mode();
        auto cfg = ring_cfg("auto", 4);
        multi_reactor_server s(cfg);
        attach_echo(s);
        for (int i = 0; i < 3; ++i) {
            harness::expect(s.start() && s.ring_status().ring_active,
                            "cycle start ring_active");
            {
                harness::peer p;
                (void)p.connect(s.port());
                (void)expect_peer_echo(p, "cycle-echo");
            }
            s.stop();
            harness::expect(settled_fd_count(base) == base,
                            "fd count back to baseline after stop");
        }
    }
    harness::expect(settled_fd_count(base) == base,
                    "fd count at baseline after server destruction");

    const int modes = 3;
    for (int m = 0; m < modes; ++m) {
        set_sim_mode();
        if (m == 0) policy::fail_open_ring_errno.store(EPERM);
        if (m == 1) policy::fail_register_eventfd_errno.store(EINVAL);
        if (m == 2) policy::sendmsg_result_override.store(4);
        auto cfg = ring_cfg("require_uring", 4);
        multi_reactor_server s(cfg);
        attach_echo(s);
        harness::expect(!s.start(), "strict start refused as expected");
        s.stop();
        harness::expect(s.ring_status().live_rings == 0 &&
                            s.ring_status().live_cq_eventfds == 0 &&
                            settled_fd_count(base) == base,
                        "no fd leak after failed strict start");
    }
}

void expect_echo_via_server(multi_reactor_server& s) {
    harness::peer p;
    const bool connected = static_cast<bool>(p.connect(s.port()));
    harness::expect(connected, "restart echo peer connected");
    if (connected)
        harness::expect(expect_peer_echo(p, "restart-cycle-echo"),
                        "restart echo round trip works");
}

void case_restart_sequence() {
    std::printf("5x restart on SAME instance: ok -> EPERM fallback -> ok\n");
    set_sim_mode();
    const size_t base = count_fds();
    auto cfg = ring_cfg("auto", 2);
    multi_reactor_server s(cfg);
    attach_echo(s);

    const bool ok_rounds[5] = {true, false, true, true, true};
    for (int r = 0; r < 5; ++r) {
        policy::fail_open_ring_errno.store(ok_rounds[r] ? 0 : EPERM);
        const bool started = s.start();
        const ring_status st = s.ring_status();
        harness::expect(started, "restart start() true");
        if (ok_rounds[r]) {
            harness::expect(st.ring_active && st.reason == "precheck_ok" &&
                                st.live_rings == 2,
                            "restart run back on active ring");
        } else {
            harness::expect(!st.ring_active &&
                                st.reason == "fallback_e" &&
                                st.stage == "queue_init" &&
                                st.raw_errno == EPERM && st.live_rings == 0 &&
                                st.live_cq_eventfds == 0,
                            "middle restart run on EPERM E fallback");
        }
        expect_echo_via_server(s);
        s.stop();
        harness::expect(s.ring_status().live_rings == 0 &&
                            !s.ring_status().ring_active,
                        "restart stop leaves 0 rings");
    }
    const ring_status final_st = s.ring_status();
    harness::expect(final_st.total_ring_opens ==
                            final_st.total_ring_closes &&
                        final_st.total_ring_opens == 8 &&
                        policy::open_handles.load() == 0,
                    "5-run cumulative open/close accounting exact");
    harness::expect(settled_fd_count(base) == base,
                    "fd count at baseline after 5 restarts");

    // A strict server refused once can start again once the cause clears.
    set_sim_mode();
    policy::fail_open_ring_errno.store(EPERM);
    auto scfg = ring_cfg("require_uring", 2);
    multi_reactor_server ss(scfg);
    attach_echo(ss);
    harness::expect(!ss.start() && ss.port() == 0,
                    "strict EPERM first start refused");
    policy::fail_open_ring_errno.store(0);
    harness::expect(ss.start() && ss.ring_status().ring_active,
                    "same strict instance starts once EPERM cleared");
    ss.stop();
    harness::expect(ss.ring_status().live_rings == 0, "strict restart stop");
}

void case_callback_stop_paths() {
    std::printf("request_stop() and stop() from callbacks -> clean teardown\n");
    {
        set_sim_mode();
        auto cfg = ring_cfg("require_uring", 4);
        multi_reactor_server s(cfg);
        s.set_message_handler([&s](uint64_t, const uint8_t*, size_t) {
            s.request_stop();
        });
        harness::expect(s.start() && s.ring_status().ring_active,
                        "callback request_stop server started");
        harness::peer p;
        (void)p.connect(s.port());
        (void)p.send(industrial::frame_type::DATA, "stop", 4);
        harness::expect(wait_until([&]() { return !s.is_running(); }, 2000),
                        "request_stop from handler moved server off running");
        s.stop();
        harness::expect(s.ring_status().live_rings == 0 &&
                            s.ring_status().live_cq_eventfds == 0 &&
                            !s.ring_status().ring_active &&
                            s.ring_status().total_ring_opens ==
                                s.ring_status().total_ring_closes,
                        "controlling stop() after request_stop cleaned rings");
    }
    {
        set_sim_mode();
        auto cfg = ring_cfg("require_uring", 4);
        multi_reactor_server s(cfg);
        s.set_close_handler(
            [&s](uint64_t, const std::string&, const char*) { s.stop(); });
        harness::expect(s.start() && s.ring_status().ring_active,
                        "callback stop() server started");
        {
            harness::peer p;
            (void)p.connect(s.port());
            (void)p.send(industrial::frame_type::DATA, "bye", 3);
            std::this_thread::sleep_for(std::chrono::milliseconds(50));
        }
        harness::expect(wait_until([&]() { return !s.is_running(); }, 2000),
                        "stop() from close callback requested shutdown");
        s.stop();
        harness::expect(s.ring_status().live_rings == 0 &&
                            s.ring_status().live_cq_eventfds == 0 &&
                            !s.ring_status().ring_active &&
                            s.ring_status().total_ring_opens ==
                                s.ring_status().total_ring_closes,
                        "controlling stop() after callback stop cleaned rings");
    }
}

void case_invalid_ring_config() {
    std::printf("invalid io_uring_entries=0 and precheck_timeout=0 refused\n");
    for (const char* pol : {"auto", "require_uring"}) {
        for (int which = 0; which < 2; ++which) {
            set_sim_mode();
            auto cfg = ring_cfg(pol, 2);
            if (which == 0) cfg.io_uring_entries = 0;
            else cfg.io_uring_precheck_timeout_ms = 0;
            multi_reactor_server s(cfg);
            const bool started = s.start();
            const ring_status st = s.ring_status();
            harness::expect(!started && s.port() == 0 &&
                                st.reason == "invalid_config" &&
                                st.stage == "config" &&
                                st.raw_errno == EINVAL &&
                                st.live_rings == 0 &&
                                st.live_cq_eventfds == 0,
                            "invalid ring config refused with EINVAL/config");
            harness::expect(
                policy::total_ring_policy_calls.load() == 0,
                "invalid config made 0 ring_policy calls");
            s.stop();
        }
    }
}

}  // namespace

int main() {
    std::printf("== ring_lifecycle ==\n");
    case_fd_budget_fork();
    case_concurrent_traffic(4, false);
    case_concurrent_traffic(32, true);
    case_stop_with_open_peers();
    case_fd_baseline_no_leaks();
    case_restart_sequence();
    case_callback_stop_paths();
    case_invalid_ring_config();
    return harness::finish();
}
