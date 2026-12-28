// verify/suites/ring_startup_matrix.cpp -- G3 startup/pre-check matrix (V09).
//
// Enhanced build with TCP_SERVER_RING_POLICY=test_ring::policy:
//   test_ring_policy.h defines both macros and declares test_ring::policy
//   before including tcp-server-mt.h, then defines the mock policy methods.
// Build (single line):
//   g++ -std=c++17 -Wall -Wextra -Wpedantic -Wshadow -pthread
//       -Iinclude -Iverify/support -Itools
//       verify/suites/ring_startup_matrix.cpp -luring -o ring_startup_matrix

#include "test_ring_policy.h"  // NOLINT(build/include_subdir)
#include "harness.h"  // NOLINT(build/include_subdir)
#include <pthread.h>  // NOLINT(build/include_order)
#include <sys/resource.h>  // NOLINT(build/include_order)
#include <sys/wait.h>  // NOLINT(build/include_order)
#include <unistd.h>  // NOLINT(build/include_order)
#include <cstdint>  // NOLINT(build/include_order)
#include <cstdio>  // NOLINT(build/include_order)
#include <cstring>  // NOLINT(build/include_order)
#include <functional>  // NOLINT(build/include_order)
#include <string>  // NOLINT(build/include_order)
#include <vector>  // NOLINT(build/include_order)

using industrial::multi_reactor_server;
using industrial::ring_status;
using test_ring::policy;

namespace {

industrial::multi_reactor_server::config base_cfg(
        const char* policy_name, int reactors) {
    auto cfg = harness::quiet_config(reactors);
    cfg.bind_addr = "127.0.0.1";
    cfg.port = 0;
    cfg.max_connections = 128;
    cfg.io_uring_policy = policy_name;
    cfg.io_uring_entries = 64;
    cfg.io_uring_precheck_timeout_ms = 2000;
    return cfg;
}

void attach_echo(multi_reactor_server& s) {
    s.set_message_handler([&s](uint64_t id, const uint8_t* p, size_t n) {
        s.send_to(id, p, n);
    });
}

std::string st_detail(const ring_status& st) {
    return "reason=" + st.reason + " stage=" + st.stage +
           " errno=" + std::to_string(st.raw_errno) +
           " live_rings=" + std::to_string(st.live_rings) +
           " live_cq=" + std::to_string(st.live_cq_eventfds) +
           " active=" + std::to_string(st.ring_active ? 1 : 0) +
           " opens=" + std::to_string(st.total_ring_opens) +
           " closes=" + std::to_string(st.total_ring_closes);
}

void expect_echo(multi_reactor_server& s, const std::string& label) {
    harness::peer p;
    harness::expect(static_cast<bool>(p.connect(s.port())),
                    (label + ": peer connected").c_str());
    const std::string msg = "g3-ring-echo-payload";
    harness::expect(static_cast<bool>(
                        p.send(industrial::frame_type::DATA, msg.data(),
                               msg.size())),
                    (label + ": frame sent").c_str());
    harness::frame f;
    harness::expect(static_cast<bool>(p.expect_frame(&f, 2000)),
                    (label + ": reply received").c_str());
    harness::expect(f.type == industrial::frame_type::DATA &&
                        std::string(f.payload.begin(), f.payload.end()) ==
                            msg,
                    (label + ": echo payload matches").c_str());
}

int run_in_child(const char* label, const std::function<int()>& fn) {
    std::fflush(nullptr);
    const pid_t pid = ::fork();
    if (pid == 0) {
        const int rc = fn();
        std::fflush(nullptr);
        ::_exit(rc);
    }
    int st = 0;
    if (pid < 0 || ::waitpid(pid, &st, 0) < 0) {
        harness::expect(false, (std::string(label) + ": fork/waitpid failed")
                                   .c_str());
        return -1;
    }
    const bool clean = WIFEXITED(st) && WEXITSTATUS(st) == 0;
    if (!clean) {
        std::printf("      child %s status=0x%x\n", label, st);
    }
    harness::expect(clean, (std::string(label) + ": child exited 0").c_str());
    return clean ? 0 : -1;
}

int unprovable_child(const char* policy_name) {
    policy::reset();
    policy::mode = policy::simulated_ok;
    policy::drop_all_target_cqes_after_cancel.store(true);
    auto cfg = base_cfg(policy_name, 1);
    cfg.io_uring_precheck_timeout_ms = 300;
    multi_reactor_server s(cfg);
    attach_echo(s);
    const bool started = s.start();
    const ring_status st = s.ring_status();
    bool ok = !started;
    ok = ok && st.reason == "unprovable_retirement" &&
         st.stage == "precheck_timeout" && !st.ring_active &&
         s.port() == 0;
    if (!ok) {
        std::fprintf(stderr,
                     "unprovable(%s) FAILED: started=%d reason=%s stage=%s "
                     "errno=%d port=%u active=%d\n",
                     policy_name, started ? 1 : 0, st.reason.c_str(),
                     st.stage.c_str(), st.raw_errno,
                     static_cast<unsigned>(s.port()),
                     st.ring_active ? 1 : 0);
        std::fflush(stderr);
        return 1;
    }
    return 0;
}

int e_recheck_child() {
    struct rlimit rl {};
    rl.rlim_cur = 64;
    rl.rlim_max = 64;
    if (::setrlimit(RLIMIT_NOFILE, &rl) != 0) return 2;

    policy::reset();
    policy::mode = policy::simulated_ok;
    policy::fail_open_ring_errno.store(EMFILE);

    auto cfg = base_cfg("auto", 2);
    cfg.max_connections = 500;
    cfg.io_uring_precheck_timeout_ms = 500;
    multi_reactor_server s(cfg);
    attach_echo(s);
    const bool started = s.start();
    const ring_status st = s.ring_status();
    const bool ok = !started &&
                    st.reason == "fallback_refused_e_unavailable" &&
                    st.stage == "e_recheck" && st.raw_errno == EMFILE &&
                    s.port() == 0 && st.live_rings == 0 &&
                    st.live_cq_eventfds == 0 && !st.ring_active;
    s.stop();
    if (!ok) {
        std::fprintf(stderr,
                     "e_recheck FAILED: started=%d reason=%s stage=%s "
                     "errno=%d port=%u\n",
                     started ? 1 : 0, st.reason.c_str(), st.stage.c_str(),
                     st.raw_errno, static_cast<unsigned>(s.port()));
        std::fflush(stderr);
        return 1;
    }
    return 0;
}

int e_recheck_limit_child(rlim_t soft_hard, bool expect_start) {
    struct rlimit rl {};
    rl.rlim_cur = soft_hard;
    rl.rlim_max = soft_hard;
    if (::setrlimit(RLIMIT_NOFILE, &rl) != 0) return 2;

    policy::reset();
    policy::mode = policy::simulated_ok;
    policy::fail_open_ring_errno.store(EMFILE);

    // With 4 reactors E overhead is 2*(1+4)+16 = 26, so max_connections=100
    // needs 126 descriptors; a buggy recheck using 1 reactor needs only 120.
    auto cfg = base_cfg("auto", 4);
    cfg.max_connections = 100;
    cfg.io_uring_precheck_timeout_ms = 500;
    multi_reactor_server s(cfg);
    attach_echo(s);
    const bool started = s.start();
    const ring_status st = s.ring_status();
    bool ok = (started == expect_start);
    if (expect_start) {
        ok = ok && st.reason == "fallback_e" && st.ring_active == false &&
             st.live_rings == 0;
    } else {
        ok = ok && st.reason == "fallback_refused_e_unavailable" &&
             st.stage == "e_recheck" && st.raw_errno == EMFILE &&
             s.port() == 0 && st.live_rings == 0 && !st.ring_active;
    }
    if (ok && expect_start) {
        harness::peer p;
        ok = static_cast<bool>(p.connect(s.port()));
    }
    s.stop();
    if (!ok) {
        std::fprintf(stderr,
                     "e_recheck_limit(%ju) FAILED: started=%d reason=%s "
                     "stage=%s errno=%d\n",
                     static_cast<uintmax_t>(soft_hard), started ? 1 : 0,
                     st.reason.c_str(), st.stage.c_str(), st.raw_errno);
        std::fflush(stderr);
        return 1;
    }
    return 0;
}

void case_fork_controls() {
    std::printf("fork negative controls: unprovable retirement, E recheck\n");
    run_in_child("unprovable auto", []() {
        return unprovable_child("auto");
    });
    run_in_child("unprovable strict", []() {
        return unprovable_child("require_uring");
    });
    run_in_child("e_recheck EMFILE auto", []() { return e_recheck_child(); });
    run_in_child("e_recheck 4-reactor limit 125 refused", []() {
        return e_recheck_limit_child(125, false);
    });
    run_in_child("e_recheck 4-reactor limit 126 admitted", []() {
        return e_recheck_limit_child(126, true);
    });
}

__attribute__((noinline)) int scuff_stack_canary() {
    volatile uint8_t buf[32768];
    for (size_t i = 0; i < sizeof(buf); ++i) {
        buf[i] = 0xA5U;
    }
    unsigned sum = 0;
    for (size_t i = 0; i < sizeof(buf); ++i) {
        sum += buf[i];
    }
    return sum == sizeof(buf) * 0xA5U ? 0 : -1;
}

// D01 regression: quarantined pre-check probe memory must live on the heap and
// remain valid for late kernel writes after start() rollback, sub_reactor
// destruction, and stack scuffing (never a dead steps_ok stack frame).
int unprovable_probe_heap_child() {
    policy::mode.store(policy::simulated_ok, std::memory_order_relaxed);
    policy::drop_all_target_cqes_after_cancel.store(true,
                                                   std::memory_order_relaxed);

    uintptr_t ta_addr = 0;
    uintptr_t mh_addr = 0;
    uintptr_t iov0_addr = 0;
    uintptr_t lo = 0;
    uintptr_t hi = 0;
    int close_calls = -1;
    {
        auto cfg = base_cfg("auto", 1);
        cfg.io_uring_precheck_timeout_ms = 300;
        multi_reactor_server s(cfg);
        attach_echo(s);
        const bool started = s.start();
        const ring_status st = s.ring_status();
        ta_addr = policy::precheck_ta_buf_addr.load();
        mh_addr = policy::precheck_send_msghdr_addr.load();
        iov0_addr = policy::precheck_send_iov0_addr.load();
        // Bounds of the reactor thread that ran pre-check (recorded in mock).
        lo = policy::precheck_ta_stack_lo.load();
        hi = policy::precheck_ta_stack_hi.load();
        s.stop();
        close_calls = policy::close_ring_calls.load();
        const bool ok = !started &&
                        st.reason == "unprovable_retirement" &&
                        st.stage == "precheck_timeout" &&
                        !st.ring_active && s.port() == 0 && close_calls == 0;
        if (!ok) {
            std::fprintf(stderr,
                         "D01 setup failed: started=%d reason=%s closes=%d\n",
                         started ? 1 : 0, st.reason.c_str(), close_calls);
            std::fflush(stderr);
            return 4;
        }
    }  // sub_reactor objects were already destroyed by start() rollback.

    const bool off_stack =
        ta_addr != 0 && mh_addr != 0 && iov0_addr != 0 &&
        lo != 0 && hi > lo &&
        (ta_addr + 8 <= lo || ta_addr >= hi) &&
        (mh_addr + sizeof(struct msghdr) <= lo || mh_addr >= hi) &&
        (iov0_addr + 4 <= lo || iov0_addr >= hi);
    if (!off_stack) {
        std::fprintf(stderr,
                     "D01 probe memory on stack: ta=%p mh=%p iov0=%p "
                     "stack=[%p,%p)\n",
                     reinterpret_cast<void*>(ta_addr),
                     reinterpret_cast<void*>(mh_addr),
                     reinterpret_cast<void*>(iov0_addr),
                     reinterpret_cast<void*>(lo),
                     reinterpret_cast<void*>(hi));
        std::fflush(stderr);
        return 5;
    }

    if (scuff_stack_canary() != 0) return 6;
    const uint8_t late_bytes[8] = {1, 2, 3, 4, 5, 6, 7, 8};
    std::memcpy(reinterpret_cast<void*>(ta_addr), late_bytes,
                sizeof(late_bytes));
    uint8_t readback[8] = {0};
    std::memcpy(readback, reinterpret_cast<const void*>(ta_addr),
                sizeof(readback));
    if (std::memcmp(readback, late_bytes, sizeof(late_bytes)) != 0 ||
        scuff_stack_canary() != 0) {
        return 7;
    }
    return 0;
}

// D02 regression: unprovable retirement must latch the server object so a
// later start() (even with a now-healthy ring policy, after stop()) refuses
// and preserves the original unprovable_retirement ring_status diagnostic.
int unprovable_restart_refused_child() {
    policy::mode.store(policy::simulated_ok, std::memory_order_relaxed);
    policy::drop_all_target_cqes_after_cancel.store(true,
                                                   std::memory_order_relaxed);
    auto cfg = base_cfg("auto", 1);
    cfg.io_uring_precheck_timeout_ms = 300;
    multi_reactor_server s(cfg);
    attach_echo(s);

    const bool first = s.start();
    const ring_status st1 = s.ring_status();
    if (first || st1.reason != "unprovable_retirement" || s.port() != 0) {
        std::fprintf(stderr, "D02 first start unexpected: first=%d %s\n",
                     first ? 1 : 0, st_detail(st1).c_str());
        std::fflush(stderr);
        return 2;
    }

    // Healthy policy again: an unlatched rollback would restart cleanly here
    // and bind a fresh listener.
    policy::drop_all_target_cqes_after_cancel.store(false,
                                                   std::memory_order_relaxed);
    const bool second = s.start();
    const ring_status st2 = s.ring_status();
    if (second || s.is_running() || s.port() != 0 ||
        st2.reason != "unprovable_retirement") {
        std::fprintf(stderr,
                     "D02 second start not refused: second=%d port=%u %s\n",
                     second ? 1 : 0, static_cast<unsigned>(s.port()),
                     st_detail(st2).c_str());
        std::fflush(stderr);
        s.stop();
        return 3;
    }

    s.stop();
    const bool third = s.start();
    s.stop();
    if (third || s.is_running() || s.port() != 0) {
        std::fprintf(stderr, "D02 start after stop() not refused\n");
        std::fflush(stderr);
        return 4;
    }
    return 0;
}

void case_quarantine_memory_and_restart_latch() {
    std::printf("unprovable quarantine heap probes and restart latch\n");
    policy::reset();
    run_in_child("unprovable probes off stack", unprovable_probe_heap_child);
    policy::reset();
    run_in_child("unprovable restart latched",
                 unprovable_restart_refused_child);
    policy::reset();
}

void case_healthy_simulated(const char* policy_name, bool cancel_first) {
    std::printf("healthy simulated %s (cancel_first=%d)\n", policy_name,
                cancel_first ? 1 : 0);
    policy::reset();
    policy::mode = policy::simulated_ok;
    policy::cancel_first_in_race.store(cancel_first);

    auto cfg = base_cfg(policy_name, 4);
    multi_reactor_server s(cfg);
    attach_echo(s);

    for (int round = 0; round < 3; ++round) {
        const bool started = s.start();
        const ring_status pre = s.ring_status();
        harness::expect(started, "healthy start() true", st_detail(pre));
        const ring_status st = s.ring_status();
        harness::expect(st.ring_active &&
                            st.reason == "precheck_ok" &&
                            st.stage == "none" && st.raw_errno == 0 &&
                            st.effective == "E" && st.requested == policy_name,
                        "healthy ring_status fields", st_detail(st));
        harness::expect(st.live_rings == 4 && st.live_cq_eventfds == 4,
                        "4 live rings and 4 live CQ eventfds",
                        st_detail(st) +
                            " rf=" + std::to_string(
                                s.stats().reactor_failures.load()) +
                            " is_running=" +
                            std::to_string(s.is_running() ? 1 : 0));
        harness::expect(st.sq_entries >= 64 && st.cq_entries >= 64 &&
                            st.features != 0 && st.liburing_version == "2.1",
                        "reported SQ/CQ depths, features and liburing 2.1");
        harness::expect(policy::last_open_flags.load() == 0,
                        "open_ring flags always 0 (no SQPOLL/DEFER_TASKRUN)");
        if (cancel_first) {
            harness::expect(
                policy::cancel_hits_pending.load() >= 8,
                "10a+10b cancels both hit pending targets (-ECANCELED)");
        } else if (round == 0) {
            harness::expect(
                policy::race_target_completed.load() >= 4 &&
                    policy::cancel_misses_completed.load() >= 4,
                "10b race completed target (res=8) and cancel -ENOENT");
        }
        expect_echo(s, "healthy ring-active E path");
        harness::expect(s.ring_status().unexpected_cqes == 0,
                        "no unexpected CQEs on idle ring");
        s.stop();
        const ring_status after = s.ring_status();
        harness::expect(after.live_rings == 0 &&
                            after.live_cq_eventfds == 0 &&
                            !after.ring_active &&
                            after.total_ring_opens == after.total_ring_closes,
                        "stop() closed all rings and CQ eventfds");
        harness::expect(policy::open_handles.load() == 0,
                        "all mock handles freed after stop()");
    }
}

void case_epoll_policy_no_ring_calls() {
    std::printf("enhanced policy=epoll makes zero ring_policy calls\n");
    policy::reset();
    policy::mode = policy::simulated_ok;
    auto cfg = base_cfg("epoll", 2);
    multi_reactor_server s(cfg);
    attach_echo(s);
    const bool started = s.start();
    const ring_status st = s.ring_status();
    harness::expect(started && st.reason == "default_epoll" &&
                        !st.ring_active && st.live_rings == 0,
                    "epoll policy starts on E with default_epoll reason");
    harness::expect(policy::total_ring_policy_calls.load() == 0 &&
                        policy::open_ring_calls.load() == 0 &&
                        policy::submit_calls.load() == 0,
                    "epoll policy made 0 ring_policy calls");
    expect_echo(s, "epoll policy");
    s.stop();
}

struct fail_case {
    std::string name;
    std::function<void()> arm;
    const char* stage;
    int expected_errno;  // -1 means assert non-zero only
    int precheck_timeout_ms;
};

void run_failure_pair(const fail_case& fc, const char* pol) {
    policy::reset();
    policy::mode = policy::simulated_ok;
    fc.arm();

    auto cfg = base_cfg(pol, 2);
    cfg.io_uring_precheck_timeout_ms = fc.precheck_timeout_ms;
    multi_reactor_server s(cfg);
    attach_echo(s);
    const bool started = s.start();
    const ring_status st = s.ring_status();
    const std::string tag = std::string(fc.name) + " " + pol;

    if (std::string(pol) == "require_uring") {
        harness::expect(!started && st.reason == "strict_refused",
                        (tag + ": strict refused").c_str(), st_detail(st));
        harness::expect(s.port() == 0 && !st.ring_active &&
                            st.live_rings == 0 && st.live_cq_eventfds == 0 &&
                            st.effective == "E",
                        (tag + ": no port, ring, or CQ eventfd left").c_str(),
                        st_detail(st));
    } else {
        harness::expect(started && st.reason == "fallback_e",
                        (tag + ": auto fell back to E").c_str(), st_detail(st));
        harness::expect(!st.ring_active && st.live_rings == 0 &&
                            st.live_cq_eventfds == 0 &&
                            st.effective == "E" && s.port() != 0,
                        (tag + ": fallback status clean").c_str(),
                        st_detail(st));
    }
    harness::expect(st.stage == fc.stage,
                    (tag + ": stage matches").c_str(),
                    st_detail(st) + " expected_stage=" + fc.stage);
    if (fc.expected_errno >= 0) {
        harness::expect(st.raw_errno == fc.expected_errno,
                        (tag + ": raw_errno matches").c_str(), st_detail(st));
    } else {
        harness::expect(st.raw_errno != 0,
                        (tag + ": raw_errno non-zero").c_str(), st_detail(st));
    }
    harness::expect(st.total_ring_opens == st.total_ring_closes &&
                        policy::open_handles.load() == 0,
                    (tag + ": all opened rings closed").c_str(), st_detail(st));
    if (started) expect_echo(s, tag + " echo");
    s.stop();
    harness::expect(s.ring_status().live_rings == 0 &&
                        s.ring_status().live_cq_eventfds == 0,
                    (tag + ": stop() safe and clean").c_str());
}

void case_startup_failures() {
    std::vector<fail_case> cases;
    for (int e : {EPERM, ENOSYS, EINVAL, ENOMEM, EMFILE, ENFILE}) {
        fail_case fc;
        fc.name = "open_ring errno " + std::to_string(e);
        fc.arm = [e]() { policy::fail_open_ring_errno.store(e); };
        fc.stage = "queue_init";
        fc.expected_errno = e;
        fc.precheck_timeout_ms = 2000;
        cases.push_back(fc);
    }
    cases.push_back({"missing sendmsg opcode",
                     []() { policy::missing_sendmsg.store(true); },
                     "opcode_probe", EOPNOTSUPP, 2000});
    cases.push_back({"missing recv opcode",
                     []() { policy::missing_recv.store(true); },
                     "opcode_probe", EOPNOTSUPP, 2000});
    cases.push_back({"missing cancel opcode",
                     []() { policy::missing_cancel.store(true); },
                     "opcode_probe", EOPNOTSUPP, 2000});
    cases.push_back({"probe_opcodes error",
                     []() { policy::fail_probe_opcodes_errno.store(EIO); },
                     "opcode_probe", EIO, 2000});
    cases.push_back({"create_eventfd failure",
                     []() { policy::fail_create_eventfd_errno.store(EMFILE); },
                     "eventfd_create", EMFILE, 2000});
    cases.push_back({"register_eventfd failure",
                     []() {
                         policy::fail_register_eventfd_errno.store(EINVAL);
                     },
                     "register_eventfd", EINVAL, 2000});
    cases.push_back({"short sendmsg",
                     []() { policy::sendmsg_result_override.store(4); },
                     "precheck_sendmsg", EIO, 2000});
    cases.push_back({"sendmsg CQE -EPIPE",
                     []() { policy::sendmsg_result_override.store(-EPIPE); },
                     "precheck_sendmsg", EPIPE, 2000});
    cases.push_back({"recv early EOF",
                     []() { policy::recv_early_eof.store(true); },
                     "precheck_recv", EIO, 2000});
    cases.push_back({"notify suppression",
                     []() { policy::suppress_eventfd_notify.store(true); },
                     "precheck_notify", ETIMEDOUT, 400});
    cases.push_back({"duplicate target CQE",
                     []() { policy::duplicate_target_cqe.store(true); },
                     "precheck_cancel", EPROTO, 2000});
    cases.push_back({"cancel timeout",
                     []() {
                         policy::cancel_delay_ms.store(550);
                     },
                     "precheck_timeout", ETIMEDOUT, 400});
    cases.push_back({"sendmsg submit failure",
                     []() {
                         policy::fail_submit_errno.store(EIO);
                         policy::fail_submit_on_stage.store(
                             policy::submit_sendmsg);
                     },
                     "precheck_sendmsg", EIO, 2000});

    std::printf("pre-check and open_ring failure matrix (auto vs strict)\n");
    for (const fail_case& fc : cases) {
        run_failure_pair(fc, "require_uring");
        run_failure_pair(fc, "auto");
    }
}

void case_nth_ring_failure() {
    std::printf("Nth-ring open failure (4 reactors, 3rd call EMFILE)\n");
    for (const char* pol : {"require_uring", "auto"}) {
        policy::reset();
        policy::mode = policy::simulated_ok;
        policy::fail_open_ring_errno.store(EMFILE);
        policy::fail_open_ring_on_call.store(3);
        auto cfg = base_cfg(pol, 4);
        multi_reactor_server s(cfg);
        attach_echo(s);
        const bool started = s.start();
        const ring_status st = s.ring_status();
        harness::expect(policy::open_ring_calls.load() >= 3 &&
                            policy::open_ring_calls.load() <= 4,
                        "at most 4 owner open_ring attempts",
                        "calls=" + std::to_string(
                            policy::open_ring_calls.load()) +
                        " " + st_detail(st));
        harness::expect(st.total_ring_opens == st.total_ring_closes &&
                            st.live_rings == 0 && st.live_cq_eventfds == 0 &&
                            policy::open_handles.load() == 0,
                        "all successfully opened rings closed",
                        st_detail(st));
        harness::expect(st.stage == "queue_init" && st.raw_errno == EMFILE &&
                            st.failed_owner >= 0 && st.failed_owner < 4,
                        "queue_init EMFILE with failed_owner recorded",
                        st_detail(st) + " failed_owner=" +
                            std::to_string(st.failed_owner));
        if (std::string(pol) == "require_uring") {
            harness::expect(!started && st.reason == "strict_refused" &&
                                s.port() == 0 && !st.ring_active,
                            "strict Nth-ring refusal clean");
        } else {
            harness::expect(started && st.reason == "fallback_e" &&
                                !st.ring_active,
                            "auto Nth-ring fallback to E");
            expect_echo(s, "Nth-ring fallback echo");
        }
        s.stop();
    }
}

void case_ring_only_one_shot_emfile() {
    std::printf("ring-only one-shot EMFILE with normal RLIMIT falls back\n");
    policy::reset();
    policy::mode = policy::simulated_ok;
    policy::fail_open_ring_once_errno.store(EMFILE);
    auto cfg = base_cfg("auto", 2);
    multi_reactor_server s(cfg);
    attach_echo(s);
    harness::expect(s.start(), "one-shot ring EMFILE auto start() true");
    const ring_status st = s.ring_status();
    harness::expect(st.reason == "fallback_e" && st.stage == "queue_init" &&
                        st.raw_errno == EMFILE && !st.ring_active &&
                        st.live_rings == 0 && st.live_cq_eventfds == 0,
                    "one-shot ring EMFILE status fields");
    expect_echo(s, "one-shot EMFILE fallback");
    s.stop();
    harness::expect(s.ring_status().live_rings == 0 &&
                        s.ring_status().total_ring_opens ==
                            s.ring_status().total_ring_closes,
                    "one-shot fallback teardown clean");
}

void case_unknown_policy() {
    std::printf("unknown io_uring_policy refused before any ring call\n");
    policy::reset();
    policy::mode = policy::simulated_ok;
    auto cfg = base_cfg("uring", 1);
    multi_reactor_server s(cfg);
    const bool started = s.start();
    const ring_status st = s.ring_status();
    harness::expect(!started && s.port() == 0 &&
                        st.reason == "unknown_policy" &&
                        st.stage == "config" && st.raw_errno == EINVAL &&
                        st.live_rings == 0 && st.live_cq_eventfds == 0,
                    "unknown policy refusal status");
    harness::expect(policy::total_ring_policy_calls.load() == 0,
                    "unknown policy made 0 ring_policy calls");
    s.stop();
}

void case_pass_through_host() {
    std::printf("real liburing pass-through host capability check\n");
    policy::reset();
    policy::mode = policy::pass_through;

    void* h = nullptr;
    int ring_fd = -1;
    unsigned sq = 0, cq = 0, feat = 0;
    const int rc = policy::open_ring(64, 0, &h, &ring_fd, &sq, &cq, &feat);
    if (rc == 0) policy::close_ring(h);

    {
        policy::reset();
        policy::mode = policy::pass_through;
        auto cfg = base_cfg("epoll", 2);
        multi_reactor_server s(cfg);
        attach_echo(s);
        harness::expect(s.start(), "enhanced epoll pass-through start");
        harness::expect(policy::open_ring_calls.load() == 0 &&
                            policy::total_ring_policy_calls.load() == 0,
                        "enhanced epoll made 0 open_ring calls");
        expect_echo(s, "pass-through epoll");
        s.stop();
        harness::expect(s.ring_status().live_rings == 0,
                        "pass-through epoll 0 live rings");
    }

    if (rc != 0) {
        std::printf("[INFO] restricted kernel: real ring round-trip NOT "
                    "proven here (errno=%d)\n", rc);
        policy::reset();
        policy::mode = policy::pass_through;
        {
            auto cfg = base_cfg("require_uring", 2);
            multi_reactor_server s(cfg);
            attach_echo(s);
            const bool started = s.start();
            const ring_status st = s.ring_status();
            harness::expect(!started && st.reason == "strict_refused" &&
                                st.stage == "queue_init" &&
                                st.raw_errno == rc && s.port() == 0 &&
                                st.live_rings == 0 &&
                                st.live_cq_eventfds == 0,
                            "restricted host strict refuses with real errno");
            harness::expect(policy::open_ring_calls.load() > 0,
                            "restricted host strict called real open_ring");
            s.stop();
        }
        {
            auto cfg = base_cfg("auto", 2);
            multi_reactor_server s(cfg);
            attach_echo(s);
            harness::expect(s.start(), "restricted host auto start() true");
            const ring_status st = s.ring_status();
            harness::expect(st.reason == "fallback_e" &&
                                st.stage == "queue_init" &&
                                st.raw_errno == rc && !st.ring_active &&
                                st.live_rings == 0 &&
                                st.live_cq_eventfds == 0,
                            "restricted host auto fallback status");
            expect_echo(s, "restricted host auto");
            s.stop();
            harness::expect(s.ring_status().live_rings == 0,
                            "restricted host auto 0 live rings after stop");
        }
        return;
    }

    std::printf("[INFO] host supports io_uring: running real pre-check\n");
    policy::reset();
    policy::mode = policy::pass_through;
    auto cfg = base_cfg("require_uring", 2);
    multi_reactor_server s(cfg);
    attach_echo(s);
    const bool started = s.start();
    const ring_status st = s.ring_status();
    harness::expect(started && st.ring_active && st.reason == "precheck_ok" &&
                        st.live_rings == 2 && st.live_cq_eventfds == 2,
                    "real ring strict require_uring reaches ring_active");
    if (started) expect_echo(s, "real ring strict");
    s.stop();
    harness::expect(s.ring_status().live_rings == 0 &&
                        s.ring_status().live_cq_eventfds == 0 &&
                        s.ring_status().total_ring_opens ==
                            s.ring_status().total_ring_closes,
                    "real ring clean teardown on stop()");
}

}  // namespace

int main() {
    std::printf("== ring_startup_matrix ==\n");
    case_fork_controls();
    case_quarantine_memory_and_restart_latch();
    case_healthy_simulated("auto", false);
    case_healthy_simulated("require_uring", false);
    case_healthy_simulated("require_uring", true);
    case_epoll_policy_no_ring_calls();
    case_startup_failures();
    case_nth_ring_failure();
    case_ring_only_one_shot_emfile();
    case_unknown_policy();
    case_pass_through_host();
    return harness::finish();
}
