// verify/suites/ring_policy_default.cpp -- V01 in a no-library (E-only) build.
//
// Built WITHOUT TCP_SERVER_ENABLE_IO_URING and WITHOUT -luring (one of the
// default verify/run.sh configurations). A local recording policy is bound via
// TCP_SERVER_RING_POLICY before including the server header: any accidental
// call into ring_policy is counted, and none of its bodies ever touches a ring.

#include <dirent.h>
#include <unistd.h>

#include <atomic>
#include <cerrno>
#include <cinttypes>
#include <cstddef>
#include <cstdint>
#include <cstdio>
#include <string>
#include <type_traits>
#include <vector>

namespace industrial {
struct ring_cqe;
}
struct msghdr;

namespace ring_default_test {

struct recording_policy {
    inline static std::atomic<uint64_t> n_total{0};
    inline static std::atomic<uint64_t> n_open_ring{0};
    inline static std::atomic<uint64_t> n_close_ring{0};
    inline static std::atomic<uint64_t> n_probe_opcodes{0};
    inline static std::atomic<uint64_t> n_create_eventfd{0};
    inline static std::atomic<uint64_t> n_register_cq_eventfd{0};
    inline static std::atomic<uint64_t> n_unregister_cq_eventfd{0};
    inline static std::atomic<uint64_t> n_get_sqe{0};
    inline static std::atomic<uint64_t> n_prep_sendmsg{0};
    inline static std::atomic<uint64_t> n_prep_recv{0};
    inline static std::atomic<uint64_t> n_prep_cancel{0};
    inline static std::atomic<uint64_t> n_submit{0};
    inline static std::atomic<uint64_t> n_reap{0};

    static uint64_t total_calls() noexcept {
        return n_total.load(std::memory_order_relaxed);
    }

    static void reset() noexcept {
        n_total.store(0, std::memory_order_relaxed);
        n_open_ring.store(0, std::memory_order_relaxed);
        n_close_ring.store(0, std::memory_order_relaxed);
        n_probe_opcodes.store(0, std::memory_order_relaxed);
        n_create_eventfd.store(0, std::memory_order_relaxed);
        n_register_cq_eventfd.store(0, std::memory_order_relaxed);
        n_unregister_cq_eventfd.store(0, std::memory_order_relaxed);
        n_get_sqe.store(0, std::memory_order_relaxed);
        n_prep_sendmsg.store(0, std::memory_order_relaxed);
        n_prep_recv.store(0, std::memory_order_relaxed);
        n_prep_cancel.store(0, std::memory_order_relaxed);
        n_submit.store(0, std::memory_order_relaxed);
        n_reap.store(0, std::memory_order_relaxed);
    }

    static int open_ring(unsigned entries, unsigned flags, void** handle,
                         int* ring_fd, unsigned* sq_entries,
                         unsigned* cq_entries, unsigned* features) noexcept;
    static void close_ring(void* handle) noexcept;
    static int probe_opcodes(void* handle, bool* sendmsg_ok, bool* recv_ok,
                             bool* cancel_ok) noexcept;
    static int create_eventfd() noexcept;
    static int register_cq_eventfd(void* handle, int efd) noexcept;
    static void unregister_cq_eventfd(void* handle) noexcept;
    static void* get_sqe(void* handle) noexcept;
    static void prep_sendmsg(void* sqe, int fd, const struct msghdr* msg,
                             int flags, uint64_t user_data) noexcept;
    static void prep_recv(void* sqe, int fd, void* buf, size_t len,
                          uint64_t user_data) noexcept;
    static void prep_cancel(void* sqe, uint64_t target_user_data,
                            uint64_t cancel_user_data) noexcept;
    static int submit(void* handle, unsigned* submitted) noexcept;
    static unsigned reap(void* handle, industrial::ring_cqe* out,
                         unsigned max_count) noexcept;
};

}  // namespace ring_default_test

#define TCP_SERVER_RING_POLICY ring_default_test::recording_policy
#include "harness.h"

namespace ring_default_test {

inline int recording_policy::open_ring(
        unsigned entries, unsigned flags, void** handle, int* ring_fd,
        unsigned* sq_entries, unsigned* cq_entries,
        unsigned* features) noexcept {
    (void)entries; (void)flags; (void)handle; (void)ring_fd;
    (void)sq_entries; (void)cq_entries; (void)features;
    n_open_ring.fetch_add(1, std::memory_order_relaxed);
    n_total.fetch_add(1, std::memory_order_relaxed);
    return ENOSYS;
}

inline void recording_policy::close_ring(void* handle) noexcept {
    (void)handle;
    n_close_ring.fetch_add(1, std::memory_order_relaxed);
    n_total.fetch_add(1, std::memory_order_relaxed);
}

inline int recording_policy::probe_opcodes(
        void* handle, bool* sendmsg_ok, bool* recv_ok,
        bool* cancel_ok) noexcept {
    (void)handle; (void)sendmsg_ok; (void)recv_ok; (void)cancel_ok;
    n_probe_opcodes.fetch_add(1, std::memory_order_relaxed);
    n_total.fetch_add(1, std::memory_order_relaxed);
    return ENOSYS;
}

inline int recording_policy::create_eventfd() noexcept {
    n_create_eventfd.fetch_add(1, std::memory_order_relaxed);
    n_total.fetch_add(1, std::memory_order_relaxed);
    errno = ENOSYS;
    return -1;
}

inline int recording_policy::register_cq_eventfd(void* handle,
                                                 int efd) noexcept {
    (void)handle; (void)efd;
    n_register_cq_eventfd.fetch_add(1, std::memory_order_relaxed);
    n_total.fetch_add(1, std::memory_order_relaxed);
    return ENOSYS;
}

inline void recording_policy::unregister_cq_eventfd(void* handle) noexcept {
    (void)handle;
    n_unregister_cq_eventfd.fetch_add(1, std::memory_order_relaxed);
    n_total.fetch_add(1, std::memory_order_relaxed);
}

inline void* recording_policy::get_sqe(void* handle) noexcept {
    (void)handle;
    n_get_sqe.fetch_add(1, std::memory_order_relaxed);
    n_total.fetch_add(1, std::memory_order_relaxed);
    return nullptr;
}

inline void recording_policy::prep_sendmsg(
        void* sqe, int fd, const struct msghdr* msg, int flags,
        uint64_t user_data) noexcept {
    (void)sqe; (void)fd; (void)msg; (void)flags; (void)user_data;
    n_prep_sendmsg.fetch_add(1, std::memory_order_relaxed);
    n_total.fetch_add(1, std::memory_order_relaxed);
}

inline void recording_policy::prep_recv(
        void* sqe, int fd, void* buf, size_t len, uint64_t user_data) noexcept {
    (void)sqe; (void)fd; (void)buf; (void)len; (void)user_data;
    n_prep_recv.fetch_add(1, std::memory_order_relaxed);
    n_total.fetch_add(1, std::memory_order_relaxed);
}

inline void recording_policy::prep_cancel(
        void* sqe, uint64_t target_user_data,
        uint64_t cancel_user_data) noexcept {
    (void)sqe; (void)target_user_data; (void)cancel_user_data;
    n_prep_cancel.fetch_add(1, std::memory_order_relaxed);
    n_total.fetch_add(1, std::memory_order_relaxed);
}

inline int recording_policy::submit(void* handle,
                                    unsigned* submitted) noexcept {
    (void)handle; (void)submitted;
    n_submit.fetch_add(1, std::memory_order_relaxed);
    n_total.fetch_add(1, std::memory_order_relaxed);
    return ENOSYS;
}

inline unsigned recording_policy::reap(
        void* handle, industrial::ring_cqe* out, unsigned max_count) noexcept {
    (void)handle; (void)out; (void)max_count;
    n_reap.fetch_add(1, std::memory_order_relaxed);
    n_total.fetch_add(1, std::memory_order_relaxed);
    return 0;
}

}  // namespace ring_default_test

namespace {

using industrial::frame_type;
using industrial::multi_reactor_server;
using ring_default_test::recording_policy;

static_assert(std::is_same<industrial::ring_policy, recording_policy>::value,
              "TCP_SERVER_RING_POLICY must select recording_policy");

multi_reactor_server::config base_cfg() {
    multi_reactor_server::config cfg;
    cfg.bind_addr    = "127.0.0.1";
    cfg.port         = 0;
    cfg.num_reactors = 1;
    cfg.tick_ms      = 50;
    return cfg;
}

int64_t count_open_fds() {
    DIR* dir = opendir("/proc/self/fd");
    if (dir == nullptr) return -1;
    int64_t count = 0;
    for (;;) {
        struct dirent* entry = readdir(dir);
        if (entry == nullptr) break;
        if (entry->d_name[0] == '.' &&
            (entry->d_name[1] == '\0' ||
             (entry->d_name[1] == '.' && entry->d_name[2] == '\0'))) {
            continue;
        }
        ++count;
    }
    closedir(dir);
    return count;
}

void expect_stopped_ring_status(const industrial::ring_status& st,
                                const char* label) {
    const std::string prefix(label);
    harness::expect(!st.ring_active, (prefix + ": ring_active false").c_str());
    harness::expect(st.effective == "E", (prefix + ": effective E").c_str());
    harness::expect(st.live_rings == 0,
                    (prefix + ": live_rings == 0").c_str());
    harness::expect(st.live_cq_eventfds == 0,
                    (prefix + ": live_cq_eventfds == 0").c_str());
    harness::expect(st.liburing_version == "none",
                    (prefix + ": liburing_version none").c_str());
    harness::expect(st.business_rx_submitted == 0 && st.business_rx_cqes == 0 &&
                    st.business_rx_cancel_submitted == 0 &&
                    st.business_rx_cancel_cqes == 0,
                    (prefix + ": business RX counters 0").c_str());
    harness::expect(st.business_tx_submitted == 0 && st.business_tx_cqes == 0 &&
                    st.business_cancel_submitted == 0 &&
                    st.business_cancel_cqes == 0,
                    (prefix + ": business TX counters 0").c_str());
}

void expect_echo_round_trip(industrial::multi_reactor_server& server,
                            const char* label) {
    const std::string prefix(label);
    harness::peer peer;
    harness::expect(peer.connect(server.port()).ok,
                    (prefix + ": client connected").c_str());
    if (!peer.connected()) return;
    const char payload[] = "v01-echo-payload";
    harness::expect(peer.send(frame_type::DATA, payload, sizeof(payload)).ok,
                    (prefix + ": DATA frame sent").c_str());
    harness::frame reply;
    const bool got = peer.expect_frame(&reply, 2000).ok;
    harness::expect(got, (prefix + ": reply frame received").c_str());
    if (got) {
        const std::vector<uint8_t> want(payload, payload + sizeof(payload));
        harness::expect(reply.type == frame_type::DATA &&
                        reply.payload == want,
                        (prefix + ": DATA reply has exact payload").c_str());
    }
}

void expect_zero_policy_calls(const char* label) {
    harness::expect(recording_policy::total_calls() == 0,
                    (std::string(label) + ": 0 ring_policy calls").c_str());
}

void run_epoll_serving(const char* label, bool force_policy) {
    std::printf("[case] %s\n", label);
    recording_policy::reset();
    multi_reactor_server::config cfg = base_cfg();
    if (force_policy) cfg.io_uring_policy = "epoll";
    else harness::expect(cfg.io_uring_policy == "epoll",
                         "untouched config defaults io_uring_policy to epoll");
    {
        multi_reactor_server server(cfg);
        server.set_message_handler(
            [&server](uint64_t id, const uint8_t* p, size_t n) {
                (void)server.send_to(id, p, n);
            });
        const bool ok = server.start();
        harness::expect(ok, (std::string(label) + ": start() true").c_str());
        if (ok) {
            harness::expect(server.port() > 0,
                            (std::string(label) + ": port() > 0").c_str());
            const industrial::ring_status st = server.ring_status();
            harness::expect(st.requested == "epoll",
                            (std::string(label) + ": requested epoll").c_str());
            const std::string label_str(label);
            harness::expect(st.reason == "default_epoll",
                            (label_str + ": reason default_epoll").c_str());
            harness::expect(st.stage == "none",
                            (std::string(label) + ": stage none").c_str());
            harness::expect(st.raw_errno == 0,
                            (std::string(label) + ": raw_errno 0").c_str());
            expect_stopped_ring_status(st, label);
            expect_echo_round_trip(server, label);
        }
        server.stop();
        expect_stopped_ring_status(server.ring_status(), label);
    }
    expect_zero_policy_calls(label);
}

void case_default_untouched() {
    run_epoll_serving("default untouched epoll", false);
}

void case_forced_epoll() {
    run_epoll_serving("forced epoll", true);
}

void case_auto_non_enhanced() {
    std::printf("[case] auto in E-only build\n");
    recording_policy::reset();
    multi_reactor_server::config cfg = base_cfg();
    cfg.io_uring_policy = "auto";
    {
        multi_reactor_server server(cfg);
        server.set_message_handler(
            [&server](uint64_t id, const uint8_t* p, size_t n) {
                (void)server.send_to(id, p, n);
            });
        const bool ok = server.start();
        harness::expect(ok, "auto E-only: start() true");
        if (ok) {
            harness::expect(server.port() > 0, "auto E-only: port() > 0");
            const industrial::ring_status st = server.ring_status();
            harness::expect(st.reason == "build_without_ring_auto",
                            "auto E-only: reason build_without_ring_auto");
            harness::expect(st.stage == "none", "auto E-only: stage none");
            harness::expect(st.raw_errno == 0, "auto E-only: raw_errno 0");
            expect_stopped_ring_status(st, "auto E-only");
            expect_echo_round_trip(server, "auto E-only");
        }
        server.stop();
        expect_stopped_ring_status(server.ring_status(), "auto E-only stop");
    }
    expect_zero_policy_calls("auto E-only (no probe)");
}

void case_require_uring_non_enhanced() {
    std::printf("[case] require_uring in E-only build\n");
    recording_policy::reset();
    multi_reactor_server::config cfg = base_cfg();
    cfg.io_uring_policy = "require_uring";
    {
        multi_reactor_server server(cfg);
        harness::expect(!server.start(), "require_uring E-only: start() false");
        harness::expect(server.port() == 0,
                        "require_uring E-only: port() == 0");
        const industrial::ring_status st = server.ring_status();
        harness::expect(st.reason == "build_without_ring_strict",
                        "require_uring: reason build_without_ring_strict");
        harness::expect(st.stage == "build_capability",
                        "require_uring: stage build_capability");
        harness::expect(st.raw_errno == ENOSYS,
                        "require_uring: raw_errno ENOSYS");
        harness::expect(st.requested == "require_uring",
                        "require_uring: requested preserved");
        expect_stopped_ring_status(st, "require_uring");
        server.stop();
        harness::expect(server.ring_status().live_rings == 0,
                        "require_uring: stop() after refusal safe");
        harness::expect(!server.start(),
                        "require_uring: repeated start() refuses again");
        server.stop();
    }
    expect_zero_policy_calls("require_uring E-only");
}

void case_unknown_policy(const std::string& name) {
    std::printf("[case] unknown policy '%s'\n", name.c_str());
    recording_policy::reset();
    multi_reactor_server::config cfg = base_cfg();
    cfg.io_uring_policy = name;
    {
        multi_reactor_server server(cfg);
        harness::expect(!server.start(), "unknown policy: start() false");
        harness::expect(server.port() == 0, "unknown policy: port() == 0");
        const industrial::ring_status st = server.ring_status();
        harness::expect(st.reason == "unknown_policy",
                        "unknown policy: reason unknown_policy");
        harness::expect(st.stage == "config",
                        "unknown policy: stage config");
        harness::expect(st.raw_errno == EINVAL,
                        "unknown policy: raw_errno EINVAL");
        expect_stopped_ring_status(st, "unknown policy");
        server.stop();
    }
    expect_zero_policy_calls("unknown policy");
}

void case_invalid_ring_config() {
    std::printf("[case] invalid ring config fields\n");
    {
        recording_policy::reset();
        multi_reactor_server::config cfg = base_cfg();
        cfg.io_uring_entries = 0;
        multi_reactor_server server(cfg);
        harness::expect(!server.start(), "entries=0 (epoll): start() false");
        harness::expect(server.port() == 0, "entries=0 (epoll): port() == 0");
        const industrial::ring_status st = server.ring_status();
        harness::expect(st.reason == "invalid_config",
                        "entries=0: reason invalid_config");
        harness::expect(st.stage == "config", "entries=0: stage config");
        harness::expect(st.raw_errno == EINVAL, "entries=0: raw_errno EINVAL");
        server.stop();
        expect_zero_policy_calls("entries=0 (epoll)");
    }
    {
        recording_policy::reset();
        multi_reactor_server::config cfg = base_cfg();
        cfg.io_uring_policy = "auto";
        cfg.io_uring_entries = 0;
        multi_reactor_server server(cfg);
        harness::expect(!server.start(), "entries=0 (auto): start() false");
        harness::expect(server.port() == 0, "entries=0 (auto): port() == 0");
        harness::expect(server.ring_status().raw_errno == EINVAL,
                        "entries=0 (auto): raw_errno EINVAL");
        server.stop();
        expect_zero_policy_calls("entries=0 (auto)");
    }
    {
        recording_policy::reset();
        multi_reactor_server::config cfg = base_cfg();
        cfg.io_uring_precheck_timeout_ms = 0;
        multi_reactor_server server(cfg);
        harness::expect(!server.start(), "timeout=0 (epoll): start() false");
        harness::expect(server.port() == 0, "timeout=0 (epoll): port() == 0");
        const industrial::ring_status st = server.ring_status();
        harness::expect(st.reason == "invalid_config",
                        "timeout=0: reason invalid_config");
        harness::expect(st.raw_errno == EINVAL, "timeout=0: raw_errno EINVAL");
        server.stop();
        expect_zero_policy_calls("timeout=0 (epoll)");
    }
}

void case_io_uring_rx_e_only() {
    std::printf("[case] io_uring_rx combinations in E-only build\n");
    // epoll + io_uring_rx (with or without io_uring_tx) must refuse pre-listen
    // with invalid_config / EINVAL, exactly like epoll + io_uring_tx.
    const bool tx_flags[] = {false, true};
    for (bool tx : tx_flags) {
        {
            recording_policy::reset();
            multi_reactor_server::config cfg = base_cfg();
            cfg.io_uring_policy = "epoll";
            cfg.io_uring_rx = true;
            cfg.io_uring_tx = tx;
            multi_reactor_server server(cfg);
            harness::expect(!server.start(),
                            "epoll + io_uring_rx E-only: start() false");
            harness::expect(server.port() == 0,
                            "epoll + io_uring_rx E-only: port() == 0");
            const industrial::ring_status st = server.ring_status();
            harness::expect(st.reason == "invalid_config",
                            "epoll + io_uring_rx: reason invalid_config");
            harness::expect(st.stage == "config",
                            "epoll + io_uring_rx: stage config");
            harness::expect(st.raw_errno == EINVAL,
                            "epoll + io_uring_rx: raw_errno EINVAL");
            expect_stopped_ring_status(st, "epoll + io_uring_rx");
            server.stop();
            expect_stopped_ring_status(server.ring_status(),
                                       "epoll + io_uring_rx stop");
        }
        {
            // auto without ring support falls back to E with zero probes and
            // serves echo on E even when both io_uring flags are set.
            recording_policy::reset();
            multi_reactor_server::config cfg = base_cfg();
            cfg.io_uring_policy = "auto";
            cfg.io_uring_rx = true;
            cfg.io_uring_tx = tx;
            multi_reactor_server server(cfg);
            server.set_message_handler(
                [&server](uint64_t id, const uint8_t* p, size_t n) {
                    (void)server.send_to(id, p, n);
                });
            harness::expect(server.start(), "auto + io_uring_rx: start() true");
            if (server.port() > 0) {
                const industrial::ring_status st = server.ring_status();
                harness::expect(st.reason == "build_without_ring_auto",
                                "auto + io_uring_rx: build_without_ring_auto");
                expect_stopped_ring_status(st, "auto + io_uring_rx");
                expect_echo_round_trip(server, "auto + io_uring_rx");
                expect_stopped_ring_status(server.ring_status(),
                                           "auto + io_uring_rx after echo");
            }
            server.stop();
            expect_stopped_ring_status(server.ring_status(),
                                       "auto + io_uring_rx stop");
        }
        {
            recording_policy::reset();
            multi_reactor_server::config cfg = base_cfg();
            cfg.io_uring_policy = "require_uring";
            cfg.io_uring_rx = true;
            cfg.io_uring_tx = tx;
            multi_reactor_server server(cfg);
            const bool started = server.start();
            harness::expect(!started,
                            "require_uring + rx E-only: start() false");
            const industrial::ring_status st = server.ring_status();
            harness::expect(st.reason == "build_without_ring_strict",
                            "require_uring + io_uring_rx: reason strict");
            harness::expect(st.stage == "build_capability" &&
                            st.raw_errno == ENOSYS,
                            "require_uring + io_uring_rx: stage/errno");
            expect_stopped_ring_status(st, "require_uring + io_uring_rx");
            server.stop();
        }
        const char* tag = tx ? " with io_uring_tx" : " alone";
        const std::string label = std::string("E-only io_uring_rx") + tag;
        expect_zero_policy_calls(label.c_str());
    }
}

void case_hygiene_and_recovery() {
    std::printf("[case] sequential hygiene and fresh-instance recovery\n");
    const int64_t fds_before = count_open_fds();
    for (int round = 0; round < 3; ++round) {
        case_default_untouched();
        case_forced_epoll();
        case_auto_non_enhanced();
        case_require_uring_non_enhanced();
        case_unknown_policy("uring");
        case_unknown_policy("");
        case_invalid_ring_config();
        case_io_uring_rx_e_only();
        // A fresh epoll instance starts cleanly right after refusals.
        run_epoll_serving("fresh epoll after refusals", true);
    }
    const int64_t fds_after = count_open_fds();
    std::printf("  open fds before=%" PRId64 " after=%" PRId64 "\n",
                fds_before, fds_after);
    harness::expect(fds_before >= 0 && fds_after == fds_before,
                    "no leaked fds across sequential runs and refusals");
}

}  // namespace

int main() {
    setvbuf(stdout, nullptr, _IONBF, 0);
    std::printf("sizeof(config)=%zu sizeof(server)=%zu\n",
                sizeof(multi_reactor_server::config),
                sizeof(multi_reactor_server));
    case_default_untouched();
    case_forced_epoll();
    case_auto_non_enhanced();
    case_require_uring_non_enhanced();
    case_unknown_policy("uring");
    case_unknown_policy("");
    case_invalid_ring_config();
    case_io_uring_rx_e_only();
    case_hygiene_and_recovery();
    std::printf("\n");
    return harness::finish();
}
