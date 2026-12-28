// verify/support/test_ring_policy.h -- G3 test double for ring_policy.
//
// Include pattern (single-TU ODR rule):
//   This header MUST be the FIRST header included by a suite that uses it.
//   It defines TCP_SERVER_ENABLE_IO_URING=1 and
//   TCP_SERVER_RING_POLICY=test_ring::policy (unless already defined),
//   forward-declares industrial::ring_cqe and ::msghdr, declares
//   test_ring::policy completely (method prototypes use pointers/scalars
//   only, so the incomplete ring_cqe is fine by value only in pointers),
//   and THEN includes "tcp-server-mt.h". The mock handle definition and all
//   out-of-class `inline` method definitions appear AFTER tcp-server-mt.h,
//   where industrial::ring_cqe and industrial::default_ring_policy are
//   complete. All state is `inline static`, so multiple TUs including this
//   header with the same macro settings link cleanly.
//
// Modes:
//   policy::pass_through (default): delegates every call to
//     industrial::default_ring_policy while still counting every call.
//   policy::simulated_ok: userspace fake ring. No io_uring_* syscall is ever
//     made. Each fake handle owns a real eventfd as its fake ring fd, queues
//     real ring_cqe values into a deque, and drives real nonblocking
//     sendmsg/recv/cancel against the real loopback sockets passed by the
//     pre-check. Whenever CQEs are pushed into the fake CQ, uint64_t{1} is
//     written ONCE to the registered real CQ eventfd (unless suppressed),
//     so real epoll wakeup, eventfd coalescing and CQ draining are tested.
//
// Knob notes:
//   - All knobs and counters are atomics so tests can arm them from the main
//     thread while owner threads read them (TSan-clean).
//   - fail_open_ring_on_call (1-based) fails ONLY the Nth open_ring call
//     across threads, using fail_open_ring_errno (EMFILE if that is 0).
//     When fail_open_ring_on_call == 0, fail_open_ring_errno fails every
//     open_ring call persistently. fail_open_ring_once_errno fails one
//     call once and disarms itself.
//   - fail_submit_errno / fail_submit_on_stage fire ONCE per reset():
//     *submitted is set to 0 and those SQEs are never executed, so pre-check
//     cleanup never tries to cancel operations that never entered the ring.
//     fail_submit_on_stage restricts firing to the named pre-check sub-stage
//     (matched by SQE kind and pre-check user_data tokens).
//   - duplicate_target_cqe emits one extra copy of a pre-check cancel target
//     CQE (0x50520004/0x50520005) AFTER the pump has reaped the first pair,
//     so failure lands on stage == "precheck_cancel" (EPROTO) with both
//     tokens already accounted for and cleanup retires cleanly.
//   - cancel_delay_ms / cancel_delay_ticks defer pre-check cancel SQEs
//     (cancel user_data 0x50530004/0x50530005), never cleanup cancels.
//   - cancel_first_in_race is latched into each fake handle at open_ring:
//     when true, the 10b race recv (0x50520005) is held pending until cancel
//     hits it (-ECANCELED / 0). When false, recv executes first and cancel
//     sees an already-completed target (target res=8 / cancel -ENOENT).
//   - cancel_delay_ms / cancel_delay_ticks defer cancel execution. For a
//     clean-fallback cancel timeout test, set precheck timeout below
//     cancel_delay_ms and keep cancel_delay_ms within timeout + grace budget.
//   - drop_all_target_cqes_after_cancel simulates lost retirement: cancel
//     removes the target from outstanding and NEVER emits its target CQE.
//     Use ONLY in a fork() child that exits via _exit(), because production
//     intentionally quarantines (never closes/frees) such rings.

#pragma once

#ifndef TCP_SERVER_ENABLE_IO_URING
#define TCP_SERVER_ENABLE_IO_URING 1
#endif

namespace test_ring { struct policy; }

#ifndef TCP_SERVER_RING_POLICY
#define TCP_SERVER_RING_POLICY test_ring::policy
#endif

#include <dirent.h>
#include <pthread.h>
#include <sys/eventfd.h>
#include <sys/resource.h>
#include <sys/socket.h>
#include <sys/uio.h>
#include <sys/wait.h>
#include <unistd.h>

#include <algorithm>
#include <array>
#include <atomic>
#include <cerrno>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <cstdio>
#include <cstring>
#include <deque>
#include <functional>
#include <memory>
#include <mutex>
#include <new>
#include <string>
#include <thread>
#include <unordered_set>
#include <vector>

struct msghdr;

namespace industrial { struct ring_cqe; }

namespace test_ring {

struct policy {
    enum class mode_kind { pass_through, simulated_ok };
    inline static constexpr mode_kind pass_through = mode_kind::pass_through;
    inline static constexpr mode_kind simulated_ok = mode_kind::simulated_ok;

    // Selectors for fail_submit_on_stage.
    enum submit_stage {
        submit_any = 0,
        submit_sendmsg = 1,
        submit_recv = 2,
        submit_eof = 3,
        submit_cancel = 4
    };

    inline static std::atomic<mode_kind> mode{mode_kind::pass_through};

    inline static std::atomic<int> fail_open_ring_errno{0};
    inline static std::atomic<int> fail_open_ring_on_call{0};
    inline static std::atomic<int> fail_open_ring_once_errno{0};
    inline static std::atomic<int> fail_probe_opcodes_errno{0};
    inline static std::atomic<bool> missing_sendmsg{false};
    inline static std::atomic<bool> missing_recv{false};
    inline static std::atomic<bool> missing_cancel{false};
    inline static std::atomic<int> fail_create_eventfd_errno{0};
    inline static std::atomic<int> fail_register_eventfd_errno{0};
    inline static std::atomic<bool> fail_get_sqe{false};
    inline static std::atomic<int> fail_submit_errno{0};
    inline static std::atomic<int> fail_submit_on_stage{submit_any};
    inline static std::atomic<bool> submit_fail_used{false};
    inline static std::atomic<int> sendmsg_result_override{-1};
    inline static std::atomic<bool> recv_early_eof{false};
    inline static std::atomic<bool> duplicate_target_cqe{false};
    inline static std::atomic<bool> drop_cancel_cqes{false};
    inline static std::atomic<bool> suppress_eventfd_notify{false};
    inline static std::atomic<bool> drop_all_target_cqes_after_cancel{false};
    inline static std::atomic<bool> cancel_first_in_race{false};
    inline static std::atomic<int> cancel_delay_ms{0};
    inline static std::atomic<int> cancel_delay_ticks{0};
    inline static std::atomic<bool> business_tx_hold{false};
    inline static std::atomic<bool> business_cancel_hold{false};
    inline static std::atomic<bool> business_rx_hold{false};
    inline static std::atomic<bool> business_rx_cancel_hold{false};

    // Last observed addresses for pre-check buffers (sendmsg stage 7 msghdr /
    // iov[0] payload, stage 10a quiet recv buffer k_ud_ta = 0x50520004). Used
    // by fork-child tests to verify quarantined probe memory is heap-owned.
    inline static std::atomic<uintptr_t> precheck_send_msghdr_addr{0};
    inline static std::atomic<uintptr_t> precheck_send_iov0_addr{0};
    inline static std::atomic<uintptr_t> precheck_ta_buf_addr{0};
    inline static std::atomic<uintptr_t> precheck_ta_stack_lo{0};
    inline static std::atomic<uintptr_t> precheck_ta_stack_hi{0};

    inline static std::atomic<uint64_t> open_ring_calls{0};
    inline static std::atomic<uint64_t> close_ring_calls{0};
    inline static std::atomic<uint64_t> probe_opcodes_calls{0};
    inline static std::atomic<uint64_t> create_eventfd_calls{0};
    inline static std::atomic<uint64_t> register_cq_eventfd_calls{0};
    inline static std::atomic<uint64_t> unregister_cq_eventfd_calls{0};
    inline static std::atomic<uint64_t> get_sqe_calls{0};
    inline static std::atomic<uint64_t> prep_sendmsg_calls{0};
    inline static std::atomic<uint64_t> prep_recv_calls{0};
    inline static std::atomic<uint64_t> prep_cancel_calls{0};
    inline static std::atomic<uint64_t> submit_calls{0};
    inline static std::atomic<uint64_t> reap_calls{0};
    inline static std::atomic<uint64_t> total_ring_policy_calls{0};
    inline static std::atomic<uint64_t> cancel_hits_pending{0};
    inline static std::atomic<uint64_t> cancel_misses_completed{0};
    inline static std::atomic<uint64_t> race_target_completed{0};
    inline static std::atomic<int64_t> open_handles{0};

    inline static std::atomic<int> last_registered_efd{-1};
    inline static std::atomic<unsigned> last_open_flags{0};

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

    static void reset() noexcept;
    // Writes uint64_t{1} to every currently registered mock CQ eventfd and
    // returns how many descriptors were written. Never touches closed fds.
    static unsigned write_spurious_cq_wakeups() noexcept;

    // G4 business TX/cancel test knobs (simulated_ok mode only; never touch
    // pre-check tokens in [0x50520000, 0x5053FFFF]).
    static void set_business_tx_hold(bool hold) noexcept;
    static void queue_business_tx_result(int res) noexcept;
    static size_t business_tx_tokens(uint64_t* out,
                                     size_t max_count) noexcept;
    static bool inject_business_tx_cqe(uint64_t target_token,
                                       int res) noexcept;
    static void queue_cancel_result(int res) noexcept;
    static unsigned release_business_tx(unsigned max_count) noexcept;
    static bool inject_raw_cqe(uint64_t user_data, int res) noexcept;
    static void set_business_cancel_hold(bool hold) noexcept;
    static unsigned release_business_cancel() noexcept;

    // G5 business RX/cancel test knobs (simulated_ok mode only; never touch
    // pre-check tokens in [0x50520000, 0x5053FFFF]).
    static void set_business_rx_hold(bool hold) noexcept;
    static void queue_business_rx_result(int res) noexcept;
    static size_t business_rx_tokens(uint64_t* out,
                                     size_t max_count) noexcept;
    static bool inject_business_rx_cqe(uint64_t target_token,
                                       int res) noexcept;
    static unsigned release_business_rx(unsigned max_count) noexcept;
    static void queue_business_rx_cancel_result(int res) noexcept;
    static void set_business_rx_cancel_hold(bool hold) noexcept;
    static unsigned release_business_rx_cancel() noexcept;

    struct fake_handle;
};

}  // namespace test_ring

#include "tcp-server-mt.h"  // NOLINT(build/include_subdir)

namespace test_ring {

struct policy::fake_handle {
    enum kind {
        kind_none = 0,
        kind_sendmsg = 1,
        kind_recv = 2,
        kind_cancel = 3
    };

    struct slot {
        bool used = false;
        bool submitted = false;
        int kind = kind_none;
        int fd = -1;
        void* buf = nullptr;
        size_t len = 0;
        size_t offered_len = 0;
        int flags = 0;
        uint64_t user_data = 0;
        uint64_t target_user_data = 0;
        uint64_t cancel_user_data = 0;
        int ticks_left = 0;
        int64_t ready_at_ms = 0;
        std::vector<std::vector<uint8_t>> iov_bytes;

        void reset_for_new_sqe() noexcept {
            used = true;
            submitted = false;
            kind = kind_none;
            fd = -1;
            buf = nullptr;
            len = 0;
            offered_len = 0;
            flags = 0;
            user_data = 0;
            target_user_data = 0;
            cancel_user_data = 0;
            ticks_left = 0;
            ready_at_ms = 0;
            iov_bytes.clear();
        }

        void finish() noexcept {
            used = false;
            submitted = false;
            kind = kind_none;
        }
    };

    std::mutex mu;
    int owned_ring_fd = -1;
    std::atomic<int> cq_efd{-1};  // fd owned and closed by production
    bool early_eof_done = false;
    bool cancel_first_race = false;
    std::deque<industrial::ring_cqe> cq;
    std::deque<industrial::ring_cqe> stage;
    bool stage_hold = false;
    std::array<slot, 1024> slots;
    std::vector<slot*> outstanding;
    std::unordered_set<uint64_t> lost_targets;
    uint64_t dup_after_reap_ud = 0;
    int dup_after_reap_res = 0;

    ~fake_handle() noexcept {
        if (owned_ring_fd >= 0) ::close(owned_ring_fd);
    }
};

namespace detail {

using fh_t = policy::fake_handle;
using slot_t = fh_t::slot;

inline int64_t mono_ms() noexcept {
    const auto now = std::chrono::steady_clock::now().time_since_epoch();
    return std::chrono::duration_cast<std::chrono::milliseconds>(now).count();
}

inline unsigned next_pow2(unsigned n) noexcept {
    if (n <= 1) return 1;
    unsigned p = 1;
    while (p < n && p < (1u << 20)) p <<= 1;
    return p;
}

inline bool is_cancel_target_token(uint64_t u) noexcept {
    return u == 0x50520004ULL || u == 0x50520005ULL;
}

inline bool is_business_tx_token(uint64_t u) noexcept {
    return (u >> 48) == 0x1000ULL;
}

inline bool is_business_cancel_token(uint64_t u) noexcept {
    return (u >> 48) == 0x1001ULL;
}

inline bool is_business_rx_token(uint64_t u) noexcept {
    return (u >> 48) == 0x2000ULL;
}

inline bool is_business_rx_cancel_token(uint64_t u) noexcept {
    return (u >> 48) == 0x2001ULL;
}

inline std::mutex& biz_results_mutex() {
    static std::mutex m;
    return m;
}

inline std::deque<int>& business_tx_results_queue() {
    static std::deque<int> q;
    return q;
}

inline std::deque<int>& business_cancel_results_queue() {
    static std::deque<int> q;
    return q;
}

inline std::deque<int>& business_rx_results_queue() {
    static std::deque<int> q;
    return q;
}

inline std::deque<int>& business_rx_cancel_results_queue() {
    static std::deque<int> q;
    return q;
}

inline std::mutex& handles_mutex() {
    static std::mutex m;
    return m;
}

inline std::vector<fh_t*>& handles_list() {
    static std::vector<fh_t*> v;
    return v;
}

// Newly produced CQEs land in `stage` for one reap tick before promotion to
// `cq`. That mirrors kernel completion latency: the pre-check pump sees an
// initial 0 from reap and therefore runs a real io_.wait() slice, observing
// the real REACTOR_CQ_TAG epoll event driven by our real eventfd write instead
// of reaping every CQE and draining the eventfd before epoll ever runs.
inline bool push_cqe(fh_t* h, uint64_t user_data, int res) noexcept {
    if (h->lost_targets.count(user_data) != 0) return false;
    industrial::ring_cqe c;
    c.user_data = user_data;
    c.res = res;
    c.flags = 0;
    // Business TX/RX/cancel CQEs go straight to the reapable CQ deque so steady
    // state handle_ring_cq_event() (which drains eventfd before its single
    // reap pass) never strands a business CQE in the pre-check stage. Pre-check
    // tokens keep the stage_hold latency model their tests rely on.
    if (is_business_tx_token(user_data) ||
        is_business_cancel_token(user_data) ||
        is_business_rx_token(user_data) ||
        is_business_rx_cancel_token(user_data)) {
        h->cq.push_back(c);
        return true;
    }
    h->stage.push_back(c);
    h->stage_hold = true;
    if (policy::duplicate_target_cqe.load(std::memory_order_relaxed) &&
        is_cancel_target_token(user_data)) {
        h->dup_after_reap_ud = user_data;
        h->dup_after_reap_res = res;
    }
    return true;
}

// Must be called with h->mu held.
inline void notify_eventfd(fh_t* h, bool pushed_cqe) noexcept {
    if (!pushed_cqe) return;
    if (policy::suppress_eventfd_notify.load(std::memory_order_relaxed))
        return;
    const int efd = h->cq_efd.load(std::memory_order_relaxed);
    if (efd < 0) return;
    const uint64_t one = 1;
    const ssize_t rc = ::write(efd, &one, sizeof(one));
    (void)rc;  // EAGAIN means the counter is already non-zero; wakeup queued.
}

inline void exec_cancel(fh_t* h, slot_t* s, bool& pushed) noexcept {
    slot_t* target = nullptr;
    for (slot_t* t : h->outstanding) {
        if (t->submitted && t->kind != fh_t::kind_cancel &&
            t->user_data == s->target_user_data) {
            target = t;
            break;
        }
    }
    if (target != nullptr) {
        target->finish();
        policy::cancel_hits_pending.fetch_add(1, std::memory_order_relaxed);
        if (policy::drop_all_target_cqes_after_cancel.load(
                std::memory_order_relaxed)) {
            h->lost_targets.insert(s->target_user_data);
        } else {
            if (push_cqe(h, s->target_user_data, -ECANCELED)) pushed = true;
        }
        if (!policy::drop_cancel_cqes.load(std::memory_order_relaxed)) {
            if (push_cqe(h, s->cancel_user_data, 0)) pushed = true;
        }
    } else {
        policy::cancel_misses_completed.fetch_add(
            1, std::memory_order_relaxed);
        if (!policy::drop_cancel_cqes.load(std::memory_order_relaxed)) {
            if (push_cqe(h, s->cancel_user_data, -ENOENT)) pushed = true;
        }
    }
    s->finish();
}

inline void purge_finished_locked(fh_t* h) noexcept {
    auto& out = h->outstanding;
    out.erase(std::remove_if(out.begin(), out.end(),
                             [](slot_t* s) { return !s->submitted; }),
              out.end());
}

// Must be called with h->mu held. Sends up to limit bytes on the real socket
// from the copied iov_bytes (capped by iov_bytes total) and pushes exactly one
// target CQE so business completion never silently strands a slot.
inline void send_business_slot_now(fh_t* h, slot_t* s, size_t limit,
                                   bool& pushed) noexcept {
    if (limit == 0) {
        if (push_cqe(h, s->user_data, 0)) pushed = true;
        s->finish();
        return;
    }
    struct iovec iov[8];
    const size_t n_iov = std::min<size_t>(s->iov_bytes.size(), 8);
    size_t left = limit;
    size_t msg_len = 0;
    size_t count = 0;
    for (size_t i = 0; i < n_iov && left > 0; ++i) {
        const size_t seg = std::min(s->iov_bytes[i].size(), left);
        iov[count].iov_base = seg > 0 ? s->iov_bytes[i].data() : nullptr;
        iov[count].iov_len = seg;
        left -= seg;
        msg_len += seg;
        ++count;
    }
    if (msg_len == 0) {
        if (push_cqe(h, s->user_data, -EAGAIN)) pushed = true;
        s->finish();
        return;
    }
    struct msghdr m {};
    m.msg_iov = iov;
    m.msg_iovlen = count;
    const ssize_t r = ::sendmsg(s->fd, &m,
                                MSG_NOSIGNAL | MSG_DONTWAIT);
    if (r >= 0) {
        if (push_cqe(h, s->user_data, static_cast<int>(r))) pushed = true;
    } else {
        if (push_cqe(h, s->user_data, -errno)) pushed = true;
    }
    s->finish();
}

// Must be called with h->mu held.
inline void complete_business_tx_with_res_locked(fh_t* h, slot_t* s, int res,
                                                 bool& pushed) noexcept {
    if (res <= 0) {
        if (push_cqe(h, s->user_data, res)) pushed = true;
        s->finish();
        return;
    }
    const size_t want =
        std::min<size_t>(static_cast<size_t>(res), s->offered_len);
    send_business_slot_now(h, s, want, pushed);
}

// Must be called with h->mu held. Consumes the business script FIFO if
// non-empty, else performs real nonblocking sendmsg for the offered lease.
inline void complete_business_tx_auto_locked(fh_t* h, slot_t* s,
                                             bool& pushed) noexcept {
    int scripted = 0;
    bool has_script = false;
    {
        std::lock_guard<std::mutex> lk(biz_results_mutex());
        auto& q = business_tx_results_queue();
        if (!q.empty()) {
            scripted = q.front();
            q.pop_front();
            has_script = true;
        }
    }
    if (has_script) {
        complete_business_tx_with_res_locked(h, s, scripted, pushed);
    } else {
        send_business_slot_now(h, s, s->offered_len, pushed);
    }
}

// Must be called with h->mu held. Business cancel control SQE completion.
inline void exec_business_cancel_locked(fh_t* h, slot_t* s,
                                        bool& pushed) noexcept {
    int scripted = 0;
    bool has_script = false;
    {
        std::lock_guard<std::mutex> lk(biz_results_mutex());
        auto& q = business_cancel_results_queue();
        if (!q.empty()) {
            scripted = q.front();
            q.pop_front();
            has_script = true;
        }
    }
    if (has_script) {
        // Override settles ONLY the control CQE; target is untouched and its
        // completion is controlled separately by the test.
        if (push_cqe(h, s->cancel_user_data, scripted)) pushed = true;
        s->finish();
        return;
    }
    exec_cancel(h, s, pushed);
}

// Must be called with h->mu held. Business RX completion with a scripted or
// injected result: res <= 0 is pushed verbatim (no socket read); res > 0
// reads real nonblocking bytes from the socket into the offered rbuf span.
inline void complete_business_rx_with_res_locked(fh_t* h, slot_t* s, int res,
                                                 bool& pushed) noexcept {
    if (res <= 0) {
        if (push_cqe(h, s->user_data, res)) pushed = true;
        s->finish();
        return;
    }
    const size_t want =
        std::min<size_t>(static_cast<size_t>(res), s->len);
    const ssize_t r = ::recv(s->fd, s->buf, want, MSG_DONTWAIT);
    if (r >= 0) {
        if (push_cqe(h, s->user_data, static_cast<int>(r))) pushed = true;
    } else {
        if (push_cqe(h, s->user_data, -errno)) pushed = true;
    }
    s->finish();
    pushed = true;
}

// Must be called with h->mu held. Consumes the business RX script FIFO if
// non-empty, else performs real nonblocking recv into the offered span.
inline void complete_business_rx_auto_locked(fh_t* h, slot_t* s,
                                             bool& pushed) noexcept {
    int scripted = 0;
    bool has_script = false;
    {
        std::lock_guard<std::mutex> lk(biz_results_mutex());
        auto& q = business_rx_results_queue();
        if (!q.empty()) {
            scripted = q.front();
            q.pop_front();
            has_script = true;
        }
    }
    if (has_script) {
        complete_business_rx_with_res_locked(h, s, scripted, pushed);
    } else {
        const ssize_t r = ::recv(s->fd, s->buf, s->len, MSG_DONTWAIT);
        if (r >= 0) {
            if (push_cqe(h, s->user_data, static_cast<int>(r))) pushed = true;
        } else {
            if (push_cqe(h, s->user_data, -errno)) pushed = true;
        }
        s->finish();
        pushed = true;
    }
}

// Must be called with h->mu held. Business RX cancel control SQE completion.
inline void exec_business_rx_cancel_locked(fh_t* h, slot_t* s,
                                           bool& pushed) noexcept {
    int scripted = 0;
    bool has_script = false;
    {
        std::lock_guard<std::mutex> lk(biz_results_mutex());
        auto& q = business_rx_cancel_results_queue();
        if (!q.empty()) {
            scripted = q.front();
            q.pop_front();
            has_script = true;
        }
    }
    if (has_script) {
        // Scripted override settles ONLY the control CQE; the target stays
        // outstanding until its own completion resolves it.
        if (push_cqe(h, s->cancel_user_data, scripted)) pushed = true;
        s->finish();
        return;
    }
    exec_cancel(h, s, pushed);
}

// Retry outstanding SQEs once. Must be called with h->mu held.
inline bool drive_locked(fh_t* h) noexcept {
    bool pushed = false;
    // Non-cancel operations first: a race pair submitted together runs the
    // recv attempt before the cancel attempt unless cancel_first_in_race
    // holds the recv pending.
    for (slot_t* s : h->outstanding) {
        if (!s->submitted || s->kind == fh_t::kind_cancel) continue;
        if (s->kind == fh_t::kind_sendmsg) {
            const int ov = policy::sendmsg_result_override.load(
                std::memory_order_relaxed);
            if (ov != -1) {
                if (push_cqe(h, s->user_data, ov)) pushed = true;
                s->finish();
                continue;
            }
            if (is_business_tx_token(s->user_data)) {
                if (policy::business_tx_hold.load(std::memory_order_relaxed))
                    continue;
                complete_business_tx_auto_locked(h, s, pushed);
                continue;
            }
            struct iovec iov[8];
            const size_t n_iov =
                std::min<size_t>(s->iov_bytes.size(), 8);
            for (size_t i = 0; i < n_iov; ++i) {
                iov[i].iov_base = s->iov_bytes[i].empty()
                                      ? nullptr
                                      : s->iov_bytes[i].data();
                iov[i].iov_len = s->iov_bytes[i].size();
            }
            struct msghdr m {};
            m.msg_iov = n_iov > 0 ? iov : nullptr;
            m.msg_iovlen = n_iov;
            const ssize_t r = ::sendmsg(
                s->fd, &m, MSG_NOSIGNAL | MSG_DONTWAIT | s->flags);
            if (r >= 0) {
                if (push_cqe(h, s->user_data, static_cast<int>(r)))
                    pushed = true;
                s->finish();
            } else {
                const int e = errno;
                if (e != EAGAIN && e != EWOULDBLOCK && e != EINTR) {
                    if (push_cqe(h, s->user_data, -e)) pushed = true;
                    s->finish();
                }
            }
        } else if (s->kind == fh_t::kind_recv) {
            if (is_business_rx_token(s->user_data)) {
                if (policy::business_rx_hold.load(std::memory_order_relaxed))
                    continue;
                complete_business_rx_auto_locked(h, s, pushed);
                continue;
            }
            if (policy::recv_early_eof.load(std::memory_order_relaxed) &&
                !h->early_eof_done) {
                h->early_eof_done = true;
                if (push_cqe(h, s->user_data, 0)) pushed = true;
                s->finish();
                continue;
            }
            if (h->cancel_first_race &&
                s->user_data == 0x50520005ULL) {
                continue;
            }
            const ssize_t r = ::recv(s->fd, s->buf, s->len, MSG_DONTWAIT);
            if (r >= 0) {
                if (s->user_data == 0x50520005ULL) {
                    policy::race_target_completed.fetch_add(
                        1, std::memory_order_relaxed);
                }
                if (push_cqe(h, s->user_data, static_cast<int>(r)))
                    pushed = true;
                s->finish();
            } else {
                const int e = errno;
                if (e != EAGAIN && e != EWOULDBLOCK && e != EINTR) {
                    if (push_cqe(h, s->user_data, -e)) pushed = true;
                    s->finish();
                }
            }
        }
    }
    // Cancel operations second (deferred while delay knobs say so).
    for (slot_t* s : h->outstanding) {
        if (!s->submitted || s->kind != fh_t::kind_cancel) continue;
        if (is_business_rx_cancel_token(s->user_data)) {
            if (policy::business_rx_cancel_hold.load(
                    std::memory_order_relaxed))
                continue;
            exec_business_rx_cancel_locked(h, s, pushed);
            continue;
        }
        if (is_business_cancel_token(s->user_data)) {
            if (policy::business_cancel_hold.load(std::memory_order_relaxed))
                continue;
            exec_business_cancel_locked(h, s, pushed);
            continue;
        }
        if (s->ticks_left > 0) {
            --s->ticks_left;
            continue;
        }
        if (s->ready_at_ms > 0 && mono_ms() < s->ready_at_ms) continue;
        exec_cancel(h, s, pushed);
    }
    auto& out = h->outstanding;
    out.erase(std::remove_if(out.begin(), out.end(),
                             [](slot_t* s) { return !s->submitted; }),
              out.end());
    return pushed;
}

inline bool submit_stage_matches(const policy::fake_handle::slot& s,
                                 int stage) noexcept {
    using fh = policy::fake_handle;
    if (stage == policy::submit_any) return true;
    if (stage == policy::submit_sendmsg) return s.kind == fh::kind_sendmsg;
    if (stage == policy::submit_eof)
        return s.kind == fh::kind_recv && s.user_data == 0x50520003ULL;
    if (stage == policy::submit_recv)
        return s.kind == fh::kind_recv && s.user_data != 0x50520003ULL;
    if (stage == policy::submit_cancel) return s.kind == fh::kind_cancel;
    return false;
}

}  // namespace detail

inline void policy::reset() noexcept {
    mode.store(mode_kind::pass_through, std::memory_order_relaxed);
    fail_open_ring_errno.store(0, std::memory_order_relaxed);
    fail_open_ring_on_call.store(0, std::memory_order_relaxed);
    fail_open_ring_once_errno.store(0, std::memory_order_relaxed);
    fail_probe_opcodes_errno.store(0, std::memory_order_relaxed);
    missing_sendmsg.store(false, std::memory_order_relaxed);
    missing_recv.store(false, std::memory_order_relaxed);
    missing_cancel.store(false, std::memory_order_relaxed);
    fail_create_eventfd_errno.store(0, std::memory_order_relaxed);
    fail_register_eventfd_errno.store(0, std::memory_order_relaxed);
    fail_get_sqe.store(false, std::memory_order_relaxed);
    fail_submit_errno.store(0, std::memory_order_relaxed);
    fail_submit_on_stage.store(submit_any, std::memory_order_relaxed);
    submit_fail_used.store(false, std::memory_order_relaxed);
    sendmsg_result_override.store(-1, std::memory_order_relaxed);
    recv_early_eof.store(false, std::memory_order_relaxed);
    duplicate_target_cqe.store(false, std::memory_order_relaxed);
    drop_cancel_cqes.store(false, std::memory_order_relaxed);
    suppress_eventfd_notify.store(false, std::memory_order_relaxed);
    drop_all_target_cqes_after_cancel.store(false, std::memory_order_relaxed);
    cancel_first_in_race.store(false, std::memory_order_relaxed);
    cancel_delay_ms.store(0, std::memory_order_relaxed);
    cancel_delay_ticks.store(0, std::memory_order_relaxed);
    business_tx_hold.store(false, std::memory_order_relaxed);
    business_cancel_hold.store(false, std::memory_order_relaxed);
    business_rx_hold.store(false, std::memory_order_relaxed);
    business_rx_cancel_hold.store(false, std::memory_order_relaxed);
    precheck_send_msghdr_addr.store(0, std::memory_order_relaxed);
    precheck_send_iov0_addr.store(0, std::memory_order_relaxed);
    precheck_ta_buf_addr.store(0, std::memory_order_relaxed);
    precheck_ta_stack_lo.store(0, std::memory_order_relaxed);
    precheck_ta_stack_hi.store(0, std::memory_order_relaxed);
    {
        std::lock_guard<std::mutex> lk(detail::biz_results_mutex());
        detail::business_tx_results_queue().clear();
        detail::business_cancel_results_queue().clear();
        detail::business_rx_results_queue().clear();
        detail::business_rx_cancel_results_queue().clear();
    }

    open_ring_calls.store(0, std::memory_order_relaxed);
    close_ring_calls.store(0, std::memory_order_relaxed);
    probe_opcodes_calls.store(0, std::memory_order_relaxed);
    create_eventfd_calls.store(0, std::memory_order_relaxed);
    register_cq_eventfd_calls.store(0, std::memory_order_relaxed);
    unregister_cq_eventfd_calls.store(0, std::memory_order_relaxed);
    get_sqe_calls.store(0, std::memory_order_relaxed);
    prep_sendmsg_calls.store(0, std::memory_order_relaxed);
    prep_recv_calls.store(0, std::memory_order_relaxed);
    prep_cancel_calls.store(0, std::memory_order_relaxed);
    submit_calls.store(0, std::memory_order_relaxed);
    reap_calls.store(0, std::memory_order_relaxed);
    total_ring_policy_calls.store(0, std::memory_order_relaxed);
    cancel_hits_pending.store(0, std::memory_order_relaxed);
    cancel_misses_completed.store(0, std::memory_order_relaxed);
    race_target_completed.store(0, std::memory_order_relaxed);

    last_registered_efd.store(-1, std::memory_order_relaxed);
    last_open_flags.store(0, std::memory_order_relaxed);
}

inline int policy::open_ring(unsigned entries, unsigned flags, void** handle,
                             int* ring_fd, unsigned* sq_entries,
                             unsigned* cq_entries,
                             unsigned* features) noexcept {
    const uint64_t call_no =
        open_ring_calls.fetch_add(1, std::memory_order_relaxed) + 1;
    total_ring_policy_calls.fetch_add(1, std::memory_order_relaxed);
    last_open_flags.store(flags, std::memory_order_relaxed);
    if (mode.load(std::memory_order_relaxed) == mode_kind::pass_through) {
        return industrial::default_ring_policy::open_ring(
            entries, flags, handle, ring_fd, sq_entries, cq_entries,
            features);
    }
    if (handle != nullptr) *handle = nullptr;
    int fail_errno = 0;
    const int on_call = fail_open_ring_on_call.load(std::memory_order_relaxed);
    if (on_call > 0) {
        if (static_cast<int>(call_no) == on_call) {
            fail_errno = fail_open_ring_errno.load(std::memory_order_relaxed);
            if (fail_errno == 0) fail_errno = EMFILE;
        }
    } else {
        fail_errno = fail_open_ring_errno.load(std::memory_order_relaxed);
    }
    const int once_errno =
        fail_open_ring_once_errno.exchange(0, std::memory_order_relaxed);
    if (once_errno != 0) fail_errno = once_errno;
    if (fail_errno != 0) return fail_errno;

    std::unique_ptr<fake_handle> h(new (std::nothrow) fake_handle());
    if (!h) return ENOMEM;
    h->owned_ring_fd = ::eventfd(0, EFD_NONBLOCK | EFD_CLOEXEC);
    if (h->owned_ring_fd < 0) return errno != 0 ? errno : EIO;
    h->cancel_first_race =
        cancel_first_in_race.load(std::memory_order_relaxed);
    const unsigned sq = detail::next_pow2(entries == 0 ? 1 : entries);
    const unsigned cq = sq >= entries ? sq : sq * 2;
    if (ring_fd != nullptr) *ring_fd = h->owned_ring_fd;
    if (sq_entries != nullptr) *sq_entries = sq;
    if (cq_entries != nullptr) *cq_entries = cq >= entries ? cq : entries;
    if (features != nullptr) *features = 1u;  // IORING_FEAT_NODROP
    {
        std::lock_guard<std::mutex> lk(detail::handles_mutex());
        detail::handles_list().push_back(h.get());
    }
    open_handles.fetch_add(1, std::memory_order_relaxed);
    if (handle != nullptr) *handle = h.release();
    return 0;
}

inline void policy::close_ring(void* handle) noexcept {
    close_ring_calls.fetch_add(1, std::memory_order_relaxed);
    total_ring_policy_calls.fetch_add(1, std::memory_order_relaxed);
    if (mode.load(std::memory_order_relaxed) == mode_kind::pass_through) {
        industrial::default_ring_policy::close_ring(handle);
        return;
    }
    if (handle == nullptr) return;
    fake_handle* h = static_cast<fake_handle*>(handle);
    {
        std::lock_guard<std::mutex> lk(detail::handles_mutex());
        auto& list = detail::handles_list();
        list.erase(std::remove(list.begin(), list.end(), h), list.end());
        const int old_efd = h->cq_efd;
        int next_efd = -1;
        for (fake_handle* other : list) {
            if (other->cq_efd >= 0) {
                next_efd = other->cq_efd;
                break;
            }
        }
        int expected = old_efd;
        last_registered_efd.compare_exchange_strong(expected, next_efd,
                                                   std::memory_order_relaxed);
    }
    h->cq_efd = -1;
    if (h->owned_ring_fd >= 0) {
        ::close(h->owned_ring_fd);
        h->owned_ring_fd = -1;
    }
    open_handles.fetch_sub(1, std::memory_order_relaxed);
    delete h;
}

inline int policy::probe_opcodes(void* handle, bool* sendmsg_ok, bool* recv_ok,
                                 bool* cancel_ok) noexcept {
    probe_opcodes_calls.fetch_add(1, std::memory_order_relaxed);
    total_ring_policy_calls.fetch_add(1, std::memory_order_relaxed);
    if (mode.load(std::memory_order_relaxed) == mode_kind::pass_through) {
        return industrial::default_ring_policy::probe_opcodes(
            handle, sendmsg_ok, recv_ok, cancel_ok);
    }
    const int err = fail_probe_opcodes_errno.load(std::memory_order_relaxed);
    if (err != 0) return err;
    if (sendmsg_ok != nullptr)
        *sendmsg_ok = !missing_sendmsg.load(std::memory_order_relaxed);
    if (recv_ok != nullptr)
        *recv_ok = !missing_recv.load(std::memory_order_relaxed);
    if (cancel_ok != nullptr)
        *cancel_ok = !missing_cancel.load(std::memory_order_relaxed);
    return 0;
}

inline int policy::create_eventfd() noexcept {
    create_eventfd_calls.fetch_add(1, std::memory_order_relaxed);
    total_ring_policy_calls.fetch_add(1, std::memory_order_relaxed);
    if (mode.load(std::memory_order_relaxed) == mode_kind::pass_through) {
        return industrial::default_ring_policy::create_eventfd();
    }
    const int err = fail_create_eventfd_errno.load(std::memory_order_relaxed);
    if (err != 0) {
        errno = err;
        return -1;
    }
    return ::eventfd(0, EFD_NONBLOCK | EFD_CLOEXEC);
}

inline int policy::register_cq_eventfd(void* handle, int efd) noexcept {
    register_cq_eventfd_calls.fetch_add(1, std::memory_order_relaxed);
    total_ring_policy_calls.fetch_add(1, std::memory_order_relaxed);
    if (mode.load(std::memory_order_relaxed) == mode_kind::pass_through) {
        return industrial::default_ring_policy::register_cq_eventfd(handle,
                                                                   efd);
    }
    const int err =
        fail_register_eventfd_errno.load(std::memory_order_relaxed);
    if (err != 0) return err;
    fake_handle* h = static_cast<fake_handle*>(handle);
    if (h == nullptr) return EINVAL;
    {
        std::lock_guard<std::mutex> lk(h->mu);
        h->cq_efd = efd;
    }
    last_registered_efd.store(efd, std::memory_order_relaxed);
    return 0;
}

inline void policy::unregister_cq_eventfd(void* handle) noexcept {
    unregister_cq_eventfd_calls.fetch_add(1, std::memory_order_relaxed);
    total_ring_policy_calls.fetch_add(1, std::memory_order_relaxed);
    if (mode.load(std::memory_order_relaxed) == mode_kind::pass_through) {
        industrial::default_ring_policy::unregister_cq_eventfd(handle);
        return;
    }
    fake_handle* h = static_cast<fake_handle*>(handle);
    if (h == nullptr) return;
    {
        std::lock_guard<std::mutex> lk(detail::handles_mutex());
        std::lock_guard<std::mutex> hk(h->mu);
        const int old_efd = h->cq_efd;
        h->cq_efd = -1;
        int next_efd = -1;
        for (fake_handle* other : detail::handles_list()) {
            if (other != h && other->cq_efd >= 0) {
                next_efd = other->cq_efd;
                break;
            }
        }
        int expected = old_efd;
        last_registered_efd.compare_exchange_strong(expected, next_efd,
                                                   std::memory_order_relaxed);
    }
}

inline void* policy::get_sqe(void* handle) noexcept {
    get_sqe_calls.fetch_add(1, std::memory_order_relaxed);
    total_ring_policy_calls.fetch_add(1, std::memory_order_relaxed);
    if (mode.load(std::memory_order_relaxed) == mode_kind::pass_through) {
        return industrial::default_ring_policy::get_sqe(handle);
    }
    fake_handle* h = static_cast<fake_handle*>(handle);
    if (h == nullptr) return nullptr;
    std::lock_guard<std::mutex> lk(h->mu);
    if (fail_get_sqe.load(std::memory_order_relaxed)) return nullptr;
    for (fake_handle::slot& s : h->slots) {
        if (!s.used) {
            s.reset_for_new_sqe();
            return &s;
        }
    }
    return nullptr;
}

inline void policy::prep_sendmsg(void* sqe, int fd, const struct msghdr* msg,
                                 int flags, uint64_t user_data) noexcept {
    prep_sendmsg_calls.fetch_add(1, std::memory_order_relaxed);
    total_ring_policy_calls.fetch_add(1, std::memory_order_relaxed);
    if (user_data == 0x50520001ULL) {
        precheck_send_msghdr_addr.store(
            reinterpret_cast<uintptr_t>(msg), std::memory_order_relaxed);
        if (msg != nullptr && msg->msg_iov != nullptr) {
            precheck_send_iov0_addr.store(
                reinterpret_cast<uintptr_t>(msg->msg_iov[0].iov_base),
                std::memory_order_relaxed);
        }
    }
    if (mode.load(std::memory_order_relaxed) == mode_kind::pass_through) {
        industrial::default_ring_policy::prep_sendmsg(sqe, fd, msg, flags,
                                                      user_data);
        return;
    }
    fake_handle::slot* s = static_cast<fake_handle::slot*>(sqe);
    if (s == nullptr) return;
    s->kind = fake_handle::kind_sendmsg;
    s->fd = fd;
    s->flags = flags;
    s->user_data = user_data;
    s->iov_bytes.clear();
    s->offered_len = 0;
    if (msg == nullptr || msg->msg_iov == nullptr) return;
    const size_t n = std::min<size_t>(msg->msg_iovlen, 8);
    for (size_t i = 0; i < n; ++i) {
        s->offered_len += msg->msg_iov[i].iov_len;
        const auto* base = static_cast<const uint8_t*>(
            msg->msg_iov[i].iov_base);
        const size_t len = std::min<size_t>(msg->msg_iov[i].iov_len, 65536);
        if (base != nullptr && len > 0) {
            s->iov_bytes.emplace_back(base, base + len);
        } else {
            s->iov_bytes.emplace_back();
        }
    }
}

inline void policy::prep_recv(void* sqe, int fd, void* buf, size_t len,
                              uint64_t user_data) noexcept {
    prep_recv_calls.fetch_add(1, std::memory_order_relaxed);
    total_ring_policy_calls.fetch_add(1, std::memory_order_relaxed);
    if (user_data == 0x50520004ULL) {
        precheck_ta_buf_addr.store(reinterpret_cast<uintptr_t>(buf),
                                   std::memory_order_relaxed);
        // Precheck runs on the owner reactor thread, so sample that thread's
        // own stack bounds right here to classify stack vs heap buffers.
        pthread_attr_t attr;
        if (pthread_getattr_np(pthread_self(), &attr) == 0) {
            void* base = nullptr;
            size_t size = 0;
            if (pthread_attr_getstack(&attr, &base, &size) == 0) {
                const uintptr_t lo = reinterpret_cast<uintptr_t>(base);
                precheck_ta_stack_lo.store(lo, std::memory_order_relaxed);
                precheck_ta_stack_hi.store(lo + size,
                                           std::memory_order_relaxed);
            }
            pthread_attr_destroy(&attr);
        }
    }
    if (mode.load(std::memory_order_relaxed) == mode_kind::pass_through) {
        industrial::default_ring_policy::prep_recv(sqe, fd, buf, len,
                                                   user_data);
        return;
    }
    fake_handle::slot* s = static_cast<fake_handle::slot*>(sqe);
    if (s == nullptr) return;
    s->kind = fake_handle::kind_recv;
    s->fd = fd;
    s->buf = buf;
    s->len = len;
    s->flags = 0;
    s->user_data = user_data;
}

inline void policy::prep_cancel(void* sqe, uint64_t target_user_data,
                                uint64_t cancel_user_data) noexcept {
    prep_cancel_calls.fetch_add(1, std::memory_order_relaxed);
    total_ring_policy_calls.fetch_add(1, std::memory_order_relaxed);
    if (mode.load(std::memory_order_relaxed) == mode_kind::pass_through) {
        industrial::default_ring_policy::prep_cancel(sqe, target_user_data,
                                                     cancel_user_data);
        return;
    }
    fake_handle::slot* s = static_cast<fake_handle::slot*>(sqe);
    if (s == nullptr) return;
    s->kind = fake_handle::kind_cancel;
    s->target_user_data = target_user_data;
    s->cancel_user_data = cancel_user_data;
    s->user_data = cancel_user_data;
}

inline int policy::submit(void* handle, unsigned* submitted) noexcept {
    submit_calls.fetch_add(1, std::memory_order_relaxed);
    total_ring_policy_calls.fetch_add(1, std::memory_order_relaxed);
    if (submitted != nullptr) *submitted = 0;
    if (mode.load(std::memory_order_relaxed) == mode_kind::pass_through) {
        return industrial::default_ring_policy::submit(handle, submitted);
    }
    fake_handle* h = static_cast<fake_handle*>(handle);
    if (h == nullptr) return EINVAL;
    std::lock_guard<std::mutex> lk(h->mu);
    const int ferrno = fail_submit_errno.load(std::memory_order_relaxed);
    if (ferrno != 0 &&
        !submit_fail_used.load(std::memory_order_relaxed)) {
        const int fst = fail_submit_on_stage.load(std::memory_order_relaxed);
        bool match = false;
        for (const fake_handle::slot& s : h->slots) {
            if (s.used && !s.submitted &&
                detail::submit_stage_matches(s, fst)) {
                match = true;
                break;
            }
        }
        if (match) {
            submit_fail_used.store(true, std::memory_order_relaxed);
            return ferrno;
        }
    }
    unsigned n = 0;
    for (fake_handle::slot& s : h->slots) {
        if (s.used && !s.submitted) {
            s.submitted = true;
            const bool precheck_cancel =
                s.cancel_user_data == 0x50530004ULL ||
                s.cancel_user_data == 0x50530005ULL;
            const int dt = precheck_cancel
                               ? cancel_delay_ticks.load(
                                     std::memory_order_relaxed)
                               : 0;
            s.ticks_left = std::max(0, dt);
            const int dms = precheck_cancel
                                ? std::max(0, cancel_delay_ms.load(
                                                  std::memory_order_relaxed))
                                : 0;
            s.ready_at_ms = dms > 0 ? detail::mono_ms() + dms : 0;
            h->outstanding.push_back(&s);
            ++n;
        }
    }
    if (submitted != nullptr) *submitted = n;
    const bool pushed = detail::drive_locked(h);
    detail::notify_eventfd(h, pushed);
    return 0;
}

inline unsigned policy::reap(void* handle, industrial::ring_cqe* out,
                             unsigned max_count) noexcept {
    reap_calls.fetch_add(1, std::memory_order_relaxed);
    total_ring_policy_calls.fetch_add(1, std::memory_order_relaxed);
    if (mode.load(std::memory_order_relaxed) == mode_kind::pass_through) {
        return industrial::default_ring_policy::reap(handle, out, max_count);
    }
    fake_handle* h = static_cast<fake_handle*>(handle);
    if (h == nullptr || out == nullptr || max_count == 0) return 0;
    std::lock_guard<std::mutex> lk(h->mu);
    if (h->stage_hold) {
        h->stage_hold = false;
    } else {
        while (!h->stage.empty()) {
            h->cq.push_back(h->stage.front());
            h->stage.pop_front();
        }
    }
    const bool pushed = detail::drive_locked(h);
    const unsigned n =
        std::min<unsigned>(max_count, static_cast<unsigned>(h->cq.size()));
    for (unsigned i = 0; i < n; ++i) {
        out[i] = h->cq.front();
        h->cq.pop_front();
    }
    if (n > 0 && h->dup_after_reap_ud != 0) {
        industrial::ring_cqe extra;
        extra.user_data = h->dup_after_reap_ud;
        extra.res = h->dup_after_reap_res;
        extra.flags = 0;
        h->cq.push_back(extra);
        h->dup_after_reap_ud = 0;
        detail::notify_eventfd(h, true);
    }
    detail::notify_eventfd(h, pushed);
    return n;
}

inline unsigned policy::write_spurious_cq_wakeups() noexcept {
    std::lock_guard<std::mutex> lk(detail::handles_mutex());
    unsigned written = 0;
    const uint64_t one = 1;
    for (fake_handle* h : detail::handles_list()) {
        std::lock_guard<std::mutex> hk(h->mu);
        const int efd = h->cq_efd.load(std::memory_order_relaxed);
        if (efd < 0) continue;
        const ssize_t rc = ::write(efd, &one, sizeof(one));
        if (rc == static_cast<ssize_t>(sizeof(one))) ++written;
    }
    return written;
}

inline void policy::set_business_tx_hold(bool hold) noexcept {
    business_tx_hold.store(hold, std::memory_order_relaxed);
    if (hold) return;
    // Release immediately drives all outstanding business TX SQEs.
    release_business_tx(UINT32_MAX);
}

inline void policy::queue_business_tx_result(int res) noexcept {
    std::lock_guard<std::mutex> lk(detail::biz_results_mutex());
    detail::business_tx_results_queue().push_back(res);
}

inline size_t policy::business_tx_tokens(uint64_t* out,
                                         size_t max_count) noexcept {
    if (mode.load(std::memory_order_relaxed) != mode_kind::simulated_ok)
        return 0;
    std::lock_guard<std::mutex> hlk(detail::handles_mutex());
    size_t count = 0;
    for (fake_handle* h : detail::handles_list()) {
        std::lock_guard<std::mutex> lk(h->mu);
        for (const fake_handle::slot* s : h->outstanding) {
            if (!s->submitted || s->kind != fake_handle::kind_sendmsg ||
                !detail::is_business_tx_token(s->user_data))
                continue;
            if (out != nullptr && count < max_count) out[count] = s->user_data;
            ++count;
        }
    }
    return count;
}

inline bool policy::inject_business_tx_cqe(uint64_t target_token,
                                           int res) noexcept {
    if (mode.load(std::memory_order_relaxed) != mode_kind::simulated_ok)
        return false;
    std::lock_guard<std::mutex> hlk(detail::handles_mutex());
    for (fake_handle* h : detail::handles_list()) {
        std::lock_guard<std::mutex> lk(h->mu);
        for (fake_handle::slot* s : h->outstanding) {
            if (!s->submitted || s->kind != fake_handle::kind_sendmsg ||
                s->user_data != target_token)
                continue;
            bool pushed = false;
            detail::complete_business_tx_with_res_locked(h, s, res, pushed);
            detail::purge_finished_locked(h);
            detail::notify_eventfd(h, pushed);
            return true;
        }
    }
    return false;
}

inline void policy::queue_cancel_result(int res) noexcept {
    std::lock_guard<std::mutex> lk(detail::biz_results_mutex());
    detail::business_cancel_results_queue().push_back(res);
}

inline unsigned policy::release_business_tx(unsigned max_count) noexcept {
    if (max_count == 0) return 0;
    if (mode.load(std::memory_order_relaxed) != mode_kind::simulated_ok)
        return 0;
    std::lock_guard<std::mutex> hlk(detail::handles_mutex());
    unsigned released = 0;
    for (fake_handle* h : detail::handles_list()) {
        std::lock_guard<std::mutex> lk(h->mu);
        bool pushed = false;
        // Snapshot count first so finishing slots during the loop is clean.
        const size_t n0 = h->outstanding.size();
        for (size_t i = 0; i < n0 && released < max_count; ++i) {
            fake_handle::slot* s = h->outstanding[i];
            if (!s->submitted || s->kind != fake_handle::kind_sendmsg ||
                !detail::is_business_tx_token(s->user_data))
                continue;
            detail::complete_business_tx_auto_locked(h, s, pushed);
            ++released;
        }
        detail::purge_finished_locked(h);
        detail::notify_eventfd(h, pushed);
        if (released >= max_count) break;
    }
    return released;
}

inline bool policy::inject_raw_cqe(uint64_t user_data, int res) noexcept {
    if (mode.load(std::memory_order_relaxed) != mode_kind::simulated_ok)
        return false;
    std::lock_guard<std::mutex> hlk(detail::handles_mutex());
    auto& list = detail::handles_list();
    if (list.empty()) return false;
    fake_handle* h = list.front();
    std::lock_guard<std::mutex> lk(h->mu);
    industrial::ring_cqe c;
    c.user_data = user_data;
    c.res = res;
    c.flags = 0;
    h->cq.push_back(c);
    detail::notify_eventfd(h, true);
    return true;
}

inline void policy::set_business_cancel_hold(bool hold) noexcept {
    business_cancel_hold.store(hold, std::memory_order_relaxed);
    if (hold) return;
    (void)release_business_cancel();
}

inline unsigned policy::release_business_cancel() noexcept {
    if (mode.load(std::memory_order_relaxed) != mode_kind::simulated_ok)
        return 0;
    std::lock_guard<std::mutex> hlk(detail::handles_mutex());
    unsigned released = 0;
    for (fake_handle* h : detail::handles_list()) {
        std::lock_guard<std::mutex> lk(h->mu);
        bool pushed = false;
        const size_t n0 = h->outstanding.size();
        for (size_t i = 0; i < n0; ++i) {
            fake_handle::slot* s = h->outstanding[i];
            if (!s->submitted || s->kind != fake_handle::kind_cancel ||
                !detail::is_business_cancel_token(s->user_data))
                continue;
            detail::exec_business_cancel_locked(h, s, pushed);
            ++released;
        }
        detail::purge_finished_locked(h);
        detail::notify_eventfd(h, pushed);
    }
    return released;
}

inline void policy::set_business_rx_hold(bool hold) noexcept {
    business_rx_hold.store(hold, std::memory_order_relaxed);
    if (hold) return;
    (void)release_business_rx(UINT32_MAX);
}

inline void policy::queue_business_rx_result(int res) noexcept {
    std::lock_guard<std::mutex> lk(detail::biz_results_mutex());
    detail::business_rx_results_queue().push_back(res);
}

inline size_t policy::business_rx_tokens(uint64_t* out,
                                         size_t max_count) noexcept {
    if (mode.load(std::memory_order_relaxed) != mode_kind::simulated_ok)
        return 0;
    std::lock_guard<std::mutex> hlk(detail::handles_mutex());
    size_t count = 0;
    for (fake_handle* h : detail::handles_list()) {
        std::lock_guard<std::mutex> lk(h->mu);
        for (const fake_handle::slot* s : h->outstanding) {
            if (!s->submitted || s->kind != fake_handle::kind_recv ||
                !detail::is_business_rx_token(s->user_data))
                continue;
            if (out != nullptr && count < max_count) out[count] = s->user_data;
            ++count;
        }
    }
    return count;
}

inline bool policy::inject_business_rx_cqe(uint64_t target_token,
                                           int res) noexcept {
    if (mode.load(std::memory_order_relaxed) != mode_kind::simulated_ok)
        return false;
    std::lock_guard<std::mutex> hlk(detail::handles_mutex());
    for (fake_handle* h : detail::handles_list()) {
        std::lock_guard<std::mutex> lk(h->mu);
        for (fake_handle::slot* s : h->outstanding) {
            if (!s->submitted || s->kind != fake_handle::kind_recv ||
                s->user_data != target_token ||
                !detail::is_business_rx_token(s->user_data))
                continue;
            bool pushed = false;
            detail::complete_business_rx_with_res_locked(h, s, res, pushed);
            detail::purge_finished_locked(h);
            detail::notify_eventfd(h, pushed);
            return true;
        }
    }
    return false;
}

inline unsigned policy::release_business_rx(unsigned max_count) noexcept {
    if (max_count == 0) return 0;
    if (mode.load(std::memory_order_relaxed) != mode_kind::simulated_ok)
        return 0;
    std::lock_guard<std::mutex> hlk(detail::handles_mutex());
    unsigned released = 0;
    for (fake_handle* h : detail::handles_list()) {
        std::lock_guard<std::mutex> lk(h->mu);
        bool pushed = false;
        const size_t n0 = h->outstanding.size();
        for (size_t i = 0; i < n0 && released < max_count; ++i) {
            fake_handle::slot* s = h->outstanding[i];
            if (!s->submitted || s->kind != fake_handle::kind_recv ||
                !detail::is_business_rx_token(s->user_data))
                continue;
            detail::complete_business_rx_auto_locked(h, s, pushed);
            ++released;
        }
        detail::purge_finished_locked(h);
        detail::notify_eventfd(h, pushed);
        if (released >= max_count) break;
    }
    return released;
}

inline void policy::queue_business_rx_cancel_result(int res) noexcept {
    std::lock_guard<std::mutex> lk(detail::biz_results_mutex());
    detail::business_rx_cancel_results_queue().push_back(res);
}

inline void policy::set_business_rx_cancel_hold(bool hold) noexcept {
    business_rx_cancel_hold.store(hold, std::memory_order_relaxed);
    if (hold) return;
    (void)release_business_rx_cancel();
}

inline unsigned policy::release_business_rx_cancel() noexcept {
    if (mode.load(std::memory_order_relaxed) != mode_kind::simulated_ok)
        return 0;
    std::lock_guard<std::mutex> hlk(detail::handles_mutex());
    unsigned released = 0;
    for (fake_handle* h : detail::handles_list()) {
        std::lock_guard<std::mutex> lk(h->mu);
        bool pushed = false;
        const size_t n0 = h->outstanding.size();
        for (size_t i = 0; i < n0; ++i) {
            fake_handle::slot* s = h->outstanding[i];
            if (!s->submitted || s->kind != fake_handle::kind_cancel ||
                !detail::is_business_rx_cancel_token(s->user_data))
                continue;
            detail::exec_business_rx_cancel_locked(h, s, pushed);
            ++released;
        }
        detail::purge_finished_locked(h);
        detail::notify_eventfd(h, pushed);
    }
    return released;
}

}  // namespace test_ring
