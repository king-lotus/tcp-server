#!/usr/bin/env bash
# probe_ring_v01.sh -- V01 external proof for zero-dependency default E mode.
#
# What this proves without trusting self-reported counters alone:
#   1. An E-only binary (no TCP_SERVER_ENABLE_IO_URING, no -luring) has no
#      undefined io_uring_* symbols (nm), no liburing DT_NEEDED entry (ldd),
#      serves real loopback traffic, and makes zero io_uring_* syscalls under
#      strace on default and forced "epoll" configs.
#   2. An enhanced binary (-DTCP_SERVER_ENABLE_IO_URING=1, -luring) DOES link
#      liburing (ldd positive check) yet makes zero io_uring_* syscalls on
#      default and forced "epoll". A positive control with "require_uring"
#      on the same binary MUST show io_uring_setup in strace, proving the
#      strace filter is non-vacuous and liburing really invokes the syscall.
#   3. Multi-TU consistency: two-TU binaries compile, link and run cleanly
#      with consistent TCP_SERVER_ENABLE_IO_URING=1 (default ring_policy)
#      and with a consistent custom TCP_SERVER_RING_POLICY.
#
# Linux/WSL only. Exit code 0 = every check passed.

set -euo pipefail

if [ "$(uname -s)" != "Linux" ]; then
    echo "probe_ring_v01.sh requires Linux (or WSL)" >&2
    exit 1
fi

here="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
proj="$(dirname "$(dirname "$here")")"
cd "$proj"

out="${VERIFY_OUT_DIR:-$HOME/.cache/tcp-server-verify}/ring-v01"
mkdir -p "$out"
tmp="$(mktemp -d "$out/probe.XXXXXX")"
trap 'rm -rf "$tmp"' EXIT

base_cxx=(g++ -std=c++17 -O1 -Wall -Wextra -Wpedantic -Wshadow -pthread -Iinclude)
strace_filter=(-e trace=io_uring_setup,io_uring_enter,io_uring_register)

fail() {
    echo "  [FAIL] $*" >&2
    exit 1
}

assert_no_ring_syscalls() {
    local log="$1"
    local label="$2"
    local count
    count=$(grep -c 'io_uring_' "$log" || true)
    [ "$count" -eq 0 ] || fail "$label: strace recorded $count io_uring_* lines"
    echo "  [PASS] $label: 0 io_uring_* syscalls under strace"
}

# ---------------------------------------------------------------------------
# Shared single-TU probe program. Usage: roundtrip_probe [policy]
# Exit 0: server started, echoed a real frame, stopped clean. For require_uring
# on an io_uring-capable kernel this also asserts G3 ring_active=true and
# live_rings == num_reactors; for epoll it asserts ring_active=false.
# Exit 42: start() refused cleanly (expected for enhanced require_uring on ENOSYS
# kernels); status fields printed for inspection.
# ---------------------------------------------------------------------------
cat > "$tmp/roundtrip_probe.cpp" <<'EOF'
#include <arpa/inet.h>
#include <netinet/in.h>
#include <sys/socket.h>
#include <unistd.h>

#include <cstdio>
#include <cstring>
#include <string>
#include <vector>

#include "tcp-server-mt.h"

namespace {

bool send_all(int fd, const uint8_t* p, size_t n) {
    size_t off = 0;
    while (off < n) {
        const ssize_t k = ::send(fd, p + off, n - off, MSG_NOSIGNAL);
        if (k <= 0) {
            if (k < 0 && errno == EINTR) continue;
            return false;
        }
        off += static_cast<size_t>(k);
    }
    return true;
}

bool recv_exact(int fd, uint8_t* p, size_t n) {
    size_t off = 0;
    while (off < n) {
        const ssize_t k = ::recv(fd, p + off, n - off, 0);
        if (k <= 0) {
            if (k < 0 && errno == EINTR) continue;
            return false;
        }
        off += static_cast<size_t>(k);
    }
    return true;
}

bool round_trip(uint16_t port) {
    const int fd = ::socket(AF_INET, SOCK_STREAM, 0);
    if (fd < 0) return false;
    struct sockaddr_in sa{};
    sa.sin_family = AF_INET;
    sa.sin_port = htons(port);
    sa.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
    if (::connect(fd, reinterpret_cast<struct sockaddr*>(&sa), sizeof(sa)) < 0) {
        ::close(fd);
        return false;
    }
    const char text[] = "v01-external-proof";
    const size_t len = sizeof(text);
    std::vector<uint8_t> frame(industrial::FRAME_HEADER_SIZE + len);
    industrial::encode_frame_into(frame.data(), industrial::frame_type::DATA,
                                  text, len);
    bool ok = send_all(fd, frame.data(), frame.size());
    std::vector<uint8_t> reply(frame.size(), 0);
    if (ok) ok = recv_exact(fd, reply.data(), reply.size());
    ::close(fd);
    return ok && reply == frame;
}

}  // namespace

int main(int argc, char** argv) {
    industrial::multi_reactor_server::config cfg;
    cfg.bind_addr = "127.0.0.1";
    cfg.port = 0;
    cfg.num_reactors = 1;
    cfg.tick_ms = 50;
    if (argc > 1) cfg.io_uring_policy = argv[1];

    industrial::multi_reactor_server server(cfg);
    server.set_message_handler(
        [&server](uint64_t id, const uint8_t* p, size_t n) {
            (void)server.send_to(id, p, n);
        });

    if (!server.start()) {
        const industrial::ring_status st = server.ring_status();
        std::printf("START_REFUSED reason=%s stage=%s raw_errno=%d "
                    "port=%u live_rings=%llu ring_active=%d\n",
                    st.reason.c_str(), st.stage.c_str(), st.raw_errno,
                    static_cast<unsigned>(server.port()),
                    static_cast<unsigned long long>(st.live_rings),
                    st.ring_active ? 1 : 0);
        server.stop();
        return 42;
    }

    const industrial::ring_status st = server.ring_status();
    const uint16_t running_port = server.port();
    const bool want_ring = cfg.io_uring_policy == "require_uring";
    const bool active_ok =
        want_ring
            ? (st.ring_active && st.reason == "precheck_ok" &&
               st.live_rings == static_cast<uint64_t>(cfg.num_reactors) &&
               st.live_cq_eventfds ==
                   static_cast<uint64_t>(cfg.num_reactors))
            : (!st.ring_active && st.live_rings == 0);
    const bool ok = st.effective == "E" && active_ok &&
                    round_trip(running_port);
    server.stop();
    const industrial::ring_status after = server.ring_status();
    const bool clean_stop =
        after.live_rings == 0 && after.live_cq_eventfds == 0 &&
        after.total_ring_opens == after.total_ring_closes;
    std::printf("ROUNDTRIP_OK=%d reason=%s ring_active=%d "
                "live_rings_running=%llu live_rings_after_stop=%llu port=%u\n",
                (ok && clean_stop) ? 1 : 0, st.reason.c_str(),
                st.ring_active ? 1 : 0,
                static_cast<unsigned long long>(st.live_rings),
                static_cast<unsigned long long>(after.live_rings),
                static_cast<unsigned>(running_port));
    return (ok && clean_stop) ? 0 : 1;
}
EOF

echo "== 1. E-only binary: nm / ldd / strace =="
"${base_cxx[@]}" "$tmp/roundtrip_probe.cpp" -o "$tmp/e_default"

nm -u "$tmp/e_default" > "$tmp/e_default.nm"
if [ "$(grep -c 'io_uring_' "$tmp/e_default.nm" || true)" -ne 0 ]; then
    fail "E-only binary has undefined io_uring_* symbols"
fi
echo "  [PASS] nm -u: no undefined io_uring_* symbols in E-only binary"

ldd "$tmp/e_default" > "$tmp/e_default.ldd"
if [ "$(grep -c 'liburing' "$tmp/e_default.ldd" || true)" -ne 0 ]; then
    fail "E-only binary links liburing"
fi
echo "  [PASS] ldd: E-only binary does not link liburing"

timeout 60 strace -f "${strace_filter[@]}" -o "$tmp/e_default.strace" \
    "$tmp/e_default" > "$tmp/e_default.out" 2>&1 ||
    fail "E-only default run failed: $(cat "$tmp/e_default.out")"
grep -q 'ROUNDTRIP_OK=1' "$tmp/e_default.out" ||
    fail "E-only default round trip not confirmed: $(cat "$tmp/e_default.out")"
assert_no_ring_syscalls "$tmp/e_default.strace" "E-only default config"

timeout 60 strace -f "${strace_filter[@]}" -o "$tmp/e_forced.strace" \
    "$tmp/e_default" epoll > "$tmp/e_forced.out" 2>&1 ||
    fail "E-only forced epoll run failed"
grep -q 'ROUNDTRIP_OK=1' "$tmp/e_forced.out" ||
    fail "E-only forced epoll round trip not confirmed"
assert_no_ring_syscalls "$tmp/e_forced.strace" "E-only forced epoll"

echo "== 2. Enhanced binary linked with liburing: strace + positive control =="
"${base_cxx[@]}" -DTCP_SERVER_ENABLE_IO_URING=1 "$tmp/roundtrip_probe.cpp" \
    -o "$tmp/enh_default" -luring

ldd "$tmp/enh_default" > "$tmp/enh.ldd"
[ "$(grep -c 'liburing' "$tmp/enh.ldd" || true)" -ne 0 ] ||
    fail "enhanced binary did not dynamically link liburing"
echo "  [PASS] ldd: enhanced binary links liburing ($(grep -m1 liburing "$tmp/enh.ldd" | tr -s ' '))"

timeout 60 strace -f "${strace_filter[@]}" -o "$tmp/enh_epoll.strace" \
    "$tmp/enh_default" > "$tmp/enh_epoll.out" 2>&1 ||
    fail "enhanced default run failed: $(cat "$tmp/enh_epoll.out")"
grep -q 'ROUNDTRIP_OK=1' "$tmp/enh_epoll.out" ||
    fail "enhanced default round trip not confirmed"
assert_no_ring_syscalls "$tmp/enh_epoll.strace" "enhanced default epoll config"

timeout 60 strace -f "${strace_filter[@]}" -o "$tmp/enh_forced.strace" \
    "$tmp/enh_default" epoll > "$tmp/enh_forced.out" 2>&1 ||
    fail "enhanced forced epoll run failed"
grep -q 'ROUNDTRIP_OK=1' "$tmp/enh_forced.out" ||
    fail "enhanced forced epoll round trip not confirmed"
assert_no_ring_syscalls "$tmp/enh_forced.strace" "enhanced forced epoll"

# Positive control: require_uring must drive liburing into io_uring_setup, and
# strace must catch it. rc=42 is our clean-refusal exit code on ENOSYS kernels;
# rc=0 covers hosts whose kernel supports io_uring_setup.
set +e
timeout 60 strace -f "${strace_filter[@]}" -o "$tmp/enh_strict.strace" \
    "$tmp/enh_default" require_uring > "$tmp/enh_strict.out" 2>&1
strict_rc=$?
set -e
cat "$tmp/enh_strict.out"
if [ "$strict_rc" -ne 42 ] && [ "$strict_rc" -ne 0 ]; then
    fail "require_uring positive control exited unexpectedly: rc=$strict_rc"
fi
if [ "$(grep -c 'io_uring_setup' "$tmp/enh_strict.strace" || true)" -eq 0 ]; then
    fail "positive control: strace did NOT catch io_uring_setup under require_uring"
fi
echo "  [PASS] positive control: strace caught io_uring_setup under require_uring (filter non-vacuous)"

echo "== 3a. Multi-TU enhanced pair (default ring_policy) =="
cat > "$tmp/mt_a_main.cpp" <<'EOF'
int g3_v01_tu2_run();
int main() { return g3_v01_tu2_run(); }
EOF
cat > "$tmp/mt_a_peer.cpp" <<'EOF'
#include "tcp-server-mt.h"
int g3_v01_tu2_run() {
    industrial::multi_reactor_server::config cfg;
    cfg.bind_addr = "127.0.0.1";
    cfg.port = 0;
    cfg.num_reactors = 1;
    cfg.tick_ms = 50;
    industrial::multi_reactor_server server(cfg);
    if (!server.start()) return 1;
    const industrial::ring_status st = server.ring_status();
    const bool ok = !st.ring_active && st.effective == "E" &&
                    st.reason == "default_epoll" && st.liburing_version == "2.1";
    server.stop();
    return ok ? 0 : 2;
}
EOF
"${base_cxx[@]}" -DTCP_SERVER_ENABLE_IO_URING=1 \
    "$tmp/mt_a_main.cpp" "$tmp/mt_a_peer.cpp" -o "$tmp/mt_a" -luring \
    2> "$tmp/mt_a.log" || { cat "$tmp/mt_a.log" >&2; fail "pair A compile failed"; }
[ ! -s "$tmp/mt_a.log" ] || { cat "$tmp/mt_a.log" >&2; fail "pair A warnings"; }
timeout 30 "$tmp/mt_a" || fail "pair A binary returned non-zero"
echo "  [PASS] 2 TUs with consistent -DTCP_SERVER_ENABLE_IO_URING=1 link and run"

echo "== 3b. Multi-TU custom TCP_SERVER_RING_POLICY pair =="
cat > "$tmp/custom_policy.h" <<'EOF'
#pragma once
#include <atomic>
#include <cerrno>
#include <cstddef>
#include <cstdint>
#include <type_traits>

namespace industrial { struct ring_cqe; }
struct msghdr;

namespace multi_tu_policy {

struct policy {
    inline static std::atomic<long> calls{0};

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

}  // namespace multi_tu_policy

#ifndef TCP_SERVER_RING_POLICY
#define TCP_SERVER_RING_POLICY multi_tu_policy::policy
#endif
#include "tcp-server-mt.h"

namespace multi_tu_policy {

inline int policy::open_ring(unsigned, unsigned, void**, int*, unsigned*,
                             unsigned*, unsigned*) noexcept {
    calls.fetch_add(1, std::memory_order_relaxed);
    return ENOSYS;
}
inline void policy::close_ring(void*) noexcept {}
inline int policy::probe_opcodes(void*, bool*, bool*, bool*) noexcept {
    calls.fetch_add(1, std::memory_order_relaxed);
    return ENOSYS;
}
inline int policy::create_eventfd() noexcept {
    calls.fetch_add(1, std::memory_order_relaxed);
    errno = ENOSYS;
    return -1;
}
inline int policy::register_cq_eventfd(void*, int) noexcept {
    calls.fetch_add(1, std::memory_order_relaxed);
    return ENOSYS;
}
inline void policy::unregister_cq_eventfd(void*) noexcept {}
inline void* policy::get_sqe(void*) noexcept {
    calls.fetch_add(1, std::memory_order_relaxed);
    return nullptr;
}
inline void policy::prep_sendmsg(void*, int, const struct msghdr*, int,
                                 uint64_t) noexcept {}
inline void policy::prep_recv(void*, int, void*, size_t, uint64_t) noexcept {}
inline void policy::prep_cancel(void*, uint64_t, uint64_t) noexcept {}
inline int policy::submit(void*, unsigned*) noexcept {
    calls.fetch_add(1, std::memory_order_relaxed);
    return ENOSYS;
}
inline unsigned policy::reap(void*, industrial::ring_cqe*, unsigned) noexcept {
    calls.fetch_add(1, std::memory_order_relaxed);
    return 0;
}

}  // namespace multi_tu_policy
EOF
cat > "$tmp/mt_b_main.cpp" <<'EOF'
#include "custom_policy.h"
static_assert(std::is_same<industrial::ring_policy,
                           multi_tu_policy::policy>::value,
              "macro must select custom policy in main TU");
int g3_v01_custom_tu2();
int main() {
    industrial::multi_reactor_server::config cfg;
    cfg.bind_addr = "127.0.0.1";
    cfg.port = 0;
    cfg.num_reactors = 1;
    cfg.tick_ms = 50;
    cfg.io_uring_policy = "epoll";
    industrial::multi_reactor_server server(cfg);
    if (!server.start()) return 1;
    const industrial::ring_status st = server.ring_status();
    server.stop();
    if (st.reason != "default_epoll" || st.ring_active) return 2;
    if (multi_tu_policy::policy::calls.load() != 0) return 3;
    return g3_v01_custom_tu2();
}
EOF
cat > "$tmp/mt_b_peer.cpp" <<'EOF'
#include "custom_policy.h"
static_assert(std::is_same<industrial::ring_policy,
                           multi_tu_policy::policy>::value,
              "macro must select custom policy in peer TU");
int g3_v01_custom_tu2() {
    // Enhanced + require_uring with a custom policy whose open_ring returns
    // ENOSYS must refuse cleanly and prove the custom seam was really called.
    industrial::multi_reactor_server::config cfg;
    cfg.bind_addr = "127.0.0.1";
    cfg.port = 0;
    cfg.num_reactors = 1;
    cfg.tick_ms = 50;
    cfg.io_uring_policy = "require_uring";
    industrial::multi_reactor_server server(cfg);
    if (server.start()) { server.stop(); return 4; }
    const industrial::ring_status st = server.ring_status();
    server.stop();
    if (multi_tu_policy::policy::calls.load() < 1) return 5;
    if (st.reason != "strict_refused" || st.live_rings != 0 || server.port() != 0)
        return 6;
    return 0;
}
EOF
"${base_cxx[@]}" -DTCP_SERVER_ENABLE_IO_URING=1 \
    "-DTCP_SERVER_RING_POLICY=multi_tu_policy::policy" -I"$tmp" \
    "$tmp/mt_b_main.cpp" "$tmp/mt_b_peer.cpp" -o "$tmp/mt_b" -luring \
    2> "$tmp/mt_b.log" || { cat "$tmp/mt_b.log" >&2; fail "pair B compile failed"; }
[ ! -s "$tmp/mt_b.log" ] || { cat "$tmp/mt_b.log" >&2; fail "pair B warnings"; }
timeout 30 "$tmp/mt_b" || fail "pair B binary returned non-zero"
echo "  [PASS] 2 TUs with consistent custom TCP_SERVER_RING_POLICY link and run"

echo "settled: V01 external ring-independence and multi-TU checks all passed"
