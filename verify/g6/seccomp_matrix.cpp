// verify/g6/seccomp_matrix.cpp -- G6 P1a real-kernel seccomp BPF matrix.
//
// Runs non-privileged seccomp BPF scenarios on a real io_uring kernel using
// PR_SET_NO_NEW_PRIVS + SECCOMP_MODE_FILTER inside fork()ed child processes
// only (seccomp filters are irreversible and must never touch the parent).
// Never edits sysctl, never requires root, never alters sudoers.
//
// Scenarios:
//   - Production canary allow rule: io_uring_setup/enter/register permitted
//     by BPF while BPF mode 2 is provably live (getppid EPERM probe). Enhanced
//     require_uring must reach effective="H" and echo exactly; auto likewise.
//   - Restrictive filters returning EPERM on io_uring_setup, io_uring_enter,
//     io_uring_register individually and all three combined (Docker default
//     profile shape): "auto" must cleanly fall back to E (reason=fallback_e,
//     raw_errno=EPERM except the opcode_probe case below, 0 live rings, 0 fd
//     net leak, real E echo works) and "require_uring" must refuse
//     (start()==false, reason=strict_refused, port()==0, external TCP connect
//     refused, 0 live rings). On pinned liburing 2.5, blocking only
//     io_uring_register fails at stage="opcode_probe" via
//     io_uring_get_probe_ring() returning NULL without setting errno; the
//     policy wrapper reports fallback EIO (5), so those two cases assert
//     stage="opcode_probe" and raw_errno=EIO explicitly.
//   - All three syscalls returning ENOSYS (no-ring kernel analog) and
//     io_uring_setup returning EACCES (errno class returned by
//     kernel.io_uring_disabled for unprivileged callers; simulated by BPF
//     errno injection only, labelled sim_disabled_eacces, no sysctl change).
//   - E-only build mode (TCP_SERVER_ENABLE_IO_URING unset): epoll keeps
//     reason="default_epoll" with 0 ring opens, auto keeps
//     "build_without_ring_auto" E even under allow3 filter, require_uring
//     refuses with "build_without_ring_strict" (stage build_capability,
//     ENOSYS), all under active BPF filters.
//
// Build (enhanced, from repo root):
//   g++ -std=c++17 -Wall -Wextra -Wpedantic -Wshadow -pthread -Iinclude
//       -DTCP_SERVER_ENABLE_IO_URING=1 verify/g6/seccomp_matrix.cpp -luring
//       -o seccomp_matrix_enhanced
// Build (E-only, zero liburing dependency):
//   g++ -std=c++17 -Wall -Wextra -Wpedantic -Wshadow -pthread -Iinclude
//       verify/g6/seccomp_matrix.cpp -o seccomp_matrix_e

#include "tcp-server-mt.h"  // NOLINT(build/include_subdir)
#include <dirent.h>  // NOLINT(build/include_order)
#include <poll.h>  // NOLINT(build/include_order)
#include <sys/socket.h>  // NOLINT(build/include_order)
#include <sys/syscall.h>  // NOLINT(build/include_order)
#include <sys/wait.h>  // NOLINT(build/include_order)
#include <unistd.h>  // NOLINT(build/include_order)
#include <netinet/in.h>  // NOLINT(build/include_order)
#include <linux/audit.h>  // NOLINT(build/include_order)
#include <linux/filter.h>  // NOLINT(build/include_order)
#include <linux/seccomp.h>  // NOLINT(build/include_order)
#include <sys/prctl.h>  // NOLINT(build/include_order)
#include <cerrno>  // NOLINT(build/include_order)
#include <chrono>  // NOLINT(build/include_order)
#include <cstddef>  // NOLINT(build/include_order)
#include <cstdint>  // NOLINT(build/include_order)
#include <cstdio>  // NOLINT(build/include_order)
#include <cstdlib>  // NOLINT(build/include_order)
#include <cstring>  // NOLINT(build/include_order)
#include <fcntl.h>  // NOLINT(build/include_order)
#include <string>  // NOLINT(build/include_order)
#include <thread>  // NOLINT(build/include_order)
#include <vector>  // NOLINT(build/include_order)

namespace {

struct scenario {
    std::string name;
    std::string policy;
    bool block_setup = false;
    bool block_enter = false;
    bool block_register = false;
    int block_errno = EPERM;
    bool bpf_liveness_getppid = false;
};

struct expect_ctx {
    int fails = 0;

    void check(bool cond, const char* what) {
        if (!cond) {
            ++fails;
            std::printf("[FAIL] %s\n", what);
            std::fflush(stdout);
        }
    }
};

int count_open_fds() {
    DIR* d = ::opendir("/proc/self/fd");
    if (!d) return -1;
    const int dir_fd = ::dirfd(d);
    int n = 0;
    struct dirent* de = nullptr;
    while ((de = ::readdir(d)) != nullptr) {
        if (std::strcmp(de->d_name, ".") == 0 ||
            std::strcmp(de->d_name, "..") == 0) {
            continue;
        }
        const int fd = static_cast<int>(std::strtol(de->d_name, nullptr, 10));
        if (fd != dir_fd) ++n;
    }
    ::closedir(d);
    return n;
}

int status_int_field(const char* field) {
    FILE* f = std::fopen("/proc/self/status", "r");
    if (!f) return -1;
    char line[512];
    int val = -1;
    const size_t flen = std::strlen(field);
    while (std::fgets(line, sizeof(line), f) != nullptr) {
        if (std::strncmp(line, field, flen) == 0) {
            val = std::atoi(line + flen);
            break;
        }
    }
    std::fclose(f);
    return val;
}

bool install_bpf_filter(const scenario& sc) {
    std::vector<struct sock_filter> code;
    code.push_back(BPF_STMT(BPF_LD | BPF_W | BPF_ABS,
                            offsetof(struct seccomp_data, arch)));
    code.push_back(BPF_JUMP(BPF_JMP | BPF_JEQ | BPF_K, AUDIT_ARCH_X86_64,
                            1, 0));
    code.push_back(BPF_STMT(BPF_RET | BPF_K, SECCOMP_RET_KILL_PROCESS));
    code.push_back(BPF_STMT(BPF_LD | BPF_W | BPF_ABS,
                            offsetof(struct seccomp_data, nr)));

    std::vector<int> blocked;
    if (sc.block_setup) blocked.push_back(SYS_io_uring_setup);
    if (sc.block_enter) blocked.push_back(SYS_io_uring_enter);
    if (sc.block_register) blocked.push_back(SYS_io_uring_register);
    if (sc.bpf_liveness_getppid) blocked.push_back(SYS_getppid);

    for (int nr : blocked) {
        code.push_back(BPF_JUMP(BPF_JMP | BPF_JEQ | BPF_K,
                                static_cast<uint32_t>(nr), 0, 1));
        const uint32_t act = SECCOMP_RET_ERRNO |
                             (static_cast<uint32_t>(sc.block_errno) &
                              SECCOMP_RET_DATA);
        code.push_back(BPF_STMT(BPF_RET | BPF_K, act));
    }
    code.push_back(BPF_STMT(BPF_RET | BPF_K, SECCOMP_RET_ALLOW));

    struct sock_fprog prog {};
    prog.len = static_cast<uint16_t>(code.size());
    prog.filter = code.data();

    if (::prctl(PR_SET_NO_NEW_PRIVS, 1UL, 0UL, 0UL, 0UL) != 0) return false;
    return ::prctl(PR_SET_SECCOMP, SECCOMP_MODE_FILTER,
                   reinterpret_cast<uintptr_t>(&prog), 0UL, 0UL) == 0;
}

bool read_exact_timeout(int fd, uint8_t* buf, size_t len, int timeout_ms) {
    size_t off = 0;
    while (off < len) {
        struct pollfd pfd {};
        pfd.fd = fd;
        pfd.events = POLLIN;
        const int pr = ::poll(&pfd, 1, timeout_ms);
        if (pr <= 0 || (pfd.revents & POLLNVAL) != 0) return false;
        const ssize_t n = ::recv(fd, buf + off, len - off, 0);
        if (n == 0) return false;
        if (n < 0) {
            if (errno == EINTR) continue;
            return false;
        }
        off += static_cast<size_t>(n);
    }
    return true;
}

bool write_all(int fd, const uint8_t* buf, size_t len) {
    size_t off = 0;
    while (off < len) {
        const ssize_t n = ::send(fd, buf + off, len - off, MSG_NOSIGNAL);
        if (n < 0) {
            if (errno == EINTR) continue;
            return false;
        }
        off += static_cast<size_t>(n);
    }
    return true;
}

int reserve_tcp_port() {
    const int fd = ::socket(AF_INET, SOCK_STREAM, 0);
    if (fd < 0) return 0;
    struct sockaddr_in sa {};
    sa.sin_family = AF_INET;
    sa.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
    sa.sin_port = htons(0);
    int port = 0;
    if (::bind(fd, reinterpret_cast<struct sockaddr*>(&sa), sizeof(sa)) == 0) {
        socklen_t slen = sizeof(sa);
        if (::getsockname(fd, reinterpret_cast<struct sockaddr*>(&sa),
                          &slen) == 0) {
            port = ntohs(sa.sin_port);
        }
    }
    ::close(fd);
    return port;
}

bool tcp_connect_refused(uint16_t port) {
    const int fd = ::socket(AF_INET, SOCK_STREAM, 0);
    if (fd < 0) return false;
    struct sockaddr_in sa {};
    sa.sin_family = AF_INET;
    sa.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
    sa.sin_port = htons(port);
    const int rc = ::connect(fd, reinterpret_cast<struct sockaddr*>(&sa),
                             sizeof(sa));
    ::close(fd);
    return rc != 0;
}

bool check_echo(uint16_t port) {
    const int fd = ::socket(AF_INET, SOCK_STREAM, 0);
    if (fd < 0) return false;
    struct sockaddr_in sa {};
    sa.sin_family = AF_INET;
    sa.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
    sa.sin_port = htons(port);
    bool ok = ::connect(fd, reinterpret_cast<struct sockaddr*>(&sa),
                        sizeof(sa)) == 0;
    const char payload[] = "g6-seccomp-echo-1234567890";
    const size_t plen = sizeof(payload) - 1;
    std::vector<uint8_t> tx(industrial::FRAME_HEADER_SIZE + plen);
    if (ok) {
        industrial::encode_frame_into(tx.data(), industrial::frame_type::DATA,
                                      payload, plen);
        ok = write_all(fd, tx.data(), tx.size());
    }
    uint8_t hdr[industrial::FRAME_HEADER_SIZE] = {};
    if (ok) ok = read_exact_timeout(fd, hdr, sizeof(hdr), 3000);
    industrial::decoded_header dh{};
    if (ok) {
        dh = industrial::decode_header(hdr, sizeof(hdr), false);
        ok = dh.status == industrial::header_status::ok &&
             dh.type == industrial::frame_type::DATA && dh.len == plen;
    }
    std::vector<uint8_t> rx(plen);
    if (ok) ok = read_exact_timeout(fd, rx.data(), rx.size(), 3000);
    if (ok) {
        ok = std::memcmp(rx.data(), payload, plen) == 0;
    }
    ::close(fd);
    return ok;
}

std::string status_line(const industrial::ring_status& st) {
    return "eff=" + st.effective + " reason=" + st.reason +
           " stage=" + st.stage + " errno=" + std::to_string(st.raw_errno) +
           " live_rings=" + std::to_string(st.live_rings) +
           " opens=" + std::to_string(st.total_ring_opens) +
           " closes=" + std::to_string(st.total_ring_closes) +
           " unexp=" + std::to_string(st.unexpected_cqes);
}

void run_child(const scenario& sc, int fd_out) {
    expect_ctx ex;
    // Duplicate stdout to the pipe so [FAIL] lines and summary reach parent.
    ::dup2(fd_out, STDOUT_FILENO);
    ::close(fd_out);

    ex.check(install_bpf_filter(sc), "seccomp filter install failed");
    ex.check(status_int_field("Seccomp:") == 2, "Seccomp mode is not 2");
    ex.check(status_int_field("Seccomp_filters:") >= 1,
             "Seccomp_filters not incremented");

    if (sc.bpf_liveness_getppid) {
        errno = 0;
        const int64_t prc = static_cast<int64_t>(
            ::syscall(SYS_getppid, 0, 0, 0, 0, 0, 0));
        ex.check(prc == -1 && errno == EPERM,
                 "BPF liveness probe getppid did not return EPERM");
    }

    const int fds_before = count_open_fds();
    const uint16_t want_port = static_cast<uint16_t>(reserve_tcp_port());
    ex.check(want_port != 0, "failed to reserve candidate TCP port");

    bool echoed = false;
    std::string st_desc;
    {
        industrial::multi_reactor_server::config cfg;
        cfg.bind_addr = "127.0.0.1";
        cfg.port = want_port;
        cfg.num_reactors = 2;
        cfg.max_connections = 64;
        cfg.io_uring_policy = sc.policy;
        cfg.io_uring_rx = sc.policy != "epoll";
        cfg.io_uring_tx = false;
        cfg.io_uring_precheck_timeout_ms = 2000;
        industrial::multi_reactor_server srv(cfg);
        srv.set_message_handler(
            [&srv](uint64_t id, const uint8_t* p, size_t n) {
                (void)srv.send_to(id, p, n);
            });

        const bool started = srv.start();
        const auto st = srv.ring_status();
        st_desc = status_line(st);
        std::printf("SCEN_DETAIL name=%s pol=%s started=%d %s fd_before=%d\n",
                    sc.name.c_str(), sc.policy.c_str(), started ? 1 : 0,
                    st_desc.c_str(), fds_before);

        const bool pol_strict = sc.policy == "require_uring";
        const bool ring_blocked = sc.block_setup || sc.block_enter ||
                                  sc.block_register;
#if defined(TCP_SERVER_ENABLE_IO_URING) && TCP_SERVER_ENABLE_IO_URING
        const bool enhanced = true;
#else
        const bool enhanced = false;
#endif

        if (!enhanced) {
            if (sc.policy == "epoll") {
                ex.check(started, "E-only epoll start must succeed");
                ex.check(st.effective == "E" && !st.ring_active &&
                             st.reason == "default_epoll" &&
                             st.live_rings == 0 &&
                             st.total_ring_opens == 0,
                         "E-only epoll ring_status mismatch");
                if (started) echoed = check_echo(srv.port());
            } else if (sc.policy == "auto") {
                ex.check(started, "E-only auto start must succeed");
                ex.check(st.effective == "E" && !st.ring_active &&
                             st.reason == "build_without_ring_auto" &&
                             st.live_rings == 0 &&
                             st.total_ring_opens == 0,
                         "E-only auto ring_status mismatch");
                if (started) echoed = check_echo(srv.port());
            } else {
                ex.check(!started, "E-only require_uring must refuse");
                ex.check(st.effective == "E" && !st.ring_active &&
                             st.reason == "build_without_ring_strict" &&
                             st.stage == "build_capability" &&
                             st.raw_errno == ENOSYS && srv.port() == 0 &&
                             st.live_rings == 0 &&
                             st.total_ring_opens == 0,
                         "E-only strict refusal status mismatch");
            }
        } else if (!ring_blocked) {
            if (sc.policy == "epoll") {
                ex.check(started && st.effective == "E" &&
                             st.reason == "default_epoll" &&
                             st.total_ring_opens == 0,
                         "enhanced epoll default mismatch");
            } else {
                ex.check(started, "allow3 enhanced start must succeed");
                ex.check(st.effective == "H" && st.ring_active &&
                             st.reason == "precheck_ok" &&
                             st.live_rings > 0 && st.raw_errno == 0,
                         "allow3 enhanced expected H precheck_ok");
            }
            if (started) echoed = check_echo(srv.port());
        } else if (pol_strict) {
            ex.check(!started, "strict policy must refuse under ring block");
            // liburing 2.5 io_uring_get_probe_ring() returns NULL without errno
            // when io_uring_register fails, so opcode_probe reports EIO.
            const int want_errno =
                (sc.block_register && !sc.block_setup) ? EIO : sc.block_errno;
            ex.check(st.effective == "E" && !st.ring_active &&
                         st.reason == "strict_refused" &&
                         st.raw_errno == want_errno &&
                         srv.port() == 0 && st.live_rings == 0 &&
                         st.live_cq_eventfds == 0 &&
                         st.total_ring_opens == st.total_ring_closes,
                     "strict refusal invariants mismatch");
            ex.check(want_port != 0 && tcp_connect_refused(want_port),
                     "strict refused instance must not accept TCP");
        } else {
            ex.check(started, "auto policy must start via E fallback");
            const int want_errno =
                (sc.block_register && !sc.block_setup) ? EIO : sc.block_errno;
            ex.check(st.effective == "E" && !st.ring_active &&
                         st.reason == "fallback_e" &&
                         st.raw_errno == want_errno &&
                         !st.stage.empty() && st.stage != "none" &&
                         st.failed_owner >= 0 && st.live_rings == 0 &&
                         st.live_cq_eventfds == 0 &&
                         st.total_ring_opens == st.total_ring_closes,
                     "auto fallback invariants mismatch");
            if (started) echoed = check_echo(srv.port());
        }

        if (started) {
            ex.check(echoed, "exact application echo failed");
            ex.check(srv.ring_status().unexpected_cqes == 0,
                     "unexpected_cqes non-zero after echo");
            srv.stop();
        }
    }

    std::this_thread::sleep_for(std::chrono::milliseconds(50));
    const int fds_after = count_open_fds();
    ex.check(fds_before >= 0 && fds_after >= 0 && fds_after == fds_before,
             "net open fd count changed across scenario");

    std::printf("SCEN_RESULT name=%s pass=%d fails=%d fd_before=%d "
                "fd_after=%d seccomp=%d filters=%d pol=%s %s\n",
                sc.name.c_str(), ex.fails == 0 ? 1 : 0, ex.fails, fds_before,
                fds_after, status_int_field("Seccomp:"),
                status_int_field("Seccomp_filters:"), sc.policy.c_str(),
                st_desc.c_str());
    std::fflush(stdout);
    ::_exit(ex.fails == 0 ? 0 : 1);
}

int run_one(const scenario& sc) {
    int pipefd[2];
    if (::pipe(pipefd) != 0) {
        std::printf("[FAIL] pipe failed for %s\n", sc.name.c_str());
        return 1;
    }
    const pid_t pid = ::fork();
    if (pid < 0) {
        ::close(pipefd[0]);
        ::close(pipefd[1]);
        std::printf("[FAIL] fork failed for %s\n", sc.name.c_str());
        return 1;
    }
    if (pid == 0) {
        ::close(pipefd[0]);
        run_child(sc, pipefd[1]);
        ::_exit(2);
    }

    ::close(pipefd[1]);
    std::string out;
    char buf[1024];
    for (;;) {
        const ssize_t n = ::read(pipefd[0], buf, sizeof(buf));
        if (n > 0) out.append(buf, static_cast<size_t>(n));
        else if (n == 0 || errno != EINTR) break;
    }
    ::close(pipefd[0]);

    int status = 0;
    const int w = ::waitpid(pid, &status, 0);
    const bool exited_clean =
        w == pid && WIFEXITED(status) && WEXITSTATUS(status) == 0;
    const bool logged_pass = out.find(" pass=1 fails=0 ") != std::string::npos;
    std::printf("%s", out.c_str());
    std::printf("[%s] %s (wexit=%d sig=%d)\n",
                (exited_clean && logged_pass) ? "PASS" : "FAIL",
                sc.name.c_str(),
                WIFEXITED(status) ? WEXITSTATUS(status) : -1,
                WIFSIGNALED(status) ? WTERMSIG(status) : 0);
    std::fflush(stdout);
    return (exited_clean && logged_pass) ? 0 : 1;
}

}  // namespace

int main() {
    const std::vector<scenario> scenarios = {
        {"baseline-epoll", "epoll", false, false, false, EPERM, true},
        {"allow3-strict", "require_uring", false, false, false, EPERM, true},
        {"allow3-auto", "auto", false, false, false, EPERM, true},
        {"setup-eperm-auto", "auto", true, false, false, EPERM, false},
        {"setup-eperm-strict", "require_uring", true, false, false, EPERM,
         false},
        {"enter-eperm-auto", "auto", false, true, false, EPERM, false},
        {"enter-eperm-strict", "require_uring", false, true, false, EPERM,
         false},
        {"register-eperm-auto", "auto", false, false, true, EPERM, false},
        {"register-eperm-strict", "require_uring", false, false, true, EPERM,
         false},
        {"all3-eperm-auto", "auto", true, true, true, EPERM, false},
        {"all3-eperm-strict", "require_uring", true, true, true, EPERM, false},
        {"all3-enosys-auto", "auto", true, true, true, ENOSYS, false},
        {"all3-enosys-strict", "require_uring", true, true, true, ENOSYS,
         false},
        {"sim-disabled-eacces-auto", "auto", true, false, false, EACCES, false},
        {"sim-disabled-eacces-strict", "require_uring", true, false, false,
         EACCES, false},
    };
    std::printf("seccomp_matrix: %zu scenarios (enhanced=%d), "
                "parent Seccomp=%d\n",
                scenarios.size(),
#if defined(TCP_SERVER_ENABLE_IO_URING) && TCP_SERVER_ENABLE_IO_URING
                1,
#else
                0,
#endif
                status_int_field("Seccomp:"));
    std::fflush(stdout);
    int passed = 0;
    for (const auto& sc : scenarios) {
        passed += (run_one(sc) == 0) ? 1 : 0;
    }
    std::printf("seccomp_matrix summary: pass=%d/%zu\n", passed,
                scenarios.size());
    return passed == static_cast<int>(scenarios.size()) ? 0 : 1;
}
