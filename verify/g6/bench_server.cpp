// verify/g6/bench_server.cpp -- G6 parameterized E/T/H benchmark server.
//
// Wraps industrial::multi_reactor_server with echo and structured JSONL
// metrics for the G6 paired runner, V11 soak and shutdown/rollback drills.
// Never modifies library code; backend mode is purely config-driven:
//   E: --policy epoll                         (0 ring syscalls)
//   T: --policy require_uring --tx 1          (effective="T")
//   H: --policy require_uring --rx 1 --tx 1   (effective="H")
// Auto: --policy auto with chosen --rx/--tx.
//
// Metrics use CLOCK_MONOTONIC (same clock on server and client on one host)
// and getrusage(RUSAGE_SELF) CPU summed over all threads. RSS is reported
// from both /proc/self/status VmRSS and /proc/self/smaps_rollup Rss (client
// and server stay separate processes).
//
// Shutdown uses pthread_sigmask + main-thread sigwait (no async signal
// handlers calling non-async-signal-safe APIs): on SIGTERM/SIGINT records
// t_sig_recv_ns, calls stop_gracefully(--drain-ms), records t_stop_return_ns
// and emits a "final" JSON line with live_rings/buffer_bytes counters.
//
// Build (enhanced):
//   g++ -std=c++17 -O2 -Wall -Wextra -Wpedantic -Wshadow -pthread -Iinclude
//       -DTCP_SERVER_ENABLE_IO_URING=1 verify/g6/bench_server.cpp -luring
//       -o bench_server_enh
// Build (E-only, or 4K tier with -DTCP_SERVER_MAX_FRAME_PAYLOAD=4088):
//   g++ -std=c++17 -O2 -Wall -Wextra -Wpedantic -Wshadow -pthread -Iinclude
//       verify/g6/bench_server.cpp -o bench_server_e

#include "tcp-server-mt.h"  // NOLINT(build/include_subdir)
#include <dirent.h>  // NOLINT(build/include_order)
#include <signal.h>  // NOLINT(build/include_order)
#include <sys/resource.h>  // NOLINT(build/include_order)
#include <unistd.h>  // NOLINT(build/include_order)
#include <cinttypes>  // NOLINT(build/include_order)
#include <cstdint>  // NOLINT(build/include_order)
#include <cstdio>  // NOLINT(build/include_order)
#include <cstdlib>  // NOLINT(build/include_order)
#include <cstring>  // NOLINT(build/include_order)
#include <fstream>  // NOLINT(build/include_order)
#include <mutex>  // NOLINT(build/include_order)
#include <string>  // NOLINT(build/include_order)
#include <thread>  // NOLINT(build/include_order)
#include <vector>  // NOLINT(build/include_order)

namespace {

uint64_t mono_ns() {
    struct timespec ts {};
    ::clock_gettime(CLOCK_MONOTONIC, &ts);
    return static_cast<uint64_t>(ts.tv_sec) * 1000000000ULL +
           static_cast<uint64_t>(ts.tv_nsec);
}

uint64_t cpu_ns() {
    struct rusage ru {};
    if (::getrusage(RUSAGE_SELF, &ru) != 0) return 0;
    const uint64_t us =
        static_cast<uint64_t>(ru.ru_utime.tv_sec) * 1000000ULL +
        static_cast<uint64_t>(ru.ru_utime.tv_usec) +
        static_cast<uint64_t>(ru.ru_stime.tv_sec) * 1000000ULL +
        static_cast<uint64_t>(ru.ru_stime.tv_usec);
    return us * 1000ULL;
}

int64_t proc_status_kb(const char* key) {
    std::ifstream f("/proc/self/status");
    std::string line;
    const std::string prefix = std::string(key) + ":";
    while (std::getline(f, line)) {
        if (line.compare(0, prefix.size(), prefix) == 0) {
            return std::strtoll(line.c_str() + prefix.size(), nullptr, 10);
        }
    }
    return -1;
}

int64_t smaps_rss_kb() {
    std::ifstream f("/proc/self/smaps_rollup");
    std::string line;
    while (std::getline(f, line)) {
        if (line.compare(0, 4, "Rss:") == 0) {
            return std::strtoll(line.c_str() + 4, nullptr, 10);
        }
    }
    return -1;
}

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

struct opts {
    std::string bind_addr = "127.0.0.1";
    std::string policy = "epoll";
    std::string stats_file;
    int port = 0;
    int reactors = 8;
    int max_conn = 65536;
    int idle_ms = 120000;
    int assembly_ms = 10000;
    int ring_entries = 256;
    int drain_ms = 5000;
    int stats_ms = 1000;
    uint64_t rbuf = 0;
    uint64_t wbuf = 0;
    bool rx = false;
    bool tx = false;
};

std::string next_arg(int& i, int argc, char** argv) {
    if (i + 1 >= argc) return "";
    ++i;
    return argv[i];
}

std::string json_escape(const std::string& s) {
    std::string out;
    for (char c : s) {
        if (c == '"' || c == '\\') out.push_back('\\');
        out.push_back(c);
    }
    return out;
}

std::string metrics_json(industrial::multi_reactor_server& srv) {
    const auto& st = srv.stats();
    const auto rs = srv.ring_status();
    const auto rstat = srv.reactor_stats();
    uint64_t dead = 0;
    uint64_t stalled = 0;
    for (const auto& r : rstat) {
        if (r.dead) ++dead;
        if (r.stalled) ++stalled;
    }
    char buf[1600];
    const int n = std::snprintf(
        buf, sizeof(buf),
        "\"mono_ns\":%" PRIu64 ",\"cpu_ns\":%" PRIu64 ",\"rss_kb\":%" PRId64 ","
        "\"smaps_rss_kb\":%" PRId64 ",\"conns\":%zu,\"accepted\":%" PRIu64 ","
        "\"closed\":%" PRIu64 ",\"rejected\":%" PRIu64 ","
        "\"ip_rej\":%" PRIu64 ","
        "\"bb_rej\":%" PRIu64 ",\"frames_recv\":%" PRIu64 ","
        "\"frames_sent\":%" PRIu64 ",\"bytes_recv\":%" PRIu64 ","
        "\"bytes_sent\":%" PRIu64 ",\"queue_drops\":%" PRIu64 ","
        "\"bytes_dropped\":%" PRIu64 ",\"aborted\":%" PRIu64 ","
        "\"buffer_bytes\":%zu,\"eff\":\"%s\",\"ring_active\":%d,"
        "\"unexpected_cqes\":%" PRIu64 ",\"live_rings\":%" PRIu64 ","
        "\"live_cq\":%" PRIu64 ",\"opens\":%" PRIu64 ",\"closes\":%" PRIu64 ","
        "\"rx_sub\":%" PRIu64 ",\"rx_cqe\":%" PRIu64 ","
        "\"tx_sub\":%" PRIu64 ",\"tx_cqe\":%" PRIu64 ","
        "\"dead\":%" PRIu64 ",\"stalled\":%" PRIu64,
        static_cast<uint64_t>(mono_ns()), static_cast<uint64_t>(cpu_ns()),
        proc_status_kb("VmRSS"), smaps_rss_kb(), srv.connection_count(),
        static_cast<uint64_t>(st.accepted.load()),
        static_cast<uint64_t>(st.closed.load()),
        static_cast<uint64_t>(st.rejected.load()),
        static_cast<uint64_t>(st.ip_rejections.load()),
        static_cast<uint64_t>(st.buffer_budget_rejections.load()),
        static_cast<uint64_t>(st.frames_recv.load()),
        static_cast<uint64_t>(st.frames_sent.load()),
        static_cast<uint64_t>(st.bytes_recv.load()),
        static_cast<uint64_t>(st.bytes_sent.load()),
        static_cast<uint64_t>(st.queue_drops.load()),
        static_cast<uint64_t>(st.bytes_dropped.load()),
        static_cast<uint64_t>(st.aborted.load()),
        st.buffer_bytes.load(),
        json_escape(rs.effective).c_str(),
        rs.ring_active ? 1 : 0,
        static_cast<uint64_t>(rs.unexpected_cqes),
        static_cast<uint64_t>(rs.live_rings),
        static_cast<uint64_t>(rs.live_cq_eventfds),
        static_cast<uint64_t>(rs.total_ring_opens),
        static_cast<uint64_t>(rs.total_ring_closes),
        static_cast<uint64_t>(rs.business_rx_submitted),
        static_cast<uint64_t>(rs.business_rx_cqes),
        static_cast<uint64_t>(rs.business_tx_submitted),
        static_cast<uint64_t>(rs.business_tx_cqes),
        dead, stalled);
    return std::string(buf, static_cast<size_t>(n));
}

}  // namespace

int main(int argc, char** argv) {
    opts o;
    for (int i = 1; i < argc; ++i) {
        const std::string a = argv[i];
        if (a == "--bind") {
            o.bind_addr = next_arg(i, argc, argv);
        } else if (a == "--policy") {
            o.policy = next_arg(i, argc, argv);
        } else if (a == "--stats-file") {
            o.stats_file = next_arg(i, argc, argv);
        } else if (a == "--port") {
            o.port = std::atoi(next_arg(i, argc, argv).c_str());
        } else if (a == "--reactors") {
            o.reactors = std::atoi(next_arg(i, argc, argv).c_str());
        } else if (a == "--max-conn") {
            o.max_conn = std::atoi(next_arg(i, argc, argv).c_str());
        } else if (a == "--idle-ms") {
            o.idle_ms = std::atoi(next_arg(i, argc, argv).c_str());
        } else if (a == "--assembly-ms") {
            o.assembly_ms = std::atoi(next_arg(i, argc, argv).c_str());
        } else if (a == "--ring-entries") {
            o.ring_entries = std::atoi(next_arg(i, argc, argv).c_str());
        } else if (a == "--drain-ms") {
            o.drain_ms = std::atoi(next_arg(i, argc, argv).c_str());
        } else if (a == "--stats-ms") {
            o.stats_ms = std::atoi(next_arg(i, argc, argv).c_str());
        } else if (a == "--rbuf") {
            const std::string v = next_arg(i, argc, argv);
            o.rbuf = std::strtoull(v.c_str(), nullptr, 10);
        } else if (a == "--wbuf") {
            const std::string v = next_arg(i, argc, argv);
            o.wbuf = std::strtoull(v.c_str(), nullptr, 10);
        } else if (a == "--rx") {
            o.rx = std::atoi(next_arg(i, argc, argv).c_str()) != 0;
        } else if (a == "--tx") {
            o.tx = std::atoi(next_arg(i, argc, argv).c_str()) != 0;
        } else {
            std::fprintf(stderr, "unknown arg: %s\n", a.c_str());
            return 2;
        }
    }

    sigset_t sigset;
    ::sigemptyset(&sigset);
    ::sigaddset(&sigset, SIGTERM);
    ::sigaddset(&sigset, SIGINT);
    if (::pthread_sigmask(SIG_BLOCK, &sigset, nullptr) != 0) return 2;

    industrial::multi_reactor_server::config cfg;
    cfg.bind_addr = o.bind_addr;
    cfg.port = o.port;
    cfg.num_reactors = o.reactors;
    cfg.max_connections = o.max_conn;
    cfg.idle_timeout_ms = o.idle_ms;
    cfg.frame_assembly_timeout_ms = o.assembly_ms;
    cfg.io_uring_policy = o.policy;
    cfg.io_uring_rx = o.rx;
    cfg.io_uring_tx = o.tx;
    cfg.io_uring_entries = static_cast<unsigned>(o.ring_entries);
    if (o.rbuf > 0) cfg.rbuf_capacity = static_cast<size_t>(o.rbuf);
    if (o.wbuf > 0) cfg.wbuf_capacity = static_cast<size_t>(o.wbuf);

    industrial::multi_reactor_server srv(cfg);
    srv.set_message_handler(
        [&srv](uint64_t id, const uint8_t* p, size_t n) {
            (void)srv.send_to(id, p, n);
        });

    std::mutex write_mu;
    std::ofstream fs;
    if (!o.stats_file.empty()) {
        fs.open(o.stats_file.c_str(), std::ios::out | std::ios::trunc);
        if (!fs.is_open()) {
            std::fprintf(stderr, "cannot open stats file %s\n",
                         o.stats_file.c_str());
            return 2;
        }
    }

    auto emit = [&](const std::string& line) {
        std::lock_guard<std::mutex> lk(write_mu);
        if (fs.is_open()) {
            fs << line << '\n';
            fs.flush();
        } else {
            std::printf("%s\n", line.c_str());
            std::fflush(stdout);
        }
    };

    if (!srv.start()) {
        const auto rs = srv.ring_status();
        std::fprintf(stderr,
                     "start failed policy=%s reason=%s stage=%s errno=%d\n",
                     o.policy.c_str(), rs.reason.c_str(), rs.stage.c_str(),
                     rs.raw_errno);
        emit("{\"type\":\"start_failed\",\"reason\":\"" +
             json_escape(rs.reason) + "\",\"stage\":\"" +
             json_escape(rs.stage) + "\",\"port\":" +
             std::to_string(srv.port()) + ",\"errno\":" +
             std::to_string(rs.raw_errno) + "}");
        return 3;
    }

    const auto st0 = srv.ring_status();
    emit("{\"type\":\"start\",\"mono_ns\":" + std::to_string(mono_ns()) +
         ",\"pid\":" + std::to_string(static_cast<int64_t>(::getpid())) +
         ",\"port\":" + std::to_string(srv.port()) + ",\"effective\":\"" +
         st0.effective + "\",\"reason\":\"" + json_escape(st0.reason) +
         "\",\"stage\":\"" + json_escape(st0.stage) + "\",\"raw_errno\":" +
         std::to_string(st0.raw_errno) + ",\"live_rings\":" +
         std::to_string(st0.live_rings) + ",\"max_frame_payload\":" +
         std::to_string(industrial::MAX_FRAME_PAYLOAD) +
         ",\"rbuf_capacity\":" + std::to_string(srv.rbuf_capacity()) +
         ",\"wbuf_capacity\":" + std::to_string(srv.wbuf_capacity()) +
         ",\"idle_timeout_ms\":" + std::to_string(o.idle_ms) +
         ",\"frame_assembly_timeout_ms\":" + std::to_string(o.assembly_ms) +
         ",\"max_connections\":" + std::to_string(o.max_conn) +
         ",\"fd_before_traffic\":" + std::to_string(count_open_fds()) + "}");

    std::atomic<bool> done{false};
    std::thread sampler([&]() {
        while (!done.load(std::memory_order_acquire)) {
            emit("{\"type\":\"sample\"," + metrics_json(srv) + "}");
            const int step_ms = o.stats_ms > 0 ? o.stats_ms : 1000;
            int slept = 0;
            while (slept < step_ms && !done.load(std::memory_order_acquire)) {
                const int slice =
                    (step_ms - slept) < 50 ? (step_ms - slept) : 50;
                std::this_thread::sleep_for(std::chrono::milliseconds(slice));
                slept += slice;
            }
        }
    });

    int got_sig = 0;
    const int sigr = ::sigwait(&sigset, &got_sig);
    const uint64_t t_sig_recv_ns = mono_ns();
    const uint64_t t_stop_call_ns = mono_ns();
    const bool drained = srv.stop_gracefully(o.drain_ms);
    const uint64_t t_stop_return_ns = mono_ns();
    srv.stop();
    done.store(true, std::memory_order_release);
    sampler.join();

    const auto rs_end = srv.ring_status();
    emit("{\"type\":\"final\",\"t_sig_recv_ns\":" +
         std::to_string(t_sig_recv_ns) + ",\"t_stop_call_ns\":" +
         std::to_string(t_stop_call_ns) + ",\"t_stop_return_ns\":" +
         std::to_string(t_stop_return_ns) + ",\"drained\":" +
         (drained ? "1" : "0") + ",\"sigwait_rc\":" + std::to_string(sigr) +
         ",\"fd_at_exit\":" + std::to_string(count_open_fds()) + "," +
         metrics_json(srv) + ",\"final_eff\":\"" + rs_end.effective +
         "\",\"final_reason\":\"" + json_escape(rs_end.reason) + "\"}");
    return 0;
}
