// verify/bench/rss.cpp -- resident memory per idle connection.
//
// The question a server's config answers for you: "max_connections = 10000" is
// a promise about descriptors, and this says what else it costs. Buffers are
// reserved from per-reactor slab chunks when a connection is accepted, but slot
// pages are committed only when traffic writes them, so an idle run measures
// connection metadata while a traffic-touched one shows the buffer pages.
//
//   bench_rss <connections>
//
// Prints one line: connections, RSS before and after, and the per-connection
// delta. The baseline is taken after start() and before any client connects, so
// the fixed cost of the server itself is not attributed to connections.

#include <arpa/inet.h>
#include <netinet/in.h>
#include <sys/socket.h>
#include <unistd.h>

#include <chrono>
#include <cstdio>
#include <cstdlib>
#include <thread>
#include <vector>

#include "tcp-server-mt.h"

using industrial::multi_reactor_server;

namespace {

long rss_kb() {
    FILE* f = std::fopen("/proc/self/status", "r");
    if (!f) return -1;
    char line[256];
    long kb = -1;
    while (std::fgets(line, sizeof(line), f)) {
        if (std::sscanf(line, "VmRSS: %ld kB", &kb) == 1) break;
    }
    std::fclose(f);
    return kb;
}

int connect_to(uint16_t port, int index) {
    const int fd = ::socket(AF_INET, SOCK_STREAM, 0);
    if (fd < 0) return -1;
    // One source IP cannot supply more than ~64k ephemeral ports. Rotate
    // through 127/8 so a 100k-connection benchmark is not port-range bound.
    struct sockaddr_in local{};
    local.sin_family      = AF_INET;
    local.sin_addr.s_addr = htonl(INADDR_LOOPBACK +
                                  static_cast<uint32_t>(index / 60000));
    if (::bind(fd, (struct sockaddr*)&local, sizeof(local)) < 0) {
        ::close(fd);
        return -1;
    }
    struct sockaddr_in sa{};
    sa.sin_family      = AF_INET;
    sa.sin_port        = htons(port);
    sa.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
    if (::connect(fd, (struct sockaddr*)&sa, sizeof(sa)) < 0) {
        ::close(fd);
        return -1;
    }
    return fd;
}

}  // namespace

int main(int argc, char** argv) {
    const int n = argc > 1 ? std::atoi(argv[1]) : 1000;

    multi_reactor_server::config cfg;
    if (cfg.max_connections < n) cfg.max_connections = n;
    cfg.bind_addr      = "127.0.0.1";
    cfg.port          = 0;
    cfg.num_reactors   = 1;
    if (const char* r = std::getenv("BENCH_REACTORS")) {
        const int n_reactors = std::atoi(r);
        if (n_reactors > 0) cfg.num_reactors = n_reactors;
    }
    cfg.tick_ms        = 50;
    if (const char* t = std::getenv("BENCH_TICK_MS")) {
        const int tick = std::atoi(t);
        if (tick > 0) cfg.tick_ms = tick;
    }
    cfg.idle_timeout_ms = 600000;   // nothing here may be reclaimed mid-measurement

    // BENCH_WBUF_KB overrides the per-connection write buffer, which is what
    // per-connection RSS is really made of. Unset or 0 keeps the header default.
    if (const char* w = std::getenv("BENCH_WBUF_KB")) {
        const int kb = std::atoi(w);
        if (kb > 0) {
            cfg.wbuf_capacity    = static_cast<size_t>(kb) * 1024;
            cfg.max_pending_bytes = cfg.wbuf_capacity;
        }
    }

    multi_reactor_server server(cfg);
    server.set_message_handler([](uint64_t, const uint8_t*, size_t) {});
    if (!server.start()) return 2;

    const uint16_t port = server.port();
    const long before   = rss_kb();

    std::vector<int> fds;
    fds.reserve(static_cast<size_t>(n));
    for (int i = 0; i < n; ++i) {
        const int fd = connect_to(port, i);
        if (fd < 0) break;
        fds.push_back(fd);
    }
    // The accept loop hands connections to reactors asynchronously; the buffers
    // are allocated on the reactor side, so wait for the registry to catch up
    // before reading RSS. A fixed sleep would be either flaky or slow.
    for (int i = 0; i < 4000 && server.connection_count() < fds.size(); ++i) {
        std::this_thread::sleep_for(std::chrono::milliseconds(20));
    }
    std::this_thread::sleep_for(std::chrono::milliseconds(200));

    const long after = rss_kb();
    const auto& st = server.stats();
    size_t pool_free_r = 0, pool_free_w = 0;
    for (const auto& rv : server.reactor_stats()) {
        pool_free_r += rv.pool_free_rbuf;
        pool_free_w += rv.pool_free_wbuf;
    }
    std::printf("rss connections=%zu clients=%zu accepted=%llu rejected=%llu "
                "aborted=%llu rfail=%llu accept_err=%llu "
                "sweep_slices=%llu sweep_slice_max=%llu "
                "pool_free_r=%zu pool_free_w=%zu "
                "delta_kb=%ld per_conn_kb=%.1f wbuf=%zu\n",
                server.connection_count(), fds.size(),
                (unsigned long long)st.accepted.load(),
                (unsigned long long)st.rejected.load(),
                (unsigned long long)st.aborted.load(),
                (unsigned long long)st.reactor_failures.load(),
                (unsigned long long)st.accept_errors.load(),
                (unsigned long long)st.sweep_slices.load(),
                (unsigned long long)st.sweep_slice_max.load(),
                pool_free_r, pool_free_w,
                after - before,
                fds.empty() ? 0.0
                            : static_cast<double>(after - before) / fds.size(),
                cfg.wbuf_capacity / 1024);
    std::printf("stats idle=%llu frame_abort=%llu parse_err=%llu eof=%llu "
                "queue_drop=%llu buf_reject=%llu\n",
                (unsigned long long)st.idle_timeouts.load(),
                (unsigned long long)st.frame_assembly_timeouts.load(),
                (unsigned long long)st.parse_errors.load(),
                (unsigned long long)st.eof_reads.load(),
                (unsigned long long)st.queue_drops.load(),
                (unsigned long long)st.buffer_budget_rejections.load());

    server.stop();
    for (int fd : fds) ::close(fd);
    return 0;
}
