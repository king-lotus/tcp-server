// verify/bench/churn.cpp -- long-running connect/close churn for the buffer
// pools. Compile with the same -DTCP_SERVER_MAX_FRAME_PAYLOAD as the 4 KB
// profile and run with a widened ip_local_port_range.
//
//   bench_churn <batch> <rounds>
//
// Each round connects <batch> clients, waits for the reactor registry, then
// closes them with SO_LINGER 0 so the peer's TIME_WAIT does not cap the run.
// The server-side RSTs are expected; what this checks is that pool_free_* stays
// at or below the per-reactor keep limit (256 x reactors) and that RSS does not
// climb round after round.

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

void reset_and_close(int fd) {
    struct linger l{};
    l.l_onoff = 1;
    l.l_linger = 0;
    ::setsockopt(fd, SOL_SOCKET, SO_LINGER, &l, sizeof(l));
    ::close(fd);
}

void wait_for(multi_reactor_server& server, size_t want) {
    for (int i = 0; i < 4000 && server.connection_count() != want; ++i) {
        std::this_thread::sleep_for(std::chrono::milliseconds(10));
    }
}

}  // namespace

int main(int argc, char** argv) {
    const int batch  = argc > 1 ? std::atoi(argv[1]) : 20000;
    const int rounds = argc > 2 ? std::atoi(argv[2]) : 20;

    multi_reactor_server::config cfg;
    cfg.bind_addr      = "127.0.0.1";
    cfg.port           = 0;
    cfg.num_reactors   = 8;
    cfg.max_connections = batch + 1024;
    cfg.tick_ms        = 8;
    cfg.idle_timeout_ms = 600000;
    cfg.socket_send_buffer_bytes = 4096;

    multi_reactor_server server(cfg);
    if (!server.start()) return 2;
    const uint16_t port = server.port();
    const long start_rss = rss_kb();

    size_t max_free_r = 0, max_free_w = 0, max_rss_growth = 0;
    for (int round = 0; round < rounds; ++round) {
        std::vector<int> fds;
        fds.reserve(batch);
        for (int i = 0; i < batch; ++i) {
            const int fd = connect_to(port, round * batch + i);
            if (fd < 0) break;
            fds.push_back(fd);
        }
        wait_for(server, fds.size());
        const bool all_connected = server.connection_count() == fds.size();

        for (int fd : fds) reset_and_close(fd);
        wait_for(server, 0);

        // Sample after teardown: that is when buffers are back in the pool.
        size_t free_r = 0, free_w = 0;
        for (const auto& rv : server.reactor_stats()) {
            free_r += rv.pool_free_rbuf;
            free_w += rv.pool_free_wbuf;
        }
        const long now_rss = rss_kb();
        const size_t growth = now_rss > start_rss
            ? static_cast<size_t>(now_rss - start_rss) : 0;
        if (free_r > max_free_r) max_free_r = free_r;
        if (free_w > max_free_w) max_free_w = free_w;
        if (growth > max_rss_growth) max_rss_growth = growth;

        std::printf("churn round=%d connected=%zu all_connected=%d "
                    "pool_free_r=%zu pool_free_w=%zu rss_growth_kb=%zu\n",
                    round, fds.size(), all_connected ? 1 : 0,
                    free_r, free_w, growth);
        std::fflush(stdout);
    }

    const auto& st = server.stats();
    std::printf("churn done max_free_r=%zu max_free_w=%zu max_rss_growth_kb=%zu "
                "accepted=%llu closed=%llu aborted=%llu rejected=%llu\n",
                max_free_r, max_free_w, max_rss_growth,
                (unsigned long long)st.accepted.load(),
                (unsigned long long)st.closed.load(),
                (unsigned long long)st.aborted.load(),
                (unsigned long long)st.rejected.load());
    server.stop();
    return 0;
}
