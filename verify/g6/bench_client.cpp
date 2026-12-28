// verify/g6/bench_client.cpp -- G6 parameterized echo load client.
//
// Modes:
//   closed: N persistent connections; each worker sends one DATA frame and
//           reads and validates the exact echoed frame before sending next
//           (closed-loop RTT + throughput). Warm-up first (--warmup-ms, not
//           sampled), then measurement (--duration-ms). Per-connection RTT
//           vectors are capped by --max-rtt-samples total so memory and file
//           size stay bounded while throughput runs for full duration.
//   open:   fixed aggregate arrival rate (--rate frames/s) across --conns
//           persistent connections. Separate sender and receiver threads
//           per connection (TCP full-duplex, in-order stream => reader
//           matches seq 0,1,2,... exactly). Window throttle (32768 frames)
//           bounds in-flight timestamps so RTT lookup never overwrites.
//   hold:   V11 capacity/soak. Opens --warm-conns connections first, holds
//           --warm-hold-s seconds, ramps to --target at --connect-rate
//           connections/s, then holds steady for --duration-s seconds.
//           Rotates --sample-count connections per --sample-every-ms window
//           for echo over pool [0, target - silent-fixed), never touching
//           the [target - silent-fixed, target) pure silent control slice.
//           Polls all live sockets every --stats-ms for EOF/RST/error and
//           counts unexpected_disconnects separately from sampled echoes.
//           --multi-src 1 binds connection k to distinct 127.x.y.z source
//           addresses so >28k connections per destination port work on
//           loopback without root sysctl changes. Soft RLIMIT_NOFILE raised
//           to hard at startup (never above hard limit).
//
// All modes validate magic, DATA type, exact payload length, sequence number
// and deterministic fill bytes (catches wrong-connection replies and bit
// corruption). Client RSS and CPU are reported separately from server.
//
// Build (no liburing needed):
//   g++ -std=c++17 -O2 -Wall -Wextra -Wpedantic -Wshadow -pthread -Iinclude
//       verify/g6/bench_client.cpp -o bench_client
// Add -DTCP_SERVER_MAX_FRAME_PAYLOAD=4088 to match 4K server ceiling.

#include "tcp-server-mt.h"  // NOLINT(build/include_subdir)
#include <arpa/inet.h>  // NOLINT(build/include_order)
#include <netinet/in.h>  // NOLINT(build/include_order)
#include <netinet/tcp.h>  // NOLINT(build/include_order)
#include <poll.h>  // NOLINT(build/include_order)
#include <signal.h>  // NOLINT(build/include_order)
#include <sys/resource.h>  // NOLINT(build/include_order)
#include <sys/socket.h>  // NOLINT(build/include_order)
#include <unistd.h>  // NOLINT(build/include_order)
#include <algorithm>  // NOLINT(build/include_order)
#include <atomic>  // NOLINT(build/include_order)
#include <chrono>  // NOLINT(build/include_order)
#include <cinttypes>  // NOLINT(build/include_order)
#include <cstdint>  // NOLINT(build/include_order)
#include <cstdio>  // NOLINT(build/include_order)
#include <cstdlib>  // NOLINT(build/include_order)
#include <cstring>  // NOLINT(build/include_order)
#include <fcntl.h>  // NOLINT(build/include_order)
#include <fstream>  // NOLINT(build/include_order)
#include <memory>  // NOLINT(build/include_order)
#include <string>  // NOLINT(build/include_order)
#include <thread>  // NOLINT(build/include_order)
#include <vector>  // NOLINT(build/include_order)

namespace {

volatile sig_atomic_t g_stop = 0;

void on_signal(int) {
    g_stop = 1;
}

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

void fill_payload(uint8_t* p, size_t len, uint64_t seq) {
    std::memcpy(p, &seq, 8);
    const uint64_t tag = seq * 0x9E3779B97F4A7C15ULL;
    if (len >= 16) std::memcpy(p + 8, &tag, 8);
    for (size_t i = 16; i < len; ++i) {
        p[i] = static_cast<uint8_t>((seq + i * 131ULL) & 0xFFU);
    }
}

bool valid_reply(const uint8_t* payload, size_t len, uint64_t seq) {
    if (len < 16) return false;
    uint64_t rseq = 0;
    uint64_t rtag = 0;
    std::memcpy(&rseq, payload, 8);
    std::memcpy(&rtag, payload + 8, 8);
    if (rseq != seq || rtag != seq * 0x9E3779B97F4A7C15ULL) return false;
    for (size_t i = 16; i < len; ++i) {
        if (payload[i] != static_cast<uint8_t>((seq + i * 131ULL) & 0xFFU))
            return false;
    }
    return true;
}

bool send_frame_full(int fd, const uint8_t* frame, size_t len, int timeout_ms,
                     bool* timed_out) {
    size_t off = 0;
    while (off < len) {
        struct pollfd pfd {};
        pfd.fd = fd;
        pfd.events = POLLOUT;
        const int pr = ::poll(&pfd, 1, timeout_ms);
        if (pr == 0) {
            if (timed_out) *timed_out = true;
            return false;
        }
        if (pr < 0) {
            if (errno == EINTR) continue;
            return false;
        }
        const ssize_t n = ::send(fd, frame + off, len - off, MSG_NOSIGNAL);
        if (n < 0) {
            if (errno == EINTR) continue;
            return false;
        }
        off += static_cast<size_t>(n);
    }
    return true;
}

bool recv_exact(int fd, uint8_t* buf, size_t len, int timeout_ms,
                bool* timed_out) {
    size_t off = 0;
    while (off < len) {
        struct pollfd pfd {};
        pfd.fd = fd;
        pfd.events = POLLIN;
        const int pr = ::poll(&pfd, 1, timeout_ms);
        if (pr == 0) {
            if (timed_out) *timed_out = true;
            return false;
        }
        if (pr < 0) {
            if (errno == EINTR) continue;
            return false;
        }
        const ssize_t n = ::recv(fd, buf + off, len - off, 0);
        if (n <= 0) return false;
        off += static_cast<size_t>(n);
    }
    return true;
}

struct client_opts {
    std::string host = "127.0.0.1";
    std::string mode = "closed";
    std::string rtt_out;
    std::string summary_out;
    std::string log_out;
    uint16_t port = 0;
    int conns = 64;
    int warm_conns = 0;
    int target = 0;
    int silent_fixed = 1000;
    int payload = 56;
    int warmup_ms = 0;
    int duration_ms = 120000;
    int duration_s = 0;
    int warm_hold_s = 0;
    int connect_rate = 20000;
    int sample_count = 1000;
    int sample_every_ms = 60000;
    int stats_ms = 10000;
    int sock_buf = 0;
    int timeout_ms = 2000;
    uint64_t rate = 0;
    uint64_t max_rtt_samples = 4000000;
    bool multi_src = false;
};

uint64_t percentile_ns(std::vector<uint64_t> v, double q) {
    if (v.empty()) return 0;
    std::sort(v.begin(), v.end());
    size_t idx = static_cast<size_t>(q * static_cast<double>(v.size() - 1));
    if (idx >= v.size()) idx = v.size() - 1;
    return v[idx];
}

in_addr_t source_ip_for(size_t idx) {
    const uint32_t b2 = 1 + static_cast<uint32_t>((idx >> 16) % 254);
    const uint32_t b3 = static_cast<uint32_t>((idx >> 8) % 256);
    const uint32_t b4 = 1 + static_cast<uint32_t>(idx % 255);
    return htonl((127U << 24) | (b2 << 16) | (b3 << 8) | b4);
}

int make_connected_socket(const client_opts& o, size_t idx, int timeout_ms) {
    const int fd = ::socket(AF_INET, SOCK_STREAM, 0);
    if (fd < 0) return -1;
    int one = 1;
    (void)::setsockopt(fd, IPPROTO_TCP, TCP_NODELAY, &one, sizeof(one));
    if (o.sock_buf > 0) {
        (void)::setsockopt(fd, SOL_SOCKET, SO_SNDBUF, &o.sock_buf,
                           sizeof(o.sock_buf));
        (void)::setsockopt(fd, SOL_SOCKET, SO_RCVBUF, &o.sock_buf,
                           sizeof(o.sock_buf));
    }
    if (o.multi_src) {
        struct sockaddr_in sa {};
        sa.sin_family = AF_INET;
        sa.sin_addr.s_addr = source_ip_for(idx);
        sa.sin_port = htons(0);
        if (::bind(fd, reinterpret_cast<struct sockaddr*>(&sa), sizeof(sa)) !=
            0) {
            ::close(fd);
            return -2;
        }
    }
    struct sockaddr_in da {};
    da.sin_family = AF_INET;
    da.sin_port = htons(o.port);
    if (::inet_pton(AF_INET, o.host.c_str(), &da.sin_addr) != 1) {
        ::close(fd);
        return -3;
    }
    const int flags = ::fcntl(fd, F_GETFL, 0);
    (void)::fcntl(fd, F_SETFL, flags | O_NONBLOCK);
    const int rc = ::connect(fd, reinterpret_cast<struct sockaddr*>(&da),
                             sizeof(da));
    if (rc != 0 && errno != EINPROGRESS) {
        ::close(fd);
        return -4;
    }
    if (rc != 0) {
        struct pollfd pfd {};
        pfd.fd = fd;
        pfd.events = POLLOUT;
        int pr = -1;
        do {
            pr = ::poll(&pfd, 1, timeout_ms);
        } while (pr < 0 && errno == EINTR);
        if (pr <= 0) {
            ::close(fd);
            return -5;
        }
        int soerr = 0;
        socklen_t slen = sizeof(soerr);
        if (::getsockopt(fd, SOL_SOCKET, SO_ERROR, &soerr, &slen) != 0 ||
            soerr != 0) {
            ::close(fd);
            return -6;
        }
    }
    (void)::fcntl(fd, F_SETFL, flags & ~O_NONBLOCK);
    return fd;
}

bool echo_once(int fd, uint64_t seq, size_t plen, int timeout_ms,
               uint64_t* rtt_ns, bool* timed_out) {
    std::vector<uint8_t> pl(plen);
    fill_payload(pl.data(), plen, seq);
    std::vector<uint8_t> frame(industrial::FRAME_HEADER_SIZE + plen);
    industrial::encode_frame_into(frame.data(), industrial::frame_type::DATA,
                                  pl.data(), plen);
    const uint64_t t0 = mono_ns();
    bool to = false;
    if (!send_frame_full(fd, frame.data(), frame.size(), timeout_ms, &to)) {
        if (timed_out) *timed_out = to;
        return false;
    }
    uint8_t hdr[industrial::FRAME_HEADER_SIZE] = {};
    if (!recv_exact(fd, hdr, sizeof(hdr), timeout_ms, &to)) {
        if (timed_out) *timed_out = to;
        return false;
    }
    const auto dh = industrial::decode_header(hdr, sizeof(hdr), false);
    if (dh.status != industrial::header_status::ok ||
        dh.type != industrial::frame_type::DATA || dh.len != plen) {
        return false;
    }
    std::vector<uint8_t> rpl(plen);
    if (!recv_exact(fd, rpl.data(), plen, timeout_ms, &to)) {
        if (timed_out) *timed_out = to;
        return false;
    }
    const uint64_t t1 = mono_ns();
    if (!valid_reply(rpl.data(), plen, seq)) return false;
    if (rtt_ns) *rtt_ns = t1 - t0;
    return true;
}

int64_t vmrss_kb() {
    std::ifstream f("/proc/self/status");
    std::string line;
    while (std::getline(f, line)) {
        if (line.compare(0, 6, "VmRSS:") == 0) {
            return std::strtoll(line.c_str() + 6, nullptr, 10);
        }
    }
    return -1;
}

std::string base_summary_fields() {
    char buf[512];
    const int n = std::snprintf(
        buf, sizeof(buf),
        "\"client_cpu_ns\":%" PRIu64 ",\"client_rss_kb\":%" PRId64 ","
        "\"client_smaps_rss_kb\":%" PRId64,
        static_cast<uint64_t>(cpu_ns()), vmrss_kb(), smaps_rss_kb());
    return std::string(buf, static_cast<size_t>(n));
}

void write_summary(const client_opts& o, const std::string& body) {
    const std::string line =
        "{\"type\":\"client_summary\",\"mode\":\"" + o.mode + "\"," + body +
        "," + base_summary_fields() + "}";
    if (!o.summary_out.empty()) {
        std::ofstream f(o.summary_out.c_str(),
                        std::ios::out | std::ios::trunc);
        f << line << '\n';
    }
    std::printf("%s\n", line.c_str());
    std::fflush(stdout);
}

int run_closed_or_open(const client_opts& o, uint64_t cpu0) {
    std::vector<int> fds;
    std::atomic<uint64_t> connect_err{0};
    for (int i = 0; i < o.conns; ++i) {
        const int fd = make_connected_socket(o, static_cast<size_t>(i), 3000);
        if (fd < 0) {
            connect_err.fetch_add(1);
            for (int f : fds) ::close(f);
            write_summary(o, "\"fatal\":\"connect_failed\",\"connect_err\":" +
                                 std::to_string(connect_err.load()));
            return 3;
        }
        fds.push_back(fd);
    }

    const size_t plen = static_cast<size_t>(o.payload);
    std::atomic<int> phase{0};  // 0 warm-up, 1 measure, 2 stop
    std::atomic<uint64_t> ok_measure{0};
    std::atomic<uint64_t> sent_measure{0};
    std::atomic<uint64_t> ok_warm{0};
    std::atomic<uint64_t> timeouts{0};
    std::atomic<uint64_t> wrong{0};
    std::atomic<uint64_t> io_err{0};
    std::atomic<uint64_t> backpressure_waits{0};
    std::vector<std::vector<uint64_t>> samples(static_cast<size_t>(o.conns));
    const size_t per_cap = static_cast<size_t>(
        std::max<uint64_t>(1, o.max_rtt_samples / o.conns));

    std::vector<std::thread> threads;

    if (o.mode == "closed") {
        for (int c = 0; c < o.conns; ++c) {
            const int fd = fds[static_cast<size_t>(c)];
            threads.emplace_back([&, fd, c]() {
                auto& sv = samples[static_cast<size_t>(c)];
                std::vector<uint8_t> pl(plen);
                std::vector<uint8_t> frame(industrial::FRAME_HEADER_SIZE +
                                           plen);
                std::vector<uint8_t> rpl(plen);
                uint64_t seq = 0;
                uint64_t seen_meas = 0;
                uint64_t rng = 0x9E3779B97F4A7C15ULL ^
                               static_cast<uint64_t>(c * 131 + 7);
                while (phase.load(std::memory_order_acquire) != 2 &&
                       g_stop == 0) {
                    fill_payload(pl.data(), plen, seq);
                    industrial::encode_frame_into(
                        frame.data(), industrial::frame_type::DATA, pl.data(),
                        plen);
                    const bool is_meas =
                        phase.load(std::memory_order_acquire) == 1;
                    bool to = false;
                    const uint64_t t0 = mono_ns();
                    if (!send_frame_full(fd, frame.data(), frame.size(),
                                         o.timeout_ms, &to)) {
                        if (to) timeouts.fetch_add(1);
                        else io_err.fetch_add(1);
                        break;
                    }
                    uint8_t hdr[industrial::FRAME_HEADER_SIZE] = {};
                    if (!recv_exact(fd, hdr, sizeof(hdr), o.timeout_ms, &to)) {
                        if (to) timeouts.fetch_add(1);
                        else io_err.fetch_add(1);
                        break;
                    }
                    const auto dh = industrial::decode_header(hdr,
                                                              sizeof(hdr),
                                                              false);
                    if (dh.status != industrial::header_status::ok ||
                        dh.type != industrial::frame_type::DATA ||
                        dh.len != plen) {
                        wrong.fetch_add(1);
                        break;
                    }
                    if (!recv_exact(fd, rpl.data(), plen, o.timeout_ms, &to)) {
                        if (to) timeouts.fetch_add(1);
                        else io_err.fetch_add(1);
                        break;
                    }
                    const uint64_t t1 = mono_ns();
                    if (!valid_reply(rpl.data(), plen, seq)) {
                        wrong.fetch_add(1);
                        break;
                    }
                    ++seq;
                    if (is_meas) {
                        ok_measure.fetch_add(1, std::memory_order_relaxed);
                        ++seen_meas;
                        if (sv.size() < per_cap) {
                            sv.push_back(t1 - t0);
                        } else {
                            rng ^= (rng << 13);
                            rng ^= (rng >> 7);
                            rng ^= (rng << 17);
                            const uint64_t j = rng % seen_meas;
                            if (j < per_cap) {
                                sv[static_cast<size_t>(j)] = t1 - t0;
                            }
                        }
                    } else {
                        ok_warm.fetch_add(1, std::memory_order_relaxed);
                    }
                }
            });
        }
    } else {
        for (int c = 0; c < o.conns; ++c) {
            const int fd = fds[static_cast<size_t>(c)];
            auto ts_ring = std::shared_ptr<std::atomic<uint64_t>[]>(
                new std::atomic<uint64_t>[65536],
                std::default_delete<std::atomic<uint64_t>[]>());
            for (size_t k = 0; k < 65536; ++k)
                ts_ring[k].store(0, std::memory_order_relaxed);
            auto wseq = std::make_shared<std::atomic<uint64_t>>(0);
            auto rseq = std::make_shared<std::atomic<uint64_t>>(0);
            const double rate_pc = o.rate > 0
                ? static_cast<double>(o.rate) / o.conns : 1.0;

            threads.emplace_back([&, fd, wseq, rseq, ts_ring, rate_pc]() {
                uint64_t s = 0;
                int last_ph = -1;
                uint64_t next_due = 0;
                const double interval_ns = 1e9 / rate_pc;
                while (phase.load(std::memory_order_acquire) != 2 &&
                       g_stop == 0) {
                    const int ph = phase.load(std::memory_order_acquire);
                    if (ph != last_ph) {
                        last_ph = ph;
                        next_due = mono_ns();
                    }
                    if (s - rseq->load(std::memory_order_acquire) >= 32768) {
                        backpressure_waits.fetch_add(
                            1, std::memory_order_relaxed);
                        std::this_thread::sleep_for(
                            std::chrono::microseconds(50));
                        continue;
                    }
                    const uint64_t now = mono_ns();
                    if (next_due > now) {
                        const uint64_t diff = next_due - now;
                        if (diff > 200000ULL) {
                            std::this_thread::sleep_for(
                                std::chrono::nanoseconds(diff - 100000ULL));
                        }
                        while (mono_ns() < next_due && g_stop == 0) {
                            // brief spin to exact due time
                        }
                    } else if (now - next_due > interval_ns * 20.0) {
                        next_due = now;  // drop backlog instead of bursting
                    }
                    std::vector<uint8_t> pl(plen);
                    fill_payload(pl.data(), plen, s);
                    std::vector<uint8_t> frame(industrial::FRAME_HEADER_SIZE +
                                               plen);
                    industrial::encode_frame_into(
                        frame.data(), industrial::frame_type::DATA, pl.data(),
                        plen);
                    const uint64_t t0 = mono_ns();
                    ts_ring[s & 65535].store(t0, std::memory_order_relaxed);
                    bool to = false;
                    if (!send_frame_full(fd, frame.data(), frame.size(),
                                         o.timeout_ms, &to)) {
                        if (to) timeouts.fetch_add(1);
                        else io_err.fetch_add(1);
                        break;
                    }
                    next_due += static_cast<uint64_t>(interval_ns);
                    ++s;
                    wseq->store(s, std::memory_order_release);
                    if (ph == 1) {
                        sent_measure.fetch_add(1, std::memory_order_relaxed);
                    }
                }
            });

            auto& sv = samples[static_cast<size_t>(c)];
            threads.emplace_back([&, fd, rseq, wseq, ts_ring]() {
                std::vector<uint8_t> rpl(plen);
                uint64_t r = 0;
                uint64_t seen_meas = 0;
                uint64_t rng = 0xD1B54A32D192ED03ULL ^
                               static_cast<uint64_t>(c * 131 + 11);
                while (g_stop == 0) {
                    if (phase.load(std::memory_order_acquire) == 2 &&
                        r >= wseq->load(std::memory_order_acquire)) {
                        break;
                    }
                    uint8_t hdr[industrial::FRAME_HEADER_SIZE] = {};
                    bool to = false;
                    if (!recv_exact(fd, hdr, sizeof(hdr), o.timeout_ms, &to)) {
                        if (to) timeouts.fetch_add(1);
                        else io_err.fetch_add(1);
                        break;
                    }
                    if (!recv_exact(fd, rpl.data(), plen, o.timeout_ms, &to)) {
                        if (to) timeouts.fetch_add(1);
                        else io_err.fetch_add(1);
                        break;
                    }
                    const uint64_t t1 = mono_ns();
                    const auto dh = industrial::decode_header(hdr, sizeof(hdr),
                                                              false);
                    if (dh.status != industrial::header_status::ok ||
                        dh.type != industrial::frame_type::DATA ||
                        dh.len != plen || !valid_reply(rpl.data(), plen, r)) {
                        wrong.fetch_add(1);
                        break;
                    }
                    const int ph = phase.load(std::memory_order_acquire);
                    if (ph == 1) {
                        ++seen_meas;
                        if (sv.size() < per_cap) {
                            sv.push_back(t1 - ts_ring[r & 65535].load());
                        } else {
                            rng ^= (rng << 13);
                            rng ^= (rng >> 7);
                            rng ^= (rng << 17);
                            const uint64_t j = rng % seen_meas;
                            if (j < per_cap) {
                                sv[static_cast<size_t>(j)] =
                                    t1 - ts_ring[r & 65535].load();
                            }
                        }
                    }
                    ++r;
                    rseq->store(r, std::memory_order_release);
                    if (ph == 1)
                        ok_measure.fetch_add(1, std::memory_order_relaxed);
                    else
                        ok_warm.fetch_add(1, std::memory_order_relaxed);
                }
            });
        }
    }

    const uint64_t t_warm_begin = mono_ns();
    const uint64_t warm_ns = static_cast<uint64_t>(o.warmup_ms) * 1000000ULL;
    while (mono_ns() - t_warm_begin < warm_ns &&
           phase.load(std::memory_order_acquire) == 0 && g_stop == 0) {
        std::this_thread::sleep_for(std::chrono::milliseconds(20));
    }
    const uint64_t t_meas_start = mono_ns();
    struct timespec rt_start {};
    ::clock_gettime(CLOCK_REALTIME, &rt_start);
    phase.store(1, std::memory_order_release);

    const uint64_t dur_ns = static_cast<uint64_t>(o.duration_ms) * 1000000ULL;
    while (mono_ns() - t_meas_start < dur_ns && g_stop == 0) {
        std::this_thread::sleep_for(std::chrono::milliseconds(50));
    }
    const uint64_t t_meas_end = mono_ns();
    struct timespec rt_end {};
    ::clock_gettime(CLOCK_REALTIME, &rt_end);
    phase.store(2, std::memory_order_release);

    for (auto& th : threads) th.join();
    for (int fd : fds) ::close(fd);

    uint64_t total_samples = 0;
    for (const auto& v : samples) total_samples += v.size();
    std::vector<uint64_t> all;
    all.reserve(total_samples);
    for (const auto& v : samples) all.insert(all.end(), v.begin(), v.end());

    if (!o.rtt_out.empty()) {
        FILE* f = std::fopen(o.rtt_out.c_str(), "wb");
        if (f) {
            if (!all.empty()) {
                (void)std::fwrite(all.data(), sizeof(uint64_t), all.size(), f);
            }
            std::fclose(f);
        }
    }

    const uint64_t dur_eff = t_meas_end - t_meas_start;
    const uint64_t ok_m = ok_measure.load();
    const double tput = dur_eff > 0
        ? static_cast<double>(ok_m) * 1e9 / static_cast<double>(dur_eff) : 0.0;
    char body[2000];
    const int n = std::snprintf(
        body, sizeof(body),
        "\"t_meas_start\":%" PRIu64 ",\"t_meas_end\":%" PRIu64 ","
        "\"wall_meas_start_sec\":%.6f,\"wall_meas_end_sec\":%.6f,"
        "\"duration_ns\":%" PRIu64 ","
        "\"ok_frames\":%" PRIu64 ",\"warmup_frames\":%" PRIu64 ","
        "\"sent_measure\":%" PRIu64 ","
        "\"throughput_fps\":%.3f,\"timeouts\":%" PRIu64 ","
        "\"wrong_frames\":%" PRIu64 ",\"io_errors\":%" PRIu64 ","
        "\"connect_errors\":%" PRIu64 ",\"backpressure_waits\":%" PRIu64 ","
        "\"conns\":%d,\"samples\":%" PRIu64 ","
        "\"rtt_p50_ns\":%" PRIu64 ",\"rtt_p99_ns\":%" PRIu64 ","
        "\"rtt_p999_ns\":%" PRIu64,
        static_cast<uint64_t>(t_meas_start), static_cast<uint64_t>(t_meas_end),
        static_cast<double>(rt_start.tv_sec) +
            static_cast<double>(rt_start.tv_nsec) * 1e-9,
        static_cast<double>(rt_end.tv_sec) +
            static_cast<double>(rt_end.tv_nsec) * 1e-9,
        dur_eff, ok_m, ok_warm.load(), sent_measure.load(), tput,
        timeouts.load(), wrong.load(), io_err.load(), connect_err.load(),
        backpressure_waits.load(), o.conns, total_samples,
        static_cast<uint64_t>(percentile_ns(all, 0.50)),
        static_cast<uint64_t>(percentile_ns(all, 0.99)),
        static_cast<uint64_t>(percentile_ns(all, 0.999)));
    (void)cpu0;
    write_summary(o, std::string(body, static_cast<size_t>(n)));
    return 0;
}

int run_hold(const client_opts& o, uint64_t cpu0) {
    const int cap_target = o.target > 0 ? o.target : o.warm_conns;
    std::vector<int> fds(static_cast<size_t>(cap_target), -1);
    std::vector<uint64_t> seqs(static_cast<size_t>(cap_target), 0);
    std::atomic<uint64_t> open_fail{0};
    std::atomic<uint64_t> unexpected_disc{0};
    std::atomic<uint64_t> unsolicited{0};
    uint64_t echo_ok = 0;
    uint64_t sample_err = 0;
    uint64_t sample_timeouts = 0;
    uint64_t opened = 0;
    size_t alive = 0;
    int64_t peak_rss_kb = 0;

    auto log_line = [&](const std::string& l) {
        if (!o.log_out.empty()) {
            std::ofstream f(o.log_out.c_str(), std::ios::out | std::ios::app);
            f << l << '\n';
        }
    };

    auto sample_state = [&](const char* kind, uint64_t steady_ns) {
        const int64_t srss = smaps_rss_kb();
        if (srss > peak_rss_kb) peak_rss_kb = srss;
        char buf[768];
        const int n = std::snprintf(
            buf, sizeof(buf),
            "{\"type\":\"hold_sample\",\"kind\":\"%s\",\"mono_ns\":%" PRIu64 ","
            "\"steady_ns\":%" PRIu64 ",\"alive\":%zu,\"opened\":%" PRIu64 ","
            "\"open_fail\":%" PRIu64 ",\"unexpected_disconnects\":%" PRIu64 ","
            "\"unsolicited\":%" PRIu64 ",\"echo_ok\":%" PRIu64 ","
            "\"sample_err\":%" PRIu64 ",\"sample_timeouts\":%" PRIu64 ","
            "\"client_smaps_rss_kb\":%" PRId64 ","
            "\"client_cpu_ns\":%" PRIu64 "}",
            kind, mono_ns(), steady_ns, alive, opened, open_fail.load(),
            unexpected_disc.load(), unsolicited.load(), echo_ok, sample_err,
            sample_timeouts, srss, cpu_ns());
        log_line(std::string(buf, static_cast<size_t>(n)));
    };

    auto open_range = [&](int from, int to) {
        const int rate = std::max(1, o.connect_rate);
        int i = from;
        while (i < to && g_stop == 0) {
            const uint64_t batch_ns = mono_ns();
            int done_in_batch = 0;
            while (i < to && done_in_batch < 500 && g_stop == 0) {
                const int fd = make_connected_socket(o, static_cast<size_t>(i),
                                                     5000);
                if (fd < 0) {
                    open_fail.fetch_add(1);
                    fds[static_cast<size_t>(i)] = -1;
                } else {
                    fds[static_cast<size_t>(i)] = fd;
                    ++opened;
                    ++alive;
                }
                ++i;
                ++done_in_batch;
            }
            const double want_s = static_cast<double>(done_in_batch) / rate;
            const uint64_t want_ns = static_cast<uint64_t>(want_s * 1e9);
            const uint64_t got_ns = mono_ns() - batch_ns;
            if (want_ns > got_ns) {
                std::this_thread::sleep_for(
                    std::chrono::nanoseconds(want_ns - got_ns));
            }
        }
    };

    auto poll_disconnects = [&]() {
        std::vector<struct pollfd> pf;
        pf.reserve(32768);
        std::vector<int> idxs;
        idxs.reserve(32768);
        auto flush_chunk = [&]() {
            if (pf.empty()) return;
            (void)::poll(pf.data(), static_cast<nfds_t>(pf.size()), 0);
            for (size_t k = 0; k < pf.size(); ++k) {
                const int fd = pf[k].fd;
                const int rev = pf[k].revents;
                if ((rev & (POLLIN | POLLHUP | POLLERR | POLLNVAL)) == 0)
                    continue;
                char tmp[256];
                const ssize_t r = ::recv(fd, tmp, sizeof(tmp),
                                         MSG_PEEK | MSG_DONTWAIT);
                const size_t ix = idxs[k];
                if (r == 0 || (r < 0 && errno != EAGAIN &&
                               errno != EWOULDBLOCK)) {
                    ::close(fd);
                    fds[ix] = -1;
                    if (alive > 0) --alive;
                    unexpected_disc.fetch_add(1);
                } else if (r > 0) {
                    unsolicited.fetch_add(1);
                }
            }
            pf.clear();
            idxs.clear();
        };
        for (int i = 0; i < cap_target; ++i) {
            if (fds[static_cast<size_t>(i)] < 0) continue;
            pf.push_back({fds[static_cast<size_t>(i)], POLLIN, 0});
            idxs.push_back(i);
            if (pf.size() >= 32768) flush_chunk();
        }
        flush_chunk();
    };

    const uint64_t t_start = mono_ns();
    uint64_t warm_done_ns = 0;
    uint64_t steady_start_ns = 0;

    open_range(0, std::min(o.warm_conns, cap_target));
    warm_done_ns = mono_ns();
    const uint64_t warm_hold_ns =
        static_cast<uint64_t>(o.warm_hold_s) * 1000000000ULL;
    const uint64_t warm_hold_end = warm_done_ns + warm_hold_ns;
    uint64_t last_poll = 0;
    while (mono_ns() < warm_hold_end && g_stop == 0) {
        if (mono_ns() - last_poll >= 1000000000ULL) {
            poll_disconnects();
            sample_state("warm_hold", 0);
            last_poll = mono_ns();
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(50));
    }

    const int start_ramp = std::min(o.warm_conns, cap_target);
    open_range(start_ramp, cap_target);
    steady_start_ns = mono_ns();
    sample_state("steady_begin", steady_start_ns);

    const int pool_end = std::max(0, cap_target - std::max(0, o.silent_fixed));
    int cursor = 0;
    uint64_t next_sample_ns = steady_start_ns +
        static_cast<uint64_t>(o.sample_every_ms) * 1000000ULL;
    uint64_t next_poll_ns = steady_start_ns +
        static_cast<uint64_t>(o.stats_ms) * 1000000ULL;
    const uint64_t steady_end_ns =
        steady_start_ns + static_cast<uint64_t>(o.duration_s) * 1000000000ULL;
    std::vector<uint64_t> sample_rtts;

    while (mono_ns() < steady_end_ns && g_stop == 0) {
        const uint64_t now = mono_ns();
        if (now >= next_poll_ns) {
            poll_disconnects();
            sample_state("steady", steady_start_ns);
            next_poll_ns = now + static_cast<uint64_t>(o.stats_ms) * 1000000ULL;
        }
        if (now >= next_sample_ns) {
            int sent_this_round = 0;
            int scanned = 0;
            while (sent_this_round < o.sample_count &&
                   scanned < pool_end && pool_end > 0 && g_stop == 0) {
                const int ix = cursor % pool_end;
                cursor = (cursor + 1) % pool_end;
                ++scanned;
                const int fd = fds[static_cast<size_t>(ix)];
                if (fd < 0) continue;
                uint64_t rtt = 0;
                bool to = false;
                const size_t plen = static_cast<size_t>(o.payload);
                if (echo_once(fd, seqs[static_cast<size_t>(ix)]++, plen,
                              2000, &rtt, &to)) {
                    ++echo_ok;
                    sample_rtts.push_back(rtt);
                    ++sent_this_round;
                } else {
                    ++sample_err;
                    if (to) ++sample_timeouts;
                    ::close(fd);
                    fds[static_cast<size_t>(ix)] = -1;
                    if (alive > 0) --alive;
                    ++sent_this_round;
                }
            }
            next_sample_ns = now +
                static_cast<uint64_t>(o.sample_every_ms) * 1000000ULL;
            sample_state("sampled", steady_start_ns);
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(50));
    }
    const uint64_t t_end = mono_ns();
    sample_state("steady_end", steady_start_ns);

    for (int fd : fds) {
        if (fd >= 0) ::close(fd);
    }

    char body[2000];
    const int n = std::snprintf(
        body, sizeof(body),
        "\"t_start\":%" PRIu64 ",\"warm_done_ns\":%" PRIu64 ","
        "\"steady_start_ns\":%" PRIu64 ",\"t_end_ns\":%" PRIu64 ","
        "\"steady_duration_ns\":%" PRIu64 ",\"target\":%d,"
        "\"silent_fixed\":%d,\"alive_at_stop\":%zu,\"opened\":%" PRIu64 ","
        "\"open_fail\":%" PRIu64 ",\"unexpected_disconnects\":%" PRIu64 ","
        "\"unsolicited\":%" PRIu64 ",\"echo_ok\":%" PRIu64 ","
        "\"sample_err\":%" PRIu64 ",\"sample_timeouts\":%" PRIu64 ","
        "\"sample_echoes\":%zu,\"peak_client_smaps_rss_kb\":%" PRId64 ","
        "\"sample_rtt_p99_ns\":%" PRIu64 ",\"client_cpu_delta_ns\":%" PRIu64,
        t_start, warm_done_ns, steady_start_ns, t_end, t_end - steady_start_ns,
        cap_target, o.silent_fixed, alive, opened, open_fail.load(),
        unexpected_disc.load(), unsolicited.load(), echo_ok, sample_err,
        sample_timeouts, sample_rtts.size(), peak_rss_kb,
        static_cast<uint64_t>(percentile_ns(sample_rtts, 0.99)),
        static_cast<uint64_t>(cpu_ns() - cpu0));
    write_summary(o, std::string(body, static_cast<size_t>(n)));
    return 0;
}

std::string next_arg(int& i, int argc, char** argv) {
    if (i + 1 >= argc) return "";
    ++i;
    return argv[i];
}

}  // namespace

int main(int argc, char** argv) {
    client_opts o;
    for (int i = 1; i < argc; ++i) {
        const std::string a = argv[i];
        if (a == "--host") {
            o.host = next_arg(i, argc, argv);
        } else if (a == "--mode") {
            o.mode = next_arg(i, argc, argv);
        } else if (a == "--port") {
            const std::string p = next_arg(i, argc, argv);
            o.port = static_cast<uint16_t>(std::atoi(p.c_str()));
        } else if (a == "--conns") {
            o.conns = std::atoi(next_arg(i, argc, argv).c_str());
        } else if (a == "--warm-conns") {
            o.warm_conns = std::atoi(next_arg(i, argc, argv).c_str());
        } else if (a == "--target") {
            o.target = std::atoi(next_arg(i, argc, argv).c_str());
        } else if (a == "--silent-fixed") {
            o.silent_fixed = std::atoi(next_arg(i, argc, argv).c_str());
        } else if (a == "--payload") {
            o.payload = std::atoi(next_arg(i, argc, argv).c_str());
        } else if (a == "--warmup-ms") {
            o.warmup_ms = std::atoi(next_arg(i, argc, argv).c_str());
        } else if (a == "--duration-ms") {
            o.duration_ms = std::atoi(next_arg(i, argc, argv).c_str());
        } else if (a == "--duration-s") {
            o.duration_s = std::atoi(next_arg(i, argc, argv).c_str());
        } else if (a == "--warm-hold-s") {
            o.warm_hold_s = std::atoi(next_arg(i, argc, argv).c_str());
        } else if (a == "--connect-rate") {
            o.connect_rate = std::atoi(next_arg(i, argc, argv).c_str());
        } else if (a == "--sample-count") {
            o.sample_count = std::atoi(next_arg(i, argc, argv).c_str());
        } else if (a == "--sample-every-ms") {
            o.sample_every_ms = std::atoi(next_arg(i, argc, argv).c_str());
        } else if (a == "--stats-ms") {
            o.stats_ms = std::atoi(next_arg(i, argc, argv).c_str());
        } else if (a == "--sock-buf") {
            o.sock_buf = std::atoi(next_arg(i, argc, argv).c_str());
        } else if (a == "--timeout-ms") {
            o.timeout_ms = std::atoi(next_arg(i, argc, argv).c_str());
        } else if (a == "--rate") {
            const std::string r = next_arg(i, argc, argv);
            o.rate = std::strtoull(r.c_str(), nullptr, 10);
        } else if (a == "--max-rtt-samples") {
            o.max_rtt_samples = std::strtoull(next_arg(i, argc, argv).c_str(),
                                              nullptr, 10);
        } else if (a == "--multi-src") {
            o.multi_src = std::atoi(next_arg(i, argc, argv).c_str()) != 0;
        } else if (a == "--rtt-out") {
            o.rtt_out = next_arg(i, argc, argv);
        } else if (a == "--summary") {
            o.summary_out = next_arg(i, argc, argv);
        } else if (a == "--log") {
            o.log_out = next_arg(i, argc, argv);
        } else {
            std::fprintf(stderr, "unknown arg: %s\n", a.c_str());
            return 2;
        }
    }

    struct sigaction sa {};
    sa.sa_handler = on_signal;
    ::sigemptyset(&sa.sa_mask);
    ::sigaction(SIGTERM, &sa, nullptr);
    ::sigaction(SIGINT, &sa, nullptr);

    struct rlimit rl {};
    if (::getrlimit(RLIMIT_NOFILE, &rl) == 0 && rl.rlim_cur < rl.rlim_max) {
        rl.rlim_cur = rl.rlim_max;
        (void)::setrlimit(RLIMIT_NOFILE, &rl);
    }

    const uint64_t cpu0 = cpu_ns();
    if (o.mode == "hold") return run_hold(o, cpu0);
    return run_closed_or_open(o, cpu0);
}
