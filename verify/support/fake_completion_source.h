// verify/support/fake_completion_source.h -- scripted completion source F.
//
// A dependency-free, deterministic model of the narrow executor seam described
// in docs/specs/hybrid-io/design.md section 1. Nothing here includes a Linux
// header, opens a descriptor, or reads a wall clock: every observable change is
// driven by a script_step and the virtual clock advances only when a script
// step says so.
//
// What can be represented explicitly:
//   * SQ tail published but not consumed by the kernel (submit_batch followed
//     by a partial consume_sq),
//   * kernel wrote a CQE but the CQ has not been reaped (post_cqe without
//     reap),
//   * cancel CQE before or after the target CQE, including -EALREADY,
//     -ENOENT and 0 control results,
//   * notification coalescing, where eventfd_count != number of pending CQEs,
//   * reap bounded by count, bytes and virtual time,
//   * fd reuse with a new conn_id, and stale/duplicate/unknown token injection
//     that never dereferences an invalid connection object,
//   * lease and accounting invariants I3/I4/I6, plus two negative controls
//     (early lease return and double debit) that the detector must report.
//
// F script text format (minimum fields from acceptance.md section 2):
//   time_ms,owner,conn_id,token,event,res,flags,data,actions,ledger[,...]
// Optional trailing fields: fd,budget_count,budget_bytes,budget_time_ms,
// expect_ok,note. Fields may be omitted from the right. '#' starts a comment.
// token is '-' (last token), 'raw:<hex>' (user_data only), or
// epoch:slot:generation:conn_id:dir:sequence. data is '-', 'hex:<digits>',
// 'bytes:<count>' (deterministic pattern) or a literal ASCII string.
// actions is a ';'-separated ordered subsequence of the produced actions; a
// '!' prefix asserts absence. ledger is 'key=value;key=value' compared against
// the captured ledger_snapshot. parse_script() loads this format; callers may
// also build std::vector<script_step> directly.

#pragma once

#include <algorithm>
#include <array>
#include <cctype>
#include <cstddef>
#include <cstdint>
#include <cstdio>
#include <cstring>
#include <map>
#include <sstream>
#include <string>
#include <vector>

namespace fake_io {

// Model-only result labels; magnitudes follow Linux errno by convention so
// scripts read naturally, but no <cerrno> or syscall is involved.
enum class errc : int {
    ok = 0,
    enoent = -2,
    eintr = -4,
    eagain = -11,
    ealready = -16,
    einval = -22,
    epipe = -32,
    ecanceled = -125
};

enum class direction : uint8_t {
    rx = 0,
    tx = 1,
    cancel = 2,
    probe = 3
};

inline const char* name_of(direction d) noexcept {
    switch (d) {
        case direction::rx: return "rx";
        case direction::tx: return "tx";
        case direction::cancel: return "cancel";
        case direction::probe: return "probe";
    }
    return "?";
}

inline direction direction_of(const std::string& s) {
    if (s == "rx") return direction::rx;
    if (s == "tx") return direction::tx;
    if (s == "cancel") return direction::cancel;
    if (s == "probe") return direction::probe;
    return direction::rx;
}

// Script flags.
constexpr uint32_t kFlagNotify = 1u << 0;        // CQE carries an eventfd tick
constexpr uint32_t kFlagCloseRound = 1u << 1;    // permitted to cross a pause
constexpr uint32_t kFlagNoNewSubmit = 1u << 2;   // close guard assertion

constexpr uint32_t kMaxSlots = 64;
constexpr uint32_t kMaxGeneration = (1u << 28) - 1;

// user_data encodes (ring_epoch, slot, generation), never a conn pointer or
// a truncated conn_id. Full identity is verified against the ledger entry.
inline uint64_t encode_user_data(uint32_t epoch, uint32_t slot,
                                 uint32_t generation) noexcept {
    return (static_cast<uint64_t>(epoch & 0xFFFFu) << 48) |
           (static_cast<uint64_t>(slot & 0xFFFFFu) << 28) |
           (static_cast<uint64_t>(generation & 0xFFFFFFFu));
}

struct op_token {
    uint32_t ring_epoch = 0;
    uint32_t slot = 0;
    uint32_t generation = 0;
    uint64_t conn_id = 0;
    int fd = -1;
    uint32_t owner = 0;
    direction dir = direction::rx;
    uint64_t sequence = 0;
    uint64_t user_data = 0;

    bool is_empty() const noexcept {
        return ring_epoch == 0 && slot == 0 && generation == 0 &&
               conn_id == 0 && sequence == 0 && user_data == 0;
    }
};

// ---------------------------------------------------------------------------
// Failure reporting: readable messages, never exceptions.
// ---------------------------------------------------------------------------

class failure_log {
 public:
    void add(const std::string& message, int64_t time_ms, uint64_t conn_id) {
        std::ostringstream os;
        os << "[t=" << time_ms << ",conn=" << conn_id << "] " << message;
        messages_.push_back(os.str());
    }

    size_t count() const noexcept { return messages_.size(); }

    const std::vector<std::string>& messages() const noexcept {
        return messages_;
    }

    std::string joined(const char* sep = "\n") const {
        std::string out;
        for (size_t i = 0; i < messages_.size(); ++i) {
            if (i != 0) out += sep;
            out += messages_[i];
        }
        return out;
    }

    void truncate(size_t n) { messages_.resize(n); }

    void clear() noexcept { messages_.clear(); }

 private:
    std::vector<std::string> messages_;
};

// ---------------------------------------------------------------------------
// Connection, lease and operation records.
// ---------------------------------------------------------------------------

struct connection_state {
    uint64_t conn_id = 0;
    int fd = -1;
    uint32_t owner = 0;
    uint64_t rbuf_capacity = 64;
    uint64_t rbuf_readable = 0;
    uint64_t rbuf_reserved = 0;   // disjoint from rbuf_readable
    uint64_t wbuf_capacity = 128;
    uint64_t wbuf_readable = 0;
    uint64_t wbuf_leased = 0;     // prefix inside wbuf_readable
    uint64_t pending_bytes = 0;   // wbuf_readable <= pending_bytes
    uint64_t admitted_bytes = 0;  // admitted into wbuf, conservation domain
    uint64_t sent_bytes = 0;
    uint64_t discarded_bytes = 0;
    uint64_t received_bytes = 0;
    uint64_t frames_complete = 0;
    uint64_t sequence[4] = {0, 0, 0, 0};  // indexed by direction
    std::vector<uint8_t> tx_bytes;        // for frame-boundary counting
    size_t rx_slots = 0;
    size_t tx_slots = 0;
    size_t cancel_slots = 0;
    bool alive = true;
    bool paused = false;
    bool rx_eof = false;
    bool abort_requested = false;
    bool close_requested = false;
    bool close_round_done = false;
    bool fin_sent = false;
    int64_t close_budget = -1;         // -1 = not yet measured
    int64_t close_dealt = 0;
    int64_t close_queued_before = 0;
    size_t close_measurements = 0;
    uint64_t settled_target = 0;
    uint64_t settled_cancel = 0;
    uint64_t cancel_acks = 0;
    uint64_t callbacks = 0;
};

struct lease_record {
    bool active = false;
    uint64_t offset = 0;
    uint64_t offered = 0;
    uint64_t readable_snapshot = 0;
    uint64_t capacity_snapshot = 0;
    uint64_t reserved_snapshot = 0;
    uint64_t leased_snapshot = 0;
};

enum class op_state {
    prepared,
    published,
    inflight,
    cancel_pending,
    settled
};

enum class settle_kind {
    none,
    local_withdraw,
    target_finalized,
    cancel_finalized
};

struct operation_record {
    op_token token;
    lease_record lease;
    op_state state = op_state::prepared;
    settle_kind settled = settle_kind::none;
    int settle_count = 0;
    bool cancel_requested = false;
    bool retired = false;
    int res = 0;
    uint32_t flags = 0;
    int64_t ready_ms = 0;
    std::vector<uint8_t> data;
};

struct cqe {
    op_token token;
    int res = 0;
    uint32_t flags = 0;
    int64_t ready_ms = 0;
    std::vector<uint8_t> data;
};

struct settle_outcome {
    bool ok = false;
    std::string action;
};

// ---------------------------------------------------------------------------
// Seam result structures.
// ---------------------------------------------------------------------------

struct reap_budget {
    size_t max_cqes = 0;        // 0 = unlimited
    size_t max_bytes = 0;       // 0 = unlimited
    int64_t max_time_ms = -1;   // negative = unlimited
};

struct submit_result {
    size_t published = 0;
    size_t consumed = 0;
    bool ok = true;
};

struct reap_result {
    size_t settled = 0;
    size_t rejected = 0;
    size_t bytes = 0;
    std::vector<std::string> actions;
};

struct drain_result {
    size_t sq_unconsumed = 0;
    size_t cq_pending = 0;
    size_t inflight = 0;
    bool clean = false;
};

struct capabilities {
    bool single_shot_rx = true;
    bool single_shot_tx = true;
    bool eventfd = true;
    bool sq_poll = false;
    bool multishot = false;
    bool fixed_buffers = false;
    bool zero_copy = false;
};

struct probe_result {
    bool supported = true;
    bool register_ok = true;
    bool enter_ok = true;
    bool eventfd_ok = true;
    std::string reason;
};

// ---------------------------------------------------------------------------
// Ledger snapshot: expected values are specified as "key=value;...".
// ---------------------------------------------------------------------------

struct ledger_snapshot {
    int64_t time_ms = 0;
    uint32_t owner = 0;
    uint64_t conn_id = 0;
    int fd = -1;
    size_t pending_rx = 0;
    size_t pending_tx = 0;
    size_t pending_cancel = 0;
    size_t sq_unconsumed = 0;
    size_t cq_pending = 0;
    uint64_t eventfd_count = 0;
    uint64_t rbuf_readable = 0;
    uint64_t rbuf_reserved = 0;
    uint64_t wbuf_readable = 0;
    uint64_t wbuf_leased = 0;
    uint64_t pending_bytes = 0;
    uint64_t admitted_bytes = 0;
    uint64_t sent_bytes = 0;
    uint64_t discarded_bytes = 0;
    uint64_t frames_complete = 0;
    uint64_t settled_target = 0;
    uint64_t settled_cancel = 0;
    uint64_t cancel_acks = 0;
    uint64_t anomalies = 0;
    uint64_t double_debits = 0;
    uint64_t early_returns = 0;
    uint64_t rejected_tokens = 0;
    uint64_t rejections = 0;
    uint64_t callbacks = 0;
    int64_t close_budget = -1;
    int64_t close_dealt = 0;
    size_t close_measurements = 0;
    bool fin_allowed = false;

    bool field(const std::string& key, std::string* out) const {
        if (key == "time_ms") {
            *out = std::to_string(time_ms);
        } else if (key == "owner") {
            *out = std::to_string(owner);
        } else if (key == "conn_id") {
            *out = std::to_string(conn_id);
        } else if (key == "fd") {
            *out = std::to_string(fd);
        } else if (key == "pending_rx") {
            *out = std::to_string(pending_rx);
        } else if (key == "pending_tx") {
            *out = std::to_string(pending_tx);
        } else if (key == "pending_cancel") {
            *out = std::to_string(pending_cancel);
        } else if (key == "sq_unconsumed") {
            *out = std::to_string(sq_unconsumed);
        } else if (key == "cq_pending") {
            *out = std::to_string(cq_pending);
        } else if (key == "eventfd" || key == "eventfd_count") {
            *out = std::to_string(eventfd_count);
        } else if (key == "rbuf_readable") {
            *out = std::to_string(rbuf_readable);
        } else if (key == "rbuf_reserved") {
            *out = std::to_string(rbuf_reserved);
        } else if (key == "wbuf_readable") {
            *out = std::to_string(wbuf_readable);
        } else if (key == "wbuf_leased") {
            *out = std::to_string(wbuf_leased);
        } else if (key == "pending_bytes") {
            *out = std::to_string(pending_bytes);
        } else if (key == "admitted_bytes") {
            *out = std::to_string(admitted_bytes);
        } else if (key == "sent_bytes") {
            *out = std::to_string(sent_bytes);
        } else if (key == "discarded_bytes") {
            *out = std::to_string(discarded_bytes);
        } else if (key == "frames_complete") {
            *out = std::to_string(frames_complete);
        } else if (key == "settled_target") {
            *out = std::to_string(settled_target);
        } else if (key == "settled_cancel") {
            *out = std::to_string(settled_cancel);
        } else if (key == "cancel_acks") {
            *out = std::to_string(cancel_acks);
        } else if (key == "anomalies") {
            *out = std::to_string(anomalies);
        } else if (key == "double_debits") {
            *out = std::to_string(double_debits);
        } else if (key == "early_returns") {
            *out = std::to_string(early_returns);
        } else if (key == "rejected_tokens") {
            *out = std::to_string(rejected_tokens);
        } else if (key == "rejections") {
            *out = std::to_string(rejections);
        } else if (key == "callbacks") {
            *out = std::to_string(callbacks);
        } else if (key == "close_budget") {
            *out = std::to_string(close_budget);
        } else if (key == "remaining_budget") {
            *out = std::to_string(close_budget);
        } else if (key == "close_dealt") {
            *out = std::to_string(close_dealt);
        } else if (key == "close_measurements") {
            *out = std::to_string(close_measurements);
        } else if (key == "fin_allowed") {
            *out = fin_allowed ? "1" : "0";
        } else {
            return false;
        }
        return true;
    }

    // Returns an empty string on match, or readable per-key differences.
    std::string diff(const std::string& expected) const {
        std::string err;
        std::istringstream in(expected);
        std::string item;
        while (std::getline(in, item, ';')) {
            if (item.empty()) continue;
            const size_t eq = item.find('=');
            if (eq == std::string::npos) {
                err += "malformed ledger expectation '" + item + "'; ";
                continue;
            }
            const std::string key = item.substr(0, eq);
            const std::string want = item.substr(eq + 1);
            std::string got;
            if (!field(key, &got)) {
                err += "unknown ledger key '" + key + "'; ";
            } else if (got != want) {
                err += key + ": expected " + want + ", got " + got + "; ";
            }
        }
        return err;
    }
};

// ---------------------------------------------------------------------------
// Token ledger: bounded slot table with epoch, slot, generation and full
// identity. Validation never dereferences an invalid object.
// ---------------------------------------------------------------------------

inline bool same_identity(const op_token& a,
                         const op_token& b) noexcept {
    return a.ring_epoch == b.ring_epoch && a.slot == b.slot &&
           a.generation == b.generation &&
           a.conn_id == b.conn_id && a.dir == b.dir &&
           a.sequence == b.sequence;
}

class token_ledger {
 public:
    uint32_t epoch() const noexcept { return epoch_; }
    bool wrap_pending() const noexcept { return wrap_pending_; }

    op_token issue(uint32_t owner, uint64_t conn_id, int fd, direction dir,
                   uint64_t sequence) {
        op_token t;
        if (wrap_pending_) return t;
        for (uint32_t i = 0; i < kMaxSlots; ++i) {
            const uint32_t slot = (rr_ + i) % kMaxSlots;
            operation_record& rec = slots_[slot];
            if (!slot_free(rec)) continue;
            const uint32_t gen = generation_[slot];
            if (gen >= kMaxGeneration) {
                wrap_pending_ = true;
                return t;
            }
            generation_[slot] = gen + 1;
            rr_ = (slot + 1) % kMaxSlots;
            t.ring_epoch = epoch_;
            t.slot = slot;
            t.generation = gen + 1;
            t.conn_id = conn_id;
            t.fd = fd;
            t.owner = owner;
            t.dir = dir;
            t.sequence = sequence;
            t.user_data = encode_user_data(epoch_, slot, gen + 1);
            slots_[slot] = operation_record();
            slots_[slot].token = t;
            return t;
        }
        return t;
    }

    operation_record* find(uint64_t user_data) {
        if (user_data == 0) return nullptr;
        const uint32_t epoch = static_cast<uint32_t>(user_data >> 48);
        const uint32_t slot =
            static_cast<uint32_t>((user_data >> 28) & 0xFFFFFu);
        const uint32_t gen =
            static_cast<uint32_t>(user_data & 0xFFFFFFFu);
        if (epoch != epoch_ || slot >= kMaxSlots) return nullptr;
        operation_record& rec = slots_[slot];
        if (rec.token.user_data != user_data ||
            rec.token.generation != gen ||
            rec.token.ring_epoch != epoch) {
            return nullptr;
        }
        return &rec;
    }

    const operation_record* find(uint64_t user_data) const {
        return const_cast<token_ledger*>(this)->find(user_data);
    }

    // Full identity check required by I2: ring epoch, slot, generation, full
    // conn_id, direction, sequence, owner and fd snapshot. Returns an empty
    // string when the presented token is valid.
    std::string validate(const op_token& presented, uint32_t owner, int fd,
                         const connection_state* conn) const {
        const operation_record* rec = find(presented.user_data);
        if (rec == nullptr) {
            std::ostringstream os;
            os << "unknown or stale token (user_data=0x" << std::hex
               << presented.user_data << std::dec << ", epoch="
               << presented.ring_epoch << ", slot=" << presented.slot
               << ", gen=" << presented.generation << ")";
            return os.str();
        }
        const op_token& t = rec->token;
        if (presented.ring_epoch != t.ring_epoch ||
            presented.slot != t.slot ||
            presented.generation != t.generation) {
            return "token identity mismatch (epoch/slot/generation)";
        }
        if (presented.conn_id != t.conn_id) {
            return "conn_id mismatch: token belongs to " +
                   std::to_string(t.conn_id) + ", presented " +
                   std::to_string(presented.conn_id);
        }
        if (presented.dir != t.dir) {
            return std::string("direction mismatch: token is ") +
                   name_of(t.dir);
        }
        if (presented.sequence != t.sequence) {
            return "sequence mismatch: token sequence " +
                   std::to_string(t.sequence) + ", presented " +
                   std::to_string(presented.sequence);
        }
        if (presented.fd >= 0 && presented.fd != t.fd) {
            return "fd snapshot mismatch: token fd " + std::to_string(t.fd);
        }
        if (owner != 0 && owner != t.owner) {
            return "owner mismatch: token owner " + std::to_string(t.owner);
        }
        if (fd >= 0 && fd != t.fd) {
            return "fd reused: token fd " + std::to_string(t.fd) +
                   ", current fd " + std::to_string(fd);
        }
        if (rec->retired) return "retired token";
        if (rec->state == op_state::settled || rec->settle_count > 0) {
            return "duplicate or already-settled token";
        }
        if (conn == nullptr || !conn->alive ||
            conn->conn_id != t.conn_id || conn->fd != t.fd ||
            conn->owner != t.owner) {
            return "target connection retired or reused; no dereference";
        }
        return std::string();
    }

    void retire_conn(uint64_t conn_id) {
        for (uint32_t i = 0; i < kMaxSlots; ++i) {
            if (slots_[i].token.conn_id == conn_id &&
                slots_[i].token.user_data != 0) {
                slots_[i].retired = true;
            }
        }
    }

    bool rebuild_epoch() {
        if (!drained()) return false;
        ++epoch_;
        generation_.fill(1);
        for (uint32_t i = 0; i < kMaxSlots; ++i) {
            slots_[i] = operation_record();
        }
        wrap_pending_ = false;
        rr_ = 0;
        return true;
    }

    bool drained() const {
        for (uint32_t i = 0; i < kMaxSlots; ++i) {
            if (slots_[i].token.user_data != 0 &&
                slots_[i].state != op_state::settled) {
                return false;
            }
        }
        return true;
    }

    size_t count_active(uint64_t conn_id, direction dir) const {
        size_t n = 0;
        for (uint32_t i = 0; i < kMaxSlots; ++i) {
            const operation_record& rec = slots_[i];
            if (rec.token.conn_id == conn_id && rec.token.dir == dir &&
                rec.state != op_state::settled) {
                ++n;
            }
        }
        return n;
    }

    size_t inflight_count() const {
        size_t n = 0;
        for (uint32_t i = 0; i < kMaxSlots; ++i) {
            if (slots_[i].state == op_state::inflight ||
                slots_[i].state == op_state::cancel_pending) {
                ++n;
            }
        }
        return n;
    }

 private:
    static bool slot_free(const operation_record& rec) noexcept {
        return rec.token.user_data == 0 ||
               (rec.state == op_state::settled && !rec.retired);
    }

    uint32_t epoch_ = 1;
    uint32_t rr_ = 0;
    bool wrap_pending_ = false;
    std::array<uint32_t, kMaxSlots> generation_{};
    std::array<operation_record, kMaxSlots> slots_{};
};

// ---------------------------------------------------------------------------
// Counting complete wire frames in a committed byte prefix. Frame header is
// 8 bytes with a big-endian payload length at bytes 4..7 (spec section 3.1).
// ---------------------------------------------------------------------------

inline size_t count_complete_frames(const std::vector<uint8_t>& buf,
                                    size_t committed) {
    size_t off = 0;
    size_t frames = 0;
    while (off + 8 <= committed && off + 8 <= buf.size()) {
        const uint32_t len =
            (static_cast<uint32_t>(buf[off + 4]) << 24) |
            (static_cast<uint32_t>(buf[off + 5]) << 16) |
            (static_cast<uint32_t>(buf[off + 6]) << 8) |
            static_cast<uint32_t>(buf[off + 7]);
        const size_t total = 8u + static_cast<size_t>(len);
        if (off + total > committed || off + total > buf.size()) break;
        ++frames;
        off += total;
    }
    return frames;
}

inline std::vector<uint8_t> make_frame(uint32_t payload_len, uint8_t fill) {
    std::vector<uint8_t> f(8u + payload_len, fill);
    f[0] = 0x54;  // 'T'
    f[1] = 0x43;  // 'C'
    f[2] = 0x00;
    f[3] = 0x01;  // DATA
    f[4] = static_cast<uint8_t>(payload_len >> 24);
    f[5] = static_cast<uint8_t>(payload_len >> 16);
    f[6] = static_cast<uint8_t>(payload_len >> 8);
    f[7] = static_cast<uint8_t>(payload_len);
    return f;
}

inline std::string hex_of(const std::vector<uint8_t>& v) {
    static const char digits[] = "0123456789abcdef";
    std::string s = "hex:";
    for (size_t i = 0; i < v.size(); ++i) {
        s += digits[v[i] >> 4];
        s += digits[v[i] & 0x0Fu];
    }
    return s;
}

// ---------------------------------------------------------------------------
// fake_ring: deterministic model of prepare / batch submit / reap / cancel /
// probe / drain, plus the token ledger, leases and accounting detector.
// ---------------------------------------------------------------------------

class fake_ring {
 public:
    explicit fake_ring(failure_log* log = nullptr) : external_log_(log) {}

    failure_log& failures() noexcept {
        return external_log_ != nullptr ? *external_log_ : own_log_;
    }

    const failure_log& failures() const noexcept {
        return external_log_ != nullptr ? *external_log_ : own_log_;
    }

    int64_t now_ms() const noexcept { return now_ms_; }

    // The only clock in the model. Never wall-clock, never sleep.
    bool advance_to(int64_t ms) {
        if (ms < now_ms_) {
            fail("virtual clock moved backwards");
            return false;
        }
        now_ms_ = ms;
        return true;
    }

    uint32_t epoch() const noexcept { return ledger_.epoch(); }

    const std::string& last_rejection() const noexcept {
        return last_rejection_;
    }

    connection_state* find_conn(uint64_t conn_id) {
        std::map<uint64_t, connection_state>::iterator it =
            conns_.find(conn_id);
        if (it == conns_.end() || !it->second.alive) return nullptr;
        return &it->second;
    }

    const connection_state* find_conn(uint64_t conn_id) const {
        std::map<uint64_t, connection_state>::const_iterator it =
            conns_.find(conn_id);
        if (it == conns_.end() || !it->second.alive) return nullptr;
        return &it->second;
    }

    bool open_connection(uint64_t conn_id, int fd, uint32_t owner,
                         uint64_t rbuf_capacity, uint64_t wbuf_capacity) {
        if (conn_id == 0 || fd < 0 || rbuf_capacity == 0 ||
            wbuf_capacity == 0) {
            fail("open: invalid conn_id, fd or capacity");
            return false;
        }
        connection_state c;
        c.conn_id = conn_id;
        c.fd = fd;
        c.owner = owner;
        c.rbuf_capacity = rbuf_capacity;
        c.wbuf_capacity = wbuf_capacity;
        conns_[conn_id] = c;
        return true;
    }

    // I4 conservation: admitted = sent + discarded + wbuf_readable.
    bool admit_tx(uint64_t conn_id, uint64_t bytes,
                  const std::vector<uint8_t>& wire) {
        connection_state* c = find_conn(conn_id);
        if (c == nullptr) {
            reject("admit_tx: unknown connection");
            return false;
        }
        if (bytes == 0 || c->wbuf_readable + bytes > c->wbuf_capacity) {
            reject("admit_tx: empty or exceeds wbuf_capacity");
            return false;
        }
        c->wbuf_readable += bytes;
        c->pending_bytes = std::max(c->pending_bytes, c->wbuf_readable);
        c->admitted_bytes += bytes;
        if (!wire.empty()) c->tx_bytes = wire;
        if (!conservation_ok(*c)) {
            fail("I4: admit_tx broke conservation");
            return false;
        }
        return true;
    }

    bool admit_rx(uint64_t conn_id, uint64_t bytes) {
        connection_state* c = find_conn(conn_id);
        if (c == nullptr) {
            reject("admit_rx: unknown connection");
            return false;
        }
        if (c->rbuf_readable + bytes > c->rbuf_capacity) {
            reject("admit_rx: exceeds rbuf_capacity");
            return false;
        }
        c->rbuf_readable += bytes;
        return true;
    }

    // Seam: prepare one operation and reserve its lease.
    op_token prepare(uint32_t owner, uint64_t conn_id, int fd, direction dir,
                     uint64_t offered, uint64_t offset,
                     uint32_t flags = 0) {
        connection_state* c = find_conn(conn_id);
        if (c == nullptr) {
            reject("prepare: unknown or retired connection");
            return op_token();
        }
        if (c->owner != owner || c->fd != fd) {
            reject("prepare: owner or fd mismatch");
            return op_token();
        }
        if (offered == 0) {
            reject("I3: offered must be > 0");
            return op_token();
        }
        if (dir == direction::rx) {
            if (c->rx_eof || (c->paused &&
                              (flags & kFlagCloseRound) == 0)) {
                reject("I5: RX prepared after EOF or ordinary pause");
                return op_token();
            }
            if (c->rx_slots != 0) {
                reject("I1: duplicate RX slot on one connection");
                return op_token();
            }
            if (offset < c->rbuf_readable ||
                offset + offered > c->rbuf_capacity ||
                offset < c->rbuf_readable + c->rbuf_reserved) {
                reject("I3: RX reserved region overlaps readable or capacity");
                return op_token();
            }
        } else if (dir == direction::tx) {
            if (c->tx_slots != 0) {
                reject("I1: duplicate TX slot on one connection");
                return op_token();
            }
            if (offset + offered > c->wbuf_readable) {
                reject("I3: TX lease outside wbuf.readable");
                return op_token();
            }
        } else {
            reject("prepare: data direction must be rx or tx");
            return op_token();
        }

        const uint64_t seq = ++c->sequence[static_cast<size_t>(dir)];
        op_token t = ledger_.issue(owner, conn_id, fd, dir, seq);
        if (t.user_data == 0) {
            reject("prepare: slot table full or generation wrap pending");
            return op_token();
        }
        operation_record* rec = ledger_.find(t.user_data);
        rec->lease.active = true;
        rec->lease.offset = offset;
        rec->lease.offered = offered;
        rec->lease.readable_snapshot = dir == direction::rx
            ? c->rbuf_readable : c->wbuf_readable;
        rec->lease.capacity_snapshot = dir == direction::rx
            ? c->rbuf_capacity : c->wbuf_capacity;
        rec->lease.reserved_snapshot = c->rbuf_reserved;
        rec->lease.leased_snapshot = c->wbuf_leased;
        if (dir == direction::rx) {
            c->rbuf_reserved += offered;
            ++c->rx_slots;
        } else {
            c->wbuf_leased += offered;
            ++c->tx_slots;
        }
        sq_pending_.push_back(t.user_data);
        return t;
    }

    // Seam: publish the SQ tail; consumption by the kernel is unproven.
    submit_result submit_batch() {
        submit_result r;
        for (size_t i = 0; i < sq_pending_.size(); ++i) {
            operation_record* rec = ledger_.find(sq_pending_[i]);
            if (rec == nullptr) continue;
            rec->state = op_state::published;
            sq_published_.push_back(sq_pending_[i]);
            ++r.published;
        }
        sq_pending_.clear();
        return r;
    }

    // Kernel consumes a prefix of published SQEs. The remainder stays in the
    // "SQ published but not consumed" state.
    size_t consume_sq(size_t max_sqes) {
        const size_t n = std::min(max_sqes, sq_published_.size());
        for (size_t i = 0; i < n; ++i) {
            operation_record* rec = ledger_.find(sq_published_[i]);
            if (rec == nullptr) continue;
            rec->state = rec->token.dir == direction::cancel
                ? op_state::cancel_pending : op_state::inflight;
        }
        sq_published_.erase(sq_published_.begin(),
                            sq_published_.begin() +
                                static_cast<std::ptrdiff_t>(n));
        return n;
    }

    // Kernel wrote a CQE into CQ. The CQ is not reaped until reap().
    bool post_cqe(const op_token& token, int res, uint32_t flags = 0,
                  const std::vector<uint8_t>& data =
                      std::vector<uint8_t>()) {
        op_token t = token;
        const operation_record* rec = ledger_.find(t.user_data);
        if (rec == nullptr) {
            fail("post_cqe: unknown token");
            return false;
        }
        if (t.conn_id == 0) t = rec->token;
        if (rec->state != op_state::inflight &&
            rec->state != op_state::cancel_pending) {
            fail("post_cqe: CQE for unconsumed or settled SQE");
            return false;
        }
        cqe q;
        q.token = t;
        q.res = res;
        q.flags = flags;
        q.ready_ms = now_ms_;
        q.data = data;
        cq_pending_.push_back(q);
        if ((flags & kFlagNotify) != 0) ++eventfd_count_;
        return true;
    }

    // Seam: reap bounded by count, bytes and virtual time.
    reap_result reap(const reap_budget& budget) {
        reap_result r;
        int64_t first_ms = -1;
        while (!cq_pending_.empty()) {
            const cqe& front = cq_pending_.front();
            if (front.ready_ms > now_ms_) break;
            if (budget.max_cqes != 0 && r.settled + r.rejected >=
                budget.max_cqes) {
                break;
            }
            if (budget.max_bytes != 0 &&
                r.bytes + front.data.size() > budget.max_bytes) {
                break;
            }
            if (budget.max_time_ms >= 0 && first_ms >= 0 &&
                front.ready_ms - first_ms > budget.max_time_ms) {
                break;
            }
            if (first_ms < 0) first_ms = front.ready_ms;
            const cqe q = front;
            cq_pending_.erase(cq_pending_.begin());
            r.bytes += q.data.size();
            settle_outcome out = settle_cqe(q);
            r.actions.push_back(out.action);
            if (out.ok) {
                ++r.settled;
            } else {
                ++r.rejected;
            }
        }
        return r;
    }

    // Seam: issue a control cancellation for an inflight target token.
    op_token request_cancel(const op_token& target) {
        operation_record* t = ledger_.find(target.user_data);
        if (t == nullptr || t->state != op_state::inflight ||
            t->token.dir == direction::cancel) {
            reject("request_cancel: target is not an inflight data request");
            return op_token();
        }
        connection_state* c = find_conn(t->token.conn_id);
        if (c == nullptr) {
            reject("request_cancel: target connection retired");
            return op_token();
        }
        t->cancel_requested = true;
        const uint64_t seq = ++c->sequence[static_cast<size_t>(
            direction::cancel)];
        op_token ct = ledger_.issue(t->token.owner, t->token.conn_id,
                                    t->token.fd, direction::cancel, seq);
        if (ct.user_data == 0) {
            reject("request_cancel: slot table full or epoch wrap pending");
            return op_token();
        }
        ledger_.find(ct.user_data)->state = op_state::prepared;
        sq_pending_.push_back(ct.user_data);
        ++c->cancel_slots;
        return ct;
    }

    // Seam: capability probe. Features excluded in design section 5 are denied.
    probe_result probe(const capabilities& want) const {
        probe_result r;
        if (!want.single_shot_rx || !want.single_shot_tx || !want.eventfd) {
            r.supported = false;
            r.reason = "required single-shot or eventfd capability missing";
        } else if (want.sq_poll) {
            r.supported = false;
            r.reason = "SQPOLL excluded in first version";
        } else if (want.multishot) {
            r.supported = false;
            r.reason = "multishot excluded in first version";
        } else if (want.fixed_buffers) {
            r.supported = false;
            r.reason = "fixed buffers excluded in first version";
        } else if (want.zero_copy) {
            r.supported = false;
            r.reason = "zero copy excluded in first version";
        }
        r.register_ok = r.supported;
        r.enter_ok = r.supported;
        r.eventfd_ok = r.supported && want.eventfd;
        return r;
    }

    // Seam: notification coalescing. count is written by the script, so the
    // eventfd count can differ from the number of CQEs (including 0 CQEs).
    void notify(uint64_t count) { eventfd_count_ += count; }

    uint64_t read_eventfd() {
        const uint64_t v = eventfd_count_;
        eventfd_count_ = 0;
        return v;
    }

    // Seam: drain consumes the whole SQ and reaps the whole CQ.
    drain_result drain() {
        consume_sq(sq_published_.size());
        reap(reap_budget());
        drain_result r;
        r.sq_unconsumed = sq_published_.size() + sq_pending_.size();
        r.cq_pending = cq_pending_.size();
        r.inflight = ledger_.inflight_count();
        r.clean = r.sq_unconsumed == 0 && r.cq_pending == 0 &&
                  r.inflight == 0 && ledger_.drained();
        if (r.clean) ledger_.rebuild_epoch();
        return r;
    }

    bool withdraw_unpublished(const op_token& token) {
        operation_record* rec = ledger_.find(token.user_data);
        if (rec == nullptr || (rec->state != op_state::prepared &&
                               rec->state != op_state::published)) {
            reject("withdraw_unpublished: token not unpublished");
            return false;
        }
        connection_state* c = find_conn(rec->token.conn_id);
        if (c != nullptr) release_lease(*c, *rec);
        erase_from_sq(token.user_data);
        rec->state = op_state::settled;
        rec->settled = settle_kind::local_withdraw;
        ++rec->settle_count;
        return true;
    }

    bool request_close(uint64_t conn_id, int64_t snapshot_bytes) {
        connection_state* c = find_conn(conn_id);
        if (c == nullptr) {
            fail("close: unknown connection");
            return false;
        }
        if (c->close_measurements == 0) {
            c->close_budget = snapshot_bytes;
            c->close_queued_before = snapshot_bytes;
            c->close_dealt = 0;
            c->close_measurements = 1;
        }
        // Repeated close is merged: the budget is never re-measured.
        c->close_requested = true;
        return true;
    }

    // C1 close read round: dealt = queued_before + newly_committed -
    // queued_after, subtracted only when served > 0 and saturated at zero.
    // New bytes in this round never create a new budget.
    bool apply_close_round(uint64_t conn_id, uint64_t newly_committed,
                           uint64_t served) {
        connection_state* c = find_conn(conn_id);
        if (c == nullptr || c->close_measurements == 0) {
            fail("close_round: no close snapshot");
            return false;
        }
        if (c->rbuf_readable + newly_committed > c->rbuf_capacity) {
            fail("close_round: exceeds rbuf_capacity");
            return false;
        }
        c->rbuf_readable += newly_committed;
        const uint64_t before = c->rbuf_readable;
        const uint64_t done = std::min(served, c->rbuf_readable);
        c->rbuf_readable -= done;
        const int64_t dealt = static_cast<int64_t>(
            static_cast<uint64_t>(c->close_queued_before) + newly_committed -
            c->rbuf_readable);
        if (done > 0) {
            c->close_dealt = dealt;
            c->close_budget = std::max<int64_t>(0, c->close_budget - dealt);
            c->close_round_done = true;
        }
        if (before < c->rbuf_readable) {
            fail("close_round: rbuf grew");
            return false;
        }
        return true;
    }

    bool pause(uint64_t conn_id) {
        connection_state* c = find_conn(conn_id);
        if (c == nullptr) {
            fail("pause: unknown connection");
            return false;
        }
        c->paused = true;
        return true;
    }

    bool abort(uint64_t conn_id) {
        connection_state* c = find_conn(conn_id);
        if (c == nullptr) {
            fail("abort: unknown connection");
            return false;
        }
        c->abort_requested = true;
        return true;
    }

    // Settle positive bytes first, then discard the rest of wbuf once.
    bool discard_remaining(uint64_t conn_id, uint64_t want) {
        connection_state* c = find_conn(conn_id);
        if (c == nullptr) {
            fail("discard: unknown connection");
            return false;
        }
        if (c->wbuf_leased != 0 || c->tx_slots != 0) {
            fail("I6: discard attempted while a TX lease is still active");
            return false;
        }
        const uint64_t n = std::min(want, c->wbuf_readable);
        c->wbuf_readable -= n;
        c->pending_bytes -= n;
        c->discarded_bytes += n;
        ++c->callbacks;
        if (!conservation_ok(*c)) {
            fail("I4: discard broke conservation");
            return false;
        }
        return true;
    }

    bool fin_allowed(uint64_t conn_id) const {
        const connection_state* c = find_conn(conn_id);
        if (c == nullptr || !c->close_requested || c->fin_sent) return false;
        if (c->rx_slots != 0 || c->tx_slots != 0 ||
            c->wbuf_readable != 0 || c->wbuf_leased != 0 ||
            c->pending_bytes != 0) {
            return false;
        }
        return true;
    }

    bool try_fin(uint64_t conn_id) {
        connection_state* c = find_conn(conn_id);
        if (c == nullptr) {
            fail("fin: unknown connection");
            return false;
        }
        if (!fin_allowed(conn_id)) return false;
        c->fin_sent = true;
        return true;
    }

    // FD reuse: retire the old conn_id and open a new one on the same integer
    // fd. Old tokens remain in the ledger as retired and cannot touch it.
    bool reuse_fd(uint64_t old_conn_id, uint64_t new_conn_id, int fd,
                  uint32_t owner) {
        const connection_state* old = find_conn(old_conn_id);
        if (old == nullptr || new_conn_id == old_conn_id) {
            fail("reuse_fd: invalid old or new conn_id");
            return false;
        }
        ledger_.retire_conn(old_conn_id);
        connection_state& c = conns_[old_conn_id];
        const uint64_t rb = c.rbuf_capacity;
        const uint64_t wb = c.wbuf_capacity;
        c.alive = false;
        return open_connection(new_conn_id, fd, owner, rb, wb);
    }

    // Negative control hook: simulate an executor returning the lease before
    // the kernel CQE is reaped. The detector reports it at settlement time.
    bool inject_early_lease_return(const op_token& token) {
        operation_record* rec = ledger_.find(token.user_data);
        if (rec == nullptr || !rec->lease.active) {
            fail("inject_early_lease_return: no active lease");
            return false;
        }
        connection_state* c = find_conn(rec->token.conn_id);
        if (c == nullptr) {
            fail("inject_early_lease_return: unknown connection");
            return false;
        }
        rec->lease.active = false;
        if (rec->token.dir == direction::rx) {
            c->rbuf_reserved -= std::min(c->rbuf_reserved,
                                         rec->lease.offered);
        } else {
            c->wbuf_leased -= std::min(c->wbuf_leased, rec->lease.offered);
        }
        return true;
    }

    // Negative control hook: deliberately settle one CQE twice. The detector
    // must report DOUBLE DEBIT on the second settlement.
    bool inject_double_debit(const op_token& token, int res) {
        cqe q;
        q.token = token;
        q.res = res;
        q.ready_ms = now_ms_;
        const operation_record* rec = ledger_.find(token.user_data);
        if (rec == nullptr) {
            fail("inject_double_debit: unknown token");
            return false;
        }
        q.token = rec->token;
        settle_cqe(q);
        settle_outcome second = settle_cqe(q);
        return !second.ok;  // detector must reject the second debit
    }

    // Direct settlement injection for stale/duplicate/unknown token tests.
    settle_outcome inject_cqe(const op_token& token, int res,
                              uint32_t flags = 0,
                              const std::vector<uint8_t>& data =
                                  std::vector<uint8_t>()) {
        cqe q;
        q.token = token;
        q.res = res;
        q.flags = flags;
        q.ready_ms = now_ms_;
        q.data = data;
        return settle_cqe(q);
    }

    settle_outcome settle_cqe(const cqe& q) {
        settle_outcome out;
        operation_record* rec = ledger_.find(q.token.user_data);
        if (rec != nullptr && rec->settle_count > 0 &&
            !rec->retired && same_identity(q.token, rec->token)) {
            ++anomalies_;
            ++double_debits_;
            fail("DOUBLE DEBIT: token " + std::to_string(q.token.user_data) +
                 " already settled " + std::to_string(rec->settle_count) +
                 " time(s)");
            out.action = "detect_double_debit";
            return out;
        }
        connection_state* c = find_conn(q.token.conn_id);
        const std::string why = ledger_.validate(q.token, q.token.owner,
                                                 q.token.fd, c);
        if (!why.empty()) {
            ++anomalies_;
            ++rejected_tokens_;
            last_rejection_ = why;
            fail("REJECTED CQE: " + why);
            out.action = "reject_stale_token";
            return out;
        }
        if (rec->state != op_state::inflight &&
            rec->state != op_state::cancel_pending) {
            ++anomalies_;
            fail("I6: CQE settled before SQE was consumed");
            out.action = "reject_unconsumed";
            return out;
        }
        if (rec->token.dir == direction::cancel) {
            settle_cancel(*rec, q);
            out.ok = true;
            out.action = "settle_cancel(res=" + std::to_string(q.res) + ")";
            return out;
        }
        const std::string lease_error = check_lease(*rec, q);
        if (!lease_error.empty()) {
            ++anomalies_;
            if (lease_error.find("EARLY LEASE RETURN") !=
                std::string::npos) {
                ++early_returns_;
                out.action = "detect_early_lease_return";
            } else {
                out.action = "detect_lease_violation";
            }
            fail(lease_error);
            return out;
        }
        settle_target(*rec, q);
        out.ok = true;
        out.action = rec->token.dir == direction::rx
            ? "settle_rx(" : "settle_tx(";
        out.action += q.res >= 0 ? "+" : "";
        out.action += std::to_string(q.res);
        if (rec->cancel_requested) out.action += ",cancel_race";
        out.action += ")";
        return out;
    }

    ledger_snapshot snapshot(uint64_t conn_id) const {
        ledger_snapshot s;
        s.time_ms = now_ms_;
        s.sq_unconsumed = sq_published_.size() + sq_pending_.size();
        s.cq_pending = cq_pending_.size();
        s.eventfd_count = eventfd_count_;
        s.anomalies = anomalies_;
        s.double_debits = double_debits_;
        s.early_returns = early_returns_;
        s.rejected_tokens = rejected_tokens_;
        s.rejections = rejections_;
        s.pending_cancel = ledger_.count_active(conn_id, direction::cancel);
        s.fin_allowed = fin_allowed(conn_id);
        const connection_state* c = find_conn(conn_id);
        if (c != nullptr) {
            s.owner = c->owner;
            s.conn_id = c->conn_id;
            s.fd = c->fd;
            s.pending_rx = ledger_.count_active(conn_id, direction::rx);
            s.pending_tx = ledger_.count_active(conn_id, direction::tx);
            s.rbuf_readable = c->rbuf_readable;
            s.rbuf_reserved = c->rbuf_reserved;
            s.wbuf_readable = c->wbuf_readable;
            s.wbuf_leased = c->wbuf_leased;
            s.pending_bytes = c->pending_bytes;
            s.admitted_bytes = c->admitted_bytes;
            s.sent_bytes = c->sent_bytes;
            s.discarded_bytes = c->discarded_bytes;
            s.frames_complete = c->frames_complete;
            s.settled_target = c->settled_target;
            s.settled_cancel = c->settled_cancel;
            s.cancel_acks = c->cancel_acks;
            s.callbacks = c->callbacks;
            s.close_budget = c->close_budget;
            s.close_dealt = c->close_dealt;
            s.close_measurements = c->close_measurements;
        }
        return s;
    }

 private:
    // A guard refusal is a correct rejection of an illegal request, not an
    // accounting anomaly. Detector findings use fail() instead.
    void reject(const std::string& msg) {
        (void)msg;
        ++rejections_;
    }

    void fail(const std::string& msg) {
        ++anomalies_;
        failures().add(msg, now_ms_, last_conn_id_);
    }

    static bool conservation_ok(const connection_state& c) noexcept {
        if (c.pending_bytes < c.wbuf_readable) return false;
        if (c.wbuf_leased > c.wbuf_readable) return false;
        return c.admitted_bytes ==
               c.sent_bytes + c.discarded_bytes + c.wbuf_readable;
    }

    void erase_from_sq(uint64_t user_data) {
        sq_pending_.erase(std::remove(sq_pending_.begin(), sq_pending_.end(),
                                      user_data), sq_pending_.end());
        sq_published_.erase(std::remove(sq_published_.begin(),
                                        sq_published_.end(), user_data),
                            sq_published_.end());
    }

    void release_lease(connection_state& c, operation_record& rec) {
        if (!rec.lease.active) return;
        if (rec.token.dir == direction::rx) {
            c.rbuf_reserved -= std::min(c.rbuf_reserved, rec.lease.offered);
            if (c.rx_slots > 0) --c.rx_slots;
        } else if (rec.token.dir == direction::tx) {
            c.wbuf_leased -= std::min(c.wbuf_leased, rec.lease.offered);
            --c.tx_slots;
        }
        rec.lease.active = false;
    }

    std::string check_lease(const operation_record& rec,
                            const cqe& q) const {
        const connection_state* c = find_conn(rec.token.conn_id);
        const lease_record& l = rec.lease;
        if (!l.active || c == nullptr) {
            return std::string("EARLY LEASE RETURN: lease for ") +
                   name_of(rec.token.dir) +
                   " token " + std::to_string(rec.token.user_data) +
                   " was released before the kernel CQE was reaped";
        }
        if (l.offered == 0) {
            return std::string("I3: offered is 0 for ") +
                   name_of(rec.token.dir);
        }
        if (q.res > 0 && static_cast<uint64_t>(q.res) > l.offered) {
            return "I3: positive completion " + std::to_string(q.res) +
                   " exceeds offered " + std::to_string(l.offered);
        }
        if (rec.token.dir == direction::rx) {
            if (l.offset < l.readable_snapshot ||
                c->rbuf_reserved < l.offered ||
                l.offset + l.offered > l.capacity_snapshot) {
                return "I3: RX reserved region overlaps readable or lease "
                       "was returned early";
            }
        } else {
            if (l.offset + l.offered > l.readable_snapshot ||
                c->wbuf_leased < l.offered ||
                l.offset + l.offered > l.capacity_snapshot) {
                return "I3: TX lease outside wbuf.readable or returned "
                       "early";
            }
        }
        return std::string();
    }

    void settle_cancel(operation_record& rec, const cqe& q) {
        // A cancellation CQE settles only the control ledger, never the
        // target: -EALREADY and -ENOENT are control facts, not target bytes.
        rec.state = op_state::settled;
        rec.settled = settle_kind::cancel_finalized;
        ++rec.settle_count;
        rec.res = q.res;
        ++settled_cancel_;
        ++cancel_acks_;
        last_conn_id_ = rec.token.conn_id;
        connection_state* c = find_conn(rec.token.conn_id);
        if (c != nullptr) {
            ++c->settled_cancel;
            ++c->cancel_acks;
        }
        if (c != nullptr && c->cancel_slots > 0) --c->cancel_slots;
        if ((q.flags & kFlagNotify) != 0) ++eventfd_count_;
    }

    void settle_target(operation_record& rec, const cqe& q) {
        last_conn_id_ = rec.token.conn_id;
        connection_state* c = find_conn(rec.token.conn_id);
        const uint64_t n = q.res > 0 ? static_cast<uint64_t>(q.res) : 0u;
        const uint64_t offered = rec.lease.offered;
        rec.res = q.res;
        rec.state = op_state::settled;
        rec.settled = settle_kind::target_finalized;
        ++rec.settle_count;
        ++settled_target_;
        if (c != nullptr) ++c->settled_target;
        rec.lease.active = false;
        if (c == nullptr) return;
        if (rec.token.dir == direction::rx) {
            c->rbuf_reserved -= std::min(c->rbuf_reserved, offered);
            c->rbuf_readable += n;
            c->received_bytes += n;
            if (c->rx_slots > 0) --c->rx_slots;
            if (q.res == 0) c->rx_eof = true;
        } else {
            c->wbuf_leased -= std::min(c->wbuf_leased, offered);
            if (c->wbuf_readable < n) {
                fail("I4: positive TX completion exceeds wbuf.readable");
            } else {
                c->wbuf_readable -= n;
            }
            c->pending_bytes -= std::min(c->pending_bytes, n);
            c->sent_bytes += n;
            if (c->tx_slots > 0) --c->tx_slots;
            c->frames_complete =
                count_complete_frames(c->tx_bytes, c->sent_bytes);
            if (!conservation_ok(*c)) {
                fail("I4: TX settlement broke byte conservation");
            }
        }
        if ((q.flags & kFlagNotify) != 0) ++eventfd_count_;
    }

    failure_log own_log_;
    failure_log* external_log_;
    int64_t now_ms_ = 0;
    uint64_t last_conn_id_ = 0;
    token_ledger ledger_;
    std::map<uint64_t, connection_state> conns_;
    std::vector<uint64_t> sq_pending_;
    std::vector<uint64_t> sq_published_;
    std::vector<cqe> cq_pending_;
    uint64_t eventfd_count_ = 0;
    uint64_t settled_target_ = 0;
    uint64_t settled_cancel_ = 0;
    uint64_t cancel_acks_ = 0;
    uint64_t anomalies_ = 0;
    uint64_t double_debits_ = 0;
    uint64_t early_returns_ = 0;
    uint64_t rejected_tokens_ = 0;
    uint64_t rejections_ = 0;
    std::string last_rejection_;
};

// Narrow completion interface alias used by the executor seam.
using completion_source = fake_ring;

// ---------------------------------------------------------------------------
// script_step and the script loader / runner.
// ---------------------------------------------------------------------------

enum class step_event {
    noop,
    check,
    open_conn,
    admit_rx,
    admit_tx,
    pause,
    abort,
    prepare_rx,
    prepare_tx,
    submit_batch,
    consume_sq,
    post_cqe,
    reap,
    request_cancel,
    notify,
    read_eventfd,
    probe,
    drain,
    close_conn,
    close_round,
    reuse_fd,
    withdraw_unpublished,
    discard_remaining,
    inject_stale_token,
    early_lease_return,
    double_debit,
    fin
};

inline const char* name_of(step_event e) noexcept {
    switch (e) {
        case step_event::noop: return "noop";
        case step_event::check: return "check";
        case step_event::open_conn: return "open_conn";
        case step_event::admit_rx: return "admit_rx";
        case step_event::admit_tx: return "admit_tx";
        case step_event::pause: return "pause";
        case step_event::abort: return "abort";
        case step_event::prepare_rx: return "prepare_rx";
        case step_event::prepare_tx: return "prepare_tx";
        case step_event::submit_batch: return "submit_batch";
        case step_event::consume_sq: return "consume_sq";
        case step_event::post_cqe: return "post_cqe";
        case step_event::reap: return "reap";
        case step_event::request_cancel: return "request_cancel";
        case step_event::notify: return "notify";
        case step_event::read_eventfd: return "read_eventfd";
        case step_event::probe: return "probe";
        case step_event::drain: return "drain";
        case step_event::close_conn: return "close_conn";
        case step_event::close_round: return "close_round";
        case step_event::reuse_fd: return "reuse_fd";
        case step_event::withdraw_unpublished: return "withdraw";
        case step_event::discard_remaining: return "discard";
        case step_event::inject_stale_token: return "inject_stale_token";
        case step_event::early_lease_return: return "early_lease_return";
        case step_event::double_debit: return "double_debit";
        case step_event::fin: return "fin";
    }
    return "?";
}

inline step_event event_of(const std::string& s) {
    if (s == "check") return step_event::check;
    if (s == "open_conn") return step_event::open_conn;
    if (s == "admit_rx") return step_event::admit_rx;
    if (s == "admit_tx") return step_event::admit_tx;
    if (s == "pause") return step_event::pause;
    if (s == "abort") return step_event::abort;
    if (s == "prepare_rx") return step_event::prepare_rx;
    if (s == "prepare_tx") return step_event::prepare_tx;
    if (s == "submit_batch") return step_event::submit_batch;
    if (s == "consume_sq") return step_event::consume_sq;
    if (s == "post_cqe") return step_event::post_cqe;
    if (s == "reap") return step_event::reap;
    if (s == "request_cancel") return step_event::request_cancel;
    if (s == "notify") return step_event::notify;
    if (s == "read_eventfd") return step_event::read_eventfd;
    if (s == "probe") return step_event::probe;
    if (s == "drain") return step_event::drain;
    if (s == "close_conn") return step_event::close_conn;
    if (s == "close_round") return step_event::close_round;
    if (s == "reuse_fd") return step_event::reuse_fd;
    if (s == "withdraw") return step_event::withdraw_unpublished;
    if (s == "discard") return step_event::discard_remaining;
    if (s == "inject_stale_token") return step_event::inject_stale_token;
    if (s == "early_lease_return") return step_event::early_lease_return;
    if (s == "double_debit") return step_event::double_debit;
    if (s == "fin") return step_event::fin;
    return step_event::noop;
}

struct script_step {
    int64_t virtual_time_ms = 0;   // virtual time
    uint32_t owner = 0;            // owner
    uint64_t conn_id = 0;          // conn_id
    op_token token;                // token
    step_event event = step_event::noop;
    int res = 0;                   // res
    uint32_t flags = 0;            // flags
    std::vector<uint8_t> data;     // data bytes
    std::string expected_actions;  // expected actions
    std::string expected_ledger;   // expected ledger snapshot
    int fd = -1;                   // fd snapshot (also new fd for reuse_fd)
    uint64_t new_conn_id = 0;      // new conn_id for reuse_fd
    size_t budget_count = 0;       // reap count budget
    size_t budget_bytes = 0;       // reap byte budget
    int64_t budget_time_ms = -1;   // reap virtual-time budget
    bool expect_ok = true;         // whether the step must succeed
    std::string note;              // readable label
};

inline std::vector<std::string> split_fields(const std::string& line,
                                             char sep) {
    std::vector<std::string> out;
    std::string cur;
    for (size_t i = 0; i < line.size(); ++i) {
        if (line[i] == sep) {
            out.push_back(cur);
            cur.clear();
        } else {
            cur += line[i];
        }
    }
    out.push_back(cur);
    return out;
}

inline std::vector<uint8_t> parse_data(const std::string& s) {
    std::vector<uint8_t> out;
    if (s.empty() || s == "-") return out;
    if (s.compare(0, 4, "hex:") == 0) {
        const std::string h = s.substr(4);
        for (size_t i = 0; i + 1 < h.size(); i += 2) {
            const unsigned hi = static_cast<unsigned>(
                std::isxdigit(static_cast<unsigned char>(h[i]))
                    ? (h[i] <= '9' ? h[i] - '0' :
                       (h[i] <= 'F' ? h[i] - 'A' + 10 : h[i] - 'a' + 10))
                    : 0);
            const unsigned lo = static_cast<unsigned>(
                i + 2 < h.size() &&
                std::isxdigit(static_cast<unsigned char>(h[i + 1]))
                    ? (h[i + 1] <= '9' ? h[i + 1] - '0' :
                       (h[i + 1] <= 'F' ? h[i + 1] - 'A' + 10 :
                        h[i + 1] - 'a' + 10))
                    : 0);
            out.push_back(static_cast<uint8_t>((hi << 4) | lo));
        }
        return out;
    }
    if (s.compare(0, 6, "bytes:") == 0) {
        const size_t n = static_cast<size_t>(std::stoull(s.substr(6)));
        for (size_t i = 0; i < n; ++i) {
            out.push_back(static_cast<uint8_t>((i * 37u + 11u) & 0xFFu));
        }
        return out;
    }
    for (size_t i = 0; i < s.size(); ++i) {
        out.push_back(static_cast<uint8_t>(s[i]));
    }
    return out;
}

inline op_token parse_token(const std::string& s) {
    op_token t;
    if (s.empty() || s == "-") return t;
    if (s.compare(0, 4, "raw:") == 0) {
        t.user_data = std::stoull(s.substr(4), nullptr, 16);
        return t;
    }
    const std::vector<std::string> f = split_fields(s, ':');
    if (f.size() != 6) return t;
    t.ring_epoch = static_cast<uint32_t>(std::stoul(f[0]));
    t.slot = static_cast<uint32_t>(std::stoul(f[1]));
    t.generation = static_cast<uint32_t>(std::stoul(f[2]));
    t.conn_id = std::stoull(f[3]);
    t.dir = direction_of(f[4]);
    t.sequence = std::stoull(f[5]);
    t.user_data = encode_user_data(t.ring_epoch, t.slot, t.generation);
    return t;
}

inline std::string token_text(const op_token& t) {
    if (t.is_empty()) return "-";
    std::ostringstream os;
    os << t.ring_epoch << ':' << t.slot << ':' << t.generation << ':'
       << t.conn_id << ':' << name_of(t.dir) << ':' << t.sequence;
    return os.str();
}

inline std::vector<script_step> parse_script(const std::string& text) {
    std::vector<script_step> steps;
    std::istringstream in(text);
    std::string raw;
    while (std::getline(in, raw)) {
        const size_t hash = raw.find('#');
        if (hash != std::string::npos) raw = raw.substr(0, hash);
        bool blank = true;
        for (size_t i = 0; i < raw.size(); ++i) {
            if (raw[i] != ' ' && raw[i] != '\t' && raw[i] != '\r') {
                blank = false;
                break;
            }
        }
        if (blank) continue;
        const std::vector<std::string> f = split_fields(raw, ',');
        script_step s;
        s.virtual_time_ms = std::stoll(f[0]);
        s.owner = f.size() > 1 ? static_cast<uint32_t>(std::stoul(f[1])) : 0;
        s.conn_id = f.size() > 2 ? std::stoull(f[2]) : 0;
        s.token = f.size() > 3 ? parse_token(f[3]) : op_token();
        s.event = f.size() > 4 ? event_of(f[4]) : step_event::noop;
        s.res = f.size() > 5 ? std::stoi(f[5]) : 0;
        s.flags = f.size() > 6 ? static_cast<uint32_t>(std::stoul(f[6])) : 0;
        s.data = f.size() > 7 ? parse_data(f[7]) : std::vector<uint8_t>();
        s.expected_actions = f.size() > 8 ? f[8] : "";
        s.expected_ledger = f.size() > 9 ? f[9] : "";
        if (f.size() > 10 && !f[10].empty() && f[10] != "-") {
            s.fd = std::stoi(f[10]);
        } else {
            s.fd = static_cast<int>(s.conn_id);
        }
        if (f.size() > 11 && !f[11].empty()) {
            s.budget_count = std::stoull(f[11]);
        }
        if (f.size() > 12 && !f[12].empty()) {
            s.budget_bytes = std::stoull(f[12]);
        }
        if (f.size() > 13 && !f[13].empty()) {
            s.budget_time_ms = std::stoll(f[13]);
        }
        if (f.size() > 14 && !f[14].empty()) s.expect_ok = f[14] != "0";
        if (f.size() > 15) s.note = f[15];
        steps.push_back(s);
    }
    return steps;
}

class script_runner {
 public:
    bool step(const script_step& s) {
        const size_t failures_before = log_.count();
        actions_.clear();
        // last_token_ persists across steps so '-' in a script refers to the
        // most recently prepared or issued operation.
        if (!ring_.advance_to(s.virtual_time_ms)) {
            log_.add("step: virtual clock rejected", s.virtual_time_ms,
                     s.conn_id);
        }
        op_token tok = s.token;
        if (tok.is_empty()) tok = last_token_;
        execute(s, tok);
        last_actions_ = join_actions();
        check_expectations(s);
        last_snap_ = ring_.snapshot(s.conn_id);
        (void)s.expect_ok;
        return log_.count() == failures_before;
    }

    bool run(const std::vector<script_step>& script) {
        bool all_ok = true;
        for (size_t i = 0; i < script.size(); ++i) {
            script_step s = script[i];
            if (s.note.empty()) {
                s.note = std::to_string(i) + ":" +
                         std::string(name_of(s.event));
            }
            if (!step(s)) {
                log_.add("step " + s.note + " failed", s.virtual_time_ms,
                         s.conn_id);
                all_ok = false;
            }
        }
        return all_ok;
    }

    bool run_script(const std::string& text) {
        return run(parse_script(text));
    }

    const std::string& last_actions() const noexcept { return last_actions_; }

    const std::vector<std::string>& actions() const noexcept {
        return actions_;
    }

    ledger_snapshot last_snapshot() const { return last_snap_; }

    op_token last_token() const noexcept { return last_token_; }

    op_token last_cancel_token() const noexcept {
        return last_cancel_token_;
    }

    const failure_log& failures() const noexcept { return log_; }

    fake_ring& ring() noexcept { return ring_; }

    const fake_ring& ring() const noexcept { return ring_; }

    void clear() {
        log_.clear();
        ring_ = fake_ring(&log_);
        last_token_ = op_token();
        last_cancel_token_ = op_token();
        actions_.clear();
        last_actions_.clear();
        last_snap_ = ledger_snapshot();
    }

 private:
    void emit(const std::string& action) { actions_.push_back(action); }

    std::string join_actions() const {
        std::string out;
        for (size_t i = 0; i < actions_.size(); ++i) {
            if (i != 0) out += ";";
            out += actions_[i];
        }
        return out;
    }

    bool actions_ok(const std::string& expected) {
        if (expected.empty()) return true;
        const std::vector<std::string> want = split_fields(expected, ';');
        size_t pos = 0;
        for (size_t i = 0; i < want.size(); ++i) {
            const std::string& item = want[i];
            if (item.empty()) continue;
            if (item[0] == '!') {
                const std::string banned = item.substr(1);
                for (size_t j = 0; j < actions_.size(); ++j) {
                    if (actions_[j].find(banned) != std::string::npos) {
                        log_.add("EXPECTED ACTION ABSENT '" + banned +
                                 "' but produced '" + actions_[j] + "'",
                                 last_snap_.time_ms, last_snap_.conn_id);
                        return false;
                    }
                }
                continue;
            }
            bool found = false;
            for (; pos < actions_.size(); ++pos) {
                if (actions_[pos].find(item) != std::string::npos) {
                    ++pos;
                    found = true;
                    break;
                }
            }
            if (!found) {
                log_.add("EXPECTED ACTION '" + item +
                         "' missing from '" + join_actions() + "'",
                         last_snap_.time_ms, last_snap_.conn_id);
                return false;
            }
        }
        return true;
    }

    void check_expectations(const script_step& s) {
        if (!s.expected_actions.empty()) actions_ok(s.expected_actions);
        if (!s.expected_ledger.empty() && s.expected_ledger != "-") {
            const ledger_snapshot snap = ring_.snapshot(s.conn_id);
            const std::string d = snap.diff(s.expected_ledger);
            if (!d.empty()) {
                log_.add("LEDGER MISMATCH: " + d, s.virtual_time_ms,
                         s.conn_id);
            }
        }
    }

    uint64_t offered_of(const script_step& s) const {
        if (s.res > 0) return static_cast<uint64_t>(s.res);
        return static_cast<uint64_t>(s.data.size());
    }

    void execute(const script_step& s, const op_token& tok) {
        const uint64_t conn = s.conn_id;
        connection_state* c = ring_.find_conn(conn);
        switch (s.event) {
            case step_event::noop:
            case step_event::check:
                emit("check");
                break;
            case step_event::open_conn: {
                const uint64_t rb = s.res > 0 ? static_cast<uint64_t>(s.res)
                                              : 64u;
                const uint64_t wb = s.flags > 0 ? static_cast<uint64_t>(s.flags)
                                                : 128u;
                if (ring_.open_connection(conn, s.fd, s.owner, rb, wb)) {
                    emit("open_conn(" + std::to_string(conn) + ")");
                } else {
                    emit("open_conn_failed");
                }
                break;
            }
            case step_event::admit_rx:
                if (c != nullptr &&
                    ring_.admit_rx(conn, static_cast<uint64_t>(s.res))) {
                    emit("admit_rx(" + std::to_string(s.res) + ")");
                } else {
                    log_.add("admit_rx: invalid", s.virtual_time_ms, conn);
                    emit("admit_rx_failed");
                }
                break;
            case step_event::admit_tx:
                if (ring_.admit_tx(conn, static_cast<uint64_t>(s.res),
                                   s.data)) {
                    emit("admit_tx(" + std::to_string(s.res) + ")");
                } else {
                    log_.add("admit_tx: invalid", s.virtual_time_ms, conn);
                    emit("admit_tx_failed");
                }
                break;
            case step_event::pause:
                if (c != nullptr && ring_.pause(conn)) emit("pause");
                break;
            case step_event::abort:
                if (c != nullptr && ring_.abort(conn)) emit("abort");
                break;
            case step_event::prepare_rx: {
                const uint64_t offered = offered_of(s);
                const uint64_t offset = c == nullptr ? 0 :
                    c->rbuf_readable + c->rbuf_reserved;
                last_token_ = ring_.prepare(s.owner, conn, s.fd,
                                            direction::rx, offered, offset,
                                            s.flags);
                emit(last_token_.is_empty()
                         ? "reject_paused_rx"
                         : ("prepare_rx(" + std::to_string(offered) + ")"));
                break;
            }
            case step_event::prepare_tx: {
                const uint64_t offered = offered_of(s);
                const uint64_t offset = c == nullptr ? 0 : 0;
                last_token_ = ring_.prepare(s.owner, conn, s.fd,
                                            direction::tx, offered, offset,
                                            s.flags);
                emit(last_token_.is_empty()
                         ? "reject_prepare_tx"
                         : ("prepare_tx(" + std::to_string(offered) + ")"));
                break;
            }
            case step_event::submit_batch: {
                const submit_result r = ring_.submit_batch();
                emit("submit(published=" + std::to_string(r.published) + ")");
                break;
            }
            case step_event::consume_sq: {
                const size_t want = s.res > 0
                    ? static_cast<size_t>(s.res) : kMaxSlots;
                const size_t n = ring_.consume_sq(want);
                emit("consume_sq(" + std::to_string(n) + ")");
                break;
            }
            case step_event::post_cqe: {
                op_token t = tok;
                if (t.is_empty()) t = last_token_;
                const bool ok = ring_.post_cqe(t, s.res, s.flags, s.data);
                emit(ok ? ("post_cqe(" +
                          (s.res > 0 ? std::string("+") :
                                       std::string()) +
                          std::to_string(s.res) + ")")
                        : "post_cqe_failed");
                break;
            }
            case step_event::reap: {
                reap_budget b;
                b.max_cqes = s.budget_count;
                b.max_bytes = s.budget_bytes;
                b.max_time_ms = s.budget_time_ms;
                const reap_result r = ring_.reap(b);
                emit("reap(" + std::to_string(r.settled) + ")");
                for (size_t i = 0; i < r.actions.size(); ++i) {
                    emit(r.actions[i]);
                }
                break;
            }
            case step_event::request_cancel: {
                op_token target = tok;
                if (target.is_empty()) target = last_token_;
                last_cancel_token_ = ring_.request_cancel(target);
                last_token_ = last_cancel_token_;
                emit(last_cancel_token_.is_empty()
                         ? "request_cancel_failed"
                         : ("request_cancel(" +
                            token_text(target) + ")"));
                break;
            }
            case step_event::notify: {
                const uint64_t delta = s.res > 0
                    ? static_cast<uint64_t>(s.res) : 1u;
                ring_.notify(delta);
                emit("notify(" + std::to_string(delta) + ")");
                break;
            }
            case step_event::read_eventfd: {
                const uint64_t n = ring_.read_eventfd();
                emit("read_eventfd(" + std::to_string(n) + ")");
                break;
            }
            case step_event::probe: {
                capabilities caps;
                caps.sq_poll = (s.flags & 1u) != 0;
                caps.multishot = (s.flags & 2u) != 0;
                caps.fixed_buffers = (s.flags & 4u) != 0;
                caps.zero_copy = (s.flags & 8u) != 0;
                const probe_result r = ring_.probe(caps);
                emit(r.supported ? "probe(ok)" : "probe(denied)");
                break;
            }
            case step_event::drain: {
                const drain_result r = ring_.drain();
                emit(r.clean ? "drain(clean)" : "drain(dirty)");
                break;
            }
            case step_event::close_conn: {
                const int64_t snap = s.res >= 0 && c != nullptr
                    ? s.res : (c == nullptr ? 0 :
                               static_cast<int64_t>(c->rbuf_readable));
                ring_.request_close(conn, snap);
                emit("close_snapshot(" + std::to_string(snap) + ")");
                break;
            }
            case step_event::close_round: {
                ring_.apply_close_round(conn,
                                        static_cast<uint64_t>(s.res),
                                        static_cast<uint64_t>(
                                            s.budget_count));
                const connection_state* nc = ring_.find_conn(conn);
                emit("close_round(dealt=" +
                     std::to_string(nc == nullptr ? 0 : nc->close_dealt) +
                     ",remaining=" +
                     std::to_string(nc == nullptr ? 0 : nc->close_budget) +
                     ")");
                break;
            }
            case step_event::reuse_fd: {
                ring_.reuse_fd(conn, s.new_conn_id, s.fd, s.owner);
                emit("reuse_fd(" + std::to_string(conn) + "->" +
                     std::to_string(s.new_conn_id) + ")");
                break;
            }
            case step_event::withdraw_unpublished: {
                ring_.withdraw_unpublished(tok);
                emit("withdraw_unpublished");
                break;
            }
            case step_event::discard_remaining: {
                const uint64_t want = s.res >= 0 && c != nullptr
                    ? static_cast<uint64_t>(s.res) : (c == nullptr ? 0 :
                                                      c->wbuf_readable);
                ring_.discard_remaining(conn, want);
                emit("discard(" + std::to_string(want) + ")");
                break;
            }
            case step_event::inject_stale_token: {
                const size_t before = log_.count();
                const settle_outcome r = ring_.inject_cqe(
                    tok, s.res, s.flags, s.data);
                emit(r.ok ? "accept_token" : "reject_stale_token");
                if (r.ok) {
                    log_.add("stale token was accepted", s.virtual_time_ms,
                             conn);
                } else {
                    log_.truncate(before);
                }
                break;
            }
            case step_event::early_lease_return:
                ring_.inject_early_lease_return(tok);
                emit("early_lease_return_injected");
                break;
            case step_event::double_debit:
                ring_.inject_double_debit(tok, s.res);
                emit("double_debit_injected");
                for (size_t i = 0; i < ring_.failures().messages().size();
                     ++i) {
                    if (ring_.failures().messages()[i].find("DOUBLE DEBIT") !=
                        std::string::npos) {
                        emit("detect_double_debit");
                        break;
                    }
                }
                break;
            case step_event::fin:
                emit(ring_.try_fin(conn) ? "fin" : "fin_deferred");
                break;
        }
    }

    failure_log log_;
    fake_ring ring_{&log_};
    op_token last_token_;
    op_token last_cancel_token_;
    std::vector<std::string> actions_;
    std::string last_actions_;
    ledger_snapshot last_snap_;
};

// ---------------------------------------------------------------------------
// Built-in deterministic checks, including C-1/C-2/C-3 and two negative
// controls that must be reported as failures by the detector.
// ---------------------------------------------------------------------------

inline bool report_check(const char* name, bool ok,
                         const failure_log& log) {
    std::printf("  [%s] %s", ok ? "PASS" : "FAIL", name);
    if (ok) {
        std::printf("\n");
        return true;
    }
    std::printf(": %s\n", log.joined(" | ").c_str());
    return false;
}

inline bool check_c1() {
    script_runner r;
    std::vector<uint8_t> wire = make_frame(4, 0x41);
    const std::vector<uint8_t> second = make_frame(1, 0x42);
    wire.insert(wire.end(), second.begin(), second.end());  // 12 + 9 = 21 B

    std::ostringstream script;
    script << "# C-1: +5, -EAGAIN, +7, +9; close after first settlement\n"
           << "0,0,1,-,open_conn,64,128,-,open_conn,admitted_bytes=0\n"
           << "0,0,1,-,admit_tx,21,0," << hex_of(wire)
           << ",admit_tx(21),pending_bytes=21;frames_complete=0\n"
           << "0,0,1,-,prepare_tx,21,0,-,prepare_tx(21),wbuf_leased=21\n"
           << "0,0,1,-,submit_batch,0,0,-,submit(published=1),"
           << "sq_unconsumed=1\n"
           << "0,0,1,-,consume_sq,0,0,-,consume_sq(1),sq_unconsumed=0\n"
           << "0,0,1,-,post_cqe,5,0,-,post_cqe(+5),cq_pending=1\n"
           << "0,0,1,-,reap,0,0,-,reap(1);settle_tx(+5),"
           << "pending_bytes=16;wbuf_readable=16;wbuf_leased=0;"
           << "sent_bytes=5;frames_complete=0;fin_allowed=0\n"
           << "0,0,1,-,close_conn,16,4,-,close_snapshot(16);!submit,"
           << "close_budget=16;fin_allowed=0\n"
           << "0,0,1,-,prepare_tx,16,0,-,prepare_tx(16),wbuf_leased=16\n"
           << "0,0,1,-,submit_batch,0,0,-,submit(published=1),"
           << "sq_unconsumed=1\n"
           << "0,0,1,-,consume_sq,0,0,-,consume_sq(1),sq_unconsumed=0\n"
           << "0,0,1,-,post_cqe,-11,0,-,post_cqe(-11),cq_pending=1\n"
           << "0,0,1,-,reap,0,0,-,reap(1);settle_tx(-11),"
           << "pending_bytes=16;wbuf_leased=0;frames_complete=0;"
           << "fin_allowed=0;sent_bytes=5\n"
           << "0,0,1,-,prepare_tx,16,0,-,prepare_tx(16),wbuf_leased=16\n"
           << "0,0,1,-,submit_batch,0,0,-,submit(published=1),-\n"
           << "0,0,1,-,consume_sq,0,0,-,consume_sq(1),-\n"
           << "0,0,1,-,post_cqe,7,0,-,post_cqe(+7),-\n"
           << "0,0,1,-,reap,0,0,-,reap(1);settle_tx(+7),"
           << "pending_bytes=9;wbuf_readable=9;frames_complete=1;"
           << "fin_allowed=0;sent_bytes=12\n"
           << "0,0,1,-,prepare_tx,9,0,-,prepare_tx(9),wbuf_leased=9\n"
           << "0,0,1,-,submit_batch,0,0,-,submit(published=1),-\n"
           << "0,0,1,-,consume_sq,0,0,-,consume_sq(1),-\n"
           << "0,0,1,-,post_cqe,9,0,-,post_cqe(+9),-\n"
           << "0,0,1,-,reap,0,0,-,reap(1);settle_tx(+9),"
           << "pending_bytes=0;frames_complete=2;sent_bytes=21;"
           << "fin_allowed=1;anomalies=0\n"
           << "0,0,1,-,fin,0,0,-,fin,pending_bytes=0;callbacks=0\n";
    const bool ok = r.run_script(script.str());
    return report_check("C-1 TX short/EAGAIN/short/short + close guard",
                        ok, r.failures());
}

inline bool check_c2() {
    script_runner r;
    std::vector<script_step> hist;
    script_step x;
    x.virtual_time_ms = 0;
    x.owner = 0;
    x.conn_id = 2;
    x.fd = 9;
    x.res = 64;
    x.flags = 64;
    bool ok = true;
    auto add = [&](const script_step& st) {
        hist.push_back(st);
        ok = r.step(st) && ok;
    };

    x.event = step_event::open_conn;
    x.expected_actions = "open_conn";
    add(x);

    x.event = step_event::admit_rx;
    x.res = 16;
    x.flags = 0;
    x.expected_actions = "admit_rx(16)";
    x.expected_ledger = "rbuf_readable=16";
    add(x);

    x.event = step_event::prepare_rx;
    x.res = 16;
    x.expected_actions = "prepare_rx(16)";
    x.expected_ledger = "rbuf_reserved=16;pending_rx=1";
    add(x);

    x.event = step_event::submit_batch;
    x.expected_actions = "submit(published=1)";
    x.expected_ledger = "sq_unconsumed=1";
    add(x);

    x.event = step_event::consume_sq;
    x.expected_actions = "consume_sq(1)";
    x.expected_ledger = "sq_unconsumed=0;pending_rx=1";
    add(x);

    x.event = step_event::pause;
    x.expected_actions = "pause";
    add(x);

    x.event = step_event::close_conn;
    x.res = 16;
    x.flags = kFlagNoNewSubmit;
    x.expected_actions = "close_snapshot(16);!submit;!prepare";
    x.expected_ledger = "close_budget=16;close_measurements=1;fin_allowed=0";
    add(x);

    // Serving round: 8 B newly committed, 16 B served, 8 B remain.
    x.event = step_event::close_round;
    x.res = 8;
    x.flags = kFlagCloseRound;
    x.budget_count = 16;
    x.expected_actions = "close_round(dealt=16,remaining=0)";
    x.expected_ledger =
        "close_dealt=16;remaining_budget=0;rbuf_readable=8;fin_allowed=0";
    add(x);

    // Repeated close does not re-measure; ordinary pause still blocks RX.
    x.event = step_event::close_conn;
    x.res = 24;
    x.flags = kFlagNoNewSubmit;
    x.expected_actions = "close_snapshot(24);!submit";
    x.expected_ledger =
        "close_measurements=1;close_dealt=16;remaining_budget=0";
    add(x);

    x.event = step_event::prepare_rx;
    x.res = 8;
    x.flags = 0;
    x.expected_actions = "reject_paused_rx";
    x.expected_ledger = "pending_rx=1;close_budget=0;anomalies=0";
    add(x);
    (void)hist;
    return report_check("C-2 pause, close snapshot 16, dealt 16, no new read",
                        ok, r.failures());
}

inline bool check_c3_one(bool cancel_first) {
    script_runner r;
    std::vector<script_step> hist;
    script_step x;
    x.virtual_time_ms = 0;
    x.owner = 0;
    x.conn_id = 3;
    x.fd = 7;
    x.res = 64;
    x.flags = 64;
    bool ok = true;
    auto add = [&](const script_step& st) {
        hist.push_back(st);
        ok = r.step(st) && ok;
    };
    auto clear_expect = [&]() {
        x.token = op_token();
        x.expected_actions.clear();
        x.expected_ledger.clear();
    };

    x.event = step_event::open_conn;
    add(x);
    clear_expect();
    x.event = step_event::admit_tx;
    x.res = 20;
    x.flags = 0;
    x.data = std::vector<uint8_t>(20, 0x5A);
    x.expected_actions = "admit_tx(20)";
    x.expected_ledger = "pending_bytes=20;admitted_bytes=20";
    add(x);
    clear_expect();
    x.event = step_event::prepare_tx;
    x.res = 20;
    x.expected_actions = "prepare_tx(20)";
    add(x);
    const op_token target_token = r.last_token();
    clear_expect();
    x.event = step_event::submit_batch;
    x.expected_actions = "submit(published=1)";
    add(x);
    clear_expect();
    x.event = step_event::consume_sq;
    x.expected_actions = "consume_sq(1)";
    add(x);
    clear_expect();
    x.event = step_event::abort;
    x.expected_actions = "abort";
    add(x);
    clear_expect();
    x.event = step_event::request_cancel;
    x.token = target_token;
    x.expected_actions = "request_cancel";
    add(x);
    const op_token cancel_token = r.last_token();
    clear_expect();
    x.event = step_event::submit_batch;
    add(x);
    clear_expect();
    x.event = step_event::consume_sq;
    add(x);

    if (cancel_first) {
        clear_expect();
        x.event = step_event::post_cqe;
        x.token = cancel_token;
        x.res = static_cast<int>(errc::ealready);
        x.expected_actions = "post_cqe(-16)";
        add(x);
        clear_expect();
        x.event = step_event::reap;
        x.expected_actions = "reap(1);settle_cancel(res=-16)";
        x.expected_ledger =
            "pending_bytes=20;cancel_acks=1;settled_cancel=1;"
            "settled_target=0;callbacks=0";
        add(x);
        clear_expect();
        x.event = step_event::post_cqe;
        x.token = target_token;
        x.res = 6;
        x.expected_actions = "post_cqe(+6)";
        add(x);
        clear_expect();
        x.event = step_event::reap;
        x.expected_actions = "reap(1);settle_tx(+6,cancel_race)";
        x.expected_ledger =
            "pending_bytes=14;sent_bytes=6;settled_target=1;callbacks=0";
        add(x);
    } else {
        clear_expect();
        x.event = step_event::post_cqe;
        x.token = target_token;
        x.res = 6;
        x.expected_actions = "post_cqe(+6)";
        add(x);
        clear_expect();
        x.event = step_event::reap;
        x.expected_actions = "reap(1);settle_tx(+6,cancel_race)";
        x.expected_ledger =
            "pending_bytes=14;sent_bytes=6;settled_target=1;callbacks=0";
        add(x);
        clear_expect();
        x.event = step_event::post_cqe;
        x.token = cancel_token;
        x.res = static_cast<int>(errc::ealready);
        x.expected_actions = "post_cqe(-16)";
        add(x);
        clear_expect();
        x.event = step_event::reap;
        x.expected_actions = "reap(1);settle_cancel(res=-16)";
        x.expected_ledger =
            "pending_bytes=14;cancel_acks=1;settled_cancel=1;callbacks=0";
        add(x);
    }

    clear_expect();
    x.event = step_event::discard_remaining;
    x.res = 14;
    x.expected_actions = "discard(14)";
    x.expected_ledger =
        "pending_bytes=0;sent_bytes=6;discarded_bytes=14;callbacks=1;"
        "pending_tx=0;anomalies=0";
    add(x);

    // A new connection reuses integer fd 7; old token must not touch it.
    clear_expect();
    x.event = step_event::reuse_fd;
    x.new_conn_id = 4;
    x.fd = 7;
    x.expected_actions = "reuse_fd(3->4)";
    add(x);
    clear_expect();
    x.conn_id = 4;
    x.event = step_event::inject_stale_token;
    x.token = target_token;
    x.res = 20;
    x.expected_actions = "reject_stale_token";
    x.expected_ledger =
        "conn_id=4;fd=7;pending_bytes=0;sent_bytes=0;callbacks=0";
    add(x);

    // Same user_data as a live token on the new conn, wrong conn_id: I2.
    clear_expect();
    x.event = step_event::admit_tx;
    x.res = 4;
    add(x);
    clear_expect();
    x.event = step_event::prepare_tx;
    x.res = 4;
    add(x);
    const op_token live_token = r.last_token();
    op_token tampered = live_token;
    tampered.conn_id = 3;
    clear_expect();
    x.event = step_event::inject_stale_token;
    x.token = tampered;
    x.res = 4;
    x.expected_actions = "reject_stale_token";
    x.expected_ledger = "conn_id=4;pending_bytes=4;callbacks=0";
    add(x);
    (void)hist;

    const std::string name = cancel_first
        ? "C-3 cancel(-EALREADY) before target(+6), FD reuse and stale token"
        : "C-3 target(+6) before cancel(-EALREADY), reverse arrival";
    return report_check(name.c_str(), ok, r.failures());
}

inline bool check_cancel_matrix() {
    script_runner r;
    std::vector<script_step> hist;
    script_step x;
    x.virtual_time_ms = 0;
    x.owner = 0;
    x.conn_id = 5;
    x.fd = 11;
    x.res = 64;
    x.flags = 128;
    bool ok = true;
    auto add = [&](const script_step& st) {
        hist.push_back(st);
        ok = r.step(st) && ok;
    };
    auto clear_expect = [&]() {
        x.token = op_token();
        x.expected_actions.clear();
        x.expected_ledger.clear();
    };

    x.event = step_event::open_conn;
    add(x);
    clear_expect();
    x.flags = 0;
    x.res = 16;
    x.event = step_event::admit_rx;
    add(x);
    clear_expect();
    x.res = 8;
    x.event = step_event::admit_tx;
    add(x);
    clear_expect();
    x.res = 16;
    x.event = step_event::prepare_rx;
    x.expected_actions = "prepare_rx(16)";
    add(x);
    const op_token rx_token = r.last_token();
    clear_expect();
    x.res = 8;
    x.event = step_event::prepare_tx;
    x.expected_actions = "prepare_tx(8)";
    add(x);
    const op_token tx_token = r.last_token();
    clear_expect();
    x.event = step_event::submit_batch;
    x.expected_actions = "submit(published=2)";
    x.expected_ledger = "sq_unconsumed=2;cq_pending=0;eventfd=0";
    add(x);
    clear_expect();
    x.event = step_event::consume_sq;
    x.res = 1;
    x.expected_actions = "consume_sq(1)";
    x.expected_ledger = "sq_unconsumed=1;cq_pending=0";
    add(x);
    clear_expect();
    x.event = step_event::post_cqe;
    x.token = rx_token;
    x.res = 8;
    x.flags = 0;
    x.expected_actions = "post_cqe(+8)";
    x.expected_ledger = "sq_unconsumed=1;cq_pending=1;eventfd=0";
    add(x);
    clear_expect();
    x.event = step_event::notify;
    x.res = 1;
    x.expected_actions = "notify(1)";
    x.expected_ledger = "cq_pending=1;eventfd=1";
    add(x);
    clear_expect();
    x.event = step_event::reap;
    x.res = 0;
    x.budget_count = 1;
    x.budget_bytes = 0;
    x.budget_time_ms = -1;
    x.expected_actions = "reap(1);settle_rx(+8)";
    x.expected_ledger = "cq_pending=0;eventfd=1;rbuf_readable=24";
    add(x);
    clear_expect();
    x.event = step_event::read_eventfd;
    x.expected_actions = "read_eventfd(1)";
    x.expected_ledger = "eventfd=0;cq_pending=0";
    add(x);
    clear_expect();
    x.event = step_event::consume_sq;
    x.res = 1;
    x.expected_actions = "consume_sq(1)";
    x.expected_ledger = "sq_unconsumed=0";
    add(x);
    clear_expect();
    x.event = step_event::post_cqe;
    x.token = tx_token;
    x.res = 8;
    x.expected_actions = "post_cqe(+8)";
    add(x);
    clear_expect();
    x.event = step_event::reap;
    x.expected_actions = "reap(1);settle_tx(+8)";
    add(x);
    clear_expect();
    x.event = step_event::probe;
    x.expected_actions = "probe(ok)";
    add(x);
    clear_expect();
    x.flags = 1;  // SQPOLL: excluded capability
    x.expected_actions = "probe(denied)";
    add(x);
    clear_expect();
    x.flags = 0;
    x.event = step_event::drain;
    x.expected_actions = "drain(clean)";
    x.expected_ledger = "sq_unconsumed=0;cq_pending=0;anomalies=0";
    add(x);

    // Cancel result 0 with -ECANCELED arriving after it: control only.
    clear_expect();
    x.conn_id = 8;
    x.fd = 13;
    x.res = 64;
    x.flags = 64;
    x.event = step_event::open_conn;
    add(x);
    clear_expect();
    x.flags = 0;
    x.res = 10;
    x.event = step_event::admit_tx;
    add(x);
    clear_expect();
    x.event = step_event::prepare_tx;
    add(x);
    const op_token t8 = r.last_token();
    clear_expect();
    x.event = step_event::submit_batch;
    add(x);
    clear_expect();
    x.event = step_event::consume_sq;
    add(x);
    clear_expect();
    x.event = step_event::request_cancel;
    x.token = t8;
    add(x);
    const op_token c8 = r.last_token();
    clear_expect();
    x.event = step_event::submit_batch;
    add(x);
    clear_expect();
    x.event = step_event::consume_sq;
    add(x);
    clear_expect();
    x.event = step_event::post_cqe;
    x.token = c8;
    x.res = 0;
    x.expected_actions = "post_cqe(0)";
    add(x);
    clear_expect();
    x.event = step_event::reap;
    x.expected_actions = "reap(1);settle_cancel(res=0)";
    x.expected_ledger =
        "cancel_acks=1;settled_target=0;pending_bytes=10;callbacks=0";
    add(x);
    clear_expect();
    x.event = step_event::post_cqe;
    x.token = t8;
    x.res = static_cast<int>(errc::ecanceled);
    add(x);
    clear_expect();
    x.event = step_event::reap;
    x.expected_actions = "reap(1);settle_tx(-125,cancel_race)";
    x.expected_ledger = "settled_target=1;cancel_acks=1;pending_bytes=10";
    add(x);
    clear_expect();
    x.event = step_event::discard_remaining;
    x.res = 10;
    add(x);
    (void)hist;

    if (!report_check("SQ unconsumed, CQ unreaped, coalescing, budgets, "
                      "probe, drain, cancel 0", ok, r.failures())) {
        return false;
    }

    // -ENOENT after the target settled: no double debit, no control leak.
    script_runner r2;
    std::vector<script_step> t;
    script_step y;
    y.virtual_time_ms = 0;
    y.owner = 0;
    y.conn_id = 9;
    y.fd = 15;
    y.res = 64;
    y.flags = 64;
    bool ok2 = true;
    auto add2 = [&](const script_step& st) {
        t.push_back(st);
        ok2 = r2.step(st) && ok2;
    };
    auto clear2 = [&]() {
        y.token = op_token();
        y.expected_actions.clear();
        y.expected_ledger.clear();
    };

    y.event = step_event::open_conn;
    add2(y);
    clear2();
    y.flags = 0;
    y.res = 10;
    y.event = step_event::admit_tx;
    add2(y);
    clear2();
    y.event = step_event::prepare_tx;
    add2(y);
    const op_token t9 = r2.last_token();
    clear2();
    y.event = step_event::submit_batch;
    add2(y);
    clear2();
    y.event = step_event::consume_sq;
    add2(y);
    clear2();
    y.event = step_event::request_cancel;
    y.token = t9;
    add2(y);
    const op_token c9 = r2.last_token();
    clear2();
    y.event = step_event::submit_batch;
    add2(y);
    clear2();
    y.event = step_event::consume_sq;
    add2(y);
    clear2();
    y.event = step_event::post_cqe;
    y.token = t9;
    y.res = 10;
    add2(y);
    clear2();
    y.event = step_event::reap;
    y.expected_actions = "reap(1);settle_tx(+10,cancel_race)";
    add2(y);
    clear2();
    y.event = step_event::post_cqe;
    y.token = c9;
    y.res = static_cast<int>(errc::enoent);
    add2(y);
    clear2();
    y.event = step_event::reap;
    y.expected_actions = "reap(1);settle_cancel(res=-2)";
    y.expected_ledger =
        "sent_bytes=10;cancel_acks=1;double_debits=0;anomalies=0";
    add2(y);
    return report_check("cancel(-ENOENT) after target settlement",
                        ok2, r2.failures());
}

inline bool check_reap_budgets() {
    script_runner r;
    std::vector<script_step> hist;
    script_step x;
    x.owner = 0;
    x.conn_id = 10;
    x.fd = 21;
    x.res = 64;
    x.flags = 64;
    bool ok = true;
    auto add = [&](const script_step& st) {
        hist.push_back(st);
        ok = r.step(st) && ok;
    };
    auto clear_expect = [&]() {
        x.token = op_token();
        x.expected_actions.clear();
        x.expected_ledger.clear();
    };

    x.virtual_time_ms = 20;
    x.event = step_event::open_conn;
    add(x);
    clear_expect();
    x.flags = 0;
    x.res = 16;
    x.event = step_event::admit_rx;
    add(x);
    clear_expect();
    x.res = 8;
    x.event = step_event::admit_tx;
    add(x);
    clear_expect();
    x.res = 8;
    x.event = step_event::prepare_rx;
    add(x);
    const op_token rx = r.last_token();
    clear_expect();
    x.res = 8;
    x.event = step_event::prepare_tx;
    add(x);
    const op_token tx = r.last_token();
    clear_expect();
    x.event = step_event::submit_batch;
    add(x);
    clear_expect();
    x.event = step_event::consume_sq;
    add(x);
    clear_expect();
    x.event = step_event::post_cqe;
    x.token = rx;
    x.res = 4;
    x.data = std::vector<uint8_t>(3, 0x11);
    add(x);
    clear_expect();
    x.virtual_time_ms = 22;
    x.event = step_event::post_cqe;
    x.token = tx;
    x.res = 4;
    x.data = std::vector<uint8_t>(3, 0x22);
    x.expected_ledger = "cq_pending=2;eventfd=0";
    add(x);

    // Virtual-time budget 1 stops after the CQE at t=20: 22-20 > 1.
    clear_expect();
    x.event = step_event::reap;
    x.budget_count = 0;
    x.budget_bytes = 0;
    x.budget_time_ms = 1;
    x.expected_actions = "reap(1);settle_rx(+4)";
    x.expected_ledger = "cq_pending=1;rbuf_readable=20";
    add(x);

    // Byte budget 2 rejects the remaining 3-byte CQE.
    clear_expect();
    x.event = step_event::reap;
    x.budget_time_ms = -1;
    x.budget_bytes = 2;
    x.expected_actions = "reap(0)";
    x.expected_ledger = "cq_pending=1";
    add(x);
    clear_expect();
    x.event = step_event::drain;
    x.expected_actions = "drain(clean)";
    x.expected_ledger = "cq_pending=0;sent_bytes=4;anomalies=0";
    add(x);
    (void)hist;
    return report_check("reap bounded by bytes and virtual time",
                        ok, r.failures());
}

inline bool check_negative_controls() {
    // Control 1: deliberate early lease return MUST be detected.
    {
        script_runner r;
        std::vector<script_step> s;
        script_step x;
        x.virtual_time_ms = 0;
        x.owner = 0;
        x.conn_id = 6;
        x.fd = 17;
        x.res = 64;
        x.flags = 64;
        x.event = step_event::open_conn;
        s.push_back(x);
        x.flags = 0;
        x.res = 10;
        x.event = step_event::admit_tx;
        s.push_back(x);
        x.event = step_event::prepare_tx;
        s.push_back(x);
        x.event = step_event::submit_batch;
        s.push_back(x);
        x.event = step_event::consume_sq;
        s.push_back(x);
        x.event = step_event::early_lease_return;
        s.push_back(x);
        x.event = step_event::post_cqe;
        x.res = 4;
        s.push_back(x);
        x.event = step_event::reap;
        s.push_back(x);
        const bool ran = r.run(s);
        const std::string msgs = r.failures().joined(" | ");
        const bool detected = !ran &&
            msgs.find("EARLY LEASE RETURN") != std::string::npos &&
            r.ring().snapshot(6).early_returns == 1 &&
            r.ring().snapshot(6).settled_target == 0;
        if (!report_check("negative control: early lease return detected",
                          detected, r.failures())) {
            return false;
        }
    }

    // Control 2: deliberate double debit MUST be detected.
    {
        script_runner r;
        std::vector<script_step> s;
        script_step x;
        x.virtual_time_ms = 0;
        x.owner = 0;
        x.conn_id = 7;
        x.fd = 19;
        x.res = 64;
        x.flags = 64;
        x.event = step_event::open_conn;
        s.push_back(x);
        x.flags = 0;
        x.res = 10;
        x.event = step_event::admit_tx;
        s.push_back(x);
        x.event = step_event::prepare_tx;
        s.push_back(x);
        x.event = step_event::submit_batch;
        s.push_back(x);
        x.event = step_event::consume_sq;
        s.push_back(x);
        x.event = step_event::double_debit;
        x.res = 4;
        s.push_back(x);
        x.event = step_event::check;
        s.push_back(x);
        const bool ran = r.run(s);
        const std::string msgs = r.failures().joined(" | ");
        const bool detected = !ran &&
            msgs.find("DOUBLE DEBIT") != std::string::npos &&
            r.ring().snapshot(7).double_debits == 1 &&
            r.ring().snapshot(7).sent_bytes == 4 &&
            r.ring().snapshot(7).pending_bytes == 6;
        if (!report_check("negative control: double debit detected",
                          detected, r.failures())) {
            return false;
        }
    }
    return true;
}

inline bool run_all_checks() {
    std::printf("fake_io::run_all_checks()\n");
    bool ok = true;
    ok = check_c1() && ok;
    ok = check_c2() && ok;
    ok = check_c3_one(true) && ok;
    ok = check_c3_one(false) && ok;
    ok = check_cancel_matrix() && ok;
    ok = check_reap_budgets() && ok;
    ok = check_negative_controls() && ok;
    std::printf("  [%s] all checks\n", ok ? "PASS" : "FAIL");
    return ok;
}

}  // namespace fake_io
