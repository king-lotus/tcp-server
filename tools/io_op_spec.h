// tools/io_op_spec.h -- executable reference for the pure operation machine.
//
// Layer 2 of docs/specs/hybrid-io/design.md. It describes RX and TX
// submission/finalization and control (cancel) accounting without pointers,
// clocks, syscalls, or allocation. Only the necessary predicates (tx_busy,
// rx_barrier, retiring) are projected onto the protocol machine in
// tools/conn_fsm_spec.h; byte counts and timestamps are never state axes.
//
// Why every rule is here:
//   * A token carries a full conn_id plus ring_epoch, slot index, generation,
//     direction, and sequence. It is never a truncated conn_id with packed
//     flags, because an fd can be reused and a truncated identity could let a
//     late CQE touch a new connection (I2, C-3).
//   * An operation record lives in a bounded per-reactor slot with its own
//     generation. A slot is reusable only after no kernel access, no pending
//     cancel, and no callback borrow remain (I3, I6, C4).
//   * Published-but-unconsumed SQEs are not local tasks to delete; a cancel
//     request is an independent control record and its CQE never finalizes a
//     target (design.md section 2, I6).
//   * Positive bytes are settled exactly once, frame by frame for TX, and
//     pending_bytes is debited only on positive completion (I4, S04, C-1/C-3).
//   * Close budget is measured once and only decreases inside a synchronous
//     serving round (I8, C-2).
//
// The oracle is checked after every pure transition by check_invariants(),
// which asserts I1-I8. run_all_checks() executes the three frozen
// counterexample trajectories C-1/C-2/C-3 plus negative controls and writes
// readable diagnostics to check_log().
#pragma once

#include <cerrno>
#include <cstdint>
#include <string>

namespace io_op_spec {

constexpr int kMaxCancelRecords = 8;
constexpr int kMaxQueuedIntents = 8;
constexpr int kMaxFrames = 8;
constexpr int kMaxStepRetries = 4;
constexpr int64_t kNoBudget = -1;

// ---------------------------------------------------------------------------
// State and event vocabulary
// ---------------------------------------------------------------------------

// Operation slot lifecycle. finalized still reserves the old token while an
// associated cancel may be unsettled; retired frees it for reuse.
enum class op_state : uint8_t {
  idle,
  prepared,
  published,
  inflight,
  cancel_pending,
  finalized,
  retired
};

enum class direction : uint8_t { rx = 0, tx = 1 };

// Events are inputs to step(); none of them performs I/O.
enum class event_kind : uint8_t {
  intent,               // protocol intent + capacity -> prepare or queue
  capacity_shortage,    // operation table / buffer capacity exhausted
  sq_shortage,          // SQ ring full: reclaim/submit first, never drop
  publish,              // SQ tail published; consumption unproven
  short_submit,         // enter() submitted a prefix / was interrupted
  consumed_prefix,      // verify consumed prefix against SQ head
  accepted,             // accepted or CQE directly observed
  rx_commit,            // RX res > 0
  rx_eof,               // RX res = 0 with nonzero request
  tx_progress,          // TX res > 0
  tx_zero,              // nonempty TX res = 0
  epipe,                // -EPIPE
  eagain,               // -EAGAIN / -EWOULDBLOCK
  eintr,                // -EINTR
  cancel_intent,        // abort or cancellation intent
  cancel_cqe,           // control CQE 0 / -ENOENT / -EALREADY / other
  target_canceled,      // target -ECANCELED
  target_late_positive,  // positive target CQE during cancel race
  fatal_error,          // other fatal target error
  retire,               // retire token / connection
  unknown_token,        // no matching ledger entry
  duplicate_token,      // second completion for a settled entry
  deadline              // stall waker / progress cap
};

// Actions emitted by step(), mirroring design.md section 1.
enum class action : uint8_t {
  none,
  reserve,
  queue,
  withdraw,
  submit,
  rearm,
  commit,
  consume,
  cancel,
  finalize,
  settle_target,
  settle_cancel,
  retire,
  reject,
  fin_allowed,
  fin_refused,
  abort
};

// Every stall point names its waker (I7).
enum class waker : uint8_t {
  none,
  lt_readiness,
  cq,
  queue,
  capacity_release,
  deadline,
  fault
};

// I2: identity is a struct of whole fields, never a packed integer.
struct token {
  uint32_t ring_epoch = 0;
  uint32_t slot = 0;
  uint32_t generation = 0;
  uint64_t conn_id = 0;
  direction dir = direction::rx;
  uint32_t sequence = 0;
  bool control = false;
  uint32_t control_sequence = 0;
};

inline bool identical(const token& a, const token& b) noexcept {
  return a.ring_epoch == b.ring_epoch && a.slot == b.slot &&
         a.generation == b.generation && a.conn_id == b.conn_id &&
         a.dir == b.dir && a.sequence == b.sequence &&
         a.control == b.control &&
         a.control_sequence == b.control_sequence;
}

// A completion advances state only when every identity field matches,
// including the full conn_id and the ring epoch (I2).
inline bool matches_completion(const token& expected,
                               const token& observed) noexcept {
  return identical(expected, observed);
}

inline bool valid_token(const token& t) noexcept {
  if (t.ring_epoch == 0 || t.generation == 0 || t.conn_id == 0) return false;
  return t.control ? t.control_sequence != 0 : t.sequence != 0;
}

struct event {
  event_kind kind = event_kind::intent;
  token tok;                  // target or control token being addressed
  token target;               // for cancel_cqe: the original target token
  direction dir = direction::rx;
  uint64_t conn_id = 0;       // full connection identity of the recipient
  int64_t result = 0;         // positive bytes or negative errno
  int64_t offered = 0;        // bytes offered by this request
  int64_t range_begin = 0;    // borrowed range, relative to rbuf or wbuf
  int64_t range_end = 0;
  uint32_t submitted = 0;     // SQEs submitted in this batch
  uint32_t consumed = 0;      // SQEs confirmed consumed via SQ head
  bool capacity_ok = true;
  bool sq_ok = true;
  bool published = false;
  bool abort = false;
  bool in_close_round = false;
  bool protocol_reads_allowed = true;
  bool protocol_writes_allowed = true;
  const char* reeval_event = nullptr;
};

struct step_result {
  bool ok = true;
  action act = action::none;
  const char* reason = nullptr;
  token tok;
  const char* reeval_event = nullptr;
};

// ---------------------------------------------------------------------------
// Ledger and operation records
// ---------------------------------------------------------------------------

// I3/I4: RX reserves a region disjoint from rbuf readable bytes; TX leases a
// prefix of wbuf readable bytes. Conservation domain is admitted wbuf bytes:
// admitted == sent + discarded + wbuf_readable.
struct byte_ledger {
  int64_t rbuf_capacity = 0;
  int64_t rbuf_readable = 0;
  int64_t rx_reserve_begin = 0;
  int64_t rx_reserve_end = 0;

  int64_t wbuf_capacity = 0;
  int64_t effective_max_pending = 0;
  int64_t wbuf_readable = 0;
  int64_t pending_bytes = 0;
  int64_t tx_leased = 0;
  int64_t reserved = 0;       // queued reservation, outside wbuf
  int64_t admitted = 0;       // cumulative admitted into wbuf
  int64_t sent = 0;           // cumulative positive TX settled
  int64_t discarded = 0;      // cumulative explicitly discarded from wbuf
  int64_t rx_committed = 0;

  int64_t frame_lengths[kMaxFrames] = {};
  int frame_count = 0;
  int frame_index = 0;
  int64_t frame_remain = 0;
  int64_t complete_frames = 0;
};

struct op_slot {
  op_state state = op_state::idle;
  token tok;
  int64_t offered = 0;
  int64_t range_begin = 0;
  int64_t range_end = 0;
  int64_t result = 0;
  uint32_t submitted = 0;
  uint32_t consumed = 0;
  uint32_t remaining_sqes = 0;  // SQEs of this batch still owned by kernel
  uint32_t retry_count = 0;
  bool lease_held = false;
  bool kernel_may_access = false;  // includes possibly unconsumed SQE
  bool settled = false;            // target finalized exactly once
  bool cancel_intent = false;
  bool folded_into_close_round = false;
  bool prepared_while_paused = false;
  const char* cause = nullptr;
};

// Independent control ledger: a cancel CQE settles only this record.
struct cancel_record {
  bool active = false;
  bool settled = false;
  token tok;
  token target;
  int64_t result = 0;
  const char* outcome = nullptr;
};

struct queued_intent {
  bool active = false;
  direction dir = direction::rx;
  int64_t offered = 0;
  bool reserved = false;
};

struct machine {
  uint32_t ring_epoch = 1;
  uint32_t next_generation = 1;
  uint32_t next_sequence[2] = {1, 1};
  uint32_t next_control_sequence = 1;
  uint64_t conn_id = 0x1122334455667788ULL;
  uint32_t fd = 7;

  op_slot rx;
  op_slot tx;
  cancel_record cancels[kMaxCancelRecords];
  queued_intent queue[kMaxQueuedIntents];
  byte_ledger bytes;

  // Lifetime facts that must hold while the kernel may access memory (I3).
  bool owner_alive = true;
  bool pool_alive = true;
  bool fd_valid = true;
  bool sync_in_flight = false;
  bool callback_borrow = false;

  // Protocol projections and local facts (payloads, not state axes).
  bool eof = false;
  bool paused = false;
  bool in_close_round = false;
  bool closing = false;
  bool fin_sent = false;
  bool shutdown_done = false;
  bool closed = false;
  bool retiring = false;
  bool error_dead = false;
  bool pending_fin_intent = false;
  const char* pending_fin_reeval = nullptr;

  // Close budget and progress bookkeeping (I7, I8).
  bool budget_measured = false;
  int64_t close_input_bytes = kNoBudget;
  int64_t close_budget_prev = kNoBudget;
  int64_t close_calls = 0;
  int64_t dealt_total = 0;
  uint32_t remeasure_count = 0;
  uint32_t round_spans_cqe = 0;
  uint32_t anomalies = 0;
  uint32_t target_settlements = 0;
  uint32_t cancel_settlements = 0;
  uint32_t cancel_issued = 0;
  uint32_t local_withdrawals = 0;
  uint32_t epipe_writes = 0;
  uint32_t tx_submissions = 0;
  uint32_t callback_count = 0;
  uint32_t slept_while_runnable = 0;
  bool abort_completed = false;
  waker current_waker = waker::lt_readiness;
};

struct invariant_report {
  bool ok = true;
  const char* invariant = nullptr;
  const char* detail = nullptr;
};

// ---------------------------------------------------------------------------
// Basic helpers
// ---------------------------------------------------------------------------

inline int slot_index(direction d) noexcept {
  return d == direction::rx ? 0 : 1;
}

inline op_slot& slot_for(machine& m, direction d) noexcept {
  return d == direction::rx ? m.rx : m.tx;
}

inline const op_slot& slot_for(const machine& m, direction d) noexcept {
  return d == direction::rx ? m.rx : m.tx;
}

inline bool is_active(op_state s) noexcept {
  return s == op_state::prepared || s == op_state::published ||
         s == op_state::inflight || s == op_state::cancel_pending;
}

inline bool is_kernel_state(op_state s) noexcept {
  return s == op_state::published || s == op_state::inflight ||
         s == op_state::cancel_pending;
}

inline bool is_cqe_event(event_kind k) noexcept {
  return k == event_kind::accepted || k == event_kind::rx_commit ||
         k == event_kind::rx_eof || k == event_kind::tx_progress ||
         k == event_kind::tx_zero || k == event_kind::epipe ||
         k == event_kind::eagain || k == event_kind::eintr ||
         k == event_kind::cancel_cqe ||
         k == event_kind::target_canceled ||
         k == event_kind::target_late_positive ||
         k == event_kind::fatal_error ||
         k == event_kind::unknown_token ||
         k == event_kind::duplicate_token;
}

inline bool has_pending_cancel(const machine& m, const token& t) noexcept {
  for (int i = 0; i < kMaxCancelRecords; ++i) {
    const cancel_record& c = m.cancels[i];
    if (c.active && !c.settled && identical(c.target, t)) return true;
  }
  return false;
}

inline bool has_any_pending_cancel(const machine& m) noexcept {
  for (int i = 0; i < kMaxCancelRecords; ++i) {
    if (m.cancels[i].active && !m.cancels[i].settled) return true;
  }
  return false;
}

inline int queue_count(const machine& m) noexcept {
  int n = 0;
  for (int i = 0; i < kMaxQueuedIntents; ++i) {
    if (m.queue[i].active) ++n;
  }
  return n;
}

// I2/I6: a slot is reusable only once all old references are excluded.
inline bool can_reuse_slot(const machine& m, const op_slot& s) noexcept {
  return (s.state == op_state::idle || s.state == op_state::finalized ||
          s.state == op_state::retired) &&
         !s.kernel_may_access && !has_pending_cancel(m, s.tok) &&
         !m.callback_borrow;
}

inline void retire_if_safe(machine& m, op_slot& s) noexcept {
  if (s.state == op_state::finalized && can_reuse_slot(m, s)) {
    s.state = op_state::retired;
  }
}

inline token mint_token(machine& m, direction d, bool ctrl = false) noexcept {
  token t;
  t.ring_epoch = m.ring_epoch;
  t.slot = ctrl ? 0u : static_cast<uint32_t>(slot_index(d));
  t.generation = m.next_generation++;
  t.conn_id = m.conn_id;
  t.dir = d;
  t.sequence = ctrl ? 0u : m.next_sequence[slot_index(d)]++;
  t.control = ctrl;
  t.control_sequence = ctrl ? m.next_control_sequence++ : 0u;
  return t;
}

// De-duplicated queue: identical pending intent is never enqueued twice.
inline bool queue_push(machine& m, direction d, int64_t offered) noexcept {
  for (int i = 0; i < kMaxQueuedIntents; ++i) {
    if (m.queue[i].active && m.queue[i].dir == d &&
        m.queue[i].offered == offered) {
      return true;
    }
  }
  for (int i = 0; i < kMaxQueuedIntents; ++i) {
    if (!m.queue[i].active) {
      m.queue[i].active = true;
      m.queue[i].dir = d;
      m.queue[i].offered = offered;
      m.queue[i].reserved = false;
      m.bytes.reserved += offered;
      m.bytes.pending_bytes += offered;
      return true;
    }
  }
  return false;
}

inline bool queue_pop(machine& m, queued_intent& out) noexcept {
  for (int i = 0; i < kMaxQueuedIntents; ++i) {
    if (m.queue[i].active) {
      out = m.queue[i];
      m.queue[i].active = false;
      m.bytes.reserved -= out.offered;
      m.bytes.pending_bytes -= out.offered;
      return true;
    }
  }
  return false;
}

inline cancel_record* issue_cancel(machine& m, const token& target) noexcept {
  for (int i = 0; i < kMaxCancelRecords; ++i) {
    if (!m.cancels[i].active) {
      cancel_record& c = m.cancels[i];
      c = cancel_record();
      c.active = true;
      c.tok = mint_token(m, target.dir, true);
      c.target = target;
      m.cancel_issued++;
      return &c;
    }
  }
  return nullptr;
}

inline cancel_record* find_cancel(machine& m, const token& t) noexcept {
  for (int i = 0; i < kMaxCancelRecords; ++i) {
    if (m.cancels[i].active && identical(m.cancels[i].tok, t)) {
      return &m.cancels[i];
    }
  }
  return nullptr;
}

inline int64_t declared_frame_bytes(const byte_ledger& b) noexcept {
  int64_t total = b.frame_remain;
  for (int i = b.frame_index; i < b.frame_count; ++i) {
    total += b.frame_lengths[i];
  }
  return total;
}

inline bool settle_frame_bytes(byte_ledger& b, int64_t n) noexcept {
  if (n < 0 || n > declared_frame_bytes(b)) return false;
  int64_t left = n;
  while (left > 0) {
    const int64_t take = left < b.frame_remain ? left : b.frame_remain;
    b.frame_remain -= take;
    left -= take;
      if (b.frame_remain == 0) {
        b.complete_frames++;
        if (b.frame_index + 1 < b.frame_count) {
          ++b.frame_index;
          b.frame_remain = b.frame_lengths[b.frame_index];
        }
      }
  }
  return true;
}

inline void release_lease(machine& m, op_slot& s) noexcept {
  if (s.lease_held && s.tok.dir == direction::rx) {
    m.bytes.rx_reserve_begin = 0;
    m.bytes.rx_reserve_end = 0;
  }
  if (s.lease_held && s.tok.dir == direction::tx) {
    m.bytes.tx_leased = 0;
  }
  s.lease_held = false;
}

inline void finish_target(machine& m, op_slot& s, int64_t result,
                          const char* cause) noexcept {
  s.result = result;
  s.cause = cause;
  s.settled = true;
  s.lease_held = false;
  s.kernel_may_access = false;  // target CQE observed: kernel is done
  s.state = op_state::finalized;
  m.target_settlements++;
  retire_if_safe(m, s);
}

// A published batch may own several SQEs; only the last CQE finalizes the
// operation record, while each earlier CQE settles its own attempt.
inline bool finish_attempt(machine& m, op_slot& s, int64_t result,
                           const char* cause) noexcept {
  s.result = result;
  s.cause = cause;
  if (s.remaining_sqes > 1) {
    --s.remaining_sqes;
    return false;
  }
  s.remaining_sqes = 0;
  finish_target(m, s, result, cause);
  return true;
}

inline void withdraw_before_publication(machine& m, op_slot& s) noexcept {
  // No SQE has entered the kernel, so the lease can be returned at once.
  release_lease(m, s);
  s.settled = true;
  s.cause = "local_withdrawal";
  s.state = op_state::finalized;
  m.local_withdrawals++;
  retire_if_safe(m, s);
}

// C4: discard remaining wbuf only after targets and cancels have settled.
inline void complete_abort_discard(machine& m) noexcept {
  if (m.abort_completed) return;
  if (is_active(m.rx.state) || is_active(m.tx.state)) return;
  if (has_any_pending_cancel(m)) return;
  m.bytes.discarded += m.bytes.wbuf_readable;
  m.bytes.wbuf_readable = 0;
  m.bytes.pending_bytes = 0;
  m.bytes.reserved = 0;
  m.bytes.tx_leased = 0;
  m.bytes.rx_reserve_begin = 0;
  m.bytes.rx_reserve_end = 0;
  for (int i = 0; i < kMaxQueuedIntents; ++i) m.queue[i].active = false;
  m.callback_borrow = false;
  m.pending_fin_intent = false;
  m.pending_fin_reeval = nullptr;
  m.fd_valid = false;
  m.abort_completed = true;
  m.closed = true;
  m.retiring = true;
  m.callback_count++;
}

inline void update_waker(machine& m) noexcept {
  if (queue_count(m) > 0) {
    m.current_waker = waker::queue;
  } else if (has_any_pending_cancel(m)) {
    m.current_waker = waker::cq;
  } else if ((m.rx.state == op_state::published &&
              m.rx.consumed < m.rx.submitted) ||
             (m.tx.state == op_state::published &&
              m.tx.consumed < m.tx.submitted)) {
    m.current_waker = waker::capacity_release;
  } else if (m.error_dead) {
    m.current_waker = waker::fault;
  } else if (is_active(m.rx.state) || is_active(m.tx.state)) {
    m.current_waker = waker::cq;
  } else if (m.retiring && !m.abort_completed) {
    m.current_waker = waker::deadline;
  } else {
    m.current_waker = waker::lt_readiness;
  }
}

// ---------------------------------------------------------------------------
// I1-I8 invariant checker
// ---------------------------------------------------------------------------

inline invariant_report fail_inv(const char* id, const char* detail) noexcept {
  invariant_report r;
  r.ok = false;
  r.invariant = id;
  r.detail = detail;
  return r;
}

inline invariant_report check_invariants(const machine& m) noexcept {
  const byte_ledger& b = m.bytes;
  const op_slot& rx = m.rx;
  const op_slot& tx = m.tx;

  // I1 Uniqueness: one slot per direction, never sync and async at once,
  // covering reserved, pending-submit, in-flight, and cancelling.
  if (m.sync_in_flight &&
      (is_active(rx.state) || is_active(tx.state))) {
    return fail_inv("I1", "sync and async drive the same direction");
  }
  if (is_active(rx.state) && rx.tok.dir != direction::rx) {
    return fail_inv("I1", "RX slot holds a non-RX operation");
  }
  if (is_active(tx.state) && tx.tok.dir != direction::tx) {
    return fail_inv("I1", "TX slot holds a non-TX operation");
  }
  for (int i = 0; i < kMaxQueuedIntents; ++i) {
    for (int j = i + 1; j < kMaxQueuedIntents; ++j) {
      if (m.queue[i].active && m.queue[j].active &&
          m.queue[i].dir == m.queue[j].dir &&
          m.queue[i].offered == m.queue[j].offered) {
        return fail_inv("I1", "duplicate queued intent");
      }
    }
  }

  // I2 Identity: unique tokens with full conn_id and explicit fields.
  const op_slot* slots[2] = {&rx, &tx};
  for (int i = 0; i < 2; ++i) {
    const op_slot& s = *slots[i];
    if (is_active(s.state)) {
      if (!valid_token(s.tok)) {
        return fail_inv("I2", "active slot has invalid token");
      }
      if (s.tok.conn_id != m.conn_id || s.tok.ring_epoch != m.ring_epoch ||
          s.tok.slot != static_cast<uint32_t>(i) ||
          s.tok.dir != (i == 0 ? direction::rx : direction::tx)) {
        return fail_inv("I2", "active token identity mismatch");
      }
      for (int j = 0; j < 2; ++j) {
        if (i != j && is_active(slots[j]->state) &&
            identical(s.tok, slots[j]->tok)) {
          return fail_inv("I2", "two active slots share a token");
        }
      }
    }
  }
  for (int i = 0; i < kMaxCancelRecords; ++i) {
    const cancel_record& c = m.cancels[i];
    if (!c.active) continue;
    if (!valid_token(c.tok) || !c.tok.control ||
        c.tok.conn_id != m.conn_id || c.tok.ring_epoch != m.ring_epoch) {
      return fail_inv("I2", "invalid control token");
    }
    for (int j = i + 1; j < kMaxCancelRecords; ++j) {
      if (m.cancels[j].active && identical(c.tok, m.cancels[j].tok)) {
        return fail_inv("I2", "duplicate control token");
      }
    }
    if (!valid_token(c.target) || c.target.conn_id != m.conn_id ||
        c.target.ring_epoch != m.ring_epoch) {
      return fail_inv("I2", "cancel target identity mismatch");
    }
  }

  // I3 Memory: disjoint/capacity-bounded ranges, live owner while kernel
  // may access, and no premature reuse.
  if (b.rbuf_readable < 0 || b.rbuf_readable > b.rbuf_capacity) {
    return fail_inv("I3", "rbuf readable out of capacity");
  }
  if (rx.lease_held &&
      (b.rx_reserve_begin < b.rbuf_readable ||
       b.rx_reserve_end < b.rx_reserve_begin ||
       b.rx_reserve_end > b.rbuf_capacity)) {
    return fail_inv("I3", "RX reserved region overlaps readable or capacity");
  }
  if (rx.lease_held &&
      b.rx_reserve_end - b.rx_reserve_begin != rx.offered) {
    return fail_inv("I3", "RX lease does not match offered length");
  }
  if (tx.lease_held && (tx.range_begin != 0 || tx.range_end < 0 ||
                        tx.range_end > tx.offered ||
                        tx.range_end > b.wbuf_readable ||
                        b.tx_leased != tx.range_end)) {
    return fail_inv("I3", "TX leased prefix outside readable region");
  }
  if (is_active(rx.state) && (rx.offered <= 0 ||
      (rx.result > 0 && rx.result > rx.offered))) {
    return fail_inv("I3", "RX offered/result bound violated");
  }
  if (is_active(tx.state) && (tx.offered <= 0 ||
      (tx.result > 0 && tx.result > tx.offered))) {
    return fail_inv("I3", "TX offered/result bound violated");
  }
  const op_slot* all_slots[2] = {&rx, &tx};
  for (int i = 0; i < 2; ++i) {
    const op_slot& s = *all_slots[i];
    if (s.kernel_may_access || is_kernel_state(s.state)) {
      if (!s.lease_held || !m.owner_alive || !m.pool_alive || !m.fd_valid ||
          m.callback_borrow) {
        return fail_inv("I3", "kernel access without live lease/owner/pool/fd");
      }
    }
    if (s.state == op_state::retired &&
        (s.kernel_may_access || has_pending_cancel(m, s.tok) ||
         m.callback_borrow)) {
      return fail_inv("I3/I6", "retired slot still has old references");
    }
  }

  // I4 Accounting: the frozen chain and the wbuf conservation identity.
  if (b.tx_leased < 0 || b.wbuf_readable < 0 || b.pending_bytes < 0 ||
      b.admitted < 0 || b.sent < 0 || b.discarded < 0 || b.reserved < 0) {
    return fail_inv("I4", "negative byte counter");
  }
  if (!(b.tx_leased <= b.wbuf_readable &&
        b.wbuf_readable <= b.pending_bytes &&
        b.pending_bytes <= b.effective_max_pending &&
        b.effective_max_pending <= b.wbuf_capacity)) {
    return fail_inv("I4", "tx_leased<=readable<=pending<=max<=capacity");
  }
  if (b.pending_bytes != b.wbuf_readable + b.reserved) {
    return fail_inv("I4", "pending_bytes is not readable plus reservations");
  }
  if (b.admitted != b.sent + b.discarded + b.wbuf_readable) {
    return fail_inv("I4", "wbuf conservation identity broken");
  }
  if (b.frame_remain < 0 || b.complete_frames < 0) {
    return fail_inv("I4", "negative frame progress");
  }

  // I5 Protocol: EOF no RX, pause no new ordinary read, fin_sent conditions.
  if (m.eof && (is_active(rx.state) || rx.state == op_state::prepared)) {
    return fail_inv("I5", "RX active after EOF");
  }
  if (rx.prepared_while_paused) {
    return fail_inv("I5", "ordinary read armed while paused");
  }
  if (m.fin_sent &&
      (b.wbuf_readable != 0 || b.tx_leased != 0 ||
       is_active(tx.state) || m.shutdown_done == false)) {
    return fail_inv("I5", "fin_sent with pending output or no shutdown");
  }
  if (m.fin_sent && m.retiring) {
    return fail_inv("I5", "normal FIN must not be an abort");
  }
  if (m.closed && (is_active(rx.state) || is_active(tx.state) ||
                   has_any_pending_cancel(m) || m.pending_fin_intent)) {
    return fail_inv("I5/I7", "closed connection still has live actions");
  }

  // I6 Finalization: one settlement per request, cancel ledger separate.
  for (int i = 0; i < 2; ++i) {
    const op_slot& s = *all_slots[i];
    if (s.settled != (s.state == op_state::finalized ||
                      s.state == op_state::retired)) {
      return fail_inv("I6", "settled flag disagrees with slot state");
    }
  }
  if (m.cancel_settlements > m.cancel_issued) {
    return fail_inv("I6", "more cancel settlements than issued cancels");
  }
  if (rx.retry_count > kMaxStepRetries || tx.retry_count > kMaxStepRetries) {
    return fail_inv("I7", "unbounded retry on one slot");
  }

  // I7 Bounded progress: every stall point has a waker, never sleep while
  // a runnable backlog exists.
  if (m.current_waker == waker::none) {
    return fail_inv("I7", "stall point without a waker");
  }
  if (m.slept_while_runnable != 0) {
    return fail_inv("I7", "slept with a runnable backlog");
  }

  // I8 Close budget: measured once, non-negative and monotonically
  // non-increasing; in_round never spans a wait or CQE.
  if (m.budget_measured &&
      (m.close_input_bytes < 0 ||
       m.close_input_bytes != m.close_budget_prev)) {
    return fail_inv("I8", "close budget is not measured and monotone");
  }
  if (m.remeasure_count != 0) {
    return fail_inv("I8", "close budget was re-measured");
  }
  if (m.round_spans_cqe != 0) {
    return fail_inv("I8", "in_round spanned a CQE or wait");
  }
  if (m.in_close_round && m.current_waker == waker::deadline) {
    return fail_inv("I8", "in_round spanned a wait");
  }
  return invariant_report();
}

// ---------------------------------------------------------------------------
// Combined guards: only necessary predicates projected onto the protocol
// machine. A refused FIN retains pending intent and names a re-evaluation
// event (design.md section 1 and C2).
// ---------------------------------------------------------------------------

struct guard_view {
  bool tx_busy = false;
  bool rx_barrier = false;
  bool retiring = false;
};

struct guard_decision {
  bool allowed = false;
  bool intent_retained = false;
  const char* reeval_event = nullptr;
  const char* reason = nullptr;
};

inline guard_view project_guard(const machine& m) noexcept {
  guard_view g;
  // tx_busy means the TX operation slot or lease is held; buffered wbuf
  // bytes are the reason to ask for TX, not a busy kernel operation.
  g.tx_busy = is_active(m.tx.state) || m.bytes.tx_leased > 0;
  g.rx_barrier = m.eof || (m.paused && !m.in_close_round);
  g.retiring = m.retiring || m.closed || m.error_dead;
  return g;
}

// C2: FIN requires closing, no close read round, wbuf empty, TX slot empty,
// and valid fd. A normal RX waiting for peer FIN does NOT block local FIN.
inline guard_decision eval_fin_guard(const machine& m) noexcept {
  const guard_view g = project_guard(m);
  guard_decision d;
  d.intent_retained = true;
  if (g.retiring || !m.fd_valid) {
    d.reason = "retiring_or_invalid_fd";
    d.reeval_event = "abort_complete";
    return d;
  }
  if (g.tx_busy) {
    d.reason = "tx_busy";
    d.reeval_event = "tx_target_cqe_or_cancel_cqe";
    return d;
  }
  if (m.bytes.wbuf_readable > 0) {
    d.reason = "wbuf_nonempty";
    d.reeval_event = "tx_target_cqe_or_cancel_cqe";
    return d;
  }
  if (m.in_close_round) {
    d.reason = "close_round_open";
    d.reeval_event = "close_round_end";
    return d;
  }
  if (m.shutdown_done) {
    d.reason = "shutdown_already_done";
    d.intent_retained = false;
    d.reeval_event = "none";
    return d;
  }
  if (!m.closing) {
    d.reason = "not_closing";
    d.intent_retained = false;
    d.reeval_event = "close_request";
    return d;
  }
  d.allowed = true;
  d.intent_retained = false;
  d.reason = "fin_ready";
  d.reeval_event = "none";
  return d;
}

inline guard_decision eval_read_intent_guard(const machine& m) noexcept {
  const guard_view g = project_guard(m);
  guard_decision d;
  d.intent_retained = true;
  if (g.retiring) {
    d.reason = "retiring";
    d.reeval_event = "abort_complete";
    return d;
  }
  if (m.eof) {
    d.reason = "eof_no_rx";
    d.reeval_event = "none";
    return d;
  }
  if (g.rx_barrier) {
    d.reason = "rx_barrier_paused";
    d.reeval_event = m.closing ? "close_round_begin" : "low_watermark_or_sweep";
    return d;
  }
  d.allowed = true;
  d.intent_retained = false;
  d.reason = "read_allowed";
  d.reeval_event = "none";
  return d;
}

inline guard_decision eval_write_intent_guard(const machine& m) noexcept {
  const guard_view g = project_guard(m);
  guard_decision d;
  d.intent_retained = true;
  if (g.retiring || m.fin_sent) {
    d.reason = "retiring_or_fin_sent";
    d.reeval_event = "none";
    return d;
  }
  if (g.tx_busy) {
    d.reason = "tx_busy";
    d.reeval_event = "tx_target_cqe_or_cancel_cqe";
    return d;
  }
  d.allowed = true;
  d.intent_retained = false;
  d.reason = "write_allowed";
  d.reeval_event = "none";
  return d;
}

inline step_result apply_fin_guard(machine& m) noexcept {
  const guard_decision d = eval_fin_guard(m);
  step_result r;
  r.reason = d.reason;
  r.reeval_event = d.reeval_event;
  if (d.allowed) {
    m.fin_sent = true;
    m.shutdown_done = true;  // shutdown succeeds exactly once
    m.pending_fin_intent = false;
    m.pending_fin_reeval = nullptr;
    r.act = action::fin_allowed;
  } else {
    if (d.intent_retained) {
      m.pending_fin_intent = true;
      m.pending_fin_reeval = d.reeval_event;
    }
    r.act = action::fin_refused;
  }
  return r;
}

// ---------------------------------------------------------------------------
// Pure transition function
// ---------------------------------------------------------------------------

inline step_result reject_step(machine& m, const char* reason) noexcept {
  m.anomalies++;
  step_result r;
  r.ok = false;
  r.act = action::reject;
  r.reason = reason;
  update_waker(m);
  return r;
}

inline step_result finalize_step(machine& m, step_result r) noexcept {
  update_waker(m);
  const invariant_report rep = check_invariants(m);
  if (!rep.ok) {
    m.anomalies++;
    r.ok = false;
    r.reason = rep.invariant;
    r.reeval_event = rep.detail;
  }
  return r;
}

// Shared positive settlement (design.md section 2: TX res>0 and RX res>0).
inline step_result settle_positive(machine& m, op_slot& s, int64_t n,
                                   const char* cause) noexcept {
  step_result r;
  r.tok = s.tok;
  if (n <= 0 || n > s.offered) {
    return reject_step(m, "I3: positive completion exceeds offered");
  }
  if (s.tok.dir == direction::rx) {
    if (m.eof) return reject_step(m, "I5: RX completion after EOF");
    if (n > m.bytes.rbuf_capacity - m.bytes.rbuf_readable) {
      return reject_step(m, "I3: RX commit exceeds rbuf capacity");
    }
    m.bytes.rbuf_readable += n;
    m.bytes.rx_committed += n;
    m.bytes.rx_reserve_begin = 0;
    m.bytes.rx_reserve_end = 0;
    r.act = action::commit;
    r.reeval_event = m.paused && !m.in_close_round ?
                     "commit_without_dispatch" :
                     (n < s.offered ? "lt_readiness" : "rx_budget_or_lt");
  } else {
    if (n > m.bytes.tx_leased || n > m.bytes.wbuf_readable ||
        !settle_frame_bytes(m.bytes, n)) {
      return reject_step(m, "I3/I4: TX completion exceeds lease or frames");
    }
    m.bytes.wbuf_readable -= n;
    m.bytes.pending_bytes -= n;
    m.bytes.tx_leased -= n;
    s.range_end -= n;  // remaining leased prefix of the original offered
    m.bytes.sent += n;
    r.act = action::consume;
    r.reeval_event = m.bytes.wbuf_readable == 0 ?
                     "wbuf_drained_or_abort_complete" :
                     "tx_continue_or_lt";
  }
  r.reason = cause;
  const bool last = finish_attempt(m, s, n, cause);
  if (last && (m.retiring || s.cancel_intent)) {
    // S04/C-3: positive bytes are real, then abort discards the remainder.
    complete_abort_discard(m);
    r.reeval_event = "abort_complete";
  }
  return finalize_step(m, r);
}

// Shared non-positive settlement for target results.
inline step_result settle_nonpositive(machine& m, op_slot& s, int64_t result,
                                      const char* cause) noexcept {
  step_result r;
  r.tok = s.tok;
  r.reason = cause;
  r.act = action::settle_target;
  if (result == 0 && s.tok.dir == direction::tx && s.offered > 0) {
    // Nonempty TX res=0 follows the original error path, never a retry.
    m.error_dead = true;
  } else if (result == (-EPIPE)) {
    m.epipe_writes++;
    m.error_dead = true;
  } else if (result == (-ECANCELED)) {
    if (!s.cancel_intent) {
      m.anomalies++;  // unexpected cancellation is a fault, never swallowed
      r.reason = "unexpected_ecanceled_fault";
    }
  } else {
    m.error_dead = true;  // other fatal target error, never disguised as FIN
  }
  const bool last = s.remaining_sqes <= 1;
  if (last) release_lease(m, s);
  finish_attempt(m, s, result, cause);
  if (last && (m.retiring || s.cancel_intent)) {
    complete_abort_discard(m);
  } else if (m.error_dead) {
    m.retiring = true;
  }
  r.reeval_event = has_pending_cancel(m, s.tok) ?
                   "cancel_cqe" : "abort_complete_or_cq";
  return finalize_step(m, r);
}

inline bool token_matches_slot(const machine& m, const op_slot& s,
                               const token& t) noexcept {
  return valid_token(t) && identical(t, s.tok) && t.conn_id == m.conn_id;
}

inline step_result step(machine& m, const event& ev) {
  step_result r;

  // I8: in_round encloses only a synchronous serving fragment. The one
  // folded close-round RX CQE is allowed; all other CQEs must not span it.
  if (m.in_close_round && is_cqe_event(ev.kind)) {
    const op_slot& rx = m.rx;
    const bool folded_rx = ev.kind == event_kind::rx_commit ||
                           ev.kind == event_kind::rx_eof;
    if (!folded_rx || !rx.folded_into_close_round ||
        !token_matches_slot(m, rx, ev.tok)) {
      m.round_spans_cqe++;
      return reject_step(m, "I8: in_round spans a CQE");
    }
  }

  switch (ev.kind) {
    case event_kind::intent: {
      if (m.retiring || m.closed || m.error_dead) {
        return reject_step(m, "no intent while retiring or closed");
      }
      if (m.fin_sent && ev.dir == direction::tx) {
        return reject_step(m, "no TX after fin_sent");
      }
      if (ev.dir == direction::rx) {
        if (!eval_read_intent_guard(m).allowed) {
          return reject_step(m, "I5: ordinary read intent refused");
        }
      } else if (!eval_write_intent_guard(m).allowed) {
        return reject_step(m, "I1: direction already busy or blocked");
      }
      op_slot& s = slot_for(m, ev.dir);
      if (is_active(s.state)) {
        return reject_step(m, "I1: direction slot already occupied");
      }
      if (!can_reuse_slot(m, s)) {
        return reject_step(m, "I2/I6: old token still reserved");
      }
      retire_if_safe(m, s);
      if (!ev.capacity_ok || !ev.sq_ok) {
        // De-duplicate unreserved work; never drop and never fall back to
        // synchronous I/O for the same segment.
        if (queue_push(m, ev.dir, ev.offered)) {
          r.act = action::queue;
          r.reason = "queued_capacity_or_sq_shortage";
          r.reeval_event = "capacity_release";
          return finalize_step(m, r);
        }
        return reject_step(m, "bounded queue full");
      }
      if (ev.offered <= 0 || ev.range_end <= ev.range_begin) {
        return reject_step(m, "I3: offered and range must be positive");
      }
      if (ev.dir == direction::rx) {
        if (ev.range_begin < m.bytes.rbuf_readable ||
            ev.range_end > m.bytes.rbuf_capacity ||
            ev.range_end - ev.range_begin != ev.offered) {
          return reject_step(m, "I3: RX reserve invalid");
        }
      } else {
        if (ev.range_begin != 0 || ev.range_end != ev.offered ||
            ev.offered > m.bytes.wbuf_readable ||
            ev.offered > m.bytes.effective_max_pending) {
          return reject_step(m, "I3/I4: TX lease invalid");
        }
      }
      s = op_slot();
      s.state = op_state::prepared;
      s.tok = mint_token(m, ev.dir, false);
      s.offered = ev.offered;
      s.range_begin = ev.range_begin;
      s.range_end = ev.range_end;
      s.lease_held = true;
      s.folded_into_close_round = ev.in_close_round;
      s.prepared_while_paused = m.paused && !ev.in_close_round;
      if (ev.dir == direction::rx) {
        m.bytes.rx_reserve_begin = ev.range_begin;
        m.bytes.rx_reserve_end = ev.range_end;
      } else {
        m.bytes.tx_leased = ev.offered;
      }
      r.act = action::reserve;
      r.tok = s.tok;
      r.reason = "prepared";
      return finalize_step(m, r);
    }

    case event_kind::capacity_shortage:
    case event_kind::sq_shortage: {
      op_slot& s = slot_for(m, ev.dir);
      if (ev.published || s.state == op_state::published ||
          s.state == op_state::inflight ||
          s.state == op_state::cancel_pending) {
        return reject_step(m, "published entry cannot be locally withdrawn");
      }
      if (s.state == op_state::prepared) {
        // Reserved work keeps exclusive ownership or withdraws before
        // publication; here we withdraw and queue the de-duplicated intent.
        const int64_t offered = s.offered;
        withdraw_before_publication(m, s);
        if (!queue_push(m, ev.dir, offered)) {
          return reject_step(m, "bounded queue full");
        }
        r.act = action::withdraw;
        r.tok = s.tok;
        r.reason = "withdrawn_before_publication";
        r.reeval_event = "capacity_release";
        return finalize_step(m, r);
      }
      if (!can_reuse_slot(m, s)) {
        return reject_step(m, "I2/I6: old token still reserved");
      }
      retire_if_safe(m, s);
      if (!queue_push(m, ev.dir, ev.offered)) {
        return reject_step(m, "bounded queue full");
      }
      r.act = action::queue;
      r.reason = "unreserved_work_queued";
      r.reeval_event = "capacity_release";
      return finalize_step(m, r);
    }

    case event_kind::publish: {
      op_slot& s = slot_for(m, ev.dir);
      if (s.state != op_state::prepared) {
        return reject_step(m, "publish requires prepared slot");
      }
      if (ev.consumed > ev.submitted) {
        return reject_step(m, "consumed prefix exceeds submitted");
      }
      s.state = op_state::published;
      s.submitted = ev.submitted;
      s.consumed = ev.consumed;
      s.remaining_sqes = ev.submitted > 0 ? ev.submitted : 1u;
      // A published SQE may reference the fd and buffer even before the
      // consumed prefix is proven.
      s.kernel_may_access = true;
      if (ev.dir == direction::tx) m.tx_submissions++;
      r.act = action::submit;
      r.tok = s.tok;
      r.reason = "sq_tail_published";
      r.reeval_event = "consumed_prefix_or_cq";
      return finalize_step(m, r);
    }

    case event_kind::short_submit: {
      op_slot& s = slot_for(m, ev.dir);
      if (s.state != op_state::published) {
        return reject_step(m, "short submit requires published slot");
      }
      if (ev.submitted > s.submitted) s.submitted = ev.submitted;
      s.kernel_may_access = true;
      r.act = action::submit;
      r.tok = s.tok;
      r.reason = "short_submit_keeps_batch";
      r.reeval_event = "consumed_prefix_or_cq";
      return finalize_step(m, r);
    }

    case event_kind::consumed_prefix: {
      op_slot& s = slot_for(m, ev.dir);
      if (s.state != op_state::published && s.state != op_state::inflight) {
        return reject_step(m, "consumed prefix requires published/inflight");
      }
      if (ev.consumed < s.consumed || ev.consumed > s.submitted) {
        return reject_step(m, "consumed prefix out of range");
      }
      s.consumed = ev.consumed;
      r.act = action::none;
      r.tok = s.tok;
      r.reason = "consumed_prefix_verified";
      r.reeval_event = "cq";
      return finalize_step(m, r);
    }

    case event_kind::accepted: {
      op_slot& s = slot_for(m, ev.dir);
      if (s.state != op_state::prepared && s.state != op_state::published) {
        return reject_step(m, "accepted requires prepared/published slot");
      }
      s.state = op_state::inflight;
      s.kernel_may_access = true;
      if (ev.consumed > s.consumed) s.consumed = ev.consumed;
      if (ev.submitted > s.submitted) {
        s.submitted = ev.submitted;
        s.remaining_sqes = ev.submitted;
      }
      if (ev.result != 0) {
        if (ev.result > 0) return settle_positive(m, s, ev.result, "accepted");
        return settle_nonpositive(m, s, ev.result, "accepted");
      }
      r.act = action::submit;
      r.tok = s.tok;
      r.reason = "inflight";
      r.reeval_event = "target_cqe";
      return finalize_step(m, r);
    }

    case event_kind::rx_commit: {
      op_slot& s = m.rx;
      if (s.state != op_state::inflight &&
          s.state != op_state::cancel_pending) {
        return reject_step(m, "rx_commit requires inflight slot");
      }
      if (!token_matches_slot(m, s, ev.tok)) {
        return reject_step(m, "I2: RX token mismatch");
      }
      if (ev.result <= 0) return reject_step(m, "rx_commit needs res>0");
      return settle_positive(m, s, ev.result, "rx_commit");
    }

    case event_kind::rx_eof: {
      op_slot& s = m.rx;
      if (s.state != op_state::inflight &&
          s.state != op_state::cancel_pending) {
        return reject_step(m, "rx_eof requires inflight slot");
      }
      if (!token_matches_slot(m, s, ev.tok)) {
        return reject_step(m, "I2: RX EOF token mismatch");
      }
      if (s.offered <= 0) return reject_step(m, "RX=0 needs nonzero request");
      if (m.eof) return reject_step(m, "I5: duplicate EOF");
      m.eof = true;  // recorded once; withdraw read, no further read
      m.paused = false;
      s.folded_into_close_round = false;
      const bool last = s.remaining_sqes <= 1;
      if (last) release_lease(m, s);
      finish_attempt(m, s, 0, "rx_eof");
      step_result done;
      done.act = action::settle_target;
      done.tok = s.tok;
      done.reason = "eof_once";
      done.reeval_event = "rbuf_frames_drained_or_peer_round";
      if (last && m.retiring) complete_abort_discard(m);
      return finalize_step(m, done);
    }

    case event_kind::tx_progress: {
      op_slot& s = m.tx;
      if (s.state != op_state::inflight &&
          s.state != op_state::cancel_pending) {
        return reject_step(m, "tx_progress requires inflight slot");
      }
      if (!token_matches_slot(m, s, ev.tok)) {
        return reject_step(m, "I2: TX token mismatch");
      }
      if (ev.result <= 0) return reject_step(m, "tx_progress needs res>0");
      return settle_positive(m, s, ev.result, "tx_progress");
    }

    case event_kind::tx_zero:
    case event_kind::epipe:
    case event_kind::fatal_error: {
      op_slot& s = slot_for(m, ev.dir);
      if (s.state != op_state::inflight &&
          s.state != op_state::cancel_pending) {
        return reject_step(m, "target result requires inflight slot");
      }
      if (!token_matches_slot(m, s, ev.tok)) {
        return reject_step(m, "I2: target token mismatch");
      }
      if (ev.kind == event_kind::tx_zero) {
        if (ev.dir != direction::tx || s.offered <= 0 || ev.result != 0) {
          return reject_step(m, "tx_zero requires nonempty TX res=0");
        }
        return settle_nonpositive(m, s, 0, "tx_zero");
      }
      if (ev.kind == event_kind::epipe) {
        return settle_nonpositive(m, s, -EPIPE, "epipe");
      }
      return settle_nonpositive(m, s, ev.result, "fatal_error");
    }

    case event_kind::eagain: {
      op_slot& s = slot_for(m, ev.dir);
      if (s.state != op_state::inflight &&
          s.state != op_state::cancel_pending) {
        return reject_step(m, "eagain requires inflight slot");
      }
      if (!token_matches_slot(m, s, ev.tok)) {
        return reject_step(m, "I2: EAGAIN token mismatch");
      }
      step_result done;
      done.act = action::rearm;
      done.tok = s.tok;
      done.reason = "eagain_lt_rearm";
      done.reeval_event = m.in_close_round ?
                          "close_round_no_progress" : "lt_readiness";
      if (s.remaining_sqes > 1) {
        // This attempt failed without touching bytes, but other SQEs of the
        // published batch still reference the lease: no busy resubmit and
        // no early exclusivity release.
        --s.remaining_sqes;
        s.result = -EAGAIN;
        s.cause = "eagain";
        done.reeval_event = "lt_readiness_or_batch_cq";
        return finalize_step(m, done);
      }
      release_lease(m, s);  // bytes untouched
      finish_target(m, s, -EAGAIN, "eagain");
      return finalize_step(m, done);
    }

    case event_kind::eintr: {
      op_slot& s = slot_for(m, ev.dir);
      if (s.state != op_state::inflight &&
          s.state != op_state::cancel_pending) {
        return reject_step(m, "eintr requires inflight slot");
      }
      if (!token_matches_slot(m, s, ev.tok)) {
        return reject_step(m, "I2: EINTR token mismatch");
      }
      const direction d = s.tok.dir;
      const uint32_t retries = s.retry_count;
      const bool reapply = !m.retiring && !m.closed && !s.cancel_intent &&
                           retries < kMaxStepRetries;
      release_lease(m, s);
      finish_target(m, s, -EINTR, "eintr");
      step_result done;
      done.tok = s.tok;
      if (reapply) {
        retire_if_safe(m, s);
        const int64_t offered = ev.offered > 0 ? ev.offered : s.offered;
        s = op_slot();
        s.state = op_state::prepared;
        s.tok = mint_token(m, d, false);
        s.offered = offered;
        s.range_begin = 0;
        s.range_end = offered;
        s.retry_count = retries + 1;
        s.lease_held = true;
        if (d == direction::tx) {
          if (offered > m.bytes.wbuf_readable) {
            return reject_step(m, "I3/I4: EINTR reapply exceeds readable");
          }
          m.bytes.tx_leased = offered;
        }
        done.act = action::reserve;
        done.tok = s.tok;
        done.reason = "eintr_new_token";
        done.reeval_event = "publish";
      } else {
        done.act = action::finalize;
        done.reason = "eintr_finalized_during_cancel_or_retire";
        done.reeval_event = "abort_complete";
      }
      return finalize_step(m, done);
    }

    case event_kind::cancel_intent: {
      op_slot& s = slot_for(m, ev.dir);
      if (m.closing || ev.abort) m.retiring = true;
      if (!is_active(s.state)) {
        if (m.retiring) complete_abort_discard(m);
        r.reason = "no_active_target";
        r.reeval_event = "abort_complete";
        return finalize_step(m, r);
      }
      if (!token_matches_slot(m, s, ev.tok)) {
        return reject_step(m, "I2: cancel target token mismatch");
      }
      s.cancel_intent = true;
      if (s.state == op_state::prepared) {
        // Unpublished: withdraw before publication, no cancel CQE needed.
        withdraw_before_publication(m, s);
        r.act = action::withdraw;
        r.tok = s.tok;
        r.reason = "unpublished_withdrawn";
      } else {
        // Published or accepted: resolve consumption ownership and issue a
        // cancel by the original token. No fd-based bulk cancellation.
        if (s.state == op_state::published) {
          r.reason = "published_cancel_ownership";
        } else {
          s.state = op_state::cancel_pending;
          r.reason = "cancel_pending";
        }
        cancel_record* c = issue_cancel(m, s.tok);
        if (c == nullptr) return reject_step(m, "cancel quota exhausted");
        r.act = action::cancel;
        r.tok = c->tok;
        r.reeval_event = "cancel_cqe_or_target_cqe";
      }
      return finalize_step(m, r);
    }

    case event_kind::cancel_cqe: {
      cancel_record* c = find_cancel(m, ev.tok);
      if (c == nullptr || !c->active || c->settled) {
        return reject_step(m, "I6: unknown or duplicate cancel token");
      }
      c->settled = true;
      c->result = ev.result;
      m.cancel_settlements++;  // control ledger only, never a target
      if (ev.result == 0) {
        c->outcome = "hit";
      } else if (ev.result == (-ENOENT)) {
        c->outcome = "not_found";
      } else if (ev.result == (-EALREADY)) {
        c->outcome = "already_completing";
      } else {
        c->outcome = "other_failure";
        m.anomalies++;
        m.error_dead = true;
      }
      op_slot* target = nullptr;
      if (m.rx.state == op_state::cancel_pending ||
          (m.rx.state == op_state::published && m.rx.cancel_intent)) {
        target = &m.rx;
      }
      if (m.tx.state == op_state::cancel_pending ||
          (m.tx.state == op_state::published && m.tx.cancel_intent)) {
        target = &m.tx;
      }
      if (target != nullptr) {
        retire_if_safe(m, *target);
      } else {
        retire_if_safe(m, m.rx);
        retire_if_safe(m, m.tx);
      }
      r.act = action::settle_cancel;
      r.tok = c->tok;
      r.reason = c->outcome;
      r.reeval_event = target != nullptr ? "target_cqe" : "abort_complete";
      if (m.retiring) complete_abort_discard(m);
      return finalize_step(m, r);
    }

    case event_kind::target_canceled: {
      op_slot& s = slot_for(m, ev.dir);
      if (s.state != op_state::cancel_pending &&
          s.state != op_state::inflight) {
        return reject_step(m, "target_canceled requires inflight/canceling");
      }
      if (!token_matches_slot(m, s, ev.tok)) {
        return reject_step(m, "I2: -ECANCELED token mismatch");
      }
      return settle_nonpositive(m, s, -ECANCELED, "target_canceled");
    }

    case event_kind::target_late_positive: {
      op_slot& s = slot_for(m, ev.dir);
      if (s.state != op_state::cancel_pending &&
          !(s.state == op_state::inflight && s.cancel_intent)) {
        return reject_step(m, "late positive requires cancellation race");
      }
      if (!token_matches_slot(m, s, ev.tok)) {
        return reject_step(m, "I2: late positive token mismatch");
      }
      if (ev.result <= 0) {
        return settle_nonpositive(m, s, ev.result, "late_nonpositive");
      }
      // Never discard a positive completion just because a cancel flag is set.
      return settle_positive(m, s, ev.result, "late_positive_settled");
    }

    case event_kind::retire: {
      m.retiring = true;
      if (valid_token(ev.tok)) {
        if (ev.tok.conn_id != m.conn_id) {
          return reject_step(m, "I2: foreign token cannot retire connection");
        }
        op_slot* hit = nullptr;
        if (identical(m.rx.tok, ev.tok)) hit = &m.rx;
        if (identical(m.tx.tok, ev.tok)) hit = &m.tx;
        if (hit != nullptr) {
          if (is_active(hit->state) || hit->kernel_may_access) {
            return reject_step(m, "I3: premature reuse while kernel accesses");
          }
          if (!can_reuse_slot(m, *hit)) {
            return reject_step(m, "I6: old cancel or callback still borrows");
          }
          hit->state = op_state::retired;
          r.act = action::retire;
          r.tok = hit->tok;
          r.reason = "token_retired";
        } else {
          return reject_step(m, "I2: retire token not found");
        }
      } else {
        retire_if_safe(m, m.rx);
        retire_if_safe(m, m.tx);
        r.act = action::abort;
        r.reason = "retirement_requested";
      }
      complete_abort_discard(m);
      r.reeval_event = m.abort_completed ? "none" : "cancel_cqe_or_target_cqe";
      return finalize_step(m, r);
    }

    case event_kind::unknown_token:
    case event_kind::duplicate_token: {
      // Reject, record as anomaly, isolate for review. Never silently release
      // an unknown lease or invoke the current connection for a foreign token.
      m.anomalies++;
      r.ok = false;
      r.act = action::reject;
      if (ev.tok.conn_id != m.conn_id) {
        r.reason = "foreign_token_isolated";
      } else if (ev.kind == event_kind::duplicate_token &&
                 ((identical(m.rx.tok, ev.tok) && m.rx.settled) ||
                  (identical(m.tx.tok, ev.tok) && m.tx.settled))) {
        r.reason = "duplicate_settlement_rejected";
      } else {
        r.reason = "unknown_token_isolated";
      }
      r.tok = ev.tok;
      return finalize_step(m, r);
    }

    case event_kind::deadline: {
      if (queue_count(m) > 0 || has_any_pending_cancel(m) ||
          is_active(m.rx.state) || is_active(m.tx.state)) {
        m.slept_while_runnable++;
        return reject_step(m, "I7: runnable backlog must not sleep");
      }
      r.act = action::none;
      r.reason = "deadline_waker";
      r.reeval_event = "lt_readiness";
      return finalize_step(m, r);
    }
  }
  return reject_step(m, "unknown event kind");
}

// ---------------------------------------------------------------------------
// Executor-side helpers for setting up deterministic checks
// ---------------------------------------------------------------------------

inline machine make_machine(uint64_t conn_id = 0x1122334455667788ULL,
                            int64_t wbuf_capacity = 64,
                            int64_t max_pending = 64,
                            int64_t rbuf_capacity = 64) noexcept {
  machine m;
  m.conn_id = conn_id;
  m.bytes.wbuf_capacity = wbuf_capacity;
  m.bytes.effective_max_pending = max_pending;
  m.bytes.rbuf_capacity = rbuf_capacity;
  return m;
}

inline bool admit_wbuf(machine& m, int64_t n) noexcept {
  if (n <= 0 ||
      n > m.bytes.wbuf_capacity - m.bytes.wbuf_readable ||
      n > m.bytes.effective_max_pending - m.bytes.pending_bytes) {
    return false;
  }
  m.bytes.wbuf_readable += n;
  m.bytes.pending_bytes += n;
  m.bytes.admitted += n;
  return true;
}

inline bool admit_rbuf(machine& m, int64_t n) noexcept {
  if (n <= 0 || n > m.bytes.rbuf_capacity - m.bytes.rbuf_readable) {
    return false;
  }
  m.bytes.rbuf_readable += n;
  return true;
}

inline bool set_frames(machine& m, const int64_t* lens, int count) noexcept {
  if (lens == nullptr || count <= 0 || count > kMaxFrames) return false;
  for (int i = 0; i < count; ++i) {
    if (lens[i] <= 0) return false;
    m.bytes.frame_lengths[i] = lens[i];
  }
  m.bytes.frame_count = count;
  m.bytes.frame_index = 0;
  m.bytes.frame_remain = lens[0];
  return true;
}

inline int64_t close_round_dealt(int64_t queued_before,
                                 int64_t newly_committed,
                                 int64_t queued_after) noexcept {
  return queued_before + newly_committed - queued_after;
}

// C1: measure once, then debit only inside a productive round, saturated at 0.
inline bool request_close(machine& m, int64_t snapshot) noexcept {
  m.close_calls++;
  if (m.budget_measured) {
    if (m.close_input_bytes != m.close_budget_prev) m.remeasure_count++;
    return true;  // repeated close is merged, never re-measures
  }
  if (snapshot < 0) return false;
  m.budget_measured = true;
  m.close_input_bytes = snapshot;
  m.close_budget_prev = snapshot;
  m.closing = true;
  return true;
}

inline bool apply_close_round(machine& m, int64_t queued_before,
                              int64_t newly_committed, int64_t queued_after,
                              int served) noexcept {
  if (!m.in_close_round || !m.budget_measured) return false;
  const int64_t dealt = close_round_dealt(queued_before, newly_committed,
                                          queued_after);
  if (dealt < 0 || m.bytes.rbuf_readable < queued_after) return false;
  m.bytes.rbuf_readable = queued_after;  // served bytes leave rbuf
  if (served > 0 && dealt > 0) {
    const int64_t next = m.close_input_bytes - dealt;
    m.close_input_bytes = next > 0 ? next : 0;
    if (m.close_input_bytes > m.close_budget_prev) m.remeasure_count++;
    m.close_budget_prev = m.close_input_bytes;
    m.dealt_total += dealt;
  }
  m.in_close_round = false;
  return true;
}

// ---------------------------------------------------------------------------
// Built-in deterministic checks (I1-I8, guards, C-1/C-2/C-3, controls)
// ---------------------------------------------------------------------------

inline std::string& check_log() {
  static std::string log;
  return log;
}

inline void expect_true(bool cond, const char* name,
                        const char* detail) {
  if (!cond) {
    check_log() += "FAIL ";
    check_log() += name;
    check_log() += ": ";
    check_log() += detail;
    check_log() += "\n";
  }
}

inline void expect_eq(int64_t got, int64_t want, const char* name,
                      const char* detail) {
  if (got != want) {
    check_log() += "FAIL ";
    check_log() += name;
    check_log() += ": ";
    check_log() += detail;
    check_log() += " (got ";
    check_log() += std::to_string(got);
    check_log() += ", want ";
    check_log() += std::to_string(want);
    check_log() += ")\n";
  }
}

inline event make_target_event(event_kind k, direction d, const token& t,
                               int64_t result = 0) noexcept {
  event ev;
  ev.kind = k;
  ev.dir = d;
  ev.tok = t;
  ev.result = result;
  return ev;
}

inline bool assert_valid(const machine& m, const char* name) {
  const invariant_report rep = check_invariants(m);
  expect_true(rep.ok, name, rep.ok ? "" : rep.invariant);
  return rep.ok;
}

// C-1: pending 16/16/9/0, frames 0/0/1/2, first FIN only after settlement.
inline bool check_c1() {
  machine m = make_machine();
  const int64_t lens[2] = {12, 9};
  expect_true(admit_wbuf(m, 21) && set_frames(m, lens, 2),
              "C-1 setup", "admission and frames");

  event intent;
  intent.kind = event_kind::intent;
  intent.dir = direction::tx;
  intent.offered = 21;
  intent.range_begin = 0;
  intent.range_end = 21;
  step_result sr = step(m, intent);
  expect_true(sr.ok && sr.act == action::reserve, "C-1 prepare",
              sr.ok ? "reserve" : sr.reason);
  const token tok = sr.tok;

  // Four SQEs of one published batch yield the four scripted CQEs; no new
  // submission is issued once close is requested.
  event pub;
  pub.kind = event_kind::publish;
  pub.dir = direction::tx;
  pub.submitted = 4;
  pub.consumed = 0;
  sr = step(m, pub);
  expect_true(sr.ok && m.tx.state == op_state::published &&
              m.tx.kernel_may_access, "C-1 publish",
              sr.ok ? "published" : sr.reason);
  event acc = make_target_event(event_kind::accepted, direction::tx, tok);
  acc.submitted = 4;
  acc.consumed = 4;
  sr = step(m, acc);
  expect_true(sr.ok && m.tx.state == op_state::inflight,
              "C-1 accepted", sr.ok ? "inflight" : sr.reason);

  m.closing = true;
  m.pending_fin_intent = true;
  const int64_t want_pending[4] = {16, 16, 9, 0};
  const int64_t want_frames[4] = {0, 0, 1, 2};
  const event_kind kinds[4] = {event_kind::tx_progress, event_kind::eagain,
                               event_kind::tx_progress,
                               event_kind::tx_progress};
  const int64_t results[4] = {5, -EAGAIN, 7, 9};
  for (int i = 0; i < 4; ++i) {
    sr = step(m, make_target_event(kinds[i], direction::tx, tok, results[i]));
    expect_true(sr.ok, "C-1 step", sr.reason);
    expect_eq(m.bytes.pending_bytes, want_pending[i], "C-1 pending",
              "pending after settlement");
    expect_eq(m.bytes.complete_frames, want_frames[i], "C-1 frames",
              "cumulative complete frames");
    expect_eq(static_cast<int64_t>(m.tx_submissions), 1, "C-1 submissions",
              "no new submission after close");
    const guard_decision fin = eval_fin_guard(m);
    const step_result gr = apply_fin_guard(m);
    if (i < 3) {
      expect_true(!fin.allowed && gr.act == action::fin_refused,
                  "C-1 early FIN", "FIN before last settlement");
      expect_true(m.pending_fin_intent && m.pending_fin_reeval != nullptr &&
                  !m.fin_sent,
                  "C-1 retained intent", "refusal retains intent and waker");
    } else {
      expect_true(fin.allowed && gr.act == action::fin_allowed && m.fin_sent,
                  "C-1 late FIN", "FIN after last settlement");
    }
    assert_valid(m, "C-1 invariants");
  }
  expect_eq(m.bytes.sent, 21, "C-1 sent", "all bytes sent");
  expect_eq(m.bytes.discarded, 0, "C-1 discarded", "no discard on normal path");
  return check_log().empty();
}

// C-2: dealt=16, budget 0, repeated close does not re-measure.
inline bool check_c2() {
  machine m = make_machine();
  expect_true(admit_rbuf(m, 16), "C-2 setup", "16 B snapshot");
  event intent;
  intent.kind = event_kind::intent;
  intent.dir = direction::rx;
  intent.offered = 8;
  intent.range_begin = 16;  // disjoint from rbuf_readable
  intent.range_end = 24;
  step_result sr = step(m, intent);
  expect_true(sr.ok && sr.act == action::reserve, "C-2 rx prepare",
              sr.ok ? "reserve" : sr.reason);
  const token tok = sr.tok;
  event pub;
  pub.kind = event_kind::publish;
  pub.dir = direction::rx;
  pub.submitted = 1;
  sr = step(m, pub);
  expect_true(sr.ok, "C-2 rx publish", sr.reason);
  sr = step(m, make_target_event(event_kind::accepted, direction::rx, tok));
  expect_true(sr.ok, "C-2 rx inflight", sr.reason);

  m.paused = true;  // RX in flight when pause occurs
  expect_true(request_close(m, 16), "C-2 first close", "snapshot 16");
  expect_eq(m.close_input_bytes, 16, "C-2 budget", "first snapshot");

  // Ordinary RX intent is refused while paused; only the close round may
  // cross the barrier.
  event ordinary = intent;
  sr = step(m, ordinary);
  expect_true(!sr.ok, "C-2 paused guard", "no new ordinary read");

  m.in_close_round = true;
  m.rx.folded_into_close_round = true;
  sr = step(m, make_target_event(event_kind::rx_commit, direction::rx, tok, 8));
  expect_true(sr.ok && m.bytes.rbuf_readable == 24,
              "C-2 folded RX commit", sr.reason);
  expect_eq(m.bytes.rx_committed, 8, "C-2 rx committed", "8 new bytes");

  // 16 B snapshot + 8 B newly committed - 8 B left = 16 B dealt. The
  // round serves 16 B and leaves 8 B buffered; those 8 B create no budget.
  expect_true(apply_close_round(m, 16, 8, 8, 2), "C-2 round",
              "debt calculation");
  expect_eq(m.dealt_total, 16, "C-2 dealt", "dealt = 16");
  expect_eq(m.close_input_bytes, 0, "C-2 remaining budget", "saturated at 0");
  expect_eq(m.bytes.rbuf_readable, 8, "C-2 queued_after", "8 B remain");
  assert_valid(m, "C-2 invariants after round");

  expect_true(request_close(m, 8), "C-2 repeated close", "merged");
  expect_eq(m.close_input_bytes, 0, "C-2 no re-measure", "budget stays 0");
  expect_eq(m.remeasure_count, 0u, "C-2 remeasure count", "strictly zero");
  expect_eq(m.close_calls, 2, "C-2 close calls", "second call recorded");
  const guard_decision fin = eval_fin_guard(m);
  expect_true(fin.allowed, "C-2 FIN guard", "round settled and wbuf empty");
  assert_valid(m, "C-2 invariants after repeated close");
  return check_log().empty();
}

// C-3: reverse arrival orders, 6 sent / 14 discarded, callback once, fd reuse.
inline bool check_c3() {
  for (int order = 0; order < 2; ++order) {
    machine m = make_machine(0xaabbccddeeff0011ULL);
    const int64_t lens[1] = {20};
    expect_true(admit_wbuf(m, 20) && set_frames(m, lens, 1),
                "C-3 setup", "20 B segment");
    event intent;
    intent.kind = event_kind::intent;
    intent.dir = direction::tx;
    intent.offered = 20;
    intent.range_begin = 0;
    intent.range_end = 20;
    step_result sr = step(m, intent);
    expect_true(sr.ok, "C-3 prepare", sr.reason);
    const token old_tok = sr.tok;
    event pub;
    pub.kind = event_kind::publish;
    pub.dir = direction::tx;
    pub.submitted = 1;
    sr = step(m, pub);
    expect_true(sr.ok, "C-3 publish", sr.reason);
    sr = step(m, make_target_event(event_kind::accepted, direction::tx,
                                   old_tok));
    expect_true(sr.ok, "C-3 inflight", sr.reason);

    event abort;
    abort.kind = event_kind::cancel_intent;
    abort.dir = direction::tx;
    abort.tok = old_tok;
    abort.abort = true;
    sr = step(m, abort);
    expect_true(sr.ok && sr.act == action::cancel &&
                m.tx.state == op_state::cancel_pending,
                "C-3 cancel intent", sr.reason);
    const token cancel_tok = sr.tok;
    expect_true(!identical(cancel_tok, old_tok) && cancel_tok.control,
                "C-3 control token", "independent cancel ledger");

    event cancel_cqe = make_target_event(event_kind::cancel_cqe,
                                         direction::tx, cancel_tok, -EALREADY);
    event late = make_target_event(event_kind::target_late_positive,
                                   direction::tx, old_tok, 6);
    if (order == 0) {
      sr = step(m, cancel_cqe);
      expect_true(sr.ok && m.tx.state == op_state::cancel_pending &&
                  m.cancel_settlements == 1 && m.target_settlements == 0,
                  "C-3 cancel first", "control settled, target awaits");
      sr = step(m, late);
      expect_true(sr.ok && m.bytes.sent == 6, "C-3 late +6", sr.reason);
    } else {
      sr = step(m, late);
      expect_true(sr.ok && m.bytes.sent == 6, "C-3 +6 first", sr.reason);
      expect_true(m.cancel_settlements == 0,
                  "C-3 target still reserves token",
                  "old token kept until cancel settles");
      sr = step(m, cancel_cqe);
      expect_true(sr.ok && m.cancel_settlements == 1,
                  "C-3 cancel second", sr.reason);
    }
    event ret;
    ret.kind = event_kind::retire;
    sr = step(m, ret);
    expect_true(sr.ok && m.abort_completed, "C-3 abort completion",
                sr.reason);
    expect_eq(m.bytes.sent, 6, "C-3 sent", "6 B settled");
    expect_eq(m.bytes.discarded, 14, "C-3 discarded", "14 B discarded");
    expect_eq(m.bytes.pending_bytes, 0, "C-3 pending", "net drop of 20");
    expect_eq(m.bytes.admitted, 20, "C-3 conservation", "admitted unchanged");
    expect_eq(static_cast<int64_t>(m.callback_count), 1, "C-3 callback",
              "exactly once");
    expect_eq(static_cast<int64_t>(m.tx_submissions), 1, "C-3 no new TX",
              "single submission");
    expect_true(!m.fin_sent && m.closed, "C-3 abort not FIN",
                "no graceful FIN on abort");
    assert_valid(m, "C-3 invariants");

    // New connection reuses integer fd; old token must not touch it.
    machine fresh = make_machine(0x9988776655443322ULL);
    fresh.fd = m.fd;
    const uint32_t anomalies_before = fresh.anomalies;
    event foreign;
    foreign.kind = event_kind::unknown_token;
    foreign.tok = old_tok;
    foreign.conn_id = fresh.conn_id;
    sr = step(fresh, foreign);
    expect_true(!sr.ok && fresh.anomalies == anomalies_before + 1,
                "C-3 fd reuse", "old token isolated");
    expect_eq(fresh.bytes.pending_bytes, 0, "C-3 fresh ledger",
              "no silent lease release");
    expect_true(!matches_completion(old_tok, fresh.tx.tok),
                "C-3 identity", "old token cannot match new connection");
    assert_valid(fresh, "C-3 fresh invariants");
  }
  return check_log().empty();
}

// Negative controls that MUST fail check_invariants: early lease return and
// double debit of one completion.
inline bool check_negative_controls() {
  {
    machine m = make_machine();
    expect_true(admit_wbuf(m, 21), "NC-early setup", "admit 21");
    const int64_t lens[1] = {21};
    expect_true(set_frames(m, lens, 1), "NC-early frames", "single frame");
    event intent;
    intent.kind = event_kind::intent;
    intent.dir = direction::tx;
    intent.offered = 21;
    intent.range_end = 21;
    step_result sr = step(m, intent);
    expect_true(sr.ok, "NC-early prepare", sr.reason);
    const token tok = sr.tok;
    event pub;
    pub.kind = event_kind::publish;
    pub.dir = direction::tx;
    pub.submitted = 1;
    sr = step(m, pub);
    expect_true(sr.ok, "NC-early publish", sr.reason);
    sr = step(m, make_target_event(event_kind::accepted, direction::tx, tok));
    expect_true(sr.ok, "NC-early inflight", sr.reason);
    // Buggy executor returns the lease while the kernel may still access it.
    m.bytes.tx_leased = 0;
    m.tx.lease_held = false;
    m.tx.kernel_may_access = false;
    const invariant_report rep = check_invariants(m);
    expect_true(!rep.ok, "NC-early lease return MUST fail",
                "early lease return must be caught");
    // step() must also refuse to retire an active slot.
    event ret;
    ret.kind = event_kind::retire;
    ret.tok = tok;
    sr = step(m, ret);
    expect_true(!sr.ok, "NC-early retire refusal",
                "active slot cannot be retired");
  }
  {
    machine m = make_machine();
    expect_true(admit_wbuf(m, 21), "NC-double setup", "admit 21");
    const int64_t lens[1] = {21};
    expect_true(set_frames(m, lens, 1), "NC-double frames", "single frame");
    event intent;
    intent.kind = event_kind::intent;
    intent.dir = direction::tx;
    intent.offered = 21;
    intent.range_end = 21;
    step_result sr = step(m, intent);
    expect_true(sr.ok, "NC-double prepare", sr.reason);
    const token tok = sr.tok;
    event pub;
    pub.kind = event_kind::publish;
    pub.dir = direction::tx;
    pub.submitted = 1;
    sr = step(m, pub);
    sr = step(m, make_target_event(event_kind::accepted, direction::tx, tok));
    expect_true(sr.ok, "NC-double inflight", sr.reason);
    sr = step(m, make_target_event(event_kind::tx_progress, direction::tx,
                                   tok, 5));
    expect_true(sr.ok && m.bytes.pending_bytes == 16,
                "NC-double first debit", "pending 16");
    // A duplicate positive CQE must be rejected (exactly-once settlement).
    sr = step(m, make_target_event(event_kind::tx_progress, direction::tx,
                                   tok, 5));
    expect_true(!sr.ok && m.bytes.pending_bytes == 16,
                "NC-double duplicate CQE", "no second debit");
    // Buggy settlement debits the same 5 B a second time.
    m.bytes.pending_bytes -= 5;
    m.bytes.wbuf_readable -= 5;
    m.bytes.sent += 5;
    const invariant_report rep = check_invariants(m);
    expect_true(!rep.ok, "NC-double debit MUST fail",
                "double debit must be caught");
  }
  return check_log().empty();
}

// Combined guards: positive and negative cases.
inline bool check_guards() {
  machine m = make_machine();
  expect_true(!eval_fin_guard(m).allowed, "guard negative not_closing",
              "open connection cannot FIN");
  m.closing = true;
  guard_decision d = eval_fin_guard(m);
  expect_true(d.allowed, "guard positive FIN", "clean closing");
  expect_true(eval_read_intent_guard(m).allowed &&
              eval_write_intent_guard(m).allowed,
              "guard positive intents", "clean open");

  // tx_busy refuses FIN, retains pending intent, names re-evaluation event.
  expect_true(admit_wbuf(m, 8), "guard setup", "admit 8");
  const int64_t lens[1] = {8};
  expect_true(set_frames(m, lens, 1), "guard frames", "single frame");
  event intent;
  intent.kind = event_kind::intent;
  intent.dir = direction::tx;
  intent.offered = 8;
  intent.range_end = 8;
  step_result sr = step(m, intent);
  expect_true(sr.ok, "guard tx prepare", sr.reason);
  d = eval_fin_guard(m);
  expect_true(!d.allowed && d.intent_retained &&
              d.reeval_event != nullptr && m.closing,
              "guard negative tx_busy", "FIN retained with waker");
  step_result refused = apply_fin_guard(m);
  expect_true(refused.act == action::fin_refused && m.pending_fin_intent &&
              m.pending_fin_reeval != nullptr && !m.fin_sent,
              "guard refusal effect", "intent retained, FIN not sent");

  // rx_barrier blocks ordinary reads, but a normal RX waiting for peer FIN
  // must not block local half-close.
  machine clean = make_machine();
  clean.closing = true;
  clean.paused = true;
  d = eval_fin_guard(clean);
  expect_true(d.allowed, "guard normal RX does not block FIN",
              "rx_barrier not projected onto FIN");
  expect_true(!eval_read_intent_guard(clean).allowed,
              "guard negative rx_barrier", "paused ordinary read");
  clean.eof = true;
  expect_true(!eval_read_intent_guard(clean).allowed,
              "guard negative EOF", "no RX after EOF");
  expect_true(eval_fin_guard(clean).allowed,
              "guard positive FIN at EOF", "peer FIN re-evaluates local FIN");

  // retiring refuses everything.
  clean.retiring = true;
  expect_true(!eval_fin_guard(clean).allowed &&
              !eval_read_intent_guard(clean).allowed &&
              !eval_write_intent_guard(clean).allowed,
              "guard negative retiring", "no new user data actions");
  assert_valid(clean, "guard invariants");
  return check_log().empty();
}

// Minimum transition table coverage and identity checks.
inline bool check_transition_table() {
  // Capacity/SQ shortage: queue unreserved, withdraw before publication.
  {
    machine m = make_machine();
    event ev;
    ev.kind = event_kind::sq_shortage;
    ev.dir = direction::tx;
    ev.offered = 4;
    step_result sr = step(m, ev);
    expect_true(sr.ok && sr.act == action::queue && queue_count(m) == 1,
                "table queue", "unreserved work queued");
    sr = step(m, ev);
    expect_true(sr.ok && queue_count(m) == 1, "table de-duplicate",
                "same intent not queued twice");
    ev.kind = event_kind::intent;
    ev.offered = 8;
    ev.range_end = 8;
    expect_true(admit_wbuf(m, 8), "table admit", "admit 8");
    sr = step(m, ev);
    expect_true(sr.ok && m.tx.state == op_state::prepared,
                "table prepare", "prepared");
    ev.kind = event_kind::capacity_shortage;
    ev.published = false;
    sr = step(m, ev);
    expect_true(sr.ok && sr.act == action::withdraw &&
                m.tx.state == op_state::retired && m.bytes.tx_leased == 0,
                "table withdraw", "unpublished lease returned");
  }
  // Publish, short submit, consumed prefix, published cannot withdraw.
  {
    machine m = make_machine();
    expect_true(admit_wbuf(m, 5), "table pub admit", "admit 5");
    event ev;
    ev.kind = event_kind::intent;
    ev.dir = direction::tx;
    ev.offered = 5;
    ev.range_end = 5;
    step_result sr = step(m, ev);
    const token tok = sr.tok;
    ev.kind = event_kind::publish;
    ev.submitted = 1;
    ev.consumed = 0;
    sr = step(m, ev);
    expect_true(sr.ok && m.tx.kernel_may_access, "table publish",
                "fd pinned before consumption proof");
    ev.kind = event_kind::short_submit;
    ev.submitted = 0;
    sr = step(m, ev);
    expect_true(sr.ok && m.tx.state == op_state::published &&
                m.tx.kernel_may_access, "table short submit",
                "batch kept, no duplicate resend");
    ev.kind = event_kind::consumed_prefix;
    ev.consumed = 1;
    sr = step(m, ev);
    expect_true(sr.ok && m.tx.consumed == 1, "table consumed prefix",
                "SQ head verified");
    ev.kind = event_kind::capacity_shortage;
    ev.published = true;
    sr = step(m, ev);
    expect_true(!sr.ok, "table published withdraw forbidden",
                "published SQE is not a local task");
    ev.kind = event_kind::accepted;
    sr = step(m, ev);
    expect_true(sr.ok && m.tx.state == op_state::inflight,
                "table accepted", "inflight");
    assert_valid(m, "table publish invariants");
    sr = step(m, make_target_event(event_kind::unknown_token, direction::tx,
                                   tok, 5));
    expect_true(!sr.ok, "table unknown token", "rejected and isolated");
    sr = step(m, make_target_event(event_kind::duplicate_token, direction::tx,
                                   tok, 5));
    expect_true(!sr.ok, "table duplicate token", "rejected");
  }
  // RX >0, RX=0 EOF, EOF no RX, RX>offered rejected.
  {
    machine m = make_machine();
    event intent;
    intent.kind = event_kind::intent;
    intent.dir = direction::rx;
    intent.offered = 4;
    intent.range_begin = 0;
    intent.range_end = 4;
    step_result sr = step(m, intent);
    const token tok = sr.tok;
    event pub;
    pub.kind = event_kind::publish;
    pub.dir = direction::rx;
    pub.submitted = 1;
    sr = step(m, pub);
    sr = step(m, make_target_event(event_kind::accepted, direction::rx, tok));
    expect_true(sr.ok, "table rx inflight", sr.reason);
    sr = step(m, make_target_event(event_kind::rx_commit, direction::rx,
                                   tok, 5));
    expect_true(!sr.ok, "table RX>offered", "I3 bound");
    sr = step(m, make_target_event(event_kind::rx_commit, direction::rx,
                                   tok, 3));
    expect_true(sr.ok && m.bytes.rbuf_readable == 3 &&
                m.bytes.rx_committed == 3, "table RX>0", "commit 3");
    assert_valid(m, "table RX invariants");

    intent.range_begin = 3;
    intent.range_end = 7;
    sr = step(m, intent);
    expect_true(sr.ok, "table rx prepare 2", sr.reason);
    const token tok2 = sr.tok;
    pub.dir = direction::rx;
    step(m, pub);
    step(m, make_target_event(event_kind::accepted, direction::rx, tok2));
    sr = step(m, make_target_event(event_kind::rx_eof, direction::rx,
                                   tok2, 0));
    expect_true(sr.ok && m.eof && m.rx.state == op_state::retired,
                "table RX=0 EOF", "EOF once, withdraw read");
    sr = step(m, intent);
    expect_true(!sr.ok, "table EOF no RX", "I5");
    assert_valid(m, "table EOF invariants");
  }
  // TX zero, EPIPE, EAGAIN, EINTR, fatal error.
  {
    machine m = make_machine();
    const int64_t lens[1] = {9};
    expect_true(admit_wbuf(m, 9) && set_frames(m, lens, 1),
                "table errors setup", "9 B");
    event intent;
    intent.kind = event_kind::intent;
    intent.dir = direction::tx;
    intent.offered = 9;
    intent.range_end = 9;
    step_result sr = step(m, intent);
    const token tok = sr.tok;
    event pub;
    pub.kind = event_kind::publish;
    pub.dir = direction::tx;
    pub.submitted = 1;
    step(m, pub);
    step(m, make_target_event(event_kind::accepted, direction::tx, tok));
    sr = step(m, make_target_event(event_kind::eagain, direction::tx,
                                   tok, -EAGAIN));
    expect_true(sr.ok && sr.act == action::rearm &&
                m.bytes.pending_bytes == 9, "table EAGAIN",
                "bytes untouched, LT rearm");
    assert_valid(m, "table EAGAIN invariants");

    // A fresh attempt is required after EAGAIN finalized the old token.
    sr = step(m, intent);
    expect_true(sr.ok, "table re-intent after EAGAIN", sr.reason);
    const token again_tok = sr.tok;
    step(m, pub);
    step(m, make_target_event(event_kind::accepted, direction::tx,
                              again_tok));
    event eintr = make_target_event(event_kind::eintr, direction::tx,
                                    again_tok, -EINTR);
    eintr.offered = 9;
    sr = step(m, eintr);
    expect_true(sr.ok && sr.act == action::reserve &&
                !identical(sr.tok, again_tok), "table EINTR", "new token");
    const token tok2 = sr.tok;
    pub.dir = direction::tx;
    step(m, pub);
    step(m, make_target_event(event_kind::accepted, direction::tx, tok2));
    sr = step(m, make_target_event(event_kind::epipe, direction::tx,
                                   tok2, -EPIPE));
    expect_true(sr.ok && m.epipe_writes == 1 && m.error_dead &&
                m.bytes.pending_bytes == 9, "table EPIPE",
                "dead, cause preserved");
    assert_valid(m, "table EPIPE invariants");

    machine mf = make_machine();
    expect_true(admit_wbuf(mf, 9), "table fatal setup", "admit 9");
    event fi;
    fi.kind = event_kind::intent;
    fi.dir = direction::tx;
    fi.offered = 9;
    fi.range_end = 9;
    step_result fr = step(mf, fi);
    const token ftok = fr.tok;
    event fpub;
    fpub.kind = event_kind::publish;
    fpub.dir = direction::tx;
    fpub.submitted = 1;
    step(mf, fpub);
    step(mf, make_target_event(event_kind::accepted, direction::tx, ftok));
    fr = step(mf, make_target_event(event_kind::fatal_error, direction::tx,
                                    ftok, -EIO));
    expect_true(fr.ok && mf.error_dead && mf.bytes.pending_bytes == 9,
                "table fatal_error", "escalated, no retry");
    assert_valid(mf, "table fatal invariants");
  }
  {
    machine m = make_machine();
    const int64_t lens[1] = {4};
    expect_true(admit_wbuf(m, 4) && set_frames(m, lens, 1),
                "table tx0 setup", "4 B");
    event intent;
    intent.kind = event_kind::intent;
    intent.dir = direction::tx;
    intent.offered = 4;
    intent.range_end = 4;
    step_result sr = step(m, intent);
    const token tok = sr.tok;
    event pub;
    pub.kind = event_kind::publish;
    pub.dir = direction::tx;
    pub.submitted = 1;
    step(m, pub);
    step(m, make_target_event(event_kind::accepted, direction::tx, tok));
    sr = step(m, make_target_event(event_kind::tx_zero, direction::tx,
                                   tok, 0));
    expect_true(sr.ok && m.error_dead && m.bytes.pending_bytes == 4,
                "table nonempty TX=0", "error path, no retry");
    assert_valid(m, "table TX=0 invariants");
  }
  // Cancel intent variants and cancel CQE outcomes.
  {
    machine m = make_machine();
    event intent;
    intent.kind = event_kind::intent;
    intent.dir = direction::tx;
    intent.offered = 3;
    intent.range_end = 3;
    expect_true(admit_wbuf(m, 3), "table cancel admit", "3 B");
    step_result sr = step(m, intent);
    const token tok = sr.tok;
    event c;
    c.kind = event_kind::cancel_intent;
    c.dir = direction::tx;
    c.tok = tok;
    sr = step(m, c);
    expect_true(sr.ok && sr.act == action::withdraw &&
                m.cancel_issued == 0, "table unpublished cancel",
                "withdraw before publication");
    assert_valid(m, "table cancel invariants");
  }
  {
    machine m = make_machine();
    expect_true(admit_wbuf(m, 5), "table cancel2 admit", "5 B");
    const int64_t lens[1] = {5};
    expect_true(set_frames(m, lens, 1), "table cancel2 frames", "5 B");
    event intent;
    intent.kind = event_kind::intent;
    intent.dir = direction::tx;
    intent.offered = 5;
    intent.range_end = 5;
    step_result sr = step(m, intent);
    const token tok = sr.tok;
    event pub;
    pub.kind = event_kind::publish;
    pub.dir = direction::tx;
    pub.submitted = 1;
    step(m, pub);
    step(m, make_target_event(event_kind::accepted, direction::tx, tok));
    event c;
    c.kind = event_kind::cancel_intent;
    c.dir = direction::tx;
    c.tok = tok;
    sr = step(m, c);
    expect_true(sr.ok && sr.act == action::cancel &&
                m.tx.state == op_state::cancel_pending,
                "table inflight cancel", "cancel by original token");
    const token ctok = sr.tok;
    // Cancel CQE 0 / -ENOENT / -EALREADY only settle the control ledger.
    const int64_t codes[3] = {0, -ENOENT, -EALREADY};
    for (int i = 0; i < 3; ++i) {
      machine mc = m;
      step_result cr = step(mc, make_target_event(event_kind::cancel_cqe,
                                                  direction::tx, ctok,
                                                  codes[i]));
      expect_true(cr.ok && mc.cancel_settlements == 1 &&
                  mc.target_settlements == 0 &&
                  mc.tx.state == op_state::cancel_pending,
                  "table cancel CQE", "no synthesized target result");
      assert_valid(mc, "table cancel CQE invariants");
    }
    machine mo = m;
    step_result other = step(mo, make_target_event(event_kind::cancel_cqe,
                                                   direction::tx, ctok,
                                                   -EIO));
    expect_true(other.ok && mo.cancels[0].outcome != nullptr &&
                mo.error_dead, "table other cancel error",
                "recorded and escalated");
    // -ECANCELED without cancel intent is a fault, never swallowed.
    machine mu = make_machine();
    expect_true(admit_wbuf(mu, 5), "table unexpected admit", "5 B");
    event intent2;
    intent2.kind = event_kind::intent;
    intent2.dir = direction::tx;
    intent2.offered = 5;
    intent2.range_end = 5;
    step_result ur = step(mu, intent2);
    const token utok = ur.tok;
    event pubu;
    pubu.kind = event_kind::publish;
    pubu.dir = direction::tx;
    pubu.submitted = 1;
    step(mu, pubu);
    step(mu, make_target_event(event_kind::accepted, direction::tx, utok));
    ur = step(mu, make_target_event(event_kind::target_canceled,
                                    direction::tx, utok, -ECANCELED));
    expect_true(ur.ok && mu.anomalies > 0,
                "table unexpected -ECANCELED", "reported as fault");
    assert_valid(mu, "table unexpected cancel invariants");
  }
  // Deadline waker and retry bound.
  {
    machine m = make_machine();
    event deadline;
    deadline.kind = event_kind::deadline;
    step_result sr = step(m, deadline);
    expect_true(sr.ok && m.current_waker == waker::lt_readiness,
                "table idle deadline", "LT waker");
    expect_true(sr.ok && m.current_waker == waker::lt_readiness,
                "table deadline", "no stall without waker");
    sr = step(m, deadline);
    expect_true(sr.ok, "table repeated deadline", "safe when idle");
  }
  // Token identity includes every field.
  {
    machine id_m;
    token a = mint_token(id_m, direction::rx, false);
    token b = a;
    expect_true(identical(a, b) && matches_completion(a, b),
                "identity exact", "same fields match");
    b.ring_epoch++;
    expect_true(!matches_completion(a, b), "identity epoch", "epoch mismatch");
    b = a;
    b.generation++;
    expect_true(!matches_completion(a, b), "identity generation",
                "generation mismatch");
    b = a;
    b.conn_id++;
    expect_true(!matches_completion(a, b), "identity conn_id",
                "full conn_id mismatch");
    b = a;
    b.dir = direction::tx;
    expect_true(!matches_completion(a, b), "identity direction",
                "direction mismatch");
    b = a;
    b.sequence++;
    expect_true(!matches_completion(a, b), "identity sequence",
                "sequence mismatch");
    b = a;
    b.slot++;
    expect_true(!matches_completion(a, b), "identity slot",
                "slot mismatch");
  }
  return check_log().empty();
}

// Entry point for verify/suites/io_op_model_test.cpp.
inline bool run_all_checks() {
  check_log().clear();
  check_c1();
  check_c2();
  check_c3();
  check_negative_controls();
  check_guards();
  check_transition_table();
  return check_log().empty();
}

}  // namespace io_op_spec
