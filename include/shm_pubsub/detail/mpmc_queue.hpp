#ifndef SHM_PUBSUB_DETAIL_MPMC_QUEUE_HPP_
#define SHM_PUBSUB_DETAIL_MPMC_QUEUE_HPP_

#include <atomic>
#include <cstdint>

#include "shm_pubsub/detail/fault_injection.hpp"

namespace shm_pubsub {
namespace detail {

constexpr uint32_t kTombstone = 0xffffffffu;

// Result of try_enqueue_decide(): the queue was full and nothing was reserved,
// the callback kept the reserved cell and its value was committed, or the
// callback withdrew it and a tombstone was committed in its place.
enum EnqueueDecision {
  kEnqueueFull,
  kEnqueueCommitted,
  kEnqueueWithdrawn,
};

// A committed cell that a kDropOldest publisher is deciding whether to
// evict: bit 63, the publisher's slot in bits 57..62, and the low 57 bits of
// the committed sequence. No reader, enqueuer or other evictor takes a
// marked cell; the marker either claims it or restores the sequence.
constexpr uint64_t kCellMark = 1ULL << 63;
constexpr uint64_t kCellMarkSeqMask = (1ULL << 57) - 1;
inline uint64_t cell_mark(uint64_t pos, uint32_t owner) {
  return kCellMark | (static_cast<uint64_t>(owner & 0x3f) << 57) | ((pos + 1) & kCellMarkSeqMask);
}
inline bool cell_marked(uint64_t seq) { return (seq & kCellMark) != 0; }
inline bool cell_marked_at(uint64_t seq, uint64_t pos) {
  return cell_marked(seq) && (seq & kCellMarkSeqMask) == ((pos + 1) & kCellMarkSeqMask);
}
inline uint32_t cell_mark_owner(uint64_t seq) { return static_cast<uint32_t>(seq >> 57) & 0x3f; }

// Futex generation plus the number of armed waiters. Publishers touch the
// generation only when waiters is nonzero.
struct alignas(64) WakeWord {
  std::atomic<uint32_t> generation;
  std::atomic<uint32_t> waiters;
  void init() {
    generation.store(0, std::memory_order_relaxed);
    waiters.store(0, std::memory_order_relaxed);
  }
};

// Vyukov's bounded MPMC queue with 64-bit positions. Dequeue is split into
// claim and release so that a consumer can record ownership of the claimed
// value before the cell becomes reusable; recovery relies on that order.
template <uint32_t kCapacity>
struct MpmcQueue {
  static_assert(kCapacity >= 2 && (kCapacity & (kCapacity - 1)) == 0,
                "queue capacity must be a power of two");
  static constexpr uint64_t kMask = kCapacity - 1;

  struct Cell {
    std::atomic<uint64_t> sequence;
    std::atomic<uint32_t> value;
    uint32_t padding;
  };

  alignas(64) std::atomic<uint64_t> enqueue_pos;
  alignas(64) std::atomic<uint64_t> dequeue_pos;
  alignas(64) Cell cells[kCapacity];
  WakeWord wake;

  void init() {
    enqueue_pos.store(0, std::memory_order_relaxed);
    dequeue_pos.store(0, std::memory_order_relaxed);
    for (uint64_t i = 0; i < kCapacity; ++i) {
      cells[i].value.store(kTombstone, std::memory_order_relaxed);
      cells[i].sequence.store(i, std::memory_order_relaxed);
    }
    wake.init();
    std::atomic_thread_fence(std::memory_order_release);
  }

  Cell& cell(uint64_t pos) { return cells[pos & kMask]; }
  const Cell& cell(uint64_t pos) const { return cells[pos & kMask]; }

  bool try_enqueue(uint32_t value) {
    uint64_t pos;
    if (!reserve(pos, std::memory_order_relaxed)) return false;
    SHM_PUBSUB_FAULT_POINT("queue.after_reserve");
    commit(pos, value);
    return true;
  }

  // As try_enqueue(), with a seq_cst reservation and keep() called between
  // reserving and committing the cell. When keep() returns false the cell is
  // committed as a tombstone. Returns false only when the queue is full.
  template <class Keep>
  bool try_enqueue_if(uint32_t value, Keep&& keep) {
    uint64_t pos;
    SHM_PUBSUB_FAULT_POINT("queue.before_reserve");
    if (!reserve(pos, std::memory_order_seq_cst)) return false;
    SHM_PUBSUB_FAULT_POINT("queue.after_reserve");
    const bool kept = keep();
    SHM_PUBSUB_FAULT_POINT("group.after_recheck");
    commit(pos, kept ? value : kTombstone);
    return true;
  }

  // As try_enqueue_if(), with a seq_cst reservation and decide(pos) called
  // between reserving and committing the cell. decide() returns true to
  // commit `value` and false to commit a tombstone; the return value says
  // which happened, or that the queue was full.
  template <class Decide>
  EnqueueDecision try_enqueue_decide(uint32_t value, Decide&& decide) {
    uint64_t pos;
    SHM_PUBSUB_FAULT_POINT("queue.before_reserve");
    if (!reserve(pos, std::memory_order_seq_cst)) return kEnqueueFull;
    SHM_PUBSUB_FAULT_POINT("queue.after_reserve");
    const bool kept = decide(pos);
    commit(pos, kept ? value : kTombstone);
    return kept ? kEnqueueCommitted : kEnqueueWithdrawn;
  }

  // On success the caller owns position pos and must call release(pos).
  bool try_claim(uint64_t& pos_out, uint32_t& value) {
    return try_claim_before(UINT64_MAX, pos_out, value);
  }

  // As try_claim(), but never claims a position at or after `limit`.
  bool try_claim_before(uint64_t limit, uint64_t& pos_out, uint32_t& value) {
    uint64_t pos = dequeue_pos.load(std::memory_order_relaxed);
    for (;;) {
      if (pos >= limit) return false;
      Cell& c = cell(pos);
      const uint64_t seq = c.sequence.load(std::memory_order_acquire);
      const int64_t diff = static_cast<int64_t>(seq - (pos + 1));
      if (diff == 0) {
        if (dequeue_pos.compare_exchange_weak(pos, pos + 1, std::memory_order_relaxed)) {
          value = c.value.load(std::memory_order_relaxed);
          pos_out = pos;
          return true;
        }
      } else if (diff < 0 || cell_marked(seq)) {
        return false;
      } else {
        pos = dequeue_pos.load(std::memory_order_relaxed);
      }
    }
  }

  // Marks the committed cell at pos for `owner`. Fails if it is not
  // committed or already marked. The cell may have been claimed by a reader
  // that read it before the mark; claim_marked() then fails.
  bool try_mark(uint64_t pos, uint32_t owner) {
    uint64_t expected = pos + 1;
    return cell(pos).sequence.compare_exchange_strong(expected, cell_mark(pos, owner),
                                                      std::memory_order_seq_cst);
  }

  // Claims the marked head at pos. The caller then calls release(pos).
  bool claim_marked(uint64_t pos, uint32_t& value) {
    uint64_t expected = pos;
    if (!dequeue_pos.compare_exchange_strong(expected, pos + 1, std::memory_order_seq_cst)) {
      return false;
    }
    value = cell(pos).value.load(std::memory_order_relaxed);
    return true;
  }

  // Restores a mark of `owner` at pos to the committed sequence.
  bool unmark(uint64_t pos, uint32_t owner) {
    uint64_t expected = cell_mark(pos, owner);
    return cell(pos).sequence.compare_exchange_strong(expected, pos + 1, std::memory_order_acq_rel);
  }

  void release(uint64_t pos) {
    cell(pos).sequence.store(pos + kCapacity, std::memory_order_release);
  }

  bool try_dequeue(uint32_t& value) {
    uint64_t pos;
    if (!try_claim(pos, value)) return false;
    release(pos);
    return true;
  }

  bool head_ready() const {
    const uint64_t pos = dequeue_pos.load(std::memory_order_acquire);
    return cell(pos).sequence.load(std::memory_order_acquire) == pos + 1;
  }

  uint64_t size_approx() const {
    const uint64_t d = dequeue_pos.load(std::memory_order_acquire);
    const uint64_t e = enqueue_pos.load(std::memory_order_acquire);
    return e > d ? e - d : 0;
  }

 private:
  bool reserve(uint64_t& pos_out, std::memory_order order) {
    uint64_t pos = enqueue_pos.load(std::memory_order_relaxed);
    for (;;) {
      const uint64_t seq = cell(pos).sequence.load(std::memory_order_acquire);
      const int64_t diff = static_cast<int64_t>(seq - pos);
      if (diff == 0) {
        if (enqueue_pos.compare_exchange_weak(pos, pos + 1, order, std::memory_order_relaxed)) {
          pos_out = pos;
          return true;
        }
      } else if (diff < 0 || cell_marked(seq)) {
        return false;
      } else {
        pos = enqueue_pos.load(std::memory_order_relaxed);
      }
    }
  }

  void commit(uint64_t pos, uint32_t value) {
    cell(pos).value.store(value, std::memory_order_relaxed);
    cell(pos).sequence.store(pos + 1, std::memory_order_release);
  }
};

template <uint32_t kCapacity>
constexpr uint64_t MpmcQueue<kCapacity>::kMask;

}  // namespace detail
}  // namespace shm_pubsub

#endif  // SHM_PUBSUB_DETAIL_MPMC_QUEUE_HPP_
