#ifndef SHM_PUBSUB_DETAIL_LAYOUT_HPP_
#define SHM_PUBSUB_DETAIL_LAYOUT_HPP_

#include <atomic>
#include <cstddef>
#include <cstdint>
#include <type_traits>

#include "shm_pubsub/detail/lock_free_list.hpp"
#include "shm_pubsub/detail/mpmc_queue.hpp"

namespace shm_pubsub {
namespace detail {

// Atomics live in shared memory, so a lock-based fallback would deadlock or
// be invisible across processes.
static_assert(ATOMIC_INT_LOCK_FREE == 2 && ATOMIC_LLONG_LOCK_FREE == 2,
              "shm_pubsub requires always-lock-free 32- and 64-bit atomics");

constexpr uint64_t kMagic = 0x53484d5055425355ULL;
// 11 gives each subscriber loan its own pending row. A broadcast block held by
// two durable groups is two rows; layout 10 looked the row up by block id and
// dropped the second group's hold. 10 added Region::pending. 9 adds
// GroupRecord::epoch. 8 kept the incarnation only as the tag packed into the
// membership word, which is 8 bits when a topic has 55 subscriber slots.
constexpr uint32_t kLayoutVersion = 12;
// Protocol 1 keeps the temporary-reference parking protocol. Protocol 2 (a
// later release) moves the row's unit onto the queue cell and removes the
// temporary reference. Both use layout 12, so the protocol number is part of
// the configuration hash and the two cannot share a region.
constexpr uint64_t kPendingProtocol = 1;
constexpr uint32_t kReady = 2;

// Slot lifecycle word: state (bits 0-1) and generation (bits 32-63). Before
// touching subscriber queues a publisher announces them in its own `pinned`
// mask (one bit per subscriber slot) and then rechecks that each is ACTIVE;
// reclamation marks a slot RECLAIMING and then waits for live publishers'
// masks to drop its bit. Both sides fence in between (Dekker), so publishers
// never write to a word that other publishers write.
constexpr uint64_t kStateMask = 3;
constexpr uint64_t kSlotFree = 0;
constexpr uint64_t kSlotActive = 1;
constexpr uint64_t kSlotReclaiming = 2;

inline uint64_t lifecycle_state(uint64_t v) { return v & kStateMask; }
inline uint32_t lifecycle_generation(uint64_t v) { return static_cast<uint32_t>(v >> 32); }
inline uint64_t make_lifecycle(uint32_t generation, uint64_t state) {
  return (static_cast<uint64_t>(generation) << 32) | state;
}

// Block state word: one holder bit per endpoint slot (bits 0-55) plus the
// number of queue-units (bits 56-63). Each queue cell or pending row that owns
// a reference has one unit. A publish adds at most one per queue; moving a
// parked hold onto a queue transfers its unit. A death while a message is being
// requeued can leave one more copy, so a group queue may hold a block twice.
// The block returns to the free list when the word drops to zero.
constexpr unsigned kMaxHolderBits = 56;
constexpr uint32_t kMaxQueueRefs = 255;
constexpr uint64_t kHolderMask = (1ULL << kMaxHolderBits) - 1;
constexpr uint64_t kQueueUnit = 1ULL << kMaxHolderBits;
inline uint64_t queue_refs(uint64_t state) { return state >> kMaxHolderBits; }

// Slot activity word, used both as a journal for diagnostics and as a seqlock
// for recovery: counter (bits 32-63), operation (bits 24-31), block (0-23).
enum Op : uint32_t {
  kOpIdle = 0,
  kOpLoan,
  kOpPublish,
  kOpTake,
  kOpRelease,
  kOpReclaim,
  kOpLeave,
  kOpRequeue,
  // A take() that is moving parked holds onto its group queue. A dead owner
  // may have left a reference no row or cell names, so its reclamation asks
  // for the full repair.
  kOpFlush,
};
// Diagnostic names for SlotInfo::op, indexed by Op.
inline const char* op_name(uint32_t op) {
  static const char* const names[] = {"-",       "loan",  "publish", "take", "release",
                                      "reclaim", "leave", "requeue", "flush"};
  static_assert(sizeof(names) / sizeof(names[0]) == kOpFlush + 1, "one name per Op");
  return op < sizeof(names) / sizeof(names[0]) ? names[op] : "?";
}
constexpr uint32_t kNoBlock = 0xffffff;
constexpr uint32_t kNoEntry = 0xffffffffu;

// A hold that could not be requeued because the group queue was full. The
// row, not the dead endpoint's slot, owns the block: `cell` names it, and once
// the row is published the block word carries one queue-unit for this row (in
// protocol 1 the slot's holder bit still owns the block while Published and is
// dropped before Armed). The table has one row per subscriber loan, so the
// same block parked for two groups occupies two rows. A row has a generation,
// an owner and a group packed into `state`, which is the only word that grants
// ownership: every transition compares the full 64-bit state. `ticket` is
// reserved for protocol 2 and stays zero in protocol 1. Entering Empty leaves
// `cell` and `ticket` untouched; only the phase says whether a row is in use.
//
// The rows are stored as three parallel arrays, not as an array of 24-byte
// rows: the hot scan in flush_pending() reads only `state`, so it sweeps 8R
// bytes (four cache lines for DefaultConfig) instead of 24R (twelve). ticket
// and cell are read only for a row whose phase is not Empty. The layout is
// state[8R] + ticket[8R] + cell[4R] = 20R bytes.
//
// state: bits 0-6 group, 7-9 phase, 10-15 owner, 16-63 generation.
// ticket: bits 57-63 group, bits 0-56 queue position (protocol 2).
constexpr uint32_t kPendingEmpty = 0;
constexpr uint32_t kPendingClaimed = 1;
constexpr uint32_t kPendingPublished = 2;
constexpr uint32_t kPendingArmed = 3;
constexpr uint32_t kPendingFlushing = 4;
constexpr uint32_t kPendingCommitted = 5;
// Owner of a flush with no endpoint slot (collect_garbage()/recover()).
constexpr uint32_t kPendingNoSlot = 63;

// One row's word in its parallel array, seen through a pointer so that a row
// can be passed around by value as a view.
template <class T>
class PendingWord {
 public:
  PendingWord() : word_(nullptr) {}
  explicit PendingWord(std::atomic<T>* word) : word_(word) {}
  explicit operator bool() const { return word_ != nullptr; }
  T load(std::memory_order order = std::memory_order_seq_cst) const { return word_->load(order); }
  void store(T value, std::memory_order order = std::memory_order_seq_cst) const {
    word_->store(value, order);
  }
  bool compare_exchange_strong(T& expected, T desired, std::memory_order success,
                               std::memory_order failure) const {
    return word_->compare_exchange_strong(expected, desired, success, failure);
  }
  bool compare_exchange_strong(T& expected, T desired, std::memory_order success) const {
    return word_->compare_exchange_strong(expected, desired, success);
  }

 private:
  std::atomic<T>* word_;
};

// A view of one pending row: the three words live in the table's arrays.
struct PendingRedelivery {
  PendingWord<uint64_t> state;
  PendingWord<uint64_t> ticket;
  PendingWord<uint32_t> cell;
  explicit operator bool() const { return static_cast<bool>(state); }
};

template <uint32_t kRows>
struct PendingRedeliveryTable {
  std::atomic<uint64_t> state[kRows];   // 8R: the only authority word
  std::atomic<uint64_t> ticket[kRows];  // 8R: group + queue position
  std::atomic<uint32_t> cell[kRows];    // 4R: block id + delivery count
  void init() {
    for (uint32_t k = 0; k < kRows; ++k) {
      state[k].store(0, std::memory_order_relaxed);
      ticket[k].store(0, std::memory_order_relaxed);
      cell[k].store(kNoEntry, std::memory_order_relaxed);
    }
  }
  PendingRedelivery operator[](uint32_t k) {
    return PendingRedelivery{PendingWord<uint64_t>(&state[k]), PendingWord<uint64_t>(&ticket[k]),
                             PendingWord<uint32_t>(&cell[k])};
  }
};
static_assert(offsetof(PendingRedeliveryTable<4>, state) == 0 &&
                  offsetof(PendingRedeliveryTable<4>, ticket) == 32 &&
                  offsetof(PendingRedeliveryTable<4>, cell) == 64 &&
                  sizeof(PendingRedeliveryTable<4>) == 80,
              "pending table ABI");
static_assert(sizeof(PendingRedeliveryTable<4>::state) == 32 &&
                  sizeof(PendingRedeliveryTable<4>::ticket) == 32 &&
                  sizeof(PendingRedeliveryTable<4>::cell) == 16,
              "pending table ABI");

inline uint32_t pending_group(uint64_t state) { return static_cast<uint32_t>(state & 0x7f); }
inline uint32_t pending_phase(uint64_t state) { return static_cast<uint32_t>((state >> 7) & 0x7); }
inline uint32_t pending_owner(uint64_t state) {
  return static_cast<uint32_t>((state >> 10) & 0x3f);
}
inline uint64_t pending_gen(uint64_t state) { return state >> 16; }
inline uint64_t make_pending_state(uint64_t gen, uint32_t phase, uint32_t owner, uint32_t group) {
  return (gen << 16) | ((static_cast<uint64_t>(owner) & 0x3f) << 10) |
         ((static_cast<uint64_t>(phase) & 0x7) << 7) | (static_cast<uint64_t>(group) & 0x7f);
}
constexpr uint64_t kPendingTicketMask = (1ULL << 57) - 1;
inline uint64_t make_pending_ticket(uint32_t group, uint64_t pos) {
  return (static_cast<uint64_t>(group & 0x7f) << 57) | (pos & kPendingTicketMask);
}
inline uint32_t pending_ticket_group(uint64_t ticket) {
  return static_cast<uint32_t>(ticket >> 57);
}
inline uint64_t pending_ticket_pos(uint64_t ticket) { return ticket & kPendingTicketMask; }

// One row of a slot's loan table. `epoch` is stored before `cell` is
// published with release, so an acquire load of a non-empty cell observes
// the incarnation that took the message. Publisher loans store epoch 0.
struct LoanEntry {
  std::atomic<uint64_t> epoch;
  std::atomic<uint32_t> cell;
  uint32_t reserved;
};

// Queue cells and loan-table entries hold a block id in the low 24 bits and,
// in group queues, how often the message was delivered before in the top 8.
constexpr uint32_t kCellBlockMask = 0xffffff;
constexpr uint32_t kMaxDeliveryCount = 254;
inline uint32_t cell_block(uint32_t v) { return v & kCellBlockMask; }
inline uint32_t cell_attempt(uint32_t v) { return v >> 24; }
inline uint32_t make_cell(uint32_t id, uint32_t attempt) {
  return id | ((attempt < kMaxDeliveryCount ? attempt : kMaxDeliveryCount) << 24);
}
// Set on a publish that started dropping the oldest entries of a full
// queue: a death in that phase can leak a block that is not the one being
// published.
constexpr uint64_t kActivityDropping = 1ULL << 31;
inline uint32_t activity_op(uint64_t v) { return static_cast<uint32_t>(v >> 24) & 0x7f; }
inline uint32_t activity_block(uint64_t v) { return static_cast<uint32_t>(v) & 0xffffff; }

// Byte offsets of OFD locks: one byte per slot, a maintenance byte held by
// recover(), and a byte held by whichever maintenance call is flushing parked
// holds. The kernel drops the lock when its owner dies; a stopped owner keeps it.
constexpr uint32_t kFlushByte = 4094;
constexpr uint32_t kMaintenanceByte = 4095;

struct alignas(64) BlockHeader {
  std::atomic<uint64_t> state;
  uint32_t size;
  uint32_t publisher;
  uint64_t sequence;
  uint64_t timestamp_ns;
};
static_assert(sizeof(BlockHeader) == 64, "unsupported block header ABI");

struct alignas(64) SlotStats {
  std::atomic<uint64_t> published;
  std::atomic<uint64_t> taken;
  std::atomic<uint64_t> dropped_newest;
  std::atomic<uint64_t> dropped_oldest;
  std::atomic<uint32_t> held_loans;
  void init() {
    published.store(0, std::memory_order_relaxed);
    taken.store(0, std::memory_order_relaxed);
    dropped_newest.store(0, std::memory_order_relaxed);
    dropped_oldest.store(0, std::memory_order_relaxed);
    held_loans.store(0, std::memory_order_relaxed);
  }
};

// The first cache line is read by every publisher on every publish and
// written only on activation and reclamation. The second holds words the
// owner writes on every operation.
// Each slot lists the blocks it may hold a bit on. An id is recorded before
// the holder bit is set and forgotten after it is cleared, so the table is a
// superset of the slot's bits and reclamation never scans the whole pool.
template <uint32_t kQueueCapacity, uint32_t kLoanEntries>
struct alignas(64) Slot {
  std::atomic<uint64_t> lifecycle;
  std::atomic<uint32_t> pid;
  std::atomic<uint32_t> group;
  std::atomic<uint32_t> overflow;
  std::atomic<uint32_t> subscribed;
  alignas(64) std::atomic<uint64_t> activity;
  std::atomic<uint64_t> next_sequence;
  std::atomic<uint64_t> pinned;  // publisher slots: subscriber slots being delivered to
  // The dead owner's activity word, saved before reclamation overwrites it.
  std::atomic<uint64_t> last_activity;
  LoanEntry held[kLoanEntries];
  SlotStats stats;
  MpmcQueue<kQueueCapacity> queue;

  void init() {
    lifecycle.store(make_lifecycle(0, kSlotFree), std::memory_order_relaxed);
    activity.store(0, std::memory_order_relaxed);
    next_sequence.store(0, std::memory_order_relaxed);
    pinned.store(0, std::memory_order_relaxed);
    last_activity.store(0, std::memory_order_relaxed);
    for (uint32_t k = 0; k < kLoanEntries; ++k) {
      held[k].epoch.store(0, std::memory_order_relaxed);
      held[k].cell.store(kNoEntry, std::memory_order_relaxed);
    }
    pid.store(0, std::memory_order_relaxed);
    group.store(0, std::memory_order_relaxed);
    overflow.store(0, std::memory_order_relaxed);
    subscribed.store(0, std::memory_order_relaxed);
    stats.init();
    queue.init();
  }
};

// Group policy word, fixed by the first member for the lifetime of the
// region: set flag (bit 31), overflow (bits 0-3), durable (bit 4), delivery
// (bits 5-6), max deliveries (bits 8-15, 0 = unlimited).
constexpr uint32_t kPolicySet = 1u << 31;
inline uint32_t policy_overflow(uint32_t p) { return p & 0xf; }
inline bool policy_durable(uint32_t p) { return (p >> 4) & 1; }
inline uint32_t policy_delivery(uint32_t p) { return (p >> 5) & 3; }
inline uint32_t policy_max_deliveries(uint32_t p) { return (p >> 8) & 0xff; }
inline uint32_t make_policy(uint32_t overflow, bool durable, uint32_t delivery,
                            uint32_t max_deliveries) {
  return kPolicySet | (overflow & 0xf) | (durable ? 1u << 4 : 0) | ((delivery & 3) << 5) |
         ((max_deliveries & 0xff) << 8);
}

// Group membership word: a bitmap with one bit per subscriber slot (bits 0
// to kMaxSubscribers - 1), so that joining and leaving are single idempotent
// steps that a crash cannot leave half done; above it a tag of the group's
// epoch (the low bits that fit below kGroupClosing), which advances whenever
// the last member leaves; and kGroupClosing while the leave that ended an
// incarnation has not yet recorded where the next one starts (open_pos).
// GroupRecord::epoch is the incarnation counter. The last leave publishes the
// new tag in this word, and finish_close catches the counter up before
// clearing kGroupClosing. A tag only 8 bits wide (55 subscriber slots) therefore
// does not make 256 leave/rejoin cycles look like the original incarnation.
constexpr uint64_t kGroupClosing = 1ULL << 63;
inline uint64_t group_members(uint64_t word, uint32_t subscribers) {
  return word & ((1ULL << subscribers) - 1);
}
inline uint64_t group_epoch(uint64_t word, uint32_t subscribers) {
  return (word & ~kGroupClosing) >> subscribers;
}
inline uint64_t group_next_epoch(uint64_t word, uint32_t subscribers) {
  return ((group_epoch(word, subscribers) + 1) << subscribers) & ~kGroupClosing;
}
// Width of the tag group_epoch() reads. Zero when the bitmap and the closing
// flag already fill the word.
inline uint64_t group_epoch_mask(uint32_t subscribers) {
  if (subscribers >= 63) return 0;
  return (1ULL << (63 - subscribers)) - 1;
}

template <uint32_t kQueueCapacity>
struct alignas(64) GroupRecord {
  std::atomic<uint64_t> membership;
  // Incarnation counter. Publishers and loans compare this, not only the tag
  // in membership. finish_close advances it to match that tag before the
  // group reopens. Starts at 0.
  std::atomic<uint64_t> epoch;
  std::atomic<uint32_t> policy;
  // Queue position where the current incarnation starts. Every cell before
  // it was queued for an earlier incarnation; it only grows.
  std::atomic<uint64_t> open_pos;
  std::atomic<uint64_t> dropped_newest;
  std::atomic<uint64_t> dropped_oldest;
  std::atomic<uint64_t> redelivered;
  std::atomic<uint64_t> dead_lettered;
  std::atomic<uint64_t> discarded;  // messages dropped because their incarnation ended
  WakeWord space;                   // kBlock publishers waiting for a free cell
  MpmcQueue<kQueueCapacity> queue;

  void init() {
    membership.store(0, std::memory_order_relaxed);
    epoch.store(0, std::memory_order_relaxed);
    policy.store(0, std::memory_order_relaxed);
    open_pos.store(0, std::memory_order_relaxed);
    dropped_newest.store(0, std::memory_order_relaxed);
    dropped_oldest.store(0, std::memory_order_relaxed);
    redelivered.store(0, std::memory_order_relaxed);
    dead_lettered.store(0, std::memory_order_relaxed);
    discarded.store(0, std::memory_order_relaxed);
    space.init();
    queue.init();
  }
};

template <class Config>
constexpr uint32_t loan_entries() {
  return Config::kMaxLoansPerPublisher > Config::kMaxLoansPerSubscriber
             ? Config::kMaxLoansPerPublisher
             : Config::kMaxLoansPerSubscriber;
}

// Region header followed by the slot table and group queues. Data blocks
// follow at blocks_offset(). Group index 0 is unused so that group ids map
// directly to array indices.
template <class Config>
struct Region {
  alignas(64) std::atomic<uint32_t> init_state;
  uint32_t version;
  uint64_t magic;
  uint64_t config_hash;
  uint64_t region_size;
  uint32_t block_count;
  uint32_t block_size;
  uint32_t max_publishers;
  uint32_t max_subscribers;
  uint32_t max_groups;
  uint32_t queue_capacity;
  // Number of unanswered requests for a full repair; nonzero makes the next
  // collect_garbage() or exhausted loan run recover(). Raised when a
  // reclamation could not rule out a leaked block, and for the duration of a
  // flush or repair that would leave one if its process died. recover() clears
  // it only if the count still is what it was before the scan.
  std::atomic<uint32_t> repair_pending;
  alignas(64) LockFreeFreeList<uint32_t, Config::kBlockCount> free_list;
  // Large class; unused (and never initialized) when kLargeBlockCount is 0.
  alignas(64) LockFreeFreeList<uint32_t, (Config::kLargeBlockCount > 0 ? Config::kLargeBlockCount
                                                                       : 1)> large_free_list;
  Slot<Config::kQueueCapacity, loan_entries<Config>()>
      slots[Config::kMaxPublishers + Config::kMaxSubscribers];
  GroupRecord<Config::kQueueCapacity> groups[Config::kMaxGroups + 1];
  // One row per subscriber loan, indexed by subscriber slot and loan-table
  // entry. A dead member parks a hold here, then its slot can be reused while
  // the group queue is still full. Two groups holding one block use two rows.
  PendingRedeliveryTable<Config::kMaxSubscribers * loan_entries<Config>()> pending;
};

inline uint64_t fnv_mix(uint64_t hash, uint64_t value) {
  for (int i = 0; i < 8; ++i) {
    hash ^= (value >> (8 * i)) & 0xff;
    hash *= 1099511628211ULL;
  }
  return hash;
}

template <class Config>
uint64_t config_hash() {
  uint64_t h = 1469598103934665603ULL;
  h = fnv_mix(h, kLayoutVersion);
  h = fnv_mix(h, kPendingProtocol);
  h = fnv_mix(h, Config::kBlockCount);
  h = fnv_mix(h, Config::kBlockSize);
  h = fnv_mix(h, Config::kLargeBlockCount);
  h = fnv_mix(h, Config::kLargeBlockSize);
  h = fnv_mix(h, Config::kQueueCapacity);
  h = fnv_mix(h, Config::kMaxPublishers);
  h = fnv_mix(h, Config::kMaxSubscribers);
  h = fnv_mix(h, Config::kMaxGroups);
  h = fnv_mix(h, Config::kMaxLoansPerPublisher);
  h = fnv_mix(h, Config::kMaxLoansPerSubscriber);
  h = fnv_mix(h, Config::kTimestamps ? 1 : 0);
  h = fnv_mix(h, sizeof(Region<Config>));
  h = fnv_mix(h, sizeof(Slot<Config::kQueueCapacity, loan_entries<Config>()>));
  h = fnv_mix(h, alignof(Region<Config>));
  h = fnv_mix(h, sizeof(void*));
  return h;
}

template <class Config>
constexpr size_t blocks_offset() {
  return (sizeof(Region<Config>) + 4095) / 4096 * 4096;
}

template <class Config>
constexpr size_t region_size() {
  return blocks_offset<Config>() + static_cast<size_t>(Config::kBlockCount) * Config::kBlockSize +
         static_cast<size_t>(Config::kLargeBlockCount) * Config::kLargeBlockSize;
}

}  // namespace detail
}  // namespace shm_pubsub

#endif  // SHM_PUBSUB_DETAIL_LAYOUT_HPP_
