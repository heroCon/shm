// MPMC continuous-fault stress test (PR-0.8). Built with SHM_PUBSUB_FAULT_INJECTION.
//
// Roles (26 child processes for Default8x16, 34 for Wide16x16):
//   publishers   8 or 16 processes, one Publisher endpoint each
//   subscribers  16 processes: G1 and G2 are durable at-least-once kBlock
//                groups (4 members each), G3 is a non-durable at-least-once
//                kBlock group (3), G4 is an at-most-once kBlock group (3) and
//                two subscribers have a private kDropOldest queue
//   maintainers  2 processes looping collect_garbage() / recover()
//   parent       orchestrates epochs, kills and restarts children, and checks
//                the shared ledger and the end-of-epoch convergence
//
// Reproducibility: the seed fixes the epoch plan, the kill order and the
// pacing, but multiprocess scheduling is not bitwise reproducible from the
// seed alone. A failure is replayed with the printed command and seed, and
// the kill sequence below shows what actually happened. ThreadSanitizer only
// detects races inside one process; the cross-process guarantees (no loss,
// bounded duplicates, content integrity, convergence) are enforced by the
// shared ledger and by the white-box checks on the region.
//
// Modes:
//   no arguments  CI mode: both configurations, one seed each, six kill
//                 points rotated by GITHUB_RUN_NUMBER, ends once coverage is
//                 reached (45 s for the whole process, 120 s under a
//                 sanitizer, shared by both configurations)
//   --seconds N   local / nightly mode, see main()
#include <dirent.h>
#include <fcntl.h>
#include <signal.h>
#include <sys/mman.h>
#include <sys/prctl.h>
#include <sys/wait.h>
#include <unistd.h>

#include <algorithm>
#include <atomic>
#include <cerrno>
#include <chrono>
#include <cinttypes>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <deque>
#include <memory>
#include <new>
#include <random>
#include <stdexcept>
#include <string>
#include <thread>
#include <utility>
#include <vector>

#include "mpmc_crash_stress_ledger.hpp"
#include "shm_pubsub/shm_pubsub.hpp"

using shm_pubsub::Delivery;
using shm_pubsub::Overflow;
using shm_pubsub::RecoveryReport;
using shm_pubsub::Status;
using shm_pubsub::SubscriberOptions;
using Clock = std::chrono::steady_clock;

namespace {

using namespace mpmc_stress;

// ---------------------------------------------------------------------------
// Configurations
// ---------------------------------------------------------------------------

struct Default8x16 : shm_pubsub::DefaultConfig {
  static constexpr uint32_t kBlockCount = 256;
  static constexpr uint32_t kBlockSize = 4096;
  static constexpr uint32_t kQueueCapacity = 8;
  static constexpr uint32_t kMaxPublishers = 8;
  static constexpr uint32_t kMaxSubscribers = 16;
  static constexpr uint32_t kMaxGroups = 4;
};

struct Wide16x16 : shm_pubsub::DefaultConfig {
  static constexpr uint32_t kBlockCount = 256;
  static constexpr uint32_t kBlockSize = 1024;
  static constexpr uint32_t kQueueCapacity = 8;
  static constexpr uint32_t kMaxPublishers = 16;
  static constexpr uint32_t kMaxSubscribers = 16;
  static constexpr uint32_t kMaxGroups = 4;
};

static_assert(shm_pubsub::Topic<Default8x16>::kRequiredBlocks == 208, "Default8x16 pool");
static_assert(shm_pubsub::Topic<Wide16x16>::kRequiredBlocks == 224, "Wide16x16 pool");

const char* const* const kPointNames = point_names();

Ledger* g_ledger = nullptr;
ChildCtl* g_ctl = nullptr;
void* g_raw = nullptr;
int g_cfg = 0;

uint64_t now_ms() {
  return static_cast<uint64_t>(
      std::chrono::duration_cast<std::chrono::milliseconds>(Clock::now().time_since_epoch())
          .count());
}

void sleep_us(uint64_t us) { std::this_thread::sleep_for(std::chrono::microseconds(us)); }

// ---------------------------------------------------------------------------
// Message payload
// ---------------------------------------------------------------------------

constexpr uint32_t kPayloadMagic = 0x4d504d43;  // "MPMC"
constexpr size_t kHeadSize = 32;
constexpr size_t kMaxMessage = 128;

struct PayloadHead {
  uint32_t magic;
  uint32_t publisher;
  uint32_t incarnation;
  uint32_t size;
  uint64_t seq;
  uint32_t checksum;
  uint32_t reserved;
};
static_assert(sizeof(PayloadHead) == kHeadSize, "payload header layout");

uint32_t checksum_of(const char* data, size_t size) {
  uint32_t h = 2166136261u;
  for (size_t i = 0; i < size; ++i) {
    const bool in_checksum = i >= offsetof(PayloadHead, checksum) &&
                             i < offsetof(PayloadHead, checksum) + sizeof(uint32_t);
    const uint8_t byte = in_checksum ? 0 : static_cast<uint8_t>(data[i]);
    h = (h ^ byte) * 16777619u;
  }
  return h;
}

void fill_message(char* p, size_t size, uint32_t publisher, uint32_t incarnation, uint64_t seq) {
  PayloadHead head;
  head.magic = kPayloadMagic;
  head.publisher = publisher;
  head.incarnation = incarnation;
  head.size = static_cast<uint32_t>(size);
  head.seq = seq;
  head.checksum = 0;
  head.reserved = 0;
  std::memcpy(p, &head, sizeof(head));
  for (size_t i = kHeadSize; i < size; ++i) p[i] = static_cast<char>((seq * 131 + i) & 0xff);
  head.checksum = checksum_of(p, size);
  std::memcpy(p, &head, sizeof(head));
}

// A payload is intact when its header carries the magic, the size it was
// published with and a checksum that still matches its bytes.
bool payload_ok(const char* data, size_t size) {
  if (data == nullptr || size < kHeadSize || size > kMaxMessage) return false;
  PayloadHead head;
  std::memcpy(&head, data, sizeof(head));
  return head.magic == kPayloadMagic && head.size == size &&
         checksum_of(data, size) == head.checksum;
}

// ---------------------------------------------------------------------------
// Raw view of the region
// ---------------------------------------------------------------------------

template <class Config>
class RawT {
 public:
  using Region = shm_pubsub::detail::Region<Config>;

  explicit RawT(const std::string& name) : size_(shm_pubsub::detail::region_size<Config>()) {
    const int fd = shm_open(name.c_str(), O_RDONLY, 0);
    if (fd < 0) throw std::runtime_error("shm_open for the raw view");
    void* p = mmap(nullptr, size_, PROT_READ, MAP_SHARED, fd, 0);
    close(fd);
    if (p == MAP_FAILED) throw std::runtime_error("mmap for the raw view");
    region_ = static_cast<const Region*>(p);
  }
  ~RawT() { munmap(const_cast<Region*>(region_), size_); }
  RawT(const RawT&) = delete;
  RawT& operator=(const RawT&) = delete;

  const Region& region() const { return *region_; }

  uint64_t block_state(uint32_t id) const {
    const char* blocks =
        reinterpret_cast<const char*>(region_) + shm_pubsub::detail::blocks_offset<Config>();
    const auto* header = reinterpret_cast<const shm_pubsub::detail::BlockHeader*>(
        blocks + static_cast<size_t>(id) * Config::kBlockSize);
    return header->state.load(std::memory_order_acquire);
  }
  uint64_t enqueue_pos(uint32_t g) const {
    return region_->groups[g].queue.enqueue_pos.load(std::memory_order_acquire);
  }
  uint64_t dequeue_pos(uint32_t g) const {
    return region_->groups[g].queue.dequeue_pos.load(std::memory_order_acquire);
  }
  uint64_t group_size(uint32_t g) const {
    const uint64_t d = dequeue_pos(g);
    const uint64_t e = enqueue_pos(g);
    return e > d ? e - d : 0;
  }
  uint64_t private_size(uint32_t slot) const {
    const auto& q = region_->slots[slot].queue;
    const uint64_t d = q.dequeue_pos.load(std::memory_order_acquire);
    const uint64_t e = q.enqueue_pos.load(std::memory_order_acquire);
    return e > d ? e - d : 0;
  }
  uint64_t row_state(uint32_t k) const {
    return region_->pending.state[k].load(std::memory_order_acquire);
  }
  uint32_t row_cell(uint32_t k) const {
    return region_->pending.cell[k].load(std::memory_order_acquire);
  }
  static uint32_t rows() {
    return Config::kMaxSubscribers * shm_pubsub::detail::loan_entries<Config>();
  }
  // Rows of group g that a flusher can take (Armed, Flushing or Committed).
  uint32_t flushable_rows(uint32_t g) const {
    uint32_t n = 0;
    for (uint32_t k = 0; k < rows(); ++k) {
      const uint64_t s = row_state(k);
      const uint32_t phase = shm_pubsub::detail::pending_phase(s);
      if (shm_pubsub::detail::pending_group(s) != g) continue;
      if (phase == shm_pubsub::detail::kPendingArmed ||
          phase == shm_pubsub::detail::kPendingFlushing ||
          phase == shm_pubsub::detail::kPendingCommitted) {
        ++n;
      }
    }
    return n;
  }
  uint32_t occupied_rows() const {
    uint32_t n = 0;
    for (uint32_t k = 0; k < rows(); ++k) {
      n += shm_pubsub::detail::pending_phase(row_state(k)) != shm_pubsub::detail::kPendingEmpty;
    }
    return n;
  }
  bool slot_free(uint32_t slot) const {
    return shm_pubsub::detail::lifecycle_state(region_->slots[slot].lifecycle.load(
               std::memory_order_acquire)) == shm_pubsub::detail::kSlotFree;
  }

 private:
  const Region* region_ = nullptr;
  size_t size_ = 0;
};

// ---------------------------------------------------------------------------
// Child processes
// ---------------------------------------------------------------------------

int point_index(const char* name) {
  for (int i = 0; i < kPointCount; ++i) {
    if (std::strcmp(name, kPointNames[i]) == 0) return i;
  }
  return -1;
}

// Installed in every child that may die at a fault point. It counts every hit
// of every point in the shared ledger, and kills the process on the Nth hit
// of the armed point (N is shared, so exactly one process dies per arming).
void fault_hook(const char* name) {
  static const char* last_name = nullptr;
  static int last_index = -1;
  int index = last_index;
  if (name != last_name) {
    index = point_index(name);
    last_name = name;
    last_index = index;
  }
  if (index < 0) return;
  Ledger* l = g_ledger;
  l->points[g_cfg][index].reached.fetch_add(1, std::memory_order_relaxed);
  // The protected members of G1 and G2 are never killed, by the parent or by
  // a fault point, so that a durable group never becomes empty unexpectedly.
  if (g_ctl == nullptr || g_ctl->protected_member.load(std::memory_order_relaxed) != 0) return;
  if (l->armed_kp.load(std::memory_order_relaxed) != index) return;
  if (l->armed_remaining.fetch_sub(1, std::memory_order_acq_rel) != 1) return;
  l->points[g_cfg][index].killed.fetch_add(1, std::memory_order_relaxed);
  if (g_ctl != nullptr) {
    g_ctl->death_cause.store(kDeathHook | (static_cast<uint32_t>(index) << 8));
  }
  ::kill(::getpid(), SIGKILL);
}

// A forked child must not keep the parent's descriptors: the parent maps the
// region for its own maintenance calls, and a shared open file description
// would make the child's view of the OFD locks wrong.
void close_inherited_fds() {
  DIR* dir = opendir("/proc/self/fd");
  if (dir == nullptr) return;
  const int self = dirfd(dir);
  while (const dirent* ent = readdir(dir)) {
    if (ent->d_name[0] == '.') continue;
    char* end = nullptr;
    const long fd = std::strtol(ent->d_name, &end, 10);
    if (end == ent->d_name || fd < 3 || fd == self) continue;
    close(static_cast<int>(fd));
  }
  closedir(dir);
}

void (*g_sample_occupancy)() = nullptr;
uint64_t (*g_group_membership)(uint32_t) = nullptr;

// The member bitmap of group g, as a publisher sees it just before publish().
template <class Config>
uint64_t group_membership(uint32_t g) {
  const RawT<Config>& raw = *static_cast<const RawT<Config>*>(g_raw);
  return shm_pubsub::detail::group_members(
      raw.region().groups[g].membership.load(std::memory_order_acquire), Config::kMaxSubscribers);
}

template <class Config>
void sample_occupancy() {
  const RawT<Config>& raw = *static_cast<const RawT<Config>*>(g_raw);
  for (uint32_t g = 1; g <= kGroups; ++g) {
    const uint64_t s = raw.group_size(g);
    int bit = -1;
    if (s == 0) {
      bit = 0;
    } else if (s == 1) {
      bit = 1;
    } else if (s + 1 == Config::kQueueCapacity) {
      bit = 2;
    } else if (s == Config::kQueueCapacity) {
      bit = 3;
    }
    if (bit >= 0) g_ledger->occupancy[g].fetch_or(1u << bit, std::memory_order_relaxed);
  }
}

// A replacement may find every slot contended for a moment: a dead member's
// holds keep its slot unreclaimed while its group queue is full, and the
// maintainers hold the maintenance byte. acquire_slot() gives up after
// 100 ms, so the constructor is retried for a few seconds.
template <class Endpoint, class Topic, class... Args>
std::unique_ptr<Endpoint> make_endpoint(Topic& topic, int idx, Args&&... args) {
  std::string last;
  for (int attempt = 0; attempt < 600; ++attempt) {
    try {
      return std::unique_ptr<Endpoint>(new Endpoint(topic, std::forward<Args>(args)...));
    } catch (const std::exception& e) {
      last = e.what();
      sleep_us(5000);
    }
  }
  throw std::runtime_error("endpoint construction failed after retries: " + last + " (child " +
                           std::to_string(idx) + ")");
}

template <class Topic>
void publisher_loop(Topic& topic, ChildCtl* c, std::mt19937_64& rng) {
  const int idx = static_cast<int>(c - g_ledger->children);
  std::unique_ptr<typename Topic::Publisher> pub_holder =
      make_endpoint<typename Topic::Publisher>(topic, idx);
  typename Topic::Publisher& pub = *pub_holder;
  c->slot.store(pub.slot());
  c->ready.store(1);
  Ledger* l = g_ledger;
  // Stable logical publisher identity (child index) decoupled from dynamic endpoint slot.
  const uint32_t pub_id = static_cast<uint32_t>(idx);
  const uint32_t phys_slot = pub.slot();
  const uint32_t incarnation = c->incarnation.load();
  uint64_t seq = 0;
  for (;;) {
    if (l->phase.load(std::memory_order_relaxed) == kPhaseExit) break;
    // The generation is read before the flags and the parent's wait compares
    // it, so a pause left over from an earlier flag value never counts.
    const uint32_t gen = l->gen.load(std::memory_order_acquire);
    const bool want = l->pub_pause.load(std::memory_order_acquire) != 0 || l->go.load() == 0;
    c->paused_gen.store(gen, std::memory_order_release);
    c->paused.store(want ? 1 : 0, std::memory_order_release);
    if (want) {
      sleep_us(200);
      continue;
    }
    if (l->table_in_use.load(std::memory_order_relaxed) > kTableSize - kTableSize / 4) {
      sleep_us(500);
      continue;
    }
    const size_t size = kHeadSize + static_cast<size_t>(rng() % 64);
    typename Topic::WriteLoan loan;
    // A failed loan() publishes nothing and allocates no sequence number.
    const Status loan_st = pub.loan(size, loan);
    if (loan_st != Status::kOk) {
      l->err_loan.fetch_add(1, std::memory_order_relaxed);
      uint32_t zero = 0;
      l->first_bad_loan.compare_exchange_strong(zero, static_cast<uint32_t>(loan_st),
                                                std::memory_order_relaxed);
      sleep_us(1000);
      continue;
    }
    // Every attempt uses a fresh sequence number, whatever the result and
    // across restarts (a restart is a new incarnation).
    const uint64_t my_seq = seq++;
    uint64_t key = 0;
    if (!encode_key(pub_id, incarnation, my_seq, key)) {
      l->err_key_overflow.fetch_add(1, std::memory_order_relaxed);
      continue;
    }
    fill_message(loan.data(), size, pub_id, incarnation, my_seq);
    (void)publish_attempt(l, key, phys_slot, pub, loan, [&](Entry& e) {
      g_sample_occupancy();
      // Whether this attempt is expected to reach G3. Recorded before publish(),
      // like kAttempted, so a publisher that dies inside publish() still has it.
      if (g_group_membership != nullptr && g_group_membership(3) != 0) {
        e.state.fetch_or(kTargetedG3, std::memory_order_release);
      }
    });
    sleep_us(rng() %
             (2 * static_cast<uint64_t>(l->pub_sleep_us.load(std::memory_order_relaxed)) + 1));
  }
}

// Consumes a loan: validates the payload, accounts for the delivery in the
// ledger and checks that the bytes do not change while the loan is held. On
// return `snapshot` holds the payload as it was received and the return value
// is its size, or 0 if the payload was not intact (nothing is snapshotted
// then, and the caller has nothing to compare a later release against).
template <class Topic>
size_t consume(const typename Topic::ReadLoan& loan, uint32_t group, uint32_t private_index,
               std::mt19937_64& rng, char* snapshot, uint64_t& out_key) {
  out_key = 0;
  Ledger* l = g_ledger;
  const char* data = loan.data();
  const size_t size = loan.size();
  if (!payload_ok(data, size)) {
    l->err_checksum.fetch_add(1, std::memory_order_relaxed);
    return 0;
  }
  PayloadHead head;
  std::memcpy(&head, data, sizeof(head));
  uint64_t key = 0;
  if (!encode_key(head.publisher, head.incarnation, head.seq, key)) {
    l->err_not_attempted.fetch_add(1, std::memory_order_relaxed);
    return 0;
  }
  out_key = key;
  Entry* e = table_find(l, key);
  if (e == nullptr) {
    l->err_not_attempted.fetch_add(1, std::memory_order_relaxed);
    uint64_t zero = 0;
    l->first_not_attempted_key.compare_exchange_strong(zero, key, std::memory_order_relaxed);
  } else if (group >= 1 && group <= kGroups) {
    e->group_count[group - 1].fetch_add(1, std::memory_order_relaxed);
    if (group <= 2 && l->all_dead_post_restart.load(std::memory_order_acquire) != 0) {
      e->post_restart_count[group - 1].fetch_add(1, std::memory_order_relaxed);
    }
  } else {
    const uint32_t bit = 1u << private_index;
    if (e->priv.fetch_or(bit, std::memory_order_relaxed) & bit) {
      l->err_dup.fetch_add(1, std::memory_order_relaxed);
      uint64_t zero = 0;
      l->first_private_dup_key.compare_exchange_strong(zero, key, std::memory_order_relaxed);
    }
  }
  std::memcpy(snapshot, data, size);
  if ((rng() & 3) == 0) sleep_us(50 + rng() % 150);
  if (std::memcmp(snapshot, loan.data(), size) != 0) {
    l->err_changed.fetch_add(1, std::memory_order_relaxed);
  }
  return size;
}

template <class Topic>
void subscriber_loop(Topic& topic, ChildCtl* c, std::mt19937_64& rng) {
  SubscriberOptions so;
  const uint32_t group = c->group.load();
  if (group == 0) {
    so.overflow = Overflow::kDropOldest;
  } else {
    so.group = group;
    so.overflow = Overflow::kBlock;
    so.durable = group == 1 || group == 2;
    so.delivery = group == 4 ? Delivery::kAtMostOnce : Delivery::kAtLeastOnce;
  }
  const int idx = static_cast<int>(c - g_ledger->children);
  std::unique_ptr<typename Topic::Subscriber> sub_holder =
      make_endpoint<typename Topic::Subscriber>(topic, idx, so);
  typename Topic::Subscriber& sub = *sub_holder;
  c->slot.store(sub.slot());
  c->ready.store(1);
  Ledger* l = g_ledger;
  const uint32_t private_index = c->private_index.load();
  typename Topic::ReadLoan held[kHoldLoans];
  // The payload of each held loan as consume() saw it; 0 means the payload
  // was already rejected there and the error already recorded.
  char held_copy[kHoldLoans][kMaxMessage];
  size_t held_size[kHoldLoans] = {};
  uint32_t nheld = 0;
  // Re-validate a held loan right before it is released, so that its content
  // is checked over the whole time it was held and not only in the short
  // window consume() looks at: the payload must still be intact and must be
  // byte-identical to the snapshot taken when it was consumed.
  auto check_held = [&](uint32_t k) {
    if (held_size[k] == 0) return;
    const char* data = held[k].data();
    const size_t size = held[k].size();
    if (!payload_ok(data, size) || size != held_size[k]) {
      l->err_checksum.fetch_add(1, std::memory_order_relaxed);
    } else if (std::memcmp(held_copy[k], data, size) != 0) {
      l->err_changed.fetch_add(1, std::memory_order_relaxed);
    }
  };
  auto record_bad_take = [&](Status st) {
    l->err_take.fetch_add(1, std::memory_order_relaxed);
    uint32_t zero = 0;
    l->first_bad_take.compare_exchange_strong(zero, static_cast<uint32_t>(st),
                                              std::memory_order_relaxed);
  };
  // held_now drops only after the loan is really released: the parent charges
  // a death held_now + 1 duplicates and drained() waits for held_now == 0, so
  // neither may see a loan as gone while its reference still exists. Last in,
  // first out, so held_keys[0, held_now) always covers every held loan.
  auto release_all = [&]() {
    while (nheld > 0) {
      const uint32_t k = nheld - 1;
      check_held(k);
      held[k].reset();
      held_size[k] = 0;
      nheld = k;
      c->held_now.store(k, std::memory_order_release);
      c->held_keys[k].store(0, std::memory_order_release);
    }
  };
  for (;;) {
    if (l->phase.load(std::memory_order_relaxed) == kPhaseExit) break;
    const uint32_t gen = l->gen.load(std::memory_order_acquire);
    const uint32_t mode = c->mode.load(std::memory_order_acquire);
    c->paused_gen.store(gen, std::memory_order_release);
    c->paused.store(mode == kModePause ? 1 : 0, std::memory_order_release);
    if (mode == kModePause) {
      release_all();
      c->mode_ack.store(mode, std::memory_order_release);
      c->mode_ack_gen.store(gen, std::memory_order_release);
      sleep_us(200);
      continue;
    }
    if (mode == kModeNormal && nheld != 0) release_all();
    if (mode == kModeHold) {
      // Take up to the loan limit and keep the loans until told otherwise.
      while (nheld < kHoldLoans) {
        typename Topic::ReadLoan loan;
        const Status ts = sub.take(loan);
        if (ts != Status::kOk) {
          if (ts != Status::kWouldBlock) record_bad_take(ts);
          break;
        }
        held[nheld] = std::move(loan);
        uint64_t msg_key = 0;
        held_size[nheld] =
            consume<Topic>(held[nheld], group, private_index, rng, held_copy[nheld], msg_key);
        // Crash-safe order: publish held_keys[nheld] before incrementing held_now.
        c->held_keys[nheld].store(msg_key, std::memory_order_release);
        ++nheld;
        c->held_now.store(nheld, std::memory_order_release);
      }
      c->mode_ack.store(mode, std::memory_order_release);
      c->mode_ack_gen.store(gen, std::memory_order_release);
      sleep_us(300);
      continue;
    }
    c->mode_ack.store(mode, std::memory_order_release);
    c->mode_ack_gen.store(gen, std::memory_order_release);
    typename Topic::ReadLoan loan;
    const Status status = sub.wait_take(loan, std::chrono::milliseconds(1));
    if (status == Status::kOk) {
      // Both loans go through held[], so that each one is re-validated when
      // it is released, however long it was held.
      held[0] = std::move(loan);
      uint64_t msg_key0 = 0;
      held_size[0] = consume<Topic>(held[0], group, private_index, rng, held_copy[0], msg_key0);
      c->held_keys[0].store(msg_key0, std::memory_order_release);
      nheld = 1;
      c->held_now.store(1, std::memory_order_release);
      g_sample_occupancy();
      if (rng() % 8 == 0) {
        // Hold the loan briefly, and take a second one while holding it.
        sleep_us(rng() % 2000);
        typename Topic::ReadLoan second;
        const Status ts2 = sub.take(second);
        if (ts2 == Status::kOk) {
          held[1] = std::move(second);
          uint64_t msg_key1 = 0;
          held_size[1] = consume<Topic>(held[1], group, private_index, rng, held_copy[1], msg_key1);
          c->held_keys[1].store(msg_key1, std::memory_order_release);
          nheld = 2;
          c->held_now.store(2, std::memory_order_release);
          sleep_us(rng() % 1000);
        } else if (ts2 != Status::kWouldBlock) {
          record_bad_take(ts2);
        }
      }
      release_all();
    } else if (status != Status::kWouldBlock && status != Status::kTimedOut) {
      record_bad_take(status);
    }
    if (rng() % 32 == 0) sleep_us(1000 + rng() % 3000);
  }
  release_all();
}

template <class Topic>
void maintainer_loop(Topic& topic, ChildCtl* c) {
  const int32_t idx = static_cast<int32_t>(c - g_ledger->children);
  const int32_t my_pid = static_cast<int32_t>(getpid());
  c->ready.store(1);
  Ledger* l = g_ledger;
  uint32_t iteration = 0;
  for (;;) {
    if (l->phase.load(std::memory_order_relaxed) == kPhaseExit) break;
    const uint32_t gen = l->gen.load(std::memory_order_acquire);
    const bool want = l->maint_pause.load(std::memory_order_acquire) != 0;
    c->paused_gen.store(gen, std::memory_order_release);
    c->paused.store(want ? 1 : 0, std::memory_order_release);
    if (want) {
      sleep_us(300);
      continue;
    }
    RecoveryReport collect_report;
    (void)topic.collect_garbage(&collect_report);
    record_collect_result(l, collect_report, static_cast<uint32_t>(g_cfg),
                          l->epoch.load(std::memory_order_relaxed), idx, my_pid,
                          l->current_target_kp.load(std::memory_order_relaxed));
    if (iteration % 3 == 2) {
      RecoveryReport recover_report;
      const Status rstatus = topic.recover(&recover_report);
      record_recover_result(l, rstatus, recover_report, static_cast<uint32_t>(g_cfg),
                            l->epoch.load(std::memory_order_relaxed), idx, my_pid,
                            l->current_target_kp.load(std::memory_order_relaxed));
    }
    ++iteration;
    sleep_us(1000);
  }
}

template <class Config>
[[noreturn]] void child_main(int cfg, int idx, uint64_t seed, const std::string& name,
                             pid_t parent_pid) {
  close_inherited_fds();
  prctl(PR_SET_PDEATHSIG, SIGKILL);
  if (getppid() != parent_pid) _exit(0);
  g_cfg = cfg;
  ChildCtl* c = &g_ledger->children[idx];
  g_ctl = c;
  shm_pubsub::detail::fault_hook() = &fault_hook;
  try {
    shm_pubsub::Options o;
    o.name = name;
    o.self_heal = false;  // maintenance belongs to the two maintainer processes
    o.block_timeout = std::chrono::milliseconds(10);
    shm_pubsub::Topic<Config> topic(o);
    RawT<Config> raw(name);
    g_raw = &raw;
    g_sample_occupancy = &sample_occupancy<Config>;
    g_group_membership = &group_membership<Config>;
    std::mt19937_64 rng(seed);
    switch (c->role.load()) {
      case kRolePublisher:
        publisher_loop(topic, c, rng);
        break;
      case kRoleSubscriber:
        subscriber_loop(topic, c, rng);
        break;
      default:
        maintainer_loop(topic, c);
        break;
    }
  } catch (const std::exception& e) {
    if (g_ledger->child_error_set.exchange(1) == 0) {
      std::snprintf(g_ledger->child_error, sizeof(g_ledger->child_error),
                    "epoch %u child %d: %.150s", g_ledger->epoch.load(), idx, e.what());
    }
    _exit(3);
  }
  _exit(0);
}

// ---------------------------------------------------------------------------
// Command line
// ---------------------------------------------------------------------------

bool sanitizer_build() {
#if defined(__SANITIZE_ADDRESS__) || defined(__SANITIZE_THREAD__)
  return true;
#elif defined(__has_feature)
#if __has_feature(address_sanitizer) || __has_feature(thread_sanitizer)
  return true;
#else
  return false;
#endif
#else
  return false;
#endif
}

void usage() {
  std::fprintf(stderr,
               "usage: mpmc_crash_stress_test [--ci]          (CI mode, the default)\n"
               "       mpmc_crash_stress_test --seconds N [--config all|default|wide]\n"
               "                              [--seed N] [--require-all-kill-points]\n"
               "                              [--kill-points a,b,c] [--run-number N]\n"
               "                              [--sanitizer]\n"
               "--require-all-kill-points needs all 24 points in every selected configuration;\n"
               "a --kill-points list given with it must name all of them.\n");
}

// ---------------------------------------------------------------------------

enum EpochKind { kEpochNormal, kEpochFault, kEpochAllDead };
enum Scenario {
  kScenSteady,
  kScenPark,
  kScenFlush,
  kScenQuietRecover,
  kScenOrphanRecover,
  kScenHoleReclaim,
  kScenDeadReclaim,
  kScenRecount
};

Scenario scenario_for(int kp) {
  switch (kp) {
    case kParkAfterClaim:
    case kParkAfterPublish:
    case kParkAfterAccount:
    case kParkAfterArm:
      // Arm before the kill: the reclaimer parks the hold itself.
      return kScenPark;
    case kFlushBeforeTempRef:
    case kFlushAfterMatch:
    case kFlushAfterTicket:
    case kFlushAfterCommit:
    case kFlushAfterEnqueue:
    case kFlushAfterCellClear:
    case kFlushBeforeFullRollback:
      // Arm once the rows are parked and the queue is still full.
      return kScenFlush;
    case kRepairAfterSnapshot:
      return kScenQuietRecover;
    case kRepairBeforePush:
      return kScenOrphanRecover;
    case kRepairAfterRearm:
    case kRepairBeforeTombstone:
    case kRepairAfterTombstone:
      return kScenHoleReclaim;
    case kReclaimAfterResolve:
    case kReclaimBeforeFree:
      return kScenDeadReclaim;
    case kRecountBeforeCas:
      return kScenRecount;
    default:
      return kScenSteady;
  }
}

struct EpochStats {
  uint64_t attempted = 0;
  uint64_t confirmed = 0;
  uint64_t uncertain = 0;
  uint64_t nosub = 0;
  uint64_t unexpected = 0;
  uint64_t lost_g1 = 0;
  uint64_t lost_g2 = 0;
  uint64_t nosub_received = 0;
  uint64_t dups = 0;
  uint64_t received[kGroups + 1] = {};
  uint64_t private_received[kPrivateSubs] = {};
  uint64_t g3_targeted = 0;  // attempts whose publish() returned with G3 as a target
  uint64_t g3_distinct = 0;  // of those, the ones G3 received at least once
};

struct EpochResult {
  bool ok = true;
  bool hit = true;
};

template <class Config>
class Run {
 public:
  using Topic = shm_pubsub::Topic<Config>;
  using Raw = RawT<Config>;

  Run(int cfg, const std::string& name, const Cli& cli, Ledger* ledger)
      : cfg_(cfg),
        name_(name),
        cli_(cli),
        ledger_(ledger),
        rng_(cli.seed * 0x9e3779b97f4a7c15ULL + static_cast<uint64_t>(cfg) * 7919 + 1),
        n_pub_(Config::kMaxPublishers),
        n_children_(Config::kMaxPublishers + kSubscribers + kMaintainers),
        cfg_name_(cfg == 0 ? "Default8x16" : "Wide16x16") {}

  // start_ms is the origin of the timestamps this run prints and deadline_ms
  // the absolute time at which it stops starting epochs. main() passes the
  // process start and one shared deadline in CI mode.
  // Every failure path, exceptions included, prints the diagnostics and the
  // kill sequence and reaps every child before it returns.
  bool run(uint64_t start_ms, uint64_t deadline_ms);

 private:
  bool run_epochs(uint64_t deadline_ms);
  ChildCtl* ctl(int idx) { return &ledger_->children[idx]; }
  bool alive(int idx) { return ctl(idx)->pid.load() > 0; }
  bool is_publisher(int idx) const { return idx < static_cast<int>(n_pub_); }
  bool is_subscriber(int idx) const {
    return idx >= static_cast<int>(n_pub_) && idx < static_cast<int>(n_pub_ + kSubscribers);
  }
  // Endpoints take whichever slot is free, so the slot a child holds is the
  // one it recorded, not a function of its index.
  uint32_t slot_of(int idx) { return ctl(idx)->slot.load(); }
  std::vector<int> members_of(uint32_t g) {
    std::vector<int> out;
    for (int idx = static_cast<int>(n_pub_); idx < static_cast<int>(n_pub_ + kSubscribers); ++idx) {
      if (ctl(idx)->group.load() == g) out.push_back(idx);
    }
    return out;
  }

  void fail(const std::string& what) {
    failures_.push_back(cfg_name_ + std::string(": ") + what);
    std::fprintf(stderr, "[%s] FAIL (epoch %" PRIu64 "): %s\n", cfg_name_, epoch_, what.c_str());
  }
  void log(const std::string& what) {
    kill_log_.push_back("t=" + std::to_string(now_ms() - start_ms_) +
                        "ms epoch=" + std::to_string(epoch_) + " " + what);
    if (kill_log_.size() > 400) kill_log_.erase(kill_log_.begin());
  }
  // A wait that timed out and is retried within the scenario's own budget. It
  // is printed at once, so that it is visible in a run that succeeds as well.
  void log_retry(const std::string& what) {
    log("retry: " + what);
    std::fprintf(stderr, "[%s] retry (epoch %" PRIu64 "): %s\n", cfg_name_, epoch_, what.c_str());
  }
  // Runs one diagnostic or cleanup step. An exception fails the run but does
  // not propagate, so the next step always runs.
  template <class Fn>
  bool guarded(const char* step, Fn&& fn) {
    GuardError error;
    if (run_guarded(fn, error)) return true;
    guard_failed_ = true;
    std::fprintf(stderr, "[%s] exception in the parent (%s): %s\n", cfg_name_, step, error.text);
    GuardError ignored;
    (void)run_guarded(
        [&] { fail(std::string("exception in the parent (") + step + "): " + error.text); },
        ignored);
    return false;
  }
  const char* role_name(int idx) const {
    if (is_publisher(idx)) return "publisher";
    if (is_subscriber(idx)) return "subscriber";
    return "maintainer";
  }

  // --- process control ---
  bool spawn(int idx);
  void handle_death(pid_t pid, int status);
  void reap();
  void kill_child(int idx, const char* why);
  void defer(int idx, bool on);
  // While the maintainers are paused nothing reclaims a dead child's slot, so
  // a respawned child would block in its endpoint constructor and never pause.
  // Scenarios that kill with the maintainers paused keep every child down and
  // call undefer_all() once the maintainers run again.
  void defer_all() {
    for (uint32_t i = 0; i < n_children_; ++i) deferred_[i] = true;
  }
  void undefer_all() {
    for (uint32_t i = 0; i < n_children_; ++i) defer(static_cast<int>(i), false);
  }
  int kill_holders(uint32_t g, int max_kills);

  template <class F>
  bool wait_for(F pred, uint64_t timeout_ms) {
    return wait_for_condition(pred, timeout_ms, [&] { reap(); });
  }
  // Which live children keep a synchronization wait from completing.
  template <class F>
  std::string blockers(F is_blocking) {
    std::string out;
    for (uint32_t i = 0; i < n_children_; ++i) {
      const int idx = static_cast<int>(i);
      const ChildCtl* c = ctl(idx);
      if (!alive(idx) || !is_blocking(*c)) continue;
      char text[200];
      std::snprintf(text, sizeof(text),
                    " %s %d(pid=%d ready=%u paused=%u@%u mode=%u ack=%u@%u held=%u)",
                    role_name(idx), idx, c->pid.load(), c->ready.load(), c->paused.load(),
                    c->paused_gen.load(), c->mode.load(), c->mode_ack.load(),
                    c->mode_ack_gen.load(), c->held_now.load());
      out += text;
    }
    return "; gen=" + std::to_string(ledger_->gen.load()) +
           " blocked by:" + (out.empty() ? std::string(" none") : out);
  }
  std::string unpaused(uint32_t role) {
    return blockers([&](const ChildCtl& c) {
      return c.role.load() == role &&
             (c.paused.load() == 0 || c.paused_gen.load() != ledger_->gen.load());
    });
  }
  std::string not_ready() {
    return blockers([](const ChildCtl& c) { return c.ready.load() == 0; });
  }
  std::string still_alive() {
    return blockers([](const ChildCtl&) { return true; });
  }

  // --- predicates ---
  bool all_ready() {
    for (uint32_t i = 0; i < n_children_; ++i) {
      if (alive(static_cast<int>(i)) && ctl(static_cast<int>(i))->ready.load() == 0) return false;
    }
    return true;
  }
  bool role_paused(uint32_t role) {
    for (uint32_t i = 0; i < n_children_; ++i) {
      const ChildCtl* c = ctl(static_cast<int>(i));
      if (c->role.load() != role || c->pid.load() <= 0) continue;
      if (c->paused.load() == 0 || c->paused_gen.load() != ledger_->gen.load()) return false;
    }
    return true;
  }
  bool group_full(uint32_t g) { return raw_->group_size(g) == Config::kQueueCapacity; }
  bool all_groups_full() {
    for (uint32_t g = 1; g <= kGroups; ++g) {
      if (!group_full(g)) return false;
    }
    return true;
  }
  bool all_groups_empty() {
    for (uint32_t g = 1; g <= kGroups; ++g) {
      if (raw_->group_size(g) != 0) return false;
    }
    return true;
  }
  bool all_holding(uint32_t g) {
    for (int idx : members_of(g)) {
      const ChildCtl* c = ctl(idx);
      if (c->pid.load() > 0 && c->held_now.load() == 0) return false;
    }
    return true;
  }
  bool all_mode_acked(uint32_t g, uint32_t mode) {
    const uint32_t cur_gen = ledger_->gen.load();
    for (int idx : members_of(g)) {
      const ChildCtl* c = ctl(idx);
      if (c->pid.load() <= 0) continue;
      if (c->mode_ack.load() != mode || c->mode_ack_gen.load() != cur_gen) return false;
    }
    return true;
  }
  // Nothing in G1 or G2 can move any more: every member acknowledged Hold for
  // the current generation and has all its loans, and the queues are full.
  bool all_dead_stable() {
    for (uint32_t g = 1; g <= 2; ++g) {
      if (!group_full(g) || !all_mode_acked(g, kModeHold)) return false;
      for (int idx : members_of(g)) {
        if (!alive(idx) || ctl(idx)->held_now.load() != kHoldLoans) return false;
      }
    }
    return true;
  }
  std::string all_dead_state() {
    return " (G1 depth=" + std::to_string(raw_->group_size(1)) +
           " G2 depth=" + std::to_string(raw_->group_size(2)) + ")" +
           blockers([&](const ChildCtl& c) {
             const uint32_t g = c.group.load();
             return (g == 1 || g == 2) && (c.mode_ack.load() != kModeHold ||
                                           c.mode_ack_gen.load() != ledger_->gen.load() ||
                                           c.held_now.load() != kHoldLoans);
           });
  }
  // What a wait on group g's queue, holds or parked rows depends on: the queue
  // depth, the pending rows and every member, dead ones included.
  std::string group_state(uint32_t g) {
    std::string out = " (G" + std::to_string(g) + " depth=" + std::to_string(raw_->group_size(g)) +
                      "/" + std::to_string(uint32_t{Config::kQueueCapacity}) +
                      " flushable_rows=" + std::to_string(raw_->flushable_rows(g)) +
                      " occupied_rows(all groups)=" + std::to_string(raw_->occupied_rows()) +
                      " gen=" + std::to_string(ledger_->gen.load()) + " members:";
    for (int idx : members_of(g)) {
      const ChildCtl* c = ctl(idx);
      char text[200];
      std::snprintf(text, sizeof(text), " %d[pid=%d ready=%u mode=%u ack=%u@%u held=%u%s%s]", idx,
                    c->pid.load(), c->ready.load(), c->mode.load(), c->mode_ack.load(),
                    c->mode_ack_gen.load(), c->held_now.load(),
                    c->protected_member.load() != 0 ? " protected" : "",
                    deferred_[idx] ? " deferred" : "");
      out += text;
    }
    return out + ")";
  }
  bool any_holding(uint32_t g) {
    for (int idx : members_of(g)) {
      const ChildCtl* c = ctl(idx);
      if (c->pid.load() > 0 && c->protected_member.load() == 0 && c->held_now.load() >= 1) {
        return true;
      }
    }
    return false;
  }
  bool drained() {
    if (!all_groups_empty()) return false;
    for (uint32_t p = 0; p < kPrivateSubs; ++p) {
      if (raw_->private_size(slot_of(n_pub_ + 14 + p)) != 0) return false;
    }
    if (raw_->occupied_rows() != 0) return false;
    if (!all_blocks_unreferenced(raw_->region())) return false;
    for (uint32_t i = 0; i < n_children_; ++i) {
      if (alive(static_cast<int>(i)) && ctl(static_cast<int>(i))->held_now.load() != 0)
        return false;
    }
    return true;
  }
  bool all_gone() {
    for (uint32_t i = 0; i < n_children_; ++i) {
      if (alive(static_cast<int>(i))) return false;
    }
    return true;
  }

  // --- shared controls ---
  // Every change of a pause flag or of a subscriber mode bumps the generation
  // the children tag their pause state with.
  void bump() { ledger_->gen.fetch_add(1); }
  void set_group_mode(uint32_t g, uint32_t mode) {
    for (int idx : members_of(g)) ctl(idx)->mode.store(mode);
    bump();
  }
  void set_all_subs_mode(uint32_t mode) {
    for (uint32_t i = n_pub_; i < n_pub_ + kSubscribers; ++i)
      ctl(static_cast<int>(i))->mode.store(mode);
    bump();
  }
  void set_pub_pause(bool on) {
    ledger_->pub_pause.store(on ? 1 : 0);
    bump();
  }
  void set_maint_pause(bool on) {
    ledger_->maint_pause.store(on ? 1 : 0);
    bump();
  }
  void arm(int kp, int n) {
    ledger_->armed_remaining.store(n);
    ledger_->armed_kp.store(kp);
  }
  void disarm() { ledger_->armed_kp.store(-1); }
  uint64_t reached(int kp) { return ledger_->points[cfg_][kp].reached.load(); }
  uint64_t killed(int kp) { return ledger_->points[cfg_][kp].killed.load(); }
  // The point was killed at least once since this epoch began.
  bool hit(int kp) { return killed(kp) > killed_at_start_[kp]; }

  // Mandatory precondition helper: pauses publishers and subscribers.
  bool quiet() {
    set_pub_pause(true);
    set_all_subs_mode(kModePause);
    if (!wait_for([&] { return role_paused(kRolePublisher) && role_paused(kRoleSubscriber); },
                  1500)) {
      fail("timeout waiting for quiet() (publishers and subscribers to pause)" +
           unpaused(kRolePublisher) + unpaused(kRoleSubscriber));
      return false;
    }
    return true;
  }
  void resume() {
    set_pub_pause(false);
    set_maint_pause(false);
    set_all_subs_mode(kModeNormal);
  }
  // Fills group g's queue while its members hold their loans, so a member
  // killed now cannot hand its holds back to the queue.
  bool prime_park(uint32_t g) {
    set_group_mode(g, kModePause);
    if (!wait_for([&] { return group_full(g); }, 400)) {
      log_retry("prime_park: G" + std::to_string(g) + " queue did not fill" + group_state(g));
      return false;
    }
    set_group_mode(g, kModeHold);
    // Every member now holds its loans and none takes any more, so the
    // publishers keep the queue full from here on.
    if (!wait_for([&] { return group_full(g) && all_holding(g) && all_mode_acked(g, kModeHold); },
                  400)) {
      log_retry("prime_park: G" + std::to_string(g) +
                " members did not all hold with a full queue" + group_state(g));
      return false;
    }
    return true;
  }
  bool release_group(uint32_t g) {
    set_group_mode(g, kModeNormal);
    for (int idx : members_of(g)) defer(idx, false);
    if (wait_for([&] { return raw_->flushable_rows(g) == 0; }, 500)) return true;
    log_retry("release_group: G" + std::to_string(g) + " still has parked rows" + group_state(g));
    return false;
  }

  // --- scenarios ---
  // Durably parks the holds of dead members of group g and then lets a live
  // member flush them. A park point is armed before the kill (the reclaimer
  // parks); a flush point is armed once the rows are parked, with the
  // maintainers paused so that a member's take() does the flush. kp == -1
  // only produces the coverage.
  bool park_and_flush(uint32_t g, int kp, int max_kills);
  bool scenario_quiet_recover(int kp);
  bool scenario_orphan_recover(int kp);
  bool scenario_hole_reclaim(int kp);
  bool scenario_dead_reclaim(int kp);
  bool scenario_recount(int kp);
  bool scenario_all_dead();
  void coverage_park_flush();
  bool boundary_phases(bool fault_epoch);
  bool run_scenario(int kp);

  // --- epoch ---
  bool begin_epoch();
  bool end_epoch(EpochKind kind, int kp, bool target_hit);
  EpochResult run_epoch(EpochKind kind, int kp);
  bool converge();
  bool verify(EpochKind kind, EpochStats& st);
  bool epoch_coverage(bool need_park_flush);
  bool cumulative_coverage();
  // Every section is guarded: one that throws does not hide the others or skip
  // the cleanup that follows.
  void dump_state();
  void dump_rows();
  void dump_groups();
  void dump_slots();
  void dump_blocks();
  void dump_children();
  void init_children();
  void print_duplicates();

  int cfg_;
  std::string name_;
  const Cli& cli_;
  Ledger* ledger_;
  std::mt19937_64 rng_;
  uint32_t n_pub_;
  uint32_t n_children_;
  const char* cfg_name_;
  std::unique_ptr<Topic> topic_;
  std::unique_ptr<Raw> raw_;
  uint64_t start_ms_ = 0;
  uint64_t epoch_ = 0;
  uint64_t epoch_bound_ = 0;
  bool deferred_[kMaxChildren] = {};
  std::vector<std::string> failures_;
  std::vector<std::string> kill_log_;
  uint64_t killed_at_start_[kPointCount] = {};
  uint64_t enq_start_[kGroups + 1] = {};
  uint64_t dropped_start_[kGroups + 1] = {};
  uint64_t dropped_oldest_start_[kGroups + 1] = {};
  uint64_t discarded_start_[kGroups + 1] = {};
  // GroupRecord::epoch at the start and at the end of the epoch's traffic:
  // the difference is the number of times the group ran out of members.
  uint64_t epoch_start_[kGroups + 1] = {};
  uint64_t epoch_end_[kGroups + 1] = {};
  uint64_t park_start_ = 0;
  uint64_t flush_start_ = 0;
  uint64_t flush0_start_ = 0;
  uint64_t epoch_start_ms_ = 0;
  uint32_t cum_occ_[kGroups + 1] = {};
  uint64_t cum_park_ = 0;
  uint64_t cum_flush_ = 0;
  bool normal_done_ = false;
  bool dead_done_ = false;
  bool guard_failed_ = false;  // a guarded() step threw
  // Never throws. Every child is signalled before anything that allocates, and
  // if the regular reaping (which also reports how each child died) throws,
  // the children are reaped without it.
  void kill_all_children() {
    ledger_->phase.store(kPhaseExit);
    for (uint32_t i = 0; i < n_children_; ++i) {
      ChildCtl* c = ctl(static_cast<int>(i));
      if (c->pid.load() <= 0) continue;
      c->death_cause.store(kDeathParent);
      ::kill(c->pid.load(), SIGKILL);
    }
    const bool reaped = guarded("reaping the children", [&] {
      for (uint32_t i = 0; i < n_children_; ++i) {
        const int idx = static_cast<int>(i);
        if (!alive(idx)) continue;
        log(std::string("kill ") + role_name(idx) + " " + std::to_string(idx) + ": cleanup");
      }
      if (!wait_for([&] { return all_gone(); }, 3000)) {
        fail("children left after SIGKILL during cleanup" + still_alive());
      }
    });
    if (reaped) return;
    auto reap_quietly = [&] {
      for (uint32_t i = 0; i < n_children_; ++i) {
        ChildCtl* c = ctl(static_cast<int>(i));
        const pid_t pid = c->pid.load();
        if (pid <= 0) continue;
        const pid_t got = waitpid(pid, nullptr, WNOHANG);
        if (got == pid || (got < 0 && errno == ECHILD)) c->pid.store(-1);
      }
    };
    const bool gone = wait_for_condition([&] { return all_gone(); }, 3000, reap_quietly);
    if (!gone) std::fprintf(stderr, "[%s] children left after the fallback reap\n", cfg_name_);
  }
  // all-group-members-dead epoch
  AllDeadSnapshot all_dead_snap_;
  bool all_dead_ran_ = false;
};

template <class Config>
void Run<Config>::init_children() {
  for (uint32_t i = 0; i < n_children_; ++i) {
    ChildCtl* c = ctl(static_cast<int>(i));
    c->pid.store(-1);
    c->incarnation.store(0);
    c->protected_member.store(0);
    c->private_index.store(0);
    c->slot.store(0);
    c->group.store(0);
    if (i < n_pub_) {
      c->role.store(kRolePublisher);
    } else if (i < n_pub_ + kSubscribers) {
      const uint32_t s = i - n_pub_;
      c->role.store(kRoleSubscriber);
      // G1: 0..3, G2: 4..7, G3: 8..10, G4: 11..13, private: 14..15.
      c->group.store(s < 4 ? 1 : s < 8 ? 2 : s < 11 ? 3 : s < 14 ? 4 : 0);
      // One member of each durable group is never killed in a normal epoch,
      // so the group never becomes empty unexpectedly.
      if (s == 0 || s == 4) c->protected_member.store(1);
      if (s >= 14) c->private_index.store(s - 14);
    } else {
      c->role.store(kRoleMaintainer);
    }
  }
}

template <class Config>
bool Run<Config>::spawn(int idx) {
  ChildCtl* c = ctl(idx);
  c->ready.store(0);
  c->paused.store(0);
  c->paused_gen.store(0);
  c->mode_ack.store(kModeNormal);
  c->mode_ack_gen.store(0);
  c->held_now.store(0);
  for (uint32_t k = 0; k < kMaxHeldLoans; ++k) c->held_keys[k].store(0);
  c->death_cause.store(kDeathNone);
  c->mode.store(kModeNormal);
  c->incarnation.fetch_add(1);
  const uint64_t child_seed = rng_() ^ (static_cast<uint64_t>(idx) << 32) ^
                              (static_cast<uint64_t>(c->incarnation.load()) << 8) ^ epoch_;
  const pid_t parent = ::getpid();
  std::fflush(stdout);
  std::fflush(stderr);
  const pid_t pid = fork();
  if (pid < 0) {
    fail("fork failed");
    return false;
  }
  if (pid == 0) child_main<Config>(cfg_, idx, child_seed, name_, parent);
  c->pid.store(pid);
  return true;
}

template <class Config>
void Run<Config>::handle_death(pid_t pid, int status) {
  int idx = -1;
  for (uint32_t i = 0; i < n_children_; ++i) {
    if (ctl(static_cast<int>(i))->pid.load() == pid) {
      idx = static_cast<int>(i);
      break;
    }
  }
  if (idx < 0) return;
  ChildCtl* c = ctl(idx);
  c->pid.store(-1);
  const uint32_t cause = c->death_cause.load();
  char text[200];
  if (WIFEXITED(status) && WEXITSTATUS(status) == 0) {
    if (ledger_->phase.load() != kPhaseExit) {
      std::snprintf(text, sizeof(text), "%s %d exited early", role_name(idx), idx);
      fail(text);
    }
    return;
  }
  // Every non-graceful death may cause at most (loans held + 1 in-flight
  // operation) duplicates in G1 and G2. Publishers and maintainers hold no
  // loans, so their term is 1.
  epoch_bound_ += c->held_now.load() + 1;
  if (WIFSIGNALED(status) && WTERMSIG(status) == SIGKILL &&
      (cause == kDeathParent || (cause & 0xff) == kDeathHook)) {
    if ((cause & 0xff) == kDeathHook) {
      std::snprintf(text, sizeof(text), "%s %d killed itself at %s (held %u)", role_name(idx), idx,
                    kPointNames[cause >> 8], c->held_now.load());
    } else {
      std::snprintf(text, sizeof(text), "%s %d killed by the parent (held %u)", role_name(idx), idx,
                    c->held_now.load());
    }
    log(text);
  } else {
    if (WIFEXITED(status)) {
      std::snprintf(text, sizeof(text), "%s %d exited with status %d (%.120s)", role_name(idx), idx,
                    WEXITSTATUS(status), ledger_->child_error);
      dump_state();
    } else {
      std::snprintf(text, sizeof(text), "%s %d died from signal %d", role_name(idx), idx,
                    WTERMSIG(status));
    }
    fail(text);
    log(text);
  }
  if (ledger_->phase.load() == kPhaseRun) {
    const uint32_t group = c->group.load();
    if (group >= 1 && group <= kGroups) {
      ledger_->group_deaths[group].fetch_add(1, std::memory_order_relaxed);
    }
    if (!deferred_[idx]) spawn(idx);
  }
}

template <class Config>
void Run<Config>::reap() {
  for (;;) {
    int status = 0;
    const pid_t pid = waitpid(-1, &status, WNOHANG);
    if (pid <= 0) return;
    handle_death(pid, status);
  }
}

template <class Config>
void Run<Config>::kill_child(int idx, const char* why) {
  ChildCtl* c = ctl(idx);
  if (c->pid.load() <= 0) return;
  c->death_cause.store(kDeathParent);
  ::kill(c->pid.load(), SIGKILL);
  log(std::string("kill ") + role_name(idx) + " " + std::to_string(idx) + ": " + why);
}

template <class Config>
void Run<Config>::defer(int idx, bool on) {
  deferred_[idx] = on;
  if (!on && ledger_->phase.load() == kPhaseRun && !alive(idx)) spawn(idx);
}

template <class Config>
int Run<Config>::kill_holders(uint32_t g, int max_kills) {
  int n = 0;
  for (int idx : members_of(g)) {
    if (n >= max_kills) break;
    const ChildCtl* c = ctl(idx);
    if (c->pid.load() <= 0 || c->protected_member.load() != 0 || c->held_now.load() == 0) continue;
    kill_child(idx, "holding loans");
    ++n;
  }
  return n;
}

template <class Config>
bool Run<Config>::park_and_flush(uint32_t g, int kp, int max_kills) {
  const bool park_point = kp >= kParkAfterClaim && kp <= kParkAfterArm;
  const uint64_t park0 = reached(kParkAfterClaim);
  const uint64_t flush0 = reached(kFlushAfterEnqueue);
  for (int attempt = 0; attempt < 6; ++attempt) {
    if (kp >= 0 && hit(kp)) return true;
    if (!prime_park(g)) continue;
    for (int idx : members_of(g)) deferred_[idx] = true;
    if (park_point) arm(kp, 1);
    if (kill_holders(g, max_kills) == 0) {
      release_group(g);
      continue;
    }
    if (park_point) (void)wait_for([&] { return hit(kp); }, 300);
    const bool parked = wait_for([&] { return raw_->flushable_rows(g) >= 1; }, 500);
    if (!parked) {
      log_retry("park_and_flush: no row was parked in G" + std::to_string(g) + group_state(g));
    }
    if (parked) {
      // The queue is still full and stays full: with the publishers paused, a
      // member's first take() rolls the rows back and its next one flushes
      // them onto the cell it has just freed.
      set_maint_pause(true);
      const bool mp = wait_for([&] { return role_paused(kRoleMaintainer); }, 300);
      const std::string maintainers = mp ? std::string() : unpaused(kRoleMaintainer);
      set_pub_pause(true);
      const bool pp = wait_for([&] { return role_paused(kRolePublisher); }, 300);
      if (mp && pp) {
        if (kp >= 0 && !park_point) arm(kp, 1);
        set_group_mode(g, kModeNormal);
        if (!wait_for([&] { return raw_->flushable_rows(g) == 0; }, 500)) {
          const std::string what =
              "park_and_flush: G" + std::to_string(g) + " parked rows were not flushed";
          if (kp >= 0 && hit(kp)) {
            // Not a retry: the target was hit, and the row its victim was
            // flushing can be left to the reclaimer, which is paused here.
            log(what + " after the kill at " + kPointNames[kp] + group_state(g));
          } else {
            log_retry(what + group_state(g));
          }
        }
        disarm();
      } else {
        disarm();
        log_retry("park_and_flush: could not pause before the flush; maintainers" +
                  (mp ? std::string(" paused") : maintainers) + "; publishers" +
                  (pp ? std::string(" paused") : unpaused(kRolePublisher)) + group_state(g));
      }
      set_maint_pause(false);
      set_pub_pause(false);
    } else {
      disarm();
    }
    // Only scheduling: the outcome is judged by the counters below.
    (void)release_group(g);
    if (kp < 0 && reached(kParkAfterClaim) != park0 && reached(kFlushAfterEnqueue) != flush0) {
      return true;
    }
  }
  return kp >= 0 && hit(kp);
}

template <class Config>
bool Run<Config>::scenario_quiet_recover(int kp) {
  if (!quiet()) {
    resume();
    return false;
  }
  arm(kp, 1);
  const bool ok = wait_for([&] { return hit(kp); }, 1000);
  disarm();
  resume();
  return ok;
}

// A process that dies between dropping the last reference and pushing the
// block leaves an orphan that only repair() can free.
template <class Config>
bool Run<Config>::scenario_orphan_recover(int kp) {
  set_maint_pause(true);
  if (!wait_for([&] { return role_paused(kRoleMaintainer); }, 500)) {
    fail("scenario_orphan_recover: timeout pausing maintainers" + unpaused(kRoleMaintainer));
    resume();
    return false;
  }
  // The victim can be a publisher or a subscriber, and quiet() below runs
  // while the maintainers are still paused.
  defer_all();
  arm(kReleaseBeforePush, 1);
  const bool setup_hit = wait_for([&] { return hit(kReleaseBeforePush); }, 800);
  disarm();
  bool ok = false;
  if (!setup_hit) {
    log_retry("scenario_orphan_recover: no child died at release.before_push");
  } else if (quiet()) {
    arm(kp, 1);
    set_maint_pause(false);
    ok = wait_for([&] { return hit(kp); }, 1000);
    disarm();
  }
  resume();
  undefer_all();
  return ok;
}

// A publisher that dies between reserving and committing a cell leaves a
// hole; reclaiming that publisher's slot tombstones it.
template <class Config>
bool Run<Config>::scenario_hole_reclaim(int kp) {
  set_maint_pause(true);
  if (!wait_for([&] { return role_paused(kRoleMaintainer); }, 500)) {
    fail("scenario_hole_reclaim: timeout pausing maintainers" + unpaused(kRoleMaintainer));
    set_maint_pause(false);
    return false;
  }
  // A publisher reserving a cell leaves the hole this scenario needs; a
  // member flushing a parked row reserves one too, so every child stays down
  // until the reclaimer has tombstoned it.
  defer_all();
  arm(kQueueAfterReserve, 1);
  const bool setup_hit = wait_for([&] { return hit(kQueueAfterReserve); }, 800);
  disarm();
  if (!setup_hit) {
    log_retry("scenario_hole_reclaim: no child died at queue.after_reserve");
    set_maint_pause(false);
    undefer_all();
    return false;
  }
  arm(kp, 1);
  set_maint_pause(false);
  const bool ok = wait_for([&] { return hit(kp); }, 1000);
  disarm();
  undefer_all();
  return ok;
}

template <class Config>
bool Run<Config>::scenario_dead_reclaim(int kp) {
  set_maint_pause(true);
  if (!wait_for([&] { return role_paused(kRoleMaintainer); }, 500)) {
    fail("scenario_dead_reclaim: timeout pausing maintainers" + unpaused(kRoleMaintainer));
    set_maint_pause(false);
    return false;
  }
  int victim = -1;
  if (kp == kReclaimAfterResolve) {
    for (uint32_t i = 0; i < n_pub_; ++i) {
      if (alive(static_cast<int>(i))) {
        victim = static_cast<int>(i);
        break;
      }
    }
  } else {
    for (uint32_t i = n_pub_; i < n_pub_ + kSubscribers; ++i) {
      if (alive(static_cast<int>(i)) && ctl(static_cast<int>(i))->protected_member.load() == 0) {
        victim = static_cast<int>(i);
        break;
      }
    }
  }
  if (victim < 0) {
    set_maint_pause(false);
    return false;
  }
  deferred_[victim] = true;
  kill_child(victim, "reclaim scenario");
  arm(kp, 1);
  set_maint_pause(false);
  const bool ok = wait_for([&] { return hit(kp); }, 1000);
  disarm();
  defer(victim, false);
  return ok;
}

// A publisher that dies after adding a queue reference and before placing it
// in a queue leaves a unit that only the recount of its own slot removes.
template <class Config>
bool Run<Config>::scenario_recount(int kp) {
  set_maint_pause(true);
  if (!wait_for([&] { return role_paused(kRoleMaintainer); }, 500)) {
    fail("scenario_recount: timeout pausing maintainers" + unpaused(kRoleMaintainer));
    resume();
    return false;
  }
  for (uint32_t i = 0; i < n_pub_; ++i) deferred_[i] = true;
  arm(kAuxPublishAfterRef, 1);
  const bool setup_hit = wait_for([&] { return hit(kAuxPublishAfterRef); }, 800);
  disarm();
  if (!setup_hit || !quiet()) {
    resume();
    for (uint32_t i = 0; i < n_pub_; ++i) defer(static_cast<int>(i), false);
    return false;
  }
  arm(kp, 1);
  set_maint_pause(false);
  const bool ok = wait_for([&] { return hit(kp); }, 1000);
  disarm();
  resume();
  for (uint32_t i = 0; i < n_pub_; ++i) defer(static_cast<int>(i), false);
  return ok;
}

// Stop publishing while messages are queued and held, kill every member of
// G1 and G2 (including the two normally protected ones), restart them and
// let the backlog drain.
template <class Config>
bool Run<Config>::scenario_all_dead() {
  bool ok = true;
  all_dead_snap_ = AllDeadSnapshot();
  ledger_->all_dead_post_restart.store(0, std::memory_order_release);

  // A failed precondition returns at once: the epoch has failed, and
  // end_epoch() resets every mode, pause and deferral.

  // Phase 1: Switch G1 and G2 members into Hold mode and wait until every
  // member acknowledges Hold and has all its loans, and both durable group
  // queues are full. A member with a loan to spare could still take a message
  // between the snapshot and its death.
  set_group_mode(1, kModeHold);
  set_group_mode(2, kModeHold);
  if (!wait_for([&] { return all_dead_stable(); }, 800)) {
    fail("scenario_all_dead: timeout waiting for G1/G2 Hold ack, held loans, and full queues" +
         all_dead_state());
    return false;
  }

  // Phase 2: Pause all publishers and confirm no publish() is in flight.
  set_pub_pause(true);
  if (!wait_for([&] { return role_paused(kRolePublisher); }, 1500)) {
    fail("scenario_all_dead: timeout pausing publishers before snapshot" +
         unpaused(kRolePublisher));
    return false;
  }

  // Phase 3: Re-verify the stable state with no publish() in flight (the
  // pause bumped the generation, so this needs a fresh acknowledgement), then
  // snapshot per-message held keys + unreceived confirmed keys.
  if (!wait_for([&] { return all_dead_stable(); }, 500)) {
    fail("scenario_all_dead: G1/G2 not stable after publishers paused" + all_dead_state());
    return false;
  }

  for (uint32_t g = 1; g <= 2; ++g) {
    uint64_t held = 0;
    for (int idx : members_of(g)) {
      const ChildCtl* c = ctl(idx);
      const uint32_t n = c->held_now.load(std::memory_order_acquire);
      held += n;
      for (uint32_t k = 0; k < n && k < kMaxHeldLoans; ++k) {
        const uint64_t key = c->held_keys[k].load(std::memory_order_acquire);
        if (key != 0) {
          auto& vec = all_dead_snap_.held_keys[g];
          if (std::find(vec.begin(), vec.end(), key) == vec.end()) vec.push_back(key);
        }
      }
    }
    all_dead_snap_.held_backlog[g] = held;
    all_dead_snap_.backlog[g] = raw_->group_size(g) + raw_->flushable_rows(g) + held;
    all_dead_snap_.redelivered_before_restart[g] = raw_->region().groups[g].redelivered.load();
  }
  // Snapshot every confirmed message not yet received by G1/G2 before SIGKILL.
  for (uint32_t i = 0; i < kTableSize; ++i) {
    const Entry& e = ledger_->table[i];
    const uint64_t key = e.key.load(std::memory_order_acquire);
    if (key == 0) continue;
    const uint32_t st = e.state.load(std::memory_order_acquire);
    if ((st & kDone) != 0 && (st >> 8) == static_cast<uint32_t>(Status::kOk)) {
      for (uint32_t g = 1; g <= 2; ++g) {
        if (e.group_count[g - 1].load(std::memory_order_acquire) == 0) {
          all_dead_snap_.unreceived_confirmed[g].push_back(key);
        }
      }
    }
  }

  // Phase 4: SIGKILL all G1 and G2 members, including protected members.
  std::vector<int> victims = members_of(1);
  for (int idx : members_of(2)) victims.push_back(idx);
  for (int idx : victims) {
    deferred_[idx] = true;
    kill_child(idx, "all group members dead");
  }
  for (int idx : victims) {
    if (!wait_for([&] { return !alive(idx); }, 1000)) {
      fail("scenario_all_dead: timeout waiting for victim child death: child " +
           std::to_string(idx));
      return false;
    }
  }
  if (!wait_for(
          [&] {
            for (int idx : victims) {
              if (!raw_->slot_free(slot_of(idx))) return false;
            }
            return true;
          },
          4000)) {
    std::string left;
    for (int idx : victims) {
      if (!raw_->slot_free(slot_of(idx))) {
        left += " child " + std::to_string(idx) + "/slot " + std::to_string(slot_of(idx));
      }
    }
    fail("scenario_all_dead: timeout waiting for victim slots to be reclaimed:" + left);
    return false;
  }

  // Phase 5: Mark post-restart delivery phase, restart consumers, wait ready, resume publishers.
  ledger_->all_dead_post_restart.store(1, std::memory_order_release);
  set_group_mode(1, kModeNormal);
  set_group_mode(2, kModeNormal);
  for (int idx : victims) defer(idx, false);
  if (!wait_for([&] { return all_ready(); }, 3000)) {
    fail("scenario_all_dead: timeout waiting for restarted G1/G2 consumers to become ready" +
         not_ready());
    ok = false;
  }
  set_pub_pause(false);
  all_dead_ran_ = true;
  if (all_dead_snap_.backlog[1] == 0 || all_dead_snap_.backlog[2] == 0 ||
      all_dead_snap_.held_keys[1].empty() || all_dead_snap_.held_keys[2].empty()) {
    fail("all-group-dead epoch started without a held+queued backlog");
    ok = false;
  }
  return ok;
}

// A park needs a dead member and a flush needs a parked row, so both are
// impossible in a no-fault epoch (a redelivery would be a duplicate). They
// are produced here on G2 for every fault epoch whose scenario used G1.
template <class Config>
void Run<Config>::coverage_park_flush() {
  if (reached(kParkAfterClaim) != park_start_ && reached(kFlushAfterEnqueue) != flush_start_)
    return;
  if (!park_and_flush(2, -1, 1)) fail("could not produce a park and a flush for coverage");
}

template <class Config>
bool Run<Config>::epoch_coverage(bool need_park_flush) {
  for (uint32_t g = 1; g <= kGroups; ++g) {
    if (ledger_->occupancy[g].load() != 0xf) return false;
    if (raw_->enqueue_pos(g) - enq_start_[g] < 64u * Config::kQueueCapacity) return false;
  }
  if (need_park_flush) {
    if (reached(kParkAfterClaim) == park_start_) return false;
    if (reached(kFlushAfterEnqueue) == flush_start_) return false;
  }
  return true;
}

template <class Config>
bool Run<Config>::cumulative_coverage() {
  for (uint32_t g = 1; g <= kGroups; ++g) {
    if ((cum_occ_[g] & 0x9) != 0x9) return false;
    if (raw_->enqueue_pos(g) < 64u * Config::kQueueCapacity) return false;
  }
  return cum_park_ >= 1 && cum_flush_ >= 1;
}

// Fill every group queue to capacity, drain it to empty, then let the queues
// move under random holds and pauses.
template <class Config>
bool Run<Config>::boundary_phases(bool fault_epoch) {
  // The two occupancy waits only steer the traffic: the coverage itself comes
  // from what the children sampled and is asserted by epoch_coverage() or
  // cumulative_coverage().
  set_all_subs_mode(kModePause);
  if (!wait_for([&] { return all_groups_full(); }, 500)) {
    log("boundary: not every group queue was full at once");
  }
  set_pub_pause(true);
  if (!wait_for([&] { return role_paused(kRolePublisher); }, 500)) {
    fail("boundary_phases: timeout pausing publishers" + unpaused(kRolePublisher));
    return false;  // end_epoch() resets the modes and pauses
  }
  set_all_subs_mode(kModeNormal);
  if (!wait_for([&] { return all_groups_empty(); }, 500)) {
    log("boundary: not every group queue was empty at once");
  }
  set_pub_pause(false);
  if (fault_epoch) coverage_park_flush();
  const uint64_t start = now_ms();
  const uint64_t min_ms = cli_.ci ? 40 : 0;
  uint64_t next_kill = start + 30 + rng_() % 40;
  for (;;) {
    reap();
    const uint64_t t = now_ms();
    const bool covered = cli_.ci ? true : epoch_coverage(fault_epoch);
    if (covered && t - start >= min_ms) break;
    if (t - start > 3000) break;  // end_epoch() reports the missing coverage
    if (fault_epoch && t >= next_kill) {
      const uint32_t pick = static_cast<uint32_t>(rng_() % n_children_);
      if (alive(static_cast<int>(pick)) &&
          ctl(static_cast<int>(pick))->protected_member.load() == 0 && !deferred_[pick]) {
        kill_child(static_cast<int>(pick), "random fault");
      }
      next_kill = t + 30 + rng_() % 60;
    }
    sleep_us(500);
  }
  return true;
}

template <class Config>
bool Run<Config>::run_scenario(int kp) {
  switch (scenario_for(kp)) {
    case kScenPark:
    case kScenFlush:
      return park_and_flush(1, kp, 2);
    case kScenQuietRecover:
      return scenario_quiet_recover(kp);
    case kScenOrphanRecover:
      return scenario_orphan_recover(kp);
    case kScenHoleReclaim:
      return scenario_hole_reclaim(kp);
    case kScenDeadReclaim:
      return scenario_dead_reclaim(kp);
    case kScenRecount:
      return scenario_recount(kp);
    default:
      // Data-path points are hit by ordinary traffic.
      arm(kp, 1);
      (void)wait_for([&] { return hit(kp); }, 300);
      disarm();
      return hit(kp);
  }
}

template <class Config>
bool Run<Config>::begin_epoch() {
  ++epoch_;
  for (uint32_t i = 0; i < kTableSize; ++i) {
    Entry& e = ledger_->table[i];
    e.key.store(0, std::memory_order_relaxed);
    e.state.store(0, std::memory_order_relaxed);
    e.priv.store(0, std::memory_order_relaxed);
    e.phys_slot.store(0, std::memory_order_relaxed);
    for (uint32_t g = 0; g < kGroups; ++g) e.group_count[g].store(0, std::memory_order_relaxed);
    e.post_restart_count[0].store(0, std::memory_order_relaxed);
    e.post_restart_count[1].store(0, std::memory_order_relaxed);
  }
  ledger_->table_in_use.store(0);
  ledger_->all_dead_post_restart.store(0);
  ledger_->err_checksum.store(0);
  ledger_->err_changed.store(0);
  ledger_->err_not_attempted.store(0);
  ledger_->err_dup.store(0);
  ledger_->err_dup_key.store(0);
  ledger_->err_key_overflow.store(0);
  ledger_->first_dup_key.store(0);
  ledger_->first_not_attempted_key.store(0);
  ledger_->first_private_dup_key.store(0);
  ledger_->err_loan.store(0);
  ledger_->first_bad_loan.store(0);
  ledger_->err_status.store(0);
  ledger_->err_take.store(0);
  ledger_->err_table.store(0);
  ledger_->first_bad_status.store(0);
  ledger_->first_bad_take.store(0);
  ledger_->child_error_set.store(0);
  ledger_->child_error[0] = '\0';
  for (uint32_t g = 0; g <= kGroups; ++g) {
    ledger_->occupancy[g].store(0);
    ledger_->group_deaths[g].store(0);
  }
  ledger_->armed_kp.store(-1);
  ledger_->armed_remaining.store(0);
  ledger_->pub_pause.store(0);
  ledger_->maint_pause.store(0);
  ledger_->go.store(0);
  ledger_->epoch.store(static_cast<uint32_t>(epoch_));
  ledger_->gen.fetch_add(1);
  ledger_->phase.store(kPhaseRun);
  for (int k = 0; k < kPointCount; ++k) killed_at_start_[k] = killed(k);
  for (uint32_t g = 1; g <= kGroups; ++g) enq_start_[g] = raw_->enqueue_pos(g);
  park_start_ = reached(kParkAfterClaim);
  flush_start_ = reached(kFlushAfterEnqueue);
  flush0_start_ = reached(kFlushBeforeTempRef);
  epoch_start_ms_ = now_ms();
  epoch_bound_ = 0;
  all_dead_ran_ = false;
  for (uint32_t i = 0; i < n_children_; ++i) {
    deferred_[i] = false;
    ctl(static_cast<int>(i))->pid.store(-1);
    spawn(static_cast<int>(i));
  }
  // Publishers start only once every subscriber has joined its group, so
  // every attempt of the epoch has all four groups as targets.
  if (!wait_for([&] { return all_ready(); }, 5000)) {
    fail("children did not become ready" + not_ready());
    return false;
  }
  // Sampled once every child has joined its group and before any publisher
  // starts, so the deltas below cover the epoch's traffic and nothing else.
  {
    const auto snap = topic_->snapshot();
    for (uint32_t g = 1; g <= kGroups; ++g) {
      dropped_start_[g] = snap.groups[g - 1].dropped_newest;
      dropped_oldest_start_[g] = snap.groups[g - 1].dropped_oldest;
      discarded_start_[g] = snap.groups[g - 1].discarded;
      epoch_start_[g] = snap.groups[g - 1].epoch;
    }
  }
  ledger_->go.store(1);
  return true;
}

template <class Config>
bool Run<Config>::end_epoch(EpochKind kind, int kp, bool target_hit) {
  disarm();
  ledger_->maint_pause.store(0);
  set_pub_pause(true);
  set_maint_pause(false);
  set_all_subs_mode(kModeNormal);
  undefer_all();
  bool ok = true;
  if (!wait_for([&] { return role_paused(kRolePublisher); }, 3000)) {
    fail("end_epoch: timeout waiting for publishers to pause" + unpaused(kRolePublisher));
    ok = false;
  }
  if (!wait_for([&] { return drained(); }, 8000)) {
    fail("queues/blocks did not drain to empty");
    dump_state();
    ok = false;
  }
  // Every queue is empty and no publisher is inside publish(), so from here
  // on the groups only lose the members that exit.
  for (uint32_t g = 1; g <= kGroups; ++g) {
    epoch_end_[g] = raw_->region().groups[g].epoch.load(std::memory_order_acquire);
  }
  ledger_->phase.store(kPhaseExit);
  if (!wait_for([&] { return all_gone(); }, 5000)) {
    fail("children did not exit" + still_alive());
    for (uint32_t i = 0; i < n_children_; ++i) kill_child(static_cast<int>(i), "did not exit");
    if (!wait_for([&] { return all_gone(); }, 2000)) {
      fail("end_epoch: timeout waiting for all children to exit after SIGKILL");
    }
    ok = false;
  }
  ok &= converge();

  EpochStats st;
  ok &= verify(kind, st);

  // Coverage bookkeeping.
  uint32_t occ_all = 0xf;
  for (uint32_t g = 1; g <= kGroups; ++g) {
    cum_occ_[g] |= ledger_->occupancy[g].load();
    occ_all &= ledger_->occupancy[g].load();
  }
  const uint64_t park = reached(kParkAfterClaim) - park_start_;
  const uint64_t flush = reached(kFlushAfterEnqueue) - flush_start_;
  cum_park_ += park;
  cum_flush_ += flush;
  if (!cli_.ci && kind != kEpochAllDead) {
    if (!epoch_coverage(kind == kEpochFault)) {
      fail("boundary coverage not reached in this epoch");
      ok = false;
    }
  }

  const char* kind_name = kind == kEpochNormal  ? "no-fault"
                          : kind == kEpochFault ? "fault"
                                                : "all-dead";
  std::printf("[%s] epoch %" PRIu64 " %s %-28s hit=%d attempted=%" PRIu64 " confirmed=%" PRIu64
              " uncertain=%" PRIu64 " nosub=%" PRIu64 " dups=%" PRIu64 "/%" PRIu64
              " recv g1=%" PRIu64 " g2=%" PRIu64 " g3=%" PRIu64 " g4=%" PRIu64 " priv=%" PRIu64
              " park=%" PRIu64 " flush=%" PRIu64 "/%" PRIu64 " occ=%x ms=%" PRIu64 "\n",
              cfg_name_, epoch_, kind_name, kp >= 0 ? kPointNames[kp] : "-", target_hit ? 1 : 0,
              st.attempted, st.confirmed, st.uncertain, st.nosub, st.dups, epoch_bound_,
              st.received[1], st.received[2], st.received[3], st.received[4],
              st.private_received[0] + st.private_received[1], park, flush,
              reached(kFlushBeforeTempRef) - flush0_start_, occ_all, now_ms() - epoch_start_ms_);
  std::fflush(stdout);
  return ok;
}

template <class Config>
EpochResult Run<Config>::run_epoch(EpochKind kind, int kp) {
  ledger_->current_target_kp.store(kp, std::memory_order_relaxed);
  EpochResult r;
  if (!begin_epoch()) {
    r.ok = false;
    r.hit = false;
  } else if (kind == kEpochNormal) {
    r.ok = boundary_phases(false);
  } else if (kind == kEpochFault) {
    r.hit = run_scenario(kp);
    r.ok = boundary_phases(true);
  } else {
    r.ok = scenario_all_dead();
  }
  if (kind == kEpochFault && !r.hit) {
    log(std::string("kill point not hit in this epoch: ") + kPointNames[kp]);
  }
  r.ok = end_epoch(kind, kp, r.hit) && r.ok;
  // Any fail() ends the run here, also one from a helper that has no result.
  r.ok = r.ok && failures_.empty();
  return r;
}

// Stop publishing, drain, close every endpoint, then collect_garbage() and
// recover() until the region is quiescent, and check the white-box invariants.
template <class Config>
bool Run<Config>::converge() {
  RecoveryReport report;
  (void)topic_->collect_garbage(&report);
  record_collect_result(ledger_, report, static_cast<uint32_t>(cfg_), static_cast<uint32_t>(epoch_),
                        -1, static_cast<int32_t>(getpid()), ledger_->current_target_kp.load());
  Status status = Status::kBusy;
  for (int i = 0; i < 300 && status == Status::kBusy; ++i) {
    RecoveryReport rrep;
    status = topic_->recover(&rrep);
    record_recover_result(ledger_, status, rrep, static_cast<uint32_t>(cfg_),
                          static_cast<uint32_t>(epoch_), -1, static_cast<int32_t>(getpid()),
                          ledger_->current_target_kp.load());
    report = rrep;
    if (status == Status::kBusy) sleep_us(1000);
  }
  if (status != Status::kOk) {
    fail(std::string("recover() did not converge: ") + shm_pubsub::to_string(status));
    dump_state();
    return false;
  }
  RecoveryReport second;
  const Status again = topic_->recover(&second);
  if (again != Status::kOk || second.states_repaired != 0 || second.orphans_freed != 0 ||
      second.inconsistencies != 0 || second.slots_reclaimed != 0 || second.holes_filled != 0 ||
      second.cells_released != 0 || second.pins_cleared != 0 || second.members_cleared != 0) {
    char text[280];
    std::snprintf(text, sizeof(text),
                  "second recover() is not a no-op: status=%s repaired=%u orphans=%u "
                  "inconsistencies=%u slots=%u holes=%u cells=%u pins=%u members=%u",
                  shm_pubsub::to_string(again), second.states_repaired, second.orphans_freed,
                  second.inconsistencies, second.slots_reclaimed, second.holes_filled,
                  second.cells_released, second.pins_cleared, second.members_cleared);
    fail(text);
    return false;
  }

  bool ok = true;
  const auto& region = raw_->region();
  for (uint32_t k = 0; k < Raw::rows(); ++k) {
    if (shm_pubsub::detail::pending_phase(raw_->row_state(k)) !=
        shm_pubsub::detail::kPendingEmpty) {
      fail("a pending row is not Empty after convergence");
      ok = false;
      break;
    }
  }
  if (region.repair_pending.load() != 0) {
    fail("repair_pending is not zero after convergence");
    ok = false;
  }
  for (uint32_t id = 0; id < Config::kBlockCount; ++id) {
    if (raw_->block_state(id) != 0) {
      char text[96];
      std::snprintf(text, sizeof(text), "block %u still has reference word %#" PRIx64, id,
                    raw_->block_state(id));
      fail(text);
      ok = false;
      break;
    }
  }
  // White-box walk of the free list: every id exactly once, no cycle.
  const FreeListAudit audit = audit_free_list(region.free_list, Config::kBlockCount);
  if (!audit.terminated || audit.out_of_range != 0 || audit.entries != Config::kBlockCount) {
    char text[128];
    std::snprintf(text, sizeof(text),
                  "free list walk failed: terminated=%d total=%u out_of_range=%u",
                  audit.terminated ? 1 : 0, audit.entries, audit.out_of_range);
    fail(text);
    ok = false;
  } else {
    for (uint32_t id = 0; id < Config::kBlockCount; ++id) {
      if (audit.seen[id] != 1) {
        char text[96];
        std::snprintf(text, sizeof(text), "block %u appears %u times in the free list", id,
                      audit.seen[id]);
        fail(text);
        ok = false;
        break;
      }
    }
  }
  if (!topic_->snapshot().free_list_consistent) {
    fail("snapshot reports an inconsistent free list");
    ok = false;
  }
  return ok;
}

template <class Config>
bool Run<Config>::verify(EpochKind kind, EpochStats& st) {
  bool ok = true;
  auto bad = [&](const std::string& what) {
    fail(what);
    ok = false;
  };
  for (uint32_t i = 0; i < kTableSize; ++i) {
    const Entry& e = ledger_->table[i];
    const uint64_t key = e.key.load();
    if (key == 0) continue;
    const uint32_t state = e.state.load();
    const bool done = (state & kDone) != 0;
    const uint32_t status = state >> 8;
    uint32_t counts[kGroups];
    uint32_t priv = 0;
    for (uint32_t g = 0; g < kGroups; ++g) counts[g] = e.group_count[g].load();
    priv = e.priv.load();
    ++st.attempted;
    if (!done) {
      ++st.uncertain;  // the publisher died before publish() returned
    } else if (status == static_cast<uint32_t>(Status::kOk)) {
      ++st.confirmed;
    } else if (status == static_cast<uint32_t>(Status::kPartial) ||
               status == static_cast<uint32_t>(Status::kQueueFull) ||
               status == static_cast<uint32_t>(Status::kTimedOut)) {
      ++st.uncertain;
    } else if (status == static_cast<uint32_t>(Status::kNoSubscribers)) {
      ++st.nosub;
    } else {
      ++st.unexpected;
    }
    for (uint32_t g = 0; g < kGroups; ++g) st.received[g + 1] += counts[g];
    // G3 offers no losslessness guarantee, but a publish() that returned
    // while G3 was a target has to end in a receive or in one of the group's
    // own counters. Entries whose publisher never returned are not counted:
    // nothing is known about them.
    if ((state & kTargetedG3) != 0 && done &&
        status != static_cast<uint32_t>(Status::kNoSubscribers)) {
      ++st.g3_targeted;
      if (counts[2] != 0) ++st.g3_distinct;
    }
    for (uint32_t p = 0; p < kPrivateSubs; ++p) {
      if (priv & (1u << p)) ++st.private_received[p];
    }
    if (counts[0] + counts[1] + counts[2] + counts[3] + priv != 0 && done &&
        status == static_cast<uint32_t>(Status::kNoSubscribers)) {
      ++st.nosub_received;
    }
    if (done && status == static_cast<uint32_t>(Status::kOk)) {
      if (counts[0] == 0) {
        if (st.lost_g1 < 5) {
          char text[180];
          std::snprintf(text, sizeof(text),
                        "G1 lost confirmed message: key=%#" PRIx64
                        " (pub=%u inc=%u seq=%u) expected>=1 actual=0",
                        key, key_logical_pub(key), key_incarnation(key), key_seq(key));
          bad(text);
        }
        ++st.lost_g1;
      }
      if (counts[1] == 0) {
        if (st.lost_g2 < 5) {
          char text[180];
          std::snprintf(text, sizeof(text),
                        "G2 lost confirmed message: key=%#" PRIx64
                        " (pub=%u inc=%u seq=%u) expected>=1 actual=0",
                        key, key_logical_pub(key), key_incarnation(key), key_seq(key));
          bad(text);
        }
        ++st.lost_g2;
      }
    }
    st.dups += (counts[0] > 1 ? counts[0] - 1 : 0) + (counts[1] > 1 ? counts[1] - 1 : 0);
    if (counts[3] > 1) {
      char text[180];
      std::snprintf(text, sizeof(text),
                    "G4 at-most-once duplicate: key=%#" PRIx64
                    " (pub=%u inc=%u seq=%u) expected<=1 actual=%u",
                    key, key_logical_pub(key), key_incarnation(key), key_seq(key), counts[3]);
      bad(text);
    }
  }

  auto with_key = [](const char* what, uint64_t key, uint64_t count) {
    char text[220];
    std::snprintf(text, sizeof(text),
                  "%s: count=%" PRIu64 " first key=%#" PRIx64 " (pub=%u inc=%u seq=%u)", what,
                  count, key, key_logical_pub(key), key_incarnation(key), key_seq(key));
    return std::string(text);
  };
  if (st.attempted == 0) bad("the epoch published nothing, so it verified nothing");
  if (ledger_->err_checksum.load() != 0) bad("a received message failed its checksum");
  if (ledger_->err_changed.load() != 0) bad("a message changed while its loan was held");
  if (ledger_->err_not_attempted.load() != 0)
    bad(with_key("a message was received that was never attempted",
                 ledger_->first_not_attempted_key.load(), ledger_->err_not_attempted.load()));
  if (ledger_->err_dup.load() != 0) {
    bad(with_key("a private subscriber received a message twice",
                 ledger_->first_private_dup_key.load(), ledger_->err_dup.load()));
  }
  if (ledger_->err_loan.load() != 0) {
    bad(std::string("loan() failed although the pool cannot be exhausted: ") +
        shm_pubsub::to_string(static_cast<Status>(ledger_->first_bad_loan.load())));
  }
  {
    std::vector<VerifyFailure> vfs;
    if (!verify_key_uniqueness(ledger_, vfs)) {
      for (const VerifyFailure& vf : vfs) bad(vf.message);
    }
    vfs.clear();
    if (!verify_maintenance_health(ledger_, vfs)) {
      for (const VerifyFailure& vf : vfs) bad(vf.message);
    }
  }
  if (ledger_->err_table.load() != 0) bad("the ledger table overflowed");
  if (ledger_->err_status.load() != 0) {
    bad(std::string("publish() returned an unexpected status: ") +
        shm_pubsub::to_string(static_cast<Status>(ledger_->first_bad_status.load())));
  }
  if (ledger_->err_take.load() != 0) {
    bad(std::string("take() returned an unexpected status: ") +
        shm_pubsub::to_string(static_cast<Status>(ledger_->first_bad_take.load())));
  }
  if (st.unexpected != 0) bad("publish() returned an unexpected status");
  if (st.nosub_received != 0) bad("a kNoSubscribers message was received");
  if (st.lost_g1 != 0) bad("G1 lost a confirmed message");
  if (st.lost_g2 != 0) bad("G2 lost a confirmed message");
  if (kind != kEpochAllDead && st.nosub != 0) {
    bad("publish() returned kNoSubscribers although G1 and G2 have a resident member");
  }
  // G4 (at-most-once) and the private subscribers only promise that a
  // sequence is received at most once; that is checked per entry above and
  // through err_dup. G3 (non-durable at-least-once) promises nothing about
  // loss, but it keeps its own books: every message that reached its queue
  // and was not received is counted in dropped_newest, dropped_oldest or
  // discarded. So for the attempts that targeted G3 and whose publish()
  // returned:
  //   distinct receives + delta(dropped_newest + dropped_oldest + discarded)
  //     >= attempts - messages that were never offered to anyone
  // A message is not offered when the incarnation the publisher sampled ends
  // before it is queued (the publisher withdraws it or gives up its block
  // wait), which only happens when the last member of G3 leaves. Each
  // publisher has at most one publish in flight, so at most kMaxPublishers
  // attempts per ended incarnation are affected. A G3 member that dies
  // between take() returning and the ledger increment accounts for one
  // attempt without a receive; its message is redelivered or discarded.
  const auto snap = topic_->snapshot();
  auto delta_dropped = [&](uint32_t g) {
    const auto& info = snap.groups[g - 1];
    return info.dropped_newest - dropped_start_[g] + info.dropped_oldest -
           dropped_oldest_start_[g] + info.discarded - discarded_start_[g];
  };
  if (kind != kEpochNormal) {
    // Deaths of G3 members during this epoch, one uncounted take each.
    const uint64_t g3_consumer_deaths = ledger_->group_deaths[3].load();
    const uint64_t g3_emptied =
        epoch_end_[3] > epoch_start_[3] ? epoch_end_[3] - epoch_start_[3] : 0;
    const uint64_t g3_dropped = delta_dropped(3);
    const uint64_t g3_accounted = st.g3_distinct + g3_dropped;
    const uint64_t g3_slack = g3_consumer_deaths + static_cast<uint64_t>(n_pub_) * g3_emptied;
    if (g3_accounted + g3_slack < st.g3_targeted) {
      char text[240];
      std::snprintf(text, sizeof(text),
                    "G3 accounted for %" PRIu64 " of %" PRIu64
                    " targeted attempts (received=%" PRIu64 " dropped_newest=%" PRIu64
                    " dropped_oldest=%" PRIu64 " discarded=%" PRIu64 " consumer deaths=%" PRIu64
                    " emptied=%" PRIu64 ")",
                    g3_accounted, st.g3_targeted, st.g3_distinct,
                    snap.groups[2].dropped_newest - dropped_start_[3],
                    snap.groups[2].dropped_oldest - dropped_oldest_start_[3],
                    snap.groups[2].discarded - discarded_start_[3], g3_consumer_deaths, g3_emptied);
      bad(text);
    }
  }
  if (kind == kEpochNormal) {
    if (st.dups != 0) {
      bad("duplicates in a no-fault epoch");
      print_duplicates();
    }
    if (st.attempted == 0 || st.confirmed * 2 < st.attempted) {
      bad("confirmed / attempted is below 50% in a no-fault epoch");
    }
    // Without a death every attempt is enqueued exactly once per queue, so
    // receives plus the queue's own drop counter is the attempt count.
    for (uint32_t g = 1; g <= kGroups; ++g) {
      const uint64_t dropped = snap.groups[g - 1].dropped_newest - dropped_start_[g];
      if (st.received[g] + dropped != st.attempted) {
        char text[160];
        std::snprintf(text, sizeof(text),
                      "no-fault accounting for G%u: received=%" PRIu64 " dropped=%" PRIu64
                      " attempted=%" PRIu64,
                      g, st.received[g], dropped, st.attempted);
        bad(text);
      }
    }
    for (uint32_t p = 0; p < kPrivateSubs; ++p) {
      // A kDropOldest publisher that lost the race for the freed cell twice
      // gives up and the message is counted as dropped_newest.
      // Every endpoint constructor zeroes its slot's counters and each slot
      // has exactly one owner per epoch, so these are the epoch's drops.
      const auto& info = snap.slots[slot_of(n_pub_ + 14 + p)];
      const uint64_t dropped = info.dropped_oldest + info.dropped_newest;
      if (st.private_received[p] + dropped != st.attempted) {
        char text[160];
        std::snprintf(text, sizeof(text),
                      "no-fault accounting for private %u: received=%" PRIu64 " dropped=%" PRIu64
                      " attempted=%" PRIu64,
                      p, st.private_received[p], dropped, st.attempted);
        bad(text);
      }
    }
  } else if (st.dups > epoch_bound_) {
    char text[160];
    std::snprintf(text, sizeof(text), "duplicates %" PRIu64 " exceed the crash bound %" PRIu64,
                  st.dups, epoch_bound_);
    bad(text);
    print_duplicates();
  }
  if (kind == kEpochAllDead && all_dead_ran_) {
    // The queue was full, so every hold of a dead member had to be parked
    // and then flushed onto the queue again; the messages that were already
    // queued need no redelivery and are covered by the no-loss assertion.
    const auto groups = topic_->snapshot();
    for (uint32_t g = 1; g <= 2; ++g) {
      if (ledger_->group_deaths[g].load() < 4) bad("not every member of the group died");
      all_dead_snap_.redelivered_after[g] = groups.groups[g - 1].redelivered;
    }
    std::vector<VerifyFailure> vfs;
    if (!verify_all_dead_recovery(ledger_, all_dead_snap_, vfs)) {
      for (const VerifyFailure& vf : vfs) bad(vf.message);
    }
    for (uint32_t g = 1; g <= 2; ++g) {
      std::printf(
          "[%s] all-dead G%u: held=%zu unreceived_confirmed=%zu backlog=%" PRIu64
          " redelivered=+%" PRIu64 " failed checks (both groups)=%zu\n",
          cfg_name_, g, all_dead_snap_.held_keys[g].size(),
          all_dead_snap_.unreceived_confirmed[g].size(), all_dead_snap_.backlog[g],
          all_dead_snap_.redelivered_after[g] - all_dead_snap_.redelivered_before_restart[g],
          vfs.size());
    }
  }
  return ok;
}

template <class Config>
void Run<Config>::print_duplicates() {
  uint32_t shown = 0;
  for (uint32_t i = 0; i < kTableSize && shown < 20; ++i) {
    const Entry& e = ledger_->table[i];
    const uint64_t key = e.key.load();
    if (key == 0) continue;
    for (uint32_t g = 1; g <= 2; ++g) {
      const uint32_t n = e.group_count[g - 1].load();
      if (n <= 1) continue;
      std::fprintf(stderr,
                   "G%u duplicate: key=%#" PRIx64
                   " (pub=%u inc=%u seq=%u slot=%u) expected=1 "
                   "actual=%u\n",
                   g, key, key_logical_pub(key), key_incarnation(key), key_seq(key),
                   e.phys_slot.load(), n);
      ++shown;
    }
  }
}

template <class Config>
void Run<Config>::dump_state() {
  if (!topic_ || !raw_) {
    std::fprintf(stderr, "no region to dump: the topic could not be opened\n");
    return;
  }
  guarded("dump of the pending rows", [&] { dump_rows(); });
  guarded("dump of the group queues", [&] { dump_groups(); });
  guarded("dump of the slots", [&] { dump_slots(); });
  guarded("dump of the blocks", [&] { dump_blocks(); });
  guarded("dump of the children", [&] { dump_children(); });
}

template <class Config>
void Run<Config>::dump_rows() {
  std::fprintf(stderr, "---- pending rows ----\n");
  for (uint32_t k = 0; k < Raw::rows(); ++k) {
    const uint64_t s = raw_->row_state(k);
    const uint32_t phase = shm_pubsub::detail::pending_phase(s);
    if (phase == shm_pubsub::detail::kPendingEmpty) continue;
    std::fprintf(stderr, "row %u: group=%u phase=%u owner=%u gen=%" PRIu64 " cell=%#x\n", k,
                 shm_pubsub::detail::pending_group(s), phase, shm_pubsub::detail::pending_owner(s),
                 shm_pubsub::detail::pending_gen(s), raw_->row_cell(k));
  }
}

template <class Config>
void Run<Config>::dump_groups() {
  std::fprintf(stderr, "---- group queues ----\n");
  for (uint32_t g = 1; g <= kGroups; ++g) {
    const auto& rec = raw_->region().groups[g];
    std::fprintf(stderr,
                 "G%u: depth=%" PRIu64 " enqueue=%" PRIu64 " dequeue=%" PRIu64 " members=%#" PRIx64
                 " epoch=%" PRIu64 " dropped_newest=%" PRIu64 " dropped_oldest=%" PRIu64
                 " redelivered=%" PRIu64 " discarded=%" PRIu64 "\n",
                 g, raw_->group_size(g), raw_->enqueue_pos(g), raw_->dequeue_pos(g),
                 shm_pubsub::detail::group_members(rec.membership.load(), Config::kMaxSubscribers),
                 rec.epoch.load(), rec.dropped_newest.load(), rec.dropped_oldest.load(),
                 rec.redelivered.load(), rec.discarded.load());
  }
}

template <class Config>
void Run<Config>::dump_slots() {
  std::fprintf(stderr, "---- slots ----\n");
  const auto snap = topic_->snapshot();
  for (const auto& s : snap.slots) {
    std::fprintf(stderr,
                 "slot %2u: %s state=%u live=%d pid=%u group=%u depth=%" PRIu64 " held=%u op=%s\n",
                 s.index, s.publisher ? "pub" : "sub", s.state, s.live ? 1 : 0, s.pid, s.group,
                 s.queue_depth, s.held_loans, shm_pubsub::detail::op_name(s.op));
  }
  std::fprintf(stderr, "free=%u/%u repair_pending=%u\n", snap.free_blocks, snap.block_count,
               raw_->region().repair_pending.load());
}

// While children are running, the walk races with them and a loaned block is
// neither referenced nor free; the dump after the cleanup has neither problem,
// but shows what the killed children left behind.
template <class Config>
void Run<Config>::dump_blocks() {
  uint32_t live = 0;
  for (uint32_t i = 0; i < n_children_; ++i) live += alive(static_cast<int>(i)) ? 1 : 0;
  std::fprintf(stderr, "---- blocks and free list (%u children running) ----\n", live);
  const FreeListAudit audit = audit_free_list(raw_->region().free_list, Config::kBlockCount);
  uint32_t duplicates = 0;
  uint32_t absent = 0;
  for (uint32_t n : audit.seen) {
    duplicates += n > 1;
    absent += n == 0;
  }
  std::fprintf(stderr,
               "free list: walk %s, entries=%u/%u duplicate ids=%u out-of-range ids=%u "
               "absent ids=%u\n",
               audit.terminated ? "terminated" : "did NOT terminate", audit.entries,
               uint32_t{Config::kBlockCount}, duplicates, audit.out_of_range, absent);
  if (audit.out_of_range != 0) {
    std::fprintf(stderr, "first out-of-range id: %u\n", audit.first_out_of_range);
  }
  for (uint32_t id = 0; id < Config::kBlockCount; ++id) {
    const uint64_t state = raw_->block_state(id);
    const uint32_t n = audit.seen[id];
    if (state == 0 && n == 1) continue;
    const uint64_t holders = state & shm_pubsub::detail::kHolderMask;
    std::fprintf(stderr,
                 "block %3u: state=%#" PRIx64 " queue_refs=%" PRIu64 " holders=%#" PRIx64
                 " on free list %u time(s)%s\n",
                 id, state, shm_pubsub::detail::queue_refs(state), holders, n,
                 state != 0 && n != 0   ? " REFERENCED AND FREE"
                 : state == 0 && n == 0 ? " (unreferenced and not free)"
                                        : "");
  }
}

template <class Config>
void Run<Config>::dump_children() {
  std::fprintf(stderr, "---- children ----\n");
  for (uint32_t i = 0; i < n_children_; ++i) {
    const ChildCtl* c = ctl(static_cast<int>(i));
    std::fprintf(stderr,
                 "child %2u: role=%u group=%u pid=%d slot=%u mode=%u paused=%u/%u held=%u "
                 "ready=%u deferred=%d protected=%u\n",
                 i, c->role.load(), c->group.load(), c->pid.load(), c->slot.load(), c->mode.load(),
                 c->paused.load(), c->paused_gen.load(), c->held_now.load(), c->ready.load(),
                 deferred_[i] ? 1 : 0, c->protected_member.load());
  }
  std::fprintf(stderr,
               "gen=%u pub_pause=%u maint_pause=%u go=%u armed=%d occ:", ledger_->gen.load(),
               ledger_->pub_pause.load(), ledger_->maint_pause.load(), ledger_->go.load(),
               ledger_->armed_kp.load());
  for (uint32_t g = 1; g <= kGroups; ++g) {
    std::fprintf(stderr, " G%u=%x(+%" PRIu64 ")", g, ledger_->occupancy[g].load(),
                 raw_->enqueue_pos(g) - enq_start_[g]);
  }
  std::fprintf(stderr, "\n");
}

template <class Config>
bool Run<Config>::run(uint64_t start_ms, uint64_t deadline_ms) {
  start_ms_ = start_ms;
  bool ok = false;
  guarded("run_epochs", [&] { ok = run_epochs(deadline_ms); });
  auto failed = [&] { return !ok || !failures_.empty() || guard_failed_; };
  // Dump before the cleanup, while the children's state is still there.
  const bool dumped = failed();
  if (dumped) dump_state();
  kill_all_children();
  if (failed()) {
    if (!dumped) {
      dump_state();
    } else if (raw_) {
      // Again without concurrent children, so that it is not a transient view.
      guarded("dump of the blocks", [&] { dump_blocks(); });
    }
    std::fprintf(stderr, "---- kill sequence (%zu entries) ----\n", kill_log_.size());
    for (const std::string& line : kill_log_) std::fprintf(stderr, "%s\n", line.c_str());
    std::fprintf(stderr, "---- failures (%zu) ----\n", failures_.size());
    for (const std::string& line : failures_) std::fprintf(stderr, "%s\n", line.c_str());
  }
  topic_.reset();
  raw_.reset();
  return !failed();
}

template <class Config>
bool Run<Config>::run_epochs(uint64_t deadline_ms) {
  shm_pubsub::Options o;
  o.name = name_;
  o.unlink_on_destroy = false;
  topic_.reset(new Topic(o));
  raw_.reset(new Raw(name_));
  ledger_->pub_sleep_us.store(700);
  init_children();

  bool ok = true;
  if (cli_.ci) {
    const uint64_t budget = deadline_ms - start_ms_;
    std::deque<int> pending;
    for (int kp : ci_target_points(cli_)) pending.push_back(kp);
    const size_t wanted = pending.size();
    // An epoch started with less than the reserve left could not be counted
    // on to finish before the CTest timeout, so the loop stops here and the
    // missing coverage is reported instead.
    while (can_start_epoch(now_ms(), deadline_ms, kCiEpochReserveMs)) {
      if (pending.empty() && normal_done_ && dead_done_ && cumulative_coverage()) break;
      if (pending.empty() && normal_done_ && dead_done_) {
        // Only the cumulative boundary coverage is missing: more fault
        // epochs are the only way to get it.
        for (int kp : ci_target_points(cli_)) pending.push_back(kp);
      }
      if (!pending.empty()) {
        const int kp = pending.front();
        pending.pop_front();
        const EpochResult r = run_epoch(kEpochFault, kp);
        if (!r.ok) {
          ok = false;
          break;
        }
        if (!r.hit) pending.push_back(kp);
      } else if (!normal_done_) {
        normal_done_ = true;
        if (!run_epoch(kEpochNormal, -1).ok) {
          ok = false;
          break;
        }
      } else {
        dead_done_ = true;
        if (!run_epoch(kEpochAllDead, -1).ok) {
          ok = false;
          break;
        }
      }
    }
    if (!pending.empty() || !normal_done_ || !dead_done_ || !cumulative_coverage()) {
      char text[200];
      std::snprintf(text, sizeof(text),
                    "CI coverage not reached within %" PRIu64
                    " ms (pending kill points=%zu, "
                    "no-fault=%d, all-dead=%d, boundary=%d)",
                    budget, pending.size(), normal_done_ ? 1 : 0, dead_done_ ? 1 : 0,
                    cumulative_coverage() ? 1 : 0);
      fail(text);
      ok = false;
    }
    std::printf("[%s] CI run finished %" PRIu64
                " ms into the CI budget, %zu/%zu target kill points\n",
                cfg_name_, now_ms() - start_ms_, wanted - pending.size(), wanted);
  } else {
    struct Plan {
      EpochKind kind;
      int kp;
    };
    std::deque<Plan> queue;
    queue.push_back({kEpochNormal, -1});
    queue.push_back({kEpochAllDead, -1});
    const std::vector<int> points = local_target_points(cli_);
    for (int kp : points) queue.push_back({kEpochFault, kp});
    while (can_start_epoch(now_ms(), deadline_ms, kMinLocalEpochBudgetMs)) {
      if (queue.empty()) {
        // One pass over every point is not a soak: keep cycling until the
        // time budget is used up.
        for (int kp : points) queue.push_back({kEpochFault, kp});
      }
      const Plan plan = queue.front();
      queue.pop_front();
      const EpochResult r = run_epoch(plan.kind, plan.kp);
      if (!r.ok) {
        ok = false;
        break;
      }
      // A kill point that was not hit within its epoch budget is requeued.
      if (plan.kind == kEpochFault && !r.hit) queue.push_back(plan);
    }
    std::printf("[%s] local run finished in %" PRIu64 " ms, %" PRIu64 " epochs\n", cfg_name_,
                now_ms() - start_ms_, epoch_);
  }
  // Both modes: no success without an epoch, and none with
  // --require-all-kill-points unless this configuration killed at all 24.
  std::string error;
  if (!check_epochs_executed(cli_.ci, epoch_, error)) {
    fail(error);
    ok = false;
  }
  if (cli_.require_all) {
    for (int kp : missing_kill_points(ledger_, cfg_, mandatory_kill_points())) {
      fail(std::string("kill point never hit: ") + kPointNames[kp]);
      ok = false;
    }
  }
  return ok;
}

void print_coverage(const Ledger* l, const bool ran[kConfigs]) {
  std::printf("\ncoverage table: reached/killed\n");
  std::printf("%-30s %-20s %-20s\n", "kill point", "Default8x16", "Wide16x16");
  for (int k = 0; k < kPointCount; ++k) {
    char a[32] = "-";
    char b[32] = "-";
    if (ran[0]) {
      std::snprintf(a, sizeof(a), "%" PRIu64 "/%" PRIu64, l->points[0][k].reached.load(),
                    l->points[0][k].killed.load());
    }
    if (ran[1]) {
      std::snprintf(b, sizeof(b), "%" PRIu64 "/%" PRIu64, l->points[1][k].reached.load(),
                    l->points[1][k].killed.load());
    }
    std::printf("%-30s %-20s %-20s%s\n", kPointNames[k], a, b,
                k == kKillPointCount ? "  (auxiliary)" : "");
  }
  std::printf(
      "\nmaintenance stats (maintainer children and the parent's converge() calls): "
      "recover_calls=%" PRIu64 " recover_busy=%" PRIu64 " collect_full_repair=%" PRIu64
      " full_repair_busy=%" PRIu64 " kCorrupted=%" PRIu64 " unexpected=%" PRIu64 "\n",
      l->maint_recover_calls.load(), l->maint_recover_busy.load(),
      l->maint_collect_full_repair.load(), l->maint_full_repair_busy.load(),
      l->maint_corrupted.load(), l->maint_unexpected_status.load());
  std::fflush(stdout);
}

}  // namespace

int main(int argc, char** argv) {
  Cli cli;
  if (!parse_cli(argc, argv, cli, std::getenv("GITHUB_RUN_NUMBER"))) {
    usage();
    return 2;
  }
  cli.sanitizer = cli.sanitizer || sanitizer_build();
  std::string points_err;
  if (!validate_kill_points(cli, points_err)) {
    std::fprintf(stderr, "ERROR: %s\n", points_err.c_str());
    return 1;
  }
  uint64_t local_budget_ms = 0;
  std::string budget_err;
  if (!validate_local_budget(cli, local_budget_ms, budget_err)) {
    std::fprintf(stderr, "ERROR: %s\n", budget_err.c_str());
    return 1;
  }
  setvbuf(stdout, nullptr, _IONBF, 0);
  std::printf("mpmc_crash_stress_test: mode=%s seed=%" PRIu64 " run_number=%" PRIu64
              " sanitizer=%d\n",
              cli.ci ? "ci" : "local", cli.seed, cli.run_number, cli.sanitizer ? 1 : 0);

  void* mem =
      mmap(nullptr, sizeof(Ledger), PROT_READ | PROT_WRITE, MAP_SHARED | MAP_ANONYMOUS, -1, 0);
  if (mem == MAP_FAILED) {
    std::perror("mmap");
    return 2;
  }
  std::memset(mem, 0, sizeof(Ledger));
  Ledger* ledger = new (mem) Ledger;
  g_ledger = ledger;

  bool ran[kConfigs] = {false, false};
  bool ok = true;
  const std::string base = "/shm_pubsub_mpmc_" + std::to_string(getpid());
  // CI mode: one budget for the whole process, shared by both configurations,
  // so that the run ends by itself, prints the coverage table and the replay
  // line and removes its shm segments before the CTest timeout. Local mode:
  // --seconds is the budget of the process and is split between the
  // configurations, each of which starts at its own start time.
  const uint64_t process_start_ms = now_ms();
  const uint64_t ci_deadline_ms =
      process_start_ms + (cli.sanitizer ? kCiSanitizerBudgetMs : kCiBudgetMs);
  // local_budget_ms was validated above by validate_local_budget().
  if (cli.config != 2) {
    const std::string name = base + "_0";
    shm_pubsub::Topic<>::destroy(name);
    ran[0] = true;
    Run<Default8x16> run(0, name, cli, ledger);
    const uint64_t start_ms = cli.ci ? process_start_ms : now_ms();
    ok = run.run(start_ms, cli.ci ? ci_deadline_ms : start_ms + local_budget_ms) && ok;
    shm_pubsub::Topic<>::destroy(name);
  }
  if (cli.config != 1) {
    const std::string name = base + "_1";
    shm_pubsub::Topic<>::destroy(name);
    ran[1] = true;
    Run<Wide16x16> run(1, name, cli, ledger);
    const uint64_t start_ms = cli.ci ? process_start_ms : now_ms();
    ok = run.run(start_ms, cli.ci ? ci_deadline_ms : start_ms + local_budget_ms) && ok;
    shm_pubsub::Topic<>::destroy(name);
  }

  print_coverage(ledger, ran);
  if (!ok) {
    const std::string replay = format_replay_command(cli);
    std::fprintf(stderr, "\nFAILED. Replay: %s\n%s\nseed=%" PRIu64 "\n", replay.c_str(),
                 replay_nondeterminism_note(), cli.seed);
  }
  ledger->~Ledger();
  munmap(mem, sizeof(Ledger));
  g_ledger = nullptr;
  return ok ? 0 : 1;
}
