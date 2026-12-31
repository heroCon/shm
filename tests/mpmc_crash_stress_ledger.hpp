#ifndef SHM_PUBSUB_TESTS_MPMC_CRASH_STRESS_LEDGER_HPP
#define SHM_PUBSUB_TESTS_MPMC_CRASH_STRESS_LEDGER_HPP

#include <algorithm>
#include <atomic>
#include <cerrno>
#include <chrono>
#include <cinttypes>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <exception>
#include <string>
#include <thread>
#include <utility>
#include <vector>

#include "shm_pubsub/shm_pubsub.hpp"

namespace mpmc_stress {

constexpr uint32_t kGroups = 4;
constexpr uint32_t kSubscribers = 16;
constexpr uint32_t kPrivateSubs = 2;
constexpr uint32_t kMaintainers = 2;
constexpr uint32_t kMaxChildren = 40;
constexpr uint32_t kConfigs = 2;
constexpr uint32_t kMaxHeldLoans = 4;
// Loans every subscriber takes, and keeps, in kModeHold.
constexpr uint32_t kHoldLoans = 2;
static_assert(kHoldLoans <= kMaxHeldLoans, "held_keys must have room for every held loan");

constexpr uint64_t kCiBudgetMs = 45000;
constexpr uint64_t kCiSanitizerBudgetMs = 120000;
constexpr uint64_t kCiEpochReserveMs = 5000;
constexpr uint64_t kMinLocalEpochBudgetMs = 600;

enum KillPoint : int {
  // flush
  kFlushBeforeTempRef = 0,
  kFlushAfterMatch,
  kFlushAfterTicket,
  kFlushAfterCommit,
  kFlushBeforeFullRollback,
  kFlushAfterEnqueue,
  kFlushAfterCellClear,
  // park
  kParkAfterClaim,
  kParkAfterPublish,
  kParkAfterAccount,
  kParkAfterArm,
  // recovery
  kRepairAfterSnapshot,
  kRepairAfterRearm,
  kRepairBeforeTombstone,
  kRepairAfterTombstone,
  kRepairBeforePush,
  kReclaimAfterResolve,
  kReclaimBeforeFree,
  kRecountBeforeCas,
  // data path
  kQueueAfterReserve,
  kPublishAfterEnqueue,
  kTakeAfterClaim,
  kTakeAfterConvert,
  kReleaseBeforePush,
  kKillPointCount,
  // Auxiliary setup kill for recount.before_cas.
  kAuxPublishAfterRef = kKillPointCount,
  kPointCount
};

static_assert(kKillPointCount == 24, "24 mandatory kill points");

inline const char* const* point_names() {
  static const char* const kNames[kPointCount] = {
      "pending.before_temp_ref",
      "pending.after_match",
      "pending.after_ticket",
      "pending.after_commit",
      "pending.before_full_rollback",
      "pending.after_enqueue",
      "pending.after_cell_clear",
      "pending.after_claim",
      "pending.after_publish",
      "pending.after_account",
      "pending.after_arm",
      "repair.after_snapshot",
      "repair.after_rearm",
      "repair.before_tombstone",
      "repair.after_tombstone",
      "repair.before_push",
      "reclaim.after_resolve",
      "reclaim.before_free",
      "recount.before_cas",
      "queue.after_reserve",
      "publish.after_enqueue",
      "take.after_claim",
      "take.after_convert",
      "release.before_push",
      "publish.after_ref",
  };
  return kNames;
}

inline const char* point_name(int kp) {
  if (kp < 0 || kp >= kPointCount) return "none";
  return point_names()[kp];
}

// ---------------------------------------------------------------------------
// Shared ledger
// ---------------------------------------------------------------------------

constexpr uint32_t kTableBits = 18;
constexpr uint32_t kTableSize = 1u << kTableBits;
constexpr uint32_t kDone = 4;         // publish() returned; the status is in bits 8..15
constexpr uint32_t kConfirmed = 2;    // publish() returned kOk
constexpr uint32_t kAttempted = 1;    // recorded before publish()
constexpr uint32_t kTargetedG3 = 32;  // G3 had members when publish() was called

struct Entry {
  std::atomic<uint64_t> key;  // incarnation:24 | logical_pub:8 | seq:32; 0 is empty
  std::atomic<uint32_t> state;
  std::atomic<uint32_t> group_count[kGroups];
  // Post-restart delivery counts for durable groups G1 (index 0) and G2 (index 1)
  // in the all-group-members-dead epoch.
  std::atomic<uint32_t> post_restart_count[2];
  std::atomic<uint32_t> priv;       // one bit per private subscriber
  std::atomic<uint32_t> phys_slot;  // physical endpoint slot for diagnostics only
};
static_assert(sizeof(Entry) == 48, "ledger entry layout");

struct alignas(64) PointCounters {
  std::atomic<uint64_t> reached;
  std::atomic<uint64_t> killed;
};

enum Role : uint32_t { kRolePublisher = 0, kRoleSubscriber = 1, kRoleMaintainer = 2 };
enum Phase : uint32_t { kPhaseRun = 0, kPhaseExit = 1 };
enum SubMode : uint32_t { kModeNormal = 0, kModeHold = 1, kModePause = 2 };
enum DeathCause : uint32_t { kDeathNone = 0, kDeathParent = 1, kDeathHook = 2 };
enum MaintOp : uint32_t {
  kMaintOpNone = 0,
  kMaintOpRecover = 1,
  kMaintOpCollectFullRepair = 2,
};

inline const char* maint_op_name(uint32_t op) {
  switch (op) {
    case kMaintOpRecover:
      return "recover";
    case kMaintOpCollectFullRepair:
      return "collect_garbage.full_repair";
    default:
      return "none";
  }
}

// `recorded` is 0 (empty), 1 (claimed, fields being written) or 2 (complete).
// A maintainer killed between the two leaves 1: the counters still fail the
// run, and the verifier says that the fields cannot be trusted.
struct MaintAnomaly {
  std::atomic<uint32_t> recorded;
  uint32_t config;
  uint32_t epoch;
  int32_t child_idx;
  int32_t pid;
  uint32_t op;
  uint32_t status;
  int32_t target_kp;
  uint32_t slots_reclaimed;
  uint32_t orphans_freed;
  uint32_t states_repaired;
  uint32_t holes_filled;
  uint32_t cells_released;
  uint32_t pins_cleared;
  uint32_t members_cleared;
  uint32_t blocks_recounted;
  uint32_t inconsistencies;
};

struct alignas(64) ChildCtl {
  std::atomic<int32_t> pid;
  std::atomic<uint32_t> incarnation;
  std::atomic<uint32_t> role;
  std::atomic<uint32_t> group;
  std::atomic<uint32_t> protected_member;
  std::atomic<uint32_t> mode;
  std::atomic<uint32_t> mode_ack;
  std::atomic<uint32_t> mode_ack_gen;
  std::atomic<uint32_t> paused;
  std::atomic<uint32_t> paused_gen;
  std::atomic<uint32_t> private_index;
  std::atomic<uint32_t> slot;  // physical endpoint slot for diagnostics
  std::atomic<uint32_t> ready;
  std::atomic<uint32_t> held_now;  // loans the child holds right now
  std::atomic<uint64_t> held_keys[kMaxHeldLoans];
  std::atomic<uint32_t> death_cause;
};

struct Ledger {
  PointCounters points[kConfigs][kPointCount];
  std::atomic<int32_t> armed_kp;
  std::atomic<int32_t> armed_remaining;
  std::atomic<int32_t> current_target_kp;
  std::atomic<uint32_t> phase;
  std::atomic<uint32_t> pub_pause;
  std::atomic<uint32_t> maint_pause;
  std::atomic<uint32_t> pub_sleep_us;
  std::atomic<uint32_t> table_in_use;
  // Bumped by the parent on every pause-state or mode change; a child records
  // the generation it saw so a stale write never satisfies a wait.
  std::atomic<uint32_t> gen;
  std::atomic<uint32_t> go;  // publishers start only once every subscriber joined
  std::atomic<uint32_t> epoch;
  // Set to 1 by the parent after all G1/G2 members are dead and their slots
  // reclaimed, right before restarting them in scenario_all_dead().
  std::atomic<uint32_t> all_dead_post_restart;
  // Boundary coverage: bit 0 = empty, 1 = one, 2 = cap - 1, 3 = cap.
  std::atomic<uint32_t> occupancy[kGroups + 1];
  // One per group: deaths of members during this epoch.
  std::atomic<uint64_t> group_deaths[kGroups + 1];
  std::atomic<uint64_t> err_checksum;
  std::atomic<uint64_t> err_changed;
  std::atomic<uint64_t> err_not_attempted;
  std::atomic<uint64_t> err_dup;
  std::atomic<uint64_t> err_dup_key;
  std::atomic<uint64_t> err_key_overflow;
  std::atomic<uint64_t> first_dup_key;
  std::atomic<uint64_t> first_not_attempted_key;
  std::atomic<uint64_t> first_private_dup_key;
  std::atomic<uint64_t> err_loan;
  std::atomic<uint32_t> first_bad_loan;
  std::atomic<uint64_t> err_status;
  std::atomic<uint64_t> err_take;
  std::atomic<uint64_t> err_table;
  std::atomic<uint32_t> first_bad_status;
  std::atomic<uint32_t> first_bad_take;
  // Maintenance status counters (persisted in shared memory across maintainer restarts).
  std::atomic<uint64_t> maint_recover_calls;
  std::atomic<uint64_t> maint_recover_busy;
  std::atomic<uint64_t> maint_collect_full_repair;
  std::atomic<uint64_t> maint_full_repair_busy;
  std::atomic<uint64_t> maint_corrupted;
  std::atomic<uint64_t> maint_unexpected_status;
  MaintAnomaly first_maint_anomaly;
  std::atomic<uint32_t> child_error_set;
  char child_error[256];
  ChildCtl children[kMaxChildren];
  Entry table[kTableSize];
};

// ---------------------------------------------------------------------------
// Key encoding & hash table
// ---------------------------------------------------------------------------

inline uint64_t mix64(uint64_t x) {
  x += 0x9e3779b97f4a7c15ULL;
  x = (x ^ (x >> 30)) * 0xbf58476d1ce4e5b9ULL;
  x = (x ^ (x >> 27)) * 0x94d049bb133111ebULL;
  return x ^ (x >> 31);
}

// Encodes (logical_pub, incarnation, seq) into a non-zero 64-bit key.
// Bit layout: [63:40] incarnation (1..0xffffff), [39:32] logical_pub (0..0xff),
// [31:0] seq (0..0xffffffff). Returns false on overflow or zero sentinel.
inline bool encode_key(uint32_t logical_pub, uint32_t incarnation, uint64_t seq,
                       uint64_t& out_key) {
  if (logical_pub > 0xffu || incarnation == 0 || incarnation > 0xffffffu || seq > 0xffffffffULL) {
    out_key = 0;
    return false;
  }
  const uint64_t k =
      (static_cast<uint64_t>(incarnation) << 40) | (static_cast<uint64_t>(logical_pub) << 32) | seq;
  if (k == 0) {
    out_key = 0;
    return false;
  }
  out_key = k;
  return true;
}

inline uint32_t key_logical_pub(uint64_t key) { return static_cast<uint32_t>((key >> 32) & 0xffu); }

inline uint32_t key_incarnation(uint64_t key) {
  return static_cast<uint32_t>((key >> 40) & 0xffffffu);
}

inline uint32_t key_seq(uint64_t key) { return static_cast<uint32_t>(key & 0xffffffffu); }

inline Entry* table_find(Ledger* l, uint64_t key) {
  if (key == 0) return nullptr;
  uint32_t slot = static_cast<uint32_t>(mix64(key)) & (kTableSize - 1);
  for (uint32_t probe = 0; probe < kTableSize; ++probe) {
    Entry* e = &l->table[slot];
    const uint64_t k = e->key.load(std::memory_order_acquire);
    if (k == key) return e;
    if (k == 0) return nullptr;
    slot = (slot + 1) & (kTableSize - 1);
  }
  return nullptr;
}

inline const Entry* table_find(const Ledger* l, uint64_t key) {
  if (key == 0) return nullptr;
  uint32_t slot = static_cast<uint32_t>(mix64(key)) & (kTableSize - 1);
  for (uint32_t probe = 0; probe < kTableSize; ++probe) {
    const Entry* e = &l->table[slot];
    const uint64_t k = e->key.load(std::memory_order_acquire);
    if (k == key) return e;
    if (k == 0) return nullptr;
    slot = (slot + 1) & (kTableSize - 1);
  }
  return nullptr;
}

// Inserts a unique key. Hash collisions probe linearly; duplicate keys record
// err_dup_key and return nullptr so distinct publish attempts never merge.
inline Entry* table_insert(Ledger* l, uint64_t key) {
  if (key == 0) {
    l->err_key_overflow.fetch_add(1, std::memory_order_relaxed);
    return nullptr;
  }
  uint32_t slot = static_cast<uint32_t>(mix64(key)) & (kTableSize - 1);
  for (uint32_t probe = 0; probe < kTableSize; ++probe) {
    Entry* e = &l->table[slot];
    uint64_t k = e->key.load(std::memory_order_acquire);
    if (k == key) {
      l->err_dup_key.fetch_add(1, std::memory_order_relaxed);
      uint64_t zero = 0;
      l->first_dup_key.compare_exchange_strong(zero, key, std::memory_order_relaxed);
      return nullptr;
    }
    if (k == 0) {
      if (e->key.compare_exchange_strong(k, key, std::memory_order_acq_rel,
                                         std::memory_order_acquire)) {
        l->table_in_use.fetch_add(1, std::memory_order_relaxed);
        return e;
      }
      if (k == key) {
        l->err_dup_key.fetch_add(1, std::memory_order_relaxed);
        uint64_t zero = 0;
        l->first_dup_key.compare_exchange_strong(zero, key, std::memory_order_relaxed);
        return nullptr;
      }
    }
    slot = (slot + 1) & (kTableSize - 1);
  }
  l->err_table.fetch_add(1, std::memory_order_relaxed);
  return nullptr;
}

// One publish attempt under a fresh ledger key; every publish of the stress test
// goes through here. An attempt the ledger did not accept (duplicate key or
// table error, already recorded by table_insert()) is never published: its loan
// is released, because consumers would find the original entry of that key and
// add the second message to its counts. pre_publish(entry) runs between the
// insertion and publish(). Returns whether publish() was called.
template <class Publisher, class Loan, class PrePublish>
inline bool publish_attempt(Ledger* l, uint64_t key, uint32_t phys_slot, Publisher& pub, Loan& loan,
                            PrePublish pre_publish) {
  using shm_pubsub::Status;
  Entry* e = table_insert(l, key);
  if (e == nullptr) {
    loan.reset();
    return false;
  }
  e->phys_slot.store(phys_slot, std::memory_order_relaxed);
  e->state.fetch_or(kAttempted, std::memory_order_release);
  pre_publish(*e);
  const shm_pubsub::PublishResult r = pub.publish(std::move(loan));
  uint32_t bits = kDone | (static_cast<uint32_t>(r.status) << 8);
  if (r.status == Status::kOk) bits |= kConfirmed;
  e->state.fetch_or(bits, std::memory_order_release);
  const bool known = r.status == Status::kOk || r.status == Status::kPartial ||
                     r.status == Status::kQueueFull || r.status == Status::kTimedOut ||
                     r.status == Status::kNoSubscribers;
  if (!known) {
    l->err_status.fetch_add(1, std::memory_order_relaxed);
    if (l->first_bad_status.load(std::memory_order_relaxed) == 0) {
      l->first_bad_status.store(static_cast<uint32_t>(r.status));
    }
  }
  return true;
}

// ---------------------------------------------------------------------------
// Maintenance status recording
// ---------------------------------------------------------------------------

inline void record_maint_anomaly(Ledger* l, uint32_t op, shm_pubsub::Status status,
                                 const shm_pubsub::RecoveryReport& report, uint32_t cfg,
                                 uint32_t epoch, int32_t child_idx, int32_t pid,
                                 int32_t target_kp) {
  uint32_t empty = 0;
  if (l->first_maint_anomaly.recorded.compare_exchange_strong(empty, 1,
                                                              std::memory_order_acq_rel)) {
    l->first_maint_anomaly.config = cfg;
    l->first_maint_anomaly.epoch = epoch;
    l->first_maint_anomaly.child_idx = child_idx;
    l->first_maint_anomaly.pid = pid;
    l->first_maint_anomaly.op = op;
    l->first_maint_anomaly.status = static_cast<uint32_t>(status);
    l->first_maint_anomaly.target_kp = target_kp;
    l->first_maint_anomaly.slots_reclaimed = report.slots_reclaimed;
    l->first_maint_anomaly.orphans_freed = report.orphans_freed;
    l->first_maint_anomaly.states_repaired = report.states_repaired;
    l->first_maint_anomaly.holes_filled = report.holes_filled;
    l->first_maint_anomaly.cells_released = report.cells_released;
    l->first_maint_anomaly.pins_cleared = report.pins_cleared;
    l->first_maint_anomaly.members_cleared = report.members_cleared;
    l->first_maint_anomaly.blocks_recounted = report.blocks_recounted;
    l->first_maint_anomaly.inconsistencies = report.inconsistencies;
    l->first_maint_anomaly.recorded.store(2, std::memory_order_release);
  }
}

inline void record_recover_result(Ledger* l, shm_pubsub::Status status,
                                  const shm_pubsub::RecoveryReport& report, uint32_t cfg,
                                  uint32_t epoch, int32_t child_idx, int32_t pid,
                                  int32_t target_kp) {
  l->maint_recover_calls.fetch_add(1, std::memory_order_relaxed);
  if (status == shm_pubsub::Status::kOk) return;
  if (status == shm_pubsub::Status::kBusy) {
    l->maint_recover_busy.fetch_add(1, std::memory_order_relaxed);
    return;
  }
  if (status == shm_pubsub::Status::kCorrupted) {
    l->maint_corrupted.fetch_add(1, std::memory_order_relaxed);
  } else {
    l->maint_unexpected_status.fetch_add(1, std::memory_order_relaxed);
  }
  record_maint_anomaly(l, kMaintOpRecover, status, report, cfg, epoch, child_idx, pid, target_kp);
}

inline void record_collect_result(Ledger* l, const shm_pubsub::RecoveryReport& report, uint32_t cfg,
                                  uint32_t epoch, int32_t child_idx, int32_t pid,
                                  int32_t target_kp) {
  if (!report.full_repair) return;
  l->maint_collect_full_repair.fetch_add(1, std::memory_order_relaxed);
  const shm_pubsub::Status status = report.full_repair_status;
  if (status == shm_pubsub::Status::kOk) return;
  if (status == shm_pubsub::Status::kBusy) {
    l->maint_full_repair_busy.fetch_add(1, std::memory_order_relaxed);
    return;
  }
  if (status == shm_pubsub::Status::kCorrupted) {
    l->maint_corrupted.fetch_add(1, std::memory_order_relaxed);
  } else {
    l->maint_unexpected_status.fetch_add(1, std::memory_order_relaxed);
  }
  record_maint_anomaly(l, kMaintOpCollectFullRepair, status, report, cfg, epoch, child_idx, pid,
                       target_kp);
}

// ---------------------------------------------------------------------------
// Pure verifier helpers (shared by live stress test and unit/negative tests)
// ---------------------------------------------------------------------------

struct VerifyFailure {
  std::string message;
  uint64_t key = 0;
  uint32_t group = 0;
  uint32_t expected = 0;
  uint32_t actual = 0;
};

struct AllDeadSnapshot {
  std::vector<uint64_t> held_keys[3];             // indices 1..2 for G1, G2
  std::vector<uint64_t> unreceived_confirmed[3];  // indices 1..2
  uint64_t held_backlog[3] = {0, 0, 0};
  uint64_t backlog[3] = {0, 0, 0};
  uint64_t redelivered_before_restart[3] = {0, 0, 0};
  uint64_t redelivered_after[3] = {0, 0, 0};
};

inline bool verify_all_dead_recovery(const Ledger* l, const AllDeadSnapshot& snap,
                                     std::vector<VerifyFailure>& failures) {
  bool ok = true;
  for (uint32_t g = 1; g <= 2; ++g) {
    if (snap.backlog[g] == 0) {
      VerifyFailure vf;
      char buf[160];
      std::snprintf(buf, sizeof(buf), "G%u all-dead snapshot had zero backlog", g);
      vf.message = buf;
      vf.group = g;
      vf.expected = 1;
      vf.actual = 0;
      failures.push_back(vf);
      ok = false;
    }
    // Every held loan must have a distinct recorded key: a loan without one (or
    // two loans of the same message, impossible before the kill) could not be
    // checked individually below.
    if (snap.held_keys[g].size() != snap.held_backlog[g]) {
      VerifyFailure vf;
      char buf[160];
      std::snprintf(buf, sizeof(buf),
                    "G%u reported %" PRIu64 " held loans before kill but recorded %zu held keys", g,
                    snap.held_backlog[g], snap.held_keys[g].size());
      vf.message = buf;
      vf.group = g;
      vf.expected = static_cast<uint32_t>(snap.held_backlog[g]);
      vf.actual = static_cast<uint32_t>(snap.held_keys[g].size());
      failures.push_back(vf);
      ok = false;
    }
    for (size_t i = 0; i < snap.held_keys[g].size(); ++i) {
      const uint64_t key = snap.held_keys[g][i];
      const Entry* e = table_find(l, key);
      const uint32_t post = e != nullptr ? e->post_restart_count[g - 1].load() : 0;
      if (post < 1) {
        VerifyFailure vf;
        char buf[220];
        std::snprintf(buf, sizeof(buf),
                      "G%u all-dead held message not redelivered after restart: key=%#" PRIx64
                      " (pub=%u inc=%u seq=%u) expected_post>=1 actual_post=%u",
                      g, key, key_logical_pub(key), key_incarnation(key), key_seq(key), post);
        vf.message = buf;
        vf.key = key;
        vf.group = g;
        vf.expected = 1;
        vf.actual = post;
        failures.push_back(vf);
        ok = false;
      }
    }
    for (size_t i = 0; i < snap.unreceived_confirmed[g].size(); ++i) {
      const uint64_t key = snap.unreceived_confirmed[g][i];
      const Entry* e = table_find(l, key);
      const uint32_t post = e != nullptr ? e->post_restart_count[g - 1].load() : 0;
      const uint32_t total = e != nullptr ? e->group_count[g - 1].load() : 0;
      if (post < 1 || total < 1) {
        VerifyFailure vf;
        char buf[240];
        std::snprintf(buf, sizeof(buf),
                      "G%u all-dead pre-kill unreceived confirmed message missing after restart: "
                      "key=%#" PRIx64
                      " (pub=%u inc=%u seq=%u) expected_post>=1 actual_post=%u "
                      "total=%u",
                      g, key, key_logical_pub(key), key_incarnation(key), key_seq(key), post,
                      total);
        vf.message = buf;
        vf.key = key;
        vf.group = g;
        vf.expected = 1;
        vf.actual = post;
        failures.push_back(vf);
        ok = false;
      }
    }
    // Auxiliary check: redelivered counter should also reflect held backlog.
    const uint64_t delta_redeliv =
        snap.redelivered_after[g] >= snap.redelivered_before_restart[g]
            ? snap.redelivered_after[g] - snap.redelivered_before_restart[g]
            : 0;
    if (delta_redeliv < snap.held_backlog[g]) {
      VerifyFailure vf;
      char buf[200];
      std::snprintf(buf, sizeof(buf),
                    "G%u redelivered counter increased by %" PRIu64 " < %" PRIu64
                    " held loans left by dead members",
                    g, delta_redeliv, snap.held_backlog[g]);
      vf.message = buf;
      vf.group = g;
      vf.expected = static_cast<uint32_t>(snap.held_backlog[g]);
      vf.actual = static_cast<uint32_t>(delta_redeliv);
      failures.push_back(vf);
      ok = false;
    }
  }
  return ok;
}

inline bool verify_maintenance_health(const Ledger* l, std::vector<VerifyFailure>& failures) {
  const uint64_t corrupted = l->maint_corrupted.load();
  const uint64_t unexpected = l->maint_unexpected_status.load();
  if (corrupted == 0 && unexpected == 0) return true;
  VerifyFailure vf;
  const MaintAnomaly& a = l->first_maint_anomaly;
  char buf[480];
  std::snprintf(
      buf, sizeof(buf),
      "maintenance anomaly detected: kCorrupted=%" PRIu64 " unexpected=%" PRIu64
      " (first: cfg=%u epoch=%u child=%d pid=%d op=%s status=%s kp=%s "
      "slots=%u orphans=%u states=%u holes=%u cells=%u pins=%u members=%u recount=%u incon=%u)",
      corrupted, unexpected, a.config, a.epoch, a.child_idx, a.pid, maint_op_name(a.op),
      shm_pubsub::to_string(static_cast<shm_pubsub::Status>(a.status)), point_name(a.target_kp),
      a.slots_reclaimed, a.orphans_freed, a.states_repaired, a.holes_filled, a.cells_released,
      a.pins_cleared, a.members_cleared, a.blocks_recounted, a.inconsistencies);
  vf.message = buf;
  if (a.recorded.load(std::memory_order_acquire) != 2) {
    vf.message += " [first-anomaly fields incomplete: the recording process died]";
  }
  failures.push_back(vf);
  return false;
}

inline bool verify_key_uniqueness(const Ledger* l, std::vector<VerifyFailure>& failures) {
  bool ok = true;
  const uint64_t dup_keys = l->err_dup_key.load();
  if (dup_keys != 0) {
    const uint64_t fk = l->first_dup_key.load();
    VerifyFailure vf;
    char buf[220];
    std::snprintf(buf, sizeof(buf),
                  "duplicate ledger key detected: count=%" PRIu64 " first_key=%#" PRIx64
                  " (pub=%u inc=%u seq=%u)",
                  dup_keys, fk, key_logical_pub(fk), key_incarnation(fk), key_seq(fk));
    vf.message = buf;
    vf.key = fk;
    vf.expected = 0;
    vf.actual = static_cast<uint32_t>(dup_keys);
    failures.push_back(vf);
    ok = false;
  }
  const uint64_t overflows = l->err_key_overflow.load();
  if (overflows != 0) {
    VerifyFailure vf;
    char buf[160];
    std::snprintf(buf, sizeof(buf), "ledger key bit-width/sentinel overflow: count=%" PRIu64,
                  overflows);
    vf.message = buf;
    vf.expected = 0;
    vf.actual = static_cast<uint32_t>(overflows);
    failures.push_back(vf);
    ok = false;
  }
  return ok;
}

// White-box walk of a free list (anything with for_each_free()). The list ends
// at the first link outside the pool, so a broken link shows up as missing
// entries; ids outside [0, block_count) that are visited are counted.
struct FreeListAudit {
  bool terminated = false;
  uint32_t entries = 0;  // visited ids inside the pool, repeats included
  uint32_t out_of_range = 0;
  uint32_t first_out_of_range = 0;
  std::vector<uint32_t> seen;  // visits per block id
};

template <class FreeList>
inline FreeListAudit audit_free_list(const FreeList& list, uint32_t block_count) {
  FreeListAudit a;
  a.seen.assign(block_count, 0);
  a.terminated = list.for_each_free([&](uint32_t id) {
    if (id >= block_count) {
      if (a.out_of_range++ == 0) a.first_out_of_range = id;
      return;
    }
    ++a.seen[id];
    ++a.entries;
  });
  return a;
}

// White-box check that no block in the region still carries any reference
// (neither a queue reference nor a live or dead endpoint holder bit) and no
// repair is pending. Used by drained() before end_epoch() signals kPhaseExit,
// so a dead durable-group member's held loan cannot be reclaimed and
// redelivered only after the last live member has already unsubscribed.
template <class Config>
inline bool all_blocks_unreferenced(const shm_pubsub::detail::Region<Config>& region) {
  if (region.repair_pending.load(std::memory_order_acquire) != 0) return false;
  const char* blocks =
      reinterpret_cast<const char*>(&region) + shm_pubsub::detail::blocks_offset<Config>();
  for (uint32_t id = 0; id < Config::kBlockCount; ++id) {
    const auto* header = reinterpret_cast<const shm_pubsub::detail::BlockHeader*>(
        blocks + static_cast<size_t>(id) * Config::kBlockSize);
    if (header->state.load(std::memory_order_acquire) != 0) return false;
  }
  return true;
}

// ---------------------------------------------------------------------------
// Guarded step: diagnostics and cleanup run through this helper, so that an
// exception in one step cannot skip the following ones. It does not allocate.
// ---------------------------------------------------------------------------

struct GuardError {
  char text[200] = "";
};

template <class Fn>
inline bool run_guarded(Fn&& fn, GuardError& error) noexcept {
  try {
    fn();
    return true;
  } catch (const std::exception& e) {
    std::snprintf(error.text, sizeof(error.text), "%s", e.what());
  } catch (...) {
    std::snprintf(error.text, sizeof(error.text), "unknown exception");
  }
  return false;
}

// ---------------------------------------------------------------------------
// Bounded wait: every wait of the stress test goes through this helper
// ---------------------------------------------------------------------------

template <class Pred, class StepFn>
inline bool wait_for_condition(Pred pred, uint64_t timeout_ms, StepFn on_step) {
  const auto start = std::chrono::steady_clock::now();
  for (;;) {
    on_step();
    if (pred()) return true;
    const auto elapsed = std::chrono::duration_cast<std::chrono::milliseconds>(
                             std::chrono::steady_clock::now() - start)
                             .count();
    if (static_cast<uint64_t>(elapsed) >= timeout_ms) return false;
    std::this_thread::sleep_for(std::chrono::microseconds(500));
  }
}

// ---------------------------------------------------------------------------
// CLI parsing, budget validation (P3-1), and replay command formatting (P3-4)
// ---------------------------------------------------------------------------

struct Cli {
  bool ci = true;
  int seconds = 0;
  int config = 0;  // 0: all, 1: Default8x16, 2: Wide16x16
  uint64_t seed = 0;
  bool seed_given = false;
  bool require_all = false;
  bool sanitizer = false;
  uint64_t run_number = 0;
  bool run_number_given = false;
  std::vector<int> kill_points;
};

inline int point_by_name(const std::string& text) {
  const char* const* names = point_names();
  for (int i = 0; i < kPointCount; ++i) {
    if (text == names[i]) return i;
  }
  char* end = nullptr;
  const long n = std::strtol(text.c_str(), &end, 10);
  if (end != text.c_str() && *end == '\0' && n >= 0 && n < kKillPointCount) {
    return static_cast<int>(n);
  }
  return -1;
}

// Strict decimal parsing: a typo must not silently become 0 (and with it a
// different seed, rotation or budget).
inline bool parse_u64(const char* text, uint64_t& out) {
  if (text == nullptr || *text < '0' || *text > '9') return false;
  char* end = nullptr;
  errno = 0;
  const unsigned long long v = std::strtoull(text, &end, 10);
  if (errno != 0 || *end != '\0') return false;
  out = v;
  return true;
}

inline bool parse_cli(int argc, char** argv, Cli& cli, const char* env_run_number) {
  for (int i = 1; i < argc; ++i) {
    const std::string arg = argv[i];
    auto next = [&](const char*& value) -> bool {
      if (i + 1 >= argc) return false;
      value = argv[++i];
      return true;
    };
    const char* v = nullptr;
    if (arg == "--ci") {
      cli.ci = true;
    } else if (arg == "--seconds") {
      if (!next(v)) return false;
      uint64_t seconds = 0;
      if (!parse_u64(v, seconds) || seconds > 1000000) return false;
      cli.seconds = static_cast<int>(seconds);
      cli.ci = false;
    } else if (arg == "--config") {
      if (!next(v)) return false;
      const std::string c = v;
      if (c == "all") {
        cli.config = 0;
      } else if (c == "default") {
        cli.config = 1;
      } else if (c == "wide") {
        cli.config = 2;
      } else {
        return false;
      }
    } else if (arg == "--seed") {
      if (!next(v)) return false;
      if (!parse_u64(v, cli.seed)) return false;
      cli.seed_given = true;
    } else if (arg == "--run-number") {
      if (!next(v)) return false;
      if (!parse_u64(v, cli.run_number)) return false;
      cli.run_number_given = true;
    } else if (arg == "--kill-points") {
      if (!next(v)) return false;
      std::string list = v;
      size_t pos = 0;
      while (pos <= list.size()) {
        size_t comma = list.find(',', pos);
        if (comma == std::string::npos) comma = list.size();
        const std::string item = list.substr(pos, comma - pos);
        if (!item.empty()) {
          const int kp = point_by_name(item);
          if (kp < 0 || kp >= kKillPointCount) return false;
          cli.kill_points.push_back(kp);
        }
        pos = comma + 1;
      }
      if (cli.kill_points.empty()) return false;
    } else if (arg == "--require-all-kill-points") {
      cli.require_all = true;
    } else if (arg == "--sanitizer") {
      cli.sanitizer = true;
    } else {
      return false;
    }
  }
  // Explicit --run-number (including 0) always overrides GITHUB_RUN_NUMBER.
  if (!cli.run_number_given && env_run_number != nullptr && env_run_number[0] != '\0') {
    // Falling back to 0 would silently pin the rotation to the same six points.
    if (!parse_u64(env_run_number, cli.run_number)) {
      std::fprintf(stderr, "ERROR: GITHUB_RUN_NUMBER is not a decimal number: '%s'\n",
                   env_run_number);
      return false;
    }
  }
  if (!cli.seed_given) {
    cli.seed = 20261230ULL + cli.run_number;
  }
  return true;
}

inline bool validate_local_budget(const Cli& cli, uint64_t& per_config_budget_ms,
                                  std::string& error) {
  if (cli.ci) {
    per_config_budget_ms = 0;
    return true;
  }
  if (cli.seconds <= 0) {
    error = "--seconds must be > 0 in local mode";
    return false;
  }
  const uint64_t num_configs = cli.config == 0 ? kConfigs : 1;
  per_config_budget_ms = (static_cast<uint64_t>(cli.seconds) * 1000ULL) / num_configs;
  if (per_config_budget_ms <= kMinLocalEpochBudgetMs) {
    char buf[220];
    std::snprintf(buf, sizeof(buf),
                  "time budget too small: --seconds %d across %" PRIu64 " config(s) gives %" PRIu64
                  " ms/config, which cannot exceed the %" PRIu64
                  " ms minimum required to execute at least one valid epoch",
                  cli.seconds, num_configs, per_config_budget_ms, kMinLocalEpochBudgetMs);
    error = buf;
    return false;
  }
  return true;
}

inline std::vector<int> mandatory_kill_points() {
  std::vector<int> out;
  for (int kp = 0; kp < kKillPointCount; ++kp) out.push_back(kp);
  return out;
}

// --require-all-kill-points means all 24 points, so a --kill-points list that
// leaves one out contradicts it and is rejected in both modes.
inline bool validate_kill_points(const Cli& cli, std::string& error) {
  if (!cli.require_all || cli.kill_points.empty()) return true;
  std::string missing;
  for (int kp : mandatory_kill_points()) {
    if (std::find(cli.kill_points.begin(), cli.kill_points.end(), kp) == cli.kill_points.end()) {
      missing += std::string(missing.empty() ? "" : ",") + point_name(kp);
    }
  }
  if (missing.empty()) return true;
  error = "--require-all-kill-points requires all " + std::to_string(int{kKillPointCount}) +
          " mandatory kill points, but --kill-points leaves out: " + missing;
  return false;
}

// Kill points a CI run has to hit: all 24 with --require-all-kill-points
// (whatever else is given), then the explicit list, otherwise six consecutive
// points per run number (four consecutive runs cover all 24).
inline std::vector<int> ci_target_points(const Cli& cli) {
  if (cli.require_all) return mandatory_kill_points();
  if (!cli.kill_points.empty()) return cli.kill_points;
  std::vector<int> out;
  const int base = static_cast<int>(cli.run_number % 4) * 6;
  for (int i = 0; i < 6; ++i) out.push_back(base + i);
  return out;
}

// Kill points a local run cycles through: the same rule without the rotation.
inline std::vector<int> local_target_points(const Cli& cli) {
  if (cli.require_all || cli.kill_points.empty()) return mandatory_kill_points();
  return cli.kill_points;
}

// The points of `required` that never killed a process in configuration cfg.
inline std::vector<int> missing_kill_points(const Ledger* l, int cfg,
                                            const std::vector<int>& required) {
  std::vector<int> out;
  for (int kp : required) {
    if (l->points[cfg][kp].killed.load() == 0) out.push_back(kp);
  }
  return out;
}

// Loop condition of both modes: an epoch may start only while more than
// reserve_ms of the budget is left.
inline bool can_start_epoch(uint64_t now, uint64_t deadline_ms, uint64_t reserve_ms) {
  return now + reserve_ms < deadline_ms;
}

// A run that never started an epoch verified nothing and must not succeed.
inline bool check_epochs_executed(bool ci, uint64_t epochs, std::string& error) {
  if (epochs != 0) return true;
  error = std::string("zero epochs executed within ") + (ci ? "CI" : "local") + " time budget";
  return false;
}

inline std::string format_replay_command(const Cli& cli) {
  std::string out = "mpmc_crash_stress_test";
  if (cli.ci) {
    out += " --ci";
  } else {
    out += " --seconds " + std::to_string(cli.seconds);
  }
  out += " --config ";
  out += (cli.config == 0 ? "all" : (cli.config == 1 ? "default" : "wide"));
  out += " --seed " + std::to_string(cli.seed);
  out += " --run-number " + std::to_string(cli.run_number);
  if (!cli.kill_points.empty()) {
    out += " --kill-points ";
    for (size_t i = 0; i < cli.kill_points.size(); ++i) {
      if (i != 0) out += ",";
      out += point_name(cli.kill_points[i]);
    }
  }
  if (cli.require_all) out += " --require-all-kill-points";
  if (cli.sanitizer) out += " --sanitizer";
  return out;
}

inline const char* replay_nondeterminism_note() {
  return "Note: multiprocess scheduling is not bitwise reproducible from --seed alone; "
         "inspect the kill sequence and state dump above alongside the replay command.";
}

}  // namespace mpmc_stress

#endif  // SHM_PUBSUB_TESTS_MPMC_CRASH_STRESS_LEDGER_HPP
