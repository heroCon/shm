// Deterministic unit and negative-verification tests for the PR-0.8 MPMC
// continuous-fault stress test ledger, verifier, CLI, and sync helpers.
#include <fcntl.h>
#include <signal.h>
#include <sys/mman.h>
#include <sys/wait.h>
#include <unistd.h>

#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <memory>
#include <new>
#include <stdexcept>
#include <string>
#include <vector>

#include "mpmc_crash_stress_ledger.hpp"

namespace {

using namespace mpmc_stress;
using shm_pubsub::RecoveryReport;
using shm_pubsub::Status;

int g_failures = 0;

void expect_true(bool cond, const char* expr, int line) {
  if (!cond) {
    std::fprintf(stderr, "FAIL line %d: expected true: %s\n", line, expr);
    ++g_failures;
  }
}

#define EXPECT_TRUE(x) expect_true((x), #x, __LINE__)
#define EXPECT_FALSE(x) expect_true(!(x), "!(" #x ")", __LINE__)

struct MmapLedgerDeleter {
  void operator()(Ledger* l) const {
    if (l != nullptr) {
      l->~Ledger();
      munmap(l, sizeof(Ledger));
    }
  }
};

std::unique_ptr<Ledger, MmapLedgerDeleter> make_ledger() {
  void* mem =
      mmap(nullptr, sizeof(Ledger), PROT_READ | PROT_WRITE, MAP_PRIVATE | MAP_ANONYMOUS, -1, 0);
  if (mem == MAP_FAILED) {
    std::perror("mmap of the unit-test ledger");
    std::exit(2);
  }
  std::memset(mem, 0, sizeof(Ledger));
  return std::unique_ptr<Ledger, MmapLedgerDeleter>(new (mem) Ledger);
}

// ---------------------------------------------------------------------------
// P2-1: Ledger key identity, slot swap, duplicate key, hash collision, bounds
// ---------------------------------------------------------------------------

void test_p2_1_slot_swap_and_isolation() {
  auto l = make_ledger();

  // Two logical publishers (child idx 0 and 1) swap physical endpoint slots
  // after restart, while sharing the same incarnation=2 and seq=42.
  // Before the crash: publisher 0 in slot 5, publisher 1 in slot 6.
  uint64_t before0 = 0;
  uint64_t before1 = 0;
  EXPECT_TRUE(encode_key(/*logical_pub=*/0, /*incarnation=*/1, /*seq=*/42, before0));
  EXPECT_TRUE(encode_key(/*logical_pub=*/1, /*incarnation=*/1, /*seq=*/42, before1));
  Entry* b0 = table_insert(l.get(), before0);
  Entry* b1 = table_insert(l.get(), before1);
  EXPECT_TRUE(b0 != nullptr && b1 != nullptr && b0 != b1);
  b0->phys_slot.store(5);
  b1->phys_slot.store(6);
  uint64_t key_pub0 = 0;
  uint64_t key_pub1 = 0;
  EXPECT_TRUE(encode_key(/*logical_pub=*/0, /*incarnation=*/2, /*seq=*/42, key_pub0));
  EXPECT_TRUE(encode_key(/*logical_pub=*/1, /*incarnation=*/2, /*seq=*/42, key_pub1));
  EXPECT_TRUE(key_pub0 != key_pub1);

  Entry* e0 = table_insert(l.get(), key_pub0);
  Entry* e1 = table_insert(l.get(), key_pub1);
  EXPECT_TRUE(e0 != nullptr);
  EXPECT_TRUE(e1 != nullptr);
  EXPECT_TRUE(e0 != e1);

  // After the restart the slots are swapped (diagnostics only): 5/6 -> 6/5.
  e0->phys_slot.store(6);
  e1->phys_slot.store(5);
  EXPECT_TRUE(e0->phys_slot.load() == b1->phys_slot.load());
  EXPECT_TRUE(e1->phys_slot.load() == b0->phys_slot.load());
  EXPECT_TRUE(e0 != b0 && e0 != b1 && e1 != b0 && e1 != b1);
  EXPECT_TRUE(l->table_in_use.load() == 4);

  e0->state.store(kAttempted | kDone | kConfirmed | (static_cast<uint32_t>(Status::kOk) << 8));
  e0->group_count[0].store(1);

  e1->state.store(kAttempted | kDone | (static_cast<uint32_t>(Status::kQueueFull) << 8));
  e1->group_count[0].store(0);

  // Verify states and receive counts do not contaminate each other.
  EXPECT_TRUE(table_find(l.get(), key_pub0) == e0);
  EXPECT_TRUE(table_find(l.get(), key_pub1) == e1);
  EXPECT_TRUE((e0->state.load() & kConfirmed) != 0);
  EXPECT_TRUE((e1->state.load() & kConfirmed) == 0);
  EXPECT_TRUE(e0->group_count[0].load() == 1);
  EXPECT_TRUE(e1->group_count[0].load() == 0);
  EXPECT_TRUE(b0->state.load() == 0 && b1->state.load() == 0);
  EXPECT_TRUE(b0->group_count[0].load() == 0 && b1->group_count[0].load() == 0);

  std::vector<VerifyFailure> vf;
  EXPECT_TRUE(verify_key_uniqueness(l.get(), vf));
  EXPECT_TRUE(vf.empty());
}

// The identity this PR replaced: (endpoint slot, per-child incarnation, seq).
// Two publishers that swap slots then produce the same key for two different
// messages, and the ledger must report it instead of merging them.
void test_p2_1_slot_based_identity_would_merge_and_is_detected() {
  auto l = make_ledger();
  uint64_t first = 0;
  uint64_t second = 0;
  EXPECT_TRUE(encode_key(/*slot of child 0=*/5, 2, 42, first));
  EXPECT_TRUE(encode_key(/*slot of child 1 after the swap=*/5, 2, 42, second));
  EXPECT_TRUE(first == second);
  EXPECT_TRUE(table_insert(l.get(), first) != nullptr);
  EXPECT_TRUE(table_insert(l.get(), second) == nullptr);
  EXPECT_TRUE(l->table_in_use.load() == 1);
  std::vector<VerifyFailure> vf;
  EXPECT_FALSE(verify_key_uniqueness(l.get(), vf));
}

void test_p2_1_duplicate_key_rejected_not_merged() {
  auto l = make_ledger();
  uint64_t key = 0;
  EXPECT_TRUE(encode_key(3, 1, 7, key));

  Entry* first = table_insert(l.get(), key);
  EXPECT_TRUE(first != nullptr);
  first->state.store(kAttempted | kDone | kConfirmed | (static_cast<uint32_t>(Status::kOk) << 8));
  first->group_count[0].store(1);

  // Negative check: inserting the same logical key again MUST fail, NOT merge.
  Entry* dup = table_insert(l.get(), key);
  EXPECT_TRUE(dup == nullptr);
  EXPECT_TRUE(l->err_dup_key.load() == 1);
  EXPECT_TRUE(l->first_dup_key.load() == key);
  // Original entry remains uncorrupted.
  EXPECT_TRUE(first->group_count[0].load() == 1);

  std::vector<VerifyFailure> vf;
  EXPECT_FALSE(verify_key_uniqueness(l.get(), vf));
  EXPECT_TRUE(vf.size() == 1);
  EXPECT_TRUE(vf[0].key == key);
}

void test_p2_1_hash_collision_probes_cleanly() {
  auto l = make_ledger();
  uint64_t k1 = 0;
  EXPECT_TRUE(encode_key(0, 1, 1, k1));
  const uint32_t bucket = static_cast<uint32_t>(mix64(k1)) & (kTableSize - 1);

  // Find a distinct valid key k2 that hashes to the exact same bucket.
  uint64_t k2 = 0;
  for (uint64_t s = 2; s < 5000000ULL; ++s) {
    uint64_t cand = 0;
    if (encode_key(1, 1, s, cand) &&
        (static_cast<uint32_t>(mix64(cand)) & (kTableSize - 1)) == bucket) {
      k2 = cand;
      break;
    }
  }
  EXPECT_TRUE(k2 != 0 && k2 != k1);

  Entry* e1 = table_insert(l.get(), k1);
  Entry* e2 = table_insert(l.get(), k2);
  EXPECT_TRUE(e1 != nullptr);
  EXPECT_TRUE(e2 != nullptr);
  EXPECT_TRUE(e1 != e2);
  EXPECT_TRUE(table_find(l.get(), k1) == e1);
  EXPECT_TRUE(table_find(l.get(), k2) == e2);
  EXPECT_TRUE(l->err_dup_key.load() == 0);
}

void test_p2_1_key_bounds_and_zero_sentinel() {
  uint64_t k = 0;
  EXPECT_FALSE(encode_key(0, 0, 0, k));               // incarnation 0 forbidden (zero sentinel)
  EXPECT_FALSE(encode_key(0, 0x1000000u, 0, k));      // incarnation > 24 bits
  EXPECT_FALSE(encode_key(0x100u, 1, 0, k));          // logical_pub > 8 bits
  EXPECT_FALSE(encode_key(0, 1, 0x100000000ULL, k));  // seq > 32 bits (no silent truncation)
  EXPECT_TRUE(encode_key(0xffu, 0xffffffu, 0xffffffffu, k));
  EXPECT_TRUE(k != 0);

  auto l = make_ledger();
  EXPECT_TRUE(table_insert(l.get(), 0) == nullptr);
  EXPECT_TRUE(l->err_key_overflow.load() == 1);
  std::vector<VerifyFailure> vf;
  EXPECT_FALSE(verify_key_uniqueness(l.get(), vf));
}

struct UnitConfig : shm_pubsub::DefaultConfig {
  static constexpr uint32_t kBlockCount = 64;
  static constexpr uint32_t kBlockSize = 1024;
  static constexpr uint32_t kQueueCapacity = 8;
  static constexpr uint32_t kMaxPublishers = 1;
  static constexpr uint32_t kMaxSubscribers = 2;
  static constexpr uint32_t kMaxGroups = 2;
};
using UnitTopic = shm_pubsub::Topic<UnitConfig>;

// Takes everything that is queued, accounting by the key in the payload as
// consume() does, and returns the number of messages.
uint32_t drain_into_ledger(UnitTopic::Subscriber& sub, Ledger* l) {
  uint32_t n = 0;
  for (;;) {
    UnitTopic::ReadLoan loan;
    if (sub.take(loan) != Status::kOk) return n;
    ++n;
    uint64_t key = 0;
    std::memcpy(&key, loan.data(), sizeof(key));
    Entry* e = table_find(l, key);
    EXPECT_TRUE(e != nullptr);
    if (e != nullptr) e->group_count[0].fetch_add(1);
  }
}

// The live call path of publisher_loop() on a real topic: an attempt that the
// ledger rejects must not reach any queue and must give its block back.
void test_p2_1_rejected_attempt_is_not_published() {
  const std::string name = "/shm_pubsub_mpmc_unit_" + std::to_string(getpid());
  UnitTopic::destroy(name);
  {
    auto l = make_ledger();
    shm_pubsub::Options o;
    o.name = name;
    UnitTopic topic(o);
    shm_pubsub::SubscriberOptions so;
    so.group = 1;
    so.overflow = shm_pubsub::Overflow::kBlock;
    so.delivery = shm_pubsub::Delivery::kAtLeastOnce;
    UnitTopic::Subscriber sub(topic, so);
    UnitTopic::Publisher pub(topic);

    uint32_t pre_calls = 0;
    auto attempt = [&](uint64_t key) {
      UnitTopic::WriteLoan loan;
      EXPECT_TRUE(pub.loan(sizeof(key), loan) == Status::kOk);
      std::memcpy(loan.data(), &key, sizeof(key));
      const bool published =
          publish_attempt(l.get(), key, pub.slot(), pub, loan, [&](Entry&) { ++pre_calls; });
      EXPECT_FALSE(static_cast<bool>(loan));  // consumed or released, never leaked
      return published;
    };

    uint64_t key = 0;
    uint64_t next = 0;
    EXPECT_TRUE(encode_key(0, 1, 7, key));
    EXPECT_TRUE(encode_key(0, 1, 8, next));
    EXPECT_TRUE(attempt(key));
    EXPECT_TRUE(drain_into_ledger(sub, l.get()) == 1);
    Entry* e = table_find(l.get(), key);
    EXPECT_TRUE(e != nullptr);
    const uint32_t state = e->state.load();
    EXPECT_TRUE((state & (kAttempted | kDone | kConfirmed)) == (kAttempted | kDone | kConfirmed));
    EXPECT_TRUE(e->group_count[0].load() == 1);
    const uint32_t free_blocks = topic.snapshot().free_blocks;

    // Duplicate key: recorded, not delivered, original entry untouched.
    EXPECT_FALSE(attempt(key));
    EXPECT_TRUE(l->err_dup_key.load() == 1);
    EXPECT_TRUE(drain_into_ledger(sub, l.get()) == 0);
    EXPECT_TRUE(e->group_count[0].load() == 1);
    EXPECT_TRUE(e->state.load() == state);
    EXPECT_TRUE(topic.snapshot().free_blocks == free_blocks);

    // The next fresh key is published normally.
    EXPECT_TRUE(attempt(next));
    EXPECT_TRUE(drain_into_ledger(sub, l.get()) == 1);

    // Table error: every bucket is taken by other keys.
    for (uint32_t i = 0; i < kTableSize; ++i) {
      if (l->table[i].key.load() == 0) l->table[i].key.store((1ULL << 63) | i);
    }
    uint64_t overflow = 0;
    EXPECT_TRUE(encode_key(0, 1, 9, overflow));
    EXPECT_FALSE(attempt(overflow));
    EXPECT_TRUE(l->err_table.load() == 1);
    EXPECT_TRUE(drain_into_ledger(sub, l.get()) == 0);
    EXPECT_TRUE(topic.snapshot().free_blocks == free_blocks);
    EXPECT_TRUE(pre_calls == 2);
  }
  UnitTopic::destroy(name);
}

// ---------------------------------------------------------------------------
// P2-2: Per-message all-dead redelivery verification
// ---------------------------------------------------------------------------

void insert_msg(Ledger* l, uint64_t key, uint32_t g1_total, uint32_t g1_post, uint32_t g2_total,
                uint32_t g2_post) {
  Entry* e = table_insert(l, key);
  EXPECT_TRUE(e != nullptr);
  e->state.store(kAttempted | kDone | kConfirmed | (static_cast<uint32_t>(Status::kOk) << 8));
  e->group_count[0].store(g1_total);
  e->post_restart_count[0].store(g1_post);
  e->group_count[1].store(g2_total);
  e->post_restart_count[1].store(g2_post);
}

void test_p2_2_all_dead_both_recovered_passes() {
  auto l = make_ledger();
  uint64_t kA = 0, kB = 0;
  EXPECT_TRUE(encode_key(0, 1, 1, kA));
  EXPECT_TRUE(encode_key(0, 1, 2, kB));
  // Both A and B were received pre-death (count 1) and redelivered once post-restart (total 2, post
  // 1).
  insert_msg(l.get(), kA, 2, 1, 2, 1);
  insert_msg(l.get(), kB, 2, 1, 2, 1);

  AllDeadSnapshot snap;
  for (uint32_t g = 1; g <= 2; ++g) {
    snap.held_keys[g] = {kA, kB};
    snap.held_backlog[g] = 2;
    snap.backlog[g] = 4;
    snap.redelivered_before_restart[g] = 10;
    snap.redelivered_after[g] = 12;
  }
  std::vector<VerifyFailure> vf;
  EXPECT_TRUE(verify_all_dead_recovery(l.get(), snap, vf));
  EXPECT_TRUE(vf.empty());
}

void test_p2_2_all_dead_dup_masks_missing_fails() {
  auto l = make_ledger();
  uint64_t kA = 0, kB = 0;
  EXPECT_TRUE(encode_key(0, 1, 1, kA));
  EXPECT_TRUE(encode_key(0, 1, 2, kB));
  // Faulty recovery on G1: A redelivered twice post-restart, B NEVER redelivered post-restart
  // (even though B had pre-death group_count == 1 and aggregate redelivered increased by 2!).
  insert_msg(l.get(), kA, 3, 2, 2, 1);
  insert_msg(l.get(), kB, 1, 0, 2, 1);

  AllDeadSnapshot snap;
  for (uint32_t g = 1; g <= 2; ++g) {
    snap.held_keys[g] = {kA, kB};
    snap.held_backlog[g] = 2;
    snap.backlog[g] = 4;
    snap.redelivered_before_restart[g] = 0;
    snap.redelivered_after[g] = 2;  // aggregate count matches!
  }
  std::vector<VerifyFailure> vf;
  EXPECT_FALSE(verify_all_dead_recovery(l.get(), snap, vf));
  EXPECT_TRUE(vf.size() == 1);
  EXPECT_TRUE(vf[0].group == 1);
  EXPECT_TRUE(vf[0].key == kB);
  EXPECT_TRUE(vf[0].actual == 0);
}

void test_p2_2_all_dead_redelivered_counter_only_fails() {
  auto l = make_ledger();
  uint64_t kA = 0, kB = 0;
  EXPECT_TRUE(encode_key(0, 1, 1, kA));
  EXPECT_TRUE(encode_key(0, 1, 2, kB));
  // Only pre-death receives; post_restart_count == 0 for both, despite redelivered counter rising.
  insert_msg(l.get(), kA, 1, 0, 1, 0);
  insert_msg(l.get(), kB, 1, 0, 1, 0);

  AllDeadSnapshot snap;
  for (uint32_t g = 1; g <= 2; ++g) {
    snap.held_keys[g] = {kA, kB};
    snap.held_backlog[g] = 2;
    snap.backlog[g] = 2;
    snap.redelivered_before_restart[g] = 5;
    snap.redelivered_after[g] = 7;
  }
  std::vector<VerifyFailure> vf;
  EXPECT_FALSE(verify_all_dead_recovery(l.get(), snap, vf));
  EXPECT_TRUE(vf.size() == 4);  // A & B missing on both G1 and G2
}

void test_p2_2_all_dead_g1_ok_g2_missing_fails() {
  auto l = make_ledger();
  uint64_t kA = 0, kB = 0;
  EXPECT_TRUE(encode_key(0, 1, 1, kA));
  EXPECT_TRUE(encode_key(0, 1, 2, kB));
  // G1 recovers both A and B; G2 recovers A but misses B.
  insert_msg(l.get(), kA, 2, 1, 2, 1);
  insert_msg(l.get(), kB, 2, 1, 1, 0);

  AllDeadSnapshot snap;
  for (uint32_t g = 1; g <= 2; ++g) {
    snap.held_keys[g] = {kA, kB};
    snap.held_backlog[g] = 2;
    snap.backlog[g] = 2;
    snap.redelivered_before_restart[g] = 0;
    snap.redelivered_after[g] = 2;
  }
  std::vector<VerifyFailure> vf;
  EXPECT_FALSE(verify_all_dead_recovery(l.get(), snap, vf));
  EXPECT_TRUE(vf.size() == 1);
  EXPECT_TRUE(vf[0].group == 2);
  EXPECT_TRUE(vf[0].key == kB);
}

void test_p2_2_all_dead_legit_at_least_once_dup_and_unreceived_backlog() {
  auto l = make_ledger();
  uint64_t kA = 0, kB = 0, kC = 0;
  EXPECT_TRUE(encode_key(0, 1, 1, kA));
  EXPECT_TRUE(encode_key(0, 1, 2, kB));
  EXPECT_TRUE(encode_key(0, 1, 3, kC));
  // A has a legitimate extra at-least-once redelivery (post=2); B has post=1;
  // C was confirmed-before-kill and unreceived pre-death, then received post-restart (total=1,
  // post=1).
  insert_msg(l.get(), kA, 3, 2, 2, 1);
  insert_msg(l.get(), kB, 2, 1, 2, 1);
  insert_msg(l.get(), kC, 1, 1, 1, 1);

  AllDeadSnapshot snap;
  for (uint32_t g = 1; g <= 2; ++g) {
    snap.held_keys[g] = {kA, kB};
    snap.unreceived_confirmed[g] = {kC};
    snap.held_backlog[g] = 2;
    snap.backlog[g] = 3;
    snap.redelivered_before_restart[g] = 0;
    snap.redelivered_after[g] = 2;
  }
  std::vector<VerifyFailure> vf;
  EXPECT_TRUE(verify_all_dead_recovery(l.get(), snap, vf));

  // Now simulate C missing on G2 -> must fail!
  table_find(l.get(), kC)->post_restart_count[1].store(0);
  table_find(l.get(), kC)->group_count[1].store(0);
  EXPECT_FALSE(verify_all_dead_recovery(l.get(), snap, vf));
  EXPECT_TRUE(vf.size() == 1);
  EXPECT_TRUE(vf[0].group == 2);
  EXPECT_TRUE(vf[0].key == kC);
}

// A held loan without a recorded key (its holder died mid-update, or its
// payload was rejected) cannot be verified, so it must not pass.
void test_p2_2_all_dead_unrecorded_held_key_fails() {
  auto l = make_ledger();
  uint64_t kA = 0;
  EXPECT_TRUE(encode_key(0, 1, 1, kA));
  insert_msg(l.get(), kA, 2, 1, 2, 1);
  AllDeadSnapshot snap;
  for (uint32_t g = 1; g <= 2; ++g) {
    snap.held_keys[g] = {kA};
    snap.held_backlog[g] = g == 1 ? 2 : 1;  // G1 has one more loan than keys
    snap.backlog[g] = 3;
    snap.redelivered_after[g] = 2;
  }
  std::vector<VerifyFailure> vf;
  EXPECT_FALSE(verify_all_dead_recovery(l.get(), snap, vf));
  EXPECT_TRUE(vf.size() == 1);
  EXPECT_TRUE(vf[0].group == 1);
  EXPECT_TRUE(vf[0].expected == 2 && vf[0].actual == 1);

  // An empty snapshot proves nothing and must not pass either.
  vf.clear();
  EXPECT_FALSE(verify_all_dead_recovery(l.get(), AllDeadSnapshot(), vf));
  EXPECT_TRUE(vf.size() == 2);
}

// ---------------------------------------------------------------------------
// P2-3: Maintenance status checks
// ---------------------------------------------------------------------------

void test_p2_3_kbusy_no_false_positive() {
  auto l = make_ledger();
  RecoveryReport rep;
  rep.full_repair = true;
  rep.full_repair_status = Status::kBusy;
  record_collect_result(l.get(), rep, 0, 1, 24, 1234, 5);
  record_recover_result(l.get(), Status::kBusy, rep, 0, 1, 24, 1234, 5);
  record_recover_result(l.get(), Status::kOk, rep, 0, 1, 24, 1234, 5);

  EXPECT_TRUE(l->maint_recover_calls.load() == 2);
  EXPECT_TRUE(l->maint_recover_busy.load() == 1);
  EXPECT_TRUE(l->maint_collect_full_repair.load() == 1);
  EXPECT_TRUE(l->maint_full_repair_busy.load() == 1);
  EXPECT_TRUE(l->maint_corrupted.load() == 0);
  EXPECT_TRUE(l->maint_unexpected_status.load() == 0);

  std::vector<VerifyFailure> vf;
  EXPECT_TRUE(verify_maintenance_health(l.get(), vf));
  EXPECT_TRUE(vf.empty());
}

void test_p2_3_recover_corrupted_and_transient_still_fails() {
  auto l = make_ledger();
  RecoveryReport rep;
  rep.inconsistencies = 2;
  rep.states_repaired = 1;
  record_recover_result(l.get(), Status::kCorrupted, rep, 1, 7, 25, 4321, 18);
  // Subsequent recoveries succeed — anomaly must NOT be erased or forgiven.
  RecoveryReport ok_rep;
  record_recover_result(l.get(), Status::kOk, ok_rep, 1, 7, 25, 4321, 18);

  EXPECT_TRUE(l->maint_corrupted.load() == 1);
  EXPECT_TRUE(l->first_maint_anomaly.recorded.load() == 2);
  EXPECT_TRUE(l->first_maint_anomaly.config == 1);
  EXPECT_TRUE(l->first_maint_anomaly.epoch == 7);
  EXPECT_TRUE(l->first_maint_anomaly.child_idx == 25);
  EXPECT_TRUE(l->first_maint_anomaly.pid == 4321);
  EXPECT_TRUE(l->first_maint_anomaly.op == kMaintOpRecover);
  EXPECT_TRUE(l->first_maint_anomaly.target_kp == 18);
  EXPECT_TRUE(l->first_maint_anomaly.inconsistencies == 2);

  std::vector<VerifyFailure> vf;
  EXPECT_FALSE(verify_maintenance_health(l.get(), vf));
  EXPECT_TRUE(vf.size() == 1);
}

void test_p2_3_full_repair_corrupted_fails() {
  auto l = make_ledger();
  RecoveryReport rep;
  rep.full_repair = true;
  rep.full_repair_status = Status::kCorrupted;
  rep.orphans_freed = 3;
  record_collect_result(l.get(), rep, 0, 3, 24, 9999, 12);

  EXPECT_TRUE(l->maint_collect_full_repair.load() == 1);
  EXPECT_TRUE(l->maint_corrupted.load() == 1);
  EXPECT_TRUE(l->first_maint_anomaly.op == kMaintOpCollectFullRepair);
  EXPECT_TRUE(l->first_maint_anomaly.orphans_freed == 3);

  std::vector<VerifyFailure> vf;
  EXPECT_FALSE(verify_maintenance_health(l.get(), vf));
  EXPECT_TRUE(vf.size() == 1);
}

void test_p2_3_unexpected_status_and_first_anomaly_kept() {
  auto l = make_ledger();
  RecoveryReport rep;
  rep.full_repair = true;
  rep.full_repair_status = Status::kTimedOut;
  record_collect_result(l.get(), rep, 0, 2, 24, 111, 3);
  record_recover_result(l.get(), Status::kCorrupted, rep, 1, 9, 25, 222, 4);
  EXPECT_TRUE(l->maint_unexpected_status.load() == 1);
  EXPECT_TRUE(l->maint_corrupted.load() == 1);
  // The later anomaly is counted but does not replace the first one.
  EXPECT_TRUE(l->first_maint_anomaly.pid == 111);
  EXPECT_TRUE(l->first_maint_anomaly.recorded.load() == 2);
  EXPECT_TRUE(l->first_maint_anomaly.op == kMaintOpCollectFullRepair);
  std::vector<VerifyFailure> vf;
  EXPECT_FALSE(verify_maintenance_health(l.get(), vf));

  // full_repair_status means nothing unless full_repair is set.
  auto clean = make_ledger();
  rep.full_repair = false;
  rep.full_repair_status = Status::kCorrupted;
  record_collect_result(clean.get(), rep, 0, 2, 24, 111, 3);
  vf.clear();
  EXPECT_TRUE(verify_maintenance_health(clean.get(), vf));
}

// A maintainer killed while it writes the first anomaly must not hide it.
void test_p2_3_anomaly_recorder_died_still_fails() {
  auto l = make_ledger();
  l->maint_corrupted.store(1);
  l->first_maint_anomaly.recorded.store(1);
  std::vector<VerifyFailure> vf;
  EXPECT_FALSE(verify_maintenance_health(l.get(), vf));
  EXPECT_TRUE(vf.size() == 1);
  EXPECT_TRUE(vf[0].message.find("incomplete") != std::string::npos);
}

// ---------------------------------------------------------------------------
// P3-1, P3-2, P3-4: Zero-epoch budget, sync timeout, CLI & replay command
// ---------------------------------------------------------------------------

void test_p3_1_zero_epoch_budget_rejected() {
  Cli cli;
  cli.ci = false;
  cli.seconds = 1;
  cli.config = 0;  // all -> 500ms per config <= 600ms
  uint64_t per_cfg = 0;
  std::string err;
  EXPECT_FALSE(validate_local_budget(cli, per_cfg, err));
  EXPECT_TRUE(!err.empty());

  cli.seconds = 0;
  cli.config = 1;
  EXPECT_FALSE(validate_local_budget(cli, per_cfg, err));

  cli.seconds = 2;
  cli.config = 0;  // 1000ms per config > 600ms
  EXPECT_TRUE(validate_local_budget(cli, per_cfg, err));
  EXPECT_TRUE(per_cfg == 1000);
}

// The loops of Run::run_epochs() with an exhausted budget: same loop condition,
// same check afterwards.
void test_p3_1_runtime_zero_epoch_guard() {
  const uint64_t start = 1000000;
  struct {
    bool ci;
    uint64_t reserve;
    const char* text;
  } const modes[] = {{true, kCiEpochReserveMs, "within CI time budget"},
                     {false, kMinLocalEpochBudgetMs, "within local time budget"}};
  for (const auto& m : modes) {
    // Setup used the budget up to exactly the reserve, or the deadline passed.
    const uint64_t deadlines[] = {start + m.reserve, start + 1, start, start - 5000};
    for (uint64_t deadline : deadlines) {
      uint64_t epochs = 0;
      while (epochs < 10 && can_start_epoch(start, deadline, m.reserve)) ++epochs;
      EXPECT_TRUE(epochs == 0);
      std::string err;
      EXPECT_FALSE(check_epochs_executed(m.ci, epochs, err));
      EXPECT_TRUE(err.find("zero epochs executed") != std::string::npos);
      EXPECT_TRUE(err.find(m.text) != std::string::npos);
    }
    EXPECT_TRUE(can_start_epoch(start, start + m.reserve + 1, m.reserve));
    std::string err;
    EXPECT_TRUE(check_epochs_executed(m.ci, 1, err));
    EXPECT_TRUE(err.empty());
  }
}

void test_p3_2_sync_timeout_detected() {
  int steps = 0;
  const bool ok = wait_for_condition([] { return false; }, 15, [&] { ++steps; });
  EXPECT_FALSE(ok);
  EXPECT_TRUE(steps >= 1);

  int hits = 0;
  const bool ok2 = wait_for_condition([&] { return hits >= 2; }, 200, [&] { ++hits; });
  EXPECT_TRUE(ok2);
}

// A throwing diagnostic or cleanup step is reported and the next one runs.
void test_p3_3_guarded_steps_do_not_propagate() {
  GuardError error;
  int ran = 0;
  EXPECT_FALSE(run_guarded(
      [&] {
        ++ran;
        throw std::runtime_error("step failed");
      },
      error));
  EXPECT_TRUE(std::strcmp(error.text, "step failed") == 0);
  EXPECT_FALSE(run_guarded(
      [&] {
        ++ran;
        throw 42;
      },
      error));
  EXPECT_TRUE(std::strcmp(error.text, "unknown exception") == 0);
  EXPECT_TRUE(run_guarded([&] { ++ran; }, error));
  EXPECT_TRUE(ran == 3);
}

struct FakeFreeList {
  std::vector<uint32_t> ids;
  bool terminates;
  template <class F>
  bool for_each_free(F visit) const {
    for (uint32_t id : ids) visit(id);
    return terminates;
  }
};

void test_p3_3_free_list_audit() {
  const FreeListAudit good = audit_free_list(FakeFreeList{{2, 0, 1}, true}, 3);
  EXPECT_TRUE(good.terminated && good.entries == 3 && good.out_of_range == 0);
  EXPECT_TRUE(good.seen == std::vector<uint32_t>({1, 1, 1}));
  // A cycle, a duplicate, a missing id and two ids outside the pool.
  const FreeListAudit bad = audit_free_list(FakeFreeList{{0, 7, 0, 3}, false}, 3);
  EXPECT_FALSE(bad.terminated);
  EXPECT_TRUE(bad.entries == 2 && bad.out_of_range == 2 && bad.first_out_of_range == 7);
  EXPECT_TRUE(bad.seen == std::vector<uint32_t>({2, 0, 0}));
}

void test_p3_4_cli_run_number_and_replay() {
  // Explicit --run-number 0 must override GITHUB_RUN_NUMBER=7.
  {
    Cli cli;
    char a0[] = "mpmc_crash_stress_test";
    char a1[] = "--ci";
    char a2[] = "--run-number";
    char a3[] = "0";
    char a4[] = "--config";
    char a5[] = "wide";
    char a6[] = "--seed";
    char a7[] = "12345";
    char a8[] = "--kill-points";
    char a9[] = "queue.after_reserve,release.before_push";
    char a10[] = "--require-all-kill-points";
    char a11[] = "--sanitizer";
    char* argv[] = {a0, a1, a2, a3, a4, a5, a6, a7, a8, a9, a10, a11};
    EXPECT_TRUE(parse_cli(12, argv, cli, "7"));
    EXPECT_TRUE(cli.run_number_given);
    EXPECT_TRUE(cli.run_number == 0);
    const std::string cmd = format_replay_command(cli);
    EXPECT_TRUE(cmd.find("--ci") != std::string::npos);
    EXPECT_TRUE(cmd.find("--config wide") != std::string::npos);
    EXPECT_TRUE(cmd.find("--seed 12345") != std::string::npos);
    EXPECT_TRUE(cmd.find("--run-number 0") != std::string::npos);
    EXPECT_TRUE(cmd.find("--kill-points queue.after_reserve,release.before_push") !=
                std::string::npos);
    EXPECT_TRUE(cmd.find("--require-all-kill-points") != std::string::npos);
    EXPECT_TRUE(cmd.find("--sanitizer") != std::string::npos);
    EXPECT_TRUE(std::strstr(replay_nondeterminism_note(), "not bitwise reproducible") != nullptr);
    // The syntax is valid, but main() rejects the contradictory combination.
    std::string err;
    EXPECT_FALSE(validate_kill_points(cli, err));
  }
  // Omitted --run-number inherits GITHUB_RUN_NUMBER=7.
  {
    Cli cli;
    char a0[] = "mpmc_crash_stress_test";
    char a1[] = "--seconds";
    char a2[] = "10";
    char* argv[] = {a0, a1, a2};
    EXPECT_TRUE(parse_cli(3, argv, cli, "7"));
    EXPECT_FALSE(cli.run_number_given);
    EXPECT_TRUE(cli.run_number == 7);
    const std::string cmd = format_replay_command(cli);
    EXPECT_TRUE(cmd.find("--seconds 10") != std::string::npos);
    EXPECT_TRUE(cmd.find("--run-number 7") != std::string::npos);
  }
}

void test_p3_4_replay_round_trip_and_bad_numbers() {
  // Parsing a printed replay command yields the same effective settings, even
  // when the environment has another run number.
  Cli cli;
  cli.run_number = 2;
  cli.seed = 99;
  cli.config = 1;
  cli.require_all = true;
  std::vector<std::string> words;
  const std::string cmd = format_replay_command(cli);
  for (size_t pos = 0; pos < cmd.size();) {
    size_t space = cmd.find(' ', pos);
    if (space == std::string::npos) space = cmd.size();
    words.push_back(cmd.substr(pos, space - pos));
    pos = space + 1;
  }
  std::vector<char*> argv;
  for (std::string& w : words) argv.push_back(&w[0]);
  Cli back;
  EXPECT_TRUE(parse_cli(static_cast<int>(argv.size()), argv.data(), back, "7"));
  EXPECT_TRUE(format_replay_command(back) == cmd);

  const char* const options[] = {"--seconds", "--seed", "--run-number"};
  const char* const values[] = {"", "abc", "10x", "-1", "99999999999999999999999"};
  for (const char* option : options) {
    for (const char* value : values) {
      std::string a0 = "t";
      std::string a1 = option;
      std::string a2 = value;
      char* bad[] = {&a0[0], &a1[0], &a2[0]};
      Cli out;
      EXPECT_FALSE(parse_cli(3, bad, out, nullptr));
    }
  }
}

void test_p3_4_invalid_env_run_number() {
  char a0[] = "t";
  char a1[] = "--run-number";
  char a2[] = "3";
  char* argv[] = {a0, a1, a2};
  const char* const bad[] = {"abc", "12x", "-1", "99999999999999999999999"};
  for (const char* env : bad) {
    Cli cli;
    EXPECT_FALSE(parse_cli(1, argv, cli, env));
    // The environment does not matter when --run-number is given.
    Cli given;
    EXPECT_TRUE(parse_cli(3, argv, given, env));
    EXPECT_TRUE(given.run_number == 3);
  }
  Cli unset;
  EXPECT_TRUE(parse_cli(1, argv, unset, ""));
  EXPECT_TRUE(unset.run_number == 0);
}

// --require-all-kill-points always means all 24, in both modes.
void test_p3_1_require_all_is_strict() {
  std::string full;
  for (int kp = kKillPointCount - 1; kp >= 0; --kp) {
    full += std::string(full.empty() ? "" : ",") + point_name(kp);
  }
  const std::string all_but_one = full.substr(0, full.rfind(','));
  struct {
    std::string points;
    bool valid;
  } const cases[] = {{"take.after_claim", false},
                     {all_but_one, false},
                     {all_but_one + ",take.after_claim", false},  // 24 names, 23 points
                     {full, true}};
  for (int ci = 0; ci < 2; ++ci) {
    for (const auto& c : cases) {
      std::vector<std::string> words = {"t", "--require-all-kill-points", "--kill-points",
                                        c.points};
      if (ci != 0) {
        words.push_back("--ci");
      } else {
        words.push_back("--seconds");
        words.push_back("60");
      }
      std::vector<char*> argv;
      for (std::string& w : words) argv.push_back(&w[0]);
      Cli cli;
      EXPECT_TRUE(parse_cli(static_cast<int>(argv.size()), argv.data(), cli, nullptr));
      EXPECT_TRUE(cli.ci == (ci != 0));
      std::string err;
      EXPECT_TRUE(validate_kill_points(cli, err) == c.valid);
      EXPECT_TRUE(err.empty() == c.valid);
      if (!c.valid) {
        EXPECT_TRUE(err.find("requires all 24") != std::string::npos);
        EXPECT_TRUE(err.find(point_name(0)) != std::string::npos || c.points == "take.after_claim");
      }
      // Even if the check above were skipped, no subset would be planned.
      EXPECT_TRUE(ci_target_points(cli) == mandatory_kill_points());
      EXPECT_TRUE(local_target_points(cli) == mandatory_kill_points());
      // Without the flag the list is used as given.
      cli.require_all = false;
      EXPECT_TRUE(validate_kill_points(cli, err));
      EXPECT_TRUE(ci_target_points(cli) == cli.kill_points);
      EXPECT_TRUE(local_target_points(cli) == cli.kill_points);
    }
  }
  EXPECT_TRUE(mandatory_kill_points().size() == 24);
  EXPECT_TRUE(local_target_points(Cli()) == mandatory_kill_points());
  Cli flag_only;
  flag_only.require_all = true;
  std::string err;
  EXPECT_TRUE(validate_kill_points(flag_only, err));

  // The coverage check is per configuration and needs a kill, not a hit.
  auto l = make_ledger();
  for (int kp : mandatory_kill_points()) l->points[0][kp].killed.store(1);
  l->points[1][5].reached.store(9);
  EXPECT_TRUE(missing_kill_points(l.get(), 0, mandatory_kill_points()).empty());
  EXPECT_TRUE(missing_kill_points(l.get(), 1, mandatory_kill_points()).size() == 24);
  l->points[0][5].killed.store(0);
  EXPECT_TRUE(missing_kill_points(l.get(), 0, mandatory_kill_points()) == std::vector<int>(1, 5));
}

struct ScopedRawRegion {
  using Config = shm_pubsub::DefaultConfig;
  using Region = shm_pubsub::detail::Region<Config>;

  explicit ScopedRawRegion(const std::string& name)
      : size_(shm_pubsub::detail::region_size<Config>()) {
    const int fd = shm_open(name.c_str(), O_RDONLY, 0);
    if (fd < 0) throw std::runtime_error("shm_open failed");
    void* p = mmap(nullptr, size_, PROT_READ, MAP_SHARED, fd, 0);
    close(fd);
    if (p == MAP_FAILED) throw std::runtime_error("mmap failed");
    region_ = static_cast<const Region*>(p);
  }
  ~ScopedRawRegion() {
    if (region_ != nullptr) munmap(const_cast<Region*>(region_), size_);
  }
  const Region& region() const { return *region_; }
  uint64_t group_size(uint32_t g) const {
    const auto& q = region_->groups[g].queue;
    const uint64_t d = q.dequeue_pos.load(std::memory_order_acquire);
    const uint64_t e = q.enqueue_pos.load(std::memory_order_acquire);
    return e > d ? e - d : 0;
  }
  uint32_t occupied_rows() const {
    uint32_t n = 0;
    const uint32_t rows = Config::kMaxSubscribers * shm_pubsub::detail::loan_entries<Config>();
    for (uint32_t k = 0; k < rows; ++k) {
      if (shm_pubsub::detail::pending_phase(
              region_->pending.state[k].load(std::memory_order_acquire)) !=
          shm_pubsub::detail::kPendingEmpty) {
        ++n;
      }
    }
    return n;
  }
  const Region* region_ = nullptr;
  size_t size_ = 0;
};

// Spawn a child that joins durable group 1, takes one message and holds the
// loan without releasing it, then SIGKILL it once it signals ready.
void spawn_and_kill_durable_holder(const std::string& shm_name, uint32_t group_id) {
  int pipefd[2] = {-1, -1};
  EXPECT_TRUE(pipe(pipefd) == 0);
  const pid_t pid = fork();
  EXPECT_TRUE(pid >= 0);
  if (pid == 0) {
    close(pipefd[0]);
    try {
      using Topic = shm_pubsub::Topic<shm_pubsub::DefaultConfig>;
      Topic topic(shm_name);
      shm_pubsub::SubscriberOptions so;
      so.group = group_id;
      so.durable = true;
      so.delivery = shm_pubsub::Delivery::kAtLeastOnce;
      Topic::Subscriber sub(topic, so);
      char ready = 'R';
      if (write(pipefd[1], &ready, 1) != 1) _exit(2);
      Topic::ReadLoan loan;
      bool got = false;
      for (int tries = 0; tries < 200; ++tries) {
        if (sub.wait_take(loan, std::chrono::milliseconds(50)) == Status::kOk) {
          got = true;
          break;
        }
      }
      if (!got) _exit(5);
      char held = 'H';
      if (write(pipefd[1], &held, 1) != 1) _exit(3);
      for (;;) pause();
    } catch (...) {
      _exit(4);
    }
  }
  close(pipefd[1]);
  char ch = 0;
  EXPECT_TRUE(read(pipefd[0], &ch, 1) == 1 && ch == 'R');
  {
    using Topic = shm_pubsub::Topic<shm_pubsub::DefaultConfig>;
    Topic topic(shm_name);
    Topic::Publisher pub(topic);
    Topic::WriteLoan loan;
    EXPECT_TRUE(pub.loan(16, loan) == Status::kOk);
    std::memset(loan.data(), 0x5a, 16);
    EXPECT_TRUE(pub.publish(std::move(loan)).status == Status::kOk);
  }
  EXPECT_TRUE(read(pipefd[0], &ch, 1) == 1 && ch == 'H');
  close(pipefd[0]);
  EXPECT_TRUE(::kill(pid, SIGKILL) == 0);
  int status = 0;
  EXPECT_TRUE(waitpid(pid, &status, 0) == pid);
  EXPECT_TRUE(WIFSIGNALED(status) && WTERMSIG(status) == SIGKILL);
}

// Regression test for the nightly ASan/UBSan drain failure:
// When a durable-group subscriber dies holding a loan, the group queue is empty
// and occupied_rows() is 0, yet the dead slot still holds a block reference.
// Reclaiming only after all live subscribers exit leaves the redelivered block
// queued in the memberless durable group (255/256 free blocks, queue_refs=1).
void test_durable_reclaim_after_exit_leaves_queued_block() {
  using Config = shm_pubsub::DefaultConfig;
  using Topic = shm_pubsub::Topic<Config>;
  const std::string name =
      "/shm_pubsub_unit_drain_neg_" + std::to_string(static_cast<long>(getpid()));
  shm_unlink(name.c_str());
  {
    Topic topic(name);
    ScopedRawRegion raw(name);
    spawn_and_kill_durable_holder(name, 1);

    // Queue is empty and no pending rows exist, but the dead holder still pins
    // a block: all_blocks_unreferenced() must reject this state.
    EXPECT_TRUE(raw.group_size(1) == 0);
    EXPECT_TRUE(raw.occupied_rows() == 0);
    EXPECT_FALSE(all_blocks_unreferenced(raw.region()));

    // With no live durable member left, collect_garbage()/recover() rightly
    // redelivers the dead holder's loan into G1, leaving depth=1 and 255/256 free.
    EXPECT_TRUE(topic.collect_garbage());
    EXPECT_TRUE(topic.recover() == Status::kOk);
    EXPECT_TRUE(raw.group_size(1) == 1);
    EXPECT_FALSE(all_blocks_unreferenced(raw.region()));
    const FreeListAudit audit = audit_free_list(raw.region().free_list, Config::kBlockCount);
    EXPECT_TRUE(audit.terminated);
    EXPECT_TRUE(audit.entries == Config::kBlockCount - 1);
  }
  shm_unlink(name.c_str());
}

// Positive regression test: waiting for all_blocks_unreferenced() while a live
// durable subscriber remains lets maintenance reclaim the dead slot, redeliver
// the loan, and lets the live subscriber drain it before exiting so converge()
// recovers all 256/256 blocks cleanly.
void test_durable_drain_waits_for_dead_holder_reclaim() {
  using Config = shm_pubsub::DefaultConfig;
  using Topic = shm_pubsub::Topic<Config>;
  const std::string name =
      "/shm_pubsub_unit_drain_pos_" + std::to_string(static_cast<long>(getpid()));
  shm_unlink(name.c_str());
  {
    Topic topic(name);
    ScopedRawRegion raw(name);

    // Keep a live durable member in G1 (like the stress test's protected member).
    shm_pubsub::SubscriberOptions so;
    so.group = 1;
    so.durable = true;
    so.delivery = shm_pubsub::Delivery::kAtLeastOnce;
    std::unique_ptr<Topic::Subscriber> live_sub(new Topic::Subscriber(topic, so));

    spawn_and_kill_durable_holder(name, 1);

    // Before reclamation: queue is empty, occupied_rows is 0, but block is still held.
    EXPECT_TRUE(raw.group_size(1) == 0);
    EXPECT_TRUE(raw.occupied_rows() == 0);
    EXPECT_FALSE(all_blocks_unreferenced(raw.region()));

    // Maintenance reclaims the dead slot and redelivers into G1 while live_sub is alive.
    EXPECT_TRUE(topic.collect_garbage());
    EXPECT_TRUE(raw.group_size(1) == 1);
    EXPECT_FALSE(all_blocks_unreferenced(raw.region()));

    // Live member drains the redelivered message and releases its loan.
    {
      Topic::ReadLoan loan;
      EXPECT_TRUE(live_sub->take(loan) == Status::kOk);
      EXPECT_FALSE(all_blocks_unreferenced(raw.region()));
    }
    EXPECT_TRUE(raw.group_size(1) == 0);
    EXPECT_TRUE(raw.occupied_rows() == 0);
    EXPECT_TRUE(all_blocks_unreferenced(raw.region()));

    // Now the live member may unsubscribe and converge() recovers 256/256 blocks.
    live_sub.reset();
    EXPECT_TRUE(topic.recover() == Status::kOk);
    EXPECT_TRUE(raw.group_size(1) == 0);
    EXPECT_TRUE(all_blocks_unreferenced(raw.region()));
    const FreeListAudit audit = audit_free_list(raw.region().free_list, Config::kBlockCount);
    EXPECT_TRUE(audit.terminated);
    EXPECT_TRUE(audit.entries == Config::kBlockCount);
  }
  shm_unlink(name.c_str());
}

void test_ci_targets_cover_all_points() {
  std::vector<int> seen(kKillPointCount, 0);
  for (uint64_t run = 0; run < 4; ++run) {
    Cli cli;
    cli.run_number = run;
    const std::vector<int> targets = ci_target_points(cli);
    EXPECT_TRUE(targets.size() == 6);
    for (int kp : targets) ++seen[static_cast<size_t>(kp)];
  }
  for (int n : seen) EXPECT_TRUE(n == 1);
  // --require-all-kill-points is not ignored in CI mode.
  Cli all;
  all.run_number = 3;
  all.require_all = true;
  EXPECT_TRUE(ci_target_points(all).size() == static_cast<size_t>(kKillPointCount));
}

}  // namespace

int main() {
  test_p2_1_slot_swap_and_isolation();
  test_p2_1_slot_based_identity_would_merge_and_is_detected();
  test_p2_1_duplicate_key_rejected_not_merged();
  test_p2_1_rejected_attempt_is_not_published();
  test_p2_1_hash_collision_probes_cleanly();
  test_p2_1_key_bounds_and_zero_sentinel();
  test_p2_2_all_dead_both_recovered_passes();
  test_p2_2_all_dead_dup_masks_missing_fails();
  test_p2_2_all_dead_redelivered_counter_only_fails();
  test_p2_2_all_dead_g1_ok_g2_missing_fails();
  test_p2_2_all_dead_legit_at_least_once_dup_and_unreceived_backlog();
  test_p2_2_all_dead_unrecorded_held_key_fails();
  test_p2_3_kbusy_no_false_positive();
  test_p2_3_recover_corrupted_and_transient_still_fails();
  test_p2_3_full_repair_corrupted_fails();
  test_p2_3_unexpected_status_and_first_anomaly_kept();
  test_p2_3_anomaly_recorder_died_still_fails();
  test_p3_1_zero_epoch_budget_rejected();
  test_p3_1_runtime_zero_epoch_guard();
  test_p3_1_require_all_is_strict();
  test_p3_2_sync_timeout_detected();
  test_p3_3_guarded_steps_do_not_propagate();
  test_p3_3_free_list_audit();
  test_p3_4_cli_run_number_and_replay();
  test_p3_4_replay_round_trip_and_bad_numbers();
  test_p3_4_invalid_env_run_number();
  test_durable_reclaim_after_exit_leaves_queued_block();
  test_durable_drain_waits_for_dead_holder_reclaim();
  test_ci_targets_cover_all_points();

  if (g_failures != 0) {
    std::fprintf(stderr, "mpmc_crash_stress_unit_test: %d failure(s)\n", g_failures);
    return 1;
  }
  std::printf("mpmc_crash_stress_unit_test: all 29 deterministic/negative tests passed\n");
  return 0;
}
