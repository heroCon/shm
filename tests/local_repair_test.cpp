// Kills an endpoint inside a queue operation while other endpoints keep
// running, and checks that collect_garbage() alone unblocks the readers and
// returns every block, without the quiescent window recover() needs.
// Built with SHM_PUBSUB_FAULT_INJECTION.
#include <signal.h>
#include <sys/mman.h>
#include <sys/prctl.h>
#include <sys/wait.h>
#include <unistd.h>

#include <atomic>
#include <chrono>
#include <cstdlib>
#include <cstring>
#include <string>
#include <thread>

#include "test_util.hpp"

using shm_pubsub::Status;
using shm_pubsub::SubscriberOptions;
using Topic = shm_pubsub::Topic<SmallConfig>;

namespace {

struct Shared {
  std::atomic<long> received{0};
  std::atomic<int> ready{0};
  std::atomic<int> stop{0};
};

Shared* make_shared() {
  void* p =
      mmap(nullptr, sizeof(Shared), PROT_READ | PROT_WRITE, MAP_SHARED | MAP_ANONYMOUS, -1, 0);
  return new (p) Shared();
}

// A reader that never sleeps and never calls recover().
pid_t spawn_reader(const shm_pubsub::Options& o, Shared* g, uint32_t group, bool blocking = false) {
  const pid_t pid = fork();
  if (pid == 0) {
    prctl(PR_SET_PDEATHSIG, SIGKILL);
    Topic inner(o);
    SubscriberOptions so;
    so.group = group;
    Topic::Subscriber sub(inner, so);
    g->ready.fetch_add(1);
    while (!g->stop.load()) {
      Topic::ReadLoan loan;
      const Status st =
          blocking ? sub.wait_take(loan, std::chrono::milliseconds(1000)) : sub.take(loan);
      if (st == Status::kOk) g->received.fetch_add(1);
    }
    _exit(0);
  }
  return pid;
}

bool killed_at(const char* spec, void (*body)(const shm_pubsub::Options&),
               const shm_pubsub::Options& o) {
  const pid_t pid = fork();
  if (pid == 0) {
    setenv("SHM_PUBSUB_CRASH_AT", spec, 1);
    body(o);
    _exit(0);
  }
  int st = 0;
  waitpid(pid, &st, 0);
  return WIFSIGNALED(st) && WTERMSIG(st) == SIGKILL;
}

void publish_some(const shm_pubsub::Options& o) {
  Topic topic(o);
  Topic::Publisher pub(topic);
  for (int i = 0; i < 64; ++i) {
    pub.publish_copy("x", 1);
    usleep(200);
  }
}

void collect_some(const shm_pubsub::Options& o) {
  Topic topic(o);
  topic.collect_garbage();
}

void leak_one_loan(const shm_pubsub::Options& o) {
  Topic topic(o);
  Topic::Publisher pub(topic);
  Topic::WriteLoan loan;
  CHECK(pub.loan(8, loan) == Status::kOk);
}

// After FREE there is no dead slot to alert the next collector. It must
// still find the orphan via repair_pending, before any explicit recover().
void interrupted_reclaim(const char* point, size_t remaining_slots) {
  ScopedName name("local_reclaim_resume");
  shm_pubsub::Options o;
  o.name = name.name;
  o.self_heal = false;
  Topic topic(o);
  CHECK(killed_at("loan.after_pop:1", leak_one_loan, o));
  CHECK(free_blocks(topic) == Topic::kBlockCount - 1);
  CHECK(killed_at(point, collect_some, o));
  CHECK(free_blocks(topic) == Topic::kBlockCount - 1);
  shm_pubsub::RecoveryReport report;
  CHECK(topic.collect_garbage(&report) == remaining_slots);
  CHECK(report.full_repair && report.full_repair_status == Status::kOk);
  CHECK(report.orphans_freed == 1u && report.inconsistencies == 0u);
  CHECK(free_blocks(topic) == Topic::kBlockCount);
  CHECK(topic.collect_garbage(&report) == 0);
  CHECK(!report.full_repair);
  CHECK(topic.recover(&report) == Status::kOk);
  CHECK(report.orphans_freed == 0u);
  CHECK(report.inconsistencies == 0u);
  std::printf("%s free=%u/%u\n", point, free_blocks(topic), Topic::kBlockCount);
}

// Unlike the primary pool, the optional large class can have just one block.
struct OneLargeBlock : SmallConfig {
  static constexpr uint32_t kLargeBlockCount = 1;
  static constexpr uint32_t kLargeBlockSize = 16384;
};
using LargeTopic = shm_pubsub::Topic<OneLargeBlock>;

void leak_large_loan(const shm_pubsub::Options& o) {
  LargeTopic topic(o);
  LargeTopic::Publisher pub(topic);
  LargeTopic::WriteLoan loan;
  CHECK(pub.loan(LargeTopic::kMaxPayload + 1, loan) == Status::kOk);
}

void self_heal_exhausted_large_pool() {
  ScopedName name("self_heal_large");
  shm_pubsub::Options o;
  o.name = name.name;
  o.self_heal_interval = std::chrono::microseconds(0);
  LargeTopic topic(o);
  // Create the survivor first so slot reuse cannot perform the repair.
  LargeTopic::Publisher pub(topic);
  CHECK(topic.snapshot().large_free_blocks == 1);
  CHECK(killed_at("loan.after_pop:1", leak_large_loan, o));
  CHECK(topic.snapshot().large_free_blocks == 0);
  CHECK(free_blocks(topic) == LargeTopic::kBlockCount);

  const size_t size = LargeTopic::kMaxPayload + 1;
  LargeTopic::WriteLoan held, next;
  CHECK(pub.loan(size, held) == Status::kOk);
  if (!held) return;
  CHECK(held.capacity() == LargeTopic::kMaxLargePayload);
  held.data()[size - 1] = 'L';
  CHECK(pub.loan(size, next) == Status::kPoolExhausted);
  CHECK(!next && held.data()[size - 1] == 'L');
  CHECK(topic.snapshot().large_free_blocks == 0);
  held.reset();
  CHECK(pub.loan(size, next) == Status::kOk);
  next.reset();
  CHECK(topic.snapshot().large_free_blocks == 1);
  CHECK(free_blocks(topic) == LargeTopic::kBlockCount);
  shm_pubsub::RecoveryReport report;
  CHECK(topic.collect_garbage(&report) == 0 && !report.full_repair);
}

// A full queue just ran a light heal, which found nothing and used up the
// interval. A loan that then finds the pool empty must still repair it.
void self_heal_loan_after_light_heal() {
  ScopedName name("self_heal_after_light");
  shm_pubsub::Options o;
  o.name = name.name;
  o.self_heal_interval = std::chrono::seconds(10);
  LargeTopic topic(o);
  LargeTopic::Subscriber sub(topic);
  LargeTopic::Publisher pub(topic);
  for (uint32_t i = 0; i < LargeTopic::kQueueCapacity; ++i) {
    CHECK(pub.publish_copy("x", 1).delivered == 1);
  }
  CHECK(pub.publish_copy("y", 1).status == Status::kQueueFull);
  CHECK(killed_at("loan.after_pop:1", leak_large_loan, o));
  CHECK(topic.snapshot().large_free_blocks == 0);
  LargeTopic::WriteLoan loan;
  CHECK(pub.loan(LargeTopic::kMaxPayload + 1, loan) == Status::kOk);
  loan.reset();
  LargeTopic::ReadLoan r;
  while (sub.take(r) == Status::kOk) r.reset();
  CHECK(topic.snapshot().large_free_blocks == 1);
  CHECK(free_blocks(topic) == LargeTopic::kBlockCount);
}

struct TwoLargeBlocks : SmallConfig {
  static constexpr uint32_t kLargeBlockCount = 2;
  static constexpr uint32_t kLargeBlockSize = 16384;
};
using TwoLargeTopic = shm_pubsub::Topic<TwoLargeBlocks>;

// One loan recorded in the dead slot's table, one orphan.
void leak_two_large_loans(const shm_pubsub::Options& o) {
  TwoLargeTopic topic(o);
  TwoLargeTopic::Publisher pub(topic);
  TwoLargeTopic::WriteLoan a, b;
  CHECK(pub.loan(TwoLargeTopic::kMaxPayload + 1, a) == Status::kOk);
  CHECK(pub.loan(TwoLargeTopic::kMaxPayload + 1, b) == Status::kOk);
}

TwoLargeTopic::Publisher* g_second_loaner = nullptr;
std::atomic<int> g_second_status{-1};
std::atomic<bool> g_second_started{false};
std::thread g_second_thread;

// Runs on the healing thread before the dead slot's loans are released: a
// second thread's loan meets the heal in progress.
void loan_while_healing(const char* name) {
  if (std::strcmp(name, "reclaim.after_resolve") != 0 || g_second_started.exchange(true)) return;
  g_second_thread = std::thread([] {
    TwoLargeTopic::WriteLoan loan;
    g_second_status = static_cast<int>(g_second_loaner->loan(TwoLargeTopic::kMaxPayload + 1, loan));
  });
  const auto deadline = std::chrono::steady_clock::now() + std::chrono::milliseconds(200);
  while (g_second_status.load() < 0 && std::chrono::steady_clock::now() < deadline) {
    std::this_thread::sleep_for(std::chrono::milliseconds(1));
  }
}

void self_heal_loan_during_concurrent_heal() {
  ScopedName name("self_heal_concurrent");
  shm_pubsub::Options o;
  o.name = name.name;
  o.self_heal_interval = std::chrono::seconds(10);
  TwoLargeTopic topic(o);
  TwoLargeTopic::Publisher first(topic);
  TwoLargeTopic::Publisher second(topic);
  CHECK(killed_at("loan.after_pop:2", leak_two_large_loans, o));
  CHECK(topic.snapshot().large_free_blocks == 0);
  g_second_loaner = &second;
  shm_pubsub::detail::fault_hook() = loan_while_healing;
  Status status;
  {
    TwoLargeTopic::WriteLoan loan;
    status = first.loan(TwoLargeTopic::kMaxPayload + 1, loan);
  }
  if (g_second_thread.joinable()) g_second_thread.join();
  shm_pubsub::detail::fault_hook() = nullptr;
  CHECK(g_second_started.load());
  CHECK(status == Status::kOk);
  CHECK(static_cast<Status>(g_second_status.load()) == Status::kOk);
  CHECK(topic.snapshot().large_free_blocks == 2);
  std::printf("self-heal, concurrent loans: first=%s second=%s\n", shm_pubsub::to_string(status),
              shm_pubsub::to_string(static_cast<Status>(g_second_status.load())));
}

// After the victim died: collect_garbage(), then a healthy publisher must
// reach the busy reader(s), and stopping everything must return all blocks.
void check_repair(const char* label, Topic& topic, Shared* g, pid_t* readers, int n,
                  bool expect_local) {
  shm_pubsub::RecoveryReport report;
  const size_t reclaimed = topic.collect_garbage(&report);
  CHECK(reclaimed >= 1);
  if (expect_local) {
    CHECK(!report.full_repair);
  } else {
    // B+C local reclaim does not recount an unproved unit. The block stays
    // protected until full recovery, and that recovery must finish.
    CHECK(report.full_repair);
    CHECK(report.full_repair_status == Status::kOk);
    CHECK(report.inconsistencies == 0u);
    const Topic::Snapshot snap = topic.snapshot();
    CHECK(snap.free_list_consistent);
    for (uint32_t id = 0; id < snap.blocks.size(); ++id) {
      uint32_t listed = 0;
      for (size_t i = 0; i < snap.free_ids.size(); ++i) {
        if (snap.free_ids[i] == id) ++listed;
      }
      if (listed != 0) {
        CHECK(listed == 1);
        CHECK(snap.blocks[id].queue_refs == 0);
        CHECK(snap.blocks[id].holder_bits == 0);
      }
    }
  }
  const long before = g->received.load();
  {
    Topic::Publisher pub(topic);
    for (int i = 0; i < 200; ++i) {
      while (pub.publish_copy("y", 1).status != Status::kOk) std::this_thread::yield();
    }
  }
  const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(5);
  while (g->received.load() - before < 200 && std::chrono::steady_clock::now() < deadline) {
    std::this_thread::sleep_for(std::chrono::milliseconds(1));
  }
  const long got = g->received.load() - before;
  CHECK(got >= 200);
  g->stop.store(1);
  for (int k = 0; k < n; ++k) waitpid(readers[k], nullptr, 0);
  // The readers exit without unsubscribing; reclaiming them must not need
  // a full repair either.
  shm_pubsub::RecoveryReport exit_report;
  topic.collect_garbage(&exit_report);
  CHECK(!exit_report.full_repair);
  CHECK(free_blocks(topic) == Topic::kBlockCount);
  shm_pubsub::RecoveryReport leftover;
  CHECK(topic.recover(&leftover) == Status::kOk);
  CHECK(leftover.orphans_freed == 0u);
  CHECK(leftover.states_repaired == 0u);
  CHECK(leftover.holes_filled == 0u);
  CHECK(leftover.cells_released == 0u);
  std::printf("%-28s reclaimed=%zu holes=%u cells=%u recounted=%u full_repair=%d received=%ld\n",
              label, reclaimed, report.holes_filled, report.cells_released, report.blocks_recounted,
              report.full_repair, got);
}

void hole_in_private_queue() {
  ScopedName name("local_hole");
  shm_pubsub::Options o;
  o.name = name.name;
  o.self_heal = false;
  Topic topic(o);
  Shared* g = make_shared();
  pid_t reader = spawn_reader(o, g, 0);
  while (g->ready.load() < 1) std::this_thread::yield();
  CHECK(killed_at("queue.after_reserve:5", publish_some, o));
  check_repair("hole (private queue)", topic, g, &reader, 1, false);
}

void hole_in_group_queue() {
  ScopedName name("local_group_hole");
  shm_pubsub::Options o;
  o.name = name.name;
  o.self_heal = false;
  Topic topic(o);
  Shared* g = make_shared();
  pid_t readers[2] = {spawn_reader(o, g, 1), spawn_reader(o, g, 1)};
  while (g->ready.load() < 2) std::this_thread::yield();
  CHECK(killed_at("queue.after_reserve:5", publish_some, o));
  check_repair("hole (group queue)", topic, g, readers, 2, false);
}

void claimed_by_dead_member() {
  ScopedName name("local_claim");
  shm_pubsub::Options o;
  o.name = name.name;
  o.self_heal = false;
  Topic topic(o);
  Shared* g = make_shared();
  pid_t reader = spawn_reader(o, g, 1);
  while (g->ready.load() < 1) std::this_thread::yield();
  // The victim claims a cell and dies before converting it.
  {
    const pid_t pid = fork();
    if (pid == 0) {
      setenv("SHM_PUBSUB_CRASH_AT", "take.after_claim:1", 1);
      Topic inner(o);
      SubscriberOptions so;
      so.group = 1;
      Topic::Subscriber sub(inner, so);
      Topic::Publisher pub(inner);
      for (;;) {
        pub.publish_copy("z", 1);
        Topic::ReadLoan loan;
        sub.take(loan);
      }
    }
    int st = 0;
    waitpid(pid, &st, 0);
    CHECK(WIFSIGNALED(st) && WTERMSIG(st) == SIGKILL);
  }
  check_repair("claimed cell (group)", topic, g, &reader, 1, true);
}

void converted_by_dead_member() {
  ScopedName name("local_convert");
  shm_pubsub::Options o;
  o.name = name.name;
  o.self_heal = false;
  Topic topic(o);
  Shared* g = make_shared();
  pid_t reader = spawn_reader(o, g, 1);
  while (g->ready.load() < 1) std::this_thread::yield();
  {
    const pid_t pid = fork();
    if (pid == 0) {
      setenv("SHM_PUBSUB_CRASH_AT", "take.after_convert:1", 1);
      Topic inner(o);
      SubscriberOptions so;
      so.group = 1;
      Topic::Subscriber sub(inner, so);
      Topic::Publisher pub(inner);
      for (;;) {
        pub.publish_copy("z", 1);
        Topic::ReadLoan loan;
        sub.take(loan);
      }
    }
    int st = 0;
    waitpid(pid, &st, 0);
    CHECK(WIFSIGNALED(st) && WTERMSIG(st) == SIGKILL);
  }
  check_repair("converted cell (group)", topic, g, &reader, 1, true);
}

void dead_publisher_mid_fanout() {
  ScopedName name("local_fanout");
  shm_pubsub::Options o;
  o.name = name.name;
  o.self_heal = false;
  Topic topic(o);
  Shared* g = make_shared();
  pid_t readers[2] = {spawn_reader(o, g, 0), spawn_reader(o, g, 0)};
  while (g->ready.load() < 2) std::this_thread::yield();
  CHECK(killed_at("publish.after_ref:7", publish_some, o));
  check_repair("publisher mid fan-out", topic, g, readers, 2, false);
}

// Nobody calls collect_garbage(): the stalled reader heals the topic.
void self_heal_stalled_reader(bool blocking) {
  ScopedName name("self_heal_reader");
  shm_pubsub::Options o;
  o.name = name.name;
  Topic topic(o);
  Shared* g = make_shared();
  pid_t reader = spawn_reader(o, g, 0, blocking);
  while (g->ready.load() < 1) std::this_thread::yield();
  // The healthy publisher exists first, so no constructor reuses the dead
  // slot, and does not heal itself: only the reader can unblock the queue.
  shm_pubsub::Options quiet = o;
  quiet.self_heal = false;
  Topic quiet_topic(quiet);
  long before = 0;
  int sent = 0;
  const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(5);
  {
    Topic::Publisher pub(quiet_topic);
    CHECK(killed_at("queue.after_reserve:5", publish_some, o));
    before = g->received.load();
    while (sent < 200 && std::chrono::steady_clock::now() < deadline) {
      if (pub.publish_copy("y", 1).status == Status::kOk) {
        ++sent;
      } else {
        std::this_thread::yield();
      }
    }
  }
  while (g->received.load() - before < 200 && std::chrono::steady_clock::now() < deadline) {
    std::this_thread::sleep_for(std::chrono::milliseconds(1));
  }
  CHECK(g->received.load() - before >= 200);
  g->stop.store(1);
  waitpid(reader, nullptr, 0);
  topic.collect_garbage();
  CHECK(free_blocks(topic) == Topic::kBlockCount);
  std::printf("self-heal, %-17s received=%ld\n", blocking ? "wait_take reader" : "busy reader",
              g->received.load() - before);
}

// A leaked block is found while the publisher is under queue pressure.
void self_heal_under_queue_pressure() {
  ScopedName name("self_heal_pool");
  shm_pubsub::Options o;
  o.name = name.name;
  Topic topic(o);
  Topic::Subscriber sub(topic);
  Topic::Publisher pub(topic);
  CHECK(killed_at("loan.after_pop:1", leak_one_loan, o));
  for (uint32_t i = 0; i < Topic::kQueueCapacity; ++i) {
    CHECK(pub.publish_copy("x", 1).delivered == 1);
  }
  CHECK(free_blocks(topic) == Topic::kBlockCount - Topic::kQueueCapacity - 1);
  CHECK(pub.publish_copy("y", 1).status == Status::kQueueFull);
  CHECK(free_blocks(topic) == Topic::kBlockCount - Topic::kQueueCapacity);
  Topic::ReadLoan r;
  while (sub.take(r) == Status::kOk) r.reset();
  CHECK(free_blocks(topic) == Topic::kBlockCount);
}

}  // namespace

int main() {
  hole_in_private_queue();
  hole_in_group_queue();
  claimed_by_dead_member();
  converted_by_dead_member();
  dead_publisher_mid_fanout();
  self_heal_stalled_reader(false);
  self_heal_stalled_reader(true);
  self_heal_under_queue_pressure();
  interrupted_reclaim("reclaim.before_free:1", 1);
  interrupted_reclaim("reclaim.after_free:1", 0);
  self_heal_exhausted_large_pool();
  self_heal_loan_after_light_heal();
  self_heal_loan_during_concurrent_heal();
  return finish("local_repair_test");
}
