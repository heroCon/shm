// Kills a process at every fault-injection point and verifies that the
// surviving processes recover every block and keep exchanging messages.
// Built with SHM_PUBSUB_FAULT_INJECTION.
#include <signal.h>
#include <sys/prctl.h>
#include <sys/wait.h>
#include <unistd.h>

#include <chrono>
#include <cstdlib>
#include <cstring>
#include <string>
#include <thread>

#include "test_util.hpp"

using shm_pubsub::Overflow;
using shm_pubsub::Status;
using shm_pubsub::SubscriberOptions;
using Topic = shm_pubsub::Topic<SmallConfig>;

static void drain(Topic::Subscriber& sub) {
  Topic::ReadLoan loan;
  while (sub.take(loan) == Status::kOk) loan.reset();
}

static void crash_reserve(const shm_pubsub::Options& o);
static void crash_claim(const shm_pubsub::Options& o);
static void crash_hold(const shm_pubsub::Options& o);
static void crash_claimed_alo(const shm_pubsub::Options& o, int ready_fd);

// Exercises every point: loans, fan-out to private and group queues, drops
// under kDropOldest, takes, releases and the reclamation of a dead reader.
[[noreturn]] static void victim(const shm_pubsub::Options& o) {
  Topic topic(o);
  Topic::Publisher pub(topic);
  SubscriberOptions dropping;
  dropping.overflow = Overflow::kDropOldest;
  Topic::Subscriber never_reads(topic, dropping);
  Topic::Subscriber reader(topic);
  SubscriberOptions worker;
  worker.group = 1;
  Topic::Subscriber group_member(topic, worker);
  for (uint32_t i = 0; i < 3 * Topic::kQueueCapacity; ++i) {
    Topic::WriteLoan loan;
    if (pub.loan(8, loan) != Status::kOk) _exit(10);
    std::memcpy(loan.data(), &i, sizeof(i));
    pub.publish(std::move(loan));
    drain(reader);
    drain(group_member);
  }
  for (int round = 0; round < 5; ++round) {
    int ready[2];
    if (pipe(ready) != 0) _exit(11);
    const pid_t grandchild = fork();
    if (grandchild == 0) {
      prctl(PR_SET_PDEATHSIG, SIGKILL);
      Topic inner(o);
      Topic::Subscriber doomed(inner);
      char x = 1;
      if (write(ready[1], &x, 1) != 1) _exit(12);
      pause();
      _exit(0);
    }
    char x;
    if (read(ready[0], &x, 1) != 1) _exit(13);
    for (int i = 0; i < 3; ++i) pub.publish_copy("d", 1);
    kill(grandchild, SIGKILL);
    waitpid(grandchild, nullptr, 0);
    close(ready[0]);
    close(ready[1]);
    topic.collect_garbage();
  }

  // Points the loop above never reaches. Five of each, so hit counts 1, 2, 3
  // and 5 all land. Children override SHM_PUBSUB_CRASH_AT; this process keeps
  // its own, so a repair point fires here. The at-least-once claim dies
  // before convert, so the following collection parks that cell
  // (repair.after_park) and then closes the group (group.before_reconcile).
  for (int n = 0; n < 5; ++n) {
    Topic::Subscriber temp(topic);
  }
  auto child = [&](const char* spec, void (*fn)(const shm_pubsub::Options&)) {
    const pid_t pid = fork();
    if (pid == 0) {
      setenv("SHM_PUBSUB_CRASH_AT", spec, 1);
      fn(o);
      _exit(0);
    }
    waitpid(pid, nullptr, 0);
  };
  for (int n = 0; n < 5; ++n) {
    child("queue.after_reserve:1", crash_reserve);
    topic.collect_garbage();
    child("publish.after_ref:1", crash_reserve);
    topic.collect_garbage();
    child("take.after_claim:1", crash_claim);
    topic.collect_garbage();
    // The publisher stays in this process. Reclaiming the dead member is what
    // parks the claim; a dead publisher would redeliver the cell first.
    {
      int ready[2];
      if (pipe(ready) != 0) _exit(14);
      const pid_t pid = fork();
      if (pid == 0) {
        close(ready[0]);
        setenv("SHM_PUBSUB_CRASH_AT", "take.after_claim:1", 1);
        crash_claimed_alo(o, ready[1]);
      }
      close(ready[1]);
      char joined = 0;
      if (read(ready[0], &joined, 1) != 1) _exit(15);
      close(ready[0]);
      pub.publish_copy("p", 1);
      waitpid(pid, nullptr, 0);
      topic.collect_garbage();
    }
    child("take.after_convert:1", crash_hold);
    topic.collect_garbage();
    // Sealing a non-durable group discards a dead hold without queueing it, so
    // the collects above no longer reach redeliver.after_enqueue. A live
    // member handing its loan back does, and leaving afterwards drains that
    // cell (group.drain_after_release).
    {
      SubscriberOptions again;
      again.group = 2;
      again.delivery = shm_pubsub::Delivery::kAtLeastOnce;
      Topic::Subscriber member(topic, again);
      if (pub.publish_copy("r", 1).delivered < 1) _exit(17);
      Topic::ReadLoan loan;
      if (member.take(loan) != Status::kOk || loan.requeue() != Status::kOk) _exit(18);
    }
  }
  _exit(0);
}

static void crash_reserve(const shm_pubsub::Options& o) {
  Topic topic(o);
  Topic::Publisher pub(topic);
  Topic::Subscriber sub(topic);
  for (int i = 0; i < 8; ++i) pub.publish_copy("h", 1);
  _exit(0);
}

static void crash_claim(const shm_pubsub::Options& o) {
  Topic topic(o);
  Topic::Publisher pub(topic);
  SubscriberOptions same;
  same.group = 1;
  Topic::Subscriber sub(topic, same);
  for (;;) {
    pub.publish_copy("c", 1);
    Topic::ReadLoan loan;
    sub.take(loan);
  }
}

static void crash_hold(const shm_pubsub::Options& o) {
  Topic topic(o);
  SubscriberOptions alo;
  alo.group = 2;
  alo.delivery = shm_pubsub::Delivery::kAtLeastOnce;
  Topic::Subscriber sub(topic, alo);
  Topic::Publisher pub(topic);
  for (;;) {
    pub.publish_copy("a", 1);
    Topic::ReadLoan loan;
    sub.take(loan);
  }
}

// Joins an at-least-once group, signals on ready_fd, then dies at the first
// claim. The parent publishes after the signal and reclaims this member, which
// parks the cell (repair.after_park) and then closes the group
// (group.before_reconcile).
static void crash_claimed_alo(const shm_pubsub::Options& o, int ready_fd) {
  Topic topic(o);
  SubscriberOptions alo;
  alo.group = 2;
  alo.delivery = shm_pubsub::Delivery::kAtLeastOnce;
  Topic::Subscriber sub(topic, alo);
  const char joined = 1;
  if (write(ready_fd, &joined, 1) != 1) _exit(16);
  close(ready_fd);
  for (;;) {
    Topic::ReadLoan loan;
    sub.take(loan);
  }
}

static bool recover_fully(Topic& topic, shm_pubsub::RecoveryReport& report) {
  for (int attempt = 0; attempt < 100; ++attempt) {
    const Status s = topic.recover(&report);
    if (s == Status::kOk) return true;
    std::this_thread::sleep_for(std::chrono::milliseconds(1));
  }
  return false;
}

// With garbage_only, the survivors call only collect_garbage(); a later
// recover() must then find nothing left to repair.
static bool run_point(const char* point, int hit, bool garbage_only) {
  ScopedName name("crash_matrix");
  shm_pubsub::Options o;
  o.name = name.name;
  Topic topic(o);
  Topic::Subscriber survivor(topic);
  SubscriberOptions worker;
  worker.group = 1;
  Topic::Subscriber survivor_worker(topic, worker);

  const std::string spec = std::string(point) + ":" + std::to_string(hit);
  const pid_t child = fork();
  if (child == 0) {
    setenv("SHM_PUBSUB_CRASH_AT", spec.c_str(), 1);
    victim(o);
  }
  int status = 0;
  waitpid(child, &status, 0);
  const bool crashed = WIFSIGNALED(status) && WTERMSIG(status) == SIGKILL;
  if (!crashed) {
    std::fprintf(stderr, "%s: point not reached (status %d)\n", spec.c_str(), status);
    return false;
  }

  drain(survivor);
  drain(survivor_worker);
  shm_pubsub::RecoveryReport report;
  bool recovered;
  if (garbage_only) {
    recovered = topic.collect_garbage() >= 1;
    shm_pubsub::RecoveryReport leftover;
    recovered &= recover_fully(topic, leftover) && leftover.orphans_freed == 0 &&
                 leftover.states_repaired == 0 && leftover.holes_filled == 0 &&
                 leftover.cells_released == 0 && leftover.pins_cleared == 0 &&
                 leftover.slots_reclaimed == 0;
  } else {
    recovered = recover_fully(topic, report);
  }
  drain(survivor);
  drain(survivor_worker);
  const uint32_t free_after = free_blocks(topic);

  bool works = true;
  {
    Topic::Publisher pub(topic);
    for (uint32_t i = 0; i < 2 * Topic::kQueueCapacity; ++i) {
      works &= pub.publish_copy("ok", 3).status == Status::kOk;
      Topic::ReadLoan a, b;
      works &= survivor.take(a) == Status::kOk && a.size() == 3;
      works &= survivor_worker.take(b) == Status::kOk && b.size() == 3;
    }
  }
  const bool conserved =
      free_blocks(topic) == Topic::kBlockCount && free_after == Topic::kBlockCount;
  if (garbage_only) {
    std::printf("%-34s collect_garbage only: recovered=%d free=%u/%u works=%d\n", spec.c_str(),
                recovered, free_after, Topic::kBlockCount, works);
    return recovered && conserved && works;
  }
  std::printf(
      "%-34s recovered=%d free=%u/%u works=%d reclaimed=%u orphans=%u repaired=%u "
      "holes=%u cells=%u pins=%u\n",
      spec.c_str(), recovered, free_after, Topic::kBlockCount, works, report.slots_reclaimed,
      report.orphans_freed, report.states_repaired, report.holes_filled, report.cells_released,
      report.pins_cleared);
  return recovered && conserved && works && report.inconsistencies == 0;
}

// The last member of a non-durable group dies partway through discarding the
// backlog on unsubscribe. Reclaiming it must finish the discard, so a later
// member does not receive messages from before the group emptied.
static bool interrupted_last_leave() {
  ScopedName name("crash_drain");
  shm_pubsub::Options o;
  o.name = name.name;
  Topic topic(o);
  SubscriberOptions worker;
  worker.group = 2;
  const pid_t child = fork();
  if (child == 0) {
    setenv("SHM_PUBSUB_CRASH_AT", "group.drain_after_release:1", 1);
    Topic t(o);
    Topic::Publisher pub(t);
    Topic::Subscriber member(t, worker);
    for (int i = 0; i < 4; ++i) {
      if (pub.publish_copy("old", 3).delivered != 1) _exit(10);
    }
    member.unsubscribe();
    _exit(0);
  }
  int status = 0;
  waitpid(child, &status, 0);
  if (!(WIFSIGNALED(status) && WTERMSIG(status) == SIGKILL)) {
    std::fprintf(stderr, "interrupted_last_leave: point not reached (status %d)\n", status);
    return false;
  }
  topic.collect_garbage();
  shm_pubsub::RecoveryReport report;
  const bool recovered = recover_fully(topic, report);
  const auto snap = topic.snapshot();
  Topic::Subscriber late(topic, worker);
  Topic::ReadLoan loan;
  const Status first = late.take(loan);
  std::printf("interrupted last leave: recovered=%d depth=%llu free=%u/%u take=%s\n", recovered,
              static_cast<unsigned long long>(snap.groups[1].queue_depth), snap.free_blocks,
              Topic::kBlockCount, shm_pubsub::to_string(first));
  return recovered && snap.groups[1].members == 0 && snap.groups[1].queue_depth == 0 &&
         snap.free_blocks == Topic::kBlockCount && first == Status::kWouldBlock;
}

// An at-least-once member dies inside requeue() after the enqueue, so
// reclaiming it requeues the block a second time. A member that already took
// the first copy must not take its own block again: one holder bit cannot
// count two loans, and the carry would land on a dead slot's bit, which
// recover() then drops, freeing the block under the live member.
static bool duplicate_copy_for_holder() {
  ScopedName name("crash_dup");
  shm_pubsub::Options o;
  o.name = name.name;
  o.self_heal = false;
  Topic topic(o);
  SubscriberOptions alo;
  alo.group = 2;
  alo.delivery = shm_pubsub::Delivery::kAtLeastOnce;
  Topic::Subscriber holder(topic, alo);
  const pid_t child = fork();
  if (child == 0) {
    setenv("SHM_PUBSUB_CRASH_AT", "redeliver.after_enqueue:1", 1);
    Topic t(o);
    Topic::Publisher pub(t);
    Topic::Subscriber dying(t, alo);
    if (pub.publish_copy("dup", 3).delivered != 1) _exit(10);
    Topic::ReadLoan loan;
    if (dying.take(loan) != Status::kOk) _exit(11);
    loan.requeue();
    _exit(0);
  }
  int status = 0;
  waitpid(child, &status, 0);
  if (!(WIFSIGNALED(status) && WTERMSIG(status) == SIGKILL)) {
    std::fprintf(stderr, "duplicate_copy_for_holder: point not reached (status %d)\n", status);
    return false;
  }
  Topic::ReadLoan first;
  bool ok = holder.take(first) == Status::kOk && first.size() == 3;
  topic.collect_garbage();
  Topic::ReadLoan second;
  const Status again = holder.take(second);
  shm_pubsub::RecoveryReport report;
  ok &= recover_fully(topic, report);
  const uint32_t free_while_held = free_blocks(topic);
  std::printf("duplicate copy for holder: second take=%s free while held=%u/%u\n",
              shm_pubsub::to_string(again), free_while_held, Topic::kBlockCount);
  ok &= again == Status::kWouldBlock;
  ok &= free_while_held == Topic::kBlockCount - 1;
  first.reset();
  second.reset();
  ok &= recover_fully(topic, report) && free_blocks(topic) == Topic::kBlockCount;
  return ok;
}

// A live member H holds block X while a redelivered copy of X waits in the
// group queue, and a dead member E awaits reclamation. H is parked in a
// child, about to take the copy; the parent then drives the interleaving.
struct DuplicateScene {
  pid_t holder = 0;
  int go = -1;      // parent -> holder: take the copy; then: finish
  int result = -1;  // holder -> parent: status of that take
};

static const char* g_holder_point = nullptr;
static bool g_holder_stops = false;

static int g_holder_stopped = 0;

// Stops once after claiming the copy and once at the point.
static void holder_hook(const char* name) {
  const bool at_point = std::strcmp(name, g_holder_point) == 0;
  if (!g_holder_stops) {
    if (at_point) kill(getpid(), SIGKILL);
    return;
  }
  if ((g_holder_stopped == 0 && std::strcmp(name, "take.after_claim") == 0) ||
      (g_holder_stopped == 1 && at_point)) {
    ++g_holder_stopped;
    raise(SIGSTOP);
  }
}

static pid_t g_resume = 0;
static void resume_while_reclaim_waits(const char* name) {
  if (g_resume && std::strcmp(name, "repair.waiting_for_writers") == 0) {
    kill(g_resume, SIGCONT);
    g_resume = 0;
  }
}

static bool stage_duplicate(Topic& topic, const shm_pubsub::Options& o,
                            const SubscriberOptions& alo, const char* point, bool stops,
                            DuplicateScene& scene) {
  const pid_t dying = fork();
  if (dying == 0) {
    setenv("SHM_PUBSUB_CRASH_AT", "redeliver.after_enqueue:1", 1);
    Topic t(o);
    Topic::Publisher pub(t);
    Topic::Subscriber member(t, alo);
    if (pub.publish_copy("dup", 3).delivered != 1) _exit(10);
    Topic::ReadLoan loan;
    if (member.take(loan) != Status::kOk) _exit(11);
    loan.requeue();
    _exit(0);
  }
  int status = 0;
  waitpid(dying, &status, 0);
  if (!(WIFSIGNALED(status) && WTERMSIG(status) == SIGKILL)) return false;

  int ready[2], go[2], result[2];
  if (pipe(ready) != 0 || pipe(go) != 0 || pipe(result) != 0) return false;
  scene.holder = fork();
  if (scene.holder == 0) {
    prctl(PR_SET_PDEATHSIG, SIGKILL);
    {
      Topic t(o);
      Topic::Subscriber holder(t, alo);
      Topic::ReadLoan first, second;
      char c = holder.take(first) == Status::kOk ? 'r' : 'x';
      if (write(ready[1], &c, 1) != 1 || read(go[0], &c, 1) != 1) _exit(12);
      g_holder_point = point;
      g_holder_stops = stops;
      shm_pubsub::detail::fault_hook() = holder_hook;
      c = static_cast<char>(holder.take(second));
      shm_pubsub::detail::fault_hook() = nullptr;
      if (write(result[1], &c, 1) != 1 || read(go[0], &c, 1) != 1) _exit(13);
    }
    _exit(0);
  }
  char c = 0;
  if (read(ready[0], &c, 1) != 1 || c != 'r') return false;
  // Reclaiming the first dead member queues the copy of X.
  topic.collect_garbage();
  if (topic.snapshot().groups[1].queue_depth != 1) return false;

  const pid_t doomed = fork();
  if (doomed == 0) {
    Topic t(o);
    Topic::Subscriber member(t, alo);
    c = 'e';
    if (write(ready[1], &c, 1) != 1) _exit(14);
    pause();
    _exit(0);
  }
  if (read(ready[0], &c, 1) != 1) return false;
  kill(doomed, SIGKILL);
  waitpid(doomed, nullptr, 0);
  close(ready[0]);
  close(ready[1]);
  close(go[0]);
  close(result[1]);
  scene.go = go[1];
  scene.result = result[0];
  return true;
}

// Reclaiming E waits for H's take to end, because H has the copy's cell
// claimed. H then drops the copy's reference and stops before releasing the
// cell. If the reclaimer takes that cell for one a dead process left behind,
// both sides drop the same reference.
static bool duplicate_drop_vs_reclaim() {
  ScopedName name("crash_dup_race");
  shm_pubsub::Options o;
  o.name = name.name;
  o.self_heal = false;
  Topic topic(o);
  SubscriberOptions alo;
  alo.group = 2;
  alo.delivery = shm_pubsub::Delivery::kAtLeastOnce;
  Topic::Subscriber keeper(topic, alo);
  DuplicateScene scene;
  if (!stage_duplicate(topic, o, alo, "take.duplicate_dropped", true, scene)) {
    std::fprintf(stderr, "duplicate_drop_vs_reclaim: setup failed\n");
    return false;
  }
  char c = 'g';
  int status = 0;
  bool ok = write(scene.go, &c, 1) == 1;
  ok &= waitpid(scene.holder, &status, WUNTRACED) == scene.holder && WIFSTOPPED(status);
  g_resume = scene.holder;
  shm_pubsub::detail::fault_hook() = resume_while_reclaim_waits;
  topic.collect_garbage();
  shm_pubsub::detail::fault_hook() = nullptr;
  const bool interleaved = g_resume == 0;
  ok &= interleaved;
  ok &= waitpid(scene.holder, &status, WUNTRACED) == scene.holder && WIFSTOPPED(status);
  kill(scene.holder, SIGCONT);
  ok &= read(scene.result, &c, 1) == 1;
  const Status again = static_cast<Status>(c);
  topic.collect_garbage();
  shm_pubsub::RecoveryReport report;
  ok &= recover_fully(topic, report);
  const uint32_t free_while_held = free_blocks(topic);
  std::printf(
      "duplicate drop vs reclaim: interleaved=%d take=%s free while held=%u/%u "
      "states repaired=%u inconsistencies=%u\n",
      interleaved, shm_pubsub::to_string(again), free_while_held, Topic::kBlockCount,
      report.states_repaired, report.inconsistencies);
  ok &= again == Status::kWouldBlock && free_while_held == Topic::kBlockCount - 1;
  ok &= report.states_repaired == 0 && report.inconsistencies == 0;
  ok &= write(scene.go, &c, 1) == 1;
  ok &= waitpid(scene.holder, &status, 0) == scene.holder && WIFEXITED(status) &&
        WEXITSTATUS(status) == 0;
  ok &= recover_fully(topic, report) && free_blocks(topic) == Topic::kBlockCount;
  close(scene.go);
  close(scene.result);
  return ok;
}

// H dies while dropping the copy, before or after dropping its reference.
// Recovery must neither leak X nor free it twice, and X must still reach the
// group, because H never finished with it.
static bool duplicate_drop_crash(const char* point) {
  ScopedName name("crash_dup_kill");
  shm_pubsub::Options o;
  o.name = name.name;
  o.self_heal = false;
  Topic topic(o);
  SubscriberOptions alo;
  alo.group = 2;
  alo.delivery = shm_pubsub::Delivery::kAtLeastOnce;
  Topic::Subscriber keeper(topic, alo);
  DuplicateScene scene;
  if (!stage_duplicate(topic, o, alo, point, false, scene)) {
    std::fprintf(stderr, "duplicate_drop_crash %s: setup failed\n", point);
    return false;
  }
  char c = 'g';
  int status = 0;
  bool ok = write(scene.go, &c, 1) == 1;
  ok &= waitpid(scene.holder, &status, 0) == scene.holder && WIFSIGNALED(status) &&
        WTERMSIG(status) == SIGKILL;
  topic.collect_garbage();
  shm_pubsub::RecoveryReport report;
  ok &= recover_fully(topic, report);
  uint32_t delivered = 0;
  Topic::ReadLoan loan;
  while (keeper.take(loan) == Status::kOk) {
    delivered += loan.size() == 3 && std::memcmp(loan.data(), "dup", 3) == 0;
    loan.reset();
  }
  shm_pubsub::RecoveryReport after;
  ok &= recover_fully(topic, after);
  const uint32_t free_after = free_blocks(topic);
  std::printf("duplicate drop crash at %-22s delivered=%u free=%u/%u repaired after drain=%u\n",
              point, delivered, free_after, Topic::kBlockCount, after.states_repaired);
  ok &= delivered >= 1 && free_after == Topic::kBlockCount;
  ok &= after.states_repaired == 0 && after.orphans_freed == 0 && after.inconsistencies == 0;
  close(scene.go);
  close(scene.result);
  return ok;
}

int main() {
  int failures = 0;
  if (!interrupted_last_leave()) ++failures;
  if (!duplicate_copy_for_holder()) ++failures;
  if (!duplicate_drop_vs_reclaim()) ++failures;
  if (!duplicate_drop_crash("take.duplicate_marked")) ++failures;
  if (!duplicate_drop_crash("take.duplicate_dropped")) ++failures;
  for (size_t p = 0; p < shm_pubsub::detail::kFaultPointCount; ++p) {
    const int hits[] = {1, 2, 3, 5};
    for (int hit : hits) {
      if (!run_point(shm_pubsub::detail::kFaultPoints[p], hit, false)) ++failures;
    }
    if (!run_point(shm_pubsub::detail::kFaultPoints[p], 1, true)) ++failures;
  }
  if (failures) std::fprintf(stderr, "crash_matrix_test: %d failing point(s)\n", failures);
  return failures ? 1 : 0;
}
