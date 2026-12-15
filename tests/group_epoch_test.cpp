// A publish that races the last member leaving a group must never reach a
// member of a later incarnation of that group. Each case stops a publisher
// process at a point inside its group delivery, lets the last member leave
// (or kills it), lets a new member join, resumes the publisher and checks
// what the new member receives. Nothing is taken from the group before that
// check, so a stale message cannot be hidden by an early drain.
// Built with SHM_PUBSUB_FAULT_INJECTION.
#include <signal.h>
#include <sys/prctl.h>
#include <sys/wait.h>
#include <unistd.h>

#include <algorithm>
#include <atomic>
#include <chrono>
#include <cstdlib>
#include <cstring>
#include <memory>
#include <string>
#include <thread>

#include "test_util.hpp"

using shm_pubsub::Status;
using shm_pubsub::SubscriberOptions;
using Topic = shm_pubsub::Topic<SmallConfig>;

namespace {

constexpr int kRounds = 20;
constexpr uint32_t kGroup = 1;
constexpr int kOld = 2;

// Points inside a group delivery, in the order a publisher reaches them.
// The last one does not exist before group incarnations were introduced.
const char* const kBeforeReserve = "publish.after_ref";
const char* const kAfterReserve = "queue.after_reserve";
const char* const kAfterRecheck = "group.after_recheck";

SubscriberOptions member_options(bool durable) {
  SubscriberOptions o;
  o.group = kGroup;
  o.durable = durable;
  return o;
}

const char* g_stop_at = nullptr;
void stop_hook(const char* name) {
  if (g_stop_at && std::strcmp(name, g_stop_at) == 0) {
    g_stop_at = nullptr;
    raise(SIGSTOP);
  }
}

// A publisher process stopped inside publish_copy("late").
struct LatePublisher {
  pid_t pid = 0;
  int result = -1;
  bool reached = false;
  Status status = Status::kInvalidArgument;
  uint32_t delivered = 0;
  uint32_t targets = 0;
  uint32_t dropped_oldest = 0;
};

bool start_late(const shm_pubsub::Options& o, const char* point, LatePublisher& late) {
  int result[2];
  if (pipe(result) != 0) return false;
  late.pid = fork();
  if (late.pid == 0) {
    prctl(PR_SET_PDEATHSIG, SIGKILL);
    close(result[0]);
    int32_t out[4] = {-1, 0, 0, 0};
    {
      Topic t(o);
      Topic::Publisher pub(t);
      g_stop_at = point;
      shm_pubsub::detail::fault_hook() = stop_hook;
      const shm_pubsub::PublishResult r = pub.publish_copy("late", 4);
      shm_pubsub::detail::fault_hook() = nullptr;
      out[0] = static_cast<int32_t>(r.status);
      out[1] = static_cast<int32_t>(r.delivered);
      out[2] = static_cast<int32_t>(r.targets);
      out[3] = static_cast<int32_t>(r.dropped_oldest);
    }
    if (write(result[1], out, sizeof(out)) != sizeof(out)) _exit(2);
    _exit(0);
  }
  close(result[1]);
  late.result = result[0];
  int status = 0;
  if (waitpid(late.pid, &status, WUNTRACED) != late.pid) return false;
  late.reached = WIFSTOPPED(status);
  if (!late.reached) {
    close(late.result);
    late.pid = 0;
  }
  return late.reached;
}

bool finish_late(LatePublisher& late) {
  kill(late.pid, SIGCONT);
  int32_t out[4] = {-1, 0, 0, 0};
  const bool got = read(late.result, out, sizeof(out)) == sizeof(out);
  close(late.result);
  int status = 0;
  const bool exited =
      waitpid(late.pid, &status, 0) == late.pid && WIFEXITED(status) && WEXITSTATUS(status) == 0;
  late.status = static_cast<Status>(out[0]);
  late.delivered = static_cast<uint32_t>(out[1]);
  late.targets = static_cast<uint32_t>(out[2]);
  late.dropped_oldest = static_cast<uint32_t>(out[3]);
  late.pid = 0;
  return got && exited;
}

// A group member living in its own process, so that it can be killed.
struct RemoteMember {
  pid_t pid = 0;
};

bool start_remote(const shm_pubsub::Options& o, bool durable, RemoteMember& m) {
  int ready[2];
  if (pipe(ready) != 0) return false;
  m.pid = fork();
  if (m.pid == 0) {
    prctl(PR_SET_PDEATHSIG, SIGKILL);
    Topic t(o);
    Topic::Subscriber s(t, member_options(durable));
    char x = 1;
    if (write(ready[1], &x, 1) != 1) _exit(2);
    pause();
    _exit(0);
  }
  char x = 0;
  const bool ok = read(ready[0], &x, 1) == 1;
  close(ready[0]);
  close(ready[1]);
  return ok;
}

void kill_remote(RemoteMember& m) {
  kill(m.pid, SIGKILL);
  waitpid(m.pid, nullptr, 0);
  m.pid = 0;
}

struct Received {
  int old = 0;
  int late = 0;
  bool ordered = true;  // every old message before the late one, olds in order
  int other = 0;
};

Received take_all(Topic::Subscriber& sub) {
  Received r;
  int next_old = 0;
  for (;;) {
    Topic::ReadLoan loan;
    if (sub.take(loan) != Status::kOk) break;
    const std::string text(loan.data(), loan.size());
    if (text == "late") {
      ++r.late;
    } else if (text.compare(0, 3, "old") == 0) {
      if (r.late || text != "old" + std::to_string(next_old)) r.ordered = false;
      ++next_old;
      ++r.old;
    } else {
      ++r.other;
    }
  }
  return r;
}

enum class Leave { kUnsubscribe, kKilled };

struct Case {
  const char* point;
  bool durable;
  bool join_first;  // the new member joins while the publisher is stopped
  Leave leave;
};

std::string describe(const Case& c) {
  std::string s = c.durable ? "durable     " : "non-durable ";
  s += c.leave == Leave::kUnsubscribe ? "unsubscribe " : "killed      ";
  s += c.join_first ? "join-then-resume " : "resume-then-join ";
  s += c.point;
  return s;
}

struct Tally {
  int rounds = 0;
  int unreached = 0;
  int stale = 0;         // a later member received a message it must not see
  int inconsistent = 0;  // durable: received the late message iff it was reported delivered
  int lost_backlog = 0;  // durable: the backlog of the earlier incarnation went missing
  int leaked = 0;
  int publisher_failed = 0;
};

// One round: member A, two old messages queued for it and never taken, a
// publisher stopped at the point while publishing "late", then A leaves and
// B joins around the publisher's resumption.
void run_round(const Case& c, Tally& t) {
  ++t.rounds;
  ScopedName name("group_epoch");
  shm_pubsub::Options o;
  o.name = name.name;
  o.self_heal = false;
  Topic topic(o);
  std::unique_ptr<Topic::Subscriber> a;
  RemoteMember remote;
  if (c.leave == Leave::kUnsubscribe) {
    a.reset(new Topic::Subscriber(topic, member_options(c.durable)));
  } else if (!start_remote(o, c.durable, remote)) {
    ++t.publisher_failed;
    return;
  }
  {
    Topic::Publisher pub(topic);
    for (int i = 0; i < kOld; ++i) {
      const std::string text = "old" + std::to_string(i);
      if (pub.publish_copy(text.data(), text.size()).delivered != 1) ++t.publisher_failed;
    }
  }

  LatePublisher late;
  if (!start_late(o, c.point, late)) {
    ++t.unreached;
    if (remote.pid) kill_remote(remote);
    return;
  }
  // The last member leaves while the publisher is stopped. A dead member
  // leaves through reclamation; that cannot finish while the stopped
  // publisher has a queue cell reserved, in which case it completes below.
  bool left = true;
  if (c.leave == Leave::kUnsubscribe) {
    a.reset();
  } else {
    kill_remote(remote);
    left = topic.collect_garbage() == 1;
  }
  const bool left_while_stopped = left;
  std::unique_ptr<Topic::Subscriber> b;
  if (c.join_first) b.reset(new Topic::Subscriber(topic, member_options(c.durable)));
  if (!finish_late(late)) ++t.publisher_failed;
  if (!left && topic.collect_garbage() != 1) ++t.publisher_failed;
  if (!b) b.reset(new Topic::Subscriber(topic, member_options(c.durable)));

  const Received r = take_all(*b);
  const bool delivered = late.delivered == 1;
  // B joined while the dead A was still a member: same incarnation, so the
  // backlog is B's as well.
  const bool same_incarnation = c.join_first && !left_while_stopped;
  // The publisher can only have seen A's incarnation after reserving its cell
  // when it got past the recheck before A left.
  const bool recheck_before_leave = std::strcmp(c.point, kAfterRecheck) == 0 || !left_while_stopped;
  bool stale = r.other != 0;
  if (!c.durable && !same_incarnation) {
    stale |= r.old != 0 || r.late != 0;
  } else {
    stale |= r.late != 0 && !recheck_before_leave;
    if (r.late != (delivered ? 1 : 0)) ++t.inconsistent;
    if (r.old != kOld || !r.ordered) ++t.lost_backlog;
  }
  if (stale) ++t.stale;
  b.reset();
  shm_pubsub::RecoveryReport report;
  Status recovered = Status::kBusy;
  for (int i = 0; i < 100 && recovered != Status::kOk; ++i) recovered = topic.recover(&report);
  if (recovered != Status::kOk || free_blocks(topic) != Topic::kBlockCount ||
      report.inconsistencies != 0) {
    ++t.leaked;
  }
}

bool run_case(const Case& c) {
  Tally t;
  for (int i = 0; i < kRounds; ++i) run_round(c, t);
  std::printf(
      "%-62s stale=%d/%d inconsistent=%d lost_backlog=%d leaked=%d unreached=%d "
      "publisher_failed=%d\n",
      describe(c).c_str(), t.stale, t.rounds, t.inconsistent, t.lost_backlog, t.leaked, t.unreached,
      t.publisher_failed);
  return t.stale == 0 && t.inconsistent == 0 && t.lost_backlog == 0 && t.leaked == 0 &&
         t.unreached == 0 && t.publisher_failed == 0;
}

bool settle(Topic& topic, shm_pubsub::RecoveryReport& report) {
  Status s = Status::kBusy;
  for (int i = 0; i < 100 && s != Status::kOk; ++i) {
    s = topic.recover(&report);
    if (s != Status::kOk) std::this_thread::sleep_for(std::chrono::milliseconds(1));
  }
  return s == Status::kOk;
}

const Topic::GroupInfo& group_info(const Topic::Snapshot& snap) { return snap.groups[kGroup - 1]; }

// The last member's leave dies after ending the incarnation, before it
// records where the next one starts. A publisher stopped inside its group
// delivery throughout must withdraw its message, a publish in the meantime
// finds no member, and the member that joins (finishing the close) receives
// nothing from before, except a durable group's backlog.
bool dead_closer(const char* point, bool durable) {
  ScopedName name("group_epoch_close");
  shm_pubsub::Options o;
  o.name = name.name;
  o.self_heal = false;
  Topic topic(o);
  int ready[2], go[2];
  if (pipe(ready) != 0 || pipe(go) != 0) return false;
  const pid_t closer = fork();
  if (closer == 0) {
    prctl(PR_SET_PDEATHSIG, SIGKILL);
    const std::string spec = std::string(point) + ":1";
    setenv("SHM_PUBSUB_CRASH_AT", spec.c_str(), 1);
    Topic t(o);
    Topic::Subscriber a(t, member_options(durable));
    char x = 1;
    if (write(ready[1], &x, 1) != 1 || read(go[0], &x, 1) != 1) _exit(2);
    a.unsubscribe();
    _exit(0);
  }
  char x = 0;
  bool ok = read(ready[0], &x, 1) == 1;
  {
    Topic::Publisher pub(topic);
    for (int i = 0; i < kOld; ++i) {
      const std::string text = "old" + std::to_string(i);
      ok &= pub.publish_copy(text.data(), text.size()).delivered == 1;
    }
  }
  LatePublisher late;
  ok &= start_late(o, kAfterReserve, late);
  ok &= write(go[1], &x, 1) == 1;
  int status = 0;
  ok &= waitpid(closer, &status, 0) == closer && WIFSIGNALED(status) && WTERMSIG(status) == SIGKILL;
  close(ready[0]);
  close(ready[1]);
  close(go[0]);
  close(go[1]);
  const bool memberless = group_info(topic.snapshot()).members == 0;
  Status during = Status::kOk;
  {
    Topic::Publisher pub(topic);
    during = pub.publish_copy("during", 6).status;
  }
  Received r;
  {
    Topic::Subscriber b(topic, member_options(durable));
    if (late.pid) ok &= finish_late(late);
    r = take_all(b);
  }
  const bool reclaimed = topic.collect_garbage() == 1;
  shm_pubsub::RecoveryReport report;
  const bool recovered = settle(topic, report);
  const auto snap = topic.snapshot();
  std::printf(
      "dead closer at %-20s %-11s memberless=%d during=%s late delivered=%u old=%d late=%d "
      "other=%d reclaimed=%d recovered=%d free=%u/%u epoch=%llu\n",
      point, durable ? "durable" : "non-durable", memberless, shm_pubsub::to_string(during),
      late.delivered, r.old, r.late, r.other, reclaimed, recovered, snap.free_blocks,
      Topic::kBlockCount, static_cast<unsigned long long>(group_info(snap).epoch));
  ok &= memberless && during == Status::kNoSubscribers && late.delivered == 0;
  ok &= r.late == 0 && r.other == 0 && r.old == (durable ? kOld : 0) && r.ordered;
  ok &= reclaimed && recovered && report.inconsistencies == 0;
  ok &= snap.free_blocks == Topic::kBlockCount && group_info(snap).epoch == 2;
  return ok;
}

// A reclaimer dies partway through ending the incarnation of a dead last
// member. The joiner finishes the close; whoever reclaims the slot next (the
// joiner's constructor, which lands on it) finishes the reclamation.
bool dead_reclaimer(bool durable) {
  ScopedName name("group_epoch_reclaim");
  shm_pubsub::Options o;
  o.name = name.name;
  o.self_heal = false;
  Topic topic(o);
  RemoteMember a;
  bool ok = start_remote(o, durable, a);
  {
    Topic::Publisher pub(topic);
    for (int i = 0; i < kOld; ++i) {
      const std::string text = "old" + std::to_string(i);
      ok &= pub.publish_copy(text.data(), text.size()).delivered == 1;
    }
  }
  kill_remote(a);
  const pid_t reclaimer = fork();
  if (reclaimer == 0) {
    setenv("SHM_PUBSUB_CRASH_AT", "group.after_close:1", 1);
    Topic t(o);
    t.collect_garbage();
    _exit(0);
  }
  int status = 0;
  ok &= waitpid(reclaimer, &status, 0) == reclaimer && WIFSIGNALED(status) &&
        WTERMSIG(status) == SIGKILL;
  Received r;
  {
    Topic::Subscriber b(topic, member_options(durable));
    r = take_all(b);
  }
  topic.collect_garbage();
  shm_pubsub::RecoveryReport report;
  const bool recovered = settle(topic, report);
  const auto snap = topic.snapshot();
  bool reclaimed = true;
  for (const auto& slot : snap.slots) reclaimed &= slot.state == 0;
  std::printf(
      "dead reclaimer in close   %-11s old=%d late=%d reclaimed=%d recovered=%d free=%u/%u\n",
      durable ? "durable" : "non-durable", r.old, r.late, reclaimed, recovered, snap.free_blocks,
      Topic::kBlockCount);
  ok &= r.old == (durable ? kOld : 0) && r.ordered && r.late == 0 && r.other == 0;
  ok &= reclaimed && recovered && report.inconsistencies == 0;
  ok &= snap.free_blocks == Topic::kBlockCount && group_info(snap).members == 0;
  return ok;
}

// A member of a non-durable group dies while discarding a cell queued for
// an earlier incarnation. Recovery must neither leak nor double-free the
// block, and must not redeliver the stale message, not even at least once.
bool dead_discarder(const char* point, shm_pubsub::Delivery delivery) {
  ScopedName name("group_epoch_discard");
  shm_pubsub::Options o;
  o.name = name.name;
  o.self_heal = false;
  Topic topic(o);
  SubscriberOptions opts = member_options(false);
  opts.delivery = delivery;
  std::unique_ptr<Topic::Subscriber> a(new Topic::Subscriber(topic, opts));
  LatePublisher late;
  bool ok = start_late(o, kAfterRecheck, late);
  a.reset();
  int ready[2], go[2];
  if (pipe(ready) != 0 || pipe(go) != 0) return false;
  const pid_t discarder = fork();
  if (discarder == 0) {
    prctl(PR_SET_PDEATHSIG, SIGKILL);
    const std::string spec = std::string(point) + ":1";
    setenv("SHM_PUBSUB_CRASH_AT", spec.c_str(), 1);
    Topic t(o);
    Topic::Subscriber b(t, opts);
    char x = 1;
    if (write(ready[1], &x, 1) != 1 || read(go[0], &x, 1) != 1) _exit(2);
    Topic::ReadLoan loan;
    b.take(loan);
    _exit(0);
  }
  char x = 0;
  ok &= read(ready[0], &x, 1) == 1;
  if (late.pid) ok &= finish_late(late);
  ok &= late.delivered == 1;
  ok &= write(go[1], &x, 1) == 1;
  int status = 0;
  ok &= waitpid(discarder, &status, 0) == discarder && WIFSIGNALED(status) &&
        WTERMSIG(status) == SIGKILL;
  close(ready[0]);
  close(ready[1]);
  close(go[0]);
  close(go[1]);
  const bool reclaimed = topic.collect_garbage() == 1;
  shm_pubsub::RecoveryReport report;
  const bool recovered = settle(topic, report);
  Received r;
  {
    Topic::Subscriber c(topic, opts);
    r = take_all(c);
  }
  shm_pubsub::RecoveryReport after;
  const bool settled = settle(topic, after);
  const auto snap = topic.snapshot();
  std::printf(
      "dead discarder at %-19s %-13s late=%d reclaimed=%d recovered=%d free=%u/%u "
      "repaired after=%u\n",
      point, delivery == shm_pubsub::Delivery::kAtLeastOnce ? "at-least-once" : "at-most-once",
      r.late, reclaimed, recovered && settled, snap.free_blocks, Topic::kBlockCount,
      after.states_repaired + after.orphans_freed);
  ok &= r.late == 0 && r.other == 0 && reclaimed && recovered && settled;
  ok &= report.inconsistencies == 0 && after.inconsistencies == 0;
  ok &= after.states_repaired == 0 && after.orphans_freed == 0;
  ok &= snap.free_blocks == Topic::kBlockCount;
  return ok;
}

// Free-running version of the race: the only member leaves and rejoins in a
// loop while a publisher thread publishes numbered messages. Non-durable: a
// message whose publish returned before the member began to rejoin was
// published to an earlier incarnation and must not arrive. Durable: exactly
// the messages reported delivered arrive, each once.
bool toggle_stress(bool durable) {
  ScopedName name("group_epoch_stress");
  shm_pubsub::Options o;
  o.name = name.name;
  o.self_heal = false;
  Topic topic(o);
  constexpr uint32_t kMessages = 20000;
  std::unique_ptr<std::atomic<uint8_t>[]> delivered(new std::atomic<uint8_t>[kMessages]);
  for (uint32_t n = 0; n < kMessages; ++n) delivered[n].store(0);
  std::unique_ptr<std::atomic<uint8_t>[]> received(new std::atomic<uint8_t>[kMessages]);
  for (uint32_t n = 0; n < kMessages; ++n) received[n].store(0);
  std::atomic<int64_t> completed{-1};
  std::atomic<bool> done{false};
  Topic::Subscriber member(topic, member_options(durable));
  std::thread publisher([&] {
    Topic::Publisher pub(topic);
    for (uint32_t n = 0; n < kMessages; ++n) {
      if (pub.publish_copy(&n, sizeof(n)).delivered == 1) delivered[n].store(1);
      completed.store(n);
    }
    done.store(true);
  });
  int stale = 0, duplicate = 0, rounds = 0;
  auto take_one = [&](int64_t stale_upto) {
    Topic::ReadLoan loan;
    if (member.take(loan) != Status::kOk) return;
    uint32_t n = 0;
    std::memcpy(&n, loan.data(), sizeof(n));
    loan.reset();
    if (n >= kMessages) return;
    if (received[n].exchange(1)) ++duplicate;
    if (static_cast<int64_t>(n) <= stale_upto) ++stale;
  };
  while (!done.load()) {
    member.unsubscribe();
    const int64_t before_join = completed.load();
    member.subscribe();
    ++rounds;
    // Stay in this incarnation until a few publishes have completed, so that
    // every incarnation is offered messages whatever the scheduling.
    while (!done.load() && completed.load() < before_join + 4) take_one(durable ? -1 : before_join);
    for (int i = 0; i < 4; ++i) take_one(durable ? -1 : before_join);
  }
  publisher.join();
  for (int i = 0; i < 2 * static_cast<int>(Topic::kQueueCapacity); ++i) take_one(-1);
  int mismatched = 0;
  uint32_t got = 0;
  for (uint32_t n = 0; n < kMessages; ++n) {
    got += received[n].load();
    if (durable ? received[n].load() != delivered[n].load()
                : received[n].load() && !delivered[n].load()) {
      ++mismatched;
    }
  }
  uint32_t accepted = 0;
  for (uint32_t n = 0; n < kMessages; ++n) accepted += delivered[n].load();
  std::printf(
      "toggle stress %-11s rounds=%d delivered=%u received=%u stale=%d duplicate=%d "
      "mismatched=%d\n",
      durable ? "durable" : "non-durable", rounds, accepted, got, stale, duplicate, mismatched);
  return stale == 0 && duplicate == 0 && mismatched == 0;
}

std::string take_text(Topic::Subscriber& sub) {
  std::string got;
  for (;;) {
    Topic::ReadLoan loan;
    if (sub.take(loan) != Status::kOk) return got;
    got.append(loan.data(), loan.size());
  }
}

long ms_since(std::chrono::steady_clock::time_point t) {
  return static_cast<long>(
      std::chrono::duration_cast<std::chrono::milliseconds>(std::chrono::steady_clock::now() - t)
          .count());
}

// kDropOldest scenarios of a publisher stopped at a point while the last
// member leaves and rejoins. Nothing is taken before the stopped publisher
// resumes, so a durable backlog that it wrongly evicts shows up as missing.
enum class DropScenario {
  // Durable or not: the queue holds A, B, C, D of the earlier incarnation and
  // the publisher stopped after marking A, before confirming its epoch.
  kBacklogMarked,
  // The publisher confirmed its epoch before the leave: its eviction of A
  // took effect while the earlier incarnation was open.
  kBacklogConfirmed,
  // Stopped before its group delivery; the new incarnation gets A, B, C (and
  // D once the publisher has resumed), or A, B, C, D after it resumed.
  kNewThenResume,
  kResumeThenNew,
  // As kNewThenResume, but stopped after its epoch pre-check passed and
  // before it reserved: it reserves behind A, B, C and leaves a tombstone
  // there, which takes a cell of capacity, so D evicts A.
  kPreCheckedThenNew,
  // A cell reserved before the leave and withdrawn after it leaves a
  // tombstone at the head; A, B, C, D follow.
  kTombstoneAtHead,
};

const char* scenario_name(DropScenario s) {
  switch (s) {
    case DropScenario::kBacklogMarked:
      return "backlog, stopped after mark";
    case DropScenario::kBacklogConfirmed:
      return "backlog, stopped after confirm";
    case DropScenario::kNewThenResume:
      return "ABC, resume, D";
    case DropScenario::kResumeThenNew:
      return "resume, ABCD";
    case DropScenario::kPreCheckedThenNew:
      return "pre-checked, ABC, resume, D";
    case DropScenario::kTombstoneAtHead:
      return "tombstone at head, ABCD";
  }
  return "";
}

bool drop_oldest_scenario(DropScenario scenario, bool durable) {
  const bool backlog =
      scenario == DropScenario::kBacklogMarked || scenario == DropScenario::kBacklogConfirmed;
  const char* point = scenario == DropScenario::kBacklogMarked       ? "drop_oldest.before_claim"
                      : scenario == DropScenario::kBacklogConfirmed  ? "drop_oldest.after_confirm"
                      : scenario == DropScenario::kTombstoneAtHead   ? kAfterReserve
                      : scenario == DropScenario::kPreCheckedThenNew ? "queue.before_reserve"
                                                                     : kBeforeReserve;
  // The new member's expected view, and whether the stopped publish ends
  // delivered and with A evicted.
  std::string expected = "ABCD";
  bool late_delivered = false;
  uint32_t late_evicted = 0;
  uint32_t new_evicted = 0;
  if (scenario == DropScenario::kPreCheckedThenNew) {
    expected = "BCD";
    new_evicted = 1;
  } else if (scenario == DropScenario::kBacklogConfirmed) {
    late_evicted = 1;
    late_delivered = durable;
    expected = durable ? "BCDlate" : "";
  } else if (backlog && !durable) {
    expected = "";  // the earlier incarnation's messages are discarded
  }
  int wrong_view = 0, wrong_result = 0, wrong_stats = 0, failed = 0;
  for (int i = 0; i < kRounds; ++i) {
    ScopedName name("group_epoch_drop");
    shm_pubsub::Options o;
    o.name = name.name;
    o.self_heal = i % 2 == 1;
    Topic topic(o);
    SubscriberOptions so = member_options(durable);
    so.overflow = shm_pubsub::Overflow::kDropOldest;
    Topic::Subscriber member(topic, so);
    Topic::Publisher pub(topic);
    uint32_t dropped_by_new = 0;
    auto publish = [&](const char* text) {
      for (; *text; ++text) {
        const shm_pubsub::PublishResult r = pub.publish_copy(text, 1);
        if (r.delivered != 1) ++failed;
        dropped_by_new += r.dropped_oldest;
      }
    };
    if (backlog) publish("ABCD");
    LatePublisher late;
    if (!start_late(o, point, late)) {
      ++failed;
      continue;
    }
    member.unsubscribe();
    member.subscribe();
    const bool new_first =
        scenario == DropScenario::kNewThenResume || scenario == DropScenario::kPreCheckedThenNew;
    if (new_first) publish("ABC");
    if (!finish_late(late)) ++failed;
    if (new_first) publish("D");
    if (scenario == DropScenario::kResumeThenNew || scenario == DropScenario::kTombstoneAtHead) {
      publish("ABCD");
    }
    const uint64_t group_dropped = group_info(topic.snapshot()).dropped_oldest;
    if (take_text(member) != expected) ++wrong_view;
    if (late.delivered != (late_delivered ? 1u : 0u) ||
        late.targets != (late_delivered ? 1u : 0u) || late.dropped_oldest != late_evicted ||
        late.status != (late_delivered ? Status::kOk : Status::kNoSubscribers)) {
      ++wrong_result;
    }
    if (dropped_by_new != new_evicted || group_dropped != late_evicted + new_evicted) {
      ++wrong_stats;
    }
    if (free_blocks(topic) != Topic::kBlockCount) ++failed;
  }
  std::printf("drop-oldest %-31s %-11s wrong_view=%d/%d wrong_result=%d wrong_stats=%d failed=%d\n",
              scenario_name(scenario), durable ? "durable" : "non-durable", wrong_view, kRounds,
              wrong_result, wrong_stats, failed);
  return wrong_view == 0 && wrong_result == 0 && wrong_stats == 0 && failed == 0;
}

// Durable or not, the queue holds A, B, C, D. Publisher X evicts A and stops
// before writing its message; Y writes E into the freed cell; X resumes. In
// the same incarnation kDropOldest retries, so this one publish evicts A and
// B. If the last member left and rejoined first, a durable X (bound by its
// eviction) is dropped as newest, kQueueFull; a non-durable X is withdrawn.
bool double_eviction(bool same_epoch, bool durable) {
  std::string expected = "CDElate";
  uint32_t late_evicted = 2;
  Status late_status = Status::kOk;
  if (!same_epoch) {
    late_evicted = 1;
    expected = durable ? "BCDE" : "";
    late_status = durable ? Status::kQueueFull : Status::kNoSubscribers;
  }
  const uint32_t late_targets = same_epoch || durable ? 1 : 0;
  const uint32_t late_delivered = same_epoch ? 1 : 0;
  int wrong_view = 0, wrong_result = 0, wrong_stats = 0, failed = 0;
  for (int i = 0; i < kRounds; ++i) {
    ScopedName name("group_epoch_double");
    shm_pubsub::Options o;
    o.name = name.name;
    o.self_heal = i % 2 == 1;
    Topic topic(o);
    SubscriberOptions so = member_options(durable);
    so.overflow = shm_pubsub::Overflow::kDropOldest;
    Topic::Subscriber member(topic, so);
    Topic::Publisher pub(topic);
    for (const char* t = "ABCD"; *t; ++t) {
      if (pub.publish_copy(t, 1).delivered != 1) ++failed;
    }
    LatePublisher late;
    if (!start_late(o, "drop_oldest.after_release_cell", late)) {
      ++failed;
      continue;
    }
    const shm_pubsub::PublishResult e = pub.publish_copy("E", 1);
    if (e.delivered != 1 || e.dropped_oldest != 0) ++failed;
    if (!same_epoch) {
      member.unsubscribe();
      member.subscribe();
    }
    if (!finish_late(late)) ++failed;
    const Topic::GroupInfo g = group_info(topic.snapshot());
    if (take_text(member) != expected) ++wrong_view;
    if (late.status != late_status || late.targets != late_targets ||
        late.delivered != late_delivered || late.dropped_oldest != late_evicted) {
      ++wrong_result;
    }
    const uint64_t newest = !same_epoch && durable ? 1 : 0;
    if (g.dropped_oldest != late_evicted || g.dropped_newest != newest) ++wrong_stats;
    if (free_blocks(topic) != Topic::kBlockCount) ++failed;
  }
  std::printf(
      "double eviction %-13s %-11s wrong_view=%d/%d wrong_result=%d wrong_stats=%d failed=%d\n",
      same_epoch ? "same epoch" : "epoch changed", durable ? "durable" : "non-durable", wrong_view,
      kRounds, wrong_result, wrong_stats, failed);
  return wrong_view == 0 && wrong_result == 0 && wrong_stats == 0 && failed == 0;
}

// The publisher of the earlier incarnation stopped after marking the head
// dies there: readers stall behind the mark until collect_garbage() or
// recover() restores the cell, and the durable backlog is intact.
bool dead_evictor(const char* point, bool durable, bool via_recover) {
  ScopedName name("group_epoch_dead_evictor");
  shm_pubsub::Options o;
  o.name = name.name;
  o.self_heal = false;
  Topic topic(o);
  SubscriberOptions so = member_options(durable);
  so.overflow = shm_pubsub::Overflow::kDropOldest;
  Topic::Subscriber member(topic, so);
  {
    Topic::Publisher pub(topic);
    for (const char* t = "ABCD"; *t; ++t) pub.publish_copy(t, 1);
  }
  LatePublisher late;
  if (!start_late(o, point, late)) return false;
  member.unsubscribe();
  member.subscribe();
  // After the claim the eviction has happened: A is gone, the rest flows.
  const bool claimed = std::strcmp(point, "drop_oldest.after_claim") == 0;
  bool stalled = true;
  if (!claimed) {
    Topic::ReadLoan loan;
    stalled = member.take(loan) == Status::kWouldBlock;
  }
  kill(late.pid, SIGKILL);
  waitpid(late.pid, nullptr, 0);
  close(late.result);
  shm_pubsub::RecoveryReport report;
  bool recovered = true;
  uint32_t reclaimed = 1;
  if (via_recover) {
    recovered = settle(topic, report);
  } else {
    reclaimed = topic.collect_garbage();
  }
  const std::string got = take_text(member);
  recovered &= settle(topic, report);
  const std::string expected = !durable ? "" : claimed ? "BCD" : "ABCD";
  const bool ok = stalled && reclaimed == 1 && got == expected && recovered &&
                  report.inconsistencies == 0 && free_blocks(topic) == Topic::kBlockCount;
  std::printf(
      "dead evictor at %-26s %-11s via %-15s stalled=%d reclaimed=%u got=%s recovered=%d "
      "free=%u/%u\n",
      point, durable ? "durable" : "non-durable", via_recover ? "recover" : "collect_garbage",
      stalled, reclaimed, got.c_str(), recovered, free_blocks(topic), Topic::kBlockCount);
  return ok;
}

constexpr long kPromptMs = 150;
constexpr auto kLongWait = std::chrono::milliseconds(350);

// A reader waits behind a cell whose publisher was stopped after reserving
// it; the new incarnation's A is committed after that cell. When the
// publisher resumes and withdraws, the reader must be woken for A, without
// self-heal polling to rescue it.
bool wake_after_withdrawal(bool durable) {
  int slow = 0, failed = 0;
  long worst = 0;
  for (int i = 0; i < 10; ++i) {
    ScopedName name("group_epoch_wake_reader");
    shm_pubsub::Options o;
    o.name = name.name;
    o.self_heal = false;
    Topic topic(o);
    Topic::Subscriber member(topic, member_options(durable));
    LatePublisher late;
    if (!start_late(o, kAfterReserve, late)) {
      ++failed;
      continue;
    }
    member.unsubscribe();
    member.subscribe();
    Topic::Publisher pub(topic);
    if (pub.publish_copy("A", 1).delivered != 1) ++failed;
    std::atomic<bool> waiting{false};
    std::string got;
    std::thread reader([&] {
      Topic::ReadLoan loan;
      waiting.store(true);
      if (member.wait_take(loan, kLongWait) == Status::kOk) got.assign(loan.data(), loan.size());
    });
    while (!waiting.load()) std::this_thread::yield();
    std::this_thread::sleep_for(std::chrono::milliseconds(40));
    const auto resumed = std::chrono::steady_clock::now();
    if (!finish_late(late)) ++failed;
    reader.join();
    const long ms = ms_since(resumed);
    worst = std::max(worst, ms);
    if (got != "A" || ms >= kPromptMs) ++slow;
    if (late.status != Status::kNoSubscribers) ++failed;
  }
  std::printf("reader wake after withdrawal %-11s slow=%d/10 worst_ms=%ld failed=%d\n",
              durable ? "durable" : "non-durable", slow, worst, failed);
  return slow == 0 && failed == 0;
}

// A kBlock publisher waits for room in a full group; the last member then
// leaves (or dies and is reclaimed). The publisher must return at once, with
// the message withdrawn rather than timed out.
bool wake_blocked_on_close(bool durable, Leave leave) {
  int slow = 0, wrong_result = 0, failed = 0;
  long worst = 0;
  for (int i = 0; i < 10; ++i) {
    ScopedName name("group_epoch_wake_blocked");
    shm_pubsub::Options o;
    o.name = name.name;
    o.self_heal = false;
    o.block_timeout = kLongWait;
    Topic topic(o);
    SubscriberOptions so = member_options(durable);
    so.overflow = shm_pubsub::Overflow::kBlock;
    std::unique_ptr<Topic::Subscriber> member;
    pid_t remote = 0;
    if (leave == Leave::kUnsubscribe) {
      member.reset(new Topic::Subscriber(topic, so));
    } else {
      int ready[2];
      if (pipe(ready) != 0) return false;
      remote = fork();
      if (remote == 0) {
        prctl(PR_SET_PDEATHSIG, SIGKILL);
        Topic t(o);
        Topic::Subscriber s(t, so);
        char x = 1;
        if (write(ready[1], &x, 1) != 1) _exit(2);
        pause();
        _exit(0);
      }
      char x = 0;
      if (read(ready[0], &x, 1) != 1) ++failed;
      close(ready[0]);
      close(ready[1]);
    }
    Topic::Publisher filler(topic);
    for (uint32_t k = 0; k < Topic::kQueueCapacity; ++k) {
      if (filler.publish_copy("f", 1).delivered != 1) ++failed;
    }
    std::atomic<bool> started{false};
    shm_pubsub::PublishResult r = {Status::kInvalidArgument, 0, 0, 0};
    std::thread blocked([&] {
      Topic::Publisher pub(topic);
      started.store(true);
      r = pub.publish_copy("X", 1);
    });
    while (!started.load()) std::this_thread::yield();
    std::this_thread::sleep_for(std::chrono::milliseconds(40));
    const auto left = std::chrono::steady_clock::now();
    if (member) {
      member->unsubscribe();
    } else {
      kill(remote, SIGKILL);
      waitpid(remote, nullptr, 0);
      if (topic.collect_garbage() != 1) ++failed;
    }
    blocked.join();
    const long ms = ms_since(left);
    worst = std::max(worst, ms);
    if (ms >= kPromptMs) ++slow;
    if (r.status != Status::kNoSubscribers || r.targets != 0 || r.delivered != 0) ++wrong_result;
  }
  std::printf(
      "blocked publisher wake on close %-11s %-11s slow=%d/10 worst_ms=%ld "
      "wrong_result=%d failed=%d\n",
      durable ? "durable" : "non-durable", leave == Leave::kUnsubscribe ? "unsubscribe" : "killed",
      slow, worst, wrong_result, failed);
  return slow == 0 && wrong_result == 0 && failed == 0;
}

}  // namespace

int main() {
  int failures = 0;
  const DropScenario scenarios[] = {
      DropScenario::kBacklogMarked,     DropScenario::kBacklogConfirmed,
      DropScenario::kNewThenResume,     DropScenario::kResumeThenNew,
      DropScenario::kPreCheckedThenNew, DropScenario::kTombstoneAtHead};
  for (DropScenario scenario : scenarios) {
    if (!drop_oldest_scenario(scenario, false)) ++failures;
    if (!drop_oldest_scenario(scenario, true)) ++failures;
  }
  for (int same_epoch = 1; same_epoch >= 0; --same_epoch) {
    if (!double_eviction(same_epoch == 1, false)) ++failures;
    if (!double_eviction(same_epoch == 1, true)) ++failures;
  }
  const char* const evict_points[] = {"drop_oldest.before_claim", "drop_oldest.after_confirm",
                                      "drop_oldest.after_claim"};
  for (const char* point : evict_points) {
    for (int via_recover = 0; via_recover < 2; ++via_recover) {
      if (!dead_evictor(point, false, via_recover == 1)) ++failures;
      if (!dead_evictor(point, true, via_recover == 1)) ++failures;
    }
  }
  for (int durable = 0; durable < 2; ++durable) {
    if (!wake_after_withdrawal(durable == 1)) ++failures;
    if (!wake_blocked_on_close(durable == 1, Leave::kUnsubscribe)) ++failures;
    if (!wake_blocked_on_close(durable == 1, Leave::kKilled)) ++failures;
  }
  if (!toggle_stress(false)) ++failures;
  if (!toggle_stress(true)) ++failures;
  const char* const close_points[] = {"group.after_close", "group.before_reopen"};
  for (const char* point : close_points) {
    if (!dead_closer(point, false)) ++failures;
    if (!dead_closer(point, true)) ++failures;
  }
  if (!dead_reclaimer(false)) ++failures;
  if (!dead_reclaimer(true)) ++failures;
  const char* const discard_points[] = {"take.stale_marked", "take.stale_released"};
  for (const char* point : discard_points) {
    if (!dead_discarder(point, shm_pubsub::Delivery::kAtMostOnce)) ++failures;
    if (!dead_discarder(point, shm_pubsub::Delivery::kAtLeastOnce)) ++failures;
  }
  const char* const points[] = {kBeforeReserve, kAfterReserve, kAfterRecheck};
  for (const char* point : points) {
    for (int durable = 0; durable < 2; ++durable) {
      for (int killed = 0; killed < 2; ++killed) {
        for (int join_first = 0; join_first < 2; ++join_first) {
          const Case c = {point, durable == 1, join_first == 1,
                          killed ? Leave::kKilled : Leave::kUnsubscribe};
          if (!run_case(c)) ++failures;
        }
      }
    }
  }
  if (failures) std::fprintf(stderr, "group_epoch_test: %d failing case(s)\n", failures);
  return failures ? 1 : 0;
}
