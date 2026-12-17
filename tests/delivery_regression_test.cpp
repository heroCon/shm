// Delivery and recovery regressions: a full at-least-once queue must not drop a
// message a dead member still holds, including when collect_garbage() falls
// through to recover(). Built with SHM_PUBSUB_FAULT_INJECTION.
#include <dirent.h>
#include <fcntl.h>
#include <poll.h>
#include <signal.h>
#include <sys/stat.h>
#include <sys/wait.h>
#include <unistd.h>

#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <string>

#include "test_util.hpp"

using shm_pubsub::Delivery;
using shm_pubsub::Status;
using shm_pubsub::SubscriberOptions;
using Topic = shm_pubsub::Topic<SmallConfig>;

namespace {

SubscriberOptions group_options(bool durable = true) {
  SubscriberOptions w;
  w.group = 1;
  w.delivery = Delivery::kAtLeastOnce;
  w.durable = durable;
  return w;
}

void require_exit(bool ok) {
  if (!ok) std::exit(2);
}

void send(Topic::Publisher& pub, char c) {
  require_exit(pub.publish_copy(&c, 1).status == Status::kOk);
}

std::string read_all(Topic::Subscriber& sub) {
  std::string got;
  sub.drain([&](const Topic::ReadLoan& loan) { got += *loan.data(); });
  return got;
}

void wait_kill(pid_t child) {
  int status = 0;
  require_exit(child > 0 && waitpid(child, &status, 0) == child && WIFSIGNALED(status) &&
               WTERMSIG(status) == SIGKILL);
}

bool same_messages(const std::string& got, const std::string& expected) {
  return got.find_first_not_of(expected) == std::string::npos &&
         expected.find_first_not_of(got) == std::string::npos;
}

// The consumer dies at take.after_claim, before the queue reference becomes
// a holder bit. Both recovery entries must return the claimed message and
// must not count it as dropped_newest, including when the queue is full.
void claimed_queue(bool full, bool direct, const char* tag) {
  ScopedName name(tag);
  shm_pubsub::Options o;
  o.name = name.name;
  o.unlink_on_destroy = false;
  Topic topic(o);
  Topic::Subscriber survivor(topic, group_options());
  Topic::Publisher pub(topic);
  for (char c : std::string(full ? "ABCD" : "AB")) send(pub, c);
  const pid_t child = fork();
  require_exit(child >= 0);
  if (child == 0) {
    setenv("SHM_PUBSUB_CRASH_AT", "take.after_claim:1", 1);
    Topic other(o);
    Topic::Subscriber victim(other, group_options());
    Topic::ReadLoan loan;
    victim.take(loan);
    _exit(3);
  }
  wait_kill(child);
  if (direct) {
    topic.recover();
  } else {
    topic.collect_garbage();
  }
  std::string got = read_all(survivor);
  for (int i = 0; i < 2; ++i) {
    topic.collect_garbage();
    CHECK(topic.recover() == Status::kOk);
    got += read_all(survivor);
  }
  const std::string expected = full ? "ABCD" : "AB";
  const auto snap = topic.snapshot();
  const auto* g = snap.group(1);
  CHECK(g != nullptr);
  CHECK(same_messages(got, expected));
  CHECK(g->dropped_newest == 0);
  CHECK(g->dead_lettered == 0);
  CHECK(snap.free_blocks == Topic::kBlockCount);
  if (!same_messages(got, expected) || (g && g->dropped_newest != 0)) {
    std::fprintf(stderr, "claimed full=%d direct=%d got=%s dropped_newest=%llu free=%u\n", full,
                 direct, got.c_str(), static_cast<unsigned long long>(g ? g->dropped_newest : 0),
                 snap.free_blocks);
  }
}

// `direct` calls recover() while the queue is still full. The hold must
// survive that call; draining and retrying then returns the message.
void held_queue(bool full, bool direct, const char* tag) {
  ScopedName name(tag);
  shm_pubsub::Options o;
  o.name = name.name;
  o.unlink_on_destroy = false;
  Topic topic(o);
  Topic::Subscriber survivor(topic, group_options());
  Topic::Publisher pub(topic);
  for (char c : std::string(full ? "ABCD" : "AB")) send(pub, c);
  const pid_t child = fork();
  require_exit(child >= 0);
  if (child == 0) {
    Topic other(o);
    Topic::Subscriber victim(other, group_options());
    Topic::ReadLoan loan;
    if (victim.take(loan) != Status::kOk || *loan.data() != 'A') _exit(2);
    kill(getpid(), SIGKILL);
    _exit(3);
  }
  wait_kill(child);
  if (full) send(pub, 'E');
  if (direct) {
    topic.recover();
  } else {
    topic.collect_garbage();
  }
  std::string got = read_all(survivor);
  for (int i = 0; i < 2; ++i) {
    topic.collect_garbage();
    CHECK(topic.recover() == Status::kOk);
    got += read_all(survivor);
  }
  const std::string expected = full ? "ABCDE" : "AB";
  const auto snap = topic.snapshot();
  const auto* g = snap.group(1);
  CHECK(g != nullptr);
  CHECK(same_messages(got, expected));
  CHECK(g->dropped_newest == 0);
  CHECK(g->dead_lettered == 0);
  CHECK(snap.free_blocks == Topic::kBlockCount);
  if (g_failures) {
    std::fprintf(stderr, "held full=%d direct=%d got=%s dropped_newest=%llu free=%u\n", full,
                 direct, got.c_str(), static_cast<unsigned long long>(g->dropped_newest),
                 snap.free_blocks);
  }
}

// A dead publisher forces collect_garbage() into recover() while a dead
// member still holds A and the group queue is full. The repair must not
// free A.
void held_full_gc_repair() {
  ScopedName name("held_gc_repair");
  shm_pubsub::Options o;
  o.name = name.name;
  o.unlink_on_destroy = false;
  o.self_heal = false;
  Topic topic(o);
  Topic::Subscriber survivor(topic, group_options());
  Topic::Publisher pub(topic);
  send(pub, 'A');
  const pid_t holder = fork();
  require_exit(holder >= 0);
  if (holder == 0) {
    Topic other(o);
    Topic::Subscriber victim(other, group_options());
    Topic::ReadLoan loan;
    if (victim.take(loan) != Status::kOk || *loan.data() != 'A') _exit(2);
    kill(getpid(), SIGKILL);
    _exit(3);
  }
  wait_kill(holder);
  for (char c : std::string("BCDE")) send(pub, c);
  const pid_t publisher = fork();
  require_exit(publisher >= 0);
  if (publisher == 0) {
    setenv("SHM_PUBSUB_CRASH_AT", "publish.after_ref:1", 1);
    Topic other(o);
    Topic::Publisher crashing(other);
    crashing.publish_copy("Z", 1);
    _exit(0);
  }
  wait_kill(publisher);
  topic.collect_garbage();
  std::string got = read_all(survivor);
  for (int i = 0; i < 4; ++i) {
    topic.collect_garbage();
    CHECK(topic.recover() == Status::kOk);
    got += read_all(survivor);
  }
  CHECK(got.find('A') != std::string::npos);
  CHECK(got.find('B') != std::string::npos);
  CHECK(got.find('C') != std::string::npos);
  CHECK(got.find('D') != std::string::npos);
  CHECK(got.find('E') != std::string::npos);
  const auto snap = topic.snapshot();
  const auto* g = snap.group(1);
  CHECK(g != nullptr && g->dropped_newest == 0);
  CHECK(snap.free_blocks == Topic::kBlockCount);
  if (g_failures) {
    std::fprintf(stderr, "held gc repair got=%s free=%u\n", got.c_str(), snap.free_blocks);
  }
}

// No loans. After the name is removed and created again, a subscriber on the
// topic that still maps the old object must stay live, and garbage collection
// on that mapping must not reclaim it.
void broadcast_recreate(bool recreate, const char* tag) {
  ScopedName name(tag);
  shm_pubsub::Options o;
  o.name = name.name;
  o.unlink_on_destroy = false;
  Topic attached(o);
  if (recreate) {
    shm_pubsub::Options cleanup = o;
    cleanup.unlink_on_destroy = true;
    Topic exiting(cleanup);
  }
  shm_pubsub::Options current_options = o;
  current_options.unlink_on_destroy = true;
  Topic current(current_options);
  Topic::Subscriber sub(attached);
  const bool live = attached.snapshot().slots.at(sub.slot()).live;
  const size_t reclaimed = attached.collect_garbage();
  CHECK(live);
  CHECK(reclaimed == 0);
  if (!live || reclaimed != 0) {
    std::fprintf(stderr, "broadcast recreate=%d live=%d reclaimed=%zu\n", recreate, live,
                 reclaimed);
  }
  (void)current;
}

// Every descriptor on the shared-memory filesystem has close-on-exec. The
// count of those descriptors is written to `count` when it is not null.
bool shm_fds_are_cloexec(const char* name, int* count) {
  const int probe = shm_open(name, O_RDWR, 0);
  if (probe < 0) return false;
  struct stat shm {};
  if (fstat(probe, &shm) != 0) {
    close(probe);
    return false;
  }
  close(probe);
  DIR* dir = opendir("/proc/self/fd");
  if (dir == nullptr) return false;
  const int self = dirfd(dir);
  int seen = 0;
  bool ok = true;
  while (const dirent* ent = readdir(dir)) {
    if (ent->d_name[0] == '.') continue;
    char* end = nullptr;
    const long fd = std::strtol(ent->d_name, &end, 10);
    if (end == ent->d_name || fd < 0 || fd == self) continue;
    struct stat st {};
    if (fstat(static_cast<int>(fd), &st) != 0) continue;
    if (st.st_dev != shm.st_dev) continue;
    ++seen;
    const int flags = fcntl(static_cast<int>(fd), F_GETFD);
    if (flags < 0 || (flags & FD_CLOEXEC) == 0) ok = false;
  }
  closedir(dir);
  if (count) *count = seen;
  return ok && seen > 0;
}

// The fallback descriptor is the one taken when the name no longer refers to
// the mapped object. It must be close-on-exec, so after exec the sleeper does
// not still hold the slot lock.
void broadcast_cloexec() {
  ScopedName name("broadcast_cloexec");
  shm_pubsub::Options o;
  o.name = name.name;
  o.unlink_on_destroy = false;
  Topic attached(o);
  {
    shm_pubsub::Options cleanup = o;
    cleanup.unlink_on_destroy = true;
    Topic exiting(cleanup);
  }
  shm_pubsub::Options current_options = o;
  current_options.unlink_on_destroy = true;
  Topic current(current_options);

  int up[2];
  int down[2];
  require_exit(pipe(up) == 0 && pipe(down) == 0);
  require_exit(fcntl(up[0], F_SETFD, FD_CLOEXEC) == 0 && fcntl(up[1], F_SETFD, FD_CLOEXEC) == 0 &&
               fcntl(down[0], F_SETFD, FD_CLOEXEC) == 0 &&
               fcntl(down[1], F_SETFD, FD_CLOEXEC) == 0);
  const pid_t pid = fork();
  require_exit(pid >= 0);
  if (pid == 0) {
    close(up[0]);
    close(down[1]);
    try {
      Topic::Subscriber sub(attached);
      int count = 0;
      const char report[2] = {
          static_cast<char>(shm_fds_are_cloexec(name.name.c_str(), &count) ? 1 : 0),
          static_cast<char>(count)};
      if (write(up[1], report, 2) == 2) {
        char go = 0;
        if (read(down[0], &go, 1) == 1) {
          execl("/bin/sleep", "sleep", "30", static_cast<char*>(nullptr));
        }
      }
    } catch (...) {
    }
    _exit(127);
  }
  close(up[1]);
  close(down[0]);
  char report[2] = {};
  pollfd pfd{};
  pfd.fd = up[0];
  pfd.events = POLLIN;
  if (poll(&pfd, 1, 2000) == 1) {
    if (read(up[0], report, 2) != 2) report[0] = report[1] = 0;
  }
  close(up[0]);
  bool live = false;
  if (report[0]) {
    const auto snap = attached.snapshot();
    for (const auto& slot : snap.slots) live = live || slot.live;
  }
  const char go = 1;
  const auto previous_pipe = signal(SIGPIPE, SIG_IGN);
  const ssize_t wrote = write(down[1], &go, 1);
  signal(SIGPIPE, previous_pipe);
  close(down[1]);
  (void)wrote;
  bool execed = false;
  for (int i = 0; i < 2000 && report[0]; ++i) {
    char path[64];
    std::snprintf(path, sizeof(path), "/proc/%d/comm", static_cast<int>(pid));
    FILE* f = std::fopen(path, "r");
    if (!f) break;
    char comm[32] = {};
    const bool sleep =
        std::fgets(comm, sizeof(comm), f) != nullptr && std::strncmp(comm, "sleep", 5) == 0;
    std::fclose(f);
    if (sleep) {
      execed = true;
      break;
    }
    usleep(1000);
  }
  // The lock release can lag the moment `comm` changes. Retry briefly; a
  // descriptor that survived exec keeps the slot for the whole sleep.
  size_t reclaimed = 0;
  for (int i = 0; i < 100 && execed && reclaimed == 0; ++i) {
    reclaimed = attached.collect_garbage();
    if (reclaimed == 0) usleep(5000);
  }
  kill(pid, SIGKILL);
  int status = 0;
  waitpid(pid, &status, 0);
  CHECK(report[0] == 1);
  CHECK(report[1] > 0);
  CHECK(live);
  CHECK(execed);
  CHECK(reclaimed >= 1);
  if (report[0] != 1 || report[1] <= 0 || !live || !execed || reclaimed < 1) {
    std::fprintf(stderr, "broadcast cloexec flag=%d shm_fds=%d live=%d execed=%d reclaimed=%zu\n",
                 report[0], report[1], live, execed, reclaimed);
    const auto snap = attached.snapshot();
    for (const auto& slot : snap.slots) {
      if (slot.state == 0 && !slot.live) continue;
      std::fprintf(stderr, "  slot %u state=%u live=%d pid=%u\n", slot.index, slot.state, slot.live,
                   slot.pid);
    }
  }
  (void)current;
}

// The only member of a group takes A and leaves. A new member of the next
// incarnation must not see A unless the group is durable. `after_death`
// unsubscribes and is then killed, so collect_garbage() is what returns the
// loan; otherwise requeue() runs in the same process after the new member
// has joined.
void stale_loan(bool after_death, bool durable, const char* tag) {
  ScopedName name(tag);
  shm_pubsub::Options o;
  o.name = name.name;
  o.unlink_on_destroy = false;
  Topic topic(o);
  Topic::Publisher pub(topic);
  const SubscriberOptions w = group_options(durable);
  std::string got;
  if (after_death) {
    const pid_t child = fork();
    require_exit(child >= 0);
    if (child == 0) {
      Topic other(o);
      Topic::Subscriber old(other, w);
      Topic::Publisher sender(other);
      Topic::ReadLoan loan;
      send(sender, 'A');
      if (old.take(loan) != Status::kOk) _exit(2);
      old.unsubscribe();
      kill(getpid(), SIGKILL);
      _exit(3);
    }
    wait_kill(child);
    topic.collect_garbage();
    Topic::Subscriber next(topic, w);
    got = read_all(next);
  } else {
    Topic::Subscriber old(topic, w);
    Topic::ReadLoan loan;
    send(pub, 'A');
    CHECK(old.take(loan) == Status::kOk);
    old.unsubscribe();
    Topic::Subscriber next(topic, w);
    CHECK(loan.requeue() == Status::kOk);
    got = read_all(next);
  }
  if (durable) {
    CHECK(got == "A");
  } else {
    CHECK(got.empty());
    const auto snap = topic.snapshot();
    const auto* g = snap.group(1);
    CHECK(g != nullptr && g->discarded >= 1);
  }
  topic.collect_garbage();
  CHECK(topic.recover() == Status::kOk);
  CHECK(topic.snapshot().free_blocks == Topic::kBlockCount);
  if ((durable && got != "A") || (!durable && !got.empty())) {
    std::fprintf(stderr, "stale death=%d durable=%d got=[%s]\n", after_death, durable, got.c_str());
  }
}

// One process, two groups, one block. `holder_is_second` makes group 2 finish
// its take and group 1 die at the claim; otherwise group 1 dies at the first
// claim. `second_slot_first` acquires the group 2 endpoint before group 1 so
// reclamation walks the slots in the other order.
void two_groups(bool holder_is_second, bool second_slot_first, const char* tag) {
  ScopedName name(tag);
  shm_pubsub::Options o;
  o.name = name.name;
  o.unlink_on_destroy = false;
  Topic topic(o);
  SubscriberOptions w1 = group_options();
  SubscriberOptions w2 = group_options();
  w2.group = 2;
  Topic::Subscriber a(topic, w1);
  Topic::Subscriber b(topic, w2);
  Topic::Publisher pub(topic);
  send(pub, 'A');
  const pid_t child = fork();
  require_exit(child >= 0);
  if (child == 0) {
    setenv("SHM_PUBSUB_CRASH_AT", holder_is_second ? "take.after_claim:2" : "take.after_claim:1",
           1);
    Topic other(o);
    Topic::ReadLoan l1, l2;
    if (!second_slot_first) {
      Topic::Subscriber first(other, w1);
      Topic::Subscriber second(other, w2);
      if (holder_is_second && second.take(l2) != Status::kOk) _exit(2);
      first.take(l1);
    } else {
      Topic::Subscriber second(other, w2);
      Topic::Subscriber first(other, w1);
      if (holder_is_second && second.take(l2) != Status::kOk) _exit(2);
      first.take(l1);
    }
    _exit(3);
  }
  wait_kill(child);
  topic.collect_garbage();
  CHECK(topic.recover() == Status::kOk);
  const std::string x = read_all(a);
  const std::string y = read_all(b);
  CHECK(x == "A");
  CHECK(y == "A");
  CHECK(topic.snapshot().free_blocks == Topic::kBlockCount);
  if (x != "A" || y != "A") {
    std::fprintf(stderr, "two_groups hold_second=%d slot_swap=%d g1=%s g2=%s free=%u\n",
                 holder_is_second, second_slot_first, x.c_str(), y.c_str(),
                 topic.snapshot().free_blocks);
  }
}

// Group 1 finishes the take and group 2 dies at the claim: the opposite
// crash order from holder_is_second.
void two_groups_swapped_exit(bool second_slot_first, const char* tag) {
  ScopedName name(tag);
  shm_pubsub::Options o;
  o.name = name.name;
  o.unlink_on_destroy = false;
  Topic topic(o);
  SubscriberOptions w1 = group_options();
  SubscriberOptions w2 = group_options();
  w2.group = 2;
  Topic::Subscriber a(topic, w1);
  Topic::Subscriber b(topic, w2);
  Topic::Publisher pub(topic);
  send(pub, 'A');
  const pid_t child = fork();
  require_exit(child >= 0);
  if (child == 0) {
    setenv("SHM_PUBSUB_CRASH_AT", "take.after_claim:2", 1);
    Topic other(o);
    Topic::ReadLoan l1, l2;
    if (!second_slot_first) {
      Topic::Subscriber first(other, w1);
      Topic::Subscriber second(other, w2);
      if (first.take(l1) != Status::kOk) _exit(2);
      second.take(l2);
    } else {
      Topic::Subscriber second(other, w2);
      Topic::Subscriber first(other, w1);
      if (first.take(l1) != Status::kOk) _exit(2);
      second.take(l2);
    }
    _exit(3);
  }
  wait_kill(child);
  topic.collect_garbage();
  CHECK(topic.recover() == Status::kOk);
  const std::string x = read_all(a);
  const std::string y = read_all(b);
  CHECK(x == "A");
  CHECK(y == "A");
  CHECK(topic.snapshot().free_blocks == Topic::kBlockCount);
  if (x != "A" || y != "A") {
    std::fprintf(stderr, "two_groups swapped slot_swap=%d g1=%s g2=%s free=%u\n", second_slot_first,
                 x.c_str(), y.c_str(), topic.snapshot().free_blocks);
  }
}

// 55 subscriber slots leave an 8-bit epoch tag. 256 leave/rejoin cycles wrap
// that tag to 0; the incarnation counter must still withdraw the publish.
struct WideConfig : shm_pubsub::DefaultConfig {
  static constexpr uint32_t kQueueCapacity = 2;
  static constexpr uint32_t kMaxSubscribers = 55;
  static constexpr uint32_t kMaxPublishers = 1;
  static constexpr uint32_t kMaxGroups = 1;
};

using Wide = shm_pubsub::Topic<WideConfig>;
Wide::Subscriber* g_wrap_member = nullptr;
int g_wrap_cycles = 0;

void pause_for_rejoin(const char* point) {
  if (std::strcmp(point, "queue.before_reserve") != 0) return;
  shm_pubsub::detail::fault_hook() = nullptr;
  for (int i = 0; i < g_wrap_cycles; ++i) {
    g_wrap_member->unsubscribe();
    g_wrap_member->subscribe();
  }
}

// A helper that has passed finish_close's confirming CAS, then runs 255
// further leave/rejoin cycles before reconciliation, must not advance the
// counter. 55 slots make the tag 8 bits, so those cycles wrap it onto the
// stale close's bits.
Wide::Subscriber* g_stale_member = nullptr;

void resume_after_later_closes(const char* point) {
  if (std::strcmp(point, "group.before_reconcile") != 0) return;
  shm_pubsub::detail::fault_hook() = nullptr;
  g_stale_member->subscribe();
  for (int i = 0; i < 255; ++i) {
    g_stale_member->unsubscribe();
    g_stale_member->subscribe();
  }
}

void stale_reconcile() {
  ScopedName name("stale_reconcile");
  shm_pubsub::Options o;
  o.name = name.name;
  o.unlink_on_destroy = false;
  Wide topic(o);
  Wide::Subscriber sub(topic, group_options(false));
  Wide::Publisher pub(topic);
  g_stale_member = &sub;
  shm_pubsub::detail::fault_hook() = &resume_after_later_closes;
  sub.unsubscribe();
  shm_pubsub::detail::fault_hook() = nullptr;
  sub.subscribe();
  const auto snap = topic.snapshot();
  const auto* info = snap.group(1);
  const uint64_t epoch = info ? info->epoch : 0;
  const auto published = pub.publish_copy("A", 1);
  Wide::ReadLoan loan;
  const Status result = sub.take(loan);
  CHECK(epoch == 256);
  CHECK(published.delivered == 1);
  CHECK(result == Status::kOk);
  if (epoch != 256 || published.delivered != 1 || result != Status::kOk) {
    std::fprintf(stderr, "stale reconcile epoch=%llu delivered=%u take=%d\n",
                 static_cast<unsigned long long>(epoch), published.delivered,
                 static_cast<int>(result));
  }
}

void epoch_wrap(int count) {
  const std::string tag = std::string("epoch_wrap_") + std::to_string(count);
  ScopedName name(tag.c_str());
  shm_pubsub::Options o;
  o.name = name.name;
  o.unlink_on_destroy = false;
  Wide topic(o);
  Wide::Subscriber sub(topic, group_options(false));
  Wide::Publisher pub(topic);
  g_wrap_member = &sub;
  g_wrap_cycles = count;
  shm_pubsub::detail::fault_hook() = &pause_for_rejoin;
  const auto published = pub.publish_copy("A", 1);
  shm_pubsub::detail::fault_hook() = nullptr;
  Wide::ReadLoan loan;
  const Status result = sub.take(loan);
  const auto snap = topic.snapshot();
  const auto* info = snap.group(1);
  const uint64_t epoch = info ? info->epoch : 0;
  CHECK(published.delivered == 0);
  CHECK(result == Status::kWouldBlock);
  CHECK(epoch == static_cast<uint64_t>(count));
  if (published.delivered != 0 || result != Status::kWouldBlock ||
      epoch != static_cast<uint64_t>(count)) {
    std::fprintf(stderr, "epoch cycles=%d epoch=%llu delivered=%u take=%d\n", count,
                 static_cast<unsigned long long>(epoch), published.delivered,
                 static_cast<int>(result));
  }
}

}  // namespace

int main() {
  unsetenv("SHM_PUBSUB_CRASH_AT");
  claimed_queue(false, false, "claimed_gc_room");
  claimed_queue(false, true, "claimed_recover_room");
  claimed_queue(true, false, "claimed_gc_full");
  claimed_queue(true, true, "claimed_recover_full");
  held_queue(false, false, "held_gc_room");
  held_queue(false, true, "held_recover_room");
  held_queue(true, false, "held_gc_full");
  held_queue(true, true, "held_recover_full");
  held_full_gc_repair();
  two_groups(false, false, "two_groups_claim");
  two_groups(true, false, "two_groups_sibling");
  two_groups(true, true, "two_groups_sibling_slots");
  two_groups_swapped_exit(false, "two_groups_swap_exit");
  two_groups_swapped_exit(true, "two_groups_swap_both");
  stale_loan(false, false, "stale_requeue");
  stale_loan(false, true, "stale_requeue_durable");
  stale_loan(true, false, "stale_gc");
  stale_loan(true, true, "stale_gc_durable");
  broadcast_recreate(false, "broadcast_same");
  broadcast_recreate(true, "broadcast_recreate");
  broadcast_cloexec();
  epoch_wrap(255);
  epoch_wrap(256);
  epoch_wrap(257);
  stale_reconcile();
  return finish("delivery_regression_test");
}
