// A dead at-least-once member must not pin its slot when the group queue is
// full. Durable groups park the hold and free the slot. Non-durable groups
// close, once no live member remains, and discard the backlog and the hold.
// Built with SHM_PUBSUB_FAULT_INJECTION.
#include <fcntl.h>
#include <signal.h>
#include <sys/mman.h>
#include <sys/prctl.h>
#include <sys/wait.h>
#include <unistd.h>

#include <algorithm>
#include <cstring>
#include <stdexcept>
#include <string>
#include <vector>

#include "test_util.hpp"

using shm_pubsub::Delivery;
using shm_pubsub::Status;
using shm_pubsub::SubscriberOptions;

namespace {

struct OneSlot : shm_pubsub::DefaultConfig {
  static constexpr uint32_t kBlockCount = 64;
  static constexpr uint32_t kQueueCapacity = 8;
  static constexpr uint32_t kMaxPublishers = 2;
  static constexpr uint32_t kMaxSubscribers = 1;
  static constexpr uint32_t kMaxGroups = 2;
};

SubscriberOptions alo(bool durable) {
  SubscriberOptions w;
  w.group = 1;
  w.delivery = Delivery::kAtLeastOnce;
  w.durable = durable;
  return w;
}

void require_exit(bool ok) {
  if (!ok) std::exit(2);
}

std::string sorted(std::string s) {
  std::sort(s.begin(), s.end());
  return s;
}

std::string letters(char first, uint32_t n) {
  std::string s;
  s.reserve(n);
  for (uint32_t i = 0; i < n; ++i) s.push_back(static_cast<char>(first + i));
  return s;
}

template <class TopicT>
void send(typename TopicT::Publisher& pub, char c) {
  const shm_pubsub::PublishResult r = pub.publish_copy(&c, 1);
  require_exit(r.status == Status::kOk && r.delivered >= 1);
}

template <class TopicT>
std::string read_all(typename TopicT::Subscriber& sub) {
  std::string got;
  sub.drain([&](const typename TopicT::ReadLoan& loan) { got.push_back(*loan.data()); });
  return got;
}

struct Holder {
  pid_t pid = -1;
  int fd = -1;
};

// Joins the group, signals, takes `loans` messages, signals, and pauses.
template <class TopicT>
Holder start_holder(const shm_pubsub::Options& o, bool durable, int loans) {
  int ready[2];
  require_exit(pipe(ready) == 0);
  const pid_t pid = fork();
  require_exit(pid >= 0);
  if (pid == 0) {
    prctl(PR_SET_PDEATHSIG, SIGKILL);
    close(ready[0]);
    TopicT t(o);
    typename TopicT::Subscriber s(t, alo(durable));
    typename TopicT::ReadLoan kept[2];
    const char joined = 'j';
    if (write(ready[1], &joined, 1) != 1) _exit(2);
    for (int i = 0; i < loans; ++i) {
      for (;;) {
        if (s.take(kept[i]) == Status::kOk) break;
      }
    }
    const char held = 'h';
    if (write(ready[1], &held, 1) != 1) _exit(3);
    pause();
    _exit(0);
  }
  close(ready[1]);
  char joined = 0;
  require_exit(read(ready[0], &joined, 1) == 1 && joined == 'j');
  Holder h;
  h.pid = pid;
  h.fd = ready[0];
  return h;
}

void wait_held(Holder& h) {
  char held = 0;
  require_exit(read(h.fd, &held, 1) == 1 && held == 'h');
}

void kill_holder(Holder& h) {
  require_exit(kill(h.pid, SIGKILL) == 0);
  int status = 0;
  require_exit(waitpid(h.pid, &status, 0) == h.pid && WIFSIGNALED(status) &&
               WTERMSIG(status) == SIGKILL);
  close(h.fd);
  h.fd = -1;
  h.pid = -1;
}

// Private endpoints that stay alive and subscribed to nothing, so every
// subscriber slot can be occupied without draining the group queue.
template <class TopicT>
struct SlotFillers {
  std::vector<typename TopicT::Subscriber*> slots;
  ~SlotFillers() {
    for (size_t i = 0; i < slots.size(); ++i) delete slots[i];
  }
  void occupy(TopicT& topic, uint32_t n) {
    for (uint32_t i = 0; i < n; ++i) {
      typename TopicT::Subscriber* s = new typename TopicT::Subscriber(topic);
      s->unsubscribe();
      slots.push_back(s);
    }
  }
};

template <class TopicT>
shm_pubsub::Options options_for(const ScopedName& name) {
  shm_pubsub::Options o;
  o.name = name.name;
  o.self_heal = false;
  o.unlink_on_destroy = false;
  return o;
}

// Sole durable consumer dies holding `loans` messages on a full queue.
// `fillers` other subscriber slots stay occupied. The replacement reads every
// message, and the pool returns to full.
template <class TopicT>
void durable_takeover(const char* tag, uint32_t fillers, int loans) {
  ScopedName name(tag);
  const shm_pubsub::Options o = options_for<TopicT>(name);
  TopicT topic(o);
  SlotFillers<TopicT> extra;
  extra.occupy(topic, fillers);
  typename TopicT::Publisher pub(topic);
  Holder holder = start_holder<TopicT>(o, true, loans);
  const std::string held = letters('A', static_cast<uint32_t>(loans));
  for (char c : held) send<TopicT>(pub, c);
  wait_held(holder);
  const std::string backlog = letters(static_cast<char>('A' + loans), TopicT::kQueueCapacity);
  for (char c : backlog) send<TopicT>(pub, c);
  require_exit(topic.snapshot().group(1)->queue_depth == TopicT::kQueueCapacity);
  kill_holder(holder);
  require_exit(topic.collect_garbage() >= 1);
  typename TopicT::Subscriber next(topic, alo(true));
  const std::string got = read_all<TopicT>(next);
  CHECK(sorted(got) == sorted(held + backlog));
  CHECK(free_blocks(topic) == TopicT::kBlockCount);
}

// A live member of the same durable group reads the dead member's hold and
// the full backlog. The other subscriber slots stay occupied.
template <class TopicT>
void durable_live_member(const char* tag) {
  ScopedName name(tag);
  const shm_pubsub::Options o = options_for<TopicT>(name);
  TopicT topic(o);
  SlotFillers<TopicT> extra;
  extra.occupy(topic, TopicT::kMaxSubscribers - 2);
  typename TopicT::Subscriber survivor(topic, alo(true));
  typename TopicT::Publisher pub(topic);
  Holder holder = start_holder<TopicT>(o, true, 1);
  send<TopicT>(pub, 'A');
  wait_held(holder);
  const std::string backlog = letters('B', TopicT::kQueueCapacity);
  for (char c : backlog) send<TopicT>(pub, c);
  require_exit(topic.snapshot().group(1)->queue_depth == TopicT::kQueueCapacity);
  const uint64_t epoch = topic.snapshot().group(1)->epoch;
  kill_holder(holder);
  require_exit(topic.collect_garbage() >= 1);
  const std::string got = read_all<TopicT>(survivor);
  CHECK(sorted(got) == sorted(std::string("A") + backlog));
  CHECK(topic.snapshot().group(1)->epoch == epoch);
  CHECK(free_blocks(topic) == TopicT::kBlockCount);
}

// Two replacements join after the sole consumer is reclaimed and together
// read every message.
template <class TopicT>
void durable_concurrent(const char* tag) {
  ScopedName name(tag);
  const shm_pubsub::Options o = options_for<TopicT>(name);
  TopicT topic(o);
  typename TopicT::Publisher pub(topic);
  Holder holder = start_holder<TopicT>(o, true, 1);
  send<TopicT>(pub, 'A');
  wait_held(holder);
  const std::string backlog = letters('B', TopicT::kQueueCapacity);
  for (char c : backlog) send<TopicT>(pub, c);
  kill_holder(holder);
  require_exit(topic.collect_garbage() >= 1);

  int pipes[2][2];
  pid_t kids[2];
  for (int i = 0; i < 2; ++i) {
    require_exit(pipe(pipes[i]) == 0);
    kids[i] = fork();
    require_exit(kids[i] >= 0);
    if (kids[i] == 0) {
      prctl(PR_SET_PDEATHSIG, SIGKILL);
      close(pipes[i][0]);
      TopicT t(o);
      typename TopicT::Subscriber s(t, alo(true));
      const std::string got = read_all<TopicT>(s);
      if (write(pipes[i][1], got.data(), got.size()) < 0) _exit(2);
      _exit(0);
    }
    close(pipes[i][1]);
  }
  std::string got;
  for (int i = 0; i < 2; ++i) {
    char buf[64];
    for (;;) {
      const ssize_t n = read(pipes[i][0], buf, sizeof(buf));
      if (n <= 0) break;
      got.append(buf, buf + n);
    }
    close(pipes[i][0]);
    int status = 0;
    require_exit(waitpid(kids[i], &status, 0) == kids[i] && WIFEXITED(status) &&
                 WEXITSTATUS(status) == 0);
  }
  CHECK(sorted(got) == sorted(std::string("A") + backlog));
  CHECK(free_blocks(topic) == TopicT::kBlockCount);
}

// The reclaimer dies while parking a durable hold, or while flushing it back
// onto the queue. The next reclaimer still delivers every message.
template <class TopicT>
void crash_while_parking(const char* tag, const char* point) {
  ScopedName name(tag);
  const shm_pubsub::Options o = options_for<TopicT>(name);
  TopicT topic(o);
  typename TopicT::Publisher pub(topic);
  Holder holder = start_holder<TopicT>(o, true, 1);
  send<TopicT>(pub, 'A');
  wait_held(holder);
  const std::string backlog = letters('B', TopicT::kQueueCapacity);
  for (char c : backlog) send<TopicT>(pub, c);
  kill_holder(holder);
  const pid_t pid = fork();
  require_exit(pid >= 0);
  if (pid == 0) {
    setenv("SHM_PUBSUB_CRASH_AT", point, 1);
    TopicT t(o);
    t.collect_garbage();
    _exit(0);
  }
  int status = 0;
  require_exit(waitpid(pid, &status, 0) == pid);
  CHECK(WIFSIGNALED(status) && WTERMSIG(status) == SIGKILL);
  require_exit(topic.collect_garbage() >= 1);
  typename TopicT::Subscriber next(topic, alo(true));
  CHECK(sorted(read_all<TopicT>(next)) == sorted(std::string("A") + backlog));
  CHECK(free_blocks(topic) == TopicT::kBlockCount);
}

template <class TopicT>
void crash_while_flushing(const char* tag) {
  ScopedName name(tag);
  const shm_pubsub::Options o = options_for<TopicT>(name);
  TopicT topic(o);
  typename TopicT::Publisher pub(topic);
  Holder holder = start_holder<TopicT>(o, true, 1);
  send<TopicT>(pub, 'A');
  wait_held(holder);
  const std::string backlog = letters('B', TopicT::kQueueCapacity);
  for (char c : backlog) send<TopicT>(pub, c);
  require_exit(topic.snapshot().group(1)->queue_depth == TopicT::kQueueCapacity);
  kill_holder(holder);
  require_exit(topic.collect_garbage() >= 1);
  const pid_t pid = fork();
  require_exit(pid >= 0);
  if (pid == 0) {
    setenv("SHM_PUBSUB_CRASH_AT", "pending.after_enqueue:1", 1);
    TopicT t(o);
    typename TopicT::Subscriber s(t, alo(true));
    // Keep whatever this member already took. Releasing it would consume a
    // backlog message before the flush crash, and the loan limit is 2.
    typename TopicT::ReadLoan kept[2];
    uint32_t n = 0;
    for (;;) {
      if (n >= 2) _exit(4);
      if (s.take(kept[n]) == Status::kOk) ++n;
    }
  }
  int status = 0;
  require_exit(waitpid(pid, &status, 0) == pid);
  CHECK(WIFSIGNALED(status) && WTERMSIG(status) == SIGKILL);
  require_exit(topic.collect_garbage() >= 1);
  typename TopicT::Subscriber next(topic, alo(true));
  CHECK(sorted(read_all<TopicT>(next)) == sorted(std::string("A") + backlog));
  CHECK(free_blocks(topic) == TopicT::kBlockCount);
}

// No live member: the backlog and the hold are discarded, the epoch advances,
// and a later publish is delivered. `fillers` slots stay occupied.
template <class TopicT>
void nondurable_discard(const char* tag, uint32_t fillers) {
  ScopedName name(tag);
  const shm_pubsub::Options o = options_for<TopicT>(name);
  TopicT topic(o);
  SlotFillers<TopicT> extra;
  extra.occupy(topic, fillers);
  typename TopicT::Publisher pub(topic);
  Holder holder = start_holder<TopicT>(o, false, 1);
  send<TopicT>(pub, 'A');
  wait_held(holder);
  const uint64_t epoch = topic.snapshot().group(1)->epoch;
  for (char c : letters('B', TopicT::kQueueCapacity)) send<TopicT>(pub, c);
  require_exit(topic.snapshot().group(1)->queue_depth == TopicT::kQueueCapacity);
  kill_holder(holder);
  require_exit(topic.collect_garbage() >= 1);
  typename TopicT::Subscriber next(topic, alo(false));
  CHECK(read_all<TopicT>(next).empty());
  const auto snap = topic.snapshot();
  CHECK(snap.group(1)->epoch > epoch);
  CHECK(snap.group(1)->discarded >= TopicT::kQueueCapacity + 1);
  send<TopicT>(pub, 'Z');
  CHECK(read_all<TopicT>(next) == "Z");
  CHECK(free_blocks(topic) == TopicT::kBlockCount);
}

// A live member is not part of the close. They keep the backlog, and the
// hold comes back once they have made a free cell.
template <class TopicT>
void nondurable_live_member(const char* tag) {
  ScopedName name(tag);
  const shm_pubsub::Options o = options_for<TopicT>(name);
  TopicT topic(o);
  typename TopicT::Subscriber survivor(topic, alo(false));
  typename TopicT::Publisher pub(topic);
  Holder holder = start_holder<TopicT>(o, false, 1);
  send<TopicT>(pub, 'A');
  wait_held(holder);
  const std::string backlog = letters('B', TopicT::kQueueCapacity);
  for (char c : backlog) send<TopicT>(pub, c);
  const uint64_t epoch = topic.snapshot().group(1)->epoch;
  kill_holder(holder);
  topic.collect_garbage();
  std::string got = read_all<TopicT>(survivor);
  topic.collect_garbage();
  got += read_all<TopicT>(survivor);
  CHECK(sorted(got) == sorted(std::string("A") + backlog));
  CHECK(topic.snapshot().group(1)->epoch == epoch);
  CHECK(free_blocks(topic) == TopicT::kBlockCount);
}

const char* g_stop_at = nullptr;
void stop_at(const char* name) {
  if (g_stop_at != nullptr && std::strcmp(name, g_stop_at) == 0) {
    g_stop_at = nullptr;
    raise(SIGSTOP);
  }
}

// The reclaimer stops after it has confirmed there is no live member and
// before it closes. A member that joins there stays a member and receives a
// later publish.
template <class TopicT>
void join_races_close(const char* tag) {
  ScopedName name(tag);
  const shm_pubsub::Options o = options_for<TopicT>(name);
  TopicT topic(o);
  typename TopicT::Publisher pub(topic);
  Holder holder = start_holder<TopicT>(o, false, 1);
  send<TopicT>(pub, 'A');
  wait_held(holder);
  for (char c : letters('B', TopicT::kQueueCapacity)) send<TopicT>(pub, c);
  const uint64_t epoch = topic.snapshot().group(1)->epoch;
  kill_holder(holder);

  const pid_t pid = fork();
  require_exit(pid >= 0);
  if (pid == 0) {
    prctl(PR_SET_PDEATHSIG, SIGKILL);
    g_stop_at = "group.before_sole_close";
    shm_pubsub::detail::fault_hook() = stop_at;
    TopicT t(o);
    t.collect_garbage();
    _exit(0);
  }
  int status = 0;
  require_exit(waitpid(pid, &status, WUNTRACED) == pid);
  CHECK(WIFSTOPPED(status));
  if (!WIFSTOPPED(status)) {
    kill(pid, SIGKILL);
    waitpid(pid, nullptr, 0);
    return;
  }
  typename TopicT::Subscriber joiner(topic, alo(false));
  const uint64_t bit = 1ULL << (joiner.slot() - TopicT::kMaxPublishers);
  require_exit(kill(pid, SIGCONT) == 0);
  require_exit(waitpid(pid, &status, 0) == pid);
  CHECK(WIFEXITED(status) && WEXITSTATUS(status) == 0);
  const auto during = topic.snapshot();
  CHECK(during.group(1)->epoch == epoch);
  CHECK(during.group(1)->member_mask & bit);
  std::string got = read_all<TopicT>(joiner);
  topic.collect_garbage();
  got += read_all<TopicT>(joiner);
  CHECK(sorted(got) == sorted(std::string("A") + letters('B', TopicT::kQueueCapacity)));
  CHECK(topic.snapshot().group(1)->epoch == epoch);
  CHECK(topic.snapshot().group(1)->member_mask & bit);
  send<TopicT>(pub, 'Z');
  CHECK(read_all<TopicT>(joiner) == "Z");
  CHECK(free_blocks(topic) == TopicT::kBlockCount);
}

// The reclaimer dies inside the close. The next one finishes it: the
// replacement reads nothing from the old incarnation, then a new publish.
template <class TopicT>
void crash_during_close(const char* tag, const char* point) {
  ScopedName name(tag);
  const shm_pubsub::Options o = options_for<TopicT>(name);
  TopicT topic(o);
  typename TopicT::Publisher pub(topic);
  Holder holder = start_holder<TopicT>(o, false, 1);
  send<TopicT>(pub, 'A');
  wait_held(holder);
  const uint64_t epoch = topic.snapshot().group(1)->epoch;
  for (char c : letters('B', TopicT::kQueueCapacity)) send<TopicT>(pub, c);
  kill_holder(holder);
  const pid_t pid = fork();
  require_exit(pid >= 0);
  if (pid == 0) {
    setenv("SHM_PUBSUB_CRASH_AT", point, 1);
    TopicT t(o);
    t.collect_garbage();
    _exit(0);
  }
  int status = 0;
  require_exit(waitpid(pid, &status, 0) == pid);
  CHECK(WIFSIGNALED(status) && WTERMSIG(status) == SIGKILL);
  require_exit(topic.collect_garbage() >= 1);
  typename TopicT::Subscriber next(topic, alo(false));
  CHECK(read_all<TopicT>(next).empty());
  const auto snap = topic.snapshot();
  CHECK(snap.group(1)->epoch > epoch);
  CHECK(snap.group(1)->discarded >= TopicT::kQueueCapacity + 1);
  send<TopicT>(pub, 'Z');
  CHECK(read_all<TopicT>(next) == "Z");
  CHECK(free_blocks(topic) == TopicT::kBlockCount);
}

// One publish is held by a member of each of two durable groups, and both
// queues are full. Reclaim must park each hold in its own row; the second
// group used to find the first group's row by block id and lose the message.
template <class TopicT>
void durable_shared_block(const char* tag) {
  ScopedName name(tag);
  const shm_pubsub::Options o = options_for<TopicT>(name);
  TopicT topic(o);
  typename TopicT::Publisher pub(topic);
  int ready[2];
  require_exit(pipe(ready) == 0);
  const pid_t pid = fork();
  require_exit(pid >= 0);
  if (pid == 0) {
    prctl(PR_SET_PDEATHSIG, SIGKILL);
    close(ready[0]);
    TopicT t(o);
    SubscriberOptions second = alo(true);
    second.group = 2;
    typename TopicT::Subscriber s1(t, alo(true));
    typename TopicT::Subscriber s2(t, second);
    typename TopicT::ReadLoan first, other;
    const char joined = 'j';
    if (write(ready[1], &joined, 1) != 1) _exit(2);
    for (;;) {
      if (s1.take(first) == Status::kOk) break;
    }
    for (;;) {
      if (s2.take(other) == Status::kOk) break;
    }
    const char held = 'h';
    if (write(ready[1], &held, 1) != 1) _exit(3);
    pause();
    _exit(0);
  }
  close(ready[1]);
  char step = 0;
  require_exit(read(ready[0], &step, 1) == 1 && step == 'j');
  const shm_pubsub::PublishResult shared = pub.publish_copy("A", 1);
  require_exit(shared.status == Status::kOk && shared.delivered == 2);
  require_exit(read(ready[0], &step, 1) == 1 && step == 'h');
  const std::string backlog = letters('B', TopicT::kQueueCapacity);
  for (char c : backlog) {
    const shm_pubsub::PublishResult r = pub.publish_copy(&c, 1);
    require_exit(r.status == Status::kOk && r.delivered == 2);
  }
  require_exit(topic.snapshot().group(1)->queue_depth == TopicT::kQueueCapacity);
  require_exit(topic.snapshot().group(2)->queue_depth == TopicT::kQueueCapacity);
  require_exit(kill(pid, SIGKILL) == 0);
  int status = 0;
  require_exit(waitpid(pid, &status, 0) == pid && WIFSIGNALED(status));
  close(ready[0]);
  require_exit(topic.collect_garbage() >= 2);
  SubscriberOptions second = alo(true);
  second.group = 2;
  typename TopicT::Subscriber n1(topic, alo(true));
  typename TopicT::Subscriber n2(topic, second);
  const std::string expect = sorted(std::string("A") + backlog);
  CHECK(sorted(read_all<TopicT>(n1)) == expect);
  CHECK(sorted(read_all<TopicT>(n2)) == expect);
  CHECK(free_blocks(topic) == TopicT::kBlockCount);
}

void reject_layout(uint32_t version, const char* tag) {
  ScopedName name(tag);
  const shm_pubsub::Options o = options_for<shm_pubsub::Topic<SmallConfig>>(name);
  shm_pubsub::Topic<SmallConfig> topic(o);
  const int fd = shm_open(o.name.c_str(), O_RDWR, 0);
  require_exit(fd >= 0);
  require_exit(pwrite(fd, &version, sizeof(version), 4) == static_cast<ssize_t>(sizeof(version)));
  close(fd);
  const pid_t pid = fork();
  require_exit(pid >= 0);
  if (pid == 0) {
    try {
      shm_pubsub::Topic<SmallConfig> inner(o);
    } catch (const std::runtime_error&) {
      _exit(0);
    }
    _exit(1);
  }
  int status = 0;
  require_exit(waitpid(pid, &status, 0) == pid);
  CHECK(WIFEXITED(status) && WEXITSTATUS(status) == 0);
}

}  // namespace

int main() {
  using Small = shm_pubsub::Topic<SmallConfig>;
  using Solo = shm_pubsub::Topic<OneSlot>;

  durable_takeover<Solo>("takeover_solo", 0, 1);
  durable_takeover<Small>("takeover_full_slots", Small::kMaxSubscribers - 1, 1);
  durable_takeover<Small>("takeover_two_loans", Small::kMaxSubscribers - 1, 2);
  durable_live_member<Small>("takeover_live");
  durable_concurrent<Small>("takeover_concurrent");
  durable_shared_block<Small>("takeover_shared_block");
  crash_while_parking<Small>("takeover_park_pub", "pending.after_publish:1");
  crash_while_parking<Small>("takeover_park_acct", "pending.after_account:1");
  crash_while_flushing<Small>("takeover_flush");

  nondurable_discard<Small>("takeover_nd_full", 0);
  nondurable_discard<Small>("takeover_nd_slots", Small::kMaxSubscribers - 1);
  nondurable_live_member<Small>("takeover_nd_live");
  join_races_close<Small>("takeover_join_race");
  crash_during_close<Small>("takeover_close_before", "group.before_sole_close:1");
  crash_during_close<Small>("takeover_close_after", "group.after_close:1");
  crash_during_close<Small>("takeover_close_epoch", "group.before_reconcile:1");
  reject_layout(9, "takeover_layout9");
  reject_layout(10, "takeover_layout10");
  reject_layout(11, "takeover_layout11");
  return finish("takeover_test");
}
