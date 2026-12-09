// Group membership must survive a member killed at any instant: after
// reclamation the member mask equals the live members, so publishes neither
// go to a memberless group nor skip a group with a live member.
#include <signal.h>
#include <sys/wait.h>
#include <unistd.h>

#include <atomic>
#include <memory>
#include <random>
#include <stdexcept>
#include <thread>
#include <vector>

#include "test_util.hpp"

using shm_pubsub::Overflow;
using shm_pubsub::Status;
using shm_pubsub::SubscriberOptions;
using Topic = shm_pubsub::Topic<SmallConfig>;

static void check_kill_while_toggling(const shm_pubsub::Options& o, int rounds) {
  std::mt19937 rng(7);
  int wrong = 0;
  for (int r = 0; r < rounds; ++r) {
    const bool sibling = r % 2 == 1;
    Topic::destroy(o.name);
    Topic topic(o);
    SubscriberOptions in_group;
    in_group.group = 1;
    std::unique_ptr<Topic::Subscriber> live;
    if (sibling) live.reset(new Topic::Subscriber(topic, in_group));
    int ready[2];
    CHECK(pipe(ready) == 0);
    const pid_t child = fork();
    if (child == 0) {
      Topic t(o);
      Topic::Subscriber s(t, in_group);
      char x = 1;
      if (write(ready[1], &x, 1) != 1) _exit(2);
      for (;;) {
        s.unsubscribe();
        s.subscribe();
      }
    }
    char x;
    CHECK(read(ready[0], &x, 1) == 1);
    close(ready[0]);
    close(ready[1]);
    usleep(rng() % 200);
    kill(child, SIGKILL);
    waitpid(child, nullptr, 0);
    topic.collect_garbage();
    const uint32_t members = topic.snapshot().groups[0].members;
    Topic::Publisher pub(topic);
    const shm_pubsub::PublishResult pr = pub.publish_copy("x", 1);
    if (members != (sibling ? 1u : 0u) ||
        (sibling ? pr.delivered != 1 : pr.status != Status::kNoSubscribers)) {
      if (++wrong <= 3) {
        std::fprintf(stderr, "round %d: members=%u status=%s delivered=%u\n", r, members,
                     shm_pubsub::to_string(pr.status), pr.delivered);
      }
    }
    if (live) {
      Topic::ReadLoan loan;
      while (live->take(loan) == Status::kOk) loan.reset();
    }
  }
  CHECK(wrong == 0);
}

static void check_policy_and_drain(Topic& topic) {
  SubscriberOptions oldest;
  oldest.group = 2;
  oldest.overflow = Overflow::kDropOldest;
  Topic::Publisher pub(topic);
  {
    Topic::Subscriber a(topic, oldest);
    bool threw = false;
    try {
      SubscriberOptions newest;
      newest.group = 2;
      Topic::Subscriber b(topic, newest);
    } catch (const std::invalid_argument&) {
      threw = true;
    }
    CHECK(threw);
    Topic::Subscriber same(topic, oldest);
    CHECK(topic.snapshot().groups[1].members == 2);
    for (int i = 0; i < 10; ++i) CHECK(pub.publish_copy("w", 1).delivered == 1);
    CHECK(topic.snapshot().groups[1].queue_depth == Topic::kQueueCapacity);
  }
  // The last member left, so the backlog was discarded.
  const auto snap = topic.snapshot();
  CHECK(snap.groups[1].members == 0 && snap.groups[1].queue_depth == 0);
  CHECK(snap.free_blocks == Topic::kBlockCount);
  CHECK(snap.groups[1].policy_set && snap.groups[1].overflow == Overflow::kDropOldest);
}

// A publisher pins the subscribers it saw, then rechecks them after a fence.
// When the recheck drops every one of them, the pins must still be cleared,
// or the next reclaim of those slots waits on a live publisher forever.
static void check_pins_cleared_while_toggling(Topic& topic) {
  Topic::Publisher pub(topic);
  Topic::Subscriber toggled(topic);
  std::atomic<bool> stop{false};
  std::thread toggler([&] {
    while (!stop.load(std::memory_order_relaxed)) {
      toggled.unsubscribe();
      toggled.subscribe();
    }
  });
  int stale = 0;
  for (int i = 0; i < 200000 && stale == 0; ++i) {
    pub.publish_copy("p", 1);
    if (topic.snapshot().slots[pub.slot()].pins != 0) ++stale;
  }
  stop.store(true);
  toggler.join();
  if (stale) std::fprintf(stderr, "publisher pins left set after publish\n");
  CHECK(stale == 0);
}

// A group subscriber that cannot get a slot must leave the group's policy
// unset, so the first member that does register chooses it.
static void check_failed_registration_leaves_policy(Topic& topic) {
  std::vector<std::unique_ptr<Topic::Subscriber>> fill;
  for (uint32_t i = 0; i < Topic::kMaxSubscribers; ++i)
    fill.emplace_back(new Topic::Subscriber(topic));
  SubscriberOptions oldest;
  oldest.group = 1;
  oldest.overflow = Overflow::kDropOldest;
  bool full = false;
  try {
    Topic::Subscriber rejected(topic, oldest);
  } catch (const std::runtime_error&) {
    full = true;
  }
  CHECK(full);
  CHECK(!topic.snapshot().groups[0].policy_set);
  fill.pop_back();
  SubscriberOptions newest;
  newest.group = 1;
  newest.overflow = Overflow::kDropNewest;
  bool registered = false;
  try {
    Topic::Subscriber first(topic, newest);
    registered = true;
    const auto snap = topic.snapshot();
    CHECK(snap.groups[0].policy_set && snap.groups[0].overflow == Overflow::kDropNewest);
  } catch (const std::exception& e) {
    std::fprintf(stderr, "first real member rejected: %s\n", e.what());
  }
  CHECK(registered);
}

int main() {
  ScopedName name("membership");
  shm_pubsub::Options o;
  o.name = name.name;
  {
    Topic::destroy(o.name);
    Topic topic(o);
    check_failed_registration_leaves_policy(topic);
  }
  {
    Topic::destroy(o.name);
    Topic topic(o);
    check_pins_cleared_while_toggling(topic);
  }
  check_kill_while_toggling(o, 400);
  {
    Topic::destroy(o.name);
    Topic topic(o);
    check_policy_and_drain(topic);
  }
  return finish("membership_test");
}
