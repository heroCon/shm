// Delivery and recovery regressions: a full at-least-once queue must not drop a
// message a dead member still holds, including when collect_garbage() falls
// through to recover(). Built with SHM_PUBSUB_FAULT_INJECTION.
#include <signal.h>
#include <sys/wait.h>
#include <unistd.h>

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
  return finish("delivery_regression_test");
}
