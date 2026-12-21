// Deterministic recovery-window interleavings for admission, unique recovery,
// and the free-list return right. Built with SHM_PUBSUB_FAULT_INJECTION.
#include <signal.h>
#include <sys/prctl.h>
#include <sys/socket.h>
#include <sys/wait.h>
#include <unistd.h>

#include <atomic>
#include <chrono>
#include <cstring>
#include <thread>

#include "test_util.hpp"

using shm_pubsub::Delivery;
using shm_pubsub::Status;
using shm_pubsub::SubscriberOptions;

namespace {

struct WindowConfig : shm_pubsub::DefaultConfig {
  static constexpr uint32_t kBlockCount = 16;
  static constexpr uint32_t kQueueCapacity = 4;
  static constexpr uint32_t kMaxPublishers = 2;
  static constexpr uint32_t kMaxSubscribers = 2;
  static constexpr uint32_t kMaxGroups = 1;
  static constexpr uint32_t kMaxLoansPerPublisher = 1;
  static constexpr uint32_t kMaxLoansPerSubscriber = 1;
};

struct SlotConfig : shm_pubsub::DefaultConfig {
  static constexpr uint32_t kBlockCount = 16;
  static constexpr uint32_t kQueueCapacity = 4;
  static constexpr uint32_t kMaxPublishers = 1;
  static constexpr uint32_t kMaxSubscribers = 1;
  static constexpr uint32_t kMaxGroups = 1;
  static constexpr uint32_t kMaxLoansPerPublisher = 1;
  static constexpr uint32_t kMaxLoansPerSubscriber = 1;
};

using Topic = shm_pubsub::Topic<WindowConfig>;
using SlotTopic = shm_pubsub::Topic<SlotConfig>;

const char* g_stop_at = nullptr;

void stop_at(const char* name) {
  if (g_stop_at != nullptr && std::strcmp(name, g_stop_at) == 0) {
    g_stop_at = nullptr;
    raise(SIGSTOP);
  }
}

shm_pubsub::Options options_for(const ScopedName& name) {
  shm_pubsub::Options o;
  o.name = name.name;
  o.self_heal = false;
  o.unlink_on_destroy = false;
  return o;
}

SubscriberOptions durable() {
  SubscriberOptions s;
  s.group = 1;
  s.delivery = Delivery::kAtLeastOnce;
  s.durable = true;
  return s;
}

bool wait_stopped(pid_t pid) {
  int status = 0;
  if (waitpid(pid, &status, WUNTRACED) != pid || !WIFSTOPPED(status)) {
    kill(pid, SIGKILL);
    waitpid(pid, nullptr, 0);
    return false;
  }
  return true;
}

bool resume_exit(pid_t pid) {
  int status = 0;
  if (kill(pid, SIGCONT) != 0) return false;
  if (waitpid(pid, &status, 0) != pid) return false;
  return WIFEXITED(status) && WEXITSTATUS(status) == 0;
}

void kill_wait(pid_t pid) {
  kill(pid, SIGKILL);
  waitpid(pid, nullptr, 0);
}

uint32_t free_count(const Topic::Snapshot& snap, uint32_t id) {
  uint32_t n = 0;
  for (size_t i = 0; i < snap.free_ids.size(); ++i) {
    if (snap.free_ids[i] == id) ++n;
  }
  return n;
}

bool named_owners_match_free_list(const Topic::Snapshot& snap) {
  for (uint32_t id = 0; id < snap.blocks.size(); ++id) {
    const bool listed = free_count(snap, id) != 0;
    const bool named = snap.blocks[id].queue_refs != 0 || snap.blocks[id].holder_bits != 0;
    if (listed && named) return false;
    if (listed && free_count(snap, id) != 1) return false;
  }
  return snap.free_list_consistent;
}

uint32_t held_block(const Topic::Snapshot& snap) {
  for (uint32_t id = 0; id < snap.blocks.size(); ++id) {
    if (snap.blocks[id].holder_bits != 0) return id;
  }
  return Topic::kBlockCount;
}

pid_t fork_recover(const shm_pubsub::Options& o, const char* point) {
  const pid_t pid = fork();
  CHECK(pid >= 0);
  if (pid == 0) {
    prctl(PR_SET_PDEATHSIG, SIGKILL);
    g_stop_at = point;
    shm_pubsub::detail::fault_hook() = stop_at;
    Topic topic(o);
    topic.recover();
    _exit(0);
  }
  return pid;
}

bool fill_queue(Topic::Publisher& pub) {
  for (uint32_t i = 0; i < Topic::kQueueCapacity; ++i) {
    if (pub.publish_copy("B", 1).status != Status::kOk) return false;
  }
  return true;
}

bool park_one(const shm_pubsub::Options& o, Topic& topic, Topic::Publisher& pub, uint32_t& block) {
  int fds[2];
  CHECK(socketpair(AF_UNIX, SOCK_STREAM, 0, fds) == 0);
  const pid_t holder = fork();
  CHECK(holder >= 0);
  if (holder == 0) {
    prctl(PR_SET_PDEATHSIG, SIGKILL);
    close(fds[0]);
    Topic inner(o);
    Topic::Subscriber sub(inner, durable());
    const char joined = 'j';
    if (write(fds[1], &joined, 1) != 1) _exit(2);
    char go = 0;
    if (read(fds[1], &go, 1) != 1) _exit(3);
    Topic::ReadLoan loan;
    for (;;) {
      if (sub.take(loan) == Status::kOk) break;
    }
    const unsigned char held = static_cast<unsigned char>(loan.data()[0]);
    if (write(fds[1], &held, 1) != 1) _exit(4);
    pause();
    _exit(0);
  }
  close(fds[1]);
  char joined = 0;
  CHECK(read(fds[0], &joined, 1) == 1 && joined == 'j');
  CHECK(pub.publish_copy("A", 1).status == Status::kOk);
  const char go = 'g';
  CHECK(write(fds[0], &go, 1) == 1);
  unsigned char held = 0;
  CHECK(read(fds[0], &held, 1) == 1 && held == 'A');
  CHECK(fill_queue(pub));
  kill_wait(holder);
  close(fds[0]);
  CHECK(topic.collect_garbage() >= 1);
  const Topic::Snapshot snap = topic.snapshot();
  CHECK(!snap.pending.empty());
  if (snap.pending.empty()) return false;
  block = snap.pending[0].block;
  CHECK(free_count(snap, block) == 0);
  CHECK(snap.blocks[block].queue_refs >= 1);
  return true;
}

bool flush_after_admit_close() {
  ScopedName name("flush_admit_close");
  const shm_pubsub::Options o = options_for(name);
  Topic topic(o);
  Topic::Publisher pub(topic);
  uint32_t block = 0;
  CHECK(park_one(o, topic, pub, block));

  const pid_t flusher = fork();
  CHECK(flusher >= 0);
  if (flusher == 0) {
    prctl(PR_SET_PDEATHSIG, SIGKILL);
    g_stop_at = "flush.before_activity";
    shm_pubsub::detail::fault_hook() = stop_at;
    Topic inner(o);
    Topic::Subscriber sub(inner, durable());
    Topic::ReadLoan loan;
    sub.take(loan);
    _exit(0);
  }
  CHECK(wait_stopped(flusher));

  const pid_t recoverer = fork_recover(o, "recover.before_orphan_push");
  CHECK(wait_stopped(recoverer));
  CHECK(kill(flusher, SIGCONT) == 0);
  std::this_thread::sleep_for(std::chrono::milliseconds(20));
  const Topic::Snapshot mid = topic.snapshot();
  CHECK(free_count(mid, block) == 0);
  CHECK(mid.blocks[block].queue_refs >= 1);
  CHECK(named_owners_match_free_list(mid));

  CHECK(resume_exit(recoverer));
  CHECK(resume_exit(flusher));

  shm_pubsub::RecoveryReport report;
  CHECK(topic.recover(&report) == Status::kOk);
  CHECK(report.inconsistencies == 0u);
  const Topic::Snapshot after = topic.snapshot();
  CHECK(named_owners_match_free_list(after));
  CHECK(free_count(after, block) == 0 || after.blocks[block].queue_refs == 0);
  if (free_count(after, block) != 0) CHECK(after.blocks[block].queue_refs == 0);
  return g_failures == 0;
}

bool release_after_orphan_scan() {
  ScopedName name("rel_orphan_scan");
  const shm_pubsub::Options o = options_for(name);
  Topic topic(o);
  Topic::Publisher pub(topic);
  Topic::WriteLoan held;
  CHECK(pub.loan(1, held) == Status::kOk);
  held.data()[0] = 'H';
  const uint32_t block = held_block(topic.snapshot());
  CHECK(block < Topic::kBlockCount);

  const pid_t recoverer = fork_recover(o, "recover.before_orphan_push");
  CHECK(wait_stopped(recoverer));
  held.reset();
  const Topic::Snapshot mid = topic.snapshot();
  CHECK(mid.blocks[block].holder_bits == 0);
  CHECK(resume_exit(recoverer));

  shm_pubsub::RecoveryReport report;
  CHECK(topic.recover(&report) == Status::kOk);
  CHECK(report.inconsistencies == 0u);
  const Topic::Snapshot after = topic.snapshot();
  CHECK(free_count(after, block) == 1);
  CHECK(named_owners_match_free_list(after));
  CHECK(after.free_blocks == Topic::kBlockCount);

  Topic::WriteLoan again;
  CHECK(pub.loan(1, again) == Status::kOk);
  again.reset();
  const pid_t dying = fork();
  CHECK(dying >= 0);
  if (dying == 0) {
    prctl(PR_SET_PDEATHSIG, SIGKILL);
    g_stop_at = "release.before_push";
    shm_pubsub::detail::fault_hook() = stop_at;
    Topic inner(o);
    Topic::Publisher child_pub(inner);
    Topic::WriteLoan loan;
    if (child_pub.loan(1, loan) != Status::kOk) _exit(2);
    loan.reset();
    _exit(0);
  }
  CHECK(wait_stopped(dying));
  kill_wait(dying);
  CHECK(topic.recover(&report) == Status::kOk);
  CHECK(report.inconsistencies == 0u);
  CHECK(free_blocks(topic) == Topic::kBlockCount);
  CHECK(named_owners_match_free_list(topic.snapshot()));
  return g_failures == 0;
}

bool release_resume_after_reuse() {
  ScopedName name("rel_resume_reuse");
  const shm_pubsub::Options o = options_for(name);
  Topic topic(o);

  int fds[2];
  CHECK(socketpair(AF_UNIX, SOCK_STREAM, 0, fds) == 0);
  const pid_t releaser = fork();
  CHECK(releaser >= 0);
  if (releaser == 0) {
    prctl(PR_SET_PDEATHSIG, SIGKILL);
    close(fds[0]);
    Topic inner(o);
    Topic::Publisher pub(inner);
    Topic::WriteLoan loan;
    if (pub.loan(1, loan) != Status::kOk) _exit(2);
    loan.data()[0] = 'R';
    const char ready = 'r';
    if (write(fds[1], &ready, 1) != 1) _exit(3);
    char go = 0;
    if (read(fds[1], &go, 1) != 1) _exit(4);
    g_stop_at = "release.before_push";
    shm_pubsub::detail::fault_hook() = stop_at;
    loan.reset();
    _exit(0);
  }
  close(fds[1]);
  char ready = 0;
  CHECK(read(fds[0], &ready, 1) == 1 && ready == 'r');
  const uint32_t block = held_block(topic.snapshot());
  CHECK(block < Topic::kBlockCount);

  const pid_t recoverer = fork_recover(o, "recover.before_orphan_push");
  CHECK(wait_stopped(recoverer));
  const char go = 'g';
  CHECK(write(fds[0], &go, 1) == 1);
  CHECK(wait_stopped(releaser));
  const Topic::Snapshot paused = topic.snapshot();
  CHECK(paused.blocks[block].holder_bits == 0);
  CHECK(free_count(paused, block) == 0);

  CHECK(kill(recoverer, SIGCONT) == 0);
  int recover_status = 0;
  CHECK(waitpid(recoverer, &recover_status, 0) == recoverer);
  CHECK(WIFEXITED(recover_status));

  Topic::Publisher pub(topic);
  Topic::WriteLoan reused;
  CHECK(pub.loan(1, reused) == Status::kOk);
  reused.data()[0] = 'N';
  const uint32_t reused_id = held_block(topic.snapshot());
  CHECK(reused_id == block);
  CHECK(resume_exit(releaser));
  close(fds[0]);
  CHECK(reused.data()[0] == 'N');
  const Topic::Snapshot mid = topic.snapshot();
  CHECK(free_count(mid, block) == 0);
  CHECK(mid.blocks[block].holder_bits != 0);
  reused.reset();

  shm_pubsub::RecoveryReport report;
  CHECK(topic.recover(&report) == Status::kOk);
  CHECK(report.inconsistencies == 0u);
  CHECK(free_blocks(topic) == Topic::kBlockCount);
  CHECK(named_owners_match_free_list(topic.snapshot()));

  const pid_t dying_recover = fork_recover(o, "recover.before_orphan_push");
  CHECK(wait_stopped(dying_recover));
  kill_wait(dying_recover);
  CHECK(topic.recover(&report) == Status::kOk);
  CHECK(report.inconsistencies == 0u);
  CHECK(free_blocks(topic) == Topic::kBlockCount);
  return g_failures == 0;
}

bool same_topic_concurrent_recover() {
  ScopedName name("same_topic_recover");
  const shm_pubsub::Options o = options_for(name);
  Topic topic(o);
  std::atomic<bool> stop{false};
  std::atomic<int> errors{0};
  std::atomic<bool> subscribed{false};
  std::thread sub_thread([&] {
    Topic::Subscriber sub(topic);
    subscribed.store(true);
    while (!stop.load()) {
      Topic::ReadLoan loan;
      const Status taken = sub.take(loan);
      if (taken == Status::kOk && (loan.size() != 1 || loan.data()[0] != 'P')) {
        errors.fetch_add(1);
      }
    }
  });
  while (!subscribed.load()) std::this_thread::yield();
  std::thread pub_thread([&] {
    Topic::Publisher pub(topic);
    while (!stop.load()) {
      Topic::WriteLoan loan;
      if (pub.loan(1, loan) != Status::kOk) continue;
      loan.data()[0] = 'P';
      const Status published = pub.publish(std::move(loan)).status;
      if (published != Status::kOk && published != Status::kQueueFull &&
          published != Status::kNoSubscribers) {
        errors.fetch_add(1);
      }
    }
  });
  std::thread recover_thread([&] {
    for (int i = 0; i < 40; ++i) topic.recover();
  });
  recover_thread.join();
  stop.store(true);
  pub_thread.join();
  sub_thread.join();
  // The recovery thread has stopped. A later publish must still be readable.
  CHECK(errors.load() == 0);
  shm_pubsub::RecoveryReport report;
  topic.collect_garbage();
  CHECK(topic.recover(&report) == Status::kOk);
  CHECK(report.inconsistencies == 0u);
  CHECK(named_owners_match_free_list(topic.snapshot()));
  return errors.load() == 0 && g_failures == 0;
}

bool recoverer_dies_with_all_slots() {
  ScopedName name("recover_all_slots");
  const shm_pubsub::Options o = options_for(name);
  SlotTopic topic(o);
  SlotTopic::Publisher pub(topic);
  SlotTopic::Subscriber sub(topic);
  const pid_t child = fork();
  CHECK(child >= 0);
  if (child == 0) {
    prctl(PR_SET_PDEATHSIG, SIGKILL);
    setenv("SHM_PUBSUB_CRASH_AT", "recover.after_admit_close:1", 1);
    SlotTopic inner(o);
    inner.recover();
    _exit(0);
  }
  int status = 0;
  CHECK(waitpid(child, &status, 0) == child);
  CHECK(WIFSIGNALED(status) && WTERMSIG(status) == SIGKILL);

  const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(3);
  SlotTopic::WriteLoan loan;
  Status loaned = Status::kBusy;
  while (std::chrono::steady_clock::now() < deadline) {
    loaned = pub.loan(1, loan);
    if (loaned == Status::kOk) break;
  }
  CHECK(loaned == Status::kOk);
  if (loaned == Status::kOk) {
    loan.data()[0] = 'Z';
    CHECK(pub.publish(std::move(loan)).status == Status::kOk);
    SlotTopic::ReadLoan got;
    Status taken = Status::kWouldBlock;
    while (std::chrono::steady_clock::now() < deadline) {
      taken = sub.take(got);
      if (taken == Status::kOk) break;
    }
    CHECK(taken == Status::kOk);
    CHECK(got.size() == 1 && got.data()[0] == 'Z');
  }
  shm_pubsub::RecoveryReport report;
  CHECK(topic.recover(&report) == Status::kOk);
  CHECK(report.inconsistencies == 0u);
  return g_failures == 0;
}

bool free_block_with_named_owner() {
  ScopedName name("free_named_owner");
  const shm_pubsub::Options o = options_for(name);
  Topic topic(o);
  Topic::Publisher pub(topic);
  Topic::Subscriber sub(topic, durable());
  CHECK(pub.publish_copy("A", 1).status == Status::kOk);
  Topic::ReadLoan held;
  CHECK(sub.take(held) == Status::kOk);
  const uint32_t block = held_block(topic.snapshot());
  CHECK(block < Topic::kBlockCount);
  CHECK(free_count(topic.snapshot(), block) == 0);
  shm_pubsub::RecoveryReport busy;
  const Status during = topic.recover(&busy);
  const Topic::Snapshot still = topic.snapshot();
  CHECK(free_count(still, block) == 0);
  CHECK(still.blocks[block].holder_bits != 0);
  CHECK(held.data()[0] == 'A');
  CHECK(named_owners_match_free_list(still));
  held.reset();
  shm_pubsub::RecoveryReport report;
  CHECK(topic.recover(&report) == Status::kOk);
  CHECK(report.inconsistencies == 0u);
  const Topic::Snapshot after = topic.snapshot();
  CHECK(named_owners_match_free_list(after));
  CHECK(free_count(after, block) == 1);
  CHECK(after.blocks[block].queue_refs == 0);
  CHECK(after.blocks[block].holder_bits == 0);
  CHECK(during == Status::kOk || during == Status::kBusy);
  return true;
}

}  // namespace

int main() {
  int failed = 0;
  auto run = [&](const char* name, bool (*fn)()) {
    const int before = g_failures;
    const bool ok = fn() && g_failures == before;
    std::printf("%s: %s\n", name, ok ? "pass" : "FAIL");
    if (!ok) ++failed;
  };
  run("flush_after_admit_close", flush_after_admit_close);
  run("release_after_orphan_scan", release_after_orphan_scan);
  run("release_resume_after_reuse", release_resume_after_reuse);
  run("same_topic_concurrent_recover", same_topic_concurrent_recover);
  run("recoverer_dies_with_all_slots", recoverer_dies_with_all_slots);
  run("free_block_with_named_owner", free_block_with_named_owner);
  return failed == 0 && g_failures == 0 ? 0 : 1;
}
