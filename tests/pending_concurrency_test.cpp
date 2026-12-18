// Deterministic interleavings of flush_pending(), resume_flush(),
// enqueue_pending(), release_pending() and park_loan().
// A pending queue reference is released once. The original flusher may be
// stopped with SIGSTOP (still alive) or killed with SIGKILL. A block that is
// still queued, parked or held must not be on the free list.
// Built with SHM_PUBSUB_FAULT_INJECTION.
#include <signal.h>
#include <sys/prctl.h>
#include <sys/socket.h>
#include <sys/wait.h>
#include <unistd.h>

#include <algorithm>
#include <cstring>
#include <string>

#include "test_util.hpp"

using shm_pubsub::Delivery;
using shm_pubsub::Status;
using shm_pubsub::SubscriberOptions;

namespace {

// Two subscriber slots, one loan each: row 0 belongs to the first subscriber
// slot and row 1 to the second. A spare park is forced when row 0 is already
// held by another block.
struct Narrow : shm_pubsub::DefaultConfig {
  static constexpr uint32_t kBlockCount = 32;
  static constexpr uint32_t kQueueCapacity = 4;
  static constexpr uint32_t kMaxPublishers = 2;
  static constexpr uint32_t kMaxSubscribers = 2;
  static constexpr uint32_t kMaxGroups = 1;
  static constexpr uint32_t kMaxLoansPerSubscriber = 1;
};

using Topic = shm_pubsub::Topic<Narrow>;

SubscriberOptions durable() {
  SubscriberOptions w;
  w.group = 1;
  w.delivery = Delivery::kAtLeastOnce;
  w.durable = true;
  return w;
}

void require_exit(bool ok) {
  if (!ok) std::exit(2);
}

std::string sorted_copy(std::string s) {
  std::sort(s.begin(), s.end());
  return s;
}

shm_pubsub::Options options_for(const ScopedName& name) {
  shm_pubsub::Options o;
  o.name = name.name;
  o.self_heal = false;
  o.unlink_on_destroy = false;
  return o;
}

void publish(Topic::Publisher& pub, char c) {
  const shm_pubsub::PublishResult r = pub.publish_copy(&c, 1);
  require_exit(r.status == Status::kOk && r.delivered >= 1);
}

std::string drain_all(Topic::Subscriber& sub) {
  std::string got;
  sub.drain([&](const Topic::ReadLoan& loan) { got.push_back(*loan.data()); });
  return got;
}

const char* g_stop_at = nullptr;
void stop_at(const char* name) {
  if (g_stop_at != nullptr && std::strcmp(name, g_stop_at) == 0) {
    g_stop_at = nullptr;
    raise(SIGSTOP);
  }
}

struct Child {
  pid_t pid = -1;
  int fd = -1;
};

void close_child(Child& c) {
  if (c.fd >= 0) {
    close(c.fd);
    c.fd = -1;
  }
}

void kill_child(Child& c) {
  if (c.pid > 0) {
    kill(c.pid, SIGKILL);
    waitpid(c.pid, nullptr, 0);
    c.pid = -1;
  }
  close_child(c);
}

bool wait_stopped(const Child& c) {
  int status = 0;
  if (waitpid(c.pid, &status, WUNTRACED) != c.pid || !WIFSTOPPED(status)) {
    kill(c.pid, SIGKILL);
    waitpid(c.pid, nullptr, 0);
    return false;
  }
  return true;
}

// Joins, writes 'j', waits for 'g', takes one message, writes its byte and pauses.
Child arm_holder(const shm_pubsub::Options& o) {
  int fds[2];
  require_exit(socketpair(AF_UNIX, SOCK_STREAM, 0, fds) == 0);
  const pid_t pid = fork();
  require_exit(pid >= 0);
  if (pid == 0) {
    prctl(PR_SET_PDEATHSIG, SIGKILL);
    close(fds[0]);
    Topic t(o);
    Topic::Subscriber s(t, durable());
    const char joined = 'j';
    if (write(fds[1], &joined, 1) != 1) _exit(2);
    char go = 0;
    if (read(fds[1], &go, 1) != 1) _exit(3);
    Topic::ReadLoan loan;
    unsigned char held = 0;
    for (;;) {
      if (s.take(loan) == Status::kOk) {
        held = static_cast<unsigned char>(loan.data()[0]);
        break;
      }
    }
    if (write(fds[1], &held, 1) != 1) _exit(4);
    pause();
    _exit(0);
  }
  close(fds[1]);
  Child c;
  c.pid = pid;
  c.fd = fds[0];
  char joined = 0;
  require_exit(read(c.fd, &joined, 1) == 1 && joined == 'j');
  return c;
}

void release_holder(Child& c) {
  const char go = 'g';
  require_exit(write(c.fd, &go, 1) == 1);
}

void erase_letter(std::string& expect, char c) {
  const size_t at = expect.find(c);
  if (at != std::string::npos) expect.erase(at, 1);
}

unsigned char held_byte(Child& c) {
  unsigned char held = 0;
  require_exit(read(c.fd, &held, 1) == 1);
  return held;
}

// Stops inside take() at `point`. After SIGCONT, writes the payload byte it
// took, or 0 when take() did not return a message, then releases it.
Child stop_in_take(const shm_pubsub::Options& o, const char* point) {
  int fds[2];
  require_exit(pipe(fds) == 0);
  const pid_t pid = fork();
  require_exit(pid >= 0);
  if (pid == 0) {
    prctl(PR_SET_PDEATHSIG, SIGKILL);
    close(fds[0]);
    unsigned char taken = 0;
    {
      Topic t(o);
      Topic::Subscriber s(t, durable());
      g_stop_at = point;
      shm_pubsub::detail::fault_hook() = stop_at;
      Topic::ReadLoan loan;
      if (s.take(loan) == Status::kOk && loan.size() == 1)
        taken = static_cast<unsigned char>(loan.data()[0]);
      shm_pubsub::detail::fault_hook() = nullptr;
    }
    if (write(fds[1], &taken, 1) != 1) _exit(2);
    _exit(0);
  }
  close(fds[1]);
  Child c;
  c.pid = pid;
  c.fd = fds[0];
  return c;
}

bool resume_child(Child& c, unsigned char& taken) {
  if (kill(c.pid, SIGCONT) != 0) return false;
  const bool got = read(c.fd, &taken, 1) == 1;
  close_child(c);
  int code = 0;
  const bool exited =
      waitpid(c.pid, &code, 0) == c.pid && WIFEXITED(code) && WEXITSTATUS(code) == 0;
  c.pid = -1;
  return got && exited;
}

uint32_t visible_holds(Topic& topic) {
  const auto snap = topic.snapshot();
  uint32_t n = 0;
  if (const auto* g = snap.group(1)) n += g->queue_depth;
  for (size_t i = 0; i < snap.slots.size(); ++i) n += snap.slots[i].held_loans;
  return n;
}

// A block on the free list while a queue cell or loan still names it makes
// free + visible holds exceed the pool, or recover() counts an inconsistency.
bool no_early_free(Topic& topic, const char* label) {
  const uint32_t free = free_blocks(topic);
  const uint32_t holds = visible_holds(topic);
  const bool listed = topic.snapshot().free_list_consistent;
  shm_pubsub::RecoveryReport report;
  const Status status = topic.recover(&report);
  const bool counts = free + holds <= Topic::kBlockCount;
  const bool repair =
      status == Status::kBusy || (status == Status::kOk && report.inconsistencies == 0 && listed);
  if (!counts || !repair) {
    std::fprintf(stderr, "  %s: free=%u holds=%u list=%d recover=%s inconsistencies=%u\n", label,
                 free, holds, listed, shm_pubsub::to_string(status), report.inconsistencies);
    return false;
  }
  return true;
}

bool settle(Topic& topic, const std::string& expect, const char* label) {
  Topic::Subscriber sub(topic, durable());
  const std::string got = sorted_copy(drain_all(sub));
  topic.collect_garbage();
  shm_pubsub::RecoveryReport report;
  const Status status = topic.recover(&report);
  const bool ok = got == sorted_copy(expect) && status == Status::kOk &&
                  report.inconsistencies == 0 && topic.snapshot().free_list_consistent &&
                  free_blocks(topic) == Topic::kBlockCount;
  std::printf("  %s: got=\"%s\" expect=\"%s\" recover=%s inconsistencies=%u free=%u/%u\n", label,
              got.c_str(), sorted_copy(expect).c_str(), shm_pubsub::to_string(status),
              report.inconsistencies, free_blocks(topic), Topic::kBlockCount);
  return ok;
}

std::string fill_queue(Topic::Publisher& pub) {
  std::string letters;
  for (uint32_t i = 0; i < Topic::kQueueCapacity; ++i) {
    const char c = static_cast<char>('B' + i);
    publish(pub, c);
    letters.push_back(c);
  }
  return letters;
}

// Publishes A, lets `holder` take it, fills the queue and reclaims the holder.
// A is parked. The queue holds `backlog`. `expect` is A plus that backlog.
void park_a(const shm_pubsub::Options& o, Topic& topic, Topic::Publisher& pub, std::string& expect,
            std::string& backlog) {
  Child holder = arm_holder(o);
  publish(pub, 'A');
  release_holder(holder);
  require_exit(held_byte(holder) == static_cast<unsigned char>('A'));
  backlog = fill_queue(pub);
  require_exit(topic.snapshot().group(1)->queue_depth == Topic::kQueueCapacity);
  kill_child(holder);
  require_exit(topic.collect_garbage() >= 1);
  expect = std::string("A") + backlog;
}

// The original flusher stops after the parked block is on the ring and before
// its pending reference is dropped. Another flush must not drop that
// reference as well when the flusher continues.
bool two_flushers_one_row() {
  ScopedName name("pending_two_flush");
  const shm_pubsub::Options o = options_for(name);
  Topic topic(o);
  Topic::Publisher pub(topic);
  std::string expect;
  std::string backlog;
  park_a(o, topic, pub, expect, backlog);

  Topic::Subscriber opener(topic, durable());
  Topic::ReadLoan opened;
  require_exit(opener.take(opened) == Status::kOk && opened.size() == 1);
  const char consumed = opened.data()[0];
  opened.reset();
  erase_letter(expect, consumed);

  Child flusher = stop_in_take(o, "pending.after_enqueue");
  require_exit(wait_stopped(flusher));
  topic.collect_garbage();
  const bool while_stopped = no_early_free(topic, "two_flushers/stopped");
  unsigned char taken = 0;
  const bool resumed = resume_child(flusher, taken);
  if (taken != 0) erase_letter(expect, static_cast<char>(taken));
  const bool after = no_early_free(topic, "two_flushers/resumed");
  const bool all = settle(topic, expect, "two_flushers");
  return while_stopped && resumed && after && all;
}

// The flusher has added a ring reference and is stopped before the enqueue.
// A takeover must not fold that reference away and then let the flusher drop
// the pending reference too.
bool paused_before_enqueue() {
  ScopedName name("pending_before_enqueue");
  const shm_pubsub::Options o = options_for(name);
  Topic topic(o);
  Topic::Publisher pub(topic);
  std::string expect;
  std::string backlog;
  park_a(o, topic, pub, expect, backlog);

  Child flusher = stop_in_take(o, "pending.before_enqueue");
  require_exit(wait_stopped(flusher));
  topic.collect_garbage();
  const bool while_stopped = no_early_free(topic, "before_enqueue/stopped");
  unsigned char taken = 0;
  const bool resumed = resume_child(flusher, taken);
  if (taken != 0) erase_letter(expect, static_cast<char>(taken));
  const bool after = no_early_free(topic, "before_enqueue/resumed");
  const bool all = settle(topic, expect, "before_enqueue");
  return while_stopped && resumed && after && all;
}

// take(), collect_garbage() and recover() run while the flusher is stopped
// inside the handoff, then the flusher continues.
bool take_gc_recover_together() {
  ScopedName name("pending_take_gc_recover");
  const shm_pubsub::Options o = options_for(name);
  Topic topic(o);
  Topic::Publisher pub(topic);
  std::string expect;
  std::string backlog;
  park_a(o, topic, pub, expect, backlog);

  Topic::Subscriber opener(topic, durable());
  Topic::ReadLoan opened;
  require_exit(opener.take(opened) == Status::kOk && opened.size() == 1);
  erase_letter(expect, opened.data()[0]);
  opened.reset();

  Child flusher = stop_in_take(o, "pending.after_enqueue");
  require_exit(wait_stopped(flusher));
  shm_pubsub::RecoveryReport report;
  const Status recovered = topic.recover(&report);
  topic.collect_garbage();
  Topic::ReadLoan extra;
  const Status took = opener.take(extra);
  if (took == Status::kOk && extra.size() == 1) {
    erase_letter(expect, extra.data()[0]);
    extra.reset();
  }
  const bool while_stopped = no_early_free(topic, "together/stopped");
  unsigned char taken = 0;
  const bool resumed = resume_child(flusher, taken);
  if (taken != 0) erase_letter(expect, static_cast<char>(taken));
  const bool after = no_early_free(topic, "together/resumed");
  const bool all = settle(topic, expect, "together");
  std::printf("  together: recover_while_stopped=%s take=%s\n", shm_pubsub::to_string(recovered),
              shm_pubsub::to_string(took));
  return recovered != Status::kCorrupted && while_stopped && resumed && after && all;
}

// The cell is published and the process is killed before the group tag. The
// row is not the loan's home (that home still holds A), so it is a spare.
bool kill_spare_reserve() {
  ScopedName name("pending_spare");
  const shm_pubsub::Options o = options_for(name);
  Topic topic(o);
  Topic::Publisher pub(topic);
  std::string expect;
  std::string backlog;
  park_a(o, topic, pub, expect, backlog);

  Child second = arm_holder(o);
  release_holder(second);
  require_exit(held_byte(second) != 0);
  // The take freed one cell and the letter stays in `expect`: it is held, not
  // consumed. Fill the queue so the next reclaim has to park.
  publish(pub, 'Z');
  expect.push_back('Z');
  require_exit(topic.snapshot().group(1)->queue_depth == Topic::kQueueCapacity);
  kill_child(second);

  const pid_t pid = fork();
  require_exit(pid >= 0);
  if (pid == 0) {
    setenv("SHM_PUBSUB_CRASH_AT", "pending.after_reserve:1", 1);
    Topic t(o);
    t.collect_garbage();
    _exit(0);
  }
  int status = 0;
  require_exit(waitpid(pid, &status, 0) == pid);
  const bool killed = WIFSIGNALED(status) && WTERMSIG(status) == SIGKILL;
  if (!killed) {
    std::fprintf(stderr, "  spare: reclaimer status %d\n", status);
  }
  topic.collect_garbage();
  const bool all = settle(topic, expect, "spare");
  return killed && all;
}

// The flusher has cleared the pending cell and is stopped before dropping the
// tag. The slot that owns that row then dies holding another block. Parking
// that block must not treat the half-cleared row as its queue reference.
bool clear_then_reuse() {
  ScopedName name("pending_reuse");
  const shm_pubsub::Options o = options_for(name);
  Topic topic(o);
  Topic::Publisher pub(topic);
  std::string expect;
  std::string backlog;
  park_a(o, topic, pub, expect, backlog);

  Child owner = arm_holder(o);
  release_holder(owner);
  const char held = static_cast<char>(held_byte(owner));
  publish(pub, 'Z');
  expect.push_back('Z');
  require_exit(topic.snapshot().group(1)->queue_depth == Topic::kQueueCapacity);

  // One take frees a cell while the queue is full (the flush cannot finish).
  // The next take, now with room, stops after clearing the pending cell.
  int fds[2];
  require_exit(socketpair(AF_UNIX, SOCK_STREAM, 0, fds) == 0);
  const pid_t pid = fork();
  require_exit(pid >= 0);
  if (pid == 0) {
    prctl(PR_SET_PDEATHSIG, SIGKILL);
    close(fds[0]);
    unsigned char byte = 0;
    unsigned char again = 0;
    {
      Topic t(o);
      Topic::Subscriber s(t, durable());
      Topic::ReadLoan first;
      if (s.take(first) != Status::kOk) _exit(3);
      byte = static_cast<unsigned char>(first.data()[0]);
      first.reset();
      if (write(fds[1], &byte, 1) != 1) _exit(4);
      char go = 0;
      if (read(fds[1], &go, 1) != 1) _exit(5);
      g_stop_at = "pending.after_cell_clear";
      shm_pubsub::detail::fault_hook() = stop_at;
      Topic::ReadLoan second;
      if (s.take(second) == Status::kOk && second.size() == 1) {
        again = static_cast<unsigned char>(second.data()[0]);
      }
      shm_pubsub::detail::fault_hook() = nullptr;
    }
    if (write(fds[1], &again, 1) != 1) _exit(6);
    _exit(0);
  }
  close(fds[1]);
  Child flusher;
  flusher.pid = pid;
  flusher.fd = fds[0];
  unsigned char freed = 0;
  require_exit(read(flusher.fd, &freed, 1) == 1);
  erase_letter(expect, static_cast<char>(freed));
  const char go = 'g';
  require_exit(write(flusher.fd, &go, 1) == 1);
  require_exit(wait_stopped(flusher));

  kill_child(owner);
  topic.collect_garbage();
  const bool while_stopped = no_early_free(topic, "reuse/stopped");
  unsigned char taken = 0;
  const bool resumed = resume_child(flusher, taken);
  if (taken != 0) erase_letter(expect, static_cast<char>(taken));
  // The owner's held byte is still owed: park must have kept it.
  if (expect.find(held) == std::string::npos) expect.push_back(held);
  const bool after = no_early_free(topic, "reuse/resumed");
  const bool all = settle(topic, expect, "reuse");
  return while_stopped && resumed && after && all;
}

// Killed after the pending cell is cleared and before its queue reference is
// dropped. The message stays queued. recover() / the next reclaim folds the
// extra reference instead of freeing the block.
bool kill_during_clear() {
  ScopedName name("pending_kill_clear");
  const shm_pubsub::Options o = options_for(name);
  Topic topic(o);
  Topic::Publisher pub(topic);
  std::string expect;
  std::string backlog;
  park_a(o, topic, pub, expect, backlog);

  Topic::Subscriber opener(topic, durable());
  Topic::ReadLoan opened;
  require_exit(opener.take(opened) == Status::kOk);
  erase_letter(expect, opened.data()[0]);
  opened.reset();

  const pid_t pid = fork();
  require_exit(pid >= 0);
  if (pid == 0) {
    setenv("SHM_PUBSUB_CRASH_AT", "pending.after_cell_clear:1", 1);
    Topic t(o);
    Topic::Subscriber s(t, durable());
    Topic::ReadLoan loan;
    s.take(loan);
    _exit(0);
  }
  int status = 0;
  require_exit(waitpid(pid, &status, 0) == pid);
  const bool killed = WIFSIGNALED(status) && WTERMSIG(status) == SIGKILL;
  topic.collect_garbage();
  const bool all = settle(topic, expect, "kill_clear");
  return killed && all;
}

}  // namespace

int main() {
  int cases = 0;
  int failed = 0;
  auto run = [&](const char* name, bool (*fn)()) {
    ++cases;
    const bool ok = fn();
    std::printf("%s: %s\n", name, ok ? "pass" : "FAIL");
    if (!ok) ++failed;
  };
  run("two_flushers_one_row", two_flushers_one_row);
  run("paused_before_enqueue", paused_before_enqueue);
  run("take_gc_recover_together", take_gc_recover_together);
  run("kill_spare_reserve", kill_spare_reserve);
  run("clear_then_reuse", clear_then_reuse);
  run("kill_during_clear", kill_during_clear);
  std::printf("pending_concurrency_test: %d/%d passed\n", cases - failed, cases);
  if (failed) g_failures += failed;
  return finish("pending_concurrency_test");
}
