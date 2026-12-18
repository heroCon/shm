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
#include <vector>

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

SubscriberOptions durable_group(uint32_t group) {
  SubscriberOptions w;
  w.group = group;
  w.delivery = Delivery::kAtLeastOnce;
  w.durable = true;
  return w;
}

SubscriberOptions durable() { return durable_group(1); }

void require_exit_at(bool ok, const char* file, int line) {
  if (!ok) {
    std::fprintf(stderr, "require_exit %s:%d\n", file, line);
    std::exit(2);
  }
}
#define require_exit(ok) require_exit_at((ok), __FILE__, __LINE__)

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

// Free-list ids must not name a block a queue cell, loan or pending row still
// references. Checked before recover(), which would repair the overlap.
template <class TopicType>
bool owned_not_free(TopicType& topic, const char* label) {
  const auto snap = topic.snapshot();
  std::vector<char> owned(TopicType::kBlockCount, 0);
  for (uint32_t id : snap.referenced_blocks) {
    if (id < TopicType::kBlockCount) owned[id] = 1;
  }
  for (uint32_t id : snap.free_ids) {
    if (id < TopicType::kBlockCount && owned[id]) {
      std::fprintf(stderr, "  %s: block %u is free and still referenced\n", label, id);
      return false;
    }
  }
  if (!snap.free_list_consistent) {
    std::fprintf(stderr, "  %s: free list is inconsistent\n", label);
    return false;
  }
  return true;
}

// A block on the free list while a queue cell, loan or pending row still names
// it is a lost reference. recover() is reported separately and must not be
// what hides the overlap.
bool no_early_free(Topic& topic, const char* label) {
  const uint32_t free = free_blocks(topic);
  const uint32_t holds = visible_holds(topic);
  const bool disjoint = owned_not_free(topic, label);
  shm_pubsub::RecoveryReport report;
  const Status status = topic.recover(&report);
  const bool counts = free + holds <= Topic::kBlockCount;
  const bool repair =
      status == Status::kBusy || (status == Status::kOk && report.inconsistencies == 0);
  if (!disjoint || !counts || !repair) {
    std::fprintf(stderr, "  %s: free=%u holds=%u recover=%s inconsistencies=%u\n", label, free,
                 holds, shm_pubsub::to_string(status), report.inconsistencies);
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
  if (recovered != Status::kBusy) {
    std::fprintf(stderr, "  together: recover while flusher stopped was %s, want busy\n",
                 shm_pubsub::to_string(recovered));
  }
  return recovered == Status::kBusy && while_stopped && resumed && after && all;
}

// The claim is one word, so group, cell and generation are published together.
// The process is killed after that word and before the row is armed. The row
// is not the loan's home (that home still holds A), so it is a spare.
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

// The flusher has CAS-cleared the pending word and is killed before dropping
// the queue unit. The slot that owns that row then dies holding another block.
// Parking that block must not treat the cleared row as its queue reference.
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

// Both subscriber slots are occupied, so collect_garbage() cannot borrow an
// executor. It must not start a flush. The parked message stays referenced
// until a later take() has a free queue cell.
bool pending_gc_no_free_slot() {
  ScopedName name("pending_gc_noslot");
  const shm_pubsub::Options o = options_for(name);
  Topic topic(o);
  Topic::Publisher pub(topic);
  std::string expect;
  std::string backlog;
  park_a(o, topic, pub, expect, backlog);

  auto occupy = [&]() {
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
      char cmd = 0;
      if (read(fds[1], &cmd, 1) != 1) _exit(3);
      _exit(0);
    }
    close(fds[1]);
    Child c;
    c.pid = pid;
    c.fd = fds[0];
    char joined = 0;
    require_exit(read(c.fd, &joined, 1) == 1 && joined == 'j');
    return c;
  };
  Child seat_a = occupy();
  Child seat_b = occupy();

  const pid_t pid = fork();
  require_exit(pid >= 0);
  if (pid == 0) {
    prctl(PR_SET_PDEATHSIG, SIGKILL);
    g_stop_at = "pending.before_enqueue";
    shm_pubsub::detail::fault_hook() = stop_at;
    Topic t(o);
    t.collect_garbage();
    _exit(0);
  }
  int status = 0;
  require_exit(waitpid(pid, &status, WUNTRACED) == pid);
  const bool stopped = WIFSTOPPED(status);
  if (stopped) {
    // The unguarded flush added a speculative reference. Free one slot and let
    // a take that cannot see an executor recount it away; the resumed flusher
    // then drops it again.
    const char quit = 'q';
    require_exit(write(seat_a.fd, &quit, 1) == 1);
    int code = 0;
    require_exit(waitpid(seat_a.pid, &code, 0) == seat_a.pid);
    seat_a.pid = -1;
    close_child(seat_a);
    Topic::Subscriber racer(topic, durable());
    Topic::ReadLoan loan;
    racer.take(loan);
    if (loan) loan.reset();
    kill(pid, SIGCONT);
    waitpid(pid, &status, 0);
    const bool intact = owned_not_free(topic, "gc_noslot/raced");
    std::fprintf(stderr, "  gc_noslot: collect_garbage flushed with no free slot\n");
    kill_child(seat_b);
    return intact && false;
  }
  require_exit(WIFEXITED(status) && WEXITSTATUS(status) == 0);
  const bool while_idle = owned_not_free(topic, "gc_noslot/deferred");
  const char quit = 'q';
  require_exit(write(seat_a.fd, &quit, 1) == 1);
  require_exit(write(seat_b.fd, &quit, 1) == 1);
  int code = 0;
  require_exit(waitpid(seat_a.pid, &code, 0) == seat_a.pid);
  require_exit(waitpid(seat_b.pid, &code, 0) == seat_b.pid);
  seat_a.pid = seat_b.pid = -1;
  close_child(seat_a);
  close_child(seat_b);
  const bool all = settle(topic, expect, "gc_noslot");
  return while_idle && all;
}

// recover() itself is the flusher and is stopped after adding the speculative
// reference. A concurrent take() must not recount that reference away.
bool pending_recover_unjournaled() {
  ScopedName name("pending_recover_journal");
  const shm_pubsub::Options o = options_for(name);
  Topic topic(o);
  Topic::Publisher pub(topic);
  std::string expect;
  std::string backlog;
  park_a(o, topic, pub, expect, backlog);
  // One live subscriber, so one subscriber slot stays free for recover().
  Topic::Subscriber live(topic, durable());

  const pid_t pid = fork();
  require_exit(pid >= 0);
  if (pid == 0) {
    prctl(PR_SET_PDEATHSIG, SIGKILL);
    g_stop_at = "pending.before_enqueue";
    shm_pubsub::detail::fault_hook() = stop_at;
    Topic t(o);
    t.recover();
    _exit(0);
  }
  int status = 0;
  require_exit(waitpid(pid, &status, WUNTRACED) == pid);
  require_exit(WIFSTOPPED(status));
  Topic::ReadLoan loan;
  live.take(loan);
  if (loan && loan.size() == 1) erase_letter(expect, loan.data()[0]);
  if (loan) loan.reset();
  const bool intact = owned_not_free(topic, "recover_journal/stopped");
  shm_pubsub::RecoveryReport report;
  const Status busy = topic.recover(&report);
  if (busy != Status::kBusy) {
    std::fprintf(stderr, "  recover_journal: second recover was %s, want busy\n",
                 shm_pubsub::to_string(busy));
  }
  require_exit(kill(pid, SIGCONT) == 0);
  require_exit(waitpid(pid, &status, 0) == pid);
  const bool finished = WIFEXITED(status) && WEXITSTATUS(status) == 0;
  const bool all = settle(topic, expect, "recover_journal");
  return intact && busy == Status::kBusy && finished && all;
}

// Four subscriber slots and a one-cell queue. A seat can hold the row's home
// slot until the flusher has taken a different slot, and one slot stays free
// so collect_garbage() can borrow an executor. The dying holder and its
// replacement then share one pending row.
struct RaceConfig : shm_pubsub::DefaultConfig {
  static constexpr uint32_t kBlockCount = 24;
  static constexpr uint32_t kQueueCapacity = 2;
  static constexpr uint32_t kMaxPublishers = 1;
  static constexpr uint32_t kMaxSubscribers = 4;
  static constexpr uint32_t kMaxGroups = 2;
  static constexpr uint32_t kMaxLoansPerPublisher = 1;
  static constexpr uint32_t kMaxLoansPerSubscriber = 1;
};

using Race = shm_pubsub::Topic<RaceConfig>;

struct PendingView {
  uint32_t block = 0;
  uint32_t row = 0;
  uint32_t group = 0;
};

template <class TopicType>
PendingView only_pending(TopicType& topic) {
  const auto snap = topic.snapshot();
  require_exit(snap.pending_blocks.size() == 1 && snap.pending_rows.size() == 1 &&
               snap.pending_groups.size() == 1);
  PendingView view;
  view.block = snap.pending_blocks[0];
  view.row = snap.pending_rows[0];
  view.group = snap.pending_groups[0];
  return view;
}

template <class TopicType>
void publish_on(typename TopicType::Publisher& pub, char c) {
  const shm_pubsub::PublishResult r = pub.publish_copy(&c, 1);
  require_exit(r.status == Status::kOk && r.delivered >= 1);
}

template <class TopicType>
char take_one(typename TopicType::Subscriber& sub) {
  typename TopicType::ReadLoan loan;
  require_exit(sub.take(loan) == Status::kOk && loan.size() == 1);
  const char c = loan.data()[0];
  loan.reset();
  return c;
}

// Joins `group` and waits for one byte, then exits. Occupies a subscriber slot.
template <class TopicType>
Child sit(const shm_pubsub::Options& o, uint32_t group) {
  int fds[2];
  require_exit(socketpair(AF_UNIX, SOCK_STREAM, 0, fds) == 0);
  const pid_t pid = fork();
  require_exit(pid >= 0);
  if (pid == 0) {
    prctl(PR_SET_PDEATHSIG, SIGKILL);
    close(fds[0]);
    TopicType t(o);
    SubscriberOptions opt = durable_group(group);
    opt.overflow = shm_pubsub::Overflow::kDropOldest;
    typename TopicType::Subscriber s(t, opt);
    const char joined = 'j';
    if (write(fds[1], &joined, 1) != 1) _exit(2);
    char cmd = 0;
    if (read(fds[1], &cmd, 1) != 1) _exit(3);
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

void dismiss(Child& c) {
  const char quit = 'q';
  require_exit(write(c.fd, &quit, 1) == 1);
  int status = 0;
  require_exit(waitpid(c.pid, &status, 0) == c.pid && WIFEXITED(status) &&
               WEXITSTATUS(status) == 0);
  c.pid = -1;
  close_child(c);
}

template <class TopicType>
Child hold_until_killed(const shm_pubsub::Options& o, uint32_t group) {
  int fds[2];
  require_exit(socketpair(AF_UNIX, SOCK_STREAM, 0, fds) == 0);
  const pid_t pid = fork();
  require_exit(pid >= 0);
  if (pid == 0) {
    prctl(PR_SET_PDEATHSIG, SIGKILL);
    close(fds[0]);
    TopicType t(o);
    SubscriberOptions opt = durable_group(group);
    opt.overflow = shm_pubsub::Overflow::kDropOldest;
    typename TopicType::Subscriber s(t, opt);
    const char joined = 'j';
    if (write(fds[1], &joined, 1) != 1) _exit(2);
    char go = 0;
    if (read(fds[1], &go, 1) != 1) _exit(3);
    typename TopicType::ReadLoan loan;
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

// Stops the child at `point` inside take() on `group`. After SIGCONT it writes
// the byte take() returned.
pid_t stop_take(const shm_pubsub::Options& o, uint32_t group, const char* point, int& read_fd) {
  int fds[2];
  require_exit(pipe(fds) == 0);
  const pid_t pid = fork();
  require_exit(pid >= 0);
  if (pid == 0) {
    prctl(PR_SET_PDEATHSIG, SIGKILL);
    close(fds[0]);
    unsigned char taken = 0;
    {
      Race t(o);
      SubscriberOptions opt = durable_group(group);
      opt.overflow = shm_pubsub::Overflow::kDropOldest;
      Race::Subscriber s(t, opt);
      g_stop_at = point;
      shm_pubsub::detail::fault_hook() = stop_at;
      Race::ReadLoan loan;
      if (s.take(loan) == Status::kOk && loan.size() == 1)
        taken = static_cast<unsigned char>(loan.data()[0]);
    }
    if (write(fds[1], &taken, 1) != 1) _exit(2);
    _exit(0);
  }
  close(fds[1]);
  read_fd = fds[0];
  return pid;
}

pid_t stop_gc(const shm_pubsub::Options& o, const char* point) {
  const pid_t pid = fork();
  require_exit(pid >= 0);
  if (pid == 0) {
    prctl(PR_SET_PDEATHSIG, SIGKILL);
    g_stop_at = point;
    shm_pubsub::detail::fault_hook() = stop_at;
    Race t(o);
    t.collect_garbage();
    _exit(0);
  }
  return pid;
}

bool wait_stop(pid_t pid) {
  int status = 0;
  if (waitpid(pid, &status, WUNTRACED) != pid || !WIFSTOPPED(status)) {
    std::fprintf(stderr, "  wait_stop: pid %d status %d\n", static_cast<int>(pid), status);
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

SubscriberOptions race_member(uint32_t group) {
  SubscriberOptions opt = durable_group(group);
  opt.overflow = shm_pubsub::Overflow::kDropOldest;
  return opt;
}

// Parks A on the second subscriber slot's row and leaves that row Armed, with
// the home slot occupied again so the next subscriber is not that slot.
// `seat_home` is the occupant. One backlog cell is still queued. Returns the parked view.
PendingView park_on_second_row(const shm_pubsub::Options& o, Race& topic, Race::Publisher& pub,
                               Child& seat_low, Child& seat_home) {
  seat_low = sit<Race>(o, 1);
  Child holder = hold_until_killed<Race>(o, 1);
  publish_on<Race>(pub, 'A');
  release_holder(holder);
  require_exit(held_byte(holder) == static_cast<unsigned char>('A'));
  publish_on<Race>(pub, 'B');
  publish_on<Race>(pub, 'C');
  require_exit(topic.snapshot().group(1)->queue_depth == Race::kQueueCapacity);
  kill_child(holder);
  require_exit(topic.collect_garbage() >= 1);
  seat_home = sit<Race>(o, 1);
  {
    Race::Subscriber opener(topic, race_member(1));
    // The flush runs while the queue is full, so A stays armed and one cell frees.
    require_exit(take_one<Race>(opener) == 'B');
  }
  return only_pending(topic);
}

void consume(Race& topic, const char* letters) {
  Race::Subscriber opener(topic, race_member(1));
  for (const char* p = letters; *p; ++p) require_exit(take_one<Race>(opener) == *p);
}

// The flusher is stopped with the old row word. The row is finished, the block
// is freed and claimed again with the same block id and attempt. Resuming the
// flusher must not clear the new claim.
bool pending_same_cell_aba() {
  ScopedName name("pending_same_cell");
  const shm_pubsub::Options o = options_for(name);
  Race topic(o);
  Race::Publisher pub(topic);
  Child seat_low;
  Child seat_home;
  const PendingView original = park_on_second_row(o, topic, pub, seat_low, seat_home);

  int taken_fd = -1;
  const pid_t flusher = stop_take(o, 1, "pending.after_enqueue", taken_fd);
  require_exit(wait_stop(flusher));
  const PendingView flushing = only_pending(topic);
  require_exit(flushing.block == original.block && flushing.row == original.row &&
               flushing.group == 1);

  topic.collect_garbage();
  consume(topic, "CA");
  dismiss(seat_home);

  publish_on<Race>(pub, 'Z');
  Child again = hold_until_killed<Race>(o, 1);
  release_holder(again);
  require_exit(held_byte(again) == static_cast<unsigned char>('Z'));
  publish_on<Race>(pub, 'Y');
  publish_on<Race>(pub, 'X');
  require_exit(topic.snapshot().group(1)->queue_depth == Race::kQueueCapacity);
  kill_child(again);

  const pid_t parker = stop_gc(o, "pending.after_reserve");
  require_exit(wait_stop(parker));
  const PendingView reused = only_pending(topic);
  std::printf("  aba: block %u->%u row %u->%u\n", original.block, reused.block, original.row,
              reused.row);
  require_exit(reused.block == original.block && reused.row == original.row && reused.group == 1);
  const bool claimed = owned_not_free(topic, "aba/claimed");

  unsigned char taken = 0;
  require_exit(kill(flusher, SIGCONT) == 0);
  require_exit(read(taken_fd, &taken, 1) == 1);
  close(taken_fd);
  int status = 0;
  require_exit(waitpid(flusher, &status, 0) == flusher && WIFEXITED(status) &&
               WEXITSTATUS(status) == 0);
  require_exit(taken == static_cast<unsigned char>('Y'));
  const PendingView survived = only_pending(topic);
  const bool kept = survived.block == reused.block && survived.row == reused.row &&
                    survived.group == 1 && owned_not_free(topic, "aba/after_stale_clear");

  require_exit(resume_exit(parker));
  dismiss(seat_low);
  Race::Subscriber drain(topic, race_member(1));
  std::string got;
  drain.drain([&](const Race::ReadLoan& loan) { got.push_back(*loan.data()); });
  topic.collect_garbage();
  shm_pubsub::RecoveryReport report;
  const Status recovered = topic.recover(&report);
  const bool all = got == "XZ" && recovered == Status::kOk && report.inconsistencies == 0 &&
                   owned_not_free(topic, "aba/settled") && free_blocks(topic) == Race::kBlockCount;
  std::printf("  aba: got=\"%s\" recover=%s inconsistencies=%u free=%u/%u\n", got.c_str(),
              shm_pubsub::to_string(recovered), report.inconsistencies, free_blocks(topic),
              Race::kBlockCount);
  return claimed && kept && all;
}

// A second observer copies the Flushing word and stops. The row is then
// cleared and claimed again. The observer must not treat a reread as
// permission to clear the new claim.
bool pending_stale_resume() {
  ScopedName name("pending_stale_resume");
  const shm_pubsub::Options o = options_for(name);
  Race topic(o);
  Race::Publisher pub(topic);
  Child seat_low;
  Child seat_home;
  const PendingView original = park_on_second_row(o, topic, pub, seat_low, seat_home);

  int flusher_fd = -1;
  const pid_t flusher = stop_take(o, 1, "pending.before_enqueue", flusher_fd);
  require_exit(wait_stop(flusher));
  int observer_fd = -1;
  const pid_t observer = stop_take(o, 1, "pending.resume_enter", observer_fd);
  require_exit(wait_stop(observer));

  unsigned char flushed = 0;
  require_exit(kill(flusher, SIGCONT) == 0);
  require_exit(read(flusher_fd, &flushed, 1) == 1);
  close(flusher_fd);
  int status = 0;
  require_exit(waitpid(flusher, &status, 0) == flusher && WIFEXITED(status) &&
               WEXITSTATUS(status) == 0);
  require_exit(flushed == static_cast<unsigned char>('C'));
  consume(topic, "A");
  dismiss(seat_home);

  publish_on<Race>(pub, 'Z');
  Child again = hold_until_killed<Race>(o, 1);
  release_holder(again);
  require_exit(held_byte(again) == static_cast<unsigned char>('Z'));
  publish_on<Race>(pub, 'Y');
  publish_on<Race>(pub, 'X');
  require_exit(topic.snapshot().group(1)->queue_depth == Race::kQueueCapacity);
  kill_child(again);
  const pid_t parker = stop_gc(o, "pending.after_reserve");
  require_exit(wait_stop(parker));
  const PendingView reused = only_pending(topic);
  std::printf("  resume: block %u->%u row %u->%u\n", original.block, reused.block, original.row,
              reused.row);
  require_exit(reused.block == original.block && reused.row == original.row);

  unsigned char observed = 0;
  require_exit(kill(observer, SIGCONT) == 0);
  require_exit(read(observer_fd, &observed, 1) == 1);
  close(observer_fd);
  require_exit(waitpid(observer, &status, 0) == observer && WIFEXITED(status) &&
               WEXITSTATUS(status) == 0);
  const PendingView survived = only_pending(topic);
  const bool kept = observed == static_cast<unsigned char>('Y') && survived.block == reused.block &&
                    survived.row == reused.row && owned_not_free(topic, "resume/after_stale");

  require_exit(resume_exit(parker));
  dismiss(seat_low);
  Race::Subscriber drain(topic, race_member(1));
  std::string got;
  drain.drain([&](const Race::ReadLoan& loan) { got.push_back(*loan.data()); });
  topic.collect_garbage();
  shm_pubsub::RecoveryReport report;
  const Status recovered = topic.recover(&report);
  const bool all = got == "XZ" && recovered == Status::kOk && report.inconsistencies == 0 &&
                   owned_not_free(topic, "resume/settled") &&
                   free_blocks(topic) == Race::kBlockCount;
  std::printf("  resume: got=\"%s\" recover=%s inconsistencies=%u free=%u/%u\n", got.c_str(),
              shm_pubsub::to_string(recovered), report.inconsistencies, free_blocks(topic),
              Race::kBlockCount);
  return kept && all;
}

// The same block is claimed for group 2 on the row a group-1 flusher still
// holds a word for. Resuming that flusher must not clear group 2 or drop its
// reference.
bool pending_cross_group_reuse() {
  ScopedName name("pending_cross_group");
  const shm_pubsub::Options o = options_for(name);
  Race topic(o);
  Race::Publisher pub(topic);
  Child seat_low;
  Child seat_home;
  const PendingView original = park_on_second_row(o, topic, pub, seat_low, seat_home);

  int taken_fd = -1;
  const pid_t flusher = stop_take(o, 1, "pending.after_enqueue", taken_fd);
  require_exit(wait_stop(flusher));
  topic.collect_garbage();
  consume(topic, "CA");
  dismiss(seat_home);

  Child group2 = hold_until_killed<Race>(o, 2);
  publish_on<Race>(pub, 'Z');
  release_holder(group2);
  require_exit(held_byte(group2) == static_cast<unsigned char>('Z'));
  publish_on<Race>(pub, 'Y');
  publish_on<Race>(pub, 'X');
  require_exit(topic.snapshot().group(2)->queue_depth == Race::kQueueCapacity);
  kill_child(group2);
  const pid_t parker = stop_gc(o, "pending.after_reserve");
  require_exit(wait_stop(parker));
  const PendingView reused = only_pending(topic);
  std::printf("  cross: block %u->%u row %u->%u group %u->%u\n", original.block, reused.block,
              original.row, reused.row, original.group, reused.group);
  require_exit(reused.block == original.block && reused.row == original.row && reused.group == 2);
  const bool claimed = owned_not_free(topic, "cross/claimed");

  // The group-1 copy of Z lets the stale flusher finish take() after its CAS.
  unsigned char taken = 0;
  require_exit(kill(flusher, SIGCONT) == 0);
  require_exit(read(taken_fd, &taken, 1) == 1);
  close(taken_fd);
  int status = 0;
  require_exit(waitpid(flusher, &status, 0) == flusher && WIFEXITED(status) &&
               WEXITSTATUS(status) == 0);
  const PendingView survived = only_pending(topic);
  const bool kept = taken == static_cast<unsigned char>('Y') && survived.block == reused.block &&
                    survived.row == reused.row && survived.group == 2 &&
                    owned_not_free(topic, "cross/after_stale_clear");

  require_exit(resume_exit(parker));
  dismiss(seat_low);
  std::string got;
  {
    Race::Subscriber drain(topic, race_member(2));
    drain.drain([&](const Race::ReadLoan& loan) { got.push_back(*loan.data()); });
  }
  std::string leftover;
  {
    Race::Subscriber extra(topic, race_member(1));
    extra.drain([&](const Race::ReadLoan& loan) { leftover.push_back(*loan.data()); });
  }
  topic.collect_garbage();
  shm_pubsub::RecoveryReport report;
  const Status recovered = topic.recover(&report);
  const bool all = sorted_copy(got) == "XYZ" && leftover == "X" && recovered == Status::kOk &&
                   report.inconsistencies == 0 && owned_not_free(topic, "cross/settled") &&
                   free_blocks(topic) == Race::kBlockCount;
  std::printf("  cross: group2=\"%s\" group1=\"%s\" recover=%s inconsistencies=%u free=%u/%u\n",
              got.c_str(), leftover.c_str(), shm_pubsub::to_string(recovered),
              report.inconsistencies, free_blocks(topic), Race::kBlockCount);
  return claimed && kept && all;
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
  run("pending_gc_no_free_slot", pending_gc_no_free_slot);
  run("pending_recover_unjournaled", pending_recover_unjournaled);
  run("pending_same_cell_aba", pending_same_cell_aba);
  run("pending_stale_resume", pending_stale_resume);
  run("pending_cross_group_reuse", pending_cross_group_reuse);
  std::printf("pending_concurrency_test: %d/%d passed\n", cases - failed, cases);
  if (failed) g_failures += failed;
  return finish("pending_concurrency_test");
}
