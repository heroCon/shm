// Deterministic interleavings around pending redelivery cleanup. Built with
// SHM_PUBSUB_FAULT_INJECTION.
#include <dirent.h>
#include <fcntl.h>
#include <signal.h>
#include <sys/mman.h>
#include <sys/prctl.h>
#include <sys/socket.h>
#include <sys/wait.h>
#include <unistd.h>

#include <algorithm>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <string>

#include "test_util.hpp"

using shm_pubsub::Delivery;
using shm_pubsub::Status;
using shm_pubsub::SubscriberOptions;

namespace {

struct PendingConfig : shm_pubsub::DefaultConfig {
  static constexpr uint32_t kBlockCount = 32;
  static constexpr uint32_t kQueueCapacity = 4;
  static constexpr uint32_t kMaxPublishers = 2;
  static constexpr uint32_t kMaxSubscribers = 3;
  static constexpr uint32_t kMaxGroups = 1;
  static constexpr uint32_t kMaxLoansPerPublisher = 1;
  static constexpr uint32_t kMaxLoansPerSubscriber = 1;
};

using Topic = shm_pubsub::Topic<PendingConfig>;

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

// A forked endpoint child must not keep the parent's endpoint descriptors,
// whose OFD locks would pin subscriber slots while the parent destroys them.
void close_inherited_fds(int keep) {
  DIR* dir = opendir("/proc/self/fd");
  if (dir == nullptr) return;
  const int self = dirfd(dir);
  while (const dirent* ent = readdir(dir)) {
    if (ent->d_name[0] == '.') continue;
    char* end = nullptr;
    const long fd = std::strtol(ent->d_name, &end, 10);
    if (end == ent->d_name || fd < 3 || fd == keep || fd == self) continue;
    close(static_cast<int>(fd));
  }
  closedir(dir);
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
Child arm_holder(const shm_pubsub::Options& o, const SubscriberOptions& w = durable()) {
  int fds[2];
  require_exit(socketpair(AF_UNIX, SOCK_STREAM, 0, fds) == 0);
  const pid_t pid = fork();
  require_exit(pid >= 0);
  if (pid == 0) {
    prctl(PR_SET_PDEATHSIG, SIGKILL);
    close(fds[0]);
    close_inherited_fds(fds[1]);
    Topic t(o);
    Topic::Subscriber s(t, w);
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

// Stops in a collect_garbage() of its own process at `point`. After SIGCONT it
// writes one byte and exits.
Child stop_in_collect(const shm_pubsub::Options& o, const char* point) {
  int fds[2];
  require_exit(pipe(fds) == 0);
  const pid_t pid = fork();
  require_exit(pid >= 0);
  if (pid == 0) {
    prctl(PR_SET_PDEATHSIG, SIGKILL);
    close(fds[0]);
    close_inherited_fds(fds[1]);
    const unsigned char done = 1;
    {
      Topic t(o);
      g_stop_at = point;
      shm_pubsub::detail::fault_hook() = stop_at;
      t.collect_garbage();
      shm_pubsub::detail::fault_hook() = nullptr;
    }
    if (write(fds[1], &done, 1) != 1) _exit(2);
    _exit(0);
  }
  close(fds[1]);
  Child c;
  c.pid = pid;
  c.fd = fds[0];
  return c;
}

// The mapped region itself, for the words no public call reports.
class Raw {
 public:
  using Region = shm_pubsub::detail::Region<PendingConfig>;

  explicit Raw(const shm_pubsub::Options& o) {
    const int fd = shm_open(o.name.c_str(), O_RDWR, 0);
    require_exit(fd >= 0);
    size_ = shm_pubsub::detail::region_size<PendingConfig>();
    void* p = mmap(nullptr, size_, PROT_READ | PROT_WRITE, MAP_SHARED, fd, 0);
    close(fd);
    require_exit(p != MAP_FAILED);
    region_ = static_cast<Region*>(p);
  }
  ~Raw() { munmap(region_, size_); }
  Raw(const Raw&) = delete;
  Raw& operator=(const Raw&) = delete;

  Region& region() { return *region_; }
  uint64_t state(uint32_t id) const {
    const char* blocks =
        reinterpret_cast<const char*>(region_) + shm_pubsub::detail::blocks_offset<PendingConfig>();
    const auto* header = reinterpret_cast<const shm_pubsub::detail::BlockHeader*>(
        blocks + static_cast<size_t>(id) * PendingConfig::kBlockSize);
    return header->state.load();
  }
  uint32_t units(uint32_t id) const {
    return static_cast<uint32_t>(shm_pubsub::detail::queue_refs(state(id)));
  }
  uint64_t holders(uint32_t id) const { return state(id) & shm_pubsub::detail::kHolderMask; }
  // How often the free list names `id`; 1000 when the list itself is broken.
  uint32_t times_free(uint32_t id) const {
    uint32_t n = 0;
    const bool ok = region_->free_list.for_each_free([&](uint32_t k) { n += k == id; });
    return ok ? n : 1000;
  }
  // The only occupied pending row, or null.
  shm_pubsub::detail::PendingRedelivery* row() {
    shm_pubsub::detail::PendingRedelivery* found = nullptr;
    for (auto& entry : region_->pending) {
      if (entry.cell.load() == shm_pubsub::detail::kNoEntry) continue;
      require_exit(found == nullptr);
      found = &entry;
    }
    return found;
  }
  uint32_t parked_block() {
    auto* entry = row();
    require_exit(entry != nullptr);
    return shm_pubsub::detail::cell_block(entry->cell.load());
  }
  uint32_t tagged_rows() const {
    uint32_t n = 0;
    for (const auto& entry : region_->pending) n += entry.meta.load() != 0;
    return n;
  }

 private:
  Region* region_ = nullptr;
  size_t size_ = 0;
};

// The references of block `id`: queue-units, holder bits, and how often it is
// in the free list. An underflow shows up as 255 units.
bool refs_are(const Raw& raw, uint32_t id, uint32_t units, uint32_t holders, uint32_t times_free,
              const char* label) {
  const uint32_t held = static_cast<uint32_t>(__builtin_popcountll(raw.holders(id)));
  const bool ok = raw.units(id) == units && held == holders && raw.times_free(id) == times_free;
  if (!ok) {
    std::fprintf(stderr, "  %s: units=%u/%u holders=%u/%u in_free_list=%u/%u (got/expected)\n",
                 label, raw.units(id), units, held, holders, raw.times_free(id), times_free);
  }
  return ok;
}

// recover() that must succeed, find nothing inconsistent, and fix exactly
// `states` counts and `orphans` leaked blocks.
bool recover_fixes(Topic& topic, uint32_t states, uint32_t orphans, const char* label) {
  shm_pubsub::RecoveryReport report;
  const Status status = topic.recover(&report);
  const bool ok = status == Status::kOk && report.inconsistencies == 0 &&
                  report.states_repaired == states && report.orphans_freed == orphans &&
                  topic.snapshot().free_list_consistent;
  if (!ok) {
    std::fprintf(stderr, "  %s: recover=%s inconsistencies=%u repaired=%u/%u orphans=%u/%u\n",
                 label, shm_pubsub::to_string(status), report.inconsistencies,
                 report.states_repaired, states, report.orphans_freed, orphans);
  }
  return ok;
}

char take_one(Topic::Subscriber& sub, Topic::ReadLoan& loan) {
  if (sub.take(loan) != Status::kOk || loan.size() != 1) return 0;
  return static_cast<char>(loan.data()[0]);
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
    close_inherited_fds(fds[1]);
    unsigned char taken = 0;
    {
      Topic t(o);
      Topic::Subscriber s(t, durable());
      g_stop_at = point;
      shm_pubsub::detail::fault_hook() = stop_at;
      Topic::ReadLoan loan;
      if (s.take(loan) == Status::kOk && loan.size() == 1) {
        taken = static_cast<unsigned char>(loan.data()[0]);
      }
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

// Publishes A, lets holder take it, fills the queue and reclaims holder so A
// is parked. The queue holds `backlog`.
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

// The original flusher returns from a successful enqueue and is stopped before
// its pending reference is dropped. Another finisher clears the same row.
// Only one of them may drop the pending reference or count redelivered.
bool two_finishers_one_row() {
  ScopedName name("pending_two_finish");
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
  topic.collect_garbage();
  const uint32_t redelivered_once = topic.snapshot().group(1)->redelivered;
  CHECK(redelivered_once == 1);
  const bool while_stopped = no_early_free(topic, "two_finishers/stopped");
  unsigned char taken = 0;
  const bool resumed = resume_child(flusher, taken);
  if (taken != 0) erase_letter(expect, static_cast<char>(taken));
  const uint32_t redelivered_after = topic.snapshot().group(1)->redelivered;
  CHECK(redelivered_after == 1);
  const bool after = no_early_free(topic, "two_finishers/resumed");
  const bool all = settle(topic, expect, "two_finishers");
  if (!while_stopped || !resumed || !after || !all || redelivered_once != 1 ||
      redelivered_after != 1) {
    std::fprintf(stderr, "  two_finishers: stopped=%d resumed=%d after=%d all=%d redeliver=%u/%u\n",
                 while_stopped, resumed, after, all, redelivered_once, redelivered_after);
    return false;
  }
  return true;
}

// A flusher stopped after adding its temporary queue-unit and before
// try_enqueue loses the row to another finisher. The temporary unit was
// folded into the finisher's queue-unit and must not be rolled back again.
bool ownership_loss_before_enqueue() {
  ScopedName name("pending_before_enqueue");
  const shm_pubsub::Options o = options_for(name);
  Topic topic(o);
  Topic::Publisher pub(topic);
  std::string expect;
  std::string backlog;
  park_a(o, topic, pub, expect, backlog);

  // One free cell remains; the child will stop after adding the temporary
  // reference and before enqueueing.
  Topic::Subscriber opener(topic, durable());
  {
    Topic::ReadLoan loan;
    require_exit(opener.take(loan) == Status::kOk && loan.size() == 1);
    erase_letter(expect, loan.data()[0]);
    loan.reset();
  }

  Child flusher = stop_in_take(o, "pending.before_enqueue");
  if (!wait_stopped(flusher)) {
    kill_child(flusher);
    return false;
  }
  topic.collect_garbage();
  CHECK(topic.snapshot().group(1)->redelivered == 1);
  const bool while_stopped = no_early_free(topic, "before_enqueue/stopped");
  unsigned char taken = 0;
  const bool resumed = resume_child(flusher, taken);
  if (taken != 0) erase_letter(expect, static_cast<char>(taken));
  CHECK(topic.snapshot().group(1)->redelivered == 1);
  const bool after = no_early_free(topic, "before_enqueue/resumed");
  const bool all = settle(topic, expect, "before_enqueue");
  return while_stopped && resumed && after && all;
}

bool full_queue_rolls_back_temp() {
  ScopedName name("pending_full_rollback");
  const shm_pubsub::Options o = options_for(name);
  Topic topic(o);
  Topic::Publisher pub(topic);
  std::string expect;
  std::string backlog;
  park_a(o, topic, pub, expect, backlog);

  // The first take attempts the flush while the queue is full, then takes one
  // backlog message. The second take flushes once there is room.
  {
    Topic::Subscriber sub(topic, durable());
    Topic::ReadLoan loan;
    require_exit(sub.take(loan) == Status::kOk && loan.size() == 1);
    erase_letter(expect, loan.data()[0]);
    loan.reset();
    const uint32_t redelivered = topic.snapshot().group(1)->redelivered;
    CHECK(redelivered == 0);
    const bool consistent = no_early_free(topic, "full_rollback/after_failed_flush");
    if (!consistent) return false;
  }
  const bool all = settle(topic, expect, "full_rollback");
  CHECK(topic.snapshot().group(1)->redelivered == 1);
  return all;
}

// A flusher that lost the cell CAS must not clear the meta of the record that
// reused the row. The new record reaches the same group/Flushing tag, so only
// refusing to touch meta after a failed cell CAS preserves it.
bool cell_cas_failure_keeps_new_meta() {
  ScopedName name("pending_meta_reuse");
  const shm_pubsub::Options o = options_for(name);
  Topic topic(o);
  Topic::Publisher pub(topic);
  std::string expect;
  std::string backlog;
  park_a(o, topic, pub, expect, backlog);

  // The opener consumes B so the next flush has room to enqueue A.
  {
    Topic::Subscriber opener(topic, durable());
    Topic::ReadLoan opened;
    require_exit(opener.take(opened) == Status::kOk && opened.size() == 1);
    erase_letter(expect, opened.data()[0]);
    opened.reset();
  }

  // First flusher stops after A is queued and before clearing its row.
  Child old_flusher = stop_in_take(o, "pending.after_enqueue");
  require_exit(wait_stopped(old_flusher));
  // A second finisher clears the row and drops A's pending reference.
  topic.collect_garbage();
  CHECK(topic.snapshot().group(1)->redelivered == 1);

  // Reuse the same home row for a new held block C. The dead holder's slot is
  // reclaimed and C parks into the same pending row.
  Child owner = arm_holder(o);
  release_holder(owner);
  const unsigned char held = held_byte(owner);
  require_exit(held == static_cast<unsigned char>('C'));
  publish(pub, 'Z');
  expect.push_back('Z');
  require_exit(topic.snapshot().group(1)->queue_depth == Topic::kQueueCapacity);
  kill_child(owner);
  require_exit(topic.collect_garbage() >= 1);

  // Open one queue slot, then let a new flusher enqueue C and stop on the
  // Flushing tag that matches the old finisher's expected meta.
  Topic::Subscriber opener2(topic, durable());
  {
    Topic::ReadLoan loan;
    require_exit(opener2.take(loan) == Status::kOk && loan.size() == 1);
    erase_letter(expect, loan.data()[0]);
    loan.reset();
  }
  Child new_flusher = stop_in_take(o, "pending.after_enqueue");
  require_exit(wait_stopped(new_flusher));

  // The old finisher resumes: its cell CAS fails because the row now names C.
  unsigned char taken = 0;
  const bool old_resumed = resume_child(old_flusher, taken);
  require_exit(old_resumed && taken == static_cast<unsigned char>('E'));
  erase_letter(expect, static_cast<char>(taken));
  const bool after_old = no_early_free(topic, "meta_reuse/old_resumed");
  CHECK(after_old);

  // The new flusher never finishes. Its row must still be recoverable; if the
  // old finisher cleared its meta, the pending reference leaks forever.
  kill_child(new_flusher);
  topic.collect_garbage();
  const bool all = settle(topic, expect, "meta_reuse");
  return old_resumed && after_old && all;
}

// Known P1 blocker: a pending row has no generation. Once the block id is
// recycled and a new hold reuses the same row with the same numeric cell
// value, the old finisher's cell CAS succeeds on the new record. This is not
// fixed by PR-0.1 and must fail until layout 12 adds a generation.
bool cross_generation_row_reuse() {
  ScopedName name("pending_row_generation");
  const shm_pubsub::Options o = options_for(name);
  Topic topic(o);
  Topic::Publisher pub(topic);
  std::string expect;
  std::string backlog;
  park_a(o, topic, pub, expect, backlog);

  Child old_flusher;
  {
    Topic::Subscriber opener(topic, durable());
    Topic::ReadLoan opened;
    require_exit(opener.take(opened) == Status::kOk && opened.size() == 1);
    erase_letter(expect, opened.data()[0]);
    opened.reset();

    old_flusher = stop_in_take(o, "pending.after_enqueue");
    require_exit(wait_stopped(old_flusher));
    topic.collect_garbage();

    // Consume every queued message, freeing the parked block last so the next
    // publish reuses the same block id.
    opener.drain([&](const Topic::ReadLoan& loan) { erase_letter(expect, loan.data()[0]); });
    require_exit(expect.empty());
  }

  // The opener's slot is free again; the new holder joins the same home slot
  // and parks into the same pending row with a recycled block id.
  Child holder = arm_holder(o);
  publish(pub, 'F');
  expect.push_back('F');
  release_holder(holder);
  require_exit(held_byte(holder) == static_cast<unsigned char>('F'));
  for (char c = 'G'; c <= 'J'; ++c) {
    publish(pub, c);
    expect.push_back(c);
  }
  require_exit(topic.snapshot().group(1)->queue_depth == Topic::kQueueCapacity);
  kill_child(holder);
  require_exit(topic.collect_garbage() >= 1);

  // The old finisher resumes while the new record is Armed in the same row
  // with the same cell value. Its CAS must not clear the new record, but
  // without a generation it does; F is freed without ever being delivered.
  unsigned char taken = 0;
  const bool resumed = resume_child(old_flusher, taken);
  if (taken != 0) erase_letter(expect, static_cast<char>(taken));
  const bool all = settle(topic, expect, "row_generation");
  return resumed && all;
}

// F1 stops with its temporary reference added. F2 folds it, queues A, drops
// the pending reference, and a consumer takes A. The queue no longer names A
// when F1 resumes, which says nothing about F1's reference: dropping it takes
// a unit the block does not have.
bool loss_after_queue_consumed(const char* tag, bool release_first) {
  ScopedName name(tag);
  const shm_pubsub::Options o = options_for(name);
  Topic topic(o);
  Topic::Publisher pub(topic);
  std::string expect;
  std::string backlog;
  park_a(o, topic, pub, expect, backlog);
  Raw raw(o);
  const uint32_t a = raw.parked_block();
  bool ok = refs_are(raw, a, 1, 0, 0, "parked");

  Topic::Subscriber consumer(topic, durable());
  Topic::ReadLoan loan;
  require_exit(take_one(consumer, loan) == 'B');
  loan.reset();
  Child f1 = stop_in_take(o, "pending.before_enqueue");
  require_exit(wait_stopped(f1));
  ok &= refs_are(raw, a, 2, 0, 0, "temporary reference added");
  topic.collect_garbage();
  ok &= refs_are(raw, a, 1, 0, 0, "taken over and queued");
  ok &= raw.row() == nullptr;
  for (const char want : {'C', 'D', 'E'}) {
    require_exit(take_one(consumer, loan) == want);
    loan.reset();
  }
  require_exit(take_one(consumer, loan) == 'A');
  ok &= refs_are(raw, a, 0, 1, 0, "taken");
  const uint64_t holder = raw.holders(a);
  if (release_first) {
    loan.reset();
    ok &= refs_are(raw, a, 0, 0, 1, "released before resume");
  }

  unsigned char taken = 0;
  ok &= resume_child(f1, taken);
  if (taken != 0) {
    std::fprintf(stderr, "  %s: '%c' delivered a second time\n", tag, taken);
    ok = false;
  }
  if (release_first) {
    ok &= refs_are(raw, a, 0, 0, 1, "resumed after release");
  } else {
    ok &= refs_are(raw, a, 0, 1, 0, "resumed while held");
    ok &= raw.holders(a) == holder;
    // The held block must not be handed to a publisher.
    for (uint32_t i = 0; i < Topic::kQueueCapacity; ++i) publish(pub, 'w');
    ok &= loan.data()[0] == 'A';
    loan.reset();
    ok &= refs_are(raw, a, 0, 0, 1, "released after resume");
    ok &= drain_all(consumer) == std::string(Topic::kQueueCapacity, 'w');
  }
  ok &= topic.snapshot().group(1)->redelivered == 1;
  // Every reference was dropped by its owner: recovery finds nothing to fix.
  ok &= recover_fixes(topic, 0, 0, tag);
  return settle(topic, "", tag) && ok;
}

bool ownership_loss_after_queue_consumed() {
  return loss_after_queue_consumed("pending_loss_held", false);
}

bool ownership_loss_after_loan_released() {
  return loss_after_queue_consumed("pending_loss_released", true);
}

// The takeover folds F1's reference, finds the queue full and arms the row
// again. A is not queued, yet its only unit belongs to the row.
bool ownership_loss_row_rearmed() {
  ScopedName name("pending_loss_rearmed");
  const shm_pubsub::Options o = options_for(name);
  Topic topic(o);
  Topic::Publisher pub(topic);
  std::string expect;
  std::string backlog;
  park_a(o, topic, pub, expect, backlog);
  Raw raw(o);
  const uint32_t a = raw.parked_block();

  Child f1 = stop_in_take(o, "pending.before_enqueue");
  require_exit(wait_stopped(f1));
  bool ok = refs_are(raw, a, 2, 0, 0, "temporary reference added");
  topic.collect_garbage();
  ok &= refs_are(raw, a, 1, 0, 0, "folded and armed again");
  unsigned char taken = 0;
  ok &= resume_child(f1, taken);
  if (taken != 0) erase_letter(expect, static_cast<char>(taken));
  ok &= refs_are(raw, a, 1, 0, 0, "resumed");
  ok &= raw.row() != nullptr;
  ok &= recover_fixes(topic, 0, 0, "rearmed");
  return settle(topic, expect, "rearmed") && ok;
}

// The other side of the same choice. F1 stops before adding its reference;
// the row is finished, A is consumed and its block is reused for F, so F1's
// late reference was never folded. It is left on the block: F stays valid,
// the block is held back after F is released, and recover() returns it once.
bool unfolded_temp_ref_waits_for_recover() {
  ScopedName name("pending_unfolded");
  const shm_pubsub::Options o = options_for(name);
  Topic topic(o);
  Topic::Publisher pub(topic);
  std::string expect;
  std::string backlog;
  park_a(o, topic, pub, expect, backlog);
  Raw raw(o);
  const uint32_t a = raw.parked_block();

  Topic::Subscriber consumer(topic, durable());
  Topic::ReadLoan loan;
  require_exit(take_one(consumer, loan) == 'B');
  loan.reset();
  Child f1 = stop_in_take(o, "pending.before_temp_ref");
  require_exit(wait_stopped(f1));
  topic.collect_garbage();
  require_exit(drain_all(consumer) == "CDEA");
  bool ok = refs_are(raw, a, 0, 0, 1, "consumed");
  publish(pub, 'F');
  require_exit(take_one(consumer, loan) == 'F');
  ok &= refs_are(raw, a, 0, 1, 0, "block reused");

  unsigned char taken = 0;
  ok &= resume_child(f1, taken) && taken == 0;
  ok &= refs_are(raw, a, 1, 1, 0, "resumed");
  ok &= loan.data()[0] == 'F';
  loan.reset();
  ok &= refs_are(raw, a, 1, 0, 0, "held back");
  ok &= recover_fixes(topic, 0, 1, "unfolded/first");
  ok &= refs_are(raw, a, 0, 0, 1, "recovered");
  ok &= recover_fixes(topic, 0, 0, "unfolded/second");
  return settle(topic, "", "unfolded") && ok;
}

// As above, but the block is still in the free list when F1 adds its late
// reference. The stray unit is left there: it neither removes the block from
// the list nor lists it twice, and it goes away when the block is next loaned.
// Until then recover() reports the block as inconsistent.
bool late_temp_ref_on_free_block() {
  ScopedName name("pending_late_free");
  const shm_pubsub::Options o = options_for(name);
  Topic topic(o);
  Topic::Publisher pub(topic);
  std::string expect;
  std::string backlog;
  park_a(o, topic, pub, expect, backlog);
  Raw raw(o);
  const uint32_t a = raw.parked_block();

  Topic::Subscriber consumer(topic, durable());
  Topic::ReadLoan loan;
  require_exit(take_one(consumer, loan) == 'B');
  loan.reset();
  Child f1 = stop_in_take(o, "pending.before_temp_ref");
  require_exit(wait_stopped(f1));
  topic.collect_garbage();
  require_exit(drain_all(consumer) == "CDEA");
  bool ok = refs_are(raw, a, 0, 0, 1, "consumed");
  unsigned char taken = 0;
  ok &= resume_child(f1, taken) && taken == 0;
  ok &= refs_are(raw, a, 1, 0, 1, "resumed");
  ok &= free_blocks(topic) == Topic::kBlockCount;
  publish(pub, 'F');
  ok &= refs_are(raw, a, 1, 0, 0, "block reused");
  ok &= drain_all(consumer) == "F";
  ok &= refs_are(raw, a, 0, 0, 1, "released");
  ok &= recover_fixes(topic, 0, 0, "late_free");
  return settle(topic, "", "late_free") && ok;
}

// A finisher dies after clearing the cell and before dropping the pending
// reference. `stage` is where A is when recovery runs: still queued, held by
// a live consumer, or already released.
enum CrashStage { kStillQueued, kHeld, kReleased };

bool crash_at_cell_clear(const char* tag, CrashStage stage) {
  ScopedName name(tag);
  const shm_pubsub::Options o = options_for(name);
  Topic topic(o);
  Topic::Publisher pub(topic);
  std::string expect;
  std::string backlog;
  park_a(o, topic, pub, expect, backlog);
  Raw raw(o);
  const uint32_t a = raw.parked_block();

  Topic::Subscriber consumer(topic, durable());
  Topic::ReadLoan loan;
  require_exit(take_one(consumer, loan) == 'B');
  loan.reset();
  Child finisher = stop_in_take(o, "pending.after_cell_clear");
  require_exit(wait_stopped(finisher));
  bool ok = refs_are(raw, a, 2, 0, 0, "cell cleared");
  ok &= raw.row() == nullptr && raw.tagged_rows() == 1;
  kill_child(finisher);

  std::string got;
  uint32_t holders = 0;
  if (stage != kStillQueued) {
    for (const char want : {'C', 'D', 'E', 'A'}) {
      loan.reset();
      require_exit(take_one(consumer, loan) == want);
      got.push_back(want);
    }
    holders = 1;
    if (stage == kReleased) {
      loan.reset();
      holders = 0;
    }
    // Held back, not returned early.
    ok &= refs_are(raw, a, 1, holders, 0, "before recovery");
  }

  const uint32_t units = stage == kStillQueued ? 1 : 0;
  const uint32_t times_free = stage == kReleased ? 1 : 0;
  ok &= recover_fixes(topic, stage == kReleased ? 0 : 1, times_free, "first recovery");
  ok &= refs_are(raw, a, units, holders, times_free, "first recovery");
  ok &= raw.tagged_rows() == 0;
  const uint32_t free_after_first = free_blocks(topic);
  for (int again = 0; again < 2; ++again) {
    ok &= recover_fixes(topic, 0, 0, "repeated recovery");
    topic.collect_garbage();
    ok &= refs_are(raw, a, units, holders, times_free, "repeated recovery");
    ok &= free_blocks(topic) == free_after_first;
  }

  if (stage == kHeld) {
    ok &= loan.data()[0] == 'A';
    loan.reset();
    ok &= refs_are(raw, a, 0, 0, 1, "released");
  }
  got += drain_all(consumer);
  if (got != "CDEA") {
    std::fprintf(stderr, "  %s: delivered \"%s\", expected \"CDEA\"\n", tag, got.c_str());
    ok = false;
  }
  // The dead finisher never counted its delivery, and nobody counts it twice.
  ok &= topic.snapshot().group(1)->redelivered == 0;
  return settle(topic, "", tag) && ok;
}

bool crash_after_pending_cell_clear() { return crash_at_cell_clear("pending_crash", kStillQueued); }
bool crash_after_pending_cell_clear_held() { return crash_at_cell_clear("pending_crash_h", kHeld); }
bool crash_after_pending_cell_clear_released() {
  return crash_at_cell_clear("pending_crash_r", kReleased);
}

SubscriberOptions non_durable() {
  SubscriberOptions w = durable();
  w.durable = false;
  return w;
}

// Two discarders read the same armed row; the second finishes it while the
// first is stopped. No public call parks a hold for a non-durable group, so
// the row is parked under a durable policy and the policy word is then edited
// in place. The code under test is the library's own discard_pending().
bool discard_counts_once() {
  ScopedName name("pending_discard");
  const shm_pubsub::Options o = options_for(name);
  Topic topic(o);
  Topic::Publisher pub(topic);
  std::string expect;
  std::string backlog;
  park_a(o, topic, pub, expect, backlog);
  Raw raw(o);
  const uint32_t a = raw.parked_block();
  raw.region().groups[1].policy.fetch_and(~(1u << 4));
  require_exit(!topic.snapshot().group(1)->durable);

  // Each reclaimer closes the incarnation of its own dead member.
  Child first_member = arm_holder(o, non_durable());
  kill_child(first_member);
  Child first = stop_in_collect(o, "pending.before_discard");
  require_exit(wait_stopped(first));
  const uint64_t before = topic.snapshot().group(1)->discarded;
  bool ok = refs_are(raw, a, 1, 0, 0, "first discarder stopped");

  Child second_member = arm_holder(o, non_durable());
  kill_child(second_member);
  topic.collect_garbage();
  ok &= topic.snapshot().group(1)->discarded == before + 1;
  ok &= raw.row() == nullptr;
  ok &= refs_are(raw, a, 0, 0, 1, "second discarder finished");

  unsigned char done = 0;
  ok &= resume_child(first, done) && done == 1;
  const uint64_t after = topic.snapshot().group(1)->discarded;
  if (after != before + 1) {
    std::fprintf(stderr, "  discard: discarded went from %llu to %llu for one row\n",
                 static_cast<unsigned long long>(before), static_cast<unsigned long long>(after));
    ok = false;
  }
  ok &= refs_are(raw, a, 0, 0, 1, "first discarder resumed");
  ok &= recover_fixes(topic, 0, 0, "discard");
  ok &= free_blocks(topic) == Topic::kBlockCount;
  return ok;
}

// Known P1 blockers: pending_matches() succeeds, then another flusher takes
// the row over before try_enqueue(). F1 cannot see it, so it goes on with a
// temporary reference that was folded away.

// The takeover queued A and there is still room: F1 queues A again with no
// reference behind the second cell.
bool takeover_after_match_with_room() {
  ScopedName name("pending_match_room");
  const shm_pubsub::Options o = options_for(name);
  Topic topic(o);
  Topic::Publisher pub(topic);
  std::string expect;
  std::string backlog;
  park_a(o, topic, pub, expect, backlog);
  Raw raw(o);
  const uint32_t a = raw.parked_block();
  Topic::Subscriber consumer(topic, durable());
  Topic::ReadLoan loan;
  require_exit(take_one(consumer, loan) == 'B');
  loan.reset();
  Child f1 = stop_in_take(o, "pending.after_match");
  require_exit(wait_stopped(f1));
  topic.collect_garbage();
  bool ok = refs_are(raw, a, 1, 0, 0, "taken over and queued");
  require_exit(take_one(consumer, loan) == 'C');
  loan.reset();
  unsigned char taken = 0;
  ok &= resume_child(f1, taken) && taken == 'D';
  const std::string got = drain_all(consumer);
  if (got != "EA") {
    std::fprintf(stderr, "  match/room: delivered \"%s\", expected \"EA\"\n", got.c_str());
    ok = false;
  }
  ok &= refs_are(raw, a, 0, 0, 1, "consumed");
  return settle(topic, "", "match/room") && ok;
}

// The takeover queued A into the last free cell: F1's enqueue fails and its
// rollback drops the reference of the queued cell.
bool takeover_after_match_queue_full() {
  ScopedName name("pending_match_full");
  const shm_pubsub::Options o = options_for(name);
  Topic topic(o);
  Topic::Publisher pub(topic);
  std::string expect;
  std::string backlog;
  park_a(o, topic, pub, expect, backlog);
  Raw raw(o);
  const uint32_t a = raw.parked_block();
  Topic::Subscriber consumer(topic, durable());
  Topic::ReadLoan loan;
  require_exit(take_one(consumer, loan) == 'B');
  loan.reset();
  erase_letter(expect, 'B');
  Child f1 = stop_in_take(o, "pending.after_match");
  require_exit(wait_stopped(f1));
  topic.collect_garbage();
  bool ok = refs_are(raw, a, 1, 0, 0, "taken over and queued");
  unsigned char taken = 0;
  ok &= resume_child(f1, taken) && taken == 'C';
  if (taken != 0) erase_letter(expect, static_cast<char>(taken));
  ok &= refs_are(raw, a, 1, 0, 0, "still queued");
  return settle(topic, expect, "match/full") && ok;
}

// Known P0-4 blockers: a flush is not journaled.

// Nothing tells collect_garbage() that the dead finisher owed a reference, so
// it does not ask for the full repair that would find it.
bool collect_alone_reclaims_cell_clear_crash() {
  ScopedName name("pending_collect_only");
  const shm_pubsub::Options o = options_for(name);
  Topic topic(o);
  Topic::Publisher pub(topic);
  std::string expect;
  std::string backlog;
  park_a(o, topic, pub, expect, backlog);
  Raw raw(o);
  const uint32_t a = raw.parked_block();
  Topic::Subscriber consumer(topic, durable());
  Topic::ReadLoan loan;
  require_exit(take_one(consumer, loan) == 'B');
  loan.reset();
  Child finisher = stop_in_take(o, "pending.after_cell_clear");
  require_exit(wait_stopped(finisher));
  kill_child(finisher);
  require_exit(drain_all(consumer) == "CDEA");
  for (int i = 0; i < 3; ++i) topic.collect_garbage();
  return refs_are(raw, a, 0, 0, 1, "after collect_garbage");
}

// recover() sees a live finisher stopped between the clear and the release as
// idle and folds the reference it is about to drop.
bool recover_during_live_finish() {
  ScopedName name("pending_live_finish");
  const shm_pubsub::Options o = options_for(name);
  Topic topic(o);
  Topic::Publisher pub(topic);
  std::string expect;
  std::string backlog;
  park_a(o, topic, pub, expect, backlog);
  Raw raw(o);
  const uint32_t a = raw.parked_block();
  Topic::Subscriber consumer(topic, durable());
  Topic::ReadLoan loan;
  require_exit(take_one(consumer, loan) == 'B');
  loan.reset();
  erase_letter(expect, 'B');
  Child finisher = stop_in_take(o, "pending.after_cell_clear");
  require_exit(wait_stopped(finisher));
  topic.recover();
  unsigned char taken = 0;
  bool ok = resume_child(finisher, taken) && taken == 'C';
  if (taken != 0) erase_letter(expect, static_cast<char>(taken));
  ok &= refs_are(raw, a, 1, 0, 0, "still queued");
  return settle(topic, expect, "live_finish") && ok;
}

struct Case {
  const char* name;
  bool (*fn)();
  // The stage that has to fix it. Such a case is expected to fail until then
  // and runs only by name.
  const char* blocked_on;
};

const Case kCases[] = {
    {"two_finishers_one_row", two_finishers_one_row, nullptr},
    {"full_queue_rolls_back_temp", full_queue_rolls_back_temp, nullptr},
    {"cell_cas_failure_keeps_new_meta", cell_cas_failure_keeps_new_meta, nullptr},
    {"ownership_loss_before_enqueue", ownership_loss_before_enqueue, nullptr},
    {"ownership_loss_after_queue_consumed", ownership_loss_after_queue_consumed, nullptr},
    {"ownership_loss_after_loan_released", ownership_loss_after_loan_released, nullptr},
    {"ownership_loss_row_rearmed", ownership_loss_row_rearmed, nullptr},
    {"unfolded_temp_ref_waits_for_recover", unfolded_temp_ref_waits_for_recover, nullptr},
    {"late_temp_ref_on_free_block", late_temp_ref_on_free_block, nullptr},
    {"crash_after_pending_cell_clear", crash_after_pending_cell_clear, nullptr},
    {"crash_after_pending_cell_clear_held", crash_after_pending_cell_clear_held, nullptr},
    {"crash_after_pending_cell_clear_released", crash_after_pending_cell_clear_released, nullptr},
    {"discard_counts_once", discard_counts_once, nullptr},
    {"cross_generation_row_reuse", cross_generation_row_reuse, "P1-1"},
    {"takeover_after_match_with_room", takeover_after_match_with_room, "P1-1"},
    {"takeover_after_match_queue_full", takeover_after_match_queue_full, "P1-1"},
    {"collect_alone_reclaims_cell_clear_crash", collect_alone_reclaims_cell_clear_crash, "P0-4"},
    {"recover_during_live_finish", recover_during_live_finish, "P0-4"},
};

bool run_case(const Case& c) {
  const int before = g_failures;
  const bool ok = c.fn() && g_failures == before;
  std::printf("%s: %s\n", c.name, ok ? "pass" : "FAIL");
  std::fflush(stdout);
  if (!ok && g_failures == before) ++g_failures;
  return ok;
}

}  // namespace

// No argument runs every case that must pass. `--case NAME` runs one case,
// including the known blockers.
int main(int argc, char** argv) {
  if (argc > 1) {
    const char* want = nullptr;
    if (std::strcmp(argv[1], "--known-p1") == 0) want = "cross_generation_row_reuse";
    if (argc > 2 && std::strcmp(argv[1], "--case") == 0) want = argv[2];
    for (const Case& c : kCases) {
      if (want == nullptr || std::strcmp(c.name, want) != 0) continue;
      run_case(c);
      return finish("pending_once_test");
    }
    std::fprintf(stderr, "usage: pending_once_test [--case NAME | --known-p1]\n");
    return 2;
  }
  int cases = 0;
  int passed = 0;
  for (const Case& c : kCases) {
    if (c.blocked_on != nullptr) continue;
    ++cases;
    passed += run_case(c);
  }
  std::printf("pending_once_test: %d/%d passed\n", passed, cases);
  return finish("pending_once_test");
}
