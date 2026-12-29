// Two durable at-least-once groups holding the same block. Each group owns
// its own pending row and queue-unit; parking and flushing one group must
// leave the other group's row, unit and delivery intact. Built with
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
using Topic = shm_pubsub::Topic<SmallConfig>;

namespace {

SubscriberOptions group_opts(uint32_t g) {
  SubscriberOptions w;
  w.group = g;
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

shm_pubsub::Options options_for(const ScopedName& name) {
  shm_pubsub::Options o;
  o.name = name.name;
  o.self_heal = false;
  o.unlink_on_destroy = false;
  return o;
}

std::string letters(char first, uint32_t n) {
  std::string s;
  s.reserve(n);
  for (uint32_t i = 0; i < n; ++i) s.push_back(static_cast<char>(first + i));
  return s;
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

void release_holder(Child& c) {
  const char go = 'g';
  require_exit(write(c.fd, &go, 1) == 1);
}

unsigned char held_byte(Child& c) {
  unsigned char held = 0;
  require_exit(read(c.fd, &held, 1) == 1);
  return held;
}

// Joins group `w.group`, says it is ready, waits for 'g', takes one message,
// writes its byte and pauses holding it.
Child arm_holder(const shm_pubsub::Options& o, const SubscriberOptions& w) {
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

// Stops inside take() at `point` after joining group `w.group`. After
// SIGCONT it writes the payload byte it took (0 when none) and exits.
Child stop_in_take(const shm_pubsub::Options& o, const SubscriberOptions& w, const char* point) {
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
      Topic::Subscriber s(t, w);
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

// The mapped region itself, for the words no public call reports.
template <class Config>
class RawT {
 public:
  using Region = shm_pubsub::detail::Region<Config>;
  struct RowView {
    uint64_t state;
    uint64_t ticket;
    uint32_t cell;
  };

  explicit RawT(const shm_pubsub::Options& o) {
    const int fd = shm_open(o.name.c_str(), O_RDWR, 0);
    require_exit(fd >= 0);
    size_ = shm_pubsub::detail::region_size<Config>();
    void* p = mmap(nullptr, size_, PROT_READ | PROT_WRITE, MAP_SHARED, fd, 0);
    close(fd);
    require_exit(p != MAP_FAILED);
    region_ = static_cast<Region*>(p);
  }
  ~RawT() { munmap(region_, size_); }
  RawT(const RawT&) = delete;
  RawT& operator=(const RawT&) = delete;

  Region& region() { return *region_; }
  uint64_t state(uint32_t id) const {
    const char* blocks =
        reinterpret_cast<const char*>(region_) + shm_pubsub::detail::blocks_offset<Config>();
    const auto* header = reinterpret_cast<const shm_pubsub::detail::BlockHeader*>(
        blocks + static_cast<size_t>(id) * Config::kBlockSize);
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
  RowView row_at(uint32_t k) const {
    return {region_->pending.state[k].load(), region_->pending.ticket[k].load(),
            region_->pending.cell[k].load()};
  }
  int find_row(uint32_t g, uint32_t phase) const {
    for (uint32_t k = 0; k < pending_rows(); ++k) {
      const uint64_t s = region_->pending.state[k].load();
      if (shm_pubsub::detail::pending_group(s) == g &&
          shm_pubsub::detail::pending_phase(s) == phase) {
        return static_cast<int>(k);
      }
    }
    return -1;
  }
  uint32_t occupied_rows() const {
    uint32_t n = 0;
    for (uint32_t k = 0; k < pending_rows(); ++k) {
      n += shm_pubsub::detail::pending_phase(region_->pending.state[k].load()) !=
           shm_pubsub::detail::kPendingEmpty;
    }
    return n;
  }
  static uint32_t pending_rows() {
    return Config::kMaxSubscribers * shm_pubsub::detail::loan_entries<Config>();
  }

 private:
  Region* region_ = nullptr;
  size_t size_ = 0;
};

using Raw = RawT<SmallConfig>;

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

std::string drain_all(Topic::Subscriber& sub) {
  std::string got;
  sub.drain([&](const Topic::ReadLoan& loan) { got.push_back(*loan.data()); });
  return got;
}

void publish_both(Topic::Publisher& pub, char c) {
  const shm_pubsub::PublishResult r = pub.publish_copy(&c, 1);
  require_exit(r.status == Status::kOk && r.delivered == 2 && r.targets == 2);
}

// Group 1 receives the message; group 2's full queue drops it newest.
void publish_group1(Topic::Publisher& pub, char c) {
  const shm_pubsub::PublishResult r = pub.publish_copy(&c, 1);
  require_exit(r.status == Status::kPartial && r.delivered == 1 && r.targets == 2);
}

// Publishes A to both groups, lets one holder per group take it, fills both
// queues with B..E, kills both holders and parks A once per group. Returns
// the parked block id and the two Armed row indices.
bool park_a_both(const shm_pubsub::Options& o, Topic& topic, Topic::Publisher& pub, Raw& raw,
                 uint32_t& a, int& row1, int& row2) {
  Child h1 = arm_holder(o, group_opts(1));
  Child h2 = arm_holder(o, group_opts(2));
  publish_both(pub, 'A');
  release_holder(h1);
  require_exit(held_byte(h1) == static_cast<unsigned char>('A'));
  release_holder(h2);
  require_exit(held_byte(h2) == static_cast<unsigned char>('A'));
  for (char c : letters('B', Topic::kQueueCapacity)) publish_both(pub, c);
  require_exit(topic.snapshot().group(1)->queue_depth == Topic::kQueueCapacity);
  require_exit(topic.snapshot().group(2)->queue_depth == Topic::kQueueCapacity);
  kill_child(h1);
  kill_child(h2);
  require_exit(topic.collect_garbage() >= 2);
  row1 = raw.find_row(1, shm_pubsub::detail::kPendingArmed);
  row2 = raw.find_row(2, shm_pubsub::detail::kPendingArmed);
  bool ok = row1 >= 0 && row2 >= 0 && row1 != row2;
  if (!ok) return false;
  const uint32_t b1 = shm_pubsub::detail::cell_block(raw.row_at(static_cast<uint32_t>(row1)).cell);
  const uint32_t b2 = shm_pubsub::detail::cell_block(raw.row_at(static_cast<uint32_t>(row2)).cell);
  a = b1;
  ok &= b1 == b2;
  ok &= refs_are(raw, a, 2, 0, 0, "parked/both");
  return ok;
}

// One publish is held by a member of each durable group; both queues are
// full. Each group parks A in its own row. Both groups have a flusher stopped
// at pending.after_match; collect_garbage() takes both rows over and queues A
// once per group. Resuming the stale flushers must not enqueue a second copy
// or change the block word.
bool shared_block_takeover_both_groups() {
  ScopedName name("shared_takeover_both");
  const shm_pubsub::Options o = options_for(name);
  Topic topic(o);
  Topic::Publisher pub(topic);
  Raw raw(o);
  uint32_t a = 0;
  int row1 = -1;
  int row2 = -1;
  bool ok = park_a_both(o, topic, pub, raw, a, row1, row2);
  if (!ok) return false;

  Topic::Subscriber c1(topic, group_opts(1));
  Topic::Subscriber c2(topic, group_opts(2));
  Topic::ReadLoan loan;
  ok &= take_one(c1, loan) == 'B';
  loan.reset();
  ok &= take_one(c2, loan) == 'B';
  loan.reset();
  ok &= refs_are(raw, a, 2, 0, 0, "both/after_b");

  Child f1 = stop_in_take(o, group_opts(1), "pending.after_match");
  require_exit(wait_stopped(f1));
  Child f2 = stop_in_take(o, group_opts(2), "pending.after_match");
  require_exit(wait_stopped(f2));
  ok &= raw.find_row(1, shm_pubsub::detail::kPendingFlushing) >= 0;
  ok &= raw.find_row(2, shm_pubsub::detail::kPendingFlushing) >= 0;
  ok &= refs_are(raw, a, 2, 0, 0, "both/stopped");

  topic.collect_garbage();
  ok &= raw.occupied_rows() == 0;
  ok &= refs_are(raw, a, 2, 0, 0, "both/queued");
  ok &= topic.snapshot().group(1)->queue_depth == Topic::kQueueCapacity;
  ok &= topic.snapshot().group(2)->queue_depth == Topic::kQueueCapacity;
  ok &= topic.snapshot().group(1)->redelivered == 1;
  ok &= topic.snapshot().group(2)->redelivered == 1;

  unsigned char t1 = 0;
  unsigned char t2 = 0;
  ok &= resume_child(f1, t1) && t1 == 'C';
  ok &= resume_child(f2, t2) && t2 == 'C';
  ok &= refs_are(raw, a, 2, 0, 0, "both/resumed");
  ok &= drain_all(c1) == "DEA";
  ok &= drain_all(c2) == "DEA";
  ok &= refs_are(raw, a, 0, 0, 1, "both/drained");
  topic.collect_garbage();
  ok &= recover_fixes(topic, 0, 0, "both");
  ok &= free_blocks(topic) == Topic::kBlockCount;
  return ok;
}

// Group 2 parks A and its flusher F2 stops at pending.after_match. While
// group 1's holder still has a holder bit, the block word holds one unit and
// one holder. Killing that holder parks A for group 1 as a second unit while
// F2 is still stopped. F2 then resumes without touching the block word or
// group 1's row: the block holds two units until group 2 consumes its copy,
// and group 1 still receives A once.
bool shared_block_park_during_other_flush() {
  ScopedName name("shared_park_during_flush");
  const shm_pubsub::Options o = options_for(name);
  Topic topic(o);
  Topic::Publisher pub(topic);
  Raw raw(o);

  // Group 1 holder H1 stays alive; group 2 holder H2 dies and parks A.
  Child h1 = arm_holder(o, group_opts(1));
  Child h2 = arm_holder(o, group_opts(2));
  publish_both(pub, 'A');
  release_holder(h1);
  require_exit(held_byte(h1) == static_cast<unsigned char>('A'));
  release_holder(h2);
  require_exit(held_byte(h2) == static_cast<unsigned char>('A'));
  for (char c : letters('B', Topic::kQueueCapacity)) publish_both(pub, c);
  kill_child(h2);
  require_exit(topic.collect_garbage() >= 1);
  const int row2 = raw.find_row(2, shm_pubsub::detail::kPendingArmed);
  bool ok = row2 >= 0;
  if (!ok) return false;
  const uint32_t a = shm_pubsub::detail::cell_block(raw.row_at(static_cast<uint32_t>(row2)).cell);
  ok &= refs_are(raw, a, 1, 1, 0, "during/group2_parked");

  // Group 2 consumes B to make one free cell.
  Topic::Subscriber c2(topic, group_opts(2));
  Topic::ReadLoan loan;
  ok &= take_one(c2, loan) == 'B';
  loan.reset();
  ok &= refs_are(raw, a, 1, 1, 0, "during/b_consumed");

  // F2 takes group 2's row to Flushing and stops before reserving a cell.
  Child f2 = stop_in_take(o, group_opts(2), "pending.after_match");
  require_exit(wait_stopped(f2));
  const Raw::RowView stopped = raw.row_at(static_cast<uint32_t>(row2));
  ok &= shm_pubsub::detail::pending_phase(stopped.state) == shm_pubsub::detail::kPendingFlushing;
  ok &= refs_are(raw, a, 1, 1, 0, "during/f2_stopped");

  // Hold kFlushByte so collect_garbage() cannot take over group 2's row.
  const int hold_fd = shm_open(o.name.c_str(), O_RDWR, 0);
  require_exit(hold_fd >= 0);
  require_exit(shm_pubsub::detail::ofd_lock(hold_fd, shm_pubsub::detail::kFlushByte, F_WRLCK) == 0);
  kill_child(h1);
  topic.collect_garbage();
  const Raw::RowView during = raw.row_at(static_cast<uint32_t>(row2));
  ok &= during.state == stopped.state && during.ticket == stopped.ticket &&
        during.cell == stopped.cell;
  const int row1 = raw.find_row(1, shm_pubsub::detail::kPendingArmed);
  ok &= row1 >= 0 && row1 != row2;
  ok &= refs_are(raw, a, 2, 0, 0, "during/group1_parked");
  shm_pubsub::detail::ofd_lock(hold_fd, shm_pubsub::detail::kFlushByte, F_UNLCK);
  close(hold_fd);

  // F2 resumes: it commits its cell without touching the block word.
  unsigned char taken = 0;
  ok &= resume_child(f2, taken) && taken == 'C';
  ok &= raw.occupied_rows() == 1;
  ok &= raw.find_row(2, shm_pubsub::detail::kPendingArmed) < 0;
  ok &= refs_are(raw, a, 2, 0, 0, "during/f2_queued");
  ok &= topic.snapshot().group(2)->redelivered == 1;

  // Group 2 drains its copy; group 1's row still owns the other unit.
  ok &= drain_all(c2) == "DEA";
  ok &= refs_are(raw, a, 1, 0, 0, "during/group2_drained");
  ok &= raw.find_row(1, shm_pubsub::detail::kPendingArmed) == row1;

  // Group 1 drains: B first, then the flush of its row queues A.
  Topic::Subscriber c1(topic, group_opts(1));
  ok &= take_one(c1, loan) == 'B';
  loan.reset();
  ok &= drain_all(c1) == "CDEA";
  ok &= refs_are(raw, a, 0, 0, 1, "during/group1_drained");
  ok &= raw.occupied_rows() == 0;
  topic.collect_garbage();
  ok &= recover_fixes(topic, 0, 0, "during");
  ok &= free_blocks(topic) == Topic::kBlockCount;
  return ok;
}

const char* const kFlushPoints[] = {"pending.before_temp_ref", "pending.before_enqueue",
                                    "pending.after_match",     "queue.after_reserve",
                                    "pending.after_ticket",    "pending.after_commit",
                                    "pending.after_enqueue",   "pending.after_cell_clear"};

// A group 1 flusher dies at each flush point while group 2's row stays
// Armed. Group 2's row state, ticket and cell are unchanged throughout the
// failed reclaims. Both groups still receive every message once.
bool shared_block_one_flusher_dies() {
  bool all = true;
  for (const char* point : kFlushPoints) {
    ScopedName name("shared_one_dies");
    const shm_pubsub::Options o = options_for(name);
    Topic topic(o);
    Topic::Publisher pub(topic);
    Raw raw(o);
    uint32_t a = 0;
    int row1 = -1;
    int row2 = -1;
    bool ok = park_a_both(o, topic, pub, raw, a, row1, row2);
    if (!ok) {
      std::fprintf(stderr, "  %s: setup failed\n", point);
      all = false;
      continue;
    }
    Topic::Subscriber c1(topic, group_opts(1));
    Topic::ReadLoan loan;
    ok &= take_one(c1, loan) == 'B';
    loan.reset();
    ok &= refs_are(raw, a, 2, 0, 0, "one/after_b");

    Child flusher = stop_in_take(o, group_opts(1), point);
    require_exit(wait_stopped(flusher));
    const Raw::RowView parked = raw.row_at(static_cast<uint32_t>(row2));
    ok &= shm_pubsub::detail::pending_phase(parked.state) == shm_pubsub::detail::kPendingArmed;
    ok &= shm_pubsub::detail::pending_group(parked.state) == 2;
    kill_child(flusher);

    // Keep flush_for_collect() from touching either group's row.
    const int hold_fd = shm_open(o.name.c_str(), O_RDWR, 0);
    require_exit(hold_fd >= 0);
    require_exit(shm_pubsub::detail::ofd_lock(hold_fd, shm_pubsub::detail::kFlushByte, F_WRLCK) ==
                 0);
    for (int i = 0; i < 3; ++i) {
      topic.collect_garbage();
      const Raw::RowView now = raw.row_at(static_cast<uint32_t>(row2));
      ok &= now.state == parked.state && now.ticket == parked.ticket && now.cell == parked.cell;
      ok &= refs_are(raw, a, 2, 0, 0, "one/other_row_unchanged");
    }
    shm_pubsub::detail::ofd_lock(hold_fd, shm_pubsub::detail::kFlushByte, F_UNLCK);
    close(hold_fd);

    std::string got1;
    for (int i = 0; i < 3; ++i) {
      topic.collect_garbage();
      got1 += drain_all(c1);
    }
    ok &= got1 == "CDEA";
    ok &= refs_are(raw, a, 1, 0, 0, "one/group1_drained");

    Topic::Subscriber c2(topic, group_opts(2));
    ok &= take_one(c2, loan) == 'B';
    loan.reset();
    ok &= drain_all(c2) == "CDEA";
    ok &= refs_are(raw, a, 0, 0, 1, "one/drained");
    ok &= raw.occupied_rows() == 0;
    topic.collect_garbage();
    ok &= recover_fixes(topic, 0, 0, point);
    ok &= free_blocks(topic) == Topic::kBlockCount;
    if (!ok) {
      std::fprintf(stderr, "  %s: FAIL\n", point);
      all = false;
    }
  }
  return all;
}

// Group 1's row is reused for a new park with a new generation while a stale
// group 1 flusher and a stale group 2 flusher are still stopped at
// pending.after_match. Resuming the group 2 flusher rolls its own row back
// without touching the new group 1 record; resuming the group 1 flusher
// cannot clear or commit the new record. Both groups still receive every
// message once.
bool shared_block_cross_generation() {
  ScopedName name("shared_cross_generation");
  const shm_pubsub::Options o = options_for(name);
  Topic topic(o);
  Topic::Publisher pub(topic);
  Raw raw(o);
  uint32_t a = 0;
  int row1 = -1;
  int row2 = -1;
  bool ok = park_a_both(o, topic, pub, raw, a, row1, row2);
  if (!ok) return false;

  // One stale flusher per group takes its own row to Flushing.
  Child f1 = stop_in_take(o, group_opts(1), "pending.after_match");
  require_exit(wait_stopped(f1));
  Child f2 = stop_in_take(o, group_opts(2), "pending.after_match");
  require_exit(wait_stopped(f2));
  const Raw::RowView old1 = raw.row_at(static_cast<uint32_t>(row1));
  ok &= shm_pubsub::detail::pending_phase(old1.state) == shm_pubsub::detail::kPendingFlushing;
  ok &= shm_pubsub::detail::pending_group(old1.state) == 1;
  const Raw::RowView old2 = raw.row_at(static_cast<uint32_t>(row2));
  ok &= shm_pubsub::detail::pending_phase(old2.state) == shm_pubsub::detail::kPendingFlushing;
  ok &= shm_pubsub::detail::pending_group(old2.state) == 2;
  ok &= refs_are(raw, a, 2, 0, 0, "cross/both_stopped");

  // Group 1 consumes B and drains: the first take rolls the row back (queue
  // full), the next flushes it and takes C..A. Group 2's row is untouched.
  Topic::Subscriber c1(topic, group_opts(1));
  Topic::ReadLoan loan;
  ok &= take_one(c1, loan) == 'B';
  loan.reset();
  ok &= drain_all(c1) == "CDEA";
  ok &= refs_are(raw, a, 1, 0, 0, "cross/group1_drained");
  ok &= raw.find_row(1, shm_pubsub::detail::kPendingArmed) < 0;
  ok &= raw.occupied_rows() == 1;
  const Raw::RowView after1 = raw.row_at(static_cast<uint32_t>(row2));
  ok &= after1.state == old2.state && after1.ticket == old2.ticket && after1.cell == old2.cell;

  // Reuse group 1's row for a new park of X. Group 2's full queue drops the
  // publishes newest, so only group 1 receives X and the backlog.
  publish_group1(pub, 'X');
  Child h3 = arm_holder(o, group_opts(1));
  release_holder(h3);
  require_exit(held_byte(h3) == static_cast<unsigned char>('X'));
  for (char c : letters('F', Topic::kQueueCapacity)) publish_group1(pub, c);
  require_exit(topic.snapshot().group(1)->queue_depth == Topic::kQueueCapacity);
  ok &= refs_are(raw, a, 1, 0, 0, "cross/group2_still_parked");

  const int hold_fd = shm_open(o.name.c_str(), O_RDWR, 0);
  require_exit(hold_fd >= 0);
  require_exit(shm_pubsub::detail::ofd_lock(hold_fd, shm_pubsub::detail::kFlushByte, F_WRLCK) == 0);
  kill_child(h3);
  topic.collect_garbage();
  const Raw::RowView reused = raw.row_at(static_cast<uint32_t>(row1));
  const uint32_t x = shm_pubsub::detail::cell_block(reused.cell);
  ok &= shm_pubsub::detail::pending_phase(reused.state) == shm_pubsub::detail::kPendingArmed;
  ok &= shm_pubsub::detail::pending_group(reused.state) == 1;
  ok &= shm_pubsub::detail::pending_gen(reused.state) > shm_pubsub::detail::pending_gen(old1.state);
  ok &= x != a && x < Topic::kBlockCount;
  ok &= refs_are(raw, x, 1, 0, 0, "cross/new_parked");
  ok &= refs_are(raw, a, 1, 0, 0, "cross/old_still_parked");
  const Raw::RowView still2 = raw.row_at(static_cast<uint32_t>(row2));
  ok &= still2.state == old2.state && still2.ticket == old2.ticket && still2.cell == old2.cell;
  shm_pubsub::detail::ofd_lock(hold_fd, shm_pubsub::detail::kFlushByte, F_UNLCK);
  close(hold_fd);

  // Group 2's stale flusher resumes first: the full queue rolls its own row
  // back to Armed and it takes B. The new group 1 record is untouched.
  unsigned char taken = 0;
  ok &= resume_child(f2, taken) && taken == 'B';
  const Raw::RowView reused_after_f2 = raw.row_at(static_cast<uint32_t>(row1));
  ok &= reused_after_f2.state == reused.state && reused_after_f2.ticket == reused.ticket &&
        reused_after_f2.cell == reused.cell;
  ok &= refs_are(raw, x, 1, 0, 0, "cross/x_after_f2");
  ok &= refs_are(raw, a, 1, 0, 0, "cross/a_after_f2");

  // Group 1's stale flusher resumes next: its state CAS fails against the new
  // generation and it takes F from the full queue.
  ok &= resume_child(f1, taken) && taken == 'F';
  const Raw::RowView reused_after_f1 = raw.row_at(static_cast<uint32_t>(row1));
  ok &= reused_after_f1.state == reused.state && reused_after_f1.ticket == reused.ticket &&
        reused_after_f1.cell == reused.cell;
  ok &= refs_are(raw, x, 1, 0, 0, "cross/x_after_f1");
  ok &= refs_are(raw, a, 1, 0, 0, "cross/a_after_f1");

  // Group 1 drains the rest and the new record: G,H,I then X.
  ok &= drain_all(c1) == "GHIX";
  ok &= refs_are(raw, x, 0, 0, 1, "cross/x_drained");
  ok &= refs_are(raw, a, 1, 0, 0, "cross/a_group2_only");

  // Group 2 drains B..E and its parked A.
  Topic::Subscriber c2(topic, group_opts(2));
  ok &= drain_all(c2) == "CDEA";
  ok &= refs_are(raw, a, 0, 0, 1, "cross/a_drained");
  ok &= raw.occupied_rows() == 0;
  topic.collect_garbage();
  ok &= recover_fixes(topic, 0, 0, "cross");
  ok &= free_blocks(topic) == Topic::kBlockCount;
  return ok;
}

}  // namespace

int main() {
  const bool a = shared_block_takeover_both_groups();
  CHECK(a);
  std::printf("shared_block_takeover_both_groups: %s\n", a ? "pass" : "FAIL");
  const bool b = shared_block_park_during_other_flush();
  CHECK(b);
  std::printf("shared_block_park_during_other_flush: %s\n", b ? "pass" : "FAIL");
  const bool c = shared_block_one_flusher_dies();
  CHECK(c);
  std::printf("shared_block_one_flusher_dies: %s\n", c ? "pass" : "FAIL");
  const bool d = shared_block_cross_generation();
  CHECK(d);
  std::printf("shared_block_cross_generation: %s\n", d ? "pass" : "FAIL");
  return finish("pending_shared_block_test");
}
