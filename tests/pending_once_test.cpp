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
#include <cerrno>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <memory>
#include <string>
#include <vector>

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

struct OneSlot : shm_pubsub::DefaultConfig {
  static constexpr uint32_t kBlockCount = 64;
  static constexpr uint32_t kQueueCapacity = 8;
  static constexpr uint32_t kMaxPublishers = 2;
  static constexpr uint32_t kMaxSubscribers = 1;
  static constexpr uint32_t kMaxGroups = 2;
};

using Topic = shm_pubsub::Topic<PendingConfig>;

SubscriberOptions durable_group(uint32_t g) {
  SubscriberOptions w;
  w.group = g;
  w.delivery = Delivery::kAtLeastOnce;
  w.durable = true;
  return w;
}

SubscriberOptions durable() { return durable_group(1); }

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

// Stops in a collect_garbage() or recover() of its own process, which has no
// endpoint, at `point`. After SIGCONT it writes one byte and exits: 1, or 2 when
// recover() did not return kOk.
enum Maintenance { kCollect, kRecover };

Child stop_in_maintenance(const shm_pubsub::Options& o, const char* point, Maintenance call) {
  int fds[2];
  require_exit(pipe(fds) == 0);
  const pid_t pid = fork();
  require_exit(pid >= 0);
  if (pid == 0) {
    prctl(PR_SET_PDEATHSIG, SIGKILL);
    close(fds[0]);
    close_inherited_fds(fds[1]);
    unsigned char done = 1;
    {
      Topic t(o);
      g_stop_at = point;
      shm_pubsub::detail::fault_hook() = stop_at;
      if (call == kCollect) {
        t.collect_garbage();
      } else if (t.recover() != Status::kOk) {
        done = 2;
      }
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

Child stop_in_collect(const shm_pubsub::Options& o, const char* point) {
  return stop_in_maintenance(o, point, kCollect);
}

// The mapped region itself, for the words no public call reports.
template <class Config>
class RawT {
 public:
  using Region = shm_pubsub::detail::Region<Config>;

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
        blocks + static_cast<size_t>(id) * PendingConfig::kBlockSize);
    return header->state.load();
  }
  uint32_t units(uint32_t id) const {
    return static_cast<uint32_t>(shm_pubsub::detail::queue_refs(state(id)));
  }
  // Adds queue-units to a block directly. Used to inject a leaked reference
  // on paths where protocol 2 never produces one.
  void add_unit(uint32_t id, uint32_t n = 1) {
    const char* blocks =
        reinterpret_cast<const char*>(region_) + shm_pubsub::detail::blocks_offset<Config>();
    auto* header = reinterpret_cast<shm_pubsub::detail::BlockHeader*>(
        const_cast<char*>(blocks) + static_cast<size_t>(id) * PendingConfig::kBlockSize);
    header->state.fetch_add(static_cast<uint64_t>(n) * shm_pubsub::detail::kQueueUnit,
                            std::memory_order_acq_rel);
  }
  uint64_t holders(uint32_t id) const { return state(id) & shm_pubsub::detail::kHolderMask; }
  // The first payload byte of block `id`.
  char payload(uint32_t id) const {
    const char* blocks =
        reinterpret_cast<const char*>(region_) + shm_pubsub::detail::blocks_offset<Config>();
    return blocks[static_cast<size_t>(id) * Config::kBlockSize +
                  sizeof(shm_pubsub::detail::BlockHeader)];
  }
  // The active slot whose owner is `pid`, or the slot count when there is none.
  uint32_t slot_of_pid(pid_t pid) const {
    const uint32_t slots = Config::kMaxPublishers + Config::kMaxSubscribers;
    for (uint32_t i = 0; i < slots; ++i) {
      if (region_->slots[i].pid.load(std::memory_order_relaxed) == static_cast<uint32_t>(pid) &&
          shm_pubsub::detail::lifecycle_state(region_->slots[i].lifecycle.load(
              std::memory_order_acquire)) == shm_pubsub::detail::kSlotActive) {
        return i;
      }
    }
    return slots;
  }
  // How often the free list names `id`; 1000 when the list itself is broken.
  uint32_t times_free(uint32_t id) const {
    uint32_t n = 0;
    const bool ok = region_->free_list.for_each_free([&](uint32_t k) { n += k == id; });
    return ok ? n : 1000;
  }
  // The only occupied pending row, or null. The view is a copy of the row's
  // three words, so the returned pointer names `row_view_` and stays valid
  // until the next call.
  shm_pubsub::detail::PendingRedelivery* row() {
    bool found = false;
    for (uint32_t k = 0; k < pending_rows(); ++k) {
      const auto entry = region_->pending[k];
      if (shm_pubsub::detail::pending_phase(entry.state.load()) ==
          shm_pubsub::detail::kPendingEmpty)
        continue;
      require_exit(!found);
      row_view_ = entry;
      found = true;
    }
    return found ? &row_view_ : nullptr;
  }
  uint32_t parked_block() {
    auto* entry = row();
    require_exit(entry != nullptr);
    return shm_pubsub::detail::cell_block(entry->cell.load());
  }
  uint32_t tagged_rows() const {
    uint32_t n = 0;
    for (uint32_t k = 0; k < pending_rows(); ++k) {
      const uint64_t s = region_->pending[k].state.load();
      n += shm_pubsub::detail::pending_phase(s) != 0 || shm_pubsub::detail::pending_group(s) != 0;
    }
    return n;
  }
  uint32_t occupied_rows() const {
    uint32_t n = 0;
    for (uint32_t k = 0; k < pending_rows(); ++k) {
      n += shm_pubsub::detail::pending_phase(region_->pending[k].state.load()) !=
           shm_pubsub::detail::kPendingEmpty;
    }
    return n;
  }
  shm_pubsub::detail::PendingRedelivery* find_row(uint32_t group, uint32_t phase) {
    for (uint32_t k = 0; k < pending_rows(); ++k) {
      const auto entry = region_->pending[k];
      const uint64_t s = entry.state.load();
      if (shm_pubsub::detail::pending_group(s) == group &&
          shm_pubsub::detail::pending_phase(s) == phase) {
        row_view_ = entry;
        return &row_view_;
      }
    }
    return nullptr;
  }
  // Whether any slot's loan table still names block `id`, and which slot.
  bool loan_names(uint32_t id, uint32_t& slot_out) const {
    const uint32_t slots = Config::kMaxPublishers + Config::kMaxSubscribers;
    const uint32_t loans = shm_pubsub::detail::loan_entries<Config>();
    for (uint32_t i = 0; i < slots; ++i) {
      for (uint32_t k = 0; k < loans; ++k) {
        const uint32_t cell = region_->slots[i].held[k].cell.load(std::memory_order_acquire);
        if (cell != shm_pubsub::detail::kNoEntry && shm_pubsub::detail::cell_block(cell) == id) {
          slot_out = i;
          return true;
        }
      }
    }
    return false;
  }

 private:
  static uint32_t pending_rows() {
    return Config::kMaxSubscribers * shm_pubsub::detail::loan_entries<Config>();
  }
  Region* region_ = nullptr;
  size_t size_ = 0;
  shm_pubsub::detail::PendingRedelivery row_view_;
};

using Raw = RawT<PendingConfig>;

// The references of block `id`: queue-units, holder bits, and how often it is
// in the free list. An underflow shows up as 255 units.
template <class RawType>
bool refs_are(const RawType& raw, uint32_t id, uint32_t units, uint32_t holders,
              uint32_t times_free, const char* label) {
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
template <class TopicType>
bool recover_fixes(TopicType& topic, uint32_t states, uint32_t orphans, const char* label) {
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

// Joins a durable group, says it is ready, waits for 'g', then takes one
// message and stops inside take() at `point`. After SIGCONT it writes the
// payload byte (0 when none was taken) and exits.
Child take_on_signal(const shm_pubsub::Options& o, const char* point) {
  int fds[2];
  require_exit(socketpair(AF_UNIX, SOCK_STREAM, 0, fds) == 0);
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
      const char ready = 'r';
      if (write(fds[1], &ready, 1) != 1) _exit(2);
      char go = 0;
      if (read(fds[1], &go, 1) != 1) _exit(3);
      g_stop_at = point;
      shm_pubsub::detail::fault_hook() = stop_at;
      Topic::ReadLoan loan;
      if (s.take(loan) == Status::kOk && loan.size() == 1) {
        taken = static_cast<unsigned char>(loan.data()[0]);
      }
      shm_pubsub::detail::fault_hook() = nullptr;
    }
    if (write(fds[1], &taken, 1) != 1) _exit(4);
    _exit(0);
  }
  close(fds[1]);
  Child c;
  c.pid = pid;
  c.fd = fds[0];
  char ready = 0;
  require_exit(read(c.fd, &ready, 1) == 1 && ready == 'r');
  return c;
}

// Stops inside publish() at `point`. After SIGCONT it finishes publishing and
// writes one byte and exits.
Child stop_in_publish(const shm_pubsub::Options& o, char payload, const char* point) {
  int fds[2];
  require_exit(pipe(fds) == 0);
  const pid_t pid = fork();
  require_exit(pid >= 0);
  if (pid == 0) {
    prctl(PR_SET_PDEATHSIG, SIGKILL);
    close(fds[0]);
    close_inherited_fds(fds[1]);
    {
      Topic t(o);
      Topic::Publisher p(t);
      g_stop_at = point;
      shm_pubsub::detail::fault_hook() = stop_at;
      Topic::WriteLoan loan;
      if (p.loan(1, loan) == Status::kOk) {
        loan.data()[0] = payload;
        p.publish(std::move(loan));
      }
      shm_pubsub::detail::fault_hook() = nullptr;
    }
    const char done = 'd';
    if (write(fds[1], &done, 1) != 1) _exit(2);
    _exit(0);
  }
  close(fds[1]);
  Child c;
  c.pid = pid;
  c.fd = fds[0];
  return c;
}

using Wide = shm_pubsub::Topic<SmallConfig>;
using WideRaw = RawT<SmallConfig>;

std::string wide_drain_all(Wide::Subscriber& sub) {
  std::string got;
  sub.drain([&](const Wide::ReadLoan& loan) { got.push_back(*loan.data()); });
  return got;
}

Child wide_arm_holder(const shm_pubsub::Options& o, const SubscriberOptions& w) {
  int fds[2];
  require_exit(socketpair(AF_UNIX, SOCK_STREAM, 0, fds) == 0);
  const pid_t pid = fork();
  require_exit(pid >= 0);
  if (pid == 0) {
    prctl(PR_SET_PDEATHSIG, SIGKILL);
    close(fds[0]);
    close_inherited_fds(fds[1]);
    Wide t(o);
    Wide::Subscriber s(t, w);
    const char joined = 'j';
    if (write(fds[1], &joined, 1) != 1) _exit(2);
    char go = 0;
    if (read(fds[1], &go, 1) != 1) _exit(3);
    Wide::ReadLoan loan;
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

Child wide_stop_in_collect(const shm_pubsub::Options& o, const char* point) {
  int fds[2];
  require_exit(pipe(fds) == 0);
  const pid_t pid = fork();
  require_exit(pid >= 0);
  if (pid == 0) {
    prctl(PR_SET_PDEATHSIG, SIGKILL);
    close(fds[0]);
    close_inherited_fds(fds[1]);
    {
      Wide t(o);
      g_stop_at = point;
      shm_pubsub::detail::fault_hook() = stop_at;
      t.collect_garbage();
      shm_pubsub::detail::fault_hook() = nullptr;
    }
    const char done = 'd';
    if (write(fds[1], &done, 1) != 1) _exit(2);
    _exit(0);
  }
  close(fds[1]);
  Child c;
  c.pid = pid;
  c.fd = fds[0];
  return c;
}

// Joins a durable group, signals, waits for 'g', then takes one message and
// stops at `point`. After SIGCONT it writes the payload byte, releases the
// loan, writes 'd', and exits.
Child wide_take_on_signal(const shm_pubsub::Options& o, const SubscriberOptions& w,
                          const char* point) {
  int fds[2];
  require_exit(socketpair(AF_UNIX, SOCK_STREAM, 0, fds) == 0);
  const pid_t pid = fork();
  require_exit(pid >= 0);
  if (pid == 0) {
    prctl(PR_SET_PDEATHSIG, SIGKILL);
    close(fds[0]);
    close_inherited_fds(fds[1]);
    unsigned char taken = 0;
    {
      Wide t(o);
      Wide::Subscriber s(t, w);
      const char ready = 'r';
      if (write(fds[1], &ready, 1) != 1) _exit(2);
      char go = 0;
      if (read(fds[1], &go, 1) != 1) _exit(3);
      g_stop_at = point;
      shm_pubsub::detail::fault_hook() = stop_at;
      Wide::ReadLoan loan;
      if (s.take(loan) == Status::kOk && loan.size() == 1) {
        taken = static_cast<unsigned char>(loan.data()[0]);
      }
      shm_pubsub::detail::fault_hook() = nullptr;
      loan.reset();
    }
    if (write(fds[1], &taken, 1) != 1) _exit(4);
    const char done = 'd';
    if (write(fds[1], &done, 1) != 1) _exit(5);
    _exit(0);
  }
  close(fds[1]);
  Child c;
  c.pid = pid;
  c.fd = fds[0];
  char ready = 0;
  require_exit(read(c.fd, &ready, 1) == 1 && ready == 'r');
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

// Historical P1 blocker: before layout 12 a pending row had no generation.
// Once the block id was recycled and a new hold reused the same row with the
// same numeric cell value, the old finisher's cell CAS succeeded on the new
// record. Layout 12 adds the generation to the row's state word, so this case
// is enabled and must pass.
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

  // The new record is Armed in the same row with the same cell value. Raw
  // state before the old finisher resumes: F is held only by the row.
  Raw raw(o);
  auto* parked = raw.row();
  bool ok = parked != nullptr && shm_pubsub::detail::pending_phase(parked->state.load()) ==
                                     shm_pubsub::detail::kPendingArmed;
  if (parked == nullptr) return false;
  const uint32_t f = raw.parked_block();
  ok &= refs_are(raw, f, 1, 0, 0, "row_generation/parked");
  const uint64_t parked_state = parked->state.load();

  // The old finisher resumes while the new record is Armed in the same row
  // with the same cell value. Its cell CAS must not clear the new record; a
  // generation mismatch leaves the row state untouched.
  unsigned char taken = 0;
  const bool resumed = resume_child(old_flusher, taken);
  if (taken != 0) erase_letter(expect, static_cast<char>(taken));
  ok &= raw.row() != nullptr && raw.row()->state.load() == parked_state;
  const bool all = settle(topic, expect, "row_generation");
  ok &= refs_are(raw, f, 0, 0, 1, "row_generation/drained");
  return ok && resumed && all;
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
  ok &= refs_are(raw, a, 1, 0, 0, "row unit held by the flusher");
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
  bool ok = refs_are(raw, a, 1, 0, 0, "row unit held by the flusher");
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

// Protocol 2 has no temporary reference to leave behind. F1 stops before
// reserving; the row is finished, A is consumed and its block is reused for F.
// F1 then finds its lease gone, delivers nothing and changes no block word.
bool late_flusher_leaves_no_reference() {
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
  ok &= refs_are(raw, a, 0, 1, 0, "resumed");
  ok &= loan.data()[0] == 'F';
  loan.reset();
  ok &= refs_are(raw, a, 0, 0, 1, "released");
  ok &= recover_fixes(topic, 0, 0, "unfolded/first");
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
  ok &= refs_are(raw, a, 0, 0, 1, "resumed");
  ok &= free_blocks(topic) == Topic::kBlockCount;
  publish(pub, 'F');
  ok &= refs_are(raw, a, 1, 0, 0, "block reused");
  ok &= drain_all(consumer) == "F";
  ok &= refs_are(raw, a, 0, 0, 1, "released");
  ok &= recover_fixes(topic, 0, 0, "late_free");
  return settle(topic, "", "late_free") && ok;
}

// A finisher dies after clearing its row and before counting the delivery.
// Protocol 2 has no pending reference left to drop. `stage` is where A is
// when recovery runs: still queued, held by a live consumer, or released.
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
  bool ok = refs_are(raw, a, 1, 0, 0, "cell cleared");
  ok &= raw.row() == nullptr && raw.tagged_rows() == 0;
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
    // No stray unit remains from the dead finisher.
    ok &= refs_are(raw, a, 0, holders, stage == kReleased ? 1 : 0, "before recovery");
  }

  const uint32_t units = stage == kStillQueued ? 1 : 0;
  const uint32_t times_free = stage == kReleased ? 1 : 0;
  ok &= recover_fixes(topic, 0, 0, "first recovery");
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

// The dead finisher's activity word tells its reclamation that it may have owed
// a reference, so collect_garbage() asks for the full repair that finds it.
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

// recover() must not take a live finisher stopped between the clear and the
// release for idle and fold the reference it is about to drop.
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

// Every point at which a flusher can stop, in order.
const char* const kFlushPoints[] = {"pending.before_temp_ref", "pending.before_enqueue",
                                    "pending.after_match",     "queue.after_reserve",
                                    "pending.after_ticket",    "pending.after_commit",
                                    "pending.after_enqueue",   "pending.after_cell_clear"};

// A parked, one free queue cell, and nothing else outstanding: B is consumed.
struct ParkedRoom {
  explicit ParkedRoom(const char* tag)
      : name(tag), o(options_for(name)), topic(o), pub(topic), raw(o) {
    std::string expect;
    std::string backlog;
    park_a(o, topic, pub, expect, backlog);
    a = raw.parked_block();
    consumer.reset(new Topic::Subscriber(topic, durable()));
    Topic::ReadLoan loan;
    require_exit(take_one(*consumer, loan) == 'B');
  }
  uint32_t requests() { return raw.region().repair_pending.load(); }

  ScopedName name;
  shm_pubsub::Options o;
  Topic topic;
  Topic::Publisher pub;
  Raw raw;
  uint32_t a = 0;
  std::unique_ptr<Topic::Subscriber> consumer;
};

bool expect_true(bool ok, const char* where, const char* what) {
  if (!ok) std::fprintf(stderr, "  %s: %s\n", where, what);
  return ok;
}

// A stopped flusher is alive: recover() reports kBusy and changes neither the
// block nor the row, whichever reference the flusher is moving. Once resumed it
// finishes, every message arrives once, and nothing is left to repair.
bool recover_keeps_live_flush(bool in_take) {
  bool all = true;
  for (const char* point : kFlushPoints) {
    ParkedRoom s("pending_live_flush");
    Child flusher = in_take ? stop_in_take(s.o, point) : stop_in_collect(s.o, point);
    require_exit(wait_stopped(flusher));
    const uint64_t state = s.raw.state(s.a);
    const bool parked = s.raw.row() != nullptr;
    const uint32_t tagged = s.raw.tagged_rows();
    bool ok = expect_true(s.topic.recover() == Status::kBusy, point, "recover() was not busy");
    ok &= expect_true(s.raw.state(s.a) == state, point, "recover() changed the block");
    ok &= expect_true((s.raw.row() != nullptr) == parked && s.raw.tagged_rows() == tagged, point,
                      "recover() changed the row");
    unsigned char byte = 0;
    ok &= expect_true(resume_child(flusher, byte), point, "flusher did not finish");
    std::string got = drain_all(*s.consumer);
    if (in_take) got.insert(got.begin(), static_cast<char>(byte));
    ok &= expect_true(got == "CDEA", point, got.c_str());
    ok &= refs_are(s.raw, s.a, 0, 0, 1, point);
    ok &= recover_fixes(s.topic, 0, 0, point);
    ok &= expect_true(s.requests() == 0, point, "a repair request was left behind");
    ok &= free_blocks(s.topic) == Topic::kBlockCount;
    all &= ok;
  }
  return all;
}
bool recover_keeps_live_take_flush() { return recover_keeps_live_flush(true); }
bool recover_keeps_live_collect_flush() { return recover_keeps_live_flush(false); }

// The same flushers, killed there. collect_garbage() alone must return every
// reference they left, whether or not they had an endpoint slot.
enum FlusherKind { kTakeFlusher, kCollectFlusher, kRecoverFlusher };

bool collect_alone_after_dead_flush(FlusherKind kind) {
  bool all = true;
  for (const char* point : kFlushPoints) {
    ParkedRoom s("pending_dead_flush");
    Child flusher =
        kind == kTakeFlusher
            ? stop_in_take(s.o, point)
            : stop_in_maintenance(s.o, point, kind == kCollectFlusher ? kCollect : kRecover);
    require_exit(wait_stopped(flusher));
    kill_child(flusher);
    std::string got;
    // The first pass repairs, the later ones must find nothing to do. Draining
    // in between makes room for a hold that went back to its row.
    for (int i = 0; i < 3; ++i) {
      s.topic.collect_garbage();
      got += drain_all(*s.consumer);
    }
    bool ok = expect_true(got == "CDEA", point, got.c_str());
    ok &= refs_are(s.raw, s.a, 0, 0, 1, point);
    ok &= expect_true(s.requests() == 0, point, "still asks for a repair");
    ok &= expect_true(free_blocks(s.topic) == Topic::kBlockCount, point, "blocks are missing");
    all &= ok;
  }
  return all;
}
bool collect_alone_after_dead_take_flush() { return collect_alone_after_dead_flush(kTakeFlusher); }
bool collect_alone_after_dead_collect_flush() {
  return collect_alone_after_dead_flush(kCollectFlusher);
}
bool collect_alone_after_dead_recover_flush() {
  return collect_alone_after_dead_flush(kRecoverFlusher);
}

// A collector without a slot stops between reserving and committing a cell.
// Local repair for another dead member must not take the cell for a dead one's.
bool live_collect_flush_keeps_its_cell() {
  ParkedRoom s("pending_live_hole");
  Child member = arm_holder(s.o);
  Child flusher = stop_in_collect(s.o, "queue.after_reserve");
  require_exit(wait_stopped(flusher));
  kill_child(member);
  shm_pubsub::RecoveryReport report;
  bool ok = expect_true(s.topic.collect_garbage(&report) == 0 && report.holes_filled == 0,
                        "live_hole", "a live flusher's cell was resolved");
  unsigned char done = 0;
  ok &= resume_child(flusher, done);
  ok &= expect_true(s.topic.collect_garbage() == 1, "live_hole", "dead member not reclaimed");
  const std::string got = drain_all(*s.consumer);
  ok &= expect_true(got == "CDEA", "live_hole", got.c_str());
  return recover_fixes(s.topic, 0, 0, "live_hole") && ok;
}

// Runs in recover(), between its scan and its repairs.
void (*g_after_snapshot)() = nullptr;
int g_snapshots = 0;
void on_snapshot(const char* name) {
  if (g_after_snapshot == nullptr || std::strcmp(name, "repair.after_snapshot") != 0) return;
  ++g_snapshots;
  g_after_snapshot();
}

Status recover_with(Topic& topic, void (*after_snapshot)()) {
  g_after_snapshot = after_snapshot;
  g_snapshots = 0;
  shm_pubsub::detail::fault_hook() = on_snapshot;
  const Status status = topic.recover();
  shm_pubsub::detail::fault_hook() = nullptr;
  g_after_snapshot = nullptr;
  return status;
}

Topic::Subscriber* g_reader = nullptr;
Topic::ReadLoan* g_loan = nullptr;

// Leaves A held by the consumer through g_loan with one queue-unit too many.
// Protocol 2 never leaves a stray unit behind, so the unit is injected
// directly into the block word.
void leak_unit_on_held_block(ParkedRoom& s, Topic::ReadLoan& loan) {
  for (const char want : {'C', 'D', 'E', 'A'}) {
    loan.reset();
    require_exit(take_one(*s.consumer, loan) == want);
  }
  require_exit(s.raw.units(s.a) == 0 && s.raw.holders(s.a) != 0);
  s.raw.add_unit(s.a);
  require_exit(s.raw.units(s.a) == 1);
  g_reader = s.consumer.get();
  g_loan = &loan;
}

// The consumer releases A once, after the scan: the CAS on A's word fails.
// recover() may only return kOk if it repaired the word all the same.
bool recover_repairs_after_lost_cas() {
  ParkedRoom s("recovery_lost_cas");
  Topic::ReadLoan loan;
  leak_unit_on_held_block(s, loan);
  const Status status = recover_with(s.topic, [] { g_loan->reset(); });
  std::printf("  lost_cas: recover=%s scans=%d units=%u in_free_list=%u requests=%u\n",
              shm_pubsub::to_string(status), g_snapshots, s.raw.units(s.a), s.raw.times_free(s.a),
              s.requests());
  bool ok = expect_true(status == Status::kOk, "lost_cas", "one lost race was not repeated");
  ok &= refs_are(s.raw, s.a, 0, 0, 1, "recover() returned ok");
  ok &= expect_true(s.requests() == 0, "lost_cas", "still asks for a repair");
  return recover_fixes(s.topic, 0, 0, "lost_cas") && ok;
}

// The consumer changes A's word after every scan. recover() gives up after a
// bounded number of scans, says so, and leaves the request for
// collect_garbage(), which finishes the repair once the word holds still.
bool recover_reports_unfinished_repair() {
  ParkedRoom s("recovery_unfinished");
  Topic::ReadLoan loan;
  leak_unit_on_held_block(s, loan);
  const Status status = recover_with(s.topic, [] {
    if (*g_loan) {
      require_exit(g_loan->requeue() == Status::kOk);
    } else {
      require_exit(g_reader->take(*g_loan) == Status::kOk);
    }
  });
  std::printf("  unfinished: recover=%s scans=%d units=%u requests=%u\n",
              shm_pubsub::to_string(status), g_snapshots, s.raw.units(s.a), s.requests());
  bool ok = expect_true(status == Status::kBusy, "unfinished", "recover() hid a failed repair");
  ok &= expect_true(g_snapshots >= 1 && g_snapshots <= 8, "unfinished", "unbounded scans");
  ok &= expect_true(s.requests() != 0, "unfinished", "the request was dropped");
  loan.reset();
  drain_all(*s.consumer);
  s.topic.collect_garbage();
  ok &= refs_are(s.raw, s.a, 0, 0, 1, "after collect_garbage");
  ok &= expect_true(s.requests() == 0, "unfinished", "still asks for a repair");
  return recover_fixes(s.topic, 0, 0, "unfinished") && ok;
}

// A publisher that is idle during the scan of a stopped recover() then dies
// with a block in no list. Its reclamation asks for a repair the running
// recover() cannot have made, so that recover() must not clear the request.
bool request_during_recovery_survives() {
  ScopedName name("recovery_request");
  const shm_pubsub::Options o = options_for(name);
  Topic topic(o);
  Raw raw(o);
  int fds[2];
  require_exit(socketpair(AF_UNIX, SOCK_STREAM, 0, fds) == 0);
  Child victim;
  victim.pid = fork();
  require_exit(victim.pid >= 0);
  if (victim.pid == 0) {
    prctl(PR_SET_PDEATHSIG, SIGKILL);
    close(fds[0]);
    close_inherited_fds(fds[1]);
    Topic t(o);
    Topic::Publisher p(t);
    char byte = 'j';
    if (write(fds[1], &byte, 1) != 1 || read(fds[1], &byte, 1) != 1) _exit(2);
    g_stop_at = "loan.after_pop";
    shm_pubsub::detail::fault_hook() = stop_at;
    Topic::WriteLoan loan;
    p.loan(1, loan);
    _exit(3);
  }
  close(fds[1]);
  victim.fd = fds[0];
  char joined = 0;
  require_exit(read(victim.fd, &joined, 1) == 1 && joined == 'j');

  Child recovery = stop_in_maintenance(o, "repair.after_snapshot", kRecover);
  require_exit(wait_stopped(recovery));
  release_holder(victim);
  require_exit(wait_stopped(victim));
  kill_child(victim);
  shm_pubsub::RecoveryReport report;
  bool ok = topic.collect_garbage(&report) == 1 && report.full_repair &&
            report.full_repair_status == Status::kBusy;
  const uint32_t before = raw.region().repair_pending.load();
  unsigned char done = 0;
  ok &= resume_child(recovery, done);
  // The older recover() did finish everything its own scan found.
  ok &= expect_true(done == 1, "request", "the older recover() failed");
  const uint32_t after = raw.region().repair_pending.load();
  const uint32_t leaked = free_blocks(topic);
  for (int i = 0; i < 3; ++i) topic.collect_garbage();
  std::printf("  request: pending=%u->%u free=%u->%u/%u after collect_garbage\n", before, after,
              leaked, free_blocks(topic), Topic::kBlockCount);
  ok &= expect_true(after != 0, "request", "the older recover() cleared a newer request");
  ok &= expect_true(free_blocks(topic) == Topic::kBlockCount, "request", "the block stays lost");
  ok &= expect_true(raw.region().repair_pending.load() == 0, "request", "still asks for a repair");
  return recover_fixes(topic, 0, 0, "request") && ok;
}

// recover() dies between zeroing an orphan's word and listing the block. No
// slot records that, so only its own request makes the next collection repeat
// the repair.
bool collect_alone_after_dead_recovery() {
  ScopedName name("recovery_dead");
  const shm_pubsub::Options o = options_for(name);
  Topic topic(o);
  Raw raw(o);
  uint32_t orphan = 0;
  require_exit(raw.region().free_list.pop(orphan));
  Child recovery = stop_in_maintenance(o, "repair.before_push", kRecover);
  require_exit(wait_stopped(recovery));
  kill_child(recovery);
  topic.collect_garbage();
  bool ok = refs_are(raw, orphan, 0, 0, 1, "after collect_garbage");
  ok &= expect_true(raw.region().repair_pending.load() == 0, "dead", "still asks for a repair");
  return recover_fixes(topic, 0, 0, "dead") && ok;
}

// A block that is both queued and free cannot be repaired. kOk would be false.
bool recover_reports_referenced_free_block() {
  ScopedName name("recovery_damaged");
  const shm_pubsub::Options o = options_for(name);
  Topic topic(o);
  Topic::Publisher pub(topic);
  Topic::Subscriber sub(topic, durable());
  Raw raw(o);
  publish(pub, 'A');
  const uint32_t id =
      shm_pubsub::detail::cell_block(raw.region().groups[1].queue.cell(0).value.load());
  require_exit(raw.region().free_list.force_push(id));
  shm_pubsub::RecoveryReport report;
  const Status status = topic.recover(&report);
  return expect_true(status == Status::kCorrupted && report.inconsistencies == 1, "damaged",
                     shm_pubsub::to_string(status));
}

// collect_garbage() reclaims a dead publisher whose last operation names A
// while a live take() is flushing A with a temporary reference. Recounting A
// then must not drop that reference; the reclaim leaves a repair request.
bool collect_reclaims_dead_publisher_during_live_flush() {
  ScopedName name("recovery_dead_pub_flush");
  const shm_pubsub::Options o = options_for(name);
  Topic topic(o);
  Topic::Publisher pub(topic);
  Raw raw(o);

  Child holder = arm_holder(o);
  Child publisher = stop_in_publish(o, 'A', "publish.before_release");
  require_exit(wait_stopped(publisher));
  release_holder(holder);
  require_exit(held_byte(holder) == static_cast<unsigned char>('A'));
  for (char c = 'B'; c <= 'E'; ++c) publish(pub, c);
  require_exit(topic.snapshot().group(1)->queue_depth == Topic::kQueueCapacity);
  kill_child(holder);
  require_exit(topic.collect_garbage() >= 1);
  const uint32_t a = raw.parked_block();
  bool ok = refs_are(raw, a, 1, 1, 0, "parked with dead publisher bit");

  Topic::Subscriber consumer(topic, durable());
  Topic::ReadLoan loan;
  require_exit(take_one(consumer, loan) == 'B');
  loan.reset();
  Child flusher = stop_in_take(o, "pending.before_enqueue");
  require_exit(wait_stopped(flusher));
  ok &= refs_are(raw, a, 1, 1, 0, "row unit held by the flusher");

  // Keep flush_for_collect() from finishing the row itself, so the dead
  // publisher's recount is the only thing that could touch A.
  const int hold_fd = shm_open(o.name.c_str(), O_RDWR, 0);
  require_exit(hold_fd >= 0);
  require_exit(shm_pubsub::detail::ofd_lock(hold_fd, shm_pubsub::detail::kFlushByte, F_WRLCK) == 0);
  kill_child(publisher);
  topic.collect_garbage();
  ok &= refs_are(raw, a, 1, 0, 0, "recount skipped while flushing");
  ok &= expect_true(raw.region().repair_pending.load() != 0, "dead_pub_flush",
                    "the skipped recount raised no repair request");
  shm_pubsub::detail::ofd_lock(hold_fd, shm_pubsub::detail::kFlushByte, F_UNLCK);
  close(hold_fd);

  unsigned char taken = 0;
  ok &= resume_child(flusher, taken) && taken == static_cast<unsigned char>('C');
  ok &= refs_are(raw, a, 1, 0, 0, "queued after resume");
  topic.collect_garbage();
  ok &= expect_true(raw.region().repair_pending.load() == 0, "dead_pub_flush",
                    "still asks for a repair");
  std::string got;
  got.push_back(static_cast<char>(taken));
  got += drain_all(consumer);
  ok &= expect_true(got == "CDEA", "dead_pub_flush", got.c_str());
  ok &= refs_are(raw, a, 0, 0, 1, "released");
  ok &= recover_fixes(topic, 0, 0, "dead_pub_flush");
  ok &= free_blocks(topic) == Topic::kBlockCount;
  return ok;
}

// The flush gate in recount_in_flight() is only a check: a flusher can start
// after it returns false and add a temporary reference before the recount
// reads the block. recount_block() must recheck for a live flush before its
// CAS and leave the repair request instead of folding that reference. Covers
// both a take() flush and a slotless collect_garbage() flush.
bool recount_skips_flush_started_after_gate() {
  bool all = true;
  for (int variant = 0; variant < 2; ++variant) {
    const bool slotless = variant == 1;
    const char* tag = slotless ? "recount_slotless_flush" : "recount_take_flush";
    ScopedName name(tag);
    const shm_pubsub::Options o = options_for(name);
    Topic topic(o);
    Topic::Publisher pub(topic);
    Raw raw(o);

    Child holder = arm_holder(o);
    Child publisher = stop_in_publish(o, 'A', "publish.before_release");
    require_exit(wait_stopped(publisher));
    release_holder(holder);
    require_exit(held_byte(holder) == static_cast<unsigned char>('A'));
    for (char c = 'B'; c <= 'E'; ++c) publish(pub, c);
    require_exit(topic.snapshot().group(1)->queue_depth == Topic::kQueueCapacity);
    kill_child(holder);
    require_exit(topic.collect_garbage() >= 1);
    const uint32_t a = raw.parked_block();
    bool ok = refs_are(raw, a, 1, 1, 0, "parked with dead publisher bit");

    Topic::Subscriber consumer(topic, durable());
    Topic::ReadLoan loan;
    require_exit(take_one(consumer, loan) == 'B');
    loan.reset();
    kill_child(publisher);

    // The take() flusher needs an endpoint before recover() locks every free
    // slot byte, so it is created first and told when to take.
    Child flusher;
    if (!slotless) flusher = take_on_signal(o, "pending.before_enqueue");
    Child collector = slotless ? stop_in_collect(o, "recount.before_observe")
                               : stop_in_maintenance(o, "recount.before_observe", kRecover);
    require_exit(wait_stopped(collector));
    if (slotless) {
      flusher = stop_in_collect(o, "pending.before_enqueue");
      require_exit(wait_stopped(flusher));
    } else {
      const char go = 'g';
      require_exit(write(flusher.fd, &go, 1) == 1);
      require_exit(wait_stopped(flusher));
    }
    ok &= refs_are(raw, a, 1, 1, 0, "row unit held by the flusher");

    unsigned char done = 0;
    ok &= resume_child(collector, done);
    ok &=
        expect_true(slotless ? done == 1 : done == 2, tag, "collector did not finish as expected");
    ok &= refs_are(raw, a, 1, 0, 0, "recount skipped while flushing");
    const uint32_t requests = raw.region().repair_pending.load();
    ok &= expect_true(slotless ? requests >= 2 : requests != 0, tag,
                      "the skipped recount raised no repair request");

    unsigned char taken = 0;
    ok &= resume_child(flusher, taken);
    if (!slotless) ok &= expect_true(taken == static_cast<unsigned char>('C'), tag, "flusher");
    ok &= refs_are(raw, a, 1, 0, 0, "queued after resume");
    topic.collect_garbage();
    ok &= expect_true(raw.region().repair_pending.load() == 0, tag, "still asks for a repair");
    std::string got;
    if (!slotless) got.push_back(static_cast<char>(taken));
    got += drain_all(consumer);
    ok &= expect_true(got == "CDEA", tag, got.c_str());
    ok &= refs_are(raw, a, 0, 0, 1, "released");
    ok &= recover_fixes(topic, 0, 0, tag);
    ok &= free_blocks(topic) == Topic::kBlockCount;
    all &= ok;
  }
  return all;
}

// A queue whose positions cannot be read is not repaired and not reported as
// kOk; recover() returns kCorrupted and withdraws its own request.
bool recover_reports_unreadable_queue_positions() {
  ScopedName name("recovery_bad_queue");
  const shm_pubsub::Options o = options_for(name);
  Topic topic(o);
  Raw raw(o);
  auto& q = raw.region().groups[1].queue;
  bool ok = true;

  q.dequeue_pos.store(0);
  q.enqueue_pos.store(Topic::kQueueCapacity + 1);
  shm_pubsub::RecoveryReport report;
  Status status = topic.recover(&report);
  ok &= expect_true(status == Status::kCorrupted && report.inconsistencies == 1, "bad_queue/span",
                    shm_pubsub::to_string(status));
  ok &= expect_true(raw.region().repair_pending.load() == 0, "bad_queue/span",
                    "a failed scan left a request");

  q.dequeue_pos.store(3);
  q.enqueue_pos.store(1);
  report = shm_pubsub::RecoveryReport();
  status = topic.recover(&report);
  ok &= expect_true(status == Status::kCorrupted && report.inconsistencies == 1, "bad_queue/order",
                    shm_pubsub::to_string(status));
  ok &= expect_true(raw.region().repair_pending.load() == 0, "bad_queue/order",
                    "a failed scan left a request");
  return ok;
}

void wide_publish(Wide::Publisher& pub, char c) {
  const shm_pubsub::PublishResult r = pub.publish_copy(&c, 1);
  require_exit(r.status == Status::kOk && r.delivered >= 1);
}

Child wide_publish_stop(const shm_pubsub::Options& o, char payload, const char* point) {
  int fds[2];
  require_exit(pipe(fds) == 0);
  const pid_t pid = fork();
  require_exit(pid >= 0);
  if (pid == 0) {
    prctl(PR_SET_PDEATHSIG, SIGKILL);
    close(fds[0]);
    close_inherited_fds(fds[1]);
    {
      Wide t(o);
      Wide::Publisher p(t);
      g_stop_at = point;
      shm_pubsub::detail::fault_hook() = stop_at;
      p.publish_copy(&payload, 1);
      shm_pubsub::detail::fault_hook() = nullptr;
    }
    const char done = 'd';
    if (write(fds[1], &done, 1) != 1) _exit(2);
    _exit(0);
  }
  close(fds[1]);
  Child c;
  c.pid = pid;
  c.fd = fds[0];
  return c;
}

bool wide_resume_take(Child& c, unsigned char& taken) {
  if (kill(c.pid, SIGCONT) != 0) return false;
  const bool got = read(c.fd, &taken, 1) == 1;
  char done = 0;
  const bool finished = read(c.fd, &done, 1) == 1 && done == 'd';
  close_child(c);
  int code = 0;
  const bool exited =
      waitpid(c.pid, &code, 0) == c.pid && WIFEXITED(code) && WEXITSTATUS(code) == 0;
  c.pid = -1;
  return got && finished && exited;
}

// A Published row's owner slot is reclaimed while a claimed cell of the same
// block is in the queue. Protocol 2's resume_parks() rolls the row back to
// Empty and keeps the holder bit and loan; resolve_queues() then waits for the
// paused member and releases the claimed cell. The slot stays RECLAIMING until
// the next reclamation finishes the hold.
bool parked_claim_order_converges(bool live_claim) {
  ScopedName name(live_claim ? "pending_parked_claim_live" : "pending_parked_claim_dead");
  const shm_pubsub::Options o = options_for(name);
  Wide topic(o);
  Wide::Publisher pub(topic);
  const SubscriberOptions w = durable();
  Child h1 = wide_arm_holder(o, w);
  wide_publish(pub, 'A');
  release_holder(h1);
  require_exit(held_byte(h1) == static_cast<unsigned char>('A'));
  kill_child(h1);

  // H1's reclaimer dies after redelivering A into the queue: A is queued
  // while H1's holder bit and loan are still present.
  Child r1 = wide_stop_in_collect(o, "redeliver.after_enqueue");
  require_exit(wait_stopped(r1));
  kill_child(r1);

  wide_publish(pub, 'B');
  wide_publish(pub, 'C');
  wide_publish(pub, 'D');
  require_exit(topic.snapshot().group(1)->queue_depth == Wide::kQueueCapacity);

  // The next reclaimer parks A and dies at after_publish, leaving a Published
  // row with H1's holder bit still set.
  Child r2 = wide_stop_in_collect(o, "pending.after_publish");
  require_exit(wait_stopped(r2));
  WideRaw raw(o);
  auto* row = raw.row();
  bool ok = row != nullptr && shm_pubsub::detail::pending_phase(row->state.load()) ==
                                  shm_pubsub::detail::kPendingPublished;
  const uint32_t a = raw.parked_block();
  ok &= refs_are(raw, a, 1, 1, 0, "published");

  // A second member claims the queued A and stops between claim and release.
  Child h2 = wide_take_on_signal(o, w, "take.after_claim");
  release_holder(h2);
  require_exit(wait_stopped(h2));
  kill_child(r2);

  ok &= raw.row() != nullptr && shm_pubsub::detail::pending_phase(raw.row()->state.load()) ==
                                    shm_pubsub::detail::kPendingPublished;
  const uint32_t owner = shm_pubsub::detail::pending_owner(raw.row()->state.load());

  const uint64_t start = shm_pubsub::detail::monotonic_ns();
  topic.collect_garbage();
  const uint64_t elapsed = shm_pubsub::detail::monotonic_ns() - start;
  // The paused member is not waited for indefinitely: the slot remains
  // RECLAIMING after the first reclamation, the Published row was rolled back
  // to Empty, and the call returns after the bounded waits.
  ok &= elapsed < 2000000000ULL;
  ok &= shm_pubsub::detail::lifecycle_state(raw.region().slots[owner].lifecycle.load()) ==
        shm_pubsub::detail::kSlotReclaiming;
  ok &= raw.row() == nullptr && raw.tagged_rows() == 0;
  if (live_claim) {
    ok &= refs_are(raw, a, 1, 1, 0, "parked_claim_live/first_reclaim");
    unsigned char taken = 0;
    ok &= wide_resume_take(h2, taken) && taken == static_cast<unsigned char>('A');
    topic.collect_garbage();
  } else {
    // Killing the member leaves its claimed cell for resolve_queues() to
    // release on the next reclamation, which then finishes the row.
    ok &= refs_are(raw, a, 1, 1, 0, "parked_claim_dead/first_reclaim");
    kill_child(h2);
    topic.collect_garbage();
  }

  Wide::Subscriber consumer(topic, w);
  const std::string got = wide_drain_all(consumer);
  const std::string expected = "ABCD";
  ok &= sorted_copy(got) == sorted_copy(expected);
  if (sorted_copy(got) != sorted_copy(expected)) {
    std::fprintf(stderr, "  parked_claim: got=\"%s\" expected=\"%s\"\n", got.c_str(),
                 expected.c_str());
  }
  ok &= raw.row() == nullptr && raw.tagged_rows() == 0;
  ok &= refs_are(raw, a, 0, 0, 1, "drained");
  ok &= recover_fixes(topic, 0, 0, live_claim ? "parked_claim_live" : "parked_claim_dead");
  ok &= topic.snapshot().free_list_consistent && free_blocks(topic) == Wide::kBlockCount;
  return ok;
}

bool parked_claim_order_converges_dead() { return parked_claim_order_converges(false); }
bool parked_claim_order_converges_live() { return parked_claim_order_converges(true); }

bool pending_state_encoding() {
  using namespace shm_pubsub::detail;
  bool ok = true;
  ok &= sizeof(PendingRedeliveryTable<4>) == 80 && alignof(PendingRedeliveryTable<4>) == 8;
  ok &= offsetof(PendingRedeliveryTable<4>, state) == 0 &&
        offsetof(PendingRedeliveryTable<4>, ticket) == 32 &&
        offsetof(PendingRedeliveryTable<4>, cell) == 64;
  ok &= sizeof(PendingRedeliveryTable<4>::state) == 32 &&
        sizeof(PendingRedeliveryTable<4>::ticket) == 32 &&
        sizeof(PendingRedeliveryTable<4>::cell) == 16;
  uint64_t s = make_pending_state(0, kPendingArmed, 0, 64);
  ok &= pending_group(s) == 64 && pending_phase(s) == kPendingArmed && pending_owner(s) == 0 &&
        pending_gen(s) == 0;
  const uint64_t maxgen = (1ULL << 48) - 1;
  s = make_pending_state(maxgen, kPendingCommitted, 63, 127);
  ok &= pending_gen(s) == maxgen && pending_owner(s) == 63 &&
        pending_phase(s) == kPendingCommitted && pending_group(s) == 127;
  s = make_pending_state(7, kPendingPublished, 55, 1);
  ok &= pending_gen(s) == 7 && pending_owner(s) == 55 && pending_phase(s) == kPendingPublished &&
        pending_group(s) == 1;
  s = make_pending_state(9, kPendingFlushing, 63, 2);
  ok &= pending_gen(s) == 9 && pending_owner(s) == 63 && pending_phase(s) == kPendingFlushing &&
        pending_group(s) == 2;
  ok &= make_pending_state(123, kPendingEmpty, 0, 0) == (123ULL << 16);
  ok &= make_pending_state(123, kPendingArmed, 0, 64) == ((123ULL << 16) | (3ULL << 7) | 64ULL);
  uint64_t t = make_pending_ticket(64, (1ULL << 57) - 1);
  ok &= pending_ticket_group(t) == 64 && pending_ticket_pos(t) == (1ULL << 57) - 1;
  t = make_pending_ticket(1, 0);
  ok &= pending_ticket_group(t) == 1 && pending_ticket_pos(t) == 0;
  ok &= config_hash<shm_pubsub::DefaultConfig>() == 0xe5780eceb83caf9aULL;
  ok &= sizeof(Region<shm_pubsub::DefaultConfig>) == 16704 &&
        blocks_offset<shm_pubsub::DefaultConfig>() == 20480 &&
        region_size<shm_pubsub::DefaultConfig>() == 1069056;
  ok &= sizeof(Region<SmallConfig>) == 6080 && region_size<SmallConfig>() == 270336;
  ok &= sizeof(Region<PendingConfig>) == 3520 && region_size<PendingConfig>() == 135168;
  // OneSlot keeps the same region size in the 24-byte row layout and the
  // 20-byte three-array layout: sizeof(Region) and the file size must not
  // change.
  ok &= sizeof(Region<OneSlot>) == 3584 && blocks_offset<OneSlot>() == 4096 &&
        region_size<OneSlot>() == 266240;
  return ok;
}

// Reuses the same row and the same block id 10,000 times. Every cycle parks A
// while the queue is full, drains the backlog and A, and checks the block
// reference count and the free list.
bool row_reuse_stress() {
  ScopedName name("pending_row_reuse_stress");
  const shm_pubsub::Options o = options_for(name);
  Topic topic(o);
  Topic::Publisher pub(topic);
  Raw raw(o);
  uint64_t last_gen = 0;
  bool ok = true;
  const int kIterations = 10000;
  for (int it = 0; it < kIterations && ok; ++it) {
    Child holder = arm_holder(o);
    publish(pub, 'A');
    release_holder(holder);
    require_exit(held_byte(holder) == static_cast<unsigned char>('A'));
    const std::string backlog = fill_queue(pub);
    kill_child(holder);
    require_exit(topic.collect_garbage() >= 1);
    auto* entry = raw.row();
    if (entry == nullptr) {
      std::fprintf(stderr, "  row_reuse: iteration %d has no occupied row\n", it);
      ok = false;
      break;
    }
    const uint64_t state = entry->state.load();
    ok &= shm_pubsub::detail::pending_phase(state) == shm_pubsub::detail::kPendingArmed;
    ok &= shm_pubsub::detail::pending_gen(state) > last_gen;
    last_gen = shm_pubsub::detail::pending_gen(state);
    const uint32_t id = raw.parked_block();
    ok &= refs_are(raw, id, 1, 0, 0, "row_reuse_parked");
    std::string got;
    {
      Topic::Subscriber sub(topic, durable());
      got = drain_all(sub);
    }
    ok &= sorted_copy(got) == sorted_copy(std::string("A") + backlog);
    ok &= raw.row() == nullptr && raw.tagged_rows() == 0;
    ok &= refs_are(raw, id, 0, 0, 1, "row_reuse_drained");
    shm_pubsub::RecoveryReport report;
    const Status status = topic.recover(&report);
    ok &= status == Status::kOk && report.inconsistencies == 0 &&
          topic.snapshot().free_list_consistent && free_blocks(topic) == Topic::kBlockCount;
    if (!ok) {
      std::fprintf(stderr,
                   "  row_reuse: iteration %d gen=%llu got=\"%s\" expect=\"%s\" recover=%s "
                   "inconsistencies=%u free=%u/%u\n",
                   it, static_cast<unsigned long long>(last_gen), got.c_str(),
                   sorted_copy(std::string("A") + backlog).c_str(), shm_pubsub::to_string(status),
                   report.inconsistencies, free_blocks(topic), Topic::kBlockCount);
      break;
    }
  }
  return ok;
}

// A reclaimer dies at pending.after_publish (row Published, holder bit still
// set). A consumer frees one queue cell; the next collection must finish the
// row instead of letting requeue_held() deliver A and strand the row.
bool park_crash_then_room() {
  ScopedName name("pending_park_crash_room");
  const shm_pubsub::Options o = options_for(name);
  Topic topic(o);
  Topic::Publisher pub(topic);
  Child holder = arm_holder(o);
  publish(pub, 'A');
  release_holder(holder);
  require_exit(held_byte(holder) == static_cast<unsigned char>('A'));
  const std::string backlog = fill_queue(pub);
  kill_child(holder);
  Child reclaimer = stop_in_collect(o, "pending.after_publish");
  require_exit(wait_stopped(reclaimer));
  kill_child(reclaimer);
  Raw raw(o);
  auto* row = raw.row();
  bool ok = row != nullptr && shm_pubsub::detail::pending_phase(row->state.load()) ==
                                  shm_pubsub::detail::kPendingPublished;
  const uint32_t id = raw.parked_block();
  ok &= refs_are(raw, id, 0, 1, 0, "after_publish");

  Topic::Subscriber consumer(topic, durable());
  Topic::ReadLoan loan;
  require_exit(take_one(consumer, loan) == 'B');
  loan.reset();
  topic.collect_garbage();
  std::string got(1, 'B');
  got += drain_all(consumer);
  ok &= sorted_copy(got) == sorted_copy(std::string("A") + backlog);
  ok &= raw.row() == nullptr && raw.tagged_rows() == 0;
  ok &= refs_are(raw, id, 0, 0, 1, "drained");
  ok &= topic.snapshot().group(1)->redelivered == 1;
  ok &= recover_fixes(topic, 0, 0, "park_crash_then_room");
  ok &= free_blocks(topic) == Topic::kBlockCount;
  return ok;
}

// S4: a Claimed row owns no queue-unit. account_block() (taken over by another
// process) and recount_block() (on the publisher's slot, before the dead
// member's slot is processed) must count only the sibling group's Armed row.
bool park_claimed_counts_zero(bool after_cell_write, bool account_variant) {
  ScopedName name(after_cell_write ? (account_variant ? "pending_claimed_zero_acct_cell"
                                                      : "pending_claimed_zero_recount_cell")
                                   : (account_variant ? "pending_claimed_zero_acct_claim"
                                                      : "pending_claimed_zero_recount_claim"));
  const shm_pubsub::Options o = options_for(name);
  const char* claim_point = after_cell_write ? "pending.after_cell_write" : "pending.after_claim";
  Wide topic(o);
  Wide::Publisher pub(topic);
  const SubscriberOptions w1 = durable();
  const SubscriberOptions w2 = durable_group(2);
  Child h1 = wide_arm_holder(o, w1);
  Child h2 = wide_arm_holder(o, w2);

  Child pub_child;
  if (account_variant) {
    wide_publish(pub, 'A');
  } else {
    // The publisher dies at publish.before_release: A is in both group
    // queues and its own holder bit is still set.
    pub_child = wide_publish_stop(o, 'A', "publish.before_release");
    require_exit(wait_stopped(pub_child));
  }
  release_holder(h1);
  require_exit(held_byte(h1) == static_cast<unsigned char>('A'));
  release_holder(h2);
  require_exit(held_byte(h2) == static_cast<unsigned char>('A'));

  std::string backlog;
  for (char c = 'B'; c <= 'E'; ++c) {
    wide_publish(pub, c);
    backlog.push_back(c);
  }
  require_exit(topic.snapshot().group(1)->queue_depth == Wide::kQueueCapacity);
  require_exit(topic.snapshot().group(2)->queue_depth == Wide::kQueueCapacity);

  // Group 2's holder dies; its reclaimer parks A for group 2 (Armed row).
  kill_child(h2);
  topic.collect_garbage();
  WideRaw raw(o);
  auto* row2 = raw.find_row(2, shm_pubsub::detail::kPendingArmed);
  bool ok = row2 != nullptr;
  const uint32_t a = row2 != nullptr ? shm_pubsub::detail::cell_block(row2->cell.load()) : 0;
  ok &= refs_are(raw, a, 1, account_variant ? 1 : 2, 0, "group2_parked");

  // Group 1's holder dies and its reclaimer stops in the Claimed phase.
  kill_child(h1);
  Child r1 = wide_stop_in_collect(o, claim_point);
  require_exit(wait_stopped(r1));
  ok &= raw.find_row(1, shm_pubsub::detail::kPendingClaimed) != nullptr;
  ok &= raw.occupied_rows() == 2;
  ok &= refs_are(raw, a, 1, account_variant ? 1 : 2, 0, "claimed_row");

  if (account_variant) {
    // Group 2's executor stops at pending.before_temp_ref, leaving a Flushing
    // row with no temporary reference yet.
    Child ex = wide_take_on_signal(o, w2, "pending.before_temp_ref");
    const char go = 'g';
    require_exit(write(ex.fd, &go, 1) == 1);
    require_exit(wait_stopped(ex));
    ok &= raw.find_row(2, shm_pubsub::detail::kPendingFlushing) != nullptr;
    ok &= refs_are(raw, a, 1, 1, 0, "flushing_row");
    // Another process takes over the Flushing row and calls account_block(A).
    topic.collect_garbage();
    ok &= raw.find_row(2, shm_pubsub::detail::kPendingArmed) != nullptr;
    ok &= raw.find_row(1, shm_pubsub::detail::kPendingClaimed) != nullptr;
    ok &= refs_are(raw, a, 1, 1, 0, "account_block_claimed_zero");
    kill_child(r1);
    kill_child(ex);
    topic.collect_garbage();
  } else {
    // The publisher slot is processed before the dead member's slot; the
    // Claimed row is still there when recount_block() runs.
    kill_child(pub_child);
    kill_child(r1);
    shm_pubsub::RecoveryReport report;
    topic.collect_garbage(&report);
    ok &= report.blocks_recounted == 1;
    ok &= raw.find_row(1, shm_pubsub::detail::kPendingArmed) != nullptr;
    ok &= raw.find_row(2, shm_pubsub::detail::kPendingArmed) != nullptr;
    ok &= refs_are(raw, a, 2, 0, 0, "recount_claimed_zero");
  }

  Wide::Subscriber s1(topic, w1);
  Wide::Subscriber s2(topic, w2);
  const std::string got1 = wide_drain_all(s1);
  const std::string got2 = wide_drain_all(s2);
  const std::string expected = sorted_copy(std::string("A") + backlog);
  if (sorted_copy(got1) != expected || sorted_copy(got2) != expected) {
    std::fprintf(stderr, "  park_claimed_zero: got1=\"%s\" got2=\"%s\" expected=\"%s\"\n",
                 got1.c_str(), got2.c_str(), expected.c_str());
  }
  ok &= sorted_copy(got1) == expected && sorted_copy(got2) == expected;
  ok &= raw.occupied_rows() == 0 && raw.tagged_rows() == 0;
  ok &= refs_are(raw, a, 0, 0, 1, "drained");
  ok &= recover_fixes(topic, 0, 0, "park_claimed_counts_zero");
  ok &= topic.snapshot().free_list_consistent && free_blocks(topic) == Wide::kBlockCount;
  return ok;
}

bool park_claimed_counts_zero_acct_claim() { return park_claimed_counts_zero(false, true); }
bool park_claimed_counts_zero_acct_cell() { return park_claimed_counts_zero(true, true); }
bool park_claimed_counts_zero_recount_claim() { return park_claimed_counts_zero(false, false); }
bool park_claimed_counts_zero_recount_cell() { return park_claimed_counts_zero(true, false); }

Child wide_join_and_pause(const shm_pubsub::Options& o, const SubscriberOptions& w) {
  int fds[2];
  require_exit(socketpair(AF_UNIX, SOCK_STREAM, 0, fds) == 0);
  const pid_t pid = fork();
  require_exit(pid >= 0);
  if (pid == 0) {
    prctl(PR_SET_PDEATHSIG, SIGKILL);
    close(fds[0]);
    close_inherited_fds(fds[1]);
    Wide t(o);
    Wide::Subscriber s(t, w);
    const char ready = 'j';
    if (write(fds[1], &ready, 1) != 1) _exit(2);
    pause();
    _exit(0);
  }
  close(fds[1]);
  Child c;
  c.pid = pid;
  c.fd = fds[0];
  char ready = 0;
  require_exit(read(c.fd, &ready, 1) == 1 && ready == 'j');
  return c;
}

// Joins, signals, waits for 'g', then waits up to timeout_ms for one byte.
// Writes the byte (0 on failure) and 'd', then exits.
Child wide_wait_receive_on_signal(const shm_pubsub::Options& o, const SubscriberOptions& w,
                                  int timeout_ms) {
  int fds[2];
  require_exit(socketpair(AF_UNIX, SOCK_STREAM, 0, fds) == 0);
  const pid_t pid = fork();
  require_exit(pid >= 0);
  if (pid == 0) {
    prctl(PR_SET_PDEATHSIG, SIGKILL);
    close(fds[0]);
    close_inherited_fds(fds[1]);
    {
      Wide t(o);
      Wide::Subscriber s(t, w);
      const char ready = 'r';
      if (write(fds[1], &ready, 1) != 1) _exit(2);
      char go = 0;
      if (read(fds[1], &go, 1) != 1) _exit(3);
      char buf[1] = {0};
      const shm_pubsub::ReceiveResult r =
          s.wait_receive(buf, 1, std::chrono::milliseconds(timeout_ms));
      const char got = (r.status == Status::kOk && r.size == 1) ? buf[0] : 0;
      if (write(fds[1], &got, 1) != 1) _exit(4);
      const char done = 'd';
      if (write(fds[1], &done, 1) != 1) _exit(5);
    }
    _exit(0);
  }
  close(fds[1]);
  Child c;
  c.pid = pid;
  c.fd = fds[0];
  char ready = 0;
  require_exit(read(c.fd, &ready, 1) == 1 && ready == 'r');
  return c;
}

// Reads the byte and 'd' from a waiter child, waiting for it to exit.
bool finish_waiter(Child& c, unsigned char& got) {
  if (read(c.fd, &got, 1) != 1) return false;
  char done = 0;
  const bool finished = read(c.fd, &done, 1) == 1 && done == 'd';
  close_child(c);
  int code = 0;
  const bool exited =
      waitpid(c.pid, &code, 0) == c.pid && WIFEXITED(code) && WEXITSTATUS(code) == 0;
  c.pid = -1;
  return finished && exited;
}

template <class RawType>
bool wait_for_waiter(RawType& raw, uint32_t group, const char* label) {
  const uint64_t deadline = shm_pubsub::detail::monotonic_ns() + 1000000000ULL;
  while (raw.region().groups[group].queue.wake.waiters.load(std::memory_order_acquire) == 0) {
    if (shm_pubsub::detail::monotonic_ns() > deadline) {
      std::fprintf(stderr, "  %s: waiter never slept\n", label);
      return false;
    }
    std::this_thread::sleep_for(std::chrono::microseconds(100));
  }
  return true;
}

// A durable group whose policy blocks publishers on a full queue.
SubscriberOptions blocking_durable(uint32_t g = 1) {
  SubscriberOptions w = durable_group(g);
  w.overflow = shm_pubsub::Overflow::kBlock;
  return w;
}

// A waiter that has registered may still be on its way into futex_wait();
// give it time to be asleep before the state it waits for changes.
void let_waiter_sleep() { std::this_thread::sleep_for(std::chrono::milliseconds(50)); }

// Waits until a kBlock publisher has registered on group `group`'s space word.
template <class RawType>
bool wait_for_space_waiter(RawType& raw, uint32_t group, const char* label) {
  const uint64_t deadline = shm_pubsub::detail::monotonic_ns() + 1000000000ULL;
  while (raw.region().groups[group].space.waiters.load(std::memory_order_acquire) == 0) {
    if (shm_pubsub::detail::monotonic_ns() > deadline) {
      std::fprintf(stderr, "  %s: publisher never slept\n", label);
      return false;
    }
    std::this_thread::sleep_for(std::chrono::microseconds(100));
  }
  return true;
}

// Publisher child: publishes one byte, waiting up to timeout_ms for room in a
// full kBlock group queue. Writes 1 when the message was queued, 0 when it
// gave up, then 'd', and exits.
Child wide_publish_blocking(const shm_pubsub::Options& o, char payload, int timeout_ms) {
  int fds[2];
  require_exit(socketpair(AF_UNIX, SOCK_STREAM, 0, fds) == 0);
  const pid_t pid = fork();
  require_exit(pid >= 0);
  if (pid == 0) {
    prctl(PR_SET_PDEATHSIG, SIGKILL);
    close(fds[0]);
    close_inherited_fds(fds[1]);
    unsigned char queued = 0;
    {
      Wide t(o);
      Wide::Publisher p(t);
      Wide::WriteLoan loan;
      if (p.loan(1, loan) == Status::kOk) {
        loan.data()[0] = payload;
        const shm_pubsub::PublishResult r =
            p.publish(std::move(loan), std::chrono::milliseconds(timeout_ms));
        queued = r.status == Status::kOk ? 1 : 0;
      }
    }
    if (write(fds[1], &queued, 1) != 1) _exit(2);
    const char done = 'd';
    if (write(fds[1], &done, 1) != 1) _exit(3);
    _exit(0);
  }
  close(fds[1]);
  Child c;
  c.pid = pid;
  c.fd = fds[0];
  return c;
}

// Reads the result byte and 'd' from a publisher child, waiting for it to exit.
bool finish_publisher(Child& c, unsigned char& queued) {
  if (read(c.fd, &queued, 1) != 1) return false;
  char done = 0;
  const bool finished = read(c.fd, &done, 1) == 1 && done == 'd';
  close_child(c);
  int code = 0;
  const bool exited =
      waitpid(c.pid, &code, 0) == c.pid && WIFEXITED(code) && WEXITSTATUS(code) == 0;
  c.pid = -1;
  return finished && exited;
}

// Frees the cell at the head of `q` without waking anyone: the cell is
// claimed and released directly, as a consumer does, but no subscriber call
// runs, so no space waiter is woken. The claimed message is dropped; its
// block keeps a stale queue reference for the next repair to recount.
void free_head_cell_without_waking(shm_pubsub::detail::MpmcQueue<Wide::kQueueCapacity>& q) {
  uint64_t pos = 0;
  uint32_t value = 0;
  require_exit(q.try_claim(pos, value));
  q.release(pos);
}

// recover() must find nothing left to repair, the free list must be
// consistent and every block must be back in it.
template <class TopicType>
bool all_blocks_free(TopicType& topic, const char* label) {
  shm_pubsub::RecoveryReport report;
  const Status status = topic.recover(&report);
  const bool ok = status == Status::kOk && report.inconsistencies == 0 &&
                  topic.snapshot().free_list_consistent &&
                  free_blocks(topic) == TopicType::kBlockCount;
  if (!ok) {
    std::fprintf(stderr, "  %s: recover=%s inconsistencies=%u free=%u/%u consistent=%d\n", label,
                 shm_pubsub::to_string(status), report.inconsistencies, free_blocks(topic),
                 TopicType::kBlockCount, topic.snapshot().free_list_consistent ? 1 : 0);
  }
  return ok;
}

// S2: a Committed row naming a hole with a mismatched ticket group is
// persistent damage. resolve_queues() must not tombstone the hole, the
// damage must reach collect_garbage()'s full repair and recover(), and the
// repair request raised by reclamation must stay for the next call.
bool damage_resolve_queues_corrupted() {
  ScopedName name("pending_damage_resolve");
  const shm_pubsub::Options o = options_for(name);
  Wide topic(o);
  Wide::Publisher pub(topic);
  const SubscriberOptions w1 = durable();
  Child h = wide_arm_holder(o, w1);
  wide_publish(pub, 'A');
  release_holder(h);
  require_exit(held_byte(h) == static_cast<unsigned char>('A'));
  WideRaw raw(o);
  auto& q = raw.region().groups[1].queue;
  bool ok = true;
  require_exit(q.dequeue_pos.load() == 1 && q.enqueue_pos.load() == 1);
  // A reserved, uncommitted cell at the head, and a Committed row naming it
  // with the wrong ticket group.
  const uint32_t hole_value = shm_pubsub::detail::make_cell(9, 1);
  q.cell(1).value.store(hole_value, std::memory_order_relaxed);
  q.cell(1).sequence.store(1, std::memory_order_relaxed);
  q.enqueue_pos.store(2, std::memory_order_release);
  const auto row = raw.region().pending[0];
  const uint64_t bad_state =
      shm_pubsub::detail::make_pending_state(1, shm_pubsub::detail::kPendingCommitted, 0, 1);
  const uint64_t bad_ticket = shm_pubsub::detail::make_pending_ticket(2, 1);
  const uint32_t row_cell = shm_pubsub::detail::make_cell(5, 1);
  row.state.store(bad_state, std::memory_order_release);
  row.ticket.store(bad_ticket, std::memory_order_release);
  row.cell.store(row_cell, std::memory_order_release);
  kill_child(h);

  shm_pubsub::RecoveryReport report;
  topic.collect_garbage(&report);
  ok &= expect_true(report.full_repair && report.full_repair_status == Status::kCorrupted &&
                        report.inconsistencies >= 1,
                    "damage_resolve/collect",
                    report.full_repair ? shm_pubsub::to_string(report.full_repair_status) : "no");
  ok &= expect_true(q.cell(1).sequence.load() == 1 && q.cell(1).value.load() == hole_value,
                    "damage_resolve/hole", "the hole was tombstoned");
  ok &= expect_true(row.state.load() == bad_state && row.ticket.load() == bad_ticket &&
                        row.cell.load() == row_cell,
                    "damage_resolve/row", "the row was modified");
  ok &= expect_true(raw.region().repair_pending.load() != 0, "damage_resolve/request",
                    "the damage request was cleared");

  report = shm_pubsub::RecoveryReport();
  const Status status = topic.recover(&report);
  ok &= expect_true(status == Status::kCorrupted && report.inconsistencies >= 1,
                    "damage_resolve/recover", shm_pubsub::to_string(status));
  ok &= expect_true(q.cell(1).sequence.load() == 1 && q.cell(1).value.load() == hole_value,
                    "damage_resolve/recover_hole", "the hole was tombstoned");
  ok &= expect_true(raw.region().repair_pending.load() != 0, "damage_resolve/recover_request",
                    "the damage request was cleared");
  return ok;
}

// S2/F7: repair() checks a Committed row's cell before judging it committed:
// an out-of-range block id is damage, returns kCorrupted before applying any
// fix, and leaves the hole and the row untouched.
bool damage_repair_before_commit() {
  ScopedName name("pending_damage_repair");
  const shm_pubsub::Options o = options_for(name);
  Wide topic(o);
  const SubscriberOptions w1 = durable();
  Wide::Subscriber sub(topic, w1);
  WideRaw raw(o);
  auto& q = raw.region().groups[1].queue;
  bool ok = true;
  require_exit(q.dequeue_pos.load() == 0 && q.enqueue_pos.load() == 0);
  const uint32_t hole_value = shm_pubsub::detail::make_cell(9, 1);
  q.cell(0).value.store(hole_value, std::memory_order_relaxed);
  q.cell(0).sequence.store(0, std::memory_order_relaxed);
  q.enqueue_pos.store(1, std::memory_order_release);
  const uint32_t bad_id = Wide::kBlockCount + Wide::kLargeBlockCount;
  const auto row = raw.region().pending[0];
  const uint64_t state =
      shm_pubsub::detail::make_pending_state(1, shm_pubsub::detail::kPendingCommitted, 0, 1);
  const uint64_t ticket = shm_pubsub::detail::make_pending_ticket(1, 0);
  const uint32_t row_cell = shm_pubsub::detail::make_cell(bad_id, 1);
  row.state.store(state, std::memory_order_release);
  row.ticket.store(ticket, std::memory_order_release);
  row.cell.store(row_cell, std::memory_order_release);

  shm_pubsub::RecoveryReport report;
  const Status status = topic.recover(&report);
  ok &= expect_true(status == Status::kCorrupted && report.inconsistencies >= 1,
                    "damage_repair/status", shm_pubsub::to_string(status));
  ok &= expect_true(q.cell(0).sequence.load() == 0 && q.cell(0).value.load() == hole_value,
                    "damage_repair/hole", "the hole was tombstoned");
  ok &= expect_true(
      row.state.load() == state && row.ticket.load() == ticket && row.cell.load() == row_cell,
      "damage_repair/row", "the row was modified");
  ok &= expect_true(raw.region().repair_pending.load() == 0, "damage_repair/request",
                    "an unapplied scan left a request");
  return ok;
}

// N-4: a Committed row whose ticket position is not below enqueue_pos is
// damage. Neither help_finish() nor has_flushable() may read the cell of such
// a position: with capacity 4, position 9 wraps onto cell 1, an unrelated
// cell, and the row would be retired as if its unit had been committed, so
// recover() would free the parked block and report nothing. The row must be
// left intact for repair() to report, through repeated calls.
bool damage_committed_row_beyond_enqueue_pos() {
  ParkedRoom s("pending_damage_beyond_enqueue");
  Raw& raw = s.raw;
  auto& q = raw.region().groups[1].queue;
  bool ok = true;
  // A was dequeued by the holder, B..E fill the queue and B was taken, so
  // three cells remain in use and the row still parks A.
  require_exit(q.dequeue_pos.load() == 2 && q.enqueue_pos.load() == 5);
  auto* parked = raw.find_row(1, shm_pubsub::detail::kPendingArmed);
  require_exit(parked != nullptr && shm_pubsub::detail::cell_block(parked->cell.load()) == s.a);
  const uint64_t armed = parked->state.load();
  const uint32_t row_cell = parked->cell.load();
  const uint64_t bad_state = shm_pubsub::detail::make_pending_state(
      shm_pubsub::detail::pending_gen(armed), shm_pubsub::detail::kPendingCommitted, 0, 1);
  const uint64_t bad_ticket = shm_pubsub::detail::make_pending_ticket(1, 9);
  parked->state.store(bad_state, std::memory_order_release);
  parked->ticket.store(bad_ticket, std::memory_order_release);
  // The cell position 9 wraps onto: a released cell, not a hole for 9.
  require_exit((9 & (Topic::kQueueCapacity - 1)) == 1);
  const uint64_t wrapped_seq = q.cell(1).sequence.load();
  const uint32_t wrapped_value = q.cell(1).value.load();
  require_exit((wrapped_seq & shm_pubsub::detail::kCellMarkSeqMask) != 9);
  const uint32_t free_before = free_blocks(s.topic);
  const uint32_t redelivered_before = s.topic.snapshot().group(1)->redelivered;
  const uint32_t discarded_before = s.topic.snapshot().group(1)->discarded;

  // has_flushable(): a collection must not retire the row either.
  s.topic.collect_garbage();
  ok &= expect_true(parked->state.load() == bad_state && parked->ticket.load() == bad_ticket &&
                        parked->cell.load() == row_cell,
                    "damage_beyond/collect_row", "collect_garbage() retired the row");
  ok &= refs_are(raw, s.a, 1, 0, 0, "damage_beyond/collect");

  for (int attempt = 0; attempt < 2; ++attempt) {
    shm_pubsub::RecoveryReport report;
    const Status status = s.topic.recover(&report);
    ok &= expect_true(status == Status::kCorrupted && report.inconsistencies == 1,
                      "damage_beyond/status", shm_pubsub::to_string(status));
    ok &= expect_true(parked->state.load() == bad_state && parked->ticket.load() == bad_ticket &&
                          parked->cell.load() == row_cell,
                      "damage_beyond/row", "the row was modified");
    ok &= expect_true(
        q.cell(1).sequence.load() == wrapped_seq && q.cell(1).value.load() == wrapped_value,
        "damage_beyond/cell", "the wrapped cell was modified");
    ok &= expect_true(q.dequeue_pos.load() == 2 && q.enqueue_pos.load() == 5,
                      "damage_beyond/positions", "the queue positions moved");
    ok &= refs_are(raw, s.a, 1, 0, 0, "damage_beyond/refs");
    ok &= expect_true(free_blocks(s.topic) == free_before, "damage_beyond/free",
                      "the parked block was freed");
    ok &= expect_true(s.topic.snapshot().group(1)->redelivered == redelivered_before &&
                          s.topic.snapshot().group(1)->discarded == discarded_before,
                      "damage_beyond/counters", "the row was counted as retired");
    ok &= expect_true(raw.region().repair_pending.load() == 0, "damage_beyond/request",
                      "an unapplied scan left a request");
  }
  return ok;
}

// Row 2: a Committed row whose cell names no block is damage even when its
// ticket is valid and the queue cell at `pos` is no longer a hole. Neither
// help_finish() nor has_flushable() may retire such a row: the parked block's
// unit would lose its last trace, so recover() would free the block and report
// nothing. The row must be left intact for repair() to report, through
// repeated calls. `pos_seq` is the sequence the cell at `pos` must carry.
bool damaged_block_row_stays(const char* tag, uint32_t bad_cell, uint64_t pos, uint64_t pos_seq) {
  ParkedRoom s(tag);
  Raw& raw = s.raw;
  auto& q = raw.region().groups[1].queue;
  bool ok = true;
  // A was dequeued at position 0 and B at position 1; C..E are still queued at
  // positions 2..4 and the row still parks A.
  require_exit(q.dequeue_pos.load() == 2 && q.enqueue_pos.load() == 5);
  require_exit(pos < q.enqueue_pos.load() && q.cell(pos).sequence.load() == pos_seq);
  auto* parked = raw.find_row(1, shm_pubsub::detail::kPendingArmed);
  require_exit(parked != nullptr && shm_pubsub::detail::cell_block(parked->cell.load()) == s.a);
  require_exit(refs_are(raw, s.a, 1, 0, 0, tag));
  const uint64_t armed = parked->state.load();
  const uint64_t bad_state = shm_pubsub::detail::make_pending_state(
      shm_pubsub::detail::pending_gen(armed), shm_pubsub::detail::kPendingCommitted, 0, 1);
  const uint64_t ticket = shm_pubsub::detail::make_pending_ticket(1, pos);
  parked->cell.store(bad_cell, std::memory_order_release);
  parked->ticket.store(ticket, std::memory_order_release);
  parked->state.store(bad_state, std::memory_order_release);
  const uint32_t pos_value = q.cell(pos).value.load();
  const uint32_t free_before = free_blocks(s.topic);
  const uint32_t redelivered_before = s.topic.snapshot().group(1)->redelivered;
  const uint32_t discarded_before = s.topic.snapshot().group(1)->discarded;

  auto unchanged = [&](const char* step) {
    const std::string where = std::string(tag) + "/" + step;
    bool same = expect_true(parked->state.load() == bad_state && parked->ticket.load() == ticket &&
                                parked->cell.load() == bad_cell,
                            where.c_str(), "the row was modified");
    same &= refs_are(raw, s.a, 1, 0, 0, where.c_str());
    same &= expect_true(free_blocks(s.topic) == free_before, where.c_str(), "a block was freed");
    same &= expect_true(q.dequeue_pos.load() == 2 && q.enqueue_pos.load() == 5, where.c_str(),
                        "the queue positions moved");
    same &=
        expect_true(q.cell(pos).sequence.load() == pos_seq && q.cell(pos).value.load() == pos_value,
                    where.c_str(), "the queue cell was modified");
    same &= expect_true(s.topic.snapshot().group(1)->redelivered == redelivered_before &&
                            s.topic.snapshot().group(1)->discarded == discarded_before,
                        where.c_str(), "the row was counted as retired");
    same &= expect_true(s.requests() == 0, where.c_str(), "a repair request was left");
    return same;
  };

  // has_flushable(): a collection must not retire the row either.
  s.topic.collect_garbage();
  ok &= unchanged("collect");
  for (int attempt = 0; attempt < 2; ++attempt) {
    shm_pubsub::RecoveryReport report;
    const Status status = s.topic.recover(&report);
    ok &= expect_true(status == Status::kCorrupted && report.inconsistencies >= 1, tag,
                      shm_pubsub::to_string(status));
    ok &= unchanged(attempt == 0 ? "recover1" : "recover2");
  }
  return ok;
}

// An id past every block, with an attempt count that is itself valid.
uint32_t out_of_range_cell() {
  return shm_pubsub::detail::make_cell(Topic::kBlockCount + Topic::kLargeBlockCount + 5, 0);
}

// The cell at the head, position 2, is committed and not yet consumed.
bool damage_committed_row_invalid_block_committed() {
  const uint64_t pos = 2;
  bool ok = damaged_block_row_stays("pending_damage_committed_none", shm_pubsub::detail::kNoEntry,
                                    pos, pos + 1);
  ok &=
      damaged_block_row_stays("pending_damage_committed_range", out_of_range_cell(), pos, pos + 1);
  return ok;
}

// The cell at position 1 was consumed and released. Position 0 cannot be used:
// parking A takes a full queue, so position 4 has already reused its cell.
bool damage_committed_row_invalid_block_consumed() {
  const uint64_t pos = 1;
  bool ok = damaged_block_row_stays("pending_damage_consumed_none", shm_pubsub::detail::kNoEntry,
                                    pos, pos + Topic::kQueueCapacity);
  ok &= damaged_block_row_stays("pending_damage_consumed_range", out_of_range_cell(), pos,
                                pos + Topic::kQueueCapacity);
  return ok;
}

// ---- PR-0.6 Part A (S4): damaged Armed/Flushing rows ----------------------

// The pending table as three parallel arrays, so a test can address one row's
// words directly (region_->pending[k] only hands out a view by value).
template <class Config>
struct RawRow {
  using Region = shm_pubsub::detail::Region<Config>;
  explicit RawRow(Region& region)
      : state(region.pending.state), ticket(region.pending.ticket), cell(region.pending.cell) {}
  uint32_t rows() const {
    return Config::kMaxSubscribers * shm_pubsub::detail::loan_entries<Config>();
  }
  uint32_t index_of(uint32_t group, uint32_t phase) const {
    for (uint32_t k = 0; k < rows(); ++k) {
      const uint64_t s = state[k].load(std::memory_order_acquire);
      if (shm_pubsub::detail::pending_group(s) == group &&
          shm_pubsub::detail::pending_phase(s) == phase) {
        return k;
      }
    }
    return rows();
  }
  std::atomic<uint64_t>* state;
  std::atomic<uint64_t>* ticket;
  std::atomic<uint32_t>* cell;
};

// A parked row in `phase` whose cell names no block. `bad_cell` is kNoEntry or
// a cell with an out-of-range block id. The row must survive every driver
// untouched: a subscriber's take(), collect_garbage() (has_flushable()), a
// non-durable group's discard_pending() and recover(), which must report
// kCorrupted with the row still in place.
bool damaged_parked_row_stays(const char* tag, uint32_t phase, uint32_t bad_cell,
                              bool non_durable) {
  ParkedRoom s(tag);
  Raw& raw = s.raw;
  auto& q = raw.region().groups[1].queue;
  bool ok = true;
  // A was dequeued at position 0; B was taken by the consumer; C..E are queued.
  require_exit(q.dequeue_pos.load() == 2 && q.enqueue_pos.load() == 5);
  RawRow<PendingConfig> table(raw.region());
  const uint32_t k = table.index_of(1, shm_pubsub::detail::kPendingArmed);
  require_exit(k < table.rows() && shm_pubsub::detail::cell_block(table.cell[k].load()) == s.a);
  require_exit(refs_are(raw, s.a, 1, 0, 0, tag));
  const uint64_t armed = table.state[k].load(std::memory_order_acquire);
  const uint64_t bad_state =
      shm_pubsub::detail::make_pending_state(shm_pubsub::detail::pending_gen(armed), phase, 0, 1);
  table.cell[k].store(bad_cell, std::memory_order_release);
  table.state[k].store(bad_state, std::memory_order_release);
  if (non_durable) {
    raw.region().groups[1].policy.fetch_and(~(1u << 4));
    require_exit(!s.topic.snapshot().group(1)->durable);
  }
  // take(): a durable member flushes first and must skip the damaged row.
  if (!non_durable) {
    Topic::ReadLoan loan;
    for (int attempt = 0; attempt < 4; ++attempt) {
      const char c = take_one(*s.consumer, loan);
      if (c == 0) break;
      loan.reset();
    }
    require_exit(q.dequeue_pos.load() == 5 && q.enqueue_pos.load() == 5);
  }
  // Baselines are taken after the queue is drained: every step below must
  // leave these values alone.
  const uint32_t free_before = free_blocks(s.topic);
  const uint64_t redelivered_before = s.topic.snapshot().group(1)->redelivered;
  const uint64_t discarded_before = s.topic.snapshot().group(1)->discarded;
  const uint64_t dequeue_before = q.dequeue_pos.load();
  const uint64_t enqueue_before = q.enqueue_pos.load();
  const uint64_t activity_before = raw.region().slots[s.consumer->slot()].activity.load();

  auto unchanged = [&](const char* step) {
    const std::string where = std::string(tag) + "/" + step;
    bool same = expect_true(table.state[k].load() == bad_state && table.cell[k].load() == bad_cell,
                            where.c_str(), "the row was modified");
    same &= refs_are(raw, s.a, 1, 0, 0, where.c_str());
    same &= expect_true(free_blocks(s.topic) == free_before, where.c_str(), "a block was freed");
    same &= expect_true(
        q.dequeue_pos.load() == dequeue_before && q.enqueue_pos.load() == enqueue_before,
        where.c_str(), "the queue positions moved");
    same &= expect_true(s.topic.snapshot().group(1)->redelivered == redelivered_before &&
                            s.topic.snapshot().group(1)->discarded == discarded_before,
                        where.c_str(), "the row was counted as retired");
    same &= expect_true(s.requests() == 0, where.c_str(), "a repair request was left");
    return same;
  };

  s.topic.collect_garbage();
  ok &= unchanged("collect");
  for (int attempt = 0; attempt < 2; ++attempt) {
    shm_pubsub::RecoveryReport report;
    const Status status = s.topic.recover(&report);
    ok &= expect_true(status == Status::kCorrupted && report.inconsistencies >= 1, tag,
                      shm_pubsub::to_string(status));
    ok &= unchanged(attempt == 0 ? "recover1" : "recover2");
  }
  // The empty poll that ended the take loop, and every poll since, must not
  // have opened the flush journal.
  ok &= expect_true(raw.region().slots[s.consumer->slot()].activity.load() == activity_before, tag,
                    "an empty take() wrote the activity word");
  return ok;
}

bool damage_armed_row_invalid_block() {
  bool ok = damaged_parked_row_stays("pending_damage_armed_none", shm_pubsub::detail::kPendingArmed,
                                     shm_pubsub::detail::kNoEntry, false);
  ok &= damaged_parked_row_stays("pending_damage_armed_range", shm_pubsub::detail::kPendingArmed,
                                 out_of_range_cell(), false);
  return ok;
}

bool damage_flushing_row_invalid_block() {
  bool ok =
      damaged_parked_row_stays("pending_damage_flushing_none", shm_pubsub::detail::kPendingFlushing,
                               shm_pubsub::detail::kNoEntry, false);
  ok &= damaged_parked_row_stays("pending_damage_flushing_range",
                                 shm_pubsub::detail::kPendingFlushing, out_of_range_cell(), false);
  return ok;
}

// A non-durable group's discard_pending() leaves a damaged Armed or Flushing
// row alone too (the same has_flushable() gate reaches it through
// collect_garbage(), and flush_all_pending() through recover()).
bool damage_nondurable_parked_row_stays() {
  bool ok = damaged_parked_row_stays("pending_damage_nd_armed", shm_pubsub::detail::kPendingArmed,
                                     shm_pubsub::detail::kNoEntry, true);
  ok &= damaged_parked_row_stays("pending_damage_nd_flushing", shm_pubsub::detail::kPendingFlushing,
                                 out_of_range_cell(), true);
  return ok;
}

// I-D3: a damaged row does not stop a healthy row behind it. The damaged row
// is parked first (row 0) and a second hold is parked after it (row 1); a
// take() must flush the healthy row, and recover() must report the damage
// without touching either row.
bool damage_row_does_not_block_healthy_row() {
  ScopedName name("pending_damage_healthy");
  const shm_pubsub::Options o = options_for(name);
  Topic topic(o);
  Topic::Publisher pub(topic);
  bool ok = true;
  // Two holders take A and B and die; C..F fill the queue. The reclamation
  // parks A first, then B: park_loan() takes the first empty row.
  Child first = arm_holder(o);
  Child second = arm_holder(o);
  // The holders take one message each, strictly in turn: they compete for
  // the same queue, so the first one's byte is read before B is published.
  publish(pub, 'A');
  release_holder(first);
  require_exit(held_byte(first) == static_cast<unsigned char>('A'));
  publish(pub, 'B');
  release_holder(second);
  require_exit(held_byte(second) == static_cast<unsigned char>('B'));
  const std::string backlog = fill_queue(pub);
  require_exit(backlog == std::string("BCDE"));
  require_exit(topic.snapshot().group(1)->queue_depth == Topic::kQueueCapacity);
  kill_child(first);
  kill_child(second);
  require_exit(topic.collect_garbage() >= 2);
  Raw raw(o);
  RawRow<PendingConfig> table(raw.region());
  const uint32_t k0 = table.index_of(1, shm_pubsub::detail::kPendingArmed);
  require_exit(k0 == 0);
  const uint32_t a = shm_pubsub::detail::cell_block(table.cell[0].load());
  const uint32_t b = shm_pubsub::detail::cell_block(table.cell[1].load());
  require_exit(a != b);
  const uint64_t armed = table.state[0].load(std::memory_order_acquire);
  const uint64_t bad_state = shm_pubsub::detail::make_pending_state(
      shm_pubsub::detail::pending_gen(armed), shm_pubsub::detail::kPendingArmed, 0, 1);
  const uint64_t armed_b = table.state[1].load(std::memory_order_acquire);
  require_exit(shm_pubsub::detail::pending_phase(armed_b) == shm_pubsub::detail::kPendingArmed);
  table.cell[0].store(shm_pubsub::detail::kNoEntry, std::memory_order_release);
  table.state[0].store(bad_state, std::memory_order_release);
  const auto damaged_untouched = [&](const char* step) {
    return expect_true(
        table.state[0].load() == bad_state && table.cell[0].load() == shm_pubsub::detail::kNoEntry,
        step, "the damaged row was modified");
  };

  // The first take() finds the queue full (B..E at positions 2..5): the
  // healthy row rolls back to Armed and B is taken, which frees one cell.
  Topic::Subscriber consumer(topic, durable());
  Topic::ReadLoan loan;
  require_exit(take_one(consumer, loan) == 'B');
  loan.reset();
  ok &= damaged_untouched("damage_healthy/take1");
  ok &= expect_true(
      shm_pubsub::detail::pending_phase(table.state[1].load()) == shm_pubsub::detail::kPendingArmed,
      "damage_healthy/rollback", "the healthy row did not roll back to Armed");
  ok &= expect_true(topic.snapshot().group(1)->redelivered == 0, "damage_healthy/redelivered1",
                    "a redelivery was counted");
  // The second take() skips the damaged row without stopping the scan and
  // flushes the healthy row behind it into the freed cell.
  require_exit(take_one(consumer, loan) == 'C');
  loan.reset();
  ok &= damaged_untouched("damage_healthy/take2");
  // flush_row() bumps the generation each time it takes the row over: once
  // for the attempt the full queue rolled back, once for the flush.
  const uint64_t after_b = table.state[1].load();
  ok &= expect_true(
      shm_pubsub::detail::pending_phase(after_b) == shm_pubsub::detail::kPendingEmpty &&
          shm_pubsub::detail::pending_gen(after_b) == shm_pubsub::detail::pending_gen(armed_b) + 2,
      "damage_healthy/healthy", "the healthy row was not flushed");
  ok &= expect_true(topic.snapshot().group(1)->redelivered == 1, "damage_healthy/redelivered2",
                    "the healthy row was not counted once");
  ok &= refs_are(raw, a, 1, 0, 0, "damage_healthy/damaged");
  ok &= refs_are(raw, b, 1, 0, 0, "damage_healthy/healthy");

  shm_pubsub::RecoveryReport report;
  const Status status = topic.recover(&report);
  ok &= expect_true(status == Status::kCorrupted && report.inconsistencies >= 1,
                    "damage_healthy/status", shm_pubsub::to_string(status));
  ok &= damaged_untouched("damage_healthy/recover");
  ok &= expect_true(raw.region().repair_pending.load() == 0, "damage_healthy/request",
                    "a repair request was left");
  // B and C were taken, then D and E, then the flushed hold: every message
  // arrived once.
  std::string got("BC");
  got += drain_all(consumer);
  ok &= expect_true(got == std::string("BCDEB"), "damage_healthy/drain", got.c_str());
  ok &= refs_are(raw, b, 0, 0, 1, "damage_healthy/after");
  return ok;
}

// An empty queue and a damaged row: repeated take() calls must write nothing
// to shared memory. A take() that opened its flush journal would bump the
// slot's activity counter and keep recover() from observing a quiescent
// snapshot.
bool damage_take_writes_nothing() {
  ScopedName name("pending_damage_quiet");
  const shm_pubsub::Options o = options_for(name);
  Topic topic(o);
  Topic::Publisher pub(topic);
  bool ok = true;
  // A is parked behind a full queue; the row is then damaged by hand and the
  // queue is drained, so the table holds one damaged row and nothing else.
  std::string expect;
  std::string backlog;
  park_a(o, topic, pub, expect, backlog);
  Raw raw(o);
  const uint32_t a = raw.parked_block();
  RawRow<PendingConfig> table(raw.region());
  const uint32_t k = table.index_of(1, shm_pubsub::detail::kPendingArmed);
  require_exit(k < table.rows());
  const uint64_t armed = table.state[k].load(std::memory_order_acquire);
  const uint64_t bad_state = shm_pubsub::detail::make_pending_state(
      shm_pubsub::detail::pending_gen(armed), shm_pubsub::detail::kPendingArmed, 0, 1);
  table.cell[k].store(shm_pubsub::detail::kNoEntry, std::memory_order_release);
  table.state[k].store(bad_state, std::memory_order_release);
  Topic::Subscriber consumer(topic, durable());
  const std::string got = drain_all(consumer);
  require_exit(got == std::string("BCDE"));
  require_exit(raw.region().groups[1].queue.dequeue_pos.load() == 5);
  require_exit(refs_are(raw, a, 1, 0, 0, "damage_quiet/parked"));

  const uint64_t activity_before = raw.region().slots[consumer.slot()].activity.load();
  const uint64_t state_before = table.state[k].load();
  const uint64_t ticket_before = table.ticket[k].load();
  const uint32_t cell_before = table.cell[k].load();
  const uint64_t enqueue_before = raw.region().groups[1].queue.enqueue_pos.load();
  const uint64_t dequeue_before = raw.region().groups[1].queue.dequeue_pos.load();
  const uint32_t free_before = free_blocks(topic);
  const uint64_t redelivered_before = topic.snapshot().group(1)->redelivered;
  for (int attempt = 0; attempt < 16; ++attempt) {
    Topic::ReadLoan loan;
    ok &= expect_true(consumer.take(loan) == Status::kWouldBlock, "damage_quiet/take",
                      "a message was returned");
  }
  ok &= expect_true(raw.region().slots[consumer.slot()].activity.load() == activity_before,
                    "damage_quiet/activity", "an empty take() wrote the activity word");
  ok &= expect_true(table.state[k].load() == state_before &&
                        table.ticket[k].load() == ticket_before &&
                        table.cell[k].load() == cell_before,
                    "damage_quiet/row", "the row was modified");
  ok &= expect_true(raw.region().groups[1].queue.enqueue_pos.load() == enqueue_before &&
                        raw.region().groups[1].queue.dequeue_pos.load() == dequeue_before,
                    "damage_quiet/positions", "the queue positions moved");
  ok &= expect_true(free_blocks(topic) == free_before &&
                        topic.snapshot().group(1)->redelivered == redelivered_before,
                    "damage_quiet/counters", "a block or a counter changed");
  // The damaged row holds the only trace of A's unit: repair() must not free
  // the block and must report the damage.
  shm_pubsub::RecoveryReport report;
  const Status status = topic.recover(&report);
  ok &= expect_true(status == Status::kCorrupted && report.inconsistencies >= 1,
                    "damage_quiet/status", shm_pubsub::to_string(status));
  ok &= expect_true(table.state[k].load() == state_before, "damage_quiet/recover_row",
                    "recover() modified the row");
  ok &= refs_are(raw, a, 1, 0, 0, "damage_quiet/refs");
  ok &= expect_true(free_blocks(topic) == free_before, "damage_quiet/free",
                    "the parked block was freed");
  ok &= expect_true(raw.region().repair_pending.load() == 0, "damage_quiet/request",
                    "a repair request was left");
  return ok;
}

// ---- PR-0.6 Part B (S5): non-durable discard keeps a damaged Committed row --

// A non-durable group with a Committed row whose ticket is valid and whose
// target cell is no longer a hole, but whose cell names no block. No public
// call produces such a row, so it is parked under a durable policy and then
// edited in place. discard_pending() must leave it for repair() to report.
struct NondurableDamaged {
  NondurableDamaged(const char* tag, uint32_t bad)
      : name(tag),
        o(options_for(name)),
        topic(o),
        pub(topic),
        raw(o),
        table(raw.region()),
        bad_cell(bad) {
    // A third member joins and waits: the group must keep a live member, so
    // it is not closed (and its backlog not drained) before the drivers run.
    keeper = arm_holder(o);
    // Two holders take A and B and die; B..E fill the queue. The reclamation
    // parks A in row 0 and B in row 1.
    Child first = arm_holder(o);
    Child second = arm_holder(o);
    // The holders take one message each, strictly in turn: they compete for
    // the same queue, so the first one's byte is read before B is published.
    publish(pub, 'A');
    release_holder(first);
    require_exit(held_byte(first) == static_cast<unsigned char>('A'));
    publish(pub, 'B');
    release_holder(second);
    require_exit(held_byte(second) == static_cast<unsigned char>('B'));
    require_exit(fill_queue(pub) == std::string("BCDE"));
    require_exit(topic.snapshot().group(1)->queue_depth == Topic::kQueueCapacity);
    kill_child(first);
    kill_child(second);
    require_exit(topic.collect_garbage() >= 2);
    k = table.index_of(1, shm_pubsub::detail::kPendingArmed);
    require_exit(k == 0);
    a = shm_pubsub::detail::cell_block(table.cell[0].load());
    b = shm_pubsub::detail::cell_block(table.cell[1].load());
    require_exit(a != b);
    auto& q = raw.region().groups[1].queue;
    // Position 2 holds B: committed, below enqueue_pos, not a hole.
    require_exit(q.dequeue_pos.load() == 2 && q.enqueue_pos.load() == 6);
    require_exit(q.cell(2).sequence.load() == 3);
    const uint64_t armed = table.state[0].load(std::memory_order_acquire);
    bad_state = shm_pubsub::detail::make_pending_state(shm_pubsub::detail::pending_gen(armed),
                                                       shm_pubsub::detail::kPendingCommitted, 0, 1);
    ticket = shm_pubsub::detail::make_pending_ticket(1, 2);
    table.cell[0].store(bad_cell, std::memory_order_release);
    table.ticket[0].store(ticket, std::memory_order_release);
    table.state[0].store(bad_state, std::memory_order_release);
    raw.region().groups[1].policy.fetch_and(~(1u << 4));
    require_exit(!topic.snapshot().group(1)->durable);
    require_exit(refs_are(raw, a, 1, 0, 0, tag));
    require_exit(refs_are(raw, b, 1, 0, 0, tag));
    free_before = free_blocks(topic);
    discarded_before = topic.snapshot().group(1)->discarded;
    redelivered_before = topic.snapshot().group(1)->redelivered;
  }
  ~NondurableDamaged() { kill_child(keeper); }

  // The damaged row, its block's references, the group's counters and the
  // repair request are exactly what they were before the driver ran. Only
  // the healthy companion's block (and, for the sealing driver, the drained
  // backlog) may have been freed.
  bool intact(const char* step, uint32_t freed) {
    bool same =
        expect_true(table.state[0].load() == bad_state && table.ticket[0].load() == ticket &&
                        table.cell[0].load() == bad_cell,
                    step, "the damaged row was modified");
    same &= refs_are(raw, a, 1, 0, 0, step);
    same &= expect_true(free_blocks(topic) == free_before + freed, step, "a block was freed");
    same &= expect_true(topic.snapshot().group(1)->redelivered == redelivered_before, step,
                        "the row was counted as redelivered");
    same &= expect_true(raw.region().repair_pending.load() == 0, step, "a repair request was left");
    return same;
  }
  // The healthy companion row was discarded exactly once; `others` more
  // discards are the drained backlog of a sealed group.
  bool companion_discarded_once(const char* step, uint64_t others) {
    bool same = expect_true(shm_pubsub::detail::pending_phase(table.state[1].load()) ==
                                shm_pubsub::detail::kPendingEmpty,
                            step, "the healthy companion row was not discarded");
    same &= refs_are(raw, b, 0, 0, 1, step);
    const uint64_t discarded = topic.snapshot().group(1)->discarded;
    same &= expect_true(discarded == discarded_before + 1 + others, step,
                        "the companion row was not counted exactly once");
    return same;
  }
  bool recover_reports(const char* step, uint32_t freed) {
    shm_pubsub::RecoveryReport report;
    const Status status = topic.recover(&report);
    bool same = expect_true(status == Status::kCorrupted && report.inconsistencies >= 1, step,
                            shm_pubsub::to_string(status));
    same &= intact(step, freed);
    return same;
  }

  ScopedName name;
  shm_pubsub::Options o;
  Topic topic;
  Topic::Publisher pub;
  Raw raw;
  RawRow<PendingConfig> table;
  uint32_t bad_cell;
  Child keeper;
  uint32_t k = 0;
  uint32_t a = 0;
  uint32_t b = 0;
  uint64_t bad_state = 0;
  uint64_t ticket = 0;
  uint32_t free_before = 0;
  uint64_t discarded_before = 0;
  uint64_t redelivered_before = 0;
};

// Path 1: recover() enters discard_pending() for a non-durable group through
// flush_all_pending() and must leave the row. Path 2: collect_garbage() only
// looks at the table because a healthy Armed companion row makes
// has_flushable() true; the companion is discarded once and the damaged row
// stays. Path 3: the last member dies and its reclamation closes the group
// through seal_non_durable(), which calls discard_pending(); the seal also
// drains the four queued messages.
bool nondurable_discard_keeps_damaged_row_path(const char* tag, uint32_t bad_cell, int path) {
  NondurableDamaged s(tag, bad_cell);
  const std::string base(tag);
  bool ok = true;
  if (path == 1) {
    ok &= s.recover_reports((base + "/path1_recover").c_str(), 1);
    ok &= s.companion_discarded_once((base + "/path1_recover_companion").c_str(), 0);
    ok &= s.recover_reports((base + "/path1_recover_again").c_str(), 1);
  } else if (path == 2) {
    shm_pubsub::RecoveryReport rep;
    s.topic.collect_garbage(&rep);
    ok &= expect_true(!rep.full_repair, (base + "/path2_collect").c_str(),
                      "collect_garbage() ran a full repair");
    ok &= s.intact((base + "/path2_collect").c_str(), 1);
    ok &= s.companion_discarded_once((base + "/path2_collect_companion").c_str(), 0);
    ok &= s.recover_reports((base + "/path2_recover").c_str(), 1);
  } else {
    kill_child(s.keeper);
    s.topic.collect_garbage();
    ok &= s.intact((base + "/path3_seal").c_str(), 5);
    ok &= s.companion_discarded_once((base + "/path3_seal_companion").c_str(), 4);
    ok &= s.recover_reports((base + "/path3_recover").c_str(), 5);
  }
  return ok;
}

bool nondurable_discard_keeps_damaged_row() {
  bool ok = true;
  const uint32_t bad[2] = {shm_pubsub::detail::kNoEntry, out_of_range_cell()};
  const char* tags[2] = {"pending_nd_damage_none", "pending_nd_damage_range"};
  for (int i = 0; i < 2; ++i) {
    for (int path = 1; path <= 3; ++path) {
      ok &= nondurable_discard_keeps_damaged_row_path(tags[i], bad[i], path);
    }
  }
  return ok;
}

// ---- PR-0.6 Part C: queued_then_full_wakes ---------------------------------

// A two-cell queue: both cells can be claimed at once, so a reader can sleep
// on an empty queue whose cells are all taken.
struct TwoCell : shm_pubsub::DefaultConfig {
  static constexpr uint32_t kBlockCount = 32;
  static constexpr uint32_t kQueueCapacity = 2;
  static constexpr uint32_t kMaxPublishers = 2;
  static constexpr uint32_t kMaxSubscribers = 4;
  static constexpr uint32_t kMaxGroups = 1;
  static constexpr uint32_t kMaxLoansPerPublisher = 1;
  static constexpr uint32_t kMaxLoansPerSubscriber = 1;
};

using Two = shm_pubsub::Topic<TwoCell>;
using TwoRaw = RawT<TwoCell>;

void publish(Two::Publisher& pub, char c) {
  const shm_pubsub::PublishResult r = pub.publish_copy(&c, 1);
  require_exit(r.status == Status::kOk && r.delivered >= 1);
}

// Kills every child still alive when a test returns, however it returns.
struct ChildScope {
  ~ChildScope() {
    for (auto& child : children) kill_child(*child);
  }
  Child& add(Child c) {
    children.emplace_back(new Child(c));
    return *children.back();
  }
  std::vector<std::unique_ptr<Child>> children;
};

bool read_all(int fd, void* out, size_t n) {
  char* p = static_cast<char*>(out);
  while (n) {
    const ssize_t got = read(fd, p, n);
    if (got <= 0) return false;
    p += got;
    n -= static_cast<size_t>(got);
  }
  return true;
}

// Joins, writes 'j', waits for 'g', takes one message, writes its byte and
// pauses.
template <class TopicType>
Child arm_holder_t(const shm_pubsub::Options& o, const SubscriberOptions& w) {
  int fds[2];
  require_exit(socketpair(AF_UNIX, SOCK_STREAM, 0, fds) == 0);
  const pid_t pid = fork();
  require_exit(pid >= 0);
  if (pid == 0) {
    prctl(PR_SET_PDEATHSIG, SIGKILL);
    close(fds[0]);
    close_inherited_fds(fds[1]);
    TopicType t(o);
    typename TopicType::Subscriber s(t, w);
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

// Joins a durable group, says it is ready, waits for 'g', then takes one
// message and stops inside take() at `point`. After SIGCONT it writes the
// payload byte (0 when none was taken), then waits for 'r': it releases the
// loan, writes 'd' and exits. The process stays alive between the two, so its
// slot is not reclaimed: a graceful reclamation wakes sleeping readers, which
// would hide whether the flush woke them.
template <class TopicType>
Child stop_in_take_and_hold(const shm_pubsub::Options& o, const char* point) {
  int fds[2];
  require_exit(socketpair(AF_UNIX, SOCK_STREAM, 0, fds) == 0);
  const pid_t pid = fork();
  require_exit(pid >= 0);
  if (pid == 0) {
    prctl(PR_SET_PDEATHSIG, SIGKILL);
    close(fds[0]);
    close_inherited_fds(fds[1]);
    unsigned char taken = 0;
    {
      TopicType t(o);
      typename TopicType::Subscriber s(t, durable());
      const char ready = 'r';
      if (write(fds[1], &ready, 1) != 1) _exit(2);
      char go = 0;
      if (read(fds[1], &go, 1) != 1) _exit(3);
      g_stop_at = point;
      shm_pubsub::detail::fault_hook() = stop_at;
      typename TopicType::ReadLoan loan;
      if (s.take(loan) == Status::kOk && loan.size() == 1) {
        taken = static_cast<unsigned char>(loan.data()[0]);
      }
      shm_pubsub::detail::fault_hook() = nullptr;
      if (write(fds[1], &taken, 1) != 1) _exit(4);
      char release = 0;
      if (read(fds[1], &release, 1) != 1) _exit(5);
      loan.reset();
    }
    const char done = 'd';
    if (write(fds[1], &done, 1) != 1) _exit(6);
    _exit(0);
  }
  close(fds[1]);
  Child c;
  c.pid = pid;
  c.fd = fds[0];
  char ready = 0;
  require_exit(read(c.fd, &ready, 1) == 1 && ready == 'r');
  return c;
}

// Resumes a stopped take(); the child stays alive holding its message.
bool resume_take_holder(Child& c, unsigned char& taken) {
  if (kill(c.pid, SIGCONT) != 0) return false;
  return read(c.fd, &taken, 1) == 1;
}

// The holder releases its loan and exits.
bool finish_take_holder(Child& c) {
  const char release = 'r';
  if (write(c.fd, &release, 1) != 1) return false;
  char done = 0;
  const bool finished = read(c.fd, &done, 1) == 1 && done == 'd';
  close_child(c);
  int code = 0;
  const bool exited =
      waitpid(c.pid, &code, 0) == c.pid && WIFEXITED(code) && WEXITSTATUS(code) == 0;
  c.pid = -1;
  return finished && exited;
}

// Joins a durable group, says it is ready, waits for 'g', then takes one
// message and stops inside take() at `point`. After SIGCONT it writes the
// payload byte (0 when none was taken) and 'd', then exits.
template <class TopicType>
Child stop_in_take_on_signal(const shm_pubsub::Options& o, const char* point) {
  int fds[2];
  require_exit(socketpair(AF_UNIX, SOCK_STREAM, 0, fds) == 0);
  const pid_t pid = fork();
  require_exit(pid >= 0);
  if (pid == 0) {
    prctl(PR_SET_PDEATHSIG, SIGKILL);
    close(fds[0]);
    close_inherited_fds(fds[1]);
    unsigned char taken = 0;
    {
      TopicType t(o);
      typename TopicType::Subscriber s(t, durable());
      const char ready = 'r';
      if (write(fds[1], &ready, 1) != 1) _exit(2);
      char go = 0;
      if (read(fds[1], &go, 1) != 1) _exit(3);
      g_stop_at = point;
      shm_pubsub::detail::fault_hook() = stop_at;
      typename TopicType::ReadLoan loan;
      if (s.take(loan) == Status::kOk && loan.size() == 1) {
        taken = static_cast<unsigned char>(loan.data()[0]);
      }
      shm_pubsub::detail::fault_hook() = nullptr;
    }
    if (write(fds[1], &taken, 1) != 1) _exit(4);
    const char done = 'd';
    if (write(fds[1], &done, 1) != 1) _exit(5);
    _exit(0);
  }
  close(fds[1]);
  Child c;
  c.pid = pid;
  c.fd = fds[0];
  char ready = 0;
  require_exit(read(c.fd, &ready, 1) == 1 && ready == 'r');
  return c;
}

// A durable member that waits up to timeout_ms for one byte and writes it (0
// on timeout). On each of three further 'g' bytes it drains what take()
// returns and writes a 4-byte count followed by the bytes; every take() also
// flushes parked rows. Then it writes 'd' and exits.
template <class TopicType>
Child queued_reader(const shm_pubsub::Options& o, int timeout_ms) {
  int fds[2];
  require_exit(socketpair(AF_UNIX, SOCK_STREAM, 0, fds) == 0);
  const pid_t pid = fork();
  require_exit(pid >= 0);
  if (pid == 0) {
    prctl(PR_SET_PDEATHSIG, SIGKILL);
    close(fds[0]);
    close_inherited_fds(fds[1]);
    {
      TopicType t(o);
      typename TopicType::Subscriber s(t, durable());
      const char ready = 'r';
      if (write(fds[1], &ready, 1) != 1) _exit(2);
      char go = 0;
      if (read(fds[1], &go, 1) != 1) _exit(3);
      char buf[1] = {0};
      const shm_pubsub::ReceiveResult r =
          s.wait_receive(buf, 1, std::chrono::milliseconds(timeout_ms));
      const char got = (r.status == Status::kOk && r.size == 1) ? buf[0] : 0;
      if (write(fds[1], &got, 1) != 1) _exit(4);
      for (int round = 0; round < 3; ++round) {
        if (read(fds[1], &go, 1) != 1) _exit(5);
        std::string drained;
        s.drain([&](const typename TopicType::ReadLoan& loan) { drained.push_back(*loan.data()); });
        const uint32_t n = static_cast<uint32_t>(drained.size());
        if (write(fds[1], &n, sizeof n) != static_cast<ssize_t>(sizeof n)) _exit(6);
        if (n && write(fds[1], drained.data(), n) != static_cast<ssize_t>(n)) _exit(7);
      }
      const char done = 'd';
      if (write(fds[1], &done, 1) != 1) _exit(8);
    }
    _exit(0);
  }
  close(fds[1]);
  Child c;
  c.pid = pid;
  c.fd = fds[0];
  char ready = 0;
  require_exit(read(c.fd, &ready, 1) == 1 && ready == 'r');
  return c;
}

// Asks the reader for one drain.
bool drain_queued_reader(Child& c, std::string& got) {
  const char go = 'g';
  if (write(c.fd, &go, 1) != 1) return false;
  uint32_t n = 0;
  if (!read_all(c.fd, &n, sizeof n)) return false;
  got.assign(n, '\0');
  return n == 0 || read_all(c.fd, &got[0], n);
}

// Waits for the reader to exit.
bool finish_queued_reader(Child& c) {
  char done = 0;
  const bool finished = read(c.fd, &done, 1) == 1 && done == 'd';
  close_child(c);
  int code = 0;
  const bool exited =
      waitpid(c.pid, &code, 0) == c.pid && WIFEXITED(code) && WEXITSTATUS(code) == 0;
  c.pid = -1;
  return finished && exited;
}

// A reader sleeps on a queue that is empty only because both cells are
// claimed. A flush then queues A and finds the queue full for B; the reader
// must be woken for A, and B must stay parked.
//
// Slot order: collect_locked() reclaims in slot order and park_loan() takes
// the first empty row, so the holder with the lower slot parks first. The
// test creates D1 before D2 and checks both the slots and the rows.
//
// Premise of the take-driven variant: releasing a cell does not wake group
// readers. take()'s release path only wakes publishers waiting for room; only
// a slot reclamation and a flush wake readers. If a reader wake is ever added
// to the release path, this variant has to be redesigned.
bool queued_then_full_wakes_variant(const char* tag, bool take_driven) {
  ScopedName name(tag);
  const shm_pubsub::Options o = options_for(name);
  Two topic(o);
  Two::Publisher pub(topic);
  TwoRaw raw(o);
  auto& q = raw.region().groups[1].queue;
  RawRow<TwoCell> table(raw.region());
  bool ok = true;
  ChildScope scope;

  // A and B are held by D1 and D2; C and D fill the two cells.
  Child& d1 = scope.add(arm_holder_t<Two>(o, durable()));
  Child& d2 = scope.add(arm_holder_t<Two>(o, durable()));
  publish(pub, 'A');
  release_holder(d1);
  require_exit(held_byte(d1) == static_cast<unsigned char>('A'));
  publish(pub, 'B');
  release_holder(d2);
  require_exit(held_byte(d2) == static_cast<unsigned char>('B'));
  publish(pub, 'C');
  publish(pub, 'D');
  require_exit(q.dequeue_pos.load() == 2 && q.enqueue_pos.load() == 4);
  const uint32_t slot_d1 = raw.slot_of_pid(d1.pid);
  const uint32_t slot_d2 = raw.slot_of_pid(d2.pid);
  ok &= expect_true(slot_d1 >= Two::kMaxPublishers && slot_d1 < slot_d2, tag,
                    "D1's slot is not below D2's");

  // Both holders die; the full queue parks A and then B, in that order.
  kill_child(d1);
  kill_child(d2);
  require_exit(topic.collect_garbage() >= 2);
  require_exit(table.index_of(1, shm_pubsub::detail::kPendingArmed) == 0 &&
               shm_pubsub::detail::pending_phase(table.state[1].load()) ==
                   shm_pubsub::detail::kPendingArmed);
  const uint32_t a = shm_pubsub::detail::cell_block(table.cell[0].load());
  const uint32_t b = shm_pubsub::detail::cell_block(table.cell[1].load());
  ok &= expect_true(a != b && raw.payload(a) == 'A' && raw.payload(b) == 'B', tag,
                    "the rows are not in slot order");
  ok &= refs_are(raw, a, 1, 0, 0, tag);
  ok &= refs_are(raw, b, 1, 0, 0, tag);
  const uint64_t armed_b = table.state[1].load();
  const uint32_t cell_b = table.cell[1].load();

  // T1 and T2 claim C and D and stop before releasing the cells: the queue
  // is empty and both cells are taken.
  const char go = 'g';
  Child& t1 = scope.add(stop_in_take_and_hold<Two>(o, "take.after_claim"));
  require_exit(write(t1.fd, &go, 1) == 1);
  require_exit(wait_stopped(t1));
  Child& t2 = scope.add(stop_in_take_and_hold<Two>(o, "take.after_claim"));
  require_exit(write(t2.fd, &go, 1) == 1);
  require_exit(wait_stopped(t2));
  require_exit(q.dequeue_pos.load() == 4 && q.enqueue_pos.load() == 4);
  ok &= expect_true(q.cell(2).sequence.load() == 3 && q.cell(3).sequence.load() == 4, tag,
                    "T1 and T2 do not hold the two cells");

  Child* flusher = nullptr;
  if (take_driven) {
    flusher = &scope.add(stop_in_take_on_signal<Two>(o, "pending.after_flush_wake"));
  }

  // The reader's own flush finds the queue full and it goes to sleep.
  Child& reader = scope.add(queued_reader<Two>(o, 5000));
  require_exit(write(reader.fd, &go, 1) == 1);
  ok &= wait_for_waiter(raw, 1, tag);
  let_waiter_sleep();
  const uint64_t gen_before = q.wake.generation.load();
  ok &= expect_true(shm_pubsub::detail::pending_phase(table.state[0].load()) ==
                            shm_pubsub::detail::kPendingArmed &&
                        shm_pubsub::detail::pending_phase(table.state[1].load()) ==
                            shm_pubsub::detail::kPendingArmed,
                    tag, "the reader's own flush changed a row");

  // T1 releases C's cell and stays alive. That must not wake the reader.
  unsigned char taken = 0;
  ok &= resume_take_holder(t1, taken) &&
        expect_true(taken == static_cast<unsigned char>('C'), tag, "T1 did not take C");
  require_exit(q.cell(2).sequence.load() == 4);
  ok &=
      expect_true(q.wake.generation.load() == gen_before, tag, "releasing a cell woke the reader");

  // The flush: A goes into the freed cell, B finds the other one taken.
  const uint64_t start = shm_pubsub::detail::monotonic_ns();
  if (take_driven) {
    require_exit(write(flusher->fd, &go, 1) == 1);
    require_exit(wait_stopped(*flusher));
  } else {
    shm_pubsub::RecoveryReport rep;
    topic.collect_garbage(&rep);
    ok &= expect_true(!rep.full_repair, tag, "collect_garbage() ran a full repair");
  }
  unsigned char got = 0;
  const bool read_ok = read(reader.fd, &got, 1) == 1;
  const uint64_t elapsed = shm_pubsub::detail::monotonic_ns() - start;
  ok &= expect_true(read_ok && got == static_cast<unsigned char>('A') && elapsed < 1500000000ULL,
                    tag, got == 'A' ? "slow wake" : "timeout");
  ok &= expect_true(q.wake.generation.load() > gen_before, tag, "the reader was not woken");

  // B is still parked with its one unit, and A was delivered exactly once.
  ok &= expect_true(
      shm_pubsub::detail::pending_phase(table.state[0].load()) == shm_pubsub::detail::kPendingEmpty,
      tag, "A's row was not retired");
  // The rollback to Armed bumps the generation, so only the phase and the
  // cell are compared: B is still parked where it was.
  const uint64_t after_b = table.state[1].load();
  ok &= expect_true(
      shm_pubsub::detail::pending_phase(after_b) == shm_pubsub::detail::kPendingArmed &&
          shm_pubsub::detail::pending_group(after_b) == 1 &&
          shm_pubsub::detail::pending_gen(after_b) >= shm_pubsub::detail::pending_gen(armed_b) &&
          table.cell[1].load() == cell_b,
      tag, "B's row changed");
  ok &= refs_are(raw, a, 0, 0, 1, tag);
  ok &= refs_are(raw, b, 1, 0, 0, tag);
  ok &= expect_true(topic.snapshot().group(1)->redelivered == 1, tag, "A was not counted once");
  std::string drained;
  ok &= drain_queued_reader(reader, drained) &&
        expect_true(drained.empty(), tag, "A was delivered more than once");

  if (take_driven) {
    unsigned char flushed = 0;
    ok &= resume_child(*flusher, flushed) &&
          expect_true(flushed == 0, tag, "the flusher took a message");
  }

  // T2 releases D's cell; B can be flushed now. Then E is published.
  ok &= resume_take_holder(t2, taken) &&
        expect_true(taken == static_cast<unsigned char>('D'), tag, "T2 did not take D");
  require_exit(q.cell(3).sequence.load() == 5);
  ok &= drain_queued_reader(reader, drained) &&
        expect_true(drained == std::string("B"), tag, drained.c_str());
  publish(pub, 'E');
  ok &= drain_queued_reader(reader, drained) &&
        expect_true(drained == std::string("E"), tag, drained.c_str());
  ok &= finish_take_holder(t1) && finish_take_holder(t2);
  ok &= finish_queued_reader(reader);

  for (uint32_t id = 0; id < Two::kBlockCount; ++id) ok &= refs_are(raw, id, 0, 0, 1, tag);
  shm_pubsub::RecoveryReport report;
  const Status status = topic.recover(&report);
  ok &= expect_true(status == Status::kOk && report.inconsistencies == 0 &&
                        topic.snapshot().free_list_consistent &&
                        free_blocks(topic) == Two::kBlockCount,
                    tag, shm_pubsub::to_string(status));
  return ok;
}

// The collect-driven variant: collect_garbage()'s flush_for_collect() runs
// the flush. It satisfies the acceptance criterion end to end; collect's own
// compensating wake (collect_locked()) also fires, so it does not isolate the
// flush's wake.
bool queued_then_full_wakes() {
  return queued_then_full_wakes_variant("pending_queued_full_collect", false);
}

// The take-driven variant: a member's take() runs the flush and stops right
// after flush_pending()'s wake, so no other wake can cover for it.
bool queued_then_full_wakes_take() {
  return queued_then_full_wakes_variant("pending_queued_full_take", true);
}

// ---- PR-0.6 Part D: reclaim_pin_timeout_wakes ------------------------------

// A hook that kills the process at `g_stop_at` instead of stopping it.
void die_at(const char* name) {
  if (g_stop_at != nullptr && std::strcmp(name, g_stop_at) == 0) {
    g_stop_at = nullptr;
    kill(getpid(), SIGKILL);
  }
}

// A process without an endpoint whose collect_garbage() is killed at `point`.
bool die_in_collect(const shm_pubsub::Options& o, const char* point) {
  const pid_t pid = fork();
  require_exit(pid >= 0);
  if (pid == 0) {
    prctl(PR_SET_PDEATHSIG, SIGKILL);
    close_inherited_fds(-1);
    Wide t(o);
    g_stop_at = point;
    shm_pubsub::detail::fault_hook() = die_at;
    t.collect_garbage();
    _exit(3);
  }
  int code = 0;
  return waitpid(pid, &code, 0) == pid && WIFSIGNALED(code) && WTERMSIG(code) == SIGKILL;
}

// A publisher that takes its loan, says it is ready, waits for 'g', then
// publishes and stops at `point`. After SIGCONT it finishes the publish,
// writes 'd' and exits.
Child wide_publish_on_signal(const shm_pubsub::Options& o, char payload, const char* point) {
  int fds[2];
  require_exit(socketpair(AF_UNIX, SOCK_STREAM, 0, fds) == 0);
  const pid_t pid = fork();
  require_exit(pid >= 0);
  if (pid == 0) {
    prctl(PR_SET_PDEATHSIG, SIGKILL);
    close(fds[0]);
    close_inherited_fds(fds[1]);
    {
      Wide t(o);
      Wide::Publisher p(t);
      Wide::WriteLoan loan;
      if (p.loan(1, loan) != Status::kOk) _exit(2);
      loan.data()[0] = payload;
      const char ready = 'r';
      if (write(fds[1], &ready, 1) != 1) _exit(3);
      char go = 0;
      if (read(fds[1], &go, 1) != 1) _exit(4);
      g_stop_at = point;
      shm_pubsub::detail::fault_hook() = stop_at;
      p.publish(std::move(loan));
      shm_pubsub::detail::fault_hook() = nullptr;
    }
    const char done = 'd';
    if (write(fds[1], &done, 1) != 1) _exit(5);
    _exit(0);
  }
  close(fds[1]);
  Child c;
  c.pid = pid;
  c.fd = fds[0];
  char ready = 0;
  require_exit(read(c.fd, &ready, 1) == 1 && ready == 'r');
  return c;
}

bool finish_stopped_publisher(Child& c) {
  if (kill(c.pid, SIGCONT) != 0) return false;
  char done = 0;
  const bool finished = read(c.fd, &done, 1) == 1 && done == 'd';
  close_child(c);
  int code = 0;
  const bool exited =
      waitpid(c.pid, &code, 0) == c.pid && WIFEXITED(code) && WEXITSTATUS(code) == 0;
  c.pid = -1;
  return finished && exited;
}

uint64_t slot_state(WideRaw& raw, uint32_t i) {
  return shm_pubsub::detail::lifecycle_state(
      raw.region().slots[i].lifecycle.load(std::memory_order_acquire));
}

// recover() must find nothing left to repair, with every counter at zero.
bool recover_finds_nothing(Wide& topic, const char* label) {
  shm_pubsub::RecoveryReport report;
  const Status status = topic.recover(&report);
  const bool ok = status == Status::kOk && report.inconsistencies == 0 &&
                  report.slots_reclaimed == 0 && report.orphans_freed == 0 &&
                  report.states_repaired == 0 && report.holes_filled == 0 &&
                  report.cells_released == 0 && report.pins_cleared == 0 &&
                  report.members_cleared == 0 && report.blocks_recounted == 0 &&
                  topic.snapshot().free_list_consistent && free_blocks(topic) == Wide::kBlockCount;
  if (!ok) {
    std::fprintf(stderr, "  %s: recover=%s inconsistencies=%u\n", label,
                 shm_pubsub::to_string(status), report.inconsistencies);
  }
  return ok;
}

// Every block is unreferenced and named by the free list exactly once.
bool wide_blocks_all_free(WideRaw& raw, Wide& topic, const char* label) {
  bool ok = true;
  for (uint32_t id = 0; id < Wide::kBlockCount; ++id) ok &= refs_are(raw, id, 0, 0, 1, label);
  ok &=
      expect_true(topic.snapshot().free_list_consistent && free_blocks(topic) == Wide::kBlockCount,
                  label, "the free list is not consistent");
  return ok;
}

// A reader sleeps on a hole a dead repairer filled without waking it, and the
// only event that can wake it is a reclamation that gives up: the dead
// private subscriber D is pinned by a live publisher P, so reclaim_slot(D)
// times out and returns with D still RECLAIMING.
//
// Common constraints: P's endpoint and loan exist before any slot dies,
// because acquire_slot() reclaims a dead slot it scans and would wake the
// reader early; D is created after the group messages are published, so they
// do not land in its private queue; P's first publish.after_ref is D's
// private delivery, before the group queue is touched, and after P resumes it
// also queues Y for the group, which the reader takes last.
bool reclaim_pin_timeout_wakes_variant(const char* tag, bool isolation) {
  ScopedName name(tag);
  const shm_pubsub::Options o = options_for(name);
  Wide topic(o);
  Wide::Publisher pub(topic);
  WideRaw raw(o);
  auto& q = raw.region().groups[1].queue;
  const SubscriberOptions private_sub;
  bool ok = true;
  ChildScope scope;

  Child& reader = scope.add(queued_reader<Wide>(o, 5000));
  Child& p = scope.add(wide_publish_on_signal(o, 'Y', "publish.after_ref"));
  const char go = 'g';

  if (!isolation) {
    // H dies with the head cell of the group queue reserved: a hole. B is
    // queued behind it.
    Child& h = scope.add(wide_publish_stop(o, 'A', "queue.after_reserve"));
    require_exit(wait_stopped(h));
    kill_child(h);
    require_exit(q.dequeue_pos.load() == 0 && q.enqueue_pos.load() == 1 &&
                 q.cell(0).sequence.load() == 0);
    wide_publish(pub, 'B');
  } else {
    // No H and no filler: B is moved behind a hole by hand.
    wide_publish(pub, 'B');
    require_exit(q.dequeue_pos.load() == 0 && q.enqueue_pos.load() == 1);
    const uint32_t b_cell = q.cell(0).value.load();
    q.cell(1).value.store(b_cell, std::memory_order_relaxed);
    q.cell(1).sequence.store(2, std::memory_order_release);
    q.cell(0).value.store(shm_pubsub::detail::kTombstone, std::memory_order_relaxed);
    q.cell(0).sequence.store(0, std::memory_order_relaxed);
    q.enqueue_pos.store(2, std::memory_order_release);
  }
  const uint32_t b = shm_pubsub::detail::cell_block(q.cell(1).value.load());
  ok &= expect_true(raw.payload(b) == 'B', tag, "B is not behind the hole");

  // The private subscriber D; the reader sleeps on the hole at the head.
  Child& d = scope.add(wide_join_and_pause(o, private_sub));
  const uint32_t d_slot = raw.slot_of_pid(d.pid);
  const uint32_t p_slot = raw.slot_of_pid(p.pid);
  require_exit(d_slot >= Wide::kMaxPublishers && p_slot < Wide::kMaxPublishers);
  require_exit(write(reader.fd, &go, 1) == 1);
  ok &= wait_for_waiter(raw, 1, tag);
  let_waiter_sleep();
  const uint64_t gen_before = q.wake.generation.load();

  if (!isolation) {
    // A filler reclaims H: it writes the tombstone over the hole and dies
    // before waking anyone.
    ok &= expect_true(die_in_collect(o, "repair.after_tombstone"), tag,
                      "the filler did not die at repair.after_tombstone");
    ok &= expect_true(
        q.cell(0).sequence.load() == 1 && q.cell(0).value.load() == shm_pubsub::detail::kTombstone,
        tag, "the hole was not filled with a tombstone");
    ok &= expect_true(q.wake.waiters.load(std::memory_order_acquire) != 0, tag,
                      "the reader is no longer waiting");
    ok &=
        expect_true(q.wake.generation.load() == gen_before, tag, "the dead filler woke the reader");
  }

  // P publishes and stops on D's private delivery, with D pinned.
  require_exit(write(p.fd, &go, 1) == 1);
  require_exit(wait_stopped(p));
  ok &= expect_true((raw.region().slots[p_slot].pinned.load(std::memory_order_acquire) &
                     (1ULL << (d_slot - Wide::kMaxPublishers))) != 0,
                    tag, "P does not pin D");
  if (isolation) {
    // The repairer wrote the tombstone and died before waking anyone; D is
    // the only dead slot.
    q.cell(0).value.store(shm_pubsub::detail::kTombstone, std::memory_order_relaxed);
    q.cell(0).sequence.store(1, std::memory_order_release);
    const uint32_t slots = Wide::kMaxPublishers + Wide::kMaxSubscribers;
    for (uint32_t i = 0; i < slots; ++i) {
      if (i == d_slot || slot_state(raw, i) == shm_pubsub::detail::kSlotFree) continue;
      const pid_t owner = static_cast<pid_t>(raw.region().slots[i].pid.load());
      ok &= expect_true(owner > 0 && kill(owner, 0) == 0, tag, "D is not the only dead slot");
    }
  }
  kill_child(d);

  // D's reclamation waits out its pin and gives up; that alone has to wake
  // the reader.
  const uint64_t start = shm_pubsub::detail::monotonic_ns();
  shm_pubsub::RecoveryReport rep;
  const size_t reclaimed = topic.collect_garbage(&rep);
  unsigned char got = 0;
  const bool read_ok = read(reader.fd, &got, 1) == 1;
  const uint64_t elapsed = shm_pubsub::detail::monotonic_ns() - start;
  ok &= expect_true(read_ok && got == static_cast<unsigned char>('B') && elapsed < 1500000000ULL,
                    tag, got == 'B' ? "slow wake" : "timeout");
  ok &= expect_true(q.wake.generation.load() > gen_before, tag, "the reader was not woken");
  ok &= expect_true(slot_state(raw, d_slot) == shm_pubsub::detail::kSlotReclaiming, tag,
                    "D's slot is not RECLAIMING");
  if (isolation) {
    ok &= expect_true(reclaimed == 0 && !rep.full_repair, tag,
                      "collect_garbage() reclaimed a slot or ran a recovery");
  }

  // P finishes: Y reaches the group. The reader takes it and exits, and D's
  // slot can be reclaimed now that no live publisher pins it.
  ok &= finish_stopped_publisher(p);
  std::string drained;
  ok &= drain_queued_reader(reader, drained) &&
        expect_true(drained == std::string("Y"), tag, drained.c_str());
  // queued_reader() serves three drain rounds before it writes 'd'.
  for (int round = 0; round < 2; ++round) {
    ok &= drain_queued_reader(reader, drained) &&
          expect_true(drained.empty(), tag, "unexpected extra message");
  }
  ok &= finish_queued_reader(reader);
  topic.collect_garbage();
  ok &= expect_true(slot_state(raw, d_slot) == shm_pubsub::detail::kSlotFree, tag,
                    "D's slot is not FREE");

  // recover() cleans up whatever the dead publisher left: nothing
  // inconsistent, and a second call repairs nothing.
  shm_pubsub::RecoveryReport report;
  const Status status = topic.recover(&report);
  ok &= expect_true(
      status == Status::kOk && report.inconsistencies == 0 && topic.snapshot().free_list_consistent,
      tag, shm_pubsub::to_string(status));
  ok &= recover_finds_nothing(topic, tag);
  ok &= wide_blocks_all_free(raw, topic, tag);
  return ok;
}

// End-to-end acceptance with a real crash at each step. It does not say
// which layer woke the reader: the same collect_garbage() also finishes H's
// reclamation, which wakes it too.
bool reclaim_pin_timeout_wakes() {
  return reclaim_pin_timeout_wakes_variant("pending_pin_timeout_crash", false);
}

// White-box isolation: the only dead slot is D and collect_garbage() runs no
// recovery, so only reclaim_slot()'s own wake and collect_locked()'s
// compensating wake can reach the reader. Either one alone is enough.
bool reclaim_pin_timeout_wakes_isolation() {
  return reclaim_pin_timeout_wakes_variant("pending_pin_timeout_isolation", true);
}

// S3/W3: a dead member's reclamation fills the hole at the head; the single
// exit wakes a reader that slept on it so the message behind is delivered
// without waiting for the receive timeout.
bool wake_reclaim_after_tombstone() {
  ScopedName name("pending_wake_reclaim");
  const shm_pubsub::Options o = options_for(name);
  Wide topic(o);
  Wide::Publisher pub(topic);
  const SubscriberOptions w1 = durable();
  Child dead = wide_join_and_pause(o, w1);
  wide_publish(pub, 'A');
  wide_publish(pub, 'B');
  WideRaw raw(o);
  auto& q = raw.region().groups[1].queue;
  require_exit(q.dequeue_pos.load() == 0 && q.enqueue_pos.load() == 2);
  // The head is a reserved hole; B is committed behind it.
  q.cell(0).value.store(shm_pubsub::detail::kTombstone, std::memory_order_relaxed);
  q.cell(0).sequence.store(0, std::memory_order_relaxed);

  Child waiter = wide_wait_receive_on_signal(o, w1, 5000);
  const char go = 'g';
  require_exit(write(waiter.fd, &go, 1) == 1);
  bool ok = wait_for_waiter(raw, 1, "wake_reclaim");
  let_waiter_sleep();
  kill_child(dead);
  const uint64_t start = shm_pubsub::detail::monotonic_ns();
  topic.collect_garbage();
  unsigned char got = 0;
  ok &= finish_waiter(waiter, got);
  const uint64_t elapsed = shm_pubsub::detail::monotonic_ns() - start;
  ok &= expect_true(got == static_cast<unsigned char>('B') && elapsed < 1500000000ULL,
                    "wake_reclaim/waiter", got == 'B' ? "slow wake" : "timeout");
  // The waiter claimed the tombstone and released the cell: pos 0 + capacity.
  ok &= expect_true(q.cell(0).sequence.load() == Wide::kQueueCapacity &&
                        q.cell(0).value.load() == shm_pubsub::detail::kTombstone,
                    "wake_reclaim/hole", "the hole was not filled");
  shm_pubsub::RecoveryReport report;
  const Status status = topic.recover(&report);
  ok &= expect_true(status == Status::kOk && report.inconsistencies == 0 &&
                        report.orphans_freed >= 1 && topic.snapshot().free_list_consistent &&
                        free_blocks(topic) == Wide::kBlockCount,
                    "wake_reclaim/recover", shm_pubsub::to_string(status));
  return ok;
}

// F1/W3: recover() wakes readers even when repair() returns kBusy before
// applying anything, compensating for a repairer that filled the tombstone
// and died before waking.
bool wake_recovery_compensates() {
  ScopedName name("pending_wake_recovery");
  const shm_pubsub::Options o = options_for(name);
  Wide topic(o);
  Wide::Publisher pub(topic);
  const SubscriberOptions w1 = durable();
  Child waiter = wide_wait_receive_on_signal(o, w1, 5000);
  wide_publish(pub, 'B');
  WideRaw raw(o);
  auto& q = raw.region().groups[1].queue;
  require_exit(q.dequeue_pos.load() == 0 && q.enqueue_pos.load() == 1);
  // Move B behind a hole at the head.
  const uint32_t b_cell = q.cell(0).value.load();
  q.cell(1).value.store(b_cell, std::memory_order_relaxed);
  q.cell(1).sequence.store(2, std::memory_order_release);
  q.cell(0).value.store(shm_pubsub::detail::kTombstone, std::memory_order_relaxed);
  q.cell(0).sequence.store(0, std::memory_order_relaxed);
  q.enqueue_pos.store(2, std::memory_order_release);

  const char go = 'g';
  require_exit(write(waiter.fd, &go, 1) == 1);
  bool ok = wait_for_waiter(raw, 1, "wake_recovery");
  let_waiter_sleep();
  // A previous repairer wrote the tombstone and died before waking.
  q.cell(0).value.store(shm_pubsub::detail::kTombstone, std::memory_order_relaxed);
  q.cell(0).sequence.store(1, std::memory_order_release);
  // A live publisher stopped mid-operation makes repair() return kBusy
  // before it applies anything.
  Child publisher = wide_publish_stop(o, 'C', "publish.before_release");
  require_exit(wait_stopped(publisher));
  const uint64_t start = shm_pubsub::detail::monotonic_ns();
  shm_pubsub::RecoveryReport report;
  const Status status = topic.recover(&report);
  unsigned char got = 0;
  ok &= finish_waiter(waiter, got);
  const uint64_t elapsed = shm_pubsub::detail::monotonic_ns() - start;
  ok &= expect_true(status == Status::kBusy, "wake_recovery/status", shm_pubsub::to_string(status));
  ok &= expect_true(got == static_cast<unsigned char>('B') && elapsed < 1500000000ULL,
                    "wake_recovery/waiter", got == 'B' ? "slow wake" : "timeout");
  kill_child(publisher);
  topic.collect_garbage();
  Wide::Subscriber drain(topic, w1);
  Wide::ReadLoan loan;
  const char c = (drain.take(loan) == Status::kOk && loan.size() == 1) ? *loan.data() : 0;
  loan.reset();
  ok &= expect_true(c == 'C', "wake_recovery/drain", "C not received");
  ok &= recover_fixes(topic, 0, 0, "wake_recovery_compensates");
  ok &= topic.snapshot().free_list_consistent && free_blocks(topic) == Wide::kBlockCount;
  return ok;
}

// Finding 2, reader side: recover() fills the hole at the head and wakes the
// reader that slept on it, so the message behind the hole arrives without
// waiting for the receive timeout.
bool hole_wake_repair_reader() {
  ScopedName name("pending_hole_wake_repair_read");
  const shm_pubsub::Options o = options_for(name);
  Wide topic(o);
  Wide::Publisher pub(topic);
  const SubscriberOptions w1 = durable();
  Child waiter = wide_wait_receive_on_signal(o, w1, 5000);
  wide_publish(pub, 'B');
  WideRaw raw(o);
  auto& q = raw.region().groups[1].queue;
  require_exit(q.dequeue_pos.load() == 0 && q.enqueue_pos.load() == 1);
  // Move B behind a hole at the head.
  const uint32_t b_cell = q.cell(0).value.load();
  q.cell(1).value.store(b_cell, std::memory_order_relaxed);
  q.cell(1).sequence.store(2, std::memory_order_release);
  q.cell(0).value.store(shm_pubsub::detail::kTombstone, std::memory_order_relaxed);
  q.cell(0).sequence.store(0, std::memory_order_relaxed);
  q.enqueue_pos.store(2, std::memory_order_release);

  const char go = 'g';
  require_exit(write(waiter.fd, &go, 1) == 1);
  bool ok = wait_for_waiter(raw, 1, "hole_wake_repair");
  let_waiter_sleep();
  const uint64_t gen_before = q.wake.generation.load();
  const uint64_t start = shm_pubsub::detail::monotonic_ns();
  shm_pubsub::RecoveryReport rep;
  const Status status = topic.recover(&rep);
  unsigned char got = 0;
  ok &= finish_waiter(waiter, got);
  const uint64_t elapsed = shm_pubsub::detail::monotonic_ns() - start;
  ok &=
      expect_true(status == Status::kOk, "hole_wake_repair/status", shm_pubsub::to_string(status));
  ok &= expect_true(q.wake.generation.load() > gen_before, "hole_wake_repair/wake",
                    "the reader was not woken");
  ok &= expect_true(got == static_cast<unsigned char>('B') && elapsed < 1500000000ULL,
                    "hole_wake_repair/waiter", got == 'B' ? "slow wake" : "timeout");
  // The waiter claimed the tombstone the repair wrote and released the cell:
  // pos 0 + capacity.
  ok &= expect_true(q.cell(0).sequence.load() == Wide::kQueueCapacity &&
                        q.cell(0).value.load() == shm_pubsub::detail::kTombstone,
                    "hole_wake_repair/hole", "the hole was not filled");
  ok &= all_blocks_free(topic, "hole_wake_repair");
  return ok;
}

// Finding 2, publisher side: a kBlock publisher asleep on the group's space
// word is woken by recover() once a cell has been freed without a wake, so
// its message is queued without waiting for the publish timeout.
bool hole_wake_repair_publisher() {
  ScopedName name("pending_hole_wake_repair_pub");
  const shm_pubsub::Options o = options_for(name);
  Wide topic(o);
  Wide::Publisher pub(topic);
  const SubscriberOptions w1 = blocking_durable();
  Wide::Subscriber sub(topic, w1);
  WideRaw raw(o);
  auto& rec = raw.region().groups[1];
  require_exit(rec.queue.dequeue_pos.load() == 0 && rec.queue.enqueue_pos.load() == 0);
  wide_publish(pub, 'b');
  wide_publish(pub, 'c');
  wide_publish(pub, 'd');
  wide_publish(pub, 'e');
  require_exit(rec.queue.enqueue_pos.load() - rec.queue.dequeue_pos.load() == Wide::kQueueCapacity);

  Child blocked = wide_publish_blocking(o, 'X', 5000);
  bool ok = wait_for_space_waiter(raw, 1, "hole_wake_repair_pub");
  let_waiter_sleep();
  const uint64_t space_gen_before = rec.space.generation.load();
  // Free a cell without waking the sleeping publisher.
  free_head_cell_without_waking(rec.queue);
  require_exit(rec.queue.enqueue_pos.load() - rec.queue.dequeue_pos.load() ==
               Wide::kQueueCapacity - 1);

  const uint64_t start = shm_pubsub::detail::monotonic_ns();
  shm_pubsub::RecoveryReport rep;
  const Status status = topic.recover(&rep);
  unsigned char queued = 0;
  ok &= finish_publisher(blocked, queued);
  const uint64_t elapsed = shm_pubsub::detail::monotonic_ns() - start;
  ok &= expect_true(status == Status::kOk, "hole_wake_repair_pub/status",
                    shm_pubsub::to_string(status));
  ok &= expect_true(rec.space.generation.load() > space_gen_before, "hole_wake_repair_pub/wake",
                    "the publisher was not woken");
  ok &= expect_true(queued == 1 && elapsed < 1500000000ULL, "hole_wake_repair_pub/publisher",
                    queued == 1 ? "slow wake" : "timeout");
  // The subscriber receives every message once, the blocked one last.
  const std::string got = wide_drain_all(sub);
  ok &= expect_true(got == "cdeX", "hole_wake_repair_pub/drain", got.c_str());
  ok &= all_blocks_free(topic, "hole_wake_repair_pub");
  return ok;
}

bool hole_wake_repair() {
  bool ok = hole_wake_repair_reader();
  ok &= hole_wake_repair_publisher();
  return ok;
}

// Finding 2, reader side: the state a repairer leaves when it filled the
// hole at the head and died before waking: repair_pending is clear, no slot
// is dead and no row can be flushed, so collect_garbage() runs no recovery
// and still has to wake the reader that sleeps on the filled hole.
bool hole_wake_filler_dies_reader() {
  ScopedName name("pending_hole_filler_read");
  const shm_pubsub::Options o = options_for(name);
  Wide topic(o);
  Wide::Publisher pub(topic);
  const SubscriberOptions w1 = durable();
  Child waiter = wide_wait_receive_on_signal(o, w1, 5000);
  wide_publish(pub, 'B');
  WideRaw raw(o);
  auto& q = raw.region().groups[1].queue;
  require_exit(q.dequeue_pos.load() == 0 && q.enqueue_pos.load() == 1);
  // Move B behind a hole at the head, so the reader goes to sleep on it.
  const uint32_t b_cell = q.cell(0).value.load();
  q.cell(1).value.store(b_cell, std::memory_order_relaxed);
  q.cell(1).sequence.store(2, std::memory_order_release);
  q.cell(0).value.store(shm_pubsub::detail::kTombstone, std::memory_order_relaxed);
  q.cell(0).sequence.store(0, std::memory_order_relaxed);
  q.enqueue_pos.store(2, std::memory_order_release);

  const char go = 'g';
  require_exit(write(waiter.fd, &go, 1) == 1);
  bool ok = wait_for_waiter(raw, 1, "hole_wake_filler");
  let_waiter_sleep();
  // The repairer wrote the tombstone and died before waking anyone.
  q.cell(0).value.store(shm_pubsub::detail::kTombstone, std::memory_order_relaxed);
  q.cell(0).sequence.store(1, std::memory_order_release);
  ok &= expect_true(raw.region().repair_pending.load() == 0, "hole_wake_filler/request",
                    "a repair request is pending");
  ok &= expect_true(raw.occupied_rows() == 0, "hole_wake_filler/rows", "a pending row is occupied");

  const uint64_t gen_before = q.wake.generation.load();
  const uint64_t start = shm_pubsub::detail::monotonic_ns();
  shm_pubsub::RecoveryReport rep;
  const size_t reclaimed = topic.collect_garbage(&rep);
  unsigned char got = 0;
  ok &= finish_waiter(waiter, got);
  const uint64_t elapsed = shm_pubsub::detail::monotonic_ns() - start;
  ok &= expect_true(reclaimed == 0 && !rep.full_repair, "hole_wake_filler/collect",
                    "collect_garbage() ran a recovery");
  ok &= expect_true(q.wake.generation.load() > gen_before, "hole_wake_filler/wake",
                    "the reader was not woken");
  ok &= expect_true(got == static_cast<unsigned char>('B') && elapsed < 1500000000ULL,
                    "hole_wake_filler/waiter", got == 'B' ? "slow wake" : "timeout");
  ok &= all_blocks_free(topic, "hole_wake_filler");
  return ok;
}

// Finding 2, publisher side: the same state for a blocked publisher. The
// cell it waits for has already been freed without a wake, repair_pending is
// clear, no slot is dead and no row can be flushed, so collect_garbage()
// runs no recovery and still has to wake it.
bool hole_wake_filler_dies_publisher() {
  ScopedName name("pending_hole_filler_pub");
  const shm_pubsub::Options o = options_for(name);
  Wide topic(o);
  Wide::Publisher pub(topic);
  const SubscriberOptions w1 = blocking_durable();
  Wide::Subscriber sub(topic, w1);
  WideRaw raw(o);
  auto& rec = raw.region().groups[1];
  require_exit(rec.queue.dequeue_pos.load() == 0 && rec.queue.enqueue_pos.load() == 0);
  wide_publish(pub, 'b');
  wide_publish(pub, 'c');
  wide_publish(pub, 'd');
  wide_publish(pub, 'e');
  require_exit(rec.queue.enqueue_pos.load() - rec.queue.dequeue_pos.load() == Wide::kQueueCapacity);

  Child blocked = wide_publish_blocking(o, 'X', 5000);
  bool ok = wait_for_space_waiter(raw, 1, "hole_wake_filler_pub");
  let_waiter_sleep();
  // The repairer freed a cell and died before waking anyone.
  free_head_cell_without_waking(rec.queue);
  require_exit(rec.queue.enqueue_pos.load() - rec.queue.dequeue_pos.load() ==
               Wide::kQueueCapacity - 1);
  ok &= expect_true(raw.region().repair_pending.load() == 0, "hole_wake_filler_pub/request",
                    "a repair request is pending");
  ok &= expect_true(raw.occupied_rows() == 0, "hole_wake_filler_pub/rows",
                    "a pending row is occupied");

  const uint64_t space_gen_before = rec.space.generation.load();
  const uint64_t start = shm_pubsub::detail::monotonic_ns();
  shm_pubsub::RecoveryReport rep;
  const size_t reclaimed = topic.collect_garbage(&rep);
  unsigned char queued = 0;
  ok &= finish_publisher(blocked, queued);
  const uint64_t elapsed = shm_pubsub::detail::monotonic_ns() - start;
  ok &= expect_true(reclaimed == 0 && !rep.full_repair, "hole_wake_filler_pub/collect",
                    "collect_garbage() ran a recovery");
  ok &= expect_true(rec.space.generation.load() > space_gen_before, "hole_wake_filler_pub/wake",
                    "the publisher was not woken");
  ok &= expect_true(queued == 1 && elapsed < 1500000000ULL, "hole_wake_filler_pub/publisher",
                    queued == 1 ? "slow wake" : "timeout");
  // The subscriber receives every message once, the blocked one last.
  const std::string got = wide_drain_all(sub);
  ok &= expect_true(got == "cdeX", "hole_wake_filler_pub/drain", got.c_str());
  ok &= all_blocks_free(topic, "hole_wake_filler_pub");
  return ok;
}

bool hole_wake_filler_dies() {
  bool ok = hole_wake_filler_dies_reader();
  ok &= hole_wake_filler_dies_publisher();
  return ok;
}

// Reader child on PendingConfig: joins `w`, signals 'r', waits for 'g', then
// waits up to timeout_ms for one byte. Writes the byte (0 on failure) and 'd'.
Child wait_receive_on_signal(const shm_pubsub::Options& o, const SubscriberOptions& w,
                             int timeout_ms) {
  int fds[2];
  require_exit(socketpair(AF_UNIX, SOCK_STREAM, 0, fds) == 0);
  const pid_t pid = fork();
  require_exit(pid >= 0);
  if (pid == 0) {
    prctl(PR_SET_PDEATHSIG, SIGKILL);
    close(fds[0]);
    close_inherited_fds(fds[1]);
    {
      Topic t(o);
      Topic::Subscriber s(t, w);
      const char ready = 'r';
      if (write(fds[1], &ready, 1) != 1) _exit(2);
      char go = 0;
      if (read(fds[1], &go, 1) != 1) _exit(3);
      char buf[1] = {0};
      const shm_pubsub::ReceiveResult r =
          s.wait_receive(buf, 1, std::chrono::milliseconds(timeout_ms));
      const char got = (r.status == Status::kOk && r.size == 1) ? buf[0] : 0;
      if (write(fds[1], &got, 1) != 1) _exit(4);
      const char done = 'd';
      if (write(fds[1], &done, 1) != 1) _exit(5);
    }
    _exit(0);
  }
  close(fds[1]);
  Child c;
  c.pid = pid;
  c.fd = fds[0];
  char ready = 0;
  require_exit(read(c.fd, &ready, 1) == 1 && ready == 'r');
  return c;
}

// A reader that has made its last check and is about to sleep: it registers
// on group `g`'s reader wake word and waits on the generation futex directly.
// Signals 'r' once the generation it expects is recorded, then writes 'w'
// when the generation changes and 't' on timeout.
Child bare_futex_waiter(const shm_pubsub::Options& o, uint32_t g, int timeout_ms) {
  int fds[2];
  require_exit(socketpair(AF_UNIX, SOCK_STREAM, 0, fds) == 0);
  const pid_t pid = fork();
  require_exit(pid >= 0);
  if (pid == 0) {
    prctl(PR_SET_PDEATHSIG, SIGKILL);
    close(fds[0]);
    close_inherited_fds(fds[1]);
    char result = 't';
    {
      Raw raw(o);
      auto& w = raw.region().groups[g].queue.wake;
      w.waiters.fetch_add(1, std::memory_order_seq_cst);
      std::atomic_thread_fence(std::memory_order_seq_cst);
      const uint32_t generation = w.generation.load(std::memory_order_acquire);
      const char ready = 'r';
      if (write(fds[1], &ready, 1) != 1) _exit(2);
      const uint64_t deadline =
          shm_pubsub::detail::monotonic_ns() + static_cast<uint64_t>(timeout_ms) * 1000000ULL;
      for (;;) {
        const uint64_t now = shm_pubsub::detail::monotonic_ns();
        if (now >= deadline) break;
        const timespec relative = shm_pubsub::detail::to_timespec(deadline - now);
        const long rc = shm_pubsub::detail::futex_wait(&w.generation, generation, &relative);
        if (rc == 0 || errno == EAGAIN) {
          if (w.generation.load(std::memory_order_acquire) != generation) result = 'w';
          break;
        }
        if (errno != EINTR && errno != ETIMEDOUT) break;
      }
      w.waiters.fetch_sub(1, std::memory_order_release);
    }
    if (write(fds[1], &result, 1) != 1) _exit(3);
    _exit(0);
  }
  close(fds[1]);
  Child c;
  c.pid = pid;
  c.fd = fds[0];
  char ready = 0;
  require_exit(read(c.fd, &ready, 1) == 1 && ready == 'r');
  return c;
}

bool finish_bare_waiter(Child& c, char& result) {
  if (read(c.fd, &result, 1) != 1) return false;
  close_child(c);
  int code = 0;
  const bool exited =
      waitpid(c.pid, &code, 0) == c.pid && WIFEXITED(code) && WEXITSTATUS(code) == 0;
  c.pid = -1;
  return exited;
}

SubscriberOptions durable_max(uint32_t max) {
  SubscriberOptions w = durable();
  w.max_deliveries = max;
  return w;
}

// Non-durable group with a Committed row and a hole (F1 stops at
// pending.after_commit) or a committed cell (F1 stops at pending.after_enqueue).
// The group policy is made non-durable, F1 is killed, and a new non-durable
// member joins before any maintenance call: its take() must not flush the old
// row, must not finish it, and must not return an old message. collect_garbage()
// then discards everything and counts A, C, D, E exactly once.
bool nondurable_commit_hole(const char* tag, const char* point) {
  ScopedName name(tag);
  const shm_pubsub::Options o = options_for(name);
  Topic topic(o);
  Topic::Publisher pub(topic);
  std::string expect;
  std::string backlog;
  park_a(o, topic, pub, expect, backlog);
  Raw raw(o);
  const uint32_t a = raw.parked_block();

  // The consumer takes B and stays a live member while the slotless flusher
  // reserves the free cell for A.
  Topic::Subscriber* consumer = new Topic::Subscriber(topic, durable());
  {
    Topic::ReadLoan loan;
    require_exit(take_one(*consumer, loan) == 'B');
  }
  require_exit(topic.snapshot().group(1)->queue_depth == Topic::kQueueCapacity - 1);

  Child flusher = stop_in_collect(o, point);
  require_exit(wait_stopped(flusher));

  // Ending the durable incarnation moves open_pos past the flushed cell, so
  // the new non-durable member treats it as stale.
  delete consumer;
  raw.region().groups[1].policy.fetch_and(~(1u << 4));
  require_exit(!topic.snapshot().group(1)->durable);
  kill_child(flusher);

  const bool hole = std::strcmp(point, "pending.after_commit") == 0;
  const uint64_t discarded_before = topic.snapshot().group(1)->discarded;
  bool ok = expect_true(raw.find_row(1, shm_pubsub::detail::kPendingCommitted) != nullptr, tag,
                        "the row is not Committed");
  ok &= refs_are(raw, a, 1, 0, 0, "committed");

  // The new member's take() must skip flush_pending() and discard the stale
  // backlog without delivering anything old.
  Topic::Subscriber fresh(topic, non_durable());
  Topic::ReadLoan loan;
  ok &= expect_true(fresh.take(loan) == Status::kWouldBlock, tag, "an old message was returned");
  ok &= expect_true(!loan, tag, "a loan was returned");
  ok &= expect_true(raw.find_row(1, shm_pubsub::detail::kPendingCommitted) != nullptr, tag,
                    "take() finished the old row");
  ok &=
      expect_true(topic.snapshot().group(1)->redelivered == 0, tag, "take() counted a redelivery");

  topic.collect_garbage();
  ok &= expect_true(raw.occupied_rows() == 0 && raw.tagged_rows() == 0, tag,
                    "a row survived collect_garbage()");
  ok &= refs_are(raw, a, 0, 0, 1, "after collect");
  const uint64_t discarded_after = topic.snapshot().group(1)->discarded;
  if (discarded_after != discarded_before + 4) {
    std::fprintf(stderr, "  %s: discarded=%llu expected=%llu\n", tag,
                 static_cast<unsigned long long>(discarded_after),
                 static_cast<unsigned long long>(discarded_before + 4));
    ok = false;
  }
  ok &= expect_true(topic.snapshot().group(1)->redelivered == (hole ? 0u : 1u), tag,
                    "unexpected redelivery count");

  publish(pub, 'Z');
  ok &= expect_true(take_one(fresh, loan) == 'Z', tag, "the new member did not receive Z");
  loan.reset();
  ok &= expect_true(fresh.take(loan) == Status::kWouldBlock, tag, "an extra message arrived");
  ok &= expect_true(raw.occupied_rows() == 0, tag, "a row remains");
  ok &= refs_are(raw, a, 0, 0, 1, "after Z");
  ok &= recover_fixes(topic, 0, 0, tag);
  ok &= free_blocks(topic) == Topic::kBlockCount;
  return ok;
}

bool nondurable_commit_hole_after_commit() {
  return nondurable_commit_hole("pending_nd_commit_hole", "pending.after_commit");
}

bool nondurable_commit_hole_after_enqueue() {
  return nondurable_commit_hole("pending_nd_commit_enq", "pending.after_enqueue");
}

// F3: a Committed row is left unfinished while its cell is no longer the hole
// the row names (here the head cell carries a drop-oldest publisher's mark, so
// `(sequence & kCellMarkSeqMask) != pos`). An earlier Armed row with a full
// queue stops flush_all_pending() before it can finish the row, so repair()
// itself takes the kind-2 branch. The marked cell's unit is counted once: the
// row must add nothing, or repair() would leak a unit onto the block.
bool committed_consumed_repair() {
  ScopedName name("pending_f3_consumed");
  const shm_pubsub::Options o = options_for(name);
  Topic topic(o);
  Topic::Publisher pub(topic);
  Raw raw(o);

  Child holder = arm_holder(o);
  publish(pub, 'A');
  release_holder(holder);
  require_exit(held_byte(holder) == static_cast<unsigned char>('A'));
  const std::string backlog = fill_queue(pub);
  require_exit(topic.snapshot().group(1)->queue_depth == Topic::kQueueCapacity);
  kill_child(holder);
  require_exit(topic.collect_garbage() >= 1);
  auto* parked = raw.find_row(1, shm_pubsub::detail::kPendingArmed);
  bool ok = parked != nullptr;
  const uint32_t a = ok ? shm_pubsub::detail::cell_block(parked->cell.load()) : 0;
  ok &= refs_are(raw, a, 1, 0, 0, "parked row");

  // The head cell of the full queue is marked by a publisher whose slot is
  // already free, so only repair() restores it.
  auto& q = raw.region().groups[1].queue;
  const uint64_t head = q.dequeue_pos.load(std::memory_order_acquire);
  const uint64_t tail = q.enqueue_pos.load(std::memory_order_acquire);
  ok &= expect_true(tail - head == Topic::kQueueCapacity, "f3", "queue is not full");
  const uint32_t b = shm_pubsub::detail::cell_block(q.cell(head).value.load());
  q.cell(head).sequence.store(shm_pubsub::detail::cell_mark(head, 0), std::memory_order_release);

  // A Committed row naming the marked head, with its unit already on the cell.
  const auto row = raw.region().pending[1];
  const uint64_t state =
      shm_pubsub::detail::make_pending_state(1, shm_pubsub::detail::kPendingCommitted, 0, 1);
  const uint64_t ticket = shm_pubsub::detail::make_pending_ticket(1, head);
  const uint32_t cell = shm_pubsub::detail::make_cell(b, 1);
  row.state.store(state, std::memory_order_release);
  row.ticket.store(ticket, std::memory_order_release);
  row.cell.store(cell, std::memory_order_release);
  ok &= refs_are(raw, b, 1, 0, 0, "marked head");

  shm_pubsub::RecoveryReport report;
  const Status status = topic.recover(&report);
  ok &= expect_true(status == Status::kOk && report.inconsistencies == 0 &&
                        report.states_repaired == 0 && report.orphans_freed == 0,
                    "f3/recover", shm_pubsub::to_string(status));
  ok &= expect_true(raw.find_row(1, shm_pubsub::detail::kPendingCommitted) == nullptr, "f3",
                    "the Committed row was not finished");
  ok &= expect_true(raw.find_row(1, shm_pubsub::detail::kPendingArmed) != nullptr, "f3",
                    "the Armed row changed");
  ok &= expect_true(topic.snapshot().group(1)->redelivered == 1, "f3", "redelivered");
  ok &= expect_true(q.cell(head).sequence.load() == head + 1, "f3", "the mark was not restored");
  ok &= refs_are(raw, b, 1, 0, 0, "after repair");
  ok &= refs_are(raw, a, 1, 0, 0, "after repair");
  ok &= recover_fixes(topic, 0, 0, "f3");

  // Drain the backlog and the parked message; nothing is left behind.
  Topic::Subscriber consumer(topic, durable());
  std::string got;
  for (;;) {
    Topic::ReadLoan loan;
    if (consumer.take(loan) != Status::kOk) break;
    got.push_back(*loan.data());
    loan.reset();
  }
  ok &= expect_true(got == "BCDEA", "f3", got.c_str());
  ok &= expect_true(topic.snapshot().group(1)->redelivered == 2, "f3", "redelivered after drain");
  ok &= refs_are(raw, a, 0, 0, 1, "drained");
  ok &= refs_are(raw, b, 0, 0, 1, "drained");
  topic.collect_garbage();
  ok &= recover_fixes(topic, 0, 0, "f3/final");
  ok &= free_blocks(topic) == Topic::kBlockCount;
  return ok;
}

// S3: a reclaimer dies after redeliver.after_enqueue, leaving A both queued
// and held by the dead member's holder bit. The next reclaimer parks the hold
// because the queue is full, so the same queue holds two copies of A. Both
// copies are delivered with delivery_count 2 and redelivered counts the one
// live flush. With max_deliveries = 2, requeueing either copy dead-letters it.
bool same_queue_two_copies() {
  bool all = true;
  for (int variant = 0; variant < 2; ++variant) {
    const bool capped = variant == 1;
    const char* tag = capped ? "pending_two_copies_cap" : "pending_two_copies";
    ScopedName name(tag);
    const shm_pubsub::Options o = options_for(name);
    Topic topic(o);
    Topic::Publisher pub(topic);
    Raw raw(o);
    const SubscriberOptions w = capped ? durable_max(2) : durable();

    Child holder = arm_holder(o, w);
    publish(pub, 'A');
    release_holder(holder);
    require_exit(held_byte(holder) == static_cast<unsigned char>('A'));
    for (const char c : {'B', 'C', 'D'}) publish(pub, c);
    require_exit(topic.snapshot().group(1)->queue_depth == 3);
    kill_child(holder);

    // The reclaimer enqueues A into the free cell and dies before clearing the
    // holder bit, forgetting the loan, or counting the redelivery.
    Child r1 = stop_in_collect(o, "redeliver.after_enqueue");
    require_exit(wait_stopped(r1));
    kill_child(r1);
    const uint32_t a = shm_pubsub::detail::cell_block(
        raw.region().groups[1].queue.cell(4).value.load(std::memory_order_acquire));
    bool ok = refs_are(raw, a, 1, 1, 0, "reclaimer stopped");
    ok &= expect_true(topic.snapshot().group(1)->queue_depth == Topic::kQueueCapacity, tag,
                      "queue is not full");
    ok &= expect_true(topic.snapshot().group(1)->redelivered == 0, tag, "counted early");

    // The queue is full, so the next reclamation parks the hold.
    topic.collect_garbage();
    auto* row = raw.find_row(1, shm_pubsub::detail::kPendingArmed);
    ok &= expect_true(row != nullptr, tag, "no Armed row");
    ok &= expect_true(raw.occupied_rows() == 1, tag, "not exactly one row");
    ok &= refs_are(raw, a, 2, 0, 0, "parked");
    ok &= expect_true(topic.snapshot().group(1)->queue_depth == Topic::kQueueCapacity, tag,
                      "depth changed");
    ok &= expect_true(topic.snapshot().group(1)->redelivered == 0, tag, "counted early");

    Topic::Subscriber sub(topic, w);
    std::string got;
    std::vector<uint32_t> deliveries;
    uint32_t dead_lettered = 0;
    for (;;) {
      Topic::ReadLoan loan;
      if (sub.take(loan) != Status::kOk) break;
      got.push_back(*loan.data());
      if (*loan.data() == 'A') {
        deliveries.push_back(loan.delivery_count());
        if (capped) {
          if (loan.requeue() == Status::kDeadLettered) ++dead_lettered;
        }
      }
      loan.reset();
    }
    ok &= expect_true(got == "BCDAA", tag, got.c_str());
    ok &= expect_true(deliveries.size() == 2 && deliveries[0] == 2 && deliveries[1] == 2, tag,
                      "delivery counts");
    ok &= expect_true(topic.snapshot().group(1)->redelivered == 1, tag, "redelivered");
    if (capped) {
      ok &= expect_true(dead_lettered == 2 && topic.snapshot().group(1)->dead_lettered == 2, tag,
                        "both requeues were not dead-lettered");
    }
    ok &= refs_are(raw, a, 0, 0, 1, "drained");
    ok &= recover_fixes(topic, 0, 0, tag);
    ok &= free_blocks(topic) == Topic::kBlockCount;
    all &= ok;
  }
  return all;
}

// A marked head cell keeps a reader asleep. recover() restores the mark in
// repair() and its single exit wakes the reader, which receives the head
// message without waiting for its timeout.
bool repair_restores_mark_wakes() {
  ScopedName name("pending_mark_wake");
  const shm_pubsub::Options o = options_for(name);
  Topic topic(o);
  Topic::Publisher pub(topic);
  Raw raw(o);
  // The reader joins the group first so the messages are queued to it.
  Child waiter = wait_receive_on_signal(o, durable(), 2000);
  publish(pub, 'A');
  publish(pub, 'B');
  publish(pub, 'C');
  auto& q = raw.region().groups[1].queue;
  require_exit(q.dequeue_pos.load() == 0 && q.enqueue_pos.load() == 3);
  const uint32_t a = shm_pubsub::detail::cell_block(q.cell(0).value.load());
  // A publisher marked the head and died; its slot is already free, so only
  // repair() restores the mark.
  q.cell(0).sequence.store(shm_pubsub::detail::cell_mark(0, 0), std::memory_order_release);
  bool ok = refs_are(raw, a, 1, 0, 0, "marked head");

  const char go = 'g';
  require_exit(write(waiter.fd, &go, 1) == 1);
  ok &= wait_for_waiter(raw, 1, "mark_wake");

  const uint64_t start = shm_pubsub::detail::monotonic_ns();
  shm_pubsub::RecoveryReport report;
  const Status status = topic.recover(&report);
  unsigned char got = 0;
  ok &= finish_waiter(waiter, got);
  const uint64_t elapsed = shm_pubsub::detail::monotonic_ns() - start;
  ok &= expect_true(status == Status::kOk && report.inconsistencies == 0, "mark_wake/status",
                    shm_pubsub::to_string(status));
  ok &= expect_true(got == static_cast<unsigned char>('A') && elapsed < 1500000000ULL,
                    "mark_wake/waiter", got == 'A' ? "slow wake" : "timeout or wrong message");
  // The waiter claimed and released the head cell: the mark is gone and the
  // cell holds the released sequence for position 0.
  ok &= expect_true(!shm_pubsub::detail::cell_marked(q.cell(0).sequence.load()) &&
                        q.cell(0).sequence.load() == Topic::kQueueCapacity,
                    "mark_wake/mark", "the mark was not restored");

  Topic::Subscriber sub(topic, durable());
  const std::string rest = drain_all(sub);
  ok &= expect_true(rest == "BC", "mark_wake/drain", rest.c_str());
  ok &= refs_are(raw, a, 0, 0, 1, "drained");
  ok &= recover_fixes(topic, 0, 0, "mark_wake");
  ok &= free_blocks(topic) == Topic::kBlockCount;
  return ok;
}

// S5: F1 is stopped after its enqueue failed on a full queue. A consumer frees
// a cell, E2 takes the row over, commits A and is killed at after_enqueue
// without waking anyone. F1's rollback CAS then fails, the row is Committed,
// and help_finish() returns kFlushQueued: flush_pending() must wake a bare
// waiter registered on the queue's wake generation.
bool full_rollback_wakes() {
  ScopedName name("pending_full_rollback_wake");
  const shm_pubsub::Options o = options_for(name);
  Topic topic(o);
  Topic::Publisher pub(topic);
  std::string expect;
  std::string backlog;
  park_a(o, topic, pub, expect, backlog);
  Raw raw(o);
  const uint32_t a = raw.parked_block();

  Child f1 = stop_in_take(o, "pending.before_full_rollback");
  require_exit(wait_stopped(f1));

  Topic::Subscriber consumer(topic, durable());
  Topic::ReadLoan loan;
  require_exit(take_one(consumer, loan) == 'B');
  loan.reset();

  Child e2 = stop_in_take(o, "pending.after_enqueue");
  require_exit(wait_stopped(e2));
  kill_child(e2);
  bool ok = expect_true(raw.find_row(1, shm_pubsub::detail::kPendingCommitted) != nullptr,
                        "full_rollback", "row is not Committed");
  ok &= refs_are(raw, a, 1, 0, 0, "committed");
  ok &= expect_true(topic.snapshot().group(1)->redelivered == 0, "full_rollback", "counted early");

  Child waiter = bare_futex_waiter(o, 1, 3000);
  ok &= wait_for_waiter(raw, 1, "full_rollback_wake");

  const uint64_t start = shm_pubsub::detail::monotonic_ns();
  unsigned char taken = 0;
  ok &= resume_child(f1, taken) && taken == static_cast<unsigned char>('C');
  char woke = 't';
  ok &= finish_bare_waiter(waiter, woke);
  const uint64_t elapsed = shm_pubsub::detail::monotonic_ns() - start;
  ok &= expect_true(woke == 'w' && elapsed < 1500000000ULL, "full_rollback_wake",
                    woke == 'w' ? "slow wake" : "timeout");
  ok &= expect_true(topic.snapshot().group(1)->redelivered == 1, "full_rollback", "redelivered");

  std::string got;
  if (taken != 0) got.push_back(static_cast<char>(taken));
  got += drain_all(consumer);
  ok &= expect_true(got == "CDEA", "full_rollback", got.c_str());
  ok &= refs_are(raw, a, 0, 0, 1, "drained");
  topic.collect_garbage();
  ok &= recover_fixes(topic, 0, 0, "full_rollback");
  ok &= free_blocks(topic) == Topic::kBlockCount;
  return ok;
}

// S2: the collector passed its gate and stopped at recount.before_observe; the
// executor then commits A's row and stops at pending.after_commit, leaving a
// Committed row and a queue hole. Resuming the collector must leave the unit
// count at 1 (never 0), keep the block out of the free list, and leave a
// repair request; the final content is intact. Covers a take() executor and a
// slotless collect_garbage() executor.
bool recount_during_commit_hole(bool slotless) {
  const char* tag = slotless ? "recount_hole_slotless" : "recount_hole_take";
  ScopedName name(tag);
  const shm_pubsub::Options o = options_for(name);
  Topic topic(o);
  Topic::Publisher pub(topic);
  Raw raw(o);

  Child holder = arm_holder(o);
  Child publisher = stop_in_publish(o, 'A', "publish.before_release");
  require_exit(wait_stopped(publisher));
  release_holder(holder);
  require_exit(held_byte(holder) == static_cast<unsigned char>('A'));
  for (char c = 'B'; c <= 'E'; ++c) publish(pub, c);
  require_exit(topic.snapshot().group(1)->queue_depth == Topic::kQueueCapacity);
  kill_child(holder);
  require_exit(topic.collect_garbage() >= 1);
  const uint32_t a = raw.parked_block();
  bool ok = refs_are(raw, a, 1, 1, 0, "parked with dead publisher bit");

  Topic::Subscriber consumer(topic, durable());
  Topic::ReadLoan loan;
  require_exit(take_one(consumer, loan) == 'B');
  loan.reset();
  kill_child(publisher);

  // The take() executor needs an endpoint before recover() locks every free
  // slot byte, so it is created first and told when to take.
  Child flusher;
  if (!slotless) flusher = take_on_signal(o, "pending.after_commit");
  Child collector = slotless ? stop_in_collect(o, "recount.before_observe")
                             : stop_in_maintenance(o, "recount.before_observe", kRecover);
  require_exit(wait_stopped(collector));
  if (slotless) {
    flusher = stop_in_collect(o, "pending.after_commit");
    require_exit(wait_stopped(flusher));
  } else {
    const char go = 'g';
    require_exit(write(flusher.fd, &go, 1) == 1);
    require_exit(wait_stopped(flusher));
  }
  ok &= refs_are(raw, a, 1, 1, 0, "row unit held by the flusher");
  ok &= expect_true(raw.find_row(1, shm_pubsub::detail::kPendingCommitted) != nullptr, tag,
                    "the row is not Committed");

  unsigned char done = 0;
  ok &= resume_child(collector, done);
  ok &= expect_true(slotless ? done == 1 : done == 2, tag, "collector did not finish as expected");
  ok &= refs_are(raw, a, 1, 0, 0, "unit count stayed 1");
  ok &= expect_true(raw.times_free(a) == 0, tag, "the block entered the free list");
  ok &= expect_true(raw.region().repair_pending.load() != 0, tag,
                    "the skipped recount raised no repair request");

  unsigned char taken = 0;
  ok &= resume_child(flusher, taken);
  if (!slotless) ok &= expect_true(taken == static_cast<unsigned char>('C'), tag, "flusher");
  ok &= refs_are(raw, a, 1, 0, 0, "queued after resume");
  ok &= expect_true(raw.times_free(a) == 0, tag, "the block entered the free list");
  topic.collect_garbage();
  ok &= expect_true(raw.region().repair_pending.load() == 0, tag, "still asks for a repair");
  std::string got;
  if (!slotless && taken != 0) got.push_back(static_cast<char>(taken));
  got += drain_all(consumer);
  ok &= expect_true(got == "CDEA", tag, got.c_str());
  ok &= refs_are(raw, a, 0, 0, 1, "released");
  ok &= recover_fixes(topic, 0, 0, tag);
  ok &= free_blocks(topic) == Topic::kBlockCount;
  return ok;
}

bool recount_during_commit_hole_take() { return recount_during_commit_hole(false); }
bool recount_during_commit_hole_collect() { return recount_during_commit_hole(true); }

// Direct coverage of recount_units() Committed branch (return 0 path):
// The flusher commits A's queue cell (sequence == pos + 1, no hole) and dies
// at pending.after_enqueue before retiring the Committed row, while a dead
// publisher slot still has kOpPublish on A. collect_garbage() reclaims the
// dead publisher slot first, running recount_block(A) -> recount_units() on
// the Committed row. Because the cell holds P+1 in both snapshots,
// recount_units() returns 0 so the unit is not double-counted; flush then
// retires the row and the message is delivered intact with zero leak.
bool recount_committed_stably_committed() {
  const char* tag = "recount_committed_stable";
  ScopedName name(tag);
  const shm_pubsub::Options o = options_for(name);
  Topic topic(o);
  Topic::Publisher pub(topic);
  Raw raw(o);

  Child holder = arm_holder(o);
  Child publisher = stop_in_publish(o, 'A', "publish.before_release");
  require_exit(wait_stopped(publisher));
  release_holder(holder);
  require_exit(held_byte(holder) == static_cast<unsigned char>('A'));
  for (char c = 'B'; c <= 'E'; ++c) publish(pub, c);
  require_exit(topic.snapshot().group(1)->queue_depth == Topic::kQueueCapacity);
  kill_child(holder);
  require_exit(topic.collect_garbage() >= 1);
  const uint32_t a = raw.parked_block();
  bool ok = refs_are(raw, a, 1, 1, 0, "parked with dead publisher bit");

  Topic::Subscriber consumer(topic, durable());
  Topic::ReadLoan loan;
  require_exit(take_one(consumer, loan) == 'B');
  loan.reset();

  // Flusher commits A's cell (seq = pos + 1) and stops before retiring the row.
  Child flusher = take_on_signal(o, "pending.after_enqueue");
  const char go = 'g';
  require_exit(write(flusher.fd, &go, 1) == 1);
  require_exit(wait_stopped(flusher));
  kill_child(flusher);
  kill_child(publisher);

  auto* row = raw.find_row(1, shm_pubsub::detail::kPendingCommitted);
  ok &= expect_true(row != nullptr, tag, "the row is not Committed");
  if (row != nullptr) {
    const uint64_t pos = shm_pubsub::detail::pending_ticket_pos(row->ticket.load());
    const uint64_t seq = raw.region().groups[1].queue.cell(pos).sequence.load();
    ok &= expect_true(seq == pos + 1, tag, "cell is not stably committed");
  }
  ok &= expect_true(raw.region().repair_pending.load() == 0, tag, "unexpected repair_pending");

  // Simulate the dead publisher's undelivered unit (+1) so recount_block(a)
  // must actually decrement units from 2 -> 1 (proving recount_units() returns
  // 0, not 1). collect_garbage() reclaims publisher slot 0 BEFORE
  // flush_for_collect() and before full repair, so recount_block(a) runs while
  // the Committed row is still live with seq == pos + 1.
  raw.add_unit(a);
  ok &= refs_are(raw, a, 2, 1, 0, "leaked publisher unit before recount");

  shm_pubsub::RecoveryReport rep;
  const size_t reclaimed = topic.collect_garbage(&rep);
  ok &= expect_true(reclaimed >= 2, tag, "expected dead publisher and dead flusher reclaimed");
  // The local recount itself must drop the extra unit; a later full repair
  // must not be what normalises the count.
  ok &= expect_true(rep.blocks_recounted == 1 && rep.states_repaired == 0 && rep.orphans_freed == 0,
                    tag, "local recount did not remove the duplicate unit");
  ok &= expect_true(raw.occupied_rows() == 0, tag, "Committed row was not retired");
  ok &= refs_are(raw, a, 1, 0, 0, "exact refcount 1 (not double-counted)");
  ok &= expect_true(raw.times_free(a) == 0, tag, "block freed early");

  const std::string got = drain_all(consumer);
  ok &= expect_true(got == "CDEA", tag, got.c_str());
  ok &= refs_are(raw, a, 0, 0, 1, "released after consume");
  ok &= recover_fixes(topic, 0, 0, tag);
  ok &= free_blocks(topic) == Topic::kBlockCount;
  return ok;
}

// Direct coverage of recount_units() Committed conservative return-1 paths:
// (a) ticket cell is already consumed (seq != pos + 1) while recount_block()
//     runs: recount_units() conservatively returns 1 so the block is not freed
//     early; flush retires the row and recover() converges with zero leak.
// (b) ticket group mismatches the row's state group while recount_block()
//     runs: recount_units() hits the bad-ticket return-1 path, keeping the
//     block out of the free list, and recover() reports Status::kCorrupted.
bool recount_committed_consumed_and_bad_ticket() {
  bool ok = true;

  // Sub-case (a): consumed cell (seq != pos + 1) -> final `return 1;`
  {
    const char* tag = "recount_committed_consumed";
    ScopedName name(tag);
    const shm_pubsub::Options o = options_for(name);
    Topic topic(o);
    Topic::Publisher pub(topic);
    Raw raw(o);

    Child holder = arm_holder(o);
    Child publisher = stop_in_publish(o, 'A', "publish.before_release");
    require_exit(wait_stopped(publisher));
    release_holder(holder);
    require_exit(held_byte(holder) == static_cast<unsigned char>('A'));
    for (char c = 'B'; c <= 'E'; ++c) publish(pub, c);
    kill_child(holder);
    require_exit(topic.collect_garbage() >= 1);
    const uint32_t a = raw.parked_block();

    Topic::Subscriber consumer(topic, durable());
    Topic::ReadLoan loan;
    require_exit(take_one(consumer, loan) == 'B');
    loan.reset();

    Child flusher = take_on_signal(o, "pending.after_enqueue");
    const char go = 'g';
    require_exit(write(flusher.fd, &go, 1) == 1);
    require_exit(wait_stopped(flusher));
    kill_child(flusher);
    kill_child(publisher);

    auto* row = raw.find_row(1, shm_pubsub::detail::kPendingCommitted);
    ok &= expect_true(row != nullptr, tag, "row is not Committed");
    if (row != nullptr) {
      // Simulate the cell at pos having already been consumed (seq = pos + cap)
      // before recount_block(a) runs, while the Committed row still exists.
      auto& q = raw.region().groups[1].queue;
      const uint64_t pos = shm_pubsub::detail::pending_ticket_pos(row->ticket.load());
      // Drain C, D, E cleanly from raw queue head and consume pos so dequeue_pos == enqueue_pos.
      for (uint64_t p = q.dequeue_pos.load(); p <= pos; ++p) {
        q.cell(p).sequence.store(p + Topic::kQueueCapacity, std::memory_order_release);
      }
      q.dequeue_pos.store(pos + 1, std::memory_order_release);
    }

    // Artificial white-box state isolating recount_block(); B..E are left for
    // the final recover(). Clear the dead flusher's kOpFlush activity so that
    // collect_garbage() runs only
    // recount_block(a) + flush_for_collect() without triggering full_repair,
    // letting us directly observe the conservative count before recover().
    for (uint32_t j = Topic::kMaxPublishers; j < Topic::kSlots; ++j) {
      if (shm_pubsub::detail::activity_op(raw.region().slots[j].activity.load()) ==
          shm_pubsub::detail::kOpFlush) {
        raw.region().slots[j].activity.store(shm_pubsub::detail::kOpIdle,
                                             std::memory_order_release);
      }
    }

    // collect_garbage() runs recount_block(a) while the Committed row sees
    // seq == pos + cap != pos + 1 -> recount_units() returns 1 (conservative),
    // keeping A out of the free list even though the queue scan saw 0 refs.
    // Then flush_for_collect() retires the Committed row.
    shm_pubsub::RecoveryReport rep;
    topic.collect_garbage(&rep);
    ok &= expect_true(!rep.full_repair, tag, "unexpected full_repair");
    ok &= expect_true(raw.occupied_rows() == 0, tag, "Committed row was not retired");
    ok &= refs_are(raw, a, 1, 0, 0, "conservative unit kept A out of free list");
    ok &= expect_true(raw.times_free(a) == 0, tag, "A freed early");

    // Full recover() now sees 0 queue refs and 0 rows, converging cleanly with 0 leaks.
    shm_pubsub::RecoveryReport full;
    const Status st = topic.recover(&full);
    ok &= expect_true(st == Status::kOk && full.inconsistencies == 0 &&
                          topic.snapshot().free_list_consistent &&
                          free_blocks(topic) == Topic::kBlockCount,
                      tag, shm_pubsub::to_string(st));
  }

  // Sub-case (b): bad ticket group -> `pending_ticket_group(a.ticket) != g` `return 1;`
  {
    const char* tag = "recount_committed_bad_ticket";
    ScopedName name(tag);
    const shm_pubsub::Options o = options_for(name);
    Topic topic(o);
    Topic::Publisher pub(topic);
    Raw raw(o);

    Child holder = arm_holder(o);
    Child publisher = stop_in_publish(o, 'A', "publish.before_release");
    require_exit(wait_stopped(publisher));
    release_holder(holder);
    require_exit(held_byte(holder) == static_cast<unsigned char>('A'));
    for (char c = 'B'; c <= 'E'; ++c) publish(pub, c);
    kill_child(holder);
    require_exit(topic.collect_garbage() >= 1);
    const uint32_t a = raw.parked_block();

    Topic::Subscriber consumer(topic, durable());
    Topic::ReadLoan loan;
    require_exit(take_one(consumer, loan) == 'B');
    loan.reset();

    Child flusher = take_on_signal(o, "pending.after_enqueue");
    const char go = 'g';
    require_exit(write(flusher.fd, &go, 1) == 1);
    require_exit(wait_stopped(flusher));
    kill_child(flusher);
    kill_child(publisher);

    auto* row = raw.find_row(1, shm_pubsub::detail::kPendingCommitted);
    ok &= expect_true(row != nullptr, tag, "row is not Committed");
    if (row != nullptr) {
      const uint64_t pos = shm_pubsub::detail::pending_ticket_pos(row->ticket.load());
      // Corrupt ticket group to 2 while state group remains 1.
      row->ticket.store(shm_pubsub::detail::make_pending_ticket(2, pos), std::memory_order_release);
    }

    shm_pubsub::RecoveryReport rep;
    topic.collect_garbage(&rep);
    // recount_units() saw bad ticket group and returned 1 (plus 1 from the
    // committed queue cell = 2 > observed 1); recount_block() only decrements,
    // so units stay at 1 (never freed early) after the expected full
    // kReclaimWaitNs (100 ms) of retries, and the full repair triggered by
    // the unsettled recount reports kCorrupted while keeping the damaged row.
    ok &= expect_true(rep.full_repair && rep.full_repair_status == Status::kCorrupted, tag,
                      "expected full repair to report kCorrupted");
    ok &= refs_are(raw, a, 1, 0, 0, "conservative count kept A out of free list");
    ok &= expect_true(raw.times_free(a) == 0, tag, "A freed early");
    ok &= expect_true(raw.find_row(1, shm_pubsub::detail::kPendingCommitted) != nullptr, tag,
                      "damaged row was retired");

    shm_pubsub::RecoveryReport full;
    const Status st = topic.recover(&full);
    ok &= expect_true(st == Status::kCorrupted && full.inconsistencies >= 1, tag,
                      shm_pubsub::to_string(st));
    ok &= expect_true(raw.times_free(a) == 0, tag, "A freed by corrupted recover");
  }

  return ok;
}

// End-to-end dead-commit recount (slotless collect_garbage() flusher dies at
// pending.after_enqueue after committing A's cell while a publisher also died
// mid-publish on A). collect_garbage() recounts A while the Committed row is
// live, flushes the row, and runs the pending repair cleanly: A is neither
// freed early nor leaked, and every message payload is delivered intact.
bool recount_after_dead_commit() {
  const char* tag = "recount_after_dead_commit";
  ScopedName name(tag);
  const shm_pubsub::Options o = options_for(name);
  Topic topic(o);
  Topic::Publisher pub(topic);
  Raw raw(o);

  Child holder = arm_holder(o);
  Child publisher = stop_in_publish(o, 'A', "publish.before_release");
  require_exit(wait_stopped(publisher));
  release_holder(holder);
  require_exit(held_byte(holder) == static_cast<unsigned char>('A'));
  for (char c = 'B'; c <= 'E'; ++c) publish(pub, c);
  require_exit(topic.snapshot().group(1)->queue_depth == Topic::kQueueCapacity);
  kill_child(holder);
  require_exit(topic.collect_garbage() >= 1);
  const uint32_t a = raw.parked_block();
  bool ok = refs_are(raw, a, 1, 1, 0, "parked with dead publisher bit");

  Topic::Subscriber consumer(topic, durable());
  Topic::ReadLoan loan;
  require_exit(take_one(consumer, loan) == 'B');
  loan.reset();

  // Slotless collect_garbage() commits A's cell and dies at pending.after_enqueue.
  Child flusher = stop_in_collect(o, "pending.after_enqueue");
  require_exit(wait_stopped(flusher));
  kill_child(flusher);
  kill_child(publisher);

  ok &= expect_true(raw.find_row(1, shm_pubsub::detail::kPendingCommitted) != nullptr, tag,
                    "row is not Committed");
  ok &= refs_are(raw, a, 1, 1, 0, "committed with dead publisher bit");
  ok &= expect_true(raw.times_free(a) == 0, tag, "freed before collect");

  // collect_garbage() reclaims publisher (recount_block -> recount_units on
  // Committed row), flushes the Committed row, and clears repair_pending.
  shm_pubsub::RecoveryReport rep;
  topic.collect_garbage(&rep);
  ok &= expect_true(rep.blocks_recounted == 1 && rep.states_repaired == 0 && rep.orphans_freed == 0,
                    tag, "local recount did not count the committed block correctly");
  ok &= expect_true(raw.occupied_rows() == 0, tag, "Committed row survived collect");
  ok &= expect_true(raw.region().repair_pending.load() == 0, tag, "repair_pending remained set");
  ok &= refs_are(raw, a, 1, 0, 0, "exact refcount 1 after dead-commit recount");
  ok &= expect_true(raw.times_free(a) == 0, tag, "block freed early");

  const std::string got = drain_all(consumer);
  ok &= expect_true(got == "CDEA", tag, got.c_str());
  ok &= refs_are(raw, a, 0, 0, 1, "released after drain");
  ok &= recover_fixes(topic, 0, 0, tag);
  ok &= free_blocks(topic) == Topic::kBlockCount;
  return ok;
}

// S7 row: a reclaimer dies at pending.after_arm, before forget_loan(). The row
// is Armed and owns the unit, and the dead member's loan table still names A.
// The next reclamation clears the residual loan without delivering A twice.
bool park_crash_after_arm() {
  ScopedName name("pending_park_after_arm");
  const shm_pubsub::Options o = options_for(name);
  Topic topic(o);
  Topic::Publisher pub(topic);
  Raw raw(o);
  Child holder = arm_holder(o);
  publish(pub, 'A');
  release_holder(holder);
  require_exit(held_byte(holder) == static_cast<unsigned char>('A'));
  const std::string backlog = fill_queue(pub);
  kill_child(holder);

  Child reclaimer = stop_in_collect(o, "pending.after_arm");
  require_exit(wait_stopped(reclaimer));
  kill_child(reclaimer);

  auto* row = raw.row();
  bool ok = row != nullptr && shm_pubsub::detail::pending_phase(row->state.load()) ==
                                  shm_pubsub::detail::kPendingArmed;
  const uint32_t a = row != nullptr ? shm_pubsub::detail::cell_block(row->cell.load()) : 0;
  ok &= refs_are(raw, a, 1, 0, 0, "after_arm");
  uint32_t loan_slot = 0;
  ok &= expect_true(raw.loan_names(a, loan_slot), "after_arm", "the residual loan is gone");
  ok &= expect_true(
      shm_pubsub::detail::lifecycle_state(raw.region().slots[loan_slot].lifecycle.load()) ==
          shm_pubsub::detail::kSlotReclaiming,
      "after_arm", "the dead member's slot was freed");
  ok &= expect_true(topic.snapshot().group(1)->queue_depth == Topic::kQueueCapacity, "after_arm",
                    "queue depth changed");

  topic.collect_garbage();
  ok &= expect_true(!raw.loan_names(a, loan_slot), "after_arm", "the residual loan stayed");
  ok &= refs_are(raw, a, 1, 0, 0, "next collect");
  ok &= expect_true(raw.find_row(1, shm_pubsub::detail::kPendingArmed) != nullptr, "after_arm",
                    "the Armed row changed");

  Topic::Subscriber sub(topic, durable());
  std::string got;
  for (;;) {
    Topic::ReadLoan loan;
    if (sub.take(loan) != Status::kOk) break;
    got.push_back(*loan.data());
    loan.reset();
  }
  ok &= expect_true(got == "BCDEA", "after_arm", got.c_str());
  ok &= expect_true(topic.snapshot().group(1)->redelivered == 1, "after_arm", "redelivered");
  ok &= refs_are(raw, a, 0, 0, 1, "drained");
  ok &= recover_fixes(topic, 0, 0, "after_arm");
  ok &= free_blocks(topic) == Topic::kBlockCount;
  return ok;
}

// S7 row: a discarder dies at pending.before_discard, leaving the non-durable
// group's Armed row and its unit in place. The next discarder clears the row
// and counts the discard once; the new non-durable member receives no old
// message.
bool park_crash_before_discard() {
  ScopedName name("pending_park_before_discard");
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
  uint32_t loan_slot = 0;
  bool ok = expect_true(!raw.loan_names(a, loan_slot), "before_discard", "a parked row has a loan");
  ok &= refs_are(raw, a, 1, 0, 0, "parked");

  Child member = arm_holder(o, non_durable());
  kill_child(member);
  Child first = stop_in_collect(o, "pending.before_discard");
  require_exit(wait_stopped(first));
  auto* row = raw.row();
  ok &= expect_true(row != nullptr && shm_pubsub::detail::pending_phase(row->state.load()) ==
                                          shm_pubsub::detail::kPendingArmed,
                    "before_discard", "the row is not Armed");
  ok &= expect_true(raw.parked_block() == a, "before_discard", "the row names another block");
  ok &= refs_are(raw, a, 1, 0, 0, "stopped discarder");
  const uint64_t before = topic.snapshot().group(1)->discarded;

  kill_child(first);
  Child second_member = arm_holder(o, non_durable());
  kill_child(second_member);
  topic.collect_garbage();
  ok &= expect_true(raw.row() == nullptr && raw.tagged_rows() == 0, "before_discard",
                    "the row survived");
  const uint64_t after = topic.snapshot().group(1)->discarded;
  if (after != before + 1) {
    std::fprintf(stderr, "  before_discard: discarded=%llu expected=%llu\n",
                 static_cast<unsigned long long>(after),
                 static_cast<unsigned long long>(before + 1));
    ok = false;
  }
  ok &= refs_are(raw, a, 0, 0, 1, "discarded");

  Topic::Subscriber fresh(topic, non_durable());
  Topic::ReadLoan loan;
  ok &= expect_true(fresh.take(loan) == Status::kWouldBlock, "before_discard", "old message");
  publish(pub, 'Z');
  ok &= expect_true(take_one(fresh, loan) == 'Z', "before_discard", "Z not received");
  loan.reset();
  ok &= expect_true(fresh.take(loan) == Status::kWouldBlock, "before_discard", "extra message");
  ok &= recover_fixes(topic, 0, 0, "before_discard");
  ok &= free_blocks(topic) == Topic::kBlockCount;
  return ok;
}

// S7 row: the first reclaimer dies at pending.after_publish (Published row,
// holder bit still set). A cell is freed, the second reclaimer rolls the row
// back to Empty in resume_parks() and dies in requeue_held() after enqueueing
// A: the row is Empty, the holder bit and the loan remain, and A has one
// queue-unit. The next reclamation redelivers the hold, giving two copies.
bool park_crash_after_resume_parks() {
  ScopedName name("pending_park_after_resume");
  const shm_pubsub::Options o = options_for(name);
  Topic topic(o);
  Topic::Publisher pub(topic);
  Raw raw(o);
  Child holder = arm_holder(o);
  publish(pub, 'A');
  release_holder(holder);
  require_exit(held_byte(holder) == static_cast<unsigned char>('A'));
  const std::string backlog = fill_queue(pub);
  // The consumer exists before the holder dies: constructing an endpoint
  // after the death would reclaim the dead member's slot itself.
  Topic::Subscriber consumer(topic, durable());
  kill_child(holder);

  Child r1 = stop_in_collect(o, "pending.after_publish");
  require_exit(wait_stopped(r1));
  kill_child(r1);
  auto* row = raw.row();
  bool ok = row != nullptr && shm_pubsub::detail::pending_phase(row->state.load()) ==
                                  shm_pubsub::detail::kPendingPublished;
  const uint32_t a = row != nullptr ? shm_pubsub::detail::cell_block(row->cell.load()) : 0;
  const uint32_t owner = row != nullptr ? shm_pubsub::detail::pending_owner(row->state.load()) : 0;
  ok &= refs_are(raw, a, 0, 1, 0, "published");
  uint32_t loan_slot = 0;
  ok &= expect_true(raw.loan_names(a, loan_slot) && loan_slot == owner, "after_resume",
                    "the hold lost its loan");

  {
    Topic::ReadLoan loan;
    require_exit(take_one(consumer, loan) == 'B');
  }
  Child r2 = stop_in_collect(o, "redeliver.after_enqueue");
  require_exit(wait_stopped(r2));
  kill_child(r2);

  ok &= expect_true(raw.row() == nullptr && raw.tagged_rows() == 0, "after_resume",
                    "the row was not rolled back to Empty");
  ok &= refs_are(raw, a, 1, 1, 0, "resumed hold requeued");
  ok &= expect_true(raw.holders(a) == (1ULL << owner), "after_resume", "wrong holder bit");
  ok &= expect_true(raw.loan_names(a, loan_slot) && loan_slot == owner, "after_resume",
                    "the loan is gone");
  ok &= expect_true(topic.snapshot().group(1)->queue_depth == Topic::kQueueCapacity, "after_resume",
                    "queue depth");

  topic.collect_garbage();
  ok &= expect_true(raw.find_row(1, shm_pubsub::detail::kPendingArmed) != nullptr, "after_resume",
                    "the hold was not parked");
  ok &= refs_are(raw, a, 2, 0, 0, "parked again");

  Topic::Subscriber sub(topic, durable());
  std::string got;
  std::vector<uint32_t> deliveries;
  for (;;) {
    Topic::ReadLoan loan;
    if (sub.take(loan) != Status::kOk) break;
    got.push_back(*loan.data());
    if (*loan.data() == 'A') deliveries.push_back(loan.delivery_count());
    loan.reset();
  }
  ok &= expect_true(got == "CDEAA", "after_resume", got.c_str());
  ok &= expect_true(deliveries.size() == 2 && deliveries[0] == 2 && deliveries[1] == 2,
                    "after_resume", "delivery counts");
  ok &= expect_true(topic.snapshot().group(1)->redelivered == 1, "after_resume", "redelivered");
  ok &= refs_are(raw, a, 0, 0, 1, "drained");
  ok &= recover_fixes(topic, 0, 0, "after_resume");
  ok &= free_blocks(topic) == Topic::kBlockCount;
  return ok;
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
    {"late_flusher_leaves_no_reference", late_flusher_leaves_no_reference, nullptr},
    {"late_temp_ref_on_free_block", late_temp_ref_on_free_block, nullptr},
    {"crash_after_pending_cell_clear", crash_after_pending_cell_clear, nullptr},
    {"crash_after_pending_cell_clear_held", crash_after_pending_cell_clear_held, nullptr},
    {"crash_after_pending_cell_clear_released", crash_after_pending_cell_clear_released, nullptr},
    {"discard_counts_once", discard_counts_once, nullptr},
    {"cross_generation_row_reuse", cross_generation_row_reuse, nullptr},
    {"pending_state_encoding", pending_state_encoding, nullptr},
    {"row_reuse_stress", row_reuse_stress, nullptr},
    {"park_crash_then_room", park_crash_then_room, nullptr},
    {"parked_claim_order_converges", parked_claim_order_converges_dead, nullptr},
    {"parked_claim_order_converges_live", parked_claim_order_converges_live, nullptr},
    {"park_claimed_counts_zero_acct_claim", park_claimed_counts_zero_acct_claim, nullptr},
    {"park_claimed_counts_zero_acct_cell", park_claimed_counts_zero_acct_cell, nullptr},
    {"park_claimed_counts_zero_recount_claim", park_claimed_counts_zero_recount_claim, nullptr},
    {"park_claimed_counts_zero_recount_cell", park_claimed_counts_zero_recount_cell, nullptr},
    {"damage_resolve_queues_corrupted", damage_resolve_queues_corrupted, nullptr},
    {"damage_repair_before_commit", damage_repair_before_commit, nullptr},
    {"damage_committed_row_beyond_enqueue_pos", damage_committed_row_beyond_enqueue_pos, nullptr},
    {"damage_committed_row_invalid_block_committed", damage_committed_row_invalid_block_committed,
     nullptr},
    {"damage_committed_row_invalid_block_consumed", damage_committed_row_invalid_block_consumed,
     nullptr},
    {"nondurable_discard_keeps_damaged_row", nondurable_discard_keeps_damaged_row, nullptr},
    {"queued_then_full_wakes", queued_then_full_wakes, nullptr},
    {"queued_then_full_wakes_take", queued_then_full_wakes_take, nullptr},
    {"reclaim_pin_timeout_wakes", reclaim_pin_timeout_wakes, nullptr},
    {"reclaim_pin_timeout_wakes_isolation", reclaim_pin_timeout_wakes_isolation, nullptr},
    {"damage_armed_row_invalid_block", damage_armed_row_invalid_block, nullptr},
    {"damage_flushing_row_invalid_block", damage_flushing_row_invalid_block, nullptr},
    {"damage_nondurable_parked_row_stays", damage_nondurable_parked_row_stays, nullptr},
    {"damage_row_does_not_block_healthy_row", damage_row_does_not_block_healthy_row, nullptr},
    {"damage_take_writes_nothing", damage_take_writes_nothing, nullptr},
    {"wake_reclaim_after_tombstone", wake_reclaim_after_tombstone, nullptr},
    {"wake_recovery_compensates", wake_recovery_compensates, nullptr},
    {"hole_wake_repair", hole_wake_repair, nullptr},
    {"hole_wake_filler_dies", hole_wake_filler_dies, nullptr},
    {"takeover_after_match_with_room", takeover_after_match_with_room, nullptr},
    {"takeover_after_match_queue_full", takeover_after_match_queue_full, nullptr},
    {"collect_alone_reclaims_cell_clear_crash", collect_alone_reclaims_cell_clear_crash, nullptr},
    {"recover_during_live_finish", recover_during_live_finish, nullptr},
    {"recover_keeps_live_take_flush", recover_keeps_live_take_flush, nullptr},
    {"recover_keeps_live_collect_flush", recover_keeps_live_collect_flush, nullptr},
    {"collect_alone_after_dead_take_flush", collect_alone_after_dead_take_flush, nullptr},
    {"collect_alone_after_dead_collect_flush", collect_alone_after_dead_collect_flush, nullptr},
    {"collect_alone_after_dead_recover_flush", collect_alone_after_dead_recover_flush, nullptr},
    {"live_collect_flush_keeps_its_cell", live_collect_flush_keeps_its_cell, nullptr},
    {"recover_repairs_after_lost_cas", recover_repairs_after_lost_cas, nullptr},
    {"recover_reports_unfinished_repair", recover_reports_unfinished_repair, nullptr},
    {"request_during_recovery_survives", request_during_recovery_survives, nullptr},
    {"collect_alone_after_dead_recovery", collect_alone_after_dead_recovery, nullptr},
    {"recover_reports_referenced_free_block", recover_reports_referenced_free_block, nullptr},
    {"collect_reclaims_dead_publisher_during_live_flush",
     collect_reclaims_dead_publisher_during_live_flush, nullptr},
    {"recount_skips_flush_started_after_gate", recount_skips_flush_started_after_gate, nullptr},
    {"recover_reports_unreadable_queue_positions", recover_reports_unreadable_queue_positions,
     nullptr},
    {"nondurable_commit_hole_after_commit", nondurable_commit_hole_after_commit, nullptr},
    {"nondurable_commit_hole_after_enqueue", nondurable_commit_hole_after_enqueue, nullptr},
    {"committed_consumed_repair", committed_consumed_repair, nullptr},
    {"same_queue_two_copies", same_queue_two_copies, nullptr},
    {"repair_restores_mark_wakes", repair_restores_mark_wakes, nullptr},
    {"full_rollback_wakes", full_rollback_wakes, nullptr},
    {"recount_during_commit_hole_take", recount_during_commit_hole_take, nullptr},
    {"recount_during_commit_hole_collect", recount_during_commit_hole_collect, nullptr},
    {"recount_committed_stably_committed", recount_committed_stably_committed, nullptr},
    {"recount_committed_consumed_and_bad_ticket", recount_committed_consumed_and_bad_ticket,
     nullptr},
    {"recount_after_dead_commit", recount_after_dead_commit, nullptr},
    {"park_crash_after_arm", park_crash_after_arm, nullptr},
    {"park_crash_before_discard", park_crash_before_discard, nullptr},
    {"park_crash_after_resume_parks", park_crash_after_resume_parks, nullptr},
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
    if (argc > 2 && std::strcmp(argv[1], "--case") == 0) {
      for (const Case& c : kCases) {
        if (std::strcmp(c.name, argv[2]) != 0) continue;
        run_case(c);
        return finish("pending_once_test");
      }
      std::fprintf(stderr, "pending_once_test: unknown case %s\n", argv[2]);
      return 2;
    }
    std::fprintf(stderr, "usage: pending_once_test [--case NAME]\n");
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
