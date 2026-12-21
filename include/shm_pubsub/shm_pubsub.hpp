#ifndef SHM_PUBSUB_SHM_PUBSUB_HPP_
#define SHM_PUBSUB_SHM_PUBSUB_HPP_

#include <fcntl.h>
#include <sys/mman.h>
#include <sys/stat.h>
#include <unistd.h>

#include <algorithm>
#include <atomic>
#include <cerrno>
#include <chrono>
#include <climits>
#include <cstdint>
#include <cstdio>
#include <cstring>
#include <mutex>
#include <new>
#include <stdexcept>
#include <string>
#include <system_error>
#include <thread>
#include <vector>

#include "shm_pubsub/detail/fault_injection.hpp"
#include "shm_pubsub/detail/layout.hpp"
#include "shm_pubsub/detail/platform.hpp"
#include "shm_pubsub/status.hpp"
#include "shm_pubsub/wait_set.hpp"

#define SHM_PUBSUB_VERSION_MAJOR 0
#define SHM_PUBSUB_VERSION_MINOR 4
#define SHM_PUBSUB_VERSION_PATCH 0

namespace shm_pubsub {

// Compile-time capacities. Derive from DefaultConfig and hide the members to
// change them; every process attached to a region must use the same values,
// which the region header verifies through a hash.
struct DefaultConfig {
  static constexpr uint32_t kBlockCount = 256;
  static constexpr uint32_t kBlockSize = 4096;  // includes a 64-byte header
  static constexpr uint32_t kQueueCapacity = 8;
  static constexpr uint32_t kMaxPublishers = 8;
  static constexpr uint32_t kMaxSubscribers = 16;
  static constexpr uint32_t kMaxGroups = 4;
  static constexpr uint32_t kMaxLoansPerPublisher = 2;
  static constexpr uint32_t kMaxLoansPerSubscriber = 2;
  static constexpr bool kTimestamps = true;  // stamp CLOCK_MONOTONIC on every publish
  // Optional second pool for payloads that do not fit kBlockSize. Loans pick
  // the smallest class that fits; the large class is outside the
  // no-exhaustion guarantee unless it alone meets kRequiredBlocks.
  static constexpr uint32_t kLargeBlockCount = 0;
  static constexpr uint32_t kLargeBlockSize = 0;
};

struct Options {
  std::string name = "/shm_pubsub";
  mode_t mode = 0660;
  bool unlink_on_destroy = false;
  std::chrono::milliseconds initialization_timeout{5000};
  // Endpoints that notice a symptom of a dead peer (a full or stalled queue,
  // an exhausted pool) run collect_garbage() themselves, at most once per
  // interval per process and only if no other thread is collecting.
  bool self_heal = true;
  std::chrono::microseconds self_heal_interval{10000};
  // How long a publish waits for room in a full kBlock group queue.
  std::chrono::milliseconds block_timeout{1000};
};

struct SubscriberOptions {
  uint32_t group = 0;  // 0: private queue (broadcast); 1..kMaxGroups: competing group
  Overflow overflow = Overflow::kDropNewest;
  // Group policy, fixed by the first member; later members must match.
  bool durable = false;  // keep the backlog when the last member leaves
  Delivery delivery = Delivery::kAtMostOnce;
  uint32_t max_deliveries = 0;  // 0: unlimited; otherwise at most 254
};

struct RecoveryReport {
  uint32_t slots_reclaimed = 0;
  uint32_t orphans_freed = 0;
  uint32_t states_repaired = 0;
  uint32_t holes_filled = 0;
  uint32_t cells_released = 0;
  uint32_t pins_cleared = 0;
  uint32_t members_cleared = 0;
  uint32_t blocks_recounted = 0;
  uint32_t inconsistencies = 0;
  // collect_garbage() only: local repair could not rule out a leaked block,
  // so it also ran recover(); `full_repair_status` is that call's result.
  bool full_repair = false;
  Status full_repair_status = Status::kOk;
};

template <class Config = DefaultConfig>
class Topic {
 public:
  static constexpr uint32_t kBlockCount = Config::kBlockCount;
  static constexpr uint32_t kBlockSize = Config::kBlockSize;
  static constexpr uint32_t kQueueCapacity = Config::kQueueCapacity;
  static constexpr uint32_t kMaxPublishers = Config::kMaxPublishers;
  static constexpr uint32_t kMaxSubscribers = Config::kMaxSubscribers;
  static constexpr uint32_t kMaxGroups = Config::kMaxGroups;
  static constexpr uint32_t kMaxLoansPerPublisher = Config::kMaxLoansPerPublisher;
  static constexpr uint32_t kMaxLoansPerSubscriber = Config::kMaxLoansPerSubscriber;
  static constexpr uint32_t kLoanEntries = detail::loan_entries<Config>();
  static constexpr uint32_t kSlots = kMaxPublishers + kMaxSubscribers;
  static constexpr size_t kMaxPayload = kBlockSize - sizeof(detail::BlockHeader);
  static constexpr uint32_t kLargeBlockCount = Config::kLargeBlockCount;
  static constexpr uint32_t kLargeBlockSize = Config::kLargeBlockSize;
  // Block ids at or above kBlockCount index the large class.
  static constexpr uint32_t kBlockIds = kBlockCount + kLargeBlockCount;
  static constexpr size_t kMaxLargePayload =
      kLargeBlockCount ? kLargeBlockSize - sizeof(detail::BlockHeader) : 0;
  // Every reference a block can have is bounded, so a pool of this size can
  // never be exhausted by slow or stalled subscribers.
  static constexpr uint64_t kRequiredBlocks =
      static_cast<uint64_t>(kMaxSubscribers + kMaxGroups) * kQueueCapacity +
      static_cast<uint64_t>(kMaxSubscribers) * kMaxLoansPerSubscriber +
      static_cast<uint64_t>(kMaxPublishers) * kMaxLoansPerPublisher;

  static_assert(sizeof(detail::RegionLayoutCheck<Config>) >= 1, "region layout check");
  static_assert(kBlockSize % 64 == 0 && kBlockSize > sizeof(detail::BlockHeader),
                "kBlockSize must be a multiple of 64 larger than the block header");
  static_assert(kBlockCount >= 1 && kBlockIds < detail::kNoBlock, "kBlockCount out of range");
  static_assert(kLargeBlockCount == 0 ||
                    (kLargeBlockSize % 64 == 0 && kLargeBlockSize > kBlockSize),
                "kLargeBlockSize must be a multiple of 64 larger than kBlockSize");
  static_assert(kMaxPublishers >= 1, "kMaxPublishers must be at least 1");
  static_assert(kMaxSubscribers >= 1, "kMaxSubscribers must be at least 1");
  static_assert(kSlots <= detail::kMaxHolderBits, "at most 56 endpoints per topic");
  static_assert(kMaxSubscribers + kMaxGroups <= detail::kMaxQueueRefs,
                "too many queues for the 8-bit queue reference count");
  static_assert(kSlots < detail::kMaintenanceByte, "lock bytes overlap");
  static_assert(kMaxGroups <= 64, "kMaxGroups must be at most 64");
  static_assert(kMaxGroups <= detail::kPendingGroupMask,
                "group id must fit in the pending state word");
  static_assert(kQueueCapacity < kBlockCount, "queue capacity must be smaller than the pool");
  static_assert(kMaxLoansPerPublisher >= 1 && kMaxLoansPerSubscriber >= 1,
                "endpoints need at least one loan");
  static_assert(kBlockCount >= kRequiredBlocks,
                "kBlockCount must cover (subscribers + groups) * queue capacity plus all loans");

  class Publisher;
  class Subscriber;

  class WriteLoan {
   public:
    WriteLoan() {}
    ~WriteLoan() { reset(); }
    WriteLoan(WriteLoan&& other) noexcept : owner_(other.owner_), id_(other.id_) {
      other.owner_ = nullptr;
    }
    WriteLoan& operator=(WriteLoan&& other) noexcept {
      if (this != &other) {
        reset();
        owner_ = other.owner_;
        id_ = other.id_;
        other.owner_ = nullptr;
      }
      return *this;
    }
    WriteLoan(const WriteLoan&) = delete;
    WriteLoan& operator=(const WriteLoan&) = delete;

    explicit operator bool() const { return owner_ != nullptr; }
    char* data() { return owner_ ? owner_->topic_->payload(id_) : nullptr; }
    size_t size() const { return owner_ ? owner_->topic_->header(id_).size : 0; }
    // Payload bytes this loan's block holds (depends on its size class).
    size_t capacity() const { return owner_ ? owner_->topic_->payload_capacity(id_) : 0; }
    bool resize(size_t size) {
      if (!owner_ || size == 0 || size > capacity()) return false;
      owner_->topic_->header(id_).size = static_cast<uint32_t>(size);
      return true;
    }
    void reset() {
      if (owner_) owner_->release_loan(id_);
      owner_ = nullptr;
    }

   private:
    friend class Topic;
    Publisher* owner_ = nullptr;
    uint32_t id_ = 0;
  };

  class ReadLoan {
   public:
    ReadLoan() {}
    ~ReadLoan() { reset(); }
    ReadLoan(ReadLoan&& other) noexcept
        : owner_(other.owner_), id_(other.id_), delivery_(other.delivery_) {
      other.owner_ = nullptr;
    }
    ReadLoan& operator=(ReadLoan&& other) noexcept {
      if (this != &other) {
        reset();
        owner_ = other.owner_;
        id_ = other.id_;
        delivery_ = other.delivery_;
        other.owner_ = nullptr;
      }
      return *this;
    }
    ReadLoan(const ReadLoan&) = delete;
    ReadLoan& operator=(const ReadLoan&) = delete;

    explicit operator bool() const { return owner_ != nullptr; }
    const char* data() const { return owner_ ? owner_->topic_->payload(id_) : nullptr; }
    size_t size() const { return owner_ ? owner_->topic_->header(id_).size : 0; }
    // Per-publisher sequence number; a gap means this reader missed messages.
    uint64_t sequence() const { return owner_ ? owner_->topic_->header(id_).sequence : 0; }
    // CLOCK_MONOTONIC time at publication.
    uint64_t timestamp_ns() const { return owner_ ? owner_->topic_->header(id_).timestamp_ns : 0; }
    uint32_t publisher_id() const { return owner_ ? owner_->topic_->header(id_).publisher : 0; }
    // 1 on the first delivery; higher when a group redelivered the message
    // after a member requeued it or died holding it.
    uint32_t delivery_count() const { return owner_ ? delivery_ : 0; }
    void reset() {
      if (owner_) owner_->release_loan(id_);
      owner_ = nullptr;
    }
    // Group members only: hands the message back to the group queue for
    // another delivery and consumes the loan. kDeadLettered: the group's
    // max_deliveries was reached, so the message was dropped (and the loan
    // consumed). kQueueFull: nothing changed; the loan is kept. A non-durable
    // loan taken in an incarnation that has since ended is discarded (counted
    // in GroupInfo::discarded) and kOk is returned; a durable loan is queued
    // for whatever incarnation is current.
    Status requeue() {
      if (!owner_) return Status::kInvalidArgument;
      const Status status = owner_->requeue_loan(id_, delivery_);
      if (status == Status::kOk || status == Status::kDeadLettered) owner_ = nullptr;
      return status;
    }

   private:
    friend class Topic;
    Subscriber* owner_ = nullptr;
    uint32_t id_ = 0;
    uint32_t delivery_ = 0;
  };

  // A publisher endpoint. Not thread-safe: use one per thread.
  class Publisher {
   public:
    explicit Publisher(Topic& topic) : topic_(&topic) {
      fd_ = topic.open_endpoint_fd();
      try {
        slot_ = topic.acquire_slot(fd_, 0, kMaxPublishers);
      } catch (...) {
        close(fd_);
        throw;
      }
      auto& s = topic.slot(slot_);
      s.pid.store(static_cast<uint32_t>(getpid()), std::memory_order_relaxed);
      s.stats.init();
      counter_ = topic.activate(slot_);
      SHM_PUBSUB_FAULT_POINT("endpoint.after_construct");
    }
    ~Publisher() {
      SHM_PUBSUB_FAULT_POINT("endpoint.before_destroy");
      topic_->reclaim_slot(slot_, nullptr, kReclaimWaitNs, true, nullptr);
      close(fd_);
    }
    Publisher(const Publisher&) = delete;
    Publisher& operator=(const Publisher&) = delete;

    Status loan(size_t size, WriteLoan& out) {
      if (out || size == 0) return Status::kInvalidArgument;
      if (size > max_payload_size()) return Status::kMessageTooLarge;
      if (held_ >= kMaxLoansPerPublisher) return Status::kLoanLimit;
      uint32_t id;
      if (!try_loan(size, id)) {
        if (topic_->options_.self_heal) {
          topic_->heal_pool();
          if (!try_loan(size, id)) return Status::kPoolExhausted;
        } else {
          topic_->collect_garbage();
          if (!try_loan(size, id)) {
            topic_->recover(nullptr);
            if (!try_loan(size, id)) return Status::kPoolExhausted;
          }
        }
      }
      out.owner_ = this;
      out.id_ = id;
      return Status::kOk;
    }

    // Consumes the loan whenever it belongs to this publisher.
    PublishResult publish(WriteLoan&& sample) {
      if (sample.owner_ != this) {
        PublishResult r = {Status::kInvalidArgument, 0, 0, 0};
        return r;
      }
      const uint32_t id = sample.id_;
      sample.owner_ = nullptr;
      return publish_ids(&id, 1, topic_->options_.block_timeout);
    }
    // As publish(), waiting at most `timeout` for room in full kBlock group
    // queues; the status is kTimedOut if any of them stayed full.
    PublishResult publish(WriteLoan&& sample, std::chrono::milliseconds timeout) {
      if (sample.owner_ != this || timeout.count() < 0) {
        PublishResult r = {Status::kInvalidArgument, 0, 0, 0};
        return r;
      }
      const uint32_t id = sample.id_;
      sample.owner_ = nullptr;
      return publish_ids(&id, 1, timeout);
    }

    // Publishes up to kMaxLoansPerPublisher loans in order with one pin pass,
    // one fence and at most one wake-up per queue. Counts in the result are
    // summed over the messages. Nothing is consumed unless every loan
    // belongs to this publisher.
    PublishResult publish(WriteLoan* samples, size_t count) {
      PublishResult r = {Status::kInvalidArgument, 0, 0, 0};
      if (!samples || count == 0 || count > kMaxLoansPerPublisher) return r;
      uint32_t ids[kMaxLoansPerPublisher];
      for (size_t k = 0; k < count; ++k) {
        if (samples[k].owner_ != this) return r;
        for (size_t m = 0; m < k; ++m) {
          if (samples[m].id_ == samples[k].id_) return r;
        }
        ids[k] = samples[k].id_;
      }
      for (size_t k = 0; k < count; ++k) samples[k].owner_ = nullptr;
      return publish_ids(ids, count, topic_->options_.block_timeout);
    }
    PublishResult publish_copy(const void* data, size_t size) {
      PublishResult r = {Status::kInvalidArgument, 0, 0, 0};
      if (!data || size == 0) return r;
      if (size > max_payload_size()) {
        r.status = Status::kMessageTooLarge;
        return r;
      }
      if (!topic_->has_targets()) {
        r.status = Status::kNoSubscribers;
        return r;
      }
      WriteLoan sample;
      const Status status = loan(size, sample);
      if (status != Status::kOk) {
        r.status = status;
        return r;
      }
      std::memcpy(sample.data(), data, size);
      return publish(std::move(sample));
    }

    uint32_t slot() const { return slot_; }

   private:
    friend class Topic;

    void begin(uint32_t op, uint32_t id) {
      // A release of a loan this slot already holds is not a new admission.
      // It still publishes activity so recovery sees the slot busy.
      if (op == detail::kOpRelease) {
        topic_->begin_activity(slot_, counter_, op, id);
      } else {
        topic_->begin_admitted(slot_, counter_, op, id);
      }
    }
    void end() { topic_->end_activity(slot_, counter_); }

    PublishResult publish_ids(const uint32_t* ids, size_t count,
                              std::chrono::milliseconds timeout) {
      PublishResult r = {Status::kOk, 0, 0, 0};
      auto& slot = topic_->slot(slot_);
      uint64_t seq = slot.next_sequence.load(std::memory_order_relaxed);
      const uint64_t now = Config::kTimestamps ? detail::monotonic_ns() : 0;
      for (size_t k = 0; k < count; ++k) {
        detail::BlockHeader& h = topic_->header(ids[k]);
        h.sequence = seq++;
        h.timestamp_ns = now;
        h.publisher = slot_;
      }
      slot.next_sequence.store(seq, std::memory_order_relaxed);

      uint64_t targets = 0;
      for (uint32_t j = kMaxPublishers; j < kSlots; ++j) {
        const auto& s = topic_->slot(j);
        if (detail::lifecycle_state(s.lifecycle.load(std::memory_order_relaxed)) ==
                detail::kSlotActive &&
            s.subscribed.load(std::memory_order_relaxed) &&
            s.group.load(std::memory_order_relaxed) == 0) {
          targets |= member_bit(j);
        }
      }
      // The recheck below may filter every target out; the pins announced
      // here still have to be cleared, or reclaimers wait on them forever.
      const uint64_t announced = targets;
      if (targets) {
        slot.pinned.store(targets, std::memory_order_relaxed);
        // Pairs with the fence in reclaim_slot(): either this publisher sees
        // the slot leave ACTIVE, or the reclaimer sees its pin and waits.
        std::atomic_thread_fence(std::memory_order_seq_cst);
        for (uint64_t pending = targets; pending; pending &= pending - 1) {
          const uint32_t j = kMaxPublishers + static_cast<uint32_t>(__builtin_ctzll(pending));
          const auto& s = topic_->slot(j);
          if (detail::lifecycle_state(s.lifecycle.load(std::memory_order_acquire)) !=
                  detail::kSlotActive ||
              !s.subscribed.load(std::memory_order_acquire) ||
              s.group.load(std::memory_order_relaxed) != 0) {
            targets &= ~member_bit(j);
          }
        }
      }
      uint64_t woken = 0;
      uint32_t group_wakes[kMaxGroups + 1] = {};
      // Per kBlock group, the first message that found its queue full; it
      // and every later message wait for room after this pass, in order.
      size_t blocked_from[kMaxGroups + 1];
      // The incarnation counter each group was targeted with; later messages of
      // a blocked group stay bound to the incarnation the first one saw.
      uint64_t blocked_seen[kMaxGroups + 1] = {};
      for (uint32_t g = 0; g <= kMaxGroups; ++g) blocked_from[g] = count;
      bool any_blocked = false;
      for (size_t k = 0; k < count; ++k) {
        const uint32_t id = ids[k];
        begin(detail::kOpPublish, id);
        for (uint64_t pending = targets; pending; pending &= pending - 1) {
          const uint32_t j = kMaxPublishers + static_cast<uint32_t>(__builtin_ctzll(pending));
          auto& s = topic_->slot(j);
          ++r.targets;
          const Overflow overflow =
              static_cast<Overflow>(s.overflow.load(std::memory_order_relaxed));
          if (deliver(s.queue, id, overflow, s.stats.dropped_newest, s.stats.dropped_oldest, r) ==
              kQueued) {
            ++r.delivered;
            woken |= member_bit(j);
          }
        }
        for (uint32_t g = 1; g <= kMaxGroups; ++g) {
          auto& group = topic_->group(g);
          if (blocked_from[g] < k) continue;
          const Incarnation seen = topic_->load_incarnation(group);
          if (!members_of(seen.membership)) continue;
          const Overflow overflow = static_cast<Overflow>(
              detail::policy_overflow(group.policy.load(std::memory_order_relaxed)));
          const Outcome outcome = deliver(group.queue, id, overflow, group.dropped_newest,
                                          group.dropped_oldest, r, &group, seen.epoch);
          // A withdrawn message found the group's incarnation over: it had no
          // members to offer the message to.
          if (outcome == kWithdrawn) continue;
          ++r.targets;
          if (outcome == kQueued) {
            ++r.delivered;
            ++group_wakes[g];
          } else if (overflow == Overflow::kBlock) {
            blocked_from[g] = k;
            blocked_seen[g] = seen.epoch;
            any_blocked = true;
          }
        }
        SHM_PUBSUB_FAULT_POINT("publish.before_release");
        // A message still owed to a blocked group stays loaned until then.
        if (!any_blocked) drop_own(id);
        end();
      }
      if (announced) slot.pinned.store(0, std::memory_order_release);
      held_ -= static_cast<uint32_t>(count);
      slot.stats.held_loans.store(held_, std::memory_order_relaxed);
      // Pairs with the fence in wait_take(): either the waiter sees the
      // queued cell, or this load sees the waiter and wakes it.
      std::atomic_thread_fence(std::memory_order_seq_cst);
      for (uint64_t pending = woken; pending; pending &= pending - 1) {
        const uint32_t j = kMaxPublishers + static_cast<uint32_t>(__builtin_ctzll(pending));
        wake(topic_->slot(j).queue.wake, INT_MAX);
      }
      for (uint32_t g = 1; g <= kMaxGroups; ++g) {
        if (group_wakes[g]) wake(topic_->group(g).queue.wake, static_cast<int>(group_wakes[g]));
      }
      const bool timed_out =
          any_blocked && !publish_blocked(ids, count, blocked_from, blocked_seen, timeout, r);
      slot.stats.published.store(slot.stats.published.load(std::memory_order_relaxed) + count,
                                 std::memory_order_relaxed);
      // A queue that stays full may be stuck behind a dead endpoint's cell.
      if (r.delivered < r.targets) topic_->heal(false);
      if (timed_out) {
        r.status = Status::kTimedOut;
      } else if (r.targets == 0) {
        r.status = Status::kNoSubscribers;
      } else if (r.delivered == 0) {
        r.status = Status::kQueueFull;
      } else if (r.delivered < r.targets) {
        r.status = Status::kPartial;
      }
      return r;
    }

    // Runs outside any operation and without pins, so a sleeping publisher
    // holds up neither repair nor reclamation; only its loans stay held.
    // Returns false if some group stayed full until the deadline.
    bool publish_blocked(const uint32_t* ids, size_t count, const size_t* blocked_from,
                         const uint64_t* blocked_seen, std::chrono::milliseconds timeout,
                         PublishResult& r) {
      const uint64_t deadline =
          detail::monotonic_ns() + static_cast<uint64_t>(timeout.count()) * 1000000ULL;
      bool all = true;
      Blocking state[kMaxGroups + 1];
      for (uint32_t g = 0; g <= kMaxGroups; ++g) state[g] = kBlockDelivered;
      size_t first = count;
      for (uint32_t g = 1; g <= kMaxGroups; ++g) first = std::min(first, blocked_from[g]);
      for (size_t k = first; k < count; ++k) {
        const uint32_t id = ids[k];
        for (uint32_t g = 1; g <= kMaxGroups; ++g) {
          if (blocked_from[g] > k) continue;
          // The group's incarnation ended: like a withdrawn message, the
          // rest are not offered to anyone and the group is no target.
          if (state[g] == kBlockEnded) continue;
          auto& group = topic_->group(g);
          if (state[g] == kBlockDelivered) {
            state[g] = deliver_blocking(group, id, blocked_seen[g], deadline);
          }
          if (state[g] == kBlockEnded) {
            if (blocked_from[g] == k) --r.targets;
            continue;
          }
          if (blocked_from[g] < k) ++r.targets;
          if (state[g] == kBlockDelivered) {
            ++r.delivered;
          } else {
            all = false;
            group.dropped_newest.fetch_add(1, std::memory_order_relaxed);
          }
        }
        begin(detail::kOpRelease, id);
        drop_own(id);
        end();
      }
      return all;
    }

    enum Blocking { kBlockDelivered, kBlockTimedOut, kBlockEnded };

    // Gives up once the incarnation `seen` names has ended: the message was
    // published to that incarnation only. The close wakes this wait.
    Blocking deliver_blocking(detail::GroupRecord<kQueueCapacity>& group, uint32_t id,
                              uint64_t seen, uint64_t deadline) {
      detail::WakeWord& w = group.space;
      PublishResult ignored = {Status::kOk, 0, 0, 0};
      for (;;) {
        w.waiters.fetch_add(1, std::memory_order_seq_cst);
        // Pairs with the fence in wake_space(): either this
        // attempt sees the freed cell, or the consumer sees the waiter.
        std::atomic_thread_fence(std::memory_order_seq_cst);
        const uint32_t generation = w.generation.load(std::memory_order_acquire);
        begin(detail::kOpPublish, id);
        const Outcome outcome = deliver(group.queue, id, Overflow::kBlock, group.dropped_newest,
                                        group.dropped_oldest, ignored, &group, seen);
        end();
        const bool ok = outcome == kQueued;
        const uint64_t now = detail::monotonic_ns();
        const bool ended = outcome == kWithdrawn || !topic_->same_incarnation(group, seen);
        if (ok || now >= deadline || ended) {
          w.waiters.fetch_sub(1, std::memory_order_release);
          if (ok) {
            std::atomic_thread_fence(std::memory_order_seq_cst);
            wake(group.queue.wake, 1);
            return kBlockDelivered;
          }
          return ended ? kBlockEnded : kBlockTimedOut;
        }
        uint64_t sleep_ns = deadline - now;
        if (topic_->options_.self_heal) sleep_ns = std::min(sleep_ns, topic_->heal_interval_ns());
        const timespec relative = detail::to_timespec(sleep_ns);
        detail::futex_wait(&w.generation, generation, &relative);
        w.waiters.fetch_sub(1, std::memory_order_release);
        topic_->heal(false);
      }
    }

    static void wake(detail::WakeWord& w, int count) {
      if (w.waiters.load(std::memory_order_relaxed) == 0) return;
      w.generation.fetch_add(1, std::memory_order_release);
      detail::futex_wake(&w.generation, count);
    }

    bool try_loan(size_t size, uint32_t& id) {
      begin(detail::kOpLoan, detail::kNoBlock);
      if (!topic_->pop_free(size, id)) {
        end();
        return false;
      }
      SHM_PUBSUB_FAULT_POINT("loan.after_pop");
      topic_->record_loan(slot_, id, 0);
      detail::BlockHeader& h = topic_->header(id);
      topic_->store_block_state(id, slot_, 1ULL << slot_);
      h.size = static_cast<uint32_t>(size);
      h.publisher = slot_;
      SHM_PUBSUB_FAULT_POINT("loan.after_claim");
      end();
      ++held_;
      topic_->slot(slot_).stats.held_loans.store(held_, std::memory_order_relaxed);
      return true;
    }

    enum Outcome { kQueued, kNotQueued, kWithdrawn };

    // `group` is set for a group queue. `seen` is the incarnation counter the
    // publisher sampled when it chose the group as a target.
    template <class Queue>
    Outcome deliver(Queue& queue, uint32_t id, Overflow overflow,
                    std::atomic<uint64_t>& dropped_newest, std::atomic<uint64_t>& dropped_oldest,
                    PublishResult& r, detail::GroupRecord<kQueueCapacity>* group = nullptr,
                    uint64_t seen = 0) {
      topic_->add_block_state(id, slot_, detail::kQueueUnit);
      SHM_PUBSUB_FAULT_POINT("publish.after_ref");
      // Set once this publish evicted from a durable group: the eviction took
      // effect while the incarnation was open, so the message belongs to the
      // backlog from then on and is never withdrawn.
      bool bound = false;
      for (int attempt = 0;; ++attempt) {
        const GroupEnqueue queued = group && !bound
                                        ? topic_->enqueue_in_incarnation(*group, id, seen)
                                        : (queue.try_enqueue(id) ? kGroupQueued : kGroupFull);
        if (queued == kGroupQueued) {
          SHM_PUBSUB_FAULT_POINT("publish.after_enqueue");
          return kQueued;
        }
        if (queued == kGroupWithdrawn) {
          // This publisher still holds its own bit, so the count stays above 0.
          topic_->add_block_state(id, slot_, static_cast<uint64_t>(0) - detail::kQueueUnit);
          return kWithdrawn;
        }
        if (overflow == Overflow::kBlock) {
          // The caller retries once it is outside the operation.
          topic_->add_block_state(id, slot_, static_cast<uint64_t>(0) - detail::kQueueUnit);
          return kNotQueued;
        }
        if (overflow != Overflow::kDropOldest || attempt == 2) break;
        if (attempt == 0) topic_->mark_dropping(slot_);
        uint64_t pos = 0;
        uint32_t old = 0;
        const GroupEvict evict =
            group ? topic_->claim_oldest_in_incarnation(*group, seen, slot_, pos, old)
            : queue.try_claim(pos, old) ? kGroupEvicted
                                        : kGroupNothingToEvict;
        if (evict == kGroupEvictEnded) {
          if (bound) break;
          topic_->add_block_state(id, slot_, static_cast<uint64_t>(0) - detail::kQueueUnit);
          return kWithdrawn;
        }
        if (evict == kGroupEvicted) {
          old = old == detail::kTombstone ? old : detail::cell_block(old);
          SHM_PUBSUB_FAULT_POINT("drop_oldest.after_claim");
          // Release the cell before the reference: reclamation of a dead
          // subscriber treats an unreleased claimed cell as still referenced.
          queue.release(pos);
          SHM_PUBSUB_FAULT_POINT("drop_oldest.after_release_cell");
          if (group) {
            bound = detail::policy_durable(group->policy.load(std::memory_order_relaxed));
            // Readers may have slept on the marked head.
            std::atomic_thread_fence(std::memory_order_seq_cst);
            wake(queue.wake, INT_MAX);
          }
          // A tombstone is no message: evicting it drops nothing.
          if (old < kBlockIds) {
            topic_->release_bits(old, detail::kQueueUnit, slot_);
            dropped_oldest.fetch_add(1, std::memory_order_relaxed);
            ++r.dropped_oldest;
          }
        }
      }
      topic_->add_block_state(id, slot_, static_cast<uint64_t>(0) - detail::kQueueUnit);
      dropped_newest.fetch_add(1, std::memory_order_relaxed);
      return kNotQueued;
    }

    void release_loan(uint32_t id) {
      begin(detail::kOpRelease, id);
      drop_own(id);
      end();
      --held_;
      topic_->slot(slot_).stats.held_loans.store(held_, std::memory_order_relaxed);
    }

    void drop_own(uint32_t id) {
      topic_->release_bits(id, 1ULL << slot_, slot_);
      topic_->forget_loan(slot_, id);
    }

    Topic* topic_;
    int fd_ = -1;
    uint32_t slot_ = 0;
    uint32_t held_ = 0;
    uint64_t counter_ = 0;
  };

  // A subscriber endpoint. Not thread-safe except for stop(), which any
  // thread may call to cancel blocking calls.
  class Subscriber {
   public:
    explicit Subscriber(Topic& topic, const SubscriberOptions& options = SubscriberOptions())
        : topic_(&topic), group_(options.group) {
      if (options.group > kMaxGroups) throw std::invalid_argument("subscriber group out of range");
      if (!group_ && (options.overflow == Overflow::kBlock || options.durable ||
                      options.delivery != Delivery::kAtMostOnce || options.max_deliveries)) {
        throw std::invalid_argument("kBlock, durable, delivery and max_deliveries need a group");
      }
      if (options.max_deliveries > detail::kMaxDeliveryCount) {
        throw std::invalid_argument("max_deliveries out of range");
      }
      wakes_space_ = group_ && options.overflow == Overflow::kBlock;
      discards_stale_ = group_ && !options.durable;
      fd_ = topic.open_endpoint_fd();
      try {
        slot_ = topic.acquire_slot(fd_, kMaxPublishers, kSlots);
        // The policy is permanent once set, so a constructor that fails to
        // get a slot must not have set it. Until activate() the slot is still
        // FREE; closing the descriptor hands it back.
        if (group_) {
          topic.claim_group_policy(
              group_,
              detail::make_policy(static_cast<uint32_t>(options.overflow), options.durable,
                                  static_cast<uint32_t>(options.delivery), options.max_deliveries));
        }
      } catch (...) {
        close(fd_);
        throw;
      }
      auto& s = topic.slot(slot_);
      s.pid.store(static_cast<uint32_t>(getpid()), std::memory_order_relaxed);
      s.group.store(group_, std::memory_order_relaxed);
      s.overflow.store(static_cast<uint32_t>(options.overflow), std::memory_order_relaxed);
      s.stats.init();
      counter_ = topic.activate(slot_);
      subscribe();
      SHM_PUBSUB_FAULT_POINT("endpoint.after_construct");
    }
    ~Subscriber() {
      SHM_PUBSUB_FAULT_POINT("endpoint.before_destroy");
      stop();
      unsubscribe();
      topic_->reclaim_slot(slot_, nullptr, kReclaimWaitNs, true, nullptr);
      close(fd_);
    }
    Subscriber(const Subscriber&) = delete;
    Subscriber& operator=(const Subscriber&) = delete;

    void subscribe() {
      if (group_) stale_before_ = topic_->join_group(group_, slot_);
      topic_->slot(slot_).subscribed.store(1, std::memory_order_release);
      subscribed_ = true;
      SHM_PUBSUB_FAULT_POINT("subscribe.after_join");
    }
    // Leaving a group as its last member ends the group's incarnation; a
    // non-durable group discards its backlog.
    void unsubscribe() {
      topic_->slot(slot_).subscribed.store(0, std::memory_order_release);
      SHM_PUBSUB_FAULT_POINT("unsubscribe.before_leave");
      if (group_) {
        begin(detail::kOpLeave, detail::kNoBlock);
        topic_->leave_group(group_, member_bit(slot_), true, slot_);
        end();
      }
      subscribed_ = false;
    }

    // Cancels current and future blocking calls on this endpoint.
    void stop() {
      if (!running_.exchange(false)) return;
      detail::WakeWord& w = source().wake;
      w.generation.fetch_add(1, std::memory_order_release);
      detail::futex_wake(&w.generation, INT_MAX);
    }

    Status take(ReadLoan& out) {
      if (out) return Status::kInvalidArgument;
      if (!subscribed_) return Status::kNotSubscribed;
      if (held_ >= kMaxLoansPerSubscriber) return Status::kLoanLimit;
      // A dead member's hold may be parked off its slot while this queue is
      // full. This slot is the executor: the flush journals kOpRequeue before
      // it changes a row, and an empty scan writes nothing. collect_garbage()
      // that cannot lock a free subscriber slot leaves the row armed. The next
      // take() on this group, once a cell is free, continues it.
      if (group_) topic_->flush_pending(group_, slot_, &counter_);
      auto& queue = source();
      // An empty poll writes nothing, so idle busy-polling readers do not
      // keep recover() from observing a quiescent snapshot.
      if (!queue.head_ready()) {
        if (topic_->options_.self_heal) watch_stall(queue);
        return Status::kWouldBlock;
      }
      stalled_since_ = 0;
      begin(detail::kOpTake, detail::kNoBlock);
      for (;;) {
        uint64_t pos;
        uint32_t cell;
        if (!queue.try_claim(pos, cell)) {
          end();
          return Status::kWouldBlock;
        }
        SHM_PUBSUB_FAULT_POINT("take.after_claim");
        if (cell == detail::kTombstone) {
          queue.release(pos);
          if (wakes_space_) topic_->wake_space(group_);
          continue;
        }
        const uint32_t id = detail::cell_block(cell);
        if (id >= kBlockIds) {
          queue.release(pos);
          end();
          return Status::kCorrupted;
        }
        if (discards_stale_ && pos < stale_before_) {
          // Queued for an earlier incarnation of this non-durable group. The
          // cell is released before its reference is dropped, so a crash in
          // between leaks the block (the named block makes reclamation ask
          // for recover()) rather than letting queue resolution drop the
          // reference a second time.
          topic_->mark_block(slot_, id);
          SHM_PUBSUB_FAULT_POINT("take.stale_marked");
          queue.release(pos);
          SHM_PUBSUB_FAULT_POINT("take.stale_released");
          topic_->release_bits(id, detail::kQueueUnit, slot_);
          topic_->mark_block(slot_, detail::kNoBlock);
          topic_->group(group_).discarded.fetch_add(1, std::memory_order_relaxed);
          if (wakes_space_) topic_->wake_space(group_);
          continue;
        }
        // Crash recovery in at-least-once groups can queue a block again
        // while a member still holds it. One holder bit cannot count a second
        // loan, so the copy is dropped: the member already has the message.
        // The block stays allocated, since this slot still holds it.
        if (topic_->header(id).state.load(std::memory_order_acquire) & (1ULL << slot_)) {
          // Still the same operation: recovery waits for it to end before it
          // treats the claimed cell as left behind, so only this side drops
          // the copy's reference. If this process dies here, the named block
          // tells its reclamation to recount.
          topic_->mark_block(slot_, id);
          SHM_PUBSUB_FAULT_POINT("take.duplicate_marked");
          topic_->release_bits(id, detail::kQueueUnit, slot_);
          SHM_PUBSUB_FAULT_POINT("take.duplicate_dropped");
          queue.release(pos);
          topic_->mark_block(slot_, detail::kNoBlock);
          if (wakes_space_) topic_->wake_space(group_);
          continue;
        }
        // One atomic step turns the queue reference into this slot's holder
        // bit, so a crash leaves exactly one of the two.
        uint64_t epoch = 0;
        if (group_) {
          epoch = topic_->group(group_).epoch.load(std::memory_order_acquire);
        }
        topic_->record_loan(slot_, cell, epoch);
        topic_->add_block_state(id, slot_, (1ULL << slot_) - detail::kQueueUnit);
        SHM_PUBSUB_FAULT_POINT("take.after_convert");
        queue.release(pos);
        end();
        if (wakes_space_) topic_->wake_space(group_);
        ++held_;
        auto& stats = topic_->slot(slot_).stats;
        stats.held_loans.store(held_, std::memory_order_relaxed);
        stats.taken.store(stats.taken.load(std::memory_order_relaxed) + 1,
                          std::memory_order_relaxed);
        if (topic_->header(id).size == 0 ||
            topic_->header(id).size > topic_->payload_capacity(id)) {
          release_loan(id);
          return Status::kCorrupted;
        }
        out.owner_ = this;
        out.id_ = id;
        out.delivery_ = detail::cell_attempt(cell) + 1;
        return Status::kOk;
      }
    }

    // Takes up to `count` messages (bounded by the loan limit) into empty
    // loans and returns how many were taken; 0 for a null `out`.
    size_t take(ReadLoan* out, size_t count) {
      if (!out) return 0;
      size_t n = 0;
      while (n < count && take(out[n]) == Status::kOk) ++n;
      return n;
    }

    // Takes up to `max` messages one at a time, calls fn(const ReadLoan&)
    // for each and releases it before the next. Returns how many were taken.
    template <class F>
    size_t drain(F&& fn, size_t max = static_cast<size_t>(-1)) {
      size_t n = 0;
      while (n < max) {
        ReadLoan sample;
        if (take(sample) != Status::kOk) break;
        fn(static_cast<const ReadLoan&>(sample));
        ++n;
      }
      return n;
    }

    Status wait_take(ReadLoan& out, std::chrono::milliseconds timeout) {
      if (timeout.count() < 0 || out) return Status::kInvalidArgument;
      const uint64_t deadline =
          detail::monotonic_ns() + static_cast<uint64_t>(timeout.count()) * 1000000ULL;
      detail::WakeWord& w = source().wake;
      for (;;) {
        if (!running_.load(std::memory_order_acquire)) return stopped();
        Status status = take(out);
        if (status != Status::kWouldBlock) return status;
        const uint64_t now = detail::monotonic_ns();
        if (now >= deadline) return Status::kTimedOut;
        w.waiters.fetch_add(1, std::memory_order_seq_cst);
        std::atomic_thread_fence(std::memory_order_seq_cst);
        const uint32_t generation = w.generation.load(std::memory_order_acquire);
        if (!running_.load(std::memory_order_acquire)) {
          w.waiters.fetch_sub(1, std::memory_order_release);
          return stopped();
        }
        status = take(out);
        if (status != Status::kWouldBlock) {
          w.waiters.fetch_sub(1, std::memory_order_release);
          return status;
        }
        uint64_t sleep_ns = deadline - now;
        // Wake up periodically so take() can notice a stalled queue.
        if (topic_->options_.self_heal) sleep_ns = std::min(sleep_ns, topic_->heal_interval_ns());
        const timespec relative = detail::to_timespec(sleep_ns);
        const long rc = detail::futex_wait(&w.generation, generation, &relative);
        const int error = errno;
        w.waiters.fetch_sub(1, std::memory_order_release);
        if (rc == -1 && error != EAGAIN && error != EINTR && error != ETIMEDOUT) {
          return Status::kNotSupported;
        }
      }
    }

    ReceiveResult receive(void* buffer, size_t size) {
      ReadLoan sample;
      return copy_out(take(sample), sample, buffer, size);
    }
    ReceiveResult wait_receive(void* buffer, size_t size, std::chrono::milliseconds timeout) {
      ReadLoan sample;
      return copy_out(wait_take(sample, timeout), sample, buffer, size);
    }

    uint32_t slot() const { return slot_; }
    uint32_t group() const { return group_; }
    bool subscribed() const { return subscribed_; }

    detail::WaitHandle wait_handle() {
      auto& queue = source();
      detail::WaitHandle h = {&queue.wake.generation, &queue.wake.waiters, &queue,
                              &Subscriber::queue_ready, &running_};
      return h;
    }

   private:
    friend class Topic;
    using Queue = detail::MpmcQueue<kQueueCapacity>;

    Queue& source() { return group_ ? topic_->group(group_).queue : topic_->slot(slot_).queue; }

    // Entries queued behind an unready head for a whole interval suggest a
    // cell a dead endpoint left behind.
    void watch_stall(const Queue& queue) {
      if (queue.size_approx() == 0) {
        stalled_since_ = 0;
        return;
      }
      const uint64_t now = detail::monotonic_ns();
      if (stalled_since_ == 0) {
        stalled_since_ = now;
      } else if (now - stalled_since_ >= topic_->heal_interval_ns()) {
        topic_->heal(false);
      }
    }
    static bool queue_ready(const void* queue) {
      return static_cast<const Queue*>(queue)->head_ready();
    }

    // A stopping group member may have absorbed a wake-one meant for the
    // group; pass it on so that queued work is not left behind.
    Status stopped() {
      if (group_) {
        detail::WakeWord& w = source().wake;
        if (source().size_approx() > 0 && w.waiters.load(std::memory_order_acquire) > 0) {
          w.generation.fetch_add(1, std::memory_order_release);
          detail::futex_wake(&w.generation, 1);
        }
      }
      return Status::kStopped;
    }

    static ReceiveResult copy_out(Status status, const ReadLoan& sample, void* buffer,
                                  size_t size) {
      ReceiveResult r = {status, 0};
      if (status != Status::kOk) return r;
      r.size = sample.size();
      if (!buffer || size < r.size) {
        r.status = Status::kBufferTooSmall;
        return r;
      }
      std::memcpy(buffer, sample.data(), r.size);
      return r;
    }

    void begin(uint32_t op, uint32_t id) {
      if (op == detail::kOpRelease) {
        topic_->begin_activity(slot_, counter_, op, id);
      } else {
        topic_->begin_admitted(slot_, counter_, op, id);
      }
    }
    void end() { topic_->end_activity(slot_, counter_); }

    void release_loan(uint32_t id) {
      begin(detail::kOpRelease, id);
      topic_->release_bits(id, 1ULL << slot_, slot_);
      topic_->forget_loan(slot_, id);
      end();
      --held_;
      topic_->slot(slot_).stats.held_loans.store(held_, std::memory_order_relaxed);
    }

    Status requeue_loan(uint32_t id, uint32_t delivered) {
      if (!group_) return Status::kInvalidArgument;
      begin(detail::kOpRequeue, id);
      uint64_t epoch = 0;
      bool found = false;
      auto& held = topic_->slot(slot_);
      for (uint32_t k = 0; k < kLoanEntries; ++k) {
        const uint32_t entry = held.held[k].cell.load(std::memory_order_acquire);
        if (entry != detail::kNoEntry && detail::cell_block(entry) == id) {
          epoch = held.held[k].epoch.load(std::memory_order_relaxed);
          found = true;
          break;
        }
      }
      const Status status = topic_->redeliver(group_, id, delivered, slot_, false, epoch, found);
      end();
      if (status == Status::kQueueFull) return status;
      --held_;
      topic_->slot(slot_).stats.held_loans.store(held_, std::memory_order_relaxed);
      if (status == Status::kOk) {
        std::atomic_thread_fence(std::memory_order_seq_cst);
        Publisher::wake(source().wake, 1);
      }
      return status;
    }

    Topic* topic_;
    uint32_t group_;
    int fd_ = -1;
    uint32_t slot_ = 0;
    uint32_t held_ = 0;
    uint64_t counter_ = 0;
    uint64_t stalled_since_ = 0;
    // Non-durable group members only: cells before this queue position were
    // queued for an earlier incarnation of the group.
    uint64_t stale_before_ = 0;
    bool subscribed_ = false;
    bool wakes_space_ = false;
    bool discards_stale_ = false;
    std::atomic<bool> running_{true};
  };

  struct SlotInfo {
    uint32_t index;
    bool publisher;
    bool live;
    uint32_t state;
    uint32_t generation;
    uint32_t pid;
    uint32_t group;
    bool subscribed;
    uint64_t pins;
    uint64_t queue_depth;
    uint32_t held_loans;
    uint32_t op;
    uint32_t op_block;
    uint64_t published;
    uint64_t taken;
    uint64_t dropped_newest;
    uint64_t dropped_oldest;
  };
  struct GroupInfo {
    uint32_t id;
    uint32_t members;
    uint64_t member_mask;
    bool policy_set;
    Overflow overflow;
    bool durable;
    Delivery delivery;
    uint32_t max_deliveries;
    uint64_t queue_depth;
    uint64_t dropped_newest;
    uint64_t dropped_oldest;
    uint64_t redelivered;
    uint64_t dead_lettered;
    // 64-bit incarnation counter. Advances each time the last member leaves.
    uint64_t epoch;
    // Messages dropped because the incarnation they were queued for ended.
    uint64_t discarded;
  };
  // slots[i] describes slot i (Publisher::slot(), Subscriber::slot()). groups
  // holds groups 1..kMaxGroups, so groups[i] is group i + 1; group(id) looks
  // one up by id.
  struct Snapshot {
    const GroupInfo* group(uint32_t id) const {
      return id >= 1 && id <= groups.size() ? &groups[id - 1] : nullptr;
    }
    uint32_t layout_version = 0;
    uint64_t config_hash = 0;
    uint32_t block_count = 0;
    uint32_t block_size = 0;
    uint32_t queue_capacity = 0;
    uint32_t free_blocks = 0;
    uint32_t large_block_count = 0;
    uint32_t large_block_size = 0;
    uint32_t large_free_blocks = 0;
    bool free_list_consistent = true;
    // Block ids on the free list, and every block a queue cell, loan or
    // pending row still names. The same block may appear more than once.
    std::vector<uint32_t> free_ids;
    std::vector<uint32_t> referenced_blocks;
    // Occupied pending rows, in table order. `pending_rows[i]` is the row of
    // `pending_blocks[i]`, and `pending_groups[i]` is that row's group.
    std::vector<uint32_t> pending_blocks;
    std::vector<uint32_t> pending_rows;
    std::vector<uint32_t> pending_groups;
    // Per block id. Holder bits are not queue references. `free_ids` says
    // which of these ids are on the free list.
    struct BlockState {
      uint32_t queue_refs = 0;
      uint64_t holder_bits = 0;
    };
    struct PendingState {
      uint32_t row = 0;
      uint32_t block = 0;
      uint32_t group = 0;
      uint32_t phase = 0;
      uint32_t generation = 0;
      uint32_t attempt = 0;
    };
    std::vector<BlockState> blocks;
    std::vector<PendingState> pending;
    std::vector<SlotInfo> slots;
    std::vector<GroupInfo> groups;
  };

  explicit Topic(const Options& options = Options()) : options_(options) { open_region(); }
  explicit Topic(const std::string& name) {
    options_.name = name;
    open_region();
  }
  // Endpoints and their loans must be destroyed first.
  ~Topic() {
    close_region();
    if (options_.unlink_on_destroy) shm_unlink(options_.name.c_str());
  }
  Topic(const Topic&) = delete;
  Topic& operator=(const Topic&) = delete;

  static bool destroy(const std::string& name) { return shm_unlink(name.c_str()) == 0; }
  // The largest payload a loan can hold, counting the large class.
  static constexpr size_t max_payload_size() {
    return kMaxLargePayload > kMaxPayload ? kMaxLargePayload : kMaxPayload;
  }
  const Options& options() const { return options_; }

  // Reclaims slots whose owners exited: their loans, queued references,
  // group memberships and publisher pins, and resolves queue cells a dead
  // endpoint left half written or half consumed, so live readers are never
  // stuck behind them. This needs only the live writers to finish their
  // current operation, not a quiescent topic. Returns the number of slots
  // reclaimed. If a dead owner may have leaked a block that local repair
  // cannot attribute (now or in an earlier reclamation that could not
  // repair), it also attempts recover() once.
  size_t collect_garbage(RecoveryReport* report = nullptr) {
    std::lock_guard<std::mutex> lock(mutex_);
    return collect_locked(kReclaimWaitNs, report);
  }

  // Full consistency check and repair. Reclaims dead slots, then rebuilds
  // every block's reference word from the queues, parked holds and the live
  // holders, frees orphaned blocks, fills queue holes left by dead producers
  // and releases cells claimed by dead consumers. Returns kBusy, without
  // rebuilding reference words, when a dead at-least-once member still holds a
  // message, its group still has a live member, and that queue has no free
  // cell: the hold stays until a later call, after a consumer has drained
  // room. A durable group parks that hold and frees the slot instead. A
  // non-durable group with no live member closes, discards the hold and the
  // backlog, and frees the slot. The repair needs a window in which no live
  // endpoint is mid-operation; returns kBusy when it sees none.
  Status recover(RecoveryReport* report = nullptr) {
    std::lock_guard<std::mutex> lock(mutex_);
    return recover_locked(report);
  }

  Snapshot snapshot() const { return make_snapshot(*region_, blocks_, fd_); }

  // Reads a region through a read-only mapping without registering.
  static Status inspect(const std::string& name, Snapshot& out) {
    const int fd = shm_open(name.c_str(), O_RDONLY, 0);
    if (fd < 0) return Status::kInvalidArgument;
    struct stat st {};
    if (fstat(fd, &st) != 0 || static_cast<size_t>(st.st_size) != detail::region_size<Config>()) {
      close(fd);
      return Status::kNotSupported;
    }
    void* p = mmap(nullptr, detail::region_size<Config>(), PROT_READ, MAP_SHARED, fd, 0);
    if (p == MAP_FAILED) {
      close(fd);
      return Status::kNotSupported;
    }
    const Region* region = static_cast<const Region*>(p);
    Status status = Status::kOk;
    if (region->init_state.load(std::memory_order_acquire) != detail::kReady ||
        region->magic != detail::kMagic || region->version != detail::kLayoutVersion ||
        region->config_hash != detail::config_hash<Config>()) {
      status = Status::kNotSupported;
    } else {
      out =
          make_snapshot(*region, static_cast<const char*>(p) + detail::blocks_offset<Config>(), fd);
    }
    munmap(p, detail::region_size<Config>());
    close(fd);
    return status;
  }

  uint32_t subscriber_count() const {
    uint32_t n = 0;
    for (uint32_t i = kMaxPublishers; i < kSlots; ++i) {
      const auto& s = region_->slots[i];
      if (detail::lifecycle_state(s.lifecycle.load(std::memory_order_acquire)) ==
              detail::kSlotActive &&
          s.subscribed.load(std::memory_order_acquire)) {
        ++n;
      }
    }
    return n;
  }

 private:
  using Region = detail::Region<Config>;
  using SlotRecord = detail::Slot<kQueueCapacity, kLoanEntries>;
  using GroupRecord = detail::GroupRecord<kQueueCapacity>;
  using Queue = detail::MpmcQueue<kQueueCapacity>;

  [[noreturn]] static void throw_errno(const char* what) {
    throw std::system_error(errno, std::generic_category(), what);
  }

  SlotRecord& slot(uint32_t i) { return region_->slots[i]; }
  GroupRecord& group(uint32_t g) { return region_->groups[g]; }
  detail::BlockHeader& header(uint32_t id) {
    return *reinterpret_cast<detail::BlockHeader*>(blocks_ + block_offset(id));
  }
  static size_t block_offset(uint32_t id) {
    return id < kBlockCount ? static_cast<size_t>(id) * kBlockSize
                            : static_cast<size_t>(kBlockCount) * kBlockSize +
                                  static_cast<size_t>(id - kBlockCount) * kLargeBlockSize;
  }
  static size_t payload_capacity(uint32_t id) {
    return id < kBlockCount ? kMaxPayload : kMaxLargePayload;
  }
  bool pop_free(size_t size, uint32_t& id) {
    if (size <= kMaxPayload) return region_->free_list.pop(id);
    if (!kLargeBlockCount || !region_->large_free_list.pop(id)) return false;
    id += kBlockCount;
    return true;
  }
  void push_free(uint32_t id, bool force = false) {
    if (id < kBlockCount) {
      if (force) {
        region_->free_list.force_push(id);
      } else {
        region_->free_list.push(id);
      }
    } else if (force) {
      region_->large_free_list.force_push(id - kBlockCount);
    } else {
      region_->large_free_list.push(id - kBlockCount);
    }
  }
  char* payload(uint32_t id) { return blocks_ + block_offset(id) + sizeof(detail::BlockHeader); }
  static bool is_publisher_slot(uint32_t i) { return i < kMaxPublishers; }

  void open_region() {
    if (options_.name.size() < 2 || options_.name[0] != '/') {
      throw std::invalid_argument("shared-memory names must start with '/'");
    }
    const size_t size = detail::region_size<Config>();
    bool creator = false;
    fd_ = shm_open(options_.name.c_str(), O_CREAT | O_EXCL | O_RDWR, options_.mode);
    if (fd_ >= 0) {
      creator = true;
      // Best effort: without it the umask still bounds the mode.
      static_cast<void>(fchmod(fd_, options_.mode));
    } else if (errno == EEXIST) {
      fd_ = shm_open(options_.name.c_str(), O_RDWR, 0);
    }
    if (fd_ < 0) throw_errno("shm_open");
    try {
      if (creator && ftruncate(fd_, static_cast<off_t>(size)) != 0) {
        const int error = errno;
        shm_unlink(options_.name.c_str());
        errno = error;
        throw_errno("ftruncate");
      }
      if (!creator) wait_for(size);
      void* p = mmap(nullptr, size, PROT_READ | PROT_WRITE, MAP_SHARED, fd_, 0);
      if (p == MAP_FAILED) throw_errno("mmap");
      region_ = static_cast<Region*>(p);
      blocks_ = static_cast<char*>(p) + detail::blocks_offset<Config>();
      probe_fd_ = reopen_mapped();
      if (creator) {
        new (region_) Region();
        region_->version = detail::kLayoutVersion;
        region_->magic = detail::kMagic;
        region_->config_hash = detail::config_hash<Config>();
        region_->region_size = size;
        region_->block_count = kBlockCount;
        region_->block_size = kBlockSize;
        region_->max_publishers = kMaxPublishers;
        region_->max_subscribers = kMaxSubscribers;
        region_->max_groups = kMaxGroups;
        region_->queue_capacity = kQueueCapacity;
        region_->free_list.init();
        if (kLargeBlockCount) region_->large_free_list.init();
        for (uint32_t i = 0; i < kSlots; ++i) region_->slots[i].init();
        for (uint32_t g = 0; g <= kMaxGroups; ++g) region_->groups[g].init();
        for (uint32_t row = 0; row < kMaxSubscribers * kLoanEntries; ++row) {
          region_->pending[row].init();
        }
        for (uint32_t id = 0; id < kBlockIds; ++id) {
          new (&header(id)) detail::BlockHeader();
          header(id).state.store(0, std::memory_order_relaxed);
        }
        region_->repair_pending.store(0, std::memory_order_relaxed);
        region_->admit.store(detail::kAdmitInitial, std::memory_order_release);
        region_->init_state.store(detail::kReady, std::memory_order_release);
      } else {
        const auto deadline = std::chrono::steady_clock::now() + options_.initialization_timeout;
        while (region_->init_state.load(std::memory_order_acquire) != detail::kReady) {
          if (std::chrono::steady_clock::now() > deadline) {
            throw std::runtime_error("shared-memory initialization timeout");
          }
          std::this_thread::sleep_for(std::chrono::milliseconds(1));
        }
        if (region_->magic != detail::kMagic || region_->version != detail::kLayoutVersion ||
            region_->config_hash != detail::config_hash<Config>() || region_->region_size != size) {
          throw std::runtime_error("shared-memory layout or configuration mismatch");
        }
      }
    } catch (...) {
      close_region();
      throw;
    }
  }

  void wait_for(size_t size) {
    const auto deadline = std::chrono::steady_clock::now() + options_.initialization_timeout;
    for (;;) {
      struct stat st {};
      if (fstat(fd_, &st) != 0) throw_errno("fstat");
      if (static_cast<size_t>(st.st_size) == size) return;
      if (st.st_size != 0 || std::chrono::steady_clock::now() > deadline) {
        throw std::runtime_error("shared-memory layout size mismatch");
      }
      std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
  }

  static constexpr uint64_t kReclaimWaitNs = 100000000;
  // Data-path healing must not hold up the caller for long.
  static constexpr uint64_t kHealWaitNs = 1000000;
  static constexpr uint32_t kPoolHealAttempts = 3;

  uint64_t heal_interval_ns() const {
    const auto us = options_.self_heal_interval.count();
    return us > 0 ? static_cast<uint64_t>(us) * 1000 : 1;
  }

  // Rate-limited, non-blocking collect_garbage(); `full` adds recover() for
  // leaks no dead slot accounts for. Returns false if it did not run.
  bool heal(bool full) {
    if (!options_.self_heal) return false;
    const uint64_t now = detail::monotonic_ns();
    uint64_t next = next_heal_ns_.load(std::memory_order_relaxed);
    if (now < next) return false;
    if (!next_heal_ns_.compare_exchange_strong(next, now + heal_interval_ns(),
                                               std::memory_order_relaxed)) {
      return false;
    }
    std::unique_lock<std::mutex> lock(mutex_, std::try_to_lock);
    if (!lock.owns_lock()) return false;
    RecoveryReport report;
    collect_locked(kHealWaitNs, &report);
    if (full && !report.full_repair) recover_locked(nullptr, kHealWaitNs);
    return true;
  }

  // An empty pool is a stronger symptom than a full or stalled queue, so a
  // loan's heal has its own rate limit that light heals cannot use up, waits
  // for a heal running on another thread of this process instead of skipping
  // it, and retries a full repair that found an endpoint mid-operation.
  void heal_pool() {
    const uint64_t now = detail::monotonic_ns();
    uint64_t next = next_pool_heal_ns_.load(std::memory_order_relaxed);
    const bool due = now >= next && next_pool_heal_ns_.compare_exchange_strong(
                                        next, now + heal_interval_ns(), std::memory_order_relaxed);
    std::lock_guard<std::mutex> lock(mutex_);
    if (!due) return;
    RecoveryReport report;
    collect_locked(kHealWaitNs, &report);
    Status status =
        report.full_repair ? report.full_repair_status : recover_locked(nullptr, kHealWaitNs);
    for (uint32_t k = 1; status == Status::kBusy && k < kPoolHealAttempts; ++k) {
      status = recover_locked(nullptr, kHealWaitNs);
    }
  }

  size_t collect_locked(uint64_t wait_ns, RecoveryReport* report) {
    RecoveryReport rep;
    size_t reclaimed = 0;
    bool leak = false;
    for (uint32_t i = 0; i < kSlots; ++i) {
      if (detail::lifecycle_state(slot(i).lifecycle.load(std::memory_order_acquire)) ==
          detail::kSlotFree) {
        continue;
      }
      if (detail::ofd_lock(fd_, i, F_WRLCK) != 0) continue;
      const int reclaimed_slot = reclaim_slot(i, &rep, wait_ns, false, &leak, 1ULL << i);
      if (reclaimed_slot == 1) ++reclaimed;
      if (reclaimed_slot == 2) leak = true;
      detail::ofd_lock(fd_, i, F_UNLCK);
    }
    flush_all_pending();
    rep.slots_reclaimed = static_cast<uint32_t>(reclaimed);
    // Local reclaim and the flush above have already run. A resumed slot sets
    // repair_pending, so the full repair below would rewrite a bad refcount
    // before a caller could observe it. Tests stop here to record the two
    // steps separately. With no hook this is a no-op.
    if ((reclaimed && leak) || region_->repair_pending.load(std::memory_order_acquire) != 0 ||
        detail::admit_closed(region_->admit.load(std::memory_order_acquire))) {
      SHM_PUBSUB_FAULT_POINT("pending.before_full_repair");
      RecoveryReport full;
      rep.full_repair = true;
      rep.full_repair_status = recover_locked(&full, wait_ns);
      reclaimed += full.slots_reclaimed;
      rep.slots_reclaimed = static_cast<uint32_t>(reclaimed);
      rep.orphans_freed = full.orphans_freed;
      rep.states_repaired = full.states_repaired;
      rep.members_cleared = full.members_cleared;
      rep.inconsistencies = full.inconsistencies;
    }
    if (report) *report = rep;
    return reclaimed;
  }

  Status recover_locked(RecoveryReport* report, uint64_t wait_ns = kReclaimWaitNs) {
    RecoveryReport rep;
    if (detail::ofd_lock(fd_, detail::kMaintenanceByte, F_WRLCK) != 0) return Status::kBusy;
    // Stored before admission closes and before any block-word install. A
    // crash is not relied on to write this flag. The next recoverer stores it
    // again if it sees admission still closed.
    region_->repair_pending.store(1, std::memory_order_release);
    bool locked[kSlots];
    uint64_t live = 0;
    uint64_t held_locks = 0;
    // A dead at-least-once member of a group that still has a live member can
    // hold a message the queue cannot take. repair() keeps holder bits of live
    // slots only, so running it would free that block. Leave the hold and ask
    // for a retry. A durable group instead parks the hold off the slot, and a
    // non-durable group with no live member closes and discards it; neither
    // needs this deferral.
    bool requeue_pending = false;
    for (uint32_t i = 0; i < kSlots; ++i) {
      locked[i] = detail::ofd_lock(fd_, i, F_WRLCK) == 0;
      if (!locked[i]) {
        live |= 1ULL << i;
        continue;
      }
      held_locks |= 1ULL << i;
      if (detail::lifecycle_state(slot(i).lifecycle.load(std::memory_order_acquire)) ==
          detail::kSlotFree) {
        continue;
      }
      const int reclaimed_slot = reclaim_slot(i, &rep, wait_ns, false, nullptr, held_locks);
      if (reclaimed_slot == 1) {
        ++rep.slots_reclaimed;
      } else if (reclaimed_slot == 0) {
        requeue_pending = true;
      }
    }
    // Do not flush before the install. A flush needs a slot and can add a
    // speculative unit the scan would have to guess about. Armed rows are
    // flushed by the next take() after admission reopens.
    uint32_t actor = kSlots;
    for (uint32_t i = 0; i < kSlots; ++i) {
      if (locked[i]) {
        actor = i;
        break;
      }
    }
    // A retained dead holder is not a busy writer. Full recovery installs
    // without borrowing another slot. Only a live operation that did not
    // finish inside the wait skips the install.
    // Install does not need a free execution slot. `actor` is unused while
    // leave_group is called with drain false, and release_bits ignores it.
    // A full live slot table must still be able to finish a closed window.
    // A leftover closed window stays closed when this attempt returns kBusy
    // before it has taken the window. Reopening here would publish a partial
    // install left by a recoverer that died after closing admission.
    const Status status = requeue_pending ? Status::kBusy : repair(live, rep, actor, locked);
    if (status == Status::kOk) {
      region_->repair_pending.store(0, std::memory_order_release);
      // The install is done and admission is open. Flushing now is optional:
      // a missing free slot leaves Armed rows for the next take().
      uint32_t executor = kSlots;
      uint64_t counter = 0;
      for (uint32_t i = kMaxPublishers; i < kSlots; ++i) {
        if (!locked[i]) continue;
        if (detail::lifecycle_state(slot(i).lifecycle.load(std::memory_order_acquire)) !=
            detail::kSlotFree) {
          continue;
        }
        executor = i;
        counter = slot(i).activity.load(std::memory_order_relaxed) >> 32;
        break;
      }
      if (executor < kSlots) flush_all_pending(executor, &counter);
    }
    for (uint32_t i = 0; i < kSlots; ++i) {
      if (locked[i]) detail::ofd_lock(fd_, i, F_UNLCK);
    }
    detail::ofd_lock(fd_, detail::kMaintenanceByte, F_UNLCK);
    if (report) *report = rep;
    return status;
  }

  void close_region() {
    if (region_) {
      munmap(region_, detail::region_size<Config>());
      region_ = nullptr;
      blocks_ = nullptr;
    }
    if (probe_fd_ >= 0) {
      close(probe_fd_);
      probe_fd_ = -1;
    }
    if (fd_ >= 0) {
      close(fd_);
      fd_ = -1;
    }
  }

  // True when any description holds the slot byte, including this topic's.
  bool slot_lock_held(uint32_t byte) const {
    if (detail::ofd_held_elsewhere(fd_, byte)) return true;
    return probe_fd_ >= 0 && detail::ofd_held_elsewhere(probe_fd_, byte);
  }

  static bool same_file(int a, int b) {
    struct stat left {};
    struct stat right {};
    return fstat(a, &left) == 0 && fstat(b, &right) == 0 && left.st_dev == right.st_dev &&
           left.st_ino == right.st_ino;
  }

  // A new open file description for the object this topic mapped. dup() would
  // share the description, and with it the OFD locks.
  int reopen_mapped() const {
    char path[64];
    std::snprintf(path, sizeof(path), "/proc/self/fd/%d", fd_);
    // shm_open sets close-on-exec. This path must too: an inherited description
    // keeps the slot lock, so collect_garbage() treats the endpoint as live
    // for as long as the program that inherited it runs.
    const int fd = open(path, O_RDWR | O_CLOEXEC);
    if (fd < 0) throw_errno("open");
    return fd;
  }

  // Locks must land on the object this topic mapped. shm_open by name follows
  // a replaced name: the endpoint would lock the new region while liveness is
  // checked on the old one, and collect_garbage() would reclaim a live slot.
  int open_endpoint_fd() const {
    const int named = shm_open(options_.name.c_str(), O_RDWR, 0);
    if (named >= 0 && same_file(fd_, named)) return named;
    if (named >= 0) close(named);
    return reopen_mapped();
  }

  // Locks a free slot byte with the endpoint's own description, reclaiming
  // leftovers of a previous owner that died. recover() briefly locks every
  // free slot byte, so a full table is only reported after waiting for the
  // maintenance byte and scanning again.
  uint32_t acquire_slot(int fd, uint32_t first, uint32_t last) {
    bool contended = false;
    uint32_t i = try_acquire_slot(fd, first, last, contended);
    if (i != last) return i;
    if (!contended) throw std::runtime_error("endpoint slot limit reached");
    const auto wait = std::min(options_.initialization_timeout, std::chrono::milliseconds(100));
    const auto deadline = std::chrono::steady_clock::now() + wait;
    bool shared = false;
    while (!(shared = detail::ofd_lock(fd, detail::kMaintenanceByte, F_RDLCK) == 0) &&
           std::chrono::steady_clock::now() < deadline) {
      std::this_thread::sleep_for(std::chrono::microseconds(100));
    }
    i = try_acquire_slot(fd, first, last, contended);
    if (shared) detail::ofd_lock(fd, detail::kMaintenanceByte, F_UNLCK);
    if (i == last) throw std::runtime_error("endpoint slot limit reached");
    return i;
  }

  uint32_t try_acquire_slot(int fd, uint32_t first, uint32_t last, bool& contended) {
    for (uint32_t i = first; i < last; ++i) {
      const int error = detail::ofd_lock(fd, i, F_WRLCK);
      if (error == EAGAIN || error == EACCES) {
        contended = true;
        continue;
      }
      if (error != 0) {
        errno = error;
        throw_errno("slot lock");
      }
      if (detail::lifecycle_state(slot(i).lifecycle.load(std::memory_order_acquire)) !=
              detail::kSlotFree &&
          reclaim_slot(i, nullptr, kReclaimWaitNs, false, nullptr) != 1) {
        detail::ofd_lock(fd, i, F_UNLCK);
        contended = true;
        continue;
      }
      return i;
    }
    return last;
  }

  // Returns the activity counter and does not increment it. The stored word
  // keeps that counter and clears the operation bits, so it changes only when
  // the previous owner left a non-idle operation. An idle reused slot holds no
  // speculative unit. The counter changes when the new owner begins an
  // operation. Reuse itself is the lifecycle generation, which does change.
  uint64_t activate(uint32_t i) {
    auto& s = slot(i);
    const uint64_t lc = s.lifecycle.load(std::memory_order_acquire);
    const uint64_t counter = s.activity.load(std::memory_order_relaxed) >> 32;
    // A flush that died while borrowing this free slot may have left kOpRequeue
    // in the word. The new owner is idle until its own operation starts.
    s.activity.store(counter << 32, std::memory_order_relaxed);
    s.lifecycle.store(
        detail::make_lifecycle(detail::lifecycle_generation(lc) + 1, detail::kSlotActive),
        std::memory_order_release);
    return counter;
  }

  void begin_activity(uint32_t i, uint64_t& counter, uint32_t op, uint32_t id) {
    ++counter;
    slot(i).activity.store((counter << 32) | (static_cast<uint64_t>(op) << 24) | (id & 0xffffff),
                           std::memory_order_release);
    // Recovery that observes any later store of this operation also observes
    // the activity word above.
    std::atomic_thread_fence(std::memory_order_release);
  }
  // Names the block an operation is working on without ending it: recovery
  // keeps waiting for the operation, and its reclamation sees the block.
  void mark_block(uint32_t i, uint32_t id) {
    auto& a = slot(i).activity;
    a.store((a.load(std::memory_order_relaxed) & ~uint64_t{0xffffff}) | (id & 0xffffff),
            std::memory_order_release);
    std::atomic_thread_fence(std::memory_order_release);
  }
  void mark_dropping(uint32_t i) {
    auto& a = slot(i).activity;
    a.store(a.load(std::memory_order_relaxed) | detail::kActivityDropping,
            std::memory_order_release);
    std::atomic_thread_fence(std::memory_order_release);
  }
  void end_activity(uint32_t i, uint64_t& counter) {
    ++counter;
    slot(i).activity.store(counter << 32, std::memory_order_release);
  }

  // New operation. One acquire load is not enough: the endpoint may read
  // admit open, pause, and recovery may close admission before the activity
  // word is published. The recheck is seq_cst after a seq_cst fence.
  bool admit_is_closed() const {
    return detail::admit_closed(region_->admit.load(std::memory_order_acquire));
  }

  // Another process holds the maintenance byte. The same Topic's own fd
  // cannot see that lock: OFD locks on one open file description do not
  // exclude each other. probe_fd_ is a second description of the region.
  bool remote_recoverer_live() const {
    return probe_fd_ >= 0 && detail::ofd_held_elsewhere(probe_fd_, detail::kMaintenanceByte);
  }

  // New operation. One acquire load is not enough: the endpoint may read
  // admit open, pause, and recovery may close admission before the activity
  // word is published. The recheck is seq_cst after a seq_cst fence.
  // A closed window is taken over only when no live recoverer holds it.
  // recover_locked runs under mutex_, the in-process exclusion that the
  // maintenance OFD lock does not provide between threads of one Topic.
  void begin_admitted(uint32_t i, uint64_t& counter, uint32_t op, uint32_t id) {
    for (;;) {
      if (admit_is_closed()) {
        if (remote_recoverer_live()) {
          std::this_thread::sleep_for(std::chrono::microseconds(50));
          continue;
        }
        std::unique_lock<std::mutex> lock(mutex_, std::try_to_lock);
        if (!lock.owns_lock()) {
          std::this_thread::sleep_for(std::chrono::microseconds(50));
          continue;
        }
        if (admit_is_closed() && !remote_recoverer_live()) {
          recover_locked(nullptr);
          if (admit_is_closed()) {
            std::this_thread::sleep_for(std::chrono::microseconds(50));
          }
        }
        continue;
      }
      begin_activity(i, counter, op, id);
      std::atomic_thread_fence(std::memory_order_seq_cst);
      if (!detail::admit_closed(region_->admit.load(std::memory_order_seq_cst))) return;
      end_activity(i, counter);
    }
  }

  // Relative update. The normal path does not claim a per-block epoch and
  // does not rewrite the count from a scan.
  void add_block_state(uint32_t id, uint32_t /*actor*/, uint64_t delta) {
    header(id).state.fetch_add(delta, std::memory_order_acq_rel);
  }

  void store_block_state(uint32_t id, uint32_t /*actor*/, uint64_t value) {
    header(id).state.store(value, std::memory_order_release);
  }

  // The caller that observes the word reach zero owns the return for the
  // admit word sampled after that transition. It may push only while that
  // same open word is still current. A closed window, or a later generation
  // after recovery reopened admission, transfers the return to recovery.
  // The old caller then sets repair_pending and does not push, even if the
  // block has already been reused. A crash after the zero observation and
  // before the push leaves the same orphan.
  void push_released(uint32_t id) {
    const uint32_t window = region_->admit.load(std::memory_order_seq_cst);
    SHM_PUBSUB_FAULT_POINT("release.before_push");
    std::atomic_thread_fence(std::memory_order_seq_cst);
    const uint32_t now = region_->admit.load(std::memory_order_seq_cst);
    if (detail::admit_closed(window) || now != window) {
      note_repair();
      return;
    }
    push_free(id);
  }

  void release_bits(uint32_t id, uint64_t bits, uint32_t /*actor*/) {
    const uint64_t previous = header(id).state.fetch_sub(bits, std::memory_order_acq_rel);
    if (previous == bits) push_released(id);
  }

  // Clears one holder bit. Pushes only when this CAS itself made the word zero.
  bool clear_holder(uint32_t id, uint32_t i) {
    const uint64_t bit = 1ULL << i;
    uint64_t state = header(id).state.load(std::memory_order_acquire);
    bool cleared = false;
    while (state & bit) {
      if (header(id).state.compare_exchange_weak(state, state - bit, std::memory_order_acq_rel)) {
        cleared = true;
        break;
      }
    }
    if (cleared && state == bit) push_released(id);
    return cleared;
  }

  uint64_t live_publishers() const {
    uint64_t pins = 0;
    for (uint32_t p = 0; p < kMaxPublishers; ++p) {
      if (detail::ofd_held_elsewhere(fd_, p)) pins |= 1ULL << p;
    }
    return pins;
  }

  bool has_targets() const {
    for (uint32_t i = kMaxPublishers; i < kSlots; ++i) {
      const auto& s = region_->slots[i];
      if (detail::lifecycle_state(s.lifecycle.load(std::memory_order_relaxed)) ==
              detail::kSlotActive &&
          s.subscribed.load(std::memory_order_relaxed) &&
          s.group.load(std::memory_order_relaxed) == 0) {
        return true;
      }
    }
    for (uint32_t g = 1; g <= kMaxGroups; ++g) {
      if (members_of(region_->groups[g].membership.load(std::memory_order_relaxed))) return true;
    }
    return false;
  }

  // `epoch` is the group incarnation this take belongs to. It is stored before
  // the cell word is published, so recovery after this process dies can still
  // tell an old non-durable loan from the group's current incarnation.
  void record_loan(uint32_t i, uint32_t cell, uint64_t epoch) {
    auto& s = slot(i);
    for (uint32_t k = 0; k < kLoanEntries; ++k) {
      if (s.held[k].cell.load(std::memory_order_relaxed) == detail::kNoEntry) {
        s.held[k].epoch.store(epoch, std::memory_order_relaxed);
        s.held[k].cell.store(cell, std::memory_order_release);
        return;
      }
    }
  }
  void forget_loan(uint32_t i, uint32_t id) {
    auto& s = slot(i);
    for (uint32_t k = 0; k < kLoanEntries; ++k) {
      const uint32_t entry = s.held[k].cell.load(std::memory_order_relaxed);
      if (entry != detail::kNoEntry && detail::cell_block(entry) == id) {
        s.held[k].cell.store(detail::kNoEntry, std::memory_order_relaxed);
        return;
      }
    }
  }

  static uint64_t member_bit(uint32_t slot_index) { return 1ULL << (slot_index - kMaxPublishers); }
  static uint64_t members_of(uint64_t membership) {
    return detail::group_members(membership, kMaxSubscribers);
  }
  static uint64_t epoch_of(uint64_t membership) {
    return detail::group_epoch(membership, kMaxSubscribers);
  }

  // The first member fixes the group's policy; later members must match it.
  void claim_group_policy(uint32_t g, uint32_t desired) {
    uint32_t current = 0;
    if (group(g).policy.compare_exchange_strong(current, desired, std::memory_order_acq_rel)) {
      return;
    }
    if (current != desired) {
      throw std::invalid_argument("subscriber options conflict with the group's policy");
    }
  }

  // Incarnations. A group's incarnation starts when a member joins a
  // memberless group and ends when its last member leaves. The membership
  // word carries a tag of that epoch (however many bits fit above the member
  // bitmap); GroupRecord::epoch is the counter publishers and loans compare.
  // finish_close catches the counter up before the group reopens, so a tag
  // that wraps (8 bits at 55 subscriber slots, after 256 cycles) still names
  // a different incarnation. A message belongs to the incarnation that the
  // publisher saw both before reserving its cell and after: the recheck in
  // enqueue_in_incarnation() and the enqueue_pos sample in finish_close() are
  // ordered by seq_cst, so a cell kept for an incarnation lies before the
  // open_pos of every later one, and a cell after it was kept for that later
  // incarnation. Non-durable members discard cells before open_pos.

  struct Incarnation {
    uint64_t membership;
    uint64_t epoch;
  };

  // A consistent (membership, counter) pair. Retries while finish_close is
  // catching the counter up to the tag. Gives up as "no members" rather than
  // return a torn pair a later incarnation could alias.
  Incarnation load_incarnation(GroupRecord& rec) {
    const uint64_t mask = detail::group_epoch_mask(kMaxSubscribers);
    for (int i = 0; i < 64; ++i) {
      const uint64_t epoch = rec.epoch.load(std::memory_order_acquire);
      const uint64_t membership = rec.membership.load(std::memory_order_acquire);
      const uint64_t again = rec.epoch.load(std::memory_order_acquire);
      if (epoch == again && (epoch & mask) == epoch_of(membership)) {
        return Incarnation{membership, epoch};
      }
    }
    return Incarnation{0, 0};
  }

  // The incarnation `seen_epoch` names is still the open one. A tag that does
  // not yet match the counter (finish_close has not caught up) is not that
  // incarnation: withdrawing is safe, delivering would alias a wrapped tag.
  bool same_incarnation(GroupRecord& rec, uint64_t seen_epoch) {
    const uint64_t membership = rec.membership.load(std::memory_order_seq_cst);
    const uint64_t epoch = rec.epoch.load(std::memory_order_seq_cst);
    if (!members_of(membership)) return false;
    if ((epoch & detail::group_epoch_mask(kMaxSubscribers)) != epoch_of(membership)) return false;
    return epoch == seen_epoch;
  }

  // A non-durable loan is current only when the counter still names the
  // incarnation stored on the loan. A mismatched tag means the last leave has
  // already published the next incarnation and the counter has not caught up;
  // that loan is stale.
  bool loan_is_current(GroupRecord& rec, uint64_t loan_epoch) {
    const uint64_t membership = rec.membership.load(std::memory_order_acquire);
    const uint64_t epoch = rec.epoch.load(std::memory_order_acquire);
    if ((epoch & detail::group_epoch_mask(kMaxSubscribers)) != epoch_of(membership)) return false;
    return epoch == loan_epoch;
  }

  // The last leave publishes the new tag in the membership word and then
  // calls finish_close. The counter lags that tag by at most one while this
  // close is still the installed word. A helper can pass the confirming CAS
  // and pause; another helper finishes the close, and later closes can wrap
  // the tag back to the same bits. Advancing from that stale word would skip
  // a counter value the current members still occupy.
  void reconcile_epoch(GroupRecord& rec, uint64_t word) {
    SHM_PUBSUB_FAULT_POINT("group.before_reconcile");
    const uint64_t low = epoch_of(word);
    const uint64_t mask = detail::group_epoch_mask(kMaxSubscribers);
    uint64_t wide = rec.epoch.load(std::memory_order_relaxed);
    for (;;) {
      // Re-read immediately before the increment. Once the word has been
      // replaced, `low` can alias a later incarnation and must not move it.
      if (rec.membership.load(std::memory_order_seq_cst) != word) return;
      if ((wide & mask) == low) return;
      const uint64_t next = wide + 1;
      if ((next & mask) != low) return;
      if (rec.membership.load(std::memory_order_seq_cst) != word) return;
      if (rec.epoch.compare_exchange_weak(wide, next, std::memory_order_release,
                                          std::memory_order_relaxed)) {
        return;
      }
    }
  }

  enum GroupEnqueue { kGroupFull, kGroupQueued, kGroupWithdrawn };

  // Queues `cell` for the incarnation that `seen` names, or commits a
  // tombstone in its place when that incarnation is over by the time the
  // cell is reserved. `seen` is GroupRecord::epoch, not the membership word.
  GroupEnqueue enqueue_in_incarnation(GroupRecord& rec, uint32_t cell, uint64_t seen) {
    // An incarnation already seen to be over is left without reserving: a
    // tombstone would take a cell of the queue's capacity until it reaches
    // the head. A close after this check and before the recheck below still
    // leaves one.
    if (!same_incarnation(rec, seen)) {
      return kGroupWithdrawn;
    }
    bool kept = false;
    if (!rec.queue.try_enqueue_if(cell, [&] {
          kept = same_incarnation(rec, seen);
          return kept;
        })) {
      return kGroupFull;
    }
    if (kept) return kGroupQueued;
    // Readers that found this cell reserved but uncommitted went to sleep
    // even if committed cells follow it; nobody else will wake them for those.
    std::atomic_thread_fence(std::memory_order_seq_cst);
    Publisher::wake(rec.queue.wake, INT_MAX);
    return kGroupWithdrawn;
  }

  enum GroupEvict { kGroupNothingToEvict, kGroupEvicted, kGroupEvictEnded };

  // Claims the oldest cell for a kDropOldest publisher (slot `owner`)
  // targeting the incarnation `seen` names. The head is marked before the
  // incarnation is confirmed, so from the mark on no member can take it: an
  // eviction that is confirmed takes effect at the confirmation, while the
  // incarnation is open, and the cell was committed before it. An eviction
  // that is not confirmed restores the cell, and the publisher withdraws
  // its message (kGroupEvictEnded). A withdrawn publish never evicts.
  GroupEvict claim_oldest_in_incarnation(GroupRecord& rec, uint64_t seen, uint32_t owner,
                                         uint64_t& pos, uint32_t& value) {
    auto& q = rec.queue;
    if (!same_incarnation(rec, seen)) {
      return kGroupEvictEnded;
    }
    const uint64_t head = q.dequeue_pos.load(std::memory_order_seq_cst);
    if (!q.try_mark(head, owner)) return kGroupNothingToEvict;
    SHM_PUBSUB_FAULT_POINT("drop_oldest.before_claim");
    if (!same_incarnation(rec, seen)) {
      unmark_and_wake(q, head, owner);
      return kGroupEvictEnded;
    }
    SHM_PUBSUB_FAULT_POINT("drop_oldest.after_confirm");
    if (q.claim_marked(head, value)) {
      pos = head;
      return kGroupEvicted;
    }
    // A member claimed the head after reading it committed, before the mark.
    unmark_and_wake(q, head, owner);
    return kGroupNothingToEvict;
  }

  static void unmark_and_wake(Queue& q, uint64_t pos, uint32_t owner) {
    q.unmark(pos, owner);
    std::atomic_thread_fence(std::memory_order_seq_cst);
    Publisher::wake(q.wake, INT_MAX);
  }

  // Restores the marks a dead kDropOldest publisher left on group heads; the
  // cells are committed (or, if it had claimed them, claimed) again.
  void restore_marks(uint32_t owner) {
    for (uint32_t g = 1; g <= kMaxGroups; ++g) {
      Queue& q = group(g).queue;
      const uint64_t d = q.dequeue_pos.load(std::memory_order_acquire);
      for (uint64_t pos = d >= kQueueCapacity ? d - kQueueCapacity : 0; pos < d + kQueueCapacity;
           ++pos) {
        const uint64_t seq = q.cell(pos).sequence.load(std::memory_order_acquire);
        if (detail::cell_marked_at(seq, pos) && detail::cell_mark_owner(seq) == owner) {
          unmark_and_wake(q, pos, owner);
        }
      }
    }
  }

  // Returns the queue position where the incarnation this member joined
  // starts.
  uint64_t join_group(uint32_t g, uint32_t i) {
    auto& rec = group(g);
    uint64_t w = rec.membership.load(std::memory_order_acquire);
    for (;;) {
      if (w & detail::kGroupClosing) {
        finish_close(rec, w);
        w = rec.membership.load(std::memory_order_acquire);
      } else if (rec.membership.compare_exchange_weak(
                     w, w | member_bit(i), std::memory_order_seq_cst, std::memory_order_acquire)) {
        break;
      }
    }
    return rec.open_pos.load(std::memory_order_acquire);
  }

  // Removes `bits` from the members. Removing the last one ends the
  // incarnation. Idempotent: a reclaimer resuming a leave that died partway
  // finds the bits already gone and still finishes the close and the drain.
  // A non-durable group drains its backlog unless `drain` is false.
  void leave_group(uint32_t g, uint64_t bits, bool drain, uint32_t actor) {
    auto& rec = group(g);
    uint64_t w = rec.membership.load(std::memory_order_acquire);
    for (;;) {
      if (w & detail::kGroupClosing) {
        finish_close(rec, w);
        w = rec.membership.load(std::memory_order_acquire);
        continue;
      }
      if (!(w & bits)) break;
      uint64_t next = w & ~bits;
      if (!members_of(next))
        next = detail::group_next_epoch(w, kMaxSubscribers) | detail::kGroupClosing;
      if (rec.membership.compare_exchange_weak(w, next, std::memory_order_seq_cst,
                                               std::memory_order_acquire)) {
        if (next & detail::kGroupClosing) {
          SHM_PUBSUB_FAULT_POINT("group.after_close");
          finish_close(rec, next);
        }
        break;
      }
    }
    if (drain && !detail::policy_durable(rec.policy.load(std::memory_order_relaxed)) &&
        !members_of(rec.membership.load(std::memory_order_acquire))) {
      drain_group(rec, actor);
    }
  }

  // Records where the incarnation after the one `closing` ended starts, and
  // reopens the group to joiners. Any process may finish a close that
  // another one started and died in. The RMW puts this sample of
  // enqueue_pos after the recheck of every publisher that kept a cell for
  // the ended incarnation; the load after it shows the sample was taken
  // before any publisher could see the next incarnation.
  void finish_close(GroupRecord& rec, uint64_t closing) {
    uint64_t expected = closing;
    if (!rec.membership.compare_exchange_strong(expected, closing, std::memory_order_seq_cst)) {
      return;
    }
    // Before any joiner can see `closing` cleared. A publisher whose recheck
    // observes the reopened group also observes this counter.
    reconcile_epoch(rec, closing);
    const uint64_t pos = rec.queue.enqueue_pos.load(std::memory_order_seq_cst);
    if (rec.membership.load(std::memory_order_seq_cst) != closing) return;
    uint64_t open = rec.open_pos.load(std::memory_order_relaxed);
    while (open < pos && !rec.open_pos.compare_exchange_weak(open, pos, std::memory_order_release,
                                                             std::memory_order_relaxed)) {
    }
    SHM_PUBSUB_FAULT_POINT("group.before_reopen");
    expected = closing;
    rec.membership.compare_exchange_strong(expected, closing & ~detail::kGroupClosing,
                                           std::memory_order_seq_cst);
    // A kBlock publisher waiting for room in the ended incarnation gives up.
    // Pairs with the fence in deliver_blocking().
    wake_space(rec);
  }

  // Consumes what earlier incarnations left in a non-durable group's queue.
  // Never claims a cell of the current incarnation, so it is safe while a
  // new member joins. A crash between releasing a cell and dropping its
  // reference only leaks the block until recover().
  void drain_group(GroupRecord& rec, uint32_t actor) {
    const uint64_t limit = rec.open_pos.load(std::memory_order_acquire);
    uint64_t pos;
    uint32_t id;
    while (rec.queue.try_claim_before(limit, pos, id)) {
      rec.queue.release(pos);
      SHM_PUBSUB_FAULT_POINT("group.drain_after_release");
      id = detail::cell_block(id);
      if (id < kBlockIds) {
        release_bits(id, detail::kQueueUnit, actor);
        rec.discarded.fetch_add(1, std::memory_order_relaxed);
      }
    }
  }

  void wake_space(uint32_t g) { wake_space(group(g)); }
  void wake_space(GroupRecord& rec) {
    detail::WakeWord& w = rec.space;
    // Pairs with the fence in deliver_blocking().
    std::atomic_thread_fence(std::memory_order_seq_cst);
    if (w.waiters.load(std::memory_order_relaxed) == 0) return;
    w.generation.fetch_add(1, std::memory_order_release);
    detail::futex_wake(&w.generation, INT_MAX);
  }

  // Moves slot i's hold on block id back into group g's queue, or drops it
  // once the group's max_deliveries is reached. The queue reference is
  // added before the holder bit goes, so a crash in between duplicates the
  // message rather than losing it. `reclaiming` clears the bit of a dead
  // slot idempotently. When `check_epoch` is set, a non-durable loan whose
  // incarnation is no longer current is discarded and counted, not queued:
  // the epoch was stored on the loan, so this still works after the holder
  // process has exited.
  Status redeliver(uint32_t g, uint32_t id, uint32_t delivered, uint32_t i, bool reclaiming,
                   uint64_t loan_epoch, bool check_epoch) {
    auto& rec = group(g);
    const uint32_t policy = rec.policy.load(std::memory_order_relaxed);
    const uint32_t max = detail::policy_max_deliveries(policy);
    const bool stale_loan =
        check_epoch && !detail::policy_durable(policy) && !loan_is_current(rec, loan_epoch);
    Status status = Status::kDeadLettered;
    if (max && delivered >= max) {
      rec.dead_lettered.fetch_add(1, std::memory_order_relaxed);
    } else if (stale_loan) {
      rec.discarded.fetch_add(1, std::memory_order_relaxed);
      status = Status::kOk;
    } else {
      add_block_state(id, i, detail::kQueueUnit);
      if (!rec.queue.try_enqueue(detail::make_cell(id, delivered))) {
        add_block_state(id, i, static_cast<uint64_t>(0) - detail::kQueueUnit);
        return Status::kQueueFull;
      }
      SHM_PUBSUB_FAULT_POINT("redeliver.after_enqueue");
      rec.redelivered.fetch_add(1, std::memory_order_relaxed);
      status = Status::kOk;
    }
    SHM_PUBSUB_FAULT_POINT("redeliver.after_convert");
    if (reclaiming) {
      clear_holder(id, i);
    } else {
      release_bits(id, 1ULL << i, i);
    }
    forget_loan(i, id);
    return status;
  }

  bool at_least_once(uint32_t g) {
    return detail::policy_delivery(group(g).policy.load(std::memory_order_relaxed)) ==
           static_cast<uint32_t>(Delivery::kAtLeastOnce);
  }

  // One queue-unit per pending row, not per block. The same block parked for
  // two groups is two rows and counts as two references. An empty row does not.
  uint32_t pending_count(uint32_t id) const {
    uint32_t n = 0;
    for (uint32_t k = 0; k < kMaxSubscribers * kLoanEntries; ++k) {
      const uint64_t state = region_->pending[k].state.load(std::memory_order_acquire);
      if (detail::pending_phase(state) != detail::kPendingEmpty &&
          detail::pending_block(state) == id) {
        ++n;
      }
    }
    return n;
  }

  // Row for subscriber slot `i`'s loan-table entry `loan`.
  uint32_t pending_home(uint32_t i, uint32_t loan) const {
    return (i - kMaxPublishers) * kLoanEntries + loan;
  }

  // True when some other live slot is inside a requeue of `id`. A speculative
  // ring reference exists only while that journal is visible, so a recount
  // must not run. `self` is the caller's slot and is ignored; kSlots means
  // the caller has no slot.
  bool requeue_live(uint32_t id, uint32_t self, bool other_block) const {
    for (uint32_t i = 0; i < kSlots; ++i) {
      if (i == self) continue;
      if (!detail::ofd_held_elsewhere(fd_, i)) continue;
      const uint64_t act = region_->slots[i].activity.load(std::memory_order_acquire);
      if (detail::activity_op(act) != detail::kOpRequeue) continue;
      const uint32_t block = detail::activity_block(act);
      if (other_block) {
        if (block != detail::kNoBlock && block != id) return true;
      } else if (block == id) {
        return true;
      }
    }
    return false;
  }

  // This row already records group `g`'s hold on `id`. Flushing is a handoff
  // in progress, not a hold that a new park may adopt. The claim that creates
  // a row stores the group, the cell and a new generation in one CAS, so an
  // empty word is never a half-published reserve.
  bool pending_is_hold(uint32_t index, uint32_t g, uint32_t id) const {
    const uint64_t state = region_->pending[index].state.load(std::memory_order_acquire);
    const uint32_t phase = detail::pending_phase(state);
    if (phase == detail::kPendingEmpty || phase >= detail::kPendingFlushing) return false;
    return detail::pending_group(state) == g && detail::pending_block(state) == id;
  }

  enum class FlushStep { kDone, kSkip, kBlocked };

  // The CAS back to empty is the only right to drop the row's queue unit.
  // `expected` is the word this operation observed, generation included. A
  // reused row has a different word, so the CAS fails and this returns false
  // without touching the block or the redelivery counter. Crash after the CAS
  // and before the drop leaves an extra unit; the next recount or recover()
  // folds it, and the queued cell keeps the message.
  bool finish_pending(detail::PendingRedelivery& entry, uint32_t g, uint64_t expected,
                      bool count_redelivery, uint32_t actor) {
    // Failure does not use the reloaded word, so the failure order is relaxed.
    // success=release with failure=acquire is not a C++11 pair (P0418R2).
    uint64_t seen = expected;
    if (!entry.state.compare_exchange_strong(seen, detail::pending_clear(expected),
                                             std::memory_order_release,
                                             std::memory_order_relaxed)) {
      return false;
    }
    SHM_PUBSUB_FAULT_POINT("pending.after_cell_clear");
    const uint32_t id = detail::pending_block(expected);
    if (id < kBlockIds) release_bits(id, detail::kQueueUnit, actor);
    if (count_redelivery) group(g).redelivered.fetch_add(1, std::memory_order_relaxed);
    return true;
  }

  // Activity words of every slot. The sample opens before the liveness check
  // and must still match after the reference scan. begin_activity and
  // end_activity increment the counter, so an operation that starts or ends
  // inside that window changes the word. activate() does not increment the
  // counter: it stores the same counter with the operation bits cleared, and
  // the word changes only when the previous owner left a non-idle operation.
  // An idle reused slot holds no speculative unit. A new owner is visible
  // here only once it begins an operation, which increments the counter.
  void sample_activity(uint64_t* out) const {
    for (uint32_t i = 0; i < kSlots; ++i) {
      out[i] = region_->slots[i].activity.load(std::memory_order_acquire);
    }
  }
  bool activity_unchanged(const uint64_t* sample) const {
    for (uint32_t i = 0; i < kSlots; ++i) {
      if (region_->slots[i].activity.load(std::memory_order_acquire) != sample[i]) return false;
    }
    return true;
  }

  void note_repair() { region_->repair_pending.store(1, std::memory_order_release); }

  // True when this dead consumer's bit is the protection for an unconfirmed
  // Published row, or when a Flushing row is not proof that the unit exists.
  bool holder_must_stay(uint32_t i, uint32_t id) const {
    if (i < kMaxPublishers) return false;
    const uint32_t g = region_->slots[i].group.load(std::memory_order_relaxed);
    if (g < 1 || g > kMaxGroups) return false;
    for (uint32_t k = 0; k < kMaxSubscribers * kLoanEntries; ++k) {
      const uint64_t state = region_->pending[k].state.load(std::memory_order_acquire);
      if (detail::pending_phase(state) == detail::kPendingEmpty) continue;
      if (detail::pending_group(state) != g || detail::pending_block(state) != id) continue;
      const uint32_t phase = detail::pending_phase(state);
      if (phase == detail::kPendingPublished || phase == detail::kPendingFlushing) return true;
    }
    return false;
  }

  // Moves slot `i`'s loan `loan` on `id` into a pending row. The call that
  // creates the Published row adds one queue unit and then arms. A later
  // reclaim that finds the row still Published cannot tell whether that add
  // happened, so it does not add another unit, does not arm, and does not
  // drop the holder. Returns false only when the caller should retry because
  // the row could not be claimed yet.
  bool park_loan(uint32_t g, uint32_t id, uint32_t cell, uint32_t i, uint32_t loan,
                 uint64_t /*wait_ns*/) {
    if (i < kMaxPublishers || loan >= kLoanEntries) return false;
    const uint32_t rows = kMaxSubscribers * kLoanEntries;
    const uint32_t home = pending_home(i, loan);
    if (home >= rows) return false;
    // Adopt only the row for this loan: same group, block and cell. A cell is
    // the record identity (block and delivery attempt). Another group's row,
    // or a newer attempt of this block, is not this loan's unfinished park.
    detail::PendingRedelivery* entry = nullptr;
    bool created = false;
    auto same_cell = [&](uint32_t k) -> bool {
      const uint64_t state = region_->pending[k].state.load(std::memory_order_acquire);
      if (detail::pending_phase(state) == detail::kPendingEmpty) return false;
      return detail::pending_group(state) == g && detail::pending_block(state) == id &&
             detail::pending_cell(state) == cell;
    };
    if (same_cell(home)) entry = &region_->pending[home];
    for (uint32_t k = 0; !entry && k < rows; ++k) {
      if (k != home && same_cell(k)) entry = &region_->pending[k];
    }
    if (!entry) {
      auto claim = [&](uint32_t k) -> bool {
        auto& row = region_->pending[k];
        const uint64_t cur = row.state.load(std::memory_order_acquire);
        if (detail::pending_phase(cur) != detail::kPendingEmpty) return false;
        const uint64_t next = detail::make_pending_state(detail::pending_generation(cur) + 1,
                                                         detail::kPendingPublished, g, cell);
        uint64_t expected = cur;
        if (!row.state.compare_exchange_strong(expected, next, std::memory_order_release,
                                               std::memory_order_relaxed)) {
          return false;
        }
        SHM_PUBSUB_FAULT_POINT("pending.after_reserve");
        entry = &row;
        created = true;
        return true;
      };
      if (!claim(home)) {
        for (uint32_t k = 0; k < rows && !entry; ++k) {
          if (k != home) claim(k);
        }
      }
    }
    if (!entry) {
      note_repair();
      return false;
    }
    SHM_PUBSUB_FAULT_POINT("pending.after_publish");
    const uint64_t state = entry->state.load(std::memory_order_acquire);
    const uint32_t phase = detail::pending_phase(state);
    if (phase == detail::kPendingArmed) {
      clear_holder(id, i);
      forget_loan(i, id);
      return true;
    }
    if (!created || phase != detail::kPendingPublished) {
      // A row already published, or a flushing handoff. This reclaim cannot
      // prove the queue unit, so the original holder stays.
      note_repair();
      return true;
    }
    add_block_state(id, i, detail::kQueueUnit);
    SHM_PUBSUB_FAULT_POINT("pending.after_account");
    uint64_t seen = state;
    if (!entry->state.compare_exchange_strong(
            seen, detail::pending_with_phase(state, detail::kPendingArmed),
            std::memory_order_release, std::memory_order_relaxed)) {
      note_repair();
      return true;
    }
    clear_holder(id, i);
    forget_loan(i, id);
    return true;
  }

  bool block_queued(uint32_t g, uint32_t id) {
    auto& q = group(g).queue;
    const uint64_t d = q.dequeue_pos.load(std::memory_order_acquire);
    const uint64_t e = q.enqueue_pos.load(std::memory_order_acquire);
    if (e < d || e - d > kQueueCapacity) return false;
    for (uint64_t pos = d; pos < e; ++pos) {
      const auto& c = q.cell(pos);
      if (c.sequence.load(std::memory_order_acquire) == pos + 1 &&
          detail::cell_block(c.value.load(std::memory_order_relaxed)) == id) {
        return true;
      }
    }
    return false;
  }

  // `flushing` is the word this executor installed. The speculative ring unit
  // is added only after that word is current, and it is dropped again unless
  // the enqueue keeps it. The pending unit is dropped only by finish_pending.
  bool enqueue_pending(detail::PendingRedelivery& entry, uint32_t g, uint64_t flushing,
                       uint32_t actor) {
    const uint32_t id = detail::pending_block(flushing);
    const uint32_t cell = detail::pending_cell(flushing);
    if (id >= kBlockIds) {
      finish_pending(entry, g, flushing, false, actor);
      return true;
    }
    if (block_queued(g, id)) {
      finish_pending(entry, g, flushing, true, actor);
      return true;
    }
    add_block_state(id, actor, detail::kQueueUnit);
    SHM_PUBSUB_FAULT_POINT("pending.before_enqueue");
    if (entry.state.load(std::memory_order_acquire) != flushing) {
      if (!block_queued(g, id)) release_bits(id, detail::kQueueUnit, actor);
      return true;
    }
    if (!group(g).queue.try_enqueue(cell)) {
      release_bits(id, detail::kQueueUnit, actor);
      uint64_t seen = flushing;
      entry.state.compare_exchange_strong(
          seen, detail::pending_with_phase(flushing, detail::kPendingArmed),
          std::memory_order_release, std::memory_order_relaxed);
      SHM_PUBSUB_FAULT_POINT("pending.after_enqueue_rollback");
      return false;
    }
    SHM_PUBSUB_FAULT_POINT("pending.after_enqueue");
    finish_pending(entry, g, flushing, true, actor);
    return true;
  }

  // `observed` is the Flushing word the caller published its guard for. A
  // reread is never authorization: if the word changed, including a new
  // generation or another group, this returns without a CAS.
  FlushStep resume_flush(detail::PendingRedelivery& entry, uint32_t g, uint32_t actor,
                         uint64_t observed) {
    SHM_PUBSUB_FAULT_POINT("pending.resume_enter");
    if (entry.state.load(std::memory_order_acquire) != observed) return FlushStep::kDone;
    if (detail::pending_phase(observed) != detail::kPendingFlushing ||
        detail::pending_group(observed) != g) {
      return FlushStep::kDone;
    }
    const uint32_t id = detail::pending_block(observed);
    if (id < kBlockIds && block_queued(g, id)) {
      finish_pending(entry, g, observed, true, actor);
      return FlushStep::kDone;
    }
    if (id < kBlockIds && requeue_live(id, actor, false)) return FlushStep::kSkip;
    // Flushing does not mean the speculative unit was added. A second
    // executor does not add one and does not drop the pending unit. If this
    // is the only flushing row and no live journal names the block, full
    // recovery rearms it. Otherwise the row stays.
    uint32_t flushing_rows = 0;
    for (uint32_t k = 0; k < kMaxSubscribers * kLoanEntries; ++k) {
      const uint64_t word = region_->pending[k].state.load(std::memory_order_acquire);
      if (detail::pending_phase(word) == detail::kPendingFlushing &&
          detail::pending_block(word) == id) {
        ++flushing_rows;
      }
    }
    if (flushing_rows != 1) {
      note_repair();
      return FlushStep::kBlocked;
    }
    note_repair();
    return FlushStep::kSkip;
  }

  // `actor` must be a slot this process holds, and `counter` its activity
  // counter. Without that executor the call does not touch a row. The guard
  // is published before the CAS that moves Armed to Flushing and before the
  // speculative ring unit is added.
  void flush_pending(uint32_t g, uint32_t actor, uint64_t* counter) {
    if (g < 1 || g > kMaxGroups || actor >= kSlots || counter == nullptr) return;
    if (admit_is_closed()) return;
    bool woke = false;
    for (uint32_t k = 0; k < kMaxSubscribers * kLoanEntries; ++k) {
      auto& entry = region_->pending[k];
      const uint64_t state = entry.state.load(std::memory_order_acquire);
      if (detail::pending_group(state) != g) continue;
      const uint32_t phase = detail::pending_phase(state);
      if (phase == detail::kPendingFlushing) {
        const uint32_t id = detail::pending_block(state);
        SHM_PUBSUB_FAULT_POINT("flush.before_activity");
        begin_activity(actor, *counter, detail::kOpRequeue, id < kBlockIds ? id : detail::kNoBlock);
        std::atomic_thread_fence(std::memory_order_seq_cst);
        SHM_PUBSUB_FAULT_POINT("flush.after_activity");
        if (detail::admit_closed(region_->admit.load(std::memory_order_seq_cst))) {
          end_activity(actor, *counter);
          return;
        }
        const FlushStep step = resume_flush(entry, g, actor, state);
        end_activity(actor, *counter);
        if (step == FlushStep::kBlocked) return;
        if (step == FlushStep::kDone) woke = true;
        continue;
      }
      if (phase != detail::kPendingArmed) continue;
      const uint32_t id = detail::pending_block(state);
      if (id >= kBlockIds) continue;
      SHM_PUBSUB_FAULT_POINT("flush.before_activity");
      begin_activity(actor, *counter, detail::kOpRequeue, id);
      std::atomic_thread_fence(std::memory_order_seq_cst);
      SHM_PUBSUB_FAULT_POINT("flush.after_activity");
      if (detail::admit_closed(region_->admit.load(std::memory_order_seq_cst))) {
        end_activity(actor, *counter);
        return;
      }
      uint64_t seen = state;
      const uint64_t flushing = detail::pending_with_phase(state, detail::kPendingFlushing);
      if (!entry.state.compare_exchange_strong(seen, flushing, std::memory_order_release,
                                               std::memory_order_relaxed)) {
        end_activity(actor, *counter);
        continue;
      }
      const bool queued = enqueue_pending(entry, g, flushing, actor);
      end_activity(actor, *counter);
      SHM_PUBSUB_FAULT_POINT("pending.after_flush_return");
      if (!queued) return;
      woke = true;
    }
    if (woke) {
      std::atomic_thread_fence(std::memory_order_seq_cst);
      Publisher::wake(group(g).queue.wake, INT_MAX);
    }
  }

  // Locks a free subscriber slot so a flush that is not running inside take()
  // can journal on it. The slot stays FREE; the lock is what makes another
  // process's recover() see the journal. kSlots means none is free: the caller
  // must not modify a pending row.
  uint32_t borrow_flush_slot(uint64_t& counter) {
    for (uint32_t i = kMaxPublishers; i < kSlots; ++i) {
      if (detail::ofd_lock(fd_, i, F_WRLCK) != 0) continue;
      if (detail::lifecycle_state(slot(i).lifecycle.load(std::memory_order_acquire)) !=
          detail::kSlotFree) {
        detail::ofd_lock(fd_, i, F_UNLCK);
        continue;
      }
      counter = slot(i).activity.load(std::memory_order_relaxed) >> 32;
      return i;
    }
    return kSlots;
  }

  // `held_actor` is a free subscriber slot the caller already locks (recover).
  // Otherwise a free slot is borrowed. If none can be locked, every row is
  // left as it is. The next take() on the group journals on its own slot and
  // continues the flush once a queue cell is free. A later collect_garbage()
  // or recover() continues once it can lock a free subscriber slot.
  void flush_all_pending(uint32_t held_actor = kSlots, uint64_t* held_counter = nullptr) {
    if (held_actor < kSlots && held_counter != nullptr) {
      for (uint32_t g = 1; g <= kMaxGroups; ++g) flush_pending(g, held_actor, held_counter);
      return;
    }
    uint64_t counter = 0;
    const uint32_t actor = borrow_flush_slot(counter);
    if (actor >= kSlots) return;
    for (uint32_t g = 1; g <= kMaxGroups; ++g) flush_pending(g, actor, &counter);
    detail::ofd_lock(fd_, actor, F_UNLCK);
  }

  // Drops armed parked holds for a non-durable group whose incarnation has
  // ended. The CAS uses the word just loaded, so a row reused for another
  // group or generation is left alone. A published entry still belongs to a
  // slot holder; that slot's requeue discards it.
  void discard_pending(uint32_t g, uint32_t actor) {
    for (uint32_t k = 0; k < kMaxSubscribers * kLoanEntries; ++k) {
      auto& entry = region_->pending[k];
      const uint64_t state = entry.state.load(std::memory_order_acquire);
      if (detail::pending_group(state) != g) continue;
      if (detail::pending_phase(state) < detail::kPendingArmed) continue;
      const uint32_t id = detail::pending_block(state);
      uint64_t seen = state;
      if (!entry.state.compare_exchange_strong(seen, detail::pending_clear(state),
                                               std::memory_order_release,
                                               std::memory_order_relaxed)) {
        continue;
      }
      if (id < kBlockIds) release_bits(id, detail::kQueueUnit, actor);
      group(g).discarded.fetch_add(1, std::memory_order_relaxed);
    }
  }

  // Closes a non-durable group once every current member slot is demonstrably
  // dead. Slots in `held_locks` are already locked by this reclaimer and are
  // not unlocked here. A member that joins on a free slot during the close
  // keeps the bit it adds; this only clears bits of slots locked as dead.
  void seal_non_durable(uint32_t g, uint32_t self, uint64_t held_locks) {
    auto& rec = group(g);
    uint64_t newly = 0;
    uint64_t clear = member_bit(self);
    const uint64_t members = members_of(rec.membership.load(std::memory_order_acquire));
    for (uint32_t j = kMaxPublishers; j < kSlots; ++j) {
      if (j == self || !(members & member_bit(j))) continue;
      if (held_locks & (1ULL << j)) {
        clear |= member_bit(j);
        continue;
      }
      if (detail::ofd_lock(fd_, j, F_WRLCK) != 0) {
        for (uint32_t k = kMaxPublishers; k < kSlots; ++k) {
          if (newly & (1ULL << k)) detail::ofd_lock(fd_, k, F_UNLCK);
        }
        return;
      }
      newly |= 1ULL << j;
      clear |= member_bit(j);
    }
    SHM_PUBSUB_FAULT_POINT("group.before_sole_close");
    leave_group(g, clear, false, self);
    // Cells before open_pos belong to the incarnation that just ended, or to
    // none. Draining them leaves a member who joined the new incarnation in
    // place, and it also finishes a close the previous reclaimer died in.
    drain_group(rec, self);
    discard_pending(g, self);
    for (uint32_t k = kMaxPublishers; k < kSlots; ++k) {
      if (newly & (1ULL << k)) detail::ofd_lock(fd_, k, F_UNLCK);
    }
  }

  // The caller holds slot i's lock byte, so no owner can use the slot. The
  // steps are idempotent: a reclaimer that dies is resumed by the next one.
  // `graceful` is set when the owner itself tears down an idle endpoint.
  // Returns false, leaving the slot RECLAIMING for a later call, when live
  // endpoints did not finish their current operation within `wait_ns`.
  // `leak` is set when the dead owner may have left a block that only
  // recover() can find.
  // 1: slot freed. 0: a live writer did not finish, retry later. 2: the dead
  // holder is retained for an unconfirmed row; the slot stays RECLAIMING.
  int reclaim_slot(uint32_t i, RecoveryReport* report, uint64_t wait_ns, bool graceful, bool* leak,
                   uint64_t held_locks = 0) {
    auto& s = slot(i);
    uint64_t lc = s.lifecycle.load(std::memory_order_acquire);
    if (detail::lifecycle_state(lc) == detail::kSlotFree) return 1;
    // A reclaimer that died may have been between any two steps.
    const bool resumed = detail::lifecycle_state(lc) == detail::kSlotReclaiming;
    if (!resumed) {
      s.last_activity.store(graceful ? 0 : s.activity.load(std::memory_order_relaxed),
                            std::memory_order_relaxed);
      lc = (lc & ~detail::kStateMask) | detail::kSlotReclaiming;
      s.lifecycle.store(lc, std::memory_order_release);
    }
    const uint64_t last = s.last_activity.load(std::memory_order_relaxed);
    const uint32_t last_op = detail::activity_op(last);
    uint64_t counter = s.activity.load(std::memory_order_relaxed) >> 32;
    begin_activity(i, counter, detail::kOpReclaim, detail::kNoBlock);
    s.subscribed.store(0, std::memory_order_release);
    // Takes leave nothing behind that queue resolution and the loan table do
    // not cover, except a take that was discarding a duplicate copy of a
    // block it already held (it names the block): queue resolution cannot
    // tell whether that copy's reference was dropped yet. A release can die
    // between dropping the last reference and pushing the block; a
    // still-referenced block shows it got no further.
    bool may_leak = resumed;
    if (last_op == detail::kOpTake) {
      may_leak |= detail::activity_block(last) != detail::kNoBlock;
    } else if (last_op == detail::kOpRelease) {
      const uint32_t id = detail::activity_block(last);
      may_leak |= id >= kBlockIds || header(id).state.load(std::memory_order_acquire) == 0;
    } else if (last_op != detail::kOpIdle && last_op != detail::kOpTake) {
      may_leak = true;
    }
    if (is_publisher_slot(i)) {
      if (s.pinned.exchange(0, std::memory_order_acq_rel) && report) ++report->pins_cleared;
      if (!graceful) {
        restore_marks(i);
        Queue* queues[kMaxSubscribers + kMaxGroups];
        size_t n = 0;
        for (uint32_t j = kMaxPublishers; j < kSlots; ++j) {
          if (detail::lifecycle_state(slot(j).lifecycle.load(std::memory_order_acquire)) ==
              detail::kSlotActive) {
            queues[n++] = &slot(j).queue;
          }
        }
        for (uint32_t g = 1; g <= kMaxGroups; ++g) queues[n++] = &group(g).queue;
        if (!resolve_queues(queues, n, wait_ns, 1ULL << i, report, may_leak)) {
          end_activity(i, counter);
          return 0;
        }
        SHM_PUBSUB_FAULT_POINT("reclaim.after_resolve");
        // An in-flight publish or requeue may have added a unit that never
        // reached a queue. Local reclaim does not recount. Full recovery does.
        if (last_op == detail::kOpPublish || last_op == detail::kOpRequeue) {
          may_leak = true;
          // The absolute recount that used to run here is gone. The name stays
          // so a crash before the slot is freed is still injectable.
          SHM_PUBSUB_FAULT_POINT("recount.before_cas");
        }
      }
    } else {
      // Pairs with the fence in publish: either the publisher sees the slot
      // leave ACTIVE, or this loop sees its pin and waits.
      std::atomic_thread_fence(std::memory_order_seq_cst);
      const uint64_t bit = member_bit(i);
      const uint64_t deadline = detail::monotonic_ns() + wait_ns;
      for (;;) {
        uint64_t waiting = 0;
        for (uint32_t p = 0; p < kMaxPublishers; ++p) {
          if (slot(p).pinned.load(std::memory_order_acquire) & bit) waiting |= 1ULL << p;
        }
        // A dead publisher never touches the queue again; its mask is stale.
        if (!(waiting & live_publishers())) break;
        if (detail::monotonic_ns() > deadline) {
          end_activity(i, counter);
          return 0;
        }
        std::this_thread::yield();
      }
      SHM_PUBSUB_FAULT_POINT("reclaim.after_pin_wait");
      const uint32_t g = s.group.load(std::memory_order_relaxed);
      const bool member = g >= 1 && g <= kMaxGroups;
      if (member && !graceful) {
        // Cells this member claimed must be resolved while its holder bits
        // still show whether it converted them.
        Queue* queues[1] = {&group(g).queue};
        if (!resolve_queues(queues, 1, wait_ns, 1ULL << i, report, may_leak)) {
          end_activity(i, counter);
          return 0;
        }
      }
      if (!graceful && last_op == detail::kOpRequeue) {
        may_leak = true;
        SHM_PUBSUB_FAULT_POINT("recount.before_cas");
      }
      drain_dead_queue(s.queue, i);
      // A non-durable group with no live member is closed before the hold is
      // touched, so the hold and the backlog are discarded instead of being
      // handed to a member who joins this slot. A live member that wins the
      // membership word keeps its bit and its incarnation.
      if (member && !graceful && at_least_once(g) &&
          !detail::policy_durable(group(g).policy.load(std::memory_order_relaxed))) {
        seal_non_durable(g, i, held_locks);
      }
      if (member && !graceful && at_least_once(g) && !requeue_held(i, g, counter, wait_ns)) {
        end_activity(i, counter);
        return 0;
      }
      if (member) {
        begin_activity(i, counter, detail::kOpLeave, detail::kNoBlock);
        leave_group(g, member_bit(i), true, i);
        begin_activity(i, counter, detail::kOpReclaim, detail::kNoBlock);
      }
    }
    bool retained = false;
    for (uint32_t k = 0; k < kLoanEntries; ++k) {
      const uint32_t id = detail::cell_block(s.held[k].cell.load(std::memory_order_relaxed));
      if (id >= kBlockIds) continue;
      const bool bit_set = (header(id).state.load(std::memory_order_acquire) & (1ULL << i)) != 0;
      const uint32_t group_id = s.group.load(std::memory_order_relaxed);
      if (!graceful && bit_set &&
          (holder_must_stay(i, id) || (!is_publisher_slot(i) && group_id >= 1 &&
                                       group_id <= kMaxGroups && at_least_once(group_id)))) {
        retained = true;
        continue;
      }
      clear_holder(id, i);
      s.held[k].cell.store(detail::kNoEntry, std::memory_order_relaxed);
    }
    if (retained) {
      note_repair();
      end_activity(i, counter);
      if (leak) *leak = true;
      return 2;
    }
    s.queue.init();
    s.stats.held_loans.store(0, std::memory_order_relaxed);
    end_activity(i, counter);
    if (may_leak) {
      note_repair();
      if (leak) *leak = true;
    }
    SHM_PUBSUB_FAULT_POINT("reclaim.before_free");
    s.lifecycle.store(detail::make_lifecycle(detail::lifecycle_generation(lc), detail::kSlotFree),
                      std::memory_order_release);
    SHM_PUBSUB_FAULT_POINT("reclaim.after_free");
    return 1;
  }

  // A previous park of this loan published a row and died before forgetting
  // the loan. Phase is Published (before or after account_block) or Armed
  // (the arm CAS won, the holder bit is still set). Flushing is a different
  // executor's handoff and is not this loan's unfinished park. The cell
  // carries the attempt, so a newer generation of another block does not match.
  bool unfinished_park(uint32_t g, uint32_t id, uint32_t cell) const {
    const uint32_t rows = kMaxSubscribers * kLoanEntries;
    for (uint32_t k = 0; k < rows; ++k) {
      const uint64_t state = region_->pending[k].state.load(std::memory_order_acquire);
      const uint32_t phase = detail::pending_phase(state);
      if (phase == detail::kPendingEmpty || phase >= detail::kPendingFlushing) continue;
      if (detail::pending_group(state) == g && detail::pending_block(state) == id &&
          detail::pending_cell(state) == cell) {
        return true;
      }
    }
    return false;
  }

  // A dead member of an at-least-once group hands its loans back to the
  // group. Runs as a requeue operation so that local repair elsewhere waits
  // for it. Fails, to be retried later, while the group queue stays full.
  // An unfinished park is finished here, before redeliver(). redeliver()
  // would clear the holder and the loan and leave that Published row with
  // no owner. Before account_block the retry installs the row's queue unit;
  // after it, account_block sees the unit already present and does not add
  // another. Either retry is idempotent across a later takeover.
  bool requeue_held(uint32_t i, uint32_t g, uint64_t& counter, uint64_t wait_ns) {
    auto& s = slot(i);
    const uint64_t deadline = detail::monotonic_ns() + wait_ns;
    bool requeued = false;
    for (uint32_t k = 0; k < kLoanEntries; ++k) {
      const uint32_t entry = s.held[k].cell.load(std::memory_order_acquire);
      if (entry == detail::kNoEntry) continue;
      const uint64_t epoch = s.held[k].epoch.load(std::memory_order_relaxed);
      const uint32_t id = detail::cell_block(entry);
      if (id >= kBlockIds || !(header(id).state.load(std::memory_order_acquire) & (1ULL << i))) {
        s.held[k].cell.store(detail::kNoEntry, std::memory_order_relaxed);
        continue;
      }
      const uint32_t parked = detail::make_cell(id, detail::cell_attempt(entry) + 1);
      begin_activity(i, counter, detail::kOpRequeue, id);
      if (unfinished_park(g, id, parked)) {
        if (!park_loan(g, id, parked, i, k, wait_ns)) {
          begin_activity(i, counter, detail::kOpReclaim, detail::kNoBlock);
          return false;
        }
        requeued = true;
        begin_activity(i, counter, detail::kOpReclaim, detail::kNoBlock);
        continue;
      }
      for (;;) {
        const Status status =
            redeliver(g, id, detail::cell_attempt(entry) + 1, i, true, epoch, true);
        if (status != Status::kQueueFull) {
          requeued |= status == Status::kOk;
          break;
        }
        // The queue cannot take the hold. A durable group parks it off this
        // slot so a replacement can join and drain; waiting cannot free a
        // cell when this member was the only one and its slot is the one a
        // replacement needs. A non-durable group with a live member keeps the
        // hold on the slot until that member makes room.
        if (detail::policy_durable(group(g).policy.load(std::memory_order_relaxed)) &&
            park_loan(g, id, detail::make_cell(id, detail::cell_attempt(entry) + 1), i, k,
                      wait_ns)) {
          requeued = true;
          break;
        }
        if (detail::monotonic_ns() > deadline) {
          begin_activity(i, counter, detail::kOpReclaim, detail::kNoBlock);
          return false;
        }
        std::this_thread::yield();
      }
      begin_activity(i, counter, detail::kOpReclaim, detail::kNoBlock);
    }
    if (requeued) {
      std::atomic_thread_fence(std::memory_order_seq_cst);
      Publisher::wake(group(g).queue.wake, INT_MAX);
    }
    return true;
  }

  // Slots whose lock byte another description holds: live owners, and
  // reclaimers working on a slot. `self` is the slot being reclaimed, which
  // a constructor reclaims through its own description.
  uint64_t held_elsewhere(uint64_t self) const {
    uint64_t live = 0;
    for (uint32_t i = 0; i < kSlots; ++i) {
      if (detail::ofd_held_elsewhere(fd_, i)) live |= 1ULL << i;
    }
    return live & ~self;
  }

  // Waits until every live slot that was inside an operation has moved on,
  // so anything such a writer had half done before the call is complete.
  // Reclaimers in their passive phase (kOpReclaim) touch no shared queue.
  bool wait_for_writers(uint64_t wait_ns, uint64_t self) {
    uint64_t seen[kSlots] = {};
    uint64_t pending = 0;
    const uint64_t live = held_elsewhere(self);
    for (uint32_t i = 0; i < kSlots; ++i) {
      if (!(live & (1ULL << i))) continue;
      const uint64_t a = slot(i).activity.load(std::memory_order_acquire);
      const uint32_t op = detail::activity_op(a);
      if (op != detail::kOpIdle && op != detail::kOpReclaim) {
        seen[i] = a;
        pending |= 1ULL << i;
      }
    }
    const uint64_t deadline = detail::monotonic_ns() + wait_ns;
    while (pending) {
      SHM_PUBSUB_FAULT_POINT("repair.waiting_for_writers");
      for (uint64_t p = pending; p; p &= p - 1) {
        const uint32_t i = static_cast<uint32_t>(__builtin_ctzll(p));
        // Only a new counter ends the operation; marks within it do not.
        if ((slot(i).activity.load(std::memory_order_acquire) >> 32) != (seen[i] >> 32)) {
          pending &= ~(1ULL << i);
        }
      }
      if (!pending) break;
      if (detail::monotonic_ns() > deadline) return false;
      std::this_thread::yield();
    }
    return true;
  }

  struct StuckCell {
    Queue* queue;
    uint64_t pos;
    uint32_t group;  // 0 for a private queue
    bool hole;
  };

  // Holes are reserved, uncommitted cells; claimed cells were dequeued but
  // not released. Either kind stops the queue once it reaches it.
  void find_stuck(Queue& q, std::vector<StuckCell>& out) {
    uint32_t g = 0;
    for (uint32_t k = 1; k <= kMaxGroups; ++k) {
      if (&q == &group(k).queue) g = k;
    }
    const uint64_t d = q.dequeue_pos.load(std::memory_order_acquire);
    const uint64_t e = q.enqueue_pos.load(std::memory_order_acquire);
    if (e < d || e - d > kQueueCapacity) return;
    for (uint64_t pos = d >= kQueueCapacity ? d - kQueueCapacity : 0; pos < d; ++pos) {
      if (q.cell(pos).sequence.load(std::memory_order_acquire) == pos + 1) {
        StuckCell c = {&q, pos, g, false};
        out.push_back(c);
      }
    }
    for (uint64_t pos = d; pos < e; ++pos) {
      if (q.cell(pos).sequence.load(std::memory_order_acquire) == pos) {
        StuckCell c = {&q, pos, g, true};
        out.push_back(c);
      }
    }
  }

  // Moves a claimed cell's queue reference onto slot i's holder bit and loan
  // table so the cell can be released before the message is queued again.
  // Releasing first and enqueueing later would lose the message if the
  // process died in between; enqueueing first fails when this cell is what
  // fills the queue. Idempotent once this slot holds the block. Returns false
  // when the queue reference is already gone and this slot does not hold it.
  bool park_claimed(uint32_t i, uint32_t cell, uint64_t epoch) {
    const uint32_t id = detail::cell_block(cell);
    if (id >= kBlockIds) return false;
    auto& s = slot(i);
    bool recorded = false;
    for (uint32_t k = 0; k < kLoanEntries; ++k) {
      const uint32_t entry = s.held[k].cell.load(std::memory_order_relaxed);
      if (entry != detail::kNoEntry && detail::cell_block(entry) == id) {
        recorded = true;
        break;
      }
    }
    if (!recorded) {
      record_loan(i, cell, epoch);
      for (uint32_t k = 0; k < kLoanEntries; ++k) {
        const uint32_t entry = s.held[k].cell.load(std::memory_order_relaxed);
        if (entry != detail::kNoEntry && detail::cell_block(entry) == id) {
          recorded = true;
          break;
        }
      }
    }
    if (!recorded) return false;
    uint64_t state = header(id).state.load(std::memory_order_acquire);
    const uint64_t bit = 1ULL << i;
    bool held = (state & bit) != 0;
    while (!held) {
      if (detail::queue_refs(state) == 0) break;
      if (header(id).state.compare_exchange_weak(state, state + bit - detail::kQueueUnit,
                                                 std::memory_order_acq_rel)) {
        held = true;
        break;
      }
    }
    return held;
  }

  // True when an at-least-once claimed cell must not be queued again: it
  // belongs to an ended non-durable incarnation, or it has reached
  // max_deliveries. Accounting happens in redeliver_claimed().
  bool claim_retired(uint32_t g, uint64_t pos, uint32_t delivered) {
    auto& rec = group(g);
    const uint32_t policy = rec.policy.load(std::memory_order_relaxed);
    if (!detail::policy_durable(policy)) {
      const uint64_t seen = rec.membership.load(std::memory_order_acquire);
      if (pos < rec.open_pos.load(std::memory_order_acquire) || !members_of(seen)) return true;
    }
    const uint32_t max = detail::policy_max_deliveries(policy);
    return max && delivered >= max;
  }

  // Observes stuck cells first and live writers second. Whoever reserved or
  // claimed an observed cell did so inside an operation that the second
  // observation sees (enqueue_pos and dequeue_pos are advanced after the
  // operation is journaled). Once every such operation has ended, a cell
  // that is still stuck belongs to a dead endpoint. Holes become
  // tombstones. A claimed cell is released, and its queue reference is
  // dropped unless an untrusted holder bit on the block leaves open whether
  // the claimer already converted it; that case leaks rather than risking a
  // double release. An at-least-once cell that was not converted is parked
  // on the reclaiming member before the release, so a full queue does not
  // turn the message into dropped_newest.
  bool resolve_queues(Queue* const* queues, size_t n, uint64_t wait_ns, uint64_t self,
                      RecoveryReport* report, bool& leak) {
    std::vector<StuckCell> stuck;
    for (size_t k = 0; k < n; ++k) find_stuck(*queues[k], stuck);
    if (stuck.empty()) return true;
    if (!wait_for_writers(wait_ns, self)) return false;
    const uint32_t actor = self == 0 ? 0 : static_cast<uint32_t>(__builtin_ctzll(self));
    const uint64_t live = held_elsewhere(self);
    uint64_t trusted = 0;
    for (uint32_t i = 0; i < kSlots; ++i) {
      if ((live & (1ULL << i)) && detail::lifecycle_state(slot(i).lifecycle.load(
                                      std::memory_order_acquire)) == detail::kSlotActive) {
        trusted |= 1ULL << i;
      }
    }
    for (size_t k = 0; k < stuck.size(); ++k) {
      auto& c = stuck[k].queue->cell(stuck[k].pos);
      const uint64_t pos = stuck[k].pos;
      if (stuck[k].hole) {
        if (c.sequence.load(std::memory_order_acquire) != pos) continue;
        SHM_PUBSUB_FAULT_POINT("repair.before_tombstone");
        c.value.store(detail::kTombstone, std::memory_order_relaxed);
        uint64_t expected = pos;
        if (c.sequence.compare_exchange_strong(expected, pos + 1, std::memory_order_acq_rel)) {
          // The reference the dead publisher added for this cell is
          // dropped by the recount in that publisher's own reclamation.
          if (report) ++report->holes_filled;
        }
        continue;
      }
      uint64_t expected = pos + 1;
      if (c.sequence.load(std::memory_order_acquire) != expected) continue;
      const uint32_t cell = c.value.load(std::memory_order_relaxed);
      const uint32_t id = cell == detail::kTombstone ? cell : detail::cell_block(cell);
      const uint64_t untrusted = id < kBlockIds ? header(id).state.load(std::memory_order_acquire) &
                                                      detail::kHolderMask & ~trusted
                                                : 0;
      // Only a dead member of this group can have converted this cell. A
      // sibling group's loan of the same block is a separate delivery; treating
      // it as this claim would skip the redelivery and then let repair drop
      // the queue reference.
      const bool keep =
          stuck[k].group ? (untrusted & dead_members(stuck[k].group, live)) != 0 : untrusted != 0;
      // The queue reference now lives on the reclaiming member's holder bit.
      // Releasing the cell must not drop it a second time.
      bool transferred = false;
      if (!keep && id < kBlockIds && stuck[k].group && at_least_once(stuck[k].group)) {
        const uint32_t delivered = detail::cell_attempt(cell) + 1;
        const uint32_t owner = self ? static_cast<uint32_t>(__builtin_ctzll(self)) : kSlots;
        const bool owner_member =
            owner < kSlots && !is_publisher_slot(owner) &&
            slot(owner).group.load(std::memory_order_relaxed) == stuck[k].group;
        if (owner_member && !claim_retired(stuck[k].group, pos, delivered)) {
          const uint64_t incarnation = group(stuck[k].group).epoch.load(std::memory_order_acquire);
          const bool parked = park_claimed(owner, cell, incarnation);
          const bool refs_left =
              detail::queue_refs(header(id).state.load(std::memory_order_acquire)) != 0;
          if (!parked && refs_left) continue;
          transferred = true;
          // A death here leaves the holder bit and the loan. The next pass
          // sees the bit, releases the cell and does not drop the reference.
          SHM_PUBSUB_FAULT_POINT("repair.after_park");
        } else if (redeliver_claimed(stuck[k].group, pos, id, delivered, actor) == kClaimNoRoom) {
          // The ring has no free cell and this is not the member that can
          // park the reference. Leave the claim for that member's reclamation.
          continue;
        }
      }
      SHM_PUBSUB_FAULT_POINT("repair.before_cell_release");
      if (!c.sequence.compare_exchange_strong(expected, pos + kQueueCapacity,
                                              std::memory_order_acq_rel)) {
        continue;
      }
      if (report) ++report->cells_released;
      if (id >= kBlockIds || transferred) continue;
      if (keep) {
        // Exact when only dead members of this group hold the block and it
        // occurs nowhere else in the queue: such a bit can only come from
        // converting this very cell.
        if ((untrusted & ~dead_members(stuck[k].group, live)) ||
            occurs_elsewhere(*stuck[k].queue, pos, id)) {
          leak = true;
        }
      } else {
        release_bits(id, detail::kQueueUnit, actor);
      }
    }
    return true;
  }

  enum ClaimRedelivery { kClaimRetired, kClaimQueued, kClaimNoRoom };

  // Adds a reference for a second copy of a claimed cell's message; the
  // caller then drops the claimed cell's own reference. A non-durable group
  // only redelivers within the incarnation the claimed cell was queued for:
  // a cell before open_pos, such as one a drain or a discarding member died
  // holding, is stale. kClaimNoRoom means the ring had no free cell: nothing
  // was counted and the caller must leave the claimed cell in place. A full
  // queue is not dropped_newest while the claimed cell itself is the occupancy.
  ClaimRedelivery redeliver_claimed(uint32_t g, uint64_t pos, uint32_t id, uint32_t delivered,
                                    uint32_t actor) {
    auto& rec = group(g);
    const uint32_t policy = rec.policy.load(std::memory_order_relaxed);
    const bool durable = detail::policy_durable(policy);
    const Incarnation seen = load_incarnation(rec);
    if (!durable &&
        (pos < rec.open_pos.load(std::memory_order_acquire) || !members_of(seen.membership))) {
      rec.discarded.fetch_add(1, std::memory_order_relaxed);
      return kClaimRetired;
    }
    const uint32_t max = detail::policy_max_deliveries(policy);
    if (max && delivered >= max) {
      rec.dead_lettered.fetch_add(1, std::memory_order_relaxed);
      return kClaimRetired;
    }
    add_block_state(id, actor, detail::kQueueUnit);
    const uint32_t cell = detail::make_cell(id, delivered);
    const GroupEnqueue queued = durable ? (rec.queue.try_enqueue(cell) ? kGroupQueued : kGroupFull)
                                        : enqueue_in_incarnation(rec, cell, seen.epoch);
    if (queued == kGroupQueued) {
      rec.redelivered.fetch_add(1, std::memory_order_relaxed);
      return kClaimQueued;
    }
    add_block_state(id, actor, static_cast<uint64_t>(0) - detail::kQueueUnit);
    if (queued == kGroupWithdrawn) {
      rec.discarded.fetch_add(1, std::memory_order_relaxed);
      return kClaimRetired;
    }
    return kClaimNoRoom;
  }

  uint64_t dead_members(uint32_t g, uint64_t live) const {
    uint64_t mask = 0;
    if (g == 0) return 0;
    for (uint32_t j = kMaxPublishers; j < kSlots; ++j) {
      if (!(live & (1ULL << j)) && region_->slots[j].group.load(std::memory_order_relaxed) == g) {
        mask |= 1ULL << j;
      }
    }
    return mask;
  }

  static bool occurs_elsewhere(Queue& q, uint64_t skip, uint32_t id) {
    const uint64_t d = q.dequeue_pos.load(std::memory_order_acquire);
    const uint64_t e = q.enqueue_pos.load(std::memory_order_acquire);
    for (uint64_t pos = d >= kQueueCapacity ? d - kQueueCapacity : 0; pos < e; ++pos) {
      if (pos == skip) continue;
      const auto& c = q.cell(pos);
      const uint64_t seq = c.sequence.load(std::memory_order_acquire);
      if ((seq == pos + 1 || seq == pos || detail::cell_marked_at(seq, pos)) &&
          detail::cell_block(c.value.load(std::memory_order_relaxed)) == id) {
        return true;
      }
    }
    return false;
  }

  // Counts committed cells holding block id. Fails while the block may be
  // in transit: claimed but not released, being drained, or behind a hole
  // whose value is not written yet.
  bool count_refs(Queue& q, uint32_t id, uint32_t& refs) {
    const uint64_t d = q.dequeue_pos.load(std::memory_order_acquire);
    const uint64_t e = q.enqueue_pos.load(std::memory_order_acquire);
    if (e < d || e - d > kQueueCapacity) return false;
    for (uint64_t pos = d >= kQueueCapacity ? d - kQueueCapacity : 0; pos < d; ++pos) {
      const auto& c = q.cell(pos);
      const uint64_t seq = c.sequence.load(std::memory_order_acquire);
      if ((seq == pos + 1 || detail::cell_marked_at(seq, pos)) &&
          detail::cell_block(c.value.load(std::memory_order_relaxed)) == id) {
        return false;
      }
    }
    for (uint64_t pos = d; pos < e; ++pos) {
      const auto& c = q.cell(pos);
      const uint64_t seq = c.sequence.load(std::memory_order_acquire);
      if (seq == pos || detail::cell_marked_at(seq, pos)) return false;
      if (detail::cell_block(c.value.load(std::memory_order_relaxed)) != id) continue;
      if (seq == pos + 1) {
        ++refs;
      } else if (seq == pos + kQueueCapacity) {
        return false;
      }
    }
    return true;
  }

  // No publisher is pinned on this queue and its consumer is gone, so the
  // remaining cells can be resolved without races. A cell is marked released
  // before its reference is dropped, which makes a repeated pass harmless.
  void drain_dead_queue(Queue& q, uint32_t owner) {
    const uint64_t d = q.dequeue_pos.load(std::memory_order_acquire);
    const uint64_t e = q.enqueue_pos.load(std::memory_order_acquire);
    for (uint64_t pos = d >= kQueueCapacity ? d - kQueueCapacity : 0; pos < d; ++pos) {
      auto& c = q.cell(pos);
      uint64_t seq = c.sequence.load(std::memory_order_acquire);
      if (seq != pos + 1) continue;
      const uint32_t raw = c.value.load(std::memory_order_relaxed);
      const uint32_t id = raw == detail::kTombstone ? raw : detail::cell_block(raw);
      if (!c.sequence.compare_exchange_strong(seq, pos + kQueueCapacity,
                                              std::memory_order_acq_rel)) {
        continue;
      }
      SHM_PUBSUB_FAULT_POINT("reclaim.after_mark");
      // Claimed but never released: either the owner died before converting
      // the reference into its holder bit, or a dropping publisher died
      // before releasing the cell (it drops the reference afterwards).
      if (id < kBlockIds && !(header(id).state.load(std::memory_order_acquire) & (1ULL << owner))) {
        release_bits(id, detail::kQueueUnit, owner);
      }
    }
    for (uint64_t pos = d; pos < e && pos - d <= kQueueCapacity; ++pos) {
      auto& c = q.cell(pos);
      uint64_t seq = c.sequence.load(std::memory_order_acquire);
      if (seq != pos + 1) continue;
      const uint32_t raw = c.value.load(std::memory_order_relaxed);
      const uint32_t id = raw == detail::kTombstone ? raw : detail::cell_block(raw);
      if (!c.sequence.compare_exchange_strong(seq, pos + kQueueCapacity,
                                              std::memory_order_acq_rel)) {
        continue;
      }
      SHM_PUBSUB_FAULT_POINT("reclaim.after_mark");
      if (id < kBlockIds) release_bits(id, detail::kQueueUnit, owner);
    }
  }

  struct CellFix {
    Queue* queue;
    uint64_t pos;
    bool hole;
    uint64_t mark;  // a dead publisher's eviction mark to undo, or 0
  };

  void scan_queue(Queue& q, std::vector<uint32_t>& refs, std::vector<CellFix>& fixes,
                  RecoveryReport& rep) {
    const uint64_t d = q.dequeue_pos.load(std::memory_order_acquire);
    const uint64_t e = q.enqueue_pos.load(std::memory_order_acquire);
    if (e < d || e - d > kQueueCapacity) {
      ++rep.inconsistencies;
      return;
    }
    // Every live endpoint is idle, so a mark is a dead publisher's: before
    // the head it marks a claimed cell, at or after it a committed one.
    for (uint64_t pos = d >= kQueueCapacity ? d - kQueueCapacity : 0; pos < d; ++pos) {
      const uint64_t seq = q.cell(pos).sequence.load(std::memory_order_acquire);
      if (seq == pos + 1 || detail::cell_marked_at(seq, pos)) {
        CellFix fix = {&q, pos, false, detail::cell_marked(seq) ? seq : 0};
        fixes.push_back(fix);
      }
    }
    for (uint64_t pos = d; pos < e; ++pos) {
      const uint64_t seq = q.cell(pos).sequence.load(std::memory_order_acquire);
      const bool marked = detail::cell_marked_at(seq, pos);
      if (marked) {
        CellFix fix = {&q, pos, false, seq};
        fixes.push_back(fix);
      }
      if (seq == pos + 1 || marked) {
        const uint32_t raw = q.cell(pos).value.load(std::memory_order_relaxed);
        const uint32_t id = raw == detail::kTombstone ? raw : detail::cell_block(raw);
        if (id < kBlockIds) {
          ++refs[id];
        } else if (id != detail::kTombstone) {
          ++rep.inconsistencies;
        }
      } else if (seq == pos) {
        CellFix fix = {&q, pos, true, 0};
        fixes.push_back(fix);
      }
    }
  }

  bool count_all_refs(std::vector<uint32_t>& refs) {
    for (uint32_t id = 0; id < kBlockIds; ++id) refs[id] = 0;
    for (uint32_t j = kMaxPublishers; j < kSlots; ++j) {
      if (detail::lifecycle_state(slot(j).lifecycle.load(std::memory_order_acquire)) ==
          detail::kSlotFree) {
        continue;
      }
      for (uint32_t id = 0; id < kBlockIds; ++id) {
        uint32_t n = 0;
        if (!count_refs(slot(j).queue, id, n)) return false;
        refs[id] += n;
      }
    }
    for (uint32_t g = 1; g <= kMaxGroups; ++g) {
      for (uint32_t id = 0; id < kBlockIds; ++id) {
        uint32_t n = 0;
        if (!count_refs(group(g).queue, id, n)) return false;
        refs[id] += n;
      }
    }
    for (uint32_t p = 0; p < kMaxSubscribers * kLoanEntries; ++p) {
      const uint64_t state = region_->pending[p].state.load(std::memory_order_acquire);
      if (detail::pending_phase(state) == detail::kPendingEmpty) continue;
      const uint32_t id = detail::pending_block(state);
      if (id < kBlockIds) ++refs[id];
    }
    return true;
  }

  // One block word. The compare is the sampled holder bits and queue refs.
  // It does not read activity, the journal, liveness, pending rows, or admit.
  bool cas_block_word(uint32_t id, uint64_t observed, uint64_t computed) {
    if (observed == computed) {
      return header(id).state.load(std::memory_order_acquire) == observed;
    }
    uint64_t expected = observed;
    return header(id).state.compare_exchange_strong(expected, computed, std::memory_order_acq_rel,
                                                    std::memory_order_relaxed);
  }

  void close_admit() {
    const uint32_t cur = region_->admit.load(std::memory_order_seq_cst);
    region_->admit.store(detail::admit_closed_word(detail::admit_generation(cur)),
                         std::memory_order_seq_cst);
  }

  void reopen_admit() {
    const uint32_t cur = region_->admit.load(std::memory_order_seq_cst);
    const uint32_t next = detail::admit_next_generation(detail::admit_generation(cur));
    region_->admit.store(detail::admit_open_word(next), std::memory_order_seq_cst);
  }

  Status repair(uint64_t live, RecoveryReport& rep, uint32_t actor, const bool* locked) {
    uint64_t activity[kSlots] = {};
    for (uint32_t i = 0; i < kSlots; ++i) {
      if (!(live & (1ULL << i))) continue;
      activity[i] = slot(i).activity.load(std::memory_order_seq_cst);
      if (detail::activity_op(activity[i]) != detail::kOpIdle) return Status::kBusy;
    }
    std::vector<uint64_t> states(kBlockIds);
    std::vector<uint32_t> refs(kBlockIds, 0);
    std::vector<char> in_free(kBlockIds, 0);
    std::vector<CellFix> fixes;
    bool list_ok = region_->free_list.for_each_free([&](uint32_t id) {
      if (in_free[id]) ++rep.inconsistencies;
      in_free[id] = 1;
    });
    if (kLargeBlockCount) {
      list_ok &= region_->large_free_list.for_each_free([&](uint32_t local) {
        if (in_free[kBlockCount + local]) ++rep.inconsistencies;
        in_free[kBlockCount + local] = 1;
      });
    }
    if (!list_ok) ++rep.inconsistencies;
    for (uint32_t id = 0; id < kBlockIds; ++id) {
      states[id] = header(id).state.load(std::memory_order_acquire);
    }
    for (uint32_t j = kMaxPublishers; j < kSlots; ++j) {
      if (detail::lifecycle_state(slot(j).lifecycle.load(std::memory_order_acquire)) !=
          detail::kSlotFree) {
        scan_queue(slot(j).queue, refs, fixes, rep);
      }
    }
    for (uint32_t g = 1; g <= kMaxGroups; ++g) scan_queue(group(g).queue, refs, fixes, rep);
    // One reference per row. Two groups parked on one block contribute two.
    for (uint32_t p = 0; p < kMaxSubscribers * kLoanEntries; ++p) {
      const uint64_t state = region_->pending[p].state.load(std::memory_order_acquire);
      if (detail::pending_phase(state) == detail::kPendingEmpty) continue;
      const uint32_t id = detail::pending_block(state);
      if (id < kBlockIds) ++refs[id];
    }
    for (uint32_t i = 0; i < kSlots; ++i) {
      if (!(live & (1ULL << i))) continue;
      if (slot(i).activity.load(std::memory_order_acquire) != activity[i]) return Status::kBusy;
    }
    if (!list_ok) return Status::kCorrupted;

    // Close admission, then recheck each activity word. The block-word CAS
    // is a later step and does not repeat this check. A slot may die after
    // the check. Death does not change the block word.
    close_admit();
    SHM_PUBSUB_FAULT_POINT("recover.after_admit_close");
    std::atomic_thread_fence(std::memory_order_seq_cst);
    for (uint32_t i = 0; i < kSlots; ++i) {
      const uint64_t now = slot(i).activity.load(std::memory_order_seq_cst);
      const bool alive_slot = (live & (1ULL << i)) != 0;
      if (alive_slot) {
        if (now != activity[i] || detail::activity_op(now) != detail::kOpIdle) {
          reopen_admit();
          return Status::kBusy;
        }
      } else if (detail::lifecycle_state(slot(i).lifecycle.load(std::memory_order_acquire)) !=
                     detail::kSlotFree &&
                 detail::activity_op(now) != detail::kOpIdle &&
                 detail::activity_op(now) != detail::kOpReclaim) {
        reopen_admit();
        return Status::kBusy;
      }
    }

    // Cell repairs run before the install. A failed install leaves
    // repair_pending set and reopens admission.
    for (size_t k = 0; k < fixes.size(); ++k) {
      auto& c = fixes[k].queue->cell(fixes[k].pos);
      if (fixes[k].mark) {
        const uint64_t d = fixes[k].queue->dequeue_pos.load(std::memory_order_acquire);
        uint64_t expected = fixes[k].mark;
        // A marked cell at or after the head is committed again; a claimed
        // one is released like any claimed cell, its reference uncounted.
        const uint64_t next = fixes[k].pos < d ? fixes[k].pos + kQueueCapacity : fixes[k].pos + 1;
        if (c.sequence.compare_exchange_strong(expected, next, std::memory_order_acq_rel) &&
            fixes[k].pos < d) {
          ++rep.cells_released;
        }
        continue;
      }
      uint64_t expected = fixes[k].hole ? fixes[k].pos : fixes[k].pos + 1;
      if (fixes[k].hole) c.value.store(detail::kTombstone, std::memory_order_relaxed);
      const uint64_t next = fixes[k].hole ? fixes[k].pos + 1 : fixes[k].pos + kQueueCapacity;
      if (c.sequence.compare_exchange_strong(expected, next, std::memory_order_acq_rel)) {
        ++(fixes[k].hole ? rep.holes_filled : rep.cells_released);
      }
    }
    for (uint32_t p = 0; p < kMaxPublishers; ++p) {
      if (!(live & (1ULL << p)) && slot(p).pinned.exchange(0, std::memory_order_acq_rel)) {
        ++rep.pins_cleared;
      }
    }
    const uint64_t live_members = live >> kMaxPublishers;
    for (uint32_t g = 1; g <= kMaxGroups; ++g) {
      const uint64_t w = group(g).membership.load(std::memory_order_acquire);
      const uint64_t stale = members_of(w) & ~live_members;
      // Ends the incarnation if no live member is left, and finishes a close
      // whose leave died. The reference counts above assume nothing drains.
      if (stale || (w & detail::kGroupClosing)) leave_group(g, stale, false, actor);
      if (stale) ++rep.members_cleared;
    }
    // Cell fixes and membership changes can drop queue units. The count
    // installed below is scanned after those changes, not before.
    if (!count_all_refs(refs)) {
      reopen_admit();
      return Status::kBusy;
    }
    for (uint32_t id = 0; id < kBlockIds; ++id) {
      states[id] = header(id).state.load(std::memory_order_acquire);
    }
    bool installed = true;
    for (uint32_t id = 0; id < kBlockIds; ++id) {
      const uint64_t observed = states[id];
      // Keep every holder bit, including a dead holder that still protects a
      // Published row. The bit is dropped only after that row is Armed.
      const uint64_t computed = (observed & detail::kHolderMask) |
                                (static_cast<uint64_t>(refs[id]) << detail::kMaxHolderBits);
      if (in_free[id]) {
        if (observed != 0 || refs[id] != 0) ++rep.inconsistencies;
        continue;
      }
      const uint64_t word = header(id).state.load(std::memory_order_acquire);
      if (word != observed) {
        installed = false;
        break;
      }
      if (!cas_block_word(id, observed, computed)) {
        installed = false;
        break;
      }
      if (computed != observed) ++rep.states_repaired;
    }
    if (!installed) {
      reopen_admit();
      return Status::kBusy;
    }

    // Local reclaim may have parked a row or dropped a holder after the
    // scan. Death itself did not change the block word, so the CAS could
    // still succeed. A mismatch here is not success.
    std::vector<uint32_t> now_refs(kBlockIds, 0);
    if (!count_all_refs(now_refs)) {
      reopen_admit();
      return Status::kBusy;
    }
    for (uint32_t id = 0; id < kBlockIds; ++id) {
      if (in_free[id]) continue;
      const uint64_t word = header(id).state.load(std::memory_order_acquire);
      if (detail::queue_refs(word) != now_refs[id] ||
          (word & detail::kHolderMask) != (states[id] & detail::kHolderMask)) {
        reopen_admit();
        return Status::kBusy;
      }
    }

    for (uint32_t p = 0; p < kMaxSubscribers * kLoanEntries; ++p) {
      auto& row = region_->pending[p];
      const uint64_t state = row.state.load(std::memory_order_acquire);
      const uint32_t phase = detail::pending_phase(state);
      if (phase == detail::kPendingPublished) {
        uint64_t seen = state;
        row.state.compare_exchange_strong(seen,
                                          detail::pending_with_phase(state, detail::kPendingArmed),
                                          std::memory_order_release, std::memory_order_relaxed);
      } else if (phase == detail::kPendingFlushing) {
        const uint32_t id = detail::pending_block(state);
        if (id < kBlockIds && !requeue_live(id, kSlots, false)) {
          uint64_t seen = state;
          row.state.compare_exchange_strong(
              seen, detail::pending_with_phase(state, detail::kPendingArmed),
              std::memory_order_release, std::memory_order_relaxed);
        }
      }
    }
    for (uint32_t i = 0; i < kSlots; ++i) {
      if (live & (1ULL << i)) continue;
      if (detail::lifecycle_state(slot(i).lifecycle.load(std::memory_order_acquire)) ==
          detail::kSlotFree) {
        continue;
      }
      for (uint32_t k = 0; k < kLoanEntries; ++k) {
        const uint32_t id =
            detail::cell_block(slot(i).held[k].cell.load(std::memory_order_relaxed));
        if (id >= kBlockIds || holder_must_stay(i, id)) continue;
        clear_holder(id, i);
        slot(i).held[k].cell.store(detail::kNoEntry, std::memory_order_relaxed);
      }
      for (uint32_t id = 0; id < kBlockIds; ++id) {
        if ((header(id).state.load(std::memory_order_acquire) & (1ULL << i)) == 0) continue;
        if (holder_must_stay(i, id)) continue;
        clear_holder(id, i);
      }
      bool still = false;
      for (uint32_t id = 0; id < kBlockIds; ++id) {
        if (header(id).state.load(std::memory_order_acquire) & (1ULL << i)) still = true;
      }
      if (!still && locked && locked[i]) {
        const uint64_t lc = slot(i).lifecycle.load(std::memory_order_acquire);
        slot(i).queue.init();
        slot(i).lifecycle.store(
            detail::make_lifecycle(detail::lifecycle_generation(lc), detail::kSlotFree),
            std::memory_order_release);
        ++rep.slots_reclaimed;
      }
    }
    // A release may start after the earlier activity check. Admission is
    // already closed, so that release drops its holder and leaves a zero
    // word unpushed. Recheck idle immediately before the free-list update.
    // A busy live slot can still be inside push_free from before the close.
    std::atomic_thread_fence(std::memory_order_seq_cst);
    for (uint32_t i = 0; i < kSlots; ++i) {
      const uint64_t now = slot(i).activity.load(std::memory_order_seq_cst);
      if ((live & (1ULL << i)) != 0) {
        if (detail::activity_op(now) != detail::kOpIdle) {
          reopen_admit();
          return Status::kBusy;
        }
      } else if (detail::lifecycle_state(slot(i).lifecycle.load(std::memory_order_acquire)) !=
                     detail::kSlotFree &&
                 detail::activity_op(now) != detail::kOpIdle &&
                 detail::activity_op(now) != detail::kOpReclaim) {
        reopen_admit();
        return Status::kBusy;
      }
    }
    SHM_PUBSUB_FAULT_POINT("recover.before_orphan_push");
    // Dead-holder clears ran while admission was closed, so they left any
    // zero word for this sweep. The free list rejects a completed second
    // push, but the uniqueness rule is the idle window: only a zero word
    // that is not already free is pushed.
    for (uint32_t id = 0; id < kBlockIds; ++id) in_free[id] = 0;
    region_->free_list.for_each_free([&](uint32_t id) { in_free[id] = 1; });
    if (kLargeBlockCount) {
      region_->large_free_list.for_each_free(
          [&](uint32_t local) { in_free[kBlockCount + local] = 1; });
    }
    for (uint32_t id = 0; id < kBlockIds; ++id) {
      if (in_free[id]) continue;
      const uint64_t word = header(id).state.load(std::memory_order_acquire);
      if (word != 0) continue;
      push_free(id, true);
      ++rep.orphans_freed;
    }
    std::vector<uint32_t> final_refs(kBlockIds, 0);
    if (!count_all_refs(final_refs)) {
      reopen_admit();
      return Status::kBusy;
    }
    for (uint32_t id = 0; id < kBlockIds; ++id) in_free[id] = 0;
    bool free_ok = region_->free_list.for_each_free([&](uint32_t id) { in_free[id] = 1; });
    if (kLargeBlockCount) {
      free_ok &= region_->large_free_list.for_each_free(
          [&](uint32_t local) { in_free[kBlockCount + local] = 1; });
    }
    if (!free_ok) {
      reopen_admit();
      return Status::kCorrupted;
    }
    for (uint32_t id = 0; id < kBlockIds; ++id) {
      const uint64_t word = header(id).state.load(std::memory_order_acquire);
      const bool free_now = word == 0;
      if (free_now != (in_free[id] != 0)) {
        reopen_admit();
        return Status::kBusy;
      }
      // A zero word on the free list is not enough. Named owners must also
      // be zero. Skipping this check lets recover() return kOk while a free
      // block is still named by a cell or a pending row.
      if (free_now) {
        if (final_refs[id] != 0) {
          reopen_admit();
          return Status::kBusy;
        }
        continue;
      }
      if (detail::queue_refs(word) != final_refs[id]) {
        reopen_admit();
        return Status::kBusy;
      }
    }
    std::atomic_thread_fence(std::memory_order_seq_cst);
    for (uint32_t i = 0; i < kSlots; ++i) {
      if ((live & (1ULL << i)) == 0) continue;
      if (detail::activity_op(slot(i).activity.load(std::memory_order_seq_cst)) !=
          detail::kOpIdle) {
        reopen_admit();
        return Status::kBusy;
      }
    }
    for (uint32_t p = 0; p < kMaxSubscribers * kLoanEntries; ++p) {
      const uint32_t phase =
          detail::pending_phase(region_->pending[p].state.load(std::memory_order_acquire));
      if (phase == detail::kPendingPublished || phase == detail::kPendingFlushing) {
        reopen_admit();
        return Status::kBusy;
      }
    }
    SHM_PUBSUB_FAULT_POINT("pending.before_full_repair");
    reopen_admit();
    return Status::kOk;
  }

  static Snapshot make_snapshot(const Region& region, const char* blocks, int fd) {
    Snapshot snap;
    snap.layout_version = region.version;
    snap.config_hash = region.config_hash;
    snap.block_count = kBlockCount;
    snap.block_size = kBlockSize;
    snap.queue_capacity = kQueueCapacity;
    uint32_t free_blocks = 0;
    snap.free_list_consistent = region.free_list.for_each_free([&](uint32_t id) {
      ++free_blocks;
      snap.free_ids.push_back(id);
    });
    snap.free_blocks = free_blocks;
    snap.large_block_count = kLargeBlockCount;
    snap.large_block_size = kLargeBlockSize;
    if (kLargeBlockCount) {
      uint32_t large_free = 0;
      snap.free_list_consistent &=
          region.large_free_list.for_each_free([&](uint32_t) { ++large_free; });
      snap.large_free_blocks = large_free;
    }
    snap.blocks.resize(kBlockIds);
    for (uint32_t id = 0; id < kBlockIds; ++id) {
      const uint64_t state = reinterpret_cast<const detail::BlockHeader*>(blocks + block_offset(id))
                                 ->state.load(std::memory_order_acquire);
      snap.blocks[id].queue_refs = static_cast<uint32_t>(detail::queue_refs(state));
      snap.blocks[id].holder_bits = state & detail::kHolderMask;
    }
    for (uint32_t i = 0; i < kSlots; ++i) {
      const auto& s = region.slots[i];
      const uint64_t lc = s.lifecycle.load(std::memory_order_acquire);
      const uint64_t act = s.activity.load(std::memory_order_acquire);
      SlotInfo info;
      info.index = i;
      info.publisher = is_publisher_slot(i);
      info.live = detail::ofd_held_elsewhere(fd, i);
      info.state = static_cast<uint32_t>(detail::lifecycle_state(lc));
      info.generation = detail::lifecycle_generation(lc);
      info.pid = s.pid.load(std::memory_order_relaxed);
      info.group = s.group.load(std::memory_order_relaxed);
      info.subscribed = s.subscribed.load(std::memory_order_relaxed) != 0;
      info.pins = s.pinned.load(std::memory_order_relaxed);
      info.queue_depth = info.publisher ? 0 : s.queue.size_approx();
      info.held_loans = s.stats.held_loans.load(std::memory_order_relaxed);
      info.op = detail::activity_op(act);
      info.op_block = detail::activity_block(act);
      info.published = s.stats.published.load(std::memory_order_relaxed);
      info.taken = s.stats.taken.load(std::memory_order_relaxed);
      info.dropped_newest = s.stats.dropped_newest.load(std::memory_order_relaxed);
      info.dropped_oldest = s.stats.dropped_oldest.load(std::memory_order_relaxed);
      snap.slots.push_back(info);
    }
    for (uint32_t g = 1; g <= kMaxGroups; ++g) {
      const auto& rec = region.groups[g];
      GroupInfo info;
      info.id = g;
      const uint64_t membership = rec.membership.load(std::memory_order_relaxed);
      info.member_mask = members_of(membership);
      info.members = static_cast<uint32_t>(__builtin_popcountll(info.member_mask));
      info.epoch = rec.epoch.load(std::memory_order_relaxed);
      const uint32_t policy = rec.policy.load(std::memory_order_relaxed);
      info.policy_set = (policy & detail::kPolicySet) != 0;
      info.overflow = static_cast<Overflow>(detail::policy_overflow(policy));
      info.durable = detail::policy_durable(policy);
      info.delivery = static_cast<Delivery>(detail::policy_delivery(policy));
      info.max_deliveries = detail::policy_max_deliveries(policy);
      info.queue_depth = rec.queue.size_approx();
      info.dropped_newest = rec.dropped_newest.load(std::memory_order_relaxed);
      info.dropped_oldest = rec.dropped_oldest.load(std::memory_order_relaxed);
      info.redelivered = rec.redelivered.load(std::memory_order_relaxed);
      info.dead_lettered = rec.dead_lettered.load(std::memory_order_relaxed);
      info.discarded = rec.discarded.load(std::memory_order_relaxed);
      snap.groups.push_back(info);
    }
    auto note_queue = [&](const detail::MpmcQueue<kQueueCapacity>& q) {
      const uint64_t d = q.dequeue_pos.load(std::memory_order_acquire);
      const uint64_t e = q.enqueue_pos.load(std::memory_order_acquire);
      if (e < d || e - d > kQueueCapacity) return;
      for (uint64_t pos = d; pos < e; ++pos) {
        const auto& c = q.cell(pos);
        if (c.sequence.load(std::memory_order_acquire) != pos + 1) continue;
        const uint32_t raw = c.value.load(std::memory_order_relaxed);
        const uint32_t id = raw == detail::kTombstone ? raw : detail::cell_block(raw);
        if (id < kBlockIds) snap.referenced_blocks.push_back(id);
      }
    };
    for (uint32_t i = kMaxPublishers; i < kSlots; ++i) {
      note_queue(region.slots[i].queue);
      for (uint32_t k = 0; k < kLoanEntries; ++k) {
        const uint32_t raw = region.slots[i].held[k].cell.load(std::memory_order_acquire);
        if (raw == detail::kNoEntry) continue;
        const uint32_t id = detail::cell_block(raw);
        if (id < kBlockIds) snap.referenced_blocks.push_back(id);
      }
    }
    for (uint32_t g = 1; g <= kMaxGroups; ++g) note_queue(region.groups[g].queue);
    const uint32_t pending_n = kMaxSubscribers * kLoanEntries;
    for (uint32_t p = 0; p < pending_n; ++p) {
      const uint64_t state = region.pending[p].state.load(std::memory_order_acquire);
      if (detail::pending_phase(state) == detail::kPendingEmpty) continue;
      const uint32_t id = detail::pending_block(state);
      if (id < kBlockIds) {
        snap.pending_blocks.push_back(id);
        snap.pending_rows.push_back(p);
        snap.pending_groups.push_back(detail::pending_group(state));
        typename Snapshot::PendingState row;
        row.row = p;
        row.block = id;
        row.group = detail::pending_group(state);
        row.phase = detail::pending_phase(state);
        row.generation = detail::pending_generation(state);
        row.attempt = detail::pending_attempt(state);
        snap.pending.push_back(row);
        snap.referenced_blocks.push_back(id);
      }
    }
    return snap;
  }

  Options options_;
  std::atomic<uint64_t> next_heal_ns_{0};
  std::atomic<uint64_t> next_pool_heal_ns_{0};
  int fd_ = -1;
  int probe_fd_ = -1;
  Region* region_ = nullptr;
  char* blocks_ = nullptr;
  std::mutex mutex_;
};

template <class C>
constexpr uint32_t Topic<C>::kBlockCount;
template <class C>
constexpr uint32_t Topic<C>::kBlockSize;
template <class C>
constexpr uint32_t Topic<C>::kQueueCapacity;
template <class C>
constexpr uint32_t Topic<C>::kMaxPublishers;
template <class C>
constexpr uint32_t Topic<C>::kMaxSubscribers;
template <class C>
constexpr uint32_t Topic<C>::kMaxGroups;
template <class C>
constexpr uint32_t Topic<C>::kMaxLoansPerPublisher;
template <class C>
constexpr uint32_t Topic<C>::kMaxLoansPerSubscriber;
template <class C>
constexpr uint32_t Topic<C>::kLoanEntries;
template <class C>
constexpr uint32_t Topic<C>::kSlots;
template <class C>
constexpr size_t Topic<C>::kMaxPayload;
template <class C>
constexpr uint32_t Topic<C>::kLargeBlockCount;
template <class C>
constexpr uint32_t Topic<C>::kLargeBlockSize;
template <class C>
constexpr uint32_t Topic<C>::kBlockIds;
template <class C>
constexpr size_t Topic<C>::kMaxLargePayload;
template <class C>
constexpr uint64_t Topic<C>::kRequiredBlocks;

}  // namespace shm_pubsub

#endif  // SHM_PUBSUB_SHM_PUBSUB_HPP_
