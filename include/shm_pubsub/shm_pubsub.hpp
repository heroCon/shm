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

  static_assert(kBlockSize % 64 == 0 && kBlockSize > sizeof(detail::BlockHeader),
                "kBlockSize must be a multiple of 64 larger than the block header");
  static_assert(kBlockCount >= 1 && kBlockIds < detail::kNoBlock, "kBlockCount out of range");
  static_assert(kLargeBlockCount == 0 ||
                    (kLargeBlockSize % 64 == 0 && kLargeBlockSize > kBlockSize),
                "kLargeBlockSize must be a multiple of 64 larger than kBlockSize");
  static_assert(kMaxPublishers >= 1, "kMaxPublishers must be at least 1");
  static_assert(kMaxSubscribers >= 1, "kMaxSubscribers must be at least 1");
  static_assert(kSlots <= detail::kMaxHolderBits, "at most 56 endpoints per topic");
  static_assert(kMaxSubscribers + 2 * kMaxGroups <= detail::kMaxQueueRefs,
                "too many queues for the 8-bit queue reference count");
  static_assert(kSlots < detail::kFlushByte, "lock bytes overlap");
  static_assert(kMaxGroups <= 64, "kMaxGroups must be at most 64");
  static_assert(kMaxGroups < 128 && kSlots < 63, "pending state fields");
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

    void begin(uint32_t op, uint32_t id) { topic_->begin_activity(slot_, counter_, op, id); }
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
      h.state.store(1ULL << slot_, std::memory_order_release);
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
      detail::BlockHeader& h = topic_->header(id);
      h.state.fetch_add(detail::kQueueUnit, std::memory_order_relaxed);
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
          h.state.fetch_sub(detail::kQueueUnit, std::memory_order_relaxed);
          return kWithdrawn;
        }
        if (overflow == Overflow::kBlock) {
          // The caller retries once it is outside the operation.
          h.state.fetch_sub(detail::kQueueUnit, std::memory_order_relaxed);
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
          h.state.fetch_sub(detail::kQueueUnit, std::memory_order_relaxed);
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
            topic_->release_bits(old, detail::kQueueUnit);
            dropped_oldest.fetch_add(1, std::memory_order_relaxed);
            ++r.dropped_oldest;
          }
        }
      }
      h.state.fetch_sub(detail::kQueueUnit, std::memory_order_relaxed);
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
      topic_->release_bits(id, 1ULL << slot_);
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
        topic_->leave_group(group_, member_bit(slot_), true);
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
      // full. Move it back once a cell is free, including when the queue
      // looks empty. A non-durable member never flushes pending rows: its
      // group's old messages are discarded, not redelivered to a new member.
      if (group_ && !discards_stale_) {
        FlushJournal journal(topic_, slot_, &counter_);
        topic_->flush_pending(group_, &journal, kHealWaitNs, slot_);
      }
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
          topic_->release_bits(id, detail::kQueueUnit);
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
          topic_->release_bits(id, detail::kQueueUnit);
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
        topic_->header(id).state.fetch_add((1ULL << slot_) - detail::kQueueUnit,
                                           std::memory_order_acq_rel);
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

    void begin(uint32_t op, uint32_t id) { topic_->begin_activity(slot_, counter_, op, id); }
    void end() { topic_->end_activity(slot_, counter_); }

    void release_loan(uint32_t id) {
      begin(detail::kOpRelease, id);
      topic_->release_bits(id, 1ULL << slot_);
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
  // endpoint is mid-operation; returns kBusy when it sees none, and when an
  // endpoint that resumed after the scan kept changing a word that needed
  // repair. After such an unfinished repair the next collect_garbage() tries
  // again. kOk means that everything the scan found was repaired. kCorrupted
  // means the scan found damage recovery cannot undo: an unreadable free list
  // or queue, or a free block that is still referenced.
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
        region_->pending.init();
        for (uint32_t id = 0; id < kBlockIds; ++id) {
          new (&header(id)) detail::BlockHeader();
          header(id).state.store(0, std::memory_order_relaxed);
        }
        region_->init_state.store(detail::kReady, std::memory_order_release);
      } else {
        const auto deadline = std::chrono::steady_clock::now() + options_.initialization_timeout;
        while (region_->init_state.load(std::memory_order_acquire) != detail::kReady) {
          if (std::chrono::steady_clock::now() > deadline) {
            throw std::runtime_error("shared-memory initialization timeout");
          }
          std::this_thread::sleep_for(std::chrono::milliseconds(1));
        }
        if (region_->magic != detail::kMagic) {
          throw std::runtime_error("shared-memory layout or configuration mismatch");
        }
        if (region_->version != detail::kLayoutVersion) {
          char message[128];
          std::snprintf(message, sizeof(message),
                        "shared-memory layout version mismatch: region %u, this build %u",
                        static_cast<unsigned>(region_->version),
                        static_cast<unsigned>(detail::kLayoutVersion));
          throw std::runtime_error(message);
        }
        if (region_->config_hash != detail::config_hash<Config>() || region_->region_size != size) {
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
        // Only the error text depends on the header. A ready region whose
        // magic matches gets the version message when the version differs and
        // otherwise, with the version confirmed equal, the configuration
        // message: the size differs but it is not a known other layout.
        // Anything else keeps the size message. This never changes the reject.
        uint32_t init_state = 0;
        uint32_t version = 0;
        uint64_t magic = 0;
        const bool ready =
            pread(fd_, &init_state, sizeof(init_state), 0) ==
                static_cast<ssize_t>(sizeof(init_state)) &&
            init_state == detail::kReady &&
            pread(fd_, &version, sizeof(version), 4) == static_cast<ssize_t>(sizeof(version)) &&
            pread(fd_, &magic, sizeof(magic), 8) == static_cast<ssize_t>(sizeof(magic));
        if (ready && magic == detail::kMagic) {
          if (version != detail::kLayoutVersion) {
            char message[128];
            std::snprintf(message, sizeof(message),
                          "shared-memory layout version mismatch: region %u, this build %u",
                          static_cast<unsigned>(version),
                          static_cast<unsigned>(detail::kLayoutVersion));
            throw std::runtime_error(message);
          }
          throw std::runtime_error("shared-memory layout or configuration mismatch");
        }
        throw std::runtime_error("shared-memory layout size mismatch");
      }
      std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
  }

  static constexpr uint64_t kReclaimWaitNs = 100000000;
  // Data-path healing must not hold up the caller for long.
  static constexpr uint64_t kHealWaitNs = 1000000;
  static constexpr uint32_t kPoolHealAttempts = 3;
  // Scans per recover() when a live endpoint changes a word under repair.
  static constexpr uint32_t kRepairAttempts = 3;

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
      if (reclaim_slot(i, &rep, wait_ns, false, &leak, 1ULL << i)) ++reclaimed;
      detail::ofd_lock(fd_, i, F_UNLCK);
    }
    flush_for_collect(wait_ns);
    rep.slots_reclaimed = static_cast<uint32_t>(reclaimed);
    if ((reclaimed && leak) || region_->repair_pending.load(std::memory_order_acquire)) {
      RecoveryReport full;
      rep.full_repair = true;
      rep.full_repair_status = recover_locked(&full, wait_ns);
      rep.orphans_freed = full.orphans_freed;
      rep.states_repaired = full.states_repaired;
      rep.members_cleared = full.members_cleared;
      rep.inconsistencies = full.inconsistencies;
    } else {
      // W3 + W4: recover_locked() wakes waiters on every return path, so a
      // collect that runs no recovery must do the same itself. An earlier
      // recoverer may have cleared repair_pending and died before waking. The
      // wake_after_recovery() call starts with a single seq_cst fence and
      // then reads every wake word with relaxed loads.
      wake_after_recovery();
    }
    if (report) *report = rep;
    return reclaimed;
  }

  // Asks for a full repair and returns the new request count. Release: a
  // recovery that reads the count also sees the damage it was raised for.
  uint32_t request_repair() {
    uint32_t count = region_->repair_pending.fetch_add(1, std::memory_order_acq_rel) + 1;
    if (count == 0) count = region_->repair_pending.fetch_add(1, std::memory_order_acq_rel) + 1;
    return count;
  }
  // Takes back the caller's own request. Only for a caller that holds
  // kFlushByte, which keeps recover() from clearing the count in between.
  void withdraw_repair() { region_->repair_pending.fetch_sub(1, std::memory_order_acq_rel); }

  // Flushes parked holds for collect_garbage(). This process may have no
  // endpoint slot to journal the flush in, so it holds kFlushByte, which tells
  // recovery that the flusher is alive, and a repair request, which outlives
  // it if it dies. Skipped while another maintenance call has the byte; members
  // still flush in take(). Costs a scan of the table and no system call when
  // nothing is parked.
  void flush_for_collect(uint64_t wait_ns) {
    if (!has_flushable()) return;
    if (detail::ofd_lock(fd_, detail::kFlushByte, F_WRLCK) != 0) return;
    request_repair();
    flush_all_pending(wait_ns);
    withdraw_repair();
    detail::ofd_lock(fd_, detail::kFlushByte, F_UNLCK);
  }

  // A live endpoint is flushing. Its pending row's unit can move onto a queue
  // cell while the block is being recounted, so recounting now could miss it.
  bool flush_in_progress() const {
    for (uint32_t i = kMaxPublishers; i < kSlots; ++i) {
      const uint64_t activity = region_->slots[i].activity.load(std::memory_order_acquire);
      if (detail::activity_op(activity) == detail::kOpFlush && detail::ofd_held_elsewhere(fd_, i)) {
        return true;
      }
    }
    return false;
  }

  Status recover_locked(RecoveryReport* report, uint64_t wait_ns = kReclaimWaitNs) {
    const Status status = recover_locked_body(report, wait_ns);
    // W3 + W4: every return path compensates for a repairer that died after
    // modifying shared state and before waking waiters. wake_after_recovery()
    // takes one seq_cst fence and then reads each wake word with a relaxed
    // load; without waiters it makes no system call.
    wake_after_recovery();
    return status;
  }

  Status recover_locked_body(RecoveryReport* report, uint64_t wait_ns) {
    RecoveryReport rep;
    if (detail::ofd_lock(fd_, detail::kMaintenanceByte, F_WRLCK) != 0) return Status::kBusy;
    // Someone else is flushing, running or stopped. Reclaiming a slot below can
    // already recount a block, so this comes before any change.
    const bool flush_locked = detail::ofd_lock(fd_, detail::kFlushByte, F_WRLCK) == 0;
    if (!flush_locked || flush_in_progress()) {
      if (flush_locked) detail::ofd_lock(fd_, detail::kFlushByte, F_UNLCK);
      detail::ofd_lock(fd_, detail::kMaintenanceByte, F_UNLCK);
      return Status::kBusy;
    }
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
    bool any_corrupted = false;
    for (uint32_t i = 0; i < kSlots; ++i) {
      locked[i] = detail::ofd_lock(fd_, i, F_WRLCK) == 0;
      if (!locked[i]) {
        // A live endpoint or a concurrent reclaimer; repair() decides by
        // activity, not by whether this call could lock the slot.
        live |= 1ULL << i;
        continue;
      }
      held_locks |= 1ULL << i;
      if (detail::lifecycle_state(slot(i).lifecycle.load(std::memory_order_acquire)) ==
          detail::kSlotFree) {
        continue;
      }
      bool slot_corrupted = false;
      const bool done = reclaim_slot(i, &rep, wait_ns, false, nullptr, held_locks, &slot_corrupted);
      if (done) ++rep.slots_reclaimed;
      if (slot_corrupted) {
        any_corrupted = true;
      } else if (!done) {
        requeue_pending = true;
      }
    }
    Status status = Status::kBusy;
    if (!requeue_pending && !flush_in_progress()) {
      // Raised before the first write, so a recovery that dies from here on is
      // repeated, and before the scan, so the count covers exactly the
      // requests whose damage the scan can see.
      const uint32_t answered = request_repair();
      flush_all_pending(wait_ns);
      bool started = false;
      bool rearmed = false;
      for (uint32_t attempt = 0; attempt < kRepairAttempts; ++attempt) {
        bool applied = false;
        status = repair(live, rep, applied, rearmed);
        started |= applied;
        // Scan again only when this scan's repairs lost a race.
        if (status != Status::kBusy || !applied) break;
      }
      if (rearmed) flush_all_pending(wait_ns);
      if (status == Status::kOk && !any_corrupted) {
        // A request made since then fails this CAS and stays for the next call.
        uint32_t expected = answered;
        region_->repair_pending.compare_exchange_strong(expected, 0, std::memory_order_acq_rel,
                                                        std::memory_order_relaxed);
      } else if (!started) {
        withdraw_repair();
      }
    }
    detail::ofd_lock(fd_, detail::kFlushByte, F_UNLCK);
    for (uint32_t i = 0; i < kSlots; ++i) {
      if (locked[i]) detail::ofd_lock(fd_, i, F_UNLCK);
    }
    detail::ofd_lock(fd_, detail::kMaintenanceByte, F_UNLCK);
    if (any_corrupted) status = Status::kCorrupted;
    if (report) *report = rep;
    return status;
  }

  void close_region() {
    if (region_) {
      munmap(region_, detail::region_size<Config>());
      region_ = nullptr;
      blocks_ = nullptr;
    }
    if (fd_ >= 0) {
      close(fd_);
      fd_ = -1;
    }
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
          !reclaim_slot(i, nullptr, kReclaimWaitNs, false, nullptr)) {
        detail::ofd_lock(fd, i, F_UNLCK);
        contended = true;
        continue;
      }
      return i;
    }
    return last;
  }

  // Returns the slot's activity counter. Counters never restart, so recovery
  // cannot mistake a reused slot for an untouched one.
  uint64_t activate(uint32_t i) {
    auto& s = slot(i);
    const uint64_t lc = s.lifecycle.load(std::memory_order_acquire);
    const uint64_t counter = s.activity.load(std::memory_order_relaxed) >> 32;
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

  void release_bits(uint32_t id, uint64_t bits) {
    const uint64_t previous = header(id).state.fetch_sub(bits, std::memory_order_acq_rel);
    if (previous == bits) {
      SHM_PUBSUB_FAULT_POINT("release.before_push");
      push_free(id);
    }
  }

  // Clears a dead slot's holder bit, releasing the block if it was the last
  // reference.
  bool clear_holder(uint32_t id, uint32_t i) {
    const uint64_t bit = 1ULL << i;
    uint64_t state = header(id).state.load(std::memory_order_acquire);
    while (state & bit) {
      if (header(id).state.compare_exchange_weak(state, state - bit, std::memory_order_acq_rel)) {
        if (state == bit) {
          SHM_PUBSUB_FAULT_POINT("release.before_push");
          push_free(id);
        }
        return true;
      }
    }
    return false;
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

  // Marks a take()'s flush in its slot's activity word from the first row it
  // touches, so a take() that finds nothing parked writes nothing.
  class FlushJournal {
   public:
    FlushJournal(Topic* topic, uint32_t slot_index, uint64_t* counter)
        : topic_(topic), slot_(slot_index), counter_(counter) {}
    ~FlushJournal() {
      if (open_) topic_->end_activity(slot_, *counter_);
    }
    FlushJournal(const FlushJournal&) = delete;
    FlushJournal& operator=(const FlushJournal&) = delete;
    void open() {
      if (open_) return;
      topic_->begin_activity(slot_, *counter_, detail::kOpFlush, detail::kNoBlock);
      open_ = true;
    }

   private:
    Topic* topic_;
    uint32_t slot_;
    uint64_t* counter_;
    bool open_ = false;
  };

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
  void leave_group(uint32_t g, uint64_t bits, bool drain) {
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
      drain_group(rec);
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
  void drain_group(GroupRecord& rec) {
    const uint64_t limit = rec.open_pos.load(std::memory_order_acquire);
    uint64_t pos;
    uint32_t id;
    while (rec.queue.try_claim_before(limit, pos, id)) {
      rec.queue.release(pos);
      SHM_PUBSUB_FAULT_POINT("group.drain_after_release");
      id = detail::cell_block(id);
      if (id < kBlockIds) {
        release_bits(id, detail::kQueueUnit);
        rec.discarded.fetch_add(1, std::memory_order_relaxed);
      }
    }
  }

  void wake_space(uint32_t g) { wake_space(group(g)); }
  void wake_space(GroupRecord& rec) {
    // Pairs with the fence in deliver_blocking(). Callers that wake several
    // words in a row use wake_space_relaxed() under one fence of their own;
    // this entry point keeps its fence because take() and the publisher call
    // it on its own.
    std::atomic_thread_fence(std::memory_order_seq_cst);
    wake_space_relaxed(rec);
  }

  // Requires a seq_cst fence by the caller after every state change this wake
  // must order and before the first wake word is read.
  void wake_space_relaxed(GroupRecord& rec) {
    detail::WakeWord& w = rec.space;
    if (w.waiters.load(std::memory_order_relaxed) == 0) return;
    w.generation.fetch_add(1, std::memory_order_release);
    detail::futex_wake(&w.generation, INT_MAX);
  }

  // Same requirement as wake_space_relaxed().
  void wake_readers_relaxed(Queue& q) { Publisher::wake(q.wake, INT_MAX); }

  // W3 + W4: every recovery return wakes all readers and space waiters
  // unconditionally. ONE seq_cst fence at the start orders every state
  // change made before this call against every wake word read below; the
  // reads themselves are relaxed, and without waiters no system call is made.
  //
  // The fence is required, and it may not be weakened to acquire/release:
  // waiters do `waiters.fetch_add` -> seq_cst fence -> recheck (see
  // deliver_blocking() and wait_take()). The two fences are totally ordered,
  // so either the waker's changes precede the waiter's recheck and the waiter
  // sees them, or the waiter's increment precedes the waker's read and the
  // waker sees `waiters != 0`. That is the Dekker pattern, which needs
  // StoreLoad ordering. One fence per wake word would add no guarantee.
  void wake_after_recovery() {
    std::atomic_thread_fence(std::memory_order_seq_cst);
    for (uint32_t g = 1; g <= kMaxGroups; ++g) {
      wake_readers_relaxed(group(g).queue);
      wake_space_relaxed(group(g));
    }
    for (uint32_t j = kMaxPublishers; j < kSlots; ++j) {
      if (detail::lifecycle_state(slot(j).lifecycle.load(std::memory_order_acquire)) !=
          detail::kSlotFree) {
        wake_readers_relaxed(slot(j).queue);
      }
    }
  }
  void wake_after_reclaim() { wake_after_recovery(); }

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
      header(id).state.fetch_add(detail::kQueueUnit, std::memory_order_acq_rel);
      if (!rec.queue.try_enqueue(detail::make_cell(id, delivered))) {
        header(id).state.fetch_sub(detail::kQueueUnit, std::memory_order_acq_rel);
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
      release_bits(id, 1ULL << i);
    }
    forget_loan(i, id);
    return status;
  }

  bool at_least_once(uint32_t g) {
    return detail::policy_delivery(group(g).policy.load(std::memory_order_relaxed)) ==
           static_cast<uint32_t>(Delivery::kAtLeastOnce);
  }

  // A pending row whose cell names no block cannot be counted, so it is
  // damage: repair() reports it as kCorrupted. No flush, discard or finish
  // path may modify such a row, whatever its phase; the row and the unit it
  // may own stay until the region is rebuilt. Shared by flush_row(),
  // has_flushable() and discard_pending(); repair() keeps its own copy.
  static bool pending_cell_damaged(uint32_t cell) {
    return cell == detail::kNoEntry || detail::cell_block(cell) >= kBlockIds;
  }

  static uint64_t pending_empty(uint64_t state) {
    return detail::make_pending_state(detail::pending_gen(state), detail::kPendingEmpty, 0, 0);
  }

  // Converts slot i's holder bit on block id into the parked row's queue-unit.
  // The bit is only cleared by the slot's owner or its reclaimer, which holds
  // the slot lock here; the CAS retries only while other endpoints change the
  // block word. Returns false when the bit is already gone and the block has no
  // queue-unit either, which means the row cannot claim one.
  bool convert_hold_to_unit(uint32_t id, uint32_t i) {
    const uint64_t bit = 1ULL << i;
    for (;;) {
      uint64_t state = header(id).state.load(std::memory_order_acquire);
      if (!(state & bit)) return detail::queue_refs(state) != 0;
      const uint64_t next = state - bit + detail::kQueueUnit;
      if (header(id).state.compare_exchange_strong(state, next, std::memory_order_acq_rel,
                                                   std::memory_order_acquire)) {
        return true;
      }
    }
  }

  // Moves slot `i's loan `loan` on `id` into a fresh pending row and turns the
  // slot's holder bit into that row's queue-unit. Protocol 2 order: Claimed ->
  // write cell -> Published -> convert holder bit -> Armed -> forget_loan. A
  // crash at any step is resumed by resume_parks() when slot i is reclaimed
  // again.
  bool park_loan(uint32_t g, uint32_t id, uint32_t cell, uint32_t i, uint32_t loan) {
    if (i < kMaxPublishers || loan >= kLoanEntries) return false;
    const uint32_t rows = kMaxSubscribers * kLoanEntries;
    detail::PendingRedelivery entry;
    uint64_t claimed_state = 0;
    for (uint32_t k = 0; k < rows && !entry; ++k) {
      auto row = region_->pending[k];
      uint64_t state = row.state.load(std::memory_order_acquire);
      if (detail::pending_phase(state) != detail::kPendingEmpty) continue;
      const uint64_t claimed =
          detail::make_pending_state(detail::pending_gen(state) + 1, detail::kPendingClaimed, i, g);
      if (row.state.compare_exchange_strong(state, claimed, std::memory_order_acq_rel,
                                            std::memory_order_acquire)) {
        entry = row;
        claimed_state = claimed;
      }
    }
    if (!entry) return false;
    SHM_PUBSUB_FAULT_POINT("pending.after_claim");
    entry.cell.store(cell, std::memory_order_release);
    SHM_PUBSUB_FAULT_POINT("pending.after_cell_write");
    uint64_t expected = claimed_state;
    const uint64_t published = detail::make_pending_state(detail::pending_gen(claimed_state),
                                                          detail::kPendingPublished, i, g);
    if (!entry.state.compare_exchange_strong(expected, published, std::memory_order_release,
                                             std::memory_order_relaxed)) {
      return false;
    }
    SHM_PUBSUB_FAULT_POINT("pending.after_publish");
    if (!convert_hold_to_unit(id, i)) return false;
    SHM_PUBSUB_FAULT_POINT("pending.after_account");
    expected = published;
    if (!entry.state.compare_exchange_strong(
            expected,
            detail::make_pending_state(detail::pending_gen(published), detail::kPendingArmed, 0, g),
            std::memory_order_release, std::memory_order_relaxed)) {
      // Abnormal exit: the row stays Published with owner bit i cleared and
      // the queue-unit already installed. The next resume_parks() promotes it
      // to Armed instead of rolling it back to Empty.
      return false;
    }
    SHM_PUBSUB_FAULT_POINT("pending.after_arm");
    forget_loan(i, id);
    return true;
  }

  // Documented difference from flush_row()/discard_pending(): resume_parks()
  // still clears a Published row whose cell names no block or whose group is
  // out of range. Such a row is never the result of a torn write; it is
  // persistent damage, and the reclamation sets `corrupted_here` and requests a
  // repair. Only recover_locked_body() reads `corrupted_here` and reports
  // kCorrupted; collect_locked() does not, and its full repair no longer sees
  // the cleared row.
  // Resolves the rows slot i owned when it died (protocol 2). Claimed rows and
  // Published rows whose holder bit is still set go back to Empty, leaving the
  // holder bit and loan for requeue_held(); a Published row whose holder bit is
  // gone already owns its unit and is Armed. Returns true when damage was
  // found; the caller then requests a repair.
  bool resume_parks(uint32_t i) {
    bool bad = false;
    const auto* states = region_->pending.state;
    for (uint32_t k = 0; k < kMaxSubscribers * kLoanEntries; ++k) {
      const uint64_t state = states[k].load(std::memory_order_acquire);
      if (detail::pending_owner(state) != i) continue;
      auto row = region_->pending[k];
      const uint32_t phase = detail::pending_phase(state);
      if (phase == detail::kPendingClaimed) {
        uint64_t expected = state;
        if (!row.state.compare_exchange_strong(expected, pending_empty(state),
                                               std::memory_order_acq_rel,
                                               std::memory_order_relaxed)) {
          bad = true;
        }
        continue;
      }
      if (phase != detail::kPendingPublished) continue;
      const uint32_t cell = row.cell.load(std::memory_order_acquire);
      const uint32_t g = detail::pending_group(state);
      const uint32_t id = detail::cell_block(cell);
      if (id >= kBlockIds || g < 1 || g > kMaxGroups) {
        uint64_t expected = state;
        if (!row.state.compare_exchange_strong(expected, pending_empty(state),
                                               std::memory_order_acq_rel,
                                               std::memory_order_relaxed)) {
          bad = true;
        }
        bad = true;
        continue;
      }
      const uint64_t word = header(id).state.load(std::memory_order_acquire);
      if (word & (1ULL << i)) {
        uint64_t expected = state;
        if (!row.state.compare_exchange_strong(expected, pending_empty(state),
                                               std::memory_order_acq_rel,
                                               std::memory_order_relaxed)) {
          bad = true;
        }
        continue;
      }
      if (detail::queue_refs(word) == 0) {
        uint64_t expected = state;
        if (!row.state.compare_exchange_strong(expected, pending_empty(state),
                                               std::memory_order_acq_rel,
                                               std::memory_order_relaxed)) {
          bad = true;
        }
        bad = true;
        continue;
      }
      uint64_t expected = state;
      if (!row.state.compare_exchange_strong(
              expected,
              detail::make_pending_state(detail::pending_gen(state), detail::kPendingArmed, 0, g),
              std::memory_order_release, std::memory_order_relaxed)) {
        bad = true;
      }
    }
    return bad;
  }

  enum FlushResult { kFlushSkip, kFlushLost, kFlushQueued, kFlushLostTombstone, kFlushFull };

  // Finishes a Committed row whose ticket names a cell that is no longer a
  // hole. `s` is the state the caller read. The row's unit already belongs to
  // the queue cell, so finishing does not touch the block word.
  FlushResult help_finish(uint32_t k, uint32_t g, uint64_t s) {
    (void)g;
    if (detail::pending_phase(s) != detail::kPendingCommitted) return kFlushSkip;
    const uint32_t row_group = detail::pending_group(s);
    if (row_group < 1 || row_group > kMaxGroups) return kFlushSkip;
    auto row = region_->pending[k];
    const uint64_t ticket = row.ticket.load(std::memory_order_acquire);
    if (detail::pending_ticket_group(ticket) != row_group) return kFlushSkip;
    // Row 2, as in repair(): a Committed row whose cell names no block cannot
    // be counted, so it is damage. Retiring it would drop the row that
    // repair() must report as kCorrupted.
    const uint32_t cell = row.cell.load(std::memory_order_acquire);
    const uint32_t id = detail::cell_block(cell);
    if (cell == detail::kNoEntry || id >= kBlockIds) return kFlushSkip;
    const uint64_t pos = detail::pending_ticket_pos(ticket);
    // N-4: a Committed row's position was reserved before the commit, so it
    // lies below enqueue_pos. Reading the cell of an out-of-range position
    // would wrap onto an unrelated cell and retire a damaged row as if its
    // unit had been committed. Leave the row intact for repair() to report.
    // reserve() advances enqueue_pos before the ticket is installed, so a
    // valid row always passes this check.
    const uint64_t enqueue =
        region_->groups[row_group].queue.enqueue_pos.load(std::memory_order_acquire);
    if (pos >= enqueue) return kFlushSkip;
    const uint64_t seq =
        region_->groups[row_group].queue.cell(pos).sequence.load(std::memory_order_acquire);
    if ((seq & detail::kCellMarkSeqMask) == pos) return kFlushSkip;
    uint64_t expected = s;
    if (row.state.compare_exchange_strong(expected, pending_empty(s), std::memory_order_acq_rel,
                                          std::memory_order_relaxed)) {
      region_->groups[row_group].redelivered.fetch_add(1, std::memory_order_relaxed);
    }
    return kFlushQueued;
  }

  // Moves one parked row's unit onto a queue cell. The row's unit is either
  // the holder bit converted while Published or the queue-unit installed for
  // it, so the flush never touches the block word. A Flushing row can be taken
  // over by any executor; a stale executor's ticket or commit CAS then fails.
  FlushResult flush_row(uint32_t k, uint32_t g, FlushJournal* journal, uint32_t executor) {
    auto row = region_->pending[k];
    const uint64_t s = row.state.load(std::memory_order_acquire);
    if (detail::pending_group(s) != g) return kFlushSkip;
    const uint32_t phase = detail::pending_phase(s);
    if (phase == detail::kPendingCommitted) return help_finish(k, g, s);
    if (phase != detail::kPendingArmed && phase != detail::kPendingFlushing) return kFlushSkip;
    // S4: a damaged row is left for repair() to report. The cell is read and
    // validated before the journal is opened and before the CAS: a take() that
    // finds only a damaged row must not write the activity word, or an empty
    // poll would keep recover() from observing a quiescent snapshot. `cell` is
    // only written while the row is Claimed, and every claim bumps the
    // generation, so a successful CAS proves this value belongs to this
    // generation.
    const uint32_t cell = row.cell.load(std::memory_order_acquire);
    if (pending_cell_damaged(cell)) return kFlushSkip;
    // The journal or kFlushByte must be visible before the acquire CAS.
    if (journal) journal->open();
    const uint64_t mine = detail::make_pending_state(detail::pending_gen(s) + 1,
                                                     detail::kPendingFlushing, executor, g);
    uint64_t expected = s;
    if (!row.state.compare_exchange_strong(expected, mine, std::memory_order_acq_rel,
                                           std::memory_order_acquire)) {
      return kFlushSkip;
    }
    SHM_PUBSUB_FAULT_POINT("pending.before_temp_ref");
    const uint64_t ticket = row.ticket.load(std::memory_order_acquire);
    SHM_PUBSUB_FAULT_POINT("pending.before_enqueue");
    if (row.state.load(std::memory_order_acquire) != mine) return kFlushLost;
    SHM_PUBSUB_FAULT_POINT("pending.after_match");
    auto decide = [&](uint64_t pos) {
      uint64_t t = ticket;
      for (;;) {
        const uint64_t want = detail::make_pending_ticket(g, pos);
        if (row.ticket.compare_exchange_strong(t, want, std::memory_order_acq_rel,
                                               std::memory_order_acquire)) {
          break;
        }
        t = row.ticket.load(std::memory_order_acquire);
        if (row.state.load(std::memory_order_acquire) != mine) return false;
      }
      SHM_PUBSUB_FAULT_POINT("pending.after_ticket");
      uint64_t exp = mine;
      if (!row.state.compare_exchange_strong(
              exp,
              detail::make_pending_state(detail::pending_gen(mine), detail::kPendingCommitted,
                                         executor, g),
              std::memory_order_acq_rel, std::memory_order_relaxed)) {
        return false;
      }
      SHM_PUBSUB_FAULT_POINT("pending.after_commit");
      return true;
    };
    const detail::EnqueueDecision r = region_->groups[g].queue.try_enqueue_decide(cell, decide);
    if (r == detail::kEnqueueFull) {
      SHM_PUBSUB_FAULT_POINT("pending.before_full_rollback");
      uint64_t exp = mine;
      if (row.state.compare_exchange_strong(
              exp,
              detail::make_pending_state(detail::pending_gen(mine), detail::kPendingArmed, 0, g),
              std::memory_order_release, std::memory_order_acquire)) {
        return kFlushFull;
      }
      const uint64_t s2 = row.state.load(std::memory_order_acquire);
      if (detail::pending_phase(s2) == detail::kPendingCommitted &&
          detail::pending_group(s2) == g) {
        if (help_finish(k, g, s2) == kFlushQueued) return kFlushQueued;
      }
      return kFlushLost;
    }
    if (r == detail::kEnqueueWithdrawn) return kFlushLostTombstone;
    SHM_PUBSUB_FAULT_POINT("pending.after_enqueue");
    uint64_t exp = detail::make_pending_state(detail::pending_gen(mine), detail::kPendingCommitted,
                                              executor, g);
    if (row.state.compare_exchange_strong(exp, pending_empty(mine), std::memory_order_acq_rel,
                                          std::memory_order_relaxed)) {
      SHM_PUBSUB_FAULT_POINT("pending.after_cell_clear");
      region_->groups[g].redelivered.fetch_add(1, std::memory_order_relaxed);
    }
    return kFlushQueued;
  }

  // The caller must be visible to recovery while it flushes: through `journal`
  // for an endpoint, through kFlushByte and a repair request otherwise.
  // `executor` is the endpoint slot, or kPendingNoSlot for a maintenance call.
  void flush_pending(uint32_t g, FlushJournal* journal, uint64_t wait_ns, uint32_t executor) {
    (void)wait_ns;
    if (g < 1 || g > kMaxGroups) return;
    bool woke = false;
    bool stop = false;
    const std::atomic<uint64_t>* it = region_->pending.state;
    const std::atomic<uint64_t>* end = it + kMaxSubscribers * kLoanEntries;
    for (; it != end && !stop; ++it) {
      const uint64_t state = it->load(std::memory_order_acquire);
      if (detail::pending_group(state) != g) continue;
      const uint32_t k = static_cast<uint32_t>(it - region_->pending.state);
      switch (flush_row(k, g, journal, executor)) {
        case kFlushQueued:
        case kFlushLostTombstone:
          woke = true;
          break;
        case kFlushFull:
          stop = true;
          break;
        default:
          break;
      }
    }
    if (woke) {
      std::atomic_thread_fence(std::memory_order_seq_cst);
      Publisher::wake(region_->groups[g].queue.wake, INT_MAX);
      // Not in kFaultPoints: only a dedicated test reaches it, to stop between
      // this wake and any later one. A no-op in normal builds.
      SHM_PUBSUB_FAULT_POINT("pending.after_flush_wake");
    }
  }

  // For the maintenance calls. The caller holds mutex_ and kFlushByte.
  // Non-durable groups discard their rows instead of flushing them.
  void flush_all_pending(uint64_t wait_ns) {
    flushing_.store(true, std::memory_order_relaxed);
    // As in begin_activity(): whoever sees a store of the flush sees the flag.
    std::atomic_thread_fence(std::memory_order_release);
    for (uint32_t g = 1; g <= kMaxGroups; ++g) {
      if (detail::policy_durable(region_->groups[g].policy.load(std::memory_order_relaxed))) {
        flush_pending(g, nullptr, wait_ns, detail::kPendingNoSlot);
      } else {
        discard_pending(g);
      }
    }
    flushing_.store(false, std::memory_order_release);
  }

  // A maintenance call is flushing without a slot. An endpoint constructor on
  // another thread shares fd_, whose own lock never conflicts with itself.
  bool slotless_flush() const {
    return flushing_.load(std::memory_order_acquire) ||
           detail::ofd_held_elsewhere(fd_, detail::kFlushByte);
  }

  bool has_flushable() const {
    const auto* states = region_->pending.state;
    for (uint32_t k = 0; k < kMaxSubscribers * kLoanEntries; ++k) {
      const uint64_t state = states[k].load(std::memory_order_acquire);
      const uint32_t phase = detail::pending_phase(state);
      const uint32_t g = detail::pending_group(state);
      if (g < 1 || g > kMaxGroups) continue;
      if (phase == detail::kPendingArmed || phase == detail::kPendingFlushing) {
        // S4, as in flush_row(): a damaged row is not flushable and is left
        // for repair() to report.
        if (pending_cell_damaged(region_->pending.cell[k].load(std::memory_order_acquire))) {
          continue;
        }
        return true;
      }
      if (phase != detail::kPendingCommitted) continue;
      const uint64_t ticket = region_->pending.ticket[k].load(std::memory_order_acquire);
      if (detail::pending_ticket_group(ticket) != g) continue;
      // Row 2, as in help_finish() and repair(): an invalid block id is
      // damage, not a cell to judge. It is left for repair() to report.
      const uint32_t cell = region_->pending.cell[k].load(std::memory_order_acquire);
      const uint32_t id = detail::cell_block(cell);
      if (cell == detail::kNoEntry || id >= kBlockIds) continue;
      const uint64_t pos = detail::pending_ticket_pos(ticket);
      // N-4, as in help_finish(): a position at or beyond enqueue_pos is
      // damage, not a cell to read. It is left for repair() to report.
      const uint64_t enqueue = region_->groups[g].queue.enqueue_pos.load(std::memory_order_acquire);
      if (pos >= enqueue) continue;
      const uint64_t seq =
          region_->groups[g].queue.cell(pos).sequence.load(std::memory_order_acquire);
      if ((seq & detail::kCellMarkSeqMask) != pos) return true;
    }
    return false;
  }

  // Drops armed or flushing parked holds for a non-durable group whose
  // incarnation has ended, and finishes Committed rows whose cell is already
  // committed. A Committed row whose cell is still a hole is left for repair; a
  // published row still belongs to a slot holder, whose reclamation resumes or
  // discards it. A row whose cell names no block is damage and is left intact
  // in every phase.
  void discard_pending(uint32_t g) {
    bool woke = false;
    for (uint32_t k = 0; k < kMaxSubscribers * kLoanEntries; ++k) {
      uint64_t state = region_->pending.state[k].load(std::memory_order_acquire);
      if (detail::pending_group(state) != g) continue;
      const uint32_t phase = detail::pending_phase(state);
      if (phase == detail::kPendingCommitted) {
        if (help_finish(k, g, state) == kFlushQueued) woke = true;
        continue;
      }
      if (phase != detail::kPendingArmed && phase != detail::kPendingFlushing) continue;
      auto entry = region_->pending[k];
      const uint32_t cell = entry.cell.load(std::memory_order_acquire);
      // S4, as in flush_row(): a damaged row is not discarded either. No
      // repair request is raised for it: the request could never be cleared
      // while the row stays, so every collect would run a full repair.
      if (pending_cell_damaged(cell)) continue;
      const uint32_t id = detail::cell_block(cell);
      SHM_PUBSUB_FAULT_POINT("pending.before_discard");
      if (!entry.state.compare_exchange_strong(
              state, pending_empty(state), std::memory_order_acq_rel, std::memory_order_relaxed)) {
        continue;
      }
      release_bits(id, detail::kQueueUnit);
      region_->groups[g].discarded.fetch_add(1, std::memory_order_relaxed);
    }
    if (woke) {
      std::atomic_thread_fence(std::memory_order_seq_cst);
      Publisher::wake(region_->groups[g].queue.wake, INT_MAX);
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
    leave_group(g, clear, false);
    // Cells before open_pos belong to the incarnation that just ended, or to
    // none. Draining them leaves a member who joined the new incarnation in
    // place, and it also finishes a close the previous reclaimer died in.
    drain_group(rec);
    discard_pending(g);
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
  // recover() can find. `corrupted` is set when this call found persistent
  // damage; the repair request is raised and `leak` is set as well.
  // Every return after entering RECLAIMING wakes readers and space waiters,
  // then ends the activity word, then raises the repair request, in that
  // order. The FREE check stays before the transition.
  bool reclaim_slot(uint32_t i, RecoveryReport* report, uint64_t wait_ns, bool graceful, bool* leak,
                    uint64_t held_locks = 0, bool* corrupted = nullptr) {
    auto& s = slot(i);
    uint64_t lc = s.lifecycle.load(std::memory_order_acquire);
    if (detail::lifecycle_state(lc) == detail::kSlotFree) return false;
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
    bool corrupted_here = false;
    const bool done = reclaim_slot_body(i, report, wait_ns, graceful, last, last_op, resumed,
                                        may_leak, corrupted_here, held_locks, counter);
    wake_after_reclaim();
    end_activity(i, counter);
    if (may_leak || corrupted_here) {
      request_repair();
      if (leak) *leak = true;
    }
    if (corrupted) *corrupted = corrupted_here;
    if (!done) return false;
    SHM_PUBSUB_FAULT_POINT("reclaim.before_free");
    s.lifecycle.store(detail::make_lifecycle(detail::lifecycle_generation(lc), detail::kSlotFree),
                      std::memory_order_release);
    SHM_PUBSUB_FAULT_POINT("reclaim.after_free");
    return true;
  }

  // Steps of reclaim_slot() after the slot entered RECLAIMING and its
  // activity word was opened. Returns false when the slot must stay
  // RECLAIMING for a later call. Never ends the activity word itself.
  bool reclaim_slot_body(uint32_t i, RecoveryReport* report, uint64_t wait_ns, bool graceful,
                         uint64_t last, uint32_t last_op, bool resumed, bool& may_leak,
                         bool& corrupted_here, uint64_t held_locks, uint64_t& counter) {
    auto& s = slot(i);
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
        bool damaged = false;
        if (!resolve_queues(queues, n, wait_ns, 1ULL << i, report, may_leak, damaged)) {
          return false;
        }
        if (damaged) {
          corrupted_here = true;
          may_leak = true;
        }
        SHM_PUBSUB_FAULT_POINT("reclaim.after_resolve");
        if (recount_in_flight(i, last, resumed, wait_ns, report) && !damaged) may_leak = false;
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
        if (detail::monotonic_ns() > deadline) return false;
        std::this_thread::yield();
      }
      SHM_PUBSUB_FAULT_POINT("reclaim.after_pin_wait");
      const uint32_t g = s.group.load(std::memory_order_relaxed);
      const bool member = g >= 1 && g <= kMaxGroups;
      bool damaged = false;
      if (!graceful) {
        // Protocol 2: rows this slot owned are resolved before resolve_queues()
        // can set the holder bit again for a claimed copy. A Published row
        // whose bit was already converted becomes Armed; one whose bit is
        // still set goes back to Empty and leaves the hold for requeue_held().
        if (resume_parks(i)) {
          damaged = true;
          corrupted_here = true;
          may_leak = true;
        }
        if (member) {
          // Cells this member claimed must be resolved while its holder bits
          // still show whether it converted them.
          Queue* queues[1] = {&group(g).queue};
          bool queue_damaged = false;
          if (!resolve_queues(queues, 1, wait_ns, 1ULL << i, report, may_leak, queue_damaged)) {
            return false;
          }
          if (queue_damaged) {
            damaged = true;
            corrupted_here = true;
            may_leak = true;
          }
        }
      }
      if (!graceful && last_op == detail::kOpRequeue &&
          recount_in_flight(i, last, resumed, wait_ns, report) && !damaged) {
        may_leak = false;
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
        return false;
      }
      if (member) {
        begin_activity(i, counter, detail::kOpLeave, detail::kNoBlock);
        leave_group(g, member_bit(i), true);
        begin_activity(i, counter, detail::kOpReclaim, detail::kNoBlock);
      }
    }
    for (uint32_t k = 0; k < kLoanEntries; ++k) {
      const uint32_t id = detail::cell_block(s.held[k].cell.load(std::memory_order_relaxed));
      if (id < kBlockIds) clear_holder(id, i);
      s.held[k].cell.store(detail::kNoEntry, std::memory_order_relaxed);
    }
    s.queue.init();
    s.stats.held_loans.store(0, std::memory_order_relaxed);
    return true;
  }

  // The block a dead publisher (or requeuing member) was delivering may
  // carry a queue reference that never reached a queue.
  bool recount_in_flight(uint32_t i, uint64_t last, bool resumed, uint64_t wait_ns,
                         RecoveryReport* report) {
    // A live flusher can move a row's unit onto a queue cell between the row
    // snapshot and the queue scan, so recounting now could miss it. Leave
    // may_leak set so a full repair follows.
    if (flush_in_progress() || slotless_flush()) return false;
    const uint32_t op = detail::activity_op(last);
    const uint32_t id = detail::activity_block(last);
    if ((op != detail::kOpPublish && op != detail::kOpRequeue) || resumed ||
        (last & detail::kActivityDropping) || id >= kBlockIds ||
        !recount_block(id, wait_ns, 1ULL << i)) {
      return false;
    }
    if (report) ++report->blocks_recounted;
    return true;
  }

  // A dead member of an at-least-once group hands its loans back to the
  // group. Runs as a requeue operation so that local repair elsewhere waits
  // for it. Fails, to be retried later, while the group queue stays full.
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
      begin_activity(i, counter, detail::kOpRequeue, id);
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
        if (detail::policy_durable(group(g).policy.load(std::memory_order_relaxed))) {
          if (park_loan(g, id, detail::make_cell(id, detail::cell_attempt(entry) + 1), i, k)) {
            requeued = true;
            break;
          }
          // A row this call published stays Published with the holder bit
          // set; the next resume_parks() reverts it to Empty, and the holder
          // bit and loan remain for requeue_held() to redeliver or park
          // again. Do not call park_loan() again here: it would allocate a
          // second row for the same hold.
          begin_activity(i, counter, detail::kOpReclaim, detail::kNoBlock);
          return false;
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
  // so anything such a writer had half done before the call is complete. The
  // same goes for a maintenance call that is flushing without a slot.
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
    bool flushing = slotless_flush();
    while (pending || flushing) {
      SHM_PUBSUB_FAULT_POINT("repair.waiting_for_writers");
      for (uint64_t p = pending; p; p &= p - 1) {
        const uint32_t i = static_cast<uint32_t>(__builtin_ctzll(p));
        // Only a new counter ends the operation; marks within it do not.
        if ((slot(i).activity.load(std::memory_order_acquire) >> 32) != (seen[i] >> 32)) {
          pending &= ~(1ULL << i);
        }
      }
      if (flushing) flushing = slotless_flush();
      if (!pending && !flushing) break;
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
    while (!(state & bit)) {
      if (detail::queue_refs(state) == 0) return false;
      if (header(id).state.compare_exchange_weak(state, state + bit - detail::kQueueUnit,
                                                 std::memory_order_acq_rel)) {
        return true;
      }
    }
    return true;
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
                      RecoveryReport* report, bool& leak, bool& corrupted) {
    corrupted = false;
    std::vector<StuckCell> stuck;
    for (size_t k = 0; k < n; ++k) find_stuck(*queues[k], stuck);
    if (stuck.empty()) return true;
    if (!wait_for_writers(wait_ns, self)) return false;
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
        // F2/F7: a Committed row naming this position with a mismatched ticket
        // group, or a cell block id out of range, is persistent damage. Do not
        // write a tombstone over the evidence; stop this call.
        bool damaged = false;
        if (stuck[k].group != 0) {
          const uint32_t g = stuck[k].group;
          for (uint32_t r = 0; r < kMaxSubscribers * kLoanEntries && !damaged; ++r) {
            for (;;) {
              const uint64_t state = region_->pending.state[r].load(std::memory_order_acquire);
              if (detail::pending_phase(state) != detail::kPendingCommitted) break;
              const uint64_t ticket = region_->pending.ticket[r].load(std::memory_order_acquire);
              if (detail::pending_ticket_pos(ticket) != pos) break;
              if (detail::pending_ticket_group(ticket) != detail::pending_group(state)) {
                damaged = true;
                break;
              }
              if (detail::pending_group(state) != g) break;
              if (region_->pending.state[r].load(std::memory_order_acquire) != state) continue;
              const uint32_t row_cell = region_->pending.cell[r].load(std::memory_order_acquire);
              const uint32_t id = detail::cell_block(row_cell);
              if (id >= kBlockIds) {
                damaged = true;
                break;
              }
              // The row still owns its unit while P is a hole. Rearm it for
              // a durable group, or retire it for a non-durable one, before
              // the tombstone is written.
              const bool durable =
                  detail::policy_durable(group(g).policy.load(std::memory_order_relaxed));
              auto row = region_->pending[r];
              uint64_t expected = state;
              const uint64_t next = durable
                                        ? detail::make_pending_state(detail::pending_gen(state),
                                                                     detail::kPendingArmed, 0, g)
                                        : pending_empty(state);
              if (row.state.compare_exchange_strong(expected, next, std::memory_order_acq_rel,
                                                    std::memory_order_relaxed)) {
                if (!durable) {
                  release_bits(id, detail::kQueueUnit);
                  group(g).discarded.fetch_add(1, std::memory_order_relaxed);
                }
              }
              break;
            }
          }
        }
        if (damaged) {
          corrupted = true;
          leak = true;
          return true;
        }
        SHM_PUBSUB_FAULT_POINT("repair.after_rearm");
        SHM_PUBSUB_FAULT_POINT("repair.before_tombstone");
        c.value.store(detail::kTombstone, std::memory_order_relaxed);
        uint64_t expected = pos;
        if (c.sequence.compare_exchange_strong(expected, pos + 1, std::memory_order_acq_rel)) {
          // The reference the dead publisher added for this cell is
          // dropped by the recount in that publisher's own reclamation.
          if (report) ++report->holes_filled;
        }
        SHM_PUBSUB_FAULT_POINT("repair.after_tombstone");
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
        } else if (redeliver_claimed(stuck[k].group, pos, id, delivered) == kClaimNoRoom) {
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
        release_bits(id, detail::kQueueUnit);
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
  ClaimRedelivery redeliver_claimed(uint32_t g, uint64_t pos, uint32_t id, uint32_t delivered) {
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
    header(id).state.fetch_add(detail::kQueueUnit, std::memory_order_acq_rel);
    const uint32_t cell = detail::make_cell(id, delivered);
    const GroupEnqueue queued = durable ? (rec.queue.try_enqueue(cell) ? kGroupQueued : kGroupFull)
                                        : enqueue_in_incarnation(rec, cell, seen.epoch);
    if (queued == kGroupQueued) {
      rec.redelivered.fetch_add(1, std::memory_order_relaxed);
      return kClaimQueued;
    }
    header(id).state.fetch_sub(detail::kQueueUnit, std::memory_order_acq_rel);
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

  // One pending row as seen by recount_block(): the words that decide how
  // many units it owns, and for a Committed row the sequence of the cell its
  // ticket names. Any change between the two row snapshots means the count
  // raced a transition.
  struct RecountRow {
    uint32_t index;
    uint64_t state;
    uint64_t ticket;
    uint64_t seq;
    bool operator==(const RecountRow& o) const {
      return index == o.index && state == o.state && ticket == o.ticket && seq == o.seq;
    }
  };

  void recount_rows(uint32_t id, std::vector<RecountRow>& rows) {
    rows.clear();
    const auto* states = region_->pending.state;
    const auto* tickets = region_->pending.ticket;
    const auto* cells = region_->pending.cell;
    for (uint32_t k = 0; k < kMaxSubscribers * kLoanEntries; ++k) {
      const uint64_t state = states[k].load(std::memory_order_acquire);
      const uint32_t phase = detail::pending_phase(state);
      if (phase == detail::kPendingEmpty) continue;
      const uint32_t cell = cells[k].load(std::memory_order_acquire);
      if (cell == detail::kNoEntry || detail::cell_block(cell) != id) continue;
      const uint64_t ticket = tickets[k].load(std::memory_order_acquire);
      uint64_t seq = 0;
      if (phase == detail::kPendingCommitted) {
        const uint32_t g = detail::pending_group(state);
        if (g >= 1 && g <= kMaxGroups && detail::pending_ticket_group(ticket) == g) {
          const uint64_t pos = detail::pending_ticket_pos(ticket);
          const uint64_t e = group(g).queue.enqueue_pos.load(std::memory_order_acquire);
          if (pos < e) seq = group(g).queue.cell(pos).sequence.load(std::memory_order_acquire);
        }
      }
      RecountRow row = {k, state, ticket, seq};
      rows.push_back(row);
    }
  }

  // Units a row owns in a settled recount. A Committed row's unit is the
  // queue cell's once the cell holds the committed sequence P+1 in both
  // snapshots, since the queue scan counted it; every other Committed case is
  // counted conservatively as one.
  static uint32_t recount_units(const RecountRow& a, const RecountRow& b, uint64_t observed) {
    const uint32_t phase = detail::pending_phase(a.state);
    if (phase == detail::kPendingClaimed) return 0;
    if (phase == detail::kPendingPublished) {
      const uint32_t owner = detail::pending_owner(a.state);
      return (owner < kSlots && (observed & (1ULL << owner))) ? 0u : 1u;
    }
    if (phase == detail::kPendingArmed || phase == detail::kPendingFlushing) return 1;
    if (phase != detail::kPendingCommitted) return 0;
    const uint32_t g = detail::pending_group(a.state);
    if (g < 1 || g > kMaxGroups || detail::pending_ticket_group(a.ticket) != g) return 1;
    const uint64_t committed = detail::pending_ticket_pos(a.ticket) + 1;
    if (a.seq == committed && b.seq == committed) return 0;
    return 1;
  }

  // Re-derives the queue references of a block whose publisher died while
  // delivering it, which drops a reference the publisher added but never
  // placed in a queue. A concurrent conversion changes the state word and
  // fails the CAS, so the count and the CAS agree. Refuses while a live
  // endpoint holds the block, since a holder can requeue it.
  bool recount_block(uint32_t id, uint64_t wait_ns, uint64_t self) {
    const uint64_t deadline = detail::monotonic_ns() + wait_ns;
    for (;;) {
      SHM_PUBSUB_FAULT_POINT("recount.before_observe");
      const uint64_t live = held_elsewhere(self);
      const uint64_t observed = header(id).state.load(std::memory_order_acquire);
      // Zero means released, perhaps not yet pushed: only recover() can tell.
      if (observed == 0) return false;
      bool settled = (observed & detail::kHolderMask & live) == 0;
      uint32_t refs = 0;
      // Row snapshots bracket the queue scan. A row's unit moves to its cell
      // only when the row is Committed and the cell holds P+1, so the queue
      // scan counts it; anything else is counted as one and waits.
      std::vector<RecountRow> before;
      std::vector<RecountRow> after;
      if (settled) recount_rows(id, before);
      for (uint32_t j = kMaxPublishers; settled && j < kSlots; ++j) {
        if (detail::lifecycle_state(slot(j).lifecycle.load(std::memory_order_acquire)) !=
            detail::kSlotFree) {
          settled = count_refs(slot(j).queue, id, refs);
        }
      }
      for (uint32_t g = 1; settled && g <= kMaxGroups; ++g) {
        settled = count_refs(group(g).queue, id, refs);
      }
      if (settled) {
        recount_rows(id, after);
        if (!(before == after)) {
          settled = false;
        } else {
          for (size_t r = 0; r < before.size(); ++r) {
            refs += recount_units(before[r], after[r], observed);
          }
        }
      }
      // The gate in recount_in_flight() is only a check: a take() or a
      // maintenance call can start flushing after it. A flusher opens its
      // journal or takes kFlushByte before the acquire CAS that moves a row
      // to Flushing, so a recheck that sees the flag covers every flusher
      // that could have moved a unit after the row snapshots.
      if (settled && (flush_in_progress() || slotless_flush())) settled = false;
      if (settled) {
        const uint64_t computed = (observed & detail::kHolderMask) |
                                  (static_cast<uint64_t>(refs) << detail::kMaxHolderBits);
        if (computed == observed) return true;
        // A recount only removes the dead publisher's leaked unit; a higher
        // count is a scan that raced a transition, so wait and scan again.
        if (computed < observed) {
          uint64_t expected = observed;
          SHM_PUBSUB_FAULT_POINT("recount.before_cas");
          if (header(id).state.compare_exchange_strong(expected, computed,
                                                       std::memory_order_acq_rel)) {
            if (computed == 0) push_free(id);
            return true;
          }
        }
      }
      if (detail::monotonic_ns() > deadline) return false;
      std::this_thread::yield();
    }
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
        release_bits(id, detail::kQueueUnit);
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
      if (id < kBlockIds) release_bits(id, detail::kQueueUnit);
    }
  }

  struct CellFix {
    Queue* queue;
    uint64_t pos;
    bool hole;
    uint64_t mark;  // a dead publisher's eviction mark to undo, or 0
  };

  // Returns false when the positions make no sense, so that the references
  // the queue holds cannot be counted.
  bool scan_queue(Queue& q, std::vector<uint32_t>& refs, std::vector<CellFix>& fixes,
                  RecoveryReport& rep) {
    const uint64_t d = q.dequeue_pos.load(std::memory_order_acquire);
    const uint64_t e = q.enqueue_pos.load(std::memory_order_acquire);
    if (e < d || e - d > kQueueCapacity) {
      ++rep.inconsistencies;
      return false;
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
    return true;
  }

  // One scan and the repairs it calls for. Sets `applied` once the scan is
  // accepted and repairs begin. kOk only if every one of them took effect;
  // kBusy with `applied` set means a live endpoint changed a word after the
  // scan, so what it needs has to be worked out again.
  Status repair(uint64_t live, RecoveryReport& rep, bool& applied, bool& rearmed) {
    rep.inconsistencies = 0;
    uint64_t activity[kSlots] = {};
    for (uint32_t i = 0; i < kSlots; ++i) {
      if (!(live & (1ULL << i))) continue;
      activity[i] = slot(i).activity.fetch_add(0, std::memory_order_acq_rel);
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
    bool queues_ok = true;
    for (uint32_t j = kMaxPublishers; j < kSlots; ++j) {
      if (detail::lifecycle_state(slot(j).lifecycle.load(std::memory_order_acquire)) !=
          detail::kSlotFree) {
        queues_ok &= scan_queue(slot(j).queue, refs, fixes, rep);
      }
    }
    for (uint32_t g = 1; g <= kMaxGroups; ++g) {
      queues_ok &= scan_queue(group(g).queue, refs, fixes, rep);
    }
    // One reference per row. Protocol 2: Claimed owns nothing; Published owns
    // one unit while its holder bit is still set; Armed/Flushing own one;
    // Committed owns its unit while its ticket names a hole and the queue cell
    // owns it once committed. Committed rows are judged for damage before any
    // decision about whether their cell was already committed (F2, F3).
    struct RowFix {
      uint32_t index;
      uint64_t state;
      uint32_t group;
      uint32_t id;
      uint64_t pos;
      uint32_t kind;  // 0 rearm, 1 retire, 2 finish
    };
    std::vector<RowFix> row_fixes;
    bool row_damaged = false;
    auto drop_hole = [&](uint32_t g, uint64_t pos) {
      if (g < 1 || g > kMaxGroups) return;
      Queue* q = &group(g).queue;
      for (size_t k = 0; k < fixes.size(); ++k) {
        if (fixes[k].hole && fixes[k].queue == q && fixes[k].pos == pos) {
          fixes.erase(fixes.begin() + static_cast<std::ptrdiff_t>(k));
          return;
        }
      }
    };
    for (uint32_t p = 0; p < kMaxSubscribers * kLoanEntries; ++p) {
      const uint64_t state = region_->pending.state[p].load(std::memory_order_acquire);
      const uint32_t phase = detail::pending_phase(state);
      if (phase == detail::kPendingEmpty) continue;
      const uint32_t g = detail::pending_group(state);
      if (g < 1 || g > kMaxGroups) {
        ++rep.inconsistencies;
        row_damaged = true;
        continue;
      }
      if (phase == detail::kPendingClaimed) {
        // Row 7: by I3 a Claimed row should not survive a static snapshot.
        ++rep.inconsistencies;
        continue;
      }
      if (phase == detail::kPendingPublished) {
        // Row 7: ownership follows the holder bit; do not modify the row.
        const uint32_t cell = region_->pending.cell[p].load(std::memory_order_acquire);
        const uint32_t id = detail::cell_block(cell);
        if (cell == detail::kNoEntry || id >= kBlockIds) {
          ++rep.inconsistencies;
          row_damaged = true;
          continue;
        }
        const uint32_t owner = detail::pending_owner(state);
        if (!(owner < kSlots && (states[id] & (1ULL << owner)))) ++refs[id];
        ++rep.inconsistencies;
        continue;
      }
      if (phase == detail::kPendingArmed || phase == detail::kPendingFlushing) {
        const uint32_t cell = region_->pending.cell[p].load(std::memory_order_acquire);
        const uint32_t id = detail::cell_block(cell);
        if (cell == detail::kNoEntry || id >= kBlockIds) {
          ++rep.inconsistencies;
          row_damaged = true;
          continue;
        }
        ++refs[id];
        continue;
      }
      if (phase != detail::kPendingCommitted) {
        ++rep.inconsistencies;
        row_damaged = true;
        continue;
      }
      const uint64_t ticket = region_->pending.ticket[p].load(std::memory_order_acquire);
      const uint64_t pos = detail::pending_ticket_pos(ticket);
      // Row 1: ticket group must match the state group.
      if (detail::pending_ticket_group(ticket) != g) {
        const uint32_t cell = region_->pending.cell[p].load(std::memory_order_acquire);
        const uint32_t id = detail::cell_block(cell);
        if (cell != detail::kNoEntry && id < kBlockIds) ++refs[id];
        ++rep.inconsistencies;
        row_damaged = true;
        drop_hole(g, pos);
        continue;
      }
      // Row 2: an invalid block id cannot be counted and is damage.
      const uint32_t cell = region_->pending.cell[p].load(std::memory_order_acquire);
      const uint32_t id = detail::cell_block(cell);
      if (cell == detail::kNoEntry || id >= kBlockIds) {
        ++rep.inconsistencies;
        row_damaged = true;
        drop_hole(g, pos);
        continue;
      }
      // N-4: a Committed row's position was reserved before the commit, so
      // it lies below enqueue_pos. An out-of-range position is damage; keep
      // the row and its possible unit, and do not tombstone a hole there.
      const uint64_t enqueue = group(g).queue.enqueue_pos.load(std::memory_order_acquire);
      if (pos >= enqueue) {
        ++refs[id];
        ++rep.inconsistencies;
        row_damaged = true;
        drop_hole(g, pos);
        continue;
      }
      const uint64_t seq = group(g).queue.cell(pos).sequence.load(std::memory_order_acquire);
      const bool hole = (seq & detail::kCellMarkSeqMask) == pos;
      RowFix fix = {p, state, g, id, pos, 2u};
      if (hole) {
        ++refs[id];
        fix.kind =
            detail::policy_durable(group(g).policy.load(std::memory_order_relaxed)) ? 0u : 1u;
      }
      row_fixes.push_back(fix);
    }
    std::atomic_thread_fence(std::memory_order_acquire);
    for (uint32_t i = 0; i < kSlots; ++i) {
      if (!(live & (1ULL << i))) continue;
      if (slot(i).activity.fetch_add(0, std::memory_order_acq_rel) != activity[i]) {
        return Status::kBusy;
      }
    }
    if (!list_ok || !queues_ok || row_damaged) return Status::kCorrupted;
    applied = true;
    bool complete = true;
    bool damaged = false;
    SHM_PUBSUB_FAULT_POINT("repair.after_snapshot");

    // Row repairs run before filling holes so a hole a row names is rearmed or
    // retired before its tombstone is written.
    for (size_t k = 0; k < row_fixes.size(); ++k) {
      auto row = region_->pending[row_fixes[k].index];
      uint64_t expected = row_fixes[k].state;
      const uint64_t state = row_fixes[k].state;
      const uint32_t g = row_fixes[k].group;
      if (row_fixes[k].kind == 0) {
        const uint64_t next =
            detail::make_pending_state(detail::pending_gen(state), detail::kPendingArmed, 0, g);
        if (row.state.compare_exchange_strong(expected, next, std::memory_order_acq_rel,
                                              std::memory_order_relaxed)) {
          rearmed = true;
        } else {
          complete = false;
          drop_hole(g, row_fixes[k].pos);
        }
      } else if (row_fixes[k].kind == 1) {
        if (row.state.compare_exchange_strong(expected, pending_empty(state),
                                              std::memory_order_acq_rel,
                                              std::memory_order_relaxed)) {
          release_bits(row_fixes[k].id, detail::kQueueUnit);
          group(g).discarded.fetch_add(1, std::memory_order_relaxed);
        } else {
          complete = false;
          drop_hole(g, row_fixes[k].pos);
        }
      } else {
        if (row.state.compare_exchange_strong(expected, pending_empty(state),
                                              std::memory_order_acq_rel,
                                              std::memory_order_relaxed)) {
          group(g).redelivered.fetch_add(1, std::memory_order_relaxed);
        } else {
          complete = false;
        }
      }
    }

    // The snapshot above is consistent. Cells and blocks found unowned in it
    // cannot become reachable again, so the repairs below are safe even if
    // live endpoints resume meanwhile; reference words are fixed by CAS.
    for (size_t k = 0; k < fixes.size(); ++k) {
      auto& c = fixes[k].queue->cell(fixes[k].pos);
      if (fixes[k].mark) {
        const uint64_t d = fixes[k].queue->dequeue_pos.load(std::memory_order_acquire);
        uint64_t expected = fixes[k].mark;
        // A marked cell at or after the head is committed again; a claimed
        // one is released like any claimed cell, its reference uncounted.
        const uint64_t next = fixes[k].pos < d ? fixes[k].pos + kQueueCapacity : fixes[k].pos + 1;
        if (!c.sequence.compare_exchange_strong(expected, next, std::memory_order_acq_rel)) {
          complete = false;
        } else if (fixes[k].pos < d) {
          ++rep.cells_released;
        }
        continue;
      }
      uint64_t expected = fixes[k].hole ? fixes[k].pos : fixes[k].pos + 1;
      if (fixes[k].hole) c.value.store(detail::kTombstone, std::memory_order_relaxed);
      const uint64_t next = fixes[k].hole ? fixes[k].pos + 1 : fixes[k].pos + kQueueCapacity;
      if (c.sequence.compare_exchange_strong(expected, next, std::memory_order_acq_rel)) {
        ++(fixes[k].hole ? rep.holes_filled : rep.cells_released);
      } else {
        complete = false;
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
      if (stale || (w & detail::kGroupClosing)) leave_group(g, stale, false);
      if (stale) ++rep.members_cleared;
    }
    const uint64_t holders = live & detail::kHolderMask;
    for (uint32_t id = 0; id < kBlockIds; ++id) {
      const uint64_t observed = states[id];
      const uint64_t computed =
          (observed & holders) | (static_cast<uint64_t>(refs[id]) << detail::kMaxHolderBits);
      if (in_free[id]) {
        if (observed != 0 || refs[id] != 0) ++rep.inconsistencies;
        // A leftover count alone is harmless: the next loan overwrites the
        // word. A live reference to a free block cannot be repaired, since the
        // block cannot be taken out of the list.
        if ((observed & holders) != 0 || refs[id] != 0) damaged = true;
        continue;
      }
      if (computed == observed && computed != 0) continue;
      uint64_t expected = observed;
      if (!header(id).state.compare_exchange_strong(expected, computed,
                                                    std::memory_order_acq_rel)) {
        complete = false;
        continue;
      }
      if (computed == 0) {
        SHM_PUBSUB_FAULT_POINT("repair.before_push");
        push_free(id, true);
        ++rep.orphans_freed;
      } else {
        ++rep.states_repaired;
      }
    }
    if (damaged) return Status::kCorrupted;
    return complete ? Status::kOk : Status::kBusy;
  }

  static Snapshot make_snapshot(const Region& region, const char* blocks, int fd) {
    Snapshot snap;
    snap.layout_version = region.version;
    snap.config_hash = region.config_hash;
    snap.block_count = kBlockCount;
    snap.block_size = kBlockSize;
    snap.queue_capacity = kQueueCapacity;
    uint32_t free_blocks = 0;
    snap.free_list_consistent = region.free_list.for_each_free([&](uint32_t) { ++free_blocks; });
    snap.free_blocks = free_blocks;
    snap.large_block_count = kLargeBlockCount;
    snap.large_block_size = kLargeBlockSize;
    if (kLargeBlockCount) {
      uint32_t large_free = 0;
      snap.free_list_consistent &=
          region.large_free_list.for_each_free([&](uint32_t) { ++large_free; });
      snap.large_free_blocks = large_free;
    }
    (void)blocks;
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
    return snap;
  }

  Options options_;
  std::atomic<uint64_t> next_heal_ns_{0};
  std::atomic<uint64_t> next_pool_heal_ns_{0};
  int fd_ = -1;
  Region* region_ = nullptr;
  char* blocks_ = nullptr;
  std::mutex mutex_;
  std::atomic<bool> flushing_{false};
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
