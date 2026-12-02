#ifndef SHM_PUBSUB_EVENTFD_BRIDGE_HPP_
#define SHM_PUBSUB_EVENTFD_BRIDGE_HPP_

#include <poll.h>
#include <sys/eventfd.h>
#include <unistd.h>

#include <atomic>
#include <chrono>
#include <cstdint>
#include <system_error>
#include <thread>
#include <vector>

#include "shm_pubsub/wait_set.hpp"

namespace shm_pubsub {

// A thread that waits on a WaitSet and writes to an eventfd, so an epoll or
// libuv loop can wake on subscribers without depending on futex_waitv itself.
//
// The eventfd behaves like a level-triggered readiness flag with at most one
// tick outstanding: while some subscriber is ready and no tick is unread, the
// bridge writes one. After reading a tick the caller must drain every
// subscriber until take() returns kWouldBlock; anything still queued after
// that produces the next tick. A stopped subscriber produces one tick of its
// own and is then dropped; when none remain, the thread exits.
class EventfdBridge {
 public:
  EventfdBridge() : fd_(eventfd(0, EFD_CLOEXEC | EFD_SEMAPHORE | EFD_NONBLOCK)) {
    if (fd_ < 0) throw std::system_error(errno, std::generic_category(), "eventfd");
  }
  ~EventfdBridge() {
    stop();
    if (fd_ >= 0) {
      close(fd_);
      fd_ = -1;
    }
  }

  EventfdBridge(const EventfdBridge&) = delete;
  EventfdBridge& operator=(const EventfdBridge&) = delete;

  template <class Subscriber>
  bool add(Subscriber& subscriber) {
    if (thread_.joinable()) return false;
    return set_.add(subscriber);
  }

  int fd() const { return fd_; }

  // Spawns the waiter. kNotSupported when the kernel has no futex_waitv.
  Status start() {
    if (thread_.joinable()) return Status::kInvalidArgument;
    if (!WaitSet::supported()) return Status::kNotSupported;
    if (set_.size() == 0) return Status::kInvalidArgument;
    stop_.store(false);
    thread_ = std::thread(&EventfdBridge::run, this);
    return Status::kOk;
  }

  void stop() {
    stop_.store(true);
    if (thread_.joinable()) thread_.join();
  }

 private:
  void run() {
    const size_t count = set_.size();
    std::vector<unsigned char> dropped(count, 0);
    while (!stop_.load(std::memory_order_acquire)) {
      bool any_live = false;
      bool any_ready = false;
      for (size_t i = 0; i < count; ++i) {
        if (dropped[i]) continue;
        const Status status = set_.observe(i);
        if (status == Status::kStopped) {
          signal();
          dropped[i] = 1;
          continue;
        }
        any_live = true;
        if (status == Status::kOk) any_ready = true;
      }
      if (!any_live) break;
      if (any_ready) {
        if (!tick_pending()) signal();
        // Nothing to wait on until the consumer reads the tick and drains;
        // there is no futex for "the queue became empty".
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
        continue;
      }
      size_t index = 0;
      const Status status = set_.wait_masked(std::chrono::milliseconds(20), &index,
                                             [&dropped](size_t i) { return dropped[i] != 0; });
      if (status == Status::kNotSupported || status == Status::kInvalidArgument) break;
    }
  }

  bool tick_pending() const {
    pollfd pfd = {};
    pfd.fd = fd_;
    pfd.events = POLLIN;
    return poll(&pfd, 1, 0) == 1 && (pfd.revents & POLLIN);
  }

  void signal() {
    const uint64_t one = 1;
    if (write(fd_, &one, sizeof(one)) < 0 && errno != EAGAIN) {
      // The counter is saturated; the reader is already behind.
    }
  }

  WaitSet set_;
  int fd_;
  std::atomic<bool> stop_{false};
  std::thread thread_;
};

}  // namespace shm_pubsub

#endif  // SHM_PUBSUB_EVENTFD_BRIDGE_HPP_
