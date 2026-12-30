// Cost of collect_garbage() when there is nothing to do: no dead endpoint, no
// parked hold, no waiter on any wake word, and no repair pending. The live
// subscribers are the only thing it has to look at.
// Usage: collect_idle_benchmark [iterations] [subscribers]
// Prints: subscribers,iterations,ns_per_call
#include <unistd.h>

#include <chrono>
#include <cstdio>
#include <cstdlib>
#include <memory>
#include <string>
#include <vector>

#include "shm_pubsub/shm_pubsub.hpp"

int main(int argc, char** argv) {
  const long iterations = argc > 1 ? std::strtol(argv[1], nullptr, 10) : 100000;
  const long subscribers = argc > 2 ? std::strtol(argv[2], nullptr, 10) : 0;
  using Topic = shm_pubsub::Topic<>;
  if (iterations <= 0 || subscribers < 0 ||
      static_cast<uint32_t>(subscribers) > Topic::kMaxSubscribers) {
    return 2;
  }
  shm_pubsub::Options o;
  o.name = "/shm_pubsub_collect_idle_" + std::to_string(getpid());
  // Nothing here publishes or blocks, so self-heal would never fire; turning
  // it off keeps the measured call the only maintenance in the loop.
  o.self_heal = false;
  o.unlink_on_destroy = false;
  Topic::destroy(o.name);
  struct DestroyOnExit {
    const std::string& name;
    ~DestroyOnExit() { Topic::destroy(name); }
  };
  double ns = 0;
  {
    // Declared before the topic so the region is destroyed after the topic
    // and endpoints have unwound, on every return path and on exceptions.
    DestroyOnExit destroy{o.name};
    Topic topic(o);
    std::vector<std::unique_ptr<Topic::Subscriber>> subs;
    for (long i = 0; i < subscribers; ++i) {
      subs.emplace_back(new Topic::Subscriber(topic));
    }
    size_t reclaimed = 0;
    for (long i = 0; i < iterations; ++i) reclaimed += topic.collect_garbage();
    // Every endpoint is alive, so nothing may have been reclaimed. A non-zero
    // count means the measurement did not measure an idle collect.
    if (reclaimed != 0) return 3;
    const long warmup = iterations / 10 < 20000 ? iterations / 10 : 20000;
    for (long i = 0; i < warmup; ++i) reclaimed += topic.collect_garbage();
    if (reclaimed != 0) return 3;
    const auto start = std::chrono::steady_clock::now();
    for (long i = 0; i < iterations; ++i) reclaimed += topic.collect_garbage();
    ns = std::chrono::duration<double, std::nano>(std::chrono::steady_clock::now() - start).count();
    if (reclaimed != 0) return 3;
  }
  std::printf("subscribers,iterations,ns_per_call\n");
  std::printf("%ld,%ld,%.3f\n", subscribers, iterations, ns / static_cast<double>(iterations));
  return 0;
}
