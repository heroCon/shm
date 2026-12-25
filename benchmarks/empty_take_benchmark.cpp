// Q3: cost of take() on an empty durable group, one member, no parked rows.
// Usage: empty_take_benchmark [iterations]
// Prints one line: iterations,ns_per_call
#include <unistd.h>

#include <chrono>
#include <cstdio>
#include <cstdlib>
#include <string>

#include "shm_pubsub/shm_pubsub.hpp"

int main(int argc, char** argv) {
  const long iterations = argc > 1 ? std::strtol(argv[1], nullptr, 10) : 2000000;
  if (iterations <= 0) return 2;
  shm_pubsub::Options o;
  o.name = "/shm_pubsub_empty_take_" + std::to_string(getpid());
  o.self_heal = false;
  o.unlink_on_destroy = false;
  shm_pubsub::Topic<>::destroy(o.name);
  struct DestroyOnExit {
    const std::string& name;
    ~DestroyOnExit() { shm_pubsub::Topic<>::destroy(name); }
  };
  double ns = 0;
  {
    // Declared before the topic so the region is destroyed after the topic
    // and endpoints have unwound, on every return path and on exceptions.
    DestroyOnExit destroy{o.name};
    shm_pubsub::Topic<> topic(o);
    shm_pubsub::SubscriberOptions w;
    w.group = 1;
    w.delivery = shm_pubsub::Delivery::kAtLeastOnce;
    w.durable = true;
    shm_pubsub::Topic<>::Subscriber sub(topic, w);
    shm_pubsub::Topic<>::ReadLoan loan;
    for (long i = 0; i < 100000; ++i) {
      if (sub.take(loan) != shm_pubsub::Status::kWouldBlock) return 3;
    }
    const auto start = std::chrono::steady_clock::now();
    for (long i = 0; i < iterations; ++i) {
      if (sub.take(loan) != shm_pubsub::Status::kWouldBlock) return 3;
    }
    ns = std::chrono::duration<double, std::nano>(std::chrono::steady_clock::now() - start).count();
  }
  std::printf("%ld,%.3f\n", iterations, ns / static_cast<double>(iterations));
  return 0;
}
