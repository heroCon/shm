#include "shm_pubsub.h"

#include <atomic>
#include <cstring>
#include <exception>
#include <new>
#include <string>

#include "shm_pubsub/shm_pubsub.hpp"

namespace {

using Topic = shm_pubsub::Topic<>;

int code(shm_pubsub::Status status) { return static_cast<int>(status); }

struct Publisher {
  Topic::Publisher impl;
  Topic::WriteLoan loans[Topic::kMaxLoansPerPublisher];
  explicit Publisher(Topic& topic) : impl(topic) {}
  Topic::WriteLoan* find(uint32_t id) {
    if (id >= Topic::kMaxLoansPerPublisher || !loans[id]) return nullptr;
    return &loans[id];
  }
};

static_assert(static_cast<int>(shm_pubsub::Status::kOk) == SHM_PUBSUB_OK, "status order");
static_assert(static_cast<int>(shm_pubsub::Status::kDeadLettered) == SHM_PUBSUB_DEAD_LETTERED,
              "status order");
// The C API has no region layout of its own. This is its copy of the compat
// check: bump it in the same change as detail::kLayoutVersion.
static_assert(shm_pubsub::detail::kLayoutVersion == 12, "layout version");

thread_local std::string last_error;

struct Subscriber {
  Topic::Subscriber impl;
  Topic::ReadLoan loan;
  explicit Subscriber(Topic& topic, const shm_pubsub::SubscriberOptions& options)
      : impl(topic, options) {}
};

}  // namespace

// Endpoints point into the mapping, so each holds a reference and
// shm_pubsub_topic_close only drops the caller's.
struct shm_pubsub_topic {
  Topic impl;
  std::atomic<uint32_t> refs{1};
  explicit shm_pubsub_topic(const std::string& name) : impl(name) {}
};

namespace {

void unref(shm_pubsub_topic* topic) {
  if (topic->refs.fetch_sub(1, std::memory_order_acq_rel) == 1) delete topic;
}

struct TopicRef {
  shm_pubsub_topic* topic;
  explicit TopicRef(shm_pubsub_topic* t) : topic(t) {
    topic->refs.fetch_add(1, std::memory_order_relaxed);
  }
  TopicRef(const TopicRef&) = delete;
  TopicRef& operator=(const TopicRef&) = delete;
  ~TopicRef() { unref(topic); }
};

}  // namespace

// ref is declared first so the topic outlives the endpoint's destructor.
struct shm_pubsub_publisher {
  TopicRef ref;
  Publisher impl;
  explicit shm_pubsub_publisher(shm_pubsub_topic* topic) : ref(topic), impl(topic->impl) {}
};
struct shm_pubsub_subscriber {
  TopicRef ref;
  Subscriber impl;
  shm_pubsub_subscriber(shm_pubsub_topic* topic, const shm_pubsub::SubscriberOptions& options)
      : ref(topic), impl(topic->impl, options) {}
};

int shm_pubsub_topic_open(const char* name, shm_pubsub_topic** out) {
  last_error.clear();
  if (!name || !out) {
    last_error = "shm_pubsub_topic_open: invalid argument";
    return SHM_PUBSUB_INVALID_ARGUMENT;
  }
  try {
    *out = new shm_pubsub_topic(name);
  } catch (const std::invalid_argument& e) {
    last_error = e.what() ? e.what() : "";
    return SHM_PUBSUB_INVALID_ARGUMENT;
  } catch (const std::exception& e) {
    last_error = e.what() ? e.what() : "";
    return SHM_PUBSUB_NOT_SUPPORTED;
  } catch (...) {
    last_error = "shm_pubsub_topic_open: unknown error";
    return SHM_PUBSUB_NOT_SUPPORTED;
  }
  return SHM_PUBSUB_OK;
}

const char* shm_pubsub_last_error(void) { return last_error.c_str(); }

void shm_pubsub_topic_close(shm_pubsub_topic* topic) {
  if (topic) unref(topic);
}

int shm_pubsub_destroy(const char* name) {
  if (!name || !Topic::destroy(name)) return SHM_PUBSUB_INVALID_ARGUMENT;
  return SHM_PUBSUB_OK;
}

int shm_pubsub_collect_garbage(shm_pubsub_topic* topic) {
  if (!topic) return SHM_PUBSUB_INVALID_ARGUMENT;
  topic->impl.collect_garbage();
  return SHM_PUBSUB_OK;
}

int shm_pubsub_recover(shm_pubsub_topic* topic) {
  if (!topic) return SHM_PUBSUB_INVALID_ARGUMENT;
  return code(topic->impl.recover());
}

unsigned shm_pubsub_free_blocks(shm_pubsub_topic* topic) {
  return topic ? topic->impl.snapshot().free_blocks : 0;
}

int shm_pubsub_publisher_create(shm_pubsub_topic* topic, shm_pubsub_publisher** out) {
  if (!topic || !out) return SHM_PUBSUB_INVALID_ARGUMENT;
  try {
    *out = new shm_pubsub_publisher(topic);
  } catch (const std::exception&) {
    return SHM_PUBSUB_BUSY;
  }
  return SHM_PUBSUB_OK;
}

void shm_pubsub_publisher_destroy(shm_pubsub_publisher* publisher) { delete publisher; }

int shm_pubsub_publish_copy(shm_pubsub_publisher* publisher, const void* data, size_t size) {
  if (!publisher) return SHM_PUBSUB_INVALID_ARGUMENT;
  return code(publisher->impl.impl.publish_copy(data, size).status);
}

int shm_pubsub_loan(shm_pubsub_publisher* publisher, size_t size, void** data, uint32_t* id) {
  if (!publisher || !data || !id) return SHM_PUBSUB_INVALID_ARGUMENT;
  for (uint32_t i = 0; i < Topic::kMaxLoansPerPublisher; ++i) {
    if (publisher->impl.loans[i]) continue;
    const int status = code(publisher->impl.impl.loan(size, publisher->impl.loans[i]));
    if (status != SHM_PUBSUB_OK) return status;
    *data = publisher->impl.loans[i].data();
    *id = i;
    return SHM_PUBSUB_OK;
  }
  return SHM_PUBSUB_LOAN_LIMIT;
}

int shm_pubsub_publish_loan(shm_pubsub_publisher* publisher, uint32_t id) {
  if (!publisher) return SHM_PUBSUB_INVALID_ARGUMENT;
  Topic::WriteLoan* loan = publisher->impl.find(id);
  if (!loan) return SHM_PUBSUB_INVALID_ARGUMENT;
  const int status = code(publisher->impl.impl.publish(std::move(*loan)).status);
  return status;
}

int shm_pubsub_release_loan(shm_pubsub_publisher* publisher, uint32_t id) {
  if (!publisher) return SHM_PUBSUB_INVALID_ARGUMENT;
  Topic::WriteLoan* loan = publisher->impl.find(id);
  if (!loan) return SHM_PUBSUB_INVALID_ARGUMENT;
  loan->reset();
  return SHM_PUBSUB_OK;
}

int shm_pubsub_subscriber_create(shm_pubsub_topic* topic, uint32_t group, uint32_t overflow,
                                 shm_pubsub_subscriber** out) {
  if (!topic || !out) return SHM_PUBSUB_INVALID_ARGUMENT;
  shm_pubsub::SubscriberOptions options;
  options.group = group;
  options.overflow = static_cast<shm_pubsub::Overflow>(overflow);
  try {
    *out = new shm_pubsub_subscriber(topic, options);
  } catch (const std::invalid_argument&) {
    return SHM_PUBSUB_INVALID_ARGUMENT;
  } catch (const std::exception&) {
    return SHM_PUBSUB_BUSY;
  }
  return SHM_PUBSUB_OK;
}

void shm_pubsub_subscriber_destroy(shm_pubsub_subscriber* subscriber) { delete subscriber; }

int shm_pubsub_receive(shm_pubsub_subscriber* subscriber, void* buffer, size_t capacity,
                       size_t* size) {
  if (!subscriber || !size) return SHM_PUBSUB_INVALID_ARGUMENT;
  const shm_pubsub::ReceiveResult result = subscriber->impl.impl.receive(buffer, capacity);
  *size = result.size;
  return code(result.status);
}

int shm_pubsub_wait_receive(shm_pubsub_subscriber* subscriber, void* buffer, size_t capacity,
                            size_t* size, int timeout_ms) {
  if (!subscriber || !size) return SHM_PUBSUB_INVALID_ARGUMENT;
  const shm_pubsub::ReceiveResult result =
      subscriber->impl.impl.wait_receive(buffer, capacity, std::chrono::milliseconds(timeout_ms));
  *size = result.size;
  return code(result.status);
}

int shm_pubsub_take_loan(shm_pubsub_subscriber* subscriber, const void** data, size_t* size,
                         uint32_t* id) {
  if (!subscriber || !data || !size || !id) return SHM_PUBSUB_INVALID_ARGUMENT;
  if (subscriber->impl.loan) return SHM_PUBSUB_LOAN_LIMIT;
  const int status = code(subscriber->impl.impl.take(subscriber->impl.loan));
  if (status != SHM_PUBSUB_OK) return status;
  *data = subscriber->impl.loan.data();
  *size = subscriber->impl.loan.size();
  *id = 0;
  return SHM_PUBSUB_OK;
}

int shm_pubsub_release_read(shm_pubsub_subscriber* subscriber, uint32_t id) {
  if (!subscriber || id != 0 || !subscriber->impl.loan) return SHM_PUBSUB_INVALID_ARGUMENT;
  subscriber->impl.loan.reset();
  return SHM_PUBSUB_OK;
}
