// Builds against single_include/shm_pubsub.hpp alone, without include/.
#include <shm_pubsub.hpp>
// Separate include blocks: with glibc before 2.36, <sys/mount.h> must still
// compile after the amalgamated header.
#include <sys/mount.h>
#include <unistd.h>

#include <cstdio>
#include <cstring>
#include <string>

static int g_failures = 0;

#define CHECK(condition)                                                                 \
  do {                                                                                   \
    if (!(condition)) {                                                                  \
      std::fprintf(stderr, "%s:%d: CHECK failed: %s\n", __FILE__, __LINE__, #condition); \
      ++g_failures;                                                                      \
    }                                                                                    \
  } while (false)

int main() {
  const std::string name = "/shm_pubsub_single_" + std::to_string(getpid());
  shm_pubsub::Topic<>::destroy(name);
  {
    shm_pubsub::Options options;
    options.name = name;
    shm_pubsub::Topic<> topic(options);
    shm_pubsub::Topic<>::Subscriber sub(topic);
    shm_pubsub::Topic<>::Publisher pub(topic);

    bool should_wait = false;
    shm_pubsub::FutexWait wait = shm_pubsub::arm_futex_wait(sub, &should_wait);
    CHECK(should_wait);
    CHECK(wait.armed);
#if SHM_PUBSUB_HAS_IO_URING_FUTEX
    io_uring_sqe sqe;
    std::memset(&sqe, 0, sizeof(sqe));
    shm_pubsub::prepare_futex_wait(&sqe, wait);
    CHECK(sqe.opcode == IORING_OP_FUTEX_WAIT);
    CHECK(sqe.off == wait.expected);
#endif
    shm_pubsub::disarm_futex_wait(&wait);
    CHECK(sub.wait_handle().waiters->load() == 0);

    const char payload[] = "single";
    CHECK(pub.publish_copy(payload, sizeof(payload)).status == shm_pubsub::Status::kOk);
    shm_pubsub::Topic<>::ReadLoan loan;
    CHECK(sub.take(loan) == shm_pubsub::Status::kOk);
    CHECK(loan.size() == sizeof(payload) &&
          std::memcmp(loan.data(), payload, sizeof(payload)) == 0);
  }
  shm_pubsub::Topic<>::destroy(name);
  std::printf("single_include_test: io_uring futex %s\n",
              SHM_PUBSUB_HAS_IO_URING_FUTEX ? "available" : "compiled out");
  if (g_failures) std::fprintf(stderr, "single_include_test: %d failure(s)\n", g_failures);
  return g_failures ? 1 : 0;
}
