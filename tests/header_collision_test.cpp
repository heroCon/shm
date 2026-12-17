// 0.2 defined BLOCK_SIZE and friends at global scope, which collided with
// kernel headers. Everything now lives in namespace shm_pubsub.
//
// The library comes first on purpose: with glibc before 2.36, <sys/mount.h>
// fails after anything that pulls in <linux/mount.h>, as <linux/io_uring.h>
// does. The same constraint fixes the order of the two system headers.
#include "shm_pubsub/io_uring.hpp"
#include "shm_pubsub/shm_pubsub.hpp"
// Separate include blocks, so clang-format keeps this order.
#include <sys/mount.h>
// <linux/fs.h> includes <linux/mount.h>.
#include <linux/fs.h>

int main() {
  static_assert(shm_pubsub::Topic<>::max_payload_size() == 4096 - 64, "default payload");
  return BLOCK_SIZE > 0 ? 0 : 1;
}
