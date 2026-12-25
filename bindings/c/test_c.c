#define _GNU_SOURCE
#include <fcntl.h>
#include <pthread.h>
#include <stdint.h>
#include <stdio.h>
#include <string.h>
#include <sys/stat.h>
#include <unistd.h>

#include "shm_pubsub.h"

static int g_failures = 0;
#define CHECK(c)            \
  do {                      \
    if (!(c)) g_failures++; \
  } while (0)

#define LAYOUT11_SIZE 1064960ULL
#define LAYOUT11_HASH 0xe8497cc3db394c7dULL
#define MAGIC 0x53484d5055425355ULL

/* Writes a ready header with the given version, magic and config hash. The
   file is `size` bytes; bytes after the 32-byte header are zero. */
static int write_layout_file(const char* name, uint32_t version, uint64_t config_hash,
                             uint64_t size) {
  char path[128];
  snprintf(path, sizeof(path), "/dev/shm%s", name);
  const int fd = open(path, O_CREAT | O_TRUNC | O_RDWR, 0600);
  if (fd < 0) return -1;
  unsigned char header[32];
  memset(header, 0, sizeof(header));
  const uint32_t init_state = 2; /* kReady */
  const uint64_t magic = MAGIC;
  const uint64_t region_size = size;
  memcpy(header + 0, &init_state, 4);
  memcpy(header + 4, &version, 4);
  memcpy(header + 8, &magic, 8);
  memcpy(header + 16, &config_hash, 8);
  memcpy(header + 24, &region_size, 8);
  const ssize_t written = write(fd, header, sizeof(header));
  const int ok = written == (ssize_t)sizeof(header) && ftruncate(fd, (off_t)size) == 0;
  close(fd);
  return ok ? 0 : -1;
}

struct thread_case {
  const char* fail_name;
  const char* good_name;
  int is_b;
  int fail_rc;
  char text1[160];
  char text2[160];
  pthread_barrier_t* barrier;
};

static void copy_error(char* out, size_t size) {
  const char* text = shm_pubsub_last_error();
  if (!text) {
    out[0] = '\0';
    return;
  }
  snprintf(out, size, "%s", text);
}

static void* thread_open(void* arg) {
  struct thread_case* t = arg;
  shm_pubsub_topic* topic = NULL;
  t->fail_rc = shm_pubsub_topic_open(t->fail_name, &topic);
  pthread_barrier_wait(t->barrier);
  copy_error(t->text1, sizeof(t->text1));
  pthread_barrier_wait(t->barrier);
  if (t->is_b) {
    shm_pubsub_topic* good = NULL;
    const int rc = shm_pubsub_topic_open(t->good_name, &good);
    if (rc == SHM_PUBSUB_OK) shm_pubsub_topic_close(good);
    t->fail_rc = t->fail_rc == SHM_PUBSUB_OK ? rc : t->fail_rc;
  }
  pthread_barrier_wait(t->barrier);
  copy_error(t->text2, sizeof(t->text2));
  return NULL;
}

/* Thread A opens `version_a`, thread B opens `version_b`; both fail with
   different version texts, then B succeeds on a normal region and A's text is
   unchanged. */
static int two_thread_versions(const char* name, uint32_t version_a, uint32_t version_b) {
  char name_a[64];
  char name_b[64];
  snprintf(name_a, sizeof(name_a), "/shm_pubsub_c_ta_%u_%d", (unsigned)version_a, (int)getpid());
  snprintf(name_b, sizeof(name_b), "/shm_pubsub_c_tb_%u_%d", (unsigned)version_b, (int)getpid());
  shm_pubsub_destroy(name_a);
  shm_pubsub_destroy(name_b);
  int ok = 1;
  if (write_layout_file(name_a, version_a, LAYOUT11_HASH, LAYOUT11_SIZE) != 0) return 0;
  if (write_layout_file(name_b, version_b, LAYOUT11_HASH, LAYOUT11_SIZE) != 0) return 0;
  pthread_barrier_t barrier;
  if (pthread_barrier_init(&barrier, NULL, 2) != 0) return 0;
  struct thread_case a;
  struct thread_case b;
  memset(&a, 0, sizeof(a));
  memset(&b, 0, sizeof(b));
  a.fail_name = name_a;
  a.good_name = name;
  a.is_b = 0;
  a.barrier = &barrier;
  b.fail_name = name_b;
  b.good_name = name;
  b.is_b = 1;
  b.barrier = &barrier;
  pthread_t ta;
  pthread_t tb;
  const int made_a = pthread_create(&ta, NULL, thread_open, &a) == 0;
  const int made_b = pthread_create(&tb, NULL, thread_open, &b) == 0;
  if (!made_a || !made_b) {
    pthread_barrier_destroy(&barrier);
    return 0;
  }
  pthread_join(ta, NULL);
  pthread_join(tb, NULL);
  pthread_barrier_destroy(&barrier);
  char expect_a[160];
  char expect_b[160];
  snprintf(expect_a, sizeof(expect_a),
           "shared-memory layout version mismatch: region %u, this build 12", (unsigned)version_a);
  snprintf(expect_b, sizeof(expect_b),
           "shared-memory layout version mismatch: region %u, this build 12", (unsigned)version_b);
  ok &= a.fail_rc == SHM_PUBSUB_NOT_SUPPORTED && b.fail_rc == SHM_PUBSUB_NOT_SUPPORTED;
  ok &= strcmp(a.text1, expect_a) == 0 && strcmp(b.text1, expect_b) == 0;
  ok &= strcmp(a.text1, b.text1) != 0;
  ok &= b.text2[0] == '\0';
  ok &= strcmp(a.text2, expect_a) == 0;
  shm_pubsub_destroy(name_a);
  shm_pubsub_destroy(name_b);
  return ok;
}

int main(void) {
  char name[64];
  snprintf(name, sizeof(name), "/shm_pubsub_c_%d", (int)getpid());
  /* A region left by an earlier run with the same pid would be attached, not created. */
  shm_pubsub_destroy(name);
  shm_pubsub_topic* topic = NULL;
  CHECK(shm_pubsub_topic_open(name, &topic) == SHM_PUBSUB_OK);
  shm_pubsub_publisher* pub = NULL;
  shm_pubsub_subscriber* sub = NULL;
  CHECK(shm_pubsub_publisher_create(topic, &pub) == SHM_PUBSUB_OK);
  CHECK(shm_pubsub_subscriber_create(topic, 0, 0, &sub) == SHM_PUBSUB_OK);

  void* data = NULL;
  uint32_t id = 0;
  CHECK(shm_pubsub_loan(pub, 4, &data, &id) == SHM_PUBSUB_OK);
  memcpy(data, "abcd", 4);
  CHECK(shm_pubsub_publish_loan(pub, id) == SHM_PUBSUB_OK);

  const void* view = NULL;
  size_t size = 0;
  uint32_t rid = 0;
  CHECK(shm_pubsub_take_loan(sub, &view, &size, &rid) == SHM_PUBSUB_OK);
  CHECK(size == 4 && memcmp(view, "abcd", 4) == 0);
  CHECK(shm_pubsub_release_read(sub, rid) == SHM_PUBSUB_OK);

  CHECK(shm_pubsub_publish_copy(pub, "xy", 2) == SHM_PUBSUB_OK);
  char buf[8];
  CHECK(shm_pubsub_receive(sub, buf, sizeof(buf), &size) == SHM_PUBSUB_OK && size == 2);
  CHECK(shm_pubsub_recover(topic) == SHM_PUBSUB_OK);
  CHECK(shm_pubsub_free_blocks(topic) == 256);

  /* Closing the topic first leaves the endpoints and a held loan usable. */
  CHECK(shm_pubsub_publish_copy(pub, "late", 4) == SHM_PUBSUB_OK);
  CHECK(shm_pubsub_take_loan(sub, &view, &size, &rid) == SHM_PUBSUB_OK);
  shm_pubsub_topic_close(topic);
  CHECK(size == 4 && memcmp(view, "late", 4) == 0);
  CHECK(shm_pubsub_release_read(sub, rid) == SHM_PUBSUB_OK);
  CHECK(shm_pubsub_publish_copy(pub, "on", 2) == SHM_PUBSUB_OK);
  CHECK(shm_pubsub_receive(sub, buf, sizeof(buf), &size) == SHM_PUBSUB_OK && size == 2 &&
        memcmp(buf, "on", 2) == 0);
  shm_pubsub_subscriber_destroy(sub);
  shm_pubsub_publisher_destroy(pub);

  /* shm_pubsub_last_error() general behavior. */
  shm_pubsub_topic* none = NULL;
  CHECK(shm_pubsub_last_error() != NULL);
  CHECK(shm_pubsub_topic_open(NULL, &none) == SHM_PUBSUB_INVALID_ARGUMENT);
  CHECK(shm_pubsub_last_error() != NULL &&
        strcmp(shm_pubsub_last_error(), "shm_pubsub_topic_open: invalid argument") == 0);
  CHECK(shm_pubsub_topic_open(name, NULL) == SHM_PUBSUB_INVALID_ARGUMENT);
  CHECK(shm_pubsub_last_error() != NULL &&
        strcmp(shm_pubsub_last_error(), "shm_pubsub_topic_open: invalid argument") == 0);
  CHECK(shm_pubsub_topic_open("noslash", &none) == SHM_PUBSUB_INVALID_ARGUMENT);
  CHECK(shm_pubsub_last_error() != NULL &&
        strcmp(shm_pubsub_last_error(), "shared-memory names must start with '/'") == 0);
  CHECK(shm_pubsub_topic_open(name, &none) == SHM_PUBSUB_OK);
  CHECK(shm_pubsub_last_error() != NULL && shm_pubsub_last_error()[0] == '\0');
  shm_pubsub_topic_close(none);

  /* A ready layout 11 DefaultConfig file is rejected with both versions. */
  char v11[64];
  snprintf(v11, sizeof(v11), "/shm_pubsub_c_v11_%d", (int)getpid());
  shm_pubsub_destroy(v11);
  CHECK(write_layout_file(v11, 11, LAYOUT11_HASH, LAYOUT11_SIZE) == 0);
  shm_pubsub_topic* bad = NULL;
  CHECK(shm_pubsub_topic_open(v11, &bad) == SHM_PUBSUB_NOT_SUPPORTED);
  CHECK(bad == NULL);
  const char* err = shm_pubsub_last_error();
  CHECK(err != NULL);
  CHECK(strcmp(err, "shared-memory layout version mismatch: region 11, this build 12") == 0);
  CHECK(strstr(err, "11") != NULL && strstr(err, "12") != NULL);
  CHECK(shm_pubsub_topic_open(name, &none) == SHM_PUBSUB_OK);
  CHECK(shm_pubsub_last_error() != NULL && shm_pubsub_last_error()[0] == '\0');
  shm_pubsub_topic_close(none);
  shm_pubsub_destroy(v11);

  /* Same layout version, protocol 1 hash: only the hash differs. */
  char p1[64];
  snprintf(p1, sizeof(p1), "/shm_pubsub_c_p1_%d", (int)getpid());
  shm_pubsub_destroy(p1);
  CHECK(write_layout_file(p1, 12, 0x681271e817d4ee35ULL, 1069056ULL) == 0);
  CHECK(shm_pubsub_topic_open(p1, &bad) == SHM_PUBSUB_NOT_SUPPORTED);
  CHECK(bad == NULL);
  err = shm_pubsub_last_error();
  CHECK(err != NULL);
  CHECK(strcmp(err, "shared-memory layout or configuration mismatch") == 0);
  shm_pubsub_destroy(p1);

  /* Two threads keep separate error texts, in both orders. */
  CHECK(two_thread_versions(name, 11, 10));
  CHECK(two_thread_versions(name, 10, 11));

  /* Repeated runs must not leave regions behind. */
  CHECK(shm_pubsub_destroy(name) == SHM_PUBSUB_OK);
  CHECK(shm_pubsub_destroy(name) == SHM_PUBSUB_INVALID_ARGUMENT);
  CHECK(shm_pubsub_destroy(NULL) == SHM_PUBSUB_INVALID_ARGUMENT);
  char path[96];
  snprintf(path, sizeof(path), "/dev/shm%s", name);
  CHECK(access(path, F_OK) != 0);
  return g_failures ? 1 : 0;
}
