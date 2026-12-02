// Diagnostic-only #283 stage recorder. Never wraps; overflow invalidates the capture.
#pragma once
#include <array>
#include <cstdint>
#include <cstring>
#include <string_view>
#include <cstdio>
#include <fcntl.h>
#include <sys/mman.h>
#include <sys/syscall.h>
#include <time.h>
#include <unistd.h>
namespace cow283 {
using Id = std::array<char, 96>;
struct Record { uint64_t ns, cpuNs, sequence; uint32_t kind, length; Id id; };
static_assert(sizeof(Record) == 128);
struct Header { uint64_t magic, count, overflow, pid, tid, capacity; };
inline bool enabled() { static const bool value = access("/diagnostics/enable", F_OK) == 0; return value; }
inline Id identity(std::string_view descriptor) {
  Id id{};
  if (!enabled()) return id;
  auto p = descriptor.find("\"invocationId\"");
  if (p == descriptor.npos) return id;
  p = descriptor.find(':', p + 14);
  if (p == descriptor.npos) return id;
  p = descriptor.find('"', p + 1);
  if (p == descriptor.npos) return id;
  auto end = descriptor.find('"', ++p);
  if (end == descriptor.npos || end - p >= id.size()) _exit(183);
  auto value = descriptor.substr(p, end - p);
  if (value.find('\\') != value.npos) _exit(184);
  memcpy(id.data(), value.data(), value.size());
  return id;
}
inline uint64_t clockNs(clockid_t clock) {
  timespec ts{}; if (clock_gettime(clock, &ts) != 0) _exit(185);
  return uint64_t(ts.tv_sec) * 1000000000 + ts.tv_nsec;
}
struct Ring {
  Header* header = nullptr; Record* records = nullptr;
  Ring() {
    constexpr uint64_t capacity = 524288;
    char path[128];
    const auto pid = getpid(), tid = pid_t(syscall(SYS_gettid));
    snprintf(path, sizeof(path), "/dev/shm/cow283-stage-%d-%d.bin", pid, tid);
    int fd = open(path, O_RDWR | O_CREAT | O_EXCL | O_CLOEXEC, 0600);
    if (fd < 0) _exit(186);
    const size_t bytes = 4096 + capacity * sizeof(Record);
    if (ftruncate(fd, bytes) != 0) _exit(187);
    void* base = mmap(nullptr, bytes, PROT_READ | PROT_WRITE, MAP_SHARED, fd, 0);
    close(fd);
    if (base == MAP_FAILED) _exit(188);
    header = static_cast<Header*>(base);
    *header = {0x28357001, 0, 0, uint64_t(pid), uint64_t(tid), capacity};
    records = reinterpret_cast<Record*>(static_cast<char*>(base) + 4096);
  }
};
inline void mark(uint32_t kind, const Id& id) {
  if (!enabled() || id[0] == 0) return;
  thread_local Ring ring;
  auto index = ring.header->count;
  if (index == ring.header->capacity) { ring.header->overflow = 1; return; }
  ring.records[index] = {clockNs(CLOCK_MONOTONIC), clockNs(CLOCK_THREAD_CPUTIME_ID), index,
      kind, uint32_t(strnlen(id.data(), id.size())), id};
  __atomic_store_n(&ring.header->count, index + 1, __ATOMIC_RELEASE);
}
inline void markJson(uint32_t kind, std::string_view json) { mark(kind, identity(json)); }
}  // namespace cow283
