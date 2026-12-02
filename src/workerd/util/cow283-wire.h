// Diagnostic-only raw stream capture. Enabled separately from timing captures.
#pragma once
#include "cow283-stage.h"
#include <kj/async-io.h>
#include <atomic>
#include <cerrno>
namespace cow283 {
class Wire final: public kj::AsyncIoStream {
public:
  explicit Wire(kj::Own<kj::AsyncIoStream> inner): inner(kj::mv(inner)) {
    static std::atomic<uint64_t> next{0};
    char path[160];
    snprintf(path, sizeof(path), "/dev/shm/cow283-wire-%d-%ld-%lu.bin", getpid(), syscall(SYS_gettid), ++next);
    fd = open(path, O_WRONLY | O_CREAT | O_EXCL | O_CLOEXEC, 0600);
    if (fd < 0) _exit(189);
  }
  ~Wire() noexcept { close(fd); }
  kj::Promise<size_t> tryRead(void* data, size_t min, size_t max) override {
    return inner->tryRead(data, min, max).then([this, data](size_t n) {
      record(1, ++sequence, data, n); return n;
    });
  }
  kj::Promise<void> write(kj::ArrayPtr<const kj::byte> bytes) override {
    auto seq = ++sequence;
    record(2, seq, bytes.begin(), bytes.size());
    return inner->write(bytes).then([this, seq] { record(3, seq, nullptr, 0); });
  }
  kj::Promise<void> write(kj::ArrayPtr<const kj::ArrayPtr<const kj::byte>> pieces) override {
    auto seq = ++sequence;
    for (auto piece: pieces) record(2, seq, piece.begin(), piece.size());
    return inner->write(pieces).then([this, seq] { record(3, seq, nullptr, 0); });
  }
  kj::Promise<void> whenWriteDisconnected() override { return inner->whenWriteDisconnected(); }
  kj::Promise<void> whenPeerClosedWrite() override { return inner->whenPeerClosedWrite(); }
  void shutdownWrite() override { inner->shutdownWrite(); }
  void abortRead() override { inner->abortRead(); }
  void abortWrite(kj::Exception&& e) override { inner->abortWrite(kj::mv(e)); }
  kj::Maybe<int> getFd() const override { return inner->getFd(); }
  void getsockopt(int level, int option, void* value, unsigned int* length) override { inner->getsockopt(level, option, value, length); }
  void setsockopt(int level, int option, const void* value, unsigned int length) override { inner->setsockopt(level, option, value, length); }
  void getsockname(sockaddr* addr, unsigned int* length) override { inner->getsockname(addr, length); }
  void getpeername(sockaddr* addr, unsigned int* length) override { inner->getpeername(addr, length); }
private:
  void put(const void* data, size_t n) {
    auto p = static_cast<const char*>(data);
    while (n) { auto done = ::write(fd, p, n); if (done < 0 && errno == EINTR) continue;
      if (done <= 0) _exit(190); p += done; n -= done; }
  }
  void record(uint64_t kind, uint64_t seq, const void* data, size_t n) {
    uint64_t header[4] = {clockNs(CLOCK_MONOTONIC), kind, seq, n};
    put(header, sizeof(header)); put(data, n);
  }
  kj::Own<kj::AsyncIoStream> inner;
  int fd; uint64_t sequence = 0;
};
inline kj::Own<kj::AsyncIoStream> wire(kj::Own<kj::AsyncIoStream> stream) {
  if (access("/diagnostics/wire", F_OK) != 0) return stream;
  return kj::heap<Wire>(kj::mv(stream));
}
}
