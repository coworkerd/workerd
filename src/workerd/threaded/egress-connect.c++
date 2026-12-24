// Copyright (c) 2026 Cloudflare, Inc.
// Licensed under the Apache 2.0 license found in the LICENSE file or at:
//     https://opensource.org/licenses/Apache-2.0

#include "egress-connect.h"

#include <kj/debug.h>

namespace workerd::threaded {
namespace {
using kj::byte;

constexpr size_t MAX_RECORD = 16 * 1024;

class EgressStream final: public kj::AsyncIoStream {
 public:
  explicit EgressStream(kj::Own<kj::AsyncIoStream> wire): wire(kj::mv(wire)) {
    reader = receive().eagerlyEvaluate([this](kj::Exception&& error) {
      lost = true;
      readable.fulfiller->reject(error.clone());
      disconnected.fulfiller->reject(kj::mv(error));
    });
  }

  kj::Promise<size_t> tryRead(void* buffer, size_t minBytes, size_t maxBytes) override {
    size_t total = 0;
    while (total < minBytes || (total == 0 && maxBytes > 0 && available.size() > 0)) {
      if (available.size() == 0) {
        if (ended) break;
        if (lost && total > 0) break;
        co_await ready;
        if (ended) break;
      }
      auto count = kj::min(available.size(), maxBytes - total);
      memcpy(static_cast<byte*>(buffer) + total, available.begin(), count);
      available = available.slice(count);
      total += count;
      if (available.size() == 0) {
        readable = kj::newPromiseAndFulfiller<void>();
        ready = readable.promise.fork();
        consumed->fulfill();
      }
    }
    co_return total;
  }

  kj::Promise<void> write(kj::ArrayPtr<const byte> bytes) override {
    KJ_REQUIRE(!finishing && !lost, "egress socket closed");
    while (bytes.size() > 0) {
      auto n = kj::min(bytes.size(), MAX_RECORD);
      co_await send(bytes.first(n));
      bytes = bytes.slice(n);
    }
  }

  kj::Promise<void> write(kj::ArrayPtr<const kj::ArrayPtr<const byte>> pieces) override {
    for (auto piece: pieces) co_await write(piece);
  }

  void shutdownWrite() override {
    if (finishing) return;
    finishing = true;
    sender = finish().eagerlyEvaluate([this](kj::Exception&&) {
      // The node can close immediately after its end record. Only the reader
      // knows whether the bytes still in the socket end normally.
      finished = true;
      if (ended) disconnected.fulfiller->fulfill();
    });
  }

  kj::Promise<void> whenWriteDisconnected() override {
    return closed.addBranch();
  }

 private:
  kj::Own<kj::AsyncIoStream> wire;
  bool lost = false;
  bool ended = false;
  bool finishing = false;
  bool finished = false;
  kj::ArrayPtr<const byte> available;
  kj::Own<kj::PromiseFulfiller<void>> consumed;
  kj::PromiseFulfillerPair<void> readable = kj::newPromiseAndFulfiller<void>();
  kj::ForkedPromise<void> ready = readable.promise.fork();
  kj::PromiseFulfillerPair<void> disconnected = kj::newPromiseAndFulfiller<void>();
  kj::ForkedPromise<void> closed = disconnected.promise.fork();
  kj::Promise<void> reader = nullptr;
  kj::Promise<void> sender = nullptr;

  kj::Promise<void> send(kj::ArrayPtr<const byte> data) {
    byte header[] = {0, 0, byte(data.size() >> 8), byte(data.size())};
    kj::ArrayPtr<const byte> parts[] = {header, data};
    co_await wire->write(parts);
  }

  kj::Promise<void> finish() {
    co_await send(nullptr);
    finished = true;
    if (ended) disconnected.fulfiller->fulfill();
  }

  kj::Promise<void> publish(kj::ArrayPtr<const byte> data) {
    auto gate = kj::newPromiseAndFulfiller<void>();
    consumed = kj::mv(gate.fulfiller);
    available = data;
    readable.fulfiller->fulfill();
    co_await gate.promise;
  }

  kj::Promise<void> receive() {
    byte header[4];
    byte data[MAX_RECORD];
    for (;;) {
      KJ_REQUIRE(co_await wire->tryRead(header, 4, 4) == 4, "lost egress connection");
      size_t n = (size_t(header[0]) << 24) | (size_t(header[1]) << 16) |
          (size_t(header[2]) << 8) | header[3];
      KJ_REQUIRE(n <= MAX_RECORD, "invalid egress record length");
      if (n == 0) break;
      while (n > 0) {
        auto count = co_await wire->tryRead(data, 1, n);
        KJ_REQUIRE(count > 0, "lost egress record");
        co_await publish(kj::arrayPtr(data, count));
        n -= count;
      }
    }

    // A peer may keep reading for an arbitrary time. Check for any trailing
    // data already queued before exposing EOF and keep checking afterwards.
    auto tail = wire->tryRead(data, 1, 1).fork();
    co_await tail.addBranch().then([](size_t n) {
      KJ_REQUIRE(n == 0, "data after egress end");
    }).exclusiveJoin(kj::evalLast([] {}));
    ended = true;
    readable.fulfiller->fulfill();
    if (finished) {
      disconnected.fulfiller->fulfill();
      co_return;
    }
    KJ_REQUIRE(co_await tail == 0, "data after egress end");
    disconnected.fulfiller->fulfill();
  }
};

}  // namespace

kj::Own<kj::AsyncIoStream> newEgressStream(kj::Own<kj::AsyncIoStream> tunnel) {
  return kj::heap<EgressStream>(kj::mv(tunnel));
}
}  // namespace workerd::threaded
