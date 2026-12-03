// Copyright (c) 2026 Cloudflare, Inc.
// Licensed under the Apache 2.0 license found in the LICENSE file or at:
//     https://opensource.org/licenses/Apache-2.0
#pragma once

#include <capnp/serialize-async.h>
#include <kj/debug.h>

namespace workerd::threaded {

// Yield the session reader to queued replies without changing RPC flow control.
class SessionReadBoundary final: public capnp::MessageStream {
public:
  SessionReadBoundary(capnp::MessageStream& inner, kj::Function<bool()> queued)
      : inner(inner), queued(kj::mv(queued)) {}

  kj::Promise<kj::Maybe<capnp::MessageReaderAndFds>> tryReadMessage(
      kj::ArrayPtr<kj::OwnFd> fds, capnp::ReaderOptions options,
      kj::ArrayPtr<capnp::word> scratch) override {
    KJ_IF_SOME(error, failed) { return error.clone(); }
    if (!writing && !queued()) return inner.tryReadMessage(fds, options, scratch);
    KJ_IF_SOME(waiter, waitingRead) {
      KJ_REQUIRE(!waiter->isWaiting(), "concurrent session message reads");
    }
    auto gate = kj::newPromiseAndFulfiller<void>();
    waitingRead = kj::mv(gate.fulfiller);
    // Suspending here lets the library's idle-queue write run. Recheck the queue
    // after completion, since another reply may have arrived during that write.
    return gate.promise.then([this, fds, options, scratch]() mutable {
      return tryReadMessage(fds, options, scratch);
    });
  }

  kj::Promise<void> writeMessage(kj::ArrayPtr<const int> fds,
      kj::ArrayPtr<const kj::ArrayPtr<const capnp::word>> segments) override {
    return track(inner.writeMessage(fds, segments));
  }

  kj::Promise<void> writeMessages(
      kj::ArrayPtr<kj::ArrayPtr<const kj::ArrayPtr<const capnp::word>>> messages) override {
    return track(inner.writeMessages(messages));
  }

  kj::Maybe<int> getSendBufferSize() override { return inner.getSendBufferSize(); }
  kj::Promise<void> end() override { return inner.end(); }

private:
  capnp::MessageStream& inner;
  kj::Function<bool()> queued;
  kj::Maybe<kj::Own<kj::PromiseFulfiller<void>>> waitingRead;
  kj::Maybe<kj::Exception> failed;
  bool writing = false;

  kj::Promise<void> track(kj::Promise<void> write) {
    KJ_REQUIRE(!writing, "concurrent session message writes");
    writing = true;
    return write.then([this]() {
      writing = false;
      KJ_IF_SOME(waiter, waitingRead) {
        if (waiter->isWaiting()) waiter->fulfill();
      }
      waitingRead = kj::none;
    }, [this](kj::Exception&& error) {
      writing = false;
      failed = error.clone();
      KJ_IF_SOME(waiter, waitingRead) {
        if (waiter->isWaiting()) waiter->reject(error.clone());
      }
      waitingRead = kj::none;
      kj::throwRecoverableException(kj::mv(error));
    });
  }
};

}  // namespace workerd::threaded
