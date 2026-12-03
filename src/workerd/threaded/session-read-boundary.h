// Copyright (c) 2026 Cloudflare, Inc.
// Licensed under the Apache 2.0 license found in the LICENSE file or at:
//     https://opensource.org/licenses/Apache-2.0
#pragma once

#include <capnp/serialize-async.h>
#include <kj/debug.h>

namespace workerd::threaded {

// Yield each held read for at most one completed write, without changing RPC flow control.
// The peer must keep reading independently of its writes: the node implements this
// in common/rpc-clock.h, CountedRpcStream::tryReadMessage(), which calls its inner
// AsyncIoMessageStream directly and never waits for RpcWriteObservation.
// This adapter must outlive its read/write promises, as in serveExecutionSocket().
class SessionReadBoundary final: public capnp::MessageStream {
 public:
  SessionReadBoundary(capnp::MessageStream& inner, kj::Function<bool()> queued)
      : inner(inner),
        queued(kj::mv(queued)) {}

  kj::Promise<kj::Maybe<capnp::MessageReaderAndFds>> tryReadMessage(kj::ArrayPtr<kj::OwnFd> fds,
      capnp::ReaderOptions options,
      kj::ArrayPtr<capnp::word> scratch) override {
    KJ_IF_SOME(error, failed) {
      return error.clone();
    }
    if (!writing && !queued()) return inner.tryReadMessage(fds, options, scratch);
    KJ_IF_SOME(waiter, waitingRead) {
      KJ_REQUIRE(!waiter->isWaiting(), "concurrent session message reads");
    }
    auto gate = kj::newPromiseAndFulfiller<void>();
    waitingRead = kj::mv(gate.fulfiller);
    // One completed write admits this read even if more replies arrived meanwhile.
    // In particular a continuous producer cannot keep an incoming Finish behind it.
    return gate.promise.then([this, fds, options, scratch]() mutable {
      KJ_IF_SOME(error, failed) {
        return kj::Promise<kj::Maybe<capnp::MessageReaderAndFds>>(error.clone());
      }
      return inner.tryReadMessage(fds, options, scratch);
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

  kj::Maybe<int> getSendBufferSize() override {
    return inner.getSendBufferSize();
  }
  kj::Promise<void> end() override {
    return inner.end();
  }

 private:
  capnp::MessageStream& inner;
  kj::Function<bool()> queued;
  kj::Maybe<kj::Own<kj::PromiseFulfiller<void>>> waitingRead;
  kj::Maybe<kj::Exception> failed;
  bool writing = false;

  void failWrite(const kj::Exception& error) {
    writing = false;
    failed = error.clone();
    KJ_IF_SOME(waiter, waitingRead) {
      if (waiter->isWaiting()) waiter->reject(error.clone());
    }
    waitingRead = kj::none;
  }

  struct WriteLifetime {
    SessionReadBoundary& boundary;
    bool settled = false;
    explicit WriteLifetime(SessionReadBoundary& boundary): boundary(boundary) {}
    ~WriteLifetime() noexcept(false) {
      if (!settled) boundary.failWrite(KJ_EXCEPTION(DISCONNECTED, "session write canceled"));
    }
  };

  kj::Promise<void> track(kj::Promise<void> write) {
    KJ_REQUIRE(!writing, "concurrent session message writes");
    writing = true;
    auto lifetime = kj::heap<WriteLifetime>(*this);
    auto* state = lifetime.get();
    return write
        .then([this, state]() {
      state->settled = true;
      writing = false;
      KJ_IF_SOME(waiter, waitingRead) {
        if (waiter->isWaiting()) waiter->fulfill();
      }
      waitingRead = kj::none;
    }, [this, state](kj::Exception&& error) {
      state->settled = true;
      failWrite(error);
      kj::throwRecoverableException(kj::mv(error));
    }).attach(kj::mv(lifetime));
  }
};

}  // namespace workerd::threaded
