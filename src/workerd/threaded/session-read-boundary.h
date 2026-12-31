// Copyright (c) 2026 Cloudflare, Inc.
// Licensed under the Apache 2.0 license found in the LICENSE file or at:
//     https://opensource.org/licenses/Apache-2.0
#pragma once

#include <capnp/rpc.capnp.h>
#include <capnp/serialize-async.h>
#include <kj/debug.h>

namespace workerd::threaded {

// Read controls immediately; delay only Call/Bootstrap/Provide/Accept (which open questions)
// behind at most one queued or in-flight write. Preserve wire order and retain only one
// message, including its FD storage, when a caller cancels a held read.
// A call already buffered behind a queued reply is not read ahead of a handler dispatched
// before it. This is an ordering boundary, not preemption of synchronous handler execution.
// The peer must keep reading independently of writes (node CountedRpcStream does).
// This adapter must outlive its read/write promises, as in serveExecutionSocket().
class SessionReadBoundary final: public capnp::MessageStream {
 public:
  SessionReadBoundary(capnp::MessageStream& inner, kj::Function<bool()> queued)
      : inner(inner),
        queued(kj::mv(queued)) {}

  kj::Promise<kj::Maybe<capnp::MessageReaderAndFds>> tryReadMessage(kj::ArrayPtr<kj::OwnFd> fds,
      capnp::ReaderOptions options,
      kj::ArrayPtr<capnp::word> scratch) override {
    KJ_REQUIRE(!reading, "concurrent session message reads");
    reading = true;
    auto lifetime = kj::defer([this] { reading = false; });
    KJ_IF_SOME(error, failed) {
      return kj::Promise<kj::Maybe<capnp::MessageReaderAndFds>>(error.clone())
          .attach(kj::mv(lifetime));
    }
    // The retained message cannot borrow the canceled caller's scratch or FD storage.
    kj::Promise<void> input = kj::READY_NOW;
    if (held == kj::none) {
      heldFds = kj::heapArray<kj::OwnFd>(fds.size());
      input = inner.tryReadMessage(heldFds, options, nullptr)
                  .then([this](kj::Maybe<capnp::MessageReaderAndFds>&& message) {
        held = kj::mv(message);
        heldReady = false;
      });
    }
    return input
        .then([this, fds]() mutable -> kj::Promise<kj::Maybe<capnp::MessageReaderAndFds>> {
      KJ_IF_SOME(message, held) {
        auto root = message.reader->getRoot<capnp::rpc::Message>();
        const bool work =
            root.isCall() || root.isBootstrap() || root.isProvide() || root.isAccept();
        if (work && !heldReady && (writing || queued())) {
          auto gate = kj::newPromiseAndFulfiller<void>();
          waitingRead = kj::mv(gate.fulfiller);
          return gate.promise.then([this, fds]() mutable { return deliver(fds); });
        }
      }
      return deliver(fds);
    }).attach(kj::mv(lifetime));
  }

  kj::Promise<void> writeMessage(kj::ArrayPtr<const int> fds,
      kj::ArrayPtr<const kj::ArrayPtr<const capnp::word>> segments) override {
    return track([&] { return inner.writeMessage(fds, segments); });
  }

  kj::Promise<void> writeMessages(
      kj::ArrayPtr<kj::ArrayPtr<const kj::ArrayPtr<const capnp::word>>> messages) override {
    return track([&] { return inner.writeMessages(messages); });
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
  bool reading = false;
  bool heldReady = false;
  kj::Maybe<capnp::MessageReaderAndFds> held;
  kj::Array<kj::OwnFd> heldFds;

  kj::Maybe<capnp::MessageReaderAndFds> deliver(kj::ArrayPtr<kj::OwnFd> fds) {
    KJ_IF_SOME(error, failed) {
      kj::throwRecoverableException(error.clone());
    }
    KJ_IF_SOME(message, held) {
      KJ_REQUIRE(
          fds.size() >= message.fds.size(), "retained message requires original FD capacity");
      const auto count = message.fds.size();
      for (size_t i = 0; i < count; ++i) fds[i] = kj::mv(message.fds[i]);
      capnp::MessageReaderAndFds result{kj::mv(message.reader), fds.first(count)};
      held = kj::none;
      heldFds = nullptr;
      return kj::mv(result);
    }
    return kj::none;
  }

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

  template <typename Start>
  kj::Promise<void> track(Start&& start) {
    KJ_REQUIRE(!writing, "concurrent session message writes");
    writing = true;
    auto lifetime = kj::heap<WriteLifetime>(*this);
    auto* state = lifetime.get();
    // Publish the write boundary before calling the stream. A synchronous error must
    // fail held and subsequent reads just like a rejected asynchronous write.
    return kj::evalNow(kj::fwd<Start>(start))
        .then([this, state]() {
      state->settled = true;
      writing = false;
      heldReady = true;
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
