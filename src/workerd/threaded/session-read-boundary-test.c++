// Copyright (c) 2026 Cloudflare, Inc.
// Licensed under the Apache 2.0 license found in the LICENSE file or at:
//     https://opensource.org/licenses/Apache-2.0
#include "session-read-boundary.h"
#include <kj/test.h>

namespace workerd::threaded {
namespace {
class FakeStream final: public capnp::MessageStream {
public:
  unsigned reads = 0;
  unsigned writes = 0;
  kj::Maybe<kj::Own<kj::PromiseFulfiller<void>>> completion;
  kj::Promise<kj::Maybe<capnp::MessageReaderAndFds>> tryReadMessage(
      kj::ArrayPtr<kj::OwnFd>, capnp::ReaderOptions, kj::ArrayPtr<capnp::word>) override {
    ++reads;
    return kj::Maybe<capnp::MessageReaderAndFds>(kj::none);
  }
  kj::Promise<void> writeMessage(kj::ArrayPtr<const int>,
      kj::ArrayPtr<const kj::ArrayPtr<const capnp::word>>) override {
    ++writes;
    auto gate = kj::newPromiseAndFulfiller<void>();
    completion = kj::mv(gate.fulfiller);
    return kj::mv(gate.promise);
  }
  kj::Promise<void> writeMessages(
      kj::ArrayPtr<kj::ArrayPtr<const kj::ArrayPtr<const capnp::word>>>) override {
    return writeMessage(nullptr, nullptr);
  }
  kj::Maybe<int> getSendBufferSize() override { return 4096; }
  kj::Promise<void> end() override { return kj::READY_NOW; }
};

KJ_TEST("session read yields to an idle-queue write and waits for socket completion") {
  kj::EventLoop loop;
  kj::WaitScope wait(loop);
  FakeStream stream;
  bool queued = true;
  SessionReadBoundary boundary(stream, [&] { return queued; });
  auto read = boundary.tryReadMessage(nullptr, {}, nullptr);
  auto flush = kj::evalLast([&] {
    queued = false;
    return boundary.writeMessage(nullptr, nullptr);
  }).eagerlyEvaluate(nullptr);
  KJ_EXPECT(!read.poll(wait));
  KJ_EXPECT(stream.writes == 1 && stream.reads == 0);
  KJ_ASSERT_NONNULL(stream.completion)->fulfill();
  flush.wait(wait);
  KJ_EXPECT(read.wait(wait) == kj::none);
  KJ_EXPECT(stream.reads == 1);
  KJ_EXPECT(boundary.getSendBufferSize() == 4096);
}

KJ_TEST("session reader rechecks replies queued during an active write") {
  kj::EventLoop loop;
  kj::WaitScope wait(loop);
  FakeStream stream;
  bool queued = false;
  SessionReadBoundary boundary(stream, [&] { return queued; });
  auto first = boundary.writeMessage(nullptr, nullptr).eagerlyEvaluate(nullptr);
  auto read = boundary.tryReadMessage(nullptr, {}, nullptr);
  KJ_EXPECT(!read.poll(wait) && stream.reads == 0);
  queued = true;
  KJ_ASSERT_NONNULL(stream.completion)->fulfill();
  first.wait(wait);
  KJ_EXPECT(!read.poll(wait) && stream.reads == 0);
  auto second = kj::evalLast([&] {
    queued = false;
    return boundary.writeMessages(nullptr);
  }).eagerlyEvaluate(nullptr);
  KJ_EXPECT(!read.poll(wait) && stream.writes == 2 && stream.reads == 0);
  KJ_ASSERT_NONNULL(stream.completion)->fulfill();
  second.wait(wait);
  KJ_EXPECT(read.wait(wait) == kj::none && stream.reads == 1);
}

KJ_TEST("session write failure rejects blocked and future reads") {
  kj::EventLoop loop;
  kj::WaitScope wait(loop);
  FakeStream stream;
  SessionReadBoundary boundary(stream, [] { return false; });
  auto write = boundary.writeMessage(nullptr, nullptr).eagerlyEvaluate(nullptr);
  auto read = boundary.tryReadMessage(nullptr, {}, nullptr);
  KJ_EXPECT(!read.poll(wait));
  KJ_ASSERT_NONNULL(stream.completion)->reject(KJ_EXCEPTION(DISCONNECTED, "broken socket"));
  KJ_EXPECT_THROW_MESSAGE("broken socket", write.wait(wait));
  KJ_EXPECT_THROW_MESSAGE("broken socket", read.wait(wait));
  KJ_EXPECT_THROW_MESSAGE("broken socket", boundary.tryReadMessage(nullptr, {}, nullptr).wait(wait));
  KJ_EXPECT(stream.reads == 0);
}

KJ_TEST("canceling a blocked session read does not consume the next message") {
  kj::EventLoop loop;
  kj::WaitScope wait(loop);
  FakeStream stream;
  bool queued = true;
  SessionReadBoundary boundary(stream, [&] { return queued; });
  {
    auto canceled = boundary.tryReadMessage(nullptr, {}, nullptr);
    KJ_EXPECT(!canceled.poll(wait));
  }
  auto read = boundary.tryReadMessage(nullptr, {}, nullptr);
  queued = false;
  auto write = boundary.writeMessage(nullptr, nullptr).eagerlyEvaluate(nullptr);
  KJ_ASSERT_NONNULL(stream.completion)->fulfill();
  write.wait(wait);
  KJ_EXPECT(read.wait(wait) == kj::none && stream.reads == 1);
}
}  // namespace
}  // namespace workerd::threaded
