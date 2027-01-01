// Copyright (c) 2026 Cloudflare, Inc.
// Licensed under the Apache 2.0 license found in the LICENSE file or at:
//     https://opensource.org/licenses/Apache-2.0
//
// Tests of IoContext::awaitJs() with a continuation function.

#include <workerd/io/io-context.h>
#include <workerd/jsg/jsg.h>
#include <workerd/tests/test-fixture.h>

#include <kj/test.h>

namespace workerd {
namespace {

// Records its destruction so a test can tell who owned it and when it went away.
struct Tracked {
  explicit Tracked(bool& destroyed): destroyed(destroyed) {}
  ~Tracked() noexcept(false) {
    destroyed = true;
  }
  bool& destroyed;
};

KJ_TEST("awaitJs() with a continuation resolves to the continuation's result") {
  TestFixture fixture;
  auto result = fixture.runInIoContext([&](const TestFixture::Environment& env) {
    auto promise = env.js.resolvedPromise(kj::str("input"));
    return env.context.awaitJs(env.js, kj::mv(promise),
        [](jsg::Lock&, kj::String&& value) { return kj::str(value, "-transformed"); });
  });
  KJ_EXPECT(result == "input-transformed");
}

KJ_TEST("awaitJs() with a continuation supports void JS promises") {
  TestFixture fixture;
  auto result = fixture.runInIoContext([&](const TestFixture::Environment& env) {
    return env.context.awaitJs(env.js, env.js.resolvedPromise(), [](jsg::Lock&) { return 42; });
  });
  KJ_EXPECT(result == 42);
}

KJ_TEST("awaitJs() with a continuation supports void results") {
  TestFixture fixture;
  bool ran = false;
  fixture.runInIoContext([&](const TestFixture::Environment& env) {
    return env.context.awaitJs(
        env.js, env.js.resolvedPromise(kj::str("input")), [&ran](jsg::Lock&, kj::String&& value) {
      KJ_EXPECT(value == "input");
      ran = true;
    });
  });
  KJ_EXPECT(ran);
}

KJ_TEST("awaitJs() with a continuation chains a returned KJ promise") {
  TestFixture fixture;
  auto result = fixture.runInIoContext([&](const TestFixture::Environment& env) {
    return env.context.awaitJs(
        env.js, env.js.resolvedPromise(), [](jsg::Lock&) -> kj::Promise<int> { return 7; });
  });
  KJ_EXPECT(result == 7);
}

KJ_TEST("awaitJs() rejects with a tunneled exception when the continuation throws") {
  TestFixture fixture;
  auto exception = kj::runCatchingExceptions([&]() {
    fixture.runInIoContext([&](const TestFixture::Environment& env) {
      return env.context.awaitJs(env.js, env.js.resolvedPromise(),
          [](jsg::Lock&) -> int { JSG_FAIL_REQUIRE(TypeError, "boom"); });
    });
  });
  auto& e = KJ_ASSERT_NONNULL(exception);
  KJ_EXPECT(e.getDescription().contains("boom"), e.getDescription());
  KJ_EXPECT(jsg::isTunneledException(e.getDescription()), e.getDescription());
}

KJ_TEST("awaitJs() rejects when the JS promise rejects without running the continuation") {
  TestFixture fixture;
  bool ran = false;
  auto exception = kj::runCatchingExceptions([&]() {
    fixture.runInIoContext([&](const TestFixture::Environment& env) {
      auto promise = env.js.rejectedPromise<void>(env.js.typeError("rejected"));
      return env.context.awaitJs(env.js, kj::mv(promise), [&ran](jsg::Lock&) -> int {
        ran = true;
        return 0;
      });
    });
  });
  auto& e = KJ_ASSERT_NONNULL(exception);
  KJ_EXPECT(e.getDescription().contains("rejected"), e.getDescription());
  KJ_EXPECT(!ran);
}

KJ_TEST("awaitJs() hands the continuation's result to KJ in the same microtask") {
  // The continuation's result must be owned by the returned KJ promise as soon as the
  // continuation returns. A microtask queued right behind the continuation drops the KJ promise,
  // which must destroy the result. If the transfer to KJ took another microtask, that microtask
  // would be queued behind this one, and the result would still be parked in the IoContext.
  TestFixture fixture;
  auto request = fixture.newIncomingRequest();
  auto& context = request->getContext();

  kj::Pin<bool> destroyed;  // Value-initialized to false.
  kj::Pin<bool> ran;        // Value-initialized to false.
  bool destroyedWhenDropped = false;
  kj::Maybe<kj::Promise<kj::Own<Tracked>>> kjPromise;
  context
      .run([&](Worker::Lock& lock, IoContext& context) {
    auto& js = jsg::Lock::from(lock.getIsolate());
    // The JS promise is already resolved, so the continuation is queued immediately, ahead of
    // the microtask below.
    kjPromise = context.awaitJs(js, js.resolvedPromise(),
        [weakRan = ran.addWeak(), weakDestroyed = destroyed.addWeak()](jsg::Lock&) {
      KJ_REQUIRE_NONNULL(weakRan.tryGet(), "test ended before the continuation ran") = true;
      return kj::heap<Tracked>(
          KJ_REQUIRE_NONNULL(weakDestroyed.tryGet(), "test ended before the continuation ran"));
    });
    js.resolvedPromise().then(js, [&](jsg::Lock&) {
      KJ_ASSERT(*ran);
      KJ_ASSERT(!*destroyed);
      kjPromise = kj::none;
      destroyedWhenDropped = *destroyed;
    });
  }).wait(fixture.getWaitScope());

  KJ_EXPECT(destroyedWhenDropped);
  KJ_EXPECT(kjPromise == kj::none);

  fixture.drainAndDestroy(kj::mv(request));
}

KJ_TEST("awaitJs() doesn't run the continuation once the KJ promise is destroyed") {
  // The continuation may refer to state owned by the caller, which is gone once the caller is
  // canceled. The JS promise isn't canceled along with it, so it can still resolve later.
  TestFixture fixture;
  auto request = fixture.newIncomingRequest();
  auto& context = request->getContext();

  bool ran = false;
  kj::Maybe<kj::Promise<void>> kjPromise;
  kj::Maybe<jsg::Promise<void>::Resolver> resolver;
  context
      .run([&](Worker::Lock& lock, IoContext& context) {
    auto& js = jsg::Lock::from(lock.getIsolate());
    auto paf = js.newPromiseAndResolver<void>();
    resolver = kj::mv(paf.resolver);
    kjPromise = context.awaitJs(js, kj::mv(paf.promise), [&ran](jsg::Lock&) { ran = true; });
  }).wait(fixture.getWaitScope());

  kjPromise = kj::none;

  context
      .run([&](Worker::Lock& lock, IoContext& context) {
    auto& js = jsg::Lock::from(lock.getIsolate());
    KJ_ASSERT_NONNULL(resolver).resolve(js);
    resolver = kj::none;
  }).wait(fixture.getWaitScope());

  KJ_EXPECT(!ran);

  fixture.drainAndDestroy(kj::mv(request));
}

// Use an AsyncContextFrame as the JSG resource in place of Response, so we can also verify
// that the microtask runs in the same async context as a promise reaction would.
using Frame = jsg::AsyncContextFrame;
using FrameRef = jsg::Ref<Frame>;

KJ_TEST("a fulfilled fetch result preserves microtask order, context and immediate KJ ownership") {
  TestFixture fixture;
  int order = 0;
  bool destroyed = false;
  kj::Maybe<kj::Promise<kj::Own<Tracked>>> sending;
  fixture.runInIoContext([&](const TestFixture::Environment& env) {
    auto& js = env.js;
    js.resolvedPromise().then(js, [&](jsg::Lock& js) {
      order = order * 10 + 1;
      js.resolvedPromise().then(js, [&](jsg::Lock&) { order = order * 10 + 4; });
    });
    {
      Frame::StorageScope scope(js, kj::ArrayPtr<Frame::StorageEntry>());
      auto result = js.resolvedPromise(scope.frame.addRef());
      auto original = result.whenResolved(js).consumeHandle(js);
      sending = env.context.awaitFetchResponse(js, kj::mv(result),
          [&](jsg::Lock& js, FrameRef frame) -> kj::Promise<kj::Own<Tracked>> {
        order = order * 10 + 2;
        KJ_EXPECT(&KJ_ASSERT_NONNULL(Frame::current(js)) == frame.get());
        return kj::heap<Tracked>(destroyed);
      });
      KJ_EXPECT(!original->HasHandler());
    }
    js.resolvedPromise().then(js, [&](jsg::Lock&) {
      order = order * 10 + 3;
      KJ_EXPECT(!destroyed);
      sending = kj::none;
      KJ_EXPECT(destroyed);
    });
  });
  KJ_EXPECT(order == 1234);
}

KJ_TEST("a fulfilled fetch keeps GC-visitable send captures in a promise reaction") {
  TestFixture fixture;
  auto sameFrame = fixture.runInIoContext([](const TestFixture::Environment& env) {
    auto& js = env.js;
    auto frame = Frame::create(js, kj::ArrayPtr<Frame::StorageEntry>());
    auto response = js.resolvedPromise(frame.addRef());
    auto original = response.whenResolved(js).consumeHandle(js);
    auto sending = env.context.awaitFetchResponse(js, kj::mv(response),
        JSG_VISITABLE_LAMBDA((expected = kj::mv(frame)), (expected),
            (jsg::Lock&, FrameRef received) { return received.get() == expected.get(); }));
    KJ_EXPECT(original->HasHandler());
    return sending;
  });
  KJ_EXPECT(sameFrame);
}

KJ_TEST("a fetch canceled before its queued send never calls into the HTTP response") {
  TestFixture fixture;
  bool ran = false;
  kj::Maybe<kj::Promise<void>> sending;
  fixture.runInIoContext([&](const TestFixture::Environment& env) {
    auto& js = env.js;
    js.resolvedPromise().then(js, [&](jsg::Lock&) { sending = kj::none; });
    auto response = Frame::create(js, kj::ArrayPtr<Frame::StorageEntry>());
    sending = env.context.awaitFetchResponse(js, js.resolvedPromise(kj::mv(response)),
        [&](jsg::Lock&, FrameRef) { ran = true; });
  });
  KJ_EXPECT(sending == kj::none);
  KJ_EXPECT(!ran);
}

KJ_TEST("a fulfilled fetch result tunnels a throwing send back to KJ") {
  TestFixture fixture;
  auto exception = kj::runCatchingExceptions([&]() {
    fixture.runInIoContext([&](const TestFixture::Environment& env) {
      auto& js = env.js;
      auto response = Frame::create(js, kj::ArrayPtr<Frame::StorageEntry>());
      return env.context.awaitFetchResponse(js, js.resolvedPromise(kj::mv(response)),
          [](jsg::Lock&, FrameRef) { JSG_FAIL_REQUIRE(TypeError, "bad response"); });
    });
  });
  auto& e = KJ_ASSERT_NONNULL(exception);
  KJ_EXPECT(e.getDescription().contains("bad response"), e.getDescription());
  KJ_EXPECT(jsg::isTunneledException(e.getDescription()), e.getDescription());
}

KJ_TEST("a pending fetch result still uses promise reactions") {
  TestFixture fixture;
  auto value = fixture.runInIoContext([](const TestFixture::Environment& env) {
    auto& js = env.js;
    auto pair = js.newPromiseAndResolver<FrameRef>();
    auto original = pair.promise.whenResolved(js).consumeHandle(js);
    auto sending = env.context.awaitFetchResponse(
        js, kj::mv(pair.promise), [](jsg::Lock&, FrameRef) { return 42; });
    KJ_EXPECT(original->HasHandler());
    pair.resolver.resolve(js, Frame::create(js, kj::ArrayPtr<Frame::StorageEntry>()));
    return sending;
  });
  KJ_EXPECT(value == 42);
}

}  // namespace
}  // namespace workerd
