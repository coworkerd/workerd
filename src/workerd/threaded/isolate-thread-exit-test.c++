// Copyright (c) 2026 Cloudflare, Inc.
// Licensed under the Apache 2.0 license found in the LICENSE file or at:
//     https://opensource.org/licenses/Apache-2.0

#include "isolate-thread-metadata-for-test.h"

#include <workerd/jsg/isolate-thread-exit.h>
#include <workerd/jsg/jsg-test.h>

#include <kj/thread.h>

#include <latch>

namespace workerd::jsg::test {
namespace {

using threaded::test::findThreadData;

V8System v8System;

struct ThreadExitContext: public Object, public ContextGlobal {
  JSG_RESOURCE_TYPE(ThreadExitContext) {}
};
JSG_DECLARE_ISOLATE_TYPE(ThreadExitIsolate, ThreadExitContext);

v8::Isolate* enter(ThreadExitIsolate& isolate) {
  return isolate.runInLockScope([](ThreadExitIsolate::Lock& lock) { return lock.v8Isolate; });
}

KJ_TEST("retiring thread discards only its own metadata in every live isolate it entered") {
  ThreadExitIsolate first(v8System, kj::heap<IsolateObserver>());
  ThreadExitIsolate second(v8System, kj::heap<IsolateObserver>());
  auto* firstPtr = enter(first);
  auto* secondPtr = enter(second);
  KJ_REQUIRE(findThreadData(firstPtr) != nullptr);
  KJ_REQUIRE(findThreadData(secondPtr) != nullptr);

  {
    kj::Thread retiring([&] {
      {
        IsolateThreadExitScope scope;
        KJ_EXPECT(findThreadData(firstPtr) == nullptr);
        KJ_EXPECT(findThreadData(secondPtr) == nullptr);
        enter(first);
        enter(second);
        auto* firstEntry = findThreadData(firstPtr);
        KJ_EXPECT(firstEntry != nullptr);
        KJ_EXPECT(findThreadData(secondPtr) != nullptr);
        // A second call can reuse this thread and its original entry before retirement.
        enter(first);
        KJ_EXPECT(findThreadData(firstPtr) == firstEntry);
      }
      // Read on the retiring thread after the scope and before joining it. The lookup doesn't
      // enter either isolate or recreate an entry.
      KJ_EXPECT(findThreadData(firstPtr) == nullptr);
      KJ_EXPECT(findThreadData(secondPtr) == nullptr);
    });
  }

  KJ_EXPECT(findThreadData(firstPtr) != nullptr);
  KJ_EXPECT(findThreadData(secondPtr) != nullptr);
  enter(first);
  enter(second);
}

KJ_TEST("retiring thread covers isolate initialization and skips a disposed isolate") {
  kj::Own<ThreadExitIsolate> disposed =
      kj::heap<ThreadExitIsolate>(v8System, kj::heap<IsolateObserver>());
  std::latch entered(1);
  std::latch destroyed(1);

  kj::Thread retiring([&] {
    auto signalEntered = kj::defer([&] { entered.count_down(); });
    kj::Own<ThreadExitIsolate> initialized;
    v8::Isolate* initializedPtr;
    {
      IsolateThreadExitScope scope;
      // Creating an isolate registers it even without taking a JSG Lock on this thread.
      initialized = kj::heap<ThreadExitIsolate>(v8System, kj::heap<IsolateObserver>());
      initializedPtr = initialized->getIsolate();
      KJ_EXPECT(findThreadData(initializedPtr) != nullptr);
      enter(*disposed);
      signalEntered.run();
      destroyed.wait();
    }
    KJ_EXPECT(findThreadData(initializedPtr) == nullptr);
  });

  KJ_DEFER(destroyed.count_down());
  entered.wait();
  disposed = nullptr;
}

KJ_TEST("thread-exit cleanup rejects a current isolate") {
  ThreadExitIsolate isolate(v8System, kj::heap<IsolateObserver>());
  auto* ptr = isolate.getIsolate();
  v8::Locker locker(ptr);
  v8::Isolate::Scope entered(ptr);

  // The tracker has no entries, so even a missing guard cannot discard the current record here.
  KJ_EXPECT_THROW_MESSAGE("thread-exit cleanup requires the thread to leave its current isolate",
      [] { IsolateThreadExitScope scope; }());
}

KJ_TEST("thread-exit cleanup skips a Locker still held by this thread") {
  ThreadExitIsolate locked(v8System, kj::heap<IsolateObserver>());
  ThreadExitIsolate unlocked(v8System, kj::heap<IsolateObserver>());
  auto* lockedPtr = locked.getIsolate();
  auto* unlockedPtr = unlocked.getIsolate();

  kj::Thread retiring([&] {
    // Declare the Locker first so that it outlives the tracker, without leaving an isolate entered.
    kj::Maybe<v8::Locker> locker;
    {
      IsolateThreadExitScope scope;
      enter(locked);
      enter(unlocked);
      locker.emplace(lockedPtr);
      KJ_REQUIRE(v8::Isolate::TryGetCurrent() == nullptr);
      KJ_REQUIRE(findThreadData(lockedPtr) != nullptr);
      KJ_REQUIRE(findThreadData(unlockedPtr) != nullptr);
    }
    KJ_EXPECT(findThreadData(lockedPtr) != nullptr);
    KJ_EXPECT(findThreadData(unlockedPtr) == nullptr);
  });
}

}  // namespace
}  // namespace workerd::jsg::test
