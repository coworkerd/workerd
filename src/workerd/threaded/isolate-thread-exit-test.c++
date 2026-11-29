// Copyright (c) 2026 Cloudflare, Inc.
// Licensed under the Apache 2.0 license found in the LICENSE file or at:
//     https://opensource.org/licenses/Apache-2.0

#include <workerd/jsg/isolate-thread-exit.h>
#include <workerd/jsg/jsg-test.h>

#include <kj/thread.h>

#include <latch>

namespace workerd::jsg::test {
namespace {

// The pinned Linux V8 exports this private lookup. Use the symbol directly in the test so we
// can observe the real table without exposing V8 implementation headers to JSG. The V8 public
// API only provides the discard operation.
extern "C" const void* findThreadData(v8::Isolate*) asm(
    "_ZN2v88internal7Isolate30FindPerThreadDataForThisThreadEv");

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

}  // namespace
}  // namespace workerd::jsg::test
