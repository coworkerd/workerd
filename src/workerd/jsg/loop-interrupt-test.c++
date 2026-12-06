// Copyright (c) 2026 Cloudflare, Inc.
// Licensed under the Apache 2.0 license found in the LICENSE file or at:
//     https://opensource.org/licenses/Apache-2.0

#include "jsg-test.h"

#include <atomic>
#include <chrono>
#include <thread>

namespace workerd::jsg::test {
namespace {

// Optimized code handles interrupts, TerminateExecution among them, at loop stack checks. V8
// leaves out the stack checks of a loop with a small iteration count that contains neither a loop
// nor a call; every other loop must keep its own, or a memory or CPU limit cannot end it.
// --allow-natives-syntax lets the tests optimize the code before the long call. It applies to the
// whole process, so this test has its own binary.
V8System v8System({"--allow-natives-syntax"});

struct LoopContext: public Object, public ContextGlobal {
  JSG_RESOURCE_TYPE(LoopContext) {}
};
JSG_DECLARE_ISOLATE_TYPE(LoopIsolate, LoopContext);

// Each function writes its progress to `progress[0]`. When nothing ends it, each runs far past
// the point where the test requests the termination (seconds or more; `smallArrays` about a
// second), so that the call then returns instead of being terminated:
// - `allocating`: a loop with an unknown iteration count that allocates an array per iteration;
//   initializing the array's elements is a loop with a small iteration count and no stack check.
// - `smallNest`: three loops with a small constant iteration count inside each other, with a
//   cheap body: about 8e9 iterations with `lim` 2000.
// - `smallArrays`: a loop with a small constant iteration count around `new Array(n)`, whose
//   element initialization is a loop with an unknown iteration count and no stack check.
// - `smallCalls`: a loop with a small constant iteration count around a builtin that scans an
//   array of 4,194,304 elements (the builtin itself has no stack check): 701 scans with `lim` 700.
// - `smallInside`: a loop with a small iteration count and no call, inside a loop with an unknown
//   iteration count. This one keeps working when V8 removes the inner loop's check.
// `lim` ends each loop early, so that the functions can be optimized after short calls. The
// script's value is whether all functions run as optimized (Turbofan) code.
constexpr kj::StringPtr LOOPS = R"(
  const progress = new Int32Array(globalThis.progressBuffer);
  const ring = [];
  function allocating(n) {
    for (let i = 0; i < n; i++) {
      ring[i & 15] = new Array(4096);
      progress[0] = i;
    }
    return n;
  }
  function smallNest(lim) {
    let sum = 0;
    for (let i = 0; i < 4999; i++) {
      if (i > lim) break;
      for (let j = 0; j < 4999; j++) {
        if (j > lim) break;
        for (let k = 0; k < 4999; k++) {
          if (k > lim) break;
          sum = (sum + k) | 0;
        }
        progress[0] = i * 5000 + j;
      }
    }
    return sum;
  }
  function smallArrays(n, lim) {
    for (let i = 0; i < 4999; i++) {
      if (i > lim) break;
      ring[i & 15] = new Array(n);
      progress[0] = i;
    }
    return n;
  }
  const scanned = new Array(1 << 22).fill(0);
  function smallCalls(lim) {
    let found = 0;
    for (let i = 0; i < 4999; i++) {
      if (i > lim) break;
      found += scanned.indexOf(1);
      progress[0] = i;
    }
    return found;
  }
  function smallInside(n) {
    let sum = 0;
    for (let i = 0; i < n; i++) {
      for (let k = 0; k < 100; k++) {
        sum = (sum + k) | 0;
      }
      progress[0] = i;
    }
    return sum;
  }
  let optimized = true;
  for (const f of [allocating, smallNest, smallArrays, smallCalls, smallInside]) {
    %PrepareFunctionForOptimization(f);
    f(10, 10);
    f(10, 10);
    %OptimizeFunctionOnNextCall(f);
    f(10, 10);
    optimized = optimized && %ActiveTierIsTurbofan(f);
  }

  optimized;
)"_kj;

enum class Request {
  // From a GC epilogue, as the memory limit does.
  AT_COLLECTION,
  // From another thread while the loop runs, as the CPU limit does.
  FROM_THREAD,
};

// Runs `call` after LOOPS and requests termination while it runs (from another thread: once
// `progress[0]` passed `threshold`). Without a stack check in the running loop the call goes on
// to its end.
void expectTerminated(kj::StringPtr call, Request request, int32_t threshold = 100000) {
  Evaluator<LoopContext, LoopIsolate> e(v8System);
  e.getIsolate().runInLockScope([&](LoopIsolate::Lock& lock) {
    JSG_WITHIN_CONTEXT_SCOPE(lock,
        lock.template newContext<LoopContext>().getHandle(lock.v8Isolate), [&](jsg::Lock& js) {
      auto* isolate = js.v8Isolate;
      auto context = js.v8Context();
      auto buffer = v8::SharedArrayBuffer::New(isolate, sizeof(int32_t));
      auto* progress = static_cast<int32_t*>(buffer->GetBackingStore()->Data());
      KJ_ASSERT(
          check(context->Global()->Set(context, v8StrIntern(isolate, "progressBuffer"_kj), buffer)));
      auto run = [&](kj::StringPtr code) {
        auto script = check(v8::Script::Compile(context, jsg::v8Str(isolate, code)));
        return script->Run(context);
      };
      KJ_ASSERT(check(run(LOOPS))->BooleanValue(isolate), "the loops were not optimized");

      struct Collections {
        v8::Isolate* isolate;
        uint32_t seen = 0;
        uint32_t afterRequest = 0;
        bool requested = false;
      } collections{isolate};
      auto onCollection = +[](v8::Isolate*, v8::GCType, v8::GCCallbackFlags, void* data) {
        auto& state = *static_cast<Collections*>(data);
        if (state.requested) {
          ++state.afterRequest;
        } else if (++state.seen == 3) {
          state.requested = true;
          state.isolate->TerminateExecution();
        }
      };
      std::atomic<bool> done{false};
      std::thread watchdog;
      if (request == Request::AT_COLLECTION) {
        isolate->AddGCEpilogueCallback(onCollection, &collections);
      } else {
        watchdog = std::thread([&] {
          // Terminate once the optimized loop has run a while, or give up after 30 seconds.
          auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(30);
          while (!done.load() && std::chrono::steady_clock::now() < deadline) {
            if (std::atomic_ref<int32_t>(*progress).load(std::memory_order_relaxed) > threshold) {
              isolate->TerminateExecution();
              return;
            }
            std::this_thread::sleep_for(std::chrono::milliseconds(1));
          }
        });
      }
      // NOLINTNEXTLINE(custom-raw-v8-trycatch): test: observes the termination itself.
      v8::TryCatch caught(isolate);
      auto result = run(call);
      bool terminated = result.IsEmpty() && caught.HasTerminated();
      done.store(true);
      if (watchdog.joinable()) watchdog.join();
      if (request == Request::AT_COLLECTION) {
        isolate->RemoveGCEpilogueCallback(onCollection, &collections);
      }
      int32_t reached = std::atomic_ref<int32_t>(*progress).load();
      isolate->CancelTerminateExecution();
      KJ_EXPECT(terminated, call, reached);
      if (request == Request::AT_COLLECTION) {
        KJ_EXPECT(collections.requested);
        // The loop ends at its next iteration, before it fills the young generation again.
        KJ_EXPECT(collections.afterRequest <= 1, collections.afterRequest);
      }
    });
  });
}

KJ_TEST("a termination at a collection ends an optimized loop that allocates arrays") {
  expectTerminated("allocating(4000000)"_kj, Request::AT_COLLECTION);
}

KJ_TEST("a termination from another thread ends an optimized loop that allocates arrays") {
  expectTerminated("allocating(4000000)"_kj, Request::FROM_THREAD);
}

KJ_TEST("a termination from another thread ends an optimized nest of short loops") {
  expectTerminated("smallNest(2000)"_kj, Request::FROM_THREAD);
}

KJ_TEST("a termination from another thread ends an optimized short loop that allocates arrays") {
  expectTerminated("smallArrays(16000, 5000)"_kj, Request::FROM_THREAD, 100);
}

KJ_TEST("a termination from another thread ends an optimized short loop of long builtin calls") {
  expectTerminated("smallCalls(700)"_kj, Request::FROM_THREAD, 100);
}

KJ_TEST("a termination from another thread ends an optimized loop around a short loop") {
  expectTerminated("smallInside(1000000000)"_kj, Request::FROM_THREAD);
}

}  // namespace
}  // namespace workerd::jsg::test
