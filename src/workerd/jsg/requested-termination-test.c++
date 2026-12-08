// Copyright (c) 2026 Cloudflare, Inc.
// Licensed under the Apache 2.0 license found in the LICENSE file or at:
//     https://opensource.org/licenses/Apache-2.0

// The catch sites of jsg that turn an exception raised in C++ into a value (a handler's argument,
// a rejected promise) while a termination is requested and has not taken effect yet: the
// termination comes first, so the handler does not run and the termination propagates. Without
// a request, the handler runs.

#include "jsg-test.h"

namespace workerd::jsg::test {
namespace {

V8System v8System;

// How the C++ code inside a catch site fails: with a JavaScript exception it throws, or with a
// KJ exception.
enum class Failure { JS, KJ };
constexpr Failure FAILURES[] = {Failure::JS, Failure::KJ};

// Fails as `failure` says, after requesting termination when `request` is set.
[[noreturn]] void fail(Lock& js, bool request, Failure failure) {
  if (request) js.v8Isolate->TerminateExecution();
  if (failure == Failure::JS) js.throwException(js.error("failed"));
  JSG_FAIL_REQUIRE(Error, "failed");
}

struct TerminationContext: public Object, public ContextGlobal {
  // A method whose promise the callback wrapper rejects with the failure.
  Promise<void> failAsync(Lock& js, bool request, bool kj) {
    fail(js, request, kj ? Failure::KJ : Failure::JS);
  }
  void requestTermination(Lock& js) {
    js.v8Isolate->TerminateExecution();
  }

  JSG_RESOURCE_TYPE(TerminationContext) {
    JSG_METHOD(failAsync);
    JSG_METHOD(requestTermination);
  }
};
JSG_DECLARE_ISOLATE_TYPE(TerminationIsolate, TerminationContext);

using TerminationEvaluator = Evaluator<TerminationContext,
    TerminationIsolate,
    decltype(nullptr),
    TerminationIsolate_TypeWrapper>;

// Runs `func`; returns whether it ended by termination. The termination is then cancelled.
template <typename Func>
bool endsByTermination(Lock& js, Func&& func) {
  // NOLINTNEXTLINE(custom-raw-v8-trycatch): test: reads whether `func` ended by termination.
  v8::TryCatch tryCatch(js.v8Isolate);
  try {
    func();
  } catch (JsExceptionThrown&) {}
  bool terminated = tryCatch.HasTerminated();
  js.v8Isolate->CancelTerminateExecution();
  tryCatch.Reset();
  return terminated;
}

struct Outcome {
  bool terminated;
  // What the script and its reactions added to `marks`.
  kj::String marks;
};

// Runs the script `code` with `marks` empty, cancels a termination, then runs the microtasks.
Outcome runScript(Lock& js, kj::StringPtr code) {
  auto script = check(v8::Script::Compile(
      js.v8Context(), v8Str(js.v8Isolate, kj::str("globalThis.marks = ''; ", code))));
  bool terminated = endsByTermination(js, [&] { check(script->Run(js.v8Context())); });
  js.runMicrotasks();
  auto marks = check(js.v8Context()->Global()->Get(js.v8Context(), v8Str(js.v8Isolate, "marks")));
  v8::String::Utf8Value text(js.v8Isolate, marks);
  return {terminated, kj::str(*text)};
}

KJ_TEST("Lock::tryCatch() hands no exception to its handler while a termination is requested") {
  TerminationEvaluator e(v8System);
  e.run([](Lock& js) {
    for (auto failure: FAILURES) {
      for (bool request: {false, true}) {
        KJ_CONTEXT(failure == Failure::JS, request);
        bool handled = false;
        bool terminated = endsByTermination(js, [&] {
          js.tryCatch([&] { fail(js, request, failure); }, [&](Value) { handled = true; });
        });
        KJ_EXPECT(handled == !request);
        KJ_EXPECT(terminated == request);
      }
    }
  });
}

KJ_TEST("JSG_TRY hands no exception to JSG_CATCH while a termination is requested") {
  TerminationEvaluator e(v8System);
  e.run([](Lock& js) {
    for (auto failure: FAILURES) {
      for (bool request: {false, true}) {
        KJ_CONTEXT(failure == Failure::JS, request);
        bool handled = false;
        bool terminated = endsByTermination(js, [&] {
          JSG_TRY(js) {
            fail(js, request, failure);
          }
          JSG_CATCH(exception) {
            handled = true;
          }
        });
        KJ_EXPECT(handled == !request);
        KJ_EXPECT(terminated == request);
      }
    }
  });
}

KJ_TEST("Lock::evalNow() returns no rejected promise while a termination is requested") {
  TerminationEvaluator e(v8System);
  e.run([](Lock& js) {
    for (auto failure: FAILURES) {
      for (bool request: {false, true}) {
        KJ_CONTEXT(failure == Failure::JS, request);
        bool rejected = false;
        bool terminated = endsByTermination(js, [&] {
          js.evalNow([&]() -> int { fail(js, request, failure); });
          rejected = true;
        });
        KJ_EXPECT(rejected == !request);
        KJ_EXPECT(terminated == request);
      }
    }
  });
}

KJ_TEST("a promise-returning method returns no rejected promise while a termination is requested") {
  TerminationEvaluator e(v8System);
  e.setCaptureThrowsAsRejections(true);
  e.run([](Lock& js) {
    for (bool kj: {false, true}) {
      for (bool request: {false, true}) {
        KJ_CONTEXT(kj, request);
        auto outcome = runScript(js,
            kj::str("var p = failAsync(", request, ", ", kj,
                "); marks += 'a';"
                " p.then(() => { marks += 'y'; }, () => { marks += 'r'; });"));
        KJ_EXPECT(outcome.terminated == request);
        KJ_EXPECT(outcome.marks == (request ? ""_kj : "ar"_kj), outcome.marks);
      }
    }
  });
  e.setCaptureThrowsAsRejections(false);
}

KJ_TEST("a dynamic import of node:process is not rejected while a termination is requested") {
  TerminationEvaluator e(v8System);
  e.run([](Lock& js) {
    for (bool request: {false, true}) {
      KJ_CONTEXT(request);
      // The internal module is not registered: resolving it fails in C++.
      auto code = kj::str(request ? "requestTermination();" : "",
          " var p = import('node:process'); marks += 'a';"
          " p.then(() => { marks += 'y'; }, () => { marks += 'r'; });");
      Outcome outcome{};
      if (request) {
        outcome = runScript(js, code);
      } else {
        // The failure becomes the rejection, which logs it.
        KJ_EXPECT_LOG(ERROR, "No such module");
        outcome = runScript(js, code);
      }
      KJ_EXPECT(outcome.terminated == request);
      KJ_EXPECT(outcome.marks == (request ? ""_kj : "ar"_kj), outcome.marks);
    }
  });
}

KJ_TEST("a dynamic import is not rejected while a termination is requested") {
  TerminationEvaluator e(v8System);
  e.run([](Lock& js) {
    CompilationObserver observer;
    auto modules = ModuleRegistryImpl<TerminationIsolate_TypeWrapper>::from(js);
    auto path = kj::Path::parse("other");
    modules->add(
        path, ModuleRegistry::ModuleInfo(js, "other", "export default 1;"_kj.asArray(), observer));
    bool request = false;
    Failure failure = Failure::JS;
    modules->setDynamicImportCallback(
        [&](Lock& js, kj::Function<Value()>) -> Promise<Value> { fail(js, request, failure); });
    for (auto f: FAILURES) {
      for (bool r: {false, true}) {
        KJ_CONTEXT(f == Failure::JS, r);
        failure = f;
        request = r;
        auto outcome = runScript(js,
            "var p = import('other'); marks += 'a';"
            " p.then(() => { marks += 'y'; }, () => { marks += 'r'; });");
        KJ_EXPECT(outcome.terminated == request);
        KJ_EXPECT(outcome.marks == (request ? ""_kj : "ar"_kj), outcome.marks);
      }
    }
  });
}

}  // namespace
}  // namespace workerd::jsg::test
