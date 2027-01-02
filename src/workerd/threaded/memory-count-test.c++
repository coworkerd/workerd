// The tenant memory count with allocations on the order of 100 MiB per case, in a target of its
// own. Like threaded-server-test.c++, it tests the production implementation through a textual
// include; the executable's main is renamed, and KJ supplies this target's test main.
#define COWORKERD_ORDINARY_TEST_BUILD
#define main coworkerdThreadedExecutableMain
#include "threaded-server.c++"
#undef main

#include <kj/test.h>

namespace workerd {
namespace {

struct TestPlatform {
  kj::Own<v8::Platform> base = jsg::defaultPlatform(2);
  server::WorkerdPlatform platform{*base};
  jsg::V8System system{platform, {}, base.get()};
};
void initializeV8() {
  static auto* platform = new TestPlatform;
  (void)platform;
}

// Dead ArrayBuffers of 124 MiB in the old generation: V8 moved them there before they were dropped.
constexpr kj::StringPtr DEAD_BUFFERS = "globalThis.buffers = [];"
    " for (let i = 0; i < 124; i++) buffers.push(new ArrayBuffer(1024 * 1024));"
    " collectForTest(); collectForTest(); buffers = null;"_kj;

// Dropped arrays of 120 MiB in the old generation: V8 moved them there before they were dropped,
// and only a full collection frees them.
constexpr kj::StringPtr OLD_GARBAGE = "globalThis.old = [];"
    " const oldTemplate = new Array(4096).fill(7);"
    " for (let i = 0; i < 7680; i++) old.push(oldTemplate.slice());"
    " collectForTest(); collectForTest(); old = null;"_kj;

// How far a call that allocates heap without returning to the host can get past the limit: what
// it allocated since the collection before the one that finds the limit passed, at most V8's
// young generation (a semi-space of 32 MiB and a new large object space of the same size).
// threaded-server-test.c++ checks that V8 sizes the young generation so.
constexpr uint64_t YOUNG_GENERATION_BYTES = 64ull << 20;

struct CallEnd {
  bool completed = false;
  bool terminated = false;
  LimitCause memory = LimitCause::NONE;
  // The heap in use and the budget's own memory when the call ended, before the host boundary.
  uint64_t count = 0;
  // The highest count an observation read.
  uint64_t peak = 0;
  // Allocations the budget refused, and V8's young and full collections, during the call.
  uint64_t refusals = 0;
  unsigned young = 0;
  unsigned full = 0;
  // Settles that ran during the call, before its host boundary.
  uint64_t settles = 0;
  // Young collections after the first settle of the call.
  unsigned youngAfterSettle = 0;
  // Read by countCollection() when set: the budget, and its settles when the call began.
  const MemoryBudget* budget = nullptr;
  uint64_t settlesAtStart = 0;
};

void defineCollectForTest(v8::Isolate* isolate, v8::Local<v8::Context> context) {
  auto gc = v8::Function::New(context, [](const v8::FunctionCallbackInfo<v8::Value>& args) {
    args.GetIsolate()->LowMemoryNotification();
  }).ToLocalChecked();
  KJ_ASSERT(context->Global()
                ->Set(context, v8::String::NewFromUtf8Literal(isolate, "collectForTest"), gc)
                .FromJust());
}

v8::Local<v8::Script> compileForTest(
    v8::Isolate* isolate, v8::Local<v8::Context> context, kj::StringPtr text) {
  auto source =
      v8::String::NewFromUtf8(isolate, text.begin(), v8::NewStringType::kNormal, text.size())
          .ToLocalChecked();
  return v8::Script::Compile(context, source).ToLocalChecked();
}

void countCollection(v8::Isolate*, v8::GCType type, v8::GCCallbackFlags, void* data) {
  auto& end = *static_cast<CallEnd*>(data);
  if (type & (v8::kGCTypeScavenge | v8::kGCTypeMinorMarkSweep)) {
    ++end.young;
    if (end.budget != nullptr && end.budget->settles > end.settlesAtStart) {
      ++end.youngAfterSettle;
    }
  }
  if (type & v8::kGCTypeMarkSweepCompact) ++end.full;
}

void printCallEnd(kj::StringPtr label, uint32_t limitMiB, const CallEnd& end) {
  fprintf(stdout,
      "MEMORY_COUNT %s limitMiB=%u completed=%d terminated=%d memory=%u count=%llu peak=%llu"
      " refusals=%llu young=%u full=%u settles=%llu youngAfterSettle=%u\n",
      label.cStr(), limitMiB, end.completed, end.terminated, unsigned(end.memory),
      static_cast<unsigned long long>(end.count), static_cast<unsigned long long>(end.peak),
      static_cast<unsigned long long>(end.refusals), end.young, end.full,
      static_cast<unsigned long long>(end.settles), end.youngAfterSettle);
  fflush(stdout);
}

// Runs `setup` as a script outside any call, then `code` as one call under a tenant limit of
// `limitMiB`, as the server runs one: inside a CpuExecution, whose finish() is the host boundary.
// `collectForTest()` collects all garbage. `reclaimMode` is the process budget's: with NONE, a call
// that outgrows the process budget ends there instead of waiting for a maintenance pass, which the
// test does not run.
CallEnd runCall(kj::StringPtr label,
    uint32_t limitMiB,
    kj::StringPtr setup,
    kj::StringPtr code,
    ResourceBudget::ReclaimMode reclaimMode = ResourceBudget::ReclaimMode::BACKGROUND) {
  initializeV8();
  auto budget = std::make_shared<ResourceBudget>(1ull << 30, 4, 1, reclaimMode);
  auto reservation = std::make_shared<ResourceReservation>(budget, limitMiB);
  KJ_ASSERT(reservation->registerPreparation());
  auto limitsOwner = kj::refcounted<IsolateLimits>(10000, limitMiB,
      kj::str("\"workerId\":\"a/memory-count\","), reservation,
      KJ_ASSERT_NONNULL(server::tryNewIsolateGroup()));
  auto& limits = *limitsOwner;
  auto* isolate = v8::Isolate::New(limits.group, limits.getCreateParams());
  KJ_DEFER(isolate->Dispose());
  {
    v8::Locker locker(isolate);
    v8::Isolate::Scope entered(isolate);
    limits.customizeIsolate(isolate);
  }
  v8::Locker locker(isolate);
  v8::Isolate::Scope entered(isolate);
  v8::HandleScope handles(isolate);
  auto context = v8::Context::New(isolate);
  v8::Context::Scope inContext(context);
  defineCollectForTest(isolate, context);
  if (setup.size() > 0) KJ_ASSERT(!compileForTest(isolate, context, setup)->Run(context).IsEmpty());
  KJ_ASSERT(limits.memoryState->load() == LimitCause::NONE);
  auto script = compileForTest(isolate, context, code);
  CallEnd end;
  end.budget = limits.memory.get();
  end.settlesAtStart = limits.memory->settles;
  isolate->AddGCEpilogueCallback(countCollection, &end);
  const auto refusals = limits.memory->allocationRefusals;
  const auto settles = limits.memory->settles;
  std::atomic<LimitCause> cause{LimitCause::NONE};
  CpuExecution execution(
      isolate, cause, limits.memoryState, limits.memory, 0, 10000, limitMiB, limits.identity);
  {
    v8::TryCatch caught(isolate);
    end.completed = !script->Run(context).IsEmpty();
    end.terminated = caught.HasTerminated();
  }
  v8::HeapStatistics stats;
  isolate->GetHeapStatistics(&stats);
  end.count = stats.used_heap_size() + limits.memory->external.load();
  end.refusals = limits.memory->allocationRefusals - refusals;
  end.settles = limits.memory->settles - settles;
  isolate->RemoveGCEpilogueCallback(countCollection, &end);
  execution.finish();
  end.memory = limits.memoryState->load();
  end.peak = limits.memory->peakUsedBytes.load();
  printCallEnd(label, limitMiB, end);
  return end;
}

KJ_TEST("a held 100 MiB buffer and a loop that retains heap end near a 128 MiB limit") {
  // The epilogue counts the buffer with the heap: the call ends within the growth bound.
  auto end = runCall("held-buffer", 128, "globalThis.big = new ArrayBuffer(100 * 1024 * 1024);",
      "globalThis.kept = []; while (true) kept.push(new Array(4096).fill(7));");
  KJ_EXPECT(end.terminated && !end.completed);
  KJ_EXPECT(end.memory == LimitCause::MEMORY, unsigned(end.memory));
  KJ_EXPECT(end.count <= (128ull << 20) + YOUNG_GENERATION_BYTES, end.count);
}

KJ_TEST("shared, growable and WebAssembly memory together are refused at a 192 MiB limit") {
  // A SharedArrayBuffer of 64 MiB from the budget's allocator, then a growable one of 64 MiB and a
  // WebAssembly memory of 100 MiB, whose pages come from its page allocator: each is under the
  // limit, and the commit of the memory's pages, which would pass it, is refused. The count never
  // passes the limit, and the call ends by termination as MEMORY.
  auto end = runCall("parts", 192, "",
      "globalThis.shared = new SharedArrayBuffer(64 * 1024 * 1024);"
      "globalThis.growable = new SharedArrayBuffer(64 * 1024 * 1024,"
      " {maxByteLength: 64 * 1024 * 1024});"
      "globalThis.memory = new WebAssembly.Memory({initial: 1600, maximum: 1600});");
  KJ_EXPECT(end.memory == LimitCause::MEMORY, unsigned(end.memory));
  KJ_EXPECT(end.refusals > 0, end.refusals);
  KJ_EXPECT(!end.completed && end.terminated, end.completed, end.terminated);
  KJ_EXPECT(end.peak <= (192ull << 20), end.peak);
}

KJ_TEST("dead buffers that bring the count to the limit do not end a call whose live bytes fit") {
  // Dead ArrayBuffers keep their stores, and their place in the count, until a full collection
  // sweeps them; a young collection does not. The setup drops 124 MiB of buffers after V8 has
  // moved them to the old generation; the call retains 8 MiB of young heap (copies, which V8 does
  // not allocate in the old generation directly). The young collection that finds the count at
  // the limit asks for a settle and does not decide; the settle releases the buffers, and the call
  // finishes (issue 317).
  auto end = runCall("dead-buffers", 128, DEAD_BUFFERS,
      "const template = new Array(4096).fill(7); globalThis.young = [];"
      " for (let i = 0; i < 512; i++) young.push(template.slice());");
  KJ_EXPECT(end.completed && !end.terminated);
  KJ_EXPECT(end.memory == LimitCause::NONE, unsigned(end.memory));
  // An observation in the call found the count at the limit (the setup stays under it), and the
  // settle it asked for ran in the call, before the host boundary.
  KJ_EXPECT(end.peak >= (128ull << 20), end.peak);
  KJ_EXPECT(end.settles >= 1, end.settles);
}

KJ_TEST("old garbage that brings the heap to the limit does not end a call whose live bytes fit") {
  // Dropped arrays stay in the heap until a full collection frees them; a young collection does
  // not. The setup drops 120 MiB of arrays after V8 has moved them to the old generation; the call
  // retains 16 MiB of young heap, then replaces it four times over. The young collection that
  // finds the heap at the limit asks for a settle and does not decide; the check that follows runs
  // the settle, which frees the arrays, and the young collections after it do not decide either.
  auto end = runCall("old-garbage", 128, OLD_GARBAGE,
      "const template = new Array(4096).fill(7); globalThis.young = [];"
      " for (let i = 0; i < 1024; i++) young.push(template.slice());"
      " for (let i = 0; i < 4096; i++) young[i % 1024] = template.slice();");
  KJ_EXPECT(end.completed && !end.terminated);
  KJ_EXPECT(end.memory == LimitCause::NONE, unsigned(end.memory));
  // A young collection in the call found the heap at the limit (the setup stays under it), the
  // settle it asked for ran in the call, and young collections came after the settle.
  KJ_EXPECT(end.peak >= (128ull << 20), end.peak);
  KJ_EXPECT(end.settles >= 1, end.settles);
  KJ_EXPECT(end.young >= 2, end.young);
  KJ_EXPECT(end.youngAfterSettle >= 1, end.youngAfterSettle);
}

KJ_TEST("a loop that retains heap one call at a time ends at the settle the limit asks for") {
  // Each step is a JavaScript call, and V8 checks for interrupts at each. The collection that
  // finds the count at the limit asks for a settle; the check that follows runs it, and the
  // settle, which frees nothing the call still holds, ends the call: past the limit by at most a
  // young generation and two steps. A step allocates an array of 4096 small integers, 16 KiB, and
  // now and then a larger store for `kept`: 64 KiB bounds it. A call that no settle ends stops at
  // the process budget, far past that bound.
  auto end = runCall("retaining-steps", 128, "",
      "globalThis.kept = []; function step() { kept.push(new Array(4096).fill(7)); }"
      " while (true) step();",
      ResourceBudget::ReclaimMode::NONE);
  KJ_EXPECT(end.terminated && !end.completed);
  KJ_EXPECT(end.memory == LimitCause::MEMORY, unsigned(end.memory));
  KJ_EXPECT(end.settles >= 1, end.settles);
  KJ_EXPECT(end.peak <= (128ull << 20) + YOUNG_GENERATION_BYTES + 2 * (64ull << 10), end.peak);
}

KJ_TEST("a settle asked for outside a call does not keep the next call on another thread from settling") {
  // The dead buffers of the case above. Host code outside any call then retains young heap until
  // a young collection finds the count at the limit; its epilogue asks for a settle, and no
  // interrupt check comes before the lock is released. V8 keeps the request's callback queued,
  // not its interrupt: the thread that next takes the isolate's lock starts with none pending.
  // The next call, on another thread, retains young heap and drops more; a collection of its own
  // at the limit asks for a settle again, which runs in the call.
  initializeV8();
  constexpr uint32_t LIMIT_MIB = 128;
  auto budget = std::make_shared<ResourceBudget>(1ull << 30, 4, 1);
  auto reservation = std::make_shared<ResourceReservation>(budget, LIMIT_MIB);
  KJ_ASSERT(reservation->registerPreparation());
  auto limitsOwner = kj::refcounted<IsolateLimits>(10000, LIMIT_MIB,
      kj::str("\"workerId\":\"a/memory-count\","), reservation,
      KJ_ASSERT_NONNULL(server::tryNewIsolateGroup()));
  auto& limits = *limitsOwner;
  auto* isolate = v8::Isolate::New(limits.group, limits.getCreateParams());
  KJ_DEFER(isolate->Dispose());
  v8::Global<v8::Context> kept;
  {
    v8::Locker locker(isolate);
    v8::Isolate::Scope entered(isolate);
    limits.customizeIsolate(isolate);
    v8::HandleScope handles(isolate);
    auto context = v8::Context::New(isolate);
    kept.Reset(isolate, context);
    v8::Context::Scope inContext(context);
    defineCollectForTest(isolate, context);
    KJ_ASSERT(!compileForTest(isolate, context, DEAD_BUFFERS)->Run(context).IsEmpty());
    KJ_ASSERT(limits.memoryState->load() == LimitCause::NONE);
    KJ_ASSERT(!limits.memory->settleRequested);
    auto retained = v8::Array::New(isolate);
    KJ_ASSERT(context->Global()
                  ->Set(context, v8::String::NewFromUtf8Literal(isolate, "hostKept"), retained)
                  .FromJust());
    // Arrays of 16 KiB, up to 64 MiB.
    for (uint32_t i = 0; !limits.memory->settleRequested; ++i) {
      KJ_ASSERT(i < 4096, "no collection outside the call found the count at the limit");
      v8::HandleScope step(isolate);
      KJ_ASSERT(retained->Set(context, i, v8::Array::New(isolate, 4096)).FromJust());
    }
    KJ_ASSERT(limits.memory->settles == 0, limits.memory->settles);
  }
  CallEnd end;
  bool requestedAtCall = false;
  kj::Maybe<kj::Exception> failure;
  std::thread([&] {
    failure = kj::runCatchingExceptions([&] {
      v8::Locker locker(isolate);
      v8::Isolate::Scope entered(isolate);
      v8::HandleScope handles(isolate);
      auto context = kept.Get(isolate);
      v8::Context::Scope inContext(context);
      auto script = compileForTest(isolate, context,
          "const template = new Array(4096).fill(7); globalThis.young = [];"
          " for (let i = 0; i < 4608; i++) { const copy = template.slice();"
          " if (i < 512) young.push(copy); }");
      requestedAtCall = limits.memory->settleRequested;
      isolate->AddGCEpilogueCallback(countCollection, &end);
      const auto settles = limits.memory->settles;
      std::atomic<LimitCause> cause{LimitCause::NONE};
      CpuExecution execution(
          isolate, cause, limits.memoryState, limits.memory, 0, 10000, LIMIT_MIB, limits.identity);
      {
        v8::TryCatch caught(isolate);
        end.completed = !script->Run(context).IsEmpty();
        end.terminated = caught.HasTerminated();
      }
      end.settles = limits.memory->settles - settles;
      isolate->RemoveGCEpilogueCallback(countCollection, &end);
      v8::HeapStatistics stats;
      isolate->GetHeapStatistics(&stats);
      end.count = stats.used_heap_size() + limits.memory->external.load();
      execution.finish();
      end.memory = limits.memoryState->load();
      end.peak = limits.memory->peakUsedBytes.load();
    });
  }).join();
  KJ_IF_SOME(exception, failure) {
    kj::throwFatalException(kj::mv(exception));
  }
  {
    v8::Locker locker(isolate);
    v8::Isolate::Scope entered(isolate);
    kept.Reset();
  }
  printCallEnd("settle-across-threads", LIMIT_MIB, end);
  // The request outlived the lock; its interrupt did not.
  KJ_EXPECT(requestedAtCall);
  KJ_EXPECT(end.completed && !end.terminated);
  KJ_EXPECT(end.memory == LimitCause::NONE, unsigned(end.memory));
  KJ_EXPECT(end.young + end.full > 0, end.young, end.full);
  KJ_EXPECT(end.settles >= 1, end.settles);
}

KJ_TEST("collections outside a call that find a settle unanswered decide nothing; the host's observation does") {
  // Host code outside any call retains heap past the limit, then collects as an idle maintenance
  // pass does. Collections at the limit ask for a settle, and nothing between them answers it: no
  // JavaScript runs there. They decide nothing; the host's observation that follows settles and
  // decides.
  initializeV8();
  constexpr uint32_t LIMIT_MIB = 32;
  auto budget = std::make_shared<ResourceBudget>(1ull << 30, 4, 1);
  auto reservation = std::make_shared<ResourceReservation>(budget, LIMIT_MIB);
  KJ_ASSERT(reservation->registerPreparation());
  auto limitsOwner = kj::refcounted<IsolateLimits>(10000, LIMIT_MIB,
      kj::str("\"workerId\":\"a/memory-count\","), reservation,
      KJ_ASSERT_NONNULL(server::tryNewIsolateGroup()));
  auto& limits = *limitsOwner;
  auto* isolate = v8::Isolate::New(limits.group, limits.getCreateParams());
  KJ_DEFER(isolate->Dispose());
  v8::Locker locker(isolate);
  v8::Isolate::Scope entered(isolate);
  limits.customizeIsolate(isolate);
  v8::HandleScope handles(isolate);
  auto context = v8::Context::New(isolate);
  v8::Context::Scope inContext(context);
  CallEnd end;
  isolate->AddGCEpilogueCallback(countCollection, &end);
  auto retained = v8::Array::New(isolate);
  // Arrays of 16 KiB until the heap alone is 4 MiB past the limit.
  for (uint32_t i = 0;; ++i) {
    v8::HeapStatistics stats;
    isolate->GetHeapStatistics(&stats);
    if (stats.used_heap_size() >= limits.memory->maximum + (4ull << 20)) break;
    KJ_ASSERT(i < 16384, "the retained heap did not pass the limit");
    v8::HandleScope step(isolate);
    KJ_ASSERT(retained->Set(context, i, v8::Array::New(isolate, 4096)).FromJust());
  }
  isolate->LowMemoryNotification();
  isolate->RemoveGCEpilogueCallback(countCollection, &end);
  KJ_EXPECT(end.young + end.full >= 3, end.young, end.full);
  KJ_EXPECT(limits.memory->settleRequested);
  KJ_EXPECT(limits.memory->memoryDecisions == 0, limits.memory->memoryDecisions);
  KJ_EXPECT(limits.memoryState->load() == LimitCause::NONE, unsigned(limits.memoryState->load()));
  const auto settles = limits.memory->settles;
  limits.memory->observe();
  KJ_EXPECT(limits.memory->settles == settles + 1, limits.memory->settles, settles);
  KJ_EXPECT(limits.memory->memoryDecisions == 1, limits.memory->memoryDecisions);
  KJ_EXPECT(limits.memoryState->load() == LimitCause::MEMORY, unsigned(limits.memoryState->load()));
  isolate->CancelTerminateExecution();
}

KJ_TEST("V8's own collections free dropped buffers before the limit refuses one") {
  // V8 still counts the buffers' stores in its external memory and in the bytes of its young
  // generation's buffers, and collects on both: a call that drops 1 GiB of buffers, 1 MiB at a
  // time, under a 256 MiB limit has no allocation refused and ends normally.
  auto end = runCall("dropped-buffers", 256, "",
      "for (let i = 0; i < 1024; i++) new Uint8Array(new ArrayBuffer(1024 * 1024))[0] = 1;");
  KJ_EXPECT(end.completed && !end.terminated);
  KJ_EXPECT(end.memory == LimitCause::NONE, unsigned(end.memory));
  KJ_EXPECT(end.refusals == 0, end.refusals);
  KJ_EXPECT(end.young + end.full > 0, end.young, end.full);
  // V8 collects the young generation's buffers once they reach twice its semi-space, which is
  // YOUNG_GENERATION_BYTES: the count stays under twice that.
  KJ_EXPECT(end.peak < 2 * YOUNG_GENERATION_BYTES, end.peak);
}

}  // namespace
}  // namespace workerd
