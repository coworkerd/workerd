// Test the production implementation, including its private ownership types.
// The executable's main is renamed; KJ supplies this target's test main.
#define COWORKERD_ORDINARY_TEST_BUILD
#define main coworkerdThreadedExecutableMain
#include "threaded-server.c++"
#undef main

#include "egress-test-server.h"
#include "isolate-thread-metadata-for-test.h"

#include <workerd/api/streams/queue.h>
#include <workerd/jsg/coworkerd-rpc-code.h>
#include <workerd/jsg/type-wrapper.h>
#include <workerd/rust/jsg/ffi-inl.h>
#include <workerd/server/factory/coworkerd-wal-wire.h>

#include <poll.h>
#include <spawn.h>
#include <sys/wait.h>

#include <capnp/schema.h>
#include <kj/encoding.h>
#include <kj/test.h>
#include <kj/timer.h>

#include <barrier>
#include <future>

extern char** environ;

namespace workerd {
namespace {

KJ_TEST("resident HTTP splits large heads across bounded frames without splitting the response") {
  kj::EventLoop loop;
  kj::WaitScope wait(loop);
  kj::HttpHeaderTable table;
  using namespace coworkerd::resident_http;
  for (size_t meta : {32769u, 34850u, 65536u, 82981u, 98304u}) {
    auto pipe = kj::newTwoWayPipe();
    uint64_t starts = 1;
    ResidentHttpReply reply(*pipe.ends[0], starts);
    kj::HttpHeaders headers(table);
    const std::string x(17408, 'a');
    const bool wide = meta >= 82981;
    const std::string y(meta - 34 - x.size() - (wide ? 4 : 0), 'b');
    headers.addPtrPtr("x", x.c_str());
    headers.addPtrPtr("y", y.c_str());
    auto body = reply.send(200, "OK", headers, uint64_t{10});
    kj::Vector<kj::byte> bytes;
    while (bytes.size() < meta) {
      kj::byte header[5];
      pipe.ends[1]->read(kj::arrayPtr(header, 5)).wait(wait);
      uint32_t n;
      memcpy(&n, header + 1, sizeof(n));
      KJ_REQUIRE(n == kj::min(FRAME_PAYLOAD, meta - bytes.size()));
      KJ_REQUIRE(header[0] == (bytes.size() + n == meta ? 'H' : 'h'));
      size_t pos = bytes.size();
      bytes.resize(pos + n);
      pipe.ends[1]->read(bytes.asPtr().slice(pos)).wait(wait);
    }
    // The complete header must be observable before the first body write.
    KJ_EXPECT(memcmp(bytes.begin() + 27, x.data(), x.size()) == 0);
    KJ_EXPECT(memcmp(bytes.begin() + meta - y.size() - 2, y.data(), y.size()) == 0);
    auto writing = body->write("helloworld"_kj.asBytes()).eagerlyEvaluate(nullptr);
    kj::byte data[15];
    pipe.ends[1]->read(kj::arrayPtr(data, 15)).wait(wait);
    writing.wait(wait);
    KJ_EXPECT(data[0] == 'B' && memcmp(data + 5, "helloworld", 10) == 0);
    reply.finish().wait(wait);
    const kj::byte footer[] = {'Z', 0, 0, 0, 0};
    auto ending = reply.terminal(kj::arrayPtr(footer, 5)).eagerlyEvaluate(nullptr);
    pipe.ends[1]->read(kj::arrayPtr(data, 5)).wait(wait);
    ending.wait(wait);
    KJ_EXPECT(memcmp(data, footer, 5) == 0);
  }
}

KJ_TEST("resident HTTP sends full metadata and preserves the following body and terminal bytes") {
  kj::EventLoop loop;
  kj::WaitScope wait(loop);
  kj::HttpHeaderTable table;
  using namespace coworkerd::resident_http;
  for (size_t meta: {32763u, 32764u, 32767u, 32768u, 128u}) {
    auto bus = std::make_shared<Bus>();
    auto remote = std::make_shared<Bus>();
    auto pipe = kj::newTwoWayPipe();
    bus->wire = kj::mv(pipe.ends[0]);
    remote->wire = kj::mv(pipe.ends[1]);
    auto opened = kj::newPromiseAndFulfiller<Stream>();
    remote->accept = [&](Stream input) { opened.fulfiller->fulfill(kj::mv(input)); };
    auto reading = remote->readLoop().eagerlyEvaluate(nullptr);
    auto lane = bus->open();
    uint64_t starts = 1;
    ResidentHttpReply reply(*lane, starts);
    kj::HttpHeaders headers(table);
    std::string value(meta - 29, 'a');
    headers.addPtrPtr("x", value.c_str());
    const bool empty = meta == 32763 || meta == 32764;
    kj::Maybe<uint64_t> length;
    if (empty) length = uint64_t{0};
    auto body = reply.send(200, "OK", headers, length);
    Stream input;
    auto readFrame = [&](char expected) {
      if (input.get() == nullptr) input = opened.promise.wait(wait);
      kj::byte head[5];
      input->read(kj::arrayPtr(head, 5)).wait(wait);
      KJ_REQUIRE(head[0] == expected);
      uint32_t n;
      memcpy(&n, head + 1, 4);
      KJ_REQUIRE(n <= 32768);
      auto bytes = kj::heapArray<kj::byte>(n);
      if (n) input->read(bytes.asPtr()).wait(wait);
      return bytes;
    };
    const bool delayed = meta == 128;
    if (delayed) {
      // The producer cannot emit an event before the consumer sees H.
      KJ_REQUIRE(opened.promise.poll(wait));
      KJ_REQUIRE(readFrame('H').size() == meta);
    }
    if (!empty) {
      body->write(kj::StringPtr("hello").asBytes()).wait(wait);
      body->write(kj::StringPtr("world").asBytes()).wait(wait);
    }
    reply.finish().wait(wait);
    const kj::byte footer[] = {'Z', 0, 0, 0, 0};
    reply.terminal(kj::arrayPtr(footer, 5)).wait(wait);
    std::string received;
    if (!delayed) {
      auto head = readFrame('H');
      KJ_REQUIRE(head.size() >= meta);
      received.append(reinterpret_cast<const char*>(head.begin() + meta), head.size() - meta);
    }
    while (!empty && received.size() < 10) {
      auto part = readFrame('B');
      KJ_REQUIRE(part.size() > 0);
      received.append(reinterpret_cast<const char*>(part.begin()), part.size());
    }
    KJ_EXPECT(received == (empty ? "" : "helloworld"));
    KJ_EXPECT(readFrame('Z').size() == 0);
  }
}

struct TestPlatform {
  kj::Own<v8::Platform> base = jsg::defaultPlatform(2);
  server::WorkerdPlatform platform{*base};
  jsg::V8System system{platform, {}, base.get()};
};
jsg::V8System& initializeV8() {
  // DurableStorage constructs a SQLite VFS before any actor is prepared.
  installSqliteCustomAllocator();
  static auto* platform = new TestPlatform;
  return platform->system;
}
// A group of its own for a test isolate, as the server creates one per Worker.
v8::IsolateGroup newGroup() {
  initializeV8();
  return KJ_ASSERT_NONNULL(server::tryNewIsolateGroup());
}
// customizeIsolate() runs with the isolate entered, as Worker::Isolate and sourceJsonFailure do.
void customizeEntered(IsolateLimits& limits, v8::Isolate* isolate) {
  v8::Locker locker(isolate);
  v8::Isolate::Scope entered(isolate);
  limits.customizeIsolate(isolate);
}

// Component tests which stop between attempts explicitly enter V8's retry boundary.
struct BackingStoreRetryForTest {
  MemoryBudget& budget;
  explicit BackingStoreRetryForTest(MemoryBudget& budget): budget(budget) {
    budget.EnterBackingStoreRetry();
  }
  ~BackingStoreRetryForTest() noexcept(false) {
    budget.LeaveBackingStoreRetry();
  }
};

KJ_TEST("binding addresses retain single-address routing and index multiple node owners") {
  BindingAddresses absent(nullptr, nullptr);
  KJ_EXPECT(absent.forOwner(0) == "");
  BindingAddresses legacy("unix:/control", nullptr);
  KJ_EXPECT(legacy.forOwner(0) == "unix:/control");
  KJ_EXPECT(legacy.forOwner(UINT64_MAX) == "unix:/control");
  BindingAddresses single("unix:/unused", R"(["unix:/only"])"_kj.cStr());
  KJ_EXPECT(single.forOwner(2) == "unix:/only");
  BindingAddresses routes(nullptr, R"(["unix:/control","unix:/first","unix:/second"])"_kj.cStr());
  KJ_EXPECT(routes.forOwner(2) == "unix:/second");
  KJ_EXPECT(routes.forOwner(0) == "unix:/control");
  KJ_EXPECT(routes.forOwner(1) == "unix:/first");
  KJ_EXPECT_THROW_MESSAGE("node owner has no binding address", routes.forOwner(3));
  KJ_EXPECT_THROW_MESSAGE("node owner has no binding address", routes.forOwner(UINT64_MAX));
}

KJ_TEST("invalid multiple binding addresses do not fall back to the single endpoint") {
  for (auto list: {"[]"_kj, "{}"_kj, "[null]"_kj, "[\"\"]"_kj, "[\"bad\\u0000address\"]"_kj}) {
    KJ_CONTEXT(list);
    KJ_EXPECT(kj::runCatchingExceptions([&] { BindingAddresses addresses("unix:/control", list.cStr()); })
        != kj::none);
  }
}

KJ_TEST("interleaved calls on a loaded stateless isolate retain separate CPU totals") {
  constexpr auto source = R"(
    const entered = new Set();
    export default {
      async fetch(request) {
        const call = new URL(request.url).searchParams.get('call');
        if (call === null) return new Response('served');
        entered.add(call);
        for (let i = 0; i < 200 && entered.size < 2; ++i) await scheduler.wait(1);
        if (entered.size !== 2) return new Response('calls did not interleave', { status: 500 });
        if (call === 'b') await scheduler.wait(25);
        let result = 13;
        // The long call's work dominates request and compilation overhead even with sanitizers.
        const iterations = call === 'a' ? 50_000 : 40_000_000;
        for (let i = 0; i < iterations; ++i) result = Math.imul(result ^ i, 1664525) | 0;
        return new Response(String(result));
      },
    };
  )"_kj;
  const auto hash = digest(source.asBytes());
  auto describe = [&](kj::StringPtr id) {
    return kj::str(R"({
      "workerId":"test/busy","versionId":"v1","format":"v1","definitionHash":"definition",
      "invocationId":")", id, R"(","processId":"process","processGeneration":1,"lease":null,
      "mainModule":"index.js","compatibilityDate":"2026-11-01","contentHash":")",
        hash.c_str(), R"(","rootPlan":{"kind":"tenant","namespaces":[]},
      "rootSelection":{"kind":"plain","dispatchChecked":true}
    })");
  };
  auto descriptor = describe("request");
  JsonDoc input(descriptor);
  capnp::MallocMessageBuilder sourceText;
  auto encoded = sourceText.initRoot<Json>();
  encoded.setString(source);
  auto sourceReply = kj::str(R"({"workerId":"test/busy","versionId":"v1","contentHash":")",
      hash.c_str(), R"(","source":)", encode(encoded.asReader()), "}");
  ThreadState state;
  struct SourceService final: kj::HttpService {
    SourceService(const kj::HttpHeaderTable& headers, kj::StringPtr reply)
        : headers(headers),
          reply(reply) {}

    kj::Promise<void> request(kj::HttpMethod method,
        kj::StringPtr url,
        const kj::HttpHeaders&,
        kj::AsyncInputStream&,
        Response& response) override {
      KJ_EXPECT(method == kj::HttpMethod::GET && url.contains("/v1/source?"));
      auto output = response.send(200, "OK", kj::HttpHeaders(headers), reply.size());
      co_await output->write(reply.asBytes());
    }

    const kj::HttpHeaderTable& headers;
    kj::StringPtr reply;
  } sourceService(*state.headers, sourceReply);

  auto& waitScope = state.io.waitScope;
  auto listener =
      state.io.provider->getNetwork().parseAddress("127.0.0.1", 0).wait(waitScope)->listen();
  kj::HttpServer sourceServer(state.io.provider->getTimer(), *state.headers, sourceService);
  auto listening = sourceServer.listenHttp(*listener).eagerlyEvaluate(nullptr);
  ThreadedServer server{
    4, kj::str("127.0.0.1:", listener->getPort()).cStr(), "", -1, {}, {}, &initializeV8()};

  bool coldLoaded = false;
  auto slot = server.getWorker(input.get(), state, coldLoaded).wait(waitScope);
  KJ_REQUIRE(coldLoaded && slot->complete && slot->worker != kj::none);
  KJ_EXPECT(slot->contexts.load() == 0);
  kj::TaskSet background(state.errors);
  Invocation invocation(server, state, background, kj::str(descriptor), Frankenvalue(), {}, kj::none);
  auto client = kj::newHttpClient(invocation);
  auto response =
      client->request(kj::HttpMethod::GET, "http://test/busy", kj::HttpHeaders(*state.headers))
          .response.wait(waitScope);
  KJ_EXPECT(response.statusCode == 200);
  KJ_EXPECT(response.body->readAllText().wait(waitScope) == "served");
  KJ_EXPECT(server.compilations.load() == 1);
  // Two real IoContexts use the same loaded Worker. Each waits until both
  // first turns ran, and the second call does its CPU-heavy turn later.
  struct EntryService final: kj::HttpService {
    explicit EntryService(WorkerInterface& entry): entry(entry) {}
    WorkerInterface& entry;
    kj::Promise<void> request(kj::HttpMethod method, kj::StringPtr url, const kj::HttpHeaders& headers,
        kj::AsyncInputStream& body, Response& response) override {
      return entry.request(method, url, headers, body, response);
    }
  };
  auto aDescriptor = describe("call-a");
  auto bDescriptor = describe("call-b");
  JsonDoc aInput(aDescriptor), bInput(bDescriptor);
  auto a = prepareInvocation(state, background, server, slot, aInput.get(), aDescriptor,
      {}, Frankenvalue(), nullptr, nullptr);
  auto b = prepareInvocation(state, background, server, slot, bInput.get(), bDescriptor,
      {}, Frankenvalue(), nullptr, nullptr);
  EntryService aService(*a.entry), bService(*b.entry);
  auto aClient = kj::newHttpClient(aService), bClient = kj::newHttpClient(bService);
  auto startedA = aClient->request(kj::HttpMethod::GET, "http://test/busy?call=a", kj::HttpHeaders(*state.headers));
  auto startedB = bClient->request(kj::HttpMethod::GET, "http://test/busy?call=b", kj::HttpHeaders(*state.headers));
  auto replyA = startedA.response.wait(waitScope);
  KJ_EXPECT(replyA.statusCode == 200);
  KJ_EXPECT(replyA.body->readAllText().wait(waitScope).size() > 0);
  const auto billedA = a.invocation->measurement.totalCpu;
  auto replyB = startedB.response.wait(waitScope);
  KJ_EXPECT(replyB.statusCode == 200);
  KJ_EXPECT(replyB.body->readAllText().wait(waitScope).size() > 0);
  KJ_EXPECT(billedA > 0 && a.invocation->measurement.totalCpu == billedA);
  KJ_EXPECT(b.invocation->measurement.totalCpu > billedA * 2);
  KJ_EXPECT(server.compilations.load() == 1);
}

struct RetirementTestGlobal: public jsg::Object, public jsg::ContextGlobal {
  JSG_RESOURCE_TYPE(RetirementTestGlobal) {}
};
JSG_DECLARE_ISOLATE_TYPE(RetirementTestIsolate, RetirementTestGlobal);

KJ_TEST("watchdog shares a pending check across short turns and admits earlier deadlines") {
  CpuWatchdog::Wakeup wakeup;
  std::atomic<LimitCause> cause = LimitCause::NONE;
  auto memory = std::make_shared<std::atomic<LimitCause>>(LimitCause::NONE);
  CpuWatchdog::Entry entry{.clock = CLOCK_THREAD_CPUTIME_ID, .isolate = nullptr, .cause = cause,
      .memory = memory, .started = 0, .allowance = 100, .due = 100, .identity = "test",
      .cpuMs = 1, .memoryMiB = 1};

  KJ_EXPECT(wakeup.request(entry));
  // The first turn finished before the watchdog acquired the mutex.
  wakeup.scanned(10, 1010, false);
  KJ_EXPECT(wakeup.at == 100);
  KJ_EXPECT(!wakeup.request(entry));
  entry.due = 200;
  KJ_EXPECT(!wakeup.request(entry));
  entry.due = 50;
  KJ_EXPECT(wakeup.request(entry));
  wakeup.scanned(20, 200, true);
  KJ_EXPECT(wakeup.at == 50);
  wakeup.scanned(50, 200, true);
  KJ_EXPECT(wakeup.at == 200);
  wakeup.scanned(200, 1200, false);
  KJ_EXPECT(wakeup.at == UINT64_MAX);

  entry.due = 5000;
  KJ_EXPECT(wakeup.request(entry));
  wakeup.scanned(250, 1250, true);
  KJ_EXPECT(wakeup.at == 1250);  // The periodic scan still bounds long allowances.
  memory->store(LimitCause::MEMORY);
  KJ_EXPECT(wakeup.request(entry));
  KJ_EXPECT(wakeup.at == 0 && entry.due == 0);
  wakeup.scanned(300, 1300, false);
  memory->store(LimitCause::NONE);
  cause.store(LimitCause::CPU);
  entry.due = 5000;
  KJ_EXPECT(wakeup.request(entry));
  KJ_EXPECT(wakeup.at == 0 && entry.due == 0);
}

KJ_TEST("watchdog observes an exhausted account after leaving a SQL deadline") {
  RetirementTestIsolate isolate(initializeV8(), kj::heap<jsg::IsolateObserver>());
  std::atomic<LimitCause> cause = LimitCause::NONE;
  auto memory = std::make_shared<std::atomic<LimitCause>>(LimitCause::NONE);
  constexpr uint32_t allowanceMs = 60000;
  constexpr uint64_t used = uint64_t(allowanceMs) * 1000000;
  isolate.runInLockScope([&](RetirementTestIsolate::Lock& lock) {
    CpuExecution turn(lock.v8Isolate, cause, memory, nullptr, 0, allowanceMs, 0, "test");
    auto& watchdog = CpuWatchdog::instance();
    KJ_REQUIRE(watchdog.switchAccount(turn.entry, nowNs(CLOCK_THREAD_CPUTIME_ID), used, "sql", true));
    KJ_EXPECT(turn.entry.allowance == UINT64_MAX);
    KJ_REQUIRE(watchdog.switchAccount(turn.entry, nowNs(CLOCK_THREAD_CPUTIME_ID), used, "js", false));
    const auto until = nowNs() + 1000000000;
    while (cause.load() == LimitCause::NONE && nowNs() < until)
      std::this_thread::yield();
    turn.finish();
    KJ_EXPECT(turn.entry.terminatedAt != 0 && cause.load() == LimitCause::CPU);
    KJ_EXPECT(!lock.v8Isolate->IsExecutionTerminating());
  });
}

KJ_TEST("stateless turn settlement leaves the next call's CPU cause clear") {
  RetirementTestIsolate isolate(initializeV8(), kj::heap<jsg::IsolateObserver>());
  std::atomic<LimitCause> outgoing = LimitCause::NONE;
  std::atomic<LimitCause> neighbor = LimitCause::NONE;
  auto memory = std::make_shared<std::atomic<LimitCause>>(LimitCause::NONE);
  constexpr uint32_t allowanceMs = 1000;
  constexpr uint64_t allowanceNs = uint64_t(allowanceMs) * 1000000;

  isolate.runInLockScope([&](RetirementTestIsolate::Lock& lock) {
    CpuExecution turn(lock.v8Isolate, outgoing, memory, nullptr, 0, allowanceMs, 0,
        "\"workerId\":\"test/turn\",");
    // The completed total crosses the deadline before the watchdog samples it.
    turn.finish(allowanceNs);
    KJ_EXPECT(outgoing.load() == LimitCause::CPU);
    KJ_EXPECT(!lock.v8Isolate->IsExecutionTerminating());
  });
  isolate.runInLockScope([&](RetirementTestIsolate::Lock& lock) {
    std::atomic<LimitCause> ended = LimitCause::NONE;
    memory->store(LimitCause::MEMORY);
    CpuExecution turn(lock.v8Isolate, ended, memory, nullptr, 0, allowanceMs, 0,
        "\"workerId\":\"test/turn\",");
    const auto until = nowNs() + 1000000000;
    while (ended.load() == LimitCause::NONE && nowNs() < until)
      std::this_thread::yield();
    turn.finish(uint64_t{0});
    memory->store(LimitCause::NONE);
    KJ_EXPECT(turn.entry.terminatedAt != 0 && ended.load() == LimitCause::MEMORY);
    KJ_EXPECT(!lock.v8Isolate->IsExecutionTerminating());
  });
  isolate.runInLockScope([&](RetirementTestIsolate::Lock& lock) {
    CpuExecution turn(lock.v8Isolate, neighbor, memory, nullptr, 0, allowanceMs, 0,
        "\"workerId\":\"test/turn\",");
    turn.finish(allowanceNs - 1);
    KJ_EXPECT(neighbor.load() == LimitCause::NONE);
    KJ_EXPECT(!lock.v8Isolate->IsExecutionTerminating());
  });
}

class OrdinaryDrainNotice final: public threaded::rpc::NativeExecutionDrainObserver::Server {
public:
  OrdinaryDrainNotice(ExecutionEndpoint expected, kj::Own<kj::PromiseFulfiller<void>> received)
      : expected(std::move(expected)), received(kj::mv(received)) {}

  kj::Promise<void> draining(DrainingContext context) override {
    KJ_REQUIRE(ExecutionEndpoint::read(context.getParams().getEndpoint()) == expected);
    received->fulfill();
    return kj::READY_NOW;
  }

private:
  ExecutionEndpoint expected;
  kj::Own<kj::PromiseFulfiller<void>> received;
};

void expectOrdinaryRssBoundary(uint64_t budget, uint64_t expectedLine) {
  ThreadedServer server{4, "", "", -1, {}, {}, &initializeV8()};
  server.resources =
      std::make_shared<ResourceBudget>(budget, 10, 4, ResourceBudget::ReclaimMode::NONE);
  kj::AutoCloseFd managerWake(eventfd(0, EFD_CLOEXEC | EFD_NONBLOCK));
  KJ_REQUIRE(managerWake.get() >= 0);
  server.managerWake = managerWake.get();
  KJ_EXPECT(server.resources->admissionMaximum == expectedLine);

  server.ordinaryRssSampledAt = nowNs();
  server.ordinaryRssBytes = expectedLine - 1;
  KJ_EXPECT(server.ordinaryRssRefusal() == nullptr);
  server.ordinaryRssBytes = expectedLine;
  KJ_EXPECT(server.ordinaryRssRefusal() == nullptr);
  KJ_EXPECT(!server.ordinaryRssReclaim.load());
  server.ordinaryRssBytes = expectedLine + 1;
  auto refusal = server.ordinaryRssRefusal();
  KJ_REQUIRE(static_cast<bool>(refusal));
  KJ_EXPECT(kj::StringPtr(refusal) == "memory");
  KJ_EXPECT(server.ordinaryRssReclaim.load());
  uint64_t notification = 0;
  KJ_SYSCALL(read(managerWake.get(), &notification, sizeof(notification)));
  KJ_EXPECT(notification == 1);
}

KJ_TEST("standalone ordinary admission leaves ten percent") {
  // A 1 GiB budget reserves 107,374,182 bytes, independently of call-thread count.
  expectOrdinaryRssBoundary(1ull << 30, 966367642);
}

KJ_TEST("standalone ordinary admission scales with large limits") {
  expectOrdinaryRssBoundary(8ull << 30, (8ull << 30) - (8ull << 30) / 10);
}

KJ_TEST("ordinary RSS samples every 500 ms and expires after three sample intervals") {
  KJ_EXPECT(ThreadedServer::ORDINARY_RSS_SAMPLE_NS == 500000000);
  KJ_EXPECT(ThreadedServer::ORDINARY_RSS_MAX_AGE_NS == 1500000000);
  ThreadedServer server{4, "", "", -1, {}, {}, &initializeV8()};
  auto missing = server.ordinaryRssRefusal();
  KJ_REQUIRE(static_cast<bool>(missing));
  KJ_EXPECT(kj::StringPtr(missing) == "memory-sample-unavailable");
  server.ordinaryRssBytes = 1;
  server.ordinaryRssSampledAt = nowNs() - 100000000;
  KJ_EXPECT(server.ordinaryRssRefusal() == nullptr);
  server.ordinaryRssSampledAt = nowNs() - 2000000000;
  auto stale = server.ordinaryRssRefusal();
  KJ_REQUIRE(static_cast<bool>(stale));
  KJ_EXPECT(kj::StringPtr(stale) == "memory-sample-unavailable");
  KJ_EXPECT(!server.ordinaryRssReclaim.load());
}

KJ_TEST("node growth is visible between physical samples and counted once after sampling") {
  constexpr uint64_t MiB = 1ull << 20;
  char path[] = "/tmp/coworkerd-usage-XXXXXX";
  kj::AutoCloseFd fd(mkstemp(path));
  KJ_REQUIRE(fd.get() >= 0);
  KJ_SYSCALL(unlink(path));
  const auto stride = sysconf(_SC_PAGESIZE);
  KJ_SYSCALL(ftruncate(fd.get(), 4 * stride));
  auto put = [&](size_t page, size_t field, uint64_t n) {
    KJ_REQUIRE(pwrite(fd.get(), &n, sizeof(n), page * stride + field * sizeof(n)) == sizeof(n));
  };
  // 400 MiB node, 100 MiB in use before either owner grows.
  put(0, 2, 300 * MiB);
  ResourceBudget a(400 * MiB, 128, 0), b(400 * MiB, 128, 0);
  a.usage = std::make_unique<ExecutionUsage>(dup(fd.get()), 2);
  b.usage = std::make_unique<ExecutionUsage>(dup(fd.get()), 3);
  KJ_REQUIRE(a.change(0, 210 * MiB, 0, 0));
  KJ_EXPECT(!b.change(0, 90 * MiB + 1, 0, 0));
  KJ_EXPECT(b.memoryReserved.load() == 0);
  KJ_EXPECT(a.usage->fits(90 * MiB));
  // The next service reading already includes a's committed bytes.
  put(0, 3, 90 * MiB);
  KJ_EXPECT(b.usage->fits(90 * MiB));  // The old bank is still in force.
  put(2, 3, 210 * MiB);
  put(0, 0, 4);
  KJ_EXPECT(b.usage->fits(90 * MiB));
  KJ_EXPECT(!b.usage->fits(90 * MiB + 1));
  KJ_REQUIRE(b.change(0, 90 * MiB, 0, 0));
  KJ_EXPECT(!a.change(0, 1, 0, 0));
  KJ_REQUIRE(b.change(90 * MiB, 0, 0, 0));
  KJ_EXPECT(!b.change(0, 91 * MiB, 0, 0, false, true));
  KJ_EXPECT(!a.withinMaximum());
  KJ_REQUIRE(b.change(91 * MiB, 0, 0, 0));
  KJ_EXPECT(a.withinMaximum());
  KJ_REQUIRE(a.change(210 * MiB, 0, 0, 0));
  KJ_EXPECT(!b.change(0, 91 * MiB, 0, 0));
  put(0, 2, 300 * MiB);
  put(2, 2, 0);
  put(0, 0, 8);
  KJ_EXPECT(b.usage->fits(300 * MiB));

  // Both processes can use the spare capacity. They cannot both take it.
  for (size_t i = 0; i < 32; ++i) {
    std::atomic<bool> ready = false;
    bool accepted = false;
    std::thread otherThread([&]() {
      while (!ready.load()) std::this_thread::yield();
      accepted = a.change(0, 151 * MiB, 0, 0);
    });
    ready.store(true);
    bool local = b.change(0, 151 * MiB, 0, 0);
    otherThread.join();
    KJ_EXPECT(!accepted || !local);
    if (accepted) KJ_REQUIRE(a.change(151 * MiB, 0, 0, 0));
    if (local) KJ_REQUIRE(b.change(151 * MiB, 0, 0, 0));
    KJ_EXPECT(a.usage->fits(300 * MiB));
  }
}

KJ_TEST("an explicit object cap publishes only growth and rolls back refused proposals") {
  constexpr uint64_t MiB = ResourceBudget::MiB;
  char path[] = "/tmp/coworkerd-object-usage-XXXXXX";
  kj::AutoCloseFd fd(mkstemp(path));
  KJ_REQUIRE(fd.get() >= 0);
  KJ_SYSCALL(unlink(path));
  const auto stride = sysconf(_SC_PAGESIZE);
  KJ_SYSCALL(ftruncate(fd.get(), 3 * stride));
  auto put = [&](size_t field, uint64_t n) {
    KJ_REQUIRE(pwrite(fd.get(), &n, sizeof(n), field * sizeof(n)) == sizeof(n));
  };
  auto expectGrowth = [&](uint64_t bytes) {
    uint64_t record[2];
    KJ_REQUIRE(pread(fd.get(), record, sizeof(record), 2 * stride) == sizeof(record));
    KJ_EXPECT(record[0] == bytes, record[0], bytes);
    KJ_EXPECT(record[1] == bytes, record[1], bytes);
  };
  ResourceBudget owner(256 * MiB, 128, 0, ResourceBudget::ReclaimMode::NONE);
  owner.usage = std::make_unique<ExecutionUsage>(dup(fd.get()), 2);
  KJ_REQUIRE(owner.baselineMemory > 0);
  // A failed first preparation must leave room for the caller's response,
  // even after switching sample banks.
  put(2, MiB);
  const char* refusal = nullptr;
  KJ_EXPECT(!owner.registerPreparation(false, nullptr, &refusal));
  KJ_REQUIRE(refusal != nullptr);
  KJ_EXPECT(kj::StringPtr(refusal) == "copy-memory");
  expectGrowth(0);
  KJ_EXPECT(owner.usage->fits(4096));
  put(3, MiB);
  put(0, 4);
  KJ_EXPECT(owner.usage->fits(4096));

  put(2, 60 * MiB);
  put(0, (nowNs() & ~uint64_t(7)) | ExecutionUsage::NO_ORDINARY);
  KJ_REQUIRE(owner.registerPreparation(false, nullptr, &refusal));
  constexpr auto prep = ResourceBudget::PREPARATION_MEMORY;
  expectGrowth(prep);
  KJ_EXPECT(!owner.change(prep, 61 * MiB, 0, 0));
  expectGrowth(prep);
  KJ_REQUIRE(owner.change(prep, 0, ResourceBudget::PREPARATION_HEAP, 0));
  expectGrowth(0);
  KJ_EXPECT(owner.memoryReserved.load() == owner.baselineMemory);
}

KJ_TEST("node admission distinguishes a new isolate from a warm call even without local RSS") {
  char path[] = "/tmp/coworkerd-level-XXXXXX";
  kj::AutoCloseFd fd(mkstemp(path));
  KJ_REQUIRE(fd.get() >= 0);
  KJ_SYSCALL(unlink(path));
  KJ_SYSCALL(ftruncate(fd.get(), 3 * sysconf(_SC_PAGESIZE)));
  auto pressure = [&](uint64_t value) {
    KJ_REQUIRE(pwrite(fd.get(), &value, sizeof(value), 0) == sizeof(value));
  };
  auto saved = getenv("COWORKERD_EXECUTION_USAGE_FD");
  auto savedPage = getenv("COWORKERD_EXECUTION_USAGE_PAGE");
  KJ_REQUIRE(!saved && !savedPage);
  KJ_SYSCALL(setenv("COWORKERD_EXECUTION_USAGE_FD", std::to_string(dup(fd.get())).c_str(), 1));
  KJ_SYSCALL(setenv("COWORKERD_EXECUTION_USAGE_PAGE", "2", 1));
  KJ_DEFER({
    unsetenv("COWORKERD_EXECUTION_USAGE_FD");
    unsetenv("COWORKERD_EXECUTION_USAGE_PAGE");
  });
  ThreadedServer server{4, "", "", -1, {}, {}, &initializeV8()};
  KJ_REQUIRE(server.nodeManaged);
  KJ_EXPECT(server.resources->admissionMaximum == server.resources->memoryMaximum);
  auto at = nowNs() & ~uint64_t(7);
  pressure(at);
  KJ_EXPECT(!server.expansionPaused());
  KJ_EXPECT(server.ordinaryRssRefusal() == nullptr);
  pressure(at | ExecutionUsage::NO_EXPANSION);
  KJ_EXPECT(server.expansionPaused());
  KJ_EXPECT(server.ordinaryRssRefusal() == nullptr);
  pressure(at | ExecutionUsage::NO_ORDINARY);
  KJ_EXPECT(kj::StringPtr(server.ordinaryRssRefusal()) == "memory");
  pressure(at | ExecutionUsage::NO_OBJECTS);
  KJ_EXPECT(kj::StringPtr(server.ordinaryRssRefusal()) == "memory");
  pressure(at - 2000000000);
  KJ_EXPECT(server.expansionPaused());
  KJ_EXPECT(!server.ordinaryRssPressure());
  pressure(at);
  server.ordinaryRssSampledAt = nowNs();
  server.ordinaryRssBytes = server.resources->admissionMaximum + 1;
  KJ_EXPECT(server.ordinaryRssRefusal() == nullptr);
  KJ_EXPECT(!server.ordinaryRssPressure());

  KJ_REQUIRE(getenv("COWORKERD_EXPLICIT_PROCESS_LIMIT") == nullptr);
  KJ_SYSCALL(setenv("COWORKERD_EXPLICIT_PROCESS_LIMIT", "1", 1));
  KJ_DEFER(unsetenv("COWORKERD_EXPLICIT_PROCESS_LIMIT"));
  KJ_SYSCALL(setenv("COWORKERD_EXECUTION_USAGE_FD", std::to_string(dup(fd.get())).c_str(), 1));
  ThreadedServer capped{4, "", "", -1, {}, {}, &initializeV8()};
  KJ_REQUIRE(!capped.nodeManaged);
  capped.ordinaryRssSampledAt = nowNs();
  capped.ordinaryRssBytes = capped.resources->admissionMaximum + 1;
  KJ_EXPECT(capped.ordinaryRssPressure());
  capped.ordinaryRssBytes = capped.resources->admissionMaximum;
  KJ_EXPECT(!capped.ordinaryRssPressure());
}

KJ_TEST("ordinary routing moves the socket to an accepting owner and reaps it after drain") {
  constexpr auto route = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
  ThreadedServer server{1, "", "p0:1", -1, {}, {}, &initializeV8()};
  kj::AutoCloseFd managerWake(eventfd(0, EFD_CLOEXEC));
  KJ_REQUIRE(managerWake.get() >= 0);
  server.managerWake = managerWake.get();
  server.ready = true;
  server.ordinaryDescriptorBudget = ThreadedServer::ORDINARY_OWNER_DESCRIPTORS + 1;
  const auto base = server.resources->memoryReserved.load();

  auto socket = [] {
    int descriptors[2];
    KJ_SYSCALL(socketpair(AF_UNIX, SOCK_STREAM | SOCK_CLOEXEC, 0, descriptors));
    return std::pair(kj::AutoCloseFd(descriptors[0]), kj::AutoCloseFd(descriptors[1]));
  };

  // Inject observations at the claim boundary without allocating memory.
  auto [memoryRejected, memoryUnused] = socket();
  auto unavailable = server.routeOrdinary(memoryRejected, route);
  KJ_REQUIRE(unavailable != nullptr);
  KJ_EXPECT(kj::StringPtr(unavailable) == "memory-sample-unavailable");
  server.ordinaryRssSampledAt = nowNs();
  server.ordinaryRssBytes = server.resources->admissionMaximum + 1;
  auto refusal = server.routeOrdinary(memoryRejected, route);
  KJ_REQUIRE(refusal != nullptr);
  KJ_EXPECT(kj::StringPtr(refusal) == "memory");
  KJ_EXPECT(memoryRejected.get() >= 0);
  KJ_EXPECT(server.ordinaryOwnerStarts.load() == 0);
  KJ_EXPECT(server.resources->memoryReserved.load() == base);
  KJ_EXPECT(server.ordinaryRssReclaim.exchange(false));
  uint64_t notification;
  KJ_SYSCALL(read(server.managerWake, &notification, sizeof(notification)));
  server.ordinaryRssBytes = server.resources->admissionMaximum;

  auto [child, node] = socket();
  if (auto* failure = server.routeOrdinary(child, route)) KJ_FAIL_REQUIRE(failure);
  KJ_REQUIRE(child.get() == -1);
  char receipt;
  KJ_SYSCALL(read(node.get(), &receipt, 1));
  KJ_EXPECT(receipt == 'A');
  KJ_EXPECT(server.liveThreads.load() == 1);
  KJ_EXPECT(server.resources->memoryReserved.load() == base);

  auto [rejected, unused] = socket();
  auto failure = server.routeOrdinary(rejected, route);
  KJ_REQUIRE(failure != nullptr);
  KJ_EXPECT(kj::StringPtr(failure) == "descriptors");
  KJ_EXPECT(rejected.get() >= 0);
  // This fixture exercises a warm owner's handoff. Its socket does not carry RPC.
  auto& owner = *server.ordinaryOwners.begin()->second;
  owner.instance = 23;
  owner.loaded = true;
  ++server.ordinaryDescriptorBudget;
  {
    capnp::MallocMessageBuilder registration;
    auto offer = registration.initRoot<threaded::rpc::NativeExecutionRegistration>();
    offer.setProcessIdentity("p0:1");
    offer.setProtocol(threaded::rpc::NATIVE_EXECUTION_SESSION_PROTOCOL);
    offer.setOrdinaryRoute(route);
    const ExecutionEndpoint requested{0, "fixture-epoch", 1, 0, 0, 0};
    requested.write(offer.initEndpoint());
    auto [nativeChild, nativeNode] = socket();
    offer.getEndpoint().setProcessGeneration(2);
    auto wrongGeneration = capnp::JsonCodec().encode(offer.asReader());
    using Resource = threaded::rpc::NativeResource;
    KJ_EXPECT(server.registerExecutionSocket(nativeChild, wrongGeneration.asArray()) ==
        Resource::UNSPECIFIED);
    offer.getEndpoint().setProcessGeneration(1);
    auto request = capnp::JsonCodec().encode(offer.asReader());
    KJ_REQUIRE(!server.registerExecutionSocket(nativeChild, request.asArray()));
    KJ_EXPECT(nativeChild.get() < 0);
    KJ_EXPECT(server.ordinaryDescriptorsReserved == server.ordinaryDescriptorBudget);
    auto [limited, limitedPeer] = socket();
    KJ_EXPECT(server.registerExecutionSocket(limited, request.asArray()) == Resource::DESCRIPTORS);
    KJ_EXPECT(limited.get() >= 0);
    KJ_EXPECT(server.ordinaryDescriptorsReserved == server.ordinaryDescriptorBudget);
    auto io = kj::setupAsyncIo();
    auto& timer = io.provider->getTimer();
    auto stream = io.lowLevelProvider->wrapSocketFd(kj::mv(nativeNode));
    kj::byte accepted;
    timer.timeoutAfter(5 * kj::SECONDS, stream->read(kj::arrayPtr(&accepted, 1))).wait(io.waitScope);
    KJ_REQUIRE(accepted == 'A');
    auto handshake = timer.timeoutAfter(5 * kj::SECONDS, capnp::readMessage(*stream)).wait(io.waitScope);
    const ExecutionEndpoint expected{0, "fixture-epoch", 1, 1, owner.generation, 1};
    KJ_EXPECT(ExecutionEndpoint::read(handshake->getRoot<threaded::rpc::NativeExecutionEndpoint>()) == expected);

    // A peer that did not request reuse cannot replace its registered session.
    ++server.ordinaryDescriptorBudget;
    auto [duplicateChild, duplicateNode] = socket();
    server.ordinaryRssSampledAt = nowNs();
    KJ_REQUIRE(!server.registerExecutionSocket(duplicateChild, request.asArray()));
    auto duplicate = io.lowLevelProvider->wrapSocketFd(kj::mv(duplicateNode));
    kj::byte refusal[2];
    timer.timeoutAfter(5 * kj::SECONDS, duplicate->read(kj::arrayPtr(refusal, 2))).wait(io.waitScope);
    KJ_EXPECT(refusal[0] == 'U' &&
        refusal[1] == static_cast<kj::byte>(RegistrationUnavailableCause::UNSPECIFIED));
    KJ_EXPECT(timer.timeoutAfter(5 * kj::SECONDS,
        duplicate->tryRead(refusal, 1, 1)).wait(io.waitScope) == 0);
    capnp::TwoPartyClient rpc(*stream);
    auto bootstrap = rpc.bootstrap().castAs<threaded::rpc::NativeExecutionSession>();
    for (uint64_t sequence: {1u, 2u}) {
      auto open = bootstrap.openRequest();
      auto attempt = open.initAttempt();
      expected.write(attempt.initEndpoint());
      attempt.setSequence(sequence);
      attempt.setInvocationId("registration-probe");
      auto reply = timer.timeoutAfter(5 * kj::SECONDS, open.send()).wait(io.waitScope);
      KJ_EXPECT(reply.getResult().getAttempt().getSequence() == sequence);
      KJ_EXPECT(reply.getResult().isRefused());
    }
    {
      std::lock_guard lock(owner.mailboxMutex);
      KJ_EXPECT(owner.inFlight == 1, "registration claims no ordinary invocation");
    }
    auto notice = kj::newPromiseAndFulfiller<void>();
    auto observe = bootstrap.observeDrainRequest();
    observe.setObserver(kj::heap<OrdinaryDrainNotice>(expected, kj::mv(notice.fulfiller)));
    auto completion = observe.send();
    // A returning route asks for the published session on this exact owner.
    offer.setReuseRegisteredSession(true);
    auto reuseRequest = capnp::JsonCodec().encode(offer.asReader());
    auto [lookupChild, lookupNode] = socket();
    server.ordinaryRssSampledAt = nowNs();
    KJ_REQUIRE(!server.registerExecutionSocket(lookupChild, reuseRequest.asArray()));
    auto lookup = io.lowLevelProvider->wrapSocketFd(kj::mv(lookupNode));
    kj::byte hint;
    timer.timeoutAfter(5 * kj::SECONDS, lookup->read(kj::arrayPtr(&hint, 1))).wait(io.waitScope);
    KJ_REQUIRE(hint == 'H');
    auto reused =
        timer.timeoutAfter(5 * kj::SECONDS, capnp::readMessage(*lookup)).wait(io.waitScope);
    KJ_EXPECT(ExecutionEndpoint::read(reused->getRoot<threaded::rpc::NativeExecutionEndpoint>()) ==
        expected);
    KJ_EXPECT(
        timer.timeoutAfter(5 * kj::SECONDS, lookup->tryRead(&hint, 1, 1)).wait(io.waitScope) == 0);
    // EOF observes the local stream's destruction, not the later destruction
    // of serveExecutionSocket's incoming parameter and its first-open credit.
    // Wait for that credit to be released before checking the owner's state.
    const auto lookupReleasedBy = timer.now() + 5 * kj::SECONDS;
    while (owner.unclaimedRegistrations.load() != 0) {
      KJ_REQUIRE(timer.now() < lookupReleasedBy, "the lookup must release its first-open credit");
      timer.afterDelay(1 * kj::MILLISECONDS).wait(io.waitScope);
    }
    {
      std::lock_guard lock(owner.mailboxMutex);
      KJ_EXPECT(owner.unclaimedRegistrations == 0, "lookup does not keep an unclaimed first open");
      KJ_EXPECT(owner.inFlight == 1, "lookup does not create an invocation");
    }
    node = nullptr;
    const auto quietBy = timer.now() + 5 * kj::SECONDS;
    for (;;) {
      {
        std::lock_guard lock(owner.mailboxMutex);
        if (owner.inFlight == 0) break;
      }
      KJ_REQUIRE(timer.now() < quietBy, "the accepted call should finish before owner drain");
      timer.afterDelay(1 * kj::MILLISECONDS).wait(io.waitScope);
    }
    KJ_REQUIRE(server.retireIdleOrdinaryOwners());
    timer.timeoutAfter(5 * kj::SECONDS, kj::mv(notice.promise)).wait(io.waitScope);
    KJ_EXPECT(!owner.exited.load(), "the old owner stays alive until the node releases its session");
    auto crossing = bootstrap.openRequest();
    auto attempt = crossing.initAttempt();
    expected.write(attempt.initEndpoint());
    attempt.setSequence(3);
    attempt.setInvocationId("ordinary-drain-probe");
    auto refused = timer.timeoutAfter(5 * kj::SECONDS, crossing.send()).wait(io.waitScope);
    KJ_REQUIRE(refused.getResult().isRefused());
    KJ_EXPECT(refused.getResult().getRefused().getReason() == threaded::rpc::NativeExecutionRefusal::FENCED);
    KJ_EXPECT(refused.getResult().getAttempt().getInvocationId() == "ordinary-drain-probe");
    timer.timeoutAfter(5 * kj::SECONDS, completion.ignoreResult()).wait(io.waitScope);
    // Keep the node's socket and RPC system alive. The owner cuts this
    // draining session itself, so a peer cannot prevent its copy from joining.
    timer.timeoutAfter(2 * ORDINARY_OWNER_HANDOFF_LIMIT, rpc.onDisconnect()).wait(io.waitScope);
    KJ_REQUIRE(stream->getFd() != kj::none);
  }
  node = nullptr;

  // An otherwise lingering owner releases its resident pin on reclaim.
  bool idle = false;
  const auto deadline = nowNs() + 750000000;
  while (!idle && nowNs() < deadline) {
    {
      std::lock_guard lock(owner.mailboxMutex);
      idle = owner.inFlight == 0;
    }
    if (!idle) std::this_thread::yield();
  }
  KJ_REQUIRE(idle);
  KJ_EXPECT(server.retireIdleOrdinaryOwners());
  pollfd exited{server.managerWake, POLLIN, 0};
  KJ_REQUIRE(poll(&exited, 1, 5000) == 1, "the quiet owner should exit");
  KJ_SYSCALL(read(server.managerWake, &notification, sizeof(notification)));

  // This fixture owns reaping. The exit notification is the synchronization
  // point and the old owner is still fenced in the directory.
  server.ordinaryRssSampledAt = nowNs();
  auto [retry, retryPeer] = socket();
  auto detaching = server.routeOrdinary(retry, route);
  KJ_REQUIRE(detaching != nullptr);
  KJ_EXPECT(detaching == ThreadedServer::ORDINARY_HANDOFF_PENDING);
  KJ_EXPECT(retry.get() >= 0);
  KJ_EXPECT(server.ordinaryOwnerStarts.load() == 1);
  KJ_EXPECT(server.resources->memoryReserved.load() == base);
  server.reapOrdinaryOwners();
  KJ_EXPECT(server.resources->memoryReserved.load() == base);
  if (auto* failure = server.routeOrdinary(retry, route)) KJ_FAIL_REQUIRE(failure);
  KJ_SYSCALL(read(retryPeer.get(), &receipt, 1));
  KJ_EXPECT(receipt == 'A');
  KJ_EXPECT(server.ordinaryOwnerStarts.load() == 2);
  retryPeer = nullptr;
  KJ_REQUIRE(poll(&exited, 1, 5000) == 1, "the replacement owner should also exit");
  server.reapOrdinaryOwners();
  KJ_EXPECT(server.liveThreads.load() == 0);
  KJ_EXPECT(server.ordinaryOwners.empty());
  KJ_EXPECT(server.ordinaryDescriptorsReserved == 0);
  KJ_EXPECT(server.resources->memoryReserved.load() == base);

  server.ordinaryOwnerStarts.store(server.ordinaryStartLimit);
  server.ordinaryRssSampledAt = nowNs();
  auto [drained, drainedPeer] = socket();
  failure = server.routeOrdinary(drained, route);
  KJ_REQUIRE(failure != nullptr);
  KJ_EXPECT(kj::StringPtr(failure) == "generation-draining");
  KJ_EXPECT(drained.get() >= 0);
  KJ_EXPECT(server.ordinaryOwners.empty());
  KJ_EXPECT(server.resources->memoryReserved.load() == base);
}

KJ_TEST("a deleted tenant's copy leaves the directory and its owner exits with a call open; a neighbor stays") {
  constexpr auto goneRoute = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
  constexpr auto keptRoute = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb";
  ThreadedServer server{1, "", "p0:1", -1, {}, {}, &initializeV8()};
  kj::AutoCloseFd managerWake(eventfd(0, EFD_CLOEXEC | EFD_NONBLOCK));
  KJ_REQUIRE(managerWake.get() >= 0);
  server.managerWake = managerWake.get();
  server.ready = true;
  server.ordinaryDescriptorBudget = 2 * (ThreadedServer::ORDINARY_OWNER_DESCRIPTORS + 1);
  server.ordinaryRssSampledAt = nowNs();
  server.ordinaryRssBytes = server.resources->admissionMaximum;

  // One owner with one call: the socket's other end stays open, so the owner is never quiet.
  // Its copy is put where the loader leaves one: in the directory and with the owner.
  auto start = [&](const char* route, const char* worker) {
    int descriptors[2];
    KJ_SYSCALL(socketpair(AF_UNIX, SOCK_STREAM | SOCK_CLOEXEC, 0, descriptors));
    kj::AutoCloseFd child(descriptors[0]), node(descriptors[1]);
    server.ordinaryRssSampledAt = nowNs();
    if (auto* failure = server.routeOrdinary(child, route)) KJ_FAIL_REQUIRE(failure);
    char receipt;
    KJ_SYSCALL(read(node.get(), &receipt, 1));
    KJ_REQUIRE(receipt == 'A');
    std::lock_guard lock(server.registryMutex);
    auto at = server.ordinaryOwners.lower_bound(route);
    KJ_REQUIRE(at != server.ordinaryOwners.end() && at->first.starts_with(route));
    auto* owner = at->second.get();
    auto slot = std::make_shared<Slot>();
    slot->workerId = worker;
    slot->complete = true;
    owner->resident = slot;
    owner->loaded = true;
    KJ_REQUIRE(server.registry.emplace(owner->key, std::move(slot)).second);
    return std::pair(owner, kj::mv(node));
  };
  auto exits = [](ThreadedServer::OrdinaryOwner* owner, unsigned ms) {
    for (unsigned waited = 0; waited < ms && !owner->exited.load(); waited += 10) usleep(10000);
    return owner->exited.load();
  };
  auto [acme, acmeNode] = start(goneRoute, "acme/site");
  auto [frost, frostNode] = start(keptRoute, "frost/site");
  KJ_REQUIRE(server.liveThreads.load() == 2);

  // A tenant this process holds nothing of changes nothing.
  server.tenantGone("acm");
  KJ_EXPECT(!exits(acme, 300) && !frost->exited.load());

  server.tenantGone("acme");
  {
    std::lock_guard lock(server.registryMutex);
    KJ_EXPECT(server.registry.size() == 1 && server.registry.begin()->second->workerId == "frost/site");
    KJ_EXPECT(server.retiredSlots.size() == 1);
    // A late call of the tenant gets no new copy; other tenants do.
    KJ_EXPECT(server.tenantIsGoneLocked("acme/site") && server.tenantIsGoneLocked("acme/other"));
    KJ_EXPECT(!server.tenantIsGoneLocked("frost/site") && !server.tenantIsGoneLocked("acme") &&
        !server.tenantIsGoneLocked("acmes/site"));
  }
  KJ_REQUIRE(exits(acme, 5000), "the deleted tenant's owner should exit although its call is open");
  // Its call ended with it: the node's end of the socket reads the end.
  pollfd ended{acmeNode.get(), POLLIN, 0};
  KJ_REQUIRE(poll(&ended, 1, 5000) == 1);
  char byte;
  KJ_EXPECT(read(acmeNode.get(), &byte, 1) == 0);
  // The neighbor's owner runs on and its call is open.
  pollfd neighbor{frostNode.get(), POLLIN, 0};
  KJ_EXPECT(poll(&neighbor, 1, 300) == 0 && !frost->exited.load());
  server.reapOrdinaryOwners();
  server.reapRetired();
  KJ_EXPECT(server.liveThreads.load() == 1 && server.ordinaryOwners.size() == 1);
  {
    std::lock_guard lock(server.registryMutex);
    KJ_EXPECT(server.retiredSlots.empty() && server.registry.size() == 1);
  }

  // The neighbor leaves the ordinary way, once its call has ended.
  frostNode = nullptr;
  bool fenced = false;
  for (unsigned waited = 0; waited < 5000 && !fenced; waited += 10) {
    fenced = server.retireIdleOrdinaryOwners();
    if (!fenced) usleep(10000);
  }
  KJ_REQUIRE(fenced && exits(frost, 5000), "the neighbor's owner should exit when it is quiet");
  server.reapOrdinaryOwners();
  {
    std::lock_guard lock(server.registryMutex);
    server.registry.clear();
  }
  KJ_EXPECT(server.liveThreads.load() == 0 && server.ordinaryOwners.empty());
}

KJ_TEST("a deleted tenant's copy owner leaves at the handoff limit while a node's session stays connected") {
  constexpr auto route = "cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc";
  ThreadedServer server{1, "", "p0:1", -1, {}, {}, &initializeV8()};
  kj::AutoCloseFd managerWake(eventfd(0, EFD_CLOEXEC | EFD_NONBLOCK));
  KJ_REQUIRE(managerWake.get() >= 0);
  server.managerWake = managerWake.get();
  server.ready = true;
  server.ordinaryDescriptorBudget = ThreadedServer::ORDINARY_OWNER_DESCRIPTORS + 2;
  server.ordinaryRssSampledAt = nowNs();
  server.ordinaryRssBytes = server.resources->admissionMaximum;
  auto socket = [] {
    int descriptors[2];
    KJ_SYSCALL(socketpair(AF_UNIX, SOCK_STREAM | SOCK_CLOEXEC, 0, descriptors));
    return std::pair(kj::AutoCloseFd(descriptors[0]), kj::AutoCloseFd(descriptors[1]));
  };
  auto [child, node] = socket();
  if (auto* failure = server.routeOrdinary(child, route)) KJ_FAIL_REQUIRE(failure);
  char receipt;
  KJ_SYSCALL(read(node.get(), &receipt, 1));
  KJ_REQUIRE(receipt == 'A');
  auto& owner = *server.ordinaryOwners.begin()->second;
  {
    std::lock_guard lock(server.registryMutex);
    auto slot = std::make_shared<Slot>();
    slot->workerId = "acme/site";
    slot->complete = true;
    owner.resident = slot;
    owner.loaded = true;
    KJ_REQUIRE(server.registry.emplace(owner.key, std::move(slot)).second);
  }

  // A node's registered session on that owner, with no call open on it.
  capnp::MallocMessageBuilder registration;
  auto offer = registration.initRoot<threaded::rpc::NativeExecutionRegistration>();
  offer.setProcessIdentity("p0:1");
  offer.setProtocol(threaded::rpc::NATIVE_EXECUTION_SESSION_PROTOCOL);
  offer.setOrdinaryRoute(route);
  const ExecutionEndpoint requested{0, "fixture-epoch", 1, 0, 0, 0};
  requested.write(offer.initEndpoint());
  auto [nativeChild, nativeNode] = socket();
  auto request = capnp::JsonCodec().encode(offer.asReader());
  server.ordinaryRssSampledAt = nowNs();
  KJ_REQUIRE(!server.registerExecutionSocket(nativeChild, request.asArray()));
  auto io = kj::setupAsyncIo();
  auto& timer = io.provider->getTimer();
  auto stream = io.lowLevelProvider->wrapSocketFd(kj::mv(nativeNode));
  kj::byte accepted;
  timer.timeoutAfter(5 * kj::SECONDS, stream->read(kj::arrayPtr(&accepted, 1))).wait(io.waitScope);
  KJ_REQUIRE(accepted == 'A');
  timer.timeoutAfter(5 * kj::SECONDS, capnp::readMessage(*stream)).wait(io.waitScope);

  // The node closes nothing and asks nothing. The owner does not wait for it
  // beyond the limit, and the session ends with the owner: the node's end
  // reads the end of the stream.
  const auto told = nowNs();
  server.tenantGone("acme");
  kj::byte rest;
  KJ_EXPECT(timer.timeoutAfter(5 * kj::SECONDS, stream->tryRead(&rest, 1, 1)).wait(io.waitScope) == 0);
  const auto took = (nowNs() - told) / 1000000;
  for (unsigned waited = 0; waited < 5000 && !owner.exited.load(); waited += 10) usleep(10000);
  KJ_REQUIRE(owner.exited.load(), "the deleted tenant's owner should exit while a session is connected");
  KJ_EXPECT(took >= 500 && took < 4000, took);
  server.reapOrdinaryOwners();
  server.reapRetired();
  KJ_EXPECT(server.liveThreads.load() == 0 && server.ordinaryOwners.empty());
  std::lock_guard lock(server.registryMutex);
  KJ_EXPECT(server.registry.empty() && server.retiredSlots.empty());
}

KJ_TEST("a native reuse hint waits for the registering node to publish its session") {
  struct DrainObserver final: threaded::rpc::NativeExecutionDrainObserver::Server {
    kj::Promise<void> draining(DrainingContext) override { return kj::READY_NOW; }
  };
  ThreadedServer server{1, "", "p0:1", -1, {}, {}, &initializeV8()};
  ThreadState state;
  auto& timer = state.io.provider->getTimer();
  auto& wait = state.io.waitScope;
  const ExecutionEndpoint endpoint{0, "fixture-epoch", 1, 1, 1, 0};
  auto connect = [&] {
    int pair[2];
    KJ_SYSCALL(socketpair(AF_UNIX, SOCK_STREAM | SOCK_CLOEXEC | SOCK_NONBLOCK, 0, pair));
    auto node = state.io.lowLevelProvider->wrapSocketFd(kj::AutoCloseFd(pair[0]));
    IncomingExecutionSocket incoming{{}, kj::AutoCloseFd(pair[1]), endpoint, true};
    state.tasks.add(server.serveExecutionSocket(state, kj::mv(incoming)));
    return node;
  };
  auto node = connect();
  kj::byte accepted;
  timer.timeoutAfter(5 * kj::SECONDS, node->read(kj::arrayPtr(&accepted, 1))).wait(wait);
  KJ_REQUIRE(accepted == 'A');

  // The node has yet to read A's endpoint envelope. Drive all runnable I/O
  // on a different lookup socket without allowing that publication first.
  auto lookup = connect();
  kj::byte hint;
  auto decision = lookup->read(kj::arrayPtr(&hint, 1));
  KJ_EXPECT(!decision.poll(wait), "the lookup advertised an unpublished session");

  auto enrolled = timer.timeoutAfter(5 * kj::SECONDS, capnp::readMessage(*node)).wait(wait);
  const auto confirmed = ExecutionEndpoint::read(enrolled->getRoot<threaded::rpc::NativeExecutionEndpoint>());
  KJ_REQUIRE(confirmed.sessionIncarnation > 0);
  capnp::TwoPartyClient rpc(*node);
  auto bootstrap = rpc.bootstrap().castAs<threaded::rpc::NativeExecutionSession>();
  auto request = bootstrap.observeDrainRequest();
  request.setObserver(kj::heap<DrainObserver>());
  auto observing = request.send().ignoreResult().eagerlyEvaluate(nullptr);
  timer.timeoutAfter(5 * kj::SECONDS, kj::mv(decision)).wait(wait);
  KJ_REQUIRE(hint == 'H');
  auto received = timer.timeoutAfter(5 * kj::SECONDS, capnp::readMessage(*lookup)).wait(wait);
  KJ_EXPECT(ExecutionEndpoint::read(received->getRoot<threaded::rpc::NativeExecutionEndpoint>()) == confirmed);
  server.beginExecutionDrain();
  timer.timeoutAfter(5 * kj::SECONDS, kj::mv(observing)).wait(wait);
}

KJ_TEST("a reselected ordinary open keeps a live owner when CPU samples reverse") {
  using Refusal = threaded::rpc::NativeExecutionRefusal;
  ThreadedServer server{1, "", "p0:1", -1, {}, {}, &initializeV8()};
  server.ready = true;
  server.ordinaryRssSampledAt = nowNs();
  server.ordinaryRssBytes = 1;
  JsonDoc descriptor(kj::str(R"({
    "invocationId":"reselected", "workerId":"tenant/worker", "versionId":"v1",
    "definitionHash":"fixture", "nativeNamespaces":[],
    "rootPlan":{"versionFingerprint":"fixture"},
    "rootSelection":{"durableObjectBindings":[]}
  })"));
  const auto route = ordinaryRouteKey(descriptor.get());
  auto publish = [&](uint64_t id) -> auto& {
    auto owner = std::make_unique<ThreadedServer::OrdinaryOwner>(route + "/" + std::to_string(id));
    owner->published = true;
    owner->loaded = true;
    owner->executionOwner = owner->instance = id;
    owner->generation = 1;
    int pair[2];
    KJ_SYSCALL(socketpair(AF_UNIX, SOCK_STREAM | SOCK_CLOEXEC | SOCK_NONBLOCK, 0, pair));
    owner->notify = kj::AutoCloseFd(pair[0]);
    owner->mailbox = kj::AutoCloseFd(pair[1]);
    auto key = owner->key;
    return *server.ordinaryOwners.emplace(std::move(key), std::move(owner)).first->second;
  };
  auto& first = publish(1);
  auto& second = publish(2);
  ThreadState state;
  const ExecutionEndpoint firstEndpoint{0, "fixture-epoch", 1, 1, 1, 1};
  const ExecutionEndpoint secondEndpoint{0, "fixture-epoch", 1, 2, 1, 2};
  threaded::rpc::NativeExecutionSession::Client firstSession =
      kj::heap<RegisteredExecutionBootstrap>(
          server, state, &first, firstEndpoint, std::make_shared<ExecutionAbort>());
  threaded::rpc::NativeExecutionSession::Client secondSession =
      kj::heap<RegisteredExecutionBootstrap>(
          server, state, &second, secondEndpoint, std::make_shared<ExecutionAbort>());
  auto& timer = state.io.provider->getTimer();
  auto& wait = state.io.waitScope;
  auto open = [&](auto& session, const ExecutionEndpoint& endpoint, uint64_t sequence,
                  bool reselected) {
    auto request = session.openRequest();
    auto attempt = request.initAttempt();
    endpoint.write(attempt.initEndpoint());
    attempt.setSequence(sequence);
    attempt.setInvocationId("reselected");
    request.setCfBlobJson(descriptor.original);
    request.setOrdinaryReselected(reselected);
    return timer.timeoutAfter(5 * kj::SECONDS, request.send()).wait(wait);
  };
  auto expectRefusal = [&](auto& session, const ExecutionEndpoint& endpoint, uint64_t sequence,
                           bool reselected, Refusal reason) {
    auto reply = open(session, endpoint, sequence, reselected);
    KJ_REQUIRE(reply.getResult().isRefused());
    KJ_EXPECT(reply.getResult().getRefused().getReason() == reason);
    KJ_EXPECT(first.inFlight == 0 && second.inFlight == 0);
  };
  state.ordinaryCopy = first.key;
  first.busyPermille = 990;
  second.busyPermille = 100;
  expectRefusal(firstSession, firstEndpoint, 1, false, Refusal::FENCED);
  // Both endpoints stay valid. Only the CPU samples reverse before the retry.
  state.ordinaryCopy = second.key;
  first.busyPermille = 100;
  second.busyPermille = 990;
  expectRefusal(secondSession, secondEndpoint, 1, false, Refusal::FENCED);
  const auto before = server.resources->memoryReserved.load();
  auto reply = open(secondSession, secondEndpoint, 2, true);
  KJ_REQUIRE(reply.getResult().isPrepared());
  KJ_EXPECT(first.inFlight == 0 && second.inFlight == 1);
  auto cancel = secondSession.cancelRequest();
  auto attempt = cancel.initAttempt();
  secondEndpoint.write(attempt.initEndpoint());
  attempt.setSequence(2);
  attempt.setInvocationId("reselected");
  KJ_EXPECT(timer.timeoutAfter(5 * kj::SECONDS, cancel.send()).wait(wait).getDisposition() ==
      threaded::rpc::NativeExecutionCancelDisposition::BEFORE_EXECUTION);
  timer.timeoutAfter(5 * kj::SECONDS, state.tasks.onEmpty()).wait(wait);
  KJ_EXPECT(second.inFlight == 0 && server.resources->memoryReserved.load() == before);

  auto stale = secondEndpoint;
  ++stale.ownerIncarnation;
  expectRefusal(secondSession, stale, 3, true, Refusal::FENCED);
  second.shrinking = true;
  expectRefusal(secondSession, secondEndpoint, 4, true, Refusal::FENCED);
  second.shrinking = false;
  state.ownerDraining = true;
  expectRefusal(secondSession, secondEndpoint, 5, true, Refusal::FENCED);
  state.ownerDraining = false;
  server.beginExecutionDrain();
  expectRefusal(secondSession, secondEndpoint, 6, true, Refusal::RETIRING);
}

KJ_TEST("fixed HTTP replies deliver headers immediately and require an offered bounded response") {
  using namespace coworkerd::native;
  kj::EventLoop loop;
  kj::WaitScope ws(loop);
  struct Probe {
    uint ordinary = 0;
    uint direct = 0;
    uint writes = 0;
    uint aborted = 0;
    size_t charged = 0;
    kj::Maybe<kj::Own<kj::PromiseFulfiller<void>>> pending;
  };
  struct Receipt final: MessageReceipt::Server {
    explicit Receipt(Probe& probe): probe(probe) {}
    kj::Promise<void> abort(AbortContext) override {
      ++probe.aborted;
      KJ_IF_SOME(pending, probe.pending) { pending->reject(KJ_EXCEPTION(DISCONNECTED, "stopped")); }
      return kj::READY_NOW;
    }
    Probe& probe;
  };
  struct Reply final: WireReply::Server {
    explicit Reply(Probe& probe): probe(probe) {}
    kj::Promise<void> startResponse(StartResponseContext context) override {
      ++probe.ordinary;
      context.getResults().setBody(kj::heap<WireBodyStream::Server>());
      return kj::READY_NOW;
    }
    kj::Promise<void> startFixed(StartFixedContext context) override {
      ++probe.direct;
      context.getResults().setReceipt(kj::heap<Receipt>(probe));
      return kj::READY_NOW;
    }
    kj::Promise<void> writeFixed(WriteFixedContext context) override {
      ++probe.writes;
      KJ_REQUIRE(context.getParams().getBytes().size() == 3);
      auto pair = kj::newPromiseAndFulfiller<void>();
      probe.pending = kj::mv(pair.fulfiller);
      return pair.promise.attach(kj::defer([&p = probe] { p.pending = kj::none; }));
    }
    Probe& probe;
  };
  auto test = [&](bool offered, uint status, bool head, int size, bool direct, bool cancel = false) {
    Probe probe;
    auto transport = std::make_shared<BulkTransport>(kj::none,
        [&](size_t bytes, bool outgoing) -> kj::Own<void> {
      KJ_ASSERT(outgoing);
      probe.charged += bytes;
      return kj::heap<size_t>(bytes).attach(kj::defer([&, bytes] { probe.charged -= bytes; }));
    });
    {
      WireReply::Client target = kj::heap<Reply>(probe);
      capnp::HttpService::ClientRequestContext::Client callback = kj::heap<SocketContext>(
          kj::mv(target), transport, HttpSide::EXECUTOR, head, std::make_shared<HttpReplyStart>(), offered);
      auto start = callback.startResponseRequest();
      auto metadata = start.initResponse();
      metadata.setStatusCode(status);
      if (size >= 0) metadata.getBodySize().setFixed(size);
      auto stream = start.send().wait(ws).getBody();
      KJ_EXPECT(probe.direct == uint(direct) && probe.ordinary == uint(!direct) && probe.writes == 0);
      if (!direct) return;
      auto out = transport->bytes.capnpToKjExplicitEnd(kj::mv(stream));
      auto writing = out->write("abc"_kj.asBytes());
      KJ_EXPECT(!writing.poll(ws) && probe.pending != kj::none && probe.charged > 0);
      if (!cancel) {
        KJ_ASSERT_NONNULL(probe.pending)->fulfill();
        writing.wait(ws);
        KJ_EXPECT(probe.charged == 0);
        if (size == 3) out->end().wait(ws);
        else KJ_EXPECT_THROW_MESSAGE("incomplete native response", out->end().wait(ws));
      }
    }
    kj::Promise<void> idle = kj::NEVER_DONE;
    KJ_EXPECT(!idle.poll(ws));
    KJ_EXPECT(probe.writes == 1 && probe.aborted == uint(cancel || size != 3) && probe.charged == 0);
  };
  test(true, 200, false, 3, true);
  test(true, 200, false, 3, true, true);
  test(true, 200, false, BulkTransport::BODY_WRITE_BYTES, true);
  test(true, 200, false, BulkTransport::BODY_WRITE_BYTES + 1, false);
  test(false, 200, false, 3, false);
  test(true, 200, false, -1, false);
  test(true, 200, false, 0, false);
  test(true, 200, true, 3, false);
  for (auto status: {204u, 205u, 304u}) test(true, status, false, 3, false);
}

KJ_TEST("whole HTTP reply only when both bytes and write window are immediately available") {
  using namespace coworkerd::native;
  kj::EventLoop loop;
  kj::WaitScope ws(loop);
  struct Reply final: WireReply::Server {
    uint whole = 0, starts = 0, writes = 0, cancels = 0;
    kj::Maybe<kj::Own<kj::PromiseFulfiller<void>>> pending;
    kj::Promise<void> deliverFixed(DeliverFixedContext context) override {
      ++whole;
      auto params = context.getParams();
      KJ_ASSERT(params.getResponse().getStatusCode() == 201);
      KJ_ASSERT(params.getResponse().getBodySize().getFixed() == 3);
      KJ_ASSERT(params.getBytes().asChars() == "abc"_kj.asArray());
      auto writing = kj::newPromiseAndFulfiller<void>();
      pending = kj::mv(writing.fulfiller);
      return writing.promise.attach(kj::defer([this] { pending = kj::none; }));
    }
    kj::Promise<void> cancelFixed(CancelFixedContext) override {
      ++cancels;
      KJ_ASSERT_NONNULL(pending)->reject(KJ_EXCEPTION(DISCONNECTED, "canceled"));
      return kj::READY_NOW;
    }
    kj::Promise<void> startFixed(StartFixedContext context) override {
      ++starts;
      context.getResults().setReceipt(kj::heap<MessageReceipt::Server>());
      return kj::READY_NOW;
    }
    kj::Promise<void> writeFixed(WriteFixedContext) override {
      ++writes;
      return kj::READY_NOW;
    }
  };
  for (auto mode: {"complete"_kj, "cancel"_kj, "late"_kj, "split"_kj, "blocked"_kj}) {
    auto transport = std::make_shared<BulkTransport>(kj::none,
        [](size_t bytes, bool) -> kj::Own<void> { return kj::heap<size_t>(bytes); });
    auto target = kj::heap<Reply>();
    auto& seen = *target;
    WireReply::Client client = kj::mv(target);
    kj::HttpHeaderTable table;
    kj::HttpHeaders headers(table);
    kj::Vector<kj::Own<void>> full;
    if (mode == "blocked"_kj) {
      for (;;) {
        KJ_IF_SOME(c, transport->tryReserveBodyChunk(3)) { full.add(kj::mv(c)); }
        else break;
      }
    }
    {
      BodyOutput body(kj::cp(client), 201, "Created", headers, 3, transport);
      if (mode == "late"_kj) {
        kj::Promise<void> idle = kj::NEVER_DONE;
        KJ_EXPECT(!idle.poll(ws) && seen.starts == 1);
      }
      auto write = body.write(mode == "split"_kj ? "a"_kj.asBytes() : "abc"_kj.asBytes());
      if (mode == "complete"_kj || mode == "cancel"_kj) {
        KJ_EXPECT(!write.poll(ws) && seen.whole == 1 && seen.starts == 0);
        KJ_EXPECT(transport->writeCredits().senders == 1);
        if (mode == "complete"_kj) {
          KJ_ASSERT_NONNULL(seen.pending)->fulfill();
          write.wait(ws);
          body.end().wait(ws);
        }
      } else {
        if (mode == "blocked"_kj) {
          KJ_EXPECT(!write.poll(ws) && seen.starts == 1 && seen.writes == 0);
          full.clear();
        }
        write.wait(ws);
        if (mode == "split"_kj) body.write("bc"_kj.asBytes()).wait(ws);
        body.end().wait(ws);
        KJ_EXPECT(seen.whole == 0 && seen.starts == 1 && seen.writes == (mode == "split"_kj ? 2 : 1));
      }
    }
    kj::Promise<void> idle = kj::NEVER_DONE;
    KJ_EXPECT(!idle.poll(ws) && seen.pending == kj::none && seen.cancels == uint(mode == "cancel"_kj));
    KJ_EXPECT(transport->writeCredits().senders == 0);
  }
}

KJ_TEST("native WebSocket delivery unlinks the old receipt and disconnect releases partial messages") {
  using namespace coworkerd::native;
  kj::EventLoop loop;
  kj::WaitScope ws(loop);
  size_t reserved = 0;
  auto inbox = std::make_shared<SocketInbox>();
  auto transport = std::make_shared<BulkTransport>(kj::none,
      [&](size_t bytes, bool outgoing) -> kj::Own<void> {
    KJ_ASSERT(!outgoing);
    reserved += bytes;
    return kj::heap<size_t>(bytes).attach(kj::defer([&, bytes] { reserved -= bytes; }));
  });
  WireSocket::Client socket = kj::heap<SocketReceiver>(inbox, transport);
  auto start = [&](uint64_t sequence, uint32_t bytes) {
    auto req = socket.startMessageRequest();
    req.setSequence(sequence);
    req.setBytes(bytes);
    return req.send();
  };
  auto read = inbox->read(10);
  auto first = start(1, 0).wait(ws);
  first.getBody().endRequest().send().wait(ws);
  read.wait(ws);
  KJ_EXPECT(reserved == 0);
  auto second = start(2, 8192).wait(ws);
  auto charge = reserved;
  KJ_EXPECT(charge >= 8192);
  first.getReceipt().abortRequest().send().wait(ws);
  KJ_EXPECT(reserved == charge);
  KJ_EXPECT_THROW_MESSAGE("did not finish", start(3, 1).wait(ws));
  inbox->end();
  KJ_EXPECT(reserved == 0);
  KJ_EXPECT_THROW_MESSAGE("disconnected", start(3, 1).wait(ws));
  KJ_EXPECT_THROW_MESSAGE("incomplete", second.getBody().endRequest().send().wait(ws));
  second.getReceipt().abortRequest().send().wait(ws);
  KJ_EXPECT(reserved == 0);
}

KJ_TEST("direct WebSocket reservations have one owner unless they wait for the wire") {
  using namespace coworkerd::native;
  kj::EventLoop loop;
  kj::WaitScope ws(loop);
  size_t charged = 0, owners = 0;
  BulkTransport transport(kj::none, [&](size_t bytes, bool outgoing) -> kj::Own<void> {
    KJ_ASSERT(outgoing);
    charged += bytes;
    ++owners;
    return kj::heap<size_t>(bytes).attach(kj::defer([&, bytes] {
      charged -= bytes;
      --owners;
    }));
  });
  constexpr size_t size = BulkTransport::FRAGMENT_BYTES;
  {
    auto small = transport.tryReserveSmallMessage(size);
    KJ_ASSERT(small != kj::none);
    KJ_EXPECT(owners == 1);
    KJ_EXPECT(charged == 2 * size + (16 << 10) + 4096);
    KJ_EXPECT(transport.writeCredits().bytes == size + 4096);
  }
  KJ_EXPECT(charged == 0 && owners == 0 && transport.writeCredits().senders == 0);
  kj::Vector<kj::Own<void>> busy;
  for (;;) {
    auto write = transport.tryReserveSmallMessage(size);
    if (write == kj::none) break;
    busy.add(kj::mv(KJ_ASSERT_NONNULL(write)));
  }
  KJ_ASSERT(busy.size() != 0);
  auto before = charged;
  {
    auto waiting = transport.reserveOutgoingMessage(size);
    KJ_EXPECT(!waiting.poll(ws));
    KJ_EXPECT(owners == busy.size() + 1 && charged == before + size + (16 << 10));
  }
  KJ_EXPECT(charged == before && owners == busy.size());
  auto waiting = transport.reserveOutgoingMessage(size);
  KJ_EXPECT(!waiting.poll(ws));
  busy.clear();
  auto released = waiting.wait(ws);
  KJ_EXPECT(charged == 2 * size + (16 << 10) + 4096);
  released = nullptr;
  KJ_EXPECT(charged == 0 && owners == 0 && transport.writeCredits().senders == 0);
}

KJ_TEST("accepted WebSocket data keeps its receiver charge until dispatch or cancellation") {
  using namespace coworkerd::native;
  kj::EventLoop loop;
  kj::WaitScope ws(loop);
  for (bool cancel: {false, true}) {
    SocketInbox inbox;
    bool held = true;
    bool called = false;
    auto terminal = inbox.subscribe(8, [&](kj::WebSocket::Message) -> kj::Promise<bool> {
      KJ_EXPECT(!held);
      called = true;
      return false;
    });
    auto received = inbox.deliver(kj::str("data"),
        kj::heap<int>(0).attach(kj::defer([&] { held = false; })));
    KJ_EXPECT(held && !called);
    if (cancel) terminal = nullptr;
    else terminal.wait(ws);
    received.wait(ws);
    KJ_EXPECT(!held && called == !cancel);
  }
}

KJ_TEST("a subscribed socket acknowledges acceptance and cancels only an unaccepted frame") {
  using namespace coworkerd::native;
  kj::EventLoop loop;
  kj::WaitScope ws(loop);
  size_t charged = 0;
  auto inbox = std::make_shared<SocketInbox>();
  auto transport = std::make_shared<BulkTransport>(kj::none,
      [&](size_t bytes, bool outgoing) -> kj::Own<void> {
    KJ_ASSERT(!outgoing);
    charged += bytes;
    return kj::heap<size_t>(bytes).attach(kj::defer([&, bytes] { charged -= bytes; }));
  });
  WireSocket::Client socket = kj::heap<SocketReceiver>(inbox, transport);
  auto gate = kj::newPromiseAndFulfiller<bool>();
  uint calls = 0;
  auto terminal = inbox->subscribe(8, [&](kj::WebSocket::Message message) -> kj::Promise<bool> {
    if (++calls == 1) {
      KJ_EXPECT(message.get<kj::String>() == "one");
      return kj::mv(gate.promise);
    }
    KJ_EXPECT(message.is<kj::WebSocket::Close>());
    return false;
  });
  auto send = [&](uint64_t sequence) {
    auto request = socket.deliverRequest();
    request.setSequence(sequence);
    request.setText(true);
    request.setData("one"_kj.asBytes());
    return request.sendIgnoringResult();
  };
  auto cancel = [&](uint64_t sequence) {
    auto request = socket.cancelDeliveryRequest();
    request.setSequence(sequence);
    request.sendIgnoringResult().wait(ws);
  };
  send(1).wait(ws);
  KJ_EXPECT(!terminal.poll(ws) && calls == 1 && charged == 0);
  auto next = send(2);
  KJ_EXPECT(!next.poll(ws) && charged > 0);
  cancel(1);
  KJ_EXPECT(!next.poll(ws) && calls == 1);
  cancel(2);
  KJ_EXPECT_THROW_MESSAGE("canceled", next.wait(ws));
  KJ_EXPECT(charged == 0);
  auto close = socket.closeRequest().sendIgnoringResult();
  KJ_EXPECT(!close.poll(ws));
  gate.fulfiller->fulfill(true);
  close.wait(ws);
  terminal.wait(ws);
  KJ_EXPECT(calls == 2 && charged == 0);
}

KJ_TEST("direct native WebSocket delivery shares ordering with fragmented messages") {
  using namespace coworkerd::native;
  kj::EventLoop loop;
  kj::WaitScope ws(loop);
  size_t reserved = 0;
  auto inbox = std::make_shared<SocketInbox>();
  auto transport = std::make_shared<BulkTransport>(kj::none,
      [&](size_t bytes, bool outgoing) -> kj::Own<void> {
    KJ_ASSERT(!outgoing);
    reserved += bytes;
    return kj::heap<size_t>(bytes).attach(kj::defer([&, bytes] { reserved -= bytes; }));
  });
  WireSocket::Client socket = kj::heap<SocketReceiver>(inbox, transport);
  auto direct = [&](uint64_t seq, uint32_t size, bool text = false) {
    auto req = socket.deliverRequest();
    req.setSequence(seq);
    req.setText(text);
    auto data = req.initData(size);
    if (size) data[size - 1] = 42;
    return req.send();
  };
  auto cancel = [&](uint64_t seq) {
    auto req = socket.cancelDeliveryRequest();
    req.setSequence(seq);
    req.send().wait(ws);
  };
  KJ_EXPECT_THROW_MESSAGE("oversized", direct(1, 8193).wait(ws));
  KJ_EXPECT_THROW_MESSAGE("sequence", direct(2, 1).wait(ws));
  auto pending = direct(1, 8192);
  KJ_EXPECT(!pending.poll(ws) && reserved > 0);
  KJ_EXPECT_THROW_MESSAGE("did not finish", direct(2, 1).wait(ws));
  KJ_EXPECT_THROW_MESSAGE("overtook", socket.closeRequest().send().wait(ws));
  auto value = inbox->read(8192).wait(ws);
  KJ_EXPECT(value.get<kj::Array<kj::byte>>()[8191] == 42);
  pending.wait(ws);
  KJ_EXPECT(reserved == 0);
  auto large = socket.startMessageRequest();
  large.setSequence(2);
  large.setBytes(0);
  auto body = large.send().wait(ws);
  KJ_EXPECT_THROW_MESSAGE("did not finish", direct(3, 0).wait(ws));
  auto read = inbox->read(1);
  body.getBody().endRequest().send().wait(ws);
  read.wait(ws);
  auto zero = direct(3, 0, true);
  cancel(1);
  KJ_EXPECT(!zero.poll(ws));
  KJ_EXPECT(inbox->read(0).wait(ws).get<kj::String>().size() == 0);
  zero.wait(ws);
  auto blocked = direct(4, 7);
  KJ_EXPECT(!blocked.poll(ws));
  cancel(3);
  KJ_EXPECT(!blocked.poll(ws) && reserved > 0);
  cancel(4);
  KJ_EXPECT_THROW_MESSAGE("canceled", blocked.wait(ws));
  KJ_EXPECT(reserved == 0);
  inbox->end();
  KJ_EXPECT_THROW_MESSAGE("disconnected", direct(5, 0).wait(ws));
}

KJ_TEST("complete native WebSocket messages are ordered, bounded and abortable while blocked") {
  using namespace coworkerd::native;
  kj::EventLoop loop;
  kj::WaitScope ws(loop);
  size_t reserved = 0;
  auto inbox = std::make_shared<SocketInbox>();
  auto transport = std::make_shared<BulkTransport>(kj::none,
      [&](size_t bytes, bool outgoing) -> kj::Own<void> {
    KJ_ASSERT(!outgoing);
    reserved += bytes;
    return kj::heap<size_t>(bytes).attach(kj::defer([&, bytes] { reserved -= bytes; }));
  });
  WireSocket::Client socket = kj::heap<SocketReceiver>(inbox, transport);
  auto send = [&](uint64_t seq, uint32_t count, uint32_t declared, bool text = false) {
    auto req = socket.startMessageRequest();
    req.setSequence(seq);
    req.setBytes(declared);
    req.setText(text);
    auto data = req.initComplete(count);
    if (count) data[count - 1] = 42;
    return req.send();
  };
  KJ_EXPECT_THROW_MESSAGE("invalid complete", send(1, 1, 3).wait(ws));
  KJ_EXPECT_THROW_MESSAGE("invalid complete", send(1, 8193, 8193).wait(ws));
  KJ_EXPECT(reserved == 0);
  auto slow = send(1, 8192, 8192);
  KJ_EXPECT(!slow.poll(ws) && reserved >= 8192);
  auto stale = slow.getReceipt();
  KJ_EXPECT_THROW_MESSAGE("did not finish", send(2, 1, 1).wait(ws));
  auto first = inbox->read(8192).wait(ws);
  auto result = slow.wait(ws);
  KJ_EXPECT(result.getDelivered() && !result.hasBody() && result.hasReceipt() &&
      first.get<kj::Array<kj::byte>>()[8191] == 42 && reserved == 0);
  KJ_EXPECT_THROW_MESSAGE("sequence", send(1, 1, 1).wait(ws));
  auto empty = send(2, 0, 0, true);
  KJ_EXPECT(!empty.poll(ws) && reserved > 0);
  stale.abortRequest().send().wait(ws);
  KJ_EXPECT(reserved > 0);
  KJ_EXPECT(inbox->read(1).wait(ws).get<kj::String>().size() == 0);
  KJ_EXPECT(empty.wait(ws).getDelivered() && reserved == 0);
  auto blocked = send(3, 1, 1);
  KJ_EXPECT(!blocked.poll(ws) && reserved > 0);
  blocked.getReceipt().abortRequest().send().wait(ws);
  KJ_EXPECT_THROW_MESSAGE("canceled", blocked.wait(ws));
  KJ_EXPECT(reserved == 0);
}

KJ_TEST("native WebSocket rendezvous preserves ordering, backpressure and cancellation") {
  kj::EventLoop loop;
  kj::WaitScope ws(loop);
  coworkerd::native::SocketInbox input;
  {
    auto cancelled = input.read(1);
    KJ_EXPECT(!cancelled.poll(ws));
  }
  auto early = input.deliver(kj::str("first"));
  KJ_EXPECT(!early.poll(ws));
  KJ_EXPECT(input.read(5).wait(ws).get<kj::String>() == "first");
  early.wait(ws);
  {
    auto cancelled = input.deliver(kj::str("dropped"));
    KJ_EXPECT(!cancelled.poll(ws));
  }
  auto pending = input.read(3);
  KJ_EXPECT(!pending.poll(ws));
  auto bytes = kj::heapArray<kj::byte>(3);
  bytes[0] = 4;
  bytes[1] = 0;
  bytes[2] = 255;
  input.deliver(kj::mv(bytes)).wait(ws);
  auto frame = pending.wait(ws);
  auto& data = frame.get<kj::Array<kj::byte>>();
  KJ_ASSERT(data.size() == 3);
  KJ_EXPECT(data[0] == 4 && data[1] == 0 && data[2] == 255);
  KJ_EXPECT(input.received == 8);
  auto rejected = input.read(1);
  KJ_EXPECT_THROW_MESSAGE("message too large", input.deliver(kj::str("no")).wait(ws));
  KJ_EXPECT_THROW_MESSAGE("message too large", rejected.wait(ws));
  auto close = input.deliver(kj::WebSocket::Close{1001, kj::str("bye")});
  auto end = input.read(4).wait(ws);
  KJ_EXPECT(end.get<kj::WebSocket::Close>().code == 1001);
  close.wait(ws);
  auto last = input.read(1);
  input.end();
  input.end();
  KJ_EXPECT_THROW_MESSAGE("disconnected", last.wait(ws));
  KJ_EXPECT_THROW_MESSAGE("disconnected", input.read(1).wait(ws));
  KJ_EXPECT_THROW_MESSAGE("disconnected", input.deliver(kj::str("late")).wait(ws));
  coworkerd::native::SocketInbox blocked;
  auto write = blocked.deliver(kj::str("waiting"));
  blocked.end();
  KJ_EXPECT_THROW_MESSAGE("disconnected", write.wait(ws));
}

KJ_TEST("an ordinary WebSocket subscribes once and schedules only complete messages") {
  kj::EventLoop loop;
  kj::WaitScope ws(loop);
  using Message = kj::WebSocket::Message;
  coworkerd::native::SocketInbox inbox;
  auto gate = kj::newPromiseAndFulfiller<bool>();
  uint calls = 0;
  auto early = inbox.deliver(kj::str("first"));
  KJ_EXPECT(!early.poll(ws));
  auto terminal = inbox.subscribe(5, [&](Message message) -> kj::Promise<bool> {
    if (++calls == 1) {
      KJ_EXPECT(message.get<kj::String>() == "first");
      return kj::mv(gate.promise);
    }
    KJ_EXPECT(calls == 2);
    KJ_EXPECT(message.get<kj::WebSocket::Close>().code == 1000);
    return false;
  });
  KJ_EXPECT(calls == 0);
  early.wait(ws);
  KJ_EXPECT(!terminal.poll(ws));
  KJ_EXPECT(calls == 1);
  auto close = inbox.deliver(kj::WebSocket::Close{1000, kj::str("ok")});
  KJ_EXPECT(!close.poll(ws));
  KJ_EXPECT(calls == 1);
  gate.fulfiller->fulfill(true);
  close.wait(ws);
  inbox.end();
  terminal.wait(ws);
  KJ_EXPECT(calls == 2);
  KJ_EXPECT_THROW_MESSAGE("disconnected", inbox.deliver(kj::str("late")).wait(ws));
}

KJ_TEST("canceling event delivery unlinks the listener and any blocked sender") {
  kj::EventLoop loop;
  kj::WaitScope ws(loop);
  using Message = kj::WebSocket::Message;
  coworkerd::native::SocketInbox inbox;
  auto gate = kj::newPromiseAndFulfiller<bool>();
  kj::Promise<void> queued = nullptr;
  uint calls = 0;
  {
    auto subscription = inbox.subscribe(5, [&](Message message) {
      ++calls;
      return kj::mv(gate.promise);
    });
    KJ_EXPECT_THROW_MESSAGE("overlapping", inbox.read(1).wait(ws));
    inbox.deliver(kj::str("A")).wait(ws);
    queued = inbox.deliver(kj::str("B"));
    KJ_EXPECT(!queued.poll(ws));
    KJ_EXPECT(calls == 1);
  }
  KJ_EXPECT(!gate.fulfiller->isWaiting());
  KJ_EXPECT_THROW_MESSAGE("disconnected", queued.wait(ws));
  KJ_EXPECT(calls == 1);
}

KJ_TEST("event listener failure and message limits retire a native subscription once") {
  kj::EventLoop loop;
  kj::WaitScope ws(loop);
  using Message = kj::WebSocket::Message;
  auto fail = [](Message) -> kj::Promise<bool> {
    return KJ_EXCEPTION(FAILED, "listener failed");
  };
  coworkerd::native::SocketInbox first;
  auto terminal = first.subscribe(0, fail);
  first.deliver(kj::str("")).wait(ws);
  KJ_EXPECT_THROW_MESSAGE("listener failed", terminal.wait(ws));
  coworkerd::native::SocketInbox second;
  auto limited = second.subscribe(1, fail);
  KJ_EXPECT_THROW_MESSAGE("message too large", second.deliver(kj::str("no")).wait(ws));
  KJ_EXPECT_THROW_MESSAGE("message too large", limited.wait(ws));
  coworkerd::native::SocketInbox third;
  auto idle = third.subscribe(1, fail);
  third.end();
  third.end();
  KJ_EXPECT_THROW_MESSAGE("disconnected", idle.wait(ws));
}

KJ_TEST("execution cancellation follows the first owner, attempt or session to disconnect") {
  kj::EventLoop loop;
  kj::WaitScope ws(loop);
  auto session = std::make_shared<ExecutionAbort>();
  auto first = std::make_shared<ExecutionAbort>();
  auto next = std::make_shared<ExecutionAbort>();
  auto owner = std::make_shared<ExecutionAbort>();
  auto a = kj::refcounted<ExecutionRevocation>(session, first);
  auto b = kj::refcounted<ExecutionRevocation>(session, next);
  { auto abandoned = a->whenRevoked(owner); }
  auto socket = a->whenRevoked(owner);
  auto request = a->whenRevoked();
  auto neighbor = b->whenRevoked();
  auto second = b->whenRevoked();
  KJ_EXPECT(!socket.poll(ws) && !request.poll(ws) && !neighbor.poll(ws));
  owner->cancel(KJ_EXCEPTION(DISCONNECTED, "endpoint gone"));
  KJ_EXPECT(!request.poll(ws) && !neighbor.poll(ws));
  first->cancel(KJ_EXCEPTION(DISCONNECTED, "attempt gone"));
  first->cancel(KJ_EXCEPTION(FAILED, "too late"));
  KJ_EXPECT_THROW_MESSAGE("endpoint gone", socket.wait(ws));
  KJ_EXPECT_THROW_MESSAGE("attempt gone", request.wait(ws));
  KJ_EXPECT_THROW_MESSAGE("attempt gone", a->whenRevoked().wait(ws));
  KJ_EXPECT(!neighbor.poll(ws));
  b = nullptr;
  std::weak_ptr<ExecutionAbort> retired = next;
  next.reset();
  KJ_EXPECT(retired.expired());
  KJ_EXPECT(!neighbor.poll(ws) && !second.poll(ws));
  session->cancel(KJ_EXCEPTION(DISCONNECTED, "session gone"));
  KJ_EXPECT_THROW_MESSAGE("session gone", neighbor.wait(ws));
  KJ_EXPECT_THROW_MESSAGE("session gone", second.wait(ws));
  KJ_EXPECT_THROW_MESSAGE("session gone",
      ExecutionAbort::watch(std::make_shared<ExecutionAbort>(), session).wait(ws));
}

KJ_TEST("ordinary attempts reuse an earlier linger check without delaying forced wakeups") {
  ThreadedServer server{1, "", "", -1, {}, {}, &initializeV8()};
  ThreadedServer::OrdinaryOwner owner("route/1");
  int pair[2];
  KJ_SYSCALL(socketpair(AF_UNIX, SOCK_STREAM | SOCK_CLOEXEC | SOCK_NONBLOCK, 0, pair));
  owner.notify = kj::AutoCloseFd(pair[0]);
  owner.mailbox = kj::AutoCloseFd(pair[1]);
  owner.loaded = true;
  std::lock_guard lock(owner.mailboxMutex);
  auto settle = [&](uint64_t now, bool expectWake) {
    server.claimOrdinaryAttemptLocked(owner);
    server.settleOrdinaryAttemptLocked(owner, now);
    KJ_EXPECT(owner.quietLocked() && owner.idleSince == now);
    char byte;
    if (expectWake) KJ_EXPECT(recv(owner.mailbox.get(), &byte, 1, MSG_DONTWAIT) == 1);
    KJ_EXPECT(recv(owner.mailbox.get(), &byte, 1, MSG_DONTWAIT) == -1 && errno == EAGAIN);
  };
  settle(100, true);  // No timer during the preceding busy wait.
  owner.lingerCheckAt = 200;
  settle(101, false);
  settle(199, false);
  KJ_EXPECT(owner.lingerCheckAt == 200);
  settle(200, true);  // The old timer is due but the loop hasn't rechecked.
  settle(201, true);
  owner.lingerCheckAt = 300;
  owner.pendingLogFlushes = 1;
  settle(202, true);
  owner.pendingLogFlushes = 0;
  owner.shrinking = true;
  settle(203, true);
  owner.shrinking = false;
  owner.detaching = true;
  settle(204, true);
  owner.detaching = false;
  owner.loaded = false;
  settle(205, true);
  KJ_EXPECT(owner.detaching);
}

KJ_TEST("an ordinary WebSocket releases its copy after the last of the socket and execution") {
  for (bool socketFirst: {true, false}) {
    ThreadedServer::OrdinaryOwner owner("endpoint");
    int pair[2];
    KJ_SYSCALL(socketpair(AF_UNIX, SOCK_STREAM | SOCK_CLOEXEC | SOCK_NONBLOCK, 0, pair));
    owner.notify = kj::AutoCloseFd(pair[0]);
    owner.mailbox = kj::AutoCloseFd(pair[1]);
    owner.inFlight = 1;
    auto slot = std::make_shared<Slot>();
    std::weak_ptr<Slot> alive = slot;
    auto execution = owner.retainEndpoint(std::move(slot));
    auto socket = execution;
    KJ_EXPECT(owner.inFlight == 0 && owner.retainedEndpoints == 1 && !owner.quietLocked());
    KJ_EXPECT_THROW_RECOVERABLE_MESSAGE("no active ordinary invocation",
        owner.retainEndpoint(std::make_shared<Slot>()));
    (socketFirst ? socket : execution).reset();
    KJ_EXPECT(!alive.expired() && !owner.quietLocked());
    char byte;
    KJ_EXPECT(recv(owner.mailbox.get(), &byte, 1, MSG_DONTWAIT) == -1 && errno == EAGAIN);
    (socketFirst ? execution : socket).reset();
    KJ_EXPECT(alive.expired() && owner.retainedEndpoints == 0 && owner.quietLocked());
    KJ_EXPECT(recv(owner.mailbox.get(), &byte, 1, MSG_DONTWAIT) == 1);
    KJ_EXPECT(recv(owner.mailbox.get(), &byte, 1, MSG_DONTWAIT) == -1 && errno == EAGAIN);
  }
}

KJ_TEST("passive accounting token is released once by its last reference or either cancellation") {
  class Token final: public threaded::rpc::NativeLeaseControl::Server {
  public:
    explicit Token(uint& count): count(count) {}
    ~Token() noexcept(false) { ++count; }
  private:
    uint& count;
  };
  ThreadState state;
  auto& wait = state.io.waitScope;
  enum Scenario { DROP, SESSION, ATTEMPT, BEFORE };
  for (auto scenario: {DROP, SESSION, ATTEMPT, BEFORE}) {
    uint count = 0;
    auto session = std::make_shared<ExecutionAbort>();
    auto attempt = std::make_shared<ExecutionAbort>();
    if (scenario == BEFORE) attempt->cancel(KJ_EXCEPTION(DISCONNECTED, "already canceled"));
    BudgetLifetime owner = std::make_shared<PassiveBudget>(
        state, capnp::Capability::Client(kj::heap<Token>(count)), attempt, session);
    auto background = owner;
    owner.reset();
    KJ_EXPECT(count == 0);
    if (scenario == DROP) background.reset();
    if (scenario == SESSION) session->cancel(KJ_EXCEPTION(DISCONNECTED, "session dropped"));
    attempt->cancel(KJ_EXCEPTION(DISCONNECTED, "canceled"));
    session->cancel(KJ_EXCEPTION(DISCONNECTED, "closed"));
    if (!state.tasks.isEmpty()) state.tasks.onEmpty().wait(wait);
    KJ_EXPECT(count == 1);
    background.reset();
    KJ_EXPECT(count == 1);
  }
}

KJ_TEST("WebSocket adoption settles once across receipt loss, owner release and session loss") {
  using Lease = threaded::rpc::NativeLeaseControl;
  using End = Lease::SocketEnd;
  struct Record {
    kj::Maybe<Lease::SocketOwner::Client> owner;
    kj::PromiseFulfillerPair<void> receipt = kj::newPromiseAndFulfiller<void>();
    kj::PromiseFulfillerPair<void> notification = kj::newPromiseAndFulfiller<void>();
    kj::PromiseFulfillerPair<void> ack = kj::newPromiseAndFulfiller<void>();
    kj::PromiseFulfillerPair<void> settled = kj::newPromiseAndFulfiller<void>();
    uint offers = 0, ends = 0, releases = 0;
    End result = End::FAILED;
  };
  struct Receiver final: Lease::Server {
    explicit Receiver(Record& record): record(record) {}
    kj::Promise<void> adoptWebSocket(AdoptWebSocketContext context) override {
      ++record.offers;
      record.owner = context.getParams().getOwner();
      context.releaseParams();
      context.getResults().setAccepted(true);
      co_await kj::mv(record.receipt.promise);
    }
    kj::Promise<void> finishWebSocket(FinishWebSocketContext context) override {
      ++record.ends;
      record.result = context.getParams().getEnd();
      record.notification.fulfiller->fulfill();
      co_await kj::mv(record.ack.promise);
    }
    Record& record;
  };
  enum Scenario { CLOSED_BEFORE_REPLY, REPLY_LOST, SESSION_LOST, ATTEMPT_LOST, ENDPOINT_FAILED,
    CANCELED_BEFORE_REPLY, PEER_RELEASE, DELAYED_DRAIN, NORMAL };
  for (auto scenario:
      {CLOSED_BEFORE_REPLY, REPLY_LOST, SESSION_LOST, ATTEMPT_LOST, ENDPOINT_FAILED,
          CANCELED_BEFORE_REPLY, PEER_RELEASE, DELAYED_DRAIN, NORMAL}) {
    Record record;
    ThreadState state;
    auto& wait = state.io.waitScope;
    auto& timer = state.io.provider->getTimer();
    auto session = std::make_shared<ExecutionAbort>();
    auto attempt = std::make_shared<ExecutionAbort>();
    auto work = kj::heap<ExecutionAttemptResources>(state);
    auto attempts = std::make_shared<ExecutionAttemptRegistry>();
    work->registry = attempts;
    work->sequence = 27;
    auto& active = (*attempts)[27];
    active = std::make_shared<ExecutionAttemptRecord>("adoption");
    active->abort = attempt;
    work->start = active->start;
    std::weak_ptr<ExecutionStart> start = work->start;
    std::weak_ptr<ExecutionAttemptRecord> registered = active;
    auto& completion = *work->completion;
    ResourceBudget resources(128 * ResourceBudget::MiB, 1, 1);
    const auto base = resources.memoryReserved.load();
    const auto held = sizeof(ExecutionStart) + 34000;
    completion.ordinaryBytes = held;
    KJ_REQUIRE(resources.change(0, held, 0, 0));
    completion.ordinaryLease = Lease::Client(kj::heap<Receiver>(record));
    work->endpointRevocation = kj::refcounted<ExecutionRevocation>(session, attempt);
    completion.settle = [&] {
      resources.change(std::exchange(completion.ordinaryBytes, 0), 0, 0, 0);
      ++record.releases;
      record.settled.fulfiller->fulfill();
    };
    auto retention = kj::refcounted<DispatchExports>(kj::mv(work));
    auto endpoint = kj::newPromiseAndFulfiller<void>();
    auto background = kj::newPromiseAndFulfiller<void>();
    if (scenario == DELAYED_DRAIN) {
      // The JS endpoint queues its last drain only as the socket terminates.
      endpoint.promise = endpoint.promise.attach(kj::defer([&completion, &background] {
        completion.background.add(kj::mv(background.promise));
      }));
    }
    auto transfer = retention->transfer(kj::mv(endpoint.promise), resources, 32768);
    KJ_ASSERT(!transfer.poll(wait) && record.offers == 1 && record.owner != kj::none);
    KJ_EXPECT(record.releases == 0 && record.ends == 0);
    KJ_EXPECT(resources.memoryReserved.load() == base + held);
    if (scenario == REPLY_LOST) {
      record.receipt.fulfiller->reject(KJ_EXCEPTION(DISCONNECTED, "receipt lost"));
      KJ_EXPECT_THROW_MESSAGE("receipt lost", transfer.wait(wait));
      KJ_EXPECT(resources.memoryReserved.load() == base + held);
      retention = nullptr;
      KJ_EXPECT(!endpoint.fulfiller->isWaiting());
    } else {
      if (scenario == CLOSED_BEFORE_REPLY) record.owner = kj::none;
      if (scenario == CANCELED_BEFORE_REPLY) attempt->cancel(KJ_EXCEPTION(DISCONNECTED, "early cancel"));
      record.receipt.fulfiller->fulfill();
      timer.timeoutAfter(2 * kj::SECONDS, kj::mv(transfer)).wait(wait);
      KJ_EXPECT(resources.memoryReserved.load() == base + held - 32768);
      // An actual RPC export can outlive both the HTTP owner and the terminal
      // receipt. Other cases must settle without a surviving membrane.
      kj::Own<DispatchExports> exported;
      if (scenario == NORMAL) exported = kj::addRef(*retention);
      KJ_EXPECT(!start.expired() && !registered.expired() && attempts->size() == 1);
      retention = nullptr;
      if (scenario != NORMAL) {
        KJ_EXPECT(start.expired() && registered.expired() && attempts->empty(),
            "an independent socket retained its HTTP registration");
      }
      if (scenario != CLOSED_BEFORE_REPLY && scenario != CANCELED_BEFORE_REPLY) {
        KJ_EXPECT(!record.notification.promise.poll(wait));
        KJ_EXPECT(record.ends == 0 && record.releases == 0 && endpoint.fulfiller->isWaiting());
      }
      if (scenario == NORMAL || scenario == DELAYED_DRAIN) endpoint.fulfiller->fulfill();
      if (scenario == PEER_RELEASE) record.owner = kj::none;
      if (scenario == ENDPOINT_FAILED) endpoint.fulfiller->reject(KJ_EXCEPTION(FAILED, "listener failed"));
      if (scenario == ATTEMPT_LOST) attempt->cancel(KJ_EXCEPTION(DISCONNECTED, "attempt lost"));
      if (scenario == SESSION_LOST) session->cancel(KJ_EXCEPTION(DISCONNECTED, "session lost"));
      timer.timeoutAfter(2 * kj::SECONDS, kj::mv(record.notification.promise)).wait(wait);
      KJ_EXPECT(record.ends == 1 && record.releases == 0);
      auto expected = (scenario == NORMAL || scenario == DELAYED_DRAIN) ? End::COMPLETED
          : scenario == ENDPOINT_FAILED ? End::FAILED
                                        : End::DISCONNECTED;
      KJ_EXPECT(record.result == expected);
      // Race every remaining cancellation source against the terminal receipt.
      record.owner = kj::none;
      attempt->cancel(KJ_EXCEPTION(DISCONNECTED, "attempt ended"));
      session->cancel(KJ_EXCEPTION(DISCONNECTED, "session ended"));
      KJ_EXPECT(!record.settled.promise.poll(wait));
      if (scenario == SESSION_LOST) {
        record.ack.fulfiller->reject(KJ_EXCEPTION(DISCONNECTED, "terminal reply lost"));
      } else {
        record.ack.fulfiller->fulfill();
      }
      if (scenario == NORMAL) {
        KJ_EXPECT(!record.settled.promise.poll(wait) && record.releases == 0);
        exported = nullptr;
        KJ_EXPECT(start.expired() && registered.expired() && attempts->empty());
      }
      if (scenario == DELAYED_DRAIN) {
        KJ_EXPECT(!record.settled.promise.poll(wait) && record.releases == 0);
        KJ_EXPECT(background.fulfiller->isWaiting());
        background.fulfiller->fulfill();
      }
    }
    timer.timeoutAfter(2 * kj::SECONDS, kj::mv(record.settled.promise)).wait(wait);
    KJ_EXPECT(record.releases == 1 && record.offers == 1);
    KJ_EXPECT(start.expired() && registered.expired() && attempts->empty());
    KJ_EXPECT(resources.memoryReserved.load() == base);
    KJ_EXPECT(record.ends == (scenario == REPLY_LOST ? 0 : 1));
    KJ_EXPECT(!endpoint.fulfiller->isWaiting());
  }
}

KJ_TEST("native cancellation fences a prepared attempt before HTTP entry") {
  class Lease final: public threaded::rpc::NativeLeaseControl::Server {
  public:
    explicit Lease(kj::Own<kj::PromiseFulfiller<void>> released): released(kj::mv(released)) {}
    ~Lease() noexcept(false) { released->fulfill(); }
    kj::Promise<void> whenEnded(WhenEndedContext) override { return kj::NEVER_DONE; }
  private:
    kj::Own<kj::PromiseFulfiller<void>> released;
  };
  ThreadedServer server{1, "", "p0:1", -1, {}, {}, &initializeV8()};
  server.ready = true;
  server.ordinaryRssSampledAt = nowNs();
  server.ordinaryRssBytes = 1;
  JsonDoc descriptor(kj::str(R"({
    "invocationId":"cancel-before", "workerId":"tenant/worker", "versionId":"v1",
    "definitionHash":"fixture", "nativeNamespaces":[],
    "rootPlan":{"versionFingerprint":"fixture"},
    "rootSelection":{"durableObjectBindings":[]}
  })"));
  ThreadedServer::OrdinaryOwner owner(ordinaryRouteKey(descriptor.get()) + "/1");
  ThreadState state;
  state.ordinaryCopy = owner.key;
  owner.published = true;
  owner.loaded = true;
  owner.executionOwner = owner.generation = 1;
  owner.instance = 2;
  int pair[2];
  KJ_SYSCALL(socketpair(AF_UNIX, SOCK_STREAM | SOCK_CLOEXEC | SOCK_NONBLOCK, 0, pair));
  owner.notify = kj::AutoCloseFd(pair[0]);
  owner.mailbox = kj::AutoCloseFd(pair[1]);
  const ExecutionEndpoint endpoint{0, "fixture-epoch", 1, 1, 1, 1};
  threaded::rpc::NativeExecutionSession::Client session =
      kj::heap<RegisteredExecutionBootstrap>(server, state, &owner, endpoint,
          std::make_shared<ExecutionAbort>());
  auto makeAttempt = [&](auto builder, kj::StringPtr invocation) {
    endpoint.write(builder.initEndpoint());
    builder.setSequence(1);
    builder.setInvocationId(invocation);
  };
  auto& timer = state.io.provider->getTimer();
  auto& wait = state.io.waitScope;
  const auto before = server.resources->memoryReserved.load();
  auto released = kj::newPromiseAndFulfiller<void>();
  auto open = session.openRequest();
  makeAttempt(open.initAttempt(), "cancel-before");
  open.setCfBlobJson(descriptor.original);
  open.setLease(kj::heap<Lease>(kj::mv(released.fulfiller)));
  auto receipt = timer.timeoutAfter(5 * kj::SECONDS, open.send()).wait(wait);
  KJ_REQUIRE(receipt.getResult().isPrepared());
  KJ_EXPECT(owner.inFlight == 1);
  auto dispatcher = receipt.getResult().getPrepared().getDispatcher();
  auto cancel = [&](kj::StringPtr id) {
    auto request = session.cancelRequest();
    makeAttempt(request.initAttempt(), id);
    return timer.timeoutAfter(5 * kj::SECONDS, request.send()).wait(wait).getDisposition();
  };
  using Disposition = threaded::rpc::NativeExecutionCancelDisposition;
  KJ_EXPECT(cancel("another-invocation") == Disposition::UNKNOWN);
  KJ_EXPECT(owner.inFlight == 1);
  KJ_EXPECT(!released.promise.poll(wait), "a prepared, unentered attempt still needs cancellation");
  KJ_EXPECT(cancel("cancel-before") == Disposition::BEFORE_EXECUTION);
  try {
    (void)timer.timeoutAfter(5 * kj::SECONDS, dispatcher.getHttpServiceRequest().send()).wait(wait);
    KJ_FAIL_REQUIRE("the canceled attempt still grants an HTTP service");
  } catch (const kj::Exception& error) {
    KJ_EXPECT(error.getType() == kj::Exception::Type::DISCONNECTED, error);
  }
  timer.timeoutAfter(5 * kj::SECONDS, state.tasks.onEmpty()).wait(wait);
  KJ_EXPECT(owner.inFlight == 0 && owner.served == 1);
  KJ_EXPECT(server.resources->memoryReserved.load() == before);
  timer.timeoutAfter(5 * kj::SECONDS, kj::mv(released.promise)).wait(wait);
  KJ_EXPECT(cancel("cancel-before") == Disposition::UNKNOWN);

  // A typed grant is subject to the same fence before the first HTTP byte.
  // An earlier receipt on this session must not revoke the newer attempt.
  {
    auto dropped = kj::newPromiseAndFulfiller<void>();
    auto direct = session.openRequest();
    makeAttempt(direct.initAttempt(), "cancel-before");
    direct.getAttempt().setSequence(2);
    direct.setIngressHttp(true);
    direct.setCfBlobJson(descriptor.original);
    direct.setLease(kj::heap<Lease>(kj::mv(dropped.fulfiller)));
    auto response = timer.timeoutAfter(5 * kj::SECONDS, direct.send()).wait(wait);
    auto grant = response.getResult().getPrepared();
    KJ_REQUIRE(grant.hasHttp() && !grant.hasDispatcher());
    KJ_EXPECT(cancel("cancel-before") == Disposition::UNKNOWN);
    KJ_EXPECT(owner.inFlight == 1 && !dropped.promise.poll(wait));
    auto stop = session.cancelRequest();
    makeAttempt(stop.initAttempt(), "cancel-before");
    stop.getAttempt().setSequence(2);
    KJ_EXPECT(stop.send().wait(wait).getDisposition() == Disposition::BEFORE_EXECUTION);
    try {
      (void)timer.timeoutAfter(5 * kj::SECONDS, grant.getHttp().requestRequest().send()).wait(wait);
      KJ_FAIL_REQUIRE("a revoked HTTP grant still accepted a request");
    } catch (const kj::Exception& error) {
      KJ_EXPECT(error.getType() == kj::Exception::Type::DISCONNECTED, error);
    }
    timer.timeoutAfter(5 * kj::SECONDS, kj::mv(dropped.promise)).wait(wait);
    KJ_EXPECT(owner.inFlight == 0 && owner.served == 2);
    KJ_EXPECT(server.resources->memoryReserved.load() == before);
  }

  server.beginExecutionDrain();
  auto retiredOpen = session.openRequest();
  auto retiredAttempt = retiredOpen.initAttempt();
  makeAttempt(retiredAttempt, "cancel-before");
  retiredAttempt.setSequence(3);
  retiredOpen.setCfBlobJson(descriptor.original);
  auto retiredReceipt = timer.timeoutAfter(5 * kj::SECONDS, retiredOpen.send()).wait(wait);
  auto refused = retiredReceipt.getResult();
  KJ_REQUIRE(refused.isRefused());
  KJ_EXPECT(refused.getAttempt().getSequence() == 3);
  KJ_EXPECT(refused.getRefused().getReason() == threaded::rpc::NativeExecutionRefusal::RETIRING);
  KJ_EXPECT(owner.inFlight == 0 && server.resources->memoryReserved.load() == before);
}

KJ_TEST("an established durable open waits for copy reset without claiming an event") {
  using Admission = server::DurableAdmission;
  using Disposition = threaded::rpc::NativeExecutionCancelDisposition;
  using Refusal = threaded::rpc::NativeExecutionRefusal;
  using Action = server::DurablePressure::Action;
  ThreadedServer server{
    1, "", "d0:1", -1, kj::newInMemoryDirectory(kj::nullClock()), {}, &initializeV8()};
  server.ready = true;
  auto home = std::make_unique<ThreadedServer::Thread>();
  kj::AutoCloseFd homeWake(home->wake);
  home->homeId = 1;
  home->home.emplace();
  auto& pressure = home->home->pressure;
  server.durableHomes.emplace(1, std::move(home));
  ThreadState state;
  state.durableHome = 1;

  const auto namespaceId = digest("namespace"_kj.asBytes());
  const auto objectId = digest("object"_kj.asBytes());
  const Admission::Key key{namespaceId, objectId};
  const Admission::Open pin{1, 1, 1, 1, "definition", "Store"};
  auto& admission = *server.durableAdmission;
  const auto now = Admission::Clock::now();
  const auto deadline = now + std::chrono::seconds(3);
  auto initial = admission.queue(key, pin, 0, deadline, now).ticket;
  KJ_REQUIRE(initial.has_value());
  KJ_REQUIRE(admission.publishHome(initial->tree, 1));
  KJ_REQUIRE(admission.begin(*initial, 1, key, pin, now) == Admission::Delivery::ACCEPTED);
  KJ_REQUIRE(admission.beginReset(initial->tree, 1));
  state.durableRoots[initial->tree].resetting = true;
  KJ_REQUIRE(pressure.sample(true, true, false) == Action::CLOSE_PLACEMENT);
  KJ_REQUIRE(pressure.sample(true, true, false) == Action::RESET);

  const ExecutionEndpoint endpoint{0, "fixture-epoch", 1, 1, 1, 1};
  threaded::rpc::NativeExecutionSession::Client session = kj::heap<RegisteredExecutionBootstrap>(
      server, state, nullptr, endpoint, std::make_shared<ExecutionAbort>());
  auto setAttempt = [&](auto attempt, uint64_t sequence) {
    endpoint.write(attempt.initEndpoint());
    attempt.setSequence(sequence);
    attempt.setInvocationId("fixture-read");
  };
  auto open = [&](uint64_t sequence, uint64_t dataEpoch, uint64_t expiresNs) {
    auto request = session.openRequest();
    setAttempt(request.initAttempt(), sequence);
    request.setCfBlobJson(kj::str(R"({"invocationId":"fixture-read","durableTestRoute":{
        "namespaceId":")", namespaceId.c_str(), R"(","objectId":")", objectId.c_str(),
        R"(","uniqueKey":"fixture-key","storageId":")", objectId.c_str(),
        R"(","generation":"1","dataEpoch":")", dataEpoch,
        R"(","shardEpoch":"1","openId":"1","definition":"definition","className":"Store",
        "invocationId":"fixture-read","expiresMonotonicNs":")", expiresNs, "\"}}"));
    return request.send().dropPipeline();
  };
  auto& wait = state.io.waitScope;
  const auto expiresNs = nowNs() + 2'000'000'000;
  const auto before = admission.state();
  auto pending = open(1, 1, expiresNs);
  KJ_REQUIRE(!pending.poll(wait));
  KJ_EXPECT(state.durableReopenWaiters == 1);
  KJ_EXPECT(admission.state().active == before.active && admission.state().waiting == before.waiting);
  KJ_EXPECT(admission.state().reserved.memory > before.reserved.memory);
  KJ_EXPECT(admission.state().reserved.descriptors == before.reserved.descriptors);

  auto cancel = session.cancelRequest();
  setAttempt(cancel.initAttempt(), 1);
  KJ_EXPECT(cancel.send().wait(wait).getDisposition() == Disposition::BEFORE_EXECUTION);
  auto canceledReply = pending.wait(wait);
  KJ_REQUIRE(canceledReply.getResult().isRefused());
  KJ_EXPECT(canceledReply.getResult().getAttempt().getSequence() == 1);
  KJ_EXPECT(canceledReply.getResult().getAttempt().getInvocationId() == "fixture-read"_kj);
  KJ_EXPECT(canceledReply.getResult().getRefused().getReason() == Refusal::LEASE_EXPIRED);
  KJ_EXPECT(state.durableReopenWaiters == 0 && admission.state().reserved == before.reserved);

  auto staleReply = open(2, 2, expiresNs).wait(wait);
  KJ_REQUIRE(staleReply.getResult().isRefused());
  KJ_EXPECT(staleReply.getResult().getRefused().getReason() == Refusal::FENCED);
  auto expiredReply = open(3, 1, nowNs() - 1).wait(wait);
  KJ_REQUIRE(expiredReply.getResult().isRefused());
  KJ_EXPECT(expiredReply.getResult().getRefused().getReason() == Refusal::LEASE_EXPIRED);
  KJ_EXPECT(state.durableReopenWaiters == 0 && admission.state().reserved == before.reserved);

  auto duringClose = open(4, 1, expiresNs);
  KJ_REQUIRE(!duringClose.poll(wait));
  KJ_REQUIRE(state.durableReopenWaiters == 1);
  KJ_REQUIRE(admission.complete(*initial, 1));
  KJ_REQUIRE(admission.releaseTree(initial->tree, 1));
  state.durableRoots.erase(initial->tree);
  KJ_EXPECT(!duringClose.poll(wait));
  KJ_REQUIRE(state.durableCopyAvailability.has_value());

  // A different epoch may claim the object before this open wakes.
  auto replacementPin = pin;
  ++replacementPin.dataEpoch;
  auto replacement = admission.queue(key, replacementPin, 0, deadline, now).ticket;
  KJ_REQUIRE(replacement.has_value());
  KJ_REQUIRE(admission.publishHome(replacement->tree, 2));
  pressure.closed();
  state.durableCopyAvailability->notification.fulfiller->fulfill(true);
  state.durableCopyAvailability.reset();
  auto movedReply = duringClose.wait(wait);
  KJ_REQUIRE(movedReply.getResult().isRefused());
  KJ_EXPECT(movedReply.getResult().getAttempt().getSequence() == 4);
  KJ_EXPECT(movedReply.getResult().getRefused().getReason() == Refusal::FENCED);
  KJ_EXPECT(state.durableReopenWaiters == 0);
  KJ_EXPECT(admission.state().active == 0 && admission.state().waiting == 1);
  KJ_EXPECT(admission.cancel(*replacement) == Admission::Cancellation::RELEASED);
  KJ_REQUIRE(admission.stopIdleTree(replacement->tree, 2));
  KJ_REQUIRE(admission.releaseTree(replacement->tree, 2));
  KJ_EXPECT(admission.state().reserved == Admission::Resources{});
}

KJ_TEST("a durable session prepares its pending open on the same home after copy reset") {
  using Admission = server::DurableAdmission;
  using Action = server::DurablePressure::Action;
  ThreadedServer server{
    1, "", "d0:1", -1, kj::newInMemoryDirectory(kj::nullClock()), {}, &initializeV8()};
  server.ready = true;
  auto thread = std::make_unique<ThreadedServer::Thread>();
  kj::AutoCloseFd homeWake(thread->wake);
  thread->homeId = 1;
  thread->home.emplace();
  auto& home = *thread->home;
  home.warmDefinition = "same-definition";
  server.durableHomes.emplace(1, std::move(thread));
  ThreadState state;
  state.durableHome = 1;

  const auto namespaceId = digest("reset-namespace"_kj.asBytes());
  const auto objectId = digest("reset-object"_kj.asBytes());
  const Admission::Key key{namespaceId, objectId};
  const Admission::Open pin{1, 1, 1, 1, "same-definition", "Store"};
  auto& admission = *server.durableAdmission;
  const auto now = Admission::Clock::now();
  const auto previous = admission.queue(key, pin, 0, now + std::chrono::seconds(5), now).ticket;
  KJ_REQUIRE(previous.has_value());
  KJ_REQUIRE(admission.publishHome(previous->tree, 1));
  KJ_REQUIRE(admission.begin(*previous, 1, key, pin, now) == Admission::Delivery::ACCEPTED);
  KJ_REQUIRE(admission.beginReset(previous->tree, 1));
  state.durableRoots[previous->tree].resetting = true;
  KJ_REQUIRE(home.pressure.sample(true, true, false) == Action::CLOSE_PLACEMENT);
  KJ_REQUIRE(home.pressure.sample(true, true, false) == Action::RESET);

  const ExecutionEndpoint endpoint{0, "fixture-epoch", 1, 1, 1, 1};
  threaded::rpc::NativeExecutionSession::Client session = kj::heap<RegisteredExecutionBootstrap>(
      server, state, nullptr, endpoint, std::make_shared<ExecutionAbort>());
  constexpr auto source = R"(
    import { DurableObject } from 'cloudflare:workers';
    export class Store extends DurableObject {
      deliveries = 0;
      fetch() { return new Response('reopened:' + ++this.deliveries); }
    }
    export default { fetch() { return new Response('ok'); } };
  )"_kj;
  JsonDoc descriptor(kj::str(R"({"invocationId":"after-reset","workerId":"test/reopen","versionId":"v1","format":"v1",
      "mainModule":"index.js","compatibilityDate":"2026-11-01","memoryLimitMiB":128,"lease":{},
      "contentHash":")", digest(source.asBytes()).c_str(), R"(",
      "rootPlan":{"kind":"tenant","versionFingerprint":"same-definition"},
      "rootSelection":{"dispatchChecked":true,"namespaceId":")", namespaceId.c_str(), R"(","objectId":")",
      objectId.c_str(), R"(","dataEpoch":"1"},
      "durableTestRoute":{"namespaceId":")", namespaceId.c_str(), R"(","objectId":")", objectId.c_str(),
      R"(","storageId":")", objectId.c_str(), R"(","uniqueKey":"coworkerd-do-root-v1-)", namespaceId.c_str(),
      R"(","generation":"1","dataEpoch":"1","shardEpoch":"1","openId":"1","definition":"same-definition",
      "className":"Store","invocationId":"after-reset","expiresMonotonicNs":")", nowNs() + 5'000'000'000, "\"}}"));
  auto open = session.openRequest();
  auto attempt = open.initAttempt();
  endpoint.write(attempt.initEndpoint());
  attempt.setSequence(1);
  attempt.setInvocationId("after-reset");
  open.setCfBlobJson(descriptor.original);
  auto result = open.send().dropPipeline();
  auto& wait = state.io.waitScope;
  KJ_REQUIRE(!result.poll(wait));
  KJ_EXPECT(state.durableReopenWaiters == 1);
  KJ_EXPECT(admission.state().active == 1 && admission.state().waiting == 0);

  KJ_REQUIRE(admission.complete(*previous, 1));
  KJ_REQUIRE(admission.releaseTree(previous->tree, 1));
  state.durableRoots.erase(previous->tree);
  // Supply the normal compiled source locally. The controlled reset changes
  // only the routing state and does not induce memory pressure or process loss.
  auto slot = std::make_shared<Slot>();
  slot->planRevision = "same-definition";
  slot->reservation = std::make_shared<ResourceReservation>(server.resources, 128);
  KJ_REQUIRE(slot->reservation->registerPreparation());
  slot->resetDurableRoot = [](Worker::Actor&) {};
  slot->worker = server.compile(*slot, descriptor.get(), source);
  slot->complete = true;
  state.durableSlot = slot;
  home.pressure.closed();
  KJ_REQUIRE(state.durableCopyAvailability.has_value());
  state.durableCopyAvailability->notification.fulfiller->fulfill(true);
  state.durableCopyAvailability.reset();

  {
    auto& timer = state.io.provider->getTimer();
    auto reply = timer.timeoutAfter(3 * kj::SECONDS, kj::mv(result)).wait(wait);
    KJ_REQUIRE(reply.getResult().isPrepared());
    const auto echoed = reply.getResult().getAttempt();
    KJ_EXPECT(ExecutionEndpoint::read(echoed.getEndpoint()) == endpoint);
    KJ_EXPECT(echoed.getSequence() == 1 && echoed.getInvocationId() == "after-reset"_kj);
    KJ_EXPECT(admission.assignedHome(key, pin) == 1);
    KJ_EXPECT(admission.state().active == 1 && admission.state().waiting == 0);
    KJ_EXPECT(!state.durableRoots.contains(previous->tree));
    KJ_EXPECT(state.durableRoots.size() == 1 && state.durableReopenWaiters == 0);
    KJ_EXPECT(server.durableRegistrations.empty() && home.registeredTrees == 0);

    auto dispatcher = reply.getResult().getPrepared().getDispatcher();
    auto service = timer.timeoutAfter(3 * kj::SECONDS, dispatcher.getHttpServiceRequest().send()).wait(wait).getHttp();
    auto httpService = state.http.capnpToKj(kj::mv(service));
    auto client = kj::newHttpClient(*httpService);
    auto request = client->request(kj::HttpMethod::GET, "http://test/reopen", kj::HttpHeaders(*state.headers));
    auto response = timer.timeoutAfter(3 * kj::SECONDS, kj::mv(request.response)).wait(wait);
    KJ_EXPECT(response.statusCode == 200);
    KJ_EXPECT(timer.timeoutAfter(3 * kj::SECONDS, response.body->readAllText()).wait(wait) == "reopened:1"_kj);
  }
  wait.poll();
  KJ_EXPECT(admission.state().active == 0 && admission.state().waiting == 0);
}

KJ_TEST("parent control interrupts only its matching synchronous SQL transaction") {
  NativeSqlCancellations cancellations;
  NativeExecutionControls control;
  const ExecutionEndpoint endpoint{0, "fixture-epoch", 1, 2, 2, 3};
  capnp::MallocMessageBuilder message;
  auto command = message.initRoot<threaded::rpc::NativeSqlCancel>();
  auto attempt = command.initAttempt();
  endpoint.write(attempt.initEndpoint());
  attempt.setInvocationId("sql-to-cancel");
  attempt.setSequence(1);
  command.setBudgetTicket(10);
  const auto first = cancellations.track(10, attempt.asReader());
  attempt.setSequence(2);
  const auto sibling = cancellations.track(20, attempt.asReader());
  attempt.setSequence(1);

  int descriptors[2];
  KJ_SYSCALL(socketpair(AF_UNIX, SOCK_STREAM | SOCK_CLOEXEC, 0, descriptors));
  kj::AutoCloseFd node(descriptors[0]), parent(descriptors[1]);
  installSqliteCustomAllocator();
  std::promise<void> inSql;
  auto entered = inSql.get_future();
  auto transaction = std::async(std::launch::async, [&] {
    auto dir = kj::newInMemoryDirectory(kj::nullClock());
    SqliteDatabase::Vfs vfs(*dir);
    SqliteDatabase db(vfs, kj::Path({"control"}), kj::WriteMode::CREATE | kj::WriteMode::MODIFY);
    db.run("CREATE TABLE ledger(id INTEGER); INSERT INTO ledger VALUES(1); BEGIN; INSERT INTO ledger VALUES(2)");
    class Regulator final: public SqliteDatabase::Regulator {
    public:
      std::shared_ptr<SqlExecutionBudget> budget;
      std::shared_ptr<SqlExecutionBudget> getSqlExecutionBudget() const override { return budget; }
      bool isAllowedTrigger(kj::StringPtr name) const override { return name == "r"; }
    };
    static Regulator regulator;
    KJ_DEFER(regulator.budget.reset());
    unsigned checks = 0;
    using Cause = SqlExecutionBudget::Cause;
    regulator.budget = std::make_shared<SqlExecutionBudget>(30000000000, [&] {
      if (++checks == 25) inSql.set_value();
      return first->load(std::memory_order_acquire) ? Cause::DISCONNECTED : Cause::NONE;
    });
    const auto interrupted = kj::runCatchingExceptions([&] {
      db.run({.regulator = regulator},
          "WITH RECURSIVE r(n) AS (VALUES(3) UNION ALL SELECT n+1 FROM r WHERE n < 1000000000) "
          "INSERT INTO ledger SELECT sum(n) FROM r");
    });
    KJ_REQUIRE(KJ_REQUIRE_NONNULL(interrupted).getDescription().contains("SQL client disconnected"));
    KJ_REQUIRE(db.run("SELECT count(*) FROM ledger").getInt(0) == 1);
    return checks;
  });
  KJ_DEFER(first->store(true, std::memory_order_release));
  KJ_REQUIRE(entered.wait_for(std::chrono::seconds(5)) == std::future_status::ready);

  auto sendControl = [&](bool fragmented) {
    auto payload = capnp::messageToFlatArray(message);
    const uint64_t length = payload.asBytes().size();
    if (fragmented) {
      KJ_REQUIRE(write(node.get(), &length, 3) == 3);
      KJ_REQUIRE(control.receive(parent.get(), cancellations, [] { KJ_FAIL_REQUIRE("unexpected drain command"); },
          [](kj::StringPtr) { KJ_FAIL_REQUIRE("unexpected tenant command"); }));
      KJ_REQUIRE(!first->load());
      KJ_REQUIRE(write(node.get(), reinterpret_cast<const char*>(&length) + 3, 5) == 5);
    } else {
      KJ_REQUIRE(write(node.get(), &length, sizeof(length)) == sizeof(length));
    }
    KJ_REQUIRE(write(node.get(), payload.asBytes().begin(), length) == length);
    KJ_REQUIRE(control.receive(parent.get(), cancellations, [] { KJ_FAIL_REQUIRE("unexpected drain command"); },
          [](kj::StringPtr) { KJ_FAIL_REQUIRE("unexpected tenant command"); }));
  };

  attempt.getEndpoint().setSessionIncarnation(99);
  sendControl(false);
  KJ_REQUIRE(!first->load() && !sibling->load());
  endpoint.write(attempt.getEndpoint());
  sendControl(true);
  KJ_REQUIRE(transaction.wait_for(std::chrono::seconds(5)) == std::future_status::ready);
  KJ_EXPECT(transaction.get() >= 25);
  KJ_EXPECT(first->load() && !sibling->load());
  cancellations.forget(10, first);
  KJ_EXPECT(!cancellations.cancel(command.asReader()));
}

KJ_TEST("parent control names a deleted tenant beside drains and keeps the next command whole") {
  NativeSqlCancellations cancellations;
  NativeExecutionControls control;
  int descriptors[2];
  KJ_SYSCALL(socketpair(AF_UNIX, SOCK_STREAM | SOCK_CLOEXEC, 0, descriptors));
  kj::AutoCloseFd node(descriptors[0]), parent(descriptors[1]);
  unsigned drains = 0;
  std::vector<std::string> gone;
  auto receive = [&] {
    return control.receive(parent.get(), cancellations, [&] { ++drains; },
        [&](kj::StringPtr tenant) { gone.emplace_back(tenant.cStr()); });
  };
  const uint64_t kind = threaded::rpc::NATIVE_TENANT_GONE_CONTROL;
  const uint64_t drain = threaded::rpc::NATIVE_EXECUTION_DRAIN_CONTROL;
  auto sendTenant = [&](kj::StringPtr tenant, bool fragmented) {
    capnp::MallocMessageBuilder message;
    message.initRoot<threaded::rpc::NativeTenantGone>().setTenant(tenant);
    auto payload = capnp::messageToFlatArray(message);
    const uint64_t length = payload.asBytes().size();
    KJ_REQUIRE(write(node.get(), &kind, sizeof(kind)) == sizeof(kind));
    if (fragmented) {
      // The prefix alone names nobody yet.
      KJ_REQUIRE(receive());
      KJ_REQUIRE(gone.empty());
    }
    KJ_REQUIRE(write(node.get(), &length, sizeof(length)) == sizeof(length));
    KJ_REQUIRE(write(node.get(), payload.asBytes().begin(), length) == length);
  };
  sendTenant("acme", true);
  KJ_REQUIRE(receive());
  KJ_EXPECT(gone.size() == 1 && gone[0] == "acme" && drains == 0);

  KJ_REQUIRE(write(node.get(), &drain, sizeof(drain)) == sizeof(drain));
  sendTenant("frost", false);
  KJ_REQUIRE(receive());
  KJ_EXPECT(gone.size() == 2 && gone[1] == "frost" && drains == 1);

  // A drain where the message's length belongs ends the channel.
  KJ_REQUIRE(write(node.get(), &kind, sizeof(kind)) == sizeof(kind));
  KJ_REQUIRE(write(node.get(), &drain, sizeof(drain)) == sizeof(drain));
  KJ_EXPECT(!receive());
  KJ_EXPECT(gone.size() == 2 && drains == 1);
}

KJ_TEST("ordinary reclaim waits for the fenced generations in its original snapshot") {
  ThreadedServer server{1, "", "", -1, {}, {}, &initializeV8()};
  auto owner = [](const char* key, uint64_t generation) {
    auto result = std::make_unique<ThreadedServer::OrdinaryOwner>(key);
    result->published = true;
    result->generation = generation;
    return result;
  };
  auto fenced = owner("route/1", 10);
  fenced->detaching = true;
  server.ordinaryOwners.emplace(fenced->key, std::move(fenced));
  auto active = owner("route/2", 20);
  active->inFlight = 1;
  auto& nextIdle = *active;
  server.ordinaryOwners.emplace(active->key, std::move(active));

  ThreadedServer::OrdinaryJoinSnapshot snapshot;
  KJ_REQUIRE(server.retireIdleOrdinaryOwners(&snapshot));
  KJ_REQUIRE(snapshot.size() == 1 && snapshot.front().second == 10);
  nextIdle.inFlight = 0;
  server.pruneOrdinaryJoinSnapshot(snapshot);
  KJ_REQUIRE(snapshot.size() == 1 && !nextIdle.detaching);

  // A join can be followed by a warm reattachment with the same cache key.
  auto replacement = owner("route/1", 11);
  auto& accepting = *replacement;
  server.ordinaryOwners.at("route/1") = std::move(replacement);
  server.pruneOrdinaryJoinSnapshot(snapshot);
  KJ_EXPECT(snapshot.empty() && accepting.accepting() && nextIdle.accepting());
}

KJ_TEST("loaded ordinary copies spread claims and drain only after the shrink dwell") {
  ThreadedServer server{1, "", "", -1, {}, {}, &initializeV8()};
  server.ready = true;
  server.ordinaryRssSampledAt = nowNs();
  server.ordinaryRssBytes = 1;
  std::vector<kj::AutoCloseFd> receivers;
  auto publish = [&](std::string key, uint64_t startedAt, bool loaded) -> auto& {
    auto owner = std::make_unique<ThreadedServer::OrdinaryOwner>(key);
    int pair[2];
    KJ_SYSCALL(socketpair(AF_UNIX, SOCK_STREAM | SOCK_CLOEXEC, 0, pair));
    owner->notify = kj::AutoCloseFd(pair[0]);
    receivers.emplace_back(pair[1]);
    owner->loaded = loaded;
    owner->published = true;
    owner->startedAt = startedAt;
    return *server.ordinaryOwners.emplace(key, std::move(owner)).first->second;
  };
  auto& first = publish("route/1", 1, true);
  auto& second = publish("route/2", 2, true);
  auto& loading = publish("route/3", 3, false);
  first.busyPermille = 650;
  second.busyPermille = 0;  // A newly published owner can remain at zero for a full window.
  first.inFlight = 8;  // Parked calls do not bias distribution at equal CPU use.
  loading.inFlight = 1;  // The sole bootstrap invocation is already assigned.
  auto claim = [&] {
    int pair[2];
    KJ_SYSCALL(socketpair(AF_UNIX, SOCK_STREAM | SOCK_CLOEXEC, 0, pair));
    kj::AutoCloseFd receiver(pair[0]), sender(pair[1]);
    KJ_EXPECT(server.routeOrdinary(sender, "route") == nullptr);
    char receipt;
    KJ_SYSCALL(read(receiver.get(), &receipt, 1));
    KJ_EXPECT(receipt == 'A');
  };
  for (uint i = 0; i < 4; ++i) claim();
  KJ_EXPECT(first.inFlight == 10 && second.inFlight == 2 && loading.inFlight == 1);
  first.busyPermille = 900;
  first.assignedSinceSample = second.assignedSinceSample = 0;
  for (uint i = 0; i < 10; ++i) claim();
  KJ_EXPECT(first.assignedSinceSample == 3 && second.assignedSinceSample == 7);
  server.ordinaryOwners.erase(loading.key);
  first.inFlight = 0;
  first.idleSince = 0;
  second.inFlight = 0;
  second.idleSince = nowNs();
  KJ_EXPECT(!server.retireOrdinaryIfQuiet(first));
  first.inFlight = second.inFlight = 2;
  first.busyPermille = 701;
  second.busyPermille = 701;
  const auto at = nowNs();
  server.sampleOrdinaryOwners(at);
  KJ_EXPECT(!second.shrinking);
  first.busyPermille = 240;
  second.busyPermille = 240;
  server.sampleOrdinaryOwners(at + 1);
  server.sampleOrdinaryOwners(at + ThreadedServer::ORDINARY_SHRINK_NS);
  KJ_EXPECT(!second.shrinking);
  server.sampleOrdinaryOwners(at + 1 + ThreadedServer::ORDINARY_SHRINK_NS);
  KJ_EXPECT(!first.detaching && !second.detaching && second.shrinking && second.inFlight == 2);
  first.busyPermille = 701;
  int pair[2];
  KJ_SYSCALL(socketpair(AF_UNIX, SOCK_STREAM | SOCK_CLOEXEC, 0, pair));
  kj::AutoCloseFd receiver(pair[0]), sender(pair[1]);
  KJ_EXPECT(server.routeOrdinary(sender, "route") == nullptr);
  char receipt;
  KJ_SYSCALL(read(receiver.get(), &receipt, 1));
  KJ_EXPECT(receipt == 'A' && !second.shrinking && second.inFlight == 3);

  auto& cold = publish("cold/1", 1, false);
  cold.inFlight = 1;
  KJ_SYSCALL(socketpair(AF_UNIX, SOCK_STREAM | SOCK_CLOEXEC, 0, pair));
  receiver = kj::AutoCloseFd(pair[0]);
  sender = kj::AutoCloseFd(pair[1]);
  KJ_EXPECT(server.routeOrdinary(sender, "cold") == ThreadedServer::ORDINARY_LOAD_PENDING);
  char byte;
  KJ_EXPECT(recv(receiver.get(), &byte, 1, MSG_DONTWAIT) < 0 && errno == EAGAIN);
}

KJ_TEST("a just published ordinary copy gets one full CPU sample window") {
  using Owner = ThreadedServer::OrdinaryOwner;
  constexpr uint64_t window = ThreadedServer::ORDINARY_OWNER_WINDOW_NS;
  Owner owner("route/1");
  owner.beginCpuWindow(window, 700);
  owner.assignedSinceSample = 3;
  owner.sampleCpu(2 * window - 1, window / 2 + 700);
  KJ_EXPECT(owner.cpuAt == window && owner.busyPermille == 0 && owner.assignedSinceSample == 3);
  owner.sampleCpu(2 * window, window / 2 + 700);
  KJ_EXPECT(owner.cpuAt == 2 * window && owner.busyPermille == 500 && owner.assignedSinceSample == 0);
}

KJ_TEST("ordinary owners return the cached permanent initialization error") {
  JsonDoc input(kj::str(R"({"workerId":"test/broken","versionId":"v1","definitionHash":"definition",
      "rootPlan":{"kind":"tenant","namespaces":[]},
      "rootSelection":{"kind":"plain","dispatchChecked":true}})"));
  ThreadState state;
  ThreadedServer server{1, "", "", -1, {}, {}, &initializeV8()};
  const auto key = ordinaryRouteKey(input.get()) + "/1";
  state.ordinaryCopy = key;
  auto slot = std::make_shared<Slot>();
  slot->instance = 1;
  slot->error = KJ_EXCEPTION(FAILED, "fixture initialization error");
  slot->complete = true;
  server.registry.emplace(state.ordinaryCopy, slot);
  std::shared_ptr<Slot> resident;
  std::atomic<bool> loaded{false};
  state.ordinaryResident = &resident;
  state.ordinaryLoaded = &loaded;
  unsigned published = 0;
  state.publishOrdinaryWorker = [&](uint64_t instance) {
    KJ_EXPECT(instance == slot->instance);
    loaded = true;
    ++published;
  };
  bool coldLoaded = false;
  for (uint i = 0; i < 2; ++i) {
    auto error = kj::runCatchingExceptions([&] {
      server.getWorker(input.get(), state, coldLoaded).wait(state.io.waitScope);
    });
    KJ_EXPECT(KJ_REQUIRE_NONNULL(error).getDescription() == "fixture initialization error");
    KJ_EXPECT(resident == slot && loaded && slot->reusableOrdinary());
  }
  KJ_EXPECT(published == 1);
  slot->retryableLoad = true;
  KJ_EXPECT(!slot->reusableOrdinary());
}

void checkOrdinaryCompilerLoad(kj::StringPtr version, kj::StringPtr source, kj::StringPtr format,
    kj::Maybe<CompilerAllocation::TestPoint> refusal = kj::none) {
  KJ_CONTEXT("ordinary compiler fixture", version);
  auto jsonString = [](kj::StringPtr value) {
    capnp::MallocMessageBuilder arena;
    auto json = arena.initRoot<Json>();
    json.setString(value);
    return encode(json.asReader());
  };
  auto moduleHash = digest(source.asBytes());
  auto manifest = kj::str(R"({"modules":[{"name":"index.js","type":"esm","sha256":")",
      moduleHash.c_str(), R"(","bytes":)", source.size(), "}]}");
  auto package = format == "v2"
      ? kj::str(R"({"manifest":)", jsonString(manifest), R"(,"modules":{")",
            moduleHash.c_str(), R"(":)", jsonString(kj::encodeBase64(source.asBytes())), "}}")
      : kj::str(source);
  auto contentHash = format == "v2" ? digest(manifest.asBytes()) : moduleHash;
  auto sourceReply = kj::str(
      R"({"workerId":"test/compiler","versionId":")", version, R"(","contentHash":")",
      contentHash.c_str(), R"(","source":)", jsonString(package), "}");
  auto describe = [&](uint attempt) {
    return kj::str(R"({"workerId":"test/compiler","versionId":")", version, R"(","format":")", format,
        R"(","definitionHash":")", contentHash.c_str(), R"(","invocationId":"attempt-)", attempt,
        R"(","processId":"process","processGeneration":1,"lease":null,
        "dispatchReceipt":"0123456789abcdef0123456789abcdef",
        "mainModule":"index.js","compatibilityDate":"2026-11-01","contentHash":")",
        contentHash.c_str(), R"(","rootPlan":{"kind":"tenant","namespaces":[]},
        "rootSelection":{"kind":"plain","dispatchChecked":true}})");
  };

  struct SourceAndReceipt final: kj::HttpService {
    SourceAndReceipt(const kj::HttpHeaderTable& headers, kj::StringPtr source,
        kj::StringPtr version, kj::StringPtr contentHash)
        : headers(headers),
          source(source),
          versionQuery(kj::str("&versionId=", version, "&")),
          contentQuery(kj::str("&contentHash=", contentHash, "&")) {}

    kj::Promise<void> request(kj::HttpMethod method, kj::StringPtr url, const kj::HttpHeaders&,
        kj::AsyncInputStream& body, Response& response) override {
      if (method == kj::HttpMethod::GET) {
        KJ_REQUIRE(url.contains("/v1/source?") && url.contains(versionQuery) &&
            url.contains(contentQuery), url);
        ++fetches;
        auto output = response.send(200, "OK", kj::HttpHeaders(headers), source.size());
        co_await output->write(source.asBytes());
        co_return;
      }
      KJ_REQUIRE(method == kj::HttpMethod::POST && url == "/v1/dispatch-state");
      auto content = co_await body.readAllText(4096);
      JsonDoc decision(content);
      KJ_REQUIRE(text(decision.get(), "receipt") == "0123456789abcdef0123456789abcdef");
      attempts.add(text(decision.get(), "invocationId"));
      auto state = text(decision.get(), "state");
      auto reason = text(decision.get(), "reason");
      kj::StringPtr reply;
      states.add(kj::str(state));
      if (state == "capacity-rejected") {
        KJ_REQUIRE(reason == "process admission budget is full", reason);
        reply = R"({"accepted":true,"refusal":{"code":"OVERLOADED","dispatched":false,"retryable":true}})"_kj;
      } else {
        KJ_REQUIRE(state == "load-rejected", state, reason);
        reply = R"({"accepted":true,"refusal":{"code":"LOAD_FAILED","dispatched":false,"retryable":false}})"_kj;
      }
      reasons.add(kj::mv(reason));
      auto output = response.send(200, "OK", kj::HttpHeaders(headers), reply.size());
      co_await output->write(reply.asBytes());
    }
    const kj::HttpHeaderTable& headers;
    kj::StringPtr source;
    kj::String versionQuery, contentQuery;
    uint fetches = 0;
    kj::Vector<kj::String> attempts;
    kj::Vector<kj::String> states;
    kj::Vector<kj::String> reasons;
  };

  ThreadState state;
  SourceAndReceipt callback(*state.headers, sourceReply, version, contentHash.c_str());
  auto& waitScope = state.io.waitScope;
  auto listener =
      state.io.provider->getNetwork().parseAddress("127.0.0.1", 0).wait(waitScope)->listen();
  kj::HttpServer callbackServer(state.io.provider->getTimer(), *state.headers, callback);
  auto listening = callbackServer.listenHttp(*listener).eagerlyEvaluate(nullptr);
  auto address = kj::str("127.0.0.1:", listener->getPort());
  ThreadedServer server{4, address.cStr(), "", -1, {}, {}, &initializeV8()};
  auto first = describe(1);
  JsonDoc descriptor(first);
  const auto key = ordinaryRouteKey(descriptor.get()) + "/1";
  state.ordinaryCopy = key;
  std::shared_ptr<Slot> resident;
  std::atomic<bool> loaded{false};
  state.ordinaryResident = &resident;
  state.ordinaryLoaded = &loaded;
  state.publishOrdinaryWorker = [&](uint64_t) { loaded = true; };
  state.refuseCompilerArenaForTest = refusal;
  kj::TaskSet background(state.errors);
  auto invoke = [&](uint attempt, uint status) {
    Invocation invocation(server, state, background, describe(attempt), Frankenvalue(), {}, kj::none);
    auto client = kj::newHttpClient(invocation);
    auto reply = client->request(
        kj::HttpMethod::GET, "http://test/compiler", kj::HttpHeaders(*state.headers))
                     .response.wait(waitScope);
    auto body = reply.body->readAllText().wait(waitScope);
    KJ_REQUIRE(reply.statusCode == status, reply.statusCode, body);
    return body;
  };
  auto checkRefusal = [&](uint attempt, kj::StringPtr code, bool retryable) {
    auto body = invoke(attempt, 503);
    JsonDoc response(body);
    KJ_REQUIRE(callback.states.size() != 0, body);
    const auto last = callback.states.size() - 1;
    KJ_REQUIRE(text(response.get(), "code") == code, callback.states[last], callback.reasons[last]);
    auto dispatched = field(response.get(), "dispatched");
    KJ_EXPECT(dispatched.isBoolean() && !dispatched.getBoolean());
    auto retry = field(response.get(), "retryable");
    KJ_EXPECT(retry.isBoolean() && retry.getBoolean() == retryable);
  };

  if (refusal != kj::none) {
    const auto reservedBefore = server.resources->memoryReserved.load();
    // The receipt exposes capacity. The original exception must preserve the
    // allocator origin and load stage from both entry points.
    bool coldLoaded = false;
    auto rejected = kj::runCatchingExceptions([&] {
      server.getWorker(descriptor.get(), state, coldLoaded).wait(waitScope);
    });
    const auto& failure = KJ_REQUIRE_NONNULL(rejected);
    const auto description = failure.getDescription();
    KJ_REQUIRE(state.refuseCompilerArenaForTest == kj::none, description);
    KJ_REQUIRE(failure.getType() == kj::Exception::Type::OVERLOADED, description);
    KJ_REQUIRE(description == "synthetic compiler arena refusal", description);
    KJ_EXPECT(KJ_REQUIRE_NONNULL(failure.getDetail(CAPACITY_DETAIL)).size() == 0);
    auto stage = KJ_REQUIRE_NONNULL(failure.getDetail(LOAD_STAGE_DETAIL));
    KJ_REQUIRE(stage.size() == 1);
    KJ_EXPECT(stage[0] == static_cast<kj::byte>(threaded::LoadStage::EVALUATION));
    KJ_EXPECT(callback.fetches == 1);
    KJ_EXPECT(!server.registry.contains(key) && resident.get() == nullptr && !loaded);
    state.refuseCompilerArenaForTest = refusal;
    checkRefusal(1, "OVERLOADED", true);
    KJ_EXPECT(callback.fetches == 2 && callback.attempts.size() == 1);
    KJ_EXPECT(callback.attempts[0] == "attempt-1");
    KJ_EXPECT(!server.registry.contains(key) && resident.get() == nullptr && !loaded);
    KJ_EXPECT(server.resources->memoryReserved.load() == reservedBefore);
    KJ_EXPECT(server.compilations.load() == 0);
    KJ_EXPECT(invoke(2, 200) == "ready");
    KJ_EXPECT(invoke(3, 200) == "ready");
    KJ_EXPECT(callback.fetches == 3 && callback.attempts.size() == 1);
    KJ_EXPECT(server.registry.contains(key) && resident.get() != nullptr && loaded);
    KJ_EXPECT(server.compilations.load() == 1);
  } else {
    checkRefusal(1, "LOAD_FAILED", false);
    KJ_REQUIRE(resident.get() != nullptr);
    const auto slot = resident;
    checkRefusal(2, "LOAD_FAILED", false);
    KJ_EXPECT(server.registry.contains(key) && resident == slot && loaded);
    KJ_EXPECT(callback.fetches == 1 && server.isolateCreationAttempts.load() == 1);
    KJ_REQUIRE(callback.reasons.size() == 2);
    KJ_EXPECT(callback.states[0] == "load-rejected" && callback.states[1] == "load-rejected");
    KJ_EXPECT(callback.reasons[0].contains("fixture application startup error"), callback.reasons[0]);
    KJ_EXPECT(callback.reasons[0] == callback.reasons[1]);
  }
}

constexpr auto compilerFixtureHealthy =
    R"(export default { fetch() { return new Response("ready"); } };)"_kj;

KJ_TEST("ordinary config arena refusal releases its slot and retries") {
  checkOrdinaryCompilerLoad(
      "config-v1", compilerFixtureHealthy, "v1", CompilerAllocation::TestPoint::CONFIG);
}

KJ_TEST("ordinary bindings arena refusal keeps its origin across startup reporting") {
  // Both the direct load and the HTTP load pass through the startup reporter.
  KJ_EXPECT_LOG(ERROR, "overloaded: synthetic compiler arena refusal");
  KJ_EXPECT_LOG(ERROR, "overloaded: synthetic compiler arena refusal");
  checkOrdinaryCompilerLoad(
      "bindings-v1", compilerFixtureHealthy, "v2", CompilerAllocation::TestPoint::BINDINGS);
}

KJ_TEST("ordinary compiler preserves a Worker application error in the cache") {
  checkOrdinaryCompilerLoad("application-v1", R"(throw new Error("fixture application startup error");
      export default { fetch() { return new Response("unused"); } };)"_kj, "v2");
}

KJ_TEST("a failed ordinary grow reselects a live owner before acknowledging") {
  enum class Transition { KEEP, FENCE, EXITED, REPLACE };
  for (auto transition: {Transition::KEEP, Transition::FENCE, Transition::EXITED, Transition::REPLACE}) {
    ThreadedServer server{1, "", "", -1, {}, {}, &initializeV8()};
    server.ready = true;
    server.ordinaryRssSampledAt = nowNs();
    server.ordinaryRssBytes = 1;
    server.ordinaryDescriptorBudget = 64;
    server.ordinaryDescriptorsReserved = 7;
    server.nextOrdinaryCopy = 1;

    auto socket = [] {
      int pair[2];
      KJ_SYSCALL(socketpair(AF_UNIX, SOCK_STREAM | SOCK_CLOEXEC, 0, pair));
      return std::pair(kj::AutoCloseFd(pair[0]), kj::AutoCloseFd(pair[1]));
    };
    auto [notify, mailbox] = socket();
    auto original = std::make_unique<ThreadedServer::OrdinaryOwner>("route/1");
    original->notify = kj::mv(notify);
    original->published = true;
    original->loaded = true;
    original->inFlight = 1;
    original->busyPermille = 900;
    auto* previous = original.get();
    server.ordinaryOwners.emplace(original->key, std::move(original));

    auto [replacementNotify, replacementMailbox] = socket();
    auto replacement = std::make_unique<ThreadedServer::OrdinaryOwner>("route/1");
    replacement->notify = kj::mv(replacementNotify);
    replacement->published = true;
    replacement->loaded = true;
    auto* current = replacement.get();
    std::unique_ptr<ThreadedServer::OrdinaryOwner> retired;
    uint failures = 0;
    const auto beforeLaunch = server.resources->memoryReserved.load();
    server.ordinaryLaunchFailureForTest = [&]() {
      ++failures;
      KJ_EXPECT(server.resources->memoryReserved.load() == beforeLaunch);
      std::unique_lock directory(server.registryMutex, std::try_to_lock);
      KJ_REQUIRE(directory.owns_lock(), "launch runs outside the directory lock");
      if (transition == Transition::FENCE || transition == Transition::REPLACE) {
        std::lock_guard lock(previous->mailboxMutex);
        previous->detaching = true;
      }
      if (transition == Transition::EXITED) previous->exited = true;
      if (transition == Transition::REPLACE) {
        // Keep the old incarnation alive so the test can inspect both mailboxes.
        auto at = server.ordinaryOwners.find("route/1");
        retired = std::move(at->second);
        at->second = std::move(replacement);
      }
    };

    auto [node, child] = socket();
    const auto* refusal = server.routeOrdinary(child, "route");
    KJ_EXPECT(failures == 1);
    KJ_EXPECT(server.ordinaryOwners.size() == 1);
    KJ_EXPECT(server.resources->memoryReserved.load() == beforeLaunch);
    char receipt = 0;
    const auto received = recv(node.get(), &receipt, 1, MSG_DONTWAIT);
    if (transition == Transition::FENCE || transition == Transition::EXITED) {
      KJ_EXPECT(refusal == ThreadedServer::ORDINARY_HANDOFF_PENDING);
      KJ_EXPECT(received == -1 && errno == EAGAIN && child.get() >= 0);
      KJ_EXPECT(server.ordinaryDescriptorsReserved == 7);
    } else {
      KJ_EXPECT(refusal == nullptr && received == 1 && receipt == 'A' && child.get() == -1);
      KJ_EXPECT(server.ordinaryDescriptorsReserved == 8);
    }
    KJ_EXPECT(previous->incoming.size() == (transition == Transition::KEEP ? 1 : 0));
    KJ_EXPECT(current->incoming.size() == (transition == Transition::REPLACE ? 1 : 0));
  }
}

KJ_TEST("abandoned ordinary bootstrap releases its claim and fences the cold owner") {
  ThreadedServer server{1, "", "", -1, {}, {}, &initializeV8()};
  int pair[2];
  KJ_SYSCALL(socketpair(AF_UNIX, SOCK_STREAM | SOCK_CLOEXEC, 0, pair));
  auto cold = std::make_unique<ThreadedServer::OrdinaryOwner>("route/2");
  cold->notify = kj::AutoCloseFd(pair[0]);
  cold->mailbox = kj::AutoCloseFd(pair[1]);
  cold->published = true;
  cold->inFlight = 1;
  auto& owner = *cold;
  server.ordinaryOwners.emplace("route/2", std::move(cold));
  auto sibling = std::make_unique<ThreadedServer::OrdinaryOwner>("route/1");
  KJ_SYSCALL(socketpair(AF_UNIX, SOCK_STREAM | SOCK_CLOEXEC, 0, pair));
  sibling->notify = kj::AutoCloseFd(pair[0]);
  sibling->mailbox = kj::AutoCloseFd(pair[1]);
  sibling->published = true;
  sibling->loaded = true;
  sibling->inFlight = 1;
  auto& warm = *sibling;
  server.ordinaryOwners.emplace("route/1", std::move(sibling));
  server.ordinaryDescriptorsReserved = 1;
  server.settleOrdinaryCall(owner, 123);
  KJ_EXPECT(owner.inFlight == 0 && owner.detaching && owner.idleSince == 123);
  KJ_EXPECT(server.ordinaryDescriptorsReserved == 0 && owner.served == 1);
  KJ_EXPECT(server.retireOrdinaryIfQuiet(owner));
  bool triedGrow = false;
  server.ordinaryLaunchFailureForTest = [&] { triedGrow = true; };
  server.ready = true;
  server.ordinaryRssSampledAt = nowNs();
  server.ordinaryRssBytes = 1;
  server.nextOrdinaryCopy = 2;
  warm.busyPermille = 900;
  KJ_SYSCALL(socketpair(AF_UNIX, SOCK_STREAM | SOCK_CLOEXEC, 0, pair));
  kj::AutoCloseFd receiver(pair[0]), sender(pair[1]);
  KJ_EXPECT(server.routeOrdinary(sender, "route") == nullptr);
  KJ_EXPECT(triedGrow && warm.inFlight == 2);
  auto surplus = std::make_unique<ThreadedServer::OrdinaryOwner>("route/3");
  KJ_SYSCALL(socketpair(AF_UNIX, SOCK_STREAM | SOCK_CLOEXEC, 0, pair));
  surplus->notify = kj::AutoCloseFd(pair[0]);
  surplus->mailbox = kj::AutoCloseFd(pair[1]);
  surplus->published = true;
  surplus->loaded = true;
  surplus->startedAt = 1;
  auto& newest = *surplus;
  server.ordinaryOwners.emplace(surplus->key, std::move(surplus));
  warm.busyPermille = 100;
  const auto at = nowNs();
  server.sampleOrdinaryOwners(at);
  server.sampleOrdinaryOwners(at + ThreadedServer::ORDINARY_SHRINK_NS);
  KJ_EXPECT(newest.shrinking && !warm.shrinking);
}

KJ_TEST("ordinary wait uses independent join, load and caller deadlines") {
  constexpr uint64_t second = 1000000000;
  OrdinaryWaitDeadline parked{OrdinaryWaitDeadline::beforeReceipt(30 * second)};
  parked.waitForJoin(second);
  KJ_EXPECT(parked.expired(second + OrdinaryWaitDeadline::HANDOFF_NS - 1) == nullptr);
  KJ_EXPECT(kj::StringPtr(parked.expired(second + OrdinaryWaitDeadline::HANDOFF_NS)) ==
      "copy-handoff-timeout");
  parked.waitForLoad(second + 1);
  KJ_EXPECT(parked.expired(2 * second) == nullptr);
  KJ_EXPECT(kj::StringPtr(parked.expired(27 * second)) == "copy-load-timeout");
  OrdinaryWaitDeadline shortLease{OrdinaryWaitDeadline::beforeReceipt(2 * second)};
  shortLease.waitForLoad(second);
  KJ_EXPECT(kj::StringPtr(shortLease.expired(2 * second - OrdinaryWaitDeadline::RECEIPT_MARGIN_NS)) ==
      "copy-lease-timeout");
}

KJ_TEST("ordinary route changes coalesce and only name affected routes") {
  ThreadedServer server{1, "", "", -1, {}, {}, &initializeV8()};
  server.ordinaryRouteWake = kj::AutoCloseFd(eventfd(0, EFD_CLOEXEC | EFD_NONBLOCK));
  KJ_REQUIRE(server.ordinaryRouteWake.get() >= 0);
  server.notifyOrdinaryRoute("first/1");
  server.notifyOrdinaryRoute("first/2");
  server.notifyOrdinaryRoute("second/4");
  const auto changed = server.takeOrdinaryRouteChanges();
  KJ_EXPECT(changed.size() == 2 && changed.contains("first") && changed.contains("second"));
  KJ_EXPECT(server.takeOrdinaryRouteChanges().empty());
}

KJ_TEST("native ordinary registration can park its one socket behind an owner join") {
  ThreadedServer server{1, "", "p0:1", -1, {}, {}, &initializeV8()};
  server.ready = true;
  server.ordinaryRouteWake = kj::AutoCloseFd(eventfd(0, EFD_CLOEXEC | EFD_NONBLOCK));
  KJ_REQUIRE(server.ordinaryRouteWake.get() >= 0);
  server.ordinaryDescriptorBudget = 1;
  server.ordinaryRssSampledAt = nowNs();
  server.ordinaryRssBytes = 1;
  const auto route = digest("ordinary-route"_kj.asBytes());
  auto old = std::make_unique<ThreadedServer::OrdinaryOwner>(route + "/1");
  const auto oldKey = old->key;
  old->executionOwner = 1;
  old->generation = 1;
  old->published = true;
  old->detaching = true;
  server.ordinaryOwners.emplace(oldKey, std::move(old));

  capnp::MallocMessageBuilder message;
  auto offer = message.initRoot<threaded::rpc::NativeExecutionRegistration>();
  offer.setProcessIdentity("p0:1");
  offer.setProtocol(threaded::rpc::NATIVE_EXECUTION_SESSION_PROTOCOL);
  offer.setOrdinaryRoute(route.c_str());
  ExecutionEndpoint{0, "fixture-epoch", 1, 0, 0, 0}.write(offer.initEndpoint());
  auto preface = capnp::JsonCodec().encode(offer.asReader());

  int pair[2];
  KJ_SYSCALL(socketpair(AF_UNIX, SOCK_STREAM | SOCK_CLOEXEC, 0, pair));
  kj::AutoCloseFd node(pair[0]), child(pair[1]);
  const auto memory = server.resources->memoryReserved.load();
  const auto descriptors = server.ordinaryDescriptorsReserved.load();
  std::optional<PendingOrdinaryRegistration> pending;
  KJ_EXPECT(!server.registerExecutionSocket(child, preface.asArray(), nullptr, &pending));
  KJ_REQUIRE(pending.has_value());
  KJ_EXPECT(pending->wait == PendingOrdinaryRegistration::Wait::JOIN);
  KJ_EXPECT(child.get() == -1 && pending->socket.get() == pair[1] && pending->route == route);
  KJ_EXPECT(ordinaryPeerCanWait(pending->socket.get()));
  KJ_EXPECT(server.ordinaryDescriptorsReserved.load() == descriptors + 1);
  KJ_EXPECT(server.resources->memoryReserved.load() == memory);
  KJ_EXPECT(server.ordinaryOwnerStarts.load() == 0 && server.ordinaryOwners.size() == 1);

  const auto start = nowNs();
  OrdinaryWaitDeadline wait{OrdinaryWaitDeadline::beforeReceipt(start + 2'000'000'000)};
  wait.waitForJoin(start);
  server.notifyOrdinaryRoute("another-route/2");
  KJ_EXPECT(!server.takeOrdinaryRouteChanges().contains(pending->route));
  server.notifyOrdinaryRoute(oldKey);
  KJ_EXPECT(server.takeOrdinaryRouteChanges().contains(pending->route));
  wait.waitForJoin(start + OrdinaryWaitDeadline::HANDOFF_NS - 1);
  KJ_EXPECT(wait.expired(start + OrdinaryWaitDeadline::HANDOFF_NS - 1) == nullptr);
  KJ_EXPECT(kj::StringPtr(wait.expired(start + OrdinaryWaitDeadline::HANDOFF_NS)) ==
      "copy-handoff-timeout");
  sendRegistrationRefusal(pending->socket.get(), ThreadedServer::RegistrationResource::UNSPECIFIED,
      RegistrationUnavailableCause::COPY_HANDOFF_TIMEOUT);
  char reply[2];
  KJ_REQUIRE(read(node.get(), reply, sizeof(reply)) == sizeof(reply));
  KJ_EXPECT(reply[0] == 'U' &&
      reply[1] == static_cast<char>(RegistrationUnavailableCause::COPY_HANDOFF_TIMEOUT));

  node = nullptr;
  KJ_EXPECT(!ordinaryPeerCanWait(pending->socket.get()));
  pending.reset();
  KJ_EXPECT(fcntl(pair[1], F_GETFD) < 0 && errno == EBADF);
  KJ_EXPECT(server.ordinaryDescriptorsReserved.load() == descriptors);
  KJ_EXPECT(server.resources->memoryReserved.load() == memory);
  KJ_EXPECT(server.ordinaryOwnerStarts.load() == 0);

  KJ_SYSCALL(socketpair(AF_UNIX, SOCK_STREAM | SOCK_CLOEXEC, 0, pair));
  node = kj::AutoCloseFd(pair[0]);
  child = kj::AutoCloseFd(pair[1]);
  auto& owner = *server.ordinaryOwners.at(oldKey);
  owner.published = false;
  KJ_REQUIRE(!server.registerExecutionSocket(child, preface.asArray(), nullptr, &pending));
  KJ_REQUIRE(pending.has_value());
  KJ_EXPECT(pending->wait == PendingOrdinaryRegistration::Wait::STARTUP);
  child = kj::mv(pending->socket);
  KJ_REQUIRE(!server.registerExecutionSocket(child, preface.asArray(), nullptr, &pending));
  KJ_EXPECT(pending->socket.get() == pair[1]);
  KJ_EXPECT(server.ordinaryDescriptorsReserved.load() == descriptors + 1);
  KJ_EXPECT(server.resources->memoryReserved.load() == memory);

  int mailboxes[2];
  KJ_SYSCALL(socketpair(AF_UNIX, SOCK_STREAM | SOCK_CLOEXEC, 0, mailboxes));
  owner.notify = kj::AutoCloseFd(mailboxes[0]);
  owner.mailbox = kj::AutoCloseFd(mailboxes[1]);
  owner.published = true;
  owner.detaching = false;
  owner.loaded = true;
  child = kj::mv(pending->socket);
  KJ_REQUIRE(!server.registerExecutionSocket(child, preface.asArray(), nullptr, &pending));
  pending.reset();
  KJ_REQUIRE(owner.executionSockets.size() == 1 && child.get() < 0);
  KJ_EXPECT(owner.executionSockets.front().socket.get() == pair[1]);
  KJ_EXPECT(server.ordinaryDescriptorsReserved.load() == descriptors + 1);
  KJ_EXPECT(server.resources->memoryReserved.load() == memory);
  // The run loop takes this batch before checking the idle owner. Until the
  // first matching Open or disconnect, neither reclaimer can retire it.
  std::vector<IncomingExecutionSocket> handedOff;
  handedOff.swap(owner.executionSockets);
  owner.loaded = false;
  KJ_EXPECT(owner.unclaimedRegistrations == 1);
  KJ_EXPECT(!server.retireOrdinaryIfQuiet(owner));
  KJ_EXPECT(!server.retireIdleOrdinaryOwners());
  handedOff.clear();
  KJ_EXPECT(owner.unclaimedRegistrations == 0);
  KJ_EXPECT(server.ordinaryDescriptorsReserved.load() == descriptors);
  KJ_EXPECT(server.resources->memoryReserved.load() == memory);
  KJ_EXPECT(server.retireOrdinaryIfQuiet(owner));
}

KJ_TEST("a parked ordinary call stops waiting when its peer becomes readable") {
  int pair[2];
  KJ_SYSCALL(socketpair(AF_UNIX, SOCK_STREAM | SOCK_CLOEXEC, 0, pair));
  kj::AutoCloseFd node(pair[0]), child(pair[1]);
  KJ_EXPECT(ordinaryPeerCanWait(child.get()));
  const char byte = 'x';
  KJ_SYSCALL(write(node.get(), &byte, 1));
  KJ_EXPECT(!ordinaryPeerCanWait(child.get()));
  char remaining;
  KJ_REQUIRE(read(child.get(), &remaining, 1) == 1 && remaining == byte);
  KJ_EXPECT(ordinaryPeerCanWait(child.get()));
  node = nullptr;
  KJ_EXPECT(!ordinaryPeerCanWait(child.get()));
}

KJ_TEST("ordinary mailbox failure leaves the socket unacknowledged") {
  ThreadedServer server{1, "", "", -1, {}, {}, &initializeV8()};
  server.ready = true;
  server.ordinaryRssSampledAt = nowNs();
  server.ordinaryRssBytes = 1;
  auto owner = std::make_unique<ThreadedServer::OrdinaryOwner>("route/1");
  owner->published = true;
  owner->loaded = true;
  auto& target = *owner;
  server.ordinaryOwners.emplace(owner->key, std::move(owner));

  int pair[2];
  KJ_SYSCALL(socketpair(AF_UNIX, SOCK_STREAM | SOCK_CLOEXEC, 0, pair));
  kj::AutoCloseFd node(pair[0]), child(pair[1]);
  KJ_EXPECT(kj::runCatchingExceptions([&] { server.routeOrdinary(child, "route"); }) != kj::none);
  KJ_EXPECT(target.detaching && target.incoming.empty() && target.inFlight == 0);
  KJ_EXPECT(server.ordinaryDescriptorsReserved == 0 && child.get() >= 0);
  char receipt;
  const auto received = recv(node.get(), &receipt, 1, MSG_DONTWAIT);
  KJ_EXPECT(received == -1 && errno == EAGAIN);
}

KJ_TEST("platform durable plans pin the class and copy to the tenant") {
  JsonDoc input(kj::str(R"({"workerId":"alpha/:platform","format":"v2","versionId":"build-a",
      "definitionHash":"definition","contentHash":"package","cpuLimitMs":200,"memoryLimitMiB":64})"));
  JsonDoc otherTenant(kj::str(R"({"workerId":"beta/:platform","format":"v2","versionId":"build-a",
      "definitionHash":"definition","contentHash":"package","cpuLimitMs":200,"memoryLimitMiB":64})"));
  JsonDoc databaseWorker(kj::str(R"({"workerId":"alpha/__databases","format":"v2","versionId":"build-a",
      "definitionHash":"definition","contentHash":"package","cpuLimitMs":200,"memoryLimitMiB":64})"));
  JsonDoc bound(kj::str(R"({"workerId":"alpha/:platform","format":"v2","versionId":"build-a",
      "definitionHash":"definition","contentHash":"package","cpuLimitMs":200,"memoryLimitMiB":64,
      "variables":[{"name":"TENANT_SECRET","value":"fixture"}]})"));
  JsonDoc alpha(kj::str(R"({"tenant":"alpha","definitionName":"coworkerd:platform-test"})"));
  JsonDoc beta(kj::str(R"({"tenant":"beta","definitionName":"coworkerd:platform-test"})"));
  JsonDoc selection(kj::str(R"({"className":"Store"})"));
  JsonDoc otherClass(kj::str(R"({"className":"Other"})"));
  DurableRoute route{};
  route.open.className = "Store";
  route.open.definition = platformCopyKey(input.get(), alpha.get());
  KJ_EXPECT(platformDurablePlan(input.get(), alpha.get(), selection.get(), route));
  KJ_EXPECT(!platformDurablePlan(databaseWorker.get(), alpha.get(), selection.get(), route));
  KJ_EXPECT(platformCopyKey(otherTenant.get(), beta.get()) != route.open.definition);
  KJ_EXPECT(!platformDurablePlan(otherTenant.get(), beta.get(), selection.get(), route));
  KJ_EXPECT(!platformDurablePlan(input.get(), beta.get(), selection.get(), route));
  KJ_EXPECT(!platformDurablePlan(input.get(), alpha.get(), otherClass.get(), route));
  KJ_EXPECT(!platformDurablePlan(bound.get(), alpha.get(), selection.get(), route));
  route.open.definition = "wrong pin";
  KJ_EXPECT(!platformDurablePlan(input.get(), alpha.get(), selection.get(), route));
}

KJ_TEST("platform databases use the database Worker and a copy pinned to the specific object") {
  JsonDoc input(kj::str(R"({"workerId":"alpha/__databases","format":"v2","versionId":"build-a",
      "definitionHash":"definition","contentHash":"package","cpuLimitMs":200,"memoryLimitMiB":64,
      "durableObject":{"database":"first"}})"));
  JsonDoc platformWorker(kj::str(R"({"workerId":"alpha/:platform","format":"v2","versionId":"build-a",
      "definitionHash":"definition","contentHash":"package","cpuLimitMs":200,"memoryLimitMiB":64,
      "durableObject":{"database":"first"}})"));
  JsonDoc plan(kj::str(R"({"kind":"platformDurable","definitionName":"coworkerd:platform","tenant":"alpha"})"));
  JsonDoc otherTenant(kj::str(R"({"kind":"platformDurable","definitionName":"coworkerd:platform","tenant":"beta"})"));
  JsonDoc fixture(kj::str(R"({"kind":"platformDurable","definitionName":"coworkerd:platform-test","tenant":"alpha"})"));
  JsonDoc selection(kj::str(R"({"className":"SqlDatabase"})"));
  DurableRoute route{};
  route.key = {"namespace-one", "object-one"};
  route.open.className = "SqlDatabase";
  route.open.definition = platformCopyKey(input.get(), plan.get());
  KJ_EXPECT(!platformDurablePlan(input.get(), plan.get(), selection.get(), route));
  route.open.definition = platformCopyKey(input.get(), plan.get(), &route.key);
  KJ_EXPECT(platformDurablePlan(input.get(), plan.get(), selection.get(), route));
  KJ_EXPECT(!platformDurablePlan(platformWorker.get(), plan.get(), selection.get(), route));
  route.open.definition = platformCopyKey(input.get(), otherTenant.get(), &route.key);
  KJ_EXPECT(!platformDurablePlan(input.get(), otherTenant.get(), selection.get(), route));
  route.open.definition = platformCopyKey(input.get(), fixture.get(), &route.key);
  KJ_EXPECT(!platformDurablePlan(input.get(), fixture.get(), selection.get(), route));
  route.open.definition = platformCopyKey(input.get(), plan.get(), &route.key);
  route.key.namespaceId = "namespace-two";
  KJ_EXPECT(!platformDurablePlan(input.get(), plan.get(), selection.get(), route));
  route.key = {"namespace-one", "object-two"};
  KJ_EXPECT(!platformDurablePlan(input.get(), plan.get(), selection.get(), route));
}

KJ_TEST("unplaced copies return their home while used tenant copies can stay warm") {
  const auto database = PLATFORM_DATABASE_COPY_PREFIX + std::string(64, 'a');
  const auto tenant = std::string(64, 'a') + ":" + std::string(64, 'b');
  KJ_EXPECT(!shouldReleaseDurableCopy(1, false, database, false, false));
  KJ_EXPECT(!shouldReleaseDurableCopy(0, true, database, true, false));
  KJ_EXPECT(shouldReleaseDurableCopy(0, false, database, true, false));
  KJ_EXPECT(!shouldReleaseDurableCopy(1, false, tenant, false, false));
  KJ_EXPECT(shouldReleaseDurableCopy(0, false, tenant, false, false));
  KJ_EXPECT(!shouldReleaseDurableCopy(0, false, tenant, true, false));
  KJ_EXPECT(shouldReleaseDurableCopy(0, false, tenant, true, true));
}

KJ_TEST("above the admission ceiling a database replaces only a sufficient charge within the hard budget") {
  constexpr auto MiB = ResourceBudget::MiB;
  const auto budget = std::make_shared<ResourceBudget>(128 * MiB, 10, 4,
      ResourceBudget::ReclaimMode::NONE);
  auto idleDatabase = std::make_shared<ResourceReservation>(budget, 64, true);
  ResourceReservation ordinary(budget, 64);
  ResourceReservation otherTenant(budget, 64);
  ResourceReservation incoming(budget, 64, true);
  KJ_REQUIRE(idleDatabase->registerPreparation());
  KJ_REQUIRE(ordinary.registerPreparation());
  const auto aboveAdmission = budget->admissionMaximum + 1;
  KJ_REQUIRE(ordinary.allocateExternal(aboveAdmission - budget->memoryReserved.load()));
  KJ_EXPECT(!incoming.registerPreparation());
  KJ_EXPECT(!budget->replacementCeiling(
      ResourceBudget::PREPARATION_MEMORY - 1, ResourceBudget::PREPARATION_HEAP));
  const auto ceiling = idleDatabase->replacementCeiling();
  KJ_REQUIRE(ceiling == aboveAdmission);
  DatabasePreparationReplacement replacement{*ceiling};
  idleDatabase.reset();
  KJ_EXPECT(!otherTenant.registerPreparation(&replacement));
  KJ_EXPECT(!incoming.registerPreparation());
  KJ_REQUIRE(incoming.registerPreparation(&replacement));
  KJ_EXPECT(budget->memoryReserved.load() == aboveAdmission);
  KJ_EXPECT(budget->residents.load() == 2);

  // A measured increase can take total reserved memory above the hard ceiling.
  KJ_EXPECT(!budget->change(0, budget->memoryMaximum + 1 - aboveAdmission, 0, 0, false, true));
  KJ_EXPECT(!incoming.replacementCeiling());
  KJ_EXPECT(budget->memoryReserved.load() == budget->memoryMaximum + 1);
}

KJ_TEST("database retirement waits for the final reservation holder only until its deadline") {
  using Outcome = DatabaseRetirement::Outcome;
  constexpr auto MiB = ResourceBudget::MiB;
  const auto budget = std::make_shared<ResourceBudget>(128 * MiB, 1, 4,
      ResourceBudget::ReclaimMode::NONE);
  auto idleDatabase = std::make_shared<ResourceReservation>(budget, 64, true);
  KJ_REQUIRE(idleDatabase->registerPreparation());
  KJ_EXPECT(idleDatabase->replacementCeiling().has_value());
  const auto now = server::DurableAdmission::Clock::now();
  const auto deadline = now + std::chrono::seconds(1);
  const DatabaseRetirement victim{1, 1, 0, idleDatabase->returned, deadline, false};
  KJ_EXPECT(victim.outcome(now, true, false) == Outcome::REFUSED);
  KJ_EXPECT(victim.outcome(now, true, true) == Outcome::PENDING);
  auto lastHolder = idleDatabase;
  idleDatabase.reset();
  KJ_EXPECT(victim.outcome(now, false, false) == Outcome::PENDING);
  KJ_EXPECT(victim.outcome(deadline, false, false) == Outcome::EXPIRED);
  KJ_EXPECT(budget->residents.load() == 1);
  lastHolder.reset();
  KJ_EXPECT(victim.outcome(now, false, false) == Outcome::RELEASED);
  KJ_EXPECT(victim.outcome(deadline, false, false) == Outcome::RELEASED);
  KJ_EXPECT(budget->residents.load() == 0);
  KJ_EXPECT(budget->memoryReserved.load() == budget->baselineMemory);
}

KJ_TEST("a database preparation retires only one copy when competing work claims its budget") {
  constexpr auto MiB = ResourceBudget::MiB;
  const auto budget = std::make_shared<ResourceBudget>(128 * MiB, 2, 4,
      ResourceBudget::ReclaimMode::NONE);
  auto first = std::make_shared<ResourceReservation>(budget, 64, true);
  auto second = std::make_shared<ResourceReservation>(budget, 64, true);
  KJ_REQUIRE(first->registerPreparation());
  KJ_REQUIRE(second->registerPreparation());
  ResourceReservation competitor(budget, 64);
  ResourceReservation incoming(budget, 64, true);
  unsigned retirements = 0;
  auto retire = [&]() -> kj::Promise<std::shared_ptr<DatabasePreparationReplacement>> {
    if (++retirements == 1) {
      first.reset();
      KJ_REQUIRE(competitor.registerPreparation());
    } else {
      second.reset();
    }
    return std::make_shared<DatabasePreparationReplacement>(budget->admissionMaximum);
  };
  kj::EventLoop loop;
  kj::WaitScope waitScope(loop);
  KJ_EXPECT(!registerDurablePreparation(incoming, true, retire).wait(waitScope));
  KJ_EXPECT(retirements == 1);
  KJ_EXPECT(budget->residents.load() == 2);
  KJ_EXPECT(!incoming.registered);
}

KJ_TEST("one returned copy admits at most one replacement above the admission ceiling") {
  constexpr auto MiB = ResourceBudget::MiB;
  const auto budget = std::make_shared<ResourceBudget>(128 * MiB, 10, 4,
      ResourceBudget::ReclaimMode::NONE);
  auto victim = std::make_shared<ResourceReservation>(budget, 64, true);
  ResourceReservation live(budget, 64);
  ResourceReservation first(budget, 64, true);
  ResourceReservation second(budget, 64, true);
  KJ_REQUIRE(victim->registerPreparation());
  KJ_REQUIRE(live.registerPreparation());
  KJ_REQUIRE(live.allocateExternal(budget->admissionMaximum - budget->memoryReserved.load() +
      ResourceBudget::PREPARATION_MEMORY));
  KJ_REQUIRE(victim->allocateExternal(ResourceBudget::PREPARATION_MEMORY));
  const auto ceiling = victim->replacementCeiling();
  KJ_REQUIRE(ceiling.has_value());
  DatabasePreparationReplacement replacement{*ceiling};
  victim.reset();
  KJ_REQUIRE(first.registerPreparation(&replacement));
  KJ_EXPECT(!second.registerPreparation(&replacement));
  KJ_EXPECT(budget->memoryReserved.load() == budget->admissionMaximum +
      ResourceBudget::PREPARATION_MEMORY);
}

KJ_TEST("a returned preparation credit is available to the waiting database first") {
  constexpr auto MiB = ResourceBudget::MiB;
  const auto budget = std::make_shared<ResourceBudget>(128 * MiB, 10, 4,
      ResourceBudget::ReclaimMode::NONE);
  auto victim = std::make_shared<ResourceReservation>(budget, 64, true);
  ResourceReservation live(budget, 64);
  ResourceReservation competitor(budget, 64);
  ResourceReservation incoming(budget, 64, true);
  KJ_REQUIRE(victim->registerPreparation());
  KJ_REQUIRE(live.registerPreparation());
  KJ_REQUIRE(live.allocateExternal(budget->admissionMaximum - budget->memoryReserved.load()));
  budget->preferDatabasePreparation(server::DurableAdmission::Time::max());
  victim.reset();
  KJ_EXPECT(!competitor.registerPreparation());
  KJ_EXPECT(incoming.registerPreparation());
  KJ_EXPECT(budget->memoryReserved.load() == budget->admissionMaximum);
  live.freeExternal(ResourceBudget::PREPARATION_MEMORY);
  budget->preferDatabasePreparation(server::DurableAdmission::Clock::now());
  KJ_EXPECT(competitor.registerPreparation());
  KJ_EXPECT(budget->databasePreparationPreferredUntil == server::DurableAdmission::Time{});
}

KJ_TEST("a database replacement counts heap headroom lent after the victim was selected") {
  constexpr auto preparation = ResourceBudget::PREPARATION_MEMORY;
  const auto budget = std::make_shared<ResourceBudget>(128 * ResourceBudget::MiB, 2, 4,
      ResourceBudget::ReclaimMode::NONE);
  auto victim = std::make_shared<ResourceReservation>(budget, 64, true);
  ResourceReservation live(budget, 64);
  ResourceReservation incoming(budget, 64, true);
  KJ_REQUIRE(victim->registerPreparation());
  KJ_REQUIRE(live.registerPreparation());
  const auto beforeRelease = budget->memoryMaximum - 1;
  KJ_REQUIRE(live.allocateExternal(beforeRelease - budget->memoryReserved.load()));
  const auto ceiling = victim->replacementCeiling();
  KJ_REQUIRE(ceiling == beforeRelease);

  // Simulate two bytes lent to a heap before admission retries.
  budget->lent = 2;
  KJ_EXPECT(!victim->replacementCeiling());
  victim.reset();
  DatabasePreparationReplacement replacement{*ceiling};
  KJ_EXPECT(!incoming.registerPreparation(&replacement));
  KJ_EXPECT(!replacement.used);
  KJ_EXPECT(budget->memoryReserved.load() == beforeRelease - preparation);
  budget->lent = 1;
  KJ_REQUIRE(incoming.registerPreparation(&replacement));
  KJ_EXPECT(budget->memoryReserved.load() == beforeRelease);
  KJ_EXPECT(budget->memoryReserved.load() + budget->lent == budget->memoryMaximum);
}

KJ_TEST("lent heap leaves the ordinary admission ceiling available to a database replacement") {
  const auto budget = std::make_shared<ResourceBudget>(128 * ResourceBudget::MiB, 2, 4,
      ResourceBudget::ReclaimMode::NONE);
  auto victim = std::make_shared<ResourceReservation>(budget, 64, true);
  ResourceReservation live(budget, 64);
  KJ_REQUIRE(victim->registerPreparation());
  KJ_REQUIRE(live.registerPreparation());
  KJ_REQUIRE(live.allocateExternal(budget->admissionMaximum - budget->memoryReserved.load()));

  // Simulate the emergency headroom from an isolate's first near-heap-limit raise.
  budget->lent = MAX_SINGLE_HEAP_OBJECT;
  KJ_EXPECT(victim->replacementCeiling() == budget->admissionMaximum);
  victim.reset();
  {
    ResourceReservation ordinary(budget, 64, true);
    KJ_REQUIRE(ordinary.registerPreparation());
    KJ_EXPECT(budget->memoryReserved.load() == budget->admissionMaximum);
  }
  DatabasePreparationReplacement replacement{budget->admissionMaximum};
  ResourceReservation incoming(budget, 64, true);
  KJ_EXPECT(incoming.registerPreparation(&replacement));
  KJ_EXPECT(budget->memoryReserved.load() == budget->admissionMaximum);
}

struct GuardedClearFixture {
  ThreadedServer server{
    1, "", "d0:1", -1, kj::newInMemoryDirectory(kj::nullClock()), {}, &initializeV8()};
  ThreadState state;
  std::shared_ptr<Slot> slot = std::make_shared<Slot>();
  const std::string id = digest("guarded-clear"_kj.asBytes());
  std::shared_ptr<DurableTreeContext> tree = std::make_shared<DurableTreeContext>(DurableTreeContext{
    .state = state,
    .server = server,
    .slot = slot,
    .tree = 1,
    .uniqueKey = kj::str("coworkerd-do-root-v1-", id.c_str()),
    .storageId = kj::str(id.c_str()),
  });
  uint parent = tree->facetIndex().getId(0, "parent");
  kj::PromiseFulfillerPair<void> parentReply = kj::newPromiseAndFulfiller<void>();
  bool entered = false;
  bool resumed = false;
  kj::Own<DurableActorHooks> hooks = kj::refcounted<DurableActorHooks>(tree, parent, 1);

  kj::Rc<LocalFacet> child() {
    return hooks->getLocalFacet("child", [this]() -> kj::Promise<LocalFacet::StartInfo> {
      entered = true;
      co_await kj::mv(parentReply.promise);
      resumed = true;
      co_return LocalFacet::StartInfo{
        .actorClass = kj::rc<LocalActorClass>(slot, "Child"_kj, Frankenvalue()),
        .id = kj::str("child"),
      };
    });
  }
};

KJ_TEST("a facet that failed to start gives its place back while its handle lives") {
  GuardedClearFixture test;
  auto& ws = test.state.io.waitScope;
  // JavaScript keeps them until it collects its garbage.
  kj::Vector<kj::Rc<LocalFacet>> handles;
  for (uint i = 0; i < 100; ++i) {
    auto facet = test.hooks->getLocalFacet("child", []() -> kj::Promise<LocalFacet::StartInfo> {
      KJ_FAIL_REQUIRE("the store does not answer");
    });
    auto start = facet->openSocketFacet(0, "{}"_kj);
    KJ_REQUIRE(start.poll(ws));
    KJ_EXPECT_THROW_MESSAGE("the store does not answer", start.wait(ws));
    KJ_EXPECT(facet->isStopped() && test.tree->liveFacets == 0);
    handles.add(kj::mv(facet));
  }
  // One that is starting has its place.
  auto child = test.child();
  auto waiting = child->openSocketFacet(0, "{}"_kj);
  KJ_REQUIRE(!waiting.poll(ws) && test.entered && test.tree->liveFacets == 1);
}

KJ_TEST("a guarded clear refuses a start through a previously returned child handle") {
  GuardedClearFixture test;
  auto child = test.child();
  auto hold = test.hooks->beginGuardedClear();
  auto start = child->openSocketFacet(0, "{}"_kj);
  KJ_REQUIRE(start.poll(test.state.io.waitScope));
  KJ_EXPECT_THROW_MESSAGE("parent is being cleared", start.wait(test.state.io.waitScope));
  KJ_EXPECT(!test.entered && !child->busy());
}

KJ_TEST("a guarded clear rechecks a child start that outlives its caller") {
  GuardedClearFixture test;
  auto& ws = test.state.io.waitScope;
  auto child = test.child();
  {
    auto start = child->openSocketFacet(0, "{}"_kj);
    KJ_REQUIRE(!start.poll(ws) && test.entered && child->busy());
  }
  // The invocation was cancelled, but the shared initialization still
  // awaits the parent. Resume it while the clear owns the hold.
  KJ_REQUIRE(!child->busy());
  auto hold = test.hooks->beginGuardedClear();
  test.parentReply.fulfiller->fulfill();
  ws.poll();
  KJ_REQUIRE(test.resumed);
  hold = nullptr;
  // Join after release so only initialize(), not ensureStarted(), can
  // have rejected the in-flight start.
  auto result = child->openSocketFacet(0, "{}"_kj);
  KJ_REQUIRE(result.poll(ws));
  KJ_EXPECT_THROW_MESSAGE("parent is being cleared", result.wait(ws));
}

KJ_TEST("a guarded deleteAll refuses a child waiting on its parent before writing") {
  GuardedClearFixture test;
  auto& ws = test.state.io.waitScope;
  auto child = test.child();
  auto waiting = child->openSocketFacet(0, "{}"_kj);
  KJ_REQUIRE(!waiting.poll(ws) && test.entered && child->busy());

  auto& tree = *test.tree;
  auto db = tree.storage().open(tree.uniqueKey, tree.storageId, SqliteObserver::DEFAULT, test.parent);
  db->run("PRAGMA journal_mode=WAL; CREATE TABLE saved(v); INSERT INTO saved VALUES(42)");
  auto& connection = *db;
  db->setWalAdmission({kj::str(tree.uniqueKey), kj::str(tree.storageId), test.parent},
      [](const SqliteDatabase::WalProposal&) -> SqliteDatabase::WalDecision {
    KJ_FAIL_REQUIRE("a refused clear must not propose a write");
  });
  struct Guard final: ActorSqlite::Hooks {
    DurableActorHooks& owner;
    explicit Guard(DurableActorHooks& owner): owner(owner) {}
    kj::Own<void> beginGuardedClear() override { return owner.beginGuardedClear(); }
  } guard(*test.hooks);
  OutputGate gate;
  ActorSqlite actor(kj::mv(db), gate, [](SpanParent) -> kj::Promise<void> {
    return kj::READY_NOW;
  }, guard);
  KJ_EXPECT_THROW_MESSAGE("busy descendant facet", actor.deleteAll({}, nullptr));
  KJ_EXPECT(!actor.isCommitScheduled() && !gate.isBroken() && tree.clearing.empty());
  KJ_EXPECT(connection.run("SELECT v FROM saved").getInt(0) == 42);
  KJ_EXPECT(!waiting.poll(ws) && !test.resumed);
}

KJ_TEST("a guarded clear fences child starts and refuses stored descendants before clearing") {
  GuardedClearFixture test;
  auto& tree = test.tree;
  auto& hooks = test.hooks;
  auto parent = test.parent;
  auto& index = tree->facetIndex();
  auto child = index.getId(parent, "child");
  auto leaf = index.getId(child, "leaf");
  auto first = hooks->beginGuardedClear();
  auto second = hooks->beginGuardedClear();
  first = nullptr;
  tree->requireFacetStart(0);
  KJ_EXPECT_THROW_MESSAGE("parent is being cleared", tree->requireFacetStart(parent));
  KJ_EXPECT_THROW_MESSAGE("parent is being cleared", hooks->getLocalFacet("new", []()
      -> kj::Promise<Worker::Actor::FacetManager::StartInfo> { KJ_UNREACHABLE; }));
  second = nullptr;
  tree->requireFacetStart(parent);

  auto& storage = tree->storage();
  storage.open(tree->uniqueKey, tree->storageId, SqliteObserver::DEFAULT, leaf)
      ->run("CREATE TABLE saved(v); INSERT INTO saved VALUES(42)");
  tree->index = nullptr;
  KJ_EXPECT_THROW_MESSAGE("stored descendant facets", hooks->beginGuardedClear());
  tree->requireFacetStart(parent);
  auto db = storage.open(tree->uniqueKey, tree->storageId, SqliteObserver::DEFAULT, leaf);
  KJ_EXPECT(db->run("SELECT v FROM saved").getInt(0) == 42);
}

struct ObjectAdmissionFixture {
  using Admission = server::DurableAdmission;
  using Status = Admission::Status;
  using Time = Admission::Time;

  const Time now = Admission::Clock::now();
  const Time lease = now + std::chrono::seconds(5);
  const std::string identity;
  ThreadedServer server{3, "", identity, -1, {}, {}, &initializeV8(),
    server::DurablePlacementLimits{
      .treesPerCopy = 2,
      .placementBytes = 64,
      .busyThreshold = std::chrono::seconds(3),
    }};

  explicit ObjectAdmissionFixture(uint32_t target = 2, uint64_t memory = 256,
      std::string identity = ""): identity(std::move(identity)) {
    server.durableAdmission.emplace(Admission::Limits{
      .capacity = {.threads = 3, .descriptors = 32, .memory = memory},
      .tree = {.descriptors = 3, .memory = 16},
      .event = {.descriptors = 1, .memory = 4},
      .residentTarget = target,
      .mailboxDepth = 3,
      .mailboxBytes = 64,
      .sharedMailboxBytes = 1024,
    }, 1);
    for (uint64_t id = 1; id <= 3; ++id) {
      auto thread = std::make_unique<ThreadedServer::Thread>();
      thread->homeId = id;
      thread->home.emplace();
      server.durableHomes.emplace(id, std::move(thread));
    }
    server.ready.store(true);
  }

  ~ObjectAdmissionFixture() {
    for (const auto& [_, thread]: server.durableHomes) close(thread->wake);
  }

  static DurableRoute route(const char* object, const char* definition = nullptr) {
    return {{"tenant", object},
      {1, 1, 1, 1, definition ? definition : object, "Counter"}, {}, {}, {}};
  }

  Admission::Result queue(const DurableRoute& route, uint64_t bytes = 0) {
    return server.queueDurable(route, bytes, lease, now);
  }

  Admission::Ticket start(const DurableRoute& route) {
    const auto ticket = queue(route).ticket;
    KJ_REQUIRE(ticket.has_value());
    auto& table = *server.durableAdmission;
    const auto home = table.homeFor(ticket->tree);
    KJ_REQUIRE(home.has_value());
    KJ_REQUIRE(table.begin(*ticket, *home, route.key, route.open, now) ==
        Admission::Delivery::ACCEPTED);
    server.publishDurableRoot(*home, ticket->tree);
    server.durableHomes.at(*home)->home->warmDefinition = route.open.definition;
    return *ticket;
  }

  void finish(Admission::Ticket ticket, Time lastUse) {
    KJ_REQUIRE(server.finishDurable(ticket, false, lastUse));
  }
};

KJ_TEST("concurrent native registrations wait for an already claimed Durable retirement") {
  ObjectAdmissionFixture test(0, 16ull << 20, "d0:1");
  auto& server = test.server;
  auto& table = *server.durableAdmission;
  for (const auto* name: {"old-one", "old-two", "old-three"}) {
    test.finish(test.start(test.route(name)), test.now);
    KJ_REQUIRE(table.reserveAuxiliary(ThreadedServer::HOME_RESERVATION));
  }
  const auto before = table.state().reserved;
  const auto trees = table.state().trees;
  const auto namespaceId = digest("retirement-wait-namespace"_kj.asBytes());
  const auto expires = std::chrono::duration_cast<std::chrono::nanoseconds>(test.lease.time_since_epoch()).count();
  kj::Vector<kj::AutoCloseFd> sockets, peers;
  kj::Vector<kj::String> requests;
  std::array<std::optional<uint64_t>, 4> waits;
  for (unsigned i = 0; i < 4; ++i) {
    int descriptors[2];
    KJ_SYSCALL(socketpair(AF_UNIX, SOCK_STREAM | SOCK_CLOEXEC, 0, descriptors));
    sockets.add(kj::AutoCloseFd(descriptors[0]));
    peers.add(kj::AutoCloseFd(descriptors[1]));
    const auto objectId = digest(kj::str("incoming-", i).asBytes());
    capnp::MallocMessageBuilder registration;
    auto offer = registration.initRoot<threaded::rpc::NativeExecutionRegistration>();
    offer.setProcessIdentity("d0:1");
    offer.setProtocol(threaded::rpc::NATIVE_EXECUTION_SESSION_PROTOCOL);
    ExecutionEndpoint{uint64_t(i + 1), "retirement-wait-epoch", 1, 0, 0, 0}.write(offer.initEndpoint());
    offer.setReuseRegisteredSession(true);
    offer.setDurableRouteJson(kj::str(R"({"namespaceId":")", namespaceId.c_str(),
        R"(","objectId":")", objectId.c_str(), R"(","storageId":")", objectId.c_str(),
        R"(","uniqueKey":"retirement-wait-key","invocationId":"retirement-wait-call-)", i,
        R"(","generation":"1","dataEpoch":"1","shardEpoch":"1","openId":"1",
        "definition":"incoming-definition","className":"Counter","expiresMonotonicNs":")",
        expires, "\"}"));
    requests.add(capnp::JsonCodec().encode(offer.asReader()));
    const auto refusal = server.registerExecutionSocket(sockets[i], requests[i].asArray(), &waits[i]);
    KJ_REQUIRE(!refusal, "an existing retirement must not refuse a concurrent registration", i,
        refusal.has_value());
    KJ_REQUIRE(waits[i].has_value());
    KJ_EXPECT(sockets[i].get() >= 0);
    KJ_EXPECT(table.state().active == 0 && table.state().trees == trees);
  }
  KJ_REQUIRE(server.settlingPlacements.size() == 3);
  KJ_EXPECT(*waits[3] == 0, "the fourth socket owns no exclusive home claim");
  KJ_EXPECT(table.state().reserved.descriptors == before.descriptors + 4);
  const auto pending = table.state().reserved;
  // Retrying before progress neither creates another claim nor duplicates credits.
  KJ_REQUIRE(!server.registerExecutionSocket(sockets[3], requests[3].asArray(), &waits[3]));
  KJ_EXPECT(table.state().reserved == pending && server.settlingPlacements.size() == 3);
  const auto releasedHome = *waits[0];
  server.cancelSettlingPlacement(releasedHome, sockets[0].get());
  sockets[0] = kj::AutoCloseFd();
  waits[0].reset();
  KJ_REQUIRE(!server.registerExecutionSocket(sockets[3], requests[3].asArray(), &waits[3]));
  KJ_EXPECT(*waits[3] == releasedHome, "the unassigned waiter can claim the released victim");
  KJ_EXPECT(server.settlingPlacements.size() == 3);
  KJ_EXPECT(table.state().reserved.descriptors == before.descriptors + 3);
  for (unsigned i = 1; i < 4; ++i) {
    server.cancelSettlingPlacement(*waits[i], sockets[i].get());
    sockets[i] = kj::AutoCloseFd();
  }
  KJ_EXPECT(server.settlingPlacements.empty());
  KJ_EXPECT(!server.settlingPlacementDeadline());
  KJ_EXPECT(table.state().reserved == before);
  KJ_EXPECT(table.state().active == 0 && table.state().trees == trees);
}

KJ_TEST("unassigned native retirement waits preserve deadlines and return their credits") {
  for (unsigned scenario = 0; scenario < 5; ++scenario) {
    ObjectAdmissionFixture test(0, 16ull << 20, "d0:1");
    auto& server = test.server;
    auto& table = *server.durableAdmission;
    for (const auto* name: {"old-one", "old-two", "old-three"}) {
      test.finish(test.start(test.route(name)), test.now);
      KJ_REQUIRE(table.reserveAuxiliary(ThreadedServer::HOME_RESERVATION));
    }
    const auto before = table.state().reserved;
    const auto trees = table.state().trees;
    const auto namespaceId = digest("retirement-wait-namespace"_kj.asBytes());
    const auto registrationLease = scenario == 4 ? test.now + std::chrono::milliseconds(100) : test.lease;
    const auto expires = std::chrono::duration_cast<std::chrono::nanoseconds>(registrationLease.time_since_epoch()).count();
    kj::Vector<kj::AutoCloseFd> sockets, peers;
    kj::Vector<kj::String> requests;
    std::array<std::optional<uint64_t>, 4> waits;
    for (unsigned i = 0; i < 4; ++i) {
      int descriptors[2];
      KJ_SYSCALL(socketpair(AF_UNIX, SOCK_STREAM | SOCK_CLOEXEC, 0, descriptors));
      sockets.add(kj::AutoCloseFd(descriptors[0]));
      peers.add(kj::AutoCloseFd(descriptors[1]));
      const auto objectId = digest(kj::str("incoming-", i).asBytes());
      capnp::MallocMessageBuilder registration;
      auto offer = registration.initRoot<threaded::rpc::NativeExecutionRegistration>();
      offer.setProcessIdentity("d0:1");
      offer.setProtocol(threaded::rpc::NATIVE_EXECUTION_SESSION_PROTOCOL);
      ExecutionEndpoint{uint64_t(i + 1), "retirement-wait-epoch", 1, 0, 0, 0}.write(offer.initEndpoint());
      offer.setReuseRegisteredSession(true);
      offer.setDurableRouteJson(kj::str(R"({"namespaceId":")", namespaceId.c_str(),
          R"(","objectId":")", objectId.c_str(), R"(","storageId":")", objectId.c_str(),
          R"(","uniqueKey":"retirement-wait-key","invocationId":"retirement-wait-call-)", i,
          R"(","generation":"1","dataEpoch":"1","shardEpoch":"1","openId":"1",
          "definition":"incoming-definition","className":"Counter","expiresMonotonicNs":")",
          expires, "\"}"));
      requests.add(capnp::JsonCodec().encode(offer.asReader()));
      if (i == 3) break;
      const auto refusal = server.registerExecutionSocket(sockets[i], requests[i].asArray(), &waits[i]);
      KJ_REQUIRE(!refusal, "an existing retirement must not refuse a concurrent registration", i,
          refusal.has_value());
      KJ_REQUIRE(waits[i].has_value());
      KJ_EXPECT(sockets[i].get() >= 0);
      KJ_EXPECT(table.state().active == 0 && table.state().trees == trees);
    }
    KJ_REQUIRE(server.settlingPlacements.size() == 3);
    const auto claimed = table.state().reserved;
    if (scenario == 3) {
      // Exhaust descriptors too. The existing classifier still reports threads first.
      const server::DurableAdmission::Resources rest{.descriptors = 32 - claimed.descriptors};
      KJ_REQUIRE(table.reserveAuxiliary(rest));
      const auto refused = server.registerExecutionSocket(sockets[3], requests[3].asArray(), &waits[3]);
      KJ_REQUIRE(refused.has_value());
      KJ_EXPECT(*refused == ThreadedServer::RegistrationResource::THREADS);
      KJ_EXPECT(!waits[3] && server.reclamationRegistrations.empty());
      table.releaseAuxiliary(rest);
      KJ_EXPECT(table.state().reserved == claimed);
    } else {
      const auto attempted = ObjectAdmissionFixture::Admission::Clock::now();
      KJ_REQUIRE(!server.registerExecutionSocket(sockets[3], requests[3].asArray(), &waits[3]));
      KJ_REQUIRE(waits[3] == ThreadedServer::UNASSIGNED_SETTLING_HOME);
      const auto deadline = server.reclamationRegistrations.at(sockets[3].get()).deadline;
      KJ_EXPECT(deadline <= registrationLease && deadline <=
          ObjectAdmissionFixture::Admission::Clock::now() + std::chrono::seconds(2));
      KJ_EXPECT(deadline >= attempted);
      if (scenario == 4) KJ_EXPECT(deadline == registrationLease);
      const auto held = table.state().reserved;
      KJ_REQUIRE(!server.registerExecutionSocket(sockets[3], requests[3].asArray(), &waits[3]));
      KJ_EXPECT(server.reclamationRegistrations.at(sockets[3].get()).deadline == deadline);
      KJ_EXPECT(table.state().reserved == held);
      if (scenario == 1) {
        // Move only the saved deadline into the past, without sleeping or changing the route lease.
        server.reclamationRegistrations.at(sockets[3].get()).deadline = attempted - std::chrono::seconds(1);
        KJ_EXPECT(server.registerExecutionSocket(sockets[3], requests[3].asArray(), &waits[3]) ==
            ThreadedServer::RegistrationResource::THREADS);
        KJ_EXPECT(!waits[3]);
      } else if (scenario == 2) {
        // All selected homes lost eligibility; waiting must not become an indefinite queue.
        for (auto& [_, claim]: server.settlingPlacements) claim.phase = ThreadedServer::SettlingPlacement::Phase::LOST;
        for (auto& [_, thread]: server.durableHomes) thread->home->reclaiming = true;
        KJ_EXPECT(server.registerExecutionSocket(sockets[3], requests[3].asArray(), &waits[3]) ==
            ThreadedServer::RegistrationResource::THREADS);
        KJ_EXPECT(!waits[3]);
      } else {
        server.cancelSettlingPlacement(*waits[3], sockets[3].get());
        waits[3].reset();
      }
      KJ_EXPECT(server.reclamationRegistrations.empty());
      KJ_EXPECT(table.state().reserved == claimed);
    }
    for (unsigned i = 0; i < 3; ++i) server.cancelSettlingPlacement(*waits[i], sockets[i].get());
    KJ_EXPECT(server.settlingPlacements.empty() && server.reclamationRegistrations.empty());
    KJ_EXPECT(!server.settlingPlacementDeadline());
    KJ_EXPECT(table.state().reserved == before);
    KJ_EXPECT(table.state().active == 0 && table.state().trees == trees);
  }
}

KJ_TEST("a new native peer reaches the exact closing Durable home without admitting an event") {
  using Admission = server::DurableAdmission;
  ObjectAdmissionFixture test(0, 8ull << 20, "d0:1");
  auto& server = test.server;
  auto& table = *server.durableAdmission;
  const auto namespaceId = digest("closing-peer-namespace"_kj.asBytes());
  const auto objectId = digest("closing-peer-object"_kj.asBytes());
  const DurableRoute route{{namespaceId, objectId}, {1, 1, 1, 1, "closing-peer-definition", "Counter"}};
  const auto first = test.start(route);
  const auto home = *table.homeFor(first.tree);
  test.finish(first, test.now);
  KJ_REQUIRE(table.stopIdleTree(first.tree, home));
  KJ_REQUIRE(!table.assignedHome(route.key, route.open));
  const auto before = table.state().reserved;
  const auto expires = std::chrono::duration_cast<std::chrono::nanoseconds>(test.lease.time_since_epoch()).count();
  const ExecutionEndpoint requested{7, "closing-peer-epoch", 1, 0, 0, 0};
  auto preface = [&](uint64_t openId) {
    capnp::MallocMessageBuilder registration;
    auto offer = registration.initRoot<threaded::rpc::NativeExecutionRegistration>();
    offer.setProcessIdentity("d0:1");
    offer.setProtocol(threaded::rpc::NATIVE_EXECUTION_SESSION_PROTOCOL);
    requested.write(offer.initEndpoint());
    offer.setReuseRegisteredSession(true);
    offer.setDurableRouteJson(kj::str(R"({"namespaceId":")", namespaceId.c_str(),
        R"(","objectId":")", objectId.c_str(), R"(","storageId":")", objectId.c_str(),
        R"(","uniqueKey":"closing-peer-key","invocationId":"closing-peer-call",
        "generation":"1","dataEpoch":"1","shardEpoch":"1","openId":")", openId,
        R"(","definition":"closing-peer-definition","className":"Counter","expiresMonotonicNs":")",
        expires, "\"}"));
    return capnp::JsonCodec().encode(offer.asReader());
  };
  auto socket = [] {
    int descriptors[2];
    KJ_SYSCALL(socketpair(AF_UNIX, SOCK_STREAM | SOCK_CLOEXEC, 0, descriptors));
    return std::pair(kj::AutoCloseFd(descriptors[0]), kj::AutoCloseFd(descriptors[1]));
  };
  auto [stale, stalePeer] = socket();
  auto wrong = preface(2);
  KJ_EXPECT(server.registerExecutionSocket(stale, wrong.asArray()) == ThreadedServer::RegistrationResource::UNSPECIFIED);
  KJ_EXPECT(stale.get() >= 0 && table.state().reserved == before);

  auto [child, peer] = socket();
  auto request = preface(1);
  const auto refusal = server.registerExecutionSocket(child, request.asArray());
  KJ_REQUIRE(!refusal, "an exact closing route must reach its existing home", refusal.has_value());
  KJ_EXPECT(child.get() < 0);
  auto& incoming = server.durableHomes.at(home)->home->executionSockets;
  KJ_REQUIRE(incoming.size() == 1);
  KJ_EXPECT(incoming.front().endpoint.nodeOwner == requested.nodeOwner);
  KJ_EXPECT(incoming.front().endpoint.owner == home);
  KJ_EXPECT(incoming.front().durableRegistration.get() == nullptr);
  KJ_EXPECT(table.state().active == 0 && table.state().trees == 1);
  KJ_EXPECT(!table.assignedHome(route.key, route.open));
  KJ_EXPECT(table.queueForHome(route.key, route.open, home, 0, test.lease, test.now, true).status ==
      Admission::Status::RETIRING, "registration does not resume a closing tree or admit execution");
  incoming.clear();
  KJ_EXPECT(table.state().reserved == before);
  KJ_EXPECT(server.durableNativeSocketReserved.descriptors == 0);
  KJ_EXPECT(server.durableNativeSocketReserved.memory == 0);
}

KJ_TEST(
    "an answered socket event releases its mailbox place and retains its charged background bytes") {
  using Admission = server::DurableAdmission;
  using Idle = server::DurableIdleLifecycle;
  ObjectAdmissionFixture test(0, 2048);
  auto& server = test.server;
  auto& table = *server.durableAdmission;
  const auto route = test.route("socket-background");
  const auto ticket =
      table.queueForHome(route.key, route.open, 1, 7, test.lease, test.now, true).ticket;
  KJ_REQUIRE(ticket.has_value());
  KJ_REQUIRE(table.publishHome(ticket->tree, 1));
  KJ_REQUIRE(
      table.begin(*ticket, 1, route.key, route.open, test.now) == Admission::Delivery::ACCEPTED);
  const auto before = table.state().reserved;
  KJ_REQUIRE(table.state().active == 1);

  ThreadState state;
  state.durableHome = 1;
  auto idle = std::make_shared<Idle>(test.now, std::chrono::seconds(70));
  state.durableRoots.emplace(ticket->tree, ThreadState::DurableRoot{.idle = idle});
  KJ_DEFER(state.durableRoots.clear());
  const auto pending = idle->pendingStarted(test.now);
  const auto answeredAt = test.now + std::chrono::seconds(2);
  std::optional<Admission::Resources> foreground;
  struct Response final: kj::HttpService::Response {
    bool sent = false;
    kj::Own<kj::AsyncOutputStream> send(
        uint status, kj::StringPtr, const kj::HttpHeaders&, kj::Maybe<uint64_t> size) override {
      KJ_EXPECT(status == 204 && size == uint64_t{0});
      sent = true;
      return kj::heap<kj::NullStream>();
    }
    kj::Own<kj::WebSocket> acceptWebSocket(const kj::HttpHeaders&) override {
      KJ_UNREACHABLE;
    }
  } response;
  ExecutionStart execution;
  execution.detachDurableForeground = [&] {
    KJ_EXPECT(response.sent, "the event is answered before its foreground is detached");
    server.detachDurableForeground(state, *ticket, foreground, answeredAt);
  };
  DurableSocketHttp::answer(response, *state.headers, &execution);
  KJ_REQUIRE(foreground.has_value());
  KJ_EXPECT(table.state().active == 0 && table.state().waitingBytes == 0);
  KJ_EXPECT(table.state().reserved == before);
  KJ_EXPECT(foreground->memory > 0 && server.durableRetainedAttemptBytes == foreground->memory);
  KJ_EXPECT(idle->idleSince() == answeredAt);
  server.detachDurableForeground(state, *ticket, foreground, answeredAt + std::chrono::seconds(1));
  KJ_EXPECT(
      server.durableRetainedAttemptBytes == foreground->memory && idle->idleSince() == answeredAt);
  const auto next = table.queueForHome(route.key, route.open, 1, 0, test.lease, answeredAt).ticket;
  KJ_REQUIRE(next.has_value());
  KJ_EXPECT(
      table.begin(*next, 1, route.key, route.open, answeredAt) == Admission::Delivery::ACCEPTED);
  KJ_EXPECT(table.complete(*next, 1));
  KJ_EXPECT(idle->check(test.now + std::chrono::minutes(15) - std::chrono::seconds(1), false,
                false) == Idle::Decision::WAIT);
  KJ_EXPECT(idle->check(test.now + std::chrono::minutes(15), false, false) ==
      Idle::Decision::CANCEL_PENDING);
  idle->pendingFinished(pending, answeredAt);
  KJ_EXPECT(
      idle->check(answeredAt + Admission::IDLE_DELAY, false, false) == Idle::Decision::RETIRE);
  table.releaseAuxiliary(*foreground);
  server.durableRetainedAttemptBytes -= foreground->memory;
  KJ_EXPECT(server.durableRetainedAttemptBytes == 0);
}

KJ_TEST("a registered first open keeps its home while later registrations see the reserved slots") {
  using Admission = ObjectAdmissionFixture::Admission;
  using Placement = ThreadedServer::HomePlacement;
  ObjectAdmissionFixture test(0, 2048);
  auto& server = test.server;
  auto& table = *server.durableAdmission;
  auto first = test.route("first", "shared-definition");
  const auto second = test.route("second", "shared-definition");
  const auto third = test.route("third", "shared-definition");
  const auto other = test.route("other", "different-definition");
  kj::Own<DurableRegistrationHandoff> firstWaiter;

  {
    std::lock_guard lock(server.durableRoutingMutex);
    KJ_REQUIRE(server.findDurableHome(first, false, test.now) == 1);
    firstWaiter = server.holdDurableRegistration(first, 1, test.lease, 24, nullptr);
    KJ_EXPECT(server.findDurableHome(other, false, test.now) == 2);
    KJ_REQUIRE(server.findDurableHome(second, false, test.now) == 1);
    server.bindDurableRegistration(second, 1, test.lease, 24);
    // A new selection now takes another home even though neither open has run.
    KJ_EXPECT(server.findDurableHome(third, false, test.now) == 2);
    KJ_EXPECT(server.findDurableHome(first, false, test.now) == 2);

    auto wrong = first;
    ++wrong.open.dataEpoch;
    const auto stale = table.queueForHome(wrong.key, wrong.open, 1, 0, test.lease, test.now, true);
    KJ_REQUIRE(stale.ticket.has_value());
    const char* refusal = nullptr;
    KJ_EXPECT(server.reserveDurableHome(wrong, *stale.ticket, false, test.now, refusal, 1) == Placement::REFUSED);
    KJ_EXPECT(kj::StringPtr(refusal) == "home-changed");
    KJ_REQUIRE(table.refuseWaiting(*stale.ticket, false));
    KJ_REQUIRE(table.releaseUnassigned(stale.ticket->tree));

    const auto open = table.queueForHome(first.key, first.open, 1, 0, test.lease, test.now, true);
    KJ_REQUIRE(open.ticket.has_value());
    refusal = nullptr;
    KJ_REQUIRE(server.reserveDurableHome(first, *open.ticket, false, test.now, refusal, 1) == Placement::PLACED);
    KJ_EXPECT(table.assignedHome(first.key, first.open) == 1);
    KJ_EXPECT(table.queueForHome(first.key, first.open, 2, 0, test.lease, test.now, true).status == Admission::Status::STALE);
    KJ_EXPECT(!server.durableRegistrations.contains(first.key));
    KJ_EXPECT(server.durableHomes.at(1)->home->registeredTrees == 1);
    KJ_EXPECT(table.state().reserved.memory == 16 + 4 + 24);
  }

  firstWaiter = nullptr;
  KJ_EXPECT(table.state().reserved.memory == 16 + 4 + 24);

  server.expireDurableAdmissions(test.lease);
  KJ_EXPECT(server.durableRegistrations.empty());
  KJ_EXPECT(server.durableHomes.at(1)->home->registeredTrees == 0);
  KJ_EXPECT(table.state().reserved.memory == 16);
}

KJ_TEST("the final expired registration wakes its empty home without an idle tick") {
  ObjectAdmissionFixture test(0, 2048);
  auto& server = test.server;
  auto& home = *server.durableHomes.at(1)->home;
  const auto first = test.route("first", "same-worker");
  const auto second = test.route("second", "same-worker");
  const auto firstExpiry = test.now + std::chrono::seconds(1);
  const auto secondExpiry = test.now + std::chrono::seconds(2);
  pollfd notification{server.durableHomes.at(1)->wake, POLLIN, 0};
  KJ_REQUIRE(poll(&notification, 1, 0) == 0);
  {
    std::lock_guard lock(server.durableRoutingMutex);
    server.bindDurableRegistration(first, 1, firstExpiry, 24);
    server.bindDurableRegistration(second, 1, secondExpiry, 24);
  }
  server.expireDurableAdmissions(firstExpiry);
  KJ_EXPECT(home.registeredTrees == 1);
  KJ_EXPECT(server.durableAdmission->state().reserved.memory == 24);
  KJ_EXPECT(poll(&notification, 1, 0) == 0);
  server.expireDurableAdmissions(secondExpiry);
  KJ_EXPECT(home.registeredTrees == 0);
  KJ_EXPECT(server.durableAdmission->state().reserved.memory == 0);
  KJ_REQUIRE(poll(&notification, 1, 0) == 1);
  uint64_t notices;
  KJ_SYSCALL(read(notification.fd, &notices, sizeof(notices)));
  KJ_EXPECT(notices == 1);
  server.expireDurableAdmissions(secondExpiry);
  KJ_EXPECT(poll(&notification, 1, 0) == 0);

  // Reaping can release an unclaimed binding after its loop and wake descriptor closed.
  server.durableHomes.at(1)->descriptor.store(ThreadedServer::STOPPED);
  const auto stopped = test.route("stopped", "same-worker");
  {
    std::lock_guard lock(server.durableRoutingMutex);
    server.bindDurableRegistration(stopped, 1, test.lease, 24);
    KJ_EXPECT(server.findDurableRegistration(stopped.key, test.lease) == nullptr);
  }
  KJ_EXPECT(home.registeredTrees == 0);
  KJ_EXPECT(server.durableAdmission->state().reserved.memory == 0);
  KJ_EXPECT(poll(&notification, 1, 0) == 0);
}

KJ_TEST("durable registration credit follows the lookup socket, session and lease") {
  ObjectAdmissionFixture test(0, 2048);
  auto& server = test.server;
  auto& table = *server.durableAdmission;
  const auto route = test.route("first");
  constexpr uint64_t base = 24;
  constexpr auto holder = ThreadedServer::DURABLE_REGISTRATION_HOLDER_BYTES;
  auto hold = [&](auto now, auto until) {
    std::lock_guard lock(server.durableRoutingMutex);
    return server.holdDurableRegistration(route, 1, until, base,
        server.findDurableRegistration(route.key, now));
  };

  auto abandoned = hold(test.now, test.lease);
  KJ_EXPECT(table.state().reserved.memory == base + holder);
  abandoned = nullptr;
  KJ_EXPECT(server.durableRegistrations.empty());
  KJ_EXPECT(table.state().reserved.memory == 0);

  auto primary = hold(test.now, test.lease);
  auto lookup = hold(test.now, test.lease);
  KJ_REQUIRE(primary->stage(1) == DurableRegistrationHandoff::Result::STAGED);
  primary->finish(true);
  KJ_REQUIRE(lookup->stage(1) == DurableRegistrationHandoff::Result::STAGED);
  lookup->finish(true);
  KJ_EXPECT(table.state().reserved.memory == base + holder);
  auto another = hold(test.now, test.lease);
  server.closeDurableRegistrationSession(1, 1);
  KJ_EXPECT(table.state().reserved.memory == base + holder);
  KJ_REQUIRE(another->stage(2) == DurableRegistrationHandoff::Result::STAGED);
  another->finish(true);
  server.closeDurableRegistrationSession(1, 2);
  KJ_EXPECT(server.durableRegistrations.empty());
  KJ_EXPECT(table.state().reserved.memory == 0);

  auto expired = hold(test.now, test.lease);
  auto laterLookup = hold(test.now, test.lease + std::chrono::seconds(5));
  KJ_REQUIRE(laterLookup->stage(3) == DurableRegistrationHandoff::Result::STAGED);
  laterLookup->finish(true);
  server.expireDurableAdmissions(test.lease);
  auto replacement = hold(test.lease, test.lease + std::chrono::seconds(5));
  expired = nullptr;
  KJ_EXPECT(server.durableHomes.at(1)->home->registeredTrees == 1);
  KJ_EXPECT(table.state().reserved.memory == base + holder);
  replacement = nullptr;
  KJ_EXPECT(server.durableRegistrations.empty());
  KJ_EXPECT(table.state().reserved.memory == 0);
}

KJ_TEST("a cold database claims the home reserved for its first open") {
  using Admission = ObjectAdmissionFixture::Admission;
  using Placement = ThreadedServer::HomePlacement;
  ObjectAdmissionFixture test(0, 2048);
  auto& server = test.server;
  auto& table = *server.durableAdmission;
  auto database = test.route("database", "platform-object-v1:database");
  database.open.className = "SqlDatabase";
  const auto competitor = test.route("ordinary");
  constexpr uint64_t routeBytes = 24;
  kj::Own<DurableRegistrationHandoff> registration;
  {
    std::lock_guard lock(server.durableRoutingMutex);
    KJ_REQUIRE(server.findDurableHome(database, true, test.now) == 1);
    registration = server.holdDurableRegistration(database, 1, test.lease, routeBytes, nullptr, true);
    KJ_EXPECT(server.findDurableHome(competitor, false, test.now) == 2);
  }
  KJ_REQUIRE(registration->stage(9) == DurableRegistrationHandoff::Result::STAGED);
  registration->finish(true);
  kj::Own<DurableRegistrationHandoff> writing, waiting;
  {
    std::lock_guard lock(server.durableRoutingMutex);
    auto* binding = server.findDurableRegistration(database.key, Admission::Clock::now());
    KJ_REQUIRE(binding != nullptr);
    writing = server.holdDurableRegistration(database, 1, test.lease, routeBytes, binding, true);
    waiting = server.holdDurableRegistration(database, 1, test.lease, routeBytes, binding, true);
  }
  KJ_REQUIRE(writing->stage(11) == DurableRegistrationHandoff::Result::STAGED);
  {
    std::lock_guard lock(server.durableRoutingMutex);
    const auto now = Admission::Clock::now();
    const auto* binding = server.findDurableRegistration(database.key, now);
    KJ_REQUIRE(binding != nullptr);
    KJ_EXPECT(binding->until <= now + DATABASE_FIRST_OPEN_LIMIT);
    KJ_EXPECT(binding->until < test.lease);
    const auto open = table.queueForHome(database.key, database.open, 1, 0, test.lease, now, true, true);
    KJ_REQUIRE(open.ticket.has_value());
    const char* refusal = nullptr;
    KJ_REQUIRE(server.reserveDurableHome(database, *open.ticket, true, now, refusal, 1) == Placement::PLACED);
    KJ_EXPECT(table.assignedHome(database.key, database.open) == 1);
    KJ_EXPECT(!server.durableRegistrations.contains(database.key));
    KJ_EXPECT(table.state().reserved.memory == 20);
  }

  // Placement returns the credits of both lookup sockets. Their callbacks
  // cannot transfer the old binding after that point.
  writing->finish(true);
  KJ_EXPECT(waiting->stage(13) == DurableRegistrationHandoff::Result::PLACED);
  KJ_EXPECT(table.state().reserved.memory == 20);

  auto second = test.route("second", "platform-object-v1:second");
  second.open.className = "SqlDatabase";
  kj::Own<DurableRegistrationHandoff> abandoned;
  {
    std::lock_guard lock(server.durableRoutingMutex);
    abandoned = server.holdDurableRegistration(second, 2, test.lease, routeBytes, nullptr, true);
  }
  KJ_REQUIRE(abandoned->stage(10) == DurableRegistrationHandoff::Result::STAGED);
  abandoned->finish(true);
  server.expireDurableAdmissions(Admission::Clock::now() + DATABASE_FIRST_OPEN_LIMIT);
  KJ_EXPECT(server.durableHomes.at(2)->home->registeredTrees == 0);
  KJ_EXPECT(table.state().reserved.memory == 20);
}

KJ_TEST("a home that cannot place releases a registration binding exactly once") {
  using Action = server::DurablePressure::Action;
  ObjectAdmissionFixture test(0, 2048);
  auto& server = test.server;
  auto& home = *server.durableHomes.at(1)->home;
  const auto route = test.route("new-object");
  auto hold = [&] {
    std::lock_guard lock(server.durableRoutingMutex);
    return server.holdDurableRegistration(route, 1, test.lease, 24, nullptr);
  };

  auto wal = hold();
  home.walFull = true;
  {
    std::lock_guard lock(server.durableRoutingMutex);
    KJ_EXPECT(server.findDurableRegistration(route.key, test.now) == nullptr);
    KJ_EXPECT(server.findDurableHome(route, false, test.now) == 2);
  }
  KJ_EXPECT(home.registeredTrees == 0);
  KJ_EXPECT(server.durableAdmission->state().reserved.memory == 0);
  KJ_EXPECT(wal->stage(2) == DurableRegistrationHandoff::Result::UNAVAILABLE);
  KJ_EXPECT(server.durableAdmission->state().reserved.memory == 0);

  home.walFull = false;
  auto reset = hold();
  KJ_REQUIRE(home.pressure.sample(true, true, false) == Action::CLOSE_PLACEMENT);
  KJ_REQUIRE(home.pressure.sample(true, true, false) == Action::RESET);
  server.expireDurableAdmissions(test.now);
  KJ_EXPECT(home.registeredTrees == 0);
  KJ_EXPECT(server.durableAdmission->state().reserved.memory == 0);
  reset = nullptr;
  KJ_EXPECT(server.durableAdmission->state().reserved.memory == 0);
}

KJ_TEST("an unbound open can place on its authenticated home after copy reset") {
  using Action = server::DurablePressure::Action;
  using Placement = ThreadedServer::HomePlacement;
  ObjectAdmissionFixture test(0, 2048);
  auto& server = test.server;
  auto& table = *server.durableAdmission;
  auto& home = *server.durableHomes.at(2)->home;
  const auto route = test.route("object");
  std::lock_guard lock(server.durableRoutingMutex);
  KJ_REQUIRE(home.pressure.sample(true, true, false) == Action::CLOSE_PLACEMENT);
  KJ_REQUIRE(home.pressure.sample(true, true, false) == Action::RESET);
  KJ_EXPECT(!server.canPlaceDurableOnHome(route, false, 2, test.now));
  home.pressure.closed();
  KJ_REQUIRE(server.findDurableHome(route, false, test.now) == 1);
  const auto open = table.queueForHome(route.key, route.open, 2, 0, test.lease, test.now, true);
  KJ_REQUIRE(open.ticket.has_value());
  const char* refusal = nullptr;
  KJ_REQUIRE(server.reserveDurableHome(route, *open.ticket, false, test.now, refusal, 2) == Placement::PLACED);
  KJ_EXPECT(table.assignedHome(route.key, route.open) == 2);
  KJ_EXPECT(server.durableRegistrations.empty());
  KJ_EXPECT(home.reservedTrees == 1 && home.registeredTrees == 0);
}

KJ_TEST("a late cold database open gets a matching fenced receipt on its peer") {
  using Admission = server::DurableAdmission;
  using Refusal = threaded::rpc::NativeExecutionRefusal;
  int parent[2];
  KJ_SYSCALL(socketpair(AF_UNIX, SOCK_STREAM | SOCK_CLOEXEC, 0, parent));
  kj::AutoCloseFd parentSocket(parent[0]), parentPeer(parent[1]);
  ThreadedServer server{
    1, "", "d0:1", parentSocket.get(), kj::newInMemoryDirectory(kj::nullClock()), {}, &initializeV8()};
  kj::AutoCloseFd manager(eventfd(0, EFD_CLOEXEC | EFD_NONBLOCK));
  KJ_REQUIRE(manager.get() >= 0);
  server.managerWake = manager.get();
  server.ready = true;
  auto home = std::make_unique<ThreadedServer::Thread>();
  kj::AutoCloseFd homeWake(home->wake);
  home->homeId = 1;
  home->home.emplace();
  server.durableHomes.emplace(1, std::move(home));

  const auto namespaceId = digest("database-namespace"_kj.asBytes());
  const auto objectId = digest("database-object"_kj.asBytes());
  const DurableRoute route{{namespaceId, objectId}, {1, 1, 1, 1, "platform-object-v1:late", "SqlDatabase"}};
  kj::Own<DurableRegistrationHandoff> binding;
  {
    std::lock_guard lock(server.durableRoutingMutex);
    binding = server.holdDurableRegistration(route, 1, Admission::Clock::now() +
        std::chrono::seconds(2), 100, nullptr, true);
  }

  ThreadState state;
  state.durableHome = 1;
  const ExecutionEndpoint offer{0, "fixture-epoch", 1, 1, 1, 0};
  int sockets[2];
  KJ_SYSCALL(socketpair(AF_UNIX, SOCK_STREAM | SOCK_CLOEXEC | SOCK_NONBLOCK, 0, sockets));
  auto node = state.io.lowLevelProvider->wrapSocketFd(kj::AutoCloseFd(sockets[0]));
  state.tasks.add(server.serveExecutionSocket(state,
      {.socket = kj::AutoCloseFd(sockets[1]), .endpoint = offer, .durableRegistration = kj::mv(binding)}));
  auto& wait = state.io.waitScope;
  auto& timer = state.io.provider->getTimer();
  kj::byte accepted;
  timer.timeoutAfter(2 * kj::SECONDS, node->read(kj::arrayPtr(&accepted, 1))).wait(wait);
  KJ_REQUIRE(accepted == 'A');
  auto acceptedEndpoint = timer.timeoutAfter(2 * kj::SECONDS, capnp::readMessage(*node)).wait(wait);
  const auto endpoint = ExecutionEndpoint::read(acceptedEndpoint->getRoot<threaded::rpc::NativeExecutionEndpoint>());
  capnp::TwoPartyClient rpc(*node);
  auto bootstrap = rpc.bootstrap().castAs<threaded::rpc::NativeExecutionSession>();
  const auto peerKey = std::pair(endpoint.nodeOwner, endpoint.nodeIncarnation);
  {
    std::lock_guard lock(server.durableRoutingMutex);
    KJ_REQUIRE(server.durableRegistrations.at(route.key).sessions.contains(endpoint.sessionIncarnation));
    KJ_REQUIRE(state.executionPeers.at(peerKey).databaseBindingToClaim() != 0);
  }
  const auto expires = nowNs() + 2'000'000'000;
  server.expireDurableAdmissions(Admission::Clock::now() + DATABASE_FIRST_OPEN_LIMIT);
  KJ_EXPECT(server.durableAdmission->state().reserved == Admission::Resources{});
  auto request = bootstrap.openRequest();
  auto attempt = request.initAttempt();
  endpoint.write(attempt.initEndpoint());
  attempt.setInvocationId("database-late-open");
  attempt.setSequence(1);
  request.setBudgetTicket(17);
  request.setCfBlobJson(kj::str(R"({"invocationId":"database-late-open","sqlDeadlineMonotonicNs":")",
      expires, R"(","durableTestRoute":{"namespaceId":")", namespaceId.c_str(), R"(","objectId":")",
      objectId.c_str(), R"(","storageId":")", objectId.c_str(), R"(","uniqueKey":"fixture-key",
      "generation":"1","dataEpoch":"1","shardEpoch":"1","openId":"1","definition":"platform-object-v1:late",
      "className":"SqlDatabase","invocationId":"database-late-open","expiresMonotonicNs":")", expires, "\"}}"));
  auto receipt = timer.timeoutAfter(2 * kj::SECONDS, request.send()).wait(wait);
  const auto result = receipt.getResult();
  KJ_REQUIRE(result.isRefused());
  KJ_EXPECT(result.getRefused().getReason() == Refusal::FENCED);
  KJ_EXPECT(result.getAttempt().getSequence() == 1);
  KJ_EXPECT(result.getAttempt().getInvocationId() == "database-late-open"_kj);
  KJ_EXPECT(!server.durableAdmission->hasTree(route.key));
  KJ_EXPECT(server.durableAdmission->state().reserved == Admission::Resources{});
}

KJ_TEST("durable open receipts distinguish refused loads and unavailable homes") {
  using Refusal = threaded::rpc::NativeExecutionRefusal;
  using Owner = threaded::rpc::NativeResourceOwner;
  using Resource = threaded::rpc::NativeResource;
  constexpr auto healthy = R"(
    import { DurableObject } from 'cloudflare:workers';
    export class Store extends DurableObject {
      deliveries = 0;
      fetch() { return new Response('delivery:' + ++this.deliveries); }
    }
    export default { fetch() { return new Response('ok'); } };
  )"_kj;
  enum class Case { COMPILER_MEMORY, EVALUATION, PACKAGE, CPU, WAL, ROUTE, CLASS, COPY_WAIT, COPY_TIMEOUT };
  for (auto scenario: {Case::COMPILER_MEMORY, Case::EVALUATION, Case::PACKAGE, Case::CPU,
           Case::WAL, Case::ROUTE, Case::CLASS, Case::COPY_WAIT, Case::COPY_TIMEOUT}) {
    KJ_CONTEXT(static_cast<int>(scenario));
    // DispatchExports can settle on ThreadState's event loop during teardown. Keep the
    // server alive until that loop and all of its queued callbacks have been destroyed.
    kj::AutoCloseFd walPeer;
    kj::AutoCloseFd managerWake(eventfd(0, EFD_CLOEXEC | EFD_NONBLOCK));
    std::unique_ptr<ThreadedServer> serverStorage;
    ThreadState state;
    state.durableHome = 1;
    auto& wait = state.io.waitScope;
    auto& timer = state.io.provider->getTimer();
    auto jsonString = [](kj::StringPtr value) {
      capnp::MallocMessageBuilder arena;
      auto json = arena.initRoot<Json>();
      json.setString(value);
      return encode(json.asReader());
    };
    auto source = kj::str(healthy);
    if (scenario == Case::EVALUATION) {
      source = kj::str(
          R"(throw new Error("fixture durable application error fixture-private-value | ~");)",
          healthy);
    } else if (scenario == Case::CPU) {
      source = kj::str("let sum = 0; for (let i = 0; i < 10000; ++i) ",
          "for (let j = 0; j < 100000; ++j) sum = (sum + j) | 0; export const spun = sum;", healthy);
    }
    const auto moduleHash = digest(source.asBytes());
    auto manifest = kj::str(R"({"modules":[{"name":"index.js","type":"esm","sha256":")",
        moduleHash.c_str(), R"(","bytes":)", source.size(), "}]}");
    const auto contentHash = digest(manifest.asBytes());
    auto package = kj::str(R"({"manifest":)", jsonString(manifest), R"(,"modules":{")",
        moduleHash.c_str(), R"(":)", jsonString(kj::encodeBase64(source.asBytes())), "}}");

    struct Source final: public kj::HttpService {
      Source(const kj::HttpHeaderTable& headers, kj::String payload, bool unavailable)
          : headers(headers), payload(kj::mv(payload)), unavailable(unavailable) {}
      kj::Promise<void> request(kj::HttpMethod method, kj::StringPtr url, const kj::HttpHeaders&,
          kj::AsyncInputStream&, Response& response) override {
        KJ_REQUIRE(method == kj::HttpMethod::GET && url.contains("/v1/source?"), url);
        ++fetches;
        if (unavailable) {
          response.send(503, "Unavailable", kj::HttpHeaders(headers), uint64_t(0));
          co_return;
        }
        auto body = response.send(200, "OK", kj::HttpHeaders(headers), payload.size());
        co_await body->write(payload.asBytes());
      }
      const kj::HttpHeaderTable& headers;
      kj::String payload;
      bool unavailable;
      uint fetches = 0;
    } sourceService(*state.headers, kj::str(
        R"({"workerId":"test/durable-compiler","versionId":"v1","contentHash":")",
        contentHash.c_str(), R"(","source":)", jsonString(package), "}"), scenario == Case::PACKAGE);
    auto listener = state.io.provider->getNetwork().parseAddress("127.0.0.1", 0).wait(wait)->listen();
    kj::HttpServer sourceServer(timer, *state.headers, sourceService);
    auto listening = sourceServer.listenHttp(*listener).eagerlyEvaluate(nullptr);
    auto sourceAddress = kj::str("127.0.0.1:", listener->getPort());
    serverStorage.reset(new ThreadedServer{1, sourceAddress.cStr(), "d0:1", -1,
      kj::newInMemoryDirectory(kj::nullClock()), {}, &initializeV8()});
    auto& server = *serverStorage;
    server.ready = true;
    server.managerWake = managerWake.get();
    if (scenario == Case::WAL) {
      int sockets[2];
      KJ_SYSCALL(socketpair(AF_UNIX, SOCK_STREAM | SOCK_CLOEXEC, 0, sockets));
      walPeer = kj::AutoCloseFd(sockets[0]);
      server.durableLog = kj::heap<server::ThreadedWalLog>(sockets[1], 1, 2 * kj::SECONDS);
      KJ_REQUIRE(!server.durableLog->ready());
    }
    auto home = std::make_unique<ThreadedServer::Thread>();
    kj::AutoCloseFd homeWake(home->wake);
    home->homeId = 1;
    home->home.emplace();
    server.durableHomes.emplace(1, std::move(home));
    const auto reserved = server.durableAdmission->state().reserved;

    const auto namespaceId = digest("compiler-namespace"_kj.asBytes());
    const auto objectId = digest("compiler-object"_kj.asBytes());
    const ExecutionEndpoint endpoint{0, "fixture-epoch", 1, 1, 1, 1};
    threaded::rpc::NativeExecutionSession::Client session = kj::heap<RegisteredExecutionBootstrap>(
        server, state, nullptr, endpoint, std::make_shared<ExecutionAbort>());
    auto beginOpen = [&](uint64_t sequence) {
      auto invocation = kj::str("compiler-", sequence);
      auto request = session.openRequest();
      auto attempt = request.initAttempt();
      endpoint.write(attempt.initEndpoint());
      attempt.setInvocationId(invocation);
      attempt.setSequence(sequence);
      request.setCfBlobJson(kj::str(R"({"invocationId":")", invocation,
          R"(","workerId":"test/durable-compiler","versionId":"v1","format":"v2","mainModule":"index.js",
          "variables":[{"name":"PRIVATE_VALUE","value":"fixture-private-value","type":"text"},
            {"name":"SHORT_VALUE","value":"a","type":"text"}],
          "secrets":[{"name":"PRIVATE_SECRET","value":"~","type":"text"}],
          "compatibilityDate":"2026-11-01","cpuLimitMs":100,"memoryLimitMiB":128,"lease":{},"definitionHash":")",
          contentHash.c_str(), R"(","processId":"d0","processGeneration":1,"contentHash":")",
          contentHash.c_str(), R"(","rootPlan":{"kind":"tenant","versionFingerprint":"definition"},
          "rootSelection":{"dispatchChecked":true,"namespaceId":")", namespaceId.c_str(),
          R"(","objectId":")", objectId.c_str(), R"(","dataEpoch":")",
          scenario == Case::ROUTE ? "2" : "1", R"("},
          "durableTestRoute":{"namespaceId":")", namespaceId.c_str(), R"(","objectId":")", objectId.c_str(),
          R"(","storageId":")", objectId.c_str(), R"(","uniqueKey":"coworkerd-do-root-v1-)",
          namespaceId.c_str(), R"(","generation":"1","dataEpoch":"1","shardEpoch":"1","openId":"1",
          "definition":"definition","className":")", scenario == Case::CLASS ? "Missing" : "Store",
          R"(","invocationId":")", invocation,
          R"(","expiresMonotonicNs":")", nowNs() + 10'000'000'000, "\"}}"));
      return request.send().dropPipeline();
    };
    auto open = [&](uint64_t sequence) {
      return timer.timeoutAfter(2 * kj::SECONDS, beginOpen(sequence)).wait(wait);
    };
    auto expectRefusal = [&](uint64_t sequence, Refusal expected, Owner owner = Owner::UNSPECIFIED,
                             Resource resource = Resource::UNSPECIFIED) {
      auto reply = open(sequence);
      const auto result = reply.getResult();
      KJ_REQUIRE(result.isRefused());
      KJ_EXPECT(result.getRefused().getReason() == expected);
      KJ_EXPECT(result.getRefused().getOwner() == owner);
      KJ_EXPECT(result.getRefused().getResource() == resource);
      const auto attempt = result.getAttempt();
      KJ_EXPECT(ExecutionEndpoint::read(attempt.getEndpoint()) == endpoint);
      KJ_EXPECT(attempt.getSequence() == sequence);
      KJ_EXPECT(attempt.getInvocationId() == kj::str("compiler-", sequence));
    };
    auto checkUnpublished = [&](bool keptCopy = false) {
      wait.poll();
      KJ_EXPECT(bool(state.durableSlot) == keptCopy);
      KJ_EXPECT(!state.durableLoad && state.durableRoots.empty());
      KJ_EXPECT(state.durableAttempts.empty() && state.preparingWal.empty());
      const auto admission = server.durableAdmission->state();
      KJ_EXPECT(admission.active == 0 && admission.waiting == 0 && admission.reserved == reserved);
    };

    if (scenario == Case::COMPILER_MEMORY) {
      KJ_EXPECT_LOG(ERROR, "overloaded: synthetic compiler arena refusal");
      state.refuseCompilerArenaForTest = CompilerAllocation::TestPoint::BINDINGS;
      expectRefusal(1, Refusal::CAPACITY, Owner::PROCESS, Resource::MEMORY);
      KJ_EXPECT(sourceService.fetches == 1);
      checkUnpublished();

      for (uint64_t i: {2, 3}) {
        {
          auto reply = open(i);
          const auto result = reply.getResult();
          KJ_REQUIRE(result.isPrepared());
          auto dispatcher = result.getPrepared().getDispatcher();
          auto service = dispatcher.getHttpServiceRequest().send().wait(wait).getHttp();
          auto http = state.http.capnpToKj(kj::mv(service));
          auto client = kj::newHttpClient(*http);
          auto call = client->request(kj::HttpMethod::GET, "http://test/compiler", kj::HttpHeaders(*state.headers));
          auto response = timer.timeoutAfter(2 * kj::SECONDS, kj::mv(call.response)).wait(wait);
          KJ_EXPECT(response.statusCode == 200);
          KJ_EXPECT(timer.timeoutAfter(2 * kj::SECONDS, response.body->readAllText()).wait(wait)
              == kj::str("delivery:", i - 1));
          KJ_EXPECT(sourceService.fetches == 2);
        }
        wait.poll();
      }
    } else if (scenario == Case::COPY_WAIT || scenario == Case::COPY_TIMEOUT) {
      {
        auto reply = open(1);
        KJ_REQUIRE(reply.getResult().isPrepared());
      }
      wait.poll();
      KJ_REQUIRE(state.durableSlot != nullptr && state.durableRoots.size() == 1);
      auto& home = *server.durableHomes.at(1)->home;
      KJ_REQUIRE(!home.pressure.resetting());
      KJ_SYSCALL(fcntl(homeWake.get(), F_SETFL, O_NONBLOCK));
      uint64_t notifications;
      while (read(homeWake.get(), &notifications, sizeof(notifications)) == sizeof(notifications)) {}
      KJ_REQUIRE(errno == EAGAIN);
      pollfd notification{homeWake.get(), POLLIN, 0};
      KJ_REQUIRE(poll(&notification, 1, 0) == 0);
      const auto before = server.durableAdmission->state();
      state.durableSlot->limits->memoryState->store(LimitCause::MEMORY);
      const auto started = timer.now();
      auto pending = beginOpen(2);
      KJ_REQUIRE(!pending.poll(wait), "the open must wait before reset starts");
      KJ_EXPECT(state.durableReopenWaiters == 1);
      KJ_EXPECT(!home.pressure.resetting());
      KJ_EXPECT(server.durableAdmission->state().active == before.active);
      KJ_EXPECT(server.durableAdmission->state().waiting == before.waiting);
      KJ_EXPECT(server.durableAdmission->state().reserved.memory > before.reserved.memory);
      KJ_REQUIRE(poll(&notification, 1, 0) == 1, "the waiting open must wake maintenance");
      if (scenario == Case::COPY_TIMEOUT) {
        // Hold maintenance beyond the production recovery bound, with the lease still live.
        auto reply = timer.timeoutAfter(7 * kj::SECONDS, kj::mv(pending)).wait(wait);
        const auto result = reply.getResult();
        KJ_REQUIRE(result.isRefused());
        KJ_EXPECT(result.getRefused().getReason() == Refusal::UNAVAILABLE);
        KJ_EXPECT(timer.now() - started >= 5 * kj::SECONDS);
        KJ_EXPECT(result.getAttempt().getSequence() == 2);
        KJ_EXPECT(result.getAttempt().getInvocationId() == "compiler-2"_kj);
        KJ_EXPECT(ExecutionEndpoint::read(result.getAttempt().getEndpoint()) == endpoint);
        KJ_EXPECT(state.durableReopenWaiters == 0);
        KJ_EXPECT(server.durableAdmission->state().reserved == before.reserved);
        KJ_EXPECT(sourceService.fetches == 1 && state.durableRoots.size() == 1);
      } else {
        // Release the held maintenance turn and let real actor/copy teardown finish.
        for (uint turn = 0; turn < 4 && server.durableIsolateResets.load() == 0; ++turn) {
          server.retireIdleDurableRoots(state);
          wait.poll();
        }
        KJ_REQUIRE(server.durableIsolateResets.load() == 1);
        auto reply = timer.timeoutAfter(2 * kj::SECONDS, kj::mv(pending)).wait(wait);
        const auto result = reply.getResult();
        KJ_REQUIRE(result.isPrepared());
        KJ_EXPECT(result.getAttempt().getSequence() == 2);
        KJ_EXPECT(result.getAttempt().getInvocationId() == "compiler-2"_kj);
        KJ_EXPECT(ExecutionEndpoint::read(result.getAttempt().getEndpoint()) == endpoint);
        KJ_EXPECT(state.durableReopenWaiters == 0 && sourceService.fetches == 2);
        auto service = result.getPrepared().getDispatcher().getHttpServiceRequest().send().wait(wait).getHttp();
        auto http = state.http.capnpToKj(kj::mv(service));
        auto client = kj::newHttpClient(*http);
        auto call = client->request(kj::HttpMethod::GET, "http://test/compiler", kj::HttpHeaders(*state.headers));
        auto response = timer.timeoutAfter(2 * kj::SECONDS, kj::mv(call.response)).wait(wait);
        KJ_EXPECT(response.statusCode == 200);
        KJ_EXPECT(timer.timeoutAfter(2 * kj::SECONDS, response.body->readAllText()).wait(wait) == "delivery:1"_kj);
      }
    } else {
      switch (scenario) {
        case Case::EVALUATION: {
          KJ_EXPECT_LOG(WARNING, "fixture durable application error [redacted] | [redacted]");
          expectRefusal(1, Refusal::LOAD_EVALUATION_FAILED);
          break;
        }
        case Case::PACKAGE: {
          KJ_EXPECT_LOG(WARNING, "Trusted source fetch failed");
          expectRefusal(1, Refusal::LOAD_PACKAGE_UNAVAILABLE);
          break;
        }
        case Case::CPU: {
          KJ_EXPECT_LOG(WARNING, "CPU_LIMIT_EXCEEDED");
          expectRefusal(1, Refusal::LOAD_LIMIT_EXCEEDED);
          break;
        }
        case Case::WAL:
          expectRefusal(1, Refusal::WAL_UNAVAILABLE);
          break;
        case Case::ROUTE:
          expectRefusal(1, Refusal::INVALID_DURABLE_ROUTE);
          break;
        case Case::CLASS:
          expectRefusal(1, Refusal::LOAD_EVALUATION_FAILED);
          break;
        default:
          KJ_UNREACHABLE;
      }
      KJ_EXPECT(sourceService.fetches == (scenario == Case::WAL || scenario == Case::ROUTE ? 0 : 1));
      checkUnpublished(scenario == Case::CLASS);
    }
  }
}

KJ_TEST("a cached durable open holds its empty home during object retirement") {
  using Admission = server::DurableAdmission;
  using Refusal = threaded::rpc::NativeExecutionRefusal;
  ThreadedServer server{
    1, "", "d0:1", -1, kj::newInMemoryDirectory(kj::nullClock()), {}, &initializeV8()};
  server.ready = true;
  const Admission::Resources treeCharge{.descriptors = 4, .memory = 16384};
  auto& admission = server.durableAdmission.emplace(Admission::Limits{
    .capacity = {.threads = 2, .descriptors = 32, .memory = 1 << 20},
    .tree = treeCharge, .event = {.descriptors = 1, .memory = 4096},
    .residentTarget = 1, .mailboxDepth = 64, .mailboxBytes = 16 << 10,
  }, 1);
  kj::Vector<kj::AutoCloseFd> wakes;
  for (uint64_t id: {1, 2}) {
    auto thread = std::make_unique<ThreadedServer::Thread>();
    wakes.add(kj::AutoCloseFd(thread->wake));
    thread->homeId = id;
    thread->home.emplace();
    server.durableHomes.emplace(id, std::move(thread));
  }

  const auto namespaceId = digest("retirement-namespace"_kj.asBytes());
  const auto objectId = digest("new-object"_kj.asBytes());
  const Admission::Key victimKey{namespaceId, digest("idle-object"_kj.asBytes())};
  const Admission::Key key{namespaceId, objectId};
  const Admission::Open pin{1, 1, 1, 1, "definition", "Store"};
  const auto now = Admission::Clock::now();
  const auto victim = admission.queue(victimKey, pin, 0, now + std::chrono::seconds(5), now).ticket;
  KJ_REQUIRE(victim.has_value());
  KJ_REQUIRE(admission.publishHome(victim->tree, 1));
  server.durableHomes.at(1)->home->reservedTrees = 1;
  KJ_REQUIRE(admission.begin(*victim, 1, victimKey, pin, now) == Admission::Delivery::ACCEPTED);
  server.publishDurableRoot(1, victim->tree);
  KJ_REQUIRE(server.finishDurable(*victim, false, now));
  KJ_EXPECT(admission.state().reserved == treeCharge);

  ThreadState state;
  state.durableHome = 2;
  auto& cachedHome = *server.durableHomes.at(2)->home;
  const ExecutionEndpoint endpoint{0, "fixture-epoch", 1, 2, 2, 1};
  threaded::rpc::NativeExecutionSession::Client session = kj::heap<RegisteredExecutionBootstrap>(
      server, state, nullptr, endpoint, std::make_shared<ExecutionAbort>());
  constexpr auto source = R"(
    import { DurableObject } from 'cloudflare:workers';
    export class Store extends DurableObject {
      deliveries = 0;
      fetch() { return new Response('retirement:' + ++this.deliveries); }
    }
    export default { fetch() { return new Response('ok'); } };
  )"_kj;
  const auto invocation = "after-retirement"_kj;
  JsonDoc descriptor(kj::str(R"({"invocationId":"after-retirement","workerId":"test/retirement","versionId":"v1",
      "format":"v1","mainModule":"index.js","compatibilityDate":"2026-11-01","memoryLimitMiB":128,"lease":{},
      "contentHash":")", digest(source.asBytes()).c_str(), R"(",
      "rootPlan":{"kind":"tenant","versionFingerprint":"definition"},
      "rootSelection":{"dispatchChecked":true,"namespaceId":")", namespaceId.c_str(), R"(","objectId":")",
      objectId.c_str(), R"(","dataEpoch":"1"},
      "durableTestRoute":{"namespaceId":")", namespaceId.c_str(), R"(","objectId":")", objectId.c_str(),
      R"(","storageId":")", objectId.c_str(), R"(","uniqueKey":"coworkerd-do-root-v1-)", namespaceId.c_str(),
      R"(","generation":"1","dataEpoch":"1","shardEpoch":"1","openId":"1","definition":"definition",
      "className":"Store","invocationId":"after-retirement","expiresMonotonicNs":")", nowNs() + 5'000'000'000, "\"}}"));
  auto setAttempt = [&](auto attempt, uint64_t sequence) {
    endpoint.write(attempt.initEndpoint());
    attempt.setInvocationId(invocation);
    attempt.setSequence(sequence);
  };
  auto open = [&](uint64_t sequence) {
    auto request = session.openRequest();
    setAttempt(request.initAttempt(), sequence);
    request.setCfBlobJson(descriptor.original);
    return request.send().dropPipeline();
  };
  auto& wait = state.io.waitScope;
  auto& timer = state.io.provider->getTimer();
  auto assertWaiting = [&] {
    KJ_REQUIRE(server.objectVictim.has_value() && server.objectVictim->tree == victim->tree);
    KJ_EXPECT(!state.durableSlot && !state.durableLoad);
    KJ_EXPECT(cachedHome.reservedTrees == 0 && cachedHome.registeredTrees == 0);
    KJ_EXPECT(state.durableReopenWaiters == 1);
    KJ_EXPECT(admission.state().active == 0 && admission.state().waiting == 0);
    KJ_EXPECT(admission.state().reserved.memory > treeCharge.memory);
    KJ_EXPECT(admission.state().reserved.descriptors == treeCharge.descriptors);
  };

  auto slot = std::make_shared<Slot>();
  slot->planRevision = pin.definition;
  slot->reservation = std::make_shared<ResourceReservation>(server.resources, 128);
  KJ_REQUIRE(slot->reservation->registerPreparation());
  slot->resetDurableRoot = [](Worker::Actor&) {};
  slot->worker = server.compile(*slot, descriptor.get(), source);
  slot->complete = true;

  auto canceled = open(1);
  KJ_REQUIRE(!canceled.poll(wait));
  assertWaiting();
  auto cancel = session.cancelRequest();
  setAttempt(cancel.initAttempt(), 1);
  KJ_EXPECT(cancel.send().wait(wait).getDisposition() ==
      threaded::rpc::NativeExecutionCancelDisposition::BEFORE_EXECUTION);
  auto canceledReply = timer.timeoutAfter(2 * kj::SECONDS, kj::mv(canceled)).wait(wait);
  KJ_REQUIRE(canceledReply.getResult().isRefused());
  KJ_EXPECT(canceledReply.getResult().getRefused().getReason() == Refusal::LEASE_EXPIRED);
  KJ_EXPECT(canceledReply.getResult().getAttempt().getSequence() == 1);
  KJ_EXPECT(state.durableReopenWaiters == 0 && admission.state().reserved == treeCharge);

  auto pending = open(2);
  KJ_REQUIRE(!pending.poll(wait));
  assertWaiting();
  state.durableSlot = slot;
  cachedHome.warmDefinition = pin.definition;
  {
    std::lock_guard lock(server.durableRoutingMutex);
    KJ_REQUIRE(server.stopObjectAdmissionVictim(*server.objectVictim, Admission::Clock::now()));
    KJ_REQUIRE(server.releaseDurableTree(victim->tree, 1, true));
  }
  {
    auto reply = timer.timeoutAfter(2 * kj::SECONDS, kj::mv(pending)).wait(wait);
    KJ_REQUIRE(reply.getResult().isPrepared());
    const auto echoed = reply.getResult().getAttempt();
    KJ_EXPECT(ExecutionEndpoint::read(echoed.getEndpoint()) == endpoint);
    KJ_EXPECT(echoed.getSequence() == 2 && echoed.getInvocationId() == invocation);
    KJ_EXPECT(admission.assignedHome(key, pin) == 2);
    KJ_EXPECT(state.durableReopenWaiters == 0 && cachedHome.reservedTrees == 1);
    KJ_EXPECT(server.durableRegistrations.empty());

    auto dispatcher = reply.getResult().getPrepared().getDispatcher();
    auto service = timer.timeoutAfter(2 * kj::SECONDS, dispatcher.getHttpServiceRequest().send()).wait(wait).getHttp();
    auto http = state.http.capnpToKj(kj::mv(service));
    auto client = kj::newHttpClient(*http);
    auto call = client->request(kj::HttpMethod::GET, "http://test/retirement", kj::HttpHeaders(*state.headers));
    auto response = timer.timeoutAfter(2 * kj::SECONDS, kj::mv(call.response)).wait(wait);
    KJ_EXPECT(response.statusCode == 200);
    KJ_EXPECT(timer.timeoutAfter(2 * kj::SECONDS, response.body->readAllText()).wait(wait) == "retirement:1"_kj);
  }
  wait.poll();
  KJ_EXPECT(admission.state().active == 0 && admission.state().waiting == 0);
  KJ_EXPECT(admission.state().reserved == treeCharge);
}

KJ_TEST("database reuse hints transfer before they can be read and settle only their own binding") {
  using Admission = ObjectAdmissionFixture::Admission;
  using Refusal = threaded::rpc::NativeExecutionRefusal;
  struct DrainObserver final: threaded::rpc::NativeExecutionDrainObserver::Server {
    kj::Promise<void> draining(DrainingContext) override { return kj::READY_NOW; }
  };
  ObjectAdmissionFixture test(0, 16384);
  auto& server = test.server;
  auto& admission = *server.durableAdmission;
  ThreadState state;
  state.durableHome = 1;
  auto& wait = state.io.waitScope;
  auto& timer = state.io.provider->getTimer();
  const ExecutionEndpoint offer{0, "fixture-epoch", 1, 1, 1, 0};
  auto connect = [&](kj::Own<DurableRegistrationHandoff> handoff) {
    int sockets[2];
    KJ_SYSCALL(socketpair(AF_UNIX, SOCK_STREAM | SOCK_CLOEXEC | SOCK_NONBLOCK, 0, sockets));
    auto node = state.io.lowLevelProvider->wrapSocketFd(kj::AutoCloseFd(sockets[0]));
    auto task = server.serveExecutionSocket(state, {.socket = kj::AutoCloseFd(sockets[1]),
      .endpoint = offer, .reuseRegisteredSession = true, .durableRegistration = kj::mv(handoff)});
    return std::pair(kj::mv(node), task.eagerlyEvaluate(nullptr));
  };
  auto receipt = [&](kj::AsyncIoStream& node, kj::byte expected) {
    kj::byte decision;
    timer.timeoutAfter(2 * kj::SECONDS, node.read(kj::arrayPtr(&decision, 1))).wait(wait);
    KJ_REQUIRE(decision == expected);
    auto message = timer.timeoutAfter(2 * kj::SECONDS, capnp::readMessage(node)).wait(wait);
    return ExecutionEndpoint::read(message->getRoot<threaded::rpc::NativeExecutionEndpoint>());
  };

  auto [node, registrationTask] = connect({});
  const auto endpoint = receipt(*node, 'A');
  capnp::TwoPartyClient rpc(*node);
  auto bootstrap = rpc.bootstrap().castAs<threaded::rpc::NativeExecutionSession>();
  auto observe = bootstrap.observeDrainRequest();
  observe.setObserver(kj::heap<DrainObserver>());
  auto observing = observe.send().ignoreResult().eagerlyEvaluate(nullptr);
  auto& peer = state.executionPeers.at({endpoint.nodeOwner, endpoint.nodeIncarnation});

  const auto space = digest("database-space"_kj.asBytes());
  const auto object = digest("database-object"_kj.asBytes());
  const DurableRoute database{{space, object}, {1, 1, 1, 1, "platform-object-v1:database", "SqlDatabase"}};
  auto hold = [&] {
    std::lock_guard lock(server.durableRoutingMutex);
    const auto now = Admission::Clock::now();
    return server.holdDurableRegistration(database, 1, now + std::chrono::seconds(4), 100,
        server.findDurableRegistration(database.key, now), true);
  };
  auto open = [&](uint64_t sequence, kj::StringPtr padding) {
    auto request = bootstrap.openRequest();
    auto attempt = request.initAttempt();
    endpoint.write(attempt.initEndpoint());
    attempt.setInvocationId("database-read");
    attempt.setSequence(sequence);
    request.setCfBlobJson(kj::str(R"({"invocationId":"database-read","durableAlarm":{},"padding":")",
        padding, R"(","durableTestRoute":{"namespaceId":")", space.c_str(), R"(","objectId":")",
        object.c_str(), R"(","storageId":")", object.c_str(), R"(","uniqueKey":"fixture-key",
        "generation":"1","dataEpoch":"1","shardEpoch":"1","openId":"1","definition":"platform-object-v1:database",
        "className":"SqlDatabase","invocationId":"database-read","expiresMonotonicNs":")",
        nowNs() + 2'000'000'000, "\"}}"));
    return timer.timeoutAfter(2 * kj::SECONDS, request.send()).wait(wait);
  };

  auto old = hold();
  const auto oldId = old->databaseBinding;
  auto pauseAfterWrite = kj::newPromiseAndFulfiller<void>();
  auto heldWrite = kj::Maybe<kj::Promise<void>>(kj::mv(pauseAfterWrite.promise));
  server.databaseHintWriteForTest = kj::Function<kj::Promise<void>(bool)>(
      [&](bool sent) -> kj::Promise<void> {
    if (sent) {
      KJ_IF_SOME(pause, heldWrite) {
        auto promise = kj::mv(pause);
        heldWrite = kj::none;
        return promise;
      }
    }
    return kj::READY_NOW;
  });
  auto [lookup, lookupTask] = connect(kj::mv(old));
  KJ_EXPECT(receipt(*lookup, 'H') == endpoint);
  const auto& holder = server.durableRegistrations.at(database.key).sessions.at(endpoint.sessionIncarnation);
  KJ_EXPECT(holder.writing == 1 && !holder.published);
  KJ_EXPECT(peer.databaseBindingToClaim() == oldId);

  // Send across the original RPC socket before the lookup commits. The live
  // claim lets this Open reach admission, where the payload exceeds the mailbox.
  const auto overMailbox = kj::str(std::string(1200, 'x').c_str());
  auto beforeCommit = open(1, overMailbox);
  const auto refusal = beforeCommit.getResult().getRefused();
  KJ_EXPECT(refusal.getReason() == Refusal::CAPACITY);
  KJ_EXPECT(refusal.getOwner() == threaded::rpc::NativeResourceOwner::MAILBOX);
  KJ_EXPECT(!admission.hasTree(database.key));

  server.expireDurableAdmissions(Admission::Clock::now() + std::chrono::seconds(5));
  KJ_EXPECT(admission.state().reserved == Admission::Resources{});
  auto expired = open(2, ""_kj);
  KJ_EXPECT(expired.getResult().getRefused().getReason() == Refusal::FENCED);
  KJ_EXPECT(expired.getResult().getAttempt().getSequence() == 2);

  auto newer = hold();
  const auto newerId = newer->databaseBinding;
  auto [next, nextTask] = connect(kj::mv(newer));
  KJ_EXPECT(receipt(*next, 'H') == endpoint);
  timer.timeoutAfter(2 * kj::SECONDS, kj::mv(nextTask)).wait(wait);
  const auto& current = server.durableRegistrations.at(database.key);
  KJ_REQUIRE(current.id == newerId && current.sessions.at(endpoint.sessionIncarnation).published);
  const auto retained = admission.state().reserved;
  pauseAfterWrite.fulfiller->fulfill();
  timer.timeoutAfter(2 * kj::SECONDS, kj::mv(lookupTask)).wait(wait);
  KJ_EXPECT(peer.databaseBindingToClaim() == newerId);
  KJ_EXPECT(admission.state().reserved == retained);

  auto pauseBeforeWrite = kj::newPromiseAndFulfiller<void>();
  auto entered = kj::newPromiseAndFulfiller<void>();
  server.databaseHintWriteForTest = kj::Function<kj::Promise<void>(bool)>(
      [&](bool sent) -> kj::Promise<void> {
    KJ_EXPECT(!sent);
    entered.fulfiller->fulfill();
    return kj::mv(pauseBeforeWrite.promise);
  });
  // A failed duplicate must leave the earlier successful publication and its
  // one holder intact. In particular it must not extend the first-open cutoff.
  const auto deadline = current.until;
  auto [dropped, droppedTask] = connect(hold());
  timer.timeoutAfter(2 * kj::SECONDS, kj::mv(entered.promise)).wait(wait);
  dropped = nullptr;
  pauseBeforeWrite.fulfiller->fulfill();
  timer.timeoutAfter(2 * kj::SECONDS, kj::mv(droppedTask)).wait(wait);
  KJ_EXPECT(peer.databaseBindingToClaim() == newerId);
  KJ_EXPECT(current.until == deadline && current.sessions.at(endpoint.sessionIncarnation).writing == 0);
  KJ_EXPECT(admission.state().reserved == retained);

  server.closeDurableRegistrationSession(1, endpoint.sessionIncarnation);
  KJ_EXPECT(admission.state().reserved == Admission::Resources{});
  server.beginExecutionDrain();
  timer.timeoutAfter(2 * kj::SECONDS, kj::mv(observing)).wait(wait);
}

KJ_TEST("home admission takes the home with the oldest most recent use") {
  using Status = ObjectAdmissionFixture::Status;
  ObjectAdmissionFixture test(0);
  auto& server = test.server;
  const auto age = std::chrono::seconds(1);
  const auto oldRoot = test.start(test.route("old-root", "recent-home"));
  const auto newest = test.start(test.route("newest", "recent-home"));
  const auto first = test.start(test.route("first", "older-home"));
  const auto second = test.start(test.route("second", "older-home"));
  const auto busy = test.start(test.route("busy"));
  test.finish(oldRoot, test.now - 3 * age);
  test.finish(first, test.now - 2 * age);
  test.finish(second, test.now - age);
  test.finish(newest, test.now);

  const auto incoming = test.route("new-worker");
  KJ_EXPECT(test.queue(incoming).status == Status::RETIRING);
  KJ_REQUIRE(server.homeVictim.has_value());
  const auto picked = *server.homeVictim;
  KJ_EXPECT(picked.home == 2u);
  {
    std::lock_guard lock(server.durableRoutingMutex);
    KJ_REQUIRE(server.fenceHome(picked, test.now));
    KJ_EXPECT(!server.durableAdmission->isIdleTree(first.tree, picked.home));
    KJ_EXPECT(!server.durableAdmission->isIdleTree(second.tree, picked.home));
    KJ_EXPECT(server.durableAdmission->isIdleTree(oldRoot.tree, 1u));
    KJ_EXPECT(server.durableAdmission->hasActiveEvent(busy.tree));
  }
  KJ_EXPECT(test.queue(test.route("second", "older-home")).status == Status::RETIRING);
}

KJ_TEST("home admission refuses a new Worker if every home has a queued event") {
  using Status = ObjectAdmissionFixture::Status;
  ObjectAdmissionFixture test(0);
  for (const auto* definition: {"first", "second", "third"}) {
    auto first = test.route(definition, definition);
    auto sibling = test.route((std::string(definition) + "-sibling").c_str(), definition);
    test.finish(test.start(first), test.now);
    test.finish(test.start(sibling), test.now);
    // Leave the stale idle reading in place while an accepted event waits.
    KJ_REQUIRE(test.queue(sibling).status == Status::QUEUED);
  }
  const auto refused = test.queue(test.route("incoming"));
  KJ_EXPECT(refused.status == Status::OVERLOADED);
  KJ_EXPECT(!refused.ticket);
  KJ_EXPECT(!test.server.homeVictim);
  KJ_EXPECT(test.server.durableAdmission->state().overloads == 1);
}

KJ_TEST("an event on any selected home tree cancels the whole home retirement") {
  using Status = ObjectAdmissionFixture::Status;
  ObjectAdmissionFixture test(0);
  const auto first = test.route("first", "idle");
  const auto second = test.route("second", "idle");
  test.finish(test.start(first), test.now);
  test.finish(test.start(second), test.now);
  test.start(test.route("busy-1"));
  test.start(test.route("busy-2"));
  KJ_REQUIRE(test.queue(test.route("incoming")).status == Status::RETIRING);
  KJ_REQUIRE(test.server.homeVictim.has_value());
  const auto picked = *test.server.homeVictim;
  // The call starts and finishes between selection and fencing.
  const auto late = test.start(second);
  test.finish(late, test.now);
  std::lock_guard lock(test.server.durableRoutingMutex);
  KJ_EXPECT(test.server.durableAdmission->isIdleTree(late.tree, picked.home));
  KJ_EXPECT(!test.server.fenceHome(picked, test.now));
}

KJ_TEST("a fenced home yields the selection at the deadline without resuming its trees") {
  using Status = ObjectAdmissionFixture::Status;
  ObjectAdmissionFixture test(0);
  auto& server = test.server;
  for (const auto* definition: {"oldest", "young", "youngest"}) {
    test.finish(test.start(test.route(definition)), test.now);
  }

  const auto incoming = test.route("incoming");
  KJ_REQUIRE(test.queue(incoming).status == Status::RETIRING);
  KJ_REQUIRE(server.homeVictim.has_value());
  const auto chosen = *server.homeVictim;
  {
    std::lock_guard lock(server.durableRoutingMutex);
    KJ_REQUIRE(server.fenceHome(chosen, test.now));
  }
  server.expireDurableAdmissions(chosen.deadline);
  KJ_EXPECT(!server.homeVictim);
  KJ_EXPECT(server.durableHomes.at(chosen.home)->home->reclaiming);
  KJ_EXPECT(server.queueDurable(incoming, 0, test.lease, chosen.deadline).status == Status::RETIRING);
  KJ_REQUIRE(server.homeVictim.has_value());
  KJ_EXPECT(server.homeVictim->home != chosen.home);
  for (const auto tree: server.durableHomes.at(chosen.home)->home->resident) {
    KJ_EXPECT(!server.durableAdmission->isIdleTree(tree, chosen.home));
    KJ_EXPECT(server.durableAdmission->homeFor(tree) == chosen.home);
  }
}

KJ_TEST("a mismatched warm spare is released before retiring another Worker's home") {
  using Status = ObjectAdmissionFixture::Status;
  ObjectAdmissionFixture test(0);
  auto& server = test.server;
  test.finish(test.start(test.route("idle")), test.now);
  test.start(test.route("busy"));
  auto& spare = *server.durableHomes.at(3)->home;
  spare.definition = spare.warmDefinition = "warm";

  KJ_EXPECT(test.queue(test.route("incoming")).status == Status::RETIRING);
  KJ_EXPECT(spare.releaseWarmCopy);
  KJ_EXPECT(!server.homeVictim);
  KJ_EXPECT(test.queue(test.route("warm")).status == Status::RETIRING);
  KJ_EXPECT(spare.reservedTrees == 0);
  KJ_EXPECT(!server.homeVictim);
}

KJ_TEST("ordinary admission selects the least recently used eligible tree across homes") {
  ObjectAdmissionFixture test(3);
  auto recent = test.start(test.route("recent"));
  auto older = test.start(test.route("older"));
  auto oldest = test.start(test.route("oldest"));
  test.finish(recent, test.now);
  test.finish(older, test.now - std::chrono::seconds(1));
  test.finish(oldest, test.now - std::chrono::seconds(2));
  // The oldest had new work queued after its home published an idle reading.
  auto waiting = test.queue(test.route("oldest")).ticket;
  KJ_REQUIRE(waiting.has_value());
  KJ_EXPECT(test.queue(test.route("incoming")).status == ObjectAdmissionFixture::Status::RETIRING);
  KJ_REQUIRE(test.server.objectVictim.has_value());
  KJ_EXPECT(test.server.objectVictim->tree == older.tree);
  KJ_EXPECT(test.server.durableAdmission->state().overloads == 0);
}

KJ_TEST("ordinary admission refuses before dispatch while full of busy trees and admits a retry") {
  ObjectAdmissionFixture test;
  auto& server = test.server;
  auto& table = *server.durableAdmission;
  const auto firstRoute = test.route("first");
  const auto secondRoute = test.route("second");
  test.finish(test.start(firstRoute), test.now);
  test.finish(test.start(secondRoute), test.now);
  // Both earlier idle publications are stale once these events start.
  auto first = test.start(firstRoute);
  auto second = test.start(secondRoute);
  auto incoming = test.route("incoming");
  const auto refused = test.queue(incoming);
  KJ_EXPECT(refused.status == ObjectAdmissionFixture::Status::OVERLOADED);
  KJ_EXPECT(!refused.ticket);
  KJ_EXPECT(!server.objectVictim);
  KJ_EXPECT(table.state().overloads == 1);

  test.finish(second, test.now);
  auto retiring = test.queue(incoming);
  KJ_EXPECT(retiring.status == ObjectAdmissionFixture::Status::RETIRING);
  KJ_EXPECT(!retiring.ticket);
  KJ_REQUIRE(server.objectVictim.has_value());
  const auto picked = *server.objectVictim;
  KJ_EXPECT(picked.tree == second.tree);
  const auto owner = table.homeFor(second.tree);
  KJ_REQUIRE(owner.has_value());
  {
    std::lock_guard lock(server.durableRoutingMutex);
    KJ_REQUIRE(server.stopObjectAdmissionVictim(picked, test.now));
  }
  KJ_EXPECT(test.queue(incoming).status == ObjectAdmissionFixture::Status::RETIRING);
  {
    std::lock_guard lock(server.durableRoutingMutex);
    KJ_REQUIRE(server.releaseDurableTree(second.tree, *owner, true));
  }
  auto retry = test.queue(incoming);
  KJ_EXPECT(retry.status == ObjectAdmissionFixture::Status::QUEUED);
  KJ_EXPECT(retry.ticket.has_value());
  KJ_EXPECT(table.hasActiveEvent(first.tree));
  KJ_EXPECT(table.state().overloads == 1);
}

KJ_TEST("ordinary admission chooses a victim whose full copy can place the new root") {
  using Status = ObjectAdmissionFixture::Status;
  ObjectAdmissionFixture test(0);
  auto at = test.now - std::chrono::seconds(10);
  for (const auto* object: {"other-1", "other-2"}) {
    test.finish(test.start(test.route(object, "other")), at);
  }
  const auto matching = test.start(test.route("match-1", "matching"));
  test.finish(matching, at + std::chrono::seconds(1));
  test.finish(test.start(test.route("match-2", "matching")), test.now);
  for (const auto* object: {"third-1", "third-2"}) {
    test.finish(test.start(test.route(object, "third")), at);
  }

  const auto incoming = test.route("new", "matching");
  KJ_EXPECT(test.queue(incoming).status == Status::RETIRING);
  KJ_REQUIRE(test.server.objectVictim.has_value());
  const auto picked = *test.server.objectVictim;
  KJ_EXPECT(picked.tree == matching.tree);
  KJ_EXPECT(picked.home == 2u);
  {
    std::lock_guard lock(test.server.durableRoutingMutex);
    KJ_REQUIRE(test.server.stopObjectAdmissionVictim(picked, test.now));
    KJ_EXPECT(!test.server.releaseDurableTree(picked.tree, picked.home, true));
  }
  const auto retry = test.queue(incoming).ticket;
  KJ_REQUIRE(retry.has_value());
  KJ_EXPECT(test.server.durableAdmission->homeFor(retry->tree) == picked.home);
}

KJ_TEST("ordinary admission refuses event pressure without selecting an idle root") {
  using Status = ObjectAdmissionFixture::Status;
  ObjectAdmissionFixture test(1);
  auto& admission = *test.server.durableAdmission;
  test.finish(test.start(test.route("idle")), test.now);
  const auto incoming = test.route("incoming");
  for (const auto reserved: {ObjectAdmissionFixture::Admission::Resources{.descriptors = 29},
           ObjectAdmissionFixture::Admission::Resources{.memory = 230}}) {
    KJ_REQUIRE(admission.reserveAuxiliary(reserved));
    KJ_EXPECT(test.queue(incoming, 32).status == Status::OVERLOADED);
    KJ_EXPECT(!test.server.objectVictim);
    KJ_EXPECT(admission.state().trees == 1);
    admission.releaseAuxiliary(reserved);
  }
  KJ_EXPECT(test.queue(incoming, 32).status == Status::RETIRING);
}

KJ_TEST("ordinary admission rejects an idle observation superseded before the home can fence") {
  using Status = ObjectAdmissionFixture::Status;
  ObjectAdmissionFixture test(1);
  auto route = test.route("resident");
  test.finish(test.start(route), test.now);
  KJ_EXPECT(test.queue(test.route("incoming")).status == Status::RETIRING);
  KJ_REQUIRE(test.server.objectVictim.has_value());
  const auto picked = *test.server.objectVictim;
  const auto newer = test.now + std::chrono::milliseconds(100);
  test.finish(test.start(route), newer);
  std::lock_guard lock(test.server.durableRoutingMutex);
  KJ_EXPECT(test.server.durableAdmission->isIdleTree(picked.tree, picked.home));
  KJ_EXPECT(!test.server.stopObjectAdmissionVictim(picked, newer));
}

KJ_TEST("ordinary retirement avoids a running home and looks elsewhere after it times out") {
  using Status = ObjectAdmissionFixture::Status;
  ObjectAdmissionFixture test;
  auto& server = test.server;
  const auto oldest = test.start(test.route("old"));
  const auto younger = test.start(test.route("young"));
  test.finish(oldest, test.now - std::chrono::seconds(1));
  test.finish(younger, test.now);
  const auto request = test.route("incoming");
  auto& oldHome = *server.durableHomes.at(1)->home;
  oldHome.load.begin(test.now);
  KJ_EXPECT(test.queue(request).status == Status::RETIRING);
  KJ_REQUIRE(server.objectVictim.has_value());
  KJ_EXPECT(server.objectVictim->tree == younger.tree);

  // The chosen home never performed a retirement pass. It appears quiet to
  // the router but must not win again, even while the other home is in a turn.
  const auto deadline = server.objectVictim->deadline;
  server.expireDurableAdmissions(deadline);
  KJ_EXPECT(server.queueDurable(request, 0, test.lease, deadline).status == Status::RETIRING);
  KJ_REQUIRE(server.objectVictim.has_value());
  KJ_EXPECT(server.objectVictim->tree == oldest.tree);
  KJ_EXPECT(server.durableHomes.at(2)->home->admissionTurnDelayed);
  oldHome.load.end(deadline);
}

KJ_TEST("ordinary admission reclaims one WAL-full tree after its last registration returns") {
  using Status = ObjectAdmissionFixture::Status;
  ObjectAdmissionFixture test(0);
  const auto firstRoute = test.route("existing", "matching");
  const auto first = test.start(firstRoute);
  const auto other = test.start(test.route("second", "matching"));
  test.finish(first, test.now - std::chrono::seconds(1));
  test.finish(other, test.now);
  auto& server = test.server;
  auto& table = *server.durableAdmission;
  for (auto& [_, thread]: server.durableHomes) thread->home->walFull = true;

  const auto incoming = test.route("incoming", "matching");
  KJ_EXPECT(test.queue(incoming).status == Status::RETIRING);
  KJ_REQUIRE(server.objectVictim.has_value());
  const auto picked = *server.objectVictim;
  KJ_REQUIRE(picked.tree == first.tree);

  ThreadState state;
  state.durableHome = picked.home;
  state.durableSlot = std::make_shared<Slot>();
  auto closing = std::make_shared<DurableTreeContext>(DurableTreeContext{
    .state = state,
    .server = server,
    .tree = picked.tree,
  });
  // Model a root and a facet retaining their shipper registrations after
  // admission has fenced the tree. The map values are never dereferenced.
  closing->shippers.emplace(0, nullptr);
  closing->shippers.emplace(1, nullptr);
  {
    std::lock_guard lock(server.durableRoutingMutex);
    KJ_REQUIRE(server.stopObjectAdmissionVictim(picked, test.now));
  }
  const auto closedAt = test.now + std::chrono::milliseconds(100);
  server.waitForAdmissionWal(state, picked.tree, closing, closedAt);
  server.releaseClosedAdmissionTrees(state, closedAt);
  KJ_EXPECT(table.homeFor(picked.tree) == picked.home);
  KJ_EXPECT(server.durableAdmissionRetirements.load() == 0);

  // The real Home publishes walFull as soon as a slot comes back. Routing
  // credit waits for the entire tree, while unrelated existing roots can run.
  closing->shippers.erase(0);
  server.durableHomes.at(picked.home)->home->walFull = false;
  server.releaseClosedAdmissionTrees(state, picked.deadline);
  server.expireDurableAdmissions(picked.deadline);
  KJ_EXPECT(table.homeFor(picked.tree) == picked.home);
  KJ_EXPECT(server.queueDurable(incoming, 0, test.lease, picked.deadline).status == Status::RETIRING);
  KJ_REQUIRE(server.objectVictim.has_value());
  KJ_EXPECT(server.objectVictim->tree == picked.tree);

  closing->shippers.erase(1);
  server.releaseClosedAdmissionTrees(state, picked.deadline);
  KJ_EXPECT(!table.homeFor(picked.tree));
  KJ_EXPECT(server.durableAdmissionRetirements.load() == 1);
  KJ_EXPECT(server.durableAdmissionWalTimeouts.load() == 0);
  const auto retry = server.queueDurable(incoming, 0, test.lease, picked.deadline).ticket;
  KJ_REQUIRE(retry.has_value());
  KJ_EXPECT(table.homeFor(retry->tree) == picked.home);
  KJ_EXPECT(table.homeFor(other.tree) == picked.home);
}

KJ_TEST("ordinary admission moves on when a retired root keeps its WAL registration") {
  using Status = ObjectAdmissionFixture::Status;
  ObjectAdmissionFixture test(0);
  auto& server = test.server;
  auto& table = *server.durableAdmission;
  const auto oldest = test.start(test.route("oldest", "matching"));
  const auto firstNeighbor = test.start(test.route("first-neighbor", "matching"));
  const auto next = test.start(test.route("next", "matching"));
  const auto nextNeighbor = test.start(test.route("next-neighbor", "matching"));
  test.finish(oldest, test.now - std::chrono::seconds(2));
  test.finish(next, test.now - std::chrono::seconds(1));
  test.finish(firstNeighbor, test.now);
  test.finish(nextNeighbor, test.now);
  for (auto& [_, thread]: server.durableHomes) thread->home->walFull = true;

  const auto incoming = test.route("incoming", "matching");
  KJ_REQUIRE(test.queue(incoming).status == Status::RETIRING);
  KJ_REQUIRE(server.objectVictim.has_value());
  const auto stalled = *server.objectVictim;
  KJ_REQUIRE(stalled.tree == oldest.tree);
  ObjectAdmissionFixture::Time deadline;
  // Each synthetic home has its own KJ event loop. Use them in separate scopes.
  {
    ThreadState firstHome;
    firstHome.durableHome = stalled.home;
    firstHome.durableSlot = std::make_shared<Slot>();
    auto retained = std::make_shared<DurableTreeContext>(DurableTreeContext{
      .state = firstHome, .server = server, .tree = stalled.tree,
    });
    retained->shippers.emplace(0, nullptr);

    {
      std::lock_guard lock(server.durableRoutingMutex);
      KJ_REQUIRE(server.stopObjectAdmissionVictim(stalled, test.now));
    }
    server.waitForAdmissionWal(firstHome, stalled.tree, retained, test.now);
    KJ_REQUIRE(server.objectVictim.has_value());
    deadline = server.objectVictim->deadline;
    const auto beforeDeadline = deadline - std::chrono::milliseconds(1);
    server.expireDurableAdmissions(beforeDeadline);
    KJ_EXPECT(server.queueDurable(incoming, 0, test.lease, beforeDeadline).status == Status::RETIRING);
    KJ_EXPECT(table.homeFor(stalled.tree) == stalled.home);
    KJ_EXPECT(server.durableAdmissionWalTimeouts.load() == 0);

    // The accept loop advances without any further pass by the first home.
    server.expireDurableAdmissions(deadline);
    KJ_EXPECT(!table.homeFor(stalled.tree));
    KJ_EXPECT(server.durableHomes.at(stalled.home)->home->walFull.load());
    KJ_EXPECT(server.durableAdmissionWalTimeouts.load() == 1);
    KJ_REQUIRE(server.queueDurable(incoming, 0, test.lease, deadline).status == Status::RETIRING);
    KJ_REQUIRE(server.objectVictim.has_value());
    const auto& nextVictim = *server.objectVictim;
    KJ_EXPECT(nextVictim.tree == next.tree);
    KJ_EXPECT(nextVictim.home != stalled.home);

    // The delayed home drops its bookkeeping without releasing the credit again.
    server.releaseClosedAdmissionTrees(firstHome, deadline);
    KJ_EXPECT(firstHome.admissionWalClosing.empty());
    KJ_EXPECT(!retained->shippers.empty());
  }
  KJ_REQUIRE(server.objectVictim.has_value());
  const auto nextVictim = *server.objectVictim;

  ThreadState nextHome;
  nextHome.durableHome = nextVictim.home;
  nextHome.durableSlot = std::make_shared<Slot>();
  {
    std::lock_guard lock(server.durableRoutingMutex);
    KJ_REQUIRE(server.stopObjectAdmissionVictim(nextVictim, deadline));
    server.durableHomes.at(nextVictim.home)->home->walFull = false;
  }
  server.waitForAdmissionWal(nextHome, nextVictim.tree,
      std::make_shared<DurableTreeContext>(DurableTreeContext{
        .state = nextHome, .server = server, .tree = nextVictim.tree,
      }), deadline);
  server.releaseClosedAdmissionTrees(nextHome, deadline);
  const auto retry = server.queueDurable(incoming, 0, test.lease, deadline).ticket;
  KJ_REQUIRE(retry.has_value());
  KJ_EXPECT(table.homeFor(retry->tree) == nextVictim.home);

  KJ_EXPECT(server.durableAdmissionRetirements.load() == 2);
  KJ_EXPECT(server.durableAdmissionWalTimeouts.load() == 1);
}

// Exercise the server's routing and accounting without starting homes or creating actors.
struct DatabaseAdmissionFixture {
  using Admission = server::DurableAdmission;
  static constexpr auto PREPARATION = ResourceBudget::PREPARATION_MEMORY;
  // Advance the routing clock explicitly while the budget's real clock remains before the
  // preference deadline. No test waits for a real deadline or allocates the charged bytes.
  const Admission::Time now = Admission::Clock::now() + std::chrono::hours(1);
  const Admission::Time lease = now + std::chrono::seconds(5);
  static constexpr auto RETIREMENT_WAIT = std::chrono::seconds(1);
  ThreadedServer server{3, "", "", -1, {}, {}, &initializeV8()};
  const std::shared_ptr<ResourceBudget> budget = std::make_shared<ResourceBudget>(
      128 * ResourceBudget::MiB, 2, 3, ResourceBudget::ReclaimMode::NONE);
  const DurableRoute victim = route("victim", true);
  const DurableRoute incoming = route("incoming", true);
  const DurableRoute neighbor = route("neighbor", false);
  const DurableRoute competitor = route("competitor", false);
  std::shared_ptr<ResourceReservation> held = std::make_shared<ResourceReservation>(budget, 64, true);
  uint64_t victimTree = 0;

  DatabaseAdmissionFixture() {
    server.resources = budget;
    server.durableAdmission.emplace(Admission::Limits{
      .capacity = {.threads = 3, .descriptors = 20, .memory = 256},
      .tree = {.threads = 1, .descriptors = 3, .memory = 16},
      .event = {.descriptors = 1, .memory = 4},
      .residentTarget = 2,
      .mailboxDepth = 3,
      .mailboxBytes = 64,
    }, 1);
    for (auto id: {1u, 2u, 3u}) {
      auto thread = std::make_unique<ThreadedServer::Thread>();
      thread->homeId = id;
      thread->home.emplace();
      server.durableHomes.emplace(id, std::move(thread));
    }
    server.ready.store(true);
    KJ_REQUIRE(held->registerPreparation());
    victimTree = makeResident(victim);
    KJ_REQUIRE(server.durableAdmission->homeFor(victimTree) == 1u);
    home().databaseCanRetire = true;
    home().databaseLastUse = 1;
    home().databaseReservation = held;
  }

  ~DatabaseAdmissionFixture() {
    for (auto& [_, thread]: server.durableHomes) close(thread->wake);
  }

  static DurableRoute route(const char* object, bool database) {
    return {{database ? "database" : "tenant", object},
      {1, 1, 1, 1, database ? PLATFORM_DATABASE_COPY_PREFIX + std::string(object) : object,
        database ? "SqlDatabase" : "Counter"},
      {}, {}, {}};
  }

  ThreadedServer::Thread::DurableHome& home() {
    return *server.durableHomes.at(1)->home;
  }

  Admission::Result queue(const DurableRoute& route, Admission::Time at) {
    return server.queueDurable(route, 0, lease, at);
  }

  uint64_t makeResident(const DurableRoute& route) {
    auto ticket = queue(route, now).ticket;
    KJ_REQUIRE(ticket.has_value());
    auto& table = *server.durableAdmission;
    const auto homeId = table.homeFor(ticket->tree);
    KJ_REQUIRE(homeId.has_value());
    KJ_REQUIRE(table.begin(*ticket, *homeId, route.key, route.open, now) ==
        Admission::Delivery::ACCEPTED);
    KJ_REQUIRE(table.complete(*ticket, *homeId));
    auto& home = *server.durableHomes.at(*homeId)->home;
    home.resident.insert(ticket->tree);
    home.warmDefinition = route.open.definition;
    return ticket->tree;
  }

  void closeVictim(const DatabaseRetirement& selected) {
    std::lock_guard lock(server.durableRoutingMutex);
    KJ_REQUIRE(server.stopDurableIdleTree(victimTree, 1, false, &selected, now));
    KJ_REQUIRE(server.releaseDurableTree(victimTree, 1, true));
    // Mirror the home dropping its empty copy while the test keeps the final charge alive.
    home().warmDefinition.clear();
    home().definition.clear();
    home().databaseReservation.reset();
  }
};

KJ_TEST("an exited database home leaves its brief placement preference with the router") {
  using Admission = server::DurableAdmission;
  ThreadedServer server{3, "", "", -1, {}, {}, &initializeV8()};
  server.durableAdmission.emplace(Admission::Limits{
    .capacity = ThreadedServer::HOME_RESERVATION,
    .tree = {.memory = 16},
    .event = {.memory = 4},
    .residentTarget = 1,
    .mailboxDepth = 1,
    .mailboxBytes = 8,
  }, 1);
  KJ_REQUIRE(server.durableAdmission->reserveAuxiliary(ThreadedServer::HOME_RESERVATION));
  const auto now = Admission::Clock::now();
  auto thread = std::make_unique<ThreadedServer::Thread>();
  thread->home.emplace();
  thread->homeId = 1;
  thread->home->databasePreferredUntil = now + DATABASE_ADMISSION_GRACE;
  thread->thread = std::thread([] {});
  thread->descriptor = ThreadedServer::STOPPED;
  server.durableHomes.emplace(1, std::move(thread));
  server.liveThreads = 1;

  std::lock_guard lock(server.durableRoutingMutex);
  server.reapDurableHomes(now);
  KJ_EXPECT(server.durableHomes.empty());
  KJ_EXPECT(server.liveThreads.load() == 0);
  KJ_EXPECT(server.durableAdmission->state().reserved == Admission::Resources{});
  KJ_EXPECT(server.databaseHomePreferredUntil == now + DATABASE_ADMISSION_GRACE);
}

KJ_TEST("durable placement skips a full WAL Home for fresh trees and keeps existing routes") {
  DatabaseAdmissionFixture test;
  auto& table = *test.server.durableAdmission;
  for (auto& [_, thread]: test.server.durableHomes) thread->home->walFull = true;

  auto existing = test.queue(test.victim, test.now).ticket;
  KJ_REQUIRE(existing.has_value());
  KJ_EXPECT(table.homeFor(existing->tree) == 1u);

  auto refused = test.queue(test.neighbor, test.now);
  KJ_EXPECT(refused.status == DatabaseAdmissionFixture::Admission::Status::OVERLOADED);
  KJ_EXPECT(!refused.ticket.has_value());

  test.server.durableHomes.at(2)->home->walFull = false;
  auto replacement = test.queue(test.neighbor, test.now).ticket;
  KJ_REQUIRE(replacement.has_value());
  KJ_EXPECT(table.homeFor(replacement->tree) == 2u);
}

KJ_TEST("accept expiry releases every waiter and limits replacement to the actual pre-release total") {
  DatabaseAdmissionFixture test;
  auto& server = test.server;
  auto& table = *server.durableAdmission;
  ResourceReservation live(test.budget, 64);
  KJ_REQUIRE(live.registerPreparation());
  const auto selectedTotal = test.budget->admissionMaximum + DatabaseAdmissionFixture::PREPARATION;
  KJ_REQUIRE(live.allocateExternal(selectedTotal - test.budget->memoryReserved.load()));

  kj::EventLoop loop;
  kj::WaitScope waitScope(loop);
  auto first = server.reclaimIdleDatabase(test.now);
  auto second = server.reclaimIdleDatabase(test.now);
  KJ_REQUIRE(server.databaseVictim.has_value());
  auto selected = *server.databaseVictim;
  KJ_REQUIRE(selected.preparationCeiling == selectedTotal);
  KJ_EXPECT(test.budget->databasePreparationPreferredUntil == selected.deadline + DATABASE_ADMISSION_GRACE);
  test.closeVictim(selected);
  KJ_EXPECT(server.expireDurableAdmissions(selected.deadline - std::chrono::milliseconds(1)).empty());
  KJ_EXPECT(!first.poll(waitScope));

  // The home has not observed completion. A competing reservation shrank before the final
  // holder died, so the replacement must use the smaller total recorded at release.
  live.freeExternal(1);
  test.held.reset();
  KJ_EXPECT(server.expireDurableAdmissions(selected.deadline).empty());
  KJ_EXPECT(!server.databaseVictim);
  KJ_EXPECT(table.state().overloads == 0);
  KJ_REQUIRE(first.poll(waitScope));
  KJ_REQUIRE(second.poll(waitScope));
  auto replacement = first.wait(waitScope);
  KJ_REQUIRE(replacement != nullptr);
  KJ_EXPECT(second.wait(waitScope) == replacement);
  KJ_EXPECT(replacement->ceiling == selectedTotal - 1);
  ResourceReservation incoming(test.budget, 64, true);
  KJ_REQUIRE(live.allocateExternal(1));
  KJ_EXPECT(!incoming.registerPreparation(&*replacement));
  live.freeExternal(1);
  KJ_EXPECT(incoming.registerPreparation(&*replacement));
  KJ_EXPECT(test.budget->memoryReserved.load() == selectedTotal - 1);
}

KJ_TEST("accept expiry refuses every budget waiter while the charge is still held") {
  DatabaseAdmissionFixture test;
  auto& server = test.server;
  auto& table = *server.durableAdmission;
  auto neighbor = server.queueDurable(
      test.neighbor, 0, test.now + DatabaseAdmissionFixture::RETIREMENT_WAIT, test.now).ticket;
  KJ_REQUIRE(neighbor.has_value());
  kj::EventLoop loop;
  kj::WaitScope waitScope(loop);
  auto first = server.reclaimIdleDatabase(test.now);
  auto second = server.reclaimIdleDatabase(test.now);
  KJ_REQUIRE(server.databaseVictim.has_value());
  const auto deadline = server.databaseVictim->deadline;
  KJ_EXPECT(deadline == test.now + DatabaseAdmissionFixture::RETIREMENT_WAIT);
  KJ_EXPECT_LOG(WARNING, "idle database admission retirement timed out");
  const auto expired = server.expireDurableAdmissions(deadline);
  KJ_REQUIRE(expired.size() == 1);
  KJ_EXPECT(expired.front() == *neighbor);
  KJ_REQUIRE(first.poll(waitScope));
  KJ_REQUIRE(second.poll(waitScope));
  KJ_EXPECT(!first.wait(waitScope));
  KJ_EXPECT(!second.wait(waitScope));
  KJ_EXPECT(!server.databaseVictim);
  KJ_EXPECT(!test.home().databaseCanRetire);
  KJ_EXPECT(table.state().overloads == 1);
  KJ_EXPECT(table.state().expired == 1);
  KJ_EXPECT(test.budget->databasePreparationPreferredUntil == deadline);
}

KJ_TEST("the server rechecks the deadline and activity before stopping the selected tree") {
  using Admission = DatabaseAdmissionFixture::Admission;
  DatabaseAdmissionFixture test;
  auto& server = test.server;
  auto& table = *server.durableAdmission;
  test.makeResident(test.neighbor);
  KJ_REQUIRE(test.queue(test.incoming, test.now).status == Admission::Status::RETIRING);
  KJ_REQUIRE(server.databaseVictim.has_value());
  const auto selected = *server.databaseVictim;
  auto waiting = test.queue(test.victim, test.now).ticket;
  KJ_REQUIRE(waiting.has_value());
  std::lock_guard lock(server.durableRoutingMutex);
  auto stop = [&](Admission::Time at) {
    return server.stopDurableIdleTree(test.victimTree, 1, false, &selected, at);
  };
  KJ_EXPECT(!stop(test.now));
  KJ_REQUIRE(table.cancel(*waiting) == Admission::Cancellation::RELEASED);
  KJ_EXPECT(!stop(selected.deadline));
  KJ_EXPECT(table.isIdleTree(test.victimTree, 1));
  ++test.home().databaseLastUse;
  const auto beforeDeadline = selected.deadline - std::chrono::milliseconds(1);
  KJ_EXPECT(!stop(beforeDeadline));
  test.home().databaseLastUse = selected.lastUse;
  KJ_EXPECT(stop(beforeDeadline));
}

KJ_TEST("queueDurable holds the returned tree and preparation credits until a database claims them") {
  using Admission = DatabaseAdmissionFixture::Admission;
  using Status = Admission::Status;
  DatabaseAdmissionFixture test;
  auto& server = test.server;
  auto& table = *server.durableAdmission;
  test.makeResident(test.neighbor);
  ResourceReservation live(test.budget, 64);
  KJ_REQUIRE(live.registerPreparation());
  KJ_REQUIRE(test.queue(test.incoming, test.now).status == Status::RETIRING);
  KJ_REQUIRE(server.databaseVictim.has_value());
  const auto selected = *server.databaseVictim;
  KJ_EXPECT(test.budget->databasePreparationPreferredUntil == selected.deadline + DATABASE_ADMISSION_GRACE);
  test.closeVictim(selected);
  KJ_REQUIRE(server.databaseVictim->treePreferred);
  test.held.reset();
  const auto returnedAt = test.now + std::chrono::milliseconds(200);
  {
    std::lock_guard lock(server.durableRoutingMutex);
    server.finishDatabaseRetirement(selected.outcome(returnedAt, false, false), returnedAt);
  }
  KJ_EXPECT(test.budget->databasePreparationPreferredUntil == returnedAt + DATABASE_ADMISSION_GRACE);
  KJ_EXPECT(test.home().databasePreferredUntil == returnedAt + DATABASE_ADMISSION_GRACE);
  KJ_EXPECT(test.queue(test.neighbor, returnedAt).status == Status::QUEUED);
  // There is a spare home, but the only free tree credit is reserved for the database.
  KJ_EXPECT(test.queue(test.competitor, returnedAt).status == Status::OVERLOADED);
  ResourceReservation ordinary(test.budget, 64);
  KJ_EXPECT(!ordinary.registerPreparation());
  const auto claimed = test.queue(test.incoming, returnedAt);
  KJ_REQUIRE(claimed.ticket.has_value());
  KJ_EXPECT(table.homeFor(claimed.ticket->tree) == 1u);
  auto database = std::make_shared<ResourceReservation>(test.budget, 64, true);
  KJ_EXPECT(database->registerPreparation());
  KJ_EXPECT(test.budget->databasePreparationPreferredUntil == Admission::Time{});

  // If queueDurable consumed the tree preference, the ordinary caller can use the tree after
  // this database closes, even though the preference's time has not elapsed.
  {
    std::lock_guard lock(server.durableRoutingMutex);
    KJ_REQUIRE(table.cancel(*claimed.ticket) == Admission::Cancellation::RELEASED);
    KJ_REQUIRE(server.stopDurableIdleTree(claimed.ticket->tree, 1, false, nullptr));
    KJ_REQUIRE(server.releaseDurableTree(claimed.ticket->tree, 1, false));
  }
  database.reset();
  KJ_EXPECT(test.queue(test.competitor, returnedAt).status == Status::QUEUED);
  KJ_EXPECT(ordinary.registerPreparation());
}

KJ_TEST("SQLite allocations share the copy reservation with V8 and return only their net change") {
  constexpr auto MiB = ResourceBudget::MiB;
  const auto budget =
      std::make_shared<ResourceBudget>(96 * MiB, 4, 2, ResourceBudget::ReclaimMode::NONE);
  ResourceReservation copy(budget, 64, true);
  KJ_REQUIRE(copy.registerPreparation());
  const auto baseline = budget->memoryReserved.load();
  SqliteMemoryAccount memory;
  SqliteMemoryScope scope(memory, 4 * MiB, &copy);
  auto* block = sqliteMemMalloc(4096);
  KJ_REQUIRE(block != nullptr);
  KJ_DEFER(sqliteMemFree(block));
  const auto original = memory.bytes();
  KJ_EXPECT(original >= 4096);
  KJ_EXPECT(budget->memoryReserved.load() == baseline + MiB);

  // Saturate the process with the copy's independently accounted ArrayBuffers.
  const auto buffers = budget->memoryMaximum - budget->memoryReserved.load();
  KJ_REQUIRE(copy.allocateExternal(buffers));
  KJ_EXPECT(sqliteMemRealloc(block, MiB + 4096) == nullptr);
  KJ_EXPECT(SqliteMemoryScope::getLimitRefusal() == SqliteMemoryScope::LimitRefusal::PROCESS);
  KJ_EXPECT(memory.bytes() == original);
  KJ_EXPECT(budget->sqliteMemoryReserved.load() == MiB);
  KJ_EXPECT(budget->memoryReserved.load() == budget->memoryMaximum);
  copy.freeExternal(buffers);
  SqliteMemoryScope::clearLimitRefusal();
  KJ_EXPECT(sqliteMemRealloc(block, 4 * MiB + 4096) == nullptr);
  KJ_EXPECT(SqliteMemoryScope::getLimitRefusal() == SqliteMemoryScope::LimitRefusal::DATABASE);
  KJ_EXPECT(memory.bytes() == original);

  auto* grown = sqliteMemRealloc(block, MiB + 4096);
  KJ_REQUIRE(grown != nullptr);
  block = grown;
  const auto growth = memory.bytes();
  KJ_EXPECT(growth >= MiB + 4096);
  KJ_EXPECT(budget->memoryReserved.load() == baseline + 2 * MiB);
  KJ_EXPECT(budget->sqliteMemoryReserved.load() == 2 * MiB);

  auto* shrunk = sqliteMemRealloc(block, 1024);
  KJ_REQUIRE(shrunk != nullptr);
  block = shrunk;
  KJ_EXPECT(memory.bytes() >= 1024 && memory.bytes() < original);
  KJ_EXPECT(budget->memoryReserved.load() == baseline + MiB);
  KJ_EXPECT(budget->sqliteMemoryReserved.load() == MiB);
  sqliteMemFree(block);
  block = nullptr;
  KJ_EXPECT(memory.bytes() == 0);
  KJ_EXPECT(budget->sqliteMemoryReserved.load() == 0);
  KJ_EXPECT(budget->memoryReserved.load() == baseline);
}

KJ_TEST("SQLite heap held by multiple databases meets the process ceiling and returns on close") {
  constexpr auto MiB = ResourceBudget::MiB;
  constexpr int queryBytes = int(MiB) + 192 * 1024;
  const auto budget =
      std::make_shared<ResourceBudget>(96 * MiB, 4, 2, ResourceBudget::ReclaimMode::NONE);
  auto firstCopy = std::make_shared<ResourceReservation>(budget, 64, true);
  auto secondCopy = std::make_shared<ResourceReservation>(budget, 64, true);
  ResourceReservation competitor(budget, 64);
  KJ_REQUIRE(firstCopy->registerPreparation());
  KJ_REQUIRE(secondCopy->registerPreparation());
  KJ_REQUIRE(competitor.registerPreparation());

  installSqliteCustomAllocator();
  auto dir = kj::newInMemoryDirectory(kj::nullClock());
  SqliteDatabase::WalTransactionLimit firstLimit(MiB), secondLimit(MiB);
  SqliteDatabase::Vfs firstVfs(*dir, {.walTransactionLimit = &firstLimit});
  SqliteDatabase::Vfs secondVfs(*dir, {.walTransactionLimit = &secondLimit});
  const auto mode = kj::WriteMode::CREATE | kj::WriteMode::MODIFY;
  auto openFirst = [&] {
    return kj::heap<SqliteDatabase>(firstVfs, kj::Path({"one.db"}), mode, 4 * MiB, kj::maxValue,
        SqliteObserver::DEFAULT, kj::none, firstCopy);
  };
  const auto beforeOpen = budget->memoryReserved.load();
  auto first = openFirst();
  auto second = kj::heap<SqliteDatabase>(secondVfs, kj::Path({"two.db"}), mode, 4 * MiB,
      kj::maxValue, SqliteObserver::DEFAULT, kj::none, secondCopy);
  auto verify = [&] {
    const auto firstCharge = SqliteProcessMemoryBudget::chargeFor(first->getSqliteMemoryBytes());
    const auto secondCharge = SqliteProcessMemoryBudget::chargeFor(second->getSqliteMemoryBytes());
    KJ_EXPECT(firstCopy->sqliteMemoryCharge() == firstCharge);
    KJ_EXPECT(secondCopy->sqliteMemoryCharge() == secondCharge);
    KJ_EXPECT(budget->sqliteMemoryReserved.load() == firstCharge + secondCharge);
    return firstCharge + secondCharge;
  };
  auto idleBytes = verify();
  KJ_REQUIRE(idleBytes == 2 * MiB);
  KJ_EXPECT(budget->memoryReserved.load() == beforeOpen + idleBytes);
  const auto buffers = budget->memoryMaximum - budget->memoryReserved.load() - MiB;
  KJ_REQUIRE(competitor.allocateExternal(buffers));

  firstLimit.setPageSize(4096);
  secondLimit.setPageSize(4096);
  {
    auto held = first->run("SELECT randomblob(?)", queryBytes);
    KJ_REQUIRE(held.getBlob(0).size() == queryBytes);
    const auto holdingBytes = verify();
    KJ_EXPECT(holdingBytes == 3 * MiB);
    KJ_EXPECT(budget->memoryReserved.load() == beforeOpen + holdingBytes + buffers);
    {
      // Trusted work outside the transaction still acquires and returns the step.
      auto maintenance = second->run("SELECT randomblob(?)", queryBytes);
      KJ_REQUIRE(maintenance.getBlob(0).size() == queryBytes);
      KJ_EXPECT(verify() == holdingBytes + MiB);
      KJ_EXPECT(budget->memoryReserved.load() == budget->memoryMaximum + MiB);
    }
    KJ_EXPECT(verify() == holdingBytes);
    secondLimit.begin();
    second->run("SAVEPOINT pending");
    KJ_EXPECT_THROW_MESSAGE("out of memory", second->run("SELECT randomblob(?)", queryBytes));
    KJ_EXPECT(secondLimit.wasProcessMemoryRefused() && !secondLimit.wasMemoryRefused());
    second->rollbackWalTransaction();
    secondLimit.end(*second, /*rolledBack=*/true);
    KJ_EXPECT(!second->observedCriticalError());
    KJ_EXPECT(held.getBlob(0).size() == queryBytes);
    KJ_EXPECT(budget->withinMaximum());
  }
  KJ_EXPECT(verify() == idleBytes);
  secondLimit.begin();
  {
    auto admitted = second->run("SELECT randomblob(?)", queryBytes);
    KJ_EXPECT(admitted.getBlob(0).size() == queryBytes);
  }
  secondLimit.end(*second);

  // The copy can outlive its connection. Its SQLite bytes must be available
  // before the copy returns its own reservation to the process.
  first->close();
  KJ_EXPECT(firstCopy->sqliteMemoryCharge() == 0);
  KJ_EXPECT(verify() == MiB);
  const auto openHeadroom = budget->memoryMaximum - budget->memoryReserved.load();
  KJ_REQUIRE(competitor.allocateExternal(openHeadroom));
  first = openFirst();
  KJ_EXPECT(budget->memoryReserved.load() == budget->memoryMaximum + MiB);
  first->reset();
  KJ_EXPECT(budget->memoryReserved.load() == budget->memoryMaximum + MiB);
  KJ_EXPECT(first->run("SELECT 1").getInt(0) == 1);
  KJ_EXPECT(verify() == 2 * MiB);
  competitor.freeExternal(openHeadroom);
  first = nullptr;
  second = nullptr;
  KJ_EXPECT(budget->sqliteMemoryReserved.load() == 0);
  KJ_EXPECT(budget->memoryReserved.load() == beforeOpen + buffers);
  competitor.freeExternal(buffers);
  KJ_EXPECT(budget->memoryReserved.load() == beforeOpen);
}

struct ObjectSqlHeapTest {
  static constexpr auto MiB = ResourceBudget::MiB;
  static constexpr int largeBlob = int(MiB) + 192 * 1024;
  const std::shared_ptr<ResourceBudget> budget =
      std::make_shared<ResourceBudget>(96 * MiB, 4, 2, ResourceBudget::ReclaimMode::NONE);
  std::shared_ptr<ResourceReservation> copy = std::make_shared<ResourceReservation>(budget, 64);
  kj::EventLoop loop;
  kj::WaitScope waitScope{loop};
  OutputGate gate;
  kj::Own<const kj::Directory> dir;
  kj::Own<SqliteDatabase::Vfs> vfs;
  SqliteDatabase* db;
  unsigned commits = 0;
  kj::Own<ActorSqlite> actor;

  explicit ObjectSqlHeapTest(size_t memoryLimit) {
    KJ_REQUIRE(copy->registerPreparation());
    installSqliteCustomAllocator();
    dir = kj::newInMemoryDirectory(kj::nullClock());
    vfs = kj::heap<SqliteDatabase::Vfs>(*dir);
    auto connection = kj::heap<SqliteDatabase>(*vfs, kj::Path({"object.db"}),
        kj::WriteMode::CREATE | kj::WriteMode::MODIFY, memoryLimit, kj::maxValue,
        SqliteObserver::DEFAULT, kj::none, copy);
    db = connection.get();
    actor = kj::heap<ActorSqlite>(kj::mv(connection), gate, [this](SpanParent) {
      ++commits;
      return kj::READY_NOW;
    });
    run("CREATE TABLE entries (id INTEGER PRIMARY KEY, payload BLOB)");
    run("INSERT INTO entries VALUES (1, NULL)");
    flush();
    KJ_REQUIRE(commits == 1);
  }

  template <typename... Params>
  void run(kj::StringPtr sql, Params... params) {
    db->executeObjectSql([&] { db->run({.regulator = SqliteDatabase::TRUSTED}, sql, params...); });
  }

  int rows() {
    return db->executeObjectSql([&] { return db->run("SELECT count(*) FROM entries").getInt(0); });
  }

  void flush() {
    KJ_REQUIRE_NONNULL(actor->onNoPendingFlush(nullptr)).wait(waitScope);
  }
};

KJ_TEST(
    "ordinary object SQLite heap refusal rolls back and leaves the implicit commit gate usable") {
  ObjectSqlHeapTest t(ObjectSqlHeapTest::MiB);
  {
    SqliteDatabase::ObjectSqlTransaction txn(*t.db);
    t.db->notifyWrite();
    t.db->run("SAVEPOINT object_sync");
    t.run("INSERT INTO entries VALUES (2, NULL)");
    KJ_EXPECT_THROW_MESSAGE("SQL_MEMORY_LIMIT_EXCEEDED",
        t.run("INSERT INTO entries VALUES (3, randomblob(?))", ObjectSqlHeapTest::largeBlob));
    KJ_EXPECT(txn.wasRefused());
    KJ_EXPECT_THROW_MESSAGE(
        "SQL_MEMORY_LIMIT_EXCEEDED", t.run("INSERT INTO entries VALUES (4, NULL)"));
  }
  KJ_EXPECT(t.rows() == 1);
  KJ_EXPECT(!t.db->observedCriticalError());
  t.flush();
  KJ_EXPECT(t.commits == 1);
  t.run("INSERT INTO entries VALUES (5, NULL)");
  t.flush();
  KJ_EXPECT(t.commits == 2);
  KJ_EXPECT(t.rows() == 2);
}

KJ_TEST("ordinary object SQLite refusal of the first write keeps the connection open") {
  ObjectSqlHeapTest t(ObjectSqlHeapTest::MiB);
  KJ_EXPECT_THROW_MESSAGE("SQL_MEMORY_LIMIT_EXCEEDED",
      t.run("INSERT INTO entries VALUES (2, randomblob(?))", ObjectSqlHeapTest::largeBlob));
  KJ_EXPECT(!t.db->observedCriticalError());
  KJ_EXPECT(t.rows() == 1);
  t.flush();
  KJ_EXPECT(t.commits == 1);
  t.run("INSERT INTO entries VALUES (3, NULL)");
  t.flush();
  KJ_EXPECT(t.commits == 2);
  KJ_EXPECT(t.rows() == 2);
}

KJ_TEST("ordinary object SQLite refusal fails a response already waiting on the output gate") {
  ObjectSqlHeapTest t(ObjectSqlHeapTest::MiB);
  t.run("INSERT INTO entries VALUES (2, NULL)");
  t.actor->blockTransaction(kj::NEVER_DONE);
  auto waitingResponse = t.gate.wait(nullptr);
  KJ_REQUIRE(!waitingResponse.poll(t.waitScope));
  KJ_EXPECT_THROW_MESSAGE("SQL_MEMORY_LIMIT_EXCEEDED",
      t.run("INSERT INTO entries VALUES (3, randomblob(?))", ObjectSqlHeapTest::largeBlob));
  KJ_EXPECT_THROW_MESSAGE("SQL_MEMORY_LIMIT_EXCEEDED", waitingResponse.wait(t.waitScope));
  KJ_EXPECT(t.db->observedCriticalError());
  KJ_EXPECT(t.rows() == 1);
  KJ_EXPECT_THROW_MESSAGE("SQL_MEMORY_LIMIT_EXCEEDED", t.flush());
  KJ_EXPECT(t.commits == 1);
}

KJ_TEST("ordinary object SQLite process refusal rolls back and retries on the same connection") {
  constexpr auto MiB = ObjectSqlHeapTest::MiB;
  ObjectSqlHeapTest t(4 * MiB);
  ResourceReservation other(t.budget, 64);
  KJ_REQUIRE(other.registerPreparation());
  const auto available = t.budget->memoryMaximum - t.budget->memoryReserved.load();
  KJ_REQUIRE(other.allocateExternal(available));
  {
    SqliteDatabase::ObjectSqlTransaction txn(*t.db);
    t.db->notifyWrite();
    t.db->run("SAVEPOINT object_sync");
    t.run("INSERT INTO entries VALUES (2, NULL)");
    auto refusal = kj::runCatchingExceptions([&] {
      t.run("INSERT INTO entries VALUES (3, randomblob(?))", ObjectSqlHeapTest::largeBlob);
    });
    auto& error = KJ_REQUIRE_NONNULL(refusal);
    KJ_EXPECT(error.getType() == kj::Exception::Type::OVERLOADED);
    KJ_EXPECT(KJ_REQUIRE_NONNULL(error.getDetail(jsg::COWORKERD_CODE_DETAIL_ID)).asChars() ==
        kj::StringPtr("OVERLOADED").asArray());
    KJ_EXPECT(error.getDetail(jsg::COWORKERD_SQL_RETRY_DETAIL_ID) != kj::none);
  }
  KJ_EXPECT(!t.db->observedCriticalError());
  KJ_EXPECT(t.rows() == 1);
  t.flush();
  KJ_EXPECT(t.commits == 1);
  other.freeExternal(available);
  t.run("INSERT INTO entries VALUES (3, randomblob(?))", ObjectSqlHeapTest::largeBlob);
  t.flush();
  KJ_EXPECT(t.commits == 2);
  KJ_EXPECT(t.rows() == 2);

  const auto warmCharge = t.copy->sqliteMemoryCharge();
  t.db->trimIdleObjectSqlHeap();
  KJ_EXPECT(t.copy->sqliteMemoryCharge() < warmCharge);
  auto statement = t.db->prepare("SELECT payload FROM entries WHERE id = 3");
  auto held = t.db->executeObjectSql([&] { return statement.run(); });
  const auto charge = t.copy->sqliteMemoryCharge();
  const auto roundUp = ObjectSqlHeapReservation::chargeFor(t.db->getSqliteMemoryBytes());
  KJ_EXPECT(charge >= roundUp && charge <= roundUp + ObjectSqlHeapReservation::STEP_BYTES);
  KJ_EXPECT(charge > MiB);
  KJ_EXPECT(t.budget->sqliteMemoryReserved.load() == charge);
  t.db->close();
  KJ_EXPECT(t.copy->sqliteMemoryCharge() == 0);
  KJ_EXPECT(t.budget->sqliteMemoryReserved.load() == 0);
  KJ_EXPECT_THROW_MESSAGE("database has been closed", held.getBlob(0));
}

KJ_TEST("a copy logs SQLite charge drift and returns its recorded memory once") {
  constexpr auto MiB = ResourceBudget::MiB;
  auto budget = std::make_shared<ResourceBudget>(96 * MiB, 4, 2, ResourceBudget::ReclaimMode::NONE);
  const auto baseline = budget->memoryReserved.load();
  {
    KJ_EXPECT_LOG(ERROR, "SQLite heap charge remained when releasing a copy reservation");
    ResourceReservation copy(budget, 64, true);
    KJ_REQUIRE(copy.registerPreparation());
    KJ_REQUIRE(copy.resizeSqliteMemory(0, MiB, true));
    KJ_EXPECT_LOG(ERROR, "SQLite heap change exceeded the copy's recorded charge");
    KJ_REQUIRE(copy.resizeSqliteMemory(2 * MiB, 0, true));
    KJ_EXPECT(budget->sqliteMemoryReserved.load() == 0);
    KJ_REQUIRE(copy.resizeSqliteMemory(0, MiB, true));
  }
  KJ_EXPECT(budget->sqliteMemoryReserved.load() == 0);
  KJ_EXPECT(budget->memoryReserved.load() == baseline);
}

KJ_TEST("fatal record identifies only the invocation on the current V8 thread") {
  int fds[2];
  KJ_SYSCALL(pipe(fds));
  KJ_DEFER(close(fds[0]));
  KJ_DEFER(close(fds[1]));
  v8::Isolate::CreateParams params;
  params.array_buffer_allocator_shared.reset(v8::ArrayBuffer::Allocator::NewDefaultAllocator());
  auto* isolate = v8::Isolate::New(newGroup(), params);
  KJ_DEFER(isolate->Dispose());
  auto* otherIsolate = v8::Isolate::New(newGroup(), params);
  KJ_DEFER(otherIsolate->Dispose());
  auto readRecord = [&] {
    char row[PIPE_BUF];
    const auto count = read(fds[0], row, sizeof(row));
    KJ_REQUIRE(count > 0);
    return kj::heapString(row, count);
  };
  auto checkUnknown = [&] {
    KJ_EXPECT(
        readRecord() == kj::str("{\"event\":\"v8-fatal-undetermined\",\"pid\":", getpid(), "}\n"));
  };
  const kj::StringPtr identity =
      "\"workerId\":\"tenant/w\",\"versionId\":\"v1\","
      "\"invocationId\":\"call\",\"isolate\":\"coworkerd-v1:tenant/w@v1#5\",";
  FatalInvocation invocation(isolate, identity);
  writeFatalRecord(fds[1]);
  checkUnknown();  // A scope alone does not prove the isolate is current.
  {
    v8::Locker locker(isolate);
    v8::Isolate::Scope active(isolate);
    std::thread other([&] { writeFatalRecord(fds[1]); });
    other.join();
    checkUnknown();
    auto checkIdentity = [&](kj::StringPtr expected) {
      writeFatalRecord(fds[1]);
      KJ_EXPECT(readRecord() ==
          kj::str("{\"event\":\"v8-fatal\",\"pid\":", getpid(), ",",
              expected.slice(0, expected.size() - 1), "}\n"));
    };
    checkIdentity(identity);
    {
      const kj::StringPtr nestedIdentity = "\"invocationId\":\"nested\",";
      FatalInvocation nested(isolate, nestedIdentity);
      checkIdentity(nestedIdentity);
    }
    checkIdentity(identity);  // The outer scope is current again.
    {
      // Another isolate entered on this thread, with this scope still the top one.
      v8::Locker otherLocker(otherIsolate);
      v8::Isolate::Scope otherEntered(otherIsolate);
      KJ_REQUIRE(v8::Isolate::TryGetCurrent() == otherIsolate);
      writeFatalRecord(fds[1]);
      checkUnknown();
    }
    checkIdentity(identity);
  }
}

KJ_TEST("an entry outside any scope or live call takes the Worker's load identity") {
  // Startup, logging and dynamic import entries ask scopedExecutionIdentity() whom a fatal error
  // belongs to. With no enclosing scope of the isolate and no I/O context (a legacy dynamic import
  // continues outside its call's), the isolate still runs only its own Worker's code.
  auto limitsOwner = kj::refcounted<IsolateLimits>(100, 32,
      kj::str("\"workerId\":\"tenant/w\",\"versionId\":\"v1\",\"invocationId\":\"load\","), nullptr,
      newGroup());
  auto& limits = *limitsOwner;
  v8::Isolate::CreateParams params;
  params.array_buffer_allocator_shared.reset(v8::ArrayBuffer::Allocator::NewDefaultAllocator());
  auto* isolate = v8::Isolate::New(newGroup(), params);
  KJ_DEFER(isolate->Dispose());
  auto* otherIsolate = v8::Isolate::New(newGroup(), params);
  KJ_DEFER(otherIsolate->Dispose());
  limits.isolate = isolate;  // as customizeIsolate() records it
  KJ_REQUIRE(!IoContext::hasCurrent());
  KJ_EXPECT(KJ_ASSERT_NONNULL(scopedExecutionIdentity(limits, isolate)) == limits.identity);
  {
    // An enclosing scope of this isolate (the load or the call) takes precedence.
    FatalInvocation call(isolate, "\"invocationId\":\"call\",");
    KJ_EXPECT(KJ_ASSERT_NONNULL(scopedExecutionIdentity(limits, isolate)) == "\"invocationId\":\"call\",");
    // An entry on an isolate that is not this Worker's own is named by nobody.
    KJ_EXPECT(scopedExecutionIdentity(limits, otherIsolate) == kj::none);
  }
  limits.durableEvents = true;
  KJ_EXPECT(scopedExecutionIdentity(limits, isolate) == kj::none);
}

KJ_TEST("another Worker's call never lends its identity to this Worker's entry") {
  auto limitsOwner = kj::refcounted<IsolateLimits>(100, 32, kj::str("\"invocationId\":\"load\","), nullptr, newGroup());
  auto& limits = *limitsOwner;
  auto otherOwner = kj::refcounted<IsolateLimits>(100, 32, kj::str("\"invocationId\":\"other-load\","), nullptr, newGroup());
  auto& other = *otherOwner;
  auto* isolate = reinterpret_cast<v8::Isolate*>(&limits);  // only compared, never entered
  limits.isolate = isolate;
  const kj::StringPtr call = "\"invocationId\":\"call\",";
  // The current I/O context's call runs this Worker: its identity.
  KJ_EXPECT(KJ_ASSERT_NONNULL(entryFatalIdentity(limits, isolate, kj::none, &limits, call)) == call);
  // It runs another Worker: this entry keeps its own Worker's load identity.
  KJ_EXPECT(KJ_ASSERT_NONNULL(entryFatalIdentity(limits, isolate, kj::none, &other, call)) ==
      limits.identity);
  // No I/O context.
  KJ_EXPECT(KJ_ASSERT_NONNULL(entryFatalIdentity(limits, isolate, kj::none, nullptr, ""_kj)) ==
      limits.identity);
  // An enclosing scope of this isolate comes first.
  KJ_EXPECT(KJ_ASSERT_NONNULL(entryFatalIdentity(
                limits, isolate, kj::StringPtr("\"invocationId\":\"outer\","), &limits, call)) ==
      "\"invocationId\":\"outer\",");
}

// A minimal jsg isolate, for the server's own startup entry on a real jsg::Lock.
struct WrapperForAccounting: public jsg::Object {
  static jsg::Ref<WrapperForAccounting> constructor(jsg::Lock& js) {
    return js.alloc<WrapperForAccounting>();
  }
  JSG_RESOURCE_TYPE(WrapperForAccounting) {}
};
struct StartupEntryGlobal: public jsg::Object, public jsg::ContextGlobal {
  JSG_RESOURCE_TYPE(StartupEntryGlobal) {
    JSG_NESTED_TYPE(WrapperForAccounting);
  }
};
JSG_DECLARE_ISOLATE_TYPE(StartupEntryIsolate, StartupEntryGlobal, WrapperForAccounting);

KJ_TEST("JSG wrapper pressure reaches V8 without a second charge to a Worker") {
  auto& system = initializeV8();
  initializeServerAutogates();
  KJ_DEFER(util::Autogate::deinitAutogate());
  auto limitsOwner = kj::refcounted<IsolateLimits>(
      10000, 128, kj::str("\"workerId\":\"a/wrappers\","), nullptr, newGroup());
  auto& limits = *limitsOwner;
  StartupEntryIsolate isolate(system, limits.group, nullptr, kj::heap<jsg::IsolateObserver>(),
      jsg::defaultExternalStringAllocator(), limits.getCreateParams());
  isolate.runInLockScope([&](StartupEntryIsolate::Lock& lock) {
    auto* v8Isolate = lock.v8Isolate;
    limits.customizeIsolate(v8Isolate);
    v8::HandleScope handles(v8Isolate);
    auto context = lock.newContext<StartupEntryGlobal>().getHandle(lock);
    v8::Context::Scope inContext(context);
    auto before = limits.memory->otherExternal();
    auto source = v8::String::NewFromUtf8Literal(v8Isolate,
        "globalThis.keep = Array.from({length:4096}, () => new WrapperForAccounting());");
    KJ_ASSERT(!v8::Script::Compile(context, source).ToLocalChecked()->Run(context).IsEmpty());
    auto& tracer = jsg::HeapTracer::getTracer(v8Isolate);
    tracer.flushExternalMemory();
    KJ_EXPECT(tracer.getReportedWrappableBytes() >= jsg::HeapTracer::kExternalMemoryFlushBytes);
    KJ_EXPECT(v8Isolate->GetExternalMemory() >= tracer.getReportedWrappableBytes());
    KJ_EXPECT(limits.memory->otherExternal() == before);
    // A still-unreported wrapper must not mask an unrelated adjustment.
    auto extra = v8::String::NewFromUtf8Literal(v8Isolate, "keep.push(new WrapperForAccounting())");
    KJ_ASSERT(!v8::Script::Compile(context, extra).ToLocalChecked()->Run(context).IsEmpty());
    KJ_EXPECT(tracer.getChargedWrappableBytes() > tracer.getReportedWrappableBytes());
    auto adjustment = lock.getExternalMemoryAdjustment(1ull << 20);
    KJ_EXPECT(limits.memory->otherExternal() == before + (1ull << 20));
  });
}

KJ_TEST("a startup entry opens the fatal scope of its Worker and closes it") {
  auto& system = initializeV8();
  auto limitsOwner = kj::refcounted<IsolateLimits>(100, 32,
      kj::str("\"workerId\":\"tenant/w\",\"versionId\":\"v1\",\"invocationId\":\"load\","), nullptr,
      newGroup());
  auto& limits = *limitsOwner;
  StartupEntryIsolate jsgIsolate(system, newGroup(), nullptr, kj::heap<jsg::IsolateObserver>());
  jsgIsolate.runInLockScope([&](StartupEntryIsolate::Lock& lock) {
    limits.customizeIsolate(lock.v8Isolate);
    KJ_EXPECT(FatalInvocation::forIsolate(lock.v8Isolate) == nullptr);
    kj::OneOf<kj::Exception, kj::Duration> result;
    {
      auto entry = limits.enterStartupJs(lock, result);
      const auto* scope = FatalInvocation::forIsolate(lock.v8Isolate);
      KJ_ASSERT(scope != nullptr, "the startup entry pushed no fatal scope");
      KJ_EXPECT(scope->getIdentity() == limits.identity);
    }
    KJ_EXPECT(FatalInvocation::forIsolate(lock.v8Isolate) == nullptr);
    // A durable role's entry pushes none.
    limits.durableEvents = true;
    {
      auto entry = limits.enterLoggingJs(lock, result);
      KJ_EXPECT(FatalInvocation::forIsolate(lock.v8Isolate) == nullptr);
    }
  });
}

KJ_TEST("resident durable event preparation uses its existing charge above the admission ceiling") {
  auto budget = std::make_shared<ResourceBudget>(256ull << 20, 10, 16);
  ResourceReservation copy(budget, 128);
  KJ_ASSERT(copy.registerPreparation());
  const auto borrowed = budget->admissionMaximum - budget->memoryReserved.load() + 1;
  KJ_ASSERT(budget->change(0, borrowed, 0, 0));
  const auto held = budget->memoryReserved.load();
  const char* refusal = nullptr;
  KJ_EXPECT(!copy.prepare(&refusal));
  KJ_REQUIRE(refusal != nullptr);
  KJ_EXPECT(kj::StringPtr(refusal) == "copy-memory"_kj);
  copy.prepareResident();
  KJ_EXPECT(budget->memoryReserved.load() == held);
  KJ_EXPECT(copy.preparing == 2);
  copy.prepared();
  KJ_EXPECT(copy.preparing == 1);
  KJ_ASSERT(budget->change(borrowed, 0, 0, 0));
}

KJ_TEST("actual reservation arithmetic, both watermarks and RAII release") {
  initializeV8();
  auto budget = std::make_shared<ResourceBudget>(2ull << 30, 10, 512);
  KJ_EXPECT(budget->memoryMaximum - budget->admissionMaximum == (2ull << 30) / 10);
  auto smaller = std::make_shared<ResourceBudget>(2ull << 30, 10, 16);
  KJ_EXPECT(smaller->memoryMaximum - smaller->admissionMaximum == (2ull << 30) / 10);
  const auto baseline = budget->memoryReserved.load();
  {
    auto reservation = std::make_shared<ResourceReservation>(budget, 128);
    KJ_ASSERT(reservation->registerPreparation());
    auto seed = budget->memoryReserved.load();
    KJ_EXPECT(baseline == 0 && seed == ResourceBudget::PREPARATION_HEAP &&
        budget->residents.load() == 1);
    KJ_EXPECT(reservation->retainSource(100));
    KJ_EXPECT(budget->memoryReserved.load() == seed + 100);
    KJ_EXPECT(reservation->allocateExternal(4096));
    KJ_EXPECT(budget->memoryReserved.load() == seed + 100 + 4096);
    KJ_EXPECT(!reservation->allocateExternal(2ull << 30));
    KJ_EXPECT(budget->memoryReserved.load() == seed + 100 + 4096);
    reservation->freeExternal(4096);
    KJ_EXPECT(budget->memoryReserved.load() == seed + 100);
    {
      ResourcePreparation preparation(reservation);
      KJ_EXPECT(reservation->preparing == 1);
    }
    KJ_EXPECT(reservation->preparing == 0);
  }
  KJ_EXPECT(budget->memoryReserved.load() == baseline && budget->residents.load() == 0);
  auto memory = budget->memoryReserved.load();
  KJ_EXPECT(budget->change(0, budget->admissionMaximum, 0, 0, true));
  KJ_EXPECT(!budget->change(0, 1, 0, 0, true));
  KJ_EXPECT(budget->change(budget->admissionMaximum, 0, 0, 0));
  KJ_EXPECT(budget->memoryReserved.load() == memory);
  KJ_EXPECT(budget->change(0, budget->memoryMaximum, 0, 0, false, true));
  KJ_EXPECT(budget->withinMaximum());
  KJ_EXPECT(!budget->change(0, 1, 0, 0, false, true));
  KJ_EXPECT(!budget->withinMaximum() && budget->reclaimRequested.load());
  KJ_EXPECT(budget->change(budget->memoryMaximum + 1, 0, 0, 0, false, true));
  KJ_EXPECT(budget->memoryReserved.load() == baseline);
}

KJ_TEST("eviction excludes loading, referenced and open-context Workers") {
  auto slot = std::make_shared<Slot>();
  KJ_EXPECT(!canEvict(slot, nullptr));
  slot->complete.store(true);
  KJ_EXPECT(canEvict(slot, nullptr) && !canEvict(slot, slot.get()));
  {
    auto reference = slot;
    KJ_EXPECT(!canEvict(slot, nullptr));
  }
  slot->contexts.store(1);
  KJ_EXPECT(!canEvict(slot, nullptr));
  slot->contexts.store(0);
  KJ_EXPECT(canEvict(slot, nullptr));
}

KJ_TEST("tenant admission releases counts on errors and cancellation") {
  kj::EventLoop loop;
  kj::WaitScope waitScope(loop);
  auto budget = std::make_shared<TenantBudget>(1);
  {
    TenantPermit active(budget, "a");
    TenantPermit borrowed(budget, "a");
    KJ_EXPECT(budget->active["a"] == 2);
    {
      TenantPermit other(budget, "b");
      KJ_EXPECT(budget->active.size() == 2);
      KJ_EXPECT_THROW_RECOVERABLE_MESSAGE(
          "tenant execution concurrency limit reached in process", TenantPermit(budget, "a"));
      KJ_EXPECT_THROW_RECOVERABLE_MESSAGE(
          "tenant execution concurrency limit reached in process", TenantPermit(budget, "b"));
      KJ_EXPECT(budget->active["a"] == 2 && budget->active["b"] == 1);
    }
    KJ_EXPECT(budget->active.size() == 1);
    TenantPermit borrowedAgain(budget, "a");
    KJ_EXPECT(budget->active["a"] == 3);
  }
  KJ_EXPECT(budget->active.empty());
  auto pair = kj::newPromiseAndFulfiller<void>();
  auto canceled = pair.promise.attach(std::make_shared<TenantPermit>(budget, "a"));
  canceled = nullptr;
  KJ_EXPECT(budget->active.empty());
  auto disabled = std::make_shared<TenantBudget>(0);
  auto a = makeTenantPermit(disabled, "a");
  auto b = makeTenantPermit(disabled, "b");
  auto a2 = makeTenantPermit(disabled, "a");
  KJ_EXPECT(!a && !b && !a2 && disabled->active.empty());
  const auto refusal = capacityError(CapacityScope::TENANT);
  const auto detail = KJ_REQUIRE_NONNULL(refusal.getDetail(CAPACITY_DETAIL));
  KJ_EXPECT(detail.size() == 1 && detail[0] == 1);
}

// A console line past 4,096 bytes reaches the node cut, with its size, so that
// the node marks it truncated and counts it.
KJ_TEST("a console line past 4,096 bytes carries its size to the node") {
  auto longLine = consoleLogRow("log", kj::str(kj::repeat('x', 5000)));
  KJ_EXPECT(longLine.endsWith(",\"messageBytes\":5000}"), longLine.slice(longLine.size() - 40));
  KJ_EXPECT(longLine.size() == kj::str("{\"level\":\"log\",\"message\":\"\",\"messageBytes\":5000}").size() + 4096);
  auto shortLine = consoleLogRow("warn", "hello");
  KJ_EXPECT(shortLine == "{\"level\":\"warn\",\"message\":\"hello\"}", shortLine);
}

// The maintenance pass formats every resident into its lifecycle row outside
// the registry lock; holding them meanwhile must not make an idle Worker look
// in use. Otherwise a load past the resident limit is refused instead of
// evicting an idle Worker. In one saturation run, about four in ten loads
// were refused for this reason.
KJ_TEST("the maintenance pass's snapshot leaves an idle resident evictable") {
  std::map<std::string, std::shared_ptr<Slot>> registry;
  auto idle = std::make_shared<Slot>();
  idle->complete.store(true);
  registry.emplace("a", idle);
  std::vector<std::shared_ptr<Slot>> retired{std::make_shared<Slot>()};
  idle.reset();
  auto snapshot = residentSnapshot(registry, retired);
  KJ_EXPECT(snapshot.size() == 2);
  KJ_EXPECT(canEvict(registry.at("a"), nullptr), "a snapshot must not make an idle Worker look in use");
  registry.clear();
  KJ_EXPECT(snapshot[0].expired(), "an evicted resident leaves the snapshot");
}

KJ_TEST("the thirty-third subrequest waits for its own invocation") {
  auto io = kj::setupAsyncIo();
  SubrequestBudget budget;
  auto invocation = std::make_shared<InvocationSubrequestSlots>();
  std::vector<kj::Own<ExecutionTransportCredit>> held;
  for (unsigned i = 0; i < 32; ++i) {
    held.push_back(InvocationSubrequestSlots::acquire(invocation, budget).wait(io.waitScope));
  }
  auto waiting = InvocationSubrequestSlots::acquire(invocation, budget);
  KJ_EXPECT(!waiting.poll(io.waitScope));
  {
    auto canceled = InvocationSubrequestSlots::acquire(invocation, budget);
    KJ_EXPECT(!canceled.poll(io.waitScope));
    KJ_EXPECT(invocation->waiters.size() == 2);
  }
  KJ_EXPECT(invocation->waiters.size() == 1);
  auto neighbor = std::make_shared<InvocationSubrequestSlots>();
  auto independent = InvocationSubrequestSlots::acquire(neighbor, budget).wait(io.waitScope);
  KJ_EXPECT(neighbor->active == 1 && invocation->active == 32);

  held.pop_back();
  auto next = waiting.wait(io.waitScope);
  KJ_EXPECT(invocation->active == 32 && invocation->waiters.empty());
  held.clear();
  next = nullptr;
  KJ_EXPECT(invocation->active == 0 && neighbor->active == 1);
}

KJ_TEST("an ordinary binding dial belongs to the channel, each event to its own caller") {
  ThreadedServer server{1, "", "p0:1", -1, {}, {}, &initializeV8()};
  ThreadState state;
  std::shared_ptr<Slot> resident;
  state.ordinaryResident = &resident;
  auto& wait = state.io.waitScope;
  auto& timer = state.io.provider->getTimer();
  auto listener = state.io.provider->getNetwork().parseAddress("127.0.0.1", 0).wait(wait)->listen();
  const auto before = server.resources->memoryReserved.load();
  auto start = [&] {
    return openBinding(state, kj::str("127.0.0.1:", listener->getPort()),
        kj::str("test-event"), {}, &server).eagerlyEvaluate(nullptr);
  };
  auto accept = [&] {
    auto socket = listener->accept().wait(wait);
    kj::byte buffer[1024];
    KJ_REQUIRE(socket->tryRead(buffer, 1, sizeof(buffer)).wait(wait) > 0);
    return socket;
  };
  // Cancel a lone waiter while CONNECT is pending. It must not leave an
  // entry, consume a slot, or retain an fd for a request that no longer exists.
  {
    auto only = start();
    auto peer = accept();
    KJ_EXPECT(state.bindingChannels.size() == 1 && server.ordinaryDescriptorsReserved == 1);
    only = nullptr;
    KJ_EXPECT(state.bindingChannels.empty() && server.ordinaryDescriptorsReserved == 0);
    KJ_EXPECT(server.resources->memoryReserved.load() == before);
  }
  {
    auto first = start();
    auto second = start();
    auto peer = accept();
    KJ_REQUIRE(state.bindingChannels.size() == 1);
    KJ_EXPECT(state.bindingChannels.begin()->second->waiters == 2);
    first = nullptr;
    KJ_EXPECT(server.ordinaryDescriptorsReserved == 1);
    auto response = "HTTP/1.1 200 Connection Established\r\n\r\n"_kj;
    peer->write(response.asBytes()).wait(wait);
    auto call = timer.timeoutAfter(2 * kj::SECONDS, kj::mv(second)).wait(wait);
    auto other = timer.timeoutAfter(2 * kj::SECONDS, start()).wait(wait);
    KJ_EXPECT(call.get() != other.get() && server.ordinaryDescriptorsReserved == 1);
    // Idle expiry drops only the directory reference. Both live requests
    // still have a valid transport and its memory is still charged.
    timer.timeoutAfter(3 * kj::SECONDS, state.tasks.onEmpty()).wait(wait);
    KJ_EXPECT(state.bindingChannels.empty() && server.ordinaryDescriptorsReserved == 1);
    KJ_EXPECT(server.resources->memoryReserved.load() > before);
    call = nullptr;
    KJ_EXPECT(server.ordinaryDescriptorsReserved == 1);
    other = nullptr;
    KJ_EXPECT(server.ordinaryDescriptorsReserved == 0);
    KJ_EXPECT(server.resources->memoryReserved.load() == before);
  }
  {
    auto pending = start();
    auto peer = accept();
    auto rejected = "HTTP/1.1 503 Busy\r\nContent-Length: 0\r\n\r\n"_kj;
    peer->write(rejected.asBytes()).wait(wait);
    KJ_EXPECT_THROW_MESSAGE("node binding CONNECT failed", pending.wait(wait));
    KJ_EXPECT(state.bindingChannels.empty() && server.ordinaryDescriptorsReserved == 0);
    KJ_EXPECT(server.resources->memoryReserved.load() == before);
  }
}

KJ_TEST("a dispatched JS session returns the caller's own stream and releases its grant") {
  using Pusher = rpc::JsValue::ExternalPusher;
  using Source = Pusher::InputStream;
  struct Input final: Source::Server {};
  struct Caller final: Pusher::Server {
    explicit Caller(capnp::CapabilityServerSet<Source>& sources): sources(sources) {}
    capnp::CapabilityServerSet<Source>& sources;
    kj::Promise<void> pushByteStream(PushByteStreamContext context) override {
      context.getResults().setSource(sources.add(kj::heap<Input>()));
      return kj::READY_NOW;
    }
  };
  struct Method final: rpc::JsRpcTarget::Server {
    kj::Promise<void> call(CallContext context) override {
      auto pusher = context.getParams().getResultsStreamHandler().getExternalPusher();
      auto source = pusher.pushByteStreamRequest().sendForPipeline().getSource();
      context.getResults().initResult().initExternals(1)[0].initReadableStream().setStream(kj::mv(source));
      return kj::READY_NOW;
    }
  };
  struct Dispatch final: rpc::EventDispatcher::Server {
    kj::Promise<void> jsRpcSession(JsRpcSessionContext context) override {
      context.getResults().setTopLevel(kj::heap<Method>());
      return kj::READY_NOW;
    }
  };
  ThreadState state;
  auto& wait = state.io.waitScope;
  uint released = 0;
  capnp::CapabilityServerSet<Source> sources;
  Source::Client returned(nullptr);
  {
    auto work = kj::heap<ExecutionAttemptResources>(state);
    work->start = std::make_shared<ExecutionStart>();
    work->completion->settle = [&] { ++released; };
    auto service = capnp::membrane(rpc::EventDispatcher::Client(kj::heap<Dispatch>()),
        kj::refcounted<DispatchExports>(kj::mv(work)));
    auto session = service.jsRpcSessionRequest().send();
    auto req = session.getTopLevel().callRequest();
    req.getResultsStreamHandler().setExternalPusher(kj::heap<Caller>(sources));
    auto answer = req.send().wait(wait);
    returned = answer.getResult().getExternals()[0].getReadableStream().getStream();
    KJ_EXPECT(sources.getLocalServer(returned).wait(wait) != kj::none);
    KJ_EXPECT(released == 0);
  }
  // Keeping this local source alive cannot pin a remote execution.
  if (!state.tasks.isEmpty()) state.tasks.onEmpty().wait(wait);
  KJ_EXPECT(released == 1);
}

KJ_TEST("delivered GET and JS receipts confirm settlement only after the last real owner") {
  ThreadState state;
  auto& wait = state.io.waitScope;
  enum class Mode { IDLE, BACKGROUND, REVOKED, DELEGATED };
  for (auto mode: {Mode::IDLE, Mode::BACKGROUND, Mode::REVOKED, Mode::DELEGATED}) {
    KJ_CONTEXT(static_cast<int>(mode));
    uint settled = 0;
    auto registry = std::make_shared<ExecutionAttemptRegistry>();
    auto record = std::make_shared<ExecutionAttemptRecord>("delivered");
    registry->emplace(12, record);
    auto work = kj::heap<ExecutionAttemptResources>(state);
    work->registry = registry;
    work->sequence = 12;
    work->start = record->start;
    work->start->begin();
    work->backgroundLifetime = BackgroundLifetime::ACTOR;
    work->completion->settle = [&] { ++settled; };
    auto& tasks = work->completion->background;
    auto retained = kj::refcounted<DispatchExports>(kj::mv(work));
    auto revocation = kj::refcounted<ExecutionRevocation>(std::make_shared<ExecutionAbort>(), record->abort);
    auto nested = std::make_shared<int>(0);
    std::weak_ptr<void> budget = nested;
    auto finish = [&] { return retained->finishIfIdle(*revocation, budget); };
    KJ_EXPECT(!finish());
    nested.reset();
    auto another = retained->addRef();
    KJ_EXPECT(!finish());
    another = nullptr;
    record->start->holdAnsweredForTest = true;
    KJ_EXPECT(!finish());
    record->start->holdAnsweredForTest = false;
    KJ_EXPECT(settled == 0 && registry->contains(12));
    if (mode == Mode::IDLE) {
      tasks.add(kj::READY_NOW);
      KJ_EXPECT(retained->needsDrainTurn() && !finish());
      kj::yield().wait(wait);
      KJ_EXPECT(!retained->needsDrainTurn());
      KJ_EXPECT(finish() && settled == 1 && registry->empty());
      KJ_EXPECT(record->start->exports == nullptr && !finish());
    } else if (mode == Mode::BACKGROUND) {
      auto tail = kj::newPromiseAndFulfiller<void>();
      tasks.add(kj::mv(tail.promise));
      kj::yield().wait(wait);
      KJ_EXPECT(!finish() && settled == 0 && registry->contains(12));
      retained = nullptr;
      wait.poll();
      KJ_EXPECT(settled == 0 && registry->contains(12));
      tail.fulfiller->fulfill();
    } else if (mode == Mode::DELEGATED) {
      // A child can still own caller cancellation on the node even after
      // this event's local background queue and budget have emptied.
      record->start->delegated = true;
      KJ_EXPECT(!finish() && settled == 0 && registry->contains(12));
    } else {
      record->abort->cancel(KJ_EXCEPTION(DISCONNECTED, "delivery revoked"));
      KJ_EXPECT(!finish() && settled == 0 && registry->contains(12));
    }
    retained = nullptr;
    wait.poll();
    KJ_EXPECT(settled == 1 && registry->empty());
  }
}

KJ_TEST("delivered JS primitive hint preserves the workerd CallResults layout") {
  // A new upstream field must be reconciled with the private transport
  // view, even if both structures still occupy the same number of words.
  auto wire = capnp::Schema::from<rpc::JsRpcTarget::CallResults>().getFields();
  auto view = capnp::Schema::from<api::JsRpcPipelineInfo>().getFields();
  KJ_REQUIRE(wire.size() == 4 && view.size() == 5);
  for (uint i = 0; i < wire.size(); ++i) {
    auto original = wire[i].getProto();
    auto mirror = view[i].getProto();
    KJ_EXPECT(original.getName() == mirror.getName());
    KJ_EXPECT(original.getSlot().getOffset() == mirror.getSlot().getOffset());
  }
  capnp::MallocMessageBuilder message;
  auto result = message.initRoot<rpc::JsRpcTarget::CallResults>();
  result.initResult().initV8Serialized(1)[0] = 42;
  auto hint = capnp::AnyStruct::Builder(kj::mv(result)).as<api::JsRpcPipelineInfo>();
  KJ_EXPECT(!hint.getPrimitivePipeline());
  hint.setPrimitivePipeline(true);
  auto original = message.getRoot<rpc::JsRpcTarget::CallResults>();
  KJ_EXPECT(!original.getHasDisposer() && original.getResult().getV8Serialized()[0] == 42);
  original.setHasDisposer(true);
  KJ_EXPECT(hint.getPrimitivePipeline() && hint.getHasDisposer());
}

KJ_TEST("delivered JS values preserve the real pipeline or resume the original method once") {
  using Target = rpc::JsRpcTarget;
  using Pusher = rpc::JsValue::ExternalPusher;
  enum class Mode { VALUE, PRIMITIVE, LARGE, DISPOSER, EXTERNAL, PUSH, FAILED, OVERLOADED };
  struct Counts {
    uint calls = 0, followups = 0, pushes = 0, settled = 0;
    size_t charged = 0;
  };
  struct Caller final: Pusher::Server {
    explicit Caller(Counts& counts): counts(counts) {}
    kj::Promise<void> pushAbortSignal(PushAbortSignalContext) override {
      ++counts.pushes;
      return kj::READY_NOW;
    }
    Counts& counts;
  };
  struct Followup final: Target::Server {
    explicit Followup(Counts& counts): counts(counts) {}
    kj::Promise<void> call(CallContext context) override {
      KJ_REQUIRE(context.getParams().getMethodName() == "follow");
      ++counts.followups;
      return kj::READY_NOW;
    }
    Counts& counts;
  };
  struct Method final: Target::Server {
    Method(Mode mode, Counts& counts): mode(mode), counts(counts) {}
    kj::Promise<void> call(CallContext context) override {
      KJ_REQUIRE(context.getParams().getMethodName() == "read");
      ++counts.calls;
      if (mode == Mode::FAILED) KJ_FAIL_REQUIRE("delivered JS fixture failure");
      if (mode == Mode::PUSH) {
        // The real pusher is available only after the receipt and resume.
        auto caller = context.getParams().getResultsStreamHandler().getExternalPusher();
        co_await caller.pushAbortSignalRequest().send();
      }
      auto answer = context.getResults();
      answer.setCallPipeline(kj::heap<Followup>(counts));
      answer.setHasDisposer(mode == Mode::DISPOSER);
      auto value = answer.initResult();
      value.initV8Serialized(mode == Mode::LARGE ? 4096 : 1)[0] = 42;
      if (mode == Mode::EXTERNAL || mode == Mode::PUSH) value.initExternals(1);
      // A hint alone cannot override any of the normal inline checks.
      capnp::AnyStruct::Builder(kj::mv(answer)).as<api::JsRpcPipelineInfo>().setPrimitivePipeline(
          mode != Mode::VALUE);
    }
    Mode mode;
    Counts& counts;
  };
  ThreadState state;
  auto& timer = state.io.provider->getTimer();
  auto& wait = state.io.waitScope;
  for (auto mode: {Mode::VALUE, Mode::PRIMITIVE, Mode::LARGE, Mode::DISPOSER, Mode::EXTERNAL,
           Mode::PUSH, Mode::FAILED, Mode::OVERLOADED}) {
    KJ_CONTEXT(static_cast<int>(mode));
    Counts counts;
    auto bulk = std::make_shared<coworkerd::native::BulkTransport>(kj::none,
        [&](size_t bytes, bool outgoing) -> kj::Own<void> {
      KJ_REQUIRE(outgoing);
      if (mode == Mode::OVERLOADED) kj::throwFatalException(KJ_EXCEPTION(OVERLOADED, "fixture"));
      counts.charged += bytes;
      return kj::heap<size_t>(bytes).attach(kj::defer([&, bytes] { counts.charged -= bytes; }));
    });
    auto abort = std::make_shared<ExecutionAbort>();
    auto revocation = kj::refcounted<ExecutionRevocation>(std::make_shared<ExecutionAbort>(), abort);
    auto deferred = kj::newPromiseAndFulfiller<Pusher::Client>();
    Target::Client target(kj::heap<Method>(mode, counts));
    auto request = target.callRequest();
    request.setMethodName("read");
    request.getResultsStreamHandler().setExternalPusher(Pusher::Client(kj::mv(deferred.promise)));
    auto delivered = kj::heap<DeliveredMethod>(request.send(), kj::mv(deferred.fulfiller));
    kj::Own<void> credit;
    auto cutoff = threaded::deadlineAfter(mode == Mode::PUSH ? 1 * kj::MILLISECONDS : 2 * kj::SECONDS);
    auto captured = delivered->tryInline(timer, cutoff, *revocation, bulk, credit).wait(wait);
    KJ_REQUIRE(captured == (mode == Mode::VALUE || mode == Mode::PRIMITIVE));
    if (captured) {
      capnp::MallocMessageBuilder actionMessage, receipt;
      auto action = actionMessage.initRoot<threaded::rpc::NativeObjectAction>();
      action.initMethod().setMethodName("read");
      auto prepared = receipt.initRoot<threaded::rpc::NativeExecutionOpenResult>().initPrepared();
      const std::string id(64, 'a');
      KJ_EXPECT(!delivered->writePrimitive(prepared, action.asReader(), id));
      action.setPrimitiveOwner("another");
      KJ_EXPECT(!delivered->writePrimitive(prepared, action.asReader(), id));
      KJ_EXPECT(!prepared.hasMethodValue());
      action.setPrimitiveOwner(id.c_str());
      KJ_REQUIRE(delivered->writePrimitive(prepared, action.asReader(), id) == (mode == Mode::PRIMITIVE));
      auto work = kj::heap<ExecutionAttemptResources>(state);
      work->start = std::make_shared<ExecutionStart>();
      work->completion->settle = [&] { ++counts.settled; };
      if (mode == Mode::PRIMITIVE) {
        KJ_REQUIRE(prepared.hasMethodValue() && !prepared.hasMethod() && !prepared.hasSession());
        auto answer = prepared.asReader().getMethodValue();
        KJ_EXPECT(answer.totalSize().capCount == 0 && !answer.hasCallPipeline() &&
            answer.getResult().getV8Serialized()[0] == 42);
        KJ_EXPECT(capnp::AnyStruct::Reader(kj::mv(answer)).as<api::JsRpcPipelineInfo>().getPrimitivePipeline());
        KJ_EXPECT(counts.charged > 0);
        auto pending = kj::newPromiseAndFulfiller<void>();
        work->backgroundLifetime = BackgroundLifetime::ACTOR;
        work->completion->background.add(kj::mv(pending.promise));
        auto retained = kj::refcounted<DispatchExports>(kj::mv(work));
        delivered = nullptr;
        credit = nullptr;
        retained = nullptr;
        wait.poll();
        KJ_EXPECT(counts.charged == 0 && counts.settled == 0);
        pending.fulfiller->fulfill();
      } else {
        KJ_EXPECT(!prepared.hasMethodValue());
        auto policy = kj::refcounted<DispatchExports>(kj::mv(work))->jsPolicy(kj::mv(credit));
        auto result = delivered->result();
        KJ_EXPECT(result.getResult().getV8Serialized()[0] == 42);
        auto pipeline = capnp::membrane(
            capnp::membrane(result.getCallPipeline(), kj::mv(policy)), revocation->addRef());
        delivered = nullptr;
        KJ_EXPECT(counts.charged > 0 && counts.settled == 0 && bulk->writeCredits().senders == 0);
        auto follow = pipeline.callRequest();
        follow.setMethodName("follow");
        follow.send().wait(wait);
        abort->cancel(KJ_EXCEPTION(DISCONNECTED, "fixture revoked"));
        wait.poll();
        KJ_EXPECT_THROW_MESSAGE("fixture revoked", pipeline.callRequest().send().wait(wait));
      }
    } else {
      KJ_EXPECT(credit.get() == nullptr);
      Target::Client resume(kj::mv(delivered));
      auto claim = resume.callRequest();
      claim.getResultsStreamHandler().setExternalPusher(kj::heap<Caller>(counts));
      auto pending = timer.timeoutAfter(2 * kj::SECONDS, claim.send().dropPipeline());
      if (mode == Mode::FAILED) {
        KJ_EXPECT_THROW_MESSAGE("delivered JS fixture failure", pending.wait(wait));
      } else {
        auto reply = pending.wait(wait);
        KJ_EXPECT(reply.getHasDisposer() == (mode == Mode::DISPOSER));
        KJ_EXPECT(reply.getResult().getV8Serialized().size() == (mode == Mode::LARGE ? 4096u : 1u));
        auto follow = reply.getCallPipeline().callRequest();
        follow.setMethodName("follow");
        follow.send().wait(wait);
      }
    }
    wait.poll();
    KJ_EXPECT(counts.calls == 1 &&
        counts.followups == (mode == Mode::FAILED || mode == Mode::PRIMITIVE ? 0u : 1u));
    KJ_EXPECT(counts.pushes == (mode == Mode::PUSH ? 1u : 0u));
    KJ_EXPECT(counts.charged == 0 && counts.settled == (captured ? 1u : 0u));
  }
}

KJ_TEST("child subrequest memory and descriptors admit recursive calls and return credit") {
  ThreadedServer server{1, "", "p0:1", -1, {}, {}, &initializeV8()};
  ThreadState state;
  auto& waitScope = state.io.waitScope;
  auto& budget = server.subrequestBudget;
  const auto baseline = server.resources->memoryReserved.load();
  constexpr uint64_t bytes = 16 * 1024;

  {
    // Bindings can coexist with a nested egress request when resources fit.
    // Neither the former per-invocation count nor a tenant share gates them.
    std::vector<std::unique_ptr<SubrequestPermit>> bindings;
    for (uint i = 0; i < 33; ++i) {
      bindings.push_back(std::make_unique<SubrequestPermit>(server, bytes));
    }
    SubrequestPermit nestedEgress(server, bytes);
    KJ_EXPECT(budget.active.load() == 34 && budget.rejected.load() == 0);
    KJ_EXPECT(server.resources->memoryReserved.load() == baseline + 34 * bytes);
    KJ_EXPECT(server.ordinaryDescriptorsReserved == 0);
  }
  KJ_EXPECT(budget.active.load() == 0);
  KJ_EXPECT(server.resources->memoryReserved.load() == baseline);

  {
    KJ_REQUIRE(server.resources->admissionMaximum > baseline + bytes);
    const auto remaining = server.resources->admissionMaximum - baseline;
    SubrequestPermit held(server, remaining - bytes);
    auto canceled = kj::Promise<void>(kj::NEVER_DONE)
        .attach(std::make_unique<SubrequestPermit>(server, bytes));
    KJ_EXPECT(!canceled.poll(waitScope));
    KJ_EXPECT(budget.active.load() == 2);
    KJ_EXPECT(server.resources->memoryReserved.load() == server.resources->admissionMaximum);
    KJ_EXPECT_THROW_RECOVERABLE_MESSAGE("child subrequest memory", SubrequestPermit(server, 1));
    KJ_EXPECT(budget.active.load() == 2 && budget.rejected.load() == 1);
    KJ_EXPECT(server.resources->memoryReserved.load() == server.resources->admissionMaximum);

    canceled = nullptr;
    KJ_EXPECT(budget.active.load() == 1);
    KJ_EXPECT(server.resources->memoryReserved.load() == server.resources->admissionMaximum - bytes);
    SubrequestPermit replacement(server, bytes);
    KJ_EXPECT(budget.active.load() == 2 && budget.rejected.load() == 1);
    KJ_EXPECT(server.resources->memoryReserved.load() == server.resources->admissionMaximum);
  }
  KJ_EXPECT(budget.active.load() == 0);
  KJ_EXPECT(server.resources->memoryReserved.load() == baseline);

  {
    auto& network = state.io.provider->getNetwork();
    auto listener = network.parseAddress("127.0.0.1", 0).wait(waitScope)->listen();
    SubrequestAddress address(server,
        network.parseAddress("127.0.0.1", listener->getPort()).wait(waitScope));
    server.ordinaryDescriptorBudget = 1;
    auto stream = address.connect().wait(waitScope);
    auto peer = listener->accept().wait(waitScope);
    KJ_EXPECT(server.ordinaryDescriptorsReserved == 1);
    KJ_EXPECT_THROW_RECOVERABLE_MESSAGE(
        "child subrequest descriptors", address.connect().wait(waitScope));
    KJ_EXPECT(server.ordinaryDescriptorsReserved == 1 && budget.rejected.load() == 2);
    stream = nullptr;
    KJ_EXPECT(server.ordinaryDescriptorsReserved == 0);
    auto replacement = address.connect().wait(waitScope);
    auto replacementPeer = listener->accept().wait(waitScope);
    KJ_EXPECT(server.ordinaryDescriptorsReserved == 1);
  }
  KJ_EXPECT(server.ordinaryDescriptorsReserved == 0);
  KJ_EXPECT(budget.active.load() == 0 && budget.rejected.load() == 2);
  KJ_EXPECT(server.resources->memoryReserved.load() == baseline);
}

KJ_TEST("log quotas and a failed flush reset pending and in-flight buffers") {
  threaded::InvocationLogBudget bytes, lines;
  KJ_EXPECT(bytes.accept(threaded::InvocationLogBudget::MAX_BYTES));
  KJ_EXPECT(!bytes.accept(1) && !bytes.accept(UINT64_MAX));
  for (unsigned i = 0; i < 1023; ++i) KJ_ASSERT(lines.accept(0));
  KJ_EXPECT(!lines.accept(0));
  InvocationLogBuffer buffer;
  buffer.lines.add(kj::str("pending"));
  buffer.queuedLogBytes = 7;
  buffer.inFlightLogBytes = 11;
  buffer.inFlightLogLines = 1;
  buffer.queuedLogCharge = 300;
  buffer.inFlightLogCharge = 400;
  buffer.flushing = true;
  buffer.resetAfterFlushFailure();
  KJ_EXPECT(buffer.lines.size() == 0 && buffer.queuedLogBytes == 0 &&
      buffer.inFlightLogBytes == 0 && buffer.inFlightLogLines == 0 &&
      buffer.queuedLogCharge == 0 && buffer.inFlightLogCharge == 0 && !buffer.flushing);
  buffer.lines.add(kj::str("recovered"));
  KJ_EXPECT(buffer.lines.size() == 1);
}

KJ_TEST("OOM attribution borrows only the active JavaScript turn") {
  initializeV8();
  auto limitsOwner = kj::refcounted<IsolateLimits>(100, 32, kj::str("\"workerId\":\"a/oom-report\","), nullptr, newGroup());
  auto& limits = *limitsOwner;
  auto* isolate = v8::Isolate::New(limits.group, limits.getCreateParams());
  KJ_DEFER(isolate->Dispose());
  customizeEntered(limits, isolate);
  v8::Locker locker(isolate);
  v8::Isolate::Scope entered(isolate);
  v8::HandleScope handles(isolate);
  auto identity = kj::str("\"workerId\":\"a/oom-report\",\"invocationId\":\"i1\",");
  char row[PIPE_BUF];
  auto prefix = kj::str("{\"event\":\"memory-culprit\",\"pid\":", getpid(), ",", identity,
      "\"memoryLimitMiB\":32");
  for (int turn = 0; turn < 2; ++turn) {
    std::atomic<LimitCause> cause{LimitCause::NONE};
    CpuExecution execution(
        isolate, cause, limits.memoryState, limits.memory, 0, 100, 32, identity);
    KJ_REQUIRE(currentOomReport == &execution.oom);
    KJ_EXPECT(currentOomReport->identity.begin() == identity.begin());
    {
      OomReportScope nested(identity, 32);
      auto n = currentOomReport->format(row, false);
      KJ_EXPECT(kj::heapString(row, n) == kj::str(prefix, "}\n"));
      std::atomic<uint64_t> heap{199};
      OomReportScope measured(identity, 32, &heap);
      n = currentOomReport->format(row, true);
      KJ_EXPECT(kj::heapString(row, n) == kj::str(prefix,
          ",\"oomIsolateHeapReported\":true,\"oomIsolateHeapBytes\":199,\"oomIsolateLocal\":true}\n"));
      auto event = kj::str("\"invocationId\":\"other\",");
      measured.identity = event;
      n = currentOomReport->format(row, false);
      KJ_EXPECT(kj::heapString(row, n) == kj::str("{\"event\":\"memory-culprit\",\"pid\":", getpid(),
          ",", event, "\"memoryLimitMiB\":32,\"oomIsolateHeapReported\":true,"
          "\"oomIsolateHeapBytes\":199,\"oomIsolateLocal\":false}\n"));
      auto oversize = kj::heapString(PIPE_BUF);
      memset(oversize.begin(), 'x', oversize.size());
      measured.identity = oversize;
      KJ_EXPECT(measured.format(row, false) == 0);
      measured.identity = identity;
    }
    KJ_EXPECT(currentOomReport == &execution.oom);
    KJ_EXPECT(execution.entry.identity.begin() == identity.begin());
    execution.finish();
  }
  KJ_EXPECT(currentOomReport == nullptr);
}

KJ_TEST("CPU remaining budget, previous CPU, nested attribution and late termination") {
  initializeV8();
  auto limitsOwner = kj::refcounted<IsolateLimits>(100, 32, kj::str("\"workerId\":\"a/cpu\","), nullptr, newGroup());
  auto& limits = *limitsOwner;
  auto* isolate = v8::Isolate::New(limits.group, limits.getCreateParams());
  KJ_DEFER(isolate->Dispose());
  customizeEntered(limits, isolate);
  v8::Locker locker(isolate);
  v8::Isolate::Scope entered(isolate);
  v8::HandleScope handles(isolate);
  auto context = v8::Context::New(isolate);
  v8::Context::Scope inContext(context);
  auto healthySource = v8::String::NewFromUtf8Literal(isolate, "6 * 7");
  auto healthyScript = v8::Script::Compile(context, healthySource).ToLocalChecked();
  std::atomic<LimitCause> cause{LimitCause::NONE}, previous{LimitCause::NONE};
  limits.memory->pressure();
  KJ_EXPECT(limits.memory->pendingPressure.load() && !isolate->IsExecutionTerminating());
  {
    CpuExecution deferred(
        isolate, cause, limits.memoryState, limits.memory, 0, 100, 32, limits.identity);
    KJ_EXPECT(cause.load() == LimitCause::PROCESS_MEMORY && !limits.memory->pendingPressure.load());
    deferred.finish();
  }
  KJ_EXPECT(limits.memory->currentCause == nullptr && !isolate->IsExecutionTerminating());
  cause.store(LimitCause::NONE);
  limits.memory->currentCause = &previous;
  CpuExecution execution(
      isolate, cause, limits.memoryState, limits.memory, 90000000, 100, 32, limits.identity);
  KJ_EXPECT(execution.entry.allowance == 10000000 && execution.entry.previousCpu == 90000000);
  KJ_EXPECT(limits.memory->currentCause == &cause);
  cause.store(LimitCause::CPU);
  isolate->TerminateExecution();
  v8::TryCatch caught(isolate);
  // Consume the termination in a real JS entry. IsExecutionTerminating() alone
  // cannot distinguish an unprocessed interrupt from a successfully canceled one.
  auto stopped = healthyScript->Run(context);
  KJ_EXPECT(stopped.IsEmpty() && caught.HasTerminated());
  execution.finish();
  KJ_EXPECT(!isolate->IsExecutionTerminating() && limits.memory->currentCause == &previous);
  caught.Reset();
  auto healed = healthyScript->Run(context);
  KJ_EXPECT(!healed.IsEmpty());
  if (!healed.IsEmpty()) KJ_EXPECT(healed.ToLocalChecked()->Int32Value(context).FromJust() == 42);
  // Cleanup also makes a deliberately broken cancellation safe for later tests.
  isolate->CancelTerminateExecution();
  caught.Reset();
  execution.finish();
  KJ_EXPECT(limits.memory->currentCause == &previous);
  {
    // Isolate the CPU scope's cancellation from heap-statistic API calls.
    std::atomic<LimitCause> cpuCause{LimitCause::NONE};
    CpuExecution cpuOnly(
        isolate, cpuCause, limits.memoryState, nullptr, 0, 100, 32, limits.identity);
    cpuCause.store(LimitCause::CPU);
    isolate->TerminateExecution();
    auto terminated = healthyScript->Run(context);
    KJ_EXPECT(terminated.IsEmpty() && caught.HasTerminated());
    cpuOnly.finish();
    caught.Reset();
    auto nextTurn = healthyScript->Run(context);
    KJ_EXPECT(!nextTurn.IsEmpty());
    if (!nextTurn.IsEmpty())
      KJ_EXPECT(nextTurn.ToLocalChecked()->Int32Value(context).FromJust() == 42);
    isolate->CancelTerminateExecution();
    caught.Reset();
  }
}

// An isolate of another Worker, in a group of its own, which runs a script before and after a call
// of the Worker under test ends at a limit.
struct NeighborIsolate {
  kj::Own<IsolateLimits> limitsOwner =
      kj::refcounted<IsolateLimits>(1000, 32, kj::str("\"workerId\":\"a/neighbor\","), nullptr, newGroup());
  IsolateLimits& limits = *limitsOwner;
  v8::Isolate* isolate = v8::Isolate::New(limits.group, limits.getCreateParams());
  NeighborIsolate() {
    customizeEntered(limits, isolate);
  }
  ~NeighborIsolate() noexcept(false) {
    isolate->Dispose();
  }
  KJ_DISALLOW_COPY_AND_MOVE(NeighborIsolate);
  void check() {
    v8::Locker lock(isolate);
    v8::Isolate::Scope scope(isolate);
    v8::HandleScope handles(isolate);
    auto context = v8::Context::New(isolate);
    v8::Context::Scope entered(context);
    auto source = v8::String::NewFromUtf8Literal(isolate, "6 * 7");
    auto script = v8::Script::Compile(context, source).ToLocalChecked();
    KJ_EXPECT(script->Run(context).ToLocalChecked()->Int32Value(context).FromJust() == 42);
  }
};

// Sets `marks`, an Int32Array of four zeros, on the global object, and returns its store, which the
// test reads without running JavaScript: a call that ended by termination leaves the termination
// pending until the call's cleanup.
std::shared_ptr<v8::BackingStore> installMarks(
    v8::Isolate* isolate, v8::Local<v8::Context> context) {
  auto buffer = v8::ArrayBuffer::New(isolate, 4 * sizeof(int32_t));
  KJ_ASSERT(context->Global()
                ->Set(context, v8::String::NewFromUtf8Literal(isolate, "marks"),
                    v8::Int32Array::New(buffer, 0, 4))
                .FromJust());
  return buffer->GetBackingStore();
}

void expectNoMarks(const std::shared_ptr<v8::BackingStore>& marks) {
  const auto* marked = static_cast<const int32_t*>(marks->Data());
  for (int i = 0; i < 4; ++i) KJ_EXPECT(marked[i] == 0, i, marked[i]);
}

v8::Local<v8::Script> compileForCall(v8::Local<v8::Context> context, kj::StringPtr code) {
  auto* isolate = v8::Isolate::GetCurrent();
  auto source =
      v8::String::NewFromUtf8(isolate, code.begin(), v8::NewStringType::kNormal, code.size())
          .ToLocalChecked();
  return v8::Script::Compile(context, source).ToLocalChecked();
}

// Runs `code` as one call of a Worker under a 32 MiB limit, after `setup` outside the call, with a
// neighbouring isolate. The call ends with MEMORY. Read in this order, before the call's cleanup
// cancels the termination: the cause, then an empty result, a termination (not an exception the
// Worker could catch), no mark set (see installMarks()), the first word of `memory` (a
// WebAssembly.Memory that `setup` may define) as `setup` left it, and no refused bytes in the
// count; with `countUnchanged`, the count is not above what it was before the call.
// `decidedForTest()` says whether a cause is recorded. With `decidedAtFinish`, the call completes
// and the cause is recorded only when the call's cleanup reads the heap.
void allocationComponent(kj::StringPtr code,
    kj::StringPtr setup = ""_kj,
    bool countUnchanged = false,
    bool decidedAtFinish = false) {
  initializeV8();
  NeighborIsolate neighbor;
  neighbor.check();
  auto budget = std::make_shared<ResourceBudget>(1ull << 30, 4, 1);
  auto reservation = std::make_shared<ResourceReservation>(budget, 32);
  KJ_ASSERT(reservation->registerPreparation());
  auto limitsOwner = kj::refcounted<IsolateLimits>(1000, 32, kj::str("\"workerId\":\"a/heap\","), reservation, newGroup());
  auto& limits = *limitsOwner;
  auto params = limits.getCreateParams();
  KJ_EXPECT(params.constraints.max_old_generation_size_in_bytes() > (1ull << 30));
  auto* isolate = v8::Isolate::New(limits.group, params);
  KJ_DEFER(isolate->Dispose());
  customizeEntered(limits, isolate);
  v8::Locker locker(isolate);
  v8::Isolate::Scope entered(isolate);
  v8::HandleScope handles(isolate);
  auto context = v8::Context::New(isolate);
  v8::Context::Scope inContext(context);
  auto marks = installMarks(isolate, context);
  auto decided = v8::Function::New(context,
      [](const v8::FunctionCallbackInfo<v8::Value>& info) {
    auto& state = *static_cast<std::atomic<LimitCause>*>(
        info.DataV2().As<v8::Value>().As<v8::External>()->Value(
            v8::kExternalPointerTypeTagDefault));
    info.GetReturnValue().Set(state.load() != LimitCause::NONE);
  }, v8::External::New(isolate, limits.memoryState.get(), v8::kExternalPointerTypeTagDefault))
                     .ToLocalChecked();
  KJ_ASSERT(context->Global()
                ->Set(context, v8::String::NewFromUtf8Literal(isolate, "decidedForTest"), decided)
                .FromJust());
  std::shared_ptr<v8::BackingStore> wasmMemory;
  if (setup.size() > 0) {
    v8::TryCatch caught(isolate);
    KJ_ASSERT(!compileForCall(context, setup)->Run(context).IsEmpty());
    auto memory = compileForCall(
        context, "globalThis.memory instanceof WebAssembly.Memory ? memory.buffer : undefined")
                      ->Run(context)
                      .ToLocalChecked();
    if (memory->IsArrayBuffer()) wasmMemory = memory.As<v8::ArrayBuffer>()->GetBackingStore();
  }
  KJ_ASSERT(limits.memoryState->load() == LimitCause::NONE);
  const auto before = limits.memory->external.load();
  std::atomic<LimitCause> cause{LimitCause::NONE};
  CpuExecution execution(
      isolate, cause, limits.memoryState, limits.memory, 0, 1000, 32, limits.identity);
  v8::TryCatch caught(isolate);
  auto script = compileForCall(context, code);
  auto result = script->Run(context);
  if (decidedAtFinish) {
    KJ_EXPECT(limits.memoryState->load() == LimitCause::NONE);
    KJ_EXPECT(!result.IsEmpty());
  } else {
    KJ_EXPECT(
        limits.memoryState->load() == LimitCause::MEMORY, unsigned(limits.memoryState->load()));
    KJ_EXPECT(result.IsEmpty());
    KJ_EXPECT(caught.HasTerminated(), caught.HasCaught());
    expectNoMarks(marks);
  }
  if (wasmMemory != nullptr) {
    const auto word = *static_cast<const int32_t*>(wasmMemory->Data());
    KJ_EXPECT(word == 0x55, word);
  }
  KJ_EXPECT(limits.memory->external.load() <= (32ull << 20), limits.memory->external.load());
  if (countUnchanged) {
    KJ_EXPECT(limits.memory->external.load() <= before, limits.memory->external.load(), before);
  }
  caught.Reset();
  execution.finish();
  KJ_EXPECT(limits.memoryState->load() == LimitCause::MEMORY);
  KJ_EXPECT(!isolate->IsExecutionTerminating());
  auto metrics = reservation->observe().json();
  KJ_EXPECT(reservation->heapPhysical > 0);
  KJ_EXPECT(threaded::rawField(metrics, "heapPhysicalBytes") ==
      std::to_string(reservation->heapPhysical));
  neighbor.check();
}

KJ_TEST("a Worker's ArrayBuffers lie in its own isolate group's sandbox") {
  // MemoryBudget allocates in the group it was given: with a V8 sandbox per group, V8 ends the
  // process on the first backing store outside the isolate's own sandbox.
  initializeV8();
  auto budget = std::make_shared<ResourceBudget>(1ull << 30, 4, 1);
  auto reservation = std::make_shared<ResourceReservation>(budget, 32);
  KJ_ASSERT(reservation->registerPreparation());
  auto other = newGroup();
  auto limitsOwner = kj::refcounted<IsolateLimits>(1000, 32, kj::str("\"workerId\":\"a/buffers\","), reservation, newGroup());
  auto& limits = *limitsOwner;
  auto* isolate = v8::Isolate::New(limits.group, limits.getCreateParams());
  KJ_DEFER(isolate->Dispose());
  customizeEntered(limits, isolate);
  v8::Locker locker(isolate);
  v8::Isolate::Scope entered(isolate);
  auto store = v8::ArrayBuffer::NewBackingStore(isolate, 1 << 20);
  KJ_EXPECT(limits.group.SandboxContains(store->Data()));
  KJ_EXPECT(!other.SandboxContains(store->Data()) || !v8::IsolateGroup::CanCreateNewGroups());
  // V8 refuses a buffer above the group's pool before reserving anything; the Worker's own limit
  // (32 MiB here) is not V8's maximum.
  if (v8::IsolateGroup::CanCreateNewGroups()) {
    KJ_EXPECT(limits.memory->MaxAllocationSize() == server::SANDBOX_POOL_BYTES);
  } else {
    KJ_EXPECT(limits.memory->MaxAllocationSize() > (32ull << 20));
  }
}

KJ_TEST("one ArrayBuffer above the memory limit ends the execution as MEMORY_LIMIT_EXCEEDED") {
  // With or without the V8 sandbox: the buffer reaches the budget, which refuses it and records
  // MEMORY, and the call ends by termination: no catch or finally block runs, and nothing after the
  // allocation.
  allocationComponent(
      "try { globalThis.retained = new ArrayBuffer(64 * 1024 * 1024); marks[1] = 1; }"
      " catch (e) { marks[0] = 1; } finally { marks[3] = 1; } marks[2] = 1;",
      ""_kj, true);
}

// Exercise real V8 retry/exception behavior, including JS catch and continuation.
void collectibleBufferComponent(kj::StringPtr code, bool requireRefusal = false) {
  initializeV8();
  auto limitsOwner = kj::refcounted<IsolateLimits>(10000, 32, kj::str("\"workerId\":\"a/buffer-retry\","), nullptr, newGroup());
  auto& limits = *limitsOwner;
  auto* isolate = v8::Isolate::New(limits.group, limits.getCreateParams());
  KJ_DEFER(isolate->Dispose());
  customizeEntered(limits, isolate);
  v8::Locker locker(isolate);
  v8::Isolate::Scope entered(isolate);
  v8::HandleScope handles(isolate);
  auto context = v8::Context::New(isolate);
  v8::Context::Scope inContext(context);
  auto gcName = v8::String::NewFromUtf8Literal(isolate, "collectForTest");
  auto gc = v8::Function::New(context, [](const v8::FunctionCallbackInfo<v8::Value>& args) {
    args.GetIsolate()->LowMemoryNotification();
  }).ToLocalChecked();
  KJ_ASSERT(context->Global()->Set(context, gcName, gc).FromJust());
  auto source =
      v8::String::NewFromUtf8(isolate, code.begin(), v8::NewStringType::kNormal, code.size())
          .ToLocalChecked();
  auto script = v8::Script::Compile(context, source).ToLocalChecked();
  std::atomic<LimitCause> cause{LimitCause::NONE};
  CpuExecution execution(
      isolate, cause, limits.memoryState, limits.memory, 0, 10000, 32, limits.identity);
  v8::TryCatch caught(isolate);
  auto result = script->Run(context);
  KJ_EXPECT(!result.IsEmpty());
  KJ_EXPECT(!caught.HasTerminated());
  caught.Reset();
  execution.finish();
  KJ_EXPECT(limits.memoryState->load() == LimitCause::NONE);
  // Execution is over and termination has been canceled before querying JS.
  auto query = v8::String::NewFromUtf8Literal(
      isolate, "globalThis.caught === true ? -1 : globalThis.completed");
  auto completed = v8::Script::Compile(context, query)
                       .ToLocalChecked()
                       ->Run(context)
                       .ToLocalChecked()
                       ->Int32Value(context)
                       .FromJust();
  KJ_EXPECT(completed >= 0);     // A RangeError must not escape through JS catch.
  KJ_EXPECT(completed == 8192);  // 512 MiB allocated and dropped at a 32 MiB limit.
  if (requireRefusal) KJ_EXPECT(limits.memory->allocationRefusals > 0);
}

KJ_TEST("collectible ArrayBuffer chunks survive repeated allocation retries") {
  collectibleBufferComponent(
      "globalThis.completed=0; try { for(let i=0;i<8192;i++) {"
      "new Uint8Array(65536).fill(97); completed++; } } catch(e) { globalThis.caught=true; }",
      true);
}

// Retained chunks reach the limit: the call ends with MEMORY by termination, with no catch block
// and nothing after the loop run.
KJ_TEST("retained ArrayBuffer chunks still report the tenant memory limit") {
  allocationComponent(
      "globalThis.retained=[]; try { for(let i=0;i<1024;i++) "
      "retained.push(new Uint8Array(65536).fill(97)); marks[1]=1; } catch(e) { marks[0]=1; }"
      " marks[2]=1;");
}

KJ_TEST("buffer allocation retry preserves process memory pressure") {
  initializeV8();
  auto state = std::make_shared<std::atomic<LimitCause>>(LimitCause::NONE);
  MemoryBudget budget(128, state, nullptr, newGroup());
  std::atomic<LimitCause> current{LimitCause::PROCESS_MEMORY};
  budget.currentCause = &current;
  KJ_EXPECT(!budget.reserve(65536));
  KJ_EXPECT(!budget.reserve(256ull << 20));
  KJ_EXPECT(state->load() == LimitCause::NONE && current.load() == LimitCause::PROCESS_MEMORY);
  KJ_EXPECT(budget.external.load() == 0);
}

KJ_TEST("V8 last-resort collection preserves an ArrayBuffer process refusal") {
  initializeV8();
  auto resources =
      std::make_shared<ResourceBudget>(1ull << 30, 4, 1, ResourceBudget::ReclaimMode::NONE);
  // A raise after the first of its call lends at most what the process has left, which is less
  // than one maximum object in this process; the first lends one maximum object.
  KJ_ASSERT(resources->memoryMaximum < MAX_SINGLE_HEAP_OBJECT);
  auto reservation = std::make_shared<ResourceReservation>(resources, 128);
  ResourceReservation neighbor(resources, 128);
  KJ_ASSERT(reservation->registerPreparation());
  KJ_ASSERT(neighbor.registerPreparation());
  auto limitsOwner = kj::refcounted<IsolateLimits>(
      10000, 128, kj::str("\"workerId\":\"a/process-refusal\","), reservation, newGroup());
  auto& limits = *limitsOwner;
  auto* isolate = v8::Isolate::New(limits.group, limits.getCreateParams());
  KJ_DEFER(isolate->Dispose());
  customizeEntered(limits, isolate);
  v8::Locker locker(isolate);
  v8::Isolate::Scope entered(isolate);
  v8::HandleScope handles(isolate);
  auto context = v8::Context::New(isolate);
  v8::Context::Scope inContext(context);
  auto marks = installMarks(isolate, context);
  // The marks are the only bytes the count holds.
  const auto marksBytes = limits.memory->external.load();
  auto source = v8::String::NewFromUtf8Literal(isolate,
      "try { new ArrayBuffer(1024 * 1024); marks[1] = 1; } catch (e) { marks[0] = 1; }"
      " marks[2] = 1;");
  auto script = v8::Script::Compile(context, source).ToLocalChecked();
  limits.memory->observe();
  struct Collections {
    unsigned full = 0;
    unsigned lastResort = 0;
  } collections;
  auto collection = +[](v8::Isolate*, v8::GCType type, v8::GCCallbackFlags flags, void* data) {
    auto& counts = *static_cast<Collections*>(data);
    if (type == v8::kGCTypeMarkSweepCompact) ++counts.full;
    if (flags & v8::kGCCallbackFlagLastResort) ++counts.lastResort;
  };
  isolate->AddGCEpilogueCallback(collection, &collections);
  KJ_DEFER(isolate->RemoveGCEpilogueCallback(collection, &collections));
  for (unsigned call = 1; call <= 2; ++call) {
    // Charge only the ledger, including any capacity freed by the preceding
    // call's collection. The small buffer fits the tenant budget.
    KJ_ASSERT(
        neighbor.allocateExternal(resources->memoryMaximum - resources->memoryReserved.load()));
    collections = {};
    const auto raisesBefore = limits.memory->ceilingRaised.load();
    v8::HeapStatistics beforeRun;
    isolate->GetHeapStatistics(&beforeRun);
    std::atomic<LimitCause> cause{LimitCause::NONE};
    CpuExecution execution(
        isolate, cause, limits.memoryState, limits.memory, 0, 10000, 128, limits.identity);
    v8::TryCatch caught(isolate);
    auto result = script->Run(context);
    // Check before finish(), which performs its own process-pressure collection: the cause first,
    // then an empty result, a termination (not an exception the Worker could catch) and no mark.
    KJ_EXPECT(cause.load() == LimitCause::PROCESS_MEMORY, unsigned(cause.load()));
    KJ_EXPECT(result.IsEmpty());
    KJ_EXPECT(caught.HasTerminated(), caught.HasCaught());
    expectNoMarks(marks);
    KJ_EXPECT(collections.full >= 2, collections.full);
    KJ_EXPECT(collections.lastResort >= 2, collections.lastResort);
    KJ_EXPECT(limits.memory->ceilingRaised.load() > raisesBefore);
    // Each call's raise is the first of that call.
    KJ_EXPECT(resources->lent >= MAX_SINGLE_HEAP_OBJECT, call, resources->lent);
    KJ_EXPECT(cause.load() == LimitCause::PROCESS_MEMORY);
    KJ_EXPECT(limits.memoryState->load() == LimitCause::NONE);
    KJ_EXPECT(limits.memory->external.load() == marksBytes, limits.memory->external.load());
    KJ_EXPECT(resources->pressureTerminations.load() == call);
    caught.Reset();
    execution.finish();
    KJ_EXPECT(cause.load() == LimitCause::PROCESS_MEMORY);
    KJ_EXPECT(limits.memoryState->load() == LimitCause::NONE);
    KJ_EXPECT(!isolate->IsExecutionTerminating());
    auto error = limitException(cause.load());
    auto detail = KJ_REQUIRE_NONNULL(error.getDetail(jsg::COWORKERD_CODE_DETAIL_ID));
    const kj::StringPtr expected = "PROCESS_MEMORY_PRESSURE";
    KJ_EXPECT(detail.size() == expected.size() &&
        memcmp(detail.begin(), expected.begin(), expected.size()) == 0);
    v8::HeapStatistics restoredStats;
    isolate->GetHeapStatistics(&restoredStats);
    KJ_EXPECT(restoredStats.heap_size_limit() == beforeRun.heap_size_limit(), call,
        restoredStats.heap_size_limit(), beforeRun.heap_size_limit());
    KJ_EXPECT(!limits.memory->raisedThisCall);
    KJ_EXPECT(resources->lent == 0, call, resources->lent);
  }
}

// What the Worker's count holds (nearLimitComponent()).
enum class NearLimitFigure { UNDER, HEAP_OVER, OTHER_OVER, STORES_OVER };

// A fresh isolate whose Worker, with a 64 MiB limit, has its count brought from C++ to `figure`:
// past the limit by its heap (a string) or by its other external memory (V8's external-memory
// accounting), or to the limit by a live store charged through its budget with 1 MiB of other
// external memory past it, which no collection releases. That is done outside any call, where
// collections do not decide. `body` runs with the isolate's lock held and gets the isolate's
// configured ceiling.
template <typename Body>
void nearLimitComponent(NearLimitFigure figure, Body&& body) {
  initializeV8();
  auto resources =
      std::make_shared<ResourceBudget>(1ull << 30, 4, 1, ResourceBudget::ReclaimMode::NONE);
  auto reservation = std::make_shared<ResourceReservation>(resources, 64);
  KJ_ASSERT(reservation->registerPreparation());
  auto limitsOwner = kj::refcounted<IsolateLimits>(
      10000, 64, kj::str("\"workerId\":\"a/near-limit\","), reservation, newGroup());
  auto& limits = *limitsOwner;
  const size_t ceiling = limits.getCreateParams().constraints.max_old_generation_size_in_bytes();
  auto* isolate = v8::Isolate::New(limits.group, limits.getCreateParams());
  KJ_DEFER(isolate->Dispose());
  customizeEntered(limits, isolate);
  v8::Locker locker(isolate);
  v8::Isolate::Scope entered(isolate);
  v8::HandleScope handles(isolate);
  auto context = v8::Context::New(isolate);
  v8::Context::Scope inContext(context);
  auto& memory = *limits.memory;
  const uint64_t over = memory.maximum + (8ull << 20);
  v8::Local<v8::String> held;
  if (figure == NearLimitFigure::HEAP_OVER) {
    auto bytes = kj::heapArray<kj::byte>(over);
    memset(bytes.begin(), 'a', bytes.size());
    held = v8::String::NewFromOneByte(
        isolate, bytes.begin(), v8::NewStringType::kNormal, int(bytes.size()))
               .ToLocalChecked();
    KJ_ASSERT(uint64_t(held->Length()) == over);
  }
  void* stored = nullptr;
  uint64_t storedSize = 0;
  if (figure == NearLimitFigure::STORES_OVER) {
    storedSize = memory.maximum - memory.heapUsed.load() - memory.otherExternal() -
        memory.external.load();
    stored = memory.Allocate(storedSize);
    KJ_ASSERT(stored != nullptr, storedSize);
  }
  KJ_DEFER(if (stored != nullptr) memory.Free(stored, storedSize));
  uint64_t other = 0;
  if (figure == NearLimitFigure::OTHER_OVER) other = over;
  if (figure == NearLimitFigure::STORES_OVER) other = 1ull << 20;
  v8::ExternalMemoryAccounter accounter;
  if (other != 0) accounter.Increase(isolate, other);
  KJ_DEFER(if (other != 0) accounter.Decrease(isolate, other));
  v8::HeapStatistics stats;
  isolate->GetHeapStatistics(&stats);
  const uint64_t count = stats.used_heap_size() + memory.external.load() + memory.otherExternal();
  KJ_ASSERT((count >= memory.maximum) == (figure != NearLimitFigure::UNDER), count);
  KJ_ASSERT(limits.memoryState->load() == LimitCause::NONE);
  KJ_ASSERT(!memory.pendingPressure.load());
  body(limits, isolate, *resources, ceiling);
  isolate->CancelTerminateExecution();
}

// Calls the near-heap-limit callback as V8 does, with the isolate's configured ceiling, in a call
// whose cause is `ending` or, with no `ending`, outside any call while process pressure is
// pending, and returns the memory state it leaves. The ceiling the callback returns is V8's to
// apply, which a direct call does not do; the last-resort collection tests check that route.
LimitCause nearLimitDecision(kj::Maybe<LimitCause> ending, NearLimitFigure figure) {
  auto decided = LimitCause::NONE;
  nearLimitComponent(figure,
      [&](IsolateLimits& limits, v8::Isolate* isolate, ResourceBudget& resources, size_t ceiling) {
    auto& memory = *limits.memory;
    std::atomic<LimitCause> cause{LimitCause::NONE};
    KJ_IF_SOME(callCause, ending) {
      CpuExecution execution(
          isolate, cause, limits.memoryState, limits.memory, 0, 10000, 64, limits.identity);
      cause.store(callCause);
      MemoryBudget::nearHeapLimit(&memory, ceiling, ceiling);
      decided = limits.memoryState->load();
      KJ_EXPECT(resources.lent > 0);
      if (decided == LimitCause::NONE) {
        KJ_EXPECT(cause.load() == callCause, unsigned(cause.load()));
      }
      execution.finish();
    } else {
      memory.pendingPressure.store(true);
      MemoryBudget::nearHeapLimit(&memory, ceiling, ceiling);
      decided = limits.memoryState->load();
      KJ_EXPECT(resources.lent > 0);
      // The next call begins ending for the pressure; its finish() gives back what the raise lent.
      CpuExecution execution(
          isolate, cause, limits.memoryState, limits.memory, 0, 0, 0, limits.identity);
      KJ_EXPECT(cause.load() == LimitCause::PROCESS_MEMORY, unsigned(cause.load()));
      execution.finish();
    }
    KJ_EXPECT(!isolate->IsExecutionTerminating());
    KJ_EXPECT(resources.lent == 0, resources.lent);
    if (decided == LimitCause::NONE) KJ_EXPECT(!memory.raisedThisCall);
  });
  return decided;
}

KJ_TEST("the near-heap-limit callback keeps a process or CPU cause only while the Worker's heap and other external memory are under its limit") {
  for (auto ending: {LimitCause::PROCESS_MEMORY, LimitCause::CPU}) {
    KJ_EXPECT(nearLimitDecision(ending, NearLimitFigure::UNDER) == LimitCause::NONE,
        unsigned(ending));
    KJ_EXPECT(nearLimitDecision(ending, NearLimitFigure::HEAP_OVER) == LimitCause::MEMORY,
        unsigned(ending));
    KJ_EXPECT(nearLimitDecision(ending, NearLimitFigure::OTHER_OVER) == LimitCause::MEMORY,
        unsigned(ending));
  }
  // A call ending for no other cause: the Worker's memory.
  KJ_EXPECT(nearLimitDecision(LimitCause::NONE, NearLimitFigure::UNDER) == LimitCause::MEMORY);
}

KJ_TEST("outside any call, with process pressure pending, the near-heap-limit callback decides the Worker's memory only when its heap or other external memory is at or over its limit") {
  KJ_EXPECT(nearLimitDecision(kj::none, NearLimitFigure::UNDER) == LimitCause::NONE);
  KJ_EXPECT(nearLimitDecision(kj::none, NearLimitFigure::HEAP_OVER) == LimitCause::MEMORY);
  KJ_EXPECT(nearLimitDecision(kj::none, NearLimitFigure::OTHER_OVER) == LimitCause::MEMORY);
}

KJ_TEST("a store the process refuses after CPU ended the call keeps the CPU cause and the isolate's ceiling") {
  initializeV8();
  auto resources =
      std::make_shared<ResourceBudget>(1ull << 30, 4, 1, ResourceBudget::ReclaimMode::NONE);
  auto reservation = std::make_shared<ResourceReservation>(resources, 128);
  ResourceReservation neighbor(resources, 128);
  KJ_ASSERT(reservation->registerPreparation());
  KJ_ASSERT(neighbor.registerPreparation());
  auto limitsOwner = kj::refcounted<IsolateLimits>(
      10000, 128, kj::str("\"workerId\":\"a/cpu-refusal\","), reservation, newGroup());
  auto& limits = *limitsOwner;
  auto* isolate = v8::Isolate::New(limits.group, limits.getCreateParams());
  KJ_DEFER(isolate->Dispose());
  customizeEntered(limits, isolate);
  v8::Locker locker(isolate);
  v8::Isolate::Scope entered(isolate);
  v8::HandleScope handles(isolate);
  auto context = v8::Context::New(isolate);
  v8::Context::Scope inContext(context);
  auto source = v8::String::NewFromUtf8Literal(isolate, "new ArrayBuffer(1024 * 1024);");
  auto script = v8::Script::Compile(context, source).ToLocalChecked();
  limits.memory->observe();
  // Charge only the ledger: the process has nothing left for the small buffer.
  KJ_ASSERT(neighbor.allocateExternal(resources->memoryMaximum - resources->memoryReserved.load()));
  v8::HeapStatistics beforeRun;
  isolate->GetHeapStatistics(&beforeRun);
  std::atomic<LimitCause> cause{LimitCause::NONE};
  CpuExecution execution(
      isolate, cause, limits.memoryState, limits.memory, 0, 10000, 128, limits.identity);
  cause.store(LimitCause::CPU);
  v8::TryCatch caught(isolate);
  KJ_EXPECT(script->Run(context).IsEmpty());
  KJ_EXPECT(limits.memory->ceilingRaised.load() > 0);
  KJ_EXPECT(cause.load() == LimitCause::CPU, unsigned(cause.load()));
  KJ_EXPECT(limits.memoryState->load() == LimitCause::NONE, unsigned(limits.memoryState->load()));
  KJ_EXPECT(resources->pressureTerminations.load() == 0);
  caught.Reset();
  execution.finish();
  KJ_EXPECT(cause.load() == LimitCause::CPU, unsigned(cause.load()));
  KJ_EXPECT(limits.memoryState->load() == LimitCause::NONE, unsigned(limits.memoryState->load()));
  KJ_EXPECT(!isolate->IsExecutionTerminating());
  KJ_EXPECT(resources->lent == 0, resources->lent);
  v8::HeapStatistics afterFinish;
  isolate->GetHeapStatistics(&afterFinish);
  KJ_EXPECT(afterFinish.heap_size_limit() == beforeRun.heap_size_limit(),
      afterFinish.heap_size_limit(), beforeRun.heap_size_limit());
  KJ_EXPECT(!limits.memory->raisedThisCall);
}

// Observes from the host in a call that process pressure ended, and returns the memory state.
LimitCause observedUnderPressure(NearLimitFigure figure) {
  auto decided = LimitCause::NONE;
  nearLimitComponent(
      figure, [&](IsolateLimits& limits, v8::Isolate* isolate, ResourceBudget&, size_t) {
    std::atomic<LimitCause> cause{LimitCause::NONE};
    CpuExecution execution(
        isolate, cause, limits.memoryState, limits.memory, 0, 0, 0, limits.identity);
    limits.memory->pressure();
    KJ_ASSERT(cause.load() == LimitCause::PROCESS_MEMORY);
    limits.memory->observe();
    decided = limits.memoryState->load();
    if (decided == LimitCause::NONE) {
      KJ_EXPECT(cause.load() == LimitCause::PROCESS_MEMORY, unsigned(cause.load()));
    }
    execution.finish();
  });
  return decided;
}

KJ_TEST("in a call that process pressure ended, an observation decides the Worker's memory when its count is at or over its limit, and under it leaves the call's cause") {
  KJ_EXPECT(observedUnderPressure(NearLimitFigure::UNDER) == LimitCause::NONE);
  for (auto figure: {NearLimitFigure::HEAP_OVER, NearLimitFigure::OTHER_OVER,
         NearLimitFigure::STORES_OVER}) {
    KJ_EXPECT(observedUnderPressure(figure) == LimitCause::MEMORY, unsigned(figure));
  }
}

// Finishes a call that process pressure ended after the ceiling was raised in it (raise(), as the
// near-heap-limit callback raises it, without the callback's decision), and returns the memory
// state.
LimitCause finishedUnderPressure(NearLimitFigure figure) {
  auto decided = LimitCause::NONE;
  nearLimitComponent(figure,
      [&](IsolateLimits& limits, v8::Isolate* isolate, ResourceBudget& resources, size_t ceiling) {
    auto& memory = *limits.memory;
    std::atomic<LimitCause> cause{LimitCause::NONE};
    CpuExecution execution(
        isolate, cause, limits.memoryState, limits.memory, 0, 0, 0, limits.identity);
    memory.pressure();
    KJ_ASSERT(cause.load() == LimitCause::PROCESS_MEMORY);
    (void)memory.raise(ceiling);
    KJ_ASSERT(memory.raisedThisCall);
    KJ_ASSERT(limits.memoryState->load() == LimitCause::NONE);
    execution.finish();
    decided = limits.memoryState->load();
    KJ_EXPECT(resources.lent == 0, resources.lent);
    if (decided == LimitCause::NONE) {
      KJ_EXPECT(!memory.raisedThisCall);
      KJ_EXPECT(!isolate->IsExecutionTerminating());
      KJ_EXPECT(cause.load() == LimitCause::PROCESS_MEMORY, unsigned(cause.load()));
    } else {
      // The ceiling is not put back.
      KJ_EXPECT(memory.raisedThisCall);
    }
  });
  return decided;
}

KJ_TEST("the end of a call that process pressure ended decides the Worker's memory when its count is at or over its limit, and puts the ceiling back only under it") {
  KJ_EXPECT(finishedUnderPressure(NearLimitFigure::UNDER) == LimitCause::NONE);
  for (auto figure: {NearLimitFigure::HEAP_OVER, NearLimitFigure::OTHER_OVER,
         NearLimitFigure::STORES_OVER}) {
    KJ_EXPECT(finishedUnderPressure(figure) == LimitCause::MEMORY, unsigned(figure));
  }
}

// Observes from the host outside any call while process pressure is pending, and returns the
// memory state.
LimitCause observedWithPressurePending(NearLimitFigure figure) {
  auto decided = LimitCause::NONE;
  nearLimitComponent(figure, [&](IsolateLimits& limits, v8::Isolate*, ResourceBudget&, size_t) {
    limits.memory->pendingPressure.store(true);
    limits.memory->observe();
    decided = limits.memoryState->load();
  });
  return decided;
}

KJ_TEST("outside any call, with process pressure pending, an observation decides the Worker's memory when its count is at or over its limit") {
  KJ_EXPECT(observedWithPressurePending(NearLimitFigure::UNDER) == LimitCause::NONE);
  for (auto figure: {NearLimitFigure::HEAP_OVER, NearLimitFigure::OTHER_OVER,
         NearLimitFigure::STORES_OVER}) {
    KJ_EXPECT(observedWithPressurePending(figure) == LimitCause::MEMORY, unsigned(figure));
  }
}

KJ_TEST("in a call that process pressure ended, a collection at the limit asks for a settle, and one that finds it unanswered with heap and other external memory at the limit decides the Worker's memory") {
  for (auto figure: {NearLimitFigure::HEAP_OVER, NearLimitFigure::OTHER_OVER}) {
    nearLimitComponent(
        figure, [&](IsolateLimits& limits, v8::Isolate* isolate, ResourceBudget&, size_t) {
      auto& memory = *limits.memory;
      std::atomic<LimitCause> cause{LimitCause::NONE};
      CpuExecution execution(
          isolate, cause, limits.memoryState, limits.memory, 0, 0, 0, limits.identity);
      memory.pressure();
      KJ_ASSERT(cause.load() == LimitCause::PROCESS_MEMORY);
      KJ_ASSERT(!memory.settleRequested);
      memory.afterCollection(v8::kGCTypeScavenge);
      KJ_EXPECT(memory.settleRequested, unsigned(figure));
      KJ_EXPECT(limits.memoryState->load() == LimitCause::NONE, unsigned(figure));
      memory.afterCollection(v8::kGCTypeScavenge);
      KJ_EXPECT(limits.memoryState->load() == LimitCause::MEMORY, unsigned(figure),
          unsigned(limits.memoryState->load()));
      execution.finish();
    });
  }
}

KJ_TEST("in a call that process pressure ended, a pending refusal decides nothing and stays pending") {
  nearLimitComponent(NearLimitFigure::UNDER,
      [&](IsolateLimits& limits, v8::Isolate* isolate, ResourceBudget&, size_t) {
    auto& memory = *limits.memory;
    std::atomic<LimitCause> cause{LimitCause::NONE};
    CpuExecution execution(
        isolate, cause, limits.memoryState, limits.memory, 0, 0, 0, limits.identity);
    // A live store of 40 MiB; the refused 32 MiB is more than the limit has left.
    auto* kept = memory.Allocate(40ull << 20);
    KJ_ASSERT(kept != nullptr);
    KJ_DEFER(memory.Free(kept, 40ull << 20));
    BackingStoreRetryForTest retry(memory);
    KJ_ASSERT(memory.Allocate(32ull << 20) == nullptr);
    KJ_ASSERT(memory.refusedSize.load() == (32ull << 20), memory.refusedSize.load());
    memory.pressure();
    KJ_ASSERT(cause.load() == LimitCause::PROCESS_MEMORY);
    memory.observe(true);
    KJ_EXPECT(limits.memoryState->load() == LimitCause::NONE,
        unsigned(limits.memoryState->load()));
    KJ_EXPECT(memory.refusedSize.load() == (32ull << 20), memory.refusedSize.load());
    const auto rounds = memory.refusedFullCollections.load();
    memory.afterCollection(v8::kGCTypeMarkSweepCompact);
    memory.afterCollection(v8::kGCTypeMarkSweepCompact);
    KJ_EXPECT(memory.refusedFullCollections.load() == rounds,
        memory.refusedFullCollections.load(), rounds);
    KJ_EXPECT(limits.memoryState->load() == LimitCause::NONE,
        unsigned(limits.memoryState->load()));
    KJ_EXPECT(memory.refusedSize.load() == (32ull << 20), memory.refusedSize.load());
    execution.finish();
  });
}

KJ_TEST("old-space sliding ArrayBuffer chunks remain collectible") {
  collectibleBufferComponent("globalThis.completed=0; const ring=new Array(256);"
                             "for(let i=0;i<8192;i++) { ring[i%256]=new Uint8Array(65536).fill(97);"
                             "if(i%256===255) collectForTest(); completed++; }");
}

KJ_TEST("resizable ArrayBuffer growth is charged to the tenant memory limit") {
  allocationComponent("globalThis.kept=new ArrayBuffer(65536,{maxByteLength:64*1024*1024});"
                      "kept.resize(64*1024*1024);");
}

KJ_TEST("WebAssembly memory growth is charged to the tenant memory limit") {
  allocationComponent(
      "globalThis.kept=new WebAssembly.Memory({initial:1,maximum:1024}); kept.grow(1023);");
}

KJ_TEST("an oversized store is refused without allocating backing memory") {
  initializeV8();
  auto state = std::make_shared<std::atomic<LimitCause>>(LimitCause::NONE);
  MemoryBudget budget(32, state, nullptr, newGroup());
  auto* store = budget.Allocate(64ull << 20);
  KJ_EXPECT(store == nullptr && budget.external.load() == 0);
  KJ_EXPECT(state->load() == LimitCause::MEMORY);
  if (store != nullptr) budget.Free(store, 64ull << 20);
}

KJ_TEST("post-collection limit includes the refused store and clears a successful retry") {
  initializeV8();
  auto limitsOwner = kj::refcounted<IsolateLimits>(10000, 32, kj::str("\"workerId\":\"a/refused-size\","), nullptr, newGroup());
  auto& limits = *limitsOwner;
  auto* isolate = v8::Isolate::New(limits.group, limits.getCreateParams());
  KJ_DEFER(isolate->Dispose());
  customizeEntered(limits, isolate);
  v8::Locker locker(isolate);
  v8::Isolate::Scope entered(isolate);
  v8::HandleScope handles(isolate);
  auto context = v8::Context::New(isolate);
  v8::Context::Scope inContext(context);
  auto kept = v8::ArrayBuffer::New(isolate, 24ull << 20);
  KJ_ASSERT(kept->ByteLength() == (24ull << 20));
  // Model the interval between V8's attempts explicitly: its last-resort
  // near-heap callback must not hide a missing refused-size comparison.
  BackingStoreRetryForTest retry(*limits.memory);
  auto* refused = limits.memory->Allocate(12ull << 20);
  KJ_ASSERT(refused == nullptr);
  KJ_EXPECT(limits.memoryState->load() == LimitCause::NONE);
  isolate->LowMemoryNotification();
  KJ_EXPECT(limits.memoryState->load() == LimitCause::MEMORY);
  isolate->CancelTerminateExecution();
  limits.memoryState->store(LimitCause::NONE);
  auto* small = limits.memory->Allocate(65536);
  KJ_ASSERT(small != nullptr);
  KJ_EXPECT(limits.memory->refusedSize.load() == 0);
  limits.memory->Free(small, 65536);
}

KJ_TEST("embedder external adjustments count toward tenant and process memory") {
  auto& system = initializeV8();
  auto budget = std::make_shared<ResourceBudget>(1ull << 30, 4, 1);
  auto reservation = std::make_shared<ResourceReservation>(budget, 32);
  KJ_ASSERT(reservation->registerPreparation());
  auto limitsOwner = kj::refcounted<IsolateLimits>(
      10000, 32, kj::str("\"workerId\":\"a/external-adjustment\","), reservation, newGroup());
  auto& limits = *limitsOwner;
  StartupEntryIsolate isolate(system, newGroup(), nullptr, kj::heap<jsg::IsolateObserver>());
  isolate.runInLockScope([&](StartupEntryIsolate::Lock& lock) {
    limits.customizeIsolate(lock.v8Isolate);
    auto adjustment = lock.getExternalMemoryAdjustment(64ull << 20);
    limits.memory->observe();
    KJ_EXPECT(limits.memoryState->load() == LimitCause::MEMORY);
    KJ_EXPECT(reservation->otherExternal >= (64ull << 20));
    lock.v8Isolate->CancelTerminateExecution();
  });
}

KJ_TEST("ordinary and resizable buffers count in the budget's own memory, not in other external memory") {
  initializeV8();
  auto limitsOwner = kj::refcounted<IsolateLimits>(
      10000, 128, kj::str("\"workerId\":\"a/buffer-counters\","), nullptr, newGroup());
  auto& limits = *limitsOwner;
  auto* isolate = v8::Isolate::New(limits.group, limits.getCreateParams());
  KJ_DEFER(isolate->Dispose());
  customizeEntered(limits, isolate);
  v8::Locker locker(isolate);
  v8::Isolate::Scope entered(isolate);
  v8::HandleScope handles(isolate);
  auto context = v8::Context::New(isolate);
  v8::Context::Scope inContext(context);
  uint64_t expectedOwned = 0;
  const auto other = limits.memory->otherExternal();
  for (auto code:
      {"globalThis.ordinary=new ArrayBuffer(16*1024*1024)",
        "globalThis.resizable=new ArrayBuffer(65536,{maxByteLength:16*1024*1024}); resizable.resize(16*1024*1024)"}) {
    expectedOwned += 16ull << 20;
    auto source = v8::String::NewFromUtf8(isolate, code).ToLocalChecked();
    KJ_ASSERT(!v8::Script::Compile(context, source).ToLocalChecked()->Run(context).IsEmpty());
    isolate->LowMemoryNotification();
    v8::HeapStatistics stats;
    isolate->GetHeapStatistics(&stats);
    auto owned = limits.memory->external.load();
    auto total = isolate->GetExternalMemory();
    KJ_EXPECT(total >= static_cast<int64_t>(stats.external_memory()));
    KJ_EXPECT(owned == expectedOwned, owned);
    // V8 accounts the buffer while its collector sweeps it, so it is not other external memory.
    KJ_EXPECT(limits.memory->otherExternal() == other, limits.memory->otherExternal(), other);
    KJ_EXPECT(limits.memoryState->load() == LimitCause::NONE);
  }
  KJ_EXPECT(isolate->GetExternalMemory() >= (32ll << 20));
}

KJ_TEST("a direct refused allocation does not survive a host boundary") {
  initializeV8();
  auto limitsOwner = kj::refcounted<IsolateLimits>(
      10000, 32, kj::str("\"workerId\":\"a/stale-refusal\","), nullptr, newGroup());
  auto& limits = *limitsOwner;
  auto* isolate = v8::Isolate::New(limits.group, limits.getCreateParams());
  KJ_DEFER(isolate->Dispose());
  customizeEntered(limits, isolate);
  v8::Locker locker(isolate);
  v8::Isolate::Scope entered(isolate);
  v8::HandleScope handles(isolate);
  auto context = v8::Context::New(isolate);
  v8::Context::Scope inContext(context);
  auto kept = v8::ArrayBuffer::New(isolate, 24ull << 20);
  KJ_ASSERT(kept->ByteLength() == (24ull << 20));
  std::atomic<LimitCause> firstCause{LimitCause::NONE};
  CpuExecution first(
      isolate, firstCause, limits.memoryState, limits.memory, 0, 10000, 32, limits.identity);
  KJ_ASSERT(limits.memory->Allocate(12ull << 20) == nullptr);
  first.finish();
  KJ_EXPECT(limits.memory->refusedSize.load() == 0);
  KJ_EXPECT(limits.memoryState->load() == LimitCause::NONE);
  std::atomic<LimitCause> nextCause{LimitCause::NONE};
  CpuExecution next(
      isolate, nextCause, limits.memoryState, limits.memory, 0, 10000, 32, limits.identity);
  isolate->LowMemoryNotification();
  KJ_EXPECT(limits.memoryState->load() == LimitCause::NONE);
  next.finish();
}

// An isolate made as the server makes one, entered with its lock held and a context.
template <typename Body>
void onHeapViewComponent(
    uint32_t limitMiB, std::shared_ptr<ResourceReservation> reservation, Body&& body) {
  initializeV8();
  auto limitsOwner = kj::refcounted<IsolateLimits>(10000, limitMiB, kj::str("\"workerId\":\"a/on-heap-view\","),
      kj::mv(reservation), newGroup());
  auto& limits = *limitsOwner;
  auto* isolate = v8::Isolate::New(limits.group, limits.getCreateParams());
  KJ_DEFER(isolate->Dispose());
  customizeEntered(limits, isolate);
  v8::Locker locker(isolate);
  v8::Isolate::Scope entered(isolate);
  v8::HandleScope handles(isolate);
  auto context = v8::Context::New(isolate);
  v8::Context::Scope inContext(context);
  body(limits, isolate, context);
  isolate->CancelTerminateExecution();
}

// Runs `code`, which makes a typed array, and returns the array.
v8::Local<v8::Uint8Array> newView(
    v8::Isolate* isolate, v8::Local<v8::Context> context, kj::StringPtr code) {
  auto source = v8::String::NewFromUtf8(isolate, code.cStr()).ToLocalChecked();
  auto result =
      v8::Script::Compile(context, source).ToLocalChecked()->Run(context).ToLocalChecked();
  KJ_ASSERT(result->IsUint8Array());
  return result.As<v8::Uint8Array>();
}

// What the count leaves under the limit, as reserve() reads it.
uint64_t roomUnderLimit(MemoryBudget& memory) {
  const uint64_t counted =
      memory.heapUsed.load() + memory.otherExternal() + memory.external.load();
  KJ_ASSERT(counted + (1ull << 20) < memory.maximum, counted, memory.maximum);
  return memory.maximum - counted;
}

KJ_TEST("a typed array of the allocator's on-heap view size has no buffer until one is asked for; one byte longer has one") {
  onHeapViewComponent(
      32, nullptr, [](IsolateLimits&, v8::Isolate* isolate, v8::Local<v8::Context> context) {
    auto onHeap = newView(isolate, context, "new Uint8Array(64)");
    auto stored = newView(isolate, context, "new Uint8Array(65)");
    KJ_ASSERT(onHeap->ByteLength() == MemoryBudget::ON_HEAP_VIEW_BYTES, onHeap->ByteLength());
    KJ_ASSERT(
        stored->ByteLength() == MemoryBudget::ON_HEAP_VIEW_BYTES + 1, stored->ByteLength());
    KJ_EXPECT(!onHeap->HasBuffer());
    KJ_EXPECT(stored->HasBuffer());
  });
}

KJ_TEST("at the limit the allocator grants a store of the on-heap view size, counts it, asks for a settle and leaves a pending refusal pending") {
  onHeapViewComponent(
      32, nullptr, [](IsolateLimits& limits, v8::Isolate* isolate, v8::Local<v8::Context>) {
    constexpr size_t VIEW = MemoryBudget::ON_HEAP_VIEW_BYTES;
    auto& memory = *limits.memory;
    std::atomic<LimitCause> cause{LimitCause::NONE};
    CpuExecution execution(
        isolate, cause, limits.memoryState, limits.memory, 0, 0, 0, limits.identity);
    // A store charged through the budget leaves 32 bytes under the limit.
    const uint64_t heldSize = roomUnderLimit(memory) - 32;
    auto* held = memory.Allocate(heldSize);
    KJ_ASSERT(held != nullptr);
    BackingStoreRetryForTest retry(memory);
    KJ_ASSERT(memory.Allocate(4096) == nullptr);
    KJ_ASSERT(memory.refusedSize.load() == 4096, memory.refusedSize.load());
    KJ_ASSERT(!memory.settleRequested);
    const auto before = memory.external.load();
    auto* zeroed = memory.Allocate(VIEW);
    KJ_EXPECT(zeroed != nullptr);
    KJ_EXPECT(memory.external.load() == before + VIEW, memory.external.load(), before);
    KJ_EXPECT(memory.settleRequested);
    auto* uninitialized = memory.AllocateUninitialized(VIEW);
    KJ_EXPECT(uninitialized != nullptr);
    KJ_EXPECT(memory.external.load() == before + 2 * VIEW, memory.external.load(), before);
    KJ_EXPECT(memory.refusedSize.load() == 4096, memory.refusedSize.load());
    KJ_EXPECT(memory.Allocate(VIEW + 1) == nullptr);
    if (zeroed != nullptr) memory.Free(zeroed, VIEW);
    if (uninitialized != nullptr) memory.Free(uninitialized, VIEW);
    KJ_EXPECT(memory.external.load() == before, memory.external.load(), before);
    memory.Free(held, heldSize);
    execution.finish();
  });
}

KJ_TEST("the buffer of an on-heap typed array asked for at the limit holds the array's bytes, and the next interrupt check decides MEMORY") {
  onHeapViewComponent(
      32, nullptr, [](IsolateLimits& limits, v8::Isolate* isolate, v8::Local<v8::Context> context) {
    constexpr size_t VIEW = MemoryBudget::ON_HEAP_VIEW_BYTES;
    auto& memory = *limits.memory;
    auto view = newView(isolate, context, "new Uint8Array(64)");
    KJ_ASSERT(view->ByteLength() == VIEW, view->ByteLength());
    KJ_ASSERT(!view->HasBuffer());
    for (uint32_t i = 0; i < VIEW; ++i) {
      KJ_ASSERT(view->Set(context, i, v8::Integer::New(isolate, int32_t(i + 1))).FromJust());
    }
    std::atomic<LimitCause> cause{LimitCause::NONE};
    CpuExecution execution(
        isolate, cause, limits.memoryState, limits.memory, 0, 0, 0, limits.identity);
    // A live store charged through the budget brings the count to the limit; 1 MiB of other
    // external memory, which no collection releases, puts it past the limit.
    const uint64_t heldSize = roomUnderLimit(memory);
    auto* held = memory.Allocate(heldSize);
    KJ_ASSERT(held != nullptr);
    v8::ExternalMemoryAccounter accounter;
    accounter.Increase(isolate, 1ull << 20);
    KJ_ASSERT(!memory.settleRequested);
    KJ_ASSERT(limits.memoryState->load() == LimitCause::NONE);
    {
      v8::HandleScope temporary(isolate);
      auto buffer = view->Buffer();
      KJ_EXPECT(view->HasBuffer());
      KJ_EXPECT(buffer->ByteLength() == VIEW, buffer->ByteLength());
      auto* bytes = static_cast<const uint8_t*>(buffer->Data());
      for (uint32_t i = 0; i < VIEW; ++i) KJ_EXPECT(bytes[i] == i + 1, i, bytes[i]);
    }
    // Script reaches V8's interrupt check on entry.
    {
      v8::TryCatch caught(isolate);
      auto source = v8::String::NewFromUtf8Literal(isolate, "new Uint8Array(64)");
      (void)v8::Script::Compile(context, source).ToLocalChecked()->Run(context);
    }
    KJ_EXPECT(limits.memoryState->load() == LimitCause::MEMORY,
        unsigned(limits.memoryState->load()));
    execution.finish();
    accounter.Decrease(isolate, 1ull << 20);
    memory.Free(held, heldSize);
  });
}

KJ_TEST("a store of the on-heap view size the process has no room for is granted and charged to the process reservation, and the call ends for process pressure") {
  initializeV8();
  auto resources =
      std::make_shared<ResourceBudget>(1ull << 30, 4, 1, ResourceBudget::ReclaimMode::NONE);
  auto reservation = std::make_shared<ResourceReservation>(resources, 128);
  ResourceReservation neighbor(resources, 128);
  KJ_ASSERT(reservation->registerPreparation());
  KJ_ASSERT(neighbor.registerPreparation());
  onHeapViewComponent(
      128, reservation, [&](IsolateLimits& limits, v8::Isolate* isolate, v8::Local<v8::Context>) {
    constexpr size_t VIEW = MemoryBudget::ON_HEAP_VIEW_BYTES;
    auto& memory = *limits.memory;
    memory.observe();
    // Charge only the ledger: the process has nothing left.
    KJ_ASSERT(
        neighbor.allocateExternal(resources->memoryMaximum - resources->memoryReserved.load()));
    std::atomic<LimitCause> cause{LimitCause::NONE};
    CpuExecution execution(
        isolate, cause, limits.memoryState, limits.memory, 0, 10000, 128, limits.identity);
    const auto reserved = resources->memoryReserved.load();
    const auto owned = reservation->ownedExternal;
    const auto external = memory.external.load();
    auto* granted = memory.Allocate(VIEW);
    KJ_EXPECT(granted != nullptr);
    KJ_EXPECT(cause.load() == LimitCause::PROCESS_MEMORY, unsigned(cause.load()));
    KJ_EXPECT(memory.external.load() == external + VIEW, memory.external.load(), external);
    KJ_EXPECT(reservation->ownedExternal == owned + VIEW, reservation->ownedExternal, owned);
    KJ_EXPECT(memory.Allocate(VIEW + 1) == nullptr);
    if (granted != nullptr) memory.Free(granted, VIEW);
    KJ_EXPECT(memory.external.load() == external, memory.external.load(), external);
    KJ_EXPECT(reservation->ownedExternal == owned, reservation->ownedExternal, owned);
    KJ_EXPECT(resources->memoryReserved.load() == reserved, resources->memoryReserved.load(),
        reserved);
    execution.finish();
  });
}

KJ_TEST("the allocator grants a store of the on-heap view size to a call already ending for process pressure") {
  initializeV8();
  constexpr size_t VIEW = MemoryBudget::ON_HEAP_VIEW_BYTES;
  auto state = std::make_shared<std::atomic<LimitCause>>(LimitCause::NONE);
  MemoryBudget budget(128, state, nullptr, newGroup());
  std::atomic<LimitCause> current{LimitCause::PROCESS_MEMORY};
  budget.currentCause = &current;
  auto* granted = budget.Allocate(VIEW);
  KJ_EXPECT(granted != nullptr);
  KJ_EXPECT(budget.external.load() == VIEW, budget.external.load());
  KJ_EXPECT(budget.Allocate(VIEW + 1) == nullptr);
  if (granted != nullptr) budget.Free(granted, VIEW);
  KJ_EXPECT(budget.external.load() == 0, budget.external.load());
  KJ_EXPECT(state->load() == LimitCause::NONE && current.load() == LimitCause::PROCESS_MEMORY);
}

// A store of the on-heap view size on a call already ending for the process is charged to the
// Worker's reservation at once, with no maintenance pass: reserve() does not wait for a reclaim
// there. The allocation runs on a second thread and the wait for it is bounded; maintenance passes
// that find no idle Worker then release an allocation still waiting.
KJ_TEST("a call already ending for the process gets a store of the on-heap view size without waiting for a reclaim") {
  initializeV8();
  constexpr size_t VIEW = MemoryBudget::ON_HEAP_VIEW_BYTES;
  auto resources = std::make_shared<ResourceBudget>(1ull << 30, 4, 1);
  KJ_ASSERT(resources->reclaimMode == ResourceBudget::ReclaimMode::BACKGROUND);
  auto reservation = std::make_shared<ResourceReservation>(resources, 128);
  ResourceReservation neighbor(resources, 128);
  KJ_ASSERT(reservation->registerPreparation());
  KJ_ASSERT(neighbor.registerPreparation());
  // Charge only the ledger: the process has nothing left.
  KJ_ASSERT(
      neighbor.allocateExternal(resources->memoryMaximum - resources->memoryReserved.load()));
  auto state = std::make_shared<std::atomic<LimitCause>>(LimitCause::NONE);
  MemoryBudget budget(128, state, reservation, newGroup());
  std::atomic<LimitCause> current{LimitCause::PROCESS_MEMORY};
  budget.currentCause = &current;
  const auto owned = reservation->ownedExternal;
  const auto reserved = resources->memoryReserved.load();
  const auto epoch = [&] {
    std::lock_guard lock(resources->mutex);
    return resources->reclaimEpoch;
  };
  const auto passes = epoch();
  auto allocation = std::async(std::launch::async, [&] { return budget.Allocate(VIEW); });
  const bool returned =
      allocation.wait_for(std::chrono::seconds(5)) == std::future_status::ready;
  const auto passesBefore = epoch();
  while (allocation.wait_for(std::chrono::milliseconds(100)) != std::future_status::ready) {
    resources->finishReclaim(true);
  }
  auto* granted = allocation.get();
  KJ_EXPECT(returned, "the store waited for a maintenance pass");
  KJ_EXPECT(passesBefore == passes, passesBefore, passes);
  KJ_EXPECT(granted != nullptr);
  KJ_EXPECT(budget.external.load() == VIEW, budget.external.load());
  KJ_EXPECT(reservation->ownedExternal == owned + VIEW, reservation->ownedExternal, owned);
  if (granted != nullptr) budget.Free(granted, VIEW);
  KJ_EXPECT(budget.external.load() == 0, budget.external.load());
  KJ_EXPECT(reservation->ownedExternal == owned, reservation->ownedExternal, owned);
  KJ_EXPECT(resources->memoryReserved.load() == reserved, resources->memoryReserved.load(),
      reserved);
  KJ_EXPECT(state->load() == LimitCause::NONE && current.load() == LimitCause::PROCESS_MEMORY);
}

// V8 restores its built-in snapshot into a new isolate and context without asking the allocator
// for a store. The process has no room from before the isolate exists: a store above the on-heap
// view size is refused for process room, which records process pressure (pressure(); pending
// outside a call), and a granted store is counted in `external`. allocationRefusals counts the
// refusals at the Worker's limit. The ArrayBuffer at the end is refused in the same setup and
// records the pressure.
KJ_TEST("a new isolate, its context and a script that makes no buffer ask the allocator for no store") {
  initializeV8();
  auto resources =
      std::make_shared<ResourceBudget>(1ull << 30, 4, 1, ResourceBudget::ReclaimMode::NONE);
  auto reservation = std::make_shared<ResourceReservation>(resources, 128);
  ResourceReservation neighbor(resources, 128);
  KJ_ASSERT(reservation->registerPreparation());
  KJ_ASSERT(neighbor.registerPreparation());
  // Charge only the ledger: the process has nothing left.
  KJ_ASSERT(
      neighbor.allocateExternal(resources->memoryMaximum - resources->memoryReserved.load()));
  auto limitsOwner = kj::refcounted<IsolateLimits>(
      10000, 128, kj::str("\"workerId\":\"a/no-store\","), reservation, newGroup());
  auto& limits = *limitsOwner;
  auto& memory = *limits.memory;
  const auto refusals = memory.allocationRefusals;
  auto* isolate = v8::Isolate::New(limits.group, limits.getCreateParams());
  KJ_DEFER(isolate->Dispose());
  customizeEntered(limits, isolate);
  v8::Locker locker(isolate);
  v8::Isolate::Scope entered(isolate);
  v8::HandleScope handles(isolate);
  auto context = v8::Context::New(isolate);
  KJ_ASSERT(!context.IsEmpty());
  v8::Context::Scope inContext(context);
  auto run = [&](const char* code) {
    auto source = v8::String::NewFromUtf8(isolate, code).ToLocalChecked();
    return v8::Script::Compile(context, source).ToLocalChecked()->Run(context);
  };
  v8::Local<v8::Value> sum;
  KJ_ASSERT(run("1 + 1").ToLocal(&sum));
  KJ_EXPECT(sum->IsInt32() && sum.As<v8::Int32>()->Value() == 2);
  KJ_EXPECT(memory.external.load() == 0, memory.external.load());
  KJ_EXPECT(reservation->ownedExternal == 0, reservation->ownedExternal);
  KJ_EXPECT(memory.allocationRefusals == refusals, memory.allocationRefusals, refusals);
  KJ_EXPECT(!memory.pendingPressure.load(), memory.heapUsed.load());
  {
    v8::TryCatch caught(isolate);
    (void)run("new ArrayBuffer(1024)");
  }
  KJ_EXPECT(memory.pendingPressure.load(), memory.heapUsed.load());
}

// A Worker's top level is evaluated in its own isolate, where the budget's allocator counts its
// stores: the server restores no Worker from a startup snapshot, whatever the environment asks.
KJ_TEST("with WORKERD_ALL_AUTOGATES set, the server's autogates leave the startup snapshot off") {
  const char* before = getenv("WORKERD_ALL_AUTOGATES");
  const std::optional<std::string> previous =
      before == nullptr ? std::nullopt : std::optional<std::string>(before);
  KJ_ASSERT(setenv("WORKERD_ALL_AUTOGATES", "1", 1) == 0);
  initializeServerAutogates();
  KJ_EXPECT(util::Autogate::isEnabled(util::AutogateKey::WRAPPABLE_EXTERNAL_MEMORY));
  KJ_EXPECT(!util::Autogate::isEnabled(util::AutogateKey::STARTUP_SNAPSHOT));
  if (previous) {
    setenv("WORKERD_ALL_AUTOGATES", previous->c_str(), 1);
  } else {
    unsetenv("WORKERD_ALL_AUTOGATES");
  }
  util::Autogate::deinitAutogate();
}

// How far above the tenant limit a call that keeps allocating heap without returning to the host
// can get: the collection that finds the limit passed has seen at most what was allocated since the
// collection before it, which is the young generation's new space (one semi-space) and its new large
// object space (V8 sizes that like a semi-space); the termination then ends the loop at its next
// iteration. With the heap limit that IsolateLimits gives V8 (above 1 GiB), V8 sizes a semi-space
// at 32 MiB. "the young generation is the size the growth bound assumes" fails if a V8 change sizes
// it differently.
constexpr uint64_t SEMI_SPACE_BYTES = 32ull << 20;
constexpr uint64_t SYNCHRONOUS_GROWTH_BOUND = 2 * SEMI_SPACE_BYTES;

KJ_TEST("the young generation is the size the growth bound assumes") {
  initializeV8();
  for (uint32_t limitMiB: {32u, 128u}) {
    auto budget = std::make_shared<ResourceBudget>(1ull << 30, 4, 1);
    auto reservation = std::make_shared<ResourceReservation>(budget, limitMiB);
    auto limitsOwner = kj::refcounted<IsolateLimits>(10000, limitMiB, kj::str("\"workerId\":\"a/young\","), reservation, newGroup());
    auto& limits = *limitsOwner;
    // Two semi-spaces and a new large object space of the same size.
    KJ_EXPECT(limits.getCreateParams().constraints.max_young_generation_size_in_bytes() ==
            3 * SEMI_SPACE_BYTES,
        limitMiB, limits.getCreateParams().constraints.max_young_generation_size_in_bytes());
  }
}

void setGlobal(v8::Local<v8::Context> context, const char* name, v8::Local<v8::Value> value) {
  auto* isolate = v8::Isolate::GetCurrent();
  KJ_ASSERT(context->Global()
                ->Set(context, v8::String::NewFromUtf8(isolate, name).ToLocalChecked(), value)
                .FromJust());
}

void synchronousGrowthComponent(kj::StringPtr code,
    bool ownedGrowth,
    uint32_t limitMiB = 32,
    ResourceBudget::ReclaimMode mode = ResourceBudget::ReclaimMode::NONE,
    bool boundHolds = true) {
  initializeV8();
  auto budget = std::make_shared<ResourceBudget>(1ull << 30, 4, 1, mode);
  auto reservation = std::make_shared<ResourceReservation>(budget, limitMiB);
  KJ_ASSERT(reservation->registerPreparation());
  auto limitsOwner = kj::refcounted<IsolateLimits>(
      10000, limitMiB, kj::str("\"workerId\":\"a/synchronous-growth\","), reservation, newGroup());
  auto& limits = *limitsOwner;
  auto* isolate = v8::Isolate::New(limits.group, limits.getCreateParams());
  KJ_DEFER(isolate->Dispose());
  customizeEntered(limits, isolate);
  v8::Locker locker(isolate);
  v8::Isolate::Scope entered(isolate);
  v8::HandleScope handles(isolate);
  auto context = v8::Context::New(isolate);
  v8::Context::Scope inContext(context);
  auto source =
      v8::String::NewFromUtf8(isolate, code.begin(), v8::NewStringType::kNormal, code.size())
          .ToLocalChecked();
  auto script = v8::Script::Compile(context, source).ToLocalChecked();
  struct Collections {
    unsigned all = 0;
    unsigned full = 0;
  } counted;
  auto countCollection = +[](v8::Isolate*, v8::GCType type, v8::GCCallbackFlags, void* data) {
    auto& counted = *static_cast<Collections*>(data);
    ++counted.all;
    if (type & v8::kGCTypeMarkSweepCompact) ++counted.full;
  };
  isolate->AddGCEpilogueCallback(countCollection, &counted);
  KJ_DEFER(isolate->RemoveGCEpilogueCallback(countCollection, &counted));
  auto& collections = counted.all;
  std::atomic<LimitCause> cause{LimitCause::NONE};
  CpuExecution execution(
      isolate, cause, limits.memoryState, limits.memory, 0, 10000, limitMiB, limits.identity);
  v8::TryCatch caught(isolate);
  auto result = script->Run(context);
  // The cause is recorded; the call was ended by termination, which JavaScript cannot catch, also
  // where the limit refused a commit of the pages of a resizable buffer or of a WebAssembly memory,
  // which fails with a RangeError or with -1.
  KJ_EXPECT(limits.memoryState->load() == LimitCause::MEMORY, unsigned(limits.memoryState->load()),
      unsigned(cause.load()), isolate->GetExternalMemory());
  KJ_EXPECT(collections > 0);
  KJ_EXPECT(result.IsEmpty(), collections, isolate->GetExternalMemory());
  KJ_EXPECT(caught.HasTerminated(), caught.HasCaught(), unsigned(cause.load()),
      unsigned(limits.memoryState->load()));
  fprintf(stdout, "SYNCHRONOUS_GROWTH limitMiB=%u peak=%llu bound=%llu collections=%u full=%u\n",
      limitMiB, static_cast<unsigned long long>(limits.memory->peakUsedBytes.load()),
      static_cast<unsigned long long>((uint64_t(limitMiB) << 20) + SYNCHRONOUS_GROWTH_BOUND),
      counted.all, counted.full);
  if (boundHolds) {
    KJ_EXPECT(limits.memory->peakUsedBytes.load() <=
            (uint64_t(limitMiB) << 20) + SYNCHRONOUS_GROWTH_BOUND,
        limitMiB, limits.memory->peakUsedBytes.load());
  }
  KJ_EXPECT(reservation->heap > 0, reservation->heap, reservation->otherExternal);
  if (ownedGrowth) {
    // The call grows a buffer whose pages the budget charges as they are committed: the owned
    // bytes never pass the limit, they went past half of it before a commit was refused, and the
    // process reservation holds exactly them.
    auto owned = limits.memory->external.load();
    KJ_EXPECT(owned <= (uint64_t(limitMiB) << 20), owned);
    KJ_EXPECT(owned > (uint64_t(limitMiB) << 19), owned);
    KJ_EXPECT(reservation->ownedExternal == owned, reservation->ownedExternal, owned);
  }
  caught.Reset();
  execution.finish();
}

KJ_TEST("retained heap growth ends near the tenant limit before a host boundary") {
  synchronousGrowthComponent(
      "globalThis.kept=[]; function step() { kept.push(new Array(4096).fill(7)); } while(true) step();",
      false);
}

// A loop that retains heap through builtins only and calls no JavaScript function, in a function
// and at the top level of a script, in a durable (NONE) and an ordinary (BACKGROUND) process. V8
// optimizes it on the stack; the optimized loop must still end at the memory limit's termination.
// 32,768 arrays of 4,096 elements are about 512 MiB, past every bound below.
constexpr kj::StringPtr RETAINING_FUNCTION =
    "(function() { const kept = [];"
    " for (let i = 0; i < 32768; i++) kept.push(new Array(4096).fill(7));"
    " return kept.length; })()"_kj;
constexpr kj::StringPtr RETAINING_TOP_LEVEL =
    "globalThis.kept = []; for (let i = 0; i < 32768; i++) kept.push(new Array(4096).fill(7));"_kj;

KJ_TEST("a builtin-only retaining loop in a function ends near a 32 MiB limit") {
  synchronousGrowthComponent(RETAINING_FUNCTION, false, 32, ResourceBudget::ReclaimMode::NONE);
}

KJ_TEST("a builtin-only retaining loop at the top level ends near a 32 MiB limit") {
  synchronousGrowthComponent(RETAINING_TOP_LEVEL, false, 32, ResourceBudget::ReclaimMode::BACKGROUND);
}

KJ_TEST("a builtin-only retaining loop in a function ends near a 128 MiB limit") {
  synchronousGrowthComponent(RETAINING_FUNCTION, false, 128, ResourceBudget::ReclaimMode::BACKGROUND);
}

KJ_TEST("a builtin-only retaining loop at the top level ends near a 128 MiB limit") {
  synchronousGrowthComponent(RETAINING_TOP_LEVEL, false, 128, ResourceBudget::ReclaimMode::NONE);
}

// The bound above assumes that what a loop allocates passes through the young generation. Objects
// whose allocation site V8 has pretenured are allocated in the old generation, which a scavenge
// does not need to examine; when a loop allocates nothing else, only V8's own old-generation
// limit brings the next collection. This case measures how far such loops get past the limit
// today (SYNCHRONOUS_GROWTH lines); it asserts only that the call ends as MEMORY. The first loop
// also grows its array (young allocation), the second stores into an array allocated up front.
KJ_TEST("a retaining loop of pretenured objects ends as MEMORY (old-generation overshoot reading)") {
  for (uint32_t limitMiB: {32u, 128u}) {
    synchronousGrowthComponent("(function() { const kept = [];"
                               " for (let i = 0; i < 100000000; i++) kept.push({a: i, b: [i, i, i, i]});"
                               " return kept.length; })()",
        false, limitMiB, ResourceBudget::ReclaimMode::NONE, false);
    synchronousGrowthComponent("(function() { const kept = new Array(4000000).fill(0);"
                               " for (let i = 0; i < kept.length; i++)"
                               " kept[i] = {a: i, b: i, c: i, d: i, e: i, f: i, g: i, h: i};"
                               " return kept.length; })()",
        false, limitMiB, ResourceBudget::ReclaimMode::NONE, false);
  }
}

// Runs `code` under a CPU limit of `cpuMs` and expects the limit's termination to end it.
void expectCpuLimitEnds(kj::StringPtr label, kj::StringPtr code, uint32_t cpuMs) {
  initializeV8();
  auto limitsOwner = kj::refcounted<IsolateLimits>(
      cpuMs, 128, kj::str("\"workerId\":\"a/optimized-loop\","), nullptr, newGroup());
  auto& limits = *limitsOwner;
  auto* isolate = v8::Isolate::New(limits.group, limits.getCreateParams());
  KJ_DEFER(isolate->Dispose());
  customizeEntered(limits, isolate);
  v8::Locker locker(isolate);
  v8::Isolate::Scope entered(isolate);
  v8::HandleScope handles(isolate);
  auto context = v8::Context::New(isolate);
  v8::Context::Scope inContext(context);
  auto source =
      v8::String::NewFromUtf8(isolate, code.begin(), v8::NewStringType::kNormal, code.size())
          .ToLocalChecked();
  auto script = v8::Script::Compile(context, source).ToLocalChecked();
  std::atomic<LimitCause> cause{LimitCause::NONE};
  CpuExecution execution(
      isolate, cause, limits.memoryState, limits.memory, 0, cpuMs, 128, limits.identity);
  v8::TryCatch caught(isolate);
  auto started = std::chrono::steady_clock::now();
  auto result = script->Run(context);
  auto elapsedMs = std::chrono::duration_cast<std::chrono::milliseconds>(
      std::chrono::steady_clock::now() - started)
                       .count();
  fprintf(stdout, "OPTIMIZED_LOOP_CPU case=%s elapsedMs=%lld\n", label.cStr(),
      static_cast<long long>(elapsedMs));
  KJ_EXPECT(result.IsEmpty() && caught.HasTerminated(), label, elapsedMs);
  KJ_EXPECT(cause.load() == LimitCause::CPU, label, unsigned(cause.load()), elapsedMs);
  caught.Reset();
  execution.finish();
}

// A loop that calls no JavaScript function and retains nothing, under a CPU limit long enough for
// V8 to optimize it on the stack: the limit's termination must end the optimized loop, long before
// the loop's own end (seconds).
KJ_TEST("a CPU limit ends an optimized loop that allocates arrays without keeping them") {
  expectCpuLimitEnds("allocating"_kj,
      "(function() { let last; for (let i = 0; i < 4000000; i++) last = new Array(4096).fill(7);"
      " return last.length; })()"_kj,
      500);
}

// Three loops with a small constant iteration count inside each other, with a cheap body, run as
// optimized code after 2,000 short calls: the CPU limit's termination must end the nest, which
// runs for about 20 seconds without it. (The warm-up counts calls: outside a request,
// Date.now() is always 0.)
KJ_TEST("a CPU limit ends an optimized nest of short loops") {
  expectCpuLimitEnds("smallNest"_kj, R"(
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
        }
      }
      return sum;
    }
    for (let n = 0; n < 2000; n++) smallNest(20);
    smallNest(2600);
  )"_kj,
      1000);
}

// The same nest in WebAssembly, run as optimized code after 2,000 short calls (which make V8
// compile it with its optimizing compiler); it runs for about 20 seconds when nothing ends it. The
// module:
// (module
//   (memory (export "memory") 1)
//   (func (export "nest") (param $lim i32) (result i32) (local $i i32) (local $j i32)
//       (local $k i32) (local $sum i32)
//     ;; Each loop, in the form whose iteration count V8 computes (the header's branch stays in
//     ;; the loop when its condition holds):
//     ;; (block (loop (if (i32.lt_s $x 4999) (then (br_if 2 (i32.gt_s $x $lim))
//     ;;   ...body... (local.set $x (i32.add $x 1)) (br 1)))))
//     ;; $i's body: $j = 0, $j's loop. $j's body: $k = 0, $k's loop, then
//     ;; (i32.store (i32.const 0) (i32.add (i32.mul $i 5000) $j)). $k's body: $sum += $k.
//     (local.get $sum)))
KJ_TEST("a CPU limit ends an optimized WebAssembly nest of short loops") {
  expectCpuLimitEnds("wasmNest"_kj, R"(
    const nest = new WebAssembly.Instance(new WebAssembly.Module(new Uint8Array([
    0, 97, 115, 109, 1, 0, 0, 0, 1, 6, 1, 96, 1, 127, 1, 127, 3, 2, 1, 0, 5, 3, 1, 0, 1, 7, 17, 2,
    4, 110, 101, 115, 116, 0, 0, 6, 109, 101, 109, 111, 114, 121, 2, 0, 10, 131, 1, 1, 128, 1, 1, 4,
    127, 2, 64, 3, 64, 32, 1, 65, 135, 39, 72, 4, 64, 32, 1, 32, 0, 74, 13, 2, 65, 0, 33, 2, 2, 64,
    3, 64, 32, 2, 65, 135, 39, 72, 4, 64, 32, 2, 32, 0, 74, 13, 2, 65, 0, 33, 3, 2, 64, 3, 64, 32,
    3, 65, 135, 39, 72, 4, 64, 32, 3, 32, 0, 74, 13, 2, 32, 4, 32, 3, 106, 33, 4, 32, 3, 65, 1, 106,
    33, 3, 12, 1, 11, 11, 11, 65, 0, 32, 1, 65, 136, 39, 108, 32, 2, 106, 54, 2, 0, 32, 2, 65, 1,
    106, 33, 2, 12, 1, 11, 11, 11, 32, 1, 65, 1, 106, 33, 1, 12, 1, 11, 11, 11, 32, 4, 11
    ]))).exports.nest;
    for (let n = 0; n < 2000; n++) nest(20);
    nest(2600);
  )"_kj,
      1000);
}

// MemoryBudget::ResizablePages, the page allocator V8 takes a resizable buffer's pages from:
// reserving charges nothing, a commit at the end of the accessible prefix charges what it adds
// or is refused, decommitting the end of the prefix returns its charge, freeing returns the rest.
KJ_TEST("the budget's page allocator charges committed pages and returns them") {
  initializeV8();
  auto budget = std::make_shared<ResourceBudget>(1ull << 30, 4, 1);
  auto reservation = std::make_shared<ResourceReservation>(budget, 32);
  KJ_ASSERT(reservation->registerPreparation());
  auto state = std::make_shared<std::atomic<LimitCause>>(LimitCause::NONE);
  MemoryBudget memory(32, state, reservation, newGroup());
  auto& pages = *memory.GetPageAllocator();
  constexpr uint64_t MiB = 1ull << 20;
  auto* region = static_cast<uint8_t*>(pages.AllocatePages(
      nullptr, 64 * MiB, pages.AllocatePageSize(), v8::PageAllocator::kNoAccess));
  KJ_ASSERT(region != nullptr);
  KJ_EXPECT(memory.external.load() == 0);
  KJ_EXPECT(pages.SetPermissions(region, 16 * MiB, v8::PageAllocator::kReadWrite));
  KJ_EXPECT(memory.external.load() == 16 * MiB, memory.external.load());
  KJ_EXPECT(reservation->ownedExternal == 16 * MiB, reservation->ownedExternal);
  // Committing the same prefix again charges nothing.
  KJ_EXPECT(pages.SetPermissions(region, 16 * MiB, v8::PageAllocator::kReadWrite));
  KJ_EXPECT(memory.external.load() == 16 * MiB, memory.external.load());
  // Past the limit the commit is refused, the pages stay inaccessible, and the refused size
  // waits for the next collection as a refused allocation does.
  KJ_EXPECT(!pages.SetPermissions(region, 40 * MiB, v8::PageAllocator::kReadWrite));
  KJ_EXPECT(memory.external.load() == 16 * MiB, memory.external.load());
  KJ_EXPECT(memory.refusedSize.load() == 24 * MiB, memory.refusedSize.load());
  KJ_EXPECT(state->load() == LimitCause::NONE);
  // Decommitting the end of the prefix returns its charge, through either call V8 uses.
  KJ_EXPECT(pages.SetPermissions(region + 12 * MiB, 4 * MiB, v8::PageAllocator::kNoAccess));
  KJ_EXPECT(memory.external.load() == 12 * MiB, memory.external.load());
  KJ_EXPECT(pages.DecommitPages(region + 8 * MiB, 4 * MiB));
  KJ_EXPECT(memory.external.load() == 8 * MiB, memory.external.load());
  KJ_EXPECT(pages.FreePages(region, 64 * MiB));
  KJ_EXPECT(memory.external.load() == 0, memory.external.load());
  KJ_EXPECT(reservation->ownedExternal == 0, reservation->ownedExternal);
}

// A commit is charged for what it adds to the accessible prefix whichever call makes it, and a
// commit that starts past the end of the prefix is refused: it would make pages accessible that
// no charge describes.
KJ_TEST("the budget's page allocator charges a recommit and refuses a commit past the prefix") {
  initializeV8();
  auto budget = std::make_shared<ResourceBudget>(1ull << 30, 4, 1);
  auto reservation = std::make_shared<ResourceReservation>(budget, 32);
  KJ_ASSERT(reservation->registerPreparation());
  auto state = std::make_shared<std::atomic<LimitCause>>(LimitCause::NONE);
  MemoryBudget memory(32, state, reservation, newGroup());
  auto& pages = *memory.GetPageAllocator();
  constexpr uint64_t MiB = 1ull << 20;
  auto* region = static_cast<uint8_t*>(pages.AllocatePages(
      nullptr, 64 * MiB, pages.AllocatePageSize(), v8::PageAllocator::kNoAccess));
  KJ_ASSERT(region != nullptr);
  KJ_EXPECT(pages.SetPermissions(region, 8 * MiB, v8::PageAllocator::kReadWrite));
  KJ_EXPECT(pages.DecommitPages(region + 4 * MiB, 4 * MiB));
  KJ_EXPECT(memory.external.load() == 4 * MiB, memory.external.load());
  // RecommitPages at the end of the prefix is charged as SetPermissions is. V8's contract lets it
  // make pages accessible (v8-platform.h; on Windows it commits them), though on Linux it only
  // undoes a discard and leaves these pages inaccessible, so the test does not touch them.
  KJ_EXPECT(pages.RecommitPages(region + 4 * MiB, 4 * MiB, v8::PageAllocator::kReadWrite));
  KJ_EXPECT(memory.external.load() == 8 * MiB, memory.external.load());
  // Past the end of the prefix, through either call: refused, nothing charged, nothing waits
  // for a collection.
  KJ_EXPECT(!pages.SetPermissions(region + 16 * MiB, 4 * MiB, v8::PageAllocator::kReadWrite));
  KJ_EXPECT(!pages.RecommitPages(region + 16 * MiB, 4 * MiB, v8::PageAllocator::kReadWrite));
  KJ_EXPECT(memory.external.load() == 8 * MiB, memory.external.load());
  KJ_EXPECT(memory.refusedSize.load() == 0, memory.refusedSize.load());
  // Inside the prefix nothing more is charged.
  KJ_EXPECT(pages.SetPermissions(region, 4 * MiB, v8::PageAllocator::kReadWrite));
  KJ_EXPECT(memory.external.load() == 8 * MiB, memory.external.load());
  KJ_EXPECT(pages.FreePages(region, 64 * MiB));
  KJ_EXPECT(memory.external.load() == 0, memory.external.load());
  KJ_EXPECT(reservation->ownedExternal == 0, reservation->ownedExternal);
}

// Two commits of one region at once, the first refused by the limit: the region's charge is
// still its accessible prefix. The first commit is held after it has decided what it adds and
// before it charges it; the second runs meanwhile, or waits for the first if commits of a region
// are serialized. Before they were, the first extended the prefix ahead of its charge, the
// second found its pages inside that prefix and committed them uncharged, and the first's
// refusal then shortened the prefix again.
KJ_TEST("two commits of one region at once leave its charge equal to its accessible prefix") {
  initializeV8();
  auto budget = std::make_shared<ResourceBudget>(1ull << 30, 4, 1);
  auto reservation = std::make_shared<ResourceReservation>(budget, 32);
  KJ_ASSERT(reservation->registerPreparation());
  auto state = std::make_shared<std::atomic<LimitCause>>(LimitCause::NONE);
  MemoryBudget memory(32, state, reservation, newGroup());
  auto& pages = *memory.GetPageAllocator();
  constexpr uint64_t MiB = 1ull << 20;
  const size_t page = pages.AllocatePageSize();
  // 20 MiB of another region leave 12 MiB under the limit: the first commit's 24 MiB do not fit,
  // the second's 8 MiB do.
  auto* other = static_cast<uint8_t*>(
      pages.AllocatePages(nullptr, 20 * MiB, page, v8::PageAllocator::kReadWrite));
  KJ_ASSERT(other != nullptr);
  auto* region = static_cast<uint8_t*>(
      pages.AllocatePages(nullptr, 64 * MiB, page, v8::PageAllocator::kNoAccess));
  KJ_ASSERT(region != nullptr);
  std::atomic<std::thread::id> firstThread;
  std::atomic<bool> firstHeld{false}, secondDone{false};
  MemoryBudget::ResizablePages::beforeChargeForTest = [&] {
    if (std::this_thread::get_id() != firstThread.load()) return;
    firstHeld = true;
    auto until = std::chrono::steady_clock::now() + std::chrono::milliseconds(300);
    while (!secondDone && std::chrono::steady_clock::now() < until) {
      std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
  };
  KJ_DEFER(MemoryBudget::ResizablePages::beforeChargeForTest = nullptr);
  bool firstCommitted = true, secondCommitted = false;
  std::thread first([&] {
    firstThread = std::this_thread::get_id();
    firstCommitted = pages.SetPermissions(region, 24 * MiB, v8::PageAllocator::kReadWrite);
  });
  while (!firstHeld) std::this_thread::sleep_for(std::chrono::milliseconds(1));
  std::thread second([&] {
    secondCommitted = pages.SetPermissions(region, 8 * MiB, v8::PageAllocator::kReadWrite);
    secondDone = true;
  });
  first.join();
  second.join();
  KJ_EXPECT(!firstCommitted);
  KJ_EXPECT(secondCommitted);
  KJ_EXPECT(memory.external.load() == 28 * MiB, memory.external.load());
  KJ_EXPECT(reservation->ownedExternal == 28 * MiB, reservation->ownedExternal);
  region[8 * MiB - 1] = 1;
  KJ_EXPECT(pages.FreePages(region, 64 * MiB));
  KJ_EXPECT(pages.FreePages(other, 20 * MiB));
  KJ_EXPECT(memory.external.load() == 0, memory.external.load());
  KJ_EXPECT(reservation->ownedExternal == 0, reservation->ownedExternal);
}

// A region is charged for its accessible prefix, not for the calls that made it accessible: two
// commits of the same pages, by SetPermissions or RecommitPages in either order, charge them once,
// at the start of a region and again after the end of its prefix was decommitted.
KJ_TEST("pages committed twice by SetPermissions and RecommitPages in any order are charged once") {
  initializeV8();
  auto budget = std::make_shared<ResourceBudget>(1ull << 30, 4, 1);
  auto reservation = std::make_shared<ResourceReservation>(budget, 32);
  KJ_ASSERT(reservation->registerPreparation());
  auto state = std::make_shared<std::atomic<LimitCause>>(LimitCause::NONE);
  MemoryBudget memory(32, state, reservation, newGroup());
  auto& pages = *memory.GetPageAllocator();
  constexpr uint64_t MiB = 1ull << 20;
  using Commit = bool (*)(v8::PageAllocator&, uint8_t*, size_t);
  Commit set = [](v8::PageAllocator& pages, uint8_t* at, size_t length) {
    return pages.SetPermissions(at, length, v8::PageAllocator::kReadWrite);
  };
  Commit recommit = [](v8::PageAllocator& pages, uint8_t* at, size_t length) {
    return pages.RecommitPages(at, length, v8::PageAllocator::kReadWrite);
  };
  struct Order {
    const char* name;
    Commit first;
    Commit second;
  };
  for (auto order: {Order{"set, set", set, set}, Order{"set, recommit", set, recommit},
           Order{"recommit, set", recommit, set}, Order{"recommit, recommit", recommit, recommit}}) {
    auto* region = static_cast<uint8_t*>(pages.AllocatePages(
        nullptr, 16 * MiB, pages.AllocatePageSize(), v8::PageAllocator::kNoAccess));
    KJ_ASSERT(region != nullptr);
    KJ_EXPECT(order.first(pages, region, 8 * MiB), order.name);
    KJ_EXPECT(order.second(pages, region, 8 * MiB), order.name);
    KJ_EXPECT(memory.external.load() == 8 * MiB, order.name, memory.external.load());
    KJ_EXPECT(pages.DecommitPages(region + 4 * MiB, 4 * MiB), order.name);
    KJ_EXPECT(memory.external.load() == 4 * MiB, order.name, memory.external.load());
    KJ_EXPECT(order.first(pages, region + 4 * MiB, 4 * MiB), order.name);
    KJ_EXPECT(order.second(pages, region + 4 * MiB, 4 * MiB), order.name);
    KJ_EXPECT(memory.external.load() == 8 * MiB, order.name, memory.external.load());
    KJ_EXPECT(reservation->ownedExternal == 8 * MiB, order.name, reservation->ownedExternal);
    KJ_EXPECT(pages.FreePages(region, 16 * MiB), order.name);
    KJ_EXPECT(memory.external.load() == 0, order.name, memory.external.load());
  }
  KJ_EXPECT(reservation->ownedExternal == 0, reservation->ownedExternal);
}

// ResizablePages defines every virtual function of V8's PageAllocator, so none falls back to a
// default of the base class that bypasses the charge. page-allocator-virtuals.inc lists the
// virtual functions V8's header declares (generated from it by page-allocator-virtuals.awk); a
// V8 that adds one fails here until ResizablePages defines it and lists it in ENTRY_POINTS.
KJ_TEST("the budget's page allocator defines each virtual function of V8's PageAllocator") {
  constexpr const char* DECLARED[] = {
#include "workerd/threaded/page-allocator-virtuals.inc"
  };
  auto sorted = [](auto begin, auto end) {
    std::vector<std::string> names(begin, end);
    std::sort(names.begin(), names.end());
    return names;
  };
  auto declared = sorted(std::begin(DECLARED), std::end(DECLARED));
  auto defined = sorted(std::begin(MemoryBudget::ResizablePages::ENTRY_POINTS),
      std::end(MemoryBudget::ResizablePages::ENTRY_POINTS));
  auto joined = [](const std::vector<std::string>& names) {
    std::string text;
    for (auto& name: names) text += name + " ";
    return text;
  };
  KJ_EXPECT(declared.size() >= 10, declared.size());
  KJ_EXPECT(declared == defined, joined(declared).c_str(), joined(defined).c_str());
}

// page-allocator-virtuals.awk reads each form of declaration in its fixture: after an attribute
// or a macro, a return type on its own line, overloads, bodies, default arguments with braces,
// two on one line; it skips comments, nested classes, the destructor, other classes. The
// refused inputs (page-allocator-virtuals-refused.txt) each made it fail, or this would not build.
#include "workerd/threaded/page-allocator-virtuals-refused.inc"
KJ_TEST("page-allocator-virtuals.awk reads each form of declaration") {
  constexpr const char* READ[] = {
#include "workerd/threaded/page-allocator-virtuals-fixture.inc"
  };
  std::vector<std::string> read(std::begin(READ), std::end(READ));
  std::vector<std::string> expected = {"Plain", "AfterMacro", "AfterAttribute",
    "ReturnTypeOnItsOwnLine", "Overloaded", "Overloaded", "WithBody", "BracedDefault", "Private",
    "First", "SecondOnTheSameLine"};
  std::string text;
  for (auto& name: read) text += name + " ";
  KJ_EXPECT(read == expected, text.c_str());
}

// Each call that makes an ArrayBuffer backing store in the code built into coworkerd-threaded is
// one that backing-store-sites.txt lists under where its memory comes from: the isolate's memory
// count leaves out memory a store takes from anywhere but the budget's allocators. The list is
// compared at build time, with every C, C++ and Rust file of the binary (V8's aside) read by
// backing-store-sites.awk; this would not build if the calls differed, if a call made a store from
// a length in a form that does not return the allocator's refusal, if the script misread a form of
// call in its fixture, or if it accepted an input of backing-store-sites-refused.txt.
#include "workerd/threaded/backing-store-sites-refused.inc"
KJ_TEST("each call that makes a backing store is one the list names") {
  constexpr const char* SITES[] = {
#include "workerd/threaded/backing-store-sites.inc"
  };
  constexpr const char* FIXTURE[] = {
#include "workerd/threaded/backing-store-sites-fixture.inc"
  };
  // The wrap of an array for JavaScript: the call that takes memory it did not allocate.
  size_t wraps = 0;
  for (auto site: SITES) {
    if (std::string(site).starts_with("src/workerd/jsg/value.h v8::ArrayBuffer::NewBackingStore(begin,")) {
      wraps++;
    }
  }
  KJ_EXPECT(wraps == 1, wraps);
  KJ_EXPECT(std::size(FIXTURE) == 10, std::size(FIXTURE));
}

// The runtime can hold a buffer past its isolate (a backing store kept by native code). Its pages
// are freed when the last reference goes, on any thread; the budget and the isolate group's
// sandbox stay alive until then, and the charge returns to the process reservation.
KJ_TEST("a resizable buffer kept past its isolate returns its charge when freed on another thread") {
  initializeV8();
  auto budget = std::make_shared<ResourceBudget>(1ull << 30, 4, 1);
  auto reservation = std::make_shared<ResourceReservation>(budget, 32);
  KJ_ASSERT(reservation->registerPreparation());
  std::shared_ptr<v8::BackingStore> kept;
  std::weak_ptr<MemoryBudget> memory;
  {
    auto limitsOwner = kj::refcounted<IsolateLimits>(
        10000, 32, kj::str("\"workerId\":\"a/kept-buffer\","), reservation, newGroup());
    auto& limits = *limitsOwner;
    memory = limits.memory;
    auto* isolate = v8::Isolate::New(limits.group, limits.getCreateParams());
    customizeEntered(limits, isolate);
    {
      v8::Locker locker(isolate);
      v8::Isolate::Scope entered(isolate);
      v8::HandleScope handles(isolate);
      auto context = v8::Context::New(isolate);
      v8::Context::Scope inContext(context);
      auto source = v8::String::NewFromUtf8Literal(isolate,
          "const kept = new ArrayBuffer(0, {maxByteLength: 64*1024*1024});"
          "kept.resize(8*1024*1024); kept");
      auto result =
          v8::Script::Compile(context, source).ToLocalChecked()->Run(context).ToLocalChecked();
      kept = result.As<v8::ArrayBuffer>()->GetBackingStore();
      KJ_EXPECT(reservation->ownedExternal == (8ull << 20), reservation->ownedExternal);
    }
    isolate->Dispose();
  }
  KJ_EXPECT(!memory.expired());
  KJ_EXPECT(reservation->ownedExternal == (8ull << 20), reservation->ownedExternal);
  std::thread([&] { kept.reset(); }).join();
  KJ_EXPECT(memory.expired());
  KJ_EXPECT(reservation->ownedExternal == 0, reservation->ownedExternal);
}

// V8 frees buffers on its sweeper threads while the isolate's thread commits pages of others:
// commits, decommits and frees from several threads at once leave no charge behind. (A build
// with ThreadSanitizer checks the region table's lock here.)
KJ_TEST("page commits and frees from several threads keep the charge exact") {
  initializeV8();
  auto budget = std::make_shared<ResourceBudget>(1ull << 30, 4, 1);
  auto reservation = std::make_shared<ResourceReservation>(budget, 128);
  KJ_ASSERT(reservation->registerPreparation());
  auto state = std::make_shared<std::atomic<LimitCause>>(LimitCause::NONE);
  MemoryBudget memory(128, state, reservation, newGroup());
  auto& pages = *memory.GetPageAllocator();
  const size_t page = pages.AllocatePageSize();
  std::atomic<unsigned> failures{0};
  std::barrier start(4);
  std::vector<std::thread> threads;
  for (int thread = 0; thread < 4; thread++) {
    threads.emplace_back([&] {
      start.arrive_and_wait();
      for (int round = 0; round < 500; round++) {
        auto* region = static_cast<uint8_t*>(
            pages.AllocatePages(nullptr, 16 * page, page, v8::PageAllocator::kNoAccess));
        if (region == nullptr) {
          failures++;
          continue;
        }
        bool done = pages.SetPermissions(region, 4 * page, v8::PageAllocator::kReadWrite) &&
            pages.SetPermissions(region, 8 * page, v8::PageAllocator::kReadWrite) &&
            pages.SetPermissions(region + 6 * page, 2 * page, v8::PageAllocator::kNoAccess) &&
            pages.DecommitPages(region + 4 * page, 2 * page) &&
            pages.SetPermissions(region, 12 * page, v8::PageAllocator::kReadWrite) &&
            pages.FreePages(region, 16 * page);
        if (!done) failures++;
      }
    });
  }
  for (auto& thread: threads) thread.join();
  KJ_EXPECT(failures.load() == 0, failures.load());
  KJ_EXPECT(memory.external.load() == 0, memory.external.load());
  KJ_EXPECT(reservation->ownedExternal == 0, reservation->ownedExternal);
}

// A resizable buffer's pages are charged when they are committed: a loop that grows one past
// the limit ends at the commit that would pass it (the call ends by termination as MEMORY),
// whether it only resizes, allocates between resizes without calling a function, or calls a
// function per step. Before, no commit was charged: the loop that only resizes reached the
// buffer's 256 MiB maximum without a collection, and the others reached it unless a collection
// happened to look.
KJ_TEST("a loop that only resizes a buffer ends at a 32 MiB limit") {
  synchronousGrowthComponent("globalThis.kept=new ArrayBuffer(0,{maxByteLength:256*1024*1024});"
                             "for(let i=1;i<=256;i++) kept.resize(i*1024*1024);",
      true, 32, ResourceBudget::ReclaimMode::NONE, true);
}

KJ_TEST("a builtin-only loop of resizes and allocations ends at a 32 MiB limit") {
  synchronousGrowthComponent(
      "globalThis.kept=new ArrayBuffer(0,{maxByteLength:256*1024*1024});"
      "for(let i=1;i<=256;i++) {"
      " kept.resize(i*1024*1024); globalThis.churn=new Array(128*1024).fill(7); }",
      true, 32, ResourceBudget::ReclaimMode::NONE, true);
}

KJ_TEST("resizable growth with a function call per step ends at a 32 MiB limit") {
  synchronousGrowthComponent(
      "globalThis.kept=new ArrayBuffer(0,{maxByteLength:64*1024*1024});"
      "function step(i) { kept.resize(i*1024*1024); globalThis.churn=new Array(128*1024).fill(7); }"
      "for(let i=1;i<=64;i++) step(i);",
      true, 32, ResourceBudget::ReclaimMode::NONE, true);
}

KJ_TEST("a growable SharedArrayBuffer is charged as it grows") {
  synchronousGrowthComponent(
      "globalThis.kept=new SharedArrayBuffer(0,{maxByteLength:256*1024*1024});"
      "for(let i=1;i<=256;i++) kept.grow(i*1024*1024);",
      true, 32, ResourceBudget::ReclaimMode::NONE, true);
}

// The process reservation sees a resizable buffer's bytes as soon as the call returns, exactly
// once, without a settled observation (before, they waited for one, as bytes of another owner).
KJ_TEST("a 16 MiB resizable buffer under a 128 MiB limit is charged exactly at the host boundary") {
  initializeV8();
  auto budget = std::make_shared<ResourceBudget>(1ull << 30, 4, 1);
  auto reservation = std::make_shared<ResourceReservation>(budget, 128);
  KJ_ASSERT(reservation->registerPreparation());
  auto limitsOwner = kj::refcounted<IsolateLimits>(
      10000, 128, kj::str("\"workerId\":\"a/resizable-exact\","), reservation, newGroup());
  auto& limits = *limitsOwner;
  auto* isolate = v8::Isolate::New(limits.group, limits.getCreateParams());
  KJ_DEFER(isolate->Dispose());
  customizeEntered(limits, isolate);
  v8::Locker locker(isolate);
  v8::Isolate::Scope entered(isolate);
  v8::HandleScope handles(isolate);
  auto context = v8::Context::New(isolate);
  v8::Context::Scope inContext(context);
  auto source = v8::String::NewFromUtf8Literal(isolate,
      "globalThis.kept=new ArrayBuffer(0,{maxByteLength:64*1024*1024}); kept.resize(16*1024*1024);");
  auto script = v8::Script::Compile(context, source).ToLocalChecked();
  std::atomic<LimitCause> cause{LimitCause::NONE};
  CpuExecution execution(
      isolate, cause, limits.memoryState, limits.memory, 0, 10000, 128, limits.identity);
  KJ_ASSERT(!script->Run(context).IsEmpty());
  execution.finish();
  KJ_EXPECT(limits.memoryState->load() == LimitCause::NONE);
  KJ_EXPECT(limits.memory->external.load() == (16ull << 20), limits.memory->external.load());
  KJ_EXPECT(reservation->ownedExternal == (16ull << 20), reservation->ownedExternal);
  KJ_EXPECT(reservation->otherExternal == 0, reservation->otherExternal);
}

// External strings (a module's source is one) are not in V8's external memory, and the process
// reservation charges module source separately. The other external memory is V8's external memory
// less the ArrayBuffers its collector sweeps: here the embedder's 1 MiB, neither the string nor
// the 16 MiB buffer, which `external` holds.
KJ_TEST("an external string is not charged to the process twice") {
  initializeV8();
  auto budget = std::make_shared<ResourceBudget>(1ull << 30, 4, 1);
  auto reservation = std::make_shared<ResourceReservation>(budget, 128);
  KJ_ASSERT(reservation->registerPreparation());
  auto limitsOwner = kj::refcounted<IsolateLimits>(
      10000, 128, kj::str("\"workerId\":\"a/external-string\","), reservation, newGroup());
  auto& limits = *limitsOwner;
  auto* isolate = v8::Isolate::New(limits.group, limits.getCreateParams());
  KJ_DEFER(isolate->Dispose());
  customizeEntered(limits, isolate);
  v8::Locker locker(isolate);
  v8::Isolate::Scope entered(isolate);
  v8::HandleScope handles(isolate);
  auto context = v8::Context::New(isolate);
  v8::Context::Scope inContext(context);
  struct Source final: v8::String::ExternalOneByteStringResource {
    std::string bytes = std::string(2 << 20, 'x');
    const char* data() const override {
      return bytes.data();
    }
    size_t length() const override {
      return bytes.size();
    }
  };
  setGlobal(context, "source",
      v8::String::NewExternalOneByte(isolate, new Source).ToLocalChecked());
  setGlobal(context, "owned", v8::ArrayBuffer::New(isolate, 16ull << 20));
  v8::ExternalMemoryAccounter accounter;
  accounter.Increase(isolate, 1ull << 20);
  KJ_DEFER(accounter.Decrease(isolate, 1ull << 20));
  limits.memory->observe();
  v8::HeapStatistics stats;
  isolate->GetHeapStatistics(&stats);
  KJ_EXPECT(stats.external_memory() >= (18ull << 20), stats.external_memory());
  KJ_EXPECT(reservation->ownedExternal == (16ull << 20), reservation->ownedExternal);
  KJ_EXPECT(reservation->otherExternal == limits.memory->otherExternal(),
      reservation->otherExternal, limits.memory->otherExternal());
  KJ_EXPECT(reservation->otherExternal >= (1ull << 20), reservation->otherExternal);
  KJ_EXPECT(reservation->otherExternal < (1ull << 20) + (256ull << 10), reservation->otherExternal);
}

// The Worker's module registry: one of the two that its compatibility settings select.

// One way a Worker's compatibility settings select its module registry: a date on each side of the
// date the new registry is the default from, the new registry asked for on an earlier date, and
// the legacy registry asked for on a later one.
struct RegistrySelection {
  kj::StringPtr date;
  kj::StringPtr flag;
  bool newRegistry;
};
constexpr RegistrySelection REGISTRY_SELECTIONS[] = {
  {"2026-11-16"_kj, ""_kj, false},
  {"2026-11-17"_kj, ""_kj, true},
  {"2026-11-01"_kj, "new_module_registry"_kj, true},
  {"2026-12-01"_kj, "legacy_module_registry"_kj, false},
};

// The descriptor fields of a selection, with `more` compatibility flags.
kj::String compatibilityFields(
    const RegistrySelection& selection, kj::ArrayPtr<const kj::StringPtr> more = nullptr) {
  kj::Vector<kj::String> flags;
  if (selection.flag.size() != 0) flags.add(kj::str("\"", selection.flag, "\""));
  for (auto flag: more) flags.add(kj::str("\"", flag, "\""));
  return kj::str(R"("compatibilityDate":")", selection.date, R"(","compatibilityFlags":[)",
      kj::strArray(flags, ","), "],");
}

// The text the main modules below answer with first: which registry loaded them.
constexpr auto REGISTRY_PROBE =
    "const registry = import.meta.url === undefined ? 'legacy' : 'new';\n"_kj;
kj::StringPtr registryName(const RegistrySelection& selection) {
  return selection.newRegistry ? "new"_kj : "legacy"_kj;
}

// Loads `source` as a Worker's one module with a 128 MiB limit, on the registry `selection` selects.
kj::Maybe<kj::Exception> loadModule(ThreadedServer& server, Slot& slot, kj::StringPtr source,
    const RegistrySelection& selection = REGISTRY_SELECTIONS[0]) {
  JsonDoc descriptor(kj::str(R"({"workerId":"test/source","versionId":"v1",
      "mainModule":"index.js",)", compatibilityFields(selection), R"("memoryLimitMiB":128,"contentHash":")",
      digest(source.asBytes()).c_str(), "\"}"));
  slot.reservation = std::make_shared<ResourceReservation>(server.resources, 128);
  KJ_REQUIRE(slot.reservation->registerPreparation());
  return kj::runCatchingExceptions(
      [&] { slot.worker = server.compile(slot, descriptor.get(), source); });
}

KJ_TEST("empty stateless drains release the event asynchronously without observing a lease") {
  ThreadedServer server{1, "", "", -1, {}, {}, &initializeV8()};
  ThreadState state;
  auto slot = std::make_shared<Slot>();
  KJ_REQUIRE(loadModule(server, *slot, "export default {};"_kj) == kj::none);
  auto& wait = state.io.waitScope;

  enum class Case { EMPTY, SOCKET, LATE, BUSY, ABORT, ABORT_EARLY };
  for (auto kind: {Case::EMPTY, Case::SOCKET, Case::LATE, Case::BUSY, Case::ABORT, Case::ABORT_EARLY}) {
    uint subscriptions = 0;
    bool released = false;
    bool canceled = false;
    Measurement measurement;
    OpenResponse response(measurement);
    measurement.requestLeaseEnded = [&]() -> kj::Promise<void> {
      ++subscriptions;
      return kj::NEVER_DONE;
    };
    kj::TaskSet background(state.errors);
    auto context = kj::refcounted<IoContext>(state.context,
        kj::atomicAddRef(*KJ_REQUIRE_NONNULL(slot->worker)), kj::none,
        kj::heap<RequestLimits>(*slot, measurement, state.timer, kj::str("\"workerId\":\"test/source\",")));
    auto request = kj::heap<IoContext::IncomingRequest>(kj::mv(context),
        kj::rc<Channels>(state, server, slot, "{}"_kj),
        kj::refcounted<RequestObserver>().attachToThisReference(kj::defer([&] { released = true; })),
        kj::none, kj::none);
    request->delivered();
    auto& active = request->getContext();
    auto work = kj::newPromiseAndFulfiller<void>();
    if (kind == Case::BUSY || kind == Case::ABORT) {
      active.addWaitUntil(kj::mv(work.promise).attach(kj::defer([&] { canceled = true; })));
    }
    if (kind == Case::ABORT_EARLY) active.abort(KJ_EXCEPTION(DISCONNECTED, "early abort"));
    if (kind == Case::SOCKET) {
      auto socket = request->detachWebSocket();
      request = nullptr;
      active.finishWebSocketHandshake();
      socket->drainSocket(background, kj::mv(socket));
    } else {
      request->drain(background, kj::mv(request));
    }
    KJ_REQUIRE(!released && !background.isEmpty());
    const bool normalDrain = kind == Case::BUSY || kind == Case::ABORT || kind == Case::ABORT_EARLY;
    KJ_EXPECT(subscriptions == (normalDrain ? 1u : 0u));
    if (kind == Case::LATE) {
      // The empty snapshot has already resolved. Adding work cannot restart a completed drain.
      active.addWaitUntil(kj::mv(work.promise).attach(kj::defer([&] { canceled = true; })));
    }
    auto done = background.onEmpty();
    if (kind == Case::BUSY || kind == Case::ABORT) {
      KJ_REQUIRE(!done.poll(wait) && !released);
      if (kind == Case::ABORT) active.abort(KJ_EXCEPTION(DISCONNECTED, "aborted during drain"));
      else work.fulfiller->fulfill();
    }
    KJ_REQUIRE(done.poll(wait), "an empty or completed drain must not wait for response EOF");
    done.wait(wait);
    KJ_EXPECT(released && measurement.openResponse != kj::none);
    if (kind == Case::ABORT || kind == Case::LATE) KJ_EXPECT(canceled);
  }
}

KJ_TEST("stateless limits abort directly and explicit subscribers observe the first failure") {
  ThreadedServer server{1, "", "", -1, {}, {}, &initializeV8()};
  ThreadState state;
  Slot slot;
  KJ_REQUIRE(loadModule(server, slot, "export default {};"_kj) == kj::none);
  auto& wait = state.io.waitScope;
  for (auto cause: {LimitCause::CPU, LimitCause::MEMORY, LimitCause::PROCESS_MEMORY}) {
    Measurement measurement;
    auto enforcer = kj::heap<RequestLimits>(slot, measurement, state.timer,
        kj::str("\"workerId\":\"test/source\","));
    auto& limits = *enforcer;
    auto context = kj::refcounted<IoContext>(state.context,
        kj::atomicAddRef(*KJ_REQUIRE_NONNULL(slot.worker)), kj::none, kj::mv(enforcer));
    KJ_EXPECT(limits.limitWatch == kj::none);
    auto aborted = context->onAbort();
    KJ_EXPECT(!aborted.poll(wait));
    kj::Maybe<kj::Promise<void>> early;
    if (cause == LimitCause::MEMORY) {
      early = limits.onLimitsExceeded();
      KJ_EXPECT(!KJ_ASSERT_NONNULL(early).poll(wait));
    }
    measurement.limitCause.store(cause);
    limits.publish(*context);
    KJ_EXPECT(context->getAbortReason() != kj::none);
    measurement.limitCause.store(cause == LimitCause::CPU ? LimitCause::MEMORY : LimitCause::CPU);
    limits.publish(*context);
    auto checkFailure = [&](kj::Promise<void> signal) {
      KJ_REQUIRE(signal.poll(wait));
      auto error = kj::runCatchingExceptions([&] { signal.wait(wait); });
      auto& reason = KJ_REQUIRE_NONNULL(error);
      KJ_EXPECT(reason.getType() == kj::Exception::Type::OVERLOADED);
      KJ_EXPECT(reason.getDescription() == limitException(cause).getDescription());
    };
    checkFailure(kj::mv(aborted));
    KJ_IF_SOME(signal, early) {
      checkFailure(kj::mv(signal));
    } else {
      KJ_EXPECT(limits.limitWatch == kj::none);
    }
    checkFailure(limits.onLimitsExceeded());
  }
}

// A Worker's isolate copies strings into its own memory through the budget's string allocator
// (the new module registry copies module sources so): a string copied in a loaded Worker's
// isolate is in the Worker's count, and in its process reservation, as soon as it is made.
KJ_TEST("a string copied in a loaded Worker's isolate is charged to the Worker as it is made") {
  for (auto& selection: REGISTRY_SELECTIONS) {
    KJ_CONTEXT(selection.date, selection.flag);
    ThreadedServer server{1, "", "", -1, {}, {}, &initializeV8()};
    Slot slot;
    KJ_REQUIRE(loadModule(server, slot, "export default {};"_kj, selection) == kj::none);
    auto& memory = *slot.limits->memory;
    const auto before = memory.external.load();
    const auto owned = slot.reservation->ownedExternal;
    auto text = kj::heapArray<char>(8ull << 20);
    memset(text.begin(), 'x', text.size());
    auto& worker = *KJ_ASSERT_NONNULL(slot.worker);
    worker.runInLockScope(Worker::Lock::TakeSynchronously(kj::none), [&](Worker::Lock& lock) {
      auto& js = static_cast<jsg::Lock&>(lock);
      v8::HandleScope handles(lock.getIsolate());
      v8::Context::Scope context(lock.getContext());
      KJ_EXPECT(jsg::copyToExternalOneByteString(js, text.asPtr())->Length() == text.size());
      KJ_EXPECT(memory.external.load() == before + text.size(), memory.external.load(), before);
      KJ_EXPECT(slot.reservation->ownedExternal == owned + text.size(),
          slot.reservation->ownedExternal, owned);
    });
  }
}

// The isolate's own start makes external strings too, the per-isolate bootstrap's sources among
// them, over storage the process keeps. They are not the Worker's: after a Worker with an empty
// module has loaded, nothing is charged to it.
KJ_TEST("an empty Worker's load charges it no external string") {
  for (auto& selection: REGISTRY_SELECTIONS) {
    KJ_CONTEXT(selection.date, selection.flag);
    ThreadedServer server{1, "", "", -1, {}, {}, &initializeV8()};
    Slot slot;
    KJ_REQUIRE(loadModule(server, slot, ""_kj, selection) == kj::none);
    KJ_EXPECT(slot.limits->memory->external.load() == 0, slot.limits->memory->external.load());
    KJ_EXPECT(slot.reservation->ownedExternal == 0, slot.reservation->ownedExternal);
  }
}

// A copied string is charged for the bytes its characters take, two for each of a two-byte string,
// and given back when V8 disposes of it, at a full collection that finds it dropped. V8 scans the
// collecting thread's stack conservatively when it collects the C++ heap: a word left on that
// stack that points at a string's wrapper keeps the string through that collection, and its charge
// with it. So the test makes the strings on another thread and collects them on this one.
KJ_TEST("a copied string is charged as it is made and given back once dropped and collected") {
  auto& system = initializeV8();
  auto budget = std::make_shared<ResourceBudget>(1ull << 30, 4, 1);
  auto reservation = std::make_shared<ResourceReservation>(budget, 128);
  KJ_ASSERT(reservation->registerPreparation());
  auto limitsOwner = kj::refcounted<IsolateLimits>(
      10000, 128, kj::str("\"workerId\":\"a/copied-strings\","), reservation, newGroup());
  auto& limits = *limitsOwner;
  StartupEntryIsolate isolate(system, limits.group, nullptr, kj::heap<jsg::IsolateObserver>(),
      limits.newExternalStringAllocator(), limits.getCreateParams());
  auto oneByte = kj::heapArray<char>(16ull << 20);
  memset(oneByte.begin(), 'x', oneByte.size());
  auto twoByte = kj::heapArray<uint16_t>(8ull << 20);
  for (auto& unit: twoByte) unit = 0x20ac;
  const auto before = limits.memory->external.load();
  const auto owned = reservation->ownedExternal;
  // Read on the other thread, checked on this one, whose failures the test sees.
  bool lengths = false;
  uint64_t charged = 0, ownedThen = 0;
  std::thread([&] {
    isolate.runInLockScope([&](StartupEntryIsolate::Lock& lock) {
      limits.customizeIsolate(lock.v8Isolate);
      v8::HandleScope handles(lock.v8Isolate);
      auto context = v8::Context::New(lock.v8Isolate);
      v8::Context::Scope inContext(context);
      auto first = jsg::copyToExternalOneByteString(lock, oneByte.asPtr());
      auto second = jsg::copyToExternalTwoByteString(lock, twoByte.asPtr());
      lengths = first->Length() == oneByte.size() && second->Length() == twoByte.size();
      charged = limits.memory->external.load();
      ownedThen = reservation->ownedExternal;
    });
  }).join();
  KJ_EXPECT(lengths);
  KJ_EXPECT(charged == before + (32ull << 20), charged, before);
  KJ_EXPECT(ownedThen == owned + (32ull << 20), ownedThen, owned);
  isolate.runInLockScope([&](StartupEntryIsolate::Lock&) {
    limits.memory->settleObservation(limits.memory->external.load());
  });
  KJ_EXPECT(limits.memory->external.load() == before, limits.memory->external.load(), before);
  KJ_EXPECT(reservation->ownedExternal == owned, reservation->ownedExternal, owned);
  KJ_EXPECT(limits.memoryState->load() == LimitCause::NONE);
}

// A 40 MiB string beside a live 40 MiB ArrayBuffer under a 64 MiB limit: the budget refuses the
// copy, which makes no string and charges nothing, and the isolate goes on.
KJ_TEST("a copied string the budget refuses makes no string and is not charged") {
  auto& system = initializeV8();
  auto budget = std::make_shared<ResourceBudget>(1ull << 30, 4, 1);
  auto reservation = std::make_shared<ResourceReservation>(budget, 64);
  KJ_ASSERT(reservation->registerPreparation());
  auto limitsOwner = kj::refcounted<IsolateLimits>(
      10000, 64, kj::str("\"workerId\":\"a/refused-string\","), reservation, newGroup());
  auto& limits = *limitsOwner;
  StartupEntryIsolate isolate(system, limits.group, nullptr, kj::heap<jsg::IsolateObserver>(),
      limits.newExternalStringAllocator(), limits.getCreateParams());
  isolate.runInLockScope([&](StartupEntryIsolate::Lock& lock) {
    auto* v8Isolate = lock.v8Isolate;
    limits.customizeIsolate(v8Isolate);
    v8::HandleScope handles(v8Isolate);
    auto context = v8::Context::New(v8Isolate);
    v8::Context::Scope inContext(context);
    v8::Global<v8::ArrayBuffer> kept(v8Isolate, v8::ArrayBuffer::New(v8Isolate, 40ull << 20));
    auto text = kj::heapArray<char>(40ull << 20);
    memset(text.begin(), 'x', text.size());
    const auto before = limits.memory->external.load();
    const auto owned = reservation->ownedExternal;
    const auto refusals = limits.memory->allocationRefusals;
    auto refused = kj::runCatchingExceptions([&] {
      v8::HandleScope temporary(v8Isolate);
      jsg::copyToExternalOneByteString(lock, text.asPtr());
    });
    KJ_EXPECT(limits.memory->allocationRefusals == refusals + 1, limits.memory->allocationRefusals);
    KJ_EXPECT(limits.memory->external.load() == before, limits.memory->external.load(), before);
    KJ_EXPECT(reservation->ownedExternal == owned, reservation->ownedExternal, owned);
    // The refusal reaches the caller as an exception it can catch, a RangeError in JavaScript. A
    // copy that the limit could hold decides nothing; one larger than the whole limit decides
    // MEMORY (a test below).
    KJ_EXPECT(KJ_REQUIRE_NONNULL(refused).getDescription() ==
            "jsg.RangeError: String allocation failed",
        KJ_REQUIRE_NONNULL(refused).getDescription());
    KJ_EXPECT(limits.memoryState->load() == LimitCause::NONE);
    // A copy that fits is made and charged.
    {
      v8::HandleScope temporary(v8Isolate);
      KJ_EXPECT(jsg::copyToExternalOneByteString(lock, text.first(1ull << 20))->Length() ==
          (1ull << 20));
      KJ_EXPECT(limits.memory->external.load() == before + (1ull << 20),
          limits.memory->external.load(), before);
    }
  });
}

// The refused copy of the test above leaves nothing pending: nothing retries it, so neither the
// full collections after it nor a settle decide with its size still wanted.
KJ_TEST("a copied string the budget refuses leaves nothing pending") {
  auto& system = initializeV8();
  auto budget = std::make_shared<ResourceBudget>(1ull << 30, 4, 1);
  auto reservation = std::make_shared<ResourceReservation>(budget, 64);
  KJ_ASSERT(reservation->registerPreparation());
  auto limitsOwner = kj::refcounted<IsolateLimits>(
      10000, 64, kj::str("\"workerId\":\"a/refused-string-pending\","), reservation, newGroup());
  auto& limits = *limitsOwner;
  StartupEntryIsolate isolate(system, limits.group, nullptr, kj::heap<jsg::IsolateObserver>(),
      limits.newExternalStringAllocator(), limits.getCreateParams());
  isolate.runInLockScope([&](StartupEntryIsolate::Lock& lock) {
    auto* v8Isolate = lock.v8Isolate;
    limits.customizeIsolate(v8Isolate);
    v8::HandleScope handles(v8Isolate);
    auto context = v8::Context::New(v8Isolate);
    v8::Context::Scope inContext(context);
    v8::Global<v8::ArrayBuffer> kept(v8Isolate, v8::ArrayBuffer::New(v8Isolate, 40ull << 20));
    auto text = kj::heapArray<char>(40ull << 20);
    memset(text.begin(), 'x', text.size());
    const auto refusals = limits.memory->allocationRefusals;
    auto refused = kj::runCatchingExceptions([&] {
      v8::HandleScope temporary(v8Isolate);
      jsg::copyToExternalOneByteString(lock, text.asPtr());
    });
    KJ_EXPECT(refused != kj::none);
    KJ_EXPECT(limits.memory->allocationRefusals == refusals + 1, limits.memory->allocationRefusals);
    KJ_EXPECT(limits.memory->refusedSize.load() == 0, limits.memory->refusedSize.load());
    // Full collections with no reservation between them. With the refused size still wanted, the
    // second would decide MEMORY: 40 MiB live and 40 MiB wanted do not fit in 64.
    const auto external = limits.memory->external.load();
    unsigned full = 0;
    v8::Isolate::GCCallbackWithData countFull =
        [](v8::Isolate*, v8::GCType type, v8::GCCallbackFlags, void* data) {
      if (type == v8::kGCTypeMarkSweepCompact) ++*static_cast<unsigned*>(data);
    };
    v8Isolate->AddGCEpilogueCallback(countFull, &full);
    v8Isolate->LowMemoryNotification();
    v8Isolate->LowMemoryNotification();
    v8Isolate->RemoveGCEpilogueCallback(countFull, &full);
    KJ_EXPECT(full >= 2, full);
    KJ_EXPECT(limits.memory->external.load() == external, limits.memory->external.load(), external);
    KJ_EXPECT(limits.memoryState->load() == LimitCause::NONE);
    // A settle that a later collection asks for decides on what is live, which fits.
    const auto settles = limits.memory->settles;
    limits.memory->settleObservation(limits.memory->external.load());
    KJ_EXPECT(limits.memory->settles == settles + 1, limits.memory->settles);
    KJ_EXPECT(limits.memoryState->load() == LimitCause::NONE);
    v8Isolate->CancelTerminateExecution();
  });
}

// A copy larger than the whole limit is refused as a store that large is: no collection can make it
// fit, so the budget decides MEMORY at once. The copy makes no string and charges nothing.
KJ_TEST("a copied string larger than the whole limit makes no string and decides MEMORY") {
  auto& system = initializeV8();
  auto budget = std::make_shared<ResourceBudget>(1ull << 30, 4, 1);
  auto reservation = std::make_shared<ResourceReservation>(budget, 16);
  KJ_ASSERT(reservation->registerPreparation());
  auto limitsOwner = kj::refcounted<IsolateLimits>(
      10000, 16, kj::str("\"workerId\":\"a/oversized-string\","), reservation, newGroup());
  auto& limits = *limitsOwner;
  StartupEntryIsolate isolate(system, limits.group, nullptr, kj::heap<jsg::IsolateObserver>(),
      limits.newExternalStringAllocator(), limits.getCreateParams());
  isolate.runInLockScope([&](StartupEntryIsolate::Lock& lock) {
    auto* v8Isolate = lock.v8Isolate;
    limits.customizeIsolate(v8Isolate);
    v8::HandleScope handles(v8Isolate);
    auto context = v8::Context::New(v8Isolate);
    v8::Context::Scope inContext(context);
    auto text = kj::heapArray<char>((16ull << 20) + 1);
    memset(text.begin(), 'x', text.size());
    const auto before = limits.memory->external.load();
    const auto owned = reservation->ownedExternal;
    auto refused = kj::runCatchingExceptions([&] {
      v8::HandleScope temporary(v8Isolate);
      jsg::copyToExternalOneByteString(lock, text.asPtr());
    });
    KJ_EXPECT(refused != kj::none);
    KJ_EXPECT(limits.memory->external.load() == before, limits.memory->external.load(), before);
    KJ_EXPECT(reservation->ownedExternal == owned, reservation->ownedExternal, owned);
    KJ_EXPECT(limits.memoryState->load() == LimitCause::MEMORY);
    v8Isolate->CancelTerminateExecution();
  });
}

// A WebAssembly memory takes its pages from the budget's page allocator, as a resizable buffer
// does: each commit is charged, and refused where an allocation of its bytes would be. A loop that
// grows one past the limit ends at the commit that would pass it, by termination, whether it grows
// the memory through WebAssembly.Memory.prototype.grow or with memory.grow in WebAssembly.
KJ_TEST("a WebAssembly memory grown past a 32 MiB limit in one turn ends at the refused commit") {
  synchronousGrowthComponent(
      "globalThis.memory=new WebAssembly.Memory({initial:1,maximum:16384});"
      "for(let step=0;step<32;step++){ memory.grow(256); const view=new Uint8Array(memory.buffer);"
      " for(let i=(1+step*256)*65536;i<(1+(step+1)*256)*65536;i+=4096) view[i]=1; }",
      true, 32, ResourceBudget::ReclaimMode::NONE, true);
}

// A module that imports a memory as "m"."memory" (at least 1 page, at most 16384) and exports
// grow(pages), which runs memory.grow and returns its result.
#define WASM_GROW_MODULE                                                                         \
  "new WebAssembly.Module(new Uint8Array([0,97,115,109,1,0,0,0, 1,6,1,96,1,127,1,127,"           \
  " 2,16,1,1,109,6,109,101,109,111,114,121,2,1,1,128,128,1, 3,2,1,0, 7,8,1,4,103,114,111,119,0,0," \
  " 10,8,1,6,0,32,0,64,0,11]))"

KJ_TEST("memory.grow in WebAssembly past a 32 MiB limit in one turn ends at the refused commit") {
  synchronousGrowthComponent(
      "globalThis.memory=new WebAssembly.Memory({initial:1,maximum:16384});"
      "const grow=new WebAssembly.Instance(" WASM_GROW_MODULE ",{m:{memory}}).exports.grow;"
      "globalThis.refused=0;"
      "for(let step=0;step<32;step++){ if(grow(256)<0){ refused++; continue; }"
      " const view=new Uint8Array(memory.buffer);"
      " for(let i=(1+step*256)*65536;i<(1+(step+1)*256)*65536;i+=4096) view[i]=1; }",
      true, 32, ResourceBudget::ReclaimMode::NONE, true);
}

// Runs `setup` outside any call, then hands `body` a call under a tenant limit of `limitMiB` with a
// process reservation; `run` runs a script in the call and says whether it completed. The call
// ends after `body`.
template <typename Body>
void wasmMemoryComponent(uint32_t limitMiB, kj::StringPtr setup, Body&& body) {
  initializeV8();
  auto budget = std::make_shared<ResourceBudget>(1ull << 30, 4, 1);
  auto reservation = std::make_shared<ResourceReservation>(budget, limitMiB);
  KJ_ASSERT(reservation->registerPreparation());
  auto limitsOwner = kj::refcounted<IsolateLimits>(
      10000, limitMiB, kj::str("\"workerId\":\"a/wasm-memory\","), reservation, newGroup());
  auto& limits = *limitsOwner;
  auto* isolate = v8::Isolate::New(limits.group, limits.getCreateParams());
  KJ_DEFER(isolate->Dispose());
  customizeEntered(limits, isolate);
  v8::Locker locker(isolate);
  v8::Isolate::Scope entered(isolate);
  v8::HandleScope handles(isolate);
  auto context = v8::Context::New(isolate);
  v8::Context::Scope inContext(context);
  auto run = [&](kj::StringPtr code) {
    v8::TryCatch caught(isolate);
    auto source =
        v8::String::NewFromUtf8(isolate, code.begin(), v8::NewStringType::kNormal, code.size())
            .ToLocalChecked();
    return !v8::Script::Compile(context, source).ToLocalChecked()->Run(context).IsEmpty();
  };
  if (setup.size() > 0) KJ_ASSERT(run(setup));
  std::atomic<LimitCause> cause{LimitCause::NONE};
  CpuExecution execution(
      isolate, cause, limits.memoryState, limits.memory, 0, 10000, limitMiB, limits.identity);
  body(limits, *reservation, run);
  execution.finish();
}

// V8 estimates a WebAssembly memory's size as the next power of two of its length after a
// growth. The budget's own memory holds the memory's length instead, and the other external
// memory leaves the estimate out: around 64 MiB, where the estimate doubles, the count follows
// the length. The process reservation holds the pages when grow returns.
KJ_TEST("a WebAssembly memory is charged its length around 64 MiB, not V8's estimate") {
  wasmMemoryComponent(256, "", [](IsolateLimits& limits, ResourceReservation& reservation,
                                   auto& run) {
    KJ_ASSERT(run("globalThis.memory=new WebAssembly.Memory({initial:1,maximum:2048});"));
    const uint64_t page = 64ull << 10;
    const auto external = limits.memory->external.load() - page;
    const auto owned = reservation.ownedExternal - page;
    const auto other = limits.memory->otherExternal();
    for (uint64_t pages: {1023, 1024, 1025}) {
      KJ_ASSERT(run(kj::str("memory.grow(", pages, " - memory.buffer.byteLength / 65536);")));
      KJ_EXPECT(limits.memory->external.load() == external + pages * page, pages,
          limits.memory->external.load(), external);
      KJ_EXPECT(reservation.ownedExternal == owned + pages * page, pages,
          reservation.ownedExternal, owned);
      KJ_EXPECT(limits.memory->otherExternal() == other, pages, limits.memory->otherExternal(),
          other);
    }
    KJ_EXPECT(limits.memoryState->load() == LimitCause::NONE);
  });
}

// A memory is charged its length, not V8's estimate, the next power of two of its length after a
// growth (issue 363): memories of 63 MiB and of 65 MiB, grown to that length or created at it, fit
// a 128 MiB limit, in the count, which asks for no settle while they grow, and in the heap-only
// limit that a collection applies when a settle asked for earlier went unanswered.
KJ_TEST("WebAssembly memories of 63 MiB and of 65 MiB, grown or created, fit a 128 MiB limit") {
  for (uint64_t pages: {1008, 1040}) {
    for (bool grown: {true, false}) {
      wasmMemoryComponent(128, "", [&](IsolateLimits& limits, ResourceReservation&, auto& run) {
        const auto settles = limits.memory->settles;
        auto create = grown
            ? kj::str("globalThis.memory=new WebAssembly.Memory({initial:1,maximum:2048});"
                      "memory.grow(",
                  pages - 1, ");")
            : kj::str("globalThis.memory=new WebAssembly.Memory({initial:", pages,
                  ",maximum:2048});");
        // Each collection while the memory is made, those its external memory starts among them,
        // reads the count with the estimate left out and asks for no settle. V8 runs epilogue
        // callbacks in the order they were added, so this one runs after the budget's.
        struct Seen {
          const MemoryBudget* budget;
          bool requested = false;
          unsigned collections = 0;
        } seen{limits.memory.get()};
        v8::Isolate::GCCallbackWithData sawRequest =
            [](v8::Isolate*, v8::GCType type, v8::GCCallbackFlags, void* data) {
          auto& seen = *static_cast<Seen*>(data);
          if (type == v8::kGCTypeMarkSweepCompact || type == v8::kGCTypeScavenge ||
              type == v8::kGCTypeMinorMarkSweep)
            ++seen.collections;
          seen.requested = seen.requested || seen.budget->settleRequested;
        };
        auto* isolate = v8::Isolate::GetCurrent();
        isolate->AddGCEpilogueCallback(sawRequest, &seen);
        KJ_EXPECT(
            run(kj::str(create, "new Uint8Array(memory.buffer)[", pages * 65536 - 1, "]=1;")),
            pages, grown);
        isolate->RemoveGCEpilogueCallback(sawRequest, &seen);
        KJ_EXPECT(!seen.requested, pages, grown);
        // Past V8's soft limit for external memory, 64 MiB, raising a memory's estimate collects
        // at once, since incremental marking is off (Heap::HandleExternalMemoryInterrupt()): a
        // 65 MiB memory is made across a collection, which reads the count with the estimate
        // raised.
        if (pages == 1040) KJ_EXPECT(seen.collections >= 1, pages, grown, seen.collections);
        KJ_EXPECT(limits.memory->external.load() >= pages << 16, pages, grown,
            limits.memory->external.load());
        isolate->LowMemoryNotification();
        limits.memory->observe();
        KJ_EXPECT(limits.memoryState->load() == LimitCause::NONE, pages, grown,
            unsigned(limits.memoryState->load()));
        KJ_EXPECT(limits.memory->settles == settles, pages, grown, limits.memory->settles);
        limits.memory->requestSettle();
        limits.memory->afterCollection(v8::kGCTypeScavenge);
        KJ_EXPECT(limits.memoryState->load() == LimitCause::NONE, pages, grown,
            unsigned(limits.memoryState->load()));
        // Runs the interrupt the request queued.
        KJ_EXPECT(run("for (let i = 0; i < 100000; i++) {}"), pages, grown);
      });
    }
  }
}

// A refused commit of a WebAssembly memory's pages collects garbage and tries again, as the
// allocation of a memory does: a memory dropped outside the call holds 80 MiB of a 128 MiB limit,
// and a memory grown to 80 MiB in the call is refused, collects the dropped one and fits. Shared
// or not, the memory grows in place.
KJ_TEST("a refused WebAssembly memory growth collects a dropped memory and succeeds") {
  for (bool shared: {false, true}) {
    wasmMemoryComponent(128,
        "globalThis.dropped=new WebAssembly.Memory({initial:1,maximum:2048});"
        "dropped.grow(1279); dropped=null;",
        [&](IsolateLimits& limits, ResourceReservation&, auto& run) {
      KJ_ASSERT(limits.memory->external.load() >= (80ull << 20), limits.memory->external.load());
      const auto refusals = limits.memory->allocationRefusals;
      auto grow = kj::str("globalThis.kept=new WebAssembly.Memory({initial:1,maximum:2048,shared:",
          shared ? "true" : "false",
          "}); kept.grow(1279); new Uint8Array(kept.buffer)[80*1024*1024-1]=1;");
      KJ_EXPECT(run(grow), shared);
      KJ_EXPECT(limits.memory->allocationRefusals > refusals, shared,
          limits.memory->allocationRefusals);
      KJ_EXPECT(limits.memory->external.load() >= (80ull << 20), shared,
          limits.memory->external.load());
      KJ_EXPECT(limits.memory->external.load() < (96ull << 20), shared,
          limits.memory->external.load());
      limits.memory->observe();
      KJ_EXPECT(limits.memoryState->load() == LimitCause::NONE, shared,
          unsigned(limits.memoryState->load()));
    });
  }
}

// Counts the rounds of garbage collection and retry that V8 runs for allocations the budget
// refuses. A round ends with a last-resort collection, whose collections carry
// kGCCallbackFlagCollectAllAvailableGarbage; a refusal between two such collections starts another
// round.
struct LastResortRounds {
  explicit LastResortRounds(IsolateLimits& limits): limits(limits) {
    v8::Isolate::GetCurrent()->AddGCEpilogueCallback(&epilogue, this);
  }
  ~LastResortRounds() noexcept(false) {
    v8::Isolate::GetCurrent()->RemoveGCEpilogueCallback(&epilogue, this);
  }
  KJ_DISALLOW_COPY_AND_MOVE(LastResortRounds);

  static void epilogue(v8::Isolate*, v8::GCType type, v8::GCCallbackFlags flags, void* data) {
    auto& self = *static_cast<LastResortRounds*>(data);
    if (type != v8::kGCTypeMarkSweepCompact) return;
    if ((flags & v8::kGCCallbackFlagCollectAllAvailableGarbage) == 0) {
      self.inRound = false;
      return;
    }
    const auto refusals = self.limits.memory->allocationRefusals;
    if (!self.inRound || refusals != self.refusalsInRound) ++self.count;
    self.inRound = true;
    self.refusalsInRound = refusals;
  }

  IsolateLimits& limits;
  uint64_t count = 0;
  bool inRound = false;
  uint64_t refusalsInRound = 0;
};

// A commit of a WebAssembly memory's pages that the budget still refuses after one round of
// garbage collection and retry fails the growth or the creation: a memory that is not shared
// takes no copy to new pages, and a memory being created tries no smaller maximum. A live 40 MiB
// buffer leaves less than 25 MiB of a 64 MiB limit.
KJ_TEST("a refused WebAssembly memory commit gets one round of collection and retry") {
  for (bool grown: {true, false}) {
    wasmMemoryComponent(64, "globalThis.kept=new ArrayBuffer(40*1024*1024);",
        [&](IsolateLimits& limits, ResourceReservation&, auto& run) {
      const auto refusals = limits.memory->allocationRefusals;
      LastResortRounds rounds(limits);
      auto code = grown
          ? "globalThis.memory=new WebAssembly.Memory({initial:1,maximum:2048});"
            "memory.grow(399);"_kj
          : "globalThis.memory=new WebAssembly.Memory({initial:400,maximum:2048});"_kj;
      KJ_EXPECT(!run(code), grown);
      KJ_EXPECT(limits.memory->allocationRefusals > refusals, grown,
          limits.memory->allocationRefusals);
      KJ_EXPECT(rounds.count == 1, grown, rounds.count);
    });
  }
}

// A shared memory's pages come from the same page allocator: a shared and an ordinary memory,
// each created and then grown, are charged their lengths together.
KJ_TEST("a shared and an ordinary WebAssembly memory are charged their lengths together") {
  wasmMemoryComponent(128, "", [](IsolateLimits& limits, ResourceReservation& reservation,
                                   auto& run) {
    const auto external = limits.memory->external.load();
    const auto owned = reservation.ownedExternal;
    const auto other = limits.memory->otherExternal();
    KJ_ASSERT(run(
        "globalThis.shared=new WebAssembly.Memory({initial:256,maximum:1024,shared:true});"
        "globalThis.plain=new WebAssembly.Memory({initial:128,maximum:1024});"
        "shared.grow(128); plain.grow(64);"));
    KJ_EXPECT(limits.memory->external.load() == external + (36ull << 20),
        limits.memory->external.load(), external);
    KJ_EXPECT(reservation.ownedExternal == owned + (36ull << 20), reservation.ownedExternal, owned);
    KJ_EXPECT(limits.memory->otherExternal() == other, limits.memory->otherExternal(), other);
  });
}

// The runtime can hold a WebAssembly memory's pages past its isolate, as it can a buffer's: they
// are freed when the last reference goes, on any thread, and the charge returns to the process
// reservation then.
KJ_TEST("a WebAssembly memory kept past its isolate returns its charge when freed on another thread") {
  initializeV8();
  auto budget = std::make_shared<ResourceBudget>(1ull << 30, 4, 1);
  auto reservation = std::make_shared<ResourceReservation>(budget, 32);
  KJ_ASSERT(reservation->registerPreparation());
  std::shared_ptr<v8::BackingStore> kept;
  std::weak_ptr<MemoryBudget> memory;
  {
    auto limitsOwner = kj::refcounted<IsolateLimits>(
        10000, 32, kj::str("\"workerId\":\"a/kept-wasm-memory\","), reservation, newGroup());
    auto& limits = *limitsOwner;
    memory = limits.memory;
    auto* isolate = v8::Isolate::New(limits.group, limits.getCreateParams());
    customizeEntered(limits, isolate);
    {
      v8::Locker locker(isolate);
      v8::Isolate::Scope entered(isolate);
      v8::HandleScope handles(isolate);
      auto context = v8::Context::New(isolate);
      v8::Context::Scope inContext(context);
      auto source = v8::String::NewFromUtf8Literal(isolate,
          "const kept = new WebAssembly.Memory({initial: 1, maximum: 1024});"
          "kept.grow(127); kept.buffer");
      auto result =
          v8::Script::Compile(context, source).ToLocalChecked()->Run(context).ToLocalChecked();
      kept = result.As<v8::ArrayBuffer>()->GetBackingStore();
      KJ_EXPECT(reservation->ownedExternal == (8ull << 20), reservation->ownedExternal);
    }
    isolate->Dispose();
  }
  KJ_EXPECT(!memory.expired());
  KJ_EXPECT(reservation->ownedExternal == (8ull << 20), reservation->ownedExternal);
  std::thread([&] { kept.reset(); }).join();
  KJ_EXPECT(memory.expired());
  KJ_EXPECT(reservation->ownedExternal == 0, reservation->ownedExternal);
}

// Runs `body` with an isolate under a tenant limit of `limitMiB` (no process reservation), entered,
// with a context, and counts its full collections: all of them, and those a settle made.
struct Collections {
  MemoryBudget* memory = nullptr;
  unsigned full = 0;
  unsigned settling = 0;
  // Called in the epilogue of each collection a settle makes.
  std::function<void()> duringSettle;
};
template <typename Body>
void settleComponent(uint32_t limitMiB, Body&& body) {
  initializeV8();
  auto limitsOwner = kj::refcounted<IsolateLimits>(10000, limitMiB, kj::str("\"workerId\":\"a/settle\","), nullptr, newGroup());
  auto& limits = *limitsOwner;
  auto* isolate = v8::Isolate::New(limits.group, limits.getCreateParams());
  KJ_DEFER(isolate->Dispose());
  customizeEntered(limits, isolate);
  v8::Locker locker(isolate);
  v8::Isolate::Scope entered(isolate);
  v8::HandleScope handles(isolate);
  auto context = v8::Context::New(isolate);
  v8::Context::Scope inContext(context);
  Collections counted{.memory = limits.memory.get()};
  auto count = +[](v8::Isolate*, v8::GCType type, v8::GCCallbackFlags, void* data) {
    auto& counted = *static_cast<Collections*>(data);
    if (!(type & v8::kGCTypeMarkSweepCompact)) return;
    ++counted.full;
    if (!counted.memory->settlingObservation) return;
    ++counted.settling;
    if (counted.duringSettle) counted.duringSettle();
  };
  isolate->AddGCEpilogueCallback(count, &counted);
  KJ_DEFER(isolate->RemoveGCEpilogueCallback(count, &counted));
  body(limits, isolate, context, counted);
  counted.duringSettle = nullptr;
  isolate->CancelTerminateExecution();
}

KJ_TEST("a settle that brings the count under the limit lets the call go on after one collection") {
  // A dead ArrayBuffer of 24 MiB and 10 MiB of other external memory put the count past 32 MiB;
  // the settle's collection releases the buffer.
  settleComponent(32, [](IsolateLimits& limits, v8::Isolate* isolate, v8::Local<v8::Context>,
                          Collections& counted) {
    {
      v8::HandleScope temporary(isolate);
      KJ_ASSERT(v8::ArrayBuffer::New(isolate, 24ull << 20)->ByteLength() == (24ull << 20));
    }
    v8::ExternalMemoryAccounter accounter;
    accounter.Increase(isolate, 10ull << 20);
    KJ_DEFER(accounter.Decrease(isolate, 10ull << 20));
    KJ_ASSERT(limits.memory->external.load() == (24ull << 20), limits.memory->external.load());
    limits.memory->observe();
    KJ_EXPECT(counted.settling == 1, counted.settling);
    KJ_EXPECT(limits.memoryState->load() == LimitCause::NONE);
    KJ_EXPECT(limits.memory->external.load() == 0, limits.memory->external.load());
  });
}

KJ_TEST("a settle whose collections free nothing decides MEMORY after two collections") {
  // A live ArrayBuffer of 24 MiB and 10 MiB of other external memory, in a heap that V8 has
  // already collected: the settle's collections do not lower the count.
  settleComponent(32, [](IsolateLimits& limits, v8::Isolate* isolate, v8::Local<v8::Context>,
                          Collections& counted) {
    auto kept = v8::ArrayBuffer::New(isolate, 24ull << 20);
    v8::ExternalMemoryAccounter accounter;
    accounter.Increase(isolate, 10ull << 20);
    KJ_DEFER(accounter.Decrease(isolate, 10ull << 20));
    isolate->LowMemoryNotification();
    KJ_ASSERT(counted.settling == 0);
    limits.memory->observe();
    KJ_EXPECT(counted.settling == 2, counted.settling);
    KJ_EXPECT(limits.memoryState->load() == LimitCause::MEMORY);
    KJ_EXPECT(kept->ByteLength() == (24ull << 20));
  });
}

KJ_TEST("a settle whose first collection only lets go of a store frees it with the second") {
  // An ArrayBuffer of 24 MiB held only through a handle, and 10 MiB of other external memory, in
  // a heap that V8 has already collected: the settle's first collection frees nothing the count
  // sees. After it the handle is reset, as a native object's finalizer resets the handles it
  // holds, and the second collection frees the buffer: the call goes on.
  settleComponent(32, [](IsolateLimits& limits, v8::Isolate* isolate, v8::Local<v8::Context>,
                          Collections& counted) {
    const auto before = limits.memory->external.load();
    v8::Global<v8::ArrayBuffer> held;
    {
      v8::HandleScope temporary(isolate);
      held.Reset(isolate, v8::ArrayBuffer::New(isolate, 24ull << 20));
    }
    v8::ExternalMemoryAccounter accounter;
    accounter.Increase(isolate, 10ull << 20);
    KJ_DEFER(accounter.Decrease(isolate, 10ull << 20));
    isolate->LowMemoryNotification();
    KJ_ASSERT(counted.settling == 0);
    KJ_ASSERT(limits.memory->external.load() == before + (24ull << 20),
        limits.memory->external.load(), before);
    counted.duringSettle = [&] { held.Reset(); };
    limits.memory->observe();
    KJ_EXPECT(counted.settling == 2, counted.settling);
    KJ_EXPECT(limits.memoryState->load() == LimitCause::NONE, unsigned(limits.memoryState->load()));
    KJ_EXPECT(held.IsEmpty());
    KJ_EXPECT(limits.memory->external.load() == before, limits.memory->external.load(), before);
  });
}

KJ_TEST("a settle whose count keeps falling but stays at the limit stops after seven collections") {
  // 20 MiB that the budget holds and 20 MiB of other external memory; each collection of the
  // settle releases 1 MiB of the budget's: the count falls each time, and is still past 32 MiB
  // after seven, V8's own cap for the collections of a LowMemoryNotification().
  settleComponent(32, [](IsolateLimits& limits, v8::Isolate* isolate, v8::Local<v8::Context>,
                          Collections& counted) {
    constexpr size_t BLOCK = 1 << 20;
    kj::Vector<void*> blocks;
    for (int i = 0; i < 20; ++i) {
      auto* block = limits.memory->Allocate(BLOCK);
      KJ_ASSERT(block != nullptr);
      blocks.add(block);
    }
    v8::ExternalMemoryAccounter accounter;
    accounter.Increase(isolate, 20ull << 20);
    KJ_DEFER(accounter.Decrease(isolate, 20ull << 20));
    counted.duringSettle = [&] {
      limits.memory->Free(blocks.back(), BLOCK);
      blocks.removeLast();
    };
    limits.memory->observe();
    KJ_EXPECT(counted.settling == 7, counted.settling);
    KJ_EXPECT(limits.memoryState->load() == LimitCause::MEMORY);
    counted.duringSettle = nullptr;
    for (auto* block: blocks) limits.memory->Free(block, BLOCK);
  });
}

KJ_TEST("a settle goes on while each collection frees a holder the one before let go") {
  // Three holders, each held only by a weak handle. The native part of the first two holds the
  // next holder strongly and lets go of it when its own holder is collected, as a runtime wrapper
  // holds JavaScript objects: each collection can free one holder only. The first two hold an
  // ArrayBuffer of 1 MiB each, the last one of 24 MiB; with other external memory the count is
  // 3 MiB past the 32 MiB limit. The count falls with each collection and is under the limit
  // after the third: the call goes on.
  settleComponent(32, [](IsolateLimits& limits, v8::Isolate* isolate,
                          v8::Local<v8::Context> context, Collections& counted) {
    struct Holder {
      v8::Global<v8::Object> self;
      v8::Global<v8::Object> next;
    };
    Holder holders[3];
    isolate->LowMemoryNotification();
    const auto before = limits.memory->external.load();
    {
      v8::HandleScope temporary(isolate);
      auto make = [&](kj::StringPtr code) {
        auto source = v8::String::NewFromUtf8(
            isolate, code.begin(), v8::NewStringType::kNormal, code.size())
                          .ToLocalChecked();
        return v8::Script::Compile(context, source)
            .ToLocalChecked()
            ->Run(context)
            .ToLocalChecked()
            .As<v8::Object>();
      };
      v8::Local<v8::Object> objects[3];
      objects[2] = make("({buffer: new ArrayBuffer(24 * 1024 * 1024)})");
      objects[1] = make("({buffer: new ArrayBuffer(1024 * 1024)})");
      objects[0] = make("({buffer: new ArrayBuffer(1024 * 1024)})");
      for (int i = 0; i < 3; ++i) {
        holders[i].self.Reset(isolate, objects[i]);
        // V8 calls a weak callback as a function of WeakCallbackInfo<void>.
        holders[i].self.SetWeak(static_cast<void*>(&holders[i]),
            [](const v8::WeakCallbackInfo<void>& data) {
          auto* holder = static_cast<Holder*>(data.GetParameter());
          holder->self.Reset();
          holder->next.Reset();
        }, v8::WeakCallbackType::kParameter);
        if (i < 2) holders[i].next.Reset(isolate, objects[i + 1]);
      }
    }
    KJ_ASSERT(limits.memory->external.load() == before + (26ull << 20),
        limits.memory->external.load(), before);
    v8::HeapStatistics stats;
    isolate->GetHeapStatistics(&stats);
    const uint64_t target = (32ull << 20) + (3ull << 20);
    const auto now =
        stats.used_heap_size() + limits.memory->external.load() + limits.memory->otherExternal();
    KJ_ASSERT(now < target, now);
    v8::ExternalMemoryAccounter accounter;
    accounter.Increase(isolate, target - now);
    KJ_DEFER(accounter.Decrease(isolate, target - now));
    // No collection has run since the holders were made.
    KJ_ASSERT(!holders[0].self.IsEmpty());
    KJ_ASSERT(counted.settling == 0);
    limits.memory->observe();
    KJ_EXPECT(counted.settling == 3, counted.settling);
    KJ_EXPECT(limits.memoryState->load() == LimitCause::NONE,
        unsigned(limits.memoryState->load()));
    KJ_EXPECT(holders[2].self.IsEmpty());
    KJ_EXPECT(limits.memory->external.load() == before, limits.memory->external.load(), before);
  });
}

KJ_TEST("other external memory read without the isolate's lock is the value last observed") {
  // V8's counters are read on the thread that holds the isolate; any other thread gets the value
  // the last observation stored.
  settleComponent(128, [](IsolateLimits& limits, v8::Isolate* isolate, v8::Local<v8::Context>,
                           Collections&) {
    limits.memory->observe();
    const auto observed = limits.memory->otherExternal();
    v8::ExternalMemoryAccounter accounter;
    accounter.Increase(isolate, 8ull << 20);
    KJ_DEFER(accounter.Decrease(isolate, 8ull << 20));
    KJ_EXPECT(limits.memory->otherExternal() == observed + (8ull << 20),
        limits.memory->otherExternal(), observed);
    uint64_t elsewhere = 0;
    std::thread([&] { elsewhere = limits.memory->otherExternal(); }).join();
    KJ_EXPECT(elsewhere == observed, elsewhere, observed);
  });
}

// A count past a 32 MiB limit with nothing to collect: an array of about 16 MiB of heap, which
// alone is under the limit, so an epilogue does not decide, then a live ArrayBuffer of 24 MiB.
v8::Local<v8::ArrayBuffer> liveCountAtLimit(v8::Isolate* isolate, v8::Local<v8::Context> context) {
  auto source = v8::String::NewFromUtf8Literal(
      isolate, "globalThis.heapKept = new Array(4 * 1024 * 1024).fill(7);");
  KJ_ASSERT(!v8::Script::Compile(context, source).ToLocalChecked()->Run(context).IsEmpty());
  auto buffer = v8::ArrayBuffer::New(isolate, 24ull << 20);
  v8::HeapStatistics stats;
  isolate->GetHeapStatistics(&stats);
  KJ_ASSERT(stats.used_heap_size() > (13ull << 20), stats.used_heap_size());
  KJ_ASSERT(stats.used_heap_size() < (28ull << 20), stats.used_heap_size());
  return buffer;
}

v8::Local<v8::Script> makeNoSettleProbe(v8::Isolate* isolate, v8::Local<v8::Context> context) {
  auto source = v8::String::NewFromUtf8Literal(
      isolate, "{ let sum = 0; for (let i = 0; i < 100000; i++) sum = (sum + i) | 0; sum }");
  auto probe = v8::Script::Compile(context, source).ToLocalChecked();
  KJ_ASSERT(!probe->Run(context).IsEmpty());
  return probe;
}

// The decision is cleared here (the server retires such an isolate) only to look for an interrupt
// still asked for: JavaScript that reaches V8's interrupt checks, and allocates nothing, must run
// without a collection or a decision. The caller makes and warms the probe before the count is at
// the limit: a collection caused by compiling it would rightly ask for a fresh settle.
void expectNoSettleInJavaScript(
    IsolateLimits& limits, v8::Isolate* isolate, v8::Local<v8::Context> context, Collections& counted,
    v8::Local<v8::Script> probe) {
  isolate->CancelTerminateExecution();
  limits.memoryState->store(LimitCause::NONE);
  const auto decisions = limits.memory->memoryDecisions;
  const auto settles = limits.memory->settles;
  counted.full = 0;
  v8::TryCatch caught(isolate);
  auto result = probe->Run(context);
  KJ_EXPECT(!result.IsEmpty() && !caught.HasTerminated(), caught.HasTerminated());
  KJ_EXPECT(counted.full == 0, counted.full);
  KJ_EXPECT(limits.memoryState->load() == LimitCause::NONE);
  KJ_EXPECT(limits.memory->memoryDecisions == decisions, limits.memory->memoryDecisions, decisions);
  KJ_EXPECT(limits.memory->settles == settles, limits.memory->settles, settles);
  caught.Reset();
}

KJ_TEST("a host boundary before the interrupt check answers the settle an epilogue asked for") {
  // An epilogue that finds the count at the limit asks for a settle at V8's next interrupt check,
  // which comes only while JavaScript runs. A host boundary that comes first settles and decides;
  // the interrupt then finds nothing asked.
  settleComponent(32, [](IsolateLimits& limits, v8::Isolate* isolate,
                          v8::Local<v8::Context> context, Collections& counted) {
    auto probe = makeNoSettleProbe(isolate, context);
    auto buffer = liveCountAtLimit(isolate, context);
    isolate->LowMemoryNotification();
    KJ_EXPECT(limits.memory->settleRequested);
    KJ_EXPECT(limits.memoryState->load() == LimitCause::NONE);
    const auto settles = limits.memory->settles;
    limits.memory->observe();
    KJ_EXPECT(limits.memory->settles == settles + 1, limits.memory->settles, settles);
    KJ_EXPECT(!limits.memory->settleRequested);
    KJ_EXPECT(limits.memoryState->load() == LimitCause::MEMORY);
    KJ_EXPECT(limits.memory->memoryDecisions == 1, limits.memory->memoryDecisions);
    expectNoSettleInJavaScript(limits, isolate, context, counted, probe);
    KJ_EXPECT(buffer->ByteLength() == (24ull << 20));
  });
}

KJ_TEST("the collections of a settle only record, and the settle decides once") {
  // A settle's own collections reach the epilogue too. There it records what it reads, asks for no
  // settle and decides nothing; the settle decides after its collections.
  settleComponent(32, [](IsolateLimits& limits, v8::Isolate* isolate,
                          v8::Local<v8::Context> context, Collections& counted) {
    auto probe = makeNoSettleProbe(isolate, context);
    auto buffer = liveCountAtLimit(isolate, context);
    KJ_ASSERT(!limits.memory->settleRequested);
    const auto settles = limits.memory->settles;
    limits.memory->observe();
    KJ_EXPECT(limits.memory->settles == settles + 1, limits.memory->settles, settles);
    KJ_EXPECT(counted.settling >= 1, counted.settling);
    KJ_EXPECT(!limits.memory->settleRequested);
    KJ_EXPECT(limits.memoryState->load() == LimitCause::MEMORY);
    KJ_EXPECT(limits.memory->memoryDecisions == 1, limits.memory->memoryDecisions);
    expectNoSettleInJavaScript(limits, isolate, context, counted, probe);
    KJ_EXPECT(buffer->ByteLength() == (24ull << 20));
  });
}

KJ_TEST("a collection that finds a settle unanswered ends the call when the heap alone is at the limit") {
  // Code that reaches no interrupt check between two collections, one long builtin or
  // straight-line code, leaves the settle the first asked for unanswered. The second ends the call
  // if the heap and the external memory no settle releases are at the limit. A budget of its own
  // with an 8 MiB limit reads the isolate's heap of about 16 MiB; the test calls its epilogue
  // twice in a call's scope, with nothing run between.
  settleComponent(128, [](IsolateLimits& limits, v8::Isolate* isolate,
                           v8::Local<v8::Context> context, Collections&) {
    auto source = v8::String::NewFromUtf8Literal(
        isolate, "globalThis.heapKept = new Array(4 * 1024 * 1024).fill(7);");
    KJ_ASSERT(!v8::Script::Compile(context, source).ToLocalChecked()->Run(context).IsEmpty());
    v8::HeapStatistics stats;
    isolate->GetHeapStatistics(&stats);
    KJ_ASSERT(stats.used_heap_size() > (8ull << 20), stats.used_heap_size());
    auto state = std::make_shared<std::atomic<LimitCause>>(LimitCause::NONE);
    auto alone = std::make_shared<MemoryBudget>(8, state, nullptr, limits.group);
    alone->isolate = isolate;
    {
      std::atomic<LimitCause> cause{LimitCause::NONE};
      CpuExecution execution(isolate, cause, state, alone, 0, 0, 0, limits.identity);
      alone->afterCollection(v8::kGCTypeScavenge);
      KJ_EXPECT(alone->settleRequested);
      KJ_EXPECT(state->load() == LimitCause::NONE);
      alone->afterCollection(v8::kGCTypeScavenge);
      KJ_EXPECT(state->load() == LimitCause::MEMORY);
      KJ_EXPECT(alone->memoryDecisions == 1, alone->memoryDecisions);
    }
    // The interrupt the first collection asked for is still queued with this budget: JavaScript
    // runs it, with nothing left to settle (the end of the scope answered it), before the budget
    // goes.
    KJ_EXPECT(!alone->settleRequested);
    isolate->CancelTerminateExecution();
    auto drain = v8::String::NewFromUtf8Literal(
        isolate, "{ let sum = 0; for (let i = 0; i < 100000; i++) sum = (sum + i) | 0; }");
    KJ_ASSERT(!v8::Script::Compile(context, drain).ToLocalChecked()->Run(context).IsEmpty());
  });
}

KJ_TEST("a collection that finds a settle unanswered leaves the stores of dead buffers to it") {
  // A dead ArrayBuffer of 24 MiB and 10 MiB of other external memory put the count past 32 MiB;
  // the heap and the other external memory are under it. Of two collections in a call's scope
  // with no interrupt check between, the first asks for a settle and the second does not decide:
  // the buffer's store is the settle's to release. JavaScript then reaches the check, the settle
  // releases the store, and the JavaScript goes on.
  settleComponent(32, [](IsolateLimits& limits, v8::Isolate* isolate,
                          v8::Local<v8::Context> context, Collections&) {
    std::atomic<LimitCause> cause{LimitCause::NONE};
    CpuExecution execution(
        isolate, cause, limits.memoryState, limits.memory, 0, 0, 0, limits.identity);
    const auto before = limits.memory->external.load();
    {
      v8::HandleScope temporary(isolate);
      KJ_ASSERT(v8::ArrayBuffer::New(isolate, 24ull << 20)->ByteLength() == (24ull << 20));
    }
    v8::ExternalMemoryAccounter accounter;
    accounter.Increase(isolate, 10ull << 20);
    KJ_DEFER(accounter.Decrease(isolate, 10ull << 20));
    KJ_ASSERT(limits.memory->external.load() == before + (24ull << 20),
        limits.memory->external.load(), before);
    v8::HeapStatistics stats;
    isolate->GetHeapStatistics(&stats);
    const auto heapAndOther = stats.used_heap_size() + limits.memory->otherExternal();
    KJ_ASSERT(heapAndOther < (32ull << 20), heapAndOther);
    KJ_ASSERT(heapAndOther + limits.memory->external.load() >= (32ull << 20), heapAndOther);
    KJ_ASSERT(!limits.memory->settleRequested);
    limits.memory->afterCollection(v8::kGCTypeScavenge);
    KJ_EXPECT(limits.memory->settleRequested);
    limits.memory->afterCollection(v8::kGCTypeScavenge);
    KJ_EXPECT(limits.memoryState->load() == LimitCause::NONE);
    KJ_EXPECT(limits.memory->memoryDecisions == 0, limits.memory->memoryDecisions);
    KJ_EXPECT(limits.memory->settleRequested);
    const auto settles = limits.memory->settles;
    auto source = v8::String::NewFromUtf8Literal(
        isolate, "{ let sum = 0; for (let i = 0; i < 100000; i++) sum = (sum + i) | 0; }");
    v8::TryCatch caught(isolate);
    auto result = v8::Script::Compile(context, source).ToLocalChecked()->Run(context);
    KJ_EXPECT(!result.IsEmpty() && !caught.HasTerminated(), caught.HasTerminated());
    KJ_EXPECT(limits.memory->settles == settles + 1, limits.memory->settles, settles);
    KJ_EXPECT(!limits.memory->settleRequested);
    KJ_EXPECT(limits.memoryState->load() == LimitCause::NONE,
        unsigned(limits.memoryState->load()));
    KJ_EXPECT(limits.memory->external.load() == before, limits.memory->external.load(), before);
  });
}

KJ_TEST("a collection that finds a settle unanswered reads the other external memory as the count does") {
  // The heap figure is the heap and the count's other external memory. V8 keeps the bytes of
  // external strings out of the external memory it reports and in its heap statistics' external
  // memory; they do not lower the figure. A 4 MiB external string is alive, and external memory
  // the embedder reports brings the figure 1 MiB past the 32 MiB limit, with the heap far below.
  settleComponent(32, [](IsolateLimits& limits, v8::Isolate* isolate, v8::Local<v8::Context>,
                          Collections&) {
    std::atomic<LimitCause> cause{LimitCause::NONE};
    CpuExecution execution(
        isolate, cause, limits.memoryState, limits.memory, 0, 0, 0, limits.identity);
    struct Bytes final: v8::String::ExternalOneByteStringResource {
      std::string bytes = std::string(4ull << 20, 'x');
      const char* data() const override {
        return bytes.data();
      }
      size_t length() const override {
        return bytes.size();
      }
    };
    v8::HeapStatistics before;
    isolate->GetHeapStatistics(&before);
    const auto external = isolate->GetExternalMemory();
    auto string = v8::String::NewExternalOneByte(isolate, new Bytes).ToLocalChecked();
    v8::HeapStatistics stats;
    isolate->GetHeapStatistics(&stats);
    KJ_ASSERT(isolate->GetExternalMemory() == external, isolate->GetExternalMemory(), external);
    KJ_ASSERT(stats.external_memory() >= before.external_memory() + (4ull << 20),
        stats.external_memory(), before.external_memory());
    const auto other = limits.memory->otherExternal();
    KJ_ASSERT(stats.used_heap_size() + other < (16ull << 20), stats.used_heap_size(), other);
    const uint64_t added = (33ull << 20) - stats.used_heap_size() - other;
    v8::ExternalMemoryAccounter accounter;
    accounter.Increase(isolate, added);
    KJ_DEFER(accounter.Decrease(isolate, added));
    KJ_ASSERT(!limits.memory->settleRequested);
    limits.memory->afterCollection(v8::kGCTypeScavenge);
    KJ_EXPECT(limits.memory->settleRequested);
    KJ_EXPECT(limits.memoryState->load() == LimitCause::NONE);
    limits.memory->afterCollection(v8::kGCTypeScavenge);
    KJ_EXPECT(limits.memoryState->load() == LimitCause::MEMORY,
        unsigned(limits.memoryState->load()));
    KJ_EXPECT(limits.memory->memoryDecisions == 1, limits.memory->memoryDecisions);
    KJ_EXPECT(string->Length() == int(4ull << 20), string->Length());
    isolate->CancelTerminateExecution();
  });
}

KJ_TEST("the observation that ends an allocator refusal answers a settle asked for before it") {
  // A collection asked for a settle, and no interrupt check has run since. An allocation is then
  // refused, and the store that held the budget up is freed. The second full collection after the
  // refusal ends it with a settled observation, which finds that the refused store fits and
  // answers the settle: the call goes on, and no JavaScript settles later.
  settleComponent(32, [](IsolateLimits& limits, v8::Isolate* isolate,
                          v8::Local<v8::Context> context, Collections& counted) {
    auto probe = makeNoSettleProbe(isolate, context);
    std::atomic<LimitCause> cause{LimitCause::NONE};
    CpuExecution execution(
        isolate, cause, limits.memoryState, limits.memory, 0, 0, 0, limits.identity);
    auto* held = limits.memory->Allocate(12ull << 20);
    KJ_ASSERT(held != nullptr);
    BackingStoreRetryForTest retry(*limits.memory);
    KJ_ASSERT(limits.memory->Allocate(24ull << 20) == nullptr);
    KJ_ASSERT(
        limits.memory->refusedSize.load() == (24ull << 20), limits.memory->refusedSize.load());
    limits.memory->Free(held, 12ull << 20);
    limits.memory->requestSettle();
    KJ_ASSERT(limits.memory->settleRequested);
    isolate->LowMemoryNotification();
    KJ_EXPECT(limits.memory->refusedSize.load() == 0, limits.memory->refusedSize.load());
    KJ_EXPECT(!limits.memory->settleRequested);
    KJ_EXPECT(limits.memoryState->load() == LimitCause::NONE,
        unsigned(limits.memoryState->load()));
    execution.finish();
    expectNoSettleInJavaScript(limits, isolate, context, counted, probe);
  });
}

KJ_TEST("a nested call scope keeps the settle its outer call asked for") {
  // A nested scope runs within its outer call, under the same lock, where the interrupt asked for
  // is still pending. The request the outer call asked for stays while the nested scope runs; the
  // end of the nested scope, a host boundary, answers it, and the queued interrupt settles nothing
  // when JavaScript runs after the outer call.
  settleComponent(32, [](IsolateLimits& limits, v8::Isolate* isolate,
                          v8::Local<v8::Context> context, Collections& counted) {
    auto probe = makeNoSettleProbe(isolate, context);
    std::atomic<LimitCause> outerCause{LimitCause::NONE};
    CpuExecution outer(
        isolate, outerCause, limits.memoryState, limits.memory, 0, 0, 0, limits.identity);
    limits.memory->requestSettle();
    KJ_ASSERT(limits.memory->settleRequested);
    {
      std::atomic<LimitCause> innerCause{LimitCause::NONE};
      CpuExecution inner(
          isolate, innerCause, limits.memoryState, limits.memory, 0, 0, 0, limits.identity);
      KJ_EXPECT(limits.memory->settleRequested);
    }
    KJ_EXPECT(!limits.memory->settleRequested);
    outer.finish();
    expectNoSettleInJavaScript(limits, isolate, context, counted, probe);
  });
}

KJ_TEST("bytes the runtime wraps as an ArrayBuffer count in the budget's own memory") {
  // Without the V8 sandbox they are copied into a store from the isolate's allocator; with it,
  // only bytes that already lie in the isolate's sandbox are taken over, and these do not.
  auto& system = initializeV8();
  auto limitsOwner = kj::refcounted<IsolateLimits>(
      10000, 128, kj::str("\"workerId\":\"a/wrapped-bytes\","), nullptr, newGroup());
  auto& limits = *limitsOwner;
  StartupEntryIsolate isolate(system, limits.group, nullptr, kj::heap<jsg::IsolateObserver>(),
      jsg::defaultExternalStringAllocator(), limits.getCreateParams());
  isolate.runInLockScope([&](StartupEntryIsolate::Lock& lock) {
    limits.customizeIsolate(lock.v8Isolate);
    v8::HandleScope handles(lock.v8Isolate);
    auto context = v8::Context::New(lock.v8Isolate);
    v8::Context::Scope inContext(context);
    const auto before = limits.memory->external.load();
    const auto other = limits.memory->otherExternal();
    v8::Global<v8::ArrayBuffer> wrapped;
    {
      v8::HandleScope temporary(lock.v8Isolate);
      wrapped.Reset(lock.v8Isolate, lock.wrapBytes(kj::heapArray<kj::byte>(8ull << 20)));
    }
    KJ_EXPECT(limits.memory->external.load() == before + (8ull << 20),
        limits.memory->external.load(), before);
    KJ_EXPECT(limits.memory->otherExternal() == other, limits.memory->otherExternal(), other);
    wrapped.Reset();
    lock.v8Isolate->CollectAllGarbageAndSweepArrayBuffers();
    KJ_EXPECT(limits.memory->external.load() == before, limits.memory->external.load(), before);
  });
}

KJ_TEST("bytes the runtime wraps past the limit end the call with MEMORY and are not counted") {
  // A live ArrayBuffer of 32 MiB under a 64 MiB limit, then bytes of 48 MiB to wrap: the budget
  // refuses the copy's store. V8's collections on the refusal free nothing, and the budget
  // decides MEMORY; the store is not made, and the count is what it was.
  auto& system = initializeV8();
  auto limitsOwner = kj::refcounted<IsolateLimits>(
      10000, 64, kj::str("\"workerId\":\"a/wrapped-bytes-refused\","), nullptr, newGroup());
  auto& limits = *limitsOwner;
  StartupEntryIsolate isolate(system, limits.group, nullptr, kj::heap<jsg::IsolateObserver>(),
      jsg::defaultExternalStringAllocator(), limits.getCreateParams());
  isolate.runInLockScope([&](StartupEntryIsolate::Lock& lock) {
    auto* v8Isolate = lock.v8Isolate;
    limits.customizeIsolate(v8Isolate);
    v8::HandleScope handles(v8Isolate);
    auto context = v8::Context::New(v8Isolate);
    v8::Context::Scope inContext(context);
    v8::Global<v8::ArrayBuffer> kept(v8Isolate, v8::ArrayBuffer::New(v8Isolate, 32ull << 20));
    auto marks = installMarks(v8Isolate, context);
    auto wrap = v8::Function::New(context, [](const v8::FunctionCallbackInfo<v8::Value>& info) {
      jsg::liftKj(info, [&] {
        return jsg::Lock::from(info.GetIsolate()).wrapBytes(kj::heapArray<kj::byte>(48ull << 20));
      });
    }).ToLocalChecked();
    KJ_ASSERT(context->Global()
                  ->Set(context, v8::String::NewFromUtf8Literal(v8Isolate, "wrap"), wrap)
                  .FromJust());
    KJ_ASSERT(limits.memoryState->load() == LimitCause::NONE);
    const auto before = limits.memory->external.load();
    const auto refusals = limits.memory->allocationRefusals;
    v8::TryCatch caught(v8Isolate);
    auto result = compileForCall(
        context, "try { wrap(); marks[1] = 1; } catch (e) { marks[0] = 1; } marks[2] = 1;")
                      ->Run(context);
    // The refusal ends the call by termination, which JavaScript cannot catch: nothing after it
    // runs.
    KJ_EXPECT(limits.memoryState->load() == LimitCause::MEMORY,
        unsigned(limits.memoryState->load()));
    KJ_EXPECT(result.IsEmpty());
    KJ_EXPECT(caught.HasTerminated(), caught.HasCaught());
    expectNoMarks(marks);
    KJ_EXPECT(limits.memory->allocationRefusals > refusals, limits.memory->allocationRefusals);
    KJ_EXPECT(limits.memory->external.load() == before, limits.memory->external.load(), before);
    caught.Reset();
    v8Isolate->CancelTerminateExecution();
    KJ_EXPECT(v8::Local<v8::ArrayBuffer>::New(v8Isolate, kept)->ByteLength() == (32ull << 20));
    kept.Reset();
  });
}

// One of the functions through which the Rust bindings make ArrayBuffers and typed arrays from Rust
// data, under a 64 MiB limit with a live ArrayBuffer of 32 MiB, asked for 48 MiB: the budget
// refuses the store, and decides MEMORY as for bytes the runtime wraps. The function returns an
// empty handle with a RangeError pending, and the count is what it was.
void expectRustBindingStoreRefused(kj::StringPtr name,
    kj::FunctionParam<::workerd::rust::jsg::MaybeLocal(v8::Isolate*, size_t)> make) {
  auto& system = initializeV8();
  auto limitsOwner = kj::refcounted<IsolateLimits>(
      10000, 64, kj::str("\"workerId\":\"a/rust-binding-refused\","), nullptr, newGroup());
  auto& limits = *limitsOwner;
  StartupEntryIsolate isolate(system, limits.group, nullptr, kj::heap<jsg::IsolateObserver>(),
      jsg::defaultExternalStringAllocator(), limits.getCreateParams());
  isolate.runInLockScope([&](StartupEntryIsolate::Lock& lock) {
    auto* v8Isolate = lock.v8Isolate;
    limits.customizeIsolate(v8Isolate);
    v8::HandleScope handles(v8Isolate);
    auto context = v8::Context::New(v8Isolate);
    v8::Context::Scope inContext(context);
    v8::Global<v8::ArrayBuffer> kept(v8Isolate, v8::ArrayBuffer::New(v8Isolate, 32ull << 20));
    KJ_ASSERT(limits.memoryState->load() == LimitCause::NONE, name);
    const auto before = limits.memory->external.load();
    const auto refusals = limits.memory->allocationRefusals;
    v8::TryCatch caught(v8Isolate);
    auto made = make(v8Isolate, 48ull << 20);
    KJ_EXPECT(made.ptr == 0, name);
    KJ_EXPECT(!caught.HasTerminated() && caught.HasCaught(), name, caught.HasTerminated(),
        caught.HasCaught());
    KJ_EXPECT(limits.memoryState->load() == LimitCause::MEMORY, name,
        unsigned(limits.memoryState->load()));
    KJ_EXPECT(limits.memory->allocationRefusals > refusals, name,
        limits.memory->allocationRefusals);
    KJ_EXPECT(limits.memory->external.load() == before, name, limits.memory->external.load(),
        before);
    auto exception = caught.Exception();
    // JavaScript after the RangeError runs only to V8's next interrupt check.
    caught.Reset();
    auto after = v8::Script::Compile(context,
        v8::String::NewFromUtf8Literal(
            v8Isolate, "let sum = 0; for (let i = 0; i < 100000; i++) sum = (sum + i) | 0; sum"))
                     .ToLocalChecked()
                     ->Run(context);
    KJ_EXPECT(after.IsEmpty() && caught.HasTerminated(), name, caught.HasTerminated());
    caught.Reset();
    v8Isolate->CancelTerminateExecution();
    v8::String::Utf8Value text(v8Isolate, exception);
    kj::StringPtr thrown = *text == nullptr ? "(none)"_kj : kj::StringPtr(*text);
    KJ_EXPECT(thrown == "RangeError: Failed to allocate ArrayBuffer backing store", name, thrown);
    KJ_EXPECT(
        v8::Local<v8::ArrayBuffer>::New(v8Isolate, kept)->ByteLength() == (32ull << 20), name);
    kept.Reset();
  });
}

KJ_TEST("a store the budget refuses fails a Rust binding's call with a RangeError, uncounted") {
  constexpr size_t ASKED = 48ull << 20;
  auto bytes = kj::heapArray<kj::byte>(ASKED);
  auto doubles = kj::heapArray<double>(ASKED / sizeof(double));
  expectRustBindingStoreRefused("local_new_array_buffer", [&](v8::Isolate* isolate, size_t length) {
    return ::workerd::rust::jsg::local_new_array_buffer(isolate, bytes.begin(), length);
  });
  expectRustBindingStoreRefused(
      "local_new_array_buffer_empty", [](v8::Isolate* isolate, size_t length) {
    return ::workerd::rust::jsg::local_new_array_buffer_empty(isolate, length);
  });
  expectRustBindingStoreRefused("local_new_uint8_array", [&](v8::Isolate* isolate, size_t length) {
    return ::workerd::rust::jsg::local_new_uint8_array(isolate, bytes.begin(), length);
  });
  expectRustBindingStoreRefused(
      "local_new_float64_array", [&](v8::Isolate* isolate, size_t length) {
    return ::workerd::rust::jsg::local_new_float64_array(
        isolate, doubles.begin(), length / sizeof(double));
  });
}

// The Rust side's jsg::Lock::try_catch() decides with catch_exception(): an exception caught while
// a termination is requested and has not taken effect yet is not handed back, and the TryCatch
// holds the termination; without a request the exception is handed back.
KJ_TEST("the Rust bindings' catch hands back no exception while a termination is requested") {
  initializeV8();
  auto limitsOwner = kj::refcounted<IsolateLimits>(10000, 32, kj::str("\"workerId\":\"a/rust-catch\","), nullptr, newGroup());
  auto& limits = *limitsOwner;
  auto* isolate = v8::Isolate::New(limits.group, limits.getCreateParams());
  KJ_DEFER(isolate->Dispose());
  customizeEntered(limits, isolate);
  v8::Locker locker(isolate);
  v8::Isolate::Scope entered(isolate);
  v8::HandleScope handles(isolate);
  auto context = v8::Context::New(isolate);
  v8::Context::Scope inContext(context);
  for (bool request: {false, true}) {
    KJ_CONTEXT(request);
    {
      v8::TryCatch caught(isolate);
      KJ_EXPECT(compileForCall(context, "throw new RangeError('refused')")->Run(context).IsEmpty());
      KJ_ASSERT(caught.HasCaught() && caught.CanContinue());
      if (request) isolate->TerminateExecution();
      ::workerd::rust::jsg::MaybeLocal exception{};
      const bool handed = ::workerd::rust::jsg::catch_exception(caught, exception);
      KJ_EXPECT(handed == !request);
      KJ_EXPECT((exception.ptr != 0) == !request);
      KJ_EXPECT(caught.HasTerminated() == request, caught.HasTerminated());
    }
    isolate->CancelTerminateExecution();
    KJ_EXPECT(!isolate->IsExecutionTerminating());
  }
}

// A module like WASM_GROW_MODULE whose grow(pages) stores what memory.grow returned at address 0
// of the memory, then returns 7: the store is the instruction after the memory.grow.
#define WASM_GROW_AND_STORE_MODULE                                                                 \
  "new WebAssembly.Module(new Uint8Array([0,97,115,109,1,0,0,0, 1,6,1,96,1,127,1,127,"             \
  " 2,16,1,1,109,6,109,101,109,111,114,121,2,1,1,128,128,1, 3,2,1,0, 7,8,1,4,103,114,111,119,0,0," \
  " 10,15,1,13,0,65,0,32,0,64,0,54,2,0,65,7,11]))"

// A module whose own memory has 1,024 pages (64 MiB).
#define WASM_OWN_MEMORY_MODULE                                                                     \
  "new WebAssembly.Module(new Uint8Array([0,97,115,109,1,0,0,0, 5,4,1,0,128,8]))"

// A module like WASM_GROW_MODULE whose grow(pages) runs memory.grow inside a try with a catch_all
// handler that stores 1 at address 0 of the memory, stores 2 there after the try, and returns what
// memory.grow returned.
#define WASM_GROW_CATCH_ALL_MODULE                                                                 \
  "new WebAssembly.Module(new Uint8Array([0,97,115,109,1,0,0,0, 1,6,1,96,1,127,1,127,"             \
  " 2,16,1,1,109,6,109,101,109,111,114,121,2,1,1,128,128,1, 3,2,1,0, 7,8,1,4,103,114,111,119,0,0," \
  " 10,32,1,30,1,1,127,6,64,32,0,64,0,33,1,25,65,0,65,1,54,2,0,11,65,0,65,2,54,2,0,32,1,11]))"

// Each refusal shape inside try/catch with a mark after the refused operation, in its catch block
// and after the statement: the refusal records MEMORY and requests termination, and the call ends
// there; no mark is set, and memory.grow in WebAssembly runs no instruction after it, neither a
// catch_all handler nor the code after its try. The shapes fail as specified when nothing is
// decided (see the next test but one).
KJ_TEST("a refused allocation or growth ends the call before a catch block or the code after it") {
  struct Shape {
    kj::StringPtr setup;
    kj::StringPtr code;
  };
  const Shape shapes[] = {
    {""_kj,
      "const b = new ArrayBuffer(0, {maxByteLength: 256 * 1024 * 1024});"
      "try { b.resize(64 * 1024 * 1024); marks[1] = 1; } catch (e) { marks[0] = 1; } marks[2] = 1;"_kj},
    {""_kj,
      "const b = new SharedArrayBuffer(0, {maxByteLength: 256 * 1024 * 1024});"
      "try { b.grow(64 * 1024 * 1024); marks[1] = 1; } catch (e) { marks[0] = 1; } marks[2] = 1;"_kj},
    {"globalThis.memory = new WebAssembly.Memory({initial: 1, maximum: 16384});"
     "new Int32Array(memory.buffer)[0] = 0x55;"_kj,
      "try { memory.grow(1024); marks[1] = 1; } catch (e) { marks[0] = 1; } marks[2] = 1;"_kj},
    {"globalThis.memory = new WebAssembly.Memory({initial: 1, maximum: 16384});"
     "new Int32Array(memory.buffer)[0] = 0x55;"
     "globalThis.grow = new WebAssembly.Instance(" WASM_GROW_AND_STORE_MODULE
     ", {m: {memory}}).exports.grow;"_kj,
      "try { grow(1024); marks[1] = 1; } catch (e) { marks[0] = 1; } marks[2] = 1;"_kj},
    {"globalThis.memory = new WebAssembly.Memory({initial: 1, maximum: 16384});"
     "new Int32Array(memory.buffer)[0] = 0x55;"
     "globalThis.grow = new WebAssembly.Instance(" WASM_GROW_CATCH_ALL_MODULE
     ", {m: {memory}}).exports.grow;"_kj,
      "try { grow(1024); marks[1] = 1; } catch (e) { marks[0] = 1; } marks[2] = 1;"_kj},
    {""_kj,
      "try { new WebAssembly.Memory({initial: 1024}); marks[1] = 1; } catch (e) { marks[0] = 1; }"
      " marks[2] = 1;"_kj},
    {"globalThis.module = " WASM_OWN_MEMORY_MODULE ";"_kj,
      "try { new WebAssembly.Instance(module); marks[1] = 1; } catch (e) { marks[0] = 1; }"
      " marks[2] = 1;"_kj},
    {"globalThis.module = " WASM_OWN_MEMORY_MODULE ";"_kj,
      "try { const p = WebAssembly.instantiate(module); marks[1] = 1;"
      " p.then(() => { marks[3] = 1; }, () => { marks[3] = 1; }); } catch (e) { marks[0] = 1; }"
      " marks[2] = 1;"_kj},
  };
  for (auto& shape: shapes) {
    KJ_CONTEXT(shape.code);
    allocationComponent(shape.code, shape.setup, true);
  }
}

// A constructor reads `new.target.prototype`, which a Proxy can trap with JavaScript. V8 reads it
// before it allocates the store: the trap never runs after the refusal has decided MEMORY.
KJ_TEST("a refused store runs no prototype trap after the decision") {
  for (kj::StringPtr constructor: {"ArrayBuffer"_kj, "Uint8Array"_kj}) {
    KJ_CONTEXT(constructor);
    allocationComponent(
        kj::str("const target = new Proxy(function() {}, {get(t, k, r) {"
                " if (decidedForTest()) marks[3] = 1; return Reflect.get(t, k, r); }});"
                "try { Reflect.construct(",
            constructor,
            ", [64 * 1024 * 1024], target); marks[1] = 1; }"
            " catch (e) { marks[0] = 1; } marks[2] = 1;"),
        ""_kj, true);
  }
}

// Failures that decide nothing keep their specified behaviour inside a call: an invalid length,
// growth past a declared maximum (a RangeError, or -1 from memory.grow, also inside a try with a
// catch_all handler, which does not run) and allocations within the limit. JavaScript catches them and goes on, and the call completes with no cause.
KJ_TEST("failures that decide nothing are still caught inside a call") {
  initializeV8();
  auto limitsOwner = kj::refcounted<IsolateLimits>(10000, 32, kj::str("\"workerId\":\"a/undecided\","), nullptr, newGroup());
  auto& limits = *limitsOwner;
  auto* isolate = v8::Isolate::New(limits.group, limits.getCreateParams());
  KJ_DEFER(isolate->Dispose());
  customizeEntered(limits, isolate);
  v8::Locker locker(isolate);
  v8::Isolate::Scope entered(isolate);
  v8::HandleScope handles(isolate);
  auto context = v8::Context::New(isolate);
  v8::Context::Scope inContext(context);
  std::atomic<LimitCause> cause{LimitCause::NONE};
  CpuExecution execution(
      isolate, cause, limits.memoryState, limits.memory, 0, 10000, 32, limits.identity);
  v8::TryCatch caught(isolate);
  auto result = compileForCall(context,
      "let n = 0;"
      "try { new ArrayBuffer(-1); } catch (e) { if (e instanceof RangeError) n++; }"
      "const b = new ArrayBuffer(16, {maxByteLength: 32});"
      "try { b.resize(64); } catch (e) { if (e instanceof RangeError) n++; }"
      "const memory = new WebAssembly.Memory({initial: 1, maximum: 2});"
      "try { memory.grow(2); } catch (e) { if (e instanceof RangeError) n++; }"
      "const grow = new WebAssembly.Instance(" WASM_GROW_MODULE ", {m: {memory}}).exports.grow;"
      "if (grow(2) === -1) n++;"
      "const growCatchAll = new WebAssembly.Instance(" WASM_GROW_CATCH_ALL_MODULE
      ", {m: {memory}}).exports.grow;"
      "if (growCatchAll(2) === -1 && new Int32Array(memory.buffer)[0] === 2) n++;"
      "for (let i = 0; i < 256; i++) new Uint8Array(1024 * 1024).fill(1);"
      "n++; n")
                    ->Run(context);
  KJ_EXPECT(cause.load() == LimitCause::NONE, unsigned(cause.load()));
  KJ_EXPECT(limits.memoryState->load() == LimitCause::NONE, unsigned(limits.memoryState->load()));
  KJ_EXPECT(!caught.HasCaught());
  KJ_ASSERT(!result.IsEmpty());
  KJ_EXPECT(result.ToLocalChecked()->Int32Value(context).FromJust() == 6);
  caught.Reset();
  execution.finish();
}

// A store the runtime makes for a Worker (JsArrayBuffer::create() with a null result on failure),
// refused past the limit: the call ends by termination with MEMORY, not with the RangeError the
// runtime would throw, and the count is what it was.
KJ_TEST("a store the runtime makes past the limit ends the call with MEMORY") {
  auto& system = initializeV8();
  NeighborIsolate neighbor;
  neighbor.check();
  auto limitsOwner = kj::refcounted<IsolateLimits>(
      10000, 32, kj::str("\"workerId\":\"a/runtime-store-refused\","), nullptr, newGroup());
  auto& limits = *limitsOwner;
  StartupEntryIsolate isolate(system, limits.group, nullptr, kj::heap<jsg::IsolateObserver>(),
      jsg::defaultExternalStringAllocator(), limits.getCreateParams());
  isolate.runInLockScope([&](StartupEntryIsolate::Lock& lock) {
    auto* v8Isolate = lock.v8Isolate;
    limits.customizeIsolate(v8Isolate);
    v8::HandleScope handles(v8Isolate);
    auto context = v8::Context::New(v8Isolate);
    v8::Context::Scope inContext(context);
    auto marks = installMarks(v8Isolate, context);
    auto make = v8::Function::New(context, [](const v8::FunctionCallbackInfo<v8::Value>& info) {
      jsg::liftKj(info, [&]() -> v8::Local<v8::Value> {
        auto& js = jsg::Lock::from(info.GetIsolate());
        return jsg::JsArrayBuffer::create(js, 64ull << 20);
      });
    }).ToLocalChecked();
    KJ_ASSERT(context->Global()
                  ->Set(context, v8::String::NewFromUtf8Literal(v8Isolate, "makeForTest"), make)
                  .FromJust());
    KJ_ASSERT(limits.memoryState->load() == LimitCause::NONE);
    const auto before = limits.memory->external.load();
    {
      std::atomic<LimitCause> cause{LimitCause::NONE};
      CpuExecution execution(
          v8Isolate, cause, limits.memoryState, limits.memory, 0, 10000, 32, limits.identity);
      v8::TryCatch caught(v8Isolate);
      auto result = compileForCall(
          context, "try { makeForTest(); marks[1] = 1; } catch (e) { marks[0] = 1; } marks[2] = 1;")
                        ->Run(context);
      KJ_EXPECT(
          limits.memoryState->load() == LimitCause::MEMORY, unsigned(limits.memoryState->load()));
      KJ_EXPECT(result.IsEmpty());
      KJ_EXPECT(caught.HasTerminated(), caught.HasCaught());
      expectNoMarks(marks);
      KJ_EXPECT(limits.memory->external.load() == before, limits.memory->external.load(), before);
      caught.Reset();
      execution.finish();
    }
    KJ_EXPECT(!v8Isolate->IsExecutionTerminating());
  });
  neighbor.check();
}

// Under process pressure every store is refused, and the last-resort collection's callback records
// the process cause and requests termination. A stream read whose buffer is refused
// (ByteQueue::Consumer::drainingRead(), which turns a refusal into a rejected promise) ends the
// call by termination with that cause; with room again, the next call on the same isolate runs
// normally.
KJ_TEST("a stream read whose buffer is refused ends the call with the process cause") {
  auto& system = initializeV8();
  NeighborIsolate neighborIsolate;
  neighborIsolate.check();
  auto resources =
      std::make_shared<ResourceBudget>(1ull << 30, 4, 1, ResourceBudget::ReclaimMode::NONE);
  auto reservation = std::make_shared<ResourceReservation>(resources, 128);
  ResourceReservation neighbor(resources, 128);
  KJ_ASSERT(reservation->registerPreparation());
  KJ_ASSERT(neighbor.registerPreparation());
  auto limitsOwner = kj::refcounted<IsolateLimits>(
      10000, 128, kj::str("\"workerId\":\"a/stream-read-refused\","), reservation, newGroup());
  auto& limits = *limitsOwner;
  StartupEntryIsolate isolate(system, limits.group, nullptr, kj::heap<jsg::IsolateObserver>(),
      jsg::defaultExternalStringAllocator(), limits.getCreateParams());
  isolate.runInLockScope([&](StartupEntryIsolate::Lock& lock) {
    auto* v8Isolate = lock.v8Isolate;
    limits.customizeIsolate(v8Isolate);
    v8::HandleScope handles(v8Isolate);
    auto context = lock.newContext<StartupEntryGlobal>().getHandle(lock);
    v8::Context::Scope inContext(context);
    auto marks = installMarks(v8Isolate, context);
    api::ByteQueue queue(2);
    api::ByteQueue::Consumer consumer(queue);
    auto read = v8::Function::New(context,
        [](const v8::FunctionCallbackInfo<v8::Value>& info) {
      jsg::liftKj(info, [&]() -> v8::Local<v8::Value> {
        auto& consumer = *static_cast<api::ByteQueue::Consumer*>(
            info.DataV2().As<v8::Value>().As<v8::External>()->Value(
                v8::kExternalPointerTypeTagDefault));
        auto& js = jsg::Lock::from(info.GetIsolate());
        return consumer.drainingRead(js).consumeHandle(js);
      });
    }, v8::External::New(v8Isolate, &consumer, v8::kExternalPointerTypeTagDefault))
                    .ToLocalChecked();
    KJ_ASSERT(context->Global()
                  ->Set(context, v8::String::NewFromUtf8Literal(v8Isolate, "readForTest"), read)
                  .FromJust());
    const auto filled = resources->memoryMaximum - resources->memoryReserved.load();
    KJ_ASSERT(neighbor.allocateExternal(filled));
    const auto before = limits.memory->external.load();
    {
      std::atomic<LimitCause> cause{LimitCause::NONE};
      CpuExecution execution(
          v8Isolate, cause, limits.memoryState, limits.memory, 0, 10000, 128, limits.identity);
      v8::TryCatch caught(v8Isolate);
      auto result = compileForCall(context,
          "try { const p = readForTest(); marks[1] = 1;"
          " p.then(() => { marks[3] = 1; }, () => { marks[3] = 1; }); }"
          " catch (e) { marks[0] = 1; } marks[2] = 1;")
                        ->Run(context);
      KJ_EXPECT(cause.load() == LimitCause::PROCESS_MEMORY, unsigned(cause.load()));
      KJ_EXPECT(result.IsEmpty());
      KJ_EXPECT(caught.HasTerminated(), caught.HasCaught());
      expectNoMarks(marks);
      KJ_EXPECT(limits.memory->external.load() == before, limits.memory->external.load(), before);
      caught.Reset();
      execution.finish();
    }
    KJ_EXPECT(!v8Isolate->IsExecutionTerminating());
    KJ_EXPECT(limits.memoryState->load() == LimitCause::NONE, unsigned(limits.memoryState->load()));
    neighbor.freeExternal(filled);
    {
      std::atomic<LimitCause> cause{LimitCause::NONE};
      CpuExecution execution(
          v8Isolate, cause, limits.memoryState, limits.memory, 0, 10000, 128, limits.identity);
      v8::TryCatch caught(v8Isolate);
      auto next =
          compileForCall(context, "marks[1] = 6 * 7; new Uint8Array(16384).length")->Run(context);
      KJ_EXPECT(!caught.HasCaught());
      KJ_ASSERT(!next.IsEmpty());
      KJ_EXPECT(next.ToLocalChecked()->Int32Value(context).FromJust() == 16384);
      KJ_EXPECT(static_cast<const int32_t*>(marks->Data())[1] == 42);
      KJ_EXPECT(cause.load() == LimitCause::NONE, unsigned(cause.load()));
      caught.Reset();
      execution.finish();
    }
  });
  neighborIsolate.check();
}

// A CPU limit's termination, requested while the Worker runs (here by a native function, as the
// limit's timer would), comes before an exception the Worker throws inside try/catch: the call ends
// with the CPU cause, no catch or finally block runs, and the next call on the isolate runs
// normally.
KJ_TEST("a throw inside try/catch while a CPU termination is pending ends the call with CPU") {
  initializeV8();
  NeighborIsolate neighbor;
  neighbor.check();
  auto limitsOwner = kj::refcounted<IsolateLimits>(1000, 32, kj::str("\"workerId\":\"a/cpu-throw\","), nullptr, newGroup());
  auto& limits = *limitsOwner;
  auto* isolate = v8::Isolate::New(limits.group, limits.getCreateParams());
  KJ_DEFER(isolate->Dispose());
  customizeEntered(limits, isolate);
  v8::Locker locker(isolate);
  v8::Isolate::Scope entered(isolate);
  v8::HandleScope handles(isolate);
  auto context = v8::Context::New(isolate);
  v8::Context::Scope inContext(context);
  auto marks = installMarks(isolate, context);
  std::atomic<LimitCause> cause{LimitCause::NONE};
  auto expire = v8::Function::New(context,
      [](const v8::FunctionCallbackInfo<v8::Value>& info) {
    static_cast<std::atomic<LimitCause>*>(
        info.DataV2().As<v8::Value>().As<v8::External>()->Value(v8::kExternalPointerTypeTagDefault))
        ->store(LimitCause::CPU);
    info.GetIsolate()->TerminateExecution();
  }, v8::External::New(isolate, &cause, v8::kExternalPointerTypeTagDefault))
                    .ToLocalChecked();
  KJ_ASSERT(context->Global()
                ->Set(context, v8::String::NewFromUtf8Literal(isolate, "expireForTest"), expire)
                .FromJust());
  {
    CpuExecution execution(
        isolate, cause, limits.memoryState, nullptr, 0, 1000, 32, limits.identity);
    v8::TryCatch caught(isolate);
    auto result = compileForCall(context,
        "try { expireForTest(); throw new Error('tenant'); } catch (e) { marks[0] = 1; }"
        " finally { marks[3] = 1; } marks[2] = 1;")
                      ->Run(context);
    KJ_EXPECT(cause.load() == LimitCause::CPU, unsigned(cause.load()));
    KJ_EXPECT(result.IsEmpty());
    KJ_EXPECT(caught.HasTerminated(), caught.HasCaught());
    expectNoMarks(marks);
    caught.Reset();
    execution.finish();
  }
  KJ_EXPECT(!isolate->IsExecutionTerminating());
  {
    std::atomic<LimitCause> nextCause{LimitCause::NONE};
    CpuExecution execution(
        isolate, nextCause, limits.memoryState, nullptr, 0, 1000, 32, limits.identity);
    v8::TryCatch caught(isolate);
    auto next = compileForCall(context, "marks[1] = 6 * 7")->Run(context);
    KJ_EXPECT(!caught.HasCaught());
    KJ_ASSERT(!next.IsEmpty());
    KJ_EXPECT(next.ToLocalChecked()->Int32Value(context).FromJust() == 42);
    KJ_EXPECT(nextCause.load() == LimitCause::NONE, unsigned(nextCause.load()));
    caught.Reset();
    execution.finish();
  }
  neighbor.check();
}

// A scope nested in a call (the scope of a dynamic import, of logging or of the inspector) that
// ends while the Worker's memory state is MEMORY, or while the call has a cause, leaves the
// pending termination in place: the call's next JavaScript does not run. In a call without a
// cause, a nested scope that ended for a cause of its own cancels its termination, and the call
// goes on.
KJ_TEST("a nested scope leaves a call's pending termination in place") {
  auto& system = initializeV8();
  enum class Case { MEMORY_STATE, CALL_CAUSE, OWN_CAUSE_ONLY };
  for (auto which: {Case::MEMORY_STATE, Case::CALL_CAUSE, Case::OWN_CAUSE_ONLY}) {
    KJ_CONTEXT(unsigned(which));
    auto limitsOwner = kj::refcounted<IsolateLimits>(
        10000, 32, kj::str("\"workerId\":\"a/nested-scope\","), nullptr, newGroup());
    auto& limits = *limitsOwner;
    StartupEntryIsolate isolate(system, limits.group, nullptr, kj::heap<jsg::IsolateObserver>(),
        jsg::defaultExternalStringAllocator(), limits.getCreateParams());
    isolate.runInLockScope([&](StartupEntryIsolate::Lock& lock) {
      auto* v8Isolate = lock.v8Isolate;
      limits.customizeIsolate(v8Isolate);
      v8::HandleScope handles(v8Isolate);
      auto context = v8::Context::New(v8Isolate);
      v8::Context::Scope inContext(context);
      std::atomic<LimitCause> cause{LimitCause::NONE};
      CpuExecution execution(
          v8Isolate, cause, limits.memoryState, limits.memory, 0, 10000, 32, limits.identity);
      if (which == Case::MEMORY_STATE) {
        // The budget has decided MEMORY and requested termination.
        limits.memoryState->store(LimitCause::MEMORY);
        v8Isolate->TerminateExecution();
        kj::OneOf<kj::Exception, kj::Duration> result;
        { auto scope = limits.enterLoggingJs(lock, result); }
        KJ_EXPECT(result.is<kj::Exception>());
      } else {
        if (which == Case::CALL_CAUSE) {
          cause.store(LimitCause::CPU);
          v8Isolate->TerminateExecution();
        }
        // The scope every nested scope holds, ended for a cause of its own.
        std::atomic<LimitCause> innerCause{LimitCause::NONE};
        CpuExecution inner(v8Isolate, innerCause, limits.memoryState, limits.memory, 0, 10000, 32,
            limits.identity);
        innerCause.store(LimitCause::CPU);
        v8Isolate->TerminateExecution();
        inner.finish();
      }
      v8::TryCatch caught(v8Isolate);
      auto next = compileForCall(context, "6 * 7")->Run(context);
      if (which == Case::OWN_CAUSE_ONLY) {
        KJ_EXPECT(!caught.HasCaught());
        KJ_EXPECT(!next.IsEmpty());
      } else {
        KJ_EXPECT(next.IsEmpty());
        KJ_EXPECT(caught.HasTerminated(), caught.HasCaught());
      }
      caught.Reset();
      execution.finish();
      KJ_EXPECT(!v8Isolate->IsExecutionTerminating());
    });
  }
}

// The watchdog can decide a cause for the call while a scope nested in it ends: between the
// scope's reading of the call's cause and its cancelling of its own termination, for example
// during the collection that a scope ended by process pressure runs. The call's next JavaScript
// still ends by termination.
KJ_TEST("a cause decided for the call while a nested scope ends still ends the call") {
  auto& system = initializeV8();
  auto limitsOwner = kj::refcounted<IsolateLimits>(
      10000, 32, kj::str("\"workerId\":\"a/nested-scope-race\","), nullptr, newGroup());
  auto& limits = *limitsOwner;
  StartupEntryIsolate isolate(system, limits.group, nullptr, kj::heap<jsg::IsolateObserver>(),
      jsg::defaultExternalStringAllocator(), limits.getCreateParams());
  isolate.runInLockScope([&](StartupEntryIsolate::Lock& lock) {
    auto* v8Isolate = lock.v8Isolate;
    limits.customizeIsolate(v8Isolate);
    v8::HandleScope handles(v8Isolate);
    auto context = v8::Context::New(v8Isolate);
    v8::Context::Scope inContext(context);
    std::atomic<LimitCause> cause{LimitCause::NONE};
    CpuExecution execution(
        v8Isolate, cause, limits.memoryState, limits.memory, 0, 10000, 32, limits.identity);
    // As the watchdog decides: the cause first, then the request.
    struct Decision {
      std::atomic<LimitCause>* cause;
      bool made = false;
    } decision{&cause};
    auto decide = [](v8::Isolate* isolate, v8::GCType, v8::GCCallbackFlags, void* data) {
      auto& decision = *static_cast<Decision*>(data);
      if (decision.made) return;
      decision.made = true;
      decision.cause->store(LimitCause::CPU);
      isolate->TerminateExecution();
    };
    {
      // A nested scope that process pressure ended: its finish() collects.
      std::atomic<LimitCause> innerCause{LimitCause::NONE};
      CpuExecution inner(
          v8Isolate, innerCause, limits.memoryState, limits.memory, 0, 10000, 32, limits.identity);
      innerCause.store(LimitCause::PROCESS_MEMORY);
      v8Isolate->TerminateExecution();
      v8Isolate->AddGCEpilogueCallback(decide, &decision);
      inner.finish();
      v8Isolate->RemoveGCEpilogueCallback(decide, &decision);
    }
    KJ_EXPECT(decision.made);
    v8::TryCatch caught(v8Isolate);
    auto next = compileForCall(context, "6 * 7")->Run(context);
    KJ_EXPECT(next.IsEmpty());
    KJ_EXPECT(caught.HasTerminated(), caught.HasCaught());
    KJ_EXPECT(cause.load() == LimitCause::CPU);
    caught.Reset();
    execution.finish();
    KJ_EXPECT(!v8Isolate->IsExecutionTerminating());
  });
}

KJ_TEST("each collection refreshes process heap during a turn") {
  initializeV8();
  auto budget =
      std::make_shared<ResourceBudget>(1ull << 30, 4, 1, ResourceBudget::ReclaimMode::NONE);
  auto reservation = std::make_shared<ResourceReservation>(budget, 128);
  KJ_ASSERT(reservation->registerPreparation());
  auto limitsOwner = kj::refcounted<IsolateLimits>(
      10000, 128, kj::str("\"workerId\":\"a/heap-refresh\","), reservation, newGroup());
  auto& limits = *limitsOwner;
  auto* isolate = v8::Isolate::New(limits.group, limits.getCreateParams());
  KJ_DEFER(isolate->Dispose());
  customizeEntered(limits, isolate);
  v8::Locker locker(isolate);
  v8::Isolate::Scope entered(isolate);
  v8::HandleScope handles(isolate);
  auto context = v8::Context::New(isolate);
  v8::Context::Scope inContext(context);
  limits.memory->observe();
  auto before = reservation->heap;
  auto source =
      v8::String::NewFromUtf8Literal(isolate, "globalThis.kept=new Array(4*1024*1024).fill(7);");
  KJ_ASSERT(!v8::Script::Compile(context, source).ToLocalChecked()->Run(context).IsEmpty());
  isolate->LowMemoryNotification();
  v8::HeapStatistics stats;
  isolate->GetHeapStatistics(&stats);
  KJ_ASSERT(stats.total_heap_size() > before + (8ull << 20));
  KJ_EXPECT(
      reservation->heap == stats.total_heap_size(), reservation->heap, stats.total_heap_size());
  KJ_EXPECT(reservation->heap > before + (8ull << 20), before, reservation->heap);
  KJ_EXPECT(limits.memoryState->load() == LimitCause::NONE);
}

KJ_TEST(
    "backing-store retry records end with their scope and nested stores preserve the outer record") {
  initializeV8();
  auto state = std::make_shared<std::atomic<LimitCause>>(LimitCause::NONE);
  auto budget = std::make_shared<MemoryBudget>(1, state, nullptr, newGroup());
  constexpr size_t HELD = 768 << 10;
  auto* held = budget->Allocate(HELD);
  KJ_ASSERT(held != nullptr);
  KJ_DEFER(budget->Free(held, HELD));
  for (bool initialized: {false, true}) {
    auto allocate = [&](size_t size) {
      return initialized ? budget->Allocate(size) : budget->AllocateUninitialized(size);
    };
    KJ_EXPECT(allocate(512 << 10) == nullptr);
    KJ_EXPECT(budget->refusedSize.load() == 0);
    {
      BackingStoreRetryForTest outer(*budget);
      KJ_ASSERT(allocate(512 << 10) == nullptr);
      KJ_ASSERT(budget->refusedSize.load() == (512 << 10));
      // An outer retry has completed one collection before a nested store starts.
      budget->refusedFullCollections.store(1);
      {
        BackingStoreRetryForTest inner(*budget);
        KJ_EXPECT(budget->refusedSize.load() == 0);
        KJ_EXPECT(budget->refusedFullCollections.load() == 0);
        KJ_EXPECT(allocate(384 << 10) == nullptr);
        KJ_EXPECT(budget->refusedSize.load() == (384 << 10));
      }
      KJ_EXPECT(budget->refusedSize.load() == (512 << 10));
      KJ_EXPECT(budget->refusedFullCollections.load() == 1);
      BudgetStringAllocator strings(budget);
      KJ_EXPECT(strings.allocate(512 << 10) == nullptr);
      auto* text = strings.allocate(16);
      KJ_ASSERT(text != nullptr);
      strings.deallocate(text, 16);
      KJ_EXPECT(budget->refusedSize.load() == (512 << 10));
      KJ_EXPECT(budget->refusedFullCollections.load() == 1);
    }
    KJ_EXPECT(budget->refusedSize.load() == 0);
    KJ_EXPECT(budget->refusedFullCollections.load() == 0);
    KJ_EXPECT(state->load() == LimitCause::NONE);
  }
}

enum class RefusalBoundaryForTest { COLLECTIONS_AND_SETTLE, FINISH_COLLECTION };
void refusalBoundaryComponent(RefusalBoundaryForTest boundary) {
  initializeV8();
  auto limitsOwner = kj::refcounted<IsolateLimits>(
      10000, 32, kj::str("\"workerId\":\"a/clear-boundary\","), nullptr, newGroup());
  auto& limits = *limitsOwner;
  auto* isolate = v8::Isolate::New(limits.group, limits.getCreateParams());
  KJ_DEFER(isolate->Dispose());
  customizeEntered(limits, isolate);
  v8::Locker locker(isolate);
  v8::Isolate::Scope entered(isolate);
  v8::HandleScope handles(isolate);
  auto context = v8::Context::New(isolate);
  v8::Context::Scope inContext(context);
  auto kept = v8::ArrayBuffer::New(isolate, 24ull << 20);
  KJ_ASSERT(kept->ByteLength() == (24ull << 20));
  std::atomic<LimitCause> cause{LimitCause::NONE};
  CpuExecution execution(
      isolate, cause, limits.memoryState, limits.memory, 0, 10000, 32, limits.identity);
  KJ_ASSERT(limits.memory->Allocate(12ull << 20) == nullptr);
  KJ_ASSERT(limits.memory->refusedSize.load() == 0);
  KJ_ASSERT(limits.memory->AllocateUninitialized(12ull << 20) == nullptr);
  KJ_ASSERT(limits.memory->refusedSize.load() == 0);
  if (boundary == RefusalBoundaryForTest::COLLECTIONS_AND_SETTLE) {
    isolate->LowMemoryNotification();
    isolate->LowMemoryNotification();
    limits.memory->observe(true);
    KJ_EXPECT(limits.memory->refusedSize.load() == 0);
    KJ_EXPECT(limits.memoryState->load() == LimitCause::NONE);
  } else {
    struct Check {
      MemoryBudget* memory;
      unsigned collections = 0;
    } check{limits.memory.get()};
    auto callback = +[](v8::Isolate*, v8::GCType, v8::GCCallbackFlags, void* data) {
      auto& check = *static_cast<Check*>(data);
      ++check.collections;
      KJ_EXPECT(check.memory->refusedSize.load() == 0, check.memory->refusedSize.load());
    };
    isolate->AddGCPrologueCallback(callback, &check);
    KJ_DEFER(isolate->RemoveGCPrologueCallback(callback, &check));
    cause.store(LimitCause::PROCESS_MEMORY);
    execution.finish();
    KJ_EXPECT(check.collections > 0);
  }
  execution.finish();
}

KJ_TEST("a direct refusal leaves no request for later full collections or a settle") {
  refusalBoundaryComponent(RefusalBoundaryForTest::COLLECTIONS_AND_SETTLE);
}
KJ_TEST("a direct refusal leaves no request before the finish process-pressure collection") {
  refusalBoundaryComponent(RefusalBoundaryForTest::FINISH_COLLECTION);
}

KJ_TEST("young heap limit remains active after a direct allocator refusal") {
  initializeV8();
  auto limitsOwner = kj::refcounted<IsolateLimits>(
      10000, 128, kj::str("\"workerId\":\"a/pending-heap\","), nullptr, newGroup());
  auto& limits = *limitsOwner;
  auto* isolate = v8::Isolate::New(limits.group, limits.getCreateParams());
  KJ_DEFER(isolate->Dispose());
  customizeEntered(limits, isolate);
  v8::Locker locker(isolate);
  v8::Isolate::Scope entered(isolate);
  v8::HandleScope handles(isolate);
  auto context = v8::Context::New(isolate);
  v8::Context::Scope inContext(context);
  auto initial =
      v8::String::NewFromUtf8Literal(isolate, "globalThis.kept=[new Array(2*1024*1024).fill(7)];");
  KJ_ASSERT(!v8::Script::Compile(context, initial).ToLocalChecked()->Run(context).IsEmpty());
  auto state = std::make_shared<std::atomic<LimitCause>>(LimitCause::NONE);
  MemoryBudget pending(32, state, nullptr, limits.group);
  pending.isolate = isolate;
  pending.observe();
  KJ_ASSERT(pending.Allocate(32ull << 20) == nullptr);
  KJ_ASSERT(pending.refusedSize.load() == 0);
  KJ_ASSERT(state->load() == LimitCause::NONE);
  auto check = v8::Function::New(context,
      [](const v8::FunctionCallbackInfo<v8::Value>& args) {
    auto& pending = *static_cast<MemoryBudget*>(
        args.DataV2().As<v8::Value>().As<v8::External>()->Value(v8::kExternalPointerTypeTagDefault));
    v8::HeapStatistics stats;
    args.GetIsolate()->GetHeapStatistics(&stats);
    KJ_ASSERT(stats.used_heap_size() > (32ull << 20));
    // A young collection during the same JavaScript entry: it asks for a settle, which the
    // interrupt check at the script's next function call runs, and the termination the settle
    // requests takes effect at the check after that.
    pending.afterCollection(v8::kGCTypeScavenge);
  }, v8::External::New(isolate, &pending, v8::kExternalPointerTypeTagDefault))
                   .ToLocalChecked();
  KJ_ASSERT(context->Global()
                ->Set(context, v8::String::NewFromUtf8Literal(isolate, "checkYoungForTest"), check)
                .FromJust());
  auto source = v8::String::NewFromUtf8Literal(isolate,
      "function checkpoint() { return 1; } kept.push(new Array(8*1024*1024).fill(7)); checkYoungForTest(); checkpoint(); checkpoint();");
  auto script = v8::Script::Compile(context, source).ToLocalChecked();
  v8::TryCatch caught(isolate);
  KJ_EXPECT(script->Run(context).IsEmpty());
  KJ_EXPECT(caught.HasTerminated());
  KJ_EXPECT(state->load() == LimitCause::MEMORY);
  KJ_EXPECT(pending.refusedSize.load() == 0);
  KJ_EXPECT(pending.peakUsedBytes.load() <= (96ull << 20));
  caught.Reset();
  isolate->CancelTerminateExecution();
}

KJ_TEST("a refused isolate group is retried, not kept as the Worker's failure") {
  // compile() throws capacityError() when tryNewIsolateGroup() refuses (no room in the address
  // space for another V8 sandbox). Kept in the slot, every request for that Worker answered 503
  // in this process until the slot idled out.
  kj::Maybe<kj::Exception> refused = capacityError();
  KJ_EXPECT(loadFailureRetryable(refused, true, false));
  KJ_EXPECT(isCapacityError(KJ_ASSERT_NONNULL(refused)));
  // A tenant's own failure stays the Worker's failure, unless the source was never fetched.
  kj::Maybe<kj::Exception> script = KJ_EXCEPTION(FAILED, "jsg.Error: the Worker's script threw");
  KJ_EXPECT(!loadFailureRetryable(script, true, false));
  KJ_EXPECT(loadFailureRetryable(script, false, false));
  KJ_EXPECT(loadFailureRetryable(script, true, false, true));
  kj::Maybe<kj::Exception> canceled = KJ_EXCEPTION(DISCONNECTED, "canceled before publication");
  KJ_EXPECT(loadFailureRetryable(canceled, true, false));
  kj::Maybe<kj::Exception> otherOverload = KJ_EXCEPTION(OVERLOADED, "unclassified overload");
  KJ_EXPECT(!loadFailureRetryable(otherOverload, true, false));
  // Memory pressure at startup becomes a capacity refusal, even of a load that succeeded.
  kj::Maybe<kj::Exception> loaded;
  KJ_EXPECT(!loadFailureRetryable(loaded, true, false) && loaded == kj::none);
  KJ_EXPECT(loadFailureRetryable(loaded, true, true));
  KJ_EXPECT(isCapacityError(KJ_ASSERT_NONNULL(loaded)));
}

// Whether a startup ended for the process's memory and not for the Worker's own
// (IsolateLimits::startupEndedForProcess()), and what the load path makes of it through
// loadFailureRetryable(), for a fetched source within its deadline. Each row's error is the one
// the startup scope gives for that state: the limit error of the Worker's memory when its state is
// MEMORY, the process-pressure error when only the startup cause is PROCESS_MEMORY, none otherwise.
KJ_TEST("a startup that put the Worker over its own limit stays the Worker's failure under process pressure; one that ended for the process is retried as a capacity error") {
  initializeV8();
  auto limitsOwner = kj::refcounted<IsolateLimits>(
      10000, 128, kj::str("\"workerId\":\"a/startup-cause\","), nullptr, newGroup());
  auto& limits = *limitsOwner;
  struct Row {
    LimitCause state;
    LimitCause startup;
    bool pending;
    kj::Maybe<LimitCause> error;
    bool forProcess;
  };
  const Row rows[] = {
    {LimitCause::MEMORY, LimitCause::PROCESS_MEMORY, false, LimitCause::MEMORY, false},
    {LimitCause::NONE, LimitCause::PROCESS_MEMORY, false, LimitCause::PROCESS_MEMORY, true},
    {LimitCause::NONE, LimitCause::NONE, true, kj::none, true},
    {LimitCause::MEMORY, LimitCause::NONE, true, LimitCause::MEMORY, false},
    {LimitCause::NONE, LimitCause::NONE, false, kj::none, false},
  };
  for (const auto& row: rows) {
    const auto name = kj::str(unsigned(row.state), "/", unsigned(row.startup), "/", row.pending);
    limits.memoryState->store(row.state);
    limits.startupCause.store(row.startup);
    limits.memory->pendingPressure.store(row.pending);
    const bool forProcess = limits.startupEndedForProcess();
    KJ_EXPECT(forProcess == row.forProcess, name, forProcess);
    kj::Maybe<kj::Exception> error =
        row.error.map([](LimitCause cause) { return limitException(cause); });
    const auto before = error.map([](kj::Exception& e) { return kj::str(e.getDescription()); });
    const bool retryable = loadFailureRetryable(error, true, forProcess, false);
    KJ_EXPECT(retryable == row.forProcess, name, retryable);
    if (row.forProcess) {
      KJ_EXPECT(error != kj::none && isCapacityError(KJ_ASSERT_NONNULL(error)), name);
    } else {
      KJ_EXPECT((error == kj::none) == (before == kj::none), name);
      KJ_IF_SOME(failure, error) {
        KJ_EXPECT(!isCapacityError(failure), name);
        KJ_EXPECT(failure.getDescription() == KJ_ASSERT_NONNULL(before), name,
            failure.getDescription());
      }
    }
  }
  limits.memoryState->store(LimitCause::NONE);
  limits.startupCause.store(LimitCause::NONE);
  limits.memory->pendingPressure.store(false);
}

KJ_TEST("a refused isolate group lowers the process's resident limit to its residents") {
  // The next Worker then evicts an idle one instead of being refused again.
  auto budget = std::make_shared<ResourceBudget>(1ull << 30, 1840, 1);
  std::vector<std::shared_ptr<ResourceReservation>> residents;
  for (int i = 0; i < 4; i++) {
    residents.push_back(std::make_shared<ResourceReservation>(budget, 32));
    KJ_ASSERT(residents.back()->registerPreparation());
  }
  // The fourth one's group was refused: three residents besides it.
  noSandboxRoom(*budget);
  KJ_EXPECT(budget->residentMaximum.load() == 3 && budget->configuredResidentMaximum == 1840,
      budget->residentMaximum.load());
  residents.pop_back();
  auto next = std::make_shared<ResourceReservation>(budget, 32);
  KJ_EXPECT(!next->registerPreparation());
  // Lowered again to fewer residents, never raised back.
  residents.pop_back();
  noSandboxRoom(*budget);
  KJ_EXPECT(budget->residentMaximum.load() == 1, budget->residentMaximum.load());
  for (int i = 0; i < 2; i++) {
    residents.push_back(std::make_shared<ResourceReservation>(budget, 32));
    (void)residents.back()->registerPreparation();
  }
  noSandboxRoom(*budget);
  KJ_EXPECT(budget->residentMaximum.load() == 1, budget->residentMaximum.load());
}

KJ_TEST("single large heap allocation preserves the process") {
  allocationComponent("globalThis.retained = new Array(12*1024*1024).fill(7)", ""_kj, false, true);
}
KJ_TEST("continuous heap growth preserves the process") {
  allocationComponent(
      "globalThis.retained=[]; while(true) retained.push(new Array(50000).fill(7))");
}

// One V8 heap object of about 1 GiB (a flattened two-byte string of the
// maximum length) with almost nothing else live, and the dictionary-to-array
// growth of a 128 Mi-element array (the first reproduction's shape; one alone
// peaks at about 1.75 GiB and survives).
constexpr kj::StringPtr NEAR_GIB_STRING =
    "globalThis.retained = '\\u0100'.repeat(2**29 - 24); globalThis.retained.indexOf('z')"_kj;
constexpr kj::StringPtr NEAR_GIB_ARRAY =
    "globalThis.retained = new Array(128*1024*1024-8192).fill(1.5)"_kj;
// About 126 MiB live in small arrays (old-space pages, with their
// fragmentation), just under the 128 MiB limit, then one maximum string.
constexpr kj::StringPtr LIVE126_THEN_STRING =
    "globalThis.kept = []; for (let i = 0; i < 126 * 128; ++i) kept.push(new Array(1024).fill(1.5));"
    "globalThis.retained = '\\u0100'.repeat(2**29 - 24); globalThis.retained.indexOf('z')"_kj;
// The same with large regular objects, which pack worst into V8's 256 KiB
// pages: double arrays of 88,016 bytes (two per page, about a third wasted) and
// of 130,416 bytes (one per page, about half wasted), about 126 MiB of them.
constexpr kj::StringPtr LIVE126_86K_THEN_STRING =
    "globalThis.kept = []; for (let i = 0; i < 1501; ++i) kept.push(new Array(11000).fill(1.5));"
    "globalThis.retained = '\\u0100'.repeat(2**29 - 24); globalThis.retained.indexOf('z')"_kj;
// A 500 MB one-byte string first: V8 takes the first object of the young
// large-object space without checking its capacity or collecting, so the
// tenant check (after a collection) does not see it; then one maximum string.
// Before the near-heap-limit callback, the second allocation ended the
// process with a fatal out-of-memory error (exit 74).
constexpr kj::StringPtr YOUNG500_THEN_STRING =
    "const a = ' '.repeat(5e8); a.indexOf('z'); globalThis.kept = a;"
    "globalThis.retained = '\\u0100'.repeat(2**29 - 24); globalThis.retained.indexOf('z')"_kj;
constexpr kj::StringPtr LIVE126_128K_THEN_STRING =
    "globalThis.kept = []; for (let i = 0; i < 1013; ++i) kept.push(new Array(16300).fill(1.5));"
    "globalThis.retained = '\\u0100'.repeat(2**29 - 24); globalThis.retained.indexOf('z')"_kj;

// Long operations that check no interrupt while they allocate: after the
// near-heap-limit callback has raised the ceiling and requested the
// termination, they keep allocating until they meet the raised ceiling.
// JSON.parse of 120 million empty objects (about 3.4 GB) from a 360 MB text.
constexpr kj::StringPtr JSON_OBJECTS =
    "globalThis.retained = JSON.parse('[' + '{},'.repeat(1.2e8) + '{}]'); retained.length"_kj;
// JSON.parse of one number more than the largest array: no V8 allocation
// while parsing, then a backing store V8 cannot allocate.
constexpr kj::StringPtr JSON_NUMBERS =
    "globalThis.retained = JSON.parse('[' + '1,'.repeat(2**27) + '1]'); retained.length"_kj;
// Straight-line code: no loop and no JavaScript call, so no interrupt check,
// six flattened 500 MB strings one after another.
constexpr kj::StringPtr STRAIGHT_LINE =
    "const a = ' '.repeat(5e8); a.indexOf('z'); const b = a + '1'; b.indexOf('z');"
    "const c = b + '2'; c.indexOf('z'); const d = c + '3'; d.indexOf('z');"
    "const e = d + '4'; e.indexOf('z'); const f = e + '5'; f.indexOf('z');"
    "globalThis.kept = [a, b, c, d, e, f]; kept.length"_kj;
// A structured clone (ValueSerializer and ValueDeserializer, as
// jsg::structuredClone) of four maximum two-byte strings: the serializer
// flattens each, 4 GiB in all, more than the shared cage leaves.
constexpr kj::StringPtr CLONE_STRINGS =
    "globalThis.retained = clone([0, 1, 2, 3].map(i => String.fromCharCode(256 + i).repeat(2**29 - 24)));"
    "retained.length"_kj;
// replaceAll with a string replacement: a new ConsString per match and no
// JavaScript call, 250 million matches.
constexpr kj::StringPtr REPLACE_ALL =
    "const s = 'a'.repeat(2.5e8); s.indexOf('z'); globalThis.retained = s.replaceAll('a', 'b'); retained.length"_kj;
// String.prototype.split into 120 million three-character strings (about
// 1.9 GB) and their array.
constexpr kj::StringPtr SPLIT_PARTS =
    "globalThis.retained = 'abc,'.repeat(1.2e8).split(','); retained.length"_kj;
// Splits into one part more than the largest array, by a separator and into
// characters.
constexpr kj::StringPtr SPLIT_TOO_MANY =
    "globalThis.retained = 'a,'.repeat(2**27).split(','); retained.length"_kj;
constexpr kj::StringPtr SPLIT_CHARACTERS =
    "const s = ' '.repeat(2**27 + 1); s.indexOf('z'); globalThis.retained = s.split(''); retained.length"_kj;
// One element past the largest array after the numbers' fast path (the first
// element it hands on was not counted), and past half of it with a reviver
// (the parse nodes and snapshots take twice the array's length); one property
// past the largest JSON object (2^24, by duplicate keys: no allocation).
constexpr kj::StringPtr JSON_MIXED =
    "globalThis.retained = JSON.parse('[' + '1,'.repeat(2**27) + '\"x\"]'); retained.length"_kj;
constexpr kj::StringPtr JSON_REVIVER =
    "globalThis.retained = JSON.parse('[' + '1,'.repeat(2**26) + '1]', (k, v) => v); retained.length"_kj;
constexpr kj::StringPtr JSON_PROPERTIES =
    "globalThis.retained = JSON.parse('{' + '\"a\":1,'.repeat(2**24) + '\"a\":1}'); 1"_kj;
// The same object with a reviver takes the iterative parser and its own check. Both must throw the RangeError:
// without the limit the repeated key collapses into one property and the parse completes.
constexpr kj::StringPtr JSON_PROPERTIES_REVIVER =
    "globalThis.retained = JSON.parse('{' + '\"a\":1,'.repeat(2**24) + '\"a\":1}', (k, v) => v); 1"_kj;
// The following V8 builtins allocate large internal arrays. A sort of an
// array-like object or a string sized its
// work array by the length; a global replace with a function collected every
// match before the first call; a global atom match allocated one array for
// every match it counted.
constexpr kj::StringPtr SORT_STRING =
    "Array.prototype.sort.call('x'.repeat(2**28)); 1"_kj;
// The work array of such a sort grows as it collects: past 89,989,624 elements its next
// growth went beyond the largest FixedArray and ended the process for a tenant whose memory limit
// lets it get there; it stops at the largest now, and one element more throws a RangeError.
constexpr kj::StringPtr SORT_STRING_90M = "Array.prototype.sort.call('x'.repeat(9e7)); 1"_kj;
constexpr kj::StringPtr TO_SORTED_STRING_90M =
    "globalThis.retained = Array.prototype.toSorted.call('x'.repeat(9e7)); retained.length"_kj;
constexpr kj::StringPtr SORT_STRING_PAST_LARGEST =
    "Array.prototype.sort.call('x'.repeat(2**27 + 1)); 1"_kj;
constexpr kj::StringPtr REPLACE_FUNCTION =
    "globalThis.retained = 'x'.repeat(2**27 + 1).replace(/x/g, () => ''); retained.length"_kj;
constexpr kj::StringPtr MATCH_ATOM =
    "globalThis.retained = 'x'.repeat(2**27 + 1).match(/x/g); retained.length"_kj;
// Prepare and flatten the input before starting the CPU clock. The timed script
// then enters JSON.parse directly, so its number loop must handle the interrupt.
// The numeric input has 2^27 values, far more than can be parsed in 20 ms.
constexpr kj::StringPtr CPU_JSON_NUMBERS_SETUP =
    "globalThis.jsonText = '[' + '1,'.repeat(2**27 - 1) + '1]'; jsonText.indexOf('z')"_kj;
constexpr kj::StringPtr CPU_JSON_NUMBERS =
    "globalThis.parseStarted = true; globalThis.retained = JSON.parse(jsonText); retained.length"_kj;
constexpr kj::StringPtr CPU_JSON_SLOW_SETUP =
    "globalThis.jsonText = '[' + '\"a\",'.repeat(2**24) + '\"a\"]'; jsonText.indexOf('z')"_kj;
constexpr kj::StringPtr CPU_JSON_SLOW =
    "globalThis.parseStarted = true; globalThis.retained = JSON.parse(jsonText); retained.length"_kj;
constexpr kj::StringPtr CPU_JSON_REVIVER =
    "globalThis.parseStarted = true; globalThis.retained = JSON.parse(jsonText, (k, v) => v); retained.length"_kj;
// An array-like object's length alone: a work array of that length ended the
// process at once; now the loop over its indices takes interrupts.
constexpr kj::StringPtr SORT_LENGTH_RANGE = "Array.prototype.sort.call({length: 2**30}); 1"_kj;
constexpr kj::StringPtr CPU_SORT_LENGTH = "Array.prototype.sort.call({length: 2**28}); 1"_kj;
constexpr kj::StringPtr CPU_TO_SORTED_LENGTH =
    "Array.prototype.toSorted.call({length: 2**28}).length"_kj;
// (split's check every 1,024 parts is in the loop that creates them, after
// the search for the separators, which checks none: it is tested by the parts
// outgrowing a 2 GiB budget, "split" above.)

// structuredClone for the plain test contexts: V8's serializer and
// deserializer with the default delegate, as jsg::structuredClone uses them.
void cloneForTest(const v8::FunctionCallbackInfo<v8::Value>& info) {
  auto* isolate = info.GetIsolate();
  auto context = isolate->GetCurrentContext();
  v8::ValueSerializer serializer(isolate);
  serializer.WriteHeader();
  if (serializer.WriteValue(context, info[0]).IsNothing()) return;
  auto released = serializer.Release();
  KJ_DEFER(free(released.first));
  v8::ValueDeserializer deserializer(isolate, released.first, released.second);
  v8::Local<v8::Value> result;
  if (deserializer.ReadHeader(context).FromMaybe(false) &&
      deserializer.ReadValue(context).ToLocal(&result))
    info.GetReturnValue().Set(result);
}

// What a child's allocating call must end with: the memory limit, or the
// memory limit or a RangeError (an array V8 cannot allocate), or anything
// (an exploration run).
enum class Outcome { MEMORY, MEMORY_OR_RANGE, RANGE, CPU, ANY };
// A child's limits: the process budget, each allocating isolate's memory and
// CPU limits.
struct ChildLimits {
  uint64_t budgetBytes = 16ull << 30;
  uint32_t memoryMiB = 128, cpuMs = 10000;
  // An optional thread CPU ceiling for cases that could terminate after the guarded loop.
  uint32_t maxCpuMs = 0;
  // When set, the largest heap the isolate may reach: a limit that took effect late (an interrupt check missing)
  // still ends the call at the memory limit, only far above it.
  uint64_t maxPeakBytes = 0;
};

// `count` isolates allocate at the same moment while a neighbor isolate keeps
// answering. Every heap of this build shares one pointer cage.
// `raised`: whether each isolate's ceiling must have been raised by the
// near-heap-limit callback (-1: not checked). The fragmentation reserve alone
// must let one maximum object finish after up to 126 MiB live, so those
// shapes never need the callback; only an object V8 placed without a
// collection (the 500 MB young one) does. Without this check the callback
// would hide a missing reserve.
void simultaneousAllocations(size_t count, kj::StringPtr code, int raised = -1,
    Outcome outcome = Outcome::MEMORY, ChildLimits childLimits = {}, kj::StringPtr setup = ""_kj) {
  initializeV8();
  auto budget = std::make_shared<ResourceBudget>(childLimits.budgetBytes, 8, count + 1);
  std::vector<double> seconds(count);
  std::vector<double> cpuSeconds(count);
  std::vector<char> cpuEnded(count);
  std::vector<char> terminated(count), parseStarted(count);
  std::vector<kj::Own<IsolateLimits>> limits;
  std::vector<v8::Isolate*> isolates;
  std::vector<uint64_t> peaks(count);
  std::vector<char> refused(count), rangeError(count);
  for (size_t i = 0; i < count; ++i) {
    auto reservation = std::make_shared<ResourceReservation>(budget, childLimits.memoryMiB);
    KJ_ASSERT(reservation->registerPreparation());
    limits.push_back(kj::refcounted<IsolateLimits>(childLimits.cpuMs, childLimits.memoryMiB,
        kj::str("\"workerId\":\"a/large-", i, "\","), reservation, newGroup()));
    isolates.push_back(v8::Isolate::New(limits[i]->group, limits[i]->getCreateParams()));
    customizeEntered(*limits[i], isolates[i]);
  }
  KJ_DEFER(for (auto* isolate : isolates) isolate->Dispose());
  // No resident is idle during this test. Wake growers just as a maintenance
  // pass with no eviction candidate does, without holding their reservation lock.
  std::atomic<bool> finished{false};
  std::thread maintenance([&] {
    while (!finished.load()) {
      if (budget->reclaimRequested.exchange(false)) budget->finishReclaim(true);
      std::this_thread::yield();
    }
  });
  KJ_DEFER(finished.store(true); maintenance.join());
  // The neighbor is an ordinary resident: its own reservation in the same
  // budget and the default 128 MiB limit.
  auto neighborReservation = std::make_shared<ResourceReservation>(budget, 128);
  KJ_ASSERT(neighborReservation->registerPreparation());
  auto neighborLimitsOwner = kj::refcounted<IsolateLimits>(
      10000, 128, kj::str("\"workerId\":\"a/neighbor\","), neighborReservation, newGroup());
  auto& neighborLimits = *neighborLimitsOwner;
  auto* neighbor = v8::Isolate::New(neighborLimits.group, neighborLimits.getCreateParams());
  KJ_DEFER(neighbor->Dispose());
  customizeEntered(neighborLimits, neighbor);
  auto runNeighbor = [&](kj::StringPtr code, int32_t expected) {
    v8::Locker lock(neighbor);
    v8::Isolate::Scope scope(neighbor);
    v8::HandleScope handles(neighbor);
    auto context = v8::Context::New(neighbor);
    v8::Context::Scope entered(context);
    std::atomic<LimitCause> cause{LimitCause::NONE};
    CpuExecution execution(neighbor, cause, neighborLimits.memoryState, neighborLimits.memory, 0,
        10000, 128, neighborLimits.identity);
    v8::TryCatch caught(neighbor);
    auto source =
        v8::String::NewFromUtf8(neighbor, code.begin(), v8::NewStringType::kNormal, code.size())
            .ToLocalChecked();
    auto result = v8::Script::Compile(context, source).ToLocalChecked()->Run(context);
    bool answered =
        !result.IsEmpty() && result.ToLocalChecked()->Int32Value(context).FromJust() == expected;
    caught.Reset();
    execution.finish();
    KJ_EXPECT(answered && cause.load() == LimitCause::NONE &&
            neighborLimits.memoryState->load() == LimitCause::NONE,
        code);
  };
  auto checkNeighbor = [&] { runNeighbor("6 * 7"_kj, 42); };
  checkNeighbor();
  const auto participants = static_cast<std::ptrdiff_t>(count + 1);
  std::barrier start(participants), completed(participants), release(participants);
  std::vector<std::thread> workers;
  for (size_t i = 0; i < count; ++i)
    workers.emplace_back([&, i] {
      auto* isolate = isolates[i];
      v8::Locker lock(isolate);
      v8::Isolate::Scope scope(isolate);
      v8::HandleScope handles(isolate);
      auto context = v8::Context::New(isolate);
      v8::Context::Scope entered(context);
      KJ_ASSERT(context->Global()
              ->Set(context, v8::String::NewFromUtf8Literal(isolate, "clone"),
                  v8::Function::New(context, cloneForTest).ToLocalChecked())
              .FromJust());
      auto source =
          v8::String::NewFromUtf8(isolate, code.begin(), v8::NewStringType::kNormal, code.size())
              .ToLocalChecked();
      auto script = v8::Script::Compile(context, source).ToLocalChecked();
      if (setup.size() != 0) {
        auto setupSource =
            v8::String::NewFromUtf8(isolate, setup.begin(), v8::NewStringType::kNormal, setup.size())
                .ToLocalChecked();
        KJ_ASSERT(!v8::Script::Compile(context, setupSource).ToLocalChecked()->Run(context).IsEmpty());
      }
      start.arrive_and_wait();
      std::atomic<LimitCause> cause{LimitCause::NONE};
      CpuExecution execution(isolate, cause, limits[i]->memoryState, limits[i]->memory, 0,
          childLimits.cpuMs, childLimits.memoryMiB, limits[i]->identity);
      v8::TryCatch caught(isolate);
      const auto began = std::chrono::steady_clock::now();
      const auto cpuBegan = nowNs(CLOCK_THREAD_CPUTIME_ID);
      auto result = script->Run(context);
      cpuSeconds[i] = double(nowNs(CLOCK_THREAD_CPUTIME_ID) - cpuBegan) / 1e9;
      seconds[i] = std::chrono::duration<double>(std::chrono::steady_clock::now() - began).count();
      cpuEnded[i] = cause.load() == LimitCause::CPU;
      terminated[i] = caught.HasTerminated();
      std::string thrown;
      if (result.IsEmpty() && caught.HasCaught() && !caught.HasTerminated()) {
        v8::String::Utf8Value text(isolate, caught.Exception());
        if (*text != nullptr) thrown = *text;
      }
      rangeError[i] = thrown.starts_with("RangeError");
      fprintf(stdout, "ALLOCATION_RESULT worker=%zu completed=%d terminated=%d cpu=%d seconds=%.3f cpuSeconds=%.3f thrown=\"%s\"\n", i,
          !result.IsEmpty(), int(terminated[i]), int(cpuEnded[i]), seconds[i], cpuSeconds[i], thrown.c_str());
      fflush(stdout);
      completed.arrive_and_wait();
      release.arrive_and_wait();
      caught.Reset();
      execution.finish();
      if (setup.size() != 0) {
        auto marker = v8::String::NewFromUtf8Literal(isolate, "parseStarted");
        parseStarted[i] = context->Global()->Get(context, marker).ToLocalChecked()->IsTrue();
      }
      peaks[i] = limits[i]->memory->peakUsedBytes.load();
      refused[i] = limits[i]->memoryState->load() == LimitCause::MEMORY ||
          cause.load() == LimitCause::PROCESS_MEMORY;
    });
  start.arrive_and_wait();
  checkNeighbor();
  completed.arrive_and_wait();
  // While the large objects are alive the neighbor still allocates 32 MiB.
  checkNeighbor();
  runNeighbor("globalThis.kept = new Array(4 * 1024 * 1024).fill(1.5); kept.length"_kj,
      4 * 1024 * 1024);
  release.arrive_and_wait();
  for (auto& worker: workers) worker.join();
  for (size_t i = 0; i < count; ++i) {
    const bool limited = refused[i] && peaks[i] >= (128ull << 20);
    if (outcome == Outcome::MEMORY) KJ_EXPECT(limited, i, peaks[i]);
    if (outcome == Outcome::MEMORY_OR_RANGE)
      KJ_EXPECT(limited || rangeError[i], i, peaks[i], int(refused[i]));
    if (outcome == Outcome::RANGE) KJ_EXPECT(rangeError[i], i, peaks[i]);
    if (childLimits.maxPeakBytes != 0) KJ_EXPECT(peaks[i] <= childLimits.maxPeakBytes, i, peaks[i]);
    // For numbers, plain strings, and the two sort loops, missing the loop's
    // interrupt check lets the operation complete or throw before the pending
    // CPU termination is observed. The terminated result rejects that path.
    // The reviver can observe termination after parsing, so it also needs a
    // thread CPU ceiling that rejects a late interruption in its callback.
    if (outcome == Outcome::CPU)
      KJ_EXPECT(cpuEnded[i] && terminated[i] && (setup.size() == 0 || parseStarted[i]) &&
              (childLimits.maxCpuMs == 0 || cpuSeconds[i] * 1000 <= childLimits.maxCpuMs),
          i, seconds[i], cpuSeconds[i], int(cpuEnded[i]), int(terminated[i]), int(parseStarted[i]));
    const int ceilingRaised = limits[i]->memory->ceilingRaised.load();
    if (raised >= 0) KJ_EXPECT(ceilingRaised == raised, i, ceilingRaised, raised);
    fprintf(stdout, "CONCURRENT_HEAP worker=%zu peak=%llu separateCages=%d ceilingRaised=%d\n", i,
        static_cast<unsigned long long>(peaks[i]), v8::IsolateGroup::CanCreateNewGroups(), ceilingRaised);
  }
  checkNeighbor();
}

// Scenarios that can end the process run in a fresh copy of this binary,
// selected by the parent through the environment; otherwise this is a no-op.
constexpr uint ALLOCATION_CHILD_LINE = __LINE__ + 1;
KJ_TEST("child body: simultaneous near-GiB heap allocations, selected by a parent test") {
  auto selected = getenv("COWORKERD_THREADED_ALLOCATION_CHILD");
  if (selected == nullptr) return;
  kj::StringPtr spec(selected);
  auto colon = KJ_REQUIRE_NONNULL(spec.findFirst(':'), "expected <count>:<kind>");
  auto count = kj::str(spec.first(colon)).parseAs<uint>();
  auto kind = spec.slice(colon + 1);
  struct Shape {
    kj::StringPtr name, code;
    int raised;
    Outcome outcome;
    ChildLimits limits = {};
    kj::StringPtr setup = ""_kj;
  };
  // The CPU shapes have a 50 ms limit and a 1 GiB heap.
  const ChildLimits cpu{.memoryMiB = 1024, .cpuMs = 50};
  // JSON memory/range cases need CPU headroom for sanitizer instrumentation.
  // Their memory limits and outcomes remain independent of the CPU-only shapes.
  const ChildLimits jsonMemory{.cpuMs = 60000};
  // `raised` only for one isolate: -1 is not checked.
  const Shape shapes[] = {
    {"string"_kj, NEAR_GIB_STRING, 0, Outcome::MEMORY},
    {"array"_kj, NEAR_GIB_ARRAY, 0, Outcome::MEMORY},
    {"live126"_kj, LIVE126_THEN_STRING, 0, Outcome::MEMORY},
    {"live86k"_kj, LIVE126_86K_THEN_STRING, 0, Outcome::MEMORY},
    {"live128k"_kj, LIVE126_128K_THEN_STRING, 0, Outcome::MEMORY},
    {"young500"_kj, YOUNG500_THEN_STRING, 1, Outcome::MEMORY},
    {"json"_kj, JSON_OBJECTS, -1, Outcome::MEMORY},
    {"json-numbers"_kj, JSON_NUMBERS, -1, Outcome::MEMORY_OR_RANGE},
    {"straight"_kj, STRAIGHT_LINE, -1, Outcome::MEMORY},
    {"clone"_kj, CLONE_STRINGS, -1, Outcome::MEMORY},
    // In a 2 GiB process budget: unchecked, the parts outgrow every raise.
    {"split"_kj, SPLIT_PARTS, -1, Outcome::MEMORY, {.budgetBytes = 2ull << 30}},
    {"split-many"_kj, SPLIT_TOO_MANY, -1, Outcome::MEMORY_OR_RANGE},
    {"split-chars"_kj, SPLIT_CHARACTERS, -1, Outcome::MEMORY_OR_RANGE},
    {"replace-all"_kj, REPLACE_ALL, -1, Outcome::MEMORY},
    {"json-mixed"_kj, JSON_MIXED, -1, Outcome::MEMORY_OR_RANGE, jsonMemory},
    {"json-reviver"_kj, JSON_REVIVER, -1, Outcome::MEMORY_OR_RANGE, jsonMemory},
    {"json-properties"_kj, JSON_PROPERTIES, -1, Outcome::RANGE, jsonMemory},
    {"json-properties-reviver"_kj, JSON_PROPERTIES_REVIVER, -1, Outcome::RANGE, jsonMemory},
    {"cpu-json-numbers"_kj, CPU_JSON_NUMBERS, -1, Outcome::CPU, {.memoryMiB = 1024, .cpuMs = 20},
      CPU_JSON_NUMBERS_SETUP},
    {"cpu-json-slow"_kj, CPU_JSON_SLOW, -1, Outcome::CPU, cpu, CPU_JSON_SLOW_SETUP},
    // The 50 ms allowance ends inside parsing at 52-64 ms thread CPU locally.
    // Without parser interruption, parsing this preflattened input alone took
    // 310 ms thread CPU locally before any reviver callback. The 200 ms ceiling
    // allows four times the CPU budget for scheduler delay but rejects a late interruption
    // at the first callback without using wall time.
    {"cpu-json-reviver"_kj, CPU_JSON_REVIVER, -1, Outcome::CPU,
      {.memoryMiB = 1024, .cpuMs = 50, .maxCpuMs = 200}, CPU_JSON_SLOW_SETUP},
    {"sort-string"_kj, SORT_STRING, -1, Outcome::MEMORY},
    // The matches' collection takes interrupts: it ends near the limit (about 135 MB), not after the builder's
    // last doubling past 1 GB.
    {"replace-function"_kj, REPLACE_FUNCTION, -1, Outcome::MEMORY, {.maxPeakBytes = 512ull << 20}},
    // About 8.5 s of CPU to collect 2^27 matches: a CPU limit well above it, so that only the RangeError ends it
    // (a busy machine took it past the default 10 s once).
    {"replace-function-high"_kj, REPLACE_FUNCTION, -1, Outcome::RANGE,
      {.memoryMiB = 1024, .cpuMs = 60000}},
    {"match-atom"_kj, MATCH_ATOM, -1, Outcome::MEMORY_OR_RANGE},
    {"sort-string-90m"_kj, SORT_STRING_90M, -1, Outcome::ANY, {.memoryMiB = 1024, .cpuMs = 60000}},
    {"to-sorted-string-90m"_kj, TO_SORTED_STRING_90M, -1, Outcome::ANY,
      {.memoryMiB = 1024, .cpuMs = 60000}},
    {"sort-string-past-largest"_kj, SORT_STRING_PAST_LARGEST, -1, Outcome::RANGE,
      {.memoryMiB = 2048, .cpuMs = 60000}},
    {"sort-length-range"_kj, SORT_LENGTH_RANGE, -1, Outcome::RANGE},
    {"cpu-sort-length"_kj, CPU_SORT_LENGTH, -1, Outcome::CPU, cpu},
    {"cpu-to-sorted-length"_kj, CPU_TO_SORTED_LENGTH, -1, Outcome::CPU, cpu},
  };
  KJ_REQUIRE(count > 0 && count <= 8);
  if (kind == "code") {
    // Exploration of other shapes (not a test): the code comes from the
    // environment, the outcome is only printed.
    const char* code = getenv("COWORKERD_THREADED_ALLOCATION_CODE");
    KJ_REQUIRE(code != nullptr, "COWORKERD_THREADED_ALLOCATION_CODE is not set");
    ChildLimits explored;
    auto number = [](const char* name, uint64_t fallback) {
      const char* value = getenv(name);
      return value ? std::strtoull(value, nullptr, 10) : fallback;
    };
    explored.budgetBytes = number("COWORKERD_THREADED_ALLOCATION_BUDGET_BYTES", explored.budgetBytes);
    explored.memoryMiB = uint32_t(number("COWORKERD_THREADED_ALLOCATION_MEMORY_MIB", explored.memoryMiB));
    explored.cpuMs = uint32_t(number("COWORKERD_THREADED_ALLOCATION_CPU_MS", explored.cpuMs));
    simultaneousAllocations(count, kj::StringPtr(code), -1, Outcome::ANY, explored);
  } else {
    const Shape* found = nullptr;
    for (auto& shape: shapes)
      if (shape.name == kind) found = &shape;
    KJ_REQUIRE(found != nullptr, "unknown allocation shape", kind);
    simultaneousAllocations(count, found->code, count == 1 ? found->raised : -1,
        found->outcome, found->limits, found->setup);
  }
  fprintf(stdout, "ALLOCATION_CHILD survived count=%u kind=%s\n", count, kind.cStr());
  fflush(stdout);
}

struct ChildResult {
  int status;
  std::string events;  // the rows the child wrote to its limit event descriptor
};
ChildResult runTestChild(uint line, kj::String selector) {
  auto filter = kj::str("--filter=threaded-server-test.c++:", line);
  // The child's limit event descriptor, as the node passes one to the server.
  int events[2];
  KJ_REQUIRE(pipe2(events, O_CLOEXEC) == 0);
  int childEvents = fcntl(events[1], F_DUPFD, 100);
  KJ_REQUIRE(childEvents >= 0);
  auto eventFd = kj::str("COWORKERD_EVENT_FD=", childEvents);
  kj::Vector<char*> env;
  // The parent belongs to a shard; the child must run its one explicitly selected case.
  // Reapplying a nonzero shard index to that single case would silently skip it.
  for (char** at = environ; *at != nullptr; ++at) {
    auto entry = kj::StringPtr(*at);
    if (!entry.startsWith("COWORKERD_EVENT_FD=") && !entry.startsWith("TEST_TOTAL_SHARDS=") &&
        !entry.startsWith("TEST_SHARD_INDEX=") && !entry.startsWith("TEST_SHARD_STATUS_FILE=")) {
      env.add(*at);
    }
  }
  env.add(selector.begin());
  env.add(eventFd.begin());
  env.add(nullptr);
  char program[] = "/proc/self/exe";
  char* argv[] = {program, filter.begin(), nullptr};
  fflush(stdout);
  fflush(stderr);
  pid_t pid;
  KJ_REQUIRE(posix_spawn(&pid, program, nullptr, nullptr, argv, env.begin()) == 0);
  close(childEvents);
  close(events[1]);
  // A child that neither finishes nor exits within a minute is a failure of
  // its own kind (reported as killed by SIGKILL), never a silent pass.
  int status = 0;
  for (unsigned waited = 0;; ++waited) {
    auto done = waitpid(pid, &status, WNOHANG);
    if (done < 0 && errno == EINTR) continue;
    KJ_REQUIRE(done == pid || done == 0);
    if (done == pid) break;
    if (waited == 600) kill(pid, SIGKILL);
    usleep(100000);
  }
  std::string rows;
  char buffer[4096];
  for (ssize_t n; (n = read(events[0], buffer, sizeof(buffer))) != 0;) {
    if (n < 0 && errno == EINTR) continue;
    KJ_REQUIRE(n > 0);
    rows.append(buffer, n);
  }
  close(events[0]);
  return {status, kj::mv(rows)};
}

ChildResult runAllocationChild(kj::StringPtr spec) {
  auto [status, rows] =
      runTestChild(ALLOCATION_CHILD_LINE, kj::str("COWORKERD_THREADED_ALLOCATION_CHILD=", spec));
  fprintf(stdout, "ALLOCATION_CHILD spec=%s exited=%d code=%d signal=%d\n", spec.cStr(),
      WIFEXITED(status), WIFEXITED(status) ? WEXITSTATUS(status) : -1,
      WIFSIGNALED(status) ? WTERMSIG(status) : 0);
  fprintf(stdout, "ALLOCATION_CHILD_EVENTS %zu bytes\n%s", rows.size(), rows.c_str());
  fflush(stdout);
  return {status, kj::mv(rows)};
}

// The process-wide callback the role registers, captured by a registrar standing in for
// v8::V8::SetFatalErrorHandler: no public V8 call reaches the process-wide callback.
threaded::FatalHandler registeredProcessFatal = nullptr;
unsigned processFatalRegistrations = 0;
void captureProcessFatal(threaded::FatalHandler callback) {
  ++processFatalRegistrations;
  registeredProcessFatal = callback;
}

// A child that ends through one of the server's V8 fatal callbacks: "isolate", V8's own API
// check on an isolate set up by customizeIsolate(); "process", the callback the ordinary role
// registers process-wide, called as V8 calls it.
constexpr uint FATAL_CHILD_LINE = __LINE__ + 1;
KJ_TEST("child body: V8 fatal callbacks, selected by a parent test") {
  auto selected = getenv("COWORKERD_THREADED_FATAL_CHILD");
  if (selected == nullptr) return;
  const kj::StringPtr kind = selected;
  auto limitsOwner = kj::refcounted<IsolateLimits>(100, 32,
      kj::str("\"workerId\":\"a/fatal-fixture\",\"versionId\":\"v1\",\"invocationId\":\"native-check\","),
      nullptr, newGroup());
  auto& limits = *limitsOwner;
  auto* isolate = v8::Isolate::New(limits.group, limits.getCreateParams());
  KJ_DEFER(isolate->Dispose());
  v8::Locker locker(isolate);
  v8::Isolate::Scope entered(isolate);
  limits.customizeIsolate(isolate);
  FatalInvocation active(isolate, limits.identity);
  if (kind == "isolate") {
    // An intentional native API precondition failure. It executes no JavaScript.
    (void)v8::MaybeLocal<v8::Value>().ToLocalChecked();
  } else if (kind == "process") {
    registerRoleFatalHandler(false, &captureProcessFatal);
    KJ_REQUIRE(registeredProcessFatal != nullptr, "the ordinary role registered no callback");
    registeredProcessFatal("driver.cc", 42, "process-wide check");
  }
  KJ_FAIL_REQUIRE("the fatal callback returned", kind);
}

struct FatalChild {
  int status;
  kj::String record, diagnostic;
};
FatalChild runFatalChild(kj::StringPtr kind) {
  auto [status, rows] = runTestChild(FATAL_CHILD_LINE, kj::str("COWORKERD_THREADED_FATAL_CHILD=", kind));
  fprintf(stdout, "FATAL_CHILD kind=%s exited=%d code=%d signal=%d\n%s", kind.cStr(),
      WIFEXITED(status), WIFEXITED(status) ? WEXITSTATUS(status) : -1,
      WIFSIGNALED(status) ? WTERMSIG(status) : 0, rows.c_str());
  fflush(stdout);
  const auto newline = rows.find('\n');
  if (newline == std::string::npos) return {status, kj::heapString(rows.c_str()), kj::str()};
  return {status, kj::heapString(rows.c_str(), newline + 1), kj::heapString(rows.c_str() + newline + 1)};
}
kj::String fatalChildRecord(kj::StringPtr row) {
  int pid = 0;
  KJ_REQUIRE(sscanf(row.cStr(), "{\"event\":\"v8-fatal\",\"pid\":%d,", &pid) == 1 && pid > 0, row);
  return kj::str("{\"event\":\"v8-fatal\",\"pid\":", pid,
      ",\"workerId\":\"a/fatal-fixture\",\"versionId\":\"v1\",\"invocationId\":\"native-check\"}\n");
}
kj::String hexOf(kj::StringPtr text) {
  return kj::encodeHex(text.asBytes());
}

KJ_TEST("the isolate's registered V8 fatal callback records the invocation and V8's reason") {
  auto child = runFatalChild("isolate");
  KJ_REQUIRE(WIFEXITED(child.status) && WEXITSTATUS(child.status) == 75, child.status);
  KJ_EXPECT(child.record == fatalChildRecord(child.record), child.record);
  KJ_EXPECT(child.diagnostic.endsWith(kj::str(",\"fatalLocationHex\":\"", hexOf("v8::ToLocalChecked"),
                "\",\"fatalLine\":0,\"fatalMessageHex\":\"", hexOf("Empty MaybeLocal"), "\"}\n")),
      child.diagnostic);
}

KJ_TEST("the ordinary role registers the process-wide V8 fatal callback, durable roles do not") {
  registeredProcessFatal = nullptr;
  processFatalRegistrations = 0;
  registerRoleFatalHandler(true, &captureProcessFatal);
  KJ_EXPECT(processFatalRegistrations == 0 && registeredProcessFatal == nullptr);
  auto child = runFatalChild("process");
  KJ_REQUIRE(WIFEXITED(child.status) && WEXITSTATUS(child.status) == 75, child.status);
  KJ_EXPECT(child.record == fatalChildRecord(child.record), child.record);
  KJ_EXPECT(child.diagnostic.endsWith(kj::str(",\"fatalLocationHex\":\"", hexOf("driver.cc"),
                "\",\"fatalLine\":42,\"fatalMessageHex\":\"", hexOf("process-wide check"), "\"}\n")),
      child.diagnostic);
}

KJ_TEST("126 MiB live then one near-GiB object preserves the process and a neighboring Worker") {
  // Without the fragmentation reserve this child ended with V8's fatal OOM
  // (exit 74) at 1150.5 MiB live in 1154.8 MiB of pages.
  auto child = runAllocationChild("1:live126");
  KJ_EXPECT(WIFEXITED(child.status) && WEXITSTATUS(child.status) == 0, child.status);
  KJ_EXPECT(child.events.find("memory-oom") == std::string::npos);
}

KJ_TEST("126 MiB live in 86 KiB objects then one near-GiB object preserves the process") {
  // With a reserve of a quarter of the limit this child ended with V8's fatal
  // OOM (exit 74) at 1150.1 MB live in 1212.0 MB of pages.
  auto child = runAllocationChild("1:live86k");
  KJ_EXPECT(WIFEXITED(child.status) && WEXITSTATUS(child.status) == 0, child.status);
  KJ_EXPECT(child.events.find("memory-oom") == std::string::npos);
}

KJ_TEST("126 MiB live in objects near 128 KiB then one near-GiB object preserves the process") {
  auto child = runAllocationChild("1:live128k");
  KJ_EXPECT(WIFEXITED(child.status) && WEXITSTATUS(child.status) == 0, child.status);
  KJ_EXPECT(child.events.find("memory-oom") == std::string::npos);
}

KJ_TEST("a 500 MB young object then one near-GiB object preserves the process") {
  auto child = runAllocationChild("1:young500");
  KJ_EXPECT(WIFEXITED(child.status) && WEXITSTATUS(child.status) == 0, child.status);
  KJ_EXPECT(child.events.find("memory-oom") == std::string::npos);
}

// The near-heap-limit callback's ceilings (MemoryBudget::raise), against a
// real isolate with 64 MiB live in a 2 GiB process budget: the first is one
// maximum object above the heap in use even when the heap is already past the
// old ceiling (young large objects are promoted without a check); a later one,
// while the termination is pending, reaches at most what the process budget has
// left; with nothing left the ceiling stays and V8's OOM path follows.
KJ_TEST("the raised heap ceiling counts from the heap in use and later stays within the process budget") {
  initializeV8();
  auto budget = std::make_shared<ResourceBudget>(2ull << 30, 4, 2);
  auto reservation = std::make_shared<ResourceReservation>(budget, 128);
  KJ_ASSERT(reservation->registerPreparation());
  auto limitsOwner = kj::refcounted<IsolateLimits>(10000, 128, kj::str("\"workerId\":\"a/raise\","), reservation, newGroup());
  auto& limits = *limitsOwner;
  auto* isolate = v8::Isolate::New(limits.group, limits.getCreateParams());
  KJ_DEFER(isolate->Dispose());
  customizeEntered(limits, isolate);
  v8::Locker locker(isolate);
  v8::Isolate::Scope entered(isolate);
  v8::HandleScope handles(isolate);
  auto context = v8::Context::New(isolate);
  v8::Context::Scope inContext(context);
  auto source = v8::String::NewFromUtf8Literal(isolate, "globalThis.kept = new Array(8 * 1024 * 1024).fill(1.5); 1");
  KJ_ASSERT(!v8::Script::Compile(context, source).ToLocalChecked()->Run(context).IsEmpty());
  isolate->LowMemoryNotification();  // the reservation now holds this heap (observe() after the collection)
  v8::HeapStatistics stats;
  isolate->GetHeapStatistics(&stats);
  const uint64_t used = stats.total_heap_size();
  KJ_ASSERT(used >= (64ull << 20) && used < (256ull << 20), used);
  auto& memory = *limits.memory;
  const auto first = memory.raise(used / 2);
  KJ_EXPECT(first == used + MAX_SINGLE_HEAP_OBJECT, first, used);
  const auto left = budget->memoryMaximum - budget->memoryReserved.load();
  KJ_ASSERT(left > MAX_SINGLE_HEAP_OBJECT && left < 2 * MAX_SINGLE_HEAP_OBJECT, left);
  const auto second = memory.raise(first);
  KJ_EXPECT(second == used + left, second, used, left);
  const auto third = memory.raise(second);
  KJ_EXPECT(third == second, third, second);
  KJ_EXPECT(memory.ceilingRaised.load() == 2);
  KJ_EXPECT(budget->lent == left);
  // A second isolate of the same process, terminated at its ceiling too: its
  // first raise is one maximum object as always, but what the first isolate
  // was lent is not left for its later one, until that call's execution ends.
  auto otherReservation = std::make_shared<ResourceReservation>(budget, 128);
  KJ_ASSERT(otherReservation->registerPreparation());
  auto otherLimitsOwner = kj::refcounted<IsolateLimits>(
      10000, 128, kj::str("\"workerId\":\"a/raise-other\","), otherReservation, newGroup());
  auto& otherLimits = *otherLimitsOwner;
  auto* other = v8::Isolate::New(otherLimits.group, otherLimits.getCreateParams());
  KJ_DEFER(other->Dispose());
  customizeEntered(otherLimits, other);
  {
    v8::Locker otherLocker(other);
    v8::Isolate::Scope otherEntered(other);
    v8::HeapStatistics otherStats;
    other->GetHeapStatistics(&otherStats);
    const uint64_t otherUsed = otherStats.total_heap_size();
    auto& otherMemory = *otherLimits.memory;
    const auto otherFirst = otherMemory.raise(otherUsed / 2);
    KJ_EXPECT(otherFirst == otherUsed + MAX_SINGLE_HEAP_OBJECT, otherFirst, otherUsed);
    KJ_EXPECT(otherMemory.raise(otherFirst) == otherFirst, "the first isolate's lent headroom is not left");
    memory.returnLent();
    KJ_EXPECT(budget->lent == MAX_SINGLE_HEAP_OBJECT);
    KJ_EXPECT(otherMemory.raise(otherFirst) > otherFirst, "returned headroom is left again");
    otherMemory.returnLent();
    KJ_EXPECT(budget->lent == 0);
  }
  isolate->CancelTerminateExecution();
}

// With a V8 sandbox per isolate group each isolate's heap has a pointer cage of its own: a raise
// reaches at most that cage less what V8 keeps in it, however much the process budget has left
// across isolates. A build with one shared cage bounds it by that cage's
// remainder over all isolates instead (the test above), and skips this one.
KJ_TEST("with a sandbox per isolate, a raised ceiling stays within the isolate's own cage") {
  initializeV8();
  if (!v8::IsolateGroup::CanCreateNewGroups()) return;
  auto budget = std::make_shared<ResourceBudget>(64ull << 30, 4, 2);
  auto reservation = std::make_shared<ResourceReservation>(budget, 128);
  KJ_ASSERT(reservation->registerPreparation());
  auto limitsOwner = kj::refcounted<IsolateLimits>(10000, 128, kj::str("\"workerId\":\"a/raise-own-cage\","), reservation, newGroup());
  auto& limits = *limitsOwner;
  auto* isolate = v8::Isolate::New(limits.group, limits.getCreateParams());
  KJ_DEFER(isolate->Dispose());
  customizeEntered(limits, isolate);
  v8::Locker locker(isolate);
  v8::Isolate::Scope entered(isolate);
  auto& memory = *limits.memory;
  const auto first = memory.raise(OWN_CAGE_HEAP - (256ull << 20));
  KJ_EXPECT(first == OWN_CAGE_HEAP, first);
  KJ_EXPECT(memory.raise(first) == first, "the isolate's own cage has nothing left");
  memory.returnLent();
  KJ_EXPECT(budget->lent == 0);
}

// Each long operation below previously ended the process (exit 74 at the
// raised ceiling, or V8's fatal invalid size): the child must survive, its
// call end with the memory limit (or, where noted, a RangeError), and the
// neighbor keep answering and allocating.
void expectChildSurvives(kj::StringPtr spec) {
  auto child = runAllocationChild(spec);
  KJ_EXPECT(WIFEXITED(child.status) && WEXITSTATUS(child.status) == 0, spec, child.status);
  KJ_EXPECT(child.events.find("memory-oom") == std::string::npos, spec);
}
KJ_TEST("JSON.parse of 120 million objects ends at the memory limit and preserves the process") {
  expectChildSurvives("1:json");
}
KJ_TEST("JSON.parse of an array past the largest one ends with a RangeError or the limit") {
  expectChildSurvives("1:json-numbers");
}
KJ_TEST("straight-line code making 500 MB strings one after another preserves the process") {
  expectChildSurvives("1:straight");
}
KJ_TEST("a structured clone of four maximum strings preserves the process") {
  expectChildSurvives("1:clone");
}
KJ_TEST("replaceAll of 250 million matches ends at the memory limit and preserves the process") {
  expectChildSurvives("1:replace-all");
}
KJ_TEST("splitting into 120 million strings ends at the memory limit and preserves the process") {
  expectChildSurvives("1:split");
}
KJ_TEST("splits past the largest array end with a RangeError or the limit") {
  expectChildSurvives("1:split-many");
  expectChildSurvives("1:split-chars");
}
KJ_TEST("JSON.parse one element past the largest array, with a reviver, or past the largest object") {
  expectChildSurvives("1:json-mixed");
  expectChildSurvives("1:json-reviver");
  expectChildSurvives("1:json-properties");
  expectChildSurvives("1:json-properties-reviver");
}
KJ_TEST("a short CPU limit ends JSON.parse loops that allocate nothing") {
  expectChildSurvives("1:cpu-json-numbers");
  expectChildSurvives("1:cpu-json-slow");
  expectChildSurvives("1:cpu-json-reviver");
}
KJ_TEST("sort of an array-like object or a string, global replace with a function and global match") {
  expectChildSurvives("1:sort-string");
  expectChildSurvives("1:replace-function");
  expectChildSurvives("1:replace-function-high");
  expectChildSurvives("1:match-atom");
  expectChildSurvives("1:sort-string-90m");
  expectChildSurvives("1:to-sorted-string-90m");
  expectChildSurvives("1:sort-string-past-largest");
  expectChildSurvives("1:sort-length-range");
  expectChildSurvives("1:cpu-sort-length");
  expectChildSurvives("1:cpu-to-sorted-length");
}

KJ_TEST("one near-GiB heap object preserves the process and a neighboring Worker") {
  auto child = runAllocationChild("1:string");
  KJ_EXPECT(WIFEXITED(child.status) && WEXITSTATUS(child.status) == 0, child.status);
  KJ_EXPECT(child.events.find("memory-oom") == std::string::npos);
}

// Four isolates each finish an object of about 1 GiB at the same moment while a neighbor keeps
// answering. With a pointer cage (and a V8 sandbox) per isolate (--config=coworkerd-sandbox), each
// heap has its own 4 GiB, so the process survives. With one shared 4 GiB cage this ended the
// process with V8's fatal OOM (exit 74), which a build
// without per-isolate cages still reproduces: that branch keeps the old expectation.
KJ_TEST("four simultaneous near-GiB heap objects preserve the process and a neighboring Worker") {
  auto child = runAllocationChild("4:string");
  if (v8::IsolateGroup::CanCreateNewGroups()) {
    KJ_EXPECT(WIFEXITED(child.status) && WEXITSTATUS(child.status) == 0, child.status);
    KJ_EXPECT(child.events.find("memory-oom") == std::string::npos);
    return;
  }
  bool reproduced = WIFEXITED(child.status) && WEXITSTATUS(child.status) == 74;
  fprintf(stdout, "KNOWN_FAILURE four-simultaneous-near-GiB reproduced=%d\n", reproduced);
  fflush(stdout);
  KJ_EXPECT(reproduced, "the shared-cage failure changed; update its status", child.status);
  // The OOM row names the execution whose allocation failed and carries its
  // isolate's heap: far below that Worker's 128 MiB limit, because the other
  // isolates filled the shared cage. The node must not blame it.
  if (reproduced) {
    auto at = child.events.find("\"event\":\"memory-culprit\"");
    KJ_ASSERT(child.events.find("\"event\":\"memory-oom-undetermined\"") != std::string::npos);
    KJ_ASSERT(at != std::string::npos, "the OOM thread was executing a Worker");
    auto line = child.events.substr(at, child.events.find('\n', at) - at);
    auto field = line.find("\"oomIsolateHeapBytes\":");
    KJ_ASSERT(field != std::string::npos, line.c_str());
    KJ_EXPECT(line.find("\"oomIsolateHeapReported\":true") != std::string::npos, line.c_str());
    auto heap = strtoull(line.c_str() + field + strlen("\"oomIsolateHeapBytes\":"), nullptr, 10);
    KJ_EXPECT(heap > 0 && heap < (128ull << 20), heap, line.c_str());
  }
}

KJ_TEST("facet WebSocket startup props round-trip nested binding channels and object identity") {
  struct Binding final: Frankenvalue::CapTableEntry, kj::Refcounted {
    Binding(uint channel, kj::Maybe<kj::String> object, kj::Maybe<Frankenvalue> props)
        : channel(channel), object(kj::mv(object)), props(kj::mv(props)) {}
    kj::Own<CapTableEntry> clone() override {
      return kj::addRef(*this);
    }
    uint channel;
    kj::Maybe<kj::String> object;
    kj::Maybe<Frankenvalue> props;
    kj::Maybe<kj::String> actorName;
  };
  auto bind = [](uint channel, kj::Maybe<kj::String> object,
                  kj::Maybe<Frankenvalue> props, kj::Maybe<kj::String> name)
      -> kj::Own<Frankenvalue::CapTableEntry> {
    auto result = kj::refcounted<Binding>(channel, kj::mv(object), kj::mv(props));
    result->actorName = kj::mv(name);
    return result;
  };
  auto describe = [](Frankenvalue::CapTableEntry& entry) -> kj::Maybe<FacetPropChannel> {
    auto& binding = kj::downcast<Binding>(entry);
    return FacetPropChannel{binding.channel,
      binding.object.map([](auto& id) { return id.asPtr(); }),
      binding.props.map([](auto& props) -> Frankenvalue& { return props; }),
      binding.actorName.map([](auto& name) { return name.asPtr(); })};
  };
  Frankenvalue serviceProps;
  serviceProps.setProperty(kj::str("nested"), Frankenvalue::fromCapability(42,
      bind(15, kj::str("original-object"), kj::none, kj::str("room"))));
  Frankenvalue input;
  input.setProperty(kj::str("service"), Frankenvalue::fromCapability(42,
      bind(12, kj::none, kj::mv(serviceProps), kj::none)));

  capnp::MallocMessageBuilder message;
  auto outbound = message.initRoot<rpc::Frankenvalue>();
  size_t remaining = 64 * 1024;
  KJ_REQUIRE(writeFacetProps(input, outbound, remaining, describe));
  auto restored = readFacetProps(outbound.asReader(), bind);
  auto bindings = restored.getCapTable();
  KJ_ASSERT(bindings.size() == 1);
  auto& service = kj::downcast<Binding>(*bindings[0]);
  KJ_EXPECT(service.channel == 12 && service.object == kj::none);
  auto nested = KJ_REQUIRE_NONNULL(service.props).getCapTable();
  KJ_ASSERT(nested.size() == 1);
  auto& object = kj::downcast<Binding>(*nested[0]);
  KJ_EXPECT(object.channel == 15 && KJ_REQUIRE_NONNULL(object.object) == "original-object");
  KJ_EXPECT(object.props == kj::none);
  KJ_EXPECT(KJ_REQUIRE_NONNULL(object.actorName) == "room");

  remaining = 32;
  KJ_EXPECT(!writeFacetProps(input, outbound, remaining, describe));
  remaining = 64 * 1024;
  KJ_EXPECT(!writeFacetProps(input, outbound, remaining,
      [&](Frankenvalue::CapTableEntry& entry) -> kj::Maybe<FacetPropChannel> {
    if (kj::downcast<Binding>(entry).channel == 15) return kj::none;
    return describe(entry);
  }));
}

KJ_TEST("deadline decimal spelling and native refusal mappings") {
  for (auto literal: {"123456789.12345679", "123456789.12345678", "9007199254740991",
         "1.2345678901234567e+12", "1e+09", "0.00100", "0"}) {
    auto descriptor = kj::str(
        "{\"decoy\":[{\"lease\":\"x\\\"}y\"}],\"lease\":{\"expiresAtMonotonicMs\":", literal, "}}");
    auto raw = threaded::rawPath(descriptor.cStr(), {"lease", "expiresAtMonotonicMs"});
    KJ_EXPECT(raw == literal);
    auto forwarded = kj::str("{\"deadline\":", kj::heapString(raw.data(), raw.size()), "}");
    KJ_EXPECT(threaded::rawField(forwarded.cStr(), "deadline") == literal);
  }
  for (auto item: {std::pair{LimitCause::CPU, "CPU_LIMIT_EXCEEDED"},
         std::pair{LimitCause::MEMORY, "MEMORY_LIMIT_EXCEEDED"},
         std::pair{LimitCause::PROCESS_MEMORY, "PROCESS_MEMORY_PRESSURE"}}) {
    auto error = limitException(item.first);
    auto detail = KJ_REQUIRE_NONNULL(error.getDetail(jsg::COWORKERD_CODE_DETAIL_ID));
    KJ_EXPECT(detail.size() == strlen(item.second) &&
        memcmp(detail.begin(), item.second, detail.size()) == 0);
    fprintf(stdout, "NATIVE_ERROR_CODE %.*s\n", int(detail.size()),
        reinterpret_cast<const char*>(detail.begin()));
  }
  auto capacity = capacityError();
  KJ_EXPECT(capacity.getDetail(CAPACITY_DETAIL) != kj::none);
  KJ_EXPECT(KJ_EXCEPTION(FAILED, "PROCESS_MEMORY_PRESSURE").getDetail(CAPACITY_DETAIL) == kj::none);
  using R = threaded::Refusal;
  struct Expected {
    R reason;
    unsigned status;
    std::string_view code;
  };
  for (auto row:
      {Expected{R::UNSUPPORTED, 501, "NOT_SUPPORTED"}, Expected{R::CPU, 503, "CPU_LIMIT_EXCEEDED"},
        Expected{R::MEMORY, 503, "MEMORY_LIMIT_EXCEEDED"},
        Expected{R::OVERLOADED, 503, "OVERLOADED"},
        Expected{R::DRAINING, 503, "PROCESS_DRAINING"}}) {
    auto info = threaded::refusalInfo(row.reason);
    KJ_EXPECT(info.status == row.status && info.code == row.code);
    fprintf(stdout, "NATIVE_ERROR_STATUS %u %.*s\n", info.status, int(info.code.size()),
        info.code.data());
  }
  fflush(stdout);
}

KJ_TEST("legacy named HTTP entrypoints select the global handler") {
  KJ_EXPECT(threaded::normalizeEntrypoint("v1", "Named") == "default");
  KJ_EXPECT(threaded::normalizeEntrypoint("v1", "") == "default");
  KJ_EXPECT(threaded::normalizeEntrypoint("v2", "") == "default");
  KJ_EXPECT(threaded::normalizeEntrypoint("v2", "Named") == "Named");
}

KJ_TEST("bridge and decode failures retain their distinct trial stages") {
  using L = threaded::LoadStage;
  auto bridge = threaded::loadStageInfo(L::LOAD);
  auto package = threaded::loadStageInfo(L::PACKAGE);
  auto decode = threaded::loadStageInfo(L::DECODE);
  auto evaluation = threaded::loadStageInfo(L::EVALUATION);
  KJ_EXPECT(bridge.stage == "bridge" && bridge.category == "LOAD_FAILED");
  KJ_EXPECT(package.stage == "code" && package.codeStage == "package" && package.name == "Error");
  KJ_EXPECT(decode.stage == "code" && decode.codeStage == "decode" && decode.name == "SyntaxError");
  KJ_EXPECT(evaluation.stage == "evaluation" && evaluation.category == "TOP_LEVEL_THROW");
}

KJ_TEST("the naive ordering counterexample inherits the parent order") {
  KJ_EXPECT(threaded::childOrderSequence(false, "9", 1) == "0");
  KJ_EXPECT(threaded::childOrderSequence(true, "0", 7) == "7");
  KJ_EXPECT(threaded::childOrderSequence(true, "\"0\"", 7) == "7");
  KJ_EXPECT(threaded::childOrderSequence(true, "9", 1) == "9");
  KJ_EXPECT(threaded::childOrderSequence(true, "\"9\"", 1) == "\"9\"");
}

KJ_TEST("descriptor preflight raises a low soft limit and rejects a low hard limit") {
  for (bool hardLow: {false, true}) {
    auto pid = fork();
    KJ_REQUIRE(pid >= 0);
    if (pid == 0) {
      struct rlimit limits;
      if (getrlimit(RLIMIT_NOFILE, &limits) != 0) _exit(2);
      limits.rlim_cur = hardLow ? 128 : 1024;
      if (hardLow) limits.rlim_max = 128;
      if (setrlimit(RLIMIT_NOFILE, &limits) != 0) _exit(3);
      auto accepted = prepareDescriptors(512, false);
      if (getrlimit(RLIMIT_NOFILE, &limits) != 0) _exit(4);
      _exit(hardLow ? (accepted ? 5 : 0) : (accepted && limits.rlim_cur >= 4352 ? 0 : 6));
    }
    int status;
    KJ_REQUIRE(waitpid(pid, &status, 0) == pid);
    KJ_EXPECT(WIFEXITED(status) && WEXITSTATUS(status) == 0);
  }
}

KJ_TEST("validation reports retain the original JavaScript exception") {
  Reporter reporter;
  reporter.addError(kj::str("Uncaught SyntaxError: Unexpected token '='\nat index.js:1:6"));
  reporter.addError(kj::str("a later validation error"));
  bool rejected = false;
  try {
    reporter.requireValid();
  } catch (const kj::Exception& error) {
    rejected = true;
    KJ_EXPECT(
        error.getDescription() == "Uncaught SyntaxError: Unexpected token '='\nat index.js:1:6");
  }
  KJ_EXPECT(rejected);
}

KJ_TEST("source JSON failures preserve the actual Worker decoder exception") {
  initializeV8();
  auto limitsOwner = kj::refcounted<IsolateLimits>(100, 32, kj::str("\"workerId\":\"a/source\","), nullptr, newGroup());
  auto& limits = *limitsOwner;
  bool failed = false;
  KJ_IF_SOME(error, sourceJsonFailure("not JSON", limits)) {
    failed = true;
    KJ_EXPECT(error == "SyntaxError: Unexpected token 'o', \"not JSON\" is not valid JSON");
  }
  KJ_EXPECT(failed);
  auto validOwner = kj::refcounted<IsolateLimits>(100, 32, kj::str("\"workerId\":\"a/source\","), nullptr, newGroup());
  auto& valid = *validOwner;
  KJ_EXPECT(sourceJsonFailure("{}", valid) == kj::none);
}

KJ_TEST("compatibility refusals are tenant validation before package decoding") {
  Slot slot;
  Reporter reporter;
  JsonDoc invalid(kj::str(
      "{\"compatibilityDate\":\"2026-11-01\",\"compatibilityFlags\":[\"no_such_threaded_test_flag\"]}"));
  bool rejected = false;
  try {
    compileTenantFlags(slot, invalid.get(), reporter);
  } catch (const kj::Exception&) {
    rejected = true;
  }
  KJ_EXPECT(rejected && slot.loadStage == threaded::LoadStage::EVALUATION);
  Slot validSlot;
  Reporter validReporter;
  JsonDoc valid(kj::str("{\"compatibilityDate\":\"2026-11-01\",\"compatibilityFlags\":[]}"));
  KJ_EXPECT(!compileTenantFlags(validSlot, valid.get(), validReporter).getPreciseTimers());
}

KJ_TEST("waitUntil drain outlives child-call authority and ends 30 seconds after the response") {
  initializeV8();
  kj::EventLoop loop;
  kj::WaitScope waitScope(loop);
  // The timer's cached time lags the monotonic clock by the last JavaScript
  // turn; the deadline must come from the clock, not from the cached time.
  auto lagging = kj::systemPreciseMonotonicClock().now() - 5 * kj::SECONDS;
  kj::TimerImpl clock(lagging);
  Timer timer(clock);
  auto isolateLimits = kj::refcounted<IsolateLimits>(100, 32, kj::str("\"workerId\":\"a/background\","), nullptr, newGroup());
  Slot slot;
  slot.limits = isolateLimits.get();
  Measurement measurement;
  RequestLimits limits(slot, measurement, timer, kj::str("\"workerId\":\"a/background\","));
  KJ_EXPECT(WAIT_UNTIL_LIMIT == 30 * kj::SECONDS);
  // limitDrain() is called when the response has ended. A 2 s child-call
  // lease and later waitUntil work (the 2.4 s legacy trigger) stay inside it.
  auto before = kj::systemPreciseMonotonicClock().now();
  auto drain = limits.limitDrain();
  auto after = kj::systemPreciseMonotonicClock().now();
  clock.advanceTo(before + 2400 * kj::MILLISECONDS);
  KJ_EXPECT(!drain.poll(waitScope));
  // A delay from the cached time would have ended here, 5 s early.
  clock.advanceTo(lagging + WAIT_UNTIL_LIMIT);
  KJ_EXPECT(!drain.poll(waitScope), "the deadline must not lose the last JavaScript turn");
  clock.advanceTo(before + WAIT_UNTIL_LIMIT - 1 * kj::MILLISECONDS);
  KJ_EXPECT(!drain.poll(waitScope));
  clock.advanceTo(after + WAIT_UNTIL_LIMIT);
  bool ended = drain.poll(waitScope);
  KJ_EXPECT(ended, "waitUntil work must end at the drain limit");
  if (ended) drain.wait(waitScope);
}

KJ_TEST("canceling a response unlinks its drain waiters before the next event") {
  kj::EventLoop loop;
  kj::WaitScope wait(loop);
  Measurement measurement;
  auto signal = kj::newPromiseAndFulfiller<void>();
  auto serve = [&]() -> kj::Promise<void> {
    OpenResponse response(measurement);
    co_await signal.promise;
  };
  auto running = serve();
  KJ_ASSERT(!running.poll(wait));
  auto& open = KJ_ASSERT_NONNULL(measurement.openResponse);
  auto first = open.whenEnded();
  auto second = open.whenEnded();
  KJ_EXPECT(!first.poll(wait) && !second.poll(wait));
  first = nullptr;
  running = nullptr;
  KJ_EXPECT(measurement.openResponse == kj::none);
  KJ_ASSERT(second.poll(wait));
  second.wait(wait);
  {
    OpenResponse noWaiters(measurement);
    KJ_EXPECT(measurement.openResponse != kj::none);
  }
  KJ_EXPECT(measurement.openResponse == kj::none);
}

// A streamed body keeps the call's response open: the 30 seconds of waitUntil
// work start when it ends (or the client goes away), not when the handler
// returned.
KJ_TEST("waitUntil's 30 seconds start when the response ends, not when the handler returns") {
  initializeV8();
  kj::EventLoop loop;
  kj::WaitScope waitScope(loop);
  const auto start = kj::systemPreciseMonotonicClock().now();
  kj::TimerImpl clock(start);
  Timer timer(clock);
  auto isolateLimits = kj::refcounted<IsolateLimits>(100, 32, kj::str("\"workerId\":\"a/stream\","), nullptr, newGroup());
  Slot slot;
  slot.limits = isolateLimits.get();
  Measurement measurement;
  auto response = kj::heap<OpenResponse>(measurement);
  RequestLimits limits(slot, measurement, timer, kj::str("\"workerId\":\"a/stream\","));
  auto drain = limits.limitDrain();  // the handler returned; the body streams for 40 s
  clock.advanceTo(start + 35 * kj::SECONDS);
  KJ_EXPECT(!drain.poll(waitScope), "a 35 s waitUntil task must outlive the handler while the body streams");
  clock.advanceTo(start + 40 * kj::SECONDS);
  response = nullptr;
  KJ_EXPECT(measurement.openResponse == kj::none);
  KJ_EXPECT(!drain.poll(waitScope));
  clock.advanceTo(start + 70 * kj::SECONDS - 1 * kj::MILLISECONDS);
  KJ_EXPECT(!drain.poll(waitScope), "the 30 s start at the response's end");
  clock.advanceTo(start + 70 * kj::SECONDS + 1 * kj::MILLISECONDS);
  bool ended = drain.poll(waitScope);
  KJ_EXPECT(ended, "waitUntil work must end 30 s after the response ended");
  if (ended) drain.wait(waitScope);
}

KJ_TEST("a nested Worker drain ends when the ingress lease ends") {
  initializeV8();
  kj::EventLoop loop;
  kj::WaitScope waitScope(loop);
  const auto start = kj::systemPreciseMonotonicClock().now();
  kj::TimerImpl clock(start);
  Timer timer(clock);
  auto isolateLimits = kj::refcounted<IsolateLimits>(100, 32, kj::str("\"workerId\":\"a/nested\","), nullptr, newGroup());
  Slot slot;
  slot.limits = isolateLimits.get();
  Measurement measurement;
  auto caller = kj::newPromiseAndFulfiller<void>();
  measurement.requestLeaseEnded = [ended = caller.promise.fork()]() mutable {
    return ended.addBranch();
  };
  RequestLimits limits(slot, measurement, timer, kj::str("\"workerId\":\"a/nested\","));
  auto drain = limits.limitDrain();
  clock.advanceTo(start + 5 * kj::SECONDS);
  KJ_EXPECT(!drain.poll(waitScope));
  caller.fulfiller->fulfill();
  KJ_EXPECT(drain.poll(waitScope), "the nested invocation must not get a new 30-second drain");
}

KJ_TEST("actor background work outlives the ordinary backstop and settles on actor drain") {
  kj::EventLoop loop;
  kj::WaitScope waitScope(loop);
  kj::TimerImpl clock(kj::origin<kj::TimePoint>());
  Errors errors;
  kj::TaskSet tasks(errors);
  auto completed = kj::newPromiseAndFulfiller<void>();
  bool released = false;
  tasks.add(kj::mv(completed.promise).attach(kj::defer([&] { released = true; })));
  auto settled = settleBackground(clock, tasks, clock.now(), BackgroundLifetime::ACTOR);
  clock.advanceTo(clock.now() + BACKGROUND_BACKSTOP + kj::SECONDS);
  KJ_EXPECT(!settled.poll(waitScope) && !released);
  completed.fulfiller->fulfill();
  settled.wait(waitScope);
  KJ_EXPECT(released && tasks.isEmpty());

  // IncomingRequest's actor drain also ends on shutdown or event takeover.
  auto shutdown = kj::newPromiseAndFulfiller<void>();
  released = false;
  tasks.add(kj::mv(shutdown.promise).attach(kj::defer([&] { released = true; })));
  auto stopped = settleBackground(clock, tasks, clock.now(), BackgroundLifetime::ACTOR);
  KJ_EXPECT(!stopped.poll(waitScope));
  shutdown.fulfiller->fulfill();
  stopped.wait(waitScope);
  KJ_EXPECT(released && tasks.isEmpty());
}

KJ_TEST("an invocation drain cancels its own background work and leaves its neighbor") {
  kj::EventLoop loop;
  kj::WaitScope waitScope(loop);
  kj::TimerImpl clock(kj::origin<kj::TimePoint>());
  Errors errors;
  kj::TaskSet tasks(errors);
  // Work that ends in time is awaited, not canceled.
  auto finished = kj::newPromiseAndFulfiller<void>();
  tasks.add(kj::mv(finished.promise));
  auto settled = settleBackground(clock, tasks, clock.now());
  clock.advanceTo(clock.now() + WAIT_UNTIL_LIMIT);
  KJ_EXPECT(!settled.poll(waitScope));
  finished.fulfiller->fulfill();
  bool awaited = settled.poll(waitScope);
  KJ_EXPECT(awaited);
  if (awaited) settled.wait(waitScope);
  KJ_EXPECT(tasks.isEmpty());
  // A task that never ends (a timer loop the drain failed to cancel) holds
  // the thread only until the backstop, then it is canceled.
  kj::TaskSet neighbor(errors);
  auto wakeNeighbor = kj::newPromiseAndFulfiller<void>();
  bool neighborFinished = false;
  neighbor.add(wakeNeighbor.promise.then([&] { neighborFinished = true; }));
  bool canceled = false;
  tasks.add(kj::Promise<void>(kj::NEVER_DONE).attach(kj::defer([&canceled] { canceled = true; })));
  // The loop clock is stale after a synchronous turn; the live clock is ahead.
  auto start = clock.now() + 30 * kj::SECONDS;
  auto backstop = settleBackground(clock, tasks, start);
  clock.advanceTo(start);
  KJ_EXPECT(!backstop.poll(waitScope) && !canceled);
  clock.advanceTo(start + BACKGROUND_BACKSTOP - 1 * kj::MILLISECONDS);
  KJ_EXPECT(!backstop.poll(waitScope) && !canceled);
  clock.advanceTo(start + BACKGROUND_BACKSTOP);
  bool returned = backstop.poll(waitScope);
  KJ_EXPECT(returned, "the call thread must return at the backstop");
  if (returned) backstop.wait(waitScope);
  KJ_EXPECT(canceled && tasks.isEmpty());
  KJ_EXPECT(!neighbor.isEmpty() && !neighborFinished);
  wakeNeighbor.fulfiller->fulfill();
  neighbor.onEmpty().wait(waitScope);
  KJ_EXPECT(neighborFinished);
  KJ_EXPECT(BACKGROUND_BACKSTOP > WAIT_UNTIL_LIMIT);
}

class TeardownWalChannel final: public server::ThreadedWalLog::HomeChannel {
 public:
  kj::Vector<kj::StringPtr> events;

  bool enabled() const override {
    return true;
  }
  bool hasRegistrations() const override {
    return registrations != 0;
  }
  uint64_t nextRequest() override {
    return ++request;
  }

  uint64_t registerShipper(server::DurableLogShipper&) override {
    ++registrations;
    return nextRequest();
  }
  void unregisterShipper(server::DurableLogShipper& shipper) override {
    auto openId = shipper.getOpenId();
    KJ_REQUIRE(openId == 1 || openId == 2);
    --registrations;
    events.add(openId == 1 ? "unregister root"_kj : "unregister facet"_kj);
  }
  void send(uint64_t openId, kj::Array<kj::byte> message) override {
    KJ_REQUIRE(message.size() >= 13);
    KJ_REQUIRE(openId == 1 || openId == 2);
    KJ_EXPECT(server::wal::getLe64(message.begin() + 5) == openId);
    switch (message[4]) {
      case server::wal::MSG_OPEN:
        events.add(openId == 1 ? "root OPEN"_kj : "facet OPEN"_kj);
        break;
      case server::wal::MSG_CLOSED:
        events.add(openId == 1 ? "root CLOSED"_kj : "facet CLOSED"_kj);
        break;
      case server::wal::MSG_ALARM:
        KJ_EXPECT(openId == 1);
        break;
      default:
        KJ_FAIL_ASSERT("unexpected WAL message", message[4]);
    }
  }
  kj::Promise<void> sendFrames(
      server::DurableLogShipper&, kj::Array<kj::byte>, uint64_t, kj::Timer&) override {
    KJ_FAIL_ASSERT("the shutdown fixture does not write frames");
  }

 private:
  uint64_t request = 0;
  size_t registrations = 0;
};

// OPEN and CLOSED go to the observing Home above. The binding itself
// negotiates on the inherited connection and needs an independent peer
// while the actor's synchronous SQLite constructor waits for each reply.
void serveTeardownBindings(int fd) {
  using namespace server::wal;
  auto io = kj::setupAsyncIo();
  auto stream = io.lowLevelProvider->wrapSocketFd(fd);
  auto receive = [&]() {
    auto read = [&](kj::ArrayPtr<kj::byte> bytes) {
      io.provider->getTimer().timeoutAfter(5 * kj::SECONDS, stream->read(bytes)).wait(io.waitScope);
    };
    kj::byte size[4];
    read(kj::arrayPtr(size, 4));
    KJ_REQUIRE(getLe32(size) <= 4096);
    auto body = kj::heapArray<kj::byte>(getLe32(size));
    read(body);
    return body;
  };
  auto send = [&](kj::Array<kj::byte> bytes) {
    stream->write(bytes.asPtr()).wait(io.waitScope);
  };
  auto hello = receive();
  KJ_REQUIRE(hello.size() == 25 && hello[0] == MSG_HELLO &&
      getLe32(hello.begin() + 13) == THREADED_WAL_REVISION);
  server::wal::Writer ready;
  ready.u8(MSG_READY);
  ready.u32(THREADED_WAL_REVISION);
  ready.u64(getLe64(hello.begin() + 17));
  send(ready.finish());
  for (uint facet: {0u, 1u}) {
    using Action = BindingAction;
    uint64_t binding = 0;
    for (auto action: {Action::SELECT, Action::VERIFIED, Action::ATTACH}) {
      auto call = receive();
      KJ_REQUIRE(call.size() >= 18 && call[0] == MSG_BINDING && call[17] == uint8_t(action));
      if (action == Action::SELECT) binding = getLe64(call.begin() + 9);
      KJ_REQUIRE(binding && getLe64(call.begin() + 9) == binding);
      server::wal::Writer reply;
      reply.u8(MSG_BINDING_REPLY);
      reply.u64(binding);
      reply.u8(uint8_t(action));
      reply.u8(ACK_OK);
      if (action == Action::SELECT) {
        constexpr auto id = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"_kj;
        reply.bytes(id.asBytes());
        reply.bytes(id.asBytes());
        reply.u32(facet);
        reply.u64(0);
        reply.u64(0);
        reply.u32(4096);
        reply.u32(0);
        reply.u32(0);
        reply.u64(0);
        reply.u64(0);
      }
      send(reply.finish(getLe64(call.begin() + 1)));
    }
  }
}

KJ_TEST("a thread home cancels actor tasks and closes SQLite before releasing the WAL Home") {
  int sockets[2];
  KJ_SYSCALL(socketpair(AF_UNIX, SOCK_STREAM | SOCK_CLOEXEC, 0, sockets));
  kj::AutoCloseFd peer(sockets[0]);
  ThreadedServer server{1, "", "teardown:1", -1, kj::newInMemoryDirectory(kj::nullClock()),
    kj::heap<server::ThreadedWalLog>(sockets[1], 1, 5 * kj::SECONDS), &initializeV8()};
  // The fixture owns the resources so it can record early handle release safely.
  TeardownWalChannel channel;
  auto& events = channel.events;
  Slot slot;
  {
    ThreadState state;
    state.durableSlot = std::shared_ptr<Slot>(&slot, [](Slot*) {});
    std::weak_ptr<Slot> copy = state.durableSlot;
    state.wal = kj::attachRef(channel, kj::defer([&events, copy] {
      KJ_EXPECT(copy.expired());
      events.add("release Home"_kj);
    }));

    constexpr auto source = R"(
      import { DurableObject } from 'cloudflare:workers';
      export class Store extends DurableObject {}
      export default { fetch() { return new Response('ok'); } };
    )"_kj;
    JsonDoc descriptor(kj::str(R"({"workerId":"test/teardown","versionId":"v1",
        "mainModule":"index.js","compatibilityDate":"2026-11-01","contentHash":")",
        digest(source.asBytes()).c_str(), "\"}"));
    slot.worker = server.compile(slot, descriptor.get(), source);
    auto storageId = digest("teardown"_kj.asBytes());
    auto tree = std::make_shared<DurableTreeContext>(DurableTreeContext{
      .state = state,
      .server = server,
      .slot = state.durableSlot,
      .tree = 1,
      .uniqueKey = kj::str("coworkerd-do-root-v1-", storageId.c_str()),
      .storageId = kj::str(storageId.c_str()),
      .objectName = kj::str("test/teardown/1"),
      .idle = std::make_shared<server::DurableIdleLifecycle>(
          server::DurableIdleLifecycle::Time{}, std::chrono::seconds(70)),
    });
    auto& worker = *KJ_ASSERT_NONNULL(slot.worker);
    auto replies = std::async(std::launch::async, serveTeardownBindings, peer.get());
    auto& log = *server.durableLog;
    auto& timer = state.io.provider->getTimer();
    auto ready = [&]() -> kj::Promise<void> {
      while (!log.ready()) co_await timer.afterDelay(kj::MILLISECONDS);
    };
    timer.timeoutAfter(5 * kj::SECONDS, ready()).wait(state.io.waitScope);
    auto prepare = [&](uint facet) {
      auto image = tree->storage().walImage(tree->uniqueKey, tree->storageId, facet);
      return prepareDurableWal(log, kj::mv(image), tree->tree, facet).wait(state.io.waitScope);
    };
    auto root = makeDurableActor(tree, worker, kj::str("teardown"), "Store"_kj, Frankenvalue(),
        0, 0, nullptr, 0, ""_kj, prepare(0));
    auto facet = makeDurableActor(tree, worker, kj::str("facet"), "Store"_kj, Frankenvalue(),
        1, 1, nullptr, 0, "facet"_kj, prepare(1));
    replies.get();
    KJ_REQUIRE(state.durableActorTrees.size() == 2);
    KJ_EXPECT(state.durableActorTrees.contains(root.value.get()));
    KJ_EXPECT(state.durableActorTrees.contains(facet.value.get()));

    // Model the drain queued when a root's I/O context cancels a facet session. The drain
    // retains a real facet actor and its storage until the second round of cancellation.
    auto queueDrain = kj::defer([&state, &events, facet = kj::mv(facet.value)]() mutable {
      KJ_EXPECT(state.durableActorTrees.size() == 1);
      KJ_EXPECT(state.durableActorTrees.contains(facet.get()));
      events.add("queue facet drain"_kj);
      auto cancelDrain = kj::defer([&state, &events, facet = kj::mv(facet)]() mutable {
        KJ_EXPECT(state.durableRoots.empty());
        events.add("cancel facet drain"_kj);
        facet = nullptr;
        KJ_EXPECT(state.durableActorTrees.empty());
        events.add("actor index empty"_kj);
      });
      state.tasks.add(kj::Promise<void>(kj::NEVER_DONE).attach(kj::mv(cancelDrain)));
    });
    auto releaseOnCancel = kj::defer([&events, actor = kj::addRef(*root.value)]() mutable {
      actor = nullptr;
      events.add("cancel root task"_kj);
    });
    state.durableRoots.emplace(tree->tree,
        ThreadState::DurableRoot{
          .actor = kj::mv(root.value).attachToThisReference(kj::mv(queueDrain)),
          .tree = tree,
          .hooks = root.hooks,
          .idle = tree->idle,
        });
    auto& placed = state.durableRoots.at(tree->tree);
    KJ_EXPECT(!placed.requestWalClose(3) && !placed.closeRequested);
    KJ_EXPECT(placed.requestWalClose(tree->shippers.at(1)->getOpenId()) && placed.closeRequested);
    state.tasks.add(kj::Promise<void>(kj::NEVER_DONE).attach(kj::mv(releaseOnCancel)));
    KJ_REQUIRE(!state.tasks.isEmpty());
    KJ_EXPECT(events.asPtr() == kj::arr("root OPEN"_kj, "facet OPEN"_kj).asPtr());
  }
  auto expected = kj::arr("root OPEN"_kj, "facet OPEN"_kj, "cancel root task"_kj,
      "unregister root"_kj, "root CLOSED"_kj, "queue facet drain"_kj, "cancel facet drain"_kj,
      "unregister facet"_kj, "facet CLOSED"_kj, "actor index empty"_kj, "release Home"_kj);
  KJ_EXPECT(events.asPtr() == expected.asPtr());
}

// The node for the test below. It opens the root, refuses the first selection of a facet and
// takes the next one, as after a moment without the store.
void serveRefusedFacet(int fd) {
  using namespace server::wal;
  auto io = kj::setupAsyncIo();
  auto stream = io.lowLevelProvider->wrapSocketFd(fd);
  auto& timer = io.provider->getTimer();
  auto receive = [&]() {
    auto read = [&](kj::ArrayPtr<kj::byte> bytes) {
      timer.timeoutAfter(20 * kj::SECONDS, stream->read(bytes)).wait(io.waitScope);
    };
    kj::byte size[4];
    read(kj::arrayPtr(size, 4));
    KJ_REQUIRE(getLe32(size) <= 65536);
    auto body = kj::heapArray<kj::byte>(getLe32(size));
    read(body);
    return body;
  };
  auto send = [&](kj::Array<kj::byte> bytes) {
    stream->write(bytes.asPtr()).wait(io.waitScope);
  };
  auto hello = receive();
  KJ_REQUIRE(hello.size() == 25 && hello[0] == MSG_HELLO);
  server::wal::Writer ready;
  ready.u8(MSG_READY);
  ready.u32(THREADED_WAL_REVISION);
  ready.u64(getLe64(hello.begin() + 17));
  send(ready.finish());
  for (uint selections = 0, opens = 0; opens < 2;) {
    auto message = receive();
    KJ_REQUIRE(message.size() >= 9);
    if (message[0] == MSG_OPEN) {
      server::wal::Writer word;
      word.u8(MSG_OPENED);
      word.u8(ACK_OK);
      send(word.finish(getLe64(message.begin() + 1)));
    }
    if (message[0] != MSG_BINDING) continue;
    KJ_REQUIRE(message.size() >= 18);
    const auto action = BindingAction(message[17]);
    const bool refused = action == BindingAction::SELECT && ++selections == 2;
    server::wal::Writer reply;
    reply.u8(MSG_BINDING_REPLY);
    reply.u64(getLe64(message.begin() + 9));
    reply.u8(message[17]);
    reply.u8(refused ? 1 : ACK_OK);
    if (action == BindingAction::SELECT && !refused) {
      constexpr auto id = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"_kj;
      reply.bytes(id.asBytes());
      reply.bytes(id.asBytes());
      reply.u32(selections == 1 ? 0 : 1);
      reply.u64(0);
      reply.u64(0);
      reply.u32(4096);
      reply.u32(0);
      reply.u32(0);
      reply.u64(0);
      reply.u64(0);
    }
    send(reply.finish(getLe64(message.begin() + 1)));
    if (action == BindingAction::ATTACH) ++opens;
  }
}

KJ_TEST("a facet that the node refused once starts again at the next call") {
  int sockets[2];
  KJ_SYSCALL(socketpair(AF_UNIX, SOCK_STREAM | SOCK_CLOEXEC, 0, sockets));
  kj::AutoCloseFd peer(sockets[0]);
  ThreadedServer server{1, "", "refused:1", -1, kj::newInMemoryDirectory(kj::nullClock()),
    kj::heap<server::ThreadedWalLog>(sockets[1], 1, 5 * kj::SECONDS), &initializeV8()};
  Slot slot;
  {
    ThreadState state;
    state.durableSlot = std::shared_ptr<Slot>(&slot, [](Slot*) {});
    state.wal = server.durableLog->attachHome([](uint64_t, server::ThreadedWalLog::CloseReason) {});

    constexpr auto source = R"(
      import { DurableObject } from 'cloudflare:workers';
      export class Store extends DurableObject {}
      export default { fetch() { return new Response('ok'); } };
    )"_kj;
    JsonDoc descriptor(kj::str(R"({"workerId":"test/refused","versionId":"v1",
        "mainModule":"index.js","compatibilityDate":"2026-11-01","contentHash":")",
        digest(source.asBytes()).c_str(), "\"}"));
    slot.worker = server.compile(slot, descriptor.get(), source);
    auto storageId = digest("refused"_kj.asBytes());
    auto tree = std::make_shared<DurableTreeContext>(DurableTreeContext{
      .state = state,
      .server = server,
      .slot = state.durableSlot,
      .tree = 1,
      .uniqueKey = kj::str("coworkerd-do-root-v1-", storageId.c_str()),
      .storageId = kj::str(storageId.c_str()),
      .objectName = kj::str("test/refused/1"),
      .idle = std::make_shared<server::DurableIdleLifecycle>(
          server::DurableIdleLifecycle::Time{}, std::chrono::seconds(70)),
    });
    auto node = std::async(std::launch::async, serveRefusedFacet, peer.get());
    auto& timer = state.io.provider->getTimer();
    auto& ws = state.io.waitScope;
    auto ready = [&]() -> kj::Promise<void> {
      while (!server.durableLog->ready()) co_await timer.afterDelay(kj::MILLISECONDS);
    };
    timer.timeoutAfter(5 * kj::SECONDS, ready()).wait(ws);
    auto image = tree->storage().walImage(tree->uniqueKey, tree->storageId, 0);
    auto root = makeDurableActor(tree, *KJ_ASSERT_NONNULL(slot.worker), kj::str("refused"),
        "Store"_kj, Frankenvalue(), 0, 0, nullptr, 0, ""_kj,
        prepareDurableWal(*server.durableLog, kj::mv(image), tree->tree, 0).wait(ws));

    auto call = [&] {
      auto facet = root.hooks->getLocalFacet(
          "child", [&state]() -> kj::Promise<LocalFacet::StartInfo> {
        co_return LocalFacet::StartInfo{
          .actorClass = kj::rc<LocalActorClass>(state.durableSlot, "Store"_kj, Frankenvalue()),
          .id = kj::str("child"),
        };
      });
      facet->openSocketFacet(0, "{}"_kj).wait(ws);
    };
    KJ_EXPECT_THROW_MESSAGE("STORAGE_UNAVAILABLE", call());
    // The fixture has no such socket. This refusal comes after the facet has started.
    KJ_EXPECT_THROW_MESSAGE("the WebSocket's facet is no longer available", call());
    node.get();
  }
}

KJ_TEST("durable copy recovery waits for attempts, actors and WAL registrations") {
  ThreadedServer server{
    1, "", "retirement:1", -1, kj::newInMemoryDirectory(kj::nullClock()), {}, &initializeV8()};
  kj::AutoCloseFd managerWake(eventfd(0, EFD_CLOEXEC | EFD_NONBLOCK));
  server.managerWake = managerWake.get();
  auto home = std::make_unique<ThreadedServer::Thread>();
  kj::AutoCloseFd homeWake(home->wake);
  home->homeId = 1;
  home->home.emplace();
  home->home->warmDefinition = "definition";
  server.durableHomes.emplace(1, std::move(home));
  server.ready.store(true);

  TeardownWalChannel channel;
  ThreadState state;
  state.durableHome = 1;
  state.durableSlot = std::make_shared<Slot>();
  auto& slot = *state.durableSlot;
  slot.planRevision = "definition";
  constexpr auto source = R"(
    import { DurableObject } from 'cloudflare:workers';
    export class Store extends DurableObject {}
    export default { fetch() { return new Response('ok'); } };
  )"_kj;
  JsonDoc descriptor(kj::str(R"({"workerId":"test/retirement","versionId":"v1",
      "mainModule":"index.js","compatibilityDate":"2026-11-01","memoryLimitMiB":128,"contentHash":")",
      digest(source.asBytes()).c_str(), "\"}"));
  slot.worker = server.compile(slot, descriptor.get(), source);
  auto& worker = *KJ_ASSERT_NONNULL(slot.worker);
  const auto takeLock = Worker::Lock::TakeSynchronously(kj::none);

  struct Marker {
    v8::Global<v8::Object> weak;
    bool collected = false;
  } retired, neighbor;
  const auto now = durableIdleNow();
  const auto oldUse = now - server::DurableAdmission::IDLE_DELAY;
  auto open = [&](kj::StringPtr name, Marker& marker, bool keepEventActive) {
    DurableRoute route{{"tenant", name.cStr()}, {1, 1, 1, 1, "definition", "Store"}, {}, {}, {}};
    auto& admission = *server.durableAdmission;
    auto ticket = server.queueDurable(route, 0, now + std::chrono::seconds(5), now).ticket;
    KJ_REQUIRE(ticket.has_value());
    KJ_REQUIRE(admission.begin(*ticket, 1, route.key, route.open, now) ==
        server::DurableAdmission::Delivery::ACCEPTED);
    auto storageId = digest(name.asBytes());
    auto tree = std::make_shared<DurableTreeContext>(DurableTreeContext{
      .state = state,
      .server = server,
      .slot = state.durableSlot,
      .tree = ticket->tree,
      .uniqueKey = kj::str("coworkerd-do-root-v1-", storageId.c_str()),
      .storageId = kj::str(storageId.c_str()),
      .objectName = kj::str(name),
      .idle = std::make_shared<server::DurableIdleLifecycle>(oldUse, std::chrono::seconds(70)),
    });
    if (!keepEventActive) {
      auto database = server.durableStorage->open(tree->uniqueKey, tree->storageId);
      database->run("CREATE TABLE saved (value INTEGER)");
      database->run("INSERT INTO saved VALUES (29)");
    }
    auto actor = makeDurableActor(tree, worker, kj::str(name), "Store"_kj, Frankenvalue(), 0, 0);
    // This handle follows the actor's lifetime and is deferred when it dies outside the lock.
    auto owned = worker.runInLockScope(takeLock, [&](Worker::Lock& lock) {
      auto* isolate = lock.getIsolate();
      v8::HandleScope handles(isolate);
      v8::Context::Scope context(lock.getContext());
      auto object = v8::Object::New(isolate);
      marker.weak.Reset(isolate, object);
      // V8 calls a weak callback as a function of WeakCallbackInfo<void>.
      marker.weak.SetWeak(static_cast<void*>(&marker), [](const v8::WeakCallbackInfo<void>& info) {
        auto& marker = *static_cast<Marker*>(info.GetParameter());
        marker.weak.Reset();
        marker.collected = true;
      }, v8::WeakCallbackType::kParameter);
      return static_cast<jsg::Lock&>(lock).v8Ref(object);
    });
    state.durableRoots.emplace(tree->tree,
        ThreadState::DurableRoot{
          .actor = kj::mv(actor.value).attachToThisReference(kj::mv(owned)),
          .tree = tree,
          .hooks = actor.hooks,
          .idle = tree->idle,
          .facetsBusy = [](bool) { return false; },
          .facetHasOrdinaryWebSocket = [] { return false; },
          .stopFacets = [](const kj::Exception*) {},
          .notifyReset = [](kj::StringPtr) {},
        });
    server.publishDurableRoot(1, tree->tree);
    slot.hasHostedDurableRoot = true;
    if (!keepEventActive) {
      KJ_REQUIRE(admission.complete(*ticket, 1));
    }
    return std::pair{tree, *ticket};
  };
  auto oldTree = open("retired"_kj, retired, false).first;
  auto [liveTree, liveEvent] = open("neighbor"_kj, neighbor, true);
  server.retireIdleDurableRoots(state, now);
  KJ_EXPECT(server.durableIdleRetirements.load() == 1);
  KJ_EXPECT(!state.durableRoots.contains(oldTree->tree));
  KJ_EXPECT(state.durableRoots.contains(liveTree->tree));

  const auto later = now + std::chrono::seconds(2);
  server.retireIdleDurableRoots(state, later);
  KJ_EXPECT(!retired.collected && !server.releaseDurableMemoryRequested.load());
  KJ_EXPECT(!neighbor.collected && state.durableRoots.contains(liveTree->tree));
  KJ_EXPECT(server.durableAdmission->hasActiveEvent(liveTree->tree));

  KJ_REQUIRE(server.durableAdmission->complete(liveEvent, 1));
  DurableRoute newRoute{{"tenant", "queued"}, {1, 1, 1, 1, "definition", "Store"}, {}, {}, {}};
  auto queued = server.queueDurable(newRoute, 0, now + std::chrono::seconds(5), now).ticket;
  KJ_REQUIRE(queued.has_value());
  server.retireIdleDurableRoots(state, later);
  KJ_EXPECT(state.durableRoots.empty());
  KJ_EXPECT(!retired.collected && !neighbor.collected);
  KJ_EXPECT(!server.releaseDurableMemoryRequested.load());

  server.finishDurable(*queued);
  server.retireIdleDurableRoots(state, later);
  KJ_EXPECT(retired.collected && neighbor.collected);
  KJ_EXPECT(server.releaseDurableMemoryRequested.load());
  auto reopened = server.durableStorage->open(oldTree->uniqueKey, oldTree->storageId);
  KJ_EXPECT(reopened->run("SELECT value FROM saved").getInt(0) == 29);

  // Keep the copy observable after its home releases it.
  auto retainedCopy = state.durableSlot;
  auto& admission = *server.durableAdmission;
  const auto quiet = admission.state().reserved;
  Marker dropped;
  const auto closingTree = open("dropped"_kj, dropped, false).first;
  DurableRoute route{{"tenant", "dropped"}, {1, 1, 1, 1, "definition", "Store"}, {}, {}, {}};
  const auto deadline = now + std::chrono::seconds(5);
  auto attempt = server.queueDurable(route, 0, deadline, later).ticket;
  KJ_REQUIRE(attempt.has_value());
  KJ_REQUIRE(attempt->tree == closingTree->tree);
  KJ_REQUIRE(admission.begin(*attempt, 1, route.key, route.open, later) ==
      server::DurableAdmission::Delivery::ACCEPTED);
  auto retainedActor = kj::addRef(*state.durableRoots.at(closingTree->tree).actor);

  auto& pressure = server.durableHomes.at(1)->home->pressure;
  using Action = server::DurablePressure::Action;
  KJ_REQUIRE(pressure.sample(true, true, false) == Action::CLOSE_PLACEMENT);
  KJ_REQUIRE(pressure.sample(true, true, false) == Action::RESET);
  server.beginDurableReset(state, closingTree->tree, KJ_EXCEPTION(DISCONNECTED, "copy retired"));
  const auto placement = [&] {
    std::lock_guard lock(server.durableRoutingMutex);
    return server.findDurableHome(route, false, later);
  };
  server.releaseDurableMemoryRequested.store(false);
  server.retireIdleDurableRoots(state, later);
  KJ_EXPECT(admission.hasActiveEvent(closingTree->tree));
  KJ_EXPECT(state.durableRoots.contains(closingTree->tree) && !placement());

  server.settleDurableAttempt(state, *attempt, false);
  server.retireIdleDurableRoots(state, later);
  KJ_EXPECT(state.durableRoots.empty() && !admission.homeFor(closingTree->tree));
  KJ_EXPECT(admission.state().reserved == quiet);
  KJ_EXPECT(state.durableActorTrees.contains(retainedActor.get()));
  KJ_REQUIRE(state.durableSlot != nullptr, "copy released with a retained actor");
  KJ_EXPECT(pressure.resetting() && !placement());

  retainedActor = nullptr;
  // Exercise the WAL gate with an empty actor index.
  state.wal = kj::attachRef(channel);
  const auto storageId = digest("closing-connection"_kj.asBytes());
  const auto storageKey = kj::str("coworkerd-do-root-v1-", storageId.c_str());
  auto closingDatabase = server.durableStorage->open(storageKey, storageId.c_str());
  auto closingShipper = server.durableStorage->ship(storageKey,
      {.objectName = kj::str("closing-connection"), .storageId = kj::str(storageId.c_str())},
      *closingDatabase, state.io.provider->getTimer(), channel, {}, 0);
  KJ_EXPECT(state.durableActorTrees.empty() && channel.hasRegistrations());
  // A normal retirement can leave handles for maintenance to collect during the reset.
  state.retiredActors = true;
  server.retireIdleDurableRoots(state, later);
  KJ_REQUIRE(state.durableSlot != nullptr, "copy released with a remaining WAL registration");
  KJ_EXPECT(pressure.resetting() && !placement());
  KJ_EXPECT(dropped.collected && !state.retiredActors, "WAL registration delayed actor cleanup");
  KJ_EXPECT(server.releaseDurableMemoryRequested.load());
  KJ_EXPECT(server.durableIsolateResets.load() == 0);

  closingShipper = nullptr;
  closingDatabase = nullptr;
  KJ_EXPECT(!channel.hasRegistrations());
  server.releaseDurableMemoryRequested.store(false);
  server.retireIdleDurableRoots(state, later);
  KJ_EXPECT(state.durableSlot == nullptr && retainedCopy->worker != kj::none);
  KJ_EXPECT(server.releaseDurableMemoryRequested.load());
  KJ_EXPECT(pressure.accepting() && placement() == 1u);
  KJ_EXPECT(server.durableIsolateResets.load() == 1);

  auto recovery = server.queueDurable(route, 0, deadline, later).ticket;
  KJ_REQUIRE(recovery.has_value());
  KJ_EXPECT(recovery->tree != closingTree->tree);
  KJ_REQUIRE(admission.begin(*recovery, 1, route.key, route.open, later) ==
      server::DurableAdmission::Delivery::ACCEPTED);
  auto recovered = server.durableStorage->open(closingTree->uniqueKey, closingTree->storageId);
  KJ_EXPECT(recovered->run("SELECT value FROM saved").getInt(0) == 29);
  server.settleDurableAttempt(state, *recovery, false);
  KJ_EXPECT(admission.state().reserved == quiet);
}

KJ_TEST("a reclaim requested during maintenance never waits for that pass") {
  initializeV8();
  auto budget = std::make_shared<ResourceBudget>(2ull << 30, 4, 1);
  std::promise<bool> result;
  auto future = result.get_future();
  // An eviction inside the pass can reach reserve()/observe(). The pass entry
  // point the server's maintain() uses sets the flag itself.
  std::thread maintenance([&] {
    KJ_EXPECT(!ResourceBudget::maintaining);
    budget->runMaintenance([&] {
      KJ_EXPECT(ResourceBudget::maintaining, "the maintenance pass must mark its own thread");
      result.set_value(budget->reclaim(1));
    });
    KJ_EXPECT(!ResourceBudget::maintaining);
  });
  bool returned = future.wait_for(std::chrono::seconds(2)) == std::future_status::ready;
  KJ_EXPECT(returned, "the maintenance thread waited for its own reclaim pass");
  if (!returned) budget->finishReclaim(true);
  maintenance.join();
  KJ_EXPECT(!future.get() && budget->reclaimRequested.load());
  // The server's own entry (ThreadedServer::maintain()) marks the pass it runs.
  struct StandIn {
    std::shared_ptr<ResourceBudget> resources;
    bool marked = false;
    void maintainPass() { marked = ResourceBudget::maintaining; }
  } standIn{budget};
  runMaintenanceOf(standIn);
  KJ_EXPECT(standIn.marked, "the server's maintenance entry must mark its own pass");
  KJ_EXPECT(!ResourceBudget::maintaining);
  // Any other thread still waits for a completed pass.
  std::atomic<bool> stop{false};
  std::thread pass([&] {
    while (!stop.load()) {
      if (budget->reclaimRequested.exchange(false)) budget->finishReclaim(false);
      std::this_thread::yield();
    }
  });
  KJ_EXPECT(budget->reclaim(1));
  stop.store(true);
  pass.join();
}

KJ_TEST("HTTP entry evidence comes from delivered requests, not canceled probes") {
  int fds[2];
  KJ_ASSERT(pipe2(fds, O_NONBLOCK | O_CLOEXEC) == 0);
  KJ_DEFER(close(fds[0]); close(fds[1]));
  kj::HttpHeaderTable::Builder builder;
  auto callId = builder.add("x-placement-call-id");
  auto table = builder.build();
  kj::HttpHeaders headers(*table);
  JsonDoc input(kj::str("{\"serverId\":\"s2\",\"processId\":\"p1\","
                        "\"processGeneration\":\"3\",\"workerId\":\"caller\",\"versionId\":\"v1\","
                        "\"invocationId\":\"i7\",\"treeId\":\"t1\"}"));
  char buffer[2048];
  httpEntryObserver(input.get(), "", headers, callId, fds[1])->delivered();
  KJ_EXPECT(read(fds[0], buffer, sizeof(buffer)) == -1 && errno == EAGAIN);
  headers.setPtr(callId, "probe-7");
  { auto canceled = httpEntryObserver(input.get(), "", headers, callId, fds[1]); }
  KJ_EXPECT(read(fds[0], buffer, sizeof(buffer)) == -1 && errno == EAGAIN);
  httpEntryObserver(input.get(), "", headers, callId, fds[1])->delivered();
  auto count = read(fds[0], buffer, sizeof(buffer));
  KJ_ASSERT(count > 0);
  auto stored = kj::str(kj::arrayPtr(buffer, count));
  auto line = stored.asPtr();
  KJ_ASSERT(line.startsWith("[tenant-entry] ") && line.endsWith("\n"));
  JsonDoc row(kj::str(line.slice(strlen("[tenant-entry] "), line.size() - 1)));
  KJ_EXPECT(text(row.get(), "serverId") == "s2");
  KJ_EXPECT(text(row.get(), "processId") == "p1");
  KJ_EXPECT(field(row.get(), "processGeneration").getNumber() == 3);
  KJ_EXPECT(text(row.get(), "invocationId") == "i7");
  KJ_EXPECT(text(row.get(), "target") == "caller@v1");
  KJ_EXPECT(text(row.get(), "entrypoint") == "default");
  KJ_EXPECT(text(row.get(), "callId") == "probe-7");
}

struct PackageModule {
  kj::StringPtr name;
  kj::StringPtr type;
  kj::ArrayPtr<const kj::byte> content;
};
PackageModule packageModule(kj::StringPtr name, kj::StringPtr type, kj::StringPtr content) {
  return {name, type, content.asBytes()};
}

kj::String jsonText(kj::StringPtr value) {
  capnp::MallocMessageBuilder arena;
  auto json = arena.initRoot<Json>();
  json.setString(value);
  return encode(json.asReader());
}

// A format v2 package: its manifest's hash and the package's text.
struct Package {
  kj::String contentHash;
  kj::String text;
};
Package makePackage(kj::ArrayPtr<const PackageModule> modules) {
  kj::Vector<kj::String> declarations, bodies;
  for (auto& module: modules) {
    auto hash = digest(module.content);
    declarations.add(kj::str(R"({"name":")", module.name, R"(","type":")", module.type,
        R"(","sha256":")", hash.c_str(), R"(","bytes":)", module.content.size(), "}"));
    bodies.add(kj::str("\"", hash.c_str(), "\":", jsonText(kj::encodeBase64(module.content))));
  }
  auto manifest = kj::str(R"({"modules":[)", kj::strArray(declarations, ","), "]}");
  return {kj::str(digest(manifest.asBytes()).c_str()),
    kj::str(R"({"manifest":)", jsonText(manifest), R"(,"modules":{)", kj::strArray(bodies, ","),
        "}}")};
}

// The response to one call through an ordinary invocation, or the exception that ended the call.
struct CallOutcome {
  uint status = 0;
  kj::String body;
  kj::Maybe<kj::String> error;

  bool endedBy(kj::StringPtr code) const {
    KJ_IF_SOME(description, error) {
      return description.contains(code);
    }
    return status == 503 && body.contains(code);
  }
};

// A threaded server whose source service serves one package, called through ordinary invocations
// (the trial load among them) of a Worker named test/registry.
class PackageServer {
 public:
  // `fields` are further descriptor fields, each followed by a comma.
  PackageServer(kj::ArrayPtr<const PackageModule> modules, kj::String fields,
      kj::StringPtr rootPlan = R"({"kind":"tenant","namespaces":[]})"_kj)
      : package(makePackage(modules)),
        fields(kj::mv(fields)),
        rootPlan(rootPlan),
        sourceService(*state.headers,
            kj::str(R"({"workerId":"test/registry","versionId":"v1","contentHash":")",
                package.contentHash, R"(","source":)", jsonText(package.text), "}")),
        listener(state.io.provider->getNetwork()
                .parseAddress("127.0.0.1", 0)
                .wait(state.io.waitScope)
                ->listen()),
        sourceServer(state.io.provider->getTimer(), *state.headers, sourceService),
        listening(sourceServer.listenHttp(*listener).eagerlyEvaluate(nullptr)),
        address(kj::str("127.0.0.1:", listener->getPort())),
        server(1, address.cStr(), "", -1, {}, {}, &initializeV8()),
        background(state.errors) {}

  kj::String descriptor(bool trial = false) {
    return kj::str(R"({"workerId":"test/registry","versionId":"v1","format":"v2",)",
        R"("definitionHash":")", package.contentHash, R"(","invocationId":"call-)", ++calls,
        R"(","processId":"process","processGeneration":1,"lease":null,)",
        R"("dispatchReceipt":"0123456789abcdef0123456789abcdef","mainModule":"index.js",)", fields,
        trial ? R"("trial":true,)" : "", R"("contentHash":")", package.contentHash,
        R"(","rootPlan":)", rootPlan,
        R"(,"rootSelection":{"kind":"plain","dispatchChecked":true}})");
  }

  CallOutcome call(kj::StringPtr url, bool trial = false) {
    CallOutcome outcome;
    KJ_IF_SOME(error, kj::runCatchingExceptions([&] {
      Invocation invocation(server, state, background, descriptor(trial), Frankenvalue(), {},
          kj::none);
      auto client = kj::newHttpClient(invocation);
      auto response = client->request(kj::HttpMethod::GET, url, kj::HttpHeaders(*state.headers))
                          .response.wait(state.io.waitScope);
      outcome.status = response.statusCode;
      outcome.body = response.body->readAllText().wait(state.io.waitScope);
    })) {
      outcome.error = kj::str(error.getDescription());
    }
    return outcome;
  }

  // The trial load's report.
  kj::String trial() {
    auto outcome = call("http://test/trial"_kj, true);
    KJ_REQUIRE(outcome.error == kj::none && outcome.status == 200, outcome.status, outcome.error);
    return kj::mv(outcome.body);
  }

  // The body of a call that succeeds.
  kj::String get(kj::StringPtr url = "http://test/"_kj) {
    auto outcome = call(url);
    KJ_REQUIRE(outcome.error == kj::none && outcome.status == 200, outcome.status, outcome.body,
        outcome.error);
    return kj::mv(outcome.body);
  }

  struct SourceService final: kj::HttpService {
    SourceService(const kj::HttpHeaderTable& headers, kj::String reply)
        : headers(headers),
          reply(kj::mv(reply)) {}
    kj::Promise<void> request(kj::HttpMethod method, kj::StringPtr url, const kj::HttpHeaders&,
        kj::AsyncInputStream&, Response& response) override {
      KJ_REQUIRE(method == kj::HttpMethod::GET && url.contains("/v1/source?"), url);
      ++fetches;
      auto output = response.send(200, "OK", kj::HttpHeaders(headers), reply.size());
      co_await output->write(reply.asBytes());
    }
    const kj::HttpHeaderTable& headers;
    kj::String reply;
    uint fetches = 0;
  };

  ThreadState state;
  Package package;
  kj::String fields;
  kj::StringPtr rootPlan;
  SourceService sourceService;
  kj::Own<kj::ConnectionReceiver> listener;
  kj::HttpServer sourceServer;
  kj::Promise<void> listening;
  kj::String address;
  ThreadedServer server;
  kj::TaskSet background;
  uint calls = 0;
};

// Reject each real callback CONNECT after an explicit barrier. The Worker catches
// the refusal, so the next HTTP/JS RPC callback still exercises the production route.
struct BindingRouteSink final: kj::HttpService {
  explicit BindingRouteSink(ThreadState& state)
      : state(state), listener(state.io.provider->getNetwork().parseAddress("127.0.0.1", 0)
            .wait(state.io.waitScope)->listen()),
        http(state.io.provider->getTimer(), *state.headers, *this),
        listening(http.listenHttp(*listener).eagerlyEvaluate(nullptr)) {}

  kj::Promise<void> request(kj::HttpMethod, kj::StringPtr, const kj::HttpHeaders&,
      kj::AsyncInputStream&, Response&) override { KJ_FAIL_REQUIRE("expected binding CONNECT"); }
  kj::Promise<void> connect(kj::StringPtr host, const kj::HttpHeaders&,
      kj::AsyncIoStream&, ConnectResponse& response, kj::HttpConnectSettings) override {
    KJ_EXPECT(host == "coworkerd-server");
    if (++calls == 1) {
      entered.fulfiller->fulfill();
      co_await kj::mv(released.promise);
    }
    if (calls == 2) secondEntered.fulfiller->fulfill();
    auto body = response.reject(503, "routing fixture", kj::HttpHeaders(*state.headers), uint64_t{0});
  }
  kj::String address() { return kj::str("127.0.0.1:", listener->getPort()); }
  ThreadState& state;
  kj::Own<kj::ConnectionReceiver> listener;
  kj::HttpServer http;
  kj::Promise<void> listening;
  kj::PromiseFulfillerPair<void> entered = kj::newPromiseAndFulfiller<void>();
  kj::PromiseFulfillerPair<void> released = kj::newPromiseAndFulfiller<void>();
  kj::PromiseFulfillerPair<void> secondEntered = kj::newPromiseAndFulfiller<void>();
  uint calls = 0;
};

KJ_TEST("registered node owners keep callback routes across interleaved Worker and object events") {
  constexpr auto source = R"JS(
    import { DurableObject } from 'cloudflare:workers';
    async function call(env) {
      const errors = [];
      try { await env.SINK.fetch('http://sink/'); } catch (e) { errors.push(String(e)); }
      try { await env.SINK.ping(); } catch (e) { errors.push(String(e)); }
      return new Response('two callbacks|' + JSON.stringify(errors));
    }
    export default { fetch(request, env) { return call(env); } };
    export class Store extends DurableObject {
      fetch(request) {
        const path = new URL(request.url).pathname;
        if (path === '/timer') {
          this.timerDone = false;
          setTimeout(() => { call(this.env).then(() => { this.timerDone = true; }); }, 50);
          return new Response('timer scheduled');
        }
        if (path === '/timer-status') return new Response(this.timerDone ? 'timer done' : 'timer pending');
        return call(this.env);
      }
    }
  )JS"_kj;
  PackageModule modules[] = {packageModule("index.js", "esm", source)};
  auto package = makePackage(modules);
  for (bool durable: {false, true}) {
    KJ_CONTEXT(durable);
    KJ_EXPECT_LOG(ERROR, "node binding CONNECT failed");
    KJ_EXPECT_LOG(ERROR, "node binding CONNECT failed");
    KJ_EXPECT_LOG(ERROR, "node binding CONNECT failed");
    KJ_EXPECT_LOG(ERROR, "node binding CONNECT failed");
    std::unique_ptr<ThreadedServer> serverStorage;
    ThreadState state;
    state.durableHome = durable ? 1 : 0;
    auto& wait = state.io.waitScope;
    auto& timer = state.io.provider->getTimer();
    BindingRouteSink control(state), first(state), second(state);
    KJ_CONTEXT("callback endpoints", first.calls, second.calls, control.calls);
    auto addresses = kj::str("[", jsonText(control.address()), ",", jsonText(first.address()),
        ",", jsonText(second.address()), "]");
    std::optional<std::string> previous;
    if (const char* value = getenv("COWORKERD_THREADED_BINDING_ADDRESSES")) previous = value;
    KJ_ASSERT(setenv("COWORKERD_THREADED_BINDING_ADDRESSES", addresses.cStr(), 1) == 0);
    KJ_DEFER(if (previous) {
      setenv("COWORKERD_THREADED_BINDING_ADDRESSES", previous->c_str(), 1);
    } else {
      unsetenv("COWORKERD_THREADED_BINDING_ADDRESSES");
    });
    PackageServer::SourceService sourceService(*state.headers,
        kj::str(R"({"workerId":"test/routes","versionId":"v1","contentHash":")",
            package.contentHash, R"(","source":)", jsonText(package.text), "}"));
    auto listener = state.io.provider->getNetwork().parseAddress("127.0.0.1", 0).wait(wait)->listen();
    kj::HttpServer sourceServer(timer, *state.headers, sourceService);
    auto listening = sourceServer.listenHttp(*listener).eagerlyEvaluate(nullptr);
    auto address = kj::str("127.0.0.1:", listener->getPort());
    serverStorage.reset(new ThreadedServer{1, address.cStr(), durable ? "d0:1" : "p0:1", -1,
      kj::newInMemoryDirectory(kj::nullClock()), {}, &initializeV8()});
    auto& server = *serverStorage;
    server.ready = true;
    server.ordinaryRssSampledAt = nowNs();
    server.ordinaryRssBytes = 1;
    const auto space = digest("callback-space"_kj.asBytes());
    const auto object = digest("callback-object"_kj.asBytes());
    auto describe = [&](uint64_t sequence) {
      auto route = durable ? kj::str(R"(,"durableTestRoute":{"namespaceId":")", space.c_str(),
          R"(","objectId":")", object.c_str(), R"(","storageId":")", object.c_str(),
          R"(","uniqueKey":"coworkerd-do-root-v1-)", space.c_str(),
          R"(","generation":"1","dataEpoch":"1","shardEpoch":"1","openId":"1",)",
          R"("definition":"definition","className":"Store","invocationId":"route-)", sequence,
          R"(","expiresMonotonicNs":")", nowNs() + 30'000'000'000, "\"}") : kj::str("");
      return kj::str(R"({"workerId":"test/routes","versionId":"v1","format":"v2",)",
          R"("mainModule":"index.js","compatibilityDate":"2026-11-01","lease":{"expiresAtMonotonicMs":)",
          nowNs() / 1'000'000 + 30'000, R"(},"treeId":"callback-tree","orderSequence":0,)",
          R"("dispatchReceipt":"0123456789abcdef0123456789abcdef",)",
          R"("definitionHash":")", package.contentHash, R"(","contentHash":")", package.contentHash,
          R"(","processId":"process","processGeneration":1,"nodeOwner":99,"invocationId":"route-)",
          sequence, R"(","rootPlan":{"kind":"tenant","namespaces":[],"versionFingerprint":"definition",)",
          R"("serviceBindings":[{"metadata":{"name":"SINK"},"target":{"props":{"assets":true,"entrypoint":""}}}]},)",
          R"("rootSelection":{"kind":"plain","dispatchChecked":true,"namespaceId":")", space.c_str(),
          R"(","objectId":")", object.c_str(), R"(","dataEpoch":"1"})", route, "}");
    };
    ThreadedServer::OrdinaryOwner* owner = nullptr;
    kj::AutoCloseFd homeWake;
    if (durable) {
      auto home = std::make_unique<ThreadedServer::Thread>();
      homeWake = kj::AutoCloseFd(home->wake);
      home->homeId = 1;
      home->home.emplace();
      server.durableHomes.emplace(1, std::move(home));
    } else {
      JsonDoc descriptor(describe(0));
      auto item = std::make_unique<ThreadedServer::OrdinaryOwner>(ordinaryRouteKey(descriptor.get()) + "/1");
      item->published = item->loaded = true;
      item->executionOwner = item->instance = item->generation = 1;
      int pair[2];
      KJ_SYSCALL(socketpair(AF_UNIX, SOCK_STREAM | SOCK_CLOEXEC | SOCK_NONBLOCK, 0, pair));
      item->notify = kj::AutoCloseFd(pair[0]);
      item->mailbox = kj::AutoCloseFd(pair[1]);
      state.ordinaryCopy = item->key;
      owner = item.get();
      auto key = item->key;
      server.ordinaryOwners.emplace(std::move(key), std::move(item));
    }
    uint64_t nextInvocation = 0;
    auto run = [&](uint64_t nodeOwner, kj::StringPtr url = "http://test/") -> kj::Promise<kj::String> {
      const auto invocation = ++nextInvocation;
      const ExecutionEndpoint endpoint{nodeOwner, "fixture-epoch", 1, 1, 1, invocation};
      threaded::rpc::NativeExecutionSession::Client session = kj::heap<RegisteredExecutionBootstrap>(
          server, state, owner, endpoint, std::make_shared<ExecutionAbort>());
      auto request = session.openRequest();
      auto attempt = request.initAttempt();
      endpoint.write(attempt.initEndpoint());
      attempt.setSequence(1);
      attempt.setInvocationId(kj::str("route-", invocation));
      request.setCfBlobJson(describe(invocation));
      auto reply = co_await request.send();
      KJ_REQUIRE(reply.getResult().isPrepared());
      auto dispatcher = reply.getResult().getPrepared().getDispatcher();
      auto service = (co_await dispatcher.getHttpServiceRequest().send()).getHttp();
      auto http = state.http.capnpToKj(kj::mv(service));
      auto client = kj::newHttpClient(*http);
      auto response = co_await client->request(kj::HttpMethod::GET, url, kj::HttpHeaders(*state.headers)).response;
      KJ_EXPECT(response.statusCode == 200);
      auto body = co_await response.body->readAllText();
      KJ_REQUIRE((nodeOwner == 1 ? first.calls : second.calls) > 0,
          "Worker completed before its callback CONNECT", body);
      co_return body;
    };
    auto a = run(1).catch_([&](kj::Exception&& error) -> kj::Promise<kj::String> {
      if (first.entered.fulfiller->isWaiting()) first.entered.fulfiller->reject(error.clone());
      return kj::mv(error);
    }).eagerlyEvaluate(nullptr);
    timer.timeoutAfter(5 * kj::SECONDS, kj::mv(first.entered.promise)).wait(wait);
    auto b = run(2).catch_([&](kj::Exception&& error) -> kj::Promise<kj::String> {
      if (second.entered.fulfiller->isWaiting()) second.entered.fulfiller->reject(error.clone());
      return kj::mv(error);
    }).eagerlyEvaluate(nullptr);
    timer.timeoutAfter(5 * kj::SECONDS, kj::mv(second.entered.promise)).wait(wait);
    KJ_EXPECT(!a.poll(wait) && !b.poll(wait));
    second.released.fulfiller->fulfill();
    KJ_EXPECT(timer.timeoutAfter(5 * kj::SECONDS, kj::mv(b)).wait(wait).startsWith("two callbacks|"));
    KJ_EXPECT(first.calls == 1 && second.calls == 2 && control.calls == 0);
    first.released.fulfiller->fulfill();
    KJ_EXPECT(timer.timeoutAfter(5 * kj::SECONDS, kj::mv(a)).wait(wait).startsWith("two callbacks|"));
    KJ_EXPECT(first.calls == 2 && second.calls == 2 && control.calls == 0);
    if (durable) {
      KJ_CONTEXT("object timer callbacks", first.calls, second.calls, control.calls);
      KJ_EXPECT_LOG(ERROR, "node binding CONNECT failed");
      KJ_EXPECT_LOG(ERROR, "node binding CONNECT failed");
      KJ_EXPECT(run(1, "http://test/timer").wait(wait) == "timer scheduled");
      wait.poll();
      timer.timeoutAfter(5 * kj::SECONDS, kj::mv(control.entered.promise)).wait(wait);
      KJ_EXPECT(first.calls == 2 && second.calls == 2 && control.calls == 1);
      control.released.fulfiller->fulfill();
      timer.timeoutAfter(5 * kj::SECONDS, kj::mv(control.secondEntered.promise)).wait(wait);
      auto finished = [&]() -> kj::Promise<void> {
        while (co_await run(2, "http://test/timer-status") != "timer done") {
          co_await timer.afterDelay(1 * kj::MILLISECONDS);
        }
      };
      timer.timeoutAfter(5 * kj::SECONDS, finished()).wait(wait);
      KJ_EXPECT(first.calls == 2 && second.calls == 2 && control.calls == 2);
    }
    KJ_EXPECT(sourceService.fetches == 1);
  }
}


// HttpServer cancels the entire CONNECT handler on hang-up, before the
// handler can read queued bytes. Like the node's KernelConnection, let the
// stand-in read the records through the end of the stream instead.
class RelayConnection final: public kj::AsyncIoStream {
 public:
  explicit RelayConnection(kj::Own<kj::AsyncIoStream> stream): stream(kj::mv(stream)) {}
  explicit RelayConnection(kj::AsyncIoStream& tlsPipe)
      : tunnel(true), tlsTarget(true), stream(kj::attachRef(tlsPipe)) {}
  kj::Promise<void> whenWriteDisconnected() override {
    if (tunnel) return stream->whenWriteDisconnected();
    return stream->whenWriteDisconnected().then([this]() -> kj::Promise<void> {
      if (tunnel) return kj::NEVER_DONE;
      return kj::READY_NOW;
    });
  }
  kj::Promise<size_t> tryRead(void* data, size_t min, size_t max) override {
    return stream->tryRead(data, min, max);
  }
  kj::Promise<void> write(kj::ArrayPtr<const kj::byte> bytes) override {
    return stream->write(bytes);
  }
  kj::Promise<void> write(kj::ArrayPtr<const kj::ArrayPtr<const kj::byte>> pieces) override {
    if (tlsTarget && pieces.size() == 2 && pieces[0] == "\0\0\0\0"_kj.asBytes() &&
        pieces[1].size() == 0) {
      return sendTargetEnd(pieces);
    }
    return stream->write(pieces);
  }
  void shutdownWrite() override { stream->shutdownWrite(); }
  void startTunnel() { tunnel = true; }

 private:
  // After receiving close_notify, socket.close() can drop the Unix connection
  // before the relay sends the target's final end record. Only that reverse
  // write may race a disconnect. Keep both client-to-target checks in serveTls().
  kj::Promise<void> sendTargetEnd(kj::ArrayPtr<const kj::ArrayPtr<const kj::byte>> pieces) {
    KJ_TRY {
      co_await stream->write(pieces);
    }
    KJ_CATCH(e) {
      if (e.getType() != kj::Exception::Type::DISCONNECTED) kj::throwFatalException(kj::mv(e));
    }
  }

  bool tunnel = false;
  bool tlsTarget = false;
  kj::Own<kj::AsyncIoStream> stream;
};

class RelayListener final: public kj::ConnectionReceiver {
 public:
  explicit RelayListener(kj::ConnectionReceiver& inner): inner(inner) {}
  kj::Promise<kj::Own<kj::AsyncIoStream>> accept() override {
    co_return kj::heap<RelayConnection>(co_await inner.accept());
  }
  kj::uint getPort() override { return inner.getPort(); }

 private:
  kj::ConnectionReceiver& inner;
};

void runSocketWorker(kj::StringPtr source, bool trusted) {
  if (trusted) threaded::test::setTrust();
  KJ_DEFER(threaded::loadEgressRoots(kj::AutoCloseFd()));
  PackageModule modules[] = {packageModule("index.js", "esm", source)};
  auto dir = kj::str("/tmp/workerd-egress-XXXXXX");
  KJ_REQUIRE(mkdtemp(dir.begin()) != nullptr);
  auto path = kj::str(dir, "/relay");
  auto address = kj::str("unix:", path);
  KJ_DEFER(unlink(path.cStr()); rmdir(dir.cStr()));
  constexpr auto ENV = "COWORKERD_THREADED_EGRESS_ADDRESS";
  std::optional<std::string> previous;
  if (auto* value = getenv(ENV)) previous = value;
  KJ_SYSCALL(setenv(ENV, address.cStr(), 1));
  KJ_DEFER(if (previous) setenv(ENV, previous->c_str(), 1); else unsetenv(ENV));
  const kj::StringPtr flags[] = {"nodejs_compat"_kj};
  PackageServer worker(modules, compatibilityFields(REGISTRY_SELECTIONS[1], flags));
  auto& state = worker.state;
  auto& wait = state.io.waitScope;
  struct Observations {
    kj::String source;
    unsigned accepted = 0;
    unsigned ends = 0;
    unsigned transfers = 0;
    unsigned tlsEnds = 0;
    kj::PromiseFulfillerPair<void> allTransfers = kj::newPromiseAndFulfiller<void>();
    kj::PromiseFulfillerPair<void> allTlsEnds = kj::newPromiseAndFulfiller<void>();
  } relay;
  struct Relay final: kj::HttpService {
    Relay(ThreadState& state, Observations& observed, RelayConnection& connection)
        : state(state), observed(observed), connection(connection) {}
    ThreadState& state;
    Observations& observed;
    RelayConnection& connection;
    kj::Promise<void> request(kj::HttpMethod method, kj::StringPtr,
        const kj::HttpHeaders& headers, kj::AsyncInputStream&, Response& response) override {
      KJ_REQUIRE(method == kj::HttpMethod::GET && observed.accepted == 33 && observed.ends == 0);
      KJ_REQUIRE(KJ_REQUIRE_NONNULL(headers.get(state.egressSource)) == observed.source);
      auto output = response.send(200, "OK", kj::HttpHeaders(*state.headers), 9);
      co_await output->write("unchanged"_kj.asBytes());
    }
    kj::Promise<void> connect(kj::StringPtr authority, const kj::HttpHeaders& headers,
        kj::AsyncIoStream& pipe, ConnectResponse& response, kj::HttpConnectSettings) override {
      auto host = kj::str(authority);
      auto identity = KJ_REQUIRE_NONNULL(headers.get(state.egressSource));
      if (observed.source.size() == 0) observed.source = kj::str(identity);
      if (host == "mail.test:25") {
        kj::HttpHeaders error(*state.headers);
        error.setPtr(state.egressError, "EGRESS_DENIED: port");
        error.addPtrPtr("proxy-status", "coworkerd; error=http_request_denied");
        response.reject(403, "Denied", error, uint64_t(0));
        co_return;
      }
      KJ_REQUIRE(identity == observed.source);
      struct Refusal {
        kj::StringPtr host;
        kj::StringPtr reason;
        kj::StringPtr proxy;
      };
      static const Refusal refusals[] = {
        {"dns.test:1234", "EGRESS_FAILED: dns", "coworkerd; error=dns_error"},
        {"refused.test:1234", "EGRESS_FAILED: connect", "coworkerd; error=connection_refused"},
        {"route.test:1234", "EGRESS_FAILED: connect", "coworkerd; error=destination_ip_unroutable"},
        {"timeout.test:1234", "EGRESS_FAILED: timeout", "coworkerd; error=connection_timeout"},
      };
      for (auto& row: refusals) {
        if (host != row.host) continue;
        kj::HttpHeaders error(*state.headers);
        error.setPtr(state.egressError, row.reason);
        error.addPtrPtr("proxy-status", row.proxy);
        response.reject(502, "Failed", error, uint64_t(0));
        co_return;
      }
      connection.startTunnel();
      response.accept(200, "OK", kj::HttpHeaders(*state.headers));
      if (host.endsWith(":7443")) {
        RelayConnection transport(pipe);
        auto serve = threaded::test::serveTls(state.io.provider->getNetwork(), transport);
        if (host.startsWith("wrong.")) {
          // Verification failure cuts the Unix side during the handshake.
          co_await kj::mv(serve).catch_([](kj::Exception&&) {});
        } else {
          co_await serve;
          // Count only after the target has seen close_notify and the relay
          // has read the client's normal end record.
          if (++observed.tlsEnds == 4) observed.allTlsEnds.fulfiller->fulfill();
        }
        co_return;
      }
      if (host == "missing-roots.test:1234") {
        kj::byte data[1];
        KJ_REQUIRE(co_await pipe.tryRead(data, 1, 1) == 0);
        co_return;
      }
      if (host == "half.test:1234") {
        co_await pipe.write("\0\0\0\0"_kj.asBytes());
        kj::byte reply[9];
        co_await pipe.read(reply);
        KJ_REQUIRE(memcmp(reply, "\0\0\0\1*\0\0\0\0", 9) == 0);
        co_return;
      }
      if (host.startsWith("transfer-")) {
        // Read one record at a time with a slow first read. No reply is
        // required for an explicit socket close or an abort.
        co_await state.io.provider->getTimer().afterDelay(25 * kj::MILLISECONDS);
        auto framed = threaded::newEgressStream(kj::attachRef(pipe), true);
        auto bytes = kj::heapArray<kj::byte>(200 * 1024);
        co_await framed->read(bytes.asPtr());
        for (auto b: bytes) KJ_REQUIRE(b == 90);
        kj::byte extra;
        if (host == "transfer-abort.test:1234") {
          KJ_TRY {
            co_await framed->tryRead(&extra, 1, 1);
            KJ_FAIL_REQUIRE("abort sent an end record");
          }
          KJ_CATCH(e) {
            KJ_REQUIRE(e.getType() == kj::Exception::Type::DISCONNECTED);
          }
        } else {
          KJ_REQUIRE(co_await framed->tryRead(&extra, 1, 1) == 0);
          if (host == "transfer-writer.test:1234") co_await framed->finishWrite();
        }
        if (++observed.transfers == 3) observed.allTransfers.fulfiller->fulfill();
        co_return;
      }
      bool hold = host.startsWith("hold.");
      bool sent = host.startsWith("sent-");
      if (hold) ++observed.accepted;
      auto end = [&]() -> kj::Promise<void> {
        kj::byte marker[4];
        co_await pipe.read(marker);
        KJ_REQUIRE(memcmp(marker, "\0\0\0\0", 4) == 0);
      };
      if (sent || hold) co_await end();
      if (hold) {
        ++observed.ends;
        co_return;
      }
      co_await pipe.write("\0\0\0\3abc"_kj.asBytes());
      if (host.contains("cut.")) co_return;
      co_await pipe.write("\0\0\0\0"_kj.asBytes());
      if (!sent && !host.startsWith("immediate.")) co_await end();
    }
  };
  auto listener = state.io.provider->getNetwork().parseAddress(address).wait(wait)->listen();
  auto& timer = state.io.provider->getTimer();
  kj::HttpServer http(timer, *state.headers,
      [&](kj::AsyncIoStream& connection) -> kj::Own<kj::HttpService> {
    return kj::heap<Relay>(state, relay, kj::downcast<RelayConnection>(connection));
  });
  RelayListener draining(*listener);
  auto listening = http.listenHttp(draining).eagerlyEvaluate(nullptr);
  Invocation invocation(worker.server, state, worker.background, worker.descriptor(), Frankenvalue(),
      {}, kj::none);
  auto client = kj::newHttpClient(invocation);
  auto verify = [&]() -> kj::Promise<void> {
    auto response = co_await client->request(
        kj::HttpMethod::GET, "http://test/", kj::HttpHeaders(*state.headers)).response;
    auto reply = co_await response.body->readAllText();
    KJ_ASSERT(response.statusCode == 200 && reply == "verified", response.statusCode, reply);
    if (trusted) co_await kj::mv(relay.allTlsEnds.promise);
  };
  timer.timeoutAfter(10 * kj::SECONDS, verify()).wait(wait);
  if (!trusted) timer.timeoutAfter(2 * kj::SECONDS, kj::mv(relay.allTransfers.promise)).wait(wait);
  KJ_EXPECT(relay.ends == (trusted ? 0u : 33u));
  KJ_EXPECT(relay.transfers == (trusted ? 0u : 3u));
  KJ_EXPECT(relay.tlsEnds == (trusted ? 4u : 0u));
}

KJ_TEST("threaded global sockets use the fetch source, free 32 slots and distinguish cuts in JS") {
  constexpr auto source = R"JS(
    import { connect } from 'cloudflare:sockets';
    import net from 'node:net';
    export default { async fetch() {
      const assert = (ok, what) => { if (!ok) throw Error(what); };
      const rejected = p => p.then(() => false, () => true);
      const denied = connect('mail.test:25');
      const refusal = await denied.opened.then(() => '', e => e.message);
      assert(refusal === 'proxy request failed, cannot connect to the specified address (EGRESS_DENIED: port)', refusal);
      assert(await rejected(denied.closed), 'port 25 closed');
      for (const [host, code] of [['dns', 'ENOTFOUND'], ['refused', 'ECONNREFUSED'],
          ['route', 'EHOSTUNREACH'], ['timeout', 'ETIMEDOUT']]) {
        const error = await new Promise((resolve, reject) => {
          net.connect(1234, host + '.test').once('error', resolve).once('connect', () => reject(Error(host)));
        });
        assert(error.code === code, host + ' ' + error.code + ' ' + error.message);
      }
      for (const secureTransport of ['on', 'starttls']) {
        let socket = connect('missing-roots.test:1234', {secureTransport});
        if (secureTransport === 'starttls') {
          await socket.opened;
          socket = socket.startTls({expectedServerHostname: 'localhost'});
        }
        const message = await socket.opened.then(() => '', e => e.message);
        assert(message.endsWith('(TLS: no trust roots)'), secureTransport + ' ' + message);
      }
      const sockets = Array.from({length: 33}, () => connect('hold.test:1234'));
      await Promise.all(sockets.map(s => s.opened));
      assert(await (await fetch('http://example.test/')).text() === 'unchanged', 'fetch');
      await Promise.all(sockets.map(s => s.close()));
      const half = connect('half.test:1234', {allowHalfOpen: true});
      await half.opened;
      assert((await half.readable.getReader().read()).done, 'half-open EOF');
      const writer = half.writable.getWriter();
      await writer.write(new Uint8Array([42]));
      await writer.close();
      await half.closed;
      for (const finish of ['writer', 'socket', 'abort']) {
        const socket = connect('transfer-' + finish + '.test:1234');
        await socket.opened;
        const w = socket.writable.getWriter();
        const sending = w.write(new Uint8Array(200 * 1024).fill(90));
        if (finish === 'abort') {
          await sending;
          await w.abort();
          assert(await rejected(socket.closed), 'abort resolved closed');
        } else {
          await Promise.all([sending, finish === 'socket' ? socket.close() : w.close()]);
          await socket.closed;
        }
      }
      for (const late of [false, true]) {
        for (const end of ['normal', 'cut', 'sent-normal', 'sent-cut', 'immediate']) {
          const socket = connect(end + '.test:1234');
          await socket.opened;
          const w = socket.writable.getWriter();
          await w.write(new Uint8Array());
          if (end.startsWith('sent-')) await w.close();
          w.releaseLock();
          const lost = end.endsWith('cut');
          const closed = rejected(socket.closed);
          if (late && (lost || end === 'immediate')) assert(await closed === lost, end + ' closed first');
          const r = socket.readable.getReader();
          const bytes = [];
          while (bytes.length < 3) {
            const {value, done} = await r.read();
            assert(!done, end + ' short read');
            bytes.push(...value);
          }
          assert(bytes.join(',') === '97,98,99', end + ' bytes');
          if (lost) assert(await rejected(r.read()), end + ' read resolved');
          else assert((await r.read()).done, end + ' EOF');
          assert(await closed === lost, end + ' closed');
        }
      }
      return new Response('verified');
    }};
  )JS"_kj;
  runSocketWorker(source, false);
}

KJ_TEST("threaded JS verifies a TLS server on a loopback socket directly and at upgrade") {
  runSocketWorker(R"JS(
    import { connect } from 'cloudflare:sockets';
    export default { async fetch() {
      for (const secureTransport of ['on', 'starttls']) {
        for (const read of ['mismatch', 'iterate', 'text']) {
          const correct = read !== 'mismatch';
          const name = correct ? 'localhost.' : 'wrong.test';
          const host = secureTransport === 'starttls' && correct ? 'upgrade.test' : name;
          let socket = connect(host + ':7443', {secureTransport});
          if (secureTransport === 'starttls') {
            await socket.opened;
            socket = socket.startTls({ expectedServerHostname: name });
          }
          if (!correct) {
            const why = await socket.opened.then(() => '', e => e.message);
            if (!why.endsWith('(TLS: name mismatch)')) throw Error(secureTransport + ' ' + why);
            continue;
          }
          await socket.opened;
          await socket.writable.getWriter().write(new TextEncoder().encode('ping'));
          let result = '';
          if (read === 'iterate') {
            const decoder = new TextDecoder();
            for await (const chunk of socket.readable) result += decoder.decode(chunk);
          } else {
            result = await new Response(socket.readable).text();
            await socket.close();
          }
          if (result !== 'pong') throw Error(secureTransport + ' ' + read + ' ' + result);
          await socket.closed;
        }
      }
      return new Response('verified');
    }};
  )JS"_kj, true);
}

KJ_TEST("outbound egress WebSocket client supplies entropy and relays frames and close") {
  initializeV8();
  ThreadState state;
  auto& wait = state.io.waitScope;
  struct Echo final: kj::HttpService {
    explicit Echo(ThreadState& state): state(state) {}
    kj::Promise<void> request(kj::HttpMethod method,
        kj::StringPtr,
        const kj::HttpHeaders& headers,
        kj::AsyncInputStream&,
        Response& response) override {
      KJ_EXPECT(method == kj::HttpMethod::GET && headers.isWebSocket());
      KJ_EXPECT(KJ_ASSERT_NONNULL(headers.get(state.egressSource)) == "fixture-source");
      KJ_EXPECT(KJ_ASSERT_NONNULL(headers.get(kj::HttpHeaderId::SEC_WEBSOCKET_KEY)).size() > 0);
      auto socket = response.acceptWebSocket(kj::HttpHeaders(*state.headers));
      auto message = co_await socket->receive();
      KJ_ASSERT(message.is<kj::String>());
      co_await socket->send(message.get<kj::String>());
      auto ended = co_await socket->receive();
      KJ_ASSERT(ended.is<kj::WebSocket::Close>());
      auto& close = ended.get<kj::WebSocket::Close>();
      KJ_EXPECT(close.code == 1000 && close.reason == "done");
      co_await socket->close(close.code, close.reason);
      done.fulfiller->fulfill();
    }
    ThreadState& state;
    kj::PromiseFulfillerPair<void> done = kj::newPromiseAndFulfiller<void>();
  } echo(state);
  auto& network = state.io.provider->getNetwork();
  auto listener = network.parseAddress("127.0.0.1", 0).wait(wait)->listen();
  kj::HttpServer server(state.io.provider->getTimer(), *state.headers, echo);
  auto listening = server.listenHttp(*listener).eagerlyEvaluate(nullptr);
  EgressWorker worker(state, network.parseAddress("127.0.0.1", listener->getPort()).wait(wait),
      kj::str("fixture-source"));
  auto client = kj::newHttpClient(worker);
  auto opened =
      client->openWebSocket("http://fixture.invalid/", kj::HttpHeaders(*state.headers)).wait(wait);
  KJ_ASSERT(opened.statusCode == 101);
  auto socket = kj::mv(opened.webSocketOrBody.get<kj::Own<kj::WebSocket>>());
  socket->send("hello"_kj).wait(wait);
  auto message = socket->receive().wait(wait);
  KJ_ASSERT(message.is<kj::String>());
  KJ_EXPECT(message.get<kj::String>() == "hello");
  socket->close(1000, "done").wait(wait);
  auto close = socket->receive().wait(wait);
  KJ_ASSERT(close.is<kj::WebSocket::Close>());
  KJ_EXPECT(close.get<kj::WebSocket::Close>().code == 1000);
  echo.done.promise.wait(wait);
}

kj::String outboundPolicyField(kj::StringPtr params) {
  return kj::str(R"("outboundPolicy":{"paramsJson":)", jsonText(params),
      R"(,"source":{"tenant":"customer","worker":"customer/api","version":"v7"}},)");
}

KJ_TEST("outbound descriptors deliver parameters and source only to the selected invocation") {
  constexpr auto source = R"SCRIPT(
    import { WorkerEntrypoint } from "cloudflare:workers";
    let ordinary;
    function serve(env) {
      if (!env.customer) ordinary = env;
      if (ordinary && "customer" in ordinary) throw new Error("ordinary environment changed");
      const source = env.COWORKERD_OUTBOUND_SOURCE;
      return new Response([env.BASE, env.customer ?? "ordinary",
        source ? [source.tenant, source.worker, source.version].join(":") : "none"].join("|"));
    }
    export default { fetch(request, env) { return serve(env); } };
    export class Policy extends WorkerEntrypoint {
      constructor(ctx, env) { super(ctx, env); this.customer = env.customer; }
      fetch() {
        if (this.customer !== this.env.customer) throw new Error("constructor environment changed");
        return serve(this.env);
      }
    }
  )SCRIPT"_kj;
  PackageModule modules[] = {packageModule("index.js", "esm", source)};
  for (auto& selection: REGISTRY_SELECTIONS) {
    for (auto entrypoint: {"default"_kj, "Policy"_kj}) {
      KJ_CONTEXT(selection.date, selection.flag, entrypoint);
      auto ordinaryFields = kj::str(compatibilityFields(selection),
          R"("variables":[{"name":"BASE","type":"text","value":"binding"}],)");
      PackageServer worker(modules, kj::str(ordinaryFields));
      KJ_EXPECT(worker.get() == "binding|ordinary|none");
      for (auto customer: {"a"_kj, "b"_kj}) {
        worker.fields = kj::str(ordinaryFields, "\"entrypoint\":", jsonText(entrypoint), ",",
            outboundPolicyField(kj::str("{\"customer\":", jsonText(customer), "}")));
        KJ_EXPECT(worker.get() == kj::str("binding|", customer, "|customer:customer/api:v7"));
      }
      worker.fields = kj::str(ordinaryFields);
      KJ_EXPECT(worker.get() == "binding|ordinary|none");
      KJ_EXPECT(worker.sourceService.fetches == 1);
      KJ_EXPECT(worker.server.compilations.load() == 1);
    }
  }
}

KJ_TEST("outbound descriptors bound parameter bytes and validate source identity") {
  auto read = [](kj::StringPtr params) {
    JsonDoc descriptor(kj::str("{", outboundPolicyField(params), "\"unused\":null}"));
    return readOutboundPolicyEnvironment(descriptor.get());
  };
  JsonDoc ordinary("{}");
  KJ_EXPECT(readOutboundPolicyEnvironment(ordinary.get()) == kj::none);
  KJ_EXPECT(read("{}") != kj::none);
  auto large = kj::heapString(64 * 1024 + 1);
  memset(large.begin(), ' ', large.size());
  KJ_EXPECT_THROW_MESSAGE("outbound parameters exceed 64 KiB", read(large));
  JsonDoc invalidSource(R"({"outboundPolicy":{"paramsJson":"{}",
    "source":{"tenant":"customer","worker":"other/api","version":"v7"}}})");
  KJ_EXPECT_THROW_MESSAGE(
      "invalid outbound source identity", readOutboundPolicyEnvironment(invalidSource.get()));
}

KJ_TEST("nested call envelopes do not inherit the outbound parameter or source object") {
  PackageModule modules[] = {
    packageModule("index.js", "esm", "export default {fetch() {return new Response('OK')}}")};
  PackageServer worker(modules, kj::str(""));
  auto parent = kj::str(R"({"workerId":"platform/policy","versionId":"v1",)",
      R"("contentHash":"content","definitionHash":"definition","treeId":"tree",)",
      R"("invocationId":"policy-call","requiresChildSequence":true,"orderSequence":7,)",
      R"("lease":{"expiresAtMonotonicMs":30000},)",
      outboundPolicyField("{\"customer\":\"private\"}"), R"("unused":null})");
  auto slot = std::make_shared<Slot>();
  slot->reservation = std::make_shared<ResourceReservation>(worker.server.resources, 128);
  auto channels =
      kj::refcounted<Channels>(worker.state, worker.server, slot, withoutOutboundPolicy(parent));
  KJ_EXPECT(field(channels->input(), "outboundPolicy").isNull());
  KJ_EXPECT(!channels->document.original.asPtr().contains("private"));
  JsonDoc service(R"({"workerId":"platform/helper","versionId":"v2",
    "contentHash":"other-content","definitionHash":"other-definition"})");
  for (bool ownExport: {false, true}) {
    auto target = ownExport ? channels->input() : service.get();
    JsonDoc nested(channels->envelope(target, ownExport ? "Policy" : "default", false));
    KJ_EXPECT(field(nested.get(), "outboundPolicy").isNull());
    KJ_EXPECT(field(nested.get(), "paramsJson").isNull());
    KJ_EXPECT(field(nested.get(), "source").isNull());
    KJ_EXPECT(text(nested.get(), "parentInvocationId") == "policy-call");
    KJ_EXPECT(
        text(nested.get(), "workerId") == (ownExport ? "platform/policy" : "platform/helper"));
    KJ_EXPECT(text(nested.get(), "entrypoint") == (ownExport ? "Policy" : "default"));
  }
}

KJ_TEST("outbound channel descriptors release parameters without rounding inherited fields") {
  auto params = kj::heapString(64 * 1024);
  memset(params.begin(), 'x', params.size());
  for (auto literal: {"123456789.12345679", "123456789.12345678", "9007199254740991",
         "1.2345678901234567e+12", "1e+09", "0.00100"}) {
    auto original = kj::str("{", outboundPolicyField(params),
        R"("orderSequence":18446744073709551615,"lease":{"expiresAtMonotonicMs":)", literal,
        "},\"tail\":\"retained\"}");
    JsonDoc channels(withoutOutboundPolicy(original));
    KJ_EXPECT(channels.original.size() < 256);
    KJ_EXPECT(field(channels.get(), "outboundPolicy").isNull());
    KJ_EXPECT(text(channels.get(), "tail") == "retained");
    KJ_EXPECT(
        threaded::rawPath(channels.original.cStr(), {"lease", "expiresAtMonotonicMs"}) == literal);
    KJ_EXPECT(
        threaded::rawField(channels.original.cStr(), "orderSequence") == "18446744073709551615");
  }
}

// Loads `modules` on each selection, checks that the trial load accepts the Worker, and expects
// the main module's answer to a GET to be the registry's name, a colon and `expected`.
void expectServes(kj::ArrayPtr<const PackageModule> modules, kj::StringPtr expected,
    kj::ArrayPtr<const kj::StringPtr> flags = nullptr) {
  for (auto& selection: REGISTRY_SELECTIONS) {
    KJ_CONTEXT(selection.date, selection.flag);
    PackageServer worker(modules, compatibilityFields(selection, flags));
    auto report = worker.trial();
    KJ_EXPECT(report.startsWith(R"({"ok":true,)"), report);
    KJ_EXPECT(worker.get() == kj::str(registryName(selection), ":", expected));
  }
}

KJ_TEST("an ES module Worker loads and serves on the registry its date and flags select") {
  auto index = kj::str(REGISTRY_PROBE,
      "export default { fetch() { return new Response(registry + ':esm'); } };");
  PackageModule modules[] = {packageModule("index.js", "esm", index)};
  expectServes(modules, "esm");
}

KJ_TEST("a CommonJS module and its require() load on both registries") {
  auto index = kj::str(REGISTRY_PROBE, "import lib from './lib.cjs';\n",
      "export default { fetch() { return new Response(registry + ':' + lib.kind + ':' + lib.inner); } };");
  PackageModule modules[] = {packageModule("index.js", "esm", index),
    packageModule("lib.cjs", "cjs", "module.exports = { kind: 'cjs', inner: require('./inner.cjs').value };"),
    packageModule("inner.cjs", "cjs", "exports.value = 'inner';")};
  expectServes(modules, "cjs:inner");
}

KJ_TEST("a text module loads on both registries") {
  auto index = kj::str(REGISTRY_PROBE, "import note from './note.txt';\n",
      "export default { fetch() { return new Response(registry + ':' + typeof note + ':' + note); } };");
  PackageModule modules[] = {
    packageModule("index.js", "esm", index), packageModule("note.txt", "text", "plain text")};
  expectServes(modules, "string:plain text");
}

KJ_TEST("a data module loads on both registries") {
  auto index = kj::str(REGISTRY_PROBE, "import blob from './blob.bin';\n",
      "export default { fetch() {\n",
      "  return new Response(registry + ':' + (blob instanceof ArrayBuffer) + ':' + new Uint8Array(blob).join(','));\n",
      "} };");
  const kj::byte blob[] = {1, 2, 3, 250};
  PackageModule modules[] = {
    packageModule("index.js", "esm", index), {"blob.bin"_kj, "data"_kj, kj::arrayPtr(blob)}};
  expectServes(modules, "true:1,2,3,250");
}

KJ_TEST("a JSON module loads on both registries") {
  auto index = kj::str(REGISTRY_PROBE, "import conf from './conf.json';\n",
      "export default { fetch() { return new Response(registry + ':' + JSON.stringify(conf)); } };");
  PackageModule modules[] = {packageModule("index.js", "esm", index),
    packageModule("conf.json", "json", R"({ "answer": 42, "list": [1, "two"] })")};
  expectServes(modules, R"({"answer":42,"list":[1,"two"]})");
}

// A module of one function, add(a, b), that returns a + b.
constexpr kj::byte ADD_WASM[] = {0x00, 0x61, 0x73, 0x6d, 0x01, 0x00, 0x00, 0x00, 0x01, 0x07, 0x01,
  0x60, 0x02, 0x7f, 0x7f, 0x01, 0x7f, 0x03, 0x02, 0x01, 0x00, 0x07, 0x07, 0x01, 0x03, 0x61, 0x64,
  0x64, 0x00, 0x00, 0x0a, 0x09, 0x01, 0x07, 0x00, 0x20, 0x00, 0x20, 0x01, 0x6a, 0x0b};

KJ_TEST("a WebAssembly module loads on both registries") {
  auto index = kj::str(REGISTRY_PROBE, "import add from './add.wasm';\n",
      "export default { fetch() {\n",
      "  const instance = new WebAssembly.Instance(add);\n",
      "  return new Response(registry + ':' + (add instanceof WebAssembly.Module) + ':' + instance.exports.add(2, 3));\n",
      "} };");
  PackageModule modules[] = {
    packageModule("index.js", "esm", index), {"add.wasm"_kj, "wasm"_kj, kj::arrayPtr(ADD_WASM)}};
  expectServes(modules, "true:5");
}

KJ_TEST("a dynamic import() loads a module once on both registries") {
  auto index = kj::str(REGISTRY_PROBE, "export default { async fetch() {\n",
      "  const late = await import('./late.js');\n",
      "  return new Response(registry + ':' + late.value + ':' + late.count());\n", "} };");
  PackageModule modules[] = {packageModule("index.js", "esm", index),
    packageModule("late.js", "esm", "let calls = 0; export const value = 'late'; export function count() { return ++calls; }")};
  for (auto& selection: REGISTRY_SELECTIONS) {
    KJ_CONTEXT(selection.date, selection.flag);
    PackageServer worker(modules, compatibilityFields(selection));
    KJ_EXPECT(worker.trial().startsWith(R"({"ok":true,)"));
    KJ_EXPECT(worker.get() == kj::str(registryName(selection), ":late:1"));
    KJ_EXPECT(worker.get() == kj::str(registryName(selection), ":late:2"));
  }
}

// Module URLs under the new registry: the bundle's base is file:///bundle/, so a module's
// import.meta.url is that base and its name. A Worker sees its modules as files under /bundle
// on both registries.
KJ_TEST("import.meta.url is the module's URL under file:///bundle/ on the new registry only") {
  auto index = kj::str(REGISTRY_PROBE, "import fs from 'node:fs';\n",
      "import { url as innerUrl } from './sub/inner.js';\n",
      "export default { fetch() {\n",
      "  const meta = import.meta;\n",
      "  return new Response(registry + ':' + JSON.stringify({ url: meta.url, inner: innerUrl,\n",
      "    main: meta.main, filename: meta.filename, dirname: meta.dirname,\n",
      "    resolved: typeof meta.resolve === 'function' ? meta.resolve('./other.js') : null,\n",
      "    file: fs.existsSync('/bundle/index.js'), innerFile: fs.existsSync('/bundle/sub/inner.js') }));\n",
      "} };");
  PackageModule modules[] = {packageModule("index.js", "esm", index),
    packageModule("sub/inner.js", "esm", "export const url = import.meta.url;")};
  const kj::StringPtr flags[] = {"nodejs_compat"_kj};
  for (auto& selection: REGISTRY_SELECTIONS) {
    KJ_CONTEXT(selection.date, selection.flag);
    PackageServer worker(modules, compatibilityFields(selection, flags));
    KJ_EXPECT(worker.trial().startsWith(R"({"ok":true,)"));
    auto body = worker.get();
    if (selection.newRegistry) {
      KJ_EXPECT(body == R"(new:{"url":"file:///bundle/index.js","inner":"file:///bundle/sub/inner.js",)"
                        R"("main":true,"filename":"/bundle/index.js","dirname":"/bundle",)"
                        R"("resolved":"file:///bundle/other.js","file":true,"innerFile":true})", body);
    } else {
      KJ_EXPECT(body == R"(legacy:{"resolved":null,"file":true,"innerFile":true})", body);
    }
  }
}

// A Worker reads its text, data, and ES modules under /bundle during trial load and serving on
// both registries; writes and deletes under /bundle are refused while /tmp stays writable.
KJ_TEST("a Worker reads its text, data and ES modules under /bundle read-only and keeps /tmp") {
  const kj::byte blobBytes[] = {0x00, 0x01, 0x7f, 0x80, 0xfe, 0xff};
  const kj::StringPtr noteText = "hello from text module\nline 2"_kj;
  const kj::StringPtr helperSource = "export const helperTag = 'bundle-helper';\n"_kj;
  auto index = kj::str(REGISTRY_PROBE,
      "import fs from 'node:fs';\n",
      "import { helperTag } from './sub/helper.js';\n",
      "const loadedAtStartup = fs.readFileSync('/bundle/docs/notes.txt', 'utf8');\n",
      "export default { async fetch() {\n",
      "  const readHandle = () => {\n",
      "    const fd = fs.openSync('/bundle/bin/blob.bin', 'r');\n",
      "    try {\n",
      "      const buf = Buffer.alloc(6);\n",
      "      const n = fs.readSync(fd, buf, 0, buf.length, 0);\n",
      "      return Array.from(buf.subarray(0, n));\n",
      "    } finally {\n",
      "      fs.closeSync(fd);\n",
      "    }\n",
      "  };\n",
      "  const blobCopy = await fs.openAsBlob('/bundle/docs/notes.txt');\n",
      "  const blobCopyText = await blobCopy.text();\n",
      "  const catchCode = (fn) => { try { fn(); return 'ok'; } catch (e) { return e.code || e.message; } };\n",
      "  const writeNew = catchCode(() => fs.writeFileSync('/bundle/new.txt', 'nope'));\n",
      "  const overwrite = catchCode(() => fs.writeFileSync('/bundle/docs/notes.txt', 'nope'));\n",
      "  const unlinkErr = catchCode(() => fs.unlinkSync('/bundle/docs/notes.txt'));\n",
      "  const mkdirErr = catchCode(() => fs.mkdirSync('/bundle/created'));\n",
      "  const tmpExistedBefore = fs.existsSync('/tmp/scratch.txt');\n",
      "  fs.writeFileSync('/tmp/scratch.txt', 'tmp-ok');\n",
      "  const tmpRead = fs.readFileSync('/tmp/scratch.txt', 'utf8');\n",
      "  fs.unlinkSync('/tmp/scratch.txt');\n",
      "  const tmpExistsAfter = fs.existsSync('/tmp/scratch.txt');\n",
      "  return new Response(registry + ':' + JSON.stringify({\n",
      "    helperTag,\n",
      "    startupNote: loadedAtStartup,\n",
      "    note: fs.readFileSync('/bundle/docs/notes.txt', 'utf8'),\n",
      "    blobCopyText,\n",
      "    helper: fs.readFileSync('/bundle/sub/helper.js', 'utf8'),\n",
      "    indexHasMarker: fs.readFileSync('/bundle/index.js', 'utf8').includes('loadedAtStartup'),\n",
      "    blob: Array.from(fs.readFileSync('/bundle/bin/blob.bin')),\n",
      "    blobFd: readHandle(),\n",
      "    writeNew, overwrite, unlinkErr, mkdirErr,\n",
      "    stillExists: fs.existsSync('/bundle/docs/notes.txt'),\n",
      "    tmpExistedBefore, tmpRead, tmpExistsAfter,\n",
      "  }));\n",
      "} };");
  PackageModule modules[] = {
    packageModule("index.js", "esm", index),
    packageModule("sub/helper.js", "esm", helperSource),
    packageModule("docs/notes.txt", "text", noteText),
    PackageModule{"bin/blob.bin"_kj, "data"_kj, blobBytes},
  };
  const kj::StringPtr flags[] = {"nodejs_compat"_kj};
  for (auto& selection: REGISTRY_SELECTIONS) {
    KJ_CONTEXT(selection.date, selection.flag);
    PackageServer worker(modules, compatibilityFields(selection, flags));
    auto report = worker.trial();
    KJ_REQUIRE(report.startsWith(R"({"ok":true,)"), report);
    auto body = worker.get();
    auto prefix = kj::str(registryName(selection), ":");
    KJ_REQUIRE(body.startsWith(prefix), body);
    JsonDoc parsed(kj::str(body.slice(prefix.size())));
    auto root = parsed.get();
    KJ_EXPECT(text(root, "helperTag") == "bundle-helper");
    KJ_EXPECT(text(root, "startupNote") == noteText);
    KJ_EXPECT(text(root, "note") == noteText);
    KJ_EXPECT(text(root, "blobCopyText") == noteText);
    KJ_EXPECT(text(root, "helper") == helperSource);
    KJ_EXPECT(flag(root, "indexHasMarker"));
    auto expectBytes = [&](kj::StringPtr key) {
      auto arr = field(root, key).getArray();
      KJ_REQUIRE(arr.size() == sizeof(blobBytes), arr.size());
      for (size_t i = 0; i < sizeof(blobBytes); ++i) {
        KJ_EXPECT(static_cast<uint8_t>(arr[i].getNumber()) == blobBytes[i], i);
      }
    };
    expectBytes("blob");
    expectBytes("blobFd");
    KJ_EXPECT(text(root, "writeNew") != "ok", text(root, "writeNew"));
    KJ_EXPECT(text(root, "overwrite") != "ok", text(root, "overwrite"));
    KJ_EXPECT(text(root, "unlinkErr") != "ok", text(root, "unlinkErr"));
    KJ_EXPECT(text(root, "mkdirErr") != "ok", text(root, "mkdirErr"));
    KJ_EXPECT(flag(root, "stillExists"));
    KJ_EXPECT(!flag(root, "tmpExistedBefore"));
    KJ_EXPECT(text(root, "tmpRead") == "tmp-ok");
    KJ_EXPECT(!flag(root, "tmpExistsAfter"));
  }
}

// Each isolate copy of a Worker builds its own /bundle backed by its own slot configArena, so
// evicting one copy leaves another copy's /bundle files readable.
KJ_TEST("two isolate copies of a Worker each read /bundle independently") {
  const kj::byte blobBytes[] = {0x10, 0x20, 0x30, 0x40};
  auto index = kj::str(REGISTRY_PROBE,
      "import fs from 'node:fs';\n",
      "let calls = 0;\n",
      "export default { fetch() {\n",
      "  const note = fs.readFileSync('/bundle/notes.txt', 'utf8');\n",
      "  const bin = Array.from(fs.readFileSync('/bundle/raw.bin')).join(',');\n",
      "  return new Response(registry + ':' + ++calls + ':' + note + ':' + bin);\n",
      "} };");
  PackageModule modules[] = {
    packageModule("index.js", "esm", index),
    packageModule("notes.txt", "text", "copy-note"),
    PackageModule{"raw.bin"_kj, "data"_kj, blobBytes},
  };
  const kj::StringPtr flags[] = {"nodejs_compat"_kj};
  for (auto& selection: REGISTRY_SELECTIONS) {
    KJ_CONTEXT(selection.date, selection.flag);
    PackageServer worker(modules, compatibilityFields(selection, flags));
    JsonDoc descriptor(worker.descriptor());
    const auto route = ordinaryRouteKey(descriptor.get());
    struct Copy {
      std::string key;
      std::shared_ptr<Slot> resident;
      std::atomic<bool> loaded{false};
    } copies[2];
    copies[0].key = route + "/1";
    copies[1].key = route + "/2";
    auto use = [&](Copy& copy) {
      worker.state.ordinaryCopy = copy.key;
      worker.state.ordinaryResident = &copy.resident;
      worker.state.ordinaryLoaded = &copy.loaded;
    };
    auto name = registryName(selection);
    use(copies[0]);
    KJ_EXPECT(worker.get() == kj::str(name, ":1:copy-note:16,32,48,64"));
    use(copies[1]);
    KJ_EXPECT(worker.get() == kj::str(name, ":1:copy-note:16,32,48,64"));
    KJ_EXPECT(worker.server.compilations.load() == 2);
    KJ_REQUIRE(copies[0].resident != nullptr && copies[1].resident != nullptr);
    KJ_EXPECT(copies[0].resident != copies[1].resident);
    // Drop the first copy and verify the second copy's /bundle remains intact.
    copies[0].resident.reset();
    {
      std::lock_guard lock(worker.server.registryMutex);
      worker.server.registry.erase(copies[0].key);
    }
    worker.server.reapRetired();
    use(copies[1]);
    KJ_EXPECT(worker.get() == kj::str(name, ":2:copy-note:16,32,48,64"));
    worker.state.ordinaryResident = nullptr;
    worker.state.ordinaryLoaded = nullptr;
  }
}

// Reading a /bundle file through node:fs allocates its Buffer/Uint8Array through MemoryBudget,
// so retaining repeated reads hits the Worker's memory limit.
KJ_TEST("reading a /bundle module through node:fs is counted toward the Worker's memory limit") {
  auto payload = kj::heapArray<kj::byte>(1u << 20);
  memset(payload.begin(), 0x5a, payload.size());
  auto index = kj::str(
      "import fs from 'node:fs';\n",
      "export default { fetch(request) {\n",
      "  const url = new URL(request.url);\n",
      "  if (url.pathname === '/single') {\n",
      "    const buf = fs.readFileSync('/bundle/big.bin');\n",
      "    return new Response(String(buf.byteLength) + ':' + buf[0] + ':' + buf[buf.byteLength - 1]);\n",
      "  }\n",
      "  const held = [];\n",
      "  for (let i = 0; i < 64; i++) held.push(fs.readFileSync('/bundle/big.bin'));\n",
      "  return new Response('held:' + held.length);\n",
      "} };");
  PackageModule modules[] = {
    packageModule("index.js", "esm", index),
    PackageModule{"big.bin"_kj, "data"_kj, payload.asPtr()},
  };
  const kj::StringPtr flags[] = {"nodejs_compat"_kj};
  for (auto& selection: REGISTRY_SELECTIONS) {
    KJ_CONTEXT(selection.date, selection.flag);
    PackageServer worker(modules, kj::str(compatibilityFields(selection, flags), R"("memoryLimitMiB":32,)"));
    KJ_REQUIRE(worker.trial().startsWith(R"({"ok":true,)"));
    KJ_EXPECT(worker.get("http://test/single"_kj) == "1048576:90:90");
    auto outcome = worker.call("http://test/exceed"_kj);
    KJ_EXPECT(outcome.endedBy("MEMORY_LIMIT_EXCEEDED"), outcome.status, outcome.body, outcome.error);
  }
}

// A package containing modules whose paths collide (a file "a" and a child "a/b") still loads
// and serves its other /bundle files. The first module in bundle order wins the shared path.
KJ_TEST("modules sharing a path prefix load and keep other /bundle files working") {
  auto index = kj::str(REGISTRY_PROBE,
      "import fs from 'node:fs';\n",
      "export default { fetch() {\n",
      "  const aStat = fs.statSync('/bundle/a');\n",
      "  return new Response(registry + ':' + JSON.stringify({\n",
      "    other: fs.readFileSync('/bundle/other.txt', 'utf8'),\n",
      "    aIsFile: aStat.isFile(),\n",
      "    aIsDir: aStat.isDirectory(),\n",
      "    aText: aStat.isFile() ? fs.readFileSync('/bundle/a', 'utf8') : null,\n",
      "    abExists: fs.existsSync('/bundle/a/b'),\n",
      "    abText: fs.existsSync('/bundle/a/b') ? fs.readFileSync('/bundle/a/b', 'utf8') : null,\n",
      "  }));\n",
      "} };");
  PackageModule fileFirst[] = {
    packageModule("index.js", "esm", index),
    packageModule("a", "text", "file-a"),
    packageModule("a/b", "text", "child-ab"),
    packageModule("other.txt", "text", "other-ok"),
  };
  PackageModule dirFirst[] = {
    packageModule("index.js", "esm", index),
    packageModule("a/b", "text", "child-ab"),
    packageModule("a", "text", "file-a"),
    packageModule("other.txt", "text", "other-ok"),
  };
  const kj::StringPtr flags[] = {"nodejs_compat"_kj};
  for (auto& selection: REGISTRY_SELECTIONS) {
    KJ_CONTEXT(selection.date, selection.flag);
    {
      PackageServer worker(fileFirst, compatibilityFields(selection, flags));
      KJ_REQUIRE(worker.trial().startsWith(R"({"ok":true,)"));
      KJ_EXPECT(worker.get() == kj::str(registryName(selection),
          R"(:{"other":"other-ok","aIsFile":true,"aIsDir":false,"aText":"file-a","abExists":false,"abText":null})"));
    }
    {
      PackageServer worker(dirFirst, compatibilityFields(selection, flags));
      KJ_REQUIRE(worker.trial().startsWith(R"({"ok":true,)"));
      KJ_EXPECT(worker.get() == kj::str(registryName(selection),
          R"(:{"other":"other-ok","aIsFile":false,"aIsDir":true,"aText":null,"abExists":true,"abText":"child-ab"})"));
    }
  }
}

// A package containing "a" alongside "a?x" (whose URL shares the path "/a"): the new module
// registry strips query strings at package validation and rejects the pair as a duplicate module
// (unchanged); the legacy registry loads both, and /bundle/a shows the plain-path module "a"
// regardless of manifest order while other /bundle files keep working.
KJ_TEST("modules differing only by query string load and show the plain path under /bundle") {
  auto index = kj::str(REGISTRY_PROBE,
      "import fs from 'node:fs';\n",
      "export default { fetch() {\n",
      "  return new Response(registry + ':' + JSON.stringify({\n",
      "    other: fs.readFileSync('/bundle/other.txt', 'utf8'),\n",
      "    aText: fs.readFileSync('/bundle/a', 'utf8'),\n",
      "  }));\n",
      "} };");
  PackageModule plainFirst[] = {
    packageModule("index.js", "esm", index),
    packageModule("a", "text", "plain-a"),
    packageModule("a?x", "text", "query-a"),
    packageModule("other.txt", "text", "other-ok"),
  };
  PackageModule queryFirst[] = {
    packageModule("index.js", "esm", index),
    packageModule("a?x", "text", "query-a"),
    packageModule("a", "text", "plain-a"),
    packageModule("other.txt", "text", "other-ok"),
  };
  const kj::StringPtr flags[] = {"nodejs_compat"_kj};
  for (auto& selection: REGISTRY_SELECTIONS) {
    KJ_CONTEXT(selection.date, selection.flag);
    for (auto modules: {kj::ArrayPtr<const PackageModule>(plainFirst),
             kj::ArrayPtr<const PackageModule>(queryFirst)}) {
      PackageServer worker(modules, compatibilityFields(selection, flags));
      auto report = worker.trial();
      if (selection.newRegistry) {
        KJ_EXPECT(report == R"({"ok":false,"stage":"code","codeStage":"package","name":"Error",)"
                            R"("message":"Module \"file:///bundle/a\" already added to bundle"})",
            report);
      } else {
        KJ_REQUIRE(report.startsWith(R"({"ok":true,)"), report);
        KJ_EXPECT(worker.get() == R"(legacy:{"other":"other-ok","aText":"plain-a"})");
      }
    }
  }
}

// What a Worker sees differently on the two registries besides import.meta: a query string makes
// a separate instance of a module on the new registry, and a module that is not there fails with
// different text.
KJ_TEST("the registries differ in query specifiers and in the text of a missing module") {
  auto index = kj::str(REGISTRY_PROBE, "export default { async fetch() {\n",
      "  const plain = await import('./late.js');\n",
      "  let query;\n",
      "  try { query = (await import('./late.js?copy')) === plain ? 'same' : 'separate'; }\n",
      "  catch (e) { query = e.message; }\n",
      "  let missing;\n",
      "  try { await import('./missing.js'); missing = 'found'; } catch (e) { missing = e.message; }\n",
      "  return new Response(registry + '|' + query + '|' + missing);\n", "} };");
  PackageModule modules[] = {packageModule("index.js", "esm", index),
    packageModule("late.js", "esm", "export const value = 'late';")};
  for (auto& selection: REGISTRY_SELECTIONS) {
    KJ_CONTEXT(selection.date, selection.flag);
    PackageServer worker(modules, compatibilityFields(selection));
    auto body = worker.get();
    if (selection.newRegistry) {
      KJ_EXPECT(body == "new|separate|Module not found: file:///bundle/missing.js", body);
    } else {
      KJ_EXPECT(body == "legacy|No such module \"late.js?copy\".|No such module \"missing.js\".", body);
    }
  }
}

// A package that the new registry cannot be built from is the Worker's own load failure, at the
// package stage, not retried. The legacy registry reports the same package at evaluation.
KJ_TEST("two modules with one name fail the load at the package stage on the new registry") {
  PackageModule modules[] = {
    packageModule("index.js", "esm", "export default { fetch() { return new Response('unused'); } };"),
    packageModule("dup.js", "esm", "export default 1;"),
    packageModule("dup.js", "esm", "export default 2;")};
  for (auto& selection: REGISTRY_SELECTIONS) {
    KJ_CONTEXT(selection.date, selection.flag);
    PackageServer worker(modules, compatibilityFields(selection));
    for (uint attempt = 0; attempt < 2; ++attempt) {
      auto report = worker.trial();
      if (selection.newRegistry) {
        KJ_EXPECT(report == R"({"ok":false,"stage":"code","codeStage":"package","name":"Error",)"
                            R"("message":"Module \"file:///bundle/dup.js\" already added to bundle"})",
            report);
      } else {
        KJ_EXPECT(report == R"({"ok":false,"stage":"evaluation","codeStage":"","name":"Error",)"
                            R"("message":"Uncaught Error: Module \"dup.js\" already added to bundle"})",
            report);
      }
    }
    KJ_EXPECT(worker.sourceService.fetches == 1);
    KJ_EXPECT(worker.server.isolateCreationAttempts.load() == 1);
  }
}

// Each isolate copy of a Worker loads separately: it builds its own registry and has its own
// module state.
KJ_TEST("two isolate copies of a Worker each build a registry and keep their own module state") {
  auto index = kj::str(REGISTRY_PROBE,
      "let calls = 0;\n",
      "export default { fetch() { return new Response(registry + ':' + ++calls); } };");
  PackageModule modules[] = {packageModule("index.js", "esm", index)};
  for (auto& selection: REGISTRY_SELECTIONS) {
    KJ_CONTEXT(selection.date, selection.flag);
    PackageServer worker(modules, compatibilityFields(selection));
    JsonDoc descriptor(worker.descriptor());
    const auto route = ordinaryRouteKey(descriptor.get());
    struct Copy {
      std::string key;
      std::shared_ptr<Slot> resident;
      std::atomic<bool> loaded{false};
    } copies[2];
    copies[0].key = route + "/1";
    copies[1].key = route + "/2";
    auto use = [&](Copy& copy) {
      worker.state.ordinaryCopy = copy.key;
      worker.state.ordinaryResident = &copy.resident;
      worker.state.ordinaryLoaded = &copy.loaded;
    };
    auto name = registryName(selection);
    use(copies[0]);
    KJ_EXPECT(worker.get() == kj::str(name, ":1"));
    KJ_EXPECT(worker.get() == kj::str(name, ":2"));
    use(copies[1]);
    KJ_EXPECT(worker.get() == kj::str(name, ":1"));
    use(copies[0]);
    KJ_EXPECT(worker.get() == kj::str(name, ":3"));
    KJ_EXPECT(worker.server.compilations.load() == 2);
    KJ_REQUIRE(copies[0].resident != nullptr && copies[1].resident != nullptr);
    KJ_EXPECT(copies[0].resident != copies[1].resident);
    worker.state.ordinaryResident = nullptr;
    worker.state.ordinaryLoaded = nullptr;
  }
}

// A Worker binds a D1 database through a wrapped binding whose module is a built-in one.
KJ_TEST("a wrapped D1 binding loads on both registries") {
  auto index = kj::str(REGISTRY_PROBE, "export default { fetch(request, env) {\n",
      "  return new Response(registry + ':' + typeof env.DB.prepare + ':' + typeof env.DB.batch);\n",
      "} };");
  PackageModule modules[] = {packageModule("index.js", "esm", index)};
  for (auto& selection: REGISTRY_SELECTIONS) {
    KJ_CONTEXT(selection.date, selection.flag);
    PackageServer worker(modules, compatibilityFields(selection),
        R"({"kind":"tenant","namespaces":[],"durableObjects":[{"metadata":{"binding":"DB","database":"main"}}]})"_kj);
    KJ_EXPECT(worker.get() == kj::str(registryName(selection), ":function:function"));
  }
}

// About 1e9 additions: far more CPU than the limits below allow, and still a loop that ends, so
// a top level that no limit stops finishes and the tests below see it finish.
constexpr auto SPIN_TOP_LEVEL =
    "let sum = 0;\n"
    "for (let i = 0; i < 10000; i++) for (let j = 0; j < 100000; j++) sum = (sum + j) | 0;\n"
    "export const spun = sum;\n"_kj;

// On the new registry a dynamic import() runs the imported module's top level inside the calling
// request, with no CPU scope of its own, so the request's CPU limit ends it and the request cannot
// catch that. On the legacy registry the import has a CPU scope of its own, whose end the request
// sees as a rejected import.
KJ_TEST("on the new registry the request's CPU limit ends a dynamically imported top level") {
  auto index = kj::str(REGISTRY_PROBE, "export default { async fetch() {\n",
      "  try { await import('./spin.js'); return new Response(registry + ':imported'); }\n",
      "  catch (e) { return new Response(registry + ':caught'); }\n", "} };");
  PackageModule modules[] = {
    packageModule("index.js", "esm", index), packageModule("spin.js", "esm", SPIN_TOP_LEVEL)};
  for (auto& selection: REGISTRY_SELECTIONS) {
    if (!selection.newRegistry) continue;
    KJ_CONTEXT(selection.date, selection.flag);
    PackageServer worker(modules, kj::str(compatibilityFields(selection), R"("cpuLimitMs":100,)"));
    KJ_EXPECT(worker.trial().startsWith(R"({"ok":true,)"));
    auto outcome = worker.call("http://test/"_kj);
    KJ_EXPECT(outcome.endedBy("CPU_LIMIT_EXCEEDED"), outcome.status, outcome.body, outcome.error);
    KJ_EXPECT(!outcome.body.contains("caught") && !outcome.body.contains("imported"), outcome.body);
  }
}

// A statically imported module's top level runs at startup on both registries, under the startup
// CPU limit: the load fails.
KJ_TEST("the startup CPU limit ends a statically imported top level on both registries") {
  auto index = kj::str("import { spun } from './spin.js';\n",
      "export default { fetch() { return new Response('loaded:' + spun); } };");
  PackageModule modules[] = {
    packageModule("index.js", "esm", index), packageModule("spin.js", "esm", SPIN_TOP_LEVEL)};
  for (auto& selection: REGISTRY_SELECTIONS) {
    KJ_CONTEXT(selection.date, selection.flag);
    PackageServer worker(modules, kj::str(compatibilityFields(selection), R"("cpuLimitMs":100,)"));
    auto report = worker.trial();
    KJ_EXPECT(report == R"({"ok":false,"stage":"evaluation","codeStage":"","name":"Error",)"
                        R"("message":"Error: CPU_LIMIT_EXCEEDED"})", report);
  }
}

KJ_TEST("a late startup memory failure cannot publish an ordinary Worker") {
  Reporter reporter;
  reporter.requireValid();
  KJ_EXPECT_THROW_MESSAGE("Error: MEMORY_LIMIT_EXCEEDED", reporter.requireValid(LimitCause::MEMORY));
  Reporter earlier;
  earlier.addError(kj::str("first evaluation error"));
  KJ_EXPECT_THROW_MESSAGE("first evaluation error", earlier.requireValid(LimitCause::MEMORY));
}

// A package whose module source cannot fit in the Worker's whole memory limit fails its trial load
// with a named load error.
KJ_TEST("a module source larger than the Worker's memory limit fails the trial load by name") {
  auto source = kj::heapString(40u << 20);
  memset(source.begin(), ' ', source.size());
  memcpy(source.begin(), "//", 2);
  auto end = "\nexport default {};"_kj;
  memcpy(source.end() - end.size(), end.begin(), end.size());
  PackageModule modules[] = {packageModule("index.js", "esm", source)};
  for (auto& selection: REGISTRY_SELECTIONS) {
    KJ_CONTEXT(selection.date, selection.flag);
    PackageServer worker(modules, kj::str(compatibilityFields(selection), R"("memoryLimitMiB":32,)"));
    auto report = worker.trial();
    KJ_EXPECT(report == R"({"ok":false,"stage":"evaluation","codeStage":"","name":"Error",)"
                        R"("message":"Error: MEMORY_LIMIT_EXCEEDED"})", report);
  }
}

// The server gives no isolate a code-cache store, and builds the new registry without bundle
// code-cache keys: on either registry, a Worker's modules are compiled from source in each isolate.
KJ_TEST("neither registry has a code cache for a Worker's modules") {
  for (auto& selection: REGISTRY_SELECTIONS) {
    KJ_CONTEXT(selection.date, selection.flag);
    ThreadedServer server{1, "", "", -1, {}, {}, &initializeV8()};
    Slot slot;
    Reporter reporter;
    JsonDoc descriptor(kj::str("{", compatibilityFields(selection), R"("memoryLimitMiB":128})"));
    auto flags = compileTenantFlags(slot, descriptor.get(), reporter);
    capnp::MallocMessageBuilder message;
    auto config = message.initRoot<server::config::Worker>();
    auto module = config.initModules(1)[0];
    module.setName("index.js");
    module.setEsModule("export default {};");
    auto source = server::WorkerdApi::extractSource("test", config, flags.asReader(), reporter);
    reporter.requireValid();
    static const api::pyodide::PythonConfig python{
      .createSnapshot = false, .createBaselineSnapshot = false};
    auto base = KJ_ASSERT_NONNULL(jsg::Url::tryParse("file:///bundle/"_kj));
    auto registry =
        ThreadedServer::buildModuleRegistry(slot, source, flags.asReader(), python, base);
    KJ_IF_SOME(built, registry) {
      KJ_EXPECT(selection.newRegistry);
      KJ_EXPECT(built->getBundleCodeCacheKeys().size() == 0);
    } else {
      KJ_EXPECT(!selection.newRegistry);
    }

    Slot loaded;
    KJ_REQUIRE(loadModule(server, loaded, "export default {};"_kj, selection) == kj::none);
    auto& worker = *KJ_ASSERT_NONNULL(loaded.worker);
    worker.runInLockScope(Worker::Lock::TakeSynchronously(kj::none), [&](Worker::Lock& lock) {
      KJ_EXPECT(jsg::IsolateBase::from(lock.getIsolate()).tryGetCodeCache() == kj::none);
    });
  }
}

// On the new registry a module's source is copied into the isolate through the Worker's string
// allocator when the module is compiled, so it is in the Worker's count, and in its process
// reservation, once the Worker has loaded. The legacy registry compiles it from a string on the
// isolate's heap.
KJ_TEST("on the new registry a loaded module's source is charged to the Worker") {
  auto source = kj::heapString(1u << 20);
  memset(source.begin(), ' ', source.size());
  memcpy(source.begin(), "//", 2);
  auto end = "\nexport default {};"_kj;
  memcpy(source.end() - end.size(), end.begin(), end.size());
  for (auto& selection: REGISTRY_SELECTIONS) {
    KJ_CONTEXT(selection.date, selection.flag);
    ThreadedServer server{1, "", "", -1, {}, {}, &initializeV8()};
    Slot slot;
    KJ_REQUIRE(loadModule(server, slot, source, selection) == kj::none);
    const auto external = slot.limits->memory->external.load();
    if (selection.newRegistry) {
      KJ_EXPECT(external >= source.size(), external);
      KJ_EXPECT(slot.reservation->ownedExternal >= source.size(), slot.reservation->ownedExternal);
    } else {
      KJ_EXPECT(external < source.size(), external);
    }
  }
}

KJ_TEST("a delivered GET captures only a finished value and preserves the original request at cutoff") {
  enum class Mode { COMPLETE, PAUSE, STREAM, FAILED, OVERLOADED };
  struct Handler final: WorkerInterface {
    Handler(Mode mode, uint& calls, kj::Promise<void> resume)
        : mode(mode), calls(calls), resume(kj::mv(resume)) {}
    kj::Promise<void> request(kj::HttpMethod method, kj::StringPtr url, const kj::HttpHeaders& headers,
        kj::AsyncInputStream&, Response& response) override {
      ++calls;
      KJ_REQUIRE(method == kj::HttpMethod::GET && url == "http://test/original");
      if (mode == Mode::FAILED) KJ_FAIL_REQUIRE("delivered GET fixture failure");
      kj::Maybe<uint64_t> size;
      if (mode != Mode::STREAM) size = uint64_t{4};
      auto output = response.send(202, "Accepted", headers, size);
      co_await output->write("ab"_kj.asBytes());
      if (mode == Mode::PAUSE) co_await resume;
      const kj::ArrayPtr<const kj::byte> pieces[] = {"c"_kj.asBytes(), "d"_kj.asBytes()};
      co_await output->write(kj::arrayPtr(pieces, 2));
    }
    kj::Promise<void> connect(kj::StringPtr, const kj::HttpHeaders&, kj::AsyncIoStream&,
        ConnectResponse&, kj::HttpConnectSettings) override { KJ_UNREACHABLE; }
    kj::Promise<void> prewarm(kj::StringPtr) override { KJ_UNREACHABLE; }
    kj::Promise<ScheduledResult> runScheduled(kj::Date, kj::StringPtr) override { KJ_UNREACHABLE; }
    kj::Promise<AlarmResult> runAlarm(kj::Date, uint32_t) override { KJ_UNREACHABLE; }
    kj::Promise<CustomEvent::Result> customEvent(kj::Own<CustomEvent>) override { KJ_UNREACHABLE; }
    Mode mode;
    uint& calls;
    kj::Promise<void> resume;
  };
  auto io = kj::setupAsyncIo();
  auto& timer = io.provider->getTimer();
  auto& wait = io.waitScope;
  kj::HttpHeaderTable table;
  capnp::MallocMessageBuilder input;
  auto get = input.initRoot<threaded::rpc::ShortHttpRequest>();
  get.setUrl("http://test/original");
  auto header = get.initHeaders(1)[0];
  header.setName("X-Test");
  header.setValue("test");
  for (auto mode: {Mode::COMPLETE, Mode::PAUSE, Mode::STREAM, Mode::FAILED, Mode::OVERLOADED}) {
    KJ_CONTEXT(static_cast<int>(mode));
    uint calls = 0, marked = 0;
    auto resume = kj::newPromiseAndFulfiller<void>();
    auto execution = std::make_shared<ExecutionStart>();
    if (mode == Mode::OVERLOADED) {
      execution->bulk = std::make_shared<coworkerd::native::BulkTransport>(
          kj::none, [](size_t, bool) -> kj::Own<void> {
        kj::throwFatalException(KJ_EXCEPTION(OVERLOADED, "fixture exhausted native window"));
      });
    }
    auto revocation = kj::refcounted<ExecutionRevocation>(
        std::make_shared<ExecutionAbort>(), std::make_shared<ExecutionAbort>());
    DeliveredGet delivered(kj::heap<Handler>(mode, calls, kj::mv(resume.promise)),
        DurableResponseMark([&](auto) { ++marked; return true; }), execution, table, get.asReader(), true);
    wait.poll();
    auto cutoff = threaded::deadlineAfter(mode == Mode::PAUSE ? 1 * kj::MILLISECONDS : 2 * kj::SECONDS);
    auto captured = delivered.tryInline(timer, cutoff, *revocation).wait(wait);
    KJ_REQUIRE(captured == (mode == Mode::COMPLETE));
    if (captured) {
      capnp::MallocMessageBuilder output;
      auto value = output.initRoot<threaded::rpc::ShortHttpValue>();
      delivered.writeValue(value);
      KJ_EXPECT(value.getStatus() == 202 && value.getStatusText() == "Accepted");
      KJ_REQUIRE(value.getHeaders().size() == 1);
      KJ_EXPECT(value.getHeaders()[0].getValue() == "test");
      KJ_EXPECT(value.getBody().asChars() == "abcd"_kj.asArray());
    } else {
      if (mode == Mode::PAUSE) {
        KJ_EXPECT(marked == 0);
        resume.fulfiller->fulfill();
        wait.poll();
      }
      auto client = kj::newHttpClient(delivered);
      auto claim = client->request(kj::HttpMethod::GET, "http://test/claim", kj::HttpHeaders(table));
      auto response = timer.timeoutAfter(2 * kj::SECONDS, kj::mv(claim.response));
      if (mode == Mode::FAILED) {
        KJ_EXPECT_THROW_MESSAGE("delivered GET fixture failure", response.wait(wait));
      } else {
        auto reply = response.wait(wait);
        KJ_EXPECT(reply.statusCode == 202);
        KJ_EXPECT(timer.timeoutAfter(2 * kj::SECONDS, reply.body->readAllText()).wait(wait) == "abcd");
      }
    }
    wait.poll();
    KJ_EXPECT(execution->began && calls == 1);
    KJ_EXPECT(marked == (mode == Mode::FAILED ? 0u : 1u));
  }
}

// A durable process loads a Worker's Durable Object class through the same compiler: the class
// loads and keeps its state on both registries.
KJ_TEST("a Durable Object class loads in a durable home on both registries") {
  auto index = kj::str(REGISTRY_PROBE, "import { DurableObject } from 'cloudflare:workers';\n",
      "import { label } from './label.js';\n",
      "export class Store extends DurableObject {\n",
      "  deliveries = 0;\n",
      "  read() { return { count: ++this.deliveries }; }\n",
      "  scalar() { return this.deliveries; }\n",
      "  fetch(request) {\n",
      "    return new Response([registry, label, this.env.LABEL, request.cf.invocationId,\n",
      "        ++this.deliveries].join(':'));\n",
      "  }\n",
      "}\n",
      "export default { fetch() { return new Response('unused'); } };\n");
  PackageModule modules[] = {packageModule("index.js", "esm", index),
    packageModule("label.js", "esm", "export const label = 'store';")};
  auto package = makePackage(modules);
  for (auto& selection: REGISTRY_SELECTIONS) {
    KJ_CONTEXT(selection.date, selection.flag);
    // DispatchExports can settle on ThreadState's event loop during teardown. Keep the
    // server alive until that loop and all of its queued callbacks have been destroyed.
    kj::AutoCloseFd manager(eventfd(0, EFD_CLOEXEC | EFD_NONBLOCK));
    std::unique_ptr<ThreadedServer> serverStorage;
    ThreadState state;
    state.durableHome = 1;
    auto& wait = state.io.waitScope;
    auto& timer = state.io.provider->getTimer();
    PackageServer::SourceService sourceService(*state.headers,
        kj::str(R"({"workerId":"test/registry-durable","versionId":"v1","contentHash":")",
            package.contentHash, R"(","source":)", jsonText(package.text), "}"));
    auto listener =
        state.io.provider->getNetwork().parseAddress("127.0.0.1", 0).wait(wait)->listen();
    kj::HttpServer sourceServer(timer, *state.headers, sourceService);
    auto listening = sourceServer.listenHttp(*listener).eagerlyEvaluate(nullptr);
    auto sourceAddress = kj::str("127.0.0.1:", listener->getPort());
    serverStorage.reset(new ThreadedServer{1, sourceAddress.cStr(), "d0:1", manager.get(),
      kj::newInMemoryDirectory(kj::nullClock()), {}, &initializeV8()});
    auto& server = *serverStorage;
    server.ready = true;
    server.managerWake = manager.get();
    auto home = std::make_unique<ThreadedServer::Thread>();
    kj::AutoCloseFd homeWake(home->wake);
    home->homeId = 1;
    home->home.emplace();
    server.durableHomes.emplace(1, std::move(home));

    const auto namespaceId = digest("registry-namespace"_kj.asBytes());
    const auto objectId = digest("registry-object"_kj.asBytes());
    const ExecutionEndpoint endpoint{0, "fixture-epoch", 1, 1, 1, 1};
    threaded::rpc::NativeExecutionSession::Client session = kj::heap<RegisteredExecutionBootstrap>(
        server, state, nullptr, endpoint, std::make_shared<ExecutionAbort>());
    auto loadFields = kj::str(R"("mainModule":"index.js",)", compatibilityFields(selection),
        R"("variables":[{"name":"LABEL","type":"text","value":"loaded"}],)");
    uint64_t tree = 0;
    auto fill = [&](auto& request, uint64_t sequence, uint64_t instance, kj::StringPtr version) {
      auto invocation = kj::str("registry-", sequence);
      auto attempt = request.initAttempt();
      endpoint.write(attempt.initEndpoint());
      attempt.setInvocationId(invocation);
      attempt.setSequence(sequence);
      request.setResidentInstance(instance);
      request.setCfBlobJson(kj::str(R"({"invocationId":")", invocation,
          R"(","workerId":"test/registry-durable","versionId":)", jsonText(version), R"(,"format":"v2",)",
          instance == 0 ? loadFields.asPtr() : ""_kj,
          R"("memoryLimitMiB":128,"lease":{},"definitionHash":")",
          package.contentHash, R"(","processId":"d0","processGeneration":1,"contentHash":")",
          package.contentHash, R"(","rootPlan":{"kind":"tenant","versionFingerprint":"definition"},
          "rootSelection":{"dispatchChecked":true,"namespaceId":")", namespaceId.c_str(),
          R"(","objectId":")", objectId.c_str(), R"(","dataEpoch":"1"},
          "durableTestRoute":{"namespaceId":")", namespaceId.c_str(), R"(","objectId":")", objectId.c_str(),
          R"(","storageId":")", objectId.c_str(), R"(","uniqueKey":"coworkerd-do-root-v1-)",
          namespaceId.c_str(), R"(","generation":"1","dataEpoch":"1","shardEpoch":"1","openId":"1",
          "definition":"definition","className":"Store","invocationId":")", invocation,
          R"(","expiresMonotonicNs":")", nowNs() + 5'000'000'000, "\"}}"));
    };
    auto open = [&](uint64_t sequence, uint64_t instance, kj::StringPtr version) {
      auto request = session.openRequest();
      fill(request, sequence, instance, version);
      return timer.timeoutAfter(2 * kj::SECONDS, request.send().dropPipeline()).wait(wait);
    };
    auto deliver = [&](uint64_t sequence, uint64_t instance, uint64_t deliveries) {
      uint64_t confirmed;
      {
        auto reply = open(sequence, instance, "v1");
        const auto result = reply.getResult();
        KJ_REQUIRE(result.isPrepared());
        confirmed = result.getPrepared().getResidentInstance();
        tree = result.getPrepared().getObjectTree();
        KJ_REQUIRE(tree != 0);
        KJ_REQUIRE(confirmed != 0 && state.durableSlot != nullptr && confirmed == state.durableSlot->instance);
        auto dispatcher = result.getPrepared().getDispatcher();
        auto service = dispatcher.getHttpServiceRequest().send().wait(wait).getHttp();
        auto http = state.http.capnpToKj(kj::mv(service));
        auto client = kj::newHttpClient(*http);
        auto call = client->request(
            kj::HttpMethod::GET, "http://test/object", kj::HttpHeaders(*state.headers));
        auto response = timer.timeoutAfter(2 * kj::SECONDS, kj::mv(call.response)).wait(wait);
        KJ_EXPECT(response.statusCode == 200);
        KJ_EXPECT(timer.timeoutAfter(2 * kj::SECONDS, response.body->readAllText()).wait(wait) ==
            kj::str(registryName(selection), ":store:loaded:registry-", sequence, ":", deliveries));
      }
      wait.poll();
      return confirmed;
    };

    auto fenced = [&](uint64_t sequence, uint64_t instance, kj::StringPtr version) {
      auto reply = open(sequence, instance, version);
      auto result = reply.getResult();
      KJ_REQUIRE(result.isRefused());
      KJ_EXPECT(result.getRefused().getReason() == threaded::rpc::NativeExecutionRefusal::FENCED);
      KJ_EXPECT(result.getAttempt().getInvocationId() == kj::str("registry-", sequence));
    };
    const auto instance = deliver(1, 0, 1);
    KJ_EXPECT(deliver(2, instance, 2) == instance);
    fenced(3, instance + 1, "v1");
    fenced(4, instance, "v2");
    wait.poll();
    const auto idle = server.durableAdmission->state();
    KJ_EXPECT(idle.active == 0 && idle.waiting == 0);
    // A legacy sender can still supply the complete environment. Neither rejected open ran
    // the handler, replaced its actor, or changed which environment the copy sees.
    KJ_EXPECT(deliver(5, 0, 3) == instance);
    auto send = [&](auto& channel, uint64_t sequence, uint64_t address, bool inlineGet = false) {
      auto request = channel.deliverRequest();
      fill(request, sequence, instance, "v1");
      request.setObjectTree(address);
      request.setBudgetTicket(sequence);
      request.setInlineGet(inlineGet);
      request.initAction().initGet().setUrl("http://test/object");
      return timer.timeoutAfter(2 * kj::SECONDS, request.send().dropPipeline()).wait(wait);
    };
    auto checkSettled = [&](auto result, uint64_t sequence) {
      KJ_EXPECT(result.getPrepared().getSettled());
      KJ_EXPECT(std::count(server.budgetReleases.begin(), server.budgetReleases.end(), sequence) == 1);
      auto cancel = session.cancelRequest();
      cancel.setAttempt(result.getAttempt());
      auto reply = timer.timeoutAfter(2 * kj::SECONDS, cancel.send().dropPipeline()).wait(wait);
      KJ_EXPECT(reply.getDisposition() == threaded::rpc::NativeExecutionCancelDisposition::UNKNOWN);
    };
    // Knowing the ID alone on a different registration cannot address an actor.
    threaded::rpc::NativeExecutionSession::Client other = kj::heap<RegisteredExecutionBootstrap>(
        server, state, nullptr, endpoint, std::make_shared<ExecutionAbort>());
    for (uint64_t seq: {6, 7}) {
      auto reply = seq == 6 ? send(other, seq, tree) : send(session, seq, tree + 1);
      auto result = reply.getResult();
      KJ_REQUIRE(result.isRefused());
      KJ_EXPECT(result.getRefused().getReason() == threaded::rpc::NativeExecutionRefusal::FENCED);
    }
    {
      auto reply = send(session, 8, tree);
      auto result = reply.getResult();
      KJ_REQUIRE(result.isPrepared());
      auto prepared = result.getPrepared();
      KJ_EXPECT(prepared.getBudgetAccepted() && prepared.getObjectTree() == tree &&
          prepared.hasHttp() && !prepared.hasHttpValue() && !prepared.hasDispatcher() && !prepared.getSettled());
      // No consumer has requested the response. The actual operation must
      // already have entered the application. Drop the receipt unclaimed.
      timer.afterDelay(10 * kj::MILLISECONDS).wait(wait);
    }
    wait.poll();
    KJ_EXPECT(deliver(9, instance, 5) == instance);
    KJ_EXPECT(server.budgetReleases.size() == 1 && server.budgetReleases.front() == 8);
    {
      auto reply = send(session, 10, tree, true);
      KJ_REQUIRE(reply.getResult().isPrepared());
      auto prepared = reply.getResult().getPrepared();
      KJ_REQUIRE(prepared.getBudgetAccepted() && prepared.getObjectTree() == tree &&
          prepared.hasHttp() != prepared.hasHttpValue() && !prepared.hasDispatcher());
      auto expected = kj::str(registryName(selection), ":store:loaded:registry-10:6");
      if (prepared.hasHttpValue()) {
        auto value = prepared.getHttpValue();
        KJ_EXPECT(value.getStatus() == 200 && value.getBody().asChars() == expected.asArray());
        checkSettled(reply.getResult(), 10);
      } else {
        KJ_EXPECT(!prepared.getSettled());
        // The real worker can exceed the cutoff on a slow test host.
        auto http = state.http.capnpToKj(prepared.getHttp());
        auto client = kj::newHttpClient(*http);
        auto call = client->request(kj::HttpMethod::GET, "http://test/object", kj::HttpHeaders(*state.headers));
        auto response = timer.timeoutAfter(2 * kj::SECONDS, kj::mv(call.response)).wait(wait);
        KJ_EXPECT(response.statusCode == 200);
        KJ_EXPECT(timer.timeoutAfter(2 * kj::SECONDS, response.body->readAllText()).wait(wait) == expected);
      }
    }
    wait.poll();
    KJ_EXPECT(deliver(11, instance, 7) == instance);
    KJ_EXPECT(server.budgetReleases.size() == 2 && server.budgetReleases.back() == 10);
    struct Pusher final: rpc::JsValue::ExternalPusher::Server {};
    auto primitive = [](rpc::JsRpcTarget::CallResults::Reader answer) {
      return capnp::AnyStruct::Reader(kj::mv(answer)).as<api::JsRpcPipelineInfo>().getPrimitivePipeline();
    };
    auto follow = [&](rpc::JsRpcTarget::CallResults::Reader answer) {
      KJ_EXPECT(!primitive(answer));
      KJ_REQUIRE(answer.hasCallPipeline() && !answer.getHasDisposer() &&
          answer.getResult().getExternals().size() == 0);
      auto next = answer.getCallPipeline().callRequest();
      next.setMethodName("count");
      next.getOperation().setGetProperty();
      next.getResultsStreamHandler().setExternalPusher(kj::heap<Pusher>());
      auto value = timer.timeoutAfter(2 * kj::SECONDS, next.send().dropPipeline()).wait(wait);
      KJ_EXPECT(value.getResult().getV8Serialized().size() != 0);
      KJ_EXPECT(primitive(value));
    };
    for (bool inlineMethod: {false, true}) {
      const uint64_t sequence = inlineMethod ? 13 : 12;
      auto request = session.deliverRequest();
      fill(request, sequence, instance, "v1");
      request.setObjectTree(tree);
      request.setBudgetTicket(sequence);
      request.setInlineMethod(inlineMethod);
      request.initAction().initMethod().setMethodName("read");
      auto reply = timer.timeoutAfter(2 * kj::SECONDS, request.send().dropPipeline()).wait(wait);
      KJ_REQUIRE(reply.getResult().isPrepared());
      auto prepared = reply.getResult().getPrepared();
      KJ_REQUIRE(prepared.getBudgetAccepted() && prepared.getObjectTree() == tree &&
          prepared.hasSession() && prepared.hasMethod() != prepared.hasMethodValue() &&
          !prepared.hasHttp() && !prepared.hasHttpValue() && !prepared.hasDispatcher() && !prepared.getSettled());
      if (prepared.hasMethodValue()) {
        KJ_REQUIRE(inlineMethod);
        follow(prepared.getMethodValue());
      } else {
        auto resume = prepared.getMethod().callRequest();
        resume.getResultsStreamHandler().setExternalPusher(kj::heap<Pusher>());
        auto answer = timer.timeoutAfter(2 * kj::SECONDS, resume.send().dropPipeline()).wait(wait);
        follow(answer);
      }
    }
    wait.poll();
    KJ_EXPECT(deliver(14, instance, 10) == instance);
    KJ_EXPECT(server.budgetReleases.size() == 4);
    for (uint64_t sequence: {15, 16}) {
      auto request = session.deliverRequest();
      fill(request, sequence, instance, "v1");
      request.setObjectTree(tree);
      request.setBudgetTicket(sequence);
      request.setInlineMethod(true);
      auto action = request.initAction();
      action.initMethod().setMethodName("scalar");
      if (sequence == 16) action.setPrimitiveOwner(objectId.c_str());
      auto reply = timer.timeoutAfter(2 * kj::SECONDS, request.send().dropPipeline()).wait(wait);
      KJ_REQUIRE(reply.getResult().isPrepared());
      auto prepared = reply.getResult().getPrepared();
      KJ_REQUIRE(prepared.getBudgetAccepted() && prepared.getObjectTree() == tree &&
          prepared.hasMethod() != prepared.hasMethodValue());
      if (prepared.hasMethodValue()) {
        auto value = prepared.getMethodValue();
        KJ_EXPECT(primitive(value) && value.getResult().getV8Serialized().size() > 0);
        KJ_EXPECT(value.hasCallPipeline() == (sequence == 15) && prepared.hasSession() == (sequence == 15));
        if (sequence == 16) {
          KJ_EXPECT(reply.getResult().totalSize().capCount == 0);
          checkSettled(reply.getResult(), sequence);
        } else {
          KJ_EXPECT(!prepared.getSettled());
        }
      } else {
        KJ_EXPECT(!prepared.getSettled());
        // A busy worker may exceed the inline cutoff. Its original method
        // and session must still be usable regardless of the offer.
        KJ_REQUIRE(prepared.hasSession());
        auto resume = prepared.getMethod().callRequest();
        resume.getResultsStreamHandler().setExternalPusher(kj::heap<Pusher>());
        auto answer = timer.timeoutAfter(2 * kj::SECONDS, resume.send().dropPipeline()).wait(wait);
        KJ_EXPECT(primitive(answer) && answer.hasCallPipeline());
      }
    }
    wait.poll();
    KJ_EXPECT(deliver(17, instance, 11) == instance);
    KJ_EXPECT(server.budgetReleases.size() == 6);
    for (uint64_t id: {12, 13, 15, 16}) {
      KJ_EXPECT(std::count(server.budgetReleases.begin(), server.budgetReleases.end(), id) == 1);
    }
    KJ_EXPECT(server.durableAdmission->state().active == 0 && server.durableAdmission->state().waiting == 0);
    KJ_EXPECT(sourceService.fetches == 1);
  }
}

// A Durable Object in a durable home sees its Worker's modules as read-only files under /bundle
// on both registries, while /tmp remains writable.
KJ_TEST("a Durable Object reads its bundle modules under /bundle in a durable home on both registries") {
  const kj::byte blobBytes[] = {0xde, 0xad, 0xbe, 0xef};
  const kj::StringPtr noteText = "durable-bundle-note"_kj;
  auto index = kj::str(REGISTRY_PROBE,
      "import fs from 'node:fs';\n",
      "import { DurableObject } from 'cloudflare:workers';\n",
      "export class Store extends DurableObject {\n",
      "  fetch() {\n",
      "    const catchCode = (fn) => { try { fn(); return 'ok'; } catch (e) { return e.code || e.message; } };\n",
      "    const writeErr = catchCode(() => fs.writeFileSync('/bundle/new.txt', 'x'));\n",
      "    const unlinkErr = catchCode(() => fs.unlinkSync('/bundle/data/note.txt'));\n",
      "    fs.writeFileSync('/tmp/do-scratch.txt', 'ok');\n",
      "    const tmp = fs.readFileSync('/tmp/do-scratch.txt', 'utf8');\n",
      "    fs.unlinkSync('/tmp/do-scratch.txt');\n",
      "    return new Response(registry + ':' + JSON.stringify({\n",
      "      note: fs.readFileSync('/bundle/data/note.txt', 'utf8'),\n",
      "      blob: Array.from(fs.readFileSync('/bundle/data/raw.bin')),\n",
      "      esm: fs.readFileSync('/bundle/index.js', 'utf8').includes('durable-bundle-note') || fs.readFileSync('/bundle/index.js', 'utf8').includes('Store'),\n",
      "      writeErr, unlinkErr, tmp,\n",
      "    }));\n",
      "  }\n",
      "}\n",
      "export default { fetch() { return new Response('unused'); } };\n");
  PackageModule modules[] = {
    packageModule("index.js", "esm", index),
    packageModule("data/note.txt", "text", noteText),
    PackageModule{"data/raw.bin"_kj, "data"_kj, blobBytes},
  };
  auto package = makePackage(modules);
  const kj::StringPtr flags[] = {"nodejs_compat"_kj};
  for (auto& selection: REGISTRY_SELECTIONS) {
    KJ_CONTEXT(selection.date, selection.flag);
    std::unique_ptr<ThreadedServer> serverStorage;
    ThreadState state;
    state.durableHome = 1;
    auto& wait = state.io.waitScope;
    auto& timer = state.io.provider->getTimer();
    PackageServer::SourceService sourceService(*state.headers,
        kj::str(R"({"workerId":"test/bundle-durable","versionId":"v1","contentHash":")",
            package.contentHash, R"(","source":)", jsonText(package.text), "}"));
    auto listener =
        state.io.provider->getNetwork().parseAddress("127.0.0.1", 0).wait(wait)->listen();
    kj::HttpServer sourceServer(timer, *state.headers, sourceService);
    auto listening = sourceServer.listenHttp(*listener).eagerlyEvaluate(nullptr);
    auto sourceAddress = kj::str("127.0.0.1:", listener->getPort());
    serverStorage.reset(new ThreadedServer{1, sourceAddress.cStr(), "d0:1", -1,
      kj::newInMemoryDirectory(kj::nullClock()), {}, &initializeV8()});
    auto& server = *serverStorage;
    server.ready = true;
    auto home = std::make_unique<ThreadedServer::Thread>();
    kj::AutoCloseFd homeWake(home->wake);
    home->homeId = 1;
    home->home.emplace();
    server.durableHomes.emplace(1, std::move(home));

    const auto namespaceId = digest("bundle-durable-namespace"_kj.asBytes());
    const auto objectId = digest("bundle-durable-object"_kj.asBytes());
    const ExecutionEndpoint endpoint{0, "fixture-epoch", 1, 1, 1, 1};
    threaded::rpc::NativeExecutionSession::Client session = kj::heap<RegisteredExecutionBootstrap>(
        server, state, nullptr, endpoint, std::make_shared<ExecutionAbort>());
    auto compatibility = compatibilityFields(selection, flags);
    auto request = session.openRequest();
    auto attempt = request.initAttempt();
    endpoint.write(attempt.initEndpoint());
    attempt.setInvocationId("bundle-durable-1");
    attempt.setSequence(1);
    request.setCfBlobJson(kj::str(R"({"invocationId":"bundle-durable-1",)",
        R"("workerId":"test/bundle-durable","versionId":"v1","format":"v2","mainModule":"index.js",)",
        compatibility, R"("memoryLimitMiB":128,"lease":{},"definitionHash":")",
        package.contentHash, R"(","processId":"d0","processGeneration":1,"contentHash":")",
        package.contentHash, R"(","rootPlan":{"kind":"tenant","versionFingerprint":"definition"},
        "rootSelection":{"dispatchChecked":true,"namespaceId":")", namespaceId.c_str(),
        R"(","objectId":")", objectId.c_str(), R"(","dataEpoch":"1"},
        "durableTestRoute":{"namespaceId":")", namespaceId.c_str(), R"(","objectId":")", objectId.c_str(),
        R"(","storageId":")", objectId.c_str(), R"(","uniqueKey":"coworkerd-do-root-v1-)",
        namespaceId.c_str(), R"(","generation":"1","dataEpoch":"1","shardEpoch":"1","openId":"1",
        "definition":"definition","className":"Store","invocationId":"bundle-durable-1",
        "expiresMonotonicNs":")", nowNs() + 5'000'000'000, "\"}}"));
    {
      auto reply = timer.timeoutAfter(2 * kj::SECONDS, request.send().dropPipeline()).wait(wait);
      const auto result = reply.getResult();
      KJ_REQUIRE(result.isPrepared());
      auto dispatcher = result.getPrepared().getDispatcher();
      auto service = dispatcher.getHttpServiceRequest().send().wait(wait).getHttp();
      auto http = state.http.capnpToKj(kj::mv(service));
      auto client = kj::newHttpClient(*http);
      auto call = client->request(
          kj::HttpMethod::GET, "http://test/object", kj::HttpHeaders(*state.headers));
      auto response = timer.timeoutAfter(2 * kj::SECONDS, kj::mv(call.response)).wait(wait);
      KJ_EXPECT(response.statusCode == 200);
      auto body = timer.timeoutAfter(2 * kj::SECONDS, response.body->readAllText()).wait(wait);
      auto prefix = kj::str(registryName(selection), ":");
      KJ_REQUIRE(body.startsWith(prefix), body);
      JsonDoc parsed(kj::str(body.slice(prefix.size())));
      auto root = parsed.get();
      KJ_EXPECT(text(root, "note") == noteText);
      auto arr = field(root, "blob").getArray();
      KJ_REQUIRE(arr.size() == sizeof(blobBytes));
      for (size_t i = 0; i < sizeof(blobBytes); ++i) {
        KJ_EXPECT(static_cast<uint8_t>(arr[i].getNumber()) == blobBytes[i], i);
      }
      KJ_EXPECT(flag(root, "esm"));
      KJ_EXPECT(text(root, "writeErr") != "ok", text(root, "writeErr"));
      KJ_EXPECT(text(root, "unlinkErr") != "ok", text(root, "unlinkErr"));
      KJ_EXPECT(text(root, "tmp") == "ok");
    }
    wait.poll();
  }
}

KJ_TEST("a console line written as an ordinary invocation's lease ends still flushes to /v1/log") {
  constexpr auto source = R"JS(
    export default {
      fetch(request, env, ctx) {
        const path = new URL(request.url).pathname;
        if (path === '/sync-last') {
          console.log('sync-last-line');
          return new Response('done');
        }
        if (path === '/wait-until-and-log') {
          console.log('before-hanging-wait-until');
          ctx.waitUntil(scheduler.wait(60_000));
          return new Response('ok');
        }
        console.log('binding-stream-started');
        const producer = new AbortController();
        return new Response(new ReadableStream({
          async start(controller) {
            controller.enqueue(new TextEncoder().encode('binding-started'));
            try { await scheduler.wait(60_000, { signal: producer.signal }); }
            catch (error) { if (!producer.signal.aborted) throw error; }
            if (!producer.signal.aborted) controller.close();
          },
          cancel() {
            producer.abort();
            console.log('binding-stream-canceled');
          },
        }));
      },
    };
  )JS"_kj;
  PackageModule modules[] = {packageModule("index.js", "esm", source)};
  auto package = makePackage(modules);

  struct RecordedLog {
    kj::String invocationId;
    kj::String level;
    kj::String message;
  };
  struct SourceAndLogService final: kj::HttpService {
    SourceAndLogService(const kj::HttpHeaderTable& headers, kj::String sourceReply)
        : headers(headers), sourceReply(kj::mv(sourceReply)) {}
    kj::Promise<void> request(kj::HttpMethod method, kj::StringPtr url, const kj::HttpHeaders&,
        kj::AsyncInputStream& body, Response& response) override {
      if (method == kj::HttpMethod::GET && url.contains("/v1/source?")) {
        auto output = response.send(200, "OK", kj::HttpHeaders(headers), sourceReply.size());
        co_await output->write(sourceReply.asBytes());
        co_return;
      }
      KJ_REQUIRE(method == kj::HttpMethod::POST && url.contains("/v1/log?"), url);
      if (hangPosts) {
        if (postArrived != kj::none && KJ_ASSERT_NONNULL(postArrived)->isWaiting()) {
          KJ_ASSERT_NONNULL(postArrived)->fulfill();
        }
        co_await kj::Promise<void>(kj::NEVER_DONE);
      }
      if (holdNextPost) {
        holdNextPost = false;
        auto gate = kj::newPromiseAndFulfiller<void>();
        releasePost = kj::mv(gate.fulfiller);
        if (postArrived != kj::none && KJ_ASSERT_NONNULL(postArrived)->isWaiting()) {
          KJ_ASSERT_NONNULL(postArrived)->fulfill();
        }
        co_await kj::mv(gate.promise);
      }
      auto payload = co_await body.readAllText(1u << 20);
      JsonDoc parsed(payload);
      auto root = parsed.get();
      auto invocationId = text(root, "invocationId");
      auto entries = field(root, "lines");
      KJ_REQUIRE(entries.isArray());
      for (auto entry: entries.getArray()) {
        recorded.add(RecordedLog{
          kj::str(invocationId), text(entry, "level"), text(entry, "message")});
      }
      if (onRecorded != kj::none && KJ_ASSERT_NONNULL(onRecorded)->isWaiting()) {
        KJ_ASSERT_NONNULL(onRecorded)->fulfill();
      }
      auto reply = kj::str("{\"ok\":true}");
      auto output = response.send(200, "OK", kj::HttpHeaders(headers), reply.size());
      co_await output->write(reply.asBytes());
    }
    bool hasMessage(kj::StringPtr invocationId, kj::StringPtr needle) const {
      for (const auto& item: recorded) {
        if (item.invocationId == invocationId && item.message.contains(needle)) return true;
      }
      return false;
    }
    bool hasAnyMessageContaining(kj::StringPtr needle) const {
      for (const auto& item: recorded) {
        if (item.message.contains(needle)) return true;
      }
      return false;
    }
    const kj::HttpHeaderTable& headers;
    kj::String sourceReply;
    kj::Vector<RecordedLog> recorded;
    bool holdNextPost = false;
    bool hangPosts = false;
    kj::Maybe<kj::Own<kj::PromiseFulfiller<void>>> postArrived;
    kj::Maybe<kj::Own<kj::PromiseFulfiller<void>>> releasePost;
    kj::Maybe<kj::Own<kj::PromiseFulfiller<void>>> onRecorded;
  };
  class ControllableLease final: public threaded::rpc::NativeLeaseControl::Server {
  public:
    explicit ControllableLease(kj::ForkedPromise<void> ended): ended(kj::mv(ended)) {}
    kj::Promise<void> whenEnded(WhenEndedContext) override { return ended.addBranch(); }
  private:
    kj::ForkedPromise<void> ended;
  };

  std::unique_ptr<ThreadedServer> serverStorage;
  ThreadState state;
  auto& wait = state.io.waitScope;
  auto& timer = state.io.provider->getTimer();
  SourceAndLogService sourceService(*state.headers,
      kj::str(R"({"workerId":"test/lease-log","versionId":"v1","contentHash":")",
          package.contentHash, R"(","source":)", jsonText(package.text), "}"));
  auto listener = state.io.provider->getNetwork().parseAddress("127.0.0.1", 0).wait(wait)->listen();
  kj::HttpServer sourceServer(timer, *state.headers, sourceService);
  auto listening = sourceServer.listenHttp(*listener).eagerlyEvaluate(nullptr);
  auto address = kj::str("127.0.0.1:", listener->getPort());
  serverStorage.reset(new ThreadedServer{1, address.cStr(), "p0:1", -1, {}, {}, &initializeV8()});
  auto& server = *serverStorage;
  server.ready = true;
  server.ordinaryRssSampledAt = nowNs();
  server.ordinaryRssBytes = 1;

  auto describe = [&](kj::StringPtr invocationId) {
    return kj::str(R"({"workerId":"test/lease-log","versionId":"v1","format":"v2",)",
        R"("mainModule":"index.js","compatibilityDate":"2026-11-01","lease":{"expiresAtMonotonicMs":)",
        nowNs() / 1'000'000 + 30'000, R"(},"treeId":"lease-log-tree","orderSequence":0,)",
        R"("dispatchReceipt":"0123456789abcdef0123456789abcdef",)",
        R"("definitionHash":")", package.contentHash, R"(","contentHash":")", package.contentHash,
        R"(","processId":"p0","processGeneration":1,"invocationId":")", invocationId,
        R"(","rootPlan":{"kind":"tenant","namespaces":[],"versionFingerprint":"definition"},)",
        R"("rootSelection":{"kind":"plain","dispatchChecked":true,"durableObjectBindings":[]},)",
        R"("nativeNamespaces":[]})");
  };
  JsonDoc descriptor(describe("seed"));
  auto ownerItem = std::make_unique<ThreadedServer::OrdinaryOwner>(ordinaryRouteKey(descriptor.get()) + "/1");
  ownerItem->published = ownerItem->loaded = true;
  ownerItem->executionOwner = ownerItem->instance = ownerItem->generation = 1;
  int pair[2];
  KJ_SYSCALL(socketpair(AF_UNIX, SOCK_STREAM | SOCK_CLOEXEC | SOCK_NONBLOCK, 0, pair));
  ownerItem->notify = kj::AutoCloseFd(pair[0]);
  ownerItem->mailbox = kj::AutoCloseFd(pair[1]);
  state.ordinaryCopy = ownerItem->key;
  state.ordinaryResident = &ownerItem->resident;
  state.ordinaryLoaded = &ownerItem->loaded;
  auto* owner = ownerItem.get();
  state.publishOrdinaryWorker = [owner](uint64_t instance) {
    owner->instance.store(instance);
    owner->loaded.store(true, std::memory_order_release);
  };
  auto key = ownerItem->key;
  server.ordinaryOwners.emplace(std::move(key), std::move(ownerItem));

  const ExecutionEndpoint endpoint{1, "fixture-epoch", 1, 1, 1, 1};
  threaded::rpc::NativeExecutionSession::Client session = kj::heap<RegisteredExecutionBootstrap>(
      server, state, owner, endpoint, std::make_shared<ExecutionAbort>());

  auto openAttempt = [&](uint64_t sequence, kj::StringPtr invocationId,
      kj::Own<kj::PromiseFulfiller<void>>& leaseFulfiller) {
    auto lease = kj::newPromiseAndFulfiller<void>();
    leaseFulfiller = kj::mv(lease.fulfiller);
    auto request = session.openRequest();
    auto attempt = request.initAttempt();
    endpoint.write(attempt.initEndpoint());
    attempt.setSequence(sequence);
    attempt.setInvocationId(invocationId);
    request.setCfBlobJson(describe(invocationId));
    request.setLease(kj::heap<ControllableLease>(lease.promise.fork()));
    auto reply = timer.timeoutAfter(5 * kj::SECONDS, request.send()).wait(wait);
    KJ_REQUIRE(reply.getResult().isPrepared());
    return reply.getResult().getPrepared().getDispatcher();
  };

  // Case 1: streaming response canceled at the same time its request lease ends
  // (the held-socket-close sequence).
  {
    auto startedLogged = kj::newPromiseAndFulfiller<void>();
    sourceService.onRecorded = kj::mv(startedLogged.fulfiller);
    kj::Own<kj::PromiseFulfiller<void>> endLease;
    auto dispatcher = openAttempt(1, "lease-stream-1", endLease);
    auto service = dispatcher.getHttpServiceRequest().send().wait(wait).getHttp();
    auto http = state.http.capnpToKj(kj::mv(service));
    auto client = kj::newHttpClient(*http);
    auto call = client->request(kj::HttpMethod::GET, "http://test/stream", kj::HttpHeaders(*state.headers));
    auto response = timer.timeoutAfter(5 * kj::SECONDS, kj::mv(call.response)).wait(wait);
    KJ_REQUIRE(response.statusCode == 200);
    char chunk[64];
    auto got = timer.timeoutAfter(5 * kj::SECONDS,
        response.body->tryRead(chunk, 1, sizeof(chunk))).wait(wait);
    KJ_REQUIRE(std::string_view(chunk, got) == "binding-started");
    timer.timeoutAfter(5 * kj::SECONDS, kj::mv(startedLogged.promise)).wait(wait);
    KJ_REQUIRE(sourceService.hasMessage("lease-stream-1", "binding-stream-started"));

    sourceService.onRecorded = kj::none;
    endLease->fulfill();
    auto cancelReq = session.cancelRequest();
    auto attempt = cancelReq.initAttempt();
    endpoint.write(attempt.initEndpoint());
    attempt.setSequence(1);
    attempt.setInvocationId("lease-stream-1");
    (void)timer.timeoutAfter(5 * kj::SECONDS, cancelReq.send()).wait(wait);
    response.body = nullptr;
    client = nullptr;
    http = nullptr;
    dispatcher = nullptr;

    timer.timeoutAfter(5 * kj::SECONDS, state.tasks.onEmpty()).wait(wait);
    KJ_EXPECT(owner->inFlight == 0);
    KJ_EXPECT(sourceService.hasMessage("lease-stream-1", "binding-stream-canceled"),
        "final console line from ReadableStream.cancel() must reach /v1/log after lease end");
    KJ_EXPECT(!sourceService.hasAnyMessageContaining("waitUntil() tasks did not complete"),
        "log flushing must not trigger a waitUntil cancellation warning");
    KJ_EXPECT(server.logFlushFailures.load() == 0 && server.logDroppedLines.load() == 0);
    KJ_REQUIRE(owner->resident != nullptr);
    {
      std::lock_guard lock(owner->resident->reservation->mutex);
      KJ_EXPECT(owner->resident->reservation->logs == 0);
    }
  }

  // Case 2: synchronous final console.log() while /v1/log is still in flight when the lease ends.
  {
    auto postArrived = kj::newPromiseAndFulfiller<void>();
    sourceService.holdNextPost = true;
    sourceService.postArrived = kj::mv(postArrived.fulfiller);
    kj::Own<kj::PromiseFulfiller<void>> endLease;
    auto dispatcher = openAttempt(2, "lease-sync-2", endLease);
    auto service = dispatcher.getHttpServiceRequest().send().wait(wait).getHttp();
    auto http = state.http.capnpToKj(kj::mv(service));
    auto client = kj::newHttpClient(*http);
    auto call = client->request(kj::HttpMethod::GET, "http://test/sync-last", kj::HttpHeaders(*state.headers));
    auto response = timer.timeoutAfter(5 * kj::SECONDS, kj::mv(call.response)).wait(wait);
    KJ_REQUIRE(response.statusCode == 200);
    auto body = timer.timeoutAfter(5 * kj::SECONDS, response.body->readAllText()).wait(wait);
    KJ_REQUIRE(body == "done");
    timer.timeoutAfter(5 * kj::SECONDS, kj::mv(postArrived.promise)).wait(wait);

    endLease->fulfill();
    client = nullptr;
    http = nullptr;
    dispatcher = nullptr;
    wait.poll();
    KJ_ASSERT_NONNULL(sourceService.releasePost)->fulfill();
    timer.timeoutAfter(5 * kj::SECONDS, state.tasks.onEmpty()).wait(wait);
    KJ_EXPECT(owner->inFlight == 0);
    KJ_EXPECT(sourceService.hasMessage("lease-sync-2", "sync-last-line"),
        "in-flight /v1/log post from a completed invocation must finish after lease end");
    KJ_EXPECT(!sourceService.hasAnyMessageContaining("waitUntil() tasks did not complete"));
    KJ_EXPECT(server.logFlushFailures.load() == 0 && server.logDroppedLines.load() == 0);
    {
      std::lock_guard lock(owner->resident->reservation->mutex);
      KJ_EXPECT(owner->resident->reservation->logs == 0);
    }
  }

  // Case 3: user waitUntil() still cancels promptly when the lease ends, while
  // the console line written before it still reaches /v1/log.
  {
    kj::Own<kj::PromiseFulfiller<void>> endLease;
    auto dispatcher = openAttempt(3, "lease-waituntil-3", endLease);
    auto service = dispatcher.getHttpServiceRequest().send().wait(wait).getHttp();
    auto http = state.http.capnpToKj(kj::mv(service));
    auto client = kj::newHttpClient(*http);
    auto call = client->request(kj::HttpMethod::GET, "http://test/wait-until-and-log", kj::HttpHeaders(*state.headers));
    auto response = timer.timeoutAfter(5 * kj::SECONDS, kj::mv(call.response)).wait(wait);
    KJ_REQUIRE(response.statusCode == 200);
    KJ_REQUIRE(timer.timeoutAfter(5 * kj::SECONDS, response.body->readAllText()).wait(wait) == "ok");
    client = nullptr;
    http = nullptr;
    dispatcher = nullptr;
    wait.poll();
    KJ_EXPECT(owner->inFlight == 1, "hanging user waitUntil keeps the invocation draining until lease end");
    endLease->fulfill();
    timer.timeoutAfter(5 * kj::SECONDS, state.tasks.onEmpty()).wait(wait);
    KJ_EXPECT(owner->inFlight == 0);
    KJ_EXPECT(sourceService.hasMessage("lease-waituntil-3", "before-hanging-wait-until"));
    KJ_EXPECT(sourceService.hasMessage("lease-waituntil-3", "waitUntil() tasks did not complete"));
    KJ_EXPECT(server.logFlushFailures.load() == 0 && server.logDroppedLines.load() == 0);
  }

  // Case 4: hung /v1/log times out at server.logFlushTimeout without holding the
  // invocation, releases retained log memory, accounts for drops, and recovers.
  {
    server.logFlushTimeout = 100 * kj::MILLISECONDS;
    auto postArrived = kj::newPromiseAndFulfiller<void>();
    sourceService.hangPosts = true;
    sourceService.postArrived = kj::mv(postArrived.fulfiller);
    kj::Own<kj::PromiseFulfiller<void>> endLease;
    auto dispatcher = openAttempt(4, "lease-timeout-4", endLease);
    auto service = dispatcher.getHttpServiceRequest().send().wait(wait).getHttp();
    auto http = state.http.capnpToKj(kj::mv(service));
    auto client = kj::newHttpClient(*http);
    auto call = client->request(kj::HttpMethod::GET, "http://test/sync-last", kj::HttpHeaders(*state.headers));
    auto response = timer.timeoutAfter(5 * kj::SECONDS, kj::mv(call.response)).wait(wait);
    KJ_REQUIRE(response.statusCode == 200);
    KJ_REQUIRE(timer.timeoutAfter(5 * kj::SECONDS, response.body->readAllText()).wait(wait) == "done");
    client = nullptr;
    http = nullptr;
    dispatcher = nullptr;
    timer.timeoutAfter(5 * kj::SECONDS, kj::mv(postArrived.promise)).wait(wait);
    // Invocation settlement completes without waiting for the hung log post.
    KJ_EXPECT(owner->inFlight == 0);
    timer.timeoutAfter(5 * kj::SECONDS, state.tasks.onEmpty()).wait(wait);
    KJ_EXPECT(server.logFlushFailures.load() == 1);
    KJ_EXPECT(server.logDroppedLines.load() == 1);
    KJ_EXPECT(server.logDroppedBytes.load() > 0);
    {
      std::lock_guard lock(owner->resident->reservation->mutex);
      KJ_EXPECT(owner->resident->reservation->logs == 0);
    }

    // Recovery after /v1/log responds again, plus serialized FIFO across two queued invocations.
    sourceService.hangPosts = false;
    server.logFlushTimeout = LOG_FLUSH_TIMEOUT;
    sourceService.holdNextPost = true;
    auto firstArrived = kj::newPromiseAndFulfiller<void>();
    sourceService.postArrived = kj::mv(firstArrived.fulfiller);
    auto runSync = [&](uint64_t seq, kj::StringPtr id) {
      kj::Own<kj::PromiseFulfiller<void>> lease;
      auto d = openAttempt(seq, id, lease);
      auto svc = d.getHttpServiceRequest().send().wait(wait).getHttp();
      auto h = state.http.capnpToKj(kj::mv(svc));
      auto c = kj::newHttpClient(*h);
      auto req = c->request(kj::HttpMethod::GET, "http://test/sync-last", kj::HttpHeaders(*state.headers));
      auto resp = timer.timeoutAfter(5 * kj::SECONDS, kj::mv(req.response)).wait(wait);
      KJ_REQUIRE(resp.statusCode == 200);
      KJ_REQUIRE(timer.timeoutAfter(5 * kj::SECONDS, resp.body->readAllText()).wait(wait) == "done");
      lease->fulfill();
    };
    const auto recordedBeforeRecovery = sourceService.recorded.size();
    runSync(5, "lease-recover-5");
    timer.timeoutAfter(5 * kj::SECONDS, kj::mv(firstArrived.promise)).wait(wait);
    runSync(6, "lease-recover-6");
    KJ_EXPECT(state.hasPendingLogFlushes());
    KJ_EXPECT(state.pendingLogFlushes.size() == 1);
    auto idle = state.whenLogFlushesIdle();
    KJ_ASSERT_NONNULL(sourceService.releasePost)->fulfill();
    timer.timeoutAfter(5 * kj::SECONDS, kj::mv(idle)).wait(wait);
    KJ_EXPECT(!state.hasPendingLogFlushes());
    timer.timeoutAfter(5 * kj::SECONDS, state.tasks.onEmpty()).wait(wait);
    KJ_REQUIRE(sourceService.recorded.size() == recordedBeforeRecovery + 2);
    KJ_EXPECT(sourceService.recorded[recordedBeforeRecovery].invocationId == "lease-recover-5" &&
        sourceService.recorded[recordedBeforeRecovery].message == "sync-last-line");
    KJ_EXPECT(sourceService.recorded[recordedBeforeRecovery + 1].invocationId == "lease-recover-6" &&
        sourceService.recorded[recordedBeforeRecovery + 1].message == "sync-last-line");
    KJ_EXPECT(server.logFlushFailures.load() == 1 && server.logDroppedLines.load() == 1);
    {
      std::lock_guard lock(owner->resident->reservation->mutex);
      KJ_EXPECT(owner->resident->reservation->logs == 0);
    }
  }

  // The HTTP reply has gone away while JS background work is still running.
  // The registered attempt alone must stop the drain. Never ask the caller
  // to park a second whenEnded request, even for this long-running task.
  {
    class CountLease final: public threaded::rpc::NativeLeaseControl::Server {
    public:
      explicit CountLease(uint& calls): calls(calls) {}
      kj::Promise<void> whenEnded(WhenEndedContext) override {
        ++calls;
        return kj::NEVER_DONE;
      }
    private:
      uint& calls;
    };
    uint calls = 0;
    auto identify = [&](auto builder) {
      endpoint.write(builder.initEndpoint());
      builder.setSequence(7);
      builder.setInvocationId("direct-drain-7");
    };
    {
      auto request = session.openRequest();
      identify(request.initAttempt());
      request.setIngressHttp(true);
      request.setLease(kj::heap<CountLease>(calls));
      request.setCfBlobJson(describe("direct-drain-7"));
      auto reply = timer.timeoutAfter(5 * kj::SECONDS, request.send()).wait(wait);
      auto grant = reply.getResult().getPrepared();
      KJ_REQUIRE(grant.hasHttp() && !grant.hasDispatcher());
      auto http = state.http.capnpToKj(grant.getHttp());
      auto client = kj::newHttpClient(*http);
      auto call = client->request(kj::HttpMethod::GET, "http://test/wait-until-and-log",
          kj::HttpHeaders(*state.headers));
      auto response = timer.timeoutAfter(5 * kj::SECONDS, kj::mv(call.response)).wait(wait);
      KJ_REQUIRE(response.statusCode == 200);
      KJ_REQUIRE(timer.timeoutAfter(5 * kj::SECONDS, response.body->readAllText()).wait(wait) == "ok");
    }
    wait.poll();
    KJ_EXPECT(owner->inFlight == 1 && calls == 0);
    auto cancel = session.cancelRequest();
    identify(cancel.initAttempt());
    using Disposition = threaded::rpc::NativeExecutionCancelDisposition;
    KJ_EXPECT(cancel.send().wait(wait).getDisposition() == Disposition::EXECUTED);
    timer.timeoutAfter(5 * kj::SECONDS, state.tasks.onEmpty()).wait(wait);
    KJ_EXPECT(owner->inFlight == 0 && calls == 0);
    KJ_EXPECT(sourceService.hasMessage("direct-drain-7", "before-hanging-wait-until"));
    KJ_EXPECT(sourceService.hasMessage("direct-drain-7", "waitUntil() tasks did not complete"));
  }
}

KJ_TEST("ThreadState teardown cancels queued and in-flight log flushes and releases reservations") {
  constexpr auto source = R"JS(
    export default {
      fetch() {
        console.log('teardown-pending-line');
        return new Response('ok');
      },
    };
  )JS"_kj;
  PackageModule modules[] = {packageModule("index.js", "esm", source)};
  auto package = makePackage(modules);

  struct HangingLogService final: kj::HttpService {
    HangingLogService(const kj::HttpHeaderTable& headers, kj::String sourceReply)
        : headers(headers), sourceReply(kj::mv(sourceReply)) {}
    kj::Promise<void> request(kj::HttpMethod method, kj::StringPtr url, const kj::HttpHeaders&,
        kj::AsyncInputStream&, Response& response) override {
      if (method == kj::HttpMethod::GET && url.contains("/v1/source?")) {
        auto output = response.send(200, "OK", kj::HttpHeaders(headers), sourceReply.size());
        co_await output->write(sourceReply.asBytes());
        co_return;
      }
      KJ_REQUIRE(method == kj::HttpMethod::POST && url.contains("/v1/log?"), url);
      ++startedPosts;
      if (postArrived != kj::none && KJ_ASSERT_NONNULL(postArrived)->isWaiting()) {
        KJ_ASSERT_NONNULL(postArrived)->fulfill();
      }
      co_await kj::Promise<void>(kj::NEVER_DONE);
    }
    const kj::HttpHeaderTable& headers;
    kj::String sourceReply;
    kj::Maybe<kj::Own<kj::PromiseFulfiller<void>>> postArrived;
    uint64_t startedPosts = 0;
  };

  std::unique_ptr<ThreadedServer> serverStorage;
  std::shared_ptr<ResourceReservation> reservation;
  {
    ThreadState state;
    auto& wait = state.io.waitScope;
    auto& timer = state.io.provider->getTimer();
    HangingLogService sourceService(*state.headers,
        kj::str(R"({"workerId":"test/teardown-log","versionId":"v1","contentHash":")",
            package.contentHash, R"(","source":)", jsonText(package.text), "}"));
    auto listener = state.io.provider->getNetwork().parseAddress("127.0.0.1", 0).wait(wait)->listen();
    kj::HttpServer sourceServer(timer, *state.headers, sourceService);
    auto listening = sourceServer.listenHttp(*listener).eagerlyEvaluate(nullptr);
    auto address = kj::str("127.0.0.1:", listener->getPort());
    serverStorage.reset(new ThreadedServer{1, address.cStr(), "p0:1", -1, {}, {}, &initializeV8()});
    auto& server = *serverStorage;
    server.ready = true;
    server.ordinaryRssSampledAt = nowNs();
    server.ordinaryRssBytes = 1;

    auto describe = [&](kj::StringPtr id) {
      return kj::str(R"({"workerId":"test/teardown-log","versionId":"v1","format":"v2",)",
          R"("mainModule":"index.js","compatibilityDate":"2026-11-01","lease":{"expiresAtMonotonicMs":)",
          nowNs() / 1'000'000 + 30'000, R"(},"treeId":"teardown-tree","orderSequence":0,)",
          R"("dispatchReceipt":"0123456789abcdef0123456789abcdef",)",
          R"("definitionHash":")", package.contentHash, R"(","contentHash":")", package.contentHash,
          R"(","processId":"p0","processGeneration":1,"invocationId":")", id,
          R"(","rootPlan":{"kind":"tenant","namespaces":[],"versionFingerprint":"definition"},)",
          R"("rootSelection":{"kind":"plain","dispatchChecked":true,"durableObjectBindings":[]},)",
          R"("nativeNamespaces":[]})");
    };
    JsonDoc descriptor(describe("seed"));
    auto ownerItem = std::make_unique<ThreadedServer::OrdinaryOwner>(ordinaryRouteKey(descriptor.get()) + "/1");
    ownerItem->published = ownerItem->loaded = true;
    ownerItem->executionOwner = ownerItem->instance = ownerItem->generation = 1;
    int pair[2];
    KJ_SYSCALL(socketpair(AF_UNIX, SOCK_STREAM | SOCK_CLOEXEC | SOCK_NONBLOCK, 0, pair));
    ownerItem->notify = kj::AutoCloseFd(pair[0]);
    ownerItem->mailbox = kj::AutoCloseFd(pair[1]);
    state.ordinaryCopy = ownerItem->key;
    state.ordinaryResident = &ownerItem->resident;
    state.ordinaryLoaded = &ownerItem->loaded;
    auto* owner = ownerItem.get();
    state.publishOrdinaryWorker = [owner](uint64_t instance) {
      owner->instance.store(instance);
      owner->loaded.store(true, std::memory_order_release);
    };
    auto key = ownerItem->key;
    server.ordinaryOwners.emplace(std::move(key), std::move(ownerItem));

    const ExecutionEndpoint endpoint{1, "fixture-epoch", 1, 1, 1, 1};
    threaded::rpc::NativeExecutionSession::Client session = kj::heap<RegisteredExecutionBootstrap>(
        server, state, owner, endpoint, std::make_shared<ExecutionAbort>());
    auto invoke = [&](uint64_t seq, kj::StringPtr id) {
      auto open = session.openRequest();
      auto attempt = open.initAttempt();
      endpoint.write(attempt.initEndpoint());
      attempt.setSequence(seq);
      attempt.setInvocationId(id);
      open.setCfBlobJson(describe(id));
      auto reply = timer.timeoutAfter(5 * kj::SECONDS, open.send()).wait(wait);
      KJ_REQUIRE(reply.getResult().isPrepared());
      auto dispatcher = reply.getResult().getPrepared().getDispatcher();
      auto svc = dispatcher.getHttpServiceRequest().send().wait(wait).getHttp();
      auto http = state.http.capnpToKj(kj::mv(svc));
      auto client = kj::newHttpClient(*http);
      auto req = client->request(kj::HttpMethod::GET, "http://test/", kj::HttpHeaders(*state.headers));
      auto resp = timer.timeoutAfter(5 * kj::SECONDS, kj::mv(req.response)).wait(wait);
      KJ_REQUIRE(resp.statusCode == 200);
      KJ_REQUIRE(timer.timeoutAfter(5 * kj::SECONDS, resp.body->readAllText()).wait(wait) == "ok");
    };

    auto firstInFlight = kj::newPromiseAndFulfiller<void>();
    sourceService.postArrived = kj::mv(firstInFlight.fulfiller);
    invoke(1, "teardown-1");
    timer.timeoutAfter(5 * kj::SECONDS, kj::mv(firstInFlight.promise)).wait(wait);
    KJ_REQUIRE(owner->resident != nullptr);
    reservation = owner->resident->reservation;
    uint64_t firstCharge = 0;
    {
      std::lock_guard lock(reservation->mutex);
      firstCharge = reservation->logs;
    }
    KJ_REQUIRE(firstCharge > 0);
    // Second invocation queues behind the in-flight first flush.
    invoke(2, "teardown-2");
    wait.poll();
    uint64_t combinedCharge = 0;
    {
      std::lock_guard lock(reservation->mutex);
      combinedCharge = reservation->logs;
    }
    KJ_REQUIRE(sourceService.startedPosts == 1);
    KJ_REQUIRE(state.pendingLogFlushes.size() == 1);
    KJ_REQUIRE(server.logFlushFailures.load() == 0 && server.logDroppedLines.load() == 0);
    KJ_REQUIRE(combinedCharge > firstCharge);
    KJ_EXPECT(state.hasPendingLogFlushes());
    // Destroy ThreadState with one flush in flight and one flush queued.
  }
  KJ_EXPECT(serverStorage->logFlushFailures.load() == 2);
  KJ_EXPECT(serverStorage->logDroppedLines.load() == 2);
  KJ_EXPECT(serverStorage->logDroppedBytes.load() > 0);
  {
    std::lock_guard lock(reservation->mutex);
    KJ_EXPECT(reservation->logs == 0);
  }
}

struct LogFlushReviewFixture {
  struct RecordedLog {
    kj::String invocationId;
    kj::String level;
    kj::String message;
  };
  enum class PostBehavior { OK, DELAY_OK, HOLD_OK, HOLD_503, HANG, FAIL_503 };
  struct LogService final: kj::HttpService {
    LogService(const kj::HttpHeaderTable& headers, kj::Timer& timer, kj::String sourceReply)
        : headers(headers), timer(timer), sourceReply(kj::mv(sourceReply)) {}
    kj::Promise<void> request(kj::HttpMethod method, kj::StringPtr url, const kj::HttpHeaders&,
        kj::AsyncInputStream& body, Response& response) override {
      if (method == kj::HttpMethod::GET && url.contains("/v1/source?")) {
        auto output = response.send(200, "OK", kj::HttpHeaders(headers), sourceReply.size());
        co_await output->write(sourceReply.asBytes());
        co_return;
      }
      KJ_REQUIRE(method == kj::HttpMethod::POST && url.contains("/v1/log?"), url);
      ++startedPosts;
      ++activePosts;
      if (activePosts > maxActivePosts) maxActivePosts = activePosts;
      KJ_DEFER({ --activePosts; });

      PostBehavior behavior = defaultBehavior;
      if (!postBehaviors.empty()) {
        behavior = postBehaviors.front();
        postBehaviors.pop_front();
      }
      if (behavior == PostBehavior::HANG) {
        notifyPostArrived();
        co_await kj::Promise<void>(kj::NEVER_DONE);
      }
      if (behavior == PostBehavior::DELAY_OK) {
        notifyPostArrived();
        co_await timer.afterDelay(delayOkDuration);
      } else if (behavior == PostBehavior::HOLD_OK || behavior == PostBehavior::HOLD_503) {
        auto gate = kj::newPromiseAndFulfiller<void>();
        releasePosts.push_back(kj::mv(gate.fulfiller));
        notifyPostArrived();
        co_await kj::mv(gate.promise);
        if (behavior == PostBehavior::HOLD_503) {
          auto reply = kj::str("{\"error\":\"unavailable\"}");
          auto output = response.send(503, "Service Unavailable", kj::HttpHeaders(headers), reply.size());
          co_await output->write(reply.asBytes());
          co_return;
        }
      } else if (behavior == PostBehavior::FAIL_503) {
        notifyPostArrived();
        auto reply = kj::str("{\"error\":\"unavailable\"}");
        auto output = response.send(503, "Service Unavailable", kj::HttpHeaders(headers), reply.size());
        co_await output->write(reply.asBytes());
        co_return;
      }

      auto payload = co_await body.readAllText(1u << 20);
      JsonDoc parsed(payload);
      auto root = parsed.get();
      auto invocationId = text(root, "invocationId");
      auto entries = field(root, "lines");
      KJ_REQUIRE(entries.isArray());
      for (auto entry: entries.getArray()) {
        recorded.add(RecordedLog{
          kj::str(invocationId), text(entry, "level"), text(entry, "message")});
      }
      if (onRecorded != kj::none && KJ_ASSERT_NONNULL(onRecorded)->isWaiting()) {
        KJ_ASSERT_NONNULL(onRecorded)->fulfill();
      }
      auto reply = kj::str("{\"ok\":true}");
      auto output = response.send(200, "OK", kj::HttpHeaders(headers), reply.size());
      co_await output->write(reply.asBytes());
    }
    void notifyPostArrived() {
      if (!postArrivedWaiters.empty()) {
        auto waiter = kj::mv(postArrivedWaiters.front());
        postArrivedWaiters.pop_front();
        if (waiter->isWaiting()) waiter->fulfill();
      }
    }
    kj::Promise<void> waitForNextPost() {
      auto pair = kj::newPromiseAndFulfiller<void>();
      postArrivedWaiters.push_back(kj::mv(pair.fulfiller));
      return kj::mv(pair.promise);
    }
    void releaseNextPost() {
      KJ_REQUIRE(!releasePosts.empty());
      auto gate = kj::mv(releasePosts.front());
      releasePosts.pop_front();
      if (gate->isWaiting()) gate->fulfill();
    }
    bool hasMessage(kj::StringPtr invocationId, kj::StringPtr needle) const {
      for (const auto& item: recorded) {
        if (item.invocationId == invocationId && item.message.contains(needle)) return true;
      }
      return false;
    }
    const kj::HttpHeaderTable& headers;
    kj::Timer& timer;
    kj::String sourceReply;
    kj::Duration delayOkDuration = 30 * kj::MILLISECONDS;
    kj::Vector<RecordedLog> recorded;
    PostBehavior defaultBehavior = PostBehavior::OK;
    std::deque<PostBehavior> postBehaviors;
    std::deque<kj::Own<kj::PromiseFulfiller<void>>> postArrivedWaiters;
    std::deque<kj::Own<kj::PromiseFulfiller<void>>> releasePosts;
    kj::Maybe<kj::Own<kj::PromiseFulfiller<void>>> onRecorded;
    uint64_t startedPosts = 0;
    uint64_t activePosts = 0;
    uint64_t maxActivePosts = 0;
  };

  class ControllableLease final: public threaded::rpc::NativeLeaseControl::Server {
  public:
    explicit ControllableLease(kj::ForkedPromise<void> ended): ended(kj::mv(ended)) {}
    kj::Promise<void> whenEnded(WhenEndedContext) override { return ended.addBranch(); }
  private:
    kj::ForkedPromise<void> ended;
  };

  static kj::String workerSource() {
    return kj::str(R"JS(
      export default {
        fetch(request, env, ctx) {
          const url = new URL(request.url);
          const path = url.pathname;
          if (path === '/sync') {
            console.log(url.searchParams.get('msg') ?? 'sync');
            return new Response('done');
          }
          if (path === '/stream') {
            const first = url.searchParams.get('first') ?? 'first';
            const second = url.searchParams.get('cancel') ?? 'second';
            const keepAlive = url.searchParams.get('keepAlive') === '1';
            console.log(first);
            const producer = new AbortController();
            if (keepAlive) {
              ctx.waitUntil(scheduler.wait(60_000));
            }
            return new Response(new ReadableStream({
              async start(controller) {
                controller.enqueue(new TextEncoder().encode('ready:' + first));
                try { await scheduler.wait(60_000, { signal: producer.signal }); }
                catch (error) { if (!producer.signal.aborted) throw error; }
                if (!producer.signal.aborted) controller.close();
              },
              cancel() {
                producer.abort();
                console.log(second);
              },
            }));
          }
          if (path === '/feed') {
            const reader = request.body.getReader();
            const decoder = new TextDecoder();
            let buf = '';
            const pump = (async () => {
              while (true) {
                const { value, done } = await reader.read();
                if (done) break;
                buf += decoder.decode(value, { stream: true });
                let nl;
                while ((nl = buf.indexOf('\n')) !== -1) {
                  const line = buf.slice(0, nl);
                  buf = buf.slice(nl + 1);
                  if (line.length > 0) console.log(line);
                }
              }
              if (buf.length > 0) console.log(buf);
            })();
            return pump.then(() => new Response('fed'));
          }
          return new Response('not-found', { status: 404 });
        },
      };
    )JS");
  }

  kj::String packageHash;
  kj::String packageText;
  kj::String workerIdCopy;
  kj::String extraSelectionField;
  // Destruction order (reverse of declaration):
  // session -> listening -> sourceServer -> listener -> sourceService -> stateStorage -> serverStorage
  std::unique_ptr<ThreadedServer> serverStorage;
  std::unique_ptr<ThreadState> stateStorage;
  std::unique_ptr<LogService> sourceService;
  kj::Own<kj::ConnectionReceiver> listener;
  std::unique_ptr<kj::HttpServer> sourceServer;
  kj::Promise<void> listening = kj::READY_NOW;
  ThreadedServer::OrdinaryOwner* owner = nullptr;
  ExecutionEndpoint endpoint{1, "fixture-epoch", 1, 1, 1, 1};
  kj::Maybe<threaded::rpc::NativeExecutionSession::Client> session;

  explicit LogFlushReviewFixture(kj::StringPtr workerId, kj::String extraField = kj::str(""),
      kj::Own<const kj::Directory> durableDirectory = {}, kj::String src = workerSource())
      : workerIdCopy(kj::str(workerId)),
        extraSelectionField(kj::mv(extraField)) {
    PackageModule modules[] = {packageModule("index.js", "esm", src)};
    auto package = makePackage(modules);
    packageHash = kj::mv(package.contentHash);
    packageText = kj::mv(package.text);

    stateStorage = std::make_unique<ThreadState>();
    auto& state = *stateStorage;
    auto& wait = state.io.waitScope;
    auto& timer = state.io.provider->getTimer();
    sourceService = std::make_unique<LogService>(*state.headers, timer,
        kj::str(R"({"workerId":")", workerId, R"(","versionId":"v1","contentHash":")",
            packageHash, R"(","source":)", jsonText(packageText), "}"));
    listener = state.io.provider->getNetwork().parseAddress("127.0.0.1", 0).wait(wait)->listen();
    sourceServer = std::make_unique<kj::HttpServer>(timer, *state.headers, *sourceService);
    listening = sourceServer->listenHttp(*listener).eagerlyEvaluate(nullptr);
    auto address = kj::str("127.0.0.1:", listener->getPort());
    serverStorage.reset(new ThreadedServer{
      1, address.cStr(), "p0:1", -1, kj::mv(durableDirectory), {}, &initializeV8()});
    auto& server = *serverStorage;
    server.ready = true;
    server.ordinaryRssSampledAt = nowNs();
    server.ordinaryRssBytes = 1;

    JsonDoc descriptor(describe("seed"));
    auto ownerItem = std::make_unique<ThreadedServer::OrdinaryOwner>(
        ordinaryRouteKey(descriptor.get()) + "/1");
    ownerItem->published = ownerItem->loaded = true;
    ownerItem->executionOwner = ownerItem->instance = ownerItem->generation = 1;
    int pair[2];
    KJ_SYSCALL(socketpair(AF_UNIX, SOCK_STREAM | SOCK_CLOEXEC | SOCK_NONBLOCK, 0, pair));
    ownerItem->notify = kj::AutoCloseFd(pair[0]);
    ownerItem->mailbox = kj::AutoCloseFd(pair[1]);
    state.ordinaryCopy = ownerItem->key;
    state.ordinaryResident = &ownerItem->resident;
    state.ordinaryLoaded = &ownerItem->loaded;
    state.ownerPendingLogFlushes = &ownerItem->pendingLogFlushes;
    owner = ownerItem.get();
    state.publishOrdinaryWorker = [o = owner](uint64_t instance) {
      o->instance.store(instance);
      o->loaded.store(true, std::memory_order_release);
    };
    auto key = ownerItem->key;
    server.ordinaryOwners.emplace(std::move(key), std::move(ownerItem));
    session = threaded::rpc::NativeExecutionSession::Client(kj::heap<RegisteredExecutionBootstrap>(
        server, state, owner, endpoint, std::make_shared<ExecutionAbort>()));
  }

  kj::String describe(kj::StringPtr invocationId) const {
    return kj::str(R"({"workerId":")", workerIdCopy, R"(","versionId":"v1","format":"v2",)",
        R"("mainModule":"index.js","compatibilityDate":"2026-11-01","lease":{"expiresAtMonotonicMs":)",
        nowNs() / 1'000'000 + 30'000, R"(},"treeId":"log-review-tree","orderSequence":0,)",
        R"("dispatchReceipt":"0123456789abcdef0123456789abcdef",)",
        R"("definitionHash":")", packageHash, R"(","contentHash":")", packageHash,
        R"(","processId":"p0","processGeneration":1,"invocationId":")", invocationId,
        R"(",)",
        R"("rootPlan":{"kind":"tenant","namespaces":[],"versionFingerprint":"definition"},)",
        R"("rootSelection":{)", extraSelectionField,
        R"("kind":"plain","dispatchChecked":true,"durableObjectBindings":[]},)",
        R"("nativeNamespaces":[]})");
  }

  rpc::EventDispatcher::Client openAttempt(uint64_t sequence, kj::StringPtr invocationId,
      kj::Own<kj::PromiseFulfiller<void>>& leaseFulfiller) {
    auto& state = *stateStorage;
    auto& wait = state.io.waitScope;
    auto& timer = state.io.provider->getTimer();
    auto lease = kj::newPromiseAndFulfiller<void>();
    leaseFulfiller = kj::mv(lease.fulfiller);
    auto request = KJ_ASSERT_NONNULL(session).openRequest();
    auto attempt = request.initAttempt();
    endpoint.write(attempt.initEndpoint());
    attempt.setSequence(sequence);
    attempt.setInvocationId(invocationId);
    request.setCfBlobJson(describe(invocationId));
    request.setLease(kj::heap<ControllableLease>(lease.promise.fork()));
    auto reply = timer.timeoutAfter(5 * kj::SECONDS, request.send()).wait(wait);
    KJ_REQUIRE(reply.getResult().isPrepared());
    return reply.getResult().getPrepared().getDispatcher();
  }

  void runSync(uint64_t seq, kj::StringPtr id, kj::StringPtr msg) {
    auto& state = *stateStorage;
    auto& wait = state.io.waitScope;
    auto& timer = state.io.provider->getTimer();
    kj::Own<kj::PromiseFulfiller<void>> lease;
    auto dispatcher = openAttempt(seq, id, lease);
    auto svc = dispatcher.getHttpServiceRequest().send().wait(wait).getHttp();
    auto http = state.http.capnpToKj(kj::mv(svc));
    auto client = kj::newHttpClient(*http);
    auto req = client->request(kj::HttpMethod::GET,
        kj::str("http://test/sync?msg=", msg), kj::HttpHeaders(*state.headers));
    auto resp = timer.timeoutAfter(5 * kj::SECONDS, kj::mv(req.response)).wait(wait);
    KJ_REQUIRE(resp.statusCode == 200);
    KJ_REQUIRE(timer.timeoutAfter(5 * kj::SECONDS, resp.body->readAllText()).wait(wait) == "done");
    lease->fulfill();
  }

  struct OpenStream {
    kj::Own<kj::PromiseFulfiller<void>> lease;
    rpc::EventDispatcher::Client dispatcher;
    kj::Own<kj::HttpService> http;
    kj::Own<kj::HttpClient> client;
    kj::HttpClient::Response response;
  };

  OpenStream openStream(uint64_t seq, kj::StringPtr id, kj::StringPtr first,
      kj::StringPtr cancelMsg, bool keepAlive = false) {
    auto& state = *stateStorage;
    auto& wait = state.io.waitScope;
    auto& timer = state.io.provider->getTimer();
    kj::Own<kj::PromiseFulfiller<void>> lease;
    auto dispatcher = openAttempt(seq, id, lease);
    auto svc = dispatcher.getHttpServiceRequest().send().wait(wait).getHttp();
    auto http = state.http.capnpToKj(kj::mv(svc));
    auto client = kj::newHttpClient(*http);
    auto url = kj::str("http://test/stream?first=", first, "&cancel=", cancelMsg,
        keepAlive ? "&keepAlive=1" : "");
    auto req = client->request(kj::HttpMethod::GET, url, kj::HttpHeaders(*state.headers));
    auto resp = timer.timeoutAfter(5 * kj::SECONDS, kj::mv(req.response)).wait(wait);
    KJ_REQUIRE(resp.statusCode == 200);
    auto expected = kj::str("ready:", first);
    auto buf = kj::heapArray<char>(expected.size());
    auto got = timer.timeoutAfter(5 * kj::SECONDS,
        resp.body->tryRead(buf.begin(), expected.size(), expected.size())).wait(wait);
    KJ_REQUIRE(got == expected.size() &&
        memcmp(buf.begin(), expected.begin(), expected.size()) == 0);
    return OpenStream{kj::mv(lease), kj::mv(dispatcher), kj::mv(http), kj::mv(client), kj::mv(resp)};
  }

  struct OpenFeed {
    kj::Own<kj::PromiseFulfiller<void>> lease;
    rpc::EventDispatcher::Client dispatcher;
    kj::Own<kj::HttpService> http;
    kj::Own<kj::HttpClient> client;
    kj::Own<kj::AsyncOutputStream> body;
    kj::Promise<kj::HttpClient::Response> response;
  };

  OpenFeed openFeed(uint64_t seq, kj::StringPtr id) {
    auto& state = *stateStorage;
    auto& wait = state.io.waitScope;
    kj::Own<kj::PromiseFulfiller<void>> lease;
    auto dispatcher = openAttempt(seq, id, lease);
    auto svc = dispatcher.getHttpServiceRequest().send().wait(wait).getHttp();
    auto http = state.http.capnpToKj(kj::mv(svc));
    auto client = kj::newHttpClient(*http);
    auto req = client->request(kj::HttpMethod::POST, "http://test/feed",
        kj::HttpHeaders(*state.headers), kj::none);
    return OpenFeed{kj::mv(lease), kj::mv(dispatcher), kj::mv(http), kj::mv(client),
        kj::mv(req.body), kj::mv(req.response)};
  }

  uint64_t reservedLogBytes() const {
    KJ_REQUIRE(owner != nullptr && owner->resident != nullptr);
    std::lock_guard lock(owner->resident->reservation->mutex);
    return owner->resident->reservation->logs;
  }
};

KJ_TEST("ordinary channels drop configuration and keep the exact invocation and selected target") {
  auto raw = kj::str(R"({"workerId":"a/app","versionId":"v1","treeId":"tree","invocationId":"id",)"
      R"("orderSequence":"18446744073709551614","lease":{"expiresAtMonotonicMs":123.450000},)"
      R"("rootPlan":{"serviceBindings":[]},"rootSelection":{"serviceVersions":{"B":"v2"}},)"
      R"("variables":[{"value":"load-value"}],"secrets":[{"value":"load-secret"}],)"
      R"("outboundPolicy":{"paramsJson":"caller-private"}})");
  JsonDoc full(raw);
  auto kept = ordinaryRoutes(full.get(), true);
  JsonDoc reduced(kept);
  KJ_EXPECT(!kept.contains("load-value") && !kept.contains("load-secret") &&
      !kept.contains("caller-private") && !kept.contains("rootPlan"));
  auto origin = ChannelParent::project(full.get(), raw,
      threaded::rawField({raw.begin(), raw.size()}, "lease"),
      encode(field(full.get(), "treeId")), encode(field(full.get(), "invocationId")));
  KJ_EXPECT(origin.deadline == "123.450000" && origin.order == "\"18446744073709551614\"");
  KJ_EXPECT(origin.invocationId == "\"id\"" && origin.treeId == "\"tree\"");
  KJ_EXPECT(field(reduced.get(), "invocationId").isNull() && field(reduced.get(), "lease").isNull());
  KJ_EXPECT(text(field(field(reduced.get(), "rootSelection"), "serviceVersions"), "B") == "v2");
}

KJ_TEST("a socket can build exact child calls without an HTTP descriptor or a JSON reader") {
  PackageModule modules[] = {
    packageModule("index.js", "esm", "export default {fetch() {return new Response('OK')}}")};
  PackageServer worker(modules, kj::str(""));
  auto slot = std::make_shared<Slot>();
  auto channels = kj::refcounted<Channels>(worker.state, worker.server, slot, "");
  {
    JsonDoc input(R"({"treeId":"t","invocationId":"i\"d","requiresChildSequence":true,)"
        R"("lease":{"expiresAtMonotonicMs":100.005000},"orderSequence":"18446744073709551614"})");
    auto raw = input.original.asPtr();
    KJ_EXPECT(ordinaryRoutes(input.get(), true).size() == 0);
    channels->document.origin = kj::heap<OrdinaryOrigin>(OrdinaryOrigin{
      ChannelParent::project(input.get(), raw, threaded::rawField({raw.begin(), raw.size()}, "lease"),
          encode(field(input.get(), "treeId")), encode(field(input.get(), "invocationId"))),
      kj::str("p"), kj::str("5")});
  }
  JsonDoc target(R"({"workerId":"a/w","versionId":"v1","contentHash":"h","definitionHash":"d"})");
  auto first = channels->envelope(target.get(), "say", false);
  KJ_EXPECT(first == R"({"workerId":"a/w","versionId":"v1","contentHash":"h","definitionHash":"d",)"
      R"("treeId":"t","parentInvocationId":"i\"d","callSequence":1,"orderSequence":"18446744073709551614",)"
      R"("sequenceMapSize":1,"expiresAtMonotonicMs":100.005000,"entrypoint":"say"})");
  auto asset = channels->envelope(target.get(), "", true);
  KJ_EXPECT(asset.contains("\"callSequence\":0,\"orderSequence\":0,\"sequenceMapSize\":0"));
  KJ_EXPECT(asset.contains("\"assets\":true"));
  auto second = channels->envelope(target.get(), "", false, kj::str("{\"objectId\":\"id\"}"));
  KJ_EXPECT(second.contains("\"callSequence\":2") && second.contains("\"durableObject\":{\"objectId\":\"id\"}"));
  KJ_EXPECT(channels->document.arena.get() == nullptr && channels->document.original.size() == 0);
}

KJ_TEST("an ordinary target belongs to its copy and service pins remain per invocation") {
  auto describe = [](kj::StringPtr hash, kj::StringPtr version, kj::StringPtr space) {
    return kj::str(R"({"workerId":"a/w","versionId":"v1","contentHash":")", hash,
        R"(","definitionHash":"definition","processId":"p","processGeneration":"251",)"
        R"("treeId":"t","invocationId":"request","requiresChildSequence":true,)"
        R"("orderSequence":"18446744073709551614","lease":{"expiresAtMonotonicMs":90.450000,)"
        R"("remainingSubrequests":50},"rootSelection":{"serviceVersions":{"svc":{"versionId":")",
        version, R"("}},"durableObjectBindings":{"obj":{"namespaceId":")",
        space, R"("}}},"rootPlan":{"versionFingerprint":"base"}})");
  };
  JsonDoc first(describe("abc", "one", "same-space"));
  JsonDoc second(describe("abc", "two", "same-space"));
  JsonDoc other(describe("abc", "one", "other-space"));
  JsonDoc partial(describe("different", "one", "same-space"));
  capnp::MallocMessageBuilder storage;
  auto target = ordinaryTarget(storage.getOrphanage(), first.get());
  KJ_EXPECT(matchesTarget(second.get(), target.getReader()));
  KJ_EXPECT(!matchesTarget(partial.get(), target.getReader()));
  KJ_EXPECT(ordinaryRouteKey(first.get()) == ordinaryRouteKey(second.get()));
  KJ_EXPECT(ordinaryRouteKey(first.get()) != ordinaryRouteKey(other.get()));
  auto dynamic = ordinaryRoutes(second.get(), true);
  KJ_EXPECT(!dynamic.contains("same-space") && !dynamic.contains("definition") &&
      !dynamic.contains("abc") && !dynamic.contains("a/w") && !dynamic.contains("remainingSubrequests"));
  JsonDoc projected(dynamic);
  KJ_EXPECT(text(field(field(field(projected.get(), "rootSelection"), "serviceVersions"), "svc"),
      "versionId") == "two");
  KJ_EXPECT(!dynamic.contains("processGeneration") && !dynamic.contains("requiresChildSequence"));
  KJ_EXPECT(!dynamic.contains("90.450000") && !dynamic.contains("18446744073709551614"));
  JsonDoc fallback(ordinaryRoutes(partial.get(), false));
  KJ_EXPECT(text(fallback.get(), "contentHash") == "different");
}

KJ_TEST("a warm registered HTTP open proceeds while maintenance holds the ordinary directory") {
  LogFlushReviewFixture f("test/local-open");
  auto& server = *f.serverStorage;
  auto& state = *f.stateStorage;
  f.runSync(1, "load", "load");
  KJ_REQUIRE(f.owner->resident != nullptr);
  const auto instance = f.owner->resident->instance;
  const auto previous = f.owner->assigned;
  f.owner->busyPermille = ThreadedServer::ORDINARY_GROW_PERMILLE - 1;
  auto open = [&](uint64_t sequence, kj::StringPtr id) {
    auto request = KJ_ASSERT_NONNULL(f.session).openRequest();
    auto attempt = request.initAttempt();
    f.endpoint.write(attempt.initEndpoint());
    attempt.setSequence(sequence);
    attempt.setInvocationId(id);
    request.setCfBlobJson(f.describe(id));
    request.setResidentInstance(instance);
    request.setIngressHttp(true);
    request.setLease(kj::heap<LogFlushReviewFixture::ControllableLease>(
        kj::Promise<void>(kj::NEVER_DONE).fork()));
    server.ordinaryRssSampledAt = nowNs();
    return state.io.provider->getTimer().timeoutAfter(5 * kj::SECONDS, request.send())
        .wait(state.io.waitScope);
  };

  std::promise<void> locked, release;
  auto holder = std::async(std::launch::async, [&, done = release.get_future()] {
    std::lock_guard lock(server.registryMutex);
    locked.set_value();
    // Bound a regression that would otherwise deadlock the test's event loop.
    return done.wait_for(std::chrono::seconds(5)) == std::future_status::ready;
  });
  {
    KJ_DEFER(release.set_value());
    locked.get_future().get();
    auto reply = open(2, "warm");
    KJ_REQUIRE(reply.getResult().isPrepared());
    auto grant = reply.getResult().getPrepared();
    KJ_EXPECT(grant.hasHttp() && grant.getResidentInstance() == instance);
    KJ_EXPECT(f.owner->assigned > previous);
  }
  KJ_REQUIRE(holder.get());
  const auto last = f.owner->assigned;
  f.owner->detaching = true;
  auto refused = open(3, "retired");
  KJ_REQUIRE(refused.getResult().isRefused());
  KJ_EXPECT(refused.getResult().getRefused().getReason() == threaded::rpc::NativeExecutionRefusal::FENCED);
  KJ_EXPECT(f.owner->assigned == last);
}

KJ_TEST("a confirmed ordinary copy accepts a reference and fences retired and different versions") {
  LogFlushReviewFixture f("test/resident");
  auto& state = *f.stateStorage;
  auto& wait = state.io.waitScope;
  auto& timer = state.io.provider->getTimer();
  auto send = [&](uint64_t sequence, kj::StringPtr id, kj::StringPtr body, uint64_t instance) {
    auto request = KJ_ASSERT_NONNULL(f.session).openRequest();
    auto attempt = request.initAttempt();
    f.endpoint.write(attempt.initEndpoint());
    attempt.setSequence(sequence);
    attempt.setInvocationId(id);
    request.setCfBlobJson(body);
    request.setResidentInstance(instance);
    return timer.timeoutAfter(5 * kj::SECONDS, request.send()).wait(wait);
  };
  auto compact = [&](kj::StringPtr id, kj::StringPtr revision) {
    return kj::str(R"({"workerId":"test/resident","versionId":"v1","format":"v2",)"
        R"("definitionHash":")", f.packageHash, R"(","contentHash":")", f.packageHash,
        R"(","processId":"p0","processGeneration":1,"invocationId":")", id,
        R"(","treeId":"new-tree","orderSequence":4,"lease":{"expiresAtMonotonicMs":)",
        nowNs() / 1'000'000 + 30'000, R"(},"rootPlan":{"versionFingerprint":")", revision,
        R"("},"rootSelection":{"kind":"plain","dispatchChecked":true,"durableObjectBindings":[]},)"
        R"("nativeNamespaces":[]})");
  };
  auto fenced = [&](uint64_t sequence, uint64_t instance, kj::StringPtr revision) {
    auto reply = send(sequence, "miss", compact("miss", revision), instance);
    KJ_REQUIRE(reply.getResult().isRefused());
    KJ_EXPECT(reply.getResult().getRefused().getReason() == threaded::rpc::NativeExecutionRefusal::FENCED);
  };
  fenced(1, 1, "definition");
  KJ_REQUIRE(f.owner->resident == nullptr);
  f.runSync(2, "full", "load");
  auto instance = f.owner->resident->instance;
  KJ_REQUIRE(instance != 0);
  {
    auto reply = send(3, "confirm", f.describe("confirm"), 0);
    KJ_EXPECT(reply.getResult().getPrepared().getResidentInstance() == instance);
  }
  fenced(4, instance + 1, "definition");
  fenced(5, instance, "changed-environment");
  {
    auto reply = send(6, "warm", compact("warm", "definition"), instance);
    auto prepared = reply.getResult().getPrepared();
    KJ_REQUIRE(prepared.getResidentInstance() == instance);
    auto dispatcher = prepared.getDispatcher();
    auto svc = dispatcher.getHttpServiceRequest().send().wait(wait).getHttp();
    auto http = state.http.capnpToKj(kj::mv(svc));
    auto client = kj::newHttpClient(*http);
    auto req = client->request(kj::HttpMethod::GET, "http://test/sync?msg=resident",
        kj::HttpHeaders(*state.headers));
    auto resp = timer.timeoutAfter(5 * kj::SECONDS, kj::mv(req.response)).wait(wait);
    KJ_REQUIRE(resp.statusCode == 200 && resp.body->readAllText().wait(wait) == "done");
    KJ_EXPECT(f.owner->resident->instance == instance);
  }
  timer.timeoutAfter(5 * kj::SECONDS, state.whenLogFlushesIdle()).wait(wait);
  KJ_EXPECT(f.sourceService->hasMessage("warm", "resident"));
  f.owner->resident.reset();
  fenced(7, instance, "definition");
}

// Point 1: A stalled first POST must not expire a healthy neighbor queued alongside it,
// even when both invocations settle and the ordinary owner's idle linger + handoff window elapse.
KJ_TEST("stalledFirstPostDoesNotExpireHealthyNeighbor") {
  const char* prevLinger = ::getenv("COWORKERD_ORDINARY_COPY_LINGER_MS");
  kj::Maybe<kj::String> savedLinger =
      prevLinger ? kj::Maybe<kj::String>(kj::str(prevLinger)) : kj::none;
  KJ_SYSCALL(::setenv("COWORKERD_ORDINARY_COPY_LINGER_MS", "50", 1));
  KJ_DEFER({
    KJ_IF_SOME(old, savedLinger) {
      ::setenv("COWORKERD_ORDINARY_COPY_LINGER_MS", old.cStr(), 1);
    } else {
      ::unsetenv("COWORKERD_ORDINARY_COPY_LINGER_MS");
    }
  });

  auto src = LogFlushReviewFixture::workerSource();
  PackageModule modules[] = {packageModule("index.js", "esm", src)};
  auto package = makePackage(modules);

  ThreadState ioState;
  auto& wait = ioState.io.waitScope;
  auto& timer = ioState.io.provider->getTimer();
  LogFlushReviewFixture::LogService sourceService(*ioState.headers, timer,
      kj::str(R"({"workerId":"test/stalled-neighbor","versionId":"v1","contentHash":")",
          package.contentHash, R"(","source":)", jsonText(package.text), "}"));
  auto listener = ioState.io.provider->getNetwork().parseAddress("127.0.0.1", 0).wait(wait)->listen();
  kj::HttpServer sourceServer(timer, *ioState.headers, sourceService);
  auto listening = sourceServer.listenHttp(*listener).eagerlyEvaluate(nullptr);
  auto address = kj::str("127.0.0.1:", listener->getPort());

  ThreadedServer server{1, address.cStr(), "p0:1", -1, {}, {}, &initializeV8()};
  // A's timeout must outlast both idle linger (50 ms) and the owner handoff window.
  server.logFlushTimeout = ORDINARY_OWNER_HANDOFF_LIMIT + 250 * kj::MILLISECONDS;
  kj::AutoCloseFd managerWake(eventfd(0, EFD_CLOEXEC | EFD_NONBLOCK));
  KJ_REQUIRE(managerWake.get() >= 0);
  server.managerWake = managerWake.get();
  server.ready = true;
  server.ordinaryRssSampledAt = nowNs();
  server.ordinaryRssBytes = 1;

  auto describe = [&](kj::StringPtr invocationId) {
    return kj::str(R"({"workerId":"test/stalled-neighbor","versionId":"v1","format":"v2",)",
        R"("mainModule":"index.js","compatibilityDate":"2026-11-01","lease":{"expiresAtMonotonicMs":)",
        nowNs() / 1'000'000 + 30'000, R"(},"treeId":"log-review-tree","orderSequence":0,)",
        R"("dispatchReceipt":"0123456789abcdef0123456789abcdef",)",
        R"("definitionHash":")", package.contentHash, R"(","contentHash":")", package.contentHash,
        R"(","processId":"p0","processGeneration":1,"invocationId":")", invocationId,
        R"(","rootPlan":{"kind":"tenant","namespaces":[],"versionFingerprint":"definition"},)",
        R"("rootSelection":{"kind":"plain","dispatchChecked":true,"durableObjectBindings":[]},)",
        R"("nativeNamespaces":[]})");
  };

  JsonDoc seedDoc(describe("seed"));
  auto ownerItem = std::make_unique<ThreadedServer::OrdinaryOwner>(
      ordinaryRouteKey(seedDoc.get()) + "/1");
  ownerItem->published = true;
  ownerItem->executionOwner = ownerItem->instance = ownerItem->generation = 1;
  auto* owner = ownerItem.get();
  {
    std::lock_guard lock(server.registryMutex);
    auto key = ownerItem->key;
    server.ordinaryOwners.emplace(std::move(key), std::move(ownerItem));
  }
  const char* refusal = nullptr;
  KJ_REQUIRE(server.launchOrdinaryOwner(*owner, refusal), refusal);
  KJ_DEFER({
    if (owner->thread.joinable()) {
      {
        std::lock_guard lock(owner->mailboxMutex);
        owner->detaching = true;
      }
      server.wakeOwner(*owner);
      owner->thread.join();
    }
  });

  struct OwnerCall {
    kj::Own<kj::AsyncIoStream> stream;
    std::unique_ptr<capnp::TwoPartyVatNetwork> network;
    std::unique_ptr<capnp::RpcSystem<capnp::rpc::twoparty::VatId>> rpc;
    kj::Own<kj::HttpService> http;
    kj::Own<kj::HttpClient> client;
  };
  auto connectCall = [&](kj::StringPtr invocationId) {
    int pair[2];
    KJ_SYSCALL(socketpair(AF_UNIX, SOCK_STREAM | SOCK_CLOEXEC | SOCK_NONBLOCK, 0, pair));
    kj::AutoCloseFd clientFd(pair[0]);
    kj::AutoCloseFd serverFd(pair[1]);
    {
      std::lock_guard lock(owner->mailboxMutex);
      ++owner->inFlight;
      ++server.ordinaryDescriptorsReserved;
      owner->incoming.push_back(ThreadedServer::OrdinaryOwner::Call{kj::mv(serverFd)});
    }
    server.wakeOwner(*owner);
    auto stream = ioState.io.lowLevelProvider->wrapSocketFd(
        kj::mv(clientFd), kj::LowLevelAsyncIoProvider::ALREADY_NONBLOCK);
    auto network = std::make_unique<capnp::TwoPartyVatNetwork>(
        *stream, capnp::rpc::twoparty::Side::CLIENT);
    auto rpc = std::make_unique<capnp::RpcSystem<capnp::rpc::twoparty::VatId>>(
        capnp::makeRpcClient(*network));
    capnp::MallocMessageBuilder vatId;
    vatId.initRoot<capnp::rpc::twoparty::VatId>().setSide(capnp::rpc::twoparty::Side::SERVER);
    auto bootstrap = rpc->bootstrap(vatId.getRoot<capnp::rpc::twoparty::VatId>())
                         .castAs<threaded::rpc::Bootstrap>();
    auto start = bootstrap.startEventRequest();
    start.setCfBlobJson(describe(invocationId));
    auto dispatcher = timer.timeoutAfter(5 * kj::SECONDS, start.send()).wait(wait).getDispatcher();
    auto svc = timer.timeoutAfter(5 * kj::SECONDS, dispatcher.getHttpServiceRequest().send())
                   .wait(wait)
                   .getHttp();
    auto http = ioState.http.capnpToKj(kj::mv(svc));
    auto client = kj::newHttpClient(*http);
    return OwnerCall{kj::mv(stream), std::move(network), std::move(rpc), kj::mv(http), kj::mv(client)};
  };

  sourceService.postBehaviors.push_back(LogFlushReviewFixture::PostBehavior::HANG);
  sourceService.postBehaviors.push_back(LogFlushReviewFixture::PostBehavior::DELAY_OK);
  sourceService.defaultBehavior = LogFlushReviewFixture::PostBehavior::OK;

  // Dispatch two simultaneous invocations on the real ordinary owner thread, then settle both.
  auto firstPostArrived = sourceService.waitForNextPost();
  {
    auto callA = connectCall("neighbor-a");
    auto callB = connectCall("neighbor-b");
    auto reqA = callA.client->request(kj::HttpMethod::GET, "http://test/sync?msg=stalled-A",
        kj::HttpHeaders(*ioState.headers));
    timer.timeoutAfter(5 * kj::SECONDS, kj::mv(firstPostArrived)).wait(wait);
    auto reqB = callB.client->request(kj::HttpMethod::GET, "http://test/sync?msg=healthy-B",
        kj::HttpHeaders(*ioState.headers));
    auto respA = timer.timeoutAfter(5 * kj::SECONDS, kj::mv(reqA.response)).wait(wait);
    auto respB = timer.timeoutAfter(5 * kj::SECONDS, kj::mv(reqB.response)).wait(wait);
    KJ_REQUIRE(respA.statusCode == 200 && respB.statusCode == 200);
    KJ_REQUIRE(timer.timeoutAfter(5 * kj::SECONDS, respA.body->readAllText()).wait(wait) == "done");
    KJ_REQUIRE(timer.timeoutAfter(5 * kj::SECONDS, respB.body->readAllText()).wait(wait) == "done");
  }

  // Wait until both invocations have fully settled on the owner thread while POST #1 is still stalled.
  const auto settleDeadline = kj::systemPreciseMonotonicClock().now() + 5 * kj::SECONDS;
  for (;;) {
    bool settled = false;
    {
      std::lock_guard lock(owner->mailboxMutex);
      settled = owner->inFlight == 0;
    }
    if (settled) break;
    KJ_REQUIRE(kj::systemPreciseMonotonicClock().now() < settleDeadline,
        "invocations did not settle on ordinary owner");
    timer.afterDelay(5 * kj::MILLISECONDS).wait(wait);
  }
  KJ_REQUIRE(sourceService.startedPosts == 1 && server.pendingLogFlushes.load() == 2);
  // Even under reclaim, an owner with pending detached logs must not be retired mid-stall.
  KJ_EXPECT(!server.retireIdleOrdinaryOwners(),
      "retireIdleOrdinaryOwners must not detach an owner with pending log flushes");

  // Pump the HTTP server on this thread until the owner finishes A's timeout + B's POST and exits.
  const auto exitDeadline = kj::systemPreciseMonotonicClock().now() + 5 * kj::SECONDS;
  while (!owner->exited.load(std::memory_order_acquire)) {
    KJ_REQUIRE(kj::systemPreciseMonotonicClock().now() < exitDeadline,
        "ordinary owner did not retire after pending log flushes finished");
    timer.afterDelay(10 * kj::MILLISECONDS).wait(wait);
  }
  owner->thread.join();

  KJ_EXPECT(sourceService.startedPosts == 2,
      "second invocation must attempt its own /v1/log POST after the first stalls");
  KJ_EXPECT(!sourceService.hasMessage("neighbor-a", "stalled-A"));
  KJ_EXPECT(sourceService.hasMessage("neighbor-b", "healthy-B"),
      "healthy neighbor queued behind a stalled POST must still attempt delivery and succeed");
  KJ_EXPECT(server.logFlushFailures.load() == 1);
  KJ_EXPECT(server.logDroppedLines.load() == 1);
  KJ_EXPECT(owner->pendingLogFlushes.load() == 0 && server.pendingLogFlushes.load() == 0);
  KJ_REQUIRE(owner->resident != nullptr);
  {
    std::lock_guard lock(owner->resident->reservation->mutex);
    KJ_EXPECT(owner->resident->reservation->logs == 0);
  }
}

// Point 2: Lines arriving during an in-flight POST keep their original arrival deadline,
// both directly after POST #1 and when a neighbor stalls ahead of the re-queued line.
KJ_TEST("midFlushLineKeepsOriginalDeadline") {
  // Part 1: POST #1 completes just before expiry, then POST #2 hangs -> expires at original deadline.
  {
    LogFlushReviewFixture f("test/mid-flush-deadline");
    auto& state = *f.stateStorage;
    auto& wait = state.io.waitScope;
    auto& timer = state.io.provider->getTimer();
    auto& server = *f.serverStorage;
    server.logFlushTimeout = 300 * kj::MILLISECONDS;

    f.sourceService->postBehaviors.push_back(LogFlushReviewFixture::PostBehavior::HOLD_OK);
    f.sourceService->postBehaviors.push_back(LogFlushReviewFixture::PostBehavior::HANG);

    auto post1Arrived = f.sourceService->waitForNextPost();
    auto stream = f.openStream(1, "mid-flush-a", "first-line", "mid-line");
    timer.timeoutAfter(5 * kj::SECONDS, kj::mv(post1Arrived)).wait(wait);

    // Trigger second line while POST #1 is still in flight.
    stream.response.body = nullptr;
    stream.client = nullptr;
    stream.http = nullptr;
    stream.lease->fulfill();
    stream.dispatcher = nullptr;
    wait.poll();
    const auto midLineAt = kj::systemPreciseMonotonicClock().now();

    // Hold POST #1 until close to expiry, then complete it and hang POST #2.
    timer.afterDelay(210 * kj::MILLISECONDS).wait(wait);
    auto post2Arrived = f.sourceService->waitForNextPost();
    const auto post1CompletedAt = kj::systemPreciseMonotonicClock().now();
    f.sourceService->releaseNextPost();
    timer.timeoutAfter(5 * kj::SECONDS, kj::mv(post2Arrived)).wait(wait);

    timer.timeoutAfter(5 * kj::SECONDS, state.whenLogFlushesIdle()).wait(wait);
    const auto post2TimedOutAt = kj::systemPreciseMonotonicClock().now();
    timer.timeoutAfter(5 * kj::SECONDS, state.tasks.onEmpty()).wait(wait);

    KJ_EXPECT(f.sourceService->hasMessage("mid-flush-a", "first-line"));
    KJ_EXPECT(!f.sourceService->hasMessage("mid-flush-a", "mid-line"));
    KJ_EXPECT(server.logFlushFailures.load() == 1);
    KJ_EXPECT(server.logDroppedLines.load() == 1);
    KJ_EXPECT(post2TimedOutAt - post1CompletedAt < 200 * kj::MILLISECONDS,
        "mid-flush line must keep its original arrival deadline instead of restarting after POST #1");
    KJ_EXPECT(post2TimedOutAt >= midLineAt + 270 * kj::MILLISECONDS);
    KJ_EXPECT(f.reservedLogBytes() == 0);
  }

  // Part 2: A2 arrives during A1 -> neighbor B queues -> A1 succeeds -> B stalls past A2's original
  // deadline. A2 must expire and release its reservation at its original deadline while B is stalled,
  // rather than having its deadline extended past B's stall.
  {
    LogFlushReviewFixture f("test/mid-flush-neighbor");
    auto& state = *f.stateStorage;
    auto& wait = state.io.waitScope;
    auto& timer = state.io.provider->getTimer();
    auto& server = *f.serverStorage;
    server.logFlushTimeout = 300 * kj::MILLISECONDS;

    f.sourceService->postBehaviors.push_back(LogFlushReviewFixture::PostBehavior::HOLD_OK);
    f.sourceService->postBehaviors.push_back(LogFlushReviewFixture::PostBehavior::HANG);
    f.sourceService->postBehaviors.push_back(LogFlushReviewFixture::PostBehavior::HANG);

    auto post1Arrived = f.sourceService->waitForNextPost();
    auto streamA = f.openStream(2, "mid-flush-a2", "A1-ok", "A2-mid");
    timer.timeoutAfter(5 * kj::SECONDS, kj::mv(post1Arrived)).wait(wait);

    // A2 arrives while A1 is in flight, then neighbor B queues behind A1.
    streamA.response.body = nullptr;
    streamA.client = nullptr;
    streamA.http = nullptr;
    streamA.lease->fulfill();
    streamA.dispatcher = nullptr;
    wait.poll();
    const auto mid2At = kj::systemPreciseMonotonicClock().now();
    f.runSync(3, "mid-flush-b", "B-stalls");
    wait.poll();

    // Separate A2's expiry from B's timeout so we can observe the queue between them.
    KJ_REQUIRE(server.logAccepted.load() == 3 && state.pendingLogFlushes.size() == 1);
    timer.afterDelay(150 * kj::MILLISECONDS).wait(wait);
    auto bPostArrived = f.sourceService->waitForNextPost();
    const auto a1CompletedAt = kj::systemPreciseMonotonicClock().now();
    f.sourceService->releaseNextPost();
    timer.timeoutAfter(5 * kj::SECONDS, kj::mv(bPostArrived)).wait(wait);
    const uint64_t chargeWithA2AndB = f.reservedLogBytes();
    KJ_REQUIRE(chargeWithA2AndB > 0);

    KJ_REQUIRE(server.pendingLogFlushes.load() == 2 && state.pendingLogFlushes.size() == 1);
    timer.atTime(mid2At + 260 * kj::MILLISECONDS).wait(wait);
    KJ_EXPECT(f.reservedLogBytes() == chargeWithA2AndB,
        "A2 must remain fully charged until its arrival deadline");
    KJ_EXPECT(server.pendingLogFlushes.load() == 2 && state.pendingLogFlushes.size() == 1);
    KJ_EXPECT(server.logFlushFailures.load() == 0 && server.logDroppedLines.load() == 0);

    timer.atTime(mid2At + 360 * kj::MILLISECONDS).wait(wait);
    KJ_REQUIRE(f.sourceService->activePosts == 1 && state.logFlushRunning,
        "B's stalled POST should still be active");
    KJ_EXPECT(server.pendingLogFlushes.load() == 1 && f.reservedLogBytes() > 0);
    KJ_EXPECT(state.pendingLogFlushes.empty(), "the expired entry must stop retaining A's Channels");
    KJ_EXPECT(f.reservedLogBytes() < chargeWithA2AndB,
        "A2's reservation must be released at its original deadline even while B is stalled",
        f.reservedLogBytes(), chargeWithA2AndB);
    KJ_EXPECT(server.logFlushFailures.load() == 1,
        "A2 must expire at its original deadline while B is stalled");

    timer.timeoutAfter(5 * kj::SECONDS, state.whenLogFlushesIdle()).wait(wait);
    const auto allIdleAt = kj::systemPreciseMonotonicClock().now();
    timer.timeoutAfter(5 * kj::SECONDS, state.tasks.onEmpty()).wait(wait);

    KJ_EXPECT(f.sourceService->startedPosts == 2,
        "expired A2 must not start a delayed POST after B finishes stalling",
        f.sourceService->startedPosts);
    KJ_EXPECT(allIdleAt - a1CompletedAt < 450 * kj::MILLISECONDS,
        "A2's deadline must not be extended past B's stall");
    KJ_EXPECT(f.sourceService->hasMessage("mid-flush-a2", "A1-ok"));
    KJ_EXPECT(!f.sourceService->hasMessage("mid-flush-a2", "A2-mid"));
    KJ_EXPECT(!f.sourceService->hasMessage("mid-flush-b", "B-stalls"));
    KJ_EXPECT(server.logFlushFailures.load() == 2);
    KJ_EXPECT(server.logDroppedLines.load() == 2);
    KJ_EXPECT(f.reservedLogBytes() == 0);
  }
}

// Point 3: Failure (503) of an in-flight batch preserves newer queued lines for the same invocation.
KJ_TEST("failedBatchPreservesLaterLines") {
  LogFlushReviewFixture f("test/failed-batch-preserves");
  auto& state = *f.stateStorage;
  auto& wait = state.io.waitScope;
  auto& timer = state.io.provider->getTimer();
  auto& server = *f.serverStorage;

  f.sourceService->postBehaviors.push_back(LogFlushReviewFixture::PostBehavior::HOLD_503);
  f.sourceService->defaultBehavior = LogFlushReviewFixture::PostBehavior::OK;

  auto post1Arrived = f.sourceService->waitForNextPost();
  auto stream = f.openStream(1, "preserve-a", "failed-first", "preserved-second");
  timer.timeoutAfter(5 * kj::SECONDS, kj::mv(post1Arrived)).wait(wait);

  // Queue a second line on the same invocation while POST #1 is still in flight.
  stream.response.body = nullptr;
  stream.client = nullptr;
  stream.http = nullptr;
  stream.lease->fulfill();
  stream.dispatcher = nullptr;
  wait.poll();

  // Fail POST #1 with 503; the endpoint immediately recovers (200) for POST #2.
  f.sourceService->releaseNextPost();
  timer.timeoutAfter(5 * kj::SECONDS, state.whenLogFlushesIdle()).wait(wait);
  timer.timeoutAfter(5 * kj::SECONDS, state.tasks.onEmpty()).wait(wait);

  KJ_EXPECT(!f.sourceService->hasMessage("preserve-a", "failed-first"));
  KJ_EXPECT(f.sourceService->hasMessage("preserve-a", "preserved-second"),
      "newer queued lines must be preserved and delivered after an earlier batch gets 503");
  KJ_EXPECT(server.logFlushFailures.load() == 1);
  KJ_EXPECT(server.logDroppedLines.load() == 1);
  KJ_EXPECT(f.reservedLogBytes() == 0);
}

KJ_TEST("canceledLogFlushWaitersUnlinkBeforeIdle") {
  LogFlushReviewFixture f("test/log-idle-waits");
  auto& state = *f.stateStorage;
  auto& wait = state.io.waitScope;
  auto& timer = state.io.provider->getTimer();
  f.sourceService->postBehaviors.push_back(LogFlushReviewFixture::PostBehavior::HOLD_OK);
  auto arrived = f.sourceService->waitForNextPost();
  f.runSync(1, "idle-waits", "held");
  timer.timeoutAfter(5 * kj::SECONDS, kj::mv(arrived)).wait(wait);

  // Repeated mailbox wakeups win the owner's idle wait while the same POST is outstanding.
  for (uint i = 0; i < 128; ++i) {
    auto idle = state.whenLogFlushesIdle();
    KJ_REQUIRE(state.hasLogFlushWaiters());
    kj::Promise<void>(kj::READY_NOW).exclusiveJoin(kj::mv(idle)).wait(wait);
  }
  KJ_REQUIRE(state.hasPendingLogFlushes() && f.sourceService->activePosts == 1);
  KJ_EXPECT(!state.hasLogFlushWaiters(), "canceled waits must unlink before the queue drains");
  auto first = state.whenLogFlushesIdle();
  auto second = state.whenLogFlushesIdle();
  KJ_REQUIRE(!first.poll(wait) && !second.poll(wait));
  f.sourceService->releaseNextPost();
  timer.timeoutAfter(5 * kj::SECONDS, kj::mv(first)).wait(wait);
  timer.timeoutAfter(5 * kj::SECONDS, kj::mv(second)).wait(wait);
  KJ_EXPECT(!state.hasPendingLogFlushes() && !state.hasLogFlushWaiters());
}

KJ_TEST("ordinary lifecycle reuses only unchanged values and forgets an evicted row") {
  LifecycleRows<ResidentObservation> rows;
  ResidentObservation row{1, 1, false, true, {}};
  unsigned renders = 0;
  auto present = [&]() {
    std::string json;
    rows.append(json, 0, row, [&] {
      ++renders;
      return std::to_string(row.instance) + ":" + row.memory.json();
    });
    rows.finish(1);
    return json;
  };
  auto loading = present();
  KJ_EXPECT(present() == loading);
  KJ_EXPECT(renders == 1);
  row.complete = true;
  present();
  row.hasBackground = false;
  present();
  row.contexts = 0;
  present();
  KJ_EXPECT(renders == 4);
  row.memory.heapPhysical = 333;
  KJ_EXPECT(present().find("\"heapPhysicalBytes\":333") != std::string::npos);
  row.instance = 2;
  KJ_EXPECT(present().starts_with("2:"));
  KJ_EXPECT(renders == 6);
  rows.finish(0);
  present();
  KJ_EXPECT(renders == 7);

  LifecycleRows<OwnerObservation> copies;
  OwnerObservation first{1, 0, 0, 0, 1, 2, true, false};
  OwnerObservation second{2, 0, 0, 0, 0, 0, false, true};
  auto publish = [&] {
    std::string json;
    copies.append(json, 0, first, [&] { return first.json(); });
    copies.append(json, 1, second, [&] { return second.json(); });
    copies.finish(2);
    KJ_EXPECT(json == first.json() + "," + second.json());
  };
  publish();
  std::swap(first, second);
  publish();
  ++first.settled;
  ++second.retainedEndpoints;
  publish();
}

// Point 4: Planned rotation lifecycle drain accounting waits while detached log flushes remain pending,
// verifies distinct ordinary and durable publications, and never stamps a stale zero sample as fresh.
KJ_TEST("rotationWaitsForPendingLogs") {
  char pathTemplate[] = "/tmp/coworkerd-lifecycle-test-XXXXXX";
  int fd = ::mkstemp(pathTemplate);
  KJ_REQUIRE(fd >= 0);
  KJ_DEFER({
    ::unlink(pathTemplate);
    ::close(fd);
  });
  KJ_SYSCALL(::ftruncate(fd, off_t(LifecycleChannel::SIZE)));
  auto* mapped = static_cast<char*>(
      ::mmap(nullptr, LifecycleChannel::SIZE, PROT_READ | PROT_WRITE, MAP_SHARED, fd, 0));
  KJ_REQUIRE(mapped != MAP_FAILED);
  KJ_DEFER({ ::munmap(mapped, LifecycleChannel::SIZE); });
  memset(mapped, 0, 64);
  *reinterpret_cast<uint32_t*>(mapped + 8) = 0x434c5743;
  *reinterpret_cast<uint32_t*>(mapped + 12) = LifecycleChannel::CAPACITY;

  auto readDrainSnapshot = [&]() {
    struct DrainSnapshot {
      uint64_t drainSeq, observedNs, active, background, unknown;
      std::string json;
    };
    const auto slotIndex = __atomic_load_n(reinterpret_cast<uint64_t*>(mapped), __ATOMIC_ACQUIRE);
    std::string payload;
    if (slotIndex > 0) {
      const char* buf = mapped + 64 + (slotIndex % 2) * (16 + size_t(LifecycleChannel::CAPACITY));
      const auto len = __atomic_load_n(reinterpret_cast<const uint32_t*>(buf + 8), __ATOMIC_ACQUIRE);
      payload.assign(buf + 16, len);
    }
    return DrainSnapshot{
      __atomic_load_n(reinterpret_cast<uint64_t*>(mapped + 24), __ATOMIC_ACQUIRE),
      __atomic_load_n(reinterpret_cast<uint64_t*>(mapped + 32), __ATOMIC_ACQUIRE),
      __atomic_load_n(reinterpret_cast<uint64_t*>(mapped + 40), __ATOMIC_ACQUIRE),
      __atomic_load_n(reinterpret_cast<uint64_t*>(mapped + 48), __ATOMIC_ACQUIRE),
      __atomic_load_n(reinterpret_cast<uint64_t*>(mapped + 56), __ATOMIC_ACQUIRE),
      std::move(payload),
    };
  };

  int dupFd = ::dup(fd);
  KJ_REQUIRE(dupFd >= 0);
  const char* prevEnv = ::getenv("COWORKERD_LIFECYCLE_FD");
  kj::Maybe<kj::String> savedEnv = prevEnv ? kj::Maybe<kj::String>(kj::str(prevEnv)) : kj::none;
  auto fdStr = kj::str(dupFd);
  KJ_SYSCALL(::setenv("COWORKERD_LIFECYCLE_FD", fdStr.cStr(), 1));
  KJ_DEFER({
    KJ_IF_SOME(old, savedEnv) {
      ::setenv("COWORKERD_LIFECYCLE_FD", old.cStr(), 1);
    } else {
      ::unsetenv("COWORKERD_LIFECYCLE_FD");
    }
  });

  auto source = kj::str(LogFlushReviewFixture::workerSource(), R"JS(
    import { DurableObject } from 'cloudflare:workers';
    export class Store extends DurableObject {
      fetch() {
        this.ctx.waitUntil(scheduler.wait(250).then(() => console.log('after-response')));
        return new Response('answered');
      }
    }
  )JS");
  LogFlushReviewFixture f("test/rotation-waits", kj::str(""),
      kj::newInMemoryDirectory(kj::nullClock()), kj::mv(source));
  auto& state = *f.stateStorage;
  auto& wait = state.io.waitScope;
  auto& timer = state.io.provider->getTimer();
  auto& server = *f.serverStorage;

  // Warm the isolate so the stale-sample hook executes cleanly without cold compilation noise.
  f.runSync(1, "rot-warmup", "warmup");
  timer.timeoutAfter(5 * kj::SECONDS, state.whenLogFlushesIdle()).wait(wait);
  timer.timeoutAfter(5 * kj::SECONDS, state.tasks.onEmpty()).wait(wait);

  // Stale-sample race on ordinary maintainPass(): maintenance samples zero -> pauses -> invocation
  // logs and finishes with a held POST -> rotation starts at finishedAtNs -> maintenance resumes
  // and publishes. Its published timestamp must precede finishedAtNs (or report background > 0) so
  // the node's drain check (observedMs >= max(since, lastCallFinishedAt)) cannot falsely pass.
  uint64_t ordFinishedAtNs = 0;
  f.sourceService->postBehaviors.push_back(LogFlushReviewFixture::PostBehavior::HOLD_OK);
  server.beforeLifecyclePublishForTest = [&]() {
    auto postArrived = f.sourceService->waitForNextPost();
    f.runSync(2, "rot-ord", "ordinary-held-log");
    timer.timeoutAfter(5 * kj::SECONDS, kj::mv(postArrived)).wait(wait);
    wait.poll();
    KJ_REQUIRE(f.owner->inFlight == 0 && f.owner->resident->contexts.load() == 0);
    ordFinishedAtNs = nowNs();
  };
  const auto seqBeforeOrdRace = readDrainSnapshot().drainSeq;
  server.maintainPass();
  server.beforeLifecyclePublishForTest = kj::none;
  KJ_REQUIRE(ordFinishedAtNs > 0);
  auto raceOrd = readDrainSnapshot();
  KJ_EXPECT(raceOrd.drainSeq > seqBeforeOrdRace);
  KJ_EXPECT(raceOrd.json.find("\"ordinaryServer\":") != std::string::npos);
  KJ_EXPECT(!(raceOrd.observedNs >= ordFinishedAtNs &&
              raceOrd.active == 0 && raceOrd.background == 0 && raceOrd.unknown == 0),
      "paused ordinary maintenance pass must never publish stale zeros with a fresh timestamp");

  // Fresh ordinary and durable publications while the detached POST is still held must each
  // advance drainSequence, write their own server role JSON, and report background > 0.
  server.maintainPass();
  auto heldOrd = readDrainSnapshot();
  KJ_EXPECT(heldOrd.drainSeq > raceOrd.drainSeq);
  KJ_EXPECT(heldOrd.json.find("\"ordinaryServer\":") != std::string::npos);
  KJ_EXPECT(heldOrd.observedNs >= ordFinishedAtNs);
  KJ_EXPECT(heldOrd.active == 0 && heldOrd.unknown == 0 && heldOrd.background > 0,
      "ordinary lifecycle drain accounting must report detached pending log flushes");

  server.reportDurable(true);
  auto heldDur = readDrainSnapshot();
  KJ_EXPECT(heldDur.drainSeq > heldOrd.drainSeq,
      "durable lifecycle publication must advance drainSequence independently of ordinary");
  KJ_EXPECT(heldDur.json.find("\"durableServer\":") != std::string::npos,
      "durable lifecycle publication must write a durableServer snapshot");
  KJ_EXPECT(heldDur.observedNs >= ordFinishedAtNs);
  KJ_EXPECT(heldDur.active == 0 && heldDur.unknown == 0 && heldDur.background > 0,
      "durable lifecycle drain accounting must report detached pending log flushes");

  // Release the held POST -> both ordinary and durable publish fresh drained (0/0/0) snapshots.
  f.sourceService->releaseNextPost();
  timer.timeoutAfter(5 * kj::SECONDS, state.whenLogFlushesIdle()).wait(wait);
  timer.timeoutAfter(5 * kj::SECONDS, state.tasks.onEmpty()).wait(wait);

  server.maintainPass();
  auto drainedOrd = readDrainSnapshot();
  KJ_EXPECT(drainedOrd.drainSeq > heldDur.drainSeq);
  KJ_EXPECT(drainedOrd.json.find("\"ordinaryServer\":") != std::string::npos);
  KJ_EXPECT(drainedOrd.active == 0 && drainedOrd.background == 0 && drainedOrd.unknown == 0);

  server.reportDurable(true);
  auto drainedDur = readDrainSnapshot();
  KJ_EXPECT(drainedDur.drainSeq > drainedOrd.drainSeq);
  KJ_EXPECT(drainedDur.json.find("\"durableServer\":") != std::string::npos);
  KJ_EXPECT(drainedDur.active == 0 && drainedDur.background == 0 && drainedDur.unknown == 0);

  // Stale-sample race on durable reportDurable(true) as well.
  uint64_t durFinishedAtNs = 0;
  f.sourceService->postBehaviors.push_back(LogFlushReviewFixture::PostBehavior::HOLD_OK);
  server.beforeLifecyclePublishForTest = [&]() {
    auto postArrived = f.sourceService->waitForNextPost();
    f.runSync(3, "rot-dur", "durable-held-log");
    timer.timeoutAfter(5 * kj::SECONDS, kj::mv(postArrived)).wait(wait);
    wait.poll();
    KJ_REQUIRE(f.owner->inFlight == 0 && f.owner->resident->contexts.load() == 0);
    durFinishedAtNs = nowNs();
  };
  server.reportDurable(true);
  server.beforeLifecyclePublishForTest = kj::none;
  KJ_REQUIRE(durFinishedAtNs > 0);
  auto raceDur = readDrainSnapshot();
  KJ_EXPECT(raceDur.drainSeq > drainedDur.drainSeq);
  KJ_EXPECT(raceDur.json.find("\"durableServer\":") != std::string::npos);
  KJ_EXPECT(!(raceDur.observedNs >= durFinishedAtNs &&
              raceDur.active == 0 && raceDur.background == 0 && raceDur.unknown == 0),
      "paused durable report must never publish stale zeros with a fresh timestamp");

  f.sourceService->releaseNextPost();
  timer.timeoutAfter(5 * kj::SECONDS, state.whenLogFlushesIdle()).wait(wait);
  timer.timeoutAfter(5 * kj::SECONDS, state.tasks.onEmpty()).wait(wait);
  server.reportDurable(true);
  auto finalDur = readDrainSnapshot();
  KJ_EXPECT(finalDur.drainSeq > raceDur.drainSeq);
  KJ_EXPECT(finalDur.json.find("\"durableServer\":") != std::string::npos);
  KJ_EXPECT(finalDur.active == 0 && finalDur.background == 0 && finalDur.unknown == 0);
  KJ_EXPECT(f.sourceService->hasMessage("rot-ord", "ordinary-held-log"));
  KJ_EXPECT(f.sourceService->hasMessage("rot-dur", "durable-held-log"));

  // A shared durable call can answer before its waitUntil task writes the first line.
  state.durableHome = 1;
  auto home = std::make_unique<ThreadedServer::Thread>();
  kj::AutoCloseFd homeWake(home->wake);
  home->homeId = state.durableHome;
  home->home.emplace();
  server.durableHomes.emplace(state.durableHome, std::move(home));
  const auto namespaceId = digest("rotation-namespace"_kj.asBytes());
  const auto objectId = digest("rotation-object"_kj.asBytes());
  const ExecutionEndpoint endpoint{0, "fixture-epoch", 1, 1, 1, 1};
  threaded::rpc::NativeExecutionSession::Client session = kj::heap<RegisteredExecutionBootstrap>(
      server, state, nullptr, endpoint, std::make_shared<ExecutionAbort>());
  f.sourceService->postBehaviors.push_back(LogFlushReviewFixture::PostBehavior::HOLD_OK);
  auto postArrived = f.sourceService->waitForNextPost();
  {
    auto request = session.openRequest();
    auto attempt = request.initAttempt();
    endpoint.write(attempt.initEndpoint());
    attempt.setInvocationId("rot-background");
    attempt.setSequence(1);
    request.setCfBlobJson(kj::str(R"({"invocationId":"rot-background",)",
        R"("workerId":"test/rotation-waits","versionId":"v1","format":"v2","mainModule":"index.js",)",
        R"("compatibilityDate":"2026-11-01","memoryLimitMiB":128,"lease":{},"definitionHash":")",
        f.packageHash, R"(","processId":"p0","processGeneration":1,"contentHash":")",
        f.packageHash, R"(","rootPlan":{"kind":"tenant","versionFingerprint":"definition"},
        "rootSelection":{"dispatchChecked":true,"namespaceId":")", namespaceId.c_str(),
        R"(","objectId":")", objectId.c_str(), R"(","dataEpoch":"1"},
        "durableTestRoute":{"namespaceId":")", namespaceId.c_str(), R"(","objectId":")", objectId.c_str(),
        R"(","storageId":")", objectId.c_str(), R"(","uniqueKey":"coworkerd-do-root-v1-)",
        namespaceId.c_str(), R"(","generation":"1","dataEpoch":"1","shardEpoch":"1","openId":"1",
        "definition":"definition","className":"Store","invocationId":"rot-background",
        "expiresMonotonicNs":")", nowNs() + 5'000'000'000, "\"}}"));
    auto reply = timer.timeoutAfter(5 * kj::SECONDS, request.send().dropPipeline()).wait(wait);
    KJ_REQUIRE(reply.getResult().isPrepared());
    auto dispatcher = reply.getResult().getPrepared().getDispatcher();
    auto svc = dispatcher.getHttpServiceRequest().send().wait(wait).getHttp();
    auto http = state.http.capnpToKj(kj::mv(svc));
    auto client = kj::newHttpClient(*http);
    auto call = client->request(
        kj::HttpMethod::GET, "http://test/object", kj::HttpHeaders(*state.headers));
    auto response = timer.timeoutAfter(5 * kj::SECONDS, kj::mv(call.response)).wait(wait);
    KJ_REQUIRE(response.statusCode == 200);
    auto body = timer.timeoutAfter(5 * kj::SECONDS, response.body->readAllText()).wait(wait);
    KJ_REQUIRE(body == "answered");
  }
  wait.poll();
  KJ_REQUIRE(server.durableAdmission->state().active == 0 && server.durableHomeSessions.load() == 0);
  KJ_REQUIRE(server.durableRetainedAttemptBytes > 0 && !state.durableAttempts.empty());
  KJ_REQUIRE(server.pendingLogFlushes.load() == 0);
  server.reportDurable(true);
  auto detached = readDrainSnapshot();
  KJ_EXPECT(detached.drainSeq > finalDur.drainSeq && detached.active == 0 && detached.unknown == 0);
  KJ_EXPECT(detached.background == 1, "detached durable work can still log after the response");

  timer.timeoutAfter(5 * kj::SECONDS, kj::mv(postArrived)).wait(wait);
  wait.poll();
  KJ_REQUIRE(server.durableRetainedAttemptBytes == 0 && state.durableAttempts.empty());
  KJ_REQUIRE(server.pendingLogFlushes.load() == 1);
  server.reportDurable(true);
  auto posting = readDrainSnapshot();
  KJ_EXPECT(posting.drainSeq > detached.drainSeq && posting.background == 1);
  f.sourceService->releaseNextPost();
  timer.timeoutAfter(5 * kj::SECONDS, state.whenLogFlushesIdle()).wait(wait);
  server.reportDurable(true);
  auto finished = readDrainSnapshot();
  KJ_EXPECT(finished.drainSeq > posting.drainSeq && finished.background == 0);
  KJ_EXPECT(f.sourceService->hasMessage("rot-background", "after-response"));
}

// Once a log is queued, only its delivery envelope is retained. Enlarging an unrelated
// service binding must change neither the reservation nor the lifetime of the log post.
KJ_TEST("settledLogBacklogRetainsDescriptorCharge") {
  auto measure = [](kj::String extra) {
    LogFlushReviewFixture f("test/log-identity", kj::mv(extra));
    auto& state = *f.stateStorage;
    auto& wait = state.io.waitScope;
    auto& timer = state.io.provider->getTimer();
    auto& server = *f.serverStorage;
    f.sourceService->postBehaviors.push_back(LogFlushReviewFixture::PostBehavior::HOLD_OK);
    f.sourceService->defaultBehavior = LogFlushReviewFixture::PostBehavior::OK;

    auto arrived = f.sourceService->waitForNextPost();
    f.runSync(1, "desc-1", "a");
    timer.timeoutAfter(5 * kj::SECONDS, kj::mv(arrived)).wait(wait);
    f.runSync(2, "desc-2", "b");
    wait.poll();
    KJ_REQUIRE(f.owner->inFlight == 0 && f.owner->resident->contexts.load() == 0);
    KJ_EXPECT(server.pendingLogFlushes.load() == 2);
    const auto retained = f.reservedLogBytes();
    const auto before = server.resources->memoryReserved.load();
    auto url = "/v1/log?processId=p0&processGeneration=1"_kj;
    auto prefix = R"({"workerId":"test/log-identity","versionId":"v1","invocationId":"desc-1","lines":[)"_kj;
    auto row = consoleLogRow("log", "a");
    const auto perQueue = sizeof(InvocationLogFlush) + url.size() + prefix.size() + 2 +
        sizeof(kj::String) + row.size();
    KJ_EXPECT(retained == 2 * perQueue, retained, perQueue);

    f.sourceService->releaseNextPost();
    timer.timeoutAfter(5 * kj::SECONDS, state.whenLogFlushesIdle()).wait(wait);
    timer.timeoutAfter(5 * kj::SECONDS, state.tasks.onEmpty()).wait(wait);
    KJ_EXPECT(f.sourceService->hasMessage("desc-1", "a"));
    KJ_EXPECT(f.sourceService->hasMessage("desc-2", "b"));
    KJ_EXPECT(f.reservedLogBytes() == 0);
    KJ_EXPECT(before >= server.resources->memoryReserved.load() + retained);
    return retained;
  };
  auto small = measure(kj::str(""));
  auto large = measure(kj::str(R"("serviceVersions":{"binding":{"versionId":")",
      kj::repeat('x', 64 * 1024), R"("}},)"));
  KJ_EXPECT(small == large);
}

// Point 6: Serialized round-robin asserts max 1 active POST and exact sequence A1, B1, A2.
KJ_TEST("serializedRoundRobin") {
  LogFlushReviewFixture f("test/serialized-rr");
  auto& state = *f.stateStorage;
  auto& wait = state.io.waitScope;
  auto& timer = state.io.provider->getTimer();

  f.sourceService->postBehaviors.push_back(LogFlushReviewFixture::PostBehavior::HOLD_OK);
  f.sourceService->postBehaviors.push_back(LogFlushReviewFixture::PostBehavior::HOLD_OK);
  f.sourceService->defaultBehavior = LogFlushReviewFixture::PostBehavior::OK;

  auto post1Arrived = f.sourceService->waitForNextPost();
  auto streamA = f.openStream(1, "rr-a", "A1", "A2");
  timer.timeoutAfter(5 * kj::SECONDS, kj::mv(post1Arrived)).wait(wait);
  KJ_EXPECT(f.sourceService->activePosts == 1 && f.sourceService->maxActivePosts == 1);

  // While A1's POST is held in flight: B queues B1, then A queues A2.
  f.runSync(2, "rr-b", "B1");
  streamA.response.body = nullptr;
  streamA.client = nullptr;
  streamA.http = nullptr;
  streamA.lease->fulfill();
  streamA.dispatcher = nullptr;
  wait.poll();
  KJ_EXPECT(f.sourceService->activePosts == 1 && f.sourceService->maxActivePosts == 1);

  // Release A1 -> B1 must be the next POST (round-robin), still strictly one active POST.
  auto post2Arrived = f.sourceService->waitForNextPost();
  f.sourceService->releaseNextPost();
  timer.timeoutAfter(5 * kj::SECONDS, kj::mv(post2Arrived)).wait(wait);
  KJ_EXPECT(f.sourceService->activePosts == 1 && f.sourceService->maxActivePosts == 1);
  KJ_REQUIRE(f.sourceService->recorded.size() == 1);
  KJ_EXPECT(f.sourceService->recorded[0].message == "A1");

  // Release B1 -> A2 runs last.
  f.sourceService->releaseNextPost();
  timer.timeoutAfter(5 * kj::SECONDS, state.whenLogFlushesIdle()).wait(wait);
  timer.timeoutAfter(5 * kj::SECONDS, state.tasks.onEmpty()).wait(wait);

  KJ_EXPECT(f.sourceService->maxActivePosts == 1, "must keep at most one active /v1/log POST");
  KJ_REQUIRE(f.sourceService->recorded.size() == 3);
  KJ_EXPECT(f.sourceService->recorded[0].invocationId == "rr-a" &&
      f.sourceService->recorded[0].message == "A1");
  KJ_EXPECT(f.sourceService->recorded[1].invocationId == "rr-b" &&
      f.sourceService->recorded[1].message == "B1");
  KJ_EXPECT(f.sourceService->recorded[2].invocationId == "rr-a" &&
      f.sourceService->recorded[2].message == "A2");
  KJ_EXPECT(f.reservedLogBytes() == 0);
}

// Point 7: Per-batch reservation release occurs while Channels remains alive across BOTH overlapping
// and non-overlapping successful and failed batches.
KJ_TEST("releaseWhileChannelsAlive") {
  LogFlushReviewFixture f("test/release-while-alive");
  auto& state = *f.stateStorage;
  auto& wait = state.io.waitScope;
  auto& timer = state.io.provider->getTimer();
  auto& server = *f.serverStorage;

  f.sourceService->postBehaviors.push_back(LogFlushReviewFixture::PostBehavior::HOLD_OK);
  f.sourceService->postBehaviors.push_back(LogFlushReviewFixture::PostBehavior::HOLD_503);
  f.sourceService->postBehaviors.push_back(LogFlushReviewFixture::PostBehavior::HOLD_OK);
  f.sourceService->postBehaviors.push_back(LogFlushReviewFixture::PostBehavior::HOLD_503);

  // Keep the request open across all four batches. Returning a response closes the upload.
  auto feed = f.openFeed(1, "alive-1");
  auto writeLine = [&](kj::StringPtr line) {
    auto chunk = kj::str(line, "\n");
    timer.timeoutAfter(5 * kj::SECONDS, feed.body->write(chunk.asBytes())).wait(wait);
  };
  auto waitChargeAbove = [&](uint64_t floor) {
    const auto deadline = kj::systemPreciseMonotonicClock().now() + 5 * kj::SECONDS;
    while (f.reservedLogBytes() <= floor) {
      KJ_REQUIRE(kj::systemPreciseMonotonicClock().now() < deadline,
          "queued line did not increase reserved log bytes");
      timer.afterDelay(2 * kj::MILLISECONDS).wait(wait);
    }
    return f.reservedLogBytes();
  };

  // Batch 1 (serialized row plus its shared descriptor) held in flight as POST #1 (HOLD_OK).
  std::string big1(2048, 'A');
  auto post1Arrived = f.sourceService->waitForNextPost();
  writeLine(big1.c_str());
  timer.timeoutAfter(5 * kj::SECONDS, kj::mv(post1Arrived)).wait(wait);
  KJ_REQUIRE(f.owner->inFlight == 1 && f.owner->resident->contexts.load() == 1);
  const uint64_t chargeBatch1Only = f.reservedLogBytes();
  const auto rowBytes = consoleLogRow("log", big1.c_str()).size() + sizeof(kj::String);
  KJ_REQUIRE(chargeBatch1Only > rowBytes);

  // Queue overlapping Batch 2 (~2 KiB message) on the SAME live Channels while POST #1 is in flight.
  std::string big2(2048, 'B');
  writeLine(big2.c_str());
  const uint64_t chargeBatch1And2 = waitChargeAbove(chargeBatch1Only);
  // The first two lines have equal serialized sizes and share one descriptor.
  const auto bigRowCharge = chargeBatch1And2 - chargeBatch1Only;
  KJ_REQUIRE(bigRowCharge == rowBytes);

  // Complete POST #1 (200) while Batch 2 immediately starts POST #2 (HOLD_503).
  // Batch 1's flushed charge must be released immediately even though flushing stays true.
  auto post2Arrived = f.sourceService->waitForNextPost();
  f.sourceService->releaseNextPost();
  timer.timeoutAfter(5 * kj::SECONDS, kj::mv(post2Arrived)).wait(wait);
  KJ_REQUIRE(f.owner->inFlight == 1 && f.owner->resident->contexts.load() == 1);
  const uint64_t chargeAfterBatch1Ok = f.reservedLogBytes();
  KJ_EXPECT(chargeAfterBatch1Ok == chargeBatch1Only,
      "overlapping successful batch must release its own row charge while batch 2 is still in flight",
      chargeBatch1And2, chargeAfterBatch1Ok);

  // Queue overlapping Batch 3 (tiny message) while POST #2 (HOLD_503) is still in flight.
  writeLine("tiny-3");
  const uint64_t chargeBatch2And3 = waitChargeAbove(chargeAfterBatch1Ok);

  // Fail POST #2 (503) while Batch 3 immediately starts POST #3 (HOLD_OK).
  // Batch 2's failed charge must be released immediately even though flushing stays true.
  auto post3Arrived = f.sourceService->waitForNextPost();
  f.sourceService->releaseNextPost();
  timer.timeoutAfter(5 * kj::SECONDS, kj::mv(post3Arrived)).wait(wait);
  KJ_REQUIRE(f.owner->inFlight == 1 && f.owner->resident->contexts.load() == 1);
  const uint64_t chargeAfterBatch2Fail = f.reservedLogBytes();
  KJ_EXPECT(chargeAfterBatch2Fail + bigRowCharge == chargeBatch2And3,
      "overlapping failed batch must release its own row charge while batch 3 is still in flight",
      chargeBatch2And3, chargeAfterBatch2Fail);
  KJ_EXPECT(server.logFlushFailures.load() == 1 && server.logDroppedLines.load() == 1);

  // Complete Batch 3 (200, empty queue) -> full reservation drops to 0 while Channels stays alive.
  f.sourceService->releaseNextPost();
  timer.timeoutAfter(5 * kj::SECONDS, state.whenLogFlushesIdle()).wait(wait);
  KJ_REQUIRE(f.owner->inFlight == 1 && f.owner->resident->contexts.load() == 1,
      "Channels must still be alive after batch 3 completes");
  KJ_EXPECT(f.reservedLogBytes() == 0,
      "idle transition after successful batch must release remaining reservation while Channels is alive");

  // Standalone Batch 4 (503, empty queue) -> full reservation drops to 0 while Channels stays alive.
  auto post4Arrived = f.sourceService->waitForNextPost();
  writeLine("standalone-503");
  timer.timeoutAfter(5 * kj::SECONDS, kj::mv(post4Arrived)).wait(wait);
  KJ_REQUIRE(f.owner->inFlight == 1 && f.owner->resident->contexts.load() == 1);
  KJ_EXPECT(f.reservedLogBytes() > 0);
  f.sourceService->releaseNextPost();
  timer.timeoutAfter(5 * kj::SECONDS, state.whenLogFlushesIdle()).wait(wait);
  KJ_REQUIRE(f.owner->inFlight == 1 && f.owner->resident->contexts.load() == 1,
      "Channels must still be alive after standalone failed batch");
  KJ_EXPECT(f.reservedLogBytes() == 0,
      "idle transition after failed batch must release remaining reservation while Channels is alive");
  KJ_EXPECT(server.logFlushFailures.load() == 2 && server.logDroppedLines.load() == 2);
  KJ_EXPECT(f.sourceService->hasMessage("alive-1", "tiny-3"));

  // Close the request body and end the lease so the invocation settles cleanly.
  feed.body = nullptr;
  auto response = timer.timeoutAfter(5 * kj::SECONDS, kj::mv(feed.response)).wait(wait);
  KJ_REQUIRE(response.statusCode == 200);
  KJ_REQUIRE(timer.timeoutAfter(5 * kj::SECONDS, response.body->readAllText()).wait(wait) == "fed");
  response.body = nullptr;
  feed.client = nullptr;
  feed.http = nullptr;
  feed.dispatcher = nullptr;
  feed.lease->fulfill();
  timer.timeoutAfter(5 * kj::SECONDS, state.tasks.onEmpty()).wait(wait);
  KJ_EXPECT(f.owner->inFlight == 0);
  KJ_EXPECT(f.reservedLogBytes() == 0);
}

// Point 8: Teardown test verifies exact preconditions (1 active POST, 1 queued entry, 0 prior failures,
// both charges outstanding) before destroying ThreadState.
KJ_TEST("teardownOneActiveOneQueued") {
  std::unique_ptr<ThreadedServer> serverStorage;
  std::shared_ptr<ResourceReservation> reservation;
  {
    LogFlushReviewFixture f("test/teardown-precond");
    auto& state = *f.stateStorage;
    auto& wait = state.io.waitScope;
    auto& timer = state.io.provider->getTimer();
    auto& server = *f.serverStorage;

    f.sourceService->defaultBehavior = LogFlushReviewFixture::PostBehavior::HANG;
    auto firstInFlight = f.sourceService->waitForNextPost();
    f.runSync(1, "td-1", "line-one");
    timer.timeoutAfter(5 * kj::SECONDS, kj::mv(firstInFlight)).wait(wait);
    const uint64_t chargeAfterFirst = f.reservedLogBytes();
    KJ_REQUIRE(chargeAfterFirst > 0);

    f.runSync(2, "td-2", "line-two");
    wait.poll();
    const uint64_t chargeBeforeTeardown = f.reservedLogBytes();

    // Exact preconditions before ThreadState destruction:
    KJ_REQUIRE(f.sourceService->startedPosts == 1,
        "must have exactly one started POST before teardown", f.sourceService->startedPosts);
    KJ_REQUIRE(f.sourceService->activePosts == 1);
    KJ_REQUIRE(state.pendingLogFlushes.size() == 1,
        "must have exactly one queued entry behind the active POST", state.pendingLogFlushes.size());
    KJ_REQUIRE(server.logFlushFailures.load() == 0 && server.logDroppedLines.load() == 0,
        "must have zero prior failures before teardown");
    KJ_REQUIRE(chargeBeforeTeardown > chargeAfterFirst,
        "both active and queued charges must be outstanding before teardown",
        chargeBeforeTeardown, chargeAfterFirst);

    reservation = f.owner->resident->reservation;
    serverStorage = std::move(f.serverStorage);
    // Destroy session, HTTP server, and ThreadState while serverStorage remains alive.
    f.session = kj::none;
    f.listening = kj::READY_NOW;
    f.sourceServer.reset();
    f.listener = nullptr;
    f.sourceService.reset();
    f.stateStorage.reset();
  }

  KJ_EXPECT(serverStorage->logFlushFailures.load() == 2);
  KJ_EXPECT(serverStorage->logDroppedLines.load() == 2);
  KJ_EXPECT(serverStorage->logDroppedBytes.load() > 0);
  {
    std::lock_guard lock(reservation->mutex);
    KJ_EXPECT(reservation->logs == 0);
  }
}

}  // namespace
}  // namespace workerd
