// Copyright (c) 2026 Cloudflare, Inc.
// Licensed under the Apache 2.0 license found in the LICENSE file or at:
//     https://opensource.org/licenses/Apache-2.0

#include "worker-entrypoint.h"

#include <workerd/io/bench.capnp.h>
#include <workerd/io/legacy-hibernation-manager.h>
#include <workerd/io/web-socket-events.h>
#include <workerd/jsg/coworkerd-rpc-code.h>
#include <workerd/jsg/util.h>
#include <workerd/tests/test-fixture.h>
#include <workerd/util/exception.h>

#include <kj/async-io.h>
#include <kj/compat/http.h>
#include <kj/sticky-flag.h>
#include <kj/test.h>
#include <kj/thread.h>
#include <kj/timer.h>

#include <atomic>
#include <chrono>
#include <thread>

namespace workerd {
namespace {

class FailingIoChannelFactory final: public TestFixture::DummyIoChannelFactory {
 public:
  FailingIoChannelFactory(TimerChannel& timer): DummyIoChannelFactory(timer) {}

  kj::Own<WorkerInterface> startSubrequest(uint channel, SubrequestMetadata metadata) override {
    return WorkerInterface::fromException(KJ_EXCEPTION(FAILED, "connect failed"));
  }
};

class ThrowingIoChannelFactory final: public TestFixture::DummyIoChannelFactory {
 public:
  ThrowingIoChannelFactory(TimerChannel& timer): DummyIoChannelFactory(timer) {}

  kj::Own<WorkerInterface> startSubrequest(uint channel, SubrequestMetadata metadata) override {
    kj::throwException(KJ_EXCEPTION(FAILED, "channel creation failed"));
  }
};

class RejectingTimerChannel final: public TimerChannel {
 public:
  void syncTime() override {}

  kj::Date now(kj::Maybe<kj::Date>) override {
    return kj::UNIX_EPOCH;
  }

  kj::Promise<void> atTime(kj::Date) override {
    return KJ_EXCEPTION(FAILED, "alarm scheduling failed");
  }

  kj::Promise<void> afterLimitTimeout(kj::Duration) override {
    return kj::NEVER_DONE;
  }
};

class TestConnectResponse final: public kj::HttpService::ConnectResponse {
 public:
  void accept(uint statusCode, kj::StringPtr statusText, const kj::HttpHeaders& headers) override {
    KJ_FAIL_ASSERT("connect unexpectedly succeeded");
  }

  kj::Own<kj::AsyncOutputStream> reject(uint statusCode,
      kj::StringPtr statusText,
      const kj::HttpHeaders& headers,
      kj::Maybe<uint64_t> expectedBodySize) override {
    KJ_FAIL_ASSERT("connect unexpectedly returned an HTTP error");
  }
};

class ThrowingConnectResponse final: public kj::HttpService::ConnectResponse {
 public:
  void accept(uint statusCode, kj::StringPtr statusText, const kj::HttpHeaders& headers) override {
    KJ_FAIL_ASSERT("connect unexpectedly succeeded");
  }

  kj::Own<kj::AsyncOutputStream> reject(uint statusCode,
      kj::StringPtr statusText,
      const kj::HttpHeaders& headers,
      kj::Maybe<uint64_t> expectedBodySize) override {
    kj::throwException(KJ_EXCEPTION(FAILED, "connect rejection failed"));
  }
};

class TestResponse final: public kj::HttpService::Response {
 public:
  explicit TestResponse(kj::Own<kj::WebSocket> webSocket = {}): webSocket(kj::mv(webSocket)) {}

  kj::Own<kj::AsyncOutputStream> send(uint statusCode,
      kj::StringPtr statusText,
      const kj::HttpHeaders& headers,
      kj::Maybe<uint64_t> expectedBodySize) override {
    this->statusCode = statusCode;
    return kj::heap<kj::NullStream>();
  }

  kj::Own<kj::WebSocket> acceptWebSocket(const kj::HttpHeaders& headers) override {
    KJ_REQUIRE(webSocket.get() != nullptr, "request unexpectedly returned a WebSocket");
    statusCode = 101;
    return kj::mv(webSocket);
  }

  uint statusCode = 0;

 private:
  kj::Own<kj::WebSocket> webSocket;
};

// Actor scripts in these tests append to `globalThis.events` from their constructor and handler.
constexpr kj::StringPtr RECORDING_ACTOR_SOURCE = R"SCRIPT(
  import { DurableObject } from "cloudflare:workers";
  globalThis.events = "";
  export default class extends DurableObject {
    constructor(ctx, env) {
      super(ctx, env);
      globalThis.events += "constructor;";
    }
    async fetch() {
      globalThis.events += "fetch;";
      return new Response("OK");
    }
  }
)SCRIPT"_kj;

kj::String getJsEvents(jsg::Lock& js) {
  return js.withinHandleScope([&]() { return js.global().get(js, "events"_kj).toString(js); });
}

kj::String getJsEvents(TestFixture& fixture) {
  kj::String events;
  fixture.enterWorkerLock([&](Worker::Lock& lock) {
    jsg::Lock& js = lock;
    js.withinHandleScope([&]() {
      v8::Context::Scope contextScope(lock.getContext());
      events = getJsEvents(js);
    });
  });
  return events;
}

OutboundPolicyEnvironment outboundEnvironment(kj::StringPtr parameters) {
  return {Frankenvalue::fromJson(kj::str(parameters)),
    Frankenvalue::fromJson(
        kj::str(R"({"tenant":"customer","worker":"customer/api","version":"v7"})"))};
}

KJ_TEST("outbound fetch environments remain invocation-owned across overlapping handlers") {
  constexpr auto source = R"SCRIPT(
    import { WorkerEntrypoint } from "cloudflare:workers";
    globalThis.events = "";
    let ordinaryEnv;
    async function handle(request, env) {
      if (!env.customer) {
        ordinaryEnv = env;
        env.BASE = "binding";
        globalThis.events += "ordinary:" + ("customer" in env) + ";";
        return new Response("ordinary");
      }
      const before = env.customer + ":" + env.params.value;
      if (env.BASE !== "binding" || "customer" in ordinaryEnv) throw new Error("shared env changed");
      globalThis.events += "start:" + before + ";";
      await request.text();
      const after = env.customer + ":" + env.params.value;
      globalThis.events += "end:" + after + ";";
      if (before !== after) throw new Error("another invocation replaced the environment");
      env.params.value = "mutated";
      return new Response(after);
    }
    export default { fetch: handle };
    export class Policy extends WorkerEntrypoint {
      fetch(request) { return handle(request, this.env); }
    }
  )SCRIPT"_kj;

  for (bool reuseContext: {false, true}) {
    for (auto name: {"default"_kj, "Policy"_kj}) {
      KJ_CONTEXT(reuseContext, name);
      capnp::MallocMessageBuilder arena;
      auto flags = arena.initRoot<CompatibilityFlags>();
      flags.setReuseCtxAcrossNonclassEvents(reuseContext);
      TestFixture fixture({.featureFlags = flags.asReader(), .mainModuleSource = source});
      kj::HttpHeaderTable table;
      kj::HttpHeaders headers(table);
      kj::NullStream empty;
      auto ordinary = fixture.makeWorkerEntrypoint();
      TestResponse ordinaryResponse;
      ordinary->request(kj::HttpMethod::GET, "https://fixture/", headers, empty, ordinaryResponse)
          .wait(fixture.getWaitScope());
      KJ_REQUIRE(ordinaryResponse.statusCode == 200);
      KJ_EXPECT(getJsEvents(fixture) == "ordinary:false;");

      auto first = fixture.makeWorkerEntrypoint(
          outboundEnvironment(R"({"customer":"a","params":{"value":"A"}})"), kj::str(name));
      auto second = fixture.makeWorkerEntrypoint(
          outboundEnvironment(R"({"customer":"b","params":{"value":"B"}})"), kj::str(name));
      auto firstBody = kj::newOneWayPipe();
      auto secondBody = kj::newOneWayPipe();
      TestResponse firstResponse, secondResponse;
      headers.set(kj::HttpHeaderId::CONTENT_LENGTH, "1");
      auto firstCall = first
                           ->request(kj::HttpMethod::POST, "https://fixture/", headers,
                               *firstBody.in, firstResponse)
                           .eagerlyEvaluate(nullptr);
      auto secondCall = second
                            ->request(kj::HttpMethod::POST, "https://fixture/", headers,
                                *secondBody.in, secondResponse)
                            .eagerlyEvaluate(nullptr);
      fixture.pollEventLoop();
      auto started = getJsEvents(fixture);
      KJ_REQUIRE(started.contains("start:a:A;") && started.contains("start:b:B;"), started);
      KJ_EXPECT(!started.contains("end:"), started);

      auto overlappingOrdinary = fixture.makeWorkerEntrypoint();
      TestResponse overlappingResponse;
      kj::HttpHeaders ordinaryHeaders(table);
      overlappingOrdinary
          ->request(
              kj::HttpMethod::GET, "https://fixture/", ordinaryHeaders, empty, overlappingResponse)
          .wait(fixture.getWaitScope());
      KJ_EXPECT(overlappingResponse.statusCode == 200);
      KJ_EXPECT(getJsEvents(fixture).endsWith("ordinary:false;"));

      firstBody.out->write("x"_kj.asBytes()).wait(fixture.getWaitScope());
      firstBody.out = nullptr;
      firstCall.wait(fixture.getWaitScope());
      KJ_REQUIRE(firstResponse.statusCode == 200);
      KJ_EXPECT(!getJsEvents(fixture).contains("end:b:"));
      secondBody.out->write("y"_kj.asBytes()).wait(fixture.getWaitScope());
      secondBody.out = nullptr;
      secondCall.wait(fixture.getWaitScope());
      KJ_REQUIRE(secondResponse.statusCode == 200);
      auto completed = getJsEvents(fixture);
      KJ_EXPECT(completed.contains("end:a:A;") && completed.contains("end:b:B;"), completed);

      auto plain = fixture.makeWorkerEntrypoint();
      TestResponse plainResponse;
      headers.unset(kj::HttpHeaderId::CONTENT_LENGTH);
      plain->request(kj::HttpMethod::GET, "https://fixture/", headers, empty, plainResponse)
          .wait(fixture.getWaitScope());
      KJ_EXPECT(plainResponse.statusCode == 200);
      KJ_EXPECT(getJsEvents(fixture).endsWith("ordinary:false;"));

      // The target's ordinary binding survives; a policy cannot replace it.
      auto beforeRefusal = getJsEvents(fixture);
      auto collision = fixture.makeWorkerEntrypoint(
          outboundEnvironment(R"({"BASE":"replacement"})"), kj::str(name));
      TestResponse refused;
      {
        KJ_EXPECT_LOG(ERROR, "outbound environment collides with an existing binding");
        collision->request(kj::HttpMethod::GET, "https://fixture/", headers, empty, refused)
            .wait(fixture.getWaitScope());
      }
      KJ_EXPECT(refused.statusCode == 500);
      KJ_EXPECT(getJsEvents(fixture) == beforeRefusal);

      for (auto invalid: {"[]"_kj, "null"_kj, "{bad JSON}"_kj,
             R"({"COWORKERD_OUTBOUND_SOURCE":{"tenant":"forged"}})"_kj}) {
        auto invalidCall =
            fixture.makeWorkerEntrypoint(outboundEnvironment(invalid), kj::str(name));
        TestResponse invalidResponse;
        auto invoke = [&]() {
          invalidCall
              ->request(kj::HttpMethod::GET, "https://fixture/", headers, empty, invalidResponse)
              .wait(fixture.getWaitScope());
        };
        if (invalid == "{bad JSON}") {
          invoke();
        } else {
          KJ_EXPECT_LOG(ERROR,
              invalid.startsWith("{") ? "outbound parameters contain the reserved source binding"
                                      : "outbound environment must be an object");
          invoke();
        }
        KJ_EXPECT(invalidResponse.statusCode == 500);
        KJ_EXPECT(getJsEvents(fixture) == beforeRefusal);
      }
    }
  }
}

KJ_TEST("outbound environment refusal carries a native code distinct from handler errors") {
  TestFixture fixture({.mainModuleSource = R"SCRIPT(
    globalThis.events = "";
    export default {
      fetch(request, env) {
        if (!env.customer) { env.BASE = "binding"; return new Response("ordinary"); }
        globalThis.events += "handler;";
        throw Object.assign(new Error("OUTBOUND_UNAVAILABLE"), {code: "OUTBOUND_UNAVAILABLE"});
      }
    };
  )SCRIPT"_kj});
  kj::HttpHeaderTable table;
  kj::HttpHeaders headers(table);
  kj::NullStream empty;
  TestResponse ordinaryResponse;
  fixture.makeWorkerEntrypoint()
      ->request(kj::HttpMethod::GET, "https://fixture/", headers, empty, ordinaryResponse)
      .wait(fixture.getWaitScope());
  KJ_REQUIRE(ordinaryResponse.statusCode == 200);

  for (bool collision: {true, false}) {
    auto entrypoint = fixture.makeWorkerEntrypoint(
        outboundEnvironment(collision ? R"({"BASE":"replacement"})"_kj : R"({"customer":"a"})"_kj),
        kj::none, TestFixture::ExceptionMode::TUNNEL);
    TestResponse response;
    bool caught = false;
    auto invoke = [&]() {
      try {
        entrypoint->request(kj::HttpMethod::GET, "https://fixture/", headers, empty, response)
            .wait(fixture.getWaitScope());
      } catch (const kj::Exception& error) {
        caught = true;
        auto code = error.getDetail(jsg::COWORKERD_CODE_DETAIL_ID);
        if (collision) {
          KJ_EXPECT(kj::str(KJ_ASSERT_NONNULL(code).asChars()) == "OUTBOUND_UNAVAILABLE");
        } else {
          KJ_EXPECT(code == kj::none);
        }
      }
    };
    if (collision) {
      KJ_EXPECT_LOG(ERROR, "outbound environment collides with an existing binding");
      invoke();
    } else {
      invoke();
    }
    KJ_EXPECT(caught);
    KJ_EXPECT(getJsEvents(fixture) == (collision ? "" : "handler;"));
  }
}

// Records whether the claim follows delivery, and the script's events when the claim fires.
class RetryClaimObserver final: public RequestObserver {
 public:
  void delivered() override {
    ++deliveredCount;
  }

  void claimRetryTokenBeforeUserCode(IsRetryableHandler retryable) override {
    ++claimCount;
    KJ_EXPECT(deliveredCount == 1);
    retryableAtClaim = retryable;
    jsEventsAtClaim = getJsEvents(jsg::Lock::current());
    KJ_IF_SOME(e, rejection) {
      kj::throwException(e.clone());
    }
  }

  uint deliveredCount = 0;
  uint claimCount = 0;
  IsRetryableHandler retryableAtClaim = IsRetryableHandler::NO;
  kj::String jsEventsAtClaim;
  kj::Maybe<kj::Exception> rejection;
};

kj::Exception makeClaimRejection() {
  auto exception = KJ_EXCEPTION(FAILED, "claim rejected");
  exception.setDetail(jsg::ACTOR_RETRY_CLAIM_REJECTED_DETAIL_ID, kj::heapArray<kj::byte>(0));
  return exception;
}

kj::Exception makePredecessorRejection() {
  auto exception = KJ_EXCEPTION(DISCONNECTED, "request rejected before user code");
  jsg::markActorRequestNotDelivered(exception);
  exception.setDetail(jsg::ACTOR_PREDECESSOR_REJECTED_DETAIL_ID, kj::heapArray<kj::byte>(0));
  return exception;
}

class ThrowingResponse final: public kj::HttpService::Response {
 public:
  kj::Own<kj::AsyncOutputStream> send(uint statusCode,
      kj::StringPtr statusText,
      const kj::HttpHeaders& headers,
      kj::Maybe<uint64_t> expectedBodySize) override {
    kj::throwException(KJ_EXCEPTION(FAILED, "response send failed"));
  }

  kj::Own<kj::WebSocket> acceptWebSocket(const kj::HttpHeaders& headers) override {
    KJ_FAIL_ASSERT("request unexpectedly returned a WebSocket");
  }
};

// Wraps an accepted WebSocket and records its destruction.
class DestructionTrackingWebSocket final: public kj::WebSocket {
 public:
  DestructionTrackingWebSocket(kj::Own<kj::WebSocket> inner, bool& destroyed)
      : inner(kj::mv(inner)),
        destroyed(destroyed) {}

  ~DestructionTrackingWebSocket() noexcept(false) {
    destroyed = true;
  }

  kj::Promise<void> send(kj::ArrayPtr<const kj::byte> message) override {
    return inner->send(message);
  }
  kj::Promise<void> send(kj::ArrayPtr<const char> message) override {
    return inner->send(message);
  }
  kj::Promise<void> close(uint16_t code, kj::StringPtr reason) override {
    return inner->close(code, reason);
  }
  void disconnect() override {
    inner->disconnect();
  }
  void abort() override {
    inner->abort();
  }
  kj::Promise<void> whenAborted() override {
    return inner->whenAborted();
  }
  kj::Promise<Message> receive(size_t maxSize) override {
    return inner->receive(maxSize);
  }
  kj::Maybe<kj::Promise<void>> tryPumpFrom(kj::WebSocket& other) override {
    return inner->tryPumpFrom(other);
  }
  uint64_t sentByteCount() override {
    return inner->sentByteCount();
  }
  uint64_t receivedByteCount() override {
    return inner->receivedByteCount();
  }
  kj::Maybe<kj::String> getPreferredExtensions(ExtensionsContext context) override {
    return inner->getPreferredExtensions(context);
  }

 private:
  kj::Own<kj::WebSocket> inner;
  bool& destroyed;
};

// Fronts a WorkerEntrypoint with a real kj::HttpServer, so that the server's own check that an
// accepted WebSocket is destroyed before the request handler completes is exercised. Records the
// accepted WebSocket's destruction and the IoContext that accepted it.
class EntrypointHttpService final: public kj::HttpService {
 public:
  explicit EntrypointHttpService(TestFixture& fixture): fixture(fixture) {}

  kj::Promise<void> request(kj::HttpMethod method,
      kj::StringPtr url,
      const kj::HttpHeaders& headers,
      kj::AsyncInputStream& requestBody,
      Response& response) override {
    auto entrypoint = fixture.makeWorkerEntrypoint();
    auto wrapped = kj::heap<TrackingResponse>(*this, response);
    return entrypoint->request(method, url, headers, requestBody, *wrapped)
        .attach(kj::mv(entrypoint), kj::mv(wrapped));
  }

  kj::Promise<void> connect(kj::StringPtr host,
      const kj::HttpHeaders& headers,
      kj::AsyncIoStream& connection,
      ConnectResponse& response,
      kj::HttpConnectSettings settings) override {
    KJ_UNIMPLEMENTED();
  }

  // Set once acceptWebSocket() has been called; may be read from another thread.
  std::atomic<bool> accepted{false};
  bool webSocketDestroyed = false;
  kj::Maybe<kj::Own<IoContext::WeakRef>> acceptingContext;

 private:
  class TrackingResponse final: public kj::HttpService::Response {
   public:
    TrackingResponse(EntrypointHttpService& service, kj::HttpService::Response& inner)
        : service(service),
          inner(inner) {}

    kj::Own<kj::AsyncOutputStream> send(uint statusCode,
        kj::StringPtr statusText,
        const kj::HttpHeaders& headers,
        kj::Maybe<uint64_t> expectedBodySize) override {
      return inner.send(statusCode, statusText, headers, expectedBodySize);
    }

    kj::Own<kj::WebSocket> acceptWebSocket(const kj::HttpHeaders& headers) override {
      auto ws = kj::heap<DestructionTrackingWebSocket>(
          inner.acceptWebSocket(headers), service.webSocketDestroyed);
      service.acceptingContext = IoContext::current().getWeakRef();
      service.accepted.store(true, std::memory_order_release);
      // Lets the script observe the acceptance; see CpuLimitKillAfterWebSocketAccept.
      auto& js = jsg::Lock::current();
      js.global().set(js, "accepted"_kj, js.boolean(true));
      return ws;
    }

   private:
    EntrypointHttpService& service;
    kj::HttpService::Response& inner;
  };

  TestFixture& fixture;
};

// A kj::HttpServer serving EntrypointHttpService over an in-memory connection.
struct HttpServerHarness {
  kj::TimerImpl timer{kj::origin<kj::TimePoint>()};
  kj::HttpHeaderTable headerTable;
  EntrypointHttpService service;
  kj::HttpServer server;
  kj::TwoWayPipe pipe = kj::newTwoWayPipe();
  kj::Promise<void> listenTask;

  explicit HttpServerHarness(TestFixture& fixture)
      : service(fixture),
        server(timer, headerTable, service),
        listenTask(server.listenHttp(kj::mv(pipe.ends[0])).eagerlyEvaluate(nullptr)) {}

  void sendUpgrade(kj::WaitScope& ws) {
    static constexpr kj::StringPtr upgradeRequest =
        "GET / HTTP/1.1\r\n"
        "Host: example.com\r\n"
        "Connection: Upgrade\r\n"
        "Upgrade: websocket\r\n"
        "Sec-WebSocket-Key: AAAAAAAAAAAAAAAAAAAAAA==\r\n"
        "Sec-WebSocket-Version: 13\r\n"
        "\r\n"_kj;
    pipe.ends[1]->write(upgradeRequest.asBytes()).wait(ws);
  }
};

class FailingCustomEvent final: public WorkerInterface::CustomEvent {
 public:
  kj::Promise<Result> run(kj::Own<IoContext_IncomingRequest> incomingRequest,
      kj::Maybe<kj::StringPtr> entrypointName,
      kj::Maybe<Worker::VersionInfo> versionInfo,
      Frankenvalue props,
      kj::TaskSet& waitUntilTasks,
      bool isDynamicDispatch) override {
    incomingRequest->delivered();
    incomingRequest->drain(waitUntilTasks, kj::mv(incomingRequest));
    kj::throwException(KJ_EXCEPTION(FAILED, "custom event failed"));
  }

  kj::Promise<Result> sendRpc(capnp::HttpOverCapnpFactory& httpOverCapnpFactory,
      capnp::ByteStreamFactory& byteStreamFactory,
      FrankenvalueHandler& frankenvalueHandler,
      rpc::EventDispatcher::Client dispatcher) override {
    KJ_UNIMPLEMENTED();
  }

  kj::Promise<Result> notSupported() override {
    KJ_UNIMPLEMENTED();
  }

  uint16_t getType() override {
    return 123;
  }

  tracing::EventInfo getEventInfo() const override {
    return tracing::CustomEventInfo();
  }
};

KJ_TEST("outbound policy environments refuse every non-fetch event before execution") {
  TestFixture fixture({.mainModuleSource = R"SCRIPT(
    globalThis.events = "";
    export default {
      fetch() { globalThis.events += "fetch;"; return new Response("OK"); },
      scheduled() { globalThis.events += "scheduled;"; },
      test() { globalThis.events += "test;"; },
    };
  )SCRIPT"_kj});
  auto fresh = [&]() { return fixture.makeWorkerEntrypoint(outboundEnvironment("{}")); };
  auto& wait = fixture.getWaitScope();
  const auto error = "an outbound policy accepts only fetch events"_kj;
  KJ_EXPECT_THROW_MESSAGE(error, fresh()->prewarm("https://fixture/").wait(wait));
  KJ_EXPECT_THROW_MESSAGE(error, fresh()->runScheduled(kj::UNIX_EPOCH, "*").wait(wait));
  KJ_EXPECT_THROW_MESSAGE(error, fresh()->runAlarm(kj::UNIX_EPOCH, 0).wait(wait));
  KJ_EXPECT_THROW_MESSAGE(error, fresh()->abandonAlarm(kj::UNIX_EPOCH).wait(wait));
  KJ_EXPECT_THROW_MESSAGE(error, fresh()->test().wait(wait));
  KJ_EXPECT_THROW_MESSAGE(error, fresh()->customEvent(kj::heap<FailingCustomEvent>()).wait(wait));
  capnp::MallocMessageBuilder params, report;
  KJ_EXPECT_THROW_MESSAGE(error,
      fresh()
          ->bench(
              params.initRoot<bench::BenchParams>(), report.initRoot<bench::BenchReport::Group>())
          .wait(wait));
  kj::HttpHeaderTable table;
  kj::HttpHeaders headers(table);
  kj::NullStream stream;
  TestConnectResponse response;
  KJ_EXPECT_THROW_MESSAGE(
      error, fresh()->connect("fixture:443", headers, stream, response, {}).wait(wait));
  KJ_EXPECT(getJsEvents(fixture) == "");
}

class RecordingObserver final: public RequestObserver, public WorkerInterface {
 public:
  // Borrowed during the HTTP request only. The terminal task owns the IncomingRequest,
  // which in turn holds this observer, so the observer must not own the task.
  kj::Maybe<kj::Promise<void>&> endpointDestination;
  bool transferred = false;

  bool supportsOrdinaryWebSocket() const override {
    return endpointDestination != kj::none;
  }

  void takeOrdinaryWebSocket(kj::Promise<void> terminal) override {
    KJ_ASSERT(!transferred);
    KJ_ASSERT_NONNULL(endpointDestination) = terminal.eagerlyEvaluate(nullptr);
    transferred = true;
  }

  WorkerInterface& wrapWorkerInterface(WorkerInterface& worker) override {
    inner = worker;
    return *this;
  }

  void reportFailure(const kj::Exception& exception, FailureSource source) override {
    ++failureCount;
    if (outcome == kj::none) {
      outcome = outcomeFromException(exception, source);
    }
  }

  kj::Promise<void> request(kj::HttpMethod method,
      kj::StringPtr url,
      const kj::HttpHeaders& headers,
      kj::AsyncInputStream& requestBody,
      kj::HttpService::Response& response) override {
    try {
      co_await KJ_ASSERT_NONNULL(inner).request(method, url, headers, requestBody, response);
    } catch (...) {
      auto exception = kj::getCaughtExceptionAsKj();
      reportFailure(exception, FailureSource::OTHER);
      kj::throwException(kj::mv(exception));
    }
  }

  kj::Promise<void> connect(kj::StringPtr host,
      const kj::HttpHeaders& headers,
      kj::AsyncIoStream& connection,
      ConnectResponse& response,
      kj::HttpConnectSettings settings) override {
    KJ_UNIMPLEMENTED();
  }

  kj::Promise<void> prewarm(kj::StringPtr url) override {
    KJ_UNIMPLEMENTED();
  }

  kj::Promise<ScheduledResult> runScheduled(kj::Date scheduledTime, kj::StringPtr cron) override {
    KJ_UNIMPLEMENTED();
  }

  kj::Promise<AlarmResult> runAlarm(kj::Date scheduledTime, uint32_t retryCount) override {
    KJ_UNIMPLEMENTED();
  }

  kj::Promise<CustomEvent::Result> customEvent(kj::Own<CustomEvent> event) override {
    KJ_UNIMPLEMENTED();
  }

  kj::Maybe<kj::Own<WebSocketObserver>> tryCreateWebSocketObserver() override {
    // Coupling a locally accepted WebSocket asks for its observer while the request's IoContext is
    // current.
    coupledContext = IoContext::current();
    if (socketObserver.get() != nullptr) return kj::mv(socketObserver);
    return kj::none;
  }

  kj::Own<WebSocketObserver> socketObserver;
  kj::Maybe<EventOutcome> outcome;

  uint failureCount = 0;

  // Valid while the request or its transferred endpoint is pending.
  kj::Maybe<IoContext&> coupledContext;

 private:
  kj::Maybe<WorkerInterface&> inner;
};

TestFixture::SetupParams recordingActorParams(RetryClaimObserver& observer) {
  return {
    .mainModuleSource = RECORDING_ACTOR_SOURCE,
    .actorId = Worker::Actor::Id(kj::str("retry-claim-test")),
    .actorClassName = "default"_kj,
    .requestObserverFactory = kj::Function<kj::Own<RequestObserver>()>(
        [&observer]() -> kj::Own<RequestObserver> { return kj::addRef(observer); }),
  };
}

kj::Maybe<kj::Exception> sendFetch(TestFixture& fixture, TestResponse& response) {
  auto entrypoint = fixture.makeWorkerEntrypoint();
  kj::HttpHeaderTable headerTable;
  kj::HttpHeaders headers(headerTable);
  kj::NullStream requestBody;
  return kj::runCatchingExceptions([&]() {
    entrypoint->request(kj::HttpMethod::GET, "https://example.com", headers, requestBody, response)
        .wait(fixture.getWaitScope());
  });
}

// Accepts the server end of a WebSocketPair, records its error and close events, and returns the
// client end in a 101. With an X-Close header, the server end also starts closing immediately. A
// "throw" message makes its message listener throw. "throw-retryable" throws a retryable Error,
// which JSG converts to DISCONNECTED, and makes the close listener close the server end.
constexpr kj::StringPtr LOCAL_WEB_SOCKET_SOURCE = R"(
  globalThis.events = "";
  export default {
    fetch(request) {
      const [client, server] = Object.values(new WebSocketPair());
      server.accept();
      const closeBehavior = request.headers.get("X-Close-Behavior");
      if (closeBehavior === "throw") {
        globalThis.addEventListener("error", (event) => {
          if (event.error?.message === "close listener failed") {
            globalThis.events += "reported;";
            event.preventDefault();
          }
        });
      }
      let closeOnClose = false;
      server.addEventListener("error", () => {
        globalThis.events += "error;";
      });
      server.addEventListener("close", (event) => {
        globalThis.events += `close:${event.code}:${event.wasClean};`;
        if (closeOnClose) {
          server.close();
        } else if (closeBehavior === "reply") {
          server.close(event.code, event.reason);
        } else if (closeBehavior === "throw") {
          throw new Error("close listener failed");
        }
      });
      server.addEventListener("message", (event) => {
        if (event.data === "throw") {
          throw new Error("listener failed");
        } else if (event.data === "throw-retryable") {
          closeOnClose = true;
          const error = new Error("listener failed");
          error.retryable = true;
          throw error;
        } else if (event.data === "send") {
          server.send("pending");
        }
      });
      if (request.headers.get("X-Close") !== null) {
        server.close(1000, "done");
      }
      return new Response(null, { status: 101, webSocket: client });
    }
  };
)"_kj;

// The Worker's explicit close behavior, independent of automatic replies.
enum class WorkerClose { NONE, ON_ACCEPT, ON_CLOSE, THROW_ON_CLOSE };

// Whether the Worker runs statelessly or as a Durable Object, which has an output gate.
enum class WorkerHost { STATELESS, ACTOR };

// An upgrade request to LOCAL_WEB_SOCKET_SOURCE whose response accepts `transport`. The request
// is started and the event loop polled once on construction.
class LocalWebSocketRequest {
 public:
  explicit LocalWebSocketRequest(kj::Own<kj::WebSocket> transport,
      WorkerClose workerClose = WorkerClose::NONE,
      WorkerHost host = WorkerHost::STATELESS,
      kj::Maybe<CompatibilityFlags::Reader> featureFlags = kj::none)
      : fixture(TestFixture::SetupParams{
          .featureFlags = featureFlags,
          .mainModuleSource = LOCAL_WEB_SOCKET_SOURCE,
          .actorId = host == WorkerHost::ACTOR
              ? kj::Maybe<Worker::Actor::Id>(kj::str("local-web-socket-test"))
              : kj::none,
          .useRealTimers = false,
          .requestObserverFactory = kj::Function<kj::Own<RequestObserver>()>(
              [this]() -> kj::Own<RequestObserver> { return observer.addRef().toOwn(); }),
        }),
        entrypoint(fixture.makeWorkerEntrypoint()),
        headers(headerTable),
        response(kj::mv(transport)) {
    headers.setPtr(kj::HttpHeaderId::UPGRADE, "websocket");
    if (workerClose == WorkerClose::ON_ACCEPT) {
      headers.addPtrPtr("X-Close", "1");
    } else if (workerClose == WorkerClose::ON_CLOSE) {
      headers.addPtrPtr("X-Close-Behavior", "reply");
    } else if (workerClose == WorkerClose::THROW_ON_CLOSE) {
      headers.addPtrPtr("X-Close-Behavior", "throw");
    }
    request =
        entrypoint
            ->request(kj::HttpMethod::GET, "https://example.com", headers, requestBody, response)
            .eagerlyEvaluate(nullptr);
    fixture.pollEventLoop();
  }

  // Waits for the request to complete, then lets its wait-until tasks run.
  void finish() {
    request.wait(fixture.getWaitScope());
    fixture.pollEventLoop();
  }

  EventOutcome outcome() {
    return observer->outcome.orDefault(EventOutcome::OK);
  }

  kj::Rc<RecordingObserver> observer = kj::rc<RecordingObserver>();
  TestFixture fixture;
  kj::Own<WorkerInterface> entrypoint;
  kj::HttpHeaderTable headerTable;
  kj::HttpHeaders headers;
  kj::NullStream requestBody;
  TestResponse response;
  kj::Promise<void> request = nullptr;
};

constexpr kj::StringPtr FRAME_SOCKET_SOURCE = R"JS(
  import { AsyncLocalStorage } from "node:async_hooks";
  globalThis.events = "";
  const als = new AsyncLocalStorage();
  function observe(ws) {
    ws.addEventListener("error", () => { globalThis.events += "error:" + als.getStore() + ";"; });
    ws.addEventListener("close", e => { globalThis.events += e.code + ":" + als.getStore() + ";"; });
  }
  export default {
    fetch(request) {
      const [client, server] = Object.values(new WebSocketPair());
      als.run("accepted", () => server.accept());
      observe(server);
      const fail = data => { throw Object.assign(new Error("listener"), {
        retryable: data.endsWith("retryable")
      }); };
      const test = request.headers.get("X-Test");
      if (test === "framesUnbound") {
        // Keep both shells reachable but never accept the peer or return it.
        const [a, b] = Object.values(new WebSocketPair());
        a.accept();
        als.run("unbound", () => a.send("queued"));
        globalThis.unbound = [a, b];
        globalThis.events += "queued;";
      }
      if (test.startsWith("framesEarly")) {
        // No client message starts this pump. Binding happens after fetch returns.
        const first = () => server.send("first");
        if (test.endsWith("Plain")) first();
        else als.run("first-frame", first);
        if (test.startsWith("framesEarlyTwo")) {
          als.run("second-frame", () => server.send("second"));
        }
      }
      if (test.startsWith("frames-")) {
        // Construct the local pair in fetch, while the fixture still allows a deferred pair.
        // After the HTTP task returns the observer disables the upgrade destination.
        const [a, b] = Object.values(new WebSocketPair());
        const first = () => als.run("A", () => a.accept());
        const second = () => als.run("B", () => b.accept());
        if (test.startsWith("frames-AB")) { first(); second(); }
        else { second(); first(); }
        observe(a);
        a.addEventListener("message", () => fail(test));
        b.send("go");
      }
      server.addEventListener("message", ({ data }) => {
        if (data === "write") return server.send("plain");
        if (data === "write-scoped") return als.run("send-frame", () => server.send("scoped"));
        fail(data);
      });
      return new Response(null, { status: 101, webSocket: client });
    }
  };
)JS"_kj;

// This fixture deliberately destroys the entrypoint, response, headers and body at the end of
// its constructor. All further work must be owned by the endpoint or the fixture's drain tasks.
class DirectWebSocketRequest {
 public:
  explicit DirectWebSocketRequest(kj::Own<kj::WebSocket> transport,
      kj::StringPtr scenario,
      kj::Maybe<kj::Function<kj::Rc<IoChannelFactory>(TimerChannel&)>> channels = kj::none,
      kj::Own<WebSocketObserver> socketObserver = {})
      : fixture(TestFixture::SetupParams{
          .featureFlags = [this, scenario]() {
            auto flags = flagsMessage.initRoot<CompatibilityFlags>();
            flags.setEnableRequestSignal(true);
            flags.setNodeJsAls(scenario.startsWith("frames"));
            flags.setWebSocketAutoReplyToClose(true);
            flags.setHandleCrossRequestPromiseResolution(scenario == "wake");
            flags.setSpecCompliantDispatchExceptions(scenario == "report-disconnect");
            return flags.asReader();
          }(),
          .mainModuleSource = scenario.startsWith("frames") ? FRAME_SOCKET_SOURCE : R"JS(
            globalThis.events = "";
            export default {
              fetch(request, env, ctx) {
                const scenario = request.headers.get("X-Test");
                if (scenario === "console") console.log("fetch");
                const [client, server] = Object.values(new WebSocketPair());
                server.accept({allowHalfOpen: scenario === "async"});
                let resume;
                request.signal.addEventListener("abort", () => { globalThis.events += "abort;"; });
                server.addEventListener("error", () => { globalThis.events += "error;"; });
                server.addEventListener("message", event => {
                  if (scenario === "burst") {
                    globalThis.events += "start:" + server.bufferedAmount + ";";
                    if (event.data === "first") {
                      ctx.waitUntil(new Promise(done => { resume = done; })
                          .then(() => server.send("resumed")));
                      server.send("first");
                      const bytes = new Uint8Array([2, 3, 4]);
                      server.send(bytes.buffer);
                      bytes.fill(9);
                      Promise.resolve().then(() => {
                        server.send("last");
                        globalThis.events += "queued:" + server.bufferedAmount + ";";
                      });
                    } else {
                      server.send(event.data);
                      resume();
                    }
                    return;
                  }
                  if (event.data === "abort") {
                    globalThis.events += "message;";
                    ctx.abort(new Error("listener aborted its context"));
                    globalThis.events += "continued;";
                  }
                  if (event.data === "throw" || event.data === "retryable") {
                    const error = new Error("listener failed");
                    if (event.data === "retryable") error.retryable = true;
                    throw error;
                  }
                  Promise.resolve().then(() => {
                    if (scenario === "console") console.error(event.data);
                    server.send(event.data);
                  });
                });
                let firstClose = true;
                server.addEventListener("close", event => {
                  globalThis.events += "close:" + event.code + ";";
                  if (scenario.endsWith("-disconnect") && firstClose) {
                    firstClose = false;
                    throw new Error("disconnect listener failed");
                  }
                  if (scenario === "async") {
                    Promise.resolve().then(() => server.close(event.code, event.reason));
                  }
                });
                if (scenario === "welcome" || scenario === "early") server.send("welcome");
                if (scenario === "early" || scenario === "close") server.close(1000, "done");
                if (scenario === "wake") {
                  ctx.waitUntil(new Promise(resolve => { globalThis.wake = resolve; })
                      .then(value => server.send(value)));
                }
                if (scenario === "observe") {
                  globalThis.retainedSocket = server;
                  ctx.waitUntil(new Promise(resolve => { globalThis.finishWork = resolve; })
                      .then(() => {
                        const held = globalThis.retainedSocket;
                        if (held === server) globalThis.events += "drained:" + held.readyState + ";";
                      }));
                }
                if (scenario === "local") {
                  const [a, b] = Object.values(new WebSocketPair());
                  a.accept();
                  a.send("local");
                  b.addEventListener("message", e => { server.send(e.data); b.close(); });
                  b.accept();
                }
                return new Response(null, { status: 101, webSocket: client });
              }
            };
          )JS"_kj,
          .ioChannelFactory = kj::mv(channels),
          .requestObserverFactory = kj::Function<kj::Own<RequestObserver>()>(
              [this]() -> kj::Own<RequestObserver> { return observer.addRef().toOwn(); }),
        }) {
    auto entrypoint = fixture.makeWorkerEntrypoint();
    kj::HttpHeaderTable table;
    kj::HttpHeaders headers(table);
    headers.setPtr(kj::HttpHeaderId::UPGRADE, "websocket");
    headers.addPtrPtr("X-Test", scenario);
    kj::NullStream body;
    TestResponse response(kj::mv(transport));
    observer->socketObserver = kj::mv(socketObserver);
    observer->endpointDestination = endpoint;
    KJ_DEFER(observer->endpointDestination = kj::none);
    auto request =
        entrypoint->request(kj::HttpMethod::GET, "https://example.com", headers, body, response);
    auto& wait = fixture.getWaitScope();
    KJ_ASSERT(request.poll(wait), "the HTTP task still depends on the WebSocket");
    request.wait(wait);
    KJ_ASSERT(response.statusCode == 101);
    KJ_ASSERT(observer->transferred && observer->coupledContext != kj::none);
    KJ_ASSERT(!endpoint.poll(wait));
  }

  kj::Maybe<kj::Exception> settle() {
    auto& wait = fixture.getWaitScope();
    KJ_ASSERT(endpoint.poll(wait), "the WebSocket task did not finish");
    auto error = kj::runCatchingExceptions([&]() { endpoint.wait(wait); });
    fixture.pollEventLoop();
    return error;
  }

  capnp::MallocMessageBuilder flagsMessage;
  kj::Rc<RecordingObserver> observer = kj::rc<RecordingObserver>();
  TestFixture fixture;
  kj::Promise<void> endpoint = nullptr;
};

// A transport whose close() completes when the test settles `closeResult`. It can deliver one
// Close from the peer before waiting for further input.
class ControlledWebSocket final: public kj::WebSocket {
 public:
  explicit ControlledWebSocket(bool& destroyed, kj::Maybe<Close> peerClose = kj::none)
      : destroyed(destroyed),
        peerClose(kj::mv(peerClose)) {}
  ~ControlledWebSocket() noexcept(false) {
    destroyed = true;
  }

  kj::Promise<void> send(kj::ArrayPtr<const kj::byte> message) override {
    return kj::READY_NOW;
  }
  kj::Promise<void> send(kj::ArrayPtr<const char> message) override {
    if (blockWrite && ++writes > successfulWrites) {
      return writeResult.whenSignaled();
    }
    return kj::READY_NOW;
  }
  kj::Promise<void> close(uint16_t code, kj::StringPtr reason) override {
    return closeResult.whenSignaled();
  }
  void disconnect() override {}
  void abort() override {}
  kj::Promise<void> whenAborted() override {
    return kj::NEVER_DONE;
  }
  kj::Promise<Message> receive(size_t maxSize) override {
    KJ_IF_SOME(message, kj::mv(firstMessage)) {
      return kj::mv(message);
    }
    KJ_IF_SOME(close, peerClose) {
      Message message(kj::mv(close));
      peerClose = kj::none;
      return kj::mv(message);
    }
    return kj::NEVER_DONE;
  }
  uint64_t sentByteCount() override {
    return 0;
  }
  uint64_t receivedByteCount() override {
    return 0;
  }
  kj::Maybe<kj::String> getPreferredExtensions(ExtensionsContext ctx) override {
    return kj::none;
  }

  kj::StickyFlag closeResult;
  kj::StickyFlag writeResult;
  kj::Maybe<kj::Promise<Message>> firstMessage;
  bool blockWrite = false;
  uint successfulWrites = 0;
  uint writes = 0;

 private:
  bool& destroyed;
  kj::Maybe<Close> peerClose;
};

// A push transport that never starts a receive(). Close is deliberately blocked to exercise
// the handoff from a live subscription to the final writer.
class SubscribedWebSocket final: public WebSocketEvents {
 public:
  explicit SubscribedWebSocket(bool& destroyed): destroyed(destroyed) {}
  ~SubscribedWebSocket() noexcept(false) {
    KJ_EXPECT(active == kj::none);
    destroyed = true;
  }

  kj::Promise<void> subscribe(size_t, Listener listener, Abort& abort) override {
    return kj::newAdaptedPromise<void, Subscription>(*this, kj::mv(listener), abort);
  }
  void deliver(Message message) {
    auto& s = KJ_ASSERT_NONNULL(active);
    s.turn = s.listener(kj::mv(message)).then([&s](bool more) {
      if (!more && s.terminal.isWaiting()) s.terminal.fulfill();
    }, [&s](kj::Exception&& error) {
      if (s.terminal.isWaiting()) s.terminal.reject(kj::mv(error));
    }).eagerlyEvaluate(nullptr);
  }

  kj::Promise<Message> receive(size_t) override { KJ_FAIL_ASSERT("unexpected receive()"); }
  kj::Promise<void> send(kj::ArrayPtr<const kj::byte>) override { return kj::READY_NOW; }
  kj::Promise<void> send(kj::ArrayPtr<const char>) override {
    if (blockWrite && ++writes > successfulWrites) return writeResult.whenSignaled();
    return kj::READY_NOW;
  }
  kj::Promise<void> close(uint16_t, kj::StringPtr) override { return kj::NEVER_DONE; }
  void disconnect() override {}
  void abort() override {
    // The native inbox signals the end of a subscription as a disconnect, regardless of
    // why the local writer had to shut it down.
    KJ_IF_SOME(s, active) {
      if (s.terminal.isWaiting()) {
        s.terminal.reject(KJ_EXCEPTION(DISCONNECTED, "subscription ended"));
      }
    }
  }
  kj::Promise<void> whenAborted() override { return kj::NEVER_DONE; }
  uint64_t sentByteCount() override { return 0; }
  uint64_t receivedByteCount() override { return 0; }
  kj::Maybe<kj::String> getPreferredExtensions(ExtensionsContext) override { return kj::none; }

  kj::StickyFlag writeResult;
  bool blockWrite = false;
  uint successfulWrites = 0;
  uint writes = 0;

  bool listening() const { return active != kj::none; }

 private:
  struct Subscription {
    Subscription(kj::PromiseFulfiller<void>& terminal,
        SubscribedWebSocket& socket, Listener listener, Abort& abort)
        : terminal(terminal), socket(socket), listener(kj::mv(listener)), registration(abort, terminal) {
      socket.active = *this;
    }
    ~Subscription() noexcept(false) { socket.active = kj::none; }
    kj::PromiseFulfiller<void>& terminal;
    SubscribedWebSocket& socket;
    Listener listener;
    Abort::Registration registration;
    kj::Promise<void> turn = nullptr;
  };
  kj::Maybe<Subscription&> active;
  bool& destroyed;
};

// A Durable Object that accepts the server end of a WebSocketPair for hibernation, records close
// events, and echoes the Close.
constexpr kj::StringPtr HIBERNATABLE_WEB_SOCKET_SOURCE = R"SCRIPT(
  import { DurableObject } from "cloudflare:workers";
  globalThis.events = "";
  export default class extends DurableObject {
    fetch() {
      const [client, server] = Object.values(new WebSocketPair());
      this.ctx.acceptWebSocket(server);
      return new Response(null, { status: 101, webSocket: client });
    }
    webSocketClose(ws, code, reason, wasClean) {
      globalThis.events += `close:${code}:${wasClean};`;
      ws.close(code, reason);
    }
  }
)SCRIPT"_kj;

// Delivers hibernation events to the fixture's own actor, as production's loopback does.
class FixtureLoopback final: public Worker::Actor::Loopback, public kj::Refcounted {
 public:
  kj::Own<WorkerInterface> getWorker(IoChannelFactory::SubrequestMetadata metadata) override {
    return KJ_ASSERT_NONNULL(fixture).makeWorkerEntrypoint();
  }

  kj::Own<Worker::Actor::Loopback> addRef() override {
    return kj::addRef(*this);
  }

  kj::Maybe<TestFixture&> fixture;
};

KJ_TEST("actor fetch claims after construction and before the fetch handler") {
  auto observer = kj::refcounted<RetryClaimObserver>();
  TestFixture fixture(recordingActorParams(*observer));
  TestResponse response;

  KJ_EXPECT(sendFetch(fixture, response) == kj::none);

  KJ_EXPECT(response.statusCode == 200);
  KJ_EXPECT(observer->claimCount == 1);
  KJ_EXPECT(observer->retryableAtClaim == IsRetryableHandler::NO);
  KJ_EXPECT(observer->jsEventsAtClaim == "constructor;", observer->jsEventsAtClaim);
  KJ_EXPECT(getJsEvents(fixture) == "constructor;fetch;");
}

constexpr kj::StringPtr RETRYABLE_FETCH_ACTOR_SOURCE = R"SCRIPT(
  import { DurableObject } from "cloudflare:workers";
  import { retryable } from "cloudflare:durable-objects";
  class Actor extends DurableObject {
    static {
      retryable(this.prototype.fetch);
    }
    async fetch() {
      return new Response("OK");
    }
  }
  export default Actor;
)SCRIPT"_kj;

KJ_TEST("a retryable() fetch claims as retryable") {
  auto observer = kj::refcounted<RetryClaimObserver>();
  auto params = recordingActorParams(*observer);
  params.mainModuleSource = RETRYABLE_FETCH_ACTOR_SOURCE;
  TestFixture fixture(kj::mv(params));
  TestResponse response;

  KJ_EXPECT(sendFetch(fixture, response) == kj::none);

  KJ_EXPECT(response.statusCode == 200);
  KJ_EXPECT(observer->claimCount == 1);
  KJ_EXPECT(observer->retryableAtClaim == IsRetryableHandler::YES);
}

KJ_TEST("a rejected actor fetch claim runs the constructor but not the handler") {
  auto observer = kj::refcounted<RetryClaimObserver>();
  observer->rejection = makeClaimRejection();
  TestFixture fixture(recordingActorParams(*observer));
  TestResponse response;

  auto e = KJ_ASSERT_NONNULL(sendFetch(fixture, response));

  KJ_EXPECT(e.getDetail(jsg::ACTOR_RETRY_CLAIM_REJECTED_DETAIL_ID) != kj::none, e);
  KJ_EXPECT(response.statusCode == 0);
  KJ_EXPECT(observer->claimCount == 1);
  KJ_EXPECT(getJsEvents(fixture) == "constructor;");
}

KJ_TEST("a rejected actor fetch claim is not replaced by an output gate failure") {
  auto observer = kj::refcounted<RetryClaimObserver>();
  observer->rejection = makeClaimRejection();
  TestFixture fixture(recordingActorParams(*observer));
  auto gatePaf = kj::newPromiseAndFulfiller<void>();
  auto blocker = fixture.getActor().getOutputGate().lockWhile(kj::mv(gatePaf.promise), nullptr);
  TestResponse response;
  auto entrypoint = fixture.makeWorkerEntrypoint();
  kj::HttpHeaderTable headerTable;
  kj::HttpHeaders headers(headerTable);
  kj::NullStream requestBody;
  auto request =
      entrypoint->request(
                    kj::HttpMethod::GET, "https://example.com", headers, requestBody, response)
          .eagerlyEvaluate(nullptr);

  fixture.pollEventLoop();
  gatePaf.fulfiller->reject(KJ_EXCEPTION(OVERLOADED, "output gate failed"));

  auto e =
      KJ_ASSERT_NONNULL(kj::runCatchingExceptions([&]() { request.wait(fixture.getWaitScope()); }));
  KJ_EXPECT(e.getDetail(jsg::ACTOR_RETRY_CLAIM_REJECTED_DETAIL_ID) != kj::none, e);
  KJ_EXPECT_THROW_MESSAGE("output gate failed", blocker.wait(fixture.getWaitScope()));
}

KJ_TEST("actor fetch preserves not-delivered for a predecessor rejection") {
  // The caller retries a predecessor rejection against the replacement actor, but only while it is
  // marked not delivered. Failures after delivered() are otherwise marked delivered, so this one
  // must be exempt.
  auto observer = kj::refcounted<RetryClaimObserver>();
  observer->rejection = makePredecessorRejection();
  TestFixture fixture(recordingActorParams(*observer));
  TestResponse response;

  auto e = KJ_ASSERT_NONNULL(sendFetch(fixture, response));

  KJ_EXPECT(e.getType() == kj::Exception::Type::DISCONNECTED, e);
  KJ_EXPECT(e.getDetail(jsg::REQUEST_NOT_DELIVERED_TO_ACTOR_DETAIL_ID) != kj::none, e);
  KJ_EXPECT(e.getDetail(jsg::REQUEST_DELIVERED_TO_ACTOR_DETAIL_ID) == kj::none, e);
  KJ_EXPECT(e.getDetail(jsg::ACTOR_PREDECESSOR_REJECTED_DETAIL_ID) != kj::none, e);
  KJ_EXPECT(getJsEvents(fixture) == "constructor;");
}

KJ_TEST("actor fetch marks other not-delivered rejections from the claim as delivered") {
  // The predecessor exemption is keyed on its own detail. By the time of the claim the constructor
  // may have run, so any other not-delivered failure is marked delivered and not retried.
  auto observer = kj::refcounted<RetryClaimObserver>();
  auto rejection = KJ_EXCEPTION(DISCONNECTED, "request rejected");
  jsg::markActorRequestNotDelivered(rejection);
  observer->rejection = kj::mv(rejection);
  TestFixture fixture(recordingActorParams(*observer));
  TestResponse response;

  auto e = KJ_ASSERT_NONNULL(sendFetch(fixture, response));

  KJ_EXPECT(e.getDetail(jsg::REQUEST_NOT_DELIVERED_TO_ACTOR_DETAIL_ID) == kj::none, e);
  KJ_EXPECT(e.getDetail(jsg::REQUEST_DELIVERED_TO_ACTOR_DETAIL_ID) != kj::none, e);
}

KJ_TEST("actor fetch marks retryable failures of any type as delivered") {
  // A retryable failure that passes through the actor must not make its caller retry the actor.
  auto observer = kj::refcounted<RetryClaimObserver>();
  auto rejection = KJ_EXCEPTION(FAILED, "jsg.Error: retryable failure");
  jsg::markTransient(rejection);
  jsg::markActorRequestNotDelivered(rejection);
  observer->rejection = kj::mv(rejection);
  TestFixture fixture(recordingActorParams(*observer));
  TestResponse response;

  auto e = KJ_ASSERT_NONNULL(sendFetch(fixture, response));

  KJ_EXPECT(e.getType() == kj::Exception::Type::FAILED, e);
  KJ_EXPECT(jsg::isRetryable(e), e);
  KJ_EXPECT(e.getDetail(jsg::REQUEST_NOT_DELIVERED_TO_ACTOR_DETAIL_ID) == kj::none, e);
  KJ_EXPECT(e.getDetail(jsg::REQUEST_DELIVERED_TO_ACTOR_DETAIL_ID) != kj::none, e);
}

KJ_TEST("fetch claims once even without a fetch handler") {
  // The claim precedes the handler lookup, so a worker without a fetch handler still claims, once,
  // before the request fails.
  auto observer = kj::refcounted<RetryClaimObserver>();
  TestFixture fixture(TestFixture::SetupParams{
    .mainModuleSource = "export default {};"_kj,
    .requestObserverFactory = kj::Function<kj::Own<RequestObserver>()>(
        [&observer]() -> kj::Own<RequestObserver> { return kj::addRef(*observer); }),
  });
  TestResponse response;

  KJ_EXPECT(sendFetch(fixture, response) == kj::none);

  KJ_EXPECT(response.statusCode == 500);
  KJ_EXPECT(observer->claimCount == 1);
}

KJ_TEST("connect pass-through tags failures after delivery") {
  capnp::MallocMessageBuilder flagsMessage;
  auto flags = flagsMessage.initRoot<CompatibilityFlags>();
  flags.setConnectPassThrough(true);

  TestFixture fixture(TestFixture::SetupParams{
    .featureFlags = flags.asReader(),
    .useRealTimers = false,
    .ioChannelFactory = kj::Function<kj::Rc<IoChannelFactory>(TimerChannel&)>(
        [](TimerChannel& timer) -> kj::Rc<IoChannelFactory> {
    return kj::rc<FailingIoChannelFactory>(timer);
  }),
  });
  auto entrypoint = fixture.makeWorkerEntrypoint();
  kj::HttpHeaderTable headerTable;
  kj::HttpHeaders headers(headerTable);
  kj::NullStream connection;
  TestConnectResponse response;

  auto exception = kj::runCatchingExceptions([&]() {
    entrypoint->connect("example.com", headers, connection, response, {})
        .wait(fixture.getWaitScope());
  });

  auto& e = KJ_ASSERT_NONNULL(exception);
  KJ_EXPECT(e.getDescription().contains("connect failed"));
  KJ_EXPECT(e.getDetail(WORKER_REQUEST_DELIVERED_DETAIL_ID) != kj::none);
}

KJ_TEST("connect pass-through tags channel creation failures after delivery") {
  capnp::MallocMessageBuilder flagsMessage;
  auto flags = flagsMessage.initRoot<CompatibilityFlags>();
  flags.setConnectPassThrough(true);

  TestFixture fixture(TestFixture::SetupParams{
    .featureFlags = flags.asReader(),
    .useRealTimers = false,
    .ioChannelFactory = kj::Function<kj::Rc<IoChannelFactory>(TimerChannel&)>(
        [](TimerChannel& timer) -> kj::Rc<IoChannelFactory> {
    return kj::rc<ThrowingIoChannelFactory>(timer);
  }),
  });
  auto entrypoint = fixture.makeWorkerEntrypoint();
  kj::HttpHeaderTable headerTable;
  kj::HttpHeaders headers(headerTable);
  kj::NullStream connection;
  TestConnectResponse response;

  auto exception = kj::runCatchingExceptions([&]() {
    entrypoint->connect("example.com", headers, connection, response, {})
        .wait(fixture.getWaitScope());
  });

  auto& e = KJ_ASSERT_NONNULL(exception);
  KJ_EXPECT(e.getDescription().contains("channel creation failed"));
  KJ_EXPECT(e.getDetail(WORKER_REQUEST_DELIVERED_DETAIL_ID) != kj::none);
}

KJ_TEST("connect rejection failures stay tagged after delivery") {
  TestFixture fixture;
  auto entrypoint = fixture.makeWorkerEntrypoint();
  kj::HttpHeaderTable headerTable;
  kj::HttpHeaders headers(headerTable);
  kj::NullStream connection;
  ThrowingConnectResponse response;

  auto exception = kj::runCatchingExceptions([&]() {
    entrypoint->connect("example.com", headers, connection, response, {})
        .wait(fixture.getWaitScope());
  });

  auto& e = KJ_ASSERT_NONNULL(exception);
  KJ_EXPECT(e.getDescription().contains("connect rejection failed"));
  KJ_EXPECT(e.getDetail(WORKER_REQUEST_DELIVERED_DETAIL_ID) != kj::none);
}

// Fails an actor CONNECT with `gateFailure`. An output gate failure replaces the handler's, so it
// reaches the entrypoint's catch.
kj::Exception failActorConnectAtOutputGate(kj::Exception gateFailure) {
  TestFixture fixture(TestFixture::SetupParams{
    .mainModuleSource = RECORDING_ACTOR_SOURCE,
    .actorId = Worker::Actor::Id(kj::str("connect-test")),
    .actorClassName = "default"_kj,
  });
  auto gatePaf = kj::newPromiseAndFulfiller<void>();
  auto blocker = fixture.getActor().getOutputGate().lockWhile(kj::mv(gatePaf.promise), nullptr);
  auto entrypoint = fixture.makeWorkerEntrypoint();
  kj::HttpHeaderTable headerTable;
  kj::HttpHeaders headers(headerTable);
  kj::NullStream connection;
  TestConnectResponse response;
  auto connect = entrypoint->connect("example.com", headers, connection, response, {})
                     .eagerlyEvaluate(nullptr);

  fixture.pollEventLoop();
  gatePaf.fulfiller->reject(kj::mv(gateFailure));

  auto e =
      KJ_ASSERT_NONNULL(kj::runCatchingExceptions([&]() { connect.wait(fixture.getWaitScope()); }));
  KJ_EXPECT(kj::runCatchingExceptions([&]() { blocker.wait(fixture.getWaitScope()); }) != kj::none);
  return e;
}

KJ_TEST("actor connect marks a not-delivered disconnect as delivered") {
  auto gateFailure = KJ_EXCEPTION(DISCONNECTED, "output gate failed");
  jsg::markActorRequestNotDelivered(gateFailure);

  auto e = failActorConnectAtOutputGate(kj::mv(gateFailure));

  KJ_EXPECT(e.getDetail(jsg::REQUEST_NOT_DELIVERED_TO_ACTOR_DETAIL_ID) == kj::none, e);
  KJ_EXPECT(e.getDetail(jsg::REQUEST_DELIVERED_TO_ACTOR_DETAIL_ID) != kj::none, e);
}

KJ_TEST("actor connect marks retryable failures of any type as delivered") {
  auto gateFailure = KJ_EXCEPTION(FAILED, "output gate failed");
  jsg::markTransient(gateFailure);
  jsg::markActorRequestNotDelivered(gateFailure);

  auto e = failActorConnectAtOutputGate(kj::mv(gateFailure));

  KJ_EXPECT(e.getType() == kj::Exception::Type::FAILED, e);
  KJ_EXPECT(jsg::isRetryable(e), e);
  KJ_EXPECT(e.getDetail(jsg::REQUEST_NOT_DELIVERED_TO_ACTOR_DETAIL_ID) == kj::none, e);
  KJ_EXPECT(e.getDetail(jsg::REQUEST_DELIVERED_TO_ACTOR_DETAIL_ID) != kj::none, e);
}

KJ_TEST("actor connect preserves not-delivered for a predecessor rejection") {
  auto e = failActorConnectAtOutputGate(makePredecessorRejection());

  KJ_EXPECT(e.getDetail(jsg::REQUEST_NOT_DELIVERED_TO_ACTOR_DETAIL_ID) != kj::none, e);
  KJ_EXPECT(e.getDetail(jsg::REQUEST_DELIVERED_TO_ACTOR_DETAIL_ID) == kj::none, e);
  KJ_EXPECT(e.getDetail(jsg::ACTOR_PREDECESSOR_REJECTED_DETAIL_ID) != kj::none, e);
}

KJ_TEST("alarm scheduling tags failures after delivery") {
  RejectingTimerChannel timer;
  TestFixture fixture(TestFixture::SetupParams{
    .actorId = Worker::Actor::Id(kj::str("alarm-test")),
    .useRealTimers = false,
    .ioChannelFactory = kj::Function<kj::Rc<IoChannelFactory>(TimerChannel&)>(
        [&timer](TimerChannel&) -> kj::Rc<IoChannelFactory> {
    return kj::rc<TestFixture::DummyIoChannelFactory>(timer);
  }),
  });
  auto scheduledTime = kj::UNIX_EPOCH + kj::SECONDS;
  auto entrypoint = fixture.makeWorkerEntrypoint();

  auto exception = kj::runCatchingExceptions(
      [&]() { entrypoint->runAlarm(scheduledTime, 0).wait(fixture.getWaitScope()); });

  auto& e = KJ_ASSERT_NONNULL(exception);
  KJ_EXPECT(e.getDescription().contains("alarm scheduling failed"));
  KJ_EXPECT(e.getDetail(WORKER_REQUEST_DELIVERED_DETAIL_ID) != kj::none);
}

KJ_TEST("an alarm that fails to schedule drains its request") {
  RejectingTimerChannel timer;
  TestFixture fixture(TestFixture::SetupParams{
    .actorId = Worker::Actor::Id(kj::str("alarm-drain-test")),
    .useRealTimers = false,
    .ioChannelFactory = kj::Function<kj::Rc<IoChannelFactory>(TimerChannel&)>(
        [&timer](TimerChannel&) -> kj::Rc<IoChannelFactory> {
    return kj::rc<TestFixture::DummyIoChannelFactory>(timer);
  }),
  });
  auto& waitScope = fixture.getWaitScope();
  auto& actor = fixture.getActor();
  auto context = fixture.newIoContext();
  actor.setIoContext(kj::addRef(*context));

  // Queued on the idle actor, so delivering the alarm starts a run of it as a waitUntil task of the
  // alarm's request. Holding the input lock holds the run up until the alarm has failed.
  uint ran = 0;
  KJ_ASSERT(context->getCrossContextExecutor().tryExecute([&ran](jsg::Lock&) { ++ran; }));
  fixture.pollEventLoop();
  auto inputLock = actor.getInputGate().wait(nullptr).wait(waitScope);
  auto entrypoint = fixture.makeWorkerEntrypoint();
  KJ_EXPECT_THROW_MESSAGE("alarm scheduling failed",
      entrypoint->runAlarm(kj::UNIX_EPOCH + kj::SECONDS, 0).wait(waitScope));
  KJ_EXPECT(ran == 0, ran);

  // The request is still draining, so it is current when the run gets the lock.
  { auto released = kj::mv(inputLock); }
  fixture.pollEventLoop();
  KJ_EXPECT(ran == 1, ran);
  KJ_EXPECT(context->getAbortReason() == kj::none, context->getAbortReason());
}

KJ_TEST("an alarm canceled while it waits for its scheduled time drains its request") {
  TestFixture fixture({.actorId = Worker::Actor::Id(kj::str("alarm-cancel-drain-test"))});
  auto& waitScope = fixture.getWaitScope();
  auto& actor = fixture.getActor();
  auto context = fixture.newIoContext();
  actor.setIoContext(kj::addRef(*context));

  // Queued on the idle actor, so delivering the alarm starts a run of it as a waitUntil task of the
  // alarm's request. Holding the input lock holds the run up until the alarm is canceled.
  uint ran = 0;
  KJ_ASSERT(context->getCrossContextExecutor().tryExecute([&ran](jsg::Lock&) { ++ran; }));
  fixture.pollEventLoop();
  auto inputLock = actor.getInputGate().wait(nullptr).wait(waitScope);
  auto entrypoint = fixture.makeWorkerEntrypoint();
  // The fixture's timers never fire, so the alarm waits for its scheduled time until canceled.
  auto alarm = entrypoint->runAlarm(kj::UNIX_EPOCH + kj::SECONDS, 0);
  KJ_EXPECT(!alarm.poll(waitScope));
  alarm = nullptr;
  KJ_EXPECT(ran == 0, ran);

  // The request is still draining, so it is current when the run gets the lock.
  { auto released = kj::mv(inputLock); }
  fixture.pollEventLoop();
  KJ_EXPECT(ran == 1, ran);
  KJ_EXPECT(context->getAbortReason() == kj::none, context->getAbortReason());
}

// Starts a bench event on an idle actor with an action queued, holds the run up on the input gate,
// lets `cancel` drop the event's promise, and checks that the request drains: the queued action,
// which runs as a waitUntil task of the request, still runs once the gate opens.
template <typename Cancel>
void expectCanceledBenchDrains(kj::StringPtr actorId, Cancel&& cancel) {
  TestFixture fixture({.actorId = Worker::Actor::Id(kj::str(actorId))});
  auto& waitScope = fixture.getWaitScope();
  auto& actor = fixture.getActor();
  auto context = fixture.newIoContext();
  actor.setIoContext(kj::addRef(*context));

  uint ran = 0;
  KJ_ASSERT(context->getCrossContextExecutor().tryExecute([&ran](jsg::Lock&) { ++ran; }));
  fixture.pollEventLoop();
  auto inputLock = actor.getInputGate().wait(nullptr).wait(waitScope);
  auto entrypoint = fixture.makeWorkerEntrypoint();
  capnp::MallocMessageBuilder params;
  capnp::MallocMessageBuilder report;
  auto bench = entrypoint->bench(params.initRoot<bench::BenchParams>().asReader(),
      report.initRoot<bench::BenchReport::Group>());
  cancel(bench, waitScope);
  KJ_EXPECT(ran == 0, ran);

  { auto released = kj::mv(inputLock); }
  fixture.pollEventLoop();
  KJ_EXPECT(ran == 1, ran);
  KJ_EXPECT(context->getAbortReason() == kj::none, context->getAbortReason());
}

KJ_TEST("a bench event dropped before it is polled drains its request") {
  expectCanceledBenchDrains("bench-drop-drain-test"_kj,
      [](kj::Promise<void>& bench, kj::WaitScope&) { bench = nullptr; });
}

KJ_TEST("a bench event canceled while its run waits for the input gate drains its request") {
  expectCanceledBenchDrains(
      "bench-cancel-drain-test"_kj, [](kj::Promise<void>& bench, kj::WaitScope& waitScope) {
    KJ_EXPECT(!bench.poll(waitScope));
    bench = nullptr;
  });
}

KJ_TEST("custom events tag failures after delivery") {
  TestFixture fixture;
  auto entrypoint = fixture.makeWorkerEntrypoint();

  auto exception = kj::runCatchingExceptions([&]() {
    entrypoint->customEvent(kj::heap<FailingCustomEvent>()).wait(fixture.getWaitScope());
  });

  auto& e = KJ_ASSERT_NONNULL(exception);
  KJ_EXPECT(e.getDescription().contains("custom event failed"));
  KJ_EXPECT(e.getDetail(WORKER_REQUEST_DELIVERED_DETAIL_ID) != kj::none);
}

KJ_TEST("synthetic response failures stay tagged after delivery") {
  static constexpr auto source = R"(
    export default {
      fetch() { throw new Error("handler failed"); }
    };
  )"_kj;

  TestFixture fixture(TestFixture::SetupParams{.mainModuleSource = source});
  auto entrypoint = fixture.makeWorkerEntrypoint();
  kj::HttpHeaderTable headerTable;
  kj::HttpHeaders headers(headerTable);
  kj::NullStream requestBody;
  ThrowingResponse response;

  auto exception = kj::runCatchingExceptions([&]() {
    entrypoint->request(kj::HttpMethod::GET, "https://example.com", headers, requestBody, response)
        .wait(fixture.getWaitScope());
  });

  auto& e = KJ_ASSERT_NONNULL(exception);
  KJ_EXPECT(e.getDescription().contains("response send failed"));
  KJ_EXPECT(e.getDetail(WORKER_REQUEST_DELIVERED_DETAIL_ID) != kj::none);
}

KJ_TEST("ordinary WebSocket survives the HTTP entrypoint and drains pending writes before Close") {
  for (auto scenario: {"welcome"_kj, "async"_kj, "local"_kj}) {
    auto pipe = kj::newTwoWayPipe();
    DirectWebSocketRequest test(kj::newWebSocket(kj::mv(pipe.ends[0]), kj::none), scenario);
    auto peer = kj::newWebSocket(kj::mv(pipe.ends[1]), kj::none);
    auto& wait = test.fixture.getWaitScope();
    if (scenario != "async") {
      auto first = peer->receive().wait(wait);
      KJ_EXPECT(first.get<kj::String>() == scenario);
    }
    peer->send("echo"_kj).wait(wait);
    test.fixture.pollEventLoop();
    // The echo is still blocked on the peer reading it. Its close reply must follow the echo.
    peer->close(1000, "done").wait(wait);
    test.fixture.pollEventLoop();
    KJ_EXPECT(getJsEvents(test.fixture) == "close:1000;");
    KJ_EXPECT(!test.endpoint.poll(wait));
    auto reply = peer->receive().wait(wait);
    KJ_EXPECT(reply.get<kj::String>() == "echo");
    auto last = peer->receive().wait(wait);
    auto& close = last.get<kj::WebSocket::Close>();
    KJ_EXPECT(close.code == 1000 && close.reason == "done");
    KJ_EXPECT(test.settle() == kj::none);
    KJ_EXPECT(test.observer->failureCount == 0);
    KJ_EXPECT(getJsEvents(test.fixture) == "close:1000;");
  }
}

KJ_TEST("an ordinary WebSocket releases its observer after the last write while waitUntil runs") {
  struct Observer final: WebSocketObserver {
    explicit Observer(kj::String& trace): trace(trace) {}
    ~Observer() noexcept(false) override {
      trace = kj::str(trace, "released;");
    }
    void sentMessage(size_t bytes) override {
      trace = kj::str(trace, "out:", bytes, ";");
    }
    void receivedMessage(size_t bytes) override {
      trace = kj::str(trace, "in:", bytes, ";");
    }
    kj::String& trace;
  };

  for (bool cancel: {false, true}) {
    kj::String trace;
    auto pipe = kj::newTwoWayPipe();
    DirectWebSocketRequest test(kj::newWebSocket(kj::mv(pipe.ends[0]), kj::none), "observe",
        kj::none, kj::refcounted<Observer>(trace));
    auto peer = kj::newWebSocket(kj::mv(pipe.ends[1]), kj::none);
    auto& wait = test.fixture.getWaitScope();
    auto& context = KJ_ASSERT_NONNULL(test.observer->coupledContext);
    auto executor = context.getCrossContextExecutor();
    // Model the pending I/O that will complete the Worker's waitUntil after the transport ends.
    auto pending = context.registerPendingEvent();

    peer->send("hello"_kj).wait(wait);
    auto echo = peer->receive().wait(wait);
    KJ_EXPECT(echo.get<kj::String>() == "hello");
    test.fixture.pollEventLoop();
    KJ_EXPECT(trace == "in:5;out:5;", trace);
    peer->close(1000, "done").wait(wait);
    test.fixture.pollEventLoop();
    // The unbuffered pipe blocks the Close reply. Only the inbound reason counts so far.
    KJ_EXPECT(trace == "in:5;out:5;in:4;", trace);
    KJ_ASSERT(!test.endpoint.poll(wait));
    if (cancel) {
      test.endpoint = nullptr;
      KJ_EXPECT(trace == "in:5;out:5;in:4;released;", trace);
      test.fixture.pollEventLoop();
    } else {
      auto reply = peer->receive().wait(wait);
      auto& close = reply.get<kj::WebSocket::Close>();
      KJ_EXPECT(close.code == 1000 && close.reason == "done");
      KJ_EXPECT(test.settle() == kj::none);
      KJ_EXPECT(trace == "in:5;out:5;in:4;out:4;released;", trace);
    }

    // The original context and JS WebSocket are still live after the observer is gone.
    KJ_ASSERT(executor.tryExecute([](jsg::Lock& js) {
      auto done =
          KJ_ASSERT_NONNULL(js.global().get(js, "finishWork"_kj).tryCast<jsg::JsFunction>());
      done.call(js, js.undefined());
    }));
    test.fixture.pollEventLoop();
    auto events = getJsEvents(test.fixture);
    KJ_EXPECT(events.contains("drained:3;"), events);
  }
}

KJ_TEST("console output survives HTTP handoff without a worker tracer") {
  struct Entry {
    LogLevel level;
    kj::String message;
  };
  struct Channels final: TestFixture::DummyIoChannelFactory, ConsoleLogSink {
    Channels(TimerChannel& timer, kj::Vector<Entry>& entries)
        : DummyIoChannelFactory(timer),
          entries(entries) {}

    void addConsoleLog(LogLevel level, kj::String message) override {
      KJ_EXPECT(IoContext::current().getWorkerTracer() == kj::none);
      entries.add(Entry{level, kj::mv(message)});
    }

    kj::Vector<Entry>& entries;
  };
  kj::Vector<Entry> entries;
  auto pipe = kj::newTwoWayPipe();
  DirectWebSocketRequest test(kj::newWebSocket(kj::mv(pipe.ends[0]), kj::none), "console",
      kj::Function<kj::Rc<IoChannelFactory>(TimerChannel&)>(
          [&](TimerChannel& timer) -> kj::Rc<IoChannelFactory> {
    return kj::rc<Channels>(timer, entries);
  }));
  KJ_ASSERT(entries.size() == 1);
  KJ_EXPECT(entries[0].level == LogLevel::LOG && entries[0].message == R"(["fetch"])");

  auto peer = kj::newWebSocket(kj::mv(pipe.ends[1]), kj::none);
  auto& wait = test.fixture.getWaitScope();
  peer->send("after"_kj).wait(wait);
  auto echo = peer->receive().wait(wait);
  KJ_EXPECT(echo.get<kj::String>() == "after");
  peer->close(1000, "done").wait(wait);
  auto close = peer->receive().wait(wait);
  KJ_EXPECT(close.get<kj::WebSocket::Close>().code == 1000);
  KJ_EXPECT(test.settle() == kj::none);
  KJ_ASSERT(entries.size() == 2);
  KJ_EXPECT(entries[1].level == LogLevel::ERROR && entries[1].message == R"(["after"])");

  test.fixture.runInIoContext([](const TestFixture::Environment& env) {
    KJ_EXPECT(env.context.hasWarningHandler());
    env.context.logWarning(R"(a "warning")");
  });
  KJ_ASSERT(entries.size() == 3);
  KJ_EXPECT(entries[2].level == LogLevel::WARN && entries[2].message == R"(["a \"warning\""])");
}

KJ_TEST("a promise settled by another request can wake an idle ordinary WebSocket") {
  auto pipe = kj::newTwoWayPipe();
  DirectWebSocketRequest test(kj::newWebSocket(kj::mv(pipe.ends[0]), kj::none), "wake");
  auto peer = kj::newWebSocket(kj::mv(pipe.ends[1]), kj::none);
  auto& wait = test.fixture.getWaitScope();
  auto reply = peer->receive();
  KJ_ASSERT(!reply.poll(wait));

  // The HTTP entrypoint is gone and the peer never sends data. The only way to deliver
  // this frame is to wake the socket's original IoContext and run its promise reactions.
  auto other = test.fixture.newIncomingRequest();
  test.fixture.enterContext(*other, [](TestFixture::Environment& env) {
    auto& js = env.js;
    auto wake = KJ_ASSERT_NONNULL(js.global().get(js, "wake"_kj).tryCast<jsg::JsFunction>());
    wake.call(js, js.undefined(), js.str("outside"_kj));
  });
  test.fixture.drainAndDestroy(kj::mv(other));
  KJ_ASSERT(reply.poll(wait));
  auto message = reply.wait(wait);
  KJ_EXPECT(message.get<kj::String>() == "outside");
  peer->close(1000, "done").wait(wait);
  auto close = peer->receive().wait(wait);
  KJ_EXPECT(close.get<kj::WebSocket::Close>().code == 1000);
  KJ_EXPECT(test.settle() == kj::none);
  KJ_EXPECT(getJsEvents(test.fixture) == "close:1000;");
}

KJ_TEST("an ordinary WebSocket drains and restarts its backlog with work spanning two messages") {
  auto pipe = kj::newTwoWayPipe();
  DirectWebSocketRequest test(kj::newWebSocket(kj::mv(pipe.ends[0]), kj::none), "burst");
  auto peer = kj::newWebSocket(kj::mv(pipe.ends[1]), kj::none);
  auto& wait = test.fixture.getWaitScope();
  peer->send("first"_kj).wait(wait);
  test.fixture.pollEventLoop();
  // The unbuffered pipe blocks the first send. Both later writes must queue in order.
  KJ_EXPECT(getJsEvents(test.fixture) == "start:0;queued:12;");
  auto first = peer->receive().wait(wait);
  KJ_EXPECT(first.get<kj::String>() == "first");
  auto second = peer->receive().wait(wait);
  auto& bytes = second.get<kj::Array<kj::byte>>();
  KJ_EXPECT(bytes.size() == 3 && bytes[0] == 2 && bytes[1] == 3 && bytes[2] == 4);
  auto last = peer->receive().wait(wait);
  KJ_EXPECT(last.get<kj::String>() == "last");
  test.fixture.pollEventLoop();

  peer->send("again"_kj).wait(wait);
  auto again = peer->receive().wait(wait);
  KJ_EXPECT(again.get<kj::String>() == "again");
  auto resumed = peer->receive().wait(wait);
  KJ_EXPECT(resumed.get<kj::String>() == "resumed");
  peer->close(1000, "done").wait(wait);
  auto close = peer->receive().wait(wait);
  KJ_EXPECT(close.get<kj::WebSocket::Close>().code == 1000);
  KJ_EXPECT(test.settle() == kj::none);
  KJ_EXPECT(getJsEvents(test.fixture) == "start:0;queued:12;start:0;close:1000;");
}

KJ_TEST("ordinary WebSocket queues a welcome message and a Close before the 101") {
  auto pipe = kj::newTwoWayPipe();
  DirectWebSocketRequest test(kj::newWebSocket(kj::mv(pipe.ends[0]), kj::none), "early");
  auto peer = kj::newWebSocket(kj::mv(pipe.ends[1]), kj::none);
  auto& wait = test.fixture.getWaitScope();
  auto welcome = peer->receive().wait(wait);
  KJ_EXPECT(welcome.get<kj::String>() == "welcome");
  auto last = peer->receive().wait(wait);
  auto& close = last.get<kj::WebSocket::Close>();
  KJ_EXPECT(close.code == 1000 && close.reason == "done");
  KJ_EXPECT(!test.endpoint.poll(wait));
  peer->close(1000, "done").wait(wait);
  KJ_EXPECT(test.settle() == kj::none);
  KJ_EXPECT(getJsEvents(test.fixture) == "close:1000;");
}

KJ_TEST("canceling an ordinary WebSocket releases a blocked write before request drain") {
  bool destroyed = false;
  DirectWebSocketRequest test(kj::heap<ControlledWebSocket>(destroyed), "close");
  KJ_ASSERT(!destroyed);
  test.endpoint = nullptr;
  KJ_EXPECT(destroyed);
  test.fixture.pollEventLoop();
  auto events = getJsEvents(test.fixture);
  KJ_EXPECT(events.contains("abort;"), events);
  KJ_EXPECT(events.contains("close:1006;"), events);
}

KJ_TEST("ordinary socket errors and abnormal closes use each end's accept context") {
  for (auto mode: {"AB"_kj, "BA"_kj, "direct"_kj}) {
    for (bool retryable: {false, true}) {
      auto pipe = kj::newTwoWayPipe();
      auto message = kj::str(mode, retryable ? "-retryable" : "-throw");
      auto scenario = mode == "direct" ? kj::str("frames") : kj::str("frames-", message);
      DirectWebSocketRequest test(kj::newWebSocket(kj::mv(pipe.ends[0]), kj::none), scenario);
      auto peer = kj::newWebSocket(kj::mv(pipe.ends[1]), kj::none);
      if (mode == "direct") peer->send(message).wait(test.fixture.getWaitScope());
      test.fixture.pollEventLoop();
      if (mode == "direct") {
        KJ_EXPECT(test.settle() != kj::none);
        KJ_EXPECT(test.observer->failureCount == 1);
      }
      auto expected = kj::str(retryable ? "1006:" : "error:", mode == "direct" ? "accepted;" : "A;");
      auto actual = getJsEvents(test.fixture);
      KJ_EXPECT(actual == expected, message, actual, expected);
    }
  }
}

KJ_TEST("canceling a direct socket reports the disconnect under its accept context") {
  bool destroyed = false;
  DirectWebSocketRequest test(kj::heap<ControlledWebSocket>(destroyed), "frames");
  test.endpoint = nullptr;
  test.fixture.pollEventLoop();
  KJ_EXPECT(destroyed);
  KJ_EXPECT(getJsEvents(test.fixture) == "1006:accepted;");
}

KJ_TEST("a direct socket reports write errors in the pump frame and listener errors in the accept frame") {
  for (auto message: {"write-scoped"_kj, "write"_kj, "throw"_kj, "cancel"_kj}) {
    bool destroyed = false;
    auto socket = kj::heap<ControlledWebSocket>(destroyed);
    auto& control = *socket;
    auto incoming = kj::newPromiseAndFulfiller<kj::WebSocket::Message>();
    control.firstMessage = kj::mv(incoming.promise);
    control.blockWrite = true;
    DirectWebSocketRequest test(kj::mv(socket), "frames");
    incoming.fulfiller->fulfill(kj::WebSocket::Message(kj::str(message == "cancel" ? "write-scoped"_kj : message)));
    if (message != "throw") {
      KJ_ASSERT(!test.endpoint.poll(test.fixture.getWaitScope()));
      KJ_ASSERT(!destroyed && control.writes == 1);
      if (message == "cancel") {
        test.endpoint = nullptr;
        test.fixture.pollEventLoop();
        KJ_EXPECT(destroyed && getJsEvents(test.fixture) == "1006:accepted;");
        continue;
      }
      control.writeResult.reject(KJ_EXCEPTION(FAILED, "worker_do_not_log; write refused"));
    }
    auto failure = test.settle();
    auto& error = KJ_ASSERT_NONNULL(failure);
    KJ_EXPECT(destroyed && test.observer->failureCount == 1);
    if (message != "throw") KJ_EXPECT(error.getDescription().contains("write refused"));
    auto expected = message == "write-scoped" ? "error:send-frame;"_kj
        : message == "write" ? "error:undefined;"_kj : "error:accepted;"_kj;
    auto actual = getJsEvents(test.fixture);
    KJ_EXPECT(actual == expected, message, actual, expected);
  }
}

KJ_TEST("a deferred WebSocket pump keeps the first send frame, even when empty") {
  for (auto scenario:
      {"framesEarly"_kj, "framesEarlyPlain"_kj, "framesEarlyTwo"_kj, "framesEarlyTwoPlain"_kj}) {
    bool destroyed = false;
    auto socket = kj::heap<ControlledWebSocket>(destroyed);
    auto& control = *socket;
    control.blockWrite = true;
    control.successfulWrites = scenario.startsWith("framesEarlyTwo") ? 1 : 0;
    DirectWebSocketRequest test(kj::mv(socket), scenario);
    KJ_ASSERT(!destroyed && control.writes == control.successfulWrites + 1);
    control.writeResult.reject(KJ_EXCEPTION(FAILED, "worker_do_not_log; early write refused"));
    auto failure = test.settle();
    KJ_EXPECT(KJ_ASSERT_NONNULL(failure).getDescription().contains("early write refused"));
    KJ_EXPECT(destroyed && test.observer->failureCount == 1);
    auto expected = scenario.endsWith("Plain") ? "error:undefined;"_kj : "error:first-frame;"_kj;
    auto actual = getJsEvents(test.fixture);
    KJ_EXPECT(actual == expected, scenario, actual, expected);
  }
}

KJ_TEST("a deferred WebSocket pump gives up its frame on success or cancellation") {
  for (bool cancel: {false, true}) {
    bool destroyed = false;
    auto socket = kj::heap<ControlledWebSocket>(destroyed);
    auto& control = *socket;
    control.blockWrite = true;
    control.successfulWrites = cancel ? 0 : 1;
    auto incoming = kj::newPromiseAndFulfiller<kj::WebSocket::Message>();
    control.firstMessage = kj::mv(incoming.promise);
    DirectWebSocketRequest test(kj::mv(socket), "framesEarly");
    KJ_ASSERT(!destroyed && control.writes == 1);
    if (cancel) {
      test.endpoint = nullptr;
      test.fixture.pollEventLoop();
      KJ_EXPECT(destroyed && getJsEvents(test.fixture) == "1006:accepted;");
    } else {
      incoming.fulfiller->fulfill(kj::WebSocket::Message(kj::str("write-scoped")));
      KJ_ASSERT(!test.endpoint.poll(test.fixture.getWaitScope()));
      KJ_ASSERT(!destroyed && control.writes == 2);
      control.writeResult.reject(KJ_EXCEPTION(FAILED, "worker_do_not_log; later write refused"));
      auto failure = test.settle();
      KJ_EXPECT(KJ_ASSERT_NONNULL(failure).getDescription().contains("later write refused"));
      KJ_EXPECT(destroyed && getJsEvents(test.fixture) == "error:send-frame;");
    }
  }
}

KJ_TEST("a local write refusal survives a blocked receive and a peer Close") {
  for (auto type: {kj::Exception::Type::FAILED, kj::Exception::Type::OVERLOADED}) {
    for (bool closing: {false, true}) {
      bool destroyed = false;
      kj::Maybe<kj::WebSocket::Close> close;
      if (closing) close = kj::WebSocket::Close{1000, kj::str("done")};
      auto socket = kj::heap<ControlledWebSocket>(destroyed, kj::mv(close));
      auto& control = *socket;
      control.blockWrite = true;
      DirectWebSocketRequest test(kj::mv(socket), "welcome");
      KJ_ASSERT(!destroyed && control.writes == 1);
      auto reason = type == kj::Exception::Type::FAILED ? "oversized message"_kj : "credit refused"_kj;
      control.writeResult.reject(
          kj::Exception(type, __FILE__, __LINE__, kj::str("worker_do_not_log; ", reason)));
      auto failure = test.settle();
      auto& error = KJ_ASSERT_NONNULL(failure);
      KJ_EXPECT(error.getType() == type && error.getDescription().contains(reason), error);
      KJ_EXPECT(test.observer->failureCount == 1 && destroyed);
      auto events = getJsEvents(test.fixture);
      KJ_EXPECT(events == (closing ? "close:1000;error;" : "error;"), events);
    }
  }
}

KJ_TEST("a subscribed WebSocket preserves the first writer's error and frame through termination") {
  for (auto scenario: {"frames"_kj, "framesEarlyTwo"_kj, "framesEarlyTwoPlain"_kj}) {
    for (bool closing: {false, true}) {
      bool destroyed = false;
      auto socket = kj::heap<SubscribedWebSocket>(destroyed);
      auto& control = *socket;
      control.blockWrite = true;
      control.successfulWrites = scenario == "frames" ? 0 : 1;
      DirectWebSocketRequest test(kj::mv(socket), scenario);
      KJ_ASSERT(control.listening());
      if (scenario == "frames") {
        control.deliver(kj::str("write-scoped"));
        test.fixture.pollEventLoop();
      }
      KJ_ASSERT(!destroyed && control.writes == control.successfulWrites + 1);
      if (closing) {
        control.deliver(kj::WebSocket::Close{1000, kj::str("done")});
        test.fixture.pollEventLoop();
        KJ_ASSERT(!destroyed && !control.listening());
      }
      auto type = closing ? kj::Exception::Type::OVERLOADED : kj::Exception::Type::FAILED;
      control.writeResult.reject(
          kj::Exception(type, __FILE__, __LINE__, kj::str("worker_do_not_log; local refusal")));
      auto failure = test.settle();
      auto& error = KJ_ASSERT_NONNULL(failure);
      KJ_EXPECT(error.getType() == type && error.getDescription().contains("local refusal"), error);
      KJ_EXPECT(destroyed && test.observer->failureCount == 1);
      auto expected = kj::str(closing ? "1000:undefined;" : "", "error:",
          scenario == "frames" ? "send-frame" : scenario.endsWith("Plain") ? "undefined" : "first-frame",
          ";");
      auto actual = getJsEvents(test.fixture);
      KJ_EXPECT(actual == expected, scenario, closing, actual, expected);
    }
  }
}

KJ_TEST("canceling a subscribed socket drops the deferred writer before the accept callback") {
  bool destroyed = false;
  auto socket = kj::heap<SubscribedWebSocket>(destroyed);
  socket->blockWrite = true;
  DirectWebSocketRequest test(kj::mv(socket), "framesEarly");
  test.endpoint = nullptr;
  test.fixture.pollEventLoop();
  KJ_EXPECT(destroyed && getJsEvents(test.fixture) == "1006:accepted;");
}

KJ_TEST("ordinary WebSocket listener failures retain their origin after the 101") {
  for (auto fault: {"throw"_kj, "retryable"_kj}) {
    auto pipe = kj::newTwoWayPipe();
    DirectWebSocketRequest test(kj::newWebSocket(kj::mv(pipe.ends[0]), kj::none), "listen");
    auto peer = kj::newWebSocket(kj::mv(pipe.ends[1]), kj::none);
    peer->send(fault).wait(test.fixture.getWaitScope());
    auto failure = test.settle();
    KJ_EXPECT(KJ_ASSERT_NONNULL(failure).getType() == kj::Exception::Type::FAILED);
    KJ_EXPECT(test.observer->failureCount == 1);
    KJ_EXPECT(KJ_ASSERT_NONNULL(test.observer->outcome) == EventOutcome::EXCEPTION);
    KJ_EXPECT(getJsEvents(test.fixture) == (fault == "throw" ? "error;" : "close:1006;"));
  }
}

KJ_TEST("ordinary WebSocket reports a disconnected client separately from a failed listener") {
  auto pipe = kj::newTwoWayPipe();
  DirectWebSocketRequest test(kj::newWebSocket(kj::mv(pipe.ends[0]), kj::none), "listen");
  pipe.ends[1] = nullptr;
  auto failure = test.settle();
  KJ_EXPECT(KJ_ASSERT_NONNULL(failure).getType() == kj::Exception::Type::DISCONNECTED);
  KJ_EXPECT(test.observer->failureCount == 1);
  KJ_EXPECT(KJ_ASSERT_NONNULL(test.observer->outcome) == EventOutcome::RESPONSE_STREAM_DISCONNECTED);
  KJ_EXPECT(getJsEvents(test.fixture) == "close:1006;");
}

KJ_TEST("a throwing close listener sees an unclean direct disconnect exactly once") {
  for (auto scenario: {"throw-disconnect"_kj, "report-disconnect"_kj}) {
    auto pipe = kj::newTwoWayPipe();
    DirectWebSocketRequest test(kj::newWebSocket(kj::mv(pipe.ends[0]), kj::none), scenario);
    pipe.ends[1] = nullptr;
    auto failure = test.settle();
    if (scenario == "throw-disconnect") {
      KJ_EXPECT(KJ_ASSERT_NONNULL(failure).getDescription().contains("disconnect listener failed"));
    } else {
      KJ_EXPECT(KJ_ASSERT_NONNULL(failure).getType() == kj::Exception::Type::DISCONNECTED);
    }
    test.fixture.pollEventLoop();
    KJ_EXPECT(test.observer->failureCount == 1);
    KJ_EXPECT(getJsEvents(test.fixture) == "close:1006;");
  }
}

KJ_TEST("a failed ordinary WebSocket close interrupts a pending read") {
  for (bool disconnect: {true, false}) {
    bool destroyed = false;
    auto socket = kj::heap<ControlledWebSocket>(destroyed);
    auto& control = *socket;
    DirectWebSocketRequest test(kj::mv(socket), "close");
    auto type = disconnect ? kj::Exception::Type::DISCONNECTED : kj::Exception::Type::FAILED;
    control.closeResult.reject(kj::Exception(
        type, __FILE__, __LINE__, kj::str("worker_do_not_log; failed while sending Close")));
    auto failure = test.settle();
    KJ_EXPECT(destroyed);
    KJ_EXPECT(KJ_ASSERT_NONNULL(failure).getType() == type);
    auto outcome = disconnect ? EventOutcome::RESPONSE_STREAM_DISCONNECTED : EventOutcome::EXCEPTION;
    KJ_EXPECT(KJ_ASSERT_NONNULL(test.observer->outcome) == outcome);
  }
}

KJ_TEST("local WebSocket clean close is reported as a stream disconnect") {
  auto pipe = kj::newTwoWayPipe();
  LocalWebSocketRequest test(
      kj::newWebSocket(kj::mv(pipe.ends[0]), kj::none), WorkerClose::ON_ACCEPT);
  auto peer = kj::newWebSocket(kj::mv(pipe.ends[1]), kj::none);
  KJ_ASSERT(test.response.statusCode == 101);

  // The Worker closes first and the peer replies. The session still ends with a disconnect, when
  // the Worker releases its end, as for a hibernatable WebSocket.
  auto message = peer->receive().wait(test.fixture.getWaitScope());
  KJ_ASSERT(message.is<kj::WebSocket::Close>());
  peer->close(1000, "done").wait(test.fixture.getWaitScope());
  test.finish();

  KJ_EXPECT(getJsEvents(test.fixture) == "close:1000:true;");
  KJ_EXPECT(test.outcome() == EventOutcome::OK);
}

KJ_TEST("a client-first local WebSocket close completes after an explicit or automatic reply") {
  for (bool automatic: {false, true}) {
    capnp::MallocMessageBuilder flagsMessage;
    auto flags = flagsMessage.initRoot<CompatibilityFlags>();
    flags.setWebSocketAutoReplyToClose(automatic);
    auto pipe = kj::newTwoWayPipe();
    LocalWebSocketRequest test(kj::newWebSocket(kj::mv(pipe.ends[0]), kj::none),
        automatic ? WorkerClose::NONE : WorkerClose::ON_CLOSE, WorkerHost::STATELESS,
        flags.asReader());
    auto peer = kj::newWebSocket(kj::mv(pipe.ends[1]), kj::none);
    KJ_ASSERT(test.response.statusCode == 101);

    auto& waitScope = test.fixture.getWaitScope();
    peer->close(1000, "done").wait(waitScope);
    auto message = peer->receive().wait(waitScope);
    auto& close = message.get<kj::WebSocket::Close>();
    KJ_EXPECT(close.code == 1000 && close.reason == "done");
    test.finish();
    KJ_EXPECT(getJsEvents(test.fixture) == "close:1000:true;");
    KJ_EXPECT(test.outcome() == EventOutcome::OK);
  }
}

KJ_TEST("a local WebSocket close waits for the pending send and close reply") {
  capnp::MallocMessageBuilder flagsMessage;
  auto flags = flagsMessage.initRoot<CompatibilityFlags>();
  flags.setWebSocketAutoReplyToClose(true);
  auto pipe = kj::newTwoWayPipe();
  LocalWebSocketRequest test(kj::newWebSocket(kj::mv(pipe.ends[0]), kj::none), WorkerClose::NONE,
      WorkerHost::STATELESS, flags.asReader());
  auto peer = kj::newWebSocket(kj::mv(pipe.ends[1]), kj::none);
  KJ_ASSERT(test.response.statusCode == 101);

  auto& waitScope = test.fixture.getWaitScope();
  peer->send("send"_kj).wait(waitScope);
  test.fixture.pollEventLoop();
  // Leave the Worker's data write unread while sending the peer Close.
  peer->close(1000, "done").wait(waitScope);
  test.fixture.pollEventLoop();
  KJ_EXPECT(getJsEvents(test.fixture) == "close:1000:true;");
  KJ_EXPECT(!test.request.poll(waitScope));

  auto pending = peer->receive().wait(waitScope);
  KJ_EXPECT(pending.get<kj::String>() == "pending");
  auto message = peer->receive().wait(waitScope);
  auto& close = message.get<kj::WebSocket::Close>();
  KJ_EXPECT(close.code == 1000 && close.reason == "done");
  test.finish();
  KJ_EXPECT(test.outcome() == EventOutcome::OK);
}

KJ_TEST("a report-only close listener exception does not fail a local WebSocket request") {
  capnp::MallocMessageBuilder flagsMessage;
  auto flags = flagsMessage.initRoot<CompatibilityFlags>();
  flags.setWebSocketAutoReplyToClose(true);
  flags.setSpecCompliantDispatchExceptions(true);
  auto pipe = kj::newTwoWayPipe();
  LocalWebSocketRequest test(kj::newWebSocket(kj::mv(pipe.ends[0]), kj::none),
      WorkerClose::THROW_ON_CLOSE, WorkerHost::STATELESS, flags.asReader());
  auto peer = kj::newWebSocket(kj::mv(pipe.ends[1]), kj::none);
  KJ_ASSERT(test.response.statusCode == 101);

  auto& waitScope = test.fixture.getWaitScope();
  peer->close(1000, "done").wait(waitScope);
  auto message = peer->receive().wait(waitScope);
  auto& close = message.get<kj::WebSocket::Close>();
  KJ_EXPECT(close.code == 1000 && close.reason == "done");
  test.finish();
  KJ_EXPECT(getJsEvents(test.fixture) == "close:1000:true;reported;");
  KJ_EXPECT(test.outcome() == EventOutcome::OK);
}

KJ_TEST("hibernatable WebSocket clean close is reported as a stream disconnect") {
  // Only the upgrade request is recorded. RecordingObserver cannot wrap the custom events that
  // deliver hibernation events, and they are separate invocations with their own outcomes.
  auto observer = kj::rc<RecordingObserver>();
  bool recordRequests = true;
  auto loopback = kj::refcounted<FixtureLoopback>();
  TestFixture fixture(TestFixture::SetupParams{
    .mainModuleSource = HIBERNATABLE_WEB_SOCKET_SOURCE,
    .actorId = Worker::Actor::Id(kj::str("hibernatable-web-socket-test")),
    .actorClassName = "default"_kj,
    .useRealTimers = false,
    .actorLoopback = kj::addRef(*loopback),
    .requestObserverFactory =
        kj::Function<kj::Own<RequestObserver>()>([&]() -> kj::Own<RequestObserver> {
    if (recordRequests) {
      return observer.addRef().toOwn();
    }
    return kj::refcounted<RequestObserver>();
  }),
  });
  loopback->fixture = fixture;
  auto& actor = fixture.getActor();
  actor.setHibernationManager(
      kj::rc<LegacyHibernationManagerImpl>(actor.getLoopback(), /*eventType=*/0));

  auto entrypoint = fixture.makeWorkerEntrypoint();
  recordRequests = false;
  kj::HttpHeaderTable headerTable;
  kj::HttpHeaders headers(headerTable);
  headers.setPtr(kj::HttpHeaderId::UPGRADE, "websocket");
  kj::NullStream requestBody;
  auto pipe = kj::newTwoWayPipe();
  TestResponse response(kj::newWebSocket(kj::mv(pipe.ends[0]), kj::none));
  auto request =
      entrypoint->request(
                    kj::HttpMethod::GET, "https://example.com", headers, requestBody, response)
          .eagerlyEvaluate(nullptr);
  auto peer = kj::newWebSocket(kj::mv(pipe.ends[1]), kj::none);
  fixture.pollEventLoop();
  KJ_ASSERT(response.statusCode == 101);

  // The peer closes and the Durable Object echoes the Close from its webSocketClose() handler.
  peer->close(1000, "done").wait(fixture.getWaitScope());
  auto message = peer->receive().wait(fixture.getWaitScope());
  KJ_ASSERT(message.is<kj::WebSocket::Close>());

  // A Durable Object returns the failure to its caller.
  auto exception = kj::runCatchingExceptions([&]() { request.wait(fixture.getWaitScope()); });
  KJ_EXPECT(KJ_ASSERT_NONNULL(exception).getType() == kj::Exception::Type::DISCONNECTED);
  fixture.pollEventLoop();
  KJ_EXPECT(getJsEvents(fixture) == "close:1000:true;");
  KJ_EXPECT(
      observer->outcome.orDefault(EventOutcome::OK) == EventOutcome::RESPONSE_STREAM_DISCONNECTED);
}

// Like HIBERNATABLE_WEB_SOCKET_SOURCE, but fetch() also creates a promise for another context to
// settle with settle(). Its reaction uses the actor's storage, which needs a current request.
// webSocketMessage() records the message and replies "ack".
constexpr kj::StringPtr PROMISE_WEB_SOCKET_SOURCE = R"SCRIPT(
  import { DurableObject } from "cloudflare:workers";
  globalThis.events = "";
  export default class extends DurableObject {
    fetch() {
      const [client, server] = Object.values(new WebSocketPair());
      this.ctx.acceptWebSocket(server);
      const { promise, resolve } = Promise.withResolvers();
      globalThis.settle = resolve;
      promise.then(async (value) => {
        globalThis.events += "reaction;";
        await this.ctx.storage.put("key", value);
        globalThis.events += `stored:${await this.ctx.storage.get("key")};`;
      });
      return new Response(null, { status: 101, webSocket: client });
    }
    webSocketMessage(ws, message) {
      globalThis.events += `message:${message};`;
      ws.send("ack");
    }
    webSocketClose(ws, code, reason) {
      ws.close(code, reason);
    }
  }
)SCRIPT"_kj;

KJ_TEST("a promise settled from another context while an actor idles with a hibernatable "
        "WebSocket settles in its next WebSocket event") {
  capnp::MallocMessageBuilder flagsMessage;
  auto flags = flagsMessage.initRoot<CompatibilityFlags>();
  flags.setHandleCrossRequestPromiseResolution(true);
  auto loopback = kj::refcounted<FixtureLoopback>();
  TestFixture fixture(TestFixture::SetupParams{
    .featureFlags = flags.asReader(),
    .mainModuleSource = PROMISE_WEB_SOCKET_SOURCE,
    .actorId = Worker::Actor::Id(kj::str("idle-web-socket-promise-test")),
    .actorClassName = "default"_kj,
    .useRealTimers = false,
    .actorLoopback = kj::addRef(*loopback),
  });
  loopback->fixture = fixture;
  auto& waitScope = fixture.getWaitScope();
  auto& actor = fixture.getActor();
  actor.setHibernationManager(
      kj::rc<LegacyHibernationManagerImpl>(actor.getLoopback(), /*eventType=*/0));

  auto entrypoint = fixture.makeWorkerEntrypoint();
  kj::HttpHeaderTable headerTable;
  kj::HttpHeaders headers(headerTable);
  headers.setPtr(kj::HttpHeaderId::UPGRADE, "websocket");
  kj::NullStream requestBody;
  auto pipe = kj::newTwoWayPipe();
  TestResponse response(kj::newWebSocket(kj::mv(pipe.ends[0]), kj::none));
  auto request =
      entrypoint->request(
                    kj::HttpMethod::GET, "https://example.com", headers, requestBody, response)
          .eagerlyEvaluate(nullptr);
  auto peer = kj::newWebSocket(kj::mv(pipe.ends[1]), kj::none);
  fixture.pollEventLoop();
  KJ_ASSERT(response.statusCode == 101);
  auto& context = KJ_ASSERT_NONNULL(actor.getIoContext());
  KJ_ASSERT(!context.hasCurrentIncomingRequest());

  // A stateless request settles the promise, queueing its reaction on the idle actor.
  auto statelessContext = fixture.newStatelessIoContext();
  auto settler = fixture.newIncomingRequest(*statelessContext);
  fixture.enterContext(*settler, [](TestFixture::Environment& env) {
    auto settle =
        KJ_ASSERT_NONNULL(env.js.global().get(env.js, "settle"_kj).tryCast<jsg::JsFunction>());
    settle.call(env.js, env.js.undefined(), env.js.str("value"_kj));
  });
  fixture.drainAndDestroy(kj::mv(settler));
  fixture.pollEventLoop();
  KJ_EXPECT(getJsEvents(fixture) == "", getJsEvents(fixture));
  KJ_EXPECT(context.getAbortReason() == kj::none, context.getAbortReason());

  // The next WebSocket event runs the reaction before its handler.
  peer->send("hi"_kj).wait(waitScope);
  auto reply = peer->receive().wait(waitScope);
  KJ_EXPECT(reply.is<kj::String>() && reply.get<kj::String>() == "ack");
  fixture.pollEventLoop();
  KJ_EXPECT(getJsEvents(fixture) == "reaction;stored:value;message:hi;", getJsEvents(fixture));
  KJ_EXPECT(context.getAbortReason() == kj::none, context.getAbortReason());

  // Closing the WebSocket ends the upgrade request. Its outcome is tested above.
  peer->close(1000, "done").wait(waitScope);
  auto close = peer->receive().wait(waitScope);
  KJ_ASSERT(close.is<kj::WebSocket::Close>());
  KJ_IF_SOME(e, kj::runCatchingExceptions([&]() { request.wait(waitScope); })) {
    KJ_EXPECT(e.getType() == kj::Exception::Type::DISCONNECTED, e);
  }
}

KJ_TEST("local WebSocket disconnect is not a script exception") {
  auto pipe = kj::newTwoWayPipe();
  LocalWebSocketRequest test(kj::newWebSocket(kj::mv(pipe.ends[0]), kj::none));
  auto peer = kj::mv(pipe.ends[1]);
  KJ_ASSERT(test.response.statusCode == 101);
  KJ_EXPECT(!test.request.poll(test.fixture.getWaitScope()));

  // Drop the transport without a WebSocket Close frame, while keeping the request alive.
  peer = nullptr;
  test.finish();

  KJ_EXPECT(getJsEvents(test.fixture) == "close:1006:false;");
  KJ_EXPECT(test.outcome() == EventOutcome::RESPONSE_STREAM_DISCONNECTED);
}

KJ_TEST("local WebSocket listener exception is a script exception") {
  auto pipe = kj::newTwoWayPipe();
  LocalWebSocketRequest test(kj::newWebSocket(kj::mv(pipe.ends[0]), kj::none));
  auto peer = kj::newWebSocket(kj::mv(pipe.ends[1]), kj::none);
  KJ_ASSERT(test.response.statusCode == 101);
  KJ_ASSERT(!test.request.poll(test.fixture.getWaitScope()));

  // The listener's exception errors the Worker's WebSocket, which then releases its end of the
  // session. The coupled transport sees that as a disconnect, but the session failed in the Worker.
  peer->send("throw"_kj).wait(test.fixture.getWaitScope());
  test.finish();

  KJ_EXPECT(getJsEvents(test.fixture) == "error;");
  KJ_EXPECT(test.outcome() == EventOutcome::EXCEPTION);
}

KJ_TEST("local WebSocket retryable listener exception is a script exception") {
  auto pipe = kj::newTwoWayPipe();
  LocalWebSocketRequest test(kj::newWebSocket(kj::mv(pipe.ends[0]), kj::none));
  auto peer = kj::newWebSocket(kj::mv(pipe.ends[1]), kj::none);
  KJ_ASSERT(test.response.statusCode == 101);
  KJ_ASSERT(!test.request.poll(test.fixture.getWaitScope()));

  // The retryable exception reaches the read loop as DISCONNECTED, so JavaScript sees a 1006 close
  // even though the peer is still connected. The close listener then closes the Worker's end, which
  // the coupled transport again sees as a disconnect.
  auto peerReceive = peer->receive().eagerlyEvaluate(nullptr);
  peer->send("throw-retryable"_kj).wait(test.fixture.getWaitScope());
  test.finish();

  KJ_EXPECT(getJsEvents(test.fixture) == "close:1006:false;");
  KJ_EXPECT(test.outcome() == EventOutcome::EXCEPTION);
}

KJ_TEST("local WebSocket disconnect waits for pending output locks") {
  auto pipe = kj::newTwoWayPipe();
  LocalWebSocketRequest test(
      kj::newWebSocket(kj::mv(pipe.ends[0]), kj::none), WorkerClose::NONE, WorkerHost::ACTOR);
  auto peer = kj::mv(pipe.ends[1]);
  KJ_ASSERT(test.response.statusCode == 101);

  auto lock = kj::newPromiseAndFulfiller<void>();
  auto blocker = test.fixture.getActor().getOutputGate().lockWhile(kj::mv(lock.promise), nullptr);
  peer = nullptr;
  test.fixture.pollEventLoop();
  KJ_EXPECT(!test.request.poll(test.fixture.getWaitScope()));

  lock.fulfiller->fulfill();
  // A Durable Object returns the failure to its caller.
  auto exception =
      kj::runCatchingExceptions([&]() { test.request.wait(test.fixture.getWaitScope()); });
  KJ_EXPECT(KJ_ASSERT_NONNULL(exception).getType() == kj::Exception::Type::DISCONNECTED);
  KJ_EXPECT(test.outcome() == EventOutcome::RESPONSE_STREAM_DISCONNECTED);
  blocker.wait(test.fixture.getWaitScope());
}

KJ_TEST("output gate failure replaces a local WebSocket disconnect") {
  auto pipe = kj::newTwoWayPipe();
  LocalWebSocketRequest test(
      kj::newWebSocket(kj::mv(pipe.ends[0]), kj::none), WorkerClose::NONE, WorkerHost::ACTOR);
  auto peer = kj::mv(pipe.ends[1]);
  KJ_ASSERT(test.response.statusCode == 101);

  // Storage work started after the 101 holds an output lock when the peer disconnects.
  auto lock = kj::newPromiseAndFulfiller<void>();
  auto blocker = test.fixture.getActor().getOutputGate().lockWhile(kj::mv(lock.promise), nullptr);
  peer = nullptr;
  test.fixture.pollEventLoop();
  KJ_ASSERT(!test.request.poll(test.fixture.getWaitScope()));

  // The gate failure ends the request in place of the disconnect, so the request handler logs it.
  KJ_EXPECT_LOG(ERROR, "output gate failed");
  lock.fulfiller->reject(KJ_EXCEPTION(OVERLOADED, "output gate failed"));
  auto exception =
      kj::runCatchingExceptions([&]() { test.request.wait(test.fixture.getWaitScope()); });
  KJ_EXPECT(KJ_ASSERT_NONNULL(exception).getType() == kj::Exception::Type::OVERLOADED);
  KJ_EXPECT(test.outcome() == EventOutcome::INTERNAL_ERROR);
  KJ_EXPECT_THROW_MESSAGE("output gate failed", blocker.wait(test.fixture.getWaitScope()));
}

KJ_TEST("local WebSocket protocol error is reported as an exception") {
  auto pipe = kj::newTwoWayPipe();
  LocalWebSocketRequest test(kj::newWebSocket(kj::mv(pipe.ends[0]), kj::none));
  auto peer = kj::mv(pipe.ends[1]);
  KJ_ASSERT(test.response.statusCode == 101);
  KJ_EXPECT(!test.request.poll(test.fixture.getWaitScope()));

  // Consume the server's Close reply so that its write can complete.
  auto peerOutput = peer->readAllBytes().eagerlyEvaluate(nullptr);

  // The internal error is logged once when converted for the JavaScript error event, and once as
  // the request handler's uncaught exception.
  KJ_EXPECT_LOG(ERROR, "WebSocket protocol error");
  KJ_EXPECT_LOG(ERROR, "WebSocket protocol error");

  // A masked, empty text frame with the reserved RSV2 bit set violates the protocol.
  static constexpr kj::byte invalidFrame[] = {0xa1, 0x80, 0, 0, 0, 0};
  peer->write(kj::arrayPtr(invalidFrame)).wait(test.fixture.getWaitScope());
  test.finish();

  KJ_EXPECT(getJsEvents(test.fixture) == "error;");
  KJ_EXPECT(test.outcome() == EventOutcome::EXCEPTION);
}

KJ_TEST("local WebSocket transport failure ends the request without waiting for the peer") {
  bool transportDestroyed = false;
  auto transportOwn = kj::heap<ControlledWebSocket>(transportDestroyed);
  auto& transport = *transportOwn;
  LocalWebSocketRequest test(kj::mv(transportOwn), WorkerClose::ON_ACCEPT);
  KJ_ASSERT(test.response.statusCode == 101);

  // The Worker's Close reaches the transport, which fails to send it while the incoming pump is
  // still waiting for a message. The failure alone ends the session and releases the transport.
  KJ_EXPECT_LOG(ERROR, "transport close failed");
  KJ_EXPECT_LOG(ERROR, "transport close failed");
  transport.closeResult.reject(KJ_EXCEPTION(FAILED, "transport close failed"));
  test.fixture.pollEventLoop();
  KJ_ASSERT(test.request.poll(test.fixture.getWaitScope()));
  KJ_EXPECT(transportDestroyed);
  test.finish();

  KJ_EXPECT(test.outcome() == EventOutcome::EXCEPTION);
}

KJ_TEST("a disconnect while sending a local WebSocket close reply is not a clean close") {
  bool transportDestroyed = false;
  auto transportOwn = kj::heap<ControlledWebSocket>(
      transportDestroyed, kj::WebSocket::Close{1000, kj::str("done")});
  auto& transport = *transportOwn;
  LocalWebSocketRequest test(kj::mv(transportOwn), WorkerClose::ON_CLOSE);
  KJ_ASSERT(test.response.statusCode == 101);
  KJ_EXPECT(getJsEvents(test.fixture) == "close:1000:true;");
  KJ_EXPECT(!test.request.poll(test.fixture.getWaitScope()));

  transport.closeResult.reject(KJ_EXCEPTION(DISCONNECTED, "peer left before the reply"));
  test.finish();
  KJ_EXPECT(transportDestroyed);
  KJ_EXPECT(test.outcome() == EventOutcome::RESPONSE_STREAM_DISCONNECTED);
}

// When the peer transport is dropped relative to the abort. Both happen before the event loop
// runs again.
enum class PeerDrop { BEFORE_ABORT, AFTER_ABORT };

// Aborts the IoContext of a live coupled request and returns the request's outcome.
EventOutcome abortCoupledRequest(kj::Exception reason, PeerDrop peerDrop) {
  auto pipe = kj::newTwoWayPipe();
  LocalWebSocketRequest test(kj::newWebSocket(kj::mv(pipe.ends[0]), kj::none));
  auto peer = kj::mv(pipe.ends[1]);
  KJ_ASSERT(test.response.statusCode == 101);
  KJ_ASSERT(!test.request.poll(test.fixture.getWaitScope()));

  auto& context = KJ_ASSERT_NONNULL(test.observer->coupledContext);
  if (peerDrop == PeerDrop::BEFORE_ABORT) {
    peer = nullptr;
  }
  context.abort(kj::mv(reason));
  peer = nullptr;
  test.finish();
  return test.outcome();
}

kj::Exception cpuLimitException() {
  auto exception = KJ_EXCEPTION(OVERLOADED, "worker_do_not_log; script exceeded its CPU limit");
  exception.setDetail(CPU_LIMIT_DETAIL_ID, kj::heapArray<kj::byte>(0));
  return exception;
}

KJ_TEST("ordinary WebSocket abort reaches both an idle subscription and a blocked close") {
  for (bool closing: {false, true}) {
    bool destroyed = false;
    auto socket = kj::heap<SubscribedWebSocket>(destroyed);
    auto& transport = *socket;
    DirectWebSocketRequest test(kj::mv(socket), "listen");
    KJ_ASSERT(transport.listening());
    if (closing) {
      transport.deliver(kj::WebSocket::Close{1000, kj::str("done")});
      test.fixture.pollEventLoop();
      KJ_ASSERT(!destroyed && !transport.listening());
      KJ_EXPECT(!test.endpoint.poll(test.fixture.getWaitScope()));
    }
    auto& context = KJ_ASSERT_NONNULL(test.observer->coupledContext);
    context.abort(cpuLimitException());
    KJ_EXPECT(!destroyed);
    auto failure = test.settle();
    KJ_EXPECT(destroyed);
    KJ_EXPECT(KJ_ASSERT_NONNULL(failure).getDetail(CPU_LIMIT_DETAIL_ID) != kj::none);
    KJ_EXPECT(test.observer->failureCount == 1);
    KJ_EXPECT(KJ_ASSERT_NONNULL(test.observer->outcome) == EventOutcome::EXCEEDED_CPU);
    KJ_EXPECT(getJsEvents(test.fixture) == (closing ? "close:1000;" : ""));
  }
}

KJ_TEST("ctx.abort in an ordinary WebSocket listener cancels its own subscription asynchronously") {
  bool destroyed = false;
  auto socket = kj::heap<SubscribedWebSocket>(destroyed);
  auto& transport = *socket;
  DirectWebSocketRequest test(kj::mv(socket), "listen");
  transport.deliver(kj::str("abort"));
  auto failure = test.settle();
  KJ_EXPECT(destroyed);
  KJ_EXPECT(KJ_ASSERT_NONNULL(failure).getDescription().contains("listener aborted its context"));
  KJ_EXPECT(test.observer->failureCount == 1);
  KJ_EXPECT(getJsEvents(test.fixture) == "message;");
}

KJ_TEST("dropping a subscribed WebSocket unlinks the abort target before request drain") {
  bool destroyed = false;
  DirectWebSocketRequest test(kj::heap<SubscribedWebSocket>(destroyed), "listen");
  auto context = kj::addRef(KJ_ASSERT_NONNULL(test.observer->coupledContext));
  test.endpoint = nullptr;
  KJ_EXPECT(destroyed);
  test.fixture.pollEventLoop();
  auto events = getJsEvents(test.fixture);
  KJ_EXPECT(events.contains("abort;") && events.contains("close:1006;"), events);
  context->abort(cpuLimitException());
  KJ_EXPECT(test.observer->failureCount == 0);
}

KJ_TEST("a send on an unbound pair cannot keep the aborted request alive") {
  bool destroyed = false;
  DirectWebSocketRequest test(kj::heap<ControlledWebSocket>(destroyed), "framesUnbound");
  auto& context = KJ_ASSERT_NONNULL(test.observer->coupledContext);
  auto weak = context.getWeakRef();
  KJ_ASSERT(getJsEvents(test.fixture) == "queued;" && weak->tryGet() != kj::none);
  context.abort(cpuLimitException());
  auto failure = test.settle();
  KJ_EXPECT(KJ_ASSERT_NONNULL(failure).getDetail(CPU_LIMIT_DETAIL_ID) != kj::none);
  KJ_EXPECT(destroyed && test.observer->failureCount == 1);
  KJ_EXPECT(weak->tryGet() == kj::none);
}

KJ_TEST("ordinary socket abort reaches both an idle receive and a blocked close") {
  for (bool closing: {false, true}) {
    bool destroyed = false;
    kj::Maybe<kj::WebSocket::Close> close;
    if (closing) close = kj::WebSocket::Close{1000, kj::str("done")};
    DirectWebSocketRequest test(
        kj::heap<ControlledWebSocket>(destroyed, kj::mv(close)), "listen");
    KJ_ASSERT_NONNULL(test.observer->coupledContext).abort(cpuLimitException());
    KJ_EXPECT(!destroyed);
    auto failure = test.settle();
    KJ_EXPECT(destroyed);
    KJ_EXPECT(KJ_ASSERT_NONNULL(failure).getDetail(CPU_LIMIT_DETAIL_ID) != kj::none);
    KJ_EXPECT(test.observer->failureCount == 1);
    KJ_EXPECT(KJ_ASSERT_NONNULL(test.observer->outcome) == EventOutcome::EXCEEDED_CPU);
    KJ_EXPECT(getJsEvents(test.fixture) == (closing ? "close:1000;" : ""));
  }
}

KJ_TEST("ctx.abort in an ordinary socket listener stops the current turn") {
  auto pipe = kj::newTwoWayPipe();
  DirectWebSocketRequest test(kj::newWebSocket(kj::mv(pipe.ends[0]), kj::none), "listen");
  auto peer = kj::newWebSocket(kj::mv(pipe.ends[1]), kj::none);
  peer->send("abort"_kj).wait(test.fixture.getWaitScope());
  auto failure = test.settle();
  KJ_EXPECT(KJ_ASSERT_NONNULL(failure).getDescription().contains("listener aborted its context"));
  KJ_EXPECT(test.observer->failureCount == 1);
  KJ_EXPECT(getJsEvents(test.fixture) == "message;");
}

KJ_TEST("an ordinary WebSocket close reply failure does not override a concurrent abort") {
  for (bool abort: {true, false}) {
    bool destroyed = false;
    auto socket = kj::heap<ControlledWebSocket>(
        destroyed, kj::WebSocket::Close{1000, kj::str("done")});
    auto& control = *socket;
    DirectWebSocketRequest test(kj::mv(socket), "listen");
    KJ_EXPECT(getJsEvents(test.fixture) == "close:1000;");
    control.closeResult.reject(KJ_EXCEPTION(DISCONNECTED, "client dropped during the reply"));
    if (abort) KJ_ASSERT_NONNULL(test.observer->coupledContext).abort(cpuLimitException());
    auto failure = test.settle();
    KJ_EXPECT(destroyed);
    KJ_EXPECT(failure != kj::none);
    auto outcome = abort ? EventOutcome::EXCEEDED_CPU : EventOutcome::RESPONSE_STREAM_DISCONNECTED;
    KJ_EXPECT(KJ_ASSERT_NONNULL(test.observer->outcome) == outcome);
  }
}

KJ_TEST("aborting a coupled local WebSocket request reports the abort") {
  KJ_EXPECT(abortCoupledRequest(KJ_EXCEPTION(DISCONNECTED, "test abort"), PeerDrop::AFTER_ABORT) ==
      EventOutcome::EXCEPTION);
  KJ_EXPECT(abortCoupledRequest(cpuLimitException(), PeerDrop::AFTER_ABORT) ==
      EventOutcome::EXCEEDED_CPU);
}

KJ_TEST("an abort concurrent with a local WebSocket close reply failure retains its outcome") {
  bool transportDestroyed = false;
  auto transportOwn = kj::heap<ControlledWebSocket>(
      transportDestroyed, kj::WebSocket::Close{1000, kj::str("done")});
  auto& transport = *transportOwn;
  LocalWebSocketRequest test(kj::mv(transportOwn), WorkerClose::ON_CLOSE);
  KJ_ASSERT(test.response.statusCode == 101);
  KJ_EXPECT(getJsEvents(test.fixture) == "close:1000:true;");
  KJ_EXPECT(!test.request.poll(test.fixture.getWaitScope()));

  transport.closeResult.reject(KJ_EXCEPTION(DISCONNECTED, "peer left before the reply"));
  KJ_ASSERT_NONNULL(test.observer->coupledContext).abort(cpuLimitException());
  test.finish();
  KJ_EXPECT(transportDestroyed);
  KJ_EXPECT(test.outcome() == EventOutcome::EXCEEDED_CPU);
}

KJ_TEST("an abort pending with a peer disconnect reports the abort") {
  KJ_EXPECT(abortCoupledRequest(KJ_EXCEPTION(DISCONNECTED, "test abort"), PeerDrop::BEFORE_ABORT) ==
      EventOutcome::EXCEPTION);
  KJ_EXPECT(abortCoupledRequest(cpuLimitException(), PeerDrop::BEFORE_ABORT) ==
      EventOutcome::EXCEEDED_CPU);
}

// When an actor's output lock is released relative to an abort of its coupled request, which is
// waiting for that lock after a peer disconnect. Both happen before the event loop runs again.
enum class LockRelease { BEFORE_ABORT, AFTER_ABORT };

// Aborts a coupled Durable Object request while its disconnect waits for an output lock, and
// returns the request's outcome.
EventOutcome abortWhileAwaitingOutputLock(kj::Exception reason, LockRelease lockRelease) {
  auto pipe = kj::newTwoWayPipe();
  LocalWebSocketRequest test(
      kj::newWebSocket(kj::mv(pipe.ends[0]), kj::none), WorkerClose::NONE, WorkerHost::ACTOR);
  auto peer = kj::mv(pipe.ends[1]);
  KJ_ASSERT(test.response.statusCode == 101);

  auto lock = kj::newPromiseAndFulfiller<void>();
  auto blocker = test.fixture.getActor().getOutputGate().lockWhile(kj::mv(lock.promise), nullptr);
  peer = nullptr;
  test.fixture.pollEventLoop();
  KJ_ASSERT(!test.request.poll(test.fixture.getWaitScope()));

  auto& context = KJ_ASSERT_NONNULL(test.observer->coupledContext);
  if (lockRelease == LockRelease::BEFORE_ABORT) {
    lock.fulfiller->fulfill();
    context.abort(kj::mv(reason));
  } else {
    context.abort(kj::mv(reason));
    lock.fulfiller->fulfill();
  }

  // A Durable Object returns the failure to its caller.
  KJ_EXPECT(kj::runCatchingExceptions([&]() { test.request.wait(test.fixture.getWaitScope()); }) !=
      kj::none);
  blocker.wait(test.fixture.getWaitScope());
  return test.outcome();
}

KJ_TEST("an abort while a coupled local WebSocket waits for output locks reports the abort") {
  for (auto lockRelease: {LockRelease::BEFORE_ABORT, LockRelease::AFTER_ABORT}) {
    KJ_EXPECT(abortWhileAwaitingOutputLock(KJ_EXCEPTION(DISCONNECTED, "test abort"), lockRelease) ==
        EventOutcome::EXCEPTION);
    KJ_EXPECT(abortWhileAwaitingOutputLock(cpuLimitException(), lockRelease) ==
        EventOutcome::EXCEEDED_CPU);
  }
}

// Accepts a WebSocket from a regular Worker behind a real kj::HttpServer, then kills the isolate
// as a CPU-limit kill lands right after the response was sent. The handler returns a WebSocket
// response while a user microtask that spins is queued behind the continuation that sends the
// response. Once that microtask starts spinning, another thread terminates execution, as the CPU
// limiter does, and V8 discards the rest of the microtask queue.
//
// The script checks whether the WebSocket was accepted in a chain of microtasks, one at a time,
// and spins on the first check after acceptance. A check is always queued ahead of whatever the
// send queues, so the kill lands before any later microtask, such as one that would hand the
// response to KJ, regardless of how many microtasks the runtime takes to send it.
struct CpuLimitKillAfterWebSocketAccept {
  // Spins even if the WebSocket is never accepted, so that the test fails instead of hanging.
  static constexpr auto source = R"(
    globalThis.accepted = false;
    export default {
      async fetch(request, env, ctx) {
        const [client, server] = Object.values(new WebSocketPair());
        server.accept();
        let checks = 0;
        const spinOnceAccepted = () => {
          if (globalThis.accepted || ++checks > 100) {
            signalSpinning();
            for (;;) {}
          } else {
            queueMicrotask(spinOnceAccepted);
          }
        };
        queueMicrotask(spinOnceAccepted);
        return new Response(null, {status: 101, webSocket: client});
      }
    };
  )"_kj;

  // Declared before `fixture`, whose isolate holds a callback that refers to it.
  std::atomic<bool> spinning{false};
  TestFixture fixture{TestFixture::SetupParams{.mainModuleSource = source}};
  HttpServerHarness harness{fixture};
  EntrypointHttpService& service = harness.service;

  // Sends the upgrade request and returns once execution has been terminated. Returns the
  // IoContext that accepted the WebSocket; the IoContext has not been aborted yet.
  IoContext& acceptThenKill() {
    v8::Isolate* isolate;
    fixture.runInIoContext([&](const TestFixture::Environment& environment) {
      isolate = environment.isolate;
      auto& js = environment.js;
      // Once the microtask signals, it is about to spin.
      jsg::JsObject(js.v8Context()->Global())
          .set(js, "signalSpinning"_kj,
              jsg::JsValue(js.wrapSimpleFunction(
                  js.v8Context(), [this](jsg::Lock&, const v8::FunctionCallbackInfo<v8::Value>&) {
        spinning.store(true, std::memory_order_release);
      })));
    });

    {
      kj::Thread killer([isolate, this]() {
        // The deadline only keeps the test from hanging if the microtask never runs.
        auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(10);
        while (!spinning.load(std::memory_order_acquire) &&
            std::chrono::steady_clock::now() < deadline) {
          std::this_thread::sleep_for(std::chrono::milliseconds(1));
        }
        isolate->TerminateExecution();
      });
      harness.sendUpgrade(fixture.getWaitScope());
      fixture.pollEventLoop();
    }

    KJ_ASSERT(service.accepted.load());
    KJ_EXPECT(!service.webSocketDestroyed);
    return KJ_ASSERT_NONNULL(KJ_ASSERT_NONNULL(service.acceptingContext)->tryGet());
  }
};

KJ_TEST("WebSocket accepted before a CPU-limit kill is destroyed before the request completes") {
  // The IoContext is aborted after the kill, as it is when a limit is exceeded. kj::HttpServer
  // aborts the process if the accepted WebSocket is still alive when the request handler
  // completes, so the WebSocket must be owned by the request's promise chain rather than by the
  // IoContext, whose teardown runs later.
  CpuLimitKillAfterWebSocketAccept test;
  auto& context = test.acceptThenKill();

  KJ_EXPECT_LOG(ERROR, "execution limit exceeded");
  KJ_EXPECT_LOG(ERROR, "execution limit exceeded");
  KJ_EXPECT_LOG(ERROR, "execution limit exceeded");
  context.abort(KJ_EXCEPTION(OVERLOADED, "execution limit exceeded"));
  test.harness.listenTask.wait(test.fixture.getWaitScope());
  KJ_EXPECT(test.service.webSocketDestroyed);
}

KJ_TEST("WebSocket accepted before a CPU-limit kill is destroyed when the client disconnects") {
  // The client disconnects before the IoContext is aborted. kj::HttpServer then cancels the
  // request handler and destroys the connection without checking that the WebSocket is gone.
  // The accepted WebSocket refers to that connection, so it must be destroyed by the
  // cancellation, not later when the IoContext, kept alive while it drains, is torn down.
  CpuLimitKillAfterWebSocketAccept test;
  auto& context = test.acceptThenKill();

  test.harness.pipe.ends[1] = nullptr;
  test.harness.listenTask.wait(test.fixture.getWaitScope());
  KJ_EXPECT(test.service.webSocketDestroyed);

  KJ_EXPECT_LOG(ERROR, "execution limit exceeded");
  context.abort(KJ_EXCEPTION(OVERLOADED, "execution limit exceeded"));
  test.fixture.pollEventLoop();
}

KJ_TEST("output gate failure replaces an earlier handler failure") {
  static constexpr auto source = R"(
    export default {
      fetch() { throw new Error("handler failed"); }
    };
  )"_kj;

  auto observer = kj::refcounted<RecordingObserver>();
  TestFixture fixture(TestFixture::SetupParams{
    .mainModuleSource = source,
    .actorId = Worker::Actor::Id(kj::str("output-gate-test")),
    .useRealTimers = false,
    .requestObserverFactory = kj::Function<kj::Own<RequestObserver>()>(
        [&observer]() -> kj::Own<RequestObserver> { return kj::addRef(*observer); }),
  });

  auto gatePaf = kj::newPromiseAndFulfiller<void>();
  auto blocker = fixture.getActor().getOutputGate().lockWhile(kj::mv(gatePaf.promise), nullptr);
  auto entrypoint = fixture.makeWorkerEntrypoint();
  kj::HttpHeaderTable headerTable;
  kj::HttpHeaders headers(headerTable);
  kj::NullStream requestBody;
  TestResponse response;
  auto request =
      entrypoint->request(
                    kj::HttpMethod::GET, "https://example.com", headers, requestBody, response)
          .eagerlyEvaluate(nullptr);

  fixture.pollEventLoop();
  gatePaf.fulfiller->reject(KJ_EXCEPTION(OVERLOADED, "output gate failed"));

  auto exception = kj::runCatchingExceptions([&]() { request.wait(fixture.getWaitScope()); });

  auto& e = KJ_ASSERT_NONNULL(exception);
  KJ_EXPECT(e.getType() == kj::Exception::Type::OVERLOADED);
  KJ_EXPECT(e.getDetail(WORKER_REQUEST_DELIVERED_DETAIL_ID) != kj::none);
  KJ_EXPECT(KJ_ASSERT_NONNULL(observer->outcome) == EventOutcome::INTERNAL_ERROR);
  KJ_EXPECT(observer->failureCount == 1);

  KJ_EXPECT_THROW_MESSAGE("output gate failed", blocker.wait(fixture.getWaitScope()));
}

}  // namespace
}  // namespace workerd
