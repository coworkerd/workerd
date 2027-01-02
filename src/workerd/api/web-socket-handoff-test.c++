// Copyright (c) 2017-2022 Cloudflare, Inc.
// Licensed under the Apache 2.0 license found in the LICENSE file or at:
//     https://opensource.org/licenses/Apache-2.0

#include "deferred-proxy.h"
#include "http.h"
#include "js-abort-signal.h"
#include "web-socket.h"

#include <workerd/io/io-context.h>
#include <workerd/io/worker-interface.h>
#include <workerd/jsg/script.h>
#include <workerd/tests/test-fixture.h>

#include <kj/async-io.h>
#include <kj/test.h>

namespace workerd::api {
namespace {

constexpr auto MARKER = "x-coworkerd-managed-socket"_kj;
constexpr auto TOKEN = "0123456789abcdef0123456789abcdef"_kj;
constexpr auto OFFER = "handoff:0123456789abcdef0123456789abcdef"_kj;

class OfferedSocket final: public WorkerInterface {
 public:
  OfferedSocket(kj::StringPtr marker, kj::Own<kj::WebSocket>& held): marker(marker), held(held) {}

  kj::Promise<void> request(kj::HttpMethod,
      kj::StringPtr,
      const kj::HttpHeaders& headers,
      kj::AsyncInputStream&,
      kj::HttpService::Response& response) override {
    KJ_REQUIRE(headers.isWebSocket());
    auto upgrade = headers.cloneShallow();
    upgrade.clear();
    if (marker.size() != 0) upgrade.addPtrPtr(MARKER, marker);
    held = response.acceptWebSocket(upgrade);
    return kj::READY_NOW;
  }

  kj::Promise<void> connect(kj::StringPtr,
      const kj::HttpHeaders&,
      kj::AsyncIoStream&,
      ConnectResponse&,
      kj::HttpConnectSettings) override {
    KJ_UNIMPLEMENTED("test target only accepts WebSocket upgrades");
  }
  kj::Promise<void> prewarm(kj::StringPtr) override {
    return kj::READY_NOW;
  }
  kj::Promise<ScheduledResult> runScheduled(kj::Date, kj::StringPtr) override {
    KJ_UNIMPLEMENTED("test target only accepts WebSocket upgrades");
  }
  kj::Promise<AlarmResult> runAlarm(kj::Date, uint32_t) override {
    KJ_UNIMPLEMENTED("test target only accepts WebSocket upgrades");
  }
  kj::Promise<CustomEvent::Result> customEvent(kj::Own<CustomEvent> event) override {
    return event->notSupported();
  }

 private:
  kj::StringPtr marker;
  kj::Own<kj::WebSocket>& held;
};

class OfferFactory final: public Fetcher::OutgoingFactory {
 public:
  OfferFactory(bool actorStub, kj::StringPtr offer, kj::Own<kj::WebSocket>& held)
      : actorStub(actorStub), offer(offer), held(held) {}

  Result newSingleUseClient(kj::Maybe<kj::String>, MakeUserSpanParent) override {
    return {.client = kj::heap<OfferedSocket>(offer, held), .spanParents = kj::none};
  }

  kj::Maybe<ActorCallTargetRetryable> getActorTargetRetryability() const override {
    if (actorStub) return ActorCallTargetRetryable::NO;
    return kj::none;
  }

 private:
  bool actorStub;
  kj::StringPtr offer;
  kj::Own<kj::WebSocket>& held;
};

class CapturedUpgrade final: public kj::HttpService::Response {
 public:
  kj::Own<kj::AsyncOutputStream> send(
      uint, kj::StringPtr, const kj::HttpHeaders&, kj::Maybe<uint64_t>) override {
    KJ_FAIL_REQUIRE("expected an accepted WebSocket");
  }

  kj::Own<kj::WebSocket> acceptWebSocket(const kj::HttpHeaders& headers) override {
    headers.forEach([&](kj::StringPtr name, kj::StringPtr value) {
      if (name == MARKER) marker = kj::str(value);
    });
    auto pipe = kj::newWebSocketPipe();
    client = kj::mv(pipe.ends[0]);
    return kj::mv(pipe.ends[1]);
  }

  kj::Own<kj::WebSocket> client;
  kj::String marker;
};

struct UpgradeOptions {
  kj::StringPtr offer = OFFER;
  kj::StringPtr edit = ""_kj;
  bool actorStub = true;
  bool actorContext = false;
  bool withSignal = false;
  bool addApplicationMarker = false;
};

struct ObservedUpgrade {
  kj::String eligibleOffer;
  kj::String forwardedMarker;
  bool propertyTrapRan;
};

ObservedUpgrade checkUpgrade(UpgradeOptions options = {}) {
  TestFixture::SetupParams params;
  if (options.actorContext) params.actorId = Worker::Actor::Id(kj::str("socket-handoff-test"));
  TestFixture fixture(kj::mv(params));
  CapturedUpgrade outbound;
  kj::Own<kj::WebSocket> upstream;
  kj::String eligibleOffer;

  fixture.runInIoContext([&](const TestFixture::Environment& env) {
    auto& js = env.js;
    auto fetcher = js.alloc<Fetcher>(
        env.context.addObject<Fetcher::OutgoingFactory>(
            kj::heap<OfferFactory>(options.actorStub, options.offer, upstream)),
        Fetcher::RequiresHostAndProtocol::YES);
    RequestInitializerDict init;
    init.headers = jsg::Dict<kj::String, kj::String>{
      .fields = kj::arr(jsg::Dict<kj::String, kj::String>::Field{
        .name = kj::str("Upgrade"), .value = kj::str("websocket")}),
    };
    if (options.withSignal) init.signal = JsAbortSignal::create(js);
    auto fetched = fetcher->fetch(js, kj::str("https://socket.test/"), kj::mv(init));
    auto sent = fetched.then(js, [&options, &outbound, &eligibleOffer](
                                     jsg::Lock& js, jsg::Ref<Response> response) {
      auto code = kj::str("((reply) => {",
          "if (reply.headers.has('x-coworkerd-managed-socket')) throw new Error('offer exposed');",
          "const socket = reply.webSocket;",
          "const outgoing = new Response(null, { status: 101, webSocket: socket });",
          options.addApplicationMarker
              ? "outgoing.headers.set('x-coworkerd-managed-socket', 'handoff:0123456789abcdef0123456789abcdef');"
              : "",
          options.edit, "return outgoing; })");
      auto edit = KJ_REQUIRE_NONNULL(jsg::NonModuleScript::compile(js, code, "socket-handoff-test.js"_kj)
                                         .runAndReturn(js)
                                         .tryCast<jsg::JsFunction>());
      auto& handler = KJ_REQUIRE_NONNULL(js.tryGetTypeHandler<jsg::Ref<Response>>());
      auto outgoing = KJ_REQUIRE_NONNULL(
          handler.tryUnwrap(js, edit.call(js, js.undefined(), jsg::JsValue(handler.wrap(js, kj::mv(response))))));
      auto socket = KJ_REQUIRE_NONNULL(outgoing->getWebSocket(js));
      eligibleOffer = kj::str(socket->getUntouchedNodeHandoffOffer(js));
      return IoContext::current().awaitIo(js,
          outgoing->send(js, outbound, {.allowWebSocket = true}, kj::none).ignoreResult());
    });
    return env.context.awaitJs(js, kj::mv(sent)).attach(kj::mv(fetcher));
  });

  bool propertyTrapRan = fixture.runInIoContext([](const TestFixture::Environment& env) {
    auto value = env.js.global().get(env.js, "handoffPropertyTrap"_kj);
    return value.strictEquals(env.js.boolean(true));
  });
  KJ_ASSERT(outbound.client.get() != nullptr, "the normal 101 still happened");
  return {kj::mv(eligibleOffer), kj::mv(outbound.marker), propertyTrapRan};
}

void expectOrdinaryUpgrade(UpgradeOptions options) {
  auto observed = checkUpgrade(options);
  KJ_EXPECT(observed.eligibleOffer.size() == 0);
  KJ_EXPECT(observed.forwardedMarker.size() == 0);
  KJ_EXPECT(!observed.propertyTrapRan);
}

KJ_TEST("node socket handoff follows an untouched actor stub WebSocket through Response") {
  auto observed = checkUpgrade();
  KJ_EXPECT(observed.eligibleOffer == TOKEN);
  KJ_EXPECT(observed.forwardedMarker == OFFER);
}

KJ_TEST("node socket handoff recognizes the original prototype after constructor.prototype changes") {
  auto observed = checkUpgrade({.edit = R"JS(
    const original = Object.getPrototypeOf(socket);
    if (!Reflect.set(WebSocket, 'prototype', {}) || WebSocket.prototype === original) {
      throw new Error('expected to replace the public constructor prototype');
    }
  )JS"_kj});
  KJ_EXPECT(observed.eligibleOffer == TOKEN);
  KJ_EXPECT(observed.forwardedMarker == OFFER);
}

KJ_TEST("node socket handoff declines a WebSocket with an own event handler") {
  expectOrdinaryUpgrade({.edit = R"JS(
    Object.defineProperty(socket, 'onmessage', { value: () => {} });
    if (!Object.hasOwn(socket, 'onmessage')) throw new Error('expected own handler');
  )JS"_kj});
}

KJ_TEST("node socket handoff declines a WebSocket after an event listener was removed") {
  expectOrdinaryUpgrade({.edit = R"JS(
    const listener = () => {};
    socket.addEventListener('message', listener);
    socket.removeEventListener('message', listener);
  )JS"_kj});
}

KJ_TEST("node socket handoff declines a WebSocket after its IDL event handler was set") {
  expectOrdinaryUpgrade({.edit = R"JS(
    const handler = () => {};
    socket.onmessage = handler;
    if (socket.onmessage !== handler || Object.hasOwn(socket, 'onmessage')) {
      throw new Error('expected a registered WebSocket event handler');
    }
    socket.onmessage = null;
  )JS"_kj});
}

KJ_TEST("node socket handoff declines an overridden WebSocket prototype handler without calling it") {
  expectOrdinaryUpgrade({.edit = R"JS(
    Object.defineProperty(Object.getPrototypeOf(socket), 'onmessage', {
      get() {
        globalThis.handoffPropertyTrap = true;
        throw new Error('unexpected event handler lookup');
      },
    });
  )JS"_kj});
}

KJ_TEST("node socket handoff declines a WebSocket with an inherited event handler") {
  expectOrdinaryUpgrade({.edit = R"JS(
    Object.setPrototypeOf(socket, Object.create(Object.getPrototypeOf(socket), {
      onmessage: { value: () => {} },
    }));
  )JS"_kj});
}

KJ_TEST("node socket handoff declines a Proxy prototype without calling its trap") {
  expectOrdinaryUpgrade({.edit = R"JS(
    Object.setPrototypeOf(socket, new Proxy(Object.getPrototypeOf(socket), {
      getOwnPropertyDescriptor() {
        globalThis.handoffPropertyTrap = true;
        throw new Error('unexpected property lookup');
      },
    }));
  )JS"_kj});
}

KJ_TEST("node socket handoff declines a fetch with a supplied signal") {
  expectOrdinaryUpgrade({.withSignal = true});
}

KJ_TEST("node socket handoff declines an offer received inside a Durable Object") {
  expectOrdinaryUpgrade({.actorContext = true});
}

KJ_TEST("node socket handoff declines an offer received from a non-actor fetcher") {
  expectOrdinaryUpgrade({.actorStub = false});
}

KJ_TEST("node socket handoff declines an offer with the wrong length") {
  expectOrdinaryUpgrade({.offer = "handoff:0123456789abcdef"_kj});
}

KJ_TEST("node socket handoff declines an offer with the wrong alphabet") {
  expectOrdinaryUpgrade({.offer = "handoff:0123456789abcdef0123456789abcdeF"_kj});
}

KJ_TEST("node socket handoff strips a Worker's application response marker") {
  expectOrdinaryUpgrade({.offer = ""_kj, .addApplicationMarker = true});
}

KJ_TEST("node socket handoff strips a Durable Object's application response marker") {
  expectOrdinaryUpgrade({.offer = ""_kj, .actorContext = true, .addApplicationMarker = true});
}

}  // namespace
}  // namespace workerd::api
