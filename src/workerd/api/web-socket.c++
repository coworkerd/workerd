// Copyright (c) 2017-2022 Cloudflare, Inc.
// Licensed under the Apache 2.0 license found in the LICENSE file or at:
//     https://opensource.org/licenses/Apache-2.0

#include "web-socket.h"

#include "blob.h"
#include "events.h"
#include "util.h"

#include <workerd/io/features.h>
#include <workerd/io/io-context.h>
#include <workerd/io/web-socket-events.h>
#include <workerd/io/worker.h>
#include <workerd/jsg/jsg.h>
#include <workerd/jsg/url.h>

// TODO(EW-10817): Re-enable the autogate consultation in WebSocket::acceptAsHibernatable() and
// in the revival ctor below when the HibernatableWebSocketAdapter path is functional. The
// commented-out helpers are also waiting on that.
//
// #include "hibernatable-adapter.h"
#include <workerd/util/autogate.h>
#include <workerd/util/sentry.h>
#include <workerd/util/strings.h>

#include <kj/compat/url.h>

namespace workerd::api {

namespace {

class NodeHandoffSocket final: public kj::WebSocket {
 public:
  NodeHandoffSocket(kj::Own<kj::WebSocket> inner,
      kj::String proof,
      kj::Own<kj::PromiseFulfiller<void>> committed)
      : inner(kj::mv(inner)), proof(kj::mv(proof)), committed(kj::mv(committed)) {}

  kj::Promise<void> send(kj::ArrayPtr<const byte> message) override {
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
  uint64_t sentByteCount() override {
    return inner->sentByteCount();
  }
  uint64_t receivedByteCount() override {
    return inner->receivedByteCount();
  }
  kj::Maybe<kj::String> getPreferredExtensions(ExtensionsContext context) override {
    return inner->getPreferredExtensions(context);
  }
  kj::Promise<Message> receive(size_t limit) override {
    auto message = co_await inner->receive(limit);
    KJ_IF_SOME(close, message.tryGet<Close>()) {
      // The node sends this close on the retired response bridge after commit.
      // The proof is private to the bridge and the original Binding socket.
      if (close.code == 1000 && close.reason == proof && committed->isWaiting()) {
        committed->fulfill();
        co_await kj::Promise<void>(kj::NEVER_DONE);
      }
    }
    co_return message;
  }

 private:
  kj::Own<kj::WebSocket> inner;
  kj::String proof;
  kj::Own<kj::PromiseFulfiller<void>> committed;
};

// Dispatches a UA-fired WebSocket event with spec semantics (listener exceptions are
// reported and the remaining listeners still run), then rethrows the first listener
// exception, if any, so the caller's fail-fast error path engages and errors out the
// WebSocket. When the compat flag is not set, falls back to PROPAGATE (the old behavior,
// where the first throwing listener ends the dispatch and the exception propagates directly).
void dispatchWithFailFast(jsg::Lock& js, WebSocket& shell, jsg::Ref<Event> event) {
  auto policy =
      EventTarget::effectiveExceptionPolicy(js, EventTarget::DispatchExceptionPolicy::REPORT);
  auto result = shell.dispatchEventImpl(js, kj::mv(event), policy);
  KJ_IF_SOME(exception, result.firstException) {
    js.throwException(exception.getHandle(js));
  }
}

// Dispatches a UA-fired WebSocket event report-only: listener exceptions are reported and
// the dispatch continues, with no further reaction. Used for the 'close' and 'error'
// events, which fire when the WebSocket is already closed or failed — erroring it out
// again is useless, and rethrowing would only re-surface an already-reported exception
// into terminal plumbing (and skip the cleanup that follows the dispatch). When the compat
// flag is not set, falls back to PROPAGATE (the old behavior).
void dispatchReportOnly(jsg::Lock& js, WebSocket& shell, jsg::Ref<Event> event) {
  shell.dispatchEventImpl(js, kj::mv(event),
      EventTarget::effectiveExceptionPolicy(js, EventTarget::DispatchExceptionPolicy::REPORT));
}

}  // namespace

namespace {

// Emits a perf-counter mark for a WebSocket event from the current in-scope point (the JS send()
// call or the readLoop message dispatch). No-op when not in an IoContext. The IsolateLimitEnforcer
// implementation captures the timestamp, so this side stays time-agnostic and works on every
// platform workerd builds for.
void markWebSocketPerfEvent(kj::LiteralStringConst name) {
  if (!IoContext::hasCurrent()) return;
  IoContext::current().getWorker().getIsolate().getLimitEnforcer().markPerfEvent(name);
}

}  // namespace

kj::StringPtr KJ_STRINGIFY(const LegacyWebSocketAdapter::NativeState& state) {
  // TODO(someday) We might care more about this `OneOf` than its which, that probably means
  // returning a kj::String instead.
  KJ_SWITCH_ONEOF(state) {
    KJ_CASE_ONEOF(ac, LegacyWebSocketAdapter::AwaitingConnection) return "AwaitingConnection";
    KJ_CASE_ONEOF(aaoc, LegacyWebSocketAdapter::AwaitingAcceptanceOrCoupling)
      return "AwaitingAcceptanceOrCoupling";
    KJ_CASE_ONEOF(a, LegacyWebSocketAdapter::Accepted) return "Accepted";
    KJ_CASE_ONEOF(r, LegacyWebSocketAdapter::Released) return "Released";
  }
  KJ_UNREACHABLE;
}

// TODO(EW-10817): Re-enable this helper alongside the autogate consultations below when
// HibernatableWebSocketAdapter is functional.
//
// namespace {
//
// // Adapter selection helper for the revival-from-hibernation path. When the
// // `hibernatable-websocket-refactor` autogate is enabled, returns a fresh
// // `HibernatableWebSocketAdapter`; otherwise returns the legacy adapter that owns the
// // pre-EW-10817 implementation.
// kj::Own<WebSocketAdapter> makeAdapterForHibernationRevival(jsg::Lock& js,
//     WebSocket& shell,
//     IoContext& ioContext,
//     kj::Rc<kj::WebSocket> ws,
//     WebSocket::HibernationPackage package) {
//   if (util::Autogate::isEnabled(util::AutogateKey::HIBERNATABLE_WEBSOCKET_REFACTOR)) {
//     return kj::heap<HibernatableWebSocketAdapter>(
//         js, shell, ioContext, kj::mv(ws), kj::mv(package));
//   }
//   return kj::heap<LegacyWebSocketAdapter>(js, shell, ioContext, kj::mv(ws), kj::mv(package));
// }
//
// }  // namespace

// =============================================================================
// WebSocket — JSG-facing shell. Constructors and destructor live here; every
// other method is a one-line delegator to `impl->method(...)` further down.
// =============================================================================

WebSocket::WebSocket(
    jsg::Lock& js, IoContext& ioContext, kj::Rc<kj::WebSocket> ws, HibernationPackage package)
    : impl(kj::heap<LegacyWebSocketAdapter>(js, *this, ioContext, kj::mv(ws), kj::mv(package))) {}

jsg::Ref<WebSocket> WebSocket::hibernatableFromNative(
    jsg::Lock& js, kj::Rc<kj::WebSocket> ws, HibernationPackage package) {
  return js.alloc<WebSocket>(js, IoContext::current(), kj::mv(ws), kj::mv(package));
}

WebSocket::WebSocket(jsg::Lock& js, kj::Own<kj::WebSocket> native)
    : impl(kj::heap<LegacyWebSocketAdapter>(js, *this, kj::mv(native))) {}

WebSocket::WebSocket(jsg::Lock& js, kj::String url)
    : impl(kj::heap<LegacyWebSocketAdapter>(js, *this, kj::mv(url))) {}

void WebSocket::accept(jsg::Lock& js, jsg::Optional<WebSocket::AcceptOptions> options) {
  JSG_REQUIRE(getStagedNodeUpgrade().size() == 0, DOMNotSupportedError,
      "A threaded hibernatable WebSocket must be returned in an HTTP upgrade.");
  impl->accept(js, kj::mv(options));
}

void WebSocket::send(
    jsg::Lock& js, kj::OneOf<kj::Array<byte>, jsg::Ref<Blob>, kj::String> message) {
  // Mark the send here, at the in-scope JS call, rather than in the async output pump where the
  // observer's sentMessage() fires -- the pump runs outside a perf-counter monitor scope, so a
  // mark there would be dropped. "now" at the send() call is the send-initiation time.
  markWebSocketPerfEvent("ws_sent"_kjc);
  KJ_SWITCH_ONEOF(message) {
    KJ_CASE_ONEOF(data, kj::Array<byte>) {
      impl->send(js, kj::ArrayPtr<const byte>(data.asPtr()));
    }
    KJ_CASE_ONEOF(blob, jsg::Ref<Blob>) {
      // The adapter takes the snapshot while this Blob is still pinned.
      impl->send(js, blob->getData(js));
    }
    KJ_CASE_ONEOF(text, kj::String) {
      impl->send(js, kj::mv(text));
    }
  }
}

void WebSocket::close(
    jsg::Lock& js, jsg::Optional<int> code, jsg::Optional<jsg::USVString> reason) {
  impl->close(js, kj::mv(code), kj::mv(reason));
}

void WebSocket::serializeAttachment(jsg::Lock& js, jsg::JsValue attachment) {
  impl->serializeAttachment(js, attachment);
}

kj::Maybe<jsg::JsValue> WebSocket::deserializeAttachment(jsg::Lock& js) {
  return impl->deserializeAttachment(js);
}

int WebSocket::getReadyState() {
  return impl->getReadyState();
}

double WebSocket::getBufferedAmount() {
  return impl->getBufferedAmount();
}

kj::Maybe<kj::StringPtr> WebSocket::getUrl() {
  return impl->getUrl();
}

kj::Maybe<kj::StringPtr> WebSocket::getProtocol() {
  return impl->getProtocol();
}

kj::Maybe<kj::StringPtr> WebSocket::getExtensions() {
  return impl->getExtensions();
}

kj::StringPtr WebSocket::getBinaryType() {
  return impl->getBinaryType();
}

void WebSocket::setBinaryType(kj::String value) {
  impl->setBinaryType(kj::mv(value));
}

kj::Promise<DeferredProxy<void>> WebSocket::couple(
    jsg::Lock& js, kj::Own<kj::WebSocket> other, RequestObserver& request, kj::String handoffProof) {
  if (handoffProof.size() != 0) {
    return kj::downcast<LegacyWebSocketAdapter>(*impl).coupleWithHandoff(
        js, kj::mv(other), request, kj::mv(handoffProof));
  }
  return impl->couple(js, kj::mv(other), request);
}

void WebSocket::internalAccept(jsg::Lock& js, kj::Maybe<kj::Rc<InputGate::CriticalSection>> cs) {
  impl->internalAccept(js, kj::mv(cs));
}

bool WebSocket::isAccepted() {
  return impl->isAccepted();
}

bool WebSocket::isReleased() {
  return impl->isReleased();
}

bool WebSocket::isAwaitingCoupling() {
  return impl->isAwaitingCoupling();
}

kj::StringPtr WebSocket::getUntouchedNodeHandoffOffer(jsg::Lock& js) {
  if (nodeHandoffOffer.size() == 0 || handoffSocketListened || !isAwaitingCoupling()) return {};
  KJ_IF_SOME(socket, JSG_THIS.tryGetHandle(js)) {
    v8::TryCatch catchException(js.v8Isolate);
    v8::Isolate::DisallowJavascriptExecutionScope noScript(
        js.v8Isolate, v8::Isolate::DisallowJavascriptExecutionScope::THROW_ON_FAILURE);
    const auto context = js.v8Context();
    const v8::Local<v8::String> get = js.strIntern("get"_kj);
    const v8::Local<v8::String> set = js.strIntern("set"_kj);
    auto hasUnchangedAccessor = [&](v8::Local<v8::Object> object, kj::StringPtr name,
                                    v8::Local<v8::String> key) {
      // Only the native prototype gets these own private references when it is initialized.
      // Compare the public descriptor against them without consulting the public constructor.
      auto getIdentity = jsg::prototypeAccessorIdentityKey(
          js.v8Isolate, name, jsg::PrototypeAccessor::GETTER);
      auto setIdentity = jsg::prototypeAccessorIdentityKey(
          js.v8Isolate, name, jsg::PrototypeAccessor::SETTER);
      v8::Local<v8::Value> expectedGet;
      v8::Local<v8::Value> expectedSet;
      if (!object->GetPrivate(context, getIdentity).ToLocal(&expectedGet) ||
          !object->GetPrivate(context, setIdentity).ToLocal(&expectedSet) ||
          !expectedGet->IsFunction() || !expectedSet->IsFunction()) {
        return false;
      }
      v8::Local<v8::Value> descriptor;
      if (!object->GetOwnPropertyDescriptor(context, key).ToLocal(&descriptor) ||
          !descriptor->IsObject()) {
        return false;
      }
      auto actual = descriptor.As<v8::Object>();
      v8::Local<v8::Value> actualGet;
      v8::Local<v8::Value> actualSet;
      return actual->HasRealNamedProperty(context, get).FromMaybe(false) &&
          actual->HasRealNamedProperty(context, set).FromMaybe(false) &&
          actual->GetRealNamedProperty(context, get).ToLocal(&actualGet) &&
          actual->GetRealNamedProperty(context, set).ToLocal(&actualSet) &&
          actualGet->StrictEquals(expectedGet) && actualSet->StrictEquals(expectedSet);
    };
    // Inspect only own properties. Looking through the prototype chain in
    // one V8 call could reach a Proxy, whose property trap can run user code.
    for (v8::Local<v8::Value> current = socket; !current->IsNull();) {
      if (!current->IsObject() || current->IsProxy()) return {};
      auto object = current.As<v8::Object>();
      for (auto name: {"onopen"_kj, "onmessage"_kj, "onclose"_kj, "onerror"_kj}) {
        const v8::Local<v8::String> key = js.strIntern(name);
        const auto present = object->HasRealNamedProperty(context, key);
        if (present.IsNothing() || (present.FromJust() && !hasUnchangedAccessor(object, name, key))) {
          return {};
        }
      }
      current = object->GetPrototype();
    }
    if (!catchException.HasCaught() && !handoffSocketListened && isAwaitingCoupling()) {
      return nodeHandoffOffer;
    }
  }
  return {};
}

bool WebSocket::isHibernatable() {
  return impl->isHibernatable();
}

void WebSocket::setObserver(kj::Own<WebSocketObserver> observer) {
  impl->setObserver(kj::mv(observer));
}

kj::Ptr<bool> WebSocket::getDispatchFailed() {
  return impl->getDispatchFailed();
}

const WebSocket::CloseHandshake& WebSocket::getCloseHandshake() {
  return kj::downcast<LegacyWebSocketAdapter>(*impl).getCloseHandshake();
}

bool WebSocket::isPeerOf(jsg::Lock& js, const WebSocket& candidate) {
  return kj::downcast<LegacyWebSocketAdapter>(*impl).isPeerOf(js, candidate);
}

void WebSocket::abandonHibernatableUpgrade() {
  kj::downcast<LegacyWebSocketAdapter>(*impl).abandonHibernatableUpgrade();
}

kj::Maybe<kj::ArrayPtr<const byte>> WebSocket::getSerializedAttachment() const {
  return kj::downcast<const LegacyWebSocketAdapter>(*impl).getSerializedAttachment();
}

bool WebSocket::isOutputClosed() const {
  return kj::downcast<const LegacyWebSocketAdapter>(*impl).isOutputClosed();
}

kj::Rc<kj::WebSocket> WebSocket::acceptAsHibernatable(
    kj::Array<kj::String> tags, kj::Maybe<WrapTransport> wrapTransport) {
  // TODO(EW-10817): When the HibernatableWebSocketAdapter path is functional, re-enable the
  // autogate-driven swap below — extract the kj::WebSocket from the legacy adapter (via
  // `LegacyWebSocketAdapter::extractForHibernatableTransition`, also commented out today)
  // and atomically replace `impl` with a fresh `HibernatableWebSocketAdapter`.
  //
  // if (util::Autogate::isEnabled(util::AutogateKey::HIBERNATABLE_WEBSOCKET_REFACTOR)) {
  //   auto ws = kj::Rc<kj::WebSocket>(
  //       kj::downcast<LegacyWebSocketAdapter>(*impl).extractForHibernatableTransition());
  //   impl = kj::heap<HibernatableWebSocketAdapter>(*this, ws.addRef(), kj::mv(tags));
  //   return ws;
  // }
  if (wrapTransport != kj::none) {
    return kj::downcast<LegacyWebSocketAdapter>(*impl).acceptWithTransport(
        kj::mv(tags), kj::mv(wrapTransport));
  }
  return impl->acceptAsHibernatable(kj::mv(tags));
}

void WebSocket::initiateHibernatableRelease(
    jsg::Lock& js, kj::Array<kj::String> tags, WebSocket::HibernatableReleaseState releaseState) {
  impl->initiateHibernatableRelease(js, kj::mv(tags), releaseState);
}

bool WebSocket::awaitingHibernatableError() {
  return impl->awaitingHibernatableError();
}

bool WebSocket::awaitingHibernatableRelease() {
  return impl->awaitingHibernatableRelease();
}

bool WebSocket::peerIsAwaitingCoupling(jsg::Lock& js) {
  return impl->peerIsAwaitingCoupling(js);
}

WebSocket::HibernationPackage WebSocket::buildPackageForHibernation() {
  return impl->buildPackageForHibernation();
}

kj::Array<kj::StringPtr> WebSocket::getHibernatableTags() {
  return impl->getHibernatableTags();
}

kj::Maybe<kj::String> WebSocket::getPreferredExtensions(kj::WebSocket::ExtensionsContext ctx) {
  return impl->getPreferredExtensions(ctx);
}

void WebSocket::setAutoResponseStatus(
    kj::Maybe<kj::Date> time, kj::Promise<void> autoResponsePromise) {
  impl->setAutoResponseStatus(time, kj::mv(autoResponsePromise));
}

kj::Maybe<kj::Date> WebSocket::getAutoResponseTimestamp() {
  return impl->getAutoResponseTimestamp();
}

kj::Promise<void> WebSocket::sendAutoResponse(
    kj::String message, kj::WeakRc<kj::WebSocket> ws, kj::Promise<void> writeBarrier) {
  return impl->sendAutoResponse(kj::mv(message), kj::mv(ws), kj::mv(writeBarrier));
}

void WebSocket::setPeer(jsg::WeakRef<WebSocket> peer) {
  impl->setPeer(kj::mv(peer));
}

void WebSocket::visitForGc(jsg::GcVisitor& visitor) {
  visitor.visit(impl);
}

void WebSocket::visitForMemoryInfo(jsg::MemoryTracker& tracker) const {
  impl->visitForMemoryInfo(tracker);
}

// =============================================================================
// LegacyWebSocketAdapter — operational implementation.
// =============================================================================

// The most non-hibernatable WebSockets a single Durable Object instance can have open at once,
// whether accepted with accept() or opened with `new WebSocket(url)`. Enabling the
// DURABLE_OBJECT_WEBSOCKET_LIMIT_KILLSWITCH autogate removes this limit. Hibernatable WebSockets
// have their own limit of the same size (LegacyHibernationManagerImpl::ACTIVE_CONNECTION_LIMIT) and
// don't count toward this one.
static constexpr uint32_t MAX_NON_HIBERNATABLE_WEBSOCKETS_PER_ACTOR = 1024 * 32;

namespace {

// Throws if the current Durable Object already has the most non-hibernatable WebSockets it can.
// Otherwise returns the count a newly accepted WebSocket should be charged to, or none if the limit
// doesn't apply (outside Durable Objects, or while its kill switch is on).
kj::Maybe<kj::Rc<NonHibernatableWebSocketCount>> checkNonHibernatableWebSocketLimit(
    IoContext& context) {
  if (util::Autogate::isEnabled(util::AutogateKey::DURABLE_OBJECT_WEBSOCKET_LIMIT_KILLSWITCH)) {
    return kj::none;
  }
  KJ_IF_SOME(actor, context.getActor()) {
    auto count = actor.getNonHibernatableWebSocketCount();
    JSG_REQUIRE(count->count < MAX_NON_HIBERNATABLE_WEBSOCKETS_PER_ACTOR, Error, "only ",
        MAX_NON_HIBERNATABLE_WEBSOCKETS_PER_ACTOR,
        " non-hibernatable websockets can be open on a single Durable Object instance");
    return kj::mv(count);
  }
  return kj::none;
}

kj::Maybe<kj::Arc<const jsg::ExternalMemoryTarget>> getOutgoingMemoryTarget(jsg::Lock& js) {
  if (util::Autogate::isEnabled(util::AutogateKey::WEBSOCKET_OUTGOING_QUEUE_MEMORY)) {
    return js.getExternalMemoryTarget();
  }
  return kj::none;
}

}  // namespace

IoOwn<LegacyWebSocketAdapter::Native> LegacyWebSocketAdapter::initNative(IoContext& ioContext,
    kj::Rc<kj::WebSocket> ws,
    kj::Array<kj::String> tags,
    bool closedOutgoingConn) {
  auto nativeObj = kj::heap<Native>();
  nativeObj->autoResponse = kj::heap<AutoResponse>();
  nativeObj->state.init<Accepted>(
      Accepted::Hibernatable{.ws = kj::mv(ws), .tags = kj::mv(tags)}, *nativeObj, ioContext);
  // We might have called `close()` when this WebSocket was previously active.
  // If so, we want to prevent any future calls to `send()`.
  nativeObj->closedOutgoing = closedOutgoingConn;
  return ioContext.addObject(kj::mv(nativeObj));
}

LegacyWebSocketAdapter::LegacyWebSocketAdapter(jsg::Lock& js,
    WebSocket& shell,
    IoContext& ioContext,
    kj::Rc<kj::WebSocket> ws,
    WebSocket::HibernationPackage package)
    : shell(shell),
      url(kj::mv(package.url)),
      protocol(kj::mv(package.protocol)),
      extensions(kj::mv(package.extensions)),
      binaryType_(FeatureFlags::get(js).getWebsocketBinaryTypeDefault() ? BinaryType::BLOB
                                                                        : BinaryType::ARRAYBUFFER),
      serializedAttachment(kj::mv(package.serializedAttachment)),
      closedOutgoingForHib(package.closedOutgoingConnection),
      allowHalfOpen(package.allowHalfOpen),
      farNative(initNative(ioContext,
          kj::mv(ws),
          kj::mv(KJ_REQUIRE_NONNULL(package.maybeTags)),
          package.closedOutgoingConnection)),
      outgoingMemory(getOutgoingMemoryTarget(js)) {}

// This constructor is used when reinstantiating a websocket that had been hibernating, which is
// why we can go straight to the Accepted state. However, note that we are actually in the
// `Hibernatable` "sub-state"!

LegacyWebSocketAdapter::LegacyWebSocketAdapter(
    jsg::Lock& js, WebSocket& shell, kj::Own<kj::WebSocket> native)
    : shell(shell),
      url(kj::none),
      binaryType_(FeatureFlags::get(js).getWebsocketBinaryTypeDefault() ? BinaryType::BLOB
                                                                        : BinaryType::ARRAYBUFFER),
      allowHalfOpen(!FeatureFlags::get(js).getWebSocketAutoReplyToClose()),
      farNative(nullptr),
      outgoingMemory(getOutgoingMemoryTarget(js)) {
  auto nativeObj = kj::heap<Native>();
  nativeObj->state.init<AwaitingAcceptanceOrCoupling>(kj::mv(native));
  farNative = IoContext::current().addObject(kj::mv(nativeObj));
}

LegacyWebSocketAdapter::LegacyWebSocketAdapter(jsg::Lock& js, WebSocket& shell, kj::String url)
    : shell(shell),
      url(kj::mv(url)),
      binaryType_(FeatureFlags::get(js).getWebsocketBinaryTypeDefault() ? BinaryType::BLOB
                                                                        : BinaryType::ARRAYBUFFER),
      allowHalfOpen(!FeatureFlags::get(js).getWebSocketAutoReplyToClose()),
      farNative(nullptr),
      outgoingMemory(getOutgoingMemoryTarget(js)) {
  auto nativeObj = kj::heap<Native>();
  nativeObj->state.init<AwaitingConnection>();
  farNative = IoContext::current().addObject(kj::mv(nativeObj));
}

void LegacyWebSocketAdapter::initConnection(jsg::Lock& js, kj::Promise<PackedWebSocket> prom) {

  auto& canceler = KJ_ASSERT_NONNULL(farNative->state.tryGet<AwaitingConnection>()).canceler;

  // Note: `this` is transitively owned by `self`.
  // TODO(soon): Use a direct strong or weak ref to `this` instead.
  IoContext::current()
      .awaitIo(js, canceler.wrap(kj::mv(prom)),
          [this, self = jsg::Ref<WebSocket>(kj::addRef(shell))](
              jsg::Lock& js, PackedWebSocket packedSocket) mutable {
    auto& native = *farNative;
    KJ_IF_SOME(pending, native.state.tryGet<AwaitingConnection>()) {
      // We've successfully established our web socket, we do not need to cancel anything.
      pending.canceler.release();
    }

    // Check the limit before taking ownership of the connection, so that a rejected connection is
    // closed before any listener runs. internalAccept() below checks it again, but by then this
    // WebSocket holds the connection, and an 'error' listener that throws can stop reportError()
    // from releasing it.
    checkNonHibernatableWebSocketLimit(IoContext::current());

    native.state.init<AwaitingAcceptanceOrCoupling>(
        AwaitingAcceptanceOrCoupling{IoContext::current().addObject(kj::mv(packedSocket.ws))});

    // Both `protocol` and `extensions` start off as empty strings. Per the spec they stay empty if
    // the server selected no protocol or extension; without the compat flag they become null.
    // https://websockets.spec.whatwg.org/#dom-websocket-protocol
    if (FeatureFlags::get(js).getWebsocketStandardUrlAndExtensions()) {
      protocol = kj::mv(packedSocket.proto).orDefault(kj::String());
      extensions = kj::mv(packedSocket.extensions).orDefault(kj::String());
    } else {
      protocol = kj::mv(packedSocket.proto);
      extensions = kj::mv(packedSocket.extensions);
    }

    // Fire open event.
    internalAccept(js, IoContext::current().getCriticalSection());
    dispatchOpen(js);
  })
      // Note: `this` is transitively owned by `self`.
      // TODO(soon): Use a direct strong or weak ref to `this` instead.
      .catch_(js,
          [this, self = jsg::Ref<WebSocket>(kj::addRef(shell))](
              jsg::Lock& js, jsg::Value&& e) mutable {
    // Fire error event.
    // Sets readyState to CLOSING.
    farNative->closedIncoming = true;

    // Sets readyState to CLOSED.
    reportError(js, jsg::JsValue(e.getHandle(js)).addRef(js));

    dispatchReportOnly(js, shell,
        js.alloc<CloseEvent>(1006, kj::str("Failed to establish websocket connection"), false));
  });
  // Note that in this attach we pass a strong reference to the WebSocket. The reference will be
  // dropped when either the connection promise completes or the IoContext is torn down,
  // whichever comes first.
}

namespace {

// See item 10 of https://datatracker.ietf.org/doc/html/rfc6455#section-4.1
bool validProtoToken(const kj::StringPtr protocol) {
  if (kj::size(protocol) == 0) {
    return false;
  }

  for (auto& c: protocol) {
    // Note that this also includes separators 0x20 (SP) and 0x09 (HT), so we don't need to check
    // for them below.
    if (c < 0x21 || 0x7E < c) {
      return false;
    }

    switch (c) {
      case '(':
      case ')':
      case '<':
      case '>':
      case '@':
      case ',':
      case ';':
      case ':':
      case '\\':
      case '/':
      case '[':
      case ']':
      case '?':
      case '=':
      case '{':
      case '}':
        return false;
      default:
        break;
    }
  }
  return true;
}

}  // namespace

jsg::Ref<WebSocket> WebSocket::constructor(jsg::Lock& js,
    kj::String url,
    jsg::Optional<kj::OneOf<kj::Array<kj::String>, kj::String>> protocols) {
  using PackedWebSocket = WebSocketAdapter::PackedWebSocket;

  auto& context = IoContext::current();

  // Check if we have a valid URL
  constexpr auto urlOptions = kj::Url::Options{.percentDecode = false, .allowEmpty = true};
  constexpr auto wsErr = "WebSocket Constructor: "_kj;
  bool standard = FeatureFlags::get(js).getWebsocketStandardUrlAndExtensions();

  if (standard) {
    // https://websockets.spec.whatwg.org/#dom-websocket-websocket. A Worker has no base URL, so a
    // relative URL fails to parse. The serialized URL then takes the same path as without the flag.
    auto parsed = JSG_REQUIRE_NONNULL(
        jsg::Url::tryParse(url.asPtr()), DOMSyntaxError, wsErr, "The url is invalid.");
    switch (parsed.getSchemeType()) {
      case jsg::Url::SchemeType::HTTP:
        KJ_ASSERT(parsed.setProtocol("ws"_kj));
        break;
      case jsg::Url::SchemeType::HTTPS:
        KJ_ASSERT(parsed.setProtocol("wss"_kj));
        break;
      case jsg::Url::SchemeType::WS:
      case jsg::Url::SchemeType::WSS:
        break;
      default:
        JSG_FAIL_REQUIRE(DOMSyntaxError, wsErr, "The url scheme must be ws, wss, http or https.");
    }
    url = kj::str(parsed.getHref());
  }

  // To be compatible with fetch() implementation:
  // - First parse the URL with REMOTE_HREF which requires hostname.
  // - Then stringify the URL with HTTP_PROXY_REQUEST which omits the userinfo.
  kj::Url urlRecord = JSG_REQUIRE_NONNULL(kj::Url::tryParse(url, kj::Url::REMOTE_HREF, urlOptions),
      DOMSyntaxError, wsErr, "The url is invalid.");

  JSG_REQUIRE(urlRecord.scheme == "ws" || urlRecord.scheme == "wss", DOMSyntaxError, wsErr,
      "The url scheme must be ws or wss.");
  // We want the caller to pass `ws/wss` as per the spec, but FL would treat these as http in
  // `X-Forwarded-Proto`, so we want to ensure that `wss` results in `https`, not `http`.
  if (urlRecord.scheme == "ws") {
    urlRecord.scheme = kj::str("http");
  } else if (urlRecord.scheme == "wss") {
    urlRecord.scheme = kj::str("https");
  }

  JSG_REQUIRE(
      urlRecord.fragment == kj::none, DOMSyntaxError, wsErr, "The url fragment must be empty.");

  kj::HttpHeaders headers(context.getHeaderTable());

  // Set protocols header if necessary.
  KJ_IF_SOME(variant, protocols) {
    // String consisting of the protocol(s) we send to the server.
    kj::Maybe<kj::String> maybeProtoString;

    KJ_SWITCH_ONEOF(variant) {
      KJ_CASE_ONEOF(proto, kj::String) {
        JSG_REQUIRE(
            validProtoToken(proto), DOMSyntaxError, wsErr, "The protocol header token is invalid.");
        maybeProtoString = kj::mv(proto);
      }
      KJ_CASE_ONEOF(protoArr, kj::Array<kj::String>) {
        // Per the WebSocket spec, an empty protocols array is valid and equivalent to not
        // specifying any protocols - we simply don't set the Sec-WebSocket-Protocol header.
        if (protoArr.size() > 0) {
          // Search for duplicates by checking for their presence in the set. The spec compares
          // protocols case-insensitively.
          kj::HashSet<kj::String> present;

          for (const auto& proto: protoArr) {
            JSG_REQUIRE(validProtoToken(proto), DOMSyntaxError, wsErr,
                "One of the protocol header tokens is invalid.");
            auto key = standard ? toLower(proto) : kj::str(proto);
            JSG_REQUIRE(!present.contains(key), DOMSyntaxError, wsErr,
                "The protocols header cannot have repeating values.");

            present.insert(kj::mv(key));
          }
          constexpr auto delim = ", "_kj;
          maybeProtoString = kj::str(kj::delimited(protoArr, delim));
        }
      }
    }
    KJ_IF_SOME(protoString, maybeProtoString) {
      auto protoHeaderId = context.getHeaderIds().secWebSocketProtocol;
      headers.set(protoHeaderId, kj::mv(protoString));
    }
  }

  // Any userinfo, username and/or password, should be removed.
  // Users should use Authorization header for this purpose.
  kj::String connUrl =
      uriEncodeControlChars(urlRecord.toString(kj::Url::HTTP_PROXY_REQUEST).asBytes());
  auto ws = js.alloc<WebSocket>(js, kj::mv(url));

  headers.set(kj::HttpHeaderId::SEC_WEBSOCKET_EXTENSIONS, kj::str("permessage-deflate"));
  // By default, browsers set the compression extension header for `new WebSocket()`.

  if (!FeatureFlags::get(js).getWebSocketCompression()) {
    // If we haven't enabled the websocket compression compatibility flag, strip the header from the
    // subrequest.
    headers.unset(kj::HttpHeaderId::SEC_WEBSOCKET_EXTENSIONS);
  }

  // initConnection() below awaits the open.
  auto client =
      context.getHttpClient(0, false, kj::none, "websocket_open"_kjc, SpanAwaitedNext::YES);
  auto prom = ([](auto& context, auto outputLock, auto connUrl, auto headers,
                   auto client) -> kj::Promise<PackedWebSocket> {
    KJ_IF_SOME(lock, outputLock) {
      // For Durable Objects, defer the handshake until the output gate is open so we never open a
      // connection before confirmed storage writes.
      co_await lock;
    }
    auto response = co_await client->openWebSocket(connUrl, headers);

    JSG_REQUIRE(response.statusCode == 101, TypeError,
        "Failed to establish the WebSocket connection: expected server to reply with HTTP "
        "status code 101 (switching protocols), but received ",
        response.statusCode, " instead.");

    KJ_SWITCH_ONEOF(response.webSocketOrBody) {
      KJ_CASE_ONEOF(webSocket, kj::Own<kj::WebSocket>) {
        auto maybeProtoPtr = response.headers->get(context.getHeaderIds().secWebSocketProtocol);
        auto maybeExtensionsPtr = response.headers->get(kj::HttpHeaderId::SEC_WEBSOCKET_EXTENSIONS);

        kj::Maybe<kj::String> maybeProto;
        kj::Maybe<kj::String> maybeExtensions;

        KJ_IF_SOME(proto, maybeProtoPtr) {
          maybeProto = kj::str(proto);
        }

        KJ_IF_SOME(extensions, maybeExtensionsPtr) {
          maybeExtensions = kj::str(extensions);
        }

        co_return PackedWebSocket{.ws = webSocket.attach(kj::mv(client)),
          .proto = kj::mv(maybeProto),
          .extensions = kj::mv(maybeExtensions)};
      }
      KJ_CASE_ONEOF(body, kj::Own<kj::AsyncInputStream>) {
        JSG_FAIL_REQUIRE(
            TypeError, "Worker received body in a response to a request for a WebSocket.");
      }
    }
    KJ_UNREACHABLE
  })(context, context.waitForOutputLocksIfNecessary(), kj::mv(connUrl), kj::mv(headers),
      kj::mv(client));

  ws->impl->initConnection(js, kj::mv(prom));

  return ws;
}

kj::Promise<DeferredProxy<void>> LegacyWebSocketAdapter::couple(
    jsg::Lock& js, kj::Own<kj::WebSocket> other, RequestObserver& request) {
  return coupleWithHandoff(js, kj::mv(other), request, {});
}

namespace {
// kj-http defaults to 1 MiB. Match the Workers JS-RPC limit unless the larger limit is enabled.
size_t incomingMessageLimit(jsg::Lock& js) {
  return FeatureFlags::get(js).getIncreaseWebsocketMessageSize() ? 128u << 20 : 32u << 20;
}
}  // namespace

kj::Promise<DeferredProxy<void>> LegacyWebSocketAdapter::coupleWithHandoff(jsg::Lock& js,
    kj::Own<kj::WebSocket> other,
    RequestObserver& request,
    kj::String handoffProof) {
  auto& native = *farNative;
  JSG_REQUIRE(!native.state.is<AwaitingConnection>(), TypeError,
      "Can't return WebSocket in a Response if it was created with `new WebSocket()`");
  JSG_REQUIRE(!native.state.is<Released>(), TypeError,
      "Can't return WebSocket that was already used in a response.");
  KJ_IF_SOME(state, native.state.tryGet<Accepted>()) {
    if (state.isHibernatable()) {
      JSG_FAIL_REQUIRE(
          TypeError, "Can't return WebSocket in a Response after calling acceptWebSocket().");
    } else {
      JSG_FAIL_REQUIRE(TypeError, "Can't return WebSocket in a Response after calling accept().");
    }
  }

  // Grab the peer reference if it exists and is still alive. We have to do
  // this here while we have the isolate lock.
  kj::Maybe<workerd::jsg::Ref<workerd::api::WebSocket>> maybePeerRef;
  KJ_IF_SOME(p, peer) {
    maybePeerRef = p.tryAddRef(js);
  }
  auto& awaiting = KJ_ASSERT_NONNULL(native.state.tryGet<AwaitingAcceptanceOrCoupling>());
  if (awaiting.ws.get() == nullptr) {
    auto& context = IoContext::current();
    if (awaiting.waitingPeer.get() != nullptr && handoffProof.size() == 0 &&
        context.getActor() == kj::none && request.supportsOrdinaryWebSocket()) {
      // The first accept() keeps its shell alive until the pair has a transport. Only that
      // still-unbound peer can be wired directly to this response.
      auto& peerRef = KJ_ASSERT_NONNULL(maybePeerRef);
      auto& endpoint = kj::downcast<LegacyWebSocketAdapter>(*peerRef->impl);
      auto& remote = *endpoint.farNative;
      auto& accepted = KJ_ASSERT_NONNULL(remote.state.tryGet<Accepted>());
      KJ_ASSERT(accepted.ws.pending());
      KJ_IF_SOME(observer, request.tryCreateWebSocketObserver()) {
        peerRef->setObserver(kj::mv(observer));
      }
      auto pending = context.registerPendingEvent(Worker::Actor::PendingIoSource::LOCAL_SOCKET_TRANSPORT);
      auto pendingPump = accepted.ws.bind(kj::mv(other));
      accepted.direct = true;
      // Both ends have found their transport. This ordinary pair cannot be
      // coupled again or moved into a hibernating actor.
      peer = kj::none;
      endpoint.peer = kj::none;
      outgoingMemory = kj::none;  // The response end will never enqueue a write.
      awaiting.waitingPeer->fulfill();
      native.state.init<Released>();
      auto terminal = endpoint.runDirect(context, remote, incomingMessageLimit(js), kj::mv(peerRef))
                          .attach(kj::mv(pending));
      KJ_IF_SOME(pump, pendingPump) {
        pump.resume(js, endpoint);
      }
      return DeferredProxy<void>{kj::READY_NOW, kj::mv(terminal)};
    }
    // The peer wasn't accepted at the point of return, or the response requires a proxy.
    // Give both ends the same pipe they would have had for an ordinary in-process pair.
    materializePair(js);
  }
  kj::Maybe<kj::Ptr<bool>> peerDispatchFailed;
  kj::Maybe<const WebSocket::CloseHandshake&> peerCloseHandshake;
  KJ_IF_SOME(peerRef, maybePeerRef) {
    if (!peerRef->isHibernatable()) {
      peerDispatchFailed = peerRef->getDispatchFailed();
      peerCloseHandshake = peerRef->getCloseHandshake();
    }
  }

  static const auto coupleImpl =
      [](kj::Own<kj::WebSocket> self, kj::Own<kj::WebSocket> other,
          kj::Maybe<workerd::jsg::Ref<workerd::api::WebSocket>> maybePeerRef,
          kj::Maybe<kj::Ptr<bool>> peerDispatchFailed,
          kj::Maybe<const WebSocket::CloseHandshake&> peerCloseHandshake,
          RequestObserver& request,
          kj::String handoffProof) -> kj::Promise<DeferredProxy<void>> {
    // Tear down the IoOwn since we now need to extend the WebSocket to a `DeferredProxy` promise.
    // This works because the `DeferredProxy` ends on the same event loop, but after the request
    // context goes away.

    auto& context = IoContext::current();

    kj::Maybe<kj::Promise<void>> handoff;
    if (handoffProof.size() != 0) {
      KJ_ASSERT(maybePeerRef == kj::none);
      auto retired = kj::newPromiseAndFulfiller<void>();
      handoff = kj::mv(retired.promise);
      other = kj::heap<NodeHandoffSocket>(kj::mv(other), kj::mv(handoffProof), kj::mv(retired.fulfiller));
    }
    auto upstream = other->pumpTo(*self);
    auto downstream = self->pumpTo(*other);

    KJ_IF_SOME(peerRef, maybePeerRef) {
      // We're terminating the WebSocket in this worker, so the upstream promise (which pumps
      // messages from the client to this worker) counts as something the request is waiting for.
      upstream = upstream.attach(
          context.registerPendingEvent(Worker::Actor::PendingIoSource::LOCAL_SOCKET_TRANSPORT));

      // We can observe websocket traffic in both directions by attaching an observer to the peer
      // websocket which terminates in the worker.
      KJ_IF_SOME(observer, request.tryCreateWebSocketObserver()) {
        peerRef->setObserver(kj::mv(observer));
      }
    }

    KJ_IF_SOME(peerRef, maybePeerRef) {
      // Since the WebSocket is terminated locally, we generally want the request and associated
      // IoContext to stay alive until the WebSocket connection has terminated.
      //
      // However, there is one exception to this: when the WebSocket is hibernatable, we don't want
      // the existence of this connection to prevent the actor from being evicted, so we fall through
      // to deferred proxying in this case.
      if (!peerRef->isHibernatable()) {
        // Move the Ptr out of the coroutine's parameters and into its body, so that it is destroyed
        // before the coroutine completes. Parameters are destroyed only with the coroutine frame,
        // which can outlive the IoContext that owns the Pin this Ptr refers to.
        auto dispatchFailed = kj::mv(KJ_ASSERT_NONNULL(peerDispatchFailed));

        // One pump completing only closes one direction, so the session continues until both
        // have. A failure in either direction ends the session, though: the first failure is its
        // cause, and waiting for the other pump could hold the request open indefinitely.
        KJ_TRY {
          co_await kj::joinPromisesFailFast(kj::arr(kj::mv(upstream), kj::mv(downstream)));
        }
        KJ_CATCH(exception) {
          // An abort that has not been delivered yet still takes precedence, as it would have if
          // the pumps had failed a moment later. A failure rethrown here reaches the request
          // handler's catch, which waits for output locks before reporting it.
          KJ_IF_SOME(reason, context.getAbortReason()) {
            kj::throwFatalException(kj::mv(reason));
          }
          // The pumps also fail with DISCONNECTED when the worker's own WebSocket releases its end
          // after failing, such as when one of its event listeners throws. That is a failure of the
          // request, so it propagates like any other.
          if (exception.getType() != kj::Exception::Type::DISCONNECTED || dispatchFailed.asRef()) {
            kj::throwFatalException(kj::mv(exception));
          }

          // A transport disconnect ends the session abnormally, but it is not a failure of the
          // request handler: these pumps run no application code, and the peer's read loop reports
          // a premature disconnect to JavaScript as a 1006 close event. Now that the session is
          // over, fail the deferred proxy task instead, which classifies the disconnect the same
          // way as for a hibernatable or proxied WebSocket.
          //
          // A clean close arrives here too: the pipe keeps the incoming pump running after it
          // delivers a Close, so the session still ends when the worker releases its end. It is
          // likewise reported as a stream disconnect, as it is for a hibernatable WebSocket.
          //
          // TODO(someday): Report a clean close as success for both kinds of WebSocket. Here, that
          //   means completing normally once the worker has received a Close. A hibernatable
          //   WebSocket's deferred proxy task would need the HibernationManager's view of the
          //   session, since the pumps alone cannot tell a clean close from a disconnect.
          //
          // Since the disconnect bypasses the request handler's catch, wait for output locks here
          // as that catch would, so that a failed write takes precedence over the disconnect. An
          // abort may have been requested while waiting, so check for one again.
          co_await context.waitForOutputLocks();
          KJ_IF_SOME(reason, context.getAbortReason()) {
            kj::throwFatalException(kj::mv(reason));
          }
          // The handshake lives beside the dispatch flag in the peer's IoContext. Complete
          // normally only after the peer has received a Close and its own Close write succeeded.
          const auto& handshake = KJ_ASSERT_NONNULL(peerCloseHandshake);
          if (handshake.received && handshake.sent) co_return;
          peerCloseHandshake = kj::none;
          dispatchFailed = nullptr;
          maybePeerRef = kj::none;
          KJ_CO_MAGIC BEGIN_DEFERRED_PROXYING;
          kj::throwFatalException(kj::mv(exception));
        }
        co_return;
      }
      // Drop the maybePeerRef before we hit the BEGIN_DEFERRED_PROXYING below.
      maybePeerRef = kj::none;
    }

    // We need to use `eagerlyEvaluate()` on both inputs to `joinPromises` to work around the awkward
    // behavior of `joinPromises` lazily-evaluating tail continuations.
    //
    // TODO(soon): This join waits for both pumps even after one fails, so a failure in one
    //   direction can leave the proxy task waiting on the other indefinitely. Consider failing fast,
    //   as for a locally terminated WebSocket above.
    auto promise = kj::joinPromises(
        kj::arr(upstream.eagerlyEvaluate(nullptr), downstream.eagerlyEvaluate(nullptr)));
    KJ_IF_SOME(committed, handoff) {
      promise = kj::mv(promise).exclusiveJoin(kj::mv(committed));
    }
    promise = kj::mv(promise).attach(kj::mv(self), kj::mv(other));

    // Either:
    // 1. This websocket is just proxying through, in which case we can allow the IoContext to go
    // away while still being able to successfully pump the websocket connection.
    // 2. This is a hibernatable websocket and we are falling through to deferred proxying to
    // potentially allow for hibernation to occur.

    // To begin deferred proxying, we can use this magic `KJ_CO_MAGIC` expression, which fulfills
    // our outer promise for a DeferredProxy<void>, which wraps a promise for the rest of this
    // coroutine.
    KJ_CO_MAGIC BEGIN_DEFERRED_PROXYING;

    co_return co_await promise;
  };

  auto self = kj::mv(KJ_ASSERT_NONNULL(native.state.tryGet<AwaitingAcceptanceOrCoupling>()).ws);
  native.state.init<Released>();
  return coupleImpl(kj::mv(self), kj::mv(other), kj::mv(maybePeerRef), kj::mv(peerDispatchFailed),
      peerCloseHandshake, request, kj::mv(handoffProof));
}

void LegacyWebSocketAdapter::accept(
    jsg::Lock& js, jsg::Optional<WebSocket::AcceptOptions> options) {
  KJ_IF_SOME(p, peer) {
    KJ_IF_SOME(other, p.tryAddRef(js)) {
      JSG_REQUIRE(!other->peerRequiresUpgrade(), DOMNotSupportedError,
          "A threaded Durable Object hibernatable WebSocketPair requires an HTTP upgrade.");
    }
  }
  auto& native = *farNative;
  JSG_REQUIRE(!native.state.is<AwaitingConnection>(), TypeError,
      "Websockets obtained from the 'new WebSocket()' constructor cannot call accept");
  JSG_REQUIRE(!native.state.is<Released>(), TypeError,
      "Can't accept() WebSocket that was already used in a response.");

  KJ_IF_SOME(accepted, native.state.tryGet<Accepted>()) {
    JSG_REQUIRE(!accepted.isHibernatable(), TypeError,
        "Can't accept() WebSocket after enabling hibernation.");
    // Technically, this means it's OK to invoke `accept()` once a `new WebSocket()` resolves to
    // an established connection. This is probably okay? It might spare the worker devs a class of
    // errors they do not care care about.
    return;
  }

  KJ_IF_SOME(opts, options) {
    KJ_IF_SOME(value, opts.allowHalfOpen) {
      allowHalfOpen = AllowHalfOpen(value);
    }
  }

  internalAccept(js, IoContext::current().getCriticalSection());
}

void LegacyWebSocketAdapter::internalAccept(
    jsg::Lock& js, kj::Maybe<kj::Rc<InputGate::CriticalSection>> cs) {
  auto& native = *farNative;
  auto& context = IoContext::current();
  // Check the limit before changing state, so that a rejected WebSocket is left as it was.
  auto acceptedCount = checkNonHibernatableWebSocketLimit(context);
  auto& awaiting = KJ_ASSERT_NONNULL(native.state.tryGet<AwaitingAcceptanceOrCoupling>());
  if (awaiting.ws.get() == nullptr) {
    if (awaiting.waitingPeer.get() == nullptr) {
      KJ_IF_SOME(link, peer) {
        KJ_IF_SOME(other, link.tryAddRef(js)) {
          auto& adapter = kj::downcast<LegacyWebSocketAdapter>(*other->impl);
          auto& unbound = KJ_ASSERT_NONNULL(
              adapter.farNative->state.tryGet<AwaitingAcceptanceOrCoupling>());
          KJ_ASSERT(unbound.ws.get() == nullptr && context.getActor() == kj::none);
          auto& accepted = native.state.init<Accepted>(kj::Own<kj::WebSocket>(), native, context);
          accepted.acceptFrame = jsg::AsyncContextFrame::currentRef(js);
          // A local peer might be collected before it is ever used. Keep the accepted shell
          // alive as the regular read loop does. Dropping the unbound peer breaks this promise
          // and delivers the same disconnect as an abandoned pipe.
          auto ready = kj::newPromiseAndFulfiller<void>();
          unbound.waitingPeer = kj::mv(ready.fulfiller);
          auto self = jsg::Ref<WebSocket>(kj::addRef(shell));
          context.addWaitUntil(ready.promise.catch_(
              [self = kj::mv(self), &context](kj::Exception&&) mutable {
            return context.run([self = kj::mv(self)](Worker::Lock& lock) mutable {
              auto pipe = kj::newWebSocketPipe();
              auto& endpoint = kj::downcast<LegacyWebSocketAdapter>(*self->impl);
              endpoint.bindLocalEnd(lock, kj::mv(pipe.ends[0]));
            });
          }), IoContext::ActorTask::LOCAL_SOCKET_TRANSPORT);
          return;
        }
      }
    }
    materializePair(js);
  }
  auto nativeWs = kj::mv(awaiting.ws);
  auto& accepted = native.state.init<Accepted>(kj::mv(nativeWs), native, context);
  KJ_IF_SOME(count, acceptedCount) {
    ++count->count;
    accepted.nonHibernatableWebSocketCount = kj::mv(count);
  }
  return startReadLoop(js, kj::mv(cs));
}

void LegacyWebSocketAdapter::materializePair(jsg::Lock& js) {
  auto& initial = KJ_ASSERT_NONNULL(farNative->state.tryGet<AwaitingAcceptanceOrCoupling>());
  KJ_ASSERT(initial.ws.get() == nullptr);
  auto pipe = kj::newWebSocketPipe();
  initial.ws = kj::mv(pipe.ends[0]);
  KJ_IF_SOME(link, peer) {
    KJ_IF_SOME(other, link.tryAddRef(js)) {
      auto& endpoint = kj::downcast<LegacyWebSocketAdapter>(*other->impl);
      if (initial.waitingPeer.get() != nullptr) {
        endpoint.bindLocalEnd(js, kj::mv(pipe.ends[1]));
        initial.waitingPeer->fulfill();
        initial.waitingPeer = nullptr;
      } else {
        auto& awaiting = KJ_ASSERT_NONNULL(
            endpoint.farNative->state.tryGet<AwaitingAcceptanceOrCoupling>());
        awaiting.ws = kj::mv(pipe.ends[1]);
      }
    }
  }
}

void LegacyWebSocketAdapter::bindLocalEnd(jsg::Lock& js, kj::Own<kj::WebSocket> socket) {
  auto& native = *farNative;
  auto& accepted = KJ_ASSERT_NONNULL(native.state.tryGet<Accepted>());
  auto pendingPump = accepted.ws.bind(kj::mv(socket));
  accepted.whenAbortedTask = accepted.createAbortTask(native, IoContext::current());
  // awaitIoLegacy captures its caller. The second accept may run under a different frame.
  auto frame = kj::mv(accepted.acceptFrame);
  jsg::AsyncContextFrame::Scope scope(js, frame);
  startReadLoop(js, kj::none);
  KJ_IF_SOME(pump, pendingPump) {
    pump.resume(js, *this);
  }
}

LegacyWebSocketAdapter::Accepted::Accepted(
    kj::Own<kj::WebSocket> wsParam, Native& native, IoContext& context)
    : ws(kj::mv(wsParam)) {
  if (!ws.pending()) whenAbortedTask = createAbortTask(native, context);
  KJ_IF_SOME(a, context.getActor()) {
    auto& metrics = a.getMetrics();
    metrics.webSocketAccepted();

    // Save the metrics object for the destructor since the IoContext may not be accessible
    // there.
    actorMetrics = kj::addRef(metrics);
  }
}

LegacyWebSocketAdapter::Accepted::Accepted(Hibernatable wsParam, Native& native, IoContext& context)
    : ws(kj::mv(wsParam)),
      whenAbortedTask(createAbortTask(native, context)) {
  KJ_IF_SOME(a, context.getActor()) {
    auto& metrics = a.getMetrics();
    metrics.webSocketAccepted();

    // Save the metrics object for the destructor since the IoContext may not be accessible
    // there.
    actorMetrics = kj::addRef(metrics);
  }
}

kj::Promise<void> LegacyWebSocketAdapter::Accepted::createAbortTask(
    Native& native, IoContext& context) {
  try {
    // whenAborted() is theoretically not supposed to throw, but some code paths, like
    // AbortableWebSocket and Cap'n Proto disconnects, may end up throwing DISCONNECTED. Treat
    // exceptions the same as if `whenAborted()` finished normally -- but log in catch catch
    // block if it's not DISCONNECTED.
    co_await ws->whenAborted();

    // Other end disconnected prematurely. We may be able to clean up our state.
    native.outgoingAborted = true;
    if (!native.isPumping && native.closedIncoming) {
      // We can safely destroy the underlying WebSocket as it is no longer in use.
      // HACK: Replacing the state will delete `whenAbortedTask`, which is the task that is
      //   currently executing, which will crash. We know we're at the end of the task here
      //   so detach it as a work-around.
      whenAbortedTask.detach([](auto&&) {});
      native.state.init<Released>();
    } else {
      // Either we haven't received the incoming disconnect yet, or there are writes
      // in-flight. In either case, we need to wait for those to happen before we destroy the
      // underlying object, or we might have a UAF situation. Those other operations should
      // fail shortly and notice the `outgoingAborted` flag when they do.
    }
  } catch (...) {
    auto ex = kj::getCaughtExceptionAsKj();
    if (ex.getType() != kj::Exception::Type::DISCONNECTED) {
      LOG_EXCEPTION_IF_INTERNAL("webSocketWhenAborted", ex);
    }
  }
}

LegacyWebSocketAdapter::Accepted::~Accepted() noexcept(false) {
  if (closeWritten.get() != nullptr && closeWritten->isWaiting()) closeWritten->fulfill();
  KJ_IF_SOME(a, actorMetrics) {
    a.get()->webSocketClosed();
  }
  KJ_IF_SOME(count, nonHibernatableWebSocketCount) {
    --count->count;
  }
}

void LegacyWebSocketAdapter::startReadLoop(
    jsg::Lock& js, kj::Maybe<kj::Rc<InputGate::CriticalSection>> cs) {
  size_t maxMessageSize = incomingMessageLimit(js);

  // If the kj::WebSocket happens to be an AbortableWebSocket (see util/abortable.h), then
  // calling readLoop here could throw synchronously if the canceler has already been tripped.
  // Using kj::evalNow() here let's us capture that and handle correctly.
  //
  // We catch exceptions and return Maybe<Exception> instead since we want to handle the exceptions
  // in awaitIo() below, but we don't want the KJ exception converted to JavaScript before we can
  // examine it.
  kj::Promise<kj::Maybe<kj::Exception>> promise = readLoop(kj::mv(cs), maxMessageSize);

  auto& context = IoContext::current();

  auto hasLocalPeer = [&]() {
    KJ_IF_SOME(p, peer) {
      return p.isAlive();
    }
    return false;
  };
  const bool localPeer = hasLocalPeer();
  const auto taskKind = localPeer ? IoContext::ActorTask::LOCAL_SOCKET_TRANSPORT : IoContext::ActorTask::WORK;
  if (!localPeer) {
    promise = promise.attach(context.registerPendingEvent());
  }

  // We put the read loop in a `waitUntil`, since there would otherwise be a race condition between
  // delivering the final close message and the request being canceled due to client disconnect.
  // This `waitUntil` will not significantly extend the lifetime of the request in practice, as the
  // request otherwise ends when the client disconnects, and the read loop will also end when the
  // client disconnects -- we just want to ensure that they happen in the right order.
  //
  // TODO(bug): Using waitUntil() for this purpose is only correct for WebSockets originating from
  //   the eyeball. For an outgoing WebSocket, we should just do addTask(). Alternatively, perhaps
  //   we need to adjust the cancellation logic to wait for whenThreadIdle() before cancelling,
  //   which would then allow close messages to be delivered from eyeball connections without any
  //   use of waitUntil().
  //
  // TODO(cleanup): We have to use awaitIoLegacy() so that we can handle registerPendingEvent()
  //   manually. Ideally, we'd refactor things such that a WebSocketPair where both ends are
  //   accepted locally is implemented completely in JavaScript space, using jsg::Promise instead
  //   of kj::Promise, and then only use awaitIo() on truly remote WebSockets.
  // TODO(cleanup): Should addWaitUntil() take jsg::Promise instead of kj::Promise?
  //
  // The WebSocket owns this adapter for its whole life, so `self` keeps the adapter alive by
  // holding a reference to the WebSocket.
  auto self = kj::Own<LegacyWebSocketAdapter>(this, kj::NullDisposer::instance)
                  .attach(jsg::Ref<WebSocket>(kj::addRef(shell)));
  context.addWaitUntil(context.awaitJs(js,
      context.awaitIoLegacy(js, kj::mv(promise), taskKind)
          .then(js,
              [self = kj::mv(self)](jsg::Lock& js, kj::Maybe<kj::Exception>&& maybeError) mutable {
    KJ_IF_SOME(e, maybeError) {
      self->reportReadFailure(js, kj::mv(e));
    }
  })), taskKind);
}

void LegacyWebSocketAdapter::reportReadFailure(jsg::Lock& js, kj::Exception&& error) {
  auto& native = *farNative;
  if (!native.closedIncoming && error.getType() == kj::Exception::Type::DISCONNECTED) {
    auto event = js.alloc<CloseEvent>(
        1006, kj::str("WebSocket disconnected without sending Close frame."), false);
    {
      // Old compatibility dates propagate listener exceptions. Preserve the
      // readyState seen by the listener, but on either exit mark the event
      // delivered before direct endpoint cleanup can schedule another 1006.
      KJ_DEFER(native.closedIncoming = true);
      dispatchReportOnly(js, shell, kj::mv(event));
    }
    if (native.state.is<Accepted>()) tryReleaseNative(js);
  } else {
    native.closedIncoming = true;
    reportError(js, kj::mv(error));
  }
}

kj::Promise<void> LegacyWebSocketAdapter::runDirect(IoContext& context,
    Native& native,
    size_t maxMessageSize,
    jsg::Ref<WebSocket> owner) {
  // The endpoint owns this task alongside its event scope, and the task pins the JS
  // WebSocket. Cancel the transport (including any outstanding sends) before request drain.
  auto release = kj::defer([this, &native, &context, owner = kj::mv(owner)]() mutable {
    // A script can keep the socket (and even the event scope via waitUntil)
    // indefinitely. Traffic observation and the ability to charge new writes
    // end here. Queued writes already own their individual adjustments.
    auto retiredObserver = kj::mv(observer);
    observer = kj::none;
    outgoingMemory = kj::none;
    KJ_IF_SOME(active, native.state.tryGet<Accepted>()) {
      auto frame = kj::mv(active.acceptFrame);
      native.outgoingAborted = true;
      if (native.isPumping) active.cancelIo(KJ_EXCEPTION(DISCONNECTED, "WebSocket canceled"));
      native.state.init<Released>();
      if (!native.closedIncoming && context.getAbortReason() == kj::none) {
        // A caller can cancel the task before receive() reports a peer disconnect. The old
        // pipe's read loop ran in waitUntil and delivered the 1006 in that case. Only move
        // the shell to drain, never the transport or a pending send.
        context.addWaitUntil(context.run([this, owner = kj::mv(owner), frame = kj::mv(frame)](
                                             Worker::Lock& lock) mutable {
          jsg::AsyncContextFrame::Scope scope(lock, frame);
          reportReadFailure(lock, KJ_EXCEPTION(DISCONNECTED, "WebSocket request canceled"));
        }), IoContext::ActorTask::LOCAL_SOCKET_TRANSPORT);
      }
    }
  });

  // Only the subscription and its owner are needed while the transport is open. Enter the
  // closing coroutine once the subscription has ended, including on a context abort.
  static const auto finish = [](LegacyWebSocketAdapter& self, IoContext& context, Native& native,
                                 kj::Maybe<kj::Exception> failure) -> kj::Promise<void> {
    if (failure == kj::none) {
      // A Close may precede our final send, or JS may reply asynchronously with allowHalfOpen.
      // A write failure in that interval still belongs to this same terminal task.
      KJ_IF_SOME(accepted, native.state.tryGet<Accepted>()) {
        if (accepted.writeFailure.get() == nullptr) {
          auto closed = kj::newPromiseAndFulfiller<void>();
          accepted.closeWritten = kj::mv(closed.fulfiller);
          auto socket = accepted.ws.addRef();
          KJ_TRY {
            co_await closed.promise.exclusiveJoin(socket->whenAborted()).exclusiveJoin(context.onAbort());
          }
          KJ_CATCH(error) {
            failure = kj::mv(error);
          }
        }
      }
    }
    KJ_IF_SOME(reason, context.getAbortReason()) {
      kj::throwFatalException(kj::mv(reason));
    }
    // Ending a subscription or canceling a receive is only the wake-up. Keep the first
    // write error with its originating pump. A throwing listener belongs to the read side.
    kj::Own<Accepted::WriteFailure> write;
    if (!*native.dispatchFailed) {
      KJ_IF_SOME(accepted, native.state.tryGet<Accepted>()) {
        write = kj::mv(accepted.writeFailure);
      }
    }
    if (write.get() != nullptr) failure = kj::mv(write->error);
    KJ_IF_SOME(error, failure) {
      co_await context.run([&self, &native, write = kj::mv(write), copy = error.clone()](
                               Worker::Lock& lock) mutable {
        // Leave the accept frame available to release() until we actually enter JS.
        kj::Maybe<jsg::Ref<jsg::AsyncContextFrame>> frame;
        if (write.get() != nullptr) {
          frame = kj::mv(write->frame);
        } else KJ_IF_SOME(active, native.state.tryGet<Accepted>()) {
          frame = kj::mv(active.acceptFrame);
        }
        jsg::AsyncContextFrame::Scope scope(lock, frame);
        self.reportReadFailure(lock, kj::mv(copy));
      }).exclusiveJoin(context.onAbort());
      // A retryable JS exception is represented as DISCONNECTED. Do not let the entrypoint
      // classify a failed listener as an ordinary client disconnect.
      if (*native.dispatchFailed && error.getType() == kj::Exception::Type::DISCONNECTED) {
        // Keep the JSG exception envelope intact so logging treats it as a script exception.
        kj::throwFatalException(kj::Exception(
            kj::Exception::Type::FAILED, __FILE__, __LINE__, kj::str(error.getDescription())));
      }
      kj::throwFatalException(kj::mv(error));
    }
    if (!native.closeHandshake.sent || !native.closeHandshake.received) {
      kj::throwFatalException(KJ_EXCEPTION(DISCONNECTED, "WebSocket close handshake interrupted"));
    }
  };
  return readLoop(kj::none, maxMessageSize)
      .then([this, &native, &context](kj::Maybe<kj::Exception> failure) {
    return finish(*this, context, native, kj::mv(failure));
  }).attach(kj::mv(release));
}

void LegacyWebSocketAdapter::requireHibernatableMutationAllowed() {
  if (!isHibernatable()) return;
  KJ_IF_SOME(context, IoContext::tryCurrent()) {
    KJ_IF_SOME(actor, context.getActor()) {
      KJ_IF_SOME(manager, actor.getHibernationManager()) {
        manager->requireSocketMutationAllowed();
      }
    }
  }
}

void LegacyWebSocketAdapter::send(
    jsg::Lock& js, kj::OneOf<kj::ArrayPtr<const byte>, kj::String> message) {
  if (abandonedUpgrade) return;
  requireHibernatableMutationAllowed();
  auto& native = *farNative;
  JSG_REQUIRE(!native.closedOutgoing, TypeError, "Can't call WebSocket send() after close().");
  auto payloadBytes = message.is<kj::String>() ? message.get<kj::String>().size()
      : message.get<kj::ArrayPtr<const byte>>().size();
  if (native.outgoingAborted || native.state.is<Released>()) {
    // The standard counts data that send() discards in bufferedAmount, too.
    native.bufferedAmount += payloadBytes;

    // Per the spec, we should silently ignore send()s that happen after the connection is closed.
    // NOTE: The spec claims send() should also silently ignore messages sent after a close message
    //   has been sent or received cleanly. We ignore this advice:
    // * If close has been sent, i.e. close() has been called, then calling send() is clearly a
    //   bug, and we'd like to help people debug, so we throw an exception above. (This point is
    //   debatable, we could change it.)
    // * It makes no sense that *receiving* a close message should prevent further calls to send().
    //   The spec seems broken here. What if you need to send a couple final messages for a clean
    //   shutdown?
    return;
  } else if (awaitingHibernatableError()) {
    // Ready for the hibernatable error event state, after encountering an error, the websocket
    // isn't able to send outbound messages; let's release it.
    native.bufferedAmount += payloadBytes;
    tryReleaseNative(js);
    return;
  }

  if (native.state.is<AwaitingConnection>() && FeatureFlags::get(js).getPedanticWpt()) {
    // Per the WHATWG WebSocket spec, send() on a WebSocket that is still CONNECTING throws an
    // InvalidStateError. See https://websockets.spec.whatwg.org/#dom-websocket-send step 1.
    JSG_FAIL_REQUIRE(
        DOMInvalidStateError, "Can't call WebSocket send() before the connection is open.");
  }
  JSG_REQUIRE(native.state.is<Accepted>(), TypeError,
      "You must call one of accept() or state.acceptWebSocket() on this WebSocket before sending "
      "messages.");

  auto memory = chargeOutgoing(payloadBytes);
  auto maybeOutputLock = IoContext::current().waitForOutputLocksIfNecessary();
  auto msg = [&]() -> kj::WebSocket::Message {
    KJ_SWITCH_ONEOF(message) {
      KJ_CASE_ONEOF(text, kj::String) {
        return kj::mv(text);
        break;
      }
      KJ_CASE_ONEOF(data, kj::ArrayPtr<const byte>) {
        // `data` aliases the V8 BackingStore, which lives inside the V8
        // sandbox, which may be MPK protected. The message is queued here and
        // only framed and written by pump() on the kj event loop, without the
        // MPK, which we get with the isolate lock. Copy while we still hold
        // the lock. This also decouples the queued message from the
        // BackingStore, so detaching the buffer after send() cannot change
        // what gets sent.
        return kj::heapArray(data);
        break;
      }
    }

    KJ_UNREACHABLE;
  }();

  sendOrQueue(js, GatedMessage{kj::mv(maybeOutputLock), kj::mv(msg), 0, kj::mv(memory)},
      payloadBytes);
}

void LegacyWebSocketAdapter::close(
    jsg::Lock& js, jsg::Optional<int> code, jsg::Optional<jsg::USVString> reason) {
  auto& native = *farNative;

  // Per the spec, close code and reason validation must happen before any readyState checks.
  // See https://websockets.spec.whatwg.org/#dom-websocket-close step 1.
  KJ_IF_SOME(c, code) {
    if (FeatureFlags::get(js).getPedanticWpt()) {
      // The WHATWG WebSocket spec allows only 1000 (Normal Closure) or the range 3000-4999
      // (reserved for libraries/frameworks and private use, per RFC 6455 Section 7.4.2).
      JSG_REQUIRE(c == 1000 || (c >= 3000 && c <= 4999), DOMInvalidAccessError,
          "Invalid WebSocket close code: ", c, ".");
    } else {
      // Legacy behavior: accept the full 1000-4999 range, only rejecting four codes that
      // RFC 6455 Section 7.4.1 reserves and forbids endpoints from sending in a Close frame:
      //   1004 - Reserved (no defined meaning)
      //   1005 - No Status Rcvd (only used internally to indicate no code was present)
      //   1006 - Abnormal Closure (only used internally when connection drops without a Close frame)
      //   1015 - TLS Handshake failure (only used internally, never sent over the wire)
      JSG_REQUIRE(c >= 1000 && c < 5000 && c != 1004 && c != 1005 && c != 1006 && c != 1015,
          DOMInvalidAccessError, "Invalid WebSocket close code: ", c, ".");
    }
  }

  // Per the WHATWG WebSocket spec and RFC 6455 Section 5.5, the close frame body must not exceed
  // 125 bytes (2-byte status code + up to 123 bytes of reason). Throw a SyntaxError if the
  // reason's UTF-8 encoding is longer than 123 bytes.
  if (FeatureFlags::get(js).getWebsocketCloseReasonByteLimit()) {
    KJ_IF_SOME(r, reason) {
      JSG_REQUIRE(r.size() <= 123, DOMSyntaxError,
          "WebSocket close reason must not be longer than 123 bytes when UTF-8 encoded.");
    }
  }

  // The default code of 1005 cannot have a reason, per the standard, so if a reason is specified
  // then there must be a code, too.
  JSG_REQUIRE(reason == kj::none || code != kj::none, DOMInvalidAccessError,
      "If you specify a WebSocket close reason, you must also specify a code.");
  if (abandonedUpgrade) return;

  // Handle close before connection is established for websockets obtained through `new WebSocket()`.
  KJ_IF_SOME(pending, native.state.tryGet<AwaitingConnection>()) {
    pending.canceler.cancel(kj::str("Called close before connection was established."));

    // Strictly speaking, we might not be all the way released by now, but we definitely shouldn't
    // worry about canceling again.
    native.state.init<Released>();
    return;
  }

  if (native.closedOutgoing || native.outgoingAborted || native.state.is<Released>()) {
    // See comments in send(), above, which also apply here. Note that we opt to ignore a
    // double-close() per spec, whereas send()-after-close() throws (off-spec).

    return;
  } else if (awaitingHibernatableError()) {
    // Ready for the hibernatable error event state, after encountering an error, the websocket
    // isn't able to send outbound messages; let's release it.
    tryReleaseNative(js);
    return;
  }
  JSG_REQUIRE(native.state.is<Accepted>(), TypeError,
      "You must call one of accept() or state.acceptWebSocket() on this WebSocket before sending "
      "messages.");

  assertNoError(js);
  requireHibernatableMutationAllowed();

  sendOrQueue(js, GatedMessage{IoContext::current().waitForOutputLocksIfNecessary(),
    kj::WebSocket::Close{
      // Code 1005 actually translates to sending a close message with no body on the wire.
      static_cast<uint16_t>(code.orDefault(1005)),
      kj::mv(reason).orDefault(jsg::USVString(kj::str())),
    }});
}

int LegacyWebSocketAdapter::getReadyState() {
  if (abandonedUpgrade) return WebSocket::READY_STATE_CLOSED;
  auto& native = *farNative;
  if ((native.closedIncoming && native.closedOutgoing) || error != kj::none) {
    return WebSocket::READY_STATE_CLOSED;
  } else if (native.closedIncoming || native.closedOutgoing) {
    // Bizarrely, the spec uses the same state for a close message having been sent *or* received,
    // even though these are very different states from the point of view of the application.
    return WebSocket::READY_STATE_CLOSING;
  } else if (native.state.is<AwaitingConnection>()) {
    return WebSocket::READY_STATE_CONNECTING;
  }
  return WebSocket::READY_STATE_OPEN;
}

void LegacyWebSocketAdapter::abandonHibernatableUpgrade() {
  abandonedUpgrade = true;
}

double LegacyWebSocketAdapter::getBufferedAmount() {
  return static_cast<double>(farNative->bufferedAmount);
}

bool LegacyWebSocketAdapter::isAccepted() {
  return farNative->state.is<Accepted>();
}

bool LegacyWebSocketAdapter::isReleased() {
  return farNative->state.is<Released>();
}

bool LegacyWebSocketAdapter::isAwaitingCoupling() {
  return farNative->state.is<AwaitingAcceptanceOrCoupling>();
}

bool LegacyWebSocketAdapter::isHibernatable() {
  KJ_IF_SOME(state, farNative->state.tryGet<Accepted>()) {
    return state.isHibernatable();
  }
  return false;
}

void LegacyWebSocketAdapter::setObserver(kj::Own<WebSocketObserver> observer) {
  this->observer = kj::mv(observer);
}

kj::Ptr<bool> LegacyWebSocketAdapter::getDispatchFailed() {
  return farNative->dispatchFailed.asPtr();
}

const WebSocket::CloseHandshake& LegacyWebSocketAdapter::getCloseHandshake() {
  return farNative->closeHandshake;
}

kj::Maybe<kj::String> LegacyWebSocketAdapter::getPreferredExtensions(
    kj::WebSocket::ExtensionsContext ctx) {
  KJ_SWITCH_ONEOF(farNative->state) {
    KJ_CASE_ONEOF(ws, AwaitingConnection) {
      return kj::none;
    }
    KJ_CASE_ONEOF(container, AwaitingAcceptanceOrCoupling) {
      if (container.ws.get() == nullptr) return kj::none;
      return container.ws->getPreferredExtensions(ctx);
    }
    KJ_CASE_ONEOF(container, Accepted) {
      if (container.ws.pending()) return kj::none;
      return container.ws->getPreferredExtensions(ctx);
    }
    KJ_CASE_ONEOF(container, Released) {
      return kj::none;
    }
  }
  return kj::none;
}

kj::Maybe<kj::StringPtr> LegacyWebSocketAdapter::getUrl() {
  return url;
}

kj::Maybe<kj::StringPtr> LegacyWebSocketAdapter::getProtocol() {
  return protocol;
}

kj::Maybe<kj::StringPtr> LegacyWebSocketAdapter::getExtensions() {
  return extensions;
}

kj::Maybe<jsg::JsValue> LegacyWebSocketAdapter::deserializeAttachment(jsg::Lock& js) {
  return serializedAttachment.map([&](kj::ArrayPtr<byte> attachment) -> jsg::JsValue {
    jsg::Deserializer deserializer(js, attachment, kj::none, kj::none,
        jsg::Deserializer::Options{
          .version = 15,
          .readHeader = true,
        });

    return deserializer.readValue(js);
  });
}

void LegacyWebSocketAdapter::serializeAttachment(jsg::Lock& js, jsg::JsValue attachment) {
  requireHibernatableMutationAllowed();
  jsg::Serializer serializer(js,
      jsg::Serializer::Options{
        .version = 15,
        .omitHeader = false,
      });
  serializer.write(js, attachment);
  auto released = serializer.release();
  JSG_REQUIRE(released.data.size() <= MAX_ATTACHMENT_SIZE, Error,
      "A WebSocket 'attachment' cannot be larger than ", MAX_ATTACHMENT_SIZE,
      " bytes."
      "'attachment' was ",
      released.data.size(), " bytes.");
  serializedAttachment = kj::mv(released.data);
}

void LegacyWebSocketAdapter::setAutoResponseStatus(
    kj::Maybe<kj::Date> time, kj::Promise<void> autoResponsePromise) {
  autoResponseTimestamp = time;
  // If the IoContext that owned the auto-response state is gone, the pump that would have waited
  // for `autoResponsePromise` went with it.
  KJ_IF_SOME(native, farNative.tryGetWithoutCurrentContext()) {
    if (native.autoResponse.get() != nullptr) {
      native.autoResponse->ongoingAutoResponse = kj::mv(autoResponsePromise);
    }
  }
}

kj::Maybe<kj::Date> LegacyWebSocketAdapter::getAutoResponseTimestamp() {
  return autoResponseTimestamp;
}

void LegacyWebSocketAdapter::dispatchOpen(jsg::Lock& js) {
  constexpr kj::StringPtr kOpenEvent = "open"_kj;
  dispatchWithFailFast(js, shell, js.alloc<Event>(kOpenEvent, Event::Init{}, Trusted::YES));
}

kj::Maybe<LegacyWebSocketAdapter::GatedMessage> LegacyWebSocketAdapter::Native::takeNext() {
  if (backlog.get() == nullptr || backlog->size() == 0) return kj::none;
  return backlog->release(*backlog->ordered().begin());
}

void LegacyWebSocketAdapter::sendOrQueue(
    jsg::Lock& js, GatedMessage message, size_t payloadBytes) {
  auto& native = *farNative;
  auto& accepted = KJ_ASSERT_NONNULL(native.state.tryGet<Accepted>());
  const bool close = message.message.is<kj::WebSocket::Close>();
  const bool mustQueue = native.isPumping || accepted.ws.pending();

  // Count auto-pongs at enqueue time so they cannot overtake a regular message.
  if (auto* status = native.autoResponse.get()) {
    message.pendingAutoResponses = status->pendingAutoResponseDeque.size() - status->queuedAutoResponses;
    status->queuedAutoResponses = status->pendingAutoResponseDeque.size();
  }
  if (mustQueue) {
    if (native.backlog.get() == nullptr) native.backlog = kj::heap<OutgoingMessagesMap>();
    native.backlog->insert(kj::mv(message));
    if (accepted.ws.pending()) accepted.ws.deferPump(js);
  }
  if (close) {
    native.closedOutgoing = true;
    closedOutgoingForHib = true;
  } else {
    native.bufferedAmount += payloadBytes;
  }
  if (!mustQueue) startPump(js, kj::mv(message));
}

void LegacyWebSocketAdapter::startPump(jsg::Lock& js, GatedMessage first) {
  auto& native = *farNative;
  auto& context = IoContext::current();
  auto& accepted = KJ_ASSERT_NONNULL(native.state.tryGet<Accepted>());
  KJ_ASSERT(!native.isPumping && !accepted.ws.pending());
  kj::Maybe<kj::Own<kj::PromiseFulfiller<void>>> pumpCompletion;
  if (accepted.isHibernatable()) {
    auto completion = kj::newPromiseAndFulfiller<void>();
    native.autoResponse->maybePumpCompletion =
        completion.promise.catch_([](kj::Exception&&) {}).fork();
    pumpCompletion = kj::mv(completion.fulfiller);
  }
  auto promise = kj::evalNow([&, pumpCompletion = kj::mv(pumpCompletion)]() mutable {
    return accepted.wrapIo([&](kj::Rc<kj::WebSocket> socket) {
      return pump(context, kj::mv(first), kj::mv(socket), native, observer, kj::mv(pumpCompletion));
    });
  });
  if (accepted.direct) {
    // The direct session must fail even if the read never completes. Run this *outside*
    // wrapIo() so that canceling a pending read cannot cancel the write's own continuation.
    promise = promise.catch_([&native, frame = jsg::AsyncContextFrame::currentRef(js)](
                                 kj::Exception&& error) mutable -> kj::Promise<void> {
      KJ_IF_SOME(live, native.state.tryGet<Accepted>()) {
        if (live.writeFailure.get() == nullptr) {
          // An abort of the native inbox is reported as DISCONNECTED. Save the actual
          // cause before waking any of the three possible terminal waits.
          live.writeFailure = kj::heap<Accepted::WriteFailure>(
              Accepted::WriteFailure{error.clone(), kj::mv(frame)});
          if (live.closeWritten.get() != nullptr) {
            if (live.closeWritten->isWaiting()) live.closeWritten->reject(kj::mv(error));
          } else {
            auto socket = live.ws.addRef();
            KJ_IF_SOME(events, kj::dynamicDowncastIfAvailable<WebSocketEvents>(*socket)) {
              events.abort();
            } else {
              live.cancelIo(error);
            }
          }
        }
      }
      // runDirect is the sole terminal reporter.
      return kj::READY_NOW;
    });

    if (context.tryGetAsyncTracker() == kj::none && !context.isInspectorEnabled()) {
      // send() returns void. A normal native write resolves no JS promise
      // and the pump has already accounted for bytes and drained its queue.
      // The task holds the shell. Its Native belongs to this I/O loop, and
      // IoContext destroys tasks before the objects they reference.
      KJ_DASSERT(context.getActor() == kj::none);
      context.addTask(promise.then(
          [&native, owner = jsg::Ref<WebSocket>(kj::addRef(shell))]() {
        // A previous pump can finish while a later one is still writing. Failed writes
        // stay with runDirect even when Close raced the final send.
        if (!native.outgoingAborted && native.closedIncoming && native.closedOutgoing &&
            !native.isPumping && native.state.is<Accepted>()) {
          native.state.init<Released>();
        }
      }));
      return;
    }
  }

  // TODO(cleanup): We use awaitIoLegacy() here because we don't want this to count as a pending
  //   event if this is a WebSocketPair with the other end being handled in the same isolate.
  //   In that case, the pump can hang if accept() is never called on the other end. Ideally,
  //   this scenario would be handled in-isolate using jsg::Promise, but that would take some
  //   refactoring.
  finishPump(js, context.awaitIoLegacy(js, kj::mv(promise)), accepted.direct);
}

void LegacyWebSocketAdapter::finishPump(jsg::Lock& js, jsg::Promise<void> result, bool direct) {
  // The JS shell owns this adapter through either continuation.
  result.then(js,
          [this, direct, thisHandle = jsg::Ref<WebSocket>(kj::addRef(shell))](jsg::Lock& js) {
    auto& native = *farNative;
    if (native.outgoingAborted) {
      if (direct) return;
      if (awaitingHibernatableRelease()) {
        // We have a hibernatable websocket -- we don't want to dispatch a regular error event.
        tryReleaseNative(js);
      } else {
        // Apparently, the peer stopped accepting messages (probably, disconnected entirely), but
        // this didn't cause our writes to fail, maybe due to timing. Let's set the error now.
        reportError(js, KJ_EXCEPTION(DISCONNECTED, "WebSocket peer disconnected"));
      }
    } else if (native.closedIncoming && native.closedOutgoing) {
      if (awaitingHibernatableRelease()) {
        // TODO(someday): These async races can be pretty complicated, and while it's good to have
        // tests to make sure we're not broken, it would be nice to refactor this code eventually.

        // Hibernatable WebSockets had a subtle race condition where one pump() promise would
        // start right after a previous pump() completed, but before this continuation ran.
        //
        // This race prevented close messages from being sent from inside the webSocketClose()
        // handler because prior to the CLOSE getting sent in the second pump(), the promise
        // continuation following the first pump() would transition us from Accepted to Released,
        // triggering the canceler and cancelling the outgoing CLOSE of the second pump() promise.
        //
        // For a more detailed explanation, see https://github.com/cloudflare/workerd/pull/1535.
        tryReleaseNative(js);
      } else KJ_IF_SOME(active, native.state.tryGet<Accepted>()) {
        // A prior send can resolve in JS just after a direct socket has started a new
        // write for its close reply. The second pump must finish before releasing it.
        if (active.direct) {
          tryReleaseNative(js);
        } else {
          native.state.init<Released>();
        }
      } else if (native.state.is<Released>()) {
        // While we were awaiting the jsg::Promise, someone else released our state. That's fine.
      } else {
        KJ_FAIL_ASSERT("Unexpected native web socket state", native.state);
      }
    }
  },
          // Note: `this` is transitively owned by `thisHandle`.
          // TODO(soon): Use a direct strong or weak ref to `this` instead.
          [this, thisHandle = jsg::Ref<WebSocket>(kj::addRef(shell))](
              jsg::Lock& js, jsg::Value&& exception) mutable {
    if (awaitingHibernatableRelease()) {
      // We have a hibernatable websocket -- we don't want to dispatch a regular error event.
      tryReleaseNative(js);
    } else {
      reportError(js, jsg::JsValue(exception.getHandle(js)).addRef(js));
    }
  });
}

kj::Promise<void> LegacyWebSocketAdapter::sendAutoResponse(
    kj::String message, kj::WeakRc<kj::WebSocket> ws, kj::Promise<void> writeBarrier) {
  KJ_IF_SOME(native, farNative.tryGetWithoutCurrentContext()) {
    if (native.closedOutgoing) {
      return kj::READY_NOW;
    } else if (native.isPumping) {
      auto completion = kj::newPromiseAndFulfiller<void>();
      native.autoResponse->pendingAutoResponseDeque.push(
          AutoResponse::Pending{kj::mv(message), kj::mv(completion.fulfiller)});
      return kj::mv(completion.promise);
    }
  } else if (closedOutgoingForHib) {
    // The IoContext that owned the auto-response state is gone, and its pump with it, but
    // `closedOutgoingForHib` still records whether a close was sent.
    return kj::READY_NOW;
  }

  return writeBarrier.then([message = kj::mv(message), ws = kj::mv(ws)]() mutable {
    return KJ_REQUIRE_NONNULL(ws.tryGet(), "WebSocket destroyed before auto-response")
        .send(message)
        .attach(kj::mv(message));
  });
}

namespace {

size_t countBytesFromMessage(const kj::WebSocket::Message& message) {
  // This does not count the extra data of the RPC frame or the savings from any compression.
  // We're incentivizing customers to use reasonably sized messages, not trying to get an exact
  // count of how many bytes went over the wire.

  KJ_SWITCH_ONEOF(message) {
    KJ_CASE_ONEOF(s, kj::String) {
      return s.size();
    }
    KJ_CASE_ONEOF(a, kj::Array<byte>) {
      return a.size();
    }
    KJ_CASE_ONEOF(c, kj::WebSocket::Close) {
      // If we include the size of the close code, that could incentivize our customers to omit
      // sending Close frames when appropriate. The same cannot be said for the close reason since
      // someone could encapsulate their final message in it to save costs.
      return c.reason.size();
    }
  }

  KJ_UNREACHABLE;
}

}  // namespace

kj::Promise<void> LegacyWebSocketAdapter::pump(IoContext& context,
    GatedMessage first,
    kj::Rc<kj::WebSocket> ws,
    Native& native,
    kj::Maybe<kj::Own<WebSocketObserver>>& observer,
    kj::Maybe<kj::Own<kj::PromiseFulfiller<void>>> pumpCompletion) {
  KJ_ASSERT(!native.isPumping);
  native.isPumping = true;
  auto* autoResponse = native.autoResponse.get();
  bool completed = false;
  KJ_DEFER({
    // Clear both together, including on cancellation. A new send after this point starts its
    // own pump and no drained table capacity stays attached to an idle socket.
    native.isPumping = false;
    native.backlog = nullptr;

    // Preserve the existing behavior of silently dropping queued auto-responses when the pump
    // exits before sending them.
    while (autoResponse != nullptr && !autoResponse->pendingAutoResponseDeque.empty()) {
      auto pending = KJ_ASSERT_NONNULL(autoResponse->pendingAutoResponseDeque.pop());
      pending.fulfiller->fulfill();
    }

    if (!completed) {
      // We didn't make it to `completed = true` at the end of this function, so either an
      // exception was thrown or the task was canceled. Either way, we cannot send any further
      // messages, because the connection is in a broken state and will just throw more exceptions.
      // Setting `outgoingAborted` stops us from even trying to queue any more messages.
      native.outgoingAborted = true;
    }

    if (pumpCompletion != kj::none) {
      auto completion = kj::mv(KJ_ASSERT_NONNULL(pumpCompletion));
      completion->fulfill();
      autoResponse->maybePumpCompletion = kj::none;
    }
  });

  // If we have a ongoingAutoResponse, we must co_await it here because there's a ws.send()
  // in progress. Otherwise there can occur ws.send() race problems.
  if (autoResponse != nullptr) {
    KJ_IF_SOME(promise, autoResponse->ongoingAutoResponse) {
      co_await promise;
      autoResponse->ongoingAutoResponse = kj::none;
    }
  }

  kj::Maybe<GatedMessage> next = kj::mv(first);
  do {
    while (next != kj::none) {
      auto gatedMessage = kj::mv(KJ_ASSERT_NONNULL(next));
      KJ_IF_SOME(promise, gatedMessage.outputLock) {
        co_await promise;
      }

      // A constructor failure aborts the IoContext. Messages sent from a constructor always wait
      // for an output gate, so this is the first line that runs after the constructor completes.
      // Do not send its queued messages after it fails.
      if (context.getAbortReason() != kj::none) {
        co_return;
      }

      auto size = countBytesFromMessage(gatedMessage.message);

      while (gatedMessage.pendingAutoResponses > 0) {
        auto pending = KJ_ASSERT_NONNULL(autoResponse->pendingAutoResponseDeque.pop());
        KJ_DEFER(pending.fulfiller->fulfill());
        gatedMessage.pendingAutoResponses--;
        autoResponse->queuedAutoResponses--;
        co_await ws->send(pending.message);
      }

      KJ_SWITCH_ONEOF(gatedMessage.message) {
        KJ_CASE_ONEOF(text, kj::String) {
          co_await ws->send(text);
          native.bufferedAmount -= text.size();
          break;
        }
        KJ_CASE_ONEOF(data, kj::Array<byte>) {
          co_await ws->send(data);
          native.bufferedAmount -= data.size();
          break;
        }
        KJ_CASE_ONEOF(close, kj::WebSocket::Close) {
          co_await ws->close(close.code, close.reason);
          native.closeHandshake.sent = true;
          break;
        }
      }

      KJ_IF_SOME(o, observer) {
        o->sentMessage(size);
      }

      KJ_IF_SOME(a, context.getActor()) {
        a.getMetrics().sentWebSocketMessage(size);
      }
      next = native.takeNext();
    }

    // If there are any auto-responses left to process, we should do it now.
    // We should also check if the last sent message was a close. Shouldn't happen.
    while (autoResponse != nullptr && !autoResponse->pendingAutoResponseDeque.empty() &&
        !native.closedOutgoing) {
      auto pending = KJ_ASSERT_NONNULL(autoResponse->pendingAutoResponseDeque.pop());
      KJ_DEFER(pending.fulfiller->fulfill());
      co_await ws->send(pending.message);
    }

    // A regular message may have arrived while waiting for an auto-response write.
    next = native.takeNext();
  } while (next != kj::none);

  completed = true;
}

kj::Maybe<jsg::ExternalMemoryAdjustment> LegacyWebSocketAdapter::chargeOutgoing(
    size_t payloadBytes) {
  KJ_IF_SOME(target, outgoingMemory) {
    return target->getAdjustment(payloadBytes + sizeof(GatedMessage));
  }
  return kj::none;
}

void LegacyWebSocketAdapter::tryReleaseNative(jsg::Lock& js) {
  // If the native WebSocket is no longer needed (the connection closed) and there are no more
  // messages to send, we can discard the underlying connection.
  auto& native = *farNative;
  if ((native.closedOutgoing || native.outgoingAborted) && !native.isPumping) {
    // Native WebSocket no longer needed; release.
    auto& accepted = KJ_ASSERT_NONNULL(native.state.tryGet<Accepted>());
    // Keep a failed direct writer's cause until runDirect has taken it, even if Close raced it.
    if (accepted.direct && native.outgoingAborted) return;
    native.state.init<Released>();
  }
}

kj::Array<kj::StringPtr> LegacyWebSocketAdapter::getHibernatableTags() {
  auto& accepted = JSG_REQUIRE_NONNULL(farNative->state.tryGet<Accepted>(), Error,
      "you must call 'acceptWebSocket()' before attempting to access the tags of a WebSocket.");
  JSG_REQUIRE(accepted.isHibernatable(), Error, "only hibernatable websockets can have tags.");
  return accepted.ws.getHibernatableTags();
}

kj::Promise<kj::Maybe<kj::Exception>> LegacyWebSocketAdapter::readLoop(
    kj::Maybe<kj::Rc<InputGate::CriticalSection>> cs, size_t maxMessageSize) {
  try {
    auto& context = IoContext::current();
    // `farNative` is an IoOwn, which can only be dereferenced while an IoContext is current, and
    // delivery resumes without one. Take a plain reference now, as pump() does. The Native
    // outlives the delivery task:
    // * startReadLoop() captures a strong ref to the WebSocket, which owns `farNative`, in the
    //   continuation of this promise.
    // * awaitIoLegacy() makes this promise an IoContext task. On teardown the IoContext destroys
    //   `tasks` before the `ownedObjects` that back IoOwns.
    // * In the direct case the caller instead pins the shell and keeps its original event scope
    //   alive until after cancellation of this promise.
    // Releasing the native socket only replaces `native.state`; the Native itself stays alive, so
    // its flags and state can still be read afterwards.
    auto& native = *farNative;
    auto dispatch = [this, &context, &native, cs = kj::mv(cs)](
                        kj::WebSocket::Message message) mutable -> kj::Promise<bool> {
      auto size = countBytesFromMessage(message);
      KJ_IF_SOME(o, observer) {
        o->receivedMessage(size);
      }

      context.getLimitEnforcer().topUpActor();
      KJ_IF_SOME(a, context.getActor()) {
        a.getMetrics().receivedWebSocketMessage(size);
      }

      // Re-enter the context with context.run(). This is arguably a bit unusual compared to other
      // I/O which is delivered by return from context.awaitIo(), but the difference here is that we
      // have a long stream of events over time. It makes sense to use context.run() each time a new
      // event arrives.
      // TODO(cleanup): The way context.run is defined, a capturing lambda is required here, which
      // is a bit unfortunate. We could simply things somewhat with a variation that would allow
      // something like context.run(handleMessage, *this, kj::mv(message)) where the acquired lock,
      // and the additional arguments are passed into handleMessage, avoiding the need for the
      // lambda here entirely.
      return context.run([this, &native, message = kj::mv(message)](auto& wLock) mutable {
        // Record the failure's origin here: its exception type cannot tell a listener's exception
        // from a transport failure, since JSG converts a retryable JavaScript Error to DISCONNECTED.
        // Nor would an exception detail help. The coupling never sees this exception, only the
        // pipe's DISCONNECTED when this WebSocket releases its end.
        KJ_ON_SCOPE_FAILURE(*native.dispatchFailed = true);
        jsg::Lock& js = wLock;
        if (native.closedIncoming || !native.state.is<Accepted>()) {
          // The incoming side was closed from outside the read loop while we waited for the lock,
          // and the native socket may already be gone. The WebSocket has already reported its
          // error and close, so drop the message and stop reading.
          return false;
        }
        // Emit the mark here, in-scope, so it isn't dropped for want of a perf-counter monitor
        // scope. The limiter stamps the time (dispatch time, ~= receive time).
        markWebSocketPerfEvent("ws_received"_kjc);
        KJ_SWITCH_ONEOF(message) {
          KJ_CASE_ONEOF(text, kj::String) {
            dispatchWithFailFast(js, shell,
                js.alloc<MessageEvent>(
                    js, js.str(text), kj::String(), kj::none, kj::none, Trusted::YES));
          }
          KJ_CASE_ONEOF(data, kj::Array<byte>) {
            if (binaryType_ == BinaryType::BLOB) {
              // Per the WHATWG spec, deliver binary messages as Blob when binaryType is "blob".
              auto ab = jsg::JsArrayBuffer::create(js, data);
              auto blob = js.alloc<Blob>(js, jsg::JsBufferSource(ab), kj::str());
              dispatchWithFailFast(js, shell,
                  js.alloc<MessageEvent>(js, kj::str("message"), kj::mv(blob), kj::String(),
                      kj::none, kj::none, Trusted::YES));
            } else {
              jsg::JsValue ab = jsg::JsArrayBuffer::create(js, data);
              dispatchWithFailFast(js, shell,
                  js.alloc<MessageEvent>(js, ab, kj::String(), kj::none, kj::none, Trusted::YES));
            }
          }
          KJ_CASE_ONEOF(close, kj::WebSocket::Close) {
            native.closeHandshake.received = true;
            native.closedIncoming = true;
            if (!allowHalfOpen.toBool() && !native.closedOutgoing && !native.outgoingAborted &&
                !native.state.is<Released>()) {
              // When allowHalfOpen is false (the spec-compliant default with the
              // web_socket_auto_reply_to_close compat flag), automatically send a reciprocal
              // Close frame through the outgoing message pump so that readyState is CLOSED (3)
              // when the close event fires. Skip if a close frame was already sent (e.g. the
              // application called close() before the server sent its Close), or if the outgoing
              // side is otherwise unusable.
              sendOrQueue(js, GatedMessage{IoContext::current().waitForOutputLocksIfNecessary(),
                  kj::WebSocket::Close{close.code, kj::str(close.reason)}});
            }
            dispatchReportOnly(
                js, shell, js.alloc<CloseEvent>(close.code, kj::mv(close.reason), true));
            // Native WebSocket no longer needed; release.
            tryReleaseNative(js);
            return false;
          }
        }

        return true;
      }, cs.clone());
    };

    // The native transport calls the same dispatch code directly on arrival. No
    // receive, read coroutine or pending cancelable I/O is needed while idle.
    auto& initial = KJ_ASSERT_NONNULL(native.state.tryGet<Accepted>());
    if (initial.direct) {
      auto socket = initial.ws.addRef();
      KJ_IF_SOME(events, kj::dynamicDowncastIfAvailable<WebSocketEvents>(*socket)) {
        auto terminal = context.subscribeWebSocket(events, maxMessageSize, kj::mv(dispatch));
        return terminal.attach(kj::mv(socket)).then([]() -> kj::Maybe<kj::Exception> {
          return kj::none;
        }, [](kj::Exception&& error) -> kj::Maybe<kj::Exception> {
          return kj::mv(error);
        });
      }
    }

    // A pull-only socket (including a normal in-process WebSocketPair) still
    // needs a pending receive. Never retain an Accepted reference across JS.
    static const auto pull = [](Native& native, size_t limit, decltype(dispatch) deliver)
        -> kj::Promise<kj::Maybe<kj::Exception>> {
      try {
        for (;;) {
          auto& accepted = KJ_ASSERT_NONNULL(native.state.tryGet<Accepted>());
          if (accepted.writeFailure.get() != nullptr) co_return kj::none;
          auto message = co_await accepted.receive(limit);
          if (!(co_await deliver(kj::mv(message)))) co_return kj::none;
        }
      } catch (...) {
        co_return kj::getCaughtExceptionAsKj();
      }
    };
    if (initial.direct) {
      // A pull-only transport has no subscription to reject when the context aborts.
      return pull(native, maxMessageSize, kj::mv(dispatch))
          .exclusiveJoin(context.onAbort().then([]() -> kj::Maybe<kj::Exception> { KJ_UNREACHABLE; }));
    }
    return pull(native, maxMessageSize, kj::mv(dispatch));
  } catch (...) {
    return kj::Maybe<kj::Exception>(kj::getCaughtExceptionAsKj());
  }
}

jsg::Ref<WebSocketPair> WebSocketPair::constructor(jsg::Lock& js) {
  auto pair = [&]() {
    auto& context = IoContext::current();
    if (context.getActor() == kj::none && context.getMetrics().supportsOrdinaryWebSocket()) {
      return js.alloc<WebSocketPair>(js.alloc<WebSocket>(js, kj::Own<kj::WebSocket>()),
          js.alloc<WebSocket>(js, kj::Own<kj::WebSocket>()));
    }
    auto pipe = kj::newWebSocketPipe();
    return js.alloc<WebSocketPair>(js.alloc<WebSocket>(js, kj::mv(pipe.ends[0])),
        js.alloc<WebSocket>(js, kj::mv(pipe.ends[1])));
  }();
  auto first = pair->getFirst();
  auto second = pair->getSecond();

  first->setPeer(second.getWeakRef(js));
  second->setPeer(first.getWeakRef(js));
  return kj::mv(pair);
}

jsg::Ref<WebSocketPair::PairIterator> WebSocketPair::entries(jsg::Lock& js) {
  return js.alloc<PairIterator>(IteratorState{
    .pair = JSG_THIS,
    .index = 0,
  });
}

void LegacyWebSocketAdapter::reportError(jsg::Lock& js, kj::Exception&& e) {
  reportError(js, js.exceptionToJsValue(e.clone()));
}

void LegacyWebSocketAdapter::reportError(jsg::Lock& js, jsg::JsRef<jsg::JsValue> err) {
  // If this is the first error, raise the error event.
  if (error == kj::none) {
    auto msg = kj::str(v8::Exception::CreateMessage(js.v8Isolate, err.getHandle(js))->Get());
    error = err.addRef(js);

    // Report-only dispatch: the WebSocket is already errored out at this point, so a
    // throwing 'error' listener has its exception reported but triggers no further
    // fail-fast reaction.
    shell.dispatchEventImpl(js,
        js.alloc<ErrorEvent>(
            ErrorEvent::ErrorEventInit{.message = kj::mv(msg), .error = kj::mv(err)}),
        EventTarget::effectiveExceptionPolicy(js, EventTarget::DispatchExceptionPolicy::REPORT));
  }

  // After an error we don't allow further send()s. If the receive loop has also ended then we
  // can destroy the connection. Note that we don't set closedOutgoing = true because that flag
  // is specifically to indicate that `close()` has been called, and it causes `send()` to throw
  // an exception complaining specifically that `close()` was called, which would be
  // inappropriate in this case.
  //
  // This runs on every call, not just the first: the outgoing pump may have finished since the
  // error was first reported. Releasing Accepted also cancels any pending receive().
  auto& native = *farNative;
  native.outgoingAborted = true;
  if (native.closedIncoming && !native.isPumping) {
    KJ_IF_SOME(pending, native.state.tryGet<AwaitingConnection>()) {
      // Nothing worth canceling if we're reporting an error from the connection establishment
      // continuations.
      pending.canceler.release();
    }

    // We're no longer pumping so let's make sure we release the native connection here.
    native.state.init<Released>();
  }
}

void LegacyWebSocketAdapter::assertNoError(jsg::Lock& js) {
  KJ_IF_SOME(e, error) {
    js.throwException(e.addRef(js));
  }
}

void LegacyWebSocketAdapter::setPeer(jsg::WeakRef<WebSocket> other) {
  peer = kj::mv(other);
}

bool LegacyWebSocketAdapter::isPeerOf(jsg::Lock& js, const WebSocket& candidate) {
  KJ_IF_SOME(ref, peer) {
    KJ_IF_SOME(strong, ref.tryAddRef(js)) {
      return strong.get() == &candidate;
    }
  }
  return false;
}

kj::Maybe<kj::ArrayPtr<const byte>> LegacyWebSocketAdapter::getSerializedAttachment() const {
  return serializedAttachment.map([](const auto& bytes) -> kj::ArrayPtr<const byte> {
    return bytes.asPtr();
  });
}

bool LegacyWebSocketAdapter::isOutputClosed() const {
  return closedOutgoingForHib;
}

kj::Rc<kj::WebSocket> LegacyWebSocketAdapter::acceptAsHibernatable(kj::Array<kj::String> tags) {
  return acceptWithTransport(kj::mv(tags), kj::none);
}

kj::Rc<kj::WebSocket> LegacyWebSocketAdapter::acceptWithTransport(
    kj::Array<kj::String> tags, kj::Maybe<WebSocket::WrapTransport> wrapTransport) {
  KJ_IF_SOME(hibernatable, farNative->state.tryGet<AwaitingAcceptanceOrCoupling>()) {
    // We can only request hibernation if we have not called accept.
    KJ_REQUIRE(hibernatable.ws.get() != nullptr, "Hibernation requires a Durable Object");
    farNative->autoResponse = kj::heap<AutoResponse>();
    auto transport = kj::mv(hibernatable.ws);
    KJ_IF_SOME(wrap, wrapTransport) {
      transport = wrap(kj::mv(transport));
    }
    auto ws = kj::Rc<kj::WebSocket>(kj::mv(transport));
    farNative->state.init<Accepted>(Accepted::Hibernatable{.ws = ws.addRef(), .tags = kj::mv(tags)},
        *farNative, IoContext::current());
    return ws;
  }
  JSG_FAIL_REQUIRE(TypeError,
      "Tried to make an api::WebSocket hibernatable when it was in an incompatible state.");
}

// TODO(EW-10817): Re-enable when WebSocket::acceptAsHibernatable's autogate consultation
// above is uncommented. This helper yields the kj::WebSocket out of
// `AwaitingAcceptanceOrCoupling` without transitioning state, so the shell can hand it to
// the HibernationManager and replace this adapter with a `HibernatableWebSocketAdapter`
// atomically.
//
// kj::Own<kj::WebSocket> LegacyWebSocketAdapter::extractForHibernatableTransition() {
//   KJ_IF_SOME(hibernatable, farNative->state.tryGet<AwaitingAcceptanceOrCoupling>()) {
//     return kj::mv(hibernatable.ws);
//   }
//   JSG_FAIL_REQUIRE(TypeError,
//       "Tried to make an api::WebSocket hibernatable when it was in an incompatible state.");
// }

void LegacyWebSocketAdapter::initiateHibernatableRelease(
    jsg::Lock& js, kj::Array<kj::String> tags, WebSocket::HibernatableReleaseState releaseState) {
  // TODO(soon): We probably want this to be an assert, since this is meant to be called once
  // at the end of a websocket connection>
  KJ_IF_SOME(state, farNative->state.tryGet<Accepted>()) {
    KJ_REQUIRE(state.isHibernatable(),
        "tried to initiate hibernatable release but websocket wasn't hibernatable");
    state.ws.initiateHibernatableRelease(js, kj::mv(tags), releaseState);
    farNative->closedIncoming = true;
  } else {
    KJ_LOG(WARNING, "Unexpected Hibernatable WebSocket state on release", farNative->state);
  }
}

bool LegacyWebSocketAdapter::awaitingHibernatableError() {
  KJ_IF_SOME(accepted, farNative->state.tryGet<Accepted>()) {
    return (accepted.ws.isAwaitingError());
  }
  return false;
}

bool LegacyWebSocketAdapter::awaitingHibernatableRelease() {
  KJ_IF_SOME(accepted, farNative->state.tryGet<Accepted>()) {
    return (accepted.ws.isAwaitingRelease());
  }
  return false;
}

bool LegacyWebSocketAdapter::peerIsAwaitingCoupling(jsg::Lock& js) {
  KJ_IF_SOME(p, peer) {
    KJ_IF_SOME(ref, p.tryAddRef(js)) {
      return ref->isAwaitingCoupling();
    }
  }
  return false;
}

WebSocket::HibernationPackage LegacyWebSocketAdapter::buildPackageForHibernation() {
  // TODO(cleanup): It would be great if we could limit this so only the HibernationManager
  // (or a derived class) could call it.
  // Called without a current IoContext. If the one that owned the auto-response state is gone,
  // its pump went with it, so there is nothing to wait for.
  kj::Maybe<kj::ForkedPromise<void>> maybePumpCompletion;
  KJ_IF_SOME(native, farNative.tryGetWithoutCurrentContext()) {
    if (native.autoResponse.get() != nullptr) {
      maybePumpCompletion = kj::mv(native.autoResponse->maybePumpCompletion);
    }
  }
  return WebSocket::HibernationPackage{
    .url = kj::mv(url),
    .protocol = kj::mv(protocol),
    .extensions = kj::mv(extensions),
    .serializedAttachment = kj::mv(serializedAttachment),
    .maybeTags = kj::none,
    .closedOutgoingConnection = closedOutgoingForHib,
    .allowHalfOpen = allowHalfOpen,
    .maybePumpCompletion = kj::mv(maybePumpCompletion),
  };
}

LegacyWebSocketAdapter::Accepted::WrappedWebSocket::WrappedWebSocket(Hibernatable ws) {
  inner.init<Hibernatable>(kj::mv(ws));
}

LegacyWebSocketAdapter::Accepted::WrappedWebSocket::WrappedWebSocket(kj::Own<kj::WebSocket> ws) {
  if (ws.get() != nullptr) bind(kj::mv(ws));
}

void LegacyWebSocketAdapter::Accepted::WrappedWebSocket::deferPump(jsg::Lock& js) {
  KJ_ASSERT(pending());
  if (!inner.is<PendingPump>()) {
    inner.init<PendingPump>(PendingPump{jsg::AsyncContextFrame::currentRef(js)});
  }
}

kj::Maybe<LegacyWebSocketAdapter::Accepted::PendingPump> LegacyWebSocketAdapter::Accepted::
    WrappedWebSocket::bind(kj::Own<kj::WebSocket> socket) {
  KJ_ASSERT(pending() && socket.get() != nullptr);
  kj::Maybe<PendingPump> deferred;
  KJ_IF_SOME(pump, inner.tryGet<PendingPump>()) {
    deferred = kj::mv(pump);
  }
  inner.init<kj::Rc<kj::WebSocket>>(kj::mv(socket));
  return deferred;
}

void LegacyWebSocketAdapter::Accepted::PendingPump::resume(
    jsg::Lock& js, LegacyWebSocketAdapter& endpoint) {
  jsg::AsyncContextFrame::Scope scope(js, frame);
  auto first = endpoint.farNative->takeNext();
  endpoint.startPump(js, kj::mv(KJ_ASSERT_NONNULL(first)));
}

kj::WebSocket* LegacyWebSocketAdapter::Accepted::WrappedWebSocket::operator->() {
  KJ_SWITCH_ONEOF(inner) {
    KJ_CASE_ONEOF(owned, kj::Rc<kj::WebSocket>) {
      return owned.get();
    }
    KJ_CASE_ONEOF(hibernatable, Hibernatable) {
      return hibernatable.ws.get();
    }
    KJ_CASE_ONEOF(_, PendingPump) {
      KJ_UNREACHABLE;
    }
  }
  KJ_UNREACHABLE;
}

kj::Rc<kj::WebSocket> LegacyWebSocketAdapter::Accepted::WrappedWebSocket::addRef() {
  KJ_SWITCH_ONEOF(inner) {
    KJ_CASE_ONEOF(owned, kj::Rc<kj::WebSocket>) {
      return owned.addRef();
    }
    KJ_CASE_ONEOF(hibernatable, Hibernatable) {
      return hibernatable.ws.addRef();
    }
    KJ_CASE_ONEOF(_, PendingPump) {
      KJ_UNREACHABLE;
    }
  }
  KJ_UNREACHABLE;
}

kj::Maybe<LegacyWebSocketAdapter::Accepted::Hibernatable&> LegacyWebSocketAdapter::Accepted::
    WrappedWebSocket::getIfHibernatable() {
  return inner.tryGet<Hibernatable>();
}

kj::Array<kj::StringPtr> LegacyWebSocketAdapter::Accepted::WrappedWebSocket::getHibernatableTags() {
  auto& tags = KJ_REQUIRE_NONNULL(inner.tryGet<Hibernatable>()).tags;
  auto result = kj::heapArray<kj::StringPtr>(tags.size());
  for (auto i: kj::indices(tags)) {
    result[i] = tags[i];
  }
  return result;
}

void LegacyWebSocketAdapter::Accepted::WrappedWebSocket::initiateHibernatableRelease(
    jsg::Lock& js, kj::Array<kj::String> tags, WebSocket::HibernatableReleaseState state) {
  auto& hibernatable = KJ_REQUIRE_NONNULL(getIfHibernatable());
  hibernatable.releaseState = state;
  hibernatable.tags = kj::mv(tags);
}

bool LegacyWebSocketAdapter::Accepted::WrappedWebSocket::isAwaitingRelease() {
  KJ_IF_SOME(ws, getIfHibernatable()) {
    return (ws.releaseState != WebSocket::HibernatableReleaseState::NONE);
  }
  return false;
}

bool LegacyWebSocketAdapter::Accepted::WrappedWebSocket::isAwaitingError() {
  KJ_IF_SOME(ws, getIfHibernatable()) {
    return (ws.releaseState == WebSocket::HibernatableReleaseState::ERROR);
  }
  return false;
}

bool LegacyWebSocketAdapter::Accepted::isHibernatable() {
  return ws.getIfHibernatable() != kj::none;
}

kj::Promise<kj::WebSocket::Message> LegacyWebSocketAdapter::Accepted::receive(
    size_t maxMessageSize) {
  // Hibernatable websockets are read by the HibernationManager, not by us.
  KJ_REQUIRE(!isHibernatable());
  return wrapIo([maxMessageSize](kj::Rc<kj::WebSocket> socket) {
    auto promise = socket->receive(maxMessageSize);
    return promise.attach(kj::mv(socket));
  });
}

void WebSocketPair::visitForMemoryInfo(jsg::MemoryTracker& tracker) const {
  tracker.trackField(nullptr, sockets[0]);
  tracker.trackField(nullptr, sockets[1]);
}

kj::StringPtr LegacyWebSocketAdapter::getBinaryType() {
  return binaryType_ == BinaryType::BLOB ? "blob"_kj : "arraybuffer"_kj;
}

void LegacyWebSocketAdapter::setBinaryType(kj::String value) {
  if (value == "blob") {
    binaryType_ = BinaryType::BLOB;
  } else if (value == "arraybuffer") {
    binaryType_ = BinaryType::ARRAYBUFFER;
  }
  // Per the spec, invalid values are silently ignored — the existing binaryType is retained.
}

void LegacyWebSocketAdapter::visitForGc(jsg::GcVisitor& visitor) {
  visitor.visit(error);
}

void LegacyWebSocketAdapter::visitForMemoryInfo(jsg::MemoryTracker& tracker) const {
  tracker.trackField("url", url);
  tracker.trackField("protocol", protocol);
  tracker.trackField("extensions", extensions);
  KJ_IF_SOME(attachment, serializedAttachment) {
    tracker.trackFieldWithSize("attachment", attachment.size());
  }
  tracker.trackFieldWithSize("IoOwn<Native>", sizeof(IoOwn<Native>));
  tracker.trackField("error", error);
}

}  // namespace workerd::api
