#pragma once

#include "native-wire-trace.h"

#include <workerd/io/web-socket-events.h>
#include <workerd/threaded/protocol.capnp.h>

#include <capnp/compat/byte-stream.h>
#include <capnp/compat/http-over-capnp.h>
#include <kj/debug.h>

#include <array>
#include <cstring>
#include <memory>
#include <utility>
#include <kj/compat/http.h>
#include <sys/socket.h>

namespace coworkerd::native {

using WireSocket = workerd::threaded::rpc::NativeWebSocket;
using MessageReceipt = workerd::threaded::rpc::NativeMessageReceipt;
using WireBodyStream = workerd::threaded::rpc::NativeBodyStream;
using WireReply = workerd::threaded::rpc::NativeHttpReply;

// Only the native hop uses this bridge. The ordinary HTTP and peer WebSocket
// adapters still exchange complete logical messages with each other locally.
class BulkTransport final: private kj::TaskSet::ErrorHandler {
public:
  static constexpr size_t FRAGMENT_BYTES = 8 << 10;
  static constexpr size_t BODY_WRITE_BYTES = 64 << 10;
  static constexpr size_t MESSAGE_BYTES = 32 << 20;
  static constexpr size_t PACKED_BYTES = 64 << 20;
  using Reserve = kj::Function<kj::Own<void>(size_t bytes, bool outgoing)>;

  BulkTransport(kj::Maybe<int> fd, Reserve reserve)
      : sendWindow(socketWindow(fd)), reserve(kj::mv(reserve)), draining(*this) {}

  // One borrow per registered session. The session clears it before tearing down the
  // network, even when a canceled delivery keeps this transport alive.
  kj::Maybe<kj::Function<void()>> flushIfIdle;

  // An immediately writable message has one lifetime for its source and
  // wire bytes. Reserve the same total once, including through cancellation.
  kj::Maybe<kj::Own<void>> tryReserveSmallMessage(size_t bytes) {
    KJ_REQUIRE(bytes <= FRAGMENT_BYTES);
    return tryReserveWrite(bytes, bytes + 4096, 2 * bytes + MESSAGE_OVERHEAD + 4096);
  }

  kj::Promise<kj::Own<void>> reserveOutgoingMessage(size_t bytes) {
    KJ_REQUIRE(bytes <= MESSAGE_BYTES, "native message is too large");
    // Keep the source charged if it waits for space to write.
    auto source = reserveDirection(bytes + MESSAGE_OVERHEAD, true);
    auto window = co_await reserveValueWindow(bytes);
    co_return kj::mv(source).attach(kj::mv(window));
  }

  kj::Own<void> reserveIncomingMessage(size_t bytes) {
    KJ_REQUIRE(bytes <= MESSAGE_BYTES, "native message is too large");
    // A receiving bridge can briefly own both its array and the local RPC body.
    return reserveDirection(2 * bytes + MESSAGE_OVERHEAD, false);
  }

  kj::Promise<kj::Own<void>> reserveBodyChunk(size_t bytes) {
    KJ_REQUIRE(bytes > 0 && bytes <= BODY_WRITE_BYTES, "invalid native body chunk size");
    return reserveWrite(bytes, bytes + 4096, 2 * bytes + 4096);
  }

  // A response that is already available can be sent in one call iff the
  // existing window is available right now. Never queue headers for credit.
  kj::Maybe<kj::Own<void>> tryReserveBodyChunk(size_t bytes) {
    KJ_REQUIRE(bytes > 0 && bytes <= BODY_WRITE_BYTES, "invalid native body chunk size");
    return tryReserveWrite(bytes, bytes + 4096, 2 * bytes + 4096);
  }

  kj::Promise<kj::Own<void>> reserveValueWindow(size_t bytes) {
    // The value pump writes at most one fragment for a small value. Larger
    // pumps can fill the RPC flow window with two extra calls.
    const auto window = bytes <= FRAGMENT_BYTES ? bytes + 4096
        : sendWindow + sendWindow / 128 + 2 * (FRAGMENT_BYTES + 512);
    return reserveWrite(bytes, window, window);
  }
  WriteCredits writeCredits() const { return {sendWindow, wireReserved->bytes, wireReserved->senders}; }
  kj::Own<void> reservePacked(size_t bytes, size_t caps, bool outgoing) {
    KJ_REQUIRE(bytes <= PACKED_BYTES && caps <= PACKED_BYTES / sizeof(capnp::word),
        "native JS RPC value exceeds the transport limit");
    const auto charge = 2 * bytes + 128 * caps + (16 << 10);
    return reserveDirection(charge, outgoing);
  }
  kj::Own<void> reserveBodyWrite(size_t bytes) {
    KJ_REQUIRE(bytes > 0 && bytes <= BODY_WRITE_BYTES, "native body write is too large");
    return reserveDirection(2 * bytes + 4096, false);
  }

  void holdCanceledSend(kj::Promise<void> settled, kj::Own<void> credit = {}) {
    draining.add(kj::mv(settled).attach(kj::mv(credit)));
  }

  capnp::ByteStreamFactory bytes;

private:
  static constexpr size_t MESSAGE_OVERHEAD = 16 << 10;
  static constexpr size_t WIRE_LIMIT = 8 << 20;
  static constexpr size_t BULK_WIRE_LIMIT = WIRE_LIMIT - (256 << 10);

  struct SendWindow {
    struct Availability {
      kj::PromiseFulfillerPair<void> signal = kj::newPromiseAndFulfiller<void>();
      kj::ForkedPromise<void> ready = kj::mv(signal.promise).fork();
    };
    size_t bytes = 0;
    size_t senders = 0;
    kj::Maybe<Availability> available;

    void release(size_t window) {
      bytes -= window;
      --senders;
      KJ_IF_SOME(wait, available) {
        wait.signal.fulfiller->fulfill();
        available = kj::none;
      }
    }
  };

  kj::Promise<kj::Own<void>> reserveWrite(size_t bytes, size_t window, size_t charge) {
    for (;;) {
      KJ_IF_SOME(credit, tryReserveWrite(bytes, window, charge)) { co_return kj::mv(credit); }
      if (wireReserved->available == kj::none) wireReserved->available.emplace();
      co_await KJ_ASSERT_NONNULL(wireReserved->available).ready.addBranch();
    }
  }

  kj::Maybe<kj::Own<void>> tryReserveWrite(size_t bytes, size_t window, size_t charge) {
    const auto limit = bytes <= FRAGMENT_BYTES ? WIRE_LIMIT : BULK_WIRE_LIMIT;
    if (window > limit)
      kj::throwRecoverableException(KJ_EXCEPTION(OVERLOADED, "native session streaming window"));
    if (wireReserved->bytes > limit - window) return kj::none;
    auto credit = reserveDirection(charge, true);
    wireReserved->bytes += window;
    ++wireReserved->senders;
    return kj::mv(credit).attach(kj::defer([reserved = wireReserved, window] {
      reserved->release(window);
    }));
  }

  kj::Own<void> reserveDirection(size_t charge, bool outgoing) {
    constexpr auto limit = 160u << 20;
    auto& used = (*reserved)[outgoing];
    if (charge > limit - used) kj::throwRecoverableException(KJ_EXCEPTION(OVERLOADED, "native message budget"));
    auto processCredit = reserve(charge, outgoing);
    used += charge;
    return kj::mv(processCredit).attach(kj::defer([total = reserved, outgoing, charge] {
      (*total)[outgoing] -= charge;
    }));
  }

  static size_t socketWindow(kj::Maybe<int> fd) {
    constexpr size_t fallback = 65536;
    KJ_IF_SOME(socket, fd) {
      int size = 0;
      socklen_t length = sizeof(size);
      if (getsockopt(socket, SOL_SOCKET, SO_SNDBUF, &size, &length) == 0 &&
          length == sizeof(size) && size > 0) return kj::max(fallback, size_t(size));
    }
    return fallback;
  }

  void taskFailed(kj::Exception&&) override {}
  const size_t sendWindow;
  Reserve reserve;
  std::shared_ptr<std::array<size_t, 2>> reserved = std::make_shared<std::array<size_t, 2>>();
  std::shared_ptr<SendWindow> wireReserved = std::make_shared<SendWindow>();
  kj::TaskSet draining;
};

class PayloadInput final: public kj::AsyncInputStream {
public:
  explicit PayloadInput(kj::ArrayPtr<const kj::byte> remaining): remaining(remaining) {}

  kj::Promise<size_t> tryRead(void* buffer, size_t, size_t maxBytes) override {
    const auto length = kj::min(remaining.size(), maxBytes);
    if (length != 0) std::memcpy(buffer, remaining.begin(), length);
    remaining = remaining.slice(length);
    return length;
  }

private:
  kj::ArrayPtr<const kj::byte> remaining;
};

struct MessageAssembly;

// The wire already serializes complete messages. Pair one delivery with
// one read, applying backpressure until the Worker consumes that message.
// The adapter destructors unlink canceled calls before their storage goes away.
class SocketInbox {
  using Message = kj::WebSocket::Message;
  struct Read {
    kj::PromiseFulfiller<Message>& done;
    SocketInbox& inbox;
    size_t limit;
    Read(kj::PromiseFulfiller<Message>& done, SocketInbox& inbox, size_t limit)
        : done(done), inbox(inbox), limit(limit) { inbox.reader = this; }
    ~Read() { if (inbox.reader == this) inbox.reader = nullptr; }
  };
  struct Write {
    kj::PromiseFulfiller<void>& done;
    SocketInbox& inbox;
    Message value;
    kj::Own<void> credit;
    Write(kj::PromiseFulfiller<void>& done, SocketInbox& inbox, Message value, kj::Own<void> credit)
        : done(done), inbox(inbox), value(kj::mv(value)), credit(kj::mv(credit)) {
      inbox.writer = this;
    }
    ~Write() { if (inbox.writer == this) inbox.writer = nullptr; }
  };
  using Listener = workerd::WebSocketEvents::Listener;
  using Abort = workerd::WebSocketEvents::Abort;

  // No pending receive on a subscribed socket. Only actual deliveries create
  // tasks. Cancellation unregisters the listener and cancels any active turn.
  struct Subscription: kj::TaskSet::ErrorHandler {
    kj::PromiseFulfiller<void>& done;
    SocketInbox& inbox;
    const size_t limit;
    Listener listener;
    bool busy = false;
    kj::TaskSet tasks{*this};
    Abort::Registration registration;

    Subscription(kj::PromiseFulfiller<void>& done, SocketInbox& inbox, size_t limit,
        Listener listener, kj::Maybe<Abort&> abort)
        : done(done), inbox(inbox), limit(limit), listener(kj::mv(listener)),
          registration(abort, done) {
      inbox.subscription = this;
      KJ_ON_SCOPE_FAILURE(inbox.subscription = nullptr);
      resume();
    }
    ~Subscription() noexcept(false) {
      inbox.subscription = nullptr;
      inbox.end();
    }
    void taskFailed(kj::Exception&& error) override {
      if (done.isWaiting()) done.reject(kj::mv(error));
      inbox.end();
    }
    void resume() {
      busy = false;
      if (inbox.ended) {
        if (done.isWaiting()) done.reject(KJ_EXCEPTION(DISCONNECTED, "WebSocket disconnected"));
      } else if (auto* next = std::exchange(inbox.writer, nullptr)) {
        if (accept(kj::mv(next->value), kj::mv(next->credit))) {
          next->done.fulfill();
        } else {
          next->done.reject(KJ_EXCEPTION(FAILED, "WebSocket message too large"));
        }
      }
    }
    bool accept(Message message, kj::Own<void> credit) {
      const auto bytes = size(message);
      if (bytes > limit) {
        taskFailed(KJ_EXCEPTION(FAILED, "WebSocket message too large"));
        return false;
      }
      busy = true;
      inbox.received += bytes;
      // Never enter the isolate from the RPC handler. Acknowledge this
      // delivery now. At most one subsequent writer can wait for a turn.
      // The acknowledgement releases the sender. Keep the receiver's
      // charge with the queued frame until dispatch or cancellation.
      tasks.add(kj::evalLater([this, message = kj::mv(message), credit = kj::mv(credit)]() mutable {
        credit = nullptr;
        return listener(kj::mv(message));
      }).then([this](bool more) {
        if (more) {
          resume();
        } else {
          if (done.isWaiting()) done.fulfill();
          inbox.end();
        }
      }));
      return true;
    }
  };
  Subscription* subscription = nullptr;
  Read* reader = nullptr;
  Write* writer = nullptr;
  bool ended = false;
  static size_t size(const Message& value) {
    KJ_IF_SOME(data, value.tryGet<kj::Array<kj::byte>>()) { return data.size(); }
    KJ_IF_SOME(text, value.tryGet<kj::String>()) { return text.size(); }
    return 0;
  }

public:
  uint64_t received = 0;
  kj::Promise<void> subscribe(size_t limit, Listener listener, kj::Maybe<Abort&> abort = kj::none) {
    KJ_REQUIRE(!subscription && !reader, "overlapping WebSocket consumers");
    if (ended) return KJ_EXCEPTION(DISCONNECTED, "WebSocket disconnected");
    return kj::newAdaptedPromise<void, Subscription>(*this, limit, kj::mv(listener), abort);
  }
  kj::Promise<Message> read(size_t limit) {
    KJ_REQUIRE(!subscription && !reader, "overlapping WebSocket reads");
    if (ended) return KJ_EXCEPTION(DISCONNECTED, "WebSocket disconnected");
    if (auto* ready = std::exchange(writer, nullptr)) {
      auto value = kj::mv(ready->value);
      if (size(value) > limit) {
        ready->done.reject(KJ_EXCEPTION(FAILED, "WebSocket message too large"));
        return KJ_EXCEPTION(FAILED, "WebSocket message too large");
      }
      received += size(value);
      ready->done.fulfill();
      return kj::mv(value);
    }
    return kj::newAdaptedPromise<Message, Read>(*this, limit);
  }
  kj::Promise<void> deliver(Message value, kj::Own<void> credit = {}) {
    KJ_REQUIRE(writer == nullptr, "overlapping WebSocket deliveries");
    if (ended) return KJ_EXCEPTION(DISCONNECTED, "WebSocket disconnected");
    if (subscription && !subscription->busy) {
      if (!subscription->accept(kj::mv(value), kj::mv(credit))) {
        return KJ_EXCEPTION(FAILED, "WebSocket message too large");
      }
      return kj::READY_NOW;
    }
    if (auto* ready = std::exchange(reader, nullptr)) {
      if (size(value) > ready->limit) {
        ready->done.reject(KJ_EXCEPTION(FAILED, "WebSocket message too large"));
        return KJ_EXCEPTION(FAILED, "WebSocket message too large");
      }
      received += size(value);
      ready->done.fulfill(kj::mv(value));
      return kj::READY_NOW;
    }
    return kj::newAdaptedPromise<void, Write>(*this, kj::mv(value), kj::mv(credit));
  }
  void end();

private:
  friend class SocketReceiver;
  friend struct MessageAssembly;
  std::weak_ptr<MessageAssembly> assembling;
};

struct MessageAssembly {
  enum class State { READING, DELIVERING, DELIVERED, ABORTED };

  MessageAssembly(kj::Maybe<capnp::WebSocket::Client> target, bool text, size_t size, kj::Own<void> credit,
      std::shared_ptr<SocketInbox> inbox = {})
      : target(kj::mv(target)), inbox(std::move(inbox)), text(text), memory(kj::mv(credit)),
        bytes(kj::heapArray<kj::byte>(size)) {}

  // Only a live receiver can have an in-flight message. Its destructor
  // detaches this link before canceling a delivery. Old RPC receipts may
  // outlive either party, but cannot affect the next message.
  std::shared_ptr<MessageAssembly>* pending = nullptr;

  void delivered() {
    KJ_REQUIRE(state == State::DELIVERING && pending && pending->get() == this,
        "native message canceled during delivery");
    state = State::DELIVERED;
    if (inbox) inbox->assembling.reset();
    std::exchange(pending, nullptr)->reset();
  }

  void abort() {
    if (state == State::ABORTED || state == State::DELIVERED) return;
    pending = nullptr;
    state = State::ABORTED;
    delivery.cancel("native message canceled");
    bytes = nullptr;
    memory = nullptr;
  }

  kj::Maybe<capnp::WebSocket::Client> target;
  std::shared_ptr<SocketInbox> inbox;
  const bool text;
  kj::Own<void> memory;
  kj::Array<kj::byte> bytes;
  size_t received = 0;
  State state = State::READING;
  kj::Canceler delivery;
};

inline void SocketInbox::end() {
  if (ended) return;
  ended = true;
  // Revoke undelivered fragments even if the sender retains its RPC
  // handles. A delivery already in progress is settled by the writer below.
  if (auto frame = assembling.lock(); frame && frame->state == MessageAssembly::State::READING) {
    frame->abort();
  }
  assembling.reset();
  // Once accepted, a Close gets its JS turn even if the sender has
  // already released the last capability.
  if (subscription && !subscription->busy) subscription->resume();
  if (auto* waiting = std::exchange(reader, nullptr)) {
    waiting->done.reject(KJ_EXCEPTION(DISCONNECTED, "WebSocket disconnected"));
  }
  if (auto* waiting = std::exchange(writer, nullptr)) {
    waiting->done.reject(KJ_EXCEPTION(DISCONNECTED, "WebSocket disconnected"));
  }
}

class MessageBody final: public capnp::ByteStream::Server {
public:
  explicit MessageBody(std::shared_ptr<MessageAssembly> assembly): assembly(std::move(assembly)) {}
  ~MessageBody() noexcept(false) { assembly->abort(); }

  kj::Promise<void> write(WriteContext context) override {
    const auto fragment = context.getParams().getBytes();
    auto& frame = *assembly;
    if (frame.state != MessageAssembly::State::READING ||
        fragment.size() == 0 || fragment.size() > BulkTransport::FRAGMENT_BYTES ||
        fragment.size() > frame.bytes.size() - frame.received) {
      frame.abort();
      return KJ_EXCEPTION(FAILED, "invalid native message fragment");
    }
    frame.bytes.slice(frame.received, frame.received + fragment.size()).copyFrom(fragment);
    frame.received += fragment.size();
    return kj::READY_NOW;
  }

  kj::Promise<void> end(EndContext) override {
    return deliver(assembly);
  }

  static kj::Promise<void> deliver(std::shared_ptr<MessageAssembly> held) {
    auto& frame = *held;
    if (frame.state != MessageAssembly::State::READING || frame.received != frame.bytes.size()) {
      frame.abort();
      kj::throwRecoverableException(KJ_EXCEPTION(FAILED, "incomplete native message"));
    }
    frame.state = MessageAssembly::State::DELIVERING;
    auto memory = kj::mv(frame.memory);
    kj::Promise<void> sent = nullptr;
    if (frame.inbox) {
      if (frame.text) {
        sent = frame.inbox->deliver(kj::heapString(frame.bytes.asChars()));
      } else {
        sent = frame.inbox->deliver(kj::mv(frame.bytes));
      }
    } else if (frame.text) {
      auto request = KJ_ASSERT_NONNULL(frame.target).sendTextRequest();
      request.initText(frame.bytes.size()).asArray().asBytes().copyFrom(frame.bytes);
      sent = request.send();
    } else {
      auto request = KJ_ASSERT_NONNULL(frame.target).sendDataRequest();
      request.setData(frame.bytes);
      sent = request.send();
    }
    frame.bytes = nullptr;
    KJ_DEFER(if (frame.state == MessageAssembly::State::DELIVERING) frame.abort());
    co_await frame.delivery.wrap(kj::mv(sent));
    frame.delivered();
  }

private:
  std::shared_ptr<MessageAssembly> assembly;
};

class MessageAbort final: public MessageReceipt::Server {
public:
  explicit MessageAbort(std::shared_ptr<MessageAssembly> assembly): assembly(std::move(assembly)) {}
  kj::Promise<void> abort(AbortContext) override {
    assembly->abort();
    return kj::READY_NOW;
  }

private:
  std::shared_ptr<MessageAssembly> assembly;
};

class SocketReceiver final: public WireSocket::Server {
public:
  SocketReceiver(capnp::WebSocket::Client target, std::shared_ptr<BulkTransport> transport)
      : target(kj::mv(target)), transport(std::move(transport)) {}
  SocketReceiver(std::shared_ptr<SocketInbox> inbox, std::shared_ptr<BulkTransport> transport)
      : transport(std::move(transport)), inbox(std::move(inbox)) {}
  ~SocketReceiver() noexcept(false) {
    if (last) last->abort();
    if (inbox) inbox->end();
  }

  kj::Promise<void> deliver(DeliverContext context) override {
    KJ_REQUIRE(!inbox || !inbox->ended, "native WebSocket disconnected");
    auto params = context.getParams();
    auto data = params.getData();
    KJ_REQUIRE(!closed && sequence != kj::maxValue && params.getSequence() == sequence + 1,
        "unexpected native WebSocket message sequence");
    KJ_REQUIRE(!last && !delivering, "previous native WebSocket message did not finish");
    KJ_REQUIRE(data.size() <= BulkTransport::FRAGMENT_BYTES, "oversized direct WebSocket message");
    auto credit = transport->reserveIncomingMessage(data.size());
    ++sequence;
    kj::Promise<void> sent = nullptr;
    if (inbox) {
      if (params.getText()) {
        sent = inbox->deliver(kj::heapString(data.asChars()), kj::mv(credit));
      } else {
        sent = inbox->deliver(kj::heapArray(data.asBytes()), kj::mv(credit));
      }
      // The inbox either handed off the owned bytes (or rejected them)
      // synchronously, or installed exactly one pending writer. Only the
      // latter can still be canceled. JS is dispatched outside this call.
      if (!inbox->writer) return sent;
    } else if (params.getText()) {
      auto request = KJ_ASSERT_NONNULL(target).sendTextRequest();
      request.initText(data.size()).asArray().asBytes().copyFrom(data);
      sent = request.send();
    } else {
      auto request = KJ_ASSERT_NONNULL(target).sendDataRequest();
      request.setData(data);
      sent = request.send();
    }
    return waitForDelivery(kj::mv(sent), kj::mv(credit));
  }

  kj::Promise<void> cancelDelivery(CancelDeliveryContext context) override {
    auto number = context.getParams().getSequence();
    KJ_REQUIRE(number != 0 && number <= sequence, "invalid native cancellation sequence");
    if (number == sequence && delivering) delivering->cancel("native message canceled");
    return kj::READY_NOW;
  }

  kj::Promise<void> startMessage(StartMessageContext context) override {
    KJ_REQUIRE(!inbox || !inbox->ended, "native WebSocket disconnected");
    const auto params = context.getParams();
    KJ_REQUIRE(!closed && sequence != kj::maxValue && params.getSequence() == sequence + 1,
        "unexpected native WebSocket message sequence");
    KJ_REQUIRE(!last && !delivering, "previous native WebSocket message did not finish");
    const auto size = params.getBytes();
    KJ_REQUIRE(!params.hasComplete() ||
        (size <= BulkTransport::FRAGMENT_BYTES && size == params.getComplete().size()),
        "invalid complete native WebSocket message");
    auto credit = transport->reserveIncomingMessage(size);
    kj::Maybe<capnp::WebSocket::Client> destination;
    KJ_IF_SOME(t, target) { destination = capnp::WebSocket::Client(t); }
    last = std::make_shared<MessageAssembly>(kj::mv(destination),
        params.getText(), size, kj::mv(credit), inbox);
    if (inbox) inbox->assembling = last;
    last->pending = &last;
    ++sequence;
    auto results = context.getResults();
    MessageReceipt::Client receipt = kj::heap<MessageAbort>(last);
    results.setReceipt(kj::cp(receipt));
    if (params.hasComplete()) {
      last->bytes.asPtr().copyFrom(params.getComplete());
      last->received = size;
      context.releaseParams();
      // A stalled local consumer must still be interruptible. Resolve the
      // very same abort handle early, while withholding the delivery reply.
      capnp::PipelineBuilder<WireSocket::StartMessageResults> pipeline;
      pipeline.setReceipt(kj::mv(receipt));
      context.setPipeline(pipeline.build());
      results.setDelivered(true);
      return MessageBody::deliver(last);
    }
    results.setBody(kj::heap<MessageBody>(last));
    return kj::READY_NOW;
  }

  kj::Promise<void> close(CloseContext context) override {
    KJ_REQUIRE(!closed && !delivering && (!last || last->state == MessageAssembly::State::ABORTED),
        "native WebSocket close overtook a message");
    closed = true;
    auto params = context.getParams();
    if (inbox) {
      return inbox->deliver(kj::WebSocket::Close{params.getCode(), kj::str(params.getReason())})
          .attach(std::shared_ptr<SocketInbox>(inbox));
    }
    auto req = KJ_ASSERT_NONNULL(target).closeRequest();
    req.setCode(params.getCode());
    req.setReason(params.getReason());
    return context.tailCall(kj::mv(req));
  }

private:
  kj::Promise<void> waitForDelivery(kj::Promise<void> sent, kj::Own<void> credit) {
    kj::Canceler stop;
    delivering = &stop;
    KJ_DEFER(delivering = nullptr);
    co_await stop.wrap(kj::mv(sent));
  }

  kj::Maybe<capnp::WebSocket::Client> target;
  std::shared_ptr<BulkTransport> transport;
  std::shared_ptr<SocketInbox> inbox;
  std::shared_ptr<MessageAssembly> last;
  kj::Canceler* delivering = nullptr;  // borrowed only during an active direct write
  uint64_t sequence = 0;
  bool closed = false;
};

class SocketSender final: public capnp::WebSocket::Server {
  friend class OrdinarySocket;
public:
  SocketSender(WireSocket::Client target, std::shared_ptr<BulkTransport> transport, bool directMessages = false)
      : target(kj::mv(target)), transport(std::move(transport)), directMessages(directMessages) {}

  kj::Promise<void> sendText(SendTextContext context) override {
    auto bytes = context.getParams().getText().asBytes();
    return send(bytes, true).attach(kj::mv(context));
  }

  kj::Promise<void> sendData(SendDataContext context) override {
    auto bytes = context.getParams().getData();
    return send(bytes, false).attach(kj::mv(context));
  }

  kj::Promise<void> close(CloseContext context) override {
    KJ_REQUIRE(!closed && !sending, "native WebSocket close overtook a message");
    closed = true;
    auto params = context.getParams();
    auto req = target.closeRequest();
    req.setCode(params.getCode());
    req.setReason(params.getReason());
    return context.tailCall(kj::mv(req));
  }

private:
  kj::Promise<void> send(kj::ArrayPtr<const kj::byte> value, bool text) {
    KJ_REQUIRE(!closed && !sending && sequence != kj::maxValue, "invalid native WebSocket send");
    sending = true;
    KJ_DEFER(sending = false);
    const bool direct = directMessages && value.size() <= BulkTransport::FRAGMENT_BYTES;
    auto ready = direct ? transport->tryReserveSmallMessage(value.size()) : kj::none;
    auto credit = ready == kj::none ? co_await transport->reserveOutgoingMessage(value.size())
                                    : kj::mv(KJ_ASSERT_NONNULL(ready));
    if (direct) {
      // Upgrade resolution and disconnect can replace target during the write.
      // Cancellation belongs to the same ordered capability as delivery.
      auto endpoint = kj::cp(target);
      // RPC adds the envelope. The parameters contain one byte list and no capabilities.
      const size_t words = (value.size() + sizeof(capnp::word) - 1) / sizeof(capnp::word);
      auto request = endpoint.deliverRequest(
          capnp::MessageSize{capnp::sizeInWords<WireSocket::DeliverParams>() + words, 0});
      request.setSequence(++sequence);
      request.setText(text);
      request.setData(value);
      auto sent = request.sendIgnoringResult();
      bool delivered = false;
      KJ_DEFER(if (!delivered) {
        // Never retry a lost result. Cancel by sequence on the already-owned
        // endpoint, retaining sender credit until cancellation is observed.
        closed = true;
        auto stop = endpoint.cancelDeliveryRequest();
        stop.setSequence(sequence);
        transport->holdCanceledSend(stop.send().ignoreResult(), kj::mv(credit));
      });
      KJ_IF_SOME(flush, transport->flushIfIdle) { flush(); }
      co_await sent;
      delivered = true;
      co_return;
    }
    auto request = target.startMessageRequest();
    request.setSequence(++sequence);
    request.setText(text);
    request.setBytes(value.size());
    const bool complete = value.size() <= BulkTransport::FRAGMENT_BYTES;
    if (complete) request.setComplete(value);
    auto started = request.send();
    auto receipt = started.getReceipt();
    bool delivered = false;
    KJ_DEFER(if (!delivered) {
      closed = true;
      transport->holdCanceledSend(receipt.abortRequest().send().ignoreResult(), kj::mv(credit));
    });
    capnp::ByteStream::Client body = nullptr;
    if (complete) {
      auto reply = co_await started;
      KJ_REQUIRE(reply.hasReceipt() && (reply.getDelivered() != reply.hasBody()),
          "invalid native WebSocket delivery receipt");
      if (reply.getDelivered()) {
        delivered = true;
        co_return;
      }
      // Legacy receiver. It has reserved this sequence and is awaiting data.
      body = reply.getBody();
    } else {
      body = started.getBody();
    }
    auto output = transport->bytes.capnpToKjExplicitEnd(kj::mv(body));
    PayloadInput input(value);
    const auto copied = co_await input.pumpTo(*output, value.size());
    KJ_REQUIRE(copied == value.size(), "native message pump truncated the payload");
    co_await output->end();
    delivered = true;
  }

  WireSocket::Client target;
  std::shared_ptr<BulkTransport> transport;
  uint64_t sequence = 0;
  bool sending = false;
  bool closed = false;
  const bool directMessages;
};

// The HTTP callback is only borrowed during dispatch. The adopted socket
// owns the wire sender, its bounded inbox and no request/dispatcher.
struct UpgradeWindow {
  bool directResponse = false;
  kj::Maybe<WireReply::Client> reply;
  bool directMessages = false;
  bool fixedResponse = false;
  kj::Maybe<capnp::HttpService::ClientRequestContext::Client> client;
  kj::Maybe<kj::Promise<void>> accepted;
};

class OrdinarySocket final: public workerd::WebSocketEvents {
public:
  static kj::Own<kj::WebSocket> open(UpgradeWindow& window,
      const kj::HttpHeaders& headers, std::shared_ptr<BulkTransport> transport) {
    auto request = KJ_REQUIRE_NONNULL(window.client).startWebSocketRequest();
    window.client = kj::none;
    auto fields = request.initHeaders(headers.size());
    kj::uint index = 0;
    headers.forEach([&](kj::StringPtr name, kj::StringPtr value) {
      auto field = fields[index++].initUncommon();
      field.setName(name);
      field.setValue(value);
    });
    auto input = std::make_shared<SocketInbox>();
    request.setUpSocket(kj::heap<SocketReceiver>(input, transport));
    auto upgrade = request.send();
    auto output = std::make_shared<SocketSender>(
        upgrade.getDownSocket().castAs<WireSocket>(), std::move(transport), window.directMessages);
    // Early sends may use the pipeline. Once acknowledged, keep the actual
    // destination. We never have more than one send in flight.
    window.accepted = upgrade.then([output](auto response) {
      if (!output->closed) output->target = response.getDownSocket().template castAs<WireSocket>();
    }).eagerlyEvaluate(nullptr);
    return kj::heap<OrdinarySocket>(std::move(input), std::move(output));
  }

  OrdinarySocket(std::shared_ptr<SocketInbox> input, std::shared_ptr<SocketSender> output)
      : input(std::move(input)), output(std::move(output)) {}
  ~OrdinarySocket() noexcept(false) { input->end(); }
  kj::Promise<void> subscribe(size_t limit, Listener listener, Abort& abort) override {
    return input->subscribe(limit, kj::mv(listener), abort).attach(std::shared_ptr<SocketInbox>(input));
  }
  kj::Promise<Message> receive(size_t maxSize) override {
    return input->read(maxSize).attach(std::shared_ptr<SocketInbox>(input));
  }
  kj::Promise<void> send(kj::ArrayPtr<const kj::byte> data) override {
    sent += data.size();
    return output->send(data, false).attach(std::shared_ptr<SocketSender>(output));
  }
  kj::Promise<void> send(kj::ArrayPtr<const char> text) override {
    sent += text.size();
    return output->send(text.asBytes(), true).attach(std::shared_ptr<SocketSender>(output));
  }
  kj::Promise<void> close(uint16_t code, kj::StringPtr reason) override {
    KJ_REQUIRE(!output->closed && !output->sending, "native WebSocket close overtook a message");
    output->closed = true;
    auto request = output->target.closeRequest();
    request.setCode(code);
    request.setReason(reason);
    sent += reason.size() + 2;
    auto sent = request.send().ignoreResult();
    KJ_IF_SOME(flush, output->transport->flushIfIdle) { flush(); }
    return sent;
  }
  void disconnect() override { output->closed = true; output->target = nullptr; }
  void abort() override { input->end(); disconnect(); }
  // The native message sink has no path-shortening protocol. Owner loss
  // cancels the endpoint independently of any read or write.
  kj::Promise<void> whenAborted() override { return kj::NEVER_DONE; }
  uint64_t sentByteCount() override { return sent; }
  uint64_t receivedByteCount() override { return input->received; }
  kj::Maybe<kj::String> getPreferredExtensions(ExtensionsContext) override { return kj::none; }

private:
  uint64_t sent = 0;
  std::shared_ptr<SocketInbox> input;
  std::shared_ptr<SocketSender> output;
};

enum class HttpSide { DIALER, EXECUTOR };

struct BodyDestination {
  explicit BodyDestination(capnp::ByteStream::Client target): target(kj::mv(target)) {}

  void abort() {
    if (ended) return;
    ended = true;
    stopped.fulfiller->reject(KJ_EXCEPTION(DISCONNECTED, "native body closed"));
    writes.cancel("native body canceled");
    target = nullptr;
  }

  capnp::ByteStream::Client target;
  kj::PromiseFulfillerPair<void> stopped = kj::newPromiseAndFulfiller<void>();
  kj::ForkedPromise<void> onStop = stopped.promise.fork();
  kj::Canceler writes;
  bool ended = false;
};

class BodyAbort final: public MessageReceipt::Server {
public:
  explicit BodyAbort(std::shared_ptr<BodyDestination> body): body(std::move(body)) {}

  kj::Promise<void> abort(AbortContext) override {
    body->abort();
    return kj::READY_NOW;
  }

private:
  std::shared_ptr<BodyDestination> body;
};

class BodyReceiver final: public WireBodyStream::Server {
public:
  BodyReceiver(capnp::ByteStream::Client target, std::shared_ptr<BulkTransport> transport)
      : destination(std::make_shared<BodyDestination>(kj::mv(target))), transport(std::move(transport)) {}

  ~BodyReceiver() noexcept(false) { destination->abort(); }

  kj::Promise<void> getReceipt(GetReceiptContext context) override {
    context.getResults().setReceipt(kj::heap<BodyAbort>(destination));
    return kj::READY_NOW;
  }

  kj::Promise<void> writeChunk(WriteChunkContext context) override {
    auto& body = *destination;
    KJ_REQUIRE(!body.ended, "native body already closed");
    auto fragment = context.getParams().getBytes();
    auto credit = transport->reserveBodyWrite(fragment.size());
    auto send = body.target.writeRequest();
    send.setBytes(fragment);
    return body.writes.wrap(send.send()).attach(kj::mv(credit));
  }

  kj::Promise<void> end(EndContext) override {
    auto& body = *destination;
    KJ_REQUIRE(!body.ended, "native body already closed");
    co_await body.writes.wrap(body.target.endRequest().send().ignoreResult());
    body.ended = true;
    body.target = nullptr;
  }

  kj::Maybe<kj::Promise<capnp::Capability::Client>> shortenPath() override {
    // Keep the accounting on this hop while propagating a broken downstream.
    auto broken = destination->target.whenResolved().then([]() -> kj::Promise<capnp::Capability::Client> {
      return kj::NEVER_DONE;
    });
    return kj::mv(broken).exclusiveJoin(destination->onStop.addBranch().then([]() -> kj::Promise<capnp::Capability::Client> {
      return kj::NEVER_DONE;
    }));
  }

private:
  std::shared_ptr<BodyDestination> destination;
  std::shared_ptr<BulkTransport> transport;
};

class BodyOutput final: public capnp::ExplicitEndOutputStream {
public:
  BodyOutput(WireBodyStream::Client target, std::shared_ptr<BulkTransport> transport)
      : target(kj::mv(target)), transport(std::move(transport)),
        output(this->transport->bytes.capnpToKjExplicitEnd(kj::cp(this->target))) {}

  BodyOutput(WireReply::Client reply, MessageReceipt::Client cancel, size_t size,
      std::shared_ptr<BulkTransport> transport)
      : target(nullptr), transport(std::move(transport)), receipt(kj::mv(cancel)),
        fixed(kj::mv(reply)), remaining(size) {}

  // Headers are scheduled immediately (just like the local HTTP adapter).
  // If the producer writes a complete body in this turn, send one value.
  // Never wait for a producer, a credit or a timer to flush the headers.
  BodyOutput(WireReply::Client reply, uint status, kj::StringPtr reason,
      const kj::HttpHeaders& headers, size_t size, std::shared_ptr<BulkTransport> transport)
      : target(nullptr), transport(std::move(transport)), fixed(kj::mv(reply)), remaining(size) {
    auto request = KJ_ASSERT_NONNULL(fixed).deliverFixedRequest();
    auto metadata = request.initResponse();
    metadata.setStatusCode(status);
    metadata.setStatusText(reason);
    metadata.getBodySize().setFixed(size);
    auto fields = metadata.initHeaders(headers.size());
    kj::uint index = 0;
    headers.forEach([&](kj::StringPtr name, kj::StringPtr value) {
      auto field = fields[index++].initUncommon();
      field.setName(name);
      field.setValue(value);
    });
    direct = kj::mv(request);
    flush = kj::evalLater([this] { flushHeaders(); }).eagerlyEvaluate(nullptr);
  }

  ~BodyOutput() noexcept(false) {
    flushHeaders();
    if (ended || (fixed != kj::none && remaining == 0)) return;
    KJ_IF_SOME(signal, receipt) {
      transport->holdCanceledSend(signal.abortRequest().send().ignoreResult());
    }
  }

  kj::Promise<void> write(kj::ArrayPtr<const kj::byte> bytes) override {
    KJ_REQUIRE(!ended, "native body already closed");
    while (bytes.size() != 0) {
      const auto length = kj::min(bytes.size(), BulkTransport::BODY_WRITE_BYTES);
      co_await sendChunk(bytes.first(length));
      bytes = bytes.slice(length);
    }
  }

  kj::Promise<void> write(kj::ArrayPtr<const kj::ArrayPtr<const kj::byte>> pieces) override {
    for (auto piece: pieces) co_await write(piece);
  }

  kj::Promise<void> end() override {
    KJ_REQUIRE(!ended, "native body already closed");
    if (fixed != kj::none) {
      KJ_REQUIRE(remaining == 0, "incomplete native response");
    } else {
      co_await output->end();
    }
    ended = true;
  }

  kj::Promise<void> whenWriteDisconnected() override {
    if (fixed == kj::none) return output->whenWriteDisconnected();
    flushHeaders();
    KJ_IF_SOME(wait, directWrite) {
      return wait.addBranch().then([]() -> kj::Promise<void> { return kj::NEVER_DONE; },
          [](kj::Exception&&) -> kj::Promise<void> { return kj::READY_NOW; });
    }
    return KJ_ASSERT_NONNULL(receipt).whenResolved().then(
        []() -> kj::Promise<void> { return kj::NEVER_DONE; },
        [](kj::Exception&&) -> kj::Promise<void> { return kj::READY_NOW; });
  }

private:
  void flushHeaders() {
    KJ_IF_SOME(pending, direct) {
      auto start = KJ_ASSERT_NONNULL(fixed).startFixedRequest();
      start.setResponse(pending.getResponse().asReader());
      direct = kj::none;
      receipt = start.send().getReceipt();
    }
  }

  kj::Promise<void> sendChunk(kj::ArrayPtr<const kj::byte> bytes) {
    KJ_IF_SOME(pending, direct) {
      if (bytes.size() == remaining) {
        KJ_IF_SOME(credit, transport->tryReserveBodyChunk(bytes.size())) {
          pending.setBytes(bytes);
          directWrite = pending.send().ignoreResult().fork();
          direct = kj::none;
          bool delivered = false;
          KJ_DEFER(if (!delivered) {
            ended = true;
            auto cancel = KJ_ASSERT_NONNULL(fixed).cancelFixedRequest();
            transport->holdCanceledSend(cancel.send().ignoreResult(), kj::mv(credit));
          });
          co_await KJ_ASSERT_NONNULL(directWrite).addBranch();
          delivered = true;
          remaining = 0;
          co_return;
        }
      }
      flushHeaders();
    }
    auto credit = co_await transport->reserveBodyChunk(bytes.size());
    auto send = [&]() -> kj::Promise<void> {
      KJ_IF_SOME(reply, fixed) {
        KJ_REQUIRE(bytes.size() <= remaining, "native response exceeded declared size");
        auto request = reply.writeFixedRequest();
        request.setBytes(bytes);
        return request.send().ignoreResult();
      }
      if (receipt == kj::none) receipt = target.getReceiptRequest().send().getReceipt();
      auto request = target.writeChunkRequest();
      request.setBytes(bytes);
      return request.send().ignoreResult();
    };
    auto settled = send().attach(kj::mv(credit)).fork();
    bool acknowledged = false;
    // A canceled local write still owns its serialized bytes until the
    // remote write finishes or acknowledges the separate body abort.
    KJ_DEFER(if (!acknowledged) transport->holdCanceledSend(settled.addBranch()));
    co_await settled.addBranch();
    if (fixed != kj::none) remaining -= bytes.size();
    acknowledged = true;
  }

  WireBodyStream::Client target;
  std::shared_ptr<BulkTransport> transport;
  kj::Own<capnp::ExplicitEndOutputStream> output;
  kj::Maybe<MessageReceipt::Client> receipt;
  kj::Maybe<WireReply::Client> fixed;
  kj::Maybe<capnp::Request<WireReply::DeliverFixedParams, WireReply::DeliverFixedResults>> direct;
  kj::Maybe<kj::ForkedPromise<void>> directWrite;
  kj::Maybe<kj::Promise<void>> flush;
  size_t remaining = 0;
  bool ended = false;
};

inline capnp::ByteStream::Client crossBody(capnp::ByteStream::Client stream,
    std::shared_ptr<BulkTransport> transport, bool outgoing) {
  // The local Cap'n Proto bridge can borrow this stream with getSubstream().
  // The KJ output stops shortening here so every remote write is charged.
  if (outgoing) return transport->bytes.kjToCapnp(
      kj::heap<BodyOutput>(stream.castAs<WireBodyStream>(), transport));
  return kj::heap<BodyReceiver>(kj::mv(stream), std::move(transport));
}

struct HttpReplyStart {
  bool started = false;
  kj::Maybe<kj::ForkedPromise<void>> bodyless;
};

class SocketContext final: public capnp::HttpService::ClientRequestContext::Server {
public:
  SocketContext(capnp::HttpService::ClientRequestContext::Client target,
      std::shared_ptr<BulkTransport> transport, HttpSide side, bool headRequest,
      std::shared_ptr<HttpReplyStart> reply, bool fixedResponse = false)
      : target(kj::mv(target)), transport(std::move(transport)), side(side), headRequest(headRequest),
        reply(std::move(reply)), fixedResponse(fixedResponse) {}

  kj::Promise<void> startResponse(StartResponseContext context) override {
    auto metadata = context.getParams().getResponse();
    const auto size = metadata.getBodySize();
    const auto status = metadata.getStatusCode();
    reply->started = true;
    if (fixedResponse && !headRequest && status >= 200 && status != 204 && status != 205 &&
        status != 304 && size.isFixed() && size.getFixed() > 0 &&
        size.getFixed() <= BulkTransport::BODY_WRITE_BYTES) {
      // Start headers even if the first byte is pending. The caller can
      // pipeline writes to its local stream while the receipt is in flight.
      auto client = target.castAs<WireReply>();
      auto request = client.startFixedRequest();
      request.setResponse(metadata);
      auto started = request.send();
      auto body = transport->bytes.kjToCapnp(kj::heap<BodyOutput>(
          kj::mv(client), started.getReceipt(), size.getFixed(), transport));
      capnp::PipelineBuilder<capnp::HttpService::ClientRequestContext::StartResponseResults> pipeline;
      pipeline.setBody(kj::cp(body));
      context.setPipeline(pipeline.build());
      context.getResults().setBody(kj::mv(body));
      return started.ignoreResult();
    }
    auto req = target.startResponseRequest();
    req.setResponse(metadata);
    if (headRequest || status == 204 || status == 205 || status == 304 ||
        (size.isFixed() && size.getFixed() == 0)) {
      // With no body writes to order the reply, the HTTP request can return before
      // this extra RPC hop delivers the status to the caller.
      reply->bodyless = req.send().ignoreResult().fork();
      return KJ_ASSERT_NONNULL(reply->bodyless).addBranch();
    }
    auto started = req.send();
    auto body = crossBody(started.getBody(), transport, side == HttpSide::EXECUTOR);
    capnp::PipelineBuilder<capnp::HttpService::ClientRequestContext::StartResponseResults> pipeline;
    pipeline.setBody(kj::cp(body));
    context.setPipeline(pipeline.build());
    context.getResults().setBody(kj::mv(body));
    return started.ignoreResult();
  }

  kj::Promise<void> startWebSocket(StartWebSocketContext context) override {
    reply->started = true;
    auto params = context.getParams();
    auto req = target.startWebSocketRequest();
    req.setHeaders(params.getHeaders());
    req.setUpSocket(cross(params.getUpSocket(), side == HttpSide::DIALER));
    auto upgrade = req.send();
    auto down = cross(upgrade.getDownSocket(), side == HttpSide::EXECUTOR);
    capnp::PipelineBuilder<capnp::HttpService::ClientRequestContext::StartWebSocketResults> pipeline;
    pipeline.setDownSocket(kj::cp(down));
    context.setPipeline(pipeline.build());
    context.getResults().setDownSocket(kj::mv(down));
    return upgrade.ignoreResult();
  }

private:
  capnp::WebSocket::Client cross(capnp::WebSocket::Client socket, bool outgoing) {
    if (outgoing) return kj::heap<SocketSender>(socket.castAs<WireSocket>(), transport);
    return kj::heap<SocketReceiver>(kj::mv(socket), transport);
  }

  capnp::HttpService::ClientRequestContext::Client target;
  std::shared_ptr<BulkTransport> transport;
  const HttpSide side;
  const bool headRequest;
  std::shared_ptr<HttpReplyStart> reply;
  const bool fixedResponse;
};

class HttpBridge final: public capnp::HttpService::Server {
public:
  HttpBridge(capnp::HttpService::Client target, std::shared_ptr<BulkTransport> transport, HttpSide side,
      std::shared_ptr<UpgradeWindow> window = {})
      : target(kj::mv(target)), transport(std::move(transport)), side(side), window(std::move(window)) {}

  kj::Promise<void> request(RequestContext context) override {
    auto params = context.getParams();
    auto metadata = params.getRequest();
    auto req = target.requestRequest();
    req.setRequest(metadata);
    auto reply = std::make_shared<HttpReplyStart>();
    req.setContext(kj::heap<SocketContext>(params.getContext(), transport, side,
        metadata.getMethod() == capnp::HttpMethod::HEAD, reply,
        side == HttpSide::EXECUTOR && window && window->fixedResponse));
    auto size = metadata.getBodySize();
    const bool hasBody = !size.isFixed() || size.getFixed() != 0;
    auto opening = std::move(window);
    if (opening && opening->directResponse && metadata.getMethod() != capnp::HttpMethod::HEAD) {
      opening->reply = params.getContext().castAs<WireReply>();
    }
    if (opening && !hasBody && metadata.getMethod() == capnp::HttpMethod::GET) {
      // Older nodes supply only the ordinary HTTP callback. Once a
      // dedicated route is selected, failure never retries on the other.
      if (opening->client == kj::none) opening->client = params.getContext();
    }
    KJ_DEFER(if (opening) *opening = UpgradeWindow{});
    context.releaseParams();
    auto opened = req.send();
    if (hasBody) {
      auto body = crossBody(opened.getRequestBody(), transport, side == HttpSide::DIALER);
      capnp::PipelineBuilder<capnp::HttpService::RequestResults> pipeline;
      pipeline.setRequestBody(kj::cp(body));
      context.setPipeline(pipeline.build());
      context.getResults().setRequestBody(kj::mv(body));
    }
    co_await opened.ignoreResult();
    if (opening) {
      KJ_IF_SOME(accepted, opening->accepted) {
        co_await kj::mv(accepted);
        co_return;
      }
    }
    // Cap'n Proto schedules a local callback on the next event-loop turn.
    if (!reply->started) co_await kj::yield();
    KJ_IF_SOME(bodyless, reply->bodyless) {
      co_await bodyless.addBranch();
    }
  }

  kj::Promise<void> connect(ConnectContext context) override {
    auto params = context.getParams();
    auto req = target.connectRequest();
    req.setHost(params.getHost());
    req.setHeaders(params.getHeaders());
    req.setDown(params.getDown());
    req.setContext(params.getContext());
    req.setSettings(params.getSettings());
    return context.tailCall(kj::mv(req));
  }

private:
  capnp::HttpService::Client target;
  std::shared_ptr<BulkTransport> transport;
  const HttpSide side;
  std::shared_ptr<UpgradeWindow> window;
};

} // namespace coworkerd::native
