#include "coworkerd-threaded-wal.h"

#include "coworkerd-wal-wire.h"

#include <unistd.h>

#include <kj/thread.h>

#include <algorithm>
#include <array>
#include <atomic>
#include <chrono>
#include <condition_variable>
#include <deque>
#include <list>
#include <map>
#include <memory>
#include <mutex>
#include <set>
#include <string>
#include <vector>

namespace workerd::server {
namespace {

using namespace wal;

// The node caps a record at its 64 MiB RPC traversal bound, including when the
// WAL has one large transaction. Leave room for its private wire header.
constexpr size_t QUEUED_RECORD_BYTES = 72u << 20;
// Reserve room for open/close and give-up commands when the data queue is full.
constexpr size_t QUEUED_CONTROL_BYTES = 1u << 20;
constexpr size_t HOME_OPEN_LIMIT = 4096;
constexpr size_t MAX_BREAK_REASON_BYTES = 256;
constexpr uint8_t ACK_TIMEOUT = 255;
constexpr uint8_t ACK_DISCONNECTED = 254;
constexpr auto STORAGE_UNAVAILABLE =
    "jsg.Error: Durable Object storage is unavailable: the node's replicator is not reachable "
    "(STORAGE_UNAVAILABLE)"_kj;
constexpr auto HOME_CAPACITY_REFUSAL =
    "jsg.Error: Durable Object storage is unavailable: its Home has no notification capacity "
    "(STORAGE_UNAVAILABLE)"_kj;
constexpr auto CLOSE_UNCONFIRMED =
    "the previous SQLite connection did not confirm close in this generation"_kj;

// The producer transfers owned data and wakes the consumer without entering its
// loop. A queue has one consumer. Its mutex is released before any I/O or await.
template <typename T>
class Mailbox {
 public:
  bool push(T item, size_t cost, size_t capacity) {
    kj::Own<kj::CrossThreadPromiseFulfiller<void>> wake;
    {
      std::lock_guard lock(mutex);
      if (closed || cost > capacity || used > capacity - cost) return false;
      items.push_back({kj::mv(item), cost});
      used += cost;
      wake = kj::mv(waiting);
    }
    if (wake.get() != nullptr) wake->fulfill();
    return true;
  }

  kj::Promise<kj::Maybe<T>> next() {
    for (;;) {
      kj::Promise<void> signal = nullptr;
      {
        std::lock_guard lock(mutex);
        if (closed) co_return kj::none;
        if (!items.empty()) {
          auto entry = kj::mv(items.front());
          items.pop_front();
          used -= entry.cost;
          co_return kj::mv(entry.item);
        }
        auto paf = kj::newPromiseAndCrossThreadFulfiller<void>();
        signal = kj::mv(paf.promise);
        waiting = kj::mv(paf.fulfiller);
      }
      co_await signal;
    }
  }

  void close() {
    kj::Own<kj::CrossThreadPromiseFulfiller<void>> wake;
    std::deque<Entry> discarded;
    {
      std::lock_guard lock(mutex);
      closed = true;
      used = 0;
      items.swap(discarded);
      wake = kj::mv(waiting);
    }
    if (wake.get() != nullptr) wake->fulfill();
  }

 private:
  struct Entry {
    T item;
    size_t cost;
  };
  std::mutex mutex;
  std::deque<Entry> items;
  size_t used = 0;
  bool closed = false;
  kj::Own<kj::CrossThreadPromiseFulfiller<void>> waiting;
};

struct Notification {
  uint8_t type = 0;
  uint8_t status = 0;
  uint64_t openId = 0;
  uint32_t salt1 = 0, salt2 = 0, upToFrame = 0;
  uint64_t pin = 0;
  uint32_t first = 0, length = 0;
  kj::String reason;
};

class Inbox {
 public:
  explicit Inbox(size_t openLimit = HOME_OPEN_LIMIT): openLimit(openLimit) {}

  bool tryRegister(uint64_t openId) {
    std::lock_guard lock(mutex);
    if (closed || opens.size() == openLimit) return false;
    KJ_ASSERT(opens.try_emplace(openId).second);
    return true;
  }

  bool atCapacity() {
    std::lock_guard lock(mutex);
    return closed || opens.size() == openLimit;
  }

  void unregister(uint64_t openId) {
    std::lock_guard lock(mutex);
    auto entry = opens.find(openId);
    if (entry == opens.end()) return;
    for (auto& slot: entry->second) {
      KJ_IF_SOME(notice, slot) {
        notices.erase(notice);
      }
    }
    opens.erase(entry);
  }

  void push(Notification notice) {
    std::lock_guard lock(mutex);
    auto entry = opens.find(notice.openId);
    if (entry == opens.end()) return;
    auto& slot = entry->second[notice.type];
    KJ_IF_SOME(queued, slot) {
      // There is one open result and one request for each close reason. The
      // shipper keeps the first break reason and latches a checkpoint request.
      // One outstanding read per open. Only cancellation or a fresh
      // attempt can overtake it. The new pin supersedes the old reader.
      if (notice.type == MSG_SNAPSHOT) {
        if (notice.pin < queued->pin) return;
        *queued = kj::mv(notice);
        notices.splice(notices.end(), notices, queued);
        return;
      }
      if (notice.type != MSG_SEALED) return;
      if (queued->salt1 == notice.salt1 && queued->salt2 == notice.salt2 &&
          queued->upToFrame >= notice.upToFrame) {
        return;
      }
      // A seal is advisory. Keep its newest position and let earlier controls
      // run first. The shipper checks the salts against its live WAL on delivery.
      *queued = kj::mv(notice);
      notices.splice(notices.end(), notices, queued);
      return;
    }
    const bool wasEmpty = notices.empty();
    slot = notices.insert(notices.end(), kj::mv(notice));
    // Use the bounded mailbox as a wake latch. It may hold an earlier wake
    // when unregistering a shipper clears the last notification.
    if (wasEmpty) wake.push(true, 1, 1);
  }

  kj::Promise<kj::Maybe<Notification>> next() {
    for (;;) {
      {
        std::lock_guard lock(mutex);
        if (closed) co_return kj::none;
        if (!notices.empty()) {
          auto& notice = notices.front();
          opens.at(notice.openId)[notice.type] = kj::none;
          auto result = kj::mv(notice);
          notices.pop_front();
          co_return kj::mv(result);
        }
      }
      if (co_await wake.next() == kj::none) co_return kj::none;
    }
  }

  void close() {
    std::lock_guard lock(mutex);
    closed = true;
    opens.clear();
    notices.clear();
    wake.close();
  }

 private:
  using Notices = std::list<Notification>;
  // Each live registration reserves one slot per routed message kind. Only
  // BREAK owns variable-length data, bounded by MAX_BREAK_REASON_BYTES.
  using Slots = std::array<kj::Maybe<Notices::iterator>, MSG_CLOSE_BROKEN + 1>;
  const size_t openLimit;
  std::mutex mutex;
  bool closed = false;
  Notices notices;
  std::map<uint64_t, Slots> opens;
  Mailbox<bool> wake;
};

// A synchronous binding call on another database can stall a Home past the
// deadline. Its timer and cross-thread wake are only notifications. Record the
// actual result on the session thread, before waking the Home.
class AckReceipt {
 public:
  explicit AckReceipt(kj::TimePoint deadline): deadline(deadline) {}

  uint8_t receive(const kj::MonotonicClock& clock, uint8_t status) {
    std::lock_guard lock(mutex);
    result = clock.now() < deadline ? status : ACK_TIMEOUT;
    return result;
  }

  kj::Promise<uint8_t> wait(kj::Timer& timer, kj::Promise<uint8_t> answer) {
    return answer.catch_([](kj::Exception&&) {
      return uint8_t(ACK_DISCONNECTED);
    }).exclusiveJoin(timer.atTime(deadline).then([this] {
      std::lock_guard lock(mutex);
      return result;
    }));
  }

  const kj::TimePoint deadline;

 private:
  std::mutex mutex;
  uint8_t result = ACK_TIMEOUT;
};

struct PendingAck {
  std::shared_ptr<AckReceipt> receipt;
  kj::Own<kj::CrossThreadPromiseFulfiller<uint8_t>> wake;
};

struct Command {
  kj::Array<kj::byte> bytes;
  uint64_t openId;
  uint64_t request = 0;
  bool unconditional = false;
  PendingAck ack;
  std::shared_ptr<Inbox> inbox;
};

struct Shared {
  explicit Shared(kj::Duration confirmationTimeout): confirmationTimeout(confirmationTimeout) {}

  void stop() {
    if (stopped.exchange(true, std::memory_order_acq_rel)) return;
    ready.store(false, std::memory_order_release);
    {
      std::lock_guard lock(callMutex);
      for (auto& [id, call]: calls) call->signal.notify_one();
    }
    commands.close();
    stopSignal.close();
    std::lock_guard lock(openMutex);
    for (auto& [key, storage]: openStorage) wakePreparations(storage);
  }

  bool post(Command command, bool control) {
    const auto size = command.bytes.size();
    const auto capacity = QUEUED_RECORD_BYTES + (control ? QUEUED_CONTROL_BYTES : 0);
    return commands.push(kj::mv(command), size, capacity);
  }

  bool negotiated() const {
    return !stopped.load(std::memory_order_acquire) && ready.load(std::memory_order_acquire);
  }

  void checkReservedOpen(const std::string& key) {
    std::lock_guard lock(openMutex);
    if (!negotiated()) {
      kj::throwRecoverableException(KJ_EXCEPTION(FAILED, kj::str(STORAGE_UNAVAILABLE)));
    }
    auto storage = openStorage.find(key);
    KJ_ASSERT(storage != openStorage.end());
    requireConfirmedClose(storage->second);
  }

  bool reserveOpen(const std::string& key,
      uint64_t tree,
      uint facet,
      kj::Own<kj::CrossThreadPromiseFulfiller<void>> changed) {
    std::lock_guard lock(openMutex);
    if (!negotiated()) {
      kj::throwRecoverableException(KJ_EXCEPTION(FAILED, kj::str(STORAGE_UNAVAILABLE)));
    }
    auto& storage = openStorage.try_emplace(key, tree).first->second;
    requireConfirmedClose(storage);
    if (storage.tree == tree && storage.facets.insert(facet).second) return true;
    // Coalesced root requests and the facet startup each have one shared
    // preparation. Drop canceled waiters as later requests replace them.
    std::erase_if(storage.waiters, [](auto& waiter) { return !waiter->isWaiting(); });
    storage.waiters.push_back(kj::mv(changed));
    return false;
  }

  void finishOpen(
      const std::string& key, uint64_t tree, uint facet, SqliteDatabase::CloseOutcome outcome) {
    std::lock_guard lock(openMutex);
    auto storage = openStorage.find(key);
    KJ_ASSERT(storage != openStorage.end() && storage->second.tree == tree);
    KJ_ASSERT(storage->second.facets.erase(facet) == 1);
    if (outcome == SqliteDatabase::CloseOutcome::UNCONFIRMED &&
        !std::exchange(storage->second.closeUnconfirmed, true)) {
      unconfirmedCloseIdentities.fetch_add(1, std::memory_order_relaxed);
    }
    wakePreparations(storage->second);
    if (storage->second.facets.empty() && !storage->second.closeUnconfirmed) {
      openStorage.erase(storage);
    }
  }

  // SQLite cannot yield in its WAL hook. Only the owning SQLite thread
  // sleeps here. The independent session keeps routing replies, including
  // those for unrelated Homes, while the node decides. Never retain the
  // borrowed proposal or a pointer into a socket read.
  kj::Array<kj::byte> exchange(
      uint64_t binding, BindingAction action, kj::ArrayPtr<const kj::byte> body) {
    const uint64_t id = ++nextId;
    Writer request;
    request.u8(MSG_BINDING);
    request.u64(binding);
    request.u8(static_cast<uint8_t>(action));
    request.bytes(body);
    Call call{.binding = binding, .action = action};
    std::unique_lock lock(callMutex);
    if (!negotiated() || id == 0) {
      kj::throwRecoverableException(KJ_EXCEPTION(FAILED, kj::str(STORAGE_UNAVAILABLE)));
    }
    auto inserted = calls.emplace(id, &call).second;
    KJ_REQUIRE(inserted);
    KJ_DEFER(calls.erase(id));
    auto timeout = std::chrono::nanoseconds(confirmationTimeout / kj::NANOSECONDS);
    if (!post({.bytes = request.finish(id), .openId = binding}, true) ||
        !call.signal.wait_for(lock, timeout, [&] { return call.done || !negotiated(); }) ||
        !call.done || !negotiated()) {
      lock.unlock();
      stop();
      lock.lock();
      kj::throwRecoverableException(KJ_EXCEPTION(FAILED, kj::str(STORAGE_UNAVAILABLE)));
    }
    if (call.status != ACK_OK) {
      kj::throwRecoverableException(KJ_EXCEPTION(FAILED, kj::str(ackRefusal(call.status))));
    }
    return kj::mv(call.payload);
  }

  void answer(kj::ArrayPtr<const kj::byte> reply) {
    KJ_REQUIRE(reply.size() >= 19, "short WAL binding reply");
    std::lock_guard lock(callMutex);
    auto entry = calls.find(getLe64(reply.begin() + 1));
    KJ_REQUIRE(entry != calls.end(), "unknown WAL binding request");
    auto& call = *entry->second;
    KJ_REQUIRE(!call.done && getLe64(reply.begin() + 9) == call.binding &&
            reply[17] == static_cast<uint8_t>(call.action),
        "mismatched WAL binding reply");
    call.status = reply[18];
    call.payload = kj::heapArray(reply.slice(19));
    call.done = true;
    call.signal.notify_one();
  }

  const kj::Duration confirmationTimeout;
  Mailbox<Command> commands;
  Mailbox<bool> stopSignal;
  std::atomic<uint64_t> nextId{0};
  std::atomic<bool> ready{false};
  std::atomic<bool> stopped{false};
  std::atomic<uint64_t> unconfirmedCloseIdentities{0};

 private:
  struct Call {
    uint64_t binding;
    BindingAction action;
    std::condition_variable signal;
    bool done = false;
    uint8_t status = ACK_DISCONNECTED;
    kj::Array<kj::byte> payload;
  };
  std::mutex callMutex;
  std::map<uint64_t, Call*> calls;

  struct OpenStorage {
    uint64_t tree;
    bool closeUnconfirmed = false;
    std::set<uint> facets;
    std::vector<kj::Own<kj::CrossThreadPromiseFulfiller<void>>> waiters;
  };
  std::mutex openMutex;
  std::map<std::string, OpenStorage> openStorage;

  static void requireConfirmedClose(const OpenStorage& storage) {
    if (storage.closeUnconfirmed) {
      auto error = KJ_EXCEPTION(OVERLOADED, CLOSE_UNCONFIRMED);
      error.setDetail(ThreadedWalLog::CLOSE_UNCONFIRMED_DETAIL, kj::heapArray<kj::byte>(0));
      kj::throwRecoverableException(kj::mv(error));
    }
  }

  static void wakePreparations(OpenStorage& storage) {
    for (auto& waiter: storage.waiters) waiter->fulfill();
    storage.waiters.clear();
  }
};

class Session {
 public:
  Session(Shared& shared, WalWire& wire, uint64_t generation,
      const kj::MonotonicClock& clock = kj::systemPreciseMonotonicClock())
      : shared(shared), wire(wire), generation(generation), clock(clock) {}

  ~Session() noexcept(false) {
    shared.stop();
    for (auto& [request, ack]: pending) ack.wake->fulfill(uint8_t(ACK_DISCONNECTED));
    for (auto& [openId, inbox]: routes) inbox->close();
  }

  kj::Promise<void> run() {
    return wire.read([this](auto bytes) { receive(bytes); })
        .exclusiveJoin(write())
        .exclusiveJoin(shared.stopSignal.next().ignoreResult());
  }

 private:
  Shared& shared;
  WalWire& wire;
  uint64_t generation;
  const kj::MonotonicClock& clock;
  std::map<uint64_t, std::shared_ptr<Inbox>> routes;
  std::map<uint64_t, PendingAck> pending;

  kj::Promise<void> write() {
    Writer hello;
    hello.u8(MSG_HELLO);
    hello.u32(getpid());
    hello.u64(std::chrono::steady_clock::now().time_since_epoch() / std::chrono::nanoseconds(1));
    hello.u32(THREADED_WAL_REVISION);
    hello.u64(generation);
    co_await wire.write(hello.finish());
    for (;;) {
      auto next = co_await shared.commands.next();
      if (next == kj::none) co_return;
      auto command = kj::mv(KJ_ASSERT_NONNULL(next));
      const auto type = command.bytes[4];
      if (type == MSG_GAVE_UP) {
        const auto waiting = pending.erase(command.request);
        if (!waiting && !command.unconditional) continue;
      }
      if (type == MSG_OPEN) routes.emplace(command.openId, kj::mv(command.inbox));
      if (command.ack.wake.get() != nullptr) pending.emplace(command.request, kj::mv(command.ack));
      co_await wire.write(kj::mv(command.bytes));
      // Only the SQLite close path posts CLOSED. Unregistering a shipper just
      // releases its Home inbox slots. The command FIFO keeps CLOSED before OPEN.
      if (type == MSG_CLOSED) routes.erase(command.openId);
    }
  }

  void receive(kj::ArrayPtr<const kj::byte> reply) {
    KJ_REQUIRE(reply.size() >= 1, "empty threaded WAL reply");
    const auto type = reply[0];
    if (!shared.negotiated()) {
      KJ_REQUIRE(type == MSG_READY && reply.size() == 13, "invalid threaded WAL readiness");
      KJ_REQUIRE(getLe32(reply.begin() + 1) == THREADED_WAL_REVISION,
          "threaded WAL binding version mismatch", THREADED_WAL_REVISION,
          getLe32(reply.begin() + 1));
      KJ_REQUIRE(getLe64(reply.begin() + 5) == generation, "threaded WAL readiness mismatch");
      shared.ready.store(true, std::memory_order_release);
      return;
    }
    if (type == MSG_BINDING_REPLY) {
      shared.answer(reply);
      return;
    }
    if (type == MSG_ACK) {
      KJ_REQUIRE(reply.size() == 10, "invalid threaded WAL acknowledgement");
      const auto request = getLe64(reply.begin() + 1);
      auto entry = pending.find(request);
      if (entry == pending.end()) return;
      auto& ack = entry->second;
      ack.wake->fulfill(ack.receipt->receive(clock, reply[9]));
      pending.erase(entry);
      return;
    }
    KJ_REQUIRE(reply.size() >= 9, "missing threaded WAL open ID");
    const auto openId = getLe64(reply.begin() + 1);
    const auto entry = routes.find(openId);
    if (entry == routes.end()) return;
    const auto payload = reply.slice(9);
    Notification notice{.type = type, .openId = openId};
    switch (type) {
      case MSG_SEALED:
        KJ_REQUIRE(payload.size() == 12, "invalid threaded WAL seal");
        notice.salt1 = getLe32(payload.begin());
        notice.salt2 = getLe32(payload.begin() + 4);
        notice.upToFrame = getLe32(payload.begin() + 8);
        break;
      case MSG_BREAK: {
        KJ_REQUIRE(payload.size() >= 2, "invalid threaded WAL break");
        const size_t length = size_t(payload[0]) | (size_t(payload[1]) << 8);
        KJ_REQUIRE(payload.size() == length + 2, "invalid threaded WAL break length");
        notice.reason = kj::str(kj::arrayPtr(reinterpret_cast<const char*>(payload.begin() + 2),
            kj::min(length, MAX_BREAK_REASON_BYTES)));
        break;
      }
      case MSG_CHECKPOINT_ASKED:
        KJ_REQUIRE(payload.size() == 0, "invalid threaded WAL checkpoint");
        break;
      case MSG_CLOSE_ASKED:
      case MSG_CLOSE_FOR_CODE_UPDATE:
      case MSG_CLOSE_BROKEN:
        KJ_REQUIRE(payload.size() == 0, "invalid threaded WAL close request");
        break;
      case MSG_SNAPSHOT:
        KJ_REQUIRE(payload.size() == 16, "invalid snapshot request");
        notice.pin = getLe64(payload.begin());
        notice.first = getLe32(payload.begin() + 8);
        notice.length = getLe32(payload.begin() + 12);
        KJ_REQUIRE(notice.pin != 0);
        break;
      case MSG_OPENED:
        KJ_REQUIRE(payload.size() == 1, "invalid threaded WAL open result");
        notice.status = payload[0];
        break;
      default:
        KJ_FAIL_REQUIRE("unknown threaded WAL reply", type);
    }
    entry->second->push(kj::mv(notice));
  }
};

class Home final: public ThreadedWalLog::HomeChannel, private kj::TaskSet::ErrorHandler {
 public:
  Home(std::shared_ptr<Shared> shared,
      kj::Function<void(uint64_t, ThreadedWalLog::CloseReason)> requestClose,
      const kj::MonotonicClock& clock,
      kj::Maybe<std::atomic<bool>&> walFull = kj::none,
      std::shared_ptr<Inbox> inbox = std::make_shared<Inbox>())
      : shared(kj::mv(shared)),
        clock(clock),
        inbox(kj::mv(inbox)),
        walFull(walFull),
        requestClose(kj::mv(requestClose)),
        tasks(*this) {
    publishCapacity();
    tasks.add(read());
  }

  ~Home() noexcept(false) override {
    inbox->close();
    publishCapacity();
  }

  bool enabled() const override { return true; }
  bool hasRegistrations() const override { return !shippers.empty(); }
  uint64_t nextRequest() override { return ++shared->nextId; }

  uint64_t registerShipper(DurableLogShipper& shipper) override {
    if (!shared->negotiated()) {
      kj::throwRecoverableException(KJ_EXCEPTION(FAILED, kj::str(STORAGE_UNAVAILABLE)));
    }
    const auto openId = nextRequest();
    auto result = kj::newPromiseAndFulfiller<void>();
    shippers.emplace(openId, Registration{&shipper, kj::mv(result.fulfiller), result.promise.fork()});
    if (!inbox->tryRegister(openId)) {
      shippers.erase(openId);
      if (!shared->negotiated()) {
        kj::throwRecoverableException(KJ_EXCEPTION(FAILED, kj::str(STORAGE_UNAVAILABLE)));
      }
      auto error = KJ_EXCEPTION(OVERLOADED, kj::str(HOME_CAPACITY_REFUSAL));
      error.setDetail(ThreadedWalLog::HOME_CAPACITY_DETAIL, kj::heapArray<kj::byte>(0));
      kj::throwRecoverableException(kj::mv(error));
    }
    publishCapacity();
    return openId;
  }

  void unregisterShipper(DurableLogShipper& shipper) override {
    const auto openId = shipper.getOpenId();
    inbox->unregister(openId);
    shippers.erase(openId);
    publishCapacity();
  }

  kj::Promise<void> waitForOpen(uint64_t openId, kj::Timer& timer) override {
    const auto found = shippers.find(openId);
    if (!shared->negotiated() || found == shippers.end()) {
      kj::throwRecoverableException(KJ_EXCEPTION(FAILED, kj::str(STORAGE_UNAVAILABLE)));
    }
    auto timeout = timer.afterDelay(shared->confirmationTimeout).then([] {
      kj::throwRecoverableException(KJ_EXCEPTION(FAILED, kj::str(STORAGE_UNAVAILABLE)));
    });
    return found->second.ready.addBranch().exclusiveJoin(kj::mv(timeout));
  }

  void send(uint64_t openId, kj::Array<kj::byte> message) override {
    const auto type = message[4];
    if (!shared->post({.bytes = kj::mv(message), .openId = openId, .inbox = inbox}, true)) {
      // Losing a control record could leave a dirty image registered. Fail the whole
      // channel so the node uses generation recovery.
      shared->stop();
      if (type == MSG_OPEN) kj::throwRecoverableException(KJ_EXCEPTION(FAILED, kj::str(STORAGE_UNAVAILABLE)));
    }
  }

  kj::Promise<void> sendFrames(DurableLogShipper& shipper,
      kj::Array<kj::byte> message, uint64_t request, kj::Timer& timer) override {
    const auto openId = shipper.getOpenId();
    auto paf = kj::newPromiseAndCrossThreadFulfiller<uint8_t>();
    // The Home timer can still hold its pre-JavaScript time after synchronous SQL.
    auto receipt = std::make_shared<AckReceipt>(
        kj::max(clock.now(), timer.now()) + shared->confirmationTimeout);
    if (!shared->post({.bytes = kj::mv(message), .openId = openId,
          .request = request, .ack = {receipt, kj::mv(paf.fulfiller)}}, false)) {
      gaveUp(openId, request, shipper.getKey(), true);
      shipper.onRefused(request);
      return kj::Promise<void>(KJ_EXCEPTION(FAILED, kj::str(STORAGE_UNAVAILABLE)));
    }
    auto ack = waitForAck(openId, request, kj::str(shipper.getKey()), timer,
        kj::mv(receipt), kj::mv(paf.promise)).fork();
    // A canceled caller releases its branch. The committed transaction still needs
    // a definite acknowledgement or the give-up record, independent of that caller.
    tasks.add(ack.addBranch().catch_([](kj::Exception&&) {}));
    return ack.addBranch();
  }

 private:
  struct Registration {
    DurableLogShipper* shipper;
    kj::Own<kj::PromiseFulfiller<void>> opening;
    kj::ForkedPromise<void> ready;
    uint64_t pin = 0;
    std::unique_ptr<DurableSnapshot> snapshot;
    kj::TimePoint expires = kj::origin<kj::TimePoint>();
    kj::Promise<void> expiry = nullptr;

    void clearSnapshot() {
      expiry = nullptr;
      snapshot.reset();
    }
  };
  std::shared_ptr<Shared> shared;
  const kj::MonotonicClock& clock;
  std::shared_ptr<Inbox> inbox;
  kj::Maybe<std::atomic<bool>&> walFull;
  std::map<uint64_t, Registration> shippers;
  kj::Function<void(uint64_t, ThreadedWalLog::CloseReason)> requestClose;
  kj::TaskSet tasks;

  void finishSnapshot(Registration& reg) {
    if (!reg.snapshot) return;
    reg.snapshot.reset();
    if (shared->negotiated()) {
      withCheckpoint(*reg.shipper, [&] { reg.shipper->onSnapshotReleased(); });
    }
  }

  void releaseSnapshot(Registration& reg) {
    reg.expiry = nullptr;
    finishSnapshot(reg);
  }

  void armExpiry(Registration& reg) {
    // Registration owns one cancellable timer, including during a long export.
    auto& timer = reg.shipper->snapshotTimer();
    reg.expires = kj::max(clock.now(), timer.now()) + shared->confirmationTimeout;
    reg.expiry = timer.atTime(reg.expires).then([this, &reg] {
      // Let this promise complete without cancelling its own callback.
      finishSnapshot(reg);
    }).eagerlyEvaluate(nullptr);
  }

  void snapshot(Registration& reg, const Notification& request) {
    if (request.length == 0 && request.first == 1) {
      // A cancelled new open may have displaced its own acquisition in
      // the inbox. Retire any older reader as well, never a newer one.
      if (request.pin >= reg.pin) {
        reg.pin = request.pin;
        releaseSnapshot(reg);
      }
      return;
    }
    // A synchronous statement may have kept the timer callback from running.
    if (reg.snapshot && clock.now() >= reg.expires) {
      releaseSnapshot(reg);
    }
    auto header = [&](Writer& response) {
      response.u8(MSG_SNAPSHOT_REPLY);
      response.u64(request.pin);
      response.u32(request.first);
      response.u32(request.length);
    };
    Writer response;
    header(response);
    const auto status = response.out.size();
    response.u8(0);
    auto error = kj::runCatchingExceptions([&] {
      if (request.first == 0) {
        KJ_REQUIRE(!request.length && request.pin > reg.pin);
        reg.pin = request.pin;
        releaseSnapshot(reg);
        reg.snapshot.reset(new DurableSnapshot(reg.shipper->snapshot()));
        reg.snapshot->limitCacheForStreaming();
        response.u64(reg.snapshot->through());
        response.u32(reg.snapshot->pageSize());
        response.u32(reg.snapshot->pageCount());
      } else {
        KJ_REQUIRE(reg.snapshot != nullptr && reg.pin == request.pin, "stale snapshot");
        KJ_REQUIRE(request.length <= SNAPSHOT_BATCH_BYTES / reg.snapshot->pageSize());
        reg.snapshot->readPages(request.first, request.length,
            [&](uint32_t, kj::ArrayPtr<const kj::byte> bytes) { response.bytes(bytes); });
      }
      armExpiry(reg);
    });
    KJ_IF_SOME(failure, error) {
      response.out.truncate(status);
      response.u8(1);
      KJ_LOG(WARNING, "snapshot read failed", request.openId, request.pin, failure);
    }
    // Reserve space for WAL frames. Only the small failure reply can
    // fall back to control capacity, never a batch of pages.
    auto bytes = response.finish(request.openId);
    const auto size = bytes.size();
    if (shared->commands.push({.bytes = kj::mv(bytes), .openId = request.openId}, size, 4u << 20)) {
      if (error == kj::none) return;
    } else {
      Writer failed;
      header(failed);
      failed.u8(1);
      shared->post({.bytes = failed.finish(request.openId), .openId = request.openId}, true);
    }
    if (reg.pin == request.pin) {
      releaseSnapshot(reg);
    }
  }

  void publishCapacity() {
    KJ_IF_SOME(full, walFull) {
      full.store(inbox->atCapacity(), std::memory_order_relaxed);
    }
  }

  void taskFailed(kj::Exception&&) override { shared->stop(); }

  void gaveUp(uint64_t openId, uint64_t request, kj::StringPtr key, bool unsent) {
    Writer writer;
    writer.u8(MSG_GAVE_UP);
    writer.u64(request);
    writer.str(key);
    writer.u64(std::chrono::steady_clock::now().time_since_epoch() / std::chrono::nanoseconds(1));
    if (!shared->post({.bytes = writer.finish(openId), .openId = openId,
            .request = request, .unconditional = unsent}, true)) {
      shared->stop();
    }
  }

  kj::Promise<void> waitForAck(uint64_t openId, uint64_t request, kj::String key,
      kj::Timer& timer, std::shared_ptr<AckReceipt> receipt, kj::Promise<uint8_t> answer) {
    const auto status = co_await receipt->wait(timer, kj::mv(answer));
    const auto found = shippers.find(openId);
    if (status != ACK_OK && found != shippers.end()) found->second.shipper->onRefused(request);
    if (status == ACK_TIMEOUT) {
      gaveUp(openId, request, key, false);
      kj::throwRecoverableException(KJ_EXCEPTION(FAILED, kj::str(
          "jsg.Error: Durable Object storage is unavailable: the node did not confirm the write "
          "(STORAGE_UNAVAILABLE)")));
    }
    if (status == ACK_DISCONNECTED) {
      kj::throwRecoverableException(KJ_EXCEPTION(FAILED, kj::str(STORAGE_UNAVAILABLE)));
    }
    if (status != ACK_OK) {
      kj::throwRecoverableException(KJ_EXCEPTION(FAILED, kj::str(ackRefusal(status))));
    }
    if (found != shippers.end()) {
      auto& shipper = *found->second.shipper;
      withCheckpoint(shipper, [&] { shipper.onAcked(request); });
    }
  }

  // An ACK has already settled its write. A failed checkpoint requires
  // reopening this database, but cannot change the ACK or end the shared
  // notice loop for the remaining databases.
  void withCheckpoint(DurableLogShipper& shipper, kj::FunctionParam<void()> advance) {
    try {
      advance();
    } catch (const kj::Exception&) {
      shipper.onBreak("WAL checkpoint failed"_kj);
      requestClose(shipper.getOpenId(), ThreadedWalLog::CloseReason::DRAIN);
    }
  }

  kj::Promise<void> read() {
    for (;;) {
      auto next = co_await inbox->next();
      if (next == kj::none) {
        for (auto& [id, registration]: shippers) {
          registration.clearSnapshot();
          if (registration.opening->isWaiting()) {
            registration.opening->reject(KJ_EXCEPTION(DISCONNECTED, kj::str(STORAGE_UNAVAILABLE)));
          }
        }
        co_return;
      }
      auto& notice = KJ_ASSERT_NONNULL(next);
      const auto found = shippers.find(notice.openId);
      if (found == shippers.end()) continue;
      auto& registration = found->second;
      auto& shipper = *registration.shipper;
      switch (notice.type) {
        case MSG_SEALED:
          withCheckpoint(shipper, [&] {
            shipper.onSealed(notice.salt1, notice.salt2, notice.upToFrame);
          });
          break;
        case MSG_BREAK:
          registration.clearSnapshot();
          shipper.onBreak(notice.reason);
          break;
        case MSG_CHECKPOINT_ASKED:
          withCheckpoint(shipper, [&] { shipper.onCheckpointAsked(); });
          break;
        case MSG_CLOSE_ASKED:
          requestClose(notice.openId, ThreadedWalLog::CloseReason::DRAIN);
          break;
        case MSG_CLOSE_FOR_CODE_UPDATE:
          requestClose(notice.openId, ThreadedWalLog::CloseReason::CODE_UPDATED);
          break;
        case MSG_CLOSE_BROKEN:
          requestClose(notice.openId, ThreadedWalLog::CloseReason::BROKEN);
          break;
        case MSG_SNAPSHOT:
          snapshot(registration, notice);
          break;
        case MSG_OPENED:
          if (!registration.opening->isWaiting()) break;
          if (notice.status == ACK_OK) registration.opening->fulfill();
          else registration.opening->reject(KJ_EXCEPTION(FAILED, kj::str(ackRefusal(notice.status))));
          break;
        default: KJ_UNREACHABLE;
      }
    }
  }
};

}  // namespace

struct ThreadedWalLog::OpenReservation {
  std::shared_ptr<Shared> shared;
  std::string key;
  uint64_t tree;
  uint facet;
  bool selected = false;
  enum class State { WAITING, RESERVED, OPENED };
  State state = State::WAITING;

  OpenReservation(std::shared_ptr<Shared> shared, kj::StringPtr key, uint64_t tree, uint facet)
      : shared(std::move(shared)),
        key(key.cStr(), key.size()),
        tree(tree),
        facet(facet) {}

  ~OpenReservation() {
    // Dropping a preparation that never reached SQLite needs no close proof.
    if (state == State::RESERVED) {
      shared->finishOpen(key, tree, facet, SqliteDatabase::CloseOutcome::CONFIRMED);
    }
  }

  void closed(SqliteDatabase::CloseOutcome outcome) {
    KJ_ASSERT(state == State::OPENED);
    state = State::WAITING;
    shared->finishOpen(key, tree, facet, outcome);
  }
};

void ThreadedWalLog::PreparedOpen::checkReserved() const {
  if (reservation->state != OpenReservation::State::RESERVED || reservation->selected) {
    kj::throwRecoverableException(KJ_EXCEPTION(FAILED, kj::str(STORAGE_UNAVAILABLE)));
  }
  reservation->shared->checkReservedOpen(reservation->key);
}

kj::Function<void(SqliteDatabase::CloseOutcome)> ThreadedWalLog::PreparedOpen::trackClose() const {
  KJ_ASSERT(reservation->state == OpenReservation::State::RESERVED);
  reservation->state = OpenReservation::State::OPENED;
  return [reservation = reservation](
             SqliteDatabase::CloseOutcome outcome) { reservation->closed(outcome); };
}

namespace {

// One binding belongs to one selected database. Both SQLite's attempt
// numbers and the shipper's open id are local to this binding.
class WriterBinding {
 public:
  explicit WriterBinding(std::shared_ptr<Shared> shared)
      : shared(std::move(shared)),
        id(++this->shared->nextId) {
    KJ_REQUIRE(id != 0);
  }

  // A refused selection never creates a binding. Between SELECT and
  // ATTACH the child can still fail the local open or image verification.
  void abandon() noexcept {
    if (kj::runCatchingExceptions([&] {
      Writer w;
      w.u8(MSG_ABANDON);
      KJ_REQUIRE(shared->post({.bytes = w.finish(id), .openId = id}, true));
    }) != kj::none)
      shared->stop();
  }

  struct Selection {
    SqliteDatabase::WalDatabase identity;
    DurablePosition cursor;
    uint32_t count;
  };

  Selection select(const DurableObjectName& name,
      kj::StringPtr uniqueKey,
      const DurableStorage::WalImage& image) {
    Writer w;
    w.str(name.objectName);
    w.str(uniqueKey);
    w.str(name.storageId);
    w.u32(name.facetId);
    w.u32(name.parentFacetId);
    w.str(name.facetName);
    auto reply = shared->exchange(id, BindingAction::SELECT, w.out.asPtr());
    KJ_ON_SCOPE_FAILURE(abandon());
    KJ_REQUIRE(reply.size() == 176, "invalid WAL selection");
    auto p = reply.begin();
    auto digest = [&]() {
      auto text = kj::heapString(64);
      for (auto& c: text) {
        c = *p++;
        KJ_REQUIRE(
            (c >= '0' && c <= '9') || (c >= 'a' && c <= 'f'), "invalid WAL selection identity");
      }
      return text;
    };
    auto ns = digest();
    auto object = digest();
    const auto number = getLe32(p);
    KJ_REQUIRE((number == 0) == (name.facetId == 0), "wrong database kind");
    DurablePosition point{image.database.toString().cStr(), getLe64(p + 4), getLe64(p + 12),
      getLe32(p + 20), getLe32(p + 28)};
    auto count = getLe32(p + 24);
    memcpy(point.end.data(), p + 32, point.end.size());
    KJ_REQUIRE(point.pageSize >= 512 && point.pageSize <= 65536 &&
            (point.pageSize & (point.pageSize - 1)) == 0 && (point.through || !count) &&
            (point.frames ? point.openId && count : point.end == decltype(point.end){}),
        "invalid WAL selection boundary");
    return {{kj::mv(ns), kj::mv(object), number}, kj::mv(point), count};
  }

  // Ship bounded batches from the verification read transaction. The
  // node compares each page and the final checksum against its selection.
  void verify(const DurableSnapshot& snapshot, const Selection& selection) {
    KJ_REQUIRE(snapshot.pageCount() == selection.count &&
            snapshot.pageSize() == selection.cursor.pageSize &&
            snapshot.through() == selection.cursor.through,
        "wrong selected image");
    Writer batch;
    uint32_t next = 0;
    auto flush = [&] {
      if (next != 0) {
        confirm(BindingAction::PAGES, batch);
        batch.out.clear();
        next = 0;
      }
    };
    snapshot.pages([&](uint32_t number, kj::ArrayPtr<const kj::byte> page) {
      if (number != next || batch.out.size() + page.size() > 4 + (256u << 10)) flush();
      if (next == 0) batch.u32(number);
      batch.bytes(page);
      next = number + 1;
    });
    flush();
    verified();
  }

  void verified() {
    Writer w;
    confirm(BindingAction::VERIFIED, w);
  }

  void attach(uint64_t openId, const DurableWalPosition& prepared) {
    Writer w;
    w.u64(openId);
    w.u32(prepared.frames);
    if (prepared.frames) w.bytes(kj::arrayPtr(prepared.header.data(), prepared.header.size()));
    confirm(BindingAction::ATTACH, w);
  }

  void deleteFacet(kj::StringPtr name) {
    Writer w;
    w.str(name);
    confirm(BindingAction::DELETE_FACET, w);
  }

  uint64_t beginClear() {
    KJ_REQUIRE(!pendingClear, "another clear is awaiting admission");
    auto ticket = ++shared->nextId;
    KJ_REQUIRE(ticket);
    Writer w;
    w.u64(ticket);
    confirm(BindingAction::BEGIN_CLEAR, w);
    pendingClear = ticket;
    return ticket;
  }

  // A local failure can end the implicit transaction before SQLite ever
  // asks for admission. Once granted, settlement alone decides the write.
  void cancelClear(uint64_t ticket) noexcept {
    if (pendingClear != ticket) return;
    pendingClear = 0;
    if (kj::runCatchingExceptions([&] {
      Writer w;
      w.u8(MSG_BINDING);
      w.u64(id);
      w.u8(static_cast<uint8_t>(BindingAction::CANCEL_CLEAR));
      w.u64(ticket);
      auto request = ++shared->nextId;
      KJ_REQUIRE(request && shared->negotiated() &&
          shared->post({.bytes = w.finish(request), .openId = id}, true));
    }) != kj::none)
      shared->stop();
  }

  void record(const DurablePosition& position) {
    Writer w;
    w.u64(position.openId);
    w.u64(position.through);
    w.u32(position.pageSize);
    w.u32(position.frames);
    w.bytes(kj::arrayPtr(position.end.data(), position.end.size()));
    confirm(BindingAction::RECORD, w);
  }

  class Hold final: public SqliteDatabase::WalReservation {
   public:
    Hold(std::shared_ptr<WriterBinding> binding, const SqliteDatabase::WalProposal& proposal)
        : binding(std::move(binding)),
          attempt(proposal.attempt),
          fields{proposal.pageSize, proposal.previousPageCount, proposal.finalPageCount,
            proposal.firstFrame, proposal.frameCount},
          alarmDue(proposal.alarmDueUnixMs) {}

    void checkLive() override {
      // SQLite has checked its local limit and has not yet made a
      // commit marker replayable. Reserve and check the grant together.
      Writer w;
      identify(w);
      for (auto value: fields) w.u32(value);
      w.u8(alarmDue != kj::none);
      KJ_IF_SOME(due, alarmDue) w.u64(due);
      if (auto ticket = binding->pendingClear) {
        w.u64(ticket);
        binding->confirm(BindingAction::PROPOSE_CLEAR, w);
        binding->pendingClear = 0;
      } else {
        binding->confirm(BindingAction::PROPOSE, w);
      }
      granted = true;
    }

    void settle(SqliteDatabase::WalOutcome outcome) noexcept override {
      if (!granted) return;
      // An uncertain transfer stays on the original node ledger. Never
      // manufacture a rollback after a successful local publication.
      if (kj::runCatchingExceptions([&] {
        // Queue before FRAMES on the same FIFO. No second round trip
        // while the writer holds the Home thread inside SQLite.
        using Outcome = SqliteDatabase::WalOutcome;
        auto action = outcome == Outcome::COMMITTED ? BindingAction::COMMITTED
            : outcome == Outcome::ROLLED_BACK      ? BindingAction::ROLLED_BACK
                                                    : BindingAction::RECOVERY_REQUIRED;
        Writer w;
        w.u8(MSG_BINDING);
        w.u64(binding->id);
        w.u8(static_cast<uint8_t>(action));
        identify(w);
        auto& shared = *binding->shared;
        auto request = ++shared.nextId;
        KJ_REQUIRE(request && shared.negotiated() &&
            shared.post({.bytes = w.finish(request), .openId = binding->id}, true));
      }) != kj::none)
        binding->shared->stop();
    }

   private:
    std::shared_ptr<WriterBinding> binding;
    SqliteDatabase::WalAttempt attempt;
    std::array<uint32_t, 5> fields;
    kj::Maybe<uint64_t> alarmDue;
    bool granted = false;

    void identify(Writer& w) {
      w.u64(attempt.open);
      w.u64(attempt.sequence);
    }
  };

 private:
  std::shared_ptr<Shared> shared;
  uint64_t id;
  uint64_t pendingClear = 0;

  void confirm(BindingAction action, Writer& w) {
    auto reply = shared->exchange(id, action, w.out.asPtr());
    if (reply.size() != 0) {
      shared->stop();
      KJ_FAIL_REQUIRE("unexpected WAL binding payload");
    }
  }
};

}  // namespace

ThreadedWalLog::PreparedOpen::Writer ThreadedWalLog::PreparedOpen::open(
    const DurableStorage& storage,
    kj::StringPtr uniqueKey,
    DurableObjectName name,
    SqliteObserver& observer,
    kj::Timer& timer,
    DurableWalChannel& home,
    uint64_t localOpenStartedNs,
    uint64_t walFrameLimitBytes,
    size_t memoryLimitBytes,
    std::shared_ptr<SqliteProcessMemoryBudget> processBudget) const {
  checkReserved();
  auto image = storage.walImage(uniqueKey, name.storageId, name.facetId);
  KJ_REQUIRE(name.facetId == reservation->facet && reservation->key == image.storageKey.cStr(),
      "foreign WAL preparation");
  reservation->selected = true;
  auto binding = std::make_shared<WriterBinding>(reservation->shared);
  auto selection = binding->select(name, uniqueKey, image);
  KJ_ON_SCOPE_FAILURE(binding->abandon());
  const auto& saved = selection.cursor;
  kj::Maybe<DurableStorage::Reopen> reopen;
  if (selection.count != 0) {
    reopen.emplace(saved, [&](const DurableSnapshot& snapshot) {
      binding->verify(snapshot, selection);
      return true;
    });
  } else {
    // The node must install a fresh, empty slot. An unrelated main
    // file or leftover WAL must never turn it into a local reopen.
    KJ_REQUIRE(!image.directory.exists(image.database) && !image.directory.exists(image.path),
        "nonempty local slot for empty selection");
    binding->verified();
  }
  auto database = storage.open(uniqueKey, name.storageId, observer, name.facetId,
      walFrameLimitBytes, memoryLimitBytes, std::move(processBudget), reopen);
  // No sampling before exclusive recovery. Even the same length can
  // belong to another generation, or end in a different transaction.
  auto position = readDurableWalPosition(image.directory, image.path);
  KJ_REQUIRE(position.frames == saved.frames, "WAL length changed after verified reopen");
  if (position.frames) {
    auto word = [&](uint offset) {
      uint32_t value = 0;
      for (uint i = 0; i < 4; ++i) value = (value << 8) | saved.end[offset + i];
      return value;
    };
    KJ_REQUIRE(position.pageSize == saved.pageSize && position.salt1 == word(0) &&
            position.salt2 == word(4) && position.checksum1 == word(8) &&
            position.checksum2 == word(12),
        "WAL tip changed after verified reopen");
  }
  auto shipper = storage.ship(
      uniqueKey, kj::mv(name), *database, timer, home, position, localOpenStartedNs, trackClose());
  database->setWalAdmission(kj::mv(selection.identity),
      [binding](const SqliteDatabase::WalProposal& proposal) -> SqliteDatabase::WalDecision {
    auto hold = kj::heap<WriterBinding::Hold>(binding, proposal);
    return {proposal.attempt, kj::Own<SqliteDatabase::WalReservation>(kj::mv(hold))};
  });
  auto recorder = [&]() -> kj::Function<void(const DurablePosition&)> {
    return [binding](const DurablePosition& value) { binding->record(value); };
  };
  shipper->startPositions(saved.through, recorder(), recorder());
  shipper->bindFacets([binding](kj::StringPtr child) { binding->deleteFacet(child); },
      [binding]() -> kj::Own<void> {
    auto ticket = binding->beginClear();
    return kj::heap(kj::defer([binding, ticket] { binding->cancelClear(ticket); }));
  });
  binding->attach(shipper->getOpenId(), position);
  return {kj::mv(database), kj::mv(shipper)};
}

struct ThreadedWalLog::Impl {
  Impl(int fd, uint64_t generation, kj::Duration confirmationTimeout)
      : shared(std::make_shared<Shared>(confirmationTimeout)),
        owner([state = shared, descriptor = kj::AutoCloseFd(fd), generation]() mutable {
          KJ_DEFER(state->stop());
          try {
            auto io = kj::setupAsyncIo();
            WalWire wire(*io.lowLevelProvider, descriptor.release());
            Session session(*state, wire, generation);
            session.run().wait(io.waitScope);
          } catch (const kj::Exception& error) {
            KJ_LOG(ERROR, "threaded WAL channel closed", error);
          }
        }) {}

  ~Impl() noexcept(false) {
    shared->stop();
  }

  std::shared_ptr<Shared> shared;
  kj::Thread owner;
};

ThreadedWalLog::ThreadedWalLog(int fd, uint64_t generation, kj::Duration confirmationTimeout)
    : impl(kj::heap<Impl>(fd, generation, confirmationTimeout)) {}
ThreadedWalLog::~ThreadedWalLog() noexcept(false) = default;

bool ThreadedWalLog::ready() const {
  return impl->shared->negotiated();
}

kj::Duration ThreadedWalLog::confirmationTimeout() const {
  return impl->shared->confirmationTimeout;
}

uint64_t ThreadedWalLog::unconfirmedCloseIdentities() const {
  return impl->shared->unconfirmedCloseIdentities.load(std::memory_order_relaxed);
}

kj::Own<ThreadedWalLog::HomeChannel> ThreadedWalLog::attachHome(
    kj::Function<void(uint64_t, CloseReason)> requestClose, kj::Maybe<std::atomic<bool>&> walFull) {
  return kj::heap<Home>(
      impl->shared, kj::mv(requestClose), kj::systemPreciseMonotonicClock(), walFull);
}

kj::Promise<ThreadedWalLog::PreparedOpen> ThreadedWalLog::prepareOpen(
    kj::String storageKey, uint64_t tree, uint facet) {
  auto reservation = std::make_shared<OpenReservation>(impl->shared, storageKey, tree, facet);
  for (;;) {
    auto changed = kj::newPromiseAndCrossThreadFulfiller<void>();
    if (impl->shared->reserveOpen(reservation->key, tree, facet, kj::mv(changed.fulfiller))) {
      reservation->state = OpenReservation::State::RESERVED;
      break;
    }
    co_await changed.promise;
  }
  co_return PreparedOpen(std::move(reservation));
}

}  // namespace workerd::server
