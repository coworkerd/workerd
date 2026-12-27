#include "coworkerd-threaded-wal.c++"

#include <workerd/util/sqlite-metadata.h>

#include <fcntl.h>
#include <sqlite3.h>
#include <sys/socket.h>
#include <sys/stat.h>

#include <kj/test.h>

#include <future>

namespace workerd::server {
namespace {

// This half is the private node protocol, driven one reply at a time by the test.
struct WirePair {
  kj::AsyncIoContext io = kj::setupAsyncIo();
  kj::Own<kj::AsyncIoStream> node;
  kj::Own<WalWire> child;

  explicit WirePair(bool limitSendBuffer = false, kj::Maybe<kj::AutoCloseFd&> external = kj::none) {
    int fds[2];
    KJ_SYSCALL(socketpair(AF_UNIX, SOCK_STREAM, 0, fds));
    if (limitSendBuffer) {
      int sendBuffer = 4096;
      KJ_SYSCALL(setsockopt(fds[0], SOL_SOCKET, SO_SNDBUF, &sendBuffer, sizeof(sendBuffer)));
    }
    KJ_SYSCALL(fcntl(fds[0], F_SETFD, FD_CLOEXEC));
    KJ_IF_SOME(fd, external) {
      fd = kj::AutoCloseFd(fds[0]);
    } else {
      child = kj::heap<WalWire>(*io.lowLevelProvider, fds[0]);
    }
    node = io.lowLevelProvider->wrapSocketFd(fds[1], kj::LowLevelAsyncIoProvider::TAKE_OWNERSHIP);
  }

  kj::Array<kj::byte> receive() {
    kj::byte header[4];
    auto& timer = io.provider->getTimer();
    timer.timeoutAfter(kj::SECONDS, node->read(kj::arrayPtr(header, sizeof(header))))
        .wait(io.waitScope);
    auto body = kj::heapArray<kj::byte>(getLe32(header));
    timer.timeoutAfter(kj::SECONDS, node->read(body.asPtr())).wait(io.waitScope);
    return body;
  }

  kj::Array<kj::byte> receive(uint8_t type, uint64_t openId) {
    auto body = receive();
    KJ_REQUIRE(body.size() >= 9);
    KJ_REQUIRE(body[0] == type, body[0], type);
    KJ_EXPECT(getLe64(body.begin() + 1) == openId);
    return body;
  }

  void reply(kj::Array<kj::byte> bytes) {
    node->write(bytes.asPtr()).wait(io.waitScope);
  }

  template <typename T>
  T wait(kj::Promise<T> promise) {
    return io.provider->getTimer().timeoutAfter(kj::SECONDS, kj::mv(promise)).wait(io.waitScope);
  }

  void ready(uint64_t generation) {
    auto hello = receive();
    KJ_ASSERT(hello.size() == 25 && hello[0] == MSG_HELLO);
    KJ_ASSERT(getLe32(hello.begin() + 13) == THREADED_WAL_REVISION);
    KJ_ASSERT(getLe64(hello.begin() + 17) == generation);
    Writer response;
    response.u8(MSG_READY);
    response.u32(THREADED_WAL_REVISION);
    response.u64(generation);
    reply(response.finish());
  }

  void ack(uint64_t request, uint8_t status = ACK_OK) {
    Writer response;
    response.u8(MSG_ACK);
    response.u64(request);
    response.u8(status);
    reply(response.finish());
  }

  void opened(uint64_t openId, uint8_t status = ACK_OK) {
    Writer response;
    response.u8(MSG_OPENED);
    response.u8(status);
    reply(response.finish(openId));
  }

  void requestClose(uint64_t openId, uint8_t type) {
    Writer response;
    response.u8(type);
    reply(response.finish(openId));
  }

  void askSnapshot(uint64_t id, uint64_t pin, uint32_t first, uint32_t length) {
    Writer message;
    message.u8(MSG_SNAPSHOT);
    message.u64(pin);
    message.u32(first);
    message.u32(length);
    reply(message.finish(id));
  }
  kj::Array<kj::byte> readSnapshot(uint64_t id, uint64_t pin, uint32_t first, uint32_t length) {
    askSnapshot(id, pin, first, length);
    auto response = receive(MSG_SNAPSHOT_REPLY, id);
    KJ_REQUIRE(response.size() >= 26 && getLe64(response.begin() + 9) == pin &&
        getLe32(response.begin() + 17) == first && getLe32(response.begin() + 21) == length);
    return response;
  }
  void checkpoint(uint64_t openId) {
    Writer response;
    response.u8(MSG_CHECKPOINT_ASKED);
    reply(response.finish(openId));
  }

  void expectGiveUp(uint64_t openId, uint64_t request, kj::StringPtr key) {
    auto body = receive(MSG_GAVE_UP, openId);
    Writer expected;
    expected.u8(MSG_GAVE_UP);
    expected.u64(request);
    expected.str(key);
    auto prefix = expected.finish(openId);
    // The monotonic timestamp comes after the request and storage key.
    KJ_REQUIRE(body.size() == prefix.size() - 4 + sizeof(uint64_t));
    KJ_EXPECT(body.first(prefix.size() - 4) == prefix.slice(4));
  }
};

KJ_TEST("threaded WAL routes interleaved home writes and ignores an old open and reply") {
  WirePair link;
  Shared shared(kj::SECONDS);
  auto session = kj::heap<Session>(shared, *link.child, 7);
  auto running = session->run().eagerlyEvaluate(nullptr);
  KJ_ASSERT(!shared.negotiated());
  link.ready(7);
  link.io.waitScope.poll();
  KJ_ASSERT(shared.negotiated());

  auto first = std::make_shared<Inbox>();
  auto second = std::make_shared<Inbox>();
  auto post = [&](uint8_t type, uint64_t openId, const std::shared_ptr<Inbox>& inbox) {
    if (type == MSG_OPEN) {
      KJ_REQUIRE(inbox->tryRegister(openId));
    }
    if (type == MSG_CLOSED) inbox->unregister(openId);
    Writer frame;
    frame.u8(type);
    KJ_REQUIRE(shared.post({.bytes = frame.finish(openId), .openId = openId, .inbox = inbox}, true));
    auto observed = link.receive();
    KJ_ASSERT(observed[0] == type && getLe64(observed.begin() + 1) == openId);
  };
  auto append = [&](uint64_t openId, uint64_t request) {
    auto paf = kj::newPromiseAndCrossThreadFulfiller<uint8_t>();
    Writer frame;
    frame.u8(MSG_FRAMES);
    frame.u64(request);
    KJ_REQUIRE(shared.post({.bytes = frame.finish(openId), .openId = openId,
                            .request = request,
                            .ack = {std::make_shared<AckReceipt>(
                                        kj::systemPreciseMonotonicClock().now() + kj::SECONDS),
                              kj::mv(paf.fulfiller)}}, false));
    auto observed = link.receive();
    KJ_ASSERT(observed[0] == MSG_FRAMES && getLe64(observed.begin() + 1) == openId &&
        getLe64(observed.begin() + 9) == request);
    return kj::mv(paf.promise);
  };
  post(MSG_OPEN, 1, first);
  post(MSG_OPEN, 2, second);
  auto held = append(1, 3);
  auto independent = append(2, 4);
  link.ack(4);
  KJ_EXPECT(link.wait(kj::mv(independent)) == ACK_OK);
  KJ_EXPECT(!held.poll(link.io.waitScope));
  link.ack(3);
  KJ_EXPECT(link.wait(kj::mv(held)) == ACK_OK);

  post(MSG_CLOSED, 1, first);
  post(MSG_OPEN, 5, first);
  auto reopened = append(5, 6);
  link.ack(3);
  link.checkpoint(1);
  link.checkpoint(5);
  auto notice = link.wait(first->next());
  KJ_EXPECT(KJ_ASSERT_NONNULL(notice).openId == 5);
  KJ_EXPECT(!reopened.poll(link.io.waitScope));

  // EOF rejects the remaining write and invalidates readiness.
  link.node = nullptr;
  KJ_EXPECT_THROW_MESSAGE("replicator closed", link.wait(kj::mv(running)));
  session = nullptr;
  KJ_EXPECT(link.wait(kj::mv(reopened)) == ACK_DISCONNECTED);
  KJ_EXPECT(!shared.negotiated());
}

KJ_TEST("threaded WAL reserves a control allowance and returns byte credit on consumption") {
  auto io = kj::setupAsyncIo();
  Mailbox<int> mailbox;
  KJ_EXPECT(mailbox.push(1, QUEUED_RECORD_BYTES, QUEUED_RECORD_BYTES));
  KJ_EXPECT(!mailbox.push(2, 1, QUEUED_RECORD_BYTES));
  KJ_EXPECT(mailbox.push(3, 1, QUEUED_RECORD_BYTES + QUEUED_CONTROL_BYTES));
  KJ_EXPECT(KJ_ASSERT_NONNULL(mailbox.next().wait(io.waitScope)) == 1);
  KJ_EXPECT(mailbox.push(2, QUEUED_RECORD_BYTES - 1, QUEUED_RECORD_BYTES));
  KJ_EXPECT(KJ_ASSERT_NONNULL(mailbox.next().wait(io.waitScope)) == 3);
  KJ_EXPECT(KJ_ASSERT_NONNULL(mailbox.next().wait(io.waitScope)) == 2);
  auto waiting = mailbox.next();
  KJ_EXPECT(!waiting.poll(io.waitScope));
  mailbox.close();
  KJ_EXPECT(waiting.wait(io.waitScope) == kj::none);
  KJ_EXPECT(!mailbox.push(1, 1, QUEUED_RECORD_BYTES));
}

KJ_TEST("threaded WAL rejects readiness for another generation") {
  WirePair link;
  Shared shared(kj::SECONDS);
  Session session(shared, *link.child, 7);
  auto running = session.run().eagerlyEvaluate(nullptr);
  (void)link.receive();
  Writer reply;
  reply.u8(MSG_READY);
  reply.u32(THREADED_WAL_REVISION);
  reply.u64(8);
  link.reply(reply.finish());
  KJ_EXPECT_THROW_MESSAGE("threaded WAL readiness mismatch", link.wait(kj::mv(running)));
  KJ_EXPECT(!shared.negotiated());
}

using CloseReason = ThreadedWalLog::CloseReason;
constexpr auto CONFIRMATION_TIMEOUT = kj::SECONDS;
constexpr auto JUST_BEFORE_TIMEOUT = CONFIRMATION_TIMEOUT - kj::MILLISECONDS;

// Run Session and Home on one loop. Only the watchdog for socket I/O uses real time.
struct HomeSession {
  WirePair link;
  kj::TimerImpl clock{kj::origin<kj::TimePoint>()};
  std::shared_ptr<Shared> shared = std::make_shared<Shared>(CONFIRMATION_TIMEOUT);
  Session session{*shared, *link.child, 7, clock};
  kj::Promise<void> running = session.run().eagerlyEvaluate(nullptr);

  explicit HomeSession(bool limitSendBuffer = false): link(limitSendBuffer) {
    link.ready(7);
    link.io.waitScope.poll();
    KJ_REQUIRE(shared->negotiated());
  }

  kj::Own<DurableWalChannel> attachHome(
      kj::Function<void(uint64_t, CloseReason)> onClose = [](uint64_t, CloseReason) {
        KJ_FAIL_EXPECT("unexpected close request");
      }) {
    return kj::heap<Home>(shared, kj::mv(onClose), clock);
  }

  void advance(kj::Duration duration) {
    clock.advanceTo(clock.now() + duration);
    link.io.waitScope.poll();
  }
};

struct StorageSession {
  static constexpr uint64_t GENERATION = 7;
  static constexpr auto NAMESPACE =
      "coworkerd-do-root-v1-1111111111111111111111111111111111111111111111111111111111111111"_kj;
  static constexpr auto ID = "2222222222222222222222222222222222222222222222222222222222222222"_kj;
  static constexpr auto OTHER =
      "3333333333333333333333333333333333333333333333333333333333333333"_kj;

  kj::AutoCloseFd fd;
  WirePair link{false, fd};
  DurableStorage storage;
  ThreadedWalLog log{fd.release(), GENERATION, CONFIRMATION_TIMEOUT};
  kj::Own<DurableWalChannel> oldHome = log.attachHome([](uint64_t, CloseReason) {});
  kj::Own<DurableWalChannel> nextHome = log.attachHome([](uint64_t, CloseReason) {});

  StorageSession() {
    link.ready(GENERATION);
    link.wait(waitForReady());
  }

  kj::Promise<void> waitForReady() {
    while (!log.ready()) co_await link.io.provider->getTimer().afterDelay(kj::MILLISECONDS);
  }

  kj::Promise<ThreadedWalLog::PreparedOpen> prepare(
      uint64_t tree, uint facet, kj::StringPtr id = ID) {
    auto image = storage.walImage(NAMESPACE, id, facet);
    return log.prepareOpen(kj::mv(image.storageKey), tree, facet);
  }

  struct Connection {
    kj::Own<SqliteDatabase> database;
    kj::Own<DurableLogShipper> shipper;

    void close() {
      shipper = nullptr;
      database = nullptr;
    }
  };

  Connection open(DurableWalChannel& home,
      const ThreadedWalLog::PreparedOpen& prepared,
      uint facet,
      kj::StringPtr id = ID) {
    prepared.checkReserved();
    auto database = storage.open(NAMESPACE, id, SqliteObserver::DEFAULT, facet);
    auto image = storage.walImage(NAMESPACE, id, facet);
    auto position = readDurableWalPosition(image.directory, image.path);
    auto shipper = storage.ship(NAMESPACE,
        {.objectName = kj::str(id), .storageId = kj::str(id), .facetId = facet}, *database,
        link.io.provider->getTimer(), home, position, 0, prepared.trackClose());
    const auto openId = shipper->getOpenId();
    link.receive(MSG_OPEN, openId);
    auto opening = home.waitForOpen(openId, link.io.provider->getTimer());
    link.opened(openId);
    link.wait(kj::mv(opening));
    return {kj::mv(database), kj::mv(shipper)};
  }
};

void expectStorageUnavailable(kj::Function<void()> call) {
  auto result = kj::runCatchingExceptions(call);
  const auto& error = KJ_ASSERT_NONNULL(result);
  KJ_EXPECT(error.getType() == kj::Exception::Type::FAILED);
  KJ_EXPECT(error.getDescription() ==
          "jsg.Error: Durable Object storage is unavailable: the node's replicator is not reachable "
          "(STORAGE_UNAVAILABLE)"_kj,
      error);
}

KJ_TEST("a threaded image reader defers both RECORDs until one idle confirmation timeout") {
  HomeSession test;
  auto home = test.attachHome();
  DurableStorage storage;
  auto db = storage.open(StorageSession::NAMESPACE, StorageSession::ID);
  auto image = storage.walImage(StorageSession::NAMESPACE, StorageSession::ID, 0);
  auto shipper = storage.ship(StorageSession::NAMESPACE,
      {.objectName = kj::str("live"), .storageId = kj::str(StorageSession::ID)}, *db,
      test.clock, *home, readDurableWalPosition(image.directory, image.path), 0);
  auto id = shipper->getOpenId();
  test.link.receive(MSG_OPEN, id);
  test.link.opened(id);
  test.link.wait(home->waitForOpen(id, test.clock));
  uint walRecords = 0, baseRecords = 0;
  using Record = kj::Function<void(const DurablePosition&)>;
  shipper->startPositions(0, Record([&](const DurablePosition& base) {
    ++baseRecords;
    KJ_EXPECT(base.through == 3 && base.frames == 0);
  }), Record([&](const DurablePosition& cursor) {
    ++walRecords;
    KJ_EXPECT(cursor.through == 3 && cursor.frames != 0);
  }));
  auto commit = [&] {
    auto ack = shipper->onCommit();
    auto frames = test.link.receive(MSG_FRAMES, id);
    test.link.ack(getLe64(frames.begin() + 9));
    test.link.wait(kj::mv(ack));
  };
  db->run("CREATE TABLE live (n INTEGER)");
  commit();
  KJ_REQUIRE(test.link.readSnapshot(id, 1, 0, 0)[25] == 0);
  // Cross the default 4 MiB threshold, then confirm another quiet write.
  for (uint i = 0; i < 2; ++i) {
    if (i == 0) db->run("INSERT INTO live VALUES (zeroblob(4300000))");
    else db->run("INSERT INTO live VALUES (1)");
    commit();
    KJ_EXPECT(walRecords == 0 && baseRecords == 0, walRecords, baseRecords);
  }
  test.advance(JUST_BEFORE_TIMEOUT);
  KJ_REQUIRE(test.link.readSnapshot(id, 1, 1, 1)[25] == 0);
  test.advance(JUST_BEFORE_TIMEOUT);
  KJ_EXPECT(walRecords == 0 && baseRecords == 0);
  test.advance(kj::MILLISECONDS);
  KJ_REQUIRE(walRecords == 1 && baseRecords == 1, walRecords, baseRecords);
  test.link.receive(MSG_CHECKPOINT, id);
  KJ_EXPECT(shipper->position().frames == 0);
  KJ_EXPECT(test.link.readSnapshot(id, 1, 1, 1)[25] != 0);
  KJ_REQUIRE(test.link.readSnapshot(id, 2, 0, 0)[25] == 0);
  test.advance(CONFIRMATION_TIMEOUT);
  KJ_EXPECT(test.link.readSnapshot(id, 2, 1, 1)[25] != 0);
  KJ_EXPECT(walRecords == 1 && baseRecords == 1);
}

KJ_TEST("a full snapshot queue fails the batch promptly and keeps the Home usable") {
  auto io = kj::setupAsyncIo();
  kj::TimerImpl clock(kj::origin<kj::TimePoint>());
  auto shared = std::make_shared<Shared>(CONFIRMATION_TIMEOUT);
  shared->ready = true;
  auto inbox = std::make_shared<Inbox>();
  Home home(shared, [](uint64_t, CloseReason) { KJ_FAIL_EXPECT("unexpected close"); },
      clock, kj::none, inbox);
  DurableStorage storage;
  auto db = storage.open(StorageSession::NAMESPACE, StorageSession::ID);
  auto image = storage.walImage(StorageSession::NAMESPACE, StorageSession::ID, 0);
  auto shipper = storage.ship(StorageSession::NAMESPACE,
      {.objectName = kj::str("queue"), .storageId = kj::str(StorageSession::ID)}, *db,
      clock, home, readDurableWalPosition(image.directory, image.path), 0);
  auto id = shipper->getOpenId();
  auto pop = [&] {
    auto entry = io.provider->getTimer().timeoutAfter(kj::SECONDS, shared->commands.next())
                     .wait(io.waitScope);
    return kj::mv(KJ_REQUIRE_NONNULL(entry).bytes);
  };
  KJ_REQUIRE(pop()[4] == MSG_OPEN);
  inbox->push({.type = MSG_OPENED, .status = ACK_OK, .openId = id});
  home.waitForOpen(id, clock).wait(io.waitScope);
  shipper->startPositions(0);
  db->run("CREATE TABLE live(n)");
  auto ask = [&](uint64_t pin, uint32_t page) {
    inbox->push({.type = MSG_SNAPSHOT, .openId = id, .pin = pin, .first = page, .length = page});
    io.waitScope.poll();
  };
  ask(1, 0);
  KJ_REQUIRE(pop()[29] == 0);
  // Leave the consumer paused and charge the queue exactly its batch limit.
  KJ_REQUIRE(shared->commands.push({}, 4u << 20, QUEUED_RECORD_BYTES));
  ask(1, 1);
  KJ_REQUIRE(pop().size() == 0);
  auto failure = pop();
  KJ_REQUIRE(failure.size() == 30 && failure[4] == MSG_SNAPSHOT_REPLY && failure[29] == 1);
  KJ_EXPECT(getLe64(failure.begin() + 13) == 1 && getLe32(failure.begin() + 21) == 1);
  ask(1, 1);
  KJ_EXPECT(pop()[29] == 1);
  ask(2, 0);
  KJ_REQUIRE(pop()[29] == 0);
  inbox->push({.type = MSG_BREAK, .openId = id, .reason = kj::str("retired")});
  ask(2, 1);
  KJ_EXPECT(pop()[29] == 1 && shared->negotiated());
}

KJ_TEST("a live threaded snapshot keeps its pages while WAL writes are confirmed") {
  StorageSession test;
  auto root = test.open(*test.oldHome, test.link.wait(test.prepare(1, 0)), 0);
  auto id = root.shipper->getOpenId();
  root.shipper->startPositions(0);
  auto commit = [&] {
    auto ack = root.shipper->onCommit();
    auto frames = test.link.receive(MSG_FRAMES, id);
    test.link.ack(getLe64(frames.begin() + 9));
    test.link.wait(kj::mv(ack));
  };
  auto read = [&](uint64_t pin, uint32_t first, uint32_t length) {
    return test.link.readSnapshot(id, pin, first, length);
  };
  root.database->run("CREATE TABLE live AS SELECT zeroblob(9000) AS data");
  commit();
  kj::Vector<kj::byte> original;
  root.shipper->snapshot().pages(
      [&](uint32_t, kj::ArrayPtr<const kj::byte> page) { original.addAll(page); });
  auto info = read(1, 0, 0);
  KJ_REQUIRE(info.size() == 42 && info[25] == 0 && getLe64(info.begin() + 26) == 1);
  auto size = getLe32(info.begin() + 34);
  auto count = getLe32(info.begin() + 38);
  KJ_REQUIRE(count > 1 && original.size() == size * count);
  auto head = read(1, 1, 1);
  KJ_EXPECT(head[25] == 0 && head.slice(26) == original.asPtr().first(size));
  root.database->run("UPDATE live SET data = zeroblob(18000)");
  commit();
  auto tail = read(1, 2, count - 1);
  KJ_EXPECT(tail[25] == 0 && tail.slice(26) == original.asPtr().slice(size));

  auto newer = read(2, 0, 0);
  KJ_REQUIRE(newer.size() == 42 && getLe64(newer.begin() + 26) == 2);
  test.link.askSnapshot(id, 1, 1, 0);  // Late release cannot retire a newer transaction.
  root.database->run("UPDATE live SET data = zeroblob(19000)");
  commit();
  KJ_EXPECT(read(2, 1, 1)[25] == 0);
  KJ_EXPECT(read(2, 1, SNAPSHOT_BATCH_BYTES / size + 1)[25] != 0);
  KJ_REQUIRE(read(3, 0, 0)[25] == 0);
  test.link.askSnapshot(id, 3, 1, 0);
  // Order the release before the next request through a real commit.
  root.database->run("DELETE FROM live");
  commit();
  KJ_EXPECT(read(3, 1, 1)[25] != 0);
  KJ_REQUIRE(read(4, 0, 0)[25] == 0);
  root.close();
  test.link.receive(MSG_CLOSED, id);
  test.link.askSnapshot(id, 5, 0, 0);
  auto next = test.open(*test.nextHome, test.link.wait(test.prepare(2, 0)), 0);
  KJ_EXPECT(next.shipper->getOpenId() != id);
}

KJ_TEST("threaded WAL waits before opening for a retained root and facet") {
  StorageSession test;
  auto oldPreparation = test.link.wait(test.prepare(1, 0));
  auto root = test.open(*test.oldHome, oldPreparation, 0);
  auto facet = test.open(*test.oldHome, test.link.wait(test.prepare(1, 1)), 1);
  auto reopening = test.prepare(2, 0).eagerlyEvaluate(nullptr);
  {
    // A canceled preparation never opens SQLite or owns the next tree.
    auto canceled = test.prepare(3, 0);
    KJ_REQUIRE(!canceled.poll(test.link.io.waitScope));
  }

  // An unrelated tree can reserve both of its slots independently.
  auto neighbor = test.link.wait(test.prepare(4, 0, StorageSession::OTHER));
  KJ_REQUIRE(!reopening.poll(test.link.io.waitScope));
  const auto rootId = root.shipper->getOpenId();
  root.close();
  test.link.receive(MSG_CLOSED, rootId);
  auto neighborFacet = test.link.wait(test.prepare(4, 1, StorageSession::OTHER));
  KJ_REQUIRE(
      !reopening.poll(test.link.io.waitScope), "the previous facet still holds this storage");

  const auto facetId = facet.shipper->getOpenId();
  facet.shipper = nullptr;
  auto unrelated = test.open(*test.nextHome, neighbor, 0, StorageSession::OTHER);
  auto unrelatedFacet = test.open(*test.nextHome, neighborFacet, 1, StorageSession::OTHER);
  KJ_REQUIRE(
      !reopening.poll(test.link.io.waitScope), "deregistration does not prove SQLite closed");
  facet.database = nullptr;
  auto prepared = test.link.wait(kj::mv(reopening));
  test.link.receive(MSG_CLOSED, facetId);
  expectStorageUnavailable([&] { oldPreparation.checkReserved(); });
  auto reopened = test.open(*test.nextHome, prepared, 0);
  KJ_EXPECT(reopened.shipper->getOpenId() != rootId);
}

KJ_TEST("a BUSY SQLite close cannot release threaded WAL preparation") {
  StorageSession test;
  auto old = test.open(*test.oldHome, test.link.wait(test.prepare(1, 0)), 0);
  auto reopening = test.prepare(2, 0).eagerlyEvaluate(nullptr);
  KJ_REQUIRE(!reopening.poll(test.link.io.waitScope));
  sqlite3_stmt* statement = nullptr;
  // This fixture bypasses the wrapper's SQL preparation only to keep one
  // untracked dependent handle. No SQL runs after the statement is prepared.
  KJ_REQUIRE(sqlite3_set_authorizer(*old.database, nullptr, nullptr) == SQLITE_OK);
  KJ_REQUIRE(sqlite3_prepare_v2(*old.database, "SELECT 1", -1, &statement, nullptr) == SQLITE_OK);
  KJ_DEFER(if (statement != nullptr) KJ_EXPECT(sqlite3_finalize(statement) == SQLITE_OK));
  {
    KJ_EXPECT_LOG(ERROR, "sqlite database destroyed while dependent objects still exist");
    old.close();
  }

  KJ_EXPECT_THROW_RECOVERABLE_MESSAGE(
      "did not confirm close in this generation", test.link.wait(kj::mv(reopening)));
  KJ_EXPECT(test.log.unconfirmedCloseIdentities() == 1);
  KJ_EXPECT_THROW_RECOVERABLE_MESSAGE(
      "did not confirm close in this generation", test.link.wait(test.prepare(2, 0)));
  auto neighbor = test.open(*test.nextHome,
      test.link.wait(test.prepare(3, 0, StorageSession::OTHER)), 0, StorageSession::OTHER);
  const auto finalized = sqlite3_finalize(std::exchange(statement, nullptr));
  KJ_REQUIRE(finalized == SQLITE_OK);
  KJ_EXPECT_THROW_RECOVERABLE_MESSAGE(
      "did not confirm close in this generation", test.link.wait(test.prepare(4, 0)));
}

KJ_TEST("a reset failure after SQLite closed still confirms final close") {
  StorageSession test;
  auto old = test.open(*test.oldHome, test.link.wait(test.prepare(1, 0)), 0);
  auto reopen = test.prepare(2, 0).eagerlyEvaluate(nullptr);
  auto id = old.shipper->getOpenId();
  auto image = test.storage.walImage(StorageSession::NAMESPACE, StorageSession::ID, 0);
  // Force the unlink in reset() to fail after the old SQLite handle closes.
  image.directory.remove(
      kj::Path({kj::str(StorageSession::NAMESPACE), kj::str(StorageSession::ID, ".sqlite")}));
  KJ_EXPECT_THROW_RECOVERABLE_MESSAGE("path to remove doesn't exist", old.database->reset());
  KJ_EXPECT(!reopen.poll(test.link.io.waitScope));
  old.close();
  test.link.receive(MSG_CLOSED, id);
  auto next = test.open(*test.nextHome, test.link.wait(kj::mv(reopen)), 0);
  KJ_EXPECT(test.log.unconfirmedCloseIdentities() == 0);
}

KJ_TEST("dropping a reserved WAL preparation allows the same identity to reopen") {
  StorageSession test;
  {
    auto abandoned = test.link.wait(test.prepare(1, 0));
    abandoned.checkReserved();
  }
  auto reopened = test.open(*test.nextHome, test.link.wait(test.prepare(2, 0)), 0);
}

// The peer disconnect is reported on the WAL owner thread.
class ExpectedDisconnect final: public kj::ExceptionCallback {
 public:
  explicit ExpectedDisconnect(std::atomic<bool>& seen): seen(seen) {}

  void logMessage(kj::LogSeverity severity,
      const char* file,
      int line,
      int depth,
      kj::String&& message) override {
    if (severity == kj::LogSeverity::ERROR && message.contains("threaded WAL channel closed"_kj)) {
      seen = true;
      return;
    }
    ExceptionCallback::logMessage(severity, file, line, depth, kj::mv(message));
  }

  kj::Function<void(kj::Function<void()>)> getThreadInitializer() override {
    return [next = ExceptionCallback::getThreadInitializer(), &seen = seen](
               kj::Function<void()> run) mutable {
      next([&] {
        ExpectedDisconnect expected(seen);
        run();
      });
    };
  }

 private:
  std::atomic<bool>& seen;
};

KJ_TEST("writer binding rejects an incompatible node before opening storage") {
  WirePair link;
  Shared shared(kj::SECONDS);
  Session session(shared, *link.child, 7);
  auto running = session.run().eagerlyEvaluate(nullptr);
  auto hello = link.receive();
  KJ_REQUIRE(hello.size() == 25 && hello[0] == MSG_HELLO &&
      getLe32(hello.begin() + 13) == THREADED_WAL_REVISION);
  Writer reply;
  reply.u8(MSG_READY);
  reply.u32(THREADED_WAL_REVISION - 1);
  reply.u64(7);
  link.reply(reply.finish());
  KJ_EXPECT_THROW_MESSAGE("WAL binding version mismatch", link.wait(kj::mv(running)));
  KJ_EXPECT(!shared.negotiated());
}

KJ_TEST("writer binding times out a silent proposal and ignores its late grant") {
  Shared shared(kj::MILLISECONDS);
  shared.ready = true;
  auto propose = [&] { shared.exchange(19, BindingAction::PROPOSE, nullptr); };
  expectStorageUnavailable(propose);
  KJ_REQUIRE(!shared.negotiated());
  Writer reply;
  reply.u8(MSG_BINDING_REPLY);
  reply.u64(19);
  reply.u8(uint8_t(BindingAction::PROPOSE));
  reply.u8(ACK_OK);
  auto late = reply.finish(shared.nextId.load());
  KJ_EXPECT_THROW_MESSAGE("unknown WAL binding request", shared.answer(late.slice(4)));
  expectStorageUnavailable(propose);
}

enum class BindingCase {
  WRITE, REFUSE, DISCONNECT, CHECKPOINT, PINNED_CHECKPOINT, REOPEN, REOPEN_IDLE, CANCEL, EXPIRE, COALESCED,
  REFUSE_ON_ACK, REFUSE_IDLE, FAIL_WAL_STAT, CLEAR, ALARM
};

// Run the production SQLite open on its own thread. The test owns the
// opposite end of the inherited socket and decides each exchange.
void exerciseBinding(BindingCase test, std::atomic<bool>& disconnected) {
  using Action = BindingAction;
  bool reopen = test == BindingCase::REOPEN || test == BindingCase::REOPEN_IDLE ||
      test == BindingCase::CLEAR || test == BindingCase::ALARM;
  bool failsCheckpoint = test == BindingCase::REFUSE_ON_ACK || test == BindingCase::REFUSE_IDLE ||
      test == BindingCase::FAIL_WAL_STAT;
  kj::AutoCloseFd fd;
  WirePair link(false, fd);
  ExpectedDisconnect expected(disconnected);
  auto done = kj::newPromiseAndCrossThreadFulfiller<void>();
  auto prefix = kj::newPromiseAndCrossThreadFulfiller<DurablePosition>();
  DurableStorage storage;
  auto wal = storage.walImage(StorageSession::NAMESPACE, StorageSession::ID, 0);
  std::promise<void> consumed;
  using Cause = SqlExecutionBudget::Cause;
  std::atomic<Cause> canceled = Cause::NONE;
  kj::Thread thread([test, reopen, failsCheckpoint, &storage, &canceled, &consumed, fd = kj::mv(fd),
                        finished = kj::mv(done.fulfiller),
                        recorded = kj::mv(prefix.fulfiller)]() mutable {
    try {
      auto io = kj::setupAsyncIo();
      auto& timer = io.provider->getTimer();
      ThreadedWalLog log(fd.release(), StorageSession::GENERATION, CONFIRMATION_TIMEOUT);
      auto ready = [&]() -> kj::Promise<void> {
        while (!log.ready()) co_await timer.afterDelay(kj::MILLISECONDS);
      };
      timer.timeoutAfter(kj::SECONDS, ready()).wait(io.waitScope);
      auto drain = kj::newPromiseAndFulfiller<uint64_t>();
      auto home = log.attachHome([&](uint64_t id, CloseReason reason) {
        KJ_REQUIRE(failsCheckpoint);
        KJ_REQUIRE(reason == CloseReason::DRAIN);
        drain.fulfiller->fulfill(kj::mv(id));
      });
      auto image = storage.walImage(StorageSession::NAMESPACE, StorageSession::ID, 0);
      if (reopen) {
        auto previous = storage.open(StorageSession::NAMESPACE, StorageSession::ID);
        previous->run("PRAGMA journal_mode = WAL");
        KJ_REQUIRE(sqlite3_db_config(*previous, SQLITE_DBCONFIG_NO_CKPT_ON_CLOSE, 1, nullptr) ==
            SQLITE_OK);
        previous->run("CREATE TABLE retained(value)");
        DurableImage original(*previous, image.database.toString().cStr(), 23, 1, previous.get());
        auto cursor = original.position();
        KJ_REQUIRE(cursor.frames == 2);
        previous->run("INSERT INTO retained VALUES(99)");
        KJ_REQUIRE(readDurableWalPosition(image.directory, image.path).frames == 3);
        recorded->fulfill(kj::mv(cursor));
      }
      auto prepared = log.prepareOpen(kj::mv(image.storageKey), 11, 0).wait(io.waitScope);
      auto open = [&](const ThreadedWalLog::PreparedOpen& reservation) {
        return reservation.open(storage, StorageSession::NAMESPACE,
            {.objectName = kj::str("one"), .storageId = kj::str(StorageSession::ID)},
            SqliteObserver::DEFAULT, timer, *home, 0, 1 << 20, kj::maxValue, {});
      };
      if (test == BindingCase::COALESCED) {
        auto second = prepared;
        KJ_EXPECT_THROW_MESSAGE("QUOTA_EXCEEDED", open(prepared));
        expectStorageUnavailable([&] { open(second); });
        KJ_REQUIRE(log.ready());
        finished->fulfill();
        return;
      }
      auto writer = open(prepared);
      auto& db = *writer.database;
      auto& logWriter = *writer.shipper;
      home->waitForOpen(logWriter.getOpenId(), timer).wait(io.waitScope);
      const uint64_t through = reopen ? 1 : 0;
      KJ_REQUIRE(db.hasWalAdmission() && logWriter.position().through == through);
      if (through) {
        KJ_REQUIRE(logWriter.position().frames == 2 && db.run("SELECT * FROM retained").isDone());
      }
      if (test == BindingCase::CLEAR || test == BindingCase::ALARM) {
        if (test == BindingCase::CLEAR) {
          logWriter.deleteFacet("Cold/leaf");
          auto cancelled = logWriter.beginClear();
          cancelled = nullptr;  // Refused locally before asking SQLite to write.
        }
        auto guard = logWriter.beginClear();
        db.run("BEGIN");
        db.clearInTransaction();
        SqliteMetadata metadata(db);
        if (test == BindingCase::ALARM) metadata.setAlarm(kj::UNIX_EPOCH + 1234 * kj::MILLISECONDS, false);
        db.run("COMMIT");
        KJ_REQUIRE(db.run("SELECT 1 FROM sqlite_schema WHERE name = 'retained'").isDone());
        KJ_REQUIRE(logWriter.position().through == 2);
        logWriter.onCommit().wait(io.waitScope);
        finished->fulfill();
        return;
      }
      if (test == BindingCase::REOPEN_IDLE) {
        logWriter.onCheckpointAsked();
        auto base = logWriter.position();
        KJ_REQUIRE(base.frames == 0 && base.through == 1);
        KJ_REQUIRE(consumed.get_future().wait_for(std::chrono::seconds(1)) == std::future_status::ready);
        finished->fulfill();
        return;
      }
      if (test == BindingCase::CANCEL || test == BindingCase::EXPIRE) {
        auto& limit = *db.getWalTransactionLimit();
        auto budget = std::make_shared<SqlExecutionBudget>(1000000, [&] { return canceled.load(); });
        limit.begin(budget);
        KJ_DEFER(limit.abandon(db));
        db.run("BEGIN");
        db.run("CREATE TABLE first_write(id)");
        limit.checkDeadline();
        auto failure = kj::runCatchingExceptions([&] { db.run("COMMIT"); });
        KJ_REQUIRE(failure != kj::none && sqlite3_get_autocommit(db) && limit.isRefusingWrites());
        KJ_REQUIRE(budget->getCause() == canceled.load() && budget->getCause() != Cause::NONE);
        limit.end(db, true);
        KJ_REQUIRE(db.run("SELECT 1 FROM sqlite_schema WHERE name = 'first_write'").isDone());
        KJ_REQUIRE(logWriter.position().through == 0);
        logWriter.onCommit().wait(io.waitScope);
        logWriter.reportAlarm(kj::none);
        KJ_REQUIRE(consumed.get_future().wait_for(std::chrono::seconds(1)) == std::future_status::ready);
        finished->fulfill();
        return;
      }
      auto failure = kj::runCatchingExceptions([&] { db.run("CREATE TABLE first_write(id)"); });
      bool exists = !db.run("SELECT 1 FROM sqlite_schema WHERE name = 'first_write'").isDone();
      if (test == BindingCase::REFUSE || test == BindingCase::DISCONNECT) {
        KJ_REQUIRE(failure != kj::none && !exists && logWriter.position().through == 0,
            "refused first change reached SQLite");
        if (test == BindingCase::DISCONNECT) {
          expectStorageUnavailable([&] {
            kj::throwRecoverableException(kj::mv(KJ_REQUIRE_NONNULL(failure)));
          });
          KJ_REQUIRE(!log.ready());
        } else {
          KJ_REQUIRE(log.ready());
          db.run("CREATE TABLE first_write(id)");
          logWriter.onCommit().wait(io.waitScope);
          KJ_REQUIRE(logWriter.position().through == 1);
        }
      } else {
        KJ_IF_SOME(error, failure) kj::throwRecoverableException(kj::mv(error));
        KJ_REQUIRE(exists && logWriter.position().through == through + 1);
        auto saved = logWriter.position();
        KJ_REQUIRE(saved.frames != 0);
        if (test == BindingCase::REFUSE_ON_ACK) logWriter.onCheckpointAsked();
        logWriter.onCommit().wait(io.waitScope);
        if (failsCheckpoint) {
          if (test == BindingCase::REFUSE_IDLE) logWriter.reportAlarm(kj::none);
          auto closed = timer.timeoutAfter(kj::SECONDS, kj::mv(drain.promise)).wait(io.waitScope);
          KJ_REQUIRE(closed == logWriter.getOpenId() && log.ready());
          KJ_REQUIRE(db.needsWalRecovery());
          KJ_EXPECT_THROW_MESSAGE("WAL recovery required", logWriter.position());
          KJ_EXPECT_THROW_MESSAGE("WAL recovery required", db.run("INSERT INTO first_write VALUES(1)"));

          auto other = log.attachHome([](uint64_t, CloseReason) { KJ_FAIL_EXPECT("other closed"); });
          auto neighbor = storage.walImage(StorageSession::NAMESPACE, StorageSession::OTHER, 0);
          auto next = log.prepareOpen(kj::mv(neighbor.storageKey), 12, 0).wait(io.waitScope);
          auto unrelated = next.open(storage, StorageSession::NAMESPACE,
              {.objectName = kj::str("two"), .storageId = kj::str(StorageSession::OTHER)},
              SqliteObserver::DEFAULT, timer, *other, 0, 1 << 20, kj::maxValue, {});
          other->waitForOpen(unrelated.shipper->getOpenId(), timer).wait(io.waitScope);
          unrelated.database->run("CREATE TABLE unaffected(id)");
          unrelated.shipper->onCommit().wait(io.waitScope);
          KJ_REQUIRE(unrelated.shipper->position().through == 1);
        }
        if (test == BindingCase::CHECKPOINT || test == BindingCase::PINNED_CHECKPOINT) {
          logWriter.onCheckpointAsked();
          if (test == BindingCase::PINNED_CHECKPOINT) {
            KJ_REQUIRE(logWriter.position().frames == 2);
            // This message orders the peer's release after the fold attempt.
            logWriter.reportAlarm(kj::none);
            auto untilFolded = [&]() -> kj::Promise<void> {
              while (logWriter.position().frames != 0) {
                co_await timer.afterDelay(kj::MILLISECONDS);
              }
            };
            timer.timeoutAfter(kj::SECONDS, untilFolded()).wait(io.waitScope);
          }
          auto base = logWriter.position();
          KJ_REQUIRE(base.frames == 0 && base.through == 1);
          KJ_REQUIRE(consumed.get_future().wait_for(std::chrono::seconds(1)) == std::future_status::ready);
        }
      }
      finished->fulfill();
    } catch (...) {
      finished->reject(kj::getCaughtExceptionAsKj());
    }
  });
  link.ready(StorageSession::GENERATION);
  DurablePosition point{"", 0, 0, 4096, 0};
  if (reopen) {
    point = link.wait(kj::mv(prefix.promise));
  }
  uint64_t binding = 0;
  uint64_t last = 0;
  auto request = [&](Action action) {
    auto input = link.receive();
    KJ_REQUIRE(
        input.size() >= 18 && input[0] == MSG_BINDING && input[17] == static_cast<uint8_t>(action),
        "wrong binding action");
    auto id = getLe64(input.begin() + 1);
    if (binding == 0) binding = getLe64(input.begin() + 9);
    KJ_REQUIRE(binding && getLe64(input.begin() + 9) == binding && id > last);
    last = id;
    return input;
  };
  auto answer = [&](Action action, uint8_t status = ACK_OK) {
    Writer w;
    w.u8(MSG_BINDING_REPLY);
    w.u64(binding);
    w.u8(static_cast<uint8_t>(action));
    w.u8(status);
    if (action == Action::SELECT) {
      w.bytes(StorageSession::OTHER.asBytes());
      w.bytes(StorageSession::ID.asBytes());
      w.u32(0);
      w.u64(point.openId);
      w.u64(point.through);
      w.u32(point.pageSize);
      w.u32(point.through ? 2 : 0);
      w.u32(point.frames);
      w.bytes(kj::arrayPtr(point.end.data(), point.end.size()));
    }
    link.reply(w.finish(last));
  };

  request(Action::SELECT);
  if (test == BindingCase::COALESCED) {
    answer(Action::SELECT, ACK_QUOTA);
    link.wait(kj::mv(done.promise));
    return;
  }
  answer(Action::SELECT);
  if (point.through) {
    auto pages = request(Action::PAGES);
    KJ_REQUIRE(pages.size() == 22 + 2 * 4096 && getLe32(pages.begin() + 18) == 1);
    KJ_REQUIRE(memcmp(pages.begin() + 22, "SQLite format 3", 16) == 0);
    answer(Action::PAGES);
  }
  request(Action::VERIFIED);
  answer(Action::VERIFIED);
  auto open = link.receive();
  KJ_REQUIRE(open.size() >= 9 && open[0] == MSG_OPEN);
  auto openId = getLe64(open.begin() + 1);
  // Two file sizes and two timing fields follow the prepared frame count.
  constexpr size_t tail = sizeof(uint32_t) + 4 * sizeof(uint64_t);
  KJ_REQUIRE(open.size() >= tail && getLe32(open.end() - tail) == point.frames);
  link.opened(openId);
  auto attached = request(Action::ATTACH);
  KJ_REQUIRE(attached.size() == (point.frames ? 62 : 30) &&
      getLe64(attached.begin() + 18) == openId && getLe32(attached.begin() + 26) == point.frames);
  answer(Action::ATTACH);
  if (test == BindingCase::REOPEN_IDLE) {
    auto file = wal.directory.openFile(wal.path);
    auto base = request(Action::RECORD);
    KJ_REQUIRE(base.size() == 58 && getLe64(base.begin() + 18) == openId &&
        getLe64(base.begin() + 26) == 1 && !getLe32(base.begin() + 38));
    KJ_EXPECT(file->stat().size == 32 + 2 * (4096 + 24));
    answer(Action::RECORD);
    link.receive(MSG_CHECKPOINT, openId);
    KJ_EXPECT(file->stat().size == 0);
    consumed.set_value();
    link.wait(kj::mv(done.promise));
    return;
  }
  constexpr size_t stride = 4096 + 24;
  auto verifySuffix = [&](kj::ArrayPtr<const kj::byte> frames,
                          kj::ArrayPtr<const kj::byte> published, uint32_t count) {
    KJ_REQUIRE(published.size() == 32 + (point.frames + count) * stride);
    // Skip the identity, generation, salts and page size. The first
    // delivery after reopening includes the header but no retained frame.
    Writer identity;
    identity.str("one/0"_kj);
    identity.str("one"_kj);
    identity.str(StorageSession::ID);
    identity.u32(0);
    identity.u32(0);
    identity.str(""_kj);
    auto first = 17 + identity.out.size() + 8 + 3 * 4;
    auto flag = first + 3 * 4 + 3 * 8;
    KJ_REQUIRE(frames.size() == flag + 1 + 32 + count * stride);
    KJ_EXPECT(getLe32(frames.begin() + first) == point.frames + 1);
    KJ_EXPECT(getLe32(frames.begin() + first + 4) == count);
    KJ_EXPECT(getLe32(frames.begin() + first + 8) == 1);
    KJ_EXPECT(frames[flag] == 1);
    KJ_EXPECT(frames.slice(flag + 1, flag + 33) == published.first(32));
    KJ_EXPECT(frames.slice(flag + 33) == published.slice(32 + point.frames * stride));
  };
  if (test == BindingCase::CLEAR) {
    auto removal = request(Action::DELETE_FACET);
    KJ_REQUIRE(removal.size() == 29 && removal[18] == 9 && removal[19] == 0 &&
        removal.slice(20) == "Cold/leaf"_kj.asBytes());
    answer(Action::DELETE_FACET);
    auto refused = request(Action::BEGIN_CLEAR);
    KJ_REQUIRE(refused.size() == 26);
    answer(Action::BEGIN_CLEAR);
    auto cancel = request(Action::CANCEL_CLEAR);
    KJ_REQUIRE(cancel.slice(18) == refused.slice(18));
  }
  if (test == BindingCase::CLEAR || test == BindingCase::ALARM) {
    auto begin = request(Action::BEGIN_CLEAR);
    KJ_REQUIRE(begin.size() == 26 && getLe64(begin.begin() + 18));
    answer(Action::BEGIN_CLEAR);
    auto offer = request(Action::PROPOSE_CLEAR);
    if (test == BindingCase::ALARM) {
      KJ_REQUIRE(offer.size() == 71 && offer[54] == 1 && getLe64(offer.begin() + 55) == 1234);
    } else {
      KJ_REQUIRE(offer.size() == 63 && !offer[54]);
    }
    KJ_REQUIRE(offer.slice(offer.size() - 8) == begin.slice(18));
    KJ_REQUIRE(getLe32(offer.begin() + 46) == point.frames + 1);
    const auto count = getLe32(offer.begin() + 50);
    KJ_REQUIRE(count > 0);
    answer(Action::PROPOSE_CLEAR);
    auto settlement = request(Action::COMMITTED);
    KJ_REQUIRE(settlement.slice(18) == offer.slice(18, 34));
    auto frames = link.receive(MSG_FRAMES, openId);
    auto walBytes = wal.directory.openFile(wal.path)->readAllBytes();
    verifySuffix(frames, walBytes, count);
    link.ack(getLe64(frames.begin() + 9));
    link.wait(kj::mv(done.promise));
    return;
  }
  auto offer = request(Action::PROPOSE);
  // SQLite creates the main header when entering WAL mode.
  KJ_REQUIRE(offer.size() == 55 && !offer[54] && getLe64(offer.begin() + 26) == 1 &&
      getLe32(offer.begin() + 34) == 4096 &&
      getLe32(offer.begin() + 38) == (point.through ? 2 : 1) &&
      getLe32(offer.begin() + 42) == (point.through ? 3 : 2) &&
      getLe32(offer.begin() + 46) == point.frames + 1 && getLe32(offer.begin() + 50) == 2);
  // SQLite is blocked in PROPOSE. An earlier uncommitted frame may be
  // on disk, but the final frame's commit-size word must not be there.
  KJ_IF_SOME(before, wal.directory.tryOpenFile(wal.path)) {
    auto marker = 32 + (uint64_t(point.frames) + 1) * (4096 + 24) + 4;
    KJ_EXPECT(before->stat().size <= marker, "WAL commit marker preceded the grant");
  }
  if (test == BindingCase::DISCONNECT) {
    link.node = nullptr;
  } else if (test == BindingCase::REFUSE) {
    answer(Action::PROPOSE, ACK_QUOTA);
    auto retry = request(Action::PROPOSE);
    KJ_REQUIRE(retry.size() == offer.size() && getLe64(retry.begin() + 26) == 2);
    answer(Action::PROPOSE);
    auto committed = request(Action::COMMITTED);
    KJ_REQUIRE(committed.slice(18) == retry.slice(18, 34));
    auto frames = link.receive(MSG_FRAMES, openId);
    KJ_REQUIRE(frames.size() >= 17 + 32 + 2 * (4096 + 24));
    link.ack(getLe64(frames.begin() + 9));
  } else if (test == BindingCase::CANCEL || test == BindingCase::EXPIRE) {
    canceled = test == BindingCase::CANCEL ? Cause::DISCONNECTED : Cause::WALL;
    answer(Action::PROPOSE);
    auto rollback = request(Action::ROLLED_BACK);
    KJ_REQUIRE(rollback.size() == 34 && rollback.slice(18) == offer.slice(18, 34));
    // A later message on this same FIFO proves no FRAMES was sent.
    link.receive(MSG_ALARM, openId);
    consumed.set_value();
  } else {
    answer(Action::PROPOSE);
    auto settlement = request(Action::COMMITTED);
    KJ_REQUIRE(settlement.size() == 34 && settlement.slice(18) == offer.slice(18, 34));
    // Deliberately send no reply. SQLite must return and the shipper
    // must deliver the corresponding commit on the same connection.
    auto frames = link.receive(MSG_FRAMES, openId);
    auto file = wal.directory.openFile(wal.path);
    auto published = file->readAllBytes();
    verifySuffix(frames, published, 2);
    // Fail the first lookup in walBytes(), before either RECORD. Keep
    // SQLite's open file intact and restore its name before close.
    kj::Path saved({"displaced-wal"});
    if (test == BindingCase::FAIL_WAL_STAT) {
      wal.directory.transfer(saved, kj::WriteMode::CREATE, wal.path, kj::TransferMode::MOVE);
      wal.directory.openSubdir(wal.path, kj::WriteMode::CREATE);
    }
    if (test == BindingCase::PINNED_CHECKPOINT) {
      KJ_REQUIRE(link.readSnapshot(openId, 1, 0, 0)[25] == 0);
    }
    link.ack(getLe64(frames.begin() + 9));
    if (failsCheckpoint) {
      if (test == BindingCase::REFUSE_IDLE) {
        link.receive(MSG_ALARM, openId);
        link.checkpoint(openId);
      }
      if (test != BindingCase::FAIL_WAL_STAT) {
        auto cursor = request(Action::RECORD);
        KJ_REQUIRE(getLe32(cursor.begin() + 38) == 2);
        if (test == BindingCase::REFUSE_IDLE) {
          answer(Action::RECORD);
          auto base = request(Action::RECORD);
          KJ_REQUIRE(getLe32(base.begin() + 38) == 0);
        }
        answer(Action::RECORD, ACK_QUOTA);
      }
      binding = 0;
      request(Action::SELECT);
      if (test == BindingCase::FAIL_WAL_STAT) {
        wal.directory.remove(wal.path);
        wal.directory.transfer(wal.path, kj::WriteMode::CREATE, saved, kj::TransferMode::MOVE);
      }
      KJ_EXPECT((file->readAllBytes().asPtr() == published.asPtr()));
      answer(Action::SELECT);
      request(Action::VERIFIED);
      answer(Action::VERIFIED);
      auto second = link.receive();
      KJ_REQUIRE(second.size() >= 9 && second[0] == MSG_OPEN);
      auto other = getLe64(second.begin() + 1);
      KJ_REQUIRE(other != openId);
      link.opened(other);
      request(Action::ATTACH);
      answer(Action::ATTACH);
      request(Action::PROPOSE);
      answer(Action::PROPOSE);
      request(Action::COMMITTED);
      auto delivery = link.receive(MSG_FRAMES, other);
      KJ_REQUIRE(delivery.size() > 17);
      link.ack(getLe64(delivery.begin() + 9));
    }
    if (test == BindingCase::PINNED_CHECKPOINT) {
      // The wire is FIFO. No RECORD may precede the alarm, then the
      // release alone must produce exactly the WAL and base RECORDs.
      link.receive(MSG_ALARM, openId);
      link.askSnapshot(openId, 1, 1, 0);
    }
    if (test == BindingCase::CHECKPOINT || test == BindingCase::PINNED_CHECKPOINT) {
      auto cursor = request(Action::RECORD);
      KJ_REQUIRE(cursor.size() == 58 && getLe64(cursor.begin() + 18) == openId &&
          getLe64(cursor.begin() + 26) == 1 && getLe32(cursor.begin() + 34) == 4096 &&
          getLe32(cursor.begin() + 38) == 2);
      // The complete salt and rolling checksum belong to frame two.
      KJ_EXPECT(cursor.slice(42) == published.slice(32 + stride + 8, 32 + stride + 24));
      answer(Action::RECORD);
      auto base = request(Action::RECORD);
      KJ_REQUIRE(base.size() == cursor.size() && cursor.slice(18, 38) == base.slice(18, 38) &&
          !getLe32(base.begin() + 38) && !getLe64(base.begin() + 42) &&
          !getLe64(base.begin() + 50));
      // The node has not made the zero-frame record durable yet.
      KJ_EXPECT((file->readAllBytes().asPtr() == published.asPtr()));
      answer(Action::RECORD);
      link.receive(MSG_CHECKPOINT, openId);
      KJ_EXPECT(file->stat().size == 0);
      consumed.set_value();
    }
  }
  link.wait(kj::mv(done.promise));
}

void runBinding(BindingCase test) {
  std::atomic<bool> disconnected = false;
  // done signals the SQLite result. Join the writer and its WAL owner
  // before checking a disconnect that can be logged during teardown.
  exerciseBinding(test, disconnected);
  KJ_EXPECT(disconnected.load() == (test == BindingCase::DISCONNECT));
}

KJ_TEST("writer binding admits the first SQLite change before any commit frame") {
  runBinding(BindingCase::WRITE);
}
KJ_TEST("writer binding reports storage unavailable to a second waiter after failed selection") {
  runBinding(BindingCase::COALESCED);
}
KJ_TEST("writer binding refuses publication at the last live check") {
  runBinding(BindingCase::REFUSE);
}
KJ_TEST("writer binding loss during the live check rolls back the first write") {
  runBinding(BindingCase::DISCONNECT);
}
KJ_TEST("writer binding rolls back a grant received after client cancellation") {
  runBinding(BindingCase::CANCEL);
}
KJ_TEST("writer binding rolls back a grant received after the SQL deadline") {
  runBinding(BindingCase::EXPIRE);
}
KJ_TEST("writer binding preserves a successful ACK when recording its WAL tip fails") {
  runBinding(BindingCase::REFUSE_ON_ACK);
}
KJ_TEST("writer binding isolates a refused idle base record from another Home") {
  runBinding(BindingCase::REFUSE_IDLE);
}
KJ_TEST("writer binding retires SQLite if measuring the WAL fails before checkpoint") {
  runBinding(BindingCase::FAIL_WAL_STAT);
}
KJ_TEST("writer binding records both checkpoint boundaries before WAL reuse") {
  runBinding(BindingCase::CHECKPOINT);
}
KJ_TEST("writer binding sends no RECORD until the live snapshot is released") {
  runBinding(BindingCase::PINNED_CHECKPOINT);
}
KJ_TEST("writer binding checkpoints a verified prefix before the first new write") {
  runBinding(BindingCase::REOPEN_IDLE);
}
KJ_TEST("bound facet deletion and guarded clear keep the exact name, ticket and position") {
  runBinding(BindingCase::CLEAR);
}
KJ_TEST("writer binding sends the alarm time before granting a replayable commit") {
  runBinding(BindingCase::ALARM);
}
KJ_TEST("writer binding clips the tail and delivers from the verified prefix") {
  runBinding(BindingCase::REOPEN);
}

KJ_TEST("threaded WAL open failures preserve the tenant storage error") {
  std::atomic<bool> sawDisconnect = false;
  {
    ExpectedDisconnect expected(sawDisconnect);
    StorageSession test;
    auto old = test.open(*test.oldHome, test.link.wait(test.prepare(1, 0)), 0);
    auto prepared = test.link.wait(test.prepare(3, 0, StorageSession::OTHER));
    auto reopening = test.prepare(2, 0).eagerlyEvaluate(nullptr);
    KJ_REQUIRE(!reopening.poll(test.link.io.waitScope));

    test.link.node = nullptr;
    expectStorageUnavailable([&] { test.link.wait(kj::mv(reopening)); });
    expectStorageUnavailable([&] { prepared.checkReserved(); });
  }
  KJ_EXPECT(sawDisconnect.load());
}

class BeforeClosedChannel final: public DurableWalChannel {
 public:
  explicit BeforeClosedChannel(DurableWalChannel& inner): inner(inner) {}
  kj::Maybe<kj::Function<void()>> beforeClosed;

  bool enabled() const override {
    return inner.enabled();
  }
  uint64_t nextRequest() override {
    return inner.nextRequest();
  }
  uint64_t registerShipper(DurableLogShipper& shipper) override {
    return inner.registerShipper(shipper);
  }
  void unregisterShipper(DurableLogShipper& shipper) override {
    inner.unregisterShipper(shipper);
  }
  kj::Promise<void> waitForOpen(uint64_t id, kj::Timer& timer) override {
    return inner.waitForOpen(id, timer);
  }
  void send(uint64_t id, kj::Array<kj::byte> message) override {
    if (message[4] == MSG_CLOSED) {
      KJ_IF_SOME(check, beforeClosed) check();
    }
    inner.send(id, kj::mv(message));
  }
  kj::Promise<void> sendFrames(DurableLogShipper& shipper,
      kj::Array<kj::byte> message,
      uint64_t request,
      kj::Timer& timer) override {
    return inner.sendFrames(shipper, kj::mv(message), request, timer);
  }

 private:
  DurableWalChannel& inner;
};

KJ_TEST("threaded WAL queues CLOSED before waking a replacement on another home") {
  StorageSession test;
  BeforeClosedChannel closing(*test.oldHome);
  auto old = test.open(closing, test.link.wait(test.prepare(1, 0)), 0);
  const auto id = old.shipper->getOpenId();

  struct Waiter {
    const kj::Executor& executor;
    kj::Timer& timer;
    kj::Own<kj::PromiseFulfiller<void>> quit;
    bool prepared = false;
    kj::Promise<ThreadedWalLog::PreparedOpen> opening = nullptr;
  };
  auto started = kj::newPromiseAndCrossThreadFulfiller<Waiter*>();
  kj::Thread home([&test, ready = kj::mv(started.fulfiller)]() mutable {
    auto io = kj::setupAsyncIo();
    auto stop = kj::newPromiseAndFulfiller<void>();
    Waiter waiter{kj::getCurrentThreadExecutor(), io.provider->getTimer(), kj::mv(stop.fulfiller)};
    waiter.opening = test.prepare(2, 0)
                         .then([&waiter](auto prepared) {
      waiter.prepared = true;
      return prepared;
    }).eagerlyEvaluate(nullptr);
    KJ_EXPECT(!waiter.opening.poll(io.waitScope));
    ready->fulfill(&waiter);
    stop.promise.wait(io.waitScope);
  });
  auto& waiter = *test.link.wait(kj::mv(started.promise));
  KJ_DEFER({
    closing.beforeClosed = kj::none;
    waiter.executor.executeSync([&] { waiter.quit->fulfill(); });
  });
  closing.beforeClosed = [&] {
    // Run the other home's queued work while CLOSED is held before enqueue.
    // An independent scan drains the scanner queue after any early wakeup.
    const auto prepared = waiter.executor.executeSync([&]() -> kj::Promise<bool> {
      co_await kj::evalLast([] {});
      auto barrier = co_await waiter.timer.timeoutAfter(
          kj::SECONDS, test.prepare(3, 0, StorageSession::OTHER));
      co_await kj::evalLast([] {});
      co_return waiter.prepared;
    });
    KJ_EXPECT(!prepared, "CLOSED must be queued before the replacement is prepared");
  };
  old.close();
  auto prepared = waiter.executor.executeSync(
      [&] { return waiter.timer.timeoutAfter(kj::SECONDS, kj::mv(waiter.opening)); });
  test.link.receive(MSG_CLOSED, id);
  auto reopened = test.open(*test.nextHome, prepared, 0);
}

struct TestRoot {
  kj::Own<kj::Directory> directory = kj::newInMemoryDirectory(kj::nullClock());
  SqliteDatabase::Vfs vfs{*directory};
  SqliteDatabase db{vfs, kj::Path({"root.db"}), kj::WriteMode::CREATE | kj::WriteMode::MODIFY};
  DurableLogShipper shipper;

  TestRoot(HomeSession& test, DurableWalChannel& home, kj::StringPtr name)
      : shipper(*directory,
            kj::Path({"root.db-wal"}),
            kj::Path({"root.db"}),
            {.objectName = kj::str(name), .storageId = kj::str(name)},
            db,
            test.clock,
            home) {
    test.link.receive(MSG_OPEN, id());
  }

  uint64_t id() const {
    return shipper.getOpenId();
  }
};

void acceptOpen(HomeSession& test, DurableWalChannel& home, const TestRoot& root) {
  auto opening = home.waitForOpen(root.id(), test.clock);
  test.link.opened(root.id());
  test.link.wait(kj::mv(opening));
}

kj::Promise<void> sendFrames(
    HomeSession& test, DurableWalChannel& home, TestRoot& root, uint64_t request) {
  // Call Home directly so dropping its return value drops the caller's only branch.
  // The fake peer needs only the type, open ID and request ID to acknowledge a record.
  Writer frame;
  frame.u8(MSG_FRAMES);
  frame.u64(request);
  auto answer = home.sendFrames(root.shipper, frame.finish(root.id()), request, test.clock);
  auto observed = test.link.receive(MSG_FRAMES, root.id());
  KJ_REQUIRE(observed.size() == 17 && getLe64(observed.begin() + 9) == request);
  return answer;
}

KJ_TEST("a full threaded WAL home inbox leaves another home ready and drains in order") {
  HomeSession test;
  auto paused = std::make_shared<Inbox>(1);
  const auto heldId = ++test.shared->nextId;
  KJ_REQUIRE(paused->tryRegister(heldId));
  Writer open;
  open.u8(MSG_OPEN);
  KJ_REQUIRE(
      test.shared->post({.bytes = open.finish(heldId), .openId = heldId, .inbox = paused}, true));
  test.link.receive(MSG_OPEN, heldId);

  auto closed = kj::newPromiseAndFulfiller<uint64_t>();
  auto ready = test.attachHome([&](uint64_t id, CloseReason reason) {
    KJ_EXPECT(reason == CloseReason::DRAIN);
    closed.fulfiller->fulfill(kj::mv(id));
  });
  TestRoot other(test, *ready, "namespace/ready/epoch"_kj);
  acceptOpen(test, *ready, other);

  auto tellSeal = [&](uint32_t salt, uint32_t frame) {
    Writer seal;
    seal.u8(MSG_SEALED);
    seal.u32(salt);
    seal.u32(0);
    seal.u32(frame);
    test.link.reply(seal.finish(heldId));
  };
  auto tellBreak = [&](kj::StringPtr reason) {
    Writer broken;
    broken.u8(MSG_BREAK);
    broken.str(reason);
    test.link.reply(broken.finish(heldId));
  };
  test.link.opened(heldId, ACK_QUOTA);
  tellSeal(1, 12);
  test.link.checkpoint(heldId);
  const std::string heldReason(1024, 'x');
  tellBreak(heldReason.c_str());
  test.link.requestClose(heldId, MSG_CLOSE_ASKED);
  tellSeal(2, 20);
  test.link.requestClose(heldId, MSG_CLOSE_FOR_CODE_UPDATE);
  test.link.requestClose(heldId, MSG_CLOSE_BROKEN);

  // Every kind now has a pending slot. Repeated advisory traffic still fits,
  // and a fresh open cannot claim another slot on the paused home.
  test.link.askSnapshot(heldId, 2, 1, 1);
  test.link.askSnapshot(heldId, 1, 1, 0);
  tellSeal(2, 18);
  tellBreak("a second report"_kj);
  for (auto i KJ_UNUSED: kj::zeroTo(16)) {
    test.link.checkpoint(heldId);
  }
  const auto freshId = ++test.shared->nextId;
  KJ_EXPECT(!paused->tryRegister(freshId));

  KJ_REQUIRE(other.db.run("PRAGMA journal_mode = WAL").getText(0) == "wal"_kj);
  other.db.run("CREATE TABLE entries (value INTEGER)");
  other.db.run("INSERT INTO entries VALUES (42)");
  auto confirmation = other.shipper.onCommit();
  auto frames = test.link.receive(MSG_FRAMES, other.id());
  KJ_REQUIRE(frames.size() > 17);
  KJ_EXPECT(other.shipper.hasPendingWrites());
  KJ_EXPECT(!confirmation.poll(test.link.io.waitScope));
  test.link.ack(getLe64(frames.begin() + 9));
  test.link.wait(kj::mv(confirmation));
  KJ_EXPECT(!other.shipper.hasPendingWrites());
  KJ_EXPECT(other.db.run("SELECT value FROM entries").getInt(0) == 42);
  test.link.requestClose(other.id(), MSG_CLOSE_ASKED);
  KJ_EXPECT(test.link.wait(kj::mv(closed.promise)) == other.id());
  KJ_REQUIRE(test.shared->negotiated());

  auto take = [&](uint8_t type) {
    auto next = test.link.wait(paused->next());
    auto notice = kj::mv(KJ_ASSERT_NONNULL(next));
    KJ_EXPECT(notice.type == type, notice.type, type);
    KJ_EXPECT(notice.openId == heldId);
    return notice;
  };
  KJ_EXPECT(take(MSG_OPENED).status == ACK_QUOTA);
  take(MSG_CHECKPOINT_ASKED);
  const auto broken = take(MSG_BREAK);
  KJ_EXPECT(broken.reason == kj::StringPtr(heldReason.c_str()).first(MAX_BREAK_REASON_BYTES));
  take(MSG_CLOSE_ASKED);
  auto seal = take(MSG_SEALED);
  KJ_EXPECT(seal.salt1 == 2 && seal.upToFrame == 20);
  take(MSG_CLOSE_FOR_CODE_UPDATE);
  take(MSG_CLOSE_BROKEN);
  auto read = take(MSG_SNAPSHOT);
  KJ_EXPECT(read.pin == 2 && read.first == 1 && read.length == 1);
  auto noMore = paused->next();
  KJ_EXPECT(!noMore.poll(test.link.io.waitScope));

  // Retiring the local shipper discards queued and late notices for its ID.
  noMore = nullptr;
  paused->push({.type = MSG_CLOSE_ASKED, .openId = heldId});
  paused->unregister(heldId);
  paused->push({.type = MSG_CLOSE_FOR_CODE_UPDATE, .openId = heldId});
  KJ_EXPECT(paused->tryRegister(freshId));
  paused->push({.type = MSG_OPENED, .openId = freshId});
  auto fresh = test.link.wait(paused->next());
  KJ_EXPECT(KJ_ASSERT_NONNULL(fresh).openId == freshId);
}

KJ_TEST("threaded WAL Home publishes its registration limit and closes its inbox") {
  HomeSession test;
  std::atomic<bool> full{false};
  auto inbox = std::make_shared<Inbox>(1);
  auto home = kj::heap<Home>(test.shared, [](uint64_t, CloseReason) {}, test.clock, full, inbox);
  KJ_EXPECT(!full.load());
  KJ_EXPECT(!home->hasRegistrations());
  uint64_t openId;
  {
    TestRoot root(test, *home, "namespace/capacity/epoch"_kj);
    openId = root.id();
    acceptOpen(test, *home, root);
    KJ_EXPECT(full.load());
    KJ_EXPECT(home->hasRegistrations());
    auto refusal = kj::runCatchingExceptions(
        [&] { TestRoot rejected(test, *home, "namespace/refused/epoch"_kj); });
    const auto& error = KJ_ASSERT_NONNULL(refusal);
    KJ_EXPECT(error.getType() == kj::Exception::Type::OVERLOADED);
    KJ_EXPECT(error.getDescription() == HOME_CAPACITY_REFUSAL);
    KJ_EXPECT(error.getDetail(ThreadedWalLog::HOME_CAPACITY_DETAIL) != kj::none);
  }
  test.link.receive(MSG_CLOSED, openId);
  KJ_EXPECT(!full.load());
  KJ_EXPECT(!home->hasRegistrations());
  home = nullptr;
  KJ_EXPECT(full.load());
  KJ_EXPECT(test.link.wait(inbox->next()) == kj::none);
  KJ_EXPECT(test.shared->negotiated());
}

KJ_TEST("a shipper refused at Home capacity leaves no WAL hook on the database it was given") {
  HomeSession test;
  std::atomic<bool> full{false};
  auto inbox = std::make_shared<Inbox>(1);
  auto home = kj::heap<Home>(test.shared, [](uint64_t, CloseReason) {}, test.clock, full, inbox);
  uint64_t openId;
  {
    TestRoot root(test, *home, "namespace/capacity/epoch"_kj);
    openId = root.id();
    acceptOpen(test, *home, root);

    auto directory = kj::newInMemoryDirectory(kj::nullClock());
    SqliteDatabase::Vfs vfs(*directory);
    SqliteDatabase kept(vfs, kj::Path({"kept.db"}), kj::WriteMode::CREATE | kj::WriteMode::MODIFY);
    kept.run("CREATE TABLE t(id INTEGER)");
    // The database's own hook counts its commits.
    int commits = 0;
    auto count = [](void* arg, sqlite3*, const char*, int) {
      ++*static_cast<int*>(arg);
      return SQLITE_OK;
    };
    sqlite3_wal_hook(kept, count, &commits);
    auto refusal = kj::runCatchingExceptions([&] {
      DurableLogShipper rejected(*directory, kj::Path({"kept.db-wal"}), kj::Path({"kept.db"}),
          {.objectName = kj::str("namespace/refused/epoch"), .storageId = kj::str("refused")}, kept,
          test.clock, *home);
    });
    KJ_EXPECT(KJ_ASSERT_NONNULL(refusal).getDescription() == HOME_CAPACITY_REFUSAL);
    // Reinstalling the hook returns the previous context: still the
    // database's own, not the rejected shipper.
    KJ_EXPECT(sqlite3_wal_hook(kept, count, &commits) == &commits);
    kept.run("INSERT INTO t VALUES(1)");
    KJ_EXPECT(commits == 1);
    KJ_EXPECT(kept.run("SELECT count(*) FROM t").getInt(0) == 1);
  }
  test.link.receive(MSG_CLOSED, openId);
  home = nullptr;
  KJ_EXPECT(test.link.wait(inbox->next()) == kj::none);
}

KJ_TEST("threaded WAL Home returns capacity across more opens than its slot limit") {
  HomeSession test;
  auto home = test.attachHome();
  for (auto i KJ_UNUSED: kj::zeroTo(HOME_OPEN_LIMIT + 1)) {
    uint64_t openId;
    {
      TestRoot root(test, *home, "namespace/retired/epoch"_kj);
      openId = root.id();
      acceptOpen(test, *home, root);
    }
    test.link.receive(MSG_CLOSED, openId);
  }
  KJ_EXPECT(test.shared->negotiated());
}

KJ_TEST("threaded WAL home gives up a pending write at its deadline after caller cancellation") {
  HomeSession test;
  auto home = test.attachHome();
  TestRoot root(test, *home, "namespace/canceled/epoch"_kj);
  acceptOpen(test, *home, root);

  const auto request = home->nextRequest();
  {
    auto caller = sendFrames(test, *home, root, request);
    KJ_EXPECT(!caller.poll(test.link.io.waitScope));
  }
  test.advance(JUST_BEFORE_TIMEOUT);
  root.shipper.reportAlarm(kj::none);
  test.link.receive(MSG_ALARM, root.id());

  test.advance(kj::MILLISECONDS);
  test.link.expectGiveUp(root.id(), request, root.shipper.getKey());
  root.shipper.reportAlarm(kj::none);
  test.link.receive(MSG_ALARM, root.id());
}

KJ_TEST("threaded WAL starts confirmation after synchronous work with a stale home timer") {
  HomeSession test;
  kj::TimerImpl precise{test.clock.now()};
  Home home(test.shared, [](uint64_t, CloseReason) { KJ_FAIL_EXPECT("unexpected close request"); },
      precise);
  TestRoot root(test, home, "namespace/after-sql/epoch"_kj);
  acceptOpen(test, home, root);

  // Model a turn that ran SQLite without polling the event port.
  const auto synchronousTime = 30 * kj::SECONDS;
  precise.advanceTo(precise.now() + synchronousTime);
  const auto request = home.nextRequest();
  auto caller = sendFrames(test, home, root, request);
  test.advance(synchronousTime + JUST_BEFORE_TIMEOUT);
  KJ_EXPECT(!caller.poll(test.link.io.waitScope));
  test.link.ack(request);
  test.link.wait(kj::mv(caller));
}

KJ_TEST("threaded WAL decides at session receipt even if the Home timer runs first") {
  HomeSession test;
  for (auto status: {ACK_OK, ACK_QUOTA}) {
    // Keep the Home's cross-thread wake pending until after its timer fires.
    // The socket session continues reading while another database blocks the Home.
    kj::TimerImpl home{test.clock.now()};
    auto receipt = std::make_shared<AckReceipt>(home.now() + CONFIRMATION_TIMEOUT);
    auto delivery = kj::newPromiseAndCrossThreadFulfiller<uint8_t>();
    const auto request = ++test.shared->nextId;
    Writer frame;
    frame.u8(MSG_FRAMES);
    frame.u64(request);
    KJ_REQUIRE(test.shared->post({.bytes = frame.finish(1), .openId = 1, .request = request,
        .ack = {receipt, kj::mv(delivery.fulfiller)}}, false));
    test.link.receive(MSG_FRAMES, 1);
    auto answer = receipt->wait(home, kj::NEVER_DONE);
    test.advance(JUST_BEFORE_TIMEOUT);
    test.link.ack(request, status);
    KJ_REQUIRE(test.link.wait(kj::mv(delivery.promise)) == status);
    home.advanceTo(home.now() + 2 * CONFIRMATION_TIMEOUT);
    KJ_EXPECT(test.link.wait(kj::mv(answer)) == status);
  }
}

KJ_TEST("a node timeout leaves the next root on the same Home usable") {
  HomeSession test;
  auto home = test.attachHome();
  TestRoot first(test, *home, "blue/one/epoch"_kj);
  TestRoot second(test, *home, "red/two/epoch"_kj);
  acceptOpen(test, *home, first);
  acceptOpen(test, *home, second);

  // The node's deadline elapsed first. The transaction may be on
  // disk. Do not report a definite refusal or queue another give-up.
  auto request = home->nextRequest();
  auto caller = sendFrames(test, *home, first, request);
  test.link.ack(request, 255);
  KJ_EXPECT_THROW_MESSAGE("the node did not confirm the write", test.link.wait(kj::mv(caller)));

  auto next = home->nextRequest();
  auto other = sendFrames(test, *home, second, next);
  test.link.ack(request, 255);
  // OPENED follows the duplicate refusal on the same inbound stream.
  // The second request must still be waiting once the session reads it.
  TestRoot barrier(test, *home, "green/three/epoch"_kj);
  acceptOpen(test, *home, barrier);
  KJ_REQUIRE(!other.poll(test.link.io.waitScope));
  test.link.ack(next);
  test.link.wait(kj::mv(other));
}

KJ_TEST("threaded WAL rejects a late ACK before the Home timer catches up") {
  HomeSession test;
  auto home = test.attachHome();
  TestRoot root(test, *home, "namespace/stalled/epoch"_kj);
  acceptOpen(test, *home, root);

  kj::TimerImpl stalled{test.clock.now()};
  const auto request = home->nextRequest();
  Writer frame;
  frame.u8(MSG_FRAMES);
  frame.u64(request);
  auto caller = home->sendFrames(root.shipper, frame.finish(root.id()), request, stalled);
  test.link.receive(MSG_FRAMES, root.id());
  test.advance(CONFIRMATION_TIMEOUT);
  test.link.ack(request);
  KJ_EXPECT_THROW_MESSAGE("the node did not confirm the write", test.link.wait(kj::mv(caller)));
  root.shipper.reportAlarm(kj::none);
  test.link.receive(MSG_ALARM, root.id());
}

KJ_TEST("threaded WAL home suppresses a timed-out give-up when the session receives a late ACK") {
  HomeSession test(true);
  auto close = kj::newPromiseAndFulfiller<void>();
  auto home = test.attachHome([&](uint64_t, CloseReason) { close.fulfiller->fulfill(); });
  TestRoot root(test, *home, "namespace/late-ack/epoch"_kj);
  acceptOpen(test, *home, root);

  const auto request = home->nextRequest();
  auto caller = sendFrames(test, *home, root, request);
  test.advance(JUST_BEFORE_TIMEOUT);
  // Put a larger record ahead of the give-up so the writer cannot reach it while the peer
  // leaves that record unread. The reader remains free to consume the incoming ACK.
  KJ_REQUIRE(root.db.run("PRAGMA journal_mode = WAL").getText(0) == "wal"_kj);
  root.db.run("CREATE TABLE entries (data BLOB)");
  root.db.run("INSERT INTO entries VALUES (zeroblob(262144));");
  auto bulkConfirmation = root.shipper.onCommit();
  test.advance(kj::MILLISECONDS);
  KJ_EXPECT_THROW_MESSAGE("the node did not confirm the write", test.link.wait(kj::mv(caller)));
  test.link.ack(request);
  // On the same inbound stream, this notification follows the ACK that removed the request.
  test.link.requestClose(root.id(), MSG_CLOSE_ASKED);
  test.link.wait(kj::mv(close.promise));

  root.shipper.reportAlarm(kj::none);
  auto bulk = test.link.receive(MSG_FRAMES, root.id());
  KJ_REQUIRE(bulk.size() > 262144);
  test.link.receive(MSG_ALARM, root.id());
  test.link.ack(getLe64(bulk.begin() + 9));
  test.link.wait(kj::mv(bulkConfirmation));
}

KJ_TEST("threaded WAL home refuses frames at capacity and sends an unconditional give-up") {
  HomeSession test;
  auto home = test.attachHome();
  TestRoot root(test, *home, "namespace/full/epoch"_kj);
  acceptOpen(test, *home, root);

  // The mailbox's byte accounting is covered above. Simulate an occupied data allowance
  // without allocating and transferring 72 MiB, and keep the real control allowance available.
  Writer marker;
  marker.u8(MSG_ALARM);
  KJ_REQUIRE(test.shared->commands.push({.bytes = marker.finish(root.id()), .openId = root.id()},
      QUEUED_RECORD_BYTES, QUEUED_RECORD_BYTES));
  KJ_REQUIRE(root.db.run("PRAGMA journal_mode = WAL").getText(0) == "wal"_kj);
  root.db.run("CREATE TABLE entries (data BLOB)");
  auto refused = root.shipper.onCommit();
  KJ_EXPECT(!root.shipper.hasPendingWrites());
  KJ_EXPECT_THROW_MESSAGE("STORAGE_UNAVAILABLE", test.link.wait(kj::mv(refused)));

  test.link.receive(MSG_ALARM, root.id());
  // OPEN consumed the first ID. The refused commit consumed the next, without sending FRAMES.
  test.link.expectGiveUp(root.id(), root.id() + 1, root.shipper.getKey());
  TestRoot fresh(test, *home, "namespace/fresh/epoch"_kj);
  acceptOpen(test, *home, fresh);
}

KJ_TEST("threaded WAL home distinguishes open denial from its confirmation deadline") {
  HomeSession test;
  auto home = test.attachHome();
  TestRoot denied(test, *home, "namespace/denied/epoch"_kj);
  TestRoot unanswered(test, *home, "namespace/unanswered/epoch"_kj);
  auto denial = home->waitForOpen(denied.id(), test.clock);
  auto timeout = home->waitForOpen(unanswered.id(), test.clock);
  KJ_EXPECT(!denial.poll(test.link.io.waitScope));

  test.link.opened(denied.id(), ACK_QUOTA);
  KJ_EXPECT_THROW_MESSAGE("QUOTA_EXCEEDED", test.link.wait(kj::mv(denial)));
  test.advance(JUST_BEFORE_TIMEOUT);
  KJ_EXPECT(!timeout.poll(test.link.io.waitScope));
  test.advance(kj::MILLISECONDS);
  KJ_EXPECT(timeout.poll(test.link.io.waitScope));
  KJ_EXPECT_THROW_MESSAGE("STORAGE_UNAVAILABLE", test.link.wait(kj::mv(timeout)));
}

KJ_TEST("threaded WAL home delivers each close reason to the intended root") {
  HomeSession test;
  struct Notice {
    uint64_t id;
    CloseReason reason;
  };
  kj::Vector<Notice> notices;
  auto delivered = kj::newPromiseAndFulfiller<void>();
  auto home = test.attachHome([&](uint64_t id, CloseReason reason) {
    notices.add(Notice{id, reason});
    if (notices.size() == 3) delivered.fulfiller->fulfill();
  });
  auto otherHome = test.attachHome();
  TestRoot first(test, *home, "namespace/first/epoch"_kj);
  TestRoot second(test, *home, "namespace/second/epoch"_kj);
  TestRoot other(test, *otherHome, "namespace/other-home/epoch"_kj);
  acceptOpen(test, *home, first);
  acceptOpen(test, *home, second);
  acceptOpen(test, *otherHome, other);

  test.link.requestClose(second.id(), MSG_CLOSE_ASKED);
  test.link.requestClose(first.id(), MSG_CLOSE_FOR_CODE_UPDATE);
  test.link.requestClose(second.id(), MSG_CLOSE_BROKEN);
  test.link.wait(kj::mv(delivered.promise));
  test.link.io.waitScope.poll();
  KJ_REQUIRE(notices.size() == 3);
  KJ_EXPECT(notices[0].id == second.id() && notices[0].reason == CloseReason::DRAIN);
  KJ_EXPECT(notices[1].id == first.id() && notices[1].reason == CloseReason::CODE_UPDATED);
  KJ_EXPECT(notices[2].id == second.id() && notices[2].reason == CloseReason::BROKEN);
}

}  // namespace
}  // namespace workerd::server
