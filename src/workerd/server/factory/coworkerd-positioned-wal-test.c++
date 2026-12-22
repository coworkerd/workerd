// Copyright 2026 The Coworkerd Authors
// Licensed under the Apache 2.0 license found in the LICENSE file or at:
//     https://opensource.org/licenses/Apache-2.0

#include "coworkerd-durable-test-storage.h"
#include "coworkerd-wal-wire.h"

#include <sqlite3.h>

#include <kj/test.h>

#include <sys/wait.h>
#include <unistd.h>

#include <cstdlib>
#include <vector>

namespace workerd::server {
namespace {

struct Metering {
  Metering() {
    installSqliteCustomAllocator();
  }
};
static Metering metering;

class Budget final: public SqliteProcessMemoryBudget {
 public:
  size_t held = 0;
  bool balanced = true;
  bool resizeSqliteMemory(size_t oldBytes, size_t newBytes, bool) noexcept override {
    if (held != oldBytes) balanced = false;
    held = newBytes;
    return true;
  }
};

class Channel final: public DurableWalChannel {
 public:
  uint64_t sent = 0;
  uint checkpoints = 0;
  kj::Array<kj::byte> message;
  kj::Own<kj::PromiseFulfiller<void>> pending;
  bool enabled() const override {
    return true;
  }
  uint64_t nextRequest() override {
    return sent + 1;
  }
  uint64_t registerShipper(DurableLogShipper&) override {
    return 23;
  }
  void unregisterShipper(DurableLogShipper&) override {}
  void send(uint64_t, kj::Array<kj::byte> message) override {
    if (message[4] == wal::MSG_CHECKPOINT) ++checkpoints;
  }
  kj::Promise<void> sendFrames(
      DurableLogShipper&, kj::Array<kj::byte> message, uint64_t request, kj::Timer&) override {
    KJ_REQUIRE(message.size() > 4096 && request == sent + 1);
    this->message = kj::mv(message);
    sent = request;
    auto pair = kj::newPromiseAndFulfiller<void>();
    pending = kj::mv(pair.fulfiller);
    return kj::mv(pair.promise);
  }
};

constexpr auto KEY =
    "coworkerd-do-root-v1-0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"_kj;
constexpr auto ID = "fedcba9876543210fedcba9876543210fedcba9876543210fedcba9876543210"_kj;

struct Fixture {
  kj::AsyncIoContext io = kj::setupAsyncIo();
  DurableStorage storage;
  Channel channel;
  std::shared_ptr<Budget> budget = std::make_shared<Budget>();
  kj::Own<SqliteDatabase> db =
      storage.open(KEY, ID, SqliteObserver::DEFAULT, 0, 0, kj::maxValue, budget);
  kj::Own<DurableLogShipper> log = openLog({});

  kj::Own<DurableLogShipper> openLog(DurableWalPosition prepared) {
    return storage.ship(KEY,
        {.objectName = kj::str("object"), .storageId = kj::str(ID)},
        *db,
        io.provider->getTimer(),
        channel,
        prepared,
        0);
  }

  void reopen(DurableWalPosition prepared) {
    log = nullptr;
    db = nullptr;
    db = storage.open(KEY, ID, SqliteObserver::DEFAULT, 0, 0, kj::maxValue, budget);
    log = openLog(prepared);
  }

  void start(bool reuse) {
    if (reuse) {
      log->startPositions(0, kj::Function<void(const DurablePosition&)>([](auto&) {}));
    } else {
      log->startPositions(0);
    }
  }

  void ship(uint64_t request) {
    auto wait = log->onCommit();
    KJ_REQUIRE(channel.sent == request);
    KJ_REQUIRE(!wait.poll(io.waitScope));
    log->onAcked(request);
    channel.pending->fulfill();
    wait.wait(io.waitScope);
  }
};

using Bytes = std::vector<kj::byte>;
Bytes pages(const DurableSnapshot& snapshot) {
  Bytes result;
  snapshot.pages([&](uint32_t, kj::ArrayPtr<const kj::byte> bytes) {
    result.insert(result.end(), bytes.begin(), bytes.end());
  });
  return result;
}

KJ_TEST("a checkpoint at the snapshot tip cannot hide the next WAL delivery") {
  Fixture f;
  f.log->startPositions(0);
  f.db->run("CREATE TABLE t(x)");
  f.ship(1);
  {
    auto view = f.log->snapshot();
    f.log->onCheckpointAsked();
    KJ_EXPECT(view.through() == 1);
    KJ_EXPECT(f.channel.checkpoints == 0);
  }
  f.db->run("INSERT INTO t VALUES (42)");
  f.ship(2);
  KJ_EXPECT(f.channel.checkpoints == 1);
  f.db->run("INSERT INTO t VALUES (43)");
  f.ship(3);
}

KJ_TEST("the resident WAL pin leaves room for SQL in the same SQLite account") {
  DurableStorage storage;
  auto writer = storage.open(KEY, ID, SqliteObserver::DEFAULT, 0, 0, 1024 * 1024);
  writer->run("PRAGMA journal_mode=WAL");
  writer->run("PRAGMA page_count");
  auto before = writer->getSqliteMemoryBytes();
  DurableImage image(*writer, "object", 1, 0, writer.get());
  auto pinned = writer->getSqliteMemoryBytes();
  // Four 64 KiB reservations per held object, including the writer.
  KJ_EXPECT(pinned > before && pinned <= 256 * 1024, before, pinned);
  KJ_EXPECT(writer->run("SELECT length(hex(zeroblob(250000)))").getInt(0) == 500000);
}

KJ_TEST("snapshot and checkpoint readers charge and release the writer's SQLite account") {
  for (bool reuse: {false, true}) {
    Fixture f;
    f.start(reuse);
    f.db->run("CREATE TABLE t(x)");
    // Exceed the pager's initial cache allocation so that fetching pages
    // also exercises the custom allocator.
    f.db->run("INSERT INTO t VALUES (zeroblob(262144))");
    f.ship(1);
    auto baseline = f.db->getSqliteMemoryBytes();
    {
      auto view = f.log->snapshot();
      auto opened = f.db->getSqliteMemoryBytes();
      KJ_EXPECT(opened > baseline);
      KJ_EXPECT(!pages(view).empty());
      KJ_EXPECT(f.db->getSqliteMemoryBytes() > opened);
    }
    KJ_EXPECT(f.db->getSqliteMemoryBytes() == baseline);
    {
      auto stream = f.log->snapshot();
      stream.limitCacheForStreaming();
      auto opened = f.db->getSqliteMemoryBytes();
      KJ_EXPECT(opened > baseline);
      KJ_REQUIRE(stream.pageCount() > 32);
      for (uint32_t page = 1; page <= stream.pageCount(); ++page) {
        stream.readPages(page, 1, [](uint32_t, kj::ArrayPtr<const kj::byte>) {});
        // Allow pager bookkeeping, but never retain the scanned 256 KiB.
        KJ_EXPECT(f.db->getSqliteMemoryBytes() <= opened + 4 * stream.pageSize());
      }
    }
    KJ_EXPECT(f.db->getSqliteMemoryBytes() == baseline);
    if (reuse) {
      KJ_REQUIRE(f.log->onRecorded(f.log->position()));
    }
    f.log->onCheckpointAsked();
    KJ_EXPECT(f.channel.checkpoints == 1);
    auto retained = f.log->snapshot();
    KJ_REQUIRE(retained.pageCount() > 1);
    KJ_EXPECT_THROW_MESSAGE("snapshot reader closed",
        retained.pages([&](uint32_t, kj::ArrayPtr<const kj::byte>) { f.db->close(); }));
    KJ_EXPECT_THROW_MESSAGE("snapshot reader closed", pages(retained));
    KJ_EXPECT(f.db->getSqliteMemoryBytes() == 0);
    KJ_EXPECT(f.budget->balanced && f.budget->held == 0);
  }
}

KJ_TEST("neither a previous acknowledgment nor a partial shipment covers a missing commit") {
  for (bool partial: {false, true}) {
    Fixture f;
    f.db->run("CREATE TABLE t(x)");
    f.ship(1);
    auto wal = f.storage.walImage(KEY, ID, 0);
    auto file = wal.directory.openFile(wal.path, kj::WriteMode::MODIFY);
    if (partial) f.db->run("INSERT INTO t VALUES (1)");
    auto previous = file->stat().size;
    f.db->run("INSERT INTO t VALUES (2)");
    KJ_REQUIRE(file->stat().size > previous);
    file->truncate(previous);
    KJ_EXPECT_THROW_MESSAGE("short published WAL", f.log->onCommit().wait(f.io.waitScope));
    KJ_EXPECT(f.channel.sent == 1);
  }
}

// Decode the actual threaded wire payload, including the variable-length identity.
void expectDelivery(kj::ArrayPtr<const kj::byte> message,
    kj::ArrayPtr<const kj::byte> walBytes,
    uint32_t pageSize,
    uint32_t first,
    uint32_t count) {
  auto take = [&](size_t size) {
    KJ_REQUIRE(message.size() >= size);
    auto bytes = message.first(size);
    message = message.slice(size);
    return bytes;
  };
  auto field = [&] { return wal::getLe32(take(4).begin()); };
  auto skipString = [&] {
    auto length = take(2);
    take(length[0] | uint(length[1]) << 8);
  };
  auto length = field();
  KJ_REQUIRE(length == message.size());
  KJ_REQUIRE(take(1)[0] == wal::MSG_FRAMES);
  take(16);  // Open and request IDs.
  skipString();
  skipString();
  skipString();
  take(8);  // Facet and parent.
  skipString();
  take(16);  // Generation and salts.
  KJ_REQUIRE(field() == pageSize);
  auto frameSize = 24 + pageSize;
  KJ_EXPECT(field() == first);
  KJ_EXPECT(field() == count);
  KJ_EXPECT(field() == 1);
  take(24);  // Timestamps.
  KJ_REQUIRE(take(1)[0] == 1);
  KJ_EXPECT(take(32) == walBytes.first(32));
  auto start = 32 + uint64_t(first - 1) * frameSize;
  KJ_REQUIRE(walBytes.size() >= start + uint64_t(count) * frameSize);
  KJ_REQUIRE(message.size() == uint64_t(count) * frameSize);
  KJ_EXPECT(message == walBytes.slice(start, start + message.size()));
}

KJ_TEST("a prepared two-frame prefix sends exactly frame three") {
  Fixture f;
  f.db->run("CREATE TABLE t(x)");
  f.ship(1);
  auto wal = f.storage.walImage(KEY, ID, 0);
  auto first = readDurableWalPosition(wal.directory, wal.path);
  KJ_REQUIRE(first.frames == 2);
  f.reopen(first);
  auto empty = f.log->onCommit();
  KJ_REQUIRE(f.channel.sent == 1);
  empty.wait(f.io.waitScope);
  f.db->run("INSERT INTO t VALUES (1)");
  f.ship(2);
  auto bytes = wal.directory.openFile(wal.path)->readAllBytes();
  expectDelivery(f.channel.message, bytes, first.pageSize, 3, 1);
}

KJ_TEST("each reader operation is charged to the database whose snapshot it reads") {
  Fixture f;
  f.start(true);
  f.db->run("CREATE TABLE t(x); INSERT INTO t VALUES (zeroblob(262144))");
  auto other = f.storage.open(KEY, ID, SqliteObserver::DEFAULT, 1);
  auto baseline = f.db->getSqliteMemoryBytes();
  auto unrelated = other->getSqliteMemoryBytes();
  {
    auto view = f.log->snapshot();
    auto opened = f.db->getSqliteMemoryBytes();
    auto scope = other->enterMemoryScope();
    KJ_EXPECT(!pages(view).empty());
    KJ_EXPECT(other->getSqliteMemoryBytes() == unrelated);
    KJ_EXPECT(f.db->getSqliteMemoryBytes() > opened);
    auto memory = sqlite3_malloc(256);
    KJ_EXPECT(other->getSqliteMemoryBytes() > unrelated);
    sqlite3_free(memory);
  }
  KJ_EXPECT(f.db->getSqliteMemoryBytes() == baseline);
  {
    auto scope = other->enterMemoryScope();
    {
      auto view = f.log->snapshot();
      KJ_EXPECT(f.db->getSqliteMemoryBytes() > baseline);
      KJ_EXPECT(other->getSqliteMemoryBytes() == unrelated);
    }
    KJ_EXPECT(f.db->getSqliteMemoryBytes() == baseline);
    KJ_EXPECT(other->getSqliteMemoryBytes() == unrelated);
  }
}

struct FileFault final: sqlite3_io_methods {
  sqlite3_file* file = nullptr;
  const sqlite3_io_methods* original;
  mutable bool hit = false;

  FileFault(SqliteDatabase& db, int operation) {
    KJ_REQUIRE(sqlite3_file_control(db, "main", operation, &file) == SQLITE_OK);
    KJ_REQUIRE(file != nullptr && file->pMethods != nullptr);
    original = file->pMethods;
    static_cast<sqlite3_io_methods&>(*this) = *original;
    if (operation == SQLITE_FCNTL_JOURNAL_POINTER) {
      xTruncate = [](sqlite3_file* file, sqlite3_int64 size) {
        auto& self = *static_cast<const FileFault*>(file->pMethods);
        if (size != 0) return self.original->xTruncate(file, size);
        self.hit = true;
        return SQLITE_IOERR_TRUNCATE;
      };
    } else {
      xShmMap = [](sqlite3_file* file, int page, int n, int extend, void volatile** out) {
        auto& self = *static_cast<const FileFault*>(file->pMethods);
        if (page == 0 || !extend) return self.original->xShmMap(file, page, n, extend, out);
        self.hit = true;
        *out = nullptr;
        return SQLITE_NOMEM;
      };
    }
    file->pMethods = this;
  }
  ~FileFault() {
    file->pMethods = original;
  }
};

KJ_TEST("a failed WAL truncation cannot reuse an old acknowledgment") {
  for (bool reuse: {false, true}) {
    Fixture f;
    f.start(reuse);
    f.db->run("CREATE TABLE t(x)");
    f.ship(1);
    if (reuse) {
      KJ_REQUIRE(f.log->onRecorded(f.log->position()));
    }
    {
      FileFault fault(*f.db, SQLITE_FCNTL_JOURNAL_POINTER);
      if (reuse) {
        KJ_EXPECT_THROW_MESSAGE("durable image unavailable", f.log->onCheckpointAsked());
      } else {
        f.log->onCheckpointAsked();
      }
      KJ_REQUIRE(fault.hit);
    }
    // Both frame one and a later frame matching the old tip must fail closed.
    auto wal = f.storage.walImage(KEY, ID, 0);
    for (uint value: {1u, 2u}) {
      f.db->run("INSERT INTO t VALUES (?)", int(value));
      KJ_EXPECT(readDurableWalPosition(wal.directory, wal.path).frames == value);
      KJ_EXPECT_THROW_MESSAGE("checkpoint failed", f.log->onCommit().wait(f.io.waitScope));
    }
    KJ_EXPECT(f.channel.checkpoints == 0 && f.channel.sent == 1);
    KJ_EXPECT_THROW_MESSAGE("no live positioned database", f.log->snapshot());
  }
}

KJ_TEST("failed WAL index growth leaves only the published prefix live and cold") {
  Fixture f;
  f.start(false);
  f.db->run("PRAGMA cache_spill=OFF; CREATE TABLE t(x)");
  auto wal = f.storage.walImage(KEY, ID, 0);
  auto first = readDurableWalPosition(wal.directory, wal.path);
  KJ_REQUIRE(first.frames == 2);
  auto published = f.log->snapshot();
  auto expected = pages(published);
  // Force a second WAL index region during publication, after the first
  // transaction's hook but before its pending delivery.
  f.db->run("BEGIN");
  auto insert = f.db->prepare("INSERT INTO t VALUES (zeroblob(4000))");
  for (uint i = 0; i < 4100; ++i) insert.run();
  {
    FileFault fault(*f.db, SQLITE_FCNTL_FILE_POINTER);
    auto failure = kj::runCatchingExceptions([&] { f.db->run("COMMIT"); });
    KJ_REQUIRE(fault.hit && failure != kj::none);
  }
  auto current = f.log->snapshot();
  KJ_EXPECT(current.through() == 1 && pages(current) == expected);
  KJ_EXPECT(pages(published) == expected);
  auto cold = readDurableWalPosition(wal.directory, wal.path);
  KJ_EXPECT(cold.frames == first.frames);
  auto bytes = wal.directory.openFile(wal.path)->readAllBytes();
  f.ship(1);
  expectDelivery(f.channel.message, bytes, first.pageSize, 1, first.frames);
}

KJ_TEST("failed WAL index growth and cleanup fence the database across restart") {
  auto fs = kj::newDiskFilesystem();
  auto temp = std::getenv("TEST_TMPDIR");
  auto root = fs->getRoot().openSubdir(
      fs->getCurrentPath().evalNative(temp == nullptr ? "/tmp" : temp), kj::WriteMode::MODIFY);
  auto scratch =
      root->replaceSubdir(kj::Path({"publication"}), kj::WriteMode::CREATE | kj::WriteMode::MODIFY);
  auto& dir = scratch->get();
  DurablePosition recorded;
  DurableWalPosition published;
  Bytes expected;
  auto ship = [&](DurableStorage& storage, SqliteDatabase& db, kj::AsyncIoContext& io,
                  Channel& channel) {
    return storage.ship(KEY, {.objectName = kj::str("object"), .storageId = kj::str(ID)}, db,
        io.provider->getTimer(), channel, published, 0);
  };
  {
    auto io = kj::setupAsyncIo();
    DurableStorage storage(dir.clone());
    Channel channel;
    auto db = storage.open(KEY, ID);
    auto log = ship(storage, *db, io, channel);
    log->startPositions(0, kj::Function<void(const DurablePosition&)>([](auto&) {}));
    db->run("CREATE TABLE t(x)");
    auto sent = log->onCommit();
    log->onAcked(1);
    channel.pending->fulfill();
    sent.wait(io.waitScope);
    recorded = log->position();
    auto wal = storage.walImage(KEY, ID, 0);
    published = readDurableWalPosition(dir, wal.path);
    KJ_REQUIRE(recorded.frames == 2 && published.frames == recorded.frames);
    expected = pages(log->snapshot());
  }

  auto child = ::fork();
  KJ_REQUIRE(child >= 0);
  if (child == 0) {
    try {
      auto io = kj::setupAsyncIo();
      DurableStorage storage(dir.clone());
      Channel channel;
      auto db = storage.open(KEY, ID);
      auto log = ship(storage, *db, io, channel);
      log->startPositions(recorded.through);
      auto view = log->snapshot();
      db->run("PRAGMA cache_spill=OFF; BEGIN");
      auto insert = db->prepare("INSERT INTO t VALUES (zeroblob(4000))");
      for (uint i = 0; i < 4100; ++i) insert.run();
      FileFault index(*db, SQLITE_FCNTL_FILE_POINTER);
      FileFault tail(*db, SQLITE_FCNTL_JOURNAL_POINTER);
      tail.xTruncate = [](sqlite3_file* file, sqlite3_int64) {
        static_cast<const FileFault*>(file->pMethods)->hit = true;
        return SQLITE_IOERR_TRUNCATE;
      };
      auto error = kj::runCatchingExceptions([&] { db->run("COMMIT"); });
      KJ_REQUIRE(index.hit && tail.hit && error != kj::none);
      auto wal = storage.walImage(KEY, ID, 0);
      auto file = dir.openFile(wal.path);
      auto size = file->stat().size;
      KJ_REQUIRE(size > 32 + 4096 * (recorded.pageSize + 24));
      kj::byte mark[4];
      KJ_REQUIRE(file->read(size - recorded.pageSize - 20, mark) == sizeof(mark));
      KJ_REQUIRE((mark[0] | mark[1] | mark[2] | mark[3]) != 0);
      auto fenced = [](auto check) {
        auto failure = kj::runCatchingExceptions(check);
        return failure
            .map([](auto& e) {
          return e.getDescription().contains("WAL recovery required"_kj);
        }).orDefault(false);
      };
      bool blocked = fenced([&] { db->run("SELECT count(*) FROM t"); }) &&
          fenced([&] { log->snapshot(); }) && fenced([&] { pages(view); }) &&
          fenced([&] { log->onCommit().wait(io.waitScope); }) && channel.sent == 0;
      // Exit without closing the writer, the snapshots or the WAL.
      _exit(blocked ? 0 : 1);
    } catch (const kj::Exception& e) {
      KJ_LOG(ERROR, e);
      _exit(64);
    }
  }
  int status;
  KJ_REQUIRE(::waitpid(child, &status, 0) == child && WIFEXITED(status), status);
  KJ_REQUIRE(WEXITSTATUS(status) <= 1, status);
  KJ_EXPECT(WEXITSTATUS(status) == 0);
  DurableStorage storage(dir.clone());
  auto wal = storage.walImage(KEY, ID, 0);
  // A missing index forces a genuine cold WAL reconstruction.
  dir.tryRemove(kj::Path({KEY, kj::str(ID, ".sqlite-shm")}));
  KJ_EXPECT_THROW_MESSAGE("WAL recovery required", readDurableWalPosition(dir, wal.path));
  {
    // Bypass the factory. SQLite itself must not replay the valid marker.
    SqliteMemoryAccount memory;
    SqliteMemoryScope scope(memory, kj::maxValue);
    SqliteDatabase::Vfs vfs(dir);
    sqlite3* raw = nullptr;
    KJ_DEFER(sqlite3_close(raw));
    KJ_REQUIRE(sqlite3_open_v2(recorded.database.c_str(), &raw, SQLITE_OPEN_READWRITE,
                   vfs.getName().cStr()) == SQLITE_OK);
    KJ_REQUIRE(sqlite3_db_config(raw, SQLITE_DBCONFIG_NO_CKPT_ON_CLOSE, 1, nullptr) == SQLITE_OK);
    KJ_EXPECT(
        sqlite3_exec(raw, "SELECT count(*) FROM t", nullptr, nullptr, nullptr) == SQLITE_IOERR);
  }
  auto ordinary = [&] {
    auto db = storage.open(KEY, ID);
    KJ_REQUIRE(sqlite3_db_config(*db, SQLITE_DBCONFIG_NO_CKPT_ON_CLOSE, 1, nullptr) == SQLITE_OK);
    KJ_EXPECT(db->run("SELECT count(*) FROM t").getInt(0) == 0);
  };
  KJ_EXPECT_THROW_MESSAGE("WAL recovery required", ordinary());
  // Even a matching salt, checksum and permissive verifier cannot
  // authorize the marker beyond the last published boundary.
  auto refused = recorded;
  auto tail = dir.openFile(wal.path);
  const auto length = tail->stat().size;
  refused.frames = (length - 32) / (recorded.pageSize + 24);
  KJ_REQUIRE(refused.frames > recorded.frames);
  KJ_REQUIRE(tail->read(length - recorded.pageSize - refused.end.size(),
                 kj::arrayPtr(refused.end.data(), refused.end.size())) == refused.end.size());
  DurableStorage::Reopen invalid{refused, [](const DurableSnapshot&) { return true; }};
  KJ_EXPECT_THROW_MESSAGE("unpublished prefix",
      storage.open(KEY, ID, SqliteObserver::DEFAULT, 0, 0, kj::maxValue, {}, invalid));
  auto recover = [&](bool accept) {
    DurableStorage::Reopen request{recorded, [&](const DurableSnapshot& view) {
      return accept && view.through() == recorded.through && pages(view) == expected;
    }};
    return storage.open(KEY, ID, SqliteObserver::DEFAULT, 0, 0, kj::maxValue, {}, request);
  };
  KJ_EXPECT_THROW_MESSAGE("does not match", recover(false));
  KJ_EXPECT_THROW_MESSAGE("WAL recovery required", ordinary());
  KJ_EXPECT_THROW_MESSAGE("WAL recovery required", readDurableWalPosition(dir, wal.path));
  auto io = kj::setupAsyncIo();
  Channel channel;
  auto db = recover(true);
  KJ_EXPECT(db->run("SELECT count(*) FROM t").getInt(0) == 0);
  KJ_REQUIRE(readDurableWalPosition(dir, wal.path).frames == recorded.frames);
  auto log = ship(storage, *db, io, channel);
  db->run("INSERT INTO t VALUES(42)");
  auto sent = log->onCommit();
  KJ_REQUIRE(channel.sent == 1);
  auto bytes = dir.openFile(wal.path)->readAllBytes();
  expectDelivery(channel.message, bytes, recorded.pageSize, recorded.frames + 1, 1);
  log->onAcked(1);
  channel.pending->fulfill();
  sent.wait(io.waitScope);
}

KJ_TEST("a refused write retires snapshots and blocks checkpoints") {
  for (bool reuse: {false, true}) {
    Fixture f;
    f.start(reuse);
    f.db->run("CREATE TABLE t(x)");
    f.ship(1);
    f.db->run("INSERT INTO t VALUES (1)");
    auto wait = f.log->onCommit();
    KJ_REQUIRE(f.channel.sent == 2);
    kj::Maybe<DurablePosition> late;
    if (reuse) late = f.log->position();
    f.log->onCheckpointAsked();
    KJ_EXPECT(f.channel.checkpoints == 0);
    {
      auto view = f.log->snapshot();
      f.log->onRefused(2);
      f.channel.pending->reject(KJ_EXCEPTION(FAILED, wal::ackRefusal(wal::ACK_QUOTA)));
      KJ_EXPECT_THROW_MESSAGE("QUOTA_EXCEEDED", wait.wait(f.io.waitScope));
      KJ_EXPECT_THROW_MESSAGE("snapshot reader closed", pages(view));
    }
    KJ_EXPECT_THROW_MESSAGE("no live positioned database", f.log->snapshot());
    KJ_IF_SOME(position, late) {
      KJ_EXPECT(!f.log->onRecorded(position));
      KJ_EXPECT_THROW_MESSAGE("no live positioned database", f.log->position());
    }
    f.log->onCheckpointAsked();
    KJ_EXPECT(f.channel.checkpoints == 0);
    f.log->onBreak("unavailable"_kj);
    KJ_EXPECT_THROW_MESSAGE("no live positioned database", f.log->snapshot());
  }
}

struct Reservation final: SqliteDatabase::WalReservation {
  void checkLive() override {}
  void settle(SqliteDatabase::WalOutcome outcome) noexcept override {
    KJ_EXPECT(outcome == SqliteDatabase::WalOutcome::COMMITTED);
  }
};

void admit(Fixture& f, bool allow) {
  using Db = SqliteDatabase;
  auto decide = [allow](const Db::WalProposal& proposal) mutable -> Db::WalDecision {
    if (!allow) {
      allow = true;
      return {proposal.attempt, KJ_EXCEPTION(OVERLOADED, "first write denied")};
    }
    kj::Own<Db::WalReservation> hold = kj::heap<Reservation>();
    return {proposal.attempt, kj::mv(hold)};
  };
  f.db->setWalAdmission({kj::str(KEY), kj::str(ID), 0}, kj::mv(decide));
}

void checkFirstRejection(bool reuse, bool reopen) {
  Fixture f;
  f.start(reuse);
  admit(f, false);
  f.db->run("BEGIN; CREATE TABLE t(x)");
  KJ_EXPECT_THROW_MESSAGE("first write denied", f.db->run("COMMIT"));
  auto wal = f.storage.walImage(KEY, ID, 0);
  auto rejected = readDurableWalPosition(wal.directory, wal.path);
  KJ_REQUIRE(rejected.pageSize != 0 && rejected.frames == 0);
  f.db->run("BEGIN; SELECT 1; COMMIT");
  f.log->onCommit().wait(f.io.waitScope);
  KJ_EXPECT(f.channel.sent == 0 && f.log->snapshot().through() == 0);
  if (reopen) {
    f.reopen(rejected);
    f.start(reuse);
    admit(f, true);
  }
  f.db->run("BEGIN; CREATE TABLE t(x); COMMIT");
  auto committed = readDurableWalPosition(wal.directory, wal.path);
  KJ_EXPECT(committed.frames == 2);
  KJ_EXPECT(committed.salt1 != rejected.salt1 || committed.salt2 != rejected.salt2);
  f.ship(1);
  KJ_EXPECT(f.log->snapshot().through() == 1);
  if (reuse) {
    KJ_EXPECT(f.log->position().frames == 2);
  }
}

KJ_TEST("a first veto and empty commit cannot hide the first admitted WAL frames") {
  checkFirstRejection(true, false);
  checkFirstRejection(false, false);
}

KJ_TEST("a prepared header without a commit can change salts on the first write") {
  checkFirstRejection(true, true);
  checkFirstRejection(false, true);
}

// Neither of these writes reports SQLITE_DONE. The settlement patch
// dispatches the WAL hook even with no admission callback installed.
template <size_t size>
void checkCommit(const char (&schema)[size],
    int value,
    kj::FunctionParam<void(SqliteDatabase&)> write) {
  Bytes one, two;
  {
    Fixture reference;
    reference.start(false);
    reference.db->run(schema);
    reference.db->run("INSERT INTO t VALUES (?)", value);
    one = pages(reference.log->snapshot());
    reference.db->run("INSERT INTO t VALUES (?)", value + 1);
    two = pages(reference.log->snapshot());
  }
  for (bool reuse: {false, true}) {
    Fixture f;
    f.start(reuse);
    f.db->run(schema);
    write(*f.db);
    // Observe the commit before another SQL call can consume a pending hook.
    auto first = f.log->snapshot();
    KJ_EXPECT(pages(first) == one, reuse);
    KJ_EXPECT(first.through() == 2, reuse);
    if (reuse) {
      auto position = f.log->position();
      KJ_EXPECT(position.through == 2 && position.frames == 3, position.through, position.frames);
    }
    f.db->run("INSERT INTO t VALUES (?)", value + 1);
    auto second = f.log->snapshot();
    KJ_EXPECT(pages(second) == two, reuse);
    KJ_EXPECT(pages(first) == one, reuse);
    KJ_EXPECT(second.through() == 3, reuse);
    if (reuse) {
      auto position = f.log->position();
      KJ_EXPECT(position.through == 3 && position.frames == 4, position.through, position.frames);
    }
  }
}

KJ_TEST("RETURNING and OR FAIL advance the page view and position exactly once") {
  checkCommit("CREATE TABLE t(x)", 42, [](SqliteDatabase& db) {
    auto row = db.run("INSERT INTO t VALUES (42) RETURNING x");
    KJ_REQUIRE(row.getInt(0) == 42);
  });
  checkCommit("CREATE TABLE t(x INTEGER PRIMARY KEY)", 1, [](SqliteDatabase& db) {
    KJ_EXPECT_THROW_MESSAGE(
        "UNIQUE constraint failed", db.run("INSERT OR FAIL INTO t VALUES (1),(1)"));
  });
}

}  // namespace
}  // namespace workerd::server
