// Copyright 2026 The Coworkerd Authors
// Licensed under the Apache 2.0 license found in the LICENSE file or at:
//     https://opensource.org/licenses/Apache-2.0

#include "coworkerd-durable-test-storage.h"
#include "coworkerd-wal-wire.h"

#include <sqlite3.h>

#include <kj/test.h>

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
  kj::Own<DurableLogShipper> log = storage.ship(KEY,
      {.objectName = kj::str("object"), .storageId = kj::str(ID)},
      *db,
      io.provider->getTimer(),
      channel,
      {},
      0);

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

// Neither of these writes reports SQLITE_DONE. The settlement patch
// dispatches the WAL hook even with no admission callback installed.
#ifdef SQLITE_ABORT_WAL_ADMISSION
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

KJ_TEST("discarding a RETURNING row advances both the page view and its commit once") {
  checkCommit("CREATE TABLE t(x)", 42, [](SqliteDatabase& db) {
    auto row = db.run("INSERT INTO t VALUES (42) RETURNING x");
    KJ_REQUIRE(row.getInt(0) == 42);
  });
}

KJ_TEST("INSERT OR FAIL commits the earlier row even though the statement reports a constraint") {
  checkCommit("CREATE TABLE t(x INTEGER PRIMARY KEY)", 1, [](SqliteDatabase& db) {
    KJ_EXPECT_THROW_MESSAGE(
        "UNIQUE constraint failed", db.run("INSERT OR FAIL INTO t VALUES (1),(1)"));
  });
}
#endif

}  // namespace
}  // namespace workerd::server
