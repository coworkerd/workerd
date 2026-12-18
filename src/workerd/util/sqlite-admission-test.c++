// Copyright (c) 2026 Cloudflare, Inc.
// Licensed under the Apache 2.0 license found in the LICENSE file or at:
//     https://opensource.org/licenses/Apache-2.0

#include "sqlite.h"

#include <workerd/io/actor-sqlite.h>
#include <workerd/io/io-gate.h>

#include <sqlite3.h>

#include <kj/test.h>

#include <cstdlib>

namespace workerd {
namespace {

struct GlobalInit {
  GlobalInit() {
    installSqliteCustomAllocator();
  }
};
GlobalInit init;

using Db = SqliteDatabase;
constexpr auto CREATE = kj::WriteMode::CREATE | kj::WriteMode::MODIFY;
constexpr uint PAGE = 1024;
constexpr uint FRAME = PAGE + 24;

struct Node {
  enum Action { ACCEPT, REFUSE, CANCEL, SHUTDOWN, FAIL_WRITE, LOSE_REPLY, DELAY, LATE };
  Action action = ACCEPT;
  kj::StringPtr namespaceId = "namespace"_kj;
  uint number = 0;
  uint requests = 0, issued = 0, committed = 0, rolledBack = 0, published = 0;
  uint uncertain = 0;
  uint before = 0, after = 0, first = 0, count = 0, end = 0;
  uint64_t bytes = 0;
  kj::Maybe<uint64_t> alarmDue;
  Db::WalAttempt last{};
  kj::Maybe<Db::WalDecision> delayed;
  Db::WalTransactionLimit* limit = nullptr;

  struct Hold: Db::WalReservation {
    Node& node;
    bool settled = false;
    explicit Hold(Node& node): node(node) {
      ++node.issued;
    }
    void checkLive() override {
      KJ_REQUIRE(node.action != CANCEL, "request canceled");
      KJ_REQUIRE(node.action != SHUTDOWN, "owner stopped");
      if (node.action == FAIL_WRITE) node.limit->noteInterruption();
    }
    void settle(Db::WalOutcome outcome) noexcept override {
      KJ_EXPECT(!settled);
      settled = true;
      if (outcome == Db::WalOutcome::COMMITTED)
        ++node.committed;
      else if (outcome == Db::WalOutcome::ROLLED_BACK)
        ++node.rolledBack;
      else
        ++node.uncertain;
    }
  };

  Db::WalDecision decide(const Db::WalProposal& p) {
    ++requests;
    KJ_EXPECT(p.database.namespaceId == namespaceId && p.database.objectId == "object");
    KJ_EXPECT(p.database.number == number);
    KJ_EXPECT(p.pageSize == PAGE);
    KJ_EXPECT(p.attempt != last);
    last = p.attempt;
    before = p.previousPageCount;
    after = p.finalPageCount;
    first = p.firstFrame;
    count = p.frameCount;
    bytes = p.frameBytes();
    alarmDue = p.alarmDueUnixMs;
    if (action == LATE) {
      auto reply = kj::mv(KJ_REQUIRE_NONNULL(delayed));
      delayed = kj::none;
      return reply;
    }
    if (action == REFUSE) return {last, KJ_EXCEPTION(OVERLOADED, "pending bytes")};
    kj::Own<Db::WalReservation> hold = kj::heap<Hold>(*this);
    if (action == DELAY) {
      delayed = Db::WalDecision{last, kj::mv(hold)};
      return {last, KJ_EXCEPTION(DISCONNECTED, "no decision")};
    }
    return {last, kj::mv(hold)};
  }

  // Track the WAL hook independently of admission, with no intervening checkpoint.
  static int observe(void* arg, sqlite3*, const char*, int frames) {
    auto& node = *static_cast<Node*>(arg);
    ++node.published;
    KJ_EXPECT(uint(frames) > node.end);
    node.end = frames;
    return node.action == LOSE_REPLY ? SQLITE_ERROR : SQLITE_OK;
  }

  static int publish(void* arg, sqlite3*, const char*, int frames) {
    auto& node = *static_cast<Node*>(arg);
    ++node.published;
    KJ_EXPECT(node.committed == node.published);
    node.end = frames;
    KJ_EXPECT(node.first + node.count - 1 == node.end);
    KJ_EXPECT(node.bytes == uint64_t(node.end - node.first + 1) * FRAME);
    return node.action == LOSE_REPLY ? SQLITE_ERROR : SQLITE_OK;
  }

  kj::Own<Db> open(Db::Vfs& vfs, kj::StringPtr file = "data"_kj) {
    auto db = kj::heap<Db>(vfs, kj::Path({kj::str(file)}), CREATE);
    // Setting auto_vacuum can itself write page one. Only initialize a new file.
    if (db->run("PRAGMA page_count").getInt(0) == 0) {
      db->run("PRAGMA page_size=1024; PRAGMA auto_vacuum=FULL");
    }
    db->run("PRAGMA journal_mode=WAL; PRAGMA synchronous=OFF");
    KJ_REQUIRE(sqlite3_db_config(*db, SQLITE_DBCONFIG_NO_CKPT_ON_CLOSE, 1, nullptr) == SQLITE_OK);
    db->setWalAdmission({kj::str(namespaceId), kj::str("object"), number},
        [this](const Db::WalProposal& p) { return decide(p); });
    db->setWalHook(&publish, this);
    return db;
  }
};

uint32_t getBigEndian(const kj::byte* p) {
  return uint32_t(p[0]) << 24 | uint32_t(p[1]) << 16 | uint32_t(p[2]) << 8 | p[3];
}

KJ_TEST("WAL veto preserves rows, committed prefix and notifications on disk and after reopen") {
  auto disk = kj::newDiskFilesystem();
  auto tmp = std::getenv("TEST_TMPDIR");
  auto dir = disk->getRoot().openSubdir(
      disk->getCurrentPath().evalNative(tmp == nullptr ? "/tmp" : tmp), kj::WriteMode::MODIFY);
  auto scratch = dir->replaceSubdir(kj::Path({"admission"}), CREATE);
  Db::Vfs vfs(scratch->get());
  Node node;
  auto db = node.open(vfs);
  db->run("CREATE TABLE t(id INTEGER PRIMARY KEY, b BLOB);"
          "INSERT INTO t VALUES(1, zeroblob(40000))");
  auto wal = [&] { return scratch->get().openFile(kj::Path({"data-wal"}))->readAllBytes(); };
  auto rows = [&] {
    return kj::str(
        db->run("SELECT group_concat(id || '-' || length(b) || '-' || hex(substr(b,1,1)))"
                " FROM (SELECT * FROM t ORDER BY id)")
            .getText(0));
  };
  auto pages = [&] { return uint(db->run("PRAGMA page_count").getInt(0)); };

  auto exercise = [&](auto write, int growth) {
    auto original = rows();
    const uint size = pages();
    const uint prefix = node.end;
    const uint notifications = node.published;
    const uint calls = node.requests;
    auto previous = wal();
    auto verify = [&] {
      KJ_EXPECT(rows() == original && pages() == size);
      KJ_EXPECT(node.published == notifications && node.committed == notifications);
      KJ_EXPECT(node.end == prefix && node.requests == calls + 1);
      auto current = wal();
      size_t start = 32 + prefix * FRAME;
      KJ_REQUIRE(current.size() >= start);
      KJ_EXPECT(current.first(start) == previous.first(start));
      // A spill can remain in the file. Even a partial commit header must be absent.
      for (size_t i = start; i + 8 <= current.size(); i += FRAME) {
        KJ_EXPECT(getBigEndian(current.begin() + i + 4) == 0);
      }
    };

    node.action = Node::REFUSE;
    KJ_EXPECT_THROW_MESSAGE("pending bytes", write());
    KJ_EXPECT(sqlite3_get_autocommit(*db) && !db->observedCriticalError());
    KJ_EXPECT(node.before == size && node.first == prefix + 1);
    if (growth > 0) KJ_EXPECT(node.after > size && node.count > 2);
    if (growth < 0) KJ_EXPECT(node.after < size);
    if (growth == 0) KJ_EXPECT(node.after == size);
    const auto proposedBytes = node.bytes;
    const auto finalSize = node.after;
    verify();
    db = nullptr;
    db = node.open(vfs);
    verify();
    node.action = Node::ACCEPT;
    write();
    KJ_EXPECT(node.published == notifications + 1 && node.committed == node.published);
    KJ_EXPECT(node.bytes == proposedBytes && node.bytes == uint64_t(node.end - prefix) * FRAME);
    KJ_EXPECT(pages() == finalSize && rows() != original);
    auto accepted = rows();
    db = nullptr;
    db = node.open(vfs);
    KJ_EXPECT(rows() == accepted && pages() == finalSize);
    KJ_EXPECT(node.published == notifications + 1);
  };

  exercise([&] { db->run("INSERT INTO t VALUES(2, x'01')"); }, 0);
  exercise([&] {
    db->run("BEGIN; UPDATE t SET b=x'02' WHERE id=2");
    {
      auto scope = db->enterMemoryScope();
      KJ_REQUIRE(sqlite3_db_cacheflush(*db) == SQLITE_OK);
    }
    db->run("UPDATE t SET b=x'03' WHERE id=2; COMMIT");
  }, 0);
  exercise([&] { db->run("DELETE FROM t WHERE id=1"); }, -1);
  exercise([&] {
    db->run("SAVEPOINT outer_tx; INSERT INTO t VALUES(3, zeroblob(64000));"
            "SAVEPOINT inner_tx; INSERT INTO t VALUES(4, zeroblob(8000));"
            "RELEASE inner_tx; RELEASE outer_tx");
  }, 1);
}

KJ_TEST("two WAL transactions settle independently across failure, cancellation and reopen") {
  constexpr Node::Action actions[] = {
    Node::ACCEPT, Node::REFUSE, Node::CANCEL, Node::SHUTDOWN, Node::FAIL_WRITE, Node::LOSE_REPLY};
  for (auto a: actions)
    for (auto b: actions)
      for (bool reopen: {false, true}) {
        auto dir = kj::newInMemoryDirectory(kj::systemPreciseCalendarClock());
        Db::WalTransactionLimit limit(128 * FRAME);
        limit.setPageSize(PAGE);
        Db::Vfs vfs(*dir, {.walTransactionLimit = &limit});
        Node node;
        node.limit = &limit;
        node.number = 7;
        auto db = node.open(vfs);
        db->run("CREATE TABLE t(id INTEGER)");
        uint rows = 0;
        auto step = [&](Node::Action action) {
          node.action = action;
          const auto calls = node.requests;
          const auto holds = node.issued;
          limit.begin();
          auto error =
              kj::runCatchingExceptions([&] { db->run("BEGIN; INSERT INTO t VALUES(1); COMMIT"); });
          const bool committed = action == Node::ACCEPT || action == Node::LOSE_REPLY;
          KJ_EXPECT(
              (error == kj::none) == (action == Node::ACCEPT), int(a), int(b), int(action), error);
          if (action == Node::LOSE_REPLY) {
            KJ_EXPECT(KJ_REQUIRE_NONNULL(error).getDescription().contains("not confirmed"_kj));
          }
          if (!committed) db->rollbackWalTransaction();
          limit.end(*db, !committed);
          if (committed) ++rows;
          KJ_EXPECT(node.requests == calls + 1 && node.issued == holds + (action != Node::REFUSE));
          KJ_EXPECT(node.committed == rows + 1 && node.published == node.committed);
          KJ_EXPECT(node.issued == node.committed + node.rolledBack);
          KJ_EXPECT(uint(db->run("SELECT count(*) FROM t").getInt(0)) == rows);
        };
        step(a);
        if (reopen) {
          db = nullptr;
          db = node.open(vfs);
        }
        step(b);
        step(Node::ACCEPT);
      }
}

KJ_TEST("a delayed positive decision belongs to exactly one attempt on one open") {
  for (bool reopen: {false, true}) {
    auto dir = kj::newInMemoryDirectory(kj::systemPreciseCalendarClock());
    Db::Vfs vfs(*dir);
    Node node;
    auto db = node.open(vfs);
    auto write = [&] { db->run("CREATE TABLE t(id INTEGER)"); };
    node.action = Node::DELAY;
    KJ_EXPECT_THROW_MESSAGE("no decision", write());
    auto first = node.last;
    if (reopen) {
      db->close();
      db = node.open(vfs);
    }
    node.action = Node::LATE;
    KJ_EXPECT_THROW_MESSAGE("stale WAL admission decision", write());
    KJ_EXPECT((first.open != node.last.open) == reopen);
    KJ_EXPECT(node.issued == 1 && node.rolledBack == 1 && node.published == 0);
    node.action = Node::ACCEPT;
    write();
    KJ_EXPECT(node.issued == 2 && node.committed == 1 && node.published == 1);
  }
}

KJ_TEST("implicit writes and discarded RETURNING rows report the refusal on the same handle") {
  auto dir = kj::newInMemoryDirectory(kj::systemPreciseCalendarClock());
  Db::Vfs vfs(*dir);
  Node node;
  auto db = node.open(vfs);
  db->run("CREATE TABLE t(id INTEGER)");
  node.action = Node::REFUSE;
  KJ_EXPECT_THROW_MESSAGE("pending bytes", db->run("INSERT INTO t VALUES(1)"));
  KJ_EXPECT_THROW_MESSAGE("pending bytes", db->run("INSERT INTO t VALUES(1) RETURNING id"));
  KJ_EXPECT_THROW_MESSAGE(
      "pending bytes", db->run("INSERT INTO t VALUES(1) RETURNING id; SELECT 1"));
  uint rollbacks = 0;
  db->run("SAVEPOINT one; INSERT INTO t VALUES(1)");
  db->onRollback([&] { ++rollbacks; });
  KJ_EXPECT_THROW_MESSAGE("pending bytes", db->run("RELEASE one"));
  KJ_EXPECT(rollbacks == 1 && node.requests == 5 && node.published == 1);
  KJ_EXPECT(db->run("SELECT count(*) FROM t").getInt(0) == 0);
  node.action = Node::ACCEPT;
  db->run("INSERT INTO t VALUES(2)");
  KJ_EXPECT(db->run("SELECT id FROM t").getInt(0) == 2 && node.published == 2);
}

KJ_TEST("object, facet and D1 handles keep distinct identities under WAL reuse") {
  auto dir = kj::newInMemoryDirectory(kj::systemPreciseCalendarClock());
  Db::Vfs vfs(*dir, {.deviceCharacteristics = 0});
  Node object, facet, d1;
  facet.number = 42;
  d1.namespaceId = "database"_kj;
  auto root = object.open(vfs, "root"_kj);
  auto child = facet.open(vfs, "facet"_kj);
  auto sql = d1.open(vfs, "sql"_kj);
  for (auto* db: {root.get(), child.get(), sql.get()}) {
    db->run("PRAGMA synchronous=FULL; CREATE TABLE t(id INTEGER)");
    db->run("PRAGMA wal_checkpoint(RESTART)");
  }
  facet.action = Node::REFUSE;
  root->run("INSERT INTO t VALUES(1)");
  KJ_EXPECT_THROW_MESSAGE("pending bytes", child->run("INSERT INTO t VALUES(2)"));
  sql->run("SAVEPOINT d1; INSERT INTO t VALUES(3); RELEASE d1");
  KJ_EXPECT(object.first == 1 && facet.first == 1 && d1.first == 1);
  KJ_EXPECT(object.published == 2 && facet.published == 1 && d1.published == 2);
  KJ_EXPECT(child->run("SELECT count(*) FROM t").getInt(0) == 0);
  facet.action = Node::ACCEPT;
  child->run("INSERT INTO t VALUES(4)");
  KJ_EXPECT(child->run("SELECT id FROM t").getInt(0) == 4);
  KJ_EXPECT(root->run("SELECT id FROM t").getInt(0) == 1);
  KJ_EXPECT(sql->run("SELECT id FROM t").getInt(0) == 3);
}

KJ_TEST("early WAL refusal, explicit rollback and shutdown need no admission") {
  auto dir = kj::newInMemoryDirectory(kj::systemPreciseCalendarClock());
  Db::WalTransactionLimit limit(FRAME);
  limit.setPageSize(PAGE);
  Db::Vfs vfs(*dir, {.walTransactionLimit = &limit});
  Node node;
  auto db = node.open(vfs);
  db->run("CREATE TABLE t(b BLOB)");
  limit.begin();
  KJ_EXPECT_THROW(FAILED, db->run("BEGIN; INSERT INTO t VALUES(zeroblob(8000)); COMMIT"));
  KJ_EXPECT(limit.wasRefused());
  db->rollbackWalTransaction();
  limit.end(*db, true);
  db->run("BEGIN; INSERT INTO t VALUES(NULL); ROLLBACK");
  db->run("BEGIN; INSERT INTO t VALUES(NULL)");
  db->close();
  KJ_EXPECT(node.requests == 1 && node.issued == 1 && node.committed == 1);
  db = node.open(vfs);
  KJ_EXPECT(db->run("SELECT count(*) FROM t").getInt(0) == 0);
  db->run("INSERT INTO t VALUES(NULL)");
  KJ_EXPECT(node.requests == 2 && node.published == 2);

  {
    auto returning = db->run("INSERT INTO t VALUES(NULL) RETURNING rowid");
    KJ_EXPECT(!returning.isDone());
    db->close();
  }
  db = node.open(vfs);
  KJ_EXPECT(db->run("SELECT count(*) FROM t").getInt(0) == 1);
  KJ_EXPECT(node.requests == 2 && node.published == 2);
}

KJ_TEST("actor root and implicit transactions notify replication only after admission") {
  kj::EventLoop loop;
  kj::WaitScope ws(loop);
  auto dir = kj::newInMemoryDirectory(kj::systemPreciseCalendarClock());
  Db::Vfs vfs(*dir);
  Node node;
  uint replicated = 0;
  uint redundantRollbacks = 0;
  auto confirm = [&](SpanParent) -> kj::Promise<void> {
    ++replicated;
    return kj::READY_NOW;
  };
  {
    OutputGate gate;
    auto db = node.open(vfs);
    db->run("CREATE TABLE t(id INTEGER)");
    auto& connection = *db;
    ActorSqlite actor(kj::mv(db), gate, confirm);
    KJ_EXPECT_THROW_MESSAGE("guarded database", connection.reset());
    node.action = Node::REFUSE;
    {
      auto txn = KJ_REQUIRE_NONNULL(
          actor.startTransaction().tryGet<kj::Own<ActorCacheInterface::Transaction>>());
      connection.run("INSERT INTO t VALUES(1)");
      KJ_EXPECT_THROW_MESSAGE("Cannot call deleteAll", actor.deleteAll({}, nullptr));
      KJ_EXPECT_THROW_MESSAGE("pending bytes", txn->commit());
    }
    KJ_EXPECT(connection.run("SELECT count(*) FROM t").getInt(0) == 0);
    KJ_EXPECT(replicated == 0 && !gate.isBroken());
    node.action = Node::ACCEPT;
    connection.run("INSERT INTO t VALUES(2)");
    gate.wait(nullptr).wait(ws);
    KJ_EXPECT(replicated == 1);

    // The pager veto unwinds the transaction itself. A second ROLLBACK
    // would fail in the coroutine destructor and could mask the refusal.
    KJ_REQUIRE(
        sqlite3_trace_v2(connection, SQLITE_TRACE_STMT, [](unsigned, void* arg, void* stmt, void*) {
      if (kj::StringPtr(sqlite3_sql(static_cast<sqlite3_stmt*>(stmt))).startsWith("ROLLBACK"_kj)) {
        ++*static_cast<uint*>(arg);
      }
      return 0;
    }, &redundantRollbacks) == SQLITE_OK);
    node.action = Node::REFUSE;
    connection.run("INSERT INTO t VALUES(3)");
    KJ_EXPECT_THROW_MESSAGE("pending bytes", gate.wait(nullptr).wait(ws));
    KJ_EXPECT(gate.isBroken() && replicated == 1);
    KJ_EXPECT(connection.run("SELECT sum(id) FROM t").getInt(0) == 2);
  }
  KJ_EXPECT(redundantRollbacks == 0);
  // A failed output gate terminates this actor. Its database remains usable.
  OutputGate gate;
  node.action = Node::ACCEPT;
  auto db = node.open(vfs);
  auto& connection = *db;
  ActorSqlite actor(kj::mv(db), gate, confirm);
  connection.run("INSERT INTO t VALUES(4)");
  gate.wait(nullptr).wait(ws);
  KJ_EXPECT(replicated == 2 && connection.run("SELECT sum(id) FROM t").getInt(0) == 6);
}

KJ_TEST("WAL admission carries only the surviving alarm setter for each commit") {
  auto dir = kj::newInMemoryDirectory(kj::systemPreciseCalendarClock());
  Db::Vfs vfs(*dir);
  Node node;
  auto db = node.open(vfs);
  SqliteMetadata metadata(*db);
  auto one = kj::UNIX_EPOCH + 1234 * kj::MILLISECONDS;
  auto two = one + kj::SECONDS;
  db->run("BEGIN");
  metadata.setAlarm(one, false);
  db->run("SAVEPOINT inner");
  metadata.setAlarm(two, false);
  db->run("ROLLBACK TO inner; RELEASE inner; COMMIT");
  KJ_EXPECT(KJ_REQUIRE_NONNULL(node.alarmDue) == 1234);
  db->run("CREATE TABLE ordinary(x)");
  KJ_EXPECT(node.alarmDue == kj::none);

  db->run("BEGIN");
  metadata.setAlarm(two, false);
  metadata.setAlarm(kj::none, false);
  db->run("COMMIT");
  KJ_EXPECT(node.alarmDue == kj::none);
  node.action = Node::REFUSE;
  KJ_EXPECT_THROW_MESSAGE("pending bytes", metadata.setAlarm(two, false));
  node.action = Node::ACCEPT;
  db->run("INSERT INTO ordinary VALUES(0)");
  KJ_EXPECT(node.alarmDue == kj::none);
  metadata.setAlarm(kj::UNIX_EPOCH, false);
  KJ_EXPECT(KJ_REQUIRE_NONNULL(node.alarmDue) == 0);
  db->run("INSERT INTO ordinary VALUES(1)");
  KJ_EXPECT(node.alarmDue == kj::none);

  db->run("BEGIN");
  metadata.setAlarm(one, false);
  db->run("ROLLBACK");
  db->run("INSERT INTO ordinary VALUES(2)");
  KJ_EXPECT(node.alarmDue == kj::none);

  // Abort just the second setter. The outer transaction still commits
  // the first value, unlike an admission refusal that rolls back both.
  db->run("BEGIN");
  metadata.setAlarm(one, false);
  db->onWrite([](bool) { KJ_FAIL_REQUIRE("second setter"); });
  KJ_EXPECT_THROW_MESSAGE("second setter", metadata.setAlarm(two, false));
  db->onWrite([](bool) {});
  db->run("COMMIT");
  KJ_EXPECT(KJ_REQUIRE_NONNULL(node.alarmDue) == 1234);
  db->run("BEGIN");
  metadata.setAlarm(two, false);
  db->clearInTransaction();
  db->run("COMMIT");
  KJ_EXPECT(node.alarmDue == kj::none);

  Node facet;
  facet.number = 1;
  auto sibling = facet.open(vfs, "sibling"_kj);
  SqliteMetadata other(*sibling);
  KJ_EXPECT_THROW_MESSAGE("facet cannot set", other.setAlarm(one, false));
  KJ_EXPECT(facet.requests == 0);
}

KJ_TEST("an alarm and its optional instance name commit and roll back together") {
  auto dir = kj::newInMemoryDirectory(kj::systemPreciseCalendarClock());
  Db::Vfs vfs(*dir);
  Node node;
  auto db = node.open(vfs);
  SqliteMetadata metadata(*db);
  auto one = kj::UNIX_EPOCH + kj::SECONDS;
  auto two = one + kj::SECONDS;

  // A pre-upgrade alarm may acquire its name even when the time stays the same.
  metadata.setAlarm(one, false);
  KJ_EXPECT(metadata.getAlarmName() == kj::none);
  auto before = node.published;
  KJ_EXPECT(metadata.setAlarm(one, false, ""_kj));
  KJ_EXPECT(node.published == before + 1 && node.alarmDue == 1000);
  KJ_EXPECT(KJ_REQUIRE_NONNULL(metadata.getAlarmName()).size() == 0);
  KJ_EXPECT(!metadata.setAlarm(one, false, ""_kj));
  KJ_EXPECT(metadata.setAlarm(two, false));
  KJ_EXPECT(KJ_REQUIRE_NONNULL(metadata.getAlarmName()).size() == 0);

  db->run("BEGIN");
  metadata.setAlarm(one, false, "room"_kj);
  KJ_EXPECT(KJ_REQUIRE_NONNULL(metadata.getAlarmName()) == "room"_kj);
  db->run("ROLLBACK");
  KJ_EXPECT(metadata.getAlarm() == two);
  KJ_EXPECT(KJ_REQUIRE_NONNULL(metadata.getAlarmName()).size() == 0);

  metadata.setAlarm(kj::none, false);
  metadata.setAlarm(one, false);
  KJ_EXPECT(metadata.getAlarmName() == kj::none);
  node.action = Node::REFUSE;
  KJ_EXPECT_THROW_MESSAGE("pending bytes", metadata.setAlarm(two, false, "refused"_kj));
  KJ_EXPECT(metadata.getAlarm() == one);
  KJ_EXPECT(metadata.getAlarmName() == kj::none);
}

KJ_TEST("SQLite conflict rollback forgets the alarm before the next WAL proposal") {
  auto dir = kj::newInMemoryDirectory(kj::systemPreciseCalendarClock());
  Db::Vfs vfs(*dir);
  Node node;
  auto db = node.open(vfs);
  SqliteMetadata metadata(*db);
  auto first = kj::UNIX_EPOCH + kj::SECONDS;
  metadata.setAlarm(first, false);
  db->run("CREATE TABLE ordinary(x UNIQUE); INSERT INTO ordinary VALUES(1)");
  auto before = node.published;
  db->run("BEGIN");
  metadata.setAlarm(first + kj::SECONDS, false);
  KJ_EXPECT_THROW_MESSAGE("UNIQUE constraint failed",
      db->run("INSERT OR ROLLBACK INTO ordinary VALUES(1)"));
  KJ_EXPECT(sqlite3_get_autocommit(*db) && node.published == before);
  db->run("INSERT INTO ordinary VALUES(2)");
  KJ_EXPECT(node.published == before + 1 && node.alarmDue == kj::none);
  KJ_EXPECT(metadata.getAlarm() == first);

  // A statement-only abort must leave the enclosing transaction intact.
  db->run("BEGIN");
  metadata.setAlarm(first + kj::SECONDS, false);
  KJ_EXPECT_THROW_MESSAGE("UNIQUE constraint failed",
      db->run("INSERT OR ABORT INTO ordinary VALUES(1)"));
  KJ_REQUIRE(!sqlite3_get_autocommit(*db));
  db->run("COMMIT");
  KJ_EXPECT(node.alarmDue == 2000 && metadata.getAlarm() == first + kj::SECONDS);
}

KJ_TEST("deleteAll inside a transaction keeps the original error before descendant deletion") {
  kj::EventLoop loop;
  kj::WaitScope ws(loop);
  for (bool guarded: {false, true}) {
    auto dir = kj::newInMemoryDirectory(kj::systemPreciseCalendarClock());
    Db::Vfs vfs(*dir);
    Node node;
    OutputGate gate;
    auto db = guarded ? node.open(vfs) : kj::heap<Db>(vfs, kj::Path({"data"}), CREATE);
    db->beforeReset([] { KJ_FAIL_ASSERT("unexpected descendant deletion"); });
    ActorSqlite actor(
        kj::mv(db), gate, [](SpanParent) -> kj::Promise<void> { return kj::READY_NOW; });
    auto txn = KJ_REQUIRE_NONNULL(
        actor.startTransaction().tryGet<kj::Own<ActorCacheInterface::Transaction>>());
    auto error = kj::runCatchingExceptions([&] { actor.deleteAll({}, nullptr); });
    // KJ_REQUIRE can prefix the condition before the tunneled JS error.
    auto message = KJ_REQUIRE_NONNULL(error).getDescription();
    auto jsError = message.slice(KJ_REQUIRE_NONNULL(message.find("jsg."_kj)));
    KJ_EXPECT(jsError == "jsg.Error: Cannot call deleteAll() within a transaction"_kj);
    txn->commit();
    gate.wait(nullptr).wait(ws);
  }
}

KJ_TEST("deleteAll preserves chained reset reasons without exposing internal details") {
  kj::EventLoop loop;
  kj::WaitScope ws(loop);
  auto dir = kj::newInMemoryDirectory(kj::systemPreciseCalendarClock());
  Db::Vfs vfs(*dir);
  OutputGate gate;
  auto db = kj::heap<Db>(vfs, kj::Path({"data"}), CREATE);
  db->beforeReset([] {
    kj::throwFatalException(KJ_EXCEPTION(
        FAILED, "broken.inputGateBroken; broken.other; jsg-internal.Error: private failure"));
  });
  ActorSqlite actor(
      kj::mv(db), gate, [](SpanParent) -> kj::Promise<void> { return kj::READY_NOW; });
  auto error = kj::runCatchingExceptions([&] { actor.deleteAll({}, nullptr); });
  KJ_EXPECT(KJ_REQUIRE_NONNULL(error).getDescription() ==
      "broken.inputGateBroken; broken.other; jsg.Error: deleteAll() failed. "
      "Descendant facets may already be deleted."_kj);
  gate.wait(nullptr).wait(ws);
}

KJ_TEST("guarded deleteAll refuses a synchronous savepoint before taking the hold") {
  kj::EventLoop loop;
  kj::WaitScope ws(loop);
  auto dir = kj::newInMemoryDirectory(kj::systemPreciseCalendarClock());
  Db::Vfs vfs(*dir);
  Node node;
  struct Tree final: ActorSqlite::Hooks {
    uint attempts = 0;
    kj::Own<void> beginGuardedClear() override {
      ++attempts;
      return {};
    }
  } tree;
  {
    OutputGate gate;
    auto db = node.open(vfs);
    auto& connection = *db;
    ActorSqlite actor(kj::mv(db), gate, [](SpanParent) -> kj::Promise<void> {
      return kj::READY_NOW;
    }, tree);
    actor.put(kj::str("kept"), kj::heapArray("one"_kj.asBytes()), {}, nullptr);
    connection.run("SAVEPOINT _cf_sync_savepoint");
    auto error = kj::runCatchingExceptions([&] { actor.deleteAll({}, nullptr); });
    KJ_EXPECT(KJ_REQUIRE_NONNULL(error).getDescription().endsWith(
        "jsg.Error: Cannot call deleteAll() within a transaction"_kj));
    KJ_EXPECT(!tree.attempts && !gate.isBroken());
    connection.run("RELEASE _cf_sync_savepoint");
    gate.wait(nullptr).wait(ws);
    KJ_EXPECT(!gate.isBroken() && node.published == 1);
  }
  auto db = node.open(vfs);
  SqliteKv kv(*db);
  KJ_EXPECT(kv.get("kept"_kj, [](auto v) { KJ_EXPECT(v == "one"_kj.asBytes()); }));
}

KJ_TEST("guarded deleteAll commits after clearing a deferred orphan in the same turn") {
  kj::EventLoop loop;
  kj::WaitScope ws(loop);
  for (bool pragma: {false, true}) {
    auto dir = kj::newInMemoryDirectory(kj::systemPreciseCalendarClock());
    Db::Vfs vfs(*dir);
    Node node;
    {
      OutputGate gate;
      auto db = node.open(vfs);
      db->run("PRAGMA foreign_keys=ON");
      auto& connection = *db;
      ActorSqlite actor(kj::mv(db), gate, [](SpanParent) -> kj::Promise<void> {
        return kj::READY_NOW;
      });
      connection.run("CREATE TABLE parent(id INTEGER PRIMARY KEY)");
      if (pragma) {
        connection.run("PRAGMA defer_foreign_keys=ON");
        connection.run("CREATE TABLE child(id REFERENCES parent(id))");
      } else {
        connection.run("CREATE TABLE child(id REFERENCES parent(id) DEFERRABLE INITIALLY DEFERRED)");
      }
      connection.run("INSERT INTO child VALUES(1)");
      KJ_REQUIRE(!connection.run("PRAGMA foreign_key_check").isDone() && !node.published);
      auto cleared = actor.deleteAll({}, nullptr);
      KJ_REQUIRE_NONNULL(cleared.backpressure).wait(ws);
      gate.wait(nullptr).wait(ws);
      KJ_EXPECT(!gate.isBroken() && node.published == 1);
      KJ_EXPECT(connection.run("PRAGMA foreign_keys").getInt(0) == 1);
    }
    auto db = node.open(vfs);
    KJ_EXPECT(db->run("SELECT name FROM sqlite_schema").isDone());
    KJ_EXPECT(db->run("PRAGMA integrity_check").getText(0) == "ok"_kj);
  }
}

KJ_TEST("a guarded main clear cannot erase a deferred violation in temp") {
  auto dir = kj::newInMemoryDirectory(kj::systemPreciseCalendarClock());
  Db::Vfs vfs(*dir);
  // The wrapper restricts temp. Exercise the connection-wide counters
  // directly against the patched SQLite entry point.
  SqliteMemoryAccount memory;
  SqliteMemoryScope scope(memory, kj::maxValue);
  sqlite3* db = nullptr;
  KJ_REQUIRE(sqlite3_open_v2("main", &db, SQLITE_OPEN_CREATE | SQLITE_OPEN_READWRITE,
      vfs.getName().cStr()) == SQLITE_OK);
  KJ_DEFER(sqlite3_close(db));
  auto run = [&](const char* sql) { return sqlite3_exec(db, sql, nullptr, nullptr, nullptr); };
  KJ_REQUIRE(run("PRAGMA journal_mode=WAL; PRAGMA foreign_keys=ON; PRAGMA temp_store=MEMORY; "
                 "CREATE TEMP TABLE parent(id INTEGER PRIMARY KEY); "
                 "CREATE TEMP TABLE child(id REFERENCES parent(id) DEFERRABLE INITIALLY DEFERRED); "
                 "BEGIN; INSERT INTO temp.child VALUES(1); PRAGMA main.user_version=0") == SQLITE_OK);
  KJ_EXPECT(sqlite3_coworkerd_empty_wal(db) == SQLITE_CONSTRAINT_FOREIGNKEY);
  KJ_EXPECT(run("COMMIT") == SQLITE_CONSTRAINT);
  KJ_REQUIRE(run("ROLLBACK") == SQLITE_OK);
}

KJ_TEST("a cold alarm keeps its name across an unnamed reschedule and a retry until success") {
  kj::EventLoop loop;
  kj::WaitScope ws(loop);
  auto dir = kj::newInMemoryDirectory(kj::systemPreciseCalendarClock());
  Db::Vfs vfs(*dir);
  Node node;
  struct Scheduler final: ActorSqlite::Hooks {
    kj::Maybe<kj::StringPtr> name;
    kj::Maybe<kj::StringPtr> getActorName() const override { return name; }
    bool hasConfirmedAlarmScheduler() const override { return true; }
    void alarmConfirmed(kj::Maybe<kj::Date>) override {}
  } scheduler;
  auto confirm = [](SpanParent) -> kj::Promise<void> { return kj::READY_NOW; };
  auto first = kj::UNIX_EPOCH + kj::SECONDS;
  auto due = first + kj::SECONDS;
  auto name = "a\0b"_kj;
  {
    scheduler.name = name;
    OutputGate gate;
    ActorSqlite actor(node.open(vfs), gate, confirm, scheduler);
    actor.setAlarm(first, {}, nullptr);
    gate.wait(nullptr).wait(ws);
  }
  {
    scheduler.name = kj::none;
    OutputGate gate;
    ActorSqlite actor(node.open(vfs), gate, confirm, scheduler);
    actor.setAlarm(due, {}, nullptr);
    gate.wait(nullptr).wait(ws);
  }
  for (bool retry: {true, false}) {
    OutputGate gate;
    ActorSqlite actor(node.open(vfs), gate, confirm, scheduler);
    auto stored = KJ_REQUIRE_NONNULL(actor.getStoredAlarmName());
    KJ_REQUIRE(stored == name);
    scheduler.name = stored.asPtr();
    {
      auto armed = actor.armAlarmHandler(due, nullptr, due);
      KJ_REQUIRE(armed.is<ActorSqlite::RunAlarmHandler>());
      if (retry) actor.cancelDeferredAlarmDeletion();
    }
    gate.wait(nullptr).wait(ws);
    scheduler.name = kj::none;
  }
  // Scheduling again without a name must not recover the completed alarm's name.
  auto reopened = node.open(vfs);
  SqliteMetadata metadata(*reopened);
  KJ_EXPECT(metadata.getAlarm() == kj::none);
  metadata.setAlarm(due, false);
  KJ_EXPECT(metadata.getAlarmName() == kj::none);
}

KJ_TEST("guarded deleteAll waits for confirmation and reopens with the requested alarm state") {
  kj::EventLoop loop;
  kj::WaitScope ws(loop);
  const auto alarm = kj::UNIX_EPOCH + 13 * kj::SECONDS;
  for (bool removeAlarm: {false, true}) {
    auto dir = kj::newInMemoryDirectory(kj::systemPreciseCalendarClock());
    Db::Vfs vfs(*dir);
    Node node;
    struct Scheduler final: ActorSqlite::Hooks {
      kj::Maybe<kj::Date> confirmed;
      kj::Maybe<kj::StringPtr> name = "room"_kj;
      kj::Maybe<kj::StringPtr> getActorName() const override { return name; }
      bool hasConfirmedAlarmScheduler() const override { return true; }
      void alarmConfirmed(kj::Maybe<kj::Date> value) override { confirmed = value; }
    } scheduler;
    uint callbacks = 0;
    auto reply = kj::newPromiseAndFulfiller<void>();
    auto confirm = [&](SpanParent) -> kj::Promise<void> {
      if (++callbacks == 2) return kj::mv(reply.promise);
      return kj::READY_NOW;
    };
    {
      OutputGate gate;
      auto db = node.open(vfs);
      db->run("PRAGMA foreign_keys=ON");
      auto& connection = *db;
      ActorSqlite actor(kj::mv(db), gate, confirm, scheduler);
      actor.put(kj::str("key"), kj::heapArray("value"_kj.asBytes()), {}, nullptr);
      actor.setAlarm(alarm, {}, nullptr);
      connection.run(R"(
        CREATE TABLE "a""b"(id INTEGER PRIMARY KEY AUTOINCREMENT);
        INSERT INTO "a""b" DEFAULT VALUES;
        CREATE TABLE child(id INTEGER REFERENCES "a""b" ON DELETE RESTRICT);
        INSERT INTO child VALUES(1);
        CREATE VIEW v AS SELECT id FROM child;
        CREATE TABLE pragma_table_list(userdata INTEGER);
        CREATE INDEX i ON child(id);
        CREATE TRIGGER x AFTER DELETE ON child BEGIN SELECT 1; END;
        CREATE VIRTUAL TABLE docs USING fts5(body);
        INSERT INTO docs VALUES('text');
      )");
      gate.wait(nullptr).wait(ws);
      KJ_REQUIRE(callbacks == 1 && scheduler.confirmed == alarm);
      KJ_EXPECT(KJ_REQUIRE_NONNULL(actor.getStoredAlarmName()) == "room"_kj);
      const auto before = node.published;
      auto statement = connection.prepare("SELECT id FROM child");
      auto cursor = statement.run();
      KJ_REQUIRE(cursor.getInt(0) == 1);
      // A clear must preserve the existing alarm name even without a name from the caller.
      scheduler.name = kj::none;
      auto cleared = actor.deleteAll({}, nullptr, {.deleteAlarm = removeAlarm});
      KJ_EXPECT_THROW_MESSAGE("query canceled", cursor.nextRow());
      KJ_EXPECT_THROW_MESSAGE("no such table", statement.run());
      KJ_EXPECT(cleared.count.wait(ws) == 1);
      auto waiting = gate.wait(nullptr);
      KJ_EXPECT(!waiting.poll(ws));
      KJ_EXPECT(node.published == before + 1 && callbacks == 2);
      KJ_EXPECT((removeAlarm ? node.alarmDue == kj::none : KJ_REQUIRE_NONNULL(node.alarmDue) == 13000));
      KJ_EXPECT(scheduler.confirmed == alarm);
      reply.fulfiller->fulfill();
      waiting.wait(ws);
      KJ_EXPECT(scheduler.confirmed == (removeAlarm ? kj::Maybe<kj::Date>() : alarm));
      KJ_EXPECT(connection.run("PRAGMA foreign_keys").getInt(0) == 1);
      KJ_EXPECT(connection.run("PRAGMA journal_mode").getText(0) == "wal"_kj);
      KJ_EXPECT(connection.hasWalAdmission());
      auto read = actor.get(kj::str("key"), {});
      KJ_EXPECT(KJ_REQUIRE_NONNULL(read.tryGet<kj::Maybe<ActorSqlite::Value>>()) == kj::none);
    }
    auto reopened = node.open(vfs);
    KJ_EXPECT(reopened->run("PRAGMA integrity_check").getText(0) == "ok"_kj);
    KJ_EXPECT(reopened->run("SELECT count(*) FROM sqlite_schema WHERE "
        "name NOT GLOB 'sqlite_*' AND name != '_cf_METADATA'").getInt(0) == 0);
    SqliteMetadata metadata(*reopened);
    KJ_EXPECT(metadata.getAlarm() == (removeAlarm ? kj::Maybe<kj::Date>() : alarm));
    if (removeAlarm) {
      metadata.setAlarm(alarm, false);
      KJ_EXPECT(metadata.getAlarmName() == kj::none);
    } else {
      KJ_EXPECT(KJ_REQUIRE_NONNULL(metadata.getAlarmName()) == "room"_kj);
    }
  }
}

KJ_TEST("guarded deleteAll checks the subtree before writing and holds it through confirmation") {
  kj::EventLoop loop;
  kj::WaitScope ws(loop);
  auto dir = kj::newInMemoryDirectory(kj::systemPreciseCalendarClock());
  Db::Vfs vfs(*dir);
  Node node;
  struct Tree final: ActorSqlite::Hooks {
    bool stored = true;
    uint holds = 0;
    uint confirmations = 0;
    void guardedClearConfirmed() override {
      KJ_REQUIRE(holds == 1);
      ++confirmations;
    }
    kj::Own<void> beginGuardedClear() override {
      KJ_REQUIRE(!stored, "stored descendant");
      KJ_REQUIRE(!holds, "second ticket for one implicit transaction");
      ++holds;
      return kj::heap(kj::defer([this] { --holds; }));
    }
  } tree;
  OutputGate gate;
  auto db = node.open(vfs);
  db->run("CREATE TABLE retained(v); INSERT INTO retained VALUES(42)");
  auto& connection = *db;
  auto reply = kj::newPromiseAndFulfiller<void>();
  ActorSqlite actor(kj::mv(db), gate, [&](SpanParent) {
    return kj::mv(reply.promise);
  }, tree);
  auto before = node.published;
  KJ_EXPECT_THROW_MESSAGE("Descendant facets may already be deleted", actor.deleteAll({}, nullptr));
  KJ_EXPECT(!actor.isCommitScheduled() && !tree.holds && !gate.isBroken());
  KJ_EXPECT(connection.run("SELECT v FROM retained").getInt(0) == 42);
  KJ_EXPECT(node.published == before);

  tree.stored = false;
  auto cleared = actor.deleteAll({}, nullptr);
  actor.deleteAll({}, nullptr);  // Drop the second caller's promise.
  KJ_REQUIRE(tree.holds == 1);
  auto& confirmation = KJ_REQUIRE_NONNULL(cleared.backpressure);
  KJ_EXPECT(!confirmation.poll(ws));
  KJ_EXPECT(node.published == before + 1 && tree.holds == 1 && !tree.confirmations);
  reply.fulfiller->fulfill();
  confirmation.wait(ws);
  KJ_EXPECT(!tree.holds && tree.confirmations == 1);
  tree.stored = true;
  KJ_EXPECT_THROW_MESSAGE("Descendant facets may already be deleted", actor.deleteAll({}, nullptr));
  KJ_EXPECT(node.published == before + 1);
}

KJ_TEST("guarded deleteAll clears repeated writes in one turn and admits even an empty clear") {
  kj::EventLoop loop;
  kj::WaitScope ws(loop);
  auto dir = kj::newInMemoryDirectory(kj::systemPreciseCalendarClock());
  Db::Vfs vfs(*dir);
  Node node;
  uint callbacks = 0;
  {
    OutputGate gate;
    auto db = node.open(vfs);
    auto& connection = *db;
    ActorSqlite actor(kj::mv(db), gate, [&](SpanParent) -> kj::Promise<void> {
      ++callbacks;
      return kj::READY_NOW;
    });
    actor.put(kj::str("a"), kj::heapArray("one"_kj.asBytes()), {}, nullptr);
    auto first = actor.deleteAll({}, nullptr);
    actor.put(kj::str("b"), kj::heapArray("two"_kj.asBytes()), {}, nullptr);
    auto second = actor.deleteAll({}, nullptr);
    gate.wait(nullptr).wait(ws);
    KJ_EXPECT(first.count.wait(ws) == 1 && second.count.wait(ws) == 1);
    KJ_EXPECT(node.published == 1 && callbacks == 1);
    KJ_EXPECT(connection.run("SELECT name FROM sqlite_schema").isDone());
    actor.deleteAll({}, nullptr);
    gate.wait(nullptr).wait(ws);
    KJ_EXPECT(node.published == 2 && callbacks == 2);
    actor.put(kj::str("c"), kj::heapArray("three"_kj.asBytes()), {}, nullptr);
    gate.wait(nullptr).wait(ws);
    KJ_EXPECT(node.published == 3 && callbacks == 3);
  }
  auto db = node.open(vfs);
  KJ_EXPECT(db->run("SELECT count(*) FROM _cf_KV").getInt(0) == 1);
  KJ_EXPECT(db->run("SELECT key FROM _cf_KV").getText(0) == "c"_kj);
}

KJ_TEST("rolling back a guarded clear restores cached tables and the prior alarm") {
  auto dir = kj::newInMemoryDirectory(kj::systemPreciseCalendarClock());
  Db::Vfs vfs(*dir);
  Node node;
  auto db = node.open(vfs);
  SqliteKv kv(*db);
  SqliteMetadata metadata(*db);
  auto alarm = kj::UNIX_EPOCH + kj::SECONDS;
  kv.put("key"_kj, "value"_kj.asBytes());
  metadata.setAlarm(alarm, false);
  const auto before = node.published;
  db->run("BEGIN");
  KJ_EXPECT(kv.deleteAll() == 1);
  KJ_EXPECT(!kv.get("key"_kj, [](auto) {}));
  KJ_EXPECT(metadata.getAlarm() == kj::none);
  db->run("ROLLBACK");
  KJ_EXPECT(node.published == before);
  KJ_EXPECT(kv.get("key"_kj, [](auto v) { KJ_EXPECT(v == "value"_kj.asBytes()); }));
  KJ_EXPECT(metadata.getAlarm() == alarm);
}

KJ_TEST("synchronous failure after dropping a view fences the partial guarded clear") {
  kj::EventLoop loop;
  kj::WaitScope ws(loop);
  auto dir = kj::newInMemoryDirectory(kj::systemPreciseCalendarClock());
  Db::Vfs vfs(*dir);
  Node node;
  uint callbacks = 0;
  const auto table = kj::str("original", kj::repeat('x', 256));
  auto read = kj::str("SELECT id FROM ", table);
  {
    OutputGate gate;
    auto db = node.open(vfs);
    auto setup = kj::str("CREATE TABLE ", table, "(id INTEGER); INSERT INTO ", table,
        " VALUES(42); CREATE VIEW restored AS SELECT 42 AS id");
    db->run({.regulator = Db::TRUSTED}, setup);
    auto& connection = *db;
    ActorSqlite actor(kj::mv(db), gate, [&](SpanParent) -> kj::Promise<void> {
      ++callbacks;
      return kj::READY_NOW;
    });
    auto before = node.published;
    bool droppedView = false;
    sqlite3_trace_v2(connection, SQLITE_TRACE_STMT,
        [](unsigned, void* arg, void*, void* sql) -> int {
      if (kj::StringPtr(static_cast<const char*>(sql)).startsWith("DROP VIEW"_kj)) {
        *static_cast<bool*>(arg) = true;
      }
      return 0;
    }, &droppedView);
    // The view can be dropped. The generated DROP TABLE is too long.
    auto limit = sqlite3_limit(connection, SQLITE_LIMIT_SQL_LENGTH, 192);
    auto error = kj::runCatchingExceptions([&] { actor.deleteAll({}, nullptr); });
    sqlite3_limit(connection, SQLITE_LIMIT_SQL_LENGTH, limit);
    sqlite3_trace_v2(connection, 0, nullptr, nullptr);
    KJ_REQUIRE(error != kj::none && droppedView);
    KJ_EXPECT(kj::runCatchingExceptions([&] {
      actor.put(kj::str("later"), kj::heapArray("value"_kj.asBytes()), {}, nullptr);
    }) != kj::none);
    KJ_EXPECT(kj::runCatchingExceptions([&] { gate.wait(nullptr).wait(ws); }) != kj::none);
    KJ_EXPECT(gate.isBroken() && callbacks == 0 && node.published == before);
  }
  auto reopened = node.open(vfs);
  KJ_EXPECT(reopened->run({.regulator = Db::TRUSTED}, read).getInt(0) == 42);
  auto view = reopened->run("SELECT sql FROM sqlite_schema WHERE name='restored'");
  KJ_REQUIRE(!view.isDone());
  KJ_EXPECT(view.getText(0) == "CREATE VIEW restored AS SELECT 42 AS id"_kj);
  KJ_EXPECT(reopened->run("PRAGMA integrity_check").getText(0) == "ok"_kj);
}

KJ_TEST("a guarded clear shrinks to page one with or without auto vacuum") {
  for (bool compact: {false, true}) {
    auto dir = kj::newInMemoryDirectory(kj::systemPreciseCalendarClock());
    Db::Vfs vfs(*dir);
    Node node;
    if (!compact) {
      // Reopen an existing database with a free list. Opening a writer
      // must not silently change the page layout of a recovered file.
      Db seed(vfs, kj::Path({"data"}), CREATE);
      seed.run("PRAGMA page_size=1024; PRAGMA auto_vacuum=NONE; CREATE TABLE seed(x)");
    }
    auto populate = [](Db& db) {
      db.run("BEGIN; CREATE TABLE data(value BLOB); "
             "INSERT INTO data VALUES(randomblob(131072)); COMMIT");
    };
    uint pages;
    uint cleared;
    {
      auto db = node.open(vfs);
      KJ_REQUIRE(db->run("PRAGMA auto_vacuum").getInt(0) == int(compact));
      populate(*db);
      pages = db->run("PRAGMA page_count").getInt(0);
      KJ_REQUIRE(pages > 128 && pages == node.after);
      auto before = node.committed;
      auto bytes = kj::heapArray(db->run("SELECT value FROM data").getBlob(0));
      KJ_EXPECT(sqlite3_coworkerd_empty_wal(*db) == SQLITE_MISUSE);
      db->run("BEGIN IMMEDIATE");
      KJ_EXPECT(sqlite3_coworkerd_empty_wal(*db) == SQLITE_MISUSE);
      db->clearInTransaction();
      node.action = Node::REFUSE;
      KJ_EXPECT_THROW_MESSAGE("pending bytes", db->run("COMMIT"));
      node.action = Node::ACCEPT;
      KJ_REQUIRE(node.committed == before && node.before == pages && node.after == 1);
      auto restored = db->run("SELECT value FROM data");
      KJ_REQUIRE(!restored.isDone() && restored.getBlob(0) == bytes.asPtr());
      restored.nextRow();
      KJ_EXPECT(db->run("PRAGMA integrity_check").getText(0) == "ok"_kj);

      db->run("BEGIN");
      db->clearInTransaction();
      db->run("COMMIT");
      cleared = db->run("PRAGMA page_count").getInt(0);
      KJ_EXPECT(node.committed == before + 1 && node.before == pages && node.after == cleared);
      auto free = db->run("PRAGMA freelist_count").getInt(0);
      KJ_EXPECT(cleared == 1 && free == 0);
    }
    auto reopened = node.open(vfs);
    KJ_REQUIRE(reopened->run("SELECT name FROM sqlite_schema").isDone());
    KJ_EXPECT(reopened->run("PRAGMA page_count").getInt(0) == cleared);
    KJ_EXPECT(reopened->run("PRAGMA auto_vacuum").getInt(0) == int(compact));
    populate(*reopened);
    KJ_EXPECT(node.before == cleared && node.after <= pages);
    KJ_EXPECT(reopened->run("SELECT length(value) FROM data").getInt(0) == 131072);
    KJ_EXPECT(reopened->run("PRAGMA integrity_check").getText(0) == "ok"_kj);
  }
}

KJ_TEST("guarded deleteAll refusal leaves the original database and no replication") {
  kj::EventLoop loop;
  kj::WaitScope ws(loop);
  auto dir = kj::newInMemoryDirectory(kj::systemPreciseCalendarClock());
  Db::Vfs vfs(*dir);
  Node node;
  uint callbacks = 0;
  {
    OutputGate gate;
    auto db = node.open(vfs);
    db->run("CREATE TABLE original(id INTEGER); INSERT INTO original VALUES(42)");
    auto& connection = *db;
    struct Tree final: ActorSqlite::Hooks {
      bool closed = false;
      kj::Own<void> beginGuardedClear() override {
        closed = true;
        return kj::heap(kj::defer([this] { closed = false; }));
      }
    } tree;
    ActorSqlite actor(kj::mv(db), gate, [&](SpanParent) -> kj::Promise<void> {
      ++callbacks;
      return kj::READY_NOW;
    }, tree);
    const auto before = node.published;
    node.action = Node::REFUSE;
    auto result = actor.deleteAll({}, nullptr);
    KJ_REQUIRE(tree.closed);
    auto error = kj::runCatchingExceptions([&] { KJ_REQUIRE_NONNULL(result.backpressure).wait(ws); });
    auto message = KJ_REQUIRE_NONNULL(error).getDescription();
    KJ_EXPECT(message.contains("Descendant facets may already be deleted"_kj));
    KJ_EXPECT(!message.contains("pending bytes"_kj));
    KJ_EXPECT(!tree.closed);
    KJ_EXPECT_THROW_MESSAGE("pending bytes", gate.wait(nullptr).wait(ws));
    KJ_EXPECT(gate.isBroken() && callbacks == 0 && node.published == before);
    KJ_EXPECT(connection.run("SELECT id FROM original").getInt(0) == 42);
  }
  node.action = Node::ACCEPT;
  auto reopened = node.open(vfs);
  KJ_EXPECT(reopened->run("SELECT id FROM original").getInt(0) == 42);
}

KJ_TEST("discarded RETURNING publishes before the next statement even without admission") {
  for (bool guarded: {false, true}) {
    for (bool multi: {false, true}) {
      for (bool lost: {false, true}) {
        auto dir = kj::newInMemoryDirectory(kj::systemPreciseCalendarClock());
        Db::Vfs vfs(*dir);
        Node node;
        Db db(vfs, kj::Path({"data"}), CREATE);
        db.run("PRAGMA page_size=1024; PRAGMA journal_mode=WAL; CREATE TABLE t(id INTEGER)");
        if (guarded) {
          db.setWalAdmission({kj::str("namespace"), kj::str("object"), 0},
              [&](const Db::WalProposal& p) { return node.decide(p); });
        }
        db.setWalHook(&Node::observe, &node);
        node.action = lost ? Node::LOSE_REPLY : Node::ACCEPT;
        auto error = kj::runCatchingExceptions([&] {
          if (multi) {
            db.run("INSERT INTO t VALUES(1) RETURNING id; INSERT INTO t VALUES(2)");
          } else {
            db.run("INSERT INTO t VALUES(1) RETURNING id");
          }
        });
        const uint commits = multi && !lost ? 2 : 1;
        KJ_EXPECT(node.published == commits, guarded, multi, lost);
        KJ_EXPECT(node.committed == (guarded ? commits : 0) && node.rolledBack == 0);
        if (lost) {
          KJ_EXPECT(KJ_REQUIRE_NONNULL(error).getDescription().contains("not confirmed"_kj));
        } else {
          KJ_EXPECT(error == kj::none, error);
        }
        node.action = Node::ACCEPT;
        KJ_EXPECT(db.run("SELECT count(*) FROM t").getInt(0) == int(commits));
        KJ_EXPECT(node.published == commits);
        db.run("INSERT INTO t VALUES(3)");
        KJ_EXPECT(node.published == commits + 1);
        // Closing with an outstanding cursor uses finalize directly.
        // Guarded connections veto this write during shutdown.
        auto cursor = db.run("INSERT INTO t VALUES(4) RETURNING id");
        db.close();
        KJ_EXPECT(node.published == commits + (guarded ? 1 : 2));
      }
    }
  }
}

KJ_TEST("lost RETURNING confirmation during unwind preserves both the commit and original error") {
  for (bool guarded: {false, true}) {
    auto dir = kj::newInMemoryDirectory(kj::systemPreciseCalendarClock());
    Db::Vfs vfs(*dir);
    Node node;
    Db db(vfs, kj::Path({"data"}), CREATE);
    db.run("PRAGMA page_size=1024; PRAGMA journal_mode=WAL; CREATE TABLE t(id INTEGER)");
    if (guarded) {
      db.setWalAdmission({kj::str("namespace"), kj::str("object"), 0},
          [&](const Db::WalProposal& p) { return node.decide(p); });
    }
    uint calls = 0;
    db.setWalHook([](void* arg, sqlite3*, const char*, int) {
      return ++*static_cast<uint*>(arg) == 1 ? SQLITE_ERROR : SQLITE_OK;
    }, &calls);
    auto statement = db.prepare("INSERT INTO t VALUES(?) RETURNING id");
    auto unwind = [&] {
      auto cursor = statement.run(1);
      KJ_REQUIRE(!cursor.isDone());
      KJ_FAIL_REQUIRE("original error");
    };
    KJ_EXPECT_THROW_MESSAGE("original error", unwind());
    KJ_EXPECT(calls == 1 && node.rolledBack == 0);
    KJ_EXPECT(db.run("SELECT id FROM t").getInt(0) == 1 && calls == 1);
    statement.run(2);
    KJ_EXPECT(db.run("SELECT sum(id) FROM t").getInt(0) == 3 && calls == 2);
    KJ_EXPECT(node.committed == (guarded ? 2 : 0));
  }
}

KJ_TEST("a veto during RETURNING cleanup preserves the exception and the SQLite memory account") {
  auto dir = kj::newInMemoryDirectory(kj::systemPreciseCalendarClock());
  Db::Vfs vfs(*dir);
  Node node;
  auto db = node.open(vfs);
  db->run("CREATE TABLE t(id INTEGER)");
  node.action = Node::REFUSE;
  auto sql = kj::str("INSERT INTO t VALUES(1) RETURNING id /*", kj::repeat('x', 16384), "*/");
  // Warm the pager and error-reporting paths before comparing charges.
  KJ_EXPECT_THROW_MESSAGE("pending bytes", db->run({.regulator = Db::TRUSTED}, sql));
  const auto before = db->getSqliteMemoryBytes();
  KJ_REQUIRE(before > 0);
  for (uint i = 0; i < 4; ++i) {
    KJ_EXPECT_THROW_MESSAGE("pending bytes", db->run({.regulator = Db::TRUSTED}, sql));
    KJ_EXPECT(db->getSqliteMemoryBytes() == before);
  }
  auto unwind = [&] {
    auto cursor = db->run({.regulator = Db::TRUSTED}, sql);
    KJ_REQUIRE(!cursor.isDone());
    KJ_FAIL_REQUIRE("original error");
  };
  KJ_EXPECT_THROW_MESSAGE("original error", unwind());
  KJ_EXPECT(db->getSqliteMemoryBytes() == before);
  KJ_EXPECT(node.requests == 7 && node.published == 1);
  node.action = Node::ACCEPT;
  db->run("INSERT INTO t VALUES(2)");
  KJ_EXPECT(db->run("SELECT sum(id) FROM t").getInt(0) == 2);
  db->close();
  KJ_EXPECT(db->getSqliteMemoryBytes() == 0);
}

// Fail the write after SQLite has written a complete first commit frame.
// Use the real WAL file and leave the database and WAL index IO untouched.
struct WalFault: sqlite3_io_methods {
  const sqlite3_io_methods* original;
  sqlite3_int64 start = 0;
  mutable uint markers = 0;
  mutable bool failed = false;
  mutable bool removed = false;
  mutable bool synced = false;
  enum Failure { QUOTA, SPILL, WRITE, WRITE_AND_TRUNCATE, WRITE_AND_SYNC };
  Failure failure;

  WalFault(sqlite3_file* file, Failure failure)
      : sqlite3_io_methods(*file->pMethods),
        original(file->pMethods),
        failure(failure) {
    xWrite = [](sqlite3_file* file, const void* data, int size, sqlite3_int64 offset) {
      auto& fault = *static_cast<const WalFault*>(file->pMethods);
      if (offset == fault.start && size == 24) ++fault.markers;
      if (fault.failure != QUOTA && fault.failure != SPILL && offset >= fault.start + 4120) {
        fault.failed = true;
        return SQLITE_IOERR_WRITE;
      }
      return fault.original->xWrite(file, data, size, offset);
    };
    xTruncate = [](sqlite3_file* file, sqlite3_int64 size) {
      auto& fault = *static_cast<const WalFault*>(file->pMethods);
      if (fault.failure == WRITE_AND_TRUNCATE) return SQLITE_IOERR_TRUNCATE;
      int rc = fault.original->xTruncate(file, size);
      if (fault.failed && rc == SQLITE_OK && size == fault.start) fault.removed = true;
      return rc;
    };
    xSync = [](sqlite3_file* file, int flags) {
      auto& fault = *static_cast<const WalFault*>(file->pMethods);
      if (fault.failed && fault.failure == WRITE_AND_SYNC) return SQLITE_IOERR_FSYNC;
      int rc = fault.original->xSync(file, flags);
      if (fault.removed && rc == SQLITE_OK) fault.synced = true;
      return rc;
    };
    file->pMethods = this;
  }
};

KJ_TEST("WAL padding failures report rollback only after removing the commit marker") {
  constexpr uint PAGE_SIZE = 4096;
  using enum WalFault::Failure;
  for (auto failure: {QUOTA, SPILL, WRITE, WRITE_AND_TRUNCATE, WRITE_AND_SYNC}) {
    const bool capped = failure == QUOTA || failure == SPILL;
    const bool uncertain = failure == WRITE_AND_TRUNCATE || failure == WRITE_AND_SYNC;
    for (bool restart: {true, false}) {
      constexpr uint FRAME_SIZE = PAGE_SIZE + 24;
      SqliteSpillBudget process(4 * FRAME_SIZE);
      Db::WalTransactionLimit limit(failure == QUOTA ? FRAME_SIZE : 4 * FRAME_SIZE, process,
          failure == SPILL ? FRAME_SIZE + 32 : 4 * FRAME_SIZE);
      limit.setPageSize(PAGE_SIZE);
      auto dir = kj::newInMemoryDirectory(kj::systemPreciseCalendarClock());
      Node node;
      uint calls = 0, rollbacks = 0;
      uint64_t publishedLength = 0;
      {
        Db::Vfs vfs(*dir, {.deviceCharacteristics = 0, .walTransactionLimit = &limit});
        Db db(vfs, kj::Path({"data"}), CREATE);
        db.run("PRAGMA page_size=4096; PRAGMA journal_mode=WAL; PRAGMA synchronous=FULL");
        // An uncertain writer must preserve the WAL on close by itself.
        if (!uncertain) {
          KJ_REQUIRE(
              sqlite3_db_config(db, SQLITE_DBCONFIG_NO_CKPT_ON_CLOSE, 1, nullptr) == SQLITE_OK);
        }
        db.run("CREATE TABLE t(id INTEGER)");
        if (restart) {
          KJ_REQUIRE(db.run("PRAGMA wal_checkpoint(RESTART)").getInt(0) == 0);
        } else {
          publishedLength = dir->openFile(kj::Path({"data-wal"}))->stat().size;
        }
        sqlite3_file* file = nullptr;
        KJ_REQUIRE(
            sqlite3_file_control(db, "main", SQLITE_FCNTL_JOURNAL_POINTER, &file) == SQLITE_OK);
        WalFault fault(file, failure);
        KJ_DEFER(file->pMethods = fault.original);
        db.setWalAdmission({kj::str("namespace"), kj::str("object"), 0},
            [&](const Db::WalProposal& p) -> Db::WalDecision {
          KJ_EXPECT((p.firstFrame == 1) == restart && p.frameCount == 2 && p.pageSize == PAGE_SIZE);
          fault.start = 32 + (p.firstFrame - 1) * 4120;
          struct CheckedHold final: Node::Hold {
            WalFault& fault;
            CheckedHold(Node& node, WalFault& fault): Hold(node), fault(fault) {}
            void settle(Db::WalOutcome outcome) noexcept override {
              // Observe the completion of both IO operations at settlement.
              // Checking only the recovered image would miss an early release.
              if (fault.failure == WalFault::WRITE) {
                KJ_EXPECT(fault.removed && fault.synced);
              }
              Hold::settle(outcome);
            }
          };
          return {p.attempt, kj::Own<Db::WalReservation>(kj::heap<CheckedHold>(node, fault))};
        });
        db.setWalHook([](void* arg, sqlite3*, const char*, int) {
          ++*static_cast<uint*>(arg);
          return SQLITE_OK;
        }, &calls);
        limit.begin();
        db.run("BEGIN; INSERT INTO t VALUES(1)");
        db.onRollback([&] { ++rollbacks; });
        auto write = [&] { db.run("COMMIT"); };
        if (uncertain) {
          KJ_EXPECT_THROW_MESSAGE("WAL recovery required", write());
          KJ_EXPECT(node.issued == 1 && node.uncertain == 1 && node.rolledBack == 0);
          KJ_EXPECT(node.committed == 0 && calls == 0 && db.observedCriticalError());
          KJ_EXPECT_THROW_MESSAGE("WAL recovery required", db.run("INSERT INTO t VALUES(2)"));
          // The shipper checkpoints through SQLite directly, outside step().
          file->pMethods = fault.original;
          auto scope = db.enterMemoryScope();
          KJ_EXPECT(sqlite3_wal_checkpoint_v2(
                        db, "main", SQLITE_CHECKPOINT_TRUNCATE, nullptr, nullptr) != SQLITE_OK);
        } else {
          KJ_EXPECT_THROW(FAILED, write());
          KJ_EXPECT(limit.wasRefused() == (failure == QUOTA));
          KJ_EXPECT(limit.wasSpillRefused() == (failure == SPILL));
          KJ_EXPECT(node.issued == 1 && node.rolledBack == 1 && node.committed == 0 && calls == 0);
        }
        db.rollbackWalTransaction();
        limit.end(db, true);
        if (!uncertain) KJ_EXPECT(db.run("SELECT count(*) FROM t").getInt(0) == 0);
        KJ_EXPECT(rollbacks == (uncertain ? 0 : 1));
        KJ_EXPECT(process.getUsed() == 0);
        KJ_EXPECT(fault.markers == (capped ? 0 : 1) && fault.failed == !capped);
      }
      // Keep both files, discard the WAL index and force frame recovery.
      KJ_REQUIRE(dir->exists(kj::Path({"data-wal"})));
      Db::Vfs fresh(*dir);
      if (uncertain) {
        auto open = [&] {
          Db ordinary(fresh, kj::Path({"data"}), CREATE);
          ordinary.run("SELECT count(*) FROM t");
        };
        KJ_EXPECT_THROW(FAILED, open());
        auto wal = dir->openFile(kj::Path({"data-wal"}), kj::WriteMode::MODIFY);
        // A failed truncate can leave a complete, replayable marker.
        // Only the known published prefix is eligible for recovery.
        KJ_EXPECT(
            (wal->stat().size >= publishedLength + FRAME_SIZE) == (failure == WRITE_AND_TRUNCATE));
        wal->truncate(publishedLength);
        wal->sync();
      }
      Db reopened(fresh, kj::Path({"data"}), CREATE);
      if (uncertain) sqlite3_coworkerd_verify_wal(reopened, 1);
      KJ_EXPECT(reopened.run("SELECT count(*) FROM t").getInt(0) == 0, restart, failure);
      KJ_EXPECT(node.issued == 1 && node.rolledBack + node.uncertain == 1 && calls == 0);
      if (!uncertain) {
        reopened.run("INSERT INTO t VALUES(2)");
        KJ_EXPECT(reopened.run("SELECT sum(id) FROM t").getInt(0) == 2);
      }
    }
  }
}

KJ_TEST("OR FAIL publishes a partial commit and preserves the statement error") {
  for (bool guarded: {false, true}) {
    for (bool lost: {false, true}) {
      auto dir = kj::newInMemoryDirectory(kj::systemPreciseCalendarClock());
      Db::Vfs vfs(*dir);
      Node node;
      Db db(vfs, kj::Path({"data"}), CREATE);
      db.run("PRAGMA page_size=1024; PRAGMA journal_mode=WAL");
      if (guarded) {
        db.setWalAdmission({kj::str("namespace"), kj::str("object"), 0},
            [&](const Db::WalProposal& p) { return node.decide(p); });
      }
      db.setWalHook(&Node::observe, &node);
      db.run("CREATE TABLE t(x INTEGER PRIMARY KEY)");
      KJ_REQUIRE(node.published == 1);
      node.action = lost ? Node::LOSE_REPLY : Node::ACCEPT;
      auto error =
          kj::runCatchingExceptions([&] { db.run("INSERT OR FAIL INTO t VALUES(1),(1)"); });
      auto message = KJ_REQUIRE_NONNULL(error).getDescription();
      KJ_EXPECT(message.contains("UNIQUE constraint failed"_kj), message);
      KJ_EXPECT(message.contains("not confirmed"_kj) == lost, message);
      KJ_EXPECT(node.published == 2, guarded, lost);
      KJ_EXPECT(node.committed == (guarded ? 2 : 0) && node.rolledBack == 0);
      KJ_EXPECT(db.run("SELECT sum(x) FROM t").getInt(0) == 1 && node.published == 2);
      // ABORT rolls back all rows of the statement. A constraint by itself
      // is not evidence that the pager committed anything.
      auto aborted = kj::runCatchingExceptions([&] { db.run("INSERT INTO t VALUES(2),(1)"); });
      auto abortMessage = KJ_REQUIRE_NONNULL(aborted).getDescription();
      KJ_EXPECT(abortMessage.contains("UNIQUE constraint failed"_kj));
      KJ_EXPECT(!abortMessage.contains("not confirmed"_kj));
      KJ_EXPECT(node.published == 2 && node.requests == (guarded ? 2 : 0));
      if (guarded) {
        node.action = Node::REFUSE;
        KJ_EXPECT_THROW_MESSAGE("pending bytes", db.run("INSERT OR FAIL INTO t VALUES(2),(1)"));
        KJ_EXPECT(node.requests == 3 && node.published == 2);
      }
      node.action = Node::ACCEPT;
      db.run("INSERT INTO t VALUES(3)");
      KJ_EXPECT(node.published == 3 && node.committed == (guarded ? 3 : 0));
      KJ_EXPECT(db.run("SELECT sum(x) FROM t").getInt(0) == 4);
    }
  }
}

KJ_TEST("an uncertain alarm write retires the actor and stops suspended replication") {
  struct Scheduler: ActorSqlite::Hooks {
    bool confirmed = false;
    bool hasConfirmedAlarmScheduler() const override {
      return confirmed;
    }
    kj::Own<kj::PromiseFulfiller<void>> pending;
    kj::Promise<void> scheduleRun(kj::Maybe<kj::Date>, kj::Promise<void>) override {
      auto pair = kj::newPromiseAndFulfiller<void>();
      pending = kj::mv(pair.fulfiller);
      return kj::mv(pair.promise);
    }
    void resume() {
      KJ_REQUIRE(pending.get() != nullptr);
      auto active = kj::mv(pending);
      active->fulfill();
    }
  };
  kj::EventLoop loop;
  kj::WaitScope ws(loop);
  // Suspend after the first scheduleRun, or after a second commit forces
  // another pass through the earlier-alarm loop. The idle case uses the
  // node scheduler, which can cancel a mismatched alarm without a wait.
  for (uint pause: {0u, 1u, 2u}) {
    auto dir = kj::newInMemoryDirectory(kj::systemPreciseCalendarClock());
    Node node;
    Scheduler hooks;
    hooks.confirmed = pause == 0;
    uint shipped = 0;
    auto confirm = [&](SpanParent) -> kj::Promise<void> {
      ++shipped;
      return kj::READY_NOW;
    };
    const auto previous = kj::UNIX_EPOCH + kj::MILLISECONDS;
    kj::Array<kj::byte> published;
    {
      Db::Vfs vfs(*dir, {.deviceCharacteristics = 0});
      OutputGate gate;
      auto handle = kj::heap<Db>(vfs, kj::Path({"data"}), CREATE);
      auto& db = *handle;
      db.run("PRAGMA page_size=4096; PRAGMA journal_mode=WAL; PRAGMA synchronous=FULL");
      ActorSqlite actor(kj::mv(handle), gate, confirm, hooks);
      auto change = [&](kj::Date value) {
        auto txn = KJ_REQUIRE_NONNULL(
            actor.startTransaction().tryGet<kj::Own<ActorCacheInterface::Transaction>>());
        txn->setAlarm(value, {}, nullptr);
        txn->commit();
      };
      change(pause == 2 ? previous + kj::MILLISECONDS : previous);
      if (hooks.confirmed) {
        gate.wait(nullptr).wait(ws);
        KJ_REQUIRE(actor.confirmedAlarmTime() == previous);
      } else if (pause == 2) {
        change(previous);
        hooks.resume();
        ws.poll();
      }
      KJ_REQUIRE(shipped == (pause == 0 ? 1 : 0));
      sqlite3_file* file = nullptr;
      KJ_REQUIRE(
          sqlite3_file_control(db, "main", SQLITE_FCNTL_JOURNAL_POINTER, &file) == SQLITE_OK);
      published = dir->openFile(kj::Path({"data-wal"}))->readAllBytes();
      WalFault fault(file, WalFault::WRITE_AND_SYNC);
      KJ_DEFER(file->pMethods = fault.original);
      db.setWalAdmission({kj::str("namespace"), kj::str("object"), 0},
          [&](const Db::WalProposal& p) -> Db::WalDecision {
        KJ_REQUIRE(p.pageSize == 4096 && p.frameCount == 2);
        fault.start = 32 + (p.firstFrame - 1) * 4120;
        return {p.attempt, kj::Own<Db::WalReservation>(kj::heap<Node::Hold>(node))};
      });
      auto failWrite = [&] {
        KJ_EXPECT_THROW_MESSAGE("WAL recovery required", change(previous + 2 * kj::MILLISECONDS));
        KJ_REQUIRE(node.uncertain == 1);
      };
      if (hooks.confirmed) {
        // A waiter captures only earlier locks. Reproduce the alarm HTTP
        // mismatch check after a later RELEASE has retired this instance.
        bool resumed = false;
        auto notDue = gate.wait(nullptr).then([&] {
          resumed = true;
          return actor.confirmedAlarmTime() != previous + kj::MILLISECONDS;
        });
        failWrite();
        KJ_EXPECT(!resumed);
        KJ_EXPECT_THROW_MESSAGE("WAL recovery required", notDue.wait(ws));
        KJ_EXPECT(resumed);
      } else {
        failWrite();
      }
      KJ_EXPECT_THROW_MESSAGE("WAL recovery required", actor.getAlarm({}));
      if (hooks.confirmed) {
        // Neither a cancellation nor a replacement time can be inferred
        // from this instance. Check both abandon paths before reopening.
        KJ_EXPECT_THROW_MESSAGE(
            "WAL recovery required", actor.armAlarmHandler(previous, nullptr, previous));
        KJ_EXPECT_THROW_MESSAGE("WAL recovery required", actor.abandonAlarm(previous).wait(ws));
        KJ_EXPECT_THROW_MESSAGE(
            "WAL recovery required", actor.abandonAlarm(previous + kj::MILLISECONDS).wait(ws));
      } else {
        hooks.resume();
      }
      ws.poll();
      KJ_EXPECT_THROW_MESSAGE("WAL recovery required", gate.wait(nullptr).wait(ws));
      KJ_EXPECT(gate.isBroken());
      KJ_EXPECT(shipped == (pause == 0 ? 1 : 0), pause);
    }
    Db::Vfs fresh(*dir);
    KJ_EXPECT_THROW(
        FAILED, kj::heap<Db>(fresh, kj::Path({"data"}), CREATE)->run("PRAGMA page_count"));
    // The test owns the entire prior history. Verify and finish the
    // interrupted sync under exclusive ownership before serving alarms.
    auto wal = dir->openFile(kj::Path({"data-wal"}), kj::WriteMode::MODIFY);
    KJ_REQUIRE(wal->readAllBytes() == published.asPtr());
    wal->sync();
    dir->remove(Db::walFencePath(kj::Path({"data-wal"})));
    OutputGate gate;
    ActorSqlite actor(kj::heap<Db>(fresh, kj::Path({"data"}), CREATE), gate, confirm, hooks);
    auto alarm = actor.getAlarm({});
    KJ_EXPECT(KJ_REQUIRE_NONNULL(alarm.tryGet<kj::Maybe<kj::Date>>()) == previous);
    if (hooks.confirmed) {
      KJ_EXPECT(actor.abandonAlarm(previous + kj::MILLISECONDS).wait(ws) == previous);
      auto armed = actor.armAlarmHandler(previous, nullptr, previous);
      KJ_REQUIRE(armed.is<ActorSqlite::RunAlarmHandler>());
      actor.cancelDeferredAlarmDeletion();
    }
  }
}

KJ_TEST("a progress interrupt after COMMIT or RELEASE cannot undo a published WAL") {
  for (bool release: {false, true}) {
    for (bool directHook: {false, true}) {
      for (bool lost: {false, true}) {
        auto dir = kj::newInMemoryDirectory(kj::systemPreciseCalendarClock());
        Node node;
        Db::WalTransactionLimit limit(128 * FRAME);
        limit.setPageSize(PAGE);
        {
          Db::Vfs vfs(*dir, {.walTransactionLimit = &limit});
          auto db = node.open(vfs);
          db->run("CREATE TABLE t(x INTEGER PRIMARY KEY)");
          // A direct hook also exercises settlement without the wrapper's
          // secondary observation of the same commit.
          if (directHook) sqlite3_wal_hook(*db, &Node::publish, &node);
          node.action = lost ? Node::LOSE_REPLY : Node::ACCEPT;
          limit.begin();
          if (release)
            db->run("SAVEPOINT outer_tx");
          else
            db->run("BEGIN");
          db->run("INSERT INTO t VALUES(1)");
          uint rollbacks = 0;
          db->onRollback([&] { ++rollbacks; });
          sqlite3_progress_handler(*db, 1,
              [](void* arg) { return static_cast<Node*>(arg)->committed == 2 ? 1 : 0; }, &node);
          auto error = kj::runCatchingExceptions([&] {
            if (release)
              db->run("RELEASE outer_tx");
            else
              db->run("COMMIT");
          });
          sqlite3_progress_handler(*db, 0, nullptr, nullptr);
          auto message = KJ_REQUIRE_NONNULL(error).getDescription();
          KJ_EXPECT(message.contains("SQLITE_INTERRUPT"_kj), message);
          KJ_EXPECT(message.contains("WAL committed"_kj), message);
          KJ_EXPECT(message.contains("not confirmed"_kj) == lost, message);
          KJ_EXPECT(node.committed == 2 && node.rolledBack == 0 && node.published == 2, release,
              directHook);
          db->rollbackWalTransaction();
          KJ_EXPECT_LOG(ERROR, "skipping WAL rollback cleanup after a commit");
          limit.end(*db, true);
          KJ_EXPECT(rollbacks == 0);
        }
        // Force recovery without the original WAL index or any intervening
        // SQL step that could dispatch a missing notification.
        node.action = Node::ACCEPT;
        Db::Vfs fresh(*dir);
        auto db = node.open(fresh);
        KJ_EXPECT(db->run("SELECT count(*) FROM t").getInt(0) == 1, release, directHook);
        db->run("BEGIN; ROLLBACK");
        KJ_EXPECT(node.published == 2 && node.requests == 2);
        db->run("INSERT INTO t VALUES(2)");
        KJ_EXPECT(node.committed == 3 && node.published == 3 && node.rolledBack == 0);
        KJ_EXPECT(db->run("SELECT sum(x) FROM t").getInt(0) == 3);
      }
    }
  }
}

KJ_TEST("a failed published RELEASE retires the actor until its WAL is reconciled") {
  kj::EventLoop loop;
  kj::WaitScope ws(loop);
  for (bool interrupted: {false, true}) {
    for (bool lost: {false, true}) {
      if (!interrupted && !lost) continue;
      auto dir = kj::newInMemoryDirectory(kj::systemPreciseCalendarClock());
      Node node;
      uint replicated = 0;
      uint rollbacks = 0;
      // Model the node's confirmed history independently of the local WAL.
      const auto walPath = kj::Path({"data-wal"});
      kj::Array<kj::byte> confirmed;
      auto confirm = [&](SpanParent) -> kj::Promise<void> {
        auto wal = dir->openFile(walPath)->readAllBytes();
        KJ_REQUIRE(wal.size() == confirmed.size() + node.bytes);
        KJ_REQUIRE(wal.first(confirmed.size()) == confirmed.asPtr());
        confirmed = kj::mv(wal);
        ++replicated;
        return kj::READY_NOW;
      };
      {
        Db::WalTransactionLimit limit(128 * FRAME);
        limit.setPageSize(PAGE);
        Db::Vfs vfs(*dir, {.walTransactionLimit = &limit});
        OutputGate gate;
        auto db = node.open(vfs);
        db->run("CREATE TABLE t(x INTEGER PRIMARY KEY)");
        confirmed = dir->openFile(walPath)->readAllBytes();
        auto& connection = *db;
        // Require retirement itself to preserve the WAL across close.
        KJ_REQUIRE(sqlite3_db_config(connection, SQLITE_DBCONFIG_NO_CKPT_ON_CLOSE, 0, nullptr) ==
            SQLITE_OK);
        ActorSqlite actor(kj::mv(db), gate, confirm);
        node.action = lost ? Node::LOSE_REPLY : Node::ACCEPT;
        limit.begin();
        {
          auto txn = KJ_REQUIRE_NONNULL(
              actor.startTransaction().tryGet<kj::Own<ActorCacheInterface::Transaction>>());
          connection.run("INSERT INTO t VALUES(1)");
          connection.onRollback([&] { ++rollbacks; });
          if (interrupted) {
            sqlite3_progress_handler(connection, 1,
                [](void* arg) { return static_cast<Node*>(arg)->committed == 2 ? 1 : 0; }, &node);
          }
          auto error = kj::runCatchingExceptions([&] { txn->commit(); });
          sqlite3_progress_handler(connection, 0, nullptr, nullptr);
          auto message = KJ_REQUIRE_NONNULL(error).getDescription();
          KJ_EXPECT(message.contains("SQLITE_INTERRUPT"_kj) == interrupted, message);
          KJ_EXPECT(message.contains("not confirmed"_kj) == lost, message);
          KJ_EXPECT(connection.observedCriticalError(), interrupted, lost);
          KJ_EXPECT_THROW_MESSAGE("broken.outputGateBroken", actor.getAlarm({}));
        }
        limit.abandon(connection);
        // Catching the error and dropping the transaction must not expose
        // the local write before the normal replication callback has run.
        KJ_EXPECT_THROW_MESSAGE("broken.outputGateBroken", actor.startTransaction());
        KJ_EXPECT_THROW_MESSAGE("WAL committed", connection.run("SELECT x FROM t"));
        KJ_EXPECT_THROW_MESSAGE("broken.outputGateBroken", gate.wait(nullptr).wait(ws));
        KJ_EXPECT(gate.isBroken() && replicated == 0, interrupted, lost);
        KJ_EXPECT(node.committed == 2 && node.published == 2 && node.uncertain == 0);
        KJ_EXPECT(rollbacks == 0 && node.rolledBack == 0);
      }
      KJ_REQUIRE(dir->exists(walPath));
      // Recovery may inspect the committed row. It must not serve that
      // prefix or let another write confirm it implicitly.
      node.action = Node::ACCEPT;
      {
        Db::Vfs recovery(*dir);
        auto local = node.open(recovery);
        KJ_EXPECT(local->run("SELECT x FROM t").getInt(0) == 1);
      }
      Db::Vfs fresh(*dir);
      auto openConfirmed = [&] {
        KJ_REQUIRE(
            dir->openFile(walPath)->readAllBytes() == confirmed.asPtr(), "unconfirmed WAL prefix");
        return node.open(fresh);
      };
      KJ_EXPECT_THROW_MESSAGE("unconfirmed WAL prefix", openConfirmed());
      KJ_REQUIRE(replicated == 0 && node.committed == 2);
      // The node has no record for this write. Rebuild from its confirmed
      // bytes with no live connections, then allow service again.
      dir->openFile(walPath, kj::WriteMode::MODIFY)->writeAll(confirmed);
      OutputGate gate;
      auto db = openConfirmed();
      auto& connection = *db;
      ActorSqlite actor(kj::mv(db), gate, confirm);
      KJ_EXPECT(connection.run("SELECT count(*) FROM t").getInt(0) == 0);
      connection.run("INSERT INTO t VALUES(2)");
      gate.wait(nullptr).wait(ws);
      KJ_EXPECT(replicated == 1 && node.published == 3 && node.committed == 3);
      KJ_EXPECT(connection.run("SELECT sum(x) FROM t").getInt(0) == 2);
    }
  }
}

KJ_TEST("native WAL rollback removes a marker despite chunk sizing") {
  auto disk = kj::newDiskFilesystem();
  auto tmp = std::getenv("TEST_TMPDIR");
  auto dir = disk->getRoot().openSubdir(
      disk->getCurrentPath().evalNative(tmp == nullptr ? "/tmp" : tmp), kj::WriteMode::MODIFY);
  for (bool ignoreHint: {false, true}) {
    auto scratch = dir->replaceSubdir(kj::Path({ignoreHint ? "rounded" : "chunk"}), CREATE);
    Node node;
    {
      Db::Vfs vfs(scratch->get());
      Db db(vfs, kj::Path({"data"}), CREATE);
      db.run("PRAGMA page_size=4096; PRAGMA journal_mode=WAL; PRAGMA synchronous=FULL");
      KJ_REQUIRE(sqlite3_db_config(db, SQLITE_DBCONFIG_NO_CKPT_ON_CLOSE, 1, nullptr) == SQLITE_OK);
      db.run("CREATE TABLE t(x)");
      sqlite3_file* file = nullptr;
      KJ_REQUIRE(
          sqlite3_file_control(db, "main", SQLITE_FCNTL_JOURNAL_POINTER, &file) == SQLITE_OK);
      int chunk = 65536;
      KJ_REQUIRE(file->pMethods->xFileControl(file, SQLITE_FCNTL_CHUNK_SIZE, &chunk) == SQLITE_OK);
      struct SyncFault: sqlite3_io_methods {
        const sqlite3_io_methods* original;
        mutable uint syncs = 0;
      };
      SyncFault fault{*file->pMethods, file->pMethods};
      if (ignoreHint) {
        // A successful truncate alone is insufficient if a VFS ignores
        // the request to disable rounding.
        fault.xFileControl = [](sqlite3_file* file, int op, void* arg) {
          if (op == SQLITE_FCNTL_CHUNK_SIZE) return SQLITE_NOTFOUND;
          return static_cast<const SyncFault*>(file->pMethods)
              ->original->xFileControl(file, op, arg);
        };
      }
      fault.xSync = [](sqlite3_file* file, int flags) {
        auto& f = *static_cast<const SyncFault*>(file->pMethods);
        if (++f.syncs == 1) return SQLITE_IOERR_FSYNC;
        return f.original->xSync(file, flags);
      };
      file->pMethods = &fault;
      KJ_DEFER(file->pMethods = fault.original);
      db.setWalAdmission({kj::str("namespace"), kj::str("object"), 0},
          [&](const Db::WalProposal& p) -> Db::WalDecision {
        return {p.attempt, kj::Own<Db::WalReservation>(kj::heap<Node::Hold>(node))};
      });
      if (ignoreHint) {
        KJ_EXPECT_THROW_MESSAGE("WAL recovery required", db.run("INSERT INTO t VALUES(1)"));
        KJ_EXPECT(node.issued == 1 && node.uncertain == 1 && node.rolledBack == 0);
        continue;
      }
      KJ_EXPECT_THROW(FAILED, db.run("INSERT INTO t VALUES(1)"));
      KJ_EXPECT(fault.syncs == 2 && node.rolledBack == 1 && node.issued == 1);
    }
    // A new WAL index must agree with the reported rollback.
    scratch->get().tryRemove(kj::Path({"data-shm"}));
    Db::Vfs fresh(scratch->get());
    Db reopened(fresh, kj::Path({"data"}), CREATE);
    KJ_EXPECT(reopened.run("SELECT count(*) FROM t").getInt(0) == 0);
    reopened.run("INSERT INTO t VALUES(2)");
    KJ_EXPECT(reopened.run("SELECT sum(x) FROM t").getInt(0) == 2);
  }
}

KJ_TEST("a WAL limit refusal without admission survives RESTART recovery") {
  auto dir = kj::newInMemoryDirectory(kj::systemPreciseCalendarClock());
  Db::WalTransactionLimit limit(4120);
  limit.setPageSize(4096);
  {
    Db::Vfs vfs(*dir, {.deviceCharacteristics = 0, .walTransactionLimit = &limit});
    Db db(vfs, kj::Path({"data"}), CREATE);
    db.run("PRAGMA page_size=4096; PRAGMA journal_mode=WAL; PRAGMA synchronous=FULL");
    KJ_REQUIRE(sqlite3_db_config(db, SQLITE_DBCONFIG_NO_CKPT_ON_CLOSE, 1, nullptr) == SQLITE_OK);
    db.run("CREATE TABLE t(x)");
    KJ_REQUIRE(db.run("PRAGMA wal_checkpoint(RESTART)").getInt(0) == 0);
    uint published = 0;
    db.setWalHook([](void* arg, sqlite3*, const char*, int) {
      ++*static_cast<uint*>(arg);
      return SQLITE_OK;
    }, &published);
    limit.begin();
    db.run("BEGIN; INSERT INTO t VALUES(1)");
    KJ_EXPECT_THROW_MESSAGE("database or disk is full", db.run("COMMIT"));
    KJ_EXPECT(limit.wasRefused() && published == 0 && !db.observedCriticalError());
    db.rollbackWalTransaction();
    limit.end(db, true);
    KJ_EXPECT(db.run("SELECT count(*) FROM t").getInt(0) == 0);
  }
  Db::Vfs fresh(*dir);
  Db reopened(fresh, kj::Path({"data"}), CREATE);
  KJ_EXPECT(reopened.run("SELECT count(*) FROM t").getInt(0) == 0);
  reopened.run("INSERT INTO t VALUES(2)");
  KJ_EXPECT(reopened.run("SELECT sum(x) FROM t").getInt(0) == 2);
}

KJ_TEST("SQLite memory is charged and released to its owning database") {
  auto dir = kj::newInMemoryDirectory(kj::systemPreciseCalendarClock());
  Db::Vfs vfs(*dir);
  Db owner(vfs, kj::Path({"owner"}), CREATE);
  Db other(vfs, kj::Path({"other"}), CREATE);
  other.run("CREATE TABLE t(x)");
  struct Cursor {
    Db::Query query;
    Cursor(Db& db, kj::StringPtr sql): query(db.run({.regulator = Db::TRUSTED}, sql)) {}
  };
  auto sql = kj::str("SELECT zeroblob(32768) /*", kj::repeat('x', 16384), "*/");
  kj::Maybe<Cursor> cursor;
  cursor.emplace(owner, sql);
  cursor = kj::none;
  const auto before = owner.getSqliteMemoryBytes();
  cursor.emplace(owner, sql);
  KJ_REQUIRE(owner.getSqliteMemoryBytes() >= before + 16384);
  uint calls = 0;
  other.onWrite([&](bool) {
    ++calls;
    const auto otherBytes = other.getSqliteMemoryBytes();
    cursor = kj::none;
    KJ_EXPECT(owner.getSqliteMemoryBytes() == before);
    KJ_EXPECT(other.getSqliteMemoryBytes() == otherBytes);
  });
  other.run("INSERT INTO t VALUES(1); SELECT 1");
  KJ_EXPECT(calls == 1 && owner.getSqliteMemoryBytes() == before);
  owner.close();
  other.close();
  KJ_EXPECT(owner.getSqliteMemoryBytes() == 0 && other.getSqliteMemoryBytes() == 0);
}

}  // namespace
}  // namespace workerd
