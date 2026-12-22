// Copyright 2026 The Coworkerd Authors
// Licensed under the Apache 2.0 license found in the LICENSE file or at:
//     https://opensource.org/licenses/Apache-2.0

#include "coworkerd-durable-image.h"
#include "coworkerd-durable-test-storage.h"

#include <signal.h>
#include <sqlite3.h>
#include <sys/wait.h>
#include <unistd.h>

#include <kj/debug.h>
#include <kj/test.h>

#include <array>
#include <filesystem>
#include <set>
#include <vector>

namespace workerd::server {
namespace {

using Bytes = std::vector<kj::byte>;

struct Volume {
  std::string root;
  kj::Own<kj::Filesystem> fs = kj::newDiskFilesystem();
  kj::Own<const kj::Directory> directory;

  Volume() {
    auto tmp = (std::filesystem::temp_directory_path() / "image-XXXXXX").string();
    KJ_REQUIRE(mkdtemp(tmp.data()) != nullptr);
    root = tmp;
    directory = fs->getRoot().openSubdir(
        fs->getCurrentPath().evalNative(root.c_str()), kj::WriteMode::MODIFY);
  }
  ~Volume() noexcept(false) {
    std::filesystem::remove_all(root);
  }
};

struct Connection {
  sqlite3* db = nullptr;

  Connection(Volume& volume, const std::string& file, int flags) {
    KJ_ON_SCOPE_FAILURE(sqlite3_close(db));
    KJ_REQUIRE(
        sqlite3_open_v2((volume.root + "/" + file).c_str(), &db, flags, nullptr) == SQLITE_OK);
    if (flags & SQLITE_OPEN_CREATE) {
      run("PRAGMA page_size=1024; CREATE TABLE records(id INTEGER PRIMARY KEY, value BLOB);"
          "PRAGMA journal_mode=WAL");
    }
    run("PRAGMA synchronous=OFF; PRAGMA page_count");
  }

  ~Connection() noexcept(false) {
    KJ_REQUIRE(sqlite3_close(db) == SQLITE_OK);
  }

  void run(const char* sql) {
    KJ_REQUIRE(sqlite3_exec(db, sql, nullptr, nullptr, nullptr) == SQLITE_OK, sqlite3_errmsg(db));
  }

  void observe(DurableImage& image) {
    sqlite3_wal_hook(db, [](void* ptr, sqlite3*, const char*, int frames) {
      static_cast<DurableImage*>(ptr)->committed(frames);
      return SQLITE_OK;
    }, &image);
  }

  // Independent oracle for these small fixtures.
  Bytes bytes() {
    sqlite3_int64 size;
    auto data = sqlite3_serialize(db, "main", &size, 0);
    KJ_REQUIRE(data != nullptr);
    KJ_DEFER(sqlite3_free(data));
    return Bytes(data, data + size);
  }
};

constexpr int CREATE = SQLITE_OPEN_READWRITE | SQLITE_OPEN_CREATE;
constexpr auto ROOT = "root.sqlite";
constexpr auto APPEND = "INSERT INTO records(value) VALUES(zeroblob(5100))";
constexpr auto SHRINK = "DELETE FROM records";
constexpr auto NEXT = "INSERT INTO records(value) VALUES(x'0102')";

Bytes read(const DurableSnapshot& snapshot) {
  Bytes result;
  snapshot.pages([&](uint32_t page, kj::ArrayPtr<const kj::byte> data) {
    KJ_REQUIRE(page == 1 + result.size() / snapshot.pageSize());
    result.insert(result.end(), data.begin(), data.end());
  });
  KJ_REQUIRE(result.size() == uint64_t(snapshot.pageCount()) * snapshot.pageSize());
  return result;
}

class Channel final: public DurableWalChannel {
 public:
  uint64_t id = 0;
  uint64_t request = 0;
  bool enabled() const override {
    return true;
  }
  uint64_t nextRequest() override {
    return ++request;
  }
  uint64_t registerShipper(DurableLogShipper&) override {
    return ++id;
  }
  void unregisterShipper(DurableLogShipper&) override {}
  void send(uint64_t, kj::Array<kj::byte>) override {}
  kj::Promise<void> sendFrames(
      DurableLogShipper&, kj::Array<kj::byte>, uint64_t, kj::Timer&) override {
    return kj::READY_NOW;
  }
};

KJ_TEST("positioned roots and facets stay within the descriptor reservation after shipping") {
  auto io = kj::setupAsyncIo();
  Volume volume;
  DurableStorage storage(volume.directory->clone());
  Channel channel;
  auto descriptors = [] {
    size_t n = 0;
    for (auto& entry: std::filesystem::directory_iterator("/dev/fd")) {
      (void)entry;
      ++n;
    }
    return n;
  };
  struct Open {
    kj::Own<SqliteDatabase> writer;
    kj::Own<DurableLogShipper> log;
  };
  auto before = descriptors();
  {
    std::vector<kj::Own<FacetTreeIndex>> indexes;
    std::vector<Open> active;
    size_t reserved = 0;
    constexpr auto key =
        "coworkerd-do-root-v1-0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"_kj;
    for (auto digit: {'1', '2', '3'}) {
      auto id = kj::str(std::string(64, digit).c_str());
      indexes.push_back(storage.openFacetIndex(key, id));
      for (uint facet: {0u, 1u, 2u}) {
        auto writer = storage.open(key, id, SqliteObserver::DEFAULT, facet);
        auto image = storage.walImage(key, id, facet);
        auto log = storage.ship(key,
            {.objectName = kj::str(id), .storageId = kj::str(id), .facetId = facet}, *writer,
            io.provider->getTimer(), channel, readDurableWalPosition(image.directory, image.path), 0);
        log->startPositions(0, kj::Function<void(const DurablePosition&)>([](auto&) {}));
        writer->run("CREATE TABLE stored(value)");
        log->onCommit().wait(io.waitScope);
        active.push_back({kj::mv(writer), kj::mv(log)});
        reserved += facet == 0 ? DurableStorage::TREE_DESCRIPTORS : DurableStorage::FACET_DESCRIPTORS;
        KJ_EXPECT(descriptors() - before <= reserved, digit, facet);
      }
    }
    KJ_EXPECT(descriptors() > before + 3 * (4 + 2 * 3));
  }
  KJ_EXPECT(descriptors() == before);
}

KJ_TEST("the storage factory verifies before use and the shipper resumes at the next commit") {
  constexpr auto key =
      "coworkerd-do-root-v1-0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"_kj;
  constexpr auto id = "fedcba9876543210fedcba9876543210fedcba9876543210fedcba9876543210"_kj;
  auto io = kj::setupAsyncIo();
  Volume volume;
  // The cold facet's pathname cannot be opened. Eager recovery of every
  // file at storage startup would fail before the requested database opens.
  auto cold = volume.directory->openSubdir(kj::Path({key}), kj::WriteMode::CREATE);
  cold->symlink(kj::Path({kj::str(id, ".9.sqlite")}), "missing"_kj, kj::WriteMode::CREATE);
  DurableStorage storage(volume.directory->clone());
  Channel channel;
  auto ship = [&](SqliteDatabase& db, uint facet) {
    auto image = storage.walImage(key, id, facet);
    return storage.ship(key,
        {.objectName = kj::str("object"), .storageId = kj::str(id), .facetId = facet}, db,
        io.provider->getTimer(), channel, readDurableWalPosition(image.directory, image.path), 0);
  };
  {
    // Snapshot-only deployments never configure a local record.
    auto db = storage.open(key, id);
    auto log = ship(*db, 0);
    log->startPositions(11);
    db->run("CREATE TABLE t(x)");
    auto snapshot = log->snapshot();
    auto before = read(snapshot);
    db->run("INSERT INTO t VALUES (42)");
    KJ_EXPECT(snapshot.through() == 12 && read(snapshot) == before);
    KJ_EXPECT(log->snapshot().through() == 13 && read(log->snapshot()) != before);
  }

  DurablePosition record;
  Bytes expected;
  auto save = [&](const DurablePosition& p) { record = p; };
  {
    auto db = storage.open(key, id, SqliteObserver::DEFAULT, 4);
    auto log = ship(*db, 4);
    log->startPositions(0, kj::Function<void(const DurablePosition&)>(save));
    db->run("CREATE TABLE t(x)");
    db->run("INSERT INTO t VALUES (1)");
    log->onCommit().wait(io.waitScope);
    save(log->position());
    expected = read(log->snapshot());
    KJ_ASSERT(record.through == 2);
    db->run("INSERT INTO t VALUES (2)");
    log->onCommit().wait(io.waitScope);
    log->onCheckpointAsked();
    log->onAcked(channel.request);
    KJ_EXPECT(!log->onRecorded(record));
    KJ_EXPECT(log->position().frames > record.frames);
  }
  auto reopen = [&](DurableStorage::Reopen& request) {
    return storage.open(key, id, SqliteObserver::DEFAULT, 4, 0, kj::maxValue, {}, request);
  };
  DurableStorage::Reopen reject{record, [](const DurableSnapshot&) { return false; }};
  KJ_EXPECT_THROW_MESSAGE("does not match", reopen(reject));
  DurableStorage::Reopen verify{record, [&](const DurableSnapshot& view) {
    return view.through() == record.through && read(view) == expected;
  }};
  auto db = reopen(verify);
  auto log = ship(*db, 4);
  log->startPositions(record.through, kj::Function<void(const DurablePosition&)>(save));
  KJ_EXPECT(!log->onRecorded(record));
  {
    // A reader at the recovered tip permits FULL but blocks TRUNCATE.
    // Neither phase may run until the snapshot is released.
    auto snapshot = log->snapshot();
    auto live = log->position();
    log->onCheckpointAsked();
    save(live);
    KJ_EXPECT(log->onRecorded(live));
    KJ_EXPECT(record == live && read(snapshot) == expected);
  }
  KJ_EXPECT(db->run("SELECT count(*) FROM t").getInt(0) == 1);
  db->run("INSERT INTO t VALUES (3)");
  log->onCommit().wait(io.waitScope);
  log->onAcked(channel.request);
  save(log->position());
  KJ_EXPECT(record.through == 3 && record.frames > 0);
  log->onCheckpointAsked();
  KJ_EXPECT(log->onRecorded(record));
  KJ_EXPECT(record.through == 3 && record.frames == 0);
  db->run("INSERT INTO t VALUES (4)");
  KJ_EXPECT(log->position().through == 4);
  log->onCommit().wait(io.waitScope);
  auto late = log->position();
  KJ_EXPECT_THROW_MESSAGE("clear a positioned database", db->reset());
  db->close();
  KJ_EXPECT(!log->onRecorded(late));
  log->onCheckpointAsked();
  KJ_EXPECT_THROW_MESSAGE("no live positioned database", log->snapshot());
  KJ_EXPECT_THROW_MESSAGE("no live positioned database", log->position());
}

KJ_TEST("snapshot pins its commit and every page without local reuse") {
  Volume volume;
  Connection writer(volume, ROOT, CREATE);
  writer.run(APPEND);
  auto before = writer.bytes();
  DurableSnapshot snapshot(writer.db, 81);
  writer.run("UPDATE records SET value=zeroblob(8200)");
  Bytes collected;
  snapshot.pages([&](uint32_t page, kj::ArrayPtr<const kj::byte> data) {
    collected.insert(collected.end(), data.begin(), data.end());
    if (page == 1) {
      writer.run(SHRINK);
      writer.run("VACUUM");
      writer.run(NEXT);
    }
  });
  KJ_EXPECT(snapshot.through() == 81);
  KJ_EXPECT(collected == before);
  KJ_EXPECT(read(snapshot) == before);
  KJ_EXPECT(writer.bytes() != before);
  KJ_EXPECT(read(DurableSnapshot(writer.db, 85)) == writer.bytes());
}

KJ_TEST("page batches keep one pinned commit across writes and stop on close") {
  Volume volume;
  Connection writer(volume, ROOT, CREATE);
  writer.run(APPEND);
  auto before = writer.bytes();
  DurableReaders readers(nullptr);
  DurableSnapshot snapshot(writer.db, 81, &readers);
  KJ_REQUIRE(snapshot.pageCount() > 3);
  Bytes collected;
  auto collect = [&](uint32_t page, kj::ArrayPtr<const kj::byte> bytes) {
    KJ_REQUIRE(page == collected.size() / snapshot.pageSize() + 1);
    collected.insert(collected.end(), bytes.begin(), bytes.end());
  };
  snapshot.readPages(1, 2, collect);
  KJ_EXPECT(collected.size() == 2 * snapshot.pageSize());
  writer.run(SHRINK);
  writer.run("VACUUM");
  writer.run(NEXT);
  snapshot.readPages(3, snapshot.pageCount() - 2, collect);
  KJ_EXPECT(snapshot.through() == 81 && collected == before);
  KJ_EXPECT(writer.bytes() != before);

  KJ_EXPECT_THROW_MESSAGE("invalid snapshot range", snapshot.readPages(0, 1, collect));
  KJ_EXPECT_THROW_MESSAGE("invalid snapshot range", snapshot.readPages(1, 0, collect));
  KJ_EXPECT_THROW_MESSAGE("invalid snapshot range", snapshot.readPages(snapshot.pageCount(), 2, collect));
  KJ_EXPECT_THROW_MESSAGE("invalid snapshot range", snapshot.readPages(2, UINT32_MAX, collect));
  readers.close();
  KJ_EXPECT_THROW_MESSAGE("snapshot reader closed", snapshot.readPages(1, 1, collect));
  KJ_EXPECT(collected == before);
}

KJ_TEST("only the recorded tip of the current open releases a checkpoint") {
  Volume volume;
  Connection writer(volume, ROOT, CREATE);
  DurableImage image(writer.db, ROOT, 1, 0);
  writer.observe(image);
  writer.run(APPEND);
  auto earlier = image.position();
  KJ_ASSERT(image.recorded(earlier));
  writer.run(NEXT);
  auto tip = image.position();
  KJ_EXPECT(!image.recorded(earlier));
  auto stale = tip;
  stale.openId = 2;
  KJ_EXPECT(!image.recorded(stale));
  stale = tip;
  stale.end[0] ^= 1;
  KJ_EXPECT(!image.recorded(stale));
  stale = tip;
  stale.database = "other.sqlite";
  KJ_EXPECT(!image.recorded(stale));
  auto save = [&](const DurablePosition& base) {
    KJ_REQUIRE(base.through == 2 && base.frames == 0);
  };
  KJ_EXPECT(!image.checkpoint(save));
  int log, copied;
  KJ_REQUIRE(sqlite3_wal_checkpoint_v2(
                 writer.db, "main", SQLITE_CHECKPOINT_PASSIVE, &log, &copied) == SQLITE_OK);
  KJ_EXPECT(log > 0 && copied == 0);
  KJ_EXPECT(image.recorded(tip));
  {
    auto active = image.snapshot();
    KJ_EXPECT(!image.checkpoint(save));
    KJ_EXPECT(read(active) == writer.bytes());
  }
  KJ_ASSERT(image.checkpoint(save));
  KJ_EXPECT(image.position().frames == 0);
  writer.run(NEXT);
  KJ_EXPECT(image.position().through == 3);
  KJ_EXPECT(!image.recorded(tip));
  KJ_EXPECT(!image.checkpoint(save));
}

KJ_TEST("opening one facet leaves the other cold and refuses missing or damaged evidence") {
  Volume volume;
  auto& dir = *volume.directory;
  auto facet = kj::Path({"root.1.sqlite"});
  auto wal = kj::Path({"root.1.sqlite-wal"});
  auto other = kj::Path({"root.2.sqlite"});
  DurablePosition record;
  Bytes expected;
  {
    Connection one(volume, "root.1.sqlite", CREATE);
    Connection two(volume, "root.2.sqlite", CREATE);
    DurableImage image(one.db, "root.1.sqlite", 7, 0);
    DurableImage sibling(two.db, "root.2.sqlite", 8, 0);
    one.observe(image);
    two.observe(sibling);
    one.run(APPEND);
    two.run(NEXT);
    record = image.position();
    expected = one.bytes();
    one.run(NEXT);
  }
  auto cold = kj::Path({"root.2.sqlite-wal"});
  auto untouched = dir.openFile(cold)->readAllBytes();
  KJ_EXPECT_THROW_MESSAGE("different durable database", prepareDurableImage(dir, other, record));
  auto mismatch = record;
  mismatch.end[0] ^= 1;
  KJ_EXPECT_THROW_MESSAGE("different WAL generation", prepareDurableImage(dir, facet, mismatch));
  mismatch = record;
  mismatch.end[15] ^= 1;
  KJ_EXPECT_THROW_MESSAGE("different WAL commit", prepareDurableImage(dir, facet, mismatch));

  prepareDurableImage(dir, facet, record);
  KJ_EXPECT(dir.openFile(cold)->readAllBytes().asPtr() == untouched.asPtr());
  {
    Connection one(volume, "root.1.sqlite", SQLITE_OPEN_READWRITE);
    verifyDurableImage(
        one.db, record, [&](const DurableSnapshot& s) { return read(s) == expected; });
    KJ_EXPECT_THROW_MESSAGE(
        "does not match", verifyDurableImage(one.db, record, [](auto&) { return false; }));
    KJ_EXPECT(one.bytes() == expected);
  }
  auto f = dir.openFile(wal, kj::WriteMode::MODIFY);
  auto bytes = f->readAllBytes();
  bytes[56] ^= 1;
  f->writeAll(bytes);
  prepareDurableImage(dir, facet, record);
  {
    Connection one(volume, "root.1.sqlite", SQLITE_OPEN_READWRITE);
    KJ_EXPECT_THROW_MESSAGE(
        "incomplete WAL recovery", verifyDurableImage(one.db, record, [](auto&) { return true; }));
  }
  f->truncate(bytes.size() - 1);
  KJ_EXPECT_THROW_MESSAGE("short recorded WAL", prepareDurableImage(dir, facet, record));
  dir.remove(wal);
  KJ_EXPECT_THROW_MESSAGE("missing recorded WAL", prepareDurableImage(dir, facet, record));
  dir.openFile(facet, kj::WriteMode::MODIFY)->truncate(0);
  KJ_EXPECT_THROW_MESSAGE("empty durable database", prepareDurableImage(dir, facet, record));
  dir.remove(facet);
  KJ_EXPECT_THROW(FAILED, prepareDurableImage(dir, facet, record));
  KJ_EXPECT(!dir.exists(facet));
}

// The pipe stands in for the node's atomic position record. Only the child
// opens the files until it has been reaped. No test sleeps or timing windows.
enum class Stop {
  APPEND,
  PERSIST,
  ACK,
  LATE_REQUEST,
  BACKFILL,
  BASE,
  RESET,
  NEW_WAL,
  NEW_RECORD,
  SHRINK,
  CLOSE
};

struct Saved {
  uint64_t through;
  uint32_t size, frames;
  std::array<kj::byte, 16> end;
};

void writeUntil(Volume& volume, Stop stop, int pipe) {
  auto boundary = [&](Stop here) {
    if (here == stop) ::kill(::getpid(), SIGKILL);
  };
  auto persist = [&](const DurablePosition& p) {
    Saved saved{p.through, p.pageSize, p.frames, p.end};
    KJ_REQUIRE(::write(pipe, &saved, sizeof(saved)) == sizeof(saved));
  };
  {
    Connection writer(volume, ROOT, CREATE);
    DurableImage image(writer.db, ROOT, 17, 0);
    writer.observe(image);
    writer.run(APPEND);
    persist(image.position());
    writer.run(NEXT);
    boundary(Stop::APPEND);
    auto tip = image.position();
    persist(tip);
    boundary(Stop::PERSIST);
    KJ_REQUIRE(image.recorded(tip));
    boundary(Stop::ACK);
    if (stop == Stop::LATE_REQUEST) {
      writer.run(SHRINK);
      KJ_REQUIRE(!image.checkpoint(persist));
      boundary(stop);
    }
    KJ_REQUIRE(image.checkpoint([&](const DurablePosition& base) {
      boundary(Stop::BACKFILL);
      persist(base);
      boundary(Stop::BASE);
    }));
    boundary(Stop::RESET);
    writer.run(SHRINK);
    boundary(Stop::NEW_WAL);
    writer.run("VACUUM");
    persist(image.position());
    boundary(Stop::NEW_RECORD);
    writer.run(APPEND);
    boundary(Stop::SHRINK);
  }
  boundary(Stop::CLOSE);
}

KJ_TEST("process stops recover the recorded pages and resume at exactly the next commit") {
  for (auto stop: {Stop::APPEND, Stop::PERSIST, Stop::ACK, Stop::LATE_REQUEST, Stop::BACKFILL,
         Stop::BASE, Stop::RESET, Stop::NEW_WAL, Stop::NEW_RECORD, Stop::SHRINK, Stop::CLOSE}) {
    Volume volume;
    int channel[2];
    KJ_REQUIRE(::pipe(channel) == 0);
    auto child = ::fork();
    KJ_REQUIRE(child >= 0);
    if (child == 0) {
      ::close(channel[0]);
      try {
        writeUntil(volume, stop, channel[1]);
      } catch (...) {
        _exit(2);
      }
      _exit(3);
    }
    ::close(channel[1]);
    KJ_DEFER(::close(channel[0]));
    int status;
    KJ_REQUIRE(::waitpid(child, &status, 0) == child);
    KJ_REQUIRE(WIFSIGNALED(status) && WTERMSIG(status) == SIGKILL, int(stop), status);
    Saved saved;
    DurablePosition record{};
    for (;;) {
      auto n = ::read(channel[0], &saved, sizeof(saved));
      if (n == 0) break;
      KJ_REQUIRE(n == sizeof(saved));
      record = {ROOT, 17, saved.through, saved.size, saved.frames, saved.end};
    }
    KJ_REQUIRE(record.through != 0);
    Connection clean(volume, "replay.sqlite", CREATE);
    clean.run(APPEND);
    if (record.through >= 2) clean.run(NEXT);
    if (record.through >= 3) clean.run(SHRINK);
    if (record.through >= 4) clean.run("VACUUM");
    prepareDurableImage(*volume.directory, kj::Path({ROOT}), record);
    Connection reopened(volume, ROOT, SQLITE_OPEN_READWRITE);
    verifyDurableImage(reopened.db, record, [&](const DurableSnapshot& s) {
      return s.through() == record.through && read(s) == clean.bytes();
    });
    DurableImage image(reopened.db, ROOT, 18, record.through);
    reopened.observe(image);
    KJ_EXPECT(!image.recorded(record));
    KJ_EXPECT(reopened.bytes() == clean.bytes(), int(stop));
    reopened.run(NEXT);
    clean.run(NEXT);
    KJ_EXPECT(image.position().through == record.through + 1);
    KJ_EXPECT(read(image.snapshot()) == clean.bytes(), int(stop));
  }
}

// Explore all reachable states for up to three appends and one reopen.
// The disk holds a main prefix and a WAL suffix. The node can crash before
// observing persistence, before saving the new base or before WAL reset.
KJ_TEST("small checkpoint model retains every recorded prefix across close and exit") {
  struct State {
    int base = 0, tip = 0, record = 0, generation = 0, opened = 1;
    int savedGeneration = 0, sent = 0;
    bool acked = false, based = true, requested = false, closed = false;
    auto operator<=>(const State&) const = default;
  };
  std::set<State> seen;
  std::vector<State> todo(1);
  while (!todo.empty()) {
    auto s = todo.back();
    todo.pop_back();
    if (!seen.insert(s).second) continue;
    KJ_REQUIRE(s.base <= s.record && s.record <= s.tip);
    KJ_REQUIRE((s.based ? s.base == s.record : s.savedGeneration == s.generation));
    KJ_REQUIRE(!s.acked || s.tip == s.record);
    auto next = [&](auto transition) {
      State copy = s;
      transition(copy);
      todo.push_back(copy);
    };
    if (s.opened == 1) {
      next([](State& t) {
        ++t.opened;
        t.tip = t.record;
        t.closed = t.acked = t.requested = false;
      });
    }
    if (s.closed) continue;
    next([](State& t) { t.closed = true; });
    next([](State& t) { t.requested = true; });
    if (s.tip < 3)
      next([](State& t) {
        ++t.tip;
        t.acked = false;
      });
    if (s.tip > s.record)
      next([](State& t) {
        t.record = t.tip;
        t.sent = t.opened;
        t.savedGeneration = t.generation;
        t.based = false;
      });
    if (s.sent == s.opened && s.record == s.tip) next([](State& t) { t.acked = true; });
    if (s.requested && s.acked && s.base < s.tip) next([](State& t) { t.base = t.tip; });
    if (s.base == s.record && !s.based) next([](State& t) { t.based = true; });
    if (s.based && s.requested && s.acked && s.generation < 3 &&
        s.savedGeneration == s.generation) {
      next([](State& t) {
        ++t.generation;
        t.requested = t.acked = false;
      });
    }
  }
  KJ_EXPECT(seen.size() > 100);
}

}  // namespace
}  // namespace workerd::server
