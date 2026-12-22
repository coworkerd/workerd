// Copyright 2026 The Coworkerd Authors
// Licensed under the Apache 2.0 license found in the LICENSE file or at:
//     https://opensource.org/licenses/Apache-2.0

#include "coworkerd-durable-image.h"

#include <sqlite3.h>

#include <kj/debug.h>

#include <cstring>

namespace workerd::server {
namespace {

void check(int rc) {
  KJ_REQUIRE(rc == SQLITE_OK, "durable image unavailable", sqlite3_errstr(rc));
}

void preserveWal(sqlite3* db) {
  int enabled;
  check(sqlite3_db_config(db, SQLITE_DBCONFIG_NO_CKPT_ON_CLOSE, 1, &enabled));
  KJ_REQUIRE(enabled == 1);
}

uint32_t scalar(sqlite3* db, const char* sql) {
  sqlite3_stmt* statement;
  check(sqlite3_prepare_v2(db, sql, -1, &statement, nullptr));
  KJ_DEFER(sqlite3_finalize(statement));
  KJ_REQUIRE(sqlite3_step(statement) == SQLITE_ROW, "could not read database geometry");
  auto value = sqlite3_column_int64(statement, 0);
  KJ_REQUIRE(value >= 0 && value <= UINT32_MAX);
  return value;
}

uint32_t walFrames(sqlite3* db) {
  int frames;
  check(sqlite3_wal_checkpoint_v2(db, "main", SQLITE_CHECKPOINT_NOOP, &frames, nullptr));
  KJ_REQUIRE(frames >= 0, "expected an open WAL database");
  return frames;
}

uint64_t frameEnd(uint32_t frames, uint32_t pageSize) {
  return 32 + uint64_t(frames) * (24 + pageSize);
}

kj::Path sibling(const kj::Path& database, kj::StringPtr suffix) {
  return database.parent().append(kj::str(database.basename()[0], suffix));
}

}  // namespace

void DurableReaders::close() noexcept {
  while (!active.empty()) active.front().close();
}

SqliteMemoryScope DurableSnapshot::memoryScope() const {
  if (readers != nullptr && readers->account != nullptr)
    return readers->account->enterMemoryScope();
  return SqliteMemoryScope(standaloneMemory, kj::maxValue);
}

DurableSnapshot::DurableSnapshot(
    sqlite3* writer, uint64_t through, DurableReaders* readers, Purpose purpose)
    : readers(readers),
      commit(through) {
  auto scope = memoryScope();
  sqlite3_vfs* vfs;
  check(sqlite3_file_control(writer, "main", SQLITE_FCNTL_VFS_POINTER, &vfs));
  auto file = sqlite3_db_filename(writer, "main");
  KJ_REQUIRE(file != nullptr && *file != '\0', "snapshot requires a file database");
  KJ_ON_SCOPE_FAILURE(sqlite3_close(reader));
  check(
      sqlite3_open_v2(file, &reader, SQLITE_OPEN_READONLY | SQLITE_OPEN_PRIVATECACHE, vfs->zName));
  if (readers != nullptr && readers->verifying) sqlite3_coworkerd_verify_wal(reader, 1);
  preserveWal(reader);
  if (purpose == Purpose::PIN_WAL) {
    // Only the read transaction needs to stay resident. Release the schema
    // read's initial page allocation before BEGIN, then keep a one-page cache
    // for the geometry queries. The pin stays on the writer's memory account.
    check(sqlite3_db_config(reader, SQLITE_DBCONFIG_LOOKASIDE, static_cast<void*>(nullptr), 0, 0));
    check(sqlite3_exec(reader, "PRAGMA main.cache_size=1", nullptr, nullptr, nullptr));
    check(sqlite3_db_release_memory(reader));
  }
  check(sqlite3_exec(reader, "BEGIN", nullptr, nullptr, nullptr));
  // BEGIN alone is deferred. Force the first pager read before returning to
  // the event loop, while the writer still has the supplied commit number.
  count = scalar(reader, "PRAGMA main.page_count");
  size = scalar(reader, "PRAGMA main.page_size");
  KJ_REQUIRE(sqlite3_txn_state(reader, "main") == SQLITE_TXN_READ);
  if (readers != nullptr) readers->active.add(*this);
}

DurableSnapshot::~DurableSnapshot() noexcept {
  close();
}

void DurableSnapshot::close() noexcept {
  if (reader == nullptr) return;
  auto scope = memoryScope();
  sqlite3_close(reader);
  reader = nullptr;
  if (readers != nullptr) readers->active.remove(*this);
  readers = nullptr;
}

void DurableSnapshot::limitCacheForStreaming() {
  KJ_REQUIRE(reader != nullptr, "snapshot reader closed");
  auto scope = memoryScope();
  check(sqlite3_exec(reader, "PRAGMA main.cache_size=1", nullptr, nullptr, nullptr));
  check(sqlite3_db_release_memory(reader));
}

void DurableSnapshot::pages(
    kj::FunctionParam<void(uint32_t, kj::ArrayPtr<const kj::byte>)> visit) const {
  if (count != 0) readPages(1, count, visit);
}

void DurableSnapshot::readPages(uint32_t first,
    uint32_t length,
    kj::FunctionParam<void(uint32_t, kj::ArrayPtr<const kj::byte>)> visit) const {
  const uint64_t end = uint64_t(first) + length;
  KJ_REQUIRE(first != 0 && length != 0 && end <= uint64_t(count) + 1, "invalid snapshot range");
  KJ_REQUIRE(reader != nullptr, "snapshot reader closed");
  auto page = kj::heapArray<kj::byte>(size);
  for (uint64_t i = first; i < end; ++i) {
    if (i == 0x40000000u / size + 1) continue;
    // The visitor may run a different database's operations or close this
    // writer. End its allocation scope and recheck the reader on every page.
    KJ_REQUIRE(reader != nullptr, "snapshot reader closed");
    KJ_REQUIRE(readers == nullptr || readers->account == nullptr ||
            !readers->account->needsWalRecovery(), "WAL recovery required");
    {
      auto scope = memoryScope();
      check(sqlite3_coworkerd_read_page(reader, i, page.begin(), size));
    }
    visit(i, page);
  }
}

void prepareDurableImage(
    const kj::Directory& directory, const kj::Path& database, const DurablePosition& recorded) {
  KJ_REQUIRE(recorded.database == database.toString().cStr(), "different durable database");
  const auto size = recorded.pageSize;
  KJ_REQUIRE(size >= 512 && size <= 65536 && (size & (size - 1)) == 0, "invalid page size");
  auto main = directory.openFile(database);
  KJ_REQUIRE(main->stat().size >= size, "missing or empty durable database");

  auto wal = directory.tryOpenFile(sibling(database, "-wal"_kj), kj::WriteMode::MODIFY);
  uint64_t length = 0;
  if (recorded.frames != 0) {
    auto& file = *KJ_REQUIRE_NONNULL(wal, "missing recorded WAL");
    length = frameEnd(recorded.frames, size);
    KJ_REQUIRE(file.stat().size >= length, "short recorded WAL");
    kj::byte salts[8], end[16];
    KJ_REQUIRE(file.read(16, salts) == sizeof(salts) &&
            memcmp(salts, recorded.end.data(), sizeof(salts)) == 0,
        "different WAL generation");
    KJ_REQUIRE(file.read(length - size - sizeof(end), end) == sizeof(end) &&
            memcmp(end, recorded.end.data(), sizeof(end)) == 0,
        "different WAL commit");
  }
  SqliteDatabase::checkWalFence(directory, sibling(database, "-wal"_kj), length);
  // SQLite will reconstruct the index and validate the whole checksum chain.
  // Never let an index from the discarded suffix survive into that open.
  directory.tryRemove(sibling(database, "-shm"_kj));
  KJ_IF_SOME(file, wal) {
    file->truncate(length);
    KJ_REQUIRE(file->stat().size == length, "incomplete WAL truncation");
  }
}

void verifyDurableImage(sqlite3* writer,
    const DurablePosition& recorded,
    kj::FunctionParam<bool(const DurableSnapshot&)> verify,
    SqliteDatabase* account) {
  preserveWal(writer);
  KJ_REQUIRE(walFrames(writer) == recorded.frames, "incomplete WAL recovery");
  DurableReaders readers(account, /*verifying=*/true);
  DurableSnapshot snapshot(writer, recorded.through, &readers);
  KJ_REQUIRE(
      snapshot.pageCount() != 0 && snapshot.pageSize() == recorded.pageSize && verify(snapshot),
      "durable image does not match recorded position");
}

DurableImage::DurableImage(sqlite3* writer,
    std::string database,
    uint64_t openId,
    uint64_t through,
    SqliteDatabase* account)
    : writer(writer),
      database(kj::mv(database)),
      openId(openId),
      through(through),
      readers(account) {
  KJ_REQUIRE(openId != 0);
  preserveWal(writer);
  frames = walFrames(writer);
  pin = kj::heap<DurableSnapshot>(writer, through, &readers, DurableSnapshot::Purpose::PIN_WAL);
}

void DurableImage::committed(uint32_t end) noexcept {
  atRecord = false;
  if (end <= frames || through == UINT64_MAX) {
    failed = true;
    return;
  }
  ++through;
  frames = end;
}

DurablePosition DurableImage::position() const {
  KJ_REQUIRE(!failed, "retire failed durable image");
  auto size = pin->pageSize();
  DurablePosition result{database, openId, through, size, frames};
  if (frames != 0) {
    sqlite3_file* wal;
    check(sqlite3_file_control(writer, "main", SQLITE_FCNTL_JOURNAL_POINTER, &wal));
    KJ_REQUIRE(wal != nullptr && wal->pMethods != nullptr);
    // Read from SQLite's live descriptor. No rescan of the WAL per commit.
    check(wal->pMethods->xRead(wal, result.end.data(), result.end.size(),
        frameEnd(frames, size) - size - result.end.size()));
  }
  return result;
}

DurableSnapshot DurableImage::snapshot() const {
  KJ_REQUIRE(!failed, "retire failed durable image");
  return DurableSnapshot(writer, through, &readers);
}

bool DurableImage::recorded(const DurablePosition& value) {
  if (value != position()) return false;
  atRecord = true;
  return true;
}

bool DurableImage::checkpoint(kj::FunctionParam<void(const DurablePosition&)> saveBase) {
  KJ_REQUIRE(!failed, "retire failed durable image");
  // Even a snapshot at the current tip can block TRUNCATE after FULL
  // succeeded. Defer both phases so that ordinary readers never poison an open.
  if (!atRecord || frames == 0 || readers.size() != 1 ||
      sqlite3_txn_state(writer, "main") != SQLITE_TXN_NONE || !sqlite3_get_autocommit(writer))
    return false;
  KJ_REQUIRE(walFrames(writer) == frames, "unobserved WAL commit");
  auto base = position();
  base.frames = 0;
  base.end = {};
  // No yield to the writer in this interval. A process exit before saveBase
  // leaves the old cursor and its WAL intact. After saveBase the main file
  // is sufficient even if the process dies while the WAL is being recycled.
  failed = true;
  pin = nullptr;
  int log, copied;
  int rc = sqlite3_wal_checkpoint_v2(writer, "main", SQLITE_CHECKPOINT_FULL, &log, &copied);
  if (rc == SQLITE_BUSY && copied >= 0 && copied < log) {
    pin = kj::heap<DurableSnapshot>(writer, through, &readers, DurableSnapshot::Purpose::PIN_WAL);
    failed = false;
    return false;
  }
  check(rc);
  KJ_REQUIRE(log == int(frames) && copied == log, "incomplete backfill");
  saveBase(base);
  check(sqlite3_wal_checkpoint_v2(writer, "main", SQLITE_CHECKPOINT_TRUNCATE, nullptr, nullptr));
  frames = 0;
  pin = kj::heap<DurableSnapshot>(writer, through, &readers, DurableSnapshot::Purpose::PIN_WAL);
  failed = false;
  return true;
}

}  // namespace workerd::server
