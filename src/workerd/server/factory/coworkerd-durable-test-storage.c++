// Copyright (c) 2026 Cloudflare, Inc.
// Licensed under the Apache 2.0 license found in the LICENSE file or at:
//     https://opensource.org/licenses/Apache-2.0

#include "coworkerd-durable-test-storage.h"

#include <sqlite3.h>

#include <kj/debug.h>
#include <kj/vector.h>

#include <algorithm>

namespace workerd::server {
namespace {

constexpr kj::StringPtr ROOT_PREFIX = "coworkerd-do-root-v1-"_kj;

bool isDigest(kj::StringPtr value) {
  return value.size() == 64 && std::all_of(value.begin(), value.end(), [](char c) {
    return (c >= '0' && c <= '9') || (c >= 'a' && c <= 'f');
  });
}

kj::Path databasePath(
    kj::StringPtr uniqueKey, kj::StringPtr storageId, uint facet, kj::StringPtr suffix = ""_kj) {
  auto file = facet == 0 ? kj::str(storageId, ".sqlite", suffix)
                         : kj::str(storageId, '.', facet, ".sqlite", suffix);
  return kj::Path({kj::str(uniqueKey), kj::mv(file)});
}

}  // namespace

DurableStorage::DurableStorage()
    : DurableStorage(kj::newInMemoryDirectory(kj::systemPreciseCalendarClock())) {}

DurableStorage::DurableStorage(kj::Own<const kj::Directory> directory,
    uint64_t sqlDatabaseSpillBytes,
    uint64_t sqlProcessSpillBytes)
    : directory(kj::mv(directory)),
      vfs(*this->directory),
      sqlDatabaseSpillBytes(sqlDatabaseSpillBytes),
      sqlSpillBudget(sqlProcessSpillBytes == 0 ? 4 * sqlDatabaseSpillBytes : sqlProcessSpillBytes) {
  KJ_REQUIRE(sqlDatabaseSpillBytes > 0 && sqlDatabaseSpillBytes <= (1ull << 40));
  KJ_REQUIRE(sqlProcessSpillBytes <= (4ull << 40));
}

void DurableStorage::ensureNamespace(kj::StringPtr uniqueKey, kj::StringPtr storageId) const {
  KJ_REQUIRE(uniqueKey.startsWith(ROOT_PREFIX) && isDigest(uniqueKey.slice(ROOT_PREFIX.size())) &&
          isDigest(storageId),
      "invalid durable test storage identity");
  directory->openSubdir(
      kj::Path({kj::str(uniqueKey)}), kj::WriteMode::CREATE | kj::WriteMode::MODIFY);
}

kj::Own<SqliteDatabase> DurableStorage::open(kj::StringPtr uniqueKey,
    kj::StringPtr storageId,
    SqliteObserver& observer,
    uint facet,
    uint64_t sqlWalFrameLimitBytes,
    size_t sqliteMemoryLimitBytes,
    std::shared_ptr<SqliteProcessMemoryBudget> sqliteProcessBudget,
    kj::Maybe<Reopen&> reopen) const {
  auto mode = kj::WriteMode::MODIFY;
  KJ_IF_SOME(request, reopen) {
    KJ_REQUIRE(uniqueKey.startsWith(ROOT_PREFIX) && isDigest(uniqueKey.slice(ROOT_PREFIX.size())) &&
            isDigest(storageId),
        "invalid durable storage identity");
    prepareDurableImage(*directory, databasePath(uniqueKey, storageId, facet), request.recorded);
  } else {
    ensureNamespace(uniqueKey, storageId);
    SqliteDatabase::checkWalFence(*directory, databasePath(uniqueKey, storageId, facet, "-wal"_kj));
    mode = mode | kj::WriteMode::CREATE;
  }
  auto finish = [&](kj::Own<SqliteDatabase> database) {
    KJ_IF_SOME(request, reopen) {
      // Initialize SQLite's WAL index from the clipped prefix. A failed open
      // must not checkpoint the image on its way out.
      sqlite3* handle = *database;
      KJ_REQUIRE(sqlite3_db_config(handle, SQLITE_DBCONFIG_NO_CKPT_ON_CLOSE, 1, nullptr) == SQLITE_OK);
      sqlite3_coworkerd_verify_wal(handle, 1);
      KJ_DEFER(sqlite3_coworkerd_verify_wal(handle, 0));
      database->run("PRAGMA page_count");
      verifyDurableImage(handle, request.recorded, request.verify, database.get());
      // Keep the fence through verification, including failed opens.
      directory->tryRemove(SqliteDatabase::walFencePath(
          databasePath(uniqueKey, storageId, facet, "-wal"_kj)));
    }
    return database;
  };
  if (sqlWalFrameLimitBytes != 0) {
    auto limit = kj::heap<SqliteDatabase::WalTransactionLimit>(
        sqlWalFrameLimitBytes, sqlSpillBudget, sqlDatabaseSpillBytes);
    auto guardedVfs =
        kj::heap<SqliteDatabase::Vfs>(*directory, SqliteDatabase::VfsOptions{
          .walTransactionLimit = limit.get()});
    auto database = kj::heap<SqliteDatabase>(*guardedVfs, databasePath(uniqueKey, storageId, facet),
        mode, sqliteMemoryLimitBytes, kj::maxValue, observer, kj::none,
        std::move(sqliteProcessBudget));
    return finish(database.attach(kj::mv(guardedVfs).attach(kj::mv(limit))));
  }
  return finish(kj::heap<SqliteDatabase>(vfs, databasePath(uniqueKey, storageId, facet), mode,
      sqliteMemoryLimitBytes, kj::maxValue, observer, kj::none, std::move(sqliteProcessBudget)));
}

kj::Own<DurableLogShipper> DurableStorage::ship(kj::StringPtr uniqueKey,
    DurableObjectName name,
    SqliteDatabase& database,
    kj::Timer& timer,
    DurableWalChannel& channel,
    DurableWalPosition position,
    uint64_t localOpenStartedNs,
    kj::Maybe<kj::Function<void(SqliteDatabase::CloseOutcome)>> confirmClose) const {
  auto report = kj::heap<DurableLogShipper::DeferredClose>();
  auto& pending = *report;
  // Install the callback before setup can fail. When there is an OPEN on
  // the wire, enqueue its CLOSED before a waiter can enqueue the next OPEN.
  database.afterClose([report = kj::mv(report), confirm = kj::mv(confirmClose)](
                          SqliteDatabase::CloseOutcome outcome) mutable {
    if (outcome == SqliteDatabase::CloseOutcome::CONFIRMED) report->send();
    KJ_IF_SOME(closed, confirm) closed(outcome);
  });
  auto wal = databasePath(uniqueKey, name.storageId, name.facetId, "-wal"_kj);
  auto image = databasePath(uniqueKey, name.storageId, name.facetId);
  auto shipper = kj::heap<DurableLogShipper>(*directory, kj::mv(wal), kj::mv(image),
      kj::mv(name), database, timer, channel, kj::mv(position), localOpenStartedNs);
  shipper->reportAfterDatabaseClose(pending);
  return shipper;
}

DurableStorage::WalImage DurableStorage::walImage(
    kj::StringPtr uniqueKey, kj::StringPtr storageId, uint facet) const {
  KJ_REQUIRE(uniqueKey.startsWith(ROOT_PREFIX) && isDigest(uniqueKey.slice(ROOT_PREFIX.size())) &&
          isDigest(storageId), "invalid durable storage identity");
  return {*directory, databasePath(uniqueKey, storageId, facet, "-wal"_kj),
    databasePath(uniqueKey, storageId, 0).toString(), databasePath(uniqueKey, storageId, facet)};
}

kj::Own<FacetTreeIndex> DurableStorage::openFacetIndex(
    kj::StringPtr uniqueKey, kj::StringPtr storageId) const {
  ensureNamespace(uniqueKey, storageId);
  auto path = kj::Path({kj::str(uniqueKey), kj::str(storageId, ".facets")});
  return kj::heap<FacetTreeIndex>(
      directory->openFile(path, kj::WriteMode::CREATE | kj::WriteMode::MODIFY));
}

bool DurableStorage::hasStoredDescendant(kj::StringPtr uniqueKey,
    kj::StringPtr storageId,
    kj::Own<FacetTreeIndex>& index,
    uint facet) const {
  KJ_REQUIRE(uniqueKey.startsWith(ROOT_PREFIX) && isDigest(uniqueKey.slice(ROOT_PREFIX.size())) &&
          isDigest(storageId),
      "invalid durable storage identity");
  if (index.get() == nullptr) {
    auto path = kj::Path({kj::str(uniqueKey), kj::str(storageId, ".facets")});
    KJ_IF_SOME(file, directory->tryOpenFile(path, kj::WriteMode::MODIFY)) {
      index = kj::heap<FacetTreeIndex>(kj::mv(file));
    } else {
      return false;
    }
  }

  // An intermediate facet may have no file of its own. Walk the
  // persisted tree, including the children of those empty slots.
  kj::Vector<uint> pending;
  pending.add(facet);
  while (!pending.empty()) {
    auto parent = pending.back();
    pending.removeLast();
    bool stored = false;
    index->forEachChild(parent, [&](uint child, kj::StringPtr) {
      if (stored) return;
      for (auto suffix: {""_kj, "-wal"_kj, "-wal-pending"_kj}) {
        if (directory->exists(databasePath(uniqueKey, storageId, child, suffix))) {
          stored = true;
          return;
        }
      }
      pending.add(child);
    });
    if (stored) return true;
  }
  return false;
}

void DurableStorage::deleteFacet(
    kj::StringPtr uniqueKey, kj::StringPtr storageId, FacetTreeIndex& index, uint facet,
    kj::Maybe<kj::Function<void(uint)>&> report) const {
  KJ_REQUIRE(facet != 0, "expected a facet ID");
  index.forEachChild(
      facet, [&](uint child, kj::StringPtr) { deleteFacet(uniqueKey, storageId, index, child, report); });
  KJ_IF_SOME(deleted, report) deleted(facet);
  for (auto suffix: {""_kj, "-wal"_kj, "-shm"_kj, "-wal-pending"_kj}) {
    directory->tryRemove(databasePath(uniqueKey, storageId, facet, suffix));
  }
}

void DurableStorage::cloneFacet(kj::StringPtr uniqueKey,
    kj::StringPtr storageId,
    FacetTreeIndex& index,
    uint source,
    uint destination) const {
  KJ_REQUIRE(
      source != 0 && destination != 0 && source != destination, "expected distinct facet IDs");
  SqliteDatabase::checkWalFence(*directory, databasePath(uniqueKey, storageId, source, "-wal"_kj));
  // Collect first because adding destination entries can invalidate index iterators.
  struct Child {
    uint id;
    kj::String name;
  };
  kj::Vector<Child> children;
  index.forEachChild(
      source, [&](uint child, kj::StringPtr name) { children.add(Child{child, kj::str(name)}); });
  for (auto& child: children) {
    cloneFacet(uniqueKey, storageId, index, child.id, index.getId(destination, child.name));
  }
  for (auto suffix: {""_kj, "-wal"_kj}) {
    auto from = databasePath(uniqueKey, storageId, source, suffix);
    if (directory->exists(from)) {
      directory->transfer(databasePath(uniqueKey, storageId, destination, suffix),
          kj::WriteMode::CREATE, from, kj::TransferMode::COPY);
    }
  }
}

}  // namespace workerd::server
