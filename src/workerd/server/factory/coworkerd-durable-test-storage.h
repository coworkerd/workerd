// Copyright (c) 2026 Cloudflare, Inc.
// Licensed under the Apache 2.0 license found in the LICENSE file or at:
//     https://opensource.org/licenses/Apache-2.0

#pragma once

#include "coworkerd-wal-shipper.h"

#include <workerd/server/facet-tree-index.h>
#include <workerd/util/sqlite.h>

namespace workerd::server {

// The disposable role owns a temporary volume. The persistent role uses the
// node-created volume and attaches its home-local WAL channel to each connection.
class DurableStorage {
 public:
  // Each SQLite connection (writer and pinned reader) holds the main
  // file and WAL. They share one SHM file. Shipping reads the WAL on a
  // separate descriptor. Each tree also owns one open facet index.
  static constexpr uint FACET_DESCRIPTORS = 6;
  static constexpr uint TREE_DESCRIPTORS = FACET_DESCRIPTORS + 1;

  DurableStorage();
  explicit DurableStorage(kj::Own<const kj::Directory> directory,
      uint64_t sqlDatabaseSpillBytes = 1ull << 30,
      uint64_t sqlProcessSpillBytes = 0);

  const SqliteSpillBudget& getSqlSpillBudget() const {
    return sqlSpillBudget;
  }

  // Only supplied on demand, under the same exclusive open as WAL preparation.
  // The verifier computes the node's checksum over the recovered pages.
  struct Reopen {
    const DurablePosition& recorded;
    kj::Function<bool(const DurableSnapshot&)> verify;
  };

  kj::Own<SqliteDatabase> open(kj::StringPtr uniqueKey,
      kj::StringPtr storageId,
      SqliteObserver& observer = SqliteObserver::DEFAULT,
      uint facet = 0,
      uint64_t sqlWalFrameLimitBytes = 0,
      size_t sqliteMemoryLimitBytes = kj::maxValue,
      std::shared_ptr<SqliteProcessMemoryBudget> sqliteProcessBudget = {},
      kj::Maybe<Reopen&> reopen = kj::none) const;

  kj::Own<DurableLogShipper> ship(kj::StringPtr uniqueKey,
      DurableObjectName name,
      SqliteDatabase& database,
      kj::Timer& timer,
      DurableWalChannel& channel,
      DurableWalPosition position,
      uint64_t localOpenStartedNs,
      kj::Maybe<kj::Function<void(SqliteDatabase::CloseOutcome)>> confirmClose = kj::none) const;
  struct WalImage {
    const kj::Directory& directory;
    kj::Path path;
    kj::String storageKey;
    kj::Path database;
  };
  WalImage walImage(kj::StringPtr uniqueKey, kj::StringPtr storageId, uint facet) const;

  kj::Own<FacetTreeIndex> openFacetIndex(kj::StringPtr uniqueKey, kj::StringPtr storageId) const;
  // The local name index is append-only, including unused names. Reuse
  // the tree's index, loading it on a cold clear only if it exists.
  bool hasStoredDescendant(kj::StringPtr uniqueKey, kj::StringPtr storageId,
      kj::Own<FacetTreeIndex>& index, uint facet) const;
  void deleteFacet(kj::StringPtr uniqueKey, kj::StringPtr storageId, FacetTreeIndex& index, uint facet,
      kj::Maybe<kj::Function<void(uint)>&> report = kj::none) const;
  void cloneFacet(kj::StringPtr uniqueKey,
      kj::StringPtr storageId,
      FacetTreeIndex& index,
      uint source,
      uint destination) const;

 private:
  void ensureNamespace(kj::StringPtr uniqueKey, kj::StringPtr storageId) const;
  kj::Own<const kj::Directory> directory;
  SqliteDatabase::Vfs vfs;
  const uint64_t sqlDatabaseSpillBytes;
  mutable SqliteSpillBudget sqlSpillBudget;
};

}  // namespace workerd::server
