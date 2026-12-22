// Copyright 2026 The Coworkerd Authors
// Licensed under the Apache 2.0 license found in the LICENSE file or at:
//     https://opensource.org/licenses/Apache-2.0

#pragma once

#include <workerd/util/sqlite.h>

#include <kj/filesystem.h>
#include <kj/function.h>
#include <kj/list.h>

#include <array>
#include <cstdint>
#include <string>

struct sqlite3;

namespace workerd::server {

class DurableReaders;

// One connection on the writer's VFS, with its own read transaction. Create on the
// writer's event loop between SQLite calls. After construction the writer is free
// to continue. A positioned writer retires its readers on close. A caller
// using a raw SQLite connection must keep the VFS alive through the read.
class DurableSnapshot {
 public:
  enum class Purpose { READ_PAGES, PIN_WAL };
  DurableSnapshot(sqlite3* writer,
      uint64_t through,
      DurableReaders* readers = nullptr,
      Purpose purpose = Purpose::READ_PAGES);
  ~DurableSnapshot() noexcept;
  KJ_DISALLOW_COPY_AND_MOVE(DurableSnapshot);

  uint64_t through() const {
    return commit;
  }
  uint32_t pageSize() const {
    return size;
  }
  uint32_t pageCount() const {
    return count;
  }
  // One-based, in database order, omitting SQLite's lock page. The buffer is
  // borrowed only for the call. An exception invalidates the whole export.
  void pages(kj::FunctionParam<void(uint32_t, kj::ArrayPtr<const kj::byte>)> visit) const;
  // Long-lived sequential exports keep only a one-page cache between batches.
  void limitCacheForStreaming();
  // Read a batch without restarting the transaction or rescanning preceding
  // pages. The lock page counts toward length but is never sent to visit.
  void readPages(uint32_t first,
      uint32_t length,
      kj::FunctionParam<void(uint32_t, kj::ArrayPtr<const kj::byte>)> visit) const;

 private:
  friend class DurableReaders;
  void close() noexcept;
  SqliteMemoryScope memoryScope() const;
  DurableReaders* readers;
  kj::ListLink<DurableSnapshot> link;
  mutable SqliteMemoryAccount standaloneMemory;
  sqlite3* reader = nullptr;
  uint64_t commit;
  uint32_t size, count;
};

// One writer's live read transactions. Pinning the current tip permits
// SQLite to backfill the WAL even when it cannot yet restart it. Defer the
// checkpoint itself until all exported views have been released.
class DurableReaders {
 public:
  explicit DurableReaders(SqliteDatabase* account, bool verifying = false)
      : account(account), verifying(verifying) {}
  ~DurableReaders() noexcept {
    close();
  }
  void close() noexcept;
  size_t size() const {
    return active.size();
  }

 private:
  friend class DurableSnapshot;
  SqliteDatabase* account;
  bool verifying;
  kj::List<DurableSnapshot, &DurableSnapshot::link> active;
};

// Disposable local evidence kept with the node's term, commit and checksum.
// database is the storage-relative path including namespace, object and facet.
// A zero frame means the main file itself contains this position.
struct DurablePosition {
  std::string database;
  uint64_t openId;
  uint64_t through;
  uint32_t pageSize;
  uint32_t frames;
  std::array<kj::byte, 16> end{};  // Last frame's two salts and chained checksums.
  bool operator==(const DurablePosition&) const = default;
};

// Called under exclusive ownership of this database before *any* SQLite open.
// Never searches a directory or creates a database. On success open with MODIFY
// only and call verifyDurableImage before handing the connection to its owner.
// Either step can throw. Discard the cache and rebuild in that case.
// Use DurableStorage::Reopen for a fenced image. It keeps the fence in
// place through verification and clears it only for a verified prefix.
void prepareDurableImage(
    const kj::Directory& directory, const kj::Path& database, const DurablePosition& recorded);
void verifyDurableImage(sqlite3* writer,
    const DurablePosition& recorded,
    kj::FunctionParam<bool(const DurableSnapshot&)> verify,
    SqliteDatabase* account = nullptr);

// Optional local reuse policy for a single writer. The ordinary snapshot API
// above needs no position file, checkpoint policy or previous local image.
class DurableImage {
 public:
  // Supply a fresh, nonzero open ID. The writer (in WAL mode) outlives this
  // object. Its WAL hook must forward each commit to committed() synchronously.
  DurableImage(sqlite3* writer,
      std::string database,
      uint64_t openId,
      uint64_t through,
      SqliteDatabase* account = nullptr);
  KJ_DISALLOW_COPY_AND_MOVE(DurableImage);
  void committed(uint32_t frames) noexcept;
  DurablePosition position() const;
  DurableSnapshot snapshot() const;
  bool hasExportedReaders() const { return readers.size() > 1; }

  // The node calls this only after atomically recording the position. A late
  // answer can release a checkpoint only for the exact live tip.
  bool recorded(const DurablePosition& position);
  // Between full backfill and recycling, replace the local cursor for the same
  // logical commit atomically. The callback must not reenter SQLite. On error
  // retire this open and recover from whichever record survived.
  bool checkpoint(kj::FunctionParam<void(const DurablePosition&)> saveBase);

 private:
  sqlite3* writer;
  std::string database;
  uint64_t openId;
  uint64_t through;
  uint32_t frames;
  bool atRecord = false;
  bool failed = false;
  // Keep even an incidental SQLite checkpoint from passing the protected
  // prefix. Released only while the current tip is known to be recorded.
  mutable DurableReaders readers;
  kj::Own<DurableSnapshot> pin;
};

}  // namespace workerd::server
