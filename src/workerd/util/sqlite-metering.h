// Copyright (c) 2026 Cloudflare, Inc.
// Licensed under the Apache 2.0 license found in the LICENSE file or at:
//     https://opensource.org/licenses/Apache-2.0

#pragma once

#include <stddef.h>

#include <kj/common.h>
#include <kj/memory.h>

namespace workerd {

// Optional embedder charge for the live SQLite heap of an open connection.
class SqliteProcessMemoryBudget {
 public:
  static constexpr size_t STEP_BYTES = 1 << 20;
  static constexpr size_t chargeFor(size_t bytes) {
    return (bytes / STEP_BYTES + (bytes % STEP_BYTES != 0)) * STEP_BYTES;
  }

  virtual ~SqliteProcessMemoryBudget() noexcept = default;
  // Called at a rounded charge boundary. Decreases and observed changes cannot be refused.
  virtual bool resizeSqliteMemory(size_t oldCharge, size_t newCharge, bool observe) noexcept = 0;
};

// Ordinary actors share a process in much larger numbers. Keep one step of
// hysteresis while busy and return it when the connection goes idle.
struct ObjectSqlHeapReservation {
  static constexpr size_t STEP_BYTES = 64 * 1024;
  static constexpr size_t chargeFor(size_t bytes) {
    return (bytes / STEP_BYTES + (bytes % STEP_BYTES != 0)) * STEP_BYTES;
  }

  size_t bytes = 0;
};

// This module implements per-database SQLite memory metering.
//
// SQLite uses a single process-wide memory allocator, but we want to account allocations against
// the specific SqliteDatabase on whose behalf they are made, and enforce a hard limit for memory
// allocations per-database. We do this by:
//
// 1. Installing a custom sqlite3_mem_methods that wraps the system allocator.
//
// 2. SqliteDatabase wraps every sqlite3_* entry point that may allocate or deallocate memory with
//    a stack-allocated SqliteMemoryScope. The scope points at a size_t byte counter owned by
//    SqliteDatabase to meter memory allocations.
//
// 3. When a SqliteMemoryScope is active on the current thread, we count each memory allocation
//    against the byte counter and enforce the per-database hard limit by returning nullptr, signalling
//    SQLite to throw a SQLITE_NOMEM exception.
//
// 4. Each allocation records the counter it was charged to. Freeing it releases the memory from
//    that counter, whichever scope is active then; memory of another database is never released
//    from the active scope.
//
// Scopes for the same database share its limits and refusal state. Each
// database owns its own memory counter, process budget and reservation.
class SqliteMemoryScope {
 public:
  // memoryBytes: the per-database byte counter owned by SqliteDatabase for its lifetime.
  // maxMemoryBytes: the per-database cap from WorkerLimits::sqliteMaxMemoryMb.
  //
  // The address of memoryBytes identifies the database.
  explicit SqliteMemoryScope(size_t& memoryBytes,
      size_t maxMemoryBytes,
      SqliteProcessMemoryBudget* processBudget = nullptr,
      bool observeProcess = false,
      ObjectSqlHeapReservation* objectReservation = nullptr);

  ~SqliteMemoryScope() noexcept(false);
  KJ_DISALLOW_COPY_AND_MOVE(SqliteMemoryScope);

  // The wrapper clears this at the start of a SQLite call. SQLITE_NOMEM can
  // also come from SQLite's own limits or a system allocation failure.
  static void clearLimitRefusal() noexcept;
  enum class LimitRefusal { NONE, DATABASE, PROCESS };
  static LimitRefusal getLimitRefusal() noexcept;
  static bool wasLimitRefused() noexcept { return getLimitRefusal() != LimitRefusal::NONE; }

 private:
  // These are accessed by the allocator functions via threadLocalScope.
  size_t& memoryBytes;
  const size_t maxMemoryBytes;
  LimitRefusal limitRefusal = LimitRefusal::NONE;
  SqliteProcessMemoryBudget* const processBudget;
  const bool observeProcess;
  ObjectSqlHeapReservation* const objectReservation;
  bool resize(size_t previous, size_t replacement) noexcept;
  static void* allocate(SqliteMemoryScope* scope, size_t requested) noexcept;
  // Frees a block and releases it from its owner. Returns false if no counter took the release
  // and no scope is active.
  static bool release(SqliteMemoryScope* scope, void* ptr) noexcept;
  // Returns false if the block's owner is not a database whose close was deferred.
  static bool reallocateDetached(void* ptr, size_t requested, void*& result) noexcept;

  SqliteMemoryScope* const previous;
  static thread_local SqliteMemoryScope* threadLocalScope;

  friend void* sqliteMemMalloc(int);
  friend void sqliteMemFree(void*);
  friend void* sqliteMemRealloc(void*, int);
};

// The custom sqlite3_mem_methods functions. Declared here so tests can call them directly to
// verify accounting behaviour without going through the SQLite query engine.
void* sqliteMemMalloc(int size);
void sqliteMemFree(void* ptr);
void* sqliteMemRealloc(void* ptr, int newSize);

// Install the custom sqlite3_mem_methods.
//
// This must be called before the first sqlite3_initialize(), sqlite3_open_v2(), or
// sqlite3_vfs_register() call in the process. Idempotent (uses a static once-flag).
void installSqliteCustomAllocator();

// Returns the bytes SQLite currently has allocated in this process, across all databases. This is
// what SQLite's process-wide hard heap limit (`sqliteMaxMemoryPerProcessBytes`) applies to.
size_t getSqliteProcessMemoryUsed();

// SQLite defers the close of a connection that still has dependent handles and frees its memory
// when the last of them goes. A database whose close was deferred hands its counter over here, so
// that memory is still released from the database that owns it. The counter is dropped once the
// memory charged to it has been freed.
void detachSqliteMemory(kj::Own<size_t> memoryBytes);

// Bytes still charged to databases whose close was deferred.
size_t getDetachedSqliteMemoryBytes();

}  // namespace workerd
