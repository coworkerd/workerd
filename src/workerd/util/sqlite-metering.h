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

// The SQLite memory charged to one database.
//
// A change made outside the account's own scopes (a block of this database reallocated or freed
// while another database's scope is active, or with no scope) is recorded at once and folded into
// the account's counter and process charge by its scopes before they change it. Growth made
// outside them is refused past maxMemoryBytes, as growth in them is past their limit. When the
// account is destroyed, the memory SQLite still holds for it (for example after a deferred close)
// stays charged to it until SQLite frees it.
class SqliteMemoryAccount {
 public:
  explicit SqliteMemoryAccount(size_t maxMemoryBytes = kj::maxValue);
  ~SqliteMemoryAccount() noexcept;
  KJ_DISALLOW_COPY_AND_MOVE(SqliteMemoryAccount);

  // Bytes charged to this account.
  size_t bytes() const;

  // Folds changes made outside the account's scopes into its counter and the process charge.
  // Changes that already happened cannot be refused.
  void absorb(SqliteProcessMemoryBudget* processBudget,
      ObjectSqlHeapReservation* objectReservation) noexcept;

  // After SQLite closed the connection and its process charge was returned, memory SQLite still
  // holds stays charged to what the account counted so far until SQLite frees it, and the account
  // counts from zero again.
  void renew();

  // Defined with the allocator. Blocks point at the record they were charged to.
  struct Record;

 private:
  Record* record;
  friend class SqliteMemoryScope;
  friend void* sqliteMemRealloc(void*, int);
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
//    a stack-allocated SqliteMemoryScope. The scope points at the SqliteMemoryAccount owned by
//    SqliteDatabase to meter memory allocations.
//
// 3. When a SqliteMemoryScope is active on the current thread, we count each memory allocation
//    against the account and enforce the per-database hard limit by returning nullptr, signalling
//    SQLite to throw a SQLITE_NOMEM exception.
//
// 4. Each allocation records the account it was charged to. Memory is charged and released to the
//    database that owns it: reallocating or freeing a block changes the account recorded in it,
//    whichever scope is active then, and never the account of the active scope instead. Growth
//    outside the owner's scopes is held to the owner's limit.
//
// Scopes for the same database share its limits and refusal state. Each
// database owns its own memory account, process budget and reservation.
class SqliteMemoryScope {
 public:
  // account: the per-database memory account owned by SqliteDatabase for its lifetime.
  // maxMemoryBytes: the per-database cap from WorkerLimits::sqliteMaxMemoryMb.
  explicit SqliteMemoryScope(SqliteMemoryAccount& account,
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
  SqliteMemoryAccount& account;
  const size_t maxMemoryBytes;
  LimitRefusal limitRefusal = LimitRefusal::NONE;
  SqliteProcessMemoryBudget* const processBudget;
  const bool observeProcess;
  ObjectSqlHeapReservation* const objectReservation;
  bool resize(size_t previous, size_t replacement) noexcept;
  void absorb() noexcept;
  static void* allocate(SqliteMemoryScope* scope, size_t requested) noexcept;
  // Frees a block and releases it from the account it was charged to. Returns false if the block
  // was charged to no account and no scope is active.
  static bool release(SqliteMemoryScope* scope, void* ptr) noexcept;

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

// Bytes still charged to accounts that were destroyed or renewed, for example databases whose close
// SQLite deferred.
size_t getDetachedSqliteMemoryBytes();

}  // namespace workerd
