// Copyright (c) 2026 Cloudflare, Inc.
// Licensed under the Apache 2.0 license found in the LICENSE file or at:
//     https://opensource.org/licenses/Apache-2.0

#include "sqlite-metering.h"

#include <sqlite3.h>
#include <stdlib.h>
#include <string.h>

#include <kj/debug.h>
#include <kj/mutex.h>

#include <atomic>
#include <cstdint>

#if defined(__linux__) || defined(__GLIBC__)
#include <malloc.h>
#define SQLITE_METERING_MALLOC_USABLE_SIZE(p) malloc_usable_size(p)
#elifdef __APPLE__
#include <malloc/malloc.h>
#define SQLITE_METERING_MALLOC_USABLE_SIZE(p) malloc_size(p)
#elifdef _WIN32
#include <malloc.h>
#define SQLITE_METERING_MALLOC_USABLE_SIZE(p) _msize(p)
#else
#error "Platform not supported"
#endif

namespace workerd {

thread_local SqliteMemoryScope* SqliteMemoryScope::threadLocalScope = nullptr;

struct SqliteMemoryAccount::Record {
  explicit Record(size_t limit): limit(limit) {}
  // The limit for growth of the account's blocks outside its own scopes.
  const size_t limit;
  // Written only in the account's own scopes until the record is closed, then under the lock.
  std::atomic<size_t> charged{0};
  // Changes made outside the account's own scopes, folded in by its scopes.
  std::atomic<int64_t> elsewhere{0};
  // Set under the lock when no scope of the account can run again.
  bool closed = false;
};

namespace {

using Record = SqliteMemoryAccount::Record;

// Each block records the account that was charged for it, so that reallocating or freeing it
// changes the account of the database that owns it. SQLite needs 8-byte alignment, and its own
// fallback allocator keeps an 8-byte prefix the same way. The prefix is not charged, like the
// allocator's overhead.
struct Block {
  Record* owner;
};
static_assert(sizeof(Block) == 8);

inline Block* blockOf(void* ptr) {
  return static_cast<Block*>(ptr) - 1;
}

// What SQLite may use of a block, and what its owner is charged for it.
inline size_t usableSize(Block* block) {
  if (block == nullptr) return 0;
  return SQLITE_METERING_MALLOC_USABLE_SIZE(block) - sizeof(Block);
}

inline Block* allocateBlock(size_t requested) {
  return static_cast<Block*>(malloc(requested + sizeof(Block)));
}

// The lock guards every change made outside a record's own scopes and every closed record. A
// closed record stays until the memory charged to it has been freed, so no block outlives it.
struct ClosedRecords {
  size_t bytes = 0;
};
kj::MutexGuarded<ClosedRecords>& closedRecords() {
  // Never destroyed: SQLite can still free memory while the process exits.
  static auto* records = new kj::MutexGuarded<ClosedRecords>();
  return *records;
}

// Returns false if the change would release more than is charged. Logging waits for the lock.
bool changeClosed(ClosedRecords& records, Record& record, size_t added, size_t removed) {
  auto charged = record.charged.load(std::memory_order_relaxed) + added;
  records.bytes += added;
  if (removed > charged) {
    // The count is wrong, so a block may still point at the record. Keep it.
    records.bytes -= charged;
    record.charged.store(0, std::memory_order_relaxed);
    return false;
  }
  charged -= removed;
  records.bytes -= removed;
  record.charged.store(charged, std::memory_order_relaxed);
  if (charged == 0) delete &record;
  return true;
}

// Applies a change made outside the record's own scopes, on any thread. A limited change that
// grows the record past its limit is refused, changes nothing and returns false.
bool changeElsewhere(Record& record, size_t added, size_t removed, bool limited = false) {
  bool counted = true;
  {
    auto records = closedRecords().lockExclusive();
    if (limited && added > removed) {
      const auto pending = record.elsewhere.load(std::memory_order_relaxed);
      auto total = record.charged.load(std::memory_order_relaxed);
      total = pending >= 0 ? total + static_cast<size_t>(pending)
                           : total - kj::min(total, static_cast<size_t>(-pending));
      const auto retained = total - kj::min(total, removed);
      if (added > record.limit || retained > record.limit - added) return false;
    }
    if (record.closed) {
      counted = changeClosed(*records, record, added, removed);
    } else {
      record.elsewhere.fetch_add(
          static_cast<int64_t>(added) - static_cast<int64_t>(removed), std::memory_order_relaxed);
    }
  }
  if (!counted) {
    KJ_LOG(ERROR, "sqliteMemFree would have triggered a detached memoryBytes underflow.");
  }
  return true;
}

// No scope of the record's account runs again. What is still charged to it stays until freed.
void closeRecord(Record* record) {
  bool counted;
  {
    auto records = closedRecords().lockExclusive();
    const auto change = record->elsewhere.exchange(0, std::memory_order_relaxed);
    record->closed = true;
    records->bytes += record->charged.load(std::memory_order_relaxed);
    counted = changeClosed(*records, *record, change > 0 ? static_cast<size_t>(change) : 0,
        change < 0 ? static_cast<size_t>(-change) : 0);
  }
  if (!counted) {
    KJ_LOG(ERROR, "sqliteMemFree would have triggered a detached memoryBytes underflow.");
  }
}

// A block charged to another account keeps it. Growth stays within that account's limit, as in
// its own scopes, and the original block remains live until its replacement fits.
void* reallocateElsewhere(Block* block, size_t requested, bool& refused) {
  auto& owner = *block->owner;
  const auto oldActual = usableSize(block);
  const auto reserved = kj::max(oldActual, requested);
  if (!changeElsewhere(owner, reserved, oldActual, /*limited=*/true)) {
    refused = true;
    return nullptr;
  }
  auto* replacement = allocateBlock(requested);
  const auto actual = usableSize(replacement);
  if (replacement != nullptr && actual > reserved &&
      !changeElsewhere(owner, actual, reserved, /*limited=*/true)) {
    free(replacement);
    replacement = nullptr;
    refused = true;
  }
  if (replacement == nullptr) {
    changeElsewhere(owner, oldActual, reserved);
    return nullptr;
  }
  replacement->owner = &owner;
  memcpy(replacement + 1, block + 1, kj::min(oldActual, requested));
  free(block);
  if (actual < reserved) changeElsewhere(owner, actual, reserved);
  return replacement + 1;
}

}  // namespace

SqliteMemoryAccount::SqliteMemoryAccount(size_t maxMemoryBytes)
    : record(new Record(maxMemoryBytes)) {}

SqliteMemoryAccount::~SqliteMemoryAccount() noexcept {
  closeRecord(record);
}

size_t SqliteMemoryAccount::bytes() const {
  const auto total = static_cast<int64_t>(record->charged.load(std::memory_order_relaxed)) +
      record->elsewhere.load(std::memory_order_relaxed);
  return total < 0 ? 0 : static_cast<size_t>(total);
}

void SqliteMemoryAccount::absorb(SqliteProcessMemoryBudget* processBudget,
    ObjectSqlHeapReservation* objectReservation) noexcept {
  if (record->elsewhere.load(std::memory_order_relaxed) == 0) return;
  const auto change = record->elsewhere.exchange(0, std::memory_order_relaxed);
  const auto memoryBytes = record->charged.load(std::memory_order_relaxed);
  auto next = memoryBytes;
  bool underflow = false;
  if (change >= 0) {
    next += static_cast<size_t>(change);
  } else if (static_cast<size_t>(-change) <= next) {
    next -= static_cast<size_t>(-change);
  } else {
    underflow = true;
    next = 0;
  }
  // The counter and the reservation are settled before the budget or the log can run anything.
  record->charged.store(next, std::memory_order_relaxed);
  if (processBudget != nullptr) {
    const auto oldCharge = objectReservation != nullptr
        ? objectReservation->bytes
        : SqliteProcessMemoryBudget::chargeFor(memoryBytes);
    const auto newCharge = objectReservation != nullptr
        ? ObjectSqlHeapReservation::chargeFor(next)
        : SqliteProcessMemoryBudget::chargeFor(next);
    if (objectReservation != nullptr) objectReservation->bytes = newCharge;
    if (oldCharge != newCharge) {
      processBudget->resizeSqliteMemory(oldCharge, newCharge, /*observe=*/true);
    }
  }
  if (underflow) {
    KJ_LOG(ERROR, "sqliteMemFree would have triggered a memoryBytes underflow.");
  }
}

void SqliteMemoryAccount::renew() {
  auto* closing = record;
  record = new Record(closing->limit);
  closeRecord(closing);
}

// Allocates a block charged to the scope, or uncharged without one.
void* SqliteMemoryScope::allocate(SqliteMemoryScope* scope, size_t requested) noexcept {
  if (scope == nullptr) {
    auto* block = allocateBlock(requested);
    if (block == nullptr) return nullptr;
    block->owner = nullptr;
    return block + 1;
  }

  // Reserve the request before allocating, then reconcile the allocator's usable size.
  if (!scope->resize(0, requested)) return nullptr;
  auto* block = allocateBlock(requested);
  if (block != nullptr && scope->resize(requested, usableSize(block))) {
    block->owner = scope->account.record;
    return block + 1;
  }
  free(block);
  scope->resize(requested, 0);
  return nullptr;
}

bool SqliteMemoryScope::release(SqliteMemoryScope* scope, void* ptr) noexcept {
  auto* block = blockOf(ptr);
  auto* owner = block->owner;
  const auto bytes = usableSize(block);
  free(block);
  if (owner == nullptr) return scope != nullptr;
  if (scope != nullptr && owner == scope->account.record) {
    scope->resize(bytes, 0);
  } else {
    changeElsewhere(*owner, 0, bytes);
  }
  return true;
}

void SqliteMemoryScope::absorb() noexcept {
  account.absorb(processBudget, objectReservation);
}

void* sqliteMemMalloc(int size) {
  if (size <= 0) return nullptr;
  auto* scope = SqliteMemoryScope::threadLocalScope;
  if (scope == nullptr) {
    KJ_LOG(ERROR, "sqliteMemMalloc did not find a valid scope.");
  }
  return SqliteMemoryScope::allocate(scope, static_cast<size_t>(size));
}

void sqliteMemFree(void* ptr) {
  if (ptr == nullptr) return;
  if (!SqliteMemoryScope::release(SqliteMemoryScope::threadLocalScope, ptr)) {
    KJ_LOG(ERROR, "sqliteMemFree did not find a valid scope.");
  }
}

void* sqliteMemRealloc(void* ptr, int newSize) {
  if (newSize <= 0) {
    sqliteMemFree(ptr);
    return nullptr;
  }
  if (ptr == nullptr) return sqliteMemMalloc(newSize);

  auto* scope = SqliteMemoryScope::threadLocalScope;
  auto* block = blockOf(ptr);
  const auto requested = static_cast<size_t>(newSize);
  const auto oldActual = usableSize(block);
  if (scope == nullptr || block->owner != scope->account.record) {
    if (block->owner != nullptr) {
      bool refused = false;
      auto* moved = reallocateElsewhere(block, requested, refused);
      if (refused && scope != nullptr) {
        scope->limitRefusal = SqliteMemoryScope::LimitRefusal::DATABASE;
      }
      return moved;
    }
    // An uncharged block moves to the active scope.
    if (scope == nullptr) {
      KJ_LOG(ERROR, "sqliteMemRealloc did not find a valid scope.");
    }
    auto* moved = SqliteMemoryScope::allocate(scope, requested);
    if (moved == nullptr) return nullptr;
    memcpy(moved, ptr, kj::min(oldActual, requested));
    SqliteMemoryScope::release(scope, ptr);
    return moved;
  }

  // Modest shrinks can keep the same buffer. It remains charged at its real
  // usable size. Substantial shrinks still return the released capacity.
  if (scope->objectReservation != nullptr && requested <= oldActual && requested > oldActual / 2) {
    return ptr;
  }
  const auto reserved = kj::max(oldActual, requested);
  if (!scope->resize(oldActual, reserved)) return nullptr;
  const bool canRefuse =
      scope->maxMemoryBytes != kj::maxValue ||
      (scope->processBudget != nullptr && !scope->observeProcess);
  auto* replacement = canRefuse ? allocateBlock(requested)
                                : static_cast<Block*>(realloc(block, requested + sizeof(Block)));
  if (replacement == nullptr) {
    scope->resize(reserved, oldActual);
    return nullptr;
  }

  const auto actual = usableSize(replacement);
  if (canRefuse) {
    // With a limit, the original block remains live until its replacement fits.
    if (actual > reserved && !scope->resize(reserved, actual)) {
      free(replacement);
      scope->resize(reserved, oldActual);
      return nullptr;
    }
    replacement->owner = block->owner;
    memcpy(replacement + 1, ptr, kj::min(oldActual, requested));
    free(block);
    if (actual < reserved) scope->resize(reserved, actual);
  } else {
    // realloc() kept the prefix.
    scope->resize(reserved, actual);
  }
  return replacement + 1;
}

namespace {

int sqliteMemSize(void* ptr) {
  if (ptr == nullptr) return 0;
  return static_cast<int>(usableSize(blockOf(ptr)));
}

// sqliteMemRoundup is used by xRoundup as a performance optimization to tell SQLite how the memory
// allocator rounds up allocation requests. This implementation rounds up to the next multiple of 8
// bytes because we assume that most allocators round up to the next 8-bytes. TCMalloc rounds up to
// the next 8 bytes for small size classes.
int sqliteMemRoundup(int n) {
  // Round up to the next multiple of 8 as a conservative estimate.
  return (n + 7) & ~7;
}

int sqliteMemInit(void* /*pAppData*/) {
  return SQLITE_OK;
}

void sqliteMemShutdown(void* /*pAppData*/) {}

static const sqlite3_mem_methods kSqliteMemMethods = {
  sqliteMemMalloc,
  sqliteMemFree,
  sqliteMemRealloc,
  sqliteMemSize,
  sqliteMemRoundup,
  sqliteMemInit,
  sqliteMemShutdown,
  /*pAppData=*/nullptr,
};

}  // namespace

bool SqliteMemoryScope::resize(size_t previous, size_t replacement) noexcept {
  if (previous == replacement) return true;
  // Changes made elsewhere to this account's memory are counted before this one.
  absorb();
  auto& charged = account.record->charged;
  auto memoryBytes = charged.load(std::memory_order_relaxed);
  if (previous > memoryBytes) {
    KJ_LOG(ERROR,
        replacement == 0 ? "sqliteMemFree would have triggered a memoryBytes underflow."
                         : "sqliteMemRealloc would have triggered a memoryBytes underflow.");
    memoryBytes = charged.load(std::memory_order_relaxed);
    previous = kj::min(previous, memoryBytes);
  }
  const auto retained = memoryBytes - previous;
  if (replacement > size_t(kj::maxValue) - retained ||
      (replacement > previous && retained + replacement > maxMemoryBytes)) {
    limitRefusal = LimitRefusal::DATABASE;
    return false;
  }
  const auto next = retained + replacement;
  if (processBudget != nullptr) {
    auto oldCharge = SqliteProcessMemoryBudget::chargeFor(memoryBytes);
    auto newCharge = SqliteProcessMemoryBudget::chargeFor(next);
    if (objectReservation != nullptr) {
      oldCharge = objectReservation->bytes;
      // While busy, retain one step across small drops below a boundary.
      const auto target = ObjectSqlHeapReservation::chargeFor(next);
      newCharge = target != 0 && target < oldCharge &&
              oldCharge - target <= ObjectSqlHeapReservation::STEP_BYTES
          ? oldCharge
          : target;
    }
    if (oldCharge != newCharge &&
        !processBudget->resizeSqliteMemory(oldCharge, newCharge, observeProcess)) {
      limitRefusal = LimitRefusal::PROCESS;
      return false;
    }
    if (objectReservation != nullptr) objectReservation->bytes = newCharge;
  }
  charged.store(next, std::memory_order_relaxed);
  return true;
}

void SqliteMemoryScope::clearLimitRefusal() noexcept {
  if (threadLocalScope != nullptr) threadLocalScope->limitRefusal = LimitRefusal::NONE;
}

SqliteMemoryScope::LimitRefusal SqliteMemoryScope::getLimitRefusal() noexcept {
  return threadLocalScope == nullptr ? LimitRefusal::NONE : threadLocalScope->limitRefusal;
}

SqliteMemoryScope::SqliteMemoryScope(SqliteMemoryAccount& account,
    size_t maxMemoryBytes,
    SqliteProcessMemoryBudget* processBudget,
    bool observeProcess,
    ObjectSqlHeapReservation* objectReservation)
    : account(account),
      maxMemoryBytes(maxMemoryBytes),
      processBudget(processBudget),
      observeProcess(observeProcess),
      objectReservation(objectReservation),
      previous(threadLocalScope) {
  if (previous == nullptr || &previous->account != &account) {
    threadLocalScope = this;
  }
  absorb();
}

SqliteMemoryScope::~SqliteMemoryScope() noexcept(false) {
  absorb();
  if (threadLocalScope == this) {
    threadLocalScope = previous;
    // Its database's memory may have changed while this scope was active.
    if (previous != nullptr) previous->absorb();
  }
}

void installSqliteCustomAllocator() {
  // sqlite3_config() must be called before sqlite3_initialize(), which is itself invoked
  // implicitly by the first sqlite3_vfs_register() or sqlite3_open_v2() call. We rely on callers
  // to invoke this before any of those.
  static bool installed KJ_UNUSED = []() {
    int rc = sqlite3_config(SQLITE_CONFIG_MALLOC, &kSqliteMemMethods);
    KJ_ASSERT(rc == SQLITE_OK, "sqlite3_config(SQLITE_CONFIG_MALLOC) failed", rc);

    // Hack: Explicitly initialize SQLite now with a SqliteMemoryScope to avoid cases that
    // implicitly call sqlite3_initialize() without an active memory scope. sqlite3_initialize() is
    // idempotent per-process (https://sqlite.org/c3ref/initialize.html).
    static auto* initMemory = new SqliteMemoryAccount();
    SqliteMemoryScope scope(*initMemory, kj::maxValue);
    sqlite3_initialize();
    return true;
  }();
}

size_t getSqliteProcessMemoryUsed() {
  return static_cast<size_t>(sqlite3_memory_used());
}

size_t getDetachedSqliteMemoryBytes() {
  return closedRecords().lockShared()->bytes;
}

}  // namespace workerd
