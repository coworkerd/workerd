// Copyright (c) 2026 Cloudflare, Inc.
// Licensed under the Apache 2.0 license found in the LICENSE file or at:
//     https://opensource.org/licenses/Apache-2.0

#include "sqlite-metering.h"

#include <sqlite3.h>
#include <stdlib.h>
#include <string.h>

#include <kj/debug.h>
#include <kj/map.h>
#include <kj/mutex.h>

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

namespace {

// Each block records the counter that was charged for it, so that freeing it releases the memory
// from the database that owns it. SQLite needs 8-byte alignment, and its own fallback allocator
// keeps an 8-byte prefix the same way. The prefix is not charged, like the allocator's overhead.
struct Block {
  size_t* owner;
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

// Counters of databases whose SQLite close was deferred, keyed by address. Each stays here until
// the memory charged to it has been freed, so its address cannot identify another database.
using DetachedCounters = kj::HashMap<size_t*, kj::Own<size_t>>;
kj::MutexGuarded<DetachedCounters>& detachedCounters() {
  // Never destroyed: SQLite can still free memory while the process exits.
  static auto* counters = new kj::MutexGuarded<DetachedCounters>();
  return *counters;
}

void releaseFrom(DetachedCounters& counters, size_t* owner, size_t& counter, size_t bytes) {
  if (bytes > counter) {
    KJ_LOG(ERROR, "sqliteMemFree would have triggered a detached memoryBytes underflow.");
    bytes = counter;
  }
  counter -= bytes;
  if (counter == 0) counters.erase(owner);
}

}  // namespace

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
    block->owner = &scope->memoryBytes;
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
  if (scope != nullptr && owner == &scope->memoryBytes) {
    scope->resize(bytes, 0);
    return true;
  }
  if (owner != nullptr) {
    auto counters = detachedCounters().lockExclusive();
    KJ_IF_SOME(counter, counters->find(owner)) {
      releaseFrom(*counters, owner, *counter, bytes);
      return true;
    }
  }
  // Memory of another database is never released from the active scope.
  return scope != nullptr;
}

bool SqliteMemoryScope::reallocateDetached(void* ptr, size_t requested, void*& result) noexcept {
  auto* block = blockOf(ptr);
  auto* owner = block->owner;
  if (owner == nullptr) return false;
  auto counters = detachedCounters().lockExclusive();
  KJ_IF_SOME(counter, counters->find(owner)) {
    const auto oldActual = usableSize(block);
    // realloc() keeps the prefix. The block stays charged to the database that owns it.
    auto* replacement = static_cast<Block*>(realloc(block, requested + sizeof(Block)));
    if (replacement == nullptr) {
      result = nullptr;
      return true;
    }
    *counter += usableSize(replacement);
    releaseFrom(*counters, owner, *counter, oldActual);
    result = replacement + 1;
    return true;
  }
  return false;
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
  if (scope == nullptr || block->owner != &scope->memoryBytes) {
    void* result;
    if (SqliteMemoryScope::reallocateDetached(ptr, requested, result)) return result;
    // The active scope does not own this block. Charge the replacement to the
    // active scope and release the block from its owner.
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
  if (previous > memoryBytes) {
    KJ_LOG(ERROR,
        replacement == 0 ? "sqliteMemFree would have triggered a memoryBytes underflow."
                         : "sqliteMemRealloc would have triggered a memoryBytes underflow.");
    previous = memoryBytes;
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
  memoryBytes = next;
  return true;
}

void SqliteMemoryScope::clearLimitRefusal() noexcept {
  if (threadLocalScope != nullptr) threadLocalScope->limitRefusal = LimitRefusal::NONE;
}

SqliteMemoryScope::LimitRefusal SqliteMemoryScope::getLimitRefusal() noexcept {
  return threadLocalScope == nullptr ? LimitRefusal::NONE : threadLocalScope->limitRefusal;
}

SqliteMemoryScope::SqliteMemoryScope(size_t& memoryBytes,
    size_t maxMemoryBytes,
    SqliteProcessMemoryBudget* processBudget,
    bool observeProcess,
    ObjectSqlHeapReservation* objectReservation)
    : memoryBytes(memoryBytes),
      maxMemoryBytes(maxMemoryBytes),
      processBudget(processBudget),
      observeProcess(observeProcess),
      objectReservation(objectReservation),
      previous(threadLocalScope) {
  if (previous == nullptr || &previous->memoryBytes != &memoryBytes) {
    threadLocalScope = this;
  }
}

SqliteMemoryScope::~SqliteMemoryScope() noexcept(false) {
  if (threadLocalScope == this) threadLocalScope = previous;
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
    static size_t initMemoryBytes = 0;
    SqliteMemoryScope scope(initMemoryBytes, kj::maxValue);
    sqlite3_initialize();
    return true;
  }();
}

size_t getSqliteProcessMemoryUsed() {
  return static_cast<size_t>(sqlite3_memory_used());
}

void detachSqliteMemory(kj::Own<size_t> memoryBytes) {
  if (*memoryBytes == 0) return;
  auto* key = memoryBytes.get();
  detachedCounters().lockExclusive()->insert(key, kj::mv(memoryBytes));
}

size_t getDetachedSqliteMemoryBytes() {
  size_t total = 0;
  for (auto& entry: *detachedCounters().lockShared()) total += *entry.value;
  return total;
}

}  // namespace workerd
