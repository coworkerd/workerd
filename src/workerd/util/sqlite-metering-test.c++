// Copyright (c) 2026 Cloudflare, Inc.
// Licensed under the Apache 2.0 license found in the LICENSE file or at:
//     https://opensource.org/licenses/Apache-2.0

#include "sqlite-metering.h"

#include <sqlite3.h>

#include <kj/test.h>
#include <kj/thread.h>

#include <atomic>

namespace workerd {
namespace {

void test_sqlite3_mem_methods(bool expectEnforcedLimits) {
  // sqliteMemMalloc with a negative size returns a nullptr.
  KJ_EXPECT(sqliteMemMalloc(-1) == nullptr);

  // sqliteMemMalloc with a zero size returns a nullptr.
  KJ_EXPECT(sqliteMemMalloc(0) == nullptr);

  // sqliteMemMalloc with a positive size returns a non-nullptr.
  void* ptr = sqliteMemMalloc(1024);
  KJ_EXPECT(ptr != nullptr);

  // sqliteMemFree on a non-nullptr does not throw.
  sqliteMemFree(ptr);

  // sqliteMemMalloc with a larger size. Note that the size allocated here needs to be less than 1
  // MiB below, or the pointer address will be reused when requesting 1 MiB.
  ptr = sqliteMemMalloc(1024 * 512 + 1);
  if (expectEnforcedLimits) {
    KJ_EXPECT(ptr == nullptr);
  } else {
    KJ_EXPECT(ptr != nullptr);
  }
  sqliteMemFree(ptr);

  // sqliteMemFree on a nullptr does not throw.
  sqliteMemFree(nullptr);

  // sqliteMemRealloc(nullptr, <n>) should behave as sqliteMemMalloc(<n>).
  ptr = sqliteMemRealloc(nullptr, -1);
  KJ_EXPECT(ptr == nullptr);
  ptr = sqliteMemRealloc(nullptr, 0);
  KJ_EXPECT(ptr == nullptr);
  ptr = sqliteMemRealloc(nullptr, 1024);
  KJ_EXPECT(ptr != nullptr);
  sqliteMemFree(ptr);

  // sqliteMemRealloc should return a different pointer if a larger size is requested.
  ptr = sqliteMemMalloc(1024);
  void* new_ptr = sqliteMemRealloc(ptr, 1024 * 1024);
  KJ_EXPECT(ptr != new_ptr);
  KJ_EXPECT(ptr != nullptr);
  if (expectEnforcedLimits) {
    // Realloc was rejected: new_ptr is nullptr and ptr still owns the original allocation.
    KJ_EXPECT(new_ptr == nullptr);
    sqliteMemFree(ptr);
  } else {
    KJ_EXPECT(new_ptr != nullptr);
    sqliteMemFree(new_ptr);
  }

  // sqliteMemRealloc with a valid pointer and negative size returns a nullptr. Note that ptr is
  // implicitly freed by the preceding call to sqliteMemRealloc.
  ptr = sqliteMemMalloc(1024);
  KJ_EXPECT(ptr != nullptr);
  new_ptr = sqliteMemRealloc(ptr, -1);
  KJ_EXPECT(new_ptr == nullptr);
  // sqliteMemRealloc with a valid pointer and zero size returns a nullptr. Note again that ptr is
  // implicitly freed by the preceding call to sqliteMemRealloc.
  ptr = sqliteMemMalloc(1024);
  KJ_EXPECT(ptr != nullptr);
  new_ptr = sqliteMemRealloc(ptr, 0);
  KJ_EXPECT(new_ptr == nullptr);
}

KJ_TEST("sqlite3_mem_methods work without SqliteMemoryScope") {
  // We expect a bunch of error logs, but we do not crash.
  KJ_EXPECT_LOG(ERROR, "sqliteMemMalloc did not find a valid scope.");
  KJ_EXPECT_LOG(ERROR, "sqliteMemFree did not find a valid scope.");
  KJ_EXPECT_LOG(ERROR, "sqliteMemMalloc did not find a valid scope.");
  KJ_EXPECT_LOG(ERROR, "sqliteMemFree did not find a valid scope.");
  KJ_EXPECT_LOG(ERROR, "sqliteMemMalloc did not find a valid scope.");
  KJ_EXPECT_LOG(ERROR, "sqliteMemFree did not find a valid scope.");
  KJ_EXPECT_LOG(ERROR, "sqliteMemMalloc did not find a valid scope.");
  KJ_EXPECT_LOG(ERROR, "sqliteMemRealloc did not find a valid scope.");
  KJ_EXPECT_LOG(ERROR, "sqliteMemFree did not find a valid scope.");
  KJ_EXPECT_LOG(ERROR, "sqliteMemMalloc did not find a valid scope.");
  KJ_EXPECT_LOG(ERROR, "sqliteMemFree did not find a valid scope.");
  KJ_EXPECT_LOG(ERROR, "sqliteMemMalloc did not find a valid scope.");
  KJ_EXPECT_LOG(ERROR, "sqliteMemFree did not find a valid scope.");
  test_sqlite3_mem_methods(/*expectEnforcedLimits*/ false);
}

KJ_TEST("sqlite3_mem_methods work with SqliteMemoryScope and high limits") {
  SqliteMemoryAccount memory;
  SqliteMemoryScope scope(memory, 2 * 1024 * 1024);
  test_sqlite3_mem_methods(/*expectEnforcedLimits*/ false);
}

KJ_TEST("sqlite3_mem_methods work with SqliteMemoryScope and low limits") {
  SqliteMemoryAccount memory;
  SqliteMemoryScope scope(memory, 512 * 1024);
  test_sqlite3_mem_methods(/*expectEnforcedLimits*/ true);
}

KJ_TEST("sqlite3_mem_methods correctly modify the SqliteMemoryScope memoryBytes") {
  auto runThread = [&]() {
    SqliteMemoryAccount memory;
    SqliteMemoryScope scope(memory, 1024 * 1024);

    // sqliteMemMalloc followed by sqliteMemFree should result in a zero memory.bytes().
    void* p1 = sqliteMemMalloc(1024);
    KJ_EXPECT(p1 != nullptr);
    KJ_EXPECT(memory.bytes() >= 1024);
    sqliteMemFree(p1);
    KJ_EXPECT(memory.bytes() == 0);

    // Multiple sqliteMemMalloc's should increase memory.bytes() respectively.
    void* p2 = sqliteMemMalloc(4096);
    KJ_EXPECT(p2 != nullptr);
    KJ_EXPECT(memory.bytes() >= 4096);
    void* p3 = sqliteMemMalloc(4096);
    KJ_EXPECT(p3 != nullptr);
    KJ_EXPECT(memory.bytes() >= 8192);
    size_t memoryBytesSnapshot = memory.bytes();

    // sqliteMemMalloc leaves memory.bytes() unchanged when hardLimitBytes is exceeded.
    KJ_EXPECT(sqliteMemMalloc(1024 * 1024) == nullptr);
    KJ_EXPECT(memory.bytes() == memoryBytesSnapshot);

    // sqliteMemRealloc with an increase in size should increase memory.bytes() respectively, but less than
    // a sqliteMemMalloc of equivalent size.
    void* p4 = sqliteMemRealloc(p2, 8192);
    KJ_EXPECT(p4 != nullptr);
    KJ_EXPECT(memory.bytes() >= 12288);
    KJ_EXPECT(memory.bytes() <= 16384);

    // sqliteMemRealloc with an decrease in size should decrease memory.bytes() respectively.
    void* p5 = sqliteMemRealloc(p3, 1024);
    KJ_EXPECT(p5 != nullptr);
    KJ_EXPECT(memory.bytes() >= 9216);
    KJ_EXPECT(memory.bytes() <= 12288);
    memoryBytesSnapshot = memory.bytes();

    // sqliteMemRealloc leaves memory.bytes() unchanged when hardLimitBytes is exceeded.
    KJ_EXPECT(sqliteMemRealloc(p5, 1024 * 1024) == nullptr);
    KJ_EXPECT(memory.bytes() == memoryBytesSnapshot);

    // sqliteMemFree on all active pointers should result in a zero memory.bytes().
    sqliteMemFree(p4);
    sqliteMemFree(p5);
    KJ_EXPECT(memory.bytes() == 0);
  };

  kj::Thread thread1(runThread);
  kj::Thread thread2(runThread);
}

KJ_TEST("SqliteMemoryScope shares limits only for the same database") {
  SqliteMemoryAccount memory;
  SqliteMemoryScope outerScope(memory, 1024 * 1024);

  void* p1 = sqliteMemMalloc(1024);
  KJ_EXPECT(p1 != nullptr);
  size_t memoryBytesSnapshot = memory.bytes();
  KJ_EXPECT(memoryBytesSnapshot >= 1024);

  {
    SqliteMemoryScope innerScope(memory, 512);

    void* p2 = sqliteMemMalloc(2048);
    KJ_EXPECT(p2 != nullptr);
    KJ_EXPECT(memory.bytes() > memoryBytesSnapshot);
    sqliteMemFree(p2);
  }
  {
    SqliteMemoryAccount otherMemory;
    SqliteMemoryScope otherScope(otherMemory, 512);
    KJ_EXPECT(sqliteMemMalloc(2048) == nullptr);
    KJ_EXPECT(SqliteMemoryScope::wasLimitRefused());
    KJ_EXPECT(otherMemory.bytes() == 0 && memory.bytes() == memoryBytesSnapshot);
  }

  KJ_EXPECT(!SqliteMemoryScope::wasLimitRefused());
  void* p3 = sqliteMemMalloc(512);
  KJ_EXPECT(p3 != nullptr);
  KJ_EXPECT(memory.bytes() >= memoryBytesSnapshot);

  sqliteMemFree(p1);
  sqliteMemFree(p3);
  KJ_EXPECT(memory.bytes() == 0);
}

KJ_TEST("SQLite memory is released to the database that owns it, whichever scope frees it") {
  const auto detached = getDetachedSqliteMemoryBytes();
  SqliteMemoryAccount otherMemory;
  void* own;
  {
    SqliteMemoryScope other(otherMemory, kj::maxValue);
    own = sqliteMemMalloc(1024);
    KJ_ASSERT(own != nullptr);
  }
  const auto otherCharge = otherMemory.bytes();
  KJ_ASSERT(otherCharge > 0);
  {
    SqliteMemoryAccount memory;
    void* late;
    {
      SqliteMemoryScope owner(memory, kj::maxValue);
      late = sqliteMemMalloc(512);
      KJ_ASSERT(late != nullptr);
      const auto baseline = memory.bytes();
      auto* block = sqliteMemMalloc(1024);
      KJ_ASSERT(block != nullptr);
      KJ_EXPECT(memory.bytes() > baseline);
      {
        SqliteMemoryScope other(otherMemory, kj::maxValue);
        sqliteMemFree(block);
        KJ_EXPECT(memory.bytes() == baseline);
        KJ_EXPECT(otherMemory.bytes() == otherCharge);
      }
      KJ_EXPECT(memory.bytes() == baseline);
      KJ_EXPECT(otherMemory.bytes() == otherCharge);
    }
    {
      SqliteMemoryScope other(otherMemory, kj::maxValue);
      sqliteMemFree(late);
      KJ_EXPECT(memory.bytes() == 0);
      KJ_EXPECT(otherMemory.bytes() == otherCharge);
    }
  }
  // Nothing stays charged to the destroyed account.
  KJ_EXPECT(getDetachedSqliteMemoryBytes() == detached);
  KJ_EXPECT(otherMemory.bytes() == otherCharge);
  {
    SqliteMemoryScope other(otherMemory, kj::maxValue);
    sqliteMemFree(own);
  }
  KJ_EXPECT(otherMemory.bytes() == 0);
}

KJ_TEST("SQLite memory is charged to the database that owns it, whichever scope reallocates it") {
  const auto detached = getDetachedSqliteMemoryBytes();
  SqliteMemoryAccount otherMemory;
  void* own;
  {
    SqliteMemoryScope other(otherMemory, kj::maxValue);
    own = sqliteMemMalloc(256);
    KJ_ASSERT(own != nullptr);
  }
  const auto otherCharge = otherMemory.bytes();
  {
    SqliteMemoryAccount memory;
    SqliteMemoryScope owner(memory, kj::maxValue);
    void* block = sqliteMemMalloc(1024);
    KJ_ASSERT(block != nullptr);
    static_cast<char*>(block)[0] = 'a';
    static_cast<char*>(block)[1023] = 'z';
    {
      SqliteMemoryScope other(otherMemory, 512);
      void* grown = sqliteMemRealloc(block, 8192);
      KJ_ASSERT(grown != nullptr);
      KJ_EXPECT(static_cast<char*>(grown)[0] == 'a' && static_cast<char*>(grown)[1023] == 'z');
      KJ_EXPECT(!SqliteMemoryScope::wasLimitRefused());
      KJ_EXPECT(memory.bytes() >= 8192);
      KJ_EXPECT(otherMemory.bytes() == otherCharge);
      block = grown;
    }
    KJ_EXPECT(memory.bytes() >= 8192);
    {
      SqliteMemoryScope other(otherMemory, kj::maxValue);
      sqliteMemFree(block);
      KJ_EXPECT(memory.bytes() == 0);
      KJ_EXPECT(otherMemory.bytes() == otherCharge);
      sqliteMemFree(own);
    }
  }
  KJ_EXPECT(getDetachedSqliteMemoryBytes() == detached);
  KJ_EXPECT(otherMemory.bytes() == 0);
}

KJ_TEST("SQLite memory of a destroyed account stays charged to it until freed") {
  const auto baseline = getDetachedSqliteMemoryBytes();
  auto owned = kj::heap<SqliteMemoryAccount>();
  void* first;
  void* second;
  {
    SqliteMemoryScope owner(*owned, kj::maxValue);
    first = sqliteMemMalloc(1024);
    second = sqliteMemMalloc(1024);
    KJ_ASSERT(first != nullptr && second != nullptr);
  }
  const auto charged = owned->bytes();
  owned = nullptr;
  KJ_EXPECT(getDetachedSqliteMemoryBytes() == baseline + charged);

  SqliteMemoryAccount otherMemory;
  {
    SqliteMemoryScope other(otherMemory, kj::maxValue);
    // A reallocation stays charged to the owner, and so does its release.
    second = sqliteMemRealloc(second, 8192);
    KJ_ASSERT(second != nullptr);
    KJ_EXPECT(otherMemory.bytes() == 0);
    KJ_EXPECT(getDetachedSqliteMemoryBytes() > baseline + charged);
    sqliteMemFree(second);
    KJ_EXPECT(otherMemory.bytes() == 0);
  }
  // No scope is needed to release it.
  sqliteMemFree(first);
  KJ_EXPECT(getDetachedSqliteMemoryBytes() == baseline);
}

KJ_TEST("SQLite memory changed elsewhere is counted before its owner releases it") {
  SqliteMemoryAccount memory;
  SqliteMemoryAccount otherMemory;
  {
    SqliteMemoryScope owner(memory, kj::maxValue);
    const auto baseline = memory.bytes();
    void* block = sqliteMemMalloc(1024);
    KJ_ASSERT(block != nullptr);
    {
      kj::Thread thread([&] {
        SqliteMemoryScope other(otherMemory, kj::maxValue);
        block = sqliteMemRealloc(block, 8192);
      });
    }
    KJ_ASSERT(block != nullptr);
    KJ_EXPECT(memory.bytes() >= baseline + 8192);
    sqliteMemFree(block);
    KJ_EXPECT(memory.bytes() == baseline);
  }
  KJ_EXPECT(memory.bytes() == 0);
  KJ_EXPECT(otherMemory.bytes() == 0);
}

KJ_TEST("SQLite memory grown elsewhere is held to the limit of the database that owns it") {
  constexpr size_t limit = 4096;
  SqliteMemoryAccount memory(limit);
  SqliteMemoryAccount otherMemory;
  void* block;
  {
    SqliteMemoryScope owner(memory, limit);
    block = sqliteMemMalloc(1024);
    KJ_ASSERT(block != nullptr);
    static_cast<char*>(block)[0] = 'a';
    static_cast<char*>(block)[1023] = 'z';
  }
  const auto charged = memory.bytes();
  {
    SqliteMemoryScope other(otherMemory, kj::maxValue);
    SqliteMemoryScope::clearLimitRefusal();
    void* refused = sqliteMemRealloc(block, 8192);
    if (refused != nullptr) block = refused;
    KJ_ASSERT(refused == nullptr);
    KJ_EXPECT(SqliteMemoryScope::getLimitRefusal() == SqliteMemoryScope::LimitRefusal::DATABASE);
    KJ_EXPECT(memory.bytes() == charged);
    // The refused block is unchanged, and growth within the limit still succeeds.
    KJ_EXPECT(static_cast<char*>(block)[0] == 'a' && static_cast<char*>(block)[1023] == 'z');
    SqliteMemoryScope::clearLimitRefusal();
    void* grown = sqliteMemRealloc(block, 2048);
    KJ_ASSERT(grown != nullptr);
    KJ_EXPECT(!SqliteMemoryScope::wasLimitRefused());
    KJ_EXPECT(static_cast<char*>(grown)[0] == 'a' && static_cast<char*>(grown)[1023] == 'z');
    block = grown;
    KJ_EXPECT(memory.bytes() >= 2048 && memory.bytes() <= limit);
    KJ_EXPECT(otherMemory.bytes() == 0);
  }
  {
    SqliteMemoryScope owner(memory, limit);
    sqliteMemFree(block);
  }
  KJ_EXPECT(memory.bytes() == 0);
}

KJ_TEST("getSqliteProcessMemoryUsed() counts SQLite's allocations") {
  installSqliteCustomAllocator();
  SqliteMemoryAccount memory;
  SqliteMemoryScope scope(memory, kj::maxValue);
  size_t before = getSqliteProcessMemoryUsed();

  void* ptr = sqlite3_malloc(4096);
  KJ_ASSERT(ptr != nullptr);
  KJ_EXPECT(getSqliteProcessMemoryUsed() >= before + 4096);

  sqlite3_free(ptr);
  KJ_EXPECT(getSqliteProcessMemoryUsed() == before);
}

}  // namespace
}  // namespace workerd
