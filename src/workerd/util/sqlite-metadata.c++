// Copyright (c) 2024 Cloudflare, Inc.
// Licensed under the Apache 2.0 license found in the LICENSE file or at:
//     https://opensource.org/licenses/Apache-2.0

#include "sqlite-metadata.h"

#include <kj/debug.h>

namespace workerd {

SqliteMetadata::SqliteMetadata(SqliteDatabase& db): ResetListener(db) {
  auto q = db.run("SELECT name FROM sqlite_master WHERE type='table' AND name='_cf_METADATA'");
  tableCreated = !q.isDone();
}

kj::Maybe<kj::Date> SqliteMetadata::getAlarm() {
  if (cacheState == kj::none) {
    cacheState = Cache{.alarmTime = getAlarmUncached()};
  }
  return KJ_ASSERT_NONNULL(cacheState).alarmTime;
}

kj::Maybe<kj::String> SqliteMetadata::getAlarmName() {
  if (getAlarm() == kj::none) return kj::none;
  auto query = db.run("SELECT value FROM _cf_METADATA WHERE key = ?", ALARM_NAME_KEY);
  if (query.isDone() || query.isNull(0)) return kj::none;
  return kj::str(query.getCheckedText(0));
}

bool SqliteMetadata::setAlarm(
    kj::Maybe<kj::Date> currentTime, bool allowUnconfirmed, kj::Maybe<kj::StringPtr> name) {
  if (currentTime == kj::none) name = kj::none;
  KJ_IF_SOME(c, cacheState) {
    if (c.alarmTime == currentTime) {
      if (name == kj::none) return false;
      KJ_IF_SOME(previous, getAlarmName()) {
        if (previous == KJ_ASSERT_NONNULL(name)) return false;
      }
    }
  }
  setAlarmUncached(currentTime, allowUnconfirmed, name);
  db.onRollback([this, oldCacheState = cacheState]() { cacheState = oldCacheState; });
  cacheState = Cache{.alarmTime = currentTime};
  return true;
}

kj::Maybe<kj::Date> SqliteMetadata::getAlarmUncached() {
  if (!tableCreated) {
    return kj::none;
  }

  auto query = ensureInitialized(/*allowUnconfirmed=*/false).stmtGetAlarm.run();
  if (query.isDone() || query.isNull(0)) {
    return kj::none;
  } else {
    return kj::UNIX_EPOCH + query.getInt64(0) * kj::NANOSECONDS;
  }
}

void SqliteMetadata::setAlarmUncached(
    kj::Maybe<kj::Date> currentTime, bool allowUnconfirmed, kj::Maybe<kj::StringPtr> name) {
  db.requireAlarmRoot();
  // Table creation can have its own commit. Only tag the alarm write.
  auto& statement = ensureInitialized(allowUnconfirmed).stmtSetAlarm;
  db.writeAlarm(currentTime, [&] {
    KJ_IF_SOME(t, currentTime) {
      auto nanos = (t - kj::UNIX_EPOCH) / kj::NANOSECONDS;
      KJ_IF_SOME(value, name) {
        statement.run({.allowUnconfirmed = allowUnconfirmed}, nanos, ALARM_NAME_KEY, value);
      } else {
        statement.run({.allowUnconfirmed = allowUnconfirmed}, nanos, ALARM_NAME_KEY, nullptr);
      }
    } else {
      statement.run({.allowUnconfirmed = allowUnconfirmed}, nullptr, ALARM_NAME_KEY, nullptr);
    }
  });
}

kj::Maybe<uint64_t> SqliteMetadata::getLocalDevelopmentBookmark() {
  auto query = ensureInitialized(/*allowUnconfirmed=*/false).stmtGetLocalDevelopmentBookmark.run();
  if (query.isDone() || query.isNull(0)) {
    return kj::none;
  } else {
    auto bookmark = query.getInt64(0);
    KJ_REQUIRE(bookmark >= 0);
    return bookmark;
  }
}

void SqliteMetadata::setLocalDevelopmentBookmark(uint64_t bookmark) {
  KJ_REQUIRE(bookmark <= static_cast<int64_t>(kj::maxValue));
  ensureInitialized(/*allowUnconfirmed=*/false)
      .stmtSetLocalDevelopmentBookmark.run(static_cast<int64_t>(bookmark));
}

SqliteMetadata::Initialized& SqliteMetadata::ensureInitialized(bool allowUnconfirmed) {
  if (!tableCreated) {
    db.run(SqliteDatabase::QueryOptions{.regulator = SqliteDatabase::TRUSTED,
             .allowUnconfirmed = allowUnconfirmed},
        R"(
      CREATE TABLE IF NOT EXISTS _cf_METADATA (
        key INTEGER PRIMARY KEY,
        value BLOB
      );
    )");
    tableCreated = true;
    db.onRollback([this]() { tableCreated = false; });
  }

  KJ_SWITCH_ONEOF(dbState) {
    KJ_CASE_ONEOF(uninitialized, Uninitialized) {
      return dbState.init<Initialized>(db);
    }
    KJ_CASE_ONEOF(initialized, Initialized) {
      return initialized;
    }
  }
  KJ_UNREACHABLE;
}

void SqliteMetadata::beforeSqliteClose(SqliteDatabase::CloseReason reason) {
  if (reason == SqliteDatabase::CloseReason::CLEAR) {
    db.onRollback([this, created = tableCreated, cached = cacheState] {
      tableCreated = created;
      cacheState = cached;
    });
  }
  // Drop the alarm cache in all cases. After a reset() the alarm is gone; after a close() the
  // next read must reach the closed connection and throw rather than report a stale value.
  cacheState = kj::none;

  if (reason != SqliteDatabase::CloseReason::CLOSE) {
    // The table is deleted along with the database and will need to be recreated on the next
    // operation. Leave `tableCreated` alone on close(): the table still exists in the file, and
    // clearing the flag would make getAlarmUncached() report "no alarm" without consulting the
    // (closed) database.
    tableCreated = false;
  }
}

}  // namespace workerd
