// Coworkerd: see coworkerd-wal-shipper.h.
#include "coworkerd-wal-shipper.h"
#include "coworkerd-wal-wire.h"

#include <sqlite3.h>
#include <unistd.h>

#include <kj/debug.h>
#include <kj/vector.h>

#include <chrono>
#include <cstdlib>

namespace workerd::server {
namespace {

using namespace wal;

struct Settings {
  uint64_t checkpointBytes = 4u << 20;
  // One message carries at most this many bytes of frames, cut at a commit frame: a request that commits many
  // transactions before the callback runs would otherwise hand the node one message of all of them.
  uint64_t recordBytes = 8u << 20;
};

uint64_t numberFromEnvironment(const char* variable, uint64_t fallback, uint64_t max) {
  const char* text = std::getenv(variable);
  if (text == nullptr || *text == '\0') return fallback;
  uint64_t value = 0;
  for (const char* p = text; *p; ++p) {
    KJ_REQUIRE(*p >= '0' && *p <= '9' && value <= max, variable, "must be a number");
    value = value * 10 + uint64_t(*p - '0');
  }
  KJ_REQUIRE(value <= max, variable, "is too large");
  return value;
}

const Settings& settings() {
  static const Settings value = []() {
    Settings s;
    s.checkpointBytes = numberFromEnvironment("COWORKERD_DO_CHECKPOINT_BYTES", 4u << 20, 1ull << 40);
    s.recordBytes = numberFromEnvironment("COWORKERD_DO_RECORD_BYTES", 8u << 20, 1ull << 30);
    return s;
  }();
  return value;
}

int64_t monoNs() {
  return std::chrono::duration_cast<std::chrono::nanoseconds>(
      std::chrono::steady_clock::now().time_since_epoch())
      .count();
}

void logRow(kj::StringPtr row) {
  auto line = kj::str("[do-log] ", row, "\n");
  size_t done = 0;
  while (done < line.size()) {
    ssize_t n = ::write(STDERR_FILENO, line.begin() + done, line.size() - done);
    if (n <= 0) break;
    done += n;
  }
}

kj::String jsonString(kj::StringPtr text) {
  kj::Vector<char> out;
  out.add('"');
  for (char c: text) {
    if (c == '"' || c == '\\') {
      out.add('\\');
      out.add(c);
    } else if (uint8_t(c) < 0x20) {
      out.add(' ');
    } else {
      out.add(c);
    }
  }
  out.add('"');
  out.add('\0');
  return kj::String(out.releaseAsArray());
}

uint32_t getBe32(const kj::byte* p) {
  return (uint32_t(p[0]) << 24) | (uint32_t(p[1]) << 16) | (uint32_t(p[2]) << 8) | uint32_t(p[3]);
}
// SQLite's walChecksumBytes(): pairs of 32-bit words, native byte order unless the WAL magic's low bit asks for
// big-endian words.
void walChecksum(bool bigEndianWords, const kj::byte* data, size_t size, uint32_t& s1, uint32_t& s2) {
  KJ_ASSERT(size % 8 == 0);
  uint32_t a = s1, b = s2;
  if (bigEndianWords) {
    for (size_t i = 0; i < size; i += 8) {
      a += getBe32(data + i) + b;
      b += getBe32(data + i + 4) + a;
    }
  } else {
    for (size_t i = 0; i < size; i += 8) {
      uint32_t w[2];
      memcpy(w, data + i, 8);
      a += w[0] + b;
      b += w[1] + a;
    }
  }
  s1 = a;
  s2 = b;
}

void readWalHeader(const kj::ReadableFile& file, DurableWalPosition& position) {
  KJ_REQUIRE(file.read(0, kj::arrayPtr(position.header.data(), position.header.size())) == 32);
  const auto* header = position.header.data();
  position.magic = getBe32(header);
  KJ_REQUIRE((position.magic & 0xFFFFFFFE) == 0x377f0682, "not a WAL header", position.magic);
  walChecksum(position.magic & 1, header, 24, position.checksum1, position.checksum2);
  KJ_REQUIRE(position.checksum1 == getBe32(header + 24) && position.checksum2 == getBe32(header + 28),
      "WAL header checksum");
  position.pageSize = getBe32(header + 8);
  position.salt1 = getBe32(header + 16);
  position.salt2 = getBe32(header + 20);
}

bool readWalFrame(const kj::byte* frame, uint32_t magic, uint32_t pageSize,
    uint32_t salt1, uint32_t salt2, uint32_t& s1, uint32_t& s2) {
  if (getBe32(frame + 8) != salt1 || getBe32(frame + 12) != salt2 || getBe32(frame) == 0) return false;
  walChecksum(magic & 1, frame, 8, s1, s2);
  walChecksum(magic & 1, frame + 24, pageSize, s1, s2);
  return s1 == getBe32(frame + 16) && s2 == getBe32(frame + 20);
}

}  // namespace

DurableWalPosition readDurableWalPosition(const kj::Directory& directory, const kj::Path& path) {
  SqliteDatabase::checkWalFence(directory, path);
  DurableWalPosition position;
  auto file = directory.tryOpenFile(path);
  auto& wal = *KJ_UNWRAP_OR(file, return position);
  const uint64_t size = wal.stat().size;
  if (size < 32) return position;
  readWalHeader(wal, position);
  const auto pageSize = position.pageSize;
  KJ_REQUIRE(pageSize >= 512 && pageSize <= 65536 && (pageSize & (pageSize - 1)) == 0,
      "invalid WAL page size");
  const size_t frameSize = 24 + pageSize;
  auto buffer = kj::heapArray<kj::byte>(((1u << 20) / frameSize) * frameSize);
  uint32_t s1 = position.checksum1, s2 = position.checksum2, frameCount = 0;
  uint64_t offset = 32;
  while (size - offset >= frameSize) {
    const size_t bytes = kj::min<uint64_t>(size - offset, buffer.size());
    const size_t frames = wal.read(offset, buffer.first(bytes)) / frameSize;
    if (frames == 0) break;
    for (size_t i = 0; i < frames; ++i) {
      const auto* frame = buffer.begin() + i * frameSize;
      if (!readWalFrame(frame, position.magic, pageSize, position.salt1, position.salt2, s1, s2)) {
        return position;
      }
      KJ_REQUIRE(frameCount < UINT32_MAX, "WAL exceeds SQLite frame index");
      ++frameCount;
      if (getBe32(frame + 4) != 0) {
        position.frames = frameCount;
        position.checksum1 = s1;
        position.checksum2 = s2;
      }
    }
    offset += frames * frameSize;
  }
  return position;
}

namespace {

kj::Array<kj::byte> alarmMessage(kj::StringPtr objectName, uint facetId,
    kj::Maybe<kj::Date> scheduledTime, uint64_t openId) {
  Writer w;
  w.u8(MSG_ALARM);
  w.str(kj::str(objectName, "/", facetId));
  w.str(objectName);
  w.u32(facetId);
  KJ_IF_SOME(time, scheduledTime) {
    w.u8(1);
    w.u64(uint64_t((time - kj::UNIX_EPOCH) / kj::MILLISECONDS));
  } else {
    w.u8(0);
    w.u64(0);
  }
  w.u64(monoNs());
  return w.finish(openId);
}

}  // namespace

void DurableLogShipper::reportActorReset(kj::StringPtr code) {
  if (openId == 0) return;
  Writer message;
  message.u8(MSG_ACTOR_RESET);
  message.str(name.objectName);
  message.str(code);
  channel.send(openId, message.finish(openId));
}

kj::Maybe<kj::Date> readDurableAlarm(SqliteDatabase& db) {
  {
    auto exists =
        db.run("SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = '_cf_METADATA'");
    if (exists.isDone()) return kj::none;
  }
  auto query = db.run("SELECT value FROM _cf_METADATA WHERE key = 1");
  if (query.isDone() || query.isNull(0)) return kj::none;
  return kj::UNIX_EPOCH + query.getInt64(0) * kj::NANOSECONDS;
}

// Only position-aware opens need a second reader or a close listener.
// Explicit close can precede shipper destruction and delayed notifications.
class DurableLogShipper::Positions final: public SqliteDatabase::ResetListener {
 public:
  Positions(SqliteDatabase& database, kj::StringPtr path, uint64_t openId, uint64_t through,
      kj::Maybe<kj::Function<void(const DurablePosition&)>> save)
      : ResetListener(database), readers(&database), saveBase(kj::mv(save)) {
    if (saveBase != kj::none) {
      // Open the WAL through the trusted query path even for a fresh database.
      // Otherwise SQLite's first checkpoint query runs an internal PRAGMA.
      db.run("PRAGMA page_count");
      image.emplace(db, path.cStr(), openId, through, &db);
    } else {
      snapshotThrough = through;
    }
  }

  void beforeSqliteClose(SqliteDatabase::CloseReason reason) override {
    if (reason == SqliteDatabase::CloseReason::CLEAR) return;
    KJ_REQUIRE(reason != SqliteDatabase::CloseReason::RESET,
        "clear a positioned database in a WAL transaction");
    retire();
  }

  void retire() {
    closed = true;
    readers.close();
    image = kj::none;
    snapshotThrough = kj::none;
  }

  bool closed = false;
  mutable DurableReaders readers;
  kj::Maybe<uint64_t> snapshotThrough;
  kj::Maybe<kj::Function<void(const DurablePosition&)>> saveBase, saveWal;
  uint64_t recordedThrough = 0;
  kj::Maybe<DurableImage> image;
};

DurableLogShipper::DurableLogShipper(const kj::Directory& directory,
    kj::Path walPath,
    kj::Path databasePath,
    DurableObjectName name,
    SqliteDatabase& db,
    kj::Timer& timer,
    DurableWalChannel& channel,
    kj::Maybe<DurableWalPosition> prepared,
    uint64_t localOpenStartedNs)
    : directory(directory),
      walPath(kj::mv(walPath)),
      databasePath(kj::mv(databasePath)),
      name(kj::mv(name)),
      key(this->name.key()),
      db(&db),
      timer(timer),
      channel(channel) {
  // A prepared position may predate a failed publication on this path.
  // Check before configuring the database for shipping.
  SqliteDatabase::checkWalFence(directory, this->walPath);
  configure(db);
  // The files of an earlier instance of this object may still hold a WAL: its frames went to the replicator then,
  // so this instance starts after them -- and reports where it starts, because the earlier instance may have died
  // between a commit and its confirmation. The node compares the position with what it confirmed and breaks this
  // object when they differ: the frames it never confirmed must not be read by anybody.
  const auto position =
      prepared.orDefault([&] { return readDurableWalPosition(directory, this->walPath); });
  if (position.pageSize != 0) {
    haveHeader = true;
    magic = position.magic;
    pageSize = position.pageSize;
    salt1 = position.salt1;
    salt2 = position.salt2;
    cksum1 = position.checksum1;
    cksum2 = position.checksum2;
    readFrames = ackedFrames = hookFrames = position.frames;
    header = kj::heapArray(kj::arrayPtr(position.header.data(), position.header.size()));
  }
  openId = channel.registerShipper(*this);
  try {
    sendOpen(localOpenStartedNs == 0 ? 0 : uint64_t(monoNs()) - localOpenStartedNs);
  } catch (...) {
    channel.unregisterShipper(*this);
    throw;
  }
  // Only a constructed shipper clears its hook again. Install the hook,
  // whose context is this object, once nothing here can fail.
  db.setWalHook(&DurableLogShipper::walHook, this);
}

DurableLogShipper::~DurableLogShipper() noexcept(false) {
  KJ_DEFER(channel.unregisterShipper(*this));
  db->setWalHook(nullptr, nullptr);
  if (!channel.enabled()) return;
  Writer w;
  w.u8(MSG_CLOSED);
  w.str(key);
  w.u64(monoNs());
  // The database's size as this instance leaves it: a small object may never checkpoint, and the node needs its
  // size for the tenant's storage and for the object's own limit.
  w.u64(databaseBytes());
  auto message = w.finish(openId);
  if (deferredClose != nullptr) {
    *deferredClose = kj::mv(message);
    return;
  }
  // The database can still have dependent handles that write to its files.
  // Report the close only once SQLite confirms it.
  db->afterClose([&channel = channel, openId = openId, message = kj::mv(message)](
                     SqliteDatabase::CloseOutcome outcome) mutable {
    if (outcome == SqliteDatabase::CloseOutcome::CONFIRMED) channel.send(openId, kj::mv(message));
  });
}

void DurableLogShipper::DeferredClose::send() {
  if (message.size() != 0) channel->send(openId, kj::mv(message));
}

void DurableLogShipper::reportAfterDatabaseClose(DeferredClose& report) {
  KJ_REQUIRE(openId != 0 && deferredClose == nullptr);
  report.channel = &channel;
  report.openId = openId;
  deferredClose = &report.message;
}

void DurableLogShipper::configure(SqliteDatabase& database) {
  db = &database;
  // Direct opens and resets also need a WAL pager before installing the fence.
  database.run("PRAGMA journal_mode=WAL;");
  sqlite3* handle = database;
  // No checkpoint but the ones below: not after a commit, and not when the last connection closes -- the WAL must
  // keep every frame that has not been handed on.
  int previous = -1;
  sqlite3_db_config(handle, SQLITE_DBCONFIG_NO_CKPT_ON_CLOSE, 1, &previous);
  // The owner does not wait for its own disk: this machine's files are a cache, and the write is durable once the
  // node's peers hold its frames (docs/s3-truth-and-durable-objects.md, section 5.3).
  database.run(SqliteDatabase::QueryOptions{.regulator = SqliteDatabase::TRUSTED},
      "PRAGMA synchronous=OFF;"_kj);
  if (auto* limit = database.getWalTransactionLimit()) {
    limit->setPageSize(database.run("PRAGMA page_size").getInt(0));
  }
  // Each hook supplies the end frame of one published transaction.
  // The file can also contain uncommitted or uncertain frames.
  database.enableWalFence();
}

void DurableLogShipper::afterReset(SqliteDatabase& database) {
  configure(database);
  database.setWalHook(&DurableLogShipper::walHook, this);
  walFile = kj::none;
  haveHeader = false;
  headerSent = false;
  readFrames = 0;
  ackedFrames = 0;
  hookFrames = 0;
  commitEnds.clear();
  nextCommit = 0;
  sealedFrames = 0;
  checkpointAsked = false;
  pendingFrames.clear();
  pendingCount = 0;
  pendingCommits = 0;
  inFlight.clear();
  ++generation;
  Writer w;
  w.u8(MSG_RESET);
  w.str(key);
  w.str(name.objectName);
  w.str(name.storageId);
  w.u32(name.facetId);
  w.u32(name.parentFacetId);
  w.str(name.facetName);
  w.u64(monoNs());
  channel.send(openId, w.finish(openId));
}

void DurableLogShipper::reportAlarm(kj::Maybe<kj::Date> scheduledTime) {
  channel.send(openId, alarmMessage(name.objectName, name.facetId, scheduledTime, openId));
}

void DurableLogShipper::bindFacets(
    kj::Function<void(kj::StringPtr)> remove, kj::Function<kj::Own<void>()> clear) {
  KJ_REQUIRE(removeFacet == kj::none && clearSubtree == kj::none);
  removeFacet = kj::mv(remove);
  clearSubtree = kj::mv(clear);
}

void DurableLogShipper::deleteFacet(kj::StringPtr name) {
  KJ_REQUIRE(broken == kj::none && !db->needsWalRecovery());
  KJ_REQUIRE_NONNULL(removeFacet)(name);
}

kj::Own<void> DurableLogShipper::beginClear() {
  KJ_REQUIRE(broken == kj::none && !db->needsWalRecovery());
  return KJ_REQUIRE_NONNULL(clearSubtree)();
}

void DurableLogShipper::startPositions(uint64_t through,
    kj::Maybe<kj::Function<void(const DurablePosition&)>> save,
    kj::Maybe<kj::Function<void(const DurablePosition&)>> saveWal) {
  KJ_REQUIRE(positions.get() == nullptr && broken == kj::none);
  KJ_REQUIRE(saveWal == kj::none || save != kj::none);
  positions = kj::heap<Positions>(*db, databasePath.toString(), openId, through, kj::mv(save));
  positions->saveWal = kj::mv(saveWal);
  positions->recordedThrough = through;
}

DurableSnapshot DurableLogShipper::snapshot() const {
  KJ_REQUIRE(!db->needsWalRecovery(), "WAL recovery required");
  KJ_REQUIRE(positions.get() != nullptr && !positions->closed, "no live positioned database");
  KJ_IF_SOME(current, positions->image) return current.snapshot();
  return DurableSnapshot(*db, KJ_REQUIRE_NONNULL(positions->snapshotThrough), &positions->readers);
}

DurablePosition DurableLogShipper::position() const {
  KJ_REQUIRE(!db->needsWalRecovery(), "WAL recovery required");
  KJ_REQUIRE(positions.get() != nullptr && !positions->closed, "no live positioned database");
  return KJ_REQUIRE_NONNULL(positions->image).position();
}

bool DurableLogShipper::onRecorded(const DurablePosition& value) {
  if (positions.get() == nullptr || positions->closed || db->needsWalRecovery()) return false;
  KJ_IF_SOME(current, positions->image) {
    if (!current.recorded(value)) return false;
    maybeCheckpoint("recorded"_kj);
    return true;
  }
  return false;
}

int DurableLogShipper::walHook(void* arg, sqlite3*, const char*, int frames) {
  auto& self = *reinterpret_cast<DurableLogShipper*>(arg);
  if (self.db->needsWalRecovery()) return SQLITE_ERROR;
  if (frames >= 0) {
    self.hookFrames = uint32_t(frames);
    self.commitEnds.add(self.hookFrames);
    if (auto* state = self.positions.get()) {
      KJ_IF_SOME(current, state->image) current.committed(self.hookFrames);
      KJ_IF_SOME(through, state->snapshotThrough) {
        if (through == UINT64_MAX) state->snapshotThrough = kj::none;
        else ++through;
      }
    }
  }
  return SQLITE_OK;
}

// Only the WAL hook publishes frames. An otherwise valid marker beyond it
// can belong to a failed commit whose cleanup also failed.
void DurableLogShipper::readNewFrames() {
  if (readFrames == hookFrames) return;
  KJ_REQUIRE(readFrames < hookFrames && nextCommit < commitEnds.size(),
      "missing WAL publication boundary");
  int64_t start = monoNs();
  // A rejected first commit can leave just a header. SQLite may replace
  // its salts on the next write, even after an empty callback or a cold
  // scan. Only a committed prefix fixes the header and checksum chain.
  if (readFrames == 0 || walFile == kj::none) {
    walFile = directory.tryOpenFile(walPath);
  }
  auto& file = KJ_REQUIRE_NONNULL(walFile, "missing published WAL");
  if (readFrames == 0) {
    DurableWalPosition position;
    readWalHeader(*file, position);
    magic = position.magic;
    pageSize = position.pageSize;
    salt1 = position.salt1;
    salt2 = position.salt2;
    cksum1 = position.checksum1;
    cksum2 = position.checksum2;
    header = kj::heapArray(kj::arrayPtr(position.header.data(), position.header.size()));
    haveHeader = true;
    headerSent = false;
    readFrames = 0;
    ackedFrames = 0;
    sealedFrames = 0;
  }
  // FULL sync can repeat a commit marker to pad a sector. Count and
  // split only at hook boundaries, keeping every padding frame with its
  // transaction. A single large transaction still travels whole.
  const uint64_t frameSize = 24 + pageSize;
  const auto* limit = db->getWalTransactionLimit();
  size_t end = nextCommit;
  uint32_t through = readFrames;
  while (end < commitEnds.size()) {
    const auto boundary = commitEnds[end];
    KJ_REQUIRE(boundary > through && boundary <= hookFrames, "invalid WAL publication boundary");
    const uint64_t candidate = uint64_t(boundary - readFrames) * frameSize;
    if (limit != nullptr && end != nextCommit &&
        pendingFrames.size() + candidate > limit->capacity()) break;
    through = boundary;
    ++end;
    if (pendingFrames.size() + candidate >= settings().recordBytes) break;
  }

  const uint64_t offset = 32 + uint64_t(readFrames) * frameSize;
  const uint64_t bytes = uint64_t(through - readFrames) * frameSize;
  auto buffer = kj::heapArray<kj::byte>(bytes);
  KJ_REQUIRE(file->read(offset, buffer) == bytes, "short published WAL");
  uint32_t s1 = cksum1, s2 = cksum2;
  size_t commit = nextCommit;
  for (uint32_t frame = readFrames; frame < through; ++frame) {
    const auto* f = buffer.begin() + uint64_t(frame - readFrames) * frameSize;
    KJ_REQUIRE(readWalFrame(f, magic, pageSize, salt1, salt2, s1, s2),
        "invalid published WAL frame", frame + 1);
    if (frame + 1 == commitEnds[commit]) {
      KJ_REQUIRE(getBe32(f + 4) != 0, "missing WAL commit marker", frame + 1);
      ++commit;
    }
  }

  if (pendingCount == 0) {
    pendingFirst = readFrames + 1;
    pendingCommitNs = start;
  }
  pendingFrames.addAll(buffer);
  pendingCount += through - readFrames;
  pendingCommits += end - nextCommit;
  readFrames = through;
  cksum1 = s1;
  cksum2 = s2;
  nextCommit = end;
  if (nextCommit == commitEnds.size()) {
    commitEnds.clear();
    nextCommit = 0;
  }
  pendingReadNs += monoNs() - start;
}

kj::Promise<void> DurableLogShipper::sendPending() {
  if (pendingCount == 0) {
    // Nothing new: this commit's frames went with an earlier message (one callback can cover several commits), or
    // it wrote no page. Either way the answer waits for the latest confirmation.
    KJ_IF_SOME(last, lastAck) {
      return last.addBranch();
    }
    return kj::READY_NOW;
  }
  uint64_t request = channel.nextRequest();
  Writer w;
  w.u8(MSG_FRAMES);
  w.u64(request);
  w.str(key);
  w.str(name.objectName);
  w.str(name.storageId);
  w.u32(name.facetId);
  w.u32(name.parentFacetId);
  w.str(name.facetName);
  w.u64(generation);
  w.u32(salt1);
  w.u32(salt2);
  w.u32(pageSize);
  w.u32(pendingFirst);
  w.u32(pendingCount);
  w.u32(pendingCommits);
  w.u64(pendingCommitNs);
  w.u64(pendingReadNs);
  w.u64(monoNs());
  // A generation's header goes with its first frames, so every message can be checked on its own.
  if (!headerSent) {
    w.u8(1);
    w.bytes(header);
    headerSent = true;
  } else {
    w.u8(0);
  }
  w.bytes(pendingFrames.asPtr());
  uint32_t endsAt = pendingFirst + pendingCount - 1;
  pendingFrames.clear();
  pendingCount = 0;
  pendingCommits = 0;
  pendingReadNs = 0;
  inFlight.insert(request, InFlight{generation, endsAt});
  auto promise = channel.sendFrames(*this, w.finish(openId), request, timer).fork();
  lastAck = promise.addBranch().fork();
  return promise.addBranch();
}

kj::Promise<void> DurableLogShipper::onCommit() {
  KJ_REQUIRE(!db->needsWalRecovery(), "WAL recovery required");
  KJ_IF_SOME(reason, broken) {
    // The node took this object away from this instance: nothing it commits is confirmed again.
    return kj::Promise<void>(KJ_EXCEPTION(FAILED, kj::str("jsg.Error: ", reason)));
  }
  // Everything committed since the last callback, in messages of at most COWORKERD_DO_RECORD_BYTES: the answer waits
  // for the last of them, and the node confirms an object's messages in the order they were sent.
  kj::Maybe<kj::Promise<void>> answer;
  for (;;) {
    const auto before = readFrames;
    readNewFrames();
    if (pendingCount == 0) break;
    answer = sendPending();
    if (broken != kj::none || readFrames == before) break;
  }
  KJ_IF_SOME(promise, answer) {
    return kj::mv(promise);
  }
  // Nothing new: this commit's frames went with an earlier message, or it wrote no page.
  return sendPending();
}

void DurableLogShipper::onAcked(uint64_t request) {
  KJ_IF_SOME(f, inFlight.find(request)) {
    if (f.generation == generation) ackedFrames = kj::max(ackedFrames, f.endsAt);
    inFlight.erase(request);
  }
  maybeCheckpoint("confirmed"_kj);
}

void DurableLogShipper::onRefused(uint64_t request) {
  // Local pages already contain this transaction. Do not export them or
  // allow backfill while waiting for a separate break notification.
  if (positions.get() != nullptr && inFlight.find(request) != kj::none) {
    onBreak("WAL write refused"_kj);
  }
  inFlight.erase(request);
}

void DurableLogShipper::onSealed(uint32_t s1, uint32_t s2, uint32_t upToFrame) {
  if (!haveHeader || s1 != salt1 || s2 != salt2) return;
  sealedFrames = kj::max(sealedFrames, upToFrame);
  maybeCheckpoint("sealed"_kj);
}

void DurableLogShipper::onBreak(kj::StringPtr reason) {
  if (broken == kj::none) {
    broken = kj::str(reason);
    if (positions.get() != nullptr) positions->retire();
    logRow(kj::str("{\"event\":\"broken\",\"object\":", jsonString(key), ",\"reason\":",
        jsonString(reason), ",\"monoNs\":", monoNs(), "}"));
  }
}

void DurableLogShipper::onCheckpointAsked() {
  checkpointAsked = true;
  maybeCheckpoint("idle"_kj);
}

uint64_t DurableLogShipper::walBytes() {
  KJ_IF_SOME(file, directory.tryOpenFile(walPath)) {
    return file->stat().size;
  }
  return 0;
}

uint64_t DurableLogShipper::databaseBytes() {
  KJ_IF_SOME(file, directory.tryOpenFile(databasePath)) {
    return file->stat().size;
  }
  return 0;
}

void DurableLogShipper::sendOpen(uint64_t localOpenNs) {
  if (!channel.enabled()) return;
  Writer w;
  w.u8(MSG_OPEN);
  w.str(key);
  w.str(name.objectName);
  w.str(name.storageId);
  w.u32(name.facetId);
  w.u32(name.parentFacetId);
  w.str(name.facetName);
  w.u32(salt1);
  w.u32(salt2);
  w.u32(readFrames);
  w.u64(walBytes());
  w.u64(databaseBytes());
  w.u64(monoNs());
  if (openId != 0) w.u64(localOpenNs);
  channel.send(openId, w.finish(openId));
}

// A checkpoint moves the WAL's pages into the database file and truncates it. It runs on this process's event loop
// and holds every object of the process while it does, so it is done when the WAL has grown past
// COWORKERD_DO_CHECKPOINT_BYTES or when the node says the object is idle. Everything read must have been handed to
// the replicator (frames in flight are in its hands, which is what lets a busy object checkpoint at all), the
// connection must be idle, and the WAL must hold nothing this shipper has not read.
void DurableLogShipper::maybeCheckpoint(kj::StringPtr reason) {
  if (!haveHeader || broken != kj::none || db->needsWalRecovery()) return;
  // TRUNCATE may backfill everything before returning BUSY at a reader's
  // restart lock. A subsequent writer could then recycle the WAL behind
  // readFrames. Leave the request pending until the last view is gone.
  // A positioned database must also wait for any possible refusal.
  if (positions.get() != nullptr) {
    if (positions->closed || positions->readers.size() != 0 || hasPendingWrites()) return;
    // Positioned writers with a base recorder export from the image's own
    // reader list. Do not synchronously RECORD a tip we cannot fold.
    KJ_IF_SOME(image, positions->image) {
      if (image.hasExportedReaders()) return;
    }
  }
  // Even opening the WAL to measure it can throw. Once Home stops
  // shipping this writer it must be impossible to publish another change.
  KJ_ON_SCOPE_FAILURE({
    if (db->hasWalAdmission()) db->retireWalWriter();
    onBreak("WAL checkpoint failed"_kj);
  });
  uint64_t bytes = walBytes();
  if (!checkpointAsked && bytes < settings().checkpointBytes) return;
  if (pendingCount != 0) return;
  sqlite3* handle = *db;
  if (sqlite3_get_autocommit(handle) == 0) return;
  if (hookFrames != readFrames) return;
  int64_t start = monoNs();
  int logFrames = -1, checkpointed = -1;
  int rc;
  {
    auto memoryScope = db->enterMemoryScope();
    if (positions.get() != nullptr && positions->image != kj::none) {
      auto& current = KJ_ASSERT_NONNULL(positions->image);
      KJ_IF_SOME(save, positions->saveWal) {
        if (ackedFrames != hookFrames) return;
        auto cursor = current.position();
        if (cursor.through > positions->recordedThrough) {
          save(cursor);
          positions->recordedThrough = cursor.through;
        }
        // On a verified reopen the selected prefix is already durable.
        // Arm this image even if no new commit needed a WAL record.
        KJ_REQUIRE(cursor.through == positions->recordedThrough && current.recorded(cursor),
            "WAL changed while recording its position");
      }
      if (!current.checkpoint(KJ_ASSERT_NONNULL(positions->saveBase))) return;
      rc = SQLITE_OK;
    } else {
      rc = sqlite3_wal_checkpoint_v2(handle, "main", SQLITE_CHECKPOINT_TRUNCATE, &logFrames, &checkpointed);
    }
  }
  int64_t took = monoNs() - start;
  if (rc != SQLITE_OK) {
    // SQLite can reset the index before truncating the file. The old
    // cursor can no longer prove which generation the next hook belongs to.
    if (rc != SQLITE_LOCKED && !(rc == SQLITE_BUSY && checkpointed < logFrames)) {
      onBreak("WAL checkpoint failed"_kj);
    }
    logRow(kj::str("{\"event\":\"checkpoint-failed\",\"object\":", jsonString(key), ",\"rc\":", rc,
        ",\"frames\":", readFrames, ",\"walBytes\":", bytes, "}"));
    return;
  }
  checkpointAsked = false;
  Writer w;
  w.u8(MSG_CHECKPOINT);
  w.str(key);
  w.u64(generation);
  w.u32(salt1);
  w.u32(salt2);
  w.u32(readFrames);
  w.u32(ackedFrames);
  w.u64(databaseBytes());
  w.u64(start);
  w.u64(took);
  w.str(reason);
  if (openId != 0) w.u64(bytes);
  channel.send(openId, w.finish(openId));
  // The next commit opens a new generation: a new header at the head of the truncated file, new salts, frames from
  // one again.
  haveHeader = false;
  headerSent = false;
  readFrames = 0;
  ackedFrames = 0;
  hookFrames = 0;
  commitEnds.clear();
  nextCommit = 0;
  sealedFrames = 0;
  walFile = kj::none;
  ++generation;
}

}  // namespace workerd::server
