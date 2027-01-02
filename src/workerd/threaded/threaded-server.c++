// Copyright (c) 2026 Cloudflare, Inc.
// Licensed under the Apache 2.0 license found in the LICENSE file or at:
//     https://opensource.org/licenses/Apache-2.0

#include "resident-http-stream.h"
#include "fatal-attribution.h"
#include "execution-deadline.h"
#include "egress-connect.h"
#include "durable-reply.h"
#include "durable-object-id.h"
#include "protocol.h"
#include "session-read-boundary.h"

#include <workerd/api/actor-state.h>
#include <workerd/api/jsrpc-pipeline.capnp.h>
#include <workerd/api/memory-cache.h>
#include <workerd/api/worker-rpc.h>
#include <workerd/io/actor-cache.h>
#include <workerd/io/actor-sqlite.h>
#include <workerd/io/bundle-fs.h>
#include <workerd/io/compatibility-date.h>
#include <workerd/io/features.h>
#include <workerd/io/io-channels.h>
#include <workerd/io/io-context.h>
#include <workerd/io/io-thread-context.h>
#include <workerd/io/legacy-hibernation-manager.h>
#include <workerd/io/limit-enforcer.h>
#include <workerd/io/observer.h>
#include <workerd/io/tracer.h>
#include <workerd/io/tracked-wasm-instance.h>
#include <workerd/io/worker-entrypoint.h>
#include <workerd/io/worker-interface.h>
#include <workerd/jsg/async-context.h>
#include <workerd/jsg/coworkerd-rpc-code.h>
#include <workerd/jsg/isolate-thread-exit.h>
#include <workerd/jsg/setup.h>
#include <workerd/jsg/util.h>
#include <workerd/server/factory/coworkerd-alarm-limit.h>
#include <workerd/server/factory/coworkerd-durable-admission.h>
#include <workerd/server/factory/coworkerd-durable-cpu.h>
#include <workerd/server/factory/coworkerd-durable-placement.h>
#include <workerd/server/factory/coworkerd-durable-test-storage.h>
#include <workerd/server/factory/coworkerd-sandbox.h>
#include <workerd/server/factory/coworkerd-steady.h>
#include <workerd/server/factory/coworkerd-threaded-wal.h>
#include <workerd/server/v8-platform-impl.h>
#include <workerd/server/workerd-api.h>
#include <workerd/threaded/protocol.capnp.h>
#include <workerd/threaded/native-js-value.h>
#include <workerd/util/autogate.h>
#include <workerd/util/entropy.h>
#include <workerd/util/sqlite-metering.h>

#include <capnp/serialize.h>

#include <absl/time/time.h>
#include <arpa/inet.h>
#include <fcntl.h>
#include <limits.h>
#include <netinet/tcp.h>
#include <openssl/evp.h>
#include <openssl/sha.h>
#include <poll.h>
#include <pthread.h>
#include <sched.h>
#include <signal.h>
#include <sys/epoll.h>
#include <sys/eventfd.h>
#include <sys/mman.h>
#include <sys/resource.h>
#include <sys/socket.h>
#include <sys/stat.h>
#include <sys/syscall.h>
#include <sys/un.h>
#include <tcmalloc/malloc_extension.h>
#include <time.h>
#include <unistd.h>

#include <capnp/compat/json.h>
#include <capnp/message.h>
#include <capnp/membrane.h>
#include <capnp/rpc-twoparty.h>
#include <capnp/serialize-async.h>
#include <kj/async-io.h>
#include <kj/async-unix.h>
#include <kj/compat/http.h>
#include <kj/debug.h>
#include <kj/list.h>
#include <kj/encoding.h>
#include <kj/mutex.h>
#include <kj/thread.h>
#include <kj/vector.h>

#include <algorithm>
#include <atomic>
#include <cerrno>
#include <charconv>
#include <chrono>
#include <cmath>
#include <condition_variable>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <deque>
#include <functional>
#include <future>
#include <limits>
#include <list>
#include <map>
#include <memory>
#include <mutex>
#include <optional>
#include <set>
#include <string>
#include <thread>
#include <tuple>
#include <vector>

namespace workerd {
namespace {

uint64_t nowNs(clockid_t clock = CLOCK_MONOTONIC) {
  timespec t;
  KJ_SYSCALL(clock_gettime(clock, &t));
  return uint64_t(t.tv_sec) * 1000000000 + t.tv_nsec;
}

kj::Own<const kj::Directory> newDurableTestDirectory(int listener) {
  sockaddr_un address{};
  socklen_t size = sizeof(address);
  KJ_SYSCALL(getsockname(listener, reinterpret_cast<sockaddr *>(&address), &size));
  KJ_REQUIRE(address.sun_family == AF_UNIX && size <= sizeof(address) && address.sun_path[0] == '/',
      "durable test storage requires a filesystem listener");
  auto filesystem = kj::newDiskFilesystem();
  const auto socket = filesystem->getCurrentPath().evalNative(
      kj::heapString(address.sun_path, strnlen(address.sun_path, sizeof(address.sun_path))));
  const auto parent = socket.parent();
  // The node owns this run directory under the new fixture stack. Create a
  // new volume even if the child restarts on the same listener address.
  kj::String path = kj::str("/", parent.toString(), "/durable-test.XXXXXX");
  if (mkdtemp(path.begin()) == nullptr) KJ_FAIL_SYSCALL("mkdtemp", errno);
  return filesystem->getRoot().openSubdir(
      filesystem->getCurrentPath().evalNative(path), kj::WriteMode::MODIFY);
}

bool prepareDescriptors(uint32_t threads, bool ordinary) {
  rlimit current;
  auto required = threaded::descriptorBudget(threads);
  if (getrlimit(RLIMIT_NOFILE, &current) != 0 || current.rlim_max < required) {
    fprintf(stderr,
        "[threaded-start] "
        "{\"event\":\"startup-rejected\",\"resource\":\"descriptors\","
        "\"required\":%llu}\n",
        (unsigned long long)required);
    return false;
  }
  const auto soft = ordinary ? current.rlim_max : std::max<rlim_t>(current.rlim_cur, required);
  if (current.rlim_cur < soft) {
    current.rlim_cur = soft;
    if (setrlimit(RLIMIT_NOFILE, &current) != 0) {
      fprintf(stderr,
          "[threaded-start] "
          "{\"event\":\"startup-rejected\",\"resource\":"
          "\"descriptor-soft-limit\"}\n");
      return false;
    }
  }
  return true;
}

struct Entropy final: kj::EntropySource {
  void generate(kj::ArrayPtr<kj::byte> bytes) override {
    getEntropy(bytes);
  }
};

// KJ's native timer advances at event-port polls, never while JavaScript runs.
struct Timer final: TimerChannel {
  explicit Timer(kj::Timer &timer)
      : timer(timer),
        originMono(timer.now()),
        originWall(kj::systemPreciseCalendarClock().now()),
        observed(originWall) {}
  void syncTime() override {
    auto mono = timer.now();
    if (mono != originMono) {
      originMono = mono;
      originWall = kj::systemPreciseCalendarClock().now();
    }
    observed = originWall;
  }
  kj::Date now(kj::Maybe<kj::Date> clamp) override {
    KJ_IF_SOME(deadline, clamp) {
      return kj::min(observed, deadline);
    }
    return observed;
  }
  kj::Promise<void> atTime(kj::Date when) override {
    return timer.atTime(originMono + (when - originWall));
  }
  kj::Promise<void> afterLimitTimeout(kj::Duration delay) override {
    return timer.atTime(threaded::deadlineAfter(delay));
  }
  kj::Timer &timer;
  kj::TimePoint originMono;
  kj::Date originWall, observed;
};

bool traceForTest() {
  static const bool enabled = getenv("COWORKERD_THREADED_TRACE_FOR_TEST") != nullptr;
  return enabled;
}

void reportDurableFailureForTest(kj::StringPtr stage, const kj::Exception &error) {
  if (traceForTest()) {
    auto line = kj::str("[threaded-durable-test] ", stage, ": ", error.getDescription(), "\n");
    (void)!write(STDERR_FILENO, line.begin(), line.size());
  }
}

// Tests of the call threads' background backstop only: with the drain limit
// off, nothing but the backstop ends waitUntil work that never finishes.
bool drainLimitDisabledForTest() {
  static const bool disabled = getenv("COWORKERD_THREADED_NO_DRAIN_LIMIT_FOR_TEST") != nullptr;
  return disabled;
}

void noteUnsupported(kj::StringPtr feature);

kj::Exception unsupportedError(kj::StringPtr feature) {
  auto info = threaded::refusalInfo(threaded::Refusal::UNSUPPORTED);
  auto code = kj::StringPtr(info.code.data(), info.code.size());
  return jsg::tagCoworkerdRpcError(
      KJ_EXCEPTION(UNIMPLEMENTED, kj::str("jsg.Error: ", code, ": ", feature)), code);
}

[[noreturn]] void unsupported(kj::StringPtr feature) {
  noteUnsupported(feature);
  kj::throwRecoverableException(unsupportedError(feature));
  KJ_UNREACHABLE;
}

struct Cache final: CacheClient {
  kj::Own<kj::HttpClient> getDefault(SubrequestMetadata) override {
    unsupported("cache");
  }
  kj::Own<kj::HttpClient> getNamespace(kj::StringPtr, SubrequestMetadata) override {
    unsupported("cache namespace");
  }
};

struct Channels;

enum class LimitCause { NONE, CPU, MEMORY, PROCESS_MEMORY };
using LimitState = std::shared_ptr<std::atomic<LimitCause>>;
// waitUntil work may run this long after its response ended (as on
// Cloudflare); the backstop adds a margin for cancellation to complete.
constexpr kj::Duration WAIT_UNTIL_LIMIT = 30 * kj::SECONDS;
constexpr kj::Duration BACKGROUND_BACKSTOP = WAIT_UNTIL_LIMIT + 5 * kj::SECONDS;
constexpr kj::Duration ORDINARY_OWNER_HANDOFF_LIMIT = 750 * kj::MILLISECONDS;
// The node's /v1/log handler caps its own append at 2 s; bound each queued
// batch here so an unresponsive log endpoint cannot pin a thread or reservation.
constexpr kj::Duration LOG_FLUSH_TIMEOUT = 5 * kj::SECONDS;
constexpr auto DATABASE_FIRST_OPEN_LIMIT = std::chrono::milliseconds(250);
constexpr uint64_t MAX_FIXED_ARRAY_ELEMENTS = 128ull * 1024 * 1024;
constexpr uint64_t MAX_SINGLE_HEAP_OBJECT =
    (uint64_t(v8::String::kMaxLength) * sizeof(uint16_t) > MAX_FIXED_ARRAY_ELEMENTS * sizeof(double)
            ? uint64_t(v8::String::kMaxLength) * sizeof(uint16_t)
            : MAX_FIXED_ARRAY_ELEMENTS * sizeof(double)) +
    (1ull << 20);
static_assert(MAX_SINGLE_HEAP_OBJECT < (2ull << 30));
// The tenant limit counts live bytes, but V8's ceiling counts pages, and pages
// are not filled exactly: regular objects never span a 256 KiB page, so large
// ones waste up to half of it (126 MiB live in 88 KB double arrays
// took 1212.0 MB of pages with the maximum string, 1150.1 MB live). Pages stay
// under twice the limit, so the ceiling keeps the limit itself plus 32 MiB for
// the other spaces on top of one maximum object: finishing that object never
// ends the process, whatever the object sizes.
constexpr uint64_t fragmentationReserve(uint64_t maximum) {
  return maximum + (32ull << 20);
}

int limitEventFd();
using threaded::FatalInvocation;

// V8 reports OOM on the thread executing the turn. Like the watchdog,
// borrow the live identity. Idle calls need no prepared crash record.
struct OomReportScope;
thread_local OomReportScope* currentOomReport = nullptr;
struct OomReportScope {
  explicit OomReportScope(
      kj::StringPtr identity, uint32_t memoryMiB, const std::atomic<uint64_t>* heap = nullptr)
      : identity(identity), memoryMiB(memoryMiB), heap(heap), previous(currentOomReport) {
    (void)limitEventFd();
    currentOomReport = this;
  }
  KJ_DISALLOW_COPY_AND_MOVE(OomReportScope);
  ~OomReportScope() { currentOomReport = previous; }

  // Use the existing fixed crash buffer. Fall back to the base record
  // if the heap suffix overflows. Never emit a truncated record.
  size_t format(char (&row)[PIPE_BUF], bool isolateLocal) const noexcept {
    if (identity.size() >= sizeof(row)) return 0;
    auto prefix = snprintf(row, sizeof(row),
        "{\"event\":\"memory-culprit\",\"pid\":%d,%.*s\"memoryLimitMiB\":%u",
        getpid(), int(identity.size()), identity.begin(), unsigned(memoryMiB));
    if (prefix <= 0 || size_t(prefix) + 2 > sizeof(row)) return 0;
    auto room = sizeof(row) - size_t(prefix);
    if (heap != nullptr) {
      auto suffix = snprintf(row + prefix, room,
          ",\"oomIsolateHeapReported\":true,\"oomIsolateHeapBytes\":%llu,\"oomIsolateLocal\":%s}\n",
          (unsigned long long)heap->load(), isolateLocal ? "true" : "false");
      if (suffix > 0 && size_t(suffix) < room) return size_t(prefix + suffix);
    }
    row[prefix] = '}';
    row[prefix + 1] = '\n';
    return size_t(prefix) + 2;
  }

  kj::StringPtr identity;
  const uint32_t memoryMiB;
  const std::atomic<uint64_t>* const heap;
  OomReportScope* const previous;
};

kj::Exception limitException(LimitCause cause);

// Each resident owns its measured heap, external allocations and native
// overhead. Invocation ownership survives yields; only new admission uses the
// lower watermark. Growth over the upper watermark belongs to the growing call.
// The heap one isolate's own pointer cage holds when each isolate group has a cage of its own (the
// V8 sandbox build): the 4 GiB cage less what V8 keeps in it, as for the shared cage below.
constexpr uint64_t OWN_CAGE_HEAP = (4ull << 30) - (256ull << 20);

struct DatabasePreparationReplacement {
  const uint64_t ceiling;
  bool used = false;  // Protected by the resource budget mutex.
};

struct DatabaseReservationReturn {
  uint64_t memoryBeforeRelease = 0;
  // Published last, after the memory charge and resident count are both returned.
  std::atomic<uint64_t> releasedMemory{0};
};

// Protocol 11. Page zero holds a monotonic timestamp with two decision bits
// and one sample bank bit. Fields 2 and 3 hold the remaining physical space
// in the two banks. Each owner page holds its proposal, committed charge and
// the two banks of bytes already covered by the sample. The node writes the
// banks, switches them in one store and clears a generation after waitpid.
class ExecutionUsage {
 public:
  enum Level : uint64_t { NORMAL, NO_EXPANSION, NO_ORDINARY, NO_OBJECTS };
  ExecutionUsage(int fd, size_t page): stride(sysconf(_SC_PAGESIZE)), page(page) {
    kj::AutoCloseFd input(fd);
    struct stat facts;
    KJ_REQUIRE(fd > 2 && fstat(fd, &facts) == 0 && facts.st_size > 0 &&
            facts.st_size % stride == 0 && page > 1 && page < size_t(facts.st_size) / stride,
        "invalid execution usage channel");
    pages = size_t(facts.st_size) / stride;
    auto mapping = mmap(nullptr, pages * stride, PROT_READ, MAP_SHARED, fd, 0);
    KJ_REQUIRE(mapping != MAP_FAILED, "cannot map execution usage");
    bytes = static_cast<char *>(mapping);
    if (mprotect(cell(page), stride, PROT_READ | PROT_WRITE) != 0) {
      munmap(bytes, pages * stride);
      KJ_FAIL_REQUIRE("cannot publish execution usage");
    }
  }
  ExecutionUsage(const ExecutionUsage &) = delete;
  ~ExecutionUsage() {
    munmap(bytes, pages * stride);
  }

  Level pressure(bool reclaim = false) const {
    const auto stamp = read(0, 0);
    const auto level = Level(stamp & 3);
    const auto at = stamp & ~uint64_t(7);
    // Stop new ordinary work on sample loss. A stale reading alone
    // must never cause eviction of the warm cache.
    if (at && nowNs() - at <= 1500000000) return level;
    return reclaim ? NORMAL : kj::max(level, NO_ORDINARY);
  }

  bool fits(uint64_t extra = 0) const {
    for (unsigned attempt = 0; attempt < 3; ++attempt) {
      const auto sequence = read(0, 0);
      const auto bank = 2 + ((sequence >> 2) & 1);
      auto room = read(0, bank);
      bool ok = extra <= room;
      if (ok) room -= extra;
      for (size_t i = 1; ok && i < pages; ++i) {
        auto value = read(i, 0);
        auto growth = value - kj::min(value, read(i, bank));
        ok = growth <= room;
        if (ok) room -= growth;
      }
      if (sequence == read(0, 0)) return ok;
    }
    return false;
  }

  // Called under the local budget mutex. Publish before checking other
  // proposals. The sampler can only credit committed, previously seen bytes.
  bool change(uint64_t after, bool observe) {
    const auto before = __atomic_exchange_n(cell(page), after, __ATOMIC_SEQ_CST);
    if (before == after) return true;
    bool accepted = after < before || fits();
    if (accepted || observe) {
      __atomic_store_n(cell(page) + 1, after, __ATOMIC_SEQ_CST);
    } else {
      __atomic_store_n(cell(page), before, __ATOMIC_SEQ_CST);
    }
    return accepted;
  }

 private:
  const size_t stride, page;
  size_t pages;
  char *bytes;
  uint64_t read(size_t index, size_t field) const {
    return __atomic_load_n(cell(index) + field, __ATOMIC_SEQ_CST);
  }
  uint64_t *cell(size_t index) const {
    return reinterpret_cast<uint64_t *>(bytes + stride * index);
  }
};

struct ResourceBudget {
  enum class ReclaimMode { BACKGROUND, NONE };
  static constexpr uint64_t MiB = 1ull << 20;
  static constexpr uint64_t PREPARATION_HEAP = 2 * MiB;
  // Bound concurrently starting V8 heaps until observe() replaces this with
  // the heap measurement. No permanent native allowance per isolate.
  static constexpr uint64_t PREPARATION_MEMORY = PREPARATION_HEAP;
  ResourceBudget(uint64_t maximum,
      uint32_t residents,
      uint32_t callThreads,
      ReclaimMode reclaimMode = ReclaimMode::BACKGROUND,
      bool nodeManaged = false)
      : reclaimMode(reclaimMode),
        memoryMaximum(maximum),
        admissionMaximum(nodeManaged ? maximum : maximum - maximum / 10),
        addressMaximum(v8::IsolateGroup::CanCreateNewGroups()
                ? UINT64_MAX
                : (4ull << 30) - MAX_SINGLE_HEAP_OBJECT - (256ull << 20)),
        // A paired node accounts for the runtime in its physical sample.
        baselineMemory(!nodeManaged && reclaimMode == ReclaimMode::NONE
                ? 64 * MiB + uint64_t(callThreads + 16) * (256ull << 10) : 0),
        configuredResidentMaximum(residents),
        residentMaximum(residents),
        memoryReserved(baselineMemory) {
    KJ_REQUIRE(admissionMaximum > baselineMemory + 2 * MiB,
        "native thread budget leaves no memory for an active Worker");
    // One shared pointer cage holds at most 1,840 residents; with a cage and a V8 sandbox per
    // isolate the address space bounds them instead: the node passes its per-process limit for the
    // mode (sandbox.protectionKeys) and isolate group creation refuses beyond it.
    KJ_REQUIRE(residents > 0 && residents <= (v8::IsolateGroup::CanCreateNewGroups() ? 65536 : 1840),
        "invalid resident budget for this build");
  }
  const ReclaimMode reclaimMode;
  std::unique_ptr<ExecutionUsage> usage;
  const uint64_t memoryMaximum, admissionMaximum, addressMaximum, baselineMemory;
  // The node's per-process limit, and the one in force: the first time the address space has no
  // room for another isolate's V8 sandbox, the limit is lowered to the residents it does hold
  // (lowerResidentMaximum()), so that the next Worker evicts an idle one instead of
  // being refused again.
  const uint32_t configuredResidentMaximum;
  std::atomic<uint32_t> residentMaximum;
  std::mutex mutex;
  server::DurableAdmission::Time databasePreparationPreferredUntil{};
  std::atomic<uint64_t> memoryReserved{0}, addressReserved{0}, sqliteMemoryReserved{0};
  // Heap headroom near-heap-limit raises granted above what their isolates
  // used, until each call's termination takes effect (MemoryBudget::raise()):
  // two isolates raised at once never both count on the same remainder.
  uint64_t lent = 0;  // Protected by mutex.
  std::atomic<uint32_t> residents{0};
  std::atomic<uint64_t> rejections{0}, evictions{0}, pressureTerminations{0};
  std::condition_variable reclaimed;
  std::atomic<bool> reclaimRequested{false};
  int reclaimWake = -1;  // assigned before the server starts any threads
  uint64_t reclaimEpoch = 0, targetMemory = UINT64_MAX, targetAddress = UINT64_MAX;
  bool noIdleAtLastReclaim = false;
  void requestReclaimLocked(uint64_t additionalMemory = 0) {
    targetMemory = kj::min(targetMemory,
        kj::min(admissionMaximum, memoryMaximum - kj::min(memoryMaximum, additionalMemory)));
    targetAddress = kj::min(targetAddress, addressMaximum);
    reclaimRequested.store(true);
    if (reclaimWake >= 0) {
      uint64_t one = 1;
      (void)!write(reclaimWake, &one, sizeof(one));
    }
  }
  // Set while this thread runs a maintenance pass, the only place a reclaim
  // completes. An eviction there can enter GC callbacks and the allocator.
  static inline thread_local bool maintaining = false;
  static inline thread_local bool endingOrdinaryOwner = false;
  template <typename Pass>
  void runMaintenance(Pass &&pass) {
    maintaining = true;
    KJ_DEFER(maintaining = false);
    pass();
  }
  bool reclaim(uint64_t additionalMemory = 0) {
    // Durable homes reclaim their own actors on the event loop; none can finish this wait.
    if (reclaimMode == ReclaimMode::NONE) return false;
    std::unique_lock lock(mutex);
    auto epoch = reclaimEpoch;
    requestReclaimLocked(additionalMemory);
    // Never wait for the pass this thread is running; the request stays
    // pending for the next pass and this caller sees no idle Worker.
    if (maintaining || endingOrdinaryOwner) return false;
    reclaimed.wait(lock, [&] { return reclaimEpoch != epoch; });
    // Reclaim only changes this process. Do not spin waiting for space
    // held by a different process after local maintenance has finished.
    return !noIdleAtLastReclaim &&
        (!usage ||
            usage->fits(additionalMemory));
  }
  bool needsReclaim() {
    std::lock_guard lock(mutex);
    return memoryReserved.load() > targetMemory || addressReserved.load() > targetAddress;
  }
  bool withinMaximum() const {
    return memoryReserved.load() <= memoryMaximum && addressReserved.load() <= addressMaximum &&
        (!usage || usage->fits());
  }
  void finishReclaim(bool noIdle) {
    std::lock_guard lock(mutex);
    noIdleAtLastReclaim = noIdle;
    ++reclaimEpoch;
    if (!reclaimRequested.load()) targetMemory = targetAddress = UINT64_MAX;
    reclaimed.notify_all();
  }

  bool fits(uint64_t memory, uint64_t newMemory, uint64_t address, uint64_t newAddress,
      uint64_t ceiling) const {
    return newMemory <= ceiling - kj::min(memory, ceiling) &&
        newAddress <= addressMaximum - kj::min(address, addressMaximum);
  }

  std::optional<uint64_t> replacementCeiling(uint64_t returnedMemory, uint64_t returnedAddress) {
    std::lock_guard lock(mutex);
    if (residents.load() > residentMaximum.load()) return std::nullopt;
    const auto memory = memoryReserved.load();
    const auto addressAfterRelease = addressReserved.load() - returnedAddress;
    const auto memoryAfterRelease = memory - returnedMemory;
    if (fits(memoryAfterRelease, PREPARATION_MEMORY,
            addressAfterRelease, PREPARATION_HEAP, admissionMaximum)) {
      return admissionMaximum;
    }
    // Above the admission ceiling, a single replacement may reuse the returning
    // charge. It cannot add to that total or exceed the hard memory budget.
    const auto hardCeiling = memoryMaximum - kj::min(lent, memoryMaximum);
    if (returnedMemory < PREPARATION_MEMORY ||
        !fits(memoryAfterRelease, PREPARATION_MEMORY,
            addressAfterRelease, PREPARATION_HEAP, hardCeiling)) {
      return std::nullopt;
    }
    return kj::min(memory, memoryMaximum);
  }

  void preferDatabasePreparation(server::DurableAdmission::Time until) {
    std::lock_guard lock(mutex);
    databasePreparationPreferredUntil = until;
  }

  void limitDatabasePreparationPreference(server::DurableAdmission::Time until) {
    std::lock_guard lock(mutex);
    databasePreparationPreferredUntil = kj::min(until, databasePreparationPreferredUntil);
  }

  bool registerPreparation(bool database, DatabasePreparationReplacement* replacement,
      const char** refusal) {
    std::lock_guard lock(mutex);
    const auto count = residents.load();
    const auto memory = memoryReserved.load();
    const auto address = addressReserved.load();
    bool keepCredit = false;
    if (!database && databasePreparationPreferredUntil != server::DurableAdmission::Time{}) {
      keepCredit = server::DurableAdmission::Clock::now() < databasePreparationPreferredUntil;
      if (!keepCredit) databasePreparationPreferredUntil = {};
    }
    const uint64_t preparations = keepCredit ? 2 : 1;
    const bool mayReplace = database && replacement != nullptr && !replacement->used;
    auto ceiling = admissionMaximum;
    if (mayReplace) {
      // Lent headroom reduces only the band available for a replacement.
      const auto hardCeiling = memoryMaximum - kj::min(lent, memoryMaximum);
      ceiling = kj::max(admissionMaximum, kj::min(replacement->ceiling, hardCeiling));
    }
    const char* reason = nullptr;
    if (count + preparations > residentMaximum.load()) {
      reason = "copy-residents";
    } else if (preparations * PREPARATION_HEAP > addressMaximum - kj::min(address, addressMaximum)) {
      reason = "copy-address-space";
    } else if (preparations * PREPARATION_MEMORY > ceiling - kj::min(memory, ceiling)) {
      reason = "copy-memory";
    }
    if (reason != nullptr) {
      if (refusal != nullptr) *refusal = reason;
      return false;
    }
    if (!publishUsage(memory + PREPARATION_MEMORY, false)) {
      if (refusal != nullptr) *refusal = "copy-memory";
      return false;
    }
    memoryReserved.store(memory + PREPARATION_MEMORY);
    addressReserved.store(address + PREPARATION_HEAP);
    residents.fetch_add(1);
    if (database) databasePreparationPreferredUntil = {};
    if (mayReplace) replacement->used = true;
    return true;
  }

  bool change(uint64_t oldMemory,
      uint64_t newMemory,
      uint64_t oldAddress,
      uint64_t newAddress,
      bool admission = false,
      bool observe = false,
      uint64_t *memoryBeforeRelease = nullptr,
      int64_t sqliteDelta = 0,
      const char** refusal = nullptr) {
    std::lock_guard lock(mutex);
    return changeLocked(oldMemory, newMemory, oldAddress, newAddress, admission, observe,
        memoryBeforeRelease, sqliteDelta, refusal);
  }

 private:
  bool publishUsage(uint64_t reserved, bool observe) {
    // The explicit local ceiling includes a runtime allowance. The node already
    // measures the runtime and the shared proposal starts at zero.
    KJ_DASSERT(reserved >= baselineMemory);
    return !usage || usage->change(reserved - baselineMemory, observe);
  }

  bool changeLocked(uint64_t oldMemory,
      uint64_t newMemory,
      uint64_t oldAddress,
      uint64_t newAddress,
      bool admission,
      bool observe = false,
      uint64_t* memoryBeforeRelease = nullptr,
      int64_t sqliteDelta = 0,
      const char** refusal = nullptr) {
    const auto reserved = memoryReserved.load();
    if (memoryBeforeRelease != nullptr) *memoryBeforeRelease = reserved;
    auto memory = reserved - oldMemory;
    auto address = addressReserved.load() - oldAddress;
    auto ceiling = admission ? admissionMaximum : memoryMaximum;
    bool accepted = (!admission && newMemory <= oldMemory && newAddress <= oldAddress) ||
        fits(memory, newMemory, address, newAddress, ceiling);
    if (newMemory != oldMemory && (accepted || observe) &&
        !publishUsage(memory + newMemory, observe)) {
      accepted = false;
    }
    if (!accepted && !observe) {
      if (refusal != nullptr) {
        *refusal = newAddress > addressMaximum - kj::min(address, addressMaximum)
            ? "copy-address-space" : "copy-memory";
      }
      return false;
    }
    memoryReserved.store(memory + newMemory);
    addressReserved.store(address + newAddress);
    if (sqliteDelta != 0) sqliteMemoryReserved.fetch_add(sqliteDelta);
    if (memory + newMemory > admissionMaximum || address + newAddress > addressMaximum)
      requestReclaimLocked();
    return accepted;
  }
};

struct ResourceReservation final: SqliteProcessMemoryBudget {
  static constexpr uint64_t MiB = ResourceBudget::MiB;
  // The capacity acquisition records heap and RSS deltas to validate this seed
  // and fixed native overhead separately from each isolate's own heap ceiling.
  static constexpr uint64_t PREPARATION_HEAP = ResourceBudget::PREPARATION_HEAP;
  ResourceReservation(std::shared_ptr<ResourceBudget> budget, uint32_t memoryMiB,
      bool platformDatabase = false)
      : budget(std::move(budget)),
        maximumHeap(uint64_t(memoryMiB == 0 ? 128 : memoryMiB) * MiB),
        returned(platformDatabase ? std::make_shared<DatabaseReservationReturn>() : nullptr) {}
  ~ResourceReservation() noexcept override {
    if (!registered) return;
    if (sqliteBytes != 0) {
      KJ_LOG(ERROR, "SQLite heap charge remained when releasing a copy reservation", sqliteBytes);
    }
    (void)budget->change(memoryCharge, 0, addressCharge, 0, false, false,
        returned ? &returned->memoryBeforeRelease : nullptr, -int64_t(sqliteBytes));
    budget->residents.fetch_sub(1);
    if (returned) returned->releasedMemory.store(memoryCharge);
  }
  std::shared_ptr<ResourceBudget> budget;
  const uint64_t maximumHeap;
  const std::shared_ptr<DatabaseReservationReturn> returned;
  std::mutex mutex;
  uint64_t heap = PREPARATION_HEAP, heapPhysical = 0, otherExternal = 0, ownedExternal = 0,
           source = 0, logs = 0, sqliteBytes = 0;
  uint64_t memoryCharge = 0, addressCharge = 0;
  uint32_t preparing = 0;
  bool registered = false;
  std::optional<uint64_t> replacementCeiling() {
    std::lock_guard lock(mutex);
    return registered ? budget->replacementCeiling(memoryCharge, addressCharge) : std::nullopt;
  }
  bool resize(bool admission = false, bool observe = false, int64_t sqliteDelta = 0,
      const char** refusal = nullptr) {
    auto memory =
        source + heap + otherExternal + ownedExternal + logs + sqliteBytes;
    auto address = kj::max(2 * MiB, heap);
    bool fits = budget->change(
        memoryCharge, memory, addressCharge, address, admission, observe, nullptr, sqliteDelta, refusal);
    if (fits || observe) {
      memoryCharge = memory;
      addressCharge = address;
    }
    return fits;
  }
  struct Metrics {
    uint64_t heap, heapPhysical, ownedExternal, otherExternal, source, logs, memoryCharge;
    uint32_t preparing;

    bool operator==(const Metrics&) const = default;
    std::string json() const {
      return "{\"heapBytes\":" + std::to_string(heap) +
          ",\"heapPhysicalBytes\":" + std::to_string(heapPhysical) +
          ",\"ownedExternalBytes\":" + std::to_string(ownedExternal) +
          ",\"otherExternalBytes\":" + std::to_string(otherExternal) +
          ",\"sourceBytes\":" + std::to_string(source) + ",\"logBytes\":" + std::to_string(logs) +
          ",\"fixedNativeBytes\":0"
          ",\"memoryCharge\":" + std::to_string(memoryCharge) +
          ",\"preparations\":" + std::to_string(preparing) + "}";
    }
  };
  Metrics observe() {
    std::lock_guard lock(mutex);
    return {heap, heapPhysical, ownedExternal, otherExternal, source, logs, memoryCharge, preparing};
  }
  bool registerPreparation(DatabasePreparationReplacement* replacement = nullptr,
      const char** refusal = nullptr) {
    std::lock_guard lock(mutex);
    KJ_ASSERT(!registered);
    if (!budget->registerPreparation(bool(returned), replacement, refusal)) return false;
    memoryCharge = ResourceBudget::PREPARATION_MEMORY;
    addressCharge = PREPARATION_HEAP;
    registered = true;
    preparing = 1;
    return true;
  }
  bool prepare(const char** refusal = nullptr) {
    std::lock_guard lock(mutex);
    if (!resize(true, false, 0, refusal)) return false;
    ++preparing;
    return true;
  }
  void prepareResident() {
    std::lock_guard lock(mutex);
    KJ_ASSERT(registered);
    ++preparing;
  }
  void prepared() {
    std::lock_guard lock(mutex);
    KJ_ASSERT(preparing > 0);
    --preparing;
  }
  bool observe(v8::HeapStatistics &stats, uint64_t other) {
    std::lock_guard lock(mutex);
    heap = stats.total_heap_size();
    heapPhysical = stats.total_physical_size();
    otherExternal = other;
    return resize(false, true);
  }
  bool retainSource(uint64_t length, const char** refusal = nullptr) {
    std::lock_guard lock(mutex);
    if (length > (256ull << 20)) {
      if (refusal != nullptr) *refusal = "copy-memory";
      return false;
    }
    auto old = source;
    source = length;
    if (resize(false, false, 0, refusal)) return true;
    source = old;
    return false;
  }
  bool allocateExternal(uint64_t size) {
    std::lock_guard lock(mutex);
    ownedExternal += size;
    if (resize()) return true;
    ownedExternal -= size;
    return false;
  }
  // Charges a store the allocator grants whatever the process holds (MemoryBudget::reserve()):
  // recorded as an observation is, over the maximum too.
  void chargeExternal(uint64_t size) {
    std::lock_guard lock(mutex);
    ownedExternal += size;
    (void)resize(false, true);
  }
  void freeExternal(uint64_t size) {
    std::lock_guard lock(mutex);
    KJ_ASSERT(size <= ownedExternal);
    ownedExternal -= size;
    (void)resize(false, true);
  }
  bool resizeSqliteMemory(size_t oldCharge, size_t newCharge, bool observe) noexcept override {
    std::lock_guard lock(mutex);
    if (!registered) {
      KJ_LOG(ERROR, "SQLite heap changed before its copy reservation was registered");
      return observe || newCharge <= oldCharge;
    }
    if (oldCharge > sqliteBytes) {
      KJ_LOG(ERROR, "SQLite heap change exceeded the copy's recorded charge", oldCharge, sqliteBytes);
    }
    const auto previous = sqliteBytes;
    if (newCharge >= oldCharge) {
      sqliteBytes += newCharge - oldCharge;
    } else {
      sqliteBytes -= kj::min(sqliteBytes, oldCharge - newCharge);
    }
    // Observe trusted allocations even at the process ceiling.
    if (resize(false, observe, int64_t(sqliteBytes) - int64_t(previous)) || observe) return true;
    sqliteBytes = previous;
    return false;
  }
  size_t sqliteMemoryCharge() {
    std::lock_guard lock(mutex);
    return sqliteBytes;
  }
  bool retainLogs(uint64_t bytes) {
    std::lock_guard lock(mutex);
    logs += bytes;
    if (resize()) return true;
    logs -= bytes;
    return false;
  }
  void releaseLogs(uint64_t bytes) {
    std::lock_guard lock(mutex);
    KJ_ASSERT(bytes <= logs);
    logs -= bytes;
    (void)resize(false, true);
  }
};

struct ResourcePreparation {
  explicit ResourcePreparation(std::shared_ptr<ResourceReservation> reservation)
      : reservation(std::move(reservation)) {}
  ~ResourcePreparation() {
    reservation->prepared();
  }
  std::shared_ptr<ResourceReservation> reservation;
};

// Workers refused because the address space had no room for another isolate's V8 sandbox
// (tryNewIsolateGroup()); one [coworkerd-sandbox] row each. The refused Worker is not resident:
// the process's resident limit is lowered to the residents besides it (never raised again), and
// the row says so.
std::atomic<uint64_t> sandboxRefusals{0};
void noSandboxRoom(ResourceBudget &budget) {
  auto refusals = sandboxRefusals.fetch_add(1) + 1;
  // The refused Worker was counted when its load registered.
  const uint32_t residents = budget.residents.load();
  const uint32_t others = residents > 1 ? residents - 1 : 1;
  auto previous = budget.residentMaximum.load();
  while (others < previous && !budget.residentMaximum.compare_exchange_weak(previous, others)) {
  }
  fprintf(stderr,
      "[coworkerd-sandbox] {\"event\":\"group-refused\",\"refusals\":%llu,\"residents\":%u,"
      "\"residentMaximum\":%u,\"configuredResidentMaximum\":%u}\n",
      static_cast<unsigned long long>(refusals), residents > 0 ? residents - 1 : 0,
      budget.residentMaximum.load(), budget.configuredResidentMaximum);
}

constexpr kj::Exception::DetailTypeId CAPACITY_DETAIL = 0x9f232974b0ac7143ull;
// The node reads this detail on the private durable bootstrap, before it has an event dispatcher.
constexpr kj::Exception::DetailTypeId DURABLE_COPY_RESERVATION_REFUSED = 0xe05c5dbb242a7eb4ull;
constexpr kj::Exception::DetailTypeId DURABLE_OPEN_REFUSAL = 0xe92bae865fc6ed82ull;
using OpenRefusal = threaded::rpc::NativeExecutionRefusal;
using OpenResource = threaded::rpc::NativeResource;

kj::Exception durableOpenRefusal(kj::Exception error, OpenRefusal refusal,
    OpenResource resource = OpenResource::UNSPECIFIED) {
  auto detail = kj::heapArray<kj::byte>(2);
  detail[0] = static_cast<kj::byte>(refusal);
  detail[1] = static_cast<kj::byte>(resource);
  error.setDetail(DURABLE_OPEN_REFUSAL, kj::mv(detail));
  return error;
}
enum class CapacityScope { PROCESS, TENANT, FACETS };
bool isCapacityError(const kj::Exception &error) {
  return error.getDetail(CAPACITY_DETAIL) != kj::none;
}
kj::Exception capacityError(CapacityScope scope = CapacityScope::PROCESS) {
  const auto tenant = scope == CapacityScope::TENANT;
  auto error = jsg::tagCoworkerdRpcError(tenant
          ? KJ_EXCEPTION(OVERLOADED,
                "jsg.Error: OVERLOADED: tenant execution concurrency limit reached in process")
          : scope == CapacityScope::FACETS
          ? KJ_EXCEPTION(OVERLOADED, "jsg.Error: OVERLOADED: this object has too many facets open")
          : KJ_EXCEPTION(OVERLOADED, "jsg.Error: OVERLOADED: process admission budget is full"),
      "OVERLOADED");
  auto detail = kj::heapArray<kj::byte>(tenant ? 1 : 0);
  if (tenant) detail[0] = 1;
  error.setDetail(CAPACITY_DETAIL, kj::mv(detail));
  return error;
}

kj::Exception durableCopyBudgetRefusal(kj::StringPtr resource) {
  auto error = capacityError();
  error.setDetail(DURABLE_COPY_RESERVATION_REFUSED, kj::heapArray(resource.asBytes()));
  return error;
}

// Whether a finished load's failure stays out of the registry, so that the next request loads
// the Worker again instead of receiving this failure: one before the source was fetched, a caller
// failure (DISCONNECTED), memory pressure at startup (which becomes capacityError()), and any
// capacity refusal -- in particular no room for another isolate's V8 sandbox. Kept, a refused
// group answered 503 for this Worker in this process until its slot idled out.
// A tenant's own failure (its script throws, a binding is invalid) stays the Worker's failure.
bool loadFailureRetryable(kj::Maybe<kj::Exception> &error, bool fetched, bool memoryPressure,
    bool deadlineExpired = false) {
  if (memoryPressure) error = capacityError();
  bool retryable = !fetched || memoryPressure || deadlineExpired;
  KJ_IF_SOME(failure, error) {
    retryable = retryable || failure.getType() == kj::Exception::Type::DISCONNECTED ||
        isCapacityError(failure);
  }
  return retryable;
}

struct CompilerAllocation {
  kj::Maybe<kj::Exception> refusal;
#ifdef COWORKERD_ORDINARY_TEST_BUILD
  enum class TestPoint { CONFIG, BINDINGS };
  kj::Maybe<TestPoint> testPoint;
#endif
};

class CompilerArena final: public capnp::MallocMessageBuilder {
 public:
  explicit CompilerArena(kj::Maybe<CompilerAllocation&> allocation = kj::none)
      : allocation(allocation) {}

  kj::ArrayPtr<capnp::word> allocateSegment(uint minimumSize) override {
    try {
#ifdef COWORKERD_ORDINARY_TEST_BUILD
      if (std::exchange(refuseNextSegmentForTest, false)) {
        kj::throwFatalException(KJ_EXCEPTION(OVERLOADED, "synthetic compiler arena refusal"));
      }
#endif
      return capnp::MallocMessageBuilder::allocateSegment(minimumSize);
    } catch (const kj::Exception& error) {
      // This allocator reports native ENOMEM as OVERLOADED. Record its origin before
      // Worker startup can translate the exception through a JS validation reporter.
      KJ_IF_SOME(load, allocation) {
        if (error.getType() == kj::Exception::Type::OVERLOADED && load.refusal == kj::none)
          load.refusal = error.clone();
      }
      throw;
    }
  }

  kj::Maybe<CompilerAllocation&> allocation;
#ifdef COWORKERD_ORDINARY_TEST_BUILD
  bool refuseNextSegmentForTest = false;
#endif
};

struct TenantBudget {
  explicit TenantBudget(uint32_t limit): limit(limit) {
    KJ_REQUIRE(limit <= 16384, "invalid per-tenant in-flight limit");
  }
  const uint32_t limit;
  std::mutex mutex;
  std::map<std::string, uint32_t> active;
  std::atomic<uint64_t> rejected{0};
};
struct TenantPermit {
  TenantPermit(std::shared_ptr<TenantBudget> budget, std::string tenant)
      : budget(std::move(budget)),
        tenant(std::move(tenant)) {
    std::lock_guard lock(this->budget->mutex);
    auto found = this->budget->active.find(this->tenant);
    if (this->budget->limit && this->budget->active.size() > 1 &&
        found != this->budget->active.end() && found->second >= this->budget->limit) {
      this->budget->rejected.fetch_add(1);
      kj::throwRecoverableException(capacityError(CapacityScope::TENANT));
    }
    ++this->budget->active[this->tenant];
  }
  ~TenantPermit() {
    std::lock_guard lock(budget->mutex);
    auto found = budget->active.find(tenant);
    if (found != budget->active.end() && --found->second == 0) budget->active.erase(found);
  }
  std::shared_ptr<TenantBudget> budget;
  std::string tenant;
};

std::shared_ptr<TenantPermit> makeTenantPermit(
    const std::shared_ptr<TenantBudget> &budget, std::string_view tenant) {
  if (budget->limit == 0) return nullptr;
  return std::make_shared<TenantPermit>(budget, std::string(tenant));
}

uint64_t configuredCount(const char *name, uint64_t fallback) {
  auto text = getenv(name);
  if (!text) return fallback;
  char *end;
  errno = 0;
  auto result = strtoull(text, &end, 10);
  KJ_REQUIRE(
      *text && *text != '-' && end && !*end && errno == 0, "invalid native configuration", name);
  return result;
}

kj::StringPtr executionIdentity(kj::StringPtr fallback);
struct IsolateLimits;
kj::Maybe<kj::StringPtr> scopedExecutionIdentity(const IsolateLimits &owner, v8::Isolate *isolate);

kj::Exception limitException(LimitCause cause) {
  if (cause == LimitCause::PROCESS_MEMORY)
    return jsg::tagCoworkerdRpcError(
        KJ_EXCEPTION(OVERLOADED, "jsg.Error: PROCESS_MEMORY_PRESSURE"), "PROCESS_MEMORY_PRESSURE");
  auto info = threaded::refusalInfo(
      cause == LimitCause::MEMORY ? threaded::Refusal::MEMORY : threaded::Refusal::CPU);
  auto code = kj::StringPtr(info.code.data(), info.code.size());
  return jsg::tagCoworkerdRpcError(KJ_EXCEPTION(OVERLOADED, kj::str("jsg.Error: ", code)), code);
}

std::atomic<uint64_t> limitRowsDropped{0};
int limitEventFd() {
  static int fd = [] {
    auto value = getenv("COWORKERD_EVENT_FD");
    return value == nullptr ? -1 : int(strtol(value, nullptr, 10));
  }();
  return fd;
}
bool writeLimitRow(kj::StringPtr event,
    kj::StringPtr identity,
    uint64_t used,
    uint32_t cpuMs,
    uint32_t memoryMiB,
    uint64_t peakUsedBytes = 0) {
  int fd = limitEventFd();
  if (fd < 0) return false;
  auto row = kj::str("{\"event\":\"", event, "\",", identity, "\"cpuUsedNs\":", used,
      ",\"cpuLimitMs\":", cpuMs, ",\"memoryLimitMiB\":", memoryMiB,
      ",\"peakUsedBytes\":", peakUsedBytes, ",\"pid\":", getpid(), "}\n");
  if (row.size() > 4096) {
    limitRowsDropped.fetch_add(1);
    return false;
  }
  ssize_t result;
  do {
    result = write(fd, row.begin(), row.size());
  } while (result < 0 && errno == EINTR);
  if (result != ssize_t(row.size())) {
    limitRowsDropped.fetch_add(1);
    return false;
  }
  return true;
}

void writeCrashRow(int fd, const char *data, size_t size) {
  if (fd < 0 || size > PIPE_BUF) return;
  for (unsigned retry = 0; retry < 10; ++retry) {
    const auto n = write(fd, data, size);
    if (n == ssize_t(size)) return;
    if (n < 0 && errno == EINTR) continue;
    if (n < 0 && (errno == EAGAIN || errno == EWOULDBLOCK)) {
      pollfd pending{fd, POLLOUT, 0};
      (void)poll(&pending, 1, 10);
      continue;
    }
    return;
  }
}

void writeFatalRecord(int fd) {
  char row[PIPE_BUF];
  const auto *invocation = FatalInvocation::forIsolate(v8::Isolate::TryGetCurrent());
  const auto identity = invocation == nullptr ? ""_kj : invocation->getIdentity();
  if (identity.size() > 1 && identity.size() < sizeof(row)) {
    // Identity fields carry a trailing comma for use in the kernel's event rows.
    const auto size = snprintf(row, sizeof(row), "{\"event\":\"v8-fatal\",\"pid\":%d,%.*s}\n",
        getpid(), int(identity.size() - 1), identity.begin());
    if (size > 0 && size_t(size) < sizeof(row)) {
      writeCrashRow(fd, row, size);
      return;
    }
  }
  const auto size =
      snprintf(row, sizeof(row), "{\"event\":\"v8-fatal-undetermined\",\"pid\":%d}\n", getpid());
  if (size > 0 && size_t(size) < sizeof(row)) writeCrashRow(fd, row, size);
}

[[noreturn]] void exitFromV8Fatal(const char *location, int line, const char *message) {
  const int fd = limitEventFd();
  writeFatalRecord(fd);
  if (fd >= 0) {
    static_assert(threaded::FATAL_DIAGNOSTIC_ROW_BYTES <= PIPE_BUF);
    char diagnostic[threaded::FATAL_DIAGNOSTIC_ROW_BYTES];
    const auto size =
        threaded::formatFatalDiagnostic(diagnostic, getpid(), location, line, message);
    if (size != 0) writeCrashRow(fd, diagnostic, size);
  }
  // Leave directly, as for native OOM, without unwinding or entering V8 again.
  _exit(75);
}

[[noreturn]] void nativeFatal(const char *location, const char *message) {
  exitFromV8Fatal(location, 0, message);
}

// The process-wide callback of this process's role, through `registrar` (V8's own outside a unit
// test): the ordinary and quarantine roles replace the one workerd installs with V8; durable roles keep it.
template <typename Registrar>
void registerRoleFatalHandler(bool durable, Registrar registrar) {
  threaded::registerProcessFatalHandler(durable ? threaded::FatalHandlerRole::DURABLE
                                                : threaded::FatalHandlerRole::ORDINARY_OR_QUARANTINE,
      registrar, &exitFromV8Fatal);
}

[[noreturn]] void nativeOom(const char *location, const v8::OOMDetails &details) {
  const int fd = limitEventFd();
  char unknown[96];
  int length = snprintf(
      unknown, sizeof(unknown), "{\"event\":\"memory-oom-undetermined\",\"pid\":%d}\n", getpid());
  if (length > 0 && size_t(length) < sizeof(unknown)) writeCrashRow(fd, unknown, length);
  if (currentOomReport) {
    // These V8 heap limit checks identify a per-isolate failure even with a shared cage.
    // Other heap OOM sites need an isolate-owned cage for the same conclusion.
    const bool heapLimit = location != nullptr &&
        (strcmp(location, "Reached heap limit") == 0 ||
            strcmp(location, "Ineffective mark-compacts near heap limit") == 0);
    const bool isolateLocal = details.is_heap_oom &&
        (heapLimit || v8::IsolateGroup::CanCreateNewGroups()) &&
        FatalInvocation::forIsolate(v8::Isolate::TryGetCurrent()) != nullptr;
    char row[PIPE_BUF];
    auto size = currentOomReport->format(row, isolateLocal);
    if (size != 0) writeCrashRow(fd, row, size);
  }
  _exit(74);
}

#ifdef COWORKERD_FATAL_TEST_BUILD
// `load`: called while the Worker loads, after its top level ran, where only the load's own scope
// names it; otherwise at a call's JavaScript entry.
void injectSyntheticCrash(kj::StringPtr worker, bool load = false) {
  auto path = kj::str("/tmp/coworkerd-fatal-test/command.", getpid());
  const int fd = open(path.cStr(), O_RDONLY | O_CLOEXEC | O_NOFOLLOW | O_NONBLOCK);
  if (fd < 0) return;
  char command[1024];
  const auto count = read(fd, command, sizeof(command) - 1);
  close(fd);
  if (count <= 0 || size_t(count) == sizeof(command) - 1) return;
  command[count] = '\0';
  auto input = kj::StringPtr(command, count);
  KJ_IF_SOME(separator, input.findFirst('\n')) {
    if (input.slice(separator + 1) != worker) return;
    command[separator] = '\0';
    auto event = kj::StringPtr(command, separator);
    if (load) {
      if (event == "load-api-check") (void)v8::MaybeLocal<v8::Value>().ToLocalChecked();
      return;
    }
    if (event == "fatal") nativeFatal(nullptr, nullptr);
    // A real dispatch: V8's own API check calls whichever fatal handler this isolate ended up with.
    if (event == "api-check") (void)v8::MaybeLocal<v8::Value>().ToLocalChecked();
    if (event == "shared-oom" && !v8::IsolateGroup::CanCreateNewGroups()) {
      nativeOom(nullptr, v8::OOMDetails{.is_heap_oom = true, .detail = nullptr});
    }
  }
}
#endif

// V8's allocator for `group`: with the sandbox and one pointer cage per group, backing stores
// must lie in the isolate's own sandbox (V8 aborts the process on the first one otherwise).
v8::ArrayBuffer::Allocator *newGroupAllocator(const v8::IsolateGroup &group) {
#ifdef V8_COMPRESS_POINTERS_IN_MULTIPLE_CAGES
  return v8::ArrayBuffer::Allocator::NewDefaultAllocator(group);
#else
  return v8::ArrayBuffer::Allocator::NewDefaultAllocator();
#endif
}

struct MemoryBudget final: v8::ArrayBuffer::Allocator {
  enum class RefusalRecord { NONE, RETRY };
  // `group` is the isolate's group; the budget allocates in its sandbox and keeps it.
  MemoryBudget(uint32_t mib,
      LimitState cause,
      std::shared_ptr<ResourceReservation> reservation,
      const v8::IsolateGroup &group)
      : maximum(uint64_t(mib == 0 ? 128 : mib) << 20),
        cause(std::move(cause)),
        reservation(std::move(reservation)),
        group(group),
        inner(newGroupAllocator(this->group)) {}
  ~MemoryBudget() noexcept override {
    returnLent();
    delete inner;
  }
  // With a V8 sandbox per isolate group, no single buffer and no resizable buffer's reservation
  // beyond the group's pool (V8's default is 32 GiB, more than the buffer half of an 8 GiB
  // sandbox). Not the Worker's limit: a buffer above it reaches reserve(), which marks MEMORY and
  // ends the execution.
  size_t MaxAllocationSize() const override {
    return server::sandboxMaxAllocationSize(inner->MaxAllocationSize());
  }
  // V8 takes the pages of a buffer that JavaScript resizes in place (V8 patch 0059) and of a
  // WebAssembly memory (V8 patch 0061) from here.
  v8::PageAllocator *GetPageAllocator() override {
    return &resizablePages;
  }
  // A buffer that JavaScript resizes in place reserves its largest size as inaccessible pages
  // and commits a prefix of them as it grows, without Allocate(); so does a WebAssembly memory,
  // whose guard regions, if it has any, stay inaccessible. Each commit is charged here like an
  // allocation of the bytes it adds, and refused where that allocation would be refused;
  // decommitting or freeing the pages returns their charge. The pages come from the inner
  // allocator's page allocator, the one V8 uses otherwise.
  //
  // The charge of a region is its accessible prefix. A commit inside the prefix charges nothing;
  // one that reaches past its end is charged for the bytes it adds, and the prefix grows only
  // after the pages are accessible. A commit that starts past the end of the prefix, or outside
  // any region, would make pages accessible that no charge describes, and is refused: V8 commits
  // a buffer's pages from its start (backing-store.cc: TryAllocateAndPartiallyCommitMemory,
  // ResizeInPlace, GrowInPlace, GrowWasmMemoryInPlace). SetPermissions and RecommitPages follow
  // the same rule, and the commits and decommits of one region run one at a time.
  //
  // Lifetime and threads. V8 frees such a buffer when its last reference goes, which can be on a
  // sweeper thread, or on any thread after the isolate is gone when the runtime holds the buffer.
  // The backing store holds this MemoryBudget through the shared_ptr the isolate was created
  // with (array_buffer_allocator_shared), and releases it only after it has freed the pages, as
  // for Free(). So the budget, this object, the inner allocator and the isolate group whose
  // sandbox holds the pages all outlive the last buffer. A free touches only the region table
  // (under `mutex`) and releaseExternal() (atomics and the reservation's own lock), never the
  // isolate; a commit happens only in a resize or a growth on the isolate's thread.
  //
  // Every virtual function of v8::PageAllocator (V8 15.9) is defined here, so none falls back to
  // a default of the base class; ENTRY_POINTS lists them, and a test compares that list with
  // V8's header. ResizeAllocationAt, ReserveForSharedMemoryMapping, AllocateSharedPages and
  // CanAllocateSharedPages answer "not supported", as the base class does: V8 calls them only
  // on its code and shared-heap page allocators, and a success would map memory that no charge
  // covers. The others forward to the inner page allocator.
  struct ResizablePages final: v8::PageAllocator {
    static constexpr const char *ENTRY_POINTS[] = {"AllocatePageSize", "CommitPageSize",
      "SetRandomMmapSeed", "GetRandomMmapAddr", "AllocatePages", "AllocatePages",
      "ResizeAllocationAt", "FreePages", "ReleasePages", "SetPermissions", "RecommitPages",
      "DiscardSystemPages", "DecommitPages", "SealPages", "ReserveForSharedMemoryMapping",
      "AllocateSharedPages", "CanAllocateSharedPages"};
    explicit ResizablePages(MemoryBudget &budget): budget(budget) {}
    size_t AllocatePageSize() override {
      return pages().AllocatePageSize();
    }
    size_t CommitPageSize() override {
      return pages().CommitPageSize();
    }
    void SetRandomMmapSeed(int64_t seed) override {
      pages().SetRandomMmapSeed(seed);
    }
    void *GetRandomMmapAddr() override {
      return pages().GetRandomMmapAddr();
    }
    void *AllocatePages(void *address, size_t length, size_t alignment, Permission access) override {
      return track(length, access, [&] {
        return pages().AllocatePages(address, length, alignment, access);
      });
    }
    void *AllocatePages(
        size_t length, size_t alignment, Permission access, AllocationHint hint) override {
      return track(length, access, [&] {
        return pages().AllocatePages(length, alignment, access, hint);
      });
    }
    bool ResizeAllocationAt(void *, size_t, size_t, Permission) override {
      return false;
    }
    bool FreePages(void *address, size_t length) override {
      uint64_t released = 0;
      {
        std::lock_guard lock(mutex);
        auto found = regions.find(reinterpret_cast<uintptr_t>(address));
        if (found != regions.end()) {
          released = found->second.committed;
          regions.erase(found);
        }
      }
      auto freed = pages().FreePages(address, length);
      budget.releaseExternal(released);
      return freed;
    }
    bool ReleasePages(void *address, size_t length, size_t newLength) override {
      if (!pages().ReleasePages(address, length, newLength)) return false;
      uint64_t released = 0;
      {
        std::lock_guard lock(mutex);
        auto found = regions.find(reinterpret_cast<uintptr_t>(address));
        if (found != regions.end()) {
          found->second.length = newLength;
          released = shorten(found->second, newLength);
        }
      }
      budget.releaseExternal(released);
      return true;
    }
    bool SetPermissions(void *address, size_t length, Permission access) override {
      if (access == kNoAccess) {
        return decommit(address, length, [&] {
          return pages().SetPermissions(address, length, access);
        });
      }
      return commit(address, length, [&] {
        return pages().SetPermissions(address, length, access);
      });
    }
    bool DecommitPages(void *address, size_t length) override {
      return decommit(address, length, [&] {
        return pages().DecommitPages(address, length);
      });
    }
    bool RecommitPages(void *address, size_t length, Permission access) override {
      if (access == kNoAccess) {
        return decommit(address, length, [&] {
          return pages().RecommitPages(address, length, access);
        });
      }
      return commit(address, length, [&] {
        return pages().RecommitPages(address, length, access);
      });
    }
    // Called by a commit that adds bytes, before it charges them, with the region's commits held
    // (tests use it to run a second commit of the region at that moment).
    static inline std::function<void()> beforeChargeForTest;
    bool DiscardSystemPages(void *address, size_t length) override {
      return pages().DiscardSystemPages(address, length);
    }
    bool SealPages(void *address, size_t length) override {
      return pages().SealPages(address, length);
    }
    bool ReserveForSharedMemoryMapping(void *, size_t) override {
      return false;
    }
    std::unique_ptr<SharedMemory> AllocateSharedPages(size_t, const void *) override {
      return {};
    }
    bool CanAllocateSharedPages() override {
      return false;
    }

   private:
    struct Region {
      uint64_t length;
      uint64_t committed;  // the accessible prefix
      // Serializes the region's commits and decommits. Shared so that a commit can hold it
      // without holding `mutex`, which frees on other threads take.
      std::shared_ptr<std::mutex> serial = std::make_shared<std::mutex>();
    };
    MemoryBudget &budget;
    std::mutex mutex;
    std::map<uintptr_t, Region> regions;  // by start address
    v8::PageAllocator &pages() {
      return *budget.inner->GetPageAllocator();
    }
    // The region holding `address`, and the offset of `address` in it.
    std::pair<Region *, uint64_t> find(void *address) {
      auto at = reinterpret_cast<uintptr_t>(address);
      auto found = regions.upper_bound(at);
      if (found == regions.begin()) return {nullptr, 0};
      --found;
      if (at - found->first >= found->second.length) return {nullptr, 0};
      return {&found->second, at - found->first};
    }
    // Shortens the committed prefix to `length` bytes; returns the bytes it lost.
    static uint64_t shorten(Region &region, uint64_t length) {
      if (region.committed <= length) return 0;
      auto released = region.committed - length;
      region.committed = length;
      return released;
    }
    template <typename Allocate>
    void *track(size_t length, Permission access, Allocate &&allocate) {
      const uint64_t committed =
          access == kNoAccess || access == kNoAccessWillJitLater ? 0 : length;
      if (committed != 0 && !budget.reserve(committed, RefusalRecord::RETRY)) return nullptr;
      void *address = allocate();
      if (address == nullptr) {
        budget.releaseExternal(committed);
        return nullptr;
      }
      std::lock_guard lock(mutex);
      regions[reinterpret_cast<uintptr_t>(address)] = {.length = length, .committed = committed};
      return address;
    }
    // The lock of the region holding `address`, or null outside any region.
    std::shared_ptr<std::mutex> serialOf(void *address) {
      std::lock_guard lock(mutex);
      auto region = find(address).first;
      return region == nullptr ? nullptr : region->serial;
    }
    // Pages made accessible: see the class comment.
    template <typename Commit>
    bool commit(void *address, size_t length, Commit &&commitPages) {
      auto serial = serialOf(address);
      if (serial == nullptr) return false;
      std::lock_guard serialized(*serial);
      uint64_t grown = 0;
      {
        std::lock_guard lock(mutex);
        auto [region, from] = find(address);
        if (region == nullptr || from > region->committed) return false;
        if (from + length > region->committed) grown = from + length - region->committed;
      }
      if (grown == 0) return commitPages();
      if (beforeChargeForTest) beforeChargeForTest();
      if (!budget.reserve(grown, RefusalRecord::RETRY)) return false;
      if (!commitPages()) {
        budget.releaseExternal(grown);
        return false;
      }
      std::lock_guard lock(mutex);
      if (auto region = find(address).first) {
        region->committed += grown;
      } else {
        budget.releaseExternal(grown);  // freed meanwhile, which V8 does not do
      }
      return true;
    }
    // Pages made inaccessible through the end of the committed prefix shorten it.
    template <typename Decommit>
    bool decommit(void *address, size_t length, Decommit &&decommitPages) {
      auto serial = serialOf(address);
      std::unique_lock<std::mutex> serialized;
      if (serial != nullptr) serialized = std::unique_lock(*serial);
      if (!decommitPages()) return false;
      uint64_t released = 0;
      {
        std::lock_guard lock(mutex);
        auto [region, from] = find(address);
        if (region != nullptr && from + length >= region->committed) {
          released = shorten(*region, from);
        }
      }
      budget.releaseExternal(released);
      return true;
    }
  };
  const uint64_t maximum;
  LimitState cause;
  std::shared_ptr<ResourceReservation> reservation;
  // The isolate's memory count is its V8 heap, `external` (what this allocator and its page
  // allocator hold) and the other external memory: what V8 reports besides the ArrayBuffers its
  // collector sweeps and its estimates of WebAssembly memories (otherExternal()). `heapUsed` and
  // `lastOther` are the heap and the other external memory as the last observation (an epilogue
  // or observe()) read them, `heap` their sum.
  std::atomic<uint64_t> external{0}, heap{0};
  std::atomic<uint64_t> heapUsed{0}, lastOther{0};
  std::atomic<uint64_t> peakUsedBytes{0};
  v8::IsolateGroup group;
  v8::ArrayBuffer::Allocator *inner;
  ResizablePages resizablePages{*this};
  v8::Isolate *isolate = nullptr;
  std::atomic<bool> pendingPressure{false};
  std::atomic<bool> durableProcessPressure{false};
  // How many times this isolate's ceiling was raised (install()).
  std::atomic<uint32_t> ceilingRaised{0};
  size_t initialHeapLimit = 0;
  bool raisedThisCall = false;                      // isolate-lock protected
  std::atomic<LimitCause> *currentCause = nullptr;  // isolate-lock protected
  void pressure() {
    if (reservation && reservation->budget->reclaimMode == ResourceBudget::ReclaimMode::NONE)
      durableProcessPressure.store(true);
    if (currentCause) {
      auto expected = LimitCause::NONE;
      if (currentCause->compare_exchange_strong(expected, LimitCause::PROCESS_MEMORY))
        reservation->budget->pressureTerminations.fetch_add(1);
    }
    if (currentCause) {
      if (isolate) isolate->TerminateExecution();
    } else
      pendingPressure.store(true);
  }
  // Preserve an episode across failed allocator retries. A successful retry
  // clears it; incremental and young collections cannot settle a full sweep.
  std::atomic<uint64_t> refusedSize{0};
  std::atomic<uint32_t> refusedFullCollections{0};
  struct RefusalState {
    uint64_t size;
    uint32_t fullCollections;
  };
  // V8 opens these scopes on the isolate's thread. A nested store's collections
  // see its own request; returning restores the enclosing request unchanged.
  kj::Vector<RefusalState> backingStoreRetries;
  void EnterBackingStoreRetry() override {
    backingStoreRetries.add(RefusalState{refusedSize.load(), refusedFullCollections.load()});
    clearRefusal();
  }
  void LeaveBackingStoreRetry() override {
    KJ_REQUIRE(backingStoreRetries.size() != 0);
    const auto previous = backingStoreRetries.back();
    backingStoreRetries.removeLast();
    refusedSize.store(previous.size);
    refusedFullCollections.store(previous.fullCollections);
  }
  bool settlingObservation = false;
  // An epilogue found the count at or above the limit and asked for a settle at V8's next
  // interrupt check (requestSettle()); a later epilogue that finds it still asked for reads it as
  // unanswered (afterCollection()). Used with the isolate's lock held; the scope of a call clears
  // one asked for before the call began (CpuExecution).
  bool settleRequested = false;
#ifdef COWORKERD_ORDINARY_TEST_BUILD
  uint64_t allocationRefusals = 0;
  uint64_t memoryDecisions = 0;
  uint64_t settles = 0;
#endif
  // The external memory V8 reports besides the backing stores of the ArrayBuffers its collector
  // sweeps and its estimates of WebAssembly memories, whose bytes are in `external` when this
  // allocator and its page allocator hold them: the embedder's own adjustments, among others.
  // V8's counters are read on the thread that holds the isolate's lock; any other thread gets the
  // value the last observation read.
  uint64_t otherExternal() {
    if (isolate == nullptr || !v8::Locker::IsLocked(isolate)) return lastOther.load();
    auto total = uint64_t(kj::max(int64_t(0), isolate->GetExternalMemory()));
    auto counted =
        isolate->GetArrayBufferExternalMemory() + isolate->GetWasmMemoryExternalMemory();
    // The wrapper sizes inform V8's collector. They aren't an extra tenant charge.
    // Subtract only the batch V8 has seen. The live total can already have changed
    // during the last collection. Plain validation isolates have no JSG tracer.
    if (isolate->GetData(jsg::SET_DATA_ISOLATE_BASE) != nullptr) {
      counted += jsg::HeapTracer::getTracer(isolate).getReportedWrappableBytes();
    }
    return total > counted ? total - counted : 0;
  }
  // V8 keeps a typed array of at most this many bytes on its own heap
  // (V8_TYPED_ARRAY_MAX_SIZE_IN_HEAP, 64 in this build) and gives it a store only when its
  // buffer is first asked for, in a step that cannot report a refusal. The allocator therefore
  // grants every store of at most this size (Allocate(), AllocateUninitialized()). Such a store
  // is counted like any other.
  static constexpr size_t ON_HEAP_VIEW_BYTES = 64;
  // `always`: the store is granted whatever the count and the process hold. Granted at the limit,
  // it leaves a pending refusal as it is and asks for a settle, as a collection that finds the
  // count there does: the limit decides at V8's next interrupt check (requestSettle()). Off the
  // isolate's thread the next collection or boundary finds the count. When the process has no
  // room for it either, the store is charged to the Worker's reservation all the same and process
  // pressure is raised as at a refusal (pressure()): it ends the current call, or the next one
  // when there is none. A call already ending for the process waits for no reclaim.
  bool reserve(size_t size, RefusalRecord record = RefusalRecord::NONE, bool always = false) {
    if (!always && currentCause && currentCause->load() == LimitCause::PROCESS_MEMORY) return false;
    auto used = external.load();
    // The heap as last observed and the other external memory now.
    const auto base = heapUsed.load() + otherExternal();
    bool atLimit = false;
    for (;;) {
      if (size > maximum && !always) {
        // No collection can make a single store larger than the limit fit.
        cause->store(LimitCause::MEMORY);
        if (isolate) isolate->TerminateExecution();
        return false;
      }
      atLimit = size > maximum || base > maximum - size || used > maximum - size - base;
      if (atLimit && !always) {
#ifdef COWORKERD_ORDINARY_TEST_BUILD
        ++allocationRefusals;
#endif
        if (record == RefusalRecord::RETRY && refusedSize.exchange(size) == 0)
          refusedFullCollections.store(0);
        return false;
      }
      if (external.compare_exchange_weak(used, used + size)) break;
    }
    if (atLimit) {
      if (isolate && v8::Locker::IsLocked(isolate)) requestSettle();
    } else if (record == RefusalRecord::RETRY) {
      refusedSize.store(0);
      refusedFullCollections.store(0);
    }
    if (reservation) {
      while (!reservation->allocateExternal(size)) {
        // The reservation lock has been released before waiting. Only the
        // maintenance loop disposes idle Workers, including during a GC callback.
        const bool ending =
            always && currentCause && currentCause->load() == LimitCause::PROCESS_MEMORY;
        if (ending || !reservation->budget->reclaim(size)) {
          if (reservation->allocateExternal(size)) break;
          if (always) {
            reservation->chargeExternal(size);
            pressure();
            return true;
          }
          external.fetch_sub(size);
          pressure();
          return false;
        }
      }
    }
    return true;
  }
  // Returns what reserve() charged (any thread: V8 frees buffers on its sweeper threads).
  void releaseExternal(uint64_t size) {
    if (size == 0) return;
    external.fetch_sub(size);
    if (reservation) reservation->freeExternal(size);
  }
  void *Allocate(size_t size) override {
    if (!reserve(size, backingStoreRetries.size() == 0 ? RefusalRecord::NONE : RefusalRecord::RETRY,
            size <= ON_HEAP_VIEW_BYTES))
      return nullptr;
    auto result = inner->Allocate(size);
    if (result == nullptr) releaseExternal(size);
    return result;
  }
  void *AllocateUninitialized(size_t size) override {
    if (!reserve(size, backingStoreRetries.size() == 0 ? RefusalRecord::NONE : RefusalRecord::RETRY,
            size <= ON_HEAP_VIEW_BYTES))
      return nullptr;
    auto result = inner->AllocateUninitialized(size);
    if (result == nullptr) releaseExternal(size);
    return result;
  }
  void Free(void *pointer, size_t size) override {
    inner->Free(pointer, size);
    releaseExternal(size);
  }
  void clearRefusal() {
    refusedSize.store(0);
    refusedFullCollections.store(0);
  }
  bool processPressure() const {
    return pendingPressure.load() ||
        (currentCause && currentCause->load() == LimitCause::PROCESS_MEMORY);
  }
  enum class PressureDecision { ALLOW, DEFER };
  void updateReservation(v8::HeapStatistics &stats,
      uint64_t other,
      PressureDecision decision = PressureDecision::ALLOW) {
    if (reservation && !reservation->observe(stats, other) && decision == PressureDecision::ALLOW) {
      while (!reservation->budget->withinMaximum()) {
        if (!reservation->budget->reclaim() && !reservation->budget->withinMaximum()) {
          pressure();
          break;
        }
      }
    }
  }
  void recordPeak(uint64_t bytes) {
    auto peak = peakUsedBytes.load();
    while (peak < bytes && !peakUsedBytes.compare_exchange_weak(peak, bytes)) {}
  }
  void terminateMemory() {
#ifdef COWORKERD_ORDINARY_TEST_BUILD
    ++memoryDecisions;
#endif
    cause->store(LimitCause::MEMORY);
    isolate->TerminateExecution();
  }
  // V8's own minimum and cap on the collections of one LowMemoryNotification().
  static constexpr int SETTLE_MINIMUM_COLLECTIONS = 2;
  static constexpr int SETTLE_COLLECTIONS = 7;
  // A count at or above the limit can hold garbage: dead ArrayBuffers keep their stores until V8
  // sweeps them. Collect, with those stores released, and count again: under the limit, the call
  // goes on; a count that has not fallen after at least SETTLE_MINIMUM_COLLECTIONS collections, or
  // that is still at the limit after SETTLE_COLLECTIONS, is the call's own (observe(true)
  // decides). A collection can let go of a store it does not free: a native object it finalizes
  // resets the handle that held the store, which only the next collection frees. `before` is the
  // count that asked for the settle. The epilogues of these collections only record what they read.
  void settleObservation(uint64_t before) {
#ifdef COWORKERD_ORDINARY_TEST_BUILD
    ++settles;
#endif
    settlingObservation = true;
    for (int collections = 1; collections <= SETTLE_COLLECTIONS; ++collections) {
      isolate->CollectAllGarbageAndSweepArrayBuffers();
      v8::HeapStatistics stats;
      isolate->GetHeapStatistics(&stats);
      auto count = stats.used_heap_size() + external.load() + otherExternal();
      if (count < maximum) break;
      if (collections >= SETTLE_MINIMUM_COLLECTIONS && count >= before) break;
      before = count;
    }
    settlingObservation = false;
    observeAt(true, false);
  }
  void storeObservation(uint64_t used, uint64_t other) {
    heapUsed.store(used);
    lastOther.store(other);
    heap.store(used + other);
  }
  void observe(bool settled = false) {
    observeAt(settled, true);
  }
  // `fromHost`: called by the host, not by a settle an epilogue asked for (requestSettle()) or by
  // the end of a settle. An unsettled one is a host boundary, which clears an unscoped page-commit
  // refusal, including a retry ended by process pressure. Each observation but the end of a settle
  // decides, after settling if it must, and so
  // answers a settle an epilogue asked for; a settle's own collections ask for none.
  void observeAt(bool settled, bool fromHost) {
    // A host boundary is outside the ordinary-store retry scope. Clear any
    // page-commit record left by a retry that ended under process pressure.
    if (fromHost && !settled) clearRefusal();
    if (fromHost || !settled) settleRequested = false;
    v8::HeapStatistics stats;
    isolate->GetHeapStatistics(&stats);
    auto used = stats.used_heap_size();
    auto other = otherExternal();
    auto count = used + external.load() + other;
    if (!settled && maximum != 0 && count >= maximum) {
      settleObservation(count);
      return;
    }
    storeObservation(used, other);
    recordPeak(count);
    updateReservation(stats, other);
    // Under process pressure a pending refusal decides nothing and stays as it is: a retry of the
    // store would be refused for the process. The count decides as it does without pressure: at
    // or over the limit after a settle, the cause is the Worker's memory.
    const bool pressure = processPressure();
    auto pending = settled && !pressure ? refusedSize.load() : 0;
    if (maximum != 0 && (count >= maximum || pending > maximum - count)) {
      terminateMemory();
    } else if (settled && !pressure) {
      clearRefusal();
    }
  }
  // Asks for a settle at V8's next interrupt check, which comes only while JavaScript runs; a host
  // boundary that comes first observes, settles and decides instead, and the interrupt then finds
  // nothing asked. V8 keeps the callback queued until an interrupt runs it, but not the interrupt:
  // the thread that next takes the isolate's lock starts with none pending. A request made outside
  // a call can so outlive its interrupt; the next call's scope clears it (CpuExecution), and the
  // call's own collections ask again. A callback left queued runs with a later interrupt, and
  // settles only if a settle is asked for then.
  void requestSettle() {
    if (settleRequested || cause->load() == LimitCause::MEMORY) return;
    settleRequested = true;
    isolate->RequestInterrupt([](v8::Isolate *, void *opaque) {
      auto &budget = *static_cast<MemoryBudget *>(opaque);
      if (budget.settleRequested) budget.observeAt(false, false);
    }, this);
  }
  void afterCollection(v8::GCType type) {
    if (type != v8::kGCTypeMarkSweepCompact && type != v8::kGCTypeScavenge &&
        type != v8::kGCTypeMinorMarkSweep)
      return;
    // A settle an earlier collection asked for, which no interrupt check and no host boundary has
    // answered since: the code that ran between the two collections reached neither.
    const bool unanswered = settleRequested;
    v8::HeapStatistics stats;
    isolate->GetHeapStatistics(&stats);
    auto used = stats.used_heap_size();
    auto other = otherExternal();
    auto count = used + external.load() + other;
    storeObservation(used, other);
    recordPeak(count);
    // Every real collection updates process figures.
    updateReservation(stats, other,
        settlingObservation ? PressureDecision::DEFER : PressureDecision::ALLOW);
    // The collections of a settle only record: the settle decides after them.
    if (settlingObservation) return;
    // At the limit counting every part, a collection asks for a settle and does not decide: the
    // heap can hold old garbage that only a full collection frees, and `external` stores of
    // ArrayBuffers that this collection found dead, which only a settle releases. An epilogue
    // cannot collect; the settle runs at V8's next interrupt check and decides.
    if (maximum != 0 && count >= maximum) requestSettle();
    // Code that reaches no interrupt check, one long builtin or straight-line code, does not answer
    // that settle. A collection that finds it unanswered ends the call when the heap figure is at
    // the limit, even while an allocator refusal is pending: the heap and the other external memory
    // of the count, which no settle releases. Outside any call's scope a collection asks and does
    // not decide.
    auto floor = used + other;
    if (maximum != 0 && unanswered && currentCause != nullptr && floor >= maximum) {
      terminateMemory();
      return;
    }
    // Under process pressure a pending refusal decides nothing (observeAt()).
    if (refusedSize.load() != 0 && !processPressure()) {
      if (type == v8::kGCTypeMarkSweepCompact && refusedFullCollections.fetch_add(1) + 1 >= 2)
        observe(true);
    }
  }
  void install(v8::Isolate *value) {
    isolate = value;
    // Soft tenant checks run after collection. The fixed hard reserve covers
    // one maximum-sized V8 object.
    value->SetOOMErrorHandler(&nativeOom);
    value->AddGCEpilogueCallback([](v8::Isolate *, v8::GCType type, v8::GCCallbackFlags, void *opaque) {
      static_cast<MemoryBudget *>(opaque)->afterCollection(type);
    }, this);
    // V8 takes the first object of the young large-object space without a
    // collection, so no tenant check sees it until the next one, and the next
    // large allocation can then meet the fixed ceiling with that object live.
    // A 500 MB string followed by a maximum-size string previously ended
    // the process at that ceiling. The isolate is over its limit there.
    // The callback requests termination and raises the ceiling by one maximum
    // object so the allocation in progress can finish. Its call ends with
    // MEMORY_LIMIT_EXCEEDED and the isolate is retired, as any isolate over
    // its limit.
    //
    // V8 also calls the callback at the start of every last-resort collection,
    // whatever the heap holds: an allocator retry reaches one when a store was
    // refused, for example because the process is short of memory. That says
    // nothing about the Worker, so a call that is already ending for another
    // cause keeps its cause while the Worker is within its limit
    // (endingWithinLimit()). That isolate lives on: finish() puts its ceiling
    // back.
    //
    // The termination takes effect at V8's next interrupt check. Code that
    // reaches none keeps allocating meanwhile: straight-line code making one
    // large string after another, or one long builtin (V8's JSON.parse and
    // String.prototype.split check interrupts with patch 0056). So while it is
    // pending the ceiling may rise again (raise()), within what the process
    // can still give; only past that does V8's OOM end the process.
    value->AddNearHeapLimitCallback(nearHeapLimit, this);
  }
  // Whether the callback leaves the cause as it is: the call is already ending for a cause that is
  // not the Worker's memory (process pressure, also pending for the next call, or CPU), and the
  // Worker's heap and other external memory, the part of its count that releasing stores does
  // not lower, are under its limit. At or over the limit the cause is the Worker's memory, under
  // process pressure too. V8 reaches its ceiling, which getCreateParams() puts above twice the
  // limit, with the pages of its heap or, where its global limit is enforced, with external
  // memory as well; should heap and other external memory hold less than the limit then, the
  // call keeps its cause and the ceiling rises as at any first raise.
  bool endingWithinLimit() {
    const auto ending = currentCause ? currentCause->load() : LimitCause::NONE;
    if (!pendingPressure.load() && (ending == LimitCause::NONE || ending == LimitCause::MEMORY))
      return false;
    v8::HeapStatistics stats;
    isolate->GetHeapStatistics(&stats);
    return stats.used_heap_size() + otherExternal() < maximum;
  }
  static size_t nearHeapLimit(void *opaque, size_t current, size_t initial) {
    auto &budget = *static_cast<MemoryBudget *>(opaque);
    budget.initialHeapLimit = initial;
    if (!budget.endingWithinLimit()) budget.cause->store(LimitCause::MEMORY);
    budget.isolate->TerminateExecution();
    return budget.raise(current);
  }
  void restoreHeapLimit() {
    if (!raisedThisCall) return;
    // V8 keeps the restored limit above the live heap if collection could not
    // bring it below the configured ceiling.
    isolate->RemoveNearHeapLimitCallback(nearHeapLimit, initialHeapLimit);
    isolate->AddNearHeapLimitCallback(nearHeapLimit, this);
    raisedThisCall = false;
  }
  // The new ceiling. The heap can already be past the old one: young large
  // objects are promoted without a limit check (for example, a structured
  // clone of three maximum strings had 2.0 GiB live at a 1313 MiB ceiling, so
  // raising the ceiling itself by one maximum object left no room for the
  // third and V8's OOM ended the process). So the room is counted from what is
  // in use. The first raise is one maximum object, whatever else is in use. A
  // later one (the termination requested at the first is still pending) grants
  // at most what is left under the process memory maximum and, with one
  // pointer cage for every isolate of the process, in that cage (less the
  // 256 MiB its other isolates keep); with nothing left the ceiling stays.
  // What other isolates' raises hold (ResourceBudget::lent) is not left. The
  // headroom granted above this isolate's heap is lent until its call's
  // execution ends. A replacement registration and a raise consult the same
  // counters under the budget lock.
  size_t raise(size_t current) {
    v8::HeapStatistics stats;
    isolate->GetHeapStatistics(&stats);
    const uint64_t used = stats.total_heap_size();
    // With a V8 sandbox per isolate group the isolate's heap has a pointer cage of its own, which
    // bounds every raise whatever the process budget has left (with one shared cage its remainder
    // over all isolates does, as checked below).
    const uint64_t wanted = ownCageCeiling(kj::max(uint64_t(current), used) + MAX_SINGLE_HEAP_OBJECT);
    const bool first = !raisedThisCall;
    if (!first && !reservation) return current;
    if (!reservation) {
      ceilingRaised.fetch_add(1);
      raisedThisCall = true;
      return wanted;
    }
    auto &resources = *reservation->budget;
    std::lock_guard lock(resources.mutex);
    const auto others = resources.lent - lentHere;
    auto ceiling = wanted;
    if (!first) {
      uint64_t room = resources.memoryMaximum -
          kj::min(resources.memoryReserved.load() + others, resources.memoryMaximum);
      if (resources.addressMaximum != UINT64_MAX) {
        const auto cage = resources.addressMaximum + MAX_SINGLE_HEAP_OBJECT;
        room = kj::min(room, cage - kj::min(resources.addressReserved.load() + others, cage));
      }
      ceiling = kj::min(ceiling, used + room);
    }
    if (ceiling <= current) return current;
    lentHere = ceiling - used;
    resources.lent = others + lentHere;
    ceilingRaised.fetch_add(1);
    raisedThisCall = true;
    return ceiling;
  }
  static uint64_t ownCageCeiling(uint64_t ceiling) {
    return v8::IsolateGroup::CanCreateNewGroups() ? kj::min(ceiling, OWN_CAGE_HEAP) : ceiling;
  }
  void returnLent() {
    if (lentHere == 0 || !reservation) return;
    auto& resources = *reservation->budget;
    std::lock_guard lock(resources.mutex);
    resources.lent -= lentHere;
    lentHere = 0;
  }
  uint64_t lentHere = 0;  // this isolate's share of ResourceBudget::lent (its lock's thread only)
};

// Only native state, a thread CPU clock and V8's thread-safe termination API
// are shared with the watchdog. Promises and IoContexts remain on the call
// thread.
class CpuWatchdog {
 public:
  struct Entry {
    clockid_t clock;
    v8::Isolate *isolate;
    std::atomic<LimitCause> &cause;
    LimitState memory;
    uint64_t started, allowance, due, terminatedAt = 0, previousCpu = 0;
    // The execution's identity, owned by the call or startup that outlives the entry.
    kj::StringPtr identity;
    uint32_t cpuMs, memoryMiB;
    bool culpritReported = false;
  };
  // Under mutex. Keep only a time, never a borrow of an entry that remove() can retire.
  struct Wakeup {
    uint64_t at = UINT64_MAX;
    bool request(Entry &entry) {
      // An already known failure must reach the termination path on the next scan,
      // even if this turn still has CPU time left.
      if (entry.cause.load() != LimitCause::NONE || entry.memory->load() != LimitCause::NONE)
        entry.due = 0;
      if (entry.due >= at) return false;
      at = entry.due;
      return true;
    }
    void scanned(uint64_t now, uint64_t next, bool active) {
      // The turn that woke us may already be gone. Keep its earlier wakeup until it
      // expires, including across empty scans, so a burst of short turns can share it.
      if (at <= now) at = UINT64_MAX;
      if (active || at != UINT64_MAX) at = std::min(at, next);
    }
  };
  static CpuWatchdog &instance() {
    static auto *watchdog = new CpuWatchdog();
    return *watchdog;
  }
  void add(Entry &entry) {
    std::lock_guard lock(mutex);
    entries.push_back(&entry);
    if (wakeup.request(entry)) changed.notify_one();
  }
  void remove(Entry &entry, kj::Maybe<uint64_t> completedCallCpu) {
    std::lock_guard lock(mutex);
    auto found = std::find(entries.begin(), entries.end(), &entry);
    KJ_REQUIRE(found != entries.end());
    KJ_IF_SOME(cpu, completedCallCpu) {
      if (entry.cpuMs != 0 && cpu >= uint64_t(entry.cpuMs) * 1000000) {
        auto expected = LimitCause::NONE;
        entry.cause.compare_exchange_strong(expected, LimitCause::CPU);
      }
    }
    entries.erase(found);
  }
  bool switchAccount(Entry &entry, uint64_t started, uint64_t used, kj::StringPtr identity,
      bool sqlDeadline) {
    std::lock_guard lock(mutex);
    if (entry.cause.load() != LimitCause::NONE) return false;
    const uint64_t maximum = uint64_t(entry.cpuMs) * 1000000;
    entry.started = started;
    entry.previousCpu = used;
    entry.allowance = maximum == 0 || sqlDeadline ? UINT64_MAX : maximum - std::min(maximum, used);
    entry.due = nowNs() + (entry.allowance == UINT64_MAX ? 1000000 : entry.allowance);
    entry.identity = identity;
    if (wakeup.request(entry)) changed.notify_one();
    return true;
  }

 private:
  std::mutex mutex;
  std::condition_variable changed;
  std::vector<Entry *> entries;
  Wakeup wakeup;
  std::thread thread;
  CpuWatchdog(): thread([this] { run(); }) {}
  void run() {
    pthread_setname_np(pthread_self(), "cwkd-limits");
    std::unique_lock lock(mutex);
    for (;;) {
      auto now = nowNs();
      uint64_t next = now + 1000000000;
      for (auto *entry: entries) {
        if (now < entry->due && entry->memory->load() == LimitCause::NONE) {
          next = std::min(next, entry->due);
          continue;
        }
        auto used = nowNs(entry->clock) - entry->started;
        if (entry->memory->load() == LimitCause::MEMORY) entry->cause.store(LimitCause::MEMORY);
        if (entry->allowance != UINT64_MAX && used >= entry->allowance) {
          auto expected = LimitCause::NONE;
          entry->cause.compare_exchange_strong(expected, LimitCause::CPU);
        }
        if (entry->cause.load() != LimitCause::NONE) {
          if (entry->terminatedAt == 0) {
            entry->isolate->TerminateExecution();
            entry->terminatedAt = now;
          } else if (!entry->culpritReported && now - entry->terminatedAt >= 100000000) {
            entry->culpritReported = writeLimitRow("culprit", entry->identity,
                used + entry->previousCpu, entry->cpuMs, entry->memoryMiB);
          }
          entry->due = now + 1000000;
        } else {
          entry->due = now +
              std::max<uint64_t>(
                  100000, entry->allowance == UINT64_MAX ? 1000000 : entry->allowance - used);
        }
        next = std::min(next, entry->due);
      }
      wakeup.scanned(now, next, !entries.empty());
      if (wakeup.at == UINT64_MAX)
        changed.wait(lock);
      else {
        auto sampled = nowNs();
        changed.wait_for(lock, std::chrono::nanoseconds(wakeup.at > sampled ? wakeup.at - sampled : 0));
      }
    }
  }
};

struct CpuExecution {
  std::atomic<LimitCause> &cause;
  std::shared_ptr<MemoryBudget> memory;
  std::atomic<LimitCause> *previousCause;
  OomReportScope oom;
  CpuWatchdog::Entry entry;
  bool registered;
  bool finished = false;
  CpuExecution(v8::Isolate *isolate,
      std::atomic<LimitCause> &cause,
      LimitState memoryState,
      std::shared_ptr<MemoryBudget> memory,
      uint64_t used,
      uint32_t cpuMs,
      uint32_t memoryMiB,
      kj::StringPtr identity)
      : cause(cause),
        memory(std::move(memory)),
        previousCause(this->memory ? this->memory->currentCause : nullptr),
        oom(identity, memoryMiB, this->memory ? &this->memory->heap : nullptr),
        entry{.isolate = isolate,
          .cause = cause,
          .memory = std::move(memoryState),
          .allowance = cpuMs == 0                ? UINT64_MAX
              : uint64_t(cpuMs) * 1000000 > used ? uint64_t(cpuMs) * 1000000 - used
                                                 : 0,
          .previousCpu = used,
          .identity = identity,
          .cpuMs = cpuMs,
          .memoryMiB = memoryMiB},
        registered(cpuMs != 0 || memoryMiB != 0) {
    KJ_REQUIRE(pthread_getcpuclockid(pthread_self(), &entry.clock) == 0);
    entry.started = nowNs(entry.clock);
    entry.due = nowNs() + (entry.allowance == UINT64_MAX ? 1000000 : entry.allowance);
    if (registered) CpuWatchdog::instance().add(entry);
    if (this->memory) {
      // A settle asked for outside any call may have lost its interrupt (requestSettle()); left
      // asked for, it would keep this call's collections from asking. A nested scope runs within
      // its outer call, under the same lock, where an interrupt asked for is still pending.
      if (previousCause == nullptr) this->memory->settleRequested = false;
      this->memory->currentCause = &cause;
      if (this->memory->pendingPressure.exchange(false)) {
        auto expected = LimitCause::NONE;
        if (cause.compare_exchange_strong(expected, LimitCause::PROCESS_MEMORY) &&
            this->memory->reservation)
          this->memory->reservation->budget->pressureTerminations.fetch_add(1);
        isolate->TerminateExecution();
      }
    }
  }
  void finish(kj::Maybe<uint64_t> completedCallCpu = kj::none) {
    if (finished) return;
    finished = true;
    if (registered) {
      CpuWatchdog::instance().remove(entry, completedCallCpu);
      registered = false;
    }
    // remove() synchronizes with the watchdog before a new invocation can take
    // this isolate lock. A late termination must not leak into that invocation.
    if (memory) {
      // Ordinary-store retries have returned; a page-commit retry ended under
      // process pressure can still have a record at this host boundary.
      memory->clearRefusal();
      // An isolate whose call ended for a cause that is not its own memory stays in use. The call
      // collects when process pressure ended it, and when it ended for another such cause with the
      // ceiling raised (a call that CPU ended can have been through a last-resort collection too).
      // A scope that ended for no cause leaves a raise to the scope around it.
      const auto ended = cause.load();
      const auto survives = [&] {
        return ended != LimitCause::NONE && entry.memory->load() != LimitCause::MEMORY;
      };
      if (ended == LimitCause::PROCESS_MEMORY || (memory->raisedThisCall && survives())) {
        entry.isolate->CancelTerminateExecution();
        entry.isolate->LowMemoryNotification();
      }
      // What a raise lent is given back. When this scope leaves the termination to the call, it is
      // given back here as well, and the call unwinds under the restored ceiling.
      memory->returnLent();
      memory->observe();
      // The ceiling goes back last: no collection of this call follows, so none meets the restored
      // ceiling while this call's raise still counts as made. Until here the collections above run
      // under the raised ceiling; what a raise during them lent is given back as well.
      if (survives()) memory->restoreHeapLimit();
      memory->returnLent();
      memory->currentCause = previousCause;
    }
    if (entry.terminatedAt != 0 || cause.load() != LimitCause::NONE ||
        entry.memory->load() != LimitCause::NONE)
      entry.isolate->CancelTerminateExecution();
    // A scope nested in a call (previousCause) leaves the termination to the call when the call
    // has a cause or the Worker's memory state is MEMORY: the termination ends the call too. The
    // cancels above clear the isolate's one request, which the call shares, so it is requested
    // again as the last step. The watchdog stores a call's cause before it requests termination,
    // and requests once per call: a cause it decides for the call while this scope ends is read
    // here as well.
    if (previousCause != nullptr &&
        (previousCause->load() != LimitCause::NONE || entry.memory->load() == LimitCause::MEMORY))
      entry.isolate->TerminateExecution();
  }
  ~CpuExecution() noexcept(false) {
    finish();
  }
};

// The characters of the strings an isolate copies for itself (jsg::copyToExternalOneByteString()
// and its two-byte form: the new module registry's copy of each module's source). They are the
// Worker's memory as an ArrayBuffer's store is: charged when they are allocated, refused where a
// store of their size would be, and given back when V8 disposes of the string. The strings over
// storage the process keeps (built-in sources, the per-isolate bootstrap's) take nothing from
// here. V8 does not collect and retry after a refusal, as it does for a store: copyToExternal*
// throws at once. A refused copy that the limit could hold decides nothing and leaves nothing
// pending; one larger than the whole limit decides MEMORY at once, as a store that large does. V8
// disposes of the strings as it disposes of the isolate, so the allocator keeps the budget.
class BudgetStringAllocator final: public jsg::ExternalStringAllocator {
 public:
  explicit BudgetStringAllocator(std::shared_ptr<MemoryBudget> budget): budget(std::move(budget)) {}
  void *allocate(size_t size) override {
    if (!budget->reserve(size)) return nullptr;
    auto *result = ::operator new(size, std::nothrow);
    if (result == nullptr) budget->releaseExternal(size);
    return result;
  }
  void deallocate(void *pointer, size_t size) override {
    ::operator delete(pointer);
    budget->releaseExternal(size);
  }

 private:
  std::shared_ptr<MemoryBudget> budget;
};

struct IsolateLimits final: IsolateLimitEnforcer {
  // `group` is the group the isolate is created in (tryNewIsolateGroup()).
  IsolateLimits(uint32_t cpuMs,
      uint32_t memoryMiB,
      kj::String identity,
      std::shared_ptr<ResourceReservation> reservation,
      v8::IsolateGroup groupParam)
      : cpuMs(cpuMs),
        memoryMiB(memoryMiB),
        identity(kj::mv(identity)),
        group(kj::mv(groupParam)) {
    memory = std::make_shared<MemoryBudget>(memoryMiB, memoryState, std::move(reservation), group);
  }
  uint32_t cpuMs, memoryMiB;
  kj::String identity;
  v8::IsolateGroup group;
  // The name in this isolate's [coworkerd-sandbox] row.
  std::string sandboxName = "threaded";
  bool durableEvents = false;
  LimitState memoryState = std::make_shared<std::atomic<LimitCause>>(LimitCause::NONE);
  std::shared_ptr<MemoryBudget> memory;
  mutable std::atomic<LimitCause> startupCause{LimitCause::NONE};
  mutable uint64_t startupCpu = 0;
  // Whether startup ended for the process's memory and not for the Worker's own: process
  // pressure was raised, also for the next call, and the Worker's count did not put it over its
  // limit.
  bool startupEndedForProcess() const {
    return memoryState->load() != LimitCause::MEMORY &&
        (startupCause.load() == LimitCause::PROCESS_MEMORY || memory->pendingPressure.load());
  }
  // Set before this isolate compiles tenant source.
  v8::Isolate *isolate = nullptr;
  v8::Isolate::CreateParams getCreateParams() override {
    v8::Isolate::CreateParams params;
    if (memory) {
      auto hard = memory->maximum + MAX_SINGLE_HEAP_OBJECT + fragmentationReserve(memory->maximum);
      params.constraints.ConfigureDefaultsFromHeapSize(0, hard);
      params.constraints.set_max_old_generation_size_in_bytes(hard);
      params.array_buffer_allocator_shared = memory;
    }
    return params;
  }
  // For the strings the isolate copies for itself (BudgetStringAllocator).
  kj::Own<jsg::ExternalStringAllocator> newExternalStringAllocator() {
    return kj::heap<BudgetStringAllocator>(memory);
  }
  bool allowsV8LoadingMode() const override { return false; }

  // Called with the isolate entered (Worker::Isolate, sourceJsonFailure): with the V8 sandbox,
  // its own sandbox must be secure before it runs any code.
  void customizeIsolate(v8::Isolate *value) override {
    isolate = value;
    server::requireSecureIsolateSandbox(value, sandboxName.c_str());
    if (memory) memory->install(value);
    if (!durableEvents) value->SetFatalErrorHandler(&nativeFatal);
    if (durableEvents) {
      // V8 restores continuation-preserved data before kBefore and retains it
      // through kAfter. The full amount belongs to the reaction's event.
      value->SetPromiseHook(
          [](v8::PromiseHookType type, v8::Local<v8::Promise>, v8::Local<v8::Value>) {
        auto *isolate = v8::Isolate::GetCurrent();
        if (type == v8::PromiseHookType::kBefore) jsg::AsyncContextFrame::notifyObserver(isolate);
        if (type == v8::PromiseHookType::kAfter)
          jsg::AsyncContextFrame::notifyObserver(isolate, false);
      });
    }
  }
  ActorCacheSharedLruOptions getActorCacheLruOptions() override {
    return {};
  }
  struct Startup {
    const IsolateLimits &owner;
    kj::OneOf<kj::Exception, kj::Duration> &result;
    uint64_t localCpu = 0;
    std::atomic<LimitCause> localCause{LimitCause::NONE};
    uint64_t &totalCpu;
    std::atomic<LimitCause> &cause;
    bool scoped;
    kj::String identity;
    uint64_t start = nowNs(CLOCK_THREAD_CPUTIME_ID);
    FatalInvocation fatal;
    CpuExecution execution;
    Startup(const IsolateLimits &owner,
        jsg::Lock &js,
        kj::OneOf<kj::Exception, kj::Duration> &result,
        bool startup)
        : Startup(owner, js, result, startup, scopedExecutionIdentity(owner, js.v8Isolate)) {}
    Startup(const IsolateLimits &owner,
        jsg::Lock &js,
        kj::OneOf<kj::Exception, kj::Duration> &result,
        bool startup,
        kj::Maybe<kj::StringPtr> scopedIdentity)
        : owner(owner),
          result(result),
          totalCpu(startup ? owner.startupCpu : localCpu),
          cause(startup ? owner.startupCause : localCause),
          scoped(scopedIdentity != kj::none),
          identity(kj::str(scopedIdentity.orDefault(executionIdentity(owner.identity)))),
          fatal(scoped ? js.v8Isolate : nullptr, identity),
          execution(js.v8Isolate,
              cause,
              owner.memoryState,
              owner.memory,
              totalCpu,
              owner.cpuMs,
              owner.memoryMiB,
              identity) {}
    ~Startup() noexcept(false) {
      execution.finish();
      totalCpu += nowNs(CLOCK_THREAD_CPUTIME_ID) - start;
      auto exceeded =
          owner.memoryState->load() == LimitCause::MEMORY ? LimitCause::MEMORY : cause.load();
      if (exceeded == LimitCause::NONE)
        result = int64_t(totalCpu) * kj::NANOSECONDS;
      else {
        result = limitException(exceeded);
        writeLimitRow(exceeded == LimitCause::CPU        ? "terminated"
                : exceeded == LimitCause::PROCESS_MEMORY ? "process-memory-pressure"
                                                         : "memory-terminated",
            identity, totalCpu, owner.cpuMs, owner.memoryMiB, owner.memory->peakUsedBytes.load());
      }
    }
  };
  kj::Own<void> enterStartupJs(
      jsg::Lock &js, kj::OneOf<kj::Exception, kj::Duration> &result) const override {
    return kj::heap<Startup>(*this, js, result, true);
  }
  kj::Own<void> enterStartupPython(
      jsg::Lock &js, kj::OneOf<kj::Exception, kj::Duration> &r) const override {
    return enterStartupJs(js, r);
  }
  kj::Own<void> enterDynamicImportJs(
      jsg::Lock &js, kj::OneOf<kj::Exception, kj::Duration> &r) const override {
    return kj::heap<Startup>(*this, js, r, false);
  }
  kj::Own<void> enterLoggingJs(
      jsg::Lock &js, kj::OneOf<kj::Exception, kj::Duration> &r) const override {
    return kj::heap<Startup>(*this, js, r, false);
  }
  kj::Own<void> enterInspectorJs(
      jsg::Lock &js, kj::OneOf<kj::Exception, kj::Duration> &r) const override {
    return kj::heap<Startup>(*this, js, r, false);
  }
  void completedRequest(kj::StringPtr) const override {}
  bool exitJs(jsg::Lock &) const override {
    return memoryState->load() == LimitCause::MEMORY;
  }
  void reportMetrics(IsolateObserver &) const override {}
  bool hasExcessivelyExceededHeapLimit() const override {
    return memoryState->load() == LimitCause::MEMORY;
  }
  const TrackedWasmInstanceList &getTrackedWasmInstances() const override {
    return instances;
  }
  TrackedWasmInstanceList instances;
};

constexpr kj::Exception::DetailTypeId LOAD_STAGE_DETAIL = 0xd6eae4a9047382b1ull;

struct Reporter final: Worker::ValidationErrorReporter {
  std::set<std::string> httpEntrypoints, entrypoints, actorClasses;
  kj::Maybe<kj::String> failure;
  void addError(kj::String error) override {
    if (failure == kj::none) failure = kj::mv(error);
  }
  void requireValid(LimitCause startup = LimitCause::NONE) {
    // A short evaluation can finish before a pending interrupt reaches V8.
    // The synchronous end-of-startup sample remains authoritative. Preserve
    // the first reported error and use the normal module error spelling.
    if (startup == LimitCause::MEMORY && failure == kj::none) {
      auto error = limitException(startup);
      addError(kj::heapString(jsg::extractTunneledExceptionDescription(error.getDescription())));
    }
    KJ_IF_SOME(error, failure) {
      kj::throwRecoverableException(
          kj::Exception(kj::Exception::Type::FAILED, __FILE__, __LINE__, kj::str(error)));
    }
  }
  void addEntrypoint(kj::Maybe<kj::StringPtr> name, kj::Array<kj::String> handlers) override {
    std::string key = "default";
    KJ_IF_SOME(value, name) {
      key = value.cStr();
    }
    entrypoints.insert(key);
    for (auto &handler: handlers)
      if (handler == "fetch") httpEntrypoints.insert(key);
  }
  void addActorClass(kj::StringPtr name) override {
    actorClasses.insert(name.cStr());
  }
  void addWorkflowClass(kj::StringPtr, kj::Array<kj::String>) override {}
};

struct Slot {
  CompilerArena configArena, flagsArena;
  // These fields belong to the exact copy selected by ordinaryRouteKey().
  // Like the module definition, charge them once to the compiler arena.
  // Service version pins, call order and policy inputs never live here.
  struct Bindings {
    capnp::Orphan<capnp::JsonValue> services, objects, namespaces, self, selectedObjects;
  };
  kj::Maybe<Bindings> ordinaryBindings;
  api::MemoryCacheProvider cache;
  std::mutex mutex;
  std::atomic<bool> complete{false};
  std::atomic<bool> retryableLoad{false};
  std::shared_ptr<ResourceReservation> reservation;
  std::string workerId, versionId, planRevision, isolateLabel;
  uint64_t instance = 0;
  std::atomic<uint64_t> lastUseNs{nowNs()};
  std::atomic<uint32_t> contexts{0};
  std::atomic<uint32_t> pendingLogFlushes{0};
  kj::Maybe<kj::Own<Worker>> worker;
  kj::Own<IsolateLimits> limitsOwner;
  IsolateLimits *limits = nullptr;
  threaded::LoadStage loadStage = threaded::LoadStage::LOAD;
  kj::Maybe<kj::Exception> error;
  std::vector<kj::Own<kj::CrossThreadPromiseFulfiller<void>>> waiters;
  std::set<std::string> httpEntrypoints, entrypoints, actorClasses;
  std::vector<std::string> loopbacks, loopbackActors;
  std::atomic<uint> active{0}, maxActive{0}, creates{0};
  std::function<void(bool)> homeTurn;
  std::function<void(Worker::Actor &)> resetDurableRoot;
  // Set only by the durable home after it publishes its first actor.
  bool hasHostedDurableRoot = false;

  bool reusableOrdinary() const {
    if (!complete.load(std::memory_order_acquire) || retryableLoad.load()) return false;
    return error != kj::none ||
        (worker != kj::none && limits->memoryState->load() == LimitCause::NONE);
  }
};

// An invocation can outlive its HTTP response. Observe the request end
// only if workerd actually starts a background drain.
using RequestEnd = kj::Function<kj::Promise<void>()>;

class OpenResponse;

struct Measurement {
  uint64_t totalCpu = 0;
  std::atomic<LimitCause> limitCause{LimitCause::NONE};
  std::shared_ptr<ResourcePreparation> preparation;
  kj::Maybe<kj::String> unsupportedFeature;
  kj::Maybe<OpenResponse&> openResponse;
  kj::Maybe<RequestEnd> requestLeaseEnded;
};

// Only an early drain needs to wait for the HTTP body. The response owns this registration
// on its coroutine frame and unlinks it on success, failure or cancellation. A quiet socket
// and a request without concurrent waitUntil work never allocate a completion signal.
class OpenResponse {
 public:
  explicit OpenResponse(Measurement& measurement): measurement(measurement) {
    KJ_ASSERT(measurement.openResponse == kj::none);
    measurement.openResponse = *this;
  }
  KJ_DISALLOW_COPY_AND_MOVE(OpenResponse);
  ~OpenResponse() noexcept(false) {
    measurement.openResponse = kj::none;
    if (waiters && waiters->signal.fulfiller->isWaiting()) waiters->signal.fulfiller->fulfill();
  }
  kj::Promise<void> whenEnded() {
    if (!waiters) waiters.emplace();
    return waiters->branches.addBranch();
  }

 private:
  struct Waiters {
    kj::PromiseFulfillerPair<void> signal = kj::newPromiseAndFulfiller<void>();
    kj::ForkedPromise<void> branches = signal.promise.fork();
  };
  Measurement& measurement;
  std::optional<Waiters> waiters;
};

void watchRequestLease(Measurement &measurement, kj::Maybe<threaded::rpc::NativeLeaseControl::Client> lease) {
  KJ_IF_SOME(control, lease) {
    auto ended = control.whenEndedRequest().send().ignoreResult().catch_([](kj::Exception &&) {});
    measurement.requestLeaseEnded = [pending = ended.attach(kj::mv(control)).fork()]() mutable {
      return pending.addBranch();
    };
  }
}

struct DurableEventCpu {
  explicit DurableEventCpu(kj::String identity): identity(kj::mv(identity)) {}
  kj::String identity;
  kj::Maybe<kj::Weak<IoContext::IncomingRequest>> request;
  server::DurableCpuAccount account;
  std::shared_ptr<SqlExecutionBudget> sqlDeadline;
};

class DurableEventObserver final: public RequestObserver {
 public:
  explicit DurableEventObserver(std::shared_ptr<DurableEventCpu> cpu): cpu(std::move(cpu)) {}
  std::shared_ptr<DurableEventCpu> cpu;
};

// One execution event loop owns these cumulative counters. Background
// completions keep their own installation alive across a replacement.
struct InstalledUsage {
  uint64_t ended = 0, completed = 0, cpuNs = 0, peak = 0, memoryMiB = 0;
};

struct RequestLimits final: LimitEnforcer {
  std::shared_ptr<InstalledUsage> installedUsage;
  RequestLimits(Slot &slot, Measurement &measurement, Timer &timer, kj::String identity)
      : slot(slot),
        measurement(measurement),
        timer(timer),
        identity(kj::mv(identity)) {}
  ~RequestLimits() noexcept(false) {
    if (installedUsage) {
      ++installedUsage->ended;
      if (measurement.limitCause.load() == LimitCause::NONE) {
        installedUsage->cpuNs += measurement.totalCpu;
        installedUsage->peak = std::max<uint64_t>(installedUsage->peak, slot.limits->memory->peakUsedBytes.load());
        installedUsage->memoryMiB = slot.limits->memoryMiB;
        ++installedUsage->completed;
        return;
      }
    }
    writeLimitRow("completed", identity, measurement.totalCpu, slot.limits->cpuMs,
        slot.limits->memoryMiB, slot.limits->memory->peakUsedBytes.load());
  }
  struct Scope {
    Scope(RequestLimits &owner, IoContext &context, v8::Isolate *isolate)
        : owner(owner),
          context(context),
          slot(owner.slot),
          measurement(owner.measurement),
          isolate(isolate),
          start(nowNs()),
          cpu(nowNs(CLOCK_THREAD_CPUTIME_ID)),
          fatal(slot.resetDurableRoot ? nullptr : isolate, owner.identity),
          execution(isolate,
              measurement.limitCause,
              slot.limits->memoryState,
              slot.limits->memory,
              slot.resetDurableRoot ? 0 : measurement.totalCpu,
              slot.limits->cpuMs,
              slot.limits->memoryMiB,
              owner.identity) {
      uint expected = 0;
      KJ_REQUIRE(slot.active.compare_exchange_strong(expected, 1), "overlapping JS entries");
      slot.maxActive.store(1);
      if (slot.homeTurn) slot.homeTurn(true);
      if (slot.resetDurableRoot) {
        owner.scope = this;
        observer.emplace(this, &contextChanged, owner.eventKey());
      }
    }
    ~Scope() noexcept(false) {
      KJ_DEFER(if (slot.homeTurn) slot.homeTurn(false));
      observer.reset();
      owner.scope = nullptr;
      uint64_t used;
      if (slot.resetDurableRoot) {
        charge(nowNs(CLOCK_THREAD_CPUTIME_ID));
        if (measurement.limitCause.load() == LimitCause::CPU) owner.failedEvent = event;
        execution.finish();
        used = nowNs(CLOCK_THREAD_CPUTIME_ID) - cpu;
      } else {
        // The checkpoint ran inside this scope. Its CPU belongs to this
        // IoContext even if one of the reactions came from another call.
        used = nowNs(CLOCK_THREAD_CPUTIME_ID) - cpu;
        execution.finish(measurement.totalCpu + used);
      }
      measurement.totalCpu += used;
      if (owner.sqlBudget && owner.sqlBudget->getCause() == SqlExecutionBudget::Cause::CPU) {
        auto expected = LimitCause::NONE;
        measurement.limitCause.compare_exchange_strong(expected, LimitCause::CPU);
      }
      owner.sqlBudget.reset();
      if (traceForTest()) {
        char row[320];
        int size = snprintf(row, sizeof(row),
            "[threaded-js] "
            "{\"tid\":%ld,\"isolate\":%llu,\"startNs\":%llu,\"endNs\":"
            "%llu,\"cpuNs\":%llu}\n",
            syscall(SYS_gettid), (unsigned long long)reinterpret_cast<uintptr_t>(isolate),
            (unsigned long long)start, (unsigned long long)nowNs(), (unsigned long long)used);
        if (size > 0) (void)!write(STDERR_FILENO, row, size);
      }
      slot.active.fetch_sub(1);
      owner.publish(context);
    }
    server::DurableCpuAccount &account() {
      return event ? event->account : turnOverhead;
    }
    void charge(uint64_t now) {
      auto &charged = account();
      charged.charge(segmentStart, now);
      const auto maximum = uint64_t(slot.limits->cpuMs) * 1000000;
      if ((maximum != 0 && !(event && event->sqlDeadline) && charged.remaining(maximum) == 0) ||
          (owner.sqlBudget && owner.sqlBudget->getCause() == SqlExecutionBudget::Cause::CPU)) {
        auto expected = LimitCause::NONE;
        measurement.limitCause.compare_exchange_strong(expected, LimitCause::CPU);
      }
      segmentStart = now;
      owner.sqlBudget.reset();
    }
    static void contextChanged(void *ptr, v8::Isolate *isolate, bool useFrame) noexcept {
      auto &self = *static_cast<Scope *>(ptr);
      if (self.isolate != isolate || self.measurement.limitCause.load() != LimitCause::NONE) return;
      // This also runs inside V8's promise hook. Only native bookkeeping
      // and reads of the frame's opaque token are allowed here.
      KJ_IF_SOME(exception, kj::runCatchingExceptions([&] {
        self.selectEvent(useFrame ? self.owner.eventFromFrame(isolate) : nullptr);
      })) {
        KJ_LOG(ERROR, "cannot account for durable event continuation", exception);
        self.measurement.limitCause.store(LimitCause::CPU);
        isolate->TerminateExecution();
      }
    }
    void selectEvent(std::shared_ptr<DurableEventCpu> next) {
      if (event == next) return;
      const auto now = nowNs(CLOCK_THREAD_CPUTIME_ID);
      charge(now);
      if (measurement.limitCause.load() == LimitCause::CPU) {
        isolate->TerminateExecution();
        return;
      }
      const auto used = (next ? next->account : turnOverhead).consumed();
      if (execution.registered &&
          !CpuWatchdog::instance().switchAccount(
              execution.entry, now, used, next ? next->identity : owner.identity,
              next && next->sqlDeadline)) {
        return;
      }
      execution.oom.identity = next ? next->identity : owner.identity;
      event = std::move(next);
    }
    RequestLimits &owner;
    IoContext &context;
    Slot &slot;
    Measurement &measurement;
    v8::Isolate *isolate;
    uint64_t start, cpu;
    FatalInvocation fatal;
    CpuExecution execution;
    uint64_t segmentStart = cpu;
    server::DurableCpuAccount turnOverhead;
    std::shared_ptr<DurableEventCpu> event;
    std::optional<jsg::AsyncContextFrame::ChangeObserver> observer;
  };
  kj::Own<void> enterJs(jsg::Lock &js, IoContext &context) override {
    requireLimitsNotExceeded();
    // runImpl synchronizes before waiting for the isolate; sample again after
    // that wait, while its lock is held and before this turn enters JavaScript.
    timer.syncTime();
    auto scope = kj::heap<Scope>(*this, context, js.v8Isolate);
#ifdef COWORKERD_FATAL_TEST_BUILD
    if (!slot.resetDurableRoot) injectSyntheticCrash(slot.workerId.c_str());
#endif
    return scope;
  }
  void topUpActor() override {}
  kj::Own<void> enterActorEvent(jsg::Lock &js, IoContext::IncomingRequest &request) override {
    if (!slot.resetDurableRoot) return {};
    auto *observer = dynamic_cast<DurableEventObserver *>(&request.getMetrics());
    KJ_REQUIRE(observer != nullptr, "durable event has no CPU account");
    auto &event = observer->cpu;
    if (event->request == kj::none) event->request = request.addWeak();
    auto token = jsg::wrapOpaque(js.v8Context(), EventToken{eventOwner, event});
    return kj::heap<jsg::AsyncContextFrame::StorageScope>(js, eventKey().addRef(), js.v8Ref(token));
  }
  kj::Maybe<IoContext::IncomingRequest &> getActorEventRequest() override {
    if (scope == nullptr || !scope->event) return kj::none;
    KJ_IF_SOME(request, scope->event->request) { return request.tryGet(); }
    return kj::none;
  }
  struct EventToken {
    const std::weak_ptr<int> owner;
    const std::shared_ptr<DurableEventCpu> event;
  };
  static const kj::Arc<jsg::AsyncContextFrame::StorageKey> &eventKey() {
    static const auto key = kj::arc<jsg::AsyncContextFrame::StorageKey>();
    return key;
  }
  std::shared_ptr<DurableEventCpu> eventFromFrame(v8::Isolate *isolate) {
    v8::HandleScope handles(isolate);
    KJ_IF_SOME(frame, jsg::AsyncContextFrame::current(isolate)) {
      KJ_IF_SOME(value, frame.get(*eventKey())) {
        auto handle = value.getHandle(jsg::Lock::from(isolate));
        if (handle->IsUndefined()) return nullptr;
        const auto &token = jsg::unwrapOpaqueRef<EventToken>(isolate, handle);
        if (token.owner.lock() == eventOwner) return token.event;
      }
    }
    return nullptr;
  }
  std::shared_ptr<SqlExecutionBudget> getSqlExecutionBudget() override {
    if (!scope) return {};
    if (scope->event && scope->event->sqlDeadline) return scope->event->sqlDeadline;
    if (slot.limits->cpuMs == 0) return {};
    if (!sqlBudget) {
      const uint64_t maximum = uint64_t(slot.limits->cpuMs) * 1000000;
      const auto left = scope->account().remaining(maximum);
      sqlBudget = std::make_shared<SqlExecutionBudget>(maximum, scope->segmentStart + left);
    }
    return sqlBudget;
  }
  void newSubrequest(bool) override {}
  void newKvRequest(KvOpType) override {
    unsupported("kv");
  }
  void newAnalyticsEngineRequest() override {
    unsupported("analytics");
  }
  kj::Promise<void> limitDrain() override {
    // This invocation keeps its CPU and heap limits while draining. A live
    // request may end the drain sooner than the per-invocation ceiling. That
    // ceiling starts once the response body finishes or the client disconnects
    // KJ's timer does not advance while JavaScript runs, so
    // take the deadline from the monotonic clock (or the timer if it is ahead).
    if (drainLimitDisabledForTest()) return kj::NEVER_DONE;
    auto deadline = [this]() {
      return timer.timer.atTime(kj::max(kj::systemPreciseMonotonicClock().now(), timer.timer.now()) + WAIT_UNTIL_LIMIT);
    };
    kj::Promise<void> wait = nullptr;
    KJ_IF_SOME(open, measurement.openResponse) {
      wait = open.whenEnded().then(kj::mv(deadline));
    } else {
      wait = deadline();
    }
    KJ_IF_SOME(ended, measurement.requestLeaseEnded) {
      return kj::mv(wait).exclusiveJoin(ended());
    }
    return wait;
  }
  kj::Promise<void> limitScheduled() override {
    return kj::NEVER_DONE;
  }
  kj::Duration getAlarmLimit() override {
    return coworkerdAlarmLimit();
  }
  size_t getBufferingLimit() override {
    return 1 << 20;
  }
  LimitCause cause() {
    return slot.limits->memoryState->load() == LimitCause::MEMORY ? LimitCause::MEMORY
                                                                  : measurement.limitCause.load();
  }
  void publish(IoContext &context) {
    auto value = cause();
    if (value == LimitCause::NONE || published != LimitCause::NONE) return;
    published = value;
    writeLimitRow(value == LimitCause::MEMORY     ? "memory-terminated"
            : value == LimitCause::PROCESS_MEMORY ? "process-memory-pressure"
                                                  : "terminated",
        failedEvent ? failedEvent->identity : identity,
        failedEvent ? failedEvent->account.consumed() : measurement.totalCpu, slot.limits->cpuMs,
        slot.limits->memoryMiB, slot.limits->memory->peakUsedBytes.load());
    KJ_IF_SOME(watch, limitWatch) {
      if (watch.pair.fulfiller->isWaiting()) watch.pair.fulfiller->reject(limitException(value));
    }
    if (value == LimitCause::CPU && slot.resetDurableRoot) {
      KJ_IF_SOME(actor, context.getActor()) {
        slot.resetDurableRoot(actor);
      }
    }
    context.abort(limitException(value));
  }
  kj::Maybe<EventOutcome> getLimitsExceeded() override {
    auto value = cause();
    if (value == LimitCause::NONE) return kj::none;
    if (value == LimitCause::PROCESS_MEMORY) return EventOutcome::EXCEPTION;
    return value == LimitCause::MEMORY ? EventOutcome::EXCEEDED_MEMORY : EventOutcome::EXCEEDED_CPU;
  }
  bool abortsContextOnLimitsExceeded() const override {
    return !slot.resetDurableRoot;
  }
  kj::Promise<void> onLimitsExceeded() override {
    // An explicit subscriber must see the first published failure even if it arrives
    // after abort() and the current limit cause has changed in the meantime.
    if (limitWatch == kj::none) {
      if (published != LimitCause::NONE) return limitException(published);
      limitWatch.emplace();
    }
    return KJ_ASSERT_NONNULL(limitWatch).branches.addBranch();
  }
  void setCpuLimitNearlyExceededCallback(kj::Function<void()>) override {}
  void requireLimitsNotExceeded() override {
    if (cause() != LimitCause::NONE) kj::throwFatalException(limitException(cause()));
  }
  void reportMetrics(RequestObserver &) override {}
  kj::Duration consumeTimeElapsedForPeriodicLogging() override {
    return 0 * kj::SECONDS;
  }
  size_t getSqliteMemoryUsage() const override {
    // Report the copy's committed SQLite heap reservation.
    return slot.reservation->sqliteMemoryCharge();
  }
  Slot &slot;
  Measurement &measurement;
  Timer &timer;
  kj::String identity;
  struct LimitWatch {
    kj::PromiseFulfillerPair<void> pair = kj::newPromiseAndFulfiller<void>();
    kj::ForkedPromise<void> branches = pair.promise.fork();
  };
  kj::Maybe<LimitWatch> limitWatch;
  LimitCause published = LimitCause::NONE;
  // The weak token distinguishes actor contexts even if an old frame is restored later.
  std::shared_ptr<int> eventOwner = slot.resetDurableRoot ? std::make_shared<int>() : nullptr;
  std::shared_ptr<DurableEventCpu> failedEvent;
  Scope *scope = nullptr;
  std::shared_ptr<SqlExecutionBudget> sqlBudget;
};

kj::StringPtr executionIdentity(kj::StringPtr fallback) {
  if (IoContext::hasCurrent()) {
    return static_cast<RequestLimits &>(IoContext::current().getLimitEnforcer()).identity;
  }
  return fallback;
}

// Whom a fatal error belongs to while `owner`'s isolate runs a startup, logging or dynamic import
// entry, from the facts at entry: none in durable roles, or on an isolate other than the Worker's
// own; else the enclosing scope of this isolate (the load, or the call); else the call of the
// current I/O context when that call runs this Worker (`callOwner`); else the Worker's load
// identity, since the isolate runs only that Worker's code. The node attributes a record only to
// a dispatch of the named invocation in the same process generation.
kj::Maybe<kj::StringPtr> entryFatalIdentity(const IsolateLimits &owner,
    v8::Isolate *entered,
    kj::Maybe<kj::StringPtr> enclosing,
    const IsolateLimits *callOwner,
    kj::StringPtr callIdentity) {
  if (owner.durableEvents) return kj::none;
  if (owner.isolate != nullptr && owner.isolate != entered) return kj::none;
  KJ_IF_SOME(identity, enclosing) return identity;
  if (callOwner == &owner) return callIdentity;
  return owner.identity.asPtr();
}

kj::Maybe<kj::StringPtr> scopedExecutionIdentity(const IsolateLimits &owner, v8::Isolate *isolate) {
  kj::Maybe<kj::StringPtr> enclosing;
  if (const auto *scope = FatalInvocation::forIsolate(isolate)) enclosing = scope->getIdentity();
  const IsolateLimits *callOwner = nullptr;
  kj::StringPtr callIdentity;
  KJ_IF_SOME(context, IoContext::tryCurrent()) {
    if (auto *request = dynamic_cast<RequestLimits *>(&context.getLimitEnforcer())) {
      callOwner = request->slot.limits;
      callIdentity = request->identity;
    }
  }
  return entryFatalIdentity(owner, isolate, enclosing, callOwner, callIdentity);
}

void noteUnsupported(kj::StringPtr feature) {
  if (IoContext::hasCurrent()) {
    auto &limits = static_cast<RequestLimits &>(IoContext::current().getLimitEnforcer());
    limits.measurement.unsupportedFeature = kj::str(feature);
  }
}

struct Errors final: kj::TaskSet::ErrorHandler {
  void taskFailed(kj::Exception &&error) override {
    KJ_LOG(ERROR, "threaded background task failed");
  }
};

enum class BackgroundLifetime { REQUEST, ACTOR };

// Ordinary waitUntil work has a bounded drain. Actor drains instead end when
// their work finishes, another event takes over, or the actor shuts down.
kj::Promise<void> settleBackground(kj::Timer &timer,
    kj::TaskSet &tasks,
    kj::TimePoint liveNow = kj::systemPreciseMonotonicClock().now(),
    BackgroundLifetime lifetime = BackgroundLifetime::REQUEST) {
  if (lifetime == BackgroundLifetime::ACTOR) return tasks.onEmpty();
  return timer.timeoutAt(threaded::deadlineAfter(BACKGROUND_BACKSTOP, liveNow), tasks.onEmpty())
      .catch_([&tasks](kj::Exception &&) { tasks.clear(); });
}

struct DurableAttemptScope;

enum class SocketParkResult { REFUSED, PARKED, UNKNOWN };

const char *durableLifecycleTestDirectory() {
  static const auto directory = getenv("COWORKERD_DO_TEST_LIFECYCLE_DIR");
  return directory;
}

uint32_t readDurableLifecycleSetting(kj::StringPtr name) {
  const auto *directory = durableLifecycleTestDirectory();
  if (directory == nullptr) return 0;
  auto path = kj::str(directory, "/", name);
  int fd = open(path.cStr(), O_RDONLY | O_CLOEXEC | O_NONBLOCK);
  if (fd < 0) return 0;
  KJ_DEFER(close(fd));
  char bytes[16];
  auto size = read(fd, bytes, sizeof(bytes));
  if (size <= 0) return 0;
  uint32_t value = 0;
  auto parsed = std::from_chars(bytes, bytes + size, value);
  return parsed.ec == std::errc() ? value : 0;
}

bool consumeDurableLifecycleRequest(kj::StringPtr name, std::atomic<uint32_t>& lastRefusal) {
  const auto request = readDurableLifecycleSetting(name);
  auto last = lastRefusal.load();
  // A fixture request is consumed once, even when several homes open concurrently.
  while (request > last) {
    if (lastRefusal.compare_exchange_weak(last, request)) return true;
  }
  return false;
}

bool refuseCopyReservationForTest() {
  static std::atomic<uint32_t> lastRefusal = 0;
  return consumeDurableLifecycleRequest("copy-reservation-refusal", lastRefusal);
}

bool refuseDurableWalOpenForTest() {
  static std::atomic<uint32_t> lastRefusal = 0;
  return consumeDurableLifecycleRequest("wal-open-refusal", lastRefusal);
}

server::DurableIdleLifecycle::Time durableIdleNow() {
  auto now = server::DurableAdmission::Clock::now();
  const auto offset = readDurableLifecycleSetting("idle-offset-ms");
  if (offset <= 86'400'000) now += std::chrono::milliseconds(offset);
  return now;
}

struct DurableTreeContext;
void trimIdleObjectSqlite(DurableTreeContext &tree);
bool hasDurableWalRegistrations(const DurableTreeContext& tree);
class DurableActorHooks;

struct ExecutionEndpoint {
  uint64_t nodeOwner;
  std::string nodeIncarnation;
  uint64_t processGeneration;
  uint64_t owner;
  uint64_t ownerIncarnation;
  uint64_t sessionIncarnation;

  bool operator==(const ExecutionEndpoint&) const = default;

  static ExecutionEndpoint read(threaded::rpc::NativeExecutionEndpoint::Reader value) {
    return {value.getNodeOwner(), value.getNodeIncarnation().cStr(), value.getProcessGeneration(),
      value.getExecutionOwner(), value.getExecutionIncarnation(), value.getSessionIncarnation()};
  }

  void write(threaded::rpc::NativeExecutionEndpoint::Builder value) const {
    value.setNodeOwner(nodeOwner);
    value.setNodeIncarnation(nodeIncarnation.c_str());
    value.setProcessGeneration(processGeneration);
    value.setExecutionOwner(owner);
    value.setExecutionIncarnation(ownerIncarnation);
    value.setSessionIncarnation(sessionIncarnation);
  }
};

class NativeSqlCancellations {
public:
  using Signal = std::shared_ptr<std::atomic<bool>>;

  Signal track(uint64_t ticket, threaded::rpc::NativeExecutionAttempt::Reader attempt) {
    KJ_REQUIRE(ticket != 0, "shared SQL requires a generation budget ticket");
    auto signal = std::make_shared<std::atomic<bool>>(false);
    std::lock_guard lock(mutex);
    KJ_REQUIRE(active.emplace(ticket, Entry{ExecutionEndpoint::read(attempt.getEndpoint()),
        attempt.getInvocationId().cStr(), attempt.getSequence(), signal}).second,
        "duplicate shared SQL budget ticket");
    return signal;
  }

  void forget(uint64_t ticket, const Signal& signal) {
    if (!signal) return;
    std::lock_guard lock(mutex);
    auto at = active.find(ticket);
    if (at != active.end() && at->second.signal == signal) active.erase(at);
  }

  bool cancel(threaded::rpc::NativeSqlCancel::Reader command) {
    const auto attempt = command.getAttempt();
    std::lock_guard lock(mutex);
    auto at = active.find(command.getBudgetTicket());
    if (at == active.end() || at->second.endpoint != ExecutionEndpoint::read(attempt.getEndpoint()) ||
        at->second.sequence != attempt.getSequence() || at->second.invocationId != attempt.getInvocationId().cStr())
      return false;
    at->second.signal->store(true, std::memory_order_release);
    return true;
  }

private:
  struct Entry {
    ExecutionEndpoint endpoint;
    std::string invocationId;
    uint64_t sequence;
    Signal signal;
  };
  std::mutex mutex;
  std::map<uint64_t, Entry> active;
};

class NativeExecutionControls {
public:
  bool receive(int parent, NativeSqlCancellations& sql, kj::FunctionParam<void()> startDrain,
      kj::FunctionParam<void(kj::StringPtr)> tenantGone) {
    // Limit each turn while preserving partial reads. The parent socket is
    // level-triggered, so complete commands still queued get another turn.
    for (unsigned commands = 0; commands < 8;) {
      const bool readingLength = length == 0;
      char* buffer = readingLength ? reinterpret_cast<char*>(&lengthBuffer)
                                   : reinterpret_cast<char*>(payload.data());
      const size_t size = readingLength ? sizeof(lengthBuffer) : length;
      const auto n = recv(parent, buffer + used, size - used, MSG_DONTWAIT);
      if (n < 0 && errno == EINTR) continue;
      if (n < 0 && (errno == EAGAIN || errno == EWOULDBLOCK)) return true;
      if (n <= 0) return false;
      used += n;
      if (used != size) continue;
      used = 0;
      if (readingLength) {
        if (lengthBuffer == threaded::rpc::NATIVE_TENANT_GONE_CONTROL && !tenantNext) {
          tenantNext = true;
          continue;
        }
        if (lengthBuffer == threaded::rpc::NATIVE_EXECUTION_DRAIN_CONTROL && !tenantNext) {
          startDrain();
          ++commands;
          continue;
        }
        if (lengthBuffer == 0 || lengthBuffer > sizeof(payload) || lengthBuffer % sizeof(capnp::word) != 0)
          return false;
        length = lengthBuffer;
      } else {
        auto error = kj::runCatchingExceptions([&] {
          capnp::ReaderOptions bounds;
          bounds.traversalLimitInWords = payload.size();
          bounds.nestingLimit = 8;
          capnp::FlatArrayMessageReader message(kj::arrayPtr(payload.data(), length / sizeof(capnp::word)), bounds);
          if (tenantNext) tenantGone(message.getRoot<threaded::rpc::NativeTenantGone>().getTenant());
          else sql.cancel(message.getRoot<threaded::rpc::NativeSqlCancel>());
        });
        if (error != kj::none) return false;
        tenantNext = false;
        length = 0;
        ++commands;
      }
    }
    return true;
  }

private:
  uint64_t lengthBuffer = 0;
  size_t length = 0;
  size_t used = 0;
  // The prefix of one was read: the next message names a deleted tenant.
  bool tenantNext = false;
  std::array<capnp::word, 64> payload;
};

struct ExecutionTransportCredit {
  explicit ExecutionTransportCredit(kj::Function<void()> release): release(kj::mv(release)) {}
  ~ExecutionTransportCredit() noexcept(false) {
    if (held) release();
  }
  kj::Function<void()> release;
  bool held = false;
};

struct DurableRegistrationHandoff {
  enum class Action { STAGE, PUBLISH, ABANDON };
  enum class Result { STAGED, PLACED, UNAVAILABLE };
  explicit DurableRegistrationHandoff(kj::Function<Result(Action, uint64_t)> update): update(kj::mv(update)) {}

  ~DurableRegistrationHandoff() noexcept(false) {
    if (armed) finish(false);
  }

  Result stage(uint64_t peer) {
    KJ_ASSERT(armed && session == 0 && peer != 0);
    auto result = update(Action::STAGE, peer);
    if (result == Result::STAGED) session = peer;
    else armed = false;
    return result;
  }

  void finish(bool sent) {
    KJ_ASSERT(armed && (!sent || session != 0));
    armed = false;
    update(sent ? Action::PUBLISH : Action::ABANDON, session);
  }

  kj::Function<Result(Action, uint64_t)> update;
  uint64_t databaseBinding = 0;
  uint64_t session = 0;
  bool armed = false;
};

struct IncomingExecutionSocket {
  kj::Own<ExecutionTransportCredit> credit;
  kj::AutoCloseFd socket;
  ExecutionEndpoint endpoint;
  bool reuseRegisteredSession = false;
  kj::Own<ExecutionTransportCredit> firstOrdinaryOpen;
  kj::Own<DurableRegistrationHandoff> durableRegistration;
  uint64_t residentHttp = 0;
};

using RegistrationUnavailableCause = threaded::rpc::NativeRegistrationUnavailableCause;

struct PendingOrdinaryRegistration {
  enum class Wait { JOIN, STARTUP };
  std::string route;
  kj::Own<ExecutionTransportCredit> credit;
  kj::AutoCloseFd socket;
  Wait wait;
};

struct InstalledPlan;
struct ExecutionAbort;
struct ExecutionPeer {
  // Owned by this one authenticated session. A second stream can attach only
  // to this exact endpoint and installed instance on the same event loop.
  std::shared_ptr<InstalledPlan> httpPlan;
  std::shared_ptr<ExecutionAbort> httpLifetime;
  bool httpConnected = false;
  explicit ExecutionPeer(const ExecutionEndpoint& endpoint)
      : endpoint(endpoint), published(publication.promise.fork()) {}

  void settlePublication(bool value) {
    if (publication.fulfiller->isWaiting()) publication.fulfiller->fulfill(kj::mv(value));
  }

  uint64_t databaseBindingToClaim() const {
    const auto staging = databaseHints.empty() ? 0 : databaseHints.rbegin()->first;
    const auto binding = std::max(staging, publishedDatabaseBinding);
    return binding > claimedDatabaseBinding ? binding : 0;
  }

  void finishDatabaseHint(uint64_t binding, bool sent) {
    auto hint = databaseHints.find(binding);
    KJ_ASSERT(hint != databaseHints.end());
    if (--hint->second == 0) databaseHints.erase(hint);
    if (sent && binding > claimedDatabaseBinding)
      publishedDatabaseBinding = std::max(publishedDatabaseBinding, binding);
  }

  ExecutionEndpoint endpoint;
  // Ends every call of this session as a disconnect of its socket does.
  std::function<void()> endCalls;
  // Pending publications are visible to Open before either socket can
  // deliver a hint. Completing an older write cannot restore a claimed binding.
  std::map<uint64_t, uint32_t> databaseHints;
  uint64_t publishedDatabaseBinding = 0;
  uint64_t claimedDatabaseBinding = 0;
  kj::PromiseFulfillerPair<bool> publication = kj::newPromiseAndFulfiller<bool>();
  kj::ForkedPromise<bool> published;
};

struct BindingChannel;

struct ThreadState {
  kj::AsyncIoContext io = kj::setupAsyncIo();
  Entropy entropy;
  capnp::ByteStreamFactory bytes;
  kj::HttpHeaderTable::Builder headerBuilder;
  kj::HttpHeaderId egressSource = headerBuilder.add("x-coworkerd-egress-source");
  kj::HttpHeaderId egressError = headerBuilder.add("x-coworkerd-egress-error");
  ThreadContext::HeaderIdBundle ids{headerBuilder};
  kj::HttpHeaderId placementCallId = headerBuilder.add("x-placement-call-id");
  capnp::HttpOverCapnpFactory http{bytes,
    capnp::HttpOverCapnpFactory::HeaderIdBundle(headerBuilder),
    capnp::HttpOverCapnpFactory::LEVEL_2};
  kj::Own<kj::HttpHeaderTable> headers = headerBuilder.build();
  ThreadContext context{io.provider->getTimer(), entropy, ids, http, bytes};
  Timer timer{io.provider->getTimer()};
  Errors errors;
  // Set on stateless owners. The directory owns both the key and the resident
  // reference until this loop exits and its native thread is joined.
  std::string_view ordinaryCopy;
  std::shared_ptr<Slot>* ordinaryResident = nullptr;
  std::atomic<bool>* ordinaryLoaded = nullptr;
  kj::Maybe<kj::ForkedPromise<void>> ownerDrain;
  bool ownerDraining = false;
  // Local to this resident copy's event loop. The key comes from the trusted,
  // fixed binding address table, never from an application's request.
  std::map<std::string, std::shared_ptr<BindingChannel>, std::less<>> bindingChannels;
  kj::Maybe<kj::Function<void(uint64_t)>> publishOrdinaryWorker;
#ifdef COWORKERD_ORDINARY_TEST_BUILD
  kj::Maybe<CompilerAllocation::TestPoint> refuseCompilerArenaForTest;
#endif
  kj::Maybe<kj::ForkedPromise<void>> decisionBusy;
  kj::AutoCloseFd decisionSpare{open("/dev/null", O_RDONLY | O_CLOEXEC)};
  uint64_t durableHome = 0;
  std::map<std::pair<uint64_t, std::string>, ExecutionPeer> executionPeers;
  // Shippers and SQLite's deferred close callbacks borrow this channel. Keep it alive
  // until the home has canceled its tasks and destroyed its actors and isolate copy.
  kj::Own<server::ThreadedWalLog::HomeChannel> wal;
  std::shared_ptr<Slot> durableSlot;
  // The cold load in flight on this home. Its waiters all want its definition, and it
  // ends with the last of them, so a canceled load is never left for a later tree.
  struct DurableLoad {
    std::string definition;
    kj::ForkedPromise<std::shared_ptr<Slot>> promise;
    uint waiters = 0;
    bool settled = false;
  };
  std::optional<DurableLoad> durableLoad;
  struct WalPreparation {
    explicit WalPreparation(kj::Promise<server::ThreadedWalLog::PreparedOpen> task)
        : ready(task.fork()) {}
    kj::ForkedPromise<server::ThreadedWalLog::PreparedOpen> ready;
  };
  struct SocketAdoption {
    explicit SocketAdoption(kj::Promise<void> promise): ready(promise.fork()) {}
    kj::ForkedPromise<void> ready;
  };
  std::map<uint64_t, std::weak_ptr<WalPreparation>> preparingWal;
  std::map<uint64_t, std::map<uint64_t, std::weak_ptr<DurableAttemptScope>>> durableAttempts;
  struct DurableAvailability {
    DurableAvailability(): ready(notification.promise.fork()) {}
    kj::PromiseFulfillerPair<bool> notification = kj::newPromiseAndFulfiller<bool>();
    kj::ForkedPromise<bool> ready;
  };
  std::optional<DurableAvailability> durableCopyAvailability;
  // A closing tree may disappear before its open can reenter admission.
  size_t durableReopenWaiters = 0;
  struct DurableRoot {
    kj::Own<Worker::Actor> actor;
    // Owned by actor. Adoption finishes before the first event constructs the JS instance.
    threaded::ObjectIdFactory::Id* instanceId = nullptr;
    std::shared_ptr<DurableTreeContext> tree;
    DurableActorHooks *hooks;
    std::shared_ptr<server::DurableIdleLifecycle> idle;
    std::function<bool(bool)> facetsBusy;
    std::function<bool()> facetHasOrdinaryWebSocket;
    std::function<void(const kj::Exception *)> stopFacets;
    std::function<uint64_t()> rootOpenId;
    bool requestWalClose(uint64_t openId);
    std::function<void(kj::StringPtr)> notifyReset;
    std::map<uint64_t, std::weak_ptr<DurableAttemptScope>> sockets;
    bool resetting = false;
    bool closeRequested = false;
    bool idleClosing = false;
    bool cancelExpiredWork = false;
    bool admissionClosing = false;
    std::optional<server::DurableIdleLifecycle::Time> sqliteTrimmedForIdleSince;
    std::shared_ptr<class DurableNodeSockets> nodeSockets;
    kj::Function<bool()> hasLocalSockets;
    kj::Function<kj::Promise<SocketParkResult>()> parkSockets;
    kj::Maybe<kj::Promise<void>> parking;
    kj::Maybe<bool> parked;
    std::shared_ptr<SocketAdoption> adopting;
    bool socketsRestored = false;
    kj::Maybe<kj::Promise<void>> broken;
    std::optional<DurableAvailability> availability;
  };
  std::map<Worker::Actor *, uint64_t> durableActorTrees;
  std::map<uint64_t, DurableRoot> durableRoots;
  bool retiredActors = false;
  // A retired actor can still have a reference held by a settling facet or task.
  struct AdmissionWalClose {
    std::shared_ptr<DurableTreeContext> context;
    server::DurableAdmission::Time deadline;
  };
  std::map<uint64_t, AdmissionWalClose> admissionWalClosing;
  struct PendingLogFlush;
  using LogFlushQueue = std::list<kj::Own<PendingLogFlush>>;
  struct PendingLogFlush: kj::Refcounted {
    virtual kj::Promise<bool> flushOneBatch() = 0;
    virtual bool failInFlight() = 0;
    virtual void cancelAll() = 0;
    virtual void onRequeue(LogFlushQueue::iterator) = 0;
  };
  bool stopping = false;
  std::atomic<uint32_t>* ownerPendingLogFlushes = nullptr;
  LogFlushQueue pendingLogFlushes;
  bool logFlushRunning = false;
  // Share one notification for a busy period. Canceling a branch unlinks it immediately.
  struct LogFlushIdle {
    kj::PromiseFulfillerPair<void> signal = kj::newPromiseAndFulfiller<void>();
    kj::ForkedPromise<void> ready = signal.promise.fork();
  };
  std::optional<LogFlushIdle> logFlushIdle;
  kj::TaskSet tasks{errors};

  bool hasPendingLogFlushes() const {
    return logFlushRunning || !pendingLogFlushes.empty();
  }

  bool hasLogFlushWaiters() {
    return logFlushIdle && logFlushIdle->ready.hasBranches();
  }

  kj::Promise<void> whenLogFlushesIdle() {
    if (!hasPendingLogFlushes()) return kj::READY_NOW;
    if (!logFlushIdle) logFlushIdle.emplace();
    return logFlushIdle->ready.addBranch();
  }

  void notifyLogFlushesIdle() {
    if (hasLogFlushWaiters()) logFlushIdle->signal.fulfiller->fulfill();
    logFlushIdle.reset();
  }

  void cancelPendingLogFlushes() {
    while (!pendingLogFlushes.empty()) {
      auto entry = std::move(pendingLogFlushes.front());
      pendingLogFlushes.pop_front();
      entry->cancelAll();
    }
  }

  void enqueueLogFlush(kj::Own<PendingLogFlush> entry) {
    KJ_ASSERT(!stopping);
    pendingLogFlushes.push_back(std::move(entry));
    if (!logFlushRunning) {
      logFlushRunning = true;
      tasks.add(kj::evalLater([this]() { return pumpLogFlushes(); }));
    }
  }

  kj::Promise<void> pumpLogFlushes() {
    KJ_DEFER({
      logFlushRunning = false;
      if (stopping) cancelPendingLogFlushes();
      if (!hasPendingLogFlushes()) notifyLogFlushesIdle();
    });
    while (!pendingLogFlushes.empty()) {
      auto entry = std::move(pendingLogFlushes.front());
      pendingLogFlushes.pop_front();
      bool settled = false;
      KJ_DEFER({
        if (!settled) entry->cancelAll();
      });
      bool hasMore = false;
      try {
        hasMore = co_await entry->flushOneBatch();
        settled = true;
      } catch (const kj::Exception&) {
        if (stopping) {
          entry->cancelAll();
        } else {
          hasMore = entry->failInFlight();
        }
        settled = true;
      }
      if (hasMore) {
        if (stopping) {
          entry->cancelAll();
        } else {
          // Arm expiry only after the batch has a stable position behind its neighbors.
          auto pos = pendingLogFlushes.insert(pendingLogFlushes.end(), std::move(entry));
          (*pos)->onRequeue(pos);
        }
      }
    }
  }

  ~ThreadState() noexcept(false) {
    // Cancel sessions while the roots and indexes are live. Dropping the roots can enqueue
    // drains from their facet sessions, so cancel those before destroying the task set.
    stopping = true;
    KJ_DEFER({
      durableRoots.clear();
      tasks.clear();
      cancelPendingLogFlushes();
      logFlushRunning = false;
      notifyLogFlushesIdle();
    });
    tasks.clear();
    cancelPendingLogFlushes();
  }
};

Frankenvalue readNativeProps(ThreadState &state, rpc::Frankenvalue::Reader value);

using Json = capnp::JsonValue;
Json::Reader field(Json::Reader value, kj::StringPtr name) {
  if (value.isObject())
    for (auto member: value.getObject()) {
      if (member.getName() == name) return member.getValue();
    }
  return {};
}
kj::String text(Json::Reader value, kj::StringPtr name) {
  auto item = field(value, name);
  KJ_REQUIRE(item.isString(), "missing descriptor field", name);
  return kj::str(item.getString());
}
std::string str(Json::Reader value, kj::StringPtr name) {
  return text(value, name).cStr();
}
bool flag(Json::Reader value, kj::StringPtr name) {
  auto item = field(value, name);
  return item.isBoolean() && item.getBoolean();
}
kj::String encode(Json::Reader value) {
  return capnp::JsonCodec().encodeRaw(value);
}
Json::Reader decodeJson(kj::StringPtr input, capnp::MessageBuilder& arena) {
  auto root = arena.initRoot<Json>();
  capnp::JsonCodec().decodeRaw(input.asArray(), root);
  return root.asReader();
}

struct JsonDoc {
  kj::String original;
  capnp::MallocMessageBuilder arena;
  JsonDoc(kj::StringPtr input, Json::Reader base): original(kj::str(input)) { arena.setRoot(base); }
  explicit JsonDoc(kj::StringPtr input): original(kj::str(input)) {
    decodeJson(input, arena);
  }
  Json::Reader get() {
    return arena.getRoot<Json>();
  }
};

// Node owners are routing indices, not invocation authority. Index zero is CONTROL.
class BindingAddresses {
 public:
  BindingAddresses(const char* single, const char* multiple) {
    if (multiple == nullptr) {
      addresses = kj::heapArray<kj::String>(1);
      addresses[0] = kj::str(single == nullptr ? "" : single);
      return;
    }
    KJ_REQUIRE(strlen(multiple) <= 64 * 1024, "binding address list exceeds 64 KiB");
    JsonDoc document(multiple);
    auto list = document.get();
    KJ_REQUIRE(list.isArray() && list.getArray().size() > 0,
        "binding addresses must be a nonempty JSON array");
    addresses = kj::heapArray<kj::String>(list.getArray().size());
    for (auto i: kj::indices(addresses)) {
      auto value = list.getArray()[i];
      KJ_REQUIRE(value.isString() && value.getString().size() > 0 &&
              memchr(value.getString().begin(), 0, value.getString().size()) == nullptr,
          "invalid node binding address");
      addresses[i] = kj::str(value.getString());
    }
  }

  kj::StringPtr forOwner(uint64_t owner) const {
    if (addresses.size() == 1) return addresses[0];
    KJ_REQUIRE(owner < addresses.size(), "node owner has no binding address", owner);
    return addresses[owner];
  }

 private:
  kj::Array<kj::String> addresses;
};

constexpr auto DATABASE_SQL_WALL_LIMIT = 30 * kj::SECONDS;

struct DurableRoute {
  server::DurableAdmission::Key key;
  server::DurableAdmission::Open open;
  std::string invocation;
  std::string uniqueKey, storageId;

  bool operator==(const DurableRoute &) const = default;
};

struct DurableIncoming {
  kj::AutoCloseFd socket;
  DurableRoute route;
  server::DurableAdmission::Ticket ticket;
  server::DurableAdmission::Time deadline;
};

uint64_t boundedDurableSetting(const char *name, uint64_t fallback, uint64_t maximum) {
  const auto value = configuredCount(name, fallback);
  KJ_REQUIRE(value > 0 && value <= maximum, "invalid durable test setting", name);
  return value;
}

uint64_t durableNumber(std::string_view encoded) {
  uint64_t number;
  auto [end, error] = std::from_chars(encoded.data(), encoded.data() + encoded.size(), number);
  KJ_REQUIRE(error == std::errc() && end == encoded.data() + encoded.size(),
      "invalid durable routing number");
  return number;
}

uint64_t durableNumber(Json::Reader value, kj::StringPtr name) {
  auto encoded = text(value, name);
  return durableNumber(std::string_view(encoded.begin(), encoded.size()));
}

DurableRoute readDurableRoute(Json::Reader value) {
  auto checkedText = [&](kj::StringPtr name, size_t maximum) {
    auto result = text(value, name);
    KJ_REQUIRE(
        result.size() > 0 && result.size() <= maximum, "invalid durable routing field", name);
    return std::string(result.begin(), result.size());
  };
  auto identifier = [&](kj::StringPtr name) {
    auto result = checkedText(name, 64);
    KJ_REQUIRE(result.size() == 64 &&
            std::all_of(result.begin(), result.end(),
                [](char c) { return (c >= '0' && c <= '9') || (c >= 'a' && c <= 'f'); }),
        "invalid durable routing identifier", name);
    return result;
  };
  return {{identifier("namespaceId"), identifier("objectId")},
    {durableNumber(value, "generation"), durableNumber(value, "dataEpoch"),
      durableNumber(value, "shardEpoch"), durableNumber(value, "openId"),
      checkedText("definition", 256), checkedText("className", 255)},
    checkedText("invocationId", 255), checkedText("uniqueKey", 100), identifier("storageId")};
}

kj::String invocationIdentity(Slot &slot, Json::Reader descriptor) {
  return kj::str("\"workerId\":", encode(field(descriptor, "workerId")),
      ",\"versionId\":", encode(field(descriptor, "versionId")),
      ",\"invocationId\":", encode(field(descriptor, "invocationId")), ",\"isolate\":\"",
      slot.isolateLabel.c_str(), "\",");
}

CompatibilityFlags::Builder compileTenantFlags(
    Slot &slot, Json::Reader descriptor, Reporter &reporter, bool productPlatform = false) {
  // Compatibility flags are tenant validation, before package decoding.
  slot.loadStage = threaded::LoadStage::EVALUATION;
  auto flags = slot.flagsArena.initRoot<CompatibilityFlags>();
  CompilerArena flagMessage{slot.flagsArena.allocation};
  auto given = field(descriptor, "compatibilityFlags");
  auto list =
      flagMessage.initRoot<capnp::List<capnp::Text>>(given.isArray() ? given.getArray().size() : 0);
  if (given.isArray()) {
    uint i = 0;
    for (auto item: given.getArray()) {
      KJ_REQUIRE(item.isString(), "invalid compatibility flag");
      if (item.getString() == "precise_timers")
        unsupported("precise_timers is disabled for tenants");
      list.set(i++, item.getString());
    }
  }
  // The product SQL class uses the same experimental SQL methods as the upstream runtime.
  const kj::StringPtr permittedPlatformFlags[] = {"experimental"};
  compileCompatibilityFlags(text(descriptor, "compatibilityDate"), list.asReader(), flags, reporter,
      false, CompatibilityDateValidation::CODE_VERSION,
      productPlatform ? kj::arrayPtr(permittedPlatformFlags, 1) : kj::ArrayPtr<const kj::StringPtr>());
  reporter.requireValid();
  if (flags.getPreciseTimers()) unsupported("precise_timers is disabled for tenants");
  return flags;
}

kj::Maybe<kj::String> sourceJsonFailure(kj::StringPtr input, IsolateLimits &limits) {
  // Run the same JSON decoder as a Worker, only after the protocol decoder
  // rejected the source response. Its temporary validation isolate belongs
  // to this load and uses its CPU, heap and process reservation.
  OomReportScope oom(limits.identity, limits.memoryMiB, limits.memory ? &limits.memory->heap : nullptr);
  auto *isolate = v8::Isolate::New(limits.group, limits.getCreateParams());
  KJ_DEFER(isolate->Dispose());
  v8::Locker locker(isolate);
  v8::Isolate::Scope entered(isolate);
  FatalInvocation fatal(limits.durableEvents ? nullptr : isolate, limits.identity);
  limits.customizeIsolate(isolate);
  v8::HandleScope handles(isolate);
  auto context = v8::Context::New(isolate);
  v8::Context::Scope inContext(context);
  std::atomic<LimitCause> cause{LimitCause::NONE};
  CpuExecution execution(isolate, cause, limits.memoryState, limits.memory, 0, limits.cpuMs,
      limits.memoryMiB, limits.identity);
  v8::TryCatch caught(isolate);
  v8::Local<v8::String> text;
  v8::Local<v8::Value> value;
  kj::Maybe<kj::String> failure = kj::none;
  if (!v8::String::NewFromUtf8(isolate, input.begin(), v8::NewStringType::kNormal, input.size())
           .ToLocal(&text) ||
      !v8::JSON::Parse(context, text).ToLocal(&value)) {
    if (limits.memoryState->load() == LimitCause::MEMORY)
      failure = kj::str("MEMORY_LIMIT_EXCEEDED");
    else if (cause.load() == LimitCause::CPU)
      failure = kj::str("CPU_LIMIT_EXCEEDED");
    else if (cause.load() == LimitCause::PROCESS_MEMORY) {
      execution.finish();
      kj::throwRecoverableException(capacityError());
    } else {
      v8::String::Utf8Value description(isolate, caught.Exception());
      if (*description) failure = kj::str(kj::StringPtr(*description, description.length()));
    }
  }
  execution.finish();
  return failure;
}

// The existing node lifecycle wire layout, with one native writer. No KJ
// object is shared with the publisher or with the node's read-only view.
class LifecycleChannel {
 public:
  static constexpr uint32_t CAPACITY = 8 << 20;
  static constexpr size_t SIZE = 64 + 2 * (16 + size_t(CAPACITY));
  LifecycleChannel() {
    auto fd = configuredCount("COWORKERD_LIFECYCLE_FD", 0);
    if (fd == 0) return;
    struct stat facts;
    KJ_REQUIRE(fd > 2 && fstat(fd, &facts) == 0 && facts.st_size >= off_t(SIZE),
        "invalid lifecycle descriptor");
    auto mapping = mmap(nullptr, mapped, PROT_READ | PROT_WRITE, MAP_SHARED, fd, 0);
    KJ_REQUIRE(mapping != MAP_FAILED, "cannot map lifecycle channel");
    close(fd);
    base = static_cast<char *>(mapping);
    KJ_REQUIRE(*reinterpret_cast<uint32_t *>(base + 8) == 0x434c5743 &&
            *reinterpret_cast<uint32_t *>(base + 12) == CAPACITY,
        "invalid lifecycle channel header");
  }
  ~LifecycleChannel() {
    if (base) munmap(base, mapped);
  }
  void publish(const std::string &json, uint64_t active, uint64_t background, uint64_t unknown,
      uint64_t observedAt = nowNs()) {
    if (!base) return;
    KJ_REQUIRE(json.size() <= CAPACITY, "lifecycle snapshot exceeds channel");
    std::lock_guard lock(writer);
    const auto previousObserved =
        __atomic_load_n(reinterpret_cast<uint64_t *>(base + 32), __ATOMIC_RELAXED);
    if (observedAt < previousObserved) return;
    auto next = __atomic_load_n(reinterpret_cast<uint64_t *>(base), __ATOMIC_ACQUIRE) + 1;
    auto buffer = base + 64 + (next % 2) * (16 + size_t(CAPACITY));
    auto sequence = reinterpret_cast<uint64_t *>(buffer);
    __atomic_store_n(sequence, next * 2 + 1, __ATOMIC_SEQ_CST);
    memcpy(buffer + 16, json.data(), json.size());
    __atomic_store_n(
        reinterpret_cast<uint32_t *>(buffer + 8), uint32_t(json.size()), __ATOMIC_RELAXED);
    __atomic_store_n(sequence, next * 2 + 2, __ATOMIC_RELEASE);
    __atomic_store_n(reinterpret_cast<uint64_t *>(base), next, __ATOMIC_RELEASE);
    auto drainSequence = reinterpret_cast<uint64_t *>(base + 24);
    auto drain = __atomic_load_n(drainSequence, __ATOMIC_RELAXED);
    __atomic_store_n(drainSequence, drain + 1, __ATOMIC_SEQ_CST);
    __atomic_store_n(reinterpret_cast<uint64_t *>(base + 32), observedAt, __ATOMIC_RELAXED);
    __atomic_store_n(reinterpret_cast<uint64_t *>(base + 40), active, __ATOMIC_RELAXED);
    __atomic_store_n(reinterpret_cast<uint64_t *>(base + 48), background, __ATOMIC_RELAXED);
    __atomic_store_n(reinterpret_cast<uint64_t *>(base + 56), unknown, __ATOMIC_RELAXED);
    __atomic_store_n(drainSequence, drain + 2, __ATOMIC_RELEASE);
  }

 private:
  static constexpr size_t mapped = SIZE;
  char *base = nullptr;
  std::mutex writer;
};
std::string digest(kj::ArrayPtr<const kj::byte> value) {
  kj::byte result[SHA256_DIGEST_LENGTH];
  SHA256(value.begin(), value.size(), result);
  return kj::encodeHex(result).cStr();
}

constexpr const char* CHANNEL_TARGET_FIELDS[] = {"workerId", "versionId", "contentHash", "definitionHash"};

capnp::Orphan<Json> ordinaryTarget(capnp::Orphanage arena, Json::Reader descriptor) {
  auto target = arena.newOrphan<Json>();
  auto entries = target.get().initObject(std::size(CHANNEL_TARGET_FIELDS));
  uint index = 0;
  for (auto name: CHANNEL_TARGET_FIELDS) {
    auto entry = entries[index++];
    entry.setName(name);
    entry.setValue(field(descriptor, name));
  }
  return target;
}

// A caller with a partial or different target must not inherit the loaded
// copy's fields. In particular contentHash is not itself a key component.
bool matchesTarget(Json::Reader input, Json::Reader target) {
  for (auto name: CHANNEL_TARGET_FIELDS) {
    auto value = field(input, name);
    auto loaded = field(target, name);
    if (!value.isString() || !loaded.isString() || value.getString() != loaded.getString()) return false;
  }
  return true;
}

std::string ordinaryRouteKey(Json::Reader descriptor) {
  auto plan = field(descriptor, "rootPlan");
  auto selection = field(descriptor, "rootSelection");
  auto fingerprint = field(plan, "versionFingerprint");
  auto identity = kj::str(
      encode(field(descriptor, "workerId")), "\n",
      encode(field(descriptor, "versionId")), "\n",
      encode(field(descriptor, "definitionHash")), "\n",
      fingerprint.isString() ? encode(fingerprint)
                             : kj::str(encode(field(descriptor, "variables")), "\n",
                                   encode(field(descriptor, "secrets"))),
      "\n", encode(field(selection, "durableObjectBindings")),
      "\n", encode(field(descriptor, "nativeNamespaces")));
  return digest(identity.asBytes());
}

bool productPlatformPlan(Json::Reader plan) {
  auto kind = field(plan, "kind");
  auto name = field(plan, "definitionName");
  return kind.isString() && kind.getString() == "platformDurable" &&
      name.isString() && name.getString() == "coworkerd:platform";
}

constexpr char PLATFORM_DATABASE_COPY_PREFIX[] = "platform-object-v1:";

bool shouldReleaseDurableCopy(uint32_t reservedTrees, bool hasResidentRoots,
    const std::string &definition, bool hasHostedRoot, bool resettingOrExpired) {
  // The catalog mints tenant fingerprints with a hexadecimal definition hash first.
  // The platform copy key below is recomputed when the database route is validated.
  return reservedTrees == 0 && !hasResidentRoots &&
      (!hasHostedRoot || resettingOrExpired || definition.starts_with(PLATFORM_DATABASE_COPY_PREFIX));
}

std::string platformCopyKey(Json::Reader descriptor, Json::Reader plan,
    const server::DurableAdmission::Key *object = nullptr) {
  auto namedLimit = [&](kj::StringPtr name) -> uint32_t {
    auto value = field(descriptor, name);
    if (value.isNull()) return 0;
    KJ_REQUIRE(value.isNumber() && value.getNumber() >= 0 && value.getNumber() <= UINT32_MAX &&
        std::floor(value.getNumber()) == value.getNumber(), "invalid platform object limit", name);
    return uint32_t(value.getNumber());
  };
  auto identity = kj::str(text(plan, "tenant"), "\n", text(plan, "definitionName"), "\n",
      text(descriptor, "versionId"), "\n", text(descriptor, "definitionHash"), "\n",
      text(descriptor, "contentHash"), "\n", namedLimit("cpuLimitMs"), "\n",
      namedLimit("memoryLimitMiB"));
  if (object != nullptr) {
    auto exclusive = kj::str(identity, "\n", object->namespaceId.c_str(), "\n", object->objectId.c_str());
    return PLATFORM_DATABASE_COPY_PREFIX + digest(exclusive.asBytes());
  }
  return "platform-v1:" + digest(identity.asBytes());
}

bool platformDurablePlan(Json::Reader input, Json::Reader plan, Json::Reader selection,
    const DurableRoute &route) {
  const auto tenant = text(plan, "tenant");
  const auto database = field(field(input, "durableObject"), "database");
  const bool isDatabase = database.isString() && database.getString().size() > 0;
  if (isDatabase != (productPlatformPlan(plan) && route.open.className == "SqlDatabase")) return false;
  // The plan identifies the code package. The descriptor's Worker identifies the
  // events and limit records attributed to that package.
  const auto workerSuffix = isDatabase ? "/__databases"_kj : "/:platform"_kj;
  if (tenant.size() == 0 || text(input, "workerId") != kj::str(tenant, workerSuffix) ||
      text(input, "format") != "v2" || text(selection, "className") != route.open.className.c_str() ||
      platformCopyKey(input, plan, isDatabase ? &route.key : nullptr) != route.open.definition) return false;
  auto empty = [](Json::Reader value) {
    return value.isNull() || (value.isArray() && value.getArray().size() == 0);
  };
  return empty(field(input, "variables")) && empty(field(input, "secrets")) &&
      empty(field(input, "nativeNamespaces")) && empty(field(plan, "serviceBindings")) &&
      empty(field(plan, "durableObjects"));
}
std::string decode64(kj::StringPtr input) {
  KJ_REQUIRE(input.size() % 4 == 0, "invalid module encoding");
  std::string value(input.size() / 4 * 3, '\0');
  int size = EVP_DecodeBlock(reinterpret_cast<unsigned char *>(value.data()),
      reinterpret_cast<const unsigned char *>(input.begin()), input.size());
  KJ_REQUIRE(size >= 0, "invalid module encoding");
  if (input.size() && input.endsWith("=")) --size;
  if (input.size() > 1 && input.endsWith("==")) --size;
  value.resize(size);
  return value;
}

using threaded::ObjectIdFactory;

struct ThreadedServer;
using BudgetLifetime = std::shared_ptr<void>;

struct DurableBudgetRelease {
  DurableBudgetRelease(ThreadedServer& server, uint64_t ticket): server(server), ticket(ticket) {}
  ~DurableBudgetRelease();

  ThreadedServer& server;
  uint64_t ticket;
};

// The server's maintenance entry: its pass runs inside the budget's maintenance
// mark, so that a reclaim the pass itself triggers never waits for that pass.
template <typename Server>
void runMaintenanceOf(Server &server) {
  server.resources->runMaintenance([&] { server.maintainPass(); });
}
struct InvocationState: kj::Refcounted {
  explicit InvocationState(std::shared_ptr<Slot> slot, std::shared_ptr<TenantPermit> tenant)
      : slot(std::move(slot)),
        tenant(std::move(tenant)) {
    this->slot->contexts.fetch_add(1);
    this->slot->lastUseNs.store(nowNs());
  }
  ~InvocationState() noexcept(false) {
    slot->lastUseNs.store(nowNs());
    slot->contexts.fetch_sub(1);
  }
  std::shared_ptr<Slot> slot;
  std::shared_ptr<TenantPermit> tenant;
  Measurement measurement;
};

// Only the copy which accepted the invocation can retain it. The returned
// pin is local to that copy's event loop. It contains neither an HTTP
// request nor a capability back to the dispatcher.
struct OrdinaryEndpointOwner {
  virtual std::shared_ptr<void> retainEndpoint(std::shared_ptr<Slot> original) = 0;
};

class DispatchExports;

struct ExecutionStart {
  // Borrowed only while the HTTP service or dispatcher is exported.
  DispatchExports* exports = nullptr;
  coworkerd::native::UpgradeWindow upgrade;
  OrdinaryEndpointOwner* ordinary = nullptr;
  uint64_t residentInstance = 0;
  uint64_t nodeOwner = 0;
  std::shared_ptr<coworkerd::native::BulkTransport> bulk;
  bool began = false;
  bool canceled = false;
  bool holdAnsweredForTest = false;
  // A child's response can precede its own waitUntil and lease release.
  // Only the node can observe the last such release.
  bool delegated = false;
  kj::Maybe<kj::Function<void()>> detachDurableForeground;
  void begin() {
    KJ_REQUIRE(!canceled, "native execution attempt was canceled before execution");
    began = true;
  }
};

struct PlanCall;
class Invocation final: public kj::HttpService {
 public:
  // Both registration forms use the same body, streaming, and upgrade bridge.
  static capnp::HttpService::Client serve(kj::Own<Invocation> call) {
    auto& state = call->state;
    auto& execution = call->execution;
    auto bulk = execution ? execution->bulk : nullptr;
    std::shared_ptr<coworkerd::native::UpgradeWindow> window;
    if (bulk && execution->ordinary) window = {execution, &execution->upgrade};
    auto service = state.http.kjToCapnp(kj::mv(call));
    if (bulk) service = kj::heap<coworkerd::native::HttpBridge>(
        kj::mv(service), std::move(bulk), coworkerd::native::HttpSide::EXECUTOR, std::move(window));
    return service;
  }
  PlanCall* installedCall=nullptr;
  // A direct call has no CONTROL attempt to confirm on refusal.
  uint64_t* directStarts = nullptr;
  using HttpOutcome = coworkerd::resident_http::Outcome;
  HttpOutcome httpOutcome = HttpOutcome::UNCERTAIN;
  LimitCause httpCause = LimitCause::NONE;
  kj::String httpUnsupported;
  kj::Maybe<RequestEnd> attemptEnd;

  Invocation(ThreadedServer &server, ThreadState &state, kj::TaskSet& background,
      kj::String descriptor, Frankenvalue props,
      BudgetLifetime budgetLifetime,
      kj::Maybe<threaded::rpc::NativeLeaseControl::Client> lease,
      std::shared_ptr<ExecutionStart> execution = {})
      : server(server),
        state(state),
        background(background),
        descriptor(kj::mv(descriptor)),
        props(kj::mv(props)),
        budgetLifetime(kj::mv(budgetLifetime)),
        lease(kj::mv(lease)), execution(std::move(execution)) {}
  kj::Promise<void> request(kj::HttpMethod method,
      kj::StringPtr url,
      const kj::HttpHeaders &headers,
      kj::AsyncInputStream &body,
      Response &response) override;

 private:
  ThreadedServer &server;
  ThreadState &state;
  kj::TaskSet& background;
  kj::String descriptor;
  Frankenvalue props;
  BudgetLifetime budgetLifetime;
  kj::Maybe<threaded::rpc::NativeLeaseControl::Client> lease;
  std::shared_ptr<ExecutionStart> execution;
  bool used = false;
};

class Dispatcher final: public rpc::EventDispatcher::Server {
 public:
  Dispatcher(ThreadedServer &server, ThreadState &state, kj::TaskSet& background,
      kj::String descriptor, Frankenvalue props,
      BudgetLifetime budgetLifetime,
      kj::Maybe<threaded::rpc::NativeLeaseControl::Client> lease = kj::none,
      std::shared_ptr<ExecutionStart> execution = {})
      : server(server),
        state(state),
        background(background),
        descriptor(kj::mv(descriptor)),
        props(kj::mv(props)),
        budgetLifetime(kj::mv(budgetLifetime)),
        lease(kj::mv(lease)), execution(std::move(execution)) {}
  kj::Promise<void> getHttpService(GetHttpServiceContext context) override {
    KJ_REQUIRE(!used, "NOT_SUPPORTED: one HTTP event per invocation");
    used = true;
    context.initResults().setHttp(Invocation::serve(kj::heap<Invocation>(
        server, state, background, kj::mv(descriptor), kj::mv(props), kj::mv(budgetLifetime),
        kj::mv(lease), std::move(execution))));
    return kj::READY_NOW;
  }
  kj::Promise<void> jsRpcSession(JsRpcSessionContext context) override;

 private:
  ThreadedServer &server;
  ThreadState &state;
  kj::TaskSet& background;
  kj::String descriptor;
  Frankenvalue props;
  BudgetLifetime budgetLifetime;
  kj::Maybe<threaded::rpc::NativeLeaseControl::Client> lease;
  std::shared_ptr<ExecutionStart> execution;
  bool used = false;
};

class Bootstrap final: public threaded::rpc::Bootstrap::Server {
 public:
  Bootstrap(ThreadedServer &server, ThreadState &state, kj::TaskSet& background)
      : server(server), state(state), background(background) {}
  kj::Promise<void> startEvent(StartEventContext context) override {
    KJ_REQUIRE(!used, "NOT_SUPPORTED: one startEvent per connection");
    used = true;
    auto params = context.getParams();
    KJ_REQUIRE(!params.getFromPersistentStub() && !params.getFromHandoff(),
        "NOT_SUPPORTED: persistent objects and handoff");
    context.initResults().setDispatcher(kj::heap<Dispatcher>(server, state, background,
        kj::str(params.getCfBlobJson()), Frankenvalue(),
        std::make_shared<capnp::Capability::Client>(params.getBudgetLifetime())));
    return kj::READY_NOW;
  }

  kj::Promise<void> startNativeEvent(StartNativeEventContext context) override {
    KJ_REQUIRE(!used, "one startEvent per connection");
    used = true;
    auto params = context.getParams();
    kj::Maybe<threaded::rpc::NativeLeaseControl::Client> lease;
    if (params.hasLease()) lease = params.getLease();
    context.getResults().setDispatcher(kj::heap<Dispatcher>(server, state, background,
        kj::str(params.getCfBlobJson()), readNativeProps(state, params.getCoworkerdProps()),
        std::make_shared<capnp::Capability::Client>(params.getBudgetLifetime()), kj::mv(lease)));
    return kj::READY_NOW;
  }

 private:
  ThreadedServer &server;
  ThreadState &state;
  kj::TaskSet& background;
  bool used = false;
};

// The home owns these cancelers for one event, including while it is preparing.
struct DurableAttemptScope {
  kj::Canceler preparing;
  kj::Canceler running;
  kj::Maybe<kj::Function<void(const kj::Exception&)>> revoke;
  NativeSqlCancellations::Signal sqlCancellation;
  bool ended = false;

  void cancelRunning(const kj::Exception& reason) {
    KJ_IF_SOME(cancel, revoke) { cancel(reason); }
    else { running.cancel(reason); }
  }
};

// The old transport signals SQL cancellation by half-closing its private FD.
// Keep that probe on the legacy dispatcher, outside the event scope.
struct LegacyDurableSqlSocket {
  int fd;
  uint64_t nextSqlDisconnectCheck = 0;

  bool disconnected(uint64_t now) noexcept {
    if (now < nextSqlDisconnectCheck) return false;
    nextSqlDisconnectCheck = now + 1000000;
    pollfd pending{fd, POLLRDHUP, 0};
    return poll(&pending, 1, 0) > 0 &&
        (pending.revents & (POLLRDHUP | POLLHUP | POLLERR | POLLNVAL)) != 0;
  }
};

class DurableBootstrap final: public threaded::rpc::Bootstrap::Server {
 public:
  DurableBootstrap(ThreadedServer &server,
      ThreadState &state,
      DurableRoute route,
      server::DurableAdmission::Ticket ticket,
      kj::Own<kj::PromiseFulfiller<void>> accepted,
      std::shared_ptr<DurableAttemptScope> scope,
      int socketFd)
      : server(server),
        state(state),
        route(std::move(route)),
        ticket(ticket),
        accepted(kj::mv(accepted)),
        scope(std::move(scope)),
        socketFd(socketFd) {}

  kj::Promise<void> startEvent(StartEventContext context) override;
  kj::Promise<void> startNativeEvent(StartNativeEventContext context) override;

 private:
  ThreadedServer &server;
  ThreadState &state;
  DurableRoute route;
  server::DurableAdmission::Ticket ticket;
  kj::Own<kj::PromiseFulfiller<void>> accepted;
  std::shared_ptr<DurableAttemptScope> scope;
  int socketFd;
  bool used = false;

  kj::Promise<rpc::EventDispatcher::Client> prepare(kj::String descriptor, Frankenvalue props,
      BudgetLifetime budgetLifetime);
};

struct SubrequestBudget {
  std::atomic<uint32_t> active{0};
  std::atomic<uint64_t> rejected{0};
};

// One console line for the node's log post: at most LOG_MESSAGE_BYTES of the
// message, and when it was longer its size, so that the node marks the line
// truncated and counts it as it does for any line past its own limit (a cut
// here without the size reached the node as an ordinary line).
constexpr size_t LOG_MESSAGE_BYTES = 4096;
kj::String consoleLogRow(kj::StringPtr level, kj::StringPtr message) {
  capnp::MallocMessageBuilder arena;
  auto value = arena.initRoot<Json>();
  const auto kept = kj::min(message.size(), LOG_MESSAGE_BYTES);
  value.setString(kj::str(message.first(kept)));
  if (kept == message.size())
    return kj::str("{\"level\":\"", level, "\",\"message\":", encode(value.asReader()), "}");
  return kj::str("{\"level\":\"", level, "\",\"message\":", encode(value.asReader()),
      ",\"messageBytes\":", message.size(), "}");
}

bool canEvict(const std::shared_ptr<Slot> &slot, Slot *exclude) {
  return slot.get() != exclude && slot->complete.load() && slot.use_count() == 1 &&
      slot->contexts.load() == 0;
}

struct ObjectRetirement {
  using Time = server::DurableAdmission::Time;
  uint64_t home;
  uint64_t tree;
  Time lastUse;
  Time deadline;
  bool awaitingWal = false;
  bool operator==(const ObjectRetirement&) const = default;
};

struct HomeRetirement {
  uint64_t home;
  uint64_t activity;
  server::DurableAdmission::Time deadline;
  bool forDatabase;
  bool operator==(const HomeRetirement&) const = default;
};

constexpr auto OBJECT_ADMISSION_WAL_WAIT = std::chrono::seconds(1);

constexpr auto DATABASE_ADMISSION_GRACE = std::chrono::milliseconds(100);

struct DatabaseRetirement {
  using Time = server::DurableAdmission::Time;
  enum class Outcome { PENDING, RELEASED, REFUSED, EXPIRED };
  uint64_t home;
  uint64_t tree;
  uint64_t lastUse;
  std::shared_ptr<DatabaseReservationReturn> reservationReturned;
  Time deadline;
  bool preferDatabase;
  std::optional<uint64_t> preparationCeiling;
  bool treePreferred = false;

  Outcome outcome(Time now, bool hasTree, bool closing) const {
    if (reservationReturned->releasedMemory.load() > 0) return Outcome::RELEASED;
    if (now >= deadline) return Outcome::EXPIRED;
    if (hasTree) return closing ? Outcome::PENDING : Outcome::REFUSED;
    return Outcome::PENDING;
  }
};

template <typename Retire>
kj::Promise<bool> registerDurablePreparation(
    ResourceReservation& reservation, bool platformDatabase, Retire retire) {
  if (reservation.registerPreparation()) co_return true;
  if (!platformDatabase) co_return false;
  // A cold load retries the reservation once after reclaiming a single copy.
  const auto replacement = co_await retire();
  co_return replacement && reservation.registerPreparation(replacement.get());
}

// The ordinary manager is the sole sampler. It must observe drain counters
// every pass, but constructing a diagnostic row is not part of doing so.
// Reuse only an exactly equal row at the same position. Reordering, eviction
// and replacement need no invalidation protocol. Never retain a Slot, even
// weakly, or anything owned by a copy's event loop between samples.
template <typename Sample>
class LifecycleRows {
 public:
  template <typename Render>
  void append(std::string& json, size_t cursor, const Sample& sample, Render&& render) {
    if (cursor != 0) json += ',';
    if (cursor == rows.size()) {
      rows.push_back({sample, render()});
    } else if (!(rows[cursor].sample == sample)) {
      rows[cursor] = {sample, render()};
    }
    json += rows[cursor].text;
  }

  void finish(size_t count) { rows.resize(count); }

 private:
  struct Row {
    Sample sample;
    std::string text;
  };
  std::vector<Row> rows;
};

struct OwnerObservation {
  uint64_t instance, cpuPermille, queued, inFlight, retainedEndpoints, settled;
  bool ready, draining;

  bool operator==(const OwnerObservation&) const = default;
  std::string json() const {
    return "{\"instance\":" + std::to_string(instance) +
        ",\"cpuPermille\":" + std::to_string(cpuPermille) +
        ",\"queued\":" + std::to_string(queued) +
        ",\"inFlight\":" + std::to_string(inFlight) +
        ",\"retainedEndpoints\":" + std::to_string(retainedEndpoints) +
        ",\"settled\":" + std::to_string(settled) +
        ",\"ready\":" + (ready ? "true" : "false") +
        ",\"draining\":" + (draining ? "true" : "false") + "}";
  }
};

struct ResidentObservation {
  // nextInstance is unique within a process. The five name fields are
  // initialized before insertion in registry and immutable for that instance.
  uint64_t instance;
  uint32_t contexts;
  bool complete, hasBackground;
  ResourceReservation::Metrics memory;

  bool operator==(const ResidentObservation&) const = default;
  std::string json(const Slot& slot) const {
    auto quote = [](const std::string& value) {
      capnp::MallocMessageBuilder arena;
      auto root = arena.initRoot<Json>();
      root.setString(value.c_str());
      return std::string(encode(root.asReader()).cStr());
    };
    auto separator = slot.workerId.find('/');
    return "{\"tenant\":" + quote(slot.workerId.substr(0, separator)) +
        ",\"workerId\":" + quote(slot.workerId) + ",\"versionId\":" + quote(slot.versionId) +
        ",\"planRevision\":" + quote(slot.planRevision) +
        ",\"isolate\":" + quote(slot.isolateLabel) +
        ",\"loadGeneration\":" + std::to_string(instance) +
        ",\"instance\":" + std::to_string(instance) +
        ",\"active\":" + std::to_string(contexts) +
        ",\"loading\":" + (complete ? "false" : "true") +
        ",\"backgroundActive\":" + (hasBackground ? "true" : "false") +
        ",\"nativeMemory\":" + memory.json() + "}";
  }
};

// The maintenance pass's view of the residents, which it formats into the
// lifecycle row outside the registry lock (tens of milliseconds with hundreds
// of residents, every 100 ms). Weak references: a strong one made every idle
// Worker look in use to canEvict() for that whole time, and a load past the
// resident limit was refused instead of evicting one.
template <typename Registry, typename Retired>
std::vector<std::weak_ptr<Slot>> residentSnapshot(const Registry &registry, const Retired &retired) {
  std::vector<std::weak_ptr<Slot>> snapshot;
  snapshot.reserve(registry.size() + retired.size());
  for (auto &[key, slot]: registry) snapshot.push_back(slot);
  for (auto &slot: retired) snapshot.push_back(slot);
  return snapshot;
}

// A home can share an authenticated transport across many objects. Record
// only the monotonic admission IDs which this session has actually opened.
// The regular mailbox still checks the full Key, Open and process generation.
// An address is never reassigned within a process (DurableAdmission::queueImpl).
struct ObjectReceivers {
  std::array<uint64_t, 64> trees = {};

  bool knows(uint64_t tree) const {
    return tree != 0 && std::find(trees.begin(), trees.end(), tree) != trees.end();
  }

  bool remember(uint64_t tree, const ThreadState& state) {
    if (knows(tree)) return true;
    for (auto& current: trees) {
      if (!current || !state.durableRoots.contains(current)) {
        current = tree;
        return true;
      }
    }
    // Reaching the bound never invalidates a live address or rejects a call.
    return false;
  }
};

struct ThreadedServer {
  struct Engine {
    kj::Own<v8::Platform> basePlatform = jsg::defaultPlatform(16);
    server::WorkerdPlatform platform{*basePlatform};
    jsg::V8System v8{platform, {}, basePlatform.get()};
  };
  const std::unique_ptr<Engine> engine;
  jsg::V8System& v8;
  const std::string sourceAddress, identity;
  const std::unique_ptr<server::DurableStorage> durableStorage;
  kj::Own<server::ThreadedWalLog> durableLog;
  const server::DurablePlacementLimits durablePlacement;
  std::optional<server::DurableAdmission> durableAdmission;
  std::mutex durableRoutingMutex;
  using DurableWake = kj::Own<kj::CrossThreadPromiseFulfiller<void>>;
  std::map<uint64_t, std::map<uint64_t, DurableWake>> durableWaiters;
  // One retirement at a time, so concurrent cold loads can retry against the same release.
  // Both fields are guarded by durableRoutingMutex.
  std::optional<DatabaseRetirement> databaseVictim;
  // Guarded by durableRoutingMutex, like the per-home idle snapshots.
  std::optional<ObjectRetirement> objectVictim;
  kj::Own<kj::CrossThreadPromiseFulfiller<bool>> objectRetirementWaiter;
  std::optional<HomeRetirement> homeVictim;
  using RegistrationResource = threaded::rpc::NativeResource;
  using AdmissionTime = server::DurableAdmission::Time;
  struct SettlingPlacement {
    enum class Phase { WAITING, FENCED, AVAILABLE, LOST };
    int fd;
    HomeRetirement home;
    AdmissionTime deadline;
    server::DurableAdmission::Resources waiter;
    RegistrationResource refusal;
    Phase phase = Phase::WAITING;
  };
  std::map<uint64_t, SettlingPlacement> settlingPlacements;
  // Home IDs start at one. A zero wait handle owns only its socket/preface
  // reservation while an existing exclusive home claim makes progress.
  static constexpr uint64_t UNASSIGNED_SETTLING_HOME = 0;
  struct ReclamationRegistration {
    AdmissionTime deadline;
    server::DurableAdmission::Resources waiter;
    RegistrationResource refusal;
  };
  std::map<int, ReclamationRegistration> reclamationRegistrations;
  kj::AutoCloseFd settlingWake;
  const char* lastHomeRefusal = nullptr;
  const char* lastDurableRefusal = nullptr;
  uint64_t homeRefusals = 0, homeRetirements = 0, homeResponseSettlingRetries = 0;
  uint64_t durableDescriptorBudget = 0;
  static constexpr auto HOME_RESERVATION = server::DurableAdmission::Resources{
    .threads = 1, .descriptors = 5, .memory = 256 << 10,
  };
  using DatabaseReplacement = std::shared_ptr<DatabasePreparationReplacement>;
  DatabaseReplacement databaseRoutingReplacement;
  server::DurableAdmission::Time databaseRoutingReplacementUntil{};
  server::DurableAdmission::Time databaseHomePreferredUntil{};
  std::vector<kj::Own<kj::CrossThreadPromiseFulfiller<DatabaseReplacement>>> databaseCapacityWaiters;
  std::atomic<uint64_t> durableHomeSessions{0};
  // Tracked under durableRoutingMutex alongside the auxiliary reservation.
  server::DurableAdmission::Resources durableNativeSocketReserved{};
  static uint64_t waitingOpenRecordBytes();
  uint64_t durableRetainedAttemptBytes = 0;
  uint64_t durableDetachedAttempts = 0;
  std::atomic<uint64_t> durableIdleRetirements{0}, durablePressureRetirements{0};
  std::atomic<uint64_t> objectSqliteConnections{0};
  std::atomic<uint64_t> durableAdmissionRetirements{0}, durableAdmissionWalTimeouts{0};
  std::atomic<uint64_t> durableActorResets{0}, durableIsolateResets{0};
  std::atomic<uint64_t> durableTreeResets{0};
  std::atomic<uint64_t> nextDurableActor{0};
  std::atomic<uint64_t> durablePendingCommits{0};
  std::atomic<bool> refuseDurableGroupForTest{false};
  const uint64_t durableCommitDelayMs;
  const BindingAddresses bindingAddresses{getenv("COWORKERD_THREADED_BINDING_ADDRESS"),
    getenv("COWORKERD_THREADED_BINDING_ADDRESSES")};
  const std::string egressAddress = getenv("COWORKERD_THREADED_EGRESS_ADDRESS") == nullptr
      ? ""
      : getenv("COWORKERD_THREADED_EGRESS_ADDRESS");
  const std::string egressToken = getenv("COWORKERD_THREADED_EGRESS_TOKEN") == nullptr
      ? ""
      : getenv("COWORKERD_THREADED_EGRESS_TOKEN");
  std::mutex registryMutex;
  std::map<std::string, std::shared_ptr<Slot>> registry;
  std::vector<std::shared_ptr<Slot>> retiredSlots;
  // Deleted tenants as "<tenant>/" with the time the node reported them
  // (registryMutex). A late call of one gets no new copy for this long.
  std::map<std::string, uint64_t, std::less<>> goneTenants;
  static constexpr uint64_t GONE_TENANT_NS = 60000000000;
  const uint maxDurableHomes;
  static constexpr int STOPPED = -5;
  LifecycleChannel lifecycle;
  LifecycleRows<ResidentObservation> residentRows;
  LifecycleRows<OwnerObservation> ownerRows;
  const uint64_t usageFd = configuredCount("COWORKERD_EXECUTION_USAGE_FD", 0);
  const bool nodeManaged = usageFd && configuredCount("COWORKERD_EXPLICIT_PROCESS_LIMIT", 0) == 0;
  const uint64_t slotMemory = configuredCount("COWORKERD_THREADED_MEMORY_BYTES", 2ull << 30);
  std::shared_ptr<ResourceBudget> resources;
  std::shared_ptr<TenantBudget> tenantBudget;
  std::atomic<uint64_t> nextInstance{0};
  struct Thread {
    int wake;
    std::atomic<int> descriptor{-2};  // -2 initializes/runs; -1 is idle
    std::thread thread;
    struct DurableHome {
      std::string definition;
      std::string warmDefinition;
      uint32_t reservedTrees = 0;
      uint32_t registeredTrees = 0;
      kj::String registeredDefinition;
      uint64_t memory = 0, heapBytes = 0, copyInstance = 0;
      bool admissionTurnDelayed = false;
      bool reclaiming = false;
      bool releaseWarmCopy = false;
      bool stopping = false;
      uint64_t activity = 0;
      server::DurableAdmission::Time lastUse{};
      std::shared_ptr<ResourceReservation> preparation;
      server::DurableHomeLoad load{std::chrono::seconds(4)};
      server::DurablePressure pressure;
      std::atomic<bool> walFull{false};
      std::vector<DurableIncoming> incoming;
      std::vector<IncomingExecutionSocket> executionSockets;
      std::set<uint64_t> resident;
      std::map<uint64_t, server::DurableAdmission::Time> idleObjects;
      uint64_t databaseLastUse = 0;
      bool databaseCanRetire = false;
      std::weak_ptr<ResourceReservation> databaseReservation;
      server::DurableAdmission::Time databasePreferredUntil{};
    };
    std::optional<DurableHome> home;
    uint64_t homeId = 0;
    Thread(): wake(eventfd(0, EFD_CLOEXEC)) {
      KJ_REQUIRE(wake >= 0);
    }
  };
  struct OrdinaryOwner final: OrdinaryEndpointOwner {
    explicit OrdinaryOwner(std::string key): key(std::move(key)) {}

    const std::string key;
    kj::AutoCloseFd notify;
    kj::AutoCloseFd mailbox;
    std::thread thread;
    std::atomic<bool> exited{false};
    // The owner touches the resident only on its own thread after publication.
    std::shared_ptr<Slot> resident;
    std::atomic<bool> loaded{false};
    bool published = false;  // Write under both locks, read under either.
    std::optional<clockid_t> cpuClock;  // immutable after publication
    uint64_t cpuAt = 0, cpuNs = 0, busyPermille = 0;  // mailboxMutex after publication
    uint64_t assignedSinceSample = 0, assigned = 0;  // mailboxMutex
    uint64_t lowSince = 0, startedAt = 0;  // registryMutex
    uint64_t generation = 0;  // immutable after publication
    // Stable across evaluation or replacement of the Worker in this copy.
    uint64_t executionOwner = 0;  // immutable after publication
    std::atomic<uint64_t> served{0}, instance{0};
    struct Call {
      kj::AutoCloseFd socket;
      uint64_t routingAt = 0;
      uint64_t queuedAt = 0;
    };
    // Directory transitions take this lock after registryMutex. A task or
    // mailbox callback only takes this owner's lock.
    std::mutex mailboxMutex;
    std::vector<Call> incoming;
    std::atomic<uint64_t> unclaimedRegistrations{0};
    std::vector<IncomingExecutionSocket> executionSockets;
    std::atomic<uint32_t> pendingLogFlushes{0};
    uint64_t inFlight = 0;
    uint64_t retainedEndpoints = 0;
    bool quietLocked() const { return inFlight == 0 && retainedEndpoints == 0; }

    // Registration transfers one existing foreground claim under the same
    // lock retirement takes. The last of the asynchronous attempt and the
    // actual endpoint releases the pin, in either destruction order.
    std::shared_ptr<void> retainEndpoint(std::shared_ptr<Slot> original) override {
      struct Pin {
        OrdinaryOwner& owner;
        std::shared_ptr<Slot> original;
        Pin(OrdinaryOwner& owner, std::shared_ptr<Slot> original)
            : owner(owner), original(std::move(original)) {
          std::lock_guard lock(owner.mailboxMutex);
          KJ_REQUIRE(owner.inFlight > 0 && this->original != nullptr,
              "no active ordinary invocation to transfer");
          --owner.inFlight;
          ++owner.retainedEndpoints;
        }
        ~Pin() noexcept {
          original.reset();
          std::lock_guard lock(owner.mailboxMutex);
          KJ_ASSERT(owner.retainedEndpoints > 0);
          --owner.retainedEndpoints;
          if (owner.quietLocked()) {
            owner.idleSince = nowNs();
            ThreadedServer::wakeOwner(owner);
          }
        }
      };
      return std::make_shared<Pin>(*this, std::move(original));
    }

    uint64_t idleSince = nowNs();
    // Under mailboxMutex. Only the normal linger wait can cover another
    // quiet transition. A drain or retirement retry has its own deadline.
    uint64_t lingerCheckAt = 0;
    bool detaching = false;
    bool shrinking = false;
    // A tenant was deleted: this owner looks whether it was its own (tenantGone).
    bool checkGone = false;

    // Requires mailboxMutex. An open on this owner's event loop already
    // has a live owner until that loop exits and its thread is joined.
    bool accepting() const {
      return published && !detaching && !exited.load(std::memory_order_acquire);
    }

    void beginCpuWindow(uint64_t now, uint64_t cpu) {
      cpuAt = now;
      cpuNs = cpu;
      assignedSinceSample = 0;
    }

    void sampleCpu(uint64_t now, uint64_t cpu) {
      if (now < cpuAt || now - cpuAt < ORDINARY_OWNER_WINDOW_NS || cpu < cpuNs) return;
      busyPermille = std::min<uint64_t>(1000, (cpu - cpuNs) * 1000 / (now - cpuAt));
      beginCpuWindow(now, cpu);
    }

    uint64_t placementScore() const {
      // Each 50 permille of sampled usage above the growth line adds the
      // same placement weight as one assignment in the current window.
      constexpr uint64_t step = 50;
      const auto excess = busyPermille - std::min(busyPermille, ORDINARY_GROW_PERMILLE);
      return assignedSinceSample + (excess + step - 1) / step;
    }
  };
  std::map<std::string, std::unique_ptr<OrdinaryOwner>, std::less<>> ordinaryOwners;
  uint64_t nextOrdinaryCopy = 0;
  uint64_t nextOrdinaryOwnerGeneration = 0;
  std::atomic<uint64_t> nextOrdinaryAssignment{0};
  std::atomic<uint64_t> ordinaryOwnerStarts{0};
  std::atomic<uint64_t> ordinaryDescriptorsReserved{0};
  uint64_t ordinaryDescriptorBudget = 0;
  const uint64_t ordinaryLingerNs =
      configuredCount("COWORKERD_ORDINARY_COPY_LINGER_MS", 1000) * 1000000;
  static uint64_t ordinaryCpuCapacity() {
    cpu_set_t cpus;
    const uint64_t affinity = sched_getaffinity(0, sizeof(cpus), &cpus) == 0
        ? std::max(1, CPU_COUNT(&cpus)) * uint64_t{1000} : 1000;
    // The node reads the quota and its ancestors before entering the launcher
    // namespace. Clamp that inherited figure to the child's own affinity.
    return std::min(affinity, configuredCount("COWORKERD_ORDINARY_CPU_PERMILLE", 1000));
  }
  const uint64_t ordinaryCpuPermille = ordinaryCpuCapacity();
  std::atomic<uint64_t> ordinaryCpuUsedPermille{0};
  // The process RSS sampler sees touched stack and loop pages. Neither
  // pthread virtual stack capacity nor guard pages are resident allocations.
  std::atomic<uint64_t> nextExecutionSession{0};
  static constexpr uint64_t ORDINARY_RSS_SAMPLE_NS = 500000000;
  static constexpr uint64_t ORDINARY_RSS_MAX_AGE_NS = 1500000000;
  // The reader and writer share this whole-message ceiling. It includes the
  // 32 MiB application payload and the existing space for RPC encoding.
  static constexpr uint64_t ORDINARY_RPC_WORDS = (64ull << 20) / sizeof(capnp::word);
  kj::AutoCloseFd ordinaryRssFd;
  kj::AutoCloseFd ordinaryRouteWake;
  std::mutex ordinaryRouteWakeMutex;
  std::set<std::string, std::less<>> ordinaryChangedRoutes;
  std::mutex ordinaryRssMutex;
  uint64_t ordinaryRssBytes = 0, ordinaryRssSampledAt = 0;  // ordinaryRssMutex
  std::atomic<bool> ordinaryRssReclaim{false};
  static constexpr uint64_t ORDINARY_OWNER_DESCRIPTORS = 6;
  // Keep room for process infrastructure, control connections and maintenance.
  static constexpr uint64_t ORDINARY_DESCRIPTOR_HEADROOM = 256;
  static constexpr uint64_t ORDINARY_START_LIMIT =
      uint64_t(std::numeric_limits<int>::max()) - (1ull << 20);
#ifdef COWORKERD_ORDINARY_TEST_BUILD
  const uint64_t ordinaryStartLimit = configuredCount(
      "COWORKERD_TEST_ORDINARY_START_LIMIT", ORDINARY_START_LIMIT);
  const char* const ordinaryJoinGateForTest = getenv("COWORKERD_TEST_ORDINARY_JOIN_GATE");
  kj::Maybe<kj::Function<void()>> ordinaryLaunchFailureForTest;
  kj::Maybe<kj::Function<kj::Promise<void>(bool)>> databaseHintWriteForTest;
#else
  const uint64_t ordinaryStartLimit = ORDINARY_START_LIMIT;
#endif
  const uint64_t ordinaryRotateAt =
      ordinaryStartLimit - std::min<uint64_t>(1ull << 16, ordinaryStartLimit / 2);
  // Only accessed with durableRoutingMutex held. IDs are never reused.
  std::map<uint64_t, std::unique_ptr<Thread>> durableHomes;
  uint64_t nextDurableHome = 0;
  int managerWake = -1;
  const int parent;
  NativeSqlCancellations sqlCancellations;
  std::atomic<bool> executionDraining{false};
  std::mutex executionDrainMutex;
  std::map<uint64_t, kj::Own<kj::CrossThreadPromiseFulfiller<void>>> executionDrainObservers;
  std::mutex budgetReleaseMutex;
  std::deque<uint64_t> budgetReleases;
  std::atomic<bool> releaseDurableMemoryRequested{false};
  std::atomic<bool> ready{false};
  std::atomic<uint32_t> liveThreads{0};
  std::atomic<uint64_t> growthFailures{0};
  std::atomic<uint> compilations{0};
  std::atomic<uint64_t> isolateCreationAttempts{0};
  std::atomic<uint> canceledLoads{0};
  SubrequestBudget subrequestBudget;
  std::atomic<uint64_t> acceptFailures{0};
  std::atomic<uint64_t> logAccepted{0}, logDroppedLines{0}, logDroppedBytes{0}, logFlushFailures{0};
  std::atomic<uint64_t> logPeakQueuedBytes{0};
  std::atomic<uint64_t> pendingLogFlushes{0};
  kj::Duration logFlushTimeout = LOG_FLUSH_TIMEOUT;
  kj::Maybe<kj::Function<void()>> beforeLifecyclePublishForTest;
  std::atomic<bool> delayedSourceForTest{false};
  std::thread manager;
  std::thread ordinarySampler;

  ThreadedServer(uint limit,
      std::string sourceAddress,
      std::string identity,
      int parent,
      kj::Own<const kj::Directory> durableDirectory = {},
      kj::Own<server::ThreadedWalLog> durableLog = {},
      jsg::V8System* existingV8 = nullptr,
      std::optional<server::DurablePlacementLimits> placement = std::nullopt)
      : engine(existingV8 == nullptr ? std::make_unique<Engine>() : nullptr),
        v8(existingV8 == nullptr ? engine->v8 : *existingV8),
        sourceAddress(std::move(sourceAddress)),
        identity(std::move(identity)),
        durableStorage(durableDirectory
                ? std::make_unique<server::DurableStorage>(kj::mv(durableDirectory),
                    configuredCount("COWORKERD_DO_SQL_DATABASE_SPILL_BYTES", 1ull << 30),
                    configuredCount("COWORKERD_DO_SQL_PROCESS_SPILL_BYTES", 0))
                : nullptr),
        durableLog(kj::mv(durableLog)),
        durablePlacement(placement.value_or(server::DurablePlacementLimits{
          .treesPerCopy = this->durableStorage
              ? uint32_t(boundedDurableSetting("COWORKERD_DO_TEST_TREES_PER_COPY", 1024, 65536))
              : 0,
          .placementBytes = this->durableStorage
              ? configuredCount("COWORKERD_DO_TEST_PLACEMENT_BYTES", 64ull << 20)
              : 0,
          .busyThreshold = this->durableStorage
              ? std::chrono::milliseconds(
                    boundedDurableSetting("COWORKERD_DO_TEST_BUSY_MS", 3000, 4000))
              : std::chrono::milliseconds(0),
        })),
        durableCommitDelayMs(
            this->durableStorage && !this->durableLog
                ? configuredCount("COWORKERD_DO_TEST_COMMIT_DELAY_MS", 0) : 0),
        maxDurableHomes(this->durableStorage
            ? uint(boundedDurableSetting("COWORKERD_DO_MAX_HOMES",
                std::clamp<uint64_t>(configuredCount("COWORKERD_THREADED_MEMORY_BYTES", 2ull << 30)
                    >> 20, 512, 16384),
                16384))
            : 0),
        resources(std::make_shared<ResourceBudget>(
            this->durableStorage && !nodeManaged ? slotMemory - slotMemory / 8 : slotMemory,
            configuredCount("COWORKERD_THREADED_RESIDENT_LIMIT", 1840),
            0,
            this->durableStorage ? ResourceBudget::ReclaimMode::NONE
                                 : ResourceBudget::ReclaimMode::BACKGROUND, nodeManaged)),
        tenantBudget(std::make_shared<TenantBudget>(
            configuredCount("COWORKERD_THREADED_TENANT_IN_FLIGHT_LIMIT", 0))),
        parent(parent),
        subrequestBudget() {
    KJ_REQUIRE(limit > 0);
    if (usageFd) {
      resources->usage = std::make_unique<ExecutionUsage>(
          int(usageFd), configuredCount("COWORKERD_EXECUTION_USAGE_PAGE", 0));
    }
    KJ_REQUIRE(ordinaryStartLimit >= 2 && ordinaryStartLimit <= ORDINARY_START_LIMIT);
    if (!this->durableStorage) {
      rlimit files;
      KJ_SYSCALL(getrlimit(RLIMIT_NOFILE, &files));
      ordinaryDescriptorBudget = files.rlim_cur > ORDINARY_DESCRIPTOR_HEADROOM
          ? files.rlim_cur - ORDINARY_DESCRIPTOR_HEADROOM : 0;
    }
    if (this->durableStorage) {
      KJ_REQUIRE(durableCommitDelayMs <= 1000, "invalid durable test commit delay");
      const auto refuseGroup = configuredCount("COWORKERD_DO_TEST_REFUSE_GROUP", 0);
      KJ_REQUIRE(refuseGroup <= 1, "invalid durable test group refusal");
      refuseDurableGroupForTest.store(refuseGroup == 1);
      const auto colon = this->identity.rfind(':');
      KJ_REQUIRE(colon != std::string::npos, "invalid durable child identity");
      KJ_REQUIRE(durablePlacement.treesPerCopy != 0 && durablePlacement.placementBytes != 0 &&
              durablePlacement.busyThreshold > std::chrono::milliseconds(0) &&
              durablePlacement.busyThreshold <= std::chrono::seconds(4),
          "invalid durable copy placement thresholds");
      // Bound pre-execution admission independently of the existing ordinary queue.
      rlimit files;
      KJ_SYSCALL(getrlimit(RLIMIT_NOFILE, &files));
      const auto fdHeadroom =
          boundedDurableSetting("COWORKERD_DO_TEST_FD_HEADROOM", 256, 65536);
      KJ_REQUIRE(
          files.rlim_cur > fdHeadroom, "durable test descriptors leave no admission headroom");
      durableDescriptorBudget = files.rlim_cur - fdHeadroom;
      constexpr uint32_t defaultRawMailboxDepth = 512;
      constexpr uint64_t defaultMailboxBytes = 2ull << 20;
      const auto admissionMemory = nodeManaged ? slotMemory : slotMemory / 8;
      durableAdmission.emplace(
          server::DurableAdmission::Limits{
            .capacity = {.threads = maxDurableHomes,
              .descriptors = durableDescriptorBudget,
              .memory = admissionMemory},
            .tree = {.descriptors = server::DurableStorage::TREE_DESCRIPTORS,
              .memory = 16 * 1024},
            .event = {.descriptors = 1, .memory = 4096},
            .residentTarget = uint32_t(configuredCount("COWORKERD_DO_RESIDENT_OBJECTS", 4096)),
            .mailboxDepth = uint32_t(boundedDurableSetting(
                "COWORKERD_DO_TEST_MAILBOX_EVENTS", defaultRawMailboxDepth, 65536)),
            .mailboxBytes = configuredCount("COWORKERD_DO_TEST_MAILBOX_BYTES", defaultMailboxBytes),
          },
          durableNumber(std::string_view(this->identity).substr(colon + 1)));
    }
  }

  void start() {
    managerWake = eventfd(0, EFD_CLOEXEC | EFD_NONBLOCK);
    KJ_REQUIRE(managerWake >= 0);
    registerRoleFatalHandler(durableAdmission.has_value(), &v8::V8::SetFatalErrorHandler);
    // With the V8 sandbox: a process whose sandbox is not secure never loads a Worker (exit 78).
    server::requireSecureSandbox();
    if (!durableStorage) {
      ordinaryRouteWake = kj::AutoCloseFd(eventfd(0, EFD_CLOEXEC | EFD_NONBLOCK));
      KJ_REQUIRE(ordinaryRouteWake.get() >= 0, "cannot create ordinary routing notifications");
      auto fd = configuredCount("COWORKERD_ORDINARY_RSS_FD", 0);
      KJ_REQUIRE(fd <= INT_MAX, "invalid ordinary RSS descriptor");
      ordinaryRssFd = kj::AutoCloseFd(fd == 0 ? open("/proc/self/statm", O_RDONLY | O_CLOEXEC) : int(fd));
      KJ_REQUIRE(ordinaryRssFd.get() >= 0, "ordinary RSS measurement is unavailable");
    } else {
      settlingWake = kj::AutoCloseFd(eventfd(0, EFD_CLOEXEC | EFD_NONBLOCK));
      KJ_REQUIRE(settlingWake.get() >= 0, "cannot create durable placement notification");
    }
    resources->reclaimWake = managerWake;
    server::coworkerdServing();
    fprintf(stderr, "[threaded-start] {\"event\":\"steady-start\"}\n");
    if (!durableStorage) {
      sampleOrdinaryRss(nowNs());
      ordinarySampler = std::thread([this]() { sampleOrdinaryUsage(); });
    }
    manager = std::thread([this]() { manage(); });
  }

  std::shared_ptr<TenantPermit> admitTenant(Json::Reader descriptor) {
    auto worker = str(descriptor, "workerId");
    auto separator = worker.find('/');
    KJ_REQUIRE(separator != std::string::npos && separator > 0, "invalid trusted Worker tenant");
    return makeTenantPermit(tenantBudget, std::string_view(worker).substr(0, separator));
  }

  void maintain() {
    runMaintenanceOf(*this);
  }
  void maintainPass() {
    if (resources->reclaimRequested.exchange(false)) {
      bool noIdle = false;
      KJ_DEFER(resources->finishReclaim(noIdle));
      while (resources->needsReclaim()) {
        if (!evictOne()) {
          noIdle = true;
          break;
        }
      }
    }
    if (ordinaryRssReclaim.exchange(false)) {
      // A node sample does not change synchronously after an eviction.
      // Bound each pass to avoid discarding the cache on a single stale reading.
      if (resources->usage) {
        const auto level = resources->usage->pressure(true);
        unsigned count = level >= ExecutionUsage::NO_ORDINARY ? 8 : 1;
        while (count-- && ordinaryRssPressure() && evictOne()) {}
      } else {
        while (ordinaryRssPressure() && evictOne()) sampleOrdinaryRss(nowNs());
      }
    }
    // Publish only after waking growers; a publisher must never wait on a
    // reservation whose owner is itself waiting for this maintenance pass.
    reapRetired();
    for (uint32_t i = 0; i < 8 && evictOne(nullptr, true); ++i) {}
    // Capture the observation timestamp before sampling any drain state so a
    // paused pass can never publish stale zero counters with a fresh timestamp.
    const auto observedAt = nowNs();
    std::vector<std::weak_ptr<Slot>> snapshot;
    uint64_t exitedOwners = 0, descriptors = 0, residentBytes = 0;
    std::vector<OwnerObservation> owners;
    {
      std::lock_guard lock(registryMutex);
      snapshot = residentSnapshot(registry, retiredSlots);
      descriptors = ordinaryDescriptorsReserved;
      owners.reserve(ordinaryOwners.size());
      for (const auto& [_, owner]: ordinaryOwners) {
        exitedOwners += owner->exited.load(std::memory_order_acquire);
        std::lock_guard ownerLock(owner->mailboxMutex);
        owners.push_back({owner->instance.load(), owner->busyPermille, owner->incoming.size(),
          owner->inFlight, owner->retainedEndpoints, owner->served.load(), owner->loaded.load(),
          owner->detaching || owner->shrinking});
      }
    }
    {
      std::lock_guard lock(ordinaryRssMutex);
      residentBytes = ordinaryRssBytes;
    }
    std::string json = "{\"ordinaryServer\":\"threaded\",\"residentWorkers\":[";
    uint64_t active = 0, background = 0, unknown = 0;
    size_t residents = 0;
    for (auto &held: snapshot) {
      // Evicted since the snapshot: gone from the row as well.
      auto slot = held.lock();
      if (!slot) continue;
      auto complete = slot->complete.load();
      if (!complete) ++unknown;
      if (complete && slot->worker == kj::none) continue;
      auto contexts = std::max(slot->contexts.load(), complete ? 0u : 1u);
      auto js = slot->active.load();
      auto slotPendingLogs = slot->pendingLogFlushes.load(std::memory_order_acquire);
      const bool hasBackground = (contexts && js == 0) || slotPendingLogs != 0;
      active += contexts;
      background += hasBackground;
      ResidentObservation row{slot->instance, contexts, complete, hasBackground,
        slot->reservation->observe()};
      residentRows.append(json, residents++, row, [&] { return row.json(*slot); });
    }
    residentRows.finish(residents);
    json += "],\"createdIsolates\":" + std::to_string(compilations.load()) +
        ",\"copyThreadStarts\":" + std::to_string(ordinaryOwnerStarts.load()) +
        ",\"copyThreads\":" + std::to_string(liveThreads.load()) + ",\"copyOwners\":[";
    size_t index = 0;
    for (const auto& owner: owners) {
      ownerRows.append(json, index++, owner, [&] { return owner.json(); });
    }
    ownerRows.finish(index);
    json += "],\"copyThreadsExitedAwaitingJoin\":" + std::to_string(exitedOwners) +
        ",\"copyCpuUsedPermille\":" + std::to_string(ordinaryCpuUsedPermille.load()) +
        ",\"copyCpuCapacityPermille\":" + std::to_string(ordinaryCpuPermille) +
        ",\"rotateForThreadStarts\":" +
        (ordinaryOwnerStarts.load() >= ordinaryRotateAt ? "true" : "false") +
        ",\"resourceBudget\":{\"memoryBytes\":" + std::to_string(resources->memoryReserved.load()) +
        ",\"processRssBytes\":" + std::to_string(residentBytes) +
        ",\"nodePressure\":" +
        std::to_string(resources->usage ? uint64_t(resources->usage->pressure()) : 0) +
        ",\"claimHeadroomBytes\":" + std::to_string(resources->memoryMaximum - resources->admissionMaximum) +
        ",\"descriptors\":" + std::to_string(descriptors) +
        ",\"descriptorMaximum\":" + std::to_string(ordinaryDescriptorBudget) +
        ",\"copyThreadChargeBytes\":0,\"copyThreadReservedBytes\":0"
        ",\"memoryMaximum\":" + std::to_string(resources->memoryMaximum) +
        ",\"admissionMaximum\":" + std::to_string(resources->admissionMaximum) +
        ",\"pressureTerminations\":" + std::to_string(resources->pressureTerminations.load()) +
        ",\"addressBytes\":" + std::to_string(resources->addressReserved.load()) +
        ",\"addressMaximum\":" + std::to_string(resources->addressMaximum) +
        ",\"residents\":" + std::to_string(resources->residents.load()) +
        ",\"residentMaximum\":" + std::to_string(resources->residentMaximum.load()) +
        ",\"configuredResidentMaximum\":" + std::to_string(resources->configuredResidentMaximum) +
        ",\"rejected\":" + std::to_string(resources->rejections.load()) +
        ",\"sandboxRefused\":" + std::to_string(sandboxRefusals.load()) +
        ",\"evicted\":" + std::to_string(resources->evictions.load()) +
        ",\"tenantRejected\":" + std::to_string(tenantBudget->rejected.load()) +
        ",\"limitRowsDropped\":" + std::to_string(limitRowsDropped.load()) + "}}";
    const auto totalPendingLogs = pendingLogFlushes.load(std::memory_order_acquire);
    const auto publishedBackground = std::max(background, totalPendingLogs);
    KJ_IF_SOME(hook, beforeLifecyclePublishForTest) { hook(); }
    lifecycle.publish(json, active, publishedBackground, unknown, observedAt);
  }

  void reapRetired() {
    std::vector<std::shared_ptr<Slot>> released;
    {
      std::lock_guard lock(registryMutex);
      std::erase_if(retiredSlots, [&](auto &slot) {
        if (slot.use_count() != 1 || slot->contexts.load() != 0) return false;
        released.push_back(std::move(slot));
        return true;
      });
    }
    released.clear();
  }

  static uint32_t workerLimit(Json::Reader descriptor, kj::StringPtr name, const char *variable) {
    auto value = field(descriptor, name);
    if (value.isNumber() && value.getNumber() != 0) return uint32_t(value.getNumber());
    return uint32_t(configuredCount(variable, 0));
  }

  // Destruction runs on the current call thread, with its ThreadContext alive,
  // and never while holding the shared registry lock.
  bool evictOne(Slot *exclude = nullptr, bool expiredOnly = false) {
    std::shared_ptr<Slot> victim;
    {
      std::lock_guard lock(registryMutex);
      auto selected = registry.end();
      auto cutoff = configuredCount("COWORKERD_THREADED_IDLE_EVICT_MS", 300000) * 1000000;
      auto now = nowNs();
      for (auto at = registry.begin(); at != registry.end(); ++at) {
        auto &slot = at->second;
        if (!canEvict(slot, exclude)) continue;
        if (expiredOnly && (cutoff == 0 || now - kj::min(now, slot->lastUseNs.load()) < cutoff) &&
            !(slot->limits && slot->limits->memoryState->load() == LimitCause::MEMORY))
          continue;
        if (selected == registry.end() ||
            slot->lastUseNs.load() < selected->second->lastUseNs.load())
          selected = at;
      }
      if (selected == registry.end()) return false;
      victim = std::move(selected->second);
      registry.erase(selected);
    }
    resources->evictions.fetch_add(1);
    victim.reset();
    return true;
  }

  bool reclaimForOrdinaryClaim(Slot* exclude = nullptr) {
    if (ResourceBudget::maintaining) return false;
    if (evictOne(exclude)) return true;
    if (!durableAdmission && retireIdleOrdinaryOwners()) {
      resources->reclaim(ResourceBudget::PREPARATION_MEMORY);
      return true;
    }
    return false;
  }

  std::shared_ptr<ResourcePreparation> prepareSlot(const std::shared_ptr<Slot> &slot,
      bool residentDurableRoot = false) {
    if (residentDurableRoot) {
      // The copy already carries this root. The separate event reservation
      // was acquired at routing, and future growth still checks the budget.
      slot->reservation->prepareResident();
      return std::make_shared<ResourcePreparation>(slot->reservation);
    }
    const bool durable = bool(slot->resetDurableRoot);
    if (durable && refuseCopyReservationForTest()) {
      kj::throwRecoverableException(durableCopyBudgetRefusal("copy-memory"));
    }
    const char* refusal = nullptr;
    while (!slot->reservation->prepare(&refusal)) {
      if (!(durable ? evictOne(slot.get()) : reclaimForOrdinaryClaim(slot.get()))) {
        resources->rejections.fetch_add(1);
        kj::throwRecoverableException(durable ? durableCopyBudgetRefusal(refusal) : capacityError());
      }
    }
    return std::make_shared<ResourcePreparation>(slot->reservation);
  }

  kj::Promise<kj::String> confirmDecisionImpl(Json::Reader input,
      ThreadState &state,
      kj::StringPtr decision,
      kj::StringPtr reason,
      threaded::LoadStage loadStage) {
    // One descriptor per event loop is held aside for this private proof path.
    // Releasing it permits the receipt exchange even during process EMFILE.
    kj::Own<kj::PromiseFulfiller<void>> available;
    if (!durableAdmission) {
      while (state.decisionBusy != kj::none)
        co_await KJ_ASSERT_NONNULL(state.decisionBusy).addBranch();
      auto decision = kj::newPromiseAndFulfiller<void>();
      state.decisionBusy = decision.promise.fork();
      available = kj::mv(decision.fulfiller);
    }
    state.decisionSpare = nullptr;
    KJ_DEFER({
      state.decisionSpare = kj::AutoCloseFd(open("/dev/null", O_RDONLY | O_CLOEXEC));
      if (available.get() != nullptr) {
        state.decisionBusy = kj::none;
        available->fulfill();
      }
    });
    auto receipt = field(input, "dispatchReceipt");
    KJ_REQUIRE(receipt.isString() && receipt.getString().size() == 32,
        "missing private dispatch decision receipt");
    capnp::MallocMessageBuilder arena;
    auto value = arena.initRoot<Json>();
    value.setString(reason);
    auto stage = threaded::loadStageInfo(loadStage);
    auto body = kj::str("{\"invocationId\":", encode(field(input, "invocationId")),
        ",\"receipt\":", encode(receipt), ",\"state\":\"", decision,
        "\",\"reason\":", encode(value.asReader()), ",\"stage\":\"",
        kj::heapString(stage.stage.data(), stage.stage.size()), "\",\"codeStage\":\"",
        kj::heapString(stage.codeStage.data(), stage.codeStage.size()), "\"}");
    auto address = co_await state.io.provider->getNetwork().parseAddress(sourceAddress.c_str());
    auto client = kj::newHttpClient(state.io.provider->getTimer(), *state.headers, *address);
    kj::HttpHeaders headers(*state.headers);
    headers.setPtr(kj::HttpHeaderId::CONTENT_TYPE, "application/json");
    auto request =
        client->request(kj::HttpMethod::POST, "/v1/dispatch-state", headers, body.size());
    co_await request.body->write(body.asBytes());
    auto response = co_await request.response;
    KJ_REQUIRE(response.statusCode == 200, "private dispatch decision unavailable");
    auto report = co_await response.body->readAllText(8192);
    JsonDoc decoded(report);
    KJ_REQUIRE(flag(decoded.get(), "accepted"), "private dispatch decision refused");
    co_return encode(field(decoded.get(), "refusal"));
  }
  kj::Promise<kj::String> confirmDecision(Json::Reader input,
      ThreadState &state,
      kj::StringPtr decision,
      kj::StringPtr reason,
      threaded::LoadStage stage = threaded::LoadStage::LOAD) {
    return state.io.provider->getTimer().timeoutAt(threaded::deadlineAfter(250 * kj::MILLISECONDS), confirmDecisionImpl(input, state, decision, reason, stage));
  }
  kj::Promise<kj::String> confirmCapacity(
      Json::Reader input, ThreadState &state, CapacityScope scope = CapacityScope::PROCESS) {
    return confirmDecision(input, state, "capacity-rejected",
        scope == CapacityScope::TENANT ? "tenant execution concurrency limit reached in process"
                                       : "process admission budget is full");
  }
  static void wake(int fd) {
    uint64_t one = 1;
    ssize_t n;
    do {
      n = write(fd, &one, sizeof(one));
    } while (n < 0 && errno == EINTR);
    KJ_REQUIRE(n == sizeof(one) || (n < 0 && errno == EAGAIN));
  }
  BudgetLifetime retainDurableBudget(uint64_t ticket) {
    if (ticket == 0) return {};
    KJ_REQUIRE(parent >= 0, "durable budget ticket requires the parent socket");
    return std::make_shared<DurableBudgetRelease>(*this, ticket);
  }
  void queueBudgetRelease(uint64_t ticket) {
    std::lock_guard lock(budgetReleaseMutex);
    const bool needsWake = budgetReleases.empty();
    budgetReleases.push_back(ticket);
    if (needsWake) wake(managerWake);
  }
  void requestDurableMemoryRelease() {
    if (!releaseDurableMemoryRequested.exchange(true)) wake(managerWake);
  }

  void releaseIdleDurablePages() {
    {
      std::lock_guard lock(durableRoutingMutex);
      if (durableAdmission->state().trees != 0) return;
      if (!releaseDurableMemoryRequested.exchange(false)) return;
    }
    using Allocator = tcmalloc::MallocExtension;
    const auto free = Allocator::GetNumericProperty("tcmalloc.pageheap_free_bytes").value_or(0);
    if (free == 0) return;

    // Honor TCMalloc's demand history during normal operation. The idle trim can return free
    // portions of huge pages even when the allocation peak was recent.
    const auto shortInterval = Allocator::GetSkipSubreleaseShortInterval();
    const auto longInterval = Allocator::GetSkipSubreleaseLongInterval();
    KJ_DEFER({
      Allocator::SetSkipSubreleaseShortInterval(shortInterval);
      Allocator::SetSkipSubreleaseLongInterval(longInterval);
    });
    Allocator::SetSkipSubreleaseShortInterval(absl::ZeroDuration());
    Allocator::SetSkipSubreleaseLongInterval(absl::ZeroDuration());
    Allocator::ReleaseMemoryToSystem(free);
  }

  // The durable pool manager drains the budget mailbox and returns free allocator pages.
  // Neither operation holds a home, isolate, or routing lock.
  void manageDurable() {
    if (parent < 0) return;
    constexpr uint64_t MIN_RELEASE_INTERVAL_NS = 1000000000;
    auto nextRelease = nowNs();
    size_t offset = 0;
    for (;;) {
      bool pending;
      bool retry = false;
      {
        std::lock_guard lock(budgetReleaseMutex);
        while (!budgetReleases.empty()) {
          const auto* bytes = reinterpret_cast<const char*>(&budgetReleases.front());
          const auto written = send(parent, bytes + offset, sizeof(uint64_t) - offset,
              MSG_DONTWAIT | MSG_NOSIGNAL);
          if (written < 0 && errno == EINTR) continue;
          if (written < 0 && (errno == EAGAIN || errno == EWOULDBLOCK)) break;
          if (written <= 0) {
            if (written < 0 && (errno == EPIPE || errno == ECONNRESET || errno == ENOTCONN)) return;
            retry = true;
            break;
          }
          offset += written;
          if (offset == sizeof(uint64_t)) {
            budgetReleases.pop_front();
            offset = 0;
          }
        }
        pending = !budgetReleases.empty();
      }
      if (nowNs() >= nextRelease && releaseDurableMemoryRequested.load()) {
        releaseIdleDurablePages();
        nextRelease = nowNs() + MIN_RELEASE_INTERVAL_NS;
      }
      // Keep a partially sent ticket at the front until the parent receives it.
      if (retry) {
        (void)poll(nullptr, 0, 10);
        continue;
      }
      pollfd waits[] = {{managerWake, POLLIN, 0}, {parent, short(pending ? POLLOUT : 0), 0}};
      int result;
      const int timeout = releaseDurableMemoryRequested.load() ? 1000 : -1;
      do {
        result = poll(waits, 2, timeout);
      } while (result < 0 && errno == EINTR);
      if (result >= 0 && (waits[1].revents & POLLHUP)) return;
      if (result < 0 || (waits[1].revents & (POLLERR | POLLNVAL))) (void)poll(nullptr, 0, 10);
      uint64_t count;
      while (read(managerWake, &count, sizeof(count)) > 0) {}
    }
  }
  // Called with durableRoutingMutex held. The home still rechecks all the
  // prerequisites locally before it fences admission to the selected tree.
  bool requestDatabaseRetirement(server::DurableAdmission::Time now, bool needsPreparationBudget,
      std::optional<uint64_t> selectedHome = std::nullopt) {
    if (databaseVictim) {
      if (!needsPreparationBudget) databaseVictim->preferDatabase = true;
      if (needsPreparationBudget && !databaseVictim->preparationCeiling) {
        const auto reservation = durableHomes.at(databaseVictim->home)->home->databaseReservation.lock();
        if (!reservation) return false;
        databaseVictim->preparationCeiling = reservation->replacementCeiling();
        if (!databaseVictim->preparationCeiling) return false;
      }
      return true;
    }
    const auto deadline = now + std::chrono::seconds(1);
    std::shared_ptr<ResourceReservation> retiringReservation;
    for (const auto& [id, thread]: durableHomes) {
      const auto& home = *thread->home;
      if ((selectedHome && *selectedHome != thread->homeId) || home.reclaiming ||
          (homeVictim && homeVictim->home == thread->homeId) || !home.databaseCanRetire || home.reservedTrees != 1 || home.resident.size() != 1 ||
          !home.warmDefinition.starts_with(PLATFORM_DATABASE_COPY_PREFIX) ||
          home.pressure.resetting()) {
        continue;
      }
      const auto tree = *home.resident.begin();
      if (!durableAdmission->isIdleTree(tree, thread->homeId) ||
          (databaseVictim && home.databaseLastUse >= databaseVictim->lastUse)) continue;
      auto reservation = home.databaseReservation.lock();
      if (!reservation) continue;
      const auto preparationCeiling = reservation->replacementCeiling();
      if (needsPreparationBudget && !preparationCeiling) continue;
      databaseVictim =
          DatabaseRetirement{thread->homeId, tree, home.databaseLastUse, reservation->returned,
            deadline, !needsPreparationBudget, preparationCeiling};
      retiringReservation = std::move(reservation);
    }
    if (!databaseVictim) return false;
    // Both routing and cold-load retirement leave the returned preparation
    // credit for a database. Hold the reservation until the preference is set.
    resources->preferDatabasePreparation(deadline + DATABASE_ADMISSION_GRACE);
    wake(durableHomes.at(databaseVictim->home)->wake);
    return true;
  }

  // The routing lock serializes the completion pass and the accept loop's deadline.
  void finishDatabaseRetirement(DatabaseRetirement::Outcome outcome,
      server::DurableAdmission::Time now) {
    using Outcome = DatabaseRetirement::Outcome;
    if (outcome == Outcome::PENDING) return;
    auto& home = *durableHomes.at(databaseVictim->home)->home;
    if (outcome == Outcome::RELEASED && databaseVictim->preferDatabase) {
      // Leave time for the native preface retry, whose backoff is capped at 50 ms.
      home.databasePreferredUntil = now + DATABASE_ADMISSION_GRACE;
    }
    if (databaseVictim->treePreferred) {
      durableAdmission->limitDatabaseTreePreference(
          outcome == Outcome::RELEASED ? now + DATABASE_ADMISSION_GRACE : now);
    }
    resources->limitDatabasePreparationPreference(
        outcome == Outcome::RELEASED ? now + DATABASE_ADMISSION_GRACE : now);
    if (outcome == Outcome::EXPIRED) {
      home.databaseCanRetire = false;
      durableAdmission->recordOverload();
      KJ_LOG(WARNING, "idle database admission retirement timed out",
          databaseVictim->home, databaseVictim->tree);
    }
    DatabaseReplacement replacement;
    if (outcome == Outcome::RELEASED && databaseVictim->preparationCeiling) {
      const auto& returned = *databaseVictim->reservationReturned;
      // Recheck the actual return. The copy's charge may have changed after selection.
      const auto ceiling = returned.releasedMemory.load() < ResourceBudget::PREPARATION_MEMORY
          ? resources->admissionMaximum
          : kj::max(resources->admissionMaximum,
                kj::min(*databaseVictim->preparationCeiling, returned.memoryBeforeRelease));
      replacement = std::make_shared<DatabasePreparationReplacement>(ceiling);
    }
    if (replacement && databaseVictim->preferDatabase) {
      databaseRoutingReplacement = replacement;
      databaseRoutingReplacementUntil = now + DATABASE_ADMISSION_GRACE;
    }
    databaseVictim.reset();
    for (const auto &waiter: databaseCapacityWaiters) {
      if (waiter->isWaiting()) waiter->fulfill(DatabaseReplacement(replacement));
    }
    databaseCapacityWaiters.clear();
  }

  std::vector<server::DurableAdmission::Ticket> expireDurableAdmissions(
      std::optional<server::DurableAdmission::Time> at = std::nullopt) {
    std::lock_guard lock(durableRoutingMutex);
    const auto now = at ? *at : server::DurableAdmission::Clock::now();
    std::erase_if(durableRegistrations, [&](const auto& entry) {
      if (durableRegistrationAvailable(entry.second, now)) return false;
      releaseDurableRegistration(entry.second);
      return true;
    });
    if (databaseVictim && now >= databaseVictim->deadline) {
      finishDatabaseRetirement(databaseVictim->outcome(now, false, false), now);
    }
    reapDurableHomes(now);
    if (homeVictim && now >= homeVictim->deadline) {
      // Release the shared selection. The owner's fence still protects
      // in-flight parking and WAL work in the original home.
      durableHomes.at(homeVictim->home)->home->admissionTurnDelayed = true;
      homeVictim.reset();
    }
    if (objectVictim && now >= objectVictim->deadline) {
      const auto selected = *objectVictim;
      finishObjectRetirement(false);
      if (selected.awaitingWal) {
        // The actor has been dropped. Release the routing credit even if a
        // reference still holds a WAL registration or the home stops polling.
        durableAdmissionWalTimeouts.fetch_add(1);
        releaseDurableTree(selected.tree, selected.home, true);
      } else {
        // Do not choose the same home again until its loop shows progress.
        durableHomes.at(selected.home)->home->admissionTurnDelayed = true;
      }
    }
    return durableAdmission->expire(now);
  }

  kj::Promise<DatabaseReplacement> reclaimIdleDatabase(
      std::optional<server::DurableAdmission::Time> at = std::nullopt) {
    auto signal = kj::newPromiseAndCrossThreadFulfiller<DatabaseReplacement>();
    {
      std::lock_guard lock(durableRoutingMutex);
      const auto now = at ? *at : server::DurableAdmission::Clock::now();
      if (!requestDatabaseRetirement(now, true)) co_return DatabaseReplacement{};
      std::erase_if(databaseCapacityWaiters, [](auto &waiter) { return !waiter->isWaiting(); });
      databaseCapacityWaiters.push_back(kj::mv(signal.fulfiller));
    }
    co_return co_await signal.promise;
  }

  server::DurableCopyCandidate durableCopyCandidate(uint64_t id,
      server::DurableAdmission::Time now) const {
    const auto& home = *durableHomes.at(id)->home;
    return {id, home.definition, home.reservedTrees, home.memory, home.load.busyFor(now),
      home.pressure.accepting()};
  }

  // Protected by durableRoutingMutex. Each binding reserves one placement slot
  // through the original route lease. A lookup socket holds it until the
  // receipt is written, then the named session holds it until claim or close.
  struct DurableRegistration {
    server::DurableAdmission::Open open;
    uint64_t home;
    AdmissionTime until;
    uint64_t bytes;
    uint64_t id;
    uint32_t waiting = 0;
    struct Session {
      uint32_t writing = 0;
      bool published = false;
    };
    std::map<uint64_t, Session> sessions;
  };
  std::map<server::DurableAdmission::Key, DurableRegistration> durableRegistrations;
  uint64_t nextDurableRegistration = 0;
  static constexpr uint64_t DURABLE_REGISTRATION_HOLDER_BYTES = 256;

  bool durableHomeAvailableForPlacement(const Thread& thread, bool database, AdmissionTime now) const {
    const auto& home = *thread.home;
    return !home.stopping && !home.reclaiming && !home.releaseWarmCopy && home.pressure.accepting() &&
        !home.walFull.load(std::memory_order_relaxed) &&
        !(databaseVictim && databaseVictim->home == thread.homeId) &&
        (database || now >= home.databasePreferredUntil);
  }

  bool durableRegistrationAvailable(const DurableRegistration& binding, AdmissionTime now) const {
    const bool database = binding.open.className == "SqlDatabase" &&
        binding.open.definition.starts_with(PLATFORM_DATABASE_COPY_PREFIX);
    return binding.until > now &&
        durableHomeAvailableForPlacement(*durableHomes.at(binding.home), database, now);
  }

  DurableRegistration* findDurableRegistration(const server::DurableAdmission::Key& key,
      AdmissionTime now) {
    auto entry = durableRegistrations.find(key);
    if (entry == durableRegistrations.end()) return nullptr;
    if (durableRegistrationAvailable(entry->second, now)) return &entry->second;
    releaseDurableRegistration(entry->second);
    durableRegistrations.erase(entry);
    return nullptr;
  }

  DurableRegistration& bindDurableRegistration(const DurableRoute& route, uint64_t homeId,
      AdmissionTime until, uint64_t bytes) {
    auto& home = *durableHomes.at(homeId)->home;
    if (home.registeredTrees == 0) home.registeredDefinition = kj::str(route.open.definition.c_str());
    KJ_ASSERT(home.registeredDefinition == route.open.definition.c_str());
    const auto id = ++nextDurableRegistration;
    KJ_REQUIRE(id != 0, "durable registration identity exhausted");
    auto [entry, fresh] = durableRegistrations.emplace(route.key,
        DurableRegistration{route.open, homeId, until, bytes, id});
    KJ_ASSERT(fresh);
    KJ_ASSERT(durableAdmission->reserveAuxiliary({.memory = bytes}));
    ++home.registeredTrees;
    ++home.activity;
    invalidateSettlingPlacementLocked(homeId);
    return entry->second;
  }

  void releaseDurableRegistration(const DurableRegistration& registration) {
    auto& thread = *durableHomes.at(registration.home);
    auto& home = *thread.home;
    KJ_ASSERT(home.registeredTrees != 0);
    if (--home.registeredTrees == 0) {
      home.registeredDefinition = nullptr;
      // The last first-open claim can be the only thing keeping an empty home
      // alive. Start its quiet drain now rather than on the next idle tick.
      // Reaping a stopped home may already have closed its wake descriptor.
      if (thread.descriptor.load(std::memory_order_acquire) != STOPPED) wake(thread.wake);
    }
    durableAdmission->releaseAuxiliary({.memory = registration.bytes +
        DURABLE_REGISTRATION_HOLDER_BYTES * (registration.waiting + registration.sessions.size())});
  }

  DurableRegistrationHandoff::Result updateDurableRegistrationSocket(
      const server::DurableAdmission::Key& key, const server::DurableAdmission::Open& open,
      uint64_t home, uint64_t id, bool database, DurableRegistrationHandoff::Action action, uint64_t session) {
    using Action = DurableRegistrationHandoff::Action;
    using Result = DurableRegistrationHandoff::Result;
    std::lock_guard lock(durableRoutingMutex);
    auto at = durableRegistrations.find(key);
    if (action == Action::STAGE) {
      const auto now = AdmissionTime::clock::now();
      if (at != durableRegistrations.end() && at->second.id == id &&
          !durableRegistrationAvailable(at->second, now)) {
        releaseDurableRegistration(at->second);
        durableRegistrations.erase(at);
        at = durableRegistrations.end();
      }
      if (at == durableRegistrations.end() || at->second.id != id) {
        return durableAdmission->assignedHome(key, open) == home ? Result::PLACED : Result::UNAVAILABLE;
      }
      auto& registration = at->second;
      KJ_ASSERT(registration.waiting != 0 && session != 0);
      auto [peer, fresh] = registration.sessions.try_emplace(session);
      ++peer->second.writing;
      --registration.waiting;
      if (!fresh) durableAdmission->releaseAuxiliary({.memory = DURABLE_REGISTRATION_HOLDER_BYTES});
      return Result::STAGED;
    }

    if (at == durableRegistrations.end() || at->second.id != id) return Result::UNAVAILABLE;
    auto& registration = at->second;
    if (session == 0) {
      KJ_ASSERT(action == Action::ABANDON && registration.waiting != 0);
      --registration.waiting;
      durableAdmission->releaseAuxiliary({.memory = DURABLE_REGISTRATION_HOLDER_BYTES});
    } else if (auto peer = registration.sessions.find(session); peer != registration.sessions.end()) {
      KJ_ASSERT(peer->second.writing != 0);
      peer->second.published |= action == Action::PUBLISH;
      if (database && action == Action::PUBLISH) {
        registration.until = std::min(registration.until, AdmissionTime::clock::now() + DATABASE_FIRST_OPEN_LIMIT);
      }
      if (--peer->second.writing == 0 && !peer->second.published) {
        registration.sessions.erase(peer);
        durableAdmission->releaseAuxiliary({.memory = DURABLE_REGISTRATION_HOLDER_BYTES});
      }
    }
    if (registration.waiting == 0 && registration.sessions.empty()) {
      releaseDurableRegistration(registration);
      durableRegistrations.erase(at);
    }
    return Result::UNAVAILABLE;
  }

  void closeDurableRegistrationSession(uint64_t homeId, uint64_t session) {
    std::lock_guard lock(durableRoutingMutex);
    auto home = durableHomes.find(homeId);
    if (home == durableHomes.end() || home->second->home->registeredTrees == 0) return;
    for (auto it = durableRegistrations.begin(); it != durableRegistrations.end();) {
      auto at = it++;
      auto& registration = at->second;
      if (registration.home != homeId || registration.sessions.erase(session) == 0) continue;
      durableAdmission->releaseAuxiliary({.memory = DURABLE_REGISTRATION_HOLDER_BYTES});
      if (registration.waiting == 0 && registration.sessions.empty()) {
        releaseDurableRegistration(registration);
        durableRegistrations.erase(at);
      }
    }
  }

  kj::Own<DurableRegistrationHandoff> holdDurableRegistration(const DurableRoute& route,
      uint64_t home, AdmissionTime until, uint64_t bytes, DurableRegistration* binding, bool database = false) {
    const auto id = binding ? binding->id : nextDurableRegistration + 1;
    auto handoff = kj::heap<DurableRegistrationHandoff>(
        [this, key = route.key, open = route.open, home, id, database](
            DurableRegistrationHandoff::Action action, uint64_t session) {
      return updateDurableRegistrationSocket(key, open, home, id, database, action, session);
    });
    if (!binding) binding = &bindDurableRegistration(route, home, until, bytes);
    KJ_ASSERT(durableAdmission->reserveAuxiliary({.memory = DURABLE_REGISTRATION_HOLDER_BYTES}));
    ++binding->waiting;
    if (database) handoff->databaseBinding = id;
    handoff->armed = true;
    return handoff;
  }

  bool canPlaceDurableOnHome(const DurableRoute& route, bool database, uint64_t id, AdmissionTime now) const {
    const auto found = durableHomes.find(id);
    if (found == durableHomes.end() || !durableHomeAvailableForPlacement(*found->second, database, now)) {
      return false;
    }
    const auto& home = *found->second->home;
    if (home.registeredTrees != 0 && home.registeredDefinition != route.open.definition.c_str()) return false;
    if (home.reservedTrees == 0 && home.registeredTrees == 0) return true;
    auto candidate = durableCopyCandidate(id, now);
    candidate.residentTrees += home.registeredTrees;
    if (home.reservedTrees == 0) candidate.definition = home.registeredDefinition.cStr();
    return server::chooseDurableCopy(std::span(&candidate, 1), route.open.definition, durablePlacement).has_value();
  }

  // Both placement and victim selection run under durableRoutingMutex.
  std::optional<uint64_t> findDurableHome(const DurableRoute& route, bool database,
      server::DurableAdmission::Time now) const {
    std::vector<server::DurableCopyCandidate> candidates;
    uint64_t spare = 0;
    for (const auto& [id, thread]: durableHomes) {
      const auto& home = *thread->home;
      if (!durableHomeAvailableForPlacement(*thread, database, now)) continue;
      if (home.registeredTrees != 0 && home.registeredDefinition != route.open.definition.c_str()) continue;
      // New-root eligibility is checked here, including on the empty-home path.
      // The empty copy owns its old isolate until the home releases it.
      if (home.reservedTrees == 0 && home.registeredTrees == 0 &&
          (spare == 0 ||
              (home.definition.empty() && !durableHomes.at(spare)->home->definition.empty()))) {
        spare = id;
      }
      if (!home.definition.empty() || home.registeredTrees != 0) {
        auto candidate = durableCopyCandidate(id, now);
        candidate.residentTrees += home.registeredTrees;
        if (home.reservedTrees == 0 && home.registeredTrees != 0) {
          candidate.definition = std::string_view(home.registeredDefinition.begin(), home.registeredDefinition.size());
        }
        candidates.push_back(candidate);
      }
    }
    if (auto warm = server::chooseDurableCopy(candidates, route.open.definition, durablePlacement)) {
      return warm;
    }
    return spare == 0 ? std::nullopt : std::optional(spare);
  }

  bool requestObjectRetirement(const DurableRoute& route, server::DurableAdmission::Time now,
      bool needsPlacement, bool matchingOnly = false) {
    if (objectVictim) return true;
    const auto deadline = now + std::chrono::seconds(1);
    bool selectedRunning = false;
    for (const auto& [id, thread]: durableHomes) {
      const auto& home = *thread->home;
      if (home.reclaiming || settlingPlacements.contains(id) || (homeVictim && homeVictim->home == id) ||
          (matchingOnly && home.definition != route.open.definition) ||
          home.idleObjects.empty() || home.pressure.resetting() || home.admissionTurnDelayed ||
          now < home.databasePreferredUntil ||
          home.warmDefinition.starts_with(PLATFORM_DATABASE_COPY_PREFIX)) {
        continue;
      }
      if (needsPlacement && home.reservedTrees != 1) {
        // Evaluate placement after a root leaves. A full home can be a source of credit.
        auto candidate = durableCopyCandidate(id, now);
        --candidate.residentTrees;
        if (!server::chooseDurableCopy(
                std::span(&candidate, 1), route.open.definition, durablePlacement)) continue;
      }
      const bool running = home.load.hasRunningTurn();
      for (const auto& [tree, lastUse]: home.idleObjects) {
        if (objectVictim && std::tuple(running, lastUse, tree) >=
            std::tuple(selectedRunning, objectVictim->lastUse, objectVictim->tree)) continue;
        if (durableAdmission->isIdleTree(tree, id)) {
          objectVictim = ObjectRetirement{id, tree, lastUse, deadline};
          selectedRunning = running;
        }
      }
    }
    if (!objectVictim) return false;
    wake(durableHomes.at(objectVictim->home)->wake);
    return true;
  }

  // Called under durableRoutingMutex. Notify the one pre-dispatch claim when
  // its selected idle tree returns credit or loses retirement eligibility.
  void finishObjectRetirement(bool released) {
    objectVictim.reset();
    if (objectRetirementWaiter.get() != nullptr && objectRetirementWaiter->isWaiting())
      objectRetirementWaiter->fulfill(kj::mv(released));
    objectRetirementWaiter = nullptr;
  }

  // The routing lock is held. The home rechecks live actor state before it
  // fences the set, since the router only has each loop's idle snapshot.
  static bool homeRetirementCandidate(const Thread& thread) {
    const auto& home = *thread.home;
    return !home.definition.empty() && !home.stopping && !home.reclaiming && !home.releaseWarmCopy &&
        !home.pressure.resetting() && !home.admissionTurnDelayed && !home.load.hasRunningTurn() &&
        home.registeredTrees == 0 && home.reservedTrees == home.resident.size();
  }

  bool canReclaimHome(const Thread& thread) const {
    const auto& home = *thread.home;
    if (!homeRetirementCandidate(thread)) return false;
    const bool database = home.warmDefinition.starts_with(PLATFORM_DATABASE_COPY_PREFIX);
    if (database ? (home.reservedTrees != 0 && !home.databaseCanRetire)
                 : home.resident.size() != home.idleObjects.size()) return false;
    return std::ranges::all_of(home.resident, [&](uint64_t tree) {
      return durableAdmission->isIdleTree(tree, thread.homeId);
    });
  }

  std::optional<AdmissionTime> settlingObjectHomeCutoff(const Thread& thread, AdmissionTime now) const {
    const auto& home = *thread.home;
    if (now < home.databasePreferredUntil || !homeRetirementCandidate(thread) ||
        home.warmDefinition.starts_with(PLATFORM_DATABASE_COPY_PREFIX)) return std::nullopt;
    auto cutoff = now + std::chrono::seconds(1);
    bool settling = false;
    for (auto tree: home.resident) {
      if (auto deadline = durableAdmission->settlingDeadline(tree, thread.homeId, now)) {
        cutoff = std::min(cutoff, *deadline);
        settling = true;
      } else if (!home.idleObjects.contains(tree) || !durableAdmission->isIdleTree(tree, thread.homeId)) {
        return std::nullopt;
      }
    }
    return settling ? std::optional(cutoff) : std::nullopt;
  }

  std::optional<HomeRetirement> selectSettlingObjectHome(AdmissionTime now, bool includeIdle = false) const {
    std::optional<HomeRetirement> selected;
    for (const auto& [id, thread]: durableHomes) {
      const auto& home = *thread->home;
      if (settlingPlacements.contains(id) || (homeVictim && homeVictim->home == id) ||
          (databaseVictim && databaseVictim->home == id) || (objectVictim && objectVictim->home == id))
        continue;
      if (selected && durableHomes.at(selected->home)->home->lastUse <= home.lastUse) continue;
      auto cutoff = settlingObjectHomeCutoff(*thread, now);
      if (!cutoff && includeIdle && now >= home.databasePreferredUntil && canReclaimHome(*thread))
        cutoff = now + std::chrono::seconds(1);
      if (cutoff) selected = HomeRetirement{id, home.activity, *cutoff, false};
    }
    return selected;
  }

  void notifySettlingPlacement() {
    if (settlingWake.get() >= 0) wake(settlingWake.get());
  }

  // The generation and caller descriptor are fixed by the authenticated registration.
  // Keep the promised home reservation in the ledger until promotion or withdrawal.
  void releaseSettlingPlacementLocked(std::map<uint64_t, SettlingPlacement>::iterator claim) {
    durableAdmission->releaseAuxiliary(claim->second.waiter);
    if (claim->second.phase == SettlingPlacement::Phase::AVAILABLE)
      durableAdmission->releaseAuxiliary(HOME_RESERVATION);
    settlingPlacements.erase(claim);
    notifySettlingPlacement();
  }

  void invalidateSettlingPlacementLocked(uint64_t home) {
    auto claim = settlingPlacements.find(home);
    if (claim != settlingPlacements.end() && claim->second.phase == SettlingPlacement::Phase::WAITING) {
      claim->second.phase = SettlingPlacement::Phase::LOST;
      notifySettlingPlacement();
    }
  }

  void cancelSettlingPlacement(uint64_t home, int fd) {
    std::lock_guard lock(durableRoutingMutex);
    if (home == UNASSIGNED_SETTLING_HOME) {
      auto waiting = reclamationRegistrations.find(fd);
      if (waiting != reclamationRegistrations.end()) {
        durableAdmission->releaseAuxiliary(waiting->second.waiter);
        reclamationRegistrations.erase(waiting);
      }
      return;
    }
    auto claim = settlingPlacements.find(home);
    if (claim != settlingPlacements.end() && claim->second.fd == fd)
      releaseSettlingPlacementLocked(claim);
  }

  std::optional<AdmissionTime> settlingPlacementDeadline() {
    std::lock_guard lock(durableRoutingMutex);
    std::optional<AdmissionTime> earliest;
    for (const auto& [_, claim]: settlingPlacements) {
      auto deadline = claim.phase == SettlingPlacement::Phase::WAITING ? claim.home.deadline : claim.deadline;
      if (!earliest || deadline < *earliest) earliest = deadline;
    }
    for (const auto& [_, waiting]: reclamationRegistrations) {
      if (!earliest || waiting.deadline < *earliest) earliest = waiting.deadline;
    }
    return earliest;
  }

  bool requestHomeRetirement(server::DurableAdmission::Time now, bool database, bool needsCopyCredit) {
    if (homeVictim || (database && databaseVictim) ||
        std::ranges::any_of(durableHomes, [](const auto& entry) {
      return entry.second->home->stopping || entry.second->home->releaseWarmCopy;
    })) return true;
    Thread* oldest = nullptr;
    for (const auto& [id, thread]: durableHomes) {
      if ((databaseVictim && databaseVictim->home == id) ||
          (objectVictim && objectVictim->home == id) || settlingPlacements.contains(id) ||
          now < thread->home->databasePreferredUntil || !canReclaimHome(*thread)) continue;
      if (oldest == nullptr || thread->home->lastUse < oldest->home->lastUse) {
        oldest = thread.get();
      }
    }
    if (oldest == nullptr) return false;
    // Reuse the database replacement path when the oldest home is already a
    // database. It preserves the preference given to the retiring copy's credit.
    if (database && oldest->home->warmDefinition.starts_with(PLATFORM_DATABASE_COPY_PREFIX) &&
        requestDatabaseRetirement(now, needsCopyCredit, oldest->homeId)) {
      databaseVictim->preferDatabase = true;
      return true;
    }
    homeVictim = HomeRetirement{oldest->homeId, oldest->home->activity,
      now + std::chrono::seconds(1), database};
    wake(oldest->wake);
    return true;
  }

  bool fenceHome(const HomeRetirement& selected, server::DurableAdmission::Time now) {
    auto& thread = *durableHomes.at(selected.home);
    auto& home = *thread.home;
    if (now >= selected.deadline ||
        selected.activity != home.activity || !canReclaimHome(thread)) return false;
    // A database replacement waits for the exclusive copy's reservation to
    // return, or for its existing retirement deadline to expire.
    if (selected.forDatabase && !databaseVictim &&
        home.warmDefinition.starts_with(PLATFORM_DATABASE_COPY_PREFIX)) {
      requestDatabaseRetirement(now, false, selected.home);
    }
    for (auto tree: home.resident) {
      KJ_ASSERT(durableAdmission->stopIdleTree(tree, selected.home));
    }
    home.reclaiming = true;
    return true;
  }

  enum class HomePlacement { PLACED, RELEASING_WARM_COPY, REFUSED };

  // The accept loop holds placement and admission together before acknowledging a connection.
  HomePlacement reserveDurableHome(
      const DurableRoute &route, server::DurableAdmission::Ticket ticket, bool database,
      server::DurableAdmission::Time now, const char*& refusal, std::optional<uint64_t> expectedHome = std::nullopt) {
    auto assigned = durableAdmission->homeFor(ticket.tree);
    if (!assigned) {
      auto* binding = findDurableRegistration(route.key, now);
      if (binding && (binding->open != route.open || (expectedHome && binding->home != *expectedHome))) {
        refusal = "home-changed";
        return HomePlacement::REFUSED;
      }
      if (binding) {
        assigned = binding->home;
      } else if (expectedHome) {
        if (!canPlaceDurableOnHome(route, database, *expectedHome, now)) {
          refusal = "home-changed";
          return HomePlacement::REFUSED;
        }
        assigned = expectedHome;
      } else {
        assigned = findDurableHome(route, database, now);
      }
      bool cold = true;
      bool replaceOnOwner = false;
      if (assigned) {
        auto& thread = *durableHomes.at(*assigned);
        auto& home = *thread.home;
        cold = home.reservedTrees == 0 && home.warmDefinition != route.open.definition;
        const bool replacesWarmCopy = cold && !home.warmDefinition.empty();
        replaceOnOwner = replacesWarmCopy && expectedHome.has_value();
        if (home.releaseWarmCopy || (replacesWarmCopy && !replaceOnOwner)) {
          // Drop the old isolate on its owner before charging its replacement.
          if (!home.releaseWarmCopy) {
            home.releaseWarmCopy = true;
            wake(thread.wake);
          }
          return HomePlacement::RELEASING_WARM_COPY;
        }
      }
      std::shared_ptr<ResourceReservation> preparation;
      // A native open already runs on the selected home. Once it has claimed
      // the empty home, getDurableWorker can release the old isolate before
      // loadDurableWorker reserves a new copy. Legacy admission runs elsewhere.
      if (maxDurableHomes != 0 && cold && !replaceOnOwner) {
        if (!assigned && !canStartDurableHome(database, now, refusal)) return HomePlacement::REFUSED;
        preparation = std::make_shared<ResourceReservation>(resources, 0, database);
        if (!preparation->registerPreparation(nullptr, &refusal)) {
          if (!database || !databaseRoutingReplacement ||
              now >= databaseRoutingReplacementUntil ||
              !preparation->registerPreparation(databaseRoutingReplacement.get(), &refusal)) {
            return HomePlacement::REFUSED;
          }
        }
      }
      if (!assigned) {
        if (maxDurableHomes == 0) return HomePlacement::REFUSED;
        assigned = startDurableHome(refusal);
        if (!assigned) return HomePlacement::REFUSED;
      }
      auto& home = *durableHomes.at(*assigned)->home;
      if (preparation) home.preparation = std::move(preparation);
      home.definition = route.open.definition;
      home.databasePreferredUntil = {};
      KJ_ASSERT(durableAdmission->publishHome(ticket.tree, *assigned));
      ++home.reservedTrees;
      if (binding) {
        releaseDurableRegistration(*binding);
        durableRegistrations.erase(route.key);
      }
    }
    auto& home = *durableHomes.at(*assigned)->home;
    if (home.pressure.resetting() || home.reclaiming) return HomePlacement::REFUSED;
    ++home.activity;
    invalidateSettlingPlacementLocked(*assigned);
    return HomePlacement::PLACED;
  }

  server::DurableAdmission::Result queueDurable(
      const DurableRoute &route, uint64_t bytes, server::DurableAdmission::Time deadline,
      std::optional<server::DurableAdmission::Time> at = std::nullopt) {
    using Admission = server::DurableAdmission;
    if (!ready.load(std::memory_order_acquire)) {
      return {.status = Admission::Status::OVERLOADED, .refusal = "starting"};
    }
    const bool database = route.open.className == "SqlDatabase" &&
        route.open.definition.starts_with(PLATFORM_DATABASE_COPY_PREFIX);
    std::lock_guard lock(durableRoutingMutex);
    const auto now = at ? *at : Admission::Clock::now();
    reapDurableHomes(now);
    auto result = durableAdmission->queue(
        route.key, route.open, bytes, deadline, now, database, true);
    bool needsPlacement = false;
    const char* refusal = nullptr;
    const auto placement = result.ticket ? reserveDurableHome(route, *result.ticket, database, now, refusal)
                                         : HomePlacement::PLACED;
    if (placement != HomePlacement::PLACED) {
      needsPlacement = result.needsHome;
      KJ_ASSERT(durableAdmission->refuseWaiting(*result.ticket, !needsPlacement));
      durableAdmission->releaseUnassigned(result.ticket->tree);
      if (placement == HomePlacement::RELEASING_WARM_COPY) {
        return {.status = Admission::Status::RETIRING};
      }
      result = {.status = Admission::Status::OVERLOADED, .newTreeCapacityRefused = result.needsHome,
        .refusal = refusal != nullptr ? refusal : "home-placement"};
    } else if (database && result.ticket && result.needsHome) {
      durableAdmission->claimDatabaseTree();
      databaseHomePreferredUntil = {};
    }
    if (result.newTreeCapacityRefused) {
      // The pre-dispatch retry waits for idle retirement on its original lease.
      const bool lackingHome = needsPlacement || !findDurableHome(route, database, now);
      const bool retiringTree = database ? (!needsPlacement && requestDatabaseRetirement(now, false))
          : requestObjectRetirement(route, now, lackingHome, needsPlacement);
      const bool needsCopyCredit = refusal != nullptr && std::string_view(refusal).starts_with("copy-");
      if (retiringTree || (lackingHome && requestHomeRetirement(now, database, needsCopyCredit))) {
        return {.status = Admission::Status::RETIRING, .refusal = result.refusal};
      }
      if (lackingHome && refusal != nullptr &&
          std::string_view(refusal) == "home-ceiling" && selectSettlingObjectHome(now)) {
        // Object and database placements can wait for an answered object home
        // on their original lease. The home still needs confirmed retirement.
        ++homeResponseSettlingRetries;
        return {.status = Admission::Status::RETIRING, .refusal = "home-response-settling"};
      }
      if (refusal != nullptr) {
        lastHomeRefusal = refusal;
        ++homeRefusals;
      }
      durableAdmission->recordOverload();
    }
    if (result.status == Admission::Status::OVERLOADED) lastDurableRefusal = result.refusal;
    return result;
  }

  // The connection already owns a home reservation. Only that home reads RPC bytes.
  bool handoffDurable(int fd,
      DurableRoute &route,
      server::DurableAdmission::Ticket ticket,
      server::DurableAdmission::Time deadline) {
    if (!ready.load(std::memory_order_acquire)) return false;
    std::lock_guard lock(durableRoutingMutex);
    if (deadline <= server::DurableAdmission::Clock::now()) return false;
    auto assigned = durableAdmission->homeFor(ticket.tree);
    if (!assigned) return false;
    auto &thread = *durableHomes.at(*assigned);
    if (thread.home->pressure.resetting()) return false;
    thread.home->incoming.push_back({kj::AutoCloseFd(fd), std::move(route), ticket, deadline});
    wake(thread.wake);
    return true;
  }

  void publishDurableRoot(uint64_t homeId, uint64_t tree) {
    std::lock_guard lock(durableRoutingMutex);
    KJ_ASSERT(durableAdmission->homeFor(tree) == homeId);
    durableHomes.at(homeId)->home->resident.insert(tree);
  }

  void markDurableSocket(ThreadState& state, server::DurableAdmission::Ticket ticket,
      const std::shared_ptr<DurableAttemptScope>& session) {
    auto& root = state.durableRoots.at(ticket.tree);
    std::lock_guard lock(durableRoutingMutex);
    KJ_REQUIRE(durableAdmission->markSocket(ticket, state.durableHome), "the durable tree is closing");
    KJ_ASSERT(root.sockets.emplace(ticket.event, session).second);
    root.idle->eventFinished(durableIdleNow());
  }

  bool finishDurable(server::DurableAdmission::Ticket ticket, bool databaseCanRetire = false,
      std::optional<server::DurableAdmission::Time> objectLastUse = std::nullopt) {
    std::lock_guard lock(durableRoutingMutex);
    durableAdmission->cancel(ticket);
    wakeDurableTree(ticket.tree);
    auto assigned = durableAdmission->homeFor(ticket.tree);
    if (!assigned) {
      durableAdmission->releaseUnassigned(ticket.tree);
      return false;
    }
    const auto finished = durableAdmission->complete(ticket, *assigned);
    auto& thread = *durableHomes.at(*assigned);
    if (settlingPlacements.contains(*assigned)) wake(thread.wake);
    auto &home = *thread.home;
    if (home.resident.contains(ticket.tree)) {
      if (finished) {
        home.lastUse = kj::max(home.lastUse,
            objectLastUse.value_or(server::DurableAdmission::Clock::now()));
      }
      if (finished && home.warmDefinition.starts_with(PLATFORM_DATABASE_COPY_PREFIX)) {
        home.databaseLastUse = nowNs();
        home.databaseCanRetire = databaseCanRetire;
      } else if (finished) {
        if (objectLastUse) {
          home.idleObjects.insert_or_assign(ticket.tree, *objectLastUse);
        } else {
          home.idleObjects.erase(ticket.tree);
        }
      }
      return finished;
    }
    if (!durableAdmission->stopIdleTree(ticket.tree, *assigned))
      return finished;
    KJ_ASSERT(durableAdmission->releaseTree(ticket.tree, *assigned));
    if (--home.reservedTrees == 0) {
      home.preparation.reset();
      home.definition = home.warmDefinition;
    }
    return finished;
  }

  // durableRoutingMutex is held while checking the FIFO and installing or
  // waking a waiter. Fulfillment just posts to the home loop.
  void wakeDurableTree(uint64_t tree) {
    auto at = durableWaiters.find(tree);
    if (at == durableWaiters.end()) return;
    for (auto &[event, signal]: at->second) {
      if (signal->isWaiting()) signal->fulfill();
    }
    durableWaiters.erase(at);
  }

  kj::Promise<void> admitDurableEvent(ThreadState &state, const DurableRoute &route,
      server::DurableAdmission::Ticket ticket, bool platformDatabase) {
    using Admission = server::DurableAdmission;
    for (;;) {
      auto signal = kj::newPromiseAndCrossThreadFulfiller<void>();
      {
        std::lock_guard lock(durableRoutingMutex);
        auto first = durableAdmission->next(ticket.tree);
        if (!first.has_value() || durableAdmission->homeFor(ticket.tree) != state.durableHome) {
          kj::throwRecoverableException(jsg::tagCoworkerdRpcError(
              KJ_EXCEPTION(OVERLOADED, "durable object reset is draining"), "DO_UNAVAILABLE"));
        }
        // Let the previous database response leave its home before the next
        // synchronous query can block that home's event loop.
        if (first == ticket && !(platformDatabase && durableAdmission->hasActiveEvent(ticket.tree))) {
          const auto delivery = durableAdmission->begin(
              ticket, state.durableHome, route.key, route.open, Admission::Clock::now());
          if (delivery == Admission::Delivery::EXPIRED) {
            kj::throwRecoverableException(jsg::tagCoworkerdRpcError(
                KJ_EXCEPTION(OVERLOADED, "durable routing lease expired"), "LEASE_EXPIRED"));
          }
          KJ_REQUIRE(delivery == Admission::Delivery::ACCEPTED, "durable event identity changed");
          wakeDurableTree(ticket.tree);
          co_return;
        }
        durableWaiters[ticket.tree].emplace(ticket.event, kj::mv(signal.fulfiller));
      }
      KJ_DEFER({
        std::lock_guard lock(durableRoutingMutex);
        auto at = durableWaiters.find(ticket.tree);
        if (at != durableWaiters.end()) {
          at->second.erase(ticket.event);
          if (at->second.empty()) durableWaiters.erase(at);
        }
      });
      co_await signal.promise;
    }
  }

  void settleDurableAttempt(ThreadState& state, server::DurableAdmission::Ticket ticket, bool database) {
    auto root = state.durableRoots.find(ticket.tree);
    const auto now = durableIdleNow();
    const bool canRetire = root != state.durableRoots.end() && canRetireAtAdmission(root->second);
    const auto objectLastUse = !database && canRetire ? std::optional(now) : std::nullopt;
    if (finishDurable(ticket, database && canRetire, objectLastUse)) {
      if (root != state.durableRoots.end() && !root->second.resetting) {
        root->second.sockets.erase(ticket.event);
        root->second.idle->eventFinished(now);
      }
    }
  }

  void detachDurableForeground(ThreadState &state,
      server::DurableAdmission::Ticket ticket,
      std::optional<server::DurableAdmission::Resources> &foreground,
      server::DurableIdleLifecycle::Time now = durableIdleNow()) {
    if (foreground) return;
    auto root = state.durableRoots.find(ticket.tree);
    if (root == state.durableRoots.end() || root->second.resetting || root->second.closeRequested)
      return;
    std::lock_guard lock(durableRoutingMutex);
    foreground = durableAdmission->detachForeground(ticket, state.durableHome);
    if (!foreground) return;
    durableRetainedAttemptBytes += foreground->memory;
    ++durableDetachedAttempts;
    root->second.idle->eventFinished(now);
    wakeDurableTree(ticket.tree);
    if (settlingPlacements.contains(state.durableHome))
      wake(durableHomes.at(state.durableHome)->wake);
  }

  static kj::Promise<void> holdAnsweredForTest(kj::Timer& timer) {
    const auto deadline = timer.now() + 10 * kj::SECONDS;
    while (timer.now() < deadline && readDurableLifecycleSetting("hold-response-session") != 0)
      co_await timer.atTime(threaded::deadlineAfter(5 * kj::MILLISECONDS));
  }

  kj::Promise<void> startDurableSession(ThreadState &state, DurableIncoming call) {
    const bool database = call.route.open.definition.starts_with(PLATFORM_DATABASE_COPY_PREFIX);
    KJ_DEFER(settleDurableAttempt(state, call.ticket, database));
    // Runs before the release above: an event this session was still preparing ends here,
    // and with it the waiter it has on a cold load.
    auto scope = std::make_shared<DurableAttemptScope>();
    auto& attempts = state.durableAttempts[call.ticket.tree];
    KJ_ASSERT(attempts.emplace(call.ticket.event, scope).second);
    KJ_DEFER({
      attempts.erase(call.ticket.event);
      if (attempts.empty()) state.durableAttempts.erase(call.ticket.tree);
      scope->ended = true;
      scope->preparing.cancel("durable session ended before its event was prepared");
    });
    const auto liveNow = server::DurableAdmission::Clock::now();
    const auto expires = threaded::executionDeadline(
        call.deadline, liveNow, kj::systemPreciseMonotonicClock().now());
    const auto remaining = std::chrono::duration_cast<std::chrono::nanoseconds>(call.deadline - liveNow);
    if (remaining.count() <= 0) co_return;
    durableHomeSessions.fetch_add(1);
    KJ_DEFER(durableHomeSessions.fetch_sub(1));
    const auto socketFd = call.socket.get();
    auto stream = state.io.lowLevelProvider->wrapSocketFd(kj::mv(call.socket));
    auto accepted = kj::newPromiseAndFulfiller<void>();
    capnp::TwoPartyServer session(kj::heap<DurableBootstrap>(
        *this, state, std::move(call.route), call.ticket, kj::mv(accepted.fulfiller), scope, socketFd));
    auto disconnected = session.accept(*stream).fork();
    try {
      auto serving =
          state.io.provider->getTimer()
              .timeoutAt(expires, kj::mv(accepted.promise))
              .exclusiveJoin(disconnected.addBranch())
              .then([&disconnected] { return disconnected.addBranch(); });
      // The membrane keeps streams and capabilities alive independently of
      // the timer for the unanswered open.
      co_await scope->running.wrap(kj::mv(serving));
      co_await holdAnsweredForTest(state.io.provider->getTimer());
    } catch (const kj::Exception &error) {
      reportDurableFailureForTest("session", error);
    }
  }

  void beginDurableReset(ThreadState &state, uint64_t tree, const kj::Exception &reason) {
    auto root = state.durableRoots.find(tree);
    if (root == state.durableRoots.end() || root->second.resetting) return;
    root->second.resetting = true;
    durableTreeResets.fetch_add(1);
    {
      std::lock_guard lock(durableRoutingMutex);
      KJ_ASSERT(durableAdmission->beginReset(tree, state.durableHome));
      wakeDurableTree(tree);
    }
    auto code = reason.getDetail(jsg::COWORKERD_CODE_DETAIL_ID).map([](auto bytes) {
      return kj::str(bytes.asChars());
    });
    root->second.notifyReset(code.orDefault(kj::String()));
    if (code == kj::none || KJ_ASSERT_NONNULL(code) != "DO_CODE_UPDATED"_kj) return;
    // Give failed calls a chance to return the actor's typed exception before
    // closing capabilities that still hold the drained definition. Resource
    // resets leave the regular typed-error path in charge of their sessions.
    state.tasks.add(state.io.provider->getTimer()
                        .atTime(threaded::deadlineAfter(100 * kj::MILLISECONDS))
                        .then([&state, tree, reason = reason.clone()] {
      const auto at = state.durableAttempts.find(tree);
      if (at == state.durableAttempts.end()) return;
      std::vector<std::shared_ptr<DurableAttemptScope>> attempts;
      for (const auto &[event, reference]: at->second) {
        if (auto attempt = reference.lock()) attempts.push_back(std::move(attempt));
      }
      for (const auto& attempt: attempts) attempt->cancelRunning(reason);
    }));
  }

  static bool canRetireAtAdmission(ThreadState::DurableRoot &root, bool responseCompleting = false) {
    if (root.resetting || root.closeRequested || root.idleClosing || root.admissionClosing ||
        root.adopting ||
        root.parking != kj::none || root.parked != kj::none || root.idle->hasPending() ||
        !root.sockets.empty() || root.actor->getNonHibernatableWebSocketCount()->count > 0 ||
        root.facetHasOrdinaryWebSocket() || (root.nodeSockets && root.hasLocalSockets()) ||
        root.facetsBusy(true)) {
      return false;
    }
    KJ_IF_SOME(context, root.actor->getIoContext()) {
      if (!responseCompleting && context.hasCurrentIncomingRequest()) return false;
    }
    return true;
  }

  bool markDurableResponse(ThreadState& state, server::DurableAdmission::Ticket ticket,
      server::DurableAdmission::Time completed, ExecutionStart* execution = nullptr) {
    auto root = state.durableRoots.find(ticket.tree);
    if (root == state.durableRoots.end() || !canRetireAtAdmission(root->second, true)) return false;
    // The fixture releases its gate before the home removes the event. Keep
    // the test mark on the event until finishDurable removes it under this lock.
    const bool holdResponseForTest = readDurableLifecycleSetting("hold-response-session") != 0;
    if (execution && holdResponseForTest) execution->holdAnsweredForTest = true;
    std::lock_guard lock(durableRoutingMutex);
    durableAdmission->markResponseComplete(ticket, state.durableHome, completed, holdResponseForTest);
    return true;
  }

  // The caller holds the routing lock across the last check and the stop.
  bool stopDurableIdleTree(uint64_t tree, uint64_t homeId, bool closeSocketSessions,
      const DatabaseRetirement* selected,
      std::optional<server::DurableAdmission::Time> at = std::nullopt) {
    if (selected &&
        (!databaseVictim || databaseVictim->tree != tree ||
            databaseVictim->deadline != selected->deadline ||
            (at ? *at : server::DurableAdmission::Clock::now()) >= selected->deadline ||
            durableHomes.at(homeId)->home->databaseLastUse != selected->lastUse ||
            !durableAdmission->isIdleTree(tree, homeId))) {
      return false;
    }
    return closeSocketSessions ? durableAdmission->stopIdleTreeWithSockets(tree, homeId)
                               : durableAdmission->stopIdleTree(tree, homeId);
  }

  // The home has just rechecked actor state. Under the routing lock, also rule out calls
  // queued since selection and candidates whose idle observation has changed.
  bool stopObjectAdmissionVictim(const ObjectRetirement& selected,
      server::DurableAdmission::Time now) {
    if (objectVictim != selected || now >= selected.deadline) return false;
    const auto& idle = durableHomes.at(selected.home)->home->idleObjects;
    const auto found = idle.find(selected.tree);
    return found != idle.end() && found->second == selected.lastUse &&
        durableAdmission->isIdleTree(selected.tree, selected.home) &&
        durableAdmission->stopIdleTree(selected.tree, selected.home);
  }

  // Called under the routing lock after dropping the actor. Ordinary admission
  // retirement waits for the home's WAL registrations up to its deadline.
  bool releaseDurableTree(uint64_t tree, uint64_t homeId, bool admissionClosing) {
    KJ_ASSERT(durableAdmission->releaseTree(tree, homeId));
    if (admissionClosing && databaseVictim && databaseVictim->tree == tree &&
        databaseVictim->preferDatabase) {
      // Keep the tree credit while the reservation is still returning. The
      // completion pass shortens this to the same retry window as the home.
      durableAdmission->preferDatabaseTree(databaseVictim->deadline + DATABASE_ADMISSION_GRACE);
      databaseVictim->treePreferred = true;
    }
    auto &home = *durableHomes.at(homeId)->home;
    home.resident.erase(tree);
    home.idleObjects.erase(tree);
    if (objectVictim && objectVictim->tree == tree) finishObjectRetirement(true);
    if (admissionClosing) durableAdmissionRetirements.fetch_add(1);
    home.databaseCanRetire = false;
    home.databaseLastUse = 0;
    if (--home.reservedTrees == 0) {
      home.preparation.reset();
      home.definition = home.warmDefinition;
    }
    return home.resident.empty();
  }

  void waitForAdmissionWal(ThreadState& state, uint64_t tree,
      std::shared_ptr<DurableTreeContext> context,
      server::DurableAdmission::Time now = server::DurableAdmission::Clock::now()) {
    const auto deadline = now + OBJECT_ADMISSION_WAL_WAIT;
    KJ_ASSERT(state.admissionWalClosing.emplace(
        tree, ThreadState::AdmissionWalClose{std::move(context), deadline}).second);
    std::lock_guard lock(durableRoutingMutex);
    if (objectVictim && objectVictim->tree == tree) {
      objectVictim->awaitingWal = true;
      objectVictim->deadline = deadline;
    }
  }

  void releaseClosedAdmissionTrees(ThreadState& state,
      server::DurableAdmission::Time now = server::DurableAdmission::Clock::now()) {
    for (auto it = state.admissionWalClosing.begin(); it != state.admissionWalClosing.end();) {
      const auto current = it++;
      const auto tree = current->first;
      const auto& close = current->second;
      const bool walPending = hasDurableWalRegistrations(*close.context);
      {
        std::lock_guard lock(durableRoutingMutex);
        // The accept loop can release the same tree at the deadline.
        if (durableAdmission->homeFor(tree) == state.durableHome) {
          if (walPending && now < close.deadline) continue;
          if (walPending) {
            durableAdmissionWalTimeouts.fetch_add(1);
            if (objectVictim && objectVictim->tree == tree) finishObjectRetirement(false);
            auto claim = settlingPlacements.find(state.durableHome);
            if (claim != settlingPlacements.end() && claim->second.phase == SettlingPlacement::Phase::FENCED) {
              claim->second.phase = SettlingPlacement::Phase::LOST;
              notifySettlingPlacement();
            }
          }
          // On normal close the home published walFull before returning routing credit.
          if (releaseDurableTree(tree, state.durableHome, true)) {
            state.durableSlot->lastUseNs.store(nowNs());
          }
        }
      }
      state.admissionWalClosing.erase(current);
    }
  }

  void retireIdleDurableRoots(
      ThreadState &state, server::DurableIdleLifecycle::Time now = durableIdleNow()) {
    if (state.durableSlot && state.durableSlot->limits->memoryState->load() == LimitCause::MEMORY &&
        readDurableLifecycleSetting("hold-copy-reset") != 0)
      return;
    const auto homeId = state.durableHome;
    const auto [victim, selectedObject, homeWake] = [&] {
      std::lock_guard lock(durableRoutingMutex);
      auto& thread = *durableHomes.at(homeId);
      auto& home = *thread.home;
      home.admissionTurnDelayed = false;
      const auto fence = [&](const HomeRetirement& selected, AdmissionTime at) {
        if (state.durableRoots.size() != home.resident.size() ||
            !std::ranges::all_of(state.durableRoots, [](auto& root) {
              return canRetireAtAdmission(root.second);
            }) || !fenceHome(selected, at)) return false;
        for (auto& [_, root]: state.durableRoots) root.admissionClosing = true;
        return true;
      };
      const auto at = server::DurableAdmission::Clock::now();
      if (auto claim = settlingPlacements.find(homeId); claim != settlingPlacements.end() &&
          claim->second.phase == SettlingPlacement::Phase::WAITING) {
        auto& waiting = claim->second;
        if (fence(waiting.home, at)) {
          waiting.phase = SettlingPlacement::Phase::FENCED;
          notifySettlingPlacement();
        } else if (home.activity != waiting.home.activity || at >= waiting.home.deadline ||
            !settlingObjectHomeCutoff(thread, at)) {
          waiting.phase = SettlingPlacement::Phase::LOST;
          notifySettlingPlacement();
        }
      }
      if (homeVictim && homeVictim->home == homeId && !home.reclaiming && !fence(*homeVictim, at))
        homeVictim.reset();
      return std::tuple(
          databaseVictim && databaseVictim->home == homeId ? databaseVictim : std::nullopt,
          objectVictim && objectVictim->home == homeId ? objectVictim : std::nullopt,
          thread.wake);
    }();
    KJ_DEFER(if (selectedObject && !selectedObject->awaitingWal) {
      const auto root = state.durableRoots.find(selectedObject->tree);
      if (root == state.durableRoots.end() || !root->second.admissionClosing) {
        std::lock_guard lock(durableRoutingMutex);
        if (objectVictim == selectedObject) finishObjectRetirement(false);
      }
    });
    KJ_DEFER(if (victim) {
      const auto root = state.durableRoots.find(victim->tree);
      const bool hasTree = root != state.durableRoots.end();
      std::lock_guard lock(durableRoutingMutex);
      if (databaseVictim && databaseVictim->tree == victim->tree &&
          databaseVictim->deadline == victim->deadline) {
        const auto now = server::DurableAdmission::Clock::now();
        finishDatabaseRetirement(
            victim->outcome(now, hasTree, hasTree && root->second.admissionClosing), now);
      }
    });
    if (!state.durableSlot) return;
    auto &memory = *state.durableSlot->limits->memory;
    const auto accounted = [&] { return memory.heap.load() + memory.external.load(); };
    const auto placementLimit = kj::min(durablePlacement.placementBytes, memory.maximum * 3 / 4);
    const bool pressured = accounted() >= placementLimit;
    bool reclaimed = false;
    const bool database = state.durableSlot->planRevision.starts_with(PLATFORM_DATABASE_COPY_PREFIX);
    std::map<uint64_t, server::DurableAdmission::Time> idleObjects;
    for (auto it = state.durableRoots.begin(); it != state.durableRoots.end();) {
      auto current = it++;
      using Decision = server::DurableIdleLifecycle::Decision;
      auto& root = current->second;
      auto& actor = *root.actor;
      const auto tree = current->first;
      const bool canRetire = canRetireAtAdmission(root);
      const bool forDatabaseAdmission = victim && victim->tree == tree;
      const bool forObjectAdmission = selectedObject && selectedObject->tree == tree &&
          (root.admissionClosing || canRetire);
      const bool forAdmission = forDatabaseAdmission || forObjectAdmission || root.admissionClosing;
      if (forDatabaseAdmission && !root.admissionClosing && !canRetire) continue;
      if (root.adopting) continue;
      if (root.parking != kj::none && root.parked == kj::none) continue;
      KJ_IF_SOME(parked, root.parked) {
        root.parking = kj::none;
        if (!parked) {
          root.parked = kj::none;
          root.cancelExpiredWork = false;
          root.admissionClosing = false;
          if (!root.resetting && !root.closeRequested) {
            std::lock_guard lock(durableRoutingMutex);
            KJ_ASSERT(durableAdmission->resumeIdleTree(current->first, homeId));
            if (root.availability) {
              root.availability->notification.fulfiller->fulfill(true);
              root.availability.reset();
            }
            root.idle->eventFinished(now);
            continue;
          }
        }
      }
      const bool explicitClose = root.resetting || root.closeRequested || root.idleClosing;
      const bool ordinarySocket = !root.sockets.empty() ||
          actor.getNonHibernatableWebSocketCount()->count > 0 || root.facetHasOrdinaryWebSocket() ||
          (root.nodeSockets && root.hasLocalSockets());
      auto decision = Decision::RETIRE;
      if (!explicitClose) {
        if (root.parked == kj::none)
          decision = root.idle->check(now, ordinarySocket,
              pressured || forAdmission || root.admissionClosing);
        else if (root.cancelExpiredWork)
          decision = Decision::CANCEL_PENDING;
      }
      if (decision == Decision::WAIT) {
        const auto idleSince = root.idle->idleSince();
        if (root.sqliteTrimmedForIdleSince != idleSince &&
            root.idle->idleFor(now, std::chrono::seconds(1))) {
          trimIdleObjectSqlite(*root.tree);
          root.sqliteTrimmedForIdleSince = idleSince;
        }
        if (!database && canRetire) idleObjects.emplace(tree, root.idle->idleSince());
        continue;
      }
      const bool cancelPending = decision == Decision::CANCEL_PENDING;
      const bool closeSocketSessions = !root.sockets.empty() && !root.resetting && !root.idleClosing;
      if (root.resetting || root.idleClosing) root.stopFacets(nullptr);
      // An ordinary socket's session may itself own a facet. Once the
      // admission table has ruled out other active events, abort these
      // sessions after parking, then wait for the facets to close.
      if (!closeSocketSessions && !cancelPending && root.facetsBusy(!ordinarySocket)) continue;
      if (!cancelPending && !ordinarySocket) {
        KJ_IF_SOME(context, actor.getIoContext()) {
          if (context.hasCurrentIncomingRequest()) continue;
        }
      }
      {
        std::lock_guard lock(durableRoutingMutex);
        if (forObjectAdmission && !root.admissionClosing) {
          if (!stopObjectAdmissionVictim(*selectedObject, server::DurableAdmission::Clock::now())) {
            idleObjects.emplace(tree, root.idle->idleSince());
            continue;
          }
        } else {
          const auto* selected = forDatabaseAdmission && !root.admissionClosing ? &*victim : nullptr;
          if (!stopDurableIdleTree(tree, homeId, closeSocketSessions, selected)) continue;
        }
        if (forAdmission) root.admissionClosing = true;
      }
      // Park the whole object's node transports before canceling I/O or
      // closing standard sockets. The abort would break the actor and make
      // its attachments inaccessible to the parking RPC.
      if (!explicitClose && root.parked == kj::none && root.nodeSockets) {
        root.cancelExpiredWork = cancelPending;
        root.parking = root.parkSockets()
                           .then([this, &state, &root, tree, forAdmission, homeWake](
                                     SocketParkResult result) {
          if (result == SocketParkResult::UNKNOWN && !root.resetting) {
            auto reason =
                KJ_EXCEPTION(DISCONNECTED, "Durable Object could not confirm WebSocket parking.");
            beginDurableReset(state, tree, reason);
            root.actor->abort(kj::mv(reason));
          }
          root.parked = result == SocketParkResult::PARKED;
          if (forAdmission) wake(homeWake);
        }, [&root, homeWake, forAdmission](kj::Exception &&exception) {
          reportDurableFailureForTest("WebSocket parking", exception);
          root.parked = false;
          if (forAdmission) wake(homeWake);
        }).eagerlyEvaluate(nullptr);
        continue;
      }
      if (closeSocketSessions) {
        std::vector<std::shared_ptr<DurableAttemptScope>> sockets;
        for (const auto& [event, reference]: root.sockets) {
          if (auto socket = reference.lock()) sockets.push_back(std::move(socket));
        }
        for (const auto& session: sockets) {
          session->cancelRunning(KJ_EXCEPTION(DISCONNECTED, "the durable socket's object was retired"));
        }
      }
      if (cancelPending || closeSocketSessions || (!explicitClose && ordinarySocket)) {
        if (!explicitClose) root.idleClosing = true;
        root.stopFacets(nullptr);
        actor.abort(KJ_EXCEPTION(DISCONNECTED, "Durable Object retired after its idle deadline."));
        continue;
      }
      const bool admissionClosing = root.admissionClosing;
      const bool waitForWal = admissionClosing && !database;
      auto closingTree = waitForWal ? root.tree : nullptr;
      if (!admissionClosing && (!explicitClose || root.idleClosing)) {
        if (pressured && !root.idleClosing) {
          durablePressureRetirements.fetch_add(1);
          reclaimed = true;
        } else {
          durableIdleRetirements.fetch_add(1);
        }
      }
      if (current->second.resetting && memory.durableProcessPressure.load()) reclaimed = true;
      if (!explicitClose || root.idleClosing || admissionClosing) {
        state.retiredActors = true;
      }
      current->second.stopFacets(nullptr);
      actor.shutdown(0);
      if (root.availability) root.availability->notification.fulfiller->fulfill(!root.closeRequested);
      state.durableRoots.erase(current);
      if (waitForWal) {
        waitForAdmissionWal(state, tree, std::move(closingTree));
      } else {
        std::lock_guard lock(durableRoutingMutex);
        if (releaseDurableTree(tree, homeId, admissionClosing))
          state.durableSlot->lastUseNs.store(nowNs());
      }
    }
    releaseClosedAdmissionTrees(state);
    const bool databaseCanRetire = database && state.durableRoots.size() == 1 &&
        canRetireAtAdmission(state.durableRoots.begin()->second);
    const bool closingForAdmission =
        std::ranges::any_of(state.durableRoots, [](const auto& root) {
      return root.second.admissionClosing;
    }) || !state.admissionWalClosing.empty();
    using Action = server::DurablePressure::Action;
    const auto samplePressure = [&](auto &home, bool onlyIfRelieved) {
      home.heapBytes = memory.heap.load();
      home.memory = home.heapBytes + memory.external.load();
      if (memory.cause->load() == LimitCause::MEMORY) return home.pressure.invalidate();
      const bool rejectedGrowth = memory.durableProcessPressure.load();
      const bool abovePlacement = home.memory >= placementLimit || rejectedGrowth;
      if (onlyIfRelieved && abovePlacement) return Action::WAIT;
      return home.pressure.sample(abovePlacement,
          home.memory >= memory.maximum - memory.maximum / 10 || rejectedGrowth, reclaimed);
    };
    Action pressureAction = Action::WAIT;
    bool releaseCopy;
    bool drained;
    {
      std::lock_guard lock(durableRoutingMutex);
      auto &home = *durableHomes.at(homeId)->home;
      home.databaseCanRetire = databaseCanRetire;
      home.idleObjects = std::move(idleObjects);
      for (const auto& [_, lastUse]: home.idleObjects) home.lastUse = kj::max(home.lastUse, lastUse);
      if (home.reclaiming && home.reservedTrees != 0 && !closingForAdmission) {
        // A failed socket handoff resumed its tree. That home can serve again.
        home.reclaiming = false;
        if (homeVictim && homeVictim->home == homeId) homeVictim.reset();
      }
      // Reclaimed actors can relieve process pressure. An isolate already
      // invalidated by its own limit still needs a reset after collection.
      if (!reclaimed) pressureAction = samplePressure(home, false);
      const auto idleMs = configuredCount("COWORKERD_THREADED_IDLE_EVICT_MS", 300000);
      const auto lastUse = state.durableSlot->lastUseNs.load();
      // An empty database copy still charges the process budget. Release it when its
      // tree retires so a new database can open on an unused home.
      const bool resetting = home.pressure.resetting();
      // Dropping the slot reopens placement. A resetting copy can still have actors or
      // WAL registrations after the last root has returned its routing credit.
      const bool resetCanRelease = !resetting ||
          (state.durableActorTrees.empty() && (!state.wal || !state.wal->hasRegistrations()));
      releaseCopy = resetCanRelease && state.admissionWalClosing.empty() &&
          shouldReleaseDurableCopy(home.reservedTrees, !state.durableRoots.empty(),
              state.durableSlot->planRevision, state.durableSlot->hasHostedDurableRoot,
              home.releaseWarmCopy || resetting || (home.reclaiming && !closingForAdmission) ||
                  (idleMs && nowNs() - lastUse >= idleMs * 1000000));
      // Reserved trees include starts still queued or preparing. The home owns the event loop,
      // so no new JavaScript can enter before this maintenance turn ends.
      drained = state.retiredActors && state.durableRoots.empty() &&
          state.durableActorTrees.empty() && state.admissionWalClosing.empty() &&
          home.reservedTrees == 0;
    }
    if (!releaseCopy && (reclaimed || drained)) {
      // Actor teardown outside the isolate lock defers JSG handle destruction.
      // Take the Worker lock to drop those roots before collecting their memory.
      auto &worker = *KJ_REQUIRE_NONNULL(state.durableSlot->worker);
      worker.runInLockScope(Worker::Lock::TakeSynchronously(kj::none), [&](Worker::Lock &lock) {
        lock.getIsolate()->LowMemoryNotification();
        memory.observe(true);
      });
      std::lock_guard lock(durableRoutingMutex);
      // Idle collection can reopen placement after relieving pressure. A still-pressured copy
      // keeps the decision already made for this turn.
      if (pressureAction != Action::RESET) {
        pressureAction = samplePressure(*durableHomes.at(homeId)->home, !reclaimed);
      }
    }
    if (pressureAction == server::DurablePressure::Action::RESET) {
      for (auto &[tree, root]: state.durableRoots) {
        auto reason = limitException(LimitCause::MEMORY);
        beginDurableReset(state, tree, reason);
        root.actor->abort(reason);
      }
    }
    if (releaseCopy) {
      if (victim && !state.durableRoots.contains(victim->tree)) {
        if (const auto* directory = durableLifecycleTestDirectory()) {
          const auto path = kj::str(directory, "/hold-database-reservation");
          const auto fd = open(path.cStr(), O_RDONLY | O_CLOEXEC | O_NONBLOCK);
          if (fd >= 0) {
            close(fd);
            // Exercise the deadline while a real reservation outlives the copy.
            state.tasks.add(state.io.provider->getTimer().atTime(threaded::deadlineAfter(10 * kj::SECONDS)).then(
                [hold = state.durableSlot->reservation]() mutable { hold.reset(); }));
          }
        }
      }
      state.durableSlot.reset();
      std::lock_guard lock(durableRoutingMutex);
      auto &home = *durableHomes.at(homeId)->home;
      home.memory = home.heapBytes = home.copyInstance = 0;
      home.warmDefinition.clear();
      home.releaseWarmCopy = false;
      home.databaseReservation.reset();
      if (home.reservedTrees == 0) home.definition.clear();
      if (home.pressure.resetting()) durableIsolateResets.fetch_add(1);
      home.pressure.closed();
      if (state.durableCopyAvailability) {
        state.durableCopyAvailability->notification.fulfiller->fulfill(true);
        state.durableCopyAvailability.reset();
      }
    }
    if (drained || releaseCopy) {
      state.retiredActors = false;
      // Return the freed allocations in this thread's cache before returning process pages.
      tcmalloc::MallocExtension::MarkThreadIdle();
      requestDurableMemoryRelease();
    }
  }

  void trackDurableTurn(
      uint64_t homeId, bool entering, uint64_t heapBytes = 0, uint64_t externalBytes = 0) {
    std::lock_guard lock(durableRoutingMutex);
    auto &home = *durableHomes.at(homeId)->home;
    const auto now = server::DurableHomeLoad::Clock::now();
    if (entering) {
      ++home.activity;
      invalidateSettlingPlacementLocked(homeId);
      home.load.begin(now);
    } else {
      home.load.end(now);
      home.lastUse = kj::max(home.lastUse, now);
      home.heapBytes = heapBytes;
      home.memory = heapBytes + externalBytes;
    }
  }

  void reportDurable(bool publish, std::string *appendTo = nullptr) {
    // Capture the observation timestamp before sampling drain state so a
    // paused pass can never stamp stale zeros as observed after a call ended.
    const auto observedAt = nowNs();
    std::lock_guard lock(durableRoutingMutex);
    const auto state = durableAdmission->state();
    size_t resident = 0, homes = 0, placementClosedHomes = 0, resettingHomes = 0;
    uint64_t maxHomeMemory = 0;
    std::string copies;
    if (ready.load(std::memory_order_acquire)) {
      for (const auto& [id, thread]: durableHomes) {
        const auto &home = *thread->home;
        homes += !home.definition.empty();
        placementClosedHomes += !home.pressure.accepting();
        resettingHomes += home.pressure.resetting();
        maxHomeMemory = kj::max(maxHomeMemory, home.memory);
        resident += home.resident.size();
        if (home.copyInstance != 0) {
          if (!copies.empty()) copies += ',';
          copies += "{\"home\":" + std::to_string(id) +
              ",\"instance\":" + std::to_string(home.copyInstance) +
              ",\"residentRoots\":" + std::to_string(home.resident.size()) +
              ",\"heapBytes\":" + std::to_string(home.heapBytes) +
              ",\"externalBytes\":" + std::to_string(home.memory - home.heapBytes) +
              ",\"resetting\":" + (home.pressure.resetting() ? "true" : "false") + "}";
        }
      }
    }
    const auto homeDescriptors = durableHomes.size() * HOME_RESERVATION.descriptors;
    const auto homeMemory = durableHomes.size() * HOME_RESERVATION.memory;
    auto row = ",\"durableAdmission\":{\"trees\":" + std::to_string(state.trees) +
        ",\"residentRoots\":" + std::to_string(resident) + ",\"homes\":" + std::to_string(homes) +
        ",\"placementClosedHomes\":" + std::to_string(placementClosedHomes) +
        ",\"resettingHomes\":" + std::to_string(resettingHomes) +
        ",\"maxHomeMemoryBytes\":" + std::to_string(maxHomeMemory) +
        ",\"copies\":[" + copies + "]" +
        ",\"sqlSpillBytes\":" + std::to_string(durableStorage->getSqlSpillBudget().getUsed()) +
        ",\"sqlSpillMaximum\":" +
        std::to_string(durableStorage->getSqlSpillBudget().getCapacity()) +
        ",\"workerThreads\":" + std::to_string(liveThreads.load()) +
        ",\"maxHomes\":" + std::to_string(maxDurableHomes) +
        ",\"descriptorBudget\":" + std::to_string(durableDescriptorBudget) +
        ",\"homeReservedDescriptors\":" + std::to_string(homeDescriptors) +
        ",\"homeReservedBytes\":" + std::to_string(homeMemory) +
        ",\"homeRetirements\":" + std::to_string(homeRetirements) +
        ",\"homeRefusals\":" + std::to_string(homeRefusals) +
        ",\"homeResponseSettlingRetries\":" + std::to_string(homeResponseSettlingRetries) +
        ",\"homeSettlingClaims\":" + std::to_string(settlingPlacements.size()) +
        ",\"lastHomeRefusal\":" +
        (lastHomeRefusal == nullptr ? std::string("null") : "\"" + std::string(lastHomeRefusal) + "\"") +
        ",\"lastDurableRefusal\":" +
        (lastDurableRefusal == nullptr ? std::string("null")
                                      : "\"" + std::string(lastDurableRefusal) + "\"") +
        ",\"waiting\":" + std::to_string(state.waiting) +
        ",\"running\":" + std::to_string(state.active) +
        ",\"waitingBytes\":" + std::to_string(state.waitingBytes) +
        ",\"homeSessions\":" + std::to_string(durableHomeSessions.load()) +
        ",\"waitingOpenRecordBytes\":" + std::to_string(waitingOpenRecordBytes()) +
        ",\"nativeSocketReservedBytes\":" + std::to_string(durableNativeSocketReserved.memory) +
        ",\"nativeSocketReservedDescriptors\":" + std::to_string(durableNativeSocketReserved.descriptors) +
        ",\"retainedAttemptBytes\":" + std::to_string(durableRetainedAttemptBytes) +
        ",\"pendingCommits\":" + std::to_string(durablePendingCommits.load()) +
        ",\"unconfirmedCloseIdentities\":" +
        std::to_string(durableLog ? durableLog->unconfirmedCloseIdentities() : 0) +
        ",\"groupCreationRefusals\":" + std::to_string(sandboxRefusals.load()) +
        ",\"idleRetirements\":" + std::to_string(durableIdleRetirements.load()) +
        ",\"pressureRetirements\":" + std::to_string(durablePressureRetirements.load()) +
        ",\"admissionRetirements\":" + std::to_string(durableAdmissionRetirements.load()) +
        ",\"admissionWalTimeouts\":" + std::to_string(durableAdmissionWalTimeouts.load()) +
        ",\"actorResets\":" + std::to_string(durableActorResets.load()) +
        ",\"treeResets\":" + std::to_string(durableTreeResets.load()) +
        ",\"isolateResets\":" + std::to_string(durableIsolateResets.load()) +
        ",\"reservedDescriptors\":" + std::to_string(state.reserved.descriptors - homeDescriptors) +
        ",\"reservedBytes\":" + std::to_string(state.reserved.memory - homeMemory) +
        ",\"sqliteHeapReservedBytes\":" + std::to_string(resources->sqliteMemoryReserved.load()) +
        ",\"objectSqliteConnections\":" + std::to_string(objectSqliteConnections.load()) +
        ",\"copyMemoryReservedBytes\":" + std::to_string(resources->memoryReserved.load()) +
        ",\"copyMemoryMaximum\":" + std::to_string(resources->memoryMaximum) +
        ",\"copyMemoryAdmissionMaximum\":" + std::to_string(resources->admissionMaximum) +
        ",\"copyAddressReservedBytes\":" + std::to_string(resources->addressReserved.load()) +
        ",\"copyAddressMaximum\":" + std::to_string(resources->addressMaximum) +
        ",\"copyResidentMaximum\":" + std::to_string(resources->residentMaximum.load()) +
        ",\"overloaded\":" + std::to_string(state.overloads) +
        ",\"expired\":" + std::to_string(state.expired);
    if (readDurableLifecycleSetting("hold-response-session") != 0) {
      row += selectSettlingObjectHome(server::DurableAdmission::Clock::now())
          ? ",\"homeResponseSettlingReadyForTest\":true"
          : ",\"homeResponseSettlingReadyForTest\":false";
    }
    row += "}}";
    if (publish) {
      const std::string role = durableLog ? "threaded" : "threaded-test";
      // Shared attempts can still log from waitUntil after releasing their active event.
      const auto background = durableHomeSessions.load() + durableDetachedAttempts +
          pendingLogFlushes.load(std::memory_order_acquire);
      KJ_IF_SOME(hook, beforeLifecyclePublishForTest) { hook(); }
      lifecycle.publish(
          "{\"durableServer\":\"" + role + "\"" + row, state.active, background, state.waiting,
          observedAt);
    }
    if (appendTo) {
      appendTo->pop_back();
      *appendTo += row;
    }
  }

  // A stopped loop no longer owns SQLite, the isolate, or its event port.
  // Reap on the router before returning the reservations to fresh placement.
  void reapDurableHomes(server::DurableAdmission::Time now) {
    for (auto it = durableHomes.begin(); it != durableHomes.end();) {
      auto& [id, thread] = *it;
      if (thread->descriptor.load(std::memory_order_acquire) != STOPPED) {
        ++it;
        continue;
      }
      thread->thread.join();
      ::close(thread->wake);
      auto claim = settlingPlacements.find(id);
      if (claim != settlingPlacements.end() && claim->second.phase == SettlingPlacement::Phase::FENCED &&
          now < claim->second.deadline) {
        claim->second.phase = SettlingPlacement::Phase::AVAILABLE;
      } else {
        durableAdmission->releaseAuxiliary(HOME_RESERVATION);
        if (claim != settlingPlacements.end()) claim->second.phase = SettlingPlacement::Phase::LOST;
      }
      if (claim != settlingPlacements.end()) notifySettlingPlacement();
      liveThreads.fetch_sub(1);
      if (thread->home->reclaiming) ++homeRetirements;
      // A database's preference must survive removal of the old home.
      databaseHomePreferredUntil = kj::max(databaseHomePreferredUntil,
          thread->home->databasePreferredUntil);
      if (homeVictim && homeVictim->home == id) {
        if (homeVictim->forDatabase) {
          databaseHomePreferredUntil = kj::max(databaseHomePreferredUntil, now + DATABASE_ADMISSION_GRACE);
        }
        homeVictim.reset();
      }
      if (thread->home->registeredTrees != 0) {
        std::erase_if(durableRegistrations, [&](const auto& entry) {
          if (entry.second.home != id) return false;
          releaseDurableRegistration(entry.second);
          return true;
        });
      }
      it = durableHomes.erase(it);
    }
  }

  bool canStartDurableHome(bool database, server::DurableAdmission::Time now, const char*& refusal) {
    if (durableHomes.size() >= maxDurableHomes) {
      refusal = "home-ceiling";
      return false;
    }
    if (const auto* reason = durableAdmission->auxiliaryRefusal(HOME_RESERVATION)) {
      if (std::string_view(reason) == "descriptors") refusal = "home-descriptors";
      else if (std::string_view(reason) == "memory") refusal = "home-memory";
      else refusal = "home-threads";
      return false;
    }
    if (!database && now < databaseHomePreferredUntil &&
        (durableHomes.size() + 1 >= maxDurableHomes ||
            durableAdmission->auxiliaryRefusal({
              .threads = 2 * HOME_RESERVATION.threads,
              .descriptors = 2 * HOME_RESERVATION.descriptors,
              .memory = 2 * HOME_RESERVATION.memory,
            }))) {
      refusal = "database-home-preference";
      return false;
    }
    return true;
  }

  std::optional<uint64_t> startDurableHome(const char*& refusal) {
    KJ_ASSERT(durableAdmission->reserveAuxiliary(HOME_RESERVATION));
    bool started = false;
    KJ_DEFER(if (!started) {
      durableAdmission->releaseAuxiliary(HOME_RESERVATION);
      growthFailures.fetch_add(1);
      refusal = "home-loop-start";
    });
    try {
      auto item = std::make_unique<Thread>();
      kj::AutoCloseFd wakeFd(item->wake);
      item->home.emplace();
      item->homeId = ++nextDurableHome;
      auto* pointer = item.get();
      const auto id = pointer->homeId;
      KJ_ASSERT(durableHomes.emplace(id, std::move(item)).second);
      KJ_DEFER(if (!started) {
        if (pointer->thread.joinable()) pointer->thread.join();
        durableHomes.erase(id);
      });
      std::promise<bool> startup;
      auto initialized = startup.get_future();
      pointer->thread = std::thread([this, pointer, startup = std::move(startup)]() mutable {
        runThread(*pointer, &startup);
      });
      if (!initialized.get()) return std::nullopt;
      started = true;
      (void)wakeFd.release();
      liveThreads.fetch_add(1);
      return id;
    } catch (...) {
      return std::nullopt;
    }
  }

  void reapOrdinaryOwners() {
#ifdef COWORKERD_ORDINARY_TEST_BUILD
    if (ordinaryJoinGateForTest != nullptr && access(ordinaryJoinGateForTest, F_OK) == 0) return;
#endif
    std::vector<OrdinaryOwner*> exited;
    {
      std::lock_guard lock(registryMutex);
      for (auto& [_, owner]: ordinaryOwners) {
        if (owner->published && owner->exited.load(std::memory_order_acquire))
          exited.push_back(owner.get());
      }
    }
    for (auto* owner: exited) {
      owner->thread.join();
      std::unique_ptr<OrdinaryOwner> released;
      {
        std::lock_guard lock(registryMutex);
        const auto at = ordinaryOwners.find(owner->key);
        released = std::move(at->second);
        ordinaryOwners.erase(at);
        liveThreads.fetch_sub(1);
      }
      auto key = released->key;
      released.reset();
      ordinaryDescriptorsReserved -= ORDINARY_OWNER_DESCRIPTORS;
      notifyOrdinaryRoute(key);
    }
  }

  // The node deleted a tenant (NativeTenantGone on the parent socket), and
  // nothing of it stays in this process. Its copies leave the directory at
  // once and are freed as a copy over its memory limit is: when the last
  // call has left. The owner of each takes no new call and ends the ones it
  // runs (runOrdinaryOwner, checkGone). A call that was admitted before the deletion
  // and arrives after it gets no new copy (tenantIsGoneLocked). Other
  // tenants' copies are not looked at. This never throws: an error here
  // would be taken for a broken control channel.
  void tenantGone(kj::StringPtr tenant) noexcept {
    if (durableAdmission || tenant.size() == 0) return;
    try {
      const auto prefix = std::string(tenant.cStr()) + '/';
      const auto now = nowNs();
      std::unique_lock lock(registryMutex);
      std::erase_if(goneTenants, [&](const auto& entry) {
        return now - std::min(now, entry.second) >= GONE_TENANT_NS;
      });
      goneTenants[prefix] = now;
      for (auto at = registry.begin(); at != registry.end();) {
        if (!at->second->workerId.starts_with(prefix)) {
          ++at;
          continue;
        }
        retiredSlots.push_back(std::move(at->second));
        at = registry.erase(at);
        resources->evictions.fetch_add(1);
      }
      // Every owner looks once at its own copy, also one whose copy left
      // the directory earlier. An owner that is still starting reads the
      // flag in its first turn.
      for (auto& entry: ordinaryOwners) {
        auto& owner = *entry.second;
        std::lock_guard ownerLock(owner.mailboxMutex);
        owner.checkGone = true;
        if (!owner.published || owner.notify.get() < 0) continue;
        char notification = 0;
        ssize_t sent;
        do {
          sent = send(owner.notify.get(), &notification, 1, MSG_DONTWAIT | MSG_NOSIGNAL);
        } while (sent < 0 && errno == EINTR);
      }
      lock.unlock();
      wake(managerWake);
    } catch (...) {
      // Out of memory in the middle: what was reached is gone, the rest
      // leaves when it is idle, as before this command existed.
    }
  }

  // registryMutex held.
  bool tenantIsGoneLocked(std::string_view workerId) const {
    if (goneTenants.empty()) return false;
    const auto slash = workerId.find('/');
    if (slash == std::string_view::npos) return false;
    const auto at = goneTenants.find(workerId.substr(0, slash + 1));
    const auto now = nowNs();
    return at != goneTenants.end() && now - std::min(now, at->second) < GONE_TENANT_NS;
  }

  // Fence dormant owners before concluding a reclaim. Only owners that have
  // no invocations to settle are waited for, so a call asking to reclaim
  // never has to finish before the manager can satisfy its request.
  using OrdinaryJoinSnapshot = std::vector<std::pair<std::string, uint64_t>>;

  bool retireIdleOrdinaryOwners(OrdinaryJoinSnapshot* snapshot = nullptr) {
    bool awaitingJoin = false;
    std::lock_guard lock(registryMutex);
    for (auto& [_, owner]: ordinaryOwners) {
      if (!owner->published) continue;
      std::lock_guard ownerLock(owner->mailboxMutex);
      if (!owner->quietLocked() || owner->unclaimedRegistrations != 0 ||
          owner->pendingLogFlushes.load(std::memory_order_acquire) != 0) continue;
      if (!owner->detaching) {
        owner->detaching = true;
        wakeOwner(*owner);
      }
      if (snapshot != nullptr) snapshot->emplace_back(owner->key, owner->generation);
      awaitingJoin = true;
    }
    return awaitingJoin;
  }

  void pruneOrdinaryJoinSnapshot(OrdinaryJoinSnapshot& snapshot) {
    std::lock_guard lock(registryMutex);
    std::erase_if(snapshot, [&](const auto& joining) {
      const auto at = ordinaryOwners.find(joining.first);
      return at == ordinaryOwners.end() || at->second->generation != joining.second;
    });
  }

  void manage() {
    pthread_setname_np(pthread_self(), "cwkd-pool");
    if (durableAdmission) {
      ready.store(true, std::memory_order_release);
      return manageDurable();
    }
    // Maintenance can enter V8 while destroying an idle isolate.
    jsg::IsolateThreadExitScope isolateThreadExit;
    ThreadState state;
    ready.store(true, std::memory_order_release);
    OrdinaryJoinSnapshot reclaimOwners;
    for (;;) {
      reapOrdinaryOwners();
      const bool reclaim = resources->reclaimRequested.load() || ordinaryRssReclaim.load();
      if (!reclaimOwners.empty()) {
        pruneOrdinaryJoinSnapshot(reclaimOwners);
      } else if (reclaim) {
        retireIdleOrdinaryOwners(&reclaimOwners);
      }
      if (reclaimOwners.empty()) maintain();
      pollfd wait{managerWake, POLLIN, 0};
      if (poll(&wait, 1, 100) < 0 && errno != EINTR) {
        growthFailures.fetch_add(1);
        usleep(1000);
      }
      uint64_t count;
      while (read(managerWake, &count, sizeof(count)) > 0) {}
    }
  }

  uint64_t sampleOrdinaryRss(uint64_t at) {
    // The node reads the same resident field when sampling the execution pool.
    char statm[128];
    ssize_t size;
    do {
      size = pread(ordinaryRssFd.get(), statm, sizeof(statm), 0);
    } while (size < 0 && errno == EINTR);
    uint64_t pages = 0;
    if (size > 0) {
      const auto end = statm + size;
      auto field = std::find(statm, end, ' ');
      if (field < end) {
        const auto parsed = std::from_chars(field + 1, end, pages);
        if (parsed.ec != std::errc() || parsed.ptr == end || *parsed.ptr != ' ') pages = 0;
      }
    }
    static const auto pageBytes = uint64_t(sysconf(_SC_PAGESIZE));
    std::lock_guard lock(ordinaryRssMutex);
    if (at >= ordinaryRssSampledAt) {
      ordinaryRssBytes = pages * pageBytes;
      ordinaryRssSampledAt = at;
    }
    return ordinaryRssBytes;
  }

  bool expansionPaused() const {
    return resources->usage && resources->usage->pressure() >= ExecutionUsage::NO_EXPANSION;
  }
  bool ordinaryRssPressure() {
    if (resources->usage && resources->usage->pressure(true) >= ExecutionUsage::NO_EXPANSION)
      return true;
    // An explicit local cap can require reclamation on a healthy node.
    // Automatic sizing never consults the process RSS for this decision.
    if (nodeManaged) return false;
    std::lock_guard lock(ordinaryRssMutex);
    return ordinaryRssBytes > resources->admissionMaximum &&
        nowNs() - ordinaryRssSampledAt <= ORDINARY_RSS_MAX_AGE_NS;
  }

  static constexpr uint64_t ORDINARY_GROW_PERMILLE = 700;
  static constexpr uint64_t ORDINARY_SHRINK_PERMILLE = 500;
  static constexpr uint64_t ORDINARY_SHRINK_NS = 3000000000;
  static constexpr uint64_t ORDINARY_OWNER_WINDOW_NS = 500000000;

  void requestOrdinaryRssReclaim() {
    if (!ordinaryRssReclaim.exchange(true)) wake(managerWake);
  }

  void refreshOrdinaryRss(uint64_t at) {
    sampleOrdinaryRss(at);
    // An idle owner may have no requests to wake it for reclamation.
    if (resources->usage && ordinaryRssPressure()) requestOrdinaryRssReclaim();
  }

  void sampleOrdinaryUsage() {
    pthread_setname_np(pthread_self(), "cwkd-metrics");
    auto measuredAt = nowNs();
    auto processCpu = nowNs(CLOCK_PROCESS_CPUTIME_ID);
    for (;;) {
      std::this_thread::sleep_for(std::chrono::nanoseconds(ORDINARY_RSS_SAMPLE_NS));
      const auto now = nowNs();
      refreshOrdinaryRss(now);
      const auto cpu = nowNs(CLOCK_PROCESS_CPUTIME_ID);
      ordinaryCpuUsedPermille.store((cpu - processCpu) * 1000 / (now - measuredAt));
      processCpu = cpu;
      measuredAt = now;
      sampleOrdinaryOwners(now);
    }
  }

  void sampleOrdinaryOwners(uint64_t now) {
    std::lock_guard lock(registryMutex);
    for (auto start = ordinaryOwners.begin(); start != ordinaryOwners.end();) {
      const auto prefix = std::string_view(start->first).substr(0, start->first.find('/') + 1);
      auto end = start;
      OrdinaryOwner* retire = nullptr;
      uint64_t busy = 0, loaded = 0;
      bool starting = false;
      for (; end != ordinaryOwners.end() && end->first.starts_with(prefix); ++end) {
        auto& owner = *end->second;
        if (!owner.published) {
          starting = true;
          continue;
        }
        std::lock_guard ownerLock(owner.mailboxMutex);
        if (owner.detaching) continue;
        if (!owner.loaded.load(std::memory_order_acquire)) {
          starting |= owner.inFlight != 0;
          continue;
        }
        if (owner.cpuClock && now >= owner.cpuAt && now - owner.cpuAt >= ORDINARY_OWNER_WINDOW_NS) {
          timespec time;
          if (clock_gettime(*owner.cpuClock, &time) == 0) {
            const uint64_t cpu = uint64_t(time.tv_sec) * 1000000000 + time.tv_nsec;
            owner.sampleCpu(now, cpu);
          }
        }
        if (owner.shrinking) continue;
        busy += owner.busyPermille;
        ++loaded;
        if (owner.retainedEndpoints == 0 && (retire == nullptr || retire->startedAt < owner.startedAt))
          retire = &owner;
      }
      // Keep the oldest available copy and drain just one surplus owner per
      // dwell window. Falling load must fit below the growth threshold on
      // the remaining owners before an owner is removed from placement.
      if (retire == nullptr || starting || loaded < 2 ||
          busy > (loaded - 1) * ORDINARY_SHRINK_PERMILLE) {
        for (auto at = start; at != end; ++at) at->second->lowSince = 0;
      } else {
        auto& since = start->second->lowSince;
        if (since == 0) since = now;
        if (now - since >= ORDINARY_SHRINK_NS) {
          std::lock_guard ownerLock(retire->mailboxMutex);
          if (retire->retainedEndpoints == 0) {
            retire->shrinking = true;
            wakeOwner(*retire);
          }
          since = now;
        }
      }
      start = end;
    }
  }

  static void wakeOwner(OrdinaryOwner& owner) {
    char notification = 0;
    ssize_t sent;
    do {
      sent = send(owner.notify.get(), &notification, 1, MSG_DONTWAIT | MSG_NOSIGNAL);
    } while (sent < 0 && errno == EINTR);
    KJ_REQUIRE(sent == 1 || (sent < 0 && errno == EAGAIN));
  }

  void notifyOrdinaryRoute(std::string_view ownerKey) {
    if (ordinaryRouteWake.get() < 0) return;
    const auto route = ownerKey.substr(0, ownerKey.find('/'));
    std::lock_guard lock(ordinaryRouteWakeMutex);
    if (ordinaryChangedRoutes.emplace(route).second && ordinaryChangedRoutes.size() == 1) {
      wake(ordinaryRouteWake.get());
    }
  }

  std::set<std::string, std::less<>> takeOrdinaryRouteChanges() {
    std::lock_guard lock(ordinaryRouteWakeMutex);
    uint64_t count;
    ssize_t received;
    do {
      received = read(ordinaryRouteWake.get(), &count, sizeof(count));
    } while (received < 0 && errno == EINTR);
    KJ_REQUIRE(received == sizeof(count) || (received < 0 && errno == EAGAIN));
    return std::exchange(ordinaryChangedRoutes, {});
  }

  // Account for allocated data and in-flight transfers, never socket capacity.
  bool reserveOrdinaryBytes(uint64_t bytes) {
    if (resources->change(0, bytes, 0, 0, true)) return true;
    std::lock_guard lock(resources->mutex);
    resources->requestReclaimLocked(bytes);
    return false;
  }

  kj::Own<void> reserveSubrequestMemory(uint64_t bytes) {
    auto credit = kj::heap<ExecutionTransportCredit>([budget = resources, bytes] {
      budget->change(bytes, 0, 0, 0);
    });
    if (!reserveOrdinaryBytes(bytes)) return {};
    credit->held = true;
    return kj::mv(credit);
  }

  kj::Own<void> reserveSubrequestDescriptor() {
    if (durableAdmission) {
      const server::DurableAdmission::Resources amount{.descriptors = 1};
      auto credit = kj::heap<ExecutionTransportCredit>([this, amount] {
        std::lock_guard lock(durableRoutingMutex);
        durableAdmission->releaseAuxiliary(amount);
      });
      std::lock_guard lock(durableRoutingMutex);
      if (durableAdmission->reserveAuxiliary(amount)) {
        credit->held = true;
        return kj::mv(credit);
      }
    } else {
      auto credit = kj::heap<ExecutionTransportCredit>([this] { --ordinaryDescriptorsReserved; });
      std::lock_guard lock(registryMutex);
      if (ordinaryDescriptorsReserved < ordinaryDescriptorBudget) {
        ++ordinaryDescriptorsReserved;
        credit->held = true;
        return kj::mv(credit);
      }
    }
    subrequestBudget.rejected.fetch_add(1);
    return {};
  }

  static constexpr const char* ORDINARY_HANDOFF_PENDING = "copy-handoff-pending";
  static constexpr const char* ORDINARY_LOAD_PENDING = "copy-load-pending";
  static constexpr uint64_t ORDINARY_LOAD_NS = 25000000000;

#ifdef COWORKERD_ORDINARY_TEST_BUILD
  bool ordinaryTestGate(kj::StringPtr suffix) const {
    return ordinaryJoinGateForTest != nullptr &&
        access(kj::str(ordinaryJoinGateForTest, suffix).cStr(), F_OK) == 0;
  }

  bool ordinaryTestDescriptorRefusal() const { return ordinaryTestGate(".descriptors"); }
#endif

  const char* ordinaryRssRefusal() {
#ifdef COWORKERD_ORDINARY_TEST_BUILD
    if (ordinaryJoinGateForTest != nullptr &&
        access(kj::str(ordinaryJoinGateForTest, ".memory").cStr(), F_OK) == 0) return "memory";
#endif
    if (resources->usage && resources->usage->pressure() >= ExecutionUsage::NO_ORDINARY)
      return "memory";
    if (nodeManaged) return nullptr;
    // Only a standalone runtime or an operator-specified process limit
    // owns a local RSS boundary.
    std::lock_guard lock(ordinaryRssMutex);
    if (ordinaryRssBytes == 0 || nowNs() - ordinaryRssSampledAt > ORDINARY_RSS_MAX_AGE_NS)
      return "memory-sample-unavailable";
    if (ordinaryRssBytes <= resources->admissionMaximum) return nullptr;
    requestOrdinaryRssReclaim();
    return "memory";
  }

  static RegistrationResource registrationResource(std::string_view reason) {
    if (reason == "descriptors" || reason == "home-descriptors") return RegistrationResource::DESCRIPTORS;
    if (reason == "memory" || reason == "home-memory") return RegistrationResource::MEMORY;
    if (reason == "threads" || reason == "home-threads" || reason == "home-ceiling")
      return RegistrationResource::THREADS;
    if (reason == "address-space" || reason == "home-address-space")
      return RegistrationResource::ADDRESS_SPACE;
    return RegistrationResource::UNSPECIFIED;
  }

  void beginExecutionDrain() {
    std::lock_guard lock(executionDrainMutex);
    if (executionDraining.exchange(true, std::memory_order_acq_rel)) return;
    for (auto& [session, observer]: executionDrainObservers) observer->fulfill();
    executionDrainObservers.clear();
  }

  kj::Promise<void> whenExecutionDraining(uint64_t session) {
    std::lock_guard lock(executionDrainMutex);
    if (executionDraining.load(std::memory_order_acquire)) return kj::READY_NOW;
    auto signal = kj::newPromiseAndCrossThreadFulfiller<void>();
    KJ_REQUIRE(executionDrainObservers.emplace(session, kj::mv(signal.fulfiller)).second,
        "duplicate native execution drain observer");
    return signal.promise.attach(kj::defer([this, session] {
      std::lock_guard lock(executionDrainMutex);
      executionDrainObservers.erase(session);
    }));
  }

  std::optional<RegistrationResource> registerExecutionSocket(kj::AutoCloseFd& socket,
      kj::ArrayPtr<const char> preface, std::optional<uint64_t>* settlingHome = nullptr,
      std::optional<PendingOrdinaryRegistration>* ordinaryWait = nullptr,
      RegistrationUnavailableCause* cause = nullptr) {
    if (!ready.load(std::memory_order_acquire)) {
      if (cause) *cause = RegistrationUnavailableCause::STARTUP;
      return RegistrationResource::UNSPECIFIED;
    }
    if (executionDraining.load(std::memory_order_acquire)) {
      if (cause) *cause = RegistrationUnavailableCause::GENERATION_DRAINING;
      return RegistrationResource::UNSPECIFIED;
    }
    capnp::MallocMessageBuilder message;
    auto offer = message.initRoot<threaded::rpc::NativeExecutionRegistration>();
    capnp::JsonCodec().decode(preface, offer);
    if (offer.getProcessIdentity() != kj::StringPtr(identity.c_str()) ||
        offer.getProtocol() != threaded::rpc::NATIVE_EXECUTION_SESSION_PROTOCOL) return RegistrationResource::UNSPECIFIED;
    auto endpoint = ExecutionEndpoint::read(offer.getEndpoint());
    const auto residentHttp = offer.getResidentHttp();
    if (residentHttp && (durableAdmission || !offer.isOrdinaryRoute() || !endpoint.owner ||
        !endpoint.ownerIncarnation || !endpoint.nodeOwner || !endpoint.sessionIncarnation ||
        offer.getReuseRegisteredSession())) return RegistrationResource::UNSPECIFIED;
    auto colon = identity.rfind(':');
    if (colon == std::string::npos || endpoint.processGeneration == 0 ||
        endpoint.processGeneration != durableNumber(std::string_view(identity).substr(colon + 1)) ||
        endpoint.nodeIncarnation.empty() || endpoint.nodeIncarnation.size() > 64 ||
        (!residentHttp && (endpoint.sessionIncarnation || endpoint.owner || endpoint.ownerIncarnation))) return RegistrationResource::UNSPECIFIED;

    if (durableAdmission) {
      if (!offer.isDurableRouteJson()) return RegistrationResource::UNSPECIFIED;
      JsonDoc routeDocument(offer.getDurableRouteJson());
      auto route = readDurableRoute(routeDocument.get());
      if (route.open.generation != endpoint.processGeneration) return RegistrationResource::UNSPECIFIED;
      const bool database = route.open.className == "SqlDatabase" &&
          route.open.definition.starts_with(PLATFORM_DATABASE_COPY_PREFIX);
      // These callbacks take the routing lock. On failure, unwind the lock
      // before dropping an armed registration or transport credit.
      kj::Own<DurableRegistrationHandoff> handoff;
      kj::Own<ExecutionTransportCredit> credit;
      std::lock_guard lock(durableRoutingMutex);
      const auto now = server::DurableAdmission::Clock::now();
      reapDurableHomes(now);
      bool promoted = false;
      std::optional<AdmissionTime> reclamationDeadline;
      if (settlingHome && *settlingHome == UNASSIGNED_SETTLING_HOME) {
        auto waiting = reclamationRegistrations.find(socket.get());
        KJ_REQUIRE(waiting != reclamationRegistrations.end(), "native reclamation waiter lost its socket");
        reclamationDeadline = waiting->second.deadline;
        const auto refusal = waiting->second.refusal;
        durableAdmission->releaseAuxiliary(waiting->second.waiter);
        reclamationRegistrations.erase(waiting);
        settlingHome->reset();
        if (now >= *reclamationDeadline) return refusal;
      }
      if (settlingHome && *settlingHome) {
        auto claim = settlingPlacements.find(**settlingHome);
        KJ_REQUIRE(claim != settlingPlacements.end() && claim->second.fd == socket.get(),
            "native registration settling claim lost its socket");
        const auto& waiting = claim->second;
        const auto cutoff = waiting.phase == SettlingPlacement::Phase::WAITING
            ? waiting.home.deadline : waiting.deadline;
        promoted = waiting.phase == SettlingPlacement::Phase::AVAILABLE && now < waiting.deadline;
        if (!promoted && waiting.phase != SettlingPlacement::Phase::LOST && now < cutoff)
          return std::nullopt;
        const auto refusal = waiting.refusal;
        releaseSettlingPlacementLocked(claim);
        settlingHome->reset();
        if (!promoted) return refusal;
      }
      // A new peer can arrive while this exact tree is retiring. Route it to
      // that same home; native Open retains the existing bounded retirement
      // wait and still rejects a changed open or an unavailable home.
      auto homeId = durableAdmission->registrationHome(route.key, route.open);
      const bool unassigned = !homeId;
      const server::DurableAdmission::Resources amount{
        .descriptors = 1, .memory = sizeof(ObjectReceivers)};
      auto total = amount;
      DurableRegistration* binding = nullptr;
      AdmissionTime lease;
      if (unassigned) {
        if (durableAdmission->hasTree(route.key)) return RegistrationResource::UNSPECIFIED;
        const auto expires = durableNumber(routeDocument.get(), "expiresMonotonicNs");
        KJ_REQUIRE(expires <= uint64_t(INT64_MAX), "invalid registration lease");
        lease = AdmissionTime(std::chrono::duration_cast<AdmissionTime::duration>(
            std::chrono::nanoseconds(expires)));
        if (lease <= now) return RegistrationResource::UNSPECIFIED;
        total.memory += DURABLE_REGISTRATION_HOLDER_BYTES;
        binding = findDurableRegistration(route.key, now);
        if (binding) {
          if (binding->open != route.open) return RegistrationResource::UNSPECIFIED;
          homeId = binding->home;
        } else {
          // The binding outlives its lookup socket. Account for its route and index.
          total.memory += 512 + route.key.namespaceId.size() + route.key.objectId.size() +
              route.open.definition.size() + route.open.className.size();
        }
        if (!homeId) homeId = findDurableHome(route, database, now);
        if (!homeId) {
          const server::DurableAdmission::Resources withHome{
            .threads = HOME_RESERVATION.threads,
            .descriptors = HOME_RESERVATION.descriptors + total.descriptors,
            .memory = HOME_RESERVATION.memory + total.memory,
          };
          const char* refusal = durableAdmission->auxiliaryRefusal(withHome);
          if (refusal || !canStartDurableHome(database, now, refusal)) {
            const auto resource = registrationResource(refusal);
            if (promoted || !settlingHome || resource == RegistrationResource::UNSPECIFIED ||
                durableAdmission->auxiliaryRefusalAfterRelease(withHome, HOME_RESERVATION) != nullptr)
              return resource;
            const auto victim = selectSettlingObjectHome(now, true);
            if (!victim) {
              const bool retiring = std::ranges::any_of(settlingPlacements, [&](const auto& entry) {
                const auto& claim = entry.second;
                return claim.phase != SettlingPlacement::Phase::LOST && now < claim.deadline;
              });
              if (!retiring) return resource;
              const auto deadline = std::min(lease,
                  reclamationDeadline.value_or(now + std::chrono::seconds(2)));
              const server::DurableAdmission::Resources waiter{
                .descriptors = amount.descriptors, .memory = amount.memory + preface.size() + sizeof(ReclamationRegistration)};
              if (auto blocked = durableAdmission->auxiliaryRefusal(waiter)) return registrationResource(blocked);
              KJ_ASSERT(reclamationRegistrations.emplace(socket.get(),
                  ReclamationRegistration{deadline, waiter, resource}).second);
              KJ_ASSERT(durableAdmission->reserveAuxiliary(waiter));
              *settlingHome = UNASSIGNED_SETTLING_HOME;
              return std::nullopt;
            }
            auto selected = *victim;
            selected.forDatabase = database;
            const bool wasSettling = !canReclaimHome(*durableHomes.at(selected.home));
            const auto deadline = std::min(lease,
                reclamationDeadline.value_or(now + std::chrono::seconds(2)));
            selected.deadline = std::min(selected.deadline, deadline);
            const server::DurableAdmission::Resources waiter{
              .descriptors = amount.descriptors, .memory = amount.memory + preface.size() + sizeof(SettlingPlacement)};
            if (auto blocked = durableAdmission->auxiliaryRefusal(waiter)) return registrationResource(blocked);
            KJ_ASSERT(settlingPlacements.emplace(selected.home,
                SettlingPlacement{socket.get(), selected, deadline, waiter, resource}).second);
            KJ_ASSERT(durableAdmission->reserveAuxiliary(waiter));
            *settlingHome = selected.home;
            if (wasSettling) ++homeResponseSettlingRetries;
            wake(durableHomes.at(selected.home)->wake);
            return std::nullopt;
          }
          homeId = startDurableHome(refusal);
          if (!homeId) return registrationResource(refusal);
        }
      }
      auto found = durableHomes.find(*homeId);
      if (found == durableHomes.end()) return RegistrationResource::UNSPECIFIED;
      auto& thread = *found->second;
      auto& home = *thread.home;
      if (home.stopping || home.reclaiming || home.releaseWarmCopy || home.pressure.resetting()) return RegistrationResource::UNSPECIFIED;
      if (auto blocked = durableAdmission->auxiliaryRefusal(total)) return registrationResource(blocked);
      credit = kj::heap<ExecutionTransportCredit>([this, amount] {
        std::lock_guard releaseLock(durableRoutingMutex);
        durableAdmission->releaseAuxiliary(amount);
        durableNativeSocketReserved.memory -= amount.memory;
        durableNativeSocketReserved.descriptors -= amount.descriptors;
      });
      auto& pending = home.executionSockets.emplace_back();
      KJ_DEFER(if (pending.socket.get() < 0) home.executionSockets.pop_back());
      wake(thread.wake);
      if (unassigned) {
        handoff = holdDurableRegistration(route, *homeId, lease,
            total.memory - amount.memory - DURABLE_REGISTRATION_HOLDER_BYTES, binding, database);
      }
      KJ_ASSERT(durableAdmission->reserveAuxiliary(amount));
      durableNativeSocketReserved.memory += amount.memory;
      durableNativeSocketReserved.descriptors += amount.descriptors;
      credit->held = true;
      endpoint.owner = endpoint.ownerIncarnation = *homeId;
      pending = {.credit = kj::mv(credit), .socket = kj::mv(socket), .endpoint = std::move(endpoint),
        .reuseRegisteredSession = offer.getReuseRegisteredSession(), .durableRegistration = kj::mv(handoff)};
      return std::nullopt;
    }

    if (!offer.isOrdinaryRoute()) return RegistrationResource::UNSPECIFIED;
    const auto route = offer.getOrdinaryRoute();
    if (route.size() != 64 || !std::all_of(route.begin(), route.end(),
        [](char c) { return (c >= '0' && c <= '9') || (c >= 'a' && c <= 'f'); })) return RegistrationResource::UNSPECIFIED;
    if (auto blocked = ordinaryRssRefusal()) {
      if (cause && std::string_view(blocked) == "memory-sample-unavailable")
        *cause = RegistrationUnavailableCause::MEMORY_SAMPLE_UNAVAILABLE;
      return registrationResource(blocked);
    }
#ifdef COWORKERD_ORDINARY_TEST_BUILD
    if (ordinaryTestDescriptorRefusal()) return RegistrationResource::DESCRIPTORS;
#endif
    const auto prefix = std::string(route.cStr()) + "/";
    std::unique_lock directory(registryMutex);
    const bool alreadyReserved = ordinaryWait != nullptr && ordinaryWait->has_value();
    if (!alreadyReserved && ordinaryDescriptorsReserved >= ordinaryDescriptorBudget)
      return RegistrationResource::DESCRIPTORS;
    auto reserveSocket = [&]() -> kj::Own<ExecutionTransportCredit> {
      auto credit = kj::heap<ExecutionTransportCredit>([this] { --ordinaryDescriptorsReserved; });
      ++ordinaryDescriptorsReserved;
      credit->held = true;
      return credit;
    };
    if (residentHttp) {
      // Attaching a data stream cannot create an owner, wait for a joining
      // thread, rebalance the route or claim an Open.
      for (auto at = ordinaryOwners.lower_bound(prefix);
           at != ordinaryOwners.end() && at->first.starts_with(prefix); ++at) {
        auto& owner = *at->second;
        std::lock_guard lock(owner.mailboxMutex);
        if (owner.executionOwner != endpoint.owner || owner.generation != endpoint.ownerIncarnation) continue;
        if (!owner.accepting() || owner.shrinking || !owner.loaded.load(std::memory_order_acquire))
          return RegistrationResource::UNSPECIFIED;
        auto credit = reserveSocket();
        auto& pending = owner.executionSockets.emplace_back();
        KJ_DEFER(if (pending.socket.get() < 0) owner.executionSockets.pop_back());
        wakeOwner(owner);
        pending = {.credit = kj::mv(credit), .socket = kj::mv(socket), .endpoint = std::move(endpoint),
                   .residentHttp = residentHttp};
        return std::nullopt;
      }
      return RegistrationResource::UNSPECIFIED;
    }
    OrdinaryOwner* target = nullptr;
    OrdinaryOwner* cold = nullptr;
    uint64_t bestScore = UINT64_MAX;
    bool starting = false;
    bool joining = false;
    for (auto at = ordinaryOwners.lower_bound(prefix);
         at != ordinaryOwners.end() && at->first.starts_with(prefix); ++at) {
      auto& owner = *at->second;
      std::lock_guard lock(owner.mailboxMutex);
      starting |= !owner.published;
      if (!owner.accepting()) {
        joining |= owner.published;
        continue;
      }
      if (owner.shrinking ||
          (owner.executionOwner == offer.getExcludedOrdinaryOwner() &&
           owner.generation == offer.getExcludedOrdinaryIncarnation())) continue;
      if (!owner.loaded.load(std::memory_order_acquire)) {
        if (cold == nullptr) cold = &owner;
        continue;
      }
      const auto score = owner.placementScore();
      if (target == nullptr || score < bestScore) {
        target = &owner;
        bestScore = score;
      }
    }
    if (cold != nullptr && !expansionPaused() && (target == nullptr || bestScore >= ORDINARY_GROW_PERMILLE))
      target = cold;
    if (target == nullptr) {
      // The accept-loop adapter owns the deadline and wakes the original
      // socket when this route changes. No execution attempt exists yet.
      if (starting || joining) {
        if (ordinaryWait == nullptr) return RegistrationResource::UNSPECIFIED;
        using Wait = PendingOrdinaryRegistration::Wait;
        const auto wait = starting ? Wait::STARTUP : Wait::JOIN;
        if (alreadyReserved) {
          ordinaryWait->value().socket = kj::mv(socket);
          ordinaryWait->value().wait = wait;
          return std::nullopt;
        }
        auto credit = reserveSocket();
        ordinaryWait->emplace(PendingOrdinaryRegistration{route.cStr(), kj::mv(credit), kj::mv(socket), wait});
        return std::nullopt;
      }
      const char* refusal = nullptr;
      target = startOrdinaryOwner(directory, prefix, refusal, alreadyReserved);
      if (target == nullptr) {
        const auto reason = refusal == nullptr ? std::string_view() : std::string_view(refusal);
        if (cause && reason == "loop-start")
          *cause = RegistrationUnavailableCause::LOOP_START;
        if (cause && reason == "generation-draining")
          *cause = RegistrationUnavailableCause::GENERATION_DRAINING;
        return registrationResource(reason);
      }
    }
    auto& owner = *target;
    std::lock_guard lock(owner.mailboxMutex);
    if (!owner.accepting() || owner.shrinking) return RegistrationResource::UNSPECIFIED;
    if (!alreadyReserved && ordinaryDescriptorsReserved >= ordinaryDescriptorBudget)
      return RegistrationResource::DESCRIPTORS;
    auto credit = alreadyReserved ? kj::mv(ordinaryWait->value().credit) : reserveSocket();
    auto first = kj::heap<ExecutionTransportCredit>([&owner] {
      if (--owner.unclaimedRegistrations == 0) wakeOwner(owner);
    });
    auto& pending = owner.executionSockets.emplace_back();
    KJ_DEFER(if (pending.socket.get() < 0) owner.executionSockets.pop_back());
    wakeOwner(owner);
    endpoint.owner = owner.executionOwner;
    endpoint.ownerIncarnation = owner.generation;
    ++owner.unclaimedRegistrations;
    first->held = true;
    pending = {kj::mv(credit), kj::mv(socket), std::move(endpoint),
      offer.getReuseRegisteredSession(), kj::mv(first)};
    return std::nullopt;
  }

  kj::Promise<void> serveExecutionSocket(
      ThreadState& state, IncomingExecutionSocket incoming, OrdinaryOwner* ordinary = nullptr, Thread* home = nullptr);

  // The ordinary owner keeps the warm path local. Ask the node to refresh
  // its cached session only when a different accepting copy can take work.
  bool rebalanceOrdinarySession(OrdinaryOwner& serving, std::string_view route, bool nodeCpuHeadroom) {
    auto saturated = [&] {
      std::lock_guard lock(serving.mailboxMutex);
      return serving.accepting() && !serving.shrinking && serving.loaded.load(std::memory_order_acquire) &&
          serving.busyPermille >= ORDINARY_GROW_PERMILLE;
    };
    if (!saturated() || expansionPaused()) return false;
    // Never wait for the directory with a mailbox locked. Sampling or
    // retirement may change the decision while we wait for the directory.
    std::unique_lock directory(registryMutex);
    if (!saturated()) return false;
    const auto prefix = std::string(route) + "/";
    OrdinaryOwner* shrinking = nullptr;
    bool starting = false;
    for (auto at = ordinaryOwners.lower_bound(prefix);
         at != ordinaryOwners.end() && at->first.starts_with(prefix); ++at) {
      auto& owner = *at->second;
      if (&owner == &serving) continue;
      std::lock_guard lock(owner.mailboxMutex);
      starting |= !owner.published;
      if (!owner.accepting()) continue;
      if (owner.shrinking) {
        if (shrinking == nullptr) shrinking = &owner;
      } else if (!owner.loaded.load(std::memory_order_acquire) ||
                 owner.busyPermille < ORDINARY_GROW_PERMILLE) {
        return true;
      }
    }
    if (starting || !nodeCpuHeadroom ||
        ordinaryCpuUsedPermille.load() + ORDINARY_GROW_PERMILLE > ordinaryCpuPermille) return false;
    if (shrinking != nullptr) {
      std::lock_guard lock(shrinking->mailboxMutex);
      if (!shrinking->accepting()) return false;
      shrinking->shrinking = false;
      return true;
    }
    const char* refusal = nullptr;
    return startOrdinaryOwner(directory, prefix, refusal) != nullptr;
  }

  // The routing prefix contains no Worker descriptor. A cold owner receives
  // one bootstrap invocation. Until it publishes its Worker, other claims
  // stay on loaded owners or wait on the accept loop without a receipt.
  const char* routeOrdinary(kj::AutoCloseFd& socket, std::string_view route,
      bool nodeCpuHeadroom = true) {
    const auto routingAt = traceForTest() ? nowNs() : 0;
    if (!ready.load(std::memory_order_acquire)) return "startup";
    if (auto refusal = ordinaryRssRefusal()) return refusal;
    std::unique_lock lock(registryMutex);
    if (ordinaryDescriptorsReserved >= ordinaryDescriptorBudget
#ifdef COWORKERD_ORDINARY_TEST_BUILD
        || ordinaryTestDescriptorRefusal()
#endif
    ) return "descriptors";

    const auto prefix = std::string(route) + "/";
    bool attemptedStart = false;
    const char* startRefusal = nullptr;
    for (;;) {
      OrdinaryOwner* target = nullptr;
      OrdinaryOwner* bootstrap = nullptr;
      OrdinaryOwner* shrinking = nullptr;
      uint64_t bestScore = 0, bestAssignment = 0;
      uint64_t shrinkingShare = 0;
      bool saturated = true, starting = false, joining = false;
      for (auto at = ordinaryOwners.lower_bound(prefix);
           at != ordinaryOwners.end() && at->first.starts_with(prefix); ++at) {
        auto& owner = *at->second;
        std::lock_guard ownerLock(owner.mailboxMutex);
        if (!owner.accepting()) {
          if (owner.published) joining = true;
          else starting = true;
          continue;
        }
        if (owner.shrinking) {
          if (shrinking == nullptr || owner.busyPermille < shrinkingShare) {
            shrinking = &owner;
            shrinkingShare = owner.busyPermille;
          }
          continue;
        }
        if (!owner.loaded.load(std::memory_order_acquire)) {
          starting |= owner.inFlight != 0;
          if (owner.inFlight == 0) bootstrap = &owner;
          continue;
        }
        const bool ownerSaturated = owner.busyPermille >= ORDINARY_GROW_PERMILLE;
        saturated &= ownerSaturated;
        // Charge new assignments during the sample window so a freshly
        // published copy cannot take the whole window's work.
        const auto score = owner.placementScore();
        if (target == nullptr || score < bestScore ||
            (score == bestScore && owner.assigned < bestAssignment)) {
          target = &owner;
          bestScore = score;
          bestAssignment = owner.assigned;
        }
      }
      const bool grow = target != nullptr && saturated && !starting && nodeCpuHeadroom && !expansionPaused() &&
          ordinaryCpuUsedPermille.load() + ORDINARY_GROW_PERMILLE <= ordinaryCpuPermille;
      if ((target == nullptr || grow) && shrinking != nullptr) {
        std::lock_guard ownerLock(shrinking->mailboxMutex);
        if (!shrinking->accepting()) continue;
        shrinking->shrinking = false;
        target = shrinking;
      }
      if ((target == nullptr || (grow && target != shrinking)) && bootstrap != nullptr && !expansionPaused())
        target = bootstrap;
      if (target == nullptr && starting) return ORDINARY_LOAD_PENDING;
      if (target == nullptr && joining) return ORDINARY_HANDOFF_PENDING;
      if (!attemptedStart && (target == nullptr || (grow && target != shrinking && target != bootstrap))) {
        attemptedStart = true;
        // Starting can drop the directory lock. Keep no selected owner
        // across that transition. A failed start must reselect from the
        // current directory, which may contain a new owner for the same slot.
        target = nullptr;
        bootstrap = nullptr;
        target = startOrdinaryOwner(lock, prefix, startRefusal);
        if (target == nullptr) continue;
      }
      if (target == nullptr)
        return startRefusal == nullptr ? ORDINARY_HANDOFF_PENDING : startRefusal;
      std::lock_guard ownerLock(target->mailboxMutex);
      // The directory lock protects identity. The mailbox lock serializes
      // the ACK with asynchronous failure and ordinary retirement.
      if (!target->accepting() ||
          (!target->loaded.load(std::memory_order_acquire) && target->inFlight != 0)) continue;

      auto& call = target->incoming.emplace_back();
      KJ_ON_SCOPE_FAILURE({
        target->incoming.pop_back();
        target->detaching = true;
      });
      // Wake before ACK so a failed notification cannot commit a call. The
      // owner takes the mailbox lock before consuming the queue.
      wakeOwner(*target);
      const char accepted = 'A';
      if (send(socket.get(), &accepted, 1, MSG_DONTWAIT | MSG_NOSIGNAL) != 1) {
        target->incoming.pop_back();
        return nullptr;
      }
      call.socket = kj::mv(socket);
      call.routingAt = routingAt;
      if (routingAt != 0) call.queuedAt = nowNs();
      claimOrdinaryAttemptLocked(*target);
      ++ordinaryDescriptorsReserved;
      return nullptr;
    }
  }

  OrdinaryOwner* startOrdinaryOwner(std::unique_lock<std::mutex>& directory,
      const std::string& prefix, const char*& refusal, bool registrationSocketReserved = false) {
    if (ordinaryOwnerStarts.load() >= ordinaryStartLimit) {
      refusal = "generation-draining";
      return nullptr;
    }
    const uint64_t socketDescriptors = registrationSocketReserved ? 0 : 1;
    if (ordinaryDescriptorsReserved + ORDINARY_OWNER_DESCRIPTORS + socketDescriptors > ordinaryDescriptorBudget) {
      refusal = "descriptors";
      return nullptr;
    }
    std::string key;
    std::shared_ptr<Slot> resident;
    for (auto at = registry.lower_bound(prefix);
         at != registry.end() && at->first.starts_with(prefix); ++at) {
      auto& slot = at->second;
      if (!ordinaryOwners.contains(at->first) && slot->reusableOrdinary()) {
        key = at->first;
        resident = slot;
        break;
      }
    }
    // A new thread can reattach an existing isolate even when expansion is off.
    if (key.empty() && expansionPaused()) {
      refusal = "memory";
      return nullptr;
    }
    if (key.empty()) key = prefix + std::to_string(++nextOrdinaryCopy);
    auto reserved = std::make_unique<OrdinaryOwner>(key);
    auto* owner = reserved.get();
    const std::string_view copyNumber(key.data() + prefix.size(), key.size() - prefix.size());
    const auto [end, error] = std::from_chars(copyNumber.begin(), copyNumber.end(), owner->executionOwner);
    KJ_ASSERT(error == std::errc() && end == copyNumber.end() && owner->executionOwner != 0);
    owner->resident = std::move(resident);
    owner->loaded = owner->resident != nullptr;
    if (owner->resident) owner->instance = owner->resident->instance;
    KJ_ASSERT(ordinaryOwners.emplace(key, std::move(reserved)).second);
    ordinaryDescriptorsReserved += ORDINARY_OWNER_DESCRIPTORS;
    owner->generation = ++nextOrdinaryOwnerGeneration;
    owner->startedAt = nowNs();
    directory.unlock();

    const bool started = launchOrdinaryOwner(*owner, refusal);
    if (!started && owner->thread.joinable()) owner->thread.join();

    directory.lock();
    if (!started) {
      auto released = std::move(ordinaryOwners.find(key)->second);
      ordinaryOwners.erase(key);
      directory.unlock();
      released.reset();
      ordinaryDescriptorsReserved -= ORDINARY_OWNER_DESCRIPTORS;
      growthFailures.fetch_add(1);
      directory.lock();
      notifyOrdinaryRoute(prefix);
      return nullptr;
    }
    {
      std::lock_guard lock(owner->mailboxMutex);
      owner->published = true;
    }
    liveThreads.fetch_add(1);
    notifyOrdinaryRoute(prefix);
    return owner;
  }

  bool launchOrdinaryOwner(OrdinaryOwner& owner, const char*& refusal) {
    refusal = "loop-start";
#ifdef COWORKERD_ORDINARY_TEST_BUILD
    KJ_IF_SOME(fail, ordinaryLaunchFailureForTest) {
      fail();
      return false;
    }
#endif
    // Both I/O providers can poll a Unix socket.
    int pair[2];
    if (socketpair(AF_UNIX, SOCK_STREAM | SOCK_CLOEXEC | SOCK_NONBLOCK, 0, pair) < 0) {
      if (errno == EMFILE || errno == ENFILE) refusal = "descriptors";
      return false;
    }
    owner.notify = kj::AutoCloseFd(pair[0]);
    owner.mailbox = kj::AutoCloseFd(pair[1]);
    try {
      std::promise<const char*> startup;
      auto initialized = startup.get_future();
      ++ordinaryOwnerStarts;
      owner.thread = std::thread([this, &owner, startup = std::move(startup)]() mutable {
        try {
          runOrdinaryOwner(owner, startup);
        } catch (...) {
          // An exception after publication disconnects this owner's calls.
          // Their senders have no proof to replay. Other owners keep running.
          growthFailures.fetch_add(1);
          {
            std::lock_guard lock(owner.mailboxMutex);
            owner.detaching = true;
            ordinaryDescriptorsReserved -= owner.incoming.size();
            owner.inFlight -= owner.incoming.size();
            owner.incoming.clear();
          }
          try { startup.set_value("loop-start"); } catch (...) {}
        }
        owner.exited.store(true, std::memory_order_release);
        wake(managerWake);
      });
      refusal = initialized.get();
      return refusal == nullptr;
    } catch (const std::system_error& error) {
      if (error.code().value() == EAGAIN) refusal = "threads";
      return false;
    } catch (...) {
      return false;
    }
  }

  bool retireOrdinaryIfQuiet(OrdinaryOwner& owner) {
    std::lock_guard directory(registryMutex);
    std::lock_guard lock(owner.mailboxMutex);
    if (!owner.published || !owner.quietLocked() || owner.unclaimedRegistrations != 0 ||
        owner.pendingLogFlushes.load(std::memory_order_acquire) != 0) return false;
    if (owner.shrinking || !owner.loaded.load(std::memory_order_acquire)) owner.detaching = true;
    if (!owner.detaching) {
      const auto now = nowNs();
      if (now - owner.idleSince < ordinaryLingerNs) return false;
      const auto prefix = std::string_view(owner.key).substr(0, owner.key.find('/') + 1);
      for (auto at = ordinaryOwners.lower_bound(prefix);
           at != ordinaryOwners.end() && at->first.starts_with(prefix); ++at) {
        if (at->second.get() == &owner) continue;
        std::lock_guard sibling(at->second->mailboxMutex);
        if (at->second->published && !at->second->detaching &&
            (at->second->inFlight > 0 ||
                at->second->pendingLogFlushes.load(std::memory_order_acquire) != 0 ||
                now - std::min(now, at->second->idleSince) < ordinaryLingerNs))
          return false;
      }
      owner.detaching = true;
    }
    return true;
  }

  // Count an invocation separately from the Unix descriptor that carries it.
  void claimOrdinaryAttemptLocked(OrdinaryOwner& owner) {
    ++owner.inFlight;
    ++owner.assignedSinceSample;
    // This sequence only breaks ties. The mailbox publishes the score and sequence together.
    owner.assigned = nextOrdinaryAssignment.fetch_add(1, std::memory_order_relaxed) + 1;
  }

  void settleOrdinaryAttemptLocked(OrdinaryOwner& owner, uint64_t now) {
    ++owner.served;
    KJ_ASSERT(owner.inFlight > 0);
    --owner.inFlight;
    if (owner.quietLocked()) {
      owner.idleSince = now;
      // A cancelled or retryable bootstrap leaves no reusable slot.
      if (!owner.loaded.load(std::memory_order_acquire)) owner.detaching = true;
      // A registered call can start and finish on this loop while its
      // previous linger timer is still waiting. That earlier wake will
      // recheck idleSince. Keep the wake for a due timer, forced retirement
      // or a new log drain that the outer wait may not be observing.
      if (now < owner.lingerCheckAt && !owner.detaching && !owner.shrinking &&
          owner.pendingLogFlushes.load(std::memory_order_acquire) == 0) return;
      wakeOwner(owner);
    }
  }

  void settleOrdinaryCall(OrdinaryOwner& owner, uint64_t now) {
    std::lock_guard lock(owner.mailboxMutex);
    --ordinaryDescriptorsReserved;
    settleOrdinaryAttemptLocked(owner, now);
  }

  void runOrdinaryOwner(OrdinaryOwner& owner, std::promise<const char*>& startup) {
    jsg::IsolateThreadExitScope isolateThreadExit;
    pthread_setname_np(pthread_self(), "cwkd-copy");
    ThreadState state;
    // Destructors can enter GC. Once retiring, this loop cannot wait for
    // maintenance that may already be waiting for this exact owner to join.
    KJ_DEFER(ResourceBudget::endingOrdinaryOwner = true);
    if (state.decisionSpare.get() < 0) {
      startup.set_value("descriptors");
      return;
    }
    auto signal = state.io.lowLevelProvider->wrapInputFd(
        owner.mailbox.get(), kj::LowLevelAsyncIoProvider::ALREADY_NONBLOCK);
    state.ordinaryCopy = owner.key;
    state.ordinaryResident = &owner.resident;
    state.ordinaryLoaded = &owner.loaded;
    state.ownerPendingLogFlushes = &owner.pendingLogFlushes;
    state.publishOrdinaryWorker = [this, &owner](uint64_t instance) {
      std::lock_guard lock(owner.mailboxMutex);
      owner.beginCpuWindow(nowNs(), nowNs(CLOCK_THREAD_CPUTIME_ID));
      owner.busyPermille = 0;
      owner.instance.store(instance);
      owner.loaded.store(true, std::memory_order_release);
      notifyOrdinaryRoute(owner.key);
    };
    clockid_t cpuClock;
    if (pthread_getcpuclockid(pthread_self(), &cpuClock) == 0) {
      owner.cpuClock = cpuClock;
      if (owner.loaded.load(std::memory_order_acquire)) {
        owner.beginCpuWindow(nowNs(), nowNs(CLOCK_THREAD_CPUTIME_ID));
      }
    }
    auto& timer = state.io.provider->getTimer();
    auto drain = kj::newPromiseAndFulfiller<void>();
    state.ownerDrain = drain.promise.fork();
    kj::Maybe<kj::TimePoint> drainBy;
    startup.set_value(nullptr);
    for (;;) {
      std::vector<OrdinaryOwner::Call> incoming;
      std::vector<IncomingExecutionSocket> executionSockets;
      KJ_DEFER({
        const auto abandoned = std::count_if(incoming.begin(), incoming.end(),
            [](const auto& call) { return call.socket.get() >= 0; });
        if (abandoned != 0) {
          std::lock_guard lock(owner.mailboxMutex);
          incoming.clear();
          owner.inFlight -= abandoned;
          ordinaryDescriptorsReserved -= abandoned;
        }
      });
      // A failure in the published loop fences claims before the abandoned
      // queue and the thread-local I/O state are torn down.
      KJ_ON_SCOPE_FAILURE({
        std::lock_guard lock(owner.mailboxMutex);
        owner.detaching = true;
      });
      kj::Maybe<kj::TimePoint> idleDeadline;
      bool checkRetirement = false;
      bool checkGone = false;
      {
        std::lock_guard lock(owner.mailboxMutex);
        incoming.swap(owner.incoming);
        executionSockets.swap(owner.executionSockets);
        checkGone = std::exchange(owner.checkGone, false);
        owner.lingerCheckAt = 0;
        if (owner.quietLocked()) {
          auto age = nowNs() - owner.idleSince;
          checkRetirement = owner.detaching || owner.shrinking || age >= ordinaryLingerNs;
          if (!checkRetirement) owner.lingerCheckAt = owner.idleSince + ordinaryLingerNs;
          idleDeadline = kj::systemPreciseMonotonicClock().now() + (checkRetirement ? 250 * kj::MILLISECONDS
              : int64_t(ordinaryLingerNs - age) * kj::NANOSECONDS);
        }
      }
      if (checkGone && !state.ownerDraining && owner.resident) {
        bool gone;
        {
          std::lock_guard directory(registryMutex);
          gone = tenantIsGoneLocked(owner.resident->workerId);
        }
        if (gone) {
          // The copy's tenant was deleted: this owner does not wait to be
          // quiet. It takes no new call, its sessions' calls end now as
          // after a disconnect, and the loop leaves at the handoff limit
          // with whatever they still wait for.
          {
            std::lock_guard lock(owner.mailboxMutex);
            owner.detaching = true;
          }
          state.ownerDraining = true;
          drainBy = timer.now() + ORDINARY_OWNER_HANDOFF_LIMIT;
          drain.fulfiller->fulfill();
          for (auto& peer: state.executionPeers) {
            if (peer.second.endCalls) peer.second.endCalls();
          }
        }
      }
      if (checkRetirement && !state.ownerDraining && retireOrdinaryIfQuiet(owner)) {
        state.ownerDraining = true;
        drainBy = timer.now() + ORDINARY_OWNER_HANDOFF_LIMIT;
        drain.fulfiller->fulfill();
      }
      // The node stops opening calls when it receives the notice. It keeps
      // the socket while any submitted open, reply or invocation still owns it.
      KJ_IF_SOME(deadline, drainBy) {
        if ((state.executionPeers.empty() && !state.hasPendingLogFlushes()) || timer.now() >= deadline) break;
      }
      for (auto& socket: executionSockets) state.tasks.add(serveExecutionSocket(state, std::move(socket), &owner));
      for (auto& call: incoming) {
        if (call.queuedAt != 0) {
          fprintf(stderr, "[ordinary-timing] {\"routeAt\":%llu,\"ackAt\":%llu,\"ownerAt\":%llu}\n",
              (unsigned long long)call.routingAt, (unsigned long long)call.queuedAt,
              (unsigned long long)nowNs());
        }
        auto settled = kj::defer([&] { settleOrdinaryCall(owner, nowNs()); });
        state.tasks.add(startOrdinarySession(state, kj::mv(call.socket)).attach(kj::mv(settled)));
      }
      kj::byte notifications[256];
      auto wait = signal->tryRead(notifications, 1, sizeof(notifications)).ignoreResult();
      KJ_IF_SOME(deadline, drainBy) {
        wait = kj::mv(wait).exclusiveJoin(timer.atTime(deadline));
        if (state.executionPeers.empty()) {
          wait = kj::mv(wait).exclusiveJoin(state.whenLogFlushesIdle());
        }
      } else KJ_IF_SOME(deadline, idleDeadline) {
        wait = kj::mv(wait).exclusiveJoin(timer.atTime(deadline));
        if (state.hasPendingLogFlushes()) {
          wait = kj::mv(wait).exclusiveJoin(state.whenLogFlushesIdle());
        }
      }
      wait.wait(state.io.waitScope);
    }
  }

  void runThread(Thread& thread, std::promise<bool>* startup) {
    jsg::IsolateThreadExitScope isolateThreadExit;
    pthread_setname_np(pthread_self(), "cwkd-home");
    std::unique_ptr<ThreadState> storage;
    kj::Own<kj::AsyncInputStream> signal;
    try {
      storage = std::make_unique<ThreadState>();
      auto& state = *storage;
      state.durableHome = thread.homeId;
      KJ_REQUIRE(state.decisionSpare.get() >= 0, "could not reserve the home decision descriptor");
      signal = state.io.lowLevelProvider->wrapInputFd(thread.wake);
      attachDurableHomeWal(thread, state);
    } catch (...) {
      signal = nullptr;
      storage.reset();
      startup->set_value(false);
      return;
    }
    auto& state = *storage;
    auto& timer = state.io.provider->getTimer();
    thread.descriptor.store(-1, std::memory_order_release);
    startup->set_value(true);
    auto drain = kj::newPromiseAndFulfiller<void>();
    state.ownerDrain = drain.promise.fork();
    kj::Maybe<kj::TimePoint> drainBy;
    // The mailbox wait pumps this home's event loop and its idle maintenance.
    for (;;) {
      kj::byte notifications[sizeof(uint64_t)];
      auto wait = signal->read(kj::arrayPtr(notifications));
      KJ_IF_SOME(deadline, drainBy) {
        if ((state.executionPeers.empty() && !state.hasPendingLogFlushes()) || timer.now() >= deadline) break;
        wait = kj::mv(wait).exclusiveJoin(timer.atTime(deadline));
        if (state.executionPeers.empty()) {
          wait = kj::mv(wait).exclusiveJoin(state.whenLogFlushesIdle());
        }
      } else {
        wait = kj::mv(wait).exclusiveJoin(timer.atTime(threaded::deadlineAfter(250 * kj::MILLISECONDS)));
      }
      wait.wait(state.io.waitScope);
      if (state.ownerDraining) continue;
      std::vector<DurableIncoming> incoming;
      std::vector<IncomingExecutionSocket> executionSockets;
      {
        std::lock_guard lock(durableRoutingMutex);
        incoming.swap(thread.home->incoming);
        executionSockets.swap(thread.home->executionSockets);
      }
      for (auto& socket: executionSockets) state.tasks.add(serveExecutionSocket(state, std::move(socket), nullptr, &thread));
      for (auto& call: incoming) state.tasks.add(startDurableSession(state, std::move(call)));
      retireIdleDurableRoots(state);
      bool quiet;
      {
        std::lock_guard lock(durableRoutingMutex);
        quiet = thread.home->executionSockets.empty() && thread.home->incoming.empty() &&
            state.durableReopenWaiters == 0 && !state.durableSlot && !state.durableLoad &&
            state.durableAttempts.empty() && state.admissionWalClosing.empty() &&
            !state.hasPendingLogFlushes() &&
            thread.home->reservedTrees == 0 && thread.home->registeredTrees == 0 &&
            (!state.wal || !state.wal->hasRegistrations()) &&
            !(databaseVictim && databaseVictim->home == thread.homeId);
        if (quiet) thread.home->stopping = true;
      }
      if (quiet) {
        state.ownerDraining = true;
        drainBy = timer.now() + ORDINARY_OWNER_HANDOFF_LIMIT;
        drain.fulfiller->fulfill();
      }
    }
    signal = nullptr;
    storage.reset();
    thread.descriptor.store(STOPPED, std::memory_order_release);
    notifySettlingPlacement();
  }

  void attachDurableHomeWal(Thread& thread, ThreadState& state) {
    if (durableLog) {
      state.wal = durableLog->attachHome(
          [this, &state](uint64_t openId, server::ThreadedWalLog::CloseReason why) {
        for (auto& [id, root]: state.durableRoots) {
          if (!root.requestWalClose(openId)) continue;
          // A drain waits for the object's requests and background work. The others do not.
          if (why != server::ThreadedWalLog::CloseReason::DRAIN) {
            auto reason = why == server::ThreadedWalLog::CloseReason::BROKEN
                ? KJ_EXCEPTION(DISCONNECTED,
                      "broken.outputGateBroken; jsg.Error: Durable Object storage is unavailable: the "
                      "object was reset because one of its writes was not confirmed "
                      "(STORAGE_UNAVAILABLE)")
                : jsg::tagCoworkerdRpcError(
                      KJ_EXCEPTION(DISCONNECTED,
                          "broken.codeUpdated; jsg.Error: Durable Object reset because its code was updated"),
                      "DO_CODE_UPDATED"_kj);
            beginDurableReset(state, id, reason);
            root.stopFacets(&reason);
            root.actor->abort(kj::mv(reason));
          }
          break;
        }
      }, thread.home->walFull);
    }
  }

  kj::Promise<void> startOrdinarySession(ThreadState& state, kj::AutoCloseFd fd) {
    // Dropping the RPC system can cancel an invocation and enqueue its final
    // drain. Keep the task set alive through both disconnect and that drain.
    kj::TaskSet background(state.errors);
    try {
      auto stream = state.io.lowLevelProvider->wrapSocketFd(kj::mv(fd));
      capnp::ReaderOptions options;
      options.traversalLimitInWords = ORDINARY_RPC_WORDS;
      capnp::TwoPartyVatNetwork network(*stream, capnp::rpc::twoparty::Side::SERVER, options);
      auto rpc = capnp::makeRpcServer(network,
          capnp::Capability::Client(kj::heap<Bootstrap>(*this, state, background)));
      co_await network.onDisconnect();
    } catch (const kj::Exception& exception) {
      // Never print the request or connection details.
      if (exception.getType() != kj::Exception::Type::DISCONNECTED)
        KJ_LOG(INFO, "threaded invocation connection failed");
    }
    co_await settleBackground(state.io.provider->getTimer(), background);
  }

  kj::Promise<kj::String> fetchSource(Json::Reader descriptor, ThreadState &state, Slot &slot) {
#ifdef COWORKERD_ORDINARY_TEST_BUILD
    if (!durableStorage && ordinaryJoinGateForTest != nullptr) {
      const auto gate = kj::str(ordinaryJoinGateForTest, ".load");
      while (access(gate.cStr(), F_OK) == 0) {
        co_await state.io.provider->getTimer().atTime(threaded::deadlineAfter(10 * kj::MILLISECONDS));
      }
    }
#endif
    if (const char *delay = getenv("COWORKERD_THREADED_SOURCE_DELAY_FOR_TEST")) {
      const auto milliseconds = strtoul(delay, nullptr, 10);
      KJ_REQUIRE(milliseconds <= 10000, "invalid source test delay");
      if (!delayedSourceForTest.exchange(true))
        co_await state.io.provider->getTimer().atTime(threaded::deadlineAfter(milliseconds * kj::MILLISECONDS));
    }
    auto invocation = text(descriptor, "invocationId");
    auto forInvocation = field(descriptor, "sourceInvocationId");
    if (forInvocation.isString() && forInvocation.getString().size() > 0)
      invocation = kj::str(forInvocation.getString());
    auto url = kj::str("http://coworkerd-source/v1/source?workerId=",
        kj::encodeUriComponent(text(descriptor, "workerId")),
        "&versionId=", kj::encodeUriComponent(text(descriptor, "versionId")),
        "&contentHash=", text(descriptor, "contentHash"),
        "&definitionHash=", text(descriptor, "definitionHash"),
        "&invocationId=", kj::encodeUriComponent(invocation),
        "&processId=", kj::encodeUriComponent(text(descriptor, "processId")), "&processGeneration=",
        field(descriptor, "processGeneration").isString()
            ? kj::str(field(descriptor, "processGeneration").getString())
            : kj::str(field(descriptor, "processGeneration").getNumber()));
    auto address = co_await state.io.provider->getNetwork().parseAddress(sourceAddress.c_str());
    auto client = kj::newHttpClient(state.io.provider->getTimer(), *state.headers, *address);
    kj::HttpHeaders headers(*state.headers);
    auto request = client->request(kj::HttpMethod::GET, url, headers);
    auto response = co_await request.response;
    if (response.statusCode != 200) {
      kj::throwRecoverableException(kj::Exception(kj::Exception::Type::FAILED, __FILE__, __LINE__,
          kj::str("Trusted source fetch failed: ", response.statusCode)));
    }
    auto length =
        KJ_REQUIRE_NONNULL(response.body->tryGetLength(), "Trusted source omitted its length");
    const char* refusal = nullptr;
    while (!slot.reservation->retainSource(length, &refusal)) {
      if (state.durableHome != 0 || !resources->reclaim(length)) {
        if (slot.reservation->retainSource(length, &refusal)) break;
        kj::throwRecoverableException(
            state.durableHome != 0 ? durableCopyBudgetRefusal(refusal) : capacityError());
      }
    }
    auto content = co_await response.body->readAllText(256u << 20);
    slot.loadStage = threaded::LoadStage::DECODE;
    std::unique_ptr<JsonDoc> source;
    try {
      source = std::make_unique<JsonDoc>(content);
    } catch (kj::Exception &error) {
      auto group = KJ_UNWRAP_OR(server::tryNewIsolateGroup(), {
        noSandboxRoom(*resources);
        if (state.durableHome != 0) {
          kj::throwRecoverableException(durableOpenRefusal(
              capacityError(), OpenRefusal::CAPACITY, OpenResource::ADDRESS_SPACE));
        }
        kj::throwFatalException(capacityError());
      });
      IsolateLimits limits(workerLimit(descriptor, "cpuLimitMs", "COWORKERD_CPU_LIMIT_MS"),
          workerLimit(descriptor, "memoryLimitMiB", "COWORKERD_MEMORY_LIMIT_MIB"),
          invocationIdentity(slot, descriptor), slot.reservation, kj::mv(group));
      limits.sandboxName = slot.isolateLabel + "/source-json";
      limits.durableEvents = bool(slot.resetDurableRoot);
      isolateCreationAttempts.fetch_add(1);
      KJ_IF_SOME(failure, sourceJsonFailure(content, limits)) {
        kj::throwRecoverableException(
            kj::Exception(kj::Exception::Type::FAILED, __FILE__, __LINE__, kj::mv(failure)));
      }
      kj::throwRecoverableException(kj::mv(error));
    }
    slot.loadStage = threaded::LoadStage::PACKAGE;
    KJ_REQUIRE(text(source->get(), "workerId") == text(descriptor, "workerId") &&
            text(source->get(), "versionId") == text(descriptor, "versionId") &&
            text(source->get(), "contentHash") == text(descriptor, "contentHash"),
        "Trusted source identity mismatch");
    co_return text(source->get(), "source");
  }

  // The new module registry, when the Worker's compatibility flags select it as upstream's server
  // selects it (isNewModuleRegistryEnabled(): the date, new_module_registry and
  // legacy_module_registry; a Python Worker never), built as upstream's server builds it, with no
  // extensions and no fallback service. Each load builds its own, so each isolate copy of a Worker
  // has its own registry. Its text, data, JSON, CommonJS and WebAssembly modules point into
  // `source`, which points into the slot's config arena; the slot destroys its Worker before that
  // arena. Its ES modules are copied once into storage the registry keeps.
  //
  // A registry that cannot be built from the package (two modules with one name, for example) is
  // the package's own load failure, at the package stage.
  static kj::Maybe<kj::Arc<jsg::modules::ModuleRegistry>> buildModuleRegistry(Slot &slot,
      const Worker::Script::Source &source, CompatibilityFlags::Reader flags,
      const api::pyodide::PythonConfig &python, const jsg::Url &bundleBase) {
    if (!isNewModuleRegistryEnabled(flags)) return kj::none;
    const auto stage = slot.loadStage;
    slot.loadStage = threaded::LoadStage::PACKAGE;
    auto registry = server::WorkerdApi::newWorkerdModuleRegistry(
        source.variant.tryGet<Worker::Script::ModulesSource>(), flags, python, bundleBase,
        capnp::List<server::config::Extension>::Reader(), kj::none,
        api::pyodide::ArtifactBundler::makeDisabledBundler());
    slot.loadStage = stage;
    return kj::mv(registry);
  }

  kj::Own<Worker> compile(Slot &slot, Json::Reader descriptor, kj::StringPtr source,
      kj::Maybe<CompilerAllocation&> allocation = kj::none) {
    // The slot keeps these arenas after the synchronous compiler releases its load state.
    slot.flagsArena.allocation = allocation;
    slot.configArena.allocation = allocation;
    KJ_DEFER({
      slot.flagsArena.allocation = kj::none;
      slot.configArena.allocation = kj::none;
    });
#ifdef COWORKERD_ORDINARY_TEST_BUILD
    KJ_IF_SOME(load, allocation) {
      slot.configArena.refuseNextSegmentForTest =
          load.testPoint == CompilerAllocation::TestPoint::CONFIG;
    }
#endif
    slot.loadStage = threaded::LoadStage::PACKAGE;
    Reporter reporter;
    // A durable package reaches this compiler after DurableBootstrap has checked the trusted root plan.
    const bool productPlatform = slot.resetDurableRoot && productPlatformPlan(field(descriptor, "rootPlan"));
    auto flags = compileTenantFlags(slot, descriptor, reporter, productPlatform);
    auto config = slot.configArena.initRoot<server::config::Worker>();
    auto main = text(descriptor, "mainModule");
    if (field(descriptor, "format").isString() && text(descriptor, "format") == "v2") {
      slot.loadStage = threaded::LoadStage::PACKAGE;
      CompilerArena payloadArena{allocation}, manifestArena{allocation};
      auto payload = decodeJson(source, payloadArena);
      auto manifestText = text(payload, "manifest");
      KJ_REQUIRE(digest(manifestText.asBytes()) == str(descriptor, "contentHash"),
          "Trusted package manifest hash mismatch");
      auto manifest = decodeJson(manifestText, manifestArena);
      auto declarations = field(manifest, "modules");
      KJ_REQUIRE(declarations.isArray(), "invalid module manifest");
      auto modules = config.initModules(declarations.getArray().size());
      uint next = 1;
      bool foundMain = false;
      for (auto declaration: declarations.getArray()) {
        auto name = text(declaration, "name");
        uint index = name == main ? 0 : next++;
        if (name == main) foundMain = true;
        KJ_REQUIRE(index < modules.size(), "missing main module");
        auto hash = text(declaration, "sha256");
        auto encoded = field(field(payload, "modules"), hash);
        KJ_REQUIRE(encoded.isString(), "missing module bytes");
        auto bytes = decode64(encoded.getString());
        auto view = kj::arrayPtr(reinterpret_cast<const kj::byte *>(bytes.data()), bytes.size());
        KJ_REQUIRE(
            digest(view) == hash.cStr() && bytes.size() == field(declaration, "bytes").getNumber(),
            "Trusted module content hash mismatch");
        auto module = modules[index];
        module.setName(name);
        auto type = text(declaration, "type");
        auto content = kj::StringPtr(bytes.data(), bytes.size());
        if (type == "esm")
          module.setEsModule(content);
        else if (type == "cjs")
          module.setCommonJsModule(content);
        else if (type == "text")
          module.setText(content);
        else if (type == "json")
          module.setJson(content);
        else if (type == "data")
          module.setData(view);
        else if (type == "wasm")
          module.setWasm(view);
        else
          KJ_FAIL_REQUIRE("NOT_SUPPORTED: module type");
      }
      KJ_REQUIRE(foundMain, "missing main module");
    } else {
      KJ_REQUIRE(digest(source.asBytes()) == str(descriptor, "contentHash"),
          "Trusted source content hash mismatch");
      auto module = config.initModules(1)[0];
      module.setName(main);
      module.setEsModule(source);
    }
    auto identity = kj::str("\"workerId\":", encode(field(descriptor, "workerId")),
        ",\"versionId\":", encode(field(descriptor, "versionId")),
        ",\"invocationId\":", encode(field(descriptor, "invocationId")), ",\"isolate\":\"",
        slot.isolateLabel.c_str(), "\",");
    // With a V8 sandbox per isolate, an address space without room for another one refuses this
    // Worker (the node's per-process limit normally refuses first), never ends the process.
    // Inject the factory's empty result once, only for disposable durable storage, so the
    // real refusal cleanup/retry path can be exercised without exhausting host address space.
    auto group = KJ_UNWRAP_OR(slot.resetDurableRoot && refuseDurableGroupForTest.exchange(false)
            ? kj::Maybe<v8::IsolateGroup>(kj::none)
            : server::tryNewIsolateGroup(),
        {
          noSandboxRoom(*resources);
          if (slot.resetDurableRoot) {
            kj::throwRecoverableException(durableOpenRefusal(
                capacityError(), OpenRefusal::CAPACITY, OpenResource::ADDRESS_SPACE));
          }
          kj::throwFatalException(capacityError());
        });
    auto limits = kj::refcounted<IsolateLimits>(
        workerLimit(descriptor, "cpuLimitMs", "COWORKERD_CPU_LIMIT_MS"),
        workerLimit(descriptor, "memoryLimitMiB", "COWORKERD_MEMORY_LIMIT_MIB"), kj::mv(identity),
        slot.reservation, group);
    limits->sandboxName = slot.isolateLabel;
    limits->durableEvents = bool(slot.resetDurableRoot);
    slot.limits = limits.get();
    slot.limitsOwner = kj::addRef(*limits);
    OomReportScope oom(
        limits->identity, limits->memoryMiB, limits->memory ? &limits->memory->heap : nullptr);
    isolateCreationAttempts.fetch_add(1);
    // WorkerdApi retains the configuration for the isolate's lifetime.
    static const api::pyodide::PythonConfig python{
      .createSnapshot = false, .createBaselineSnapshot = false};
    auto api = kj::heap<server::WorkerdApi>(v8, flags.asReader(),
        capnp::List<server::config::Extension>::Reader(), limits->getCreateParams(), group,
        kj::atomicRefcounted<JsgIsolateObserver>(), slot.cache, python, nullptr, kj::none, kj::none,
        limits->newExternalStringAllocator());
    auto name = kj::str(text(descriptor, "workerId"), "@", text(descriptor, "versionId"));
    // Declared before the isolate so that a load that fails tears its Worker down in this scope.
    kj::Maybe<FatalInvocation> fatal;
    auto isolate =
        kj::atomicRefcounted<Worker::Isolate>(kj::mv(api), kj::atomicRefcounted<IsolateObserver>(),
            name, kj::mv(limits), Worker::Isolate::InspectorPolicy::DISALLOW,
            Worker::LoggingOptions(Worker::ConsoleMode::STDOUT));
    fatal.emplace(slot.limits->durableEvents ? nullptr : slot.limits->isolate, slot.limits->identity);
    slot.loadStage = threaded::LoadStage::EVALUATION;
    auto extracted = server::WorkerdApi::extractSource(name, config, flags.asReader(), reporter);
    reporter.requireValid();
    // Module names and bodies live in slot.configArena, which outlives slot.worker (the same
    // invariant buildModuleRegistry() relies on); transpiled ownBody entries are copied by
    // getBundleDirectory() into File-owned buffers.
    auto files = newWorkerFileSystem(kj::heap<FsMap>(), getBundleDirectory(extracted));
    auto registry =
        buildModuleRegistry(slot, extracted, flags.asReader(), python, files->getBundleRoot());
    auto compiled = kj::atomicRefcounted<Worker::Script>(kj::mv(isolate), name, extracted,
        IsolateObserver::StartType::COLD, reporter, kj::none, SpanParent(nullptr), kj::mv(files),
        kj::mv(registry));
    reporter.requireValid();
    kj::Maybe<jsg::V8Ref<v8::Object>> exportsHandle;
    slot.loadStage = threaded::LoadStage::EVALUATION;
    auto worker =
        kj::atomicRefcounted<Worker>(kj::mv(compiled), kj::atomicRefcounted<WorkerObserver>(),
            [&](jsg::Lock &lock, const Worker::Api &api, v8::Local<v8::Object> target,
                v8::Local<v8::Object> ctxExports) {
      exportsHandle = lock.v8Ref(ctxExports);
      auto context = lock.v8Context();
      for (auto section: {"variables", "secrets"}) {
        auto values = field(descriptor, section);
        if (!values.isArray()) continue;
        for (auto variable: values.getArray()) {
          auto value = field(variable, "value");
          KJ_REQUIRE(value.isString(), "missing environment value");
          v8::Local<v8::Value> item = lock.str(value.getString());
          if (field(variable, "type").isString() && text(variable, "type") == "json") {
            slot.loadStage = threaded::LoadStage::DECODE;
            item = jsg::check(v8::JSON::Parse(context, lock.str(value.getString())));
            slot.loadStage = threaded::LoadStage::EVALUATION;
          }
          KJ_REQUIRE(
              jsg::check(target->DefineOwnProperty(context,
                  static_cast<v8::Local<v8::String>>(lock.str(text(variable, "name"))), item)),
              "invalid environment property");
        }
      }
      auto services = field(field(descriptor, "rootPlan"), "serviceBindings");
      auto objects = field(field(descriptor, "rootPlan"), "durableObjects");
      uint serviceCount = services.isArray() ? services.getArray().size() : 0;
      uint objectCount = objects.isArray() ? objects.getArray().size() : 0;
      CompilerArena globalsArena{allocation};
#ifdef COWORKERD_ORDINARY_TEST_BUILD
      KJ_IF_SOME(load, allocation) {
        globalsArena.refuseNextSegmentForTest =
            load.testPoint == CompilerAllocation::TestPoint::BINDINGS;
      }
#endif
      auto globals = globalsArena.initRoot<capnp::List<server::Global>>(serviceCount + objectCount);
      for (uint i = 0; i < serviceCount; ++i) {
        auto global = globals[i];
        global.setName(text(field(services.getArray()[i], "metadata"), "name"));
        global.setFetcher(IoContext::SPECIAL_SUBREQUEST_CHANNEL_COUNT + i);
      }
      for (uint i = 0; i < objectCount; ++i) {
        auto metadata = field(objects.getArray()[i], "metadata");
        auto name = text(metadata, "binding");
        auto global = globals[serviceCount + i];
        global.setName(name);
        auto space = slot.resetDurableRoot
            ? metadata
            : field(field(field(descriptor, "rootSelection"), "durableObjectBindings"), name);
        auto database = field(metadata, "database");
        if (database.isString() && database.getString().size() != 0) {
          auto wrapped = global.initWrapped();
          wrapped.setModuleName("cloudflare-internal:d1-api");
          wrapped.setEntrypoint("default");
          auto fetcher = wrapped.initInnerBindings(1)[0];
          fetcher.setName("fetcher");
          fetcher.setFetcher(IoContext::SPECIAL_SUBREQUEST_CHANNEL_COUNT + serviceCount + i);
        } else {
          auto ns = global.initDurableActorNamespace();
          ns.setActorChannel(i);
          ns.setUniqueKey(text(space, "namespaceId"));
        }
      }
      static_cast<const server::WorkerdApi &>(api).compileGlobals(
          lock, globals.asReader(), target, [](kj::StringPtr key) -> kj::Own<ActorIdFactory> {
        return kj::heap<ObjectIdFactory>(key);
      });
    },
            IsolateObserver::StartType::COLD, SpanParent(nullptr),
            Worker::Lock::TakeSynchronously(kj::none), reporter);
    reporter.requireValid();
    uintptr_t isolateAddress = 0;
    worker->runInLockScope(Worker::Lock::TakeSynchronously(kj::none), [&](Worker::Lock &lock) {
#ifdef COWORKERD_FATAL_TEST_BUILD
      if (!slot.resetDurableRoot) injectSyntheticCrash(slot.workerId.c_str(), true);
#endif
      lock.validateHandlers(reporter);
      slot.loopbacks.assign(reporter.entrypoints.begin(), reporter.entrypoints.end());
      auto namespaces = field(descriptor, "nativeNamespaces");
      if (namespaces.isArray())
        for (auto value: namespaces.getArray()) {
          auto name = str(value, "className");
          if (reporter.actorClasses.contains(name)) slot.loopbackActors.push_back(std::move(name));
        }
      if (slot.resetDurableRoot) {
        for (const auto &name: reporter.actorClasses) {
          if (std::find(slot.loopbackActors.begin(), slot.loopbackActors.end(), name) ==
              slot.loopbackActors.end())
            slot.loopbackActors.push_back(name);
        }
      }
      uint base = IoContext::SPECIAL_SUBREQUEST_CHANNEL_COUNT;
      auto plan = field(descriptor, "rootPlan");
      for (auto name: {"serviceBindings", "durableObjects"}) {
        auto values = field(plan, name);
        if (values.isArray()) base += values.getArray().size();
      }
      JSG_WITHIN_CONTEXT_SCOPE(lock, lock.getContext(), [&](jsg::Lock &js) {
        CompilerArena arena{allocation};
        auto globals = arena.initRoot<capnp::List<server::Global>>(
            slot.loopbacks.size() + slot.loopbackActors.size());
        for (uint i = 0; i < slot.loopbacks.size(); ++i) {
          globals[i].setName(slot.loopbacks[i].c_str());
          globals[i].setLoopbackServiceStub(base + i);
        }
        auto objects = field(field(descriptor, "rootPlan"), "durableObjects");
        uint objectCount = objects.isArray() ? objects.getArray().size() : 0;
        for (uint i = 0; i < slot.loopbackActors.size(); ++i) {
          auto &name = slot.loopbackActors[i];
          auto global = globals[slot.loopbacks.size() + i];
          global.setName(name.c_str());
          auto ns = global.initLoopbackDurableActorNamespace();
          ns.setActorChannel(objectCount + i);
          ns.setClassChannel(i);
          if (namespaces.isArray()) {
            for (auto value: namespaces.getArray()) {
              if (text(value, "className") == name.c_str()) {
                ns.setUniqueKey(text(value, "namespaceId"));
              }
            }
          }
        }
        static_cast<const server::WorkerdApi &>(worker->getIsolate().getApi())
            .compileGlobals(js, globals.asReader(), KJ_REQUIRE_NONNULL(exportsHandle).getHandle(js),
                [](kj::StringPtr key) -> kj::Own<ActorIdFactory> {
          return kj::heap<ObjectIdFactory>(key);
        });
        exportsHandle = kj::none;
      });
      isolateAddress = reinterpret_cast<uintptr_t>(lock.getIsolate());
    });
    // The durable loader makes its own post-compile check.
    reporter.requireValid(slot.limits->durableEvents ? LimitCause::NONE : slot.limits->memoryState->load());
    slot.httpEntrypoints = std::move(reporter.httpEntrypoints);
    slot.entrypoints = std::move(reporter.entrypoints);
    slot.actorClasses = std::move(reporter.actorClasses);
    slot.creates.fetch_add(1);
    compilations.fetch_add(1);
    writeLimitRow("created", slot.limits->identity, 0, slot.limits->cpuMs, slot.limits->memoryMiB);
    writeLimitRow(
        "memory-created", slot.limits->identity, 0, slot.limits->cpuMs, slot.limits->memoryMiB);
    auto row = kj::str("[threaded-worker] {\"workerId\":", encode(field(descriptor, "workerId")),
        ",\"definitionHash\":", encode(field(descriptor, "definitionHash")),
        ",\"tid\":", syscall(SYS_gettid), ",\"isolate\":", (uint64_t)isolateAddress,
        ",\"compilations\":1}\n");
    (void)!write(STDERR_FILENO, row.begin(), row.size());
    return worker;
  }

  kj::Promise<std::shared_ptr<Slot>> loadDurableWorker(
      ThreadState &state, kj::String descriptor, std::string definition) {
    JsonDoc document(descriptor);
    auto input = document.get();
    const bool platformDatabase = definition.starts_with(PLATFORM_DATABASE_COPY_PREFIX);
    std::shared_ptr<ResourceReservation> reservation;
    {
      std::lock_guard lock(durableRoutingMutex);
      reservation = std::move(durableHomes.at(state.durableHome)->home->preparation);
    }
    const bool registered = bool(reservation);
    if (!registered) {
      reservation = std::make_shared<ResourceReservation>(
          resources, workerLimit(input, "memoryLimitMiB", "COWORKERD_MEMORY_LIMIT_MIB"), platformDatabase);
    }
    if (!registered && !(co_await registerDurablePreparation(
            *reservation, platformDatabase, [this] { return reclaimIdleDatabase(); }))) {
      auto error = capacityError();
      error.setDetail(DURABLE_COPY_RESERVATION_REFUSED, kj::heapArray<kj::byte>(0));
      kj::throwRecoverableException(kj::mv(error));
    }
    auto slot = std::make_shared<Slot>();
    slot->reservation = std::move(reservation);
    slot->instance = ++nextInstance;
    slot->workerId = str(input, "workerId");
    slot->versionId = str(input, "versionId");
    slot->planRevision = std::move(definition);
    slot->isolateLabel = "coworkerd-durable:" + std::to_string(slot->instance);
    slot->homeTurn = [this, homeId = state.durableHome, loaded = slot.get()](bool entering) {
      const auto &memory = *loaded->limits->memory;
      trackDurableTurn(homeId, entering, memory.heap.load(), memory.external.load());
    };
    slot->resetDurableRoot = [this, &state](Worker::Actor &actor) {
      auto at = state.durableActorTrees.find(&actor);
      if (at == state.durableActorTrees.end()) return;
      auto root = state.durableRoots.find(at->second);
      if (root == state.durableRoots.end() || root->second.resetting) return;
      durableActorResets.fetch_add(1);
      beginDurableReset(state, at->second, limitException(LimitCause::CPU));
      if (root->second.actor.get() != &actor) {
        // A root can be awaiting this facet. Unwind the facet turn before aborting its caller.
        state.tasks.add(kj::evalLater([owner = kj::addRef(*root->second.actor)]() mutable {
          owner->abort(limitException(LimitCause::CPU));
        }));
      }
    };
    auto preparation = std::make_shared<ResourcePreparation>(slot->reservation);
    CompilerAllocation allocation;
    try {
      slot->loadStage = threaded::LoadStage::PACKAGE;
      auto source = co_await fetchSource(input, state, *slot);
      trackDurableTurn(state.durableHome, true);
      KJ_DEFER({
        const auto* memory = slot->limits ? slot->limits->memory.get() : nullptr;
        trackDurableTurn(state.durableHome, false,
            memory ? memory->heap.load() : 0, memory ? memory->external.load() : 0);
      });
#ifdef COWORKERD_ORDINARY_TEST_BUILD
      allocation.testPoint = std::exchange(state.refuseCompilerArenaForTest, kj::none);
#endif
      slot->worker = compile(*slot, input, source, allocation);
      KJ_IF_SOME(refusal, allocation.refusal) {
        kj::throwRecoverableException(refusal.clone());
      }
      if (slot->limits->memoryState->load() == LimitCause::MEMORY)
        kj::throwRecoverableException(limitException(LimitCause::MEMORY));
    } catch (kj::Exception& error) {
      // The arena can record a process refusal even if startup translated it.
      if (allocation.refusal != kj::none ||
          (slot->limits && slot->limits->startupEndedForProcess())) {
        kj::throwRecoverableException(durableOpenRefusal(
            kj::mv(error), OpenRefusal::CAPACITY, OpenResource::MEMORY));
      }
      if (error.getDetail(DURABLE_COPY_RESERVATION_REFUSED) != kj::none ||
          error.getDetail(DURABLE_OPEN_REFUSAL) != kj::none) throw;
      if (isCapacityError(error)) {
        kj::throwRecoverableException(durableOpenRefusal(
            kj::mv(error), OpenRefusal::CAPACITY, OpenResource::MEMORY));
      }
      const bool exceeded = slot->limits &&
          (slot->limits->startupCause.load() == LimitCause::CPU ||
              slot->limits->memoryState->load() == LimitCause::MEMORY);
      const auto refusal = exceeded ? OpenRefusal::LOAD_LIMIT_EXCEEDED
          : slot->loadStage == threaded::LoadStage::PACKAGE ? OpenRefusal::LOAD_PACKAGE_UNAVAILABLE
          : OpenRefusal::LOAD_EVALUATION_FAILED;
      // Redact complete values before taking the prefix, including values
      // that cross the diagnostic's truncation boundary.
      std::vector<std::string_view> sensitive;
      for (auto section: {"secrets", "variables"}) {
        const size_t minimum = kj::StringPtr(section) == "secrets" ? 1 : 4;
        auto values = field(input, section);
        if (!values.isArray()) continue;
        for (auto item: values.getArray()) {
          auto value = field(item, "value");
          if (value.isString() && value.getString().size() >= minimum) {
            auto secret = value.getString();
            sensitive.emplace_back(secret.begin(), secret.size());
          }
        }
      }
      const auto description = error.getDescription();
      std::string_view remaining(description.begin(), description.size());
      std::string diagnostic;
      constexpr size_t MAX_DIAGNOSTIC = 512;
      while (!remaining.empty() && diagnostic.size() < MAX_DIAGNOSTIC) {
        size_t matched = 0;
        for (auto value: sensitive) {
          if (remaining.starts_with(value)) matched = std::max(matched, value.size());
        }
        if (matched == 0) {
          auto ch = remaining.front();
          diagnostic += static_cast<unsigned char>(ch) < 0x20 ? ' ' : ch;
          remaining.remove_prefix(1);
        } else {
          constexpr std::string_view replacement = "[redacted]";
          if (diagnostic.size() + replacement.size() > MAX_DIAGNOSTIC) break;
          diagnostic += replacement;
          remaining.remove_prefix(matched);
        }
      }
      KJ_LOG(WARNING, "Durable Object Worker load failed",
          slot->workerId.c_str(), slot->versionId.c_str(), diagnostic.c_str());
      kj::throwRecoverableException(durableOpenRefusal(kj::mv(error), refusal));
    }
    slot->complete = true;
    co_return slot;
  }

  kj::Promise<std::shared_ptr<Slot>> getDurableWorker(
      ThreadState &state, kj::StringPtr descriptor, const std::string &definition) {
    if (state.durableSlot && state.durableSlot->planRevision == definition) {
      co_return state.durableSlot;
    }
    KJ_REQUIRE(state.durableRoots.empty(), "durable home still owns a different isolate");
    KJ_REQUIRE(!state.durableLoad || state.durableLoad->definition == definition,
        "durable home is loading a different definition");
    state.durableSlot.reset();
    {
      std::lock_guard lock(durableRoutingMutex);
      auto &home = *durableHomes.at(state.durableHome)->home;
      home.warmDefinition.clear();
      home.memory = home.heapBytes = home.copyInstance = 0;
      home.databaseReservation.reset();
    }
    if (!state.durableLoad) {
      state.durableLoad.emplace(ThreadState::DurableLoad{
        .definition = definition,
        .promise = loadDurableWorker(state, kj::str(descriptor), definition).fork(),
      });
    }
    ++state.durableLoad->waiters;
    // Runs when this waiter returns, fails or is canceled. Dropping the load with its
    // last waiter cancels a load nobody waits for, before another definition can find it.
    KJ_DEFER({
      auto &load = *state.durableLoad;
      if (--load.waiters == 0) {
        if (!load.settled) canceledLoads.fetch_add(1);
        state.durableLoad.reset();
      }
    });
    std::shared_ptr<Slot> loaded;
    try {
      loaded = co_await state.durableLoad->promise.addBranch();
    } catch (...) {
      state.durableLoad->settled = true;
      throw;
    }
    state.durableLoad->settled = true;
    state.durableSlot = loaded;
    {
      std::lock_guard lock(durableRoutingMutex);
      auto &home = *durableHomes.at(state.durableHome)->home;
      home.warmDefinition = loaded->planRevision;
      home.copyInstance = loaded->instance;
      if (loaded->reservation->returned) home.databaseReservation = loaded->reservation;
    }
    co_return loaded;
  }

  std::shared_ptr<Slot> checkedResident(ThreadState& state, uint64_t residentInstance) {
    KJ_REQUIRE(state.ordinaryResident!=nullptr && residentInstance!=0);
    auto resident = *state.ordinaryResident;
    if (!resident || resident->instance != residentInstance || !resident->reusableOrdinary() ||
        resident->worker == kj::none || resident->ordinaryBindings == kj::none) {
      kj::throwRecoverableException(capacityError());
    }
    resident->lastUseNs.store(nowNs());
    return resident;
  }

  kj::Promise<std::shared_ptr<Slot>> getWorker(
      Json::Reader descriptor, ThreadState &state, bool &coldLoaded, uint64_t residentInstance = 0) {
    auto plan = field(descriptor, "rootPlan");
    auto selection = field(descriptor, "rootSelection");
    if (residentInstance != 0) {
      // Open checked the route and the selected copy. The isolate can still
      // hit a memory limit before the dispatcher runs. Never load from an
      // abbreviated descriptor or silently switch to a different instance.
      KJ_REQUIRE(state.ordinaryResident != nullptr && !flag(descriptor, "trial") &&
          field(selection, "kind").isString() && text(selection, "kind") == "plain" &&
          flag(selection, "dispatchChecked"), "missing ordinary invocation selection");
      auto resident = checkedResident(state, residentInstance);
      coldLoaded = false;
      co_return resident;
    }
    if (!field(plan, "kind").isString() || text(plan, "kind") != "tenant" ||
        !field(plan, "namespaces").isArray() || field(plan, "namespaces").getArray().size() != 0 ||
        !field(selection, "kind").isString() || text(selection, "kind") != "plain" ||
        !flag(selection, "dispatchChecked")) {
      kj::throwRecoverableException(kj::Exception(kj::Exception::Type::FAILED, __FILE__, __LINE__,
          kj::str("Missing trusted ordinary worker plan")));
    }
    auto fingerprint = field(plan, "versionFingerprint");
    const auto route = ordinaryRouteKey(descriptor);
    auto key = route;
    if (state.ordinaryResident != nullptr) {
      KJ_REQUIRE(state.ordinaryCopy.substr(0, 64) == route, "ordinary routing identity changed");
      key = state.ordinaryCopy;
      auto& resident = *state.ordinaryResident;
      if (resident && resident->reusableOrdinary()) {
        resident->lastUseNs.store(nowNs());
        KJ_IF_SOME(error, resident->error) {
          kj::throwRecoverableException(error.clone());
        }
        coldLoaded = false;
        co_return resident;
      }
      *state.ordinaryLoaded = false;
    }
    for (;;) {
      std::shared_ptr<Slot> slot;
      bool creator = false;
      for (;;) {
        std::shared_ptr<Slot> condemned;
        bool full = false;
        bool gone = false;
        {
          std::lock_guard lock(registryMutex);
          auto at = registry.find(key);
          if (at != registry.end() && at->second->complete.load() && at->second->worker != kj::none &&
              at->second->limits->memoryState->load() == LimitCause::MEMORY) {
            condemned = std::move(at->second);
            registry.erase(at);
            retiredSlots.push_back(condemned);
            at = registry.end();
          }
          if (at != registry.end())
            slot = at->second;
          else if (tenantIsGoneLocked(str(descriptor, "workerId")))
            gone = true;
          else if (expansionPaused())
            kj::throwRecoverableException(capacityError());
          else {
            auto reservation = std::make_shared<ResourceReservation>(
                resources, workerLimit(descriptor, "memoryLimitMiB", "COWORKERD_MEMORY_LIMIT_MIB"));
            if (!reservation->registerPreparation())
              full = true;
            else {
              slot = std::make_shared<Slot>();
              slot->reservation = std::move(reservation);
              slot->instance = ++nextInstance;
              slot->workerId = str(descriptor, "workerId");
              slot->versionId = str(descriptor, "versionId");
              slot->planRevision = fingerprint.isString()
                  ? std::string(fingerprint.getString().cStr())
                  : str(descriptor, "definitionHash");
              slot->isolateLabel = "coworkerd-v1:" + slot->workerId + "@" + slot->versionId + "#" +
                  digest(kj::arrayPtr(reinterpret_cast<const kj::byte *>(key.data()), key.size()));
              registry.emplace(key, slot);
              creator = true;
            }
          }
        }
        // Release a condemned owner reference even if no replacement fits.
        if (state.ordinaryResident != nullptr) *state.ordinaryResident = slot;
        if (condemned) {
          resources->evictions.fetch_add(1);
          condemned.reset();
          reapRetired();
          if (full) continue;
        }
        if (gone) kj::throwRecoverableException(KJ_EXCEPTION(FAILED, "the tenant was deleted"));
        if (!full) break;
        if (!reclaimForOrdinaryClaim()) {
          resources->rejections.fetch_add(1);
          kj::throwRecoverableException(capacityError());
        }
      }
      if (creator) {
        auto preparation = std::make_shared<ResourcePreparation>(slot->reservation);
        auto trace = [&](const char *phase) {
          if (!traceForTest()) return;
          auto row =
              kj::str("[threaded-load] {\"workerId\":", encode(field(descriptor, "workerId")),
                  ",\"phase\":\"", phase, "\",\"atNs\":", nowNs(), "}\n");
          (void)!write(STDERR_FILENO, row.begin(), row.size());
        };
        auto remove = [this, &key, &slot] {
          std::lock_guard lock(registryMutex);
          auto found = registry.find(key);
          if (found != registry.end() && found->second == slot) registry.erase(found);
        };
        auto publish = [&slot] {
          std::vector<kj::Own<kj::CrossThreadPromiseFulfiller<void>>> waiters;
          {
            std::lock_guard lock(slot->mutex);
            slot->complete = true;
            waiters.swap(slot->waiters);
          }
          for (auto &waiter: waiters) waiter->fulfill();
        };
        auto cancel = kj::defer([&] {
          if (!slot->complete) {
            canceledLoads.fetch_add(1);
            slot->retryableLoad.store(true);
            remove();
            if (state.ordinaryResident != nullptr && *state.ordinaryResident == slot)
              state.ordinaryResident->reset();
            slot->error =
                KJ_EXCEPTION(DISCONNECTED, "Worker initialization canceled before publication");
            publish();
          }
        });
        bool fetched = false;
        CompilerAllocation allocation;
        bool compilerAllocationRefused = false;
        const auto loadBy = nowNs() + ORDINARY_LOAD_NS;
        try {
          trace("source-start");
          slot->loadStage = threaded::LoadStage::PACKAGE;
          auto source = co_await state.io.provider->getTimer().timeoutAt(threaded::deadlineAfter(int64_t(ORDINARY_LOAD_NS) * kj::NANOSECONDS), fetchSource(descriptor, state, *slot));
          trace("source-end");
          fetched = true;
#ifdef COWORKERD_ORDINARY_TEST_BUILD
          allocation.testPoint = std::exchange(state.refuseCompilerArenaForTest, kj::none);
#endif
          auto worker = compile(*slot, descriptor, source, allocation);
          if (fingerprint.isString()) {
            auto arena = slot->configArena.getOrphanage();
            slot->ordinaryBindings.emplace(Slot::Bindings{
              arena.newOrphanCopy(field(plan, "serviceBindings")),
              arena.newOrphanCopy(field(plan, "durableObjects")),
              arena.newOrphanCopy(field(descriptor, "nativeNamespaces")),
              ordinaryTarget(arena, descriptor),
              arena.newOrphanCopy(field(selection, "durableObjectBindings"))});
          }
          KJ_IF_SOME(refusal, allocation.refusal) {
            kj::throwRecoverableException(refusal.clone());
          }
          KJ_REQUIRE(nowNs() < loadBy, "ordinary Worker initialization timed out");
          slot->worker = kj::mv(worker);
          trace("compiled");
        } catch (kj::Exception &error) {
          // KJ treats an exception moved out of a Maybe as none.
          compilerAllocationRefused = allocation.refusal != kj::none;
          auto failure = kj::mv(allocation.refusal.orDefault(error));
          if (compilerAllocationRefused)
            failure.setDetail(CAPACITY_DETAIL, kj::heapArray<kj::byte>(0));
          auto stage = kj::heapArray<kj::byte>(1);
          stage[0] = static_cast<kj::byte>(slot->loadStage);
          failure.setDetail(LOAD_STAGE_DETAIL, kj::mv(stage));
          slot->error.emplace(kj::mv(failure));
        }
        // An allocator-origin refusal already carries process capacity and a load stage. A startup
        // that put the Worker over its own limit stays the Worker's failure.
        const bool pressure = !compilerAllocationRefused && slot->limits &&
            slot->limits->startupEndedForProcess();
        const bool deadlineExpired = slot->error != kj::none && nowNs() >= loadBy;
        if (loadFailureRetryable(slot->error, fetched, pressure, deadlineExpired)) {
          slot->retryableLoad.store(true);
          remove();
        }
        publish();
      } else {
        auto signal = kj::newPromiseAndCrossThreadFulfiller<void>();
        bool wait;
        {
          std::lock_guard lock(slot->mutex);
          wait = !slot->complete;
          if (wait) slot->waiters.push_back(kj::mv(signal.fulfiller));
        }
        if (wait) co_await signal.promise;
      }
      KJ_IF_SOME(error, slot->error) {
        if (slot->retryableLoad.load()) {
          if (state.ordinaryResident != nullptr && *state.ordinaryResident == slot)
            state.ordinaryResident->reset();
          if (!creator) continue;
        } else {
          slot->lastUseNs.store(nowNs());
          KJ_IF_SOME(publish, state.publishOrdinaryWorker) {
            publish(slot->instance);
          }
        }
        kj::throwRecoverableException(error.clone());
      }
      slot->lastUseNs.store(nowNs());
      KJ_IF_SOME(publish, state.publishOrdinaryWorker) {
        publish(slot->instance);
      }
      coldLoaded = creator;
      co_return slot;
    }
  }
};

DurableBudgetRelease::~DurableBudgetRelease() {
  server.queueBudgetRelease(ticket);
}

struct DurableSocketStart {
  std::function<void()> opened;
  std::shared_ptr<server::DurableIdleLifecycle> idle;
  kj::String invocation;
  const kj::HttpHeaderTable& headers;
  std::shared_ptr<DurableTreeContext> tree;
};

struct StagedDurableUpgrade {
  uint facet;
  kj::Rc<LegacyHibernationManagerImpl> manager;
};
void beginDurableUpgrade(DurableTreeContext &tree, kj::StringPtr invocation);
void finishDurableUpgrade(DurableTreeContext &tree, kj::StringPtr invocation);
kj::Maybe<StagedDurableUpgrade> findDurableUpgrade(
    DurableTreeContext &tree, kj::StringPtr token, kj::StringPtr invocation);

class DurableSocketStream final: public kj::WebSocket {
 public:
  DurableSocketStream(kj::Own<kj::WebSocket> inner, std::shared_ptr<server::DurableIdleLifecycle> idle)
      : inner(kj::mv(inner)), idle(std::move(idle)) {}

  kj::Promise<void> send(kj::ArrayPtr<const kj::byte> message) override {
    touch();
    return inner->send(message);
  }
  kj::Promise<void> send(kj::ArrayPtr<const char> message) override {
    touch();
    return inner->send(message);
  }
  kj::Promise<Message> receive(size_t maxSize) override {
    return inner->receive(maxSize).then([this](Message message) {
      touch();
      return kj::mv(message);
    });
  }
  kj::Promise<void> close(uint16_t code, kj::StringPtr reason) override { return inner->close(code, reason); }
  void disconnect() override { inner->disconnect(); }
  void abort() override { inner->abort(); }
  kj::Promise<void> whenAborted() override { return inner->whenAborted(); }
  uint64_t sentByteCount() override { return inner->sentByteCount(); }
  uint64_t receivedByteCount() override { return inner->receivedByteCount(); }
  kj::Maybe<kj::String> getPreferredExtensions(ExtensionsContext context) override {
    return inner->getPreferredExtensions(context);
  }

 private:
  void touch() {
    idle->eventFinished(server::DurableAdmission::Clock::now());
  }
  kj::Own<kj::WebSocket> inner;
  std::shared_ptr<server::DurableIdleLifecycle> idle;
};

using DurableResponseMark = kj::Function<bool(server::DurableAdmission::Time)>;

class DurableHttp final: public kj::HttpService {
 public:
  DurableHttp(kj::Own<WorkerInterface> worker, kj::Maybe<DurableSocketStart> socket,
      kj::Maybe<DurableResponseMark> markResponse, std::shared_ptr<ExecutionStart> execution)
      : worker(kj::mv(worker)), socket(kj::mv(socket)), markResponse(kj::mv(markResponse)),
        execution(std::move(execution)) {}

  kj::Promise<void> request(kj::HttpMethod method,
      kj::StringPtr url,
      const kj::HttpHeaders &headers,
      kj::AsyncInputStream &body,
      Response &response) override {
    try {
      if (execution) {
        execution->begin();
      }
      if (headers.get(kj::HttpHeaderId::UPGRADE) != kj::none) {
        KJ_IF_SOME(start, socket) {
          beginDurableUpgrade(*start.tree, start.invocation);
          KJ_DEFER(finishDurableUpgrade(*start.tree, start.invocation));
          struct UpgradingResponse final: Response {
            UpgradingResponse(Response& inner, DurableSocketStart& start,
                std::shared_ptr<ExecutionStart> execution)
                : inner(inner), start(start), execution(std::move(execution)) {}
            kj::Own<kj::AsyncOutputStream> send(uint status, kj::StringPtr text,
                const kj::HttpHeaders& headers, kj::Maybe<uint64_t> size) override {
              return inner.send(status, text, headers, size);
            }
            kj::Own<kj::WebSocket> acceptWebSocket(const kj::HttpHeaders& headers) override {
              constexpr auto marker = LegacyHibernationManagerImpl::NODE_SOCKET_HEADER;
              kj::HttpHeaders outgoing(start.headers);
              kj::Maybe<kj::StringPtr> pending;
              headers.forEach([&](kj::StringPtr name, kj::StringPtr value) {
                if (strcasecmp(name.cStr(), marker.cStr()) == 0) {
                  pending = value;
                } else {
                  outgoing.addPtrPtr(name, value);
                }
              });
              KJ_IF_SOME(id, pending) {
                auto upgrade = KJ_REQUIRE_NONNULL(findDurableUpgrade(*start.tree, id, start.invocation),
                    "node-owned WebSocket is missing from the admitted tree");
                auto trusted = upgrade.facet == 0 ? kj::str(start.invocation)
                                                  : kj::str(start.invocation, ":", upgrade.facet);
                outgoing.addPtrPtr(marker, trusted);
                auto accepted = inner.acceptWebSocket(outgoing);
                // The binding channel acknowledges this transport separately
                // from HTTP-over-Cap'n-Proto's WebSocket pipe.
                attaching = upgrade.manager->activateNodeSocket(id, start.invocation)
                                .then([execution = execution] {
                  if (execution) {
                    KJ_IF_SOME(detach, execution->detachDurableForeground) { detach(); }
                  }
                })
                                .attach(kj::mv(upgrade.manager))
                                .eagerlyEvaluate(nullptr);
                return accepted;
              }
              auto opened = inner.acceptWebSocket(outgoing);
              start.opened();
              return kj::heap<DurableSocketStream>(kj::mv(opened), start.idle);
            }
            Response& inner;
            DurableSocketStart& start;
            std::shared_ptr<ExecutionStart> execution;
            kj::Maybe<kj::Promise<void>> attaching;
          } upgrading(response, start, execution);
          co_await worker->request(method, url, headers, body, upgrading);
          KJ_IF_SOME(attachment, upgrading.attaching) {
            co_await kj::mv(attachment);
          }
          co_return;
        } else {
          unsupported("WebSockets in the durable test role");
        }
      }
      KJ_IF_SOME(mark, markResponse) {
        std::optional<server::DurableAdmission::Time> completed;
        kj::Function<void()> observeResponse([&] {
          const auto now = server::DurableAdmission::Clock::now();
          if (!mark(now)) completed = now;
        });
        threaded::DurableReplyResponse tracked(response, observeResponse, method == kj::HttpMethod::HEAD);
        co_await worker->request(method, url, headers, body, tracked);
        tracked.finish();
        if (completed) {
          // The final write can resolve before the handler releases its pending
          // I/O. Recheck eligibility with the original completion timestamp.
          if (!mark(*completed) && execution) {
            KJ_IF_SOME(detach, execution->detachDurableForeground) { detach(); }
          }
        }
      } else {
        co_await worker->request(method, url, headers, body, response);
      }
    } catch (const kj::Exception &error) {
      reportDurableFailureForTest("HTTP event", error);
      throw;
    }
  }

 private:
  kj::Own<WorkerInterface> worker;
  kj::Maybe<DurableSocketStart> socket;
  kj::Maybe<DurableResponseMark> markResponse;
  std::shared_ptr<ExecutionStart> execution;
};

struct DurableAlarmEvent {
  kj::Own<Worker::Actor> actor;
  kj::Date scheduledTime;
  uint32_t retryCount;
  bool clear;
  std::optional<uint64_t> admissionDeadlineNs;
};

// This service is selected by the trusted event descriptor. A Worker fetch
// to the same URL uses its regular entrypoint.
class DurableAlarmHttp final: public kj::HttpService {
 public:
  DurableAlarmHttp(
      kj::Own<WorkerInterface> worker, DurableAlarmEvent event, const kj::HttpHeaderTable &headers,
      kj::Timer& timer, std::shared_ptr<ExecutionStart> execution)
      : worker(kj::mv(worker)),
        event(kj::mv(event)),
        headers(headers),
        timer(timer),
        execution(std::move(execution)) {}

  kj::Promise<void> request(kj::HttpMethod method,
      kj::StringPtr url,
      const kj::HttpHeaders&,
      kj::AsyncInputStream&,
      Response& response) override {
    KJ_REQUIRE(
        method == kj::HttpMethod::POST && url == "http://coworkerd-node/__coworkerd/durable-alarm",
        "invalid alarm event");
    KJ_REQUIRE(worker.get() != nullptr, "one call per alarm event");
    auto entry = kj::mv(worker);
    auto& actor = *event.actor;
    auto& gate = actor.getOutputGate();
    auto &storage = KJ_REQUIRE_NONNULL(kj::tryDowncast<ActorSqlite>(
        KJ_REQUIRE_NONNULL(actor.getPersistent(), "an alarm requires persistent storage")));
    if (event.admissionDeadlineNs) {
      const auto deadline = *event.admissionDeadlineNs;
      const auto now = nowNs();
      KJ_REQUIRE(now < deadline, "alarm expired before execution");
      const auto expires = kj::systemPreciseMonotonicClock().now() + (deadline - now) * kj::NANOSECONDS;
      co_await timer.timeoutAt(expires, gate.wait(nullptr));
      KJ_REQUIRE(nowNs() < deadline, "alarm expired before execution");
    } else {
      co_await gate.wait(nullptr);
    }

    kj::StringPtr outcome;
    auto confirmedTime = storage.confirmedAlarmTime();
    if (event.clear) {
      if (execution) execution->begin();
      co_await entry->abandonAlarm(event.scheduledTime);
      co_await gate.wait(nullptr);
      confirmedTime = storage.confirmedAlarmTime();
      if (confirmedTime == kj::none) {
        outcome = "cleared";
      } else {
        outcome = confirmedTime != event.scheduledTime ? "notDue" : "unavailable";
      }
    } else if (confirmedTime != event.scheduledTime) {
      outcome = "notDue";
    } else {
      WorkerInterface::AlarmResult result;
      if (execution) execution->begin();
      try {
        result = co_await entry->runAlarm(event.scheduledTime, event.retryCount);
      } catch (const kj::Exception &error) {
        const auto description = error.getDescription();
        const auto tunneled = jsg::tunneledErrorType(description);
        const bool tenantFailure = error.getDetail(jsg::EXCEPTION_IS_USER_ERROR) != kj::none ||
            jsg::isExceptionFromInputGateBroken(description) ||
            (tunneled.isJsgError && !tunneled.isInternal &&
                (!tunneled.isDurableObjectReset ||
                    description.startsWith("broken.constructorFailed;"_kj)));
        if (!tenantFailure) throw;
        result.outcome = EventOutcome::EXCEPTION;
        result.retry = error.getDetail(jsg::EXCEPTION_DURABLE_OBJECT_ABORT_NO_RETRY) == kj::none;
      }
      if (result.outcome == EventOutcome::OK) {
        co_await gate.wait(nullptr);
        outcome = "fired";
      } else if (!result.retry && result.outcome == EventOutcome::CANCELED) {
        co_await gate.wait(nullptr);
        confirmedTime = storage.confirmedAlarmTime();
        outcome = confirmedTime != event.scheduledTime ? "notDue" : "unavailable";
      } else if (!result.retry) {
        outcome = "stop";
      } else if (result.retryCountsAgainstLimit) {
        outcome = "failed";
      } else {
        outcome = "unavailable";
      }
    }
    auto atUnixMs = (confirmedTime.orDefault(kj::UNIX_EPOCH) - kj::UNIX_EPOCH) / kj::MILLISECONDS;
    auto json = outcome == "notDue"
        ? kj::str("{\"outcome\":\"notDue\",\"atUnixMs\":", atUnixMs, "}")
        : kj::str("{\"outcome\":\"", outcome, "\"}");
    auto body = response.send(200, "OK", kj::HttpHeaders(headers), json.size());
    co_await body->write(json.asBytes());
  }

 private:
  kj::Own<WorkerInterface> worker;
  DurableAlarmEvent event;
  const kj::HttpHeaderTable& headers;
  kj::Timer& timer;
  std::shared_ptr<ExecutionStart> execution;
};

struct DurableSocketEvent {
  enum class Kind { TEXT, BINARY, CLOSE, ERROR };
  kj::Own<Worker::Actor> actor;
  kj::String socketId;
  uint64_t position;
  Kind kind;
  size_t bytes;
  uint16_t closeCode = 0;
  bool wasClean = false;
  kj::Maybe<kj::Date> lastAutoResponse;
};

DurableSocketEvent readDurableSocketEvent(Json::Reader descriptor, kj::Own<Worker::Actor> actor) {
  using Kind = DurableSocketEvent::Kind;
  auto name = text(descriptor, "kind");
  Kind kind;
  size_t limit = 32u << 20;
  if (name == "text") {
    kind = Kind::TEXT;
  } else if (name == "binary") {
    kind = Kind::BINARY;
  } else if (name == "close") {
    kind = Kind::CLOSE;
    limit = 123;  // A close control frame allows 125 bytes, including its two-byte status.
  } else {
    KJ_REQUIRE(name == "error", "invalid durable socket event kind");
    kind = Kind::ERROR;
    limit = 0;
  }
  const auto bytes = durableNumber(descriptor, "bytes");
  KJ_REQUIRE(bytes <= limit, "invalid durable socket event size");
  DurableSocketEvent event{kj::mv(actor), text(descriptor, "id"),
    durableNumber(descriptor, "frame"), kind, static_cast<size_t>(bytes)};
  if (kind == Kind::CLOSE) {
    const auto code = durableNumber(descriptor, "code");
    KJ_REQUIRE(code <= UINT16_MAX, "invalid durable socket close code");
    event.closeCode = static_cast<uint16_t>(code);
    event.wasClean = flag(descriptor, "wasClean");
  }
  if (field(descriptor, "autoResponseUnixMs").isString()) {
    const auto milliseconds = durableNumber(descriptor, "autoResponseUnixMs");
    KJ_REQUIRE(milliseconds <= INT64_MAX / 1000000);
    event.lastAutoResponse = kj::UNIX_EPOCH + milliseconds * kj::MILLISECONDS;
  }
  return event;
}

class DurableSocketHttp final: public kj::HttpService {
 public:
  DurableSocketHttp(kj::Own<WorkerInterface> worker, DurableSocketEvent event,
      const kj::HttpHeaderTable& headers, std::shared_ptr<ExecutionStart> execution)
      : worker(kj::mv(worker)), event(kj::mv(event)), headers(headers), execution(std::move(execution)) {}

  kj::Promise<void> request(kj::HttpMethod method, kj::StringPtr url,
      const kj::HttpHeaders&, kj::AsyncInputStream& body, Response& response) override {
    KJ_REQUIRE(method == kj::HttpMethod::POST &&
        url == "http://coworkerd-node/__coworkerd/durable-socket", "invalid socket event");
    KJ_REQUIRE(worker.get() != nullptr, "one call per socket event");
    KJ_REQUIRE(body.tryGetLength() == event.bytes, "invalid durable socket body length");
    // The node relay holds the queued frame. Charge the whole value when the home reads it.
    kj::Own<void> frameCredit;
    if (execution && execution->bulk) frameCredit = execution->bulk->reserveIncomingMessage(event.bytes);
    auto entry = kj::mv(worker);
    kj::Maybe<api::HibernatableSocketParams> params;
    using Kind = DurableSocketEvent::Kind;
    if (event.kind == Kind::BINARY) {
      auto bytes = kj::heapArray<kj::byte>(event.bytes);
      if (bytes.size() > 0) co_await body.read(bytes.asPtr());
      params.emplace(kj::mv(bytes), kj::String());
    } else if (event.kind == Kind::ERROR) {
      params.emplace(KJ_EXCEPTION(FAILED, "WebSocket transport error"), kj::String());
    } else {
      auto text = kj::heapString(event.bytes);
      if (text.size() > 0) co_await body.read(text.asBytes());
      if (event.kind == Kind::TEXT) {
        params.emplace(kj::mv(text), kj::String());
      } else {
        params.emplace(event.closeCode, kj::mv(text), event.wasClean, kj::String());
      }
    }
    auto managerRef = KJ_REQUIRE_NONNULL(event.actor->getHibernationManager());
    auto& manager = kj::downcast<LegacyHibernationManagerImpl>(*managerRef);
    if (execution) execution->begin();
    co_await manager.dispatchNodeSocket(*entry, kj::mv(event.socketId), event.position,
        event.lastAutoResponse, kj::mv(KJ_ASSERT_NONNULL(params)));
    co_await event.actor->getOutputGate().wait(nullptr);
    answer(response, headers, execution.get());
  }

  static void answer(
      Response &response, const kj::HttpHeaderTable &headers, ExecutionStart *execution) {
    response.send(204, "No Content", kj::HttpHeaders(headers), uint64_t{0});
    if (execution) {
      KJ_IF_SOME(detach, execution->detachDurableForeground) {
        detach();
      }
    }
  }

 private:
  kj::Own<WorkerInterface> worker;
  DurableSocketEvent event;
  const kj::HttpHeaderTable& headers;
  std::shared_ptr<ExecutionStart> execution;
};

class ChannelDispatcher final: public rpc::EventDispatcher::Server {
 public:
  ChannelDispatcher(ThreadState &state,
      kj::Own<WorkerInterface> worker,
      std::shared_ptr<Slot> bindingSlot = {},
      kj::String bindingIdentity = nullptr,
      kj::Maybe<DurableAlarmEvent> alarm = kj::none,
      kj::Maybe<DurableSocketStart> socket = kj::none,
      kj::Maybe<DurableSocketEvent> socketEvent = kj::none,
      kj::Maybe<DurableResponseMark> markResponse = kj::none,
      std::shared_ptr<ExecutionStart> execution = {})
      : state(state),
        worker(kj::mv(worker)),
        bindingSlot(std::move(bindingSlot)),
        bindingIdentity(kj::mv(bindingIdentity)),
        alarm(kj::mv(alarm)), socket(kj::mv(socket)), socketEvent(kj::mv(socketEvent)),
        markResponse(kj::mv(markResponse)), execution(std::move(execution)) {}
  kj::Promise<void> getHttpService(GetHttpServiceContext context) override {
    KJ_REQUIRE(worker.get() != nullptr, "one event per channel invocation");
    auto &http = state.http;
    auto bulk = execution ? execution->bulk : nullptr;
    capnp::HttpService::Client service = nullptr;
    KJ_IF_SOME(event, alarm) {
      service = http.kjToCapnp(kj::heap<DurableAlarmHttp>(
          kj::mv(worker), kj::mv(event), *state.headers, state.io.provider->getTimer(), std::move(execution)));
    } else KJ_IF_SOME(event, socketEvent) {
      service = http.kjToCapnp(kj::heap<DurableSocketHttp>(
          kj::mv(worker), kj::mv(event), *state.headers, std::move(execution)));
    } else if (state.durableHome) {
      service = http.kjToCapnp(kj::heap<DurableHttp>(
          kj::mv(worker), kj::mv(socket), kj::mv(markResponse), std::move(execution)));
    } else {
      service = http.kjToCapnp(kj::mv(worker));
    }
    if (bulk) service = kj::heap<coworkerd::native::HttpBridge>(
        kj::mv(service), std::move(bulk), coworkerd::native::HttpSide::EXECUTOR);
    context.getResults().setHttp(kj::mv(service));
    return kj::READY_NOW;
  }
  kj::Promise<void> jsRpcSession(JsRpcSessionContext context) override;

 private:
  ThreadState &state;
  kj::Own<WorkerInterface> worker;
  // Only a node-dispatched invocation receives the platform binding handshake.
  std::shared_ptr<Slot> bindingSlot;
  kj::String bindingIdentity;
  kj::Maybe<DurableAlarmEvent> alarm;
  kj::Maybe<DurableSocketStart> socket;
  kj::Maybe<DurableSocketEvent> socketEvent;
  kj::Maybe<DurableResponseMark> markResponse;
  std::shared_ptr<ExecutionStart> execution;
};

class ChannelBootstrap final: public rpc::WorkerdBootstrap::Server {
 public:
  ChannelBootstrap(ThreadState &state, kj::Rc<IoChannelFactory::SubrequestChannel> channel)
      : state(state),
        channel(kj::mv(channel)) {}
  kj::Promise<void> startEvent(StartEventContext context) override {
    IoChannelFactory::SubrequestMetadata metadata;
    auto cf = context.getParams().getCfBlobJson();
    if (cf.size() != 0) metadata.cfBlobJson = kj::str(cf);
    context.getResults().setDispatcher(
        kj::heap<ChannelDispatcher>(state, channel->startRequest(kj::mv(metadata))));
    return kj::READY_NOW;
  }

 private:
  ThreadState &state;
  kj::Rc<IoChannelFactory::SubrequestChannel> channel;
};

class RemoteChannel final: public IoChannelFactory::SubrequestChannel {
 public:
  RemoteChannel(ThreadState &state, rpc::WorkerdBootstrap::Client bootstrap)
      : state(state),
        bootstrap(kj::mv(bootstrap)) {}
  kj::Own<WorkerInterface> startRequest(IoChannelFactory::SubrequestMetadata metadata) override {
    auto request = bootstrap.startEventRequest();
    KJ_IF_SOME(cf, metadata.cfBlobJson) {
      request.setCfBlobJson(cf);
    }
    return kj::heap<RpcWorkerInterface>(state.http, state.bytes,
        getUnsupportedFrankenvalueHandler(), request.send().getDispatcher());
  }
  void requireAllowsTransfer() override {}
  kj::OneOf<kj::Array<byte>, kj::Promise<kj::Array<byte>>> getTokenMaybeSync(
      IoChannelFactory::ChannelTokenUsage) override {
    unsupported("binding persistence");
  }

 private:
  ThreadState &state;
  rpc::WorkerdBootstrap::Client bootstrap;
};

Frankenvalue readNativeProps(ThreadState &state, rpc::Frankenvalue::Reader value) {
  kj::Vector<kj::Own<Frankenvalue::CapTableEntry>> capabilities;
  auto table = value.getCapTable().getAs<capnp::List<threaded::rpc::Channel>>();
  for (auto item: table) {
    KJ_REQUIRE(item.isService(), "unsupported native props channel kind");
    capabilities.add(kj::rc<RemoteChannel>(state, item.getService()).toOwn());
  }
  return Frankenvalue::fromCapnp(value, kj::mv(capabilities));
}

using PropsMessage = kj::Own<capnp::MallocMessageBuilder>;
PropsMessage writeNativeProps(ThreadState &state, Frankenvalue &props) {
  auto message = kj::heap<capnp::MallocMessageBuilder>();
  auto root = message->initRoot<rpc::Frankenvalue>();
  props.toCapnp(root);
  auto caps = props.getCapTable();
  auto table = root.getCapTable().initAs<capnp::List<threaded::rpc::Channel>>(caps.size());
  for (auto i: kj::indices(caps)) {
    auto &channel =
        KJ_REQUIRE_NONNULL(kj::tryDowncast<IoChannelFactory::SubrequestChannel>(*caps[i]),
            "native props only transfer resolved service or actor channels");
    table[i].setService(kj::heap<ChannelBootstrap>(state, channel.addRef()));
  }
  return message;
}

// A direct binding is offered only by the node owning this ordinary plan.
// Dispatch carries the actual GET. A late or streaming response continues
// the same operation. Never re-enter the old service after submission.
class DirectBindingGet {
  static constexpr size_t LIMIT = 16 * 1024;
  ThreadState& state;
  threaded::rpc::Bootstrap::Client node;
  kj::String descriptor;

 public:
  DirectBindingGet(ThreadState& state, rpc::WorkerdBootstrap::Client& bootstrap, kj::StringPtr descriptor)
      : state(state), node(bootstrap.castAs<threaded::rpc::Bootstrap>()), descriptor(kj::str(descriptor)) {}

  static bool accepts(kj::HttpMethod method, kj::StringPtr url, const kj::HttpHeaders& headers,
      kj::AsyncInputStream& body) {
    if (method != kj::HttpMethod::GET || !url.size() || url.size() > LIMIT - 64 ||
        body.tryGetLength().orDefault(1) != 0 || headers.get(kj::HttpHeaderId::UPGRADE) != kj::none ||
        headers.get(kj::HttpHeaderId::TRANSFER_ENCODING) != kj::none ||
        headers.get(kj::HttpHeaderId::CONTENT_LENGTH).orDefault("0") != "0") return false;
    for (unsigned char c: url) if (c <= ' ' || c == 127) return false;
    size_t left = LIMIT - 64 - url.size();
    bool fits = true;
    headers.forEach([&](kj::StringPtr key, kj::StringPtr value) {
      if (left < 32 || key.size() > left - 32 || value.size() > left - 32 - key.size()) fits = false;
      else left -= 32 + key.size() + value.size();
    });
    return fits;
  }

  kj::Promise<void> request(kj::StringPtr url, const kj::HttpHeaders& fields,
      kj::AsyncInputStream& body, kj::HttpService::Response& response) {
    auto request = node.objectGetRequest();
    request.setCfBlobJson(descriptor);
    auto get = request.initRequest();
    get.setUrl(url);
    auto list = get.initHeaders(fields.size());
    unsigned index = 0;
    fields.forEach([&](kj::StringPtr key, kj::StringPtr value) {
      auto item = list[index++];
      item.setName(key);
      item.setValue(value);
    });
    auto receipt = co_await request.send();
    auto reply = receipt.getReply();
    if (reply.isStream()) {
      KJ_REQUIRE(reply.hasStream(), "missing continuation for object GET");
      auto inner = state.http.capnpToKj(reply.getStream());
      co_return co_await inner->request(kj::HttpMethod::GET, url, fields, body, response);
    }
    KJ_REQUIRE(reply.isValue() && reply.hasValue() &&
        reply.getValue().totalSize().wordCount <= 2 * LIMIT / sizeof(capnp::word),
        "invalid object GET reply");
    auto value = reply.getValue();
    auto status = value.getStatus();
    auto text = value.getStatusText();
    auto bytes = value.getBody();
    KJ_REQUIRE(status >= 200 && status <= 599 && kj::HttpHeaders::isValidHeaderValue(text) &&
        bytes.size() <= LIMIT && ((status != 204 && status != 304) || bytes.size() == 0),
        "invalid object GET status or length");
    kj::HttpHeaders headers(*state.headers);
    for (auto field: value.getHeaders()) {
      KJ_REQUIRE(field.getName().size() > 0);
      headers.addPtrPtr(field.getName(), field.getValue());
    }
    auto out = response.send(status, text, headers, bytes.size());
    if (bytes.size()) co_await out->write(bytes);
  }
};


class NodeBindingDispatcher final: public rpc::EventDispatcher::Server {
 public:
  NodeBindingDispatcher(
      rpc::WorkerdBootstrap::Client bootstrap, kj::String envelope, PropsMessage props, bool directObject)
      : bootstrap(kj::mv(bootstrap)),
        envelope(kj::mv(envelope)),
        props(kj::mv(props)), directObject(directObject) {}
  rpc::EventDispatcher::Client startEvent(bool http) {
    if (props.get() != nullptr) {
      auto request = bootstrap.castAs<threaded::rpc::Bootstrap>().startNativeEventRequest();
      if (http) request.setCfBlobJson(envelope);
      request.setCoworkerdProps(props->getRoot<rpc::Frankenvalue>());
      return request.send().getDispatcher();
    }
    auto request = bootstrap.startEventRequest();
    if (http) request.setCfBlobJson(envelope);
    return request.send().getDispatcher();
  }
  kj::Promise<void> getHttpService(GetHttpServiceContext context) override {
    return context.tailCall(startEvent(true).getHttpServiceRequest());
  }
  kj::Promise<void> jsRpcSession(JsRpcSessionContext context) override {
    if (directObject && props.get() == nullptr) {
      auto request = bootstrap.castAs<threaded::rpc::Bootstrap>().objectSessionRequest();
      request.setCfBlobJson(envelope);
      // Forward both promises without waiting for admission. The first call
      // can pipeline immediately and a rejected session must never be replayed.
      auto session = request.send();
      auto results = context.getResults();
      results.setTopLevel(session.getTopLevel());
      results.setSession(session.getSession());
      return kj::READY_NOW;
    }
    auto session = startEvent(false).jsRpcSessionRequest().send();
    auto bind = session.getTopLevel().callRequest();
    bind.setMethodName(envelope);
    auto bound = bind.send();
    auto results = context.getResults();
    results.setTopLevel(bound.getCallPipeline());
    results.setSession(session.getSession());
    return kj::READY_NOW;
  }

 private:
  rpc::WorkerdBootstrap::Client bootstrap;
  kj::String envelope;
  PropsMessage props;
  bool directObject;
};

struct BindingConnection {
  // Keep the charge until the final user drops the transport, even after
  // retirement from the directory. The stream owns the descriptor credit.
  kj::Own<void> retainedMemory;
  kj::Own<kj::NetworkAddress> address;
  kj::Own<kj::HttpClient> connector;
  kj::Own<kj::AsyncIoStream> stream;
  capnp::TwoPartyClient rpc;
  BindingConnection(kj::Own<kj::NetworkAddress> address,
      kj::Own<kj::HttpClient> connector,
      kj::Own<kj::AsyncIoStream> stream)
      : address(kj::mv(address)),
        connector(kj::mv(connector)),
        stream(kj::mv(stream)),
        rpc(*this->stream) {}
};

class SubrequestAddress final: public kj::NetworkAddress {
public:
  SubrequestAddress(ThreadedServer& server, kj::Own<kj::NetworkAddress> address)
      : server(server), address(kj::mv(address)) {}

  kj::Promise<kj::Own<kj::AsyncIoStream>> connect() override {
    auto credit = server.reserveSubrequestDescriptor();
    if (credit.get() == nullptr)
      kj::throwRecoverableException(KJ_EXCEPTION(OVERLOADED, "jsg.Error: child subrequest descriptors"));
    auto stream = co_await address->connect();
    co_return kj::mv(stream).attach(kj::mv(credit));
  }

  kj::Own<kj::ConnectionReceiver> listen() override { return address->listen(); }
  kj::Own<kj::NetworkAddress> clone() override {
    return kj::heap<SubrequestAddress>(server, address->clone());
  }
  kj::String toString() override { return address->toString(); }

private:
  ThreadedServer& server;
  kj::Own<kj::NetworkAddress> address;
};

// Only the underlying connection and its stateless entry point are shared.
// EventDispatcher, props, parent identity, subrequest slots and cancellation
// belong to each call. In particular a lost reply never causes a new send.
struct BindingChannel {
  explicit BindingChannel(kj::Promise<std::shared_ptr<BindingConnection>> connecting)
      : opening(connecting.fork()) {}
  kj::ForkedPromise<std::shared_ptr<BindingConnection>> opening;
  std::shared_ptr<BindingConnection> live;
  size_t waiters = 0;
  kj::TimePoint lastUse = kj::origin<kj::TimePoint>();
  capnp::Capability::Client bootstrap{nullptr};

  kj::Promise<void> expire(kj::Timer& timer) {
    while (timer.now() < lastUse + kj::SECONDS) {
      co_await timer.atTime(lastUse + kj::SECONDS);
    }
  }
};

kj::Promise<std::shared_ptr<BindingConnection>> connectBinding(ThreadState& state,
    kj::String addressText, ThreadedServer* subrequestServer, kj::Own<void> memory = {}) {
  auto address = co_await state.io.provider->getNetwork().parseAddress(addressText);
  if (subrequestServer)
    address = kj::heap<SubrequestAddress>(*subrequestServer, kj::mv(address));
  auto connector = kj::newHttpClient(state.io.provider->getTimer(), *state.headers, *address);
  auto tunnel = connector->connect("coworkerd-server", kj::HttpHeaders(*state.headers), {});
  auto status = co_await tunnel.status;
  KJ_REQUIRE(status.statusCode == 200, "node binding CONNECT failed");
  auto connection = std::make_shared<BindingConnection>(
      kj::mv(address), kj::mv(connector), kj::mv(tunnel.connection));
  connection->retainedMemory = kj::mv(memory);
  co_return connection;
}

kj::Promise<kj::Own<WorkerInterface>> openBinding(
    ThreadState &state, kj::String addressText, kj::String envelope, PropsMessage props = {},
    ThreadedServer* subrequestServer = nullptr, kj::Own<DirectBindingGet>* direct = nullptr) {
  KJ_REQUIRE(addressText.size() != 0, "missing node binding socket");
  auto& timer = state.io.provider->getTimer();
  std::shared_ptr<BindingConnection> connection;
  rpc::WorkerdBootstrap::Client bootstrap(nullptr);
  // Durable homes may host multiple tenants. Their control and actor-owned
  // transports stay separate from the ordinary copy's binding directory.
  if (subrequestServer && state.ordinaryResident && !state.ownerDraining && !state.stopping) {
    auto& channels = state.bindingChannels;
    const std::string_view key(addressText.begin(), addressText.size());
    auto at = channels.find(key);
    if (at == channels.end()) {
      // A bounded reserve for an idle RPC connection, independent of the
      // outstanding subrequests. Without it only use a per-call connection.
      auto memory = subrequestServer->reserveSubrequestMemory(64u << 10);
      if (memory.get() != nullptr) {
        auto pending = connectBinding(state, kj::str(addressText), subrequestServer, kj::mv(memory));
        at = channels.emplace(std::string(key), std::make_shared<BindingChannel>(kj::mv(pending))).first;
      }
    }
    if (at != channels.end()) {
      auto channel = at->second;
      if (!channel->live) {
        // Join a concurrent dial. Cancellation of the last waiter drops an
        // unfinished dial. No cancellation can remove a published channel.
        ++channel->waiters;
        KJ_DEFER(if (--channel->waiters == 0 && !channel->live) channels.erase(at));
        auto opened = co_await channel->opening.addBranch();
        if (!channel->live) {
          auto root = opened->rpc.bootstrap();
          channel->lastUse = timer.now();
          auto done = opened->rpc.onDisconnect().exclusiveJoin(channel->expire(timer));
          state.tasks.add(kj::mv(done).then([&channels, at] { channels.erase(at); },
              [&channels, at](kj::Exception&&) { channels.erase(at); }));
          channel->bootstrap = kj::mv(root);
          channel->live = std::move(opened);
          channel->opening = nullptr;
        }
      }
      connection = channel->live;
      bootstrap = channel->bootstrap.castAs<rpc::WorkerdBootstrap>();
      channel->lastUse = timer.now();
    }
  }
  if (!connection) {
    connection = co_await connectBinding(state, kj::mv(addressText), subrequestServer);
    bootstrap = connection->rpc.bootstrap().castAs<rpc::WorkerdBootstrap>();
  }
  if (direct) {
    KJ_REQUIRE(props.get() == nullptr);
    *direct = kj::heap<DirectBindingGet>(state, bootstrap, envelope);
  }
  rpc::EventDispatcher::Client dispatcher = kj::heap<NodeBindingDispatcher>(
      kj::mv(bootstrap), kj::mv(envelope), kj::mv(props), direct != nullptr);
  kj::Own<WorkerInterface> result = kj::heap<RpcWorkerInterface>(
      state.http, state.bytes, getUnsupportedFrankenvalueHandler(), kj::mv(dispatcher));
  co_return result.attach(kj::mv(connection));
}

struct DurableSocketSnapshot {
  uint facet;
  LegacyHibernationManagerImpl::SocketSnapshot socket;
};

using DurableFacetStarts = capnp::List<threaded::rpc::ThreadedSocketFacet>;
using DurableSocketAdoption = capnp::Response<threaded::rpc::ThreadedSocketControl::AdoptResults>;

class DurableNodeSockets final {
 public:
  DurableNodeSockets(ThreadState& state, kj::String address, DurableRoute route, uint64_t walOpen,
      std::shared_ptr<server::DurableIdleLifecycle> idle)
      : state(state), address(kj::mv(address)), route(std::move(route)), walOpen(walOpen),
        idle(std::move(idle)) {}

  auto beginWrite() {
    const auto position = idle->pendingStarted(durableIdleNow());
    return kj::defer(
        [idle = idle, position] { idle->pendingFinished(position, durableIdleNow()); });
  }

  kj::Promise<void> ready() {
    if (!connected) {
      connected =
          std::make_shared<ConnectAttempt>(clock().timeoutAt(threaded::deadlineAfter(CONTROL_TIMEOUT), connect()));
    }
    auto attempt = connected;
    try {
      co_await attempt->ready.addBranch();
    } catch (...) {
      forget(attempt);
      throw;
    }
  }

  void writeOpen(threaded::rpc::ThreadedSocketOpen::Builder out) const {
    out.setNamespaceId(route.key.namespaceId.c_str());
    out.setObjectId(route.key.objectId.c_str());
    out.setInvocationId(route.invocation.c_str());
    out.setDataEpoch(route.open.dataEpoch);
    out.setShardEpoch(route.open.shardEpoch);
    out.setGeneration(route.open.generation);
    out.setWalOpenId(walOpen);
  }

  void writeAuthority(threaded::rpc::ThreadedSocketAuthority::Builder out,
      kj::StringPtr id, kj::StringPtr invocation) const {
    out.setSocketId(id);
    out.setInvocationId(invocation);
    out.setDataEpoch(route.open.dataEpoch);
    out.setShardEpoch(route.open.shardEpoch);
    out.setGeneration(route.open.generation);
  }

  kj::Promise<SocketParkResult> park(
      kj::Array<DurableSocketSnapshot> sockets, DurableFacetStarts::Reader facets,
      kj::Maybe<kj::String> rootName) {
    if (sockets.size() == 0) co_return SocketParkResult::PARKED;
    co_await ready();
    const auto parkAttempt = ++lastParkAttempt;
    auto call = control.parkRequest();
    writeOpen(call.initOpen());
    call.setAttempt(parkAttempt);
    call.setFacets(facets);
    KJ_IF_SOME(name, rootName) { call.setRootName(name); }
    auto entries = call.initSockets(sockets.size());
    for (auto index: kj::indices(sockets)) {
      auto entry = entries[index];
      auto &incoming = sockets[index];
      auto &socket = incoming.socket;
      entry.setFacetId(incoming.facet);
      entry.initAuthority().setSocketId(socket.id);
      entry.setLastFrame(socket.lastFrame);
      auto tags = entry.initTags(socket.tags.size());
      for (auto tag: kj::indices(socket.tags)) tags.set(tag, socket.tags[tag]);
      KJ_IF_SOME(attachment, socket.attachment) {
        entry.setHasAttachment(true);
        entry.setAttachment(attachment);
      }
      entry.setClosedOutgoing(socket.closedOutgoing);
    }
    auto attempt = connected;
    try {
      co_return (co_await clock().timeoutAt(threaded::deadlineAfter(CONTROL_TIMEOUT), call.send())).getAccepted()
          ? SocketParkResult::PARKED
          : SocketParkResult::REFUSED;
    } catch (const kj::Exception &error) {
      reportDurableFailureForTest("WebSocket parking reply", error);
      forget(attempt);
    }
    try {
      co_return (co_await clock().timeoutAt(threaded::deadlineAfter(CONTROL_TIMEOUT), resolvePark(parkAttempt)))
          ? SocketParkResult::PARKED
          : SocketParkResult::REFUSED;
    } catch (const kj::Exception &error) {
      reportDurableFailureForTest("WebSocket parking resolution", error);
      co_return SocketParkResult::UNKNOWN;
    }
  }

  kj::Promise<kj::Maybe<DurableSocketAdoption>> adopt() {
    co_await ready();
    const auto adoption = ++lastAdoptAttempt;
    auto attempt = connected;
    kj::Maybe<DurableSocketAdoption> answer;
    try {
      answer = co_await clock().timeoutAt(threaded::deadlineAfter(CONTROL_TIMEOUT), requestAdopt(adoption, false));
    } catch (const kj::Exception &error) {
      reportDurableFailureForTest("WebSocket adoption reply", error);
      forget(attempt);
    }
    if (answer == kj::none) {
      try {
        answer = co_await clock().timeoutAt(threaded::deadlineAfter(CONTROL_TIMEOUT), requestAdopt(adoption, true));
      } catch (const kj::Exception &error) {
        reportDurableFailureForTest("WebSocket adoption resolution", error);
        co_return kj::none;
      }
    }
    auto &result = KJ_ASSERT_NONNULL(answer);
    KJ_REQUIRE(result.getAccepted(), "the node refused to restore the Durable Object's WebSockets");
    co_return kj::mv(answer);
  }

  kj::Promise<void> closeAborted(kj::Array<kj::String> ids) {
    auto pending = beginWrite();
    co_await ready();
    auto call = control.closeAbortedRequest();
    writeOpen(call.initOpen());
    auto socketIds = call.initSocketIds(ids.size());
    for (auto i: kj::indices(ids)) socketIds.set(i, ids[i]);
    co_await awaitReply(call.send(), clock().now() + CONTROL_TIMEOUT);
  }

  kj::Timer& clock() { return state.io.provider->getTimer(); }

  template <typename Result>
  kj::Promise<capnp::Response<Result>> awaitReply(
      capnp::RemotePromise<Result> reply, kj::Maybe<kj::TimePoint> deadline = kj::none) {
    auto attempt = connected;
    try {
      KJ_IF_SOME(at, deadline) {
        co_return co_await clock().timeoutAt(at, kj::mv(reply));
      }
      co_return co_await kj::mv(reply);
    } catch (...) {
      forget(attempt);
      throw;
    }
  }

 private:
  static constexpr auto CONTROL_TIMEOUT = 5 * kj::SECONDS;
  struct ConnectAttempt {
    explicit ConnectAttempt(kj::Promise<void> promise): ready(promise.fork()) {}
    kj::ForkedPromise<void> ready;
  };
  void forget(const std::shared_ptr<ConnectAttempt> &attempt) {
    if (connected != attempt) return;
    control = nullptr;
    connection = nullptr;
    connected.reset();
  }

  kj::Promise<bool> resolvePark(uint64_t attempt) {
    co_await ready();
    auto call = control.resolveParkRequest();
    writeOpen(call.initOpen());
    call.setAttempt(attempt);
    co_return (co_await call.send()).getAccepted();
  }

  kj::Promise<capnp::Response<threaded::rpc::ThreadedSocketControl::AdoptResults>> requestAdopt(
      uint64_t attempt, bool resolveOnly) {
    co_await ready();
    auto call = control.adoptRequest();
    writeOpen(call.initOpen());
    call.setAttempt(attempt);
    call.setResolveOnly(resolveOnly);
    co_return co_await awaitReply(call.send());
  }

  kj::Promise<void> connect() {
    KJ_REQUIRE(address.size() != 0, "missing node socket control address");
    auto parsed = co_await state.io.provider->getNetwork().parseAddress(address);
    auto connector = kj::newHttpClient(state.io.provider->getTimer(), *state.headers, *parsed);
    auto tunnel = connector->connect("coworkerd-server", kj::HttpHeaders(*state.headers), {});
    auto status = co_await tunnel.status;
    KJ_REQUIRE(status.statusCode == 200, "node socket control CONNECT failed");
    auto established =
        kj::heap<BindingConnection>(kj::mv(parsed), kj::mv(connector), kj::mv(tunnel.connection));
    auto bootstrap = established->rpc.bootstrap().castAs<threaded::rpc::Bootstrap>();
    control = (co_await bootstrap.socketControlRequest().send()).getControl();
    connection = kj::mv(established);
  }

  ThreadState& state;
  kj::String address;
  DurableRoute route;
  uint64_t walOpen;
  uint64_t lastParkAttempt = 0, lastAdoptAttempt = 0;
  std::shared_ptr<server::DurableIdleLifecycle> idle;
  kj::Own<BindingConnection> connection;
  std::shared_ptr<ConnectAttempt> connected;

 public:
  threaded::rpc::ThreadedSocketControl::Client control{nullptr};
};

class DurableNodeWebSocket final: public LegacyHibernationManagerImpl::NodeSocket {
 public:
  explicit DurableNodeWebSocket(std::shared_ptr<DurableNodeSockets> control)
      : control(std::move(control)),
        attaching(kj::newPromiseAndFulfiller<void>()),
        attached(attaching.promise.fork()),
        upgrading(kj::newPromiseAndFulfiller<void>()),
        upgraded(upgrading.promise.fork()) {}

  void useLocalTransport(kj::Own<kj::WebSocket> transport) override {
    local = kj::mv(transport);
  }
  void startUpgrade() override {
    pendingUpgrade = true;
    upgrading.fulfiller->fulfill();
  }
  void abandonUpgrade() override {
    if (!pendingUpgrade) startUpgrade();
    attaching.fulfiller->reject(KJ_EXCEPTION(DISCONNECTED, "WebSocket upgrade was abandoned"));
    if (local) local->abort();
  }
  kj::Promise<void> whenUpgrading() override {
    return upgraded.addBranch();
  }

  void attach(kj::StringPtr socketId, kj::StringPtr invocationId) override {
    KJ_REQUIRE(this->socketId.size() == 0);
    this->socketId = kj::str(socketId);
    invocation = kj::str(invocationId);
  }
  void activate() override { attaching.fulfiller->fulfill(); }
  kj::StringPtr id() const override { return socketId; }

  kj::Promise<void> configure(
      kj::Maybe<kj::StringPtr> request, kj::Maybe<kj::StringPtr> response) override {
    return setAutoResponse(request.map([](auto text) { return kj::str(text); }),
        response.map([](auto text) { return kj::str(text); }));
  }

  kj::Promise<void> send(kj::ArrayPtr<const kj::byte> message) override {
    if (local && !pendingUpgrade && co_await writeLocally(local->send(message))) co_return;
    auto pending = control->beginWrite();
    co_await attached.addBranch();
    co_await control->ready();
    auto call = control->control.sendRequest();
    control->writeAuthority(call.initAuthority(), socketId, invocation);
    call.initFrame().setBinary(message);
    co_await control->awaitReply(call.send());
    sent += message.size();
  }

  kj::Promise<void> send(kj::ArrayPtr<const char> message) override {
    if (local && !pendingUpgrade && co_await writeLocally(local->send(message))) co_return;
    auto pending = control->beginWrite();
    co_await attached.addBranch();
    co_await control->ready();
    auto call = control->control.sendRequest();
    control->writeAuthority(call.initAuthority(), socketId, invocation);
    call.initFrame().setText(kj::str(message));
    co_await control->awaitReply(call.send());
    sent += message.size();
  }

  kj::Promise<void> close(uint16_t code, kj::StringPtr reason) override {
    if (local && !pendingUpgrade && co_await writeLocally(local->close(code, reason))) co_return;
    auto pending = control->beginWrite();
    co_await attached.addBranch();
    co_await control->ready();
    auto call = control->control.sendRequest();
    control->writeAuthority(call.initAuthority(), socketId, invocation);
    auto frame = call.initFrame().initClose();
    frame.setCode(code);
    frame.setReason(reason);
    co_await control->awaitReply(call.send());
  }

  kj::Promise<Message> receive(size_t maxSize) override {
    if (local && !pendingUpgrade) return local->receive(maxSize);
    return KJ_EXCEPTION(FAILED, "receive on a node-owned WebSocket");
  }
  void disconnect() override {
    if (local && !pendingUpgrade) local->disconnect();
  }
  void abort() override {
    if (local && !pendingUpgrade) local->abort();
  }
  kj::Promise<void> whenAborted() override {
    if (!local || pendingUpgrade) return kj::NEVER_DONE;
    return local->whenAborted().exclusiveJoin(whenUpgrading()).then([this]() -> kj::Promise<void> {
      if (pendingUpgrade) return kj::NEVER_DONE;
      return kj::READY_NOW;
    });
  }
  uint64_t sentByteCount() override { return sent; }
  uint64_t receivedByteCount() override { return 0; }
  kj::Maybe<kj::String> getPreferredExtensions(ExtensionsContext) override { return kj::none; }

 private:
  kj::Promise<bool> writeLocally(kj::Promise<void> write) {
    return write.then([] {
      return true;
    }).exclusiveJoin(whenUpgrading().then([] { return false; }));
  }

  kj::Promise<void> setAutoResponse(kj::Maybe<kj::String> request, kj::Maybe<kj::String> response) {
    auto pending = control->beginWrite();
    co_await control->ready();
    auto& timer = control->clock();
    const auto deadline = timer.now() + 5 * kj::SECONDS;
    for (;;) {
      auto call = control->control.setAutoResponseRequest();
      control->writeAuthority(call.initAuthority(), socketId, invocation);
      KJ_IF_SOME(value, request) {
        call.setEnabled(true);
        call.setRequest(value);
        call.setResponse(KJ_ASSERT_NONNULL(response));
      }
      if ((co_await control->awaitReply(call.send(), deadline)).getAccepted()) co_return;
      KJ_REQUIRE(attaching.fulfiller->isWaiting() && timer.now() < deadline,
          "the node refused to configure the WebSocket transport");
      co_await timer.atTime(threaded::deadlineAfter(10 * kj::MILLISECONDS));
    }
  }

  std::shared_ptr<DurableNodeSockets> control;
  kj::PromiseFulfillerPair<void> attaching;
  kj::ForkedPromise<void> attached;
  kj::PromiseFulfillerPair<void> upgrading;
  kj::ForkedPromise<void> upgraded;
  kj::Own<kj::WebSocket> local;
  bool pendingUpgrade = false;
  kj::String socketId;
  kj::String invocation;
  uint64_t sent = 0;
};

class EgressWorker final: public WorkerInterface {
 public:
  EgressWorker(ThreadState &state, kj::Own<kj::NetworkAddress> address, kj::String identity,
      kj::Own<ExecutionTransportCredit>* slot = nullptr)
      : state(state),
        address(kj::mv(address)),
        client(kj::newHttpClient(state.io.provider->getTimer(),
            *state.headers,
            *this->address,
            {.entropySource = state.entropy})),
        service(kj::newHttpService(*client)),
        identity(kj::mv(identity)), slot(slot) {}
  kj::Promise<void> request(kj::HttpMethod method,
      kj::StringPtr url,
      const kj::HttpHeaders &headers,
      kj::AsyncInputStream &body,
      Response &response) override {
    auto outgoing = headers.clone();
    outgoing.set(state.egressSource, identity);
    struct EgressResponse final: Response {
      EgressResponse(Response &inner, kj::HttpHeaderId errorId): inner(inner), errorId(errorId) {}
      kj::Own<kj::AsyncOutputStream> send(uint status,
          kj::StringPtr text,
          const kj::HttpHeaders &headers,
          kj::Maybe<uint64_t> size) override {
        KJ_IF_SOME(error, headers.get(errorId)) {
          kj::throwRecoverableException(KJ_EXCEPTION(FAILED, kj::str("jsg.Error: ", error)));
        }
        return inner.send(status, text, headers, size);
      }
      kj::Own<kj::WebSocket> acceptWebSocket(const kj::HttpHeaders &headers) override {
        return inner.acceptWebSocket(headers);
      }
      Response &inner;
      kj::HttpHeaderId errorId;
    } checked(response, state.egressError);
    co_await service->request(method, url, outgoing, body, checked);
  }
  kj::Promise<void> connect(kj::StringPtr host,
      const kj::HttpHeaders &,
      kj::AsyncIoStream &,
      ConnectResponse &response,
      kj::HttpConnectSettings settings) override {
    return threaded::connectEgress(*client, state.io.provider->getTimer(), *state.headers,
        state.egressSource, state.egressError, identity, host, response, settings, [this] {
      if (slot != nullptr) *slot = nullptr;
    });
  }
  kj::Promise<void> prewarm(kj::StringPtr) override {
    return kj::READY_NOW;
  }
  kj::Promise<ScheduledResult> runScheduled(kj::Date, kj::StringPtr) override {
    unsupported("scheduled outbound");
  }
  kj::Promise<AlarmResult> runAlarm(kj::Date, uint32_t) override {
    unsupported("outbound alarm");
  }
  kj::Promise<CustomEvent::Result> customEvent(kj::Own<CustomEvent> event) override {
    return event->notSupported().attach(kj::mv(event));
  }

 private:
  ThreadState &state;
  kj::Own<kj::NetworkAddress> address;
  kj::Own<kj::HttpClient> client;
  kj::Own<kj::HttpService> service;
  kj::String identity;
  kj::Own<ExecutionTransportCredit>* slot;
};

kj::Promise<kj::Own<WorkerInterface>> openEgress(
    ThreadState &state, kj::String addressText, kj::String identity, ThreadedServer* subrequestServer = nullptr,
    kj::Own<ExecutionTransportCredit>* slot = nullptr) {
  if (addressText.size() == 0) {
    kj::throwRecoverableException(KJ_EXCEPTION(FAILED, "jsg.Error: EGRESS_DENIED: egress-off"));
  }
  auto address = co_await state.io.provider->getNetwork().parseAddress(addressText);
  if (subrequestServer)
    address = kj::heap<SubrequestAddress>(*subrequestServer, kj::mv(address));
  co_return kj::heap<EgressWorker>(state, kj::mv(address), kj::mv(identity), slot);
}

// The invocation's I/O loop owns this limit. The process-wide admission still
// uses resource budgets.
struct InvocationSubrequestSlots {
  static constexpr uint32_t LIMIT = 32;

  static kj::Promise<kj::Own<ExecutionTransportCredit>> acquire(
      std::shared_ptr<InvocationSubrequestSlots> invocation, SubrequestBudget& budget) {
    if (invocation->active == LIMIT) budget.rejected.fetch_add(1);
    while (invocation->active == LIMIT) {
      auto ready = kj::newPromiseAndFulfiller<void>();
      const auto id = ++invocation->nextWaiter;
      invocation->waiters.emplace(id, kj::mv(ready.fulfiller));
      KJ_DEFER(invocation->waiters.erase(id));
      co_await ready.promise;
    }
    auto permit = kj::heap<ExecutionTransportCredit>([invocation] {
      --invocation->active;
      decltype(invocation->waiters) ready;
      ready.swap(invocation->waiters);
      for (auto& [_, waiter]: ready) if (waiter->isWaiting()) waiter->fulfill();
    });
    ++invocation->active;
    permit->held = true;
    co_return kj::mv(permit);
  }

  uint32_t active = 0;
  uint64_t nextWaiter = 0;
  std::map<uint64_t, kj::Own<kj::PromiseFulfiller<void>>> waiters;
};

// Hold the permit for the entire interface lifetime, including response bodies,
// RPC capabilities and cancellation. No connection is opened before admission.
struct SubrequestPermit {
  SubrequestPermit(ThreadedServer& server, uint64_t bytes,
      kj::Own<ExecutionTransportCredit> invocation = {})
      : budget(server.subrequestBudget), invocation(kj::mv(invocation)),
        memory(server.reserveSubrequestMemory(bytes)) {
    if (memory.get() == nullptr) {
      budget.rejected.fetch_add(1);
      kj::throwRecoverableException(KJ_EXCEPTION(OVERLOADED, "jsg.Error: child subrequest memory"));
    }
    budget.active.fetch_add(1);
  }
  ~SubrequestPermit() { budget.active.fetch_sub(1); }
  SubrequestBudget& budget;
  kj::Own<ExecutionTransportCredit> invocation;
  kj::Own<void> memory;
};

class SubrequestWorker final: public WorkerInterface {
 public:
  SubrequestWorker(std::shared_ptr<SubrequestPermit> permit, kj::Own<WorkerInterface> target,
      kj::Own<DirectBindingGet> direct = {})
      : permit(std::move(permit)), target(kj::mv(target)), direct(kj::mv(direct)) {}
  kj::Promise<void> request(kj::HttpMethod method,
      kj::StringPtr url,
      const kj::HttpHeaders &headers,
      kj::AsyncInputStream &body,
      Response &response) override {
    auto active = std::move(permit);
    if (direct.get() && DirectBindingGet::accepts(method, url, headers, body)) {
      auto get = kj::mv(direct);
      return get->request(url, headers, body, response).attach(kj::mv(get), std::move(active));
    }
    return target->request(method, url, headers, body, response).attach(std::move(active));
  }
  kj::Promise<void> connect(kj::StringPtr host,
      const kj::HttpHeaders &headers,
      kj::AsyncIoStream &connection,
      ConnectResponse &response,
      kj::HttpConnectSettings settings) override {
    // A direct tunnel retains this interface (and its memory admission) until
    // the socket drops it. EgressWorker returns only the invocation slot at 200.
    if (dynamic_cast<SocketTunnelResponse*>(&response) != nullptr) {
      return target->connect(host, headers, connection, response, kj::mv(settings));
    }
    auto active = std::move(permit);
    return target->connect(host, headers, connection, response, kj::mv(settings))
        .attach(std::move(active));
  }
  kj::Promise<void> prewarm(kj::StringPtr url) override {
    auto active = std::move(permit);
    return target->prewarm(url).attach(std::move(active));
  }
  kj::Promise<ScheduledResult> runScheduled(kj::Date time, kj::StringPtr cron) override {
    auto active = std::move(permit);
    return target->runScheduled(time, cron).attach(std::move(active));
  }
  kj::Promise<AlarmResult> runAlarm(kj::Date time, uint32_t retry) override {
    auto active = std::move(permit);
    return target->runAlarm(time, retry).attach(std::move(active));
  }
  kj::Promise<kj::Maybe<kj::Date>> abandonAlarm(kj::Date time) override {
    auto active = std::move(permit);
    return target->abandonAlarm(time).attach(std::move(active));
  }
  kj::Promise<CustomEvent::Result> customEvent(kj::Own<CustomEvent> event) override {
    auto active = std::move(permit);
    return target->customEvent(kj::mv(event)).attach(std::move(active));
  }

 private:
  std::shared_ptr<SubrequestPermit> permit;
  kj::Own<WorkerInterface> target;
  kj::Own<DirectBindingGet> direct;
};

struct InvocationLogBuffer {
  kj::Vector<kj::String> lines;
  uint64_t queuedLogBytes = 0, inFlightLogLines = 0, inFlightLogBytes = 0;
  uint64_t queuedLogCharge = 0, inFlightLogCharge = 0, retainedDescriptorCharge = 0;
  kj::Maybe<kj::TimePoint> queuedDeadline;
  bool hasAttemptedBatch = false;
  bool flushing = false;
  void resetAfterFlushFailure() {
    lines.clear();
    queuedLogBytes = inFlightLogLines = inFlightLogBytes = 0;
    queuedLogCharge = inFlightLogCharge = retainedDescriptorCharge = 0;
    queuedDeadline = kj::none;
    hasAttemptedBatch = false;
    flushing = false;
  }
};

class LocalActorClass final: public IoChannelFactory::ActorClassChannel {
 public:
  LocalActorClass(const std::shared_ptr<Slot> &slot, kj::StringPtr name, Frankenvalue props)
      : slot(slot),
        name(kj::str(name)),
        props(kj::mv(props)) {}

  void requireAllowsTransfer() override {
    unsupported("durable test actor class transfer");
  }
  kj::OneOf<kj::Array<byte>, kj::Promise<kj::Array<byte>>> getTokenMaybeSync(
      IoChannelFactory::ChannelTokenUsage) override {
    unsupported("durable test actor class persistence");
  }

  std::weak_ptr<Slot> slot;
  kj::String name;
  Frankenvalue props;
};

// Channels retain the invocation descriptor for nested calls and tracing. The
// environment has its own owner; retain neither its text nor its decoded copy
// here. Preserve every other field's wire spelling, including exact deadlines.
kj::String withoutOutboundPolicy(kj::StringPtr input) {
  auto raw = std::string_view(input.begin(), input.size());
  auto policy = threaded::rawField(raw, "outboundPolicy");
  auto begin = static_cast<size_t>(policy.data() - raw.data());
  return kj::str(input.slice(0, begin), "null", input.slice(begin + policy.size()));
}

// The caller belongs to an invocation, not the shared module. Move the two
// JSON scalar tokens already emitted for request.cf here. Keep the numeric
// wire spellings exact (sequence values can exceed the precision of double).
// No JSON object needs to be constructed or parsed to inherit a caller.
struct ChannelParent {
  kj::String treeId, invocationId, order, deadline;
  bool sequenced;

  static ChannelParent project(Json::Reader input, kj::StringPtr raw,
      std::string_view lease, kj::String treeId, kj::String invocationId) {
    auto copy = [](std::string_view v) { return kj::heapString(v.data(), v.size()); };
    kj::String order, deadline;
    if (!field(input, "orderSequence").isNull())
      order = copy(threaded::rawField({raw.begin(), raw.size()}, "orderSequence"));
    if (!field(field(input, "lease"), "expiresAtMonotonicMs").isNull())
      deadline = copy(threaded::rawField(lease, "expiresAtMonotonicMs"));
    return {kj::mv(treeId), kj::mv(invocationId), kj::mv(order), kj::mv(deadline),
      flag(input, "requiresChildSequence")};
  }

  size_t bytes() const { return treeId.size() + invocationId.size() + order.size() + deadline.size(); }
};

struct OrdinaryOrigin {
  ChannelParent parent;
  kj::String process, generation;
  size_t bytes() const { return parent.bytes() + process.size() + generation.size(); }
};

// Only version selections and an exceptional non-shared target can require
// a dynamic route lookup. No descriptor at all on the common shared path.
kj::String ordinaryRoutes(Json::Reader input, bool sharedTarget) {
  auto pins = field(field(input, "rootSelection"), "serviceVersions");
  bool selected = pins.isObject() && pins.getObject().size() != 0;
  if (sharedTarget && !selected) return nullptr;
  kj::String own;
  if (!sharedTarget) {
    own = kj::str("\"workerId\":", encode(field(input, "workerId")),
        ",\"versionId\":", encode(field(input, "versionId")),
        ",\"contentHash\":", encode(field(input, "contentHash")),
        ",\"definitionHash\":", encode(field(input, "definitionHash")));
  }
  if (!selected) return kj::str("{", own, "}");
  return kj::str("{", own, sharedTarget ? "" : ",",
      "\"rootSelection\":{\"serviceVersions\":", encode(pins), "}}");
}

// A busy period has one queue entry, owned by the thread while pending or posting.
// It can finish after the request, without retaining its binding channels, call chain,
// decoded descriptor or budget capability. The next busy period gets its own identity.
struct InvocationLogFlush final: ThreadState::PendingLogFlush, InvocationLogBuffer {
  InvocationLogFlush(ThreadState& state, ThreadedServer& server, std::shared_ptr<Slot> slot,
      kj::String url, kj::String prefix)
      : state(state), server(server), slot(std::move(slot)), url(kj::mv(url)), prefix(kj::mv(prefix)) {}

  ThreadState& state;
  ThreadedServer& server;
  std::shared_ptr<Slot> slot;
  kj::String url;
  kj::String prefix;

  kj::WeakRc<InvocationLogFlush> addWeak() { return addWeakToThis(); }

  void dropLog(uint64_t count, uint64_t bytes) {
    server.logDroppedLines.fetch_add(count);
    server.logDroppedBytes.fetch_add(bytes);
  }

  bool append(kj::String row) {
    const auto rowCharge = row.size() + sizeof(kj::String);
    const auto descriptorCharge = flushing ? 0 : sizeof(*this) + url.size() + prefix.size() + 2;
    if (!slot->reservation->retainLogs(rowCharge + descriptorCharge)) {
      dropLog(1, row.size());
      return false;
    }
    logCharge += rowCharge + descriptorCharge;
    queuedLogCharge += rowCharge;
    retainedDescriptorCharge += descriptorCharge;
    lines.add(kj::mv(row));
    queuedLogBytes += lines.back().size();
    if (hasAttemptedBatch && queuedDeadline == kj::none) {
      // Mid-flush lines keep a fixed arrival deadline that cannot be extended
      // by subsequent neighbor stalls or re-queueing.
      queuedDeadline = kj::systemPreciseMonotonicClock().now() + server.logFlushTimeout;
    }
    server.logAccepted.fetch_add(1);
    auto peak = server.logPeakQueuedBytes.load();
    while (peak < queuedLogBytes &&
        !server.logPeakQueuedBytes.compare_exchange_weak(peak, queuedLogBytes)) {}
    setLogFlushPending(true);
    return true;
  }

  ~InvocationLogFlush() noexcept(false) {
    disarmQueuedDeadlineExpiry();
    setLogFlushPending(false);
    if (logCharge != 0) slot->reservation->releaseLogs(logCharge);
  }
  uint64_t logCharge = 0;
  kj::Maybe<ThreadState::LogFlushQueue::iterator> queuedPosition;
  kj::Maybe<kj::Own<kj::PromiseFulfiller<void>>> queuedDeadlineCancel;
  void setLogFlushPending(bool pending) {
    if (flushing == pending) return;
    flushing = pending;
    if (pending) {
      slot->pendingLogFlushes.fetch_add(1, std::memory_order_acq_rel);
      server.pendingLogFlushes.fetch_add(1, std::memory_order_acq_rel);
      if (state.ownerPendingLogFlushes != nullptr) {
        state.ownerPendingLogFlushes->fetch_add(1, std::memory_order_acq_rel);
      }
    } else {
      auto prevSlot = slot->pendingLogFlushes.fetch_sub(1, std::memory_order_acq_rel);
      KJ_ASSERT(prevSlot > 0);
      auto prevServer = server.pendingLogFlushes.fetch_sub(1, std::memory_order_acq_rel);
      KJ_ASSERT(prevServer > 0);
      if (state.ownerPendingLogFlushes != nullptr) {
        auto prevOwner = state.ownerPendingLogFlushes->fetch_sub(1, std::memory_order_acq_rel);
        KJ_ASSERT(prevOwner > 0);
      }
    }
  }
  void releaseLogCharge(uint64_t bytes) {
    if (bytes == 0) return;
    KJ_ASSERT(bytes <= logCharge);
    logCharge -= bytes;
    slot->reservation->releaseLogs(bytes);
  }
  void disarmQueuedDeadlineExpiry() {
    queuedPosition = kj::none;
    KJ_IF_SOME(cancel, queuedDeadlineCancel) {
      if (cancel->isWaiting()) cancel->fulfill();
    }
    queuedDeadlineCancel = kj::none;
  }
  void onRequeue(ThreadState::LogFlushQueue::iterator pos) override {
    auto deadline = KJ_ASSERT_NONNULL(queuedDeadline);
    queuedPosition = pos;
    auto cancel = kj::newPromiseAndFulfiller<void>();
    queuedDeadlineCancel = kj::mv(cancel.fulfiller);
    auto self = kj::addRef(*this);
    auto expired = state.io.provider->getTimer().atTime(deadline).then(
        [self = kj::mv(self), deadline]() mutable {
          if (self->queuedDeadline != deadline) return;
          KJ_IF_SOME(position, self->queuedPosition) {
            // Drop the queue's strong references before refunding the descriptor charge.
            self->state.pendingLogFlushes.erase(position);
            self->cancelAll();
          }
        });
    state.tasks.add(kj::mv(expired).exclusiveJoin(kj::mv(cancel.promise)));
  }
  bool failInFlight() override {
    if (!flushing) return false;
    disarmQueuedDeadlineExpiry();
    server.logFlushFailures.fetch_add(1);
    dropLog(inFlightLogLines, inFlightLogBytes);
    inFlightLogLines = inFlightLogBytes = 0;
    const auto failedCharge = std::exchange(inFlightLogCharge, 0);
    if (lines.size() != 0) {
      releaseLogCharge(failedCharge);
      return true;
    }
    const auto descriptorCharge = std::exchange(retainedDescriptorCharge, 0);
    queuedDeadline = kj::none;
    hasAttemptedBatch = false;
    setLogFlushPending(false);
    releaseLogCharge(failedCharge + descriptorCharge);
    return false;
  }
  void cancelAll() override {
    if (!flushing) return;
    disarmQueuedDeadlineExpiry();
    server.logFlushFailures.fetch_add(1);
    dropLog(lines.size() + inFlightLogLines, queuedLogBytes + inFlightLogBytes);
    const auto remainingCharge = queuedLogCharge + inFlightLogCharge + retainedDescriptorCharge;
    setLogFlushPending(false);
    resetAfterFlushFailure();
    releaseLogCharge(remainingCharge);
  }
  kj::Promise<void> postLogBatch(kj::String body) {
    auto address =
        co_await state.io.provider->getNetwork().parseAddress(server.sourceAddress.c_str());
    auto client = kj::newHttpClient(state.io.provider->getTimer(), *state.headers, *address);
    kj::HttpHeaders headers(*state.headers);
    headers.setPtr(kj::HttpHeaderId::CONTENT_TYPE, "application/json");
    auto request = client->request(kj::HttpMethod::POST, url, headers, body.size());
    co_await request.body->write(body.asBytes());
    auto response = co_await request.response;
    KJ_REQUIRE(response.statusCode == 200, "tenant log flush failed");
    co_await response.body->readAllBytes(1u << 20);
  }
  kj::Promise<bool> flushOneBatch() override {
    KJ_ASSERT(flushing);
    disarmQueuedDeadlineExpiry();
    if (lines.size() == 0) {
      const auto descriptorCharge = std::exchange(retainedDescriptorCharge, 0);
      queuedDeadline = kj::none;
      hasAttemptedBatch = false;
      setLogFlushPending(false);
      releaseLogCharge(descriptorCharge);
      co_return false;
    }
    const auto now = kj::systemPreciseMonotonicClock().now();
    const auto deadline = queuedDeadline.orDefault(now + server.logFlushTimeout);
    queuedDeadline = kj::none;
    hasAttemptedBatch = true;
    auto batch = lines.releaseAsArray();
    inFlightLogLines = batch.size();
    inFlightLogBytes = queuedLogBytes;
    queuedLogBytes = 0;
    inFlightLogCharge = queuedLogCharge;
    queuedLogCharge = 0;
    KJ_REQUIRE(now < deadline, "tenant log flush timed out while queued");
    auto body = kj::str(prefix, kj::strArray(batch, ","), "]}");
    co_await state.io.provider->getTimer().timeoutAt(deadline, postLogBatch(kj::mv(body)));
    inFlightLogLines = inFlightLogBytes = 0;
    const auto flushedCharge = std::exchange(inFlightLogCharge, 0);
    if (lines.size() != 0) {
      releaseLogCharge(flushedCharge);
      co_return true;
    }
    const auto descriptorCharge = std::exchange(retainedDescriptorCharge, 0);
    queuedDeadline = kj::none;
    hasAttemptedBatch = false;
    setLogFlushPending(false);
    releaseLogCharge(flushedCharge + descriptorCharge);
    co_return false;
  }
};

struct Channels final: IoChannelFactory, ConsoleLogSink {
  bool directObjectBindings = false;
  bool usesSocketTunnel() const override { return true; }
  Channels(
      ThreadState &state, ThreadedServer &server, std::shared_ptr<Slot> slot, kj::StringPtr input,
      uint64_t nodeOwner = 0)
      : document{kj::str(input)},
        state(state),
        server(server),
        slot(std::move(slot)),
        nodeOwner(nodeOwner) {}
  // Keep the exact wire spelling for child deadlines, ordering and facet requests.
  // An idle channel does not need a Cap'n Proto arena.
  struct Descriptor {
    kj::String original;
    kj::Own<capnp::MallocMessageBuilder> arena{};
    uint readers = 0;
    bool borrowed = false;
    bool sharedTarget = false;
    kj::Own<OrdinaryOrigin> origin{};

    size_t retainedBytes() const {
      return original.size() + (origin.get() == nullptr ? 0 : origin->bytes());
    }
    Json::Reader get() {
      if (original.size() == 0 && origin.get() != nullptr) return {};
      if (arena.get() == nullptr) {
        auto decoded = kj::heap<capnp::MallocMessageBuilder>();
        decodeJson(original, *decoded);
        arena = kj::mv(decoded);
      }
      return arena->getRoot<Json>();
    }
  } document;
  ThreadState &state;
  ThreadedServer &server;
  std::shared_ptr<Slot> slot;
  std::weak_ptr<void> budgetLifetime;
  std::weak_ptr<ExecutionStart> delivery;
  void noteChild() const {
    if (auto start = delivery.lock()) start->delegated = true;
  }
  const uint64_t nodeOwner;
  uint64_t sequence = 0;
  // Permits and active waiters own the queue. A quiet connection has
  // neither. A response body still being consumed continues to count.
  std::weak_ptr<InvocationSubrequestSlots> subrequests;
  threaded::InvocationLogBudget logBudget;
  kj::Maybe<kj::WeakRc<InvocationLogFlush>> activeLogs;

  Json::Reader input() {
    // The durable upgrade hook borrows a StringPtr from this reader. A subsequent
    // subrequest or log flush must not invalidate it.
    auto result = document.get();
    document.borrowed = true;
    return result;
  }
  void releaseIdleInput() {
    if (document.readers == 0 && !document.borrowed) document.arena = nullptr;
  }
  auto scopedInput() {
    // Nested envelope builders share the outermost call's arena. The only
    // values escaping to queuedRequest() are owned strings and native props.
    ++document.readers;
    return kj::defer([this] {
      --document.readers;
      releaseIdleInput();
    });
  }
  Json::Reader selfTarget() {
    if (document.sharedTarget) return KJ_ASSERT_NONNULL(slot->ordinaryBindings).self.getReader();
    return document.get();
  }
  Json::Reader selectedObjects() {
    KJ_IF_SOME(plan, slot->ordinaryBindings) { return plan.selectedObjects.getReader(); }
    return field(field(document.get(), "rootSelection"), "durableObjectBindings");
  }
  Json::Reader services() {
    KJ_IF_SOME(plan, slot->ordinaryBindings) { return plan.services.getReader(); }
    return field(field(document.get(), "rootPlan"), "serviceBindings");
  }
  Json::Reader objects() {
    KJ_IF_SOME(plan, slot->ordinaryBindings) { return plan.objects.getReader(); }
    return field(field(document.get(), "rootPlan"), "durableObjects");
  }
  uint count(Json::Reader value) {
    return value.isArray() ? value.getArray().size() : 0;
  }
  void abortIsolate(kj::StringPtr) override {
    KJ_FAIL_REQUIRE("isolate abort");
  }
  kj::StringPtr invocationToken(kj::String& temporary) {
    if (document.origin.get() != nullptr) return document.origin->parent.invocationId;
    temporary = encode(field(document.get(), "invocationId"));
    return temporary;
  }
  kj::String envelope(Json::Reader target,
      kj::StringPtr entrypoint,
      bool assets,
      kj::Maybe<kj::String> durable = kj::none) {
    auto scope = scopedInput();
    auto required = [&](kj::StringPtr name) {
      auto item = field(target, name);
      KJ_REQUIRE(item.isString() && item.getString().size() != 0, "invalid binding version identity");
      return encode(item);
    };
    auto worker = required("workerId");
    auto version = required("versionId");
    auto content = required("contentHash");
    auto definition = required("definitionHash");
    // Durable events and legacy calls have a full descriptor for facet and
    // recovery operations. Borrow it only within the current scoped read.
    kj::Maybe<ChannelParent> dynamic;
    const auto& parent = [&]() -> const ChannelParent& {
      if (document.origin.get() != nullptr) return document.origin->parent;
      auto input = document.get();
      auto& raw = document.original;
      auto lease = threaded::rawField({raw.begin(), raw.size()}, "lease");
      return dynamic.emplace(ChannelParent::project(input, raw, lease,
          encode(field(input, "treeId")), encode(field(input, "invocationId"))));
    }();
    KJ_REQUIRE(parent.order.size() && parent.deadline.size(), "missing binding sequence or deadline");
    auto next = parent.sequenced && !assets ? ++sequence : 0;
    auto order = threaded::childOrderSequence(next != 0,
        {parent.order.begin(), parent.order.size()}, next);
    capnp::MallocMessageBuilder arena;
    auto entry = arena.initRoot<Json>();
    entry.setString(entrypoint);
    kj::StringPtr object;
    KJ_IF_SOME(value, durable) { object = value; }
    return kj::str("{\"workerId\":", worker, ",\"versionId\":", version,
        ",\"contentHash\":", content, ",\"definitionHash\":", definition,
        ",\"treeId\":", parent.treeId, ",\"parentInvocationId\":", parent.invocationId,
        ",\"callSequence\":", next, ",\"orderSequence\":", order.c_str(),
        ",\"sequenceMapSize\":", next == 0 ? 0 : 1, ",\"expiresAtMonotonicMs\":", parent.deadline,
        ",\"entrypoint\":", encode(entry.asReader()), assets ? ",\"assets\":true" : "",
        durable == kj::none ? "" : ",\"durableObject\":", object, "}");
  }
  struct ObjectRoute {
    kj::String space, className, database;
  };
  ObjectRoute objectRoute(uint channel) {
    auto scope = scopedInput();
    auto all = objects();
    if (channel < count(all)) {
      auto metadata = field(all.getArray()[channel], "metadata");
      auto name = text(metadata, "binding");
      auto selected = state.durableHome
          ? metadata
          : field(selectedObjects(), name);
      return {
        text(selected, "namespaceId"), text(metadata, "className"), text(metadata, "database")};
    }
    auto index = channel - count(all);
    KJ_REQUIRE(index < slot->loopbackActors.size(), "invalid durable namespace channel");
    auto &name = slot->loopbackActors[index];
    auto spaces = [&] {
      KJ_IF_SOME(plan, slot->ordinaryBindings) { return plan.namespaces.getReader(); }
      return field(document.get(), "nativeNamespaces");
    }();
    if (spaces.isArray())
      for (auto value: spaces.getArray()) {
        if (text(value, "className") == name.c_str())
          return {text(value, "namespaceId"), kj::str(name.c_str()), kj::str("")};
      }
    KJ_FAIL_REQUIRE("DO_NAMESPACE_UNAVAILABLE: the Durable Object namespace "
                    "cannot be used");
  }
  kj::String objectEnvelope(uint channel, kj::StringPtr objectId,
      kj::Maybe<kj::StringPtr> actorName = kj::none) {
    auto scope = scopedInput();
    auto route = objectRoute(channel);
    KJ_REQUIRE(route.space.size() != 0,
        "jsg.Error: DO_NAMESPACE_UNAVAILABLE: the Durable Object "
        "namespace cannot be used");
    auto quoted = [](kj::StringPtr value) {
      capnp::MallocMessageBuilder arena;
      auto root = arena.initRoot<Json>();
      root.setString(value);
      return encode(root.asReader());
    };
    auto target = document.origin.get() == nullptr ? field(document.get(), "durableObject") : Json::Reader{};
    const auto callerNamespace = target.isObject() ? text(target, "namespaceId") : kj::str("");
    const auto callerObject = target.isObject() ? text(target, "objectId") : kj::str("");
    kj::String nameField;
    KJ_IF_SOME(name, actorName) {
      nameField = kj::str(",\"actorName\":", quoted(name));
    }
    auto object = kj::str("{\"namespaceId\":", quoted(route.space), nameField,
        ",\"className\":", quoted(route.className), ",\"objectId\":", quoted(objectId),
        ",\"callerNamespaceId\":", quoted(callerNamespace),
        ",\"callerObjectId\":", quoted(callerObject),
        ",\"database\":", quoted(route.database),
        "}");
    return envelope(selfTarget(), "", false, kj::mv(object));
  }
  // Runs before a child can suspend or escape this event. Captured channels
  // can be used from a later event, so cover the governing event as well.
  uint64_t beginChild() const {
    noteChild();
    if (state.durableHome == 0) return nodeOwner;
    KJ_IF_SOME(context, IoContext::tryCurrent()) {
      const auto outgoing = context.getActorOutgoingContext();
      // Answered events can remain attached for budget accounting. Their
      // actor-owned continuations no longer have a delivering node event.
      if (outgoing.actorOwned) return 0;
      KJ_IF_SOME(factory, outgoing.event) {
        auto* event = dynamic_cast<Channels*>(&factory);
        KJ_REQUIRE(event != nullptr && event->slot == slot && &event->state == &state,
            "actor binding event belongs to a different home");
        event->noteChild();
        return event->nodeOwner;
      }
    }
    return 0;
  }

  kj::Promise<kj::Own<WorkerInterface>> queuedRequest(
      bool egress, kj::String descriptor, PropsMessage props = {}, bool directObject = false) {
    // Egress already selected the governing event's channels in startRequest.
    if (egress) noteChild();
    auto bindingAddress =
        egress ? kj::str("") : kj::str(server.bindingAddresses.forOwner(beginChild()));
    uint64_t bytes = sizeof(SubrequestPermit) + sizeof(SubrequestWorker) +
        descriptor.size() + bindingAddress.size();
    kj::Own<DirectBindingGet> direct;
    if (directObject) bytes += sizeof(DirectBindingGet) + descriptor.size() + (32u << 10);
    if (props.get() != nullptr) {
      for (auto segment: props->getSegmentsForOutput()) bytes += segment.asBytes().size();
    }
    auto group = subrequests.lock();
    if (!group) subrequests = group = std::make_shared<InvocationSubrequestSlots>();
    auto invocationPermit = co_await InvocationSubrequestSlots::acquire(
        std::move(group), server.subrequestBudget);
    auto permit = std::make_shared<SubrequestPermit>(server, bytes, kj::mv(invocationPermit));
    auto target = egress
        ? co_await openEgress(state, kj::str(server.egressAddress.c_str()), kj::mv(descriptor), &server,
              &permit->invocation)
        : co_await openBinding(
              state, kj::mv(bindingAddress), kj::mv(descriptor), kj::mv(props), &server, directObject ? &direct : nullptr);
    co_return kj::heap<SubrequestWorker>(std::move(permit), kj::mv(target), kj::mv(direct));
  }
  kj::Own<WorkerInterface> startSubrequest(uint channel, SubrequestMetadata metadata) override {
    return startRequest(channel, kj::mv(metadata), kj::none);
  }
  kj::Own<WorkerInterface> startRequest(
      uint channel, SubrequestMetadata metadata, kj::Maybe<Frankenvalue> props) {
    if (channel < IoContext::SPECIAL_SUBREQUEST_CHANNEL_COUNT) {
      auto source = addRefToThis();
      bool actorOwned = false;
      bool hasEvent = true;
      if (state.durableHome != 0) {
        auto &context = IoContext::current();
        KJ_REQUIRE(context.getActor() != kj::none, "durable egress requires an actor context");
        const auto outgoing = context.getActorOutgoingContext();
        actorOwned = outgoing.actorOwned;
        hasEvent = false;
        KJ_IF_SOME(factory, outgoing.event) {
          auto *current = dynamic_cast<Channels *>(&factory);
          KJ_REQUIRE(current != nullptr && current->slot == slot && &current->state == &state,
              "actor egress event belongs to a different home");
          source = current->addRefToThis();
          hasEvent = true;
        }
      }
      auto identity = [&] {
        auto scope = source->scopedInput();
        kj::String temporary;
        auto target = source->selfTarget();
        return kj::str(server.egressToken.c_str(),
            " {\"workerId\":", encode(field(target, "workerId")),
            ",\"versionId\":", encode(field(target, "versionId")), ",\"invocationId\":",
            hasEvent ? source->invocationToken(temporary) : "\"\""_kj,
            ",\"actorOwned\":", actorOwned ? "true" : "false", "}");
      }();
      return newPromisedWorkerInterface(
          source->queuedRequest(true, kj::mv(identity)).attach(kj::mv(source)));
    }
    auto descriptor = bindingEnvelope(channel);
    PropsMessage serialized;
    KJ_IF_SOME(value, props) {
      serialized = writeNativeProps(state, value);
    }
    return newPromisedWorkerInterface(
        queuedRequest(false, kj::mv(descriptor), kj::mv(serialized)).attach(kj::addRef(*this)));
  }
  kj::String bindingEnvelope(uint channel) {
    auto scope = scopedInput();
    auto serviceCount = count(services());
    auto objectCount = count(objects());
    auto index = channel - IoContext::SPECIAL_SUBREQUEST_CHANNEL_COUNT;
    if (index < serviceCount) {
      auto route = services().getArray()[index];
      auto name = text(field(route, "metadata"), "name");
      auto props = field(field(route, "target"), "props");
      bool assets = flag(props, "assets");
      auto target =
          assets ? selfTarget() : field(field(field(document.get(), "rootSelection"), "serviceVersions"), name);
      return envelope(target, text(props, "entrypoint"), assets);
    } else if (index < serviceCount + objectCount) {
      auto route = index - serviceCount;
      auto metadata = field(objects().getArray()[route], "metadata");
      auto selected = state.durableHome
          ? metadata
          : field(selectedObjects(), text(metadata, "binding"));
      return objectEnvelope(route, text(selected, "objectId"));
    } else {
      auto route = index - serviceCount - objectCount;
      KJ_REQUIRE(route < slot->loopbacks.size(), "invalid loopback channel");
      return envelope(selfTarget(), slot->loopbacks[route].c_str(), false);
    }
  }
  struct Bound final: SubrequestChannel {
    Bound(kj::Rc<Channels> owner,
        uint channel,
        kj::Maybe<kj::String> object,
        kj::Maybe<Frankenvalue> props = kj::none,
        kj::Maybe<kj::String> actorName = kj::none)
        : owner(kj::mv(owner)),
          channel(channel),
          object(kj::mv(object)),
          props(kj::mv(props)),
          actorName(kj::mv(actorName)) {}
    kj::Own<WorkerInterface> startRequest(SubrequestMetadata metadata) override {
      auto current = owner.addRef();
      // Serialized facet props retain their binding selections. Calls from the same
      // durable Worker use the event's new lease, even if the facet stayed resident.
      KJ_IF_SOME(context, IoContext::tryCurrent()) {
        auto* active = dynamic_cast<Channels*>(&context.getIoChannelFactory());
        if (active != nullptr && active->state.durableHome != 0 && active->slot == owner->slot) {
          current = active->addRefToThis();
        }
      }
      KJ_IF_SOME(id, object) {
        auto envelope = current->objectEnvelope(channel, id,
            actorName.map([](auto& name) { return name.asPtr(); }));
        return newPromisedWorkerInterface(
            current->queuedRequest(false, kj::mv(envelope), {}, current->directObjectBindings).attach(current.addRef()));
      }
      return current->startRequest(
          channel, kj::mv(metadata), props.map([](Frankenvalue &value) { return value.clone(); }));
    }
    void requireAllowsTransfer() override {}
    kj::OneOf<kj::Array<byte>, kj::Promise<kj::Array<byte>>> getTokenMaybeSync(
        ChannelTokenUsage) override {
      unsupported("binding persistence");
    }
    kj::Rc<Channels> owner;
    uint channel;
    kj::Maybe<kj::String> object;
    kj::Maybe<Frankenvalue> props;
    kj::Maybe<kj::String> actorName;
  };
  kj::Rc<SubrequestChannel> getSubrequestChannelResolved(
      uint channel, kj::Maybe<Frankenvalue> props, kj::Maybe<VersionRequest>, Persistent) override {
    if (props != kj::none) {
      auto scope = scopedInput();
      auto base = IoContext::SPECIAL_SUBREQUEST_CHANNEL_COUNT + count(services()) + count(objects());
      KJ_REQUIRE(channel >= base, "props require a loopback channel");
    }
    return kj::rc<Bound>(addRefToThis(), channel, kj::none, kj::mv(props));
  }
  kj::Rc<ActorClassChannel> getActorClassResolved(
      uint channel, kj::Maybe<Frankenvalue> props, Persistent) override {
    if (state.durableHome != 0) {
      KJ_REQUIRE(channel < slot->loopbackActors.size(), "invalid local durable actor class");
      return kj::rc<LocalActorClass>(slot, slot->loopbackActors[channel].c_str(),
          kj::mv(props).orDefault([] { return Frankenvalue(); }));
    }
    unsupported("actor class transfer");
  }
  capnp::Capability::Client getCapability(uint) override {
    unsupported("capability");
  }
  kj::Own<CacheClient> getCache() override {
    return kj::heap<Cache>();
  }
  TimerChannel &getTimer() override {
    return state.timer;
  }
  kj::Promise<void> writeLogfwdr(
      uint, kj::FunctionParam<void(capnp::AnyPointer::Builder)>) override {
    unsupported("log forwarding binding");
  }
  kj::Rc<ActorChannel> getGlobalActor(uint channel,
      const ActorIdFactory::ActorId &id,
      kj::Maybe<kj::String>,
      ActorGetMode,
      bool,
      ActorRoutingMode,
      SpanParent,
      kj::Maybe<ActorVersion>,
      Persistent) override {
    auto &object = kj::downcast<const ObjectIdFactory::Id>(id);
    auto route = objectRoute(channel);
    JSG_REQUIRE(
        object.space == route.space, TypeError, "ID is not for this Durable Object namespace.");
    kj::Maybe<kj::String> actorName;
    KJ_IF_SOME(name, id.getName()) {
      if (name.size() <= ObjectIdFactory::MAX_NAME_BYTES) actorName = kj::str(name);
    }
    return kj::rc<Bound>(addRefToThis(), channel, id.toString(), kj::none, kj::mv(actorName));
  }
  kj::Rc<ActorChannel> getColoLocalActor(uint, kj::StringPtr, SpanParent) override {
    unsupported("local actor");
  }
  void addConsoleLog(LogLevel level, kj::String message) override {
    if (message.size() > threaded::InvocationLogBudget::MAX_BYTES) {
      dropLog(1, message.size());
      return;
    }
    JsonDoc parsed(message);
    auto parts = parsed.get();
    auto joined = kj::str("");
    if (parts.isArray()) {
      bool first = true;
      for (auto item: parts.getArray()) {
        joined = kj::str(
            joined, first ? "" : " ", item.isString() ? kj::str(item.getString()) : encode(item));
        first = false;
      }
    } else
      joined = kj::mv(message);
    if (joined.startsWith("[tenant-entry] ")) return;
    kj::StringPtr name = "log";
    switch (level) {
      case LogLevel::DEBUG_:
        name = "debug";
        break;
      case LogLevel::INFO:
        name = "info";
        break;
      case LogLevel::WARN:
        name = "warn";
        break;
      case LogLevel::ERROR:
        name = "error";
        break;
      default:
        break;
    }
    log(name, joined);
  }
  void log(kj::StringPtr level, kj::StringPtr message) {
    auto row = consoleLogRow(level, message);
    if (state.stopping) {
      dropLog(1, row.size());
      return;
    }
    if (!logBudget.accept(row.size())) {
      dropLog(1, row.size());
      return;
    }
    KJ_IF_SOME(queue, activeLogs) {
      KJ_IF_SOME(active, queue.tryGet()) {
        if (active.flushing) {
          active.append(kj::mv(row));
          return;
        }
      }
    }

    // Snapshot only the destination and the JSON envelope used by the log service.
    // The descriptor and any decoded binding data belong to this invocation.
    auto scope = scopedInput();
    auto url = [&] {
      if (document.origin.get() != nullptr) {
        const auto& origin = *document.origin;
        KJ_REQUIRE(origin.process.size(), "missing log process id");
        return kj::str("/v1/log?processId=", origin.process, "&processGeneration=", origin.generation);
      }
      auto parent = document.get();
      auto generation = field(parent, "processGeneration");
      return kj::str("/v1/log?processId=", text(parent, "processId"), "&processGeneration=",
          generation.isString() ? kj::str(generation.getString()) : encode(generation));
    }();
    kj::String temporary;
    auto prefix = kj::str("{\"workerId\":", encode(field(selfTarget(), "workerId")),
        ",\"versionId\":", encode(field(selfTarget(), "versionId")),
        ",\"invocationId\":", invocationToken(temporary), ",\"lines\":[");
    auto pending = kj::refcounted<InvocationLogFlush>(
        state, server, slot, kj::mv(url), kj::mv(prefix));
    if (!pending->append(kj::mv(row))) return;
    activeLogs = pending->addWeak();
    state.enqueueLogFlush(kj::mv(pending));
  }

  void dropLog(uint64_t count, uint64_t bytes) {
    server.logDroppedLines.fetch_add(count);
    server.logDroppedBytes.fetch_add(bytes);
  }
};

class TenantTracer final: public BaseTracer {
 public:
  explicit TenantTracer(kj::Rc<Channels> channels): channels(kj::mv(channels)) {}
  void addLog(const tracing::InvocationSpanContext &,
      kj::Date,
      LogLevel level,
      kj::String message,
      tracing::LogErrorInfo) override {
    channels->addConsoleLog(level, kj::mv(message));
  }
  void addSpanOpen(tracing::SpanId, tracing::SpanId, kj::ConstString, kj::Date) override {}
  void addSpanClose(tracing::SpanEndData &&, kj::Maybe<kj::Date>) override {}
  void addSpanUpdate(tracing::SpanId, tracing::SpanUpdate &&) override {}
  void addSpanAttribute(
      const tracing::InvocationSpanContext &, kj::ConstString, tracing::Attribute::Value) override {
  }
  void addException(const tracing::InvocationSpanContext &,
      kj::Date,
      kj::String,
      kj::String,
      kj::Maybe<kj::String>) override {}
  void addSpanException(tracing::SpanId,
      kj::Date,
      kj::Maybe<tracing::Exception::Code>,
      kj::String,
      kj::String,
      kj::Maybe<kj::String>) override {}
  void addDiagnosticChannelEvent(
      const tracing::InvocationSpanContext &, kj::Date, kj::String, kj::Array<kj::byte>) override {}
  void setEventInfo(IoContext::IncomingRequest &, tracing::EventInfo &&) override {}
  void setReturn(kj::Maybe<kj::Date>, kj::Maybe<tracing::FetchResponseInfo>) override {}
  void setOutcome(EventOutcome, kj::Duration, kj::Duration) override {}
  void recordTimestamp(kj::Date value) override {
    completeTime = value;
  }
  void setJsRpcInfo(
      const tracing::InvocationSpanContext &, kj::Date, const kj::ConstString &) override {}
  void markUnused() override {}

 private:
  kj::Rc<Channels> channels;
};

struct PreparedInvocation {
  kj::Own<WorkerInterface> entry;
  kj::Own<InvocationState> invocation;
  size_t releasedInputBytes = 0;
};

// The node's binding handshake returns a reference to the entrypoint before it
// forwards the application's first method. No tenant constructor or method runs
// for that handshake. The reference uses the library's normal RPC serializer.
class BindingTarget final: public rpc::JsRpcTarget::Server {
 public:
  BindingTarget(std::shared_ptr<Slot> slot, rpc::JsRpcTarget::Client target, kj::String identity)
      : slot(std::move(slot)),
        target(kj::mv(target)),
        identity(kj::mv(identity)) {}

  DispatchCallResult dispatchCall(uint64_t interfaceId,
      uint16_t methodId,
      capnp::CallContext<capnp::AnyPointer, capnp::AnyPointer> context) override {
    auto params = context.getParams();
    if (interfaceId == capnp::typeId<rpc::JsRpcTarget>() && methodId == 0) {
      auto call = params.getAs<rpc::JsRpcTarget::CallParams>();
      if (call.isMethodName() && call.getMethodName() == "coworkerd-bind") {
        return {bind(kj::mv(context)), false, true};
      }
    }
    auto request = target.typelessRequest(interfaceId, methodId, params.targetSize(), {});
    request.set(params);
    return {context.tailCall(kj::mv(request)), false, true};
  }

 private:
  kj::Promise<void> bind(capnp::CallContext<capnp::AnyPointer, capnp::AnyPointer> context) {
    KJ_REQUIRE(!bound, "one binding handshake per invocation");
    bound = true;
    struct External final: jsg::Serializer::ExternalHandler {
      void serializeFunction(
          jsg::Lock &, jsg::Serializer &serializer, v8::Local<v8::Function>) override {
        serializer.writeRawUint32(static_cast<uint>(rpc::SerializationTag::JS_RPC_STUB));
      }
    } external;
    auto results = context.getResults().initAs<rpc::JsRpcTarget::CallResults>();
    auto &worker = *KJ_REQUIRE_NONNULL(slot->worker);
    auto asyncLock = co_await worker.takeAsyncLockWithoutRequest(SpanParent(nullptr));
    OomReportScope oom(identity, slot->limits->memoryMiB,
        slot->limits->memory ? &slot->limits->memory->heap : nullptr);
    worker.runInLockScope(asyncLock, [&](Worker::Lock &lock) {
      FatalInvocation fatal(slot->resetDurableRoot ? nullptr : lock.getIsolate(), identity);
      JSG_WITHIN_CONTEXT_SCOPE(lock, lock.getContext(), [&](jsg::Lock &js) {
        auto placeholder = jsg::check(
            v8::Function::New(js.v8Context(), [](const v8::FunctionCallbackInfo<v8::Value> &) {}));
        jsg::Serializer serializer(js,
            {.version = 15,
              .omitHeader = false,
              .treatClassInstancesAsPlainObjects = false,
              .externalHandler = external});
        serializer.write(js, jsg::JsValue(placeholder));
        results.initResult().setV8Serialized(serializer.release().data);
      });
    });
    results.getResult().initExternals(1)[0].initRpcTarget().setCap(target);
    results.setCallPipeline(target);
    co_return;
  }

  std::shared_ptr<Slot> slot;
  rpc::JsRpcTarget::Client target;
  kj::String identity;
  bool bound = false;
};

void startBoundRpcSession(rpc::EventDispatcher::JsRpcSessionResults::Builder results,
    kj::Own<WorkerInterface> entry,
    std::shared_ptr<Slot> slot,
    kj::String identity) {
  auto event = kj::heap<api::JsRpcSessionCustomEvent>(
      api::JsRpcSessionCustomEvent::WORKER_RPC_EVENT_TYPE, kj::none);
  auto target = event->getCap();
  auto completed = entry->customEvent(kj::mv(event));
  results.setTopLevel(kj::heap<BindingTarget>(std::move(slot), kj::mv(target), kj::mv(identity)));
  results.setSession(
      completed.then([entry = kj::mv(entry)](auto) { return rpc::JsRpcSession::Client(nullptr); }));
}

kj::Promise<void> ChannelDispatcher::jsRpcSession(JsRpcSessionContext context) {
  KJ_REQUIRE(worker.get() != nullptr, "one event per channel invocation");
  KJ_REQUIRE(alarm == kj::none, "alarm event requires the alarm dispatcher");
  KJ_REQUIRE(socketEvent == kj::none, "socket event requires the socket dispatcher");
  if (execution) execution->begin();
  if (bindingSlot) {
    startBoundRpcSession(
        context.getResults(), kj::mv(worker), std::move(bindingSlot), kj::mv(bindingIdentity));
    return kj::READY_NOW;
  }
  return api::JsRpcSessionCustomEvent::receiveRpc(kj::mv(context), kj::mv(worker));
}

class HttpEntryObserver final: public RequestObserver {
 public:
  HttpEntryObserver(kj::String fields = nullptr, int output = -1): fields(kj::mv(fields)), output(output) {}
  // The event scope retains this observer. The observer must never
  // own that request's endpoint. The borrowing window ends with fetch().
  kj::Maybe<kj::Promise<void>>* destination = nullptr;
  bool supportsOrdinaryWebSocket() const override { return destination != nullptr; }
  void takeOrdinaryWebSocket(kj::Promise<void> terminal) override {
    KJ_REQUIRE(destination && *destination == kj::none, "duplicate WebSocket transfer");
    *destination = kj::mv(terminal);
  }

  void delivered() override {
    if (output < 0) return;
    auto row = kj::str("[tenant-entry] {", fields,
        ",\"observedAtUnixMs\":", nowNs(CLOCK_REALTIME) / 1000000, "}\n");
    (void)!write(output, row.begin(), row.size());
  }

 private:
  kj::String fields;
  int output;
};

kj::Own<HttpEntryObserver> httpEntryObserver(Json::Reader input,
    kj::StringPtr entrypoint,
    const kj::HttpHeaders &headers,
    kj::HttpHeaderId callIdHeader,
    int output = STDERR_FILENO) {
  // Placement probes ask for process-side delivery evidence. Ordinary requests
  // do not format or write this diagnostic. The node cleans child output with
  // the same known-secret dictionary as every other platform log stream.
  KJ_IF_SOME(callId, headers.get(callIdHeader)) {
    if (callId.size() > 128) return kj::refcounted<HttpEntryObserver>();
    auto fields = kj::str("\"serverId\":", encode(field(input, "serverId")));
    for (auto name: {"processId", "processGeneration", "invocationId", "treeId"}) {
      auto value = field(input, name);
      fields = kj::str(fields, ",\"", name, "\":",
          kj::StringPtr(name) == "processGeneration" && value.isString()
              ? kj::str(value.getString())
              : encode(value));
    }
    capnp::MallocMessageBuilder arena;
    auto value = arena.initRoot<Json>();
    value.setString(kj::str(text(input, "workerId"), "@", text(input, "versionId")));
    fields = kj::str(fields, ",\"target\":", encode(value));
    value.setString(entrypoint.size() ? entrypoint : "default");
    fields = kj::str(fields, ",\"entrypoint\":", encode(value));
    value.setString(callId);
    fields = kj::str(fields, ",\"callId\":", encode(value));
    return kj::refcounted<HttpEntryObserver>(kj::mv(fields), output);
  }
  return kj::refcounted<HttpEntryObserver>();
}

// The admitting node supplies this descriptor only for a policy invocation. The source object
// is environment data, not authority: the node retains the outbound role and accounting owner
// with the invocation lease, independently of any properties the Worker changes in its env.
kj::Maybe<OutboundPolicyEnvironment> readOutboundPolicyEnvironment(Json::Reader input) {
  auto policy = field(input, "outboundPolicy");
  if (policy.isNull()) return kj::none;
  KJ_REQUIRE(policy.isObject(), "outboundPolicy must be an object");
  auto params = text(policy, "paramsJson");
  KJ_REQUIRE(params.size() <= 64 * 1024, "outbound parameters exceed 64 KiB");
  auto source = field(policy, "source");
  KJ_REQUIRE(source.isObject(), "outbound source must be an object");
  auto tenant = text(source, "tenant");
  auto worker = text(source, "worker");
  auto version = text(source, "version");
  for (auto value: {tenant.asPtr(), worker.asPtr(), version.asPtr()}) {
    KJ_REQUIRE(value.size() > 0 && memchr(value.begin(), 0, value.size()) == nullptr,
        "invalid outbound source identity");
  }
  KJ_REQUIRE(tenant.size() <= 63 && worker.size() <= 319 && version.size() <= 255 &&
          worker.startsWith(kj::str(tenant, "/")) && worker.size() > tenant.size() + 1,
      "invalid outbound source identity");
  auto metadata = kj::str("{\"tenant\":", encode(field(source, "tenant")),
      ",\"worker\":", encode(field(source, "worker")),
      ",\"version\":", encode(field(source, "version")), "}");
  return OutboundPolicyEnvironment{
    Frankenvalue::fromJson(kj::mv(params)), Frankenvalue::fromJson(kj::mv(metadata))};
}

// A fixed, plain local root captured by an authenticated registered Open.
// The session and all lanes keep one shared plan alive. Per-call data never
// enters the installed arena. No authority derives from the diagnostic cookie.
struct InstalledPlan {
  std::shared_ptr<InstalledUsage> usage = std::make_shared<InstalledUsage>();
  kj::Own<ExecutionTransportCredit> credit;
  JsonDoc document;
  uint64_t instance, generation, nodeOwner, cookie;
  std::string copy, entrypoint, revision, tenantId;
  kj::String cfPrefix, cfMiddle, cfSuffix, identityPrefix, identitySuffix;
  kj::String processId, generationText, order, routes;
  uint32_t installedLimit;
  bool directObjectBindings = false;
  bool shared, sequenced;
  std::string_view lease, parts[4];
  bool expiry[3];

  InstalledPlan(kj::StringPtr raw, ThreadedServer& server, ThreadState& state, Slot& slot, uint64_t generation,
                uint64_t nodeOwner, uint64_t cookie)
      : document(raw),
        instance(slot.instance),
        generation(generation),
        nodeOwner(nodeOwner),
        cookie(cookie),
        copy(state.ordinaryCopy.substr(0, 64)),
        revision(slot.planRevision) {
    constexpr uint64_t memory = 65536;
    credit =
        kj::heap<ExecutionTransportCredit>([resources = server.resources] { resources->change(memory, 0, 0, 0); });
    KJ_REQUIRE(server.resources->change(0, memory, 0, 0, true));
    credit->held = true;
    auto input = document.get();
    auto selection = field(input, "rootSelection");
    KJ_REQUIRE(raw.size() <= 8192 && document.arena.getSegmentsForOutput().size() == 1 &&
               field(input, "outboundPolicy").isNull() && !flag(input, "trial") && !flag(input, "loadCheck") &&
               !flag(input, "coldLoaded") && !str(input, "invocationId").empty() &&
               !str(input, "treeId").empty() && field(input, "depth").getNumber() == 0 &&
               text(selection, "kind") == "plain" && flag(selection, "dispatchChecked") &&
               ordinaryRouteKey(input) == copy && str(input, "dispatchReceipt").size() == 32);
    auto workerName = str(input, "workerId");
    auto slash = workerName.find('/');
    KJ_REQUIRE(slash != std::string::npos && slash > 0);
    tenantId = workerName.substr(0, slash);
    auto& target = KJ_REQUIRE_NONNULL(slot.ordinaryBindings);
    shared = matchesTarget(input, target.self.getReader());
    routes = ordinaryRoutes(input, shared);
    auto process = field(input, "processId");
    if (process.isString()) processId = kj::str(process.getString());
    auto gen = field(input, "processGeneration");
    generationText = gen.isString() ? kj::str(gen.getString()) : encode(gen);
    entrypoint = threaded::normalizeEntrypoint(
        str(input, "format"), field(input, "entrypoint").isString() ? str(input, "entrypoint") : "");
    sequenced = flag(input, "requiresChildSequence");
    auto all = std::string_view(document.original.begin(), document.original.size());
    lease = threaded::rawField(all, "lease");
    if (!field(input, "orderSequence").isNull()) {
      auto text = threaded::rawField(all, "orderSequence");
      KJ_REQUIRE(text == "\"0\"" || text == "0");
      order = kj::heapString(text.data(), text.size());
    }
    auto serverId = encode(field(input, "serverId"));
    auto worker = encode(field(input, "workerId"));
    auto version = encode(field(input, "versionId"));
    cfPrefix = kj::str("{\"nodeId\":", serverId, ",\"serverId\":", serverId, ",\"processId\":", encode(process),
                       ",\"workerId\":", worker, ",\"versionId\":", version,
                       ",\"contentHash\":", encode(field(input, "contentHash")), ",\"invocationId\":");
    cfMiddle = kj::str(",\"ingressServerId\":", encode(field(input, "ingressServerId")), ",\"lease\":");
    cfSuffix =
        kj::str(",\"orderSequence\":", encode(field(input, "orderSequence")),
                ",\"depth\":", encode(field(input, "depth")), ",\"processGeneration\":", generationText, "}");
    identityPrefix = kj::str("\"workerId\":", worker, ",\"versionId\":", version, ",\"invocationId\":");
    identitySuffix = kj::str(",\"isolate\":\"", slot.isolateLabel.c_str(), "\",");
    // Preserve the installed JSON field order, never the old field widths.
    std::string_view fields[3] = {threaded::rawField(lease, "remainingSubrequests"),
                                  threaded::rawField(lease, "subrequestLimit"),
                                  threaded::rawField(lease, "expiresAtMonotonicMs")};
    auto grant = field(input, "lease");
    KJ_REQUIRE(field(grant, "remainingSubrequests").isNumber() && field(grant, "subrequestLimit").isNumber() &&
               field(grant, "expiresAtMonotonicMs").isNumber());
    auto n = field(grant, "subrequestLimit").getNumber();
    KJ_REQUIRE(n >= 0 && n <= UINT32_MAX && uint32_t(n) == n);
    installedLimit = uint32_t(n);
    auto expires = fields[2].data();
    std::sort(fields, fields + 3, [](auto a, auto b) { return a.data() < b.data(); });
    size_t at = 0;
    for (int i = 0; i < 3; ++i) {
      auto start = size_t(fields[i].data() - lease.data());
      KJ_REQUIRE(start >= at && !fields[i].empty());
      parts[i] = lease.substr(at, start - at);
      expiry[i] = fields[i].data() == expires;
      at = start + fields[i].size();
    }
    parts[3] = lease.substr(at);
  }
};

struct CallParts {
  kj::String cf;
  std::string entrypoint;
  kj::String identity;
  kj::Rc<Channels> channels;
};
struct PlanCall {
  InstalledPlan* plan = nullptr;
  kj::String id, tree, receipt;
  std::array<char, 64> tokens;
  static bool lowerHex(std::string_view bytes) {
    if (bytes.size() != 64) return false;
    unsigned bad = 0;
    for (size_t i = 0; i < 64; ++i) {
      const unsigned c = static_cast<unsigned char>(bytes[i]);
      bad |= static_cast<unsigned>(c - '0' > 9u && c - 'a' > 5u);
    }
    return bad == 0;
  }
  void makeIds(const char* data) {
    id = kj::str("http-invocation-", kj::arrayPtr(data, 32));
    tree = kj::str("http-tree-", kj::arrayPtr(data, 32));
    receipt = kj::heapString(data + 32, 32);
  }
  uint64_t deadline = 0;
  uint32_t limit = 0;

  // Placement tracing requires the individual descriptor rather than the shared template.
  kj::Own<JsonDoc> materialize() {
    if (id.size() == 0) {
      makeIds(tokens.data());
    }
    std::string s(plan->document.original.cStr(), plan->document.original.size());
    auto set = [&](const char* name, const std::string& val, bool nested) {
      auto obj = std::string_view(s);
      if (nested) obj = threaded::rawField(obj, "lease");
      auto old = threaded::rawField(obj, name);
      s.replace(old.data() - s.data(), old.size(), val);
    };
    auto q = std::string("\"") + id.cStr() + "\"";
    set("invocationId", q, false);
    set("treeId", std::string("\"") + tree.cStr() + "\"", false);
    set("dispatchReceipt", std::string("\"") + receipt.cStr() + "\"", false);
    set("remainingSubrequests", std::to_string(limit), true);
    set("subrequestLimit", std::to_string(limit), true);
    set("expiresAtMonotonicMs", std::to_string(deadline), true);
    return kj::heap<JsonDoc>(kj::StringPtr(s.c_str(), s.size()));
  }
  CallParts project(ThreadState& state, ThreadedServer& server, const std::shared_ptr<Slot>& slot,
                    uint64_t owner) {
    auto& p = *plan;
    KJ_REQUIRE(slot->instance == p.instance && owner == p.nodeOwner && slot->planRevision == p.revision);
    const char* data = tokens.data();
    auto treeId = kj::str("\"http-tree-", kj::arrayPtr(data, 32), "\"");
    auto quoted = kj::str("\"http-invocation-", kj::arrayPtr(data, 32), "\"");
    auto expires = kj::str(deadline);
    auto budget = kj::str(limit);
    auto piece = [&](int i) {
      auto v = p.parts[i];
      return kj::arrayPtr(v.data(), v.size());
    };
    auto digit = [&](int i) -> kj::StringPtr { return p.expiry[i] ? expires.asPtr() : budget.asPtr(); };
    auto cf = kj::str(p.cfPrefix, quoted, ",\"treeId\":", treeId, p.cfMiddle, piece(0), digit(0), piece(1),
                      digit(1), piece(2), digit(2), piece(3), p.cfSuffix);
    auto identity = kj::str(p.identityPrefix, quoted, p.identitySuffix);
    auto channels = kj::rc<Channels>(state, server, slot, p.routes, owner);
    channels->directObjectBindings = p.directObjectBindings;
    channels->document.sharedTarget = p.shared;
    channels->document.origin = kj::heap<OrdinaryOrigin>(OrdinaryOrigin{
        ChannelParent{kj::mv(treeId), kj::mv(quoted), kj::str(p.order), kj::mv(expires), p.sequenced},
        kj::str(p.processId), kj::str(p.generationText)});
    return {kj::mv(cf), p.entrypoint, kj::mv(identity), kj::mv(channels)};
  }
};

PreparedInvocation prepareInvocation(ThreadState &state,
    kj::TaskSet& background,
    ThreadedServer &server,
    std::shared_ptr<Slot> slot,
    Json::Reader input,
    kj::StringPtr raw,
    BudgetLifetime budgetLifetime,
    Frankenvalue props,
    std::shared_ptr<ResourcePreparation> preparation,
    std::shared_ptr<TenantPermit> tenant,
    uint64_t nodeOwner = 0,
    kj::Own<RequestObserver> observer = kj::refcounted<RequestObserver>(),
    kj::Maybe<kj::Own<Worker::Actor>> actor = kj::none,
    kj::Maybe<kj::StringPtr> localActorClass = kj::none,
    std::shared_ptr<SqlExecutionBudget> sqlDeadline = {},
    bool ingressHttp = false, PlanCall* planned=nullptr,
    std::weak_ptr<ExecutionStart> delivery = {}) {
  const bool plainPlan=planned && raw.size()==0;
  auto outboundEnvironment = plainPlan ? kj::Maybe<OutboundPolicyEnvironment>(kj::none)
                                       : readOutboundPolicyEnvironment(input);
  if (!preparation) preparation = server.prepareSlot(slot);
  auto invocation = kj::refcounted<InvocationState>(slot, std::move(tenant));
  invocation->measurement.preparation = std::move(preparation);
  auto worker = kj::atomicAddRef(*KJ_REQUIRE_NONNULL(slot->worker));
  // Project the public metadata and the limit observer's identity from
  // the same fields. Preserve the exact deadline and the public field order.
  auto legacy=[&]() -> CallParts {
    const auto serverId = encode(field(input, "serverId"));
    const auto workerId = encode(field(input, "workerId"));
    const auto versionId = encode(field(input, "versionId"));
    auto invocationId = encode(field(input, "invocationId"));
    auto treeId = encode(field(input, "treeId"));
    const auto lease = threaded::rawField({raw.begin(), raw.size()}, "lease");
    auto generation = field(input, "processGeneration");
    auto generationText = generation.isString() ? kj::str(generation.getString()) : encode(generation);
    auto cf = kj::str("{\"nodeId\":", serverId, ",\"serverId\":", serverId,
        ",\"processId\":", encode(field(input, "processId")), ",\"workerId\":", workerId,
        ",\"versionId\":", versionId, ",\"contentHash\":", encode(field(input, "contentHash")),
        ",\"invocationId\":", invocationId, ",\"treeId\":", treeId,
        ",\"ingressServerId\":", encode(field(input, "ingressServerId")),
        ",\"lease\":", kj::arrayPtr(lease.data(), lease.size()),
        ",\"orderSequence\":", encode(field(input, "orderSequence")), ",\"depth\":", encode(field(input, "depth")),
        ",\"processGeneration\":", generationText, "}");
    auto entrypoint = threaded::normalizeEntrypoint(
        str(input, "format"), field(input, "entrypoint").isString() ? str(input, "entrypoint") : "");
    KJ_IF_SOME(name, localActorClass) {
      entrypoint.assign(name.begin(), name.size());
    }
    auto identity = kj::str("\"workerId\":", workerId, ",\"versionId\":", versionId,
        ",\"invocationId\":", invocationId, ",\"isolate\":\"",
        slot->isolateLabel.c_str(), "\",");
    auto channels = [&]() {
      KJ_IF_SOME(plan, slot->ordinaryBindings) {
        bool shared = matchesTarget(input, plan.self.getReader());
        auto channels = kj::rc<Channels>(state, server, slot, ordinaryRoutes(input, shared), nodeOwner);
        auto process = field(input, "processId");
        channels->document.origin = kj::heap<OrdinaryOrigin>(OrdinaryOrigin{
          ChannelParent::project(input, raw, lease, kj::mv(treeId), kj::mv(invocationId)),
          process.isString() ? kj::str(process.getString()) : kj::String(), kj::mv(generationText)});
        channels->document.sharedTarget = shared;
        return channels;
      }
      if (outboundEnvironment != kj::none) {
        return kj::rc<Channels>(state, server, slot, withoutOutboundPolicy(raw), nodeOwner);
      }
      return kj::rc<Channels>(state, server, slot, raw, nodeOwner);
    }();
    return {kj::mv(cf),std::move(entrypoint),kj::mv(identity),kj::mv(channels)};
  };
  auto parts=planned?planned->project(state,server,slot,nodeOwner):legacy();
  auto& cf=parts.cf;
  auto& entrypoint=parts.entrypoint;
  auto& identity=parts.identity;
  auto& channels=parts.channels;
  channels->budgetLifetime = budgetLifetime;
  channels->delivery = std::move(delivery);
  const auto retained = channels->document.retainedBytes();
  const auto released = raw.size() > retained ? raw.size() - retained : 0;
  // Native HTTP ingress only consumes console logs. Request tracking and metering use
  // the observer and limits below. Installing a tracer here would also copy the request
  // headers, URL and cf into an unused fetch trace and retain the tracer after upgrade.
  kj::Maybe<kj::Rc<BaseTracer>> tracer;
  if (!ingressHttp || actor != kj::none || slot->resetDurableRoot) {
    tracer = kj::rc<TenantTracer>(channels.addRef());
  }
  if (slot->resetDurableRoot) {
    auto event = std::make_shared<DurableEventCpu>(kj::str(identity));
    event->sqlDeadline = std::move(sqlDeadline);
    observer = kj::refcounted<DurableEventObserver>(std::move(event));
  }
  if (!plainPlan || budgetLifetime.use_count()!=0 || budgetLifetime) {
    observer = kj::mv(observer).attachToThisReference(std::move(budgetLifetime));
  }
  auto limits =
      kj::heap<RequestLimits>(*slot, invocation->measurement, state.timer, kj::mv(identity));
  if (planned) limits->installedUsage = planned->plan->usage;

  if (slot->resetDurableRoot) {
    // Actors retain their IoContext after the first entrypoint's reference (and its
    // ioContextDependency attachment) is gone. Keep the referenced measurement and
    // slot alive until the context destroys its limit enforcer.
    limits = kj::mv(limits).attach(kj::addRef(*invocation));
  }
  auto entry = newWorkerEntrypoint(state.context, kj::mv(worker),
      entrypoint.empty() || entrypoint == "default"
          ? kj::Maybe<kj::String>(kj::none)
          : kj::Maybe<kj::String>(kj::str(entrypoint.c_str())),
      kj::mv(props), kj::mv(actor), kj::mv(limits), kj::addRef(*invocation), kj::mv(channels),
      kj::mv(observer), background, true, kj::mv(tracer), kj::mv(cf), kj::none, kj::none,
      IsDynamicDispatch::NO, kj::none, kj::none, Persistent::NO, kj::none,
      kj::mv(outboundEnvironment));
  return {kj::mv(entry), kj::mv(invocation), released};
}

struct DurableTreeContext {
  struct SocketManager {
    Worker::Actor* actor;
    LegacyHibernationManagerImpl* manager;
  };

  ThreadState &state;
  ThreadedServer &server;
  std::weak_ptr<Slot> slot;
  uint64_t tree;
  kj::String uniqueKey, storageId, objectName;
  kj::Own<server::FacetTreeIndex> index;
  std::shared_ptr<server::DurableIdleLifecycle> idle;
  std::map<uint, server::DurableLogShipper*> shippers;
  std::map<uint, SqliteDatabase *> sqliteConnections;
  uint liveFacets = 0;
  // Several clears of one database may share a commit or await
  // different confirmations. Each guard releases only its own entry.
  std::multiset<uint> clearing;
  std::shared_ptr<DurableNodeSockets> nodeSockets;
  std::map<uint, SocketManager> socketManagers;
  std::set<std::string, std::less<>> socketUpgradeInvocations;
  std::map<uint, PropsMessage> facetStarts;
  kj::Maybe<DurableSocketAdoption> adoption;
  std::map<uint, std::vector<threaded::rpc::ThreadedSocketSnapshot::Reader>> dormantSockets;

  void requireFacetStart(uint parent) const {
    JSG_REQUIRE(!clearing.contains(parent), Error,
        "Cannot start a facet while its parent is being cleared.");
  }

  void installSocketManager(Worker::Actor &actor, uint facet);
  void restoreSockets(DurableSocketAdoption response);
  kj::Promise<SocketParkResult> parkSockets(kj::Maybe<kj::String> rootName);
  void forgetFacetSockets(uint facet);
  void abortFacetSockets(uint facet, kj::Vector<kj::String> &ids);
  void requireRestorableUpgrade(uint facet);

  const server::DurableStorage &storage() {
    return *server.durableStorage;
  }

  server::FacetTreeIndex &facetIndex() {
    if (index.get() == nullptr) index = storage().openFacetIndex(uniqueKey, storageId);
    return *index;
  }
};

void trimIdleObjectSqlite(DurableTreeContext &tree) {
  for (auto &[facet, connection]: tree.sqliteConnections) connection->trimIdleObjectSqlHeap();
}

bool hasDurableWalRegistrations(const DurableTreeContext& tree) {
  return !tree.shippers.empty();
}

bool ThreadState::DurableRoot::requestWalClose(uint64_t openId) {
  // DRAIN identifies the connection that failed. A facet belongs to the
  // same actor tree as its root and must not survive into the next call.
  if (!tree || !openId) return false;
  for (const auto& [_, shipper]: tree->shippers) {
    if (shipper && shipper->getOpenId() == openId) {
      closeRequested = true;
      return true;
    }
  }
  return false;
}

void beginDurableUpgrade(DurableTreeContext &tree, kj::StringPtr invocation) {
  KJ_ASSERT(tree.socketUpgradeInvocations.emplace(invocation.begin(), invocation.end()).second);
}

void finishDurableUpgrade(DurableTreeContext &tree, kj::StringPtr invocation) {
  auto at = tree.socketUpgradeInvocations.find(std::string_view(invocation.begin(), invocation.size()));
  KJ_ASSERT(at != tree.socketUpgradeInvocations.end());
  tree.socketUpgradeInvocations.erase(at);
  for (const auto &[_, socket]: tree.socketManagers) {
    socket.manager->discardStagedNodeSockets(invocation);
  }
}

kj::Maybe<StagedDurableUpgrade> findDurableUpgrade(
    DurableTreeContext &tree, kj::StringPtr token, kj::StringPtr invocation) {
  for (const auto &[facet, socket]: tree.socketManagers) {
    if (socket.manager->hasStagedNodeSocket(token, invocation)) {
      auto manager = KJ_ASSERT_NONNULL(socket.actor->getHibernationManager());
      KJ_ASSERT(manager.get() == socket.manager);
      return StagedDurableUpgrade{facet,
        kj::mv(manager).project([](Worker::Actor::HibernationManager& value)
                -> LegacyHibernationManagerImpl& {
          return kj::downcast<LegacyHibernationManagerImpl>(value);
        })};
    }
  }
  return kj::none;
}

kj::StringPtr currentUpgradeInvocation() {
  auto& channels = kj::downcast<Channels>(IoContext::current().getIoChannelFactory());
  return field(channels.input(), "invocationId").getString();
}

LegacyHibernationManagerImpl::SocketSnapshot readSocketSnapshot(
    threaded::rpc::ThreadedSocketSnapshot::Reader entry) {
  LegacyHibernationManagerImpl::SocketSnapshot snapshot{
    .id = kj::str(entry.getAuthority().getSocketId()),
    .tags = KJ_MAP(tag, entry.getTags()) { return kj::str(tag); },
    .lastFrame = entry.getLastFrame(),
    .closedOutgoing = entry.getClosedOutgoing(),
  };
  if (entry.getHasAttachment()) {
    auto attachment = entry.getAttachment();
    snapshot.attachment =
        kj::heapArray<kj::byte>(kj::arrayPtr(attachment.begin(), attachment.size()));
  }
  if (const auto time = entry.getAutoResponseUnixMs()) {
    KJ_REQUIRE(time <= INT64_MAX / 1000000);
    snapshot.lastAutoResponse = kj::UNIX_EPOCH + static_cast<int64_t>(time) * kj::MILLISECONDS;
  }
  return snapshot;
}

void DurableTreeContext::installSocketManager(Worker::Actor &actor, uint facet) {
  if (!nodeSockets) return;
  auto manager = kj::rc<LegacyHibernationManagerImpl>(actor.getLoopback(), 8,
      LegacyHibernationManagerImpl::SocketFactory(
          [sockets = nodeSockets] { return kj::heap<DurableNodeWebSocket>(sockets); }));
  // The manager's loopback owns this tree even when a request releases its actor.
  manager->setNodeUpgradeHooks([this, facet] {
    const auto invocation = currentUpgradeInvocation();
    JSG_REQUIRE(socketUpgradeInvocations.contains(std::string_view(invocation.begin(), invocation.size())),
        DOMInvalidStateError, "The Durable Object WebSocket must be returned from its upgrade request.");
    requireRestorableUpgrade(facet);
    return invocation;
  }, [this](kj::StringPtr pending) {
    return findDurableUpgrade(*this, pending, currentUpgradeInvocation()) != kj::none;
  });
  if (auto dormant = dormantSockets.find(facet); dormant != dormantSockets.end()) {
    const auto first = dormant->second.front();
    if (first.getAutoResponseEnabled()) {
      manager->setWebSocketAutoResponse(first.getAutoRequest(), first.getAutoResponse());
    }
    for (const auto socket: dormant->second) {
      manager->adoptNodeSocket(readSocketSnapshot(socket), socket.getAuthority().getInvocationId());
    }
    dormantSockets.erase(dormant);
    if (dormantSockets.empty()) adoption = kj::none;
  }
  KJ_ASSERT(socketManagers.emplace(facet, SocketManager{&actor, manager.get()}).second);
  actor.setHibernationManager(kj::mv(manager));
}

void DurableTreeContext::requireRestorableUpgrade(uint facet) {
  if (facet == 0) return;
  std::set<uint> counted;
  uint64_t total = 0;
  auto count = [&](uint id) {
    for (; id != 0 && counted.insert(id).second;) {
      auto at = facetStarts.find(id);
      JSG_REQUIRE(at != facetStarts.end(), DOMNotSupportedError,
          "The facet's startup options cannot be restored after WebSocket hibernation. "
          "A facet's options must be serializable and use at most 64 KiB.");
      auto start = at->second->getRoot<threaded::rpc::ThreadedSocketFacet>().asReader();
      total += start.totalSize().wordCount;
      JSG_REQUIRE(total <= threaded::rpc::THREADED_SOCKET_TREE_MAX_WORDS, DOMNotSupportedError,
          "The Durable Object tree's WebSocket facet startup options exceed 1 MiB.");
      id = start.getParent();
    }
  };
  count(facet);
  for (const auto &[id, socket]: socketManagers) {
    if (id != 0 && socket.manager->hasNodeUpgrades()) count(id);
  }
  for (const auto &[id, _]: dormantSockets) count(id);
}

void DurableTreeContext::restoreSockets(DurableSocketAdoption response) {
  for (const auto facet: response.getFacets()) {
    auto start = kj::heap<capnp::MallocMessageBuilder>();
    start->setRoot(facet);
    KJ_ASSERT(facetStarts.emplace(facet.getId(), kj::mv(start)).second);
  }
  for (const auto socket: response.getSockets()) {
    dormantSockets[socket.getFacetId()].push_back(socket);
  }
  if (!dormantSockets.empty()) adoption = kj::mv(response);
}

kj::Promise<SocketParkResult> DurableTreeContext::parkSockets(kj::Maybe<kj::String> rootName) {
  kj::Vector<DurableSocketSnapshot> sockets;
  bool release = true;
  KJ_DEFER(if (release) {
    for (const auto &[_, socket]: socketManagers) socket.manager->setSocketParking(false);
  });
  for (const auto &[facet, socket]: socketManagers) {
    socket.manager->setSocketParking(true);
    for (auto &snapshot: socket.manager->snapshotNodeSockets()) {
      sockets.add(DurableSocketSnapshot{facet, kj::mv(snapshot)});
    }
  }
  for (const auto &[facet, entries]: dormantSockets) {
    for (const auto entry: entries) {
      sockets.add(DurableSocketSnapshot{facet, readSocketSnapshot(entry)});
    }
  }
  std::map<uint, threaded::rpc::ThreadedSocketFacet::Reader> starts;
  for (const auto &entry: sockets) {
    for (auto id = entry.facet; id != 0;) {
      auto start = facetStarts.at(id)->getRoot<threaded::rpc::ThreadedSocketFacet>().asReader();
      if (!starts.emplace(id, start).second) break;
      id = start.getParent();
    }
  }
  capnp::MallocMessageBuilder message;
  auto facets = message.initRoot<DurableFacetStarts>(starts.size());
  size_t index = 0;
  for (const auto &[_, start]: starts) facets.setWithCaveats(index++, start);
  const auto result = co_await nodeSockets->park(sockets.releaseAsArray(), facets.asReader(),
      kj::mv(rootName));
  release = result == SocketParkResult::REFUSED;
  co_return result;
}

void DurableTreeContext::forgetFacetSockets(uint facet) {
  if (auto at = socketManagers.find(facet); at != socketManagers.end()) {
    at->second.manager->discardStagedNodeSockets();
    socketManagers.erase(at);
  }
  facetStarts.erase(facet);
  dormantSockets.erase(facet);
  if (dormantSockets.empty()) adoption = kj::none;
}

void DurableTreeContext::abortFacetSockets(uint facet, kj::Vector<kj::String> &ids) {
  facetIndex().forEachChild(
      facet, [&](uint child, kj::StringPtr) { abortFacetSockets(child, ids); });
  if (auto manager = socketManagers.find(facet); manager != socketManagers.end()) {
    for (auto &socket: manager->second.manager->snapshotNodeSockets()) ids.add(kj::mv(socket.id));
  }
  if (auto dormant = dormantSockets.find(facet); dormant != dormantSockets.end()) {
    for (const auto socket: dormant->second) ids.add(kj::str(socket.getAuthority().getSocketId()));
  }
  forgetFacetSockets(facet);
}

struct FacetPropChannel {
  uint channel;
  kj::Maybe<kj::StringPtr> object;
  kj::Maybe<Frankenvalue&> props;
  kj::Maybe<kj::StringPtr> actorName;
};

bool writeFacetProps(Frankenvalue &value, rpc::Frankenvalue::Builder out, size_t &remaining,
    kj::FunctionParam<kj::Maybe<FacetPropChannel>(Frankenvalue::CapTableEntry&)> describe) {
  auto caps = value.getCapTable();
  const auto bytes = value.estimateSize();
  if (bytes > remaining) return false;
  remaining -= bytes;
  // Every channel adds data and pointer words even if it has no ID or own props.
  constexpr size_t CHANNEL_BYTES = 4 * sizeof(capnp::word);
  if (caps.size() > remaining / CHANNEL_BYTES) return false;
  remaining -= caps.size() * CHANNEL_BYTES;
  value.toCapnp(out);
  if (caps.size() == 0) return true;
  auto table =
      out.getCapTable().initAs<capnp::List<threaded::rpc::ThreadedSocketPropChannel>>(caps.size());
  for (auto i: kj::indices(caps)) {
    auto saved = describe(*caps[i]);
    if (saved == kj::none) return false;
    const auto& bound = KJ_ASSERT_NONNULL(saved);
    auto channel = table[i];
    channel.setChannel(bound.channel);
    KJ_IF_SOME(object, bound.object) {
      if (object.size() > remaining) return false;
      remaining -= object.size();
      channel.setHasObject(true);
      channel.setObjectId(object);
      KJ_IF_SOME(name, bound.actorName) {
        if (name.size() > remaining) return false;
        remaining -= name.size();
        channel.setActorName(name);
      }
    }
    KJ_IF_SOME(props, bound.props) {
      if (!writeFacetProps(props, channel.initProps(), remaining, describe)) return false;
    }
  }
  return true;
}

Frankenvalue readFacetProps(rpc::Frankenvalue::Reader value,
    kj::FunctionParam<kj::Own<Frankenvalue::CapTableEntry>(uint, kj::Maybe<kj::String>,
        kj::Maybe<Frankenvalue>, kj::Maybe<kj::String>)> bind) {
  kj::Vector<kj::Own<Frankenvalue::CapTableEntry>> caps;
  for (auto channel:
      value.getCapTable().getAs<capnp::List<threaded::rpc::ThreadedSocketPropChannel>>()) {
    kj::Maybe<kj::String> object;
    if (channel.getHasObject()) object = kj::str(channel.getObjectId());
    kj::Maybe<Frankenvalue> props;
    if (channel.hasProps()) props = readFacetProps(channel.getProps(), bind);
    kj::Maybe<kj::String> actorName;
    if (channel.hasActorName()) actorName = kj::str(channel.getActorName());
    caps.add(bind(channel.getChannel(), kj::mv(object), kj::mv(props), kj::mv(actorName)));
  }
  return Frankenvalue::fromCapnp(value, kj::mv(caps));
}

class DurablePendingOperations final: public Worker::Actor::WaitUntilTaskTracker {
 public:
  explicit DurablePendingOperations(std::shared_ptr<server::DurableIdleLifecycle> idle)
      : idle(std::move(idle)) {}

  kj::Own<Worker::Actor::WaitUntilTaskHandle> registerTask() override {
    return kj::heap<PendingOperation>(idle);
  }
  kj::Own<void> registerPendingIo() override {
    return kj::heap<PendingOperation>(idle);
  }
  bool tracksSocketTransportSeparately() const override {
    return true;
  }

 private:
  class PendingOperation final: public Worker::Actor::WaitUntilTaskHandle {
   public:
    explicit PendingOperation(std::shared_ptr<server::DurableIdleLifecycle> idle)
        : idle(std::move(idle)),
          position(this->idle->pendingStarted(durableIdleNow())) {}
    ~PendingOperation() noexcept override {
      idle->pendingFinished(position, durableIdleNow());
    }

   private:
    std::shared_ptr<server::DurableIdleLifecycle> idle;
    server::DurableIdleLifecycle::Pending position;
  };
  std::shared_ptr<server::DurableIdleLifecycle> idle;
};

class DurableFacetReservation {
 public:
  explicit DurableFacetReservation(std::shared_ptr<DurableTreeContext> owner)
      : owner(std::move(owner)),
        tree(*this->owner) {
    std::lock_guard lock(tree.server.durableRoutingMutex);
    if (tree.liveFacets >= 64) kj::throwRecoverableException(capacityError(CapacityScope::FACETS));
    if (!tree.server.durableAdmission->reserveAuxiliary(cost)) {
      kj::throwRecoverableException(capacityError());
    }
    ++tree.liveFacets;
  }

  ~DurableFacetReservation() {
    std::lock_guard lock(tree.server.durableRoutingMutex);
    --tree.liveFacets;
    tree.server.durableAdmission->releaseAuxiliary(cost);
  }

  KJ_DISALLOW_COPY_AND_MOVE(DurableFacetReservation);

 private:
  static constexpr server::DurableAdmission::Resources cost{
    .descriptors = server::DurableStorage::FACET_DESCRIPTORS,
    .memory = 16 * 1024,
  };
  const std::shared_ptr<DurableTreeContext> owner;
  DurableTreeContext &tree;
};

class DurableActorObserver final: public ActorObserver {
 public:
  DurableActorObserver(std::shared_ptr<DurableTreeContext> tree, uint facet)
      : tree(std::move(tree)),
        id(++this->tree->server.nextDurableActor),
        tid(syscall(SYS_gettid)),
        facet(facet) {}
  ~DurableActorObserver() noexcept(false) {
    if (actor != nullptr) {
      record("destroyed");
      tree->state.durableActorTrees.erase(actor);
      auto at = tree->socketManagers.find(facet);
      if (at != tree->socketManagers.end() && at->second.actor == actor) {
        tree->socketManagers.erase(at);
      }
    }
  }

  void bind(Worker::Actor &value) {
    actor = &value;
    tree->state.durableActorTrees.emplace(actor, tree->tree);
    record("created");
  }

  void startRequest() override {
    record("delivered");
  }
  void constructorCompleted() override {
    record("executed");
  }

 private:
  void record(const char *phase) {
    const auto current = syscall(SYS_gettid);
    KJ_ASSERT(tid == current, "durable actor left its home thread");
    if (traceForTest()) {
      auto row = kj::str("[threaded-durable-actor] {\"actor\":", id, ",\"tree\":", tree->tree,
          ",\"home\":", tree->state.durableHome, ",\"facet\":", facet, ",\"tid\":", current,
          ",\"phase\":\"", phase, "\"}\n");
      (void)!write(STDERR_FILENO, row.begin(), row.size());
    }
  }

  std::shared_ptr<DurableTreeContext> tree;
  uint64_t id;
  long tid;
  uint facet;
  Worker::Actor *actor = nullptr;
};

struct DurableActorHandle {
  kj::Own<Worker::Actor> value;
  DurableActorHooks *hooks;
};

class DurableAlarmReporter final: public ActorSqlite::Hooks {
 public:
  DurableAlarmReporter(server::DurableLogShipper& shipper, uint facet, DurableActorHooks& actor,
      kj::Maybe<const ActorIdFactory::ActorId&> rootId)
      : shipper(shipper), facet(facet), actor(actor), rootId(rootId) {}

  kj::Own<void> beginGuardedClear() override;
  void guardedClearConfirmed() override;

  kj::Promise<void> scheduleRun(kj::Maybe<kj::Date>, kj::Promise<void>) override {
    JSG_FAIL_REQUIRE(Error, "Facets currently cannot set alarms.");
  }
  bool hasConfirmedAlarmScheduler() const override {
    return facet == 0;
  }
  void alarmConfirmed(kj::Maybe<kj::Date> time) override {
    shipper.reportAlarm(time);
  }
  kj::Maybe<kj::StringPtr> getActorName() const override {
    KJ_IF_SOME(id, rootId) { return id.getName(); }
    return kj::none;
  }

 private:
  server::DurableLogShipper& shipper;
  uint facet;
  DurableActorHooks& actor;
  // Worker::Actor owns its ID until after its storage is destroyed.
  kj::Maybe<const ActorIdFactory::ActorId&> rootId;
};

kj::Exception tagWalOpenError(kj::Exception error) {
  if (error.getDetail(server::ThreadedWalLog::CLOSE_UNCONFIRMED_DETAIL) != kj::none) {
    return jsg::tagCoworkerdRpcError(kj::mv(error), "DO_UNAVAILABLE");
  }
  return error;
}

kj::Promise<server::ThreadedWalLog::PreparedOpen> prepareDurableWal(server::ThreadedWalLog &log,
    server::DurableStorage::WalImage image,
    uint64_t tree,
    uint facet) {
  return log.prepareOpen(kj::mv(image.storageKey), tree, facet)
      .catch_([](kj::Exception &&error) -> kj::Promise<server::ThreadedWalLog::PreparedOpen> {
    return tagWalOpenError(kj::mv(error));
  });
}

DurableActorHandle makeDurableActor(const std::shared_ptr<DurableTreeContext> &tree,
    Worker &worker,
    Worker::Actor::Id id,
    kj::StringPtr className,
    Frankenvalue props,
    uint facet,
    uint depth,
    std::shared_ptr<DurableFacetReservation> reservation = nullptr,
    uint parentFacet = 0,
    kj::StringPtr facetName = ""_kj,
    kj::Maybe<server::ThreadedWalLog::PreparedOpen> prepared = kj::none,
    bool platformDatabase = false,
    uint64_t sqlWalFrameLimitBytes = 0);

class LocalFacet final: public IoChannelFactory::ActorChannel {
 public:
  using StartInfo = Worker::Actor::FacetManager::StartInfo;

  LocalFacet(std::shared_ptr<DurableTreeContext> tree,
      uint facet,
      uint depth,
      uint parentFacet,
      kj::StringPtr name,
      kj::Function<kj::Promise<StartInfo>()> getStartInfo,
      std::shared_ptr<DurableFacetReservation> reservation)
      : tree(std::move(tree)),
        reservation(std::move(reservation)),
        facet(facet),
        depth(depth),
        parentFacet(parentFacet),
        name(kj::str(name)),
        getStartInfo(kj::mv(getStartInfo)) {}

  kj::Own<WorkerInterface> startRequest(IoChannelFactory::SubrequestMetadata) override;
  void requireAllowsTransfer() override {
    unsupported("durable facet transfer");
  }
  kj::OneOf<kj::Array<byte>, kj::Promise<kj::Array<byte>>> getTokenMaybeSync(
      IoChannelFactory::ChannelTokenUsage) override {
    unsupported("durable facet persistence");
  }

  bool busy(bool includeBackground = true);
  bool hasOrdinaryWebSocket();
  bool isStopped() const {
    return stopped;
  }
  uint getFacetId() const {
    return facet;
  }
  void stop(const kj::Exception &reason);
  kj::Promise<kj::Rc<LocalFacet>> openSocketFacet(uint id, kj::StringPtr descriptor);
  kj::Promise<std::pair<kj::Own<WorkerInterface>, kj::Own<Worker::Actor>>> openSocket(
      kj::String descriptor, BudgetLifetime budgetLifetime, uint64_t nodeOwner);

 private:
  struct Invocation {
    explicit Invocation(LocalFacet &owner): owner(kj::addRef(owner)) {
      ++owner.running;
    }
    ~Invocation() {
      --owner->running;
    }
    kj::Own<LocalFacet> owner;
  };

  kj::Promise<void> initialize(kj::String descriptor);
  kj::Promise<void> ensureStarted(kj::StringPtr descriptor);
  kj::Promise<kj::Own<WorkerInterface>> open(kj::String descriptor, kj::Own<Invocation> invocation,
      BudgetLifetime budgetLifetime, uint64_t nodeOwner);

  std::shared_ptr<DurableTreeContext> tree;
  std::shared_ptr<DurableFacetReservation> reservation;
  uint facet;
  uint depth;
  uint parentFacet;
  kj::String name;
  kj::Function<kj::Promise<StartInfo>()> getStartInfo;
  kj::Maybe<kj::ForkedPromise<void>> starting;
  kj::Maybe<DurableActorHandle> actor;
  kj::Maybe<kj::Promise<void>> broken;
  kj::String className;
  uint running = 0;
  bool stopped = false;
};

class DurableActorHooks final: public Worker::Actor::Loopback,
                               public Worker::Actor::FacetManager,
                               public kj::Refcounted {
 public:
  DurableActorHooks(std::shared_ptr<DurableTreeContext> tree, uint facet, uint depth)
      : tree(std::move(tree)),
        facet(facet),
        depth(depth) {}

  kj::Own<WorkerInterface> getWorker(IoChannelFactory::SubrequestMetadata) override {
    unsupported("local hibernatable WebSocketPair events on the threaded Durable Object host");
  }
  kj::Own<Worker::Actor::Loopback> addRef() override {
    return kj::addRef(*this);
  }
  uint getDepth() const override {
    return depth;
  }

  kj::Rc<IoChannelFactory::ActorChannel> getFacet(
      kj::StringPtr name, kj::Function<kj::Promise<StartInfo>()> getStartInfo) override {
    return getLocalFacet(name, kj::mv(getStartInfo));
  }

  kj::Rc<LocalFacet> getLocalFacet(
      kj::StringPtr name, kj::Function<kj::Promise<StartInfo>()> getStartInfo) {
    tree->requireFacetStart(facet);
    const std::string key(name.begin(), name.size());
    auto at = children.find(key);
    if (at != children.end()) {
      if (!at->second->isStopped()) return at->second.addRef();
      if (at->second->busy()) kj::throwRecoverableException(capacityError());
      // A handle in JavaScript can outlive the facet. Its database must not.
      at->second->stop(KJ_EXCEPTION(DISCONNECTED, "The facet starts again."));
      children.erase(at);
    }
    auto reservation = std::make_shared<DurableFacetReservation>(tree);
    const auto id = tree->facetIndex().getId(facet, name);
    auto child =
        kj::rc<LocalFacet>(tree, id, depth + 1, facet, name, kj::mv(getStartInfo), std::move(reservation));
    children.emplace(key, child.addRef());
    return child;
  }

  kj::Promise<kj::Rc<LocalFacet>> getSocketFacet(uint id, kj::StringPtr descriptor) {
    auto at = tree->facetStarts.find(id);
    KJ_REQUIRE(at != tree->facetStarts.end(), "the WebSocket's facet is no longer available");
    auto start = at->second->getRoot<threaded::rpc::ThreadedSocketFacet>();
    const auto parent = start.getParent();
    if (parent == facet) {
      co_return getLocalFacet(start.getName(), []() -> kj::Promise<StartInfo> {
        KJ_FAIL_REQUIRE("the WebSocket's facet startup options are no longer available");
      });
    }
    auto ancestor = co_await getSocketFacet(parent, descriptor);
    co_return co_await ancestor->openSocketFacet(id, descriptor);
  }

  void abortFacet(kj::StringPtr name, kj::Exception reason) override {
    if (tree->nodeSockets) {
      uint target = 0;
      auto at = children.find(std::string(name.begin(), name.size()));
      if (at != children.end()) {
        target = at->second->getFacetId();
      } else {
        for (auto &[id, stored]: tree->facetStarts) {
          auto start = stored->getRoot<threaded::rpc::ThreadedSocketFacet>();
          if (start.getParent() == facet && start.getName() == name) {
            target = id;
            break;
          }
        }
      }
      if (target != 0) {
        kj::Vector<kj::String> ids;
        tree->abortFacetSockets(target, ids);
        if (!ids.empty()) {
          auto sockets = tree->nodeSockets;
          tree->state.tasks.add(
              sockets->closeAborted(ids.releaseAsArray()).attach(std::move(sockets)));
        }
      }
    }
    stopFacet(name, reason);
  }

  void stopFacet(kj::StringPtr name, const kj::Exception &reason) {
    auto at = children.find(std::string(name.begin(), name.size()));
    if (at == children.end()) return;
    at->second->stop(reason);
    if (!at->second->busy()) children.erase(at);
  }

  void deleteFacet(kj::StringPtr name) override {
    tree->requireFacetStart(facet);
    requireIdle(name);
    stopFacet(name, KJ_EXCEPTION(DISCONNECTED, "Facet was deleted."));
    // The owner's registration may exist even on a completely cold Home.
    // Ask with the original name before consulting or removing local files.
    if (tree->state.wal) parentWriter().deleteFacet(name);
    auto &index = tree->facetIndex();
    index.forEachChild(facet, [&](uint target, kj::StringPtr stored) {
      if (stored == name) deleteStoredFacet(index, target);
    });
  }

  void cloneFacet(kj::StringPtr source, kj::StringPtr destination) override {
    if (tree->state.wal) unsupported("cloning a persistent Durable Object facet");
    requireIdle(source);
    requireIdle(destination);
    abortFacet(destination, KJ_EXCEPTION(DISCONNECTED, "Facet was cloned over."));
    if (source == destination) return;
    auto &index = tree->facetIndex();
    const auto from = index.getId(facet, source);
    const auto to = index.getId(facet, destination);
    deleteStoredFacet(index, to);
    tree->storage().cloneFacet(tree->uniqueKey, tree->storageId, index, from, to);
  }

  bool busy(bool includeBackground = true) {
    const auto shipper = tree->shippers.find(facet);
    if (shipper != tree->shippers.end() && shipper->second->hasPendingWrites()) return true;
    for (auto &[name, child]: children) {
      if (child->busy(includeBackground)) return true;
    }
    return false;
  }

  bool hasOrdinaryWebSocket() {
    for (auto& [name, child]: children) {
      if (child->hasOrdinaryWebSocket()) return true;
    }
    return false;
  }

  void stop() {
    const auto reason = KJ_EXCEPTION(DISCONNECTED, "Durable test tree was closed.");
    stop(reason);
  }

  void stop(const kj::Exception &reason) {
    for (auto at = children.begin(); at != children.end();) {
      auto current = at++;
      current->second->stop(reason);
      if (!current->second->busy()) children.erase(current);
    }
  }

  kj::Own<void> beginGuardedClear() {
    for (auto& [name, child]: children) {
      JSG_REQUIRE(!child->busy(), Error, "Cannot clear storage with a busy descendant facet.");
    }
    auto entry = tree->clearing.insert(facet);
    auto local = kj::defer([tree = tree, entry] { tree->clearing.erase(entry); });
    if (!tree->state.wal) {
      JSG_REQUIRE(!tree->storage().hasStoredDescendant(
                      tree->uniqueKey, tree->storageId, tree->index, facet),
          Error, "Cannot clear storage with stored descendant facets without an owner.");
      return kj::heap(kj::mv(local));
    }
    stop(KJ_EXCEPTION(DISCONNECTED, "The parent storage was cleared."));
    JSG_REQUIRE(children.empty(), Error, "Cannot clear storage with a busy descendant facet.");
    auto ticket = parentWriter().beginClear();
    return kj::mv(ticket).attach(kj::mv(local));
  }

  void guardedClearConfirmed() {
    auto &index = tree->facetIndex();
    index.forEachChild(facet, [&](uint child, kj::StringPtr) { deleteStoredFacet(index, child); });
  }

 private:
  server::DurableLogShipper &parentWriter() {
    auto it = tree->shippers.find(facet);
    KJ_REQUIRE(it != tree->shippers.end(), "missing bound parent writer");
    return *it->second;
  }

  void deleteStoredFacet(server::FacetTreeIndex& index, uint target) {
    kj::Function<void(uint)> report = [&](uint deleted) { tree->forgetFacetSockets(deleted); };
    tree->storage().deleteFacet(tree->uniqueKey, tree->storageId, index, target, report);
  }

  void requireIdle(kj::StringPtr name) {
    auto at = children.find(std::string(name.begin(), name.size()));
    KJ_REQUIRE(at == children.end() || !at->second->busy(), "durable test facet is busy");
  }

  std::shared_ptr<DurableTreeContext> tree;
  uint facet;
  uint depth;
  std::map<std::string, kj::Rc<LocalFacet>> children;
};

kj::Own<void> DurableAlarmReporter::beginGuardedClear() {
  return actor.beginGuardedClear();
}

void DurableAlarmReporter::guardedClearConfirmed() {
  actor.guardedClearConfirmed();
}

bool LocalFacet::busy(bool includeBackground) {
  if (running != 0) return true;
  KJ_IF_SOME(opened, actor) {
    KJ_IF_SOME(context, opened.value->getIoContext()) {
      if (includeBackground && context.hasCurrentIncomingRequest()) return true;
    }
    return opened.hooks->busy(includeBackground);
  }
  return false;
}

bool LocalFacet::hasOrdinaryWebSocket() {
  if (stopped) return false;
  KJ_IF_SOME(opened, actor) {
    KJ_IF_SOME(manager, opened.value->getHibernationManager()) {
      if (tree->nodeSockets) {
        if (kj::downcast<LegacyHibernationManagerImpl>(*manager).hasLocalSockets()) return true;
      } else if (manager->getWebSocketCount() != 0) {
        return true;
      }
    }
    return opened.value->getNonHibernatableWebSocketCount()->count > 0 ||
        opened.hooks->hasOrdinaryWebSocket();
  }
  return false;
}

void LocalFacet::stop(const kj::Exception &reason) {
  const auto wasStopped = std::exchange(stopped, true);
  KJ_IF_SOME(opened, actor) {
    opened.hooks->stop(reason);
    if (!wasStopped) opened.value->abort(reason.clone());
    if (!busy()) {
      opened.value->shutdown(0);
      actor = kj::none;
    }
  }
  // A handle in JavaScript lives until its garbage is collected. Without an actor it takes no
  // place, or a facet that fails to start again and again uses up all of its object's.
  if (actor == kj::none) reservation = nullptr;
}

kj::Own<WorkerInterface> LocalFacet::startRequest(IoChannelFactory::SubrequestMetadata) {
  KJ_REQUIRE(!stopped, "durable test facet is closed");
  auto &channels =
      KJ_ASSERT_NONNULL(dynamic_cast<Channels *>(&IoContext::current().getIoChannelFactory()));
  KJ_REQUIRE(tree->slot.lock() == channels.slot, "facet request must stay on the original home");
  return newPromisedWorkerInterface(
      open(kj::str(channels.document.original), kj::heap<Invocation>(*this),
          channels.budgetLifetime.lock(), channels.beginChild()));
}

kj::Promise<void> LocalFacet::initialize(kj::String descriptor) {
  auto slot = tree->slot.lock();
  KJ_REQUIRE(slot != nullptr, "durable test facet lost its isolate copy");
  // The startup callback is only used once. Its IoContext reentry handle counts as pending I/O.
  auto startFacet = kj::mv(getStartInfo);
  Worker::Actor::Id id;
  Frankenvalue props;
  PropsMessage saveStart;
  if (auto saved = tree->facetStarts.find(facet); saved != tree->facetStarts.end()) {
    const auto start = saved->second->getRoot<threaded::rpc::ThreadedSocketFacet>().asReader();
    KJ_REQUIRE(start.getParent() == parentFacet && start.getName() == name,
        "the restored WebSocket facet no longer matches its storage index");
    className = kj::str(start.getClassName());
    if (start.getNamespaceId().size() == 0) {
      id = kj::str(start.getActorId());
    } else {
      kj::Maybe<kj::String> actorName;
      if (start.getHasActorName()) actorName = kj::str(start.getActorName());
      id = kj::Own<ActorIdFactory::ActorId>(kj::heap<ObjectIdFactory::Id>(
          kj::str(start.getNamespaceId()), kj::str(start.getActorId()), kj::mv(actorName)));
    }
    auto channels = kj::rc<Channels>(tree->state, tree->server, slot, descriptor);
    props = readFacetProps(start.getProps(), [&](uint channel, kj::Maybe<kj::String> object,
                              kj::Maybe<Frankenvalue> props, kj::Maybe<kj::String> actorName) {
      return kj::rc<Channels::Bound>(channels.addRef(), channel, kj::mv(object), kj::mv(props),
          kj::mv(actorName)).toOwn();
    });
  } else {
    auto info = co_await startFacet();
    co_await info.ensureAllResolved();
    auto *binding = dynamic_cast<LocalActorClass *>(info.actorClass.get());
    KJ_REQUIRE(!stopped && binding != nullptr && slot == binding->slot.lock(),
        "durable test facets require a class in the original isolate copy");
    className = kj::str(binding->name);
    id = kj::mv(info.id);
    props = binding->props.clone();
    constexpr size_t MAX_BYTES = threaded::rpc::THREADED_SOCKET_FACET_MAX_WORDS * sizeof(capnp::word);
    size_t identityBytes = name.size() + className.size();
    KJ_SWITCH_ONEOF(id) {
      KJ_CASE_ONEOF(string, kj::String) {
        identityBytes += string.size();
      }
      KJ_CASE_ONEOF(global, kj::Own<ActorIdFactory::ActorId>) {
        auto &object = kj::downcast<ObjectIdFactory::Id>(*global);
        identityBytes += object.space.size() + object.id.size();
        KJ_IF_SOME(value, object.name) { identityBytes += value.size(); }
      }
    }
    if (tree->nodeSockets && identityBytes <= MAX_BYTES) {
      saveStart = kj::heap<capnp::MallocMessageBuilder>();
      auto start = saveStart->initRoot<threaded::rpc::ThreadedSocketFacet>();
      start.setId(facet);
      start.setParent(parentFacet);
      start.setName(name);
      start.setClassName(className);
      KJ_SWITCH_ONEOF(id) {
        KJ_CASE_ONEOF(string, kj::String) {
          start.setActorId(string);
        }
        KJ_CASE_ONEOF(global, kj::Own<ActorIdFactory::ActorId>) {
          auto &object = kj::downcast<ObjectIdFactory::Id>(*global);
          start.setNamespaceId(object.space);
          start.setActorId(object.id);
          KJ_IF_SOME(value, object.name) {
            start.setHasActorName(true);
            start.setActorName(value);
          }
        }
      }
      auto remaining = MAX_BYTES - identityBytes;
      auto describe = [&](Frankenvalue::CapTableEntry& cap) -> kj::Maybe<FacetPropChannel> {
        auto* bound = dynamic_cast<Channels::Bound*>(&cap);
        if (bound == nullptr || bound->owner->slot != slot) return kj::none;
        return FacetPropChannel{bound->channel, bound->object.map([](auto& id) { return id.asPtr(); }),
          bound->props.map([](auto& props) -> Frankenvalue& { return props; }),
          bound->actorName.map([](auto& name) { return name.asPtr(); })};
      };
      if (!writeFacetProps(props, start.initProps(), remaining, describe) ||
          start.asReader().totalSize().wordCount > threaded::rpc::THREADED_SOCKET_FACET_MAX_WORDS) {
        saveStart = nullptr;
      }
    }
  }
  kj::Maybe<server::ThreadedWalLog::PreparedOpen> prepared;
  if (tree->state.wal) {
    auto wal = tree->storage().walImage(tree->uniqueKey, tree->storageId, facet);
    prepared = co_await prepareDurableWal(*tree->server.durableLog, kj::mv(wal), tree->tree, facet);
    KJ_REQUIRE(!stopped, "durable facet closed during WAL preparation");
  }
  // A startup can outlive its request while awaiting the WAL reservation.
  tree->requireFacetStart(parentFacet);
  actor = makeDurableActor(tree, *KJ_REQUIRE_NONNULL(slot->worker), kj::mv(id), className,
      kj::mv(props), facet, depth, reservation, parentFacet, name, kj::mv(prepared));
  // As for the root. Whatever broke this actor, a call after that would only get its old failure.
  broken = KJ_ASSERT_NONNULL(actor).value->onBroken().catch_([this](kj::Exception&& error) {
    stop(error);
  }).eagerlyEvaluate(nullptr);
  if (tree->state.wal) co_await tree->state.wal->waitForOpen(
      tree->shippers.at(facet)->getOpenId(), tree->state.io.provider->getTimer());
  KJ_REQUIRE(!stopped, "durable facet closed during startup");
  if (saveStart.get() != nullptr) tree->facetStarts.emplace(facet, kj::mv(saveStart));
  tree->installSocketManager(*KJ_ASSERT_NONNULL(actor).value, facet);
}

kj::Promise<void> LocalFacet::ensureStarted(kj::StringPtr descriptor) {
  // A previously returned handle bypasses getLocalFacet().
  tree->requireFacetStart(parentFacet);
  if (actor == kj::none && starting == kj::none) {
    // Kept, one refusal would answer every later call for as long as the object stays loaded.
    // Stopped, the next get() of this name starts the facet again.
    starting = initialize(kj::str(descriptor)).catch_([this](kj::Exception&& error) {
      stop(error);
      kj::throwFatalException(kj::mv(error));
    }).fork();
  }
  KJ_IF_SOME(load, starting) {
    co_await load.addBranch();
  }
  KJ_REQUIRE(!stopped, "durable test facet is closed");
}

kj::Promise<kj::Rc<LocalFacet>> LocalFacet::openSocketFacet(uint id, kj::StringPtr descriptor) {
  Invocation invocation(*this);
  co_await ensureStarted(descriptor);
  co_return co_await KJ_ASSERT_NONNULL(actor).hooks->getSocketFacet(id, descriptor);
}

kj::Promise<std::pair<kj::Own<WorkerInterface>, kj::Own<Worker::Actor>>> LocalFacet::openSocket(
    kj::String descriptor, BudgetLifetime budgetLifetime, uint64_t nodeOwner) {
  auto entry = co_await open(
      kj::mv(descriptor), kj::heap<Invocation>(*this), kj::mv(budgetLifetime), nodeOwner);
  co_return std::make_pair(kj::mv(entry), kj::addRef(*KJ_ASSERT_NONNULL(actor).value));
}

kj::Promise<kj::Own<WorkerInterface>> LocalFacet::open(
    kj::String descriptor, kj::Own<Invocation> invocation, BudgetLifetime budgetLifetime,
    uint64_t nodeOwner) {
  co_await ensureStarted(descriptor);
  auto slot = tree->slot.lock();
  KJ_REQUIRE(slot != nullptr, "durable test facet lost its isolate copy");
  JsonDoc input(descriptor);
  auto prepared = prepareInvocation(tree->state, tree->state.tasks, tree->server, std::move(slot), input.get(),
      descriptor, kj::mv(budgetLifetime), Frankenvalue(), nullptr, nullptr, nodeOwner,
      kj::refcounted<RequestObserver>(),
      kj::addRef(*KJ_ASSERT_NONNULL(actor).value), className.asPtr());
  co_return kj::mv(prepared.entry).attach(kj::mv(invocation));
}

DurableActorHandle makeDurableActor(const std::shared_ptr<DurableTreeContext> &tree,
    Worker &worker,
    Worker::Actor::Id id,
    kj::StringPtr className,
    Frankenvalue props,
    uint facet,
    uint depth,
    std::shared_ptr<DurableFacetReservation> reservation,
    uint parentFacet,
    kj::StringPtr facetName,
    kj::Maybe<server::ThreadedWalLog::PreparedOpen> prepared,
    bool platformDatabase,
    uint64_t sqlWalFrameLimitBytes) {
  auto hooks = kj::refcounted<DurableActorHooks>(tree, facet, depth);
  auto *borrowedHooks = hooks.get();
  auto observer = kj::refcounted<DurableActorObserver>(tree, facet);
  auto *borrowedObserver = observer.get();
  if (reservation) observer = kj::mv(observer).attachToThisReference(std::move(reservation));
  auto rootId = threaded::alarmRootId(id, facet);
  auto makeCache = [tree, facet, parentFacet, rootId, name = kj::str(facetName),
                       prepared = kj::mv(prepared), borrowedHooks, platformDatabase,
                       sqlWalFrameLimitBytes](const ActorCache::SharedLru &, OutputGate &gate,
                       ActorCache::Hooks &,
                       SqliteObserver &observer) -> kj::Maybe<kj::Own<ActorCacheInterface>> {
    const auto localOpenStartedNs = tree->state.wal ? nowNs() : 0;
    const bool budgeted = !platformDatabase || sqlWalFrameLimitBytes != 0;
    const auto memoryLimit = budgeted
        ? boundedDurableSetting(platformDatabase ? "COWORKERD_DO_TEST_SQL_MEMORY_BYTES"
                                                 : "COWORKERD_DO_TEST_OBJECT_SQL_MEMORY_BYTES",
              SqliteDatabase::PLATFORM_SQL_HEAP_LIMIT_BYTES,
              SqliteDatabase::PLATFORM_SQL_HEAP_LIMIT_BYTES)
        : kj::maxValue;
    std::shared_ptr<SqliteProcessMemoryBudget> sqliteProcessBudget;
    if (budgeted) {
      auto slot = tree->slot.lock();
      KJ_REQUIRE(slot != nullptr, "durable storage opened without its isolate reservation");
      sqliteProcessBudget = slot->reservation;
    }
    KJ_ASSERT(tree->server.durableLog.get() == nullptr || prepared != kj::none,
        "persistent SQLite open without WAL preparation");
    kj::Own<SqliteDatabase> database;
    kj::Own<server::DurableLogShipper> shipper;
    if (tree->state.wal) {
      try {
        auto bound = KJ_REQUIRE_NONNULL(prepared).open(tree->storage(), tree->uniqueKey,
            {.objectName = kj::str(tree->objectName),
              .storageId = kj::str(tree->storageId),
              .facetId = facet,
              .parentFacetId = parentFacet,
              .facetName = kj::str(name)},
            observer, tree->state.io.provider->getTimer(), *tree->state.wal, localOpenStartedNs,
            sqlWalFrameLimitBytes, memoryLimit, std::move(sqliteProcessBudget));
        database = kj::mv(bound.database);
        shipper = kj::mv(bound.shipper);
      } catch (const kj::Exception &error) {
        kj::throwRecoverableException(tagWalOpenError(error.clone()));
      }
    } else {
      KJ_REQUIRE(tree->server.durableLog.get() == nullptr, "persistent SQLite requires a live WAL binding");
      database = tree->storage().open(tree->uniqueKey, tree->storageId, observer, facet,
          sqlWalFrameLimitBytes, memoryLimit, std::move(sqliteProcessBudget));
    }
    if (!platformDatabase) {
      KJ_REQUIRE(tree->sqliteConnections.emplace(facet, database.get()).second,
          "durable SQLite connection is already registered");
      tree->server.objectSqliteConnections.fetch_add(1);
      database = kj::mv(database).attach(kj::defer([tree, facet] {
        tree->sqliteConnections.erase(facet);
        tree->server.objectSqliteConnections.fetch_sub(1);
      }));
    }
    if (tree->state.wal) {
      auto* current = shipper.get();
      KJ_REQUIRE(tree->shippers.emplace(facet, current).second, "durable facet is already open");
      shipper = kj::mv(shipper).attach(kj::defer([tree, facet] { tree->shippers.erase(facet); }));
      auto alarms = kj::heap<DurableAlarmReporter>(*current, facet, *borrowedHooks, rootId);
      if (facet == 0) current->reportAlarm(server::readDurableAlarm(*database));
      auto& alarmHooks = *alarms;
      return kj::heap<ActorSqlite>(kj::mv(database), gate,
          [shipper = kj::mv(shipper), &server = tree->server](SpanParent) mutable {
        auto confirmation = shipper->onCommit();
        server.durablePendingCommits.fetch_add(1);
        return confirmation.attach(kj::defer([&server] { server.durablePendingCommits.fetch_sub(1); }));
      }, alarmHooks)
          .attach(kj::mv(alarms));
    }
    return kj::heap<ActorSqlite>(kj::mv(database), gate,
        [state = &tree->state, server = &tree->server](SpanParent) -> kj::Promise<void> {
      if (server->durableCommitDelayMs == 0) co_return;
      server->durablePendingCommits.fetch_add(1);
      KJ_DEFER(server->durablePendingCommits.fetch_sub(1));
      co_await state->io.provider->getTimer().atTime(threaded::deadlineAfter(server->durableCommitDelayMs * kj::MILLISECONDS));
    });
  };
  auto makeStorage = [](jsg::Lock &js, const Worker::Api &, ActorCacheInterface &cache) {
    return js.alloc<api::DurableObjectStorage>(js, IoContext::current().addObject(cache), true);
  };
  auto actor = kj::refcounted<Worker::Actor>(worker, kj::none, kj::mv(id), true, kj::mv(makeCache),
      className, kj::mv(props), kj::mv(makeStorage), kj::mv(hooks), tree->state.timer,
      kj::mv(observer), kj::none, kj::none, kj::none, jsg::Dict<kj::String>{}, *borrowedHooks,
      kj::none, kj::none, kj::heap<DurablePendingOperations>(tree->idle));
  if (platformDatabase && tree->server.durableLog) {
    // The output gate locks on the first write. Let both the SQL work and
    // the subsequent WAL confirmation use their separate time windows.
    actor->setOutputGateTimeout(
        DATABASE_SQL_WALL_LIMIT + tree->server.durableLog->confirmationTimeout() + kj::SECONDS);
  }
  borrowedObserver->bind(*actor);
  return {kj::mv(actor), borrowedHooks};
}

std::shared_ptr<ThreadState::WalPreparation> prepareRootWal(
    ThreadedServer &server, ThreadState &state, const DurableRoute &route, uint64_t tree) {
  auto& slot = state.preparingWal[tree];
  auto preparation = slot.lock();
  if (!preparation) {
    auto wal = server.durableStorage->walImage(route.uniqueKey.c_str(), route.storageId.c_str(), 0);
    preparation = std::make_shared<ThreadState::WalPreparation>(
        prepareDurableWal(*server.durableLog, kj::mv(wal), tree, 0));
    slot = preparation;
  }
  return preparation;
}

// A resident hint names the loaded Worker, never a particular actor or a
// grant. Each event still checks the complete route, selection and admission.
// Only ordinary tenant events may omit the compile-time environment.
uint64_t residentTenantObject(const ThreadState& state, Json::Reader input, const DurableRoute& route) {
  const auto& slot = state.durableSlot;
  if (!slot || slot->worker == kj::none || slot->planRevision != route.open.definition ||
      slot->workerId != str(input, "workerId") || slot->versionId != str(input, "versionId") ||
      flag(input, "trial") || field(input, "durableAlarm").isObject() ||
      field(input, "durableSocket").isObject() || field(input, "sqlDeadlineMonotonicNs").isString() ||
      route.open.definition.starts_with(PLATFORM_DATABASE_COPY_PREFIX)) return 0;
  auto plan = field(input, "rootPlan");
  return text(plan, "kind") == "tenant" && str(plan, "versionFingerprint") == slot->planRevision
      ? slot->instance : 0;
}

void validateDurableDescriptor(Json::Reader input, const DurableRoute& route) {
  auto selection = field(input, "rootSelection");
  auto plan = field(input, "rootPlan");
  const auto kind = text(plan, "kind");
  const bool routeMatches = readDurableRoute(field(input, "durableTestRoute")) == route &&
      flag(selection, "dispatchChecked") &&
      str(selection, "namespaceId") == route.key.namespaceId &&
      str(selection, "objectId") == route.key.objectId &&
      durableNumber(selection, "dataEpoch") == route.open.dataEpoch &&
      (kind == "tenant" || (kind == "platformDurable" &&
          platformDurablePlan(input, plan, selection, route))) &&
      str(plan, "versionFingerprint") == route.open.definition &&
      route.uniqueKey == "coworkerd-do-root-v1-" + route.key.namespaceId;
  if (!routeMatches) {
    kj::throwRecoverableException(durableOpenRefusal(
        KJ_EXCEPTION(FAILED, "durable routing descriptor mismatch"), OpenRefusal::INVALID_DURABLE_ROUTE));
  }
}

kj::Promise<rpc::EventDispatcher::Client> prepareDurableAttempt(
    ThreadedServer& server, ThreadState& state, kj::TaskSet& background,
    DurableRoute route, server::DurableAdmission::Ticket ticket, std::shared_ptr<DurableAttemptScope> scope,
    kj::Own<JsonDoc> document, Frankenvalue props, BudgetLifetime budgetLifetime, kj::Maybe<int> legacySqlFd,
    std::shared_ptr<ExecutionStart> execution = {}) {
  if ((server.durableLog && !server.durableLog->ready()) || refuseDurableWalOpenForTest()) {
    kj::throwRecoverableException(durableOpenRefusal(
        KJ_EXCEPTION(OVERLOADED, "durable WAL channel unavailable"), OpenRefusal::WAL_UNAVAILABLE));
  }
  // The native session already decoded this document to authorize the home.
  // Own that same snapshot across admission waits. A separately shared cold
  // load still takes its own input because it can outlive this attempt.
  auto& descriptor = document->original;
  auto input = document->get();
  validateDurableDescriptor(input, route);
  auto plan = field(input, "rootPlan");
  const auto kind = text(plan, "kind");
  const bool platformDatabase = kind == "platformDurable" && productPlatformPlan(plan) &&
      route.open.className == "SqlDatabase";
  const auto sqlWalFrameLimitBytes = platformDatabase && server.durableLog
      ? durableNumber(input, "sqlWalFrameLimitBytes") : 0;
  KJ_REQUIRE(!platformDatabase || !server.durableLog || sqlWalFrameLimitBytes > 0,
      "missing SQL WAL frame limit");
  std::shared_ptr<SqlExecutionBudget> sqlDeadline;
  kj::Maybe<kj::TimePoint> sqlExpires;
  if (field(input, "sqlDeadlineMonotonicNs").isString()) {
    KJ_REQUIRE(platformDatabase && !field(input, "durableAlarm").isObject(),
        "SQL deadline requires a platform database query");
    constexpr uint64_t SQL_LIMIT_NS = DATABASE_SQL_WALL_LIMIT / kj::NANOSECONDS;
    const auto expires = durableNumber(input, "sqlDeadlineMonotonicNs");
    const auto now = nowNs();
    KJ_REQUIRE(expires <= now + SQL_LIMIT_NS, "invalid SQL deadline");
    sqlExpires = kj::systemPreciseMonotonicClock().now() + (expires > now ? expires - now : 0) * kj::NANOSECONDS;
    sqlDeadline = std::make_shared<SqlExecutionBudget>(SQL_LIMIT_NS,
        [expires, weak = std::weak_ptr(scope),
            legacySocket = legacySqlFd.map([](int fd) { return LegacyDurableSqlSocket{fd}; })]() mutable noexcept {
      const auto now = nowNs();
      const auto attempt = weak.lock();
      if (!attempt || attempt->ended ||
          (attempt->sqlCancellation && attempt->sqlCancellation->load(std::memory_order_acquire)))
        return SqlExecutionBudget::Cause::DISCONNECTED;
      KJ_IF_SOME(socket, legacySocket) {
        if (socket.disconnected(now)) return SqlExecutionBudget::Cause::DISCONNECTED;
      }
      if (now >= expires) return SqlExecutionBudget::Cause::WALL;
      return SqlExecutionBudget::Cause::NONE;
    });
  }
  auto checkSqlDeadline = [&]() {
    if (sqlDeadline && sqlDeadline->checkDeadline()) {
      if (sqlDeadline->getCause() == SqlExecutionBudget::Cause::DISCONNECTED)
        kj::throwRecoverableException(KJ_EXCEPTION(DISCONNECTED, "SQL client disconnected before execution"));
      kj::throwRecoverableException(jsg::tagCoworkerdRpcError(
          KJ_EXCEPTION(OVERLOADED, sqlDeadline->describe()), "SQL_LIMIT_EXCEEDED"));
    }
  };
  checkSqlDeadline();
  auto admission = server.admitDurableEvent(state, route, ticket, platformDatabase);
  KJ_IF_SOME(expires, sqlExpires) {
    admission = admission.exclusiveJoin(state.io.provider->getTimer().atTime(expires).then([] {
      kj::throwRecoverableException(jsg::tagCoworkerdRpcError(
          KJ_EXCEPTION(OVERLOADED, "SQL_LIMIT_EXCEEDED: wall limit 30000ms exceeded"), "SQL_LIMIT_EXCEEDED"));
    }));
  }
  co_await admission;
  checkSqlDeadline();
  std::shared_ptr<Slot> slot;
  if (execution && execution->residentInstance != 0) {
    // Admission can suspend for recovery. Recheck at the point of use and
    // acquire the same copy without yielding. A reference is never an input
    // to the cold loader. No actor, WAL or dispatcher has been opened here.
    if (execution->residentInstance != residentTenantObject(state, input, route)) {
      kj::throwRecoverableException(durableOpenRefusal(
          KJ_EXCEPTION(FAILED, "durable environment no longer resident"), OpenRefusal::FENCED));
    }
    slot = state.durableSlot;
  } else {
    slot = co_await server.getDurableWorker(state, descriptor, route.open.definition);
  }
  auto requireLiveCopy = [&] {
    // Actor teardown runs on the next maintenance turn. Fence a new open as
    // soon as this copy reaches its own memory limit.
    if (slot->limits->memoryState->load() == LimitCause::MEMORY) {
      kj::throwRecoverableException(durableOpenRefusal(
          KJ_EXCEPTION(OVERLOADED, "durable copy awaiting memory reset"), OpenRefusal::UNAVAILABLE));
    }
  };
  requireLiveCopy();
  if (!slot->actorClasses.contains(route.open.className)) {
    kj::throwRecoverableException(durableOpenRefusal(
        KJ_EXCEPTION(FAILED, "durable class missing from pinned Worker"), OpenRefusal::LOAD_EVALUATION_FAILED));
  }
  // Confirm the event's copy credit before opening a new actor or its SQLite
  // connection. A trusted refusal here can still prove the event did not run.
  auto found = state.durableRoots.find(ticket.tree);
  auto preparation = server.prepareSlot(slot, found != state.durableRoots.end());
  // Keep sharing the preparation until a home publishes the root. There can
  // be new arrivals between the scanner's completion and opening SQLite.
  std::shared_ptr<ThreadState::WalPreparation> walPreparation;
  KJ_DEFER(if (walPreparation.use_count() == 1) state.preparingWal.erase(ticket.tree));
  kj::Maybe<server::ThreadedWalLog::PreparedOpen> prepared;
  if (found == state.durableRoots.end() && state.wal) {
    walPreparation = prepareRootWal(server, state, route, ticket.tree);
    prepared = co_await walPreparation->ready.addBranch();
    found = state.durableRoots.find(ticket.tree);
  }
  if (found == state.durableRoots.end()) {
    requireLiveCopy();
    auto actorId = ObjectIdFactory(kj::StringPtr(route.key.namespaceId.c_str()))
                       .idFromString(kj::str(route.key.objectId.c_str()));
    // Only the call that opens this root chooses the instance name. Subsequent
    // events reuse the same ID even when addressed through a different API.
    auto& instanceId = kj::downcast<ObjectIdFactory::Id>(*actorId);
    auto supplied = field(field(input, "durableObject"), "actorName");
    if (supplied.isString()) instanceId.restoreName(supplied.getString());
    const auto jitter = std::hash<std::string>{}(route.key.objectId) % 71;
    auto idle = std::make_shared<server::DurableIdleLifecycle>(
        durableIdleNow(), std::chrono::seconds(70 + jitter));
    auto tree = std::make_shared<DurableTreeContext>(DurableTreeContext{
      state,
      server,
      slot,
      ticket.tree,
      kj::str(route.uniqueKey.c_str()),
      kj::str(route.storageId.c_str()),
      kj::str(route.key.namespaceId.c_str(), "/", route.key.objectId.c_str(), "/",
          route.open.dataEpoch),
      {},
      idle,
    });
    auto actor = makeDurableActor(tree, *KJ_REQUIRE_NONNULL(slot->worker),
        Worker::Actor::Id(kj::mv(actorId)), route.open.className.c_str(), Frankenvalue(), 0, 0,
        nullptr, 0, ""_kj, kj::mv(prepared), platformDatabase, sqlWalFrameLimitBytes);
    // SQLite is now open, but the root has not been published or constructed in JS.
    if (field(input, "durableAlarm").isObject()) {
      auto& storage = kj::downcast<ActorSqlite>(KJ_REQUIRE_NONNULL(actor.value->getPersistent()));
      auto stored = storage.getStoredAlarmName();
      instanceId.restoreName(stored.map([](auto& name) { return name.asPtr(); }));
    }
    found = state.durableRoots
                .emplace(ticket.tree,
                    ThreadState::DurableRoot{
                      .actor = kj::mv(actor.value),
                      .instanceId = &instanceId,
                      .tree = tree,
                      .hooks = actor.hooks,
                      .idle = std::move(idle),
                      .facetsBusy =
                          [hooks = actor.hooks](
                              bool includeBackground) { return hooks->busy(includeBackground); },
                      .facetHasOrdinaryWebSocket =
                          [hooks = actor.hooks] { return hooks->hasOrdinaryWebSocket(); },
                      .stopFacets =
                          [hooks = actor.hooks](const kj::Exception *reason) {
      if (reason == nullptr)
        hooks->stop();
      else
        hooks->stop(*reason);
    },
                      .rootOpenId = [tree]() -> uint64_t {
      const auto root = tree->shippers.find(0);
      return root == tree->shippers.end() ? 0 : root->second->getOpenId();
    },
                      .notifyReset =
                          [tree](kj::StringPtr code) {
      const auto root = tree->shippers.find(0);
      if (root != tree->shippers.end()) root->second->reportActorReset(code);
    },
                    })
                .first;
    server.publishDurableRoot(state.durableHome, ticket.tree);
    slot->hasHostedDurableRoot = true;
    found->second.broken = found->second.actor->onBroken()
                               .then([]() {}, [tree](kj::Exception &&error) {
      const auto at = tree->state.durableRoots.find(tree->tree);
      if (at != tree->state.durableRoots.end() && !at->second.idleClosing) {
        tree->server.beginDurableReset(tree->state, tree->tree, error);
      }
    }).eagerlyEvaluate(nullptr);
  }
  if (state.wal) {
    co_await state.wal->waitForOpen(found->second.rootOpenId(), state.io.provider->getTimer());
    found = state.durableRoots.find(ticket.tree);
  }
  if (found == state.durableRoots.end() || found->second.resetting || found->second.closeRequested) {
    kj::throwRecoverableException(jsg::tagCoworkerdRpcError(
        KJ_EXCEPTION(OVERLOADED, "durable object reset is still draining"), "DO_UNAVAILABLE"));
  }
  if (state.wal) {
    auto& root = found->second;
    if (!root.nodeSockets) {
      auto sockets = std::make_shared<DurableNodeSockets>(state, kj::str(server.bindingAddresses.forOwner(0)),
          route, root.rootOpenId(), root.idle);
      root.tree->nodeSockets = sockets;
      root.parkSockets = [tree = root.tree, id = root.instanceId] {
        return tree->parkSockets(id->getName().map([](auto name) { return kj::str(name); }));
      };
      root.hasLocalSockets = [tree = root.tree] {
        auto manager = tree->socketManagers.find(0);
        return manager != tree->socketManagers.end() && manager->second.manager->hasLocalSockets();
      };
      root.nodeSockets = std::move(sockets);
      root.socketsRestored = !flag(input, "hasNodeSockets");
      if (root.socketsRestored) root.tree->installSocketManager(*root.actor, 0);
    }
    if (!root.socketsRestored && !root.adopting) {
      const auto tree = ticket.tree;
      root.adopting = std::make_shared<ThreadState::SocketAdoption>(
          root.nodeSockets->adopt()
              .then([&state = state, &server = server, tree](
                        kj::Maybe<DurableSocketAdoption> restored) {
        auto current = state.durableRoots.find(tree);
        KJ_REQUIRE(
            current != state.durableRoots.end(), "the Durable Object WebSocket home has ended");
        KJ_IF_SOME(response, restored) {
          if (response.getSockets().size() != 0) {
            // The parked instance takes precedence over the request that woke it.
            kj::Maybe<kj::StringPtr> name;
            if (response.hasRootName()) name = response.getRootName();
            current->second.instanceId->restoreName(name);
          }
          current->second.tree->restoreSockets(kj::mv(response));
          current->second.tree->installSocketManager(*current->second.actor, 0);
          current->second.socketsRestored = true;
        } else {
          auto reason =
              KJ_EXCEPTION(DISCONNECTED, "Durable Object could not confirm WebSocket adoption.");
          server.beginDurableReset(state, tree, reason);
          current->second.actor->abort(kj::mv(reason));
          KJ_FAIL_REQUIRE("the node could not confirm WebSocket adoption");
        }
      }).attach(std::shared_ptr(root.nodeSockets)));
      // A client can drop the first event while the node is adopting. Let the
      // home finish the handoff and settle the admission fence anyway.
      auto adopting = root.adopting;
      state.tasks.add(adopting->ready.addBranch()
                          .catch_([](kj::Exception &&error) {
        reportDurableFailureForTest("WebSocket adoption", error);
      }).then([&state = state, tree, adopting] {
        auto current = state.durableRoots.find(tree);
        if (current != state.durableRoots.end() && current->second.adopting == adopting)
          current->second.adopting.reset();
      }));
    }
    if (auto adopting = root.adopting) {
      try {
        co_await adopting->ready.addBranch();
      } catch (const kj::Exception &) {
        kj::throwRecoverableException(jsg::tagCoworkerdRpcError(
            KJ_EXCEPTION(OVERLOADED, "the node could not restore the durable object's WebSockets"),
            "DO_UNAVAILABLE"));
      }
      found = state.durableRoots.find(ticket.tree);
      if (found == state.durableRoots.end() || found->second.resetting ||
          found->second.closeRequested) {
        kj::throwRecoverableException(jsg::tagCoworkerdRpcError(
            KJ_EXCEPTION(OVERLOADED, "durable object reset is still draining"), "DO_UNAVAILABLE"));
      }
    }
  }
  // The copy can fail while awaiting WAL or socket adoption. A published
  // root stays owned by this copy and the memory reset clears it.
  requireLiveCopy();
  auto &root = found->second;
  kj::Own<WorkerInterface> entry;
  kj::Maybe<DurableAlarmEvent> alarm;
  auto alarmDescriptor = field(input, "durableAlarm");
  if (alarmDescriptor.isObject()) {
    KJ_REQUIRE(state.wal.get() != nullptr, "persistent storage is required for an alarm");
    const auto time = durableNumber(alarmDescriptor, "scheduledTime");
    const auto retries = durableNumber(alarmDescriptor, "retryCount");
    KJ_REQUIRE(time > 0 && time <= INT64_MAX / 1000000 && retries <= 6,
        "invalid durable alarm descriptor");
    alarm = DurableAlarmEvent{kj::addRef(*found->second.actor),
      kj::UNIX_EPOCH + static_cast<int64_t>(time) * kj::MILLISECONDS,
      static_cast<uint32_t>(retries), flag(alarmDescriptor, "clear"),
      execution ? std::optional(durableNumber(field(input, "durableTestRoute"), "expiresMonotonicNs"))
                : std::nullopt};
  }
  kj::Maybe<DurableSocketEvent> socketEvent;
  auto socketDescriptor = field(input, "durableSocket");
  if (socketDescriptor.isObject()) {
    KJ_REQUIRE(state.wal.get() != nullptr, "persistent storage is required for a socket event");
    const auto facetId = durableNumber(socketDescriptor, "facet");
    KJ_REQUIRE(facetId <= UINT16_MAX, "invalid socket facet");
    auto socketActor = kj::addRef(*root.actor);
    if (facetId != 0) {
      auto facet = co_await root.hooks->getSocketFacet(facetId, descriptor);
      auto opened = co_await facet->openSocket(kj::str(descriptor), kj::mv(budgetLifetime),
          execution ? execution->nodeOwner : 0);
      entry = kj::mv(opened.first);
      socketActor = kj::mv(opened.second);
    }
    socketEvent = readDurableSocketEvent(socketDescriptor, kj::mv(socketActor));
  }
  if (entry.get() == nullptr) {
    checkSqlDeadline();
    entry = prepareInvocation(state, background, server, slot, input, descriptor, kj::mv(budgetLifetime), kj::mv(props), std::move(preparation),
        nullptr, execution ? execution->nodeOwner : 0, kj::refcounted<RequestObserver>(),
        kj::addRef(*root.actor), kj::none, std::move(sqlDeadline))
                .entry;
  }
  auto identity = invocationIdentity(*slot, input);
  kj::Maybe<DurableSocketStart> socket;
  if (state.wal) {
    socket = DurableSocketStart{
      [server = &server, state = &state, ticket = ticket, scope = scope] {
      server->markDurableSocket(*state, ticket, scope);
    },
      found->second.idle,
      kj::str(route.invocation.c_str()),
      *state.headers,
      root.tree,
    };
  }
  kj::Maybe<DurableResponseMark> markResponse;
  // Database homes have their own retirement eligibility and reservation handoff.
  if (!platformDatabase && alarm == kj::none && socketEvent == kj::none) {
    markResponse = DurableResponseMark(
        [&server = server, &state = state, ticket = ticket, execution](auto completed) {
      return server.markDurableResponse(state, ticket, completed, execution.get());
    });
  }
  // Publish only the copy used by this successful preparation. An older
  // node ignores this optional hint and continues sending full definitions.
  if (execution) {
    execution->residentInstance = state.durableSlot == slot ? residentTenantObject(state, input, route) : 0;
  }
  co_return rpc::EventDispatcher::Client(kj::heap<ChannelDispatcher>(state, kj::mv(entry),
      std::move(slot), kj::mv(identity), kj::mv(alarm), kj::mv(socket), kj::mv(socketEvent),
      kj::mv(markResponse), std::move(execution)));
}

kj::Promise<rpc::EventDispatcher::Client> DurableBootstrap::prepare(
    kj::String descriptor, Frankenvalue props, BudgetLifetime budgetLifetime) {
  KJ_REQUIRE(!used, "one event per durable connection");
  used = true;
  return prepareDurableAttempt(server, state, state.tasks, std::move(route), ticket, scope,
      kj::heap<JsonDoc>(descriptor), kj::mv(props), kj::mv(budgetLifetime), socketFd);
}

// Cancellation belongs to an operation, even when several things can end it.
// Each live operation has one waiter linked to its sources. There is no
// permanent promise on an empty session or attempt. All links are owner-local.
struct ExecutionAbort {
  // A source owns no work. A consumer unlinks itself synchronously when it
  // goes away. Notification may only mark or enqueue a terminal transition.
  struct Listener {
    virtual void canceled(const kj::Exception& error) = 0;
  };
  struct Link {
    kj::ListLink<Link> link;
    ExecutionAbort* source = nullptr;
    Listener* listener = nullptr;
    void observe(const std::shared_ptr<ExecutionAbort>& next, Listener& target) {
      if (!next) return;
      KJ_ASSERT(source == nullptr);
      KJ_IF_SOME(error, next->reason) {
        target.canceled(error);
      } else {
        source = next.get();
        listener = &target;
        source->listeners.add(*this);
      }
    }
    void detach() {
      if (source == nullptr) return;
      source->listeners.remove(*this);
      source = nullptr;
    }
    ~Link() noexcept(false) { detach(); }
  };
  struct Subscription final: Listener {
    kj::PromiseFulfiller<void>& waiter;
    Link attempt, session, owner;
    Subscription(kj::PromiseFulfiller<void>& waiter, std::shared_ptr<ExecutionAbort> a,
        std::shared_ptr<ExecutionAbort> s, std::shared_ptr<ExecutionAbort> o): waiter(waiter) {
      attempt.observe(a, *this);
      session.observe(s, *this);
      owner.observe(o, *this);
    }
    void canceled(const kj::Exception& error) override {
      if (waiter.isWaiting()) waiter.reject(error.clone());
    }
  };

  static kj::Promise<void> watch(std::shared_ptr<ExecutionAbort> attempt,
      std::shared_ptr<ExecutionAbort> session = {}, std::shared_ptr<ExecutionAbort> owner = {}) {
    return kj::newAdaptedPromise<void, Subscription>(
        std::move(attempt), std::move(session), std::move(owner));
  }

  // The registry, not its listeners, owns an attempt. On this loop a
  // source and every subscriber can unlink each other synchronously. A
  // retired attempt cannot be canceled again, but the socket must keep
  // observing the live session. Source retirement is not a disconnect.
  ~ExecutionAbort() noexcept(false) {
    while (!listeners.empty()) listeners.front().detach();
  }

  void cancel(const kj::Exception& error) {
    if (reason != kj::none) return;
    reason = error.clone();
    while (!listeners.empty()) {
      auto& subscriber = listeners.front();
      subscriber.detach();
      subscriber.listener->canceled(error);
    }
  }

  bool canceled() const { return reason != kj::none; }

private:
  kj::Maybe<kj::Exception> reason;
  kj::List<Link, &Link::link> listeners;
};

// The imported token is only ever held and dropped. Nothing can call it
// through BudgetLifetime. Return it on the first cancellation, even if
// background work still holds the local reference. Like a membrane, defer
// destruction out of the notifier's stack (a local token can run user code).
class PassiveBudget final: private ExecutionAbort::Listener {
public:
  PassiveBudget(ThreadState& state, capnp::Capability::Client token,
      std::shared_ptr<ExecutionAbort> attempt, std::shared_ptr<ExecutionAbort> session)
      : state(state), token(kj::mv(token)) {
    onAttempt.observe(attempt, *this);
    onSession.observe(session, *this);
  }

private:
  void canceled(const kj::Exception&) override {
    KJ_IF_SOME(t, token) {
      if (!state.stopping) state.tasks.add(kj::evalLater([release = kj::mv(t)] {}));
      token = kj::none;
    }
  }
  ThreadState& state;
  kj::Maybe<capnp::Capability::Client> token;
  ExecutionAbort::Link onAttempt, onSession;
};

class ExecutionRevocation final: public capnp::MembranePolicy, public kj::Refcounted {
public:
  ExecutionRevocation(std::shared_ptr<ExecutionAbort> session, std::shared_ptr<ExecutionAbort> attempt)
      : session(std::move(session)), attempt(std::move(attempt)) {}
  kj::Maybe<capnp::Capability::Client> inboundCall(uint64_t, uint16_t, capnp::Capability::Client) override {
    return kj::none;
  }
  kj::Maybe<capnp::Capability::Client> outboundCall(uint64_t, uint16_t, capnp::Capability::Client) override {
    return kj::none;
  }
  kj::Own<capnp::MembranePolicy> addRef() override { return kj::addRef(*this); }
  kj::Maybe<kj::Promise<void>> onRevoked() override {
    return whenRevoked();
  }
  void observe(ExecutionAbort::Link& onAttempt, ExecutionAbort::Link& onSession,
      ExecutionAbort::Listener& endpoint) {
    onAttempt.observe(attempt, endpoint);
    onSession.observe(session, endpoint);
  }
  kj::Promise<void> whenRevoked(std::shared_ptr<ExecutionAbort> owner = {}) {
    return ExecutionAbort::watch(attempt, session, std::move(owner));
  }
  bool revoked() const { return attempt->canceled() || session->canceled(); }

private:
  std::shared_ptr<ExecutionAbort> session;
  std::shared_ptr<ExecutionAbort> attempt;
};

struct ExecutionAttemptRecord {
  explicit ExecutionAttemptRecord(kj::StringPtr invocationId): invocationId(kj::str(invocationId)) {}
  kj::String invocationId;
  std::shared_ptr<ExecutionStart> start = std::make_shared<ExecutionStart>();
  std::shared_ptr<ExecutionAbort> abort = std::make_shared<ExecutionAbort>();
};

using ExecutionAttemptRegistry = std::map<uint64_t, std::shared_ptr<ExecutionAttemptRecord>>;

// The queue address is part of the callback contract. A connected JS pair
// enqueues its drain here at termination, even if the HTTP export is long gone.
// No reference from this queue, its borrowed lease or its final accounting
// callback may keep the HTTP dispatch or cancellation registry alive.
struct ExecutionCompletion {
  explicit ExecutionCompletion(ThreadState& state): state(state), background(state.errors) {}
  ~ExecutionCompletion() noexcept(false) {
    KJ_DEFER({
      KJ_IF_SOME(finish, settle) { finish(); }
    });
    background.clear();
  }
  ThreadState& state;
  kj::TaskSet background;
  kj::Maybe<kj::Function<void()>> settle;
  kj::Maybe<threaded::rpc::NativeLeaseControl::Client> ordinaryLease;
  std::shared_ptr<void> endpointPin;
  uint64_t ordinaryBytes = 0;
};

struct ExecutionAttemptResources {
  explicit ExecutionAttemptResources(ThreadState& state): completion(kj::heap<ExecutionCompletion>(state)) {}
  ~ExecutionAttemptResources() noexcept(false) {
    KJ_DEFER(if (registry) registry->erase(sequence));
    completion = nullptr;
    if (start) start->ordinary = nullptr;
  }
  kj::Own<ExecutionCompletion> completion;
  BackgroundLifetime backgroundLifetime = BackgroundLifetime::REQUEST;
  kj::Own<ExecutionRevocation> endpointRevocation;
  std::shared_ptr<ExecutionAttemptRegistry> registry;
  std::shared_ptr<ExecutionStart> start;
  uint64_t sequence = 0;
};

uint64_t ThreadedServer::waitingOpenRecordBytes() {
  return sizeof(ExecutionAttemptRecord) + sizeof(ExecutionAttemptResources) + sizeof(ExecutionCompletion);
}

// Socket closure and the last RPC export may arrive in either order.
// Start the backstop only after both are done. During loop shutdown the
// last reference clears the queue synchronously.
class SocketDrain final: public kj::Refcounted {
public:
  explicit SocketDrain(kj::Own<ExecutionCompletion> completion): completion(kj::mv(completion)) {}
  ~SocketDrain() noexcept(false) {
    auto& state = completion->state;
    if (state.stopping) return;
    // Drop the last capability and call the settlement hook off the
    // export/endpoint destructor stack, even when no work needs draining.
    state.tasks.add(kj::evalLater([keep = kj::mv(completion)]() mutable -> kj::Promise<void> {
      if (keep->background.isEmpty()) return kj::READY_NOW;
      auto& timer = keep->state.io.provider->getTimer();
      return settleBackground(timer, keep->background).attach(kj::mv(keep));
    }));
  }

  kj::Own<ExecutionCompletion> completion;
};

class DispatchExports final: public capnp::MembranePolicy, public kj::Refcounted {
  class JsSession final: public capnp::MembranePolicy, public kj::Refcounted {
   public:
    explicit JsSession(kj::Own<capnp::MembranePolicy> owner): owner(kj::mv(owner)) {}
    kj::Maybe<capnp::Capability::Client> inboundCall(
        uint64_t, uint16_t, capnp::Capability::Client) override {
      return kj::none;
    }
    kj::Maybe<capnp::Capability::Client> outboundCall(
        uint64_t, uint16_t, capnp::Capability::Client) override {
      return kj::none;
    }
    kj::Own<capnp::MembranePolicy> addRef() override { return kj::addRef(*this); }

   private:
    kj::Own<capnp::MembranePolicy> owner;
  };

public:
  kj::Own<capnp::MembranePolicy> jsPolicy(kj::Own<void> replyCredit = {}) {
    auto owner = addRef();
    if (replyCredit.get() != nullptr) owner = kj::mv(owner).attach(kj::mv(replyCredit));
    return kj::refcounted<JsSession>(kj::mv(owner));
  }
  explicit DispatchExports(kj::Own<ExecutionAttemptResources> work): work(kj::mv(work)) {
    this->work->start->exports = this;
  }
  kj::Maybe<capnp::Capability::Client> inboundCall(
      uint64_t interfaceId, uint16_t methodId, capnp::Capability::Client target) override {
    // jsRpcSession @9 exports a target that can return capabilities created
    // by the caller's ExternalPusher. Both directions must cross the *same*
    // reversible boundary. The one-way lifetime of HTTP imports would leave
    // the caller with a proxy for its own input stream on the return trip.
    if (interfaceId == capnp::typeId<rpc::EventDispatcher>() && methodId == 9) {
      return capnp::membrane(kj::mv(target), jsPolicy());
    }
    return kj::none;
  }
  kj::Maybe<capnp::Capability::Client> outboundCall(uint64_t, uint16_t, capnp::Capability::Client) override {
    return kj::none;
  }
  kj::Own<capnp::MembranePolicy> addRef() override { return kj::addRef(*this); }
  capnp::Capability::Client importExternal(capnp::Capability::Client external) override { return external; }

  // An actor enqueues its incoming-request drain even when waitUntil is
  // empty. Give already-ready cleanup a turn, never wait for a live task.
  bool needsDrainTurn() {
    return work.get() != nullptr && work->completion.get() != nullptr &&
        !work->completion->state.stopping && !work->completion->background.isEmpty();
  }

  // Called only from the delivery continuation after destroying the real
  // handler/session. A false result leaves the usual asynchronous drain in
  // charge. A true result means both settlement and registry removal ran.
  bool finishIfIdle(const ExecutionRevocation& revocation, const std::weak_ptr<void>& budget) {
    if (work.get() == nullptr || isShared() || socket.get() != nullptr ||
        work->backgroundLifetime != BackgroundLifetime::ACTOR || !work->registry ||
        !work->start->began || work->start->canceled || work->start->holdAnsweredForTest ||
        work->start->delegated ||
        work->completion->state.stopping || work->completion->settle == kj::none ||
        !work->completion->background.isEmpty() || revocation.revoked() || !budget.expired()) {
      return false;
    }
    work->start->exports = nullptr;
    work = nullptr;
    return true;
  }

  ~DispatchExports() noexcept(false) {
    if (work.get() == nullptr) return;
    work->start->exports = nullptr;
    // After a confirmed handoff the socket has its own cancellation sources.
    // Retire this attempt now. A late HTTP cancel can only return UNKNOWN.
    if (socket.get() != nullptr) return;
    auto& state = work->completion->state;
    if (state.stopping) return;
    state.tasks.add(kj::evalLater([work = kj::mv(work)]() mutable {
      auto& completion = *work->completion;
      auto& timer = completion.state.io.provider->getTimer();
      auto settled = settleBackground(timer, completion.background,
          kj::systemPreciseMonotonicClock().now(), work->backgroundLifetime);
      if (work->start->holdAnsweredForTest)
        settled = kj::mv(settled).then([&timer] { return ThreadedServer::holdAnsweredForTest(timer); });
      return kj::mv(settled).attach(kj::mv(work));
    }));
  }

  std::shared_ptr<void>& endpointPin() { return work->completion->endpointPin; }

  using Lease = threaded::rpc::NativeLeaseControl;
  // A refused or lost receipt never hands off the HTTP owner's resources.
  kj::Promise<void> transfer(kj::Promise<void> endpoint, ResourceBudget& resources,
      size_t releasedInputBytes) {
    KJ_IF_SOME(lease, work->completion->ordinaryLease) {
      auto owner = kj::refcounted<AdoptedSocket>();
      auto offer = lease.adoptWebSocketRequest();
      offer.setOwner(kj::heap<SocketOwner>(kj::addRef(*owner)));
      bool accepted = false;
      try {
        accepted = (co_await offer.send()).getAccepted();
      } catch (const kj::Exception& error) {
        if (error.getType() != kj::Exception::Type::UNIMPLEMENTED) throw;
      }
      if (accepted) {
        // The remote owner now owns the single terminal task. Active
        // cancellation, not another parked task, schedules its teardown.
        socket = kj::refcounted<SocketDrain>(kj::mv(work->completion));
        owner->start(kj::addRef(*socket), *work->endpointRevocation, kj::mv(endpoint));
        work->endpointRevocation = nullptr;
        // The record remains charged in full on a rejected or lost receipt.
        // This is a logical reservation, independent of physical RSS.
        if (releasedInputBytes != 0) {
          auto& held = socket->completion->ordinaryBytes;
          KJ_ASSERT(held >= releasedInputBytes + sizeof(ExecutionStart));
          held -= releasedInputBytes;
          resources.change(releasedInputBytes, 0, 0, 0);
        }
        co_return;
      }
    }
    co_await kj::mv(endpoint);
  }

private:
  class AdoptedSocket final: public kj::Refcounted, public ExecutionAbort::Listener,
                             private kj::TaskSet::ErrorHandler {
  public:
    void start(kj::Own<SocketDrain> keep, ExecutionRevocation& revocation, kj::Promise<void> endpoint) {
      drain = kj::mv(keep);
      // Consume the subscription directly. There is no result for a
      // second observer to keep alive until the connection closes.
      pending.add(kj::mv(endpoint).then([this] { complete(Lease::SocketEnd::COMPLETED); }));
      revocation.observe(onAttempt, onSession, *this);
      if (released) complete(Lease::SocketEnd::DISCONNECTED);
    }
    void releasedByPeer() {
      // The owner can be dropped before the adoption reply is received.
      released = true;
      if (drain.get() != nullptr) complete(Lease::SocketEnd::DISCONNECTED);
    }
    void canceled(const kj::Exception&) override { releasedByPeer(); }

  private:
    void taskFailed(kj::Exception&& error) override {
      complete(error.getType() == kj::Exception::Type::DISCONNECTED
              ? Lease::SocketEnd::DISCONNECTED : Lease::SocketEnd::FAILED);
    }
    void complete(Lease::SocketEnd result) {
      if (finished) return;
      finished = true;
      auto& state = drain->completion->state;
      if (state.stopping) return;
      // Never cancel a callback on its own stack. The task set owns this
      // transition through the receipt, even if the peer drops its owner.
      state.tasks.add(kj::evalLater([self = kj::addRef(*this), result]() mutable {
        self->pending.clear();
        auto keep = kj::mv(self->drain);
        return finishSocket(*keep->completion, result).attach(kj::mv(keep));
      }));
    }
    bool released = false, finished = false;
    kj::Own<SocketDrain> drain;
    ExecutionAbort::Link onAttempt, onSession;
    kj::TaskSet pending{*this};
  };

  class SocketOwner final: public Lease::SocketOwner::Server {
  public:
    explicit SocketOwner(kj::Own<AdoptedSocket> owner): owner(kj::mv(owner)) {}
    ~SocketOwner() noexcept(false) { owner->releasedByPeer(); }
  private:
    kj::Own<AdoptedSocket> owner;
  };
  static kj::Promise<void> finishSocket(ExecutionCompletion& completion, Lease::SocketEnd outcome) {
    auto result = KJ_ASSERT_NONNULL(completion.ordinaryLease).finishWebSocketRequest();
    result.setEnd(outcome);
    try {
      co_await result.send();
    } catch (const kj::Exception& error) {
      if (error.getType() != kj::Exception::Type::DISCONNECTED) throw;
    }
  }

  kj::Own<SocketDrain> socket;
  kj::Own<ExecutionAttemptResources> work;
};

// A delivered GET belongs to exactly one DurableHttp. A negotiated reply
// can carry a complete, fixed-size response. Otherwise the HTTP capability
// supplies a consumer for the same execution, including any prefix we own.
class DeliveredGet final: public kj::HttpService {
  struct Exchange final: public kj::HttpService::Response {
    static constexpr size_t BODY_LIMIT = 16 << 10;
    static constexpr size_t METADATA_LIMIT = 16 << 10;
    using Output = kj::Own<kj::AsyncOutputStream>;
    struct Pending {
      uint status;
      kj::String text;
      kj::HttpHeaders fields;
      kj::Maybe<uint64_t> length;
      kj::Own<kj::PromiseFulfiller<Output>> sink;
    };

    Exchange(kj::Own<WorkerInterface> worker, kj::Maybe<DurableResponseMark> mark,
        std::shared_ptr<ExecutionStart> execution, const kj::HttpHeaderTable& table,
        threaded::rpc::ShortHttpRequest::Reader get, bool inlineGet)
        : bulk(execution->bulk), service(kj::mv(worker), kj::none, kj::mv(mark), std::move(execution)),
          url(kj::str(get.getUrl())), headers(table) {
      if (inlineGet) probe = kj::newPromiseAndFulfiller<void>();
      KJ_REQUIRE(url.size() != 0, "missing object URL");
      for (unsigned char c: url) {
        KJ_REQUIRE(c > ' ' && c != 127, "invalid object URL");
      }
      for (auto item: get.getHeaders()) {
        KJ_REQUIRE(item.getName().size() != 0, "empty object header name");
        // The RPC input is released as soon as the admission receipt leaves.
        // A delayed handler still owns the original header bytes.
        headers.add(kj::str(item.getName()), kj::str(item.getValue()));
      }
      KJ_REQUIRE(headers.get(kj::HttpHeaderId::UPGRADE) == kj::none &&
          headers.get(kj::HttpHeaderId::TRANSFER_ENCODING) == kj::none &&
          headers.get(kj::HttpHeaderId::CONTENT_LENGTH).orDefault("0") == "0",
          "object delivery requires a bodyless GET without upgrade");
    }

    kj::Promise<void> start() {
      return service.request(kj::HttpMethod::GET, url, headers, empty, *this);
    }

    // Like the peer's ShortHttpValue, allow for list tags, text terminators,
    // pointer sections and word padding. Never wait for a bulk window.
    bool capture(uint status, kj::StringPtr text, const kj::HttpHeaders& fields,
        kj::Maybe<uint64_t> length) {
      if (probe == kj::none || status < 200 || status > 599 ||
          !kj::HttpHeaders::isValidHeaderValue(text) || text.size() > METADATA_LIMIT - 64 ||
          length.orDefault(BODY_LIMIT + 1) > BODY_LIMIT) return false;
      auto size = KJ_ASSERT_NONNULL(length);
      if ((status == 204 || status == 304) && size != 0) return false;
      size_t bytes = 64 + text.size();
      bool fits = true;
      fields.forEach([&](kj::StringPtr name, kj::StringPtr value) {
        const auto left = METADATA_LIMIT - bytes;
        if (left < 32 || name.size() > left - 32 || value.size() > left - 32 - name.size()) fits = false;
        else bytes += 32 + name.size() + value.size();
      });
      if (!fits) return false;
      if (bulk) {
        try {
          KJ_IF_SOME(credit, bulk->tryReserveBodyChunk(bytes + size)) {
            held = kj::mv(credit);
          } else {
            return false;
          }
        } catch (const kj::Exception& error) {
          if (error.getType() != kj::Exception::Type::OVERLOADED) throw;
          return false;
        }
      }
      body = kj::heapArray<kj::byte>(size);
      return true;
    }

    void stream() {
      KJ_IF_SOME(signal, probe) {
        if (signal.fulfiller->isWaiting()) signal.fulfiller->fulfill();
        probe = kj::none;
      }
    }

    struct Writer final: kj::AsyncOutputStream {
      Writer(Exchange& exchange, Output sink): exchange(exchange), sink(kj::mv(sink)) {}
      kj::Promise<void> write(kj::ArrayPtr<const kj::byte> bytes) override {
        if (exchange.probe == kj::none || bytes.size() > exchange.body.size() - exchange.used) {
          exchange.stream();
          return sink->write(bytes);
        }
        append(bytes);
        return kj::READY_NOW;
      }
      kj::Promise<void> write(kj::ArrayPtr<const kj::ArrayPtr<const kj::byte>> pieces) override {
        if (exchange.probe == kj::none) return sink->write(pieces);
        auto left = exchange.body.size() - exchange.used;
        for (auto piece: pieces) {
          if (piece.size() > left) {
            exchange.stream();
            return sink->write(pieces);
          }
          left -= piece.size();
        }
        for (auto piece: pieces) append(piece);
        return kj::READY_NOW;
      }
      kj::Promise<void> whenWriteDisconnected() override { return sink->whenWriteDisconnected(); }
      void abortWrite(kj::Exception&& error) override {
        exchange.stream();
        if (exchange.pending != kj::none) exchange.aborted = kj::mv(error);
        else sink->abortWrite(kj::mv(error));
      }
      void append(kj::ArrayPtr<const kj::byte> bytes) {
        if (bytes.size() == 0) return;
        std::memcpy(exchange.body.begin() + exchange.used, bytes.begin(), bytes.size());
        exchange.used += bytes.size();
      }
      Exchange& exchange;
      Output sink;
    };

    Output send(uint status, kj::StringPtr text, const kj::HttpHeaders& fields,
        kj::Maybe<uint64_t> length) override {
      KJ_REQUIRE(!started, "second object response");
      started = true;
      if (consumer != nullptr) return consumer->send(status, text, fields, length);
      auto pipe = kj::newPromiseAndFulfiller<Output>();
      pending = Pending{status, kj::str(text), fields.clone(), length, kj::mv(pipe.fulfiller)};
      auto sink = kj::newPromisedStream(kj::mv(pipe.promise));
      if (capture(status, text, fields, length)) return kj::heap<Writer>(*this, kj::mv(sink));
      stream();
      return kj::mv(sink);
    }

    kj::Own<kj::WebSocket> acceptWebSocket(const kj::HttpHeaders&) override {
      KJ_FAIL_REQUIRE("unexpected upgrade for delivered GET");
    }

    kj::Promise<void> claim(kj::HttpService::Response& response) {
      consumer = &response;
      KJ_IF_SOME(p, pending) {
        auto out = response.send(p.status, p.text, p.fields, p.length);
        // Later writes are blocked on the promised stream until the prefix
        // reaches this consumer. No caller buffers are borrowed across RPCs.
        if (used) co_await out->write(body.first(used));
        KJ_IF_SOME(error, aborted) { out->abortWrite(kj::mv(error)); }
        p.sink->fulfill(kj::mv(out));
        pending = kj::none;
        body = nullptr;
        held = nullptr;
      }
    }

    std::shared_ptr<coworkerd::native::BulkTransport> bulk;
    DurableHttp service;
    kj::String url;
    kj::HttpHeaders headers;
    kj::NullStream empty;
    kj::HttpService::Response* consumer = nullptr;
    kj::Maybe<Pending> pending;
    kj::Maybe<kj::PromiseFulfillerPair<void>> probe;
    kj::Maybe<kj::Exception> aborted;
    kj::Own<void> held;
    kj::Array<kj::byte> body;
    size_t used = 0;
    bool started = false;
  };

 public:
  DeliveredGet(kj::Own<WorkerInterface> worker, kj::Maybe<DurableResponseMark> mark,
      std::shared_ptr<ExecutionStart> execution, const kj::HttpHeaderTable& table,
      threaded::rpc::ShortHttpRequest::Reader get, bool inlineGet)
      : exchange(kj::heap<Exchange>(kj::mv(worker), kj::mv(mark), std::move(execution), table, get, inlineGet)),
        running(exchange->start().eagerlyEvaluate(nullptr)) {}

  kj::Promise<bool> tryInline(kj::Timer& timer, kj::TimePoint cutoff, ExecutionRevocation& revocation) {
    KJ_IF_SOME(probe, exchange->probe) {
      // Only observe the backend here. A cutoff, user exception or failed
      // write must leave the original result available to the one claimant.
      auto backend = kj::mv(running).fork();
      running = backend.addBranch();
      auto defer = kj::mv(probe.promise).exclusiveJoin(timer.atTime(cutoff))
          .exclusiveJoin(revocation.whenRevoked().catch_([](kj::Exception&&) {}));
      auto complete = co_await backend.addBranch()
          .then([] { return true; }, [](kj::Exception&&) { return false; })
          .exclusiveJoin(defer.then([] { return false; }));
      if (complete && exchange->probe != kj::none && exchange->pending != kj::none &&
          exchange->used == exchange->body.size() && kj::systemPreciseMonotonicClock().now() < cutoff) {
        co_return true;
      }
      exchange->stream();
    }
    co_return false;
  }

  void writeValue(threaded::rpc::ShortHttpValue::Builder value) {
    auto& response = KJ_ASSERT_NONNULL(exchange->pending);
    value.setStatus(response.status);
    value.setStatusText(response.text);
    auto headers = value.initHeaders(response.fields.size());
    uint i = 0;
    response.fields.forEach([&](kj::StringPtr name, kj::StringPtr contents) {
      auto header = headers[i++];
      header.setName(name);
      header.setValue(contents);
    });
    value.setBody(exchange->body.asPtr());
  }

  kj::Promise<void> request(kj::HttpMethod, kj::StringPtr, const kj::HttpHeaders&,
      kj::AsyncInputStream&, Response& response) override {
    KJ_REQUIRE(exchange.get() != nullptr, "delivered GET already consumed");
    auto state = kj::mv(exchange);
    auto task = kj::mv(running);
    co_await state->claim(response);
    co_await task;
    KJ_REQUIRE(state->started, "delivered GET ended without a response");
  }

 private:
  kj::Own<Exchange> exchange;
  kj::Promise<void> running;  // Cancel before destroying the borrowed request inputs.
};

class DeliveredMethod final: public rpc::JsRpcTarget::Server {
  using Results = rpc::JsRpcTarget::CallResults;
  using Pusher = rpc::JsValue::ExternalPusher::Client;

 public:
  DeliveredMethod(capnp::RemotePromise<Results> sent, kj::Own<kj::PromiseFulfiller<Pusher>> pusher)
      : pusher(kj::mv(pusher)), pipeline(sent.getCallPipeline()),
        ready(sent.dropPipeline().then([this](capnp::Response<Results> result) {
          reply = kj::mv(result);
        }).fork()) {}

  // Losing this race only drops the observer. Both the pending operation
  // and its actual exception or response remain owned by the continuation.
  kj::Promise<bool> tryInline(kj::Timer& timer, kj::TimePoint cutoff, ExecutionRevocation& revocation,
      const std::shared_ptr<coworkerd::native::BulkTransport>& bulk, kj::Own<void>& credit) {
    auto defer = timer.atTime(cutoff).exclusiveJoin(revocation.whenRevoked().catch_([](kj::Exception&&) {}));
    auto complete = co_await ready.addBranch()
        .then([] { return true; }, [](kj::Exception&&) { return false; })
        .exclusiveJoin(defer.then([] { return false; }));
    if (!complete || revocation.revoked() || kj::systemPreciseMonotonicClock().now() >= cutoff) {
      co_return false;
    }
    auto value = result();
    // A stream can be pushed out of band without embedding its capability
    // in the result. Such a call must still receive the original pusher.
    if (!value.hasResult() || value.getHasDisposer() || value.hasObsolete3() ||
        !value.hasCallPipeline() || value.getResult().getExternals().size() != 0 ||
        value.getResult().getV8Serialized().size() > 512 * sizeof(capnp::word)) co_return false;
    auto size = value.totalSize();
    if (size.wordCount > 512 || size.capCount != 1) co_return false;
    if (bulk) {
      try {
        // Include the possible session and pipeline. Keep this reservation
        // until the bounded primitive is copied or the last export drops.
        credit = bulk->reservePacked(size.wordCount * sizeof(capnp::word), 2, true);
      } catch (const kj::Exception& error) {
        if (error.getType() != kj::Exception::Type::OVERLOADED) throw;
        co_return false;
      }
    }
    co_return true;
  }

  Results::Reader result() { return KJ_ASSERT_NONNULL(reply); }

  // Only after tryInline() has checked the value, revocation and credit.
  // No capability may escape when the receiving node supplies the empty
  // speculative target. A missing or mismatched offer keeps normal RPC.
  bool writePrimitive(threaded::rpc::NativeExecutionOpenResult::Prepared::Builder prepared,
      threaded::rpc::NativeObjectAction::Reader action, const std::string& objectId) {
    if (!action.hasPrimitiveOwner() || action.getPrimitiveOwner() != objectId.c_str()) return false;
    auto answer = result();
    if (!capnp::AnyStruct::Reader(result()).as<api::JsRpcPipelineInfo>().getPrimitivePipeline() ||
        answer.getResult().getV8Serialized().size() == 0) return false;
    auto value = prepared.initMethodValue();
    value.setResult(answer.getResult());
    capnp::AnyStruct::Builder(kj::mv(value)).as<api::JsRpcPipelineInfo>().setPrimitivePipeline(true);
    return true;
  }

  kj::Promise<void> call(CallContext context) override {
    KJ_REQUIRE(pusher.get() != nullptr, "delivered method already consumed");
    auto handler = context.getParams().getResultsStreamHandler();
    KJ_REQUIRE(handler.hasExternalPusher(), "missing delivered method result pusher");
    pusher->fulfill(handler.getExternalPusher());
    pusher = nullptr;
    context.releaseParams();

    // Speculative calls must be able to run while the original value is
    // still pending. The normal result path preserves failures and disposers.
    capnp::PipelineBuilder<Results> builder;
    builder.setCallPipeline(kj::mv(pipeline));
    context.setPipeline(builder.build());
    // After handoff, cancelling the claim cancels the operation even if a
    // spent continuation capability is still retained by the caller.
    auto completion = kj::mv(ready);
    co_await completion.addBranch();
    context.setResults(result());
    reply = kj::none;
  }

 private:
  kj::Own<kj::PromiseFulfiller<Pusher>> pusher;
  rpc::JsRpcTarget::Client pipeline;
  kj::Maybe<capnp::Response<Results>> reply;
  kj::ForkedPromise<void> ready;
};

struct DeliveredOperation {
  kj::Own<DeliveredGet> http;
  kj::Own<DeliveredMethod> method;
  kj::Maybe<rpc::JsRpcSession::Client> session;
};

DeliveredOperation startDeliveredOperation(ThreadState& state, kj::Own<WorkerInterface> worker,
    kj::Maybe<DurableResponseMark> mark, std::shared_ptr<ExecutionStart> execution,
    threaded::rpc::NativeObjectAction::Reader action, bool inlineGet) {
  DeliveredOperation result;
  if (action.isGet()) {
    auto get = action.getGet();
    auto size = get.totalSize();
    KJ_REQUIRE(size.capCount == 0 && size.wordCount <= 16 * 1024 / sizeof(capnp::word),
        "invalid delivered GET");
    result.http = kj::heap<DeliveredGet>(
        kj::mv(worker), kj::mv(mark), std::move(execution), *state.headers, get, inlineGet);
    return result;
  }

  KJ_REQUIRE(action.isMethod() && action.hasMethod(), "missing delivered object method");
  auto params = action.getMethod();
  auto size = params.totalSize();
  KJ_REQUIRE(size.capCount == 0 && size.wordCount <= 512 &&
      !params.getResultsStreamHandler().hasExternalPusher(), "invalid delivered method");
  auto event = kj::heap<api::JsRpcSessionCustomEvent>(
      api::JsRpcSessionCustomEvent::WORKER_RPC_EVENT_TYPE, kj::none);
  auto target = event->getCap();
  auto request = target.callRequest(size);
  if (params.isMethodName()) request.setMethodName(params.getMethodName());
  else request.setMethodPath(params.getMethodPath());
  auto op = params.getOperation();
  if (op.isGetProperty()) {
    request.getOperation().setGetProperty();
  } else {
    KJ_REQUIRE(op.isCallWithArgs(), "invalid delivered method operation");
    if (op.hasCallWithArgs()) request.getOperation().setCallWithArgs(op.getCallWithArgs());
  }
  if (params.hasCallerSpanContext()) request.setCallerSpanContext(params.getCallerSpanContext());
  auto deferred = kj::newPromiseAndFulfiller<rpc::JsValue::ExternalPusher::Client>();
  request.getResultsStreamHandler().setExternalPusher(
      rpc::JsValue::ExternalPusher::Client(kj::mv(deferred.promise)));

  execution->begin();
  auto completed = worker->customEvent(kj::mv(event));
  // As in JsRpcSessionCustomEvent::receiveRpc(), dropping this session cancels
  // the actual event. It resolves only when the event's references are gone.
  result.session = rpc::JsRpcSession::Client(completed.then(
      [worker = kj::mv(worker)](auto) { return rpc::JsRpcSession::Client(nullptr); }));
  result.method = kj::heap<DeliveredMethod>(request.send(), kj::mv(deferred.fulfiller));
  return result;
}


bool acceptsObjectAction(const ThreadState::DurableRoot& root, bool persistent) {
  return root.actor.get() != nullptr && root.tree && !root.resetting && !root.closeRequested &&
      !root.admissionClosing && !root.idleClosing && !root.adopting &&
      (!persistent || root.socketsRestored);
}

static kj::Promise<void> serveResidentHttp(ThreadedServer&, ThreadState&,
    ThreadedServer::OrdinaryOwner&, std::shared_ptr<InstalledPlan>, kj::Own<kj::AsyncIoStream>);

class RegisteredExecutionBootstrap final: public threaded::rpc::NativeExecutionSession::Server {
public:
  RegisteredExecutionBootstrap(ThreadedServer& server, ThreadState& state, ThreadedServer::OrdinaryOwner* owner,
      ExecutionEndpoint endpoint, std::shared_ptr<ExecutionAbort> session,
      std::shared_ptr<coworkerd::native::BulkTransport> bulk = {},
      kj::Own<ExecutionTransportCredit> firstOrdinaryOpen = {})
      : server(server), state(state), owner(owner), endpoint(endpoint),
        session(std::move(session)), bulk(std::move(bulk)),
        firstOrdinaryOpen(kj::mv(firstOrdinaryOpen)) {}

  kj::Promise<void> open(OpenContext context) override {
    auto task = receive(context.getParams(), {}, context.getResults().initResult());
    return kj::mv(task).attach(kj::mv(context));
  }

  kj::Promise<void> deliver(DeliverContext context) override {
    auto params = context.getParams();
    KJ_REQUIRE(!owner && params.getObjectTree() && params.getResidentInstance() &&
        params.getBudgetTicket() && params.hasAction(), "invalid object delivery");
    auto task = receive({}, params, context.getResults().initResult());
    return kj::mv(task).attach(kj::mv(context));
  }

  kj::Promise<void> receive(threaded::rpc::NativeExecutionSession::OpenParams::Reader params,
      threaded::rpc::NativeExecutionSession::DeliverParams::Reader delivery,
      threaded::rpc::NativeExecutionOpenResult::Builder result) {
    using Refusal = threaded::rpc::NativeExecutionRefusal;
    using Owner = threaded::rpc::NativeResourceOwner;
    using Resource = threaded::rpc::NativeResource;
    using Admission = server::DurableAdmission;
    const auto tree = delivery.getObjectTree();
    auto attempt = tree ? delivery.getAttempt() : params.getAttempt();
    KJ_REQUIRE(attempt.getInvocationId().size() > 0 && attempt.getSequence() > lastSequence,
        "duplicate or invalid native execution attempt");
    lastSequence = attempt.getSequence();
    result.setAttempt(attempt);
    auto refuse = [&](Refusal reason, Owner owner = Owner::UNSPECIFIED, Resource resource = Resource::UNSPECIFIED) {
      auto refusal = result.initRefused();
      refusal.setReason(reason);
      refusal.setOwner(owner);
      refusal.setResource(resource);
    };
    if (ExecutionEndpoint::read(attempt.getEndpoint()) != endpoint) {
      refuse(Refusal::FENCED);
      co_return;
    }
    // The accept loop owns the registration until this authenticated open is
    // refused or has transferred its claim to the ordinary attempt.
    KJ_DEFER(firstOrdinaryOpen = nullptr);
    if (!server.ready.load(std::memory_order_acquire) ||
        server.executionDraining.load(std::memory_order_acquire)) {
      refuse(Refusal::RETIRING);
      co_return;
    }
    if (state.ownerDraining) {
      refuse(Refusal::FENCED);
      co_return;
    }
    bool httpReady = false;
    const auto residentInstance = tree ? delivery.getResidentInstance() : params.getResidentInstance();
    if (residentInstance != 0 && params.getOrdinaryReselected()) {
      refuse(Refusal::FENCED);
      co_return;
    }
    auto descriptor = tree ? delivery.getCfBlobJson() : params.getCfBlobJson();
    if (descriptor.size() == 0) {
      refuse(Refusal::UNAVAILABLE);
      co_return;
    }
    // The transport is attached to a copy or home before it admits an invocation.
    auto document = kj::heap<JsonDoc>(descriptor);
    auto input = document->get();
    KJ_REQUIRE(text(input, "invocationId") == attempt.getInvocationId(),
        "native execution descriptor names a different attempt");
    auto size = tree ? delivery.totalSize() : params.totalSize();
    const auto bytes = size.wordCount * sizeof(capnp::word);
    if (bytes > (128ull << 10) || size.capCount > 64) {
      refuse(Refusal::CAPACITY, Owner::PROCESS, Resource::ENVELOPE);
      co_return;
    }
    auto record = std::make_shared<ExecutionAttemptRecord>(attempt.getInvocationId());
    record->start->nodeOwner = endpoint.nodeOwner;
    record->start->bulk = bulk;
    auto revocation = kj::refcounted<ExecutionRevocation>(session, record->abort);
    auto work = kj::heap<ExecutionAttemptResources>(state);
    work->registry = attempts;
    work->start = record->start;
    work->sequence = lastSequence;
    KJ_ASSERT(attempts->emplace(work->sequence, record).second);
    capnp::MallocMessageBuilder imported;
    kj::Own<capnp::MembranePolicy> values;
    // A typed HTTP service carries headers, bytes and sockets. No JS values
    // can cross this interface. Only props and dispatchers need the JS codec.
    const bool typedHttp = owner && params.getIngressHttp() && params.hasLease();
    if (bulk && (!typedHttp || params.hasCoworkerdProps()))
      values = kj::refcounted<coworkerd::native::ValueMembrane>(bulk);
    Frankenvalue props;
    if (params.hasCoworkerdProps()) {
      auto remote = params.getCoworkerdProps();
      capnp::Orphan<rpc::Frankenvalue> linked;
      if (values.get() != nullptr) {
        linked = capnp::copyIntoMembrane(remote, imported.getOrphanage(), values->addRef());
        remote = linked.getReader();
      }
      props = readNativeProps(state, capnp::copyIntoMembrane(
          remote, imported.getOrphanage(), revocation->addRef()).getReader());
    }
    rpc::EventDispatcher::Client dispatcher = nullptr;
    kj::Maybe<capnp::HttpService::Client> directHttp;
    bool budgetAccepted = false;
    uint64_t confirmedInstance = 0, confirmedTree = 0;
    if (owner != nullptr) {
      const auto route = ordinaryRouteKey(input);
      // Confirm only a successfully loaded version on this owner. The route
      // includes the Worker, definition, environment revision and namespaces.
      // A reference miss is a proven refusal before publishing a dispatcher.
      auto& resident = owner->resident;
      auto revision = field(field(input, "rootPlan"), "versionFingerprint");
      if (!flag(input, "trial") && revision.isString() && resident && resident->reusableOrdinary() &&
          resident->worker != kj::none && resident->ordinaryBindings != kj::none &&
          resident->workerId == str(input, "workerId") && resident->versionId == str(input, "versionId") &&
          resident->planRevision == revision.getString().cStr()) {
        confirmedInstance = resident->instance;
      }
      if (residentInstance != 0 && residentInstance != confirmedInstance) {
        refuse(Refusal::FENCED);
        co_return;
      }
      work->start->residentInstance = residentInstance;
      // CPU samples can reverse while the node reselects an owner. Keep that
      // bounded retry on its selected live owner instead of balancing it back
      // again. Identity, retirement and resource admission still fence below.
      if (route != state.ordinaryCopy.substr(0, 64) ||
          (!params.getOrdinaryReselected() &&
              server.rebalanceOrdinarySession(*owner, route, params.getOrdinaryCpuHeadroom()))) {
        refuse(Refusal::FENCED);
        co_return;
      }
      const auto memory = bytes + sizeof(ExecutionStart) + ThreadedServer::waitingOpenRecordBytes();
      if (server.ordinaryRssRefusal() != nullptr) {
        refuse(Refusal::CAPACITY, Owner::PROCESS, Resource::MEMORY);
        co_return;
      }
#ifdef COWORKERD_ORDINARY_TEST_BUILD
      if (server.ordinaryTestDescriptorRefusal()) {
        refuse(Refusal::CAPACITY, Owner::PROCESS, Resource::DESCRIPTORS);
        co_return;
      }
#endif
      {
        // A registered session runs on this owner. The same mailbox lock
        // fences retirement and serializes the identity check with the claim.
        std::lock_guard lock(owner->mailboxMutex);
#ifdef COWORKERD_ORDINARY_TEST_BUILD
        if (owner->generation == 1 && server.ordinaryJoinGateForTest != nullptr &&
            access(kj::str(server.ordinaryJoinGateForTest, ".shared-fence").cStr(), F_OK) == 0) {
          owner->shrinking = true;
        }
#endif
        if (!owner->accepting() || owner->shrinking || owner->generation != endpoint.ownerIncarnation ||
            owner->executionOwner != endpoint.owner) {
          refuse(Refusal::FENCED);
          co_return;
        }
        kj::Function<void()> settle = [owner = owner, &server = server, completion = work->completion.get()] {
          auto pin = std::move(completion->endpointPin);  // drop outside the mailbox lock
          std::lock_guard lock(owner->mailboxMutex);
          server.resources->change(std::exchange(completion->ordinaryBytes, 0), 0, 0, 0);
          if (pin) ++owner->served;
          else server.settleOrdinaryAttemptLocked(*owner, nowNs());
        };
        if (!server.reserveOrdinaryBytes(memory)) {
          refuse(Refusal::CAPACITY, Owner::COPY, Resource::MEMORY);
          co_return;
        }
        server.claimOrdinaryAttemptLocked(*owner);
        work->completion->ordinaryBytes = memory;
        work->start->ordinary = owner;
        work->completion->settle = kj::mv(settle);
      }
      const bool ingressHttp = typedHttp;
      record->start->upgrade.fixedResponse = ingressHttp && params.getFixedResponse();
      record->start->upgrade.directResponse =
          record->start->upgrade.fixedResponse && params.getDirectResponse();
      kj::Maybe<threaded::rpc::NativeLeaseControl::Client> lease;
      if (params.hasLease()) {
        work->completion->ordinaryLease = params.getLease();
        if (bulk && params.hasSocketUpgrade()) {
          // Only the reply route is borrowed outside the dispatch membranes.
          // Adoption and terminal receipts still use the lease.
          record->start->upgrade.client = params.getSocketUpgrade();
          record->start->upgrade.directMessages = ingressHttp && params.getDirectMessages();
        }
        work->endpointRevocation = kj::addRef(*revocation);
        if (!ingressHttp) lease = capnp::reverseMembrane(params.getLease(), revocation->addRef());
      }
#ifdef COWORKERD_ORDINARY_TEST_BUILD
      if (server.ordinaryTestGate(".receipt") || server.ordinaryTestGate(".peer-receipt")) {
        // Hold only this Open past both fixture deadlines. Cancellation still
        // gets its own disposition and no dispatcher ever leaves the owner.
        co_await state.io.provider->getTimer().atTime(threaded::deadlineAfter(8 * kj::SECONDS))
            .exclusiveJoin(ExecutionAbort::watch(session));
        refuse(Refusal::LEASE_EXPIRED);
        co_return;
      }
#endif
      if (params.getInstallResidentHttp() && ingressHttp && owner && residentInstance &&
          !flag(input, "trial") && !flag(input, "loadCheck") && !flag(input, "coldLoaded") &&
          field(input, "outboundPolicy").isNull() && field(input, "depth").getNumber() == 0 &&
          text(field(input, "rootSelection"), "kind") == "plain" &&
          flag(field(input, "rootSelection"), "dispatchChecked") &&
          document->original.size() <= 8192) {
        auto at = state.executionPeers.find({endpoint.nodeOwner, endpoint.nodeIncarnation});
        if (at != state.executionPeers.end() && at->second.endpoint == endpoint &&
            !at->second.httpConnected && owner->resident && owner->resident->instance == residentInstance) {
          auto& plan = at->second.httpPlan;
          if (!plan || plan->instance != residentInstance) {
            try {
              plan = std::make_shared<InstalledPlan>(document->original, server, state,
                  *owner->resident, endpoint.ownerIncarnation, endpoint.nodeOwner, endpoint.sessionIncarnation);
              plan->directObjectBindings = params.getDirectObjectBindings();
            } catch (const kj::Exception&) {
              // A plan is optional. Never interrupt the admitted ordinary request.
              plan.reset();
            }
          }
          httpReady = plan && plan->instance == residentInstance;
        }
      }
      BudgetLifetime budget;
      if (params.hasBudgetLifetime()) {
        budget = std::make_shared<PassiveBudget>(state, params.getBudgetLifetime(), record->abort, session);
      }
      if (ingressHttp) {
        auto http = kj::heap<Invocation>(server, state, work->completion->background,
            kj::mv(document->original), kj::mv(props), std::move(budget), kj::none, record->start);
        // The node already sends a fenced cancel when the lease ends. A lost
        // session wakes the same local subscriber. Keep the lease grant alive
        // through settlement for adoption and release, not a second live RPC.
        http->attemptEnd = [source = kj::addRef(*revocation)]() mutable {
          return source->whenRevoked().catch_([](kj::Exception&&) {});
        };
        directHttp = Invocation::serve(kj::mv(http));
      } else {
        dispatcher = rpc::EventDispatcher::Client(kj::heap<Dispatcher>(server, state, work->completion->background,
            kj::mv(document->original), kj::mv(props), std::move(budget), kj::mv(lease), record->start));
      }
    } else {
      auto durable = field(input, "durableTestRoute");
      auto route = readDurableRoute(durable);
      KJ_REQUIRE(route.invocation == attempt.getInvocationId().cStr(),
          "native durable route names a different attempt");
      if (residentInstance != 0 && residentInstance != residentTenantObject(state, input, route)) {
        refuse(Refusal::FENCED);
        co_return;
      }
      work->start->residentInstance = residentInstance;
      const bool database = route.open.className == "SqlDatabase" &&
          route.open.definition.starts_with(PLATFORM_DATABASE_COPY_PREFIX);
      // Platform database sessions keep their existing background bound.
      if (!database) work->backgroundLifetime = BackgroundLifetime::ACTOR;
      const bool sql = database && field(input, "sqlDeadlineMonotonicNs").isString();
      const bool alarm = field(input, "durableAlarm").isObject();
      const auto budgetTicket = tree ? delivery.getBudgetTicket() : params.getBudgetTicket();
      if (tree && (!receivers || !receivers->knows(tree))) {
        refuse(Refusal::FENCED);
        co_return;
      }
      auto activeRoot = [&]() -> ThreadState::DurableRoot* {
        auto found = state.durableRoots.find(tree);
        if (found == state.durableRoots.end() || !acceptsObjectAction(found->second, !!state.wal))
          return nullptr;
        auto& current = found->second;
        if (current.tree->tree != tree || current.tree->slot.lock() != state.durableSlot ||
            current.tree->uniqueKey != route.uniqueKey.c_str() ||
            current.tree->storageId != route.storageId.c_str()) return nullptr;
        return &current;
      };
      if (tree && (!activeRoot() || database)) {
        refuse(Refusal::FENCED);
        co_return;
      }
      if (database && !alarm && (!sql || budgetTicket == 0)) {
        refuse(Refusal::UNAVAILABLE);
        co_return;
      }
      const auto deadlineNs = durableNumber(durable, "expiresMonotonicNs");
      KJ_REQUIRE(deadlineNs <= uint64_t(INT64_MAX), "invalid native durable deadline");
      const auto deadline = Admission::Time(std::chrono::duration_cast<Admission::Clock::duration>(
          std::chrono::nanoseconds(deadlineNs)));
      const auto recoveryBy = std::min(deadline, Admission::Clock::now() + std::chrono::seconds(5));
      bool heldHome = false;
      bool waitingThroughReset = false;
      auto holdHome = [&] {
        if (heldHome) return;
        ++state.durableReopenWaiters;
        heldHome = true;
      };
      auto releaseHome = [&] {
        if (!heldHome) return;
        --state.durableReopenWaiters;
        heldHome = false;
      };
      KJ_DEFER(releaseHome());
      auto budget = server.retainDurableBudget(budgetTicket);
      // A nested operation can own the budget beyond the initial event.
      std::weak_ptr<void> deliveredBudget;
      if (tree) deliveredBudget = budget;
      auto scope = std::make_shared<DurableAttemptScope>();
      scope->revoke = [abort = record->abort](const kj::Exception& reason) { abort->cancel(reason); };
      std::optional<Admission::Ticket> reserved;
      KJ_DEFER(if (reserved) server.settleDurableAttempt(state, *reserved, database));
      auto refuseAdmission = [&](std::string_view resource) {
        if (resource == "mailbox-bytes") refuse(Refusal::CAPACITY, Owner::MAILBOX, Resource::MEMORY);
        else if (resource == "memory") refuse(Refusal::CAPACITY, Owner::PROCESS, Resource::MEMORY);
        else if (resource == "address-space") refuse(Refusal::CAPACITY, Owner::PROCESS, Resource::ADDRESS_SPACE);
        else if (resource == "descriptors") refuse(Refusal::CAPACITY, Owner::PROCESS, Resource::DESCRIPTORS);
        else if (resource == "copy-memory") refuse(Refusal::CAPACITY, Owner::COPY, Resource::MEMORY);
        else if (resource == "copy-address-space") refuse(Refusal::CAPACITY, Owner::COPY, Resource::ADDRESS_SPACE);
        else if (resource == "resident-target") refuse(Refusal::CAPACITY, Owner::PROCESS, Resource::RESIDENT_OBJECTS);
        else if (resource == "wal-home") refuse(Refusal::CAPACITY, Owner::HOME, Resource::WAL_ENTRIES);
        else refuse(Refusal::UNAVAILABLE);
      };
      bool waitedForObjectRetirement = false;
      while (!reserved) {
        if (record->start->canceled) {
          refuse(Refusal::LEASE_EXPIRED);
          co_return;
        }
        kj::Maybe<kj::Promise<bool>> admissionReady;
        kj::Own<ExecutionTransportCredit> waiterCredit;
        auto waitUntil = waitingThroughReset ? recoveryBy : deadline;
        const char* retirementRefusal = nullptr;
        {
          std::lock_guard lock(server.durableRoutingMutex);
          if (server.executionDraining.load(std::memory_order_acquire)) {
            refuse(Refusal::RETIRING);
            co_return;
          }
          auto found = server.durableHomes.find(state.durableHome);
          if (found == server.durableHomes.end() || state.durableHome != endpoint.owner ||
              found->second->home->stopping || found->second->home->reclaiming ||
              found->second->home->releaseWarmCopy) {
            refuse(Refusal::FENCED);
            co_return;
          }
          const auto now = Admission::Clock::now();
          if (now >= deadline) {
            refuse(Refusal::LEASE_EXPIRED);
            co_return;
          }
          auto& home = *found->second->home;
          const bool invalidCopy = state.durableSlot &&
              state.durableSlot->planRevision == route.open.definition &&
              state.durableSlot->limits->memoryState->load() == LimitCause::MEMORY;
          const auto peer = database ? state.executionPeers.find({endpoint.nodeOwner, endpoint.nodeIncarnation})
                                     : state.executionPeers.end();
          const auto databaseBinding = peer != state.executionPeers.end() && peer->second.endpoint == endpoint
              ? peer->second.databaseBindingToClaim() : 0;
          auto* binding = database || home.pressure.resetting() || invalidCopy
              ? server.findDurableRegistration(route.key, now)
                                                               : nullptr;
          if (databaseBinding != 0) {
            const bool currentClaim = binding && binding->id == databaseBinding &&
                binding->home == state.durableHome && binding->open == route.open &&
                binding->sessions.contains(endpoint.sessionIncarnation);
            const bool alreadyPlaced = server.durableAdmission->assignedHome(route.key, route.open) ==
                state.durableHome;
            if (!currentClaim && !alreadyPlaced) {
              refuse(Refusal::FENCED);
              co_return;
            }
          }
          auto closingRoot = [&]() -> ThreadState::DurableRoot* {
            const auto closing = server.durableAdmission->closingTreeForHome(
                route.key, route.open, state.durableHome);
            if (!closing) return nullptr;
            const auto root = state.durableRoots.find(*closing);
            if (root == state.durableRoots.end() || root->second.closeRequested ||
                root->second.admissionClosing) return nullptr;
            return &root->second;
          };
          if (waitingThroughReset && now >= recoveryBy) {
            refuse(Refusal::UNAVAILABLE);
            co_return;
          }
          if (tree && (home.pressure.resetting() || invalidCopy)) {
            refuse(Refusal::FENCED);
            co_return;
          }
          if (home.pressure.resetting() || invalidCopy) {
            const auto* root = closingRoot();
            // Keep an authenticated event on its home while the exact tree or
            // its copy closes. A replacement tree or binding still fences it.
            const bool sameCopy = home.definition == route.open.definition ||
                home.warmDefinition == route.open.definition;
            const bool awaitingCopy = (heldHome || sameCopy) &&
                !server.durableAdmission->hasTree(route.key) &&
                (!binding || (binding->home == state.durableHome && binding->open == route.open));
            const bool beforeReset = invalidCopy &&
                server.durableAdmission->assignedHome(route.key, route.open) == state.durableHome;
            if (!(root && root->resetting) && !awaitingCopy && !beforeReset) {
              refuse(Refusal::FENCED);
              co_return;
            }
            holdHome();
            waitingThroughReset = true;
            waitUntil = recoveryBy;
            if (!state.durableCopyAvailability) state.durableCopyAvailability.emplace();
            admissionReady = state.durableCopyAvailability->ready.addBranch();
            // The limit can precede the maintenance turn that starts reset. Wake
            // that turn after installing the waiter, even if no other event arrives.
            if (invalidCopy && !home.pressure.resetting()) server.wake(found->second->wake);
          } else if (auto admission = server.durableAdmission->queueForHome(
                         route.key, route.open, state.durableHome, bytes, deadline, now, tree == 0, database, true);
                     !admission.ticket) {
            if (admission.status == Admission::Status::OVERLOADED) {
              const auto reason = admission.refusal != nullptr ? admission.refusal : "";
              if (!admission.newTreeCapacityRefused) {
                refuseAdmission(reason);
                co_return;
              }
              if (database) {
                if (!server.requestDatabaseRetirement(now, false)) server.durableAdmission->recordOverload();
                refuseAdmission(reason);
                co_return;
              }
              // Preserve the old bounded pre-dispatch wait for a resident
              // tree. Only one caller can claim the selected retirement.
              const bool reclaiming = !waitedForObjectRetirement &&
                  server.requestObjectRetirement(route, now, false);
              if (!reclaiming || std::string_view(reason) != "resident-target" ||
                  (server.objectRetirementWaiter.get() != nullptr &&
                   server.objectRetirementWaiter->isWaiting())) {
                server.durableAdmission->recordOverload();
                refuseAdmission(reason);
                co_return;
              }
              auto signal = kj::newPromiseAndCrossThreadFulfiller<bool>();
              server.objectRetirementWaiter = kj::mv(signal.fulfiller);
              admissionReady = kj::mv(signal.promise);
              waitUntil = std::min(waitUntil, now + std::chrono::seconds(1) + OBJECT_ADMISSION_WAL_WAIT);
              retirementRefusal = reason;
              waitedForObjectRetirement = true;
              // A cached session may have neither a tree nor a binding yet.
              holdHome();
            } else if (admission.status == Admission::Status::EXPIRED) {
              refuse(Refusal::LEASE_EXPIRED);
              co_return;
            } else {
              if (tree) {
                refuse(Refusal::FENCED);
                co_return;
              }
              // Idle retirement and resource resets fence this tree during teardown.
              // Keep the open on its current home while that exact tree settles.
              auto* root = closingRoot();
              if (root == nullptr || (admission.status != Admission::Status::RETIRING && !root->resetting)) {
                refuse(Refusal::FENCED);
                co_return;
              }
              holdHome();
              waitingThroughReset |= root->resetting;
              if (waitingThroughReset) waitUntil = recoveryBy;
              if (!root->availability) root->availability.emplace();
              admissionReady = root->availability->ready.addBranch();
            }
          } else {
            if (tree && admission.ticket->tree != tree) {
              KJ_ASSERT(server.durableAdmission->refuseWaiting(*admission.ticket, false));
              refuse(Refusal::FENCED);
              co_return;
            }
            const auto placementBinding = database && admission.needsHome && binding ? binding->id : 0;
            const char* placementRefusal = nullptr;
            const auto placement = server.reserveDurableHome(
                route, *admission.ticket, database, now, placementRefusal, state.durableHome);
            if (placement != ThreadedServer::HomePlacement::PLACED) {
              KJ_ASSERT(server.durableAdmission->refuseWaiting(*admission.ticket, false));
              server.durableAdmission->releaseUnassigned(admission.ticket->tree);
              if (placement == ThreadedServer::HomePlacement::RELEASING_WARM_COPY ||
                  kj::StringPtr(placementRefusal == nullptr ? "" : placementRefusal) == "home-changed")
                refuse(Refusal::FENCED);
              else
                refuseAdmission(placementRefusal != nullptr ? placementRefusal : "");
              co_return;
            }
            if (database && admission.needsHome) {
              server.durableAdmission->claimDatabaseTree();
              server.databaseHomePreferredUntil = {};
            }
            const auto claimed = std::max(databaseBinding, placementBinding);
            if (claimed != 0) {
              for (auto& entry: state.executionPeers) {
                entry.second.claimedDatabaseBinding = std::max(entry.second.claimedDatabaseBinding, claimed);
              }
            }
            reserved = *admission.ticket;
          }
          if (admissionReady != kj::none) {
            const Admission::Resources amount{.memory = bytes + ThreadedServer::waitingOpenRecordBytes()};
            waiterCredit = kj::heap<ExecutionTransportCredit>([&server = server, amount] {
              std::lock_guard lock(server.durableRoutingMutex);
              server.durableAdmission->releaseAuxiliary(amount);
            });
            if (auto blocked = server.durableAdmission->auxiliaryRefusal(amount)) {
              if (retirementRefusal != nullptr) server.durableAdmission->recordOverload();
              refuseAdmission(blocked);
              co_return;
            }
            KJ_ASSERT(server.durableAdmission->reserveAuxiliary(amount));
            waiterCredit->held = true;
          }
        }
        KJ_IF_SOME(stillWaiting, admissionReady) {
          auto& timer = state.io.provider->getTimer();
          const auto expires = threaded::executionDeadline(
              waitUntil, Admission::Clock::now(), kj::systemPreciseMonotonicClock().now());
          bool received;
          try {
            received = co_await kj::mv(stillWaiting)
                .exclusiveJoin(timer.atTime(expires)
                    .then([] { return false; }))
                .exclusiveJoin(revocation->whenRevoked().then([]() -> bool {
                  KJ_FAIL_REQUIRE("execution cancellation resolved");
                }));
          } catch (const kj::Exception&) {
            if (!record->start->canceled) throw;
            refuse(Refusal::LEASE_EXPIRED);
            co_return;
          }
          if (!received) {
            if (Admission::Clock::now() >= deadline) {
              refuse(Refusal::LEASE_EXPIRED);
            } else if (waitingThroughReset && Admission::Clock::now() >= recoveryBy) {
              refuse(Refusal::UNAVAILABLE);
            } else if (retirementRefusal != nullptr) {
              std::lock_guard lock(server.durableRoutingMutex);
              server.durableAdmission->recordOverload();
              refuseAdmission(retirementRefusal);
            } else {
              refuse(Refusal::FENCED);
            }
            co_return;
          }
        }
      }
      releaseHome();
      const auto ticket = *reserved;
      std::shared_ptr<std::optional<Admission::Resources>> foreground;
      if (!database && !alarm) {
        foreground = std::make_shared<std::optional<Admission::Resources>>();
        record->start->detachDurableForeground =
            kj::Function<void()>([&server = server, &state = state, ticket, foreground] {
          server.detachDurableForeground(state, ticket, *foreground);
        });
      }
      work->completion->settle = [&server = server, &state = state, scope, ticket, budgetTicket, database, foreground] {
        auto found = state.durableAttempts.find(ticket.tree);
        if (found != state.durableAttempts.end()) {
          found->second.erase(ticket.event);
          if (found->second.empty()) state.durableAttempts.erase(found);
        }
        scope->ended = true;
        server.sqlCancellations.forget(budgetTicket, scope->sqlCancellation);
        if (foreground && *foreground) {
          std::lock_guard lock(server.durableRoutingMutex);
          server.durableAdmission->releaseAuxiliary(**foreground);
          server.durableRetainedAttemptBytes -= (**foreground).memory;
          KJ_ASSERT(server.durableDetachedAttempts > 0);
          --server.durableDetachedAttempts;
          foreground->reset();
        } else {
          server.settleDurableAttempt(state, ticket, database);
        }
      };
      reserved.reset();
      KJ_ASSERT(state.durableAttempts[ticket.tree].emplace(ticket.event, scope).second);
      if (sql) scope->sqlCancellation = server.sqlCancellations.track(budgetTicket, attempt);
      kj::Own<WorkerInterface> entry;
      const auto prepareBy = waitingThroughReset ? recoveryBy : deadline;
      const auto liveNow = Admission::Clock::now();
      const auto expires = threaded::executionDeadline(
          prepareBy, liveNow, kj::systemPreciseMonotonicClock().now());
      auto& timer = state.io.provider->getTimer();
      try {
        if (tree) {
          // Queue in exactly the same mailbox. Never reopen the actor or
          // adopt sockets here. A stale receiver is a pre-entry fence.
          validateDurableDescriptor(input, route);
          auto ordered = scope->preparing.wrap(server.admitDurableEvent(state, route, ticket, false));
          co_await timer.timeoutAt(expires, kj::mv(ordered)).exclusiveJoin(revocation->whenRevoked());
          auto* root = activeRoot();
          if (!root || state.ownerDraining || residentTenantObject(state, input, route) != residentInstance) {
            refuse(Refusal::FENCED);
            co_return;
          }
          if (server.executionDraining.load(std::memory_order_acquire)) {
            refuse(Refusal::RETIRING);
            co_return;
          }
          auto slot = state.durableSlot;
          if (slot->limits->memoryState->load() == LimitCause::MEMORY) {
            refuse(Refusal::UNAVAILABLE);
            co_return;
          }
          if ((server.durableLog && !server.durableLog->ready()) || refuseDurableWalOpenForTest()) {
            refuse(Refusal::WAL_UNAVAILABLE);
            co_return;
          }
          auto credit = server.prepareSlot(slot, true);
          entry = prepareInvocation(state, work->completion->background, server, slot, input,
              document->original, kj::mv(budget), Frankenvalue(), std::move(credit), nullptr,
              endpoint.nodeOwner, kj::refcounted<RequestObserver>(), kj::addRef(*root->actor),
              kj::none, {}, false, nullptr, record->start).entry;
        } else {
          auto preparation = scope->preparing.wrap(prepareDurableAttempt(server, state, work->completion->background,
              std::move(route), ticket, scope, kj::mv(document), kj::mv(props), kj::mv(budget), kj::none, record->start));
          dispatcher = co_await timer.timeoutAt(expires, kj::mv(preparation)).exclusiveJoin(revocation->whenRevoked()
              .then([]() -> rpc::EventDispatcher::Client { KJ_FAIL_REQUIRE("execution cancellation resolved"); }));
        }
      } catch (const kj::Exception& error) {
        // The event dispatcher has not left the owner. These internal
        // failures prove that the application handler cannot have started.
        KJ_IF_SOME(detail, error.getDetail(DURABLE_COPY_RESERVATION_REFUSED)) {
          const auto resource = kj::str(detail.asChars()) == "copy-address-space"
              ? Resource::ADDRESS_SPACE : Resource::MEMORY;
          refuse(Refusal::CAPACITY, Owner::COPY, resource);
        } else if (error.getDetail(server::ThreadedWalLog::HOME_CAPACITY_DETAIL) != kj::none) {
          refuse(Refusal::CAPACITY, Owner::HOME, Resource::WAL_ENTRIES);
        } else if (error.getDetail(server::ThreadedWalLog::CLOSE_UNCONFIRMED_DETAIL) != kj::none) {
          refuse(Refusal::STORAGE_CLOSE_UNCONFIRMED);
        } else if (Admission::Clock::now() >= deadline) {
          refuse(Refusal::LEASE_EXPIRED);
        } else if (waitingThroughReset && Admission::Clock::now() >= recoveryBy) {
          refuse(Refusal::UNAVAILABLE);
        } else {
          KJ_IF_SOME(detail, error.getDetail(DURABLE_OPEN_REFUSAL)) {
            KJ_ASSERT(detail.size() == 2);
            const auto reason = static_cast<Refusal>(detail[0]);
            if (reason == Refusal::CAPACITY) refuse(reason, Owner::PROCESS, static_cast<Resource>(detail[1]));
            else refuse(reason);
          } else {
            throw;
          }
        }
        co_return;
      }
      const auto preparedAt = Admission::Clock::now();
      if (waitingThroughReset && preparedAt >= recoveryBy) {
        refuse(preparedAt >= deadline ? Refusal::LEASE_EXPIRED : Refusal::UNAVAILABLE);
        co_return;
      }
      budgetAccepted = budgetTicket != 0;
      confirmedInstance = record->start->residentInstance;
      if (tree) {
        if (record->start->canceled || preparedAt >= deadline) {
          refuse(Refusal::LEASE_EXPIRED);
          co_return;
        }
        // Point of no return. No error from here can produce a retryable
        // receipt, including a lost response or a synchronous user error.
        auto retained = kj::refcounted<DispatchExports>(kj::mv(work));
        DurableResponseMark mark([&server = server, &state = state, ticket,
                                     execution = record->start](auto completed) {
          return server.markDurableResponse(state, ticket, completed, execution.get());
        });
        const bool inlineGet = delivery.getInlineGet() && delivery.getAction().isGet();
        const bool inlineMethod = delivery.getInlineMethod() && delivery.getAction().isMethod();
        const auto cutoff = inlineGet || inlineMethod
            ? kj::min(expires, threaded::deadlineAfter(kj::MILLISECONDS)) : expires;
        auto started = startDeliveredOperation(state, kj::mv(entry), kj::mv(mark),
            record->start, delivery.getAction(), inlineGet);
        auto prepared = result.initPrepared();
        prepared.setInlineJsValues(true);
        prepared.setBudgetAccepted(true);
        prepared.setResidentInstance(confirmedInstance);
        prepared.setObjectTree(tree);
        if (started.http.get() != nullptr) {
          // Cancellation can win between the handler completing and this
          // continuation. In that case only export the revoked membrane.
          if (inlineGet && (co_await started.http->tryInline(timer, cutoff, *revocation)) &&
              !revocation->revoked()) {
            started.http->writeValue(prepared.initHttpValue());
            started.http = nullptr;
            if (retained->needsDrainTurn()) co_await kj::yield();
            prepared.setSettled(retained->finishIfIdle(*revocation, deliveredBudget));
            co_return;
          }
          auto http = state.http.kjToCapnp(kj::mv(started.http));
          if (bulk) http = kj::heap<coworkerd::native::HttpBridge>(
              kj::mv(http), bulk, coworkerd::native::HttpSide::EXECUTOR);
          auto live = capnp::membrane(kj::mv(http), retained->addRef());
          prepared.setHttp(capnp::membrane(kj::mv(live), kj::mv(revocation)));
        } else {
          kj::Own<void> replyCredit;
          const bool completed = inlineMethod &&
              (co_await started.method->tryInline(timer, cutoff, *revocation, bulk, replyCredit)) &&
              !revocation->revoked();
          if (completed && started.method->writePrimitive(prepared, delivery.getAction(), route.key.objectId)) {
            // The value was copied while replyCredit was held. Drop the
            // method before its session. DispatchExports still drains the
            // actor's waitUntil tasks and owns the original budget ticket.
            started.method = nullptr;
            started.session = kj::none;
            replyCredit = nullptr;
            if (retained->needsDrainTurn()) co_await kj::yield();
            prepared.setSettled(retained->finishIfIdle(*revocation, deliveredBudget));
            co_return;
          }
          auto js = retained->jsPolicy(kj::mv(replyCredit));
          auto publishJs = [&](auto client) {
            client = capnp::membrane(kj::mv(client), js->addRef());
            client = capnp::membrane(kj::mv(client), revocation->addRef());
            if (values.get()) client = capnp::membrane(kj::mv(client), values->addRef());
            return client;
          };
          if (completed) {
            // Only the value is capability-free. Keep the real pipeline on
            // the same reversible membrane as the session, including expiry.
            auto answer = started.method->result();
            auto value = prepared.initMethodValue();
            value.setResult(answer.getResult());
            value.setCallPipeline(publishJs(answer.getCallPipeline()));
            capnp::AnyStruct::Builder(kj::mv(value)).as<api::JsRpcPipelineInfo>().setPrimitivePipeline(
                capnp::AnyStruct::Reader(kj::mv(answer)).as<api::JsRpcPipelineInfo>().getPrimitivePipeline());
          } else {
            prepared.setMethod(publishJs(rpc::JsRpcTarget::Client(kj::mv(started.method))));
          }
          prepared.setSession(publishJs(kj::mv(KJ_REQUIRE_NONNULL(started.session))));
        }
        co_return;
      }
      if (confirmedInstance) {
        auto root = state.durableRoots.find(ticket.tree);
        if (root != state.durableRoots.end() && acceptsObjectAction(root->second, !!state.wal)) {
          if (!receivers) receivers = std::make_unique<ObjectReceivers>();
          if (receivers->remember(ticket.tree, state)) confirmedTree = ticket.tree;
        }
      }
    }
    auto prepared = result.initPrepared();
    prepared.setInlineJsValues(true);
    // Either grant has the same lifetime, cancellation and value boundaries.
    auto publish = [&](auto client) {
      auto retained = capnp::membrane(kj::mv(client),
          kj::refcounted<DispatchExports>(kj::mv(work)));
      client = capnp::membrane(kj::mv(retained), kj::mv(revocation));
      if (values.get() != nullptr) client = capnp::membrane(kj::mv(client), kj::mv(values));
      return client;
    };
    KJ_IF_SOME(http, directHttp) {
      prepared.setDirectMessages(record->start->upgrade.directMessages);
      if (httpReady && confirmedInstance == residentInstance) prepared.setResidentHttpReady(true);
      // Any imported props own their own copy of the codec. Do not propagate
      // it to every body, acknowledgement and upgrade callback.
      values = nullptr;
      prepared.setHttp(publish(kj::mv(http)));
    } else {
      prepared.setDispatcher(publish(kj::mv(dispatcher)));
    }
    prepared.setBudgetAccepted(budgetAccepted);
    prepared.setObjectTree(confirmedTree);
    if (confirmedInstance != 0) prepared.setResidentInstance(confirmedInstance);
  }

  kj::Promise<void> observeDrain(ObserveDrainContext context) override {
    KJ_REQUIRE(!observingDrain, "native execution drain observer already registered");
    observingDrain = true;
    auto observer = context.getParams().getObserver();
    context.releaseParams();
    // The node starts the drain observer after publishing the session in its
    // directory. A route lookup on another socket can now safely name it.
    auto peer = state.executionPeers.find({endpoint.nodeOwner, endpoint.nodeIncarnation});
    if (peer != state.executionPeers.end() && peer->second.endpoint == endpoint) {
      peer->second.settlePublication(true);
    }
    auto draining = server.whenExecutionDraining(endpoint.sessionIncarnation);
    KJ_IF_SOME(local, state.ownerDrain) {
      draining = kj::mv(draining).exclusiveJoin(local.addBranch());
    }
    co_await draining;
    auto notification = observer.drainingRequest();
    endpoint.write(notification.initEndpoint());
    co_await notification.send();
  }

  kj::Promise<void> cancel(CancelContext context) override {
    using Disposition = threaded::rpc::NativeExecutionCancelDisposition;
    const auto attempt = context.getParams().getAttempt();
    auto result = context.getResults();
    result.setAttempt(attempt);
    auto at = attempts->find(attempt.getSequence());
    if (ExecutionEndpoint::read(attempt.getEndpoint()) != endpoint || at == attempts->end() ||
        at->second->invocationId != attempt.getInvocationId()) {
      result.setDisposition(Disposition::UNKNOWN);
      return kj::READY_NOW;
    }
    auto& record = *at->second;
    record.start->canceled = true;
    result.setDisposition(record.start->began ? Disposition::EXECUTED : Disposition::BEFORE_EXECUTION);
    record.abort->cancel(KJ_EXCEPTION(DISCONNECTED, "native execution attempt canceled"));
    return kj::READY_NOW;
  }

private:
  ThreadedServer& server;
  ThreadState& state;
  ThreadedServer::OrdinaryOwner* const owner;
  const ExecutionEndpoint endpoint;
  std::shared_ptr<ExecutionAbort> session;
  std::shared_ptr<ExecutionAttemptRegistry> attempts = std::make_shared<ExecutionAttemptRegistry>();
  std::shared_ptr<coworkerd::native::BulkTransport> bulk;
  kj::Own<ExecutionTransportCredit> firstOrdinaryOpen;
  std::unique_ptr<ObjectReceivers> receivers;
  uint64_t lastSequence = 0;
  bool observingDrain = false;
};

class ObservedExecutionWriter final: public capnp::MessageStream {
public:
  explicit ObservedExecutionWriter(kj::AsyncIoStream& socket): stream(socket) {}

  kj::Promise<kj::Maybe<capnp::MessageReaderAndFds>> tryReadMessage(
      kj::ArrayPtr<kj::OwnFd> fds, capnp::ReaderOptions options, kj::ArrayPtr<capnp::word> scratch) override {
    return stream.tryReadMessage(fds, options, scratch);
  }

  kj::Promise<void> writeMessage(kj::ArrayPtr<const int> fds,
      kj::ArrayPtr<const kj::ArrayPtr<const capnp::word>> segments) override {
    const auto size = capnp::computeSerializedSizeInWords(segments) * sizeof(capnp::word);
    return observe(stream.writeMessage(fds, segments), size, size, framing(segments, size));
  }

  kj::Promise<void> writeMessages(kj::ArrayPtr<kj::ArrayPtr<const kj::ArrayPtr<const capnp::word>>> messages) override {
    size_t batch = 0, largest = 0, tables = 0;
    for (auto segments: messages) {
      const auto size = capnp::computeSerializedSizeInWords(segments) * sizeof(capnp::word);
      batch += size;
      largest = kj::max(largest, size);
      tables += framing(segments, size);
    }
    return observe(stream.writeMessages(messages), batch, largest, tables);
  }

  kj::Maybe<int> getSendBufferSize() override { return stream.getSendBufferSize(); }
  kj::Promise<void> end() override { return stream.end(); }
  kj::Maybe<kj::Function<void(size_t, size_t, size_t)>> sample;

private:
  static size_t framing(kj::ArrayPtr<const kj::ArrayPtr<const capnp::word>> segments, size_t size) {
    for (auto segment: segments) size -= segment.asBytes().size();
    return size;
  }

  kj::Promise<void> observe(kj::Promise<void> write, size_t active, size_t largest, size_t tables) {
    KJ_IF_SOME(record, sample) { record(active, largest, tables); }
    return write.attach(kj::defer([this, active, largest, tables] {
      KJ_IF_SOME(record, sample) { record(active, largest, tables); }
    }));
  }

  capnp::AsyncIoMessageStream stream;
};

std::array<kj::byte, 2> registrationUnavailableReceipt(
    RegistrationUnavailableCause cause = RegistrationUnavailableCause::UNSPECIFIED) {
  return {'U', static_cast<kj::byte>(cause)};
}

kj::Promise<void> ThreadedServer::serveExecutionSocket(
    ThreadState& state, IncomingExecutionSocket incoming, OrdinaryOwner* ordinary, Thread* home) {
  auto stream = state.io.lowLevelProvider->wrapSocketFd(kj::mv(incoming.socket)).attach(kj::mv(incoming.credit));
  auto endpoint = std::move(incoming.endpoint);
  const auto peer = std::pair(endpoint.nodeOwner, endpoint.nodeIncarnation);
  try {
    auto sendEndpoint = [&](kj::byte decision, ExecutionEndpoint confirmed) -> kj::Promise<bool> {
      using Result = DurableRegistrationHandoff::Result;
      auto& registration = incoming.durableRegistration;
      uint64_t databaseBinding = 0;
      bool staged = false;
      if (registration) {
        const auto placement = registration->stage(confirmed.sessionIncarnation);
        if (placement == Result::UNAVAILABLE) {
          const auto refusal = registrationUnavailableReceipt();
          co_await stream->write(kj::arrayPtr(refusal.data(), refusal.size()));
          co_return false;
        }
        if (placement == Result::STAGED) {
          staged = true;
          databaseBinding = registration->databaseBinding;
          if (databaseBinding != 0) ++state.executionPeers.at(peer).databaseHints[databaseBinding];
        }
      }
      bool sent = false;
      KJ_DEFER(if (databaseBinding != 0) {
        auto current = state.executionPeers.find(peer);
        if (current != state.executionPeers.end() && current->second.endpoint == confirmed)
          current->second.finishDatabaseHint(databaseBinding, sent);
      });
#ifdef COWORKERD_ORDINARY_TEST_BUILD
      if (decision == 'H' && databaseBinding != 0) {
        KJ_IF_SOME(gate, databaseHintWriteForTest) { co_await gate(false); }
      }
#endif
      // A peer may submit Open on the existing RPC socket as soon as it
      // receives H. Install the claim and guard before writing either byte.
      capnp::MallocMessageBuilder reply;
      auto receipt = reply.initRoot<threaded::rpc::NativeExecutionEndpoint>();
      confirmed.write(receipt);
      if (decision == 'A' && ordinary != nullptr) {
        auto& resident = ordinary->resident;
        if (resident && resident->reusableOrdinary() && resident->worker != kj::none &&
            resident->ordinaryBindings != kj::none) {
          receipt.setRegistrationResident(resident->instance);
        }
      }
      co_await stream->write(kj::arrayPtr(&decision, 1));
      co_await capnp::writeMessage(*stream, reply);
      sent = true;
#ifdef COWORKERD_ORDINARY_TEST_BUILD
      if (decision == 'H' && databaseBinding != 0) {
        KJ_IF_SOME(gate, databaseHintWriteForTest) { co_await gate(true); }
      }
#endif
      if (staged) registration->finish(true);
      co_return true;
    };
    if (incoming.residentHttp) {
      auto existing = state.executionPeers.find(peer);
      if (!ordinary || existing == state.executionPeers.end() || existing->second.endpoint != endpoint) co_return;
      auto& owner = existing->second;
      auto plan = owner.httpPlan;
      if (!plan || owner.httpConnected || !owner.httpLifetime || plan->instance != incoming.residentHttp ||
          plan->generation != endpoint.ownerIncarnation || plan->cookie != endpoint.sessionIncarnation ||
          plan->nodeOwner != endpoint.nodeOwner || !ordinary->resident ||
          ordinary->resident->instance != plan->instance) co_return;
      owner.httpConnected = true;
      // One attachment per session. On failure all later Opens on this
      // session continue on the ordinary transport until it is replaced.
      auto lifetime = owner.httpLifetime;
      co_await serveResidentHttp(*this, state, *ordinary, std::move(plan), kj::mv(stream))
          .exclusiveJoin(ExecutionAbort::watch(lifetime));
      co_return;
    }
    auto [at, fresh] = state.executionPeers.try_emplace(peer, endpoint);
    if (!fresh) {
      if (incoming.reuseRegisteredSession) {
        const auto existing = at->second.endpoint;
        auto disconnected = stream->whenWriteDisconnected().then([] { return false; });
        const bool published = co_await at->second.published.addBranch().exclusiveJoin(kj::mv(disconnected));
        auto current = state.executionPeers.find(peer);
        if (!published || current == state.executionPeers.end() || current->second.endpoint != existing) {
          const auto refusal = registrationUnavailableReceipt();
          co_await stream->write(kj::arrayPtr(refusal.data(), refusal.size()));
          co_return;
        }
        // The same owner authenticates this route against its current peer.
        // No RPC system or invocation is created on the lookup socket.
        co_await sendEndpoint('H', existing);
        co_return;
      }
      const auto refusal = registrationUnavailableReceipt();
      co_await stream->write(kj::arrayPtr(refusal.data(), refusal.size()));
      co_return;
    }
    KJ_DEFER({
      if (state.durableHome != 0) closeDurableRegistrationSession(state.durableHome, endpoint.sessionIncarnation);
      at->second.settlePublication(false);
      state.executionPeers.erase(at);
      if (state.ownerDraining) {
        if (ordinary) wakeOwner(*ordinary);
        if (home) wake(home->wake);
      }
    });
    endpoint.sessionIncarnation = ++nextExecutionSession;
    KJ_REQUIRE(endpoint.sessionIncarnation != 0, "native execution session incarnation exhausted");
    at->second.endpoint.sessionIncarnation = endpoint.sessionIncarnation;
    if (!(co_await sendEndpoint('A', endpoint))) co_return;
    capnp::ReaderOptions options;
    options.traversalLimitInWords = ORDINARY_RPC_WORDS;
    auto closed = std::make_shared<ExecutionAbort>();
    at->second.httpLifetime = closed;
    at->second.endCalls = [closed] {
      closed->cancel(KJ_EXCEPTION(DISCONNECTED, "the tenant was deleted"));
    };
    auto bulk = std::make_shared<coworkerd::native::BulkTransport>(stream->getFd(),
        [this](size_t bytes, bool) -> kj::Own<void> {
      if (durableAdmission) {
        const server::DurableAdmission::Resources amount{.memory = bytes};
        auto credit = kj::heap<ExecutionTransportCredit>([this, amount] {
          std::lock_guard lock(durableRoutingMutex);
          durableAdmission->releaseAuxiliary(amount);
        });
        std::lock_guard lock(durableRoutingMutex);
        if (!durableAdmission->reserveAuxiliary(amount))
          kj::throwRecoverableException(KJ_EXCEPTION(OVERLOADED, "durable native bulk memory"));
        credit->held = true;
        return credit;
      }
      auto credit = kj::heap<ExecutionTransportCredit>([resources = resources, bytes] {
        resources->change(bytes, 0, 0, 0);
      });
      if (!reserveOrdinaryBytes(bytes))
        kj::throwRecoverableException(KJ_EXCEPTION(OVERLOADED, "ordinary native bulk memory"));
      credit->held = true;
      return credit;
    });
    capnp::BufferedMessageStream plain(*stream, capnp::IncomingRpcMessage::getShortLivedCallback());
    std::optional<ObservedExecutionWriter> observed;
    std::optional<threaded::SessionReadBoundary> boundary;
    std::optional<capnp::TwoPartyVatNetwork> network;
    if (getenv("COWORKERD_NATIVE_SHARED_WRITE_TRACE_FOR_TEST") != nullptr) {
      observed.emplace(*stream);
      boundary.emplace(*observed, [&network] { return network->getCurrentQueueCount() != 0; });
      network.emplace(*boundary, capnp::rpc::twoparty::Side::SERVER, options);
      observed->sample = kj::Function<void(size_t, size_t, size_t)>(
          [&network, endpoint, bulk, trace = coworkerd::native::WireTrace{}](
              size_t active, size_t largest, size_t framing) mutable {
        trace.record("child", endpoint.processGeneration, endpoint.owner, endpoint.sessionIncarnation,
            bulk->writeCredits(), network->getCurrentQueueSize(), active, largest, framing);
      });
    } else {
      boundary.emplace(plain, [&network] { return network->getCurrentQueueCount() != 0; });
      network.emplace(*boundary, capnp::rpc::twoparty::Side::SERVER, options);
    }
    // Already-produced bytes need not wait for JS to return to the event loop. Keep a
    // single ordered writer; never bypass a blocked write or the session's read boundary.
    bulk->flushIfIdle = kj::Function<void()>([&network] {
      // Don't pull a large backlog of unrelated responses into a JS callback's CPU budget.
      if (network->getCurrentQueueSize() <= coworkerd::native::BulkTransport::BODY_WRITE_BYTES) {
        network->flushQueuedIfIdle();
      }
    });
    KJ_DEFER(bulk->flushIfIdle = kj::none);
    auto rpc = capnp::makeRpcServer(*network, capnp::Capability::Client(
        kj::heap<RegisteredExecutionBootstrap>(
            *this, state, ordinary, endpoint, closed, bulk,
            kj::mv(incoming.firstOrdinaryOpen))));
    KJ_DEFER({
      if (observed) observed->sample = kj::none;
      closed->cancel(KJ_EXCEPTION(DISCONNECTED, "native execution session closed"));
    });
    co_await network->onDisconnect();
  } catch (const kj::Exception& error) {
    if (error.getType() != kj::Exception::Type::DISCONNECTED)
      KJ_LOG(INFO, "native execution session registration ended");
  }
}

kj::Promise<void> DurableBootstrap::startEvent(StartEventContext context) {
  auto params = context.getParams();
  KJ_REQUIRE(!params.getFromPersistentStub() && !params.getFromHandoff(),
      "unsupported durable test event origin");
  try {
    KJ_REQUIRE(!scope->ended, "durable session ended before its event was prepared");
    const auto ticket = params.getBudgetTicket();
    auto dispatcher = co_await scope->preparing.wrap(prepare(kj::str(params.getCfBlobJson()),
        Frankenvalue(), server.retainDurableBudget(ticket)));
    auto result = context.getResults();
    result.setDispatcher(kj::mv(dispatcher));
    result.setBudgetAccepted(ticket != 0);
    if (accepted->isWaiting()) accepted->fulfill();
  } catch (const kj::Exception &error) {
    reportDurableFailureForTest("event preparation", error);
    throw;
  }
}

kj::Promise<void> DurableBootstrap::startNativeEvent(StartNativeEventContext context) {
  auto params = context.getParams();
  try {
    KJ_REQUIRE(!scope->ended, "durable session ended before its event was prepared");
    const auto ticket = params.getBudgetTicket();
    auto dispatcher = co_await scope->preparing.wrap(prepare(
        kj::str(params.getCfBlobJson()), readNativeProps(state, params.getCoworkerdProps()),
        server.retainDurableBudget(ticket)));
    auto result = context.getResults();
    result.setDispatcher(kj::mv(dispatcher));
    result.setBudgetAccepted(ticket != 0);
    if (accepted->isWaiting()) accepted->fulfill();
  } catch (const kj::Exception &error) {
    reportDurableFailureForTest("native event preparation", error);
    throw;
  }
}

kj::Promise<void> Dispatcher::jsRpcSession(JsRpcSessionContext context) {
  KJ_REQUIRE(!used, "one event per invocation");
  used = true;
  capnp::MallocMessageBuilder arena;
  auto input = decodeJson(descriptor, arena);
  KJ_REQUIRE(!flag(input, "trial"), "a trial load cannot start an RPC session");
  bool coldLoaded = false;
  std::shared_ptr<Slot> slot;
  std::shared_ptr<ResourcePreparation> preparation;
  std::shared_ptr<TenantPermit> tenant;
  bool capacity = false;
  bool tenantCapacity = false;
  kj::Maybe<kj::Exception> loadFailure;
  try {
    tenant = server.admitTenant(input);
    slot = co_await server.getWorker(input, state, coldLoaded,
        execution ? execution->residentInstance : 0);
    preparation = server.prepareSlot(slot);
  } catch (const kj::Exception &error) {
    if (error.getDetail(CAPACITY_DETAIL) != kj::none) {
      capacity = true;
      const auto detail = KJ_REQUIRE_NONNULL(error.getDetail(CAPACITY_DETAIL));
      tenantCapacity = detail.size() == 1 && detail[0] == 1;
    } else
      loadFailure = error.clone();
  }
  if (capacity) {
    const auto scope = tenantCapacity ? CapacityScope::TENANT : CapacityScope::PROCESS;
    co_await server.confirmCapacity(input, state, scope);
    kj::throwRecoverableException(capacityError(scope));
  }
  KJ_IF_SOME(error, loadFailure) {
    auto stage = threaded::LoadStage::LOAD;
    KJ_IF_SOME(detail, error.getDetail(LOAD_STAGE_DETAIL)) {
      if (detail.size() == 1) stage = static_cast<threaded::LoadStage>(detail[0]);
    }
    co_await server.confirmDecision(input, state, "load-rejected", error.getDescription(), stage);
    kj::throwRecoverableException(error.clone());
  }
  auto prepared = prepareInvocation(state, background, server, slot, input, descriptor, kj::mv(budgetLifetime), kj::mv(props),
      std::move(preparation), std::move(tenant), execution ? execution->nodeOwner : 0);
  watchRequestLease(prepared.invocation->measurement, kj::mv(lease));
  auto identity = invocationIdentity(*slot, input);
  if (execution) execution->begin();
  startBoundRpcSession(context.getResults(),
      kj::mv(prepared.entry).attach(kj::mv(prepared.invocation)), std::move(slot),
      kj::mv(identity));
}

// Response::send() can run inside the same JS turn that allocated a large
// object, before the turn's final limit check. Check before committing headers.
class LimitedResponse final: public kj::HttpService::Response {
 public:
  LimitedResponse(kj::HttpService::Response &inner, InvocationState &invocation,
      ExecutionStart* candidate = nullptr, ExecutionStart* fixed = nullptr)
      : inner(inner), invocation(invocation), candidate(candidate), fixed(fixed) {}
  kj::Own<kj::AsyncOutputStream> send(uint status,
      kj::StringPtr text,
      const kj::HttpHeaders &headers,
      kj::Maybe<uint64_t> length) override {
    check();
    auto& response = KJ_REQUIRE_NONNULL(inner);
    if (fixed && status >= 200 && status != 204 && status != 205 && status != 304) {
      KJ_IF_SOME(size, length) {
        if (size > 0 && size <= coworkerd::native::BulkTransport::BODY_WRITE_BYTES) {
          KJ_IF_SOME(reply, fixed->upgrade.reply) {
            inner = kj::none;
            return kj::heap<coworkerd::native::BodyOutput>(
                kj::mv(reply), status, text, headers, size, fixed->bulk);
          }
        }
      }
    }
    return response.send(status, text, headers, length);
  }
  kj::Own<kj::WebSocket> acceptWebSocket(const kj::HttpHeaders &headers) override {
    check();
    auto& response = KJ_REQUIRE_NONNULL(inner);
    inner = kj::none;
    if (candidate) {
      bool managed = false;
      constexpr auto marker = LegacyHibernationManagerImpl::NODE_SOCKET_HEADER;
      headers.forEach([&](kj::StringPtr name, kj::StringPtr) {
        if (strcasecmp(name.cStr(), marker.cStr()) == 0) managed = true;
      });
      if (!managed && candidate->upgrade.client != kj::none) {
        auto socket = coworkerd::native::OrdinarySocket::open(
            candidate->upgrade, headers, candidate->bulk);
        // A pass-through response also uses acceptWebSocket(). Only the
        // local pair signal can transfer the foreground claim. Retain
        // nothing here if the socket already went away before that signal.
        auto holder = std::make_shared<Endpoint>();
        accepted = holder;
        return kj::mv(socket).attach(std::move(holder));
      }
    }
    return response.acceptWebSocket(headers);
  }
  bool transferLocalPair(ExecutionStart& start, std::shared_ptr<Slot> original) {
    auto live = accepted.lock();
    if (!live || start.ordinary == nullptr) return false;
    auto& pin = start.exports->endpointPin();
    KJ_REQUIRE(!pin && !live->pin, "duplicate ordinary endpoint registration");
    pin = start.ordinary->retainEndpoint(std::move(original));
    live->pin = pin;
    return true;
  }

 private:
  struct Endpoint {
    std::shared_ptr<void> pin;
  };
  void check() {
    auto &limits = *invocation.slot->limits;
    if (v8::Isolate::TryGetCurrent() == limits.memory->isolate) limits.memory->observe();
    auto cause = limits.memoryState->load() == LimitCause::MEMORY
        ? LimitCause::MEMORY
        : invocation.measurement.limitCause.load();
    if (cause != LimitCause::NONE) kj::throwRecoverableException(limitException(cause));
  }
  kj::Maybe<kj::HttpService::Response&> inner;
  InvocationState &invocation;
  ExecutionStart* candidate;
  ExecutionStart* fixed;
  std::weak_ptr<Endpoint> accepted;
};

// The original request identity, waitUntil set, limit accounting and abort
// signal last through the real Worker result, including on cancellation.
static kj::Promise<void> runHttpEntry(ThreadState& state, kj::TaskSet& background,
    PreparedInvocation prepared, kj::HttpMethod method, kj::StringPtr url,
    const kj::HttpHeaders& headers, kj::AsyncInputStream& body, LimitedResponse& checkedResponse,
    Invocation* direct = nullptr) {
  auto &invocation = prepared.invocation;
  auto &entry = prepared.entry;
  kj::Maybe<kj::Exception> failure;
  // workerd's request() returns once the response body is sent; a client that
  // goes away cancels this coroutine. Either ends the response for the drain
  // limit (RequestLimits::limitDrain).
  try {
    OpenResponse response(invocation->measurement);
    co_await entry->request(method, url, headers, body, checkedResponse);
  } catch (const kj::Exception &error) {
    failure = error.clone();
  }
  if (direct) {
    direct->httpCause = invocation->slot->limits->memoryState->load() == LimitCause::MEMORY
        ? LimitCause::MEMORY : invocation->measurement.limitCause.load();
  }
  KJ_IF_SOME(error, failure) {
    // The library converts native refusals to JS errors. Preserve the refusal
    // recorded by our own channels, without interpreting application messages.
    KJ_IF_SOME(feature, invocation->measurement.unsupportedFeature) {
      // Keep only the native feature name. Never classify application text.
      if (direct && feature.size() <= coworkerd::resident_http::MAX_FEATURE)
        direct->httpUnsupported = kj::str(feature);
      unsupported(feature);
    }
    kj::throwRecoverableException(kj::mv(error));
  }
  // Return the HTTP result at body completion, so a chunked writer can send
  // EOF and ingress can start the shared drain. The incoming request retains
  // its budget capability while background work runs. The connection keeps
  // pumping the call thread and its teardown still has a bounded backstop.
  if (invocation->measurement.requestLeaseEnded == kj::none) {
    co_await settleBackground(state.io.provider->getTimer(), background);
  }
}

struct ResidentHttpReply final : kj::HttpService::Response {
  const uint64_t& starts;
  ResidentHttpReply(kj::AsyncIoStream& stream, const uint64_t& n) : starts(n), stream(stream) {}
  bool sent = false;

  kj::Own<kj::AsyncOutputStream> send(uint status, kj::StringPtr text, const kj::HttpHeaders& headers,
                                      kj::Maybe<uint64_t> length = kj::none) override {
    KJ_REQUIRE(!sent && status <= UINT16_MAX, "invalid or duplicate wire response");
    expected = length.orDefault(UINT64_MAX);
    KJ_REQUIRE(length == kj::none || expected != UINT64_MAX, "reserved wire length");
    prefix.resize(FRAME_HEADER);
    // Piggyback evidence on the first response. No additional frame or wait.
    putNumber(starts);
    putNumber(static_cast<uint16_t>(status));
    putNumber(expected);
    putString(text);
    headers.forEach([this](kj::StringPtr name, kj::StringPtr value) {
      KJ_REQUIRE(name.size() != 0, "empty wire header name");
      putString(name);
      putString(value);
    });
    putNumber(uint16_t(0));
    sent = true;
    if (prefix.size() > FRAME_HEADER + MAX_PAYLOAD) {
      // A large response is already known to need more than one write.
      // Start it now, even if the first body byte depends on the client.
      flush = writeLargeHead().eagerlyEvaluate(nullptr);
    } else {
      framePrefix(0);
      deferFlush();
    }
    return kj::heap<Body>(*this);
  }

  kj::Own<kj::WebSocket> acceptWebSocket(const kj::HttpHeaders&) override {
    KJ_FAIL_REQUIRE("wire HTTP does not support WebSocket upgrades");
  }

  kj::Promise<void> finish() {
    KJ_REQUIRE(sent && !writing && !finished, "missing or incomplete wire response");
    KJ_REQUIRE(expected == UINT64_MAX || written == expected, "short wire response");
    finished = true;
    if (held) {
      flush = kj::none;
    } else {
      KJ_IF_SOME(started, flush) { co_await kj::mv(started); }
      flush = kj::none;
    }
  }

  kj::Promise<void> terminal(kj::ArrayPtr<const kj::byte> footer) {
    if (held) {
      flush = kj::none;
      held = false;
      if (prefix.size() + footer.size() <= coworkerd::resident_http::MAX_PART) {
        prefix.addAll(footer);
        co_return co_await stream.write(prefix.asPtr());
      }
      co_await stream.write(prefix.asPtr());
    } else {
      KJ_IF_SOME(started, flush) { co_await kj::mv(started); }
    }
    co_await stream.write(footer);
  }

 private:
  void deferFlush() {
    held = true;
    flush = kj::evalLast([this]() -> kj::Promise<void> {
      held = false;
      co_await stream.write(prefix.asPtr());
      prefix.resize(FRAME_HEADER);
    }).eagerlyEvaluate(nullptr);
  }

  using Bytes = kj::ArrayPtr<const kj::byte>;
  using Pieces = kj::ArrayPtr<const Bytes>;
  static constexpr size_t FRAME_HEADER = 5;
  static constexpr size_t MAX_HEADERS = coworkerd::resident_http::MAX_RESPONSE_HEAD;
  static constexpr size_t MAX_PAYLOAD = coworkerd::resident_http::FRAME_PAYLOAD;

  kj::Promise<void> writeLargeHead() {
    auto rest = prefix.asPtr().slice(FRAME_HEADER);
    while (rest.size()) {
      const auto n = static_cast<uint32_t>(kj::min(rest.size(), MAX_PAYLOAD));
      kj::byte header[FRAME_HEADER];
      header[0] = rest.size() > n ? 'h' : 'H';
      std::memcpy(header + 1, &n, sizeof(n));
      Bytes parts[] = {kj::arrayPtr(header, FRAME_HEADER), rest.first(n)};
      co_await stream.write(kj::arrayPtr(parts, 2));
      rest = rest.slice(n);
    }
    // Do not retain the large metadata buffer for a long-lived stream.
    prefix = kj::Vector<kj::byte>(FRAME_HEADER);
    prefix.resize(FRAME_HEADER);
  }

  struct Body final : kj::AsyncOutputStream {
    explicit Body(ResidentHttpReply& reply) : reply(reply) {}
    kj::Promise<void> write(Bytes bytes) override { return reply.writeBatch(bytes, {}); }
    kj::Promise<void> write(Pieces pieces) override { return reply.writeBatch({}, pieces); }
    kj::Promise<void> whenWriteDisconnected() override { return reply.stream.whenWriteDisconnected(); }
    ResidentHttpReply& reply;
  };

  // send() borrows the header strings only for the duration of the call.
  template <typename T>
  void putNumber(T n) {
    const auto pos = prefix.size();
    KJ_REQUIRE(pos + sizeof(n) <= FRAME_HEADER + MAX_HEADERS, "wire headers too large");
    prefix.resize(pos + sizeof(n));
    std::memcpy(prefix.begin() + pos, &n, sizeof(n));
  }

  void putString(kj::StringPtr value) {
    KJ_REQUIRE(value.size() <= MAX_HEADERS, "wire string too large");
    if (value.size() < UINT16_MAX) {
      putNumber(static_cast<uint16_t>(value.size()));
    } else {
      putNumber(uint16_t{UINT16_MAX});
      putNumber(static_cast<uint32_t>(value.size()));
    }
    KJ_REQUIRE(value.size() <= FRAME_HEADER + MAX_HEADERS - prefix.size(), "wire headers too large");
    prefix.addAll(value.asBytes());
  }

  Bytes framePrefix(size_t bodyBytes) {
    const auto meta = prefix.size() - FRAME_HEADER;
    const auto length = static_cast<uint32_t>(meta + bodyBytes);
    prefix[0] = meta == 0 ? 'B' : 'H';
    std::memcpy(prefix.begin() + 1, &length, sizeof(length));
    return prefix.asPtr();
  }

  kj::Promise<void> writeBatch(Bytes bytes, Pieces pieces) {
    KJ_REQUIRE(!writing && !finished, "invalid wire write");
    // A canceled or failed write leaves the frame boundary uncertain. Keep
    // writing set in that case so even a caught error prevents a clean finish.
    while (!bytes.size() && pieces.size()) {
      bytes = pieces[0];
      pieces = pieces.slice(1);
    }
    if (!bytes.size()) co_return;
    writing = true;
    if (held) {
      KJ_REQUIRE(written == 0, "extra bytes after complete response");
      held = false;
      flush = kj::none;
    } else {
      KJ_IF_SOME(started, flush) { co_await kj::mv(started); }
      flush = kj::none;
    }
    while (bytes.size() || pieces.size()) {
      // Gather the prefix and first body slices in one write without waiting
      // for future chunks. Both the payload and the iovec count are bounded.
      Bytes parts[16];
      size_t count = 1;
      size_t size = 0;
      const auto room = MAX_PAYLOAD - (prefix.size() - FRAME_HEADER);
      if (room == 0) {
        // No part of the input has been consumed yet.
        co_await stream.write(framePrefix(0));
        prefix.resize(FRAME_HEADER);
        continue;
      }
      while (count < 16 && size < room) {
        if (!bytes.size()) {
          if (!pieces.size()) break;
          bytes = pieces[0];
          pieces = pieces.slice(1);
          if (!bytes.size()) continue;
        }
        const auto n = kj::min(bytes.size(), room - size);
        parts[count++] = bytes.first(n);
        bytes = bytes.slice(n);
        size += n;
      }
      if (size == 0) break;
      KJ_REQUIRE(size <= expected - written, "wire response exceeds Content-Length");
      parts[0] = framePrefix(size);
      if (written == 0 && size == expected && size <= 1024) {
        // Only keep a whole, known-size body already supplied by this write.
        // Copy borrowed slices before resolving the application's write.
        KJ_REQUIRE(bytes.size() == 0);
        for (auto remaining : pieces) KJ_REQUIRE(remaining.size() == 0);
        for (size_t i = 1; i < count; ++i) prefix.addAll(parts[i]);
        written = size;
        deferFlush();
        break;
      }
      co_await stream.write(kj::arrayPtr(parts, count));
      written += size;
      prefix.resize(FRAME_HEADER);
    }
    writing = false;
  }

  kj::AsyncIoStream& stream;
  kj::Vector<kj::byte> prefix{256};
  uint64_t expected = UINT64_MAX;
  uint64_t written = 0;
  bool writing = false;
  bool finished = false;
  bool held = false;
  kj::Maybe<kj::Promise<void>> flush;  // Destroy before prefix on cancellation.
};

struct WireShape {
  uint64_t starts = 0;
  uint64_t refused = 0;
  std::shared_ptr<InstalledPlan> installed;
};

static kj::Promise<void> wireCall(ThreadedServer& server, ThreadState& state, ThreadedServer::OrdinaryOwner& owner,
                                  uint64_t generation, uint64_t instance, uint64_t nodeOwner, WireShape& shape,
                                  kj::AsyncIoStream& stream, kj::ArrayPtr<char> packet) {
  using Outcome = coworkerd::resident_http::Outcome;
  auto refuse = [&](Outcome reason) -> kj::Promise<void> {
    ++shape.refused;
    const kj::byte no[] = {static_cast<kj::byte>(reason), 0, 0, 0, 0};
    co_await stream.write(kj::arrayPtr(no, 5));
  };
  auto p = packet.begin();
  auto end = packet.end();
  auto next = [&]() -> kj::StringPtr {
    uint16_t n;
    KJ_REQUIRE(end - p >= 2);
    memcpy(&n, p, 2);
    p += 2;
    KJ_REQUIRE(end - p >= n);
    auto s = p - 1;
    memmove(s, p, n);
    s[n] = 0;
    p += n;
    KJ_REQUIRE(memchr(s, 0, n) == nullptr);
    return kj::StringPtr(s, n);
  };
  uint64_t to;
  KJ_REQUIRE(end - p >= 8);
  memcpy(&to, p, 8);
  p += 8;
  KJ_REQUIRE(to == instance && instance != 0);
  KJ_REQUIRE(end - p >= 3);
  uint16_t n;
  memcpy(&n, p, 2);
  KJ_REQUIRE(n == 85 && end - p >= 87 && p[2] == '@');
  auto descriptor = kj::arrayPtr(p + 2, n);
  p += 87;
  auto url = next();
  KJ_REQUIRE(url.startsWith("http://") && url.size() > 7);
  kj::HttpHeaders headers(*state.headers);
  while (p < end) {
    auto name = next();
    KJ_REQUIRE(name.size() != 0);
    headers.addPtrPtr(name, next());
  }
  KJ_REQUIRE(!headers.isWebSocket());
  const auto copy = state.ordinaryCopy.substr(0, 64);
  auto& resident = owner.resident;
  kj::Own<JsonDoc> doc;
  PlanCall call;
  {
    auto& plan = *shape.installed;
    uint64_t key;
    memcpy(&key, descriptor.begin() + 1, 8);
    memcpy(&call.deadline, descriptor.begin() + 9, 8);
    memcpy(&call.limit, descriptor.begin() + 17, 4);
    auto hex = std::string_view(descriptor.begin() + 21, 64);
    if (key != plan.cookie || plan.generation != generation || plan.nodeOwner != nodeOwner ||
        plan.instance != instance || plan.copy != copy || resident.get() == nullptr ||
        !resident->reusableOrdinary() || resident->instance != instance ||
        resident->planRevision != plan.revision || resident->worker == kj::none ||
        resident->ordinaryBindings == kj::none ||
        call.limit != plan.installedLimit || !PlanCall::lowerHex(hex) || hex.substr(0, 32) == hex.substr(32)) {
      co_return co_await refuse(Outcome::RETIRED);
    }
    call.plan = &plan;
    std::memcpy(call.tokens.data(), hex.data(), call.tokens.size());
    if (headers.get(state.placementCallId) != kj::none) {
      doc = call.materialize();
      KJ_REQUIRE(text(doc->get(), "invocationId") == call.id && text(doc->get(), "treeId") == call.tree &&
                 text(doc->get(), "dispatchReceipt") == call.receipt);
    }
  }
  auto usable = [&]() {
    return server.ready.load() && !server.executionDraining.load() && !state.ownerDraining &&
           owner.generation == generation && owner.accepting() && !owner.shrinking;
  };
  const uint64_t bytes = packet.size() + sizeof(ExecutionStart) + ThreadedServer::waitingOpenRecordBytes();
  // One RUN. Join and local retirement are serialized. No wait for ingress approval.
  Outcome admission = Outcome::CAPACITY;
  const bool pressure = server.ordinaryRssRefusal();
  {
    std::lock_guard lock(owner.mailboxMutex);
    if (!usable()) admission = Outcome::RETIRED;
    else if (call.deadline <= nowNs() / 1000000) admission = Outcome::EXPIRED;
    else if (!pressure && server.reserveOrdinaryBytes(bytes)) {
      server.claimOrdinaryAttemptLocked(owner);
      admission = Outcome::COMPLETE;
    }
  }
  if (coworkerd::resident_http::refused(admission)) co_return co_await refuse(admission);
  KJ_DEFER({
    std::lock_guard lock(owner.mailboxMutex);
    server.resources->change(bytes, 0, 0, 0);
    server.settleOrdinaryAttemptLocked(owner, nowNs());
  });
  kj::TaskSet background(state.errors);
  kj::NullStream body;
  ResidentHttpReply reply(stream, shape.starts);
  Outcome outcome = Outcome::COMPLETE;
  kj::String feature;
  bool cancelled = false;
  {
    auto start = std::make_shared<ExecutionStart>();
    start->ordinary = &owner;
    start->residentInstance = instance;
    start->nodeOwner = nodeOwner;
    Invocation invocation(server, state, background, doc.get() ? kj::mv(doc->original) : kj::String(),
                          Frankenvalue(), {}, kj::none, start);
    invocation.directStarts = &shape.starts;
    invocation.installedCall = &call;
    invocation.attemptEnd = []() -> kj::Promise<void> { return kj::NEVER_DONE; };
    try {
      // The next request cannot start until this one replies. A half-close
      // is the only legal input in this interval. Cancel the HTTP request, not
      // its background TaskSet, and defer release until the drain finishes.
      char extra;
      auto abort = stream.tryRead(&extra, 1, 1).then([&](size_t n) {
        cancelled = true;
        KJ_REQUIRE(n == 0, "pipelining on an occupied lane");
        return kj::Promise<void>(KJ_EXCEPTION(DISCONNECTED, "wire peer gone"));
      });
      co_await invocation.request(kj::HttpMethod::GET, url, headers, body, reply).exclusiveJoin(kj::mv(abort));
      if (coworkerd::resident_http::refused(invocation.httpOutcome)) {
        co_return co_await refuse(invocation.httpOutcome);
      }
      co_await reply.finish();
    } catch (const kj::Exception& error) {
      // Only native measurements may attest a limit. Never parse JS exception text.
      switch (invocation.httpCause) {
        case LimitCause::CPU: outcome = Outcome::CPU; break;
        case LimitCause::MEMORY: outcome = Outcome::MEMORY; break;
        case LimitCause::PROCESS_MEMORY: outcome = Outcome::PRESSURE; break;
        default: {
          outcome = Outcome::UNCERTAIN;
          KJ_IF_SOME(code, error.getDetail(jsg::COWORKERD_CODE_DETAIL_ID)) {
            if (code == "NOT_SUPPORTED"_kj.asBytes()) {
              outcome = Outcome::UNSUPPORTED;
              feature = kj::mv(invocation.httpUnsupported);
            }
          }
          break;
        }
      }
    }
  }
  const auto ended = kj::systemPreciseMonotonicClock().now();
  const bool pending = !background.isEmpty();
  if (pending && outcome == Outcome::COMPLETE) outcome = Outcome::DRAINING;
  // Notify ingress promptly, including on a body error. Keep the task set
  // and its execution owner alive even if delivery of the footer fails.
  kj::Maybe<kj::Exception> deliveryError;
  if (!cancelled) {
    const kj::byte footer[] = {static_cast<kj::byte>(outcome), 0, 0, 0, 0};
    try {
      if (feature.size()) {
        auto message = kj::heapArray<kj::byte>(5 + feature.size());
        message[0] = static_cast<kj::byte>(outcome);
        const auto n = static_cast<uint32_t>(feature.size());
        std::memcpy(message.begin() + 1, &n, sizeof(n));
        std::memcpy(message.begin() + 5, feature.begin(), n);
        co_await reply.terminal(message.asPtr());
      } else {
        co_await reply.terminal(kj::arrayPtr(footer, 5));
      }
    } catch (const kj::Exception& e) {
      deliveryError = e.clone();
    }
  }
  if (pending) co_await settleBackground(state.io.provider->getTimer(), background, ended);
  KJ_IF_SOME(error, deliveryError) { kj::throwRecoverableException(kj::mv(error)); }
  if (!cancelled && outcome == Outcome::DRAINING) {
    char done = 'F';
    co_await stream.write(kj::arrayPtr(&done, 1).asBytes());
  }
}

namespace streams = coworkerd::resident_http;

static kj::Promise<void> serveResidentLane(ThreadedServer& server, ThreadState& state,
                                           ThreadedServer::OrdinaryOwner& owner, std::shared_ptr<WireShape> shape,
                                           streams::Stream peer) {
  auto& plan = *shape->installed;
  char buf[16384];
  for (;;) {
    static_cast<streams::Lane&>(*peer).releaseIdleBuffer();
    auto n = co_await peer->tryRead(buf, 4, sizeof(buf));
    if (!n) co_return;
    uint32_t length;
    KJ_REQUIRE(n >= 4);
    memcpy(&length, buf, 4);
    KJ_REQUIRE(length <= sizeof(buf) - 4 && n <= length + 4);
    if (n < length + 4) co_await peer->read(kj::arrayPtr(buf + n, length + 4 - n).asBytes());
    co_await wireCall(server, state, owner, plan.generation, plan.instance, plan.nodeOwner, *shape, *peer,
                      kj::arrayPtr(buf + 4, length));
  }
}

static kj::Promise<void> serveResidentHttp(ThreadedServer& server, ThreadState& state,
                                           ThreadedServer::OrdinaryOwner& owner,
                                           std::shared_ptr<InstalledPlan> plan, streams::Stream socket) {
  auto shape = std::make_shared<WireShape>();
  shape->installed = std::move(plan);
  auto& installed = *shape->installed;
  auto bus = std::make_shared<streams::Bus>();
  bus->wire = kj::mv(socket);
  bus->accept = [&server, &state, &owner, shape](streams::Stream lane) {
    state.tasks.add(serveResidentLane(server, state, owner, shape, kj::mv(lane)).catch_([](kj::Exception&& e) {
      if (e.getType() != kj::Exception::Type::DISCONNECTED) { KJ_LOG(ERROR, e); }
    }));
  };
  bus->sample = [shape]() {
    auto& usage = *shape->installed->usage;
    return streams::Totals{shape->starts, usage.cpuNs, usage.peak, usage.memoryMiB, shape->refused};
  };
  // Only the original session and resident instance can acknowledge this
  // attachment. There is no per-request exchange before the GET itself.
  const uint64_t ready[] = {streams::VERSION, installed.cookie, installed.instance, installed.installedLimit};
  co_await bus->wire->write(kj::arrayPtr(ready, 4).asBytes());
  co_await bus->readLoop();
}

kj::Promise<void> Invocation::request(kj::HttpMethod method,
    kj::StringPtr url,
    const kj::HttpHeaders &headers,
    kj::AsyncInputStream &body,
    Response &response) {
  KJ_REQUIRE(!used, "NOT_SUPPORTED: one request per invocation");
  used = true;
  const auto decodeAt = traceForTest() ? nowNs() : 0;
  std::optional<capnp::MallocMessageBuilder> arena;
  auto input = installedCall && descriptor.size()==0 ? installedCall->plan->document.get() :
      decodeJson(descriptor,arena.emplace());
  const auto decodedAt = decodeAt == 0 ? 0 : nowNs();
  // Only InstalledPlan construction certifies a non-trial checked plain
  // selection. The mutable capacity, tenant and isolate checks still run.
  const bool projected=installedCall && execution &&
      execution->residentInstance && descriptor.size()==0;
  const bool trial = !projected && flag(input, "trial");
  std::shared_ptr<Slot> slot;
  kj::Maybe<kj::String> loadError;
  auto loadStage = threaded::LoadStage::LOAD;
  bool coldLoaded = false;
  bool capacity = false;
  bool tenantCapacity = false;
  std::shared_ptr<ResourcePreparation> preparation;
  std::shared_ptr<TenantPermit> tenant;
  try {
    if (projected) {
      auto& plan=*installedCall->plan;
      KJ_REQUIRE(execution->residentInstance==plan.instance);
      tenant=makeTenantPermit(server.tenantBudget,plan.tenantId);
      slot=server.checkedResident(state,execution->residentInstance);
    } else {
      tenant = server.admitTenant(input);
      slot = co_await server.getWorker(input, state, coldLoaded,
          execution ? execution->residentInstance : 0);
    }
    if (!trial) preparation = server.prepareSlot(slot);
  } catch (const kj::Exception &error) {
    KJ_IF_SOME(detail, error.getDetail(CAPACITY_DETAIL)) {
      capacity = true;
      tenantCapacity = detail.size() == 1 && detail[0] == 1;
    }
    loadError = kj::str(error.getDescription());
    KJ_IF_SOME(stage, error.getDetail(LOAD_STAGE_DETAIL)) {
      if (stage.size() == 1 && stage[0] <= static_cast<kj::byte>(threaded::LoadStage::EVALUATION))
        loadStage = static_cast<threaded::LoadStage>(stage[0]);
    }
  }
  if (decodeAt != 0) {
    fprintf(stderr, "[ordinary-decode-timing] {\"parseNs\":%llu,\"lookupNs\":%llu}\n",
        (unsigned long long)(decodedAt - decodeAt), (unsigned long long)(nowNs() - decodedAt));
  }
  if (directStarts) {
    if (capacity || loadError != kj::none) {
      httpOutcome = capacity ? HttpOutcome::CAPACITY : HttpOutcome::RETIRED;
      co_return;
    }
    ++*directStarts;
  }
  if (capacity) {
    auto report = trial
        ? kj::str("{\"ok\":false,\"capacityRejected\":true,\"message\":\"",
              tenantCapacity ? "tenant execution concurrency limit reached in process"
                             : "process admission budget is full",
              "\"}")
        : co_await server.confirmCapacity(
              input, state, tenantCapacity ? CapacityScope::TENANT : CapacityScope::PROCESS);
    auto output = response.send(trial ? 200 : 503, trial ? "OK" : "Service Unavailable",
        kj::HttpHeaders(*state.headers), report.size());
    co_await output->write(report.asBytes());
    co_return;
  }
  KJ_IF_SOME(message, loadError) {
    capnp::MallocMessageBuilder arena;
    auto value = arena.initRoot<Json>();
    value.setString(message);
    auto info = threaded::loadStageInfo(loadStage);
    auto report = kj::str("{\"ok\":false,\"stage\":\"",
        kj::heapString(info.stage.data(), info.stage.size()), "\",\"codeStage\":\"",
        kj::heapString(info.codeStage.data(), info.codeStage.size()), "\",\"name\":\"",
        kj::heapString(info.name.data(), info.name.size()), "\",\"message\":", encode(value), "}");
    if (!trial)
      report = co_await server.confirmDecision(input, state, "load-rejected", message, loadStage);
    auto output = response.send(trial ? 200 : 503, trial ? "OK" : "Service Unavailable",
        kj::HttpHeaders(*state.headers), report.size());
    co_await output->write(report.asBytes());
    co_return;
  }
  auto entrypoint = projected ? installedCall->plan->entrypoint : threaded::normalizeEntrypoint(
      str(input, "format"), field(input, "entrypoint").isString() ? str(input, "entrypoint") : "");
  if (trial) {
    auto names = kj::str("[");
    bool first = true;
    for (auto &name: slot->httpEntrypoints) {
      if (name == "default") continue;
      capnp::MallocMessageBuilder arena;
      auto value = arena.initRoot<Json>();
      value.setString(name.c_str());
      names = kj::str(names, first ? "" : ",", encode(value));
      first = false;
    }
    names = kj::str(names, "]");
    auto classes = kj::str("[");
    auto declared = field(input, "durableObjectClasses");
    if (declared.isArray()) {
      bool first = true;
      for (auto name: declared.getArray()) {
        bool usable = name.isString() && slot->actorClasses.contains(name.getString().cStr());
        classes = kj::str(classes, first ? "" : ",", "{\"name\":", encode(name),
            ",\"usable\":", usable ? "true" : "false", ",\"reason\":",
            usable ? "null" : "\"class is missing or is not a Durable Object class\"", "}");
        first = false;
      }
    }
    classes = kj::str(classes, "]");
    auto report = kj::str("{\"ok\":true,\"nativeHttpValidated\":",
        slot->httpEntrypoints.contains(entrypoint) ? "true" : "false",
        ",\"durableObjectClasses\":", classes,
        ",\"rootBridgeChecked\":false,\"coldLoad\":", coldLoaded ? "true" : "false",
        ",\"defaultKind\":\"native\",\"namedEntrypoints\":", names,
        ",\"hasDefault\":", slot->entrypoints.contains("default") ? "true" : "false",
        ",\"entrypointUsable\":", slot->entrypoints.contains(entrypoint) ? "true" : "false", "}");
    auto output = response.send(200, "OK", kj::HttpHeaders(*state.headers), report.size());
    co_await output->write(report.asBytes());
    co_return;
  }
  auto observer = httpEntryObserver(input, entrypoint.c_str(), headers, state.placementCallId);
  auto prepared = prepareInvocation(state, background, server, slot, input, descriptor, kj::mv(budgetLifetime), kj::mv(props),
      std::move(preparation), std::move(tenant), execution ? execution->nodeOwner : 0,
      kj::addRef(*observer), kj::none, kj::none, {}, /*ingressHttp=*/attemptEnd != kj::none, installedCall);
  // Channels and the entrypoint now own their projections. Release the
  // decode arena here, even if a streaming response never completes.
  input = Json::Reader();
  arena.reset();
  descriptor = nullptr;
  if (attemptEnd != kj::none) {
    prepared.invocation->measurement.requestLeaseEnded = kj::mv(attemptEnd);
  } else {
    watchRequestLease(prepared.invocation->measurement, kj::mv(lease));
  }
  if (execution) execution->begin();
  // Standalone callers without a lease drain all background work before
  // returning the original HTTP call. Keep that ordering intact.
  if (prepared.invocation->measurement.requestLeaseEnded != kj::none &&
      execution && execution->bulk && execution->ordinary && execution->exports &&
      method == kj::HttpMethod::GET && headers.isWebSocket() &&
      headers.get(kj::HttpHeaderId::CONTENT_LENGTH) == kj::none &&
      headers.get(kj::HttpHeaderId::TRANSFER_ENCODING) == kj::none &&
      body.tryGetLength() == uint64_t(0)) {
    const auto releasedInputBytes = prepared.releasedInputBytes;
    auto exports = kj::addRef(*execution->exports);
    auto invocation = kj::addRef(*prepared.invocation);
    LimitedResponse checked(response, *invocation, execution.get());
    kj::Maybe<kj::Promise<void>> endpoint;
    {
      observer->destination = &endpoint;
      KJ_DEFER(observer->destination = nullptr);
      co_await runHttpEntry(state, background, kj::mv(prepared), method, url, headers, body, checked);
    }
    KJ_IF_SOME(task, endpoint) {
      // Only a local JS pair, never an upgraded proxy, reaches this hook.
      // Release HTTP cancellation and body timers. The independent endpoint
      // starts the waitUntil drain only when its terminal event occurs.
      invocation->measurement.requestLeaseEnded = kj::none;
      // The socket event scope owns the same IoContext reference
      // that WorkerEntrypoint::init attached InvocationState to, through
      // drain. Do not retain a second reference on the terminal promise.
      if (!checked.transferLocalPair(*execution, std::move(slot))) {
        co_return co_await kj::mv(task);
      }
      co_await exports->transfer(kj::mv(task), *server.resources, releasedInputBytes);
      // No preparation remains once accepted. The endpoint pin and the
      // invocation each independently protect the resident copy. A legacy
      // peer returns here only when its original request has completed.
      invocation->measurement.preparation.reset();
    }
    co_return;
  }
  LimitedResponse checkedResponse(response, *prepared.invocation, nullptr, execution.get());
  co_await runHttpEntry(state, background, kj::mv(prepared), method, url, headers, body, checkedResponse,
      directStarts ? this : nullptr);
}

// The child settles before the node's lease deadline so it can deliver a
// proof of non-dispatch. A cold wait never consumes the separate join window.
struct OrdinaryWaitDeadline {
  static constexpr uint64_t HANDOFF_NS = ORDINARY_OWNER_HANDOFF_LIMIT / kj::NANOSECONDS;
  static constexpr uint64_t RECEIPT_MARGIN_NS = 250000000;
  uint64_t requestBy;
  uint64_t join = UINT64_MAX;
  uint64_t load = UINT64_MAX;

  static uint64_t beforeReceipt(uint64_t nodeDeadline) {
    return nodeDeadline > RECEIPT_MARGIN_NS ? nodeDeadline - RECEIPT_MARGIN_NS : 0;
  }
  uint64_t next() const { return std::min({requestBy, join, load}); }
  const char* expired(uint64_t now) const {
    if (now < next()) return nullptr;
    if (now >= requestBy) return "copy-lease-timeout";
    return load <= join ? "copy-load-timeout" : "copy-handoff-timeout";
  }
  void waitForJoin(uint64_t now) { join = std::min(join, now + HANDOFF_NS); }
  void waitForLoad(uint64_t now) {
    join = UINT64_MAX;
    load = std::min(load, now + ThreadedServer::ORDINARY_LOAD_NS);
  }
};

bool ordinaryPeerCanWait(int fd) {
  char byte;
  ssize_t peeked;
  do {
    peeked = recv(fd, &byte, 1, MSG_DONTWAIT | MSG_PEEK);
  } while (peeked < 0 && errno == EINTR);
  return peeked < 0 && (errno == EAGAIN || errno == EWOULDBLOCK);
}

void sendRegistrationRefusal(int fd, ThreadedServer::RegistrationResource resource,
    RegistrationUnavailableCause cause = RegistrationUnavailableCause::UNSPECIFIED) {
  const auto reply = resource == ThreadedServer::RegistrationResource::UNSPECIFIED
      ? registrationUnavailableReceipt(cause) : std::array<kj::byte, 2>{'L', static_cast<kj::byte>(resource)};
  ssize_t sent;
  do {
    sent = send(fd, reply.data(), reply.size(), MSG_DONTWAIT | MSG_NOSIGNAL);
  } while (sent < 0 && errno == EINTR);
}

void acceptLoop(ThreadedServer &server, int listener, int parent) {
  using Admission = workerd::server::DurableAdmission;
  int epoll = epoll_create1(EPOLL_CLOEXEC);
  KJ_REQUIRE(epoll >= 0);
  auto add = [&](int fd) {
    epoll_event event{};
    event.events = EPOLLIN | EPOLLRDHUP;
    event.data.fd = fd;
    int result;
    do {
      result = epoll_ctl(epoll, EPOLL_CTL_ADD, fd, &event);
    } while (result < 0 && errno == EINTR);
    return result == 0;
  };
  fcntl(listener, F_SETFL, fcntl(listener, F_GETFL) | O_NONBLOCK);
  bool listening = add(listener);
  NativeExecutionControls parentControls;
  uint64_t retryAt = 0;
  if (parent >= 0) {
    KJ_REQUIRE(add(parent), "could not monitor parent during startup");
  }
  const int ordinaryWake = server.ordinaryRouteWake.get();
  if (ordinaryWake >= 0) {
    KJ_REQUIRE(add(ordinaryWake), "could not monitor ordinary routing changes");
  }
  const int settlingWake = server.settlingWake.get();
  if (settlingWake >= 0)
    KJ_REQUIRE(add(settlingWake), "could not monitor durable placement changes");
  auto pauseListener = [&]() {
    server.acceptFailures.fetch_add(1);
    if (listening) epoll_ctl(epoll, EPOLL_CTL_DEL, listener, nullptr);
    listening = false;
    retryAt = nowNs() + 25000000;
  };
  struct Connection {
    std::string input, output;
    size_t sent = 0;
    std::optional<Admission::Ticket> durableCredit;
    std::optional<DurableRoute> durableRoute;
    Admission::Time durableDeadline{};
    std::optional<uint64_t> settlingHome;
  };
  std::map<int, Connection> connections;
  std::set<int> settlingRegistrations;
  struct PendingOrdinary {
    std::string route;
    bool growth;
    OrdinaryWaitDeadline deadline;
#ifdef COWORKERD_ORDINARY_TEST_BUILD
    bool holdReceipt = false;
#endif
    std::optional<PendingOrdinaryRegistration> registration;
  };
  std::map<int, PendingOrdinary> ordinaryWaiting;
  std::set<std::pair<uint64_t, int>> ordinaryDeadlines;
  std::map<std::string, std::set<int>, std::less<>> ordinaryByRoute;
  auto removeOrdinary = [&](auto at) {
    ordinaryDeadlines.erase({at->second.deadline.next(), at->first});
    auto route = ordinaryByRoute.find(at->second.route);
    route->second.erase(at->first);
    if (route->second.empty()) ordinaryByRoute.erase(route);
    ordinaryWaiting.erase(at);
  };
  std::map<uint64_t, int> durableWaiting;
  uint64_t nextDurableReport = 0;
  auto closeConnection = [&](auto found) {
    const int fd = found->first;
    epoll_ctl(epoll, EPOLL_CTL_DEL, fd, nullptr);
    if (auto home = found->second.settlingHome) {
      server.cancelSettlingPlacement(*home, fd);
      settlingRegistrations.erase(fd);
    }
    if (auto credit = found->second.durableCredit) {
      durableWaiting.erase(credit->event);
      server.finishDurable(*credit);
    }
    const auto pending = ordinaryWaiting.find(fd);
    bool registeredWait = false;
    if (pending != ordinaryWaiting.end()) {
      registeredWait = pending->second.registration.has_value();
      removeOrdinary(pending);
      if (!registeredWait) --server.ordinaryDescriptorsReserved;
    }
    if (!registeredWait) ::close(fd);
    connections.erase(found);
  };
  using Resource = threaded::rpc::NativeResource;
  auto tryRegistration = [&](kj::AutoCloseFd& socket, Connection& connection,
      std::optional<PendingOrdinaryRegistration>& ordinaryWait, RegistrationUnavailableCause& cause) {
    std::optional<Resource> refused = Resource::UNSPECIFIED;
    (void)kj::runCatchingExceptions([&] {
      refused = server.registerExecutionSocket(socket,
          kj::arrayPtr(connection.input.data() + 1, connection.input.size() - 2),
          &connection.settlingHome, &ordinaryWait, &cause);
    });
    return refused;
  };
  auto setRegistrationDeadline = [](OrdinaryWaitDeadline& deadline,
      PendingOrdinaryRegistration::Wait wait) {
    if (wait == PendingOrdinaryRegistration::Wait::STARTUP) deadline.waitForLoad(nowNs());
    else deadline.waitForJoin(nowNs());
  };
  auto registerExecution = [&](auto found) {
    const auto fd = found->first;
    auto& connection = found->second;
    kj::AutoCloseFd socket(fd);
    epoll_ctl(epoll, EPOLL_CTL_DEL, fd, nullptr);
    std::optional<PendingOrdinaryRegistration> ordinaryWait;
    auto cause = RegistrationUnavailableCause::UNSPECIFIED;
    auto refused = tryRegistration(socket, connection, ordinaryWait, cause);
    if (ordinaryWait && add(fd)) {
      // The node's registration timeout and its last waiter's cancellation
      // close this socket independently of the route's fixed join deadline.
      OrdinaryWaitDeadline deadline{UINT64_MAX};
      setRegistrationDeadline(deadline, ordinaryWait->wait);
      auto route = std::move(ordinaryWait->route);
      ordinaryByRoute[route].insert(fd);
      ordinaryDeadlines.emplace(deadline.next(), fd);
      PendingOrdinary pending{std::move(route), false, deadline};
      pending.registration = std::move(ordinaryWait);
      KJ_ASSERT(ordinaryWaiting.emplace(fd, std::move(pending)).second);
      return;
    }
    if (!refused && connection.settlingHome && add(fd)) {
      (void)socket.release();
      settlingRegistrations.insert(fd);
      return;
    }
    if (connection.settlingHome)
      server.cancelSettlingPlacement(*connection.settlingHome, fd);
    settlingRegistrations.erase(fd);
    if (refused && socket.get() >= 0) sendRegistrationRefusal(fd, *refused, cause);
    connections.erase(found);
  };
  auto finishOrdinary = [&](int fd, kj::AutoCloseFd& socket, const char* refusal) {
    epoll_ctl(epoll, EPOLL_CTL_DEL, fd, nullptr);
    connections.erase(fd);
    if (refusal != nullptr && refusal != ThreadedServer::ORDINARY_LOAD_PENDING && socket.get() >= 0) {
      auto reason = std::string_view(refusal);
      char status = reason == "generation-draining" ? 'G'
          : reason == "startup" || reason == "loop-start" ||
            reason == "memory-sample-unavailable" || reason == "copy-handoff-timeout" ||
            reason == "copy-load-timeout" || reason == "copy-lease-timeout" ||
            reason == "copy-wait-notification" ? 'S' : 'R';
      auto reply = kj::str(status, refusal);
      (void)!send(fd, reply.begin(), reply.size(), MSG_DONTWAIT | MSG_NOSIGNAL);
    }
  };
  auto tryOrdinary = [&](kj::AutoCloseFd& socket, std::string_view route, bool growth) {
    const char* refusal = "loop-start";
    try {
      refusal = server.routeOrdinary(socket, route, growth);
    } catch (...) {
      server.growthFailures.fetch_add(1);
    }
    return refusal;
  };
  auto keepWaiting = [&](int fd, PendingOrdinary& pending, const char*& refusal) {
    const auto now = nowNs();
    if (refusal == ThreadedServer::ORDINARY_HANDOFF_PENDING) {
#ifdef COWORKERD_ORDINARY_TEST_BUILD
      // The success case holds the join until the harness observes parking.
      // It uses the normal extended receipt so host scheduling cannot race it.
      if (!server.ordinaryTestGate(".handoff")) {
#endif
        pending.deadline.waitForJoin(now);
        return true;
#ifdef COWORKERD_ORDINARY_TEST_BUILD
      }
#endif
    } else if (refusal != ThreadedServer::ORDINARY_LOAD_PENDING) {
      return false;
    }
    if (pending.deadline.load == UINT64_MAX) {
      const char loading = 'W';
      ssize_t sent;
      do {
        sent = send(fd, &loading, 1, MSG_DONTWAIT | MSG_NOSIGNAL);
      } while (sent < 0 && errno == EINTR);
      if (sent != 1) {
        refusal = "copy-wait-notification";
        return false;
      }
    }
    pending.deadline.waitForLoad(now);
    return true;
  };
  auto retryOrdinary = [&](int fd) {
    auto at = ordinaryWaiting.find(fd);
    if (at == ordinaryWaiting.end()) return;
    // A peer that closed or sent bytes without a receipt cannot acquire an owner.
    if (!ordinaryPeerCanWait(fd)) {
      closeConnection(connections.find(fd));
      return;
    }
    auto& pending = at->second;
    if (pending.registration) {
      epoll_ctl(epoll, EPOLL_CTL_DEL, fd, nullptr);
      auto socket = kj::mv(pending.registration->socket);
      if (const auto* expired = pending.deadline.expired(nowNs())) {
        const auto cause = std::string_view(expired) == "copy-load-timeout"
            ? RegistrationUnavailableCause::COPY_LOAD_TIMEOUT : RegistrationUnavailableCause::COPY_HANDOFF_TIMEOUT;
        sendRegistrationRefusal(fd, Resource::UNSPECIFIED, cause);
      } else {
        auto cause = RegistrationUnavailableCause::UNSPECIFIED;
        auto refusal = tryRegistration(socket, connections.at(fd), pending.registration, cause);
        if (!refusal && pending.registration->socket.get() >= 0 && add(fd)) {
          ordinaryDeadlines.erase({pending.deadline.next(), fd});
          setRegistrationDeadline(pending.deadline, pending.registration->wait);
          ordinaryDeadlines.emplace(pending.deadline.next(), fd);
          return;
        }
        if (refusal && socket.get() >= 0) sendRegistrationRefusal(fd, *refusal, cause);
      }
      removeOrdinary(at);
      connections.erase(fd);
      return;
    }
#ifdef COWORKERD_ORDINARY_TEST_BUILD
    if (pending.holdReceipt) {
      if (pending.deadline.expired(nowNs()) != nullptr) closeConnection(connections.find(fd));
      return;
    }
#endif
    kj::AutoCloseFd socket(fd);
    --server.ordinaryDescriptorsReserved;
    auto refusal = pending.deadline.expired(nowNs());
    if (refusal == nullptr) refusal = tryOrdinary(socket, pending.route, pending.growth);
    const auto previous = pending.deadline.next();
    if (keepWaiting(fd, pending, refusal)) {
      ordinaryDeadlines.erase({previous, fd});
      ordinaryDeadlines.emplace(pending.deadline.next(), fd);
      ++server.ordinaryDescriptorsReserved;
      (void)socket.release();
    } else {
      removeOrdinary(at);
      finishOrdinary(fd, socket, refusal);
    }
  };
  for (;;) {
    auto now = nowNs();
    while (!ordinaryDeadlines.empty() && ordinaryDeadlines.begin()->first <= now) {
      retryOrdinary(ordinaryDeadlines.begin()->second);
      now = nowNs();
    }
    if (!listening && nowNs() >= retryAt) {
      listening = add(listener);
      if (!listening) pauseListener();
    }
    epoll_event events[256];
    int timeout = listening && !server.durableAdmission ? -1 : 25;
    if (!ordinaryDeadlines.empty()) {
      const auto deadline = ordinaryDeadlines.begin()->first;
      const auto milliseconds = std::min<uint64_t>(INT_MAX, (deadline - std::min(now, deadline) + 999999) / 1000000);
      timeout = timeout < 0 ? int(milliseconds) : std::min(timeout, int(milliseconds));
    }
    if (auto cutoff = server.settlingPlacementDeadline()) {
      const auto remaining = std::chrono::ceil<std::chrono::milliseconds>(*cutoff - Admission::Clock::now());
      const auto milliseconds = int(std::clamp<int64_t>(remaining.count(), 0, INT_MAX));
      timeout = timeout < 0 ? milliseconds : std::min(timeout, milliseconds);
    }
    int count = epoll_wait(epoll, events, 256, timeout);
    if (count < 0) {
      if (errno != EINTR) {
        server.acceptFailures.fetch_add(1);
        usleep(25000);
      }
      continue;
    }
    bool routingChanged = false, settlingChanged = false;
    for (int i = 0; i < count; ++i) {
      auto fd = events[i].data.fd;
      if (fd == ordinaryWake) {
        routingChanged = true;
        continue;
      }
      if (fd == settlingWake) {
        uint64_t signals;
        while (read(fd, &signals, sizeof(signals)) > 0) {}
        settlingChanged = true;
        continue;
      }
      if (fd == parent) {
        if (!parentControls.receive(parent, server.sqlCancellations, [&server] {
              server.beginExecutionDrain();
            }, [&server](kj::StringPtr tenant) {
              server.tenantGone(tenant);
            })) _exit(0);
        continue;
      }
      if (fd == listener) {
        for (;;) {
          auto accepted = accept4(listener, nullptr, nullptr, SOCK_NONBLOCK | SOCK_CLOEXEC);
          if (accepted < 0 && (errno == EAGAIN || errno == EWOULDBLOCK)) break;
          if (accepted < 0 && errno == EINTR) continue;
          if (accepted < 0) {
            // A transient descriptor/socket/epoll shortage must never discard
            // invocations already executing on the other call threads.
            pauseListener();
            break;
          }
          if (!add(accepted)) {
            ::close(accepted);
            pauseListener();
            break;
          }
          connections.emplace(accepted, Connection{});
        }
        continue;
      }
      auto found = connections.find(fd);
      if (found == connections.end()) continue;
      auto &connection = found->second;
      bool close = false;
      if (ordinaryWaiting.contains(fd) || connection.settlingHome) {
        if (events[i].events & (EPOLLRDHUP | EPOLLHUP | EPOLLERR | EPOLLIN))
          closeConnection(found);
        continue;
      }
      if (connection.durableCredit) {
        // Before the application dispatch handshake, a disconnect releases its
        // waiting credit. No request body belongs to the routing preface.
        char discarded;
        const auto size = recv(fd, &discarded, 1, MSG_DONTWAIT | MSG_PEEK);
        if (size > 0 &&
            server.handoffDurable(fd, *connection.durableRoute, *connection.durableCredit,
                connection.durableDeadline)) {
          epoll_ctl(epoll, EPOLL_CTL_DEL, fd, nullptr);
          durableWaiting.erase(connection.durableCredit->event);
          connections.erase(found);
          continue;
        }
        if (size >= 0 || (events[i].events & (EPOLLRDHUP | EPOLLHUP | EPOLLERR))) {
          closeConnection(found);
        }
        continue;
      }
      char prefix = 0;
      if (connection.input.empty() && connection.output.empty()) {
        auto size = recv(fd, &prefix, 1, MSG_PEEK | MSG_DONTWAIT);
        if (size == 0) close = true;
      }
      if (prefix == 'T' || connection.input.starts_with('T')) {
        const bool rejectRaw =
#ifdef COWORKERD_ORDINARY_TEST_BUILD
            server.durableStorage != nullptr;
#else
            true;
#endif
        if (rejectRaw) {
          // The production listener never accepts a per-call native preface.
          // Consume the role byte so a single-byte probe receives the refusal.
          ssize_t consumed = 1;
          if (connection.input.empty()) {
            char role;
            do {
              consumed = recv(fd, &role, 1, MSG_DONTWAIT);
            } while (consumed < 0 && errno == EINTR);
          }
          if (consumed == 1) {
            const char refusal = 'R';
            (void)!send(fd, &refusal, 1, MSG_DONTWAIT | MSG_NOSIGNAL);
          }
          closeConnection(found);
          continue;
        }
        // Consume only the fixed-size header, including if it arrives split.
        // The node waits for a receipt before sending Cap'n Proto bytes.
        char bytes[91];
        const auto size = recv(fd, bytes, sizeof(bytes) - connection.input.size(), MSG_DONTWAIT);
        if (size > 0) connection.input.append(bytes, size);
        if (connection.input.size() < sizeof(bytes)) {
          if (size == 0 || (size < 0 && errno != EAGAIN && errno != EWOULDBLOCK && errno != EINTR) ||
              (events[i].events & (EPOLLRDHUP | EPOLLHUP | EPOLLERR))) {
            closeConnection(found);
          }
          continue;
        }
        auto frame = std::move(connection.input);
        const auto parseAt = traceForTest() ? nowNs() : 0;
        const auto route = std::string_view(frame).substr(1, 64);
        const auto length = std::string_view(frame).substr(65, 8);
        const auto growth = frame[73];
        const auto expires = std::string_view(frame).substr(74, 16);
        uint64_t receiptDeadline = 0;
        const auto deadline = std::from_chars(expires.begin(), expires.end(), receiptDeadline, 16);
        uint32_t envelopeBytes = 0;
        const auto parsed = std::from_chars(length.begin(), length.end(), envelopeBytes, 16);
        if (frame.back() != '\n' ||
            (growth != 'g' && growth != 'n') ||
            (events[i].events & (EPOLLRDHUP | EPOLLHUP | EPOLLERR)) ||
            deadline.ec != std::errc() || deadline.ptr != expires.end() || receiptDeadline > INT64_MAX ||
            parsed.ec != std::errc() || parsed.ptr != length.end() || !std::all_of(
            route.begin(), route.end(), [](char c) {
              return (c >= '0' && c <= '9') || (c >= 'a' && c <= 'f');
            })) {
          closeConnection(found);
          continue;
        }
        if (parseAt != 0) {
          fprintf(stderr, "[ordinary-preface-parse] {\"parseNs\":%llu}\n",
              static_cast<unsigned long long>(nowNs() - parseAt));
        }
        kj::AutoCloseFd socket(fd);
        PendingOrdinary pending{std::string(route), growth == 'g',
            {OrdinaryWaitDeadline::beforeReceipt(receiptDeadline)}};
#ifdef COWORKERD_ORDINARY_TEST_BUILD
        const bool holdPeerReceipt = server.ordinaryTestGate(".peer-receipt");
        if ((holdPeerReceipt || server.ordinaryTestGate(".receipt")) &&
            pending.deadline.expired(nowNs()) == nullptr) {
          // Model a missing admission receipt without pausing the owner, node or listener.
          // The peer variant extends its underlying native wait, so the peer
          // deadline can be tested independently of the native receipt deadline.
          const char* loading = ThreadedServer::ORDINARY_LOAD_PENDING;
          if (holdPeerReceipt && !keepWaiting(fd, pending, loading)) {
            finishOrdinary(fd, socket, loading);
            continue;
          }
          pending.holdReceipt = true;
          pending.deadline.requestBy = nowNs() + 8000000000;
          ordinaryDeadlines.emplace(pending.deadline.next(), fd);
          ordinaryByRoute[pending.route].insert(fd);
          ordinaryWaiting.emplace(fd, std::move(pending));
          ++server.ordinaryDescriptorsReserved;
          (void)socket.release();
          continue;
        }
#endif
        auto refusal = pending.deadline.expired(nowNs());
        if (refusal == nullptr) {
          refusal = envelopeBytes < server.ORDINARY_RPC_WORDS * sizeof(capnp::word)
              ? tryOrdinary(socket, route, growth == 'g') : "memory";
        }
        if (keepWaiting(fd, pending, refusal)) {
          ordinaryDeadlines.emplace(pending.deadline.next(), fd);
          ordinaryByRoute[pending.route].insert(fd);
          ordinaryWaiting.emplace(fd, std::move(pending));
          ++server.ordinaryDescriptorsReserved;
          (void)socket.release();
        } else {
          finishOrdinary(fd, socket, refusal);
        }
        continue;
      }
      if (connection.output.empty() && !close) {
        char bytes[2048];
        auto size = recv(fd, bytes, sizeof(bytes), MSG_DONTWAIT);
        if (size > 0)
          connection.input.append(bytes, size);
        else if (size == 0 || (errno != EAGAIN && errno != EWOULDBLOCK && errno != EINTR))
          close = true;
        if (connection.input.size() > 4096) close = true;
        if (!close && connection.input.starts_with('S')) {
          auto newline = connection.input.find('\n');
          if (newline == std::string::npos) continue;
          if (newline + 1 != connection.input.size() || !ordinaryPeerCanWait(fd)) {
            closeConnection(found);
          } else {
            registerExecution(found);
          }
          continue;
        }
        if (!close && server.durableAdmission && !server.durableLog && connection.input.starts_with('D') &&
            connection.input.ends_with('\n')) {
          char receipt = 'S';
          const char* refusal = nullptr;
          auto error = kj::runCatchingExceptions([&] {
            JsonDoc frame(kj::StringPtr(connection.input.c_str() + 1, connection.input.size() - 1));
            auto input = frame.get();
            auto route = readDurableRoute(input);
            KJ_REQUIRE(!server.durableLog || server.durableLog->ready(), "durable WAL channel unavailable");
            const auto deadlineNs = durableNumber(input, "expiresMonotonicNs");
            KJ_REQUIRE(deadlineNs <= uint64_t(std::numeric_limits<int64_t>::max()),
                "invalid durable routing deadline");
            auto deadline = Admission::Time(std::chrono::duration_cast<Admission::Clock::duration>(
                std::chrono::nanoseconds(deadlineNs)));
            auto result = server.queueDurable(route, durableNumber(input, "queuedBytes"), deadline);
            refusal = result.refusal;
            if (result.ticket) {
              receipt = 'A';
              connection.durableCredit = *result.ticket;
              connection.durableRoute = std::move(route);
              connection.durableDeadline = deadline;
              durableWaiting.emplace(result.ticket->event, fd);
            } else if (result.status == Admission::Status::OVERLOADED) {
              receipt = 'R';
            } else if (result.status == Admission::Status::EXPIRED) {
              receipt = 'E';
            } else if (result.status == Admission::Status::RETIRING) {
              receipt = 'I';
            }
          });
          // The single-byte receipt remains first. A refused or retiring
          // preface can carry a resource name before the socket closes.
          char response[33] = {receipt};
          size_t bytes = 1;
          if (refusal != nullptr) {
            const size_t length = std::min(strlen(refusal), sizeof(response) - 1);
            memcpy(response + 1, refusal, length);
            bytes += length;
          }
          if (error != kj::none || send(fd, response, bytes, MSG_DONTWAIT | MSG_NOSIGNAL) != ssize_t(bytes) ||
              receipt != 'A') {
            closeConnection(found);
          }
          continue;
        }
        if (connection.input.find("\r\n\r\n") != std::string::npos) {
          auto body = server.identity;
          if (connection.input.starts_with("GET /__coworkerd/threaded ")) {
            body = "{\"copyThreadStarts\":" + std::to_string(server.ordinaryOwnerStarts.load()) +
                ",\"idleConnections\":" + std::to_string(connections.size() - 1) +
                ",\"compilations\":" + std::to_string(server.compilations.load()) +
                ",\"isolateCreationAttempts\":" +
                std::to_string(server.isolateCreationAttempts.load()) +
                ",\"canceledLoads\":" + std::to_string(server.canceledLoads.load()) +
                ",\"liveThreads\":" + std::to_string(server.liveThreads.load()) +
                ",\"threadGrowthFailures\":" + std::to_string(server.growthFailures.load()) +
                ",\"acceptFailures\":" + std::to_string(server.acceptFailures.load()) +
                ",\"subrequestsActive\":" + std::to_string(server.subrequestBudget.active.load()) +
                ",\"subrequestsRejected\":" +
                std::to_string(server.subrequestBudget.rejected.load()) +
                ",\"logAccepted\":" + std::to_string(server.logAccepted.load()) +
                ",\"logDroppedLines\":" + std::to_string(server.logDroppedLines.load()) +
                ",\"logDroppedBytes\":" + std::to_string(server.logDroppedBytes.load()) +
                ",\"logFlushFailures\":" + std::to_string(server.logFlushFailures.load()) +
                ",\"logPeakQueuedBytes\":" + std::to_string(server.logPeakQueuedBytes.load()) + "}";
            if (server.durableAdmission) server.reportDurable(false, &body);
          }
          const bool walReady = !server.durableLog || server.durableLog->ready();
          auto status = server.ready.load(std::memory_order_acquire) && walReady
              ? "200 OK" : "503 Starting";
          if (!connection.input.starts_with("GET /__coworkerd/probe ") &&
              !connection.input.starts_with("GET /__coworkerd/threaded ")) {
            status = "501 Not Implemented";
            body = "{\"code\":\"NOT_SUPPORTED\",\"message\":\"the threaded server "
                   "does not implement this control request\"}";
          }
          connection.output = "HTTP/1.1 " + std::string(status) +
              (server.durableStorage ? "\r\nX-Coworkerd-Threaded-Protocol: 3"
                                     : "\r\nX-Coworkerd-Threaded-Protocol: 5") +
              (server.durableLog
                      ? "\r\nX-Coworkerd-Threaded-Role: durable\r\nX-Coworkerd-WAL-Protocol: 3"
                      : server.durableStorage ? "\r\nX-Coworkerd-Threaded-Role: durable-test" : "") +
              "\r\nX-Coworkerd-Execution-Session-Protocol: " +
              std::to_string(threaded::rpc::NATIVE_EXECUTION_SESSION_PROTOCOL) +
              "\r\nContent-Length: " + std::to_string(body.size()) +
              "\r\nConnection: close\r\n\r\n" + body;
        }
      }
      if (!connection.output.empty() && !close) {
        auto size = send(fd, connection.output.data() + connection.sent,
            connection.output.size() - connection.sent, MSG_DONTWAIT | MSG_NOSIGNAL);
        if (size > 0)
          connection.sent += size;
        else if (size == 0 || (errno != EAGAIN && errno != EWOULDBLOCK && errno != EINTR))
          close = true;
        if (connection.sent == connection.output.size())
          close = true;
        else {
          epoll_event event{};
          event.events = EPOLLOUT | EPOLLRDHUP;
          event.data.fd = fd;
          epoll_ctl(epoll, EPOLL_CTL_MOD, fd, &event);
        }
      }
      if (close || (events[i].events & EPOLLRDHUP)) {
        closeConnection(found);
      }
    }
    if (routingChanged) {
      for (const auto& route: server.takeOrdinaryRouteChanges()) {
        const auto pending = ordinaryByRoute.find(route);
        if (pending == ordinaryByRoute.end()) continue;
        // Routing can erase the route's wait set. Take only this route's list.
        const auto sockets = pending->second;
        for (int fd: sockets) retryOrdinary(fd);
      }
    }
    if (server.durableAdmission) {
      const auto expired = server.expireDurableAdmissions();
      const auto cutoff = server.settlingPlacementDeadline();
      if (settlingChanged || (cutoff && *cutoff <= Admission::Clock::now())) {
        for (auto at = settlingRegistrations.begin(); at != settlingRegistrations.end();) {
          const auto fd = *at++;
          auto connection = connections.find(fd);
          if (ordinaryPeerCanWait(fd)) registerExecution(connection);
          else closeConnection(connection);
        }
      }
      for (const auto &ticket: expired) {
        auto socket = durableWaiting.find(ticket.event);
        if (socket != durableWaiting.end()) closeConnection(connections.find(socket->second));
      }
      if (nowNs() >= nextDurableReport) {
        server.reportDurable(true);
        nextDurableReport = nowNs() + 100000000;
      }
    }
  }
}

// JSG owns the wrapper sizes. Let it report the net changes at isolate-lock
// boundaries so that V8 sees the native cost of retaining a JS wrapper. Keep
// unrelated experiments (including startup snapshots) independent of the environment.
void initializeServerAutogates() {
  util::Autogate::initAutogateNamesForTest(
      {"wrappable-external-memory"_kj}, util::IgnoreAllAutogatesEnv(true));
}
}  // namespace
}  // namespace workerd

int main(int argc, char **argv) {
  using namespace workerd;
  if (argc == 2 && strcmp(argv[1], "--sandbox-facts") == 0) {
    // The node's startup probe of this build: one [coworkerd-sandbox] row on stderr, with V8's mode
    // and this build's sandbox layout ("mode":"off" without the sandbox); exit 78 with the problem
    // when the sandbox would not be secure on this machine.
    auto basePlatform = jsg::defaultPlatform(0);
    server::WorkerdPlatform platform{*basePlatform};
    jsg::V8System v8{platform, {}, basePlatform.get()};
    server::requireSecureSandbox();
    // How many isolates' sandboxes fit in this machine's address space (the node's plan).
    if (v8::IsolateGroup::CanCreateNewGroups())
      fprintf(stderr, "[coworkerd-sandbox] {\"capacity\":true,\"groups\":%zu}\n", server::measureGroupCapacity());
    return 0;
  }
  const bool disposable = argc == 6 && strcmp(argv[5], "--durable-test-storage") == 0;
  const bool persistent = argc == 6 && strcmp(argv[5], "--durable-storage") == 0;
  if (argc != 5 && !disposable && !persistent) {
    fprintf(stderr,
        "usage: coworkerd-threaded LISTEN_FD SOURCE_ADDRESS "
        "IDENTITY INFLIGHT [--durable-test-storage|--durable-storage]\n");
    return 64;
  }
  char *end = nullptr;
  auto limit = strtoul(argv[4], &end, 10);
  if (!*argv[4] || !end || *end || limit == 0 ||
      limit > ((disposable || persistent) ? 16384 : UINT32_MAX)) return 64;
  if (disposable && getenv("COWORKERD_DO_WAL_FD") != nullptr) {
    fprintf(stderr, "durable test storage refuses a persistent durable log channel\n");
    return 78;
  }
  auto roots = getenv("COWORKERD_THREADED_EGRESS_ROOTS_FD");
  if (roots != nullptr && strcmp(roots, "12") == 0 && fcntl(12, F_GETFD) >= 0) {
    threaded::loadEgressRoots(kj::AutoCloseFd(12));
  }
  // Raise the durable soft limit only for startup and one home. Further homes
  // take descriptor credits from the inherited soft limit as they are created.
  if (!prepareDescriptors(1, !disposable && !persistent)) return 78;
  auto event = limitEventFd();
  if (event >= 0) {
    auto flags = fcntl(event, F_GETFL);
    if (flags < 0 || fcntl(event, F_SETFL, flags | O_NONBLOCK) != 0) {
      fprintf(stderr,
          "[threaded-start] "
          "{\"event\":\"startup-rejected\",\"resource\":\"event-channel\"}\n");
      return 78;
    }
  }
  try {
    auto wasmMiB = configuredCount("COWORKERD_THREADED_WASM_MAX_MIB", 128);
    KJ_REQUIRE(wasmMiB <= 65536, "invalid WebAssembly memory configuration");
    if (wasmMiB != 0) {
      auto flags = std::string("--wasm-max-mem-pages=") +
          std::to_string(std::min<uint64_t>(65536, wasmMiB * 16)) +
          " --enforce-global-heap-limit --maximum-global-heap-limit-factor=1";
      v8::V8::SetFlagsFromString(flags.c_str());
    }
  } catch (...) {
    fprintf(stderr,
        "[threaded-start] "
        "{\"event\":\"startup-rejected\",\"resource\":\"v8-configuration\"}\n");
    return 78;
  }
  signal(SIGPIPE, SIG_IGN);
  initializeServerAutogates();
  setenv("COWORKERD_THREADED", "1", 1);
  const int listener = strtol(argv[1], nullptr, 10);
  const char *parentEnv = getenv("COWORKERD_PARENT_FD");
  const int parent = parentEnv == nullptr ? -1 : strtol(parentEnv, nullptr, 10);
  ThreadedServer *server;
  try {
    kj::Own<const kj::Directory> directory;
    kj::Own<server::ThreadedWalLog> wal;
    if (persistent) {
      installSqliteCustomAllocator();
      auto path = getenv("COWORKERD_DO_STORAGE_DIR");
      KJ_REQUIRE(path != nullptr && path[0] == '/', "persistent durable storage requires a volume");
      auto filesystem = kj::newDiskFilesystem();
      directory = filesystem->getRoot().openSubdir(filesystem->getCurrentPath().evalNative(path),
          kj::WriteMode::MODIFY);
      // The node passes the replicator socket in COWORKERD_DO_WAL_FD.
      const auto descriptor = configuredCount("COWORKERD_DO_WAL_FD", 0);
      KJ_REQUIRE(descriptor > STDERR_FILENO && descriptor <= INT_MAX,
          "persistent durable storage requires an inherited WAL socket");
      const auto fd = static_cast<int>(descriptor);
      KJ_SYSCALL(fcntl(fd, F_SETFD, FD_CLOEXEC));
      const std::string_view identity(argv[3]);
      auto colon = identity.rfind(':');
      KJ_REQUIRE(colon != std::string_view::npos, "invalid durable child identity");
      const auto generation = durableNumber(identity.substr(colon + 1));
      // COWORKERD_DO_CONFIRM_TIMEOUT_MS bounds open and frame confirmation waits.
      const auto confirm = boundedDurableSetting("COWORKERD_DO_CONFIRM_TIMEOUT_MS", 5000, 29000);
      wal = kj::heap<server::ThreadedWalLog>(fd, generation, confirm * kj::MILLISECONDS);
    } else if (disposable) {
      directory = newDurableTestDirectory(listener);
    }
    server = new ThreadedServer(limit, argv[2], argv[3], parent, kj::mv(directory), kj::mv(wal));
    server->start();
  } catch (...) {
    fprintf(stderr,
        "[threaded-start] "
        "{\"event\":\"startup-rejected\",\"resource\":\"server-"
        "initialization\"}\n");
    return 78;
  }
  acceptLoop(*server, listener, parent);
  return 0;
}
