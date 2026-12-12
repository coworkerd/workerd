// Copyright (c) 2026 Cloudflare, Inc.
// Licensed under the Apache 2.0 license found in the LICENSE file or at:
//     https://opensource.org/licenses/Apache-2.0

#include "coworkerd-durable-admission.h"

#include <kj/debug.h>

#include <algorithm>
#include <utility>

namespace workerd::server {
namespace {

using Resources = DurableAdmission::Resources;

const char* reservationRefusal(Resources used, Resources limit, Resources amount) {
  // Compare against the remaining capacity to avoid overflow.
  if (amount.threads > limit.threads - used.threads) return "threads";
  if (amount.descriptors > limit.descriptors - used.descriptors) return "descriptors";
  if (amount.memory > limit.memory - used.memory) return "memory";
  if (amount.addressSpace > limit.addressSpace - used.addressSpace) return "address-space";
  return nullptr;
}

bool reserve(Resources& used, Resources limit, Resources amount) {
  if (reservationRefusal(used, limit, amount)) return false;
  used.threads += amount.threads;
  used.descriptors += amount.descriptors;
  used.memory += amount.memory;
  used.addressSpace += amount.addressSpace;
  return true;
}

void release(Resources& used, Resources amount) {
  KJ_ASSERT(used.threads >= amount.threads && used.descriptors >= amount.descriptors &&
      used.memory >= amount.memory && used.addressSpace >= amount.addressSpace);
  used.threads -= amount.threads;
  used.descriptors -= amount.descriptors;
  used.memory -= amount.memory;
  used.addressSpace -= amount.addressSpace;
}

}  // namespace

DurableAdmission::DurableAdmission(Limits limits, uint64_t generation)
    : limits(limits),
      generation(generation) {
  KJ_REQUIRE(limits.mailboxDepth > 0 && limits.mailboxBytes > 0 && generation > 0,
      "invalid durable admission limits or generation");
  KJ_REQUIRE(limits.tree.memory > 0 && limits.event.memory > 0,
      "durable tree and event metadata require memory reservations");
}

void DurableAdmission::limitDatabaseTreePreference(Time until) {
  databaseTreePreferredUntil = std::min(until, databaseTreePreferredUntil);
}

DurableAdmission::Result DurableAdmission::queue(
    const Key& key, const Open& open, uint64_t bytes, Time deadline, Time now,
    bool database, bool deferNewTreeOverload) {
  return queueImpl(key, open, bytes, deadline, now, database, deferNewTreeOverload, std::nullopt);
}

DurableAdmission::Result DurableAdmission::queueForHome(
    const Key& key, const Open& open, uint64_t home, uint64_t bytes, Time deadline, Time now,
    bool allowUnassigned, bool database, bool deferNewTreeOverload) {
  KJ_REQUIRE(home != 0, "a shared event requires an assigned home");
  return queueImpl(key, open, bytes, deadline, now, database, deferNewTreeOverload, home, allowUnassigned);
}

DurableAdmission::Resources DurableAdmission::eventReservation(bool sharedTransport) const {
  auto amount = limits.event;
  if (sharedTransport) amount.descriptors = 0;
  return amount;
}

DurableAdmission::Result DurableAdmission::queueImpl(
    const Key& key, const Open& open, uint64_t bytes, Time deadline, Time now,
    bool database, bool deferNewTreeOverload, std::optional<uint64_t> expectedHome, bool allowUnassigned) {
  if (open.generation != generation) return {Status::STALE};
  if (deadline <= now) {
    ++counters.expired;
    return {Status::EXPIRED};
  }
  auto existing = objects.find(key);
  auto* tree = existing == objects.end() ? nullptr : &trees.at(existing->second);
  if (expectedHome && (tree == nullptr ? !allowUnassigned : tree->home != *expectedHome)) return {Status::STALE};
  if (tree != nullptr) {
    if (tree->open != open) return {Status::STALE};
    if (tree->closing) return {tree->idleClosing ? Status::RETIRING : Status::STALE};
  }

  auto refuse = [&](const char* reason, bool newTreeCapacityRefused = false) -> Result {
    if (!(newTreeCapacityRefused && (database || deferNewTreeOverload))) recordOverload();
    return {.status = Status::OVERLOADED, .newTreeCapacityRefused = newTreeCapacityRefused,
      .refusal = reason};
  };
  const bool sharedTransport = expectedHome.has_value();
  // Charge the stored event and its ordered index node to the mailbox. The
  // node allowance covers its three links and bookkeeping. The process
  // separately reserves the full attempt, including its other retained state.
  constexpr auto sharedEntryBytes = sizeof(std::pair<const uint64_t, Event>) + 4 * sizeof(void*);
  const auto entryBytes = sharedTransport ? sharedEntryBytes : 0;
  const auto maximum = sharedTransport && limits.sharedMailboxBytes != 0
      ? limits.sharedMailboxBytes : limits.mailboxBytes;
  const auto available = maximum - std::min(maximum, tree == nullptr ? 0 : tree->waitingBytes);
  if (entryBytes > available || bytes > available - entryBytes) {
    return refuse("mailbox-bytes");
  }
  const auto mailboxBytes = entryBytes + bytes;
  if (!sharedTransport && tree != nullptr && tree->waiting >= limits.mailboxDepth) {
    return refuse("mailbox-events");
  }

  const bool newTree = tree == nullptr;
  auto reserved = counters.reserved;
  // An ordinary tree cannot make up missing event credit. Keep the database
  // path's existing copy and event reservation recovery.
  const auto eventCredit = eventReservation(sharedTransport);
  if (auto reason = reservationRefusal(reserved, limits.capacity, eventCredit)) {
    return refuse(reason, database && newTree);
  }
  KJ_ASSERT(reserve(reserved, limits.capacity, eventCredit));
  if (!reserve(reserved, limits.capacity, {.memory = bytes})) {
    return refuse("memory", database && newTree);
  }
  if (newTree) {
    if (limits.residentTarget != 0 && counters.trees >= limits.residentTarget) {
      return refuse("resident-target", true);
    }
    if (auto reason = reservationRefusal(reserved, limits.capacity, limits.tree)) {
      return refuse(reason, true);
    }
    KJ_ASSERT(reserve(reserved, limits.capacity, limits.tree));
  }
  if (newTree && !database && now < databaseTreePreferredUntil) {
    if (limits.residentTarget != 0 && counters.trees + 1 >= limits.residentTarget) {
      return refuse("resident-target");
    }
    if (auto reason = reservationRefusal(reserved, limits.capacity, limits.tree)) return refuse(reason);
  }

  KJ_ASSERT(nextTree != 0 && nextEvent != 0);
  const uint64_t treeId = newTree ? nextTree++ : existing->second;
  const uint64_t eventId = nextEvent++;
  Event event{.bytes = bytes, .mailboxBytes = mailboxBytes, .deadline = deadline,
    .sharedTransport = sharedTransport};
  if (newTree) {
    Tree fresh{key, open, {}};
    fresh.events.emplace(eventId, event);
    auto index = objects.emplace(key, treeId).first;
    try {
      tree = &trees.emplace(treeId, std::move(fresh)).first->second;
    } catch (...) {
      objects.erase(index);
      throw;
    }
    ++counters.trees;
  } else {
    tree->events.emplace(eventId, event);
  }
  counters.reserved = reserved;
  ++tree->waiting;
  tree->waitingBytes += mailboxBytes;
  ++counters.waiting;
  counters.waitingBytes += mailboxBytes;
  return {Status::QUEUED, Ticket{treeId, eventId}, newTree};
}

bool DurableAdmission::publishHome(uint64_t tree, uint64_t home) {
  auto entry = trees.find(tree);
  if (entry == trees.end() || entry->second.home != 0 || home == 0) return false;
  entry->second.home = home;
  return true;
}

const char* DurableAdmission::auxiliaryRefusal(Resources amount) const {
  return reservationRefusal(counters.reserved, limits.capacity, amount);
}

const char* DurableAdmission::auxiliaryRefusalAfterRelease(Resources amount, Resources returned) const {
  auto reserved = counters.reserved;
  release(reserved, returned);
  return reservationRefusal(reserved, limits.capacity, amount);
}

bool DurableAdmission::reserveAuxiliary(Resources amount) {
  if (reserve(counters.reserved, limits.capacity, amount)) return true;
  ++counters.overloads;
  return false;
}

void DurableAdmission::releaseAuxiliary(Resources amount) {
  release(counters.reserved, amount);
}

std::optional<uint64_t> DurableAdmission::homeFor(uint64_t tree) const {
  auto entry = trees.find(tree);
  if (entry == trees.end() || entry->second.home == 0) return std::nullopt;
  return entry->second.home;
}

std::optional<uint64_t> DurableAdmission::assignedHome(const Key& key, const Open& open) const {
  const auto object = objects.find(key);
  if (object == objects.end()) return std::nullopt;
  const auto& tree = trees.at(object->second);
  if (tree.open != open || tree.closing || tree.home == 0) return std::nullopt;
  return tree.home;
}

std::optional<uint64_t> DurableAdmission::registrationHome(const Key& key, const Open& open) const {
  const auto object = objects.find(key);
  if (object == objects.end()) return std::nullopt;
  const auto& tree = trees.at(object->second);
  if (tree.open != open || tree.home == 0) return std::nullopt;
  return tree.home;
}

std::optional<uint64_t> DurableAdmission::closingTreeForHome(
    const Key& key, const Open& open, uint64_t home) const {
  const auto object = objects.find(key);
  if (object == objects.end()) return std::nullopt;
  const auto& tree = trees.at(object->second);
  if (tree.open != open || tree.home != home || !tree.closing)
    return std::nullopt;
  return object->second;
}

std::optional<DurableAdmission::Ticket> DurableAdmission::next(uint64_t tree) const {
  auto entry = trees.find(tree);
  if (entry == trees.end() || entry->second.home == 0 || entry->second.closing) {
    return std::nullopt;
  }
  const auto& events = entry->second.events;
  auto pending = std::find_if(events.begin(), events.end(),
      [](const auto& event) { return event.second.phase == Phase::WAITING; });
  if (pending == events.end()) return std::nullopt;
  return Ticket{tree, pending->first};
}

bool DurableAdmission::hasActiveEvent(uint64_t tree) const {
  auto entry = trees.find(tree);
  if (entry == trees.end()) return false;
  const auto& events = entry->second.events;
  return !events.empty() && events.begin()->second.phase != Phase::WAITING;
}

DurableAdmission::Delivery DurableAdmission::begin(
    Ticket ticket, uint64_t home, const Key& key, const Open& open, Time now) {
  auto entry = trees.find(ticket.tree);
  if (entry == trees.end() || home == 0 || entry->second.home != home || entry->second.key != key ||
      entry->second.open != open || next(ticket.tree) != ticket) {
    return Delivery::STALE;
  }
  auto& tree = entry->second;
  auto event = tree.events.find(ticket.event);
  if (event->second.deadline <= now) {
    ++counters.expired;
    releaseEvent(tree, event);
    return Delivery::EXPIRED;
  }
  releaseWaiting(tree, event->second);
  event->second.phase = Phase::ACTIVE;
  ++counters.active;
  return Delivery::ACCEPTED;
}

DurableAdmission::Cancellation DurableAdmission::cancel(Ticket ticket) {
  auto entry = trees.find(ticket.tree);
  if (entry == trees.end()) return Cancellation::GONE;
  auto& tree = entry->second;
  auto event = tree.events.find(ticket.event);
  if (event == tree.events.end() || event->second.phase == Phase::CANCELING) {
    return Cancellation::GONE;
  }
  if (event->second.phase == Phase::ACTIVE) {
    event->second.phase = Phase::CANCELING;
    return Cancellation::SIGNAL_HOME;
  }
  releaseEvent(tree, event);
  return Cancellation::RELEASED;
}

bool DurableAdmission::refuseWaiting(Ticket ticket, bool countOverload) {
  auto entry = trees.find(ticket.tree);
  if (entry == trees.end()) return false;
  auto& tree = entry->second;
  auto event = tree.events.find(ticket.event);
  if (event == tree.events.end() || event->second.phase != Phase::WAITING) return false;
  releaseEvent(tree, event);
  if (countOverload) recordOverload();
  return true;
}

bool DurableAdmission::complete(Ticket ticket, uint64_t home) {
  auto entry = trees.find(ticket.tree);
  if (entry == trees.end() || home == 0 || entry->second.home != home) return false;
  auto& tree = entry->second;
  auto event = tree.events.find(ticket.event);
  if (event == tree.events.end() || event->second.phase == Phase::WAITING) return false;
  releaseEvent(tree, event);
  return true;
}

bool DurableAdmission::markSocket(Ticket ticket, uint64_t home) {
  auto at = trees.find(ticket.tree);
  if (at == trees.end() || at->second.home != home || at->second.closing) return false;
  auto event = at->second.events.find(ticket.event);
  if (event == at->second.events.end() || event->second.phase != Phase::ACTIVE || event->second.socket)
    return false;
  event->second.socket = true;
  return true;
}

std::vector<DurableAdmission::Ticket> DurableAdmission::expire(Time now) {
  std::vector<Ticket> expired;
  for (auto& [treeId, tree]: trees) {
    for (auto it = tree.events.begin(); it != tree.events.end();) {
      auto event = it++;
      if (event->second.phase != Phase::WAITING || event->second.deadline > now) continue;
      expired.push_back({treeId, event->first});
      releaseEvent(tree, event);
      ++counters.expired;
    }
  }
  return expired;
}

bool DurableAdmission::beginReset(uint64_t tree, uint64_t home) {
  auto entry = trees.find(tree);
  if (entry == trees.end() || home == 0 || entry->second.home != home) return false;
  auto& pending = entry->second;
  pending.closing = true;
  pending.idleClosing = false;
  for (auto it = pending.events.begin(); it != pending.events.end();) {
    auto event = it++;
    if (event->second.phase == Phase::WAITING) releaseEvent(pending, event);
  }
  return true;
}

bool DurableAdmission::isIdleTree(uint64_t tree, uint64_t home) const {
  auto entry = trees.find(tree);
  return home != 0 && entry != trees.end() && entry->second.home == home &&
      !entry->second.closing && entry->second.events.empty();
}

void DurableAdmission::markResponseComplete(
    Ticket ticket, uint64_t home, Time now, bool holdResponseForTest) {
  auto tree = trees.find(ticket.tree);
  if (tree == trees.end() || home == 0 || tree->second.home != home || tree->second.closing) return;
  auto event = tree->second.events.find(ticket.event);
  if (event != tree->second.events.end() && event->second.phase == Phase::ACTIVE &&
      !event->second.socket && !event->second.responseCompletedAt) {
    event->second.responseCompletedAt = now;
    event->second.holdResponseForTest = holdResponseForTest;
  }
}

std::optional<DurableAdmission::Resources> DurableAdmission::detachForeground(Ticket ticket, uint64_t home) {
  auto tree = trees.find(ticket.tree);
  if (tree == trees.end() || home == 0 || tree->second.home != home || tree->second.closing)
    return std::nullopt;
  auto event = tree->second.events.find(ticket.event);
  if (event == tree->second.events.end() || event->second.phase != Phase::ACTIVE ||
      event->second.socket || !event->second.sharedTransport) return std::nullopt;
  auto amount = eventReservation(true);
  releaseEvent(tree->second, event);
  KJ_ASSERT(reserveAuxiliary(amount));
  return amount;
}

std::optional<DurableAdmission::Time> DurableAdmission::settlingDeadline(
    uint64_t tree, uint64_t home, Time now) const {
  auto entry = trees.find(tree);
  if (entry == trees.end() || home == 0 || entry->second.home != home || entry->second.closing ||
      entry->second.events.empty()) return std::nullopt;
  auto deadline = Time::max();
  for (const auto& [_, event]: entry->second.events) {
    if (event.phase != Phase::ACTIVE || event.socket || !event.responseCompletedAt) return std::nullopt;
    if (event.holdResponseForTest) continue;
    if (*event.responseCompletedAt > now ||
        now - *event.responseCompletedAt >= std::chrono::seconds(1)) return std::nullopt;
    deadline = std::min(deadline, *event.responseCompletedAt + std::chrono::seconds(1));
  }
  return deadline;
}

bool DurableAdmission::stopIdleTree(uint64_t tree, uint64_t home) {
  auto entry = trees.find(tree);
  if (entry == trees.end() || home == 0 || entry->second.home != home ||
      !entry->second.events.empty()) {
    return false;
  }
  if (!entry->second.closing) {
    entry->second.closing = true;
    entry->second.idleClosing = true;
  }
  return true;
}

bool DurableAdmission::stopIdleTreeWithSockets(uint64_t tree, uint64_t home) {
  auto at = trees.find(tree);
  if (at == trees.end() || home == 0 || at->second.home != home || at->second.events.empty())
    return false;
  for (const auto& [id, event]: at->second.events) {
    if (event.phase != Phase::ACTIVE || !event.socket) return false;
  }
  if (!at->second.closing) {
    at->second.closing = true;
    at->second.idleClosing = true;
  }
  return true;
}

bool DurableAdmission::resumeIdleTree(uint64_t tree, uint64_t home) {
  auto at = trees.find(tree);
  if (at == trees.end() || home == 0 || at->second.home != home || !at->second.idleClosing) {
    return false;
  }
  // Closing stopped admission. The only tickets that were allowed to stay
  // active when it started are the ordinary socket transports.
  at->second.closing = false;
  at->second.idleClosing = false;
  return true;
}

bool DurableAdmission::stopIdleTree(uint64_t tree, uint64_t home, Time lastUse, Time now) {
  return now - lastUse >= IDLE_DELAY && stopIdleTree(tree, home);
}

bool DurableAdmission::releaseTree(uint64_t tree, uint64_t home) {
  auto entry = trees.find(tree);
  if (entry == trees.end() || !entry->second.closing || entry->second.home != home ||
      !entry->second.events.empty()) {
    return false;
  }
  eraseTree(entry);
  return true;
}

std::vector<DurableAdmission::Ticket> DurableAdmission::failOpen(uint64_t tree) {
  auto entry = trees.find(tree);
  if (entry == trees.end() || entry->second.home != 0) return {};
  auto& pending = entry->second;
  std::vector<Ticket> refused;
  refused.reserve(pending.events.size());
  while (!pending.events.empty()) {
    auto event = pending.events.begin();
    refused.push_back({tree, event->first});
    releaseEvent(pending, event);
  }
  eraseTree(entry);
  return refused;
}

bool DurableAdmission::releaseUnassigned(uint64_t tree) {
  auto entry = trees.find(tree);
  if (entry == trees.end() || entry->second.home != 0 || !entry->second.events.empty())
    return false;
  eraseTree(entry);
  return true;
}

void DurableAdmission::releaseWaiting(Tree& tree, const Event& event) {
  --tree.waiting;
  tree.waitingBytes -= event.mailboxBytes;
  --counters.waiting;
  counters.waitingBytes -= event.mailboxBytes;
  release(counters.reserved, {.memory = event.bytes});
}

void DurableAdmission::releaseEvent(Tree& tree, std::map<uint64_t, Event>::iterator event) {
  if (event->second.phase == Phase::WAITING) {
    releaseWaiting(tree, event->second);
  } else {
    --counters.active;
  }
  release(counters.reserved, eventReservation(event->second.sharedTransport));
  tree.events.erase(event);
}

void DurableAdmission::eraseTree(std::map<uint64_t, Tree>::iterator entry) {
  KJ_ASSERT(entry->second.events.empty());
  objects.erase(entry->second.key);
  trees.erase(entry);
  --counters.trees;
  release(counters.reserved, limits.tree);
}

DurableIdleLifecycle::DurableIdleLifecycle(Time opened, std::chrono::seconds nonHibernatingDelay)
    : lastEvent(opened), lastUnblocked(opened), nonHibernatingDelay(nonHibernatingDelay) {
  KJ_REQUIRE(nonHibernatingDelay >= std::chrono::seconds(70) &&
      nonHibernatingDelay <= std::chrono::seconds(140));
}

void DurableIdleLifecycle::eventFinished(Time now) {
  lastEvent = now;
}

DurableIdleLifecycle::Pending DurableIdleLifecycle::pendingStarted(Time now) {
  return pending.insert(now);
}

void DurableIdleLifecycle::pendingFinished(Pending operation, Time now) {
  pending.erase(operation);
  if (pending.empty()) lastUnblocked = now;
}

DurableIdleLifecycle::Time DurableIdleLifecycle::idleSince() const {
  return std::max(lastEvent, lastUnblocked);
}

bool DurableIdleLifecycle::idleFor(Time now, std::chrono::seconds interval) const {
  return pending.empty() && now - idleSince() >= interval;
}

DurableIdleLifecycle::Decision DurableIdleLifecycle::check(
    Time now, bool hasOrdinarySocket, bool pressured) {
  if (ordinarySocket && !hasOrdinarySocket) lastUnblocked = now;
  ordinarySocket = hasOrdinarySocket;
  const auto idle = now - idleSince();
  if (!pending.empty() && now - *pending.rbegin() < std::chrono::minutes(15)) {
    return Decision::WAIT;
  }
  if (hasOrdinarySocket || !pending.empty()) {
    if (idle < nonHibernatingDelay) return Decision::WAIT;
    return pending.empty() ? Decision::RETIRE : Decision::CANCEL_PENDING;
  }
  return pressured || idle >= DurableAdmission::IDLE_DELAY ? Decision::RETIRE : Decision::WAIT;
}

}  // namespace workerd::server
