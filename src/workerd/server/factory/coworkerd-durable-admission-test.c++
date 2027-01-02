// Copyright (c) 2026 Cloudflare, Inc.
// Licensed under the Apache 2.0 license found in the LICENSE file or at:
//     https://opensource.org/licenses/Apache-2.0

#include "coworkerd-durable-admission.h"

#include <kj/test.h>
#include <vector>

namespace workerd::server {
namespace {

using Admission = DurableAdmission;
using Status = Admission::Status;
using Delivery = Admission::Delivery;
using Cancellation = Admission::Cancellation;
using namespace std::chrono_literals;

const Admission::Key first{"namespace", "first"};
const Admission::Key second{"namespace", "second"};
const Admission::Open open{1, 2, 3, 4, "definition", "Counter"};
constexpr Admission::Time now{};
constexpr Admission::Time deadline = now + 10s;
constexpr Admission::Limits limits{
  .capacity = {8, 50, 3000, 100},
  .tree = {1, 3, 50, 10},
  .event = {0, 1, 10, 0},
  .residentTarget = 4,
  .mailboxDepth = 2,
  .mailboxBytes = 100,
  .sharedMailboxBytes = 1024,
};

KJ_TEST("durable idle time follows the last completed event or blocker") {
  using Decision = DurableIdleLifecycle::Decision;
  DurableIdleLifecycle lifecycle(now, 93s);
  lifecycle.eventFinished(now + 2s);
  auto operation = lifecycle.pendingStarted(now + 3s);
  KJ_EXPECT(lifecycle.check(now + 20s, false, false) == Decision::WAIT);
  lifecycle.pendingFinished(operation, now + 22s);
  KJ_EXPECT(lifecycle.check(now + 32s - 1ns, false, false) == Decision::WAIT);
  KJ_EXPECT(lifecycle.check(now + 32s, false, false) == Decision::RETIRE);
  KJ_EXPECT(lifecycle.check(now + 50s, true, true) == Decision::WAIT);
  KJ_EXPECT(lifecycle.check(now + 115s - 1ns, true, false) == Decision::WAIT);
  KJ_EXPECT(lifecycle.check(now + 115s, true, false) == Decision::RETIRE);
  KJ_EXPECT(lifecycle.check(now + 116s, false, false) == Decision::WAIT);
  KJ_EXPECT(lifecycle.check(now + 126s, false, false) == Decision::RETIRE);
}

KJ_TEST("each pending operation has its own fifteen minute protection window") {
  using Decision = DurableIdleLifecycle::Decision;
  DurableIdleLifecycle lifecycle(now, 140s);
  auto earlier = lifecycle.pendingStarted(now + 4s);
  auto later = lifecycle.pendingStarted(now + 9min);
  KJ_EXPECT(lifecycle.check(now + 15min + 4s, false, true) == Decision::WAIT);
  KJ_EXPECT(lifecycle.check(now + 24min - 1ns, false, false) == Decision::WAIT);
  KJ_EXPECT(lifecycle.check(now + 24min, false, false) == Decision::CANCEL_PENDING);
  lifecycle.pendingFinished(later, now + 24min);
  KJ_EXPECT(lifecycle.check(now + 24min, false, false) == Decision::CANCEL_PENDING);
  lifecycle.pendingFinished(earlier, now + 24min);
  KJ_EXPECT(lifecycle.check(now + 24min + 10s, false, false) == Decision::RETIRE);
}

Admission::Ticket queued(Admission::Result result, bool needsHome) {
  KJ_REQUIRE(result.status == Status::QUEUED);
  KJ_EXPECT(result.needsHome == needsHome);
  KJ_REQUIRE(result.ticket.has_value());
  return *result.ticket;
}

uint64_t emptySharedMailboxEntry() {
  Admission table(limits, 1);
  queued(table.queueForHome(first, open, 1, 0, deadline, now, true), true);
  return table.state().waitingBytes;
}

KJ_TEST("shared events use the assigned home and no per-event transport descriptor") {
  auto settings = limits;
  settings.capacity.descriptors = 4;
  Admission table(settings, 1);
  const auto bootstrap = queued(table.queue(first, open, 0, deadline, now), true);
  const uint64_t home = 1;
  KJ_REQUIRE(table.publishHome(bootstrap.tree, home));
  KJ_REQUIRE(table.begin(bootstrap, home, first, open, now) == Delivery::ACCEPTED);
  KJ_REQUIRE(table.complete(bootstrap, home));
  const Admission::Resources transport{.descriptors = 1, .memory = 5};
  KJ_REQUIRE(table.reserveAuxiliary(transport));
  const auto baseline = table.state().reserved;
  KJ_REQUIRE(baseline.descriptors == settings.capacity.descriptors);

  KJ_EXPECT(table.queueForHome(first, open, home + 1, 7, deadline, now).status == Status::STALE);
  KJ_EXPECT(table.queueForHome(second, open, home, 7, deadline, now).status == Status::STALE);
  auto wrongEpoch = open;
  ++wrongEpoch.shardEpoch;
  KJ_EXPECT(table.queueForHome(first, wrongEpoch, home, 7, deadline, now).status == Status::STALE);
  KJ_EXPECT(table.state().reserved == baseline);

  const auto a = queued(table.queueForHome(first, open, home, 7, deadline, now), false);
  const auto b = queued(table.queueForHome(first, open, home, 7, deadline, now), false);
  const auto c = queued(table.queueForHome(first, open, home, 7, deadline, now), false);
  KJ_EXPECT(table.state().waiting == 3);
  KJ_EXPECT(table.state().waitingBytes == 3 * (emptySharedMailboxEntry() + 7));
  KJ_EXPECT(table.state().reserved.descriptors == baseline.descriptors);
  KJ_EXPECT(table.state().reserved.memory == baseline.memory + 3 * (settings.event.memory + 7));
  KJ_EXPECT(table.next(a.tree) == a);
  KJ_EXPECT(table.cancel(b) == Cancellation::RELEASED);
  KJ_REQUIRE(table.begin(a, home, first, open, now) == Delivery::ACCEPTED);
  KJ_EXPECT(table.next(a.tree) == c);
  KJ_REQUIRE(table.begin(c, home, first, open, now) == Delivery::ACCEPTED);
  KJ_EXPECT(table.cancel(a) == Cancellation::SIGNAL_HOME);
  KJ_EXPECT(table.state().reserved.memory == baseline.memory + 2 * settings.event.memory);
  KJ_REQUIRE(table.complete(a, home));
  KJ_REQUIRE(table.complete(c, home));
  KJ_EXPECT(table.state().reserved == baseline);
  KJ_REQUIRE(table.stopIdleTree(bootstrap.tree, home));
  KJ_EXPECT(table.queueForHome(first, open, home, 7, deadline, now).status == Status::RETIRING);
  KJ_EXPECT(table.state().reserved == baseline);
  table.releaseAuxiliary(transport);
  KJ_REQUIRE(table.releaseTree(bootstrap.tree, home));
  KJ_EXPECT(table.state().reserved == Admission::Resources{});
}

KJ_TEST("shared durable event admission names both mailbox and event memory limits") {
  auto settings = limits;
  const auto entry = emptySharedMailboxEntry();
  settings.capacity.memory = 100;
  settings.sharedMailboxBytes = 3 * entry + 30;
  Admission table(settings, 1);
  const auto bootstrap = queued(table.queue(first, open, 0, deadline, now), true);
  KJ_REQUIRE(table.publishHome(bootstrap.tree, 1));
  KJ_REQUIRE(table.begin(bootstrap, 1, first, open, now) == Delivery::ACCEPTED);
  KJ_REQUIRE(table.complete(bootstrap, 1));
  const auto a = queued(table.queueForHome(first, open, 1, 25, deadline, now), false);
  const auto beforeRefusal = table.state().reserved;
  const auto pastMailbox = settings.sharedMailboxBytes - table.state().waitingBytes - entry + 1;
  const auto mailbox = table.queueForHome(first, open, 1, pastMailbox, deadline, now);
  KJ_EXPECT(mailbox.status == Status::OVERLOADED &&
      mailbox.refusal != nullptr && kj::StringPtr(mailbox.refusal) == "mailbox-bytes");
  const auto b = queued(table.queueForHome(first, open, 1, 5, deadline, now), false);
  const auto reserved = beforeRefusal.memory + settings.event.memory + 5;
  KJ_REQUIRE(reserved == settings.capacity.memory);
  const auto full = table.queueForHome(first, open, 1, 0, deadline, now);
  KJ_EXPECT(full.status == Status::OVERLOADED && full.refusal != nullptr && kj::StringPtr(full.refusal) == "memory");
  KJ_EXPECT(table.cancel(a) == Cancellation::RELEASED);
  KJ_EXPECT(table.cancel(b) == Cancellation::RELEASED);
  KJ_EXPECT(table.state().reserved == settings.tree);
  KJ_EXPECT(table.state().waitingBytes == 0);
}

KJ_TEST("empty shared durable events consume mailbox entry bytes until delivery or cancellation") {
  auto settings = limits;
  const auto entry = emptySharedMailboxEntry();
  KJ_REQUIRE(entry > 0);
  settings.sharedMailboxBytes = 2 * entry;
  Admission table(settings, 1);
  const auto a = queued(table.queueForHome(first, open, 1, 0, deadline, now, true), true);
  KJ_REQUIRE(table.publishHome(a.tree, 1));
  const auto b = queued(table.queueForHome(first, open, 1, 0, deadline, now), false);
  auto refused = table.queueForHome(first, open, 1, 0, deadline, now);
  KJ_REQUIRE(refused.status == Status::OVERLOADED);
  KJ_EXPECT(kj::StringPtr(refused.refusal) == "mailbox-bytes");
  KJ_EXPECT(table.state().waitingBytes == settings.sharedMailboxBytes);
  KJ_REQUIRE(table.cancel(b) == Cancellation::RELEASED);
  const auto c = queued(table.queueForHome(first, open, 1, 0, deadline, now), false);
  KJ_EXPECT(table.next(a.tree) == a);
  KJ_REQUIRE(table.begin(a, 1, first, open, now) == Delivery::ACCEPTED);
  KJ_EXPECT(table.next(c.tree) == c);
  KJ_EXPECT(table.state().waitingBytes == entry);
  KJ_REQUIRE(table.cancel(c) == Cancellation::RELEASED);
  KJ_REQUIRE(table.complete(a, 1));
  KJ_EXPECT(table.state().waitingBytes == 0);
  KJ_EXPECT(table.state().reserved == settings.tree);
}

KJ_TEST("shared durable mailbox bytes limit each object independently") {
  auto settings = limits;
  const auto bytes = emptySharedMailboxEntry();
  settings.mailboxBytes = 2 * bytes;
  settings.sharedMailboxBytes = 0;
  Admission table(settings, 1);
  const auto a = queued(table.queueForHome(first, open, 1, 0, deadline, now, true), true);
  KJ_REQUIRE(table.publishHome(a.tree, 1));
  const auto b = queued(table.queueForHome(first, open, 1, 0, deadline, now), false);
  const auto blocked = table.queueForHome(first, open, 1, 0, deadline, now);
  KJ_REQUIRE(blocked.status == Status::OVERLOADED && blocked.refusal != nullptr);
  KJ_EXPECT(kj::StringPtr(blocked.refusal) == "mailbox-bytes");

  const auto neighbor = queued(table.queueForHome(second, open, 1, 0, deadline, now, true), true);
  KJ_REQUIRE(table.publishHome(neighbor.tree, 1));
  KJ_EXPECT(table.state().waitingBytes == 3 * bytes);
  KJ_EXPECT(table.cancel(a) == Cancellation::RELEASED);
  KJ_EXPECT(table.cancel(b) == Cancellation::RELEASED);
  KJ_EXPECT(table.cancel(neighbor) == Cancellation::RELEASED);
  KJ_EXPECT(table.state().waitingBytes == 0);
  KJ_EXPECT(table.state().reserved == (Admission::Resources{
    .threads = 2 * settings.tree.threads,
    .descriptors = 2 * settings.tree.descriptors,
    .memory = 2 * settings.tree.memory,
    .addressSpace = 2 * settings.tree.addressSpace,
  }));
}

KJ_TEST("shared durable waiting capacity follows its byte budget beyond the old cap") {
  auto settings = limits;
  const auto entry = emptySharedMailboxEntry();
  settings.capacity.memory = 8ull << 20;
  settings.event.memory = 4096;
  settings.mailboxBytes = 2ull << 20;
  settings.sharedMailboxBytes = 3ull << 20;
  Admission table(settings, 1);
  const auto head = queued(table.queueForHome(first, open, 1, 0, deadline, now, true), true);
  KJ_REQUIRE(table.publishHome(head.tree, 1));
  std::vector<Admission::Ticket> waiting{head};
  uint64_t payload = 0;
  for (size_t i = 1; i < 600; ++i) {
    const uint64_t bytes = i % 2 == 0 ? 0 : 1024;
    waiting.push_back(queued(table.queueForHome(first, open, 1, bytes, deadline, now), false));
    payload += bytes;
  }
  KJ_EXPECT(table.state().waiting == 600);
  KJ_EXPECT(entry > 0 && entry < settings.event.memory);
  KJ_EXPECT(table.state().waitingBytes == 600 * entry + payload);
  KJ_EXPECT(table.state().reserved.memory == settings.tree.memory + 600 * settings.event.memory + payload);
  const auto remaining = settings.sharedMailboxBytes - table.state().waitingBytes;
  auto tooLarge = table.queueForHome(first, open, 1, remaining, deadline, now);
  KJ_REQUIRE(tooLarge.status == Status::OVERLOADED);
  KJ_EXPECT(kj::StringPtr(tooLarge.refusal) == "mailbox-bytes");
  for (auto ticket: waiting) KJ_REQUIRE(table.cancel(ticket) == Cancellation::RELEASED);
  KJ_EXPECT(table.state().waitingBytes == 0 && table.state().reserved == settings.tree);
}

KJ_TEST("a cold shared open can publish its tree without another descriptor") {
  auto settings = limits;
  const Admission::Resources transport{.descriptors = 1, .memory = 5};
  settings.capacity.descriptors = settings.tree.descriptors + transport.descriptors;
  Admission table(settings, 1);
  KJ_REQUIRE(table.reserveAuxiliary(transport));
  KJ_EXPECT(!table.hasTree(first));
  KJ_EXPECT(table.state().waiting == 0);

  const uint64_t home = 1;
  const auto refused = queued(table.queueForHome(first, open, home, 7, deadline, now, true), true);
  KJ_REQUIRE(table.refuseWaiting(refused, false));
  KJ_REQUIRE(table.releaseUnassigned(refused.tree));
  KJ_EXPECT(table.state().reserved == transport);
  KJ_EXPECT(!table.hasTree(first));

  const auto call = queued(table.queueForHome(first, open, home, 7, deadline, now, true), true);
  KJ_EXPECT(table.state().reserved.descriptors == settings.capacity.descriptors);
  KJ_REQUIRE(table.publishHome(call.tree, home));
  KJ_EXPECT(table.assignedHome(first, open) == home);
  const auto before = table.state().reserved;
  KJ_EXPECT(table.queueForHome(first, open, home + 1, 7, deadline, now, true).status == Status::STALE);
  auto fenced = open;
  ++fenced.openId;
  KJ_EXPECT(table.queueForHome(first, fenced, home, 7, deadline, now, true).status == Status::STALE);
  KJ_EXPECT(table.state().reserved == before);
  KJ_REQUIRE(table.begin(call, home, first, open, now) == Delivery::ACCEPTED);
  const auto activeReservation = table.state().reserved;
  KJ_EXPECT(!table.detachForeground(call, home + 1).has_value());
  const auto foreground = table.detachForeground(call, home);
  KJ_REQUIRE(foreground.has_value());
  KJ_EXPECT(foreground->descriptors == 0);
  KJ_EXPECT(table.state().active == 0);
  KJ_EXPECT(table.state().reserved == activeReservation);
  KJ_EXPECT(!table.detachForeground(call, home).has_value());
  KJ_EXPECT(!table.complete(call, home));
  KJ_REQUIRE(table.stopIdleTree(call.tree, home));
  KJ_REQUIRE(table.releaseTree(call.tree, home));
  table.releaseAuxiliary(*foreground);
  KJ_EXPECT(table.state().reserved == transport);
  table.releaseAuxiliary(transport);
  KJ_EXPECT(table.state().reserved == Admission::Resources{});
}

KJ_TEST("answered events can settle without releasing the home or its credits early") {
  Admission table(limits, 1);
  const auto firstCall = queued(table.queue(first, open, 0, deadline, now), true);
  KJ_REQUIRE(table.publishHome(firstCall.tree, 1));
  KJ_REQUIRE(table.begin(firstCall, 1, first, open, now) == Delivery::ACCEPTED);
  table.markResponseComplete(firstCall, 2, now);
  KJ_EXPECT(!table.isSettlingTree(firstCall.tree, 1, now));
  table.markResponseComplete(firstCall, 1, now);
  KJ_EXPECT(table.isSettlingTree(firstCall.tree, 1, now));
  KJ_EXPECT(!table.stopIdleTree(firstCall.tree, 1));
  KJ_EXPECT(table.state().active == 1);

  const auto secondCall = queued(table.queue(first, open, 0, deadline, now), false);
  KJ_EXPECT(!table.isSettlingTree(firstCall.tree, 1, now));
  KJ_REQUIRE(table.begin(secondCall, 1, first, open, now) == Delivery::ACCEPTED);
  KJ_EXPECT(!table.isSettlingTree(firstCall.tree, 1, now));
  table.markResponseComplete(secondCall, 1, now + 250ms);
  KJ_EXPECT(table.settlingDeadline(firstCall.tree, 1, now + 250ms) == now + 1s);
  KJ_EXPECT(!table.settlingDeadline(firstCall.tree, 1, now + 1s));
  KJ_EXPECT(!table.settlingDeadline(firstCall.tree, 2, now + 250ms));
  KJ_EXPECT(table.cancel(secondCall) == Cancellation::SIGNAL_HOME);
  KJ_EXPECT(!table.isSettlingTree(firstCall.tree, 1, now));
  KJ_EXPECT(table.complete(secondCall, 1));
  KJ_EXPECT(table.isSettlingTree(firstCall.tree, 1, now));
  KJ_EXPECT(table.complete(firstCall, 1));
  KJ_EXPECT(table.stopIdleTree(firstCall.tree, 1));
}

KJ_TEST("an answered session expires from settling without returning its active credit") {
  Admission table(limits, 1);
  const auto call = queued(table.queue(first, open, 0, deadline, now), true);
  KJ_REQUIRE(table.publishHome(call.tree, 1));
  KJ_REQUIRE(table.begin(call, 1, first, open, now) == Delivery::ACCEPTED);
  const auto completed = now + 2s;
  KJ_EXPECT(!table.isSettlingTree(call.tree, 1, completed));
  table.markResponseComplete(call, 1, completed);
  KJ_EXPECT(table.isSettlingTree(call.tree, 1, completed));
  for (auto elapsed = 50ms; elapsed < 1s; elapsed += 50ms) {
    KJ_EXPECT(table.isSettlingTree(call.tree, 1, completed + elapsed));
  }
  table.markResponseComplete(call, 1, completed + 900ms);
  KJ_EXPECT(table.isSettlingTree(call.tree, 1, completed + 1s - 1ns));
  KJ_EXPECT(!table.isSettlingTree(call.tree, 1, completed + 1s));
  table.markResponseComplete(call, 1, completed + 1100ms);
  KJ_EXPECT(!table.isSettlingTree(call.tree, 1, completed + 5s));
  KJ_EXPECT(!table.isIdleTree(call.tree, 1));
  KJ_EXPECT(!table.stopIdleTree(call.tree, 1));
  KJ_EXPECT(table.state().active == 1);
  KJ_EXPECT(table.state().waiting == 0);
  KJ_REQUIRE(table.complete(call, 1));
  KJ_EXPECT(table.isIdleTree(call.tree, 1));
}

KJ_TEST("the held response fixture settles through release until event removal") {
  Admission table(limits, 1);
  const auto call = queued(table.queue(first, open, 0, deadline, now), true);
  KJ_REQUIRE(table.publishHome(call.tree, 1));
  KJ_REQUIRE(table.begin(call, 1, first, open, now) == Delivery::ACCEPTED);
  table.markResponseComplete(call, 1, now, true);
  KJ_EXPECT(table.isSettlingTree(call.tree, 1, now + 2s));

  // The gate is gone. Observe admission in the gap before the session
  // removes its event, even if the completion notification arrives again.
  table.markResponseComplete(call, 1, now + 3s);
  KJ_EXPECT(table.isSettlingTree(call.tree, 1, now + 3s));
  KJ_EXPECT(!table.isIdleTree(call.tree, 1));
  KJ_REQUIRE(table.complete(call, 1));
  KJ_EXPECT(!table.isSettlingTree(call.tree, 1, now + 3s));
  KJ_EXPECT(table.isIdleTree(call.tree, 1));

  const auto next = queued(table.queue(first, open, 0, deadline, now + 3s), false);
  KJ_REQUIRE(table.begin(next, 1, first, open, now + 3s) == Delivery::ACCEPTED);
  table.markResponseComplete(next, 1, now + 3s);
  KJ_EXPECT(table.isSettlingTree(next.tree, 1, now + 4s - 1ns));
  KJ_EXPECT(!table.isSettlingTree(next.tree, 1, now + 4s));
}

KJ_TEST("retiring idle sockets fences admission and waits for their session credits") {
  Admission table(limits, 1);
  const auto socket = queued(table.queue(first, open, 0, deadline, now), true);
  KJ_REQUIRE(table.publishHome(socket.tree, 1));
  KJ_REQUIRE(table.begin(socket, 1, first, open, now) == Delivery::ACCEPTED);
  KJ_EXPECT(table.markSocket(socket, 1));
  const auto call = queued(table.queue(first, open, 0, deadline, now), false);
  KJ_EXPECT(!table.stopIdleTreeWithSockets(socket.tree, 1));
  KJ_REQUIRE(table.begin(call, 1, first, open, now) == Delivery::ACCEPTED);
  KJ_EXPECT(!table.stopIdleTreeWithSockets(socket.tree, 1));
  KJ_EXPECT(table.complete(call, 1));
  KJ_EXPECT(table.stopIdleTreeWithSockets(socket.tree, 1));
  KJ_EXPECT(table.queue(first, open, 0, deadline, now).status == Status::RETIRING);
  KJ_REQUIRE(table.resumeIdleTree(socket.tree, 1));
  const auto afterRefusal = queued(table.queue(first, open, 0, deadline, now), false);
  KJ_REQUIRE(table.begin(afterRefusal, 1, first, open, now) == Delivery::ACCEPTED);
  KJ_REQUIRE(table.complete(afterRefusal, 1));
  KJ_REQUIRE(table.stopIdleTreeWithSockets(socket.tree, 1));
  KJ_EXPECT(!table.releaseTree(socket.tree, 1));
  KJ_EXPECT(table.complete(socket, 1));
  KJ_EXPECT(table.releaseTree(socket.tree, 1));
}

KJ_TEST("capacity recovery can select only a published tree with a drained mailbox") {
  auto oneTree = limits;
  oneTree.residentTarget = 1;
  Admission table(oneTree, 1);
  const auto active = queued(table.queue(first, open, 0, deadline, now), true);
  KJ_EXPECT(!table.isIdleTree(active.tree, 1));
  KJ_REQUIRE(table.publishHome(active.tree, 1));
  KJ_EXPECT(!table.isIdleTree(active.tree, 1));
  KJ_REQUIRE(table.begin(active, 1, first, open, now) == Delivery::ACCEPTED);
  const auto waiting = queued(table.queue(first, open, 0, deadline, now), false);
  const auto secondWaiting = queued(table.queue(first, open, 0, deadline, now), false);
  const auto fullMailbox = table.queue(first, open, 0, deadline, now, true);
  KJ_EXPECT(fullMailbox.status == Status::OVERLOADED && !fullMailbox.newTreeCapacityRefused);
  const auto result = table.queue(second, open, 0, deadline, now, true);
  KJ_EXPECT(result.status == Status::OVERLOADED && result.newTreeCapacityRefused);
  KJ_EXPECT(table.state().overloads == 1);
  KJ_EXPECT(!table.queue(second, open, limits.mailboxBytes + 1, deadline, now).newTreeCapacityRefused);
  KJ_REQUIRE(table.complete(active, 1));
  KJ_EXPECT(!table.isIdleTree(active.tree, 1));
  KJ_REQUIRE(table.refuseWaiting(waiting));
  KJ_REQUIRE(table.refuseWaiting(secondWaiting));
  KJ_EXPECT(table.isIdleTree(active.tree, 1));
  KJ_EXPECT(!table.isIdleTree(active.tree, 2));
  KJ_REQUIRE(table.stopIdleTree(active.tree, 1));
  KJ_EXPECT(!table.isIdleTree(active.tree, 1));
  KJ_EXPECT(table.queue(second, open, 0, deadline, now).status == Status::OVERLOADED);
  KJ_REQUIRE(table.releaseTree(active.tree, 1));
  queued(table.queue(second, open, 0, deadline, now), true);
}

KJ_TEST("the last tree at a resident ceiling waits briefly for a database") {
  auto twoTrees = limits;
  twoTrees.residentTarget = 2;
  Admission table(twoTrees, 1);
  table.preferDatabaseTree(now + 100ms);
  const auto ordinary = queued(table.queue(first, open, 0, deadline, now), true);
  KJ_REQUIRE(table.publishHome(ordinary.tree, 1));
  // A warm tenant can still open another request in its existing tree.
  queued(table.queue(first, open, 0, deadline, now), false);
  KJ_EXPECT(table.queue(second, open, 0, deadline, now + 99ms).status == Status::OVERLOADED);
  queued(table.queue(second, open, 0, deadline, now + 99ms, true), true);
}

KJ_TEST("a tree preference protects available credits and obeys its endpoint") {
  auto credits = limits;
  credits.residentTarget = 0;
  credits.capacity.descriptors = limits.tree.descriptors + limits.event.descriptors;
  Admission table(credits, 1);
  table.preferDatabaseTree(now + 1s);
  table.limitDatabaseTreePreference(now + 100ms);
  KJ_EXPECT(table.queue(first, open, 0, deadline, now + 99ms).status == Status::OVERLOADED);
  queued(table.queue(first, open, 0, deadline, now + 100ms), true);

  Admission consumed(credits, 1);
  consumed.preferDatabaseTree(now + 1s);
  consumed.claimDatabaseTree();
  consumed.limitDatabaseTreePreference(now + 100ms);
  queued(consumed.queue(first, open, 0, deadline, now), true);
}

KJ_TEST("failure to reserve an event for a new tree can request capacity recovery") {
  auto constrained = limits;
  constrained.capacity.descriptors = limits.tree.descriptors + limits.event.descriptors;
  Admission table(constrained, 1);
  queued(table.queue(first, open, 0, deadline, now), true);
  const auto refused = table.queue(second, open, 0, deadline, now, true);
  KJ_EXPECT(refused.status == Status::OVERLOADED && refused.newTreeCapacityRefused);
  KJ_EXPECT(table.state().overloads == 0);
  table.recordOverload();
  KJ_EXPECT(table.state().overloads == 1);
}

KJ_TEST("durable admission fences the generation, identity, home and queued event") {
  Admission table(limits, 1);
  auto stale = open;
  stale.generation = 2;
  KJ_EXPECT(table.queue(first, stale, 40, deadline, now).status == Status::STALE);
  const auto event = queued(table.queue(first, open, 40, deadline, now), true);
  const auto queuedAfter = queued(table.queue(first, open, 30, deadline, now), false);
  KJ_EXPECT(!table.next(event.tree).has_value());
  KJ_EXPECT(table.begin(event, 9, first, open, now) == Delivery::STALE);
  KJ_EXPECT(table.publishHome(event.tree, 9));
  KJ_EXPECT(!table.publishHome(event.tree, 10));
  KJ_EXPECT((table.homeFor(event.tree) == 9));
  KJ_EXPECT((table.next(event.tree) == event));

  for (auto changed:
      {&Admission::Open::dataEpoch, &Admission::Open::shardEpoch, &Admission::Open::openId}) {
    stale = open;
    ++(stale.*changed);
    KJ_EXPECT(table.queue(first, stale, 10, deadline, now).status == Status::STALE);
    KJ_EXPECT(table.begin(event, 9, first, stale, now) == Delivery::STALE);
  }
  stale = open;
  stale.definition = "another definition";
  KJ_EXPECT(table.begin(event, 9, first, stale, now) == Delivery::STALE);
  stale = open;
  stale.className = "OtherCounter";
  KJ_EXPECT(table.begin(event, 9, first, stale, now) == Delivery::STALE);
  KJ_EXPECT(table.begin(event, 9, second, open, now) == Delivery::STALE);
  KJ_EXPECT(table.begin(event, 10, first, open, now) == Delivery::STALE);
  KJ_EXPECT(table.begin(queuedAfter, 9, first, open, now) == Delivery::STALE);
  KJ_EXPECT(table.begin(event, 9, first, open, now) == Delivery::ACCEPTED);
  KJ_EXPECT(table.begin(event, 9, first, open, now) == Delivery::STALE);
  KJ_EXPECT(table.begin(queuedAfter, 9, first, open, now) == Delivery::ACCEPTED);
  KJ_EXPECT(table.state().active == 2);
}

KJ_TEST("durable admission bounds waiting events and bytes per object") {
  Admission table(limits, 1);
  const auto firstEvent = queued(table.queue(first, open, 70, deadline, now), true);
  KJ_EXPECT(table.queue(first, open, 31, deadline, now).status == Status::OVERLOADED);
  const auto other = queued(table.queue(second, open, 100, deadline, now), true);
  const auto secondEvent = queued(table.queue(first, open, 30, deadline, now), false);
  KJ_EXPECT(table.queue(first, open, 0, deadline, now).status == Status::OVERLOADED);
  KJ_EXPECT(table.state().waiting == 3);
  KJ_EXPECT(table.state().waitingBytes == 200);
  KJ_EXPECT(table.publishHome(firstEvent.tree, 1));
  KJ_EXPECT(table.begin(firstEvent, 1, first, open, now) == Delivery::ACCEPTED);
  KJ_EXPECT((table.next(firstEvent.tree) == secondEvent));
  KJ_EXPECT(table.state().waitingBytes == 130);
  queued(table.queue(first, open, 70, deadline, now), false);
  KJ_EXPECT((table.failOpen(other.tree) == std::vector{other}));
  KJ_EXPECT(table.state().waitingBytes == 100);
  KJ_EXPECT(table.state().overloads == 2);
}

KJ_TEST("durable admission expires queued events and releases each reservation once") {
  Admission table(limits, 1);
  KJ_EXPECT(table.queue(first, open, 50, now, now).status == Status::EXPIRED);
  const auto active = queued(table.queue(first, open, 70, deadline, now), true);
  KJ_EXPECT(table.publishHome(active.tree, 1));
  KJ_EXPECT(table.begin(active, 1, first, open, now) == Delivery::ACCEPTED);
  const auto expiring = queued(table.queue(first, open, 80, deadline, now), false);
  const auto canceled = queued(table.queue(first, open, 20, deadline, now), false);
  KJ_EXPECT(table.cancel(canceled) == Cancellation::RELEASED);
  KJ_EXPECT(table.cancel(canceled) == Cancellation::GONE);
  KJ_EXPECT(table.expire(deadline - 1ms).empty());
  KJ_EXPECT((table.expire(deadline) == std::vector{expiring}));
  KJ_EXPECT(table.expire(deadline).empty());
  KJ_EXPECT(table.state().active == 1);
  KJ_EXPECT(table.state().waiting == 0);
  KJ_EXPECT(table.cancel(active) == Cancellation::SIGNAL_HOME);
  KJ_EXPECT(table.cancel(active) == Cancellation::GONE);
  KJ_EXPECT(table.state().reserved.descriptors == 4);
  KJ_EXPECT(!table.stopIdleTree(active.tree, 1));
  KJ_EXPECT(!table.complete(active, 2));
  KJ_EXPECT(table.complete(active, 1));
  KJ_EXPECT(!table.complete(active, 1));
  KJ_EXPECT((table.state().reserved == limits.tree));
  const auto late = queued(table.queue(first, open, 100, deadline + 1s, deadline), false);
  KJ_EXPECT(table.begin(late, 1, first, open, deadline + 1s) == Delivery::EXPIRED);
  KJ_EXPECT(table.state().expired == 3);
  KJ_EXPECT((table.state().reserved == limits.tree));
}

KJ_TEST("home refusal returns waiting credit once without canceling an active event") {
  Admission table(limits, 1);
  const auto active = queued(table.queue(first, open, 10, deadline, now), true);
  KJ_REQUIRE(table.publishHome(active.tree, 1));
  KJ_REQUIRE(table.begin(active, 1, first, open, now) == Delivery::ACCEPTED);
  const auto reserved = table.state().reserved;
  const auto waiting = queued(table.queue(first, open, 20, deadline, now), false);
  KJ_EXPECT(!table.refuseWaiting(active));
  KJ_EXPECT(table.state().active == 1);
  KJ_EXPECT(table.state().overloads == 0);
  KJ_EXPECT(table.refuseWaiting(waiting));
  KJ_EXPECT(!table.refuseWaiting(waiting));
  KJ_EXPECT(table.state().overloads == 1);
  KJ_EXPECT(table.state().waiting == 0);
  KJ_EXPECT((table.state().reserved == reserved));
  KJ_EXPECT(table.complete(active, 1));
  KJ_EXPECT(table.stopIdleTree(active.tree, 1));
  KJ_EXPECT(table.releaseTree(active.tree, 1));

  const auto unassigned = queued(table.queue(second, open, 20, deadline, now), true);
  KJ_EXPECT(table.refuseWaiting(unassigned));
  KJ_EXPECT(table.releaseUnassigned(unassigned.tree));
  KJ_EXPECT((table.state().reserved == Admission::Resources{}));
  KJ_EXPECT(table.state().overloads == 2);
}

KJ_TEST("durable reset closes admission while active events drain") {
  Admission table(limits, 1);
  const auto active = queued(table.queue(first, open, 30, deadline, now), true);
  KJ_ASSERT(table.publishHome(active.tree, 1));
  KJ_ASSERT(table.begin(active, 1, first, open, now) == Delivery::ACCEPTED);
  const auto activeResources = table.state().reserved;
  const auto waiting = queued(table.queue(first, open, 40, deadline, now), false);
  KJ_EXPECT(!table.beginReset(active.tree, 2));
  KJ_EXPECT(table.state().waiting == 1);
  KJ_ASSERT(table.beginReset(active.tree, 1));
  KJ_EXPECT(table.state().waiting == 0);
  KJ_EXPECT(table.state().active == 1);
  KJ_EXPECT((table.state().reserved == activeResources));
  KJ_EXPECT(!table.releaseTree(active.tree, 1));
  KJ_EXPECT(!table.stopIdleTree(active.tree, 1));
  KJ_EXPECT(table.begin(waiting, 1, first, open, now) == Delivery::STALE);
  KJ_EXPECT(!table.next(active.tree).has_value());
  for (unsigned i = 0; i < 100; ++i) {
    KJ_EXPECT(table.queue(first, open, 30, deadline, now).status == Status::STALE);
  }
  KJ_EXPECT(table.cancel(active) == Cancellation::SIGNAL_HOME);
  KJ_EXPECT(table.beginReset(active.tree, 1));
  KJ_EXPECT(table.state().active == 1);
  KJ_EXPECT(table.complete(active, 1));
  KJ_EXPECT(table.stopIdleTree(active.tree, 1));
  KJ_EXPECT(table.releaseTree(active.tree, 1));
  KJ_EXPECT((table.state().reserved == Admission::Resources{}));
  const auto replacement = queued(table.queue(first, open, 30, deadline, now), true);
  KJ_EXPECT(replacement.tree != active.tree);
}

KJ_TEST("durable admission retains a closing tree until its home acknowledges release") {
  Admission table(limits, 1);
  const auto old = queued(table.queue(first, open, 30, deadline, now), true);
  KJ_EXPECT(table.publishHome(old.tree, 1));
  KJ_EXPECT(table.cancel(old) == Cancellation::RELEASED);
  KJ_EXPECT(!table.stopIdleTree(old.tree, 2));
  KJ_EXPECT(table.stopIdleTree(old.tree, 1));
  KJ_EXPECT(!table.assignedHome(first, open));
  KJ_EXPECT(table.registrationHome(first, open) == 1);
  auto mismatched = open;
  ++mismatched.openId;
  KJ_EXPECT(!table.registrationHome(first, mismatched));
  KJ_EXPECT(table.queue(first, open, 30, deadline, now).status == Status::RETIRING);
  KJ_EXPECT(!table.resumeIdleTree(old.tree, 2));
  KJ_ASSERT(table.resumeIdleTree(old.tree, 1));
  const auto saved = queued(table.queue(first, open, 30, deadline, now), false);
  KJ_EXPECT(saved.tree == old.tree);
  KJ_EXPECT(table.cancel(saved) == Cancellation::RELEASED);
  KJ_ASSERT(table.stopIdleTree(old.tree, 1));
  KJ_EXPECT(!table.releaseTree(old.tree, 2));
  KJ_EXPECT(table.state().trees == 1);
  KJ_EXPECT((table.state().reserved == limits.tree));
  KJ_EXPECT(table.releaseTree(old.tree, 1));
  KJ_EXPECT(!table.registrationHome(first, open));
  KJ_EXPECT((table.state().reserved == Admission::Resources{}));

  auto nextOpen = open;
  ++nextOpen.openId;
  const auto replacement = queued(table.queue(first, nextOpen, 30, deadline, now), true);
  KJ_EXPECT(replacement.tree != old.tree);
  KJ_EXPECT(table.publishHome(replacement.tree, 1));
  KJ_EXPECT(!table.releaseTree(old.tree, 1));
  KJ_EXPECT(table.begin(replacement, 1, first, nextOpen, now) == Delivery::ACCEPTED);
}

KJ_TEST("durable admission returns an unassigned tree only when its final waiting call leaves") {
  Admission table(limits, 1);
  const auto leaving = queued(table.queue(first, open, 30, deadline, now), true);
  const auto waiting = queued(table.queue(first, open, 40, deadline, now), false);
  KJ_EXPECT(table.cancel(leaving) == Cancellation::RELEASED);
  KJ_EXPECT(!table.releaseUnassigned(leaving.tree));
  KJ_EXPECT(table.state().trees == 1);
  KJ_EXPECT(table.cancel(waiting) == Cancellation::RELEASED);
  KJ_EXPECT(table.releaseUnassigned(waiting.tree));
  KJ_EXPECT(!table.releaseUnassigned(waiting.tree));
  KJ_EXPECT((table.state().reserved == Admission::Resources{}));
}

KJ_TEST("durable idle retirement fences reentry and cancellation at the clock boundary") {
  Admission table(limits, 1);
  auto clock = now;
  auto lastUse = clock;
  const auto firstCall = queued(table.queue(first, open, 0, clock + 30s, clock), true);
  KJ_ASSERT(table.publishHome(firstCall.tree, 1));
  KJ_ASSERT(table.begin(firstCall, 1, first, open, clock) == Delivery::ACCEPTED);
  KJ_ASSERT(table.complete(firstCall, 1));

  clock = now + 10s - 1ns;
  KJ_EXPECT(!table.stopIdleTree(firstCall.tree, 1, lastUse, clock));
  clock += 1ns;
  // Reentry wins the routing lock at the idle deadline. A timer with an old
  // last-use sample cannot close a tree that now owns a waiting event.
  const auto reentry = queued(table.queue(first, open, 20, clock + 30s, clock), false);
  KJ_EXPECT(!table.stopIdleTree(firstCall.tree, 1, lastUse, clock));
  KJ_ASSERT(table.begin(reentry, 1, first, open, clock) == Delivery::ACCEPTED);
  clock += 20s;
  KJ_EXPECT(!table.stopIdleTree(firstCall.tree, 1, lastUse, clock));
  KJ_EXPECT(table.cancel(reentry) == Cancellation::SIGNAL_HOME);
  KJ_EXPECT(!table.stopIdleTree(firstCall.tree, 1, lastUse, clock));
  KJ_ASSERT(table.complete(reentry, 1));
  lastUse = clock;
  KJ_EXPECT(!table.stopIdleTree(firstCall.tree, 1, lastUse, clock + 10s - 1ns));

  clock += 10s;
  // Retirement wins this time. The old reservation is held until home close;
  // a stale completion must not affect the replacement's independent identity.
  KJ_ASSERT(table.stopIdleTree(firstCall.tree, 1, lastUse, clock));
  KJ_EXPECT(table.queue(first, open, 0, clock + 30s, clock).status == Status::RETIRING);
  KJ_EXPECT((table.state().reserved == limits.tree));
  KJ_ASSERT(table.releaseTree(firstCall.tree, 1));
  const auto reopened = queued(table.queue(first, open, 0, clock + 30s, clock), true);
  KJ_EXPECT(reopened.tree != firstCall.tree);
  KJ_ASSERT(table.publishHome(reopened.tree, 2));
  KJ_EXPECT(!table.complete(reentry, 1));
  KJ_EXPECT(!table.releaseTree(firstCall.tree, 1));
  KJ_EXPECT(table.begin(reopened, 2, first, open, clock) == Delivery::ACCEPTED);
  KJ_ASSERT(table.complete(reopened, 2));
  KJ_ASSERT(table.stopIdleTree(reopened.tree, 2, clock, clock + 10s));
  KJ_ASSERT(table.releaseTree(reopened.tree, 2));
  KJ_EXPECT((table.state().reserved == Admission::Resources{}));
}

KJ_TEST("each durable reservation ceiling refuses before publishing a new tree") {
  auto below = limits;
  // The resident count is disabled. Cap capacity at one tree and event in each dimension in turn.
  below.residentTarget = 0;
  for (auto [dimension, reason]: {std::pair{&Admission::Resources::threads, "threads"},
         std::pair{&Admission::Resources::descriptors, "descriptors"},
         std::pair{&Admission::Resources::memory, "memory"},
         std::pair{&Admission::Resources::addressSpace, "address-space"}}) {
    below.capacity = limits.capacity;
    below.capacity.*dimension = limits.tree.*dimension + limits.event.*dimension;
    Admission table(below, 1);
    const auto reservation = queued(table.queue(first, open, 0, deadline, now), true);
    const auto before = table.state().reserved;
    const auto refused = table.queue(second, open, 0, deadline, now);
    KJ_EXPECT(refused.status == Status::OVERLOADED);
    KJ_REQUIRE(refused.refusal != nullptr);
    KJ_EXPECT(std::string_view(refused.refusal) == reason);
    KJ_EXPECT(table.state().trees == 1);
    KJ_EXPECT((table.state().reserved == before));
    KJ_EXPECT((table.failOpen(reservation.tree) == std::vector{reservation}));
    KJ_EXPECT((table.state().reserved == Admission::Resources{}));
    queued(table.queue(second, open, 0, deadline, now), true);
  }
  below = limits;
  below.residentTarget = 1;
  Admission table(below, 1);
  const auto reservation = queued(table.queue(first, open, 0, deadline, now), true);
  const auto refused = table.queue(second, open, 0, deadline, now);
  KJ_EXPECT(refused.status == Status::OVERLOADED);
  KJ_REQUIRE(refused.refusal != nullptr);
  KJ_EXPECT(std::string_view(refused.refusal) == "resident-target");
  KJ_EXPECT((table.failOpen(reservation.tree) == std::vector{reservation}));
  queued(table.queue(second, open, 0, deadline, now), true);
}

}  // namespace
}  // namespace workerd::server
