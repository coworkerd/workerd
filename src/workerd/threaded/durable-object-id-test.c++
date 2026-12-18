// Copyright 2026 The Coworkerd Authors
// Licensed under the Apache 2.0 license found in the LICENSE file or at:
//     https://opensource.org/licenses/Apache-2.0

#include "durable-object-id.h"

#include <workerd/threaded/protocol.capnp.h>
#include <workerd/util/sqlite-metadata.h>

#include <capnp/message.h>
#include <kj/test.h>

namespace workerd::threaded {
namespace {

constexpr auto SPACE = "0000000000000000000000000000000000000000000000000000000000000000"_kj;

KJ_TEST("alarm name lookup accepts a string root and only follows a global root ID") {
  using Id = kj::OneOf<kj::Own<ActorIdFactory::ActorId>, kj::String>;
  Id local(kj::str("retired"));
  KJ_EXPECT(alarmRootId(local, 0) == kj::none);
  KJ_EXPECT(alarmRootId(local, 1) == kj::none);
  Id global(ObjectIdFactory(SPACE).idFromName(kj::str("room")));
  KJ_EXPECT(alarmRootId(global, 1) == kj::none);
  auto& borrowed = KJ_REQUIRE_NONNULL(alarmRootId(global, 0));
  Id owned(kj::mv(global));
  KJ_EXPECT(&borrowed == &KJ_REQUIRE_NONNULL(alarmRootId(owned, 0)));
  KJ_EXPECT(KJ_REQUIRE_NONNULL(borrowed.getName()) == "room"_kj);
}

KJ_TEST("a named load keeps the routed ID and its clone retains the name") {
  ObjectIdFactory factory(SPACE);
  auto caller = factory.idFromName(kj::str("room"));
  KJ_EXPECT(
      caller->toString() == "739de326ac22d7ed407e2db23c17d672632422e43a59b4a4be74b8b6a62937c4"_kj);
  auto root = factory.idFromString(caller->toString());
  auto& id = kj::downcast<ObjectIdFactory::Id>(*root);
  KJ_EXPECT(id.getName() == kj::none);
  id.restoreName(caller->getName());
  auto clone = id.clone();
  KJ_EXPECT(clone->equals(*caller));
  KJ_EXPECT(KJ_REQUIRE_NONNULL(clone->getName()) == "room"_kj);
}

KJ_TEST("mismatched alarm and parked names leave the routed ID usable and unnamed") {
  ObjectIdFactory factory(SPACE);
  auto room = factory.idFromName(kj::str("room"));
  KJ_EXPECT_LOG(WARNING, "Ignoring a Durable Object name that does not match the routed ID");

  // A database moved from a different object must still deliver the scheduled alarm.
  auto dir = kj::newInMemoryDirectory(kj::systemPreciseCalendarClock());
  SqliteDatabase::Vfs vfs(*dir);
  constexpr auto mode = kj::WriteMode::CREATE | kj::WriteMode::MODIFY;
  auto due = kj::UNIX_EPOCH + kj::SECONDS;
  {
    SqliteDatabase db(vfs, kj::Path({"alarm"}), mode);
    SqliteMetadata(db).setAlarm(due, false, "other"_kj);
  }
  {
    SqliteDatabase db(vfs, kj::Path({"alarm"}), mode);
    SqliteMetadata metadata(db);
    auto stored = metadata.getAlarmName();
    KJ_REQUIRE(KJ_REQUIRE_NONNULL(stored) == "other"_kj);
    auto cold = factory.idFromString(room->toString());
    auto& id = kj::downcast<ObjectIdFactory::Id>(*cold);
    id.restoreName(stored.map([](auto& name) { return name.asPtr(); }));
    KJ_EXPECT(id.equals(*room) && id.getName() == kj::none);
    KJ_EXPECT(metadata.getAlarm() == due);
  }

  // The waking request supplied a valid name. A bad parked label takes it
  // away, but the sockets can still be restored after the node handed them off.
  capnp::MallocMessageBuilder message;
  auto adopt = message.initRoot<rpc::ThreadedSocketControl::AdoptResults>();
  adopt.setRootName("other");
  adopt.initSockets(1)[0].setLastFrame(7);
  auto waking = room->clone();
  auto& id = kj::downcast<ObjectIdFactory::Id>(*waking);
  KJ_REQUIRE(id.getName() != kj::none);
  id.restoreName(adopt.asReader().getRootName());
  KJ_EXPECT(id.equals(*room) && id.getName() == kj::none);
  KJ_EXPECT(adopt.getSockets()[0].getLastFrame() == 7);
}

KJ_TEST("empty and embedded NUL names survive a load and the limit counts UTF-8 bytes") {
  ObjectIdFactory factory(SPACE);
  auto load = [&](kj::StringPtr name) {
    auto caller = factory.idFromName(kj::str(name));
    auto root = factory.idFromString(caller->toString());
    kj::downcast<ObjectIdFactory::Id>(*root).restoreName(caller->getName());
    KJ_EXPECT(root->equals(*caller));
    return root;
  };
  auto empty = load(""_kj);
  KJ_EXPECT(KJ_REQUIRE_NONNULL(empty->getName()).size() == 0);
  auto embedded = load("a\0b"_kj);
  KJ_EXPECT(KJ_REQUIRE_NONNULL(embedded->getName()).size() == 3);
  auto boundary = kj::str("é");
  for (uint i = 0; i < 9; ++i) boundary = kj::str(boundary, boundary);
  KJ_REQUIRE(boundary.size() == 1024);
  auto exact = load(boundary);
  KJ_EXPECT(KJ_REQUIRE_NONNULL(exact->getName()) == boundary);
  auto oversized = load(kj::str(boundary, "a"));
  KJ_EXPECT(oversized->getName() == kj::none);
}

KJ_TEST("socket adoption distinguishes an unnamed root from a parked empty name") {
  ObjectIdFactory factory(SPACE);
  auto root = factory.idFromName(kj::str(""));
  auto& id = kj::downcast<ObjectIdFactory::Id>(*root);
  capnp::MallocMessageBuilder parkMessage, adoptMessage;
  auto park = parkMessage.initRoot<rpc::ThreadedSocketControl::ParkParams>();
  auto adopt = adoptMessage.initRoot<rpc::ThreadedSocketControl::AdoptResults>();
  KJ_EXPECT(!park.hasRootName() && !adopt.hasRootName());
  park.setRootName(KJ_REQUIRE_NONNULL(id.getName()));
  KJ_REQUIRE(park.hasRootName());
  adopt.setRootName(park.getRootName());
  id.restoreName(kj::none);
  KJ_EXPECT(id.getName() == kj::none);
  auto response = adopt.asReader();
  kj::Maybe<kj::StringPtr> name;
  if (response.hasRootName()) name = response.getRootName();
  id.restoreName(name);
  KJ_EXPECT(KJ_REQUIRE_NONNULL(id.getName()).size() == 0);
}

}  // namespace
}  // namespace workerd::threaded
