// Copyright 2026 The Coworkerd Authors
// Licensed under the Apache 2.0 license found in the LICENSE file or at:
//     https://opensource.org/licenses/Apache-2.0

#include "durable-object-id.h"

#include <workerd/threaded/protocol.capnp.h>

#include <capnp/message.h>
#include <kj/test.h>

namespace workerd::threaded {
namespace {

constexpr auto SPACE = "0000000000000000000000000000000000000000000000000000000000000000"_kj;

KJ_TEST("a named load keeps the routed ID and its clone retains the name") {
  ObjectIdFactory factory(SPACE);
  auto caller = factory.idFromName(kj::str("room"));
  KJ_EXPECT(
      caller->toString() == "739de326ac22d7ed407e2db23c17d672632422e43a59b4a4be74b8b6a62937c4"_kj);
  auto root = factory.idFromString(caller->toString());
  auto& id = kj::downcast<ObjectIdFactory::Id>(*root);
  KJ_EXPECT(id.getName() == kj::none);
  KJ_EXPECT_THROW_MESSAGE("does not match", id.restoreName("wrong"_kj));
  KJ_EXPECT(id.getName() == kj::none);
  id.restoreName(caller->getName());
  auto clone = id.clone();
  KJ_EXPECT(clone->equals(*caller));
  KJ_EXPECT(KJ_REQUIRE_NONNULL(clone->getName()) == "room"_kj);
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
