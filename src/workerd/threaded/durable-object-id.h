// Copyright 2026 The Coworkerd Authors
// Licensed under the Apache 2.0 license found in the LICENSE file or at:
//     https://opensource.org/licenses/Apache-2.0

#pragma once

#include <workerd/io/actor-id.h>
#include <workerd/jsg/exception.h>
#include <workerd/util/entropy.h>
#include <workerd/util/sentry.h>

#include <openssl/sha.h>

#include <kj/encoding.h>
#include <kj/one-of.h>

namespace workerd::threaded {

// Worker::Actor::Id may also hold a local string, including on a root.
// Only a global root ID can supply an instance name to the alarm reporter.
inline kj::Maybe<const ActorIdFactory::ActorId &> alarmRootId(
    const kj::OneOf<kj::Own<ActorIdFactory::ActorId>, kj::String> &id, uint facet) {
  if (facet == 0) {
    KJ_IF_SOME(global, id.tryGet<kj::Own<ActorIdFactory::ActorId>>()) {
      return *global;
    }
  }
  return kj::none;
}

// Coworkerd's persisted namespace IDs use SHA-256(namespace bytes || "name" ||
// UTF-8 name). Changing this factory would select different durable data.
class ObjectIdFactory final: public ActorIdFactory {
 public:
  static constexpr size_t MAX_NAME_BYTES = 1024;

  struct Id final: ActorId {
    Id(kj::String space, kj::String id, kj::Maybe<kj::String> name)
        : space(kj::mv(space)),
          id(kj::mv(id)),
          name(kj::mv(name)) {}
    kj::String space, id;
    kj::Maybe<kj::String> name;
    // Only called while loading a root, before the instance is visible to JavaScript.
    void restoreName(kj::Maybe<kj::StringPtr> supplied) {
      name = kj::none;
      KJ_IF_SOME(value, supplied) {
        if (value.size() > MAX_NAME_BYTES) return;
        auto derived = ObjectIdFactory(space).idFromName(kj::str(value));
        if (!equals(*derived)) {
          // A stale label must not prevent alarm delivery or interrupt socket adoption.
          LOG_WARNING_ONCE("Ignoring a Durable Object name that does not match the routed ID");
          return;
        }
        name = kj::str(value);
      }
    }
    kj::String toString() const override {
      return kj::str(id);
    }
    kj::Maybe<kj::StringPtr> getName() const override {
      return name;
    }
    kj::Maybe<kj::StringPtr> getJurisdiction() const override {
      return kj::none;
    }
    bool equals(const ActorId &other) const override {
      auto &value = kj::downcast<const Id>(other);
      return id == value.id;
    }
    kj::Own<ActorId> clone() const override {
      return kj::heap<Id>(
          kj::str(space), kj::str(id), name.map([](auto &value) { return kj::str(value); }));
    }
  };
  explicit ObjectIdFactory(kj::StringPtr space): space(kj::str(space)) {}
  kj::String space;
  void requireAvailable() {
    JSG_REQUIRE(space.size() == 64, Error,
        "DO_NAMESPACE_UNAVAILABLE: the Durable Object namespace cannot "
        "be used");
  }
  kj::Own<ActorId> newUniqueId(kj::Maybe<kj::StringPtr> jurisdiction) override {
    requireAvailable();
    JSG_REQUIRE(
        jurisdiction == kj::none, TypeError, "Durable Object jurisdictions are not supported");
    kj::byte bytes[32];
    getEntropy(bytes);
    return kj::heap<Id>(kj::str(space), kj::encodeHex(kj::arrayPtr(bytes)), kj::none);
  }
  kj::Own<ActorId> idFromName(kj::String name) override {
    requireAvailable();
    auto prefix = kj::decodeHex(space);
    KJ_REQUIRE(!prefix.hadErrors && prefix.size() == 32);
    auto bytes = kj::heapArray<kj::byte>(32 + 4 + name.size());
    memcpy(bytes.begin(), prefix.begin(), 32);
    memcpy(bytes.begin() + 32, "name", 4);
    memcpy(bytes.begin() + 36, name.begin(), name.size());
    kj::byte hash[SHA256_DIGEST_LENGTH];
    SHA256(bytes.begin(), bytes.size(), hash);
    return kj::heap<Id>(kj::str(space), kj::encodeHex(hash), kj::mv(name));
  }
  kj::Own<ActorId> idFromString(kj::String id) override {
    requireAvailable();
    bool valid = id.size() == 64;
    for (char c: id) valid = valid && ((c >= '0' && c <= '9') || (c >= 'a' && c <= 'f'));
    JSG_REQUIRE(valid, TypeError, "Invalid Durable Object ID: 64 lowercase hexadecimal digits");
    return kj::heap<Id>(kj::str(space), kj::mv(id), kj::none);
  }
  bool matchesJurisdiction(const ActorId &) override {
    return true;
  }
  kj::Own<ActorIdFactory> cloneWithJurisdiction(kj::Maybe<kj::StringPtr> jurisdiction) override {
    JSG_REQUIRE(
        jurisdiction == kj::none, TypeError, "Durable Object jurisdictions are not supported");
    return kj::heap<ObjectIdFactory>(space);
  }
  kj::Maybe<kj::Own<ActorIdFactory>> cloneForSnapshot() const override {
    return kj::heap<ObjectIdFactory>(space);
  }
};

}  // namespace workerd::threaded
