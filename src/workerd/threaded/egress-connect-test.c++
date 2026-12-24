// Copyright (c) 2026 Cloudflare, Inc.
// Licensed under the Apache 2.0 license found in the LICENSE file or at:
//     https://opensource.org/licenses/Apache-2.0

#include "egress-connect.h"

#include <kj/io.h>
#include <kj/test.h>
#include <sys/socket.h>

namespace workerd::threaded {
namespace {
using kj::byte;

struct Pair {
  kj::Own<kj::AsyncIoStream> client;
  kj::Own<kj::AsyncIoStream> node;
};

Pair newPair(kj::AsyncIoContext& io) {
  int fds[2];
  KJ_SYSCALL(socketpair(AF_UNIX, SOCK_STREAM, 0, fds));
  return {newEgressStream(io.lowLevelProvider->wrapSocketFd(kj::AutoCloseFd(fds[0]))),
    io.lowLevelProvider->wrapSocketFd(kj::AutoCloseFd(fds[1]))};
}

KJ_TEST("egress normal and lost ends deliver queued data first, with early and late readers") {
  auto io = kj::setupAsyncIo();
  enum End { NORMAL, CUT, SENT_NORMAL, SENT_CUT, NORMAL_CLOSED };
  for (bool late: {false, true}) {
    for (auto end: {NORMAL, CUT, SENT_NORMAL, SENT_CUT, NORMAL_CLOSED}) {
      KJ_CONTEXT(late, static_cast<int>(end));
      auto [client, node] = newPair(io);
      auto closed = client->whenWriteDisconnected();
      bool sent = end == SENT_NORMAL || end == SENT_CUT;
      bool cut = end == CUT || end == SENT_CUT;
      if (sent) {
        client->shutdownWrite();
        byte zero[4];
        node->read(zero, 4).wait(io.waitScope);
        KJ_EXPECT(memcmp(zero, "\0\0\0\0", 4) == 0);
      }

      byte data[3];
      auto read = [&] { return client->tryRead(data, 3, 3); };
      auto first = late ? kj::Promise<size_t>(nullptr) : read();
      byte record[] = {0, 0, 0, 3, 'a', 'b', 'c', 0, 0, 0, 0};
      node->write(kj::arrayPtr(record, cut ? 7 : 11)).wait(io.waitScope);
      if (cut || end == NORMAL_CLOSED) node = nullptr;
      if (late) {
        kj::evalLast([] {}).wait(io.waitScope);
        first = read();
      }
      KJ_EXPECT(first.wait(io.waitScope) == 3);
      KJ_EXPECT(memcmp(data, "abc", 3) == 0);
      if (cut) {
        KJ_EXPECT_THROW_MESSAGE("lost egress", read().wait(io.waitScope));
        KJ_EXPECT_THROW_MESSAGE("lost egress", closed.wait(io.waitScope));
      } else {
        KJ_EXPECT(read().wait(io.waitScope) == 0);
        if (!sent) {
          if (end == NORMAL) KJ_EXPECT(!closed.poll(io.waitScope));
          client->shutdownWrite();
        }
        closed.wait(io.waitScope);
      }
    }
  }
}

KJ_TEST("egress empty writes, data split at 16 KiB and one end record") {
  auto io = kj::setupAsyncIo();
  auto [client, node] = newPair(io);
  client->write(kj::ArrayPtr<const byte>()).wait(io.waitScope);
  byte data[16385] = {7};
  data[16384] = 9;
  byte records[sizeof(data) + 12];
  auto read = node->read(records, sizeof(records)).eagerlyEvaluate(nullptr);
  client->write(data).wait(io.waitScope);
  client->shutdownWrite();
  read.wait(io.waitScope);
  KJ_EXPECT(memcmp(records, "\0\0\x40\0", 4) == 0);
  KJ_EXPECT(memcmp(records + 4, data, 16384) == 0);
  KJ_EXPECT(memcmp(records + 16388, "\0\0\0\1\11\0\0\0\0", 9) == 0);
}

KJ_TEST("egress rejects malformed and incomplete records on the stream and disconnect watcher") {
  auto io = kj::setupAsyncIo();
  for (auto bytes: {"\0\0\x40\1"_kj, "\0\0\0\0!"_kj, "\0\0"_kj, "\0\0\0\3"_kj}) {
    auto [client, node] = newPair(io);
    auto closed = client->whenWriteDisconnected();
    node->write(bytes.asBytes()).wait(io.waitScope);
    node = nullptr;
    byte data[4];
    KJ_EXPECT_THROW(FAILED, client->tryRead(data, 1, 4).wait(io.waitScope));
    KJ_EXPECT_THROW(FAILED, closed.wait(io.waitScope));
  }
}

}  // namespace
}  // namespace workerd::threaded
