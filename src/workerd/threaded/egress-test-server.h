// Copyright (c) 2026 Cloudflare, Inc.
// Licensed under the Apache 2.0 license found in the LICENSE file or at:
//     https://opensource.org/licenses/Apache-2.0

#pragma once

#include "egress-connect.h"

#include <fcntl.h>
#if defined(__linux__)
#include <sys/mman.h>
#endif
#include <unistd.h>

#include <kj/compat/tls.h>

#include <fstream>

namespace workerd::threaded::test {
inline kj::String fixture(const char* file) {
  std::ifstream input(file);
  std::string pem((std::istreambuf_iterator<char>(input)), {});
  KJ_REQUIRE(!pem.empty());
  return kj::str(pem.c_str());
}

constexpr auto CERT = "src/workerd/api/tests/connect-handler-server.pem";
constexpr auto KEY = "src/workerd/api/tests/connect-handler-server.key";

inline void setTrust(const char* file = CERT) {
  auto pem = fixture(file);
#if defined(__linux__)
  kj::AutoCloseFd writer(memfd_create("roots", MFD_ALLOW_SEALING));
  auto path = kj::str("/proc/self/fd/", writer.get());
#else
  auto path = kj::str(getenv("TEST_TMPDIR"), "/roots-XXXXXX");
  kj::AutoCloseFd writer(mkstemp(path.begin()));
#endif
  KJ_REQUIRE(write(writer, pem.begin(), pem.size()) == ssize_t(pem.size()));
#if defined(__linux__)
  KJ_SYSCALL(fcntl(writer, F_ADD_SEALS, F_SEAL_WRITE | F_SEAL_SHRINK | F_SEAL_GROW));
#endif
  kj::AutoCloseFd fd(open(path.cStr(), O_RDONLY));
#if !defined(__linux__)
  KJ_SYSCALL(unlink(path.cStr()));
#endif
  kj::AutoCloseFd other(dup(fd));
  KJ_SYSCALL(lseek(fd, 12, SEEK_SET));
  int raw = fd;
  loadEgressRoots(kj::mv(fd));
  KJ_REQUIRE(fcntl(raw, F_GETFD) == -1 && errno == EBADF);
  KJ_REQUIRE(lseek(other, 0, SEEK_CUR) == 12);
}

// A real loopback server, separate from the Unix relay. The client must verify
// its certificate and reply to close_notify before the server ends TCP.
inline kj::Promise<void> serveTls(kj::Network& network, kj::AsyncIoStream& pipe) {
  auto listener = (co_await network.parseAddress("127.0.0.1", 0))->listen();
  auto address = co_await network.parseAddress("127.0.0.1", listener->getPort());
  auto relay = co_await address->connect();
  auto endpoint = co_await listener->accept();
  auto framed = newEgressStream(kj::attachRef(pipe), true);
  auto inbound = [&]() -> kj::Promise<void> {
    co_await relay->pumpTo(*framed);
    co_await framed->finishWrite();
  };
  auto outbound = [&]() -> kj::Promise<void> {
    co_await framed->pumpTo(*relay);
    relay->shutdownWrite();
  };
  auto serve = [&]() -> kj::Promise<void> {
    kj::TlsKeypair key{kj::TlsPrivateKey(fixture(KEY)), kj::TlsCertificate(fixture(CERT))};
    kj::TlsContext::Options options;
    options.useSystemTrustStore = false;
    options.defaultKeypair = key;
    kj::TlsContext tls(kj::mv(options));
    auto peer = co_await tls.wrapServer(kj::mv(endpoint));
    kj::byte data[4];
    co_await peer->read(data);
    KJ_REQUIRE(memcmp(data, "ping", 4) == 0);
    co_await peer->write("pong"_kj.asBytes());
    peer->shutdownWrite();
    KJ_REQUIRE(co_await peer->tryRead(data, 1, 4) == 0);
  };
  co_await kj::joinPromisesFailFast(kj::arr(inbound(), outbound(), serve()));
}
}  // namespace workerd::threaded::test
