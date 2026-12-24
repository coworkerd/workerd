// Copyright (c) 2026 Cloudflare, Inc.
// Licensed under the Apache 2.0 license found in the LICENSE file or at:
//     https://opensource.org/licenses/Apache-2.0

#include "egress-connect.h"
#include "egress-test-server.h"

#include <arpa/inet.h>
#include <fcntl.h>
#include <openssl/ssl.h>
#include <signal.h>
#include <sys/socket.h>
#include <sys/wait.h>
#include <unistd.h>

#include <kj/io.h>
#include <kj/test.h>

#include <vector>

namespace workerd::threaded {
namespace {
using kj::byte;

struct Pair {
  kj::Own<SocketTunnel> client;
  kj::Own<kj::AsyncIoStream> node;
};

class ShortWrites final: public kj::AsyncIoStream {
 public:
  explicit ShortWrites(kj::Own<kj::AsyncIoStream> inner): inner(kj::mv(inner)) {}
  kj::Promise<size_t> tryRead(void* data, size_t min, size_t max) override {
    return inner->tryRead(data, min, max);
  }
  kj::Promise<void> write(kj::ArrayPtr<const byte> data) override {
    for (auto i: kj::indices(data)) {
      co_await inner->write(data.slice(i, i + 1));
      co_await kj::evalLater([] {});
    }
  }
  kj::Promise<void> write(kj::ArrayPtr<const kj::ArrayPtr<const byte>> pieces) override {
    for (auto piece: pieces) co_await write(piece);
  }
  void shutdownWrite() override {
    KJ_FAIL_ASSERT("unexpected wire shutdown");
  }
  kj::Promise<void> whenWriteDisconnected() override {
    return inner->whenWriteDisconnected();
  }

 private:
  kj::Own<kj::AsyncIoStream> inner;
};

Pair newPair(kj::AsyncIoContext& io, bool halfOpen = false, bool shortWrites = false) {
  int fds[2];
  KJ_SYSCALL(socketpair(AF_UNIX, SOCK_STREAM, 0, fds));
  auto wire = io.lowLevelProvider->wrapSocketFd(kj::AutoCloseFd(fds[0]));
  if (shortWrites) wire = kj::heap<ShortWrites>(kj::mv(wire));
  return {newEgressStream(kj::mv(wire), halfOpen),
    io.lowLevelProvider->wrapSocketFd(kj::AutoCloseFd(fds[1]))};
}

KJ_TEST("egress normal and lost ends deliver queued data first, with early and late readers") {
  auto io = kj::setupAsyncIo();
  enum End { NORMAL, CUT, SENT_NORMAL, SENT_CUT, NORMAL_CLOSED };
  for (bool shortWrites: {false, true})
    for (bool late: {false, true}) {
      for (auto end: {NORMAL, CUT, SENT_NORMAL, SENT_CUT, NORMAL_CLOSED}) {
        KJ_CONTEXT(shortWrites, late, static_cast<int>(end));
        auto [client, node] = newPair(io, false, shortWrites);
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
          KJ_EXPECT_THROW(DISCONNECTED, read().wait(io.waitScope));
          KJ_EXPECT_THROW(DISCONNECTED, closed.wait(io.waitScope));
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
    KJ_EXPECT_THROW(DISCONNECTED, client->tryRead(data, 1, 4).wait(io.waitScope));
    KJ_EXPECT_THROW(DISCONNECTED, closed.wait(io.waitScope));
  }
}

struct PartialState {
  std::vector<byte> bytes;
  size_t limit = 0;
  kj::PromiseFulfillerPair<void> resume = kj::newPromiseAndFulfiller<void>();
  bool closed = false;
};

class PartialWire final: public kj::AsyncIoStream {
 public:
  explicit PartialWire(PartialState& state): state(state) {}
  ~PartialWire() noexcept(false) {
    state.closed = true;
  }
  kj::Promise<size_t> tryRead(void*, size_t, size_t) override {
    return kj::NEVER_DONE;
  }
  kj::Promise<void> write(kj::ArrayPtr<const byte> data) override {
    while (data.size()) {
      if (state.bytes.size() == state.limit) co_await state.resume.promise;
      auto n = kj::min(data.size(), kj::min(size_t(97), state.limit - state.bytes.size()));
      state.bytes.insert(state.bytes.end(), data.begin(), data.begin() + n);
      data = data.slice(n);
      co_await kj::evalLater([] {});
    }
  }
  kj::Promise<void> write(kj::ArrayPtr<const kj::ArrayPtr<const byte>> parts) override {
    for (auto part: parts) co_await write(part);
  }
  void shutdownWrite() override {
    KJ_FAIL_ASSERT("unexpected wire shutdown");
  }
  kj::Promise<void> whenWriteDisconnected() override {
    return kj::NEVER_DONE;
  }

 private:
  PartialState& state;
};

KJ_TEST("egress cancelled partial payload cannot be filled in by a write or an end") {
  auto io = kj::setupAsyncIo();
  PartialState state;
  state.limit = 4 + 97;
  auto client = newEgressStream(kj::heap<PartialWire>(state));
  auto closed = client->whenWriteDisconnected();
  byte data[100] = {1};
  {
    auto partial = client->write(data);
    KJ_EXPECT(!partial.poll(io.waitScope));
    KJ_ASSERT(state.bytes.size() == 101);
  }
  KJ_EXPECT(state.closed);
  KJ_EXPECT_THROW(DISCONNECTED, client->write(data).wait(io.waitScope));
  client->shutdownWrite();
  KJ_EXPECT_THROW(DISCONNECTED, client->finishWrite().wait(io.waitScope));
  KJ_EXPECT_THROW(DISCONNECTED, closed.wait(io.waitScope));
  KJ_EXPECT(state.bytes.size() == 101);
}

KJ_TEST("egress socket and writer close wait for a slow final record after 200 KiB") {
  auto io = kj::setupAsyncIo();
  for (bool writer: {false, true}) {
    PartialState state;
    size_t length = 200 * 1024;
    state.limit = length + 13 * 4 + 1;
    auto client = newEgressStream(kj::heap<PartialWire>(state));
    auto bytes = kj::heapArray<byte>(length);
    for (auto i: kj::indices(bytes)) bytes[i] = byte(i);
    client->write(bytes).wait(io.waitScope);
    auto closing = client->finishWrite(writer);
    KJ_EXPECT(!closing.poll(io.waitScope));
    KJ_ASSERT(state.bytes.size() == state.limit);
    {
      state.limit += 3;
      state.resume.fulfiller->fulfill();
      closing.wait(io.waitScope);
      KJ_ASSERT(state.bytes.size() == state.limit);
      size_t pos = 0;
      for (size_t at = 0; at < length; at += 16384) {
        auto n = kj::min(length - at, size_t(16384));
        KJ_ASSERT(!state.bytes[pos] && !state.bytes[pos + 1] && state.bytes[pos + 2] == n / 256 &&
            !state.bytes[pos + 3]);
        KJ_EXPECT(memcmp(state.bytes.data() + pos + 4, bytes.begin() + at, n) == 0);
        pos += 4 + n;
      }
      KJ_EXPECT(pos + 4 == state.bytes.size());
      KJ_EXPECT(memcmp(state.bytes.data() + pos, "\0\0\0\0", 4) == 0);
    }
  }
}

KJ_TEST("egress hang-up drains queued data and settles closed before anyone reads") {
  auto io = kj::setupAsyncIo();
  for (bool normal: {false, true}) {
    for (bool halfOpen: {false, true}) {
      auto [client, node] = newPair(io, halfOpen);
      auto closed = client->whenWriteDisconnected();
      byte bytes[] = {0, 0, 0, 3, 'a', 'b', 'c', 0, 0, 0, 0};
      node->write(kj::arrayPtr(bytes, normal ? 11 : 7)).wait(io.waitScope);
      node = nullptr;
      if (normal && !halfOpen)
        closed.wait(io.waitScope);
      else
        KJ_EXPECT_THROW(DISCONNECTED, closed.wait(io.waitScope));
      byte data[3];
      client->read(data, 3).wait(io.waitScope);
      KJ_EXPECT(memcmp(data, "abc", 3) == 0);
      if (normal) {
        KJ_EXPECT(client->tryRead(data, 1, 3).wait(io.waitScope) == 0);
      } else
        KJ_EXPECT_THROW(DISCONNECTED, client->tryRead(data, 1, 3).wait(io.waitScope));
    }
  }
}

using test::CERT;
using test::KEY;
using test::setTrust;

struct StandIn final: kj::NetworkAddress {
  explicit StandIn(
      kj::AsyncIoContext& io, kj::Timer* clock = nullptr, int child = -1, int relay = -1)
      : timer(clock ? *clock : io.provider->getTimer()) {
    if (child == -1 && relay == -1) {
      int fds[2];
      KJ_SYSCALL(socketpair(AF_UNIX, SOCK_STREAM, 0, fds));
      child = fds[0];
      relay = fds[1];
    }
    if (child != -1) wire = io.lowLevelProvider->wrapSocketFd(kj::AutoCloseFd(child));
    if (relay != -1) node = io.lowLevelProvider->wrapSocketFd(kj::AutoCloseFd(relay));
    client = kj::newHttpClient(timer, *table, *this);
  }
  kj::Promise<kj::Own<kj::AsyncIoStream>> connect() override {
    return kj::mv(wire);
  }
  kj::Own<kj::ConnectionReceiver> listen() override {
    KJ_UNREACHABLE;
  }
  kj::Own<kj::NetworkAddress> clone() override {
    KJ_UNREACHABLE;
  }
  kj::String toString() override {
    return kj::str("unix:egress");
  }
  kj::Timer& timer;
  kj::HttpHeaderTable::Builder builder;
  kj::HttpHeaderId source = builder.add("x-coworkerd-egress-source");
  kj::HttpHeaderId error = builder.add("x-coworkerd-egress-error");
  kj::HttpHeaderId proxy = builder.add("proxy-status");
  kj::Own<kj::HttpHeaderTable> table = builder.build();
  kj::Own<kj::AsyncIoStream> wire, node;
  kj::Own<kj::HttpClient> client;
  kj::Rc<SocketTunnelResponse> response = kj::rc<SocketTunnelResponse>();
  bool answered = false;

  struct Service final: kj::HttpService {
    explicit Service(StandIn& peer): peer(peer) {}
    StandIn& peer;
    kj::Promise<void> request(kj::HttpMethod,
        kj::StringPtr,
        const kj::HttpHeaders&,
        kj::AsyncInputStream&,
        Response&) override {
      KJ_UNREACHABLE;
    }
    kj::Promise<void> connect(kj::StringPtr host,
        const kj::HttpHeaders&,
        kj::AsyncIoStream&,
        ConnectResponse& response,
        kj::HttpConnectSettings settings) override {
      return connectEgress(*peer.client, peer.timer, *peer.table, peer.source, peer.error,
          "fixture-source", host, response, settings, [this] { peer.answered = true; });
    }
  };

  kj::HttpClient::ConnectRequest open(kj::StringPtr host, kj::HttpConnectSettings settings = {}) {
    auto headers = kj::heap<kj::HttpHeaders>(*table);
    headers->setPtr(source, "spoof");
    headers->addPtrPtr("x-client", "private");
    return response->connect(kj::heap<Service>(*this), kj::str(host), kj::mv(headers), settings);
  }

  void answer(
      kj::WaitScope& wait, kj::StringPtr host, kj::StringPtr reply = "HTTP/1.1 200 OK\r\n\r\n") {
    auto expected =
        kj::str("CONNECT ", host, " HTTP/1.1\r\nx-coworkerd-egress-source: fixture-source\r\n\r\n");
    auto request = kj::heapString(expected.size());
    node->read(request.asBytes()).wait(wait);
    KJ_ASSERT(request == expected, request, expected);
    KJ_EXPECT(!answered);
    node->write(reply.asBytes()).wait(wait);
  }

  kj::Array<byte> read(kj::WaitScope& wait) {
    byte h[4];
    node->read(h, 4).wait(wait);
    KJ_REQUIRE(!h[0] && !h[1]);
    auto n = (size_t(h[2]) << 8) | h[3];
    KJ_REQUIRE(n <= 16384);
    auto bytes = kj::heapArray<byte>(n);
    if (n) node->read(bytes.asPtr()).wait(wait);
    return bytes;
  }

  void send(kj::WaitScope& wait, kj::ArrayPtr<const byte> bytes) {
    byte h[] = {0, 0, byte(bytes.size() >> 8), byte(bytes.size())};
    node->write(h).wait(wait);
    if (bytes.size()) node->write(bytes).wait(wait);
  }
};

KJ_TEST(
    "egress CONNECT sends only the fetch identity, preserves the first bytes and frees the slot") {
  auto io = kj::setupAsyncIo();
  auto& wait = io.waitScope;
  for (auto host: {"db.example:123"_kj, "192.0.2.1:9999"_kj, "[2001:db8::1]:65535"_kj}) {
    StandIn peer(io);
    auto request = peer.open(host);
    peer.answer(wait, host, "HTTP/1.1 200 OK\r\n\r\n\0\0\0\3abc"_kj);
    KJ_EXPECT(request.status.wait(wait).statusCode == 200);
    KJ_EXPECT(peer.answered);
    byte data[3];
    request.connection->read(data, 3).wait(wait);
    KJ_EXPECT(memcmp(data, "abc", 3) == 0);
    request.connection->write(data).wait(wait);
    KJ_EXPECT(peer.read(wait).asPtr() == kj::arrayPtr(data, 3));
    KJ_ASSERT_NONNULL(peer.response->stream)->finishWrite().wait(wait);
    KJ_EXPECT(peer.read(wait).size() == 0);
  }
}

struct Target {
  bssl::UniquePtr<SSL_CTX> ctx{SSL_CTX_new(TLS_server_method())};
  bssl::UniquePtr<SSL> ssl;
  StandIn& peer;
  kj::WaitScope& wait;

  Target(StandIn& peer, kj::WaitScope& wait): peer(peer), wait(wait) {
    KJ_REQUIRE(SSL_CTX_use_certificate_file(ctx.get(), CERT, SSL_FILETYPE_PEM) == 1);
    KJ_REQUIRE(SSL_CTX_use_PrivateKey_file(ctx.get(), KEY, SSL_FILETYPE_PEM) == 1);
    ssl.reset(SSL_new(ctx.get()));
    SSL_set_bio(ssl.get(), BIO_new(BIO_s_mem()), BIO_new(BIO_s_mem()));
    SSL_set_accept_state(ssl.get());
  }

  void flush() {
    byte bytes[16384];
    auto out = SSL_get_wbio(ssl.get());
    while (BIO_pending(out)) {
      auto n = BIO_read(out, bytes, sizeof(bytes));
      KJ_REQUIRE(n > 0);
      peer.send(wait, kj::arrayPtr(bytes, n));
    }
  }

  void feed() {
    auto data = peer.read(wait);
    KJ_REQUIRE(data.size() > 0);
    KJ_REQUIRE(BIO_write(SSL_get_rbio(ssl.get()), data.begin(), data.size()) == int(data.size()));
  }

  void handshake() {
    while (!SSL_is_init_finished(ssl.get())) {
      feed();
      int r = SSL_do_handshake(ssl.get());
      KJ_REQUIRE(r == 1 || SSL_get_error(ssl.get(), r) == SSL_ERROR_WANT_READ);
      flush();
    }
    KJ_EXPECT(
        kj::StringPtr(SSL_get_servername(ssl.get(), TLSEXT_NAMETYPE_host_name)) == "localhost");
  }
};

KJ_TEST("egress secureTransport on verifies the target and requires both TLS and record ends") {
  auto io = kj::setupAsyncIo();
  auto& wait = io.waitScope;
  setTrust();
  for (bool notify: {false, true}) {
    StandIn peer(io);
    auto request = peer.open("localhost.:443", {.useTls = true});
    peer.answer(wait, "localhost.:443");
    KJ_EXPECT(!request.status.poll(wait));
    KJ_EXPECT(peer.answered);
    Target target(peer, wait);
    target.handshake();
    KJ_ASSERT(request.status.wait(wait).statusCode == 200);
    auto closed = request.connection->whenWriteDisconnected();
    request.connection->write("ping"_kj.asBytes()).wait(wait);
    target.feed();
    byte data[4];
    KJ_REQUIRE(SSL_read(target.ssl.get(), data, 4) == 4);
    KJ_EXPECT(memcmp(data, "ping", 4) == 0);
    KJ_REQUIRE(SSL_write(target.ssl.get(), "pong", 4) == 4);
    if (notify) {
      KJ_REQUIRE(SSL_shutdown(target.ssl.get()) >= 0);
    }
    target.flush();
    if (!notify) peer.send(wait, nullptr);
    request.connection->read(data, 4).wait(wait);
    KJ_EXPECT(memcmp(data, "pong", 4) == 0);
    if (notify) {
      KJ_EXPECT(request.connection->tryRead(data, 1, 4).wait(wait) == 0);
      KJ_ASSERT_NONNULL(peer.response->stream)->finishWrite().wait(wait);
      target.feed();
      auto r = SSL_read(target.ssl.get(), data, 4);
      KJ_EXPECT(SSL_get_error(target.ssl.get(), r) == SSL_ERROR_ZERO_RETURN);
      KJ_EXPECT(peer.read(wait).size() == 0);
      peer.send(wait, nullptr);
      closed.wait(wait);
    } else {
      KJ_EXPECT_THROW(DISCONNECTED, request.connection->tryRead(data, 1, 4).wait(wait));
      KJ_EXPECT_THROW(DISCONNECTED, closed.wait(wait));
    }
  }
}

KJ_TEST("egress refuses all node denial forms without dropping proxy status or the opaque reason") {
  auto io = kj::setupAsyncIo();
  auto& wait = io.waitScope;
  struct Refusal {
    unsigned status;
    kj::StringPtr reason, type;
  };
  const Refusal refusals[] = {
    {403, "EGRESS_DENIED: port", "http_request_denied"},
    {403, "EGRESS_DENIED: loopback", "destination_ip_prohibited"},
    {403, "EGRESS_DENIED: outbound-worker", "http_request_denied"},
    {403, "EGRESS_DENIED: mode-off", "http_request_denied"},
    {403, "EGRESS_DENIED: unknown-source", "http_request_denied"},
    {429, "EGRESS_DENIED: concurrency-limit", "connection_limit_reached"},
    {429, "EGRESS_DENIED: rate-limit", "connection_limit_reached"},
    {502, "EGRESS_FAILED: node descriptors", "connection_limit_reached"},
    {429, "SUBREQUEST_BUDGET_EXHAUSTED: this invocation has no remaining subrequests",
      "http_request_denied"},
    {410, "LEASE_EXPIRED: the calling invocation has ended", "http_request_denied"},
    {502, "EGRESS_FAILED: dns", "dns_error"},
    {502, "EGRESS_FAILED: connect", "connection_refused"},
    {502, "EGRESS_FAILED: connect", "destination_ip_unroutable"},
    {502, "EGRESS_FAILED: timeout", "connection_timeout"},
  };
  for (auto& refusal: refusals) {
    StandIn peer(io);
    auto request = peer.open("db.example:25");
    auto proxy = kj::str("coworkerd; error=", refusal.type);
    peer.answer(wait, "db.example:25",
        kj::str("HTTP/1.1 ", refusal.status,
            " Refused\r\nContent-Length: 0\r\nx-coworkerd-egress-error: ", refusal.reason,
            "\r\nproxy-status: ", proxy, "\r\n\r\n"));
    auto status = request.status.wait(wait);
    KJ_EXPECT(peer.answered && status.statusCode == refusal.status);
    KJ_EXPECT(KJ_ASSERT_NONNULL(status.headers->get(peer.error)) == refusal.reason);
    KJ_EXPECT(KJ_ASSERT_NONNULL(status.headers->get(peer.proxy)) == proxy);
  }
}

KJ_TEST("egress TLS refuses a missing store, a wrong server name and an unknown issuer") {
  auto io = kj::setupAsyncIo();
  auto& wait = io.waitScope;
  for (auto reason: {"no roots"_kj, "wrong name"_kj, "unknown issuer"_kj}) {
    if (reason == "no roots")
      loadEgressRoots(kj::AutoCloseFd(open("/dev/null", O_RDONLY)));
    else if (reason == "wrong name")
      setTrust();
    else
      setTrust("src/workerd/api/tests/starttls-server.pem");
    auto authority = reason == "wrong name" ? "other.example:443"_kj : "localhost:443"_kj;
    StandIn peer(io);
    auto request = peer.open(authority, {.useTls = true});
    peer.answer(wait, authority);
    if (reason != "no roots") {
      Target target(peer, wait);
      target.feed();
      auto r = SSL_do_handshake(target.ssl.get());
      KJ_REQUIRE(SSL_get_error(target.ssl.get(), r) == SSL_ERROR_WANT_READ);
      target.flush();
    }
    auto status = request.status.wait(wait);
    KJ_EXPECT(status.statusCode == 502);
    KJ_EXPECT(KJ_ASSERT_NONNULL(status.headers->get(peer.error)) ==
        (reason == "no roots"            ? "TLS: no trust roots"
                : reason == "wrong name" ? "TLS: name mismatch"
                                         : "TLS: unknown issuer"));
  }
}

KJ_TEST("egress starttls rejects pending plaintext, otherwise upgrades using the supplied name") {
  auto io = kj::setupAsyncIo();
  auto& wait = io.waitScope;
  setTrust();
  for (bool unread: {true, false}) {
    StandIn peer(io);
    kj::TlsStarterCallback starter;
    auto request = peer.open("relay.example:2525", {.tlsStarter = starter});
    peer.answer(wait, "relay.example:2525");
    KJ_REQUIRE(request.status.wait(wait).statusCode == 200);
    peer.send(wait, "hello"_kj.asBytes());
    byte data[5];
    request.connection->read(kj::arrayPtr(data, unread ? 4 : 5)).wait(wait);
    auto upgrade = KJ_REQUIRE_NONNULL(starter)("localhost");
    if (unread) {
      KJ_EXPECT_THROW_MESSAGE("TLS: unread plaintext", upgrade.wait(wait));
    } else {
      Target target(peer, wait);
      target.handshake();
      upgrade.wait(wait);
      request.connection->write("up"_kj.asBytes()).wait(wait);
      target.feed();
      KJ_REQUIRE(SSL_read(target.ssl.get(), data, sizeof(data)) == 2);
      KJ_EXPECT(memcmp(data, "up", 2) == 0);
    }
  }
}

KJ_TEST("egress handshake deadline starts at the answer for on and at the upgrade for starttls") {
  auto io = kj::setupAsyncIo();
  auto& wait = io.waitScope;
  setTrust();
  for (bool upgrade: {false, true}) {
    kj::TimerImpl clock(kj::origin<kj::TimePoint>());
    StandIn peer(io, &clock);
    kj::TlsStarterCallback starter;
    kj::HttpConnectSettings settings{.useTls = !upgrade};
    if (upgrade) settings.tlsStarter = starter;
    auto request = peer.open("localhost:1234", settings);
    clock.advanceTo(clock.now() + 20 * kj::SECONDS);
    peer.answer(wait, "localhost:1234");
    kj::Promise<void> handshake = nullptr;
    if (upgrade) {
      KJ_REQUIRE(request.status.wait(wait).statusCode == 200);
      clock.advanceTo(clock.now() + 20 * kj::SECONDS);
      handshake = KJ_REQUIRE_NONNULL(starter)("localhost");
    }
    auto hello = peer.read(wait);
    KJ_ASSERT(hello.size() > 0);
    if (upgrade) {
      // Only the handshake (the opened branch in JS) is still awaited.
      request.connection = nullptr;
      peer.response = nullptr;
      starter = kj::none;
    }
    clock.advanceTo(clock.now() + 14999 * kj::MILLISECONDS);
    KJ_ASSERT(!(upgrade ? handshake.poll(wait) : request.status.poll(wait)));
    clock.advanceTo(clock.now() + kj::MILLISECONDS);
    if (upgrade) {
      KJ_EXPECT_THROW_MESSAGE("TLS: timeout", handshake.wait(wait));
      byte b;
      KJ_EXPECT(peer.node->tryRead(&b, 1, 1).wait(wait) == 0);
    } else {
      auto status = request.status.wait(wait);
      KJ_EXPECT(status.statusCode == 502);
      KJ_EXPECT(KJ_ASSERT_NONNULL(status.headers->get(peer.error)) == "TLS: timeout");
    }
  }
}

// The stand-in relays a record only after reading the whole payload. Its test
// target consumes each payload before the reset, so no TCP drain timer is needed.
struct Loopback {
  kj::AutoCloseFd relay{socket(AF_INET, SOCK_STREAM, 0)};
  kj::AutoCloseFd target;

  Loopback() {
    kj::AutoCloseFd listener(socket(AF_INET, SOCK_STREAM, 0));
    sockaddr_in addr{};
    addr.sin_family = AF_INET;
    addr.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
    auto p = reinterpret_cast<sockaddr*>(&addr);
    socklen_t len = sizeof(addr);
    KJ_SYSCALL(bind(listener, p, len));
    KJ_SYSCALL(getsockname(listener, p, &len));
    KJ_SYSCALL(listen(listener, 1));
    KJ_SYSCALL(connect(relay, p, len));
    target = kj::AutoCloseFd(accept(listener, nullptr, nullptr));
    KJ_REQUIRE(target.get() >= 0);
  }

  void pass(kj::ArrayPtr<byte> data) {
    KJ_REQUIRE(send(relay, data.begin(), data.size(), 0) == ssize_t(data.size()));
    KJ_REQUIRE(recv(target, data.begin(), data.size(), MSG_WAITALL) == ssize_t(data.size()));
  }

  void closeAndCheck(bool normal) {
    if (!normal) {
      linger reset{1, 0};
      KJ_SYSCALL(setsockopt(relay, SOL_SOCKET, SO_LINGER, &reset, sizeof(reset)));
    }
    relay = nullptr;
    byte b;
    ssize_t n = recv(target, &b, 1, 0);
    KJ_EXPECT((normal ? n == 0 : n == -1 && errno == ECONNRESET), n, errno);
  }
};

enum class EndAction { ABORT, DROP, KILL, CLOSE };

void sendFromChild(int fd, bool secure, EndAction action) {
  auto io = kj::setupAsyncIo();
  StandIn client(io, nullptr, fd);
  auto request = client.open("localhost:7443", {.useTls = secure});
  KJ_REQUIRE(request.status.wait(io.waitScope).statusCode == 200);
  request.connection->write("part"_kj.asBytes()).wait(io.waitScope);
  auto& stream = KJ_ASSERT_NONNULL(client.response->stream);
  switch (action) {
    case EndAction::ABORT:
      stream->abortWrite(KJ_EXCEPTION(DISCONNECTED, "script aborted"));
      break;
    case EndAction::DROP:
      // The invocation releases its connection without calling close().
      break;
    case EndAction::KILL:
      raise(SIGKILL);
      KJ_UNREACHABLE;
    case EndAction::CLOSE:
      request.connection->write("done"_kj.asBytes()).wait(io.waitScope);
      stream->finishWrite().wait(io.waitScope);
      break;
  }
}

KJ_TEST("egress target observes a cut for abort, drop and child death and a clean explicit close") {
  setTrust();
  for (bool secure: {false, true}) {
    for (auto action: {EndAction::ABORT, EndAction::DROP, EndAction::KILL, EndAction::CLOSE}) {
      KJ_CONTEXT(secure, static_cast<int>(action));
      int fds[2];
      KJ_SYSCALL(socketpair(AF_UNIX, SOCK_STREAM, 0, fds));
      pid_t child = fork();
      KJ_REQUIRE(child >= 0);
      if (child == 0) {
        close(fds[1]);
        auto error = kj::runCatchingExceptions([&] { sendFromChild(fds[0], secure, action); });
        _exit(error == kj::none ? 0 : 1);
      }
      close(fds[0]);
      int status = 0;
      KJ_DEFER(if (child > 0) {
        kill(child, SIGKILL);
        waitpid(child, &status, 0);
      });
      auto io = kj::setupAsyncIo();
      auto& wait = io.waitScope;
      StandIn peer(io, nullptr, -1, fds[1]);
      peer.answer(wait, "localhost:7443");
      Target tls(peer, wait);
      if (secure) tls.handshake();
      Loopback tcp;
      bool normal = action == EndAction::CLOSE;
      bool marked = false;
      bool notified = false;
      std::string received;
      for (;;) {
        byte h[4];
        auto n = peer.node->tryRead(h, 4, 4).wait(wait);
        if (!n) break;
        KJ_REQUIRE(n == 4 && h[0] == 0 && h[1] == 0 && !marked);
        auto length = size_t(h[2]) * 256 + h[3];
        KJ_REQUIRE(length <= 16384);
        if (!length) {
          marked = true;
          continue;
        }
        auto data = kj::heapArray<byte>(length);
        peer.node->read(data.asPtr()).wait(wait);
        tcp.pass(data);
        if (!secure) {
          received.append(data.asChars().begin(), length);
        } else {
          KJ_REQUIRE(BIO_write(SSL_get_rbio(tls.ssl.get()), data.begin(), length) == int(length));
          byte plain[32];
          auto count = SSL_read(tls.ssl.get(), plain, sizeof(plain));
          if (count > 0)
            received.append(reinterpret_cast<char*>(plain), count);
          else {
            KJ_REQUIRE(SSL_get_error(tls.ssl.get(), count) == SSL_ERROR_ZERO_RETURN);
            notified = true;
          }
        }
      }
      KJ_REQUIRE(waitpid(child, &status, 0) == child);
      child = -1;
      KJ_EXPECT((action == EndAction::KILL ? WIFSIGNALED(status) && WTERMSIG(status) == SIGKILL
                                           : WIFEXITED(status) && WEXITSTATUS(status) == 0),
          status);
      KJ_EXPECT(marked == normal && notified == (secure && normal));
      KJ_EXPECT(received == (normal ? "partdone" : "part"));
      tcp.closeAndCheck(marked);
    }
  }
}

KJ_TEST("egress drains beyond one full record on hang-up before the first read") {
  auto io = kj::setupAsyncIo();
  auto [client, node] = newPair(io);
  int size = 128 * 1024;
  node->setsockopt(SOL_SOCKET, SO_SNDBUF, &size, sizeof(size));
  auto closed = client->whenWriteDisconnected();
  auto bytes = kj::heapArray<byte>(2 * (4 + 16384));
  memset(bytes.begin(), 'X', bytes.size());
  for (size_t i: {0, 16388}) memcpy(bytes.begin() + i, "\0\0\100\0", 4);
  io.provider->getTimer()
      .timeoutAfter(300 * kj::MILLISECONDS, node->write(bytes))
      .wait(io.waitScope);
  node = nullptr;
  KJ_EXPECT_THROW(DISCONNECTED,
      io.provider->getTimer()
          .timeoutAfter(300 * kj::MILLISECONDS, kj::mv(closed))
          .wait(io.waitScope));
  auto data = kj::heapArray<byte>(32768);
  client->read(data.asPtr()).wait(io.waitScope);
  KJ_EXPECT(memcmp(data.begin(), bytes.begin() + 4, 16384) == 0);
  KJ_EXPECT(memcmp(data.begin() + 16384, bytes.begin() + 16392, 16384) == 0);
  KJ_EXPECT_THROW(DISCONNECTED, client->tryRead(data.begin(), 1, 1).wait(io.waitScope));
}

KJ_TEST("egress verified TLS reaches a loopback server and replies before TCP ends") {
  auto io = kj::setupAsyncIo();
  auto& wait = io.waitScope;
  setTrust();
  for (bool upgrade: {false, true}) {
    StandIn peer(io);
    kj::TlsStarterCallback starter;
    kj::HttpConnectSettings settings{.useTls = !upgrade};
    if (upgrade) settings.tlsStarter = starter;
    auto host = upgrade ? "upgrade.test:1234"_kj : "localhost:1234"_kj;
    auto request = peer.open(host, settings);
    peer.answer(wait, host);
    auto exchange = [&]() -> kj::Promise<void> {
      KJ_REQUIRE((co_await request.status).statusCode == 200);
      if (upgrade) co_await KJ_REQUIRE_NONNULL(starter)("localhost");
      co_await request.connection->write("ping"_kj.asBytes());
      byte data[4];
      co_await request.connection->read(data);
      KJ_EXPECT(memcmp(data, "pong", 4) == 0);
      KJ_EXPECT(co_await request.connection->tryRead(data, 1, 4) == 0);
      co_await KJ_ASSERT_NONNULL(peer.response->stream)->finishWrite();
    };
    auto serve = test::serveTls(io.provider->getNetwork(), *peer.node);
    io.provider->getTimer()
        .timeoutAfter(3 * kj::SECONDS, kj::joinPromisesFailFast(kj::arr(kj::mv(serve), exchange())))
        .wait(wait);
  }
}

KJ_TEST("egress TLS close_notify ends reads even if the node then closes without a marker") {
  auto io = kj::setupAsyncIo();
  auto& wait = io.waitScope;
  setTrust();
  StandIn peer(io);
  auto request = peer.open("localhost:443", {.useTls = true});
  peer.answer(wait, "localhost:443");
  Target target(peer, wait);
  target.handshake();
  KJ_REQUIRE(request.status.wait(wait).statusCode == 200);
  KJ_REQUIRE(SSL_shutdown(target.ssl.get()) >= 0);
  target.flush();
  peer.node = nullptr;
  byte b;
  KJ_EXPECT(request.connection->tryRead(&b, 1, 1).wait(wait) == 0);
  request.connection->whenWriteDisconnected().wait(wait);
}

}  // namespace
}  // namespace workerd::threaded
