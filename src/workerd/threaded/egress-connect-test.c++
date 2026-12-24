// Copyright (c) 2026 Cloudflare, Inc.
// Licensed under the Apache 2.0 license found in the LICENSE file or at:
//     https://opensource.org/licenses/Apache-2.0

#include "egress-connect.h"

#include <kj/io.h>
#include <kj/test.h>
#include <openssl/ssl.h>
#include <fcntl.h>
#include <fstream>
#if defined(__linux__)
#include <sys/mman.h>
#endif
#include <unistd.h>
#include <sys/socket.h>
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
  void shutdownWrite() override { KJ_FAIL_ASSERT("unexpected wire shutdown"); }
  kj::Promise<void> whenWriteDisconnected() override { return inner->whenWriteDisconnected(); }
 private:
  kj::Own<kj::AsyncIoStream> inner;
};

Pair newPair(kj::AsyncIoContext& io, bool halfOpen = false, bool shortWrites = false) {
  int fds[2];
  KJ_SYSCALL(socketpair(AF_UNIX, SOCK_STREAM, 0, fds));
  auto wire = io.lowLevelProvider->wrapSocketFd(kj::AutoCloseFd(fds[0]));
  if (shortWrites) wire = kj::heap<ShortWrites>(kj::mv(wire));
  return {newEgressStream(kj::mv(wire), io.provider->getTimer(), halfOpen),
    io.lowLevelProvider->wrapSocketFd(kj::AutoCloseFd(fds[1]))};
}

KJ_TEST("egress normal and lost ends deliver queued data first, with early and late readers") {
  auto io = kj::setupAsyncIo();
  enum End { NORMAL, CUT, SENT_NORMAL, SENT_CUT, NORMAL_CLOSED };
  for (bool shortWrites: {false, true}) for (bool late: {false, true}) {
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
  ~PartialWire() noexcept(false) { state.closed = true; }
  kj::Promise<size_t> tryRead(void*, size_t, size_t) override { return kj::NEVER_DONE; }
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
  void shutdownWrite() override { KJ_FAIL_ASSERT("unexpected wire shutdown"); }
  kj::Promise<void> whenWriteDisconnected() override { return kj::NEVER_DONE; }

 private:
  PartialState& state;
};

KJ_TEST("egress cancelled partial payload cannot be filled in by a write or an end") {
  auto io = kj::setupAsyncIo();
  PartialState state;
  state.limit = 4 + 97;
  auto client = newEgressStream(kj::heap<PartialWire>(state), io.provider->getTimer());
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

KJ_TEST("egress explicit close awaits a slow final record after 200 KiB, with a deadline") {
  auto io = kj::setupAsyncIo();
  for (bool timeout: {false, true}) {
    kj::TimerImpl timer(kj::origin<kj::TimePoint>());
    PartialState state;
    size_t length = 200 * 1024;
    state.limit = length + 13 * 4 + 1;
    auto client = newEgressStream(kj::heap<PartialWire>(state), timer);
    auto bytes = kj::heapArray<byte>(length);
    for (auto i: kj::indices(bytes)) bytes[i] = byte(i);
    client->write(bytes).wait(io.waitScope);
    auto closing = client->finishWrite();
    KJ_EXPECT(!closing.poll(io.waitScope));
    KJ_ASSERT(state.bytes.size() == state.limit);
    if (timeout) {
      timer.advanceTo(timer.now() + 15 * kj::SECONDS);
      KJ_EXPECT_THROW(DISCONNECTED, closing.wait(io.waitScope));
      KJ_EXPECT_THROW(DISCONNECTED, client->write(bytes).wait(io.waitScope));
    } else {
      state.limit += 3;
      state.resume.fulfiller->fulfill();
      closing.wait(io.waitScope);
      KJ_ASSERT(state.bytes.size() == state.limit);
      size_t pos = 0;
      for (size_t at = 0; at < length; at += 16384) {
        auto n = kj::min(length - at, size_t(16384));
        KJ_ASSERT(!state.bytes[pos] && !state.bytes[pos + 1] &&
            state.bytes[pos + 2] == n / 256 && !state.bytes[pos + 3]);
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
      if (normal && !halfOpen) closed.wait(io.waitScope);
      else KJ_EXPECT_THROW(DISCONNECTED, closed.wait(io.waitScope));
      byte data[3];
      client->read(data, 3).wait(io.waitScope);
      KJ_EXPECT(memcmp(data, "abc", 3) == 0);
      if (normal) { KJ_EXPECT(client->tryRead(data, 1, 3).wait(io.waitScope) == 0); }
      else KJ_EXPECT_THROW(DISCONNECTED, client->tryRead(data, 1, 3).wait(io.waitScope));
    }
  }
}


constexpr auto CERT = "src/workerd/api/tests/connect-handler-server.pem";
constexpr auto KEY = "src/workerd/api/tests/connect-handler-server.key";

void setTrust(const char* file = CERT) {
  std::ifstream input(file);
  std::string pem((std::istreambuf_iterator<char>(input)), {});
  KJ_ASSERT(!pem.empty());
#if defined(__linux__)
  kj::AutoCloseFd writer(memfd_create("roots", MFD_ALLOW_SEALING));
  auto path = kj::str("/proc/self/fd/", writer.get());
#else
  auto path = kj::str(getenv("TEST_TMPDIR"), "/roots-XXXXXX");
  kj::AutoCloseFd writer(mkstemp(path.begin()));
#endif
  KJ_ASSERT(write(writer, pem.data(), pem.size()) == ssize_t(pem.size()));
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
  KJ_EXPECT(fcntl(raw, F_GETFD) == -1 && errno == EBADF);
  KJ_EXPECT(lseek(other, 0, SEEK_CUR) == 12);
}

struct StandIn {
  explicit StandIn(kj::AsyncIoContext& io): timer(io.provider->getTimer()) {
    int fds[2];
    KJ_SYSCALL(socketpair(AF_UNIX, SOCK_STREAM, 0, fds));
    wire = io.lowLevelProvider->wrapSocketFd(kj::AutoCloseFd(fds[0]));
    node = io.lowLevelProvider->wrapSocketFd(kj::AutoCloseFd(fds[1]));
    client = kj::newHttpClient(*table, *wire);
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
    kj::Promise<void> request(kj::HttpMethod, kj::StringPtr, const kj::HttpHeaders&,
        kj::AsyncInputStream&, Response&) override { KJ_UNREACHABLE; }
    kj::Promise<void> connect(kj::StringPtr host, const kj::HttpHeaders&,
        kj::AsyncIoStream&, ConnectResponse& response, kj::HttpConnectSettings settings) override {
      return connectEgress(*peer.client, peer.timer, *peer.table, peer.source, peer.error,
          "fixture-source", host, response, settings, [this] { peer.answered = true; });
    }
  };

  kj::HttpClient::ConnectRequest open(kj::StringPtr host, kj::HttpConnectSettings settings = {}) {
    auto headers = kj::heap<kj::HttpHeaders>(*table);
    headers->set(source, "spoof");
    headers->add("x-client", "private");
    return response->connect(kj::heap<Service>(*this), kj::str(host), kj::mv(headers), settings);
  }

  void answer(kj::WaitScope& wait, kj::StringPtr host,
      kj::StringPtr reply = "HTTP/1.1 200 OK\r\n\r\n") {
    auto expected = kj::str("CONNECT ", host,
        " HTTP/1.1\r\nx-coworkerd-egress-source: fixture-source\r\n\r\n");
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

KJ_TEST("egress CONNECT sends only the fetch identity, preserves the first bytes and frees the slot") {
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
    KJ_EXPECT(kj::StringPtr(SSL_get_servername(ssl.get(), TLSEXT_NAMETYPE_host_name)) == "localhost");
  }
};

KJ_TEST("egress secureTransport on verifies the target and requires both TLS and record ends") {
  auto io = kj::setupAsyncIo();
  auto& wait = io.waitScope;
  setTrust();
  for (bool notify: {false, true}) {
    StandIn peer(io);
    auto request = peer.open("localhost:443", {.useTls = true});
    peer.answer(wait, "localhost:443");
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
    if (notify) KJ_REQUIRE(SSL_shutdown(target.ssl.get()) >= 0);
    target.flush();
    peer.send(wait, nullptr);
    request.connection->read(data, 4).wait(wait);
    KJ_EXPECT(memcmp(data, "pong", 4) == 0);
    if (notify) {
      KJ_EXPECT(request.connection->tryRead(data, 1, 4).wait(wait) == 0);
      KJ_ASSERT_NONNULL(peer.response->stream)->finishWrite().wait(wait);
      target.feed();
      auto r = SSL_read(target.ssl.get(), data, 4);
      KJ_EXPECT(SSL_get_error(target.ssl.get(), r) == SSL_ERROR_ZERO_RETURN);
      KJ_EXPECT(peer.read(wait).size() == 0);
      closed.wait(wait);
    } else {
      KJ_EXPECT_THROW(DISCONNECTED, request.connection->tryRead(data, 1, 4).wait(wait));
      KJ_EXPECT_THROW(DISCONNECTED, closed.wait(wait));
    }
  }
}

}  // namespace
}  // namespace workerd::threaded
