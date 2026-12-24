// Copyright (c) 2026 Cloudflare, Inc.
// Licensed under the Apache 2.0 license found in the LICENSE file or at:
//     https://opensource.org/licenses/Apache-2.0

#include "egress-connect.h"

#include <arpa/inet.h>
#include <fcntl.h>
#include <openssl/err.h>
#include <openssl/pem.h>
#include <openssl/ssl.h>
#include <openssl/x509.h>
#include <sys/stat.h>
#include <unistd.h>

#include <kj/debug.h>
#include <kj/io.h>

#include <charconv>
#include <string_view>
#include <vector>

namespace workerd::threaded {
namespace {
using kj::byte;

constexpr size_t MAX_RECORD = 16 * 1024;

bssl::UniquePtr<SSL_CTX> trust;

bssl::UniquePtr<SSL_CTX> readRoots(int fd) {
  struct stat info;
  auto flags = fcntl(fd, F_GETFL);
  if (flags < 0 || (flags & O_ACCMODE) != O_RDONLY || fstat(fd, &info) != 0 ||
      !S_ISREG(info.st_mode) || info.st_size <= 0 || info.st_size > INT_MAX)
    return {};
#if defined(__linux__)
  auto seals = fcntl(fd, F_GET_SEALS);
  if (seals < 0 || !(seals & F_SEAL_WRITE)) return {};
#else
  if (info.st_nlink != 0) return {};
#endif
  auto pem = kj::heapArray<byte>(info.st_size);
  size_t offset = 0;
  while (offset < pem.size()) {
    ssize_t count = pread(fd, pem.begin() + offset, pem.size() - offset, offset);
    if (count < 0 && errno == EINTR) continue;
    if (count <= 0) return {};
    offset += count;
  }
  bssl::UniquePtr<BIO> input(BIO_new_mem_buf(pem.begin(), pem.size()));
  bssl::UniquePtr<SSL_CTX> ctx(SSL_CTX_new(TLS_client_method()));
  if (!ctx || !input || !SSL_CTX_set_min_proto_version(ctx.get(), TLS1_2_VERSION)) return {};
  SSL_CTX_set_verify(ctx.get(), SSL_VERIFY_PEER, nullptr);
  bool any = false;
  while (auto* cert = PEM_read_bio_X509(input.get(), nullptr, nullptr, nullptr)) {
    any |= X509_STORE_add_cert(SSL_CTX_get_cert_store(ctx.get()), cert) == 1;
    X509_free(cert);
  }
  ERR_clear_error();
  if (!any) return {};
  return ctx;
}

class EgressStream final: public SocketTunnel {
 public:
  EgressStream(kj::Own<kj::AsyncIoStream> wire, bool halfOpen)
      : wire(kj::mv(wire)),
        halfOpen(halfOpen) {
    // Arm the observer before the first read. Native hang-up events are edge triggered.
    hangup = this->wire->whenWriteDisconnected().fork();
    reader = receive()
                 .then([this] {
      if (finished) dropWire();
    }).eagerlyEvaluate([this](kj::Exception&& error) {
      if (closeNotify && error.getType() == kj::Exception::Type::DISCONNECTED) {
        peerClosed();
      } else {
        fail();
      }
    });
  }

  kj::Promise<void> startTls(kj::Timer& timer, kj::String host) {
    failure = "no trust roots";
    KJ_REQUIRE(trust != nullptr, "no trust roots");
    // Let the pending record read expose any plaintext already waiting in the socket.
    co_await kj::evalLast([] {});
    failure = "unread plaintext";
    KJ_REQUIRE(
        !tls && !lost && !ended && !finishing && !receiving && pending.empty(), "unread plaintext");
    failure = "handshake failed";
    tls.reset(SSL_new(trust.get()));
    KJ_REQUIRE(tls != nullptr && host.size() > 0 && strlen(host.cStr()) == host.size());
    if (host.startsWith("[") && host.endsWith("]")) host = kj::str(host.slice(1, host.size() - 1));
    if (host.endsWith(".")) host = kj::str(host.slice(0, host.size() - 1));
    KJ_REQUIRE(host.size() > 0);
    byte ip[16];
    if (inet_pton(AF_INET, host.cStr(), ip) == 1 || inet_pton(AF_INET6, host.cStr(), ip) == 1) {
      KJ_REQUIRE(X509_VERIFY_PARAM_set1_ip_asc(SSL_get0_param(tls.get()), host.cStr()) == 1);
    } else {
      KJ_REQUIRE(SSL_set_tlsext_host_name(tls.get(), host.cStr()) == 1 &&
          SSL_set1_host(tls.get(), host.cStr()) == 1);
    }
    SSL_set_bio(tls.get(), BIO_new(BIO_s_mem()), BIO_new(BIO_s_mem()));
    SSL_set_connect_state(tls.get());
    auto gate = kj::newPromiseAndFulfiller<void>();
    handshake = kj::mv(gate.fulfiller);
    auto negotiate = [this, &gate]() -> kj::Promise<void> {
      co_await advanceHandshake();
      co_await gate.promise;
    };
    co_await negotiate().exclusiveJoin(timer.afterDelay(15 * kj::SECONDS).then([this] {
      failure = "timeout";
      KJ_FAIL_REQUIRE("TLS handshake timed out");
    }));
  }

  kj::StringPtr failure = "handshake failed";

  kj::Promise<size_t> tryRead(void* buffer, size_t minBytes, size_t maxBytes) override {
    size_t total = 0;
    while (total < minBytes || (total == 0 && maxBytes > 0 && !pending.empty())) {
      if (pending.empty()) {
        if (ended || closeNotify) break;
        if (lost) {
          if (total > 0) break;
          kj::throwFatalException(KJ_EXCEPTION(DISCONNECTED, "lost egress connection"));
        }
        co_await ready;
        continue;
      }
      auto count = kj::min(pending.size() - offset, maxBytes - total);
      memcpy(static_cast<byte*>(buffer) + total, pending.data() + offset, count);
      offset += count;
      total += count;
      if (offset == pending.size()) {
        pending.clear();
        offset = 0;
        readable = kj::newPromiseAndFulfiller<void>();
        ready = readable.promise.fork();
        KJ_IF_SOME(gate, consumed) {
          gate->fulfill();
        }
      }
    }
    co_return total;
  }

  kj::Promise<void> write(kj::ArrayPtr<const byte> bytes) override {
    if (bytes.size() == 0) co_return;
    if (finishing || lost || writeFailed) {
      kj::throwFatalException(KJ_EXCEPTION(DISCONNECTED, "egress socket closed"));
    }
    // A cancelled partial record must never be completed by a later write or end.
    KJ_REQUIRE(!writing);
    writing = true;
    KJ_DEFER(writing = false);
    bool complete = false;
    KJ_DEFER(if (!complete && !writeFailed) abort());
    KJ_TRY {
      while (bytes.size() > 0) {
        auto n = kj::min(bytes.size(), MAX_RECORD);
        if (tls) {
          ERR_clear_error();
          KJ_REQUIRE(SSL_write(tls.get(), bytes.begin(), n) == int(n), "TLS write failed");
          co_await flushTls();
        } else {
          co_await send(bytes.first(n));
        }
        bytes = bytes.slice(n);
      }
      complete = true;
      if (peerGone && !halfOpen) disconnected.fulfiller->fulfill();
    }
    KJ_CATCH(e) {
      (void)e;
      // Read the peer's queued bytes before interpreting a failed write.
      writeFailed = true;
      if (ended || closeNotify) rejectClosed();
      kj::throwFatalException(KJ_EXCEPTION(DISCONNECTED, "egress write failed"));
    }
  }

  kj::Promise<void> write(kj::ArrayPtr<const kj::ArrayPtr<const byte>> pieces) override {
    for (auto piece: pieces) co_await write(piece);
  }

  kj::Promise<void> finishWrite(bool fromWriter = false) override {
    if (lost || writeFailed || writing)
      return KJ_EXCEPTION(DISCONNECTED, "egress write interrupted");
    if (!finishing) {
      finishing = true;
      autoEnding = fromWriter && !halfOpen && (ended || closeNotify);
      // The node owns the drain deadline. A shorter timer here can cut a
      // perfectly healthy transfer while the Unix socket is still full.
      sender = finish()
                   .catch_([this](kj::Exception&&) {
        if (autoEnding && !writeFailed) {
          // Only an automatic final end may race a node that has already closed.
          disconnected.fulfiller->fulfill();
          return;
        }
        writeFailed = true;
        if (ended || closeNotify) rejectClosed();
        kj::throwFatalException(KJ_EXCEPTION(DISCONNECTED, "egress end failed"));
      }).fork();
    }
    return sender.addBranch();
  }

  void shutdownWrite() override {
    if (!finishing && !lost && !writeFailed) {
      automatic = finishWrite(true).eagerlyEvaluate(nullptr);
    }
  }

  void abortWrite(kj::Exception&&) override {
    if (!finished) abort();
  }

  kj::Promise<void> whenWriteDisconnected() override {
    return closed.addBranch();
  }

 private:
  kj::Own<kj::AsyncIoStream> wire;
  kj::Canceler writes;
  bool halfOpen;
  bool writeFailed = false;
  bool writing = false;
  bool peerGone = false;
  bssl::UniquePtr<SSL> tls;
  kj::Maybe<kj::Own<kj::PromiseFulfiller<void>>> handshake;
  bool receiving = false;
  bool closeNotify = false;
  bool lost = false;
  bool ended = false;
  bool autoEnding = false;
  bool finishing = false;
  bool finished = false;
  std::vector<byte> pending;
  size_t offset = 0;
  kj::Maybe<kj::Own<kj::PromiseFulfiller<void>>> consumed;
  kj::PromiseFulfillerPair<void> readable = kj::newPromiseAndFulfiller<void>();
  kj::ForkedPromise<void> ready = readable.promise.fork();
  kj::PromiseFulfillerPair<void> disconnected = kj::newPromiseAndFulfiller<void>();
  kj::ForkedPromise<void> closed = disconnected.promise.fork();
  kj::Promise<void> reader = nullptr;
  kj::ForkedPromise<void> hangup = nullptr;
  kj::ForkedPromise<void> sender = nullptr;
  kj::Promise<void> automatic = nullptr;

  void rejectClosed() {
    disconnected.fulfiller->reject(KJ_EXCEPTION(DISCONNECTED, "lost egress connection"));
  }

  void dropWire() {
    hangup = nullptr;
    writes.cancel("lost egress connection");
    wire = nullptr;
  }

  void fail() {
    lost = true;
    dropWire();
    KJ_IF_SOME(gate, handshake) {
      gate->reject(KJ_EXCEPTION(DISCONNECTED, "lost TLS connection"));
    }
    readable.fulfiller->fulfill();
    rejectClosed();
  }

  void abort() {
    writeFailed = true;
    reader = nullptr;
    fail();
  }

  kj::Promise<void> send(kj::ArrayPtr<const byte> data) {
    byte header[] = {0, 0, byte(data.size() >> 8), byte(data.size())};
    kj::ArrayPtr<const byte> parts[] = {header, data};
    if (!wire.get()) kj::throwFatalException(KJ_EXCEPTION(DISCONNECTED, "egress socket closed"));
    co_await writes.wrap(wire->write(parts));
  }

  kj::Promise<void> finish() {
    if (tls) {
      ERR_clear_error();
      KJ_REQUIRE(SSL_shutdown(tls.get()) >= 0, "TLS close failed");
      co_await flushTls();
    }
    co_await send(nullptr);
    finished = true;
    if (ended) {
      reader = nullptr;
      dropWire();
      disconnected.fulfiller->fulfill();
    }
  }

  kj::Promise<void> flushTls() {
    byte data[MAX_RECORD];
    auto* out = SSL_get_wbio(tls.get());
    while (BIO_pending(out) > 0) {
      int size = BIO_read(out, data, sizeof(data));
      KJ_REQUIRE(size > 0);
      co_await send(kj::arrayPtr(data, size));
    }
  }

  kj::Promise<void> advanceHandshake() {
    ERR_clear_error();
    int result = SSL_do_handshake(tls.get());
    if (result != 1 && SSL_get_error(tls.get(), result) != SSL_ERROR_WANT_READ) {
      switch (SSL_get_verify_result(tls.get())) {
        case X509_V_ERR_HOSTNAME_MISMATCH:
        case X509_V_ERR_IP_ADDRESS_MISMATCH:
          failure = "name mismatch";
          break;
        case X509_V_ERR_CERT_HAS_EXPIRED:
          failure = "certificate expired";
          break;
        case X509_V_ERR_DEPTH_ZERO_SELF_SIGNED_CERT:
        case X509_V_ERR_SELF_SIGNED_CERT_IN_CHAIN:
        case X509_V_ERR_UNABLE_TO_GET_ISSUER_CERT:
        case X509_V_ERR_UNABLE_TO_GET_ISSUER_CERT_LOCALLY:
        case X509_V_ERR_UNABLE_TO_VERIFY_LEAF_SIGNATURE:
          failure = "unknown issuer";
          break;
      }
      KJ_FAIL_REQUIRE("TLS handshake failed");
    }
    co_await flushTls();
    if (result == 1) {
      KJ_ASSERT_NONNULL(handshake)->fulfill();
      handshake = kj::none;
    }
  }

  kj::Promise<void> decrypt(kj::ArrayPtr<const byte> bytes) {
    KJ_REQUIRE(!closeNotify &&
            BIO_write(SSL_get_rbio(tls.get()), bytes.begin(), bytes.size()) == int(bytes.size()),
        "invalid TLS data");
    if (handshake != kj::none) {
      co_await advanceHandshake();
      if (handshake != kj::none) co_return;
    }
    byte plain[MAX_RECORD];
    for (;;) {
      ERR_clear_error();
      auto count = SSL_read(tls.get(), plain, sizeof(plain));
      if (count > 0) {
        co_await publish(kj::arrayPtr(plain, count));
      } else {
        int error = SSL_get_error(tls.get(), count);
        if (error == SSL_ERROR_WANT_READ) co_return;
        KJ_REQUIRE(error == SSL_ERROR_ZERO_RETURN, "lost TLS connection");
        // Some TLS servers wait for the client's reply before ending TCP.
        // Publish EOF now. The record reader still checks the wire for errors.
        closeNotify = true;
        readable.fulfiller->fulfill();
        co_return;
      }
    }
  }

  kj::Promise<void> publish(kj::ArrayPtr<const byte> data) {
    pending.insert(pending.end(), data.begin(), data.end());
    readable.fulfiller->fulfill();
    if (pending.size() >= MAX_RECORD && !draining) {
      // Backpressure until the script catches up. A hang-up only lifts that
      // limit to drain the finite socket buffer. The record reader decides EOF.
      auto gate = kj::newPromiseAndFulfiller<void>();
      consumed = kj::mv(gate.fulfiller);
      co_await gate.promise.exclusiveJoin(hangup.addBranch().then([this] { draining = true; }));
      consumed = kj::none;
    }
  }

  bool draining = false;

  void peerClosed() {
    peerGone = true;
    if (writeFailed || (halfOpen && !finished))
      rejectClosed();
    else if (!writing)
      disconnected.fulfiller->fulfill();
  }

  kj::Promise<void> receive() {
    byte header[4];
    byte data[MAX_RECORD];
    for (;;) {
      auto got = co_await wire->tryRead(header, 1, 4);
      if (!got && closeNotify) {
        peerClosed();
        co_return;
      }
      KJ_REQUIRE(got > 0, "lost egress connection");
      receiving = true;
      if (got < 4) co_await wire->read(kj::arrayPtr(header + got, 4 - got));
      size_t n = (size_t(header[0]) << 24) | (size_t(header[1]) << 16) | (size_t(header[2]) << 8) |
          header[3];
      KJ_REQUIRE(n <= MAX_RECORD, "invalid egress record length");
      if (n == 0) break;
      while (n > 0) {
        auto count = co_await wire->tryRead(data, 1, n);
        KJ_REQUIRE(count > 0, "lost egress record");
        if (tls)
          co_await decrypt(kj::arrayPtr(data, count));
        else
          co_await publish(kj::arrayPtr(data, count));
        n -= count;
      }
      receiving = false;
    }
    KJ_REQUIRE(!tls || closeNotify, "lost TLS connection without close_notify");

    // A peer may keep reading for an arbitrary time. Check for any trailing
    // data already queued before exposing EOF and keep checking afterwards.
    auto tail = wire->tryRead(data, 1, 1).fork();
    co_await tail.addBranch().then([](size_t n) {
      KJ_REQUIRE(n == 0, "data after egress end");
    }).exclusiveJoin(kj::evalLast([] {}));
    ended = true;
    readable.fulfiller->fulfill();
    if (writeFailed) rejectClosed();
    if (finished) {
      disconnected.fulfiller->fulfill();
      co_return;
    }
    KJ_REQUIRE(co_await tail == 0, "data after egress end");
    peerClosed();
  }
};

}  // namespace

void loadEgressRoots(kj::AutoCloseFd fd) {
  trust = readRoots(fd);
}

kj::Own<SocketTunnel> newEgressStream(kj::Own<kj::AsyncIoStream> tunnel, bool halfOpen) {
  return kj::heap<EgressStream>(kj::mv(tunnel), halfOpen);
}

kj::Promise<void> connectEgress(kj::HttpClient& client,
    kj::Timer& timer,
    const kj::HttpHeaderTable& table,
    kj::HttpHeaderId sourceId,
    kj::HttpHeaderId errorId,
    kj::StringPtr identity,
    kj::StringPtr authority,
    kj::HttpService::ConnectResponse& response,
    kj::HttpConnectSettings settings,
    kj::Function<void()> answered) {
  auto& local = KJ_REQUIRE_NONNULL(kj::dynamicDowncastIfAvailable<SocketTunnelResponse>(response));
  std::string_view address(authority.begin(), authority.size());
  auto colon = address.rfind(':');
  KJ_REQUIRE(colon != address.npos && colon > 0, "missing egress port");
  auto host = address.substr(0, colon);
  uint16_t port = 0;
  auto parsed = std::from_chars(authority.begin() + colon + 1, authority.end(), port);
  KJ_REQUIRE(parsed.ec == std::errc{} && parsed.ptr == authority.end() && port != 0,
      "invalid egress port");
  auto name = kj::str(kj::arrayPtr(host.data(), host.size()));
  auto target = host.find(':') != host.npos && host.front() != '[' ? kj::str("[", name, "]:", port)
                                                                   : kj::str(name, ":", port);
  kj::HttpHeaders outgoing(table);
  outgoing.setPtr(sourceId, identity);
  auto request = client.connect(target, outgoing, {});
  auto status = co_await request.status;
  answered();
  if (status.statusCode != 200) {
    auto code = status.statusCode / 100 == 2 ? 502u : status.statusCode;
    response.reject(code, status.statusText, *status.headers, uint64_t(0));
    co_return;
  }
  auto socket = kj::rc<EgressStream>(kj::mv(request.connection), local.halfOpen);
  if (settings.useTls) {
    KJ_TRY {
      co_await socket->startTls(timer, kj::mv(name));
    }
    KJ_CATCH(e) {
      (void)e;
      kj::HttpHeaders error(table);
      error.set(errorId, kj::str("TLS: ", socket->failure));
      response.reject(502, "TLS failed", error, uint64_t(0));
      co_return;
    }
  } else KJ_IF_SOME(starter, settings.tlsStarter) {
    starter = [stream = socket.addRef(), &timer](kj::StringPtr host) mutable {
      // Socket.startTls() forks this promise for opened and the new stream.
      // The opened branch may outlive both the old socket and the starter.
      return stream->startTls(timer, kj::str(host))
          .catch_([stream = stream.get()](kj::Exception&&) {
        stream->abortWrite(KJ_EXCEPTION(DISCONNECTED, "TLS upgrade failed"));
        kj::throwRecoverableException(KJ_EXCEPTION(FAILED,
            kj::str(
                "jsg.Error: proxy request failed, cannot connect to the specified address (TLS: ",
                stream->failure, ")")));
      }).attach(stream.addRef());
    };
  }
  local.stream.emplace(kj::mv(socket));
  response.accept(200, "OK", *status.headers);
}
}  // namespace workerd::threaded
