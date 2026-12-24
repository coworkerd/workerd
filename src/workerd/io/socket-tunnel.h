// Copyright (c) 2026 Cloudflare, Inc.
// Licensed under the Apache 2.0 license found in the LICENSE file or at:
//     https://opensource.org/licenses/Apache-2.0

#pragma once

#include <kj/compat/http.h>
#include <kj/refcount.h>

namespace workerd {

// The in-process HTTP adapter closes its pipe on a service error after accept().
// That turns a lost TCP tunnel into EOF. Local egress can instead hand its stream
// to the socket so reads, disconnection and a flushable close keep their semantics.
class SocketTunnel: public kj::AsyncIoStream {
 public:
  virtual kj::Promise<void> finishWrite(bool fromWriter = false) = 0;
};

class SocketTunnelResponse final: public kj::HttpService::ConnectResponse, public kj::Refcounted {
 public:
  using Request = kj::HttpClient::ConnectRequest;

  bool halfOpen = false;
  kj::Maybe<kj::Rc<SocketTunnel>> stream;

  void accept(kj::uint status, kj::StringPtr text, const kj::HttpHeaders& headers) override {
    KJ_REQUIRE(stream != kj::none, "missing socket tunnel");
    answer.emplace(status, kj::str(text), kj::heap(headers.clone()));
  }

  kj::Own<kj::AsyncOutputStream> reject(kj::uint status,
      kj::StringPtr text,
      const kj::HttpHeaders& headers,
      kj::Maybe<uint64_t>) override {
    answer.emplace(status, kj::str(text), kj::heap(headers.clone()));
    return kj::heap<kj::NullStream>();
  }

  Request connect(kj::Own<kj::HttpService> service,
      kj::String host,
      kj::Own<kj::HttpHeaders> headers,
      kj::HttpConnectSettings settings) {
    auto result = open(kj::mv(service), kj::mv(host), kj::mv(headers), settings)
                      .attach(kj::addRef(*this))
                      .split();
    return {kj::mv(kj::get<0>(result)), kj::newPromisedStream(kj::mv(kj::get<1>(result)))};
  }

 private:
  kj::Maybe<Request::Status> answer;

  kj::Promise<kj::Tuple<Request::Status, kj::Promise<kj::Own<kj::AsyncIoStream>>>> open(
      kj::Own<kj::HttpService> service,
      kj::String host,
      kj::Own<kj::HttpHeaders> headers,
      kj::HttpConnectSettings settings) {
    kj::NullStream unused;
    co_await service->connect(host, *headers, unused, *this, settings);
    auto& status = KJ_REQUIRE_NONNULL(answer);
    kj::Promise<kj::Own<kj::AsyncIoStream>> connection =
        KJ_EXCEPTION(DISCONNECTED, "the connect request was rejected");
    KJ_IF_SOME(socket, stream) {
      kj::Own<kj::AsyncIoStream> owned = socket.addRef().toOwn();
      connection = owned.attach(kj::mv(service));
    }
    co_return kj::tuple(kj::mv(status), kj::mv(connection));
  }
};

}  // namespace workerd
