// Copyright (c) 2026 Cloudflare, Inc.
// Licensed under the Apache 2.0 license found in the LICENSE file or at:
//     https://opensource.org/licenses/Apache-2.0
#pragma once

#include <kj/compat/http.h>

namespace workerd::threaded {

// Count a fixed reply once its final write settles on the RPC transport.
// Unknown-length replies are marked after the handler settles.
class DurableReplyBody final: public kj::AsyncOutputStream {
 public:
  DurableReplyBody(kj::Own<kj::AsyncOutputStream> inner, uint64_t remaining,
      kj::Function<void()>& mark)
      : inner(kj::mv(inner)), remaining(remaining), mark(mark) {}

  kj::Promise<void> write(kj::ArrayPtr<const kj::byte> data) override {
    return trackWrite(inner->write(data), data.size());
  }
  kj::Promise<void> write(kj::ArrayPtr<const kj::ArrayPtr<const kj::byte>> pieces) override {
    uint64_t bytes = 0;
    for (auto piece: pieces) bytes += piece.size();
    return trackWrite(inner->write(pieces), bytes);
  }
  kj::Maybe<kj::Promise<uint64_t>> tryPumpFrom(kj::AsyncInputStream& input, uint64_t amount) override {
    auto pump = inner->tryPumpFrom(input, amount);
    if (remaining == 0 || amount == 0) return pump;
    return kj::mv(pump).map([this](kj::Promise<uint64_t> result) {
      return result.then([this](uint64_t transferred) {
        recordWritten(transferred);
        return transferred;
      });
    });
  }
  kj::Promise<void> whenWriteDisconnected() override { return inner->whenWriteDisconnected(); }
  void abortWrite(kj::Exception&& error) override { inner->abortWrite(kj::mv(error)); }

 private:
  kj::Own<kj::AsyncOutputStream> inner;
  uint64_t remaining;
  kj::Function<void()>& mark;
  kj::Promise<void> trackWrite(kj::Promise<void> write, uint64_t bytes) {
    if (remaining == 0 || bytes == 0) return write;
    return write.then([this, bytes] { recordWritten(bytes); });
  }

  void recordWritten(uint64_t bytes) {
    if (bytes == 0 || remaining == 0) return;
    if (bytes > remaining) {
      remaining = 0;
      return;
    }
    remaining -= bytes;
    if (remaining == 0) mark();
  }
};

class DurableReplyResponse final: public kj::HttpService::Response {
 public:
  DurableReplyResponse(Response& inner, kj::Function<void()>& mark, bool head)
      : inner(inner), mark(mark), head(head) {}

  kj::Own<kj::AsyncOutputStream> send(unsigned int status, kj::StringPtr text,
      const kj::HttpHeaders& headers, kj::Maybe<uint64_t> size) override {
    auto output = inner.send(status, text, headers, size);
    if (head || status == 204 || status == 304) {
      mark();
      return output;
    }
    KJ_IF_SOME(length, size) {
      if (length != 0) return kj::heap<DurableReplyBody>(kj::mv(output), length, mark);
      mark();
    } else {
      unknownLength = true;
    }
    return output;
  }

  kj::Own<kj::WebSocket> acceptWebSocket(const kj::HttpHeaders& headers) override {
    return inner.acceptWebSocket(headers);
  }

  // Only unknown-length bodies need the successful request return as an EOF
  // signal. Fixed bodies must earn the mark through successful writes.
  void finish() {
    if (unknownLength) mark();
  }

 private:
  Response& inner;
  kj::Function<void()>& mark;
  bool head;
  bool unknownLength = false;
};

}  // namespace workerd::threaded
