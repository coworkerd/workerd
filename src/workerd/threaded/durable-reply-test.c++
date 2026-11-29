// Copyright (c) 2026 Cloudflare, Inc.
// Licensed under the Apache 2.0 license found in the LICENSE file or at:
//     https://opensource.org/licenses/Apache-2.0

#include "durable-reply.h"

#include <kj/test.h>

namespace workerd::threaded {
namespace {

KJ_TEST("durable HTTP completion distinguishes fixed writes and unknown-length EOF") {
  kj::EventLoop loop;
  kj::WaitScope wait(loop);
  kj::HttpHeaderTable::Builder builder;
  auto table = builder.build();
  const kj::HttpHeaders headers(*table);
  struct Reply final: kj::HttpService::Response {
    explicit Reply(kj::Own<kj::AsyncOutputStream> output): output(kj::mv(output)) {}
    kj::Own<kj::AsyncOutputStream> send(unsigned int, kj::StringPtr, const kj::HttpHeaders&,
        kj::Maybe<uint64_t>) override { return kj::mv(output); }
    kj::Own<kj::WebSocket> acceptWebSocket(const kj::HttpHeaders&) override {
      KJ_FAIL_REQUIRE("unexpected WebSocket");
    }
    kj::Own<kj::AsyncOutputStream> output;
  };
  unsigned marks = 0;
  kj::Function<void()> mark([&] { ++marks; });
  const auto byte = kj::arrayPtr(reinterpret_cast<const kj::byte*>("a"), 1);
  {
    Reply reply(kj::heap<kj::NullStream>());
    DurableReplyResponse response(reply, mark, false);
    auto body = response.send(200, "OK", headers, uint64_t{2});
    body->write(byte).wait(wait);
    response.finish();
    KJ_EXPECT(marks == 0, "normal return with a short fixed body");
  }
  {
    Reply reply(kj::heap<kj::NullStream>());
    DurableReplyResponse response(reply, mark, false);
    auto body = response.send(200, "OK", headers, uint64_t{2});
    body->write(byte).wait(wait);
    KJ_EXPECT(marks == 0, "a successful prefix does not earn a mark");
    body->write(byte).wait(wait);
    KJ_EXPECT(marks == 1, "successful final fixed write");
    response.finish();
    KJ_EXPECT(marks == 1, "no second mark when the handler returns");
  }
  {
    auto pipe = kj::newOneWayPipe();
    Reply reply(kj::mv(pipe.out));
    DurableReplyResponse response(reply, mark, false);
    auto body = response.send(200, "OK", headers, uint64_t{1});
    {
      auto finalWrite = body->write(byte).eagerlyEvaluate(nullptr);
      KJ_EXPECT(!finalWrite.poll(wait));
    }
    response.finish();
    KJ_EXPECT(marks == 1, "a cancelled final write never earns the mark");
  }
  {
    auto pipe = kj::newOneWayPipe();
    Reply reply(kj::mv(pipe.out));
    DurableReplyResponse response(reply, mark, false);
    auto body = response.send(200, "OK", headers, uint64_t{2});
    {
      auto cancelledPrefix = body->write(byte).eagerlyEvaluate(nullptr);
      KJ_EXPECT(!cancelledPrefix.poll(wait));
    }
    kj::byte received;
    auto read = pipe.in->tryRead(&received, 1, 1);
    body->write(byte).wait(wait);
    KJ_EXPECT(read.wait(wait) == 1);
    response.finish();
    KJ_EXPECT(marks == 1, "only one byte was written successfully");
  }
  {
    Reply reply(kj::heap<kj::NullStream>());
    DurableReplyResponse response(reply, mark, false);
    auto body = response.send(200, "OK", headers, kj::none);
    body->write(byte).wait(wait);
    KJ_EXPECT(marks == 1, "an open-ended body is still writing");
    response.finish();
    KJ_EXPECT(marks == 2, "unknown-length normal return");
  }
}

}  // namespace
}  // namespace workerd::threaded
