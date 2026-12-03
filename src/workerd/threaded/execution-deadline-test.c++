// Copyright (c) 2026 Cloudflare, Inc.
// Licensed under the Apache 2.0 license found in the LICENSE file or at:
//     https://opensource.org/licenses/Apache-2.0
#include "execution-deadline.h"

#include <kj/async.h>
#include <kj/test.h>
#include <kj/timer.h>

namespace workerd::threaded {
namespace {
KJ_TEST("SQL preparation keeps its absolute expiry after the loop clock falls behind") {
  kj::EventLoop loop;
  kj::WaitScope wait(loop);
  const auto origin = kj::origin<kj::TimePoint>();
  kj::TimerImpl timer(origin);
  const auto admissionOrigin = std::chrono::steady_clock::time_point{};
  // A synchronous handler consumed 30 seconds. The incoming call has 2.5 seconds
  // left, but the loop has not refreshed its timer yet.
  const auto live = admissionOrigin + std::chrono::seconds(30);
  const auto expiry = live + std::chrono::milliseconds(2500);
  auto obsolete = timer.timeoutAfter(2500 * kj::MILLISECONDS, kj::Promise<void>(kj::NEVER_DONE));
  const auto absolute = executionDeadline(expiry, live, origin + 30 * kj::SECONDS);
  auto corrected = timer.timeoutAt(absolute, kj::Promise<void>(kj::NEVER_DONE));
  timer.advanceTo(origin + 30 * kj::SECONDS);
  KJ_EXPECT_THROW_MESSAGE("operation timed out", obsolete.wait(wait));
  KJ_EXPECT(!corrected.poll(wait));
  timer.advanceTo(origin + 32499 * kj::MILLISECONDS);
  KJ_EXPECT(!corrected.poll(wait));
  timer.advanceTo(origin + 32500 * kj::MILLISECONDS);
  KJ_EXPECT_THROW_MESSAGE("operation timed out", corrected.wait(wait));
  KJ_EXPECT(executionDeadline(live - std::chrono::seconds(1), live, origin + 30 * kj::SECONDS) ==
      origin + 29 * kj::SECONDS);
}
KJ_TEST("fixed operation timeout receives its full duration after a long turn") {
  kj::EventLoop loop;
  kj::WaitScope wait(loop);
  const auto origin = kj::origin<kj::TimePoint>();
  kj::TimerImpl timer(origin);
  auto old = timer.timeoutAfter(8 * kj::SECONDS, kj::Promise<void>(kj::NEVER_DONE));
  auto corrected = timer.timeoutAt(deadlineAfter(8 * kj::SECONDS, origin + 30 * kj::SECONDS),
      kj::Promise<void>(kj::NEVER_DONE));
  auto delay = timer.atTime(deadlineAfter(10 * kj::SECONDS, origin + 30 * kj::SECONDS));
  timer.advanceTo(origin + 30 * kj::SECONDS);
  KJ_EXPECT_THROW_MESSAGE("operation timed out", old.wait(wait));
  KJ_EXPECT(!corrected.poll(wait));
  timer.advanceTo(origin + 37999 * kj::MILLISECONDS);
  KJ_EXPECT(!corrected.poll(wait));
  timer.advanceTo(origin + 38 * kj::SECONDS);
  KJ_EXPECT_THROW_MESSAGE("operation timed out", corrected.wait(wait));
  KJ_EXPECT(!delay.poll(wait));
  timer.advanceTo(origin + 40 * kj::SECONDS);
  delay.wait(wait);
}
}  // namespace
}  // namespace workerd::threaded
