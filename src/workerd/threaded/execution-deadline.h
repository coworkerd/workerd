// Copyright (c) 2026 Cloudflare, Inc.
// Licensed under the Apache 2.0 license found in the LICENSE file or at:
//     https://opensource.org/licenses/Apache-2.0
#pragma once
#include <kj/time.h>

#include <chrono>

namespace workerd::threaded {
// Operation timeouts start from the live clock even before the event loop refreshes.
inline kj::TimePoint deadlineAfter(kj::Duration delay,
    kj::TimePoint liveNow = kj::systemPreciseMonotonicClock().now()) {
  return liveNow + delay;
}

// Translate the absolute admission expiry using two live clock samples. Timer::now()
// is cached by the event loop and may predate a synchronous SQL statement. Adding a
// freshly computed remaining duration to that cached value can expire a call early.
inline kj::TimePoint executionDeadline(std::chrono::steady_clock::time_point deadline,
    std::chrono::steady_clock::time_point liveNow,
    kj::TimePoint liveKjNow) {
  return liveKjNow +
      std::chrono::duration_cast<std::chrono::nanoseconds>(deadline - liveNow).count() *
      kj::NANOSECONDS;
}
}  // namespace workerd::threaded
