// Licensed under the Apache 2.0 license found in the LICENSE file.

#pragma once

#include <kj/compat/http.h>
#include <kj/function.h>

namespace workerd {

// An owner-local WebSocket with a transport that already delivers complete messages.
// Only one listener runs at a time. Returning false ends delivery after the current
// message. The subscription resolves on that last message, rejects on failure, and
// unregisters synchronously on cancellation. It is exclusive with receive().
class WebSocketEvents: public kj::WebSocket {
 public:
  using Listener = kj::Function<kj::Promise<bool>(Message)>;
  virtual kj::Promise<void> subscribe(size_t limit, Listener listener) = 0;
};

}  // namespace workerd
