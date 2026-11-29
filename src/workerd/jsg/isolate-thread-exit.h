// Copyright (c) 2026 Cloudflare, Inc.
// Licensed under the Apache 2.0 license found in the LICENSE file or at:
//     https://opensource.org/licenses/Apache-2.0

#pragma once

#include <kj/refcount.h>

#include <vector>

namespace v8 {
class Isolate;
}

namespace workerd::jsg {

class IsolateLiveness;

// Install at the entry point of a retiring native thread, outside all isolate scopes and locks.
// When it leaves, discard this thread's V8 metadata in each isolate it used that is still alive.
class IsolateThreadExitScope {
 public:
  IsolateThreadExitScope();
  ~IsolateThreadExitScope() noexcept(false);
  KJ_DISALLOW_COPY_AND_MOVE(IsolateThreadExitScope);

  // Called after entering a JSG isolate. Does nothing on threads without a scope.
  static void record(v8::Isolate* isolate);

 private:
  std::vector<kj::Arc<const IsolateLiveness>> isolates;
};

}  // namespace workerd::jsg
