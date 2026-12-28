// Licensed under the Apache 2.0 license found in the LICENSE file.

#pragma once

#include <kj/compat/http.h>
#include <kj/debug.h>
#include <kj/function.h>

namespace workerd {

// An owner-local WebSocket with a transport that already delivers complete messages.
// Only one listener runs at a time. Returning false ends delivery after the current
// message. The subscription resolves on that last message, rejects on failure, and
// unregisters synchronously on cancellation. It is exclusive with receive().
class WebSocketEvents: public kj::WebSocket {
 public:
  using Listener = kj::Function<kj::Promise<bool>(Message)>;

  // A direct listener already has a terminal promise. An abort rejects that promise, never
  // destroying the listener synchronously (the abort may come from inside its own JS turn).
  class Abort {
   public:
    class Registration {
     public:
      Registration(kj::Maybe<Abort&> source, kj::PromiseRejector& terminal): source(source) {
        KJ_IF_SOME(s, source) {
          KJ_REQUIRE(s.target == kj::none, "overlapping WebSocket subscriptions");
          s.target = terminal;
        }
      }
      KJ_DISALLOW_COPY_AND_MOVE(Registration);
      ~Registration() {
        KJ_IF_SOME(s, source) {
          s.target = kj::none;
        }
      }

     private:
      kj::Maybe<Abort&> source;
    };

    void reject(const kj::Exception& error) {
      KJ_IF_SOME(t, target) {
        if (t.isWaiting()) t.reject(error.clone());
      }
    }

   private:
    kj::Maybe<kj::PromiseRejector&> target;
  };

  // The caller owns abort until it drops the subscription. Register the terminal fulfiller
  // for exactly the subscription's lifetime.
  virtual kj::Promise<void> subscribe(size_t limit, Listener listener, Abort& abort) = 0;
};

}  // namespace workerd
