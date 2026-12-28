#include "io-own.h"

#include "io-context.h"
#include "io-thread-context.h"

#include <workerd/jsg/util.h>
#include <workerd/util/sentry.h>

namespace workerd {

// A wakeup only means "one of this thread's queues has work". The queues themselves, the
// incoming request and the task which runs each action still belong to their IoContext.
// In particular, a context waiting for the isolate or an actor input lock cannot hold up
// delivery to a different context.
class CrossContextDispatcher final {
 public:
  // Called from any thread with the target queue locked, before releasing a newly queued
  // batch to the consumer. Never acquire a queue lock while holding the dispatcher lock.
  void notify(DeleteQueue::State& target) const {
    auto lock = pending.lockExclusive();
    if (!target.readyLink.isLinked()) {
      lock->ready.add(target);
      lock->signal->fulfill();
    }
  }

  // Called on the owning thread under the target queue lock. No new notification for it
  // can race with removal. The ready list never owns or extends the life of an IoContext.
  void remove(DeleteQueue::State& target) {
    auto lock = pending.lockExclusive();
    if (target.readyLink.isLinked()) lock->ready.remove(target);
  }

 private:
  struct Pending {
    kj::List<DeleteQueue::State, &DeleteQueue::State::readyLink> ready;
    kj::Own<kj::CrossThreadPromiseFulfiller<void>> signal;
  };
  kj::MutexGuarded<Pending> pending;

  kj::Promise<void> arm() {
    auto paf = kj::newPromiseAndCrossThreadFulfiller<void>();
    pending.lockExclusive()->signal = kj::mv(paf.fulfiller);
    return kj::mv(paf.promise);
  }

 public:
  // ThreadContext's task set cancels this before the thread's services go away. Retiring
  // queues may then only unlink themselves; the ready list cannot start another JS turn.
  kj::Promise<void> listen() {
    auto signal = arm();
    for (;;) {
      co_await signal;
      // Re-arm before taking the batch size. A later notification will wake the next turn.
      signal = arm();
      size_t count = pending.lockShared()->ready.size();
      for (size_t i = 0; i < count; ++i) {
        IoContext* owner;
        {
          auto lock = pending.lockExclusive();
          if (lock->ready.empty()) break;
          auto& target = lock->ready.front();
          owner = &target.owner;
          lock->ready.remove(target);
        }
        // Only this thread can destroy the owner. Do not await it or keep this pointer
        // across a turn. wakeQueuedActions() merely schedules a run on the target.
        KJ_IF_SOME(error, kj::runCatchingExceptions([&]() { owner->wakeQueuedActions(); })) {
          // The target aborts on scheduling failures. Even an exception in that cleanup
          // must not disable future wakeups for the entire thread.
          LOG_EXCEPTION("crossContextWake", error);
        }
      }
    }
  }
};

DeleteQueue::DeleteQueue(IoContext& owner, ThreadContext& thread)
    : reverseIoOwnValidity(kj::arc<ReverseIoOwnValidity>()),
      ownerExecutor(kj::getCurrentThreadExecutor().addRef()) {
  if (thread.actionDispatcher.get() == nullptr) {
    auto dispatcher = kj::rc<CrossContextDispatcher>();
    thread.addTask(dispatcher->listen());
    thread.actionDispatcher = kj::mv(dispatcher);
  }
  crossThreadDeleteQueue.lockExclusive()->emplace(owner, thread.actionDispatcher.addRef());
}

void DeleteQueue::scheduleDeletion(OwnedObject* object) const {
  if (IoContext::hasCurrent() && IoContext::current().deleteQueue.queue.get() == this) {
    // Deletion from same thread. No need to enqueue.
    kj::AllowAsyncDestructorsScope scope;
    OwnedObjectList::unlink(*object);
  } else {
    auto lock = crossThreadDeleteQueue.lockExclusive();
    KJ_IF_SOME(state, *lock) {
      state.queue.add(object);
    }
  }
}

void DeleteQueue::scheduleAction(jsg::Lock& js, kj::Function<void(jsg::Lock&)>&& action) const {
  if (tryScheduleAction(kj::mv(action))) {
    return;
  }

  // The queue was deleted, likely because the IoContext was destroyed and the
  // DeleteQueuePtr was invalidated. We are going to emit a warning and drop the
  // actions on the floor without scheduling them.
  KJ_IF_SOME(ioContext, IoContext::tryCurrent()) {
    // We are creating an error here just so we can include the JavaScript stack
    // with the warning if it exists. We are not going to throw this error.
    auto err = v8::Exception::Error(
        js.str("A promise was resolved or rejected from a different request context than "
               "the one it was created in. However, the creating request has already been "
               "completed or canceled. Continuations for that request are unlikely to "
               "run safely and have been canceled. If this behavior breaks your worker, "
               "consider setting the `no_handle_cross_request_promise_resolution` "
               "compatibility flag for your worker."_kj))
                   .As<v8::Object>();
    // TODO(soon): Add documentation link to this warning.
    // Changing the name property to "Warning" will make the serialize stack start with
    // "Warning: " rather that "Error: "
    jsg::check(err->Set(js.v8Context(), js.str("name"_kj), js.str("Warning"_kj)));
    auto stack = jsg::check(err->Get(js.v8Context(), js.str("stack"_kj)));

    // Safe to mutate here since we have the exclusive lock on the queue above.
    ioContext.logWarning(kj::str(stack));
  }
}

bool DeleteQueue::tryScheduleAction(kj::Function<void(jsg::Lock&)>&& action) const {
  auto lock = crossThreadDeleteQueue.lockExclusive();
  KJ_IF_SOME(state, *lock) {
    state.actions.add(kj::mv(action));
    // takeActions() empties the queue before executing anything, so even a nested action
    // schedules a new batch. Further producers share the pending wake or scheduled run.
    if (state.actions.size() == 1) state.dispatcher->notify(state);
    return true;
  }
  // The queue was deleted, likely because the IoContext was destroyed and the DeleteQueuePtr
  // was invalidated. The action is dropped on the floor.
  return false;
}

bool DeleteQueue::isCurrentIoContext() const {
  return IoContext::hasCurrent() && IoContext::current().deleteQueue.queue.get() == this;
}

bool DeleteQueue::isDefunct() const {
  return *crossThreadDeleteQueue.lockShared() == kj::none;
}

kj::Promise<void> DeleteQueue::whenDefunct() const {
  auto lock = crossThreadDeleteQueue.lockExclusive();
  KJ_IF_SOME(state, *lock) {
    if (state.defunctFulfillers.size() >= state.pruneDefunctFulfillersAt) {
      kj::Vector<kj::Own<kj::CrossThreadPromiseFulfiller<void>>> waiting;
      for (auto& fulfiller: state.defunctFulfillers) {
        if (fulfiller->isWaiting()) {
          waiting.add(kj::mv(fulfiller));
        }
      }
      {
        // Destroying the fulfiller of a canceled promise destroys that promise's node.
        kj::AllowAsyncDestructorsScope scope;
        state.defunctFulfillers = kj::mv(waiting);
      }
      state.pruneDefunctFulfillersAt =
          kj::max(State::MIN_PRUNE_DEFUNCT_FULFILLERS_AT, state.defunctFulfillers.size() * 2);
    }
    auto paf = kj::newPromiseAndCrossThreadFulfiller<void>();
    state.defunctFulfillers.add(kj::mv(paf.fulfiller));
    return kj::mv(paf.promise);
  }
  return kj::READY_NOW;
}

kj::Array<kj::Function<void(jsg::Lock&)>> DeleteQueue::takeActions() const {
  auto lock = crossThreadDeleteQueue.lockExclusive();
  KJ_IF_SOME(state, *lock) {
    return state.actions.releaseAsArray();
  }
  return nullptr;
}

bool DeleteQueue::hasQueuedActions() const {
  auto lock = crossThreadDeleteQueue.lockShared();
  KJ_IF_SOME(state, *lock) {
    return !state.actions.empty();
  }
  return false;
}

size_t DeleteQueue::getQueuedActionCountForTest() const {
  auto lock = crossThreadDeleteQueue.lockShared();
  KJ_IF_SOME(state, *lock) {
    return state.actions.size();
  }
  return 0;
}

bool DeleteQueue::canAccessWithoutCurrentContext() const {
  KJ_REQUIRE(ownerExecutor->isCurrent(), "IoOwn accessed outside its IoContext's thread");
  if (IoContext::hasCurrent() && IoContext::current().deleteQueue.queue.get() != this) {
    return false;
  }
  return reverseIoOwnValidity->isValid();
}

void DeleteQueue::checkFarGet(const DeleteQueue& deleteQueue, const std::type_info& type) {
  IoContext::current().checkFarGet(deleteQueue, type);
}

void ReverseIoOwnValidity::checkValid() const {
  JSG_REQUIRE(
      isValid(), Error, "Couldn't complete operation because the execution context has ended.");
}

DeleteQueuePtr::~DeleteQueuePtr() noexcept(false) {
  auto ptr = queue.get();
  if (ptr != nullptr) {
    kj::Rc<CrossContextDispatcher> dispatcher;
    kj::Vector<kj::Function<void(jsg::Lock&)>> dropped;
    kj::Vector<kj::Own<kj::CrossThreadPromiseFulfiller<void>>> defunctFulfillers;
    {
      auto lock = ptr->crossThreadDeleteQueue.lockExclusive();
      KJ_IF_SOME(state, *lock) {
        dispatcher = kj::mv(state.dispatcher);
        dispatcher->remove(state);
        dropped = kj::mv(state.actions);
        defunctFulfillers = kj::mv(state.defunctFulfillers);
      }
      *lock = kj::none;
    }
    // A dropped callback's captures may themselves use the executor. Release them only
    // after unlinking the ready node, marking the queue defunct and dropping both locks.
    auto droppedActions = dropped.size();
    dropped.clear();
    {
      // Releasing the final dispatcher or a fulfiller may destroy a promise's node.
      kj::AllowAsyncDestructorsScope scope;
      dispatcher = nullptr;
      for (auto& fulfiller: defunctFulfillers) {
        fulfiller->fulfill();
      }
      defunctFulfillers.clear();
    }
    if (droppedActions > 0) {
      LOG_PERIODICALLY(WARNING,
          "NOSENTRY IoContext dropped queued cross-context actions when destroyed", droppedActions);
    }
  }
}

OwnedObjectList::~OwnedObjectList() noexcept(false) {
  for (;;) {
    // We want to have the same order of operations as the recursive destructor here. Without this
    // optimization, `~SpecificOwnedObject<T>` is invoked first, then `~OwnedObject()` which
    // destructs the next node which continues the process. The key takeaway is that we destroy each
    // node's `T` before we move onto the next node. This duplicates that behavior by unlinking
    // forward through the list, which hopefully should keep our stack size low no matter how many
    // `OwnedObject` instances we have.
    KJ_IF_SOME(object, head) {
      unlink(*object);
    } else {
      break;
    }
  }
}

void OwnedObjectList::unlink(OwnedObject& object) {
  KJ_IF_SOME(next, object.next) {
    next.get()->prev = object.prev;
  }
  *object.prev = kj::mv(object.next);
}

void OwnedObjectList::link(kj::Own<OwnedObject> object) {
  object->next = kj::mv(head);
  KJ_IF_SOME(next, object->next) {
    next.get()->prev = &object->next;
  }
  object->prev = &head;
  head = kj::mv(object);
}

void IoCrossContextExecutor::execute(jsg::Lock& js, kj::Function<void(jsg::Lock&)>&& func) {
  deleteQueue->scheduleAction(js, kj::mv(func));
}

bool IoCrossContextExecutor::isCurrent() const {
  return deleteQueue->isCurrentIoContext();
}

bool IoCrossContextExecutor::tryExecute(kj::Function<void(jsg::Lock&)>&& func) const {
  return deleteQueue->tryScheduleAction(kj::mv(func));
}

bool IoCrossContextExecutor::isTargetDestroyed() const {
  return deleteQueue->isDefunct();
}

kj::Promise<void> IoCrossContextExecutor::whenTargetDestroyed() const {
  return deleteQueue->whenDefunct();
}

size_t IoCrossContextExecutor::getQueuedActionCountForTest() const {
  return deleteQueue->getQueuedActionCountForTest();
}

}  // namespace workerd
