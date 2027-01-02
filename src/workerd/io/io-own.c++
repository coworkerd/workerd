#include "io-own.h"

#include "io-context.h"
#include "io-thread-context.h"

#include <workerd/jsg/util.h>
#include <workerd/util/sentry.h>

namespace workerd {
namespace {

// `next()` selects a node still in the list, or null when done. Unlink detaches the node before
// destroying its payload, so a throwing destructor doesn't prevent us from taking the next node.
void drainOwnedObjects(OwnedObjectList& list, auto next) {
  KJ_ON_SCOPE_FAILURE({
    // Finish the batch while the original exception propagates. A second failing destructor
    // must not interrupt the remaining cleanup or throw during unwind.
    while (auto* object = next()) {
      KJ_DTOR_CALL(list.unlink(*object));
    }
  });
  while (auto* object = next()) {
    list.unlink(*object);
  }
}

}  // namespace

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

DeleteQueue::State::State(IoContext& owner, ThreadContext& thread): owner(owner) {
  if (thread.actionDispatcher.get() == nullptr) {
    auto created = kj::rc<CrossContextDispatcher>();
    thread.addTask(created->listen());
    thread.actionDispatcher = kj::mv(created);
  }
  dispatcher = thread.actionDispatcher.addRef();
}

DeleteQueue::DeleteQueue(State& state)
    : reverseIoOwnValidity(kj::arc<ReverseIoOwnValidity>()),
      crossThreadDeleteQueue(state),
      ownerExecutor(kj::getCurrentThreadExecutor().addRef()) {}

void DeleteQueue::scheduleDeletion(OwnedObject* object) const {
  KJ_IF_SOME(context, IoContext::tryCurrent()) {
    if (context.deleteQueue.queue.get() == this) {
      // Deletion from same thread. No need to enqueue.
      kj::AllowAsyncDestructorsScope scope;
      context.ownedObjects.unlink(*object);
      return;
    }
  }
  auto lock = crossThreadDeleteQueue.lockExclusive();
  KJ_IF_SOME(state, *lock) {
    state.queue.add(object);
  }
}

void DeleteQueue::drainDeletions(OwnedObjectList& ownedObjects) const {
  kj::Vector<OwnedObject*> pending;
  {
    auto lock = crossThreadDeleteQueue.lockExclusive();
    auto& queue = KJ_ASSERT_NONNULL(*lock).queue;
    if (queue.empty()) return;
    pending = kj::mv(queue);
  }
  auto it = pending.begin();
  drainOwnedObjects(ownedObjects, [&]() { return it == pending.end() ? nullptr : *it++; });
}

void DeleteQueue::scheduleAction(
    jsg::Lock& js, kj::Function<void(jsg::Lock&)>&& action, uint64_t generation) const {
  if (tryScheduleAction(kj::mv(action), generation)) {
    return;
  }

  // The owning context was destroyed or retired before the action could be queued.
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

    ioContext.logWarning(kj::str(stack));
  }
}

bool DeleteQueue::tryScheduleAction(
    kj::Function<void(jsg::Lock&)>&& action, uint64_t generation) const {
  auto lock = crossThreadDeleteQueue.lockExclusive();
  KJ_IF_SOME(state, *lock) {
    if (state.actionGeneration != generation) {
      return false;
    }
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

uint64_t DeleteQueue::advanceActionGeneration() const {
  kj::Array<kj::Function<void(jsg::Lock&)>> dropped;
  uint64_t newGeneration = 0;
  {
    auto lock = crossThreadDeleteQueue.lockExclusive();
    KJ_IF_SOME(state, *lock) {
      newGeneration = ++state.actionGeneration;
      dropped = state.actions.releaseAsArray();
    }
  }
  return newGeneration;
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

OwnedObjectList& DeleteQueue::checkFarGet(
    const DeleteQueue& deleteQueue, const std::type_info& type) {
  auto& context = IoContext::current();
  context.checkFarGet(deleteQueue, type);
  return context.ownedObjects;
}

OwnedObjectList& ReverseIoOwnValidity::checkValid() const {
  return JSG_REQUIRE_NONNULL(
      ownedObjects, Error, "Couldn't complete operation because the execution context has ended.");
}

void ReverseIoOwnValidity::unlinkIfValid(OwnedObject* object) const {
  KJ_IF_SOME(list, ownedObjects) {
    list.unlink(*object);
  }
}

DeleteQueuePtr::DeleteQueuePtr(IoContext& owner, ThreadContext& thread)
    : state(owner, thread),
      queue(kj::arc<DeleteQueue>(state)) {}

DeleteQueuePtr::~DeleteQueuePtr() noexcept(false) {
  {
    // Wait for any producer borrowing state, then revoke access before releasing the lock.
    auto lock = queue->crossThreadDeleteQueue.lockExclusive();
    *lock = kj::none;
    state.dispatcher->remove(state);
  }
  // A dropped callback's captures may themselves use the executor. Release them only
  // after unlinking the ready node, marking the queue defunct and dropping both locks.
  auto droppedActions = state.actions.size();
  state.actions.clear();
  {
    // Releasing the final dispatcher or a fulfiller may destroy a promise's node.
    kj::AllowAsyncDestructorsScope scope;
    state.dispatcher = nullptr;
    for (auto& fulfiller: state.defunctFulfillers) {
      fulfiller->fulfill();
    }
    state.defunctFulfillers.clear();
  }
  if (droppedActions > 0) {
    LOG_PERIODICALLY(WARNING,
        "NOSENTRY IoContext dropped queued cross-context actions when destroyed", droppedActions);
  }
}

OwnedObjectList::OwnedObjectList(kj::Arc<ReverseIoOwnValidity> validity)
    : validity(kj::mv(validity)) {
  this->validity->bind(*this);
}

OwnedObjectList::~OwnedObjectList() noexcept(false) {
  // Always invalidate `validity` before draining nodes so ReverseIoOwn handles can never observe
  // a dangling OwnedObjectList even if ~IoContext() threw before reaching its own invalidation.
  validity->invalidate();

  // Read the current head after each destruction, preserving newest-first teardown without
  // relying on an iterator that a destructor might invalidate.
  KJ_DTOR_CALL(drainOwnedObjects(*this, [&]() { return list.empty() ? nullptr : &list.front(); }));
}

void OwnedObjectList::unlink(OwnedObject& object) {
  list.remove(object);
  delete &object;
}

void IoCrossContextExecutor::execute(jsg::Lock& js, kj::Function<void(jsg::Lock&)>&& func) {
  deleteQueue->scheduleAction(js, kj::mv(func), generation);
}

bool IoCrossContextExecutor::isCurrent() const {
  return deleteQueue->isCurrentIoContext();
}

bool IoCrossContextExecutor::tryExecute(kj::Function<void(jsg::Lock&)>&& func) const {
  return deleteQueue->tryScheduleAction(kj::mv(func), generation);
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
