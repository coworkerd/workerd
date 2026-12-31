#pragma once

#include <kj/async.h>
#include <kj/common.h>
#include <kj/function.h>
#include <kj/list.h>
#include <kj/mutex.h>
#include <kj/refcount.h>
#include <kj/vector.h>

#include <typeinfo>

namespace workerd {
namespace jsg {
class Lock;
}

class IoContext;
class ThreadContext;
class CrossContextDispatcher;

// Tracks whether objects owned by an IoContext can still be accessed outside it, through
// ReverseIoOwn or IoOwn::tryGetWithoutCurrentContext().
class ReverseIoOwnValidity final: public kj::AtomicRefcounted {
 public:
  bool isValid() const {
    return valid;
  }

  void checkValid() const;

 private:
  void invalidate() const {
    valid = false;
  }

  // ReverseIoOwn instances may outlive their IoContext, but only on its thread.
  mutable bool valid = true;

  friend class IoContext;
};

template <typename T>
class IoOwn;
template <typename T>
class IoPtr;
template <typename T>
class ReverseIoOwn;

template <typename T>
struct RemoveIoOwn_ {
  using Type = T;
  static constexpr bool is = false;
};
template <typename T>
struct RemoveIoOwn_<IoOwn<T>> {
  using Type = T;
  static constexpr bool is = true;
};

template <typename T>
constexpr bool isIoOwn() {
  return RemoveIoOwn_<T>::is;
}
template <typename T>
using RemoveIoOwn = RemoveIoOwn_<T>::Type;

struct OwnedObject {
  kj::Maybe<kj::Own<OwnedObject>> next;
  kj::Maybe<kj::Own<OwnedObject>>* prev;
};

template <typename T>
struct SpecificOwnedObject: public OwnedObject {
  SpecificOwnedObject(kj::Own<T> ptr): ptr(kj::mv(ptr)) {}
  kj::Own<T> ptr;
};

class OwnedObjectList {
 public:
  OwnedObjectList() = default;
  KJ_DISALLOW_COPY_AND_MOVE(OwnedObjectList);
  ~OwnedObjectList() noexcept(false);

  void link(kj::Own<OwnedObject> object);
  static void unlink(OwnedObject& object);

 private:
  kj::Maybe<kj::Own<OwnedObject>> head;
};

// Object which receives possibly-cross-thread deletions of owned objects.
class DeleteQueue: public kj::AtomicRefcounted {
 public:
  void scheduleDeletion(OwnedObject* object) const;

  // Schedules the given action to run in the IoContext that owns this queue like one of its
  // events: on its thread, under the isolate lock, an actor's input lock and the current
  // IncomingRequest, whose limits it counts toward.
  //
  // An action queued while there is no request (an actor between events), or whose run loses its
  // request while waiting for a lock, waits for the next one. A stateless context gets no next
  // request, so its actions wait until it is destroyed. An actor's onHibernate event drops the
  // actions queued before it (see Worker::Actor::runOnHibernate()).
  //
  // Only the isolate's memory limit bounds the queue, and only through what the actions keep
  // alive on its heap, so coalesce actions holding just a weak reference, and count native copies
  // of JS data as external memory.
  //
  // If the context is destroyed first, the action is dropped; if it already was, a cross-request
  // promise resolution warning is logged to the current context, if any.
  void scheduleAction(jsg::Lock& js, kj::Function<void(jsg::Lock&)>&& action) const;

  // Like scheduleAction(), but for callers where a destroyed target context is an expected,
  // benign outcome: returns true if the action was queued, or false — dropping the action
  // silently — if the owning IoContext has already been destroyed.
  bool tryScheduleAction(kj::Function<void(jsg::Lock&)>&& action) const;

  // True if the IoContext that owns this queue is the calling thread's current IoContext.
  bool isCurrentIoContext() const;

  // True if the IoContext that owns this queue has been destroyed, meaning scheduled actions
  // and deletions are dropped. Useful for reclaiming registrations that target this queue.
  bool isDefunct() const;

  // Resolves once the IoContext that owns this queue has been destroyed, or right away if it
  // already has been. Callable from any thread; the promise belongs to the calling thread.
  kj::Promise<void> whenDefunct() const;

  // The number of actions queued. For tests.
  size_t getQueuedActionCountForTest() const;

  // True if objects owned by this queue's IoContext may be accessed without that IoContext being
  // current: no other IoContext is current, and the owning one has not begun to be destroyed.
  // Must be called on the owning IoContext's thread.
  bool canAccessWithoutCurrentContext() const;

 private:
  struct State {
    State(IoContext& owner, ThreadContext& thread);
    KJ_DISALLOW_COPY_AND_MOVE(State);

    // Only the owning thread may follow owner. A producer holds the queue lock until it
    // finishes notifying the dispatcher. DeleteQueuePtr unlinks this state under the same
    // lock before destroying it, even when the executor survives the entire thread.
    IoContext& owner;
    // Only the owner adds or drops references. Producers borrow it under the queue lock.
    kj::Rc<CrossContextDispatcher> dispatcher;
    kj::ListLink<State> readyLink;  // Protected by the dispatcher's lock.

    // IoOwns dropped off-context. The owner drains this list on reentry. At teardown
    // the OwnedObjectList has already destroyed every object, so discard the pointers.
    kj::Vector<OwnedObject*> queue;
    // Actions that some other IoContext has requested be executed in this IoContext.
    // See scheduleAction() for when they run.
    //
    // In particular, these actions are used to implement cross-context promise resolution.
    kj::Vector<kj::Function<void(jsg::Lock&)>> actions;
    // Fulfilled when the owning IoContext is destroyed. See whenDefunct().
    kj::Vector<kj::Own<kj::CrossThreadPromiseFulfiller<void>>> defunctFulfillers;
    static constexpr size_t MIN_PRUNE_DEFUNCT_FULFILLERS_AT = 16;
    // Size of defunctFulfillers at which whenDefunct() next drops the fulfillers whose promises
    // have been canceled, so that a long-lived context doesn't accumulate them.
    size_t pruneDefunctFulfillersAt = MIN_PRUNE_DEFUNCT_FULFILLERS_AT;
  };

 public:
  explicit DeleteQueue(State& state);

  // Invalidated by the owning IoContext's destructor before it destroys any owned objects, so
  // unlike `crossThreadDeleteQueue` it is accurate while those objects are being destroyed.
  kj::Arc<ReverseIoOwnValidity> reverseIoOwnValidity;

  // Implements the corresponding methods of IoContext and ActorContext.
  template <typename T>
  IoOwn<T> addObject(kj::Own<T> obj, OwnedObjectList& ownedObjects) const;

  template <typename T>
  ReverseIoOwn<T> addObjectReverse(kj::Own<T> obj, OwnedObjectList& ownedObjects) const;

  static void checkFarGet(const DeleteQueue& deleteQueue, const std::type_info& type);

 private:
  // IoOwns and executors can outlive the context. They retain only a handle to the queue.
  // Borrow the state only while holding this lock. DeleteQueuePtr clears the reference
  // under the same lock before releasing the context's storage.
  kj::MutexGuarded<kj::Maybe<State&>> crossThreadDeleteQueue;

  template <typename T>
  SpecificOwnedObject<T>* addObjectImpl(kj::Own<T> obj, OwnedObjectList& ownedObjects) const;

  // Moves the queued actions out of the queue, so they can run without its lock held.
  kj::Array<kj::Function<void(jsg::Lock&)>> takeActions() const;

  // True if any actions are queued.
  bool hasQueuedActions() const;

  // Identifies the owning IoContext's thread.
  kj::Own<const kj::Executor> ownerExecutor;

  friend class IoContext;
  friend class CrossContextDispatcher;
  friend class DeleteQueuePtr;
};

// Object which can push actions into a specific DeleteQueue then signal its
// owning IoContext to wake up to process the queue. This is a bit of a hack of
// the DeleteQueue concept that allows us to use the same queue for more than
// just deletions.
class IoCrossContextExecutor {
 public:
  IoCrossContextExecutor(kj::Arc<DeleteQueue> deleteQueue): deleteQueue(kj::mv(deleteQueue)) {}

  // Schedules the specified action to run in the target IoContext. See
  // DeleteQueue::scheduleAction() for when it runs.
  void execute(jsg::Lock& js, kj::Function<void(jsg::Lock&)>&& action);

  // True if the IoContext this executor targets is the calling thread's current IoContext —
  // i.e. the caller could run the work synchronously instead of deferring through
  // tryExecute().
  bool isCurrent() const;

  // Like execute(), but for callers where a destroyed target context is an expected, benign
  // outcome: returns true if the action was queued, or false — dropping the action silently —
  // if the target IoContext has already been destroyed.
  bool tryExecute(kj::Function<void(jsg::Lock&)>&& action) const;

  // True if the target IoContext has been destroyed, i.e. tryExecute() would drop the action.
  bool isTargetDestroyed() const;

  // Resolves once the target IoContext has been destroyed. See DeleteQueue::whenDefunct().
  kj::Promise<void> whenTargetDestroyed() const;

  // The number of actions queued for the target IoContext. For tests.
  size_t getQueuedActionCountForTest() const;

 private:
  friend class IoContext;
  friend class DeleteQueue;

  kj::Arc<DeleteQueue> deleteQueue;
};

template <typename T>
inline SpecificOwnedObject<T>* DeleteQueue::addObjectImpl(
    kj::Own<T> obj, OwnedObjectList& ownedObjects) const {
  // HACK: We need an Own<OwnedObject>, but we actually need to allocate it as the subclass
  //   SpecificOwnedObject<T>. OwnedObject is not polymorphic, which means kj::Own will refuse
  //   to upcast kj::Own<SpecificOwnedObject<T>> to kj::Own<OwnedObject> since it can't guarantee
  //   the disposers are compatible. However, since we're only using single inheritance here, the
  //   disposers *are* compatible (the numeric value of pointers to SpecificOwnedObject<T> and
  //   its parent OwnedObject are equal). So, instead of forcing OwnedObject to be polymorphic
  //   (which would have forced a bunch of useless vtables and vtable pointers)... I'm manually
  //   constructing the kj::Own<> using a disposer that I know is compatible.
  // TODO(cleanup): Can KJ be made to support this use case?
  kj::Own<OwnedObject> ownedObject(new SpecificOwnedObject<T>(kj::mv(obj)),
      kj::_::HeapDisposer<SpecificOwnedObject<T>>::instance);

  auto result = static_cast<SpecificOwnedObject<T>*>(ownedObject.get());
  ownedObjects.link(kj::mv(ownedObject));
  return result;
}

template <typename T>
inline IoOwn<T> DeleteQueue::addObject(kj::Own<T> obj, OwnedObjectList& ownedObjects) const {
  return IoOwn<T>(addRefToThis(), addObjectImpl(kj::mv(obj), ownedObjects));
}

template <typename T>
inline ReverseIoOwn<T> DeleteQueue::addObjectReverse(
    kj::Own<T> obj, OwnedObjectList& ownedObjects) const {
  return ReverseIoOwn<T>(reverseIoOwnValidity.addRef(), addObjectImpl(kj::mv(obj), ownedObjects));
}

// The IoContext owns the live queue. Its tasks and owned objects must be destroyed
// before we disconnect the handles that might survive the context on other threads.
class DeleteQueuePtr {
 private:
  // The ready list links directly to this state. Its address must stay fixed.
  DeleteQueue::State state;

 public:
  DeleteQueuePtr(IoContext& owner, ThreadContext& thread);
  KJ_DISALLOW_COPY_AND_MOVE(DeleteQueuePtr);
  ~DeleteQueuePtr() noexcept(false);
  const kj::Arc<DeleteQueue> queue;
};

// Owned pointer held by a V8 heap object, pointing to a KJ event loop object. Cannot be
// dereferenced unless the isolate is executing on the appropriate event loop thread.
template <typename T>
class IoOwn {

 public:
  IoOwn(IoOwn&& other) noexcept;
  IoOwn(decltype(nullptr)): item(nullptr) {}
  ~IoOwn() noexcept(false);
  KJ_DISALLOW_COPY(IoOwn);

  T* operator->();
  T& operator*() {
    return *operator->();
  }
  // Returns the object if this IoOwn belongs to the current IoContext, or kj::none otherwise (for
  // example, when it was created by a different request). A non-throwing alternative to
  // operator->() for callers that have something else to fall back to.
  kj::Maybe<T&> tryGet();
  // Like tryGet(), but also returns the object when no IoContext is current, for code on the
  // owning IoContext's thread that runs outside it. Returns kj::none if this IoOwn is null, if
  // some other IoContext is current, or once the owning IoContext has begun to be destroyed.
  // Throws if called from any other thread.
  kj::Maybe<T&> tryGetWithoutCurrentContext();
  operator kj::Own<T>() &&;
  IoOwn& operator=(IoOwn&& other);
  IoOwn& operator=(decltype(nullptr));

  // Releases this object from the IoOwn, but instead of deleting it, attaches it to the
  // IoContext (or ActorContext) such that it won't be destroyed until that context is torn
  // down.
  //
  // This may need to be used in cases where an application could directly observe the destruction
  // of this object. If that's the case, then the object cannot be destroyed during GC, as this
  // would let the application observe GC, which might enable side channels. So, the destructor
  // of the owning object must manually call `deferGcToContext()` to pass all such objects away
  // to their respective contexts.
  //
  // Since this is expected to be called during GC, it is safe to call from a thread other than
  // the one that owns the IoContext.
  void deferGcToContext() &&;

 private:
  friend class IoContext;
  friend class DeleteQueue;

  kj::Arc<DeleteQueue> deleteQueue;
  SpecificOwnedObject<T>* item;

  IoOwn(kj::Arc<DeleteQueue> deleteQueue, SpecificOwnedObject<T>* item)
      : deleteQueue(kj::mv(deleteQueue)),
        item(item) {}
};

// Reference held by a V8 heap object, pointing to a KJ event loop object. Cannot be
// dereferenced unless the isolate is executing on the appropriate event loop thread.
template <typename T>
class IoPtr {
 public:
  IoPtr(const IoPtr& other): deleteQueue(other.deleteQueue.addRef()), ptr(other.ptr) {}
  IoPtr(IoPtr&& other) = default;

  T* operator->();
  T& operator*() {
    return *operator->();
  }
  IoPtr& operator=(decltype(nullptr));

 private:
  friend class IoContext;
  friend class DeleteQueue;

  kj::Arc<DeleteQueue> deleteQueue;
  T* ptr;

  IoPtr(kj::Arc<DeleteQueue> deleteQueue, T* ptr): deleteQueue(kj::mv(deleteQueue)), ptr(ptr) {}
};

// Owned pointer held by a KJ I/O object living in the same thread as an IoContext. The underlying
// object is destroyed when the ReverseIoOwn is dropped OR when the IoContext is destroyed,
// whichever comes first. Accessing the ReverseIoOwn after the IoContext is destroyed will throw.
//
// Use this when you have a KJ I/O object that could outlive an IoContext, but wants to hold onto
// some information that itself should not outlive the IoContext. In particular, if a KJ I/O object
// wants to hold JS handles (`jsg::JsRef`), this is normally safe as long as the handles do not
// outlive the isolate they point into. But if the holder could outlive the IoContext, then it
// could also outlive the isolate. In that case, the handles should be wrapped in an object held
// using `ReverseIoOwn`.
template <typename T>
class ReverseIoOwn {
 public:
  ReverseIoOwn(ReverseIoOwn&& other) noexcept;
  ReverseIoOwn(decltype(nullptr)): validity(nullptr), item(nullptr) {}
  ~ReverseIoOwn() noexcept(false);
  KJ_DISALLOW_COPY(ReverseIoOwn);

  T* operator->();
  T& operator*() {
    return *operator->();
  }
  operator kj::Own<T>() &&;
  ReverseIoOwn& operator=(ReverseIoOwn&& other);
  ReverseIoOwn& operator=(decltype(nullptr));

  // Try to get the underlying object if safe to dereference.
  // Returns kj::none if the IoContext has been destroyed or if this is null.
  // This is a safe alternative to operator->() that won't throw or crash.
  kj::Maybe<T&> tryGet() {
    if (item != nullptr && validity != nullptr && validity->isValid()) {
      return *item->ptr.get();
    }
    return kj::none;
  }

 private:
  friend class IoContext;
  friend class DeleteQueue;

  kj::Arc<ReverseIoOwnValidity> validity;
  SpecificOwnedObject<T>* item;

  ReverseIoOwn(kj::Arc<ReverseIoOwnValidity> validity, SpecificOwnedObject<T>* item)
      : validity(kj::mv(validity)),
        item(item) {}
};

template <typename T>
IoOwn<T>::IoOwn(IoOwn&& other) noexcept: deleteQueue(kj::mv(other.deleteQueue)),
                                         item(other.item) {
  other.item = nullptr;
}

template <typename T>
IoOwn<T>::~IoOwn() noexcept(false) {
  if (item != nullptr) {
    deleteQueue->scheduleDeletion(item);
  }
}

template <typename T>
IoOwn<T>& IoOwn<T>::operator=(IoOwn<T>&& other) {
  if (item != nullptr) {
    deleteQueue->scheduleDeletion(item);
  }
  deleteQueue = kj::mv(other.deleteQueue);
  item = other.item;
  other.item = nullptr;
  return *this;
}

template <typename T>
IoOwn<T>& IoOwn<T>::operator=(decltype(nullptr)) {
  if (item != nullptr) {
    deleteQueue->scheduleDeletion(item);
  }
  deleteQueue = nullptr;
  item = nullptr;
  return *this;
}

template <typename T>
void IoOwn<T>::deferGcToContext() && {
  // Turns out, if we simply *don't* enqueue the item for deletion, we get the behavior we want.
  // So we can just null out the pointers here...
  item = nullptr;
  deleteQueue = nullptr;
}

template <typename T>
IoPtr<T>& IoPtr<T>::operator=(decltype(nullptr)) {
  deleteQueue = nullptr;
  ptr = nullptr;
  return *this;
}

template <typename T>
inline T* IoOwn<T>::operator->() {
  DeleteQueue::checkFarGet(*deleteQueue, typeid(T));
  return item->ptr;
}

template <typename T>
inline kj::Maybe<T&> IoOwn<T>::tryGet() {
  if (item != nullptr && deleteQueue->isCurrentIoContext()) {
    return *item->ptr;
  }
  return kj::none;
}

template <typename T>
inline kj::Maybe<T&> IoOwn<T>::tryGetWithoutCurrentContext() {
  if (item != nullptr && deleteQueue->canAccessWithoutCurrentContext()) {
    return *item->ptr;
  }
  return kj::none;
}

template <typename T>
inline IoOwn<T>::operator kj::Own<T>() && {
  DeleteQueue::checkFarGet(*deleteQueue, typeid(T));
  auto result = kj::mv(item->ptr);
  OwnedObjectList::unlink(*item);
  item = nullptr;
  deleteQueue = nullptr;  // not needed anymore, might as well drop the refcount
  return result;
}

template <typename T>
inline T* IoPtr<T>::operator->() {
  DeleteQueue::checkFarGet(*deleteQueue, typeid(T));
  return ptr;
}

template <typename T>
ReverseIoOwn<T>::ReverseIoOwn(ReverseIoOwn&& other) noexcept
    : validity(kj::mv(other.validity)),
      item(other.item) {
  other.item = nullptr;
}

template <typename T>
ReverseIoOwn<T>::~ReverseIoOwn() noexcept(false) {
  if (item != nullptr && validity->isValid()) {
    OwnedObjectList::unlink(*item);
  }
}

template <typename T>
ReverseIoOwn<T>& ReverseIoOwn<T>::operator=(ReverseIoOwn<T>&& other) {
  if (item != nullptr && validity->isValid()) {
    OwnedObjectList::unlink(*item);
  }
  validity = kj::mv(other.validity);
  item = other.item;
  other.item = nullptr;
  return *this;
}

template <typename T>
ReverseIoOwn<T>& ReverseIoOwn<T>::operator=(decltype(nullptr)) {
  if (item != nullptr && validity->isValid()) {
    OwnedObjectList::unlink(*item);
  }
  validity = nullptr;
  item = nullptr;
  return *this;
}

template <typename T>
inline T* ReverseIoOwn<T>::operator->() {
  validity->checkValid();
  return item->ptr;
}

template <typename T>
inline ReverseIoOwn<T>::operator kj::Own<T>() && {
  validity->checkValid();
  auto result = kj::mv(item->ptr);
  OwnedObjectList::unlink(*item);
  item = nullptr;
  validity = nullptr;  // not needed anymore, might as well drop the refcount
  return result;
}

}  // namespace workerd
