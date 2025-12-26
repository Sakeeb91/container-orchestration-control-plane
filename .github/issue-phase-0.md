## Summary

Build foundational fluency with ZIO patterns before introducing domain complexity. This phase establishes core competencies in effect composition, concurrency primitives, resource management, and streaming that will be used throughout the entire project.

**Estimated Duration**: Week 1 (~40 hours)

## System Context

```
exercises/
└── src/
    ├── main/scala/exercises/
    │   ├── PubSub.scala
    │   ├── RateLimiter.scala
    │   ├── FiberPool.scala
    │   └── WatchableStore.scala
    └── test/scala/exercises/
        ├── PubSubSpec.scala
        ├── RateLimiterSpec.scala
        ├── FiberPoolSpec.scala
        └── WatchableStoreSpec.scala
```

## Learning Objectives

| Concept | Why It Matters for This Project |
|---------|--------------------------------|
| `Ref[A]` | Thread-safe mutable state for controller work queues |
| `Hub[A]` | Fan-out pub/sub for watch event broadcasting |
| `Queue[A]` | Work queue between watch stream and reconciler |
| `Scope` | Resource lifecycle for long-running controller fibers |
| `ZStream` | Watch streams, event processing pipelines |
| `TestClock` | Deterministic timing in tests |

## Proposed Solution

### Exercise 1: Pub/Sub with Ref + Hub

Build a simple pub/sub system that tracks subscriber count:

```scala
package exercises

import zio._
import zio.stream._

trait PubSub[A] {
  def publish(message: A): UIO[Unit]
  def subscribe: ZStream[Any, Nothing, A]
  def subscriberCount: UIO[Int]
}

object PubSub {
  def make[A]: UIO[PubSub[A]] =
    for {
      hub   <- Hub.unbounded[A]
      count <- Ref.make(0)
    } yield new PubSub[A] {
      def publish(message: A): UIO[Unit] =
        hub.publish(message).unit

      def subscribe: ZStream[Any, Nothing, A] =
        ZStream.unwrapScoped {
          for {
            _      <- count.update(_ + 1)
            _      <- ZIO.addFinalizer(count.update(_ - 1))
            stream <- ZIO.succeed(ZStream.fromHub(hub))
          } yield stream
        }

      def subscriberCount: UIO[Int] = count.get
    }
}
```

### Exercise 2: Watch Simulation (Critical Path)

This exercise directly maps to how ResourceStore.watch will work:

```scala
package exercises

import zio._
import zio.stream._

sealed trait WatchEvent[K, V]
object WatchEvent {
  case class Added[K, V](key: K, value: V, version: Long) extends WatchEvent[K, V]
  case class Modified[K, V](key: K, value: V, version: Long) extends WatchEvent[K, V]
  case class Deleted[K, V](key: K, version: Long) extends WatchEvent[K, V]
}

trait WatchableStore[K, V] {
  def get(key: K): UIO[Option[V]]
  def put(key: K, value: V): UIO[WatchEvent[K, V]]
  def delete(key: K): UIO[Option[WatchEvent[K, V]]]
  def list: UIO[Map[K, V]]
  def watch(fromVersion: Long = 0): ZStream[Any, Nothing, WatchEvent[K, V]]
}
```

**Key Implementation Points:**
- Use `Ref[Map[K, Entry[V]]]` for state storage
- Use `Hub[WatchEvent[K, V]]` for live event broadcast
- Use `Ref[Vector[WatchEvent[K, V]]]` for event log (replay on new watchers)
- Watch must replay missed events, then switch to live stream

## Implementation Checklist

### Setup
- [ ] Create `exercises/` subproject in build.sbt
- [ ] Add ZIO dependencies
- [ ] Configure zio-test framework

### Exercise Implementation
- [ ] Implement `PubSub` with subscriber tracking
- [ ] Implement `RateLimiter` with `Semaphore` + token bucket
- [ ] Implement `FiberPool` with supervised workers
- [ ] Implement `WatchableStore` with replay semantics

### Testing
- [ ] Test `PubSub` subscriber count accuracy
- [ ] Test `RateLimiter` rate limiting behavior
- [ ] Test `FiberPool` worker restart on failure
- [ ] Test `WatchableStore` event ordering and replay
- [ ] Test concurrent writers to `WatchableStore`

### Understanding Verification
- [ ] Can explain fiber lifecycle and interruption
- [ ] Understand `Scope` vs `ZIO.scoped` vs `acquireRelease`
- [ ] Can trace through watch stream lifecycle

## Files to Modify

| File | Lines | Action | Description |
|------|-------|--------|-------------|
| `build.sbt` | - | Create | Add exercises subproject |
| `exercises/src/main/scala/exercises/PubSub.scala` | - | Create | Pub/sub implementation |
| `exercises/src/main/scala/exercises/RateLimiter.scala` | - | Create | Rate limiter implementation |
| `exercises/src/main/scala/exercises/FiberPool.scala` | - | Create | Fiber pool implementation |
| `exercises/src/main/scala/exercises/WatchableStore.scala` | - | Create | Watchable store implementation |

## Risk Assessment

| Risk | Impact | Mitigation |
|------|--------|------------|
| Unfamiliar with ZIO concurrency primitives | 🟡 Medium | Work through ZIO documentation, focus on understanding before coding |
| Incorrect watch replay logic | 🟡 Medium | Write property-based tests for event ordering |
| Resource leaks in scoped operations | 🔴 High | Always pair acquire with finalizer, test cleanup paths |

## Definition of Done

- [ ] All exercises compile and pass tests
- [ ] Can explain what `ZIO.scoped` does vs manual `acquireRelease`
- [ ] WatchableStore correctly handles concurrent writers
- [ ] Multiple watchers receive events independently
- [ ] Event replay works correctly for late-joining watchers
