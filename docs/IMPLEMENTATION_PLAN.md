# Container Orchestration Control Plane - Implementation Plan

**Author**: Senior Distributed Systems Architect
**Last Updated**: December 2024
**Estimated Duration**: 10 weeks (~400 hours)

---

## Executive Summary

This document outlines the implementation strategy for a Kubernetes-style container orchestration control plane. The system demonstrates core distributed systems patterns: declarative state management, watch-based event propagation, optimistic concurrency control, and leader election.

The implementation is structured in 8 phases, each building upon the previous to create a complete, testable system. The architecture mirrors production Kubernetes patterns while remaining accessible for learning and experimentation.

---

## Table of Contents

1. [Architecture Overview](#1-architecture-overview)
2. [Technology Decisions](#2-technology-decisions)
3. [Phase 0: ZIO Foundations](#3-phase-0-zio-foundations)
4. [Phase 1: In-Memory Control Plane Core](#4-phase-1-in-memory-control-plane-core)
5. [Phase 2: Simulated Node Runtime](#5-phase-2-simulated-node-runtime)
6. [Phase 3: etcd Integration](#6-phase-3-etcd-integration)
7. [Phase 4: gRPC API Server](#7-phase-4-grpc-api-server)
8. [Phase 5: Advanced Scheduler](#8-phase-5-advanced-scheduler)
9. [Phase 6: Leader Election and HA](#9-phase-6-leader-election-and-ha)
10. [Phase 7: CLI and Polish](#10-phase-7-cli-and-polish)
11. [Testing Strategy](#11-testing-strategy)
12. [Risk Assessment](#12-risk-assessment)

---

## 1. Architecture Overview

### 1.1 Core Reconciliation Pattern

The entire system revolves around a single pattern:

```
┌─────────┐      ┌─────────┐      ┌─────────┐      ┌─────────┐
│ Observe │ ───▶ │  Diff   │ ───▶ │   Act   │ ───▶ │ Observe │ ─▶...
│ current │      │ desired │      │ to fix  │      │ current │
│  state  │      │   vs    │      │  drift  │      │  state  │
└─────────┘      │ current │      └─────────┘      └─────────┘
                 └─────────┘
```

This pattern, known as "level-triggered reconciliation," is the foundation of Kubernetes' design. Controllers don't react to events directly; they react to the *current state* of the world and work to make it match the *desired state*.

### 1.2 Component Architecture

```
┌──────────────────────────────────────────────────────────────────────────────┐
│                              CONTROL PLANE                                    │
│                                                                              │
│  ┌────────────────────────────────────────────────────────────────────────┐  │
│  │                           API SERVER                                    │  │
│  │  ┌──────────────┐   ┌──────────────┐   ┌──────────────┐               │  │
│  │  │  Validation  │──▶│  Admission   │──▶│ Persistence  │               │  │
│  │  └──────────────┘   └──────────────┘   └──────────────┘               │  │
│  └────────────────────────────────┬───────────────────────────────────────┘  │
│                                   │                                          │
│                                   ▼                                          │
│                        ┌──────────────────┐                                  │
│                        │      etcd        │                                  │
│                        │ (Source of Truth)│                                  │
│                        └────────┬─────────┘                                  │
│                                 │ Watch Streams                              │
│           ┌─────────────────────┼─────────────────────┐                      │
│           ▼                     ▼                     ▼                      │
│  ┌─────────────────┐   ┌─────────────────┐   ┌─────────────────┐            │
│  │   Scheduler     │   │ Pod Controller  │   │ Node Controller │            │
│  │  (Leader-gated) │   │ (Leader-gated)  │   │ (Leader-gated)  │            │
│  └─────────────────┘   └─────────────────┘   └─────────────────┘            │
│                                                                              │
└──────────────────────────────────────────────────────────────────────────────┘
                                    │
                    ┌───────────────┼───────────────┐
                    ▼               ▼               ▼
            ┌─────────────┐ ┌─────────────┐ ┌─────────────┐
            │  Worker-1   │ │  Worker-2   │ │  Worker-N   │
            │ (Node Agent)│ │ (Node Agent)│ │ (Node Agent)│
            └─────────────┘ └─────────────┘ └─────────────┘
```

### 1.3 Data Flow: Pod Scheduling

```
1. User: orctl apply -f pod.yaml
                │
2. API Server: Validate ──▶ Mutate ──▶ Write to etcd
                                            │
3. etcd: Broadcast watch event              │
                │                           │
4. Scheduler: Receive event ◀───────────────┘
                │
5. Scheduler: Filter feasible nodes ──▶ Score nodes ──▶ Select best
                │
6. Scheduler: Patch pod with spec.nodeName = "worker-1"
                │
7. API Server: Update etcd with new resourceVersion
                │
8. Pod Controller: Receive event, see nodeName set
                │
9. Pod Controller: Instruct worker-1 to run containers
                │
10. Worker-1: Start containers, report status back
                │
11. API Server: Update pod status: phase=Running
```

---

## 2. Technology Decisions

### 2.1 Technology Stack

| Component | Choice | Rationale |
|-----------|--------|-----------|
| **Language** | Scala 3 | Strong typing, FP support, JVM ecosystem |
| **Effect System** | ZIO 2.x | Excellent streaming, resource management, testability |
| **RPC** | gRPC + ScalaPB | Type-safe, streaming support, industry standard |
| **Storage** | etcd 3.5.x | Kubernetes-compatible, linearizable, watch support |
| **Serialization** | Protobuf (wire), zio-json (config) | Efficient wire format, readable configs |
| **CLI** | decline | Pure FP, composable commands |
| **Testing** | zio-test + Testcontainers | Deterministic scheduling, real infrastructure |
| **Build** | sbt | Standard Scala build tool |

### 2.2 Key Design Decisions

**Why ZIO over Cats Effect?**
- ZIO's `Scope` model is more intuitive for resource lifecycle management
- Better built-in streaming primitives (`ZStream`, `Hub`)
- Excellent error handling with typed errors
- `TestClock` enables deterministic testing

**Why gRPC over REST?**
- Native streaming support for watch operations
- Strong typing via Protocol Buffers
- Efficient binary encoding
- Matches Kubernetes API server patterns

**Why etcd over alternatives?**
- Direct learning transfer to Kubernetes internals
- Linearizable consistency guarantees
- Built-in watch support with revision tracking
- Lease mechanism for leader election

### 2.3 Dependency Versions

```scala
// build.sbt
val scalaVersion = "3.3.1"
val zioVersion = "2.0.21"
val zioGrpcVersion = "0.6.0"
val zioJsonVersion = "0.6.2"
val etcdVersion = "0.8.0"  // jetcd
val declineVersion = "2.4.1"
val testcontainersVersion = "0.41.0"
```

---

## 3. Phase 0: ZIO Foundations

**Duration**: Week 1 (~40 hours)
**Objective**: Build intuition for ZIO patterns before domain complexity

### 3.1 Scope

This phase establishes fluency with ZIO concepts that will be used throughout the project:

1. **Effect composition and error handling**
2. **Concurrent primitives**: `Ref`, `Queue`, `Hub`, `Semaphore`
3. **Resource management**: `Scope`, `acquireRelease`
4. **Streaming**: `ZStream` for continuous data processing
5. **Testing**: `TestClock`, deterministic scheduling

### 3.2 Deliverables

#### 3.2.1 Pub/Sub with Ref + Hub

```scala
// exercises/src/main/scala/exercises/PubSub.scala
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

#### 3.2.2 Rate Limiter with Semaphore

```scala
// exercises/src/main/scala/exercises/RateLimiter.scala
package exercises

import zio._
import java.time.Instant

trait RateLimiter {
  def acquire[R, E, A](effect: ZIO[R, E, A]): ZIO[R, E, A]
}

object RateLimiter {
  def make(maxConcurrent: Int, maxPerSecond: Int): UIO[RateLimiter] =
    for {
      semaphore <- Semaphore.make(maxConcurrent)
      tokens    <- Ref.make(List.fill(maxPerSecond)(Instant.EPOCH))
    } yield new RateLimiter {
      def acquire[R, E, A](effect: ZIO[R, E, A]): ZIO[R, E, A] =
        semaphore.withPermit {
          for {
            now     <- Clock.instant
            _       <- waitForToken(now)
            _       <- recordToken(now)
            result  <- effect
          } yield result
        }

      private def waitForToken(now: Instant): UIO[Unit] =
        tokens.get.flatMap { ts =>
          val windowStart = now.minusSeconds(1)
          val inWindow = ts.count(_.isAfter(windowStart))
          if (inWindow < maxPerSecond) ZIO.unit
          else ZIO.sleep(1.second) *> waitForToken(now)
        }

      private def recordToken(now: Instant): UIO[Unit] =
        tokens.update { ts =>
          val windowStart = now.minusSeconds(1)
          (now :: ts.filter(_.isAfter(windowStart))).take(maxPerSecond)
        }
    }
}
```

#### 3.2.3 Supervised Fiber Pool

```scala
// exercises/src/main/scala/exercises/FiberPool.scala
package exercises

import zio._

trait FiberPool {
  def submit[A](task: UIO[A]): UIO[Fiber.Runtime[Nothing, A]]
  def activeCount: UIO[Int]
  def completedCount: UIO[Long]
}

object FiberPool {
  def make(workers: Int): ZIO[Scope, Nothing, FiberPool] =
    for {
      queue     <- Queue.unbounded[UIO[Any]]
      active    <- Ref.make(0)
      completed <- Ref.make(0L)
      _         <- ZIO.foreach(1 to workers)(id => worker(id, queue, active, completed).forkScoped)
    } yield new FiberPool {
      def submit[A](task: UIO[A]): UIO[Fiber.Runtime[Nothing, A]] =
        for {
          promise <- Promise.make[Nothing, A]
          wrapped = task.flatMap(promise.succeed).unit
          _       <- queue.offer(wrapped)
          fiber   <- promise.await.fork
        } yield fiber

      def activeCount: UIO[Int] = active.get
      def completedCount: UIO[Long] = completed.get
    }

  private def worker(
    id: Int,
    queue: Queue[UIO[Any]],
    active: Ref[Int],
    completed: Ref[Long]
  ): UIO[Nothing] =
    (for {
      task <- queue.take
      _    <- active.update(_ + 1)
      _    <- task.catchAllDefect(e => ZIO.logError(s"Worker $id caught defect: $e"))
      _    <- active.update(_ - 1)
      _    <- completed.update(_ + 1)
    } yield ()).forever
}
```

#### 3.2.4 Watch Simulation (Key Exercise)

```scala
// exercises/src/main/scala/exercises/WatchableStore.scala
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

object WatchableStore {
  final case class Entry[V](value: V, version: Long)

  def make[K, V]: UIO[WatchableStore[K, V]] =
    for {
      state     <- Ref.make(Map.empty[K, Entry[V]])
      version   <- Ref.make(0L)
      hub       <- Hub.unbounded[WatchEvent[K, V]]
      eventLog  <- Ref.make(Vector.empty[WatchEvent[K, V]])
    } yield new WatchableStore[K, V] {

      def get(key: K): UIO[Option[V]] =
        state.get.map(_.get(key).map(_.value))

      def put(key: K, value: V): UIO[WatchEvent[K, V]] =
        for {
          newVer <- version.updateAndGet(_ + 1)
          event  <- state.modify { current =>
            val event = current.get(key) match {
              case Some(_) => WatchEvent.Modified(key, value, newVer)
              case None    => WatchEvent.Added(key, value, newVer)
            }
            (event, current + (key -> Entry(value, newVer)))
          }
          _ <- eventLog.update(_ :+ event)
          _ <- hub.publish(event)
        } yield event

      def delete(key: K): UIO[Option[WatchEvent[K, V]]] =
        for {
          newVer <- version.updateAndGet(_ + 1)
          event  <- state.modify { current =>
            current.get(key) match {
              case Some(_) =>
                val event = WatchEvent.Deleted[K, V](key, newVer)
                (Some(event), current - key)
              case None =>
                (None, current)
            }
          }
          _ <- ZIO.foreachDiscard(event) { e =>
            eventLog.update(_ :+ e) *> hub.publish(e)
          }
        } yield event

      def list: UIO[Map[K, V]] =
        state.get.map(_.view.mapValues(_.value).toMap)

      def watch(fromVersion: Long): ZStream[Any, Nothing, WatchEvent[K, V]] = {
        // Replay missed events, then stream live events
        val replay = ZStream.fromZIO(eventLog.get).flatMap { log =>
          ZStream.fromIterable(log.filter {
            case WatchEvent.Added(_, _, v)    => v > fromVersion
            case WatchEvent.Modified(_, _, v) => v > fromVersion
            case WatchEvent.Deleted(_, v)     => v > fromVersion
          })
        }
        val live = ZStream.fromHub(hub)
        replay ++ live
      }
    }
}
```

### 3.3 Definition of Done

- [ ] All exercises compile and run
- [ ] Unit tests pass for each exercise
- [ ] Can explain fiber lifecycle and interruption
- [ ] Understand `Scope` vs `ZIO.scoped` vs `acquireRelease`
- [ ] `WatchableStore` correctly handles concurrent writers and multiple watchers

### 3.4 Key Concepts to Master

| Concept | Why It Matters |
|---------|----------------|
| `Ref[A]` | Thread-safe mutable state for controller work queues |
| `Hub[A]` | Fan-out pub/sub for watch event broadcasting |
| `Queue[A]` | Work queue between watch stream and reconciler |
| `Scope` | Resource lifecycle for long-running fibers |
| `ZStream` | Watch streams, event processing pipelines |
| `TestClock` | Deterministic timing in tests |

---

## 4. Phase 1: In-Memory Control Plane Core

**Duration**: Week 2 (~50 hours)
**Objective**: Build complete control loop with no external dependencies

### 4.1 Scope

Implement the core domain model and reconciliation framework:

1. **Resource model** with metadata, spec, status pattern
2. **ResourceStore** trait with CRUD and watch
3. **In-memory store** implementation
4. **Reconciler** framework with retry logic
5. **Controller** runtime that processes work queue
6. **Pod and Node** domain models
7. **Simple scheduler** for pod placement

### 4.2 Deliverables

#### 4.2.1 Core Resource Model

```scala
// orchestrator-core/src/main/scala/orchestrator/model/Resource.scala
package orchestrator.model

import java.time.Instant
import java.util.UUID

final case class TypeMeta(
  apiVersion: String,
  kind: String
)

final case class ObjectMeta(
  name: String,
  namespace: String = "default",
  uid: UUID = UUID.randomUUID(),
  resourceVersion: Long = 0,
  generation: Long = 1,
  creationTimestamp: Instant = Instant.now(),
  deletionTimestamp: Option[Instant] = None,
  labels: Map[String, String] = Map.empty,
  annotations: Map[String, String] = Map.empty,
  finalizers: List[String] = Nil,
  ownerReferences: List[OwnerReference] = Nil
)

final case class OwnerReference(
  apiVersion: String,
  kind: String,
  name: String,
  uid: UUID,
  controller: Boolean = false,
  blockOwnerDeletion: Boolean = false
)

final case class Resource[Spec, Status](
  typeMeta: TypeMeta,
  metadata: ObjectMeta,
  spec: Spec,
  status: Option[Status] = None
) {
  def key: ResourceKey = ResourceKey(typeMeta.kind, metadata.namespace, metadata.name)

  def withStatus(s: Status): Resource[Spec, Status] =
    copy(status = Some(s))

  def isBeingDeleted: Boolean =
    metadata.deletionTimestamp.isDefined

  def hasFinalizer(name: String): Boolean =
    metadata.finalizers.contains(name)

  def addFinalizer(name: String): Resource[Spec, Status] =
    if (hasFinalizer(name)) this
    else copy(metadata = metadata.copy(finalizers = metadata.finalizers :+ name))

  def removeFinalizer(name: String): Resource[Spec, Status] =
    copy(metadata = metadata.copy(finalizers = metadata.finalizers.filterNot(_ == name)))
}

final case class ResourceKey(kind: String, namespace: String, name: String) {
  override def toString: String = s"$kind/$namespace/$name"
}
```

#### 4.2.2 Watch Event Model

```scala
// orchestrator-core/src/main/scala/orchestrator/model/WatchEvent.scala
package orchestrator.model

sealed trait EventType
object EventType {
  case object Added extends EventType
  case object Modified extends EventType
  case object Deleted extends EventType
  case object Bookmark extends EventType
}

final case class WatchEvent[Spec, Status](
  eventType: EventType,
  resource: Resource[Spec, Status],
  previousResourceVersion: Option[Long] = None
)
```

#### 4.2.3 Store Error Model

```scala
// orchestrator-core/src/main/scala/orchestrator/store/StoreError.scala
package orchestrator.store

import orchestrator.model.ResourceKey

sealed trait StoreError extends Product with Serializable

object StoreError {
  final case class NotFound(key: ResourceKey) extends StoreError
  final case class AlreadyExists(key: ResourceKey) extends StoreError
  final case class Conflict(key: ResourceKey, expected: Long, actual: Long) extends StoreError
  final case class InvalidResource(message: String) extends StoreError
}
```

#### 4.2.4 ResourceStore Trait

```scala
// orchestrator-core/src/main/scala/orchestrator/store/ResourceStore.scala
package orchestrator.store

import zio._
import zio.stream._
import orchestrator.model._

trait ResourceStore[Spec, Status] {
  def create(resource: Resource[Spec, Status]): IO[StoreError, Resource[Spec, Status]]
  def get(key: ResourceKey): UIO[Option[Resource[Spec, Status]]]
  def update(resource: Resource[Spec, Status]): IO[StoreError, Resource[Spec, Status]]
  def updateStatus(key: ResourceKey, status: Status): IO[StoreError, Resource[Spec, Status]]
  def delete(key: ResourceKey): IO[StoreError, Option[Resource[Spec, Status]]]
  def list(namespace: Option[String] = None): UIO[List[Resource[Spec, Status]]]
  def watch(fromVersion: Long = 0): ZStream[Any, Nothing, WatchEvent[Spec, Status]]
}
```

#### 4.2.5 In-Memory Store Implementation

```scala
// orchestrator-core/src/main/scala/orchestrator/store/InMemoryStore.scala
package orchestrator.store

import zio._
import zio.stream._
import orchestrator.model._
import java.time.Instant

final case class InMemoryStore[Spec, Status] private (
  state: Ref[Map[ResourceKey, Resource[Spec, Status]]],
  version: Ref[Long],
  eventHub: Hub[WatchEvent[Spec, Status]],
  eventLog: Ref[Vector[WatchEvent[Spec, Status]]]
) extends ResourceStore[Spec, Status] {

  override def create(resource: Resource[Spec, Status]): IO[StoreError, Resource[Spec, Status]] =
    for {
      newVersion <- version.updateAndGet(_ + 1)
      stamped = resource.copy(
        metadata = resource.metadata.copy(
          resourceVersion = newVersion,
          creationTimestamp = Instant.now()
        )
      )
      result <- state.modify { current =>
        current.get(resource.key) match {
          case Some(_) => (Left(StoreError.AlreadyExists(resource.key)), current)
          case None    => (Right(stamped), current + (resource.key -> stamped))
        }
      }
      created <- ZIO.fromEither(result)
      event = WatchEvent(EventType.Added, created)
      _ <- eventLog.update(_ :+ event)
      _ <- eventHub.publish(event)
    } yield created

  override def get(key: ResourceKey): UIO[Option[Resource[Spec, Status]]] =
    state.get.map(_.get(key))

  override def update(resource: Resource[Spec, Status]): IO[StoreError, Resource[Spec, Status]] =
    for {
      newVersion <- version.updateAndGet(_ + 1)
      result <- state.modify { current =>
        current.get(resource.key) match {
          case None =>
            (Left(StoreError.NotFound(resource.key)), current)
          case Some(existing) if existing.metadata.resourceVersion != resource.metadata.resourceVersion =>
            (Left(StoreError.Conflict(
              resource.key,
              resource.metadata.resourceVersion,
              existing.metadata.resourceVersion
            )), current)
          case Some(existing) =>
            val updated = resource.copy(
              metadata = resource.metadata.copy(
                resourceVersion = newVersion,
                generation =
                  if (resource.spec != existing.spec) existing.metadata.generation + 1
                  else existing.metadata.generation
              )
            )
            (Right(updated), current + (resource.key -> updated))
        }
      }
      updated <- ZIO.fromEither(result)
      event = WatchEvent(EventType.Modified, updated)
      _ <- eventLog.update(_ :+ event)
      _ <- eventHub.publish(event)
    } yield updated

  override def updateStatus(key: ResourceKey, status: Status): IO[StoreError, Resource[Spec, Status]] =
    for {
      current <- get(key).someOrFail(StoreError.NotFound(key))
      updated <- update(current.withStatus(status))
    } yield updated

  override def delete(key: ResourceKey): IO[StoreError, Option[Resource[Spec, Status]]] =
    for {
      newVersion <- version.updateAndGet(_ + 1)
      result <- state.modify { current =>
        current.get(key) match {
          case None => (None, current)
          case Some(existing) =>
            val deleted = existing.copy(
              metadata = existing.metadata.copy(
                resourceVersion = newVersion,
                deletionTimestamp = Some(Instant.now())
              )
            )
            (Some(deleted), current - key)
        }
      }
      _ <- ZIO.foreachDiscard(result) { deleted =>
        val event = WatchEvent(EventType.Deleted, deleted)
        eventLog.update(_ :+ event) *> eventHub.publish(event)
      }
    } yield result

  override def list(namespace: Option[String]): UIO[List[Resource[Spec, Status]]] =
    state.get.map { current =>
      namespace match {
        case None     => current.values.toList
        case Some(ns) => current.values.filter(_.metadata.namespace == ns).toList
      }
    }

  override def watch(fromVersion: Long): ZStream[Any, Nothing, WatchEvent[Spec, Status]] = {
    val replay = ZStream.fromZIO(eventLog.get).flatMap { log =>
      ZStream.fromIterable(log.filter(_.resource.metadata.resourceVersion > fromVersion))
    }
    val live = ZStream.fromHub(eventHub)
    replay ++ live
  }
}

object InMemoryStore {
  def make[Spec, Status]: UIO[InMemoryStore[Spec, Status]] =
    for {
      state    <- Ref.make(Map.empty[ResourceKey, Resource[Spec, Status]])
      version  <- Ref.make(0L)
      hub      <- Hub.unbounded[WatchEvent[Spec, Status]]
      eventLog <- Ref.make(Vector.empty[WatchEvent[Spec, Status]])
    } yield InMemoryStore(state, version, hub, eventLog)
}
```

#### 4.2.6 Reconciler Framework

```scala
// orchestrator-core/src/main/scala/orchestrator/controller/Reconciler.scala
package orchestrator.controller

import zio._
import orchestrator.model.Resource
import scala.concurrent.duration._

sealed trait ReconcileResult
object ReconcileResult {
  case object Success extends ReconcileResult
  final case class Requeue(after: Duration) extends ReconcileResult
  final case class RequeueWithReason(reason: String, after: Duration) extends ReconcileResult
}

sealed trait ReconcileError
object ReconcileError {
  final case class Transient(message: String, cause: Option[Throwable] = None) extends ReconcileError
  final case class Permanent(message: String, cause: Option[Throwable] = None) extends ReconcileError
}

trait Reconciler[Spec, Status] {
  def reconcile(resource: Resource[Spec, Status]): ZIO[Any, ReconcileError, ReconcileResult]

  def finalize(resource: Resource[Spec, Status]): ZIO[Any, ReconcileError, Boolean] =
    ZIO.succeed(true)
}
```

#### 4.2.7 Controller Runtime

```scala
// orchestrator-core/src/main/scala/orchestrator/controller/Controller.scala
package orchestrator.controller

import zio._
import zio.stream._
import orchestrator.model._
import orchestrator.store._
import scala.concurrent.duration._

final case class ControllerConfig(
  name: String,
  workers: Int = 2,
  maxRetries: Int = 5,
  baseRetryDelay: Duration = 1.second,
  maxRetryDelay: Duration = 5.minutes
)

trait Controller {
  def start: ZIO[Scope, Nothing, Unit]
  def stop: UIO[Unit]
}

final case class ControllerImpl[Spec, Status](
  config: ControllerConfig,
  store: ResourceStore[Spec, Status],
  reconciler: Reconciler[Spec, Status],
  workQueue: Queue[ResourceKey],
  retryState: Ref[Map[ResourceKey, Int]],
  running: Ref[Boolean]
) extends Controller {

  private def worker(id: Int): ZIO[Any, Nothing, Unit] =
    workQueue.take.flatMap { key =>
      processOne(key)
        .catchAll(e => ZIO.logError(s"Worker $id failed on $key: $e"))
    }.repeatWhileZIO(_ => running.get)

  private def processOne(key: ResourceKey): ZIO[Any, Nothing, Unit] =
    store.get(key).flatMap {
      case None =>
        ZIO.logDebug(s"Resource $key no longer exists, skipping")
      case Some(resource) if resource.isBeingDeleted =>
        handleFinalization(resource)
      case Some(resource) =>
        handleReconciliation(resource)
    }

  private def handleReconciliation(resource: Resource[Spec, Status]): ZIO[Any, Nothing, Unit] =
    reconciler.reconcile(resource).foldZIO(
      error => handleError(resource.key, error),
      result => handleResult(resource.key, result)
    )

  private def handleFinalization(resource: Resource[Spec, Status]): ZIO[Any, Nothing, Unit] =
    reconciler.finalize(resource).foldZIO(
      error => handleError(resource.key, error),
      complete =>
        if (complete && resource.metadata.finalizers.isEmpty)
          store.delete(resource.key).ignore
        else if (complete)
          ZIO.logWarning(s"Finalize returned true but finalizers remain: ${resource.metadata.finalizers}")
        else
          requeueAfter(resource.key, 5.seconds)
    )

  private def handleResult(key: ResourceKey, result: ReconcileResult): ZIO[Any, Nothing, Unit] =
    result match {
      case ReconcileResult.Success =>
        retryState.update(_ - key) *> ZIO.logDebug(s"Successfully reconciled $key")
      case ReconcileResult.Requeue(after) =>
        requeueAfter(key, after)
      case ReconcileResult.RequeueWithReason(reason, after) =>
        ZIO.logInfo(s"Requeuing $key: $reason") *> requeueAfter(key, after)
    }

  private def handleError(key: ResourceKey, error: ReconcileError): ZIO[Any, Nothing, Unit] =
    error match {
      case ReconcileError.Permanent(msg, _) =>
        ZIO.logError(s"Permanent error for $key: $msg, will not retry")
      case ReconcileError.Transient(msg, _) =>
        retryState.get.map(_.getOrElse(key, 0)).flatMap { attempts =>
          if (attempts >= config.maxRetries)
            ZIO.logError(s"Max retries exceeded for $key: $msg")
          else {
            val delay = (config.baseRetryDelay * math.pow(2, attempts).toLong).min(config.maxRetryDelay)
            retryState.update(_ + (key -> (attempts + 1))) *>
              ZIO.logWarning(s"Transient error for $key (attempt ${attempts + 1}): $msg") *>
              requeueAfter(key, delay)
          }
        }
    }

  private def requeueAfter(key: ResourceKey, delay: Duration): ZIO[Any, Nothing, Unit] =
    (ZIO.sleep(zio.Duration.fromScala(delay)) *> workQueue.offer(key)).forkDaemon.unit

  private def watchAndEnqueue: ZIO[Scope, Nothing, Unit] =
    store.watch(0)
      .tap(event => ZIO.logDebug(s"Watch event: ${event.eventType} ${event.resource.key}"))
      .mapZIO(event => workQueue.offer(event.resource.key))
      .runDrain
      .forkScoped
      .unit

  override def start: ZIO[Scope, Nothing, Unit] =
    for {
      _ <- running.set(true)
      _ <- watchAndEnqueue
      _ <- ZIO.foreachDiscard(1 to config.workers)(id => worker(id).forkScoped)
      _ <- ZIO.logInfo(s"Controller ${config.name} started with ${config.workers} workers")
    } yield ()

  override def stop: UIO[Unit] =
    running.set(false) *> ZIO.logInfo(s"Controller ${config.name} stopped")
}

object Controller {
  def make[Spec, Status](
    config: ControllerConfig,
    store: ResourceStore[Spec, Status],
    reconciler: Reconciler[Spec, Status]
  ): UIO[Controller] =
    for {
      queue      <- Queue.unbounded[ResourceKey]
      retryState <- Ref.make(Map.empty[ResourceKey, Int])
      running    <- Ref.make(false)
    } yield ControllerImpl(config, store, reconciler, queue, retryState, running)
}
```

#### 4.2.8 Pod Domain Model

```scala
// orchestrator-core/src/main/scala/orchestrator/domain/Pod.scala
package orchestrator.domain

import orchestrator.model._
import java.time.Instant

final case class PodSpec(
  containers: List[ContainerSpec],
  nodeName: Option[String] = None,
  nodeSelector: Map[String, String] = Map.empty,
  restartPolicy: RestartPolicy = RestartPolicy.Always
)

final case class ContainerSpec(
  name: String,
  image: String,
  command: List[String] = Nil,
  args: List[String] = Nil,
  resources: ResourceRequirements = ResourceRequirements.default,
  ports: List[ContainerPort] = Nil
)

final case class ResourceRequirements(
  requests: ResourceList = ResourceList.zero,
  limits: ResourceList = ResourceList.zero
)

object ResourceRequirements {
  val default: ResourceRequirements = ResourceRequirements(
    requests = ResourceList(cpu = 100, memoryMb = 128),
    limits = ResourceList(cpu = 1000, memoryMb = 512)
  )
}

final case class ResourceList(cpu: Long, memoryMb: Long) {
  def +(other: ResourceList): ResourceList =
    ResourceList(cpu + other.cpu, memoryMb + other.memoryMb)

  def <=(other: ResourceList): Boolean =
    cpu <= other.cpu && memoryMb <= other.memoryMb
}

object ResourceList {
  val zero: ResourceList = ResourceList(0, 0)

  def sum(resources: Iterable[ResourceList]): ResourceList =
    resources.foldLeft(zero)(_ + _)
}

sealed trait RestartPolicy
object RestartPolicy {
  case object Always extends RestartPolicy
  case object OnFailure extends RestartPolicy
  case object Never extends RestartPolicy
}

final case class ContainerPort(containerPort: Int, protocol: String = "TCP")

final case class PodStatus(
  phase: PodPhase,
  hostIP: Option[String] = None,
  podIP: Option[String] = None,
  startTime: Option[Instant] = None,
  containerStatuses: List[ContainerStatus] = Nil,
  conditions: List[PodCondition] = Nil
)

sealed trait PodPhase
object PodPhase {
  case object Pending extends PodPhase
  case object Running extends PodPhase
  case object Succeeded extends PodPhase
  case object Failed extends PodPhase
  case object Unknown extends PodPhase
}

final case class ContainerStatus(
  name: String,
  ready: Boolean,
  restartCount: Int,
  state: ContainerState
)

sealed trait ContainerState
object ContainerState {
  case object Waiting extends ContainerState
  final case class Running(startedAt: Instant) extends ContainerState
  final case class Terminated(exitCode: Int, finishedAt: Instant) extends ContainerState
}

final case class PodCondition(
  conditionType: String,
  status: Boolean,
  lastTransitionTime: Instant,
  reason: Option[String] = None,
  message: Option[String] = None
)

type Pod = Resource[PodSpec, PodStatus]

object Pod {
  val typeMeta: TypeMeta = TypeMeta("orchestrator.io/v1", "Pod")

  def apply(name: String, namespace: String, spec: PodSpec): Pod =
    Resource(typeMeta, ObjectMeta(name, namespace), spec, None)
}
```

#### 4.2.9 Node Domain Model

```scala
// orchestrator-core/src/main/scala/orchestrator/domain/Node.scala
package orchestrator.domain

import orchestrator.model._
import java.time.Instant

final case class NodeSpec(
  podCIDR: Option[String] = None,
  taints: List[Taint] = Nil,
  unschedulable: Boolean = false
)

final case class Taint(key: String, value: String, effect: TaintEffect)

sealed trait TaintEffect
object TaintEffect {
  case object NoSchedule extends TaintEffect
  case object PreferNoSchedule extends TaintEffect
  case object NoExecute extends TaintEffect
}

final case class NodeStatus(
  capacity: ResourceList,
  allocatable: ResourceList,
  conditions: List[NodeCondition],
  addresses: List[NodeAddress],
  phase: NodePhase
)

sealed trait NodePhase
object NodePhase {
  case object Pending extends NodePhase
  case object Running extends NodePhase
  case object Terminated extends NodePhase
}

final case class NodeCondition(
  conditionType: NodeConditionType,
  status: Boolean,
  lastHeartbeatTime: Instant,
  lastTransitionTime: Instant,
  reason: String,
  message: String
)

sealed trait NodeConditionType
object NodeConditionType {
  case object Ready extends NodeConditionType
  case object MemoryPressure extends NodeConditionType
  case object DiskPressure extends NodeConditionType
  case object PIDPressure extends NodeConditionType
  case object NetworkUnavailable extends NodeConditionType
}

final case class NodeAddress(addressType: AddressType, address: String)

sealed trait AddressType
object AddressType {
  case object InternalIP extends AddressType
  case object ExternalIP extends AddressType
  case object Hostname extends AddressType
}

type Node = Resource[NodeSpec, NodeStatus]

object Node {
  val typeMeta: TypeMeta = TypeMeta("orchestrator.io/v1", "Node")

  def apply(name: String, capacity: ResourceList): Node =
    Resource(
      typeMeta,
      ObjectMeta(name, ""),
      NodeSpec(),
      Some(NodeStatus(
        capacity = capacity,
        allocatable = capacity,
        conditions = List(NodeCondition(
          NodeConditionType.Ready,
          status = true,
          lastHeartbeatTime = Instant.now(),
          lastTransitionTime = Instant.now(),
          reason = "KubeletReady",
          message = "kubelet is posting ready status"
        )),
        addresses = Nil,
        phase = NodePhase.Running
      ))
    )
}
```

### 4.3 Definition of Done

- [ ] All domain models compile with JSON codecs
- [ ] InMemoryStore passes unit tests for CRUD operations
- [ ] Watch streams correctly deliver events to multiple subscribers
- [ ] Controller processes work queue and calls reconciler
- [ ] Retry logic with exponential backoff works correctly
- [ ] Finalizer protocol correctly blocks deletion

---

## 5. Phase 2: Simulated Node Runtime

**Duration**: Week 3 (~40 hours)
**Objective**: Make the system execute workloads through simulated containers

### 5.1 Scope

1. **Node Agent** that "runs" containers as fibers
2. **Pod Controller** that assigns containers to nodes
3. **Container lifecycle** simulation with random failures
4. **Status reporting** back to the control plane
5. **Chaos testing** infrastructure

### 5.2 Key Components

- `NodeAgent`: Simulates container runtime on a node
- `ContainerHandle`: Represents a running container fiber
- `PodReconciler`: Ensures pod containers are running on assigned node
- `TestHarness`: Orchestrates chaos scenarios

### 5.3 Definition of Done

- [ ] Create pod -> scheduled -> containers "running" -> status Running
- [ ] Container crash detected and restarted
- [ ] Pod deletion stops all containers gracefully
- [ ] Multiple nodes with independent container sets
- [ ] Chaos test: node failure triggers pod rescheduling preparation

---

## 6. Phase 3: etcd Integration

**Duration**: Weeks 4-5 (~70 hours)
**Objective**: Replace in-memory store with etcd for persistent, distributed storage

### 6.1 Scope

1. **etcd client abstraction** with ZIO
2. **EtcdResourceStore** implementing ResourceStore trait
3. **Watch stream management** with compaction handling
4. **Transaction support** for optimistic concurrency
5. **Lease management** for TTL-based cleanup
6. **Docker Compose** setup for etcd
7. **Integration tests** with Testcontainers

### 6.2 Key Challenges

| Challenge | Mitigation |
|-----------|------------|
| MVCC revision model | Map etcd revision to resourceVersion carefully |
| Watch compaction | Detect compaction, re-list, resume from new revision |
| Lease renewal | Background fiber with keepalive stream |
| Connection failures | Exponential backoff with circuit breaker |

### 6.3 Definition of Done

- [ ] All Phase 1-2 tests pass with etcd backend
- [ ] Watch streams survive etcd restarts
- [ ] Optimistic concurrency prevents lost updates
- [ ] Compaction handling works correctly
- [ ] Docker Compose starts etcd reliably

---

## 7. Phase 4: gRPC API Server

**Duration**: Weeks 6-7 (~60 hours)
**Objective**: Expose control plane operations via gRPC

### 7.1 Scope

1. **Protocol Buffer definitions** for resources and operations
2. **gRPC service implementation** with zio-grpc
3. **Admission controller framework** for validation and mutation
4. **Streaming watch endpoint**
5. **Error handling** with proper gRPC status codes
6. **Server assembly** and configuration

### 7.2 Proto API Design

```protobuf
service ResourceService {
  rpc Create(CreateRequest) returns (CreateResponse);
  rpc Get(GetRequest) returns (GetResponse);
  rpc Update(UpdateRequest) returns (UpdateResponse);
  rpc UpdateStatus(UpdateStatusRequest) returns (UpdateStatusResponse);
  rpc Delete(DeleteRequest) returns (DeleteResponse);
  rpc List(ListRequest) returns (ListResponse);
  rpc Watch(WatchRequest) returns (stream WatchEvent);
}
```

### 7.3 Definition of Done

- [ ] grpcurl can perform all CRUD operations
- [ ] Watch stream emits events for mutations
- [ ] Admission rejects invalid resources
- [ ] Multiple concurrent watchers work correctly
- [ ] Error responses include helpful messages

---

## 8. Phase 5: Advanced Scheduler

**Duration**: Week 8 (~50 hours)
**Objective**: Implement production-quality scheduling algorithms

### 8.1 Scope

1. **Predicate framework** for node filtering
2. **Priority framework** for node scoring
3. **Built-in predicates**: NodeReady, PodFitsResources, NodeSelector, TaintToleration
4. **Built-in priorities**: LeastRequested, BalancedResourceAllocation, ImageLocality
5. **Scheduler configuration** for policy customization
6. **Scheduling metrics**

### 8.2 Scheduling Algorithm

```
1. Get unscheduled pod from watch stream
2. Fetch all nodes
3. Filter phase: Run predicates, eliminate infeasible nodes
4. Score phase: Run priorities on feasible nodes, compute weighted sum
5. Select phase: Pick highest-scoring node (random tiebreaker)
6. Bind phase: Patch pod with spec.nodeName
```

### 8.3 Definition of Done

- [ ] Configurable predicates and priorities
- [ ] Bin-packing demonstrably balances load
- [ ] Node selector and taints work correctly
- [ ] Scheduling metrics exposed

---

## 9. Phase 6: Leader Election and HA

**Duration**: Week 9 (~40 hours)
**Objective**: Enable highly available controller deployment

### 9.1 Scope

1. **Lease-based leader election** using etcd
2. **Leader-gated controller wrapper**
3. **Graceful leadership handoff**
4. **Split-brain prevention**
5. **Multi-instance testing**

### 9.2 Election Protocol

```
1. Create lease with TTL
2. Try atomic create of election key with lease
3. If succeed: become leader, start keepalive
4. If fail: watch key, wait for deletion
5. On key deletion: attempt to claim leadership
6. On lease loss: stop reconciliation, re-enter election
```

### 9.3 Definition of Done

- [ ] Three instances, only one active
- [ ] Leader failure triggers failover within TTL
- [ ] No split-brain in partition scenarios
- [ ] Graceful shutdown resigns leadership

---

## 10. Phase 7: CLI and Polish

**Duration**: Week 10 (~40 hours)
**Objective**: Production-ready command-line interface

### 10.1 Scope

1. **orctl** CLI with decline
2. **Commands**: get, create, apply, delete, describe, logs
3. **Output formats**: table, wide, yaml, json
4. **YAML parsing** for apply command
5. **Tab completion** (stretch goal)
6. **Demo script** for end-to-end validation

### 10.2 Example Commands

```bash
# List pods in default namespace
orctl get pods

# Get pod in wide format showing node
orctl get pods -o wide

# Apply resource from file
orctl apply -f pod.yaml

# Describe resource details
orctl describe pod/nginx

# Delete resource
orctl delete pod nginx
```

### 10.3 Definition of Done

- [ ] orctl apply -f works like kubectl
- [ ] orctl get pods -o wide shows node assignment
- [ ] orctl describe shows full resource details
- [ ] Demo script runs end-to-end successfully

---

## 11. Testing Strategy

### 11.1 Test Pyramid

| Layer | What | How | Coverage |
|-------|------|-----|----------|
| Unit | Pure functions, domain logic | zio-test assertions | 80%+ core |
| Integration | Store <-> etcd, gRPC client <-> server | Testcontainers | All happy paths |
| E2E | Full system behavior | Docker Compose + shell | Demo scenarios |
| Chaos | Failure modes, recovery | Fault injection | Key failure modes |

### 11.2 Key Test Scenarios

1. **Optimistic concurrency**: Concurrent updates conflict correctly
2. **Watch continuity**: Events not lost during reconnection
3. **Scheduling correctness**: No node overcommit
4. **Leader election**: Exactly one leader at any time
5. **Graceful shutdown**: No orphaned resources

---

## 12. Risk Assessment

### 12.1 High Risk Items

| Risk | Likelihood | Impact | Mitigation |
|------|------------|--------|------------|
| etcd operational complexity | High | High | Testcontainers, don't hand-roll client |
| gRPC streaming edge cases | Medium | High | Test reconnection, backpressure explicitly |
| ZIO learning curve | Medium | Medium | Phase 0 investment |
| Scope creep | High | Medium | Hard deadline per phase |

### 12.2 Explicit Non-Goals

These features are out of scope for initial implementation:

- Garbage collection (cascading delete, owner references)
- Horizontal Pod Autoscaler
- Network policies
- RBAC authorization
- Custom Resource Definitions
- Persistent volumes

---

## Appendix A: Project Structure

```
container-orchestration-control-plane/
├── build.sbt
├── project/
│   ├── build.properties
│   └── plugins.sbt
├── orchestrator-core/
│   └── src/
│       ├── main/scala/orchestrator/
│       │   ├── model/
│       │   ├── domain/
│       │   ├── store/
│       │   └── controller/
│       └── test/scala/orchestrator/
├── orchestrator-etcd/
│   └── src/
│       ├── main/scala/orchestrator/etcd/
│       └── test/scala/orchestrator/etcd/
├── orchestrator-api/
│   └── src/
│       ├── main/scala/orchestrator/api/
│       └── test/scala/orchestrator/api/
├── orchestrator-scheduler/
│   └── src/
│       ├── main/scala/orchestrator/scheduler/
│       └── test/scala/orchestrator/scheduler/
├── orchestrator-node/
│   └── src/
│       ├── main/scala/orchestrator/node/
│       └── test/scala/orchestrator/node/
├── orchestrator-cli/
│   └── src/main/scala/orchestrator/cli/
├── orchestrator-proto/
│   └── src/main/protobuf/
├── docker/
│   └── docker-compose.yml
├── examples/
│   ├── pod.yaml
│   └── node.yaml
└── docs/
    └── IMPLEMENTATION_PLAN.md
```

---

## Appendix B: Initial build.sbt

```scala
ThisBuild / scalaVersion := "3.3.1"
ThisBuild / organization := "io.orchestrator"
ThisBuild / version := "0.1.0-SNAPSHOT"

val zioVersion = "2.0.21"
val zioGrpcVersion = "0.6.0"
val zioJsonVersion = "0.6.2"

lazy val commonSettings = Seq(
  libraryDependencies ++= Seq(
    "dev.zio" %% "zio" % zioVersion,
    "dev.zio" %% "zio-streams" % zioVersion,
    "dev.zio" %% "zio-json" % zioJsonVersion,
    "dev.zio" %% "zio-test" % zioVersion % Test,
    "dev.zio" %% "zio-test-sbt" % zioVersion % Test,
    "dev.zio" %% "zio-test-magnolia" % zioVersion % Test
  ),
  testFrameworks += new TestFramework("zio.test.sbt.ZTestFramework")
)

lazy val root = (project in file("."))
  .aggregate(core, etcd, api, scheduler, node, cli, proto)
  .settings(
    name := "container-orchestration-control-plane"
  )

lazy val core = (project in file("orchestrator-core"))
  .settings(commonSettings)
  .settings(
    name := "orchestrator-core"
  )

lazy val etcd = (project in file("orchestrator-etcd"))
  .settings(commonSettings)
  .dependsOn(core)
  .settings(
    name := "orchestrator-etcd",
    libraryDependencies ++= Seq(
      "io.etcd" % "jetcd-core" % "0.8.0"
    )
  )

lazy val proto = (project in file("orchestrator-proto"))
  .enablePlugins(Fs2Grpc)
  .settings(
    name := "orchestrator-proto"
  )

lazy val api = (project in file("orchestrator-api"))
  .settings(commonSettings)
  .dependsOn(core, etcd, proto)
  .settings(
    name := "orchestrator-api"
  )

lazy val scheduler = (project in file("orchestrator-scheduler"))
  .settings(commonSettings)
  .dependsOn(core)
  .settings(
    name := "orchestrator-scheduler"
  )

lazy val node = (project in file("orchestrator-node"))
  .settings(commonSettings)
  .dependsOn(core)
  .settings(
    name := "orchestrator-node"
  )

lazy val cli = (project in file("orchestrator-cli"))
  .settings(commonSettings)
  .dependsOn(api)
  .settings(
    name := "orchestrator-cli",
    libraryDependencies ++= Seq(
      "com.monovore" %% "decline" % "2.4.1",
      "com.monovore" %% "decline-effect" % "2.4.1"
    )
  )
```
