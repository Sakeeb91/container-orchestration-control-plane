## Summary

Build the complete control loop with no external dependencies. This phase implements the core domain model and reconciliation framework that forms the foundation of the entire system. The in-memory implementation serves as both a learning tool and a test double for later phases.

**Estimated Duration**: Week 2 (~50 hours)

## System Context

```
orchestrator-core/
└── src/
    ├── main/scala/orchestrator/
    │   ├── model/
    │   │   ├── Resource.scala
    │   │   └── WatchEvent.scala
    │   ├── domain/
    │   │   ├── Pod.scala
    │   │   └── Node.scala
    │   ├── store/
    │   │   ├── StoreError.scala
    │   │   ├── ResourceStore.scala
    │   │   └── InMemoryStore.scala
    │   └── controller/
    │       ├── Reconciler.scala
    │       └── Controller.scala
    └── test/scala/orchestrator/
        ├── model/
        ├── store/
        └── controller/
```

## Architecture: Reconciliation Loop

```
┌─────────────────────────────────────────────────────────────────────────┐
│                         CONTROLLER RUNTIME                               │
│                                                                         │
│  ┌──────────────┐     ┌──────────────┐     ┌──────────────┐            │
│  │    Watch     │────▶│  Work Queue  │────▶│   Workers    │            │
│  │   Stream     │     │  (deduped)   │     │ (N parallel) │            │
│  └──────────────┘     └──────────────┘     └──────┬───────┘            │
│         ▲                                         │                     │
│         │                                         ▼                     │
│         │                                 ┌──────────────┐              │
│         │                                 │  Reconciler  │              │
│         │                                 │   .reconcile │              │
│         │                                 └──────┬───────┘              │
│         │                                        │                      │
│         │         ┌──────────────────────────────┤                      │
│         │         ▼                              ▼                      │
│         │  ┌─────────────┐              ┌─────────────┐                 │
│         │  │   Success   │              │   Requeue   │                 │
│         │  └─────────────┘              └─────────────┘                 │
│         │                                        │                      │
│         └────────────────────────────────────────┘                      │
└─────────────────────────────────────────────────────────────────────────┘
```

## Proposed Solution

### 1. Core Resource Model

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

final case class Resource[Spec, Status](
  typeMeta: TypeMeta,
  metadata: ObjectMeta,
  spec: Spec,
  status: Option[Status] = None
) {
  def key: ResourceKey = ResourceKey(typeMeta.kind, metadata.namespace, metadata.name)
  def isBeingDeleted: Boolean = metadata.deletionTimestamp.isDefined
  def hasFinalizer(name: String): Boolean = metadata.finalizers.contains(name)

  def addFinalizer(name: String): Resource[Spec, Status] =
    if (hasFinalizer(name)) this
    else copy(metadata = metadata.copy(finalizers = metadata.finalizers :+ name))

  def removeFinalizer(name: String): Resource[Spec, Status] =
    copy(metadata = metadata.copy(finalizers = metadata.finalizers.filterNot(_ == name)))
}
```

### 2. ResourceStore Trait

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

### 3. Reconciler Framework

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
  def finalize(resource: Resource[Spec, Status]): ZIO[Any, ReconcileError, Boolean] = ZIO.succeed(true)
}
```

### 4. Controller Runtime (Critical Component)

```scala
// orchestrator-core/src/main/scala/orchestrator/controller/Controller.scala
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

  private def handleError(key: ResourceKey, error: ReconcileError): ZIO[Any, Nothing, Unit] =
    error match {
      case ReconcileError.Permanent(msg, _) =>
        ZIO.logError(s"Permanent error for $key: $msg, will not retry")
      case ReconcileError.Transient(msg, _) =>
        retryState.get.map(_.getOrElse(key, 0)).flatMap { attempts =>
          if (attempts >= config.maxRetries)
            ZIO.logError(s"Max retries exceeded for $key: $msg")
          else {
            val delay = (config.baseRetryDelay * math.pow(2, attempts).toLong)
              .min(config.maxRetryDelay)
            retryState.update(_ + (key -> (attempts + 1))) *>
              requeueAfter(key, delay)
          }
        }
    }
}
```

### 5. Pod Domain Model

```scala
// orchestrator-core/src/main/scala/orchestrator/domain/Pod.scala
final case class PodSpec(
  containers: List[ContainerSpec],
  nodeName: Option[String] = None,
  nodeSelector: Map[String, String] = Map.empty,
  restartPolicy: RestartPolicy = RestartPolicy.Always
)

final case class ContainerSpec(
  name: String,
  image: String,
  resources: ResourceRequirements = ResourceRequirements.default,
  ports: List[ContainerPort] = Nil
)

final case class ResourceList(cpu: Long, memoryMb: Long) {
  def +(other: ResourceList): ResourceList =
    ResourceList(cpu + other.cpu, memoryMb + other.memoryMb)
}

object ResourceList {
  val zero: ResourceList = ResourceList(0, 0)
}
```

## Implementation Checklist

### Core Model
- [ ] Implement `TypeMeta`, `ObjectMeta`, `OwnerReference`
- [ ] Implement `Resource[Spec, Status]` with finalizer helpers
- [ ] Implement `ResourceKey` for unique identification
- [ ] Implement `WatchEvent` with event types
- [ ] Add zio-json codecs for all models

### Store Layer
- [ ] Define `StoreError` ADT (NotFound, AlreadyExists, Conflict, InvalidResource)
- [ ] Define `ResourceStore` trait with full API
- [ ] Implement `InMemoryStore` with optimistic concurrency
- [ ] Implement watch with event replay

### Controller Layer
- [ ] Implement `ReconcileResult` and `ReconcileError` ADTs
- [ ] Define `Reconciler` trait
- [ ] Implement `Controller` runtime with:
  - [ ] Watch stream → work queue pipeline
  - [ ] Parallel worker pool
  - [ ] Exponential backoff retry
  - [ ] Finalizer protocol

### Domain Models
- [ ] Implement `Pod` with spec and status
- [ ] Implement `Node` with spec and status
- [ ] Implement `ResourceList` with monoid operations

### Testing
- [ ] Unit test resource model (finalizer operations, key generation)
- [ ] Unit test InMemoryStore CRUD
- [ ] Unit test optimistic concurrency conflict detection
- [ ] Unit test watch event ordering
- [ ] Integration test controller lifecycle

## Files to Modify

| File | Lines | Action | Description |
|------|-------|--------|-------------|
| `build.sbt` | - | Modify | Add orchestrator-core subproject |
| `orchestrator-core/src/main/scala/orchestrator/model/Resource.scala` | - | Create | Core resource model |
| `orchestrator-core/src/main/scala/orchestrator/model/WatchEvent.scala` | - | Create | Watch event types |
| `orchestrator-core/src/main/scala/orchestrator/store/StoreError.scala` | - | Create | Store error ADT |
| `orchestrator-core/src/main/scala/orchestrator/store/ResourceStore.scala` | - | Create | Store trait |
| `orchestrator-core/src/main/scala/orchestrator/store/InMemoryStore.scala` | - | Create | In-memory implementation |
| `orchestrator-core/src/main/scala/orchestrator/controller/Reconciler.scala` | - | Create | Reconciler framework |
| `orchestrator-core/src/main/scala/orchestrator/controller/Controller.scala` | - | Create | Controller runtime |
| `orchestrator-core/src/main/scala/orchestrator/domain/Pod.scala` | - | Create | Pod domain model |
| `orchestrator-core/src/main/scala/orchestrator/domain/Node.scala` | - | Create | Node domain model |

## Risk Assessment

| Risk | Impact | Mitigation |
|------|--------|------------|
| Watch semantics incorrect (missed events) | 🔴 High | Test list-then-watch pattern thoroughly |
| Optimistic concurrency bugs | 🔴 High | Property-based tests for conflict detection |
| Finalizer protocol deadlock | 🟡 Medium | Clear state machine, test all paths |
| Work queue unbounded growth | 🟡 Medium | Add key deduplication in queue |

## Definition of Done

- [ ] Create 3 nodes with different capacities
- [ ] Create 10 pods with varying resource requirements
- [ ] All resources stored correctly with proper resourceVersions
- [ ] Watch streams deliver all events to subscribers
- [ ] Optimistic concurrency rejects stale updates
- [ ] Controller calls reconciler for each resource change
- [ ] All unit tests pass
