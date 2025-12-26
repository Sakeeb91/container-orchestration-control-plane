## Summary

Make the system execute workloads through simulated containers. This phase introduces the Node Agent that "runs" containers as fibers, the Pod Controller that manages container lifecycle, and chaos testing infrastructure for failure mode validation.

**Estimated Duration**: Week 3 (~40 hours)

## System Context

```
orchestrator-node/
└── src/
    ├── main/scala/orchestrator/node/
    │   ├── NodeAgent.scala
    │   ├── ContainerHandle.scala
    │   └── SimulatedNodeAgent.scala
    └── test/scala/orchestrator/node/

orchestrator-core/
└── src/main/scala/orchestrator/
    ├── controller/
    │   └── PodReconciler.scala
    └── scheduler/
        ├── Scheduler.scala
        └── SimpleScheduler.scala
```

## Architecture: Node Agent

```
┌─────────────────────────────────────────────────────────────────────────┐
│                           NODE AGENT                                     │
│                                                                         │
│  ┌──────────────────────────────────────────────────────────────────┐  │
│  │                     Container Runtime (Simulated)                  │  │
│  │                                                                    │  │
│  │   ┌─────────────┐  ┌─────────────┐  ┌─────────────┐              │  │
│  │   │ Container A │  │ Container B │  │ Container C │              │  │
│  │   │   (Fiber)   │  │   (Fiber)   │  │   (Fiber)   │              │  │
│  │   └─────────────┘  └─────────────┘  └─────────────┘              │  │
│  │         │                │                │                       │  │
│  │         ▼                ▼                ▼                       │  │
│  │   ┌──────────────────────────────────────────────────────────┐   │  │
│  │   │              Container Status Registry                    │   │  │
│  │   │                 Ref[Map[Id, ContainerHandle]]            │   │  │
│  │   └──────────────────────────────────────────────────────────┘   │  │
│  └──────────────────────────────────────────────────────────────────┘  │
│                                  │                                      │
│                                  ▼                                      │
│  ┌──────────────────────────────────────────────────────────────────┐  │
│  │                    Node Status Reporter                           │  │
│  │           Aggregates container states, reports to API            │  │
│  └──────────────────────────────────────────────────────────────────┘  │
└─────────────────────────────────────────────────────────────────────────┘
```

## Proposed Solution

### 1. Node Agent Trait

```scala
// orchestrator-node/src/main/scala/orchestrator/node/NodeAgent.scala
package orchestrator.node

import zio._
import orchestrator.domain._

trait NodeAgent {
  def runContainer(pod: Pod, container: ContainerSpec): ZIO[Scope, NodeError, ContainerHandle]
  def stopContainer(handle: ContainerHandle): UIO[Unit]
  def getNodeStatus: UIO[NodeStatus]
  def listContainers: UIO[List[ContainerHandle]]
}

sealed trait NodeError
object NodeError {
  final case class ResourceExhausted(message: String) extends NodeError
  final case class ImagePullFailed(image: String, cause: Throwable) extends NodeError
  final case class ContainerStartFailed(container: String, cause: Throwable) extends NodeError
}
```

### 2. Container Handle

```scala
// orchestrator-node/src/main/scala/orchestrator/node/ContainerHandle.scala
package orchestrator.node

import zio._
import orchestrator.model.ResourceKey
import orchestrator.domain.ContainerState
import java.util.UUID

final case class ContainerHandle(
  id: String,
  pod: ResourceKey,
  containerName: String,
  status: Ref[ContainerState],
  fiber: Fiber.Runtime[Nothing, Unit]
) {
  def isRunning: UIO[Boolean] =
    status.get.map {
      case ContainerState.Running(_) => true
      case _ => false
    }
}
```

### 3. Simulated Node Agent

```scala
// orchestrator-node/src/main/scala/orchestrator/node/SimulatedNodeAgent.scala
package orchestrator.node

import zio._
import orchestrator.domain._
import orchestrator.model.ResourceKey
import java.time.Instant
import java.util.UUID

final case class SimulatedNodeAgent(
  nodeName: String,
  capacity: ResourceList,
  containers: Ref[Map[String, ContainerHandle]],
  random: Random
) extends NodeAgent {

  override def runContainer(
    pod: Pod,
    container: ContainerSpec
  ): ZIO[Scope, NodeError, ContainerHandle] =
    for {
      id     <- ZIO.succeed(s"${pod.metadata.name}-${container.name}-${UUID.randomUUID().toString.take(8)}")
      status <- Ref.make[ContainerState](ContainerState.Waiting)
      fiber  <- simulateContainer(id, container, status).forkScoped
      handle = ContainerHandle(id, pod.key, container.name, status, fiber)
      _      <- containers.update(_ + (id -> handle))
      _      <- status.set(ContainerState.Running(Instant.now()))
      _      <- ZIO.logInfo(s"Container $id started on $nodeName: ${container.image}")
    } yield handle

  private def simulateContainer(
    id: String,
    spec: ContainerSpec,
    status: Ref[ContainerState]
  ): ZIO[Any, Nothing, Unit] =
    for {
      // Simulate random failures (5% chance)
      failureDelay <- random.nextIntBounded(300).map(_.seconds)
      shouldFail   <- random.nextIntBounded(100).map(_ < 5)
      _ <- if (shouldFail) {
        ZIO.sleep(failureDelay) *>
          status.set(ContainerState.Terminated(exitCode = 1, Instant.now())) *>
          ZIO.logWarning(s"Container $id crashed!")
      } else {
        ZIO.never  // Run forever until stopped
      }
    } yield ()

  override def stopContainer(handle: ContainerHandle): UIO[Unit] =
    for {
      _ <- handle.fiber.interrupt
      _ <- handle.status.set(ContainerState.Terminated(exitCode = 0, Instant.now()))
      _ <- containers.update(_ - handle.id)
      _ <- ZIO.logInfo(s"Container ${handle.id} stopped on $nodeName")
    } yield ()

  override def getNodeStatus: UIO[NodeStatus] =
    for {
      running <- containers.get
      used = ResourceList.sum(
        running.values.map(_ => ResourceList(cpu = 100, memoryMb = 128))
      )
    } yield NodeStatus(
      capacity = capacity,
      allocatable = ResourceList(
        capacity.cpu - used.cpu,
        capacity.memoryMb - used.memoryMb
      ),
      conditions = List(NodeCondition(
        NodeConditionType.Ready,
        status = true,
        lastHeartbeatTime = Instant.now(),
        lastTransitionTime = Instant.now(),
        reason = "SimulatedNodeReady",
        message = s"Running ${running.size} containers"
      )),
      addresses = List(NodeAddress(
        AddressType.InternalIP,
        s"10.0.0.${math.abs(nodeName.hashCode) % 256}"
      )),
      phase = NodePhase.Running
    )

  override def listContainers: UIO[List[ContainerHandle]] =
    containers.get.map(_.values.toList)
}

object SimulatedNodeAgent {
  def make(nodeName: String, capacity: ResourceList): UIO[SimulatedNodeAgent] =
    for {
      containers <- Ref.make(Map.empty[String, ContainerHandle])
      random     <- ZIO.random
    } yield SimulatedNodeAgent(nodeName, capacity, containers, random)
}
```

### 4. Pod Reconciler

```scala
// orchestrator-core/src/main/scala/orchestrator/controller/PodReconciler.scala
package orchestrator.controller

import zio._
import orchestrator.model._
import orchestrator.domain._
import orchestrator.store._
import orchestrator.node._

final case class PodReconciler(
  podStore: ResourceStore[PodSpec, PodStatus],
  nodeAgents: Map[String, NodeAgent],
  containerHandles: Ref[Map[ResourceKey, List[ContainerHandle]]]
) extends Reconciler[PodSpec, PodStatus] {

  override def reconcile(pod: Pod): ZIO[Any, ReconcileError, ReconcileResult] =
    pod.spec.nodeName match {
      case None =>
        // Not scheduled yet - scheduler's responsibility
        ZIO.succeed(ReconcileResult.Success)
      case Some(nodeName) =>
        nodeAgents.get(nodeName) match {
          case None =>
            ZIO.fail(ReconcileError.Transient(s"Node $nodeName not found"))
          case Some(agent) =>
            reconcilePodOnNode(pod, agent)
        }
    }

  private def reconcilePodOnNode(
    pod: Pod,
    agent: NodeAgent
  ): ZIO[Any, ReconcileError, ReconcileResult] =
    for {
      handles <- containerHandles.get.map(_.getOrElse(pod.key, Nil))
      runningNames = handles.map(_.containerName).toSet
      desiredNames = pod.spec.containers.map(_.name).toSet

      // Start missing containers
      toStart = pod.spec.containers.filterNot(c => runningNames.contains(c.name))
      newHandles <- ZIO.foreach(toStart) { container =>
        ZIO.scoped(agent.runContainer(pod, container))
          .mapError(e => ReconcileError.Transient(s"Failed to start ${container.name}: $e"))
      }
      _ <- containerHandles.update(m => m + (pod.key -> (handles ++ newHandles)))

      // Update pod status
      allHandles <- containerHandles.get.map(_.getOrElse(pod.key, Nil))
      statuses <- ZIO.foreach(allHandles) { h =>
        h.status.get.map(s => ContainerStatus(h.containerName, s.isRunning, 0, s))
      }
      newStatus = computePodStatus(pod, statuses)
      _ <- podStore.updateStatus(pod.key, newStatus)
        .mapError(e => ReconcileError.Transient(s"Failed to update status: $e"))
    } yield ReconcileResult.Requeue(10.seconds)

  override def finalize(pod: Pod): ZIO[Any, ReconcileError, Boolean] =
    for {
      handles <- containerHandles.get.map(_.getOrElse(pod.key, Nil))
      agent = pod.spec.nodeName.flatMap(nodeAgents.get)
      _ <- ZIO.foreachDiscard(handles)(h =>
        agent.fold(ZIO.unit)(_.stopContainer(h))
      )
      _ <- containerHandles.update(_ - pod.key)
    } yield true

  private def computePodStatus(pod: Pod, statuses: List[ContainerStatus]): PodStatus = {
    val phase =
      if (statuses.isEmpty) PodPhase.Pending
      else if (statuses.forall(_.ready)) PodPhase.Running
      else if (statuses.exists(_.state.isInstanceOf[ContainerState.Terminated])) PodPhase.Failed
      else PodPhase.Pending

    PodStatus(
      phase = phase,
      hostIP = Some("10.0.0.1"),
      podIP = Some(s"10.244.${pod.metadata.name.hashCode % 256}.1"),
      startTime = Some(java.time.Instant.now()),
      containerStatuses = statuses
    )
  }
}
```

### 5. Simple Scheduler

```scala
// orchestrator-core/src/main/scala/orchestrator/scheduler/SimpleScheduler.scala
package orchestrator.scheduler

import zio._
import orchestrator.domain._
import orchestrator.store._

trait Scheduler {
  def schedule(pod: Pod, nodes: List[Node]): UIO[Option[String]]
}

final case class SimpleScheduler(
  podStore: ResourceStore[PodSpec, PodStatus]
) extends Scheduler {

  override def schedule(pod: Pod, nodes: List[Node]): UIO[Option[String]] =
    for {
      feasible <- filterFeasible(pod, nodes)
      scores   <- scoreFeasible(pod, feasible)
      selected = scores.sortBy(-_._2).headOption.map(_._1.metadata.name)
      _ <- ZIO.logInfo(s"Scheduling ${pod.key}: feasible=${feasible.map(_.metadata.name)}, selected=$selected")
    } yield selected

  private def filterFeasible(pod: Pod, nodes: List[Node]): UIO[List[Node]] =
    ZIO.succeed {
      nodes.filter { node =>
        val status = node.status.getOrElse(return ZIO.succeed(Nil))
        val isReady = status.conditions.exists(c =>
          c.conditionType == NodeConditionType.Ready && c.status
        )
        val isSchedulable = !node.spec.unschedulable
        val matchesSelector = pod.spec.nodeSelector.forall { case (k, v) =>
          node.metadata.labels.get(k).contains(v)
        }
        isReady && isSchedulable && matchesSelector
      }
    }

  private def scoreFeasible(pod: Pod, nodes: List[Node]): UIO[List[(Node, Double)]] =
    for {
      allPods <- podStore.list(None)
    } yield nodes.map { node =>
      val podsOnNode = allPods.count(_.spec.nodeName.contains(node.metadata.name))
      val score = 100.0 / (podsOnNode + 1)  // Spread pods across nodes
      (node, score)
    }
}
```

## Implementation Checklist

### Node Agent
- [ ] Define `NodeAgent` trait with container lifecycle methods
- [ ] Define `ContainerHandle` for tracking running containers
- [ ] Implement `SimulatedNodeAgent` with fiber-based containers
- [ ] Add random failure injection for chaos testing
- [ ] Implement status reporting

### Pod Reconciler
- [ ] Implement `PodReconciler` that ensures containers run
- [ ] Handle container startup failures
- [ ] Update pod status based on container states
- [ ] Implement finalization (stop containers on delete)

### Scheduler
- [ ] Implement `Scheduler` trait
- [ ] Implement `SimpleScheduler` with basic spreading
- [ ] Implement `SchedulerReconciler` to bind pods to nodes

### Testing
- [ ] Test container lifecycle (start, stop, crash)
- [ ] Test pod status updates
- [ ] Test scheduling across multiple nodes
- [ ] Test graceful deletion with running containers
- [ ] Chaos test: simulate node failure

## Files to Modify

| File | Lines | Action | Description |
|------|-------|--------|-------------|
| `build.sbt` | - | Modify | Add orchestrator-node subproject |
| `orchestrator-node/src/main/scala/orchestrator/node/NodeAgent.scala` | - | Create | Node agent trait |
| `orchestrator-node/src/main/scala/orchestrator/node/ContainerHandle.scala` | - | Create | Container handle model |
| `orchestrator-node/src/main/scala/orchestrator/node/SimulatedNodeAgent.scala` | - | Create | Simulated implementation |
| `orchestrator-core/src/main/scala/orchestrator/controller/PodReconciler.scala` | - | Create | Pod reconciler |
| `orchestrator-core/src/main/scala/orchestrator/scheduler/Scheduler.scala` | - | Create | Scheduler trait |
| `orchestrator-core/src/main/scala/orchestrator/scheduler/SimpleScheduler.scala` | - | Create | Simple scheduler |

## Risk Assessment

| Risk | Impact | Mitigation |
|------|--------|------------|
| Scope management for container fibers | 🔴 High | Use `ZIO.scoped` and test cleanup |
| Status synchronization race conditions | 🟡 Medium | Use `Ref.modify` for atomic updates |
| Container crash detection | 🟡 Medium | Poll status periodically in reconciler |

## Definition of Done

- [ ] Create pod -> scheduled -> containers "running" -> status Running
- [ ] Container crash is detected and restarted (based on restart policy)
- [ ] Pod deletion stops all containers gracefully
- [ ] Multiple nodes operate independently
- [ ] Chaos: container failures trigger correct status updates
