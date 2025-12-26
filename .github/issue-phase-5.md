## Summary

Implement production-quality scheduling algorithms with pluggable predicates and priorities. This phase introduces sophisticated bin-packing, node filtering, and scoring mechanisms that enable efficient pod placement across the cluster.

**Estimated Duration**: Week 8 (~50 hours)

## System Context

```
orchestrator-scheduler/
└── src/
    ├── main/scala/orchestrator/scheduler/
    │   ├── Scheduler.scala
    │   ├── SchedulerConfig.scala
    │   ├── Predicate.scala
    │   ├── Priority.scala
    │   ├── predicates/
    │   │   ├── NodeReady.scala
    │   │   ├── PodFitsResources.scala
    │   │   ├── NodeSelector.scala
    │   │   └── TaintToleration.scala
    │   ├── priorities/
    │   │   ├── LeastRequested.scala
    │   │   ├── BalancedResourceAllocation.scala
    │   │   └── ImageLocality.scala
    │   └── AdvancedScheduler.scala
    └── test/scala/orchestrator/scheduler/
```

## Architecture: Scheduling Pipeline

```
┌─────────────────────────────────────────────────────────────────────────┐
│                        SCHEDULING PIPELINE                               │
│                                                                         │
│   Unscheduled Pod                                                       │
│         │                                                               │
│         ▼                                                               │
│   ┌─────────────────────────────────────────────────────────────────┐  │
│   │                    FILTER PHASE                                  │  │
│   │                                                                   │  │
│   │   All Nodes ──▶ Predicates ──▶ Feasible Nodes                   │  │
│   │                                                                   │  │
│   │   ┌────────────┐ ┌────────────┐ ┌────────────┐ ┌────────────┐   │  │
│   │   │ NodeReady  │ │PodFitsRes  │ │NodeSelector│ │TaintToler  │   │  │
│   │   └────────────┘ └────────────┘ └────────────┘ └────────────┘   │  │
│   └─────────────────────────────────────────────────────────────────┘  │
│         │                                                               │
│         ▼                                                               │
│   ┌─────────────────────────────────────────────────────────────────┐  │
│   │                    SCORE PHASE                                   │  │
│   │                                                                   │  │
│   │   Feasible Nodes ──▶ Priorities ──▶ Scored Nodes                │  │
│   │                                                                   │  │
│   │   ┌────────────┐ ┌────────────┐ ┌────────────┐                  │  │
│   │   │LeastReq    │ │BalancedRes │ │ImageLocal  │                  │  │
│   │   │ weight=1   │ │ weight=1   │ │ weight=1   │                  │  │
│   │   └────────────┘ └────────────┘ └────────────┘                  │  │
│   └─────────────────────────────────────────────────────────────────┘  │
│         │                                                               │
│         ▼                                                               │
│   ┌─────────────────────────────────────────────────────────────────┐  │
│   │                    SELECT PHASE                                  │  │
│   │                                                                   │  │
│   │   Scored Nodes ──▶ Sort by Score ──▶ Best Node (random tie)     │  │
│   └─────────────────────────────────────────────────────────────────┘  │
│         │                                                               │
│         ▼                                                               │
│   ┌─────────────────────────────────────────────────────────────────┐  │
│   │                    BIND PHASE                                    │  │
│   │                                                                   │  │
│   │   Patch pod: spec.nodeName = selectedNode                        │  │
│   └─────────────────────────────────────────────────────────────────┘  │
└─────────────────────────────────────────────────────────────────────────┘
```

## Proposed Solution

### 1. Predicate Framework

```scala
// orchestrator-scheduler/src/main/scala/orchestrator/scheduler/Predicate.scala
package orchestrator.scheduler

import zio._
import orchestrator.domain._

sealed trait PredicateResult
object PredicateResult {
  case object Fit extends PredicateResult
  final case class Unfit(reason: String) extends PredicateResult
}

trait Predicate {
  def name: String
  def filter(pod: Pod, node: Node, state: SchedulerState): UIO[PredicateResult]
}

final case class SchedulerState(
  pods: List[Pod],
  nodes: List[Node],
  nodeAllocations: Map[String, ResourceList]
)
```

### 2. Built-in Predicates

```scala
// orchestrator-scheduler/src/main/scala/orchestrator/scheduler/predicates/NodeReady.scala
package orchestrator.scheduler.predicates

import zio._
import orchestrator.scheduler._
import orchestrator.domain._

object NodeReady extends Predicate {
  val name = "NodeReady"

  def filter(pod: Pod, node: Node, state: SchedulerState): UIO[PredicateResult] =
    ZIO.succeed {
      val ready = node.status.exists(_.conditions.exists(c =>
        c.conditionType == NodeConditionType.Ready && c.status
      ))
      if (ready) PredicateResult.Fit
      else PredicateResult.Unfit("node not ready")
    }
}

// orchestrator-scheduler/src/main/scala/orchestrator/scheduler/predicates/PodFitsResources.scala
object PodFitsResources extends Predicate {
  val name = "PodFitsResources"

  def filter(pod: Pod, node: Node, state: SchedulerState): UIO[PredicateResult] =
    ZIO.succeed {
      val requested = ResourceList.sum(pod.spec.containers.map(_.resources.requests))
      val allocated = state.nodeAllocations.getOrElse(node.metadata.name, ResourceList.zero)
      val allocatable = node.status.map(_.allocatable).getOrElse(ResourceList.zero)

      val available = ResourceList(
        cpu = allocatable.cpu - allocated.cpu,
        memoryMb = allocatable.memoryMb - allocated.memoryMb
      )

      if (requested <= available)
        PredicateResult.Fit
      else
        PredicateResult.Unfit(s"insufficient resources: need $requested, have $available")
    }
}

// orchestrator-scheduler/src/main/scala/orchestrator/scheduler/predicates/NodeSelector.scala
object NodeSelector extends Predicate {
  val name = "NodeSelector"

  def filter(pod: Pod, node: Node, state: SchedulerState): UIO[PredicateResult] =
    ZIO.succeed {
      val matches = pod.spec.nodeSelector.forall { case (k, v) =>
        node.metadata.labels.get(k).contains(v)
      }
      if (matches) PredicateResult.Fit
      else PredicateResult.Unfit("node selector mismatch")
    }
}

// orchestrator-scheduler/src/main/scala/orchestrator/scheduler/predicates/TaintToleration.scala
object TaintToleration extends Predicate {
  val name = "TaintToleration"

  def filter(pod: Pod, node: Node, state: SchedulerState): UIO[PredicateResult] =
    ZIO.succeed {
      val untolerated = node.spec.taints.filterNot { taint =>
        pod.spec.tolerations.exists(_.tolerates(taint))
      }

      if (untolerated.isEmpty) PredicateResult.Fit
      else PredicateResult.Unfit(s"node has untolerated taints: ${untolerated.map(_.key)}")
    }
}
```

### 3. Priority Framework

```scala
// orchestrator-scheduler/src/main/scala/orchestrator/scheduler/Priority.scala
package orchestrator.scheduler

import zio._
import orchestrator.domain._

trait Priority {
  def name: String
  def weight: Int
  def score(pod: Pod, node: Node, state: SchedulerState): UIO[Int]  // 0-100
}
```

### 4. Built-in Priorities

```scala
// orchestrator-scheduler/src/main/scala/orchestrator/scheduler/priorities/LeastRequested.scala
package orchestrator.scheduler.priorities

import zio._
import orchestrator.scheduler._
import orchestrator.domain._

object LeastRequested extends Priority {
  val name = "LeastRequested"
  val weight = 1

  def score(pod: Pod, node: Node, state: SchedulerState): UIO[Int] =
    ZIO.succeed {
      val allocated = state.nodeAllocations.getOrElse(node.metadata.name, ResourceList.zero)
      val allocatable = node.status.map(_.allocatable).getOrElse(ResourceList.zero)

      val cpuFree = (allocatable.cpu - allocated.cpu).toDouble / allocatable.cpu.max(1)
      val memFree = (allocatable.memoryMb - allocated.memoryMb).toDouble / allocatable.memoryMb.max(1)

      ((cpuFree + memFree) / 2 * 100).toInt.max(0).min(100)
    }
}

// orchestrator-scheduler/src/main/scala/orchestrator/scheduler/priorities/BalancedResourceAllocation.scala
object BalancedResourceAllocation extends Priority {
  val name = "BalancedResourceAllocation"
  val weight = 1

  def score(pod: Pod, node: Node, state: SchedulerState): UIO[Int] =
    ZIO.succeed {
      val allocated = state.nodeAllocations.getOrElse(node.metadata.name, ResourceList.zero)
      val requested = ResourceList.sum(pod.spec.containers.map(_.resources.requests))
      val allocatable = node.status.map(_.allocatable).getOrElse(ResourceList.zero)

      val cpuUsed = (allocated.cpu + requested.cpu).toDouble / allocatable.cpu.max(1)
      val memUsed = (allocated.memoryMb + requested.memoryMb).toDouble / allocatable.memoryMb.max(1)

      // Prefer balanced usage - lower variance is better
      val variance = math.abs(cpuUsed - memUsed)
      ((1.0 - variance) * 100).toInt.max(0).min(100)
    }
}

// orchestrator-scheduler/src/main/scala/orchestrator/scheduler/priorities/ImageLocality.scala
object ImageLocality extends Priority {
  val name = "ImageLocality"
  val weight = 1

  def score(pod: Pod, node: Node, state: SchedulerState): UIO[Int] =
    // In simulation, all nodes have all images
    ZIO.succeed(50)
}
```

### 5. Advanced Scheduler Implementation

```scala
// orchestrator-scheduler/src/main/scala/orchestrator/scheduler/AdvancedScheduler.scala
package orchestrator.scheduler

import zio._
import orchestrator.domain._
import orchestrator.store._

final case class SchedulerConfig(
  predicates: List[Predicate],
  priorities: List[Priority],
  percentageOfNodesToScore: Int = 50
)

final case class AdvancedScheduler(
  config: SchedulerConfig,
  podStore: ResourceStore[PodSpec, PodStatus],
  nodeStore: ResourceStore[NodeSpec, NodeStatus]
) extends Scheduler {

  override def schedule(pod: Pod, nodes: List[Node]): UIO[Option[String]] =
    for {
      state <- buildState

      // Phase 1: Filter
      feasibleResults <- ZIO.foreachPar(nodes)(node =>
        filterNode(pod, node, state).map(node -> _)
      )
      feasible = feasibleResults.collect { case (node, PredicateResult.Fit) => node }

      _ <- ZIO.logDebug(s"Feasible nodes for ${pod.key}: ${feasible.map(_.metadata.name)}")

      result <- feasible match {
        case Nil =>
          ZIO.logWarning(s"No feasible nodes for ${pod.key}") *> ZIO.none
        case single :: Nil =>
          ZIO.some(single.metadata.name)
        case multiple =>
          // Phase 2: Score
          scoreAndSelect(pod, multiple, state)
      }
    } yield result

  private def buildState: UIO[SchedulerState] =
    for {
      pods  <- podStore.list(None)
      nodes <- nodeStore.list(None)
      allocations = pods
        .filter(_.spec.nodeName.isDefined)
        .groupBy(_.spec.nodeName.get)
        .view
        .mapValues(pods =>
          ResourceList.sum(pods.flatMap(_.spec.containers.map(_.resources.requests)))
        )
        .toMap
    } yield SchedulerState(pods, nodes, allocations)

  private def filterNode(
    pod: Pod,
    node: Node,
    state: SchedulerState
  ): UIO[PredicateResult] =
    ZIO.foldLeft(config.predicates)(PredicateResult.Fit: PredicateResult) { (acc, pred) =>
      acc match {
        case PredicateResult.Unfit(_) => ZIO.succeed(acc)
        case PredicateResult.Fit => pred.filter(pod, node, state)
      }
    }

  private def scoreAndSelect(
    pod: Pod,
    nodes: List[Node],
    state: SchedulerState
  ): UIO[Option[String]] =
    for {
      // Sample nodes for scoring if cluster is large
      nodesToScore <- if (nodes.size > 100) {
        Random.shuffle(nodes).map(_.take(nodes.size * config.percentageOfNodesToScore / 100))
      } else {
        ZIO.succeed(nodes)
      }

      // Score each node in parallel
      scores <- ZIO.foreachPar(nodesToScore) { node =>
        ZIO.foreach(config.priorities) { priority =>
          priority.score(pod, node, state).map(_ * priority.weight)
        }.map(_.sum).map(node -> _)
      }

      // Select highest scoring, random tiebreaker
      sorted = scores.sortBy(-_._2)
      topScore = sorted.headOption.map(_._2).getOrElse(0)
      topNodes = sorted.filter(_._2 == topScore).map(_._1)

      selected <- if (topNodes.isEmpty) ZIO.none
                  else Random.shuffle(topNodes).map(_.headOption.map(_.metadata.name))

      _ <- ZIO.logInfo(
        s"Scoring for ${pod.key}: ${scores.map(s => s"${s._1.metadata.name}=${s._2}").mkString(", ")}"
      )
    } yield selected
}

object AdvancedScheduler {
  val defaultConfig: SchedulerConfig = SchedulerConfig(
    predicates = List(
      predicates.NodeReady,
      predicates.PodFitsResources,
      predicates.NodeSelector,
      predicates.TaintToleration
    ),
    priorities = List(
      priorities.LeastRequested,
      priorities.BalancedResourceAllocation,
      priorities.ImageLocality
    )
  )
}
```

## Implementation Checklist

### Predicate Framework
- [ ] Define `Predicate` trait and `PredicateResult` ADT
- [ ] Define `SchedulerState` for snapshot data
- [ ] Implement `NodeReady` predicate
- [ ] Implement `PodFitsResources` predicate
- [ ] Implement `NodeSelector` predicate
- [ ] Implement `TaintToleration` predicate

### Priority Framework
- [ ] Define `Priority` trait with weight
- [ ] Implement `LeastRequested` priority
- [ ] Implement `BalancedResourceAllocation` priority
- [ ] Implement `ImageLocality` priority (stub for simulation)

### Advanced Scheduler
- [ ] Implement `AdvancedScheduler` with filter/score phases
- [ ] Add parallel execution for predicates and priorities
- [ ] Implement node sampling for large clusters
- [ ] Add random tiebreaker for equal scores
- [ ] Implement `SchedulerReconciler` for watch-based scheduling

### Configuration
- [ ] Define `SchedulerConfig` with predicate/priority lists
- [ ] Create default configuration
- [ ] Support loading config from file

### Testing
- [ ] Unit test each predicate
- [ ] Unit test each priority
- [ ] Test filter phase eliminates infeasible nodes
- [ ] Test score phase ranks nodes correctly
- [ ] Test bin-packing distributes load
- [ ] Test taint toleration matching

## Files to Modify

| File | Lines | Action | Description |
|------|-------|--------|-------------|
| `build.sbt` | - | Modify | Add orchestrator-scheduler subproject |
| `orchestrator-scheduler/src/main/scala/.../Predicate.scala` | - | Create | Predicate framework |
| `orchestrator-scheduler/src/main/scala/.../Priority.scala` | - | Create | Priority framework |
| `orchestrator-scheduler/src/main/scala/.../predicates/*.scala` | - | Create | Built-in predicates |
| `orchestrator-scheduler/src/main/scala/.../priorities/*.scala` | - | Create | Built-in priorities |
| `orchestrator-scheduler/src/main/scala/.../AdvancedScheduler.scala` | - | Create | Scheduler implementation |

## Risk Assessment

| Risk | Impact | Mitigation |
|------|--------|------------|
| State inconsistency during scheduling | 🟡 Medium | Use optimistic concurrency on bind |
| Scoring overhead for large clusters | 🟡 Medium | Node sampling for >100 nodes |
| Fairness issues with simple scoring | 🟢 Low | Document as known limitation |

## Definition of Done

- [ ] Configurable predicates and priorities
- [ ] Bin-packing demonstrably balances load across nodes
- [ ] Node selector works correctly
- [ ] Taints and tolerations work correctly
- [ ] Scheduling latency < 100ms for 10 nodes
- [ ] All predicates and priorities have unit tests
