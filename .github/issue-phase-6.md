## Summary

Enable highly available controller deployment through etcd lease-based leader election. This phase ensures that only one instance of each controller type is active at a time, with automatic failover when the leader becomes unavailable.

**Estimated Duration**: Week 9 (~40 hours)

## System Context

```
orchestrator-core/
└── src/main/scala/orchestrator/
    ├── election/
    │   ├── LeaderElection.scala
    │   └── EtcdLeaderElection.scala
    └── controller/
        └── LeaderController.scala
```

## Architecture: Leader Election

```
┌─────────────────────────────────────────────────────────────────────────┐
│                     LEADER ELECTION PROTOCOL                             │
│                                                                         │
│   Instance A          Instance B          Instance C                    │
│   ┌────────┐          ┌────────┐          ┌────────┐                   │
│   │Campaign│          │Campaign│          │Campaign│                   │
│   └───┬────┘          └───┬────┘          └───┬────┘                   │
│       │                   │                   │                         │
│       ▼                   ▼                   ▼                         │
│   ┌────────────────────────────────────────────────────────────────┐   │
│   │                        etcd                                     │   │
│   │                                                                 │   │
│   │   Atomic Create: /election/scheduler                           │   │
│   │   Winner gets key, losers get "already exists"                 │   │
│   │                                                                 │   │
│   │   Key: /election/scheduler                                      │   │
│   │   Value: "instance-A"                                           │   │
│   │   Lease: 12345 (TTL: 15s)                                       │   │
│   └────────────────────────────────────────────────────────────────┘   │
│       │                   │                   │                         │
│       ▼                   ▼                   ▼                         │
│   ┌────────┐          ┌────────┐          ┌────────┐                   │
│   │ LEADER │          │FOLLOWER│          │FOLLOWER│                   │
│   │  Run   │          │  Watch │          │  Watch │                   │
│   │  ctrl  │          │  key   │          │  key   │                   │
│   └────────┘          └────────┘          └────────┘                   │
│       │                   │                   │                         │
│       │ KeepAlive                                                       │
│       ▼                                                                 │
│   ┌────────────────────────────────────────────────────────────────┐   │
│   │   If lease expires (leader crash):                              │   │
│   │   - Key deleted by etcd                                         │   │
│   │   - Followers see DELETE event                                  │   │
│   │   - Followers race to create key                                │   │
│   │   - One becomes new leader                                      │   │
│   └────────────────────────────────────────────────────────────────┘   │
└─────────────────────────────────────────────────────────────────────────┘
```

## Proposed Solution

### 1. Leader Election Trait

```scala
// orchestrator-core/src/main/scala/orchestrator/election/LeaderElection.scala
package orchestrator.election

import zio._

sealed trait LeaderStatus
object LeaderStatus {
  case object Leader extends LeaderStatus
  case object Follower extends LeaderStatus
  case object Unknown extends LeaderStatus
}

sealed trait ElectionError
object ElectionError {
  final case class LeaseLost(reason: String) extends ElectionError
  final case class ConnectionFailed(cause: Throwable) extends ElectionError
}

trait LeaderElection {
  def campaign(identity: String): ZIO[Scope, ElectionError, LeaderStatus]
  def status: UIO[LeaderStatus]
  def resign: UIO[Unit]
  def onStatusChange: ZStream[Any, Nothing, LeaderStatus]
}
```

### 2. etcd-based Leader Election

```scala
// orchestrator-core/src/main/scala/orchestrator/election/EtcdLeaderElection.scala
package orchestrator.election

import zio._
import zio.stream._
import orchestrator.etcd._

final case class EtcdLeaderElection(
  client: EtcdClient,
  electionName: String,
  ttlSeconds: Long,
  currentStatus: Ref[LeaderStatus],
  currentLeaseId: Ref[Option[Long]],
  statusHub: Hub[LeaderStatus]
) extends LeaderElection {

  private val electionKey = s"/election/$electionName"

  override def campaign(identity: String): ZIO[Scope, ElectionError, LeaderStatus] =
    for {
      // Grant a lease
      lease <- client.grant(ttlSeconds)
        .mapError(e => ElectionError.ConnectionFailed(e))

      leaseId = lease.getID
      _ <- currentLeaseId.set(Some(leaseId))

      // Try to become leader
      acquired <- tryAcquire(identity, leaseId)

      _ <- if (acquired) {
        // We're the leader
        becomeLeader(leaseId)
      } else {
        // Someone else is leader
        becomeFollower(identity, leaseId)
      }

      status <- currentStatus.get
    } yield status

  private def tryAcquire(identity: String, leaseId: Long): IO[ElectionError, Boolean] =
    client.txn(
      cmp = List(Compare.CreateRevision(electionKey, CompareOp.Equal, 0)),
      onSuccess = List(Op.Put(electionKey, identity, Some(leaseId))),
      onFailure = Nil
    ).map(_.succeeded).mapError(e => ElectionError.ConnectionFailed(e))

  private def becomeLeader(leaseId: Long): ZIO[Scope, Nothing, Unit] =
    for {
      _ <- currentStatus.set(LeaderStatus.Leader)
      _ <- statusHub.publish(LeaderStatus.Leader)
      _ <- ZIO.logInfo(s"Became leader for $electionName")
      _ <- maintainLeadership(leaseId).forkScoped
    } yield ()

  private def maintainLeadership(leaseId: Long): ZIO[Any, Nothing, Unit] =
    client.keepAlive(leaseId)
      .tap(_ => ZIO.logDebug(s"Lease $leaseId renewed"))
      .runDrain
      .catchAll { e =>
        ZIO.logError(s"Lost leadership for $electionName: $e") *>
          currentStatus.set(LeaderStatus.Unknown) *>
          statusHub.publish(LeaderStatus.Unknown)
      }

  private def becomeFollower(
    identity: String,
    leaseId: Long
  ): ZIO[Scope, Nothing, Unit] =
    for {
      _ <- currentStatus.set(LeaderStatus.Follower)
      _ <- statusHub.publish(LeaderStatus.Follower)
      _ <- ZIO.logInfo(s"Became follower for $electionName, watching for leader changes")
      _ <- watchForLeaderChange(identity, leaseId).forkScoped
    } yield ()

  private def watchForLeaderChange(
    identity: String,
    leaseId: Long
  ): ZIO[Any, Nothing, Unit] =
    client.watch(electionKey, 0)
      .mapZIO { response =>
        val deleted = response.events.exists(e =>
          e.eventType == EtcdEventType.Delete
        )
        if (deleted) {
          ZIO.logInfo(s"Leader for $electionName stepped down, campaigning...") *>
            tryAcquire(identity, leaseId).flatMap { won =>
              if (won) {
                currentStatus.set(LeaderStatus.Leader) *>
                  statusHub.publish(LeaderStatus.Leader) *>
                  ZIO.logInfo(s"Became leader for $electionName")
              } else {
                ZIO.logInfo(s"Another instance became leader for $electionName")
              }
            }.orDie
        } else ZIO.unit
      }
      .runDrain
      .orDie

  override def status: UIO[LeaderStatus] = currentStatus.get

  override def resign: UIO[Unit] =
    for {
      _ <- ZIO.logInfo(s"Resigning leadership for $electionName")
      leaseId <- currentLeaseId.get
      _ <- leaseId.fold(ZIO.unit)(id => client.revoke(id).orDie)
      _ <- currentStatus.set(LeaderStatus.Follower)
      _ <- statusHub.publish(LeaderStatus.Follower)
      _ <- currentLeaseId.set(None)
    } yield ()

  override def onStatusChange: ZStream[Any, Nothing, LeaderStatus] =
    ZStream.fromHub(statusHub)
}

object EtcdLeaderElection {
  def make(
    client: EtcdClient,
    electionName: String,
    ttlSeconds: Long = 15
  ): UIO[EtcdLeaderElection] =
    for {
      status  <- Ref.make[LeaderStatus](LeaderStatus.Unknown)
      leaseId <- Ref.make[Option[Long]](None)
      hub     <- Hub.unbounded[LeaderStatus]
    } yield EtcdLeaderElection(client, electionName, ttlSeconds, status, leaseId, hub)
}
```

### 3. Leader-gated Controller

```scala
// orchestrator-core/src/main/scala/orchestrator/controller/LeaderController.scala
package orchestrator.controller

import zio._
import orchestrator.election._

final case class LeaderController(
  election: LeaderElection,
  underlying: Controller,
  name: String
) extends Controller {

  override def start: ZIO[Scope, Nothing, Unit] =
    for {
      _ <- ZIO.logInfo(s"$name: Waiting for leadership...")

      identity = s"$name-${java.util.UUID.randomUUID()}"
      _ <- election.campaign(identity).orDie

      // React to status changes
      _ <- election.onStatusChange
        .mapZIO(handleStatusChange)
        .runDrain
        .forkScoped

      // Initial status check
      initialStatus <- election.status
      _ <- handleStatusChange(initialStatus)
    } yield ()

  private def handleStatusChange(status: LeaderStatus): UIO[Unit] =
    status match {
      case LeaderStatus.Leader =>
        ZIO.logInfo(s"$name: Became leader, starting controller") *>
          ZIO.scoped(underlying.start).forkDaemon.unit
      case LeaderStatus.Follower =>
        ZIO.logInfo(s"$name: Became follower, stopping controller") *>
          underlying.stop
      case LeaderStatus.Unknown =>
        ZIO.logWarning(s"$name: Leadership unknown, stopping controller") *>
          underlying.stop
    }

  override def stop: UIO[Unit] =
    election.resign *> underlying.stop
}
```

## Implementation Checklist

### Leader Election
- [ ] Define `LeaderStatus` ADT
- [ ] Define `ElectionError` ADT
- [ ] Define `LeaderElection` trait
- [ ] Implement `EtcdLeaderElection`
  - [ ] Lease granting
  - [ ] Atomic key creation (campaign)
  - [ ] Lease keepalive stream
  - [ ] Watch for leader changes
  - [ ] Graceful resignation

### Leader Controller
- [ ] Implement `LeaderController` wrapper
- [ ] React to status changes
- [ ] Start/stop underlying controller based on leadership
- [ ] Handle graceful shutdown

### Testing
- [ ] Unit test election state machine
- [ ] Integration test with 3 candidates
- [ ] Test leader failure and failover
- [ ] Test graceful resignation
- [ ] Test split-brain prevention (network partition simulation)

## Files to Modify

| File | Lines | Action | Description |
|------|-------|--------|-------------|
| `orchestrator-core/src/main/scala/.../election/LeaderElection.scala` | - | Create | Election trait |
| `orchestrator-core/src/main/scala/.../election/EtcdLeaderElection.scala` | - | Create | etcd implementation |
| `orchestrator-core/src/main/scala/.../controller/LeaderController.scala` | - | Create | Leader-gated wrapper |

## Risk Assessment

| Risk | Impact | Mitigation |
|------|--------|------------|
| Lease TTL too short → false failovers | 🟡 Medium | Start with 15s, tune based on testing |
| Lease TTL too long → slow failover | 🟡 Medium | Balance against false failover risk |
| Split brain during network partition | 🔴 High | etcd linearizability prevents this |
| Leadership churn during etcd issues | 🟡 Medium | Add hysteresis / backoff |

## Definition of Done

- [ ] Three scheduler instances, only one runs at a time
- [ ] Kill leader → new leader takes over within TTL
- [ ] No split-brain scenarios in testing
- [ ] Graceful shutdown resigns leadership immediately
- [ ] Status changes visible in logs
- [ ] Integration tests pass with etcd
