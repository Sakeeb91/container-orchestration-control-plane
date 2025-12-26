## Summary

Replace the in-memory store with etcd for persistent, distributed storage. This phase introduces real distributed systems complexity including MVCC, watch compaction, lease management, and transaction semantics.

**Estimated Duration**: Weeks 4-5 (~70 hours)

## System Context

```
orchestrator-etcd/
└── src/
    ├── main/scala/orchestrator/etcd/
    │   ├── EtcdClient.scala
    │   ├── EtcdResourceStore.scala
    │   ├── WatchManager.scala
    │   └── LeaseManager.scala
    └── test/scala/orchestrator/etcd/
        ├── EtcdClientSpec.scala
        ├── EtcdResourceStoreSpec.scala
        └── WatchManagerSpec.scala

docker/
└── docker-compose.yml
```

## Architecture: etcd Integration

```
┌─────────────────────────────────────────────────────────────────────────┐
│                         ORCHESTRATOR                                     │
│                                                                         │
│  ┌──────────────────────────────────────────────────────────────────┐  │
│  │                     EtcdResourceStore                             │  │
│  │                                                                    │  │
│  │  ┌─────────────┐  ┌─────────────┐  ┌─────────────┐              │  │
│  │  │   Create    │  │   Update    │  │   Delete    │              │  │
│  │  │   (txn)     │  │   (txn)     │  │   (txn)     │              │  │
│  │  └──────┬──────┘  └──────┬──────┘  └──────┬──────┘              │  │
│  │         │                │                │                       │  │
│  │         ▼                ▼                ▼                       │  │
│  │  ┌────────────────────────────────────────────────────────────┐  │  │
│  │  │                     EtcdClient                              │  │  │
│  │  │  - get/put/delete                                          │  │  │
│  │  │  - txn (compare-and-swap)                                  │  │  │
│  │  │  - watch (streaming)                                       │  │  │
│  │  │  - lease (TTL)                                             │  │  │
│  │  └────────────────────────────────────────────────────────────┘  │  │
│  └──────────────────────────────────────────────────────────────────┘  │
│                                  │                                      │
└──────────────────────────────────┼──────────────────────────────────────┘
                                   │ gRPC
                                   ▼
                    ┌─────────────────────────────┐
                    │           etcd              │
                    │   ┌───────────────────┐    │
                    │   │    MVCC Store     │    │
                    │   │  Key -> (Rev, Val)│    │
                    │   └───────────────────┘    │
                    │   ┌───────────────────┐    │
                    │   │   Watch Hub       │    │
                    │   │   (Rev ordered)   │    │
                    │   └───────────────────┘    │
                    │   ┌───────────────────┐    │
                    │   │   Lease Manager   │    │
                    │   │   (TTL tracking)  │    │
                    │   └───────────────────┘    │
                    └─────────────────────────────┘
```

## Proposed Solution

### 1. etcd Client Abstraction

```scala
// orchestrator-etcd/src/main/scala/orchestrator/etcd/EtcdClient.scala
package orchestrator.etcd

import zio._
import zio.stream._

trait EtcdClient {
  def get(key: String): Task[Option[KeyValue]]
  def getPrefix(prefix: String): Task[List[KeyValue]]
  def put(key: String, value: String, leaseId: Option[Long] = None): Task[PutResponse]
  def delete(key: String): Task[DeleteResponse]
  def deletePrefix(prefix: String): Task[DeleteResponse]

  // Transactions for optimistic concurrency
  def txn(
    cmp: List[Compare],
    onSuccess: List[Op],
    onFailure: List[Op]
  ): Task[TxnResponse]

  // Watch for changes
  def watch(key: String, revision: Long = 0): ZStream[Any, Throwable, WatchResponse]
  def watchPrefix(prefix: String, revision: Long = 0): ZStream[Any, Throwable, WatchResponse]

  // Leases for TTL
  def grant(ttlSeconds: Long): Task[LeaseGrantResponse]
  def keepAlive(leaseId: Long): ZStream[Any, Throwable, LeaseKeepAliveResponse]
  def revoke(leaseId: Long): Task[LeaseRevokeResponse]

  // Maintenance
  def compact(revision: Long): Task[CompactResponse]
}

final case class KeyValue(
  key: String,
  value: String,
  createRevision: Long,
  modRevision: Long,
  version: Long,
  lease: Long
)

// Transaction comparison operators
sealed trait Compare
object Compare {
  case class Version(key: String, op: CompareOp, version: Long) extends Compare
  case class ModRevision(key: String, op: CompareOp, revision: Long) extends Compare
  case class CreateRevision(key: String, op: CompareOp, revision: Long) extends Compare
  case class Value(key: String, op: CompareOp, value: String) extends Compare
}

sealed trait CompareOp
object CompareOp {
  case object Equal extends CompareOp
  case object NotEqual extends CompareOp
  case object Greater extends CompareOp
  case object Less extends CompareOp
}

sealed trait Op
object Op {
  case class Put(key: String, value: String, leaseId: Option[Long] = None) extends Op
  case class Delete(key: String) extends Op
  case class DeletePrefix(prefix: String) extends Op
}
```

### 2. etcd-backed ResourceStore

```scala
// orchestrator-etcd/src/main/scala/orchestrator/etcd/EtcdResourceStore.scala
package orchestrator.etcd

import zio._
import zio.stream._
import zio.json._
import orchestrator.model._
import orchestrator.store._

final case class EtcdResourceStore[Spec: JsonEncoder: JsonDecoder, Status: JsonEncoder: JsonDecoder](
  client: EtcdClient,
  kind: String,
  watchHub: Hub[WatchEvent[Spec, Status]]
) extends ResourceStore[Spec, Status] {

  private def keyFor(key: ResourceKey): String =
    s"/registry/${kind}/${key.namespace}/${key.name}"

  private def keyPrefix(namespace: Option[String]): String =
    namespace.fold(s"/registry/${kind}/")(ns => s"/registry/${kind}/$ns/")

  override def create(resource: Resource[Spec, Status]): IO[StoreError, Resource[Spec, Status]] =
    for {
      key     <- ZIO.succeed(keyFor(resource.key))
      encoded <- encodeResource(resource)

      // Transaction: create only if key doesn't exist (version == 0)
      response <- client.txn(
        cmp = List(Compare.Version(key, CompareOp.Equal, 0)),
        onSuccess = List(Op.Put(key, encoded)),
        onFailure = Nil
      ).mapError(e => StoreError.InvalidResource(e.getMessage))

      _ <- ZIO.unless(response.succeeded)(
        ZIO.fail(StoreError.AlreadyExists(resource.key))
      )

      // Fetch created resource to get actual revision
      created <- get(resource.key)
        .someOrFail(StoreError.NotFound(resource.key))

      _ <- watchHub.publish(WatchEvent(EventType.Added, created))
    } yield created

  override def update(resource: Resource[Spec, Status]): IO[StoreError, Resource[Spec, Status]] =
    for {
      key     <- ZIO.succeed(keyFor(resource.key))
      encoded <- encodeResource(resource)

      // Transaction: update only if modRevision matches
      response <- client.txn(
        cmp = List(Compare.ModRevision(key, CompareOp.Equal, resource.metadata.resourceVersion)),
        onSuccess = List(Op.Put(key, encoded)),
        onFailure = Nil
      ).mapError(e => StoreError.InvalidResource(e.getMessage))

      _ <- ZIO.unless(response.succeeded) {
        // Get current to report conflict
        client.get(key).flatMap {
          case Some(kv) =>
            ZIO.fail(StoreError.Conflict(resource.key, resource.metadata.resourceVersion, kv.modRevision))
          case None =>
            ZIO.fail(StoreError.NotFound(resource.key))
        }
      }

      updated <- get(resource.key).someOrFail(StoreError.NotFound(resource.key))
      _ <- watchHub.publish(WatchEvent(EventType.Modified, updated))
    } yield updated

  override def get(key: ResourceKey): UIO[Option[Resource[Spec, Status]]] =
    client.get(keyFor(key))
      .flatMap {
        case None => ZIO.none
        case Some(kv) =>
          decodeResource(kv.value)
            .map(r => r.copy(metadata = r.metadata.copy(resourceVersion = kv.modRevision)))
            .asSome
      }
      .orDie

  override def watch(fromRevision: Long): ZStream[Any, Nothing, WatchEvent[Spec, Status]] = {
    val etcdWatch = client.watchPrefix(s"/registry/${kind}/", fromRevision)
      .mapZIO(response => ZIO.foreach(response.events)(decodeWatchEvent))
      .flatMap(events => ZStream.fromIterable(events.flatten))
      .orDie

    val hubWatch = ZStream.fromHub(watchHub)

    etcdWatch.merge(hubWatch)
  }

  private def encodeResource(resource: Resource[Spec, Status]): IO[StoreError, String] =
    ZIO.fromEither(resource.toJson.left.map(e => StoreError.InvalidResource(e)))

  private def decodeResource(json: String): Task[Resource[Spec, Status]] =
    ZIO.fromEither(json.fromJson[Resource[Spec, Status]])
      .mapError(e => new RuntimeException(s"Failed to decode: $e"))

  private def decodeWatchEvent(event: EtcdWatchEvent): UIO[Option[WatchEvent[Spec, Status]]] =
    // Convert etcd event to domain event
    ???
}
```

### 3. Watch Manager with Compaction Handling

```scala
// orchestrator-etcd/src/main/scala/orchestrator/etcd/WatchManager.scala
package orchestrator.etcd

import zio._
import zio.stream._
import orchestrator.model._

sealed trait WatchError
object WatchError {
  final case class Compacted(compactRevision: Long) extends WatchError
  final case class ConnectionLost(cause: Throwable) extends WatchError
}

trait WatchManager {
  def watch[Spec, Status](
    kind: String,
    namespace: Option[String],
    fromRevision: Long
  ): ZStream[Any, WatchError, WatchEvent[Spec, Status]]
}

final case class WatchManagerImpl(client: EtcdClient) extends WatchManager {

  override def watch[Spec, Status](
    kind: String,
    namespace: Option[String],
    fromRevision: Long
  ): ZStream[Any, WatchError, WatchEvent[Spec, Status]] = {
    val prefix = namespace.fold(s"/registry/$kind/")(ns => s"/registry/$kind/$ns/")

    ZStream.unwrap {
      for {
        currentRevision <- Ref.make(fromRevision)
      } yield {
        client.watchPrefix(prefix, fromRevision)
          .mapError {
            case e if e.getMessage.contains("compacted") =>
              WatchError.Compacted(extractCompactRevision(e))
            case e =>
              WatchError.ConnectionLost(e)
          }
          .tap(response => currentRevision.set(response.header.revision))
          .flatMap(response => ZStream.fromIterable(response.events))
          .mapZIO(decodeEvent[Spec, Status])
          .collect { case Some(event) => event }
          // Auto-reconnect on transient failures
          .retry(Schedule.exponential(1.second) && Schedule.recurs(5))
      }
    }
  }

  private def extractCompactRevision(e: Throwable): Long = {
    val pattern = "compacted revision is (\\d+)".r
    pattern.findFirstMatchIn(e.getMessage).map(_.group(1).toLong).getOrElse(0L)
  }

  private def decodeEvent[Spec, Status](event: EtcdWatchEvent): UIO[Option[WatchEvent[Spec, Status]]] =
    ???
}
```

### 4. Docker Compose for etcd

```yaml
# docker/docker-compose.yml
version: '3.8'

services:
  etcd:
    image: quay.io/coreos/etcd:v3.5.9
    command:
      - etcd
      - --name=etcd0
      - --data-dir=/etcd-data
      - --listen-client-urls=http://0.0.0.0:2379
      - --advertise-client-urls=http://etcd:2379
      - --listen-peer-urls=http://0.0.0.0:2380
      - --initial-advertise-peer-urls=http://etcd:2380
      - --initial-cluster=etcd0=http://etcd:2380
      - --initial-cluster-state=new
      - --auto-compaction-retention=1
    ports:
      - "2379:2379"
    volumes:
      - etcd-data:/etcd-data
    healthcheck:
      test: ["CMD", "etcdctl", "endpoint", "health"]
      interval: 10s
      timeout: 5s
      retries: 5

volumes:
  etcd-data:
```

## Implementation Checklist

### etcd Client
- [ ] Implement ZIO wrapper around jetcd
- [ ] Implement `get`, `getPrefix`, `put`, `delete`
- [ ] Implement `txn` for atomic operations
- [ ] Implement `watch` and `watchPrefix` with ZStream
- [ ] Implement `grant`, `keepAlive`, `revoke` for leases
- [ ] Add connection pooling and retry logic

### EtcdResourceStore
- [ ] Implement create with "if not exists" transaction
- [ ] Implement update with optimistic concurrency
- [ ] Implement updateStatus (status subresource)
- [ ] Implement delete with finalizer handling
- [ ] Implement list with prefix scan
- [ ] Implement watch with event decoding

### Watch Manager
- [ ] Detect compaction errors
- [ ] Implement re-list and resume on compaction
- [ ] Automatic reconnection on network failures
- [ ] Event deduplication for multiple watchers

### Infrastructure
- [ ] Create Docker Compose file
- [ ] Add health check for etcd
- [ ] Configure data persistence

### Testing
- [ ] Integration tests with Testcontainers
- [ ] Test optimistic concurrency conflicts
- [ ] Test watch stream reconnection
- [ ] Test compaction handling
- [ ] Test lease expiration

## Files to Modify

| File | Lines | Action | Description |
|------|-------|--------|-------------|
| `build.sbt` | - | Modify | Add orchestrator-etcd, jetcd dependency |
| `orchestrator-etcd/src/main/scala/orchestrator/etcd/EtcdClient.scala` | - | Create | etcd client abstraction |
| `orchestrator-etcd/src/main/scala/orchestrator/etcd/JetcdClient.scala` | - | Create | jetcd implementation |
| `orchestrator-etcd/src/main/scala/orchestrator/etcd/EtcdResourceStore.scala` | - | Create | etcd-backed store |
| `orchestrator-etcd/src/main/scala/orchestrator/etcd/WatchManager.scala` | - | Create | Watch management |
| `docker/docker-compose.yml` | - | Create | etcd container setup |

## Risk Assessment

| Risk | Impact | Mitigation |
|------|--------|------------|
| MVCC revision model confusion | 🔴 High | Study etcd docs, trace through examples |
| Watch compaction handling | 🔴 High | Test with forced compaction in CI |
| Lease renewal failures | 🟡 Medium | Background fiber with monitoring |
| Connection pooling issues | 🟡 Medium | Use jetcd's built-in pooling |

## Definition of Done

- [ ] All Phase 1-2 tests pass with etcd backend
- [ ] Docker Compose starts etcd reliably
- [ ] Watch streams survive etcd restarts
- [ ] Optimistic concurrency prevents lost updates
- [ ] Compaction handling: force compact, verify watch resumes
- [ ] Integration tests pass in CI with Testcontainers
