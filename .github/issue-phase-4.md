## Summary

Expose the control plane operations via gRPC. This phase implements the API server with admission control, streaming watch endpoints, and proper error handling that maps to gRPC status codes.

**Estimated Duration**: Weeks 6-7 (~60 hours)

## System Context

```
orchestrator-proto/
└── src/main/protobuf/
    ├── api.proto
    └── resource.proto

orchestrator-api/
└── src/
    ├── main/scala/orchestrator/api/
    │   ├── ResourceServiceImpl.scala
    │   ├── AdmissionController.scala
    │   ├── Validators.scala
    │   ├── Mutators.scala
    │   └── Server.scala
    └── test/scala/orchestrator/api/
```

## Architecture: API Server

```
┌─────────────────────────────────────────────────────────────────────────┐
│                           API SERVER                                     │
│                                                                         │
│  ┌─────────────────────────────────────────────────────────────────┐   │
│  │                     gRPC Service Layer                           │   │
│  │                                                                   │   │
│  │   ┌───────────────┐  ┌───────────────┐  ┌───────────────┐       │   │
│  │   │  Create RPC   │  │  Update RPC   │  │  Watch RPC    │       │   │
│  │   └───────┬───────┘  └───────┬───────┘  └───────┬───────┘       │   │
│  │           │                  │                  │                │   │
│  │           ▼                  ▼                  │                │   │
│  │   ┌────────────────────────────────────────┐   │                │   │
│  │   │         Admission Controller           │   │                │   │
│  │   │  ┌──────────┐       ┌──────────┐      │   │                │   │
│  │   │  │ Validate │ ────▶ │  Mutate  │      │   │                │   │
│  │   │  └──────────┘       └──────────┘      │   │                │   │
│  │   └────────────────────────────────────────┘   │                │   │
│  │           │                                    │                │   │
│  │           ▼                                    ▼                │   │
│  │   ┌────────────────────────────────────────────────────────┐   │   │
│  │   │                   ResourceStore                         │   │   │
│  │   │            (EtcdResourceStore or InMemory)              │   │   │
│  │   └────────────────────────────────────────────────────────┘   │   │
│  └─────────────────────────────────────────────────────────────────┘   │
└─────────────────────────────────────────────────────────────────────────┘
```

## Proposed Solution

### 1. Protocol Buffer Definitions

```protobuf
// orchestrator-proto/src/main/protobuf/api.proto
syntax = "proto3";

package orchestrator.api.v1;

option java_package = "orchestrator.api.v1";

import "google/protobuf/timestamp.proto";
import "google/protobuf/struct.proto";

message Resource {
  string api_version = 1;
  string kind = 2;
  ObjectMeta metadata = 3;
  google.protobuf.Struct spec = 4;
  google.protobuf.Struct status = 5;
}

message ObjectMeta {
  string name = 1;
  string namespace = 2;
  string uid = 3;
  int64 resource_version = 4;
  int64 generation = 5;
  google.protobuf.Timestamp creation_timestamp = 6;
  google.protobuf.Timestamp deletion_timestamp = 7;
  map<string, string> labels = 8;
  map<string, string> annotations = 9;
  repeated string finalizers = 10;
  repeated OwnerReference owner_references = 11;
}

message OwnerReference {
  string api_version = 1;
  string kind = 2;
  string name = 3;
  string uid = 4;
  bool controller = 5;
  bool block_owner_deletion = 6;
}

service ResourceService {
  rpc Create(CreateRequest) returns (CreateResponse);
  rpc Get(GetRequest) returns (GetResponse);
  rpc Update(UpdateRequest) returns (UpdateResponse);
  rpc UpdateStatus(UpdateStatusRequest) returns (UpdateStatusResponse);
  rpc Delete(DeleteRequest) returns (DeleteResponse);
  rpc List(ListRequest) returns (ListResponse);
  rpc Watch(WatchRequest) returns (stream WatchEvent);
}

message CreateRequest {
  Resource resource = 1;
}

message CreateResponse {
  Resource resource = 1;
}

message GetRequest {
  string kind = 1;
  string namespace = 2;
  string name = 3;
}

message GetResponse {
  Resource resource = 1;
}

message UpdateRequest {
  Resource resource = 1;
}

message UpdateResponse {
  Resource resource = 1;
}

message UpdateStatusRequest {
  string kind = 1;
  string namespace = 2;
  string name = 3;
  google.protobuf.Struct status = 4;
}

message UpdateStatusResponse {
  Resource resource = 1;
}

message DeleteRequest {
  string kind = 1;
  string namespace = 2;
  string name = 3;
  DeleteOptions options = 4;
}

message DeleteOptions {
  string propagation_policy = 1;
  int64 grace_period_seconds = 2;
}

message DeleteResponse {
  Resource resource = 1;
}

message ListRequest {
  string kind = 1;
  string namespace = 2;
  string label_selector = 3;
  string field_selector = 4;
  int32 limit = 5;
  string continue_token = 6;
}

message ListResponse {
  repeated Resource items = 1;
  ListMeta metadata = 2;
}

message ListMeta {
  int64 resource_version = 1;
  string continue_token = 2;
  int64 remaining_item_count = 3;
}

message WatchRequest {
  string kind = 1;
  string namespace = 2;
  int64 resource_version = 3;
  string label_selector = 4;
  string field_selector = 5;
  bool allow_watch_bookmarks = 6;
}

message WatchEvent {
  string type = 1;  // ADDED, MODIFIED, DELETED, BOOKMARK, ERROR
  Resource object = 2;
}
```

### 2. gRPC Service Implementation

```scala
// orchestrator-api/src/main/scala/orchestrator/api/ResourceServiceImpl.scala
package orchestrator.api

import zio._
import zio.stream._
import io.grpc.Status
import orchestrator.api.v1._
import orchestrator.store._

final case class ResourceServiceImpl(
  stores: Map[String, ResourceStore[_, _]],
  admission: AdmissionController
) extends ZioResourceService.ResourceService {

  override def create(request: CreateRequest): IO[StatusException, CreateResponse] =
    for {
      resource <- ZIO.fromOption(request.resource)
        .orElseFail(Status.INVALID_ARGUMENT.withDescription("resource required"))

      validated <- admission.validate(resource)
        .mapError(e => Status.INVALID_ARGUMENT.withDescription(e.message))

      mutated <- admission.mutate(validated)
        .mapError(e => Status.INTERNAL.withDescription(e.message))

      store <- ZIO.fromOption(stores.get(resource.kind))
        .orElseFail(Status.NOT_FOUND.withDescription(s"Unknown kind: ${resource.kind}"))

      created <- store.create(convertToDomain(mutated))
        .mapError {
          case StoreError.AlreadyExists(key) =>
            Status.ALREADY_EXISTS.withDescription(s"$key already exists")
          case StoreError.InvalidResource(msg) =>
            Status.INVALID_ARGUMENT.withDescription(msg)
          case e =>
            Status.INTERNAL.withDescription(e.toString)
        }
    } yield CreateResponse(Some(convertToProto(created)))

  override def get(request: GetRequest): IO[StatusException, GetResponse] =
    for {
      store <- ZIO.fromOption(stores.get(request.kind))
        .orElseFail(Status.NOT_FOUND.withDescription(s"Unknown kind: ${request.kind}"))

      key = ResourceKey(request.kind, request.namespace, request.name)

      resource <- store.get(key).someOrFail(
        Status.NOT_FOUND.withDescription(s"$key not found")
      )
    } yield GetResponse(Some(convertToProto(resource)))

  override def update(request: UpdateRequest): IO[StatusException, UpdateResponse] =
    for {
      resource <- ZIO.fromOption(request.resource)
        .orElseFail(Status.INVALID_ARGUMENT.withDescription("resource required"))

      validated <- admission.validate(resource)
        .mapError(e => Status.INVALID_ARGUMENT.withDescription(e.message))

      store <- ZIO.fromOption(stores.get(resource.kind))
        .orElseFail(Status.NOT_FOUND.withDescription(s"Unknown kind: ${resource.kind}"))

      updated <- store.update(convertToDomain(validated))
        .mapError {
          case StoreError.NotFound(key) =>
            Status.NOT_FOUND.withDescription(s"$key not found")
          case StoreError.Conflict(key, expected, actual) =>
            Status.ABORTED.withDescription(
              s"Conflict: $key has resourceVersion $actual, expected $expected"
            )
          case e =>
            Status.INTERNAL.withDescription(e.toString)
        }
    } yield UpdateResponse(Some(convertToProto(updated)))

  override def watch(request: WatchRequest): ZStream[Any, StatusException, WatchEvent] =
    ZStream.unwrap {
      for {
        store <- ZIO.fromOption(stores.get(request.kind))
          .orElseFail(Status.NOT_FOUND.withDescription(s"Unknown kind: ${request.kind}"))
      } yield {
        store.watch(request.resourceVersion)
          .map(convertToProtoEvent)
          .mapError(e => Status.INTERNAL.withDescription(e.toString))
      }
    }

  // ... other methods
}
```

### 3. Admission Controller Framework

```scala
// orchestrator-api/src/main/scala/orchestrator/api/AdmissionController.scala
package orchestrator.api

import zio._
import orchestrator.api.v1.Resource

final case class AdmissionError(
  message: String,
  field: Option[String] = None
)

trait AdmissionController {
  def validate(resource: Resource): IO[AdmissionError, Resource]
  def mutate(resource: Resource): IO[AdmissionError, Resource]
}

final case class AdmissionChain(
  validators: List[Validator],
  mutators: List[Mutator]
) extends AdmissionController {

  override def validate(resource: Resource): IO[AdmissionError, Resource] =
    ZIO.foldLeft(validators)(resource) { (r, validator) =>
      validator.validate(r)
    }

  override def mutate(resource: Resource): IO[AdmissionError, Resource] =
    ZIO.foldLeft(mutators)(resource) { (r, mutator) =>
      mutator.mutate(r)
    }
}

trait Validator {
  def validate(resource: Resource): IO[AdmissionError, Resource]
}

trait Mutator {
  def mutate(resource: Resource): IO[AdmissionError, Resource]
}
```

### 4. Built-in Validators and Mutators

```scala
// orchestrator-api/src/main/scala/orchestrator/api/Validators.scala
package orchestrator.api

import zio._
import orchestrator.api.v1.Resource

object DefaultNamespaceMutator extends Mutator {
  override def mutate(resource: Resource): IO[AdmissionError, Resource] =
    ZIO.succeed {
      if (resource.metadata.exists(_.namespace.isEmpty))
        resource.copy(metadata = resource.metadata.map(_.copy(namespace = "default")))
      else
        resource
    }
}

object PodContainerValidator extends Validator {
  override def validate(resource: Resource): IO[AdmissionError, Resource] =
    if (resource.kind != "Pod") ZIO.succeed(resource)
    else {
      val containers = resource.spec.flatMap { spec =>
        spec.fields.get("containers").map(_.getListValue.getValuesCount)
      }
      containers match {
        case None | Some(0) =>
          ZIO.fail(AdmissionError(
            "at least one container required",
            Some("spec.containers")
          ))
        case _ => ZIO.succeed(resource)
      }
    }
}

object ResourceRequirementsValidator extends Validator {
  override def validate(resource: Resource): IO[AdmissionError, Resource] =
    if (resource.kind != "Pod") ZIO.succeed(resource)
    else {
      // Validate resource requests don't exceed limits
      ZIO.succeed(resource)  // Simplified
    }
}

object NameValidator extends Validator {
  private val ValidNamePattern = "^[a-z0-9]([-a-z0-9]*[a-z0-9])?$".r

  override def validate(resource: Resource): IO[AdmissionError, Resource] = {
    val name = resource.metadata.map(_.name).getOrElse("")
    if (name.isEmpty)
      ZIO.fail(AdmissionError("name is required", Some("metadata.name")))
    else if (name.length > 63)
      ZIO.fail(AdmissionError("name must be 63 characters or less", Some("metadata.name")))
    else if (!ValidNamePattern.matches(name))
      ZIO.fail(AdmissionError(
        "name must consist of lower case alphanumeric characters or '-'",
        Some("metadata.name")
      ))
    else
      ZIO.succeed(resource)
  }
}
```

### 5. Server Assembly

```scala
// orchestrator-api/src/main/scala/orchestrator/api/Server.scala
package orchestrator.api

import zio._
import scalapb.zio_grpc._
import io.grpc.ServerBuilder
import orchestrator.etcd._
import orchestrator.domain._

object ApiServer extends ZIOAppDefault {

  val serverLayer: ZLayer[EtcdClient, Throwable, Unit] =
    ZLayer.scoped {
      for {
        etcd <- ZIO.service[EtcdClient]

        podStore  <- EtcdResourceStore.make[PodSpec, PodStatus](etcd, "Pod")
        nodeStore <- EtcdResourceStore.make[NodeSpec, NodeStatus](etcd, "Node")

        admission = AdmissionChain(
          validators = List(
            NameValidator,
            PodContainerValidator,
            ResourceRequirementsValidator
          ),
          mutators = List(
            DefaultNamespaceMutator
          )
        )

        service = ResourceServiceImpl(
          stores = Map("Pod" -> podStore, "Node" -> nodeStore),
          admission = admission
        )

        server <- ServerLayer.fromServiceList(
          ServerBuilder.forPort(50051),
          ServiceList.add(service)
        ).build

        _ <- ZIO.logInfo("API Server started on port 50051")
        _ <- ZIO.never
      } yield ()
    }

  override def run =
    serverLayer
      .provide(EtcdClient.live("http://localhost:2379"))
      .exitCode
}
```

## Implementation Checklist

### Protocol Buffers
- [ ] Define resource message types
- [ ] Define CRUD request/response messages
- [ ] Define watch streaming messages
- [ ] Configure ScalaPB code generation

### gRPC Service
- [ ] Implement Create with admission
- [ ] Implement Get with proper errors
- [ ] Implement Update with concurrency handling
- [ ] Implement UpdateStatus for status subresource
- [ ] Implement Delete with options
- [ ] Implement List with pagination
- [ ] Implement Watch streaming endpoint

### Admission Controller
- [ ] Define Validator and Mutator traits
- [ ] Implement AdmissionChain
- [ ] Implement NameValidator
- [ ] Implement DefaultNamespaceMutator
- [ ] Implement PodContainerValidator

### Error Handling
- [ ] Map StoreError to gRPC Status
- [ ] Map AdmissionError to INVALID_ARGUMENT
- [ ] Include helpful error messages
- [ ] Test error responses

### Testing
- [ ] Unit test admission validators
- [ ] Integration test with in-process server
- [ ] Test watch stream with multiple clients
- [ ] Test error scenarios (not found, conflict, invalid)
- [ ] Test with grpcurl

## Files to Modify

| File | Lines | Action | Description |
|------|-------|--------|-------------|
| `build.sbt` | - | Modify | Add proto and api subprojects, ScalaPB |
| `orchestrator-proto/src/main/protobuf/api.proto` | - | Create | Protocol definitions |
| `orchestrator-api/src/main/scala/orchestrator/api/ResourceServiceImpl.scala` | - | Create | gRPC service |
| `orchestrator-api/src/main/scala/orchestrator/api/AdmissionController.scala` | - | Create | Admission framework |
| `orchestrator-api/src/main/scala/orchestrator/api/Validators.scala` | - | Create | Built-in validators |
| `orchestrator-api/src/main/scala/orchestrator/api/Server.scala` | - | Create | Server assembly |

## Risk Assessment

| Risk | Impact | Mitigation |
|------|--------|------------|
| Protobuf ↔ Domain conversion complexity | 🟡 Medium | Use google.protobuf.Struct for flexibility |
| Streaming error handling | 🔴 High | Test reconnection, backpressure explicitly |
| Status code mapping | 🟡 Medium | Define clear mapping table |

## Definition of Done

- [ ] grpcurl can list, get, create, update, delete resources
- [ ] Watch stream emits events for all mutations
- [ ] Admission rejects invalid pods
- [ ] Multiple concurrent watchers work correctly
- [ ] Proper gRPC status codes returned
