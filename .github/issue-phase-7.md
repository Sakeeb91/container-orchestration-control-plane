## Summary

Create a production-ready command-line interface (orctl) for interacting with the control plane. This phase delivers the user-facing tool that enables resource management, system inspection, and operational workflows.

**Estimated Duration**: Week 10 (~40 hours)

## System Context

```
orchestrator-cli/
└── src/main/scala/orchestrator/cli/
    ├── Main.scala
    ├── commands/
    │   ├── GetCommand.scala
    │   ├── CreateCommand.scala
    │   ├── ApplyCommand.scala
    │   ├── DeleteCommand.scala
    │   ├── DescribeCommand.scala
    │   └── LogsCommand.scala
    ├── output/
    │   ├── TableFormatter.scala
    │   ├── YamlFormatter.scala
    │   └── JsonFormatter.scala
    └── config/
        └── ClientConfig.scala

examples/
├── pod.yaml
├── node.yaml
└── multi-pod.yaml
```

## Architecture: CLI

```
┌─────────────────────────────────────────────────────────────────────────┐
│                              orctl                                       │
│                                                                         │
│   $ orctl get pods -n default -o wide                                  │
│        │                                                                │
│        ▼                                                                │
│   ┌────────────────────────────────────────────────────────────────┐   │
│   │                    Command Parser (decline)                     │   │
│   │                                                                 │   │
│   │   ┌───────────┐ ┌───────────┐ ┌───────────┐ ┌───────────┐     │   │
│   │   │    get    │ │   apply   │ │  delete   │ │ describe  │     │   │
│   │   └─────┬─────┘ └─────┬─────┘ └─────┬─────┘ └─────┬─────┘     │   │
│   └─────────┼─────────────┼─────────────┼─────────────┼────────────┘   │
│             │             │             │             │                 │
│             ▼             ▼             ▼             ▼                 │
│   ┌────────────────────────────────────────────────────────────────┐   │
│   │                      gRPC Client                                │   │
│   │                                                                 │   │
│   │   ResourceService.List() / Create() / Delete() / Watch()      │   │
│   └────────────────────────────────────────────────────────────────┘   │
│             │                                                          │
│             ▼                                                          │
│   ┌────────────────────────────────────────────────────────────────┐   │
│   │                    Output Formatter                             │   │
│   │                                                                 │   │
│   │   ┌─────────┐   ┌─────────┐   ┌─────────┐   ┌─────────┐       │   │
│   │   │  table  │   │  wide   │   │  yaml   │   │  json   │       │   │
│   │   └─────────┘   └─────────┘   └─────────┘   └─────────┘       │   │
│   └────────────────────────────────────────────────────────────────┘   │
└─────────────────────────────────────────────────────────────────────────┘
```

## Proposed Solution

### 1. Main CLI Entry Point

```scala
// orchestrator-cli/src/main/scala/orchestrator/cli/Main.scala
package orchestrator.cli

import com.monovore.decline._
import com.monovore.decline.effect._
import zio._
import zio.interop.catz._

object OrCtl extends CommandIOApp(
  name = "orctl",
  header = "Orchestrator Control CLI",
  version = "0.1.0"
) {

  val serverOpts: Opts[String] =
    Opts.option[String]("server", short = "s", help = "API server address")
      .withDefault("localhost:50051")

  val namespaceOpts: Opts[String] =
    Opts.option[String]("namespace", short = "n", help = "Namespace")
      .withDefault("default")

  val outputOpts: Opts[String] =
    Opts.option[String]("output", short = "o", help = "Output format")
      .withDefault("table")

  override def main: Opts[IO[ExitCode]] = {
    val getCmd = Opts.subcommand("get", "Get resources")(GetCommand.opts)
    val createCmd = Opts.subcommand("create", "Create a resource")(CreateCommand.opts)
    val applyCmd = Opts.subcommand("apply", "Apply configuration")(ApplyCommand.opts)
    val deleteCmd = Opts.subcommand("delete", "Delete resources")(DeleteCommand.opts)
    val describeCmd = Opts.subcommand("describe", "Show resource details")(DescribeCommand.opts)

    (serverOpts, getCmd orElse createCmd orElse applyCmd orElse deleteCmd orElse describeCmd)
      .mapN { case (server, cmd) =>
        ZIO.scoped {
          GrpcClient.make(server).flatMap(cmd.run)
        }.exitCode
      }
  }
}
```

### 2. Get Command

```scala
// orchestrator-cli/src/main/scala/orchestrator/cli/commands/GetCommand.scala
package orchestrator.cli.commands

import com.monovore.decline._
import zio._
import orchestrator.api.v1._
import orchestrator.cli.output._

object GetCommand {

  case class Options(
    kind: String,
    name: Option[String],
    namespace: String,
    output: String,
    allNamespaces: Boolean,
    labelSelector: Option[String]
  )

  val opts: Opts[Command] = {
    val kind = Opts.argument[String]("kind")
    val name = Opts.argument[String]("name").orNone
    val namespace = Opts.option[String]("namespace", "n").withDefault("default")
    val output = Opts.option[String]("output", "o").withDefault("table")
    val allNs = Opts.flag("all-namespaces", "A").orFalse
    val selector = Opts.option[String]("selector", "l").orNone

    (kind, name, namespace, output, allNs, selector).mapN { case (k, n, ns, o, a, s) =>
      Command(Options(k, n, ns, o, a, s))
    }
  }

  case class Command(options: Options) extends CliCommand {
    def run(client: ResourceServiceClient): Task[Unit] =
      options.name match {
        case Some(name) => getOne(client, name)
        case None       => getList(client)
      }

    private def getOne(client: ResourceServiceClient, name: String): Task[Unit] =
      for {
        response <- client.get(GetRequest(
          kind = options.kind,
          namespace = options.namespace,
          name = name
        ))
        _ <- response.resource match {
          case Some(r) => Output.printResource(r, options.output)
          case None    => Console.printLineError(s"${options.kind}/${name} not found")
        }
      } yield ()

    private def getList(client: ResourceServiceClient): Task[Unit] =
      for {
        response <- client.list(ListRequest(
          kind = options.kind,
          namespace = if (options.allNamespaces) "" else options.namespace,
          labelSelector = options.labelSelector.getOrElse("")
        ))
        _ <- Output.printResourceList(response.items.toList, options.kind, options.output)
      } yield ()
  }
}
```

### 3. Apply Command

```scala
// orchestrator-cli/src/main/scala/orchestrator/cli/commands/ApplyCommand.scala
package orchestrator.cli.commands

import com.monovore.decline._
import zio._
import java.nio.file.{Files, Path}
import orchestrator.api.v1._
import orchestrator.cli.yaml.YamlParser

object ApplyCommand {

  case class Options(
    filename: Path,
    dryRun: Boolean
  )

  val opts: Opts[Command] = {
    val file = Opts.option[Path]("filename", "f", help = "File to apply")
    val dryRun = Opts.flag("dry-run", help = "Preview changes").orFalse

    (file, dryRun).mapN((f, d) => Command(Options(f, d)))
  }

  case class Command(options: Options) extends CliCommand {
    def run(client: ResourceServiceClient): Task[Unit] =
      for {
        content <- ZIO.attemptBlocking(Files.readString(options.filename))
        resources <- YamlParser.parseMultiDocument(content)

        _ <- ZIO.foreachDiscard(resources) { resource =>
          applyResource(client, resource)
        }
      } yield ()

    private def applyResource(
      client: ResourceServiceClient,
      resource: Resource
    ): Task[Unit] =
      for {
        key <- ZIO.succeed(
          s"${resource.kind}/${resource.metadata.map(_.namespace).getOrElse("default")}/${resource.metadata.map(_.name).getOrElse("?")}"
        )

        _ <- if (options.dryRun) {
          Console.printLine(s"$key would be applied (dry run)")
        } else {
          // Try to get existing, update if exists, create if not
          client.get(GetRequest(
            kind = resource.kind,
            namespace = resource.metadata.map(_.namespace).getOrElse("default"),
            name = resource.metadata.map(_.name).getOrElse("")
          )).foldZIO(
            _ => {
              // Not found, create
              client.create(CreateRequest(Some(resource)))
                .tap(_ => Console.printLine(s"$key created"))
            },
            existing => {
              // Exists, update with current resourceVersion
              val updated = resource.copy(
                metadata = resource.metadata.map(_.copy(
                  resourceVersion = existing.resource.flatMap(_.metadata).map(_.resourceVersion).getOrElse(0L)
                ))
              )
              client.update(UpdateRequest(Some(updated)))
                .tap(_ => Console.printLine(s"$key configured"))
            }
          )
        }
      } yield ()
  }
}
```

### 4. Output Formatting

```scala
// orchestrator-cli/src/main/scala/orchestrator/cli/output/Output.scala
package orchestrator.cli.output

import zio._
import orchestrator.api.v1._
import java.time.{Duration, Instant}

object Output {

  def printResourceList(
    resources: List[Resource],
    kind: String,
    format: String
  ): Task[Unit] =
    format match {
      case "table" => printTable(resources, kind, wide = false)
      case "wide"  => printTable(resources, kind, wide = true)
      case "yaml"  => printYaml(resources)
      case "json"  => printJson(resources)
      case _       => ZIO.fail(new IllegalArgumentException(s"Unknown format: $format"))
    }

  def printResource(resource: Resource, format: String): Task[Unit] =
    printResourceList(List(resource), resource.kind, format)

  private def printTable(
    resources: List[Resource],
    kind: String,
    wide: Boolean
  ): Task[Unit] = {
    val headers = kind match {
      case "Pod" if wide  => List("NAMESPACE", "NAME", "STATUS", "NODE", "AGE")
      case "Pod"          => List("NAME", "STATUS", "AGE")
      case "Node" if wide => List("NAME", "STATUS", "CAPACITY", "ALLOCATABLE", "AGE")
      case "Node"         => List("NAME", "STATUS", "AGE")
      case _              => List("NAMESPACE", "NAME", "AGE")
    }

    val rows = resources.map(r => formatRow(r, kind, wide))
    val table = TableFormatter.format(headers, rows)
    Console.printLine(table)
  }

  private def formatRow(r: Resource, kind: String, wide: Boolean): List[String] = {
    val meta = r.metadata.getOrElse(ObjectMeta())
    val age = formatAge(meta.creationTimestamp)

    kind match {
      case "Pod" if wide =>
        val status = extractPodStatus(r)
        val node = extractPodNode(r)
        List(meta.namespace, meta.name, status, node, age)
      case "Pod" =>
        val status = extractPodStatus(r)
        List(meta.name, status, age)
      case "Node" =>
        val status = extractNodeStatus(r)
        List(meta.name, status, age)
      case _ =>
        List(meta.namespace, meta.name, age)
    }
  }

  private def extractPodStatus(r: Resource): String =
    r.status.flatMap(_.fields.get("phase"))
      .map(_.getStringValue)
      .getOrElse("Unknown")

  private def extractPodNode(r: Resource): String =
    r.spec.flatMap(_.fields.get("nodeName"))
      .map(_.getStringValue)
      .getOrElse("<none>")

  private def extractNodeStatus(r: Resource): String = {
    val conditions = r.status.flatMap(_.fields.get("conditions"))
    val ready = conditions.exists { c =>
      c.getListValue.getValuesList.asScala.exists { cond =>
        cond.getStructValue.getFieldsMap.get("conditionType").getStringValue == "Ready" &&
          cond.getStructValue.getFieldsMap.get("status").getBoolValue
      }
    }
    if (ready) "Ready" else "NotReady"
  }

  private def formatAge(ts: com.google.protobuf.timestamp.Timestamp): String = {
    val created = Instant.ofEpochSecond(ts.seconds, ts.nanos)
    val duration = Duration.between(created, Instant.now())

    if (duration.toDays > 0) s"${duration.toDays}d"
    else if (duration.toHours > 0) s"${duration.toHours}h"
    else if (duration.toMinutes > 0) s"${duration.toMinutes}m"
    else s"${duration.toSeconds}s"
  }

  private def printYaml(resources: List[Resource]): Task[Unit] =
    ZIO.foreachDiscard(resources) { r =>
      Console.printLine(YamlFormatter.format(r)) *>
        Console.printLine("---")
    }

  private def printJson(resources: List[Resource]): Task[Unit] =
    Console.printLine(JsonFormatter.format(resources))
}
```

### 5. Table Formatter

```scala
// orchestrator-cli/src/main/scala/orchestrator/cli/output/TableFormatter.scala
package orchestrator.cli.output

object TableFormatter {

  def format(headers: List[String], rows: List[List[String]]): String = {
    if (rows.isEmpty) {
      s"No resources found."
    } else {
      val widths = headers.indices.map { i =>
        (headers(i).length :: rows.map(r => r.lift(i).map(_.length).getOrElse(0))).max
      }

      val headerLine = headers.zip(widths)
        .map { case (h, w) => h.padTo(w, ' ') }
        .mkString("  ")

      val rowLines = rows.map { row =>
        row.zip(widths)
          .map { case (c, w) => c.padTo(w, ' ') }
          .mkString("  ")
      }

      (headerLine :: rowLines).mkString("\n")
    }
  }
}
```

### 6. Example Resource Files

```yaml
# examples/pod.yaml
apiVersion: orchestrator.io/v1
kind: Pod
metadata:
  name: nginx
  namespace: default
  labels:
    app: nginx
    tier: frontend
spec:
  containers:
    - name: nginx
      image: nginx:1.21
      resources:
        requests:
          cpu: 100
          memoryMb: 128
        limits:
          cpu: 500
          memoryMb: 256
      ports:
        - containerPort: 80
```

```yaml
# examples/node.yaml
apiVersion: orchestrator.io/v1
kind: Node
metadata:
  name: worker-1
  labels:
    zone: us-west-2a
    instance-type: m5.large
spec:
  podCIDR: 10.244.1.0/24
status:
  capacity:
    cpu: 4000
    memoryMb: 8192
  allocatable:
    cpu: 3500
    memoryMb: 7168
```

## Implementation Checklist

### Command Framework
- [ ] Set up decline with ZIO integration
- [ ] Create main entry point with subcommands
- [ ] Implement global options (--server, --namespace, --output)
- [ ] Add --help and --version support

### Commands
- [ ] Implement `get` command (single and list)
- [ ] Implement `create` command
- [ ] Implement `apply` command with create-or-update
- [ ] Implement `delete` command
- [ ] Implement `describe` command (detailed view)
- [ ] Add `--dry-run` support for mutations

### Output Formatting
- [ ] Implement table formatter with column alignment
- [ ] Implement wide table format
- [ ] Implement YAML output
- [ ] Implement JSON output
- [ ] Format age as human-readable (1d, 2h, 30m, 5s)

### YAML Parsing
- [ ] Parse single-document YAML
- [ ] Parse multi-document YAML (---)
- [ ] Convert to protobuf Resource type

### gRPC Client
- [ ] Create managed gRPC channel
- [ ] Handle connection errors gracefully
- [ ] Add timeout configuration

### Testing
- [ ] Test command parsing
- [ ] Test output formatting
- [ ] Test YAML parsing
- [ ] Integration test with running server
- [ ] Test error scenarios (not found, conflict)

## Files to Modify

| File | Lines | Action | Description |
|------|-------|--------|-------------|
| `build.sbt` | - | Modify | Add cli subproject, decline dependency |
| `orchestrator-cli/src/main/scala/.../Main.scala` | - | Create | CLI entry point |
| `orchestrator-cli/src/main/scala/.../commands/*.scala` | - | Create | Command implementations |
| `orchestrator-cli/src/main/scala/.../output/*.scala` | - | Create | Output formatters |
| `examples/pod.yaml` | - | Create | Example pod definition |
| `examples/node.yaml` | - | Create | Example node definition |

## Risk Assessment

| Risk | Impact | Mitigation |
|------|--------|------------|
| YAML parsing edge cases | 🟡 Medium | Use established library, test thoroughly |
| gRPC error messages not helpful | 🟡 Medium | Extract details from Status |
| Output formatting bugs | 🟢 Low | Visual testing, snapshot tests |

## Definition of Done

- [ ] `orctl apply -f pod.yaml` works like kubectl apply
- [ ] `orctl get pods` shows formatted table
- [ ] `orctl get pods -o wide` shows node assignment
- [ ] `orctl describe pod/nginx` shows full resource details
- [ ] `orctl delete pod nginx` removes resource
- [ ] Error messages are clear and actionable
- [ ] Demo script runs end-to-end successfully
