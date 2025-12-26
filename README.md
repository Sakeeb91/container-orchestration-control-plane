# Container Orchestration Control Plane

A teaching implementation of a Kubernetes-style container orchestration control plane built with Scala 3, ZIO, gRPC, and etcd. This project demonstrates the core patterns of declarative state reconciliation and distributed systems architecture that power modern container orchestration platforms.

## Overview

This project implements a simplified but functionally complete container orchestration control plane that mirrors the architectural patterns found in Kubernetes. The core insight driving the design is that container orchestration fundamentally reduces to a single pattern:

```
Observe Current State -> Diff Against Desired State -> Act to Reconcile -> Repeat
```

Every component in the system - schedulers, controllers, node agents - follows this reconciliation loop pattern. The API server and etcd provide the substrate for declaring desired state; controllers continuously work to make reality match that declaration.

## Architecture

```
                    ┌─────────────────────────────────────────────────────┐
                    │                      CLI (orctl)                     │
                    │              orctl apply -f pod.yaml                 │
                    └───────────────────────┬─────────────────────────────┘
                                            │ gRPC (ScalaPB)
                                            ▼
┌───────────────────────────────────────────────────────────────────────────────┐
│                                  API SERVER                                    │
│  ┌─────────────────┐    ┌─────────────────┐    ┌─────────────────┐           │
│  │   Validation    │───▶│    Admission    │───▶│   Persistence   │           │
│  │   (Schema)      │    │   (Mutations)   │    │   (etcd)        │           │
│  └─────────────────┘    └─────────────────┘    └────────┬────────┘           │
│                                                          │                    │
│                              ┌───────────────────────────┘                    │
│                              ▼                                                │
│                    ┌─────────────────────┐                                    │
│                    │        etcd         │ ◀─── Single source of truth       │
│                    │  (linearizable KV)  │                                    │
│                    └─────────────────────┘                                    │
└───────────────────────────────────────────────────────────────────────────────┘
                                            │
                           Watch streams (gRPC server-streaming)
                                            │
          ┌─────────────────────────────────┼─────────────────────────────────┐
          │                                 │                                 │
          ▼                                 ▼                                 ▼
┌──────────────────────┐     ┌──────────────────────┐     ┌──────────────────────┐
│      Scheduler       │     │   Pod Controller     │     │   Node Controller    │
│                      │     │                      │     │                      │
│  - Watch unscheduled │     │  - Watch pods        │     │  - Watch nodes       │
│    pods              │     │  - Ensure running    │     │  - Mark unhealthy    │
│  - Score nodes       │     │  - Restart on fail   │     │  - Cordon/drain      │
│  - Bind pod -> node  │     │                      │     │                      │
└──────────────────────┘     └──────────────────────┘     └──────────────────────┘
          │                                 │                                 │
          └─────────────────────────────────┼─────────────────────────────────┘
                                            ▼
                              ┌─────────────────────┐
                              │    Worker Nodes     │
                              │  (Container Runtime)│
                              └─────────────────────┘
```

## Key Features

- **Declarative State Management**: Resources are defined declaratively; controllers reconcile actual state to match desired state
- **Watch-Based Architecture**: All components use watch streams for real-time notification of state changes
- **Optimistic Concurrency Control**: Resource versions prevent lost updates in concurrent scenarios
- **Pluggable Scheduling**: Configurable predicates and priorities for pod placement decisions
- **Leader Election**: High availability through etcd lease-based leader election
- **Finalizer Protocol**: Two-phase deletion with cleanup hooks for graceful resource teardown

## Technology Stack

| Component | Technology | Purpose |
|-----------|------------|---------|
| Effect System | ZIO 2.x | Functional effect management, streaming, concurrency |
| RPC | gRPC + ScalaPB | Type-safe service definitions with streaming support |
| Storage | etcd | Linearizable key-value store with watch support |
| Serialization | Protocol Buffers + zio-json | Wire format (gRPC) and configuration files |
| CLI | decline | Functional command-line parsing |
| Testing | zio-test + Testcontainers | Deterministic testing with real infrastructure |

## Project Structure

```
container-orchestration-control-plane/
├── orchestrator-core/          # Domain models, reconciler framework, controllers
├── orchestrator-etcd/          # etcd client and store implementations
├── orchestrator-api/           # gRPC API server and admission control
├── orchestrator-scheduler/     # Pod scheduling algorithms
├── orchestrator-node/          # Node agent and container simulation
├── orchestrator-cli/           # Command-line interface (orctl)
├── orchestrator-proto/         # Protocol buffer definitions
├── docker/                     # Docker Compose configurations
├── examples/                   # Example resource definitions
└── docs/                       # Documentation and implementation plans
```

## Getting Started

### Prerequisites

- JDK 17+
- sbt 1.9+
- Docker and Docker Compose
- (Optional) grpcurl for API exploration

### Running the System

```bash
# Start etcd
docker compose -f docker/docker-compose.yml up -d

# Build and run the API server
sbt "orchestrator-api/run"

# In another terminal, use the CLI
sbt "orchestrator-cli/run" -- apply -f examples/pod.yaml
sbt "orchestrator-cli/run" -- get pods
```

## Development Status

This project is under active development. See the [Implementation Plan](docs/IMPLEMENTATION_PLAN.md) for detailed phase breakdowns and progress tracking.

## Design Philosophy

This implementation prioritizes clarity and educational value over production completeness. The goal is to demonstrate the essential patterns of container orchestration:

1. **Declarative over Imperative**: Users declare what they want, not how to achieve it
2. **Level-Triggered over Edge-Triggered**: Controllers react to current state, not events
3. **Optimistic Concurrency**: Conflicts are detected and retried, not locked
4. **Single Source of Truth**: etcd holds all authoritative state
5. **Controllers as State Machines**: Each controller manages one concern, reacting to relevant state changes

## License

MIT License - See [LICENSE](LICENSE) for details.

## References

- [Kubernetes Architecture](https://kubernetes.io/docs/concepts/architecture/)
- [ZIO Documentation](https://zio.dev/)
- [etcd Documentation](https://etcd.io/docs/)
- [gRPC Concepts](https://grpc.io/docs/what-is-grpc/core-concepts/)
