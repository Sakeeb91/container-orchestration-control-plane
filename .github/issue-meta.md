## Container Orchestration Control Plane - Implementation Tracker

This meta-issue tracks the overall progress of implementing a Kubernetes-style container orchestration control plane. The project is structured in 8 phases, each building upon the previous to create a complete, testable system.

## Project Overview

A teaching implementation of a container orchestration control plane built with:
- **Scala 3** with **ZIO 2.x** for functional effect management
- **gRPC + ScalaPB** for type-safe service definitions
- **etcd** for linearizable key-value storage with watch support
- **decline** for CLI parsing

## Implementation Phases

### Phase 0: ZIO Foundations (Week 1, ~40 hours)
- [ ] #1

Build foundational fluency with ZIO patterns: effect composition, concurrency primitives (`Ref`, `Hub`, `Queue`), resource management (`Scope`), and streaming (`ZStream`).

---

### Phase 1: In-Memory Control Plane Core (Week 2, ~50 hours)
- [ ] #2

Implement the core domain model and reconciliation framework: `Resource[Spec, Status]`, `ResourceStore`, `Reconciler`, and `Controller` runtime with watch-based event processing.

---

### Phase 2: Simulated Node Runtime (Week 3, ~40 hours)
- [ ] #3

Make the system execute workloads through simulated containers: `NodeAgent` that "runs" containers as fibers, `PodReconciler` for container lifecycle, and chaos testing infrastructure.

---

### Phase 3: etcd Integration (Weeks 4-5, ~70 hours)
- [ ] #4

Replace in-memory store with etcd: MVCC semantics, watch compaction handling, lease management, and transaction support for optimistic concurrency.

---

### Phase 4: gRPC API Server (Weeks 6-7, ~60 hours)
- [ ] #5

Expose control plane via gRPC: Protocol Buffer definitions, admission control framework, streaming watch endpoints, and proper error handling.

---

### Phase 5: Advanced Scheduler (Week 8, ~50 hours)
- [ ] #6

Production-quality scheduling: pluggable predicates (`NodeReady`, `PodFitsResources`, `NodeSelector`, `TaintToleration`) and priorities (`LeastRequested`, `BalancedResourceAllocation`).

---

### Phase 6: Leader Election and HA (Week 9, ~40 hours)
- [ ] #7

High availability through etcd lease-based leader election. Only one instance of each controller type is active at a time with automatic failover.

---

### Phase 7: CLI and Polish (Week 10, ~40 hours)
- [ ] #8

Production-ready CLI (`orctl`): `get`, `apply`, `delete`, `describe` commands with table/yaml/json output formats.

---

## Timeline Summary

| Week | Phase | Focus | Hours |
|------|-------|-------|-------|
| 1 | 0 | ZIO Foundations | 40 |
| 2 | 1 | In-Memory Core | 50 |
| 3 | 2 | Simulated Nodes | 40 |
| 4-5 | 3 | etcd Integration | 70 |
| 6-7 | 4 | gRPC API | 60 |
| 8 | 5 | Advanced Scheduler | 50 |
| 9 | 6 | Leader Election | 40 |
| 10 | 7 | CLI and Polish | 40 |

**Total: ~390 hours over 10 weeks**

## Architecture

```
┌──────────────────────────────────────────────────────────────────────────┐
│                              CONTROL PLANE                                │
│  ┌────────────┐    ┌────────────┐    ┌────────────┐                     │
│  │ API Server │    │ Scheduler  │    │Controllers │                     │
│  │   (gRPC)   │    │            │    │            │                     │
│  └─────┬──────┘    └─────┬──────┘    └─────┬──────┘                     │
│        │                 │                 │                             │
│        └────────────────┬┴─────────────────┘                             │
│                         ▼                                                │
│                  ┌─────────────┐                                         │
│                  │    etcd     │                                         │
│                  └─────────────┘                                         │
└──────────────────────────────────────────────────────────────────────────┘
```

## How to Track Progress

1. Each phase issue contains detailed implementation checklists
2. Check off items as they are completed
3. Update this meta-issue when a phase is complete
4. Reference commits/PRs in the phase issues

## Documentation

- [Implementation Plan](docs/IMPLEMENTATION_PLAN.md) - Detailed technical specifications
- [README](README.md) - Project overview and getting started

## Related Links

- [Kubernetes Architecture](https://kubernetes.io/docs/concepts/architecture/)
- [ZIO Documentation](https://zio.dev/)
- [etcd Documentation](https://etcd.io/docs/)
