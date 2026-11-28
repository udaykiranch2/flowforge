# FlowForge: Engineering deep dive

FlowForge is a distributed workflow orchestration engine built around Java, Spring Boot, PostgreSQL and Kafka. Its purpose is to separate task business logic from dependency-aware scheduling, durable execution state and failure recovery.

## Architecture

```mermaid
flowchart TD
    C[Client or dashboard] --> A[Orchestration API]
    A --> P[(PostgreSQL)]
    P --> O[Outbox relay]
    O --> K[Kafka]
    K --> W[Distributed workers]
    W --> H[Task handlers]
    W -->|Claim, heartbeat, completion| A
    R[Recovery scheduler] --> P
```

PostgreSQL is the authoritative execution store; Kafka is the asynchronous dispatch transport. The diagram is a logical view, not a deployment topology.

## Dependency-aware execution

Workflows are versioned directed acyclic graphs. Independent tasks can execute concurrently, while a successor becomes eligible only when its prerequisites succeed. Cycle detection using topological sorting takes O(V + E) time. Immutable definition versions prevent changes from altering the meaning of an existing run.

```mermaid
flowchart LR
    A[Order received] --> B[Payment]
    A --> C[Inventory]
    B --> D[Shipping]
    C --> D
```

## Reliability mechanisms

| Mechanism | Purpose | Limitation |
| --- | --- | --- |
| Transactional state transitions | Coordinate claims and dependency joins | Contention within a busy run |
| Transactional outbox | Persist dispatch intent atomically with state | Duplicate publication remains possible |
| Renewable leases | Recover abandoned execution attempts | Cannot prove a disconnected worker has stopped |
| Fencing tokens | Reject stale ownership reports | Do not undo external side effects |
| Idempotency | Handle repeated submissions and reports | External handlers need their own safeguards |
| Bounded concurrency | Limit in-flight execution | Capacity must be tuned to workload |
| Retry scheduling | Recover from transient failures | Permanent failures still require handling |

### Dispatch and execution

The coordinator persists eligible task state and outbox intent together. A relay publishes the event to Kafka. A worker resolves the dispatch, obtains durable execution ownership, executes the handler and reports its outcome. Completion updates the run and releases newly eligible successors. Recovery is driven by persisted ownership rather than relying solely on Kafka offsets.

### Worker failure

```mermaid
sequenceDiagram
    participant A as Worker A
    participant E as Engine
    participant B as Worker B
    E->>A: Grant lease and token 1
    Note over A,E: Worker becomes unreachable
    Note over E: Lease expires
    E->>B: Grant new ownership, token 2
    A->>E: Completion with token 1
    E-->>A: Reject stale ownership
    B->>E: Completion with token 2
    E-->>B: Accept valid completion
```

The tokens are illustrative. The engine coordinates valid ownership and durable transitions; it does not promise exactly-once external side effects. A handler performing payments or other irreversible operations should use a stable external idempotency key.

## Operational trade-offs

Run-level transactional coordination simplifies correctness at dependency joins but can create contention in wide workflows. Kafka decouples dispatch and execution at the cost of additional infrastructure. Outbox publication can be repeated after a crash between broker acknowledgment and database update. Bounded worker capacity protects finite resources, even when using lightweight threads.

## Validation and observability

Relevant validation scenarios include invalid graphs, concurrent claims, duplicate messages, retries, timeouts, worker loss, API restart and tenant isolation. Metrics, logs and traces help diagnose execution delays and failures. Consult the repository README and test suite for exact commands and current coverage. No benchmark figures are asserted here.

## Scope and future work

FlowForge is a learning-oriented orchestration implementation, not a claim of feature parity with Temporal or Airflow. Automated compensation, deterministic replay, arbitrary user-code execution and production high-availability infrastructure are outside the documented scope. Potential improvements include measured scaling, finer-grained coordination, CDC-based outbox publication and explicit compensation policies.

## Further reading

- [Repository README](../README.md)
- [API documentation](api.md)

This document describes the logical design and reliability model. Diagrams and examples are illustrative; source code and tests are authoritative for exact behavior.
