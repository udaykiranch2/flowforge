# FlowForge architecture

```mermaid
flowchart LR
    UI[Run dashboard] --> API[Spring Boot REST API]
    API --> DB[(PostgreSQL)]
    DB --> Relay[Transactional outbox relay]
    Relay --> Kafka[Kafka task and dead-letter topics]
    Kafka --> W1[Worker 1]
    Kafka --> W2[Worker 2]
    W1 --> API
    W2 --> API
    Recovery[Lease and retry scheduler] --> DB
    API --> Monitoring[Prometheus and structured logs]
    W1 --> Monitoring
    W2 --> Monitoring
```

## State and concurrency

`workflow-core` validates the graph with Kahn's algorithm and includes a bounded local executor. The API stores definitions and the selected version for each run. Workers consume task dispatches through `workflow-messaging` and use the internal API to acquire and maintain their leases.

PostgreSQL owns workflow state. Each run's row is locked while tasks transition. This serializes decisions about one run and leaves unrelated runs free to progress. A per-tenant row serializes definition version allocation, idempotent submission and active-run quota checks. Read-only status endpoints use short queries with tenant predicates.

| Current task status | Allowed next states |
| --- | --- |
| PENDING | READY when all prerequisites succeed, or CANCELLED |
| READY | RUNNING after a claim, or CANCELLED |
| RUNNING | SUCCEEDED, RETRY_WAIT, FAILED or CANCELLED |
| RETRY_WAIT | READY when its retry timer expires, or CANCELLED |
| SUCCEEDED, FAILED, CANCELLED | Terminal |

A nonempty run enters RUNNING with its root tasks, and an empty run succeeds immediately. A successful task releases each now-unblocked successor in the same transaction. An exhausted or permanent failure fails the run and cancels its unfinished siblings. Explicit cancellation clears live leases and cancels unfinished tasks. Long-running synthetic handlers cooperate with interruption.

## Delivery and recovery

- The transaction that makes a task READY also inserts its outbox event. The relay locks a single unpublished row with `SKIP LOCKED`, waits for Kafka acknowledgement, then marks the event published.
- Events are keyed by run ID. The envelope carries an event ID, schema version, tenant, run, task, attempt, correlation ID and producer timestamp. A trace context can follow the event through the broker.
- Workers commit offsets after the API has resolved the dispatch and any claimed work has been submitted to the bounded executor. If the API is temporarily unavailable, the worker seeks back to the uncommitted offset.
- The lease and fencing token come from PostgreSQL. The scheduler recovers expired attempts, applies exponential backoff with jitter, and emits a dead-letter event when the run fails after a permanent or exhausted failure. Task deadlines cap heartbeats.
- A crash after publishing and before acknowledging the outbox row can produce another event. The expected attempt and durable claim prevent duplicate execution through repeated dispatch. A completion receipt makes matching reports idempotent. A stale worker with an expired or replaced lease cannot commit a result.
- Fencing protects FlowForge's state. External destinations must support idempotency keys for externally visible effects. The demo handlers return a stable key formed from the run and task IDs.

The local Compose deployment uses a single broker and database. Its volumes keep data across ordinary restarts. The engine uses at-least-once transport, bounded in-flight work per worker and an active-run quota per tenant. PostgreSQL row locks trade per-run write concurrency for simpler, auditable transitions. The outbox transaction holds a database connection while awaiting a bounded broker response.

## Scope

The implementation covers static DAGs, registered handlers, durable runs, fail-fast cancellation and the recovery paths above. The browser dashboard is a small, static client bundled into the API. Saga compensation, deterministic replay, arbitrary user code, cloud deployment and high-availability infrastructure are outside this release candidate. PostgreSQL and Kafka integration tests should pass before tagging a release. Benchmark results depend on actual runs and hardware.
