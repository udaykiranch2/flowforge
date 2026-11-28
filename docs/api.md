# FlowForge HTTP API

Tenant requests use the `X-API-Key` header. The API derives the tenant from the credential. A request for another tenant's workflow or run returns `404`. Internal endpoints and metrics require the separate `X-Worker-Key`.

## Tenant endpoints

| Method | Path | Result |
| --- | --- | --- |
| POST | `/workflows` | `201` with definition ID and version |
| POST | `/workflows/{id}/runs` | `202` with the run and a Location header |
| GET | `/runs/{id}` | `200` with run status, input, version, correlation ID and timestamps |
| GET | `/runs/{id}/tasks` | `200` with task status, attempt, next retry, fencing token, output and error |
| POST | `/runs/{id}/cancel` | `200` with the current run, including a previously terminal run |

The [order workflow](order-workflow.json) can be sent directly to `POST /workflows`. A tenant that registers the same workflow name receives a new immutable version under the same ID. Each task can select a registered `handler`. With the handler omitted, the ID selects the handler. Optional `maxAttempts` and `timeoutSeconds` default to 3 and 30.

The start body accepts an optional version and JSON input. A missing version selects the newest committed definition. Reusing an `Idempotency-Key` with the same workflow and input returns the original run and version. Incompatible use of that key returns `409`. The configured tenant quota returns `429` while the tenant has too many active runs.

```json
{
  "version": 1,
  "input": {
    "taskOptions": {
      "process-payment": {"failUntilAttempt": 1},
      "reserve-inventory": {"delayMs": 700}
    }
  }
}
```

The synthetic handlers also support `permanentFailure: true`. Task IDs and workflow names accept ASCII letters, digits, dots, underscores and hyphens. Definitions are limited to 128 tasks.

## Worker endpoints

The base path is `/internal/runs/{runId}/tasks/{taskId}`.

| Method | Action | Request | Result |
| --- | --- | --- | --- |
| POST | `/claim` | `workerId`, `claimId`, `attempt` | `200` with a lease or `204` if already claimed or obsolete |
| POST | `/heartbeat` | `workerId`, `fencingToken` | `200` with a renewed lease or `409` if stale |
| POST | `/completion` | `workerId`, `fencingToken`, `outcome`, optional `output` or `error` | `204` for a committed or matching repeated report or `409` if stale or conflicting |

Completion outcomes are `SUCCEEDED`, `RETRYABLE_FAILURE` and `PERMANENT_FAILURE`. A lease records a hard deadline and a shorter renewable expiry. The server uses PostgreSQL time when accepting claims and reports.

`GET /healthz` tests API and database reachability. `GET /metrics` exposes Prometheus metrics with worker authentication.
