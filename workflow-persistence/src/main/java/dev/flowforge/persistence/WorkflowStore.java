package dev.flowforge.persistence;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import dev.flowforge.core.Protocol.*;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.time.Duration;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.ThreadLocalRandom;
import java.util.function.Consumer;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.RowMapper;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;

public final class WorkflowStore {
    private final JdbcTemplate jdbc;
    private final TransactionTemplate transactions;
    private final ObjectMapper mapper;
    private final int leaseSeconds;
    private final int activeRunLimit;

    public WorkflowStore(JdbcTemplate jdbc, PlatformTransactionManager manager,
                         ObjectMapper mapper, int leaseSeconds, int activeRunLimit) {
        if (leaseSeconds < 2 || activeRunLimit < 1) {
            throw new IllegalArgumentException("Invalid lease duration or tenant run limit");
        }
        this.jdbc = jdbc;
        this.transactions = new TransactionTemplate(manager);
        this.mapper = mapper;
        this.leaseSeconds = leaseSeconds;
        this.activeRunLimit = activeRunLimit;
    }

    public DefinitionView register(String tenant, DefinitionRequest definition) {
        return transactions.execute(status -> {
            lockTenant(tenant);
            UUID workflowId = jdbc.queryForObject("""
                    INSERT INTO workflow (id, tenant_id, name) VALUES (?, ?, ?)
                    ON CONFLICT (tenant_id, name) DO UPDATE SET name = EXCLUDED.name
                    RETURNING id
                    """, UUID.class, UUID.randomUUID(), tenant, definition.name());
            int version = jdbc.queryForObject("""
                    SELECT COALESCE(MAX(version), 0) + 1 FROM workflow_definition WHERE workflow_id = ?
                    """, Integer.class, workflowId);
            jdbc.update("""
                    INSERT INTO workflow_definition (workflow_id, version, body) VALUES (?, ?, CAST(? AS jsonb))
                    """, workflowId, version, json(definition));
            return new DefinitionView(workflowId, version, tenant, definition.name(), definition.tasks());
        });
    }

    public RunView start(String tenant, UUID workflowId, String idempotencyKey, StartRequest request, String traceparent) {
        return transactions.execute(status -> {
            lockTenant(tenant);
            if (idempotencyKey != null) {
                var prior = first("SELECT * FROM workflow_run WHERE tenant_id = ? AND idempotency_key = ?",
                        this::runRow, tenant, idempotencyKey);
                if (prior.isPresent()) {
                    RunView run = prior.get();
                    if (!run.workflowId().equals(workflowId)
                            || (request.version() != null && request.version() != run.definitionVersion())
                            || !Boolean.TRUE.equals(jdbc.queryForObject("""
                                    SELECT input = CAST(? AS jsonb) FROM workflow_run WHERE id = ?
                                    """, Boolean.class, json(request.input()), run.id()))) {
                        throw new StoreFailure(Problem.CONFLICT, "Idempotency key already used for a different request");
                    }
                    return run;
                }
            }

            DefinitionView definition = first("""
                    SELECT w.id, d.version, d.body FROM workflow w
                    JOIN workflow_definition d ON d.workflow_id = w.id
                    WHERE w.tenant_id = ? AND w.id = ? AND (d.version = ? OR CAST(? AS integer) IS NULL)
                    ORDER BY d.version DESC LIMIT 1
                    """, (rs, row) -> {
                DefinitionRequest body = read(rs.getString("body"), DefinitionRequest.class);
                return new DefinitionView(workflowId, rs.getInt("version"), tenant, body.name(), body.tasks());
            }, tenant, workflowId, request.version(), request.version())
                    .orElseThrow(() -> missing("Workflow version not found"));

            int active = jdbc.queryForObject("""
                    SELECT count(*) FROM workflow_run WHERE tenant_id = ? AND status IN ('PENDING','RUNNING')
                    """, Integer.class, tenant);
            if (active >= activeRunLimit) {
                throw new StoreFailure(Problem.RATE_LIMITED, "Tenant has reached its active run limit");
            }

            UUID runId = UUID.randomUUID();
            UUID correlation = UUID.randomUUID();
            Instant now = now();
            jdbc.update("""
                    INSERT INTO workflow_run (id, workflow_id, definition_version, tenant_id, status,
                                              input, idempotency_key, correlation_id, created_at, traceparent)
                    VALUES (?, ?, ?, ?, 'PENDING', CAST(? AS jsonb), ?, ?, ?, ?)
                    """, runId, workflowId, definition.version(), tenant, json(request.input()),
                    idempotencyKey, correlation, time(now), traceparent);
            for (var task : definition.tasks()) {
                jdbc.update("""
                        INSERT INTO task_run (run_id, task_id, handler, status, max_attempts, timeout_seconds)
                        VALUES (?, ?, ?, 'PENDING', ?, ?)
                        """, runId, task.id(), task.handler(), task.maxAttempts(), task.timeoutSeconds());
            }
            for (var task : definition.tasks()) {
                for (String prerequisite : task.dependsOn()) {
                    jdbc.update("INSERT INTO dependency VALUES (?, ?, ?)", runId, task.id(), prerequisite);
                }
            }
            RunView run = get(tenant, runId);
            if (definition.tasks().isEmpty()) {
                finish(runId, RunStatus.SUCCEEDED, now);
            } else {
                jdbc.update("UPDATE workflow_run SET status = 'RUNNING' WHERE id = ?", runId);
                releaseDependents(run, now);
            }
            return get(tenant, runId);
        });
    }

    public RunView get(String tenant, UUID runId) {
        return first("SELECT * FROM workflow_run WHERE id = ? AND tenant_id = ?", this::runRow, runId, tenant)
                .orElseThrow(() -> missing("Run not found"));
    }

    public List<TaskView> tasks(String tenant, UUID runId) {
        get(tenant, runId);
        return jdbc.query("SELECT * FROM task_run WHERE run_id = ? ORDER BY task_id",
                (rs, row) -> taskRow(rs, row).view(), runId);
    }

    public RunView cancel(String tenant, UUID runId) {
        return transactions.execute(status -> {
            RunView run = lockRun(runId, tenant);
            if (!run.status().terminal()) {
                cancelUnfinished(run.id(), "Run cancelled");
                finish(run.id(), RunStatus.CANCELLED, now());
            }
            return get(tenant, runId);
        });
    }

    public Optional<Lease> claim(UUID runId, String taskId, ClaimRequest request) {
        return transactions.execute(status -> {
            RunView run = lockRun(runId, null);
            TaskRow task = task(runId, taskId);
            Instant now = now();
            if (task.view().attempt() == request.attempt()
                    && request.claimId().equals(task.claimId())
                    && activeLease(task, request.workerId(), task.view().fencingToken(), now)) {
                return Optional.of(lease(run, task));
            }
            if (run.status() != RunStatus.RUNNING || task.view().status() != TaskStatus.READY
                    || task.view().attempt() + 1 != request.attempt()) {
                return Optional.empty();
            }

            Instant deadline = now.plusSeconds(task.timeoutSeconds());
            jdbc.update("""
                    UPDATE task_run SET status = 'RUNNING', attempt = attempt + 1, fencing_token = fencing_token + 1,
                                        worker_id = ?, claim_id = ?, lease_until = ?, deadline_at = ?
                    WHERE run_id = ? AND task_id = ?
                    """, request.workerId(), request.claimId(), time(leaseUntil(now, deadline)),
                    time(deadline), runId, taskId);
            return Optional.of(lease(run, task(runId, taskId)));
        });
    }

    public Optional<Lease> heartbeat(UUID runId, String taskId, LeaseRequest request) {
        return transactions.execute(status -> {
            RunView run = lockRun(runId, null);
            TaskRow task = task(runId, taskId);
            Instant now = now();
            if (!activeLease(task, request.workerId(), request.fencingToken(), now)) {
                return Optional.empty();
            }
            jdbc.update("UPDATE task_run SET lease_until = ? WHERE run_id = ? AND task_id = ?",
                    time(leaseUntil(now, task.deadline())), runId, taskId);
            return Optional.of(lease(run, task(runId, taskId)));
        });
    }

    public boolean complete(UUID runId, String taskId, Completion request) {
        return Boolean.TRUE.equals(transactions.execute(status -> {
            RunView run = lockRun(runId, null);
            TaskRow task = task(runId, taskId);
            String body = json(request);
            var receipt = first("""
                    SELECT body = CAST(? AS jsonb) AS matched FROM task_completion
                    WHERE run_id = ? AND task_id = ? AND fencing_token = ?
                    """, (rs, row) -> rs.getBoolean("matched"), body, runId, taskId, request.fencingToken());
            if (receipt.isPresent()) {
                return receipt.get();
            }

            Instant now = now();
            if (!activeLease(task, request.workerId(), request.fencingToken(), now)) {
                return false;
            }
            jdbc.update("""
                    INSERT INTO task_completion VALUES (?, ?, ?, CAST(? AS jsonb))
                    """, runId, taskId, request.fencingToken(), body);
            if (request.outcome() == Outcome.SUCCEEDED) {
                closeTask(runId, taskId, TaskStatus.SUCCEEDED, null, request.output(), null);
                releaseDependents(run, now);
                if (Boolean.TRUE.equals(jdbc.queryForObject("""
                        SELECT NOT EXISTS (SELECT FROM task_run WHERE run_id = ? AND status <> 'SUCCEEDED')
                        """, Boolean.class, runId))) {
                    finish(runId, RunStatus.SUCCEEDED, now);
                }
            } else {
                failedAttempt(run, task, request.outcome() == Outcome.RETRYABLE_FAILURE, request.error(), now);
            }
            return true;
        }));
    }

    public void recoverDue(int batchSize) {
        List<UUID> runs = jdbc.queryForList("""
                SELECT DISTINCT run_id FROM (
                    SELECT run_id FROM task_run WHERE status = 'RUNNING' AND lease_until <= clock_timestamp()
                    UNION ALL
                    SELECT run_id FROM task_run WHERE status = 'RETRY_WAIT' AND next_retry_at <= clock_timestamp()
                ) due ORDER BY run_id LIMIT ?
                """, UUID.class, batchSize);
        for (UUID runId : runs) {
            transactions.executeWithoutResult(status -> recoverRun(lockRun(runId, null)));
        }
    }

    private void recoverRun(RunView run) {
        if (run.status().terminal()) {
            return;
        }
        Instant now = now();
        List<TaskRow> expired = jdbc.query("""
                SELECT * FROM task_run WHERE run_id = ? AND status = 'RUNNING' AND lease_until <= ?
                ORDER BY task_id
                """, this::taskRow, run.id(), time(now));
        for (TaskRow task : expired) {
            String reason = !task.deadline().isAfter(now) ? "Task deadline exceeded" : "Worker lease expired";
            if (failedAttempt(run, task, true, reason, now)) {
                return;
            }
        }

        List<TaskRow> retries = jdbc.query("""
                UPDATE task_run SET status = 'READY', next_retry_at = NULL
                WHERE run_id = ? AND status = 'RETRY_WAIT' AND next_retry_at <= ? RETURNING *
                """, this::taskRow, run.id(), time(now));
        for (TaskRow task : retries) {
            enqueue(run, task.view(), EventType.DISPATCH, task.view().attempt() + 1, now, null);
        }
    }

    public boolean publishOne(Consumer<TaskEvent> publisher) {
        return Boolean.TRUE.equals(transactions.execute(status -> {
            var event = first("""
                    SELECT payload FROM outbox WHERE published_at IS NULL
                    ORDER BY sequence_id LIMIT 1 FOR UPDATE SKIP LOCKED
                    """, (rs, row) -> read(rs.getString(1), TaskEvent.class));
            if (event.isEmpty()) {
                return false;
            }
            publisher.accept(event.get());
            jdbc.update("UPDATE outbox SET published_at = clock_timestamp() WHERE event_id = ?", event.get().eventId());
            return true;
        }));
    }

    public List<Map<String, Object>> runCounts() {
        return jdbc.queryForList("SELECT status, count(*) AS count FROM workflow_run GROUP BY status ORDER BY status");
    }

    public List<Map<String, Object>> taskCounts() {
        return jdbc.queryForList("SELECT status, count(*) AS count FROM task_run GROUP BY status ORDER BY status");
    }

    public long outboxBacklog() {
        return jdbc.queryForObject("SELECT count(*) FROM outbox WHERE published_at IS NULL", Long.class);
    }

    private void lockTenant(String tenant) {
        jdbc.update("INSERT INTO tenant_guard VALUES (?) ON CONFLICT DO NOTHING", tenant);
        jdbc.queryForObject("SELECT tenant_id FROM tenant_guard WHERE tenant_id = ? FOR UPDATE", String.class, tenant);
    }

    private RunView lockRun(UUID runId, String tenant) {
        if (tenant == null) {
            return first("SELECT * FROM workflow_run WHERE id = ? FOR UPDATE", this::runRow, runId)
                    .orElseThrow(() -> missing("Run not found"));
        }
        return first("SELECT * FROM workflow_run WHERE id = ? AND tenant_id = ? FOR UPDATE", this::runRow, runId, tenant)
                .orElseThrow(() -> missing("Run not found"));
    }

    private TaskRow task(UUID runId, String taskId) {
        return first("SELECT * FROM task_run WHERE run_id = ? AND task_id = ?", this::taskRow, runId, taskId)
                .orElseThrow(() -> missing("Task not found"));
    }

    private boolean activeLease(TaskRow task, String workerId, long token, Instant now) {
        TaskView view = task.view();
        return view.status() == TaskStatus.RUNNING && view.fencingToken() == token
                && workerId.equals(task.workerId()) && view.leaseExpiresAt().isAfter(now);
    }

    private Lease lease(RunView run, TaskRow task) {
        TaskView view = task.view();
        return new Lease(run.id(), view.id(), view.handler(), view.attempt(), view.fencingToken(),
                view.leaseExpiresAt(), task.deadline(), run.correlationId(), run.input());
    }

    private Instant leaseUntil(Instant now, Instant deadline) {
        Instant candidate = now.plusSeconds(leaseSeconds);
        return candidate.isBefore(deadline) ? candidate : deadline;
    }

    private void releaseDependents(RunView run, Instant now) {
        List<TaskRow> ready = jdbc.query("""
                UPDATE task_run t SET status = 'READY'
                WHERE t.run_id = ? AND t.status = 'PENDING' AND NOT EXISTS (
                    SELECT FROM dependency d
                    JOIN task_run parent ON parent.run_id = d.run_id AND parent.task_id = d.prerequisite_id
                    WHERE d.run_id = t.run_id AND d.task_id = t.task_id AND parent.status <> 'SUCCEEDED'
                ) RETURNING t.*
                """, this::taskRow, run.id());
        for (TaskRow task : ready) {
            enqueue(run, task.view(), EventType.DISPATCH, 1, now, null);
        }
    }

    private boolean failedAttempt(RunView run, TaskRow task, boolean retryable, String reason, Instant now) {
        TaskView view = task.view();
        if (retryable && view.attempt() < view.maxAttempts()) {
            long cap = Math.min(30_000, 400L << (view.attempt() - 1));
            long delay = ThreadLocalRandom.current().nextLong(cap / 2, cap + 1);
            closeTask(run.id(), view.id(), TaskStatus.RETRY_WAIT, now.plus(Duration.ofMillis(delay)), null, reason);
            return false;
        }
        closeTask(run.id(), view.id(), TaskStatus.FAILED, null, null, reason);
        enqueue(run, view, EventType.DEAD_LETTER, view.attempt(), now, reason);
        cancelUnfinished(run.id(), "Another task failed");
        finish(run.id(), RunStatus.FAILED, now);
        return true;
    }

    private void closeTask(UUID runId, String taskId, TaskStatus status, Instant retry, JsonNode output, String reason) {
        jdbc.update("""
                UPDATE task_run SET status = ?, lease_until = NULL, deadline_at = NULL, worker_id = NULL,
                                    claim_id = NULL, next_retry_at = ?, output = CAST(? AS jsonb), error = ?
                WHERE run_id = ? AND task_id = ?
                """, status.name(), time(retry), output == null ? null : json(output), reason, runId, taskId);
    }

    private void cancelUnfinished(UUID runId, String reason) {
        jdbc.update("""
                UPDATE task_run SET status = 'CANCELLED', worker_id = NULL, lease_until = NULL,
                                    deadline_at = NULL, claim_id = NULL, next_retry_at = NULL, error = ?
                WHERE run_id = ? AND status IN ('PENDING','READY','RUNNING','RETRY_WAIT')
                """, reason, runId);
    }

    private void finish(UUID runId, RunStatus status, Instant now) {
        jdbc.update("UPDATE workflow_run SET status = ?, finished_at = ? WHERE id = ?",
                status.name(), time(now), runId);
    }

    private void enqueue(RunView run, TaskView task, EventType type, int attempt, Instant now, String reason) {
        var event = new TaskEvent(UUID.randomUUID(), dev.flowforge.core.Protocol.SCHEMA_VERSION, run.tenantId(),
                run.id(), task.id(), attempt, run.correlationId(), now, type, reason, run.traceparent());
        jdbc.update("""
                INSERT INTO outbox (event_id, aggregate_id, payload, created_at) VALUES (?, ?, CAST(? AS jsonb), ?)
                """, event.eventId(), run.id(), json(event), time(now));
    }

    private Instant now() {
        return jdbc.queryForObject("SELECT clock_timestamp()", OffsetDateTime.class).toInstant();
    }

    private RunView runRow(ResultSet rs, int row) throws SQLException {
        return new RunView(uuid(rs, "id"), uuid(rs, "workflow_id"), rs.getInt("definition_version"),
                rs.getString("tenant_id"), RunStatus.valueOf(rs.getString("status")),
                read(rs.getString("input"), JsonNode.class), uuid(rs, "correlation_id"),
                instant(rs, "created_at"), instant(rs, "finished_at"), rs.getString("traceparent"));
    }

    private TaskRow taskRow(ResultSet rs, int row) throws SQLException {
        return new TaskRow(new TaskView(rs.getString("task_id"), rs.getString("handler"),
                TaskStatus.valueOf(rs.getString("status")), rs.getInt("attempt"), rs.getInt("max_attempts"),
                instant(rs, "lease_until"), rs.getLong("fencing_token"), instant(rs, "next_retry_at"),
                read(rs.getString("output"), JsonNode.class), rs.getString("error")),
                rs.getString("worker_id"), uuid(rs, "claim_id"), instant(rs, "deadline_at"),
                rs.getInt("timeout_seconds"));
    }

    private <T> Optional<T> first(String sql, RowMapper<T> row, Object... args) {
        return jdbc.query(sql, row, args).stream().findFirst();
    }

    private String json(Object value) {
        try {
            return mapper.writeValueAsString(value);
        } catch (JsonProcessingException e) {
            throw new IllegalStateException("Unable to serialize workflow data", e);
        }
    }

    private <T> T read(String value, Class<T> type) {
        if (value == null) {
            return null;
        }
        try {
            return mapper.readValue(value, type);
        } catch (JsonProcessingException e) {
            throw new IllegalStateException("Unable to read stored workflow data", e);
        }
    }

    private static UUID uuid(ResultSet rs, String column) throws SQLException {
        return rs.getObject(column, UUID.class);
    }

    private static Instant instant(ResultSet rs, String column) throws SQLException {
        Timestamp ts = rs.getTimestamp(column);
        return ts == null ? null : ts.toInstant();
    }

    private static Timestamp time(Instant instant) {
        return instant == null ? null : Timestamp.from(instant);
    }

    private static StoreFailure missing(String message) {
        return new StoreFailure(Problem.NOT_FOUND, message);
    }

    private record TaskRow(TaskView view, String workerId, UUID claimId, Instant deadline, int timeoutSeconds) {}

    public enum Problem { NOT_FOUND, CONFLICT, RATE_LIMITED }

    public static final class StoreFailure extends RuntimeException {
        private final Problem problem;

        public StoreFailure(Problem problem, String message) {
            super(message);
            this.problem = problem;
        }

        public Problem problem() {
            return problem;
        }
    }
}
