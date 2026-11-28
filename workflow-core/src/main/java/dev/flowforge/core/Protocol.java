package dev.flowforge.core;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.JsonNodeFactory;
import java.time.Instant;
import java.util.List;
import java.util.Set;
import java.util.UUID;

public final class Protocol {
    private Protocol() {}

    public static final Set<String> HANDLERS = Set.of(
            "validate-order", "process-payment", "reserve-inventory", "ship-order",
            "echo", "delay", "fail");
    public static final int SCHEMA_VERSION = 1;

    public enum RunStatus {
        PENDING, RUNNING, SUCCEEDED, FAILED, CANCELLED;
        public boolean terminal() {
            return this == SUCCEEDED || this == FAILED || this == CANCELLED;
        }
    }

    public enum TaskStatus {
        PENDING, READY, RUNNING, RETRY_WAIT, SUCCEEDED, FAILED, CANCELLED
    }

    public enum Outcome { SUCCEEDED, RETRYABLE_FAILURE, PERMANENT_FAILURE }
    public enum EventType { DISPATCH, DEAD_LETTER }

    public record DefinitionRequest(String name, List<TaskSpec> tasks) {
        public DefinitionRequest {
            name = identifier(name, "workflow name");
            tasks = List.copyOf(tasks);
            if (tasks.size() > 128) {
                throw new IllegalArgumentException("A workflow may have at most 128 tasks");
            }
            WorkflowGraph.executionOrder(new WorkflowDefinition(name, tasks.stream()
                    .map(task -> new TaskDefinition(task.id(), task.dependsOn())).toList()));
        }
    }

    public record TaskSpec(String id, List<String> dependsOn, String handler,
                           Integer maxAttempts, Integer timeoutSeconds) {
        public TaskSpec {
            id = identifier(id, "task ID");
            dependsOn = dependsOn == null ? List.of() : List.copyOf(dependsOn);
            handler = handler == null ? id : handler;
            if (!HANDLERS.contains(handler)) {
                throw new IllegalArgumentException("Unknown handler " + handler);
            }
            maxAttempts = bounded(maxAttempts, 3, 1, 10, "maxAttempts");
            timeoutSeconds = bounded(timeoutSeconds, 30, 1, 600, "timeoutSeconds");
        }
    }

    public record DefinitionView(UUID id, int version, String tenantId, String name, List<TaskSpec> tasks) {}

    public record StartRequest(Integer version, JsonNode input) {
        public StartRequest {
            if (version != null && version < 1) {
                throw new IllegalArgumentException("version must be positive");
            }
            if (input == null || input.isNull()) {
                input = JsonNodeFactory.instance.objectNode();
            }
            if (input.toString().length() > 65_536) {
                throw new IllegalArgumentException("Workflow input exceeds 64 KiB");
            }
        }
    }

    public record RunView(UUID id, UUID workflowId, int definitionVersion, String tenantId,
                          RunStatus status, JsonNode input, UUID correlationId,
                          Instant createdAt, Instant finishedAt, String traceparent) {}

    public record TaskView(String id, String handler, TaskStatus status, int attempt,
                           int maxAttempts, Instant leaseExpiresAt, long fencingToken,
                           Instant nextRetryAt, JsonNode output, String error) {}

    public record TaskEvent(UUID eventId, int schemaVersion, String tenantId, UUID runId,
                            String taskId, int attempt, UUID correlationId, Instant timestamp,
                            EventType type, String reason, String traceparent) {
        public TaskEvent withTraceparent(String traceparent) {
            return new TaskEvent(eventId, schemaVersion, tenantId, runId, taskId, attempt,
                    correlationId, timestamp, type, reason, traceparent);
        }
    }

    public record ClaimRequest(String workerId, UUID claimId, int attempt) {}
    public record LeaseRequest(String workerId, long fencingToken) {}
    public record Lease(UUID runId, String taskId, String handler, int attempt, long fencingToken,
                        Instant leaseExpiresAt, Instant deadlineAt, UUID correlationId, JsonNode input) {}
    public record Completion(String workerId, long fencingToken, Outcome outcome, JsonNode output, String error) {}

    private static int bounded(Integer value, int fallback, int min, int max, String field) {
        int result = value == null ? fallback : value;
        if (result < min || result > max) {
            throw new IllegalArgumentException(field + " must be between " + min + " and " + max);
        }
        return result;
    }

    private static String identifier(String value, String field) {
        if (value == null || !value.matches("[a-zA-Z0-9][a-zA-Z0-9_.-]{0,79}")) {
            throw new IllegalArgumentException("Invalid " + field);
        }
        return value;
    }
}
