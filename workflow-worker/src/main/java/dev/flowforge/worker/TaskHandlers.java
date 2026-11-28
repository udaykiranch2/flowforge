package dev.flowforge.worker;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.JsonNodeFactory;
import dev.flowforge.core.Protocol.Lease;

final class TaskHandlers {
    JsonNode execute(Lease lease) throws InterruptedException, Failure {
        JsonNode taskInput = lease.input().path("taskOptions").path(lease.taskId());
        long delayMs = taskInput.path("delayMs").asLong("delay".equals(lease.handler()) ? 1_000 : 0);
        if (delayMs < 0 || delayMs > 600_000) {
            throw new Failure("Invalid handler delay", false);
        }
        if (delayMs > 0) {
            Thread.sleep(delayMs);
        }

        if (taskInput.path("permanentFailure").asBoolean() || "fail".equals(lease.handler())) {
            throw new Failure("Synthetic permanent failure", false);
        }
        if (lease.attempt() <= taskInput.path("failUntilAttempt").asInt()) {
            throw new Failure("Synthetic transient failure", true);
        }

        return JsonNodeFactory.instance.objectNode()
                .put("taskId", lease.taskId())
                .put("handler", lease.handler())
                .put("attempt", lease.attempt())
                .put("effectKey", lease.runId() + ":" + lease.taskId());
    }

    static final class Failure extends Exception {
        private final boolean retryable;

        Failure(String message, boolean retryable) {
            super(message);
            this.retryable = retryable;
        }

        boolean retryable() {
            return retryable;
        }
    }
}
