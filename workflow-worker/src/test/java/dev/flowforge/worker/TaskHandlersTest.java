package dev.flowforge.worker;

import static org.junit.jupiter.api.Assertions.*;

import dev.flowforge.core.Protocol.Lease;
import dev.flowforge.messaging.KafkaTransport;
import java.time.Instant;
import java.util.UUID;
import org.junit.jupiter.api.Test;

class TaskHandlersTest {
    @Test
    void usesSameEffectKeyAcrossAttemptsAndClassifiesFailure() throws Exception {
        var handlers = new TaskHandlers();
        var runId = UUID.randomUUID();
        var correlation = UUID.randomUUID();
        var input = KafkaTransport.mapper().readTree("""
                {"taskOptions":{"pay":{"failUntilAttempt":1}}}
                """);
        var first = new Lease(runId, "pay", "process-payment", 1, 1,
                Instant.MAX, Instant.MAX, correlation, input);
        var second = new Lease(runId, "pay", "process-payment", 2, 2,
                Instant.MAX, Instant.MAX, correlation, input);
        var failure = assertThrows(TaskHandlers.Failure.class, () -> handlers.execute(first));
        assertTrue(failure.retryable());
        assertEquals(runId + ":pay", handlers.execute(second).get("effectKey").asText());
        assertEquals(2, handlers.execute(second).get("attempt").asInt());
    }
}
