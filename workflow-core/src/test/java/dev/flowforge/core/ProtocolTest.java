package dev.flowforge.core;

import static org.junit.jupiter.api.Assertions.*;

import com.fasterxml.jackson.databind.ObjectMapper;
import dev.flowforge.core.Protocol.DefinitionRequest;
import dev.flowforge.core.Protocol.TaskSpec;
import java.util.List;
import org.junit.jupiter.api.Test;

class ProtocolTest {
    @Test
    void readsMasterPlanExampleAndAppliesPolicyDefaults() throws Exception {
        var definition = new ObjectMapper().readValue("""
                {"name":"order-processing","tasks":[
                  {"id":"validate-order","dependsOn":[]},
                  {"id":"process-payment","dependsOn":["validate-order"]},
                  {"id":"reserve-inventory","dependsOn":["validate-order"]},
                  {"id":"ship-order","dependsOn":["process-payment","reserve-inventory"]}
                ]}
                """, DefinitionRequest.class);

        var shipping = definition.tasks().getLast();
        assertEquals("ship-order", shipping.handler());
        assertEquals(3, shipping.maxAttempts());
        assertEquals(30, shipping.timeoutSeconds());
    }

    @Test
    void rejectsUnregisteredHandlersAndOutOfRangePolicies() {
        assertThrows(IllegalArgumentException.class, () -> new TaskSpec("task", List.of(), "missing", 3, 5));
        assertThrows(IllegalArgumentException.class, () -> new TaskSpec("task", List.of(), "echo", 11, 5));
        assertThrows(IllegalArgumentException.class, () -> new TaskSpec("task", List.of(), "echo", 3, 0));
    }

    @Test
    void rejectsInvalidGraphsBeforePersistence() {
        assertThrows(IllegalArgumentException.class, () -> new DefinitionRequest("test",
                List.of(new TaskSpec("a", List.of("b"), "echo", 1, 5),
                        new TaskSpec("b", List.of("a"), "echo", 1, 5))));
    }
}
