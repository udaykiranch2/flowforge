package dev.flowforge.core;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;

class LocalWorkflowExecutorTest {
    private final List<String> calls = new ArrayList<>();
    private final WorkflowDefinition workflow = new WorkflowDefinition("order", List.of(
            new TaskDefinition("ship", List.of("pay")),
            new TaskDefinition("pay", List.of())
    ));

    @Test
    void runsPrerequisitesBeforeTheirDependents() {
        var executor = new LocalWorkflowExecutor(Map.of(
                "ship", () -> calls.add("ship"),
                "pay", () -> calls.add("pay")
        ));

        executor.execute(workflow);

        assertEquals(List.of("pay", "ship"), calls);
    }

    @Test
    void validatesHandlersBeforeExecution() {
        var executor = new LocalWorkflowExecutor(Map.of("pay", () -> calls.add("pay")));

        assertThrows(IllegalArgumentException.class, () -> executor.execute(workflow));
        assertEquals(List.of(), calls);
    }

    @Test
    void stopsWhenAHandlerFails() {
        var executor = new LocalWorkflowExecutor(Map.of(
                "ship", () -> calls.add("ship"),
                "pay", () -> {
                    calls.add("pay");
                    throw new IllegalStateException("Payment declined");
                }
        ));

        assertThrows(IllegalStateException.class, () -> executor.execute(workflow));
        assertEquals(List.of("pay"), calls);
    }
}
