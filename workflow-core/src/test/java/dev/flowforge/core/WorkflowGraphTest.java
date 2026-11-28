package dev.flowforge.core;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.util.List;
import org.junit.jupiter.api.Test;

class WorkflowGraphTest {
    @Test
    void ordersDiamondAndDisconnectedTasks() {
        var workflow = workflow(
                task("ship", "pay", "reserve"),
                task("pay", "validate"),
                task("reserve", "validate"),
                task("validate"),
                task("audit")
        );

        assertEquals(List.of("validate", "audit", "pay", "reserve", "ship"),
                WorkflowGraph.executionOrder(workflow));
    }

    @Test
    void acceptsEmptyGraph() {
        assertEquals(List.of(), WorkflowGraph.executionOrder(workflow()));
    }

    @Test
    void rejectsDuplicateTaskIds() {
        assertThrows(IllegalArgumentException.class,
                () -> WorkflowGraph.executionOrder(workflow(task("pay"), task("pay"))));
    }

    @Test
    void rejectsUnknownDependencies() {
        assertThrows(IllegalArgumentException.class,
                () -> WorkflowGraph.executionOrder(workflow(task("pay", "missing"))));
    }

    @Test
    void rejectsCyclesIncludingSelfDependencies() {
        assertThrows(IllegalArgumentException.class,
                () -> WorkflowGraph.executionOrder(workflow(task("a", "b"), task("b", "a"))));
        assertThrows(IllegalArgumentException.class,
                () -> WorkflowGraph.executionOrder(workflow(task("a", "a"))));
    }

    @Test
    void rejectsDuplicateDependencies() {
        assertThrows(IllegalArgumentException.class, () -> task("ship", "pay", "pay"));
    }

    private static WorkflowDefinition workflow(TaskDefinition... tasks) {
        return new WorkflowDefinition("order", List.of(tasks));
    }

    private static TaskDefinition task(String id, String... dependencies) {
        return new TaskDefinition(id, List.of(dependencies));
    }
}
