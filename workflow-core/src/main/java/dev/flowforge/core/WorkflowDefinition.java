package dev.flowforge.core;

import java.util.List;
import java.util.Objects;

public record WorkflowDefinition(String name, List<TaskDefinition> tasks) {
    public WorkflowDefinition {
        if (Objects.requireNonNull(name, "name").isBlank()) {
            throw new IllegalArgumentException("Workflow name must not be blank");
        }

        tasks = List.copyOf(tasks);
    }
}
