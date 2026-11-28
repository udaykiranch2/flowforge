package dev.flowforge.core;

import java.util.HashSet;
import java.util.List;
import java.util.Objects;

public record TaskDefinition(String id, List<String> dependsOn) {
    public TaskDefinition {
        if (Objects.requireNonNull(id, "id").isBlank()) {
            throw new IllegalArgumentException("Task ID must not be blank");
        }

        dependsOn = List.copyOf(dependsOn);
        if (new HashSet<>(dependsOn).size() != dependsOn.size()) {
            throw new IllegalArgumentException("Duplicate dependency for task " + id);
        }
    }
}
