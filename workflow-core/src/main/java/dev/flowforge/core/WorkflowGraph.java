package dev.flowforge.core;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

public final class WorkflowGraph {
    private WorkflowGraph() {}

    public static List<String> executionOrder(WorkflowDefinition workflow) {
        Map<String, Integer> indegree = new LinkedHashMap<>();
        Map<String, List<String>> successors = new HashMap<>();

        for (TaskDefinition task : workflow.tasks()) {
            if (indegree.putIfAbsent(task.id(), task.dependsOn().size()) != null) {
                throw new IllegalArgumentException("Duplicate task ID " + task.id());
            }
            successors.put(task.id(), new ArrayList<>());
        }

        for (TaskDefinition task : workflow.tasks()) {
            for (String dependency : task.dependsOn()) {
                List<String> dependents = successors.get(dependency);
                if (dependents == null) {
                    throw new IllegalArgumentException(
                            "Task " + task.id() + " depends on unknown task " + dependency);
                }
                dependents.add(task.id());
            }
        }

        var ready = new ArrayDeque<String>();
        indegree.forEach((taskId, remaining) -> {
            if (remaining == 0) {
                ready.addLast(taskId);
            }
        });

        var order = new ArrayList<String>(indegree.size());
        while (!ready.isEmpty()) {
            String taskId = ready.removeFirst();
            order.add(taskId);
            for (String successor : successors.get(taskId)) {
                int remaining = indegree.compute(successor, (id, count) -> count - 1);
                if (remaining == 0) {
                    ready.addLast(successor);
                }
            }
        }

        if (order.size() != indegree.size()) {
            throw new IllegalArgumentException("Workflow contains a dependency cycle");
        }
        return List.copyOf(order);
    }
}
