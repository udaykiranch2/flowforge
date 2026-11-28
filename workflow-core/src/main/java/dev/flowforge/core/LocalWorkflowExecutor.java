package dev.flowforge.core;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Executors;
import java.util.concurrent.Semaphore;

public final class LocalWorkflowExecutor {
    private final Map<String, Runnable> handlers;

    public LocalWorkflowExecutor(Map<String, Runnable> handlers) {
        this.handlers = Map.copyOf(handlers);
    }

    public void execute(WorkflowDefinition workflow) {
        for (String taskId : validatedOrder(workflow)) {
            handlers.get(taskId).run();
        }
    }

    public void executeParallel(WorkflowDefinition workflow, int parallelism) {
        if (parallelism < 1) {
            throw new IllegalArgumentException("Parallelism must be positive");
        }
        List<String> order = validatedOrder(workflow);
        Map<String, TaskDefinition> tasks = new HashMap<>();
        for (TaskDefinition task : workflow.tasks()) {
            tasks.put(task.id(), task);
        }

        var permits = new Semaphore(parallelism);
        Map<String, CompletableFuture<Void>> completions = new HashMap<>();
        try (var executor = Executors.newVirtualThreadPerTaskExecutor()) {
            for (String taskId : order) {
                var prerequisites = tasks.get(taskId).dependsOn().stream()
                        .map(completions::get).toArray(CompletableFuture<?>[]::new);
                var task = CompletableFuture.allOf(prerequisites).thenRunAsync(() -> {
                    permits.acquireUninterruptibly();
                    try {
                        handlers.get(taskId).run();
                    } finally {
                        permits.release();
                    }
                }, executor);
                completions.put(taskId, task);
            }
            CompletableFuture.allOf(completions.values().toArray(CompletableFuture<?>[]::new)).join();
        }
    }

    private List<String> validatedOrder(WorkflowDefinition workflow) {
        List<String> order = WorkflowGraph.executionOrder(workflow);
        for (String taskId : order) {
            if (!handlers.containsKey(taskId)) {
                throw new IllegalArgumentException("Missing handler for task " + taskId);
            }
        }
        return order;
    }
}
