package dev.flowforge.core;

import static org.junit.jupiter.api.Assertions.*;

import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import org.junit.jupiter.api.Test;

class ParallelWorkflowTest {
    private final WorkflowDefinition workflow = new WorkflowDefinition("diamond", List.of(
            new TaskDefinition("start", List.of()),
            new TaskDefinition("branch-a", List.of("start")),
            new TaskDefinition("branch-b", List.of("start")),
            new TaskDefinition("finish", List.of("branch-a", "branch-b"))
    ));

    @Test
    void runsIndependentBranchesTogetherAndWaitsForBoth() {
        var started = new CountDownLatch(2);
        var finished = new CountDownLatch(2);
        var joined = new AtomicBoolean();
        Runnable branch = () -> {
            started.countDown();
            try {
                assertTrue(started.await(3, TimeUnit.SECONDS));
                finished.countDown();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                fail(e);
            }
        };
        var executor = new LocalWorkflowExecutor(Map.of("start", () -> {}, "branch-a", branch,
                "branch-b", branch, "finish", () -> joined.set(finished.getCount() == 0)));

        executor.executeParallel(workflow, 2);

        assertTrue(joined.get());
    }

    @Test
    void doesNotStartSuccessorsOfFailedTasks() {
        var reachedJoin = new AtomicBoolean();
        var executor = new LocalWorkflowExecutor(Map.of(
                "start", () -> {}, "branch-a", () -> { throw new IllegalStateException("failed"); },
                "branch-b", () -> {}, "finish", () -> reachedJoin.set(true)));

        assertThrows(CompletionException.class, () -> executor.executeParallel(workflow, 2));
        assertFalse(reachedJoin.get());
    }
}
