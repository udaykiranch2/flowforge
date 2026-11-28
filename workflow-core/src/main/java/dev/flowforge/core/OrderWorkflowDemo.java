package dev.flowforge.core;

import java.util.HashMap;
import java.util.List;
import java.util.Map;

public final class OrderWorkflowDemo {
    private OrderWorkflowDemo() {}

    public static void main(String[] args) {
        var workflow = new WorkflowDefinition("order-processing", List.of(
                new TaskDefinition("validate-order", List.of()),
                new TaskDefinition("process-payment", List.of("validate-order")),
                new TaskDefinition("reserve-inventory", List.of("validate-order")),
                new TaskDefinition("ship-order", List.of("process-payment", "reserve-inventory"))
        ));

        Map<String, Runnable> handlers = new HashMap<>();
        for (TaskDefinition task : workflow.tasks()) {
            handlers.put(task.id(), () -> System.out.println("Completed " + task.id()));
        }
        new LocalWorkflowExecutor(handlers).execute(workflow);
    }
}
