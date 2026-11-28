package dev.flowforge.messaging;

import static org.junit.jupiter.api.Assertions.*;

import io.opentelemetry.api.trace.SpanKind;
import org.junit.jupiter.api.Test;

class WorkflowTracingTest {
    @Test
    void propagatesTraceBetweenApiAndWorker() {
        try (var api = new WorkflowTracing("api", false); var worker = new WorkflowTracing("worker", false)) {
            var root = api.span("submit", SpanKind.SERVER);
            String traceparent;
            try (var current = root.makeCurrent()) {
                traceparent = WorkflowTracing.header();
                assertNotNull(traceparent);
            } finally {
                root.end();
            }
            try (var parent = WorkflowTracing.parent(traceparent).makeCurrent()) {
                var task = worker.span("execute", SpanKind.CONSUMER);
                assertEquals(root.getSpanContext().getTraceId(), task.getSpanContext().getTraceId());
                assertNotEquals(root.getSpanContext().getSpanId(), task.getSpanContext().getSpanId());
                task.end();
            }
        }
    }
}
