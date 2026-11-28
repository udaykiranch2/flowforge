package dev.flowforge.api;

import dev.flowforge.core.Protocol.TaskEvent;
import dev.flowforge.messaging.KafkaTransport;
import dev.flowforge.messaging.WorkflowTracing;
import io.opentelemetry.api.trace.SpanKind;
import io.opentelemetry.api.trace.StatusCode;
import dev.flowforge.persistence.WorkflowStore;
import java.util.concurrent.atomic.LongAdder;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

@Component
public class ScheduledWork {
    private static final Logger LOG = LoggerFactory.getLogger(ScheduledWork.class);
    private final WorkflowStore store;
    private final KafkaTransport transport;
    private final WorkflowTracing tracing;
    private final LongAdder published = new LongAdder();
    private final LongAdder errors = new LongAdder();

    public ScheduledWork(WorkflowStore store, ObjectProvider<KafkaTransport> transports, WorkflowTracing tracing) {
        this.tracing = tracing;
        this.store = store;
        this.transport = transports.getIfAvailable();
    }

    @Scheduled(fixedDelayString = "${flowforge.recovery-ms}")
    void recover() {
        store.recoverDue(64);
    }

    @Scheduled(fixedDelayString = "${flowforge.outbox-ms}")
    void publish() {
        if (transport == null) {
            return;
        }
        try {
            for (int i = 0; i < 64 && store.publishOne(this::publishEvent); i++) {
                published.increment();
            }
        } catch (RuntimeException error) {
            errors.increment();
            LOG.warn("Outbox publish failed; the event will be retried", error);
        }
    }

    private void publishEvent(TaskEvent event) {
        try (var parent = WorkflowTracing.parent(event.traceparent()).makeCurrent()) {
            var span = tracing.span("FlowForge outbox publish", SpanKind.PRODUCER);
            span.setAttribute("flowforge.run.id", event.runId().toString());
            span.setAttribute("flowforge.task.id", event.taskId());
            span.setAttribute("flowforge.event.type", event.type().name());
            try (var current = span.makeCurrent()) {
                transport.publish(event.withTraceparent(WorkflowTracing.header()));
            } catch (RuntimeException failure) {
                span.recordException(failure).setStatus(StatusCode.ERROR);
                throw failure;
            } finally {
                span.end();
            }
        }
    }

    long published() {
        return published.sum();
    }

    long errors() {
        return errors.sum();
    }
}
