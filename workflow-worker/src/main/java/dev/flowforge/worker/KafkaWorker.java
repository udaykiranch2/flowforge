package dev.flowforge.worker;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import dev.flowforge.core.Protocol;
import dev.flowforge.core.Protocol.*;
import dev.flowforge.messaging.KafkaTransport;
import dev.flowforge.messaging.WorkflowTracing;
import io.opentelemetry.api.trace.SpanKind;
import io.opentelemetry.context.Context;
import java.io.IOException;
import java.time.Duration;
import java.time.Instant;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.KafkaException;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.WakeupException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public final class KafkaWorker implements AutoCloseable {
    private static final Logger LOG = LoggerFactory.getLogger(KafkaWorker.class);
    private final String bootstrap;
    private final String workerId;
    private final int capacity;
    private final int heartbeatMs;
    private final EngineClient client;
    private final WorkflowTracing tracing;
    private final Semaphore slots;
    private final ObjectMapper mapper = KafkaTransport.mapper();
    private final TaskHandlers handlers = new TaskHandlers();
    private final ExecutorService execution = Executors.newVirtualThreadPerTaskExecutor();
    private final ScheduledExecutorService heartbeatTimer = Executors.newSingleThreadScheduledExecutor();
    private final ExecutorService heartbeatRequests = Executors.newVirtualThreadPerTaskExecutor();
    private final AtomicBoolean closing = new AtomicBoolean();
    private volatile KafkaConsumer<String, String> consumer;

    KafkaWorker(String bootstrap, String workerId, int capacity, int heartbeatMs, EngineClient client,
                WorkflowTracing tracing) {
        if (capacity < 1 || capacity > 128 || heartbeatMs < 100
                || !workerId.matches("[a-zA-Z0-9][a-zA-Z0-9_.-]{0,127}")) {
            throw new IllegalArgumentException("Invalid worker ID, concurrency or heartbeat interval");
        }
        this.bootstrap = bootstrap;
        this.workerId = workerId;
        this.capacity = capacity;
        this.heartbeatMs = heartbeatMs;
        this.client = client;
        this.tracing = tracing;
        this.slots = new Semaphore(capacity);
    }

    public void run() {
        while (!closing.get()) {
            try (KafkaConsumer<String, String> current = KafkaTransport.consumer(bootstrap, capacity)) {
                consumer = current;
                current.subscribe(List.of(KafkaTransport.TASKS));
                while (!closing.get()) {
                    var assigned = current.assignment();
                    if (slots.availablePermits() == 0) {
                        current.pause(assigned);
                    } else {
                        current.resume(assigned);
                    }
                    var records = current.poll(Duration.ofMillis(250));
                    var blocked = new HashSet<TopicPartition>();
                    for (var record : records) {
                        TopicPartition partition = new TopicPartition(record.topic(), record.partition());
                        if (!blocked.contains(partition) && !handleRecord(current, partition, record)) {
                            current.seek(partition, record.offset());
                            blocked.add(partition);
                        }
                    }
                    if (!blocked.isEmpty()) {
                        Thread.sleep(150);
                    }
                }
            } catch (WakeupException e) {
                if (!closing.get()) {
                    throw e;
                }
            } catch (KafkaException e) {
                if (!closing.get()) {
                    LOG.warn("Kafka poll or commit failed; resuming from committed offsets", e);
                    if (!waitToReconnect()) {
                        return;
                    }
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return;
            } finally {
                consumer = null;
            }
        }
    }

    private boolean handleRecord(KafkaConsumer<String, String> current, TopicPartition partition,
                                 ConsumerRecord<String, String> record) throws InterruptedException {
        TaskEvent event;
        try {
            event = mapper.readValue(record.value(), TaskEvent.class);
        } catch (JsonProcessingException | IllegalArgumentException e) {
            LOG.warn("Skipping malformed Kafka record at {} offset {}", partition, record.offset());
            acknowledge(current, partition, record.offset());
            return true;
        }

        // Retain unsupported versions for a compatible worker rather than acknowledging unseen work.
        if (event != null && event.schemaVersion() != Protocol.SCHEMA_VERSION) {
            LOG.warn("Unsupported event schema {} at {} offset {}", event.schemaVersion(), partition, record.offset());
            return false;
        }
        if (event == null || event.runId() == null || event.taskId() == null || event.attempt() < 1
                || !event.taskId().matches("[a-zA-Z0-9][a-zA-Z0-9_.-]{0,79}") || event.type() != EventType.DISPATCH) {
            LOG.warn("Skipping invalid dispatch at {} offset {}", partition, record.offset());
            acknowledge(current, partition, record.offset());
            return true;
        }
        if (!slots.tryAcquire()) {
            return false;
        }

        boolean started = false;
        try (var trace = WorkflowTracing.parent(event.traceparent()).makeCurrent()) {
            UUID claimId = UUID.randomUUID();
            Optional<Lease> acquired = client.claim(event, new ClaimRequest(workerId, claimId, event.attempt()));
            if (acquired.isPresent()) {
                Lease lease = acquired.get();
                execution.submit(Context.current().wrap(() -> executeWithTrace(lease)));
                started = true;
            }
            acknowledge(current, partition, record.offset());
            return true;
        } catch (IOException e) {
            LOG.atWarn().addKeyValue("runId", event.runId()).addKeyValue("taskId", event.taskId())
                    .log("Claim not confirmed, delivery will be retried: {}", e.getMessage());
            return false;
        } finally {
            if (!started) {
                slots.release();
            }
        }
    }

    private void executeWithTrace(Lease lease) {
        var span = tracing.span("FlowForge task handler", SpanKind.CONSUMER);
        span.setAttribute("flowforge.run.id", lease.runId().toString());
        span.setAttribute("flowforge.task.id", lease.taskId());
        span.setAttribute("flowforge.attempt", lease.attempt());
        try (var trace = span.makeCurrent()) {
            execute(lease);
        } finally {
            span.end();
        }
    }

    private void execute(Lease initial) {
        Thread taskThread = Thread.currentThread();
        var lease = new AtomicReference<>(initial);
        var active = new AtomicBoolean(true);
        var heartbeatInFlight = new AtomicBoolean();
        var leaseLost = new AtomicBoolean();
        Runnable interruptTask = () -> {
            if (active.get() && leaseLost.compareAndSet(false, true)) {
                taskThread.interrupt();
            }
        };
        Context taskContext = Context.current();
        Runnable tick = () -> {
            if (!active.get()) {
                return;
            }
            if (!lease.get().leaseExpiresAt().isAfter(Instant.now())) {
                interruptTask.run();
                return;
            }
            if (heartbeatInFlight.compareAndSet(false, true)) {
                heartbeatRequests.submit(taskContext.wrap(() -> {
                    try {
                        var renewed = client.heartbeat(lease.get(), workerId);
                        if (renewed.isPresent()) {
                            lease.set(renewed.get());
                        } else {
                            interruptTask.run();
                        }
                    } catch (IOException e) {
                        LOG.debug("Heartbeat not confirmed for {} / {}", initial.runId(), initial.taskId(), e);
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                    } finally {
                        heartbeatInFlight.set(false);
                    }
                }));
            }
        };

        try {
            var pulse = heartbeatTimer.scheduleAtFixedRate(tick, heartbeatMs, heartbeatMs, TimeUnit.MILLISECONDS);
            try {
                LOG.atInfo().addKeyValue("runId", initial.runId()).addKeyValue("taskId", initial.taskId())
                        .addKeyValue("correlationId", initial.correlationId()).addKeyValue("workerId", workerId)
                        .addKeyValue("attempt", initial.attempt()).log("Task started");
                Completion completion = runHandler(initial);
                reportCompletion(lease, leaseLost, completion);
            } finally {
                active.set(false);
                pulse.cancel(false);
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        } finally {
            slots.release();
        }
    }

    private Completion runHandler(Lease lease) throws InterruptedException {
        try {
            return new Completion(workerId, lease.fencingToken(), Outcome.SUCCEEDED, handlers.execute(lease), null);
        } catch (TaskHandlers.Failure error) {
            Outcome outcome = error.retryable() ? Outcome.RETRYABLE_FAILURE : Outcome.PERMANENT_FAILURE;
            return new Completion(workerId, lease.fencingToken(), outcome, null, error.getMessage());
        } catch (RuntimeException error) {
            LOG.error("Registered task handler threw unexpectedly", error);
            return new Completion(workerId, lease.fencingToken(), Outcome.PERMANENT_FAILURE, null, "Handler error");
        }
    }

    private void reportCompletion(AtomicReference<Lease> lease, AtomicBoolean leaseLost, Completion result)
            throws InterruptedException {
        while (!closing.get() && !leaseLost.get() && lease.get().leaseExpiresAt().isAfter(Instant.now())) {
            try {
                boolean accepted = client.complete(lease.get(), result);
                LOG.atInfo().addKeyValue("runId", lease.get().runId()).addKeyValue("taskId", lease.get().taskId())
                        .addKeyValue("correlationId", lease.get().correlationId())
                        .addKeyValue("accepted", accepted).log("Task completion response");
                return;
            } catch (IOException e) {
                Thread.sleep(200);
            }
        }
    }

    private void acknowledge(KafkaConsumer<String, String> current, TopicPartition partition, long offset) {
        current.commitSync(Map.of(partition, new OffsetAndMetadata(offset + 1)), Duration.ofSeconds(5));
    }

    private boolean waitToReconnect() {
        try {
            Thread.sleep(1_000);
            return true;
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return false;
        }
    }

    @Override
    public void close() {
        if (!closing.compareAndSet(false, true)) {
            return;
        }
        KafkaConsumer<String, String> current = consumer;
        if (current != null) {
            current.wakeup();
        }
        execution.shutdownNow();
        heartbeatTimer.shutdownNow();
        heartbeatRequests.shutdownNow();
        client.close();
    }
}
