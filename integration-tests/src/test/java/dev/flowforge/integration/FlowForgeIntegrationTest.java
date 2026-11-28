package dev.flowforge.integration;

import static org.junit.jupiter.api.Assertions.*;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import dev.flowforge.api.FlowForgeApplication;
import dev.flowforge.core.Protocol;
import dev.flowforge.core.Protocol.EventType;
import dev.flowforge.core.Protocol.TaskEvent;
import dev.flowforge.messaging.KafkaTransport;
import dev.flowforge.persistence.WorkflowStore;
import java.util.concurrent.atomic.AtomicReference;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.serialization.StringDeserializer;
import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.function.Supplier;
import org.junit.jupiter.api.Test;
import org.springframework.boot.web.servlet.context.ServletWebServerApplicationContext;

class FlowForgeIntegrationTest {
    private static final String JDBC = System.getenv("FLOWFORGE_IT_JDBC_URL");
    private static final String KAFKA = System.getenv("FLOWFORGE_IT_KAFKA");
    private static final ObjectMapper JSON = KafkaTransport.mapper();

    @Test
    void persistsVersionsAndIdempotencyAndRejectsCrossTenantOrStaleWorker() throws Exception {
        assumeTrue(JDBC != null, "Set FLOWFORGE_IT_JDBC_URL to run the PostgreSQL integration tests");
        var credentials = new Credentials();
        String workflowId;
        String runId;
        String internal;
        String originalCompletion;

        try (var api = new Api(credentials, false, 2)) {
            var definition = api.create("order-graph",List.of(task("pay", "echo", List.of(), 3, 20),
                    task("ship", "echo", List.of("pay"), 3, 20)));
            workflowId = definition.get("id").asText();
            runId = api.start(workflowId, "same-key", Map.of("input", Map.of("orderId", "A-01"))).get("id").asText();
            assertEquals("READY", api.task(runId, "pay").get("status").asText());
            assertEquals("PENDING", api.task(runId, "ship").get("status").asText());

            var store = api.context.getBean(WorkflowStore.class);
            var unconfirmed = new AtomicReference<TaskEvent>();
            assertThrows(IllegalStateException.class, () -> store.publishOne(event -> {
                unconfirmed.set(event);
                throw new IllegalStateException("Synthetic broker outage");
            }));
            assertTrue(store.publishOne(event -> assertEquals(unconfirmed.get().eventId(), event.eventId())));

            assertEquals(401, api.get("/runs/" + runId, null).statusCode());
            assertEquals(404, api.get("/runs/" + runId, credentials.other).statusCode());
            assertEquals(404, api.get("/runs/" + runId + "/tasks", credentials.other).statusCode());
            assertEquals(404, api.post("/runs/" + runId + "/cancel", "{}", credentials.other, null).statusCode());
            assertEquals(404, api.post("/workflows/" + workflowId + "/runs", "{}", credentials.other, null).statusCode());

            var second = api.create("order-graph", List.of(task("pay", "echo", List.of(), 3, 20)));
            assertEquals(workflowId, second.get("id").asText());
            assertEquals(2, second.get("version").asInt());
            var original = api.start(workflowId, "same-key", Map.of("input", Map.of("orderId", "A-01")));
            assertEquals(runId, original.get("id").asText());
            assertEquals(1, original.get("definitionVersion").asInt());
            assertEquals(409, api.post("/workflows/" + workflowId + "/runs", "{\"input\":{\"orderId\":\"changed\"}}",
                    credentials.tenant, "same-key").statusCode());

            internal = "/internal/runs/" + runId + "/tasks/pay/";
            assertEquals(401, api.post(internal + "claim", "{}", credentials.tenant, null).statusCode());
            try (var candidates = Executors.newFixedThreadPool(2)) {
                var one = candidates.submit(() -> api.worker(internal + "claim", claim("worker-a", 1)));
                var two = candidates.submit(() -> api.worker(internal + "claim", claim("worker-b", 1)));
                var replies = List.of(one.get(10, TimeUnit.SECONDS), two.get(10, TimeUnit.SECONDS));
                assertEquals(List.of(200, 204), replies.stream().map(HttpResponse::statusCode).sorted().toList());
                var winner = replies.stream().filter(reply -> reply.statusCode() == 200).findFirst().orElseThrow();
                String owner = replies.getFirst() == winner ? "worker-a" : "worker-b";
                originalCompletion = completion(owner, body(winner, 200).get("fencingToken").asLong());
            }
        }

        try (var restarted = new Api(credentials, false, 2)) {
            assertEquals("RUNNING", restarted.run(runId).get("status").asText());
            assertEquals(1, restarted.run(runId).get("definitionVersion").asInt());
            eventually(Duration.ofSeconds(12), () -> "READY".equals(restarted.task(runId, "pay").get("status").asText()));
            var newLease = body(restarted.worker(internal + "claim", claim("worker-replacement", 2)), 200);
            assertEquals(2, newLease.get("fencingToken").asLong());
            assertEquals(409, restarted.worker(internal + "completion", originalCompletion).statusCode());

            String finish = completion("worker-replacement", 2);
            assertEquals(204, restarted.worker(internal + "completion", finish).statusCode());
            assertEquals(204, restarted.worker(internal + "completion", finish).statusCode());
            assertEquals(409, restarted.worker(internal + "completion", completion("impostor", 2)).statusCode());
            assertEquals("READY", restarted.task(runId, "ship").get("status").asText());
            var cancelled = body(restarted.post("/runs/" + runId + "/cancel", "{}", credentials.tenant, null), 200);
            assertEquals("CANCELLED", cancelled.get("status").asText());
            assertEquals("CANCELLED", restarted.task(runId, "ship").get("status").asText());
            assertEquals(204, restarted.worker("/internal/runs/" + runId + "/tasks/ship/claim",
                    claim("worker-replacement", 1)).statusCode());
        }
    }

    @Test
    void runsDiamondRetriesBrokerDuplicatesAndRecoversAfterWorkerDeath() throws Exception {
        assumeTrue(JDBC != null && KAFKA != null,
                "Set FLOWFORGE_IT_JDBC_URL and FLOWFORGE_IT_KAFKA for the distributed integration test");
        var credentials = new Credentials();

        try (var api = new Api(credentials, true, 3);
             var kafka = new KafkaTransport(KAFKA);
             var first = new Worker(api, "crash-worker")) {
            var workflow = api.create("diamond", List.of(
                    task("validate", "echo", List.of(), 3, 30),
                    task("pay", "echo", List.of("validate"), 3, 30),
                    task("reserve", "echo", List.of("validate"), 3, 30),
                    task("ship", "echo", List.of("pay", "reserve"), 3, 30)));
            String workflowId = workflow.get("id").asText();
            var run = api.start(workflowId, "diamond-1", Map.of("input", Map.of("taskOptions", Map.of(
                    "validate", Map.of("delayMs", 5_000),
                    "pay", Map.of("failUntilAttempt", 1, "delayMs", 800),
                    "reserve", Map.of("delayMs", 1_200)))));
            String runId = run.get("id").asText();
            eventually(Duration.ofSeconds(60), () -> "RUNNING".equals(api.task(runId, "validate").get("status").asText()));
            assertEquals("PENDING", api.task(runId, "ship").get("status").asText());

            var store = api.context.getBean(WorkflowStore.class);
            var unconfirmed = new AtomicReference<TaskEvent>();
            assertThrows(IllegalStateException.class, () -> store.publishOne(event -> {
                unconfirmed.set(event);
                throw new IllegalStateException("Synthetic broker outage");
            }));
            assertTrue(store.publishOne(event -> assertEquals(unconfirmed.get().eventId(), event.eventId())));
            first.kill();

            var duplicate = new TaskEvent(UUID.randomUUID(), Protocol.SCHEMA_VERSION, run.get("tenantId").asText(),
                    UUID.fromString(runId), "validate", 1, UUID.fromString(run.get("correlationId").asText()),
                    Instant.now(), EventType.DISPATCH, null, null);
            kafka.publish(duplicate);
            kafka.publish(duplicate);

            try (var second = new Worker(api, "replacement-worker");
                 var third = new Worker(api, "parallel-worker")) {
                eventually(Duration.ofSeconds(75), () -> "SUCCEEDED".equals(api.run(runId).get("status").asText()));
                assertEquals(2, api.task(runId, "validate").get("attempt").asInt());
                assertEquals(2, api.task(runId, "pay").get("attempt").asInt());
                assertEquals(1, api.task(runId, "reserve").get("attempt").asInt());
                assertEquals(1, api.task(runId, "ship").get("attempt").asInt());

                var failure = api.create("timeout", List.of(task("wait", "delay", List.of(), 1, 1),
                        task("never", "echo", List.of("wait"), 1, 10)));
                String timedOut = api.start(failure.get("id").asText(), "timeout", Map.of("input", Map.of(
                        "taskOptions", Map.of("wait", Map.of("delayMs", 10_000))))).get("id").asText();
                eventually(Duration.ofSeconds(45), () -> "FAILED".equals(api.run(timedOut).get("status").asText()));
                assertEquals("Task deadline exceeded", api.task(timedOut, "wait").get("error").asText());
                assertEquals("CANCELLED", api.task(timedOut, "never").get("status").asText());
                assertDeadLetter(timedOut);
            }
        }
    }

    private static void assertDeadLetter(String runId) throws Exception {
        var properties = Map.<String, Object>of(
                ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, KAFKA,
                ConsumerConfig.GROUP_ID_CONFIG, "flowforge-dlq-test-" + UUID.randomUUID(),
                ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false,
                ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        try (var consumer = new KafkaConsumer<>(properties, new StringDeserializer(), new StringDeserializer())) {
            consumer.subscribe(List.of(KafkaTransport.DEAD_LETTERS));
            long deadline = System.nanoTime() + Duration.ofSeconds(30).toNanos();
            while (System.nanoTime() < deadline) {
                for (var record : consumer.poll(Duration.ofMillis(500))) {
                    TaskEvent event = JSON.readValue(record.value(), TaskEvent.class);
                    if (event.runId().toString().equals(runId)) {
                        assertEquals(EventType.DEAD_LETTER, event.type());
                        assertEquals("wait", event.taskId());
                        assertEquals(1, event.attempt());
                        return;
                    }
                }
            }
        }
        fail("No dead letter published for " + runId);
    }

    private static Map<String, Object> task(String id, String handler, List<String> dependencies, int attempts, int timeout) {
        return Map.of("id", id, "handler", handler, "dependsOn", dependencies,
                "maxAttempts", attempts, "timeoutSeconds", timeout);
    }

    private static String claim(String worker, int attempt) throws IOException {
        return JSON.writeValueAsString(Map.of("workerId", worker, "claimId", UUID.randomUUID(), "attempt", attempt));
    }

    private static String completion(String worker, long token) throws IOException {
        return JSON.writeValueAsString(Map.of("workerId", worker, "fencingToken", token,
                "outcome", "SUCCEEDED", "output", Map.of("ok", true)));
    }

    private static JsonNode body(HttpResponse<String> response, int status) {
        assertEquals(status, response.statusCode(), response.body());
        try {
            return JSON.readTree(response.body());
        } catch (IOException e) {
            throw new AssertionError(e);
        }
    }

    private static void eventually(Duration timeout, Supplier<Boolean> condition) throws InterruptedException {
        long deadline = System.nanoTime() + timeout.toNanos();
        do {
            if (condition.get()) {
                return;
            }
            Thread.sleep(120);
        } while (System.nanoTime() < deadline);
        fail("Condition did not become true within " + timeout);
    }

    private static final class Credentials {
        final String tenant = UUID.randomUUID().toString();
        final String other = UUID.randomUUID().toString();
        final String worker = UUID.randomUUID().toString();
        final String tenantName = "t-" + UUID.randomUUID();
        final String otherName = "o-" + UUID.randomUUID();
    }

    private static final class Api implements AutoCloseable {
        final Credentials auth;
        final URI base;
        final ServletWebServerApplicationContext context;
        final HttpClient http = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(3)).build();

        Api(Credentials auth, boolean relay, int leaseSeconds) {
            this.auth = auth;
            context = (ServletWebServerApplicationContext) FlowForgeApplication.application().run(
                    "--server.port=0", "--server.address=127.0.0.1",
                    "--spring.datasource.url=" + JDBC,
                    "--spring.datasource.username=" + System.getenv().getOrDefault("FLOWFORGE_DB_USER", "flowforge"),
                    "--spring.datasource.password=" + System.getenv().getOrDefault("FLOWFORGE_DB_PASSWORD", ""),
                    "--flowforge.tenant-keys=" + auth.tenantName + "=" + auth.tenant + "," + auth.otherName + "=" + auth.other,
                    "--flowforge.worker-key=" + auth.worker, "--flowforge.lease-seconds=" + leaseSeconds,
                    "--flowforge.relay-enabled=" + relay, "--flowforge.kafka-bootstrap=" + KAFKA,
                    "--spring.main.banner-mode=off", "--logging.level.org.apache.kafka=WARN");
            base = URI.create("http://127.0.0.1:" + context.getWebServer().getPort());
        }

        JsonNode create(String name, List<Map<String, Object>> tasks) throws IOException {
            return body(post("/workflows", JSON.writeValueAsString(Map.of("name", name, "tasks", tasks)), auth.tenant, null), 201);
        }

        JsonNode start(String workflow, String key, Map<String, Object> input) throws IOException {
            return body(post("/workflows/" + workflow + "/runs", JSON.writeValueAsString(input), auth.tenant, key), 202);
        }

        JsonNode run(String id) {
            return body(get("/runs/" + id, auth.tenant), 200);
        }

        JsonNode task(String id, String task) {
            var results = body(get("/runs/" + id + "/tasks", auth.tenant), 200);
            for (var result : results) {
                if (result.get("id").asText().equals(task)) {
                    return result;
                }
            }
            throw new AssertionError("Missing task " + task);
        }

        HttpResponse<String> get(String path, String key) {
            var request = HttpRequest.newBuilder(base.resolve(path)).timeout(Duration.ofSeconds(8));
            if (key != null) {
                request.header("X-API-Key", key);
            }
            return send(request.GET().build());
        }

        HttpResponse<String> post(String path, String body, String key, String idempotencyKey) {
            var request = request(path, body).header("X-API-Key", key);
            if (idempotencyKey != null) {
                request.header("Idempotency-Key", idempotencyKey);
            }
            return send(request.build());
        }

        HttpResponse<String> worker(String path, String body) {
            return send(request(path, body).header("X-Worker-Key", auth.worker).build());
        }

        private HttpRequest.Builder request(String path, String body) {
            return HttpRequest.newBuilder(base.resolve(path)).timeout(Duration.ofSeconds(8))
                    .header("Content-Type", "application/json").POST(HttpRequest.BodyPublishers.ofString(body));
        }

        private HttpResponse<String> send(HttpRequest request) {
            try {
                return http.send(request, HttpResponse.BodyHandlers.ofString());
            } catch (IOException e) {
                throw new AssertionError("HTTP request failed", e);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new AssertionError("HTTP request interrupted", e);
            }
        }

        @Override
        public void close() {
            http.close();
            context.close();
        }
    }

    private static final class Worker implements AutoCloseable {
        private final Process worker;

        Worker(Api api, String workerId) throws IOException {
            Path log = Files.createTempFile(Path.of("target"), workerId, ".log");
            Path jar = Path.of("..", "workflow-worker", "target", "workflow-worker-0.1.0-SNAPSHOT.jar");
            assertTrue(Files.isRegularFile(jar), "Build the reactor with mvn verify to produce the worker jar");
            String binary = System.getProperty("os.name").startsWith("Windows") ? "java.exe" : "java";
            var builder = new ProcessBuilder(Path.of(System.getProperty("java.home"), "bin", binary).toString(),
                    "-jar", jar.toString(), "--logging.level.org.apache.kafka=WARN");
            builder.environment().put("FLOWFORGE_API", api.base.toString());
            builder.environment().put("FLOWFORGE_KAFKA_BOOTSTRAP", KAFKA);
            builder.environment().put("FLOWFORGE_WORKER_KEY", api.auth.worker);
            builder.environment().put("FLOWFORGE_WORKER_ID", workerId);
            builder.redirectErrorStream(true).redirectOutput(log.toFile());
            worker = builder.start();
        }

        void kill() throws InterruptedException {
            worker.destroyForcibly();
            assertTrue(worker.waitFor(15, TimeUnit.SECONDS), "Worker process did not terminate");
        }

        @Override
        public void close() throws InterruptedException {
            if (worker.isAlive()) {
                worker.destroy();
                if (!worker.waitFor(10, TimeUnit.SECONDS)) {
                    kill();
                }
            }
        }
    }
}
