package dev.flowforge.worker;

import com.fasterxml.jackson.databind.ObjectMapper;
import dev.flowforge.core.Protocol.*;
import dev.flowforge.messaging.KafkaTransport;
import dev.flowforge.messaging.WorkflowTracing;
import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.Optional;
import java.util.UUID;

final class EngineClient implements AutoCloseable {
    private final String base;
    private final String key;
    private final HttpClient client;
    private final ObjectMapper mapper = KafkaTransport.mapper();

    EngineClient(URI base, String key) {
        if (base.getHost() == null || !("http".equals(base.getScheme()) || "https".equals(base.getScheme()))
                || base.getUserInfo() != null || base.getQuery() != null || base.getFragment() != null
                || !key.matches("[A-Za-z0-9_.-]{16,256}")) {
            throw new IllegalArgumentException("Invalid FlowForge service URI or worker key");
        }
        this.base = base.toString().replaceAll("/+$", "");
        this.key = key;
        this.client = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(2)).build();
    }

    Optional<Lease> claim(TaskEvent event, ClaimRequest request) throws IOException, InterruptedException {
        var response = post(event.runId(), event.taskId(), "claim", request);
        return switch (response.statusCode()) {
            case 200 -> Optional.of(mapper.readValue(response.body(), Lease.class));
            case 204, 404 -> Optional.empty();
            default -> throw unexpected(response);
        };
    }

    Optional<Lease> heartbeat(Lease lease, String worker) throws IOException, InterruptedException {
        var response = post(lease.runId(), lease.taskId(), "heartbeat", new LeaseRequest(worker, lease.fencingToken()));
        return switch (response.statusCode()) {
            case 200 -> Optional.of(mapper.readValue(response.body(), Lease.class));
            case 404, 409 -> Optional.empty();
            default -> throw unexpected(response);
        };
    }

    boolean complete(Lease lease, Completion completion) throws IOException, InterruptedException {
        var response = post(lease.runId(), lease.taskId(), "completion", completion);
        return switch (response.statusCode()) {
            case 204 -> true;
            case 404, 409 -> false;
            default -> throw unexpected(response);
        };
    }

    private HttpResponse<String> post(UUID runId, String taskId, String action, Object body)
            throws IOException, InterruptedException {
        var request = HttpRequest.newBuilder(URI.create(base + "/internal/runs/" + runId + "/tasks/" + taskId + "/" + action))
                .header("Content-Type", "application/json").header("X-Worker-Key", key)
                .timeout(Duration.ofSeconds(3))
                .POST(HttpRequest.BodyPublishers.ofString(mapper.writeValueAsString(body)));
        String traceparent = WorkflowTracing.header();
        if (traceparent != null) {
            request.header("traceparent", traceparent);
        }
        return client.send(request.build(), HttpResponse.BodyHandlers.ofString());
    }

    private IOException unexpected(HttpResponse<?> response) {
        return new IOException("Task API returned HTTP " + response.statusCode());
    }

    @Override
    public void close() {
        client.close();
    }
}
