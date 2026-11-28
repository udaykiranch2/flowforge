package dev.flowforge.api;

import dev.flowforge.core.Protocol.*;
import dev.flowforge.messaging.WorkflowTracing;
import dev.flowforge.persistence.WorkflowStore;
import java.net.URI;
import java.util.List;
import java.util.UUID;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

@RestController
public class WorkflowController {
    private static final Logger LOG = LoggerFactory.getLogger(WorkflowController.class);
    private final WorkflowStore store;

    public WorkflowController(WorkflowStore store) {
        this.store = store;
    }

    @PostMapping("/workflows")
    ResponseEntity<DefinitionView> register(@RequestAttribute(RequestAuth.TENANT) String tenant,
                                            @RequestBody DefinitionRequest definition) {
        var result = store.register(tenant, definition);
        return ResponseEntity.status(201).body(result);
    }

    @PostMapping("/workflows/{workflowId}/runs")
    ResponseEntity<RunView> start(@RequestAttribute(RequestAuth.TENANT) String tenant, @PathVariable UUID workflowId,
                                  @RequestHeader(name = "Idempotency-Key", required = false) String key,
                                  @RequestBody(required = false) StartRequest input) {
        if (key != null && !key.matches("[a-zA-Z0-9._:-]{1,128}")) {
            throw new IllegalArgumentException("Invalid Idempotency-Key");
        }
        var run = store.start(tenant, workflowId, key, input == null ? new StartRequest(null, null) : input,
                WorkflowTracing.header());
        LOG.atInfo().addKeyValue("runId", run.id()).addKeyValue("correlationId", run.correlationId())
                .addKeyValue("tenantId", tenant).log("Workflow run submitted");
        return ResponseEntity.accepted().location(URI.create("/runs/" + run.id())).body(run);
    }

    @GetMapping("/runs/{runId}")
    RunView get(@RequestAttribute(RequestAuth.TENANT) String tenant, @PathVariable UUID runId) {
        return store.get(tenant, runId);
    }

    @GetMapping("/runs/{runId}/tasks")
    List<TaskView> tasks(@RequestAttribute(RequestAuth.TENANT) String tenant, @PathVariable UUID runId) {
        return store.tasks(tenant, runId);
    }

    @PostMapping("/runs/{runId}/cancel")
    RunView cancel(@RequestAttribute(RequestAuth.TENANT) String tenant, @PathVariable UUID runId) {
        return store.cancel(tenant, runId);
    }

    @PostMapping("/internal/runs/{runId}/tasks/{taskId}/claim")
    ResponseEntity<Lease> claim(@RequestAttribute(RequestAuth.WORKER) boolean authorized, @PathVariable UUID runId, @PathVariable String taskId, @RequestBody ClaimRequest request) {
        validateWorker(request.workerId());
        if (request.attempt() < 1 || request.claimId() == null) {
            throw new IllegalArgumentException("A valid attempt and claim ID are required");
        }
        return store.claim(runId, taskId, request).map(ResponseEntity::ok)
                .orElseGet(() -> ResponseEntity.noContent().build());
    }

    @PostMapping("/internal/runs/{runId}/tasks/{taskId}/heartbeat")
    ResponseEntity<Lease> heartbeat(@RequestAttribute(RequestAuth.WORKER) boolean authorized, @PathVariable UUID runId, @PathVariable String taskId, @RequestBody LeaseRequest request) {
        validateLease(request.workerId(), request.fencingToken());
        return store.heartbeat(runId, taskId, request).map(ResponseEntity::ok)
                .orElseGet(() -> ResponseEntity.status(409).build());
    }

    @PostMapping("/internal/runs/{runId}/tasks/{taskId}/completion")
    ResponseEntity<Void> complete(@RequestAttribute(RequestAuth.WORKER) boolean authorized, @PathVariable UUID runId, @PathVariable String taskId, @RequestBody Completion request) {
        validateLease(request.workerId(), request.fencingToken());
        if (request.outcome() == null || (request.error() != null && request.error().length() > 1_024)
                || (request.output() != null && request.output().toString().length() > 65_536)) {
            throw new IllegalArgumentException("Invalid task completion");
        }
        if (store.complete(runId, taskId, request)) {
            LOG.atInfo().addKeyValue("runId", runId).addKeyValue("taskId", taskId)
                    .addKeyValue("fencingToken", request.fencingToken())
                    .addKeyValue("outcome", request.outcome()).log("Task completion recorded");
            return ResponseEntity.noContent().build();
        }
        return ResponseEntity.status(409).build();
    }

    private static void validateWorker(String worker) {
        if (worker == null || !worker.matches("[a-zA-Z0-9][a-zA-Z0-9_.-]{0,127}")) {
            throw new IllegalArgumentException("Invalid worker ID");
        }
    }

    private static void validateLease(String worker, long token) {
        validateWorker(worker);
        if (token < 1) {
            throw new IllegalArgumentException("Invalid fencing token");
        }
    }
}
