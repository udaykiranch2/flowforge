package dev.flowforge.api;

import dev.flowforge.persistence.WorkflowStore;
import java.util.Map;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestAttribute;
import org.springframework.web.bind.annotation.RestController;

@RestController
public class OperationsController {
    private final JdbcTemplate jdbc;
    private final WorkflowStore store;
    private final ScheduledWork jobs;

    public OperationsController(JdbcTemplate jdbc, WorkflowStore store, ScheduledWork jobs) {
        this.jdbc = jdbc;
        this.store = store;
        this.jobs = jobs;
    }

    @GetMapping("/healthz")
    Map<String, String> health() {
        jdbc.queryForObject("SELECT 1", Integer.class);
        return Map.of("status", "UP");
    }

    @GetMapping(value = "/metrics", produces = "text/plain; version=0.0.4")
    String metrics(@RequestAttribute(RequestAuth.WORKER) boolean authorized) {
        var result = new StringBuilder();
        appendCounts(result, "flowforge_runs", store.runCounts());
        appendCounts(result, "flowforge_tasks", store.taskCounts());
        result.append("# TYPE flowforge_outbox_pending gauge\nflowforge_outbox_pending ")
                .append(store.outboxBacklog()).append('\n');
        result.append("# TYPE flowforge_outbox_published_total counter\nflowforge_outbox_published_total ")
                .append(jobs.published()).append('\n');
        result.append("# TYPE flowforge_outbox_errors_total counter\nflowforge_outbox_errors_total ")
                .append(jobs.errors()).append('\n');
        return result.toString();
    }

    private static void appendCounts(StringBuilder text, String name, java.util.List<Map<String, Object>> rows) {
        text.append("# TYPE ").append(name).append(" gauge\n");
        for (var row : rows) {
            text.append(name).append("{status=\"").append(row.get("status")).append("\"} ")
                    .append(row.get("count")).append('\n');
        }
    }
}
