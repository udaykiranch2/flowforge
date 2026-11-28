package dev.flowforge.worker;

import dev.flowforge.messaging.WorkflowTracing;
import java.net.URI;
import java.util.Map;
import java.util.UUID;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.WebApplicationType;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.context.annotation.Bean;

@SpringBootApplication
public class WorkerApplication {
    public static void main(String[] args) {
        var app = new SpringApplication(WorkerApplication.class);
        app.setWebApplicationType(WebApplicationType.NONE);
        app.setDefaultProperties(Map.of("spring.config.name", "flowforge-worker"));
        try (var context = app.run(args)) {
            context.getBean(KafkaWorker.class).run();
        }
    }

    @Bean
    WorkflowTracing tracing(@Value("${FLOWFORGE_TRACE_LOGGING:false}") boolean enabled) {
        return new WorkflowTracing("flowforge-worker", enabled);
    }

    @Bean
    KafkaWorker worker(@Value("${flowforge.kafka-bootstrap}") String bootstrap,
                       @Value("${flowforge.api}") URI api, @Value("${flowforge.worker-key}") String workerKey,
                       @Value("${flowforge.worker-id:}") String workerId,
                       @Value("${flowforge.concurrency}") int concurrency,
                       @Value("${flowforge.heartbeat-ms}") int heartbeat, WorkflowTracing tracing) {
        String id = workerId.isBlank() ? "worker-" + UUID.randomUUID() : workerId;
        return new KafkaWorker(bootstrap, id, concurrency, heartbeat, new EngineClient(api, workerKey), tracing);
    }
}
