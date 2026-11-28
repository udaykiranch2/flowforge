package dev.flowforge.api;

import com.fasterxml.jackson.databind.ObjectMapper;
import dev.flowforge.messaging.KafkaTransport;
import dev.flowforge.messaging.WorkflowTracing;
import dev.flowforge.persistence.WorkflowStore;
import java.util.Map;
import javax.sql.DataSource;
import org.flywaydb.core.Flyway;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.autoconfigure.flyway.FlywayAutoConfiguration;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.DependsOn;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.scheduling.annotation.EnableScheduling;
import org.springframework.transaction.PlatformTransactionManager;

@SpringBootApplication(exclude = FlywayAutoConfiguration.class)
@EnableScheduling
public class FlowForgeApplication {
    public static void main(String[] args) {
        application().run(args);
    }

    public static SpringApplication application() {
        var app = new SpringApplication(FlowForgeApplication.class);
        app.setDefaultProperties(Map.of("spring.config.name", "flowforge-api"));
        return app;
    }

    @Bean
    WorkflowTracing tracing(@Value("${FLOWFORGE_TRACE_LOGGING:false}") boolean enabled) {
        return new WorkflowTracing("flowforge-api", enabled);
    }

    @Bean(initMethod = "migrate")
    Flyway workflowMigrations(DataSource dataSource) {
        return Flyway.configure().dataSource(dataSource).cleanDisabled(true).load();
    }

    @Bean
    @DependsOn("workflowMigrations")
    WorkflowStore store(JdbcTemplate jdbc, PlatformTransactionManager manager, ObjectMapper mapper,
                        @Value("${flowforge.lease-seconds}") int leaseSeconds,
                        @Value("${flowforge.active-run-limit}") int activeRunLimit) {
        return new WorkflowStore(jdbc, manager, mapper, leaseSeconds, activeRunLimit);
    }

    @Bean
    @ConditionalOnProperty(name = "flowforge.relay-enabled", havingValue = "true", matchIfMissing = true)
    KafkaTransport transport(@Value("${flowforge.kafka-bootstrap}") String bootstrap) {
        return new KafkaTransport(bootstrap);
    }
}
