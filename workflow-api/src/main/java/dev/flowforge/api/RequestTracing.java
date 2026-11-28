package dev.flowforge.api;

import dev.flowforge.messaging.WorkflowTracing;
import io.opentelemetry.api.trace.SpanKind;
import io.opentelemetry.api.trace.StatusCode;
import jakarta.servlet.FilterChain;
import jakarta.servlet.ServletException;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import java.io.IOException;
import org.springframework.core.Ordered;
import org.springframework.core.annotation.Order;
import org.springframework.stereotype.Component;
import org.springframework.web.filter.OncePerRequestFilter;

@Component
@Order(Ordered.HIGHEST_PRECEDENCE + 30)
public class RequestTracing extends OncePerRequestFilter {
    private final WorkflowTracing tracing;

    public RequestTracing(WorkflowTracing tracing) {
        this.tracing = tracing;
    }

    @Override
    protected boolean shouldNotFilter(HttpServletRequest request) {
        String path = request.getServletPath();
        return !(path.equals("/workflows") || path.startsWith("/workflows/")
                || path.startsWith("/runs/") || path.startsWith("/internal/"));
    }

    @Override
    protected void doFilterInternal(HttpServletRequest request, HttpServletResponse response, FilterChain chain)
            throws ServletException, IOException {
        try (var parent = WorkflowTracing.parent(request.getHeader("traceparent")).makeCurrent()) {
            var span = tracing.span("FlowForge HTTP " + request.getMethod(), SpanKind.SERVER);
            try (var current = span.makeCurrent()) {
                chain.doFilter(request, response);
            } catch (IOException | ServletException | RuntimeException error) {
                span.recordException(error).setStatus(StatusCode.ERROR);
                throw error;
            } finally {
                span.setAttribute("http.response.status_code", response.getStatus());
                if (response.getStatus() >= 500) {
                    span.setStatus(StatusCode.ERROR);
                }
                span.end();
            }
        }
    }
}
