package dev.flowforge.api;

import jakarta.servlet.FilterChain;
import jakarta.servlet.ServletException;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.util.HashMap;
import java.util.Map;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.core.Ordered;
import org.springframework.core.annotation.Order;
import org.springframework.stereotype.Component;
import org.springframework.web.filter.OncePerRequestFilter;

@Component
@Order(Ordered.HIGHEST_PRECEDENCE + 20)
public class RequestAuth extends OncePerRequestFilter {
    static final String TENANT = "flowforge.tenant";
    static final String WORKER = "flowforge.worker";
    private final Map<String, byte[]> apiKeys;
    private final byte[] workerKey;

    public RequestAuth(@Value("${flowforge.tenant-keys}") String configured,
                       @Value("${flowforge.worker-key}") String workerKey) {
        this.workerKey = secret(workerKey);
        var tenants = new HashMap<String, byte[]>();
        for (String pair : configured.split(",")) {
            String[] elements = pair.split("=", 2);
            if (elements.length != 2 || !elements[0].matches("[a-zA-Z0-9_-]{1,64}")) {
                throw new IllegalArgumentException("Configure tenant keys as tenant=key pairs");
            }
            byte[] key = secret(elements[1]);
            if (tenants.containsKey(elements[0]) || tenants.values().stream().anyMatch(k -> MessageDigest.isEqual(k, key))
                    || MessageDigest.isEqual(key, this.workerKey)) {
                throw new IllegalArgumentException("Tenant IDs and authentication keys must be unique");
            }
            tenants.put(elements[0], key);
        }
        apiKeys = Map.copyOf(tenants);
    }

    @Override
    protected void doFilterInternal(HttpServletRequest request, HttpServletResponse response, FilterChain chain)
            throws ServletException, IOException {
        String path = request.getServletPath();
        if (path.startsWith("/internal/") || path.equals("/metrics")) {
            if (!matches(workerKey, request.getHeader("X-Worker-Key"))) {
                deny(response);
                return;
            }
            request.setAttribute(WORKER, true);
        } else if (path.equals("/workflows") || path.startsWith("/workflows/")
                || path.equals("/runs") || path.startsWith("/runs/")) {
            String supplied = request.getHeader("X-API-Key");
            var tenant = apiKeys.entrySet().stream().filter(entry -> matches(entry.getValue(), supplied)).findFirst();
            if (tenant.isEmpty()) {
                deny(response);
                return;
            }
            request.setAttribute(TENANT, tenant.get().getKey());
        }
        chain.doFilter(request, response);
    }

    private static void deny(HttpServletResponse response) throws IOException {
        response.setStatus(HttpServletResponse.SC_UNAUTHORIZED);
        response.setContentType("application/problem+json");
        response.getWriter().write("{\"status\":401,\"title\":\"Unauthorized\"}");
    }

    private static byte[] secret(String value) {
        if (!value.matches("[A-Za-z0-9_.-]{16,256}")) {
            throw new IllegalArgumentException("Authentication keys must contain 16 to 256 URL-safe characters");
        }
        return value.getBytes(StandardCharsets.UTF_8);
    }

    private static boolean matches(byte[] key, String supplied) {
        return supplied != null && supplied.length() <= 256
                && MessageDigest.isEqual(key, supplied.getBytes(StandardCharsets.UTF_8));
    }
}
