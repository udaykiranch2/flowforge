package dev.flowforge.api;

import static org.junit.jupiter.api.Assertions.*;

import org.junit.jupiter.api.Test;
import org.springframework.mock.web.MockHttpServletRequest;
import org.springframework.mock.web.MockHttpServletResponse;

class RequestAuthTest {
    private final RequestAuth filter = new RequestAuth(
            "a=tenant-a-fixture-key,b=tenant-b-fixture-key", "worker-fixture-key");

    @Test
    void derivesTenantFromCredentialRatherThanTenantHeader() throws Exception {
        var request = new MockHttpServletRequest("GET", "/runs/id");
        request.setServletPath("/runs/id");
        request.addHeader("X-API-Key", "tenant-a-fixture-key");
        request.addHeader("X-Tenant-Id", "b");
        var response = new MockHttpServletResponse();

        filter.doFilter(request, response, (authenticated, ignored) ->
                assertEquals("a", authenticated.getAttribute(RequestAuth.TENANT)));

        assertEquals(200, response.getStatus());
    }

    @Test
    void keepsWorkerKeyAndTenantKeySeparate() throws Exception {
        var request = new MockHttpServletRequest("POST", "/internal/runs/id/tasks/get/claim");
        request.setServletPath("/internal/runs/id/tasks/get/claim");
        request.addHeader("X-Worker-Key", "tenant-a-fixture-key");
        var response = new MockHttpServletResponse();

        filter.doFilter(request, response, (ignoredRequest, ignoredResponse) -> fail("Tenant key reached worker route"));
        assertEquals(401, response.getStatus());
    }
}
