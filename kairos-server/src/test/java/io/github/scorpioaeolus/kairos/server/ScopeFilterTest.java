package io.github.scorpioaeolus.kairos.server;

import static org.junit.jupiter.api.Assertions.*;

import java.util.*;
import org.junit.jupiter.api.Test;
import org.springframework.mock.web.*;

class ScopeFilterTest {
  @Test
  void matrixPathsAreRejected() throws Exception {
    var p =
        new ServerProperties(
            List.of(
                new ServerProperties.ApplicationCredential(
                    "test", "orders", "orders-test-secret-at-least-32-chars", Set.of("localhost"))),
            1000,
            50,
            20000,
            16,
            1000,
            30000,
            15000);
    for (String suffix : List.of("resolve;x=1", "cancel;x=1")) {
      var req = new MockHttpServletRequest("POST", "/api/tasks/id/" + suffix);
      req.addHeader("Authorization", "Bearer orders-test-secret-at-least-32-chars");
      var res = new MockHttpServletResponse();
      new ScopeFilter(p).doFilter(req, res, (a, b) -> fail("ambiguous path must not pass"));
      assertEquals(400, res.getStatus());
    }
  }

  @Test
  void submissionScopeCanHaveNoExecutorHosts() {
    assertDoesNotThrow(
        () ->
            new ServerProperties.ApplicationCredential(
                "test", "orders", "orders-test-secret-at-least-32-chars", Set.of()));
  }

  @Test
  void machineCredentialCannotResolveUnknownTask() throws Exception {
    var p =
        new ServerProperties(
            List.of(
                new ServerProperties.ApplicationCredential(
                    "test", "orders", "orders-test-secret-at-least-32-chars", Set.of("localhost"))),
            1000,
            50,
            20000,
            16,
            1000,
            30000,
            15000);
    var req = new MockHttpServletRequest("POST", "/api/tasks/task-1/resolve");
    req.addHeader("Authorization", "Bearer orders-test-secret-at-least-32-chars");
    var response = new MockHttpServletResponse();
    new ScopeFilter(p).doFilter(req, response, (a, b) -> {});
    assertEquals(403, response.getStatus());
  }
  @Test
  void legacyCredentialCannotReportAudit() throws Exception {
    var p =
        new ServerProperties(
            List.of(
                new ServerProperties.ApplicationCredential(
                    "test", "orders", "orders-test-secret-at-least-32-chars", Set.of("localhost"))),
            1000,
            50,
            20000,
            16,
            1000,
            30000,
            15000);
    var req = new MockHttpServletRequest("POST", "/internal/reconciliation");
    req.addHeader("Authorization", "Bearer orders-test-secret-at-least-32-chars");
    var response = new MockHttpServletResponse();
    new ScopeFilter(p).doFilter(req, response, (a, b) -> {});
    assertEquals(403, response.getStatus());
  }
}
