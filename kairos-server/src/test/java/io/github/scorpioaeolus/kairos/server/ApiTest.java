package io.github.scorpioaeolus.kairos.server;

import static org.junit.jupiter.api.Assertions.*;

import io.github.scorpioaeolus.kairos.client.*;
import io.github.scorpioaeolus.kairos.common.*;
import java.nio.file.*;
import java.util.*;
import java.util.concurrent.*;
import org.h2.jdbcx.JdbcDataSource;
import org.junit.jupiter.api.*;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.core.io.FileSystemResource;
import org.springframework.jdbc.datasource.init.ScriptUtils;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;

@SpringBootTest(
    webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT,
    properties = {
      "spring.datasource.url=jdbc:h2:mem:api;MODE=MySQL;DB_CLOSE_DELAY=-1",
      "spring.datasource.username=sa",
      "spring.datasource.password=",
      "spring.datasource.driver-class-name=org.h2.Driver",
      "kairos.server.applications[0].namespace=test",
      "kairos.server.applications[0].application=orders",
      "kairos.server.applications[0].token=orders-test-secret-at-least-32-chars",
      "kairos.server.applications[0].executor-hosts[0]=localhost",
      "kairos.server.applications[1].namespace=test",
      "kairos.server.applications[1].application=other",
      "kairos.server.applications[1].token=other-test-secret-at-least-32-chars",
      "kairos.server.applications[1].executor-hosts[0]=localhost",
      "kairos.server.operations-enabled=true",
      "kairos.server.scan-millis=100",
      "kairos.server.legacy-credentials-enabled=true",
      "kairos.admin.master-key=MDEyMzQ1Njc4OWFiY2RlZjAxMjM0NTY3ODlhYmNkZWY=",
      "kairos.admin.cookie-secure=false",
      "spring.datasource.hikari.connection-init-sql=SELECT 1"
    })
class ApiTest {
  @LocalServerPort int port;

  @DynamicPropertySource
  static void schema(DynamicPropertyRegistry props) throws Exception {
    JdbcDataSource ds = new JdbcDataSource();
    ds.setURL("jdbc:h2:mem:api;MODE=MySQL;DB_CLOSE_DELAY=-1");
    ds.setUser("sa");
    try (var c = ds.getConnection()) {
      ScriptUtils.executeSqlScript(c, new FileSystemResource("../scripts/mysql/schema.sql"));
      ScriptUtils.executeSqlScript(c,new FileSystemResource("../scripts/mysql/migrations/20261218-operations.sql"));
    }
  }

  KairosClient client(String app) {
    return new KairosClient(
        "http://localhost:" + port,
        app.equals("orders")
            ? "orders-test-secret-at-least-32-chars"
            : "other-test-secret-at-least-32-chars",
        "test",
        app);
  }

  @org.springframework.beans.factory.annotation.Autowired
  io.github.scorpioaeolus.kairos.core.JdbcTaskRepository tasks;

  @Test
  void mixedBatchAcknowledgesOnlyOwnedAuthenticatedAttempts() {
    TaskView task = client("orders").submitAfter("no-handler", "order", "batch-ok", 0, "{}");
    Execution attempt = tasks.claim(task.id(), 0, "test-worker", 30000).orElseThrow();
    assertTrue(tasks.start(attempt.signal(), 30000));
    var good = new Completion(attempt.signal(), TaskResult.success());
    var wrong = new Completion(new AttemptSignal(attempt.attemptId(), "wrong", "test-worker"),
        TaskResult.success());
    JsonHttp http = new JsonHttp();
    String base = "http://localhost:" + port;
    String path = "/internal/attempts/results/batch";
    String other = "other-test-secret-at-least-32-chars";
    String orders = "orders-test-secret-at-least-32-chars";
    var foreign = http.call(base, path, other, "POST", List.of(good), BatchReceipt[].class);
    assertEquals(CompletionReceipt.REJECTED, foreign[0].receipt());
    assertEquals(TaskStatus.RUNNING, client("orders").find(task.id()).status());
    assertEquals(400, assertThrows(KairosHttpException.class,
        () -> http.call(base, path, orders, "POST", Collections.nCopies(51, good),
            BatchReceipt[].class)).status());
    var replies = http.call(base, path, orders, "POST", List.of(wrong, good, good), BatchReceipt[].class);
    assertEquals(3, replies.length);
    assertEquals(CompletionReceipt.REJECTED, replies[0].receipt());
    assertEquals(CompletionReceipt.APPLIED, replies[1].receipt());
    assertEquals(CompletionReceipt.DUPLICATE, replies[2].receipt());
    assertEquals(attempt.attemptId(), replies[1].attemptId());
    assertEquals(TaskStatus.SUCCEEDED, client("orders").find(task.id()).status());
  }

  @Test
  void livenessAndSchedulerReadinessAreExposedWithoutInternalDetails() throws Exception {
    var http = java.net.http.HttpClient.newHttpClient();
    for (String path : List.of("/actuator/health/liveness", "/actuator/health/readiness")) {
      var request =
          java.net.http.HttpRequest.newBuilder(
                  java.net.URI.create("http://localhost:" + port + path))
              .GET()
              .build();
      var response = http.send(request, java.net.http.HttpResponse.BodyHandlers.ofString());
      assertEquals(200, response.statusCode());
      assertEquals("UP", Json.MAPPER.readTree(response.body()).get("status").asText());
      assertFalse(response.body().contains("lastAttempt"));
    }
  }

  @Test
  void unauthenticatedAndCrossApplicationRequestsAreDenied() {
    JsonHttp http = new JsonHttp();
    String base = "http://localhost:" + port;
    assertEquals(
        401,
        assertThrows(
                KairosHttpException.class,
                () -> http.call(base, "/api/tasks", "bad", "GET", null, TaskView[].class))
            .status());
    TaskView t = client("orders").submitAfter("timeout", "order", "scope-test", 60000, "{}");
    assertEquals(
        404, assertThrows(KairosHttpException.class, () -> client("other").find(t.id())).status());
    assertTrue(
        client("other")
            .list(new TaskQuery("test", "other", null, null, null, null, null, 0, 10))
            .isEmpty());
  }

  @Test
  void registrationHostAndScopeAreEnforced() {
    JsonHttp h = new JsonHttp();
    String base = "http://localhost:" + port, token = "orders-test-secret-at-least-32-chars";
    var evil =
        new ExecutorRegistration(
            "test",
            "orders",
            "evil",
            "http://unapproved.invalid",
            Set.of(new CallbackKey("timeout", 1)),
            false);
    assertEquals(
        403,
        assertThrows(
                KairosHttpException.class,
                () -> h.call(base, "/internal/executors/register", token, "POST", evil, Void.class))
            .status());
    var cross =
        new ExecutorRegistration(
            "test",
            "other",
            "evil",
            "http://localhost",
            Set.of(new CallbackKey("timeout", 1)),
            false);
    assertEquals(
        403,
        assertThrows(
                KairosHttpException.class,
                () ->
                    h.call(base, "/internal/executors/register", token, "POST", cross, Void.class))
            .status());
  }

  @Test
  void realHttpExecutorReceivesCallbackAndReportsSuccess() throws Exception {
    com.sun.net.httpserver.HttpServer listener =
        com.sun.net.httpserver.HttpServer.create(new java.net.InetSocketAddress("localhost", 0), 0);
    Path dir = Files.createTempDirectory("kairos-api-outbox");
    DelayTaskHandler handler =
        new DelayTaskHandler() {
          public String name() {
            return "timeout";
          }

          public TaskResult execute(Execution e) {
            return TaskResult.success();
          }
        };
    try (ExecutorRuntime runtime =
        new ExecutorRuntime(
            client("orders"),
            "test",
            "orders",
            "http://localhost:" + listener.getAddress().getPort(),
            List.of(handler),
            dir,
            2)) {
      listener.createContext(
          "/kairos/executor/execute",
          exchange -> {
            assertEquals(
                "Bearer orders-test-secret-at-least-32-chars",
                exchange.getRequestHeaders().getFirst("Authorization"));
            Execution e =
                Json.read(
                    new String(
                        exchange.getRequestBody().readAllBytes(),
                        java.nio.charset.StandardCharsets.UTF_8),
                    Execution.class);
            byte[] body =
                Json.write(runtime.accept(e)).getBytes(java.nio.charset.StandardCharsets.UTF_8);
            exchange.sendResponseHeaders(200, body.length);
            try (var out = exchange.getResponseBody()) {
              out.write(body);
            }
          });
      listener.start();
      runtime.start();
      client("orders").register(runtime.registration());
      TaskView submitted = client("orders").submitAfter("timeout", "order", "http-test", 150, "{}");
      long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(15);
      TaskView current;
      do {
        Thread.sleep(50);
        current = client("orders").find(submitted.id());
      } while (current.status() != TaskStatus.SUCCEEDED && System.nanoTime() < deadline);
      assertEquals(TaskStatus.SUCCEEDED, current.status());
      assertEquals(1, current.attempts());
    } finally {
      listener.stop(0);
      try (var files = Files.walk(dir)) {
        for (Path p : files.sorted(Comparator.reverseOrder()).toList()) Files.delete(p);
      }
    }
  }

  @org.springframework.beans.factory.annotation.Autowired
  io.github.scorpioaeolus.kairos.admin.AdminService administration;

  @Test
  void adminSessionCsrfGroupAndMachineSeparation() throws Exception {
    administration.bootstrap("admin-test", "test-admin-password-123");
    var http =
        java.net.http.HttpClient.newBuilder()
            .cookieHandler(new java.net.CookieManager(null, java.net.CookiePolicy.ACCEPT_ALL))
            .build();
    var login =
        adminHttp(
            http,
            "POST",
            "/auth/login",
            Map.of("username", "admin-test", "password", "test-admin-password-123"),
            null);
    assertEquals(200, login.statusCode());
    String csrf = Json.MAPPER.readTree(login.body()).get("csrfToken").asText();
    var group =
        Map.of(
            "namespace",
            "test",
            "application",
            "admin-orders",
            "title",
            "订单测试组",
            "hosts",
            List.of("localhost"));
    assertEquals(403, adminHttp(http, "POST", "/groups", group, null).statusCode());
    var created = adminHttp(http, "POST", "/groups", group, csrf);
    assertEquals(200, created.statusCode());
    String groupId = Json.MAPPER.readTree(created.body()).get("id").asText();
    var request =
        new TaskRequest(
            "test",
            "admin-orders",
            "timeout",
            1,
            "admin-order",
            "admin-submit",
            System.currentTimeMillis() + 60000,
            null,
            "{}",
            1,
            3);
    var submitted = adminHttp(http, "POST", "/tasks", request, csrf);
    assertEquals(200, submitted.statusCode());
    String id = Json.MAPPER.readTree(submitted.body()).get("id").asText();
    assertEquals(200, adminHttp(http, "GET", "/tasks/" + id, null, null).statusCode());
    var cancelled =
        adminHttp(http, "POST", "/tasks/" + id + "/cancel", Map.of("reason", "测试取消"), csrf);
    assertEquals(200, cancelled.statusCode());
    assertEquals("true", cancelled.body());
    var credential =
        adminHttp(
            http,
            "POST",
            "/credentials",
            Map.of("groupId", groupId, "name", "test-client", "permissions", List.of("task:read","audit:report")),
            csrf);
    assertEquals(200, credential.statusCode());
    String token = Json.MAPPER.readTree(credential.body()).get("token").asText();
    var reporter = new KairosClient("http://localhost:" + port, token, "test", "admin-orders");
    String key = UUID.randomUUID().toString();
    var item = new AuditReport.Item(key,id,1,"OPEN","RECEIPT_CONFLICT",1,2);
    assertTrue(reporter.reportAudit(new AuditReport("test","admin-orders",2,List.of(item))));
    String path = "/operations?groupId=" + groupId + "&state=OPEN";
    var board = adminHttp(http,"GET",path,null,null);
    assertEquals(200,board.statusCode());
    assertEquals(1,Json.MAPPER.readTree(board.body()).get("open").asInt());
    var claim = Map.of("groupId",groupId,"outboxId",key,"revision",1);
    assertEquals(403,adminHttp(http,"POST","/operations/take",claim,null).statusCode());
    assertEquals(200,adminHttp(http,"POST","/operations/take",claim,csrf).statusCode());
    assertEquals(409,adminHttp(http,"POST","/operations/take",claim,csrf).statusCode());
    assertEquals(200,adminHttp(http,"GET","/operations/cluster",null,null).statusCode());
    var client = new JsonHttp();
    assertEquals(
        TaskStatus.CANCELLED,
        client
            .call(
                "http://localhost:" + port, "/api/tasks/" + id, token, "GET", null, TaskView.class)
            .status());
    assertEquals(
        403,
        assertThrows(
                KairosHttpException.class,
                () ->
                    client.call(
                        "http://localhost:" + port,
                        "/api/tasks",
                        token,
                        "POST",
                        request,
                        TaskView.class))
            .status());
    assertEquals(
        403,
        assertThrows(
                KairosHttpException.class,
                () ->
                    client.call(
                        "http://localhost:" + port,
                        "/api/tasks/" + id + "/resolve",
                        token,
                        "POST",
                        TaskResult.success(),
                        Boolean.class))
            .status());
    assertEquals(200, adminHttp(http, "POST", "/auth/logout", Map.of(), csrf).statusCode());
    assertEquals(401, adminHttp(http, "GET", "/tasks/" + id, null, null).statusCode());
  }

  java.net.http.HttpResponse<String> adminHttp(
      java.net.http.HttpClient http, String method, String path, Object body, String csrf)
      throws Exception {
    var builder =
        java.net.http.HttpRequest.newBuilder(
                java.net.URI.create("http://localhost:" + port + "/admin/api" + path))
            .header("Content-Type", "application/json");
    if (csrf != null) builder.header("X-CSRF-Token", csrf);
    builder.method(
        method,
        body == null
            ? java.net.http.HttpRequest.BodyPublishers.noBody()
            : java.net.http.HttpRequest.BodyPublishers.ofString(Json.write(body)));
    return http.send(builder.build(), java.net.http.HttpResponse.BodyHandlers.ofString());
  }
}
