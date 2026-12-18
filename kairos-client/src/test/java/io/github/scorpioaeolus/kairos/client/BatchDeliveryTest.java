package io.github.scorpioaeolus.kairos.client;

import static org.junit.jupiter.api.Assertions.*;
import com.sun.net.httpserver.*;
import io.github.scorpioaeolus.kairos.common.*;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.*;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.*;

class BatchDeliveryTest {
  HttpServer server;
  KairosClient client;
  final AtomicInteger calls = new AtomicInteger();
  final AtomicInteger singles = new AtomicInteger();

  Completion result(String id) {
    return new Completion(new AttemptSignal(id, "secret", "worker"), TaskResult.success());
  }

  @BeforeEach
  void start() throws IOException {
    server = HttpServer.create(new InetSocketAddress("localhost", 0), 0);
    server.createContext("/internal/attempts/results/batch", this::reply);
    server.createContext("/internal/attempts/complete-v2", this::single);
    server.start();
    client = new KairosClient("http://localhost:" + server.getAddress().getPort(),
        "secret", "test", "orders");
  }

  @AfterEach
  void stop() {
    server.stop(0);
  }

  void single(HttpExchange exchange) throws IOException {
    singles.incrementAndGet();
    respond(exchange, CompletionReceipt.APPLIED);
  }

  void reply(HttpExchange exchange) throws IOException {
    calls.incrementAndGet();
    String json = new String(exchange.getRequestBody().readAllBytes(), StandardCharsets.UTF_8);
    var results = Json.read(json, Completion[].class);
    var response = new ArrayList<BatchReceipt>();
    for (Completion result : results) {
      String id = result.signal().attemptId();
      if (id.equals("missing")) continue;
      String returned = id.equals("wrong") ? "foreign" : id;
      response.add(new BatchReceipt(returned, result.lateEvidence(), CompletionReceipt.APPLIED));
    }
    respond(exchange, response);
  }

  void respond(HttpExchange exchange, Object value) throws IOException {
    byte[] bytes = Json.write(value).getBytes(StandardCharsets.UTF_8);
    exchange.sendResponseHeaders(200, bytes.length);
    try (var out = exchange.getResponseBody()) {
      out.write(bytes);
    }
  }

  @Test
  void incompleteOrMismatchedReceiptsCannotAcknowledgeFiles() {
    assertThrows(IllegalStateException.class, () -> client.receiveBatch(List.of(result("missing"))));
    assertThrows(IllegalStateException.class, () -> client.receiveBatch(List.of(result("wrong"))));
    assertEquals(2, calls.get());
    assertEquals(0, singles.get());
  }

  @Test
  void manyResultsUseOneExchangeAndPreserveIdentity() {
    var receipts = client.receiveBatch(List.of(result("a"), result("b"), result("c")));
    assertEquals(1, calls.get());
    assertEquals(0, singles.get());
    assertEquals(3, receipts.size());
    assertEquals("b", receipts.get(1).attemptId());
    assertEquals(CompletionReceipt.APPLIED, receipts.get(2).receipt());
  }

  @Test
  void missingBatchEndpointSwitchesFutureDeliveryToV2WithoutBlindReplay() {
    server.removeContext("/internal/attempts/results/batch");
    assertTrue(client.resultBatchSize() > 1);
    assertThrows(KairosHttpException.class, () -> client.receiveResults(List.of(result("a"), result("b"))));
    assertEquals(0, singles.get());
    assertEquals(1, client.resultBatchSize());
    assertEquals(List.of(CompletionReceipt.APPLIED), client.receiveResults(List.of(result("a"))));
  }
}
