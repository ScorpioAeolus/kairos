package io.github.scorpioaeolus.kairos.client;

import static org.junit.jupiter.api.Assertions.*;

import java.net.*;
import java.time.Duration;
import java.util.concurrent.*;
import org.junit.jupiter.api.Test;

class JsonHttpTest {
  @Test
  void fullResponseDeadlineIncludesStalledBody() throws Exception {
    var server = com.sun.net.httpserver.HttpServer.create(new InetSocketAddress("localhost", 0), 0);
    CountDownLatch release = new CountDownLatch(1);
    server.createContext(
        "/stall",
        e -> {
          e.sendResponseHeaders(200, 0);
          e.getResponseBody().write('{');
          e.getResponseBody().flush();
          try {
            release.await(3, TimeUnit.SECONDS);
          } catch (InterruptedException x) {
            Thread.currentThread().interrupt();
          } finally {
            e.close();
          }
        });
    server.start();
    try {
      long start = System.nanoTime();
      assertThrows(
          IllegalStateException.class,
          () ->
              new JsonHttp(Duration.ofMillis(200))
                  .call(
                      "http://localhost:" + server.getAddress().getPort(),
                      "/stall",
                      "test",
                      "GET",
                      null,
                      Object.class));
      assertTrue(TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start) < 2000);
      JsonHttp transport = new JsonHttp(Duration.ofMillis(200));
      long submitted = System.nanoTime();
      CompletableFuture<Object> pending =
          transport.callAsync(
              "http://localhost:" + server.getAddress().getPort(),
              "/stall",
              "test",
              "GET",
              null,
              Object.class);
      assertTrue(TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - submitted) < 100);
      assertThrows(ExecutionException.class, () -> pending.get(2, TimeUnit.SECONDS));
    } finally {
      release.countDown();
      server.stop(0);
    }
  }
}
