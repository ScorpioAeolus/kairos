package io.github.scorpioaeolus.kairos.client;

import io.github.scorpioaeolus.kairos.common.*;
import java.io.ByteArrayOutputStream;
import java.net.*;
import java.net.http.*;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.*;
import java.util.concurrent.Flow;

/** Applies a deadline to the complete exchange, including a stalled or chunked response body. */
public final class JsonHttp {
  private final HttpClient http;
  private final Duration timeout;
  private final Semaphore inFlight = new Semaphore(256);

  public JsonHttp() {
    this(Duration.ofSeconds(5));
  }

  public JsonHttp(Duration timeout) {
    if (timeout.isNegative() || timeout.isZero())
      throw new IllegalArgumentException("HTTP timeout must be positive");
    this.timeout = timeout;
    http =
        HttpClient.newBuilder()
            .connectTimeout(timeout)
            .followRedirects(HttpClient.Redirect.NEVER)
            .build();
  }

  public <T> T call(
      String base, String path, String token, String method, Object body, Class<T> type) {
    CompletableFuture<T> exchange = callAsync(base, path, token, method, body, type);
    try {
      return exchange.get();
    } catch (InterruptedException e) {
      exchange.cancel(true);
      Thread.currentThread().interrupt();
      throw new IllegalStateException("HTTP interrupted", e);
    } catch (ExecutionException e) {
      if (e.getCause() instanceof RuntimeException runtime) throw runtime;
      throw new IllegalStateException("Kairos transport failed", e.getCause());
    }
  }

  public <T> CompletableFuture<T> callAsync(
      String base, String path, String token, String method, Object body, Class<T> type) {
    if (!inFlight.tryAcquire())
      return CompletableFuture.failedFuture(
          new RejectedExecutionException("HTTP in-flight bound exceeded"));
    try {
      URI uri = URI.create(base.replaceAll("/+$", "") + path);
      HttpRequest request =
          HttpRequest.newBuilder(uri)
              .timeout(timeout)
              .header("Authorization", "Bearer " + token)
              .header("Content-Type", "application/json")
              .method(
                  method,
                  body == null
                      ? HttpRequest.BodyPublishers.noBody()
                      : HttpRequest.BodyPublishers.ofString(Json.write(body)))
              .build();
      CompletableFuture<HttpResponse<byte[]>> exchange =
          http.sendAsync(request, info -> new BoundedBody(16 * 1024 * 1024));
      CompletableFuture<T> result = new CompletableFuture<>();
      exchange.whenComplete(
          (response, error) -> {
            if (error != null) {
              result.completeExceptionally(error);
              return;
            }
            try {
              if (response.statusCode() < 200 || response.statusCode() >= 300)
                throw new KairosHttpException(
                    response.statusCode(), "Kairos HTTP " + response.statusCode());
              result.complete(
                  type == Void.class
                      ? null
                      : Json.read(new String(response.body(), StandardCharsets.UTF_8), type));
            } catch (Exception failure) {
              result.completeExceptionally(failure);
            }
          });
      result.orTimeout(timeout.toMillis(), TimeUnit.MILLISECONDS);
      result.whenComplete(
          (value, error) -> {
            if (!exchange.isDone()) exchange.cancel(true);
            inFlight.release();
          });
      return result;
    } catch (Exception failure) {
      inFlight.release();
      return CompletableFuture.failedFuture(failure);
    }
  }

  private static final class BoundedBody implements HttpResponse.BodySubscriber<byte[]> {
    private final int limit;
    private final CompletableFuture<byte[]> result = new CompletableFuture<>();
    private final ByteArrayOutputStream bytes = new ByteArrayOutputStream();
    private Flow.Subscription subscription;

    BoundedBody(int limit) {
      this.limit = limit;
    }

    public CompletionStage<byte[]> getBody() {
      return result;
    }

    public void onSubscribe(Flow.Subscription s) {
      subscription = s;
      s.request(1);
    }

    public void onNext(List<ByteBuffer> buffers) {
      try {
        for (ByteBuffer buffer : buffers) {
          int size = buffer.remaining();
          if (size > limit - bytes.size())
            throw new IllegalStateException("Response exceeds 16MiB");
          byte[] part = new byte[size];
          buffer.get(part);
          bytes.writeBytes(part);
        }
        subscription.request(1);
      } catch (Exception failure) {
        subscription.cancel();
        result.completeExceptionally(failure);
      }
    }

    public void onError(Throwable error) {
      result.completeExceptionally(error);
    }

    public void onComplete() {
      result.complete(bytes.toByteArray());
    }
  }
}
