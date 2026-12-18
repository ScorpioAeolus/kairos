package io.github.scorpioaeolus.kairos.client;

import io.github.scorpioaeolus.kairos.common.*;
import java.net.URLEncoder;
import java.nio.charset.StandardCharsets;
import java.util.*;

public final class KairosClient implements CenterGateway {
  private final String base, token, namespace, application;
  private final JsonHttp http = new JsonHttp();

  private final JsonHttp results;

  public KairosClient(String base, String token, String namespace, String application) {
    this(base, token, namespace, application, java.time.Duration.ofSeconds(5));
  }

  public KairosClient(String base, String token, String namespace, String application,
      java.time.Duration resultTimeout) {
    results = new JsonHttp(resultTimeout);
    Checks.text(base, "centerUrl", 512);
    Checks.text(token, "token", 256);
    Checks.text(namespace, "namespace", 64);
    Checks.text(application, "application", 64);
    java.net.URI uri = java.net.URI.create(base);
    Checks.require(
        ("http".equals(uri.getScheme()) || "https".equals(uri.getScheme()))
            && uri.getHost() != null,
        "Invalid center URL");
    this.base = base;
    this.token = token;
    this.namespace = namespace;
    this.application = application;
  }

  private String encode(String s) {
    return URLEncoder.encode(s, StandardCharsets.UTF_8);
  }

  public TaskView submit(TaskRequest request) {
    Checks.require(
        namespace.equals(request.namespace()) && application.equals(request.application()),
        "Submission scope mismatch");
    return http.call(base, "/api/tasks", token, "POST", request, TaskView.class);
  }

  public TaskView submitAfter(
      String callback, String businessKey, String key, long delayMillis, String payload) {
    return submit(
        new TaskRequest(
            namespace,
            application,
            callback,
            1,
            businessKey,
            key,
            null,
            delayMillis,
            payload,
            1,
            3));
  }

  public TaskView find(String id) {
    return http.call(base, "/api/tasks/" + encode(id), token, "GET", null, TaskView.class);
  }

  public boolean cancel(String id) {
    return http.call(
        base, "/api/tasks/" + encode(id) + "/cancel", token, "POST", null, Boolean.class);
  }

  public List<TaskView> list(TaskQuery q) {
    Checks.require(
        namespace.equals(q.namespace()) && application.equals(q.application()),
        "Query scope mismatch");
    String path = "/api/tasks?limit=" + q.limit() + "&afterCreatedAt=" + q.afterCreatedAt();
    if (q.afterId() != null) path += "&afterId=" + encode(q.afterId());
    if (q.businessKey() != null) path += "&businessKey=" + encode(q.businessKey());
    if (q.callback() != null) path += "&callback=" + encode(q.callback());
    if (q.status() != null) path += "&status=" + q.status();
    if (q.from() != null) path += "&from=" + q.from();
    if (q.to() != null) path += "&to=" + q.to();
    return Arrays.asList(http.call(base, path, token, "GET", null, TaskView[].class));
  }

  public boolean reportAudit(AuditReport report) {
    return Boolean.TRUE.equals(http.call(base, "/internal/reconciliation", token, "POST",
        report, Boolean.class));
  }

  public void register(ExecutorRegistration r) {
    Checks.require(
        namespace.equals(r.namespace()) && application.equals(r.application()),
        "Registration scope mismatch");
    http.call(base, "/internal/executors/register", token, "POST", r, Void.class);
  }

  public boolean start(AttemptSignal s) {
    return http.call(base, "/internal/attempts/start", token, "POST", s, Boolean.class);
  }

  public boolean heartbeat(AttemptSignal s) {
    return http.call(base, "/internal/attempts/heartbeat", token, "POST", s, Boolean.class);
  }

  public void heartbeatBatch(List<AttemptSignal> signals) {
    http.call(base, "/internal/attempts/heartbeats", token, "POST", signals, Void.class);
  }

  public AttemptView attemptStatus(AttemptSignal s) {
    return http.call(base, "/internal/attempts/status", token, "POST", s, AttemptView.class);
  }

  public CompletionReceipt receive(Completion c) {
    return results.call(
        base, "/internal/attempts/complete-v2", token, "POST", c, CompletionReceipt.class);
  }

  // Optional bulk capability used by the bounded replay worker. Older centers keep v2.
  private volatile boolean legacyResults;

  public int resultBatchSize() {
    return legacyResults ? 1 : 10;
  }

  public List<CompletionReceipt> receiveResults(List<Completion> batch) {
    if (batch.size() == 1) return List.of(receive(batch.get(0)));
    try {
      List<CompletionReceipt> receipts = new ArrayList<>();
      for (BatchReceipt row : receiveBatch(batch)) receipts.add(row.receipt());
      return receipts;
    } catch (KairosHttpException failure) {
      if (failure.status() == 404 || failure.status() == 405) legacyResults = true;
      throw failure;
    }
  }

  public List<BatchReceipt> receiveBatch(List<Completion> batch) {
    List<Completion> items = List.copyOf(batch);
    Checks.require(!items.isEmpty() && items.size() <= 50, "Expected 1..50 completions");
    BatchReceipt[] receipts = http.call(base, "/internal/attempts/results/batch",
        token, "POST", items, BatchReceipt[].class);
    if (receipts == null || receipts.length != items.size())
      throw new IllegalStateException("Incomplete batch receipt");
    for (int i = 0; i < receipts.length; i++) {
      BatchReceipt reply = receipts[i];
      Completion sent = items.get(i);
      if (reply == null || !sent.signal().attemptId().equals(reply.attemptId())
          || sent.lateEvidence() != reply.lateEvidence())
        throw new IllegalStateException("Mismatched batch receipt");
    }
    return List.of(receipts);
  }

  public boolean complete(Completion c) {
    return http.call(base, "/internal/attempts/complete", token, "POST", c, Boolean.class);
  }
}
