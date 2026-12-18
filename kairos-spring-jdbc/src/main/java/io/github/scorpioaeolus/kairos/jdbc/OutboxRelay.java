package io.github.scorpioaeolus.kairos.jdbc;

import io.github.scorpioaeolus.kairos.client.KairosHttpException;
import io.github.scorpioaeolus.kairos.common.*;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Function;
import org.slf4j.*;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.transaction.support.TransactionSynchronizationManager;

/** Ownership is per claim. HTTP is performed outside the claim and completion statements. */
public final class OutboxRelay implements AutoCloseable {
  private static final Logger LOG = LoggerFactory.getLogger(OutboxRelay.class);
  private static final String DUE =
      " ((status IN ('PENDING','RETRY_WAIT') AND next_retry_at<=?)"
          + " OR (status='SENDING' AND lease_until<=?))";
  private final KairosTemplate template;
  private final Function<TaskRequest, TaskView> send;
  private final JdbcTemplate db;
  private final ScheduledExecutorService timer = Executors.newSingleThreadScheduledExecutor(
      runnable -> {
        Thread thread = new Thread(runnable, "kairos-outbox");
        thread.setDaemon(true);
        return thread;
      });
  private final AtomicBoolean started = new AtomicBoolean(), closed = new AtomicBoolean();
  private final AtomicBoolean awake = new AtomicBoolean(), running = new AtomicBoolean();

  public OutboxRelay(KairosTemplate template, Function<TaskRequest, TaskView> send) {
    this.template = Objects.requireNonNull(template);
    this.send = Objects.requireNonNull(send);
    db = template.db;
  }

  public void start() {
    if (started.compareAndSet(false, true)) {
      template.onCommit(this::wake);
      timer.scheduleWithFixedDelay(this::sweep, 0, 1000, TimeUnit.MILLISECONDS);
    }
  }

  private void wake() {
    if (closed.get() || !awake.compareAndSet(false, true)) return;
    try {
      timer.execute(this::afterCommit);
    } catch (RejectedExecutionException shuttingDown) {
      awake.set(false);
    }
  }

  private void afterCommit() {
    awake.set(false);
    sweep();
  }

  private void sweep() {
    try {
      flush();
    } catch (RuntimeException failure) {
      LOG.error("Outbox scan failed, retaining records: {}", failure.getClass().getSimpleName());
    }
  }

  public void flush() {
    if (TransactionSynchronizationManager.isActualTransactionActive())
      throw new IllegalStateException("Relay must run outside the business transaction");
    if (closed.get() || !running.compareAndSet(false, true)) return;
    try {
      long now = template.now();
      long stop = System.nanoTime() + TimeUnit.SECONDS.toNanos(3);
      List<String> ids = db.queryForList("SELECT id FROM kairos_outbox"
          + " WHERE namespace=? AND application=? AND" + DUE + " ORDER BY next_retry_at,id LIMIT 100",
          String.class, template.namespace, template.application, now, now);
      for (String id : ids) {
        if (closed.get() || System.nanoTime() - stop >= 0) break;
        publish(id);
      }
    } finally {
      running.set(false);
    }
  }

  private record Entry(String key, long scheduledAt, String json, int failures, String business, String type) {}

  private void publish(String id) {
    long now = template.now();
    String owner = UUID.randomUUID().toString();
    int acquired = db.update("UPDATE kairos_outbox SET status='SENDING',lease_owner=?,"
        + "lease_until=?,updated_at=? WHERE id=? AND namespace=? AND application=? AND" + DUE,
        owner, now + 30000, now, id, template.namespace, template.application, now, now);
    if (acquired != 1) return;
    List<Entry> entries = db.query("SELECT idempotency_key,scheduled_at,request_json,retry_count,business_key,task_type"
        + " FROM kairos_outbox WHERE id=? AND lease_owner=? AND status='SENDING'",
        (r, n) -> new Entry(r.getString(1), r.getLong(2), r.getString(3), r.getInt(4),
            r.getString(5), r.getString(6)), id, owner);
    if (entries.isEmpty()) return;
    Entry entry = entries.get(0);
    TaskRequest request;
    try {
      request = template.decode(entry.json(), entry.key(), entry.business(), entry.type(),
          entry.scheduledAt());
    } catch (IllegalArgumentException invalid) {
      finish(id, owner, "DEAD", null, 0, "INVALID_REQUEST");
      return;
    }
    TaskView response;
    try {
      response = send.apply(request);
      if (response == null || !request.equals(response.request())
          || response.scheduledAt() != entry.scheduledAt() || response.id() == null
          || response.id().isBlank()) throw new IllegalStateException("Unconfirmed submission");
    } catch (RuntimeException failure) {
      failed(id, owner, entry.failures(), failure);
      return;
    }
    finish(id, owner, "SENT", response.id(), 0, null);
  }

  private void failed(String id, String owner, int count, RuntimeException failure) {
    int http = failure instanceof KairosHttpException e ? e.status() : 0;
    boolean permanent = http == 400 || http == 409 || http == 413 || http == 422;
    long backoff = Math.min(60000, 500L << Math.min(count, 7));
    long delay = backoff + ThreadLocalRandom.current().nextLong(backoff / 2);
    finish(id, owner, permanent ? "DEAD" : "RETRY_WAIT", null, delay,
        http == 0 ? "UNCONFIRMED" : "HTTP_" + http);
  }

  private void finish(String id, String owner, String status, String taskId, long delay, String error) {
    long now = template.now();
    int changed = db.update("UPDATE kairos_outbox SET status=?,task_id=?,last_error=?,"
        + "retry_count=retry_count+?,next_retry_at=?,updated_at=?,lease_owner=NULL,lease_until=NULL"
        + " WHERE id=? AND status='SENDING' AND lease_owner=? AND lease_until>?",
        status, taskId, error, error == null ? 0 : 1, now + delay, now, id, owner, now);
    if (changed == 1 && error != null)
      LOG.warn("Outbox row {} retained in {} ({})", id, status, error);
  }

  public void close() {
    closed.set(true);
    timer.shutdownNow();
  }
}
