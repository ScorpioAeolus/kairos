package io.github.scorpioaeolus.kairos.jdbc;

import io.github.scorpioaeolus.kairos.jdbc.DeliveryReconciler.*;
import io.github.scorpioaeolus.kairos.jdbc.ReconciliationStore.*;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicBoolean;
import org.slf4j.*;
import org.springframework.transaction.support.TransactionSynchronizationManager;

/** A bounded reader. Never resubmits, cancels or invokes a business callback. */
public final class ReconciliationWorker implements AutoCloseable {
  private static final Logger LOG = LoggerFactory.getLogger(ReconciliationWorker.class);
  interface Observer {
    void report(Result result, boolean down);
    void error();
  }

  private final Observer observer;
  private final DeliveryReconciler reader;
  private final ReconciliationSettings settings;
  private final ReconciliationStore store;
  private final ScheduledExecutorService timer = Executors.newSingleThreadScheduledExecutor(
      new org.springframework.util.CustomizableThreadCreator("kairos-audit-")::createThread);
  private final AtomicBoolean started = new AtomicBoolean(), closed = new AtomicBoolean();

  public ReconciliationWorker(DeliveryReconciler reader, ReconciliationSettings settings) {
    this(reader, settings, null);
  }

  ReconciliationWorker(DeliveryReconciler reader, ReconciliationSettings settings, Observer observer) {
    this.observer = observer;
    this.reader = Objects.requireNonNull(reader);
    this.settings = Objects.requireNonNull(settings);
    store = new ReconciliationStore(reader.template, settings);
  }

  public void start() {
    if (closed.get()) throw new IllegalStateException("Reconciliation worker closed");
    store.checkSchema();
    if (started.compareAndSet(false, true))
      timer.scheduleWithFixedDelay(this::poll, 0, settings.intervalMillis(), TimeUnit.MILLISECONDS);
  }

  private void poll() {
    try {
      runOnce();
    } catch (RuntimeException ex) {
      if (observer != null) observer.error();
      LOG.error("Reconciliation poll failed, retaining checkpoint ({})", ex.getClass().getSimpleName());
    }
  }

  public record Issue(String outboxId, String taskId, String finding, String firstFinding,
      long firstSeenAt, long lastSeenAt, long observations, long retryAt) {}

  public List<Issue> openIssues(Issue after, int limit) {
    return store.openIssues(after, limit);
  }

  /** Expedite the next observation only. Does not change delivery or execution state. */
  public boolean requestRecheck(String outboxId) {
    return store.requestRecheck(outboxId);
  }

  public void runOnce() {
    if (TransactionSynchronizationManager.isActualTransactionActive())
      throw new IllegalStateException("Run reconciliation outside business transactions");
    if (closed.get()) return;
    long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
    Pass pass = store.claim();
    if (pass == null || !proceed(deadline)) return;
    boolean due = store.scanDue(pass);
    List<Pending> retries = pass.retryTurn() || !due ? store.pending() : List.of();
    boolean scanning = due && retries.isEmpty();
    long until = pass.until();
    List<Observation> page;
    if (scanning) {
      if (pass.scanAfter() != 0) until = Math.max(until, store.cutoff());
      page = reader.inspect(pass.cursor().scheduledAt(), until, pass.cursor(), settings.pageSize(),
          () -> proceed(deadline));
    } else {
      page = retry(retries, deadline);
    }
    if (closed.get() || (page.isEmpty() && !proceed(deadline))) return;
    boolean completedWindow = scanning && page.isEmpty();
    if (completedWindow && !pass.retryTurn()) page = retry(store.pending(), deadline);
    if (closed.get()) return;
    Result result = store.finish(pass, page, scanning, completedWindow, until);
    if (observer != null)
      observer.report(result, !page.isEmpty()
          && page.get(page.size() - 1).finding() == Finding.CENTER_UNAVAILABLE);
    if (!result.committed()) {
      LOG.warn("Discarded stale reconciliation page");
    } else if (result.opened() > 0 || result.resolved() > 0) {
      LOG.info("Reconciliation opened={}, resolved={}", result.opened(), result.resolved());
      if (result.opened() > 0) LOG.warn("New reconciliation issues: {}", result.opened());
    }
  }

  private boolean proceed(long deadline) {
    return !closed.get() && System.nanoTime() - deadline < 0;
  }

  private List<Observation> retry(List<Pending> pending, long deadline) {
    List<Observation> result = new ArrayList<>();
    for (Pending item : pending) {
      if (!proceed(deadline)) break;
      Observation observed = reader.recheck(item.cursor(), item.taskId());
      result.add(observed);
      if (observed.finding() == Finding.CENTER_UNAVAILABLE) break;
    }
    return result;
  }

  @Override
  public void close() {
    closed.set(true);
    timer.shutdownNow();
  }
}
