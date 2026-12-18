package io.github.scorpioaeolus.kairos.client;

import io.github.scorpioaeolus.kairos.common.*;
import java.io.IOException;
import java.util.*;
import java.util.concurrent.*;
import java.util.function.Consumer;
import org.slf4j.*;

/** One scan at a time. In-flight calls can outlive their scan but never their directory lock. */
final class ResultReporter {
  private static final Logger LOG = LoggerFactory.getLogger(ResultReporter.class);
  private final CenterGateway center;
  private final ResultOutbox outbox;
  private final Consumer<String> acknowledged;
  private final ReporterSettings settings;
  private final ThreadPoolExecutor requests;
  private final java.util.concurrent.atomic.AtomicInteger inFlight = new java.util.concurrent.atomic.AtomicInteger();
  private final Set<String> pending = ConcurrentHashMap.newKeySet();
  private final Map<String, Retry> retries = new ConcurrentHashMap<>();
  private final Circuit circuit = new Circuit();
  private volatile boolean overloaded;

  private record Retry(int count, long after) {}

  ResultReporter(CenterGateway center, ResultOutbox outbox, Consumer<String> acknowledged,
      ReporterSettings settings, ThreadFactory factory) {
    this.center = center;
    this.outbox = outbox;
    this.acknowledged = acknowledged;
    this.settings = settings;
    int size = settings.concurrency();
    requests = new ThreadPoolExecutor(size, size, 0, TimeUnit.MILLISECONDS,
        new ArrayBlockingQueue<>(size), factory, new ThreadPoolExecutor.AbortPolicy());
    refreshCapacity();
  }

  boolean draining() {
    return overloaded || circuit.open();
  }

  private void refreshCapacity() {
    int limit = settings.maxPendingResults();
    int threshold = overloaded ? limit / 2 : limit - limit * 15 / 100;
    overloaded = outbox.size() >= threshold || !outbox.hasSpace(settings.minFreeBytes());
  }

  private boolean eligible(Completion completion) {
    if (pending.contains(completion.signal().attemptId())) return false;
    Retry retry = retries.get(ResultOutbox.key(completion));
    return retry == null || System.nanoTime() - retry.after() >= 0;
  }

  void flush(Set<String> unsaved) throws InterruptedException {
    refreshCapacity();
    if (circuit.cooling() || requests.isShutdown()) return;
    List<Completion> page = outbox.load(settings.batchSize(), this::eligible);
    long end = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(settings.batchBudget());
    var done = new ExecutorCompletionService<Void>(requests);
    int running = 0;
    Iterator<Completion> remaining = page.iterator();
    while (System.nanoTime() - end < 0 && !requests.isShutdown()) {
      if (remaining.hasNext() && inFlight.get() < settings.concurrency() && circuit.permits()) {
        List<Completion> batch = reserve(remaining, unsaved);
        if (batch.isEmpty()) continue;
        inFlight.incrementAndGet();
        try {
          done.submit(() -> deliver(batch), null);
          running++;
        } catch (RejectedExecutionException shutdown) {
          release(batch);
          break;
        }
      } else {
        if (running == 0) break;
        Future<Void> finished = done.poll(end - System.nanoTime(), TimeUnit.NANOSECONDS);
        if (finished == null) break;
        running--;
        try {
          finished.get();
        } catch (ExecutionException failed) {
          if (failed.getCause() instanceof Error fatal) throw fatal;
          throw new IllegalStateException("Result worker failed", failed.getCause());
        }
      }
    }
    refreshCapacity();
  }

  private List<Completion> reserve(Iterator<Completion> remaining, Set<String> unsaved) {
    int max = circuit.open() ? 1 : Math.max(1, Math.min(50, center.resultBatchSize()));
    List<Completion> batch = new ArrayList<>(max);
    while (remaining.hasNext() && batch.size() < max) {
      Completion c = remaining.next();
      String id = c.signal().attemptId();
      if (unsaved.contains(id) || unsaved.contains(ResultOutbox.key(c)) || !pending.add(id)) continue;
      batch.add(c);
    }
    return batch;
  }

  private void release(List<Completion> batch) {
    for (Completion c : batch) pending.remove(c.signal().attemptId());
    inFlight.decrementAndGet();
  }

  private void deliver(List<Completion> batch) {
    try {
      List<CompletionReceipt> receipts = center.receiveResults(batch);
      if (receipts == null || receipts.size() != batch.size())
        throw new IOException("Incomplete batch");
      int confirmed = 0;
      for (int i = 0; i < batch.size(); i++) {
        Completion item = batch.get(i);
        CompletionReceipt receipt = receipts.get(i);
        if (receipt == null) retry(item, "Unconfirmed");
        else {
          confirm(item, receipt);
          confirmed++;
        }
      }
      if (confirmed > 0) circuit.success();
      else circuit.failure(new IOException("Batch unconfirmed"));
    } catch (Exception failure) {
      circuit.failure(failure);
      for (Completion item : batch) retry(item, failure.getClass().getSimpleName());
    } finally {
      release(batch);
    }
  }

  private void confirm(Completion item, CompletionReceipt receipt) {
    try {
      outbox.acknowledge(item, receipt);
      retries.remove(ResultOutbox.key(item));
      acknowledged.accept(item.signal().attemptId());
    } catch (RuntimeException disk) {
      retry(item, "Disk");
    }
  }

  private void retry(Completion completion, String reason) {
    String key = ResultOutbox.key(completion);
    Retry prior = retries.get(key);
    int count = prior == null ? 1 : Math.min(8, prior.count() + 1);
    long delay = Math.min(30000, 200L << count);
    delay += ThreadLocalRandom.current().nextLong(delay / 2 + 1);
    retries.put(key, new Retry(count, System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(delay)));
    LOG.warn("Result delivery retained for retry, attempt {}, error {}", key, reason);
  }

  void shutdown() {
    requests.shutdownNow();
  }

  boolean await(long millis) throws InterruptedException {
    return requests.awaitTermination(millis, TimeUnit.MILLISECONDS);
  }

  private final class Circuit {
    private int failures;
    private long reopenAt;
    private boolean open;

    synchronized boolean open() {
      return open;
    }

    synchronized boolean cooling() {
      return open && System.nanoTime() - reopenAt < 0;
    }

    synchronized boolean permits() {
      return !open || (!cooling() && pending.isEmpty());
    }

    synchronized void success() {
      // Do not let a concurrent, older success undo a newly opened circuit.
      if (open && (cooling() || pending.size() > 1)) return;
      failures = 0;
      open = false;
    }

    synchronized void failure(Exception failure) {
      if (!open && !unavailable(failure)) return;
      if (++failures < settings.failureThreshold()) return;
      if (!open) LOG.warn("Result channel paused after repeated center failures");
      open = true;
      reopenAt = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(settings.cooldown());
    }

    private boolean unavailable(Exception failure) {
      if (failure instanceof KairosHttpException http)
        return http.status() >= 500 || http.status() == 429 || http.status() == 401
            || http.status() == 403;
      Throwable reason = failure;
      for (int depth = 0; reason != null && depth < 12; depth++) {
        if (reason instanceof IOException || reason instanceof TimeoutException) return true;
        reason = reason.getCause();
      }
      return false;
    }
  }
}
