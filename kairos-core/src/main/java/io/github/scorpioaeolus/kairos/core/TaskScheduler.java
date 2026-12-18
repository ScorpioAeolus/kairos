package io.github.scorpioaeolus.kairos.core;

import io.github.scorpioaeolus.kairos.common.*;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.*;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/** In-memory entries are hints; repository state and server-side time authorize every attempt. */
public final class TaskScheduler implements AutoCloseable {
  private static final Logger LOG = LoggerFactory.getLogger(TaskScheduler.class);
  private final TaskRepository repository;
  private final ExecutorDirectory directory;
  private final DispatchTransport transport;
  private final TimerEngine timer;
  private final int capacity;
  private volatile long horizonMillis = 5000;
  private final Map<String, Pending> pending = new ConcurrentHashMap<>();

  private record ScheduleKey(long time, String id, long version)
      implements Comparable<ScheduleKey> {
    public int compareTo(ScheduleKey other) {
      int n = Long.compare(time, other.time);
      if (n == 0) n = id.compareTo(other.id);
      return n == 0 ? Long.compare(version, other.version) : n;
    }
  }

  private final ConcurrentSkipListMap<ScheduleKey, Pending> priority =
      new ConcurrentSkipListMap<>();

  private static final class Pending {
    final long version;
    final long epoch;
    final ScheduleKey key;
    final boolean recovery;
    volatile TimerEngine.Handle handle;

    Pending(TaskRef ref) {
      this.version = ref.version();
      this.epoch = ref.shardEpoch();
      this.recovery = ref.recovery();
      this.key = new ScheduleKey(ref.triggerAt(), ref.id(), ref.version());
    }

    long version() {
      return version;
    }

    void cancel() {
      TimerEngine.Handle h = handle;
      if (h != null) h.cancel();
    }
  }

  private final ThreadPoolExecutor workers;
  private final ScheduledExecutorService scans =
      Executors.newSingleThreadScheduledExecutor(
          r -> {
            Thread t = new Thread(r, "kairos-loader");
            t.setDaemon(true);
            return t;
          });
  private final AtomicBoolean started = new AtomicBoolean(), closed = new AtomicBoolean();
  private final AtomicLong dispatchFailures = new AtomicLong(),
      saturated = new AtomicLong(),
      lastScan = new AtomicLong(),
      lastClockOffset = new AtomicLong();
  private volatile java.util.function.LongConsumer lateness = ms -> {};

  public TaskScheduler(
      TaskRepository repository,
      ExecutorDirectory directory,
      DispatchTransport transport,
      long tickMillis,
      int capacity,
      int concurrency,
      int queueCapacity) {
    if (capacity < 1 || concurrency < 1 || queueCapacity < 1)
      throw new IllegalArgumentException("capacities must be positive");
    this.repository = repository;
    this.directory = directory;
    this.transport = transport;
    this.capacity = capacity;
    timer = new NettyTimerEngine(tickMillis);
    workers =
        new ThreadPoolExecutor(
            concurrency,
            concurrency,
            0,
            TimeUnit.MILLISECONDS,
            new ArrayBlockingQueue<>(queueCapacity),
            r -> {
              Thread t = new Thread(r, "kairos-dispatch");
              t.setDaemon(true);
              return t;
            },
            new ThreadPoolExecutor.AbortPolicy());
  }

  public void setPreloadMillis(long millis) {
    if (millis < 1 || millis > 60000)
      throw new IllegalArgumentException("preload must be 1..60000ms");
    horizonMillis = millis;
  }

  private volatile java.util.function.BiFunction<String, String, GroupPolicy> groupPolicies =
      (ns, app) -> GroupPolicy.defaults();

  public void setGroupPolicyProvider(
      java.util.function.BiFunction<String, String, GroupPolicy> provider) {
    groupPolicies = Objects.requireNonNull(provider);
    if (repository instanceof JdbcTaskRepository jdbc) jdbc.setGroupPolicyProvider(provider);
  }

  private final Map<String, Long> backoff = new ConcurrentHashMap<>();
  private final Map<String, Integer> failures = new ConcurrentHashMap<>();

  private void failedTarget(String instance) {
    int n = failures.merge(instance, 1, (a, b) -> Math.min(8, a + b));
    backoff.put(instance, System.currentTimeMillis() + Math.min(30000, 100L * (1L << n)));
  }

  public void recordLateness(java.util.function.LongConsumer observer) {
    lateness = observer;
  }

  private volatile int recoveryBatch = 100,
      expiryBatch = 100,
      overdueBatch = 1000,
      futureBatch = 1000;
  private volatile long expiryBudgetMillis = 100;
  private final AtomicLong lastAttempt = new AtomicLong(), lastSuccessNanos = new AtomicLong();
  private volatile long startedNanos;
  private volatile ScheduledFuture<?> scanFuture;

  public record HealthSnapshot(boolean ready, String reason, long lastSuccess, long lastAttempt) {}

  public void configureRecovery(
      int recoveryBatch,
      int expiryBatch,
      long expiryBudgetMillis,
      int overdueBatch,
      int futureBatch) {
    if (recoveryBatch < 1
        || recoveryBatch > 5000
        || expiryBatch < 1
        || expiryBatch > 5000
        || overdueBatch < 1
        || overdueBatch > 5000
        || futureBatch < 1
        || futureBatch > 5000
        || expiryBudgetMillis < 1
        || expiryBudgetMillis > 30000)
      throw new IllegalArgumentException("Invalid recovery bounds");
    this.recoveryBatch = recoveryBatch;
    this.expiryBatch = expiryBatch;
    this.expiryBudgetMillis = expiryBudgetMillis;
    this.overdueBatch = overdueBatch;
    this.futureBatch = futureBatch;
  }

  public HealthSnapshot health(long staleMillis, long startupGraceMillis) {
    long time = System.nanoTime(), success = lastScan.get(), attempt = lastAttempt.get();
    String reason;
    boolean ready = false;
    if (closed.get()) reason = "closed";
    else if (!started.get()) reason = "not-started";
    else if (scanFuture != null && scanFuture.isDone()) reason = "scan-aborted";
    else if (success == 0
        && TimeUnit.NANOSECONDS.toMillis(time - startedNanos) <= startupGraceMillis)
      reason = "startup-grace";
    else if (success == 0
        || TimeUnit.NANOSECONDS.toMillis(time - lastSuccessNanos.get()) > staleMillis)
      reason = "scan-stale";
    else {
      reason = "ready";
      ready = true;
    }
    return new HealthSnapshot(ready, reason, success, attempt);
  }

  private void scheduledScan() {
    try {
      scan();
    } catch (Exception e) {
      LOG.error("Task scan failed", e);
    }
  }

  public void start(long scanMillis) {
    if (scanMillis < 10) throw new IllegalArgumentException("scanMillis must be >=10");
    if (closed.get()) throw new IllegalStateException("Scheduler is closed");
    if (started.compareAndSet(false, true)) {
      startedNanos = System.nanoTime();
      scanFuture =
          scans.scheduleWithFixedDelay(this::scheduledScan, 0, scanMillis, TimeUnit.MILLISECONDS);
    }
  }

  public void scan() {
    if (closed.get()) return;
    lastAttempt.set(System.currentTimeMillis());
    repository.expireDue(expiryBatch, expiryBudgetMillis);
    repository.recover(recoveryBatch);
    if (repository instanceof JdbcTaskRepository jdbc) jdbc.refreshShards();
    long databaseNow = repository.now(),
        offset = databaseNow - System.currentTimeMillis(),
        old = lastClockOffset.getAndSet(offset);
    if (lastScan.get() != 0 && Math.abs(offset - old) > 1000) {
      for (Pending entry : pending.values()) entry.cancel();
      pending.clear();
      priority.clear();
      LOG.warn("Clock offset changed; reloading wheel");
    }
    int dueBudget = Math.min(overdueBatch, Math.max(1, capacity * 3 / 4));
    int futureBudget = Math.min(futureBatch, Math.max(1, capacity - Math.max(1, capacity * 3 / 4)));
    List<TaskRef> due = repository.loadFair(-1, databaseNow, dueBudget);
    Map<String, Integer> weights = new HashMap<>();
    fairEnqueue(due, databaseNow, weights);
    List<TaskRef> future =
        repository.loadFair(databaseNow, databaseNow + horizonMillis, futureBudget);
    fairEnqueue(future, databaseNow, weights);
    lastSuccessNanos.set(System.nanoTime());
    lastScan.set(System.currentTimeMillis());
  }

  private void fairEnqueue(List<TaskRef> refs, long now, Map<String, Integer> weights) {
    Map<String, ArrayDeque<TaskRef>> groups = new LinkedHashMap<>();
    for (TaskRef ref : refs)
      groups
          .computeIfAbsent(
              GroupPolicy.id(ref.namespace(), ref.application()), k -> new ArrayDeque<>())
          .add(ref);
    while (!groups.isEmpty()) {
      var iterator = groups.entrySet().iterator();
      while (iterator.hasNext()) {
        var group = iterator.next();
        ArrayDeque<TaskRef> queue = group.getValue();
        TaskRef first = queue.peek();
        Integer weight = weights.get(group.getKey());
        if (weight == null) {
          weight = groupPolicies.apply(first.namespace(), first.application()).weight();
          weights.put(group.getKey(), weight);
        }
        for (int i = 0; i < weight && !queue.isEmpty(); i++) enqueue(queue.remove(), now);
        if (queue.isEmpty()) iterator.remove();
      }
    }
  }

  public void enqueue(TaskView task) {
    if (task.status() != TaskStatus.WAITING && task.status() != TaskStatus.RETRY_WAIT) return;
    enqueue(
        new TaskRef(
            task.id(),
            task.version(),
            task.nextTriggerAt(),
            task.request().namespace(),
            task.request().application(),
            task.request().callback(),
            task.request().handlerVersion()),
        repository.now());
  }

  private synchronized void enqueue(TaskRef hint, long now) {
    TaskRef ref = repository instanceof JdbcTaskRepository jdbc ? jdbc.ownedHint(hint) : hint;
    if (ref == null) return;
    if (closed.get() || ref.triggerAt() > now + horizonMillis) return;
    Pending previous = pending.get(ref.id());
    if (previous != null
        && previous.epoch == ref.shardEpoch() && previous.version() == ref.version()
        && previous.recovery == ref.recovery()) return;
    if (previous == null && !admit(ref, now)) return;
    if (previous != null) {
      previous.cancel();
      priority.remove(previous.key, previous);
    }
    Pending entry = new Pending(ref);
    pending.put(ref.id(), entry);
    priority.put(entry.key, entry);
    if (ref.triggerAt() <= now) submitDispatch(ref, entry);
    else entry.handle = timer.schedule(() -> submitDispatch(ref, entry), ref.triggerAt() - now);
  }

  private void submitDispatch(TaskRef ref, Pending entry) {
    try {
      workers.execute(() -> dispatchPending(ref, entry));
    } catch (RejectedExecutionException e) {
      forget(ref.id(), entry);
      saturated.incrementAndGet();
    }
  }

  private void dispatchPending(TaskRef ref, Pending entry) {
    try {
      if (!closed.get()) dispatch(ref);
    } finally {
      forget(ref.id(), entry);
    }
  }

  /** Called under enqueue's monitor; inspect only bounded in-memory hints, never JDBC. */
  private boolean admit(TaskRef ref, long now) {
    // Once due, a single hint must receive its bounded dispatch opportunity. Repeated
    // scans may rotate candidates faster than the timer ticks, so never cancel it here.
    if (capacity == 1 && !pending.isEmpty()) {
      Pending occupied = pending.values().iterator().next();
      if (occupied.key.time() <= now) return false;
    }
    boolean future = ref.triggerAt() > now;
    int dueLimit = capacity == 1 ? 1 : capacity - Math.max(1, capacity / 4);
    // Total entries bound every subset. Only scan the wheel when a limit can bind.
    int subsetLimit = ref.recovery() ? Math.max(1, capacity / 4) : (future ? capacity : dueLimit);
    if (pending.size() < subsetLimit) return true;
    int dueCount = 0, recoveryCount = 0;
    Pending latestDue = null, latestNormal = null, latestRecovery = null;
    for (Pending entry : pending.values()) {
      if (entry.recovery) {
        recoveryCount++;
        if (latestRecovery == null || latestRecovery.key.compareTo(entry.key) < 0)
          latestRecovery = entry;
      } else {
        if (latestNormal == null || latestNormal.key.compareTo(entry.key) < 0) latestNormal = entry;
        if (entry.key.time() <= now) {
          dueCount++;
          if (latestDue == null || latestDue.key.compareTo(entry.key) < 0) latestDue = entry;
        }
      }
    }
    if (ref.recovery() && recoveryCount >= Math.max(1, capacity / 4)) {
      saturated.incrementAndGet();
      if (latestRecovery == null || latestRecovery.key.time() <= ref.triggerAt()) return false;
      return evictHint(latestRecovery);
    }
    boolean dueFull = !ref.recovery() && !future && dueCount >= dueLimit;
    if (!dueFull && pending.size() < capacity) return true;
    saturated.incrementAndGet();
    Pending victim = latestDue;
    if (victim == null && (future || ref.recovery())) victim = latestNormal;
    // A single slot cannot reserve recovery and ordinary work simultaneously. The loader
    // rotates groups, so replace only the hint; every durable schedule remains reloadable.
    if (victim == null && capacity == 1 && !ref.recovery() && latestRecovery != null)
      return evictHint(latestRecovery);
    if (victim == null) return false;
    if (!ref.recovery()
        && ((!future && victim.key.time() <= ref.triggerAt())
            || (future && victim.key.time() > now && victim.key.time() <= ref.triggerAt())))
      return false;
    return evictHint(victim);
  }

  private boolean evictHint(Pending victim) {
    if (!pending.remove(victim.key.id(), victim)) return false;
    victim.cancel();
    priority.remove(victim.key, victim);
    return true;
  }

  // Serialize both indexes with enqueue; identity checks also fence stale callbacks after reentry.
  private synchronized void forget(String id, Pending entry) {
    if (pending.remove(id, entry)) priority.remove(entry.key, entry);
  }

  public void dispatch(TaskRef ref) {
    try {
      Optional<ExecutorRegistration> target = directory.select(ref);
      if (target.isEmpty()) {
        repository.routeUnavailable(ref);
        return;
      }
      ExecutorRegistration selected = target.get();
      if (selected.draining() || !ref.namespace().equals(selected.namespace())
          || !ref.application().equals(selected.application())
          || !selected.callbacks().contains(new CallbackKey(ref.callback(), ref.handlerVersion()))) {
        dispatchFailures.incrementAndGet();
        return;
      }
      String instance = selected.instanceId();
      if (!groupPolicies.apply(ref.namespace(), ref.application()).dispatching()
          || backoff.getOrDefault(instance, 0L) > System.currentTimeMillis()) return;
      Optional<Execution> execution = repository.claim(ref, instance, 30000);
      if (execution.isEmpty()) return;
      Execution claimed = execution.get();
      lateness.accept(Math.max(0, repository.now() - ref.triggerAt()));
      transport.sendAsync(selected, claimed)
          .whenComplete((reply, error) -> handleDelivery(claimed, reply, error));
    } catch (Exception e) {
      dispatchFailures.incrementAndGet();
      LOG.warn("Dispatch failed for task {}; lease recovery retained", ref.id(), e);
    }
  }

  private void handleDelivery(Execution claimed, DeliveryReply reply, Throwable error) {
    String instance = claimed.instanceId();
    if (error != null || reply == null || reply.status() == null) {
      dispatchFailures.incrementAndGet();
      failedTarget(instance);
    } else if (reply.status() == DeliveryReply.Status.BUSY
        || reply.status() == DeliveryReply.Status.REJECTED) {
      failedTarget(instance);
      if (repository instanceof JdbcTaskRepository jdbc)
        jdbc.reject(claimed.signal(), 200);
    } else {
      failures.remove(instance);
      backoff.remove(instance);
    }
  }

  public int pendingCount() {
    return pending.size();
  }

  public long dispatchFailures() {
    return dispatchFailures.get();
  }

  public long saturatedCount() {
    return saturated.get();
  }

  public long lastScan() {
    return lastScan.get();
  }

  public void close() {
    if (!closed.compareAndSet(false, true)) return;
    scans.shutdownNow();
    timer.close();
    pending.clear();
    priority.clear();
    workers.shutdown();
    try {
      if (!workers.awaitTermination(10, TimeUnit.SECONDS)) workers.shutdownNow();
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      workers.shutdownNow();
    }
  }
}
