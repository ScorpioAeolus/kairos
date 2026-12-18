package io.github.scorpioaeolus.kairos.client;

import io.github.scorpioaeolus.kairos.common.*;
import java.nio.file.Path;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.*;
import org.slf4j.*;

public final class ExecutorRuntime implements AutoCloseable {
  private static final Logger LOG = LoggerFactory.getLogger(ExecutorRuntime.class);
  private final CenterGateway center;
  private final String namespace, application, address, instance = UUID.randomUUID().toString();
  private final Map<CallbackKey, DelayTaskHandler> handlers = new HashMap<>();
  private final ResultOutbox outbox;
  private final ThreadPoolExecutor workers;
  private final Semaphore capacity;
  private final ConcurrentMap<String, Execution> active = new ConcurrentHashMap<>();
  private final ConcurrentMap<String, Completion> unsaved = new ConcurrentHashMap<>();
  private final ConcurrentMap<String, AttemptSignal> reporting = new ConcurrentHashMap<>();
  private final ScheduledExecutorService heartbeat =
      Executors.newSingleThreadScheduledExecutor(daemon("kairos-heartbeat"));
  private final ScheduledExecutorService reporter =
      Executors.newSingleThreadScheduledExecutor(daemon("kairos-results"));
  private final AtomicBoolean closed = new AtomicBoolean(), started = new AtomicBoolean();
  private final ScheduledExecutorService watchdog;
  private final AtomicBoolean flushing = new AtomicBoolean();
  private final AtomicBoolean reportScheduled = new AtomicBoolean();
  private final ResultReporter replay;
  private final AtomicBoolean healthy = new AtomicBoolean(true);

  private static ThreadFactory daemon(String name) {
    return r -> {
      Thread t = new Thread(r, name);
      t.setDaemon(true);
      return t;
    };
  }

  public ExecutorRuntime(
      CenterGateway center,
      String namespace,
      String application,
      String address,
      List<DelayTaskHandler> callbacks,
      Path directory,
      int concurrency) {
    this(center, namespace, application, address, callbacks, directory, concurrency,
        ReporterSettings.defaults());
  }

  public ExecutorRuntime(CenterGateway center, String namespace, String application,
      String address, List<DelayTaskHandler> callbacks, Path directory, int concurrency,
      ReporterSettings settings) {
    Objects.requireNonNull(settings);
    Checks.require(concurrency > 0 && concurrency <= 128, "concurrency must be 1..128");
    this.center = center;
    this.namespace = namespace;
    this.application = application;
    this.address = address;
    for (DelayTaskHandler h : callbacks)
      if (handlers.put(new CallbackKey(h.name(), h.version()), h) != null)
        throw new IllegalArgumentException("Duplicate callback: " + h.name());
    new ExecutorRegistration(namespace, application, instance, address, handlers.keySet(), false);
    outbox = new ResultOutbox(directory);
    try {
      replay = new ResultReporter(center, outbox, this::acknowledged, settings, daemon("kairos-report"));
    } catch (RuntimeException failure) {
      outbox.close();
      throw failure;
    }
    capacity = new Semaphore(concurrency);
    watchdog = Executors.newScheduledThreadPool(concurrency, daemon("kairos-deadline"));
    workers =
        new ThreadPoolExecutor(
            concurrency,
            concurrency,
            0,
            TimeUnit.MILLISECONDS,
            new SynchronousQueue<>(),
            daemon("kairos-handler"),
            new ThreadPoolExecutor.AbortPolicy());
  }

  public String instanceId() {
    return instance;
  }

  public ExecutorRegistration registration() {
    return new ExecutorRegistration(
        namespace,
        application,
        instance,
        address,
        handlers.keySet(),
        closed.get() || !healthy.get() || replay.draining());
  }

  public void start() {
    if (started.compareAndSet(false, true)) {
      heartbeat.scheduleWithFixedDelay(this::heartbeat, 0, 3000, TimeUnit.MILLISECONDS);
      reporter.scheduleWithFixedDelay(this::flushResults, 0, 1000, TimeUnit.MILLISECONDS);
    }
  }

  private void heartbeat() {
    try {
      center.register(registration());
    } catch (Exception e) {
      LOG.warn("Executor registration failed", e);
    }
    Set<AttemptSignal> signals = new HashSet<>(reporting.values());
    for (Execution execution : active.values()) signals.add(execution.signal());
    try {
      center.heartbeatBatch(List.copyOf(signals));
    } catch (Exception e) {
      LOG.warn("Execution heartbeat batch failed", e);
    }
  }

  public synchronized DeliveryReply accept(Execution e) {
    if (e == null
        || e.task() == null
        || !instance.equals(e.instanceId())
        || !namespace.equals(e.task().request().namespace())
        || !application.equals(e.task().request().application())
        || !handlers.containsKey(
            new CallbackKey(e.task().request().callback(), e.task().request().handlerVersion())))
      return new DeliveryReply(DeliveryReply.Status.REJECTED);
    if (active.containsKey(e.attemptId()) || reporting.containsKey(e.attemptId()))
      return new DeliveryReply(DeliveryReply.Status.DUPLICATE);
    if (closed.get() || !healthy.get() || replay.draining() || reporting.size() >= 256 || !capacity.tryAcquire())
      return new DeliveryReply(DeliveryReply.Status.BUSY);
    active.put(e.attemptId(), e);
    try {
      workers.execute(() -> run(e));
      return new DeliveryReply(DeliveryReply.Status.ACCEPTED);
    } catch (RejectedExecutionException failure) {
      active.remove(e.attemptId());
      capacity.release();
      return new DeliveryReply(DeliveryReply.Status.BUSY);
    }
  }

  private void run(Execution e) {
    try {
      boolean permitted = false;
      Long deadline = null;
      Long leaseUntil = null;
      PermitBudget permitBudget = null;
      for (int i = 0; i < 5 && !closed.get(); i++) {
        long sentNanos = System.nanoTime();
        try {
          permitted = false;
          if (!center.start(e.signal())) return;
          AttemptView status = center.attemptStatus(e.signal());
          if (status == null) permitted = true; // Legacy gateway compatibility.
          if (status != null) {
            permitted = valid(e, status);
            deadline = status.executionDeadlineAt();
            leaseUntil = status.leaseUntil();
            permitBudget = permitBudget(e, status, sentNanos);
          }
          break;
        } catch (Exception network) {
          permitted = false;
          try {
            long statusSentNanos = System.nanoTime();
            AttemptView status = center.attemptStatus(e.signal());
            if (status != null) {
              if (valid(e, status)) {
                permitted = true;
                deadline = status.executionDeadlineAt();
                leaseUntil = status.leaseUntil();
                permitBudget = permitBudget(e, status, statusSentNanos);
                break;
              }
              if (!"DISPATCHING".equals(status.state()) || !status.leaseValid()) return;
            }
          } catch (Exception unavailable) {
            /* Retry permission, never infer permission from silence. */
          }
          try {
            Thread.sleep(Math.min(2000, 100L << i) + ThreadLocalRandom.current().nextLong(100));
          } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            return;
          }
        }
      }
      if (!permitted) return;
      TaskResult cutoff = preInvocationCutoff(e, deadline, leaseUntil, permitBudget);
      if (cutoff != null) {
        queue(new Completion(e.signal(), cutoff));
        return;
      }
      AtomicBoolean reported = new AtomicBoolean();
      Thread businessThread = Thread.currentThread();
      long timeout = e.task().request().policy().executionTimeoutMillis();
      timeout =
          Math.min(timeout, TaskTiming.processingDeadline(e.task()) - System.currentTimeMillis());
      if (deadline != null)
        timeout = Math.min(timeout, Math.max(0, deadline - System.currentTimeMillis()));
      if (permitBudget != null)
        timeout =
            Math.min(
                timeout, TimeUnit.NANOSECONDS.toMillis(permitBudget.executionRemainingNanos()));
      ScheduledFuture<?> alarm =
          watchdog.schedule(
              () -> reportTimeout(e, businessThread, reported),
              Math.max(0, timeout),
              TimeUnit.MILLISECONDS);
      TaskResult result;
      try {
        DelayTaskHandler handler =
            handlers.get(
                new CallbackKey(
                    e.task().request().callback(), e.task().request().handlerVersion()));
        synchronized (reported) {
          // A delayed watchdog/status response must never license entry with a stale budget.
          cutoff = preInvocationCutoff(e, deadline, leaseUntil, permitBudget);
          if (reported.get()) return;
          if (cutoff != null) {
            reported.set(true);
            alarm.cancel(false);
            queue(new Completion(e.signal(), cutoff));
            return;
          }
        }
        result = Objects.requireNonNull(e.recovery() ? handler.recover(e) : handler.execute(e));
        // Only this runtime can prove that callback entry never occurred.
        if (result.outcome() == TaskResult.Outcome.EXPIRED)
          result =
              TaskResult.unknown("Handler returned reserved EXPIRED outcome after callback entry");
      } catch (Exception failure) {
        LOG.warn("Business callback failed for {}, error {}", e.task().id(),
            failure.getClass().getSimpleName());
        result = TaskResult.unknown("Callback exception: " + failure.getClass().getSimpleName());
      }
      alarm.cancel(false);
      synchronized (reported) {
        if (reported.compareAndSet(false, true)) queue(new Completion(e.signal(), result));
        else queue(new Completion(e.signal(), result, true));
      }
    } finally {
      active.remove(e.attemptId());
      capacity.release();
    }
  }

  private void reportTimeout(Execution e, Thread businessThread, AtomicBoolean reported) {
    synchronized (reported) {
      if (reported.compareAndSet(false, true)) {
        businessThread.interrupt();
        queue(new Completion(e.signal(), TaskResult.unknown("Execution deadline exceeded")));
      }
    }
  }

  private TaskResult preInvocationCutoff(
      Execution e, Long executionDeadline, Long leaseUntil, PermitBudget permitBudget) {
    long now = System.currentTimeMillis();
    if (TaskTiming.expiredBeforeStart(e.task(), now, e.recovery())) {
      if (e.recovery())
        return TaskResult.unknown("Recovery processing budget exhausted before entry");
      String reason =
          now >= TaskTiming.processingDeadline(e.task())
              ? "Processing budget exhausted before callback entry"
              : "Business start deadline reached before callback entry";
      return TaskResult.expired(reason);
    }
    if (permitBudget != null && permitBudget.entryRemainingNanos() <= 0)
      return TaskResult.unknown("Conservative server permit budget elapsed before callback entry");
    if ((executionDeadline != null && now >= executionDeadline)
        || (leaseUntil != null && now >= leaseUntil))
      return TaskResult.unknown(
          "Attempt execution deadline or lease elapsed before callback entry");
    return null;
  }

  private PermitBudget permitBudget(Execution e, AttemptView status, long sentNanos) {
    if (status.serverTime() <= 0 || status.executionDeadlineAt() == null)
      return null; // Legacy gateway without a server clock sample.
    // Anchor before the RPC: response transit consumes budget even when the local clock is slow.
    // Business-start and sampled lease deadlines fence entry, not an already-running callback.
    long executionLimit =
        Math.min(TaskTiming.processingDeadline(e.task()), status.executionDeadlineAt());
    long entryLimit =
        Math.min(
            Math.min(status.leaseUntil(), executionLimit),
            TaskTiming.startDeadline(e.task(), e.recovery()));
    return new PermitBudget(
        sentNanos,
        remainingNanos(entryLimit, status.serverTime()),
        remainingNanos(executionLimit, status.serverTime()));
  }

  private long remainingNanos(long deadline, long serverTime) {
    if (deadline <= serverTime) return 0;
    return TimeUnit.MILLISECONDS.toNanos(deadline - serverTime);
  }

  private record PermitBudget(long sentNanos, long entryNanos, long executionNanos) {
    long entryRemainingNanos() {
      return entryNanos - (System.nanoTime() - sentNanos);
    }

    long executionRemainingNanos() {
      return executionNanos - (System.nanoTime() - sentNanos);
    }
  }

  private boolean valid(Execution e, AttemptView s) {
    return e.attemptId().equals(s.attemptId())
        && e.task().id().equals(s.taskId())
        && instance.equals(s.instanceId())
        && "RUNNING".equals(s.state())
        && s.leaseValid()
        && s.leaseUntil() > System.currentTimeMillis()
        && s.executionDeadlineAt() != null
        && s.executionDeadlineAt() > System.currentTimeMillis();
  }

  private void queue(Completion c) {
    reporting.put(c.signal().attemptId(), c.signal());
    unsaved.put(ResultOutbox.key(c), c);
    persist(c);
    if (started.get() && !closed.get() && reportScheduled.compareAndSet(false, true)) {
      try {
        reporter.execute(this::reportPersisted);
      } catch (RejectedExecutionException shutdown) {
        reportScheduled.set(false);
        // The outbox remains authoritative when shutdown races with a completion.
      }
    }
  }

  private void reportPersisted() {
    // Coalesce arrivals while queued. During a flush at most one follow-up can be queued.
    reportScheduled.set(false);
    flushResults();
  }

  private void persist(Completion c) {
    boolean interrupted = Thread.interrupted();
    try {
      outbox.save(c);
      unsaved.remove(ResultOutbox.key(c), c);
    } catch (Exception disk) {
      healthy.set(false);
      LOG.error("Result persistence failed; executor stops accepting tasks", disk);
    } finally {
      if (interrupted) Thread.currentThread().interrupt();
    }
  }

  private void acknowledged(String id) {
    if (!outbox.hasPending(id) && !unsaved.containsKey(id) && !unsaved.containsKey(id + ":late"))
      reporting.remove(id);
  }

  public void flushResults() {
    if (closed.get() || !flushing.compareAndSet(false, true)) return;
    try {
      for (Completion completion : unsaved.values()) persist(completion);
      replay.flush(unsaved.keySet());
      healthy.set(unsaved.isEmpty());
    } catch (InterruptedException interrupted) {
      Thread.currentThread().interrupt();
    } catch (Exception failure) {
      healthy.set(false);
      LOG.error("Result replay failed", failure);
    } finally {
      flushing.set(false);
    }
  }

  public int activeCount() {
    return active.size();
  }

  public int pendingResults() {
    return outbox.size();
  }

  public void close() {
    if (!closed.compareAndSet(false, true)) return;
    heartbeat.shutdownNow();
    reporter.shutdownNow();
    watchdog.shutdownNow();
    workers.shutdownNow();
    replay.shutdown();
    try {
      if (awaitStop(2000)) {
        releaseOutbox();
        return;
      }
    } catch (InterruptedException interrupted) {
      Thread.currentThread().interrupt();
    }
    LOG.warn("Outbox retained until active workers exit");
    daemon("kairos-close").newThread(this::finishShutdown).start();
  }

  private boolean awaitStop(long millis) throws InterruptedException {
    return workers.awaitTermination(millis, TimeUnit.MILLISECONDS)
        && watchdog.awaitTermination(millis, TimeUnit.MILLISECONDS)
        && reporter.awaitTermination(millis, TimeUnit.MILLISECONDS)
        && replay.await(millis) && !flushing.get();
  }

  private void finishShutdown() {
    try {
      while (!awaitStop(1000)) Thread.sleep(50);
      releaseOutbox();
    } catch (InterruptedException interrupted) {
      Thread.currentThread().interrupt();
    }
  }

  private void releaseOutbox() {
    for (Completion completion : unsaved.values()) persist(completion);
    outbox.close();
  }
}
