package io.github.scorpioaeolus.kairos.client;

import static org.junit.jupiter.api.Assertions.*;

import io.github.scorpioaeolus.kairos.common.*;
import java.nio.file.*;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.*;
import org.junit.jupiter.api.*;
import org.junit.jupiter.api.io.TempDir;

class ExecutorRuntimeTest {
  @TempDir Path dir;

  static class Center implements CenterGateway {
    boolean permitted = true, available = true;
    final List<Completion> results = new CopyOnWriteArrayList<>();

    public void register(ExecutorRegistration r) {}

    public boolean start(AttemptSignal s) {
      return permitted;
    }

    public boolean heartbeat(AttemptSignal s) {
      return true;
    }

    public boolean complete(Completion c) {
      if (!available) throw new IllegalStateException("network");
      results.add(c);
      return true;
    }
  }

  Execution execution(String id, String instance) {
    TaskRequest request =
        new TaskRequest("test", "orders", "timeout", 1, "order", id, 1L, null, "{}", 1, 3);
    return new Execution(
        id,
        "token",
        instance,
        new TaskView(
            id,
            request,
            System.currentTimeMillis(),
            1,
            TaskStatus.DISPATCHING,
            1,
            0,
            id,
            null,
            null,
            System.currentTimeMillis()));
  }

  DelayTaskHandler handler(java.util.function.Function<Execution, TaskResult> fn) {
    return new DelayTaskHandler() {
      public String name() {
        return "timeout";
      }

      public TaskResult execute(Execution e) {
        return fn.apply(e);
      }
    };
  }

  @Test
  void duplicateDeliveryRunsBusinessOnce() throws Exception {
    Center center = new Center();
    AtomicInteger calls = new AtomicInteger();
    CountDownLatch release = new CountDownLatch(1);
    try (ExecutorRuntime runtime =
        new ExecutorRuntime(
            center,
            "test",
            "orders",
            "http://localhost:9090",
            List.of(
                handler(
                    e -> {
                      calls.incrementAndGet();
                      try {
                        release.await(2, TimeUnit.SECONDS);
                      } catch (Exception x) {
                        throw new RuntimeException(x);
                      }
                      return TaskResult.success();
                    })),
            dir,
            1)) {
      Execution e = execution("a", runtime.instanceId());
      assertEquals(DeliveryReply.Status.ACCEPTED, runtime.accept(e).status());
      assertEquals(DeliveryReply.Status.DUPLICATE, runtime.accept(e).status());
      assertEquals(
          DeliveryReply.Status.BUSY, runtime.accept(execution("b", runtime.instanceId())).status());
      release.countDown();
      await(() -> runtime.pendingResults() == 1);
      runtime.flushResults();
      assertEquals(1, calls.get());
      assertEquals(TaskResult.Outcome.SUCCESS, center.results.get(0).result().outcome());
    }
  }

  @Test
  void deniedStartNeverCallsBusiness() throws Exception {
    Center c = new Center();
    c.permitted = false;
    AtomicInteger calls = new AtomicInteger();
    try (ExecutorRuntime r =
        new ExecutorRuntime(
            c,
            "test",
            "orders",
            "http://localhost:9090",
            List.of(
                handler(
                    e -> {
                      calls.incrementAndGet();
                      return TaskResult.success();
                    })),
            dir,
            1)) {
      r.accept(execution("a", r.instanceId()));
      await(() -> r.activeCount() == 0);
      assertEquals(0, calls.get());
      assertTrue(c.results.isEmpty());
    }
  }

  @Test
  void callbackExceptionIsUnknownAndResultSurvivesRestart() throws Exception {
    Center c = new Center();
    c.available = false;
    try (ExecutorRuntime r =
        new ExecutorRuntime(
            c,
            "test",
            "orders",
            "http://localhost:9090",
            List.of(
                handler(
                    e -> {
                      throw new IllegalStateException("business error");
                    })),
            dir,
            1)) {
      r.accept(execution("a", r.instanceId()));
      await(() -> r.pendingResults() == 1);
      r.flushResults();
      assertEquals(1, r.pendingResults());
    }
    c.available = true;
    try (ExecutorRuntime r =
        new ExecutorRuntime(
            c,
            "test",
            "orders",
            "http://localhost:9090",
            List.of(handler(e -> TaskResult.success())),
            dir,
            1)) {
      r.flushResults();
      assertEquals(0, r.pendingResults());
      assertEquals(TaskResult.Outcome.UNKNOWN, c.results.get(0).result().outcome());
    }
  }

  @Test
  void wrongInstanceOrCallbackIsRejected() throws Exception {
    try (ExecutorRuntime r =
        new ExecutorRuntime(
            new Center(),
            "test",
            "orders",
            "http://localhost:9090",
            List.of(handler(e -> TaskResult.success())),
            dir,
            1)) {
      assertEquals(
          DeliveryReply.Status.REJECTED, r.accept(execution("a", "old-instance")).status());
    }
  }

  @Test
  void corruptFileDoesNotPoisonReplay() throws Exception {
    Center c = new Center();
    try (ResultOutbox box = new ResultOutbox(dir)) {
      box.save(new Completion(execution("good", "instance").signal(), TaskResult.success()));
      Files.writeString(dir.resolve("broken.json"), "{");
      assertEquals(1, box.load(100).size());
      assertEquals(1, box.size());
    }
  }

  @Test
  void persistedResultWakesIdleReporterBeforeShortDeadline() throws Exception {
    CountDownLatch initial = new CountDownLatch(1);
    CountDownLatch received = new CountDownLatch(1);
    Center center = new Center() {
      public boolean complete(Completion c) {
        if (c.signal().attemptId().equals("initial")) initial.countDown();
        else received.countDown();
        return super.complete(c);
      }
    };
    try (ResultOutbox box = new ResultOutbox(dir)) {
      box.save(new Completion(execution("initial", "old").signal(), TaskResult.success()));
    }
    try (ExecutorRuntime runtime = new ExecutorRuntime(center, "test", "orders",
        "http://localhost:9090", List.of(handler(e -> TaskResult.success())), dir, 1)) {
      runtime.start();
      assertTrue(initial.await(3, TimeUnit.SECONDS));
      await(() -> runtime.pendingResults() == 0);
      assertEquals(DeliveryReply.Status.ACCEPTED,
          runtime.accept(execution("short", runtime.instanceId())).status());
      assertTrue(received.await(600, TimeUnit.MILLISECONDS),
          "a durable result cannot wait for the next one-second sweep");
      await(() -> runtime.pendingResults() == 0);
    }
  }

  @Test
  void slowResultDeliveryDoesNotBlockAdmission() throws Exception {
    CountDownLatch entered = new CountDownLatch(1), release = new CountDownLatch(1);
    Center c =
        new Center() {
          public boolean complete(Completion completion) {
            entered.countDown();
            try {
              release.await(3, TimeUnit.SECONDS);
            } catch (InterruptedException x) {
              Thread.currentThread().interrupt();
            }
            return true;
          }
        };
    try (ExecutorRuntime r =
        new ExecutorRuntime(
            c,
            "test",
            "orders",
            "http://localhost:9090",
            List.of(handler(e -> TaskResult.success())),
            dir,
            1)) {
      r.accept(execution("a", r.instanceId()));
      await(() -> r.pendingResults() == 1);
      Thread flush = new Thread(r::flushResults);
      flush.start();
      assertTrue(entered.await(2, TimeUnit.SECONDS));
      try {
        assertTimeoutPreemptively(
            java.time.Duration.ofMillis(300),
            () ->
                assertEquals(
                    DeliveryReply.Status.ACCEPTED,
                    r.accept(execution("b", r.instanceId())).status()));
      } finally {
        release.countDown();
        flush.join(2000);
      }
    }
  }

  @Test
  void lostStartResponseReconcilesBeforeBusiness() throws Exception {
    AtomicInteger starts = new AtomicInteger(), calls = new AtomicInteger();
    Center c =
        new Center() {
          public boolean start(AttemptSignal signal) {
            starts.incrementAndGet();
            throw new IllegalStateException("lost response");
          }

          public AttemptView attemptStatus(AttemptSignal signal) {
            return new AttemptView(
                signal.attemptId(),
                "a",
                signal.instanceId(),
                "RUNNING",
                true,
                System.currentTimeMillis() + 10000,
                System.currentTimeMillis() + 10000,
                null);
          }
        };
    try (ExecutorRuntime r =
        new ExecutorRuntime(
            c,
            "test",
            "orders",
            "http://localhost:9090",
            List.of(
                handler(
                    e -> {
                      calls.incrementAndGet();
                      return TaskResult.success();
                    })),
            dir,
            1)) {
      r.accept(execution("a", r.instanceId()));
      await(() -> r.pendingResults() == 1);
      assertEquals(1, calls.get());
      assertEquals(1, starts.get());
    }
  }

  @Test
  void timeoutRetainsPhysicalCapacityAndCannotBeOverwritten() throws Exception {
    CountDownLatch release = new CountDownLatch(1);
    Center c =
        new Center() {
          public AttemptView attemptStatus(AttemptSignal signal) {
            return new AttemptView(
                signal.attemptId(),
                "a",
                signal.instanceId(),
                "RUNNING",
                true,
                System.currentTimeMillis() + 10000,
                System.currentTimeMillis() + 50,
                null);
          }
        };
    try (ExecutorRuntime r =
        new ExecutorRuntime(
            c,
            "test",
            "orders",
            "http://localhost:9090",
            List.of(
                handler(
                    e -> {
                      while (release.getCount() > 0) {
                        try {
                          release.await();
                        } catch (InterruptedException ignored) {
                        }
                      }
                      return TaskResult.success();
                    })),
            dir,
            1)) {
      try {
        r.accept(execution("a", r.instanceId()));
        await(() -> r.pendingResults() == 1);
        assertEquals(1, r.activeCount());
        assertEquals(DeliveryReply.Status.BUSY, r.accept(execution("b", r.instanceId())).status());
        r.flushResults();
        assertEquals(TaskResult.Outcome.UNKNOWN, c.results.get(0).result().outcome());
      } finally {
        release.countDown();
      }
      await(() -> r.activeCount() == 0);
      r.flushResults();
      assertEquals(2, c.results.size());
      assertEquals(TaskResult.Outcome.SUCCESS, c.results.get(1).result().outcome());
      assertTrue(c.results.get(1).lateEvidence());
    }
  }

  @Test
  void recoveryAndLateReceiptPreserveEvidence() throws Exception {
    AtomicInteger calls = new AtomicInteger();
    Center c =
        new Center() {
          public CompletionReceipt receive(Completion completion) {
            results.add(completion);
            return CompletionReceipt.LATE_RECORDED;
          }
        };
    DelayTaskHandler h =
        new DelayTaskHandler() {
          public String name() {
            return "timeout";
          }

          public TaskResult execute(Execution e) {
            fail("recovery must not execute");
            return null;
          }

          public TaskResult recover(Execution e) {
            calls.incrementAndGet();
            return TaskResult.success();
          }
        };
    try (ExecutorRuntime r =
        new ExecutorRuntime(c, "test", "orders", "http://localhost:9090", List.of(h), dir, 1)) {
      Execution e = execution("a", r.instanceId());
      r.accept(new Execution(e.attemptId(), e.token(), e.instanceId(), e.task(), true));
      await(() -> r.pendingResults() == 1);
      r.flushResults();
      assertEquals(1, calls.get());
      assertEquals(0, r.pendingResults());
      assertFalse(Files.exists(dir.resolve("quarantine")));
    }
  }

  @Test
  void successfulStartWithUnavailableStatusNeverRunsBusiness() throws Exception {
    AtomicInteger calls = new AtomicInteger();
    Center c =
        new Center() {
          public AttemptView attemptStatus(AttemptSignal signal) {
            throw new IllegalStateException("status unavailable");
          }
        };
    try (ExecutorRuntime r =
        new ExecutorRuntime(
            c,
            "test",
            "orders",
            "http://localhost:9090",
            List.of(
                handler(
                    e -> {
                      calls.incrementAndGet();
                      return TaskResult.success();
                    })),
            dir,
            1)) {
      r.accept(execution("a", r.instanceId()));
      await(() -> r.activeCount() == 0);
      assertEquals(0, calls.get());
    }
  }

  @Test
  void retryingFirstHundredDoNotStarveLaterResults() throws Exception {
    Center c =
        new Center() {
          public CompletionReceipt receive(Completion completion) {
            if (completion.signal().attemptId().startsWith("failed"))
              throw new IllegalStateException("retry");
            results.add(completion);
            return CompletionReceipt.APPLIED;
          }
        };
    try (ResultOutbox box = new ResultOutbox(dir)) {
      for (int i = 0; i < 100; i++)
        box.save(
            new Completion(execution("failed" + i, "instance").signal(), TaskResult.success()));
    }
    try (ExecutorRuntime r =
        new ExecutorRuntime(
            c,
            "test",
            "orders",
            "http://localhost:9090",
            List.of(handler(e -> TaskResult.success())),
            dir,
            1)) {
      r.flushResults();
      // Add a valid file after all older files have entered retry backoff.
      {
        Completion good =
            new Completion(execution("good", "instance").signal(), TaskResult.success());
        Files.writeString(
            dir.resolve(
                java.util.UUID.nameUUIDFromBytes(
                        "good".getBytes(java.nio.charset.StandardCharsets.UTF_8))
                    + ".json"),
            Json.write(good));
      }
      r.flushResults();
      assertEquals(1, c.results.size());
    }
  }

  @Test
  void timeoutAndLateEvidenceSurviveTogetherWithoutOverwrite() throws Exception {
    Completion timeout =
        new Completion(execution("a", "instance").signal(), TaskResult.unknown("timeout"));
    Completion actual = new Completion(timeout.signal(), TaskResult.success(), true);
    try (ResultOutbox box = new ResultOutbox(dir)) {
      box.save(timeout);
      box.save(actual);
      assertEquals(2, box.size());
      assertEquals(List.of(timeout), box.load(100));
      box.acknowledge(timeout, CompletionReceipt.APPLIED);
      assertEquals(List.of(actual), box.load(100));
      box.acknowledge(actual, CompletionReceipt.LATE_RECORDED);
      assertEquals(0, box.size());
      for (int n = 0; n < 105; n++)
        box.save(new Completion(execution("item" + n, "instance").signal(), TaskResult.success()));
      assertEquals(1, box.load(100, c -> c.signal().attemptId().equals("item104")).size());
    }
  }

  @Test
  void deadlineCrossingDuringStatusReplyNeverEntersBusiness() throws Exception {
    assertPreInvocationCutoff(false, false, TaskResult.Outcome.EXPIRED);
  }

  @Test
  void totalBudgetCrossingDuringStatusReplyNeverEntersBusiness() throws Exception {
    assertPreInvocationCutoff(true, false, TaskResult.Outcome.EXPIRED);
  }

  @Test
  void recoveryIgnoresBusinessDeadlineButNeverReexecutesBusiness() throws Exception {
    assertPreInvocationCutoff(false, true, TaskResult.Outcome.SUCCESS);
  }

  @Test
  void recoveryTotalBudgetCrossingPreservesUnknownEvidence() throws Exception {
    assertPreInvocationCutoff(true, true, TaskResult.Outcome.UNKNOWN);
  }

  @Test
  void staleExecutionOrLeaseStatusNeverEntersBusiness() throws Exception {
    assertStaleAttemptNeverEntersBusiness(true);
    assertStaleAttemptNeverEntersBusiness(false);
  }

  private void assertStaleAttemptNeverEntersBusiness(boolean executionExpired) throws Exception {
    AtomicInteger calls = new AtomicInteger();
    Center c =
        new Center() {
          public AttemptView attemptStatus(AttemptSignal signal) {
            long now = System.currentTimeMillis();
            return new AttemptView(
                signal.attemptId(),
                "a",
                signal.instanceId(),
                "RUNNING",
                true,
                executionExpired ? now + 10000 : now,
                executionExpired ? now : now + 10000,
                null);
          }
        };
    try (ExecutorRuntime runtime =
        new ExecutorRuntime(
            c,
            "test",
            "orders",
            "http://localhost:9090",
            List.of(
                handler(
                    e -> {
                      calls.incrementAndGet();
                      return TaskResult.success();
                    })),
            dir.resolve(executionExpired ? "execution" : "lease"),
            1)) {
      runtime.accept(execution("a", runtime.instanceId()));
      await(() -> runtime.activeCount() == 0);
      assertEquals(0, calls.get());
    }
  }

  private void assertPreInvocationCutoff(
      boolean totalBudget, boolean recovery, TaskResult.Outcome expected) throws Exception {
    CountDownLatch statusEntered = new CountDownLatch(1), releaseStatus = new CountDownLatch(1);
    AtomicInteger executes = new AtomicInteger(), recovers = new AtomicInteger();
    Center c =
        new Center() {
          public AttemptView attemptStatus(AttemptSignal signal) {
            statusEntered.countDown();
            try {
              if (!releaseStatus.await(3, TimeUnit.SECONDS))
                throw new IllegalStateException("status gate");
            } catch (InterruptedException interrupted) {
              Thread.currentThread().interrupt();
              throw new IllegalStateException(interrupted);
            }
            long now = System.currentTimeMillis();
            return new AttemptView(
                signal.attemptId(),
                "a",
                signal.instanceId(),
                "RUNNING",
                true,
                now + 10000,
                now + 10000,
                null);
          }
        };
    DelayTaskHandler h =
        new DelayTaskHandler() {
          public String name() {
            return "timeout";
          }

          public TaskResult execute(Execution e) {
            executes.incrementAndGet();
            return TaskResult.success();
          }

          public TaskResult recover(Execution e) {
            recovers.incrementAndGet();
            return TaskResult.success();
          }
        };
    try (ExecutorRuntime runtime =
        new ExecutorRuntime(c, "test", "orders", "http://localhost:9090", List.of(h), dir, 1)) {
      long cutoff = System.currentTimeMillis() + 300;
      TaskPolicy policy =
          new TaskPolicy(
              100,
              totalBudget ? 300 : 10000,
              cutoff,
              TaskPolicy.LatePolicy.SKIP,
              200,
              30000,
              TaskPolicy.UnknownPolicy.VERIFY,
              3);
      TaskRequest request =
          new TaskRequest(
              "test",
              "orders",
              "timeout",
              1,
              "order",
              "a",
              cutoff - 300,
              null,
              "{}",
              1,
              3,
              "timeout",
              policy);
      TaskView task =
          new TaskView(
              "a",
              request,
              cutoff - 300,
              cutoff - 300,
              TaskStatus.DISPATCHING,
              1,
              0,
              "a",
              null,
              null,
              cutoff - 300);
      runtime.accept(new Execution("a", "token", runtime.instanceId(), task, recovery));
      assertTrue(statusEntered.await(2, TimeUnit.SECONDS));
      while (System.currentTimeMillis() < cutoff) Thread.sleep(1);
      releaseStatus.countDown();
      await(() -> runtime.activeCount() == 0);
      runtime.flushResults();
      assertEquals(0, executes.get());
      assertEquals(expected == TaskResult.Outcome.SUCCESS ? 1 : 0, recovers.get());
      assertEquals(1, c.results.size());
      assertEquals(expected, c.results.get(0).result().outcome());
    } finally {
      releaseStatus.countDown();
    }
  }

  @Test
  void handlerCannotClaimUnenteredExpiryAfterExecuteSideEffect() throws Exception {
    assertHandlerExpiryBecomesUnknown(false);
  }

  @Test
  void handlerCannotClaimUnenteredExpiryAfterRecoverySideEffect() throws Exception {
    assertHandlerExpiryBecomesUnknown(true);
  }

  private void assertHandlerExpiryBecomesUnknown(boolean recovery) throws Exception {
    AtomicInteger effects = new AtomicInteger();
    Center center = new Center();
    DelayTaskHandler callback =
        new DelayTaskHandler() {
          public String name() {
            return "timeout";
          }

          public TaskResult execute(Execution execution) {
            assertFalse(recovery);
            effects.incrementAndGet();
            return TaskResult.expired("handler claims expiry after side effect");
          }

          public TaskResult recover(Execution execution) {
            assertTrue(recovery);
            effects.incrementAndGet();
            return TaskResult.expired("handler claims expiry after recovery observation");
          }
        };
    try (ExecutorRuntime runtime =
        new ExecutorRuntime(
            center, "test", "orders", "http://localhost:9090", List.of(callback), dir, 1)) {
      Execution execution = execution("a", runtime.instanceId());
      runtime.accept(
          new Execution(
              execution.attemptId(),
              execution.token(),
              execution.instanceId(),
              execution.task(),
              recovery));
      await(() -> runtime.activeCount() == 0);
      runtime.flushResults();
      assertEquals(1, effects.get());
      assertEquals(1, center.results.size());
      assertEquals(TaskResult.Outcome.UNKNOWN, center.results.get(0).result().outcome());
    }
  }

  @Test
  void slowClientClockCannotExtendBusinessStartPermit() throws Exception {
    assertServerClockFence(false, "business", TaskResult.Outcome.UNKNOWN);
  }

  @Test
  void recoveryServerClockBudgetIgnoresOnlyBusinessCutoff() throws Exception {
    assertServerClockFence(true, "business", TaskResult.Outcome.SUCCESS);
    assertServerClockFence(true, "processing", TaskResult.Outcome.UNKNOWN);
    assertServerClockFence(true, "execution", TaskResult.Outcome.UNKNOWN);
    assertServerClockFence(true, "lease", TaskResult.Outcome.UNKNOWN);
  }

  private void assertServerClockFence(
      boolean recovery, String cutoffKind, TaskResult.Outcome expected) throws Exception {
    long serverTime = System.currentTimeMillis() + 60000;
    AtomicInteger calls = new AtomicInteger();
    Center center =
        new Center() {
          public AttemptView attemptStatus(AttemptSignal signal) {
            try {
              Thread.sleep(100);
            } catch (InterruptedException interrupted) {
              Thread.currentThread().interrupt();
              throw new IllegalStateException(interrupted);
            }
            return new AttemptView(
                signal.attemptId(),
                "a",
                signal.instanceId(),
                "RUNNING",
                true,
                serverTime + (cutoffKind.equals("lease") ? 30 : 10000),
                serverTime + (cutoffKind.equals("execution") ? 30 : 10000),
                null,
                serverTime);
          }
        };
    DelayTaskHandler callback =
        new DelayTaskHandler() {
          public String name() {
            return "timeout";
          }

          public TaskResult execute(Execution execution) {
            assertFalse(recovery);
            calls.incrementAndGet();
            return TaskResult.success();
          }

          public TaskResult recover(Execution execution) {
            assertTrue(recovery);
            calls.incrementAndGet();
            return TaskResult.success();
          }
        };
    try (ExecutorRuntime runtime =
        new ExecutorRuntime(
            center,
            "test",
            "orders",
            "http://localhost:9090",
            List.of(callback),
            dir.resolve(cutoffKind + recovery),
            1)) {
      long created = serverTime - (cutoffKind.equals("processing") ? 9970 : 0);
      TaskPolicy policy =
          new TaskPolicy(
              1000,
              10000,
              serverTime + (cutoffKind.equals("business") ? 30 : 10000),
              TaskPolicy.LatePolicy.SKIP,
              200,
              30000,
              TaskPolicy.UnknownPolicy.VERIFY,
              3);
      TaskRequest request =
          new TaskRequest(
              "test", "orders", "timeout", 1, "order", "a", created, null, "{}", 1, 3, "timeout",
              policy);
      TaskView task =
          new TaskView(
              "a",
              request,
              created,
              created,
              TaskStatus.DISPATCHING,
              1,
              0,
              "a",
              null,
              null,
              created);
      runtime.accept(new Execution("a", "token", runtime.instanceId(), task, recovery));
      await(() -> runtime.activeCount() == 0);
      runtime.flushResults();
      assertEquals(expected == TaskResult.Outcome.SUCCESS ? 1 : 0, calls.get());
      assertEquals(1, center.results.size());
      assertEquals(expected, center.results.get(0).result().outcome());
    }
  }

  @Test
  void serverClockExecutionDeadlineCapsWatchdogDespiteSlowLocalClock() throws Exception {
    assertRunningServerBudget(true);
  }

  @Test
  void enteredCallbackSurvivesBusinessCutoffAndPreviouslySampledLease() throws Exception {
    assertRunningServerBudget(false);
  }

  @Test
  void serverClockTotalBudgetCapsWatchdogDespiteSlowLocalClock() throws Exception {
    assertRunningServerBudget(true, true);
  }

  private void assertRunningServerBudget(boolean executionExpires) throws Exception {
    assertRunningServerBudget(executionExpires, false);
  }

  private void assertRunningServerBudget(boolean executionExpires, boolean processingExpires)
      throws Exception {
    long serverTime = System.currentTimeMillis() + 60000;
    CountDownLatch entered = new CountDownLatch(1), release = new CountDownLatch(1);
    Center center =
        new Center() {
          public AttemptView attemptStatus(AttemptSignal signal) {
            return new AttemptView(
                signal.attemptId(),
                "a",
                signal.instanceId(),
                "RUNNING",
                true,
                serverTime + (executionExpires ? 10000 : 250),
                serverTime + (executionExpires && !processingExpires ? 250 : 10000),
                null,
                serverTime);
          }
        };
    DelayTaskHandler callback =
        handler(
            execution -> {
              entered.countDown();
              while (release.getCount() > 0) {
                try {
                  release.await();
                } catch (InterruptedException ignored) {
                  /* Simulate noninterruptible business work. */
                }
              }
              return TaskResult.success();
            });
    try (ExecutorRuntime runtime =
        new ExecutorRuntime(
            center, "test", "orders", "http://localhost:9090", List.of(callback), dir, 1)) {
      TaskPolicy policy =
          new TaskPolicy(
              5000,
              10000,
              serverTime + (executionExpires ? 10000 : 250),
              TaskPolicy.LatePolicy.SKIP,
              200,
              30000,
              TaskPolicy.UnknownPolicy.VERIFY,
              3);
      long created = serverTime - (processingExpires ? 9750 : 0);
      TaskRequest request =
          new TaskRequest(
              "test", "orders", "timeout", 1, "order", "a", created, null, "{}", 1, 3, "timeout",
              policy);
      TaskView task =
          new TaskView(
              "a",
              request,
              created,
              created,
              TaskStatus.DISPATCHING,
              1,
              0,
              "a",
              null,
              null,
              created);
      runtime.accept(new Execution("a", "token", runtime.instanceId(), task));
      assertTrue(entered.await(2, TimeUnit.SECONDS));
      try {
        if (executionExpires) {
          assertTimeoutPreemptively(
              java.time.Duration.ofSeconds(2), () -> await(() -> runtime.pendingResults() == 1));
          assertEquals(1, runtime.activeCount());
          runtime.flushResults();
          assertEquals(TaskResult.Outcome.UNKNOWN, center.results.get(0).result().outcome());
        } else {
          Thread.sleep(350);
          assertEquals(0, runtime.pendingResults());
          assertEquals(1, runtime.activeCount());
        }
      } finally {
        release.countDown();
      }
      await(() -> runtime.activeCount() == 0);
      runtime.flushResults();
      Completion last = center.results.get(center.results.size() - 1);
      assertEquals(TaskResult.Outcome.SUCCESS, last.result().outcome());
      assertEquals(executionExpires, last.lateEvidence());
    } finally {
      release.countDown();
    }
  }

  void await(java.util.function.BooleanSupplier check) throws Exception {
    long end = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
    while (!check.getAsBoolean() && System.nanoTime() < end) Thread.sleep(10);
    assertTrue(check.getAsBoolean());
  }
}
