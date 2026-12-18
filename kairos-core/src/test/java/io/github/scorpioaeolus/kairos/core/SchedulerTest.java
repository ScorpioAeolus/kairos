package io.github.scorpioaeolus.kairos.core;

import static org.junit.jupiter.api.Assertions.*;

import io.github.scorpioaeolus.kairos.common.*;
import java.util.*;
import java.util.concurrent.*;
import org.junit.jupiter.api.Test;

class SchedulerTest extends DatabaseFixture {
  @Test
  void staleForgetPreservesReplacementAndSharesAdmissionMonitor() throws Exception {
    try (TaskScheduler scheduler =
        new TaskScheduler(repo, r -> Optional.empty(), (t, e) -> {}, 10, 10, 1, 10)) {
      TaskView task = repo.submit(request("replace", repo.now() + 4000));
      scheduler.enqueue(task);
      var pendingField = TaskScheduler.class.getDeclaredField("pending");
      pendingField.setAccessible(true);
      var pending = (Map<String, Object>) pendingField.get(scheduler);
      Object old = pending.get(task.id());
      TaskView newer =
          new TaskView(
              task.id(),
              task.request(),
              task.scheduledAt(),
              task.nextTriggerAt(),
              task.status(),
              task.version() + 1,
              task.attempts(),
              task.currentAttemptId(),
              task.startedAt(),
              task.finishedAt(),
              task.createdAt());
      scheduler.enqueue(newer);
      Object replacement = pending.get(task.id());
      assertNotSame(old, replacement);
      var forget = TaskScheduler.class.getDeclaredMethod("forget", String.class, old.getClass());
      forget.setAccessible(true);
      ExecutorService pool = Executors.newSingleThreadExecutor();
      try {
        Future<?> callback;
        CountDownLatch entered = new CountDownLatch(1);
        synchronized (scheduler) {
          callback =
              pool.submit(
                  () -> {
                    entered.countDown();
                    try {
                      forget.invoke(scheduler, task.id(), old);
                    } catch (Exception e) {
                      throw new RuntimeException(e);
                    }
                  });
          assertTrue(entered.await(1, TimeUnit.SECONDS));
          assertThrows(TimeoutException.class, () -> callback.get(50, TimeUnit.MILLISECONDS));
        }
        callback.get(1, TimeUnit.SECONDS);
        assertSame(replacement, pending.get(task.id()));
        var priorityField = TaskScheduler.class.getDeclaredField("priority");
        priorityField.setAccessible(true);
        var priority = (Map<?, ?>) priorityField.get(scheduler);
        assertEquals(1, priority.size());
        assertTrue(priority.containsValue(replacement));
      } finally {
        pool.shutdownNow();
      }
    }
  }

  @Test
  void preloadDefaultsToFiveSecondsAndBusyIsImmediatelyRevoked() throws Exception {
    var target =
        new ExecutorRegistration(
            "test",
            "orders",
            "instance",
            "http://localhost:9090",
            Set.of(new CallbackKey("order.timeout", 1)),
            false);
    DispatchTransport transport =
        new DispatchTransport() {
          public void send(ExecutorRegistration t, Execution e) {}

          public CompletionStage<DeliveryReply> sendAsync(ExecutorRegistration t, Execution e) {
            return CompletableFuture.completedFuture(new DeliveryReply(DeliveryReply.Status.BUSY));
          }
        };
    TaskView t = due();
    try (TaskScheduler scheduler =
        new TaskScheduler(repo, r -> Optional.of(target), transport, 10, 100, 1, 10)) {
      scheduler.dispatch(new TaskRef(t.id(), 0, 1, "test", "orders", "order.timeout", 1));
      assertEquals(TaskStatus.WAITING, repo.find("test", "orders", t.id()).orElseThrow().status());
      scheduler.enqueue(repo.submit(request("beyond", repo.now() + 10000)));
      assertEquals(0, scheduler.pendingCount());
    }
  }

  @Test
  void wheelDrainsTenThousandNotifications() throws Exception {
    CountDownLatch latch = new CountDownLatch(10000);
    try (TimerEngine timer = new NettyTimerEngine(10)) {
      for (int i = 0; i < 10000; i++) timer.schedule(latch::countDown, 30);
      assertTrue(latch.await(10, TimeUnit.SECONDS));
    }
  }

  @Test
  void dueTasksDispatchAndFutureTasksWait() throws Exception {
    ExecutorDirectory directory =
        ref ->
            Optional.of(
                new ExecutorRegistration(
                    "test",
                    "orders",
                    "instance",
                    "http://localhost:9090",
                    Set.of(new CallbackKey("order.timeout", 1)),
                    false));
    CountDownLatch latch = new CountDownLatch(1);
    TaskView task = due();
    TaskView future = repo.submit(request("future", repo.now() + 60000));
    try (TaskScheduler scheduler =
        new TaskScheduler(
            repo,
            directory,
            (target, e) -> {
              assertTrue(repo.start(e.signal(), 30000));
              repo.complete(new Completion(e.signal(), TaskResult.success()));
              latch.countDown();
            },
            10,
            100,
            2,
            100)) {
      scheduler.scan();
      assertTrue(latch.await(5, TimeUnit.SECONDS));
      assertEquals(
          TaskStatus.SUCCEEDED, repo.find("test", "orders", task.id()).orElseThrow().status());
      assertEquals(
          TaskStatus.WAITING, repo.find("test", "orders", future.id()).orElseThrow().status());
    }
  }

  @Test
  void unavailableExecutorLeavesTaskWaiting() throws Exception {
    TaskView task = due();
    try (TaskScheduler scheduler =
        new TaskScheduler(
            repo,
            ref -> Optional.empty(),
            (t, e) -> {
              throw new AssertionError();
            },
            10,
            100,
            1,
            10)) {
      scheduler.dispatch(
          new TaskRef(
              task.id(),
              task.version(),
              task.nextTriggerAt(),
              "test",
              "orders",
              "order.timeout",
              1));
      assertEquals(
          TaskStatus.WAITING, repo.find("test", "orders", task.id()).orElseThrow().status());
    }
  }

  @Test
  void failedNetworkDispatchRetainsRecoverableAttempt() {
    TaskView task = due();
    ExecutorDirectory directory =
        ref ->
            Optional.of(
                new ExecutorRegistration(
                    "test",
                    "orders",
                    "instance",
                    "http://localhost:9090",
                    Set.of(new CallbackKey("order.timeout", 1)),
                    false));
    try (TaskScheduler scheduler =
        new TaskScheduler(
            repo,
            directory,
            (t, e) -> {
              throw new java.io.IOException("timeout");
            },
            10,
            100,
            1,
            10)) {
      scheduler.dispatch(
          new TaskRef(
              task.id(),
              task.version(),
              task.nextTriggerAt(),
              "test",
              "orders",
              "order.timeout",
              1));
      assertEquals(
          TaskStatus.DISPATCHING, repo.find("test", "orders", task.id()).orElseThrow().status());
    }
  }

  @Test
  void earlierTaskEvictsFarFutureTaskWhenWheelIsFull() throws Exception {
    var target =
        new ExecutorRegistration(
            "test",
            "orders",
            "instance",
            "http://localhost:9090",
            Set.of(new CallbackKey("order.timeout", 1)),
            false);
    CountDownLatch done = new CountDownLatch(1);
    try (TaskScheduler scheduler =
        new TaskScheduler(
            repo,
            ref -> Optional.of(target),
            (t, e) -> {
              repo.start(e.signal(), 30000);
              repo.complete(new Completion(e.signal(), TaskResult.success()));
              done.countDown();
            },
            10,
            1,
            1,
            10)) {
      scheduler.enqueue(repo.submit(request("later", repo.now() + 3000000)));
      scheduler.enqueue(due());
      assertTrue(done.await(2, TimeUnit.SECONDS));
      assertEquals(1, repo.count(TaskStatus.SUCCEEDED));
    }
  }
}
