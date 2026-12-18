package io.github.scorpioaeolus.kairos.core;

import static org.junit.jupiter.api.Assertions.*;

import io.github.scorpioaeolus.kairos.common.*;
import java.util.Optional;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;

class SchedulerRecoveryTest extends DatabaseFixture {
  @Test
  void missingVersionCannotHideAnotherCallbackAndRejoinsOnRegistration() throws Exception {
    JdbcExecutorRegistry directory = new JdbcExecutorRegistry(ds, repo, 30000);
    directory.register(new ExecutorRegistration("test", "orders", "v2", "http://localhost:2",
        java.util.Set.of(new CallbackKey("order.timeout", 2)), false));
    TaskView older = repo.submit(request("old", 0));
    TaskView newer = repo.submit(new TaskRequest("test", "orders", "order.timeout", 2,
        "next", "new", 1L, null, "{}", 1, 1));
    var sent = new java.util.concurrent.LinkedBlockingQueue<String>();
    try (TaskScheduler scheduler = new TaskScheduler(repo, directory,
        (target, execution) -> sent.add(execution.task().id()), 10, 100, 1, 10)) {
      scheduler.configureRecovery(1, 10, 100, 1, 1);
      scheduler.start(50);
      assertEquals(newer.id(), sent.poll(2, TimeUnit.SECONDS));
      assertEquals(TaskStatus.WAITING, repo.find("test", "orders", older.id()).orElseThrow().status());
      directory.register(new ExecutorRegistration("test", "orders", "v1", "http://localhost:1",
          java.util.Set.of(new CallbackKey("order.timeout", 1)), false));
      assertEquals(older.id(), sent.poll(3, TimeUnit.SECONDS));
    }
  }

  @Test
  void malformedHeadCannotBlockDispatchOrRemoveHealthyCentersFromRouting() throws Exception {
    TaskView broken = repo.submit(request("bad-head", 0));
    new org.springframework.jdbc.core.JdbcTemplate(ds)
        .update("UPDATE kairos_task SET request_json=? WHERE id=?", "{", broken.id());
    TaskView healthy = due();
    var delivered = new java.util.concurrent.LinkedBlockingQueue<String>();
    var target = new ExecutorRegistration("test", "orders", "instance", "http://localhost:1",
        java.util.Set.of(new CallbackKey("order.timeout", 1)), false);
    try (TaskScheduler scheduler = new TaskScheduler(repo,
        ref -> Optional.of(target),
        (registration, execution) -> delivered.add(execution.task().id()), 10, 100, 1, 10)) {
      scheduler.configureRecovery(1, 100, 1000, 1, 1);
      scheduler.start(100);
      assertEquals(healthy.id(), delivered.poll(2, TimeUnit.SECONDS));
      awaitScan(scheduler);
      assertTrue(scheduler.health(30000, 30000).ready());
      assertTrue(repo.hasUnreadableTasks());
      assertTrue(repo.load(Long.MAX_VALUE, -1, "", 100).stream()
          .anyMatch(ref -> ref.id().equals(broken.id())));
      new org.springframework.jdbc.core.JdbcTemplate(ds)
          .update("UPDATE kairos_task SET request_json=? WHERE id=?",
              Json.write(broken.request()), broken.id());
      long until = System.nanoTime() + TimeUnit.SECONDS.toNanos(3);
      while (repo.hasUnreadableTasks() && System.nanoTime() < until)
        Thread.sleep(10);
      assertFalse(repo.hasUnreadableTasks());
      assertEquals(broken.id(), delivered.poll(2, TimeUnit.SECONDS));
      assertTrue(scheduler.health(30000, 30000).ready());
    }
  }

  @Test
  void preloadReadsWeightOncePerGroupAndRefreshesNextScan() {
    for (int i = 0; i < 100; i++) repo.submit(request("future-" + i, repo.now() + 25000));
    var lookups = new java.util.concurrent.atomic.AtomicInteger();
    try (TaskScheduler scheduler = new TaskScheduler(
        repo, ref -> Optional.empty(), (target, execution) -> {}, 10, 1000, 1, 10)) {
      scheduler.setPreloadMillis(60000);
      scheduler.setGroupPolicyProvider((ns, app) -> {
        lookups.incrementAndGet();
        return GroupPolicy.defaults();
      });
      scheduler.scan();
      assertEquals(100, scheduler.pendingCount());
      assertEquals(1, lookups.get());
      scheduler.scan();
      assertEquals(2, lookups.get());
    }
  }

  TaskScheduler scheduler() {
    return new TaskScheduler(
        repo, ref -> Optional.empty(), (target, execution) -> {}, 10, 10, 1, 10);
  }

  void awaitScan(TaskScheduler scheduler) throws Exception {
    long end = System.nanoTime() + TimeUnit.SECONDS.toNanos(3);
    while (scheduler.lastScan() == 0 && System.nanoTime() < end) Thread.sleep(5);
    assertTrue(scheduler.lastScan() > 0);
  }

  @Test
  void neverStartedClosedAndStaleAreUnready() throws Exception {
    TaskScheduler scheduler = scheduler();
    try {
      assertEquals("not-started", scheduler.health(1000, 1000).reason());
      assertFalse(scheduler.health(1000, 1000).ready());
      scheduler.start(60000);
      awaitScan(scheduler);
      assertTrue(scheduler.health(1000, 1000).ready());
      Thread.sleep(20);
      assertEquals("scan-stale", scheduler.health(1, 1000).reason());
      assertFalse(scheduler.health(1, 1000).ready());
    } finally {
      scheduler.close();
    }
    assertEquals("closed", scheduler.health(1000, 1000).reason());
    assertFalse(scheduler.health(1000, 1000).ready());
  }

  @Test
  void fatalScheduledScanCannotStayReady() throws Exception {
    due();
    try (TaskScheduler scheduler = scheduler()) {
      scheduler.setGroupPolicyProvider(SchedulerRecoveryTest::fatalPolicy);
      scheduler.start(10);
      long end = System.nanoTime() + TimeUnit.SECONDS.toNanos(3);
      while (!scheduler.health(1000, 1000).reason().equals("scan-aborted")
          && System.nanoTime() < end) Thread.sleep(5);
      assertEquals("scan-aborted", scheduler.health(1000, 1000).reason());
      assertFalse(scheduler.health(1000, 1000).ready());
    }
  }

  static GroupPolicy fatalPolicy(String namespace, String application) {
    throw new AssertionError("simulated scanner fatal exit");
  }

  @Test
  void overdueHintsCannotConsumeFutureReservationOrPreventDispatch() throws Exception {
    TaskView future = repo.submit(request("future-reserved", repo.now() + 300));
    java.util.concurrent.CountDownLatch delivered = new java.util.concurrent.CountDownLatch(1);
    ExecutorRegistration target =
        new ExecutorRegistration(
            "test",
            "orders",
            "instance",
            "http://localhost:1",
            java.util.Set.of(new CallbackKey("order.timeout", 1)),
            false);
    try (TaskScheduler scheduler =
        new TaskScheduler(
            repo,
            ref -> ref.id().equals(future.id()) ? Optional.of(target) : Optional.empty(),
            (registration, execution) -> delivered.countDown(),
            1000,
            10,
            1,
            20)) {
      synchronized (scheduler) {
        for (int i = 0; i < 20; i++) scheduler.enqueue(due());
        scheduler.enqueue(future);
        assertTrue(scheduler.pendingCount() <= 9, "overdue hints must leave future capacity");
        var pendingField = TaskScheduler.class.getDeclaredField("pending");
        pendingField.setAccessible(true);
        assertTrue(((java.util.Map<?, ?>) pendingField.get(scheduler)).containsKey(future.id()));
      }
      assertTrue(
          delivered.await(4, TimeUnit.SECONDS),
          "future task must reach dispatch despite overdue backlog");
    }
  }
}
