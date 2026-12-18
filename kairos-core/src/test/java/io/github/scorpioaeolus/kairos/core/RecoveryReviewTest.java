package io.github.scorpioaeolus.kairos.core;

import static org.junit.jupiter.api.Assertions.*;

import io.github.scorpioaeolus.kairos.common.*;
import java.util.*;
import java.util.concurrent.*;
import org.junit.jupiter.api.Test;
import org.springframework.jdbc.core.JdbcTemplate;

class RecoveryReviewTest extends DatabaseFixture {
  TaskView verifyTask() {
    TaskPolicy p =
        new TaskPolicy(
            30000,
            86400000,
            null,
            TaskPolicy.LatePolicy.RUN_ASAP,
            1,
            30000,
            TaskPolicy.UnknownPolicy.VERIFY,
            3);
    TaskView t =
        repo.submit(
            new TaskRequest(
                "test",
                "orders",
                "order.timeout",
                1,
                "fact",
                "verify",
                1L,
                null,
                "{}",
                1,
                3,
                "order.timeout",
                p));
    Execution e = claim(t);
    assertTrue(repo.start(e.signal(), 30000));
    assertTrue(repo.complete(new Completion(e.signal(), TaskResult.unknown("must verify"))));
    awaitExpiry();
    return repo.find("test", "orders", t.id()).orElseThrow();
  }

  @Test
  void sameGroupRecoveryMustPrecedeOlderWaitingBacklog() {
    TaskView recovery = verifyTask();
    for (int i = 0; i < 20; i++) due();
    repo.setGroupPolicyProvider((ns, app) -> new GroupPolicy(true, true, 1, 1, 1));
    List<TaskRef> loaded = repo.loadFair(-1, repo.now(), 2);
    assertEquals(recovery.id(), loaded.get(0).id());
    assertTrue(loaded.get(0).recovery());
    assertTrue(repo.claim(recovery.id(), recovery.version(), "instance", 30000).isPresent());
  }

  @Test
  void recoveryHintMustDisplaceOldHintsAndRemainProtected() throws Exception {
    TaskView recovery = verifyTask();
    try (TaskScheduler scheduler =
        new TaskScheduler(repo, ref -> Optional.empty(), (target, e) -> {}, 10000, 4, 1, 10)) {
      synchronized (scheduler) {
        for (int i = 0; i < 10; i++) scheduler.enqueue(due());
        TaskRef ref =
            repo.load(Long.MAX_VALUE, -1, "", 100).stream()
                .filter(candidate -> candidate.id().equals(recovery.id()))
                .findFirst()
                .orElseThrow();
        var enqueue = TaskScheduler.class.getDeclaredMethod("enqueue", TaskRef.class, long.class);
        enqueue.setAccessible(true);
        enqueue.invoke(scheduler, ref, repo.now());
        for (int i = 0; i < 10; i++) scheduler.enqueue(due());
        scheduler.enqueue(repo.submit(request("future-review", repo.now() + 4000)));
        var field = TaskScheduler.class.getDeclaredField("pending");
        field.setAccessible(true);
        assertTrue(((Map<?, ?>) field.get(scheduler)).containsKey(recovery.id()));
      }
    }
  }

  @Test
  void slowCandidateQueryMustStillMakeExpiryProgress() throws Exception {
    TaskView t = due();
    new JdbcTemplate(ds)
        .update("UPDATE kairos_task SET created_at=0,scheduled_at=0 WHERE id=?", t.id());
    var field = JdbcTaskRepository.class.getDeclaredField("jdbc");
    field.setAccessible(true);
    field.set(repo, new SlowCandidateJdbc(ds));
    assertEquals(1, repo.expireDue(1, 1));
    assertEquals(TaskStatus.EXPIRED, repo.find("test", "orders", t.id()).orElseThrow().status());
  }

  static final class SlowCandidateJdbc extends JdbcTemplate {
    SlowCandidateJdbc(javax.sql.DataSource ds) {
      super(ds);
    }

    @Override
    public <T> List<T> queryForList(String sql, Class<T> type, Object... args) {
      if (sql.startsWith("SELECT id FROM kairos_task WHERE id>")) {
        try {
          Thread.sleep(20);
        } catch (InterruptedException e) {
          Thread.currentThread().interrupt();
          throw new IllegalStateException(e);
        }
      }
      return super.queryForList(sql, type, args);
    }
  }

  @Test
  void attemptStatusCarriesDatabaseClockSample() {
    Execution e = claim(due());
    long before = repo.now();
    AttemptView status = repo.attemptStatus(e.signal()).orElseThrow();
    assertTrue(status.serverTime() >= before);
    assertTrue(status.serverTime() <= repo.now());
  }

  @Test
  void scopedStatisticsDoNotCrossNamespaceOrApplication() {
    TaskView own = due();
    TaskView future = repo.submit(request("scope-future", repo.now() + 60000));
    repo.submit(
        new TaskRequest(
            "other", "orders", "order.timeout", 1, "order", "other-ns", 0L, null, "{}", 1, 3));
    repo.submit(
        new TaskRequest(
            "test", "other", "order.timeout", 1, "order", "other-app", 0L, null, "{}", 1, 3));
    assertTrue(repo.cancel("test", "orders", future.id()));
    assertEquals(
        Map.of(TaskStatus.WAITING, 1L, TaskStatus.CANCELLED, 1L),
        repo.countByStatus("test", "orders"));
    assertEquals(Map.of(TaskStatus.WAITING, 1L), repo.countByStatus("other", "orders"));
    assertTrue(repo.countByStatus("missing", "orders").isEmpty());
    assertEquals(0, repo.overdueMillis("missing", "orders"));
    new JdbcTemplate(ds)
        .update("UPDATE kairos_schedule SET trigger_at=15 WHERE task_id=?", own.id());
    long before = repo.now();
    long overdue = repo.overdueMillis("test", "orders");
    assertTrue(overdue >= before - 15);
    assertTrue(overdue <= repo.now() - 15);
  }

  @Test
  void capacityOneInvokesRecoveryThenReloadsOrdinaryDurableWork() throws Exception {
    TaskView recovery = verifyTask();
    java.util.List<TaskView> waiting = new ArrayList<>();
    for (int i = 0; i < 12; i++) waiting.add(due());
    ExecutorRegistration target =
        new ExecutorRegistration(
            "test",
            "orders",
            "instance",
            "http://localhost:1",
            Set.of(new CallbackKey("order.timeout", 1)),
            false);
    ApplyingTransport transport = new ApplyingTransport(repo);
    try (TaskScheduler scheduler =
        new TaskScheduler(repo, ref -> Optional.of(target), transport, 10, 1, 1, 2)) {
      scheduler.setGroupPolicyProvider((ns, app) -> new GroupPolicy(true, true, 1, 1, 1));
      scheduler.configureRecovery(2, 2, 100, 2, 2);
      scheduler.enqueue(waiting.get(0));
      scheduler.start(10);
      assertTrue(transport.recovered.await(3, TimeUnit.SECONDS));
      assertTrue(transport.ordinary.await(3, TimeUnit.SECONDS));
      assertEquals(
          TaskStatus.SUCCEEDED, repo.find("test", "orders", recovery.id()).orElseThrow().status());
      for (TaskView task : waiting) assertTrue(repo.find("test", "orders", task.id()).isPresent());
    }
  }

  @Test
  void offlineRecoveryGroupCannotHideHealthyOrdinaryGroup() throws Exception {
    assertOfflineRecoveryDoesNotBlock(4);
  }

  @Test
  void singleSlotRotatesPastOfflineRecoveryGroupToHealthyWork() throws Exception {
    assertOfflineRecoveryDoesNotBlock(1);
  }

  private void assertOfflineRecoveryDoesNotBlock(int capacity) throws Exception {
    TaskPolicy policy =
        new TaskPolicy(
            30000,
            86400000,
            null,
            TaskPolicy.LatePolicy.RUN_ASAP,
            1,
            30000,
            TaskPolicy.UnknownPolicy.VERIFY,
            3);
    for (int i = 0; i < 4; i++) {
      TaskView task =
          repo.submit(
              new TaskRequest(
                  "test",
                  "offline",
                  "order.timeout",
                  1,
                  "fact",
                  "offline-" + i,
                  1L,
                  null,
                  "{}",
                  1,
                  3,
                  "order.timeout",
                  policy));
      Execution execution = claim(task);
      assertTrue(repo.start(execution.signal(), 30000));
      assertTrue(
          repo.complete(new Completion(execution.signal(), TaskResult.unknown("offline fact"))));
    }
    TaskView healthy = due();
    awaitExpiry();
    List<TaskRef> loaded = repo.loadFair(-1, repo.now(), 2);
    boolean visible = false;
    for (TaskRef ref : loaded) if (ref.id().equals(healthy.id())) visible = true;
    assertTrue(visible, "one offline recovery group cannot occupy the complete load budget");
    ExecutorRegistration target =
        new ExecutorRegistration(
            "test",
            "orders",
            "instance",
            "http://localhost:1",
            Set.of(new CallbackKey("order.timeout", 1)),
            false);
    ApplyingTransport transport = new ApplyingTransport(repo);
    try (TaskScheduler scheduler =
        new TaskScheduler(
            repo,
            ref -> ref.application().equals("orders") ? Optional.of(target) : Optional.empty(),
            transport,
            100,
            capacity,
            1,
            4)) {
      scheduler.setGroupPolicyProvider(RecoveryReviewTest::offlineGroupPolicy);
      scheduler.configureRecovery(2, 2, 100, 2, 2);
      scheduler.start(10);
      assertTrue(transport.ordinary.await(3, TimeUnit.SECONDS));
      assertEquals(
          TaskStatus.SUCCEEDED, repo.find("test", "orders", healthy.id()).orElseThrow().status());
      assertEquals(4L, repo.countByStatus("test", "offline").get(TaskStatus.RETRY_WAIT));
    }
  }

  @Test
  void futureLoadingDoesNotResetOverdueGroupRotation() {
    TaskView first = due();
    TaskView second =
        repo.submit(
            new TaskRequest(
                "test", "z-other", "order.timeout", 1, "fact", "second", 1L, null, "{}", 1, 3));
    repo.submit(
        new TaskRequest(
            "zz",
            "future",
            "order.timeout",
            1,
            "fact",
            "future-window",
            repo.now() + 10000,
            null,
            "{}",
            1,
            3));
    assertEquals(first.id(), repo.loadFair(-1, repo.now(), 1).get(0).id());
    repo.loadFair(repo.now(), repo.now() + 20000, 1);
    assertEquals(second.id(), repo.loadFair(-1, repo.now(), 1).get(0).id());
    assertEquals(first.id(), repo.loadFair(-1, repo.now(), 1).get(0).id());
  }

  static GroupPolicy offlineGroupPolicy(String namespace, String application) {
    return new GroupPolicy(true, !application.equals("offline"), 64, 1, 16);
  }

  static final class ApplyingTransport implements DispatchTransport {
    final JdbcTaskRepository repository;
    final CountDownLatch recovered = new CountDownLatch(1), ordinary = new CountDownLatch(1);

    ApplyingTransport(JdbcTaskRepository repository) {
      this.repository = repository;
    }

    public void send(ExecutorRegistration target, Execution execution) {
      assertTrue(repository.start(execution.signal(), 30000));
      assertTrue(repository.complete(new Completion(execution.signal(), TaskResult.success())));
      if (execution.recovery()) recovered.countDown();
      else ordinary.countDown();
    }
  }
}
