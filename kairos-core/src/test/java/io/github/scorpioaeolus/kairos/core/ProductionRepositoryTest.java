package io.github.scorpioaeolus.kairos.core;

import static org.junit.jupiter.api.Assertions.*;

import io.github.scorpioaeolus.kairos.common.*;
import org.junit.jupiter.api.Test;
import org.springframework.jdbc.core.JdbcTemplate;

class ProductionRepositoryTest extends DatabaseFixture {
  @Test
  void lateBeforeRecoveryDoesNotStrandRunningTask() {
    Execution e = claim(due());
    repo.start(e.signal(), 1);
    awaitExpiry();
    assertEquals(
        CompletionReceipt.LATE_RECORDED,
        repo.receive(new Completion(e.signal(), TaskResult.success())));
    assertEquals(
        TaskStatus.UNKNOWN, repo.find("test", "orders", e.task().id()).orElseThrow().status());
  }

  @Test
  void terminalCleanupRetainsUnknownAndWaiting() {
    TaskView waiting = due();
    Execution e = claim(due());
    repo.start(e.signal(), 30000);
    repo.complete(new Completion(e.signal(), TaskResult.unknown("manual")));
    assertEquals(0, repo.archiveCompleted(repo.now() + 1, 10, 100));
    assertTrue(repo.find("test", "orders", waiting.id()).isPresent());
    assertTrue(repo.find("test", "orders", e.task().id()).isPresent());
  }

  @Test
  void groupQuotaIsAtomicAcrossConcurrentCenters() throws Exception {
    repo.setGroupPolicyProvider((ns, app) -> new GroupPolicy(true, true, 2, 1, 2));
    var other = new JdbcTaskRepository(ds);
    other.setGroupPolicyProvider((ns, app) -> new GroupPolicy(true, true, 2, 1, 2));
    var tasks = new java.util.ArrayList<TaskView>();
    for (int i = 0; i < 12; i++) tasks.add(due());
    var pool = java.util.concurrent.Executors.newFixedThreadPool(8);
    try {
      var futures = new java.util.ArrayList<java.util.concurrent.Future<Boolean>>();
      for (int i = 0; i < tasks.size(); i++) {
        final int n = i;
        futures.add(
            pool.submit(
                () ->
                    (n % 2 == 0 ? repo : other)
                        .claim(tasks.get(n).id(), 0, "i" + n, 30000)
                        .isPresent()));
      }
      int wins = 0;
      for (var f : futures) if (f.get()) wins++;
      assertEquals(2, wins);
    } finally {
      pool.shutdownNow();
    }
  }

  @Test
  void exhaustedVerificationBudgetKeepsUnknown() throws Exception {
    TaskPolicy p =
        new TaskPolicy(
            100,
            150,
            null,
            TaskPolicy.LatePolicy.RUN_ASAP,
            200,
            200,
            TaskPolicy.UnknownPolicy.VERIFY,
            1);
    TaskView t =
        repo.submit(
            new TaskRequest(
                "test",
                "orders",
                "order.timeout",
                1,
                "b",
                "verify-expired",
                1L,
                null,
                "{}",
                1,
                3,
                "timeout",
                p));
    Execution e = claim(t);
    repo.start(e.signal(), 30000);
    repo.complete(new Completion(e.signal(), TaskResult.unknown("verify")));
    Thread.sleep(220);
    assertTrue(
        repo.claim(
                t.id(),
                repo.find("test", "orders", t.id()).orElseThrow().version(),
                "instance",
                30000)
            .isEmpty());
    assertEquals(TaskStatus.UNKNOWN, repo.find("test", "orders", t.id()).orElseThrow().status());
  }

  @Test
  void archivedOldAttemptRetainsLateEvidence() throws Exception {
    TaskView t = due();
    Execution old = claim(t);
    repo.reject(old.signal(), 10);
    Thread.sleep(20);
    Execution current = claim(repo.find("test", "orders", t.id()).orElseThrow());
    repo.start(current.signal(), 30000);
    repo.complete(new Completion(current.signal(), TaskResult.success()));
    assertEquals(1, repo.archiveCompleted(repo.now() + 1, 10, 1000));
    assertEquals(
        CompletionReceipt.LATE_RECORDED,
        repo.receive(new Completion(old.signal(), TaskResult.success())));
    assertNotNull(repo.attemptStatus(old.signal()).orElseThrow().result());
    assertEquals(TaskStatus.SUCCEEDED, repo.find("test", "orders", t.id()).orElseThrow().status());
  }

  @Test
  void cleanupDefersOversizedHistory() {
    TaskView t = due();
    repo.cancel("test", "orders", t.id());
    JdbcTemplate j = new JdbcTemplate(ds);
    var rows = new java.util.ArrayList<Object[]>();
    for (int i = 0; i < 2001; i++)
      rows.add(
          new Object[] {java.util.UUID.randomUUID().toString(), t.id(), "EXTRA", "", repo.now()});
    j.batchUpdate(
        "INSERT INTO kairos_task_event(id,task_id,event_type,detail,created_at) VALUES(?,?,?,?,?)",
        rows);
    assertEquals(0, repo.archiveCompleted(repo.now() + 1, 10, 1000));
    assertEquals(
        1, j.queryForObject("SELECT COUNT(*) FROM kairos_task WHERE id=?", Integer.class, t.id()));
  }

  @Test
  void explicitLateEvidencePreservesTimeoutAndDeduplicates() {
    TaskView t = due();
    Execution e = claim(t);
    repo.start(e.signal(), 30000);
    repo.complete(new Completion(e.signal(), TaskResult.unknown("timeout")));
    Completion late = new Completion(e.signal(), TaskResult.success(), true);
    assertEquals(CompletionReceipt.LATE_RECORDED, repo.receive(late));
    assertEquals(CompletionReceipt.LATE_RECORDED, repo.receive(late));
    assertEquals(TaskStatus.UNKNOWN, repo.find("test", "orders", t.id()).orElseThrow().status());
    assertEquals(
        TaskResult.Outcome.UNKNOWN,
        repo.attemptStatus(e.signal()).orElseThrow().result().outcome());
    assertEquals(
        1,
        new JdbcTemplate(ds)
            .queryForObject("SELECT COUNT(*) FROM kairos_attempt_evidence", Integer.class));
    assertEquals(
        CompletionReceipt.REJECTED,
        repo.receive(
            new Completion(
                new AttemptSignal(e.attemptId(), "bad", "instance"), TaskResult.success(), true)));
    assertTrue(repo.resolve("test", "orders", t.id(), TaskResult.failure("verified")));
    assertEquals(1, repo.archiveCompleted(repo.now() + 1, 10, 1000));
    assertEquals(CompletionReceipt.LATE_RECORDED, repo.receive(late));
    assertFalse(
        ((java.util.List<?>) repo.attempts("test", "orders", t.id(), 10).get(0).get("evidence"))
            .isEmpty());
  }

  @Test
  void fairLoadingIncludesSmallGroupBehindBacklog() {
    for (int i = 0; i < 20; i++) due();
    repo.submit(new TaskRequest("test", "small", "cb", 1, "b", "small", 1L, null, "{}", 1, 3));
    assertTrue(
        repo.loadFair(-1, repo.now(), 4).stream().anyMatch(r -> r.application().equals("small")));
  }

  @Test
  void scheduleIsIndependentAndBusyRevokesPermit() {
    TaskView t = due();
    JdbcTemplate j = new JdbcTemplate(ds);
    assertEquals(1, j.queryForObject("SELECT COUNT(*) FROM kairos_schedule", Integer.class));
    Execution e = claim(t);
    assertEquals(0, j.queryForObject("SELECT COUNT(*) FROM kairos_schedule", Integer.class));
    assertTrue(repo.reject(e.signal(), 10));
    assertFalse(repo.start(e.signal(), 30000));
    assertEquals(1, j.queryForObject("SELECT COUNT(*) FROM kairos_schedule", Integer.class));
  }

  @Test
  void lateResultKeepsFullEvidence() {
    Execution e = repo.claim(due().id(), 0, "instance", 1).orElseThrow();
    awaitExpiry();
    repo.recover(10);
    assertEquals(
        CompletionReceipt.LATE_RECORDED,
        repo.receive(new Completion(e.signal(), TaskResult.success())));
    assertNotNull(repo.attemptStatus(e.signal()).orElseThrow().result());
  }

  @Test
  void quotasHoldAcrossRepositoryInstances() {
    repo.setGroupPolicyProvider((ns, app) -> new GroupPolicy(true, true, 1, 1, 1));
    TaskView a = due(), b = due();
    claim(a);
    JdbcTaskRepository other = new JdbcTaskRepository(ds);
    other.setGroupPolicyProvider((ns, app) -> new GroupPolicy(true, true, 1, 1, 1));
    assertTrue(other.claim(b.id(), 0, "another", 30000).isEmpty());
  }

  @Test
  void heartbeatCannotExtendExecutionDeadline() {
    TaskPolicy p =
        new TaskPolicy(
            10,
            1000,
            null,
            TaskPolicy.LatePolicy.RUN_ASAP,
            1,
            10,
            TaskPolicy.UnknownPolicy.MANUAL,
            1);
    TaskView t =
        repo.submit(
            new TaskRequest(
                "test",
                "orders",
                "order.timeout",
                1,
                "b",
                "deadline",
                1L,
                null,
                "{}",
                1,
                3,
                "timeout",
                p));
    Execution e = claim(t);
    assertTrue(repo.start(e.signal(), 30000));
    awaitExpiry();
    assertFalse(repo.heartbeat(e.signal(), 30000));
    repo.recover(10);
    assertEquals(TaskStatus.UNKNOWN, repo.find("test", "orders", t.id()).orElseThrow().status());
  }

  @Test
  void verifyRecoveryIsFlaggedAndBounded() {
    TaskPolicy p =
        new TaskPolicy(
            30000,
            60000,
            null,
            TaskPolicy.LatePolicy.RUN_ASAP,
            1,
            10,
            TaskPolicy.UnknownPolicy.VERIFY,
            1);
    TaskView t =
        repo.submit(
            new TaskRequest(
                "test",
                "orders",
                "order.timeout",
                1,
                "b",
                "verify",
                1L,
                null,
                "{}",
                1,
                3,
                "timeout",
                p));
    Execution e = claim(t);
    repo.start(e.signal(), 30000);
    repo.complete(new Completion(e.signal(), TaskResult.unknown("verify")));
    awaitExpiry();
    Execution recovery = claim(repo.find("test", "orders", t.id()).orElseThrow());
    assertTrue(recovery.recovery());
    repo.start(recovery.signal(), 30000);
    repo.complete(new Completion(recovery.signal(), TaskResult.unknown("still")));
    assertEquals(TaskStatus.UNKNOWN, repo.find("test", "orders", t.id()).orElseThrow().status());
  }

  @Test
  void archivalPreservesIdempotency() {
    TaskRequest r = request("archived", 1);
    TaskView t = repo.submit(r);
    Execution e = claim(t);
    repo.start(e.signal(), 30000);
    repo.complete(new Completion(e.signal(), TaskResult.success()));
    assertEquals(1, repo.archiveCompleted(repo.now() + 1, 10, 1000));
    assertEquals(
        0,
        new JdbcTemplate(ds)
            .queryForObject("SELECT COUNT(*) FROM kairos_task WHERE id=?", Integer.class, t.id()));
    assertEquals(TaskStatus.SUCCEEDED, repo.find("test", "orders", t.id()).orElseThrow().status());
    assertFalse(repo.events("test", "orders", t.id(), 10).isEmpty());
    assertFalse(repo.attempts("test", "orders", t.id(), 10).isEmpty());
    assertFalse(
        new JdbcTemplate(ds)
            .queryForObject(
                "SELECT receipt_json FROM kairos_idempotency WHERE task_id=?", String.class, t.id())
            .contains("payload"));
    assertEquals(t.id(), repo.submit(r).id());
    assertEquals(t.id(), repo.taskForAttempt(e.attemptId()).orElseThrow().id());
    assertFalse(repo.attemptStatus(e.signal()).orElseThrow().leaseValid());
    assertEquals(
        CompletionReceipt.DUPLICATE,
        repo.receive(new Completion(e.signal(), TaskResult.success())));
    assertFalse(repo.start(e.signal(), 30000));
  }
}
