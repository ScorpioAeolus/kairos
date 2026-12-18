package io.github.scorpioaeolus.kairos.core;

import static org.junit.jupiter.api.Assertions.*;

import io.github.scorpioaeolus.kairos.common.*;
import org.junit.jupiter.api.Test;
import org.springframework.jdbc.core.JdbcTemplate;

class ExpiryTest extends DatabaseFixture {
  TaskRequest skip(String key, Long cutoff) {
    return new TaskRequest(
        "test",
        "orders",
        "order.timeout",
        1,
        "order",
        key,
        1L,
        null,
        "{}",
        1,
        3,
        "order.timeout",
        new TaskPolicy(
            30000,
            86400000,
            cutoff,
            TaskPolicy.LatePolicy.SKIP,
            1,
            30000,
            TaskPolicy.UnknownPolicy.MANUAL,
            3));
  }

  @Test
  void invalidSkipRejected() {
    assertThrows(IllegalArgumentException.class, () -> repo.submit(skip("invalid", null)));
  }

  @Test
  void cutoffAfterClaimDeniesStartAndExpires() {
    TaskView t = repo.submit(skip("cutoff", repo.now() + 60000));
    Execution e = claim(t);
    TaskRequest expired = skip("cutoff", 1L);
    new JdbcTemplate(ds)
        .update("UPDATE kairos_task SET request_json=? WHERE id=?", Json.write(expired), t.id());
    assertFalse(repo.start(e.signal(), 30000));
    assertEquals(TaskStatus.EXPIRED, repo.find("test", "orders", t.id()).orElseThrow().status());
  }

  void replacePolicy(TaskView task, TaskRequest request) {
    new JdbcTemplate(ds)
        .update("UPDATE kairos_task SET request_json=? WHERE id=?", Json.write(request), task.id());
  }

  @Test
  void scanWithoutExecutorsIgnoresPausedDispatchAndAdvancesValidPrefix() {
    for (int i = 0; i < 12; i++) due();
    TaskView expired = repo.submit(skip("expired", repo.now() + 60000));
    replacePolicy(expired, skip("expired", 1L));
    repo.setGroupPolicyProvider(
        (ns, app) -> {
          throw new AssertionError("Expiry cannot consult dispatch policy");
        });
    for (int i = 0; i < 20; i++) repo.expireDue(2, 1000);
    assertEquals(
        TaskStatus.EXPIRED, repo.find("test", "orders", expired.id()).orElseThrow().status());
    assertEquals(0, repo.expireDue(100, 1000));
  }

  @Test
  void runningAndUnknownEvidenceAreNotExpiredByScan() {
    TaskView t = repo.submit(skip("running", repo.now() + 60000));
    Execution e = claim(t);
    assertTrue(repo.start(e.signal(), 30000));
    replacePolicy(t, skip("running", 1L));
    repo.expireDue(100, 1000);
    assertEquals(TaskStatus.RUNNING, repo.find("test", "orders", t.id()).orElseThrow().status());
    assertTrue(repo.complete(new Completion(e.signal(), TaskResult.unknown("uncertain"))));
    repo.expireDue(100, 1000);
    assertEquals(TaskStatus.UNKNOWN, repo.find("test", "orders", t.id()).orElseThrow().status());
  }

  @Test
  void expiredReportIsVerifiedAndDeduplicatedThenArchivedAndPurged() {
    TaskView t = repo.submit(skip("report", repo.now() + 60000));
    Execution e = claim(t);
    assertTrue(repo.start(e.signal(), 30000));
    replacePolicy(t, skip("report", 1L));
    Completion result = new Completion(e.signal(), TaskResult.expired("handler unentered"));
    assertEquals(CompletionReceipt.APPLIED, repo.receive(result));
    assertEquals(CompletionReceipt.DUPLICATE, repo.receive(result));
    assertEquals(TaskStatus.EXPIRED, repo.find("test", "orders", t.id()).orElseThrow().status());
    assertEquals(1, repo.archiveCompleted(repo.now() + 1000, 10, 1000));
    assertEquals(CompletionReceipt.DUPLICATE, repo.receive(result));
    assertEquals(1, repo.purgeArchived(repo.now() + 1000, 10, 1000));
    assertEquals(TaskStatus.EXPIRED, repo.submit(skip("report", 1L)).status());
  }

  @Test
  void falseExpiredReportCannotClaimCertainTerminalState() {
    Execution e = claim(due());
    assertTrue(repo.start(e.signal(), 30000));
    assertEquals(
        CompletionReceipt.APPLIED,
        repo.receive(new Completion(e.signal(), TaskResult.expired("clock ahead"))));
    assertEquals(
        TaskStatus.UNKNOWN, repo.find("test", "orders", e.task().id()).orElseThrow().status());
  }

  @Test
  void legacySkipDiagnosticIsBoundedAndDoesNotInventDeadline() {
    TaskView t = due();
    replacePolicy(t, skip("legacy", null));
    repo.expireDue(100, 1000);
    repo.expireDue(100, 1000);
    repo.expireDue(100, 1000);
    assertEquals(TaskStatus.WAITING, repo.find("test", "orders", t.id()).orElseThrow().status());
    assertEquals(
        1,
        new JdbcTemplate(ds)
            .queryForObject(
                "SELECT COUNT(*) FROM kairos_task_event WHERE task_id=? AND"
                    + " event_type='LEGACY_SKIP_WITHOUT_DEADLINE'",
                Integer.class,
                t.id()));
  }

  @Test
  void recoveryBypassesBusinessCutoffButBudgetRetainsUncertainty() {
    TaskView t = repo.submit(skip("recover", repo.now() + 60000));
    TaskRequest recoveryRequest =
        new TaskRequest(
            "test",
            "orders",
            "order.timeout",
            1,
            "order",
            "recover",
            1L,
            null,
            "{}",
            1,
            3,
            "order.timeout",
            new TaskPolicy(
                30000,
                86400000,
                1L,
                TaskPolicy.LatePolicy.SKIP,
                1,
                30000,
                TaskPolicy.UnknownPolicy.VERIFY,
                3));
    Execution original = claim(t);
    assertTrue(repo.start(original.signal(), 30000));
    replacePolicy(t, recoveryRequest);
    assertTrue(repo.complete(new Completion(original.signal(), TaskResult.unknown("query fact"))));
    awaitExpiry();
    repo.expireDue(100, 1000);
    TaskView verify = repo.find("test", "orders", t.id()).orElseThrow();
    assertEquals(TaskStatus.RETRY_WAIT, verify.status());
    Execution recovery = claim(verify);
    assertTrue(recovery.recovery());
    assertTrue(repo.start(recovery.signal(), 30000));
    assertTrue(
        repo.complete(new Completion(recovery.signal(), TaskResult.unknown("still uncertain"))));
    new JdbcTemplate(ds)
        .update("UPDATE kairos_task SET created_at=0,scheduled_at=0 WHERE id=?", t.id());
    repo.expireDue(100, 1000);
    repo.expireDue(100, 1000);
    assertEquals(TaskStatus.UNKNOWN, repo.find("test", "orders", t.id()).orElseThrow().status());
  }

  @Test
  void startAndExpiryHaveOnlyOneWinner() throws Exception {
    TaskView t = repo.submit(skip("race", repo.now() + 60000));
    Execution e = claim(t);
    replacePolicy(t, skip("race", 1L));
    java.util.concurrent.ExecutorService pool =
        java.util.concurrent.Executors.newFixedThreadPool(2);
    try {
      java.util.concurrent.Future<Boolean> start = pool.submit(() -> repo.start(e.signal(), 30000));
      java.util.concurrent.Future<Integer> expiry = pool.submit(() -> repo.expireDue(100, 1000));
      assertFalse(start.get(5, java.util.concurrent.TimeUnit.SECONDS));
      expiry.get(5, java.util.concurrent.TimeUnit.SECONDS);
      assertEquals(TaskStatus.EXPIRED, repo.find("test", "orders", t.id()).orElseThrow().status());
      assertFalse(repo.start(e.signal(), 30000));
    } finally {
      pool.shutdownNow();
    }
  }
}
