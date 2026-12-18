package io.github.scorpioaeolus.kairos.core;

import static org.junit.jupiter.api.Assertions.*;

import io.github.scorpioaeolus.kairos.common.*;
import org.junit.jupiter.api.Test;
import org.springframework.jdbc.core.JdbcTemplate;

class RecoverySafetyTest extends DatabaseFixture {
  @Test
  void rejectedCheckCannotExtendOrMoveTheOriginalBusinessReservation() {
    repo.setGroupPolicyProvider((ns, app) -> new GroupPolicy(true, true, 2, 1, 1));
    TaskView task = pendingCheck(1);
    Execution check = repo.claim(task.id(), task.version(), "verifier", 30000).orElseThrow();
    assertTrue(repo.reject(check.signal(), 10));
    TaskView next = independentOrder("next");
    JdbcTemplate db = new JdbcTemplate(ds);
    String owner = db.queryForObject(
        "SELECT instance_id FROM kairos_task_attempt WHERE task_id=? AND recovery=FALSE",
        String.class, task.id());
    assertTrue(repo.claim(next.id(), 0, owner, 30000).isEmpty());
    db.update("UPDATE kairos_task_attempt SET execution_deadline_at=1 WHERE task_id=? AND recovery=FALSE",
        task.id());
    assertTrue(repo.claim(next.id(), 0, "verifier", 30000).isPresent());
    assertEquals(TaskStatus.UNKNOWN, current(task).status());
  }

  @Test
  void expiredAuthorityCannotFreezeUnrelatedOrdersOrLetTwoCentersOverbook() throws Exception {
    GroupPolicy one = new GroupPolicy(true, true, 1, 1, 1);
    repo.setGroupPolicyProvider((namespace, application) -> one);
    JdbcTaskRepository peer = new JdbcTaskRepository(ds);
    peer.setGroupPolicyProvider((namespace, application) -> one);
    Execution old = claim(due());
    assertTrue(repo.start(old.signal(), 30000));
    assertTrue(repo.complete(new Completion(old.signal(), TaskResult.unknown("receipt lost"))));
    TaskView left = independentOrder("left");
    TaskView right = independentOrder("right");
    assertTrue(peer.claim(left.id(), 0, "instance", 30000).isEmpty());
    new JdbcTemplate(ds).update("UPDATE kairos_task_attempt SET execution_deadline_at=1 WHERE id=?",
        old.attemptId());
    var pool = java.util.concurrent.Executors.newFixedThreadPool(2);
    try {
      var a = pool.submit(() -> repo.claim(left.id(), 0, "instance", 30000));
      var b = pool.submit(() -> peer.claim(right.id(), 0, "instance", 30000));
      assertNotEquals(a.get(5, java.util.concurrent.TimeUnit.SECONDS).isPresent(),
          b.get(5, java.util.concurrent.TimeUnit.SECONDS).isPresent());
    } finally {
      pool.shutdownNow();
    }
    TaskView unresolved = current(old.task());
    assertEquals(TaskStatus.UNKNOWN, unresolved.status());
    assertFalse(repo.start(old.signal(), 30000));
    assertTrue(repo.claim(unresolved.id(), unresolved.version(), "elsewhere", 30000).isEmpty());
    assertEquals(CompletionReceipt.LATE_RECORDED,
        repo.receive(new Completion(old.signal(), TaskResult.success(), true)));
    assertEquals(TaskStatus.UNKNOWN, current(old.task()).status());
  }

  private TaskView independentOrder(String id) {
    return repo.submit(new TaskRequest("test", "orders", "order.timeout", 1, id,
        "timeout-" + id, 1L, null, "{}", 1, 2));
  }

  @Test
  void deferredPurgeCannotPermanentlyHideOtherEligibleHistory() {
    TaskView deferred = due();
    TaskView healthy = due();
    assertTrue(repo.cancel("test", "orders", deferred.id()));
    assertTrue(repo.cancel("test", "orders", healthy.id()));
    assertEquals(2, repo.archiveCompleted(repo.now() + 10, 10, 1000));
    JdbcTemplate db = new JdbcTemplate(ds);
    db.update("DELETE FROM kairos_idempotency WHERE task_id=?", deferred.id());
    db.update("UPDATE kairos_task_archive SET archived_at=1 WHERE task_id=?", deferred.id());
    for (int i = 0; i < 3; i++) repo.purgeArchived(repo.now() + 10, 1, 1000);
    assertTrue(repo.find("test", "orders", healthy.id()).isEmpty());
    assertTrue(repo.find("test", "orders", deferred.id()).isPresent());
  }

  @Test
  void unresolvedEffectsHoldQuotaUntilVerifiedAndDoNotPermitBlindRetry() {
    repo.setGroupPolicyProvider((namespace, application) -> new GroupPolicy(true, true, 1, 1, 1));
    Execution unknown = claim(due());
    assertTrue(repo.start(unknown.signal(), 30000));
    assertTrue(repo.complete(new Completion(unknown.signal(), TaskResult.unknown("lost receipt"))));
    TaskView independent = due();
    assertTrue(repo.claim(independent.id(), 0, "other", 30000).isEmpty());
    assertTrue(repo.resolve("test", "orders", unknown.task().id(), TaskResult.success()));
    assertTrue(repo.claim(independent.id(), 0, "other", 30000).isPresent());
  }

  @Test
  void deferredArchiveCannotPermanentlyHideOtherEligibleHistory() {
    TaskView deferred = due();
    TaskView healthy = due();
    assertTrue(repo.cancel("test", "orders", deferred.id()));
    assertTrue(repo.cancel("test", "orders", healthy.id()));
    JdbcTemplate db = new JdbcTemplate(ds);
    db.update("DELETE FROM kairos_idempotency WHERE task_id=?", deferred.id());
    db.update("UPDATE kairos_task SET finished_at=1 WHERE id=?", deferred.id());
    for (int i = 0; i < 3; i++) repo.archiveCompleted(repo.now() + 1, 1, 1000);
    assertEquals(1, db.queryForObject("SELECT COUNT(*) FROM kairos_task_archive WHERE task_id=?",
        Integer.class, healthy.id()));
    assertEquals(1, db.queryForObject("SELECT COUNT(*) FROM kairos_task WHERE id=?",
        Integer.class, deferred.id()));
  }

  @Test
  void mismatchedArchiveIdentityCannotPurgeAnotherTasksEvidence() {
    TaskView first = due();
    TaskView second = due();
    assertTrue(repo.cancel("test", "orders", first.id()));
    assertTrue(repo.cancel("test", "orders", second.id()));
    String wrong = Json.write(current(second));
    assertEquals(2, repo.archiveCompleted(repo.now() + 10, 10, 1000));
    JdbcTemplate db = new JdbcTemplate(ds);
    db.update("UPDATE kairos_task_archive SET task_json=?,archived_at=1 WHERE task_id=?",
        wrong, first.id());
    assertEquals(0, repo.purgeArchived(2, 10, 1000));
    assertTrue(db.queryForObject("SELECT COUNT(*) FROM kairos_event_archive WHERE task_id=?",
        Integer.class, first.id()) > 0);
  }

  @Test
  void oneUnreadableLeaseCannotStarveLaterAttemptsInSingleRowBatches() {
    Execution broken = claim(due());
    Execution healthy = claim(due());
    JdbcTemplate db = new JdbcTemplate(ds);
    db.update("UPDATE kairos_task SET request_json=? WHERE id=?", "{", broken.task().id());
    db.update("UPDATE kairos_task_attempt SET lease_until=1 WHERE id=?", broken.attemptId());
    db.update("UPDATE kairos_task_attempt SET lease_until=2 WHERE id=?", healthy.attemptId());
    for (int i = 0; i < 3; i++) repo.recover(1);
    assertEquals(TaskStatus.WAITING, current(healthy.task()).status());
    db.update("UPDATE kairos_task SET request_json=? WHERE id=?",
        Json.write(broken.task().request()), broken.task().id());
    for (int i = 0; i < 3; i++) repo.recover(1);
    assertEquals(TaskStatus.WAITING, current(broken.task()).status());
  }

  @Test
  void missingVerificationScheduleCannotTurnUncertaintyIntoExpired() {
    TaskView task = pendingCheck(2);
    var db = new JdbcTemplate(ds);
    db.update("DELETE FROM kairos_schedule WHERE task_id=?", task.id());
    db.update("UPDATE kairos_task SET created_at=0,scheduled_at=0 WHERE id=?", task.id());
    repo.expireDue(5, 1000);
    assertEquals(TaskStatus.UNKNOWN, current(task).status());
    assertFalse(repo.cancel("test", "orders", task.id()));
  }

  @Test
  void flippedVerificationFlagCannotReissueOrdinaryBusiness() {
    TaskView task = pendingCheck(2);
    new JdbcTemplate(ds).update("UPDATE kairos_schedule SET recovery=FALSE WHERE task_id=?", task.id());
    assertFalse(repo.cancel("test", "orders", task.id()));
    assertTrue(repo.claim(task.id(), task.version(), "other", 30000).isEmpty());
    assertEquals(TaskStatus.UNKNOWN, current(task).status());
    assertEquals(1, current(task).attempts());
  }

  @Test
  void missingWaitingScheduleIsRebuiltFromLockedUnstartedTask() {
    TaskView task = due();
    var db = new JdbcTemplate(ds);
    db.update("DELETE FROM kairos_schedule WHERE task_id=?", task.id());
    repo.expireDue(5, 1000);
    var restored = repo.loadFair(-1, repo.now(), 5);
    assertEquals(1, restored.size());
    assertEquals(task.id(), restored.get(0).id());
    assertFalse(claim(current(task)).recovery());
  }

  @Test
  void incorrectDispatchHintCannotExposePayloadToAnotherApplication() {
    TaskView task = due();
    var hint = new TaskRef(task.id(), task.version(), task.nextTriggerAt(),
        "test", "another", "order.timeout", 1);
    assertTrue(repo.claim(hint, "foreign", 30000).isEmpty());
    assertEquals(TaskStatus.WAITING, current(task).status());
    assertEquals("instance", claim(current(task)).instanceId());
  }

  @Test
  void misfiledRequestCannotBeRedispatchedUnderItsEmbeddedScope() {
    TaskView original = due();
    TaskRequest foreign = new TaskRequest("test", "other", "order.timeout", 1,
        "secret", "foreign-key", 1L, null, "{}", 1, 1);
    var db = new JdbcTemplate(ds);
    db.update("UPDATE kairos_task SET request_json=? WHERE id=?", Json.write(foreign), original.id());
    repo.expireDue(10, 1000);
    assertTrue(repo.hasUnreadableTasks());
    assertTrue(repo.loadFair(-1, repo.now(), 10).isEmpty());
    assertEquals("orders", db.queryForObject(
        "SELECT application FROM kairos_schedule WHERE task_id=?", String.class, original.id()));
  }

  @Test
  void foreignRegistrationCannotReceiveAnOrdersAttempt() {
    TaskView original = due();
    var target = new ExecutorRegistration("test", "other", "other-i", "http://localhost:9090",
        java.util.Set.of(new CallbackKey("order.timeout", 1)), false);
    var sent = new java.util.ArrayList<Execution>();
    try (TaskScheduler scheduler = new TaskScheduler(repo, ref -> java.util.Optional.of(target),
        (registration, execution) -> sent.add(execution), 20, 100, 1, 10)) {
      scheduler.dispatch(repo.loadFair(-1, repo.now(), 1).get(0));
      assertTrue(sent.isEmpty());
      assertEquals(TaskStatus.WAITING, current(original).status());
    }
  }

  private TaskView pendingCheck(int limit) {
    var policy = new TaskPolicy(30000, 86400000, null, TaskPolicy.LatePolicy.RUN_ASAP,
        1, 1000, TaskPolicy.UnknownPolicy.VERIFY, limit);
    TaskView task = repo.submit(new TaskRequest("test", "orders", "order.timeout", 1, "o1",
        "check", 1L, null, "{}", 1, 2, "order.timeout", policy));
    Execution original = claim(task);
    assertTrue(repo.start(original.signal(), 30000));
    assertTrue(repo.complete(new Completion(original.signal(), TaskResult.unknown("commit uncertain"))));
    awaitExpiry();
    return current(task);
  }

  private TaskView current(TaskView t) {
    return repo.find("test", "orders", t.id()).orElseThrow();
  }

  @Test
  void cancellationCannotConcealAnUnresolvedBusinessEffect() {
    TaskView task = pendingCheck(2);
    assertFalse(repo.cancel("test", "orders", task.id()));
    assertEquals(0, repo.archiveCompleted(repo.now() + 1, 10, 1000));
    assertTrue(claim(current(task)).recovery());
  }

  @Test
  void ordinaryRetryCanStillBeCancelled() {
    Execution original = claim(due());
    assertTrue(repo.start(original.signal(), 30000));
    assertTrue(repo.complete(new Completion(original.signal(), TaskResult.retryAfter(1, "retry"))));
    assertTrue(repo.cancel("test", "orders", original.task().id()));
  }

  @Test
  void busyVerificationCannotExceedItsBudgetOrBecomeOrdinaryWork() {
    TaskView task = pendingCheck(2);
    Execution first = claim(task);
    assertTrue(repo.reject(first.signal(), 10));
    assertFalse(repo.cancel("test", "orders", task.id()));
    awaitExpiry();
    Execution last = claim(current(task));
    assertTrue(last.recovery());
    assertTrue(repo.reject(last.signal(), 10));
    assertOnlyManualResolution(task);
  }

  @Test
  void verificationClaimCrashRespectsAttemptBudget() {
    TaskView task = pendingCheck(1);
    Execution check = claim(task);
    new JdbcTemplate(ds).update("UPDATE kairos_task_attempt SET lease_until=0 WHERE id=?",
        check.attemptId());
    repo.recover(10);
    assertFalse(repo.start(check.signal(), 30000));
    assertOnlyManualResolution(task);
  }

  private void assertOnlyManualResolution(TaskView task) {
    assertEquals(TaskStatus.UNKNOWN, current(task).status());
    assertTrue(repo.load(Long.MAX_VALUE, -1, "", 100).isEmpty());
    assertFalse(repo.cancel("test", "orders", task.id()));
    assertTrue(repo.resolve("test", "orders", task.id(), TaskResult.success()));
  }

  @Test
  void legacyQueuedVerificationAlreadyAtLimitCannotObtainAnotherPermit() {
    TaskView task = pendingCheck(2);
    Execution check = claim(task);
    assertTrue(repo.reject(check.signal(), 10));
    TaskRequest old = task.request();
    TaskPolicy limit = new TaskPolicy(30000, 86400000, null, TaskPolicy.LatePolicy.RUN_ASAP,
        1, 1000, TaskPolicy.UnknownPolicy.VERIFY, 1);
    var migrated = new TaskRequest("test", "orders", "order.timeout", 1, "o1",
        old.idempotencyKey(), 1L, null, "{}", 1, 2, "order.timeout", limit);
    new JdbcTemplate(ds).update("UPDATE kairos_task SET request_json=? WHERE id=?",
        Json.write(migrated), task.id());
    awaitExpiry();
    assertTrue(repo.claim(task.id(), current(task).version(), "other", 30000).isEmpty());
    assertOnlyManualResolution(task);
  }

  @Test
  void archiveCannotRemoveHotTaskWithoutItsMatchingReceipt() {
    TaskView task = due();
    assertTrue(repo.cancel("test", "orders", task.id()));
    JdbcTemplate db = new JdbcTemplate(ds);
    db.update("DELETE FROM kairos_idempotency WHERE task_id=?", task.id());
    assertEquals(0, repo.archiveCompleted(repo.now() + 1000, 10, 1000));
    assertEquals(1, db.queryForObject("SELECT COUNT(*) FROM kairos_task WHERE id=?",
        Integer.class, task.id()));
  }

  @Test
  void readOnlyCheckDoesNotConsumeASecondBusinessExecution() {
    TaskView task = pendingCheck(1);
    Execution check = claim(task);
    assertTrue(repo.start(check.signal(), 30000));
    assertTrue(repo.complete(new Completion(check.signal(), TaskResult.unknown("unresolved"))));
    assertEquals(1, current(task).attempts());
    assertTrue(repo.resolve("test", "orders", task.id(), TaskResult.retryAfter(0, "verified safe")));
    assertFalse(claim(current(task)).recovery());
  }
}
