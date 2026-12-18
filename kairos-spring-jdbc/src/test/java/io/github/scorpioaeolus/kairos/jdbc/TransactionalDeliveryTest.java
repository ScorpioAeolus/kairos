package io.github.scorpioaeolus.kairos.jdbc;

import static org.junit.jupiter.api.Assertions.*;

import io.github.scorpioaeolus.kairos.client.*;
import io.github.scorpioaeolus.kairos.common.*;
import io.github.scorpioaeolus.kairos.core.JdbcTaskRepository;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicBoolean;
import org.h2.jdbcx.JdbcDataSource;
import org.junit.jupiter.api.*;
import org.springframework.core.io.FileSystemResource;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.jdbc.datasource.init.ScriptUtils;
import org.springframework.transaction.support.*;

class TransactionalDeliveryTest {
  final JdbcDataSource business = database();
  final JdbcDataSource scheduling = database();
  final JdbcTemplate db = new JdbcTemplate(business);
  final TransactionTemplate tx = new TransactionTemplate(new DataSourceTransactionManager(business));
  final TaskRequest task = new TaskRequest("shop", "orders", "close", 1,
      "42", "orders:close:42:v7", 123L, null, "{}", 1, 3);
  KairosTemplate template;
  JdbcTaskRepository center;
  ExecutionReceipts receipts;

  static JdbcDataSource database() {
    var ds = new JdbcDataSource();
    ds.setURL("jdbc:h2:mem:" + UUID.randomUUID() + ";MODE=MySQL;DB_CLOSE_DELAY=-1");
    return ds;
  }

  @BeforeEach
  void setup() throws Exception {
    try (var c = scheduling.getConnection(); var b = business.getConnection()) {
      ScriptUtils.executeSqlScript(c, new FileSystemResource("../scripts/mysql/core-schema.sql"));
      ScriptUtils.executeSqlScript(b, new FileSystemResource("../scripts/mysql/business-outbox.sql"));
      ScriptUtils.executeSqlScript(b, new FileSystemResource("../scripts/mysql/business-receipt.sql"));
    }
    db.execute("CREATE TABLE orders(id INT PRIMARY KEY, closed INT NOT NULL, version INT NOT NULL)");
    template = new KairosTemplate(business, "shop", "orders");
    receipts = new ExecutionReceipts(business, "shop", "orders");
    center = new JdbcTaskRepository(scheduling);
  }

  void createOrder(org.springframework.transaction.TransactionStatus status) {
    db.update("INSERT INTO orders VALUES (42,0,7)");
    template.submitTransactional(task);
  }

  @Test
  void orderAndSubmissionCommitOrRollbackTogether() {
    tx.executeWithoutResult(this::rollbackOrder);
    assertEquals(0, db.queryForObject("SELECT COUNT(*) FROM orders", Integer.class));
    assertEquals(0, db.queryForObject("SELECT COUNT(*) FROM kairos_outbox", Integer.class));
    tx.executeWithoutResult(this::createOrder);
    assertEquals("PENDING", state());
    assertEquals(1, db.queryForObject("SELECT COUNT(*) FROM orders", Integer.class));
  }

  void rollbackOrder(org.springframework.transaction.TransactionStatus status) {
    createOrder(status);
    status.setRollbackOnly();
  }

  @Test
  void noTransactionWrongDatabaseOrRelativeDelayCannotSilentlyEnqueue() {
    assertThrows(IllegalStateException.class, this::submitWithoutTx);
    assertThrows(IllegalStateException.class, this::wrongDatabase);
    assertThrows(IllegalArgumentException.class, this::relative);
    assertEquals(0, db.queryForObject("SELECT COUNT(*) FROM kairos_outbox", Integer.class));
  }

  private void submitWithoutTx() {
    template.submitTransactional(task);
  }

  private void wrongDatabase() {
    new TransactionTemplate(new DataSourceTransactionManager(scheduling))
        .executeWithoutResult(status -> template.submitTransactional(task));
  }

  private void relative() {
    TaskRequest delay = new TaskRequest("shop", "orders", "close", 1,
        "42", "delay", null, 1000L, "{}", 1, 3);
    tx.executeWithoutResult(status -> template.submitTransactional(delay));
  }

  String state() {
    assertEquals(1, db.queryForObject("SELECT COUNT(*) FROM kairos_outbox", Integer.class));
    return db.queryForObject("SELECT status FROM kairos_outbox", String.class);
  }

  private final AtomicBoolean loseReply = new AtomicBoolean(true);

  TaskView submitWithLostReply(TaskRequest request) {
    assertFalse(TransactionSynchronizationManager.isActualTransactionActive());
    TaskView reply = center.submit(request);
    if (loseReply.getAndSet(false)) throw new IllegalStateException("response lost after commit");
    return reply;
  }

  @Test
  void restartReusesKeyAndOriginalDeadlineAfterLostReply() {
    tx.executeWithoutResult(this::createOrder);
    try (var first = new OutboxRelay(template, this::submitWithLostReply)) {
      first.flush();
      assertEquals("RETRY_WAIT", state());
    }
    db.update("UPDATE kairos_outbox SET next_retry_at=0");
    try (var second = new OutboxRelay(template, this::submitWithLostReply)) {
      second.flush();
      assertEquals("SENT", state());
    }
    assertEquals(1, center.count(TaskStatus.WAITING));
    String id = db.queryForObject("SELECT task_id FROM kairos_outbox", String.class);
    assertEquals(123L, center.find("shop", "orders", id).orElseThrow().scheduledAt());
  }

  @Test
  void stalePublisherCannotOverwriteSuccessAfterLeaseTakeover() throws Exception {
    tx.executeWithoutResult(this::createOrder);
    ExecutorService worker = Executors.newSingleThreadExecutor();
    try (var first = new OutboxRelay(template, this::slowPublisher);
        var second = new OutboxRelay(template, center::submit)) {
      Future<?> blocked = worker.submit(first::flush);
      assertTrue(submitted.await(3, TimeUnit.SECONDS));
      second.flush();
      assertEquals("SENDING", state());
      db.update("UPDATE kairos_outbox SET lease_until=0");
      second.flush();
      assertEquals("SENT", state());
      release.countDown();
      blocked.get(3, TimeUnit.SECONDS);
      assertEquals("SENT", state());
      assertEquals(1, center.count(TaskStatus.WAITING));
    } finally {
      release.countDown();
      worker.shutdownNow();
    }
  }

  final CountDownLatch submitted = new CountDownLatch(1), release = new CountDownLatch(1);

  TaskView slowPublisher(TaskRequest request) {
    center.submit(request);
    submitted.countDown();
    try {
      release.await(5, TimeUnit.SECONDS);
    } catch (InterruptedException interrupted) {
      Thread.currentThread().interrupt();
    }
    throw new IllegalStateException("old lease");
  }

  @Test
  void malformedAndPermanentlyRejectedRowsRemainAvailableForInspection() {
    tx.executeWithoutResult(this::createOrder);
    db.update("UPDATE kairos_outbox SET request_json='{'");
    try (var relay = new OutboxRelay(template, center::submit)) {
      relay.flush();
      assertEquals("DEAD", state());
    }
    db.update("UPDATE kairos_outbox SET status='PENDING',request_json=?", Json.write(task));
    try (var relay = new OutboxRelay(template, this::badRequest)) {
      relay.flush();
      assertEquals("DEAD", state());
    }
  }

  TaskView badRequest(TaskRequest request) {
    throw new KairosHttpException(400, "invalid");
  }

  private Execution attempt(String id) {
    TaskView view = new TaskView("task-" + id, task, 123, 123, TaskStatus.RUNNING, 2, 1,
        id, 100L, null, 1);
    return new Execution(id, "token", "instance", view);
  }

  private TaskResult closeOrder() {
    db.update("UPDATE orders SET closed=closed+1 WHERE id=42");
    return new TaskResult(TaskResult.Outcome.SUCCESS, 0, "CLOSED");
  }

  private TaskResult abortOrder() {
    closeOrder();
    throw new IllegalStateException("rollback");
  }

  private TaskResult apply(String attempt) {
    return receipts.executeOnce(attempt(attempt), "close:42:v7", this::closeOrder);
  }

  @Test
  void crashRollbackAndConcurrentManualRerunApplyOneBusinessChange() throws Exception {
    tx.executeWithoutResult(this::createOrder);
    assertThrows(IllegalStateException.class,
        () -> receipts.executeOnce(attempt("original"), "close:42:v7", this::abortOrder));
    assertEquals(0, db.queryForObject("SELECT closed FROM orders", Integer.class));
    assertEquals(TaskResult.Outcome.UNKNOWN, receipts.verify(attempt("old"), "close:42:v7").outcome());
    var pool = Executors.newFixedThreadPool(2);
    try {
      Future<TaskResult> a = pool.submit(() -> apply("a"));
      Future<TaskResult> b = pool.submit(() -> apply("b"));
      assertEquals("CLOSED", a.get(3, TimeUnit.SECONDS).message());
      assertEquals("CLOSED", b.get(3, TimeUnit.SECONDS).message());
    } finally {
      pool.shutdownNow();
    }
    assertEquals(1, db.queryForObject("SELECT closed FROM orders", Integer.class));
    assertEquals("CLOSED", receipts.verify(attempt("check"), "close:42:v7").message());
  }
  @Test
  void sameKeyMustKeepSameRequestAndScope() {
    tx.executeWithoutResult(this::createOrder);
    tx.executeWithoutResult(status -> template.submitTransactional(task));
    assertEquals(1, db.queryForObject("SELECT COUNT(*) FROM kairos_outbox", Integer.class));
    assertThrows(IllegalArgumentException.class, this::conflictingSubmission);
    assertThrows(IllegalArgumentException.class, this::foreignSubmission);
  }

  private void conflictingSubmission() {
    TaskRequest altered = new TaskRequest("shop", "orders", "close", 1,
        "42", task.idempotencyKey(), 999L, null, "{}", 1, 3);
    tx.executeWithoutResult(status -> template.submitTransactional(altered));
  }

  private void foreignSubmission() {
    TaskRequest altered = new TaskRequest("shop", "other", "close", 1,
        "42", "other", 999L, null, "{}", 1, 3);
    tx.executeWithoutResult(status -> template.submitTransactional(altered));
  }

  private TaskResult retry() {
    closeOrder();
    return TaskResult.retryAfter(100, "rollback before retry");
  }

  @Test
  void retryCannotCommitOrConsumeOperationKeyAndRecoveryCannotExecute() {
    tx.executeWithoutResult(this::createOrder);
    var result = receipts.executeOnce(attempt("first"), "close:42:v7", this::retry);
    assertEquals(TaskResult.Outcome.RETRY, result.outcome());
    assertEquals(0, db.queryForObject("SELECT closed FROM orders", Integer.class));
    assertEquals("CLOSED", apply("next").message());
    var read = new Execution("check", "token", "instance", attempt("check").task(), true);
    assertThrows(IllegalArgumentException.class,
        () -> receipts.executeOnce(read, "close:42:v8", this::closeOrder));
    assertEquals(1, db.queryForObject("SELECT closed FROM orders", Integer.class));
  }

  @Test
  void enabledBootIntegrationProvidesAllComponents() throws Exception {
    var runner = new org.springframework.boot.test.context.runner.ApplicationContextRunner()
        .withConfiguration(org.springframework.boot.autoconfigure.AutoConfigurations.of(
            JdbcDeliveryConfiguration.class))
        .withBean(javax.sql.DataSource.class, () -> business)
        .withBean(KairosClient.class, () -> new KairosClient("http://localhost:1","x","shop","orders"))
        .withPropertyValues("kairos.client.namespace=shop", "kairos.client.application=orders",
            "kairos.jdbc.enabled=true");
    runner.run(this::checkBoot);
  }

  private void checkBoot(org.springframework.boot.test.context.assertj.AssertableApplicationContext c) {
    assertNotNull(c.getBean(ExecutionReceipts.class));
    template = c.getBean(KairosTemplate.class);
    tx.executeWithoutResult(this::rollbackOrder);
    assertEquals(0, db.queryForObject("SELECT COUNT(*) FROM kairos_outbox", Integer.class));
    assertNotNull(c.getBean(OutboxRelay.class));
  }
  @Test
  void autoRelayWakesOnlyForCommittedWork() throws Exception {
    CountDownLatch delivered = new CountDownLatch(1);
    try (var relay = new OutboxRelay(template, request -> sendAndConfirm(request, delivered))) {
      relay.start();
      tx.executeWithoutResult(this::rollbackOrder);
      assertFalse(delivered.await(100, TimeUnit.MILLISECONDS));
      tx.executeWithoutResult(this::createOrder);
      assertTrue(delivered.await(600, TimeUnit.MILLISECONDS));
      assertEquals(1, center.count(TaskStatus.WAITING));
    }
  }

  TaskView sendAndConfirm(TaskRequest request, CountDownLatch delivered) {
    TaskView result = submitWithTransactionCheck(request);
    delivered.countDown();
    return result;
  }

  TaskView submitWithTransactionCheck(TaskRequest request) {
    assertFalse(TransactionSynchronizationManager.isActualTransactionActive());
    return center.submit(request);
  }

  @Test
  void successfulReturnAfterRollbackOnlyMustNotBeReportedAsCommitted() {
    tx.executeWithoutResult(this::createOrder);
    assertThrows(org.springframework.transaction.UnexpectedRollbackException.class, this::markRollback);
    assertEquals(0, db.queryForObject("SELECT closed FROM orders", Integer.class));
  }

  void markRollback() {
    receipts.executeOnce(attempt("rollback"), "close:42:v7", this::rollbackOnly);
  }

  TaskResult rollbackOnly() {
    closeOrder();
    var holder = (org.springframework.jdbc.datasource.ConnectionHolder)
        TransactionSynchronizationManager.getResource(business);
    holder.setRollbackOnly();
    return TaskResult.success();
  }

  @Test
  void mutatedOutboxBusinessKeyCannotSendARequestForAnotherOrder() {
    tx.executeWithoutResult(this::createOrder);
    db.update("UPDATE kairos_outbox SET business_key='another'");
    try (var relay = new OutboxRelay(template, center::submit)) {
      relay.flush();
      assertEquals("DEAD", state());
      assertEquals(0, center.count(TaskStatus.WAITING));
    }
  }

  private DeliveryReconciler audit() {
    return new DeliveryReconciler(template, this::findTask);
  }

  private TaskView findTask(String id) {
    assertFalse(TransactionSynchronizationManager.isActualTransactionActive());
    return center.find("shop", "orders", id).orElseThrow();
  }

  private DeliveryReconciler.Finding finding() {
    return audit().inspect(0, 1000, null, 10).get(0).finding();
  }

  @Test
  void auditDistinguishesUndeliveredUnconfirmedAndProvenWithoutReplaying() {
    tx.executeWithoutResult(this::createOrder);
    assertEquals(DeliveryReconciler.Finding.NOT_SENT, finding());
    try (var relay = new OutboxRelay(template, center::submit)) {
      relay.flush();
    }
    assertEquals(DeliveryReconciler.Finding.WAITING, finding());
    var t = center.submit(task);
    var e = center.claim(t.id(), t.version(), "worker", 30000).orElseThrow();
    assertTrue(center.start(e.signal(), 30000));
    receipts.executeOnce(e, "close:42:v7", TaskResult::success);
    assertEquals(DeliveryReconciler.Finding.RECEIPT_UNCONFIRMED, finding());
    assertTrue(center.complete(new Completion(e.signal(), TaskResult.success())));
    assertEquals(DeliveryReconciler.Finding.CONFIRMED, finding());
    db.update("UPDATE kairos_execution_receipt SET business_key='another'");
    assertEquals(DeliveryReconciler.Finding.RECEIPT_CONFLICT, finding());
    db.update("DELETE FROM kairos_execution_receipt");
    assertEquals(DeliveryReconciler.Finding.SUCCESS_WITHOUT_RECEIPT, finding());
    assertEquals("SENT", state());
    assertEquals(1, center.count(TaskStatus.SUCCEEDED));
  }

  @Test
  void auditPagesEqualTimesAndIsolatesTenantAndLookupFailure() {
    tx.executeWithoutResult(this::createOrder);
    try (var relay = new OutboxRelay(template, center::submit)) {
      relay.flush();
    }
    db.update("UPDATE kairos_outbox SET id='a'");
    db.update("INSERT INTO kairos_outbox(id,namespace,application,idempotency_key,business_key,"
        + "task_type,scheduled_at,request_json,status,next_retry_at,created_at,updated_at)"
        + " VALUES ('b','shop','orders','key2','42','close',123,'{}','DEAD',0,0,0),"
        + " ('c','shop','other','key3','42','close',123,'{}','DEAD',0,0,0)");
    var unavailable = new DeliveryReconciler(template, this::unavailable);
    var first = unavailable.inspect(123, 124, null, 1).get(0);
    assertEquals(DeliveryReconciler.Finding.CENTER_UNAVAILABLE, first.finding());
    var rest = unavailable.inspect(123, 124, first.cursor(), 10);
    assertEquals(1, rest.size());
    assertEquals(DeliveryReconciler.Finding.DEAD, rest.get(0).finding());
    assertTrue(audit().inspect(0, 123, null, 10).isEmpty());
    assertThrows(IllegalArgumentException.class, () -> audit().inspect(0, 124, null, 101));
    assertThrows(IllegalStateException.class, () -> tx.executeWithoutResult(this::inspectInsideTx));
    assertFalse(first.toString().contains(task.idempotencyKey()));
  }

  private TaskView unavailable(String id) {
    throw new KairosHttpException(503, "not available");
  }

  private void inspectInsideTx(org.springframework.transaction.TransactionStatus status) {
    audit().inspect(0, 1000, null, 1);
  }

  @Test
  void missingAndMismatchedCenterRecordsNeverAuthorizeReplay() {
    tx.executeWithoutResult(this::createOrder);
    try (var relay = new OutboxRelay(template, center::submit)) {
      relay.flush();
    }
    var absent = new DeliveryReconciler(template, this::missing);
    assertEquals(DeliveryReconciler.Finding.NOT_FOUND_OR_PURGED,
        absent.inspect(0, 1000, null, 1).get(0).finding());
    var conflict = new DeliveryReconciler(template, this::wrongTask);
    assertEquals(DeliveryReconciler.Finding.CENTER_CONFLICT,
        conflict.inspect(0, 1000, null, 1).get(0).finding());
    db.update("UPDATE kairos_outbox SET request_json='{'");
    assertEquals(DeliveryReconciler.Finding.INVALID_OUTBOX, finding());
    assertEquals("SENT", state());
    assertEquals(1, center.count(TaskStatus.WAITING));
  }

  private TaskView missing(String id) {
    throw new KairosHttpException(404, "gone");
  }

  private TaskView wrongTask(String id) {
    return attempt("other").task();
  }
}
