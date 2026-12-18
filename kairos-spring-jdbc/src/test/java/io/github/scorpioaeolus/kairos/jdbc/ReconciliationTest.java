package io.github.scorpioaeolus.kairos.jdbc;

import static org.junit.jupiter.api.Assertions.*;

import io.github.scorpioaeolus.kairos.client.*;
import io.github.scorpioaeolus.kairos.common.*;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;
import javax.sql.DataSource;
import org.junit.jupiter.api.*;
import org.springframework.boot.autoconfigure.AutoConfigurations;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.core.io.FileSystemResource;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.jdbc.datasource.init.ScriptUtils;
import org.springframework.transaction.support.*;

class ReconciliationTest {
  final DataSource source = TransactionalDeliveryTest.database();
  final JdbcTemplate db = new JdbcTemplate(source);
  final KairosTemplate template = new KairosTemplate(source, "shop", "orders");
  final Map<String, TaskRequest> tasks = new HashMap<>();
  final AtomicInteger calls = new AtomicInteger();
  long due;
  TaskStatus status = TaskStatus.SUCCEEDED;
  String down;

  @BeforeEach
  void setup() throws Exception {
    try (var c = source.getConnection()) {
      for (String name : List.of("outbox", "receipt", "reconciliation"))
        ScriptUtils.executeSqlScript(c, new FileSystemResource("../scripts/mysql/business-" + name + ".sql"));
    }
    due = template.now() - 120000;
  }

  void add(String id, long at, String app) {
    var request = new TaskRequest("shop", app, "close", 1, "order-" + id, "key-" + id,
        at, null, "{}", 1, 3);
    tasks.put(id, request);
    db.update("INSERT INTO kairos_outbox(namespace,application,id,task_id,scheduled_at,"
        + "idempotency_key,business_key,task_type,request_json,status,next_retry_at,created_at,updated_at)"
        + " VALUES ('shop',?,?,?,?,?,?,?,?,'SENT',0,0,0)", app, id, id, at,
        request.idempotencyKey(), request.businessKey(), request.taskType(), Json.write(request));
  }

  TaskView find(String id) {
    assertFalse(TransactionSynchronizationManager.isActualTransactionActive());
    calls.incrementAndGet();
    if (id.equals(down)) throw new KairosHttpException(503, "offline");
    TaskRequest task = tasks.get(id);
    return new TaskView(id, task, task.scheduledAt(), task.scheduledAt(), status, 2, 1,
        "attempt", due, due, due);
  }

  DeliveryReconciler reader() {
    return new DeliveryReconciler(template, this::find);
  }

  @Test
  void failedOrdersAreNotClassifiedAsBenignTerminals() {
    add("a", due, "orders");
    status = TaskStatus.FAILED;
    assertEquals("FAILED", reader().inspect(0, template.now(), null, 1).get(0).finding().name());
  }

  ReconciliationWorker worker() {
    return worker(reader());
  }

  ReconciliationWorker worker(DeliveryReconciler reader) {
    return new ReconciliationWorker(reader, new ReconciliationSettings(1000, 60000, 3600000, 60000, 2));
  }

  void next() {
    db.update("UPDATE kairos_audit_progress SET next_at=0");
  }

  String finding(String id) {
    return db.queryForObject("SELECT finding FROM kairos_audit_issue WHERE outbox_id=?", String.class, id);
  }

  int count(String state) {
    return db.queryForObject("SELECT COUNT(*) FROM kairos_audit_issue WHERE state=?", Integer.class, state);
  }

  @Test
  void resumeAtSameTimestampAcrossRestartsWithoutCrossingScopeOrGracePeriod() {
    for (String id : List.of("a", "b", "c")) add(id, due, "orders");
    add("d", due, "other");
    add("e", template.now(), "orders");
    add("f", due - 7200000, "orders");
    try (var first = worker()) {
      first.runOnce();
      assertEquals(2, count("OPEN"));
      assertEquals("SUCCESS_WITHOUT_RECEIPT", finding("b"));
    }
    next();
    try (var second = worker()) {
      second.runOnce();
      assertEquals(3, count("OPEN"));
      assertEquals(3, calls.get());
      assertEquals("SUCCESS_WITHOUT_RECEIPT", finding("c"));
    }
  }

  @Test
  void outageStopsThePageAndFailedLookupIsRetriedEvenOutsideOverlap() {
    add("a", due - 600000, "orders");
    add("b", due, "orders");
    down = "a";
    try (var audit = worker()) {
      audit.runOnce();
      assertEquals(1, calls.get());
      assertEquals("CENTER_UNAVAILABLE", finding("a"));
      assertTrue(db.queryForObject("SELECT next_at FROM kairos_audit_progress", Long.class)
          > template.now() + 3000);
      next();
      audit.runOnce();
      assertEquals("SUCCESS_WITHOUT_RECEIPT", finding("b"));
      down = null;
      next();
      db.update("UPDATE kairos_audit_issue SET retry_at=0 WHERE outbox_id='a'");
      audit.runOnce();
      assertEquals("SUCCESS_WITHOUT_RECEIPT", finding("a"));
      assertEquals(2, count("OPEN"));
    }
  }

  @Test
  void repeatedObservationsDeduplicateAndLateReceiptResolvesWithoutChangingBusinessState() {
    add("a", due, "orders");
    try (var audit = worker()) {
      audit.runOnce();
      next();
      db.update("UPDATE kairos_audit_issue SET retry_at=0");
      audit.runOnce();
      assertEquals(1, count("OPEN"));
      assertTrue(db.queryForObject("SELECT observations FROM kairos_audit_issue", Integer.class) >= 2);
      db.update("INSERT INTO kairos_execution_receipt VALUES "
          + "('shop','orders','op','a','attempt','order-a','close',?,123)", Json.write(TaskResult.success()));
      db.update("UPDATE kairos_audit_issue SET retry_at=0");
      next();
      audit.runOnce();
      assertEquals(1, count("RESOLVED"));
      assertEquals("CONFIRMED", finding("a"));
      assertEquals("SENT", db.queryForObject("SELECT status FROM kairos_outbox", String.class));
      assertEquals(1, db.queryForObject("SELECT COUNT(*) FROM kairos_execution_receipt", Integer.class));
    }
  }

  final CountDownLatch entered = new CountDownLatch(1), release = new CountDownLatch(1);

  TaskView slow(String id) {
    var result = find(id);
    entered.countDown();
    try {
      assertTrue(release.await(5, TimeUnit.SECONDS));
      return result;
    } catch (InterruptedException ex) {
      throw new AssertionError(ex);
    }
  }

  @Test
  void ownerLostDuringHttpCannotOverwriteNewerObservation() throws Exception {
    add("a", due, "orders");
    var pool = Executors.newSingleThreadExecutor();
    try (var old = worker(new DeliveryReconciler(template, this::slow)); var replacement = worker()) {
      Future<?> inFlight = pool.submit(old::runOnce);
      assertTrue(entered.await(3, TimeUnit.SECONDS));
      replacement.runOnce();
      assertEquals(1, calls.get());
      db.update("UPDATE kairos_audit_progress SET lease_until=0");
      status = TaskStatus.UNKNOWN;
      replacement.runOnce();
      release.countDown();
      inFlight.get(3, TimeUnit.SECONDS);
      assertEquals("UNKNOWN", finding("a"));
      assertEquals(1, db.queryForObject("SELECT observations FROM kairos_audit_issue", Integer.class));
    } finally {
      release.countDown();
      pool.shutdownNow();
    }
  }

  @Test
  void checkpointAndIssueRollBackTogether() {
    add("a", due, "orders");
    add("b", due, "orders");
    db.execute("ALTER TABLE kairos_audit_issue ADD CONSTRAINT simulated_failure CHECK(outbox_id<>'b')");
    try (var audit = worker()) {
      assertThrows(org.springframework.dao.DataAccessException.class, audit::runOnce);
      assertEquals(0, count("OPEN"));
      db.execute("ALTER TABLE kairos_audit_issue DROP CONSTRAINT simulated_failure");
      db.update("UPDATE kairos_audit_progress SET lease_until=0,next_at=0");
      audit.runOnce();
      assertEquals(2, count("OPEN"));
    }
  }

  @Test
  void refusesAmbientTransactionAndInvalidBounds() {
    var tx = new TransactionTemplate(new DataSourceTransactionManager(source));
    assertThrows(IllegalStateException.class, () -> tx.executeWithoutResult(this::inTransaction));
    assertEquals(0, db.queryForObject("SELECT COUNT(*) FROM kairos_audit_progress", Integer.class));
    assertThrows(IllegalArgumentException.class,
        () -> new ReconciliationSettings(1000, 1000, 3000, 4000, 101));
  }

  void inTransaction(org.springframework.transaction.TransactionStatus ignored) {
    try (var audit = worker()) {
      audit.runOnce();
    }
  }

  ApplicationContextRunner context() {
    return new ApplicationContextRunner()
        .withConfiguration(AutoConfigurations.of(JdbcDeliveryConfiguration.class))
        .withPropertyValues("kairos.jdbc.enabled=true","kairos.client.namespace=shop",
            "kairos.client.application=orders")
        .withBean(DataSource.class, () -> source)
        .withBean(KairosClient.class, this::client);
  }

  KairosClient client() {
    return new KairosClient("http://127.0.0.1:1", "unused", "shop", "orders");
  }

  @Test
  void defaultOffAndEnabledWorkerActuallyPolls() {
    context().run(ctx -> assertTrue(ctx.getBeansOfType(ReconciliationWorker.class).isEmpty()));
    db.update("INSERT INTO kairos_outbox(namespace,application,id,scheduled_at,idempotency_key,"
        + "business_key,task_type,request_json,status,next_retry_at,created_at,updated_at)"
        + " VALUES ('shop','orders','a',?,'key','order','close','{}','DEAD',0,0,0)", due);
    context().withPropertyValues("kairos.jdbc.reconciliation.enabled=true").run(this::checkWorker);
    assertEquals("DEAD", finding("a"));
  }

  void checkWorker(org.springframework.boot.test.context.assertj.AssertableApplicationContext ctx)
      throws Exception {
    assertNotNull(ctx.getBean(ReconciliationWorker.class));
    for (int i=0; i<100 && count("OPEN")==0; i++) Thread.sleep(20);
    assertEquals(1, count("OPEN"));
  }

  @Test
  void overlapFindsLateInsertAndLongDowntimeDoesNotSkipUnscannedWindows() {
    try (var audit = worker()) {
      audit.runOnce();
      long boundary = db.queryForObject("SELECT window_until FROM kairos_audit_progress", Long.class);
      add("late", boundary-1000, "orders");
      db.update("UPDATE kairos_audit_progress SET next_at=0,scan_after=1");
      audit.runOnce();
      assertEquals("SUCCESS_WITHOUT_RECEIPT", finding("late"));
      long past = boundary - 7200000;
      db.update("UPDATE kairos_audit_progress SET window_until=?,cursor_at=?,"
          + "cursor_id='',next_at=0,scan_after=1", past, past - 60000);
      add("during", past + 1000, "orders");
      audit.runOnce();
      assertEquals("SUCCESS_WITHOUT_RECEIPT", finding("during"));
    }
  }

  @Test
  void vanishedOutboxCannotSilentlyResolveAnIssue() {
    add("a", due, "orders");
    try (var audit = worker()) {
      audit.runOnce();
      db.update("DELETE FROM kairos_outbox");
      db.update("UPDATE kairos_audit_issue SET retry_at=0");
      next();
      audit.runOnce();
      assertEquals("OUTBOX_MISSING", finding("a"));
      assertEquals(1, count("OPEN"));
    }
  }

  @Test
  void aCancellationCannotEraseEvidenceOfAnEarlierSuccessWithoutReceipt() {
    add("a", due, "orders");
    try (var audit = worker()) {
      audit.runOnce();
      status = TaskStatus.CANCELLED;
      next();
      db.update("UPDATE kairos_audit_issue SET retry_at=0");
      audit.runOnce();
      assertEquals("CENTER_CONFLICT", finding("a"));
      assertEquals(1, count("OPEN"));
    }
  }

  @Test
  void manualReviewShowsOnlyOwnOpenCasesAndCanExpediteAReadOnlyRecheck() {
    add("a", due, "orders");
    add("b", due, "orders");
    add("c", due, "other");
    var other = new KairosTemplate(source, "shop", "other");
    try (var audit = worker(); var foreign = worker(new DeliveryReconciler(other, this::find))) {
      audit.runOnce();
      foreign.runOnce();
      var first = audit.openIssues(null, 1).get(0);
      assertEquals("a", first.outboxId());
      assertEquals("SUCCESS_WITHOUT_RECEIPT", first.finding());
      var rest = audit.openIssues(first, 10);
      assertEquals(1, rest.size());
      assertEquals("b", rest.get(0).outboxId());
      assertFalse(audit.requestRecheck("c"));
      assertTrue(audit.requestRecheck("b"));
      assertFalse(audit.requestRecheck("b"));
      next();
      audit.runOnce();
      assertEquals(2, audit.openIssues(first, 10).get(0).observations());
      assertEquals(1, foreign.openIssues(null, 10).size());
      assertEquals(3, db.queryForObject("SELECT COUNT(*) FROM kairos_outbox WHERE status='SENT'", Integer.class));
    }
  }

  @Test
  void reportsBoundedMetricsWithoutOrderIdentifiers() {
    var registry = new io.micrometer.core.instrument.simple.SimpleMeterRegistry();
    db.update("INSERT INTO kairos_outbox(namespace,application,id,scheduled_at,idempotency_key,"
        + "business_key,task_type,request_json,status,next_retry_at,created_at,updated_at)"
        + " VALUES ('shop','orders','private-id',?,'key','order','close','{}','DEAD',0,0,0)", due);
    context().withBean(io.micrometer.core.instrument.MeterRegistry.class, () -> registry)
        .withPropertyValues("kairos.jdbc.reconciliation.enabled=true").run(this::checkWorker);
    assertEquals(1, registry.get("kairos.audit.issues.opened").counter().count());
    assertEquals(1, registry.get("kairos.audit.pages.committed").counter().count());
    assertTrue(registry.get("kairos.audit.last.commit.millis").gauge().value() > 0);
    for (var meter : registry.getMeters()) assertTrue(meter.getId().getTags().isEmpty());
  }

  @Test
  void incompatibleSchemaStopsStartupBeforeAnyScan() {
    db.execute("ALTER TABLE kairos_audit_issue DROP COLUMN requires_proof");
    try (var audit = worker()) {
      assertThrows(org.springframework.dao.DataAccessException.class, audit::start);
    }
    assertEquals(0, db.queryForObject("SELECT COUNT(*) FROM kairos_audit_progress", Integer.class));
  }

  @Test
  void defaultStartupDoesNotRequireMetricsOrAuditTables() {
    db.execute("DROP TABLE kairos_audit_progress");
    db.execute("DROP TABLE kairos_audit_issue");
    context().withClassLoader(new org.springframework.boot.test.context.FilteredClassLoader(
        "io.micrometer.core")).run(ctx -> assertNotNull(ctx.getBean(DeliveryReconciler.class)));
  }
}
