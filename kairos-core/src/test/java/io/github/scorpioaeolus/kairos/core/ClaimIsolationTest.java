package io.github.scorpioaeolus.kairos.core;

import static org.junit.jupiter.api.Assertions.*;

import io.github.scorpioaeolus.kairos.common.*;
import java.lang.reflect.*;
import java.sql.*;
import java.util.*;
import java.util.concurrent.*;
import org.junit.jupiter.api.Test;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.AbstractDataSource;

class ClaimIsolationTest extends DatabaseFixture {
  @Test
  void slowAdmissionDoesNotBlockAnotherApplication() throws Exception {
    TaskView slow = due();
    TaskView fast = repo.submit(new TaskRequest("test", "shipping", "ship", 1,
        "package", "package-1", 1L, null, "{}", 1, 1));
    Map<String, TaskRef> hints = new HashMap<>();
    for (TaskRef ref : repo.loadFair(-1, repo.now(), 10)) hints.put(ref.id(), ref);
    var entered = new CountDownLatch(1);
    var release = new CountDownLatch(1);
    repo.setGroupPolicyProvider((ns, app) -> pauseOrders(app, entered, release));
    ExecutorService pool = Executors.newFixedThreadPool(2);
    try {
      Future<Execution> blocked = pool.submit(() -> repo.claim(hints.get(slow.id()), "instance", 30000).orElseThrow());
      assertTrue(entered.await(2, TimeUnit.SECONDS));
      Future<Execution> independent = pool.submit(() -> repo.claim(hints.get(fast.id()), "instance", 30000).orElseThrow());
      try {
        assertEquals(fast.id(), independent.get(1, TimeUnit.SECONDS).task().id());
      } catch (TimeoutException timeout) {
        fail("an unrelated application was blocked by local admission");
      } finally {
        release.countDown();
      }
      assertEquals(slow.id(), blocked.get(2, TimeUnit.SECONDS).task().id());
    } finally {
      release.countDown();
      pool.shutdownNow();
    }
  }

  private GroupPolicy pauseOrders(String app, CountDownLatch entered, CountDownLatch release) {
    if ("orders".equals(app)) {
      entered.countDown();
      try {
        assertTrue(release.await(5, TimeUnit.SECONDS));
      } catch (InterruptedException interrupted) {
        Thread.currentThread().interrupt();
        throw new IllegalStateException(interrupted);
      }
    }
    return GroupPolicy.defaults();
  }

  @Test
  void groupLockPrecedesEverySnapshotReadIncludingPolicyLookup() {
    TaskView task = due();
    List<String> statements = new ArrayList<>();
    var tracing =
        new AbstractDataSource() {
          public Connection getConnection() throws SQLException {
            return trace(ds.getConnection(), statements);
          }

          public Connection getConnection(String user, String password) throws SQLException {
            return getConnection();
          }
        };
    JdbcTaskRepository center = new JdbcTaskRepository(tracing);
    center.setGroupPolicyProvider(
        (namespace, application) -> {
          new JdbcTemplate(tracing)
              .queryForObject("SELECT COUNT(*) FROM kairos_task", Integer.class);
          return GroupPolicy.defaults();
        });
    assertTrue(center.claim(task.id(), 0, "instance", 30000).isPresent());
    int groupLock = -1;
    for (int i = 0; i < statements.size(); i++)
      if (statements.get(i).contains("FROM kairos_group_runtime")
          && statements.get(i).endsWith("FOR UPDATE")) groupLock = i;
    assertTrue(groupLock >= 0);
    for (int i = 0; i < statements.size(); i++) {
      String sql = statements.get(i);
      if (sql.startsWith("SELECT") && !sql.endsWith("FOR UPDATE"))
        assertTrue(
            i > groupLock,
            "A consistent read can create a stale MySQL RR snapshot before admission lock: " + sql);
    }
  }

  @Test
  void legacyRunningAttemptGetsOneFixedDeadlineAndCannotRenewForever() {
    TaskView task = due();
    Execution execution = claim(task);
    repo.start(execution.signal(), 30000);
    JdbcTemplate jdbc = new JdbcTemplate(ds);
    long originalStart = repo.now() - 31000;
    jdbc.update("UPDATE kairos_task SET started_at=? WHERE id=?", originalStart, task.id());
    jdbc.update(
        "UPDATE kairos_task_attempt SET execution_deadline_at=NULL,started_at=?,lease_until=? WHERE"
            + " id=?",
        originalStart,
        repo.now() + 60000,
        execution.attemptId());
    assertFalse(repo.heartbeat(execution.signal(), 30000));
    assertEquals(
        originalStart + 30000,
        jdbc.queryForObject(
            "SELECT execution_deadline_at FROM kairos_task_attempt WHERE id=?",
            Long.class,
            execution.attemptId()));
    assertFalse(repo.start(execution.signal(), 30000));
    assertEquals(
        originalStart + 30000,
        jdbc.queryForObject(
            "SELECT execution_deadline_at FROM kairos_task_attempt WHERE id=?",
            Long.class,
            execution.attemptId()));
    repo.recover(10);
    assertEquals(TaskStatus.UNKNOWN, repo.find("test", "orders", task.id()).orElseThrow().status());
  }

  @Test
  void migrationBackfillsOnlyLegacyRunningDeadlines() throws Exception {
    Execution legacy = claim(due()), initialized = claim(due()), dispatch = claim(due());
    repo.start(legacy.signal(), 30000);
    repo.start(initialized.signal(), 30000);
    JdbcTemplate jdbc = new JdbcTemplate(ds);
    long start = repo.now() - 1000;
    jdbc.update(
        "UPDATE kairos_task_attempt SET execution_deadline_at=NULL,started_at=? WHERE id=?",
        start,
        legacy.attemptId());
    jdbc.update(
        "UPDATE kairos_task_attempt SET execution_deadline_at=123456 WHERE id=?",
        initialized.attemptId());
    jdbc.update(
        "UPDATE kairos_task_attempt SET execution_deadline_at=NULL WHERE id=?",
        dispatch.attemptId());
    String migration =
        java.nio.file.Files.readString(
            java.nio.file.Path.of("../scripts/mysql/migrations/20261024-core.sql"));
    var backfill =
        java.util.regex.Pattern.compile(
                "UPDATE kairos_task_attempt\\s+SET execution_deadline_at=[^;]+;")
            .matcher(migration);
    assertTrue(backfill.find());
    jdbc.execute(backfill.group());
    assertEquals(
        start + 30000,
        jdbc.queryForObject(
            "SELECT execution_deadline_at FROM kairos_task_attempt WHERE id=?",
            Long.class,
            legacy.attemptId()));
    assertEquals(
        123456,
        jdbc.queryForObject(
            "SELECT execution_deadline_at FROM kairos_task_attempt WHERE id=?",
            Long.class,
            initialized.attemptId()));
    assertNull(
        jdbc.queryForObject(
            "SELECT execution_deadline_at FROM kairos_task_attempt WHERE id=?",
            Long.class,
            dispatch.attemptId()));
  }

  private static Connection trace(Connection connection, List<String> statements) {
    return (Connection)
        Proxy.newProxyInstance(
            Connection.class.getClassLoader(),
            new Class<?>[] {Connection.class},
            (proxy, method, args) -> {
              if (method.getName().equals("prepareStatement")) statements.add((String) args[0]);
              try {
                Object result = method.invoke(connection, args);
                if (method.getName().equals("createStatement")) {
                  Statement delegate = (Statement) result;
                  return Proxy.newProxyInstance(
                      Statement.class.getClassLoader(),
                      new Class<?>[] {Statement.class},
                      (statementProxy, statementMethod, statementArgs) -> {
                        if (statementMethod.getName().startsWith("execute")
                            && statementArgs != null
                            && statementArgs.length > 0
                            && statementArgs[0] instanceof String sql) statements.add(sql);
                        try {
                          return statementMethod.invoke(delegate, statementArgs);
                        } catch (InvocationTargetException failure) {
                          throw failure.getCause();
                        }
                      });
                }
                return result;
              } catch (InvocationTargetException failure) {
                throw failure.getCause();
              }
            });
  }
}
