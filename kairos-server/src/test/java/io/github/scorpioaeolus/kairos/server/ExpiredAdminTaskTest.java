package io.github.scorpioaeolus.kairos.server;

import static org.junit.jupiter.api.Assertions.*;

import io.github.scorpioaeolus.kairos.admin.*;
import io.github.scorpioaeolus.kairos.common.*;
import io.github.scorpioaeolus.kairos.core.*;
import java.util.*;
import org.junit.jupiter.api.*;
import org.springframework.core.io.FileSystemResource;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import org.springframework.jdbc.datasource.init.ResourceDatabasePopulator;
import org.springframework.mock.web.MockHttpServletRequest;

class ExpiredAdminTaskTest {
  DriverManagerDataSource ds;
  JdbcTaskRepository repo;
  TaskScheduler scheduler;
  AdminTaskController controller;
  AdminPrincipal principal = new AdminPrincipal("owner", "owner", true, Set.of(), Set.of());

  @BeforeEach
  void setup() {
    ds =
        new DriverManagerDataSource(
            "jdbc:h2:mem:" + UUID.randomUUID() + ";MODE=MySQL;DB_CLOSE_DELAY=-1", "sa", "");
    new ResourceDatabasePopulator(new FileSystemResource("../scripts/mysql/schema.sql"))
        .execute(ds);
    repo = new JdbcTaskRepository(ds);
    var admin = new AdminService(ds, Base64.getEncoder().encodeToString(new byte[32]));
    var request = new MockHttpServletRequest();
    request.setAttribute("kairos.admin", principal);
    new AdminController(admin, false).group(Map.of("namespace", "n", "application", "a"), request);
    scheduler =
        new TaskScheduler(repo, ref -> Optional.empty(), (target, execution) -> {}, 50, 100, 1, 10);
    controller =
        new AdminTaskController(
            admin, repo, scheduler, new JdbcExecutorRegistry(ds, repo, 15000), ds);
  }

  @AfterEach
  void close() {
    scheduler.close();
  }

  TaskView expired() {
    long now = repo.now();
    var p =
        new TaskPolicy(
            30000,
            86400000,
            now - 500,
            TaskPolicy.LatePolicy.SKIP,
            200,
            30000,
            TaskPolicy.UnknownPolicy.MANUAL,
            3);
    var task =
        repo.submit(
            new TaskRequest(
                "n",
                "a",
                "h",
                1,
                "b",
                UUID.randomUUID().toString(),
                now - 1000,
                null,
                "{}",
                1,
                3,
                "h",
                p));
    new JdbcTemplate(ds)
        .update("UPDATE kairos_task SET status='EXPIRED',finished_at=? WHERE id=?", now, task.id());
    new JdbcTemplate(ds).update("DELETE FROM kairos_schedule WHERE task_id=?", task.id());
    return task;
  }

  @Test
  void expiredHistoryCreatesNewTaskWithRenewedDeadlineAndAudit() {
    var old = expired();
    long cutoff = repo.now() + 60000;
    var next =
        controller.rerun(
            principal,
            old.id(),
            Map.of("reason", "renewed business approval", "lateDeadlineAt", cutoff));
    assertNotEquals(old.id(), next.id());
    assertNotEquals(old.request().idempotencyKey(), next.request().idempotencyKey());
    assertEquals(cutoff, next.request().policy().lateDeadlineAt());
    assertEquals(TaskStatus.EXPIRED, repo.find("n", "a", old.id()).orElseThrow().status());
    assertEquals(
        1,
        new JdbcTemplate(ds)
            .queryForObject(
                "SELECT COUNT(*) FROM kairos_admin_audit WHERE action='task:rerun'",
                Integer.class));
  }

  @Test
  void rerunRequiresExplicitFutureBusinessDeadline() {
    var old = expired();
    assertThrows(
        IllegalArgumentException.class,
        () -> controller.rerun(principal, old.id(), Map.of("reason", "test")));
    assertThrows(
        IllegalArgumentException.class,
        () ->
            controller.rerun(
                principal, old.id(), Map.of("reason", "test", "lateDeadlineAt", repo.now() - 1)));
  }

  @Test
  void overviewAggregatesOnlyAuthorizedScopeIncludingExpired() {
    expired();
    long now = repo.now();
    repo.submit(new TaskRequest("n", "other", "h", 1, "other", "other-key", now, null, "{}", 1, 3));
    var reader =
        new AdminPrincipal(
            "reader", "reader", false, Set.of("task:read"), Set.of(GroupPolicy.id("n", "a")));
    var result = (Map<?, ?>) controller.overview(reader, null);
    var counts = (Map<?, ?>) result.get("counts");
    assertEquals(1L, counts.get("EXPIRED"));
    assertFalse(counts.containsKey("WAITING"));
    assertEquals(0L, result.get("oldestOverdueMillis"));
  }
}
