package io.github.scorpioaeolus.kairos.core;

import static org.junit.jupiter.api.Assertions.*;

import io.github.scorpioaeolus.kairos.common.*;
import java.util.*;
import org.junit.jupiter.api.Test;
import org.springframework.jdbc.core.JdbcTemplate;

class HistoryPurgeTest extends DatabaseFixture {
  @Test
  void explicitPurgeDeletesHistoryButRetainsCompactIdempotency() {
    TaskRequest request = request("purged", 1);
    TaskView task = repo.submit(request);
    Execution execution = claim(task);
    repo.start(execution.signal(), 30000);
    repo.complete(new Completion(execution.signal(), TaskResult.success()));
    repo.receive(new Completion(execution.signal(), TaskResult.unknown("late evidence"), true));
    assertEquals(1, repo.archiveCompleted(repo.now() + 1, 10, 1000));
    assertEquals(1, repo.purgeArchived(repo.now() + 1, 10, 1000));
    JdbcTemplate jdbc = new JdbcTemplate(ds);
    for (String table :
        List.of(
            "kairos_task_archive",
            "kairos_attempt_archive",
            "kairos_event_archive",
            "kairos_attempt_evidence"))
      assertEquals(0, jdbc.queryForObject("SELECT COUNT(*) FROM " + table, Integer.class));
    assertEquals(1, jdbc.queryForObject("SELECT COUNT(*) FROM kairos_idempotency", Integer.class));
    assertTrue(repo.find("test", "orders", task.id()).isEmpty());
    assertTrue(repo.attemptStatus(execution.signal()).isEmpty());
    assertEquals(
        CompletionReceipt.REJECTED,
        repo.receive(new Completion(execution.signal(), TaskResult.success(), true)));
    TaskView duplicate = repo.submit(request);
    assertEquals(task.id(), duplicate.id());
    assertEquals(TaskStatus.SUCCEEDED, duplicate.status());
  }

  @Test
  void purgeProtectsLiveTasksAndUnknownHistoryAndTheirEvidence() {
    Execution execution = claim(due());
    repo.start(execution.signal(), 30000);
    repo.complete(new Completion(execution.signal(), TaskResult.unknown("unresolved")));
    repo.receive(new Completion(execution.signal(), TaskResult.success(), true));
    TaskView unknown = repo.find("test", "orders", execution.task().id()).orElseThrow();
    JdbcTemplate jdbc = new JdbcTemplate(ds);
    TaskView forgedTerminal =
        new TaskView(
            unknown.id(),
            unknown.request(),
            unknown.scheduledAt(),
            unknown.nextTriggerAt(),
            TaskStatus.SUCCEEDED,
            unknown.version(),
            unknown.attempts(),
            unknown.currentAttemptId(),
            unknown.startedAt(),
            repo.now(),
            unknown.createdAt());
    jdbc.update(
        "INSERT INTO kairos_task_archive(task_id,task_json,archived_at) VALUES(?,?,?)",
        unknown.id(),
        Json.write(forgedTerminal),
        1);
    assertEquals(0, repo.purgeArchived(repo.now() + 1, 10, 1000));
    assertEquals(
        1, jdbc.queryForObject("SELECT COUNT(*) FROM kairos_attempt_evidence", Integer.class));
    assertTrue(repo.attemptStatus(execution.signal()).isPresent());
    // A malformed historical UNKNOWN record also stays protected without a live row.
    jdbc.update(
        "UPDATE kairos_task_archive SET task_json=? WHERE task_id=?",
        Json.write(unknown),
        unknown.id());
    jdbc.update("DELETE FROM kairos_task WHERE id=?", unknown.id());
    assertEquals(0, repo.purgeArchived(repo.now() + 1, 10, 1000));
    assertEquals(
        1, jdbc.queryForObject("SELECT COUNT(*) FROM kairos_attempt_evidence", Integer.class));
  }

  @Test
  void purgeChunksOversizedAssociatedHistoryAndHonorsAge() {
    TaskView task = due();
    repo.cancel("test", "orders", task.id());
    repo.archiveCompleted(repo.now() + 1, 10, 1000);
    JdbcTemplate jdbc = new JdbcTemplate(ds);
    List<Object[]> rows = new ArrayList<>();
    for (int i = 0; i < 2500; i++)
      rows.add(new Object[] {UUID.randomUUID().toString(), task.id(), "{}", 1L});
    jdbc.batchUpdate(
        "INSERT INTO kairos_event_archive(id,task_id,evidence_json,created_at) VALUES(?,?,?,?)",
        rows);
    assertEquals(0, repo.purgeArchived(0, 10, 1000));
    assertEquals(
        2502, jdbc.queryForObject("SELECT COUNT(*) FROM kairos_event_archive", Integer.class));
    assertEquals(0, repo.purgeArchived(repo.now() + 1, 1, 1000));
    assertEquals(
        502, jdbc.queryForObject("SELECT COUNT(*) FROM kairos_event_archive", Integer.class));
    assertTrue(repo.find("test", "orders", task.id()).isPresent());
    assertEquals(1, repo.purgeArchived(repo.now() + 1, 1, 1000));
    assertTrue(repo.find("test", "orders", task.id()).isEmpty());
  }

  @Test
  void purgeBoundsAreExplicit() {
    assertThrows(IllegalArgumentException.class, () -> repo.purgeArchived(1, 0, 100));
    assertThrows(IllegalArgumentException.class, () -> repo.purgeArchived(1, 501, 100));
    assertThrows(IllegalArgumentException.class, () -> repo.purgeArchived(1, 1, 0));
    assertThrows(IllegalArgumentException.class, () -> repo.purgeArchived(1, 1, 30001));
  }
}
