package io.github.scorpioaeolus.kairos.common;

import static org.junit.jupiter.api.Assertions.*;

import org.junit.jupiter.api.Test;

class TaskTimingTest {
  private TaskView task(TaskPolicy.LatePolicy late, Long cutoff) {
    var p = new TaskPolicy(10, 1000, cutoff, late, 1, 100, TaskPolicy.UnknownPolicy.MANUAL, 3);
    var r = new TaskRequest("n", "a", "h", 1, "b", "k", 100L, null, "{}", 1, 3, "h", p);
    return new TaskView("id", r, 100, 100, TaskStatus.WAITING, 0, 0, null, null, null, 50);
  }

  @Test
  void exactStartBoundaryAndRecoveryExemption() {
    var t = task(TaskPolicy.LatePolicy.SKIP, 200L);
    assertFalse(TaskTiming.expiredBeforeStart(t, 199, false));
    assertTrue(TaskTiming.expiredBeforeStart(t, 200, false));
    assertFalse(TaskTiming.expiredBeforeStart(t, 200, true));
    assertTrue(TaskTiming.expiredBeforeStart(t, 1100, true));
  }

  @Test
  void runAsapIgnoresBusinessCutoffButNotBudget() {
    var t = task(TaskPolicy.LatePolicy.RUN_ASAP, 200L);
    assertEquals(1100, TaskTiming.startDeadline(t, false));
    assertFalse(TaskTiming.expiredBeforeStart(t, 500, false));
    assertTrue(TaskTiming.expiredBeforeStart(t, 1100, false));
  }

  @Test
  void processingDeadlineUsesLaterOfCreationAndScheduleAndSaturates() {
    var t = task(TaskPolicy.LatePolicy.RUN_ASAP, null);
    assertEquals(1100, TaskTiming.processingDeadline(t));
    var later =
        new TaskView("id", t.request(), 100, 100, TaskStatus.WAITING, 0, 0, null, null, null, 500);
    assertEquals(1500, TaskTiming.processingDeadline(later));
    var huge =
        new TaskView(
            "id",
            t.request(),
            Long.MAX_VALUE - 1,
            100,
            TaskStatus.WAITING,
            0,
            0,
            null,
            null,
            null,
            50);
    assertEquals(Long.MAX_VALUE, TaskTiming.processingDeadline(huge));
  }

  @Test
  void legacyMissingCutoffCanBeReadButNewSubmissionIsRejected() {
    var legacy = task(TaskPolicy.LatePolicy.SKIP, null);
    assertEquals(1100, TaskTiming.startDeadline(legacy, false));
    assertThrows(
        IllegalArgumentException.class, () -> TaskTiming.validateSubmission(legacy.request(), 100));
    assertThrows(
        IllegalArgumentException.class,
        () -> TaskTiming.validateSubmission(task(TaskPolicy.LatePolicy.SKIP, 99L).request(), 100));
    assertDoesNotThrow(
        () -> TaskTiming.validateSubmission(task(TaskPolicy.LatePolicy.SKIP, 100L).request(), 100));
  }

  @Test
  void expiredIsTerminalAndHasDistinctResult() {
    assertTrue(TaskStatus.EXPIRED.isTerminal());
    assertFalse(TaskStatus.UNKNOWN.isTerminal());
    assertEquals(TaskResult.Outcome.EXPIRED, TaskResult.expired("not entered").outcome());
  }
}
