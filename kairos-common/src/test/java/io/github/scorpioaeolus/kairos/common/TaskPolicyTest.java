package io.github.scorpioaeolus.kairos.common;

import static org.junit.jupiter.api.Assertions.*;

import org.junit.jupiter.api.Test;

class TaskPolicyTest {
  @Test
  void invalidExecutionAndRetryBoundsAreRejected() {
    assertThrows(
        IllegalArgumentException.class,
        () ->
            new TaskPolicy(
                0,
                1000,
                null,
                TaskPolicy.LatePolicy.RUN_ASAP,
                100,
                1000,
                TaskPolicy.UnknownPolicy.MANUAL,
                3));
    assertThrows(
        IllegalArgumentException.class,
        () ->
            new TaskPolicy(
                1000,
                1000,
                null,
                TaskPolicy.LatePolicy.RUN_ASAP,
                1000,
                100,
                TaskPolicy.UnknownPolicy.MANUAL,
                3));
  }

  @Test
  void legacyRequestGetsBoundedPolicyAndCallbackType() {
    var r = new TaskRequest("test", "orders", "close", 1, "order", "key", 1L, null, "{}", 1, 3);
    assertEquals("close", r.taskType());
    assertTrue(r.policy().executionTimeoutMillis() > 0);
  }
}
