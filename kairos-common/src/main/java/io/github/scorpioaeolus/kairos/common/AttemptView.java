package io.github.scorpioaeolus.kairos.common;

public record AttemptView(
    String attemptId,
    String taskId,
    String instanceId,
    String state,
    boolean leaseValid,
    long leaseUntil,
    Long executionDeadlineAt,
    TaskResult result,
    long serverTime) {
  /** Legacy gateways omit a clock sample and retain legacy wall-clock semantics. */
  public AttemptView(
      String attemptId,
      String taskId,
      String instanceId,
      String state,
      boolean leaseValid,
      long leaseUntil,
      Long executionDeadlineAt,
      TaskResult result) {
    this(
        attemptId,
        taskId,
        instanceId,
        state,
        leaseValid,
        leaseUntil,
        executionDeadlineAt,
        result,
        0);
  }
}
