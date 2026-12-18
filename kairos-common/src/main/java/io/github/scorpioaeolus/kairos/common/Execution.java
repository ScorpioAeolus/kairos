package io.github.scorpioaeolus.kairos.common;

public record Execution(
    String attemptId, String token, String instanceId, TaskView task, boolean recovery) {
  public Execution(String attemptId, String token, String instanceId, TaskView task) {
    this(attemptId, token, instanceId, task, false);
  }

  public AttemptSignal signal() {
    return new AttemptSignal(attemptId, token, instanceId);
  }
}
