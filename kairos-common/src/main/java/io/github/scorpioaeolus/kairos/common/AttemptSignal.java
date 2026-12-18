package io.github.scorpioaeolus.kairos.common;

public record AttemptSignal(String attemptId, String token, String instanceId) {
  public AttemptSignal {
    Checks.text(attemptId, "attemptId", 64);
    Checks.text(token, "token", 64);
    Checks.text(instanceId, "instanceId", 64);
  }
}
