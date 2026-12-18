package io.github.scorpioaeolus.kairos.common;

public record Completion(AttemptSignal signal, TaskResult result, boolean lateEvidence) {
  public Completion(AttemptSignal signal, TaskResult result) {
    this(signal, result, false);
  }

  public Completion {
    Checks.require(signal != null && result != null, "signal and result required");
  }
}
