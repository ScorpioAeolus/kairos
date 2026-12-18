package io.github.scorpioaeolus.kairos.common;

public record TaskPolicy(
    long executionTimeoutMillis,
    long maxProcessingMillis,
    Long lateDeadlineAt,
    LatePolicy latePolicy,
    long retryBaseMillis,
    long retryMaxMillis,
    UnknownPolicy unknownPolicy,
    int maxRecoveryAttempts) {
  public enum LatePolicy {
    RUN_ASAP,
    SKIP
  }

  public enum UnknownPolicy {
    MANUAL,
    VERIFY
  }

  public TaskPolicy {
    Checks.require(
        executionTimeoutMillis >= 1 && executionTimeoutMillis <= 86400000,
        "execution timeout must be 1ms..24h");
    Checks.require(
        maxProcessingMillis >= executionTimeoutMillis && maxProcessingMillis <= 315360000000L,
        "processing budget invalid");
    Checks.require(lateDeadlineAt == null || lateDeadlineAt >= 0, "late deadline invalid");
    Checks.require(
        retryBaseMillis >= 1 && retryMaxMillis >= retryBaseMillis && retryMaxMillis <= 86400000,
        "retry bounds invalid");
    Checks.require(
        latePolicy != null
            && unknownPolicy != null
            && maxRecoveryAttempts >= 0
            && maxRecoveryAttempts <= 20,
        "recovery policy invalid");
  }

  public static TaskPolicy defaults() {
    return new TaskPolicy(
        30000, 86400000, null, LatePolicy.RUN_ASAP, 200, 30000, UnknownPolicy.MANUAL, 3);
  }
}
