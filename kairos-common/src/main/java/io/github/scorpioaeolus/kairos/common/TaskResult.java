package io.github.scorpioaeolus.kairos.common;

public record TaskResult(Outcome outcome, long retryDelayMillis, String message) {
  public enum Outcome {
    SUCCESS,
    RETRY,
    FAILURE,
    UNKNOWN,
    EXPIRED
  }

  public TaskResult {
    Checks.require(outcome != null, "outcome required");
    Checks.require(
        retryDelayMillis >= 0 && retryDelayMillis <= 315360000000L, "retry delay out of range");
    Checks.require(message != null && message.length() <= 2000, "message max 2000 chars");
  }

  public static TaskResult success() {
    return new TaskResult(Outcome.SUCCESS, 0, "");
  }

  public static TaskResult retryAfter(long millis, String reason) {
    return new TaskResult(Outcome.RETRY, millis, reason);
  }

  public static TaskResult failure(String reason) {
    return new TaskResult(Outcome.FAILURE, 0, reason);
  }

  /** Reserved for executor pre-entry rejection; a Handler cannot certify that it never ran. */
  public static TaskResult expired(String reason) {
    return new TaskResult(Outcome.EXPIRED, 0, reason);
  }

  public static TaskResult unknown(String reason) {
    return new TaskResult(Outcome.UNKNOWN, 0, reason);
  }
}
