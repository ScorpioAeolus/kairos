package io.github.scorpioaeolus.kairos.common;

public enum TaskStatus {
  WAITING,
  DISPATCHING,
  RUNNING,
  RETRY_WAIT,
  SUCCEEDED,
  FAILED,
  UNKNOWN,
  CANCELLED,
  EXPIRED;

  public boolean isTerminal() {
    return this == SUCCEEDED || this == FAILED || this == CANCELLED || this == EXPIRED;
  }
}
