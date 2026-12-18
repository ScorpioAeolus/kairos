package io.github.scorpioaeolus.kairos.client;

public final class KairosHttpException extends RuntimeException {
  private final int status;

  public KairosHttpException(int status, String message) {
    super(message);
    this.status = status;
  }

  public int status() {
    return status;
  }
}
