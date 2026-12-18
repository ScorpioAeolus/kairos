package io.github.scorpioaeolus.kairos.common;

public record DeliveryReply(Status status) {
  public enum Status {
    ACCEPTED,
    DUPLICATE,
    BUSY,
    REJECTED
  }
}
