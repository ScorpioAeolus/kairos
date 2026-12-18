package io.github.scorpioaeolus.kairos.common;

public record CallbackKey(String name, int version) {
  public CallbackKey {
    Checks.text(name, "callback", 128);
    Checks.require(version > 0, "version positive");
  }
}
