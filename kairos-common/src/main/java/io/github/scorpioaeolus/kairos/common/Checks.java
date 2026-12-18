package io.github.scorpioaeolus.kairos.common;

public final class Checks {
  private Checks() {}

  public static String text(String value, String field, int max) {
    if (value == null || value.isBlank() || value.length() > max)
      throw new IllegalArgumentException(field + " is required, max " + max);
    return value;
  }

  public static void require(boolean condition, String message) {
    if (!condition) throw new IllegalArgumentException(message);
  }
}
