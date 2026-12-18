package io.github.scorpioaeolus.kairos.common;

public record GroupPolicy(
    boolean accepting, boolean dispatching, int maxInFlight, int weight, int maxPerExecutor) {
  public GroupPolicy {
    Checks.require(
        maxInFlight > 0
            && maxInFlight <= 10000
            && weight > 0
            && weight <= 100
            && maxPerExecutor > 0
            && maxPerExecutor <= 1024,
        "Invalid group limits");
  }

  public static GroupPolicy defaults() {
    return new GroupPolicy(true, true, 64, 1, 16);
  }

  public static String id(String ns, String app) {
    return java.util
        .UUID
        .nameUUIDFromBytes((ns + "\0" + app).getBytes(java.nio.charset.StandardCharsets.UTF_8))
        .toString();
  }
}
