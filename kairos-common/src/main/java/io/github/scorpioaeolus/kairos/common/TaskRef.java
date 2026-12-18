package io.github.scorpioaeolus.kairos.common;

public record TaskRef(
    String id,
    long version,
    long triggerAt,
    String namespace,
    String application,
    String callback,
    int handlerVersion,
    boolean recovery,
    long shardEpoch) {
  public TaskRef(String id, long version, long triggerAt, String ns, String app, String cb,
      int hv, boolean recovery) {
    this(id, version, triggerAt, ns, app, cb, hv, recovery, 0);
  }

  public TaskRef(
      String id, long version, long triggerAt, String ns, String app, String cb, int hv) {
    this(id, version, triggerAt, ns, app, cb, hv, false);
  }
}
