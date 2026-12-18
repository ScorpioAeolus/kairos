package io.github.scorpioaeolus.kairos.common;

public record TaskQuery(
    String namespace,
    String application,
    String businessKey,
    String callback,
    TaskStatus status,
    Long from,
    Long to,
    long afterCreatedAt,
    int limit,
    String afterId) {
  public TaskQuery(
      String ns,
      String app,
      String biz,
      String cb,
      TaskStatus status,
      Long from,
      Long to,
      long after,
      int limit) {
    this(ns, app, biz, cb, status, from, to, after, limit, null);
  }

  public TaskQuery {
    Checks.text(namespace, "namespace", 64);
    Checks.text(application, "application", 64);
    Checks.require(limit > 0 && limit <= 20, "limit must be 1..20");
  }
}
