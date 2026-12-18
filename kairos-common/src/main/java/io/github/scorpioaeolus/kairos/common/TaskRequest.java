package io.github.scorpioaeolus.kairos.common;

public record TaskRequest(
    String namespace,
    String application,
    String callback,
    int handlerVersion,
    String businessKey,
    String idempotencyKey,
    Long scheduledAt,
    Long delayMillis,
    String payload,
    int payloadVersion,
    int maxAttempts,
    String taskType,
    TaskPolicy policy) {
  public TaskRequest(
      String ns,
      String app,
      String callback,
      int handlerVersion,
      String businessKey,
      String key,
      Long scheduledAt,
      Long delayMillis,
      String payload,
      int payloadVersion,
      int maxAttempts) {
    this(
        ns,
        app,
        callback,
        handlerVersion,
        businessKey,
        key,
        scheduledAt,
        delayMillis,
        payload,
        payloadVersion,
        maxAttempts,
        callback,
        TaskPolicy.defaults());
  }

  public TaskRequest {
    if (taskType == null) taskType = callback;
    if (policy == null) policy = TaskPolicy.defaults();
    Checks.text(taskType, "taskType", 128);
    Checks.text(namespace, "namespace", 64);
    Checks.text(application, "application", 64);
    Checks.text(callback, "callback", 128);
    Checks.text(businessKey, "businessKey", 128);
    Checks.text(idempotencyKey, "idempotencyKey", 128);
    Checks.require(
        (scheduledAt == null) != (delayMillis == null),
        "Exactly one of scheduledAt and delayMillis is required");
    Checks.require(scheduledAt == null || scheduledAt >= 0, "scheduledAt must be positive");
    Checks.require(
        delayMillis == null || (delayMillis >= 0 && delayMillis <= 315360000000L),
        "delayMillis outside supported range");
    Checks.require(handlerVersion > 0 && payloadVersion > 0, "Versions must be positive");
    Checks.require(maxAttempts > 0 && maxAttempts <= 100, "maxAttempts must be 1..100");
    Checks.require(
        payload != null
            && payload.getBytes(java.nio.charset.StandardCharsets.UTF_8).length <= 65536,
        "payload exceeds 64KiB");
  }
}
