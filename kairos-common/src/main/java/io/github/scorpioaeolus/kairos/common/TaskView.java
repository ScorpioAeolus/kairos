package io.github.scorpioaeolus.kairos.common;

public record TaskView(
    String id,
    TaskRequest request,
    long scheduledAt,
    long nextTriggerAt,
    TaskStatus status,
    long version,
    int attempts,
    String currentAttemptId,
    Long startedAt,
    Long finishedAt,
    long createdAt) {}
