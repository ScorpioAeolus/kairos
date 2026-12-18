package io.github.scorpioaeolus.kairos.common;

/** Shared timing semantics; the center authorizes with database time. */
public final class TaskTiming {
  private TaskTiming() {}

  public static long processingDeadline(TaskView task) {
    long base = Math.max(task.createdAt(), task.scheduledAt());
    long budget = task.request().policy().maxProcessingMillis();
    return base > Long.MAX_VALUE - budget ? Long.MAX_VALUE : base + budget;
  }

  public static long startDeadline(TaskView task, boolean recovery) {
    long deadline = processingDeadline(task);
    TaskPolicy policy = task.request().policy();
    if (!recovery
        && policy.latePolicy() == TaskPolicy.LatePolicy.SKIP
        && policy.lateDeadlineAt() != null) {
      deadline = Math.min(deadline, policy.lateDeadlineAt());
    }
    return deadline;
  }

  public static boolean expiredBeforeStart(TaskView task, long now, boolean recovery) {
    return now >= startDeadline(task, recovery);
  }

  /** Validate new submissions, without making legacy persisted requests unreadable. */
  public static void validateSubmission(TaskRequest request, long scheduledAt) {
    TaskPolicy policy = request.policy();
    if (policy.latePolicy() == TaskPolicy.LatePolicy.SKIP) {
      Checks.require(policy.lateDeadlineAt() != null, "SKIP requires lateDeadlineAt");
      Checks.require(policy.lateDeadlineAt() >= scheduledAt, "lateDeadlineAt precedes scheduledAt");
    }
  }
}
