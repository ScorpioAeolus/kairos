package io.github.scorpioaeolus.kairos.server;

import io.github.scorpioaeolus.kairos.core.TaskScheduler;
import org.springframework.boot.actuate.health.Health;
import org.springframework.boot.actuate.health.HealthIndicator;

/** Scheduler readiness is independent from the JVM/process liveness probe. */
public final class SchedulerHealthIndicator implements HealthIndicator {
  private final TaskScheduler scheduler;
  private final RecoveryProperties properties;

  public SchedulerHealthIndicator(TaskScheduler scheduler, RecoveryProperties properties) {
    this.scheduler = scheduler;
    this.properties = properties;
  }

  @Override
  public Health health() {
    TaskScheduler.HealthSnapshot snapshot =
        scheduler.health(properties.staleMillis(), properties.startupGraceMillis());
    Health.Builder result = snapshot.ready() ? Health.up() : Health.outOfService();
    return result
        .withDetail("reason", snapshot.reason())
        .withDetail("lastSuccess", snapshot.lastSuccess())
        .withDetail("lastAttempt", snapshot.lastAttempt())
        .build();
  }
}
