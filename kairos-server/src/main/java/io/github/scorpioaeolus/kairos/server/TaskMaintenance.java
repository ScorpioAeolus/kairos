package io.github.scorpioaeolus.kairos.server;

import io.github.scorpioaeolus.kairos.admin.AdminService;
import io.github.scorpioaeolus.kairos.core.JdbcTaskRepository;
import java.util.concurrent.*;
import org.slf4j.LoggerFactory;

/** Optional bounded maintenance; task transitions remain repository transactions. */
public final class TaskMaintenance implements AutoCloseable {
  private final JdbcTaskRepository repository;
  private final AdminService admin;
  private final MaintenanceProperties policy;
  private ScheduledExecutorService worker;

  public TaskMaintenance(
      JdbcTaskRepository repository, AdminService admin, MaintenanceProperties policy) {
    this.repository = repository;
    this.admin = admin;
    this.policy = policy;
  }

  public synchronized void start() {
    if (!policy.enabled() || worker != null) return;
    worker =
        Executors.newSingleThreadScheduledExecutor(
            r -> {
              Thread t = new Thread(r, "kairos-maintenance");
              t.setDaemon(true);
              return t;
            });
    worker.scheduleWithFixedDelay(
        () -> {
          try {
            runOnce(System.currentTimeMillis());
          } catch (Exception failure) {
            LoggerFactory.getLogger(getClass())
                .warn("Maintenance batch failed; next interval retries", failure);
          }
        },
        policy.intervalMillis(),
        policy.intervalMillis(),
        TimeUnit.MILLISECONDS);
  }

  void runOnce(long now) {
    if (!policy.enabled()) return;
    repository.archiveCompleted(
        now - TimeUnit.DAYS.toMillis(policy.archiveAfterDays()),
        policy.batchSize(),
        policy.budgetMillis());
    repository.purgeArchived(
        now - TimeUnit.DAYS.toMillis(policy.purgeAfterDays()),
        policy.batchSize(),
        policy.budgetMillis());
    admin.cleanupExpiredSessions(policy.batchSize());
  }

  public synchronized void close() {
    if (worker != null) worker.shutdownNow();
  }
}
