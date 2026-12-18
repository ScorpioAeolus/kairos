package io.github.scorpioaeolus.kairos.client;

import io.github.scorpioaeolus.kairos.common.Checks;

public record ReporterSettings(int concurrency, int batchSize, long batchBudget, int maxPendingResults,
    int failureThreshold, long cooldown, long minFreeBytes) {
  public ReporterSettings {
    Checks.require(concurrency >= 1 && concurrency <= 64, "reporter concurrency must be 1..64");
    Checks.require(batchSize >= 1 && batchSize <= 500, "reporter batch size must be 1..500");
    Checks.require(batchBudget >= 1 && batchBudget <= 60000, "invalid batch budget");
    Checks.require(maxPendingResults >= 2 && maxPendingResults <= 20000, "invalid pending limit");
    Checks.require(failureThreshold >= 1 && failureThreshold <= 100, "invalid failure threshold");
    Checks.require(cooldown >= 1 && cooldown <= 60000, "invalid cooldown");
    Checks.require(minFreeBytes >= 0, "invalid disk reserve");
  }

  public static ReporterSettings defaults() {
    return new ReporterSettings(16, 100, 3000, 20000, 5, 5000, 67108864);
  }
}
