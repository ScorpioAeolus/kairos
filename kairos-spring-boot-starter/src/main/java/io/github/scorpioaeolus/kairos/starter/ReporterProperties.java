package io.github.scorpioaeolus.kairos.starter;

import io.github.scorpioaeolus.kairos.client.ReporterSettings;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.bind.DefaultValue;

@ConfigurationProperties("kairos.executor.reporter")
public record ReporterProperties(
    @DefaultValue("16") int concurrency,
    @DefaultValue("100") int batchSize,
    @DefaultValue("3000") long batchBudget,
    @DefaultValue("20000") int maxPendingResults,
    @DefaultValue("5") int failureThreshold,
    @DefaultValue("5000") long cooldown,
    @DefaultValue("67108864") long minFreeBytes,
    @DefaultValue("2000") long requestTimeout) {
  public ReporterProperties {
    new ReporterSettings(concurrency, batchSize, batchBudget, maxPendingResults,
        failureThreshold, cooldown, minFreeBytes);
    if (requestTimeout < 1 || requestTimeout > 60000)
      throw new IllegalArgumentException("invalid result request timeout");
  }

  ReporterSettings settings() {
    return new ReporterSettings(concurrency, batchSize, batchBudget, maxPendingResults,
        failureThreshold, cooldown, minFreeBytes);
  }
}
