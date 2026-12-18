package io.github.scorpioaeolus.kairos.server;

import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.bind.DefaultValue;

@ConfigurationProperties("kairos.maintenance")
public record MaintenanceProperties(
    @DefaultValue("false") boolean enabled,
    @DefaultValue("7") int archiveAfterDays,
    @DefaultValue("90") int purgeAfterDays,
    @DefaultValue("100") int batchSize,
    @DefaultValue("2000") long budgetMillis,
    @DefaultValue("60000") long intervalMillis) {
  public MaintenanceProperties {
    if (archiveAfterDays < 1
        || purgeAfterDays <= archiveAfterDays
        || batchSize < 1
        || batchSize > 500
        || budgetMillis < 1
        || budgetMillis > 30000
        || intervalMillis < 1000)
      throw new IllegalArgumentException("Invalid maintenance retention/batch/budget");
  }
}
