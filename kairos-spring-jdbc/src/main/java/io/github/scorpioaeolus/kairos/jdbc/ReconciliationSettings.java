package io.github.scorpioaeolus.kairos.jdbc;

import io.github.scorpioaeolus.kairos.common.Checks;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.bind.DefaultValue;

@ConfigurationProperties("kairos.jdbc.reconciliation")
public record ReconciliationSettings(
    @DefaultValue("1000") long intervalMillis,
    @DefaultValue("60000") long graceMillis,
    @DefaultValue("3600000") long lookbackMillis,
    @DefaultValue("60000") long overlapMillis,
    @DefaultValue("25") int pageSize) {
  public ReconciliationSettings {
    Checks.require(intervalMillis >= 250 && intervalMillis <= 60000, "Invalid audit interval");
    Checks.require(graceMillis >= 0 && graceMillis <= 86400000, "Invalid audit grace");
    Checks.require(overlapMillis >= 1000 && overlapMillis <= lookbackMillis
        && lookbackMillis <= 2592000000L, "Invalid audit window");
    Checks.require(pageSize >= 1 && pageSize <= 100, "Invalid audit page size");
  }
}
