package io.github.scorpioaeolus.kairos.server;

import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.bind.DefaultValue;

@ConfigurationProperties("kairos.recovery")
public record RecoveryProperties(
    @DefaultValue("100") int leaseBatch,
    @DefaultValue("100") int expiryBatch,
    @DefaultValue("100") long expiryBudgetMillis,
    @DefaultValue("1000") int overdueBatch,
    @DefaultValue("1000") int futureBatch,
    @DefaultValue("30000") long staleMillis,
    @DefaultValue("30000") long startupGraceMillis) {
  public RecoveryProperties {
    if (!validBatch(leaseBatch)
        || !validBatch(expiryBatch)
        || !validBatch(overdueBatch)
        || !validBatch(futureBatch)
        || expiryBudgetMillis < 1
        || expiryBudgetMillis > 30000
        || staleMillis < 1000
        || staleMillis > 3600000
        || startupGraceMillis < 0
        || startupGraceMillis > 3600000) {
      throw new IllegalArgumentException("Invalid recovery batch, budget or health window");
    }
  }

  private static boolean validBatch(int batch) {
    return batch >= 1 && batch <= 5000;
  }
}
