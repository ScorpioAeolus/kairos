package io.github.scorpioaeolus.kairos.starter;

import io.github.scorpioaeolus.kairos.common.Checks;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.bind.DefaultValue;

@ConfigurationProperties("kairos.client")
public record ClientProperties(
    @DefaultValue("false") boolean enabled,
    String centerUrl,
    String namespace,
    String application,
    String token,
    String executorToken,
    @DefaultValue("true") boolean executorEnabled,
    String advertisedAddress,
    @DefaultValue(".kairos/results") String outboxDirectory,
    @DefaultValue("16") int concurrency) {
  public ClientProperties(
      boolean enabled,
      String centerUrl,
      String namespace,
      String application,
      String token,
      boolean executorEnabled,
      String advertisedAddress,
      String outboxDirectory,
      int concurrency) {
    this(
        enabled,
        centerUrl,
        namespace,
        application,
        token,
        null,
        executorEnabled,
        advertisedAddress,
        outboxDirectory,
        concurrency);
  }

  public String executionSecret() {
    return executorToken == null || executorToken.isBlank() ? token : executorToken;
  }

  @org.springframework.boot.context.properties.bind.ConstructorBinding
  public ClientProperties {
    if (enabled) {
      Checks.text(centerUrl, "center-url", 512);
      Checks.text(namespace, "namespace", 64);
      Checks.text(application, "application", 64);
      Checks.text(token, "token", 256);
      Checks.require(token.length() >= 32, "token min 32 chars");
      if (executorToken != null && !executorToken.isBlank()) {
        Checks.text(executorToken, "executor-token", 256);
        Checks.require(executorToken.length() >= 32, "executor-token min 32 chars");
      }
      Checks.require(concurrency > 0, "concurrency positive");
      if (executorEnabled) Checks.text(advertisedAddress, "advertised-address", 512);
    }
  }
}
