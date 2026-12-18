package io.github.scorpioaeolus.kairos.starter;

import static org.assertj.core.api.Assertions.assertThat;

import io.github.scorpioaeolus.kairos.client.*;
import org.junit.jupiter.api.Test;
import org.springframework.boot.autoconfigure.AutoConfigurations;
import org.springframework.boot.test.context.runner.WebApplicationContextRunner;

class AutoConfigurationTest {
  final WebApplicationContextRunner runner =
      new WebApplicationContextRunner()
          .withConfiguration(AutoConfigurations.of(KairosAutoConfiguration.class));

  @Test
  void disabledDoesNotStartExecutorOrRequireCredentials() {
    runner.run(c -> assertThat(c).doesNotHaveBean(KairosClient.class));
  }

  @Test
  void submissionOnlyDoesNotRequireHandlersOrDataSource() {
    runner
        .withPropertyValues(
            "kairos.client.enabled=true",
            "kairos.client.center-url=http://localhost:8090",
            "kairos.client.namespace=test",
            "kairos.client.application=orders",
            "kairos.client.token=test-token-at-least-thirty-two-characters",
            "kairos.client.executor-enabled=false")
        .run(
            c -> {
              assertThat(c).hasSingleBean(KairosClient.class);
              assertThat(c).doesNotHaveBean(ExecutorRuntime.class);
            });
  }

  @Test
  void invalidReporterConcurrencyCannotDisableProgress() {
    runner.withPropertyValues(
            "kairos.client.enabled=true",
            "kairos.client.center-url=http://localhost:8090",
            "kairos.client.namespace=test",
            "kairos.client.application=orders",
            "kairos.client.token=test-token-at-least-thirty-two-characters",
            "kairos.client.executor-enabled=false",
            "kairos.executor.reporter.concurrency=0")
        .run(c -> assertThat(c).hasFailed());
  }

  @Test
  void missingConfigurationFailsBeforeStartup() {
    runner.withPropertyValues("kairos.client.enabled=true").run(c -> assertThat(c).hasFailed());
  }

  @org.junit.jupiter.api.Test
  void dedicatedExecutorSecretFallsBackOnlyWhenAbsent() {
    String app = "a".repeat(32), executor = "b".repeat(32);
    ClientProperties p =
        new ClientProperties(false, null, null, null, app, executor, false, null, "results", 1);
    org.junit.jupiter.api.Assertions.assertEquals(executor, p.executionSecret());
    ClientProperties old =
        new ClientProperties(false, null, null, null, app, false, null, "results", 1);
    org.junit.jupiter.api.Assertions.assertEquals(app, old.executionSecret());
  }
}
