package io.github.scorpioaeolus.kairos.starter;

import io.github.scorpioaeolus.kairos.client.*;
import java.nio.file.Path;
import java.util.List;
import org.springframework.boot.autoconfigure.*;
import org.springframework.boot.autoconfigure.condition.*;
import org.springframework.boot.context.event.ApplicationReadyEvent;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.*;
import org.springframework.context.annotation.*;

@AutoConfiguration
@ConditionalOnProperty(prefix = "kairos.client", name = "enabled", havingValue = "true")
@EnableConfigurationProperties({ClientProperties.class, ReporterProperties.class})
public class KairosAutoConfiguration {
  @Bean
  @ConditionalOnMissingBean
  KairosClient kairosClient(ClientProperties p, ReporterProperties reporter) {
    return new KairosClient(p.centerUrl(), p.token(), p.namespace(), p.application(),
        java.time.Duration.ofMillis(reporter.requestTimeout()));
  }

  @Configuration(proxyBeanMethods = false)
  @ConditionalOnWebApplication(type = ConditionalOnWebApplication.Type.SERVLET)
  @ConditionalOnProperty(
      prefix = "kairos.client",
      name = "executor-enabled",
      havingValue = "true",
      matchIfMissing = true)
  static class ExecutorConfiguration {
    @Bean(destroyMethod = "close")
    @ConditionalOnMissingBean
    ExecutorRuntime executorRuntime(
        KairosClient client, ClientProperties p, List<DelayTaskHandler> handlers,
        ReporterProperties reporter) {
      return new ExecutorRuntime(
          client,
          p.namespace(),
          p.application(),
          p.advertisedAddress(),
          handlers,
          Path.of(p.outboxDirectory()),
          p.concurrency(), reporter.settings());
    }

    @Bean
    ExecutorAuthFilter executorAuthFilter(ClientProperties p) {
      return new ExecutorAuthFilter(p);
    }

    @Bean
    ExecutorController executorController(ExecutorRuntime runtime, ClientProperties p) {
      return new ExecutorController(runtime, p);
    }

    @Bean
    ApplicationListener<ApplicationReadyEvent> startExecutor(ExecutorRuntime runtime) {
      return event -> runtime.start();
    }
  }
}
