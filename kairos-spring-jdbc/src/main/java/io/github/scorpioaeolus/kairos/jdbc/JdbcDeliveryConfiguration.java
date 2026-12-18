package io.github.scorpioaeolus.kairos.jdbc;

import io.github.scorpioaeolus.kairos.client.KairosClient;
import javax.sql.DataSource;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.autoconfigure.condition.*;
import org.springframework.context.annotation.Bean;

@org.springframework.context.annotation.Import(ReconciliationMetrics.class)
@AutoConfiguration(afterName = {
    "org.springframework.boot.actuate.autoconfigure.metrics.CompositeMeterRegistryAutoConfiguration",
    "org.springframework.boot.actuate.autoconfigure.metrics.export.simple.SimpleMetricsExportAutoConfiguration",
    "io.github.scorpioaeolus.kairos.starter.KairosAutoConfiguration",
    "org.springframework.boot.autoconfigure.jdbc.DataSourceAutoConfiguration"})
@ConditionalOnProperty(prefix = "kairos.jdbc", name = "enabled", havingValue = "true")
public class JdbcDeliveryConfiguration {
  @Bean
  @ConditionalOnMissingBean
  KairosTemplate kairosTemplate(DataSource ds, @Value("${kairos.client.namespace}") String ns,
      @Value("${kairos.client.application}") String app) {
    return new KairosTemplate(ds, ns, app);
  }

  @Bean
  @ConditionalOnMissingBean
  @ConditionalOnProperty(prefix = "kairos.jdbc", name = "receipts-enabled", havingValue = "true",
      matchIfMissing = true)
  ExecutionReceipts executionReceipts(DataSource ds, @Value("${kairos.client.namespace}") String ns,
      @Value("${kairos.client.application}") String app) {
    return new ExecutionReceipts(ds, ns, app);
  }

  @Bean
  @ConditionalOnMissingBean
  @ConditionalOnProperty(prefix = "kairos.jdbc", name = "receipts-enabled", havingValue = "true",
      matchIfMissing = true)
  DeliveryReconciler deliveryReconciler(KairosTemplate template, KairosClient client) {
    return new DeliveryReconciler(template, client::find);
  }

  @org.springframework.context.annotation.Configuration(proxyBeanMethods = false)
  @org.springframework.boot.context.properties.EnableConfigurationProperties(ReconciliationSettings.class)
  @ConditionalOnProperty(prefix = "kairos.jdbc.reconciliation", name = "enabled", havingValue = "true")
  static class AutomaticReconciliation {
    @Bean(initMethod = "start", destroyMethod = "close")
    @ConditionalOnMissingBean
    @ConditionalOnProperty(prefix = "kairos.jdbc.reconciliation", name = "export-enabled", havingValue = "true")
    AuditExporter auditExporter(KairosTemplate template, KairosClient client) {
      return new AuditExporter(template, client::reportAudit);
    }

    @Bean(initMethod = "start", destroyMethod = "close")
    @ConditionalOnMissingBean
    ReconciliationWorker reconciliationWorker(DeliveryReconciler reconciler,
        ReconciliationSettings settings,
        org.springframework.beans.factory.ObjectProvider<ReconciliationWorker.Observer> observer) {
      return new ReconciliationWorker(reconciler, settings, observer.getIfAvailable());
    }
  }

  @Bean(initMethod = "start", destroyMethod = "close")
  @ConditionalOnMissingBean
  OutboxRelay outboxRelay(KairosTemplate template, KairosClient client) {
    return new OutboxRelay(template, client::submit);
  }
}
