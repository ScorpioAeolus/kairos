package io.github.scorpioaeolus.kairos.server;

import io.github.scorpioaeolus.kairos.client.*;
import io.github.scorpioaeolus.kairos.common.*;
import io.github.scorpioaeolus.kairos.core.*;
import io.micrometer.core.instrument.*;
import java.util.concurrent.TimeUnit;
import javax.sql.DataSource;
import org.springframework.boot.ApplicationRunner;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.*;

@Configuration
@EnableConfigurationProperties({
  ServerProperties.class,
  MaintenanceProperties.class,
  RecoveryProperties.class
})
public class ServerConfiguration {
  @Bean
  JdbcTaskRepository repository(
      DataSource ds,
      io.github.scorpioaeolus.kairos.admin.AdminService admin,
      ServerProperties properties,
      @org.springframework.beans.factory.annotation.Value("${kairos.server.sharding-enabled:false}")
          boolean shardingEnabled) {
    if (shardingEnabled && properties.scanMillis() > 2500)
      throw new IllegalArgumentException("Shard renewal requires scan-millis <= 2500");
    var repository = new JdbcTaskRepository(ds, shardingEnabled);
    repository.setGroupPolicyProvider((ns, app) -> policy(admin, properties, ns, app));
    return repository;
  }

  @Bean
  ScopeFilter scopeFilter(
      ServerProperties properties, io.github.scorpioaeolus.kairos.admin.AdminService admin) {
    return new ScopeFilter(properties, admin);
  }

  @Bean
  JdbcExecutorRegistry executors(DataSource ds, JdbcTaskRepository r, ServerProperties p) {
    return new JdbcExecutorRegistry(ds, r, p.executorTimeoutMillis());
  }

  @Bean
  DispatchTransport dispatchTransport(
      ServerProperties properties, io.github.scorpioaeolus.kairos.admin.AdminService admin) {
    JsonHttp http = new JsonHttp(java.time.Duration.ofSeconds(3));
    return new DispatchTransport() {
      public void send(ExecutorRegistration target, Execution execution) {
        sendAsync(target, execution).toCompletableFuture().join();
      }

      public java.util.concurrent.CompletionStage<DeliveryReply> sendAsync(
          ExecutorRegistration target, Execution execution) {
        var access = admin.groupById(GroupPolicy.id(target.namespace(), target.application()));
        java.util.List<String> secrets =
            admin.executionSecrets(target.namespace(), target.application());
        boolean allowed =
            access
                .map(
                    a ->
                        a.executorHosts().contains(java.net.URI.create(target.address()).getHost()))
                .orElse(false);
        if (secrets.isEmpty() && properties.legacyCredentialsEnabled())
          for (var credential : properties.applications())
            if (credential.namespace().equals(target.namespace())
                && credential.application().equals(target.application())
                && credential
                    .executorHosts()
                    .contains(java.net.URI.create(target.address()).getHost())) {
              secrets = java.util.List.of(credential.token());
              allowed = true;
              break;
            }
        if (!allowed || secrets.isEmpty())
          return java.util.concurrent.CompletableFuture.failedFuture(
              new IllegalArgumentException("Executor scope/host/secret unavailable"));
        return request(target, execution, secrets, 0);
      }

      private java.util.concurrent.CompletableFuture<DeliveryReply> request(
          ExecutorRegistration target,
          Execution execution,
          java.util.List<String> secrets,
          int index) {
        return http.callAsync(
                target.address(),
                "/kairos/executor/execute",
                secrets.get(index),
                "POST",
                execution,
                DeliveryReply.class)
            .handle(
                (reply, error) -> {
                  if (error == null)
                    return java.util.concurrent.CompletableFuture.completedFuture(reply);
                  Throwable cause = error;
                  while (cause instanceof java.util.concurrent.CompletionException
                      && cause.getCause() != null) cause = cause.getCause();
                  if (cause instanceof KairosHttpException failure
                      && failure.status() == 401
                      && index + 1 < secrets.size())
                    return request(target, execution, secrets, index + 1);
                  return java.util.concurrent.CompletableFuture.<DeliveryReply>failedFuture(cause);
                })
            .thenCompose(java.util.function.Function.identity());
      }
    };
  }

  private GroupPolicy policy(
      io.github.scorpioaeolus.kairos.admin.AdminService admin,
      ServerProperties properties,
      String ns,
      String app) {
    var configured = admin.configuredPolicy(ns, app);
    if (configured.isPresent()) return configured.get();
    if (properties.legacyCredentialsEnabled()
        && properties.applications().stream()
            .anyMatch(c -> c.namespace().equals(ns) && c.application().equals(app)))
      return GroupPolicy.defaults();
    return new GroupPolicy(false, false, 64, 1, 16);
  }

  @Bean(destroyMethod = "close")
  TaskScheduler scheduler(
      JdbcTaskRepository repo,
      JdbcExecutorRegistry directory,
      DispatchTransport transport,
      ServerProperties p,
      MeterRegistry metrics,
      io.github.scorpioaeolus.kairos.admin.AdminService admin,
      RecoveryProperties recovery) {
    TaskScheduler scheduler =
        new TaskScheduler(
            repo,
            directory,
            transport,
            p.tickMillis(),
            p.wheelCapacity(),
            p.dispatchConcurrency(),
            p.dispatchQueueCapacity());
    scheduler.setPreloadMillis(p.preloadWindowMillis());
    scheduler.configureRecovery(
        recovery.leaseBatch(),
        recovery.expiryBatch(),
        recovery.expiryBudgetMillis(),
        recovery.overdueBatch(),
        recovery.futureBatch());
    scheduler.setGroupPolicyProvider((ns, app) -> policy(admin, p, ns, app));
    Gauge.builder("kairos.scan.unreadable.tasks", repo, r -> r.hasUnreadableTasks() ? 1 : 0)
        .description("Presence of unreadable tasks in expiry or lease recovery scans")
        .register(metrics);
    Gauge.builder("kairos.shards.owned", repo, JdbcTaskRepository::ownedShards).register(metrics);
    Gauge.builder("kairos.shards.rejected", repo, JdbcTaskRepository::shardRejections)
        .register(metrics);
    Gauge.builder("kairos.wheel.pending", scheduler, TaskScheduler::pendingCount).register(metrics);
    Gauge.builder("kairos.dispatch.failures", scheduler, TaskScheduler::dispatchFailures)
        .register(metrics);
    Gauge.builder("kairos.dispatch.saturated", scheduler, TaskScheduler::saturatedCount)
        .register(metrics);
    Gauge.builder("kairos.scan.last.success.epoch.millis", scheduler, TaskScheduler::lastScan)
        .register(metrics);
    Timer dispatch =
        Timer.builder("kairos.dispatch.lateness").publishPercentileHistogram().register(metrics);
    scheduler.recordLateness(ms -> dispatch.record(ms, TimeUnit.MILLISECONDS));
    Timer start =
        Timer.builder("kairos.execution.start.lateness")
            .publishPercentileHistogram()
            .register(metrics);
    repo.recordStart(ms -> start.record(ms, TimeUnit.MILLISECONDS));
    for (TaskStatus status : TaskStatus.values())
      Gauge.builder("kairos.tasks", repo, r -> r.count(status))
          .tag("status", status.name())
          .register(metrics);
    Gauge.builder("kairos.tasks.oldest.overdue.millis", repo, JdbcTaskRepository::overdueMillis)
        .register(metrics);
    return scheduler;
  }

  @Bean
  SchedulerHealthIndicator kairosSchedulerHealthIndicator(
      TaskScheduler scheduler, RecoveryProperties recovery) {
    return new SchedulerHealthIndicator(scheduler, recovery);
  }

  @Bean(destroyMethod = "close")
  TaskMaintenance maintenance(
      JdbcTaskRepository repository,
      io.github.scorpioaeolus.kairos.admin.AdminService admin,
      MaintenanceProperties policy) {
    return new TaskMaintenance(repository, admin, policy);
  }

  @Bean
  ApplicationRunner startMaintenance(TaskMaintenance maintenance) {
    return args -> maintenance.start();
  }

  @Bean
  ApplicationRunner startScheduler(TaskScheduler scheduler, ServerProperties p) {
    return args -> scheduler.start(p.scanMillis());
  }
}
