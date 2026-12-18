package io.github.scorpioaeolus.kairos.jdbc;

import io.micrometer.core.instrument.*;
import java.util.concurrent.atomic.AtomicLong;
import org.springframework.boot.autoconfigure.condition.*;
import org.springframework.context.annotation.*;

@Configuration(proxyBeanMethods = false)
@ConditionalOnClass(name = "io.micrometer.core.instrument.MeterRegistry")
@ConditionalOnBean(MeterRegistry.class)
@ConditionalOnProperty(prefix = "kairos.jdbc.reconciliation", name = "enabled", havingValue = "true")
class ReconciliationMetrics {
  @Bean
  ReconciliationWorker.Observer reconciliationObserver(MeterRegistry registry) {
    return new Metrics(registry);
  }

  private static final class Metrics implements ReconciliationWorker.Observer {
    private final Counter committed, opened, resolved, stale, errors, unavailable;
    private final AtomicLong lastCommit = new AtomicLong();

    Metrics(MeterRegistry registry) {
      committed = registry.counter("kairos.audit.pages.committed");
      opened = registry.counter("kairos.audit.issues.opened");
      resolved = registry.counter("kairos.audit.issues.resolved");
      stale = registry.counter("kairos.audit.pages.stale");
      errors = registry.counter("kairos.audit.poll.errors");
      unavailable = registry.counter("kairos.audit.center.unavailable");
      registry.gauge("kairos.audit.last.commit.millis", lastCommit);
    }

    @Override
    public void report(ReconciliationStore.Result result, boolean down) {
      if (!result.committed()) {
        stale.increment();
        return;
      }
      committed.increment();
      opened.increment(result.opened());
      resolved.increment(result.resolved());
      if (down) unavailable.increment();
      lastCommit.set(System.currentTimeMillis());
    }

    @Override
    public void error() {
      errors.increment();
    }
  }
}
