package io.github.scorpioaeolus.kairos.samples;

import io.github.scorpioaeolus.kairos.client.KairosClient;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

@Component
public final class OrderOutboxRelay {
  private final OrderBook orders;
  private final KairosClient client;

  public OrderOutboxRelay(OrderBook orders, KairosClient client) {
    this.orders = orders;
    this.client = client;
  }

  @Scheduled(fixedDelayString = "${sample.outbox-interval-millis:1000}")
  public void flush() {
    for (var event : orders.pending()) {
      try {
        client.submit(event);
        orders.acknowledge(event);
      } catch (RuntimeException unavailable) {
        org.slf4j.LoggerFactory.getLogger(getClass())
            .warn("Order outbox submission retained for retry: {}", event.idempotencyKey());
      }
    }
  }
}
