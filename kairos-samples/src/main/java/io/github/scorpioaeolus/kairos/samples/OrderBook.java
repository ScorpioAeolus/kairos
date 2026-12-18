package io.github.scorpioaeolus.kairos.samples;

import io.github.scorpioaeolus.kairos.common.*;
import java.util.*;
import org.springframework.stereotype.Component;

/** In-memory teaching example. The monitor models one transaction, not durable storage. */
@Component
public final class OrderBook {
  public enum Status {
    UNPAID,
    PAID,
    CLOSED
  }

  public record Order(String id, long createdAt, long expiresAt, long version, Status status) {}

  public record TimeoutCommand(String orderId, long expectedVersion) {}

  private final Map<String, Order> orders = new HashMap<>();
  private final Map<String, TaskRequest> outbox = new LinkedHashMap<>();

  public synchronized Order create(
      String id, long createdAt, String namespace, String application) {
    Checks.text(id, "orderId", 64);
    Order existing = orders.get(id);
    if (existing != null) return existing;
    Order order = new Order(id, createdAt, Math.addExact(createdAt, 1800000), 1, Status.UNPAID);
    TaskRequest event = event(order, namespace, application);
    orders.put(id, order);
    outbox.put(event.idempotencyKey(), event);
    return order;
  }

  private TaskRequest event(Order order, String namespace, String application) {
    return new TaskRequest(
        namespace,
        application,
        "order.timeout",
        1,
        order.id(),
        "order.timeout:" + order.id() + ":v" + order.version(),
        order.expiresAt(),
        null,
        Json.write(new TimeoutCommand(order.id(), order.version())),
        1,
        3,
        "order.timeout",
        new TaskPolicy(
            30000,
            86400000,
            null,
            TaskPolicy.LatePolicy.RUN_ASAP,
            200,
            30000,
            TaskPolicy.UnknownPolicy.VERIFY,
            3));
  }

  public synchronized Order find(String id) {
    return orders.get(id);
  }

  public synchronized Order pay(String id) {
    Order order = require(id);
    if (order.status() == Status.CLOSED) throw new IllegalStateException("Order already closed");
    if (order.status() == Status.PAID) return order;
    Order paid =
        new Order(id, order.createdAt(), order.expiresAt(), order.version() + 1, Status.PAID);
    orders.put(id, paid);
    return paid;
  }

  public synchronized Order extend(
      String id, long expiresAt, String namespace, String application) {
    Order order = require(id);
    Checks.require(
        order.status() == Status.UNPAID && expiresAt > order.expiresAt(),
        "Only unpaid orders may be extended");
    Order renewed = new Order(id, order.createdAt(), expiresAt, order.version() + 1, Status.UNPAID);
    TaskRequest event = event(renewed, namespace, application);
    orders.put(id, renewed);
    outbox.put(event.idempotencyKey(), event);
    return renewed;
  }

  public synchronized Order expire(String id, long expectedVersion, long now) {
    Order order = require(id);
    if (order.status() != Status.UNPAID
        || order.version() != expectedVersion
        || order.expiresAt() > now) return order;
    Order closed =
        new Order(id, order.createdAt(), order.expiresAt(), order.version() + 1, Status.CLOSED);
    orders.put(id, closed);
    return closed;
  }

  private Order require(String id) {
    Order order = orders.get(id);
    if (order == null) throw new IllegalArgumentException("Unknown order");
    return order;
  }

  public synchronized List<TaskRequest> pending() {
    return outbox.values().stream().limit(100).toList();
  }

  public synchronized void acknowledge(TaskRequest event) {
    outbox.remove(event.idempotencyKey(), event);
  }
}
