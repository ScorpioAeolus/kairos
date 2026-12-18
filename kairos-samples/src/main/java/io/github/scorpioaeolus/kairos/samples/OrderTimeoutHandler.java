package io.github.scorpioaeolus.kairos.samples;

import io.github.scorpioaeolus.kairos.client.DelayTaskHandler;
import io.github.scorpioaeolus.kairos.common.*;
import java.time.Clock;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Component;

@Component
public class OrderTimeoutHandler implements DelayTaskHandler {
  private final OrderBook orders;
  private final Clock clock;

  @Autowired
  public OrderTimeoutHandler(OrderBook orders) {
    this(orders, Clock.systemUTC());
  }

  OrderTimeoutHandler(OrderBook orders, Clock clock) {
    this.orders = orders;
    this.clock = clock;
  }

  public String name() {
    return "order.timeout";
  }

  private OrderBook.TimeoutCommand command(Execution e) {
    Checks.require(e.task().request().payloadVersion() == 1, "Unsupported order payload version");
    OrderBook.TimeoutCommand command =
        Json.read(e.task().request().payload(), OrderBook.TimeoutCommand.class);
    Checks.require(
        e.task().request().businessKey().equals(command.orderId()) && command.expectedVersion() > 0,
        "Invalid timeout command");
    return command;
  }

  public TaskResult execute(Execution e) {
    var command = command(e);
    var order = orders.find(command.orderId());
    if (order == null) return TaskResult.unknown("Order missing; verify authoritative database");
    order = orders.expire(command.orderId(), command.expectedVersion(), clock.millis());
    if (order.status() == OrderBook.Status.UNPAID && order.version() == command.expectedVersion())
      return TaskResult.retryAfter(
          Math.max(1, order.expiresAt() - clock.millis()), "Order has not expired");
    return TaskResult.success();
  }

  /** Verification reads final state; it never repeats the close side effect. */
  public TaskResult recover(Execution e) {
    var command = command(e);
    var order = orders.find(command.orderId());
    if (order == null) return TaskResult.unknown("Order missing; manual verification required");
    if (order.status() == OrderBook.Status.PAID
        || order.status() == OrderBook.Status.CLOSED
        || order.version() != command.expectedVersion()) return TaskResult.success();
    return TaskResult.unknown("Order still unpaid; close outcome is unconfirmed");
  }
}
