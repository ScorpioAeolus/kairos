package io.github.scorpioaeolus.kairos.samples;

import static org.junit.jupiter.api.Assertions.*;

import io.github.scorpioaeolus.kairos.common.*;
import java.time.*;
import org.junit.jupiter.api.Test;

class OrderBookTest {
  static final long CREATED = 1000;

  @Test
  void expirationIsConditionalAndDuplicateIsIdempotent() {
    OrderBook book = new OrderBook();
    var order = book.create("a", CREATED, "demo", "orders");
    assertEquals(OrderBook.Status.UNPAID, book.expire("a", order.version(), CREATED).status());
    assertEquals(
        OrderBook.Status.CLOSED, book.expire("a", order.version(), CREATED + 1800000).status());
    assertEquals(2, book.find("a").version());
    book.expire("a", order.version(), CREATED + 1800001);
    assertEquals(2, book.find("a").version());
  }

  @Test
  void paidAndNewVersionsCannotBeClosedByOldTask() {
    OrderBook book = new OrderBook();
    var paid = book.create("paid", CREATED, "demo", "orders");
    book.pay("paid");
    assertEquals(
        OrderBook.Status.PAID, book.expire("paid", paid.version(), CREATED + 1800000).status());
    var old = book.create("renewed", CREATED, "demo", "orders");
    book.extend("renewed", CREATED + 3600000, "demo", "orders");
    assertEquals(
        OrderBook.Status.UNPAID, book.expire("renewed", old.version(), CREATED + 7200000).status());
  }

  @Test
  void businessOutboxKeepsFixedDeadlineAndSameKeyAcrossRetry() {
    OrderBook book = new OrderBook();
    book.create("a", CREATED, "demo", "orders");
    var first = book.pending().get(0);
    assertEquals(CREATED + 1800000, first.scheduledAt());
    assertNull(first.delayMillis());
    book.create("a", CREATED + 99999, "demo", "orders");
    assertEquals(first, book.pending().get(0));
    assertEquals(1, book.pending().size());
    book.acknowledge(first);
    assertTrue(book.pending().isEmpty());
  }

  @Test
  void recoveryReadsFinalStateWithoutRepeatingClose() {
    OrderBook book = new OrderBook();
    book.create("a", CREATED, "demo", "orders");
    var request = book.pending().get(0);
    Execution execution =
        new Execution(
            "attempt",
            "token",
            "instance",
            new TaskView("task", request, 1, 1, TaskStatus.RUNNING, 1, 0, "attempt", null, null, 1),
            true);
    OrderTimeoutHandler handler =
        new OrderTimeoutHandler(
            book, Clock.fixed(Instant.ofEpochMilli(CREATED + 1800000), ZoneOffset.UTC));
    assertEquals(TaskResult.Outcome.UNKNOWN, handler.recover(execution).outcome());
    assertEquals(OrderBook.Status.UNPAID, book.find("a").status());
    book.pay("a");
    assertEquals(TaskResult.Outcome.SUCCESS, handler.recover(execution).outcome());
    assertEquals(OrderBook.Status.PAID, book.find("a").status());
  }

  @Test
  void handlerRetriesEarlyAndClosesOnlyExpectedVersion() {
    OrderBook book = new OrderBook();
    book.create("a", CREATED, "demo", "orders");
    var request = book.pending().get(0);
    Execution execution =
        new Execution(
            "attempt",
            "token",
            "instance",
            new TaskView(
                "task", request, 1, 1, TaskStatus.RUNNING, 1, 0, "attempt", null, null, 1));
    OrderTimeoutHandler early =
        new OrderTimeoutHandler(book, Clock.fixed(Instant.ofEpochMilli(CREATED), ZoneOffset.UTC));
    assertEquals(TaskResult.Outcome.RETRY, early.execute(execution).outcome());
    OrderTimeoutHandler due =
        new OrderTimeoutHandler(
            book, Clock.fixed(Instant.ofEpochMilli(CREATED + 1800000), ZoneOffset.UTC));
    assertEquals(TaskResult.Outcome.SUCCESS, due.execute(execution).outcome());
    assertEquals(TaskResult.Outcome.SUCCESS, due.execute(execution).outcome());
    assertEquals(OrderBook.Status.CLOSED, book.find("a").status());
    assertEquals(2, book.find("a").version());
    assertThrows(IllegalStateException.class, () -> book.pay("a"));
  }
}
