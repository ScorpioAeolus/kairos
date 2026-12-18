package io.github.scorpioaeolus.kairos.samples;

import io.github.scorpioaeolus.kairos.starter.ClientProperties;
import org.springframework.web.bind.annotation.*;

@RestController
@RequestMapping("/sample/orders")
public class OrderSampleController {
  private final OrderBook orders;
  private final ClientProperties properties;

  public OrderSampleController(OrderBook orders, ClientProperties properties) {
    this.orders = orders;
    this.properties = properties;
  }

  @PostMapping("/{id}")
  public OrderBook.Order create(@PathVariable String id) {
    return orders.create(
        id, System.currentTimeMillis(), properties.namespace(), properties.application());
  }

  @GetMapping("/{id}")
  public OrderBook.Order find(@PathVariable String id) {
    return orders.find(id);
  }

  @PostMapping("/{id}/pay")
  public OrderBook.Order pay(@PathVariable String id) {
    return orders.pay(id);
  }
}
