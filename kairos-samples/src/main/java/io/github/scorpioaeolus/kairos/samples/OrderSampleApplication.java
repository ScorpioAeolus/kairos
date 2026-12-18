package io.github.scorpioaeolus.kairos.samples;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;

@org.springframework.scheduling.annotation.EnableScheduling
@SpringBootApplication
public class OrderSampleApplication {
  public static void main(String[] args) {
    SpringApplication.run(OrderSampleApplication.class, args);
  }
}
