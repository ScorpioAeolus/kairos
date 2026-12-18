package io.github.scorpioaeolus.kairos.server;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;

@SpringBootApplication
@org.springframework.context.annotation.Import({
  io.github.scorpioaeolus.kairos.admin.AdminConfiguration.class,
  io.github.scorpioaeolus.kairos.admin.AdminController.class
})
public class KairosServerApplication {
  public static void main(String[] args) {
    if (args.length == 2 && args[0].equals("--initialize-admin")) {
      io.github.scorpioaeolus.kairos.admin.AdminBootstrap.main(new String[] {args[1]});
      return;
    }
    SpringApplication.run(KairosServerApplication.class, args);
  }
}
