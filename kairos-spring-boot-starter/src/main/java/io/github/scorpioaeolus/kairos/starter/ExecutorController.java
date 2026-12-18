package io.github.scorpioaeolus.kairos.starter;

import io.github.scorpioaeolus.kairos.client.ExecutorRuntime;
import io.github.scorpioaeolus.kairos.common.*;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import org.springframework.http.HttpStatus;
import org.springframework.web.bind.annotation.*;
import org.springframework.web.server.ResponseStatusException;

@RestController
public class ExecutorController {
  private final ExecutorRuntime runtime;
  private final ClientProperties properties;

  public ExecutorController(ExecutorRuntime runtime, ClientProperties properties) {
    this.runtime = runtime;
    this.properties = properties;
  }

  @PostMapping("/kairos/executor/execute")
  public DeliveryReply execute(
      @RequestHeader(value = "Authorization", defaultValue = "") String auth,
      @RequestBody Execution execution) {
    if (!MessageDigest.isEqual(
        auth.getBytes(StandardCharsets.UTF_8),
        ("Bearer " + properties.executionSecret()).getBytes(StandardCharsets.UTF_8)))
      throw new ResponseStatusException(HttpStatus.UNAUTHORIZED);
    return runtime.accept(execution);
  }
}
