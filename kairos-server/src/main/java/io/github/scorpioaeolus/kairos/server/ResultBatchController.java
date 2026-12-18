package io.github.scorpioaeolus.kairos.server;

import io.github.scorpioaeolus.kairos.common.*;
import java.util.List;
import org.springframework.web.bind.annotation.*;

@RestController
final class ResultBatchController {
  private final ResultBatchService service;

  ResultBatchController(ResultBatchService service) {
    this.service = service;
  }

  @PostMapping("/internal/attempts/results/batch")
  List<BatchReceipt> receive(
      @RequestAttribute("kairos.scope") ServerProperties.ApplicationCredential scope,
      @RequestBody List<Completion> batch) {
    return service.receive(scope, batch);
  }
}
