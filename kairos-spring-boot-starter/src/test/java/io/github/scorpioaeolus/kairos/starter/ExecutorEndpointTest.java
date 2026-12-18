package io.github.scorpioaeolus.kairos.starter;

import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import io.github.scorpioaeolus.kairos.client.*;
import io.github.scorpioaeolus.kairos.common.*;
import java.nio.file.Path;
import java.util.List;
import org.junit.jupiter.api.*;
import org.junit.jupiter.api.io.TempDir;
import org.springframework.http.MediaType;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;

class ExecutorEndpointTest {
  @TempDir Path dir;

  @Test
  void unauthorizedBodyIsRejectedBeforeDeserialization() throws Exception {
    var p =
        new ClientProperties(
            true,
            "http://localhost:8090",
            "test",
            "orders",
            "test-secret-at-least-thirty-two-characters",
            true,
            "http://localhost:8081",
            dir.toString(),
            1);
    CenterGateway center =
        new CenterGateway() {
          public void register(ExecutorRegistration r) {}

          public boolean start(AttemptSignal s) {
            return false;
          }

          public boolean heartbeat(AttemptSignal s) {
            return false;
          }

          public boolean complete(Completion c) {
            return false;
          }
        };
    DelayTaskHandler h =
        new DelayTaskHandler() {
          public String name() {
            return "timeout";
          }

          public TaskResult execute(Execution e) {
            return TaskResult.success();
          }
        };
    try (ExecutorRuntime runtime =
        new ExecutorRuntime(
            center, "test", "orders", "http://localhost:8081", List.of(h), dir, 1)) {
      var mvc =
          MockMvcBuilders.standaloneSetup(new ExecutorController(runtime, p))
              .addFilters(new ExecutorAuthFilter(p))
              .build();
      mvc.perform(
              post("/kairos/executor/execute")
                  .contentType(MediaType.APPLICATION_JSON)
                  .content("malformed"))
          .andExpect(status().isUnauthorized());
    }
  }
}
