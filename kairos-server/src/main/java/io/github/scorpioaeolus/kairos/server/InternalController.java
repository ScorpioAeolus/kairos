package io.github.scorpioaeolus.kairos.server;

import io.github.scorpioaeolus.kairos.common.*;
import io.github.scorpioaeolus.kairos.core.*;
import java.net.URI;
import java.util.*;
import org.springframework.http.HttpStatus;
import org.springframework.web.bind.annotation.*;
import org.springframework.web.server.ResponseStatusException;

@RestController
@RequestMapping("/internal")
public class InternalController {
  private final JdbcTaskRepository repo;
  private final JdbcExecutorRegistry registry;
  private final ServerProperties properties;

  public InternalController(
      JdbcTaskRepository repo, JdbcExecutorRegistry registry, ServerProperties properties) {
    this.repo = repo;
    this.registry = registry;
    this.properties = properties;
  }

  @PostMapping("/executors/register")
  public void register(
      @RequestAttribute("kairos.scope") ServerProperties.ApplicationCredential c,
      @RequestBody ExecutorRegistration r) {
    TaskController.scope(c, r.namespace(), r.application());
    if (!c.executorHosts().contains(URI.create(r.address()).getHost()))
      throw new ResponseStatusException(HttpStatus.FORBIDDEN, "Executor host not allowed");
    registry.register(r);
  }

  @GetMapping("/executors")
  public List<ExecutorRegistration> executors(
      @RequestAttribute("kairos.scope") ServerProperties.ApplicationCredential c) {
    return registry.list(c.namespace(), c.application());
  }

  private void authorize(ServerProperties.ApplicationCredential c, AttemptSignal s) {
    TaskView task =
        repo.taskForAttempt(s.attemptId())
            .orElseThrow(() -> new ResponseStatusException(HttpStatus.NOT_FOUND));
    TaskController.scope(c, task.request().namespace(), task.request().application());
  }

  @PostMapping("/attempts/start")
  public boolean start(
      @RequestAttribute("kairos.scope") ServerProperties.ApplicationCredential c,
      @RequestBody AttemptSignal s) {
    authorize(c, s);
    return repo.start(s, properties.executionLeaseMillis());
  }

  @PostMapping("/attempts/heartbeat")
  public boolean heartbeat(
      @RequestAttribute("kairos.scope") ServerProperties.ApplicationCredential c,
      @RequestBody AttemptSignal s) {
    authorize(c, s);
    return repo.heartbeat(s, properties.executionLeaseMillis());
  }

  @PostMapping("/attempts/heartbeats")
  public void heartbeats(
      @RequestAttribute("kairos.scope") ServerProperties.ApplicationCredential c,
      @RequestBody List<AttemptSignal> signals) {
    Checks.require(signals.size() <= 512, "heartbeat batch max 512");
    for (AttemptSignal s : signals) authorize(c, s);
    for (AttemptSignal s : signals) repo.heartbeat(s, properties.executionLeaseMillis());
  }

  @PostMapping("/attempts/complete")
  public boolean complete(
      @RequestAttribute("kairos.scope") ServerProperties.ApplicationCredential c,
      @RequestBody Completion completion) {
    authorize(c, completion.signal());
    return repo.complete(completion);
  }

  @PostMapping("/attempts/status")
  public AttemptView status(
      @RequestAttribute("kairos.scope") ServerProperties.ApplicationCredential c,
      @RequestBody AttemptSignal signal) {
    authorize(c, signal);
    return repo.attemptStatus(signal)
        .orElseThrow(() -> new ResponseStatusException(HttpStatus.NOT_FOUND));
  }

  @PostMapping("/attempts/complete-v2")
  public CompletionReceipt receive(
      @RequestAttribute("kairos.scope") ServerProperties.ApplicationCredential c,
      @RequestBody Completion completion) {
    var task = repo.taskForAttempt(completion.signal().attemptId());
    if (task.isEmpty()) return CompletionReceipt.REJECTED;
    TaskController.scope(c, task.get().request().namespace(), task.get().request().application());
    return repo.receive(completion);
  }
}
