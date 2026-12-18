package io.github.scorpioaeolus.kairos.server;

import io.github.scorpioaeolus.kairos.common.*;
import io.github.scorpioaeolus.kairos.core.*;
import java.util.*;
import org.springframework.http.HttpStatus;
import org.springframework.web.bind.annotation.*;
import org.springframework.web.server.ResponseStatusException;

@RestController
@RequestMapping("/api/tasks")
public class TaskController {
  private final JdbcTaskRepository repo;
  private final TaskScheduler scheduler;

  public TaskController(JdbcTaskRepository repo, TaskScheduler scheduler) {
    this.repo = repo;
    this.scheduler = scheduler;
  }

  static void scope(ServerProperties.ApplicationCredential c, String ns, String app) {
    if (!c.namespace().equals(ns) || !c.application().equals(app))
      throw new ResponseStatusException(HttpStatus.FORBIDDEN);
  }

  @PostMapping
  public TaskView submit(
      @RequestAttribute("kairos.scope") ServerProperties.ApplicationCredential c,
      @RequestBody TaskRequest r) {
    scope(c, r.namespace(), r.application());
    TaskView t = repo.submit(r);
    // A post-commit hint failure must never turn a committed submission into a failed API response.
    try {
      scheduler.enqueue(t);
    } catch (Exception e) {
      org.slf4j.LoggerFactory.getLogger(getClass())
          .warn("Immediate wheel load failed; scanner will recover task {}", t.id());
    }
    return t;
  }

  @GetMapping("/{id}")
  public TaskView find(
      @RequestAttribute("kairos.scope") ServerProperties.ApplicationCredential c,
      @PathVariable String id) {
    return repo.find(c.namespace(), c.application(), id)
        .orElseThrow(() -> new ResponseStatusException(HttpStatus.NOT_FOUND));
  }

  @GetMapping
  public List<TaskView> list(
      @RequestAttribute("kairos.scope") ServerProperties.ApplicationCredential c,
      @RequestParam(required = false) String businessKey,
      @RequestParam(required = false) String callback,
      @RequestParam(required = false) TaskStatus status,
      @RequestParam(required = false) Long from,
      @RequestParam(required = false) Long to,
      @RequestParam(defaultValue = "0") long afterCreatedAt,
      @RequestParam(required = false) String afterId,
      @RequestParam(defaultValue = "20") int limit) {
    return repo.list(
        new TaskQuery(
            c.namespace(),
            c.application(),
            businessKey,
            callback,
            status,
            from,
            to,
            afterCreatedAt,
            limit,
            afterId));
  }

  @PostMapping("/{id}/cancel")
  public boolean cancel(
      @RequestAttribute("kairos.scope") ServerProperties.ApplicationCredential c,
      @PathVariable String id) {
    return repo.cancel(c.namespace(), c.application(), id);
  }

  @GetMapping("/{id}/events")
  public List<Map<String, Object>> events(
      @RequestAttribute("kairos.scope") ServerProperties.ApplicationCredential c,
      @PathVariable String id,
      @RequestParam(defaultValue = "100") int limit) {
    find(c, id);
    return repo.events(c.namespace(), c.application(), id, limit);
  }

  @GetMapping("/{id}/attempts")
  public List<Map<String, Object>> attempts(
      @RequestAttribute("kairos.scope") ServerProperties.ApplicationCredential c,
      @PathVariable String id,
      @RequestParam(defaultValue = "100") int limit) {
    find(c, id);
    return repo.attempts(c.namespace(), c.application(), id, limit);
  }
}
