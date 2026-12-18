package io.github.scorpioaeolus.kairos.server;

import io.github.scorpioaeolus.kairos.admin.*;
import io.github.scorpioaeolus.kairos.common.*;
import io.github.scorpioaeolus.kairos.core.*;
import java.util.*;
import javax.sql.DataSource;
import org.springframework.http.HttpStatus;
import org.springframework.web.bind.annotation.*;

@RestController
@RequestMapping("/admin/api")
public class AdminTaskController {
  private final AdminTaskService service;

  @org.springframework.beans.factory.annotation.Autowired
  public AdminTaskController(AdminTaskService service) {
    this.service = service;
  }

  public AdminTaskController(
      AdminService admin,
      JdbcTaskRepository repo,
      TaskScheduler scheduler,
      JdbcExecutorRegistry executors,
      DataSource ds) {
    this(new AdminTaskService(admin, repo, scheduler, executors, ds));
  }

  @GetMapping("/tasks")
  public Map<String, Object> list(
      @RequestAttribute("kairos.admin") AdminPrincipal p,
      @RequestParam(required = false) String groupId,
      @RequestParam(required = false) String businessKey,
      @RequestParam(required = false) String callback,
      @RequestParam(required = false) TaskStatus status,
      @RequestParam(required = false) Long from,
      @RequestParam(required = false) Long to,
      @RequestParam(defaultValue = "0") long afterCreatedAt,
      @RequestParam(required = false) String afterId,
      @RequestParam(defaultValue = "20") int limit) {
    return service.list(
        p, groupId, businessKey, callback, status, from, to, afterCreatedAt, afterId, limit);
  }

  @GetMapping("/tasks/{id}")
  public Object find(@RequestAttribute("kairos.admin") AdminPrincipal p, @PathVariable String id) {
    return service.find(p, id);
  }

  @PostMapping("/tasks")
  public TaskView submit(
      @RequestAttribute("kairos.admin") AdminPrincipal p, @RequestBody TaskRequest request) {
    return service.submit(p, request);
  }

  @PostMapping("/tasks/{id}/cancel")
  public boolean cancel(
      @RequestAttribute("kairos.admin") AdminPrincipal p,
      @PathVariable String id,
      @RequestBody Map<String, Object> body) {
    return service.cancel(p, id, body);
  }

  @PostMapping("/tasks/{id}/resolve")
  public boolean resolve(
      @RequestAttribute("kairos.admin") AdminPrincipal p,
      @PathVariable String id,
      @RequestBody TaskResult result) {
    return service.resolve(p, id, result);
  }

  @PostMapping("/tasks/{id}/rerun")
  public TaskView rerun(
      @RequestAttribute("kairos.admin") AdminPrincipal p,
      @PathVariable String id,
      @RequestBody Map<String, Object> body) {
    return service.rerun(p, id, body);
  }

  @GetMapping("/executors")
  public List<ExecutorRegistration> executors(
      @RequestAttribute("kairos.admin") AdminPrincipal p,
      @RequestParam(required = false) String groupId) {
    return service.executors(p, groupId);
  }

  @GetMapping("/overview")
  public Object overview(
      @RequestAttribute("kairos.admin") AdminPrincipal p,
      @RequestParam(required = false) String groupId) {
    return service.overview(p, groupId);
  }

  @ExceptionHandler(AdminService.Denied.class)
  @ResponseStatus(HttpStatus.FORBIDDEN)
  public Map<String, String> forbidden() {
    return Map.of("error", "Access denied");
  }
}
