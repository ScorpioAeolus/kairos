package io.github.scorpioaeolus.kairos.server;

import io.github.scorpioaeolus.kairos.admin.*;
import io.github.scorpioaeolus.kairos.common.*;
import io.github.scorpioaeolus.kairos.core.*;
import java.util.*;
import javax.sql.DataSource;
import org.springframework.http.HttpStatus;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;
import org.springframework.web.server.ResponseStatusException;

@org.springframework.stereotype.Service
public class AdminTaskService {
  private final AdminService admin;
  private final JdbcTaskRepository repo;
  private final TaskScheduler scheduler;
  private final JdbcExecutorRegistry executors;
  private final TransactionTemplate tx;

  public AdminTaskService(
      AdminService admin,
      JdbcTaskRepository repo,
      TaskScheduler scheduler,
      JdbcExecutorRegistry executors,
      DataSource ds) {
    this.admin = admin;
    this.repo = repo;
    this.scheduler = scheduler;
    this.executors = executors;
    tx = new TransactionTemplate(new DataSourceTransactionManager(ds));
    tx.setTimeout(10);
  }

  private void require(AdminPrincipal principal, String permission, String ns, String app) {
    if (!admin.canAccess(principal, permission, ns, app))
      throw new ResponseStatusException(HttpStatus.FORBIDDEN);
  }

  private List<ApplicationAccess> scopes(
      AdminPrincipal principal, String permission, String groupId) {
    admin.require(principal, permission);
    if (groupId != null && !groupId.isBlank()) {
      var group =
          admin
              .groupById(groupId)
              .orElseThrow(() -> new ResponseStatusException(HttpStatus.NOT_FOUND));
      require(principal, permission, group.namespace(), group.application());
      return List.of(group);
    }
    List<ApplicationAccess> result = new ArrayList<>();
    if (!principal.admin()) {
      for (String id : principal.groupIds()) addAuthorizedScope(result, principal, permission, id);
    } else {
      for (Map<String, Object> group : admin.groups(principal)) {
        addAuthorizedScope(
            result,
            principal,
            permission,
            String.valueOf(group.getOrDefault("id", group.get("ID"))));
      }
    }
    return result;
  }

  private void addAuthorizedScope(
      List<ApplicationAccess> result, AdminPrincipal principal, String permission, String groupId) {
    Optional<ApplicationAccess> found = admin.groupById(groupId);
    if (found.isPresent()) {
      ApplicationAccess scope = found.get();
      if (admin.canAccess(principal, permission, scope.namespace(), scope.application()))
        result.add(scope);
    }
  }

  private TaskView authorized(AdminPrincipal principal, String permission, String id) {
    for (var scope : scopes(principal, permission, null)) {
      var found = repo.find(scope.namespace(), scope.application(), id);
      if (found.isPresent()) return found.get();
    }
    throw new ResponseStatusException(HttpStatus.NOT_FOUND);
  }

  public Map<String, Object> list(
      AdminPrincipal p,
      String groupId,
      String businessKey,
      String callback,
      TaskStatus status,
      Long from,
      Long to,
      long afterCreatedAt,
      String afterId,
      int limit) {
    Checks.require(limit > 0 && limit <= 20, "limit must be 1..20");
    List<TaskView> all = new ArrayList<>();
    for (var s : scopes(p, "task:read", groupId))
      all.addAll(
          repo.list(
              new TaskQuery(
                  s.namespace(),
                  s.application(),
                  businessKey,
                  callback,
                  status,
                  from,
                  to,
                  afterCreatedAt,
                  limit,
                  afterId)));
    List<TaskView> page =
        all.stream()
            .sorted(Comparator.comparingLong(TaskView::createdAt).thenComparing(TaskView::id))
            .limit(limit)
            .toList();
    return Map.of("items", page);
  }

  public Object find(AdminPrincipal p, String id) {
    var t = authorized(p, "task:read", id);
    return Map.of(
        "task",
        t,
        "attempts",
        repo.attempts(t.request().namespace(), t.request().application(), id, 100),
        "events",
        repo.events(t.request().namespace(), t.request().application(), id, 100));
  }

  public TaskView submit(AdminPrincipal p, TaskRequest request) {
    require(p, "task:submit", request.namespace(), request.application());
    TaskView t =
        tx.execute(
            s -> {
              TaskView task = repo.submit(request);
              admin.audit(p.username(), "task:submit", task.id(), request.businessKey());
              return task;
            });
    try {
      scheduler.enqueue(t);
    } catch (Exception ignored) {
    }
    return t;
  }

  private String reason(Map<String, Object> body) {
    String reason = Objects.toString(body.get("reason"), "");
    Checks.text(reason, "reason", 2000);
    return reason;
  }

  public boolean cancel(AdminPrincipal p, String id, Map<String, Object> body) {
    var t = authorized(p, "task:cancel", id);
    String reason = reason(body);
    return Boolean.TRUE.equals(
        tx.execute(
            s -> {
              boolean changed = repo.cancel(t.request().namespace(), t.request().application(), id);
              if (changed) admin.audit(p.username(), "task:cancel", id, reason);
              return changed;
            }));
  }

  public boolean resolve(AdminPrincipal p, String id, TaskResult result) {
    var t = authorized(p, "task:resolve", id);
    Checks.text(result.message(), "verification evidence", 2000);
    return Boolean.TRUE.equals(
        tx.execute(
            s -> {
              boolean changed =
                  repo.resolve(t.request().namespace(), t.request().application(), id, result);
              if (changed) admin.audit(p.username(), "task:resolve", id, Json.write(result));
              return changed;
            }));
  }

  public TaskView rerun(AdminPrincipal p, String id, Map<String, Object> body) {
    var t = authorized(p, "task:submit", id);
    Checks.require(t.status().isTerminal(), "Only terminal history may create a new execution");
    String reason = reason(body);
    var r = t.request();
    long scheduledAt = repo.now();
    TaskPolicy policy = rerunPolicy(r.policy(), body, scheduledAt);
    var next =
        new TaskRequest(
            r.namespace(),
            r.application(),
            r.callback(),
            r.handlerVersion(),
            r.businessKey(),
            "rerun:" + UUID.randomUUID(),
            scheduledAt,
            null,
            r.payload(),
            r.payloadVersion(),
            r.maxAttempts(),
            r.taskType(),
            policy);
    TaskView task =
        tx.execute(
            s -> {
              TaskView created = repo.submit(next);
              admin.audit(p.username(), "task:rerun", created.id(), "source=" + id + "; " + reason);
              return created;
            });
    try {
      scheduler.enqueue(task);
    } catch (Exception ignored) {
    }
    return task;
  }

  private TaskPolicy rerunPolicy(TaskPolicy policy, Map<String, Object> body, long scheduledAt) {
    if (policy.latePolicy() != TaskPolicy.LatePolicy.SKIP) return policy;
    Object value = body.get("lateDeadlineAt");
    Checks.require(value instanceof Number, "SKIP rerun requires a new lateDeadlineAt");
    Number number = (Number) value;
    long cutoff = number.longValue();
    Checks.require(
        number.doubleValue() == cutoff && cutoff > scheduledAt,
        "New deadline must be an integer after the new scheduledAt");
    return new TaskPolicy(
        policy.executionTimeoutMillis(),
        policy.maxProcessingMillis(),
        cutoff,
        policy.latePolicy(),
        policy.retryBaseMillis(),
        policy.retryMaxMillis(),
        policy.unknownPolicy(),
        policy.maxRecoveryAttempts());
  }

  public List<ExecutorRegistration> executors(AdminPrincipal p, String groupId) {
    List<ExecutorRegistration> result = new ArrayList<>();
    for (ApplicationAccess scope : scopes(p, "executor:read", groupId))
      result.addAll(executors.list(scope.namespace(), scope.application()));
    return result;
  }

  public Object overview(AdminPrincipal p, String groupId) {
    Map<String, Long> counts = new LinkedHashMap<>();
    long oldest = 0;
    for (var scope : scopes(p, "task:read", groupId)) {
      Map<TaskStatus, Long> statuses = repo.countByStatus(scope.namespace(), scope.application());
      for (Map.Entry<TaskStatus, Long> entry : statuses.entrySet()) {
        counts.merge(entry.getKey().name(), entry.getValue(), Long::sum);
      }
      oldest = Math.max(oldest, repo.overdueMillis(scope.namespace(), scope.application()));
    }
    return Map.of(
        "counts", counts, "oldestOverdueMillis", oldest, "lastScan", scheduler.lastScan());
  }
}
