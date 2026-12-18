package io.github.scorpioaeolus.kairos.core;

import io.github.scorpioaeolus.kairos.common.*;
import java.sql.*;
import java.util.*;
import java.util.function.Supplier;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.ReentrantLock;
import javax.sql.DataSource;
import org.springframework.dao.DuplicateKeyException;
import org.springframework.jdbc.core.*;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;

/** All mutating paths lock task first, then attempt; no network or Handler inside a transaction. */
public final class JdbcTaskRepository implements TaskRepository {
  private static final org.slf4j.Logger LOG =
      org.slf4j.LoggerFactory.getLogger(JdbcTaskRepository.class);

  private static final class UnreadableTask extends RuntimeException {
    UnreadableTask(String id) {
      super("Unreadable persisted task " + id);
    }
  }

  private TaskRequest readRequest(ResultSet row) throws SQLException {
    try {
      TaskRequest request = Json.read(row.getString("request_json"), TaskRequest.class);
      if (request == null
          || !request.namespace().equals(row.getString("namespace"))
          || !request.application().equals(row.getString("application"))
          || !request.callback().equals(row.getString("callback"))
          || request.handlerVersion() != row.getInt("handler_version"))
        throw new UnreadableTask(row.getString("id"));
      return request;
    } catch (IllegalArgumentException invalid) {
      // Do not log the JSON or Jackson's exception, which may contain business data.
      throw new UnreadableTask(row.getString("id"));
    }
  }
  private volatile java.util.function.BiFunction<String, String, GroupPolicy> groupPolicies =
      (ns, app) -> GroupPolicy.defaults();

  public void setGroupPolicyProvider(
      java.util.function.BiFunction<String, String, GroupPolicy> provider) {
    groupPolicies = Objects.requireNonNull(provider);
  }

  private GroupPolicy policy(TaskRequest r) {
    return groupPolicies.apply(r.namespace(), r.application());
  }

  private void schedule(TaskView t, boolean recovery) {
    jdbc.update("DELETE FROM kairos_schedule WHERE task_id=?", t.id());
    jdbc.update(
        "INSERT INTO"
            + " kairos_schedule(task_id,trigger_at,version,namespace,application,callback,handler_version,recovery)"
            + " VALUES(?,?,?,?,?,?,?,?)",
        t.id(),
        t.nextTriggerAt(),
        t.version(),
        t.request().namespace(),
        t.request().application(),
        t.request().callback(),
        t.request().handlerVersion(),
        recovery);
  }

  private void ensureGroup(TaskRequest r) {
    String id = GroupPolicy.id(r.namespace(), r.application());
    if (mysql)
      jdbc.update(
          "INSERT IGNORE INTO kairos_group_runtime(id,namespace,application) VALUES(?,?,?)",
          id,
          r.namespace(),
          r.application());
    else
      jdbc.update(
          "MERGE INTO kairos_group_runtime KEY(id) VALUES(?,?,?)",
          id,
          r.namespace(),
          r.application());
  }

  private volatile java.util.function.LongConsumer startObserver = ms -> {};

  public void recordStart(java.util.function.LongConsumer observer) {
    startObserver = observer;
  }

  private final JdbcTemplate jdbc;
  private final TransactionTemplate tx;
  private final boolean mysql;

  private final ShardLeases shards;
  private final IndexedSchedule indexed;

  public boolean sharded() { return shards != null; }
  public String nodeId() { return nodeId; }
  private final String nodeId = UUID.randomUUID().toString();

  public JdbcTaskRepository(DataSource dataSource) {
    this(dataSource, false);
  }

  public JdbcTaskRepository(DataSource dataSource, boolean shardingEnabled) {
    try (Connection connection = dataSource.getConnection()) {
      ShardLeases.checkMode(connection, shardingEnabled);
      mysql = connection.getMetaData().getDatabaseProductName().equalsIgnoreCase("MySQL");
    } catch (SQLException failure) {
      throw new IllegalStateException("Cannot identify task database", failure);
    }
    jdbc = new JdbcTemplate(dataSource);
    tx = new TransactionTemplate(new DataSourceTransactionManager(dataSource));
    tx.setTimeout(10);
    indexed = new IndexedSchedule(jdbc, this::taskRef);
    shards = shardingEnabled ? new ShardLeases(jdbc, tx, this::now, nodeId) : null;
  }

  void refreshShards() {
    if (shards != null) shards.refresh();
  }

  public int ownedShards() {
    return shards == null ? 0 : shards.size();
  }

  public long shardRejections() {
    return shards == null ? 0 : shards.rejections();
  }

  TaskRef ownedHint(TaskRef ref) {
    return shards == null ? ref : shards.stamp(ref);
  }

  private List<TaskRef> ownedHints(List<TaskRef> rows) {
    if (shards == null) return rows;
    List<TaskRef> hints = new ArrayList<>(rows.size());
    for (TaskRef row : rows) {
      TaskRef hint = ownedHint(row);
      if (hint != null) hints.add(hint);
    }
    return hints;
  }

  private Optional<Execution> admit(TaskRef ref, Supplier<Optional<Execution>> claim) {
    if (shards == null) return transaction(claim);
    try {
      return transaction(() -> shards.authorize(ref, claim));
    } catch (ShardLeases.ExpiredLease stale) {
      return Optional.empty();
    }
  }

  private <T> T transaction(Supplier<T> action) {
    return tx.execute(s -> action.get());
  }

  @Override
  public long now() {
    if (mysql)
      return jdbc.queryForObject(
          "SELECT CAST(UNIX_TIMESTAMP(CURRENT_TIMESTAMP(3))*1000 AS UNSIGNED)", Long.class);
    return Objects.requireNonNull(
            jdbc.queryForObject("SELECT CURRENT_TIMESTAMP(3)", Timestamp.class))
        .getTime();
  }

  private final RowMapper<TaskView> mapper =
      (r, n) ->
          new TaskView(
              r.getString("id"),
              readRequest(r),
              r.getLong("scheduled_at"),
              r.getLong("next_trigger_at"),
              TaskStatus.valueOf(r.getString("status")),
              r.getLong("version"),
              r.getInt("attempts"),
              r.getString("current_attempt_id"),
              (Long) r.getObject("started_at"),
              (Long) r.getObject("finished_at"),
              r.getLong("created_at"));

  private Optional<TaskView> byId(String id, boolean lock) {
    return jdbc
        .query("SELECT * FROM kairos_task WHERE id=?" + (lock ? " FOR UPDATE" : ""), mapper, id)
        .stream()
        .findFirst();
  }

  @Override
  public TaskView submit(TaskRequest r) {
    // Validate JSON before persisting; payload type/version remain business contracts.
    try {
      var node = Json.MAPPER.readTree(r.payload());
      Checks.require(node != null && !node.isMissingNode(), "payload must be JSON");
    } catch (Exception e) {
      throw new IllegalArgumentException("payload must be JSON", e);
    }
    String encoded = Json.write(r);
    Optional<TaskView> duplicateReceipt = duplicate(r);
    if (duplicateReceipt.isPresent()) return duplicateReceipt.get();
    if (!policy(r).accepting()) throw new IllegalStateException("Group does not accept tasks");
    ensureGroup(r);
    try {
      return transaction(
          () -> {
            long time = now();
            String id = UUID.randomUUID().toString();
            long deadline =
                r.scheduledAt() != null ? r.scheduledAt() : Math.addExact(time, r.delayMillis());
            TaskTiming.validateSubmission(r, deadline);
            jdbc.update(
                "INSERT INTO"
                    + " kairos_task(id,namespace,application,callback,handler_version,business_key,idempotency_key,request_json,scheduled_at,next_trigger_at,status,version,attempts,created_at)"
                    + " VALUES(?,?,?,?,?,?,?,?,?,?,'WAITING',0,0,?)",
                id,
                r.namespace(),
                r.application(),
                r.callback(),
                r.handlerVersion(),
                r.businessKey(),
                r.idempotencyKey(),
                encoded,
                deadline,
                deadline,
                time);
            TaskView saved = byId(id, false).orElseThrow();
            schedule(saved, false);
            jdbc.update(
                "INSERT INTO"
                    + " kairos_idempotency(namespace,idempotency_key,task_id,request_hash,receipt_json,created_at)"
                    + " VALUES(?,?,?,?,?,?)",
                r.namespace(),
                r.idempotencyKey(),
                id,
                fingerprint(r),
                receipt(saved),
                time);
            event(id, null, "SUBMITTED", "", time);
            return byId(id, false).orElseThrow();
          });
    } catch (DuplicateKeyException conflict) {
      return duplicate(r).orElseThrow(() -> conflict);
    }
  }

  private String fingerprint(TaskRequest r) {
    try {
      return java.util.HexFormat.of()
          .formatHex(
              java.security.MessageDigest.getInstance("SHA-256")
                  .digest(Json.write(r).getBytes(java.nio.charset.StandardCharsets.UTF_8)));
    } catch (java.security.NoSuchAlgorithmException impossible) {
      throw new IllegalStateException(impossible);
    }
  }

  private String receipt(TaskView t) {
    var node = (com.fasterxml.jackson.databind.node.ObjectNode) Json.MAPPER.valueToTree(t);
    node.remove("request");
    return node.toString();
  }

  private TaskView restoreReceipt(String encoded, TaskRequest request) {
    try {
      var node = (com.fasterxml.jackson.databind.node.ObjectNode) Json.MAPPER.readTree(encoded);
      node.set("request", Json.MAPPER.valueToTree(request));
      return Json.MAPPER.treeToValue(node, TaskView.class);
    } catch (Exception failure) {
      throw new IllegalStateException("Invalid persisted receipt", failure);
    }
  }

  private Optional<TaskView> archived(String id) {
    return jdbc
        .query(
            "SELECT task_json FROM kairos_task_archive WHERE task_id=?",
            (r, n) -> Json.read(r.getString(1), TaskView.class),
            id)
        .stream()
        .findFirst();
  }

  private Optional<TaskView> duplicate(TaskRequest r) {
    var rows =
        jdbc.queryForList(
            "SELECT task_id,request_hash,receipt_json FROM kairos_idempotency WHERE namespace=? AND"
                + " idempotency_key=?",
            r.namespace(),
            r.idempotencyKey());
    if (rows.isEmpty()) return Optional.empty();
    var row = rows.get(0);
    String id = (String) row.get("task_id"), hash = (String) row.get("request_hash");
    Optional<TaskView> retained = byId(id, false).or(() -> archived(id));
    if (hash == null) {
      TaskView original =
          retained.orElseThrow(
              () -> new IllegalStateException("Legacy idempotency source missing"));
      if (!original.request().equals(r))
        throw new IllegalArgumentException("idempotencyKey reused with different input");
      jdbc.update(
          "UPDATE kairos_idempotency SET request_hash=?,receipt_json=? WHERE namespace=? AND"
              + " idempotency_key=? AND request_hash IS NULL",
          fingerprint(r),
          receipt(original),
          r.namespace(),
          r.idempotencyKey());
      return retained;
    }
    if (!hash.equals(fingerprint(r)))
      throw new IllegalArgumentException("idempotencyKey reused with different input");
    return Optional.of(
        retained.orElseGet(() -> restoreReceipt((String) row.get("receipt_json"), r)));
  }

  @Override
  public Optional<TaskView> find(String ns, String app, String id) {
    return byId(id, false)
        .or(() -> archived(id))
        .filter(t -> t.request().namespace().equals(ns) && t.request().application().equals(app));
  }

  @Override
  public List<TaskView> list(TaskQuery q) {
    StringBuilder sql =
        new StringBuilder(
            "SELECT * FROM kairos_task WHERE namespace=? AND application=? AND created_at>=?");
    List<Object> args =
        new ArrayList<>(List.of(q.namespace(), q.application(), q.afterCreatedAt()));
    if (q.afterId() != null) {
      sql.append(" AND (created_at>? OR (created_at=? AND id>?))");
      args.add(q.afterCreatedAt());
      args.add(q.afterCreatedAt());
      args.add(q.afterId());
    }
    if (q.businessKey() != null) {
      sql.append(" AND business_key=?");
      args.add(q.businessKey());
    }
    if (q.callback() != null) {
      sql.append(" AND callback=?");
      args.add(q.callback());
    }
    if (q.status() != null) {
      sql.append(" AND status=?");
      args.add(q.status().name());
    }
    if (q.from() != null) {
      sql.append(" AND scheduled_at>=?");
      args.add(q.from());
    }
    if (q.to() != null) {
      sql.append(" AND scheduled_at<=?");
      args.add(q.to());
    }
    sql.append(" ORDER BY created_at,id LIMIT ?");
    args.add(q.limit());
    return jdbc.query(sql.toString(), mapper, args.toArray());
  }

  @Override
  public boolean cancel(String ns, String app, String id) {
    return transaction(() -> cancelLocked(ns, app, id));
  }

  private TaskRef scheduleRow(String id) {
    return jdbc.query(
        "SELECT task_id,version,trigger_at,namespace,application,callback,handler_version,recovery"
            + " FROM kairos_schedule WHERE task_id=? FOR UPDATE",
        this::taskRef, id).stream().findFirst().orElse(null);
  }

  private TaskRef taskRef(ResultSet row, int index) throws SQLException {
    return new TaskRef(row.getString("task_id"), row.getLong("version"), row.getLong("trigger_at"),
        row.getString("namespace"), row.getString("application"), row.getString("callback"),
        row.getInt("handler_version"), row.getBoolean("recovery"));
  }

  private boolean matchesRoute(TaskView t, TaskRef ref) {
    TaskRequest r = t.request();
    return t.id().equals(ref.id()) && t.version() == ref.version()
        && t.nextTriggerAt() == ref.triggerAt() && r.namespace().equals(ref.namespace())
        && r.application().equals(ref.application()) && r.callback().equals(ref.callback())
        && r.handlerVersion() == ref.handlerVersion();
  }

  private boolean unresolved(TaskView t) {
    if (t.currentAttemptId() == null) return false;
    Attempt prior = attempt(t.currentAttemptId(), true).orElse(null);
    return prior == null || !t.id().equals(prior.taskId()) || prior.recovery()
        || !prior.status().equals("RETRY_WAIT");
  }

  private void preserveUncertainty(TaskView t, long time) {
    jdbc.update("UPDATE kairos_task SET status='UNKNOWN',version=version+1 WHERE id=?", t.id());
    jdbc.update("DELETE FROM kairos_schedule WHERE task_id=?", t.id());
    event(t.id(), t.currentAttemptId(), "SCHEDULE_CONFLICT", "Verification required", time);
  }

  private boolean cancelLocked(String ns, String app, String id) {
    TaskView t = byId(id, true).orElse(null);
    if (t == null
        || !t.request().namespace().equals(ns)
        || !t.request().application().equals(app)) return false;
    if (t.status() != TaskStatus.WAITING && t.status() != TaskStatus.RETRY_WAIT) return false;
    TaskRef row = scheduleRow(id);
    if (row == null || row.recovery() || !matchesRoute(t, row) || unresolved(t)) return false;
    long time = now();
    jdbc.update(
        "UPDATE kairos_task SET status='CANCELLED',finished_at=?,version=version+1 WHERE"
            + " id=?",
        time,
        id);
    jdbc.update("DELETE FROM kairos_schedule WHERE task_id=?", id);
    event(id, null, "CANCELLED", "", time);
    return true;
  }

  @Override
  public List<TaskRef> load(long horizon, long afterTime, String afterId, int limit) {
    List<Object> args = new ArrayList<>(Arrays.asList(horizon, afterTime, afterTime, afterId));
    String filter = shards == null ? "" : shards.filter(args);
    args.add(limit);
    List<TaskRef> rows = jdbc.query(
        "SELECT task_id,version,trigger_at,namespace,application,callback,handler_version,recovery"
            + " FROM kairos_schedule s WHERE trigger_at<=? AND (trigger_at>? OR (trigger_at=? AND"
            + " task_id>?))" + filter + " ORDER BY trigger_at,task_id LIMIT ?",
        this::taskRef, args.toArray());
    return ownedHints(rows);
  }

  private record Route(String namespace, String application, String callback, int version) {}

  // Bound SQL size. One report suppresses three overdue scans, even when more queued
  // hints for this route arrive in the meantime. Future preloading is never suppressed.
  private final Map<Route, Integer> unavailable = new LinkedHashMap<>();

  @Override
  public void routeUnavailable(TaskRef ref) {
    Route route = new Route(ref.namespace(), ref.application(), ref.callback(), ref.handlerVersion());
    synchronized (unavailable) {
      if (unavailable.size() < 64) unavailable.putIfAbsent(route, 3);
    }
  }

  private String deferUnavailable(List<Object> args) {
    StringBuilder sql = new StringBuilder();
    synchronized (unavailable) {
      var iterator = unavailable.entrySet().iterator();
      while (iterator.hasNext()) {
        var entry = iterator.next();
        Route route = entry.getKey();
        sql.append(" AND NOT (namespace=? AND application=? AND callback=? AND handler_version=?)");
        Collections.addAll(args, route.namespace(), route.application(), route.callback(), route.version());
        if (entry.getValue() == 1) iterator.remove();
        else entry.setValue(entry.getValue() - 1);
      }
    }
    return sql.toString();
  }

  @Override
  public synchronized List<TaskRef> loadFair(long afterTime, long horizon, int limit) {
    List<Object> args = new ArrayList<>(List.of(afterTime, horizon));
    String exclusion = shards == null ? "" : shards.filter(args);
    if (!unreadableIds.isEmpty()) {
      exclusion += " AND task_id NOT IN (" + String.join(",", Collections.nCopies(unreadableIds.size(), "?")) + ")";
      args.addAll(unreadableIds);
    }
    if (afterTime < 0) exclusion += deferUnavailable(args);
    return ownedHints(indexed.load(afterTime, limit, exclusion, args));
  }

  // Bounded local lock striping avoids consuming JDBC connections behind the same hot group.
  // The ref is only a hint. Admission still locks and reads the actual task and group in MySQL.
  private final ReentrantLock[] admission = admissionLocks();

  private static ReentrantLock[] admissionLocks() {
    ReentrantLock[] locks = new ReentrantLock[256];
    for (int i = 0; i < locks.length; i++) locks[i] = new ReentrantLock(true);
    return locks;
  }

  @Override
  public Optional<Execution> claim(TaskRef ref, String instance, long leaseMillis) {
    int hash = Objects.hash(ref.namespace(), ref.application());
    ReentrantLock lock = admission[Math.floorMod(hash, admission.length)];
    lock.lock();
    try {
      return admit(ref, () -> claimLocked(ref.id(), ref.version(), instance, leaseMillis, ref));
    } finally {
      lock.unlock();
    }
  }

  @Override
  public Optional<Execution> claim(String id, long version, String instance, long leaseMillis) {
    if (shards != null) return Optional.empty();
    return transaction(() -> claimLocked(id, version, instance, leaseMillis, null));
  }

  private Optional<Execution> claimLocked(
      String id, long version, String instance, long leaseMillis, TaskRef hint) {
    TaskView t = byId(id, true).orElse(null);
    if (t == null
        || (hint != null && !matchesRoute(t, hint))
        || t.version() != version
        || (t.status() != TaskStatus.WAITING && t.status() != TaskStatus.RETRY_WAIT))
      return Optional.empty();
    // InnoDB REPEATABLE READ establishes its read view at the first consistent read.
    // Acquire this current-read lock before *any* ordinary query or policy callback:
    // a waiter must count admissions committed by the previous group-lock owner.
    var lockedGroup =
        jdbc.queryForList(
            "SELECT id FROM kairos_group_runtime WHERE id=? FOR UPDATE",
            String.class,
            GroupPolicy.id(t.request().namespace(), t.request().application()));
    if (lockedGroup.isEmpty())
      throw new IllegalStateException(
          "Missing group runtime; apply the core migration before dispatch");
    long time = now();
    if (t.nextTriggerAt() > time) return Optional.empty();
    TaskRef row = scheduleRow(t.id());
    if (row == null || !matchesRoute(t, row)) return Optional.empty();
    boolean recovery = row.recovery();
    if (!recovery && unresolved(t)) {
      preserveUncertainty(t, time);
      return Optional.empty();
    }
    if (TaskTiming.expiredBeforeStart(t, time, recovery)
        || (recovery && !hasRecoveryAttempts(t))) {
      if (recovery) {
        jdbc.update("UPDATE kairos_task SET status='UNKNOWN',version=version+1 WHERE id=?", id);
        jdbc.update("DELETE FROM kairos_schedule WHERE task_id=?", id);
        event(id, null, "RECOVERY_BUDGET_EXHAUSTED", "", time);
      } else expireUnstarted(t, time);
      return Optional.empty();
    }
    GroupPolicy gp = policy(t.request());
    if (!gp.dispatching()) return Optional.empty();
    if (!withinQuota(t, gp, instance, time)) return Optional.empty();
    String attempt = UUID.randomUUID().toString(), token = UUID.randomUUID().toString();
    jdbc.update(
        "INSERT INTO"
            + " kairos_task_attempt(id,task_id,token,instance_id,status,lease_until,created_at,recovery,execution_deadline_at)"
            + " VALUES(?,?,?,?,'DISPATCHING',?,?,?,?)",
        attempt,
        id,
        token,
        instance,
        time + leaseMillis,
        time,
        recovery,
        processingDeadline(t));
    jdbc.update(
        "UPDATE kairos_task SET status='DISPATCHING',current_attempt_id=?,version=version+1"
            + " WHERE id=?",
        attempt,
        id);
    jdbc.update("DELETE FROM kairos_schedule WHERE task_id=?", id);
    event(id, attempt, "DISPATCHING", instance, time);
    return Optional.of(
        new Execution(attempt, token, instance, byId(id, false).orElseThrow(), recovery));
  }

  private record Occupancy(long total, long local) {}

  // A check may run on a different executor. Its admission deadline is not a business permit.
  private static final String LAST_BUSINESS_ATTEMPT =
      "(SELECT b.id FROM kairos_task_attempt b WHERE b.task_id=t.id AND b.recovery=FALSE"
          + " AND b.started_at IS NOT NULL ORDER BY b.started_at DESC,b.created_at DESC,b.id DESC LIMIT 1)";

  // The group lock is held. Never turn an expired permit into permission to repeat its task.
  // Keep counting UNKNOWN while the attempted execution may still hold valid authority.
  private boolean withinQuota(TaskView task, GroupPolicy policy, String instance, long time) {
    String ns = task.request().namespace(), app = task.request().application();
    // Three equality lookups avoid scanning the full application history for an IN predicate.
    Occupancy active = jdbc.queryForObject(
        "SELECT COUNT(*),COUNT(CASE WHEN a.instance_id=? THEN 1 END)"
            + " FROM (SELECT 'DISPATCHING' AS active_status UNION ALL SELECT 'RUNNING'"
            + " UNION ALL SELECT 'UNKNOWN') active_states"
            + " JOIN kairos_task t ON t.status=active_states.active_status"
            + " LEFT JOIN kairos_task_attempt a ON a.id="
            + " CASE WHEN t.status='UNKNOWN' THEN " + LAST_BUSINESS_ATTEMPT
            + " ELSE t.current_attempt_id END"
            + " WHERE t.namespace=? AND t.application=?"
            + " AND (t.status<>'UNKNOWN' OR a.execution_deadline_at IS NULL"
            + " OR a.execution_deadline_at>?)",
        this::occupancy, instance, ns, app, time);
    if (active.total() >= policy.maxInFlight() || active.local() >= policy.maxPerExecutor())
      return false;
    // The candidate exchanges its own verification reservation for an active slot.
    Occupancy reserved = jdbc.queryForObject(
        "SELECT COUNT(*),COUNT(CASE WHEN a.instance_id=? THEN 1 END)"
            + " FROM kairos_schedule s JOIN kairos_task t ON t.id=s.task_id"
            + " LEFT JOIN kairos_task_attempt a ON a.id=" + LAST_BUSINESS_ATTEMPT
            + " WHERE s.namespace=? AND s.application=? AND s.recovery=TRUE AND s.task_id<>?"
            + " AND (a.execution_deadline_at IS NULL OR a.execution_deadline_at>?)",
        this::occupancy, instance, ns, app, task.id(), time);
    return active.total() + reserved.total() < policy.maxInFlight()
        && active.local() + reserved.local() < policy.maxPerExecutor();
  }

  private Occupancy occupancy(ResultSet row, int index) throws SQLException {
    return new Occupancy(row.getLong(1), row.getLong(2));
  }

  private record Attempt(
      String id,
      String taskId,
      String token,
      String instance,
      String status,
      long leaseUntil,
      String result,
      Long deadline,
      boolean recovery) {}

  private Optional<Attempt> attempt(String id, boolean lock) {
    Optional<Attempt> live =
        jdbc
            .query(
                "SELECT * FROM kairos_task_attempt WHERE id=?" + (lock ? " FOR UPDATE" : ""),
                (r, n) ->
                    new Attempt(
                        r.getString("id"),
                        r.getString("task_id"),
                        r.getString("token"),
                        r.getString("instance_id"),
                        r.getString("status"),
                        r.getLong("lease_until"),
                        r.getString("result_json"),
                        (Long) r.getObject("execution_deadline_at"),
                        r.getBoolean("recovery")),
                id)
            .stream()
            .findFirst();
    if (live.isPresent()) return live;
    return jdbc
        .query(
            "SELECT evidence_json FROM kairos_attempt_archive WHERE id=?",
            (r, n) -> {
              Map<String, Object> raw = Json.read(r.getString(1), Map.class);
              Map<String, Object> row = new org.springframework.util.LinkedCaseInsensitiveMap<>();
              row.putAll(raw);
              Object deadline = row.get("execution_deadline_at");
              return new Attempt(
                  (String) row.get("id"),
                  (String) row.get("task_id"),
                  (String) row.get("token"),
                  (String) row.get("instance_id"),
                  (String) row.get("status"),
                  ((Number) row.get("lease_until")).longValue(),
                  (String) row.get("result_json"),
                  deadline == null ? null : ((Number) deadline).longValue(),
                  Boolean.TRUE.equals(row.get("recovery")));
            },
            id)
        .stream()
        .findFirst();
  }

  public Optional<TaskView> taskForAttempt(String id) {
    return attempt(id, false).flatMap(a -> byId(a.taskId(), false).or(() -> archived(a.taskId())));
  }

  private boolean matches(Attempt a, AttemptSignal s) {
    return a.token().equals(s.token()) && a.instance().equals(s.instanceId());
  }

  @Override
  public boolean start(AttemptSignal s, long leaseMillis) {
    return signal(s, leaseMillis, true);
  }

  @Override
  public boolean heartbeat(AttemptSignal s, long leaseMillis) {
    return signal(s, leaseMillis, false);
  }

  private boolean signal(AttemptSignal s, long leaseMillis, boolean start) {
    Attempt snapshot = attempt(s.attemptId(), false).orElse(null);
    if (snapshot == null) return false;
    return transaction(() -> signalLocked(s, leaseMillis, start, snapshot));
  }

  private boolean signalLocked(AttemptSignal s, long leaseMillis, boolean start, Attempt snapshot) {
    TaskView t = byId(snapshot.taskId(), true).orElse(null);
    if (t == null) return false;
    Attempt a = attempt(s.attemptId(), true).orElseThrow();
    long time = now();
    if (!matches(a, s) || !a.id().equals(t.currentAttemptId())) return false;
    if (start
        && t.status() == TaskStatus.DISPATCHING
        && a.status().equals("DISPATCHING")
        && TaskTiming.expiredBeforeStart(t, time, a.recovery())) {
      if (!a.recovery()) expireUnstarted(t, time);
      return false;
    }
    Long deadline = a.deadline();
    if (deadline == null && a.status().equals("RUNNING")) {
      // Rolling/legacy protection: initialize from the original start, never this heartbeat.
      long originalStart = t.startedAt() != null ? t.startedAt() : t.createdAt();
      deadline =
          Math.min(
              originalStart + t.request().policy().executionTimeoutMillis(), processingDeadline(t));
      jdbc.update(
          "UPDATE kairos_task_attempt SET execution_deadline_at=? WHERE id=? AND"
              + " execution_deadline_at IS NULL",
          deadline,
          a.id());
    }
    if (a.leaseUntil() <= time
        || (deadline != null && deadline <= time)
        || processingDeadline(t) <= time) return false;
    if (t.status() == TaskStatus.RUNNING && a.status().equals("RUNNING")) {
      jdbc.update(
          "UPDATE kairos_task_attempt SET lease_until=? WHERE id=?", time + leaseMillis, a.id());
      return true;
    }
    if (!start || t.status() != TaskStatus.DISPATCHING || !a.status().equals("DISPATCHING"))
      return false;
    jdbc.update(
        "UPDATE kairos_task_attempt SET"
            + " status='RUNNING',started_at=?,lease_until=?,execution_deadline_at=? WHERE"
            + " id=?",
        time,
        time + leaseMillis,
        Math.min(time + t.request().policy().executionTimeoutMillis(), processingDeadline(t)),
        a.id());
    jdbc.update(
        "UPDATE kairos_task SET"
            + " status='RUNNING',attempts=attempts+?,started_at=?,version=version+1 WHERE"
            + " id=?",
        a.recovery() ? 0 : 1,
        time,
        t.id());
    event(t.id(), a.id(), "RUNNING", "", time);
    startObserver.accept(Math.max(0, time - t.scheduledAt()));
    return true;
  }

  @Override
  public boolean complete(Completion c) {
    CompletionReceipt receipt = receive(c);
    return receipt == CompletionReceipt.APPLIED || receipt == CompletionReceipt.DUPLICATE;
  }

  public CompletionReceipt receive(Completion c) {
    AttemptSignal s = c.signal();
    Attempt snapshot = attempt(s.attemptId(), false).orElse(null);
    if (snapshot == null) return CompletionReceipt.REJECTED;
    return transaction(() -> receiveLocked(c, s, snapshot));
  }

  private CompletionReceipt receiveLocked(Completion c, AttemptSignal s, Attempt snapshot) {
    TaskView t = byId(snapshot.taskId(), true).orElse(null);
    if (t == null) return archivedCompletion(c);
    Attempt a = attempt(s.attemptId(), true).orElseThrow();
    long time = now();
    if (!matches(a, s)) return CompletionReceipt.REJECTED;
    if (c.lateEvidence()) return saveEvidence(a, c.result());
    String result = Json.write(c.result());
    // Acknowledging the identical old result must not mutate the current attempt.
    if (a.result() != null)
      return a.result().equals(result)
          ? (a.status().equals("LATE")
              ? CompletionReceipt.LATE_RECORDED
              : CompletionReceipt.DUPLICATE)
          : CompletionReceipt.REJECTED;
    if (c.result().outcome() == TaskResult.Outcome.EXPIRED
        && a.id().equals(t.currentAttemptId())
        && !a.recovery()
        && (t.status() == TaskStatus.RUNNING || t.status() == TaskStatus.DISPATCHING)
        && (a.status().equals("RUNNING") || a.status().equals("DISPATCHING"))
        && TaskTiming.expiredBeforeStart(t, time, false)) {
      jdbc.update(
          "UPDATE kairos_task_attempt SET status='EXPIRED',result_json=?,finished_at=? WHERE id=?",
          result,
          time,
          a.id());
      jdbc.update(
          "UPDATE kairos_task SET status='EXPIRED',finished_at=?,version=version+1 WHERE id=?",
          time,
          t.id());
      jdbc.update("DELETE FROM kairos_schedule WHERE task_id=?", t.id());
      event(t.id(), a.id(), "EXPIRED_UNENTERED", c.result().message(), time);
      return CompletionReceipt.APPLIED;
    }
    if (!a.id().equals(t.currentAttemptId())
        || t.status() != TaskStatus.RUNNING
        || !a.status().equals("RUNNING")
        || a.leaseUntil() <= time
        || (a.deadline() != null && a.deadline() <= time)) {
      jdbc.update(
          "UPDATE kairos_task_attempt SET result_json=?,status='LATE',finished_at=? WHERE"
              + " id=?",
          result,
          time,
          a.id());
      if (a.id().equals(t.currentAttemptId())
          && (t.status() == TaskStatus.RUNNING || t.status() == TaskStatus.DISPATCHING)) {
        jdbc.update("UPDATE kairos_task SET status='UNKNOWN',version=version+1 WHERE id=?", t.id());
        scheduleRecovery(byId(t.id(), false).orElseThrow(), time);
      }
      event(t.id(), a.id(), "LATE_RESULT", result, time);
      return CompletionReceipt.LATE_RECORDED;
    }
    TaskStatus state =
        switch (c.result().outcome()) {
          case SUCCESS -> TaskStatus.SUCCEEDED;
          case FAILURE -> TaskStatus.FAILED;
          case UNKNOWN, EXPIRED -> TaskStatus.UNKNOWN;
          case RETRY ->
              a.recovery()
                  ? TaskStatus.UNKNOWN
                  : (t.attempts() < t.request().maxAttempts() && time < processingDeadline(t)
                      ? TaskStatus.RETRY_WAIT
                      : TaskStatus.FAILED);
        };
    long next =
        state == TaskStatus.RETRY_WAIT
            ? time + retryDelay(t, c.result().retryDelayMillis())
            : t.nextTriggerAt();
    jdbc.update(
        "UPDATE kairos_task_attempt SET status=?,result_json=?,finished_at=? WHERE id=?",
        state.name(),
        result,
        time,
        a.id());
    jdbc.update(
        "UPDATE kairos_task SET status=?,next_trigger_at=?,finished_at=?,version=version+1"
            + " WHERE id=?",
        state.name(),
        next,
        state == TaskStatus.RETRY_WAIT || state == TaskStatus.UNKNOWN ? null : time,
        t.id());
    TaskView updated = byId(t.id(), false).orElseThrow();
    if (state == TaskStatus.RETRY_WAIT) schedule(updated, a.recovery());
    if (state == TaskStatus.UNKNOWN) scheduleRecovery(updated, time);
    event(t.id(), a.id(), state.name(), c.result().message(), time);
    return CompletionReceipt.APPLIED;
  }

  private String expiryCursor = "";
  private volatile boolean expiryDamaged, leaseDamaged;
  private boolean expiryPassFailed;
  // Exclude only confirmed decoding failures from hint loading. The expiry scanner always
  // revisits them. Bound both memory use and SQL parameter count during widespread damage.
  private static final int MAX_UNREADABLE_IDS = 256;
  private final Set<String> unreadableIds = new HashSet<>();
  private final Set<String> failedThisPass = new HashSet<>();
  private record LeaseCursor(long until, String id) {}
  private LeaseCursor leaseCursor;

  public boolean hasUnreadableTasks() {
    return expiryDamaged || leaseDamaged;
  }

  @Override
  public synchronized int expireDue(int limit, long budgetMillis) {
    if (limit < 1 || limit > 5000 || budgetMillis < 1 || budgetMillis > 30000)
      throw new IllegalArgumentException("Invalid expiry bounds");
    long stop = System.nanoTime() + budgetMillis * 1000000;
    List<String> ids =
        jdbc.queryForList(
            "SELECT id FROM kairos_task WHERE id>? AND status IN"
                + " ('WAITING','RETRY_WAIT','DISPATCHING') ORDER BY id LIMIT ?",
            String.class,
            expiryCursor,
            limit);
    if (ids.isEmpty()) {
      expiryCursor = "";
      unreadableIds.retainAll(failedThisPass);
      failedThisPass.clear();
      expiryDamaged = expiryPassFailed;
      expiryPassFailed = false;
      return 0;
    }
    int expired = 0;
    boolean processed = false;
    for (String id : ids) {
      if (processed && System.nanoTime() >= stop) break;
      processed = true;
      try {
        if (transaction(() -> expireCandidate(id))) expired++;
        unreadableIds.remove(id);
      } catch (UnreadableTask invalid) {
        expiryDamaged = true;
        expiryPassFailed = true;
        if (unreadableIds.size() < MAX_UNREADABLE_IDS) unreadableIds.add(id);
        if (unreadableIds.contains(id)) failedThisPass.add(id);
        LOG.error("Expiry skipped unreadable task {}", id);
      }
      expiryCursor = id;
    }
    return expired;
  }

  private boolean expireCandidate(String id) {
    TaskView t = byId(id, true).orElse(null);
    if (t == null
        || (t.status() != TaskStatus.WAITING
            && t.status() != TaskStatus.RETRY_WAIT
            && t.status() != TaskStatus.DISPATCHING)) return false;
    long time = now();
    boolean recovery;
    if (t.status() == TaskStatus.DISPATCHING) {
      if (t.currentAttemptId() == null) return false;
      Attempt a = attempt(t.currentAttemptId(), true).orElse(null);
      if (a == null || !id.equals(a.taskId()) || !a.status().equals("DISPATCHING")) return false;
      recovery = a.recovery();
    } else {
      TaskRef row = scheduleRow(id);
      if (row == null || !matchesRoute(t, row)) {
        // Only reconstruct a pristine task. A retry with lost metadata may be a read-only check.
        if (t.status() != TaskStatus.WAITING || t.attempts() != 0 || t.currentAttemptId() != null
            || t.startedAt() != null || (row != null && row.recovery())) {
          preserveUncertainty(t, time);
          return false;
        }
        schedule(t, false);
        event(id, null, "SCHEDULE_RESTORED", "Unstarted task", time);
        recovery = false;
      } else {
        recovery = row.recovery();
        if (!recovery && unresolved(t)) {
          preserveUncertainty(t, time);
          return false;
        }
      }
    }
    if (recovery) {
      if (!TaskTiming.expiredBeforeStart(t, time, true)) return false;
      jdbc.update("UPDATE kairos_task SET status='UNKNOWN',version=version+1 WHERE id=?", id);
      jdbc.update("DELETE FROM kairos_schedule WHERE task_id=?", id);
      if (t.status() == TaskStatus.DISPATCHING)
        jdbc.update(
            "UPDATE kairos_task_attempt SET status='EXPIRED',finished_at=? WHERE id=?",
            time,
            t.currentAttemptId());
      event(
          id,
          t.currentAttemptId(),
          "RECOVERY_BUDGET_EXHAUSTED",
          "Original uncertainty retained",
          time);
      return true;
    }
    if (t.request().policy().latePolicy() == TaskPolicy.LatePolicy.SKIP
        && t.request().policy().lateDeadlineAt() == null) {
      Integer existing =
          jdbc.queryForObject(
              "SELECT COUNT(*) FROM kairos_task_event WHERE task_id=? AND"
                  + " event_type='LEGACY_SKIP_WITHOUT_DEADLINE'",
              Integer.class,
              id);
      if (existing == 0)
        event(
            id, null, "LEGACY_SKIP_WITHOUT_DEADLINE", "Business deadline cannot be inferred", time);
    }
    if (!TaskTiming.expiredBeforeStart(t, time, false)) return false;
    expireUnstarted(t, time);
    return true;
  }

  private void expireUnstarted(TaskView t, long time) {
    if (t.currentAttemptId() != null) {
      Attempt a = attempt(t.currentAttemptId(), true).orElse(null);
      if (a != null && (a.status().equals("RUNNING") || a.recovery())) return;
      if (a != null && a.status().equals("DISPATCHING"))
        jdbc.update(
            "UPDATE kairos_task_attempt SET status='EXPIRED',finished_at=? WHERE id=?",
            time,
            t.currentAttemptId());
    }
    jdbc.update(
        "UPDATE kairos_task SET status='EXPIRED',finished_at=?,version=version+1 WHERE id=?",
        time,
        t.id());
    jdbc.update("DELETE FROM kairos_schedule WHERE task_id=?", t.id());
    event(
        t.id(),
        t.currentAttemptId(),
        "EXPIRED",
        "Start deadline reached: " + TaskTiming.startDeadline(t, false),
        time);
  }

  @Override
  public synchronized void recover(int limit) {
    long time = now();
    String sql = "SELECT lease_until,id FROM kairos_task_attempt WHERE status IN"
        + " ('DISPATCHING','RUNNING') AND (lease_until<=? OR execution_deadline_at<=?)";
    List<Object> args = new ArrayList<>(List.of(time, time));
    if (leaseCursor != null) {
      sql += " AND (lease_until>? OR (lease_until=? AND id>?))";
      args.add(leaseCursor.until());
      args.add(leaseCursor.until());
      args.add(leaseCursor.id());
    }
    args.add(limit);
    List<LeaseCursor> candidates = jdbc.query(sql + " ORDER BY lease_until,id LIMIT ?",
        (row, n) -> new LeaseCursor(row.getLong(1), row.getString(2)), args.toArray());
    boolean resume = leaseCursor != null;
    boolean failed = false;
    for (LeaseCursor candidate : candidates) {
      Attempt snapshot = attempt(candidate.id(), false).orElse(null);
      if (snapshot == null) continue;
      try {
        transaction(() -> recoverLocked(snapshot));
      } catch (UnreadableTask invalid) {
        failed = true;
        LOG.error("Lease recovery skipped unreadable task {}", snapshot.taskId());
      }
    }
    // Only paginate past failures. Normally always take the oldest outstanding lease.
    if (!resume || failed) leaseDamaged = failed;
    leaseCursor = (resume || failed) && !candidates.isEmpty() && candidates.size() == limit
        ? candidates.get(candidates.size() - 1) : null;
  }

  private Void recoverLocked(Attempt snapshot) {
    String id = snapshot.id();
    TaskView t = byId(snapshot.taskId(), true).orElse(null);
    if (t == null || !id.equals(t.currentAttemptId())) return null;
    Attempt a = attempt(id, true).orElse(null);
    long time = now();
    if (a == null
        || (a.leaseUntil() > time && (a.deadline() == null || a.deadline() > time))
        || (!a.status().equals("DISPATCHING") && !a.status().equals("RUNNING")))
      return null;
    TaskStatus target =
        a.status().equals("DISPATCHING") && !a.recovery()
            ? TaskStatus.WAITING : TaskStatus.UNKNOWN;
    jdbc.update(
        "UPDATE kairos_task_attempt SET status='EXPIRED',finished_at=? WHERE id=?",
        time,
        id);
    jdbc.update(
        "UPDATE kairos_task SET status=?,current_attempt_id=?,version=version+1 WHERE"
            + " id=?",
        target.name(),
        target == TaskStatus.UNKNOWN ? a.id() : null,
        t.id());
    TaskView updated = byId(t.id(), false).orElseThrow();
    if (target == TaskStatus.WAITING) schedule(updated, false);
    else scheduleRecovery(updated, time);
    event(t.id(), id, "LEASE_EXPIRED", target.name(), time);
    return null;
  }

  public List<Map<String, Object>> events(String ns, String app, String taskId, int limit) {
    if (find(ns, app, taskId).isEmpty()) return List.of();
    if (byId(taskId, false).isEmpty())
      return archivedEvidence("kairos_event_archive", taskId, limit);
    return jdbc.queryForList(
        "SELECT id,attempt_id,event_type,detail,created_at FROM kairos_task_event WHERE task_id=?"
            + " ORDER BY created_at DESC,id DESC LIMIT ?",
        taskId,
        Math.min(Math.max(limit, 1), 500));
  }

  public List<Map<String, Object>> attempts(String ns, String app, String taskId, int limit) {
    if (find(ns, app, taskId).isEmpty()) return List.of();
    if (byId(taskId, false).isEmpty())
      return withEvidence(archivedEvidence("kairos_attempt_archive", taskId, limit));
    return withEvidence(
        jdbc.queryForList(
            "SELECT"
                + " id,instance_id,status,lease_until,execution_deadline_at,recovery,started_at,finished_at,result_json,created_at"
                + " FROM kairos_task_attempt WHERE task_id=? ORDER BY created_at DESC,id DESC LIMIT"
                + " ?",
            taskId,
            Math.min(Math.max(limit, 1), 500)));
  }

  public boolean resolve(String ns, String app, String id, TaskResult result) {
    if (result.outcome() == TaskResult.Outcome.UNKNOWN)
      throw new IllegalArgumentException("Choose SUCCESS, FAILURE or RETRY");
    return transaction(
        () -> {
          TaskView t = byId(id, true).orElse(null);
          if (t == null
              || !t.request().namespace().equals(ns)
              || !t.request().application().equals(app)
              || t.status() != TaskStatus.UNKNOWN) return false;
          long time = now();
          TaskStatus status =
              switch (result.outcome()) {
                case SUCCESS -> TaskStatus.SUCCEEDED;
                case FAILURE -> TaskStatus.FAILED;
                case RETRY -> {
                  if (t.attempts() >= t.request().maxAttempts())
                    throw new IllegalArgumentException("Attempt limit exhausted");
                  yield TaskStatus.RETRY_WAIT;
                }
                default -> throw new IllegalArgumentException("Unsupported resolution");
              };
          jdbc.update(
              "UPDATE kairos_task SET"
                  + " status=?,next_trigger_at=?,current_attempt_id=NULL,finished_at=?,version=version+1"
                  + " WHERE id=?",
              status.name(),
              time + result.retryDelayMillis(),
              status == TaskStatus.RETRY_WAIT ? null : time,
              id);
          if (status == TaskStatus.RETRY_WAIT) schedule(byId(id, false).orElseThrow(), false);
          event(id, t.currentAttemptId(), "RESOLVED_" + status.name(), result.message(), time);
          return true;
        });
  }

  public long count(TaskStatus status) {
    return jdbc.queryForObject(
        "SELECT COUNT(*) FROM kairos_task WHERE status=?", Long.class, status.name());
  }

  public Map<TaskStatus, Long> countByStatus(String namespace, String application) {
    Map<TaskStatus, Long> result = new EnumMap<>(TaskStatus.class);
    List<Map<String, Object>> rows =
        jdbc.queryForList(
            "SELECT status,COUNT(*) AS total FROM kairos_task WHERE namespace=? AND application=?"
                + " GROUP BY status",
            namespace,
            application);
    for (Map<String, Object> row : rows)
      result.put(
          TaskStatus.valueOf((String) row.get("status")), ((Number) row.get("total")).longValue());
    return result;
  }

  public long overdueMillis(String namespace, String application) {
    Long oldest =
        jdbc.queryForObject(
            "SELECT MIN(trigger_at) FROM kairos_schedule WHERE namespace=? AND application=?",
            Long.class,
            namespace,
            application);
    return oldest == null ? 0 : Math.max(0, now() - oldest);
  }

  public long overdueMillis() {
    Long oldest =
        jdbc.queryForObject(
            "SELECT MIN(next_trigger_at) FROM kairos_task WHERE status IN ('WAITING','RETRY_WAIT')",
            Long.class);
    return oldest == null ? 0 : Math.max(0, now() - oldest);
  }

  private CompletionReceipt saveEvidence(Attempt attempt, TaskResult result) {
    String encoded = Json.write(result), hash;
    try {
      hash =
          java.util.HexFormat.of()
              .formatHex(
                  java.security.MessageDigest.getInstance("SHA-256")
                      .digest(encoded.getBytes(java.nio.charset.StandardCharsets.UTF_8)));
    } catch (java.security.NoSuchAlgorithmException impossible) {
      throw new IllegalStateException(impossible);
    }
    int exists =
        jdbc.queryForObject(
            "SELECT COUNT(*) FROM kairos_attempt_evidence WHERE attempt_id=? AND result_hash=?",
            Integer.class,
            attempt.id(),
            hash);
    if (exists == 0)
      jdbc.update(
          "INSERT INTO"
              + " kairos_attempt_evidence(attempt_id,task_id,result_hash,result_json,received_at)"
              + " VALUES(?,?,?,?,?)",
          attempt.id(),
          attempt.taskId(),
          hash,
          encoded,
          now());
    return CompletionReceipt.LATE_RECORDED;
  }

  private List<Map<String, Object>> withEvidence(List<Map<String, Object>> attempts) {
    for (Map<String, Object> row : attempts)
      row.put(
          "evidence",
          jdbc.queryForList(
              "SELECT result_hash,result_json,received_at FROM kairos_attempt_evidence WHERE"
                  + " attempt_id=? ORDER BY received_at DESC,result_hash LIMIT 100",
              row.get("id")));
    return attempts;
  }

  private CompletionReceipt archivedCompletion(Completion completion) {
    var rows =
        jdbc.queryForList(
            "SELECT evidence_json FROM kairos_attempt_archive WHERE id=? FOR UPDATE",
            completion.signal().attemptId());
    if (rows.isEmpty()) return CompletionReceipt.REJECTED;
    Map<String, Object> raw = Json.read((String) rows.get(0).get("evidence_json"), Map.class);
    Map<String, Object> row = new org.springframework.util.LinkedCaseInsensitiveMap<>();
    row.putAll(raw);
    if (!Objects.equals(row.get("token"), completion.signal().token())
        || !Objects.equals(row.get("instance_id"), completion.signal().instanceId()))
      return CompletionReceipt.REJECTED;
    if (completion.lateEvidence())
      return saveEvidence(
          attempt(completion.signal().attemptId(), false).orElseThrow(), completion.result());
    String result = Json.write(completion.result());
    if (row.get("result_json") != null)
      return row.get("result_json").equals(result)
          ? ("LATE".equals(row.get("status"))
              ? CompletionReceipt.LATE_RECORDED
              : CompletionReceipt.DUPLICATE)
          : CompletionReceipt.REJECTED;
    row.put("result_json", result);
    row.put("status", "LATE");
    row.put("finished_at", now());
    jdbc.update(
        "UPDATE kairos_attempt_archive SET evidence_json=? WHERE id=?",
        Json.write(row),
        completion.signal().attemptId());
    return CompletionReceipt.LATE_RECORDED;
  }

  private List<Map<String, Object>> archivedEvidence(String table, String taskId, int limit) {
    return jdbc.query(
        "SELECT evidence_json FROM "
            + table
            + " WHERE task_id=? ORDER BY created_at DESC,id DESC LIMIT ?",
        (r, n) -> {
          Map<String, Object> parsed = Json.read(r.getString(1), Map.class);
          Map<String, Object> row = new org.springframework.util.LinkedCaseInsensitiveMap<>();
          row.putAll(parsed);
          row.remove("token");
          return row;
        },
        taskId,
        Math.min(500, Math.max(1, limit)));
  }

  private long processingDeadline(TaskView t) {
    return TaskTiming.processingDeadline(t);
  }

  private long retryDelay(TaskView t, long requested) {
    TaskPolicy p = t.request().policy();
    // Keep the historical handler-requested delay when it explicitly specifies one.
    long exponential = p.retryBaseMillis();
    for (int i = 1; i < t.attempts() && exponential < p.retryMaxMillis(); i++)
      exponential = Math.min(p.retryMaxMillis(), exponential * 2);
    return requested > 0 ? Math.min(requested, p.retryMaxMillis()) : exponential;
  }

  private boolean hasRecoveryAttempts(TaskView t) {
    TaskPolicy p = t.request().policy();
    if (p.unknownPolicy() != TaskPolicy.UnknownPolicy.VERIFY) return false;
    int n =
        jdbc.queryForObject(
            "SELECT COUNT(*) FROM kairos_task_attempt WHERE task_id=? AND recovery=TRUE",
            Integer.class,
            t.id());
    return n < p.maxRecoveryAttempts();
  }

  private void scheduleRecovery(TaskView t, long time) {
    scheduleRecovery(t, time, 0);
  }

  private void scheduleRecovery(TaskView t, long time, long minimumDelay) {
    TaskPolicy p = t.request().policy();
    if (time >= processingDeadline(t) || !hasRecoveryAttempts(t)) return;
    jdbc.update(
        "UPDATE kairos_task SET status='RETRY_WAIT',next_trigger_at=?,version=version+1 WHERE id=?",
        time + Math.max(minimumDelay, p.retryBaseMillis()),
        t.id());
    schedule(byId(t.id(), false).orElseThrow(), true);
  }

  public Optional<AttemptView> attemptStatus(AttemptSignal signal) {
    Attempt a = attempt(signal.attemptId(), false).orElse(null);
    if (a == null || !matches(a, signal)) return Optional.empty();
    long time = now();
    TaskView t = byId(a.taskId(), false).orElse(null);
    boolean valid =
        t != null
            && a.id().equals(t.currentAttemptId())
            && (a.status().equals("RUNNING") || a.status().equals("DISPATCHING"))
            && a.leaseUntil() > time
            && (a.deadline() == null || a.deadline() > time);
    return Optional.of(
        new AttemptView(
            a.id(),
            a.taskId(),
            a.instance(),
            a.status(),
            valid,
            a.leaseUntil(),
            a.deadline(),
            a.result() == null ? null : Json.read(a.result(), TaskResult.class),
            time));
  }

  /** Only a definitive refusal before start may revoke the dispatch permit. */
  public boolean reject(AttemptSignal signal, long delayMillis) {
    Attempt snapshot = attempt(signal.attemptId(), false).orElse(null);
    if (snapshot == null) return false;
    return transaction(() -> rejectLocked(signal, delayMillis, snapshot));
  }

  private boolean rejectLocked(AttemptSignal signal, long delayMillis, Attempt snapshot) {
    TaskView t = byId(snapshot.taskId(), true).orElse(null);
    Attempt a = attempt(signal.attemptId(), true).orElse(null);
    if (t == null
        || a == null
        || !matches(a, signal)
        || !a.id().equals(t.currentAttemptId())
        || t.status() != TaskStatus.DISPATCHING
        || !a.status().equals("DISPATCHING")) return false;
    long time = now();
    jdbc.update(
        "UPDATE kairos_task_attempt SET status='REJECTED',finished_at=? WHERE id=?",
        time,
        a.id());
    long delay = Math.min(30000, Math.max(10, delayMillis));
    if (a.recovery()) {
      jdbc.update("UPDATE kairos_task SET status='UNKNOWN',version=version+1 WHERE id=?", t.id());
      scheduleRecovery(t, time, delay);
    } else {
      jdbc.update(
          "UPDATE kairos_task SET"
              + " status='WAITING',current_attempt_id=NULL,next_trigger_at=?,version=version+1"
              + " WHERE id=?",
          time + delay,
          t.id());
      schedule(byId(t.id(), false).orElseThrow(), false);
    }
    event(t.id(), a.id(), "DELIVERY_REJECTED", "", time);
    return true;
  }

  /** Same-database archival: at most 500 tasks, one short transaction per locked task. */
  public int archiveCompleted(long finishedBefore, int limit, long maxMillis) {
    if (limit < 1 || limit > 500 || maxMillis < 1 || maxMillis > 30000)
      throw new IllegalArgumentException("Invalid cleanup bounds");
    return maintain(false, finishedBefore, limit, maxMillis);
  }

  private record HistoryCursor(long time, String id) {}

  private volatile HistoryCursor archiveCursor, purgeCursor;

  private List<HistoryCursor> historyCandidates(
      boolean purge, long before, int limit, HistoryCursor after) {
    String timestamp = purge ? "archived_at" : "finished_at";
    String key = purge ? "task_id" : "id";
    String sql = purge
        ? "SELECT archived_at,task_id FROM kairos_task_archive WHERE archived_at<?"
        : "SELECT finished_at,id FROM kairos_task WHERE status IN"
            + " ('SUCCEEDED','FAILED','CANCELLED','EXPIRED') AND finished_at<?";
    List<Object> args = new ArrayList<>();
    args.add(before);
    if (after != null) {
      sql += " AND (" + timestamp + ">? OR (" + timestamp + "=? AND " + key + ">?))";
      Collections.addAll(args, after.time(), after.time(), after.id());
    }
    args.add(limit);
    return jdbc.query(sql + " ORDER BY " + timestamp + "," + key + " LIMIT ?",
        (row, n) -> new HistoryCursor(row.getLong(1), row.getString(2)), args.toArray());
  }

  private int maintain(boolean purge, long before, int limit, long maxMillis) {
    long stop = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(maxMillis);
    HistoryCursor after = purge ? purgeCursor : archiveCursor;
    List<HistoryCursor> page = historyCandidates(purge, before, limit, after);
    if (after != null && page.isEmpty()) page = historyCandidates(purge, before, limit, null);
    int completed = 0;
    HistoryCursor last = null;
    for (HistoryCursor candidate : page) {
      if (last != null && System.nanoTime() >= stop) break;
      String id = candidate.id();
      boolean done;
      try {
        done = purge ? transaction(() -> purgeLocked(id, before, stop))
            : transaction(() -> archiveLocked(id, before));
      } catch (UnreadableTask invalid) {
        LOG.error("History maintenance skipped unreadable task {}", id);
        done = false;
      }
      if (done) completed++;
      last = candidate;
    }
    // Hints only. A skipped row is revisited after wrap, including partially purged rows.
    if (purge) purgeCursor = last;
    else archiveCursor = last;
    return completed;
  }

  private boolean archiveLocked(String id, long finishedBefore) {
    TaskView t = byId(id, true).orElse(null);
    if (t == null
        || t.finishedAt() == null
        || t.finishedAt() >= finishedBefore
        || !t.status().isTerminal()) return false;
    // Defer pathological histories; one archive transaction handles at most 2000
    // associated rows.
    int children =
        jdbc.queryForList(
                "SELECT id FROM kairos_task_attempt WHERE task_id=? LIMIT 2001",
                String.class,
                id)
            .size();
    if (children > 2000) return false;
    children +=
        jdbc.queryForList(
                "SELECT id FROM kairos_task_event WHERE task_id=? LIMIT 2001",
                String.class,
                id)
            .size();
    if (children > 2000) return false;
    // Use the composite primary key. A missing or mismatched receipt must retain the hot row.
    if (!lockReceipt(t)) return false;
    updateReceipt(t);
    jdbc.update(
        "INSERT INTO kairos_task_archive(task_id,task_json,archived_at) VALUES(?,?,?)",
        id,
        Json.write(t),
        now());
    for (var row :
        jdbc.queryForList("SELECT * FROM kairos_task_attempt WHERE task_id=?", id))
      jdbc.update(
          "INSERT INTO kairos_attempt_archive(id,task_id,evidence_json,created_at)"
              + " VALUES(?,?,?,?)",
          row.get("id"),
          id,
          Json.write(row),
          row.get("created_at"));
    for (var row :
        jdbc.queryForList("SELECT * FROM kairos_task_event WHERE task_id=?", id))
      jdbc.update(
          "INSERT INTO kairos_event_archive(id,task_id,evidence_json,created_at)"
              + " VALUES(?,?,?,?)",
          row.get("id"),
          id,
          Json.write(row),
          row.get("created_at"));
    jdbc.update("DELETE FROM kairos_schedule WHERE task_id=?", id);
    jdbc.update("DELETE FROM kairos_task_event WHERE task_id=?", id);
    jdbc.update("DELETE FROM kairos_task_attempt WHERE task_id=?", id);
    jdbc.update("DELETE FROM kairos_task WHERE id=?", id);
    return true;
  }

  /**
   * Explicit history retention operation; no scheduler invokes it automatically. Returns fully
   * removed tasks. Each candidate removes at most 2000 associated rows; a large history can
   * therefore make progress while returning zero and is resumed by a later call. Limits: 1..500
   * candidates and 1..30000 ms of cooperative work, one transaction per candidate. Compact
   * idempotency tombstones are always retained. Missing/active/UNKNOWN sources are skipped.
   */
  public int purgeArchived(long archivedBefore, int limit, long maxMillis) {
    if (limit < 1 || limit > 500 || maxMillis < 1 || maxMillis > 30000)
      throw new IllegalArgumentException("Invalid history purge bounds");
    return maintain(true, archivedBefore, limit, maxMillis);
  }

  private boolean purgeLocked(String id, long archivedBefore, long stop) {
    var records =
        jdbc.queryForList(
            "SELECT task_json,archived_at FROM kairos_task_archive WHERE task_id=? FOR"
                + " UPDATE",
            id);
    if (records.isEmpty()
        || ((Number) records.get(0).get("archived_at")).longValue() >= archivedBefore)
      return false;
    TaskView task;
    try {
      task = Json.read((String) records.get(0).get("task_json"), TaskView.class);
    } catch (IllegalArgumentException invalid) {
      throw new UnreadableTask(id);
    }
    if (task == null || task.status() == null || task.request() == null)
      throw new UnreadableTask(id);
    if (!id.equals(task.id()) || !task.status().isTerminal()) return false;
    if (byId(id, false).isPresent()
        || !jdbc.queryForList(
                "SELECT task_id FROM kairos_schedule WHERE task_id=? LIMIT 1",
                String.class,
                id)
            .isEmpty()
        || !jdbc.queryForList(
                "SELECT id FROM kairos_task_attempt WHERE task_id=? LIMIT 1",
                String.class,
                id)
            .isEmpty()) return false;
    if (!lockReceipt(task)) return false;
    updateReceipt(task);
    int budget = 2000;
    budget -=
        deleteHistoryChunk(
            "kairos_attempt_evidence", id, budget, stop, "attempt_id", "result_hash");
    budget -= deleteHistoryChunk("kairos_event_archive", id, budget, stop, "id");
    deleteHistoryChunk("kairos_attempt_archive", id, budget, stop, "id");
    // Deleting attempts prevents further authenticated late inserts. Recheck evidence
    // after acquiring their delete locks: an in-flight late report may have just committed.
    if (System.nanoTime() >= stop
        || historyExists("kairos_attempt_archive", id)
        || historyExists("kairos_event_archive", id)
        || historyExists("kairos_attempt_evidence", id)) return false;
    jdbc.update("DELETE FROM kairos_task_archive WHERE task_id=?", id);
    return true;
  }

  private boolean lockReceipt(TaskView task) {
    List<String> ids = jdbc.queryForList(
        "SELECT task_id FROM kairos_idempotency WHERE namespace=? AND idempotency_key=? FOR UPDATE",
        String.class, task.request().namespace(), task.request().idempotencyKey());
    return ids.size() == 1 && task.id().equals(ids.get(0));
  }

  private void updateReceipt(TaskView task) {
    jdbc.update(
        "UPDATE kairos_idempotency SET request_hash=?,receipt_json=? WHERE namespace=?"
            + " AND idempotency_key=? AND task_id=?",
        fingerprint(task.request()), receipt(task), task.request().namespace(),
        task.request().idempotencyKey(), task.id());
  }

  private boolean historyExists(String table, String taskId) {
    return !jdbc.queryForList(
            "SELECT task_id FROM " + table + " WHERE task_id=? LIMIT 1 FOR UPDATE",
            String.class,
            taskId)
        .isEmpty();
  }

  private int deleteHistoryChunk(
      String table, String taskId, int limit, long stop, String... keys) {
    if (limit < 1 || System.nanoTime() >= stop) return 0;
    // Table/key identifiers are private compile-time constants at all call sites.
    List<Map<String, Object>> rows =
        jdbc.queryForList(
            "SELECT " + String.join(",", keys) + " FROM " + table + " WHERE task_id=? LIMIT ?",
            taskId,
            limit);
    String sql = "DELETE FROM " + table + " WHERE task_id=?";
    for (String key : keys) sql += " AND " + key + "=?";
    int deleted = 0;
    for (var row : rows) {
      if (System.nanoTime() >= stop) break;
      Object[] arguments = new Object[keys.length + 1];
      arguments[0] = taskId;
      for (int i = 0; i < keys.length; i++) arguments[i + 1] = row.get(keys[i]);
      deleted += jdbc.update(sql, arguments);
    }
    return deleted;
  }

  private void event(String task, String attempt, String type, String detail, long time) {
    jdbc.update(
        "INSERT INTO kairos_task_event(id,task_id,attempt_id,event_type,detail,created_at)"
            + " VALUES(?,?,?,?,?,?)",
        UUID.randomUUID().toString(),
        task,
        attempt,
        type,
        detail == null ? "" : detail.substring(0, Math.min(2000, detail.length())),
        time);
  }
}
