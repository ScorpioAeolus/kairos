package io.github.scorpioaeolus.kairos.core;

import io.github.scorpioaeolus.kairos.common.*;
import java.util.*;
import java.util.concurrent.atomic.AtomicLong;
import javax.sql.DataSource;
import org.springframework.dao.DuplicateKeyException;
import org.springframework.jdbc.core.JdbcTemplate;

public final class JdbcExecutorRegistry implements ExecutorDirectory {
  private final JdbcTemplate jdbc;
  private final TaskRepository tasks;
  private final long timeoutMillis;
  private final AtomicLong sequence = new AtomicLong();

  public JdbcExecutorRegistry(DataSource ds, TaskRepository tasks, long timeoutMillis) {
    jdbc = new JdbcTemplate(ds);
    this.tasks = tasks;
    this.timeoutMillis = timeoutMillis;
  }

  public void register(ExecutorRegistration r) {
    int n =
        jdbc.update(
            "UPDATE kairos_executor SET registration_json=?,last_heartbeat=? WHERE instance_id=?"
                + " AND namespace=? AND application=?",
            Json.write(r),
            tasks.now(),
            r.instanceId(),
            r.namespace(),
            r.application());
    if (n > 0) return;
    try {
      jdbc.update(
          "INSERT INTO"
              + " kairos_executor(instance_id,namespace,application,registration_json,last_heartbeat)"
              + " VALUES(?,?,?,?,?)",
          r.instanceId(),
          r.namespace(),
          r.application(),
          Json.write(r),
          tasks.now());
    } catch (DuplicateKeyException e) {
      int updated =
          jdbc.update(
              "UPDATE kairos_executor SET registration_json=?,last_heartbeat=? WHERE instance_id=?"
                  + " AND namespace=? AND application=?",
              Json.write(r),
              tasks.now(),
              r.instanceId(),
              r.namespace(),
              r.application());
      if (updated == 0)
        throw new IllegalArgumentException("Instance identity belongs to another application", e);
    }
  }

  public Optional<ExecutorRegistration> select(TaskRef ref) {
    List<ExecutorRegistration> candidates =
        list(ref.namespace(), ref.application()).stream()
            .filter(
                r ->
                    !r.draining()
                        && r.callbacks()
                            .contains(new CallbackKey(ref.callback(), ref.handlerVersion())))
            .toList();
    return candidates.isEmpty()
        ? Optional.empty()
        : Optional.of(
            candidates.get((int) Math.floorMod(sequence.getAndIncrement(), candidates.size())));
  }

  public List<ExecutorRegistration> list(String ns, String app) {
    return jdbc.query(
        "SELECT registration_json FROM kairos_executor WHERE namespace=? AND application=? AND"
            + " last_heartbeat>? ORDER BY instance_id",
        (r, n) -> Json.read(r.getString(1), ExecutorRegistration.class),
        ns,
        app,
        tasks.now() - timeoutMillis);
  }
}
