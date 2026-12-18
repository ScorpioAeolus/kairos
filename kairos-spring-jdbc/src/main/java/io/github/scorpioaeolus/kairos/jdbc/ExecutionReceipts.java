package io.github.scorpioaeolus.kairos.jdbc;

import io.github.scorpioaeolus.kairos.common.*;
import java.util.*;
import java.util.function.Supplier;
import javax.sql.DataSource;
import org.springframework.dao.DuplicateKeyException;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.transaction.TransactionStatus;
import org.springframework.transaction.support.*;

/** The callback must use this local JDBC transaction. Do not perform external effects inside it. */
public final class ExecutionReceipts {
  private final String namespace, application;
  private final JdbcTemplate db;
  private final TransactionTemplate tx;

  public ExecutionReceipts(DataSource source, String namespace, String application) {
    this.namespace = Checks.text(namespace, "namespace", 64);
    this.application = Checks.text(application, "application", 64);
    db = new JdbcTemplate(source);
    tx = new TransactionTemplate(new DataSourceTransactionManager(source));
  }

  private TaskRequest validate(Execution execution, String key) {
    TaskRequest request = execution.task().request();
    Checks.require(namespace.equals(request.namespace()) && application.equals(request.application()),
        "Receipt scope mismatch");
    Checks.text(key, "operationKey", 192);
    return request;
  }

  public TaskResult executeOnce(Execution execution, String operationKey, Supplier<TaskResult> action) {
    Checks.require(!execution.recovery(), "Verification must be read-only");
    validate(execution, operationKey);
    if (TransactionSynchronizationManager.isActualTransactionActive())
      throw new IllegalStateException("Receipt must own the outer business transaction");
    return tx.execute(status -> apply(status, execution, operationKey, action));
  }

  private TaskResult apply(TransactionStatus status, Execution execution, String key,
      Supplier<TaskResult> action) {
    TaskRequest r = execution.task().request();
    try {
      db.update("INSERT INTO kairos_execution_receipt(namespace,application,operation_key,"
          + "task_id,attempt_id,business_key,task_type) VALUES(?,?,?,?,?,?,?)",
          namespace, application, key, execution.task().id(), execution.attemptId(),
          r.businessKey(), r.taskType());
    } catch (DuplicateKeyException existing) {
      return read(r, key, true);
    }
    TaskResult result = Objects.requireNonNull(action.get());
    if (result.outcome() != TaskResult.Outcome.SUCCESS) {
      status.setRollbackOnly();
      return result;
    }
    int updated = db.update("UPDATE kairos_execution_receipt SET result_json=?,completed_at=?"
        + " WHERE namespace=? AND application=? AND operation_key=? AND result_json IS NULL",
        Json.write(result), System.currentTimeMillis(), namespace, application, key);
    if (updated != 1) throw new IllegalStateException("Receipt update failed");
    return result;
  }

  public TaskResult verify(Execution execution, String operationKey) {
    return read(validate(execution, operationKey), operationKey, false);
  }

  private TaskResult read(TaskRequest r, String key, boolean lock) {
    List<String> rows = db.queryForList(
        "SELECT result_json FROM kairos_execution_receipt WHERE namespace=? AND application=?"
            + " AND operation_key=? AND business_key=? AND task_type=? AND completed_at IS NOT NULL"
            + (lock ? " FOR UPDATE" : ""),
        String.class, namespace, application, key, r.businessKey(), r.taskType());
    if (rows.size() != 1 || rows.get(0) == null) return TaskResult.unknown("No confirmed receipt");
    TaskResult result = Json.read(rows.get(0), TaskResult.class);
    if (result != null && result.outcome() == TaskResult.Outcome.SUCCESS) return result;
    return TaskResult.unknown("Inconsistent receipt");
  }
}
