package io.github.scorpioaeolus.kairos.jdbc;

import io.github.scorpioaeolus.kairos.common.*;
import java.sql.*;
import java.util.*;
import javax.sql.DataSource;
import org.springframework.dao.DuplicateKeyException;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.ConnectionHolder;
import org.springframework.transaction.support.*;

/** Writes only to a Spring-bound, writable business transaction. */
public final class KairosTemplate {
  private final DataSource source;
  final JdbcTemplate db;
  final String namespace, application;
  private volatile Runnable wake = () -> {};

  public KairosTemplate(DataSource source, String namespace, String application) {
    this.source = Objects.requireNonNull(source);
    db = new JdbcTemplate(source);
    this.namespace = Checks.text(namespace, "namespace", 64);
    this.application = Checks.text(application, "application", 64);
  }

  void onCommit(Runnable wake) {
    this.wake = wake;
  }

  long now() {
    return db.queryForObject("SELECT CURRENT_TIMESTAMP(3)", Timestamp.class).getTime();
  }

  void validate(TaskRequest request) {
    Checks.require(namespace.equals(request.namespace()) && application.equals(request.application()),
        "Submission scope mismatch");
    Checks.require(request.scheduledAt() != null, "Transactional delivery needs absolute scheduledAt");
    TaskPolicy p = request.policy();
    if (p.latePolicy() == TaskPolicy.LatePolicy.SKIP)
      Checks.require(p.lateDeadlineAt() != null && p.lateDeadlineAt() >= request.scheduledAt(),
          "Invalid start deadline");
    try {
      var json = Json.MAPPER.readTree(request.payload());
      Checks.require(json != null && !json.isMissingNode(), "Invalid payload");
    } catch (com.fasterxml.jackson.core.JsonProcessingException invalid) {
      throw new IllegalArgumentException("Invalid payload");
    }
  }

  TaskRequest decode(String json, String key, String business, String type, long scheduledAt) {
    TaskRequest request = Json.read(json, TaskRequest.class);
    Checks.require(request != null, "Missing payload");
    validate(request);
    Checks.require(request.idempotencyKey().equals(key) && request.taskType().equals(type)
        && request.businessKey().equals(business) && request.scheduledAt() == scheduledAt,
        "Mismatched submission");
    return request;
  }

  private void requireTransaction() {
    Object bound = TransactionSynchronizationManager.getResource(source);
    if (!TransactionSynchronizationManager.isActualTransactionActive()
        || !TransactionSynchronizationManager.isSynchronizationActive()
        || TransactionSynchronizationManager.isCurrentTransactionReadOnly()
        || !(bound instanceof ConnectionHolder holder))
      throw new IllegalStateException("Requires a writable transaction on this datasource");
    try {
      if (holder.getConnection().getAutoCommit())
        throw new IllegalStateException("Outbox connection is in auto-commit mode");
    } catch (SQLException failure) {
      throw new IllegalStateException("Cannot verify business transaction", failure);
    }
  }

  public String submitTransactional(TaskRequest request) {
    requireTransaction();
    validate(request);
    String id = UUID.randomUUID().toString();
    long time = now();
    String json = Json.write(request);
    try {
      db.update("INSERT INTO kairos_outbox(id,namespace,application,idempotency_key,business_key,"
          + "task_type,scheduled_at,request_json,status,next_retry_at,created_at,updated_at)"
          + " VALUES(?,?,?,?,?,?,?,?,'PENDING',?,?,?)",
          id, namespace, application, request.idempotencyKey(), request.businessKey(),
          request.taskType(), request.scheduledAt(), json, time, time, time);
    } catch (DuplicateKeyException duplicate) {
      var rows = db.queryForList("SELECT id,request_json FROM kairos_outbox WHERE namespace=?"
          + " AND application=? AND idempotency_key=? FOR UPDATE",
          namespace, application, request.idempotencyKey());
      Checks.require(rows.size() == 1 && json.equals(rows.get(0).get("request_json")),
          "Conflicting submission key");
      return (String) rows.get(0).get("id");
    }
    TransactionSynchronizationManager.registerSynchronization(new TransactionSynchronization() {
      @Override
      public void afterCommit() {
        wake.run();
      }
    });
    return id;
  }
}
