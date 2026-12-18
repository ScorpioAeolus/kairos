package io.github.scorpioaeolus.kairos.jdbc;

import io.github.scorpioaeolus.kairos.client.KairosHttpException;
import io.github.scorpioaeolus.kairos.common.*;
import java.util.*;
import java.util.function.Function;
import org.springframework.transaction.support.TransactionSynchronizationManager;

/** Read-only, scoped observations. A missing observation never grants permission to replay. */
public final class DeliveryReconciler {
  public enum Finding {
    NOT_SENT, DEAD, INVALID_OUTBOX, CENTER_UNAVAILABLE, NOT_FOUND_OR_PURGED, CENTER_CONFLICT,
    WAITING, ACTIVE, UNKNOWN, FAILED, TERMINAL, OUTBOX_MISSING, RECEIPT_CONFLICT, RECEIPT_UNCONFIRMED,
    SUCCESS_WITHOUT_RECEIPT, CONFIRMED
  }

  public record Cursor(long scheduledAt, String outboxId) {}
  public record Observation(Cursor cursor, String taskId, Finding finding) {}
  private record Entry(Cursor cursor, String taskId, String status, String key,
      String business, String type, String json) {}
  private record Receipt(String business, String type, String result, Long completed) {}

  final KairosTemplate template;
  private static final String SELECT_ENTRY =
      "SELECT scheduled_at,id,task_id,status,idempotency_key,business_key,task_type,request_json"
          + " FROM kairos_outbox WHERE namespace=? AND application=?";

  private Entry entry(java.sql.ResultSet r, int index) throws java.sql.SQLException {
    return new Entry(new Cursor(r.getLong(1), r.getString(2)), r.getString(3),
        r.getString(4), r.getString(5), r.getString(6), r.getString(7), r.getString(8));
  }
  private final Function<String, TaskView> find;

  public DeliveryReconciler(KairosTemplate template, Function<String, TaskView> find) {
    this.template = Objects.requireNonNull(template);
    this.find = Objects.requireNonNull(find);
  }

  /** Keyset page on [from, until). Re-scan overlapping windows to catch late arrivals. */
  public List<Observation> inspect(long from, long until, Cursor after, int limit) {
    return inspect(from, until, after, limit, () -> true);
  }

  List<Observation> inspect(long from, long until, Cursor after, int limit,
      java.util.function.BooleanSupplier proceed) {
    if (TransactionSynchronizationManager.isActualTransactionActive())
      throw new IllegalStateException("Reconcile outside business transactions");
    Checks.require(from >= 0 && until > from && limit >= 1 && limit <= 100, "Invalid audit page");
    Cursor cursor = after == null ? new Cursor(from, "") : after;
    Checks.require(cursor.scheduledAt() >= from && cursor.scheduledAt() < until
        && cursor.outboxId() != null, "Invalid audit cursor");
    List<Entry> entries = template.db.query(
        SELECT_ENTRY + " AND scheduled_at<?"
            + " AND (scheduled_at>? OR (scheduled_at=? AND id>?)) ORDER BY scheduled_at,id LIMIT ?",
        this::entry,
        template.namespace, template.application, until, cursor.scheduledAt(), cursor.scheduledAt(),
        cursor.outboxId(), limit);
    List<Observation> page = new ArrayList<>();
    for (Entry entry : entries) {
      if (!proceed.getAsBoolean()) break;
      Finding finding = inspect(entry);
      page.add(new Observation(entry.cursor(), entry.taskId(), finding));
      // Yield to the caller on a transport failure rather than queue 99 more slow calls.
      if (finding == Finding.CENTER_UNAVAILABLE) break;
    }
    return List.copyOf(page);
  }

  Observation recheck(Cursor cursor, String taskId) {
    if (TransactionSynchronizationManager.isActualTransactionActive())
      throw new IllegalStateException("Reconcile outside business transactions");
    List<Entry> rows = template.db.query(SELECT_ENTRY + " AND id=?", this::entry,
        template.namespace, template.application, cursor.outboxId());
    if (rows.isEmpty()) return new Observation(cursor, taskId, Finding.OUTBOX_MISSING);
    Entry row = rows.get(0);
    if (!cursor.equals(row.cursor()) || (taskId != null && !taskId.equals(row.taskId())))
      return new Observation(cursor, taskId, Finding.INVALID_OUTBOX);
    return new Observation(cursor, row.taskId(), inspect(row));
  }

  private Finding inspect(Entry row) {
    if ("DEAD".equals(row.status())) return Finding.DEAD;
    if (!"SENT".equals(row.status())) {
      return switch (row.status()) {
        case "PENDING", "RETRY_WAIT", "SENDING" -> Finding.NOT_SENT;
        default -> Finding.INVALID_OUTBOX;
      };
    }
    if (row.taskId() == null || row.taskId().isBlank()) return Finding.INVALID_OUTBOX;
    TaskRequest original;
    try {
      original = template.decode(row.json(), row.key(), row.business(), row.type(),
          row.cursor().scheduledAt());
    } catch (IllegalArgumentException badRow) {
      return Finding.INVALID_OUTBOX;
    }
    TaskView task;
    try {
      task = find.apply(row.taskId());
    } catch (KairosHttpException http) {
      return http.status() == 404 ? Finding.NOT_FOUND_OR_PURGED : Finding.CENTER_UNAVAILABLE;
    } catch (RuntimeException unavailable) {
      return Finding.CENTER_UNAVAILABLE;
    }
    if (task == null || task.status() == null || !row.taskId().equals(task.id())
        || task.scheduledAt() != row.cursor().scheduledAt() || !original.equals(task.request()))
      return Finding.CENTER_CONFLICT;
    List<Receipt> receipts = template.db.query(
        "SELECT business_key,task_type,result_json,completed_at FROM kairos_execution_receipt"
            + " WHERE namespace=? AND application=? AND task_id=? LIMIT 2",
        (r, n) -> new Receipt(r.getString(1), r.getString(2), r.getString(3),
            r.getObject(4, Long.class)), template.namespace, template.application, task.id());
    if (receipts.isEmpty()) return missing(task.status());
    if (receipts.size() != 1 || !matches(row, receipts.get(0))) return Finding.RECEIPT_CONFLICT;
    return task.status() == TaskStatus.SUCCEEDED ? Finding.CONFIRMED : Finding.RECEIPT_UNCONFIRMED;
  }

  private boolean matches(Entry row, Receipt receipt) {
    if (!row.business().equals(receipt.business()) || !row.type().equals(receipt.type())
        || receipt.completed() == null || receipt.result() == null) return false;
    try {
      TaskResult result = Json.read(receipt.result(), TaskResult.class);
      return result != null && result.outcome() == TaskResult.Outcome.SUCCESS;
    } catch (IllegalArgumentException invalid) {
      return false;
    }
  }

  private Finding missing(TaskStatus status) {
    return switch (status) {
      case WAITING, RETRY_WAIT -> Finding.WAITING;
      case RUNNING, DISPATCHING -> Finding.ACTIVE;
      case FAILED -> Finding.FAILED;
      case UNKNOWN -> Finding.UNKNOWN;
      case SUCCEEDED -> Finding.SUCCESS_WITHOUT_RECEIPT;
      default -> Finding.TERMINAL;
    };
  }
}
