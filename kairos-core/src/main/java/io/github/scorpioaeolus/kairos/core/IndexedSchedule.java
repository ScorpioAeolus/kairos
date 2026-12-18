package io.github.scorpioaeolus.kairos.core;

import io.github.scorpioaeolus.kairos.common.TaskRef;
import java.util.*;
import org.springframework.jdbc.core.*;

/** Independent group cursors for overdue and future work. Every task query has a LIMIT. */
final class IndexedSchedule {
  private record Group(String id, String ns, String app) {}
  private final JdbcTemplate db;
  private final RowMapper<TaskRef> mapper;
  private String overdue = "", future = "";

  IndexedSchedule(JdbcTemplate db, RowMapper<TaskRef> mapper) {
    this.db = db;
    this.mapper = mapper;
  }

  private List<Group> groups(String cursor, boolean wrap, int limit) {
    return db.query("SELECT id,namespace,application FROM kairos_group_runtime WHERE id"
        + (wrap ? "<=?" : ">?") + " ORDER BY id LIMIT ?",
        (r, i) -> new Group(r.getString(1), r.getString(2), r.getString(3)), cursor, limit);
  }

  synchronized List<TaskRef> load(long from, int limit, String filter, List<Object> args) {
    if (limit <= 0) return List.of();
    String cursor = from < 0 ? overdue : future;
    List<Group> batch = new ArrayList<>(groups(cursor, false, 32));
    if (!cursor.isEmpty() && batch.size() < 32)
      batch.addAll(groups(cursor, true, 32 - batch.size()));
    if (batch.isEmpty()) return List.of();
    List<TaskRef> results = new ArrayList<>();
    List<Group> full = new ArrayList<>();
    Map<String,TaskRef> tails = new HashMap<>();
    int share = Math.max(1, limit / batch.size());
    for (Group group : batch) {
      cursor = group.id();
      int size = Math.min(share, limit - results.size());
      var rows = read(group, size, filter, args, null);
      results.addAll(rows);
      if (rows.size() == size) {
        full.add(group);
        tails.put(group.id(), rows.get(size - 1));
      }
      if (results.size() == limit) break;
    }
    if (from < 0) overdue = cursor;
    else future = cursor;
    // Reallocate unused capacity without fetching the first page again.

    for (int i=0; i<full.size() && results.size()<limit; i++) {
      Group group = full.get(i);
      int remaining = limit - results.size();
      int n = (remaining + full.size() - i - 1) / (full.size() - i);
      results.addAll(read(group, n, filter, args, tails.get(group.id())));
    }
    return results;
  }

  private List<TaskRef> read(Group group, int limit, String filter, List<Object> args, TaskRef tail) {
    List<TaskRef> rows = new ArrayList<>();
    if (tail == null || tail.recovery()) fetch(rows, group, limit, filter, args, tail, true);
    if (rows.size() < limit)
      fetch(rows, group, limit - rows.size(), filter, args,
          tail != null && tail.recovery() ? null : tail, false);
    return rows;
  }

  private void fetch(List<TaskRef> rows, Group group, int n, String filter,
      List<Object> args, TaskRef tail, boolean recovery) {
    List<Object> params = new ArrayList<>(List.of(group.ns(), group.app(), recovery));
    params.addAll(args);
    String seek = "";
    if (tail != null) {
      seek = " AND (trigger_at>? OR (trigger_at=? AND task_id>?))";
      Collections.addAll(params, tail.triggerAt(), tail.triggerAt(), tail.id());
    }
    params.add(n);
    rows.addAll(db.query("SELECT task_id,version,trigger_at,namespace,application,callback,"
        + "handler_version,recovery FROM kairos_schedule s WHERE namespace=? AND application=?"
        + " AND recovery=? AND trigger_at>? AND trigger_at<=?" + filter + seek
        + " ORDER BY namespace,application,recovery,trigger_at,task_id LIMIT ?", mapper, params.toArray()));
  }
}
