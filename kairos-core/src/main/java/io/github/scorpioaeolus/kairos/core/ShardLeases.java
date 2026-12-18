package io.github.scorpioaeolus.kairos.core;

import io.github.scorpioaeolus.kairos.common.*;
import java.sql.*;
import java.util.*;
import java.util.concurrent.atomic.LongAdder;
import java.util.function.*;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.transaction.support.TransactionTemplate;

/** Row -1 serializes only rebalances. Dispatch locks a single shard in its claim transaction. */
final class ShardLeases {
  private static final int COUNT = 64;
  private static final long TTL = 10000;
  private final String node;
  private final JdbcTemplate db;
  private final TransactionTemplate tx;
  private final LongSupplier clock;
  private final LongAdder rejected = new LongAdder();
  private volatile Map<Integer, Long> owned = Map.of();

  static void checkMode(Connection connection, boolean enabled) throws SQLException {
    DatabaseMetaData metadata = connection.getMetaData();
    String table = "kairos_scheduler_shard";
    String pattern = metadata.storesUpperCaseIdentifiers() ? table.toUpperCase(Locale.ROOT) : table;
    boolean installed = false;
    String schema = "MySQL".equalsIgnoreCase(metadata.getDatabaseProductName())
        ? null : connection.getSchema();
    try (ResultSet rows = metadata.getTables(connection.getCatalog(), schema, pattern, null)) {
      while (rows.next())
        if (table.equalsIgnoreCase(rows.getString("TABLE_NAME"))) installed = true;
    }
    if (enabled != installed)
      throw new IllegalStateException("Check kairos.server.sharding-enabled and shard migration");
  }

  ShardLeases(JdbcTemplate db, TransactionTemplate tx, LongSupplier clock) {
    this(db, tx, clock, UUID.randomUUID().toString());
  }

  ShardLeases(JdbcTemplate db, TransactionTemplate tx, LongSupplier clock, String node) {
    this.node = node;
    this.db = db;
    this.tx = tx;
    this.clock = clock;
    db.queryForList("SELECT shard_id FROM kairos_schedule WHERE 1=0");
    topology();
  }

  private record Slot(int id, String owner, long epoch, long until) {}

  private List<Slot> topology() {
    List<Slot> rows = db.query("SELECT shard_id,owner_id,epoch,lease_until"
        + " FROM kairos_scheduler_shard ORDER BY shard_id",
        (r, n) -> new Slot(r.getInt(1), r.getString(2), r.getLong(3), r.getLong(4)));
    if (rows.size() != COUNT + 1) throw new IllegalStateException("Incomplete shard map");
    for (int i = 0; i <= COUNT; i++) {
      Slot row = rows.get(i);
      if (row.id() != i - 1 || row.epoch() < 0)
        throw new IllegalStateException("Invalid shard map");
    }
    return rows.subList(1, rows.size());
  }

  synchronized void refresh() {
    try {
      owned = Objects.requireNonNull(tx.execute(status -> rebalance()));
    } catch (RuntimeException failure) {
      owned = Map.of();
      throw failure;
    }
  }

  private Map<Integer, Long> rebalance() {
    db.queryForObject("SELECT shard_id FROM kairos_scheduler_shard WHERE shard_id=-1 FOR UPDATE",
        Integer.class);
    long now = clock.getAsLong();
    List<Slot> slots = topology();
    Map<String, Integer> counts = new TreeMap<>();
    List<Integer> vacant = new ArrayList<>();
    for (Slot slot : slots) {
      if (slot.until() <= now || slot.owner() == null) vacant.add(slot.id());
      else counts.merge(slot.owner(), 1, Integer::sum);
    }
    if (!counts.containsKey(node) && counts.size() == COUNT) return Map.of();
    counts.putIfAbsent(node, 0);
    int need = quota(counts, node) - counts.get(node);
    // Take abandoned slots immediately. Other healthy owners take their share on their next scan.
    List<Integer> acquire = new ArrayList<>(vacant);
    for (Slot slot : slots) {
      if (acquire.size() >= need) break;
      if (slot.until() <= now || slot.owner() == null || node.equals(slot.owner())) continue;
      if (counts.get(slot.owner()) > quota(counts, slot.owner())) {
        acquire.add(slot.id());
        counts.merge(slot.owner(), -1, Integer::sum);
      }
    }
    List<Integer> keep = new ArrayList<>();
    long earliest = now + TTL;
    for (Slot slot : slots) {
      if (node.equals(slot.owner()) && slot.until() > now) {
        keep.add(slot.id());
        earliest = Math.min(earliest, slot.until());
      }
    }
    write(acquire, now + TTL, true);
    write(keep, now + TTL, false);
    Map<Integer, Long> next = new HashMap<>();
    for (Slot slot : slots) {
      if (acquire.contains(slot.id())) next.put(slot.id(), Math.addExact(slot.epoch(), 1));
      else if (keep.contains(slot.id())) next.put(slot.id(), slot.epoch());
    }
    if (clock.getAsLong() >= earliest)
      throw new IllegalStateException("Shard renewal missed deadline");
    return Map.copyOf(next);
  }

  private int quota(Map<String, Integer> counts, String owner) {
    int index = 0;
    for (String key : counts.keySet()) {
      if (key.equals(owner)) break;
      index++;
    }
    return COUNT / counts.size() + (index < COUNT % counts.size() ? 1 : 0);
  }

  private void write(List<Integer> ids, long until, boolean transfer) {
    if (ids.isEmpty()) return;
    List<Object> args = new ArrayList<>(List.of(node, until));
    args.addAll(ids);
    db.update("UPDATE kairos_scheduler_shard SET owner_id=?,lease_until=?"
        + (transfer ? ",epoch=epoch+1" : "") + " WHERE shard_id IN (" + marks(ids.size()) + ")",
        args.toArray());
  }

  private static String marks(int count) {
    return String.join(",", Collections.nCopies(count, "?"));
  }

  String filter(List<Object> args) {
    var ids = owned.keySet();
    if (ids.isEmpty()) return " AND 1=0";
    args.addAll(ids);
    return " AND s.shard_id IN (" + marks(ids.size()) + ")";
  }

  private static int shard(String id) {
    return Integer.parseInt(id, 0, 2, 16) % COUNT;
  }

  TaskRef stamp(TaskRef ref) {
    long epoch = owned.getOrDefault(shard(ref.id()), 0L);
    if (epoch == 0 || (ref.shardEpoch() != 0 && ref.shardEpoch() != epoch)) return null;
    return new TaskRef(ref.id(), ref.version(), ref.triggerAt(), ref.namespace(),
        ref.application(), ref.callback(), ref.handlerVersion(), ref.recovery(), epoch);
  }

  /** Run inside the repository transaction, before task and group locks or any snapshot query. */
  Optional<Execution> authorize(TaskRef ref, Supplier<Optional<Execution>> claim) {
    if (ref == null || ref.shardEpoch() == 0 || stamp(ref) == null) return reject();
    List<Long> leases = db.queryForList("SELECT lease_until FROM kairos_scheduler_shard"
        + " WHERE shard_id=? AND owner_id=? AND epoch=? FOR UPDATE", Long.class,
        shard(ref.id()), node, ref.shardEpoch());
    if (leases.isEmpty() || leases.get(0) <= clock.getAsLong()) return reject();
    Optional<Execution> result = claim.get();
    if (clock.getAsLong() >= leases.get(0)) {
      rejected.increment();
      throw new ExpiredLease();
    }
    return result;
  }

  static final class ExpiredLease extends RuntimeException {}

  private Optional<Execution> reject() {
    rejected.increment();
    return Optional.empty();
  }

  long rejections() { return rejected.sum(); }
  int size() { return owned.size(); }
}
