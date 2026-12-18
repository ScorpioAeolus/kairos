package io.github.scorpioaeolus.kairos.core;

import io.github.scorpioaeolus.kairos.common.*;
import java.util.*;

public interface TaskRepository {
  TaskView submit(TaskRequest request);

  Optional<TaskView> find(String namespace, String application, String id);

  List<TaskView> list(TaskQuery query);

  boolean cancel(String namespace, String application, String id);

  List<TaskRef> load(long horizon, long afterTime, String afterId, int limit);

  default List<TaskRef> loadFair(long afterTime, long horizon, int limit) {
    return load(horizon, afterTime, "", limit);
  }

  /** Advisory only. An unavailable route must never invalidate the durable schedule. */
  default void routeUnavailable(TaskRef ref) {}

  Optional<Execution> claim(String id, long version, String instanceId, long leaseMillis);

  default Optional<Execution> claim(TaskRef ref, String instanceId, long leaseMillis) {
    return claim(ref.id(), ref.version(), instanceId, leaseMillis);
  }

  boolean start(AttemptSignal signal, long leaseMillis);

  boolean heartbeat(AttemptSignal signal, long leaseMillis);

  boolean complete(Completion completion);

  default int expireDue(int limit, long budgetMillis) {
    return 0;
  }

  void recover(int limit);

  long now();
}
