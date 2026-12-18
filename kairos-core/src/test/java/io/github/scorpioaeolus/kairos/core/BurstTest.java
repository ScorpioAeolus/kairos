package io.github.scorpioaeolus.kairos.core;

import static org.junit.jupiter.api.Assertions.*;

import io.github.scorpioaeolus.kairos.common.*;
import java.util.*;
import java.util.concurrent.*;
import org.junit.jupiter.api.Test;

class BurstTest extends DatabaseFixture {
  @Test
  void tenThousandDueTasksReachTerminalStateWithoutLoss() throws Exception {
    for (int i = 0; i < 10000; i++) repo.submit(request("burst-" + i, 1));
    var target =
        new ExecutorRegistration(
            "test",
            "orders",
            "instance",
            "http://localhost:9090",
            Set.of(new CallbackKey("order.timeout", 1)),
            false);
    CountDownLatch finished = new CountDownLatch(10000);
    long start = System.nanoTime();
    try (TaskScheduler scheduler =
        new TaskScheduler(
            repo,
            ref -> Optional.of(target),
            (t, e) -> {
              if (repo.start(e.signal(), 30000)
                  && repo.complete(new Completion(e.signal(), TaskResult.success())))
                finished.countDown();
            },
            10,
            20000,
            16,
            20000)) {
      scheduler.start(100);
      assertTrue(finished.await(60, TimeUnit.SECONDS), "Tasks remaining: " + finished.getCount());
      assertEquals(10000, repo.count(TaskStatus.SUCCEEDED));
      assertEquals(0, repo.count(TaskStatus.UNKNOWN));
      System.out.println(
          "H2 central-engine burst: 10000 tasks drained in "
              + TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start)
              + "ms (not a MySQL/HTTP benchmark)");
    }
  }
}
