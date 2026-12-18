package io.github.scorpioaeolus.kairos.server;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

import io.github.scorpioaeolus.kairos.core.*;
import java.util.*;
import org.junit.jupiter.api.Test;
import org.springframework.boot.actuate.health.Status;

class SchedulerHealthIndicatorTest {
  RecoveryProperties properties = new RecoveryProperties(100, 100, 100, 1000, 1000, 30000, 30000);

  @Test
  void unavailableUntilSchedulerStartsAndAfterItCloses() {
    var repo = mock(TaskRepository.class);
    var scheduler = new TaskScheduler(repo, ref -> Optional.empty(), (a, b) -> {}, 50, 100, 1, 1);
    try {
      var indicator = new SchedulerHealthIndicator(scheduler, properties);
      assertEquals(Status.OUT_OF_SERVICE, indicator.health().getStatus());
      assertEquals("not-started", indicator.health().getDetails().get("reason"));
      scheduler.close();
      assertEquals(Status.OUT_OF_SERVICE, indicator.health().getStatus());
      assertEquals("closed", indicator.health().getDetails().get("reason"));
    } finally {
      scheduler.close();
    }
  }

  @Test
  void successfulRealScanMakesSchedulerReady() throws Exception {
    var repo = mock(TaskRepository.class);
    when(repo.now()).thenAnswer(x -> System.currentTimeMillis());
    when(repo.loadFair(anyLong(), anyLong(), anyInt())).thenReturn(List.of());
    var scheduler = new TaskScheduler(repo, ref -> Optional.empty(), (a, b) -> {}, 50, 100, 1, 1);
    try {
      var indicator = new SchedulerHealthIndicator(scheduler, properties);
      scheduler.start(100);
      long end = System.nanoTime() + 2_000_000_000L;
      while (scheduler.lastScan() == 0 && System.nanoTime() < end) Thread.sleep(5);
      assertEquals(Status.UP, indicator.health().getStatus());
      assertTrue((Long) indicator.health().getDetails().get("lastSuccess") > 0);
    } finally {
      scheduler.close();
    }
  }
}
