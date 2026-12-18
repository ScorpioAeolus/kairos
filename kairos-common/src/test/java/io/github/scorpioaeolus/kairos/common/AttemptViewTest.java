package io.github.scorpioaeolus.kairos.common;

import static org.junit.jupiter.api.Assertions.*;

import org.junit.jupiter.api.Test;

class AttemptViewTest {
  @Test
  void oldStatusPayloadRemainsReadableWithoutServerTime() {
    var legacy = new AttemptView("a", "t", "i", "RUNNING", true, 2000, 3000L, null);
    assertEquals(0, legacy.serverTime());
    var parsed =
        Json.read(
            "{\"attemptId\":\"a\",\"taskId\":\"t\",\"instanceId\":\"i\",\"state\":\"RUNNING\",\"leaseValid\":true,\"leaseUntil\":2000,\"executionDeadlineAt\":3000}",
            AttemptView.class);
    assertEquals(0, parsed.serverTime());
  }

  @Test
  void currentStatusPreservesCenterClockSample() {
    var view = new AttemptView("a", "t", "i", "RUNNING", true, 2000, 3000L, null, 1000);
    assertEquals(1000, Json.read(Json.write(view), AttemptView.class).serverTime());
  }
}
