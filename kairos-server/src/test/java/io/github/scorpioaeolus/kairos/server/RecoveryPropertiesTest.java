package io.github.scorpioaeolus.kairos.server;

import static org.junit.jupiter.api.Assertions.*;

import org.junit.jupiter.api.Test;

class RecoveryPropertiesTest {
  @Test
  void rejectsUnboundedRecoveryAndInvalidHealthWindows() {
    assertThrows(
        IllegalArgumentException.class,
        () -> new RecoveryProperties(0, 100, 100, 1000, 1000, 30000, 30000));
    assertThrows(
        IllegalArgumentException.class,
        () -> new RecoveryProperties(100, 5001, 100, 1000, 1000, 30000, 30000));
    assertThrows(
        IllegalArgumentException.class,
        () -> new RecoveryProperties(100, 100, 30001, 1000, 1000, 30000, 30000));
    assertThrows(
        IllegalArgumentException.class,
        () -> new RecoveryProperties(100, 100, 100, 1000, 1000, 0, 30000));
    assertThrows(
        IllegalArgumentException.class,
        () -> new RecoveryProperties(100, 100, 100, 1000, 1000, 30000, -1));
  }
}
