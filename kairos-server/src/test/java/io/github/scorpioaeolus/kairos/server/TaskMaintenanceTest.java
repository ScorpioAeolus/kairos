package io.github.scorpioaeolus.kairos.server;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

import io.github.scorpioaeolus.kairos.admin.AdminService;
import io.github.scorpioaeolus.kairos.core.JdbcTaskRepository;
import org.junit.jupiter.api.Test;

class TaskMaintenanceTest {
  @Test
  void disabledDoesNotTouchStorage() {
    var repo = mock(JdbcTaskRepository.class);
    var admin = mock(AdminService.class);
    new TaskMaintenance(repo, admin, new MaintenanceProperties(false, 7, 90, 100, 2000, 60000))
        .runOnce(10000000000L);
    verifyNoInteractions(repo, admin);
  }

  @Test
  void retentionAndLimitsAreForwarded() {
    var repo = mock(JdbcTaskRepository.class);
    var admin = mock(AdminService.class);
    long now = 10000000000L;
    new TaskMaintenance(repo, admin, new MaintenanceProperties(true, 7, 90, 100, 2000, 60000))
        .runOnce(now);
    verify(repo).archiveCompleted(now - 7L * 86400000, 100, 2000);
    verify(repo).purgeArchived(now - 90L * 86400000, 100, 2000);
    verify(admin).cleanupExpiredSessions(100);
  }

  @Test
  void invalidPolicyRejected() {
    assertThrows(
        IllegalArgumentException.class,
        () -> new MaintenanceProperties(true, 90, 7, 100, 2000, 60000));
  }
}
