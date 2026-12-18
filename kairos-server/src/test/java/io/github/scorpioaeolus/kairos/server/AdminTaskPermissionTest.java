package io.github.scorpioaeolus.kairos.server;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

import io.github.scorpioaeolus.kairos.admin.*;
import io.github.scorpioaeolus.kairos.common.*;
import io.github.scorpioaeolus.kairos.core.*;
import java.util.*;
import org.junit.jupiter.api.Test;
import org.springframework.jdbc.datasource.DriverManagerDataSource;

class AdminTaskPermissionTest {
  @Test
  void cancelOnlyRoleIsAuthorizedWithoutExtraReadPermission() {
    var admin = mock(AdminService.class);
    var repo = mock(JdbcTaskRepository.class);
    String group = GroupPolicy.id("n", "a");
    var p = new AdminPrincipal("user", "operator", false, Set.of("task:cancel"), Set.of(group));
    when(admin.groupById(group))
        .thenReturn(Optional.of(new ApplicationAccess("n", "a", Set.of(), Set.of())));
    when(admin.canAccess(p, "task:cancel", "n", "a")).thenReturn(true);
    var request =
        new TaskRequest("n", "a", "handler", 1, "business", "key", 1000L, null, "{}", 1, 3);
    var task =
        new TaskView("id", request, 1000, 1000, TaskStatus.WAITING, 0, 0, null, null, null, 1);
    when(repo.find("n", "a", "id")).thenReturn(Optional.of(task));
    when(repo.cancel("n", "a", "id")).thenReturn(true);
    var ds = new DriverManagerDataSource("jdbc:h2:mem:permission;DB_CLOSE_DELAY=-1", "sa", "");
    var controller =
        new AdminTaskController(
            admin, repo, mock(TaskScheduler.class), mock(JdbcExecutorRegistry.class), ds);
    assertTrue(controller.cancel(p, "id", Map.of("reason", "confirmed cancellation")));
    verify(admin, never()).groups(p);
    verify(admin).audit("operator", "task:cancel", "id", "confirmed cancellation");
  }
}
