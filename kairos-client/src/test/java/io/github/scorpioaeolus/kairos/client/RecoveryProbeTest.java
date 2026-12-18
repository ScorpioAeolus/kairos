package io.github.scorpioaeolus.kairos.client;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;
import io.github.scorpioaeolus.kairos.common.*;
import java.util.*;
import org.junit.jupiter.api.Test;

class RecoveryProbeTest {
  @Test void explicitOptInAndSingleStartRequired() throws Exception {
    assertThrows(IllegalArgumentException.class,()->RecoveryProbe.main(new String[0]));
    var client = mock(KairosClient.class);
    long at = System.currentTimeMillis();
    var request = new TaskRequest("test","drill-orders","kairos.drill",1,"k","k",at,null,"{}",1,1);
    var pending = new HashMap<>(Map.of("id","k"));
    when(client.find("id")).thenReturn(
        new TaskView("id",request,at,at,TaskStatus.UNKNOWN,1,1,null,at,null,at),
        new TaskView("id",request,at,at,TaskStatus.SUCCEEDED,1,2,null,at,at,at),
        new TaskView("id",request,at,at,TaskStatus.SUCCEEDED,1,1,null,at,at,at));
    assertThrows(IllegalStateException.class,()->RecoveryProbe.observe(client,pending,at));
    assertThrows(IllegalArgumentException.class,()->RecoveryProbe.observe(client,pending,at));
    RecoveryProbe.observe(client,pending,at);
    assertTrue(pending.isEmpty());
  }
}
