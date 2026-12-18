package io.github.scorpioaeolus.kairos.core;

import static org.junit.jupiter.api.Assertions.*;
import io.github.scorpioaeolus.kairos.common.GroupPolicy;
import java.util.*;
import org.junit.jupiter.api.Test;
import org.springframework.jdbc.core.JdbcTemplate;

class CapacityDrillTest extends DatabaseFixture {
  @Test void boundedHotWindow() {
    int stock = Integer.getInteger("kairos.drill.inventory",10000);
    int due = stock / 10;
    assertTrue(stock >= 10000 && stock <= 1000000);
    var db = new JdbcTemplate(ds);
    db.update("INSERT INTO kairos_group_runtime VALUES(?,'test','orders')",GroupPolicy.id("test","orders"));
    for (int first=1;first<=stock;first+=10000)
      db.update("INSERT INTO kairos_schedule(task_id,trigger_at,version,namespace,application,callback,"
          + "handler_version,recovery) SELECT LPAD(CAST(X AS VARCHAR),36,'0'),CASE WHEN X<=? THEN 1"
          + " ELSE 60001 END,1,'test','orders','close',1,FALSE FROM SYSTEM_RANGE(?,?)",
          due,first,Math.min(stock,first+9999));
    assertEquals(stock,db.queryForObject("SELECT COUNT(*) FROM kairos_schedule",Integer.class));
    assertEquals(due,db.queryForObject("SELECT COUNT(*) FROM kairos_schedule WHERE trigger_at=1",Integer.class));
    var samples = new long[100];
    for (int i=-3;i<samples.length;i++) {
      long start = System.nanoTime();
      var hints = repo.loadFair(-1,5000,500);
      if (i>=0) samples[i] = (System.nanoTime()-start)/1000;
      assertEquals(500,hints.size());
      assertEquals(500,new HashSet<>(hints).size());
      assertEquals(1,hints.get(499).triggerAt());
    }
    Arrays.sort(samples);
    System.out.printf("H2 scan stock=%d due=%d limit=500 n=100 p50Us=%d p95Us=%d p99Us=%d%n",
        stock,due,samples[49],samples[94],samples[98]);
    db.execute("SHUTDOWN");
  }
}
