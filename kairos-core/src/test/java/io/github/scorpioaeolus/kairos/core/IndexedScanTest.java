package io.github.scorpioaeolus.kairos.core;

import static org.junit.jupiter.api.Assertions.*;
import io.github.scorpioaeolus.kairos.common.*;
import java.util.*;
import org.junit.jupiter.api.Test;
import org.springframework.jdbc.core.JdbcTemplate;

class IndexedScanTest extends DatabaseFixture {
  @Test void rotatesEvenWithOneSlotAndSeparatesTimeWindows() {
    for (int i=0;i<80;i++) due();
    repo.submit(new TaskRequest("test","small","cb",1,"id","small",1L,null,"{}",1,3));
    repo.submit(request("future",10000));
    var apps = new HashSet<String>();
    for (int i=0;i<2;i++) {
      apps.add(repo.loadFair(-1,5000,1).get(0).application());
      assertEquals(1,repo.loadFair(5000,12000,1).size());
    }
    assertEquals(Set.of("orders","small"),apps);
  }

  @Test void recoveryPrecedesOrdinaryHintsAndBacklogFillsBudget() {
    for (int i=0;i<70;i++) due();
    var check=repo.submit(request("verify",10));
    new JdbcTemplate(ds).update("UPDATE kairos_schedule SET recovery=TRUE WHERE task_id=?",check.id());
    var rows=repo.loadFair(-1,100,32);
    assertEquals(32,rows.size());
    assertEquals(check.id(),rows.get(0).id());
    assertEquals(32,new HashSet<>(rows).size());
  }
}
