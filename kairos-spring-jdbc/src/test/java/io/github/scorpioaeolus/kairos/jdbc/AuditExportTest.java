package io.github.scorpioaeolus.kairos.jdbc;

import static org.junit.jupiter.api.Assertions.*;
import java.util.*;
import org.junit.jupiter.api.Test;
import org.springframework.core.io.FileSystemResource;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.init.ScriptUtils;

class AuditExportTest {
  @Test void retriesLostResponseAndNeverAcknowledgesNewerObservations() throws Exception {
    var ds = TransactionalDeliveryTest.database();
    try (var c = ds.getConnection()) {
      for (String file : List.of("business-reconciliation","migrations/20261218-export"))
        ScriptUtils.executeSqlScript(c,new FileSystemResource("../scripts/mysql/"+file+".sql"));
    }
    var db = new JdbcTemplate(ds);
    for (String app : List.of("orders","other"))
      db.update("INSERT INTO kairos_audit_issue(namespace,application,outbox_id,scheduled_at,state,"
          + "first_finding,finding,requires_proof,first_seen_at,last_seen_at,observations,retry_at)"
          + " VALUES('shop',?,?,1,'OPEN','NOT_SENT','NOT_SENT',FALSE,10,10,1,0)",app,UUID.randomUUID().toString());
    var template = new KairosTemplate(ds,"shop","orders");
    assertEquals(0,new AuditExporter(template, r -> false).publish());
    assertEquals(1,new AuditExporter(template, r -> {
      assertEquals(1,r.items().size());
      db.update("UPDATE kairos_audit_issue SET observations=2 WHERE application='orders'");
      return true;
    }).publish());
    assertEquals(1,new AuditExporter(template, r -> r.items().get(0).revision()==2).publish());
    assertEquals(0,new AuditExporter(template, r -> {
      assertTrue(r.items().isEmpty());
      return true;
    }).publish());
    assertEquals(1,db.queryForObject("SELECT COUNT(*) FROM kairos_audit_issue WHERE export_due=TRUE",Integer.class));
  }
}
