package io.github.scorpioaeolus.kairos.server;

import static org.junit.jupiter.api.Assertions.*;
import io.github.scorpioaeolus.kairos.admin.*;
import io.github.scorpioaeolus.kairos.common.*;
import io.github.scorpioaeolus.kairos.core.*;
import java.util.*;
import org.h2.jdbcx.JdbcDataSource;
import org.junit.jupiter.api.*;
import org.springframework.core.io.FileSystemResource;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.init.ScriptUtils;
import org.springframework.web.server.ResponseStatusException;

class OperationsTest {
  final String group = GroupPolicy.id("shop","orders");
  final AdminPrincipal user = new AdminPrincipal("id","ops",false,
      Set.of("task:read","task:resolve"),Set.of(group));
  final String key = UUID.randomUUID().toString();
  JdbcTemplate db;
  OperationsService ops;
  @BeforeEach void setup() throws Exception {
    var ds = new JdbcDataSource();
    ds.setURL("jdbc:h2:mem:"+UUID.randomUUID()+";MODE=MySQL;DB_CLOSE_DELAY=-1");
    try (var c=ds.getConnection()) {
      for (String f: List.of("schema","migrations/20261218-operations"))
        ScriptUtils.executeSqlScript(c,new FileSystemResource("../scripts/mysql/"+f+".sql"));
    }
    db=new JdbcTemplate(ds);
    db.update("INSERT INTO kairos_admin_group VALUES(?, 'shop','orders','Orders',TRUE,TRUE,8,1,4,'')",group);
    ops=new OperationsService(ds,new AdminService(ds,Base64.getEncoder().encodeToString(new byte[32])),
        new JdbcTaskRepository(ds));
  }
  void send(long revision,String state) {
    var item=new AuditReport.Item(key,null,revision,state,
        state.equals("OPEN")?"NOT_SENT":"CONFIRMED",1000,2000);
    ops.receive("shop","orders",new AuditReport("shop","orders",1500,List.of(item)));
  }
  @Test void monotonicIdempotentAndAudited() {
    send(1,"OPEN");
    send(1,"OPEN");
    var board=ops.board(user,group,"OPEN",0);
    assertEquals(1,board.items().size());
    assertEquals(1,board.open());
    ops.take(user,group,key,1);
    assertEquals("ops",ops.board(user,group,"OPEN",0).items().get(0).assignee());
    assertEquals(1,db.queryForObject("SELECT COUNT(*) FROM kairos_admin_audit",Integer.class));
    assertThrows(ResponseStatusException.class,()->ops.take(user,group,key,1));
    send(2,"RESOLVED");
    send(1,"OPEN");
    assertEquals(0,ops.board(user,group,"OPEN",0).open());
    assertThrows(ResponseStatusException.class,()->ops.take(user,group,key,1));
    send(3,"OPEN");
    assertNull(ops.board(user,group,"OPEN",0).items().get(0).assignee());
  }
  @Test void foreignAndReadOnlyCannotTakeAndRollbackIncludesAudit() {
    send(1,"OPEN");
    var outsider=new AdminPrincipal("2","foreign",false,user.permissions(),Set.of());
    var viewer=new AdminPrincipal("3","reader",false,Set.of("task:read"),Set.of(group));
    assertThrows(ResponseStatusException.class,()->ops.board(outsider,group,"OPEN",0));
    assertThrows(ResponseStatusException.class,()->ops.take(viewer,group,key,1));
    db.execute("DROP TABLE kairos_admin_audit");
    assertThrows(org.springframework.dao.DataAccessException.class,()->ops.take(user,group,key,1));
    assertNull(ops.board(user,group,"OPEN",0).items().get(0).assignee());
  }
  @Test void heartbeatAndShardOwnerShareIdentity() throws Exception {
    var source=db.getDataSource();
    try (var c=source.getConnection()) {
      ScriptUtils.executeSqlScript(c,new FileSystemResource("../scripts/mysql/migrations/20261217-shards.sql"));
    }
    var repository=new JdbcTaskRepository(source,true);
    try (var scheduler=new TaskScheduler(repository,h -> Optional.empty(),(endpoint,exec) -> fail(),10,4,1,4)) {
      scheduler.scan();
      var monitor=new ClusterMonitor(source,repository,scheduler);
      monitor.publish();
      monitor.publish();
      var view=monitor.snapshot();
      assertEquals(1,view.nodes().size());
      assertEquals(64,view.slots().size());
      for (var slot:view.slots()) assertEquals(view.nodes().get(0).id(),slot.owner());
      var controller=new OperationsController(ops,monitor);
      assertThrows(ResponseStatusException.class,()->controller.topology(user));
      var scope=new ServerProperties.ApplicationCredential("shop","orders",UUID.randomUUID().toString(),Set.of());
      var other=new AuditReport("shop","other",0,List.of());
      assertThrows(ResponseStatusException.class,()->controller.report(scope,Set.of("audit:report"),other));
    }
  }
}
