package io.github.scorpioaeolus.kairos.server;

import io.github.scorpioaeolus.kairos.admin.*;
import io.github.scorpioaeolus.kairos.common.*;
import io.github.scorpioaeolus.kairos.core.*;
import java.util.*;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.http.HttpStatus;
import org.springframework.web.server.ResponseStatusException;
import javax.sql.DataSource;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;

@org.springframework.stereotype.Service
@ConditionalOnProperty(prefix="kairos.server", name="operations-enabled", havingValue="true")
final class OperationsService {
  private final OperationsStore store;
  private final TransactionTemplate tx;
  private final AdminService admin;
  private final JdbcTaskRepository repo;

  OperationsService(DataSource ds, AdminService admin, JdbcTaskRepository repo) {
    store = new OperationsStore(new JdbcTemplate(ds));
    tx = new TransactionTemplate(new DataSourceTransactionManager(ds));
    tx.setTimeout(5);
    this.admin = admin;
    this.repo = repo;
  }

  record Ticket(String outboxId,String taskId,long revision,String finding,
                long firstSeenAt,long lastSeenAt,String assignee) {}
  record Feed(long receivedAt,long completedAt) {}
  record Board(List<Ticket> items,long open,long resolved,Feed feed,long now) {}

  void receive(String ns,String app,AuditReport report) {
    tx.executeWithoutResult(status -> store.persist(ns,app,report,repo.now()));
  }

  private ApplicationAccess access(AdminPrincipal p,String id) {
    var group = admin.groupById(id).orElseThrow(() -> new ResponseStatusException(HttpStatus.FORBIDDEN));
    if (!admin.canAccess(p,"task:read",group.namespace(),group.application()))
      throw new ResponseStatusException(HttpStatus.FORBIDDEN);
    return group;
  }

  Board board(AdminPrincipal p,String id,String state,int offset) {
    if (!Set.of("OPEN","RESOLVED").contains(state) || offset < 0 || offset > 100000)
      throw new ResponseStatusException(HttpStatus.BAD_REQUEST);
    var group = access(p,id);
    String ns = group.namespace(), app = group.application();
    return store.board(ns,app,state,offset,repo.now());
  }

  void take(AdminPrincipal p,String id,String key,long revision) {
    var group = access(p,id);
    if (!admin.canAccess(p,"task:resolve",group.namespace(),group.application()))
      throw new ResponseStatusException(HttpStatus.FORBIDDEN);
    tx.executeWithoutResult(status -> {
      int changed = store.assign(group.namespace(),group.application(),key,revision,p.username());
      if (changed != 1) throw new ResponseStatusException(HttpStatus.CONFLICT);
      admin.audit(p.username(),"issue:take",id+"/"+key,"revision="+revision);
    });
  }
}
