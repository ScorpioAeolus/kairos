package io.github.scorpioaeolus.kairos.server;

import io.github.scorpioaeolus.kairos.admin.*;
import io.github.scorpioaeolus.kairos.common.*;
import io.github.scorpioaeolus.kairos.core.*;
import java.util.*;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.http.HttpStatus;
import org.springframework.web.server.ResponseStatusException;
import org.springframework.web.bind.annotation.*;

@RestController
@ConditionalOnProperty(prefix="kairos.server", name="operations-enabled", havingValue="true")
final class OperationsController {
  private final OperationsService ops;
  private final ClusterMonitor monitor;

  OperationsController(OperationsService ops,ClusterMonitor monitor) {
    this.ops = ops;
    this.monitor = monitor;
  }

  @PostMapping("/internal/reconciliation")
  public boolean report(@RequestAttribute("kairos.scope") ServerProperties.ApplicationCredential scope,
                        @RequestAttribute("kairos.permissions") Set<String> permissions,
                        @RequestBody AuditReport report) {
    if (!permissions.contains("audit:report") || !scope.namespace().equals(report.namespace())
        || !scope.application().equals(report.application()))
      throw new ResponseStatusException(HttpStatus.FORBIDDEN);
    ops.receive(scope.namespace(),scope.application(),report);
    return true;
  }

  @GetMapping("/admin/api/operations")
  public OperationsService.Board board(@RequestAttribute("kairos.admin") AdminPrincipal p,
      @RequestParam("groupId") String groupId,@RequestParam("state") String state,
      @RequestParam(value="offset",defaultValue="0") int offset) {
    return ops.board(p,groupId,state,offset);
  }

  record Claim(String groupId,String outboxId,long revision) {}

  @PostMapping("/admin/api/operations/take")
  public void take(@RequestAttribute("kairos.admin") AdminPrincipal p,@RequestBody Claim claim) {
    ops.take(p,claim.groupId(),claim.outboxId(),claim.revision());
  }

  @GetMapping("/admin/api/operations/cluster")
  public ClusterMonitor.Topology topology(@RequestAttribute("kairos.admin") AdminPrincipal p) {
    if (!p.admin()) throw new ResponseStatusException(HttpStatus.FORBIDDEN);
    return monitor.snapshot();
  }
}
