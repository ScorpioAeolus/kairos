package io.github.scorpioaeolus.kairos.common;

import java.util.*;

/** Group identity comes exclusively from the authenticated application. */
public record AuditReport(String namespace, String application, long completedAt, List<Item> items) {
  public static final int LIMIT = 50;

  public AuditReport {
    Checks.text(namespace,"namespace",64);
    Checks.text(application,"application",64);
    Checks.require(completedAt >= 0 && items != null && items.size() <= LIMIT, "Invalid report");
    items = List.copyOf(items);
  }

  public record Item(String outboxId, String taskId, long revision, String state,
                     String finding, long firstSeenAt, long lastSeenAt) {
    public Item {
      Checks.require(uuid(outboxId) && (taskId == null || uuid(taskId)), "Invalid reference");
      Checks.require(revision > 0 && firstSeenAt > 0 && lastSeenAt >= firstSeenAt, "Invalid observation");
      Checks.require("OPEN".equals(state) || "RESOLVED".equals(state), "Invalid state");
      Checks.require(finding != null && finding.matches("[A-Z_]{1,40}"), "Invalid finding");
    }

    private static boolean uuid(String id) {
      return id != null && id.length() == 36 && UUID.fromString(id).toString().equals(id);
    }
  }
}
