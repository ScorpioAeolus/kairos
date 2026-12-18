package io.github.scorpioaeolus.kairos.admin;

import io.github.scorpioaeolus.kairos.common.GroupPolicy;
import jakarta.servlet.http.*;
import java.util.*;
import org.springframework.http.ResponseCookie;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

@RestController
@RequestMapping("/admin/api")
public class AdminController {
  final AdminService s;
  final boolean secure;
  @org.springframework.beans.factory.annotation.Value("${kairos.server.operations-enabled:false}")
  private boolean operationsEnabled;

  public AdminController(
      AdminService s,
      @org.springframework.beans.factory.annotation.Value("${kairos.admin.cookie-secure:true}")
          boolean secure) {
    this.s = s;
    this.secure = secure;
  }

  @PostMapping("/auth/login")
  public Object login(@RequestBody Map<String, String> b, HttpServletResponse response) {
    var l = s.login(b.getOrDefault("username", ""), b.getOrDefault("password", ""));
    cookie(response, l.token(), s.sessionMillis / 1000);
    return auth(l);
  }

  @GetMapping("/auth/me")
  public Object me(HttpServletRequest r) {
    return auth((AdminService.Login) r.getAttribute("kairos.admin.session"));
  }

  @PostMapping("/auth/logout")
  public Object logout(HttpServletRequest r, HttpServletResponse response) {
    s.logout(((AdminService.Login) r.getAttribute("kairos.admin.session")).token());
    cookie(response, "", 0);
    return Map.of("ok", true);
  }

  Map<String, Object> auth(AdminService.Login l) {
    return Map.of("user", l.user(), "csrfToken", l.csrfToken(), "operationsEnabled", operationsEnabled);
  }

  void cookie(HttpServletResponse r, String value, long max) {
    r.addHeader(
        "Set-Cookie",
        ResponseCookie.from("KAIROS_SESSION", value)
            .httpOnly(true)
            .secure(secure)
            .sameSite("Strict")
            .path("/admin")
            .maxAge(max)
            .build()
            .toString());
  }

  AdminPrincipal principal(HttpServletRequest r, String permission) {
    var p = (AdminPrincipal) r.getAttribute("kairos.admin");
    s.require(p, permission);
    return p;
  }

  @GetMapping("/groups")
  public Object groups(HttpServletRequest r) {
    var p = (AdminPrincipal) r.getAttribute("kairos.admin");
    s.groups(p);
    return s.db.queryForList("SELECT * FROM kairos_admin_group").stream()
        .filter(v -> p.admin() || p.groupIds().contains(AdminService.str(v, "id")))
        .map(this::group)
        .toList();
  }

  Map<String, Object> group(Map<String, Object> v) {
    return Map.of(
        "id",
        AdminService.str(v, "id"),
        "namespace",
        AdminService.str(v, "namespace"),
        "application",
        AdminService.str(v, "application"),
        "title",
        AdminService.str(v, "title"),
        "accepting",
        AdminService.bool(v, "accepting"),
        "dispatching",
        AdminService.bool(v, "dispatching"),
        "maxInFlight",
        AdminService.num(v, "max_in_flight"),
        "weight",
        AdminService.num(v, "weight"),
        "maxPerExecutor",
        AdminService.num(v, "max_per_executor"),
        "hosts",
        AdminService.split(AdminService.str(v, "hosts")));
  }

  @RequestMapping(
      value = "/groups",
      method = {RequestMethod.POST, RequestMethod.PUT})
  public Object group(@RequestBody Map<String, Object> b, HttpServletRequest r) {
    validate(b);
    var p = principal(r, "group:manage");
    if (!p.admin()) throw new AdminService.Denied();
    String ns = AdminService.text(b.get("namespace")),
        app = AdminService.text(b.get("application")),
        id = GroupPolicy.id(ns, app);
    if (b.containsKey("id") && !id.equals(AdminService.text(b.get("id"))))
      throw new IllegalArgumentException("Group ID mismatch");
    var policy =
        new GroupPolicy(
            (boolean) b.getOrDefault("accepting", true),
            (boolean) b.getOrDefault("dispatching", true),
            ((Number) b.getOrDefault("maxInFlight", 64)).intValue(),
            ((Number) b.getOrDefault("weight", 1)).intValue(),
            ((Number) b.getOrDefault("maxPerExecutor", 16)).intValue());
    String hosts = AdminService.lines(b.getOrDefault("hosts", List.of()));
    for (String host : AdminService.split(hosts)) {
      if (!host.matches("[A-Za-z0-9.\\-:\\[\\]]+"))
        throw new IllegalArgumentException("Invalid executor host");
    }
    s.tx.executeWithoutResult(
        t -> {
          if (s.db.queryForObject(
                  "SELECT COUNT(*) FROM kairos_admin_namespace WHERE id=?", Integer.class, ns)
              == 0) s.db.update("INSERT INTO kairos_admin_namespace VALUES(?,?)", ns, ns);
          int updated =
              s.db.update(
                  "UPDATE kairos_admin_group SET"
                      + " title=?,accepting=?,dispatching=?,max_in_flight=?,weight=?,max_per_executor=?,hosts=?"
                      + " WHERE id=?",
                  AdminService.text(b.getOrDefault("title", app)),
                  policy.accepting(),
                  policy.dispatching(),
                  policy.maxInFlight(),
                  policy.weight(),
                  policy.maxPerExecutor(),
                  hosts,
                  id);
          if (updated == 0)
            s.db.update(
                "INSERT INTO kairos_admin_group VALUES(?,?,?,?,?,?,?,?,?,?)",
                id,
                ns,
                app,
                AdminService.text(b.getOrDefault("title", app)),
                policy.accepting(),
                policy.dispatching(),
                policy.maxInFlight(),
                policy.weight(),
                policy.maxPerExecutor(),
                hosts);
          s.audit(p.username(), "group:save", id);
        });
    return Map.of("id", id);
  }

  @GetMapping("/users")
  public Object users(HttpServletRequest r) {
    principal(r, "user:manage");
    return s
        .db
        .queryForList("SELECT id,username,enabled,administrator FROM kairos_admin_user")
        .stream()
        .map(
            v -> {
              String id = AdminService.str(v, "id");
              return Map.of(
                  "id",
                  id,
                  "username",
                  AdminService.str(v, "username"),
                  "enabled",
                  AdminService.bool(v, "enabled"),
                  "admin",
                  AdminService.bool(v, "administrator"),
                  "roleIds",
                  s.db.queryForList(
                      "SELECT role_id FROM kairos_admin_user_role WHERE user_id=?",
                      String.class,
                      id),
                  "groupIds",
                  s.db.queryForList(
                      "SELECT group_id FROM kairos_admin_user_group WHERE user_id=?",
                      String.class,
                      id));
            })
        .toList();
  }

  @RequestMapping(
      value = "/users",
      method = {RequestMethod.POST, RequestMethod.PUT})
  public Object user(@RequestBody Map<String, Object> b, HttpServletRequest r) {
    validate(b);
    var p = principal(r, "user:manage");
    if (!p.admin()) throw new AdminService.Denied();
    String id = b.containsKey("id") ? AdminService.text(b.get("id")) : AdminService.id();
    s.tx.executeWithoutResult(
        t -> {
          s.db.queryForList(
              "SELECT id FROM kairos_admin_user WHERE administrator=TRUE ORDER BY id FOR UPDATE");
          if (!s.principal(p.id()).admin()) throw new AdminService.Denied();
          if (id.equals(p.id())
              && (!(boolean) b.getOrDefault("enabled", true)
                  || !(boolean) b.getOrDefault("admin", false)))
            throw new IllegalArgumentException("Cannot disable or demote current administrator");
          boolean exists =
              s.db.queryForObject(
                      "SELECT COUNT(*) FROM kairos_admin_user WHERE id=?", Integer.class, id)
                  > 0;
          String password = Objects.toString(b.get("password"), "");
          if (!exists || !password.isEmpty()) AdminService.validPassword(password);
          if (!exists)
            s.db.update(
                "INSERT INTO kairos_admin_user VALUES(?,?,?,?,?)",
                id,
                AdminService.text(b.get("username")),
                s.passwords.encode(password),
                b.getOrDefault("enabled", true),
                b.getOrDefault("admin", false));
          else {
            s.db.update(
                "UPDATE kairos_admin_user SET username=?,enabled=?,administrator=? WHERE id=?",
                AdminService.text(b.get("username")),
                b.getOrDefault("enabled", true),
                b.getOrDefault("admin", false),
                id);
            if (!password.isEmpty())
              s.db.update(
                  "UPDATE kairos_admin_user SET password_hash=? WHERE id=?",
                  s.passwords.encode(password),
                  id);
          }
          replaceAssignments(
              "kairos_admin_user_role", "role_id", id, b.getOrDefault("roleIds", List.of()));
          replaceAssignments(
              "kairos_admin_user_group", "group_id", id, b.getOrDefault("groupIds", List.of()));
          s.db.update("DELETE FROM kairos_admin_session WHERE user_id=?", id);
          s.audit(p.username(), "user:save", id);
        });
    return Map.of("id", id);
  }

  void replaceAssignments(String table, String col, String uid, Object values) {
    s.db.update("DELETE FROM " + table + " WHERE user_id=?", uid);
    for (String value : AdminService.split(AdminService.lines(values)))
      s.db.update("INSERT INTO " + table + " (user_id," + col + ") VALUES(?,?)", uid, value);
  }

  @GetMapping("/roles")
  public Object roles(HttpServletRequest r) {
    principal(r, "role:manage");
    return s.db.queryForList("SELECT * FROM kairos_admin_role").stream()
        .map(
            v ->
                Map.of(
                    "id",
                    AdminService.str(v, "id"),
                    "name",
                    AdminService.str(v, "name"),
                    "permissions",
                    s.db.queryForList(
                        "SELECT permission FROM kairos_admin_permission WHERE role_id=?",
                        String.class,
                        AdminService.str(v, "id"))))
        .toList();
  }

  @RequestMapping(
      value = "/roles",
      method = {RequestMethod.POST, RequestMethod.PUT})
  public Object role(@RequestBody Map<String, Object> b, HttpServletRequest r) {
    validate(b);
    var p = principal(r, "role:manage");
    if (!p.admin()) throw new AdminService.Denied();
    String id = b.containsKey("id") ? AdminService.text(b.get("id")) : AdminService.id();
    s.tx.executeWithoutResult(
        t -> {
          s.db.update("DELETE FROM kairos_admin_role WHERE id=?", id);
          s.db.update(
              "INSERT INTO kairos_admin_role VALUES(?,?)", id, AdminService.text(b.get("name")));
          s.db.update("DELETE FROM kairos_admin_permission WHERE role_id=?", id);
          for (String permission :
              AdminService.split(AdminService.lines(b.getOrDefault("permissions", List.of()))))
            s.db.update("INSERT INTO kairos_admin_permission VALUES(?,?)", id, permission);
          s.db.update(
              "DELETE FROM kairos_admin_session WHERE user_id IN (SELECT user_id FROM"
                  + " kairos_admin_user_role WHERE role_id=?)",
              id);
          s.audit(p.username(), "role:save", id);
        });
    return Map.of("id", id);
  }

  @PutMapping("/groups/{id}")
  public Object updateGroup(
      @PathVariable String id, @RequestBody Map<String, Object> b, HttpServletRequest r) {
    if (!id.equals(
        GroupPolicy.id(
            AdminService.text(b.get("namespace")), AdminService.text(b.get("application")))))
      throw new IllegalArgumentException("Group ID mismatch");
    return group(b, r);
  }

  @PutMapping("/users/{id}")
  public Object updateUser(
      @PathVariable String id, @RequestBody Map<String, Object> b, HttpServletRequest r) {
    var copy = new HashMap<>(b);
    copy.put("id", id);
    return user(copy, r);
  }

  @PutMapping("/roles/{id}")
  public Object updateRole(
      @PathVariable String id, @RequestBody Map<String, Object> b, HttpServletRequest r) {
    var copy = new HashMap<>(b);
    copy.put("id", id);
    return role(copy, r);
  }

  static Long expiry(Map<String, Object> b) {
    if (!b.containsKey("expiresAt")) return null;
    long value = ((Number) b.get("expiresAt")).longValue();
    if (value <= System.currentTimeMillis() || value > System.currentTimeMillis() + 366L * 86400000)
      throw new IllegalArgumentException("Invalid expiry");
    return value;
  }

  static final Set<String> MACHINE =
      Set.of("task:submit", "task:read", "task:cancel", "executor:register", "executor:report", "audit:report");

  @GetMapping("/credentials")
  public Object credentials(HttpServletRequest r) {
    var p = principal(r, "credential:manage");
    return s
        .db
        .queryForList(
            "SELECT id,group_id,name,permissions,enabled,created_at,expires_at,previous_until FROM"
                + " kairos_admin_credential")
        .stream()
        .filter(v -> p.admin() || p.groupIds().contains(AdminService.str(v, "group_id")))
        .map(
            v ->
                Map.of(
                    "id",
                    AdminService.str(v, "id"),
                    "groupId",
                    AdminService.str(v, "group_id"),
                    "name",
                    AdminService.str(v, "name"),
                    "permissions",
                    AdminService.split(AdminService.str(v, "permissions")),
                    "enabled",
                    AdminService.bool(v, "enabled"),
                    "createdAt",
                    Long.parseLong(AdminService.str(v, "created_at")),
                    "expiresAt",
                    AdminService.str(v, "expires_at").isEmpty()
                        ? 0L
                        : Long.parseLong(AdminService.str(v, "expires_at")),
                    "previousValidUntil",
                    AdminService.str(v, "previous_until").isEmpty()
                        ? 0L
                        : Long.parseLong(AdminService.str(v, "previous_until"))))
        .toList();
  }

  @PostMapping("/credentials")
  public Object credential(@RequestBody Map<String, Object> b, HttpServletRequest r) {
    validate(b);
    var p = principal(r, "credential:manage");
    if (!p.admin()) throw new AdminService.Denied();
    String id = AdminService.id(),
        group = AdminService.text(b.get("groupId")),
        token = AdminService.random(),
        secret = AdminService.random(),
        permissions = AdminService.lines(b.getOrDefault("permissions", List.of()));
    if (!MACHINE.containsAll(AdminService.split(permissions)))
      throw new IllegalArgumentException("Invalid machine permission");
    s.tx.executeWithoutResult(
        t -> {
          if (s.db
              .queryForList("SELECT id FROM kairos_admin_group WHERE id=? FOR UPDATE", group)
              .isEmpty()) throw new IllegalArgumentException("Unknown group");
          if (s.db.queryForObject(
                  "SELECT COUNT(*) FROM kairos_admin_credential WHERE group_id=? AND enabled=TRUE",
                  Integer.class,
                  group)
              > 0)
            throw new IllegalArgumentException(
                "Rotate or revoke the active group credential first");
          s.db.update(
              "INSERT INTO kairos_admin_credential VALUES(?,?,?,?,?,?,?,?,?,?,?,?)",
              id,
              group,
              AdminService.text(b.get("name")),
              AdminService.hash(token),
              permissions,
              s.crypt(secret, true),
              null,
              null,
              null,
              expiry(b),
              true,
              System.currentTimeMillis());
          s.audit(p.username(), "credential:create", id);
        });
    return Map.of("id", id, "token", token, "executionSecret", secret);
  }

  @PostMapping("/credentials/{id}/revoke")
  public Object revoke(@PathVariable String id, HttpServletRequest r) {
    var p = principal(r, "credential:manage");
    if (!p.admin()) throw new AdminService.Denied();
    s.tx.executeWithoutResult(
        t -> {
          s.db.update("UPDATE kairos_admin_credential SET enabled=FALSE WHERE id=?", id);
          s.audit(p.username(), "credential:revoke", id);
        });
    return Map.of("ok", true);
  }

  public Object rotate(@PathVariable String id, HttpServletRequest r) {
    return rotateWithOptions(id, Map.of(), r);
  }

  @PostMapping("/credentials/{id}/rotate")
  public Object rotateWithOptions(
      @PathVariable String id,
      @RequestBody(required = false) Map<String, Object> b,
      HttpServletRequest r) {
    validate(b == null ? Map.of() : b);
    var p = principal(r, "credential:manage");
    if (!p.admin()) throw new AdminService.Denied();
    String token = AdminService.random(), secret = AdminService.random();
    long overlap =
        ((Number) (b == null ? Map.<String, Object>of() : b).getOrDefault("overlapSeconds", 300))
            .longValue();
    if (overlap < 0 || overlap > 3600) throw new IllegalArgumentException("Invalid overlap");
    long until = System.currentTimeMillis() + overlap * 1000;
    s.tx.executeWithoutResult(
        t -> {
          int n =
              s.db.update(
                  "UPDATE kairos_admin_credential SET"
                      + " previous_token_hash=token_hash,previous_cipher=secret_cipher,previous_until=?,token_hash=?,secret_cipher=?"
                      + " WHERE id=? AND enabled=TRUE AND (expires_at IS NULL OR expires_at>?)",
                  until,
                  AdminService.hash(token),
                  s.crypt(secret, true),
                  id,
                  System.currentTimeMillis());
          if (n != 1) throw new IllegalArgumentException("Unknown active credential");
          s.audit(p.username(), "credential:rotate", id);
        });
    return Map.of("id", id, "token", token, "executionSecret", secret, "previousValidUntil", until);
  }

  @GetMapping("/audits")
  public Object audits(
      @RequestParam(defaultValue = "0") long after,
      @RequestParam(defaultValue = "") String afterId,
      @RequestParam(defaultValue = "100") int limit,
      HttpServletRequest r) {
    var p = principal(r, "audit:read");
    if (!p.admin()) throw new AdminService.Denied();
    return s.db.queryForList(
        "SELECT * FROM kairos_admin_audit WHERE created_at>? OR (created_at=? AND id>?) ORDER BY"
            + " created_at,id LIMIT ?",
        after,
        after,
        afterId,
        Math.min(200, Math.max(1, limit)));
  }

  static void validate(Map<String, Object> b) {
    if (b == null || b.size() > 24) throw new IllegalArgumentException("Too many fields");
    for (var e : b.entrySet()) {
      Object v = e.getValue();
      if (v == null) throw new IllegalArgumentException("Null field");
      if (v instanceof String x) {
        if (x.length() > 4096) throw new IllegalArgumentException("Long value");
      } else if (v instanceof Collection<?> c) {
        if (c.size() > 1000
            || c.stream().anyMatch(x -> !(x instanceof String) || ((String) x).length() > 128))
          throw new IllegalArgumentException("Invalid array");
      } else if (!(v instanceof Boolean) && !(v instanceof Number))
        throw new IllegalArgumentException("Invalid field type");
      if (Set.of("enabled", "admin", "accepting", "dispatching").contains(e.getKey())
          && !(v instanceof Boolean)) throw new IllegalArgumentException("Expected boolean");
      if (Set.of("maxInFlight", "weight", "maxPerExecutor", "expiresAt", "overlapSeconds")
              .contains(e.getKey())
          && (!(v instanceof Number n) || n.doubleValue() != n.longValue()))
        throw new IllegalArgumentException("Expected integer");
      if (Set.of("roleIds", "groupIds", "hosts", "permissions").contains(e.getKey())
          && !(v instanceof Collection<?>)) throw new IllegalArgumentException("Expected array");
    }
  }

  @ExceptionHandler(AdminService.Denied.class)
  public ResponseEntity<?> denied() {
    return ResponseEntity.status(403).body(Map.of("error", "Access denied"));
  }

  @ExceptionHandler({IllegalArgumentException.class, ClassCastException.class})
  public ResponseEntity<?> invalid() {
    return ResponseEntity.badRequest().body(Map.of("error", "Invalid request"));
  }
}
