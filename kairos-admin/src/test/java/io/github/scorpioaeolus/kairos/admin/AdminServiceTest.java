package io.github.scorpioaeolus.kairos.admin;

import static org.junit.jupiter.api.Assertions.*;

import java.util.*;
import org.junit.jupiter.api.*;
import org.springframework.core.io.ClassPathResource;
import org.springframework.jdbc.datasource.*;
import org.springframework.jdbc.datasource.init.*;

class AdminServiceTest {
  AdminService s;

  @BeforeEach
  void setup() {
    var ds =
        new DriverManagerDataSource(
            "jdbc:h2:mem:" + UUID.randomUUID() + ";MODE=MySQL;DB_CLOSE_DELAY=-1", "sa", "");
    new ResourceDatabasePopulator(new ClassPathResource("admin-schema.sql")).execute(ds);
    s = new AdminService(ds, Base64.getEncoder().encodeToString(new byte[32]));
  }

  @Test
  void loginRevocation() {
    s.bootstrap("owner", "a-long-test-password");
    var login = s.login("owner", "a-long-test-password");
    assertTrue(login.user().admin());
    assertTrue(s.session(login.token()).isPresent());
    s.logout(login.token());
    assertTrue(s.session(login.token()).isEmpty());
    assertThrows(AdminService.Denied.class, () -> s.login("owner", "wrong"));
  }

  @Test
  void boundedExpiredSessions() {
    s.bootstrap("owner", "a-long-test-password");
    var valid = s.login("owner", "a-long-test-password");
    for (int i = 0; i < 3; i++)
      s.db.update(
          "INSERT INTO kairos_admin_session VALUES(?,?,?,?)",
          "expired" + i,
          valid.user().id(),
          "csrf",
          0);
    assertEquals(2, s.cleanupExpiredSessions(2));
    assertEquals(1, s.cleanupExpiredSessions(2));
    assertTrue(s.session(valid.token()).isPresent());
    assertThrows(IllegalArgumentException.class, () -> s.cleanupExpiredSessions(1001));
  }

  @Test
  void mysqlBoolean() {
    assertTrue(AdminService.bool(Map.of("enabled", 1), "enabled"));
    assertFalse(AdminService.bool(Map.of("enabled", 0), "enabled"));
  }

  @Test
  void groupScope() {
    var p =
        new AdminPrincipal(
            "a",
            "a",
            false,
            Set.of("task:read"),
            Set.of(io.github.scorpioaeolus.kairos.common.GroupPolicy.id("n", "a")));
    assertTrue(s.canAccess(p, "task:read", "n", "a"));
    assertFalse(s.canAccess(p, "task:read", "n", "b"));
  }

  @Test
  void csrfAndCookieAndLogout() throws Exception {
    s.bootstrap("owner", "a-long-test-password");
    var mvc =
        org.springframework.test.web.servlet.setup.MockMvcBuilders.standaloneSetup(
                new AdminController(s, false))
            .addFilters(new AdminFilter(s))
            .build();
    mvc.perform(
            org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get(
                "/admin/api/auth/me"))
        .andExpect(
            org.springframework.test.web.servlet.result.MockMvcResultMatchers.status()
                .isUnauthorized());
    var l = s.login("owner", "a-long-test-password");
    var cookie = new jakarta.servlet.http.Cookie("KAIROS_SESSION", l.token());
    mvc.perform(
            org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post(
                    "/admin/api/auth/logout")
                .cookie(cookie))
        .andExpect(
            org.springframework.test.web.servlet.result.MockMvcResultMatchers.status()
                .isForbidden());
    mvc.perform(
            org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post(
                    "/admin/api/auth/logout")
                .cookie(cookie)
                .header("X-CSRF-Token", l.csrfToken()))
        .andExpect(
            org.springframework.test.web.servlet.result.MockMvcResultMatchers.status().isOk());
    assertTrue(s.session(l.token()).isEmpty());
  }

  @Test
  void credentialRotationAndDisable() {
    s.bootstrap("owner", "a-long-test-password");
    var login = s.login("owner", "a-long-test-password");
    var req = new org.springframework.mock.web.MockHttpServletRequest();
    req.setAttribute("kairos.admin", login.user());
    var c = new AdminController(s, false);
    var g =
        (Map<?, ?>)
            c.group(
                Map.of("namespace", "n", "application", "a", "hosts", List.of("localhost")), req);
    var credential =
        (Map<?, ?>)
            c.credential(
                Map.of(
                    "groupId", g.get("id"), "name", "test", "permissions", List.of("task:submit")),
                req);
    String token = (String) credential.get("token");
    assertTrue(s.authenticateApplication(token).isPresent());
    assertEquals(credential.get("executionSecret"), s.executionSecret("n", "a").orElseThrow());
    var stored = s.db.queryForMap("SELECT * FROM kairos_admin_credential");
    assertNotEquals(token, AdminService.str(stored, "token_hash"));
    assertFalse(
        AdminService.str(stored, "secret_cipher")
            .contains((String) credential.get("executionSecret")));
    var rotated = (Map<?, ?>) c.rotate((String) credential.get("id"), req);
    assertTrue(s.authenticateApplication(token).isPresent());
    assertEquals(2, s.executionSecrets("n", "a").size());
    s.db.update("UPDATE kairos_admin_credential SET previous_until=0");
    assertTrue(s.authenticateApplication(token).isEmpty());
    assertEquals(1, s.executionSecrets("n", "a").size());
    assertTrue(s.authenticateApplication((String) rotated.get("token")).isPresent());
    c.group(Map.of("namespace", "n", "application", "a", "accepting", false), req);
    assertTrue(s.authenticateApplication((String) rotated.get("token")).isPresent());
    s.db.update("UPDATE kairos_admin_credential SET expires_at=0");
    assertTrue(s.authenticateApplication((String) rotated.get("token")).isEmpty());
    assertTrue(s.executionSecret("n", "a").isEmpty());
    assertTrue(s.db.queryForObject("SELECT COUNT(*) FROM kairos_admin_audit", Integer.class) >= 5);
  }

  @Test
  void userChangesRevokeSessions() {
    s.bootstrap("owner", "a-long-test-password");
    var owner = s.login("owner", "a-long-test-password");
    var req = new org.springframework.mock.web.MockHttpServletRequest();
    req.setAttribute("kairos.admin", owner.user());
    var c = new AdminController(s, false);
    var user =
        (Map<?, ?>) c.user(Map.of("username", "staff", "password", "a-long-test-password"), req);
    var session = s.login("staff", "a-long-test-password");
    c.user(Map.of("id", user.get("id"), "username", "staff", "enabled", false), req);
    assertTrue(s.session(session.token()).isEmpty());
    assertThrows(AdminService.Denied.class, () -> s.login("staff", "a-long-test-password"));
  }

  @Test
  void auditFailureRollsBackMutation() {
    s.bootstrap("owner", "a-long-test-password");
    var req = new org.springframework.mock.web.MockHttpServletRequest();
    req.setAttribute("kairos.admin", s.login("owner", "a-long-test-password").user());
    s.db.execute("DROP TABLE kairos_admin_audit");
    assertThrows(
        org.springframework.dao.DataAccessException.class,
        () ->
            new AdminController(s, false).group(Map.of("namespace", "n", "application", "a"), req));
    assertEquals(0, s.db.queryForObject("SELECT COUNT(*) FROM kairos_admin_group", Integer.class));
  }

  @Test
  void nonAdminScopeAndAuditDenied() {
    s.bootstrap("owner", "a-long-test-password");
    var owner = s.login("owner", "a-long-test-password");
    var req = new org.springframework.mock.web.MockHttpServletRequest();
    req.setAttribute("kairos.admin", owner.user());
    var c = new AdminController(s, false);
    c.group(Map.of("namespace", "n", "application", "a"), req);
    c.group(Map.of("namespace", "n", "application", "b"), req);
    req.setAttribute(
        "kairos.admin",
        new AdminPrincipal(
            "staff",
            "staff",
            false,
            Set.of("task:read", "audit:read"),
            Set.of(io.github.scorpioaeolus.kairos.common.GroupPolicy.id("n", "a"))));
    assertEquals(1, ((List<?>) c.groups(req)).size());
    assertThrows(AdminService.Denied.class, () -> c.audits(0, "", 100, req));
    assertThrows(
        AdminService.Denied.class,
        () -> c.group(Map.of("namespace", "n", "application", "c"), req));
  }

  @Test
  void groupCollectionUpdateRejectsMismatchedIdWithoutCreatingScope() {
    s.bootstrap("owner", "a-long-test-password");
    var req = new org.springframework.mock.web.MockHttpServletRequest();
    req.setAttribute("kairos.admin", s.login("owner", "a-long-test-password").user());
    var controller = new AdminController(s, false);
    String id = io.github.scorpioaeolus.kairos.common.GroupPolicy.id("n", "a");
    controller.group(Map.of("namespace", "n", "application", "a", "id", id), req);
    assertThrows(
        IllegalArgumentException.class,
        () -> controller.group(Map.of("namespace", "n", "application", "b", "id", id), req));
    assertEquals(1, s.db.queryForObject("SELECT COUNT(*) FROM kairos_admin_group", Integer.class));
    assertTrue(
        s.groupById(io.github.scorpioaeolus.kairos.common.GroupPolicy.id("n", "b")).isEmpty());
  }
}
