package io.github.scorpioaeolus.kairos.admin;

import io.github.scorpioaeolus.kairos.common.GroupPolicy;
import java.nio.charset.StandardCharsets;
import java.security.*;
import java.util.*;
import javax.crypto.Cipher;
import javax.crypto.spec.*;
import javax.sql.DataSource;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.security.crypto.bcrypt.BCryptPasswordEncoder;
import org.springframework.transaction.support.TransactionTemplate;

public class AdminService {
  public static class Denied extends RuntimeException {
    public Denied() {
      super("Access denied");
    }
  }

  public record Login(AdminPrincipal user, String csrfToken, String token) {}

  final JdbcTemplate db;
  final TransactionTemplate tx;
  final byte[] key;
  final BCryptPasswordEncoder passwords = new BCryptPasswordEncoder();
  final long sessionMillis;

  public AdminService(DataSource ds, String masterKey) {
    this(ds, masterKey, 8);
  }

  public AdminService(DataSource ds, String masterKey, long hours) {
    db = new JdbcTemplate(ds);
    tx = new TransactionTemplate(new DataSourceTransactionManager(ds));
    key = Base64.getDecoder().decode(masterKey);
    if (key.length != 32)
      throw new IllegalArgumentException("Master key must be 32 base64 encoded bytes");
    if (hours < 1 || hours > 168) throw new IllegalArgumentException("session hours");
    sessionMillis = hours * 3600000;
  }

  static String id() {
    return UUID.randomUUID().toString();
  }

  static String random() {
    byte[] b = new byte[32];
    new SecureRandom().nextBytes(b);
    return Base64.getUrlEncoder().withoutPadding().encodeToString(b);
  }

  static String hash(String s) {
    try {
      return HexFormat.of()
          .formatHex(
              MessageDigest.getInstance("SHA-256").digest(s.getBytes(StandardCharsets.UTF_8)));
    } catch (Exception e) {
      throw new IllegalStateException(e);
    }
  }

  public void bootstrap(String username, String password) {
    validPassword(password);
    tx.executeWithoutResult(
        t -> {
          if (db.queryForObject("SELECT COUNT(*) FROM kairos_admin_user", Integer.class) != 0)
            throw new IllegalStateException("Bootstrap requires an empty user table");
          db.update(
              "INSERT INTO kairos_admin_user VALUES(?,?,?,?,?)",
              id(),
              text(username),
              passwords.encode(password),
              true,
              true);
          audit("bootstrap", "user:create", username);
        });
  }

  public Login login(String username, String password) {
    if (username == null || username.length() > 128 || password == null || password.length() > 256)
      throw new Denied();
    return tx.execute(
        t -> {
          var rows =
              db.queryForList(
                  "SELECT * FROM kairos_admin_user WHERE username=? FOR UPDATE", username);
          if (rows.size() != 1) {
            passwords.matches(
                password, "$2a$10$N9qo8uLOickgx2ZMRZoMyeIjZAgcfl7p92ldGxad68LJZdL17lhWy");
            throw new Denied();
          }
          var r = rows.get(0);
          if (!bool(r, "enabled") || !passwords.matches(password, str(r, "password_hash")))
            throw new Denied();
          String token = random(), csrf = random(), uid = str(r, "id");
          db.update(
              "INSERT INTO kairos_admin_session VALUES(?,?,?,?)",
              hash(token),
              uid,
              csrf,
              System.currentTimeMillis() + sessionMillis);
          audit(username, "session:login", uid);
          return new Login(principal(uid), csrf, token);
        });
  }

  public Optional<Login> session(String token) {
    if (token == null) return Optional.empty();
    var rows =
        db.queryForList(
            "SELECT * FROM kairos_admin_session WHERE token_hash=? AND expires_at>?",
            hash(token),
            System.currentTimeMillis());
    if (rows.isEmpty()) return Optional.empty();
    var r = rows.get(0);
    try {
      return Optional.of(new Login(principal(str(r, "user_id")), str(r, "csrf"), token));
    } catch (Denied e) {
      return Optional.empty();
    }
  }

  public int cleanupExpiredSessions(int limit) {
    if (limit < 1 || limit > 1000)
      throw new IllegalArgumentException("Session batch must be 1..1000");
    return tx.execute(
        t -> {
          var ids =
              db.queryForList(
                  "SELECT token_hash FROM kairos_admin_session WHERE expires_at<=? ORDER BY"
                      + " expires_at,token_hash LIMIT ?",
                  String.class,
                  System.currentTimeMillis(),
                  limit);
          int deleted = 0;
          for (String id : ids)
            deleted +=
                db.update(
                    "DELETE FROM kairos_admin_session WHERE token_hash=? AND expires_at<=?",
                    id,
                    System.currentTimeMillis());
          return deleted;
        });
  }

  public void logout(String token) {
    tx.executeWithoutResult(
        t -> {
          var l = session(token);
          db.update("DELETE FROM kairos_admin_session WHERE token_hash=?", hash(token));
          l.ifPresent(v -> audit(v.user().username(), "session:logout", v.user().id()));
        });
  }

  AdminPrincipal principal(String uid) {
    var rs = db.queryForList("SELECT * FROM kairos_admin_user WHERE id=? AND enabled=TRUE", uid);
    if (rs.isEmpty()) throw new Denied();
    var r = rs.get(0);
    return new AdminPrincipal(
        uid,
        str(r, "username"),
        bool(r, "administrator"),
        new HashSet<>(
            db.queryForList(
                "SELECT DISTINCT p.permission FROM kairos_admin_permission p JOIN"
                    + " kairos_admin_user_role r ON p.role_id=r.role_id WHERE r.user_id=?",
                String.class,
                uid)),
        new HashSet<>(
            db.queryForList(
                "SELECT group_id FROM kairos_admin_user_group WHERE user_id=?",
                String.class,
                uid)));
  }

  public boolean canAccess(AdminPrincipal p, String permission, String ns, String app) {
    return p != null
        && (p.admin()
            || (p.permissions().contains(permission)
                && p.groupIds().contains(GroupPolicy.id(ns, app))));
  }

  public void require(AdminPrincipal p, String permission) {
    if (p == null || (!p.admin() && !p.permissions().contains(permission))) throw new Denied();
  }

  public GroupPolicy groupPolicy(String ns, String app) {
    return configuredPolicy(ns, app).orElseGet(() -> new GroupPolicy(false, false, 64, 1, 16));
  }

  public Optional<GroupPolicy> configuredPolicy(String ns, String app) {
    var rows =
        db.queryForList(
            "SELECT * FROM kairos_admin_group WHERE namespace=? AND application=?", ns, app);
    if (rows.isEmpty()) return Optional.empty();
    var r = rows.get(0);
    return Optional.of(new GroupPolicy(
        bool(r, "accepting"),
        bool(r, "dispatching"),
        num(r, "max_in_flight"),
        num(r, "weight"),
        num(r, "max_per_executor")));
  }

  public Optional<ApplicationAccess> authenticateApplication(String token) {
    if (token == null) return Optional.empty();
    var rows =
        db.queryForList(
            "SELECT g.*,c.permissions FROM kairos_admin_credential c JOIN kairos_admin_group g ON"
                + " c.group_id=g.id WHERE (c.token_hash=? OR (c.previous_token_hash=? AND"
                + " c.previous_until>?)) AND c.enabled=TRUE AND (c.expires_at IS NULL OR"
                + " c.expires_at>?)",
            hash(token),
            hash(token),
            System.currentTimeMillis(),
            System.currentTimeMillis());
    if (rows.isEmpty()) return Optional.empty();
    var r = rows.get(0);
    return Optional.of(
        new ApplicationAccess(
            str(r, "namespace"),
            str(r, "application"),
            split(str(r, "permissions")),
            split(str(r, "hosts"))));
  }

  public java.util.List<String> executionSecrets(String ns, String app) {
    var rows =
        db.queryForList(
            "SELECT c.* FROM kairos_admin_credential c JOIN kairos_admin_group g ON c.group_id=g.id"
                + " WHERE g.namespace=? AND g.application=? AND c.enabled=TRUE AND (c.expires_at IS"
                + " NULL OR c.expires_at>?) ORDER BY c.created_at DESC",
            ns,
            app,
            System.currentTimeMillis());
    if (rows.isEmpty()) return List.of();
    var r = rows.get(0);
    var out = new ArrayList<String>();
    out.add(crypt(str(r, "secret_cipher"), false));
    if (!str(r, "previous_cipher").isEmpty()
        && !str(r, "previous_until").isEmpty()
        && Long.parseLong(str(r, "previous_until")) > System.currentTimeMillis())
      out.add(crypt(str(r, "previous_cipher"), false));
    return List.copyOf(out);
  }

  public Optional<String> executionSecret(String ns, String app) {
    var r =
        db.queryForList(
            "SELECT c.secret_cipher FROM kairos_admin_credential c JOIN kairos_admin_group g ON"
                + " c.group_id=g.id WHERE g.namespace=? AND g.application=? AND c.enabled=TRUE AND"
                + " (c.expires_at IS NULL OR c.expires_at>?) ORDER BY c.created_at DESC",
            ns,
            app,
            System.currentTimeMillis());
    return r.isEmpty()
        ? Optional.empty()
        : Optional.of(crypt(str(r.get(0), "secret_cipher"), false));
  }

  String crypt(String value, boolean encrypt) {
    try {
      Cipher c = Cipher.getInstance("AES/GCM/NoPadding");
      if (encrypt) {
        byte[] iv = new byte[12];
        new SecureRandom().nextBytes(iv);
        c.init(Cipher.ENCRYPT_MODE, new SecretKeySpec(key, "AES"), new GCMParameterSpec(128, iv));
        byte[] enc = c.doFinal(value.getBytes(StandardCharsets.UTF_8));
        byte[] out = new byte[iv.length + enc.length];
        System.arraycopy(iv, 0, out, 0, 12);
        System.arraycopy(enc, 0, out, 12, enc.length);
        return Base64.getEncoder().encodeToString(out);
      }
      byte[] bytes = Base64.getDecoder().decode(value);
      c.init(
          Cipher.DECRYPT_MODE,
          new SecretKeySpec(key, "AES"),
          new GCMParameterSpec(128, Arrays.copyOf(bytes, 12)));
      return new String(
          c.doFinal(Arrays.copyOfRange(bytes, 12, bytes.length)), StandardCharsets.UTF_8);
    } catch (Exception e) {
      throw new IllegalStateException("Credential encryption failed", e);
    }
  }

  public void audit(String actor, String action, String target) {
    db.update(
        "INSERT INTO kairos_admin_audit VALUES(?,?,?,?,?,?)",
        id(),
        actor,
        action,
        target,
        System.currentTimeMillis(),
        "");
  }

  public java.util.List<java.util.Map<String, Object>> groups(AdminPrincipal p) {
    if (p == null
        || (!p.admin()
            && !p.permissions().contains("group:manage")
            && !p.permissions().contains("task:read")
            && !p.permissions().contains("executor:read"))) throw new Denied();
    return db.queryForList("SELECT * FROM kairos_admin_group").stream()
        .filter(r -> p.admin() || p.groupIds().contains(str(r, "id")))
        .toList();
  }

  public Optional<ApplicationAccess> groupById(String id) {
    var rows = db.queryForList("SELECT * FROM kairos_admin_group WHERE id=?", id);
    if (rows.isEmpty()) return Optional.empty();
    var r = rows.get(0);
    return Optional.of(
        new ApplicationAccess(
            str(r, "namespace"), str(r, "application"), Set.of(), split(str(r, "hosts"))));
  }

  public void audit(String actor, String action, String target, String detail) {
    db.update(
        "INSERT INTO kairos_admin_audit VALUES(?,?,?,?,?,?)",
        id(),
        actor,
        action,
        target,
        System.currentTimeMillis(),
        detail == null ? "" : detail);
  }

  static String text(Object v) {
    String s = Objects.toString(v, "").trim();
    if (s.isEmpty() || s.length() > 128 || s.contains("\n"))
      throw new IllegalArgumentException("Invalid value");
    return s;
  }

  static void validPassword(String p) {
    if (p == null || p.length() < 12 || p.getBytes(StandardCharsets.UTF_8).length > 72)
      throw new IllegalArgumentException("Password must have 12 to 72 UTF-8 bytes");
  }

  static String str(Map<String, Object> r, String k) {
    return Objects.toString(r.get(k.toUpperCase()), Objects.toString(r.get(k), ""));
  }

  static boolean bool(Map<String, Object> r, String k) {
    return "1".equals(str(r, k)) || Boolean.parseBoolean(str(r, k));
  }

  static int num(Map<String, Object> r, String k) {
    return Integer.parseInt(str(r, k));
  }

  static Set<String> split(String s) {
    return s.isBlank() ? Set.of() : new HashSet<>(Arrays.asList(s.split("\n")));
  }

  static String lines(Object o) {
    if (!(o instanceof Collection<?> c)) throw new IllegalArgumentException("Expected array");
    return c.stream().map(AdminService::text).sorted().reduce((a, b) -> a + "\n" + b).orElse("");
  }
}
