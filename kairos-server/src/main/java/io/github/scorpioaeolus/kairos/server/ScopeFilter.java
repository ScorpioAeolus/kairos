package io.github.scorpioaeolus.kairos.server;

import jakarta.servlet.*;
import jakarta.servlet.http.*;
import java.io.*;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import org.springframework.web.filter.OncePerRequestFilter;

public final class ScopeFilter extends OncePerRequestFilter {
  private final ServerProperties properties;
  private final io.github.scorpioaeolus.kairos.admin.AdminService admin;

  public ScopeFilter(ServerProperties properties) {
    this(properties, null);
  }

  public ScopeFilter(
      ServerProperties properties, io.github.scorpioaeolus.kairos.admin.AdminService admin) {
    this.properties = properties;
    this.admin = admin;
  }

  protected boolean shouldNotFilter(HttpServletRequest request) {
    String p = request.getRequestURI();
    return !p.startsWith("/api/") && !p.startsWith("/internal/");
  }

  protected void doFilterInternal(
      HttpServletRequest request, HttpServletResponse response, FilterChain chain)
      throws IOException, ServletException {
    if (request.getRequestURI().contains(";")
        || request.getRequestURI().toLowerCase(java.util.Locale.ROOT).contains("%3b")) {
      response.sendError(400);
      return;
    }
    String header = request.getHeader("Authorization");
    String token = header != null && header.startsWith("Bearer ") ? header.substring(7) : "";
    ServerProperties.ApplicationCredential match = null;
    java.util.Set<String> permissions = java.util.Set.of();
    if (admin != null) {
      var authenticated = admin.authenticateApplication(token);
      if (authenticated.isPresent()) {
        var identity = authenticated.get();
        match =
            new ServerProperties.ApplicationCredential(
                identity.namespace(), identity.application(), token, identity.executorHosts());
        permissions = identity.permissions();
      }
    }
    if (match == null && properties.legacyCredentialsEnabled())
      for (var c : properties.applications())
        if (MessageDigest.isEqual(
            token.getBytes(StandardCharsets.UTF_8), c.token().getBytes(StandardCharsets.UTF_8))) {
          match = c;
          permissions =
              java.util.Set.of(
                  "task:submit",
                  "task:read",
                  "task:cancel",
                  "executor:register",
                  "executor:report");
        }
    if (match == null) {
      response.sendError(401);
      return;
    }
    String path = request.getRequestURI();
    String required =
        path.equals("/internal/reconciliation") ? "audit:report"
            : path.startsWith("/internal/attempts/")
            ? "executor:report"
            : path.equals("/internal/executors/register")
                ? "executor:register"
                : path.startsWith("/internal/executors")
                    ? "executor:register"
                    : path.endsWith("/cancel")
                        ? "task:cancel"
                        : request.getMethod().equals("GET") ? "task:read" : "task:submit";
    if (path.endsWith("/resolve") || !permissions.contains(required)) {
      response.sendError(403);
      return;
    }
    if (request.getContentLengthLong() > 1048576) {
      response.sendError(413);
      return;
    }
    request.setAttribute("kairos.permissions", permissions);
    request.setAttribute("kairos.scope", match);
    chain.doFilter(
        new HttpServletRequestWrapper(request) {
          @Override
          public ServletInputStream getInputStream() throws IOException {
            ServletInputStream source = super.getInputStream();
            return new ServletInputStream() {
              long count;

              private void add(int n) throws IOException {
                if (n > 0 && (count += n) > 1048576) throw new IOException("Request exceeds 1MiB");
              }

              public int read() throws IOException {
                int b = source.read();
                if (b >= 0) add(1);
                return b;
              }

              public int read(byte[] b, int off, int len) throws IOException {
                int n = source.read(b, off, len);
                add(n);
                return n;
              }

              public boolean isFinished() {
                return source.isFinished();
              }

              public boolean isReady() {
                return source.isReady();
              }

              public void setReadListener(ReadListener l) {
                source.setReadListener(l);
              }
            };
          }
        },
        response);
  }
}
