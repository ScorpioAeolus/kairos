package io.github.scorpioaeolus.kairos.admin;

import jakarta.servlet.*;
import jakarta.servlet.http.*;
import java.io.IOException;
import java.util.concurrent.ConcurrentHashMap;
import org.springframework.web.filter.OncePerRequestFilter;

public class AdminFilter extends OncePerRequestFilter {
  final AdminService s;
  final ConcurrentHashMap<String, long[]> attempts = new ConcurrentHashMap<>();

  public AdminFilter(AdminService s) {
    this.s = s;
  }

  @Override
  protected boolean shouldNotFilter(HttpServletRequest r) {
    return !r.getRequestURI().startsWith("/admin/api/");
  }

  @Override
  protected void doFilterInternal(
      HttpServletRequest r, HttpServletResponse response, FilterChain chain)
      throws ServletException, IOException {
    response.setHeader("Cache-Control", "no-store");
    response.setHeader("X-Content-Type-Options", "nosniff");
    // Buffer at most one bounded body before Jackson or any controller can parse it.
    final int limit = 1024 * 1024;
    if (r.getContentLengthLong() > limit) {
      error(response, 413);
      return;
    }
    byte[] body = r.getInputStream().readNBytes(limit + 1);
    if (body.length > limit) {
      error(response, 413);
      return;
    }
    final HttpServletRequest original = r;
    r =
        new HttpServletRequestWrapper(original) {
          final java.io.ByteArrayInputStream input = new java.io.ByteArrayInputStream(body);
          final ServletInputStream stream =
              new ServletInputStream() {
                public int read() {
                  return input.read();
                }

                public int read(byte[] b, int offset, int length) {
                  return input.read(b, offset, length);
                }

                public boolean isFinished() {
                  return input.available() == 0;
                }

                public boolean isReady() {
                  return true;
                }

                public void setReadListener(ReadListener listener) {
                  throw new UnsupportedOperationException("Synchronous admin request body");
                }
              };

          @Override
          public ServletInputStream getInputStream() {
            return stream;
          }

          @Override
          public java.io.BufferedReader getReader() {
            String encoding = getCharacterEncoding();
            return new java.io.BufferedReader(
                new java.io.InputStreamReader(
                    stream,
                    encoding == null
                        ? java.nio.charset.StandardCharsets.UTF_8
                        : java.nio.charset.Charset.forName(encoding)));
          }
        };

    if (r.getRequestURI().equals("/admin/api/auth/login") && r.getMethod().equals("POST")) {
      long now = System.currentTimeMillis();
      if (attempts.size() > 10000) attempts.entrySet().removeIf(e -> now - e.getValue()[0] > 60000);
      if (attempts.size() > 10000) {
        error(response, 429);
        return;
      }
      var a = attempts.computeIfAbsent(r.getRemoteAddr(), k -> new long[] {now, 0});
      synchronized (a) {
        if (now - a[0] > 60000) {
          a[0] = now;
          a[1] = 0;
        }
        if (++a[1] > 20) {
          error(response, 429);
          return;
        }
      }
      chain.doFilter(r, response);
      return;
    }
    String token = null;
    if (r.getCookies() != null)
      for (Cookie c : r.getCookies())
        if (c.getName().equals("KAIROS_SESSION")) token = c.getValue();
    var login = s.session(token);
    if (login.isEmpty()) {
      error(response, 401);
      return;
    }
    var l = login.get();
    if (!r.getMethod().equals("GET")
        && !r.getMethod().equals("HEAD")
        && !r.getMethod().equals("OPTIONS")) {
      String csrf = r.getHeader("X-CSRF-Token");
      if (csrf == null
          || !java.security.MessageDigest.isEqual(
              csrf.getBytes(java.nio.charset.StandardCharsets.UTF_8),
              l.csrfToken().getBytes(java.nio.charset.StandardCharsets.UTF_8))) {
        error(response, 403);
        return;
      }
    }
    r.setAttribute("kairos.admin", l.user());
    r.setAttribute("kairos.admin.session", l);
    chain.doFilter(r, response);
  }

  void error(HttpServletResponse r, int status) throws IOException {
    r.setStatus(status);
    r.setContentType("application/json");
    r.getWriter().write("{\"error\":\"Access denied\"}");
  }
}
