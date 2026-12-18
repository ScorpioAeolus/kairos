package io.github.scorpioaeolus.kairos.starter;

import jakarta.servlet.*;
import jakarta.servlet.http.*;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import org.springframework.web.filter.OncePerRequestFilter;

/** Authenticate the internal endpoint before Jackson reads its body. */
public final class ExecutorAuthFilter extends OncePerRequestFilter {
  private final ClientProperties properties;

  public ExecutorAuthFilter(ClientProperties properties) {
    this.properties = properties;
  }

  @Override
  protected boolean shouldNotFilter(HttpServletRequest request) {
    return !request.getRequestURI().equals(request.getContextPath() + "/kairos/executor/execute");
  }

  @Override
  protected void doFilterInternal(
      HttpServletRequest request, HttpServletResponse response, FilterChain chain)
      throws IOException, ServletException {
    String auth = request.getHeader("Authorization");
    if (auth == null
        || !MessageDigest.isEqual(
            auth.getBytes(StandardCharsets.UTF_8),
            ("Bearer " + properties.executionSecret()).getBytes(StandardCharsets.UTF_8))) {
      response.sendError(401);
      return;
    }
    if (request.getContentLengthLong() > 1048576) {
      response.sendError(413);
      return;
    }
    chain.doFilter(
        new HttpServletRequestWrapper(request) {
          @Override
          public ServletInputStream getInputStream() throws IOException {
            ServletInputStream input = super.getInputStream();
            return new ServletInputStream() {
              long count;

              void track(int n) throws IOException {
                if (n > 0 && (count += n) > 1048576)
                  throw new IOException("Execution exceeds 1MiB");
              }

              public int read() throws IOException {
                int b = input.read();
                if (b >= 0) track(1);
                return b;
              }

              public int read(byte[] b, int offset, int len) throws IOException {
                int n = input.read(b, offset, len);
                track(n);
                return n;
              }

              public boolean isFinished() {
                return input.isFinished();
              }

              public boolean isReady() {
                return input.isReady();
              }

              public void setReadListener(ReadListener listener) {
                input.setReadListener(listener);
              }
            };
          }
        },
        response);
  }
}
