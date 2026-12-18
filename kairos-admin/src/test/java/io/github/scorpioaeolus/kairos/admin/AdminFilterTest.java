package io.github.scorpioaeolus.kairos.admin;

import static org.junit.jupiter.api.Assertions.*;

import jakarta.servlet.http.Cookie;
import java.util.concurrent.atomic.AtomicBoolean;
import org.junit.jupiter.api.Test;
import org.springframework.mock.web.MockHttpServletRequest;
import org.springframework.mock.web.MockHttpServletResponse;

class AdminFilterTest {
  private static final int LIMIT = 1024 * 1024;

  private MockHttpServletRequest request(String path, int size, boolean chunked) {
    MockHttpServletRequest r =
        chunked
            ? new MockHttpServletRequest() {
              @Override
              public long getContentLengthLong() {
                return -1;
              }

              @Override
              public int getContentLength() {
                return -1;
              }
            }
            : new MockHttpServletRequest();
    r.setRequestURI(path);
    r.setMethod("POST");
    r.setContent(new byte[size]);
    if (chunked) r.addHeader("Transfer-Encoding", "chunked");
    return r;
  }

  @Test
  void oversizedLoginIsRejectedBeforeParsingForFixedAndChunkedBodies() throws Exception {
    for (boolean chunked : new boolean[] {false, true}) {
      var response = new MockHttpServletResponse();
      var entered = new AtomicBoolean();
      new AdminFilter(null)
          .doFilter(
              request("/admin/api/auth/login", LIMIT + 1, chunked),
              response,
              (r, s) -> entered.set(true));
      assertEquals(413, response.getStatus());
      assertFalse(entered.get());
    }
  }

  @Test
  void exactLimitLoginBodyIsPreservedForTheParser() throws Exception {
    for (boolean chunked : new boolean[] {false, true}) {
      var response = new MockHttpServletResponse();
      var entered = new AtomicBoolean();
      new AdminFilter(null)
          .doFilter(
              request("/admin/api/auth/login", LIMIT, chunked),
              response,
              (r, s) -> {
                assertEquals(LIMIT, r.getInputStream().readAllBytes().length);
                entered.set(true);
              });
      assertTrue(entered.get());
      assertEquals(200, response.getStatus());
    }
  }

  @Test
  void otherAdminEndpointsHaveTheSameBodyBound() throws Exception {

    for (boolean chunked : new boolean[] {false, true}) {
      var r = request("/admin/api/groups", LIMIT + 1, chunked);
      r.setCookies(new Cookie("KAIROS_SESSION", "session"));
      r.addHeader("X-CSRF-Token", "csrf");
      var response = new MockHttpServletResponse();
      new AdminFilter(null)
          .doFilter(r, response, (a, b) -> fail("Oversized body reached controller"));
      assertEquals(413, response.getStatus());
    }
  }
}
